"""
Tests for the pipeline. Run with:  python -m pytest -q

They use the "local" transfer, so no SSH server is needed.
"""
import os
import sqlite3
import time
from pathlib import Path

import pytest

import loader
import make_fake_exports as fake
import watcher
from parsers import ParseError, normalise_well, parse_export
from validate import validate


# ---------- parsers ----------------------------------------------------------

def test_normalise_well():
    assert normalise_well("a1") == "A01"
    assert normalise_well(" P24 ") == "P24"


def test_parse_format_a():
    text = "## Plate ID: PLT-000001\n## Instrument: R1\n## Protocol: X\n" \
           "## Read Time: 2026-12-12T09:30:00\nWell,Value\nA1,10\nA02,20\n"
    e = parse_export(text)
    assert e.plate_id == "PLT-000001" and e.wells == {"A01": "10", "A02": "20"}


def test_parse_format_b_reads_us_dates():
    text = "Instrument ID\tR2\nProtocol\tY\nPlate Barcode\tPLT-000002\n" \
           "Date\t12/01/2026\nTime\t08:00:00\n\n\t1\t2\nA\t5\t6\n"
    e = parse_export(text)
    assert e.read_at == "2026-12-01T08:00:00"      # month first, not day first
    assert e.wells == {"A01": "5", "A02": "6"}


def test_unknown_format_raises():
    with pytest.raises(ParseError):
        parse_export("hello,world\n1,2\n")


# ---------- end to end (local transfer) -------------------------------------

@pytest.fixture
def pipeline(tmp_path, monkeypatch):
    """A complete instrument + server setup inside a temp folder."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "instrument.toml").write_text(
        '[instrument]\nid="T1"\noutbox="out"\nsent="sent"\ntransfer_log="log.csv"\n'
        'settle_seconds=0\n[transfer]\nmode="local"\nlocal_landing="landing"\n')
    (tmp_path / "server.toml").write_text(
        '[server]\nlanding="landing"\narchive="archive"\nerrors="errors"\ndatabase="lims.sqlite"\n')
    s_inst = watcher.Settings.load(tmp_path / "instrument.toml")
    s_srv = loader.Settings(tmp_path / "server.toml")
    db = loader.connect(s_srv.database)
    loader.init_db(db)

    # one registered 96-well plate
    rows = fake.build_plate_map("PLT-000001", 96, ["CMPD-0001"])
    fake.write_plate_map(tmp_path / "map.csv", rows)
    loader.register_platemap(db, tmp_path / "map.csv")
    (tmp_path / "out").mkdir()
    values = {r["well"]: 1000.0 for r in rows}
    return s_inst, s_srv, db, values


def old_enough(path: Path):
    """Pretend the file was written a minute ago, so it counts as finished."""
    t = time.time() - 60
    os.utime(path, (t, t))


def push_and_load(s_inst, s_srv, db):
    for p in s_inst.outbox.iterdir():
        old_enough(p)
    watcher.scan_once(s_inst)
    return loader.run_once(s_srv, db)


def test_good_file_loads_and_is_archived(pipeline):
    s_inst, s_srv, db, values = pipeline
    fake.write_format_b(s_inst.outbox / "good.txt", "PLT-000001", 96,
                        fake.datetime(2026, 12, 12, 9, 0), values)
    assert push_and_load(s_inst, s_srv, db) == {"loaded": 1}
    assert db.execute("SELECT COUNT(*) FROM results_with_samples").fetchone()[0] == 96
    archived = list(s_srv.archive.rglob("*good.txt"))
    assert len(archived) == 1
    assert archived[0].stat().st_mode & 0o222 == 0     # read-only
    assert (s_inst.sent / "good.txt").exists()          # instrument keeps its copy
    assert list(s_srv.landing.iterdir()) == []          # landing folder cleaned up


def test_same_file_twice_is_a_duplicate(pipeline):
    s_inst, s_srv, db, values = pipeline
    fake.write_format_b(s_inst.outbox / "a.txt", "PLT-000001", 96,
                        fake.datetime(2026, 12, 12, 9, 0), values)
    (s_inst.outbox / "b.txt").write_bytes((s_inst.outbox / "a.txt").read_bytes())
    assert push_and_load(s_inst, s_srv, db) == {"loaded": 1, "duplicate": 1}


def test_unfinished_file_is_not_sent(pipeline):
    s_inst, s_srv, db, values = pipeline
    s_inst.settle_seconds = 30
    (s_inst.outbox / "still_writing.csv").write_text("## Plate ID: PLT-000001\n")
    assert watcher.scan_once(s_inst) == 0               # too fresh, left alone


def test_checksum_mismatch_is_rejected(pipeline):
    s_inst, s_srv, db, values = pipeline
    fake.write_format_b(s_inst.outbox / "x.txt", "PLT-000001", 96,
                        fake.datetime(2026, 12, 12, 9, 0), values)
    old_enough(s_inst.outbox / "x.txt")
    watcher.scan_once(s_inst)
    with (s_srv.landing / "x.txt").open("a") as f:      # corrupt it "in transit"
        f.write("garbage")
    assert loader.run_once(s_srv, db) == {"rejected": 1}
    note = next(s_srv.errors.glob("*.error.txt")).read_text()
    assert "checksum mismatch" in note


def test_bad_files_are_rejected_with_reasons(pipeline):
    s_inst, s_srv, db, values = pipeline
    bad = dict(values, B03="#ERR")
    fake.write_format_b(s_inst.outbox / "err.txt", "PLT-000001", 96,
                        fake.datetime(2026, 12, 12, 9, 0), bad)
    fake.write_format_b(s_inst.outbox / "ghost.txt", "PLT-123456", 96,
                        fake.datetime(2026, 12, 12, 9, 0), values)
    assert push_and_load(s_inst, s_srv, db) == {"rejected": 2}
    errors = dict(db.execute("SELECT filename, error FROM raw_files"))
    assert "non-numeric" in errors["err.txt"]
    assert "not registered" in errors["ghost.txt"]
    assert db.execute("SELECT COUNT(*) FROM results").fetchone()[0] == 0
