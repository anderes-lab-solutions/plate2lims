"""
loader.py - runs on the LIMS / SERVER side.

Job: pick up files the instruments pushed into the landing folder, check
them, load the good ones into the (mock) LIMS database, and keep every raw
file forever, good or bad.

For each "<name>.done" marker in the landing folder:

    1. checksum   the data file must match the SHA-256 the instrument sent
    2. duplicate? the same bytes already loaded -> don't load twice
    3. parse      sniff the format, pull out header + well values
    4. validate   plate registered? right number of wells? numbers only?
    5. load       one database transaction: raw_files + runs + results
    6. file it    good -> archive/ (read-only)   bad -> errors/ + a .error.txt

Commands:
    python server/loader.py --config config/server.toml init
    python server/loader.py --config config/server.toml register-platemap demo_run/platemaps/*.csv
    python server/loader.py --config config/server.toml run --once
    python server/loader.py --config config/server.toml summary
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import logging
import os
import shutil
import sqlite3
import time
import tomllib
from datetime import datetime, timezone
from pathlib import Path

from parsers import ParseError, parse_export
from validate import validate

log = logging.getLogger("loader")
HERE = Path(__file__).parent


# --------------------------------------------------------------------------
# Setup
# --------------------------------------------------------------------------

class Settings:
    def __init__(self, path: Path):
        cfg = tomllib.loads(path.read_text())["server"]
        self.landing = Path(cfg["landing"])
        self.archive = Path(cfg["archive"])
        self.errors = Path(cfg["errors"])
        self.database = Path(cfg["database"])
        self.poll_seconds = float(cfg.get("poll_seconds", 5))


def connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(db_path)
    db.execute("PRAGMA foreign_keys = ON")
    return db


def init_db(db: sqlite3.Connection) -> None:
    db.executescript((HERE / "schema.sql").read_text())
    db.commit()


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


# --------------------------------------------------------------------------
# Plate maps: tell the LIMS what's on each plate BEFORE results arrive
# --------------------------------------------------------------------------

def register_platemap(db: sqlite3.Connection, csv_path: Path) -> str:
    with csv_path.open(newline="") as f:
        rows = list(csv.DictReader(f))
    plate_id = rows[0]["plate_id"]
    fmt = int(rows[0]["plate_format"])
    with db:  # one transaction: all wells or none
        db.execute("INSERT OR IGNORE INTO plates VALUES (?, ?, ?)",
                   (plate_id, fmt, utc_now().isoformat(timespec="seconds")))
        db.executemany(
            "INSERT OR REPLACE INTO plate_wells VALUES (?, ?, ?, ?, ?)",
            [(r["plate_id"], r["well"], r["sample_id"], float(r["conc_uM"]), r["role"])
             for r in rows])
    return f"{plate_id} ({fmt}-well, {len(rows)} wells)"


# --------------------------------------------------------------------------
# Processing one file
# --------------------------------------------------------------------------

def read_marker(marker: Path) -> dict[str, str]:
    """The .done marker is simple key=value lines written by the watcher."""
    out = {}
    for line in marker.read_text().splitlines():
        key, _, value = line.partition("=")
        out[key.strip()] = value.strip()
    return out


def route_to_errors(s: Settings, data: Path, marker: Path, reasons: list[str],
                    stamp: str) -> Path:
    """Move a bad file (and its marker) to errors/, with a note saying why."""
    s.errors.mkdir(parents=True, exist_ok=True)
    target = s.errors / f"{stamp}_{data.name}"
    shutil.move(str(data), target)
    (s.errors / f"{target.name}.error.txt").write_text(
        "This file was NOT loaded into the LIMS.\n\nReasons:\n"
        + "".join(f"  - {r}\n" for r in reasons)
        + "\nFix the cause, then re-export from the instrument PC.\n")
    marker.unlink(missing_ok=True)
    return target


def archive_path_for(s: Settings, data: Path, digest: str, when: datetime) -> Path:
    """archive/2026-12-13/<first 12 of checksum>_<original name>"""
    return s.archive / when.strftime("%Y-%m-%d") / f"{digest[:12]}_{data.name}"


def process_one(s: Settings, db: sqlite3.Connection, marker: Path) -> str:
    data = marker.with_suffix("")          # "x.csv.done" -> "x.csv"
    if not data.exists():
        log.warning("marker without data file, skipping for now: %s", marker.name)
        return "waiting"

    received = utc_now()
    stamp = received.strftime("%Y%m%dT%H%M%SZ")
    meta = read_marker(marker)
    digest = sha256_of(data)
    size = data.stat().st_size

    def record(status: str, stored: Path, error: str | None) -> int:
        cur = db.execute(
            "INSERT INTO raw_files (filename, sha256, bytes, instrument_id, received_at,"
            " status, stored_path, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (data.name, digest, size, meta.get("instrument"),
             received.isoformat(timespec="seconds"), status, str(stored), error))
        return cur.lastrowid

    def reject(reasons: list[str], status: str = "rejected") -> str:
        stored = route_to_errors(s, data, marker, reasons, stamp)
        with db:
            record(status, stored, "; ".join(reasons))
        log.warning("%s %s: %s", status.upper(), data.name, "; ".join(reasons))
        return status

    # 1. checksum: did the file arrive exactly as it left the instrument?
    if meta.get("sha256") != digest:
        return reject([f"checksum mismatch: instrument sent {meta.get('sha256', '?')[:12]}…, "
                       f"server computed {digest[:12]}… (corrupted in transit?)"])

    # 2. duplicate: these exact bytes are already in the LIMS
    prior = db.execute("SELECT filename FROM raw_files WHERE sha256 = ? AND status = 'loaded'",
                       (digest,)).fetchone()
    if prior:
        return reject([f"identical to already-loaded file {prior[0]!r} (same SHA-256)"],
                      status="duplicate")

    # 3. parse
    try:
        export = parse_export(data.read_text(encoding="utf-8", errors="strict"))
    except (ParseError, UnicodeDecodeError) as e:
        return reject([f"could not parse: {e}"])

    # 4. validate
    problems = validate(export, db)
    if problems:
        return reject(problems)

    # 5. load. Copy to archive first, then write to the DB in ONE transaction.
    #    If the DB step fails, nothing half-loaded is left behind.
    dest = archive_path_for(s, data, digest, received)
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(data, dest)
    try:
        with db:
            file_id = record("loaded", dest, None)
            run_id = db.execute(
                "INSERT INTO runs (file_id, plate_id, instrument_id, protocol, read_at,"
                " units, loaded_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (file_id, export.plate_id, export.instrument_id, export.protocol,
                 export.read_at, export.units, received.isoformat(timespec="seconds"))
            ).lastrowid
            db.executemany(
                "INSERT INTO results (run_id, plate_id, well, value) VALUES (?, ?, ?, ?)",
                [(run_id, export.plate_id, w, float(v)) for w, v in export.wells.items()])
    except sqlite3.Error as e:
        dest.unlink(missing_ok=True)
        return reject([f"database error while loading: {e}"])

    # 6. archived copy is the record now: make it read-only, clear the landing folder
    os.chmod(dest, 0o444)
    data.unlink()
    marker.unlink()
    log.info("LOADED %s -> run %d, plate %s, %d wells", data.name, run_id,
             export.plate_id, len(export.wells))
    return "loaded"


def run_once(s: Settings, db: sqlite3.Connection) -> dict[str, int]:
    counts: dict[str, int] = {}
    markers = sorted(s.landing.glob("*.done"))
    if not markers:
        log.info("landing folder empty: %s", s.landing)
    for marker in markers:
        result = process_one(s, db, marker)
        counts[result] = counts.get(result, 0) + 1
    return counts


# --------------------------------------------------------------------------
# A quick look at what's in the LIMS
# --------------------------------------------------------------------------

def summary(db: sqlite3.Connection) -> None:
    print("\nFiles received:")
    for status, n in db.execute(
            "SELECT status, COUNT(*) FROM raw_files GROUP BY status ORDER BY status"):
        print(f"  {status:<10} {n}")

    print("\nRuns loaded:")
    for row in db.execute(
            "SELECT ru.run_id, ru.plate_id, ru.protocol, ru.read_at, COUNT(r.well)"
            " FROM runs ru JOIN results r ON r.run_id = ru.run_id"
            " GROUP BY ru.run_id ORDER BY ru.run_id"):
        print("  run {}  {}  {:<18} read {}  {} wells".format(*row))

    print("\nPer-compound mean signal at the top dose (10 uM), linked via the plate map:")
    for row in db.execute(
            "SELECT plate_id, sample_id, ROUND(AVG(value)), COUNT(*)"
            " FROM results_with_samples WHERE role = 'sample' AND conc_uM = 10"
            " GROUP BY plate_id, sample_id ORDER BY plate_id, sample_id LIMIT 6"):
        print("  {}  {}  mean={:>9}  n={}".format(*row))

    print("\nRejected / duplicate files:")
    for name, status, err, path in db.execute(
            "SELECT filename, status, error, stored_path FROM raw_files"
            " WHERE status != 'loaded' ORDER BY file_id"):
        print(f"  [{status}] {name}\n      why:  {err}\n      kept: {path}")
    print()


# --------------------------------------------------------------------------
# Command line
# --------------------------------------------------------------------------

def main() -> None:
    ap = argparse.ArgumentParser(description="Server-side LIMS loader")
    ap.add_argument("--config", required=True, type=Path)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init", help="create the database tables")
    reg = sub.add_parser("register-platemap", help="load plate map CSV(s) into the LIMS")
    reg.add_argument("csv", nargs="+", type=Path)
    run = sub.add_parser("run", help="process the landing folder")
    run.add_argument("--once", action="store_true")
    sub.add_parser("summary", help="print what's in the LIMS")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s loader  %(levelname)s %(message)s")
    s = Settings(args.config)
    db = connect(s.database)
    init_db(db)  # safe to repeat: every CREATE uses IF NOT EXISTS

    if args.cmd == "init":
        log.info("database ready: %s", s.database)
    elif args.cmd == "register-platemap":
        for p in args.csv:
            log.info("registered plate %s", register_platemap(db, p))
    elif args.cmd == "summary":
        summary(db)
    elif args.cmd == "run":
        if args.once:
            log.info("done: %s", run_once(s, db))
            return
        while True:
            run_once(s, db)
            time.sleep(s.poll_seconds)


if __name__ == "__main__":
    main()
