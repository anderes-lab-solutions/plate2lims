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
import re
import shutil
import sqlite3
import time
import tomllib
from datetime import datetime, timezone
from pathlib import Path

try:
    from notify import NotificationEvent, WebhookNotifier, build_notifier
    from parsers import ParseError, parse_export
    from sinks import LimsSink, RunPayload, SinkError, WellResult, build_sink
    from validate import validate
except ImportError:
    from server.notify import NotificationEvent, WebhookNotifier, build_notifier
    from server.parsers import ParseError, parse_export
    from server.sinks import LimsSink, RunPayload, SinkError, WellResult, build_sink
    from server.validate import validate

log = logging.getLogger("loader")
HERE = Path(__file__).parent
_HEX64_RE = re.compile(r"^[0-9a-fA-F]{64}$")


# --------------------------------------------------------------------------
# Setup
# --------------------------------------------------------------------------

class Settings:
    def __init__(self, path: Path):
        cfg = tomllib.loads(path.read_text())
        self._init_from_dict(cfg)

    def _init_from_dict(self, cfg: dict) -> None:
        srv = cfg["server"]
        self.landing = Path(srv["landing"])
        self.archive = Path(srv["archive"])
        self.errors = Path(srv["errors"])
        self.database = Path(srv["database"])
        self.poll_seconds = float(srv.get("poll_seconds", 5))
        self.sink_config = dict(cfg.get("sink", {}))
        self.notify_config = dict(cfg.get("notify", {}))
        self.gcs_config = dict(cfg.get("gcs", {}))

    @classmethod
    def from_dict(cls, cfg: dict) -> "Settings":
        obj = cls.__new__(cls)
        obj._init_from_dict(cfg)
        return obj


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
    """
    Read a ``.done`` marker file. Supports ``key=value`` lines written by
    the watcher as well as a bare 64-character SHA-256 hex digest line.
    """
    lines = [ln.strip() for ln in marker.read_text().splitlines() if ln.strip()]
    if len(lines) == 1 and "=" not in lines[0] and _HEX64_RE.match(lines[0]):
        return {"sha256": lines[0].lower()}
    out = {}
    for line in lines:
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


def build_run_payload(
    db: sqlite3.Connection,
    export,
    *,
    filename: str,
    digest: str,
    size: int,
    stored_path: Path,
    received: datetime,
) -> RunPayload:
    """Join parsed well measurements with registered plate-map sample metadata."""
    fmt_row = db.execute(
        "SELECT plate_format FROM plates WHERE plate_id = ?",
        (export.plate_id,),
    ).fetchone()
    plate_format = int(fmt_row[0]) if fmt_row else len(export.wells)

    well_rows = db.execute(
        "SELECT well, sample_id, conc_uM, role FROM plate_wells WHERE plate_id = ?",
        (export.plate_id,),
    ).fetchall()
    well_meta = {w: (sample_id, conc_uM, role) for w, sample_id, conc_uM, role in well_rows}

    results = []
    for well, raw_value in sorted(export.wells.items()):
        sample_id, conc_uM, role = well_meta.get(well, ("", None, ""))
        results.append(
            WellResult(
                plate_barcode=export.plate_id,
                well=well,
                compound_id=sample_id,
                dose=conc_uM,
                value=float(raw_value),
                role=role,
            )
        )

    return RunPayload(
        filename=filename,
        sha256=digest,
        bytes=size,
        stored_path=str(stored_path),
        plate_barcode=export.plate_id,
        plate_format=plate_format,
        instrument_id=export.instrument_id,
        protocol=export.protocol,
        read_at=export.read_at,
        units=export.units,
        loaded_at=received.isoformat(timespec="seconds"),
        results=results,
    )


def process_one(
    s: Settings,
    db: sqlite3.Connection,
    marker: Path,
    *,
    sink: LimsSink | None = None,
    notifier: WebhookNotifier | None = None,
) -> str:
    data = marker.with_suffix("")          # "x.csv.done" -> "x.csv"
    if not data.exists():
        log.warning("marker without data file, skipping for now: %s", marker.name)
        return "waiting"

    active_sink = sink or build_sink(getattr(s, "sink_config", None), db)
    active_notifier = notifier if notifier is not None else build_notifier(getattr(s, "notify_config", None))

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
        if active_notifier is not None:
            active_notifier.notify(
                NotificationEvent(
                    status=status,
                    filename=data.name,
                    reasons=list(reasons),
                    stored_path=str(stored),
                )
            )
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

    # 5. load. Copy to archive first, then write through the configured sink.
    #    If the sink step fails, nothing half-loaded is left behind.
    dest = archive_path_for(s, data, digest, received)
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(data, dest)
    payload = build_run_payload(
        db,
        export,
        filename=data.name,
        digest=digest,
        size=size,
        stored_path=dest,
        received=received,
    )
    try:
        write_result = active_sink.write_run(payload)
        if not active_sink.handles_raw_files_record:
            with db:
                record("loaded", dest, None)
    except (SinkError, sqlite3.Error) as e:
        dest.unlink(missing_ok=True)
        return reject([str(e)])

    # 6. archived copy is the record now: make it read-only, clear the landing folder
    os.chmod(dest, 0o444)
    data.unlink()
    marker.unlink()
    if active_sink.handles_raw_files_record and isinstance(write_result, int):
        log.info("LOADED %s -> run %d, plate %s, %d wells", data.name, write_result,
                 export.plate_id, len(export.wells))
    else:
        log.info("LOADED %s -> sink=%s, plate %s, %d wells", data.name, write_result,
                 export.plate_id, len(export.wells))
    if active_notifier is not None:
        active_notifier.notify(
            NotificationEvent(
                status="loaded",
                filename=data.name,
                plate_id=export.plate_id,
                plate_format=payload.plate_format,
                well_count=len(export.wells),
                protocol=export.protocol,
                stored_path=str(dest),
            )
        )
    return "loaded"


def run_once(
    s: Settings,
    db: sqlite3.Connection,
    *,
    sink: LimsSink | None = None,
    notifier: WebhookNotifier | None = None,
) -> dict[str, int]:
    counts: dict[str, int] = {}
    markers = sorted(s.landing.glob("*.done"))
    if not markers:
        log.info("landing folder empty: %s", s.landing)
    for marker in markers:
        result = process_one(s, db, marker, sink=sink, notifier=notifier)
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
