"""
validate.py - decide whether a parsed export is fit to load into the LIMS.

Each check adds a plain-English problem to a list. If the list is empty the
file is good. We collect ALL problems instead of stopping at the first one,
so whoever fixes the file sees everything that's wrong in one go.
"""

from __future__ import annotations

import re
import sqlite3
from datetime import datetime

from parsers import ParsedExport

PLATE_ID_PATTERN = re.compile(r"^PLT-\d{6}$")   # our (made-up) barcode format
EXPECTED_WELLS = {96: 96, 384: 384}


def validate(export: ParsedExport, db: sqlite3.Connection) -> list[str]:
    problems: list[str] = []

    # 1. Header fields we can't do without
    for field_name in ("plate_id", "instrument_id", "protocol", "read_at"):
        if not getattr(export, field_name):
            problems.append(f"missing header field: {field_name}")

    # 2. Barcode looks right AND the plate is registered in the LIMS
    plate_format = None
    if export.plate_id:
        if not PLATE_ID_PATTERN.match(export.plate_id):
            problems.append(f"plate ID {export.plate_id!r} doesn't match PLT-######")
        row = db.execute("SELECT plate_format FROM plates WHERE plate_id = ?",
                         (export.plate_id,)).fetchone()
        if row is None:
            problems.append(f"plate {export.plate_id} is not registered in the LIMS "
                            "(no plate map loaded for it)")
        else:
            plate_format = row[0]

    # 3. Read time is a real date
    if export.read_at:
        try:
            datetime.fromisoformat(export.read_at)
        except ValueError:
            problems.append(f"read time {export.read_at!r} is not a valid date/time")

    # 4. Right number of wells, and they match the plate map
    if plate_format is not None:
        expected = EXPECTED_WELLS[plate_format]
        if len(export.wells) != expected:
            problems.append(f"expected {expected} wells for a {plate_format}-well plate, "
                            f"found {len(export.wells)} (file truncated?)")
        mapped = {w for (w,) in db.execute(
            "SELECT well FROM plate_wells WHERE plate_id = ?", (export.plate_id,))}
        unknown = sorted(set(export.wells) - mapped)
        if unknown:
            problems.append(f"{len(unknown)} wells not on the plate map, e.g. {unknown[:3]}")

    # 5. Every value is a number, and not negative
    bad = []
    for well, value in export.wells.items():
        try:
            if float(value) < 0:
                bad.append(f"{well}={value}")
        except ValueError:
            bad.append(f"{well}={value!r}")
    if bad:
        problems.append(f"{len(bad)} non-numeric or negative values, e.g. {bad[:3]}")

    if not export.wells:
        problems.append("no well data found")

    return problems
