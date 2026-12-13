"""
parsers.py - turn each instrument's export format into ONE common shape.

Every parser returns a ParsedExport:
    metadata: plate_id, instrument_id, protocol, read_at (ISO text), units
    wells:    {"A01": "12345", "A02": "12011", ...}   values still as TEXT

Values stay as text on purpose: checking that they are numbers is the
validator's job (validate.py), so a bad value becomes a clear error message
instead of a crash halfway through parsing.

Adding a new instrument = write one more parse_* function and add it to
PARSERS with a test that recognises its files.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


class ParseError(Exception):
    """The file doesn't look like any format we know."""


@dataclass
class ParsedExport:
    format_name: str
    plate_id: str = ""
    instrument_id: str = ""
    protocol: str = ""
    read_at: str = ""
    units: str = ""
    wells: dict[str, str] = field(default_factory=dict)


# --------------------------------------------------------------------------
# Format A: "## Key: value" header, then a Well,Value table
# --------------------------------------------------------------------------

def looks_like_format_a(text: str) -> bool:
    return text.startswith("## ") and "\nWell,Value" in text


def parse_format_a(text: str) -> ParsedExport:
    out = ParsedExport(format_name="A_long_csv")
    in_table = False
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("## "):
            key, _, value = line[3:].partition(":")
            key, value = key.strip().lower(), value.strip()
            if key == "plate id":
                out.plate_id = value
            elif key == "instrument":
                out.instrument_id = value
            elif key == "protocol":
                out.protocol = value
            elif key == "read time":
                out.read_at = value
            elif key == "units":
                out.units = value
        elif line == "Well,Value":
            in_table = True
        elif in_table:
            well, _, value = line.partition(",")
            out.wells[normalise_well(well)] = value.strip()
    return out


# --------------------------------------------------------------------------
# Format B: "Key<TAB>value" header, blank line, then a plate grid
# --------------------------------------------------------------------------

def looks_like_format_b(text: str) -> bool:
    return text.startswith("Instrument ID\t")


def parse_format_b(text: str) -> ParsedExport:
    out = ParsedExport(format_name="B_grid_txt", units="ratio")
    lines = text.splitlines()
    header: dict[str, str] = {}
    i = 0
    # header block runs until the first blank line
    while i < len(lines) and lines[i].strip():
        key, _, value = lines[i].partition("\t")
        header[key.strip().lower()] = value.strip()
        i += 1
    out.plate_id = header.get("plate barcode", "")
    out.instrument_id = header.get("instrument id", "")
    out.protocol = header.get("protocol", "")
    # this reader splits date and time and uses US month/day order
    if "date" in header and "time" in header:
        try:
            dt = datetime.strptime(f"{header['date']} {header['time']}", "%m/%d/%Y %H:%M:%S")
            out.read_at = dt.isoformat()
        except ValueError:
            out.read_at = ""  # validator will complain

    # skip blank lines, then the column-number row
    while i < len(lines) and not lines[i].strip():
        i += 1
    if i >= len(lines):
        return out
    col_numbers = [c for c in lines[i].split("\t") if c.strip()]
    i += 1
    for line in lines[i:]:
        if not line.strip():
            continue
        parts = line.split("\t")
        row_letter, cells = parts[0].strip(), parts[1:]
        for col, value in zip(col_numbers, cells):
            out.wells[normalise_well(f"{row_letter}{col}")] = value.strip()
    return out


# --------------------------------------------------------------------------
# Shared bits
# --------------------------------------------------------------------------

def normalise_well(well: str) -> str:
    """'a1', 'A1', 'A01' -> 'A01' so every format agrees on well names."""
    well = well.strip().upper()
    if len(well) < 2 or not well[0].isalpha() or not well[1:].isdigit():
        return well  # leave odd values alone; the validator will flag them
    return f"{well[0]}{int(well[1:]):02d}"


PARSERS = [
    (looks_like_format_a, parse_format_a),
    (looks_like_format_b, parse_format_b),
]


def parse_export(text: str) -> ParsedExport:
    """Pick the right parser by sniffing the file's first lines."""
    for looks_like, parse in PARSERS:
        if looks_like(text):
            return parse(text)
    raise ParseError("unrecognised file format (no parser matched the header)")
