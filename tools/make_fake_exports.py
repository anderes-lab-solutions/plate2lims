"""
make_fake_exports.py - generate FAKE plate-reader export files and plate maps.

Nothing here is real lab data. It makes:

  * plate maps (which sample sits in which well) that we "register" in the
    mock LIMS before any results arrive, like a real lab would, and
  * instrument export files in two different made-up formats, the way two
    different plate readers in one lab rarely agree on a file layout:

      Format A  "long CSV"   - one row per well (Well,Value)
      Format B  "grid TXT"   - tab-separated plate picture (rows A-H/P x cols 1-12/24)

  * a few deliberately BAD exports, so you can watch the loader reject them:
      - a plate barcode the LIMS has never heard of
      - a file cut off part way through (only some wells present)
      - a value the reader wrote as "#ERR" instead of a number
      - a second copy of a good file (same bytes, new name) -> duplicate

Usage:
    python tools/make_fake_exports.py --out demo_run
"""

from __future__ import annotations

import argparse
import random
from datetime import datetime, timedelta
from pathlib import Path

# --- Plate geometry -------------------------------------------------------

PLATE_SHAPES = {
    96: (8, 12),    # rows A-H, columns 1-12
    384: (16, 24),  # rows A-P, columns 1-24
}


def well_names(fmt: int) -> list[str]:
    """Return well names in row order: A01, A02, ... for a 96 or 384 plate."""
    n_rows, n_cols = PLATE_SHAPES[fmt]
    return [f"{chr(65 + r)}{c + 1:02d}" for r in range(n_rows) for c in range(n_cols)]


# --- Plate maps -----------------------------------------------------------

def build_plate_map(plate_id: str, fmt: int, compounds: list[str]) -> list[dict]:
    """
    Lay out a simple dose-response plate:
      * column 1  = negative control (DMSO only, full signal)
      * last col  = positive control (kills cells, low signal)
      * each other row/column block = one compound, 10-point 1:3 dilution
    """
    n_rows, n_cols = PLATE_SHAPES[fmt]
    top_conc_uM = 10.0
    rows = []
    for r in range(n_rows):
        compound = compounds[r % len(compounds)]
        for c in range(n_cols):
            well = f"{chr(65 + r)}{c + 1:02d}"
            if c == 0:
                role, sample, conc = "neg_ctrl", "DMSO", 0.0
            elif c == n_cols - 1:
                role, sample, conc = "pos_ctrl", "STAURO", 1.0
            else:
                # columns 2..(n-1) repeat a 10-point series left to right
                step = (c - 1) % 10
                role, sample = "sample", compound
                conc = round(top_conc_uM / (3 ** step), 6)
            rows.append({"plate_id": plate_id, "plate_format": fmt, "well": well,
                         "sample_id": sample, "conc_uM": conc, "role": role})
    return rows


def write_plate_map(path: Path, rows: list[dict]) -> None:
    header = "plate_id,plate_format,well,sample_id,conc_uM,role\n"
    lines = [f"{r['plate_id']},{r['plate_format']},{r['well']},{r['sample_id']},"
             f"{r['conc_uM']},{r['role']}\n" for r in rows]
    path.write_text(header + "".join(lines))


# --- Fake signal ----------------------------------------------------------

def fake_signal(row: dict, rng: random.Random, top: float, bottom: float) -> float:
    """4-parameter logistic curve + noise, so the numbers look like a real assay."""
    if row["role"] == "neg_ctrl":
        mean = top
    elif row["role"] == "pos_ctrl":
        mean = bottom
    else:
        # each compound gets its own fake IC50 based on its name
        ic50 = 0.05 * (1 + (sum(map(ord, row["sample_id"])) % 40))
        conc = row["conc_uM"]
        mean = bottom + (top - bottom) / (1 + (conc / ic50) ** 1.1)
    return max(0.0, rng.gauss(mean, mean * 0.04))


# --- Export writers (the two made-up instrument formats) ------------------

def write_format_a(path: Path, plate_id: str, read_time: datetime,
                   values: dict[str, float], instrument: str = "READER-01",
                   keep_wells: int | None = None) -> None:
    """Format A: '##' header lines, then Well,Value rows. Luminescence in RLU."""
    lines = [
        f"## Instrument: {instrument}",
        "## Protocol: CTG_Viability_384",
        f"## Plate ID: {plate_id}",
        f"## Read Time: {read_time.isoformat(timespec='seconds')}",
        "## Units: RLU",
        "Well,Value",
    ]
    items = list(values.items())
    if keep_wells is not None:          # simulate a file cut off mid-write
        items = items[:keep_wells]
    lines += [f"{w},{v if isinstance(v, str) else round(v)}" for w, v in items]
    path.write_text("\n".join(lines) + "\n")


def write_format_b(path: Path, plate_id: str, fmt: int, read_time: datetime,
                   values: dict[str, float], instrument: str = "READER-02") -> None:
    """Format B: key<TAB>value header, blank line, then a plate grid."""
    n_rows, n_cols = PLATE_SHAPES[fmt]
    lines = [
        f"Instrument ID\t{instrument}",
        "Protocol\tHTRF_pERK_Ratio",
        f"Plate Barcode\t{plate_id}",
        f"Date\t{read_time.strftime('%m/%d/%Y')}",
        f"Time\t{read_time.strftime('%H:%M:%S')}",
        "",
        "\t" + "\t".join(str(c + 1) for c in range(n_cols)),
    ]
    for r in range(n_rows):
        letter = chr(65 + r)
        cells = []
        for c in range(n_cols):
            v = values[f"{letter}{c + 1:02d}"]
            cells.append(v if isinstance(v, str) else f"{v:.0f}")
        lines.append(letter + "\t" + "\t".join(cells))
    path.write_text("\n".join(lines) + "\n")


# --- Main -----------------------------------------------------------------

def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="demo_run", help="folder to write into")
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    out = Path(args.out)
    maps_dir = out / "platemaps"
    outbox = out / "instrument" / "outbox"
    maps_dir.mkdir(parents=True, exist_ok=True)
    outbox.mkdir(parents=True, exist_ok=True)

    compounds = [f"CMPD-{i:04d}" for i in range(1, 9)]
    t0 = datetime(2026, 12, 12, 9, 30, 0)

    # Three plates that the LIMS knows about.
    plates = [("PLT-000101", 384), ("PLT-000102", 384), ("PLT-000201", 96)]
    maps = {}
    for pid, fmt in plates:
        rows = build_plate_map(pid, fmt, compounds)
        maps[pid] = rows
        write_plate_map(maps_dir / f"platemap_{pid}.csv", rows)

    def values_for(pid: str, top: float, bottom: float) -> dict[str, float]:
        return {r["well"]: fake_signal(r, rng, top, bottom) for r in maps[pid]}

    # --- GOOD files -------------------------------------------------------
    good_a = outbox / "CTG_PLT-000101_20261212_093000.csv"
    write_format_a(good_a, "PLT-000101", t0, values_for("PLT-000101", 850_000, 9_000))

    write_format_a(outbox / "CTG_PLT-000102_20261212_094500.csv", "PLT-000102",
                   t0 + timedelta(minutes=15), values_for("PLT-000102", 820_000, 8_500))

    write_format_b(outbox / "HTRF_PLT-000201_20261212_101000.txt", "PLT-000201", 96,
                   t0 + timedelta(minutes=40), values_for("PLT-000201", 22_000, 3_000))

    # --- BAD files --------------------------------------------------------
    # 1) barcode the LIMS has never registered (typo'd label, wrong plate...)
    ghost = {w: rng.uniform(1e4, 9e5) for w in well_names(384)}
    write_format_a(outbox / "CTG_PLT-999999_20261212_103000.csv", "PLT-999999",
                   t0 + timedelta(hours=1), ghost)

    # 2) file cut off part way through (PC crashed / disk full while writing)
    write_format_a(outbox / "CTG_PLT-000102_20261212_110000_rerun.csv", "PLT-000102",
                   t0 + timedelta(hours=1, minutes=30),
                   values_for("PLT-000102", 820_000, 8_500), keep_wells=200)

    # 3) reader wrote an error code instead of a number in one well
    vals = values_for("PLT-000201", 22_000, 3_000)
    vals["D07"] = "#ERR"
    write_format_b(outbox / "HTRF_PLT-000201_20261212_113000_rerun.txt", "PLT-000201", 96,
                   t0 + timedelta(hours=2), vals)

    # 4) exact copy of a good file under a new name (someone re-exported it)
    (outbox / "CTG_PLT-000101_20261212_093000_reexport.csv").write_bytes(good_a.read_bytes())

    print(f"Wrote {len(plates)} plate maps to {maps_dir}")
    print(f"Wrote {len(list(outbox.iterdir()))} export files to {outbox}")


if __name__ == "__main__":
    main()
