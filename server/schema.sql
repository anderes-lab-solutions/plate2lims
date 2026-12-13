-- schema.sql - the mock LIMS. SQLite stands in for a real LIMS database.
--
-- How the tables link up:
--
--   plates ──< plate_wells          (what SHOULD be on each plate: sample, dose, role)
--     │
--     └──< runs ──< results          (what the reader MEASURED, one row per well)
--            │
--            └── raw_files           (every file received, good or bad, with checksum)
--
-- A result row is tied to a sample by (plate_id, well) -> plate_wells.

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS plates (
    plate_id      TEXT PRIMARY KEY,            -- the barcode on the plate
    plate_format  INTEGER NOT NULL CHECK (plate_format IN (96, 384)),
    registered_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS plate_wells (
    plate_id  TEXT NOT NULL REFERENCES plates(plate_id),
    well      TEXT NOT NULL,                   -- A01 .. P24
    sample_id TEXT NOT NULL,                   -- compound / control ID
    conc_uM   REAL,
    role      TEXT NOT NULL,                   -- sample, neg_ctrl, pos_ctrl, empty
    PRIMARY KEY (plate_id, well)
);

-- Every file that arrives gets a row here, even rejected ones (audit trail).
CREATE TABLE IF NOT EXISTS raw_files (
    file_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    filename      TEXT NOT NULL,
    sha256        TEXT NOT NULL,
    bytes         INTEGER NOT NULL,
    instrument_id TEXT,
    received_at   TEXT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('loaded', 'rejected', 'duplicate')),
    stored_path   TEXT NOT NULL,               -- where the raw file now lives (archive/ or errors/)
    error         TEXT
);
-- Only one LOADED file per checksum: the same bytes can't be loaded twice.
CREATE UNIQUE INDEX IF NOT EXISTS one_load_per_checksum
    ON raw_files(sha256) WHERE status = 'loaded';

CREATE TABLE IF NOT EXISTS runs (
    run_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id       INTEGER NOT NULL UNIQUE REFERENCES raw_files(file_id),
    plate_id      TEXT NOT NULL REFERENCES plates(plate_id),
    instrument_id TEXT NOT NULL,
    protocol      TEXT NOT NULL,
    read_at       TEXT NOT NULL,
    units         TEXT,
    loaded_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS results (
    run_id   INTEGER NOT NULL REFERENCES runs(run_id),
    plate_id TEXT NOT NULL,
    well     TEXT NOT NULL,
    value    REAL NOT NULL,
    PRIMARY KEY (run_id, well),
    FOREIGN KEY (plate_id, well) REFERENCES plate_wells(plate_id, well)
);

-- Handy view: measured value next to what was in the well.
CREATE VIEW IF NOT EXISTS results_with_samples AS
SELECT r.run_id, ru.read_at, ru.protocol, r.plate_id, r.well,
       pw.sample_id, pw.conc_uM, pw.role, r.value, ru.units, rf.filename, rf.sha256
FROM results r
JOIN runs ru        ON ru.run_id = r.run_id
JOIN raw_files rf   ON rf.file_id = ru.file_id
JOIN plate_wells pw ON pw.plate_id = r.plate_id AND pw.well = r.well;
