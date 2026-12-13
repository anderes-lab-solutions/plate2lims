# plate2lims

**Getting plate-reader exports off the instrument PC and into a LIMS: automatically, securely, and with nothing lost.**

A small, working mock of a very common lab data chore. A plate reader writes a results file to its PC. Someone has to get that file to the right place, check it, and attach the numbers to the right plate and samples. In many labs that "someone" is a person with a USB stick, a shared drive, and a spreadsheet.

This project automates it end to end:

1. A **watcher** on the instrument PC notices when an export is finished and pushes it over **SFTP** to a landing folder on the server.
2. A **loader** on the server checks each file, loads the good ones into a **LIMS database** (SQLite stands in for the real one), links every well to its plate and sample, archives the raw file, and sends bad files to an **errors** folder with a note explaining why.

> All data here is **synthetic**, made by `tools/make_fake_exports.py`. The instrument formats are made up and don't copy any real vendor's format.
> Scope: data-workflow automation only. Nothing here controls lab hardware.

---

## The picture

```mermaid
flowchart LR
    subgraph LAB["Lab network: instrument PC"]
        R[Plate reader software] -->|writes export| O[(outbox/)]
        O --> W[watcher.py<br/>wait until file stops changing<br/>SHA-256 checksum]
        W -->|keeps a copy| S[(sent/)]
        W --> L[transfer_log.csv]
    end

    W ==>|"SFTP, outbound only<br/>SSH key, host key checked<br/>upload .part → rename → .done marker"| IN

    subgraph SRV["LIMS server"]
        IN[(landing/incoming/<br/>SFTP-only account, jailed)] --> LD[loader.py]
        LD -->|1 checksum matches?<br/>2 already loaded?<br/>3 parse format A or B<br/>4 validate| D{OK?}
        D -->|yes| DB[(LIMS database<br/>raw_files · runs · results<br/>linked to plate_wells)]
        D -->|yes| AR[(archive/<br/>read-only raw file)]
        D -->|no| ER[(errors/<br/>file + .error.txt)]
        PM[Plate maps<br/>registered first] --> DB
    end
```

Plain-text version, if Mermaid doesn't render where you are:

```
 INSTRUMENT PC (lab network)                         LIMS SERVER
 ───────────────────────────                         ─────────────────────────────────────
 reader software                                     landing/incoming/   (SFTP-only, jailed)
      │ writes                                              │
      ▼                                                     ▼
 outbox/ ──► watcher.py ══ SFTP push (outbound) ══►   loader.py
               │  waits for file to settle                  │ checksum ─ duplicate? ─ parse ─ validate
               │  SHA-256                                    ├──► OK  ──► LIMS DB (runs, results ↔ plate map)
               │  .part → rename → .done                     │            archive/  (raw file, read-only)
               ├──► sent/  (local copy kept)                 └──► BAD ──► errors/   (raw file + reason)
               └──► transfer_log.csv
```

---

## Try it

Needs Python 3.12+.

```bash
pip install -r requirements.txt

# Simulated transfer: runs anywhere, no SSH server needed
bash tools/run_demo.sh local

# Real SFTP: starts a locked-down sshd on 127.0.0.1:2222 (Linux, needs sudo + openssh-server)
sudo bash tools/run_demo.sh sftp
sudo bash tools/security_checks.sh      # proves the SFTP account can't do anything else

python -m pytest -q                     # 9 tests
```

A full captured run (real SFTP) is in [`docs/demo_output.txt`](docs/demo_output.txt). The short version: 7 exports go in. 3 load (864 well results, each linked to its compound and dose). 4 get caught: a duplicate, a truncated file, an unknown barcode, and an `#ERR` value. No file is lost.

---

## Walkthrough, in plain language

### 0. Before any results: the LIMS knows the plates
A real lab registers a plate when it's made: barcode, format, and which compound and dose is in each well. Here that's `register-platemap`, which loads CSVs into the `plates` and `plate_wells` tables. Results that arrive later get matched to this map by **plate barcode + well**. That's how a number like `42737` turns into "CMPD-0001 at 10 µM on PLT-000101."

### 1. The instrument finishes a read
The reader software saves a file into `outbox/`. There are two made-up formats, because two readers in one lab never agree:

| | Format A (`.csv`) | Format B (`.txt`) |
|---|---|---|
| Header | `## Plate ID: PLT-000101` | `Plate Barcode<TAB>PLT-000201` |
| Date | ISO `2026-12-12T09:30:00` | US `12/12/2026` + separate time |
| Data | one row per well (`A01,123456`) | a plate-shaped grid |

### 2. The watcher decides the file is *finished*
Most reader software never says "done." So `watcher.py` waits until the file's size and modified time haven't changed for `settle_seconds`. It also checks that the file isn't locked, and it ignores temp files (`*.tmp`, `~$*`). Sending a half-written file is the classic bug this prevents.

### 3. The watcher pushes it, carefully
- Computes a **SHA-256 checksum**, a fingerprint of the exact bytes.
- Uploads as `name.part`, checks the size, then **renames** it to `name`. The server never sees half a file.
- Writes `name.done` containing the checksum. **The loader only touches files that have a `.done` marker.**
- Moves the local file to `sent/` (kept, never deleted) and appends a line to `transfer_log.csv`.
- If the network is down, it retries with back-off. A failed file stays in `outbox/` and is tried again on the next scan.

### 4. The loader checks it
For each `.done` marker, in order:

1. **Checksum**: does the file on the server match the fingerprint the instrument sent? If not, it was damaged in transit.
2. **Duplicate**: have these exact bytes already been loaded (someone re-exported or re-sent)? Then don't load them twice.
3. **Parse**: sniff which format it is and pull out the header and well values.
4. **Validate**: are the header fields present? Is the barcode the right shape *and* registered? Is the well count right for the plate (catches truncated files)? Are all the values numbers?

`validate.py` collects **every** problem, not just the first, so whoever fixes the file sees the whole list at once.

### 5. Good file → LIMS + archive
The raw file is copied to `archive/<date>/<checksum>_<name>` and made **read-only**. Then `raw_files`, `runs` and `results` are written in **one database transaction**: either everything loads or nothing does. The view `results_with_samples` shows each measured value next to its sample, dose and role.

### 6. Bad file → errors/, with a reason
The file is moved to `errors/` next to a `.error.txt` such as:

```
This file was NOT loaded into the LIMS.
Reasons:
  - expected 384 wells for a 384-well plate, found 200 (file truncated?)
```

It's also logged in `raw_files` with status `rejected` or `duplicate`, so the database is a complete record of **every file that ever arrived**, not just the good ones.

---

## Security notes

| Choice | Why it matters |
|---|---|
| **Outbound push only** | The instrument PC *calls out* to the server. Nothing has to reach *into* the lab network, so there's no inbound firewall hole to the instrument and its often old, rarely patched Windows install. |
| **Dedicated SFTP-only account** (`labdrop`) | It has no shell, can't run commands, and can't tunnel (`ForceCommand internal-sftp`, forwarding off). If its key leaks, the worst case is someone dropping files into one folder, and the loader validates everything anyway. |
| **Jailed** (`ChrootDirectory`) | The account sees only its own folder and can write only to `incoming/`. The rest of the server is invisible to it. |
| **SSH keys, passwords off** | There's no password to guess, phish or leave on a sticky note. The private key lives only on the instrument PC, and only the public half goes on the server. Revoke a PC by deleting one line. |
| **Host key checked** (`known_hosts`, `RejectPolicy`) | The watcher refuses to send to a server it doesn't recognise, so data can't be quietly redirected to an impostor. |
| **Checksums end to end** | You can prove that the file in the LIMS is byte-for-byte what the instrument wrote. |
| **Raw file always kept** | Instrument copy in `sent/`, server copy in `archive/` (read-only) or `errors/`. Parsed numbers can always be traced back to and re-derived from the original. |
| **Atomic hand-off** (`.part` → rename → `.done`) | No partial files are ever processed. |

`tools/security_checks.sh` tests the first five rows against the running demo server. All six of its checks pass in [`docs/demo_output.txt`](docs/demo_output.txt).

---

## Project layout

```
instrument/watcher.py         runs on the instrument PC
server/loader.py              runs on the server: the pipeline steps + CLI
server/parsers.py             one parser per instrument format → one common shape
server/validate.py            the checks, in plain English
server/schema.sql             the mock LIMS tables and how they link
config/*.toml                 settings for each side (sftp or local mode)
tools/make_fake_exports.py    synthetic plate maps + good and bad exports
tools/setup_local_sftp.sh     throwaway locked-down sshd for the demo
tools/run_demo.sh             the whole thing end to end
tools/security_checks.sh      proves the SFTP account is locked down
tests/                        pytest, using the local transfer mode
```

## What a real deployment would add

- **Instrument PC (usually Windows)**: run the watcher as a service or Scheduled Task, use longer `settle_seconds` (30 to 60 s), and store the key with tight file permissions. Some sites use WinSCP scripting instead of Python. The pattern is the same.
- **A real LIMS**: swap the SQLite inserts for the LIMS's API or import tables. The parse and validate steps stay as they are.
- **Alerting**: email or chat someone when a file lands in `errors/` or the watcher can't connect.
- **Regulated (GxP) labs**: audit trails, user attribution, validated software and retention rules come into play. The keep-everything and checksum design here is a good starting point, but it isn't a compliance claim.
- **More formats**: add a `parse_*` function in `parsers.py` and a test.

## License

MIT. All data is synthetic.
