"""
watcher.py - runs on the INSTRUMENT PC.

Job: notice when the plate reader has finished writing an export file, push
it to the LIMS landing folder over SFTP, and keep a record of what was sent.

The flow for one file:

    outbox/  --(file stops changing)-->  checksum it
             --(upload as name.part)-->  rename to name   (server never sees half a file)
             --(upload name.done)----->  marker holding the checksum = "this one is complete"
             --(move to sent/)-------->  local copy kept, never deleted
             --(append a line)-------->  transfer_log.csv

Design choices worth knowing (see README for the longer version):
  * PUSH, not pull. The instrument PC only makes OUTBOUND connections. Nothing
    on the lab network has to accept connections from outside.
  * The SFTP account uses an SSH key, not a password, and the server only
    lets that account do SFTP into one folder.
  * We check the server's host key against a known_hosts file, so we can't be
    tricked into sending data to an impostor.
  * The raw file is never changed. We only copy it and record its SHA-256.

Usage:
    python instrument/watcher.py --config config/instrument.toml --once
    python instrument/watcher.py --config config/instrument.toml          # keep watching
"""

from __future__ import annotations

import argparse
import csv
import fnmatch
import hashlib
import logging
import shutil
import time
import tomllib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("watcher")

# Files that instruments / Windows / Excel create while still writing.
IGNORE_PATTERNS = ["*.tmp", "*.part", "~$*", "*.lock", "*.done"]


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------

def sha256_of(path: Path) -> str:
    """Fingerprint of the file's bytes. Same bytes -> same 64-character string."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class Settings:
    instrument_id: str
    outbox: Path
    sent: Path
    log_file: Path
    patterns: list[str]
    settle_seconds: float
    poll_seconds: float
    transfer: dict

    @classmethod
    def load(cls, path: Path) -> "Settings":
        cfg = tomllib.loads(path.read_text())
        inst = cfg["instrument"]
        return cls(
            instrument_id=inst["id"],
            outbox=Path(inst["outbox"]),
            sent=Path(inst["sent"]),
            log_file=Path(inst["transfer_log"]),
            patterns=inst.get("file_patterns", ["*.csv", "*.txt"]),
            settle_seconds=float(inst.get("settle_seconds", 10)),
            poll_seconds=float(inst.get("poll_seconds", 5)),
            transfer=cfg["transfer"],
        )


# --------------------------------------------------------------------------
# Step 1: is the file finished?
# --------------------------------------------------------------------------

def is_candidate(path: Path, patterns: list[str]) -> bool:
    """Right file type, and not a temp/lock file."""
    name = path.name
    if any(fnmatch.fnmatch(name, p) for p in IGNORE_PATTERNS):
        return False
    return path.is_file() and any(fnmatch.fnmatch(name.lower(), p) for p in patterns)


def is_finished(path: Path, settle_seconds: float) -> bool:
    """
    Most plate-reader software gives no "I'm done" signal. The usual trick:
    the file is finished once its size and modified-time stop changing for a
    while. We also try to open it for append, which fails on Windows if the
    instrument software still has it locked.
    """
    st1 = path.stat()
    age = time.time() - st1.st_mtime
    if age < settle_seconds:
        return False  # touched too recently, check again next round
    if st1.st_size == 0:
        return False
    try:
        with path.open("ab"):
            pass
    except PermissionError:
        return False
    st2 = path.stat()
    return (st1.st_size, st1.st_mtime) == (st2.st_size, st2.st_mtime)


# --------------------------------------------------------------------------
# Step 2: send it. Two interchangeable "transports" with the same 3 methods.
# --------------------------------------------------------------------------

class SftpTransport:
    """Real SFTP push using paramiko (pure-Python SSH library)."""

    def __init__(self, t: dict):
        import paramiko  # imported here so "local" mode works without it

        self.remote_dir = t.get("remote_dir", "/incoming").rstrip("/")
        self.client = paramiko.SSHClient()
        # Only trust servers we already know. An unknown or CHANGED host key
        # is refused instead of silently accepted.
        self.client.load_host_keys(t["known_hosts"])
        self.client.set_missing_host_key_policy(paramiko.RejectPolicy())
        self.client.connect(
            hostname=t["host"],
            port=int(t.get("port", 22)),
            username=t["username"],
            key_filename=t["key_file"],
            allow_agent=False,
            look_for_keys=False,   # use exactly the key in the config, nothing else
            timeout=15,
        )
        self.sftp = self.client.open_sftp()

    def put(self, local: Path, remote_name: str) -> int:
        """Upload, then return the size the server reports (to compare)."""
        remote = f"{self.remote_dir}/{remote_name}"
        self.sftp.put(str(local), remote)
        return self.sftp.stat(remote).st_size

    def rename(self, old: str, new: str) -> None:
        self.sftp.posix_rename(f"{self.remote_dir}/{old}", f"{self.remote_dir}/{new}")

    def write_text(self, remote_name: str, text: str) -> None:
        with self.sftp.open(f"{self.remote_dir}/{remote_name}", "w") as f:
            f.write(text)

    def close(self) -> None:
        self.sftp.close()
        self.client.close()


class LocalTransport:
    """
    Simulated transfer: copies into a folder on this same machine. Same steps
    as SFTP, so you can try the whole pipeline on a laptop with no SSH server.
    """

    def __init__(self, t: dict):
        self.dest = Path(t["local_landing"])
        self.dest.mkdir(parents=True, exist_ok=True)

    def put(self, local: Path, remote_name: str) -> int:
        target = self.dest / remote_name
        shutil.copyfile(local, target)
        return target.stat().st_size

    def rename(self, old: str, new: str) -> None:
        (self.dest / old).replace(self.dest / new)

    def write_text(self, remote_name: str, text: str) -> None:
        (self.dest / remote_name).write_text(text)

    def close(self) -> None:
        pass


def open_transport(t: dict):
    mode = t.get("mode", "sftp")
    if mode == "sftp":
        return SftpTransport(t)
    if mode == "local":
        return LocalTransport(t)
    raise ValueError(f"unknown transfer mode {mode!r}")


def send_one(transport, path: Path, digest: str, instrument_id: str) -> None:
    """
    Upload under a temporary name, check the size, rename, then drop the
    .done marker. The server ignores anything without a .done marker, so it
    can never pick up a half-uploaded file.
    """
    size = path.stat().st_size
    part_name = path.name + ".part"
    remote_size = transport.put(path, part_name)
    if remote_size != size:
        raise IOError(f"size mismatch after upload: local {size}, remote {remote_size}")
    transport.rename(part_name, path.name)
    marker = (f"sha256={digest}\nbytes={size}\n"
              f"instrument={instrument_id}\nsent_at={now_iso()}\n")
    transport.write_text(path.name + ".done", marker)


# --------------------------------------------------------------------------
# Step 3: record it
# --------------------------------------------------------------------------

LOG_FIELDS = ["timestamp_utc", "instrument", "file", "bytes", "sha256", "status", "detail"]


def append_log(log_file: Path, **row) -> None:
    new = not log_file.exists()
    log_file.parent.mkdir(parents=True, exist_ok=True)
    with log_file.open("a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=LOG_FIELDS)
        if new:
            w.writeheader()
        w.writerow({"timestamp_utc": now_iso(), **row})


# --------------------------------------------------------------------------
# Main loop
# --------------------------------------------------------------------------

def scan_once(s: Settings) -> int:
    """Look at the outbox once, send everything that's finished. Returns # sent."""
    s.sent.mkdir(parents=True, exist_ok=True)
    ready = [p for p in sorted(s.outbox.iterdir())
             if is_candidate(p, s.patterns) and is_finished(p, s.settle_seconds)]
    if not ready:
        log.info("nothing ready in %s", s.outbox)
        return 0

    retries = int(s.transfer.get("retries", 3))
    sent = 0
    for attempt in range(1, retries + 1):
        try:
            transport = open_transport(s.transfer)
            break
        except Exception as e:  # network down, key refused, unknown host...
            log.warning("connect attempt %d/%d failed: %s", attempt, retries, e)
            if attempt == retries:
                for p in ready:
                    append_log(s.log_file, instrument=s.instrument_id, file=p.name,
                               bytes=p.stat().st_size, sha256="", status="FAILED",
                               detail=f"connect: {e}")
                return 0
            time.sleep(2 ** attempt)  # back off: 2s, 4s, 8s...

    try:
        for p in ready:
            digest = sha256_of(p)
            try:
                send_one(transport, p, digest, s.instrument_id)
            except Exception as e:
                log.error("FAILED %s: %s", p.name, e)
                append_log(s.log_file, instrument=s.instrument_id, file=p.name,
                           bytes=p.stat().st_size, sha256=digest, status="FAILED",
                           detail=str(e))
                continue  # file stays in outbox, retried next scan
            # Keep the local copy. Moving it out of the outbox is how we
            # remember it was sent (and stops it being sent twice).
            shutil.move(str(p), s.sent / p.name)
            append_log(s.log_file, instrument=s.instrument_id, file=p.name,
                       bytes=(s.sent / p.name).stat().st_size, sha256=digest,
                       status="SENT", detail="")
            log.info("SENT %s  sha256=%s…", p.name, digest[:12])
            sent += 1
    finally:
        transport.close()
    return sent


def main() -> None:
    ap = argparse.ArgumentParser(description="Instrument-side export watcher")
    ap.add_argument("--config", required=True, type=Path)
    ap.add_argument("--once", action="store_true", help="scan one time and exit")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s watcher %(levelname)s %(message)s")
    s = Settings.load(args.config)
    log.info("watching %s (instrument %s, mode %s)", s.outbox, s.instrument_id,
             s.transfer.get("mode", "sftp"))

    if args.once:
        scan_once(s)
        return
    while True:  # Ctrl+C to stop; in real life run as a Windows service / scheduled task
        scan_once(s)
        time.sleep(s.poll_seconds)


if __name__ == "__main__":
    main()
