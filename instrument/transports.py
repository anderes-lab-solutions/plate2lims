"""
transports.py - pluggable file delivery transports for the instrument watcher.

All transports share a single ``FileTransport`` interface with ``deliver`` and
``close`` methods so ``watcher.py`` does not care whether exports travel over
a local copy, SFTP, or Google Cloud Storage.
"""

from __future__ import annotations

import shutil
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any


def build_done_marker(digest: str, size: int, instrument_id: str, sent_at: str) -> str:
    """Format the key=value .done marker content for atomic hand-off."""
    return (
        f"sha256={digest}\n"
        f"bytes={size}\n"
        f"instrument={instrument_id}\n"
        f"sent_at={sent_at}\n"
    )


class FileTransport(ABC):
    """Abstract outbound delivery transport for completed export files."""

    @abstractmethod
    def deliver(self, local: Path, digest: str, instrument_id: str, sent_at: str) -> None:
        """Upload ``local`` and publish its ``.done`` completion marker."""

    def close(self) -> None:
        """Release any open transport connections."""


def _deliver_staged(transport: Any, local: Path, digest: str, instrument_id: str, sent_at: str) -> None:
    """Upload as ``.part``, verify byte count, rename to final name, then write ``.done``."""
    size = local.stat().st_size
    part_name = local.name + ".part"
    remote_size = transport.put(local, part_name)
    if remote_size != size:
        raise IOError(f"size mismatch after upload: local {size}, remote {remote_size}")
    transport.rename(part_name, local.name)
    marker = build_done_marker(digest, size, instrument_id, sent_at)
    transport.write_text(local.name + ".done", marker)


class LocalTransport(FileTransport):
    """Simulated transfer that stages files into a folder on this same machine."""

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

    def deliver(self, local: Path, digest: str, instrument_id: str, sent_at: str) -> None:
        _deliver_staged(self, local, digest, instrument_id, sent_at)


class SftpTransport(FileTransport):
    """Real SFTP push using paramiko (pure-Python SSH library)."""

    def __init__(self, t: dict):
        import paramiko  # imported here so local/GCS modes work without it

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

    def deliver(self, local: Path, digest: str, instrument_id: str, sent_at: str) -> None:
        _deliver_staged(self, local, digest, instrument_id, sent_at)

    def close(self) -> None:
        self.sftp.close()
        self.client.close()


class GcsTransport(FileTransport):
    """
    Upload exports to a GCS bucket under ``<prefix>/<filename>`` with SHA-256
    object metadata, then write ``<prefix>/<filename>.done`` to trigger Eventarc.
    """

    def __init__(self, t: dict, client: Any = None):
        if "bucket" not in t or not str(t["bucket"]).strip():
            raise ValueError("GCS transport requires 'bucket' in [transfer]")
        self.bucket_name = str(t["bucket"]).strip()
        self.prefix = str(t.get("prefix", "incoming")).strip("/")
        self.project = t.get("project")
        if client is None:
            from google.cloud import storage

            client = storage.Client(project=self.project)
        self.client = client
        self.bucket = self.client.bucket(self.bucket_name)

    def _object_name(self, filename: str) -> str:
        return f"{self.prefix}/{filename}" if self.prefix else filename

    def deliver(self, local: Path, digest: str, instrument_id: str, sent_at: str) -> None:
        size = local.stat().st_size
        raw_name = self._object_name(local.name)
        raw_blob = self.bucket.blob(raw_name)
        raw_blob.metadata = {
            "sha256": digest,
            "instrument_id": instrument_id,
            "sent_at": sent_at,
        }
        raw_blob.upload_from_filename(str(local))
        if raw_blob.size is not None and int(raw_blob.size) != size:
            raise IOError(f"size mismatch after GCS upload: local {size}, remote {raw_blob.size}")

        marker_name = self._object_name(local.name + ".done")
        marker_blob = self.bucket.blob(marker_name)
        marker_text = build_done_marker(digest, size, instrument_id, sent_at)
        marker_blob.upload_from_string(marker_text, content_type="text/plain")


def open_transport(t: dict, **kwargs: Any) -> FileTransport:
    """Instantiate the configured transport backend."""
    mode = t.get("mode", "sftp")
    if mode == "sftp":
        return SftpTransport(t)
    if mode == "local":
        return LocalTransport(t)
    if mode == "gcs":
        return GcsTransport(t, **kwargs)
    raise ValueError(f"unknown transfer mode {mode!r}")
