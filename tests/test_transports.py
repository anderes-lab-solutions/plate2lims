"""Offline tests for pluggable instrument transports (Local, SFTP, GCS)."""

from __future__ import annotations

import hashlib
import os
import time
from pathlib import Path

import pytest

import watcher
from transports import GcsTransport, LocalTransport, open_transport


class _MockBlob:
    def __init__(self, store: dict[str, dict], name: str):
        self._store = store
        self.name = name
        self.metadata: dict[str, str] | None = None
        self.size: int | None = None

    def upload_from_filename(self, filename: str) -> None:
        data = Path(filename).read_bytes()
        self.size = len(data)
        self._store[self.name] = {
            "data": data,
            "metadata": dict(self.metadata or {}),
            "content_type": None,
        }

    def upload_from_string(self, content: str, content_type: str | None = None) -> None:
        data = content.encode("utf-8")
        self.size = len(data)
        self._store[self.name] = {
            "data": data,
            "metadata": dict(self.metadata or {}),
            "content_type": content_type,
        }


class _MockBucket:
    def __init__(self, store: dict[str, dict]):
        self._store = store

    def blob(self, name: str) -> _MockBlob:
        return _MockBlob(self._store, name)


class _MockStorageClient:
    def __init__(self):
        self.buckets: dict[str, dict[str, dict]] = {}

    def bucket(self, name: str) -> _MockBucket:
        return _MockBucket(self.buckets.setdefault(name, {}))


def test_gcs_transport_uploads_raw_with_metadata_then_done_marker(tmp_path):
    raw_file = tmp_path / "CTG_PLT-000101.csv"
    raw_bytes = b"## Plate ID: PLT-000101\nWell,Value\nA01,100\n"
    raw_file.write_bytes(raw_bytes)
    digest = hashlib.sha256(raw_bytes).hexdigest()

    client = _MockStorageClient()
    transport = open_transport(
        {"mode": "gcs", "bucket": "client-landing", "prefix": "incoming"},
        client=client,
    )
    assert isinstance(transport, GcsTransport)

    transport.deliver(raw_file, digest, "READER-01", "2026-12-14T12:00:00+00:00")

    bucket_objects = client.buckets["client-landing"]
    assert list(bucket_objects.keys()) == [
        "incoming/CTG_PLT-000101.csv",
        "incoming/CTG_PLT-000101.csv.done",
    ]
    raw_entry = bucket_objects["incoming/CTG_PLT-000101.csv"]
    assert raw_entry["data"] == raw_bytes
    assert raw_entry["metadata"] == {
        "sha256": digest,
        "instrument_id": "READER-01",
        "sent_at": "2026-12-14T12:00:00+00:00",
    }

    done_entry = bucket_objects["incoming/CTG_PLT-000101.csv.done"]
    done_text = done_entry["data"].decode("utf-8")
    assert f"sha256={digest}" in done_text
    assert f"bytes={len(raw_bytes)}" in done_text
    assert "instrument=READER-01" in done_text


def test_gcs_transport_requires_bucket():
    with pytest.raises(ValueError, match="bucket"):
        open_transport({"mode": "gcs"}, client=_MockStorageClient())


def test_watcher_scan_once_with_gcs_transport(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    outbox = tmp_path / "outbox"
    outbox.mkdir()
    export_file = outbox / "plate.csv"
    export_file.write_text("## Plate ID: PLT-000001\nWell,Value\nA01,42\n")
    old = time.time() - 60
    os.utime(export_file, (old, old))

    cfg_path = tmp_path / "inst.toml"
    cfg_path.write_text(
        '[instrument]\nid="R-GCS"\noutbox="outbox"\nsent="sent"\n'
        'transfer_log="log.csv"\nsettle_seconds=0\n'
        '[transfer]\nmode="gcs"\nbucket="lab-bucket"\nprefix="incoming"\n'
    )
    settings = watcher.Settings.load(cfg_path)
    client = _MockStorageClient()
    monkeypatch.setattr(
        watcher,
        "open_transport",
        lambda t: open_transport(t, client=client),
    )

    assert watcher.scan_once(settings) == 1
    assert not export_file.exists()
    assert (tmp_path / "sent" / "plate.csv").exists()
    assert "incoming/plate.csv.done" in client.buckets["lab-bucket"]


def test_local_transport_implements_file_transport(tmp_path):
    t = open_transport({"mode": "local", "local_landing": str(tmp_path / "landing")})
    assert isinstance(t, LocalTransport)
    src = tmp_path / "sample.csv"
    src.write_text("hello")
    digest = hashlib.sha256(b"hello").hexdigest()
    t.deliver(src, digest, "R1", "2026-12-14T12:00:00+00:00")
    assert (tmp_path / "landing" / "sample.csv").read_text() == "hello"
    assert f"sha256={digest}" in (tmp_path / "landing" / "sample.csv.done").read_text()
