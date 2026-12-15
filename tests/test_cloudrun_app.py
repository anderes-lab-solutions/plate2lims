"""Offline tests for Cloud Run Eventarc handler, GCS state sync, and plate map sync."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import datetime
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

import cloudrun_app
import make_fake_exports as fake
from notify import WebhookNotifier


class _PreconditionFailed(Exception):
    code = 412


class _InMemoryBlob:
    def __init__(self, bucket_data: dict[str, dict], name: str):
        self._bucket_data = bucket_data
        self.name = name
        self.metadata: dict[str, str] | None = None

    @property
    def generation(self) -> int | None:
        entry = self._bucket_data.get(self.name)
        return entry["generation"] if entry else None

    def exists(self) -> bool:
        return self.name in self._bucket_data

    def reload(self) -> None:
        pass

    def download_to_filename(self, filename: str) -> None:
        entry = self._bucket_data[self.name]
        Path(filename).write_bytes(entry["data"])

    def upload_from_filename(
        self, filename: str, if_generation_match: int | None = None
    ) -> None:
        data = Path(filename).read_bytes()
        self._put_bytes(data, if_generation_match=if_generation_match)

    def upload_from_string(
        self, content: str, content_type: str | None = None, if_generation_match: int | None = None
    ) -> None:
        self._put_bytes(content.encode("utf-8"), if_generation_match=if_generation_match)

    def _put_bytes(self, data: bytes, if_generation_match: int | None = None) -> None:
        current = self._bucket_data.get(self.name)
        current_gen = current["generation"] if current else 0
        if if_generation_match is not None and current_gen != if_generation_match:
            raise _PreconditionFailed(
                f"412 Precondition Failed: expected gen {if_generation_match}, got {current_gen}"
            )
        self._bucket_data[self.name] = {
            "data": data,
            "generation": current_gen + 1,
            "metadata": dict(self.metadata or {}),
        }

    def delete(self) -> None:
        self._bucket_data.pop(self.name, None)


class _InMemoryBucket:
    def __init__(self, bucket_data: dict[str, dict]):
        self._bucket_data = bucket_data

    def blob(self, name: str) -> _InMemoryBlob:
        return _InMemoryBlob(self._bucket_data, name)

    def list_blobs(self, prefix: str = "") -> list[_InMemoryBlob]:
        return [
            _InMemoryBlob(self._bucket_data, k)
            for k in sorted(self._bucket_data)
            if k.startswith(prefix)
        ]


class _InMemoryGcsClient:
    def __init__(self):
        self.buckets: dict[str, dict[str, dict]] = {}

    def bucket(self, name: str) -> _InMemoryBucket:
        return _InMemoryBucket(self.buckets.setdefault(name, {}))


def _seed_platemap_and_export(tmp_path: Path, gcs: _InMemoryGcsClient, bucket: str, filename: str):
    rows = fake.build_plate_map("PLT-000001", 96, ["CMPD-0001"])
    pm_path = tmp_path / "platemap_PLT-000001.csv"
    fake.write_plate_map(pm_path, rows)
    gcs.bucket(bucket).blob("platemaps/platemap_PLT-000001.csv").upload_from_filename(str(pm_path))

    values = {r["well"]: 1000.0 for r in rows}
    raw_path = tmp_path / filename
    fake.write_format_b(raw_path, "PLT-000001", 96, datetime(2026, 12, 12, 9, 0), values)
    raw_bytes = raw_path.read_bytes()
    digest = hashlib.sha256(raw_bytes).hexdigest()

    gcs.bucket(bucket).blob(f"incoming/{filename}").upload_from_filename(str(raw_path))
    gcs.bucket(bucket).blob(f"incoming/{filename}.done").upload_from_string(
        f"sha256={digest}\nbytes={len(raw_bytes)}\ninstrument=READER-02\n"
    )
    return raw_bytes, digest


def test_healthz_and_non_done_object_ignored(tmp_path):
    gcs = _InMemoryGcsClient()
    cfg = cloudrun_app.CloudRunConfig(
        gcs_bucket="client-bucket",
        local_state_db_path=tmp_path / "lims.db",
    )
    client = TestClient(cloudrun_app.create_app(cfg, gcs_client=gcs))

    assert client.get("/healthz").json() == {"status": "ok"}

    resp = client.post(
        "/",
        headers={"ce-type": cloudrun_app.GCS_FINALIZED_EVENT},
        json={"bucket": "client-bucket", "name": "incoming/plate.csv"},
    )
    assert resp.status_code == 200
    assert resp.json()["status"] == "ignored"


def test_cloudrun_cold_start_syncs_state_and_platemaps_and_processes_done(tmp_path):
    gcs = _InMemoryGcsClient()
    _seed_platemap_and_export(tmp_path, gcs, "client-bucket", "good.txt")

    webhook_calls: list[dict] = []

    def notify_handler(request: httpx.Request) -> httpx.Response:
        webhook_calls.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, text="ok")

    notifier = WebhookNotifier(
        webhook_url="https://hooks.example.org/notify",
        client=httpx.Client(transport=httpx.MockTransport(notify_handler)),
    )

    # First container: cold start with empty local DB path and no state/lims.db in GCS yet
    cfg1 = cloudrun_app.CloudRunConfig(
        gcs_bucket="client-bucket",
        local_state_db_path=tmp_path / "container1" / "lims.db",
    )
    client1 = TestClient(cloudrun_app.create_app(cfg1, gcs_client=gcs, notifier=notifier))
    resp1 = client1.post(
        "/",
        headers={"ce-type": cloudrun_app.GCS_FINALIZED_EVENT},
        json={"bucket": "client-bucket", "name": "incoming/good.txt.done"},
    )
    assert resp1.status_code == 200
    assert resp1.json()["status"] == "loaded"

    objects = gcs.buckets["client-bucket"]
    assert "incoming/good.txt" not in objects
    assert "incoming/good.txt.done" not in objects
    assert any(k.startswith("archive/") and k.endswith("_good.txt") for k in objects)
    assert objects["state/lims.db"]["generation"] == 1
    assert len(webhook_calls) == 1
    assert webhook_calls[0]["event"]["status"] == "loaded"
    assert webhook_calls[0]["event"]["well_count"] == 96

    # Second container: cold start using a brand-new local DB path pulls state/lims.db from GCS
    # and catches a re-uploaded duplicate via structured CloudEvent!
    raw_bytes = next(v["data"] for k, v in objects.items() if k.startswith("archive/"))
    digest = hashlib.sha256(raw_bytes).hexdigest()
    dup_path = tmp_path / "good_reexport.txt"
    dup_path.write_bytes(raw_bytes)
    gcs.bucket("client-bucket").blob("incoming/good_reexport.txt").upload_from_filename(str(dup_path))
    gcs.bucket("client-bucket").blob("incoming/good_reexport.txt.done").upload_from_string(digest)

    cfg2 = cloudrun_app.CloudRunConfig(
        gcs_bucket="client-bucket",
        local_state_db_path=tmp_path / "container2" / "lims.db",
    )
    client2 = TestClient(cloudrun_app.create_app(cfg2, gcs_client=gcs, notifier=notifier))
    resp2 = client2.post(
        "/",
        json={
            "type": cloudrun_app.GCS_FINALIZED_EVENT,
            "data": {"bucket": "client-bucket", "name": "incoming/good_reexport.txt.done"},
        },
    )
    assert resp2.status_code == 200
    assert resp2.json()["status"] == "duplicate"
    assert objects["state/lims.db"]["generation"] == 2
    assert any(k.startswith("errors/") and k.endswith(".error.txt") for k in objects)
    assert len(webhook_calls) == 2
    assert webhook_calls[1]["event"]["status"] == "duplicate"

    # Verify persisted SQLite state downloaded from GCS contains both audit rows and 96 results
    verify_db = tmp_path / "verify.db"
    verify_db.write_bytes(objects["state/lims.db"]["data"])
    conn = sqlite3.connect(verify_db)
    try:
        assert conn.execute("SELECT COUNT(*) FROM results_with_samples").fetchone()[0] == 96
        statuses = [
            r[0] for r in conn.execute("SELECT status FROM raw_files ORDER BY file_id").fetchall()
        ]
        assert statuses == ["loaded", "duplicate"]
    finally:
        conn.close()


def test_cloudrun_optimistic_lock_conflict_returns_503_and_keeps_incoming(tmp_path, monkeypatch):
    gcs = _InMemoryGcsClient()
    _seed_platemap_and_export(tmp_path, gcs, "client-bucket", "race.txt")

    cfg = cloudrun_app.CloudRunConfig(
        gcs_bucket="client-bucket",
        local_state_db_path=tmp_path / "lims.db",
    )
    real_push = cloudrun_app.push_state_db_to_gcs

    def simulate_concurrent_writer(bucket, state_object, local_db_path, expected_generation):
        # Another worker writes state/lims.db first, bumping generation to 1
        bucket.blob(state_object).upload_from_string("concurrent-update")
        return real_push(bucket, state_object, local_db_path, expected_generation)

    monkeypatch.setattr(cloudrun_app, "push_state_db_to_gcs", simulate_concurrent_writer)

    client = TestClient(cloudrun_app.create_app(cfg, gcs_client=gcs))
    resp = client.post(
        "/",
        headers={"ce-type": cloudrun_app.GCS_FINALIZED_EVENT},
        json={"bucket": "client-bucket", "name": "incoming/race.txt.done"},
    )
    assert resp.status_code == 503
    objects = gcs.buckets["client-bucket"]
    assert "incoming/race.txt" in objects
    assert "incoming/race.txt.done" in objects
