"""Offline tests for pluggable LIMS sinks (Sqlite, WebhookRest, CsvExport)."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import time
from datetime import datetime
from pathlib import Path

import httpx
import pytest

import loader
import make_fake_exports as fake
import watcher
from sinks import CsvExportSink, RunPayload, SinkError, SqliteSink, WebhookRestSink, WellResult, build_sink


def _sample_payload(sha256: str = "a" * 64) -> RunPayload:
    return RunPayload(
        filename="CTG_PLT-000001.csv",
        sha256=sha256,
        bytes=123,
        stored_path="/archive/CTG_PLT-000001.csv",
        plate_barcode="PLT-000001",
        plate_format=96,
        instrument_id="READER-01",
        protocol="CTG_Viability",
        read_at="2026-12-12T09:30:00",
        units="RLU",
        loaded_at="2026-12-14T12:00:00+00:00",
        results=[
            WellResult(
                plate_barcode="PLT-000001",
                well="A01",
                compound_id="DMSO",
                dose=0.0,
                value=850000.0,
                role="neg_ctrl",
            ),
            WellResult(
                plate_barcode="PLT-000001",
                well="A02",
                compound_id="CMPD-0001",
                dose=10.0,
                value=42000.0,
                role="sample",
            ),
        ],
    )


def test_webhook_rest_sink_payload_auth_and_idempotency(monkeypatch):
    monkeypatch.setenv("TEST_LIMS_TOKEN", "secret-token-123")
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(201, json={"accepted": True})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    sink = WebhookRestSink(
        "https://lims.example.org/api/v1/runs",
        token_env="TEST_LIMS_TOKEN",
        run_key="assay_run",
        results_key="wells",
        client=client,
    )
    digest = hashlib.sha256(b"plate-bytes").hexdigest()
    key = sink.write_run(_sample_payload(sha256=digest))

    assert key == f"plate2lims-{digest}"
    assert len(captured) == 1
    req = captured[0]
    assert req.headers["Authorization"] == "Bearer secret-token-123"
    assert req.headers["Idempotency-Key"] == f"plate2lims-{digest}"

    body = json.loads(req.content.decode("utf-8"))
    assert body["assay_run"]["plate_barcode"] == "PLT-000001"
    assert body["assay_run"]["well_count"] == 2
    assert body["wells"] == [
        {
            "plate_barcode": "PLT-000001",
            "well": "A01",
            "compound_id": "DMSO",
            "dose": 0.0,
            "value": 850000.0,
            "role": "neg_ctrl",
        },
        {
            "plate_barcode": "PLT-000001",
            "well": "A02",
            "compound_id": "CMPD-0001",
            "dose": 10.0,
            "value": 42000.0,
            "role": "sample",
        },
    ]


def test_webhook_rest_sink_retries_429_and_5xx_with_backoff(monkeypatch):
    monkeypatch.setenv("TEST_LIMS_TOKEN", "tok")
    attempts = 0
    delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "3"}, text="rate limited")
        if attempts == 2:
            return httpx.Response(503, text="upstream busy")
        return httpx.Response(200, json={"ok": True})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    sink = WebhookRestSink(
        "https://lims.example.org/api/v1/runs",
        token_env="TEST_LIMS_TOKEN",
        max_retries=3,
        backoff_base_seconds=0.5,
        client=client,
        sleep_fn=delays.append,
    )

    sink.write_run(_sample_payload())
    assert attempts == 3
    assert delays == [3.0, 1.0]  # Retry-After=3 on attempt 0, then 0.5 * 2^1 = 1.0


def test_webhook_rest_sink_fails_fast_on_400_or_missing_token(monkeypatch):
    monkeypatch.delenv("MISSING_LIMS_TOKEN", raising=False)
    sink_missing = WebhookRestSink(
        "https://lims.example.org/api",
        token_env="MISSING_LIMS_TOKEN",
    )
    with pytest.raises(SinkError, match="MISSING_LIMS_TOKEN"):
        sink_missing.write_run(_sample_payload())

    monkeypatch.setenv("TEST_LIMS_TOKEN", "tok")
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(400, text="bad payload")

    sink_bad = WebhookRestSink(
        "https://lims.example.org/api",
        token_env="TEST_LIMS_TOKEN",
        max_retries=3,
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    with pytest.raises(SinkError, match="HTTP 400"):
        sink_bad.write_run(_sample_payload())
    assert calls == 1


def test_csv_export_sink_writes_normalized_tidy_csv(tmp_path):
    sink = CsvExportSink(tmp_path / "exports")
    out_path = Path(sink.write_run(_sample_payload(sha256="abcdef123456" + "0" * 52)))

    assert out_path.exists()
    assert out_path.name == "PLT-000001_abcdef123456.csv"
    with out_path.open(newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 2
    assert rows[0]["plate_barcode"] == "PLT-000001"
    assert rows[0]["compound_id"] == "DMSO"
    assert rows[1]["well"] == "A02"
    assert rows[1]["compound_id"] == "CMPD-0001"
    assert rows[1]["dose"] == "10.0"
    assert rows[1]["role"] == "sample"


def test_loader_end_to_end_with_csv_export_and_webhook_sinks(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TEST_LIMS_TOKEN", "tok")

    (tmp_path / "instrument.toml").write_text(
        '[instrument]\nid="T1"\noutbox="out"\nsent="sent"\ntransfer_log="log.csv"\n'
        'settle_seconds=0\n[transfer]\nmode="local"\nlocal_landing="landing"\n'
    )
    (tmp_path / "server.toml").write_text(
        '[server]\nlanding="landing"\narchive="archive"\nerrors="errors"\n'
        'database="lims.sqlite"\n[sink]\ntype="csv_export"\noutput_dir="tidy_csv"\n'
    )
    s_inst = watcher.Settings.load(tmp_path / "instrument.toml")
    s_srv = loader.Settings(tmp_path / "server.toml")
    db = loader.connect(s_srv.database)
    loader.init_db(db)

    rows = fake.build_plate_map("PLT-000001", 96, ["CMPD-0001"])
    fake.write_plate_map(tmp_path / "map.csv", rows)
    loader.register_platemap(db, tmp_path / "map.csv")
    (tmp_path / "out").mkdir()
    values = {r["well"]: 1000.0 for r in rows}

    # 1. Run via CsvExportSink configured in server.toml
    fake.write_format_b(
        s_inst.outbox / "good1.txt", "PLT-000001", 96, datetime(2026, 12, 12, 9, 0), values
    )
    old = time.time() - 60
    os.utime(s_inst.outbox / "good1.txt", (old, old))
    watcher.scan_once(s_inst)
    assert loader.run_once(s_srv, db) == {"loaded": 1}
    csv_files = list((tmp_path / "tidy_csv").glob("PLT-000001_*.csv"))
    assert len(csv_files) == 1
    with csv_files[0].open() as f:
        assert len(list(csv.DictReader(f))) == 96

    # 2. Run a distinct export via injected WebhookRestSink
    posted_keys: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        posted_keys.append(request.headers["Idempotency-Key"])
        return httpx.Response(200, json={"ok": True})

    rest_sink = WebhookRestSink(
        "https://lims.example.org/runs",
        token_env="TEST_LIMS_TOKEN",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    fake.write_format_b(
        s_inst.outbox / "good2.txt", "PLT-000001", 96, datetime(2026, 12, 12, 10, 0), values
    )
    os.utime(s_inst.outbox / "good2.txt", (old, old))
    watcher.scan_once(s_inst)
    assert loader.run_once(s_srv, db, sink=rest_sink) == {"loaded": 1}
    assert len(posted_keys) == 1

    # 3. Duplicate of good2.txt is still caught via raw_files audit
    (s_inst.outbox / "good2_dup.txt").write_bytes((s_inst.sent / "good2.txt").read_bytes())
    os.utime(s_inst.outbox / "good2_dup.txt", (old, old))
    watcher.scan_once(s_inst)
    assert loader.run_once(s_srv, db, sink=rest_sink) == {"duplicate": 1}
    assert len(posted_keys) == 1


def test_build_sink_defaults_to_sqlite(tmp_path):
    db = loader.connect(tmp_path / "db.sqlite")
    loader.init_db(db)
    assert isinstance(build_sink(None, db), SqliteSink)
