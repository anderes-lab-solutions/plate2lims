"""
sinks.py - vendor-neutral pluggable LIMS destination sinks.

Every validated plate run is normalized into a ``RunPayload`` (run metadata +
plate-map-joined ``WellResult`` rows) and handed to one ``LimsSink``:
  * ``SqliteSink``      - default atomic SQLite insert (raw_files + runs + results)
  * ``WebhookRestSink`` - generic REST JSON POST with Bearer auth, Idempotency-Key,
                          and exponential backoff on 429 / 5xx responses
  * ``CsvExportSink``   - atomic tidy CSV export for file-drop ingestion workflows
"""

from __future__ import annotations

import csv
import os
import sqlite3
import time
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable

import httpx


class SinkError(Exception):
    """Raised when a LIMS sink fails to persist a validated run."""


@dataclass(frozen=True)
class WellResult:
    plate_barcode: str
    well: str
    compound_id: str
    dose: float | None
    value: float
    role: str


@dataclass(frozen=True)
class RunPayload:
    filename: str
    sha256: str
    bytes: int
    stored_path: str
    plate_barcode: str
    plate_format: int
    instrument_id: str
    protocol: str
    read_at: str
    units: str
    loaded_at: str
    results: list[WellResult]


class LimsSink(ABC):
    """Abstract destination for validated, plate-map-joined plate runs."""

    handles_raw_files_record: bool = False

    @abstractmethod
    def write_run(self, payload: RunPayload) -> str | int:
        """Persist a validated run and return a sink-specific identifier."""


class SqliteSink(LimsSink):
    """Default sink: stores raw_files, runs, and results in one SQLite transaction."""

    handles_raw_files_record = True

    def __init__(self, db: sqlite3.Connection):
        self.db = db

    def write_run(self, payload: RunPayload) -> int:
        try:
            with self.db:
                file_id = self.db.execute(
                    "INSERT INTO raw_files (filename, sha256, bytes, instrument_id, received_at,"
                    " status, stored_path, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        payload.filename,
                        payload.sha256,
                        payload.bytes,
                        payload.instrument_id,
                        payload.loaded_at,
                        "loaded",
                        payload.stored_path,
                        None,
                    ),
                ).lastrowid
                run_id = self.db.execute(
                    "INSERT INTO runs (file_id, plate_id, instrument_id, protocol, read_at,"
                    " units, loaded_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        file_id,
                        payload.plate_barcode,
                        payload.instrument_id,
                        payload.protocol,
                        payload.read_at,
                        payload.units,
                        payload.loaded_at,
                    ),
                ).lastrowid
                self.db.executemany(
                    "INSERT INTO results (run_id, plate_id, well, value) VALUES (?, ?, ?, ?)",
                    [
                        (run_id, r.plate_barcode, r.well, r.value)
                        for r in payload.results
                    ],
                )
        except sqlite3.Error as exc:
            raise SinkError(f"database error while loading: {exc}") from exc
        return int(run_id)


class WebhookRestSink(LimsSink):
    """
    Posts validated run metadata and well-level sample results as JSON to a
    configured REST endpoint with Bearer token auth, deterministic
    ``Idempotency-Key``, and exponential backoff on 429 / 5xx responses.
    """

    def __init__(
        self,
        endpoint: str,
        *,
        token_env: str = "LIMS_API_TOKEN",
        timeout_seconds: float = 30.0,
        max_retries: int = 4,
        backoff_base_seconds: float = 1.0,
        run_key: str = "run",
        results_key: str = "results",
        extra_headers: dict[str, str] | None = None,
        client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ):
        if not endpoint or not endpoint.strip():
            raise ValueError("WebhookRestSink requires a non-empty endpoint URL")
        self.endpoint = endpoint.strip()
        self.token_env = token_env
        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = int(max_retries)
        self.backoff_base_seconds = float(backoff_base_seconds)
        self.run_key = run_key
        self.results_key = results_key
        self.extra_headers = dict(extra_headers or {})
        self._client = client
        self._sleep = sleep_fn

    def build_body(self, payload: RunPayload) -> dict[str, Any]:
        return {
            self.run_key: {
                "plate_barcode": payload.plate_barcode,
                "plate_format": payload.plate_format,
                "instrument_id": payload.instrument_id,
                "protocol": payload.protocol,
                "read_at": payload.read_at,
                "units": payload.units,
                "loaded_at": payload.loaded_at,
                "filename": payload.filename,
                "sha256": payload.sha256,
                "bytes": payload.bytes,
                "well_count": len(payload.results),
            },
            self.results_key: [asdict(r) for r in payload.results],
        }

    def _retry_delay(self, response: httpx.Response | None, attempt: int) -> float:
        if response is not None and response.status_code == 429:
            raw_retry = response.headers.get("Retry-After")
            if raw_retry:
                try:
                    return max(0.0, float(raw_retry))
                except ValueError:
                    pass
        return self.backoff_base_seconds * (2 ** attempt)

    def write_run(self, payload: RunPayload) -> str:
        token = os.environ.get(self.token_env, "").strip()
        if not token:
            raise SinkError(
                f"REST sink token env var {self.token_env!r} is missing or empty"
            )

        idempotency_key = f"plate2lims-{payload.sha256}"
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Idempotency-Key": idempotency_key,
            **self.extra_headers,
        }
        body = self.build_body(payload)

        owns_client = self._client is None
        client = self._client or httpx.Client(timeout=self.timeout_seconds)
        try:
            last_error: str = "unknown error"
            for attempt in range(self.max_retries + 1):
                response: httpx.Response | None = None
                try:
                    response = client.post(self.endpoint, json=body, headers=headers)
                except httpx.TransportError as exc:
                    last_error = f"transport error posting to {self.endpoint}: {exc}"
                    if attempt < self.max_retries:
                        self._sleep(self._retry_delay(None, attempt))
                        continue
                    raise SinkError(last_error) from exc

                if 200 <= response.status_code < 300:
                    return idempotency_key

                snippet = response.text[:300]
                last_error = f"HTTP {response.status_code} from {self.endpoint}: {snippet}"
                if response.status_code == 429 or response.status_code >= 500:
                    if attempt < self.max_retries:
                        self._sleep(self._retry_delay(response, attempt))
                        continue
                    raise SinkError(last_error)

                # Other 4xx errors are deterministic client/payload errors: fail fast.
                raise SinkError(last_error)

            raise SinkError(last_error)
        finally:
            if owns_client:
                client.close()


class CsvExportSink(LimsSink):
    """
    Writes a normalized, plate-map-joined tidy CSV atomically into ``output_dir``
    for file-drop or cloud-drive ingestion workflows.
    """

    FIELDNAMES = [
        "plate_barcode",
        "plate_format",
        "instrument_id",
        "protocol",
        "read_at",
        "units",
        "filename",
        "sha256",
        "well",
        "compound_id",
        "dose",
        "value",
        "role",
    ]

    def __init__(self, output_dir: Path | str):
        self.output_dir = Path(output_dir)

    def write_run(self, payload: RunPayload) -> str:
        self.output_dir.mkdir(parents=True, exist_ok=True)
        out_name = f"{payload.plate_barcode}_{payload.sha256[:12]}.csv"
        target = self.output_dir / out_name
        tmp_path = self.output_dir / f".{out_name}.part"
        try:
            with tmp_path.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=self.FIELDNAMES)
                writer.writeheader()
                for row in payload.results:
                    writer.writerow(
                        {
                            "plate_barcode": row.plate_barcode,
                            "plate_format": payload.plate_format,
                            "instrument_id": payload.instrument_id,
                            "protocol": payload.protocol,
                            "read_at": payload.read_at,
                            "units": payload.units,
                            "filename": payload.filename,
                            "sha256": payload.sha256,
                            "well": row.well,
                            "compound_id": row.compound_id,
                            "dose": "" if row.dose is None else row.dose,
                            "value": row.value,
                            "role": row.role,
                        }
                    )
            tmp_path.replace(target)
        except OSError as exc:
            tmp_path.unlink(missing_ok=True)
            raise SinkError(f"failed writing tidy CSV export {target}: {exc}") from exc
        return str(target)


def build_sink(cfg: dict[str, Any] | None, db: sqlite3.Connection) -> LimsSink:
    """Instantiate the configured LIMS sink, defaulting to ``SqliteSink``."""
    cfg = cfg or {}
    sink_type = str(cfg.get("type", "sqlite")).strip().lower()
    if sink_type == "sqlite":
        return SqliteSink(db)
    if sink_type == "webhook_rest":
        return WebhookRestSink(
            endpoint=cfg["endpoint"],
            token_env=cfg.get("token_env", "LIMS_API_TOKEN"),
            timeout_seconds=float(cfg.get("timeout_seconds", 30.0)),
            max_retries=int(cfg.get("max_retries", 4)),
            backoff_base_seconds=float(cfg.get("backoff_base_seconds", 1.0)),
            run_key=cfg.get("run_key", "run"),
            results_key=cfg.get("results_key", "results"),
            extra_headers=cfg.get("headers"),
        )
    if sink_type == "csv_export":
        return CsvExportSink(output_dir=cfg["output_dir"])
    raise ValueError(f"unknown sink type {sink_type!r}")
