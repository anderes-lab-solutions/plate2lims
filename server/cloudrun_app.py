"""
cloudrun_app.py - FastAPI Cloud Run entrypoint for Eventarc GCS triggers.

Handles GCS ``google.cloud.storage.object.v1.finalized`` CloudEvents (both
binary ``ce-*`` headers and structured ``application/cloudevents+json`` bodies):
  1. Ignores objects outside ``incoming/`` or not ending in ``.done``.
  2. Syncs ``state/lims.db`` from GCS into ``/tmp/lims.db`` (unless overridden
     by ``PLATE2LIMS_DB``), initializing ``schema.sql`` on cold start.
  3. Syncs any plate-map CSVs under ``gs://<bucket>/platemaps/*.csv``.
  4. Downloads the raw file and ``.done`` marker, runs ``loader.process_one``,
     and uploads outputs to ``archive/`` or ``errors/`` in GCS.
  5. Pushes ``/tmp/lims.db`` back to ``state/lims.db`` using GCS
     ``if_generation_match`` optimistic locking before deleting ``incoming/``
     objects.
"""

from __future__ import annotations

import logging
import os
import sys
import tempfile
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request

SERVER_DIR = Path(__file__).resolve().parent
if str(SERVER_DIR) not in sys.path:
    sys.path.insert(0, str(SERVER_DIR))

import loader  # noqa: E402
from notify import WebhookNotifier  # noqa: E402
from sinks import LimsSink  # noqa: E402

log = logging.getLogger("cloudrun_app")

GCS_FINALIZED_EVENT = "google.cloud.storage.object.v1.finalized"


class StateConflictError(Exception):
    """Raised when GCS optimistic-lock state upload hits HTTP 412."""


@dataclass
class CloudRunConfig:
    gcs_bucket: str | None = None
    incoming_prefix: str = "incoming"
    archive_prefix: str = "archive"
    errors_prefix: str = "errors"
    state_object: str = "state/lims.db"
    platemaps_prefix: str = "platemaps"
    db_override_path: Path | None = None
    local_state_db_path: Path = Path("/tmp/lims.db")
    sink_config: dict[str, Any] = field(default_factory=dict)
    notify_config: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_env(cls) -> "CloudRunConfig":
        cfg_data: dict[str, Any] = {}
        config_path = os.environ.get("PLATE2LIMS_CONFIG", "").strip()
        if config_path:
            cfg_data = tomllib.loads(Path(config_path).read_text())

        gcs_cfg = cfg_data.get("gcs", {})
        srv_cfg = cfg_data.get("server", {})

        bucket = os.environ.get("PLATE2LIMS_GCS_BUCKET") or gcs_cfg.get("bucket")
        db_override = os.environ.get("PLATE2LIMS_DB", "").strip() or None
        local_db = srv_cfg.get("database", "/tmp/lims.db")

        return cls(
            gcs_bucket=(bucket.strip() if bucket else None),
            incoming_prefix=os.environ.get(
                "PLATE2LIMS_INCOMING_PREFIX", gcs_cfg.get("incoming_prefix", "incoming")
            ).strip("/"),
            archive_prefix=os.environ.get(
                "PLATE2LIMS_ARCHIVE_PREFIX", gcs_cfg.get("archive_prefix", "archive")
            ).strip("/"),
            errors_prefix=os.environ.get(
                "PLATE2LIMS_ERRORS_PREFIX", gcs_cfg.get("errors_prefix", "errors")
            ).strip("/"),
            state_object=os.environ.get(
                "PLATE2LIMS_STATE_OBJECT", gcs_cfg.get("state_object", "state/lims.db")
            ).lstrip("/"),
            platemaps_prefix=os.environ.get(
                "PLATE2LIMS_PLATEMAPS_PREFIX", gcs_cfg.get("platemaps_prefix", "platemaps")
            ).strip("/"),
            db_override_path=Path(db_override) if db_override else None,
            local_state_db_path=Path(local_db),
            sink_config=dict(cfg_data.get("sink", {})),
            notify_config=dict(cfg_data.get("notify", {})),
        )


def parse_gcs_cloudevent(headers: dict[str, str], body: dict[str, Any]) -> tuple[str, str, str]:
    """
    Extract ``(event_type, bucket, object_name)`` from either a binary
    CloudEvent (``ce-*`` headers + JSON body) or a structured CloudEvent.
    """
    lower_headers = {k.lower(): v for k, v in headers.items()}
    if "data" in body and isinstance(body["data"], dict):
        event_type = str(body.get("type") or lower_headers.get("ce-type") or "")
        data = body["data"]
    else:
        event_type = str(lower_headers.get("ce-type") or body.get("type") or "")
        data = body

    bucket = str(data.get("bucket") or "").strip()
    name = str(data.get("name") or "").strip()
    if not bucket or not name:
        raise HTTPException(status_code=400, detail="CloudEvent missing bucket or object name")
    return event_type, bucket, name


def _is_precondition_failed(exc: Exception) -> bool:
    code = getattr(exc, "code", None)
    if code == 412:
        return True
    name = type(exc).__name__.lower()
    return "precondition" in name or "412" in str(exc)


def sync_state_db_from_gcs(bucket: Any, state_object: str, local_db_path: Path) -> int:
    """
    Pull ``state/lims.db`` from GCS if present, else initialize a fresh SQLite
    schema at ``local_db_path``. Returns the expected GCS generation (0 if new).
    """
    local_db_path.parent.mkdir(parents=True, exist_ok=True)
    blob = bucket.blob(state_object)
    if blob.exists():
        if getattr(blob, "generation", None) is None and hasattr(blob, "reload"):
            blob.reload()
        blob.download_to_filename(str(local_db_path))
        gen = getattr(blob, "generation", 1)
        return int(gen if gen is not None else 1)

    local_db_path.unlink(missing_ok=True)
    db = loader.connect(local_db_path)
    try:
        loader.init_db(db)
    finally:
        db.close()
    return 0


def push_state_db_to_gcs(
    bucket: Any, state_object: str, local_db_path: Path, expected_generation: int
) -> None:
    """Upload ``local_db_path`` to GCS with ``if_generation_match`` optimistic locking."""
    blob = bucket.blob(state_object)
    try:
        blob.upload_from_filename(
            str(local_db_path),
            if_generation_match=expected_generation,
        )
    except Exception as exc:
        if _is_precondition_failed(exc):
            raise StateConflictError(
                f"optimistic lock conflict pushing {state_object} (expected gen {expected_generation})"
            ) from exc
        raise


def sync_platemaps_from_gcs(
    bucket: Any, platemaps_prefix: str, db: Any, tmp_dir: Path
) -> int:
    """Register any ``*.csv`` plate maps stored under ``<platemaps_prefix>/``."""
    if not platemaps_prefix:
        return 0
    prefix = f"{platemaps_prefix.strip('/')}/"
    blobs = sorted(bucket.list_blobs(prefix=prefix), key=lambda b: b.name)
    count = 0
    tmp_dir.mkdir(parents=True, exist_ok=True)
    for blob in blobs:
        if not blob.name.endswith(".csv"):
            continue
        local_csv = tmp_dir / Path(blob.name).name
        blob.download_to_filename(str(local_csv))
        loader.register_platemap(db, local_csv)
        count += 1
    return count


def _upload_dir_to_gcs(bucket: Any, local_dir: Path, gcs_prefix: str, *, preserve_rel: bool) -> list[str]:
    uploaded: list[str] = []
    if not local_dir.exists():
        return uploaded
    for path in sorted(local_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(local_dir).as_posix() if preserve_rel else path.name
        obj_name = f"{gcs_prefix}/{rel}" if gcs_prefix else rel
        bucket.blob(obj_name).upload_from_filename(str(path))
        uploaded.append(obj_name)
    return uploaded


def create_app(
    config: CloudRunConfig | None = None,
    *,
    gcs_client: Any = None,
    sink: LimsSink | None = None,
    notifier: WebhookNotifier | None = None,
) -> FastAPI:
    cfg = config or CloudRunConfig.from_env()
    application = FastAPI(title="plate2lims-loader", version="1.0.0")

    def get_gcs_client():
        if gcs_client is not None:
            return gcs_client
        from google.cloud import storage

        return storage.Client()

    @application.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @application.post("/")
    async def handle_cloudevent(request: Request) -> dict[str, Any]:
        try:
            body = await request.json()
        except Exception as exc:
            raise HTTPException(status_code=400, detail="invalid JSON body") from exc
        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail="CloudEvent body must be a JSON object")

        event_type, event_bucket, object_name = parse_gcs_cloudevent(dict(request.headers), body)
        if event_type and event_type != GCS_FINALIZED_EVENT:
            return {"status": "ignored", "reason": f"unsupported event type {event_type}"}

        incoming_prefix = f"{cfg.incoming_prefix}/" if cfg.incoming_prefix else ""
        if incoming_prefix and not object_name.startswith(incoming_prefix):
            return {"status": "ignored", "object": object_name, "reason": "outside incoming prefix"}
        if not object_name.endswith(".done"):
            return {"status": "ignored", "object": object_name, "reason": "not a .done marker"}

        raw_object_name = object_name[:-5]
        raw_filename = Path(raw_object_name).name
        client = get_gcs_client()
        bucket = client.bucket(event_bucket)

        raw_blob = bucket.blob(raw_object_name)
        done_blob = bucket.blob(object_name)
        if not raw_blob.exists() or not done_blob.exists():
            raise HTTPException(
                status_code=503,
                detail=f"pending objects not ready in gs://{event_bucket}/{raw_object_name}",
            )

        use_gcs_state = bool(cfg.gcs_bucket) and cfg.db_override_path is None
        expected_gen = 0
        if use_gcs_state:
            state_bucket = client.bucket(cfg.gcs_bucket)
            expected_gen = sync_state_db_from_gcs(
                state_bucket, cfg.state_object, cfg.local_state_db_path
            )
            db_path = cfg.local_state_db_path
        else:
            state_bucket = bucket
            db_path = cfg.db_override_path or cfg.local_state_db_path

        with tempfile.TemporaryDirectory(prefix="plate2lims_") as tmp_str:
            tmp = Path(tmp_str)
            landing_dir = tmp / "landing"
            archive_dir = tmp / "archive"
            errors_dir = tmp / "errors"
            platemaps_dir = tmp / "platemaps"
            landing_dir.mkdir(parents=True, exist_ok=True)

            try:
                local_raw = landing_dir / raw_filename
                local_done = landing_dir / f"{raw_filename}.done"
                raw_blob.download_to_filename(str(local_raw))
                done_blob.download_to_filename(str(local_done))

                settings = loader.Settings.from_dict(
                    {
                        "server": {
                            "landing": str(landing_dir),
                            "archive": str(archive_dir),
                            "errors": str(errors_dir),
                            "database": str(db_path),
                        },
                        "sink": cfg.sink_config,
                        "notify": cfg.notify_config,
                    }
                )

                db = loader.connect(db_path)
                try:
                    loader.init_db(db)
                    sync_platemaps_from_gcs(bucket, cfg.platemaps_prefix, db, platemaps_dir)
                    result = loader.process_one(
                        settings,
                        db,
                        local_done,
                        sink=sink,
                        notifier=notifier,
                    )
                finally:
                    db.close()

                uploaded_archive = _upload_dir_to_gcs(
                    bucket, archive_dir, cfg.archive_prefix, preserve_rel=True
                )
                uploaded_errors = _upload_dir_to_gcs(
                    bucket, errors_dir, cfg.errors_prefix, preserve_rel=False
                )

                if use_gcs_state:
                    try:
                        push_state_db_to_gcs(
                            state_bucket, cfg.state_object, db_path, expected_gen
                        )
                    except StateConflictError as exc:
                        raise HTTPException(status_code=503, detail=str(exc)) from exc

                raw_blob.delete()
                done_blob.delete()

                return {
                    "status": result,
                    "bucket": event_bucket,
                    "object": raw_object_name,
                    "uploaded": uploaded_archive + uploaded_errors,
                }
            finally:
                # Archived copies are chmod 0o444; make writable so TemporaryDirectory cleans up.
                if archive_dir.exists():
                    for p in archive_dir.rglob("*"):
                        if p.is_file():
                            p.chmod(0o644)

    return application


app = create_app()
