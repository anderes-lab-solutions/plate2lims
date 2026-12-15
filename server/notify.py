"""
notify.py - scientist run-completion and validation-error webhook notifier.

Produces a concise, vendor-neutral JSON payload containing a top-level ``text``
summary (accepted by common incoming chat webhooks) alongside structured
``event`` metadata. Delivery is best-effort so webhook outages never block or
roll back a validated LIMS run.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from typing import Any

import httpx

log = logging.getLogger("notify")


@dataclass(frozen=True)
class NotificationEvent:
    status: str  # "loaded", "rejected", "duplicate"
    filename: str
    plate_id: str | None = None
    plate_format: int | None = None
    well_count: int | None = None
    protocol: str | None = None
    reasons: list[str] = field(default_factory=list)
    stored_path: str | None = None


class WebhookNotifier:
    """Best-effort JSON webhook notifier for run completion and error alerts."""

    def __init__(
        self,
        webhook_url: str | None = None,
        *,
        webhook_url_env: str | None = None,
        enabled: bool = True,
        on_success: bool = True,
        on_error: bool = True,
        timeout_seconds: float = 10.0,
        client: httpx.Client | None = None,
    ):
        self._explicit_url = (webhook_url or "").strip() or None
        self.webhook_url_env = (webhook_url_env or "").strip() or None
        self.enabled = bool(enabled)
        self.on_success = bool(on_success)
        self.on_error = bool(on_error)
        self.timeout_seconds = float(timeout_seconds)
        self._client = client

    def resolve_url(self) -> str | None:
        if self._explicit_url:
            return self._explicit_url
        if self.webhook_url_env:
            val = os.environ.get(self.webhook_url_env, "").strip()
            return val or None
        return None

    def format_payload(self, event: NotificationEvent) -> dict[str, Any]:
        if event.status == "loaded":
            fmt_label = f"{event.plate_format}-well" if event.plate_format else "unknown-format"
            text = (
                f"[plate2lims] Loaded plate {event.plate_id} ({fmt_label}, "
                f"{event.well_count} wells, protocol {event.protocol}) "
                f"from {event.filename}."
            )
        else:
            reasons_str = "; ".join(event.reasons) if event.reasons else "unspecified reason"
            text = (
                f"[plate2lims] {event.status.upper()} {event.filename}: "
                f"{reasons_str}"
            )
            if event.stored_path:
                text += f" (kept at {event.stored_path})"

        return {
            "text": text,
            "event": {
                "status": event.status,
                "filename": event.filename,
                "plate_id": event.plate_id,
                "plate_format": event.plate_format,
                "well_count": event.well_count,
                "protocol": event.protocol,
                "reasons": list(event.reasons),
                "stored_path": event.stored_path,
            },
        }

    def notify(self, event: NotificationEvent) -> bool:
        if not self.enabled:
            return False
        if event.status == "loaded" and not self.on_success:
            return False
        if event.status != "loaded" and not self.on_error:
            return False

        url = self.resolve_url()
        if not url:
            return False

        payload = self.format_payload(event)
        owns_client = self._client is None
        client = self._client or httpx.Client(timeout=self.timeout_seconds)
        try:
            resp = client.post(url, json=payload)
            if resp.status_code >= 400:
                log.warning(
                    "webhook notification returned HTTP %d: %s",
                    resp.status_code,
                    resp.text[:200],
                )
                return False
            return True
        except httpx.HTTPError as exc:
            log.warning("webhook notification failed: %s", exc)
            return False
        finally:
            if owns_client:
                client.close()


def build_notifier(cfg: dict[str, Any] | None) -> WebhookNotifier | None:
    """Build a ``WebhookNotifier`` from ``[notify]`` config, or None if unconfigured."""
    if not cfg:
        return None
    enabled = bool(cfg.get("enabled", True))
    if not enabled:
        return None
    url = cfg.get("webhook_url")
    url_env = cfg.get("webhook_url_env")
    if not url and not url_env:
        return None
    return WebhookNotifier(
        webhook_url=url,
        webhook_url_env=url_env,
        enabled=enabled,
        on_success=bool(cfg.get("on_success", True)),
        on_error=bool(cfg.get("on_error", True)),
        timeout_seconds=float(cfg.get("timeout_seconds", 10.0)),
    )
