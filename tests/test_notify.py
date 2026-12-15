"""Offline tests for scientist run-completion and error webhook notifier."""

from __future__ import annotations

import json

import httpx

from notify import NotificationEvent, WebhookNotifier, build_notifier


def test_notify_sends_loaded_summary(monkeypatch):
    monkeypatch.setenv("TEST_WEBHOOK_URL", "https://hooks.example.org/services/abc")
    sent_bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, text="ok")

    notifier = WebhookNotifier(
        webhook_url_env="TEST_WEBHOOK_URL",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    ok = notifier.notify(
        NotificationEvent(
            status="loaded",
            filename="CTG_PLT-000101.csv",
            plate_id="PLT-000101",
            plate_format=384,
            well_count=384,
            protocol="CTG_Viability_384",
            stored_path="archive/2026-12-14/abc_CTG_PLT-000101.csv",
        )
    )
    assert ok is True
    assert len(sent_bodies) == 1
    payload = sent_bodies[0]
    assert "PLT-000101" in payload["text"]
    assert "384-well" in payload["text"]
    assert "384 wells" in payload["text"]
    assert payload["event"]["status"] == "loaded"


def test_notify_sends_error_alert_with_reasons():
    sent_bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, text="ok")

    notifier = WebhookNotifier(
        webhook_url="https://hooks.example.org/services/abc",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    ok = notifier.notify(
        NotificationEvent(
            status="rejected",
            filename="bad.csv",
            reasons=["expected 384 wells for a 384-well plate, found 200 (file truncated?)"],
            stored_path="errors/bad.csv",
        )
    )
    assert ok is True
    assert len(sent_bodies) == 1
    payload = sent_bodies[0]
    assert "REJECTED" in payload["text"]
    assert "bad.csv" in payload["text"]
    assert "found 200" in payload["text"]
    assert payload["event"]["reasons"] == [
        "expected 384 wells for a 384-well plate, found 200 (file truncated?)"
    ]


def test_notify_failure_is_non_blocking():
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="webhook down")

    notifier = WebhookNotifier(
        webhook_url="https://hooks.example.org/services/abc",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    assert notifier.notify(NotificationEvent(status="loaded", filename="x.csv")) is False


def test_build_notifier_disabled_or_unconfigured_returns_none():
    assert build_notifier(None) is None
    assert build_notifier({"enabled": False, "webhook_url": "https://x"}) is None
    assert build_notifier({"enabled": True}) is None
