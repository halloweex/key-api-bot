"""An SMS send outlives the app's 30-second request timeout, in the app and in nginx.

The send and its "send the rest" run inside the request, about 4.5 s per
1 000 recipients (measured 2026-11-26). `RequestTimeoutMiddleware` gave every
path outside `SLOW_ENDPOINTS` 30 s, and these two paths carry the campaign's
name, so they were never in it: a roster above ~6 500 was answered 504
mid-send while every batch still went out, and the dialog said the send had
failed (found 2026-11-27; the Black Friday follow-up of 8 178 took 42 s on
2026-11-29). Both are held here to the long timeout, in the app and in nginx,
and the middleware is driven to show it reads the rule.
"""
from __future__ import annotations

import asyncio
import re
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from web import middleware

REPO = Path(__file__).resolve().parents[2]
NGINX = REPO / "nginx" / "nginx.conf"

SENDS = (
    "/api/customers/sms-campaigns/black-friday-2026-11-26-push/send",
    "/api/customers/sms-campaigns/black-friday-2026-11-26-push/send-rest",
)
QUICK = (
    "/api/customers/sms-campaigns/black-friday-2026-11-26-push/send-progress",
    "/api/customers/sms-campaigns",
    "/api/customers/sms-campaigns/x/send/extra",
)


def _long_timeout_locations() -> list:
    """The regexes of every nginx location that waits 300 s for the app."""
    text = NGINX.read_text(encoding="utf-8")
    return [m.group(1) for m in re.finditer(
        r"location ~ (\S+) \{(?:(?!location).)*?proxy_read_timeout 300;", text, re.S)]


@pytest.mark.parametrize("path", SENDS)
def test_the_app_gives_a_send_the_long_timeout(path):
    assert middleware.request_timeout_for(path) == middleware.SLOW_ENDPOINT_TIMEOUT


@pytest.mark.parametrize("path", QUICK)
def test_other_campaign_paths_keep_the_default(path):
    assert middleware.request_timeout_for(path) == middleware.DEFAULT_REQUEST_TIMEOUT


def test_the_exact_slow_paths_still_get_it():
    for path in middleware.SLOW_ENDPOINTS:
        assert middleware.request_timeout_for(path) == middleware.SLOW_ENDPOINT_TIMEOUT, path


@pytest.mark.parametrize("path", SENDS)
def test_nginx_gives_a_send_its_long_timeout(path):
    assert any(re.match(rx, path) for rx in _long_timeout_locations()), path


def test_nginx_leaves_the_progress_poll_at_its_default():
    assert not any(re.match(rx, QUICK[0]) for rx in _long_timeout_locations())


def _app(delay: float) -> Starlette:
    async def slow(request):
        await asyncio.sleep(delay)
        return PlainTextResponse("sent")

    app = Starlette(routes=[
        Route("/api/customers/sms-campaigns/{campaign}/send", slow, methods=["POST"]),
        Route("/api/customers/sms-campaigns/{campaign}/send-progress", slow),
    ])
    app.add_middleware(middleware.RequestTimeoutMiddleware)
    return app


def test_the_middleware_lets_a_send_run_past_the_default(monkeypatch):
    """Driven, not read: a send slower than the default still answers, and
    the progress poll beside it is still cut at the default."""
    monkeypatch.setattr(middleware, "DEFAULT_REQUEST_TIMEOUT", 0.05)
    monkeypatch.setattr(middleware, "SLOW_ENDPOINT_TIMEOUT", 5.0)
    client = TestClient(_app(delay=0.3))

    sent = client.post("/api/customers/sms-campaigns/c/send")
    polled = client.get("/api/customers/sms-campaigns/c/send-progress")

    assert (sent.status_code, sent.text) == (200, "sent")
    assert polled.status_code == 504
