"""The canary on `ks-rust-api`, the service that answers the revenue chart alone.

Until nginx stopped handing its requests to web a dead service cost nobody an
answer, and a WARN line of the 09:00 digest said so. Now it is an outage of
the chart that web's /api/health knows nothing about, so the bot asks the
service itself: down is a page, and it survives a deploy that replaces the
container and clears by itself.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import pytest
import yaml

from bot import canary
from bot.canary import TREND_KEYS, run_canary
from tests.helpers.canary_payload import _healthy_payload

REPO = Path(__file__).resolve().parents[2]
SERVICE = "http://ks-rust-api:8090"
WEB = "http://dash.invalid"

READY = {"status": "ok", "built_for": "0051_a", "schema": "0051_a", "ahead_s": None}
QUIET = {"uptime_s": 90_000, "window_s": 1_800, "window": {"requests": 12, "failed": {}},
         "since_start": {"requests": 900, "failed": {}}}
# What the image before this canary says, for the minutes the bot's half of a
# deploy runs ahead of the service's.
OLD_READY = {"status": "ok"}
OLD_STATS = {"uptime_s": 90_000, "window_s": 86_400,
             "window": {"requests": 80, "handed_over": {}},
             "since_start": {"requests": 900, "handed_over": {}}}


def _stats(requests: int = 12, failed=None) -> dict:
    return {**QUIET, "window": {"requests": requests, "failed": failed or {}}}


class Service:
    """The two hosts a tick asks. `readyz` is a list of answers given in turn,
    the last one for good: a body with its status, or None for a refused
    connection."""

    def __init__(self, *readyz, stats=(200, QUIET), web=None):
        self.readyz, self.stats, self.web, self.asked = list(readyz), stats, web, []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.host != "ks-rust-api":
            if self.web is False:
                raise httpx.ConnectError("refused", request=request)
            return httpx.Response(200, json=self.web or _healthy_payload())
        self.asked.append(request.url.path)
        answer = self.stats
        if request.url.path == "/readyz":
            answer = self.readyz.pop(0) if len(self.readyz) > 1 else self.readyz[0]
        if answer is None:
            raise httpx.ConnectError("refused", request=request)
        status, body = answer
        return httpx.Response(status, json=body)


@pytest.fixture(autouse=True)
def pauses(monkeypatch):
    """The pause between two asks, recorded and not waited."""
    waited = []

    async def sleep(seconds):
        waited.append(seconds)

    monkeypatch.setattr(canary.asyncio, "sleep", sleep)
    monkeypatch.setenv(canary.TREND_URL_ENV, SERVICE + "/")
    return waited


async def _tick(service: Service, url: str = WEB):
    async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
        return await run_canary(url, client=client)


def _run(service: Service):
    return asyncio.run(_tick(service))


def _held(service: Service) -> set:
    """The service's keys a tick holds, with all four delivered."""
    with patch.object(canary, "_delivered_canary_keys", return_value=list(TREND_KEYS)):
        return set(_run(service).unjudged_keys) & set(TREND_KEYS)


class TestTheNames:
    def test_each_is_a_registered_condition_with_a_lever(self):
        from core.alerting import REGISTRY, Kind

        for key in TREND_KEYS:
            assert REGISTRY[key].kind is Kind.CONDITION, key
            assert any(key.startswith(prefix) for prefix, _ in canary._ACTIONS), key


class TestWhereItIs:
    def test_the_bot_is_told_and_shares_its_network(self):
        """Without the variable the canary asks nobody and says nothing: the
        chart could be down for days."""
        services = yaml.safe_load((REPO / "docker-compose.yml").read_text())["services"]
        bot, rust = services["bot"], services["rust-api"]
        host = f"{rust['container_name']}:{rust['expose'][0]}"
        assert f"{canary.TREND_URL_ENV}=http://{host}" in bot["environment"]
        # No `networks` is compose's `default`, and so is the service's.
        assert bot.get("networks", ["default"]) == rust["networks"] == ["default"]

    def test_unset_it_asks_nobody_and_judges_nothing(self, monkeypatch):
        monkeypatch.delenv(canary.TREND_URL_ENV)
        service = Service(None)
        result = _run(service)
        assert (service.asked, result.ok, result.failure_keys) == ([], True, [])
        assert _held(service) == set(TREND_KEYS)

    def test_an_address_that_is_no_address_costs_the_tick_nothing_else(self, monkeypatch):
        """httpx refuses it outside its own HTTPError; the health and the
        certificate checks of the same tick must not die of it."""
        monkeypatch.setenv(canary.TREND_URL_ENV, "http://ks-rust-api:port")
        result = _run(Service((200, READY)))
        assert result.http_code == 200
        assert result.failure_keys == ["trend_service_down"]


class TestDown:
    def test_ready_and_quiet_is_nothing_to_say(self, pauses):
        service = Service((200, READY))
        result = _run(service)
        assert result.ok and result.failure_keys == []
        assert service.asked == ["/readyz", "/stats"] and pauses == []

    @pytest.mark.parametrize("answer, words", [
        (None, "does not answer (ConnectError: refused)"),
        ((503, {"status": "unavailable", "reason": "pool"}), "is not ready (pool)"),
        ((502, {}), "is not ready (HTTP 502)"),
    ])
    def test_two_asks_apart_that_fail_are_a_page(self, pauses, answer, words):
        service = Service(answer)
        result = _run(service)
        assert (result.severity, result.failure_keys) == ("critical", ["trend_service_down"])
        assert result.failures == [f"revenue chart down: ks-rust-api {words}"]
        assert service.asked == ["/readyz", "/readyz"]
        assert pauses == [canary.TREND_ASK_AGAIN_S]
        message = canary.format_alert(result, WEB)
        assert "<b>Revenue chart DOWN</b>" in message
        assert "docker logs ks-rust-api" in message and message.count("→") == 1

    def test_a_container_replaced_between_the_two_asks_says_nothing(self):
        """`docker compose up -d` in the middle of a tick. Not left to
        `defer_flaky`: beside a warning that already stands it would page."""
        assert _run(Service(None, (200, READY))).ok
        standing = _healthy_payload()
        standing["data_quality"]["mirror_landing"]["age_seconds"] = 31 * 3600
        result = _run(Service(None, (200, READY), web=standing))
        assert result.failure_keys == ["dq_stale:mirror_landing"]

    def test_web_down_as_well_is_still_the_dashboard(self):
        result = _run(Service(None, web=False))
        assert set(result.failure_keys) == {"health_unreachable", "trend_service_down"}
        assert "<b>Dashboard DOWN</b>" in canary.format_alert(result, WEB)


class TestWarnings:
    def test_requests_that_failed_are_said_with_their_reasons(self):
        result = _run(Service((200, READY), stats=(200, _stats(41, {"read": 1, "pool": 2}))))
        assert (result.severity, result.failure_keys) == ("warn", ["trend_requests_refused"])
        assert result.failures == [
            "revenue chart: 3 of 41 requests failed in the last half hour (pool ×2, read ×1)"]

    def test_a_grant_the_role_lost_names_the_file_that_gives_it_back(self):
        """Web reads as another role and stays well, so nothing else says it:
        refused requests when a table lost its grant, a page when the schema
        stamp, which every read asks first, did."""
        refused = _run(Service((200, READY), stats=(200, _stats(9, {"grants": 4}))))
        assert refused.failures == [
            "revenue chart: 4 of 9 requests failed in the last half hour (grants ×4)"]
        down = _run(Service((503, {"status": "unavailable", "reason": "grants"})))
        assert down.failures == ["revenue chart down: ks-rust-api is not ready (grants)"]
        for result in (refused, down):
            assert ("'grants': re-run deploy/rust/ks_rust_api.sql"
                    in canary.format_alert(result, WEB))
        assert (REPO / "deploy/rust/ks_rust_api.sql").is_file()

    def test_the_window_the_service_counts_is_the_one_the_words_name(self):
        """`/stats`' window is a constant of the service's."""
        source = (REPO / "rust/crates/ks-api/src/stats.rs").read_text()
        assert "WINDOW_MINUTES: u64 = 30;" in source

    def test_an_image_older_than_the_schema_is_said_after_an_hour(self):
        def ahead(seconds):
            return Service((200, {**READY, "schema": "0052_b", "ahead_s": seconds}))

        assert _run(ahead(canary.TREND_SCHEMA_AHEAD_S)).ok
        result = _run(ahead(3 * 3600))
        assert (result.severity, result.failure_keys) == (
            "warn", ["trend_service_older_than_schema"])
        assert result.failures == [
            "ks-rust-api is built for 0051_a, the database has been at 0052_b for 3h"]

    @pytest.mark.parametrize("readyz, stats", [
        (OLD_READY, (200, OLD_STATS)),
        (READY, (200, OLD_STATS)),
        (OLD_READY, (200, QUIET)),
        (READY, (404, None)),
        (READY, None),
    ])
    def test_an_answer_it_cannot_read_is_said_not_taken_for_quiet(self, readyz, stats):
        result = _run(Service((200, readyz), stats=stats))
        assert (result.severity, result.failure_keys) == ("warn", ["trend_service_unwatched"])


class TestWhatATickCannotJudgeIsHeld:
    """`resolve_group` announces every delivered key a tick does not report."""

    def test_a_service_that_is_down_clears_only_its_own_page(self):
        assert _held(Service(None)) == set(TREND_KEYS) - {"trend_service_down"}

    def test_a_ready_one_judges_all_four_and_an_old_image_two(self):
        assert _held(Service((200, READY))) == set()
        assert _held(Service((200, OLD_READY), stats=(200, OLD_STATS))) == {
            "trend_requests_refused", "trend_service_older_than_schema"}

    def test_it_is_judged_whatever_web_says(self):
        """A web that does not answer holds what is read from its payload, and
        none of these are."""
        assert _held(Service((200, READY), web=False)) == set()


def _through_the_job(*services: Service):
    """`canary_job` once per service, over a Gate of its own: what was sent."""
    import core.alerting as alerting

    gate = alerting.AlertGate(state_path=None)
    sent: list = []
    ticks = iter(services)

    async def send(text, *a, **k):
        sent.append(text)
        return 1

    async def probe(url):
        return await _tick(next(ticks), url)

    async def job():
        for _ in services:
            await canary.canary_job(None)

    with patch.object(alerting, "_gate", gate), \
         patch("bot.main.send_admin_message", new=send), \
         patch("core.alert_archive.write_resolved_now", new=AsyncMock(return_value=True)), \
         patch("core.alert_archive.record_fired", return_value=None), \
         patch("core.alert_escalator.escalate_due", new=AsyncMock()), \
         patch.object(canary, "DASHBOARD_URL", WEB), \
         patch.object(canary, "canary_prev_failures", set()), \
         patch.object(canary, "run_canary", new=probe):
        asyncio.run(job())
    return sent


class TestThroughTheJob:
    def test_down_pages_on_the_second_tick_and_clears_by_itself(self):
        sent = _through_the_job(Service(None), Service(None), Service((200, READY)))
        assert len(sent) == 2, sent
        assert "Revenue chart DOWN" in sent[0]
        assert sent[1].startswith("✅") and "trend_service_down" in sent[1]

    def test_one_tick_of_it_pages_nobody(self):
        assert _through_the_job(Service(None), Service((200, READY))) == []

    def test_the_minutes_an_old_image_outlives_the_bots_half_page_nobody(self):
        old = Service((200, OLD_READY), stats=(200, OLD_STATS))
        assert _through_the_job(old, Service((200, READY))) == []
        # The Rust half that never landed is still there a quarter of an hour on.
        [sent] = _through_the_job(old, old)
        assert "re-run deploy-rust" in sent

    def test_a_dead_service_clears_no_warning_it_could_not_judge(self):
        refusing = Service((200, READY), stats=(200, _stats(9, {"read": 2})))
        sent = _through_the_job(refusing, Service(None))
        assert not [text for text in sent if text.startswith("✅")], sent
