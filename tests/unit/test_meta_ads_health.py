"""The Meta ad spend import seen from outside: `/api/health`'s `meta_ads`
block, and the canary's `meta_ads_sync_failing` (revision 0041).

Each test names the mutation it kills.
"""
from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from bot import canary
from bot.canary import check_meta_ads, unjudged_keys
from core import alerting, meta_ads

DAY_S = 24 * 3600


def _block(**over):
    block = {"configured": True, "accounts": 1, "last_ok_age_s": 3600,
             "last_attempt_age_s": 3600, "failures_since_ok": 0,
             "last_error_class": None, "synced_through": "2026-12-01"}
    block.update(over)
    return {"meta_ads": block}


class TestTheCanary:
    def test_a_healthy_import_is_quiet(self):
        assert check_meta_ads(_block()) == []

    def test_one_failed_run_is_not_yet_a_day_of_failing(self):
        """The first failure after a success a day ago: the run is daily, so
        a day has not passed failing. Kills: a page on the first failure."""
        assert check_meta_ads(_block(failures_since_ok=1, last_ok_age_s=DAY_S + 600,
                                     last_error_class="MetaAuthError")) == []

    def test_two_runs_failing_with_the_last_success_over_a_day_old_pages(self):
        ((key, message),) = check_meta_ads(_block(
            failures_since_ok=2, last_ok_age_s=2 * DAY_S + 600, last_error_class="MetaAuthError"))
        assert key == "meta_ads_sync_failing"
        assert "MetaAuthError" in message and "2 runs in a row" in message

    def test_never_succeeded_and_failing_twice_pages(self):
        ((key, message),) = check_meta_ads(_block(failures_since_ok=2, last_ok_age_s=None))
        assert key == "meta_ads_sync_failing" and "never" in message

    def test_two_quick_failures_after_a_recent_success_wait(self):
        """Two manual triggers that failed an hour after a success. Kills: a
        page on the count alone."""
        assert check_meta_ads(_block(failures_since_ok=2, last_ok_age_s=3600)) == []

    def test_no_success_for_three_days_pages_with_no_failure(self):
        """The job not running at all fails nothing. Kills: a stalled
        scheduler never seen."""
        ((key, message),) = check_meta_ads(_block(last_ok_age_s=3 * DAY_S + 1))
        assert key == "meta_ads_sync_failing" and "no successful run" in message
        assert check_meta_ads(_block(last_ok_age_s=3 * DAY_S - 1)) == []

    @pytest.mark.parametrize("payload", [
        {}, {"meta_ads": None}, {"meta_ads": {"configured": False}},
        {"meta_ads": "broken"}, None])
    def test_an_import_not_configured_or_a_block_unread_is_not_judged(self, payload):
        assert check_meta_ads(payload) == []

    def test_a_missing_block_holds_a_delivered_page(self):
        """Postgres unreadable: the block is null, and a standing page must
        not be announced resolved. Kills: the block left out of
        `BLOCK_KEY_PREFIXES`."""
        assert "meta_ads_sync_failing" in unjudged_keys(
            {"meta_ads": None}, delivered=["meta_ads_sync_failing"])
        assert "meta_ads_sync_failing" not in unjudged_keys(
            _block(), delivered=["meta_ads_sync_failing"])

    def test_it_is_a_registered_condition_with_a_lever(self):
        spec = alerting.REGISTRY["meta_ads_sync_failing"]
        assert spec.kind is alerting.Kind.CONDITION and spec.clears
        assert any(key == "meta_ads_sync_failing" for key, _ in canary._ACTIONS)

    @pytest.mark.asyncio
    async def test_it_is_a_warning_not_an_outage(self, monkeypatch):
        """Kills: the import's failure paged as the site being down."""
        payload = {"status": "healthy", "sync": {"seconds_since_sync": 30},
                   **_block(failures_since_ok=3, last_ok_age_s=4 * DAY_S)}
        monkeypatch.setattr(canary, "check_health",
                            AsyncMock(return_value=(200, payload, None)))
        result = await canary.run_canary("http://dashboard.invalid")
        assert "meta_ads_sync_failing" in result.failure_keys
        assert result.severity == "warn"


class TestTheHealthBlock:
    @pytest.fixture(autouse=True)
    def _fresh(self, monkeypatch):
        from web.routes.api import health

        monkeypatch.setattr(health, "_meta_ads_cache", {"data": None, "expires_at": 0})

    @pytest.mark.asyncio
    async def test_not_configured_reads_nothing(self, monkeypatch):
        from web.routes.api import health

        monkeypatch.delenv(meta_ads.TOKEN_ENV, raising=False)
        monkeypatch.setattr("core.pg.get_pool", AsyncMock(side_effect=AssertionError("read")))
        assert await health._meta_ads_block() == {"configured": False}

    @pytest.mark.asyncio
    async def test_configured_publishes_the_stamp_never_its_text(self, monkeypatch):
        from core import ad_spend
        from web.routes.api import health

        monkeypatch.setenv(meta_ads.TOKEN_ENV, "EAAtesttokenvalue1234567890abcdef")
        monkeypatch.setenv(meta_ads.ACCOUNTS_ENV, "act_1,act_2")
        monkeypatch.setattr("core.pg.get_pool", AsyncMock(return_value=object()))
        state = {"last_ok_age_s": 90, "last_attempt_age_s": 90, "failures_since_ok": 0,
                 "last_error_class": None, "synced_through": "2026-12-01"}
        monkeypatch.setattr(ad_spend, "health_state", AsyncMock(return_value=state))
        block = await health._meta_ads_block()
        assert block == {"configured": True, "accounts": 2, **state}
        assert "last_error" not in block

    @pytest.mark.asyncio
    async def test_postgres_unreadable_is_a_null_block(self, monkeypatch):
        from web.routes.api import health

        monkeypatch.setenv(meta_ads.TOKEN_ENV, "EAAtesttokenvalue1234567890abcdef")
        monkeypatch.setenv(meta_ads.ACCOUNTS_ENV, "act_1")
        monkeypatch.setattr("core.pg.get_pool", AsyncMock(side_effect=OSError("down")))
        assert await health._meta_ads_block() is None

    def test_the_endpoint_carries_the_block(self, admin_client, monkeypatch):
        """Kills: the block computed and dropped by the response model."""
        monkeypatch.delenv(meta_ads.TOKEN_ENV, raising=False)
        assert admin_client.get("/api/health").json()["meta_ads"] == {"configured": False}
