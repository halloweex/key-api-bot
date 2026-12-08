"""The bank statement import seen from outside: `/api/health`'s
`bank_statement` block, and the canary's `bank_statement_sync_failing`
(revision 0046).

Each test names the mutation it kills.
"""
from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from bot import canary
from bot.canary import check_bank_statement, unjudged_keys
from core import alerting, bank_statement

HOUR_S = 3600


def _block(**over):
    block = {"configured": True, "last_ok_age_s": HOUR_S, "last_attempt_age_s": HOUR_S,
             "failures_since_ok": 0, "last_error_class": None, "rows": 1200}
    block.update(over)
    return {"bank_statement": block}


class TestTheCanary:
    def test_a_healthy_import_is_quiet(self):
        assert check_bank_statement(_block()) == []

    def test_two_failed_runs_are_not_yet_failing(self):
        """Two hourly runs: KeyCRM's own minutes of trouble. Kills: a page on
        the count alone, below three."""
        assert check_bank_statement(_block(failures_since_ok=2, last_ok_age_s=7 * HOUR_S,
                                           last_error_class="KeyCRMConnectionError")) == []

    def test_three_runs_failing_with_the_last_success_over_six_hours_old_warns(self):
        ((key, message),) = check_bank_statement(_block(
            failures_since_ok=3, last_ok_age_s=7 * HOUR_S, last_error_class="StatementRefused"))
        assert key == "bank_statement_sync_failing"
        assert "StatementRefused" in message and "3 runs in a row" in message

    def test_three_quick_failures_after_a_recent_success_wait(self):
        """Three manual triggers that failed an hour after a success. Kills:
        a page on the count without the age."""
        assert check_bank_statement(_block(failures_since_ok=3, last_ok_age_s=HOUR_S)) == []

    def test_never_succeeded_and_failing_three_times_warns(self):
        ((key, message),) = check_bank_statement(_block(failures_since_ok=3, last_ok_age_s=None))
        assert key == "bank_statement_sync_failing" and "never" in message

    def test_no_success_for_a_day_warns_with_no_failure(self):
        """The job not running at all fails nothing. Kills: a stalled
        scheduler never seen."""
        ((key, message),) = check_bank_statement(_block(last_ok_age_s=24 * HOUR_S + 1))
        assert key == "bank_statement_sync_failing" and "no successful run" in message
        assert check_bank_statement(_block(last_ok_age_s=24 * HOUR_S - 1)) == []

    @pytest.mark.parametrize("payload", [
        {}, {"bank_statement": None}, {"bank_statement": {"configured": False}},
        {"bank_statement": "broken"}, None])
    def test_an_import_that_cannot_run_or_a_block_unread_is_not_judged(self, payload):
        assert check_bank_statement(payload) == []

    def test_a_missing_block_holds_a_delivered_page(self):
        """Postgres unreadable: the block is null, and a standing page must
        not be announced resolved. Kills: the block left out of
        `BLOCK_KEY_PREFIXES`."""
        assert "bank_statement_sync_failing" in unjudged_keys(
            {"bank_statement": None}, delivered=["bank_statement_sync_failing"])
        assert "bank_statement_sync_failing" not in unjudged_keys(
            _block(), delivered=["bank_statement_sync_failing"])

    def test_it_is_a_registered_condition_with_a_lever(self):
        spec = alerting.REGISTRY["bank_statement_sync_failing"]
        assert spec.kind is alerting.Kind.CONDITION and spec.clears
        assert any(key == "bank_statement_sync_failing" for key, _ in canary._ACTIONS)


class TestTheHealthBlock:
    def _block(self, monkeypatch, *, state=None, exc=None):
        from web.routes.api import health

        monkeypatch.setattr(health, "_bank_statement_cache", {"data": None, "expires_at": 0})
        fake = AsyncMock(side_effect=exc) if exc else AsyncMock(return_value=state)
        with patch.object(bank_statement, "health_state", new=fake), \
                patch("core.pg.get_pool", new=AsyncMock(return_value=object())):
            return asyncio.run(health._bank_statement_block())

    def test_without_keycrm_or_postgres_it_says_so_and_asks_nothing(self, monkeypatch):
        monkeypatch.delenv("KEYCRM_API_KEY", raising=False)
        monkeypatch.setenv("KS_PG_DSN", "postgresql://x")
        assert self._block(monkeypatch, exc=AssertionError("asked")) == {"configured": False}

    def test_configured_it_publishes_the_stamp(self, monkeypatch):
        monkeypatch.setenv("KEYCRM_API_KEY", "k")
        monkeypatch.setenv("KS_PG_DSN", "postgresql://x")
        state = {"last_ok_age_s": 60, "last_attempt_age_s": 60, "failures_since_ok": 0,
                 "last_error_class": None, "rows": 12}
        assert self._block(monkeypatch, state=state) == {"configured": True, **state}

    def test_an_unreadable_postgres_is_null_and_names_no_cause(self, monkeypatch):
        """The endpoint is public. Kills: a driver's text published, or an
        error raised out of /api/health."""
        monkeypatch.setenv("KEYCRM_API_KEY", "k")
        monkeypatch.setenv("KS_PG_DSN", "postgresql://x")
        assert self._block(monkeypatch, exc=OSError("host db:5432 refused")) is None

    def test_the_block_is_in_the_health_answer_and_its_schema(self):
        import inspect

        from web.routes.api import health
        from web.schemas import HealthResponse

        assert "\"bank_statement\": await _bank_statement_block()" in inspect.getsource(health)
        assert "bank_statement" in HealthResponse.model_fields
