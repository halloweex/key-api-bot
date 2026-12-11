"""The finance journal import seen from outside: `/api/health`'s
`finance_journal` block, and the canary's `finance_journal_sync_failing`
(revision 0047).

Each test names the mutation it kills.
"""
from __future__ import annotations

import asyncio
import inspect
from unittest.mock import AsyncMock, patch

import pytest

from bot import canary
from bot.canary import check_finance_journal, unjudged_keys
from core import alerting, finance_journal

HOUR_S = 3600


def _block(**over):
    block = {"configured": True, "last_ok_age_s": 3 * HOUR_S, "last_attempt_age_s": 3 * HOUR_S,
             "failures_since_ok": 0, "last_error_class": None, "rows": 5400}
    block.update(over)
    return {"finance_journal": block}


class TestTheCanary:
    def test_a_healthy_import_is_quiet(self):
        assert check_finance_journal(_block()) == []

    def test_one_failed_night_is_not_yet_failing(self):
        """The cabinet down for a night. Kills: a page on the first failure."""
        assert check_finance_journal(_block(failures_since_ok=1, last_ok_age_s=48 * HOUR_S - 1,
                                            last_error_class="CabinetUnavailable")) == []

    def test_two_failed_nights_warn_naming_the_class(self):
        ((key, message),) = check_finance_journal(_block(
            failures_since_ok=2, last_ok_age_s=48 * HOUR_S, last_error_class="CabinetAuthError"))
        assert key == "finance_journal_sync_failing"
        assert "CabinetAuthError" in message and "2 runs in a row" in message

    def test_two_quick_failures_after_a_recent_success_wait(self):
        """Two manual triggers failing an hour after a success. Kills: a page
        on the count without the age."""
        assert check_finance_journal(_block(failures_since_ok=2, last_ok_age_s=HOUR_S)) == []

    def test_never_succeeded_and_failing_twice_warns(self):
        ((key, message),) = check_finance_journal(_block(failures_since_ok=2, last_ok_age_s=None))
        assert key == "finance_journal_sync_failing" and "never" in message

    def test_no_success_for_two_nights_warns_with_no_failure(self):
        """The job not running at all fails nothing. Kills: a stalled
        scheduler never seen."""
        ((key, message),) = check_finance_journal(_block(last_ok_age_s=50 * HOUR_S + 1))
        assert key == "finance_journal_sync_failing" and "no successful run" in message
        assert check_finance_journal(_block(last_ok_age_s=50 * HOUR_S - 1)) == []

    @pytest.mark.parametrize("payload", [
        {}, {"finance_journal": None}, {"finance_journal": {"configured": False}},
        {"finance_journal": "broken"}, None])
    def test_an_import_that_cannot_run_or_a_block_unread_is_not_judged(self, payload):
        assert check_finance_journal(payload) == []

    def test_a_missing_block_holds_a_delivered_page(self):
        """Postgres unreadable: the block is null, and a standing page must
        not be announced resolved. Kills: the block left out of
        `BLOCK_KEY_PREFIXES`."""
        assert "finance_journal_sync_failing" in unjudged_keys(
            {"finance_journal": None}, delivered=["finance_journal_sync_failing"])
        assert "finance_journal_sync_failing" not in unjudged_keys(
            _block(), delivered=["finance_journal_sync_failing"])

    def test_it_is_a_registered_condition_with_a_lever(self):
        spec = alerting.REGISTRY["finance_journal_sync_failing"]
        assert spec.kind is alerting.Kind.CONDITION and spec.clears
        assert any(key == "finance_journal_sync_failing" for key, _ in canary._ACTIONS)

    def test_the_canary_runs_the_check(self):
        """Kills: the check written and never called."""
        assert "check_finance_journal(payload)" in inspect.getsource(canary.run_canary)


class TestTheHealthBlock:
    def _block(self, monkeypatch, *, state=None, exc=None):
        from web.routes.api import health

        monkeypatch.setattr(health, "_finance_journal_cache", {"data": None, "expires_at": 0})
        fake = AsyncMock(side_effect=exc) if exc else AsyncMock(return_value=state)
        with patch.object(finance_journal, "health_state", new=fake), \
                patch("core.pg.get_pool", new=AsyncMock(return_value=object())):
            return asyncio.run(health._finance_journal_block())

    @staticmethod
    def _configure(monkeypatch):
        monkeypatch.setenv("KEYCRM_ROBOT_USERNAME", "robot@example.test")
        monkeypatch.setenv("KEYCRM_ROBOT_PASSWORD", "pw")
        monkeypatch.setenv("KS_PG_DSN", "postgresql://x")

    def test_without_the_robot_it_says_so_and_asks_nothing(self, monkeypatch):
        self._configure(monkeypatch)
        monkeypatch.delenv("KEYCRM_ROBOT_PASSWORD")
        assert self._block(monkeypatch, exc=AssertionError("asked")) == {"configured": False}

    def test_without_postgres_it_says_so_and_asks_nothing(self, monkeypatch):
        self._configure(monkeypatch)
        monkeypatch.delenv("KS_PG_DSN")
        assert self._block(monkeypatch, exc=AssertionError("asked")) == {"configured": False}

    def test_configured_it_publishes_the_stamp(self, monkeypatch):
        self._configure(monkeypatch)
        state = {"last_ok_age_s": 60, "last_attempt_age_s": 60, "failures_since_ok": 0,
                 "last_error_class": None, "rows": 12}
        assert self._block(monkeypatch, state=state) == {"configured": True, **state}

    def test_an_unreadable_postgres_is_null_and_names_no_cause(self, monkeypatch):
        """The endpoint is public. Kills: a driver's text published, or an
        error raised out of /api/health."""
        self._configure(monkeypatch)
        assert self._block(monkeypatch, exc=OSError("host db:5432 refused")) is None

    def test_the_block_is_in_the_health_answer_and_its_schema(self):
        from web.routes.api import health
        from web.schemas import HealthResponse

        assert "\"finance_journal\": await _finance_journal_block()" in inspect.getsource(health)
        assert "finance_journal" in HealthResponse.model_fields
