"""`core.pg_landing._record_failure`: the stamp of a failure that every writer
marking `meta.mirror_state` shares."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest

from core import pg_landing
from tests.helpers.recon_clickhouse import kept_mirror_state
from tests.integration.pg_tab_seed import DSN, needs_postgres


class TestTheFailureStamp:
    """Chain 3's order step, the sync's catalogue steps, the derived layers:
    best effort, and it says whether it was written."""

    @pytest.mark.asyncio
    async def test_a_failure_that_could_not_be_written_says_so(self):
        """A caller stamping many tables stops at the first stamp that could
        not be written, so the answer must be False only when it was not."""
        with patch("core.pg.get_pool", side_effect=ConnectionRefusedError()):
            assert await pg_landing._record_failure("app.stock_movements", "boom") is False

    @needs_postgres
    @pytest.mark.asyncio
    async def test_a_failure_written_is_counted_beside_the_last_success(self):
        """Written, it says True, and the state row reads failing: the count
        goes up by one per failure, the error is the latest, and the last
        success stays where it was — the watermark no longer reads healthy."""
        table = "app.stock_movements"
        succeeded = datetime.now(timezone.utc) - timedelta(hours=3)
        async with kept_mirror_state(table):
            pool = await asyncpg.create_pool(DSN, min_size=1, max_size=2)
            try:
                await pool.execute(
                    "INSERT INTO meta.mirror_state (table_name, last_attempted_at, last_ok_at,"
                    " failures_since_ok, last_rows) VALUES ($1, $2, $2, 0, 5)", table, succeeded)
                with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)):
                    written = [await pg_landing._record_failure(table, error)
                               for error in ("boom", "boom again")]
                state = await pool.fetchrow(
                    "SELECT last_ok_at, failures_since_ok, last_error, last_attempted_at"
                    " FROM meta.mirror_state WHERE table_name = $1", table)
            finally:
                await pool.close()
        assert written == [True, True]
        assert (state["last_ok_at"], state["failures_since_ok"], state["last_error"]) == (
            succeeded, 2, "boom again")
        assert state["last_attempted_at"] > succeeded
