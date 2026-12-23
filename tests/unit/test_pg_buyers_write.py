"""Chain 4: its shape, the schema it answers to, the hourly derivation's
failures and its clock on /api/health.

`TestTheMigratedSchema` holds the schema as migrated to what is written into
it, on the test Postgres: the loyalty figures' NUMERICs to the bounds the Rust
worker refuses by, and the verdicts' CHECKs to every verdict the classifier
can give.

The derivation is exercised against a live Postgres in
`tests/integration/test_buyers_chain_writer.py` and, for the latch, in
`tests/integration/test_latch_waits_for_a_connection.py`; the worker's write in
`tests/integration/test_rust_k2_live.py`.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest
import pytest_asyncio

from core import chain_latch, pg_buyers_write as chain
from core import pg_chain_invariants as inv
from tests.helpers.buyers_fixture import buyers_in_postgres
from tests.integration.pg_tab_seed import needs_postgres


@pytest.fixture
def flags(monkeypatch):
    """No flag of this chain's, so a test moves exactly what it means to."""
    monkeypatch.delenv(chain.WRITE_ENV, raising=False)
    return monkeypatch


class TestTheShape:
    def test_the_tables_and_the_key(self):
        assert chain.CHAIN == "pg_buyers_write"
        assert chain.CHAIN_TABLES == (
            "bronze.buyers", "bronze.buyer_contacts", "app.buyer_gender")
        assert chain.CHAIN_SYNC_KEYS == ("last_sync_buyers",)

    def test_its_bronze_tables_are_the_writers_whole_unit(self):
        """Whoever takes the buyers takes their contacts: the worker writes
        both in one transaction."""
        assert {"bronze.buyers", "bronze.buyer_contacts"} <= set(chain.CHAIN_TABLES)

    def test_its_watermark_is_left_to_the_canary(self):
        """`buyer_sync_stalled` already pages on the step's own state at 90
        minutes; judging the stamp the same step writes would page twice."""
        assert chain.CHAIN_WATERMARK_MAX_AGE_MIN is None
        assert inv.watermark_limit_min(chain) is None


# ─── The migrated schema the writers answer to ──────────────────────────────

TEST_BUYER_IDS = range(990_000_001, 990_000_100)


@pytest_asyncio.fixture
async def buyers_pg():
    async with buyers_in_postgres() as pool:
        yield pool


@needs_postgres
class TestTheMigratedSchema:
    @pytest.mark.asyncio
    async def test_each_numeric_column_is_the_one_the_worker_refuses_by(self, buyers_pg):
        """The worker refuses a loyalty figure its column cannot hold, by the
        bounds of its contract, and writes the rest. Kills: a migration that
        widens, narrows or adds a NUMERIC column of `bronze.buyers` without
        the contract, and the worker behind it, following."""
        contract = json.loads((Path(__file__).resolve().parents[2] / "rust" / "contract"
                               / "buyers.json").read_text(encoding="utf-8"))
        async with buyers_pg.acquire() as conn:
            columns = await conn.fetch(
                "SELECT column_name, numeric_precision, numeric_scale "
                "FROM information_schema.columns WHERE table_schema = 'bronze' "
                "AND table_name = 'buyers' AND data_type = 'numeric'")
        assert columns, "bronze.buyers has no NUMERIC column"
        assert {c["column_name"]: [c["numeric_precision"], c["numeric_scale"]]
                for c in columns} == contract["numeric_columns"]

    @pytest.mark.asyncio
    async def test_every_verdict_the_classifier_can_give_is_one_the_table_takes(
            self, buyers_pg):
        """A verdict `app.buyer_gender` refuses costs the portion's verdicts,
        every tick, and nothing says why but a log line. Every gender and
        confidence the classifier declares, and NULL for each, is stored."""
        from core.gender import CONFIDENCE_LADDER, GENDERS, RULES_VERSION

        pairs = [(g, c) for g in (*GENDERS, None) for c in (*CONFIDENCE_LADDER, None)]
        rows = [(buyer_id, g, c, RULES_VERSION)
                for buyer_id, (g, c) in zip(TEST_BUYER_IDS, pairs)]
        async with buyers_pg.acquire() as conn:
            await conn.executemany(
                "INSERT INTO app.buyer_gender (buyer_id, gender, method, confidence, "
                "rules_version) VALUES ($1, $2, 'test', $3, $4)", rows)
            stored = await conn.fetch(
                "SELECT gender, confidence FROM app.buyer_gender "
                "WHERE buyer_id = ANY($1::int[])", [r[0] for r in rows])
        assert sorted(map(tuple, stored), key=repr) == sorted(pairs, key=repr)


class TestTheDerivationNeverRaises:
    @pytest.mark.asyncio
    async def test_a_pool_it_cannot_get_is_a_result(self, monkeypatch):
        from unittest.mock import AsyncMock

        monkeypatch.setattr(chain, "_pool",
                            AsyncMock(side_effect=OSError("connection refused")))
        out = await chain.derive_gender_pg()
        assert out["error_class"] == "OSError" and out["written"] == 0
        assert not chain_latch.latched(chain.CHAIN)

    @pytest.mark.asyncio
    async def test_a_cancellation_still_goes_through(self, monkeypatch):
        import asyncio
        from unittest.mock import AsyncMock

        monkeypatch.setattr(chain, "_pool",
                            AsyncMock(side_effect=asyncio.CancelledError()))
        with pytest.raises(asyncio.CancelledError):
            await chain.derive_gender_pg()

    def test_its_clock_is_utc_and_the_web_processs(self):
        stamp = chain._now_utc()
        assert isinstance(stamp, datetime) and stamp.utcoffset().total_seconds() == 0


class TestTheHealthBlockCarriesAClockThatSurvivesARestart:
    @pytest.mark.asyncio
    async def test_under_the_chain_it_publishes_the_watermarks_age(self, flags, monkeypatch):
        from unittest.mock import AsyncMock

        from core import pg_buyer_sync_read
        from web.routes.api import health

        flags.setenv(chain.WRITE_ENV, "junk-s14-11")    # read by nothing
        monkeypatch.setattr(health, "_buyer_sync", lambda: {"last_ok_age_s": 60})
        monkeypatch.setattr(health, "_buyer_watermark_cache", {"age": None, "expires_at": 0.0})
        monkeypatch.setattr(pg_buyer_sync_read, "watermark_age_s", AsyncMock(return_value=12_000))
        block = await health._buyer_sync_block()
        assert block == {"last_ok_age_s": 60, "watermark_age_s": 12_000}

    @pytest.mark.asyncio
    async def test_an_unreadable_store_publishes_none(self, flags, monkeypatch):
        from unittest.mock import AsyncMock

        from core import pg_buyer_sync_read
        from web.routes.api import health

        flags.setenv(chain.WRITE_ENV, "postgres")
        monkeypatch.setattr(health, "_buyer_sync", lambda: {"last_ok_age_s": 60})
        monkeypatch.setattr(health, "_buyer_watermark_cache", {"age": None, "expires_at": 0.0})
        monkeypatch.setattr(pg_buyer_sync_read, "watermark_age_s",
                            AsyncMock(side_effect=OSError("down")))
        assert (await health._buyer_sync_block())["watermark_age_s"] is None

    @pytest.mark.asyncio
    async def test_the_age_is_read_from_the_stored_value(self, monkeypatch):
        from datetime import timezone

        from core import pg_buyer_sync_read
        from unittest.mock import AsyncMock

        now = datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc)
        for raw, age in (("2026-09-30T14:00:00+03:00", 3600), ("", None), ("junk", None)):
            monkeypatch.setattr("core.pg_chain_watermarks.read_values",
                                AsyncMock(return_value={"last_sync_buyers": raw} if raw else {}))
            assert await pg_buyer_sync_read.watermark_age_s(now=now) == age, raw
