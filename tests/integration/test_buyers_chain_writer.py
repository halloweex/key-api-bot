"""Chain 4 on a real Postgres: the hourly gender derivation and the standing
watch.

The Rust worker writes the buyers, their contacts and, beside each name, its
verdict (`tests/integration/test_rust_k2_live.py`). What Python still writes
of the chain is `derive_gender_pg`: the buyers with no verdict of the current
rules — new rules, or a portion whose verdicts the worker had to mark stale.
A verdict is a fact about a name, so it lands only beside the name it was
decided from and never over a person's, and `decided_at` keeps the moment the
answer last changed.

The buyers are seeded as the worker lands them. The names are synthetic and so
are the phone numbers.
"""
from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from core import chain_latch, pg_buyers_write as chain

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

TABLES = ("bronze.buyer_contacts", "app.buyer_gender", "bronze.buyers")


async def _clean(pool):
    async with pool.acquire() as conn:
        for table in TABLES:
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key LIKE 'owner:%'")


@pytest_asyncio.fixture
async def pool(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
    live = await asyncpg.create_pool(DSN, min_size=1, max_size=4)
    await _clean(live)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=live)), \
         patch("core.pg.require_revision", new=AsyncMock()):
        yield live
    await _clean(live)
    await live.close()


async def _held(pool, names, *, owned=True):
    """Buyers the worker landed and nobody has decided: `{id: name}`. The
    chain's owner rows stand, without which it writes nothing; left out, one
    derivation's claim of them would make every other wait."""
    async with pool.acquire() as conn:
        if owned:
            await chain_latch.claim(conn, chain.CHAIN_TABLES,
                                    chain_latch.latch(chain.CHAIN, chain.WRITE_ENV))
        await conn.executemany("INSERT INTO bronze.buyers (id, full_name) VALUES ($1, $2)",
                               list(names.items()))


async def _verdicts(pool):
    async with pool.acquire() as conn:
        return {r["buyer_id"]: dict(r) for r in await conn.fetch(
            "SELECT buyer_id, gender, method, rules_version, override_by_human, "
            "decided_at FROM app.buyer_gender ORDER BY buyer_id")}


class TestTheDerivation:
    @pytest.mark.asyncio
    async def test_a_buyer_with_no_verdict_is_decided_and_the_chain_claimed(self, pool):
        await _held(pool, {1: "Олена Петренко", 2: "Іван Коваль"}, owned=False)
        out = await chain.derive_gender_pg()
        assert (out["error"], out["pending"], out["written"]) == (None, 2, 2)
        verdicts = await _verdicts(pool)
        assert verdicts[1]["gender"] == "f" and verdicts[2]["gender"] == "m"
        assert chain_latch.latched(chain.CHAIN)
        stamp = chain_latch.latched_at(chain.CHAIN)
        assert await chain_latch.read_owners(pool) == {t: stamp for t in chain.CHAIN_TABLES}

    @pytest.mark.asyncio
    async def test_decided_at_is_the_web_processs_utc_clock_not_postgres_now(self, pool):
        stamp = datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc)
        await _held(pool, {1: "Олена Петренко"})
        with patch.object(chain, "_now_utc", return_value=stamp):
            await chain.derive_gender_pg()
        assert (await _verdicts(pool))[1]["decided_at"] == stamp

    @pytest.mark.asyncio
    async def test_an_equal_verdict_is_not_rewritten(self, pool):
        """`decided_at` is the moment the answer last changed."""
        first = datetime(2026, 9, 1, tzinfo=timezone.utc)
        await _held(pool, {1: "Олена Петренко"})
        with patch.object(chain, "_now_utc", return_value=first):
            await chain.derive_gender_pg()
        with patch.object(chain, "_now_utc", return_value=first + timedelta(days=1)):
            out = await chain.derive_gender_pg(rebuild_all=True)
        assert (out["pending"], out["written"]) == (1, 0)
        assert (await _verdicts(pool))[1]["decided_at"] == first

    @pytest.mark.asyncio
    async def test_a_humans_decision_is_never_overwritten(self, pool):
        """Not chosen by a full re-derivation, and not written over when it
        lands after one has chosen."""
        from core.gender import classify

        await _held(pool, {1: "Олена Петренко"})
        await chain.derive_gender_pg()
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE app.buyer_gender SET gender = 'm', override_by_human = TRUE "
                "WHERE buyer_id = 1")
        assert (await chain.derive_gender_pg(rebuild_all=True))["pending"] == 0
        async with pool.acquire() as conn:
            written = await chain._write_gender_rows(
                conn, [(1, "Олена Петренко", classify("Олена Петренко"))],
                datetime.now(timezone.utc))
        assert written == 0
        verdict = (await _verdicts(pool))[1]
        assert verdict["gender"] == "m" and verdict["override_by_human"] is True

    @pytest.mark.asyncio
    async def test_the_verdicts_the_worker_marked_stale_are_decided_again(self, pool):
        """What the worker leaves of a portion whose verdicts Postgres refused:
        its own statement marks them, and only this derivation decides them.
        Kills: a mark the derivation does not select — a renamed buyer would
        keep the old name's verdict for good."""
        contract = json.loads((Path(__file__).resolve().parents[2] / "rust" / "contract"
                               / "buyers.json").read_text(encoding="utf-8"))
        await _held(pool, {1: "Олена Петренко", 2: "Марія Шевченко"})
        await chain.derive_gender_pg()
        async with pool.acquire() as conn:
            await conn.execute("UPDATE bronze.buyers SET full_name = 'Іван Петренко' "
                               "WHERE id = 1")
            await conn.execute(contract["stale_verdicts_sql"], [1])
        out = await chain.derive_gender_pg()
        assert (out["pending"], out["written"]) == (1, 1)
        assert (await _verdicts(pool))[1]["gender"] == "m"


class TestAVerdictLandsOnlyBesideItsName:
    @pytest.mark.asyncio
    async def test_the_statement_drops_a_verdict_for_a_name_nobody_holds(self, pool):
        from core.gender import classify

        await _held(pool, {1: "Іван Петренко"})
        async with pool.acquire() as conn:
            written = await chain._write_gender_rows(
                conn, [(1, "Олена Петренко", classify("Олена Петренко"))],
                datetime.now(timezone.utc))
        assert written == 0 and await _verdicts(pool) == {}

    @pytest.mark.asyncio
    async def test_a_rename_that_commits_mid_derivation_is_seen(self, pool):
        """The critic's a11, run: the derivation read a buyer's old name, and
        a rename is in flight when it writes. Without the share lock the
        INSERT's snapshot still sees the old name and the old name's verdict
        lands at the current rules version — and nothing ever selects that
        buyer again. With it, the derivation waits for the rename and drops
        the verdict."""
        await _held(pool, {1: "Олена Петренко"})

        renamer = await pool.acquire()
        tx = renamer.transaction()
        await tx.start()
        try:
            await renamer.execute(
                "UPDATE bronze.buyers SET full_name = 'Іван Петренко' WHERE id = 1")
            derive = asyncio.ensure_future(chain.derive_gender_pg())
            await asyncio.sleep(0.5)
            assert not derive.done(), "the derivation did not wait for the rename"
            await tx.commit()
        finally:
            await pool.release(renamer)
        out = await asyncio.wait_for(derive, 10)
        assert out["error"] is None and out["pending"] == 1
        assert out["written"] == 0
        assert await _verdicts(pool) == {}, "the old name's verdict landed"

    @pytest.mark.asyncio
    async def test_two_derivations_over_one_set_agree(self, pool):
        await _held(pool, {i: "Олена Петренко" for i in range(1, 40)})
        a, b = await asyncio.wait_for(asyncio.gather(
            chain.derive_gender_pg(), chain.derive_gender_pg()), 20)
        assert a["error"] is None and b["error"] is None
        assert a["written"] + b["written"] == 39
        assert len(await _verdicts(pool)) == 39

    @pytest.mark.asyncio
    async def test_nothing_pending_latches_nothing(self, pool):
        assert (await chain.derive_gender_pg())["pending"] == 0
        assert not chain_latch.marker_path(chain.CHAIN).exists()


class TestTheStandingWatchReadsRealRows:
    """`pg_chain_invariants._read_buyers` against a real Postgres, each fact
    seeded once — the unit recorder answers zeros whatever the SQL (review of
    PR-3)."""

    @pytest.mark.asyncio
    async def test_each_fact_lands_in_its_field_and_its_finding(self, pool):
        from core import pg_chain_invariants as inv

        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO bronze.buyers (id, full_name, phone, email) VALUES "
                "(1, 'Олена', '+380500000001', NULL), "      # clean
                "(2, NULL, NULL, NULL), "                     # NULL name
                "(3, 'Іван', NULL, 'x@example.com'), "        # email, no contact
                "(4, 'Марія', '', NULL)")                     # '' is the parse
            await conn.execute(
                "INSERT INTO bronze.buyer_contacts (buyer_id, contact_type, value, "
                "is_primary) VALUES (1, 'phone', '+380500000001', true), "
                "(99, 'phone', '+380500000099', true)")        # orphan contact
            await conn.execute(
                "INSERT INTO app.buyer_gender (buyer_id, gender, method, "
                "rules_version) VALUES (1, 'f', 'given', 1), (98, 'm', 'given', 1), "
                "(97, 'm', 'given', 1)")                       # two orphan verdicts
            stamp = datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc)
            facts = await inv._read_buyers(conn, stamp)
        assert facts.buyers == 4
        assert facts.nulls.counts == {"full_name": 1}
        assert (facts.contact_missing, facts.contact_missing_sample) == (1, (3,))
        assert (facts.orphan_contacts, facts.orphan_verdicts) == (1, 2)
        assert facts.orphan_sample == (97, 98, 99)
        issues = {i.check_name: i for i in inv.check_chain_invariants(inv.Facts(
            watched=(chain.CHAIN,), now=stamp, buyers=facts))}
        assert set(issues) == {inv.BUYER_ORPHANS, inv.CONTACT_MISSING, inv.COLUMN_NULL}
        assert issues[inv.BUYER_ORPHANS].count == 3
