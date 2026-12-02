"""The Meta ad spend import against a real PostgreSQL (revision 0041).

The suite's database is at the head. Meta and the NBU are
`tests/helpers/meta_ads_fakes` over `httpx.MockTransport`; everything else is
the real thing: the revision's tables, the job's writer, the read and the
app. The three tables and the job's stamp are cleared around every test.

Pinned, each named by the mutation it kills:

- the tables as the catalogue reads them, the one total a day, the CHECKs,
  and the downgrade keeping every row;
- a first run backfilling month by month, a second identical run changing
  nothing, a re-pull replacing revised days and deleting what Meta no longer
  lists inside the 7 days and nothing older, a failure stamped and redacted;
- the endpoint end to end: Bronze seeded, Silver derived, spend imported,
  the sums, the conversion with a carried rate, the cost of a new customer,
  and the new customers held to the dashboard's own statement; its 503 and
  its gate.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, patch

import httpx
import pytest
import pytest_asyncio

from core import ad_spend, meta_ads, pg
from core.duckdb_constants import B2B_MANAGER_ID
from tests.helpers.meta_ads_fakes import (
    ACCOUNT, TOKEN, FakeMeta, FakeNbu, Sleeps, meta_error, transport,
)

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

CURRENT = pg.REQUIRED_REVISION
BEFORE = "0040_promotion_source_sms_auto"
TABLES = ("app.ad_spend_daily", "app.ad_accounts", "bronze.nbu_rates")
TODAY = date(2024, 3, 5)


async def _clear(conn) -> None:
    for table in TABLES:
        await conn.execute(f"DELETE FROM {table}")
    await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", ad_spend.STATE_ROW)


@pytest_asyncio.fixture
async def pool(monkeypatch):
    """A pool on the test database, `core.pg.get_pool` answering with it,
    the import configured, and the tables cleared before and after."""
    monkeypatch.setenv("KS_PG_DSN", DSN)
    monkeypatch.setenv(meta_ads.TOKEN_ENV, TOKEN)
    monkeypatch.setenv(meta_ads.ACCOUNTS_ENV, f"act_{ACCOUNT}")
    monkeypatch.delenv(meta_ads.APP_SECRET_ENV, raising=False)
    monkeypatch.delenv(meta_ads.VERSION_ENV, raising=False)
    created = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    async with created.acquire() as conn:
        await _clear(conn)
    try:
        with patch("core.pg.get_pool", new=AsyncMock(return_value=created)):
            yield created
    finally:
        async with created.acquire() as conn:
            await _clear(conn)
        await created.close()


def _meta() -> FakeMeta:
    """Three days of spend in January and February 2024, two campaigns, one
    of them leaving $10 of 10 January unlisted (archived, say)."""
    return FakeMeta(
        totals={date(2024, 1, 10): ("100.00", 1000, 30),
                date(2024, 1, 20): ("50.00", 500, 10),
                date(2024, 2, 5): ("200.00", 2000, 60)},
        campaigns={("111", date(2024, 1, 10)): ("Winter", "60.00", 600, 20),
                   ("222", date(2024, 1, 10)): ("Gifts", "30.00", 300, 8),
                   ("111", date(2024, 1, 20)): ("Winter", "50.00", 500, 10),
                   ("111", date(2024, 2, 5)): ("Winter", "200.00", 2000, 60)})


def _nbu() -> FakeNbu:
    """No rate published for 5 February in this fake: the 4th's is carried."""
    return FakeNbu(rates={("USD", date(2024, 1, 10)): Decimal("37.5"),
                          ("USD", date(2024, 1, 20)): Decimal("38.0"),
                          ("USD", date(2024, 2, 4)): Decimal("38.2")})


async def _run(meta: FakeMeta, nbu: Optional[FakeNbu] = None, today: date = TODAY) -> Dict[str, Any]:
    async with httpx.AsyncClient(transport=transport(meta, nbu or _nbu())) as http:
        return await ad_spend.run_sync(http=http, today=today, sleep=Sleeps())


async def _spend(conn) -> List[tuple]:
    rows = await conn.fetch(
        "SELECT campaign_id, date, campaign_name, currency, spend, impressions, clicks "
        "FROM app.ad_spend_daily ORDER BY date, campaign_id NULLS FIRST")
    return [tuple(r) for r in rows]


# ─── The revision on a server ────────────────────────────────────────────────

class TestTheRevisionOnAServer:
    @pytest.mark.asyncio
    async def test_the_tables_are_there_as_the_catalogue_reads_them(self):
        conn = await asyncpg.connect(DSN)
        try:
            assert await conn.fetchval("SELECT version_num FROM meta.alembic_version") == CURRENT
            columns = {(r["table_schema"], r["table_name"], r["column_name"]):
                       (r["data_type"], r["is_nullable"]) for r in await conn.fetch(
                           "SELECT table_schema, table_name, column_name, data_type, is_nullable "
                           "FROM information_schema.columns WHERE (table_schema, table_name) IN "
                           "(('app','ad_spend_daily'), ('app','ad_accounts'), ('bronze','nbu_rates'))")}
            spend = {c: t for (s, tbl, c), t in columns.items() if tbl == "ad_spend_daily"}
            assert spend == {
                "platform": ("text", "NO"), "account_id": ("text", "NO"),
                "campaign_id": ("text", "YES"), "date": ("date", "NO"),
                "campaign_name": ("text", "YES"), "currency": ("text", "NO"),
                "spend": ("numeric", "NO"), "impressions": ("bigint", "NO"),
                "clicks": ("bigint", "NO"), "fetched_at": ("timestamp with time zone", "NO")}
            assert {c for (s, tbl, c) in columns if tbl == "nbu_rates"} == {
                "currency", "date", "rate", "rate_date", "fetched_at"}
            for table in TABLES:
                assert await conn.fetchval("SELECT obj_description($1::regclass)", table)
        finally:
            await conn.close()

    @pytest.mark.parametrize("statement", [
        # A second total for one day: NULLS NOT DISTINCT.
        "INSERT INTO app.ad_spend_daily (platform, account_id, campaign_id, date, currency, spend)"
        " VALUES ('meta', '1', NULL, '2024-01-01', 'USD', 2)",
        # Negative spend, a currency that is no code, a name with no campaign.
        "INSERT INTO app.ad_spend_daily (platform, account_id, date, currency, spend)"
        " VALUES ('meta', '1', '2024-01-02', 'USD', -1)",
        "INSERT INTO app.ad_spend_daily (platform, account_id, date, currency, spend)"
        " VALUES ('meta', '1', '2024-01-02', 'usd', 1)",
        "INSERT INTO app.ad_spend_daily (platform, account_id, campaign_name, date, currency, spend)"
        " VALUES ('meta', '1', 'x', '2024-01-02', 'USD', 1)",
        # An account nobody recorded.
        "INSERT INTO app.ad_spend_daily (platform, account_id, date, currency, spend)"
        " VALUES ('meta', '2', '2024-01-02', 'USD', 1)",
        # A rate carried from more than two weeks back, a UAH rate, a zero rate.
        "INSERT INTO bronze.nbu_rates (currency, date, rate, rate_date)"
        " VALUES ('USD', '2024-01-20', 37, '2024-01-01')",
        "INSERT INTO bronze.nbu_rates (currency, date, rate, rate_date)"
        " VALUES ('UAH', '2024-01-20', 1, '2024-01-20')",
        "INSERT INTO bronze.nbu_rates (currency, date, rate, rate_date)"
        " VALUES ('USD', '2024-01-20', 0, '2024-01-20')",
    ])
    @pytest.mark.asyncio
    async def test_every_check_refuses_what_the_writer_never_writes(self, statement):
        conn = await asyncpg.connect(DSN)
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(
                "INSERT INTO app.ad_accounts (platform, account_id, currency, timezone)"
                " VALUES ('meta', '1', 'USD', 'Europe/Kiev')")
            await conn.execute(
                "INSERT INTO app.ad_spend_daily (platform, account_id, date, currency, spend)"
                " VALUES ('meta', '1', '2024-01-01', 'USD', 1)")
            with pytest.raises(asyncpg.PostgresError):
                async with conn.transaction():
                    await conn.execute(statement)
        finally:
            await tx.rollback()
            await conn.close()

    @pytest.mark.asyncio
    async def test_the_downgrade_keeps_every_row_and_the_upgrade_is_a_no_op(self):
        from tests.helpers.alembic_sql import _alembic_sql

        conn = await asyncpg.connect(DSN)
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(
                "INSERT INTO app.ad_accounts (platform, account_id, currency, timezone)"
                " VALUES ('meta', '1', 'USD', 'Europe/Kiev')")
            await conn.execute(_alembic_sql("downgrade", f"{CURRENT}:{BEFORE}"))
            assert await conn.fetchval("SELECT version_num FROM meta.alembic_version") == BEFORE
            await pg.require_revision(BEFORE, conn=conn)
            assert await conn.fetchval("SELECT count(*) FROM app.ad_accounts") == 1
            await conn.execute(_alembic_sql("upgrade", f"{BEFORE}:{CURRENT}"))
            assert await conn.fetchval("SELECT version_num FROM meta.alembic_version") == CURRENT
            assert await conn.fetchval("SELECT count(*) FROM app.ad_accounts") == 1
        finally:
            await tx.rollback()
            await conn.close()


# ─── The writer ──────────────────────────────────────────────────────────────

class TestTheImport:
    @pytest.mark.asyncio
    async def test_a_first_run_backfills_and_stamps(self, pool):
        result = await _run(_meta())
        assert "error" not in result, result
        assert result["accounts"][ACCOUNT]["months"] == 4   # Dec, Jan, Feb, 1-4 Mar
        async with pool.acquire() as conn:
            assert await _spend(conn) == [
                (None, date(2024, 1, 10), None, "USD", Decimal("100.00"), 1000, 30),
                ("111", date(2024, 1, 10), "Winter", "USD", Decimal("60.00"), 600, 20),
                ("222", date(2024, 1, 10), "Gifts", "USD", Decimal("30.00"), 300, 8),
                (None, date(2024, 1, 20), None, "USD", Decimal("50.00"), 500, 10),
                ("111", date(2024, 1, 20), "Winter", "USD", Decimal("50.00"), 500, 10),
                (None, date(2024, 2, 5), None, "USD", Decimal("200.00"), 2000, 60),
                ("111", date(2024, 2, 5), "Winter", "USD", Decimal("200.00"), 2000, 60)]
            account = await conn.fetchrow("SELECT * FROM app.ad_accounts")
            assert (account["currency"], account["timezone"], account["account_status"]) == (
                "USD", "Europe/Kyiv", 1)
            assert (account["synced_from"], account["synced_through"]) == (
                date(2023, 12, 1), date(2024, 3, 4))
            assert account["backfilled_at"] is not None
            stamp = await conn.fetchrow("SELECT * FROM meta.mirror_state WHERE table_name = $1",
                                        ad_spend.STATE_ROW)
            assert stamp["failures_since_ok"] == 0 and stamp["last_ok_at"] is not None
            assert stamp["last_rows"] == 7
            rates = {(r["date"], r["rate"], r["rate_date"]) for r in await conn.fetch(
                "SELECT date, rate, rate_date FROM bronze.nbu_rates")}
            assert rates == {(date(2024, 1, 10), Decimal("37.500000"), date(2024, 1, 10)),
                             (date(2024, 1, 20), Decimal("38.000000"), date(2024, 1, 20)),
                             (date(2024, 2, 5), Decimal("38.200000"), date(2024, 2, 4))}

    @pytest.mark.asyncio
    async def test_the_same_answer_twice_changes_nothing(self, pool):
        """Idempotent. Kills: rows doubled, or a re-run that drifts them."""
        await _run(_meta())
        async with pool.acquire() as conn:
            before = await _spend(conn)
        result = await _run(_meta())
        assert "error" not in result
        assert result["accounts"][ACCOUNT]["window"] == ["2024-02-27", "2024-03-04"]
        async with pool.acquire() as conn:
            assert await _spend(conn) == before

    @pytest.mark.asyncio
    async def test_a_re_pulled_day_is_replaced_and_older_days_are_kept(self, pool):
        """Meta revises 28 February's spend and drops a campaign's row from
        it; a campaign row from January vanishes from its answers too. Inside
        the 7 days the revision wins and the dropped row goes; outside them
        the history stays. Kills: an upsert that keeps a stale row, or a
        prune reaching into history."""
        meta = _meta()
        meta.totals[date(2024, 2, 28)] = ("40.00", 400, 4)
        meta.campaigns[("333", date(2024, 2, 28))] = ("Spring", "40.00", 400, 4)
        await _run(meta)
        revised = _meta()
        revised.totals[date(2024, 2, 28)] = ("35.50", 390, 4)
        del revised.campaigns[("222", date(2024, 1, 10))]
        await _run(revised, today=date(2024, 3, 6))
        async with pool.acquire() as conn:
            rows = {(r[0], r[1]): r[4] for r in await _spend(conn)}
        assert rows[(None, date(2024, 2, 28))] == Decimal("35.50")
        assert ("333", date(2024, 2, 28)) not in rows
        assert rows[("222", date(2024, 1, 10))] == Decimal("30.00")

    @pytest.mark.asyncio
    async def test_an_empty_answer_deletes_nothing(self, pool):
        """Meta answers the whole re-pull window with no row (a glitch, as
        likely as a week revised to nothing). Kills: a prune on an empty
        answer, which would lose the window's oldest day for good."""
        meta = _meta()
        meta.totals[date(2024, 2, 28)] = ("40.00", 400, 4)
        await _run(meta)
        async with pool.acquire() as conn:
            before = await _spend(conn)
        assert "error" not in await _run(FakeMeta(), today=date(2024, 3, 6))
        async with pool.acquire() as conn:
            assert await _spend(conn) == before
            assert await conn.fetchval(
                "SELECT synced_through FROM app.ad_accounts") == date(2024, 3, 5)

    @pytest.mark.asyncio
    async def test_a_failure_is_stamped_with_its_class_and_no_token(self, pool):
        meta = FakeMeta(queued=[meta_error(190, 463, message=f"Malformed access token {TOKEN}")])
        result = await _run(meta)
        assert result["error"].startswith("MetaAuthError:")
        async with pool.acquire() as conn:
            stamp = await conn.fetchrow("SELECT * FROM meta.mirror_state WHERE table_name = $1",
                                        ad_spend.STATE_ROW)
            assert stamp["failures_since_ok"] == 1 and stamp["last_ok_at"] is None
            assert TOKEN not in stamp["last_error"]
            state = await ad_spend.health_state(pool, [ACCOUNT])
        assert state["last_error_class"] == "MetaAuthError"
        assert state["failures_since_ok"] == 1 and state["last_ok_age_s"] is None


# ─── The endpoint ────────────────────────────────────────────────────────────

def _at(day: date) -> datetime:
    """Midday Kyiv, so the Kyiv date is the day named."""
    return datetime(day.year, day.month, day.day, 9, 0, tzinfo=timezone.utc)


# (order id, source, returned, day, manager, buyer). January has two new
# retail customers (1 and 2) and February one (3). Not counted: a returning
# buyer (4), a buyer whose first order was a return (5), one whose first was
# on Opencart (6), and a wholesale buyer (7).
ORDERS = [
    (1, 1, False, date(2024, 1, 5), None, 1),
    (2, 1, False, date(2024, 1, 15), None, 2),
    (3, 4, False, date(2024, 2, 10), None, 2),
    (4, 1, False, date(2024, 2, 7), None, 3),
    (5, 1, False, date(2023, 11, 20), None, 4),
    (6, 2, False, date(2024, 1, 25), None, 4),
    (7, 1, True, date(2024, 2, 12), None, 5),
    (8, 3, False, date(2024, 1, 8), None, 6),
    (9, 4, False, date(2024, 2, 14), None, 6),
    (10, 1, False, date(2024, 1, 12), B2B_MANAGER_ID, 7),
]


async def _populate(conn, pool) -> None:
    from tests.integration.pg_tab_seed import derive, seed

    await seed(conn, categories=[(1, "Care", None)],
               products=[(100, "Serum", 1, "BrandA", "SKU-A", 500.0)],
               orders=[(oid, src, 19 if returned else 1, 500.0, _at(day), buyer, manager, None)
                       for oid, src, returned, day, manager, buyer in ORDERS],
               lines=[(oid, oid, 100, "item", 1, 500.0) for oid, *_ in ORDERS])
    await derive(pool)


@pytest_asyncio.fixture
async def dashboard(pool, monkeypatch):
    from tests.integration.pg_tab_seed import tab_in_postgres

    async with tab_in_postgres(DSN, monkeypatch, _populate) as seeded:
        with patch("core.pg.get_pool", new=AsyncMock(return_value=seeded)):
            assert "error" not in await _run(_meta())
        yield seeded


async def _dashboard_new_customers(pool, first: date, last: date) -> int:
    """The dashboard's own statement (`insights_period_query`), as
    `/api/customers/insights` runs it."""
    from core.repositories.customers import insights_period_query
    from core.sql_dialect import numbered

    sql, params = insights_period_query(first, last, sales_type="retail")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(numbered(sql.replace("{silver_orders}", "silver.orders")),
                                  *params)
    return int(row[1])


class TestTheEndpoint:
    @pytest.mark.asyncio
    async def test_the_months_their_spend_people_and_cost(self, dashboard):
        from tests.helpers.app_client import signed_in

        async with signed_in("admin") as visitor:
            response = await visitor.get("/api/marketing/ad-spend", params={
                "start_date": "2024-01-01", "end_date": "2024-02-29",
                "granularity": "monthly", "by_campaign": "true"})
        assert response.status_code == 200, response.text
        body = response.json()
        january, february = body["points"]
        # $100 at 37.5 and $50 at 38.0; $200 at 38.2, carried from 4 February.
        assert (january["spend_uah"], february["spend_uah"]) == (5650.0, 7640.0)
        assert january["accounts"] == [{"platform": "meta", "account_id": ACCOUNT,
                                        "currency": "USD", "spend": 150.0, "spend_uah": 5650.0}]
        assert (january["new_customers"], february["new_customers"]) == (2, 1)
        assert (january["cost_per_new_customer"], february["cost_per_new_customer"]) == (
            2825.0, 7640.0)
        assert body["totals"]["spend_uah"] == 13290.0
        assert body["totals"]["cost_per_new_customer"] == 4430.0
        assert body["rates"]["carried_forward"] == [
            {"currency": "USD", "date": "2024-02-05", "rate_date": "2024-02-04"}]
        assert [(c["campaign_id"], c["spend"]) for c in january["campaigns"]] == [
            ("111", 110.0), ("222", 30.0), (None, 10.0)]
        assert january["campaigns"][-1]["spend_uah"] == 375.0   # $10 on 10 January
        assert (body["spend_from"], body["spend_through"]) == ("2024-01-01", "2024-02-29")

    @pytest.mark.asyncio
    async def test_the_new_customers_are_the_dashboards(self, dashboard):
        """Each month's count, and the period's, against the statement the
        customer block runs. Kills: another of the four definitions of a
        first purchase, or a day's count summed into buyer-days."""
        from tests.helpers.app_client import signed_in

        async with signed_in("admin") as visitor:
            response = await visitor.get("/api/marketing/ad-spend", params={
                "start_date": "2024-01-01", "end_date": "2024-02-29", "granularity": "monthly"})
        body = response.json()
        for point in body["points"]:
            first, last = date.fromisoformat(point["from"]), date.fromisoformat(point["to"])
            assert point["new_customers"] == await _dashboard_new_customers(dashboard, first, last)
        assert body["totals"]["new_customers"] == await _dashboard_new_customers(
            dashboard, date(2024, 1, 1), date(2024, 2, 29))

    @pytest.mark.asyncio
    async def test_days_past_the_import_are_not_answered(self, dashboard):
        """The import covers to 4 March: a period to the 31st ends there.
        Kills: days nobody pulled answered as zero spend."""
        from tests.helpers.app_client import signed_in

        async with signed_in("admin") as visitor:
            response = await visitor.get("/api/marketing/ad-spend", params={
                "start_date": "2024-03-01", "end_date": "2024-03-31"})
        body = response.json()
        assert body["spend_through"] == "2024-03-04" and len(body["points"]) == 4

    @pytest.mark.asyncio
    async def test_nothing_imported_is_a_503(self, pool, monkeypatch):
        from tests.helpers.app_client import signed_in

        monkeypatch.delenv(meta_ads.TOKEN_ENV, raising=False)
        async with signed_in("admin") as visitor:
            response = await visitor.get("/api/marketing/ad-spend")
        assert response.status_code == 503
        assert response.json()["detail"] == "Meta ad spend is not configured"

    @pytest.mark.asyncio
    async def test_the_marketing_tab_is_the_gate(self, dashboard):
        from tests.helpers.app_client import signed_in

        async with signed_in("viewer", tabs="traffic") as visitor:
            assert (await visitor.get("/api/marketing/ad-spend")).status_code == 403
        async with signed_in("viewer", tabs="marketing") as visitor:
            assert (await visitor.get("/api/marketing/ad-spend")).status_code == 200
