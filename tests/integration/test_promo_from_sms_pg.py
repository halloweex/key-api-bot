"""A promotion recorded from an SMS send, against a real PostgreSQL (revision
0040).

The suite's database is at the head. The revision's downgrade and upgrade, as
Alembic renders them, run inside a transaction that is always rolled back;
the promotions' versions are emptied before and after every other test here,
and `tests/integration/pg_sms_seed.on_postgres` empties them with the SMS
tables, since a send now writes one.

Pinned, each named by the mutation it kills:

- the CHECK accepts `sms_auto` and nothing else new, under the name 0039's
  column constraint was given; the downgrade refuses while such a version
  exists and puts 0039's CHECK back without one;
- the writer: a send's promotion is version 1, nobody's; concurrent records
  of one campaign make one; a campaign any version names records none;
  `confirm` writes the same content as `form_from_sms`, once; the forecast's
  read and the Monday question see an unconfirmed promotion;
- the API: `POST …/confirm` 200, then 409; 404; a PUT of the same content
  confirms;
- the hook through the send routes over the store production runs: one
  promotion for a send and its rest, none for a follow-up, a campaign a
  promotion names, a send nothing of which was accepted, or a hook that
  fails — and the send's answer the same each time; the readers told;
- the bot's taps through its own adapter and pool.
"""
from __future__ import annotations

import asyncio
import importlib
import os
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import List
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

import asyncpg
import httpx
import pytest
import pytest_asyncio

from core import pg, promo_from_sms, promotions
from tests.helpers.app_client import ConnectionPerAcquire

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

CURRENT = pg.REQUIRED_REVISION
BEFORE = "0039_promotions"
TABLES = ("app.promotion_versions", "app.promotion_checkins", "app.promotion_asks")
KYIV = ZoneInfo("Europe/Kyiv")

_INSERT = ("INSERT INTO app.promotion_versions (promotion_id, version, source, status, "
           "name, starts_on, ends_on, kind, scope) VALUES ($1, 1, $2, 'planned', 'x', "
           "'2027-01-01', '2027-01-01', 'other', 'store')")


async def _stamp(conn) -> str:
    return await conn.fetchval("SELECT version_num FROM meta.alembic_version")


async def _accepts(conn, source: str, promotion_id: int = -71) -> bool:
    """Whether the CHECK takes a version with `source`, in a savepoint."""
    try:
        async with conn.transaction():
            await conn.execute(_INSERT, promotion_id, source)
            raise _Undo()
    except _Undo:
        return True
    except asyncpg.CheckViolationError:
        return False


class _Undo(Exception):
    """Rolls a savepoint back after a statement that succeeded."""


# ─── The revision on a server ────────────────────────────────────────────────

class TestTheRevisionOnAServer:
    @pytest.mark.asyncio
    async def test_the_check_takes_sms_auto_and_nothing_else_new(self):
        conn = await asyncpg.connect(DSN)
        tx = conn.transaction()
        await tx.start()
        try:
            assert await _stamp(conn) == CURRENT
            for source in ("form", "form_from_sms", "sms_auto"):
                assert await _accepts(conn, source), source
            for source in ("csv", "SMS_AUTO", "auto"):
                assert not await _accepts(conn, source), source
        finally:
            await tx.rollback()
            await conn.close()

    @pytest.mark.asyncio
    async def test_one_check_on_the_source_under_0039s_name(self):
        """Kills: a DROP IF EXISTS of a name the server never gave, which
        drops nothing and leaves 0039's CHECK refusing `sms_auto` beside the
        new one."""
        conn = await asyncpg.connect(DSN)
        try:
            rows = await conn.fetch(
                "SELECT conname, pg_get_constraintdef(oid) AS def FROM pg_constraint "
                "WHERE conrelid = 'app.promotion_versions'::regclass AND contype = 'c' "
                "AND pg_get_constraintdef(oid) LIKE '%source%'")
            assert [r["conname"] for r in rows] == ["promotion_versions_source_check"]
            assert "'sms_auto'" in rows[0]["def"]
            comment = await conn.fetchval(
                "SELECT col_description('app.promotion_versions'::regclass, "
                "(SELECT attnum FROM pg_attribute WHERE attrelid = "
                "'app.promotion_versions'::regclass AND attname = 'source'))")
            assert comment and "sms_auto" in comment and "unconfirmed" in comment
        finally:
            await conn.close()

    @pytest.mark.asyncio
    async def test_the_downgrade_refuses_while_a_version_says_sms_auto(self):
        """It says how many, and the database stays at 0040 with its CHECK.
        Kills: a downgrade whose old CHECK fails on the row with a message
        nobody can act on — or that rewrites the row."""
        from tests.helpers.alembic_sql import _alembic_sql

        down = _alembic_sql("downgrade", f"{CURRENT}:{BEFORE}")
        conn = await asyncpg.connect(DSN)
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(_INSERT, -72, "sms_auto")
            with pytest.raises(asyncpg.RaiseError) as refused:
                async with conn.transaction():
                    await conn.execute(down)
            assert "refusing to downgrade below 0040_promotion_source_sms_auto" in str(
                refused.value)
            assert "1 version(s) with source sms_auto" in str(refused.value)
            assert await _stamp(conn) == CURRENT
            assert await _accepts(conn, "sms_auto")
            assert await conn.fetchval(
                "SELECT source FROM app.promotion_versions WHERE promotion_id = -72") == "sms_auto"
        finally:
            await tx.rollback()
            await conn.close()

    @pytest.mark.asyncio
    async def test_without_one_it_puts_0039s_check_back_and_up_again(self):
        """Down to 0039 an image at 0039 passes its check and the table
        refuses `sms_auto` again; up again it takes it. Kills: a downgrade
        that leaves the wider CHECK behind, or an upgrade that is not
        repeatable."""
        from tests.helpers.alembic_sql import _alembic_sql

        conn = await asyncpg.connect(DSN)
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(_INSERT, -73, "form_from_sms")
            await conn.execute(_alembic_sql("downgrade", f"{CURRENT}:{BEFORE}"))
            assert await _stamp(conn) == BEFORE
            await pg.require_revision(BEFORE, conn=conn)
            assert not await _accepts(conn, "sms_auto")
            assert await _accepts(conn, "form")
            assert await conn.fetchval(
                "SELECT count(*) FROM app.promotion_versions WHERE promotion_id = -73") == 1
            await conn.execute(_alembic_sql("upgrade", f"{BEFORE}:{CURRENT}"))
            assert await _stamp(conn) == CURRENT
            assert await _accepts(conn, "sms_auto")
            # And once more over itself: the DROP is IF EXISTS. 0040's own
            # file, not the head's: 0041 to 0043 (К2's shadow, К2's live
            # write, the ad spend) follow it.
            from tests import migration_replay as replay

            for statement in replay.statements(
                    replay.load(replay.VERSIONS / "0040_promotion_source_sms_auto.py"),
                    "upgrade"):
                await conn.execute(statement)
            assert await _accepts(conn, "sms_auto")
        finally:
            await tx.rollback()
            await conn.close()


# ─── The writer ──────────────────────────────────────────────────────────────

async def _clear(conn) -> None:
    for table in TABLES:
        await conn.execute(f"DELETE FROM {table}")


@pytest_asyncio.fixture
async def db():
    """A pool `core.pg.get_pool` answers with, the promotions' tables empty
    before and after."""
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=10)
    try:
        async with pool.acquire() as conn:
            await _clear(conn)
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)):
            yield pool
    finally:
        try:
            async with pool.acquire() as conn:
                await _clear(conn)
        finally:
            await pool.close()


async def _rows(pool, pid=None) -> List[asyncpg.Record]:
    async with pool.acquire() as conn:
        if pid is None:
            return await conn.fetch("SELECT * FROM app.promotion_versions "
                                    "ORDER BY promotion_id, version")
        return await conn.fetch("SELECT * FROM app.promotion_versions "
                                "WHERE promotion_id = $1 ORDER BY version", pid)


def _draft(campaign: str = "bf-2026", day: date = date(2027, 3, 5),
           text: str = "BLACK FRIDAY до -50%! Лише до 08.03") -> promotions.PromotionIn:
    return promo_from_sms.draft(campaign, text, datetime(day.year, day.month, day.day, 10,
                                                         tzinfo=KYIV))


class TestTheWriter:
    @pytest.mark.asyncio
    async def test_a_send_is_version_one_unconfirmed_and_nobodys(self, db):
        made = await promotions.create_from_sms(_draft())
        assert made is not None
        (row,) = await _rows(db, made.id)
        assert (row["version"], row["status"], row["source"], row["recorded_by"]) == (
            1, "planned", "sms_auto", None)
        assert (row["starts_on"], row["ends_on"], row["discount_pct"], row["kind"]) == (
            date(2027, 3, 5), date(2027, 3, 8), Decimal("50.00"), "black_friday")
        assert (row["scope"], row["scope_items"], row["channels"], row["sms_campaign"]) == (
            "store", [], ["sms"], "bf-2026")
        assert row["note"] == promo_from_sms.NOTE

    @pytest.mark.asyncio
    async def test_concurrent_records_of_one_campaign_make_one(self, db):
        """The named read is under the lock. Kills: a send and its rest, or
        two web workers, each recording one."""
        made = await asyncio.gather(*(promotions.create_from_sms(_draft()) for _ in range(6)))
        assert len([m for m in made if m is not None]) == 1
        assert len(await _rows(db)) == 1

    @pytest.mark.asyncio
    async def test_a_campaign_any_version_names_records_none(self, db):
        """Typed by hand from the SMS, then renamed away and cancelled: its
        first version still names the campaign."""
        typed = await promotions.create(
            promotions.parse({"name": "BF", "starts_on": "2027-03-05", "ends_on": "2027-03-08",
                              "kind": "black_friday", "scope": "store",
                              "sms_campaign": "bf-2026"}), by=1, sms_view=True)
        await promotions.update(typed.id, promotions.parse({
            "name": "BF", "starts_on": "2027-03-05", "ends_on": "2027-03-08",
            "kind": "black_friday", "scope": "store"}), by=1, sms_view=True)
        await promotions.cancel(typed.id, by=1)
        assert await promotions.create_from_sms(_draft()) is None
        assert len(await _rows(db)) == 3

    @pytest.mark.asyncio
    async def test_confirm_once_with_the_same_content(self, db):
        made = await promotions.create_from_sms(_draft())
        assert made is not None
        confirmed = await promotions.confirm(made.id, by=4242)
        with pytest.raises(promotions.PromotionConflict):
            await promotions.confirm(made.id, by=4242)
        first, second = await _rows(db, made.id)
        assert (second["version"], second["source"], second["recorded_by"]) == (
            2, "form_from_sms", 4242)
        same = ("name", "starts_on", "ends_on", "kind", "discount_pct", "scope",
                "scope_items", "channels", "sms_campaign", "note", "status")
        assert {c: first[c] for c in same} == {c: second[c] for c in same}
        assert confirmed.created_at == made.recorded_at
        cancelled = await promotions.cancel(made.id, by=1)
        assert cancelled.status == "cancelled"
        with pytest.raises(promotions.PromotionConflict, match="is cancelled"):
            await promotions.confirm(made.id, by=1)

    @pytest.mark.asyncio
    async def test_the_forecast_and_the_monday_question_see_an_unconfirmed_one(self, db):
        """«The forecast keeps counting planned promotions; an unconfirmed one
        counts», and the Monday question leaves its campaign out."""
        made = await promotions.create_from_sms(_draft())
        assert made is not None
        listed = await promotions.current(date(2027, 3, 1), date(2027, 3, 31))
        assert [(p.id, p.data.source) for p in listed] == [(made.id, "sms_auto")]
        assert await promotions.campaigns_named() == {"bf-2026"}


# ─── The API ─────────────────────────────────────────────────────────────────

@pytest.fixture
def through_the_app(db):
    with patch("core.pg.get_pool", new=AsyncMock(return_value=ConnectionPerAcquire(DSN))):
        yield db


class TestTheApi:
    @pytest.mark.asyncio
    async def test_confirm_then_nothing_to_confirm(self, through_the_app, admin_client):
        made = await promotions.create_from_sms(_draft())
        assert made is not None
        (listed,) = admin_client.get("/api/promotions", params={
            "from": "2027-03-01", "to": "2027-03-31"}).json()["promotions"]
        assert (listed["source"], listed["status"], listed["version"]) == (
            "sms_auto", "planned", 1)

        confirmed = admin_client.post(f"/api/promotions/{made.id}/confirm")
        assert confirmed.status_code == 200, confirmed.text
        assert confirmed.json() == {**listed, "version": 2, "source": "form_from_sms",
                                    "updated_at": confirmed.json()["updated_at"]}
        again = admin_client.post(f"/api/promotions/{made.id}/confirm")
        assert again.status_code == 409
        assert again.json() == {"detail": f"Promotion {made.id} has nothing to confirm"}
        assert admin_client.post("/api/promotions/987654321/confirm").status_code == 404
        assert len(await _rows(through_the_app, made.id)) == 2

    @pytest.mark.asyncio
    async def test_a_put_of_the_same_content_confirms_it(self, through_the_app, admin_client):
        made = await promotions.create_from_sms(_draft())
        assert made is not None
        (listed,) = admin_client.get("/api/promotions", params={
            "from": "2027-03-01", "to": "2027-03-31"}).json()["promotions"]
        body = {**listed, "source": "form"}
        saved = admin_client.put(f"/api/promotions/{made.id}", json=body)
        assert saved.status_code == 200, saved.text
        assert (saved.json()["version"], saved.json()["source"]) == (2, "form")
        assert admin_client.put(f"/api/promotions/{made.id}", json=body).json()["version"] == 2
        refused = admin_client.put(f"/api/promotions/{made.id}",
                                   json={**listed, "source": "sms_auto"})
        assert refused.status_code == 400
        assert refused.json() == {"detail": "source: Must be one of form, form_from_sms"}


# ─── The hook through the send routes ────────────────────────────────────────

@pytest_asyncio.fixture
async def real_store(tmp_path, monkeypatch):
    """The SMS repository on Postgres, handed to the routes as `get_store()`
    answers it; the readers of the message the admin 10, in Russian; every
    message the hook sets on its way waited for before the pool closes."""
    from tests.integration import pg_sms_seed

    sent: List[dict] = []

    async def send(text, parse_mode="HTML", *, token=None, chat_ids=None,
                   reply_markup=None):
        sent.append({"text": text, "chat_ids": list(chat_ids or ()),
                     "reply_markup": reply_markup})
        return len(list(chat_ids or ()))

    config = importlib.import_module("core.config")
    monkeypatch.setattr(config, "ADMIN_USER_IDS", {10})
    monkeypatch.setattr(config, "DASHBOARD_URL", "https://ks.example")
    monkeypatch.setattr("core.telegram_alerts.send_admin_message_http", send)
    monkeypatch.setattr("core.bot_prefs.read_user_languages",
                        lambda ids, defaults=None: {i: "ru" for i in ids})
    monkeypatch.delenv("KS_PROMO_ASK_RECIPIENTS", raising=False)
    async with pg_sms_seed.on_postgres(monkeypatch) as pool:
        store = pg_sms_seed.store(tmp_path, "promo-from-sms.duckdb")

        async def _get_store():
            return store

        monkeypatch.setattr("web.routes.api.customers.get_store", _get_store)
        try:
            yield store, pool, sent
        finally:
            await promo_from_sms.settle()


@pytest_asyncio.fixture
async def aclient():
    """The app in this test's loop, where the store's pool was made."""
    from web.main import app

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://testserver") as ac:
        yield ac


@pytest.fixture(autouse=True)
def _limits():
    from web.ratelimit import limiter

    limiter.reset()
    yield
    limiter.reset()


@pytest.fixture
def gateway(monkeypatch):
    from tests.helpers.sms_send_gateway import install_gateway

    return install_gateway(monkeypatch)


def _member(buyer_id: int) -> dict:
    return {"buyerId": buyer_id, "phone": f"38050{buyer_id:07d}", "tier": "ALL",
            "assignment": "target", "orders": 2, "revenueLtv": 1000.0,
            "marginLtv": 500.0, "recencyDays": 30}


async def _frozen(store, campaign: str, buyers, criteria=None) -> None:
    await store.freeze_sms_campaign(
        campaign=campaign, customers=[_member(b) for b in buyers],
        criteria=criteria or {"grouping": "single"}, ltv_basis="margin",
        sales_type="retail", holdout_pct=0)


def _headers() -> dict:
    from tests.sessions import hardcoded_admin, session_cookie

    return {"Cookie": session_cookie(hardcoded_admin(), "admin")}


def _send(aclient, campaign: str, text: str, rest: bool = False):
    path = f"/api/customers/sms-campaigns/{campaign}/{'send-rest' if rest else 'send'}"
    params = {"confirm_campaign": campaign}
    if not rest:
        params["text"] = text
    return aclient.post(path, params=params, headers=_headers())


async def _promotions(pool) -> List[asyncpg.Record]:
    async with pool.acquire() as conn:
        return await conn.fetch("SELECT * FROM app.promotion_versions "
                                "ORDER BY promotion_id, version")


async def _sent_at(pool, campaign: str) -> datetime:
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT sent_at FROM app.sms_campaigns WHERE campaign = $1", campaign)


def _text_ending(days: int) -> tuple:
    """A text that ends the promotion `days` after today in Kyiv, and that
    day."""
    end = datetime.now(KYIV).date() + timedelta(days=days)
    return f"BLACK FRIDAY до -50%! Лише до {end:%d.%m.%Y} на koreanstory.com.ua", end


class TestTheHookThroughTheSend:
    @pytest.mark.asyncio
    async def test_a_send_records_one_promotion_and_tells_the_readers(
            self, aclient, real_store, gateway):
        store, pool, told = real_store
        await _frozen(store, "bf-auto", [1, 2])
        text, end = _text_ending(3)

        r = await _send(aclient, "bf-auto", text)
        assert r.status_code == 200, r.text
        await promo_from_sms.settle()

        (row,) = await _promotions(pool)
        start = (await _sent_at(pool, "bf-auto")).astimezone(KYIV).date()
        assert (row["version"], row["status"], row["source"], row["recorded_by"]) == (
            1, "planned", "sms_auto", None)
        assert (row["name"], row["sms_campaign"], row["kind"], row["discount_pct"]) == (
            "bf-auto", "bf-auto", "black_friday", Decimal("50.00"))
        assert (row["starts_on"], row["ends_on"]) == (start, end)
        (message,) = told
        assert message["chat_ids"] == [10]
        (made,) = await promotions.versions(row["promotion_id"])
        assert message["text"] == promo_from_sms.render("ru", made)
        assert message["reply_markup"] == promo_from_sms.keyboard(
            "ru", row["promotion_id"], "https://ks.example")

    @pytest.mark.asyncio
    async def test_the_rest_and_a_second_send_record_no_second(
            self, aclient, real_store, gateway, monkeypatch):
        """A send that broke off records the promotion; the rest sent after
        it finds it there. Kills: a promotion per send of one campaign."""
        store, pool, _told = real_store
        monkeypatch.setattr("web.routes.api.customers.RECIPIENTS_PER_REQUEST", 2)
        await _frozen(store, "bf-rest", [1, 2, 3])
        gateway.send_failures = [None, 405]
        text, _end = _text_ending(4)

        first = await _send(aclient, "bf-rest", text)
        assert first.status_code == 200, first.text
        assert (first.json()["accepted"], first.json()["unsent"]) == (2, 1)
        rest = await _send(aclient, "bf-rest", text, rest=True)
        assert rest.status_code == 200, rest.text
        assert rest.json()["accepted"] == 1
        again = await _send(aclient, "bf-rest", text)
        assert (again.status_code, again.json()["reason"]) == (409, "already_sent")
        await promo_from_sms.settle()
        assert [(r["sms_campaign"], r["version"]) for r in await _promotions(pool)] == [
            ("bf-rest", 1)]

    @pytest.mark.asyncio
    async def test_a_rest_records_it_when_the_send_accepted_nothing(
            self, aclient, real_store, gateway, monkeypatch):
        """The first batch refused outright after a stoplisted one: nothing
        of the campaign accepted, so nothing recorded — until the rest goes.
        Kills: the trigger read off one send's answer instead of the roster."""
        store, pool, _told = real_store
        monkeypatch.setattr("web.routes.api.customers.RECIPIENTS_PER_REQUEST", 1)
        await _frozen(store, "bf-late", [1, 2])
        gateway.stoplisted = {"380500000001"}
        gateway.send_failures = [None, 405]
        text, _end = _text_ending(2)

        first = await _send(aclient, "bf-late", text)
        assert first.status_code == 200, first.text
        assert (first.json()["accepted"], first.json()["unsent"]) == (0, 1)
        await promo_from_sms.settle()
        assert await _promotions(pool) == []

        rest = await _send(aclient, "bf-late", text, rest=True)
        assert rest.status_code == 200, rest.text
        await promo_from_sms.settle()
        assert [r["sms_campaign"] for r in await _promotions(pool)] == ["bf-late"]

    @pytest.mark.asyncio
    async def test_a_follow_up_records_none(self, aclient, real_store, gateway):
        store, pool, told = real_store
        await _frozen(store, "bf-push", [7, 8],
                      criteria={"grouping": "single", "followUpOf": "bf-root"})
        text, _end = _text_ending(1)

        r = await _send(aclient, "bf-push", text)
        assert r.status_code == 200, r.text
        await promo_from_sms.settle()
        assert await _promotions(pool) == [] and told == []

    @pytest.mark.asyncio
    async def test_a_campaign_a_promotion_names_records_none(self, aclient, real_store, gateway):
        store, pool, told = real_store
        typed = await promotions.create(promotions.parse({
            "name": "Набрана вручну", "starts_on": "2027-03-05", "ends_on": "2027-03-08",
            "kind": "other", "scope": "store", "sms_campaign": "bf-typed",
            "source": "form_from_sms"}), by=5, sms_view=True)
        await _frozen(store, "bf-typed", [1])
        text, _end = _text_ending(1)

        r = await _send(aclient, "bf-typed", text)
        assert r.status_code == 200, r.text
        await promo_from_sms.settle()
        assert [r["promotion_id"] for r in await _promotions(pool)] == [typed.id]
        assert told == []

    @pytest.mark.asyncio
    async def test_a_send_nothing_of_which_was_accepted_records_none(
            self, aclient, real_store, gateway):
        store, pool, told = real_store
        await _frozen(store, "bf-stop", [1, 2])
        gateway.stoplisted = {"380500000001", "380500000002"}
        text, _end = _text_ending(1)

        r = await _send(aclient, "bf-stop", text)
        assert r.status_code == 200, r.text
        assert r.json()["accepted"] == 0
        await promo_from_sms.settle()
        assert await _promotions(pool) == [] and told == []

    @pytest.mark.asyncio
    async def test_a_failing_hook_leaves_the_send_as_it_was(
            self, aclient, real_store, gateway, monkeypatch):
        """The read raising, then the insert: the same 200 and the same body
        as a send whose hook recorded, the roster recorded, no promotion.
        Kills: a hook whose failure became the send's."""
        from core.store import AnalyticsStore

        store, pool, _told = real_store
        text, _end = _text_ending(1)
        await _frozen(store, "bf-ok", [1, 2])
        normal = await _send(aclient, "bf-ok", text)
        assert normal.status_code == 200, normal.text

        async def broken_read(self, campaign):
            raise RuntimeError("the read failed")

        await _frozen(store, "bf-read", [11, 12])
        with monkeypatch.context() as m:
            m.setattr(AnalyticsStore, "get_sms_campaign_sent", broken_read)
            failed_read = await _send(aclient, "bf-read", text)

        async def broken_insert(data, *, conn=None):
            raise RuntimeError("the insert failed")

        await _frozen(store, "bf-insert", [21, 22])
        with monkeypatch.context() as m:
            m.setattr(promotions, "create_from_sms", broken_insert)
            failed_insert = await _send(aclient, "bf-insert", text)

        for failed, campaign in ((failed_read, "bf-read"), (failed_insert, "bf-insert")):
            assert failed.status_code == normal.status_code
            assert failed.json() == {**normal.json(), "campaign": campaign}
            assert await _sent_at(pool, campaign) is not None
        await promo_from_sms.settle()
        assert [r["sms_campaign"] for r in await _promotions(pool)] == ["bf-ok"]


# ─── The bot's taps ─────────────────────────────────────────────────────────

class TestTheBotsTaps:
    @pytest.mark.asyncio
    async def test_through_its_adapter_and_its_own_pool(self, db, tmp_path, monkeypatch):
        """The bot's loop thread and pool, `core.promotions`' one writer.
        Kills: a tap written somewhere the page does not read, a second
        version for a second tap, or [Не акция] undoing a confirmation."""
        from bot import store_sqlite
        from bot.store_postgres import PostgresBotStore
        from core.promo_from_sms import CANCELLED, CONFIRMED, MISSING, Tap

        one = await promotions.create_from_sms(_draft("bf-one"))
        two = await promotions.create_from_sms(_draft("bf-two"))
        assert one is not None and two is not None
        monkeypatch.setattr(store_sqlite, "DB_PATH", tmp_path / "bot.db")
        store = PostgresBotStore(DSN)
        try:
            store.initialise()
            asks = store.promo_asks
            taps = [
                asks.confirm_from_sms(promotion_id=one.id, by_user_id=4242),
                asks.confirm_from_sms(promotion_id=one.id, by_user_id=4343),
                asks.dismiss_from_sms(promotion_id=one.id, by_user_id=4343),
                asks.dismiss_from_sms(promotion_id=two.id, by_user_id=4343),
                asks.confirm_from_sms(promotion_id=two.id, by_user_id=4242),
                asks.dismiss_from_sms(promotion_id=two.id, by_user_id=4242),
                asks.confirm_from_sms(promotion_id=two.id + 1000, by_user_id=4242),
            ]
        finally:
            store.close()
        assert taps == [Tap(CONFIRMED, True), Tap(CONFIRMED, False), Tap(CONFIRMED, False),
                        Tap(CANCELLED, True), Tap(CANCELLED, False), Tap(CANCELLED, False),
                        Tap(MISSING, False)]
        assert [(r["version"], r["status"], r["source"], r["recorded_by"])
                for r in await _rows(db, one.id)] == [
            (1, "planned", "sms_auto", None), (2, "planned", "form_from_sms", 4242)]
        assert [(r["version"], r["status"], r["source"], r["recorded_by"])
                for r in await _rows(db, two.id)] == [
            (1, "planned", "sms_auto", None), (2, "cancelled", "sms_auto", 4343)]
