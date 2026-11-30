"""Exclusions of an SMS audience, run against PostgreSQL.

«Кроме тех, кто…» (the owner, 2026-11-30): "except whoever bought in the last
seven days", "except whoever got an SMS in the last three". A phone number any
rule names gets no SMS, in neither arm. What is proved here by running SQL:

* **A number leaves whole, and nobody else's arm moves.** The rule is applied
  to the numbers the one-SMS-per-phone dedupe left: a number whose *losing*
  record bought is excluded, and one whose *winning* record bought is not
  handed to the other record — which, being another buyer, would be another
  hash and possibly another arm (the critic's finding 1). Every number that
  stays keeps the record and the arm it had without exclusions.
* **What a purchase is**: every sales type — b2b, internal, the exhibition,
  the offline store — on a source that counts as revenue, never a return,
  under any record whose phone has the same last nine digits; its period and
  what was bought are one order line's.
* **The periods**: the last N days are N + 1 calendar days in Kyiv; from and
  to are inclusive, and either may be open.
* **What a message is**: a sent campaign's target whose message the gateway
  took — never its control, never a campaign that has not gone out — by the
  Kyiv date of the send; one campaign by name, which must have been sent.
* **What the preview says**: per rule `matched`, `removed`, `removedTarget`
  and `onlyHere`; the funnel's `notExcluded`; totals, segments, rows and each
  group's `recipients` after the rules.
* **The freeze and the file** leave the excluded numbers out, and the frozen
  criteria state each rule with the dates it resolved to.

The wire's bounds and the text of the query are `tests/unit/test_sms_exclusions.py`.
Skipped without `KS_PG_DSN`, which CI always sets and fails on skipping.
"""
from __future__ import annotations

import csv
import io
import json
from datetime import datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio

from core.repositories.customers import (
    SmsAudienceFilters, SmsAudienceGroup, SmsExclusionRefused, SmsExclusionRule,
)
from core.sms_holdout import assign_arm
from tests.helpers.app_client import signed_in
from tests.helpers.sms_audience_routes import (
    CAMPAIGNS, EXPORT, SEGMENTS, arms, buyer_ids, frozen_campaign, frozen_members,
)
from tests.integration import pg_sms_seed
from tests.integration.pg_sms_seed import (
    insert, kyiv_today, needs_postgres, order_row, pg_conn,
)

pytestmark = needs_postgres

KYIV = ZoneInfo("Europe/Kyiv")
ANUA, COSRX = 101, 102
LAST_7_DAYS = SmsExclusionRule(kind="bought", period_days=7)

# The source each sales type is sold on here: the exhibition is source 5 and
# the offline store 7, both of which count as revenue.
_SOURCES = {"retail": (4, "Shopify"), "b2b": (1, "Instagram"),
            "internal": (1, "Instagram"), "exhibition": (5, "Виставка"),
            "offline": (7, "Офлайн")}


@pytest_asyncio.fixture
async def store(tmp_path, monkeypatch):
    async with pg_sms_seed.on_postgres(monkeypatch):
        async with pg_conn() as conn:
            await _catalogue(conn)
        yield pg_sms_seed.store(tmp_path, "exclusions.duckdb")


def _phone(buyer_id: int) -> str:
    return f"38050{buyer_id:07d}"


async def _catalogue(conn) -> None:
    """Anua is a mask (category 11, under Face care 10); Cosrx is Hair (20)."""
    await insert(conn, "bronze.categories", [
        dict(id=10, name="Face care", parent_id=None),
        dict(id=11, name="Masks", parent_id=10),
        dict(id=20, name="Hair", parent_id=None)])
    await insert(conn, "bronze.products", [
        dict(id=ANUA, name="Anua toner", brand="Anua", sku="SKU-ANUA", category_id=11),
        dict(id=COSRX, name="Cosrx gel", brand="Cosrx", sku="SKU-COSRX", category_id=20)])


async def _buyer(conn, buyer_id: int, phone=None) -> None:
    await insert(conn, "bronze.buyers", [dict(
        id=buyer_id, full_name=f"Buyer {buyer_id}", city="Kyiv",
        phone=_phone(buyer_id) if phone is None else phone)])


async def _order(conn, oid: int, buyer_id: int, days_ago: int, *, total: str = "1000.00",
                 sales_type: str = "retail", is_return: bool = False,
                 retired_source: bool = False, product: int = COSRX,
                 promocode=None, line: bool = True) -> None:
    """One order, dated `days_ago` Kyiv days back, with one line unless not."""
    day = kyiv_today() - timedelta(days=days_ago)
    source_id, source_name = (3, "Opencart") if retired_source else _SOURCES[sales_type]
    await insert(conn, "silver.orders", [order_row(
        oid=oid, buyer_id=buyer_id, day=day, total=total, sales_type=sales_type,
        is_return=is_return, is_active_source=not retired_source,
        source_id=source_id, source_name=source_name, promocode=promocode,
        ordered_at=datetime.combine(day, time(12, 0), tzinfo=KYIV))])
    if line:
        await insert(conn, "bronze.order_products", [dict(
            id=oid, order_id=oid, product_id=product, name=f"Product {product}",
            quantity=1, price_sold=total)])


async def _campaign(conn, name: str, sent_at, members) -> None:
    """A campaign as the freeze and the send leave it: `members` are
    `(buyer, phone, assignment, message_id, delivery_status)`."""
    await insert(conn, "app.sms_campaigns", [dict(
        campaign=name, ltv_basis="margin", sales_type="retail", holdout_pct=10,
        criteria="{}", sent_at=sent_at)])
    await insert(conn, "app.sms_campaign_members", [dict(
        campaign=name, buyer_id=buyer, phone=phone, tier="ALL", assignment=arm,
        orders_at_export=1, message_id=message_id, delivery_status=status)
        for buyer, phone, arm, message_id, status in members])


async def _audience(store, exclusions=None, **kwargs):
    args = dict(grouping="single", holdout_pct=0, campaign="exclusions",
                include_customers=True)
    args.update(kwargs)
    if exclusions is not None:
        args["exclusions"] = exclusions
    return await store.get_sms_segments(**args)


def _ids(result) -> set:
    return {c["buyerId"] for c in result["customers"]}


def _arms(result) -> dict:
    return {c["buyerId"]: c["assignment"] for c in result["customers"]}


def _funnel(result) -> dict:
    return {s["stage"]: s["remaining"] for s in result["funnel"]}


def _splitting(a: int, b: int, pct: int = 50) -> str:
    """A campaign name under which buyers `a` and `b` fall in different arms."""
    for i in range(1000):
        name = f"arms-{i}"
        if assign_arm(a, name, pct) != assign_arm(b, name, pct):
            return name
    raise AssertionError("no campaign name splits the two")


# ─── A number leaves whole ───────────────────────────────────────────────────

SHARED = "380500000034"


async def _a_shared_number(conn, *, bought: int) -> None:
    """Buyers 3 and 4 share a number, written two ways. 3 is worth more, so it
    wins the number; `bought` is the one with a purchase two days ago — not
    retail, so it moves neither's value or recency in a retail audience.
    20 others, untouched, so the arms compared are a real split."""
    await _buyer(conn, 3, SHARED)
    await _buyer(conn, 4, "+38 (050) 000-00-34")
    await _order(conn, 301, 3, 60, total="5000.00")
    await _order(conn, 401, 4, 200, total="500.00")
    await _order(conn, 999, bought, 2, total="300.00", sales_type="b2b")
    # Their numbers are 380500000100.., none of them the shared one.
    for b in range(100, 120):
        await _buyer(conn, b)
        await _order(conn, b * 10, b, 50)


class TestTheNumberLeavesWhole:

    @pytest.mark.asyncio
    async def test_its_losing_record_bought_and_the_number_goes(self, store):
        async with pg_conn() as conn:
            await _a_shared_number(conn, bought=4)
        campaign = _splitting(3, 4)

        before = await _audience(store, campaign=campaign, holdout_pct=50)
        after = await _audience(store, [LAST_7_DAYS], campaign=campaign, holdout_pct=50)

        assert 3 in _ids(before) and 4 not in _ids(before), "3 wins the number"
        assert SHARED not in {c["phone"] for c in after["customers"]}
        assert {3, 4}.isdisjoint(_ids(after))
        kept = {b: arm for b, arm in _arms(before).items() if b != 3}
        assert _arms(after) == kept
        assert set(kept.values()) == {"target", "holdout"}, "a real split"
        assert after["exclusions"][0]["removed"] == 1

    @pytest.mark.asyncio
    async def test_its_winning_record_bought_and_the_other_does_not_take_it(self, store):
        """A flag per buyer before the dedupe would drop 3 and let 4 win the
        number — in the other arm."""
        async with pg_conn() as conn:
            await _a_shared_number(conn, bought=3)
        campaign = _splitting(3, 4)
        assert assign_arm(3, campaign, 50) != assign_arm(4, campaign, 50)

        before = await _audience(store, campaign=campaign, holdout_pct=50)
        after = await _audience(store, [LAST_7_DAYS], campaign=campaign, holdout_pct=50)

        assert SHARED not in {c["phone"] for c in after["customers"]}
        assert {3, 4}.isdisjoint(_ids(after))
        assert _arms(after) == {b: arm for b, arm in _arms(before).items() if b != 3}
        assert _funnel(after)["notExcluded"] == _funnel(before)["uniquePhone"] - 1

    @pytest.mark.asyncio
    async def test_the_last_nine_digits_name_the_number(self, store):
        """15 has no usable phone of its own — ten digits, no 380 — and so is
        in no audience, but it names 5's number. 16's four digits name none."""
        async with pg_conn() as conn:
            await _buyer(conn, 5)
            await _order(conn, 501, 5, 30)
            await _buyer(conn, 15, "050 000 00 05")
            await _order(conn, 1501, 15, 1, sales_type="offline")
            await _buyer(conn, 16, "0005")
            await _order(conn, 1601, 16, 1)
            await _buyer(conn, 6)
            await _order(conn, 601, 6, 30)

        result = await _audience(store, [LAST_7_DAYS])

        assert _ids(result) == {6}
        assert result["exclusions"] == [
            {"rule": 1, "matched": 1, "removed": 1, "removedTarget": 1, "onlyHere": 1}]


# ─── What counts as a purchase ───────────────────────────────────────────────

class TestWhatCountsAsAPurchase:

    @pytest.mark.asyncio
    async def test_every_sales_type_on_an_active_source_never_a_return(self, store):
        """Each buyer is in the retail audience by an order 100 days ago and
        has one more, two days ago, of the kind its comment names."""
        async with pg_conn() as conn:
            for b, extra in (
                (1, None),                                           # nothing since
                (2, dict(sales_type="retail")),                      # out
                (4, dict(sales_type="b2b")),                         # out
                (6, dict(sales_type="offline")),                     # out
                (7, dict(sales_type="internal", total="0.00")),      # out: no money, still an order
                (10, dict(sales_type="exhibition")),                 # out
                (8, dict(sales_type="retail", is_return=True)),      # a return: stays
                (9, dict(sales_type="retail", retired_source=True)),  # Opencart: stays
                (11, dict(sales_type="retail", line=False)),         # no line item: stays
            ):
                await _buyer(conn, b)
                await _order(conn, b * 10, b, 100)
                if extra is not None:
                    await _order(conn, b * 10 + 1, b, 2, **extra)

        before = await _audience(store)
        result = await _audience(store, [LAST_7_DAYS])

        assert _ids(before) == {1, 2, 4, 6, 7, 8, 9, 10, 11}
        assert _ids(result) == {1, 8, 9, 11}
        assert result["exclusions"][0]["removed"] == 5
        assert result["exclusions"][0]["matched"] == 5


# ─── The periods ─────────────────────────────────────────────────────────────

# One buyer per day back, each with one order on that day: buyer 1000 + k
# bought k Kyiv days ago.
_DAYS_BACK = (0, 4, 5, 7, 8, 10, 11, 100, 101)


class TestThePeriod:

    @staticmethod
    async def _seed():
        async with pg_conn() as conn:
            for k in _DAYS_BACK:
                await _buyer(conn, 1000 + k)
                await _order(conn, 10_000 + k, 1000 + k, k)

    @staticmethod
    def _back(k: int) -> str:
        return (kyiv_today() - timedelta(days=k)).isoformat()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fields,removed_days", [
        # The last 7 days are eight calendar days: today and the seven before.
        (lambda back: dict(period_days=7), {0, 4, 5, 7}),
        (lambda back: dict(period_days=0), {0}),
        (lambda back: dict(period_from=back(10), period_to=back(5)), {5, 7, 8, 10}),
        (lambda back: dict(period_from=back(5)), {0, 4, 5}),
        (lambda back: dict(period_to=back(100)), {100, 101}),
        (lambda back: dict(), set(_DAYS_BACK)),
    ], ids=["last 7 days", "today", "from and to, inclusive", "since a date",
            "up to a date", "all time"])
    async def test_the_period_selects_its_days(self, store, fields, removed_days):
        await self._seed()
        wire = dict(kind="bought", **fields(self._back))
        (rule,) = _rules([wire])

        result = await _audience(store, [rule])

        assert _ids(result) == {1000 + k for k in _DAYS_BACK} - {1000 + k for k in removed_days}
        assert result["exclusions"][0]["removed"] == len(removed_days)

    @pytest.mark.asyncio
    async def test_the_last_n_days_resolve_to_n_plus_one_calendar_days(self, store):
        await self._seed()
        result = await _audience(store, [LAST_7_DAYS])

        (echo,) = result["criteria"]["exclude"]
        assert echo == {"kind": "bought", "period_days": 7,
                        "resolved": {"from": self._back(7), "to": self._back(0)}}
        assert 1007 not in _ids(result) and 1008 in _ids(result)

    @pytest.mark.asyncio
    async def test_open_ends_resolve_to_null(self, store):
        await self._seed()
        since = SmsExclusionRule(kind="bought", period_from=kyiv_today() - timedelta(days=5))
        ever = SmsExclusionRule(kind="bought", brands=("Cosrx",))

        result = await _audience(store, [since, ever])

        assert [e["resolved"] for e in result["criteria"]["exclude"]] == [
            {"from": self._back(5), "to": None}, {"from": None, "to": None}]


def _rules(wire: list) -> list:
    """The rules as the route parses them, so a case reads as the page sends it."""
    from web.routes.api import customers as api

    return api._exclusion_rules(json.dumps(wire))


# ─── What was bought is one line ─────────────────────────────────────────────

class TestOneOrderLine:
    """The period and what was bought are asked of the same order line, as a
    group's content filter asks them."""

    @staticmethod
    async def _seed():
        async with pg_conn() as conn:
            for b in (30, 31, 32, 33, 35, 36):
                await _buyer(conn, b)
            await _order(conn, 301, 30, 200, product=ANUA)    # Anua, long ago
            await _order(conn, 302, 30, 2, product=COSRX)     # and Cosrx, lately
            await _order(conn, 311, 31, 3, product=ANUA)
            await _order(conn, 321, 32, 3, product=COSRX)
            await _order(conn, 331, 33, 1, product=COSRX, promocode="BF2026")
            await _order(conn, 350, 35, 60, product=COSRX)   # in the retail audience
            await _order(conn, 351, 35, 2, product=COSRX, sales_type="offline")
            await _order(conn, 361, 36, 60, product=COSRX)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("wire,removed", [
        # 30 bought Anua, and bought lately, but not Anua lately.
        (dict(brands=["Anua"], period_days=7), {31}),
        (dict(brands=["Anua"]), {30, 31}),
        # The parent category means its branch: Anua hangs off Masks.
        (dict(category_ids=[10], period_days=7), {31}),
        (dict(category_ids=[20], period_days=7), {30, 32, 33, 35}),
        (dict(promocode="bf2026", period_days=7), {33}),
        (dict(promocode="bf2026"), {33}),
        (dict(source_ids=[7], period_days=7), {35}),
        (dict(brands=["Cosrx"], source_ids=[4], period_days=7), {30, 32, 33}),
    ], ids=["a brand lately", "a brand ever", "a parent category lately",
            "a category lately", "a promocode lately", "a promocode ever",
            "the offline store lately", "a brand on a source lately"])
    async def test_one_line(self, store, wire, removed):
        await self._seed()
        result = await _audience(store, _rules([dict(kind="bought", **wire)]))

        assert _ids(result) == {30, 31, 32, 33, 35, 36} - removed


# ─── What counts as a message ────────────────────────────────────────────────

class TestTheSmsRule:

    @staticmethod
    async def _seed():
        today = kyiv_today()
        two_days_ago = datetime.now(timezone.utc) - timedelta(days=2)
        # 00:30 in Kyiv three days back is the evening before in UTC: by the
        # Kyiv date it is inside "the last 3 days", by the UTC date it is not.
        kyiv_midnight = datetime.combine(today - timedelta(days=3), time(0, 30), tzinfo=KYIV)
        assert kyiv_midnight.astimezone(timezone.utc).date() == today - timedelta(days=4)
        async with pg_conn() as conn:
            for b in range(40, 48):
                await _buyer(conn, b)
                await _order(conn, b * 10, b, 50)
            await _campaign(conn, "sent-2d", two_days_ago, [
                (40, _phone(40), "target", "m40", "Delivered"),
                # A repair recorded it accepted without an id: the gateway
                # took it, as the follow-up and the results count it.
                (41, _phone(41), "target", None, "Accepted"),
                # The gateway refused it: never messaged.
                (42, _phone(42), "target", None, "Rejected"),
                # The control: never messaged.
                (43, _phone(43), "holdout", None, None),
                # A number no buyer carries any more.
                (900, "380509999999", "target", "m900", "Accepted"),
            ])
            await _campaign(conn, "kyiv-midnight", kyiv_midnight, [
                (44, _phone(44), "target", "m44", "Delivered")])
            # Not sent. An id and an accepted status it could not have, so
            # that only "not sent" keeps it out.
            await _campaign(conn, "unsent", None, [
                (45, _phone(45), "target", "m45", "Accepted")])
            await _campaign(conn, "sent-10d",
                            datetime.now(timezone.utc) - timedelta(days=10), [
                (46, _phone(46), "target", "m46", "Delivered")])

    @pytest.mark.asyncio
    async def test_the_last_n_days_by_the_kyiv_date_of_the_send(self, store):
        await self._seed()
        result = await _audience(store, [SmsExclusionRule(kind="sms", days=3)])

        assert _ids(result) == {42, 43, 45, 46, 47}
        assert result["exclusions"] == [
            {"rule": 1, "matched": 4, "removed": 3, "removedTarget": 3, "onlyHere": 3}]
        assert result["criteria"]["exclude"] == [{
            "kind": "sms", "days": 3,
            "resolved": {"since": (kyiv_today() - timedelta(days=3)).isoformat()}}]

    @pytest.mark.asyncio
    async def test_a_shorter_window_stops_at_its_first_day(self, store):
        await self._seed()
        result = await _audience(store, [SmsExclusionRule(kind="sms", days=2)])
        assert _ids(result) == {42, 43, 44, 45, 46, 47}

    @pytest.mark.asyncio
    async def test_one_campaign_by_name(self, store):
        await self._seed()
        result = await _audience(store, [SmsExclusionRule(kind="sms", campaign="sent-10d")])

        assert _ids(result) == {40, 41, 42, 43, 44, 45, 47}
        (echo,) = result["criteria"]["exclude"]
        assert echo["campaign"] == "sent-10d"
        sent = datetime.fromisoformat(echo["resolved"]["sentAt"])
        assert abs(sent - (datetime.now(timezone.utc) - timedelta(days=10))) \
            < timedelta(minutes=5)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("name", ["unsent", "never-frozen"])
    async def test_a_campaign_not_sent_is_refused_naming_the_rule(self, store, name):
        await self._seed()
        with pytest.raises(SmsExclusionRefused,
                           match=rf"exclude\[2\]: campaign '{name}' has not been sent"):
            await _audience(store, [LAST_7_DAYS, SmsExclusionRule(kind="sms", campaign=name)])


# ─── What the preview says ───────────────────────────────────────────────────

class TestTheCounts:

    @staticmethod
    async def _seed():
        async with pg_conn() as conn:
            for b, days in ((50, 2), (51, 100), (52, 1), (53, 100), (54, 1), (55, 3),
                            (58, 1)):
                await _buyer(conn, b)
                await _order(conn, b * 10, b, days)
            # Opted out: in no audience, and still a number that bought.
            await insert(conn, "app.marketing_optouts", [dict(
                buyer_id=58, channel="sms", phone=_phone(58))])
            # Bought wholesale only: in no retail audience.
            await _buyer(conn, 59)
            await _order(conn, 591, 59, 2, sales_type="b2b")
            await _campaign(conn, "sent-1d",
                            datetime.now(timezone.utc) - timedelta(days=1), [
                (51, _phone(51), "target", "m51", "Delivered"),
                (52, _phone(52), "target", "m52", "Delivered"),
                (900, "380509999999", "target", "m900", "Delivered")])

    RULES = [LAST_7_DAYS, SmsExclusionRule(kind="sms", days=3)]

    @pytest.mark.asyncio
    async def test_each_rule_says_what_it_names_and_what_it_removes(self, store):
        await self._seed()
        campaign = "counts"
        result = await _audience(store, self.RULES, campaign=campaign, holdout_pct=50)

        def targets(buyers):
            return sum(assign_arm(b, campaign, 50) == "target" for b in buyers)

        assert result["exclusions"] == [
            # 50, 52, 54, 55 and the two in no audience, 58 and 59.
            {"rule": 1, "matched": 6, "removed": 4,
             "removedTarget": targets({50, 52, 54, 55}), "onlyHere": 3},
            # 51, 52 and the number nobody carries.
            {"rule": 2, "matched": 3, "removed": 2,
             "removedTarget": targets({51, 52}), "onlyHere": 1},
        ]
        assert _ids(result) == {53}
        assert result["totals"]["customers"] == 1
        assert sum(s["total"] for s in result["segments"]) == 1

    @pytest.mark.asyncio
    async def test_the_funnel_gains_a_stage_after_unique_numbers(self, store):
        await self._seed()
        before = await _audience(store)
        result = await _audience(store, self.RULES)

        assert [s["stage"] for s in result["funnel"]] == \
            [s["stage"] for s in before["funnel"]] + ["notExcluded"]
        assert result["funnel"][:-1] == before["funnel"]
        assert _funnel(result)["uniquePhone"] == 6
        assert _funnel(result)["notExcluded"] == 1

    @pytest.mark.asyncio
    async def test_without_rules_nothing_of_them_is_said(self, store):
        await self._seed()
        result = await _audience(store)

        assert "exclusions" not in result
        assert "exclude" not in result["criteria"]
        assert "notExcluded" not in _funnel(result)
        assert result["totals"]["customers"] == 6

    @pytest.mark.asyncio
    async def test_a_groups_recipients_are_after_them_its_matched_is_not(self, store):
        await self._seed()
        groups = [SmsAudienceGroup(270, SmsAudienceFilters()),
                  SmsAudienceGroup(30, SmsAudienceFilters())]
        before = await _audience(store, groups=groups)
        result = await _audience(store, self.RULES, groups=groups)

        assert [g["matched"] for g in result["groups"]] == \
            [g["matched"] for g in before["groups"]] == [7, 5]
        assert [(g["recipients"], g["onlyHere"]) for g in before["groups"]] == \
            [(6, 2), (4, 0)]
        assert [(g["recipients"], g["onlyHere"]) for g in result["groups"]] == \
            [(1, 1), (0, 0)]

    @pytest.mark.asyncio
    async def test_rules_that_remove_everybody_leave_the_funnel_to_say_so(self, store):
        await self._seed()
        result = await _audience(store, [SmsExclusionRule(kind="bought")])

        assert result["customers"] == [] and result["totals"]["customers"] == 0
        assert _funnel(result)["notExcluded"] == 0
        assert result["exclusions"][0]["removed"] == 6


class TestALevelSubset:
    """The funnel has never applied the level subset (`tier`); `removed` is
    the campaign's, so the stage's drop is what the rules take from it."""

    @pytest.mark.asyncio
    async def test_only_the_levels_numbers_are_removed(self, store):
        async with pg_conn() as conn:
            for b in (60, 61, 62):
                await _buyer(conn, b)
            await _order(conn, 600, 60, 30, total="12000.00")   # VIP
            await _order(conn, 601, 60, 1, total="100.00")      # and bought lately
            await _order(conn, 610, 61, 1, total="100.00")      # one order: reactivation
            await _order(conn, 620, 62, 30, total="12000.00")   # VIP, nothing lately

        result = await _audience(store, [LAST_7_DAYS], grouping="rfm", tier=["VIP"])

        assert _ids(result) == {62}
        assert result["exclusions"][0]["removed"] == 1
        assert _funnel(result)["uniquePhone"] == 3
        assert _funnel(result)["notExcluded"] == 2


# ─── The freeze and the file ─────────────────────────────────────────────────

@pytest_asyncio.fixture
async def admin(monkeypatch):
    """A hardcoded admin; buyers 70..79 in the retail audience, of whom 71
    and 73 bought yesterday and 75 got an SMS yesterday."""
    async with pg_sms_seed.on_postgres(monkeypatch) as pool:
        async with pool.acquire() as conn:
            await _catalogue(conn)
            for b in range(70, 80):
                await _buyer(conn, b)
                await _order(conn, b * 10, b, 50)
            await _order(conn, 711, 71, 1)
            await _order(conn, 731, 73, 1, sales_type="offline")
            await _campaign(conn, "sent-1d", datetime.now(timezone.utc) - timedelta(days=1), [
                (75, _phone(75), "target", "m75", "Delivered")])
        async with signed_in("admin") as visitor:
            yield visitor


EXCLUDE = json.dumps([{"kind": "bought", "period_days": 7}, {"kind": "sms", "days": 3}])
EVERYBODY = set(range(70, 80))


class TestTheFreezeAndTheFile:

    @pytest.mark.asyncio
    async def test_preview_file_and_freeze_are_one_roster(self, admin):
        params = dict(grouping="single", holdout_pct=50, campaign="excl-camp",
                      exclude=EXCLUDE)

        preview = await admin.get(SEGMENTS, params=dict(params, include_customers="true"))
        export = await admin.get(EXPORT, params=dict(params, include_holdout="true"))
        frozen = await admin.post(CAMPAIGNS, params=params)

        assert preview.status_code == 200, preview.text
        assert export.status_code == 200, export.text
        assert frozen.status_code == 200, frozen.text
        shown = arms(preview)
        assert set(shown) == EVERYBODY - {71, 73, 75}
        rows = csv.DictReader(io.StringIO(export.content.decode("utf-8-sig")))
        assert {int(row["buyer_id"]): row["assignment"] for row in rows} == shown
        assert await frozen_members("excl-camp") == shown
        assert _funnel(frozen.json())["notExcluded"] == len(shown)

    @pytest.mark.asyncio
    async def test_the_frozen_criteria_state_the_rules_and_their_dates(self, admin):
        params = dict(grouping="single", campaign="excl-dates", exclude=EXCLUDE)

        preview = await admin.get(SEGMENTS, params=params)
        frozen = await admin.post(CAMPAIGNS, params=params)

        assert frozen.status_code == 200, frozen.text
        today = kyiv_today()
        expected = [
            {"kind": "bought", "period_days": 7,
             "resolved": {"from": (today - timedelta(days=7)).isoformat(),
                          "to": today.isoformat()}},
            {"kind": "sms", "days": 3,
             "resolved": {"since": (today - timedelta(days=3)).isoformat()}},
        ]
        stored = json.loads((await frozen_campaign("excl-dates"))["criteria"])
        assert stored["exclude"] == preview.json()["criteria"]["exclude"] == expected
        assert stored["groups"] == preview.json()["criteria"]["groups"]

    @pytest.mark.asyncio
    async def test_without_rules_nothing_of_them_is_frozen(self, admin):
        frozen = await admin.post(CAMPAIGNS, params=dict(grouping="single",
                                                         campaign="no-excl"))
        assert frozen.status_code == 200, frozen.text
        stored = json.loads((await frozen_campaign("no-excl"))["criteria"])
        assert "exclude" not in stored
        assert set(await frozen_members("no-excl")) == EVERYBODY

    @pytest.mark.asyncio
    async def test_the_file_alone_leaves_them_out(self, admin):
        export = await admin.get(EXPORT, params=dict(
            grouping="single", campaign="excl-file", holdout_pct=0, exclude=EXCLUDE))
        assert export.status_code == 200, export.text
        rows = list(csv.DictReader(io.StringIO(export.content.decode("utf-8-sig"))))
        assert {int(row["buyer_id"]) for row in rows} == EVERYBODY - {71, 73, 75}
        assert export.headers["X-Segment-Rows"] == str(len(rows))

    @pytest.mark.asyncio
    async def test_a_campaign_never_sent_is_a_400_naming_the_rule(self, admin):
        bad = json.dumps([{"kind": "sms", "days": 3}, {"kind": "sms", "campaign": "nope"}])
        r = await admin.get(SEGMENTS, params={"exclude": bad})
        assert r.status_code == 400, r.text
        assert r.json()["detail"] == "exclude[2]: campaign 'nope' has not been sent"
        frozen = await admin.post(CAMPAIGNS, params={"campaign": "nope-camp", "exclude": bad})
        assert frozen.status_code == 400
        assert await frozen_campaign("nope-camp") is None

    @pytest.mark.asyncio
    async def test_a_campaign_by_name_is_frozen_with_when_it_went_out(self, admin):
        params = dict(grouping="single", campaign="after-sent-1d",
                      exclude=json.dumps([{"kind": "sms", "campaign": "sent-1d"}]))
        frozen = await admin.post(CAMPAIGNS, params=params)

        assert frozen.status_code == 200, frozen.text
        assert set(await frozen_members("after-sent-1d")) == EVERYBODY - {75}
        stored = json.loads((await frozen_campaign("after-sent-1d"))["criteria"])
        (rule,) = stored["exclude"]
        assert rule["kind"] == "sms" and rule["campaign"] == "sent-1d"
        assert rule["resolved"]["sentAt"] is not None

    @pytest.mark.asyncio
    async def test_rules_that_empty_the_audience_freeze_nothing(self, admin):
        frozen = await admin.post(CAMPAIGNS, params=dict(
            grouping="single", campaign="excl-all",
            exclude=json.dumps([{"kind": "bought"}])))
        assert frozen.status_code == 400
        assert frozen.json()["reason"] == "audience_empty"
        assert await frozen_campaign("excl-all") is None

    @pytest.mark.asyncio
    async def test_the_preview_counts_them(self, admin):
        r = await admin.get(SEGMENTS, params=dict(grouping="single", exclude=EXCLUDE))
        assert r.status_code == 200, r.text
        body = r.json()
        assert [e["removed"] for e in body["exclusions"]] == [2, 1]
        assert [e["onlyHere"] for e in body["exclusions"]] == [2, 1]
        assert body["totals"]["customers"] == 7
        assert buyer_ids(r) == set() and body["customers"] == []
