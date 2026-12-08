"""A follow-up leaves out whoever has bought since the first message went out.

The owner's rule of 2026-11-29, for the Black Friday follow-up: a reminder
that the offer is ending is not for somebody who has already bought. "Bought"
is the rule the first campaign's results count a purchase with — the member's
own record and every record on the same last nine digits of the phone, a line
of an order that is not a return, on a source that counts as revenue, at or
after the send. `test_it_leaves_out_exactly_whom_the_results_count` holds the
two together, so neither can change its mind alone.

Also here: a member that a repair recorded as accepted without a message id
is in the follow-up, because the results count them as messaged. That is
black-friday-2026-11-26: 782 of its first batch of 5 000, whose ids could not
be matched back after the request timed out on our side.

Run against PostgreSQL, through the real `_sms_run`.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio

from tests.integration import pg_sms_seed
from tests.integration.pg_sms_seed import insert, needs_postgres, order_row, pg_conn

pytestmark = needs_postgres

KYIV = ZoneInfo("Europe/Kyiv")
PRODUCT = 101


@pytest_asyncio.fixture
async def store(tmp_path, monkeypatch):
    async with pg_sms_seed.on_postgres(monkeypatch):
        yield pg_sms_seed.store(tmp_path, "follow-up-buyers.duckdb")


def _phone(buyer_id: int) -> str:
    return f"38050{buyer_id:07d}"


def _member(buyer_id: int, assignment: str = "target") -> dict:
    return {
        "buyerId": buyer_id, "phone": _phone(buyer_id), "tier": "ALL",
        "assignment": assignment, "orders": 2, "revenueLtv": 1000.0,
        "marginLtv": 500.0, "recencyDays": 30,
    }


async def _root(store, members: list, *, refused: tuple = (),
                hours_ago: float = 3) -> datetime:
    """`root` frozen over `members` and sent `hours_ago` ago, the way the
    send route records it: claimed, then every target accepted but
    `refused`. Returns the send's instant."""
    await store.freeze_sms_campaign(
        campaign="root", customers=members, criteria={"grouping": "single"},
        ltv_basis="margin", sales_type="retail", holdout_pct=10,
    )
    targets = await store.get_sms_campaign_targets("root")
    sent_at = datetime.now(timezone.utc) - timedelta(hours=hours_ago)
    await store.record_sms_send(
        "root",
        {t["buyerId"]: f"m-{t['buyerId']}" for t in targets
         if t["buyerId"] not in refused},
        [], {b: "Rejected" for b in refused},
        sent_at=sent_at,
    )
    return sent_at


async def _order(conn, oid: int, buyer_id: int, at: datetime, *,
                 is_return: bool = False, is_active_source: bool = True) -> None:
    """One order with one line, ordered at `at`."""
    await insert(conn, "silver.orders", [order_row(
        oid=oid, buyer_id=buyer_id, day=at.astimezone(KYIV).date(),
        total="500.00", ordered_at=at, is_return=is_return,
        is_active_source=is_active_source,
        source_id=4 if is_active_source else 3,
        source_name="Shopify" if is_active_source else "Opencart")])
    await insert(conn, "bronze.order_products", [dict(
        id=oid, order_id=oid, product_id=PRODUCT, name="Product",
        quantity=1, price_sold="500.00")])


async def _catalogue(conn) -> None:
    await insert(conn, "bronze.products", [dict(
        id=PRODUCT, name="Product", sku="SKU-1", price=500)])


def _funnel(data: dict) -> list:
    return [(s["stage"], s["remaining"]) for s in data["funnel"]]


class TestWhoBoughtSinceTheSend:

    @pytest.mark.asyncio
    async def test_a_purchase_since_the_send_leaves_the_member_out(self, store):
        sent_at = await _root(store, [
            _member(1), _member(2), _member(3), _member(4), _member(5),
            _member(6, "holdout"),
        ])
        later = sent_at + timedelta(hours=1)
        async with pg_conn() as conn:
            await _catalogue(conn)
            await _order(conn, 20, 2, later)                          # out
            await _order(conn, 30, 3, sent_at - timedelta(hours=1))   # before
            await _order(conn, 40, 4, later, is_return=True)          # a return
            await _order(conn, 50, 5, later, is_active_source=False)  # Opencart
            await _order(conn, 60, 6, later)                          # the control

        data = await store.get_sms_follow_up_audience(
            "root", campaign="root-last-day", include_customers=True,
        )

        assert [c["buyerId"] for c in data["customers"]] == [1, 3, 4, 5]
        assert _funnel(data) == [
            ("rootTarget", 5), ("accepted", 5), ("subscribed", 5),
            ("reachable", 5), ("notBought", 4),
        ]
        assert data["totals"] == {"customers": 4, "target": 4, "holdout": 0}
        assert data["criteria"]["excludesBoughtSinceRoot"] is True

    @pytest.mark.asyncio
    async def test_the_frozen_follow_up_is_the_roster_without_them(self, store):
        sent_at = await _root(store, [_member(1), _member(2), _member(3)])
        async with pg_conn() as conn:
            await _catalogue(conn)
            await _order(conn, 20, 2, sent_at + timedelta(minutes=10))

        audience = await store.get_sms_follow_up_audience(
            "root", campaign="root-last-day", include_customers=True,
        )
        await store.freeze_sms_campaign(
            campaign="root-last-day", customers=audience["customers"],
            criteria=audience["criteria"], ltv_basis=audience["ltvBasis"],
            sales_type=audience["salesType"], holdout_pct=0,
        )
        targets = await store.get_sms_campaign_targets("root-last-day")

        assert sorted(t["buyerId"] for t in targets) == [1, 3]

    @pytest.mark.asyncio
    async def test_a_purchase_under_another_record_on_the_same_phone_counts(
        self, store,
    ):
        """Responding is itself a way to get a second customer record: the
        storefront makes one when the name is spelled differently."""
        sent_at = await _root(store, [_member(1), _member(2)])
        async with pg_conn() as conn:
            await _catalogue(conn)
            await insert(conn, "bronze.buyers", [dict(
                id=202, full_name="Другий Запис", phone="+38 (050) 000-00-02",
                city="Kyiv")])
            await _order(conn, 70, 202, sent_at + timedelta(minutes=30))

        data = await store.get_sms_follow_up_audience("root", include_customers=True)

        assert [c["buyerId"] for c in data["customers"]] == [1]

    @pytest.mark.asyncio
    async def test_it_leaves_out_exactly_whom_the_results_count(self, store):
        """The follow-up's "bought" and the results' "converted" are one rule:
        the people one leaves out are the people the other counts."""
        sent_at = await _root(
            store, [_member(b) for b in range(1, 9)] + [_member(9, "holdout")],
        )
        later = sent_at + timedelta(hours=1)
        async with pg_conn() as conn:
            await _catalogue(conn)
            await insert(conn, "bronze.buyers", [dict(
                id=303, full_name="Other Record", phone="0500000003", city="Kyiv")])
            await _order(conn, 81, 1, later)
            await _order(conn, 82, 303, later)                        # member 3
            await _order(conn, 83, 4, sent_at - timedelta(hours=2))   # before
            await _order(conn, 84, 5, later, is_return=True)
            await _order(conn, 85, 6, later, is_active_source=False)
            await _order(conn, 86, 7, later)
            await _order(conn, 87, 7, later + timedelta(hours=1))     # one person
            await _order(conn, 89, 9, later)                          # the control

        results = await store.get_sms_campaign_results("root")
        data = await store.get_sms_follow_up_audience("root", include_customers=True)
        stages = dict(_funnel(data))

        converted = results["overall"]["target"]["converted"]
        assert converted == 3
        assert stages["reachable"] - stages["notBought"] == converted
        assert [c["buyerId"] for c in data["customers"]] == [2, 4, 5, 6, 8]


class TestAcceptedWithoutAMessageId:

    @pytest.mark.asyncio
    async def test_a_member_recorded_accepted_without_an_id_is_in_it(self, store):
        await _root(store, [_member(1), _member(2), _member(3)], refused=(3,))
        async with pg_conn() as conn:
            # What the 2026-11-26 repair left behind: accepted, its id never
            # matched back.
            await conn.execute(
                "UPDATE app.sms_campaign_members SET message_id = NULL"
                " WHERE campaign = 'root' AND buyer_id = 2")
            statuses = dict(await conn.fetch(
                "SELECT buyer_id, delivery_status FROM app.sms_campaign_members"
                " WHERE campaign = 'root'"))
        assert statuses == {1: "Accepted", 2: "Accepted", 3: "Rejected"}

        data = await store.get_sms_follow_up_audience("root", include_customers=True)

        assert [c["buyerId"] for c in data["customers"]] == [1, 2]
        assert dict(_funnel(data))["accepted"] == 2
