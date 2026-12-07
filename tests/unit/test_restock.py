"""`core.restock`: the pace over days in stock, the status, the order and the
money, on invented rows (the repository is public: no production figures).

Every row is what `RESTOCK_SQL` returns for one product; `_row` fills the
columns a case does not care about with a plain, well-stocked product.
"""
from __future__ import annotations

from datetime import date, timedelta

import pytest

from core import restock as R

TODAY = date(2031, 3, 10)


def _ago(days: int) -> str:
    return (TODAY - timedelta(days=days)).isoformat()


def _row(**over):
    row = {
        "product_id": 7, "name": "Calm Water Cream 50 ml", "brand": "Brandless",
        "price": 400, "cost": 100, "available": 300,
        "days90": 90, "out90": 0, "days180": 180, "out180": 0, "min_avail": 0,
        "u90_all": 90, "u180_all": 180, "u90": 90, "rev90": 36000, "gp90": 27000, "bu90": 0,
        "u180": 180, "rev180": 72000, "gp180": 54000,
        "gp12m": 108000, "rev12m": 144000, "u12m": 360, "months12": 12,
        "first_paid": _ago(400), "last_paid": _ago(1), "last_in": _ago(20), "today": TODAY.isoformat(),
    }
    row.update(over)
    return row


def _assess(lead=14, **over):
    return R.assess(_row(**over), TODAY, lead)


class TestThePace:
    def test_a_product_always_on_the_shelf_is_paced_over_the_whole_window(self):
        p = R.pace(_row())
        assert (p.window, p.in_stock_days, p.out_days_90) == (90, 90, 0)
        assert p.rate_all == pytest.approx(1.0)

    def test_days_with_nothing_to_sell_are_not_counted(self):
        # Out for 40 days in the middle of the window, restocked since: the
        # 90 units sold in 50 days, not in 90.
        p = R.pace(_row(out90=40))
        assert p.in_stock_days == 50
        assert p.rate_all == pytest.approx(90 / 50)
        assert p.rate_paid == pytest.approx(90 / 50)

    def test_a_short_stretch_on_the_shelf_is_read_over_half_a_year(self):
        # Ten days of 90 on the shelf: the pace comes from the 180 days,
        # where it had 70 days, not from the floor over the ten.
        p = R.pace(_row(out90=80, u90_all=40, u90=40, out180=110, u180_all=210, u180=200,
                        rev180=80000, gp180=60000))
        assert p.window == 180
        assert p.in_stock_days == 70
        assert p.rate_all == pytest.approx(210 / 70)
        assert p.rate_paid == pytest.approx(200 / 70)
        assert (p.gp, p.rev) == (60000, 80000)

    def test_never_fewer_than_thirty_days_in_the_denominator(self):
        p = R.pace(_row(out90=85, out180=170, u180_all=12, u180=12))
        assert p.window == 180
        assert p.in_stock_days == 10
        assert p.rate_all == pytest.approx(12 / 30)

    def test_sunscreen_keeps_the_ninety_days(self):
        p = R.pace(_row(name="Sun Cream SPF50+", out90=80, u90_all=20, u90=20, u180_all=400))
        assert p.window == 90
        assert p.rate_all == pytest.approx(20 / 30)

    def test_promotion_days_shorten_the_window(self):
        # The query left five promotion days out of the days and the units.
        p = R.pace(_row(days90=85, u90_all=85))
        assert p.in_stock_days == 85
        assert p.rate_all == pytest.approx(1.0)

    def test_a_history_that_does_not_add_up_is_read_by_the_calendar(self):
        p = R.pace(_row(min_avail=-3, out90=60))
        assert p.out_days_90 is None
        assert p.in_stock_days == 90
        assert p.rate_all == pytest.approx(1.0)


class TestTheStatus:
    def test_plenty_is_ok(self):
        assert _assess()["status"] == R.OK

    def test_runs_out_before_the_batch_is_urgent(self):
        # 10 units at 1 a day: gone before a 14-day batch arrives.
        item = _assess(available=10)
        assert item["status"] == R.URGENT
        assert item["coverDays"] == pytest.approx(10)
        assert item["orderQty"] == 14 + 30 - 10

    def test_runs_out_within_the_safety_and_the_review_is_soon(self):
        assert _assess(available=20)["status"] == R.SOON
        assert _assess(available=28)["status"] == R.OK

    def test_the_lead_time_moves_the_line(self):
        assert _assess(lead=30, available=20)["status"] == R.URGENT

    def test_nothing_available_and_a_recent_sale_is_out(self):
        item = _assess(available=0, last_paid=_ago(10))
        assert item["status"] == R.OUT
        assert item["coverDays"] == 0
        assert item["orderQty"] == 44

    def test_nobody_paying_is_not_an_alert(self):
        # Gifts and shipments emptied the shelf: a marketing decision.
        item = _assess(available=5, u90=0, rev90=0, gp90=0)
        assert item["status"] == R.OK
        assert item["orderQty"] is None

    def test_in_stock_with_no_movement_is_ok_with_no_cover(self):
        item = _assess(u90_all=0, u90=0, rev90=0, gp90=0)
        assert item["status"] == R.OK
        assert item["coverDays"] is None


class TestLongGone:
    def test_no_sale_for_sixty_days_is_long_gone_and_judged_by_its_months(self):
        item = _assess(available=0, last_paid=_ago(75), u90_all=0, u90=0, rev90=0, gp90=0,
                       gp12m=60000, rev12m=90000, u12m=120, months12=6)
        assert item["status"] == R.LONG_OUT
        assert item["gpMonth"] == pytest.approx(10000)
        assert item["revMonth"] == pytest.approx(15000)
        assert item["unitsMonth"] == pytest.approx(20)
        assert item["orderQty"] == 30  # 20 a month over 14 + 30 days
        assert item["longOutShown"] is True

    @pytest.mark.parametrize("over", [
        {"months12": 2, "gp12m": 20000},           # sold in too few months
        {"gp12m": 6000, "months12": 6},           # earned too little
        {"name": "Glow Gift Set 3 items"},        # a set comes and goes
    ])
    def test_only_a_steady_earner_is_shown_among_all_goods(self, over):
        base = dict(available=0, last_paid=_ago(75), u90_all=0, u90=0, rev90=0, gp90=0,
                    gp12m=60000, rev12m=90000, u12m=120, months12=6)
        base.update(over)
        assert _assess(**base)["longOutShown"] is False

    def test_no_stock_and_no_sale_for_a_year_is_not_listed(self):
        assert _assess(available=0, last_paid=_ago(400)) is None
        assert _assess(available=0, last_paid=None) is None


class TestTheMoney:
    def test_profit_and_revenue_a_month_follow_the_paid_pace(self):
        item = _assess(out90=30)
        # 90 paid units in 60 days: 1.5 a day, ₴300 profit and ₴400 a unit.
        assert item["gpMonth"] == pytest.approx(300 * 1.5 * 30)
        assert item["revMonth"] == pytest.approx(400 * 1.5 * 30)

    def test_no_purchase_price_is_no_profit(self):
        item = _assess(cost=None)
        assert item["gpMonth"] is None
        assert item["noCost"] is True
        assert item["revMonth"] is not None

    def test_the_wholesale_share(self):
        assert _assess(bu90=45)["wholesaleShare"] == pytest.approx(0.5)


class TestWhatIsListed:
    @pytest.mark.parametrize("name, price", [
        ("Подарунковий сертифікат 1000", 1000),
        ("Tester Calm Cream", 400),
        ("Sample pouch", 1),
    ])
    def test_not_goods(self, name, price):
        assert _assess(name=name, price=price) is None

    def test_seasonal_is_said(self):
        assert _assess(name="Mild Sunscreen 50 ml")["seasonal"] is True
        assert _assess(name="Sungboon Editor Cream")["seasonal"] is False


class TestTheAnswer:
    ROWS = [
        _row(product_id=1, gp90=9000, rev90=36000),
        _row(product_id=2, gp90=27000, rev90=30000),
        _row(product_id=3, cost=None),
        _row(product_id=4, name="Tester Calm Cream"),
    ]

    def test_an_admin_gets_the_profit_in_profit_order(self):
        answer = R.restock(self.ROWS, TODAY, lead_time=14, shows_profit=True)
        assert [i["id"] for i in answer["items"]] == [2, 1, 3]
        assert answer["items"][0]["gpMonth"] is not None
        assert answer["showsProfit"] is True
        assert answer["asOf"] == TODAY.isoformat()
        assert answer["leadTime"] == 14

    def test_anyone_else_gets_no_profit_and_the_revenue_order(self):
        answer = R.restock(self.ROWS, TODAY, lead_time=14, shows_profit=False)
        assert all(i["gpMonth"] is None and i["noCost"] is None for i in answer["items"])
        assert [i["id"] for i in answer["items"]] == [1, 3, 2]
        assert answer["showsProfit"] is False

    def test_without_marks_every_product_is_purchased(self):
        items = R.restock(self.ROWS, TODAY, lead_time=14, shows_profit=True)["items"]
        assert [i["stop"] for i in items] == [None, None, None]

    def test_the_rules_are_the_module_s(self):
        rules = R.restock([], TODAY, shows_profit=True)["rules"]
        assert rules["window"] == R.RATE_WINDOW_DAYS
        assert rules["targetCoverDays"] == R.TARGET_COVER_DAYS


class TestNoLongerPurchased:
    """A product marked «больше не закупаем», alone or by its whole brand,
    keeps its status — a fact of the shelf — and has nothing to order."""

    ROWS = [
        _row(product_id=1, available=10),
        _row(product_id=2, brand="Brand Gone", available=10),
        _row(product_id=3, available=10),
    ]

    @staticmethod
    def _stop_of(product_id, brand):
        if product_id == 1:
            return {"id": 5, "brand": None, "since": "2031-03-02"}
        if brand == "Brand Gone":
            return {"id": 6, "brand": "Brand Gone", "since": "2031-03-08"}
        return None

    def _items(self):
        answer = R.restock(self.ROWS, TODAY, lead_time=14, shows_profit=True, stop_of=self._stop_of)
        return {i["id"]: i for i in answer["items"]}

    def test_the_mark_is_named_and_nothing_is_ordered(self):
        items = self._items()
        assert items[1]["stop"] == {"id": 5, "brand": None, "since": "2031-03-02"}
        assert items[1]["orderQty"] is None
        assert items[2]["stop"] == {"id": 6, "brand": "Brand Gone", "since": "2031-03-08"}
        assert items[2]["orderQty"] is None

    def test_the_status_stays_the_shelf_s(self):
        items = self._items()
        # Ten days of stock at a unit a day: gone before a 14-day batch.
        assert items[1]["status"] == items[3]["status"] == R.URGENT

    def test_a_product_no_mark_covers_is_ordered_as_before(self):
        items = self._items()
        assert items[3]["stop"] is None
        assert items[3]["orderQty"] == R.order_qty(1.0, 10, 14)


class TestTheMarksAsThePageReadsThem:
    """`stop_reader` over `core.purchase_stops`' standing marks: a product's
    own mark before its brand's, the brand matched as the marks match it, and
    the day the mark was made in Kyiv."""

    def _stops(self):
        from datetime import datetime, timezone

        from core.purchase_stops import Stop, Stops

        return Stops((
            # 22:30 UTC on the 7th is half past midnight on the 8th in Kyiv.
            Stop(id=6, product_id=None, brand="Brand Gone", note=None, stopped_by=None,
                 stopped_at=datetime(2031, 3, 7, 22, 30, tzinfo=timezone.utc)),
            Stop(id=5, product_id=1, brand=None, note=None, stopped_by=1,
                 stopped_at=datetime(2031, 3, 2, 9, 0, tzinfo=timezone.utc)),
        ))

    def test_a_product_s_own_mark_comes_first(self):
        of = R.stop_reader(self._stops())
        assert of(1, "Brand Gone") == {"id": 5, "brand": None, "since": "2031-03-02"}

    def test_a_brand_s_mark_covers_the_brand_however_it_is_written(self):
        of = R.stop_reader(self._stops())
        assert of(2, " brand gone ") == {"id": 6, "brand": "Brand Gone", "since": "2031-03-08"}

    def test_no_mark_is_none(self):
        assert R.stop_reader(self._stops())(3, "Other") is None
