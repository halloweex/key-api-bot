"""The rule behind `GET /api/assortment/matrix` (`core/assortment_matrix.py`).

Which products are in the profit core and which in the traffic matrix, on
invented products and customers — the repository is public, so no figure here
is production's. The two queries that make the rows are held on a live
Postgres in `tests/integration/test_assortment_matrix_read.py`; this file
holds everything above them, and the route: the `inventory` tab opens it, the
profit is the admin role's alone, and a failed read is the 503 naming
`inventory`.
"""
from __future__ import annotations

import time
from datetime import date, datetime, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from core import assortment_matrix as am
from core import purchase_stops, read_fallback
from core.assortment_matrix import ProductFacts

TODAY = date(2026, 12, 7)
START, END = date(2026, 6, 1), date(2026, 12, 1)      # June to November 2026
MONTHS = tuple(date(2026, m, 1) for m in range(6, 12))


# ─── the window ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize("today,expected", [
    (TODAY, (START, END)),
    (date(2026, 12, 1), (START, END)),                      # December has begun, and is not over
    (date(2026, 3, 31), (date(2025, 9, 1), date(2026, 3, 1))),   # across a new year
    (date(2026, 7, 15), (date(2026, 1, 1), date(2026, 7, 1))),
])
def test_the_window_is_the_last_six_full_months(today, expected):
    assert am.window(today) == expected


def test_today_is_kyiv_s():
    # 22:30 UTC on 30 November is half past midnight on 1 December in Kyiv:
    # the window moves at Kyiv's midnight, not the process's.
    assert am.kyiv_today(datetime(2026, 11, 30, 22, 30, tzinfo=timezone.utc)) == date(2026, 12, 1)


@pytest.mark.parametrize("first_seen,months", [
    (None, 6),                     # never stamped: there all along
    (date(2024, 3, 9), 6),         # seen before the window
    (date(2026, 6, 30), 6),        # its first month counts whole
    (date(2026, 10, 3), 2),        # October and November
    (date(2026, 11, 30), 1),
    (date(2026, 12, 2), 0),        # after the window
])
def test_the_months_a_product_was_in_the_catalogue(first_seen, months):
    assert am.months_present(first_seen, END) == months


# ─── names, judged in Python ─────────────────────────────────────────────────

@pytest.mark.parametrize("name", [
    "Тестер крему для обличчя",          # a capital Cyrillic letter: Postgres in C would not fold it
    "TESTER Water Cream",
    "Подарунковий СЕРТИФІКАТ 1000",
    "Gift certificate",
    "Сироватка (не для продажу)",
    "Пробник есенції 5 мл",
])
def test_what_is_not_goods_counts_in_neither_matrix(name):
    assert am.name_counts(name) is False


@pytest.mark.parametrize("name", ["Крем для обличчя", "Water Cream"])
def test_goods_count(name):
    assert am.name_counts(name) is True


@pytest.mark.parametrize("name,expected", [
    ("Сонцезахисний крем SPF50+", True),
    ("СОНЦЕЗАХИСНИЙ стік", True),
    ("Sun Essence", True),
    ("Тональний крем spf 30", True),
    ("Крем для рук", False),
])
def test_sunscreen_by_name(name, expected):
    assert am.seasonal(name) is expected


@pytest.mark.parametrize("sql", [am.FACTS_SQL, am.FIRST_ORDERS_SQL], ids=["facts", "first orders"])
def test_no_name_is_matched_in_sql(sql):
    """The production database's ctype is C, where these leave Cyrillic as it
    is: a pattern for «сонцезах» there misses «Сонцезахисний»."""
    lowered = " ".join(sql.lower().split())
    for pattern in ("~", " ilike ", " like ", "lower(", "upper(", "similar to"):
        assert pattern not in lowered, pattern


# ─── the profit core ─────────────────────────────────────────────────────────

def product(pid, gp, *, name=None, price=500, first_seen=None, months=6) -> ProductFacts:
    return ProductFacts(
        product_id=pid, name=name or f"Product {pid}",
        price=None if price is None else Decimal(price),
        first_seen=first_seen, sale_months=months, retail_gp=Decimal(gp))


def core(*facts):
    return [f.product_id for f in am.profit_core(facts, END)]


def judged(candidate):
    """In or out by its own months, age and name: `candidate` brings exactly
    80% of the profit, and the filler below it the rest."""
    return core(candidate, product(999, 200)) == [candidate.product_id]


class TestTheProfitCore:
    def test_the_products_that_make_80_percent_from_the_top(self):
        # 50%, then exactly 80%: both in; the next would make 90%.
        assert core(product(1, 500), product(2, 300), product(3, 100), product(4, 100)) == [1, 2]

    def test_the_product_that_crosses_80_percent_is_out(self):
        # 79%, then 94%: the second is not among the ones that make 80%.
        assert core(product(1, 790), product(2, 60), product(3, 150)) == [1]

    def test_best_first_and_a_tie_goes_to_the_lower_id(self):
        assert core(product(9, 200), product(3, 600), product(7, 200)) == [3, 7]

    @pytest.mark.parametrize("first_seen,months,member", [
        (None, 6, True),
        (None, 4, True),                  # two empty months forgiven: usually our stockout
        (None, 3, False),
        (date(2026, 8, 20), 3, True),     # four months in the catalogue: three are enough
        (date(2026, 8, 20), 2, False),
        (date(2026, 9, 1), 3, True),      # three months: every one of them
        (date(2026, 9, 1), 2, False),
        (date(2026, 10, 5), 2, False),    # two months: too young, it has its own list
    ])
    def test_it_sold_in_every_month_it_was_there_but_two(self, first_seen, months, member):
        assert judged(product(1, 800, first_seen=first_seen, months=months)) is member

    def test_sunscreen_is_planned_apart(self):
        assert judged(product(1, 800, name="Сонцезахисний крем SPF50")) is False

    def test_a_product_left_out_still_earned_its_share(self):
        """Sunscreen and an irregular product are out of the core, and their
        profit is still the shop's: the share is of all it earned on goods."""
        assert core(product(1, 600, name="Sun Cream"), product(2, 250), product(3, 150)) == []
        assert core(product(1, 600, months=2), product(2, 250), product(3, 150)) == []

    @pytest.mark.parametrize("junk", [
        product(5, 10_000, name="Тестер Water Cream"),
        product(5, 10_000, name="Подарунковий сертифікат"),
        product(5, 10_000, name="Крем (не для продажу)"),
        product(5, 10_000, price=1),          # a ₴1 gift
        product(5, 10_000, price=None),       # no price in the catalogue
        product(5, -300),                     # sold at a loss
    ], ids=["tester", "certificate", "not for sale", "one hryvnia", "no price", "a loss"])
    def test_what_is_no_product_is_out_of_the_ranking_and_the_total(self, junk):
        assert core(junk, product(1, 800), product(2, 200)) == [1]

    def test_nothing_earned_nothing_in(self):
        assert core() == []
        assert core(product(1, 0), product(2, -50)) == []


# ─── the traffic matrix ──────────────────────────────────────────────────────

NAMES = {p: f"Product {p}" for p in range(1, 10)}


def month_of(buyer: int) -> date:
    """Each buyer's one first order, in June, July, … by turns."""
    return MONTHS[(buyer - 1) % len(MONTHS)]


def first_orders(held=None, *, free=()):
    """`FIRST_ORDERS_SQL`'s rows: every buyer `held` maps a product to bought
    it in their first order; a `free` buyer's first order had no paid line."""
    rows = [(b, p, month_of(b)) for p, buyers in (held or {}).items() for b in buyers]
    return rows + [(b, None, month_of(b)) for b in free]


def traffic(rows, names=NAMES):
    return am.traffic(rows, names)


class TestTheTrafficMatrix:
    def test_the_smallest_list_half_of_the_new_customers_came_with(self):
        # Twenty new customers. Ahead of 3 the list reached 9, under half:
        # 3 is in. Ahead of 4 it reached 13.
        new = traffic(first_orders(
            {1: range(1, 6), 2: range(6, 10), 3: range(10, 14), 4: range(14, 18)},
            free=(18, 19, 20)))
        assert new.total == 20
        assert new.members == (1, 2, 3)

    def test_a_product_of_one_month_is_no_traffic_but_what_it_brought_is_reached(self):
        # 1 brought four customers, all in June: a promotion, not traffic.
        # They are reached all the same, so 3 is past half of fourteen.
        new = traffic(first_orders(
            {1: (1, 7, 13, 19), 2: range(2, 6), 3: range(9, 13)}, free=(6, 8)))
        assert new.total == 14
        assert new.months_by_product[1] == 1
        assert new.members == (2,)

    def test_a_customer_with_two_products_is_reached_once(self):
        # 2 shares three customers with 1 and adds one, so ahead of 3 the
        # list reached five of twelve, not eight.
        new = traffic(first_orders(
            {1: (1, 2, 3, 4), 2: (1, 2, 3, 5), 3: (6, 7, 8, 9), 4: (10, 11, 12, 1)}))
        assert new.total == 12
        assert new.members == (1, 2, 3)

    def test_who_is_counted_and_what_is_ranked(self):
        names = {1: "Water Cream", 2: "Glow Serum", 5: "Тестер Water Cream"}
        rows = [
            (101, None, MONTHS[0]),       # a first order of a free item only: still a new customer
            (102, 999, MONTHS[1]),        # a product the catalogue does not know
            (103, 5, MONTHS[2]),          # a tester
            (104, 1, MONTHS[3]), (104, 2, MONTHS[3]),
            (105, 1, MONTHS[4]),
        ]
        new = traffic(rows, names)
        assert new.total == 5
        assert new.by_product == {1: 2, 2: 1}
        assert new.months_by_product == {1: 2, 2: 1}

    def test_no_new_customers(self):
        new = traffic([])
        assert (new.total, new.members, new.by_product) == (0, (), {})


# ─── the answer ──────────────────────────────────────────────────────────────

# FACTS_SQL's columns: product, name, price, first seen, months sold, retail gross profit, brand.
# 2 came in August: four months in the catalogue, sold in all four.
FACTS = [
    (1, "Water Cream", Decimal("500.00"), date(2025, 1, 10), 6, Decimal("6000.00"), "Brand A"),
    (2, "Glow Serum", Decimal("800.00"), date(2026, 8, 10), 4, Decimal("2000.00"), "Brand A"),
    (3, "Cleansing Foam", Decimal("300.00"), None, 4, Decimal("100.00"), "Brand B"),
    (4, "Toner", Decimal("200.00"), None, 6, Decimal("1900.00"), None),
]
# Ten new customers: four came with 1, four with 3, one with 2, one with a gift.
FIRST_ORDERS = first_orders({1: (1, 2, 3, 4), 3: (5, 6, 7, 8), 2: (9,)}, free=(10,))


def matrices():
    return am.build(TODAY, FACTS, FIRST_ORDERS)


class TestTheAnswer:
    def test_both_matrices_member_by_member(self):
        answer = matrices().as_json(include_profit=True)
        assert {k: answer[k] for k in ("asOf", "monthsOf", "window", "newCustomers", "sizes")} == {
            "asOf": "2026-12-07",
            "monthsOf": 6,
            "window": {"from": "2026-06-01", "to": "2026-11-30"},
            "newCustomers": 10,
            "sizes": {"profit_core": 2, "traffic": 2},
        }
        # Each member carries the figures its roles give, and null for the rest.
        assert answer["members"] == [
            {"productId": 1, "roles": ["profit_core", "traffic"],
             "retailGpMonth": 1000.0, "coreMonths": 6, "coreMonthsOf": 6,
             "newCustomers": 4, "newShare": 0.4, "newMonths": 4},
            {"productId": 2, "roles": ["profit_core"],
             "retailGpMonth": 333.33, "coreMonths": 4, "coreMonthsOf": 4,
             "newCustomers": None, "newShare": None, "newMonths": None},
            {"productId": 3, "roles": ["traffic"],
             "retailGpMonth": None, "coreMonths": None, "coreMonthsOf": None,
             "newCustomers": 4, "newShare": 0.4, "newMonths": 4},
        ]

    def test_the_profit_is_null_unless_asked_for(self):
        shown, hidden = (matrices().as_json(include_profit=flag) for flag in (True, False))
        assert all(m["retailGpMonth"] is None for m in hidden["members"])
        assert [{**m, "retailGpMonth": None} for m in shown["members"]] == hidden["members"]

    def test_no_new_customers_is_no_traffic(self):
        answer = am.build(TODAY, FACTS, []).as_json(include_profit=True)
        assert answer["newCustomers"] == 0
        assert answer["sizes"] == {"profit_core": 2, "traffic": 0}
        assert all((m["newCustomers"], m["newShare"], m["newMonths"]) == (None, None, None)
                   for m in answer["members"])

    def test_the_rows_as_the_driver_returns_them(self):
        """NULLs and floats from the driver, read the way the rule needs."""
        (facts,) = am.facts_from_rows([(7, None, 12.5, None, None, None, None)])
        assert facts == ProductFacts(product_id=7, name="", price=Decimal("12.5"),
                                     first_seen=None, sale_months=0, retail_gp=Decimal(0))
        (unpriced,) = am.facts_from_rows([(8, "Mask", None, None, 3, 10.1, "Brand")])
        assert unpriced.price is None and unpriced.retail_gp == Decimal("10.1")
        assert unpriced.brand == "Brand"


def stop_rows(*marks):
    """`purchase_stops.STANDING_SQL`'s rows: (product_id, brand) per mark."""
    at = datetime(2026, 12, 7, tzinfo=timezone.utc)
    return [(i, product, brand, None, None, at, None) for i, (product, brand) in enumerate(marks, 1)]


class TestGoodsNoLongerBought:
    def test_a_stopped_product_is_in_neither_and_out_of_the_total(self):
        """1 was in both. Without it 2 makes half of what is left and is in
        the core, where it was second; 3 is the only traffic; the customers
        who came with 1 are still new customers."""
        answer = am.build(TODAY, FACTS, FIRST_ORDERS, stop_rows((1, None))).as_json(
            include_profit=True)
        assert [(m["productId"], m["roles"]) for m in answer["members"]] == [
            (2, ["profit_core"]), (3, ["traffic"])]
        assert answer["newCustomers"] == 10

    def test_a_brand_mark_stops_every_product_of_the_brand_casefolded(self):
        answer = am.build(TODAY, FACTS, FIRST_ORDERS, stop_rows((None, "  brand a "))).as_json(
            include_profit=True)
        assert [m["productId"] for m in answer["members"]] == [3]

    def test_a_mark_for_another_good_changes_nothing(self):
        assert am.build(TODAY, FACTS, FIRST_ORDERS, stop_rows((99, None), (None, "Other"))) \
            == matrices()


class TestCompute:
    @pytest.mark.asyncio
    async def test_both_queries_read_the_window(self, monkeypatch):
        asked = []

        async def fetch_many(queries):
            asked.extend(queries)
            return [FACTS, FIRST_ORDERS, []]

        monkeypatch.setattr("core.pg_inventory_read.fetch_many", fetch_many)
        result = await am.compute(TODAY)
        assert asked == [(am.FACTS_SQL, (START, END)), (am.FIRST_ORDERS_SQL, (START, END)),
                         (purchase_stops.STANDING_SQL, ())]
        assert result == matrices()

    @pytest.mark.asyncio
    async def test_today_is_kyiv_s_unless_given(self, monkeypatch):
        asked = []

        async def fetch_many(queries):
            asked.extend(queries)
            return [[], [], []]

        monkeypatch.setattr("core.pg_inventory_read.fetch_many", fetch_many)
        monkeypatch.setattr(am, "kyiv_today", lambda: date(2026, 1, 15))
        result = await am.compute()
        assert result.as_of == date(2026, 1, 15)
        assert asked[0][1] == (date(2025, 7, 1), date(2026, 1, 1))

    @pytest.mark.asyncio
    async def test_a_failed_read_is_refused_naming_inventory(self, monkeypatch, fresh_read_fallback):
        async def fetch_many(queries):
            raise OSError("postgres down")

        monkeypatch.setattr("core.pg_inventory_read.fetch_many", fetch_many)
        with pytest.raises(read_fallback.ReadUnavailable) as refused:
            await am.compute(TODAY)
        assert refused.value.surface == "inventory"
        assert fresh_read_fallback.refusals()["inventory"]["count"] == 1


# ─── the route ───────────────────────────────────────────────────────────────

PATH = "/api/assortment/matrix"


class _Users:
    """The user list `_resolve_session` reads, as one approved account."""

    def __init__(self, role, allowed_features):
        self._row = {"status": "approved", "role": role, "allowed_features": allowed_features}

    async def get_user(self, uid):
        return self._row


@pytest.fixture
def route(monkeypatch):
    """A client, and the calls the route made of the rule — which answers
    with `matrices()` and reads no database."""
    from core.permissions import invalidate_permissions_cache
    from web.main import app
    from web.ratelimit import limiter

    calls = []

    async def compute(today=None):
        calls.append(today)
        return matrices()

    monkeypatch.setattr(am, "compute", compute)
    invalidate_permissions_cache()
    limiter.reset()
    yield TestClient(app), calls
    limiter.reset()
    invalidate_permissions_cache()


def _signed_in(monkeypatch, role, allowed_features=None, user_id=555_000_454) -> dict:
    from web.routes.auth import SESSION_COOKIE, create_session_data, session_serializer

    users = _Users(role, allowed_features)

    async def get_store():
        return users

    monkeypatch.setattr("core.store.get_store", get_store)
    data = create_session_data(
        {"id": str(user_id), "first_name": "Test", "last_name": "User",
         "username": "tester", "auth_date": str(int(time.time()))},
        role=role)
    return {"Cookie": f"{SESSION_COOKIE}={session_serializer.dumps(data)}"}


class TestTheRoute:
    def test_the_tab_opens_it_without_the_profit(self, route, monkeypatch):
        client, calls = route
        response = client.get(PATH, headers=_signed_in(monkeypatch, "viewer", ["inventory"]))
        assert response.status_code == 200
        assert calls == [None]
        body = response.json()
        assert body["sizes"] == {"profit_core": 2, "traffic": 2}
        assert [m["retailGpMonth"] for m in body["members"]] == [None, None, None]

    def test_without_the_tab_it_is_refused(self, route, monkeypatch):
        client, calls = route
        response = client.get(PATH, headers=_signed_in(monkeypatch, "viewer", ["dashboard"]))
        assert response.status_code == 403
        assert calls == []

    def test_no_session_is_401(self, route):
        client, calls = route
        assert client.get(PATH).status_code == 401
        assert calls == []

    @pytest.mark.parametrize("role", ["viewer", "editor"])
    def test_every_tab_ticked_is_still_no_profit(self, route, monkeypatch, role):
        from core.permissions import TAB_FEATURES

        client, _ = route
        headers = _signed_in(monkeypatch, role, [f.value for f in TAB_FEATURES])
        body = client.get(PATH, headers=headers).json()
        assert [m["retailGpMonth"] for m in body["members"]] == [None, None, None]

    def test_the_admin_role_sees_the_profit(self, route, monkeypatch):
        client, _ = route
        body = client.get(PATH, headers=_signed_in(monkeypatch, "admin")).json()
        assert [m["retailGpMonth"] for m in body["members"]] == [1000.0, 333.33, None]

    def test_an_admin_by_id_sees_the_profit(self, route, monkeypatch):
        from core.permissions import ADMIN_USER_IDS

        client, _ = route
        headers = _signed_in(monkeypatch, "admin", user_id=sorted(ADMIN_USER_IDS)[0])
        body = client.get(PATH, headers=headers).json()
        assert [m["retailGpMonth"] for m in body["members"]] == [1000.0, 333.33, None]
