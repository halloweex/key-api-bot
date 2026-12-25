"""Who sees what the stock cost on /inventory's «Обзор» (`core.stock_cost`).

The rule on invented rows, then the four routes: the admin role, or an admin
by id, is answered with the cost, and nobody else is, whatever tabs are
ticked. Sessions are forged as in `test_restock_permissions.py`, the
TestClient is built without its context manager so no startup job runs, and
the store is a fake that records what each route asked of it.
"""
import time

import pytest
from fastapi.testclient import TestClient

from core import stock_cost as sc
from core.permissions import ADMIN_USER_IDS, TAB_FEATURES, invalidate_permissions_cache
from web.main import app
from web.routes.auth import SESSION_COOKIE, create_session_data, session_serializer

ADMIN_ID = sorted(ADMIN_USER_IDS)[0]


def _item(offer_id, excess_sale, excess_cost, **extra):
    return {
        "offerId": offer_id, "sku": f"S-{offer_id}", "units": 10, "price": 100.0,
        "saleValue": 1000.0, "excessSaleValue": excess_sale,
        "decision": "HOLD", "velocityTier": "warm", "abcClass": "B",
        "purchasedPrice": 40.0, "effectiveUnitCost": 40.0, "costQuality": "actual",
        "costBasis": 400.0, "excessCapitalCost": excess_cost,
        "annualGrossProfit": 720.0, "gmroi": 1.8, "npvHold": 300.0, "npvLiquidate": 100.0,
        **extra,
    }


class TestAProduct:
    def test_every_cost_figure_is_null_and_the_rest_stays(self):
        item = _item(1, 500.0, 200.0)
        out = sc.sku_without_cost(item)
        assert set(out) == set(item), "a key went missing: the page reads null, not absence"
        assert all(out[k] is None for k in sc.SKU_COST_FIELDS)
        kept = set(item) - set(sc.SKU_COST_FIELDS)
        assert {k: out[k] for k in kept} == {k: item[k] for k in kept}

    def test_the_input_is_not_changed(self):
        item = _item(1, 500.0, 200.0)
        sc.sku_without_cost(item)
        assert item["costBasis"] == 400.0

    def test_the_list_is_ranked_by_the_excess_at_sale_price(self):
        # Came in the admin's order, by cost: 3, 2, 1.
        items = [_item(3, 100.0, 900.0), _item(2, 700.0, 500.0), _item(1, 300.0, 100.0)]
        assert [it["offerId"] for it in sc.skus_without_cost(items)] == [2, 1, 3]

    def test_a_tie_is_broken_by_offer_id_not_by_the_order_cost_gave(self):
        items = [_item(9, 0.0, 50.0), _item(4, 0.0, 10.0), _item(7, 0.0, 0.0)]
        assert [it["offerId"] for it in sc.skus_without_cost(items)] == [4, 7, 9]


def _analysis():
    cell = {"skuCount": 1, "units": 10, "costBasis": 400.0, "saleValue": 1000.0,
            "revenue90d": 300.0}
    return {
        "items": [_item(1, 10.0, 900.0), _item(2, 20.0, 100.0)],
        "quadrantMatrix": {"A": {"hot": dict(cell), "cold": dict(cell)},
                           "C": {"frozen": dict(cell)}},
        "concentration": {"totalCostBasis": 800.0, "totalExcessCapitalCost": 1000.0},
        "costQuality": {"actualSkus": 2, "actualCostBasis": 800.0},
        "gmroiDistribution": {"median": 1.8},
        "liquidationSummary": {"skuCount": 1, "costBasis": 400.0, "saleValue": 1000.0,
                               "recoveryAtDiscount": 500.0,
                               "carryingCostSavedPerYear": 100.0, "discount": 0.5},
        "params": {"carryingRate": 0.25, "liquidationDiscount": 0.5, "optimalDays": 60},
    }


class TestTheAnalysis:
    def test_the_cost_blocks_are_null_and_the_matrix_keeps_its_shape(self):
        out = sc.analysis_without_cost(_analysis())
        assert all(out[b] is None for b in sc.ANALYSIS_COST_BLOCKS)
        cells = [c for tiers in out["quadrantMatrix"].values() for c in tiers.values()]
        assert len(cells) == 3
        assert all(c["costBasis"] is None and c["saleValue"] == 1000.0 for c in cells)

    def test_the_liquidation_keeps_its_queue_at_sale_price(self):
        liq = sc.analysis_without_cost(_analysis())["liquidationSummary"]
        assert liq == {"skuCount": 1, "costBasis": None, "saleValue": 1000.0,
                       "recoveryAtDiscount": 500.0, "carryingCostSavedPerYear": None,
                       "discount": 0.5}

    def test_the_items_are_ranked_again_and_the_params_stay(self):
        answer = _analysis()
        out = sc.analysis_without_cost(answer)
        assert [it["offerId"] for it in out["items"]] == [2, 1]
        assert all(it["costBasis"] is None for it in out["items"])
        assert out["params"] == answer["params"]
        assert answer["items"][0]["costBasis"] == 400.0, "the input was changed"


def _brand(name, sale_value, revenue_90d, cost_basis):
    return {"brand": name, "skuCount": 2, "frozenSkus": 1, "frozenShare": 0.5,
            "units": 20, "costBasis": cost_basis, "saleValue": sale_value,
            "revenue90d": revenue_90d, "qtySold90d": 5, "annualGrossProfit": 99.0,
            "rotationDays": 1, "gmroi": 2.0, "health": "great"}


class TestABrand:
    def test_the_cost_and_profit_are_null(self):
        out = sc.brands_without_cost([_brand("X", 1000.0, 900.0, 400.0)])[0]
        assert all(out[k] is None for k in sc.BRAND_COST_FIELDS)

    def test_its_days_to_rotate_are_its_stock_at_sale_price_over_the_pace(self):
        # ₴1 500 of stock selling ₴900 in 90 days: 150 days, "warning".
        out = sc.brands_without_cost([_brand("X", 1500.0, 900.0, 400.0)])[0]
        assert (out["rotationDays"], out["health"]) == (150, "warning")

    def test_a_brand_that_sold_nothing_has_no_days_and_is_critical(self):
        out = sc.brands_without_cost([_brand("X", 1500.0, 0.0, 400.0)])[0]
        assert (out["rotationDays"], out["health"]) == (None, "critical")

    def test_the_brands_are_ranked_by_their_stock_at_sale_price_then_by_name(self):
        rows = [_brand("Cheap", 100.0, 10.0, 900.0), _brand("B", 500.0, 10.0, 50.0),
                _brand("A", 500.0, 10.0, 60.0)]
        assert [r["brand"] for r in sc.brands_without_cost(rows)] == ["A", "B", "Cheap"]

    @pytest.mark.parametrize("days,health", [
        (None, "critical"), (366, "critical"), (365, "poor"), (201, "poor"),
        (200, "warning"), (121, "warning"), (120, "ok"), (61, "ok"), (60, "great"), (0, "great"),
    ])
    def test_the_health_bands(self, days, health):
        assert sc.rotation_health(days) == health


class TestTheTurnover:
    def test_the_stock_and_its_excess_at_cost_are_null_and_nothing_else_moves(self):
        answer = {"currentStock": {"valueSale": 9.0, "valueCost": 4.0, "units": 3,
                                   "activeSkus": 1},
                  "excess": {"excessValue": 2.0, "excessCost": 1.0,
                             "carryingCostAnnual": 0.25}}
        assert sc.turnover_without_cost(answer) == {
            "currentStock": {"valueSale": 9.0, "valueCost": None, "units": 3,
                             "activeSkus": 1},
            "excess": {"excessValue": 2.0, "excessCost": None,
                       "carryingCostAnnual": None}}
        assert answer["currentStock"]["valueCost"] == 4.0
        assert answer["excess"]["excessCost"] == 1.0


# ─── The routes ──────────────────────────────────────────────────────────────

ROUTES = {
    "/api/stocks/analysis": "get_dead_stock_deep",
    "/api/stocks/turnover": "get_inventory_turnover",
    "/api/stocks/skus": "get_all_skus_deep",
    "/api/stocks/brand-rotation": "get_brand_rotation",
}


def _cookie(user_id: int, role: str) -> dict:
    data = create_session_data(
        {"id": str(user_id), "first_name": "Test", "last_name": "User",
         "username": "tester", "auth_date": str(int(time.time()))},
        role=role,
    )
    return {"Cookie": f"{SESSION_COOKIE}={session_serializer.dumps(data)}"}


class _FakeStore:
    def __init__(self, role: str, allowed_features=None):
        self._role = role
        self._features = allowed_features
        self.asked = {}

    async def get_user(self, uid):
        return {"status": "approved", "role": self._role, "allowed_features": self._features}

    async def get_inventory_summary_v2(self):
        return {"summary": {}, "agingBuckets": [], "categoryThresholds": []}

    async def get_dead_stock_deep(self, limit=100, carrying_rate=0.25,
                                  liquidation_discount=0.5, *, shows_cost):
        self.asked["get_dead_stock_deep"] = shows_cost
        return {"items": [], "quadrantMatrix": {}, "concentration": None,
                "costQuality": None, "gmroiDistribution": None,
                "liquidationSummary": {}, "params": {"optimalDays": 60}}

    async def get_inventory_turnover(self, days=30, *, shows_cost, **_kwargs):
        self.asked["get_inventory_turnover"] = shows_cost
        return {}

    async def get_all_skus_deep(self, carrying_rate=0.25, liquidation_discount=0.5,
                                *, shows_cost):
        self.asked["get_all_skus_deep"] = shows_cost
        return []

    async def get_brand_rotation(self, min_skus=1, *, shows_cost):
        self.asked["get_brand_rotation"] = shows_cost
        return []


@pytest.fixture
def client():
    return TestClient(app)


@pytest.fixture(autouse=True)
def _fresh_permissions():
    invalidate_permissions_cache()


def _login(monkeypatch, role: str, allowed_features=None, user_id: int = 555_000_446):
    store = _FakeStore(role, allowed_features)

    async def _fake_get_store():
        return store

    monkeypatch.setattr("core.store.get_store", _fake_get_store)
    monkeypatch.setattr("web.routes.api.inventory.get_store", _fake_get_store)
    return store, _cookie(user_id, role)


@pytest.mark.parametrize("path,method", ROUTES.items())
class TestTheRoutes:
    def test_a_viewer_with_the_tab_is_answered_without_the_cost(self, client, monkeypatch,
                                                                 path, method):
        store, headers = _login(monkeypatch, "viewer", ["inventory"])
        assert client.get(path, headers=headers).status_code == 200
        assert store.asked == {method: False}

    @pytest.mark.parametrize("role", ["viewer", "editor"])
    def test_every_tab_ticked_still_hands_over_no_cost(self, client, monkeypatch, path,
                                                       method, role):
        store, headers = _login(monkeypatch, role, [f.value for f in TAB_FEATURES])
        assert client.get(path, headers=headers).status_code == 200
        assert store.asked == {method: False}

    def test_an_admin_by_role(self, client, monkeypatch, path, method):
        store, headers = _login(monkeypatch, "admin")
        assert client.get(path, headers=headers).status_code == 200
        assert store.asked == {method: True}

    def test_an_admin_by_id(self, client, monkeypatch, path, method):
        store, headers = _login(monkeypatch, "admin", user_id=ADMIN_ID)
        assert client.get(path, headers=headers).status_code == 200
        assert store.asked == {method: True}

    def test_without_the_tab_it_is_refused_before_the_store(self, client, monkeypatch,
                                                           path, method):
        store, headers = _login(monkeypatch, "viewer", ["dashboard"])
        assert client.get(path, headers=headers).status_code == 403
        assert store.asked == {}
