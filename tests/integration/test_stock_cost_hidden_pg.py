"""Nobody but an admin is told what the stock cost, whatever the stock cost.

`core.stock_cost` names the figures it hides from «Обзор». This holds the four
readers to it from the other side, on a live Postgres: the inventory fixture
(`test_inventory_two_engines.py`) is asked as somebody who is not an admin,
then every purchase price is changed, each offer's by a different factor, and
the same reader is asked again. Every figure of the second answer must be the
first's, in the same place, but the recommendation and what it adds up to: a
figure that moved was computed from cost, and it would have reached the page.
A field added to these answers later is held the same way without being named
here, and so is an order that follows cost.

The admin's answers move under the same change, so the change bites.
Skipped without `KS_PG_DSN`, the contract every Postgres-touching test here
has.
"""
from __future__ import annotations

import os

import pytest

from core import stock_cost as sc
from tests.integration.test_inventory_two_engines import in_postgres  # noqa: F401  (the fixture)

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

READERS = (
    ("get_dead_stock_deep", {"limit": None}),
    ("get_all_skus_deep", {}),
    ("get_brand_rotation", {"min_skus": 1}),
    ("get_inventory_turnover", {"days": 30}),
)

# Computed from cost and kept for everybody (the owner's choice, 2026-12-08):
# a product's recommendation, and the liquidation queue those make, at sale
# price.
RECOMMENDATION = "decision"
QUEUE = ("skuCount", "saleValue", "recoveryAtDiscount")
SET_ASIDE = "(follows the recommendation)"


async def _reprice() -> None:
    """Every purchase price to 2, 3 or 4 times itself by offer, so whatever is
    ranked by cost is ranked differently afterwards. Both places the views
    read it from: a product's own (`app.sku_inventory_status`) and the
    portfolio's ratio for a product without one (`bronze.offer_stocks`)."""
    from core import pg

    pool = await pg.get_pool()
    async with pool.acquire() as conn:
        for table, key in (("app.sku_inventory_status", "offer_id"),
                           ("bronze.offer_stocks", "id")):
            await conn.execute(
                f"UPDATE {table} SET purchased_price = purchased_price * (2 + {key} % 3)"
                " WHERE purchased_price IS NOT NULL")


def _set_aside(name: str, answer):
    """The answer with what may follow the recommendation set aside."""
    def item(it):
        return {**it, RECOMMENDATION: SET_ASIDE}

    if name == "get_all_skus_deep":
        return [item(it) for it in answer]
    if name == "get_dead_stock_deep":
        return {**answer,
                "items": [item(it) for it in answer["items"]],
                "liquidationSummary": {**answer["liquidationSummary"],
                                       **dict.fromkeys(QUEUE, SET_ASIDE)}}
    return answer


@pytest.mark.asyncio
@pytest.mark.parametrize("name,kwargs", READERS, ids=[n for n, _ in READERS])
async def test_a_new_purchase_price_moves_nothing_anybody_else_is_shown(
        in_postgres, name, kwargs):
    read = getattr(in_postgres, name)
    seen = await read(**kwargs, shows_cost=False)
    admins = await read(**kwargs, shows_cost=True)

    await _reprice()

    assert await read(**kwargs, shows_cost=True) != admins, (
        "the new prices did not reach the reader, so this proves nothing")
    assert _set_aside(name, await read(**kwargs, shows_cost=False)) == _set_aside(name, seen)


@pytest.mark.asyncio
async def test_every_figure_named_is_null_for_anybody_else(in_postgres):
    """Down to the ones a new price would not move: which products have a
    purchase price at all (`costQuality`)."""
    deep = await in_postgres.get_dead_stock_deep(limit=None, shows_cost=False)
    skus = await in_postgres.get_all_skus_deep(shows_cost=False)
    for it in [*deep["items"], *skus]:
        assert {k: it[k] for k in sc.SKU_COST_FIELDS} == dict.fromkeys(sc.SKU_COST_FIELDS)
    assert all(deep[b] is None for b in sc.ANALYSIS_COST_BLOCKS)
    assert all(cell["costBasis"] is None
               for tiers in deep["quadrantMatrix"].values() for cell in tiers.values())
    assert all(deep["liquidationSummary"][k] is None for k in sc.LIQUIDATION_COST_FIELDS)

    for brand in await in_postgres.get_brand_rotation(min_skus=1, shows_cost=False):
        assert {k: brand[k] for k in sc.BRAND_COST_FIELDS} == dict.fromkeys(sc.BRAND_COST_FIELDS)

    turnover = await in_postgres.get_inventory_turnover(days=30, shows_cost=False)
    assert turnover["currentStock"]["valueCost"] is None
    assert turnover["currentStock"]["valueSale"] > 0


@pytest.mark.asyncio
@pytest.mark.parametrize("name,kwargs", READERS[:2], ids=[n for n, _ in READERS[:2]])
async def test_no_rate_of_their_own_moves_anybody_elses_recommendation(
        in_postgres, name, kwargs):
    """A decision turns where the price less the discount meets the cost, so
    whoever chooses the rates finds the cost by asking again. The admin's
    decisions do turn between these two, so the rates bite."""
    read = getattr(in_postgres, name)
    rates = [{"carrying_rate": 0.05, "liquidation_discount": 0.80},
             {"carrying_rate": 0.50, "liquidation_discount": 0.20}]

    def decisions(answer):
        items = answer if isinstance(answer, list) else answer["items"]
        return {it["offerId"]: it["decision"] for it in items}

    admins = [decisions(await read(**kwargs, **r, shows_cost=True)) for r in rates]
    assert admins[0] != admins[1], "no decision turned, so this proves nothing"

    seen = await read(**kwargs, shows_cost=False)
    for r in rates:
        assert await read(**kwargs, **r, shows_cost=False) == seen


@pytest.mark.asyncio
async def test_the_admin_is_answered_with_the_cost(in_postgres):
    """The costed product and the one priced by the portfolio's ratio alike."""
    skus = await in_postgres.get_all_skus_deep(shows_cost=True)
    assert {it["costQuality"] for it in skus} == {"actual", "fallback"}
    deep = await in_postgres.get_dead_stock_deep(limit=None, shows_cost=True)
    assert all(deep[b] is not None for b in sc.ANALYSIS_COST_BLOCKS)


@pytest.mark.asyncio
async def test_a_cut_list_keeps_the_most_excess_at_sale_price(in_postgres):
    """`/api/stocks/analysis` keeps 100 items: for anybody else the ones with
    the most excess at sale price, chosen after the ranking, not the admin's
    first 100 by cost re-ranked."""
    every = await in_postgres.get_dead_stock_deep(limit=None, shows_cost=False)
    cut = await in_postgres.get_dead_stock_deep(limit=3, shows_cost=False)
    assert [it["offerId"] for it in cut["items"]] == [
        it["offerId"] for it in every["items"][:3]]
    excess = [it["excessSaleValue"] for it in every["items"]]
    assert excess == sorted(excess, reverse=True)
    assert len({it["excessSaleValue"] for it in every["items"][:3]}) > 1, (
        "the fixture's top three tie: the cut proves nothing")
