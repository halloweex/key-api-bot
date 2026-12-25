"""What the stock cost, and who sees it: /inventory's «Обзор».

The owner's decision of 2026-12-08: purchase prices, margin and profit on the
`inventory` tab are the admin role's only, as they already were on «Дозаказ»
(`gpMonth`, `core.restock`). «Обзор» handed them to anyone the tab was open to,
and by default that is every approved account (`ACCESS_PRESETS["standard"]`).
Per product it gave the purchase price, the unit cost, the stock and its
excess at cost, the annual gross profit, GMROI and the two NPVs, and above
them the totals built from those.

For anybody else every figure computed from `purchased_price` is null, never
a missing key. A list ranked by cost is ranked by the same money at sale price
instead, so its order says nothing of cost either.

- A product (`/api/stocks/skus`, the items of `/api/stocks/analysis`): the
  fields in `SKU_COST_FIELDS`. The list is ranked by `excessSaleValue`, the
  stock above 60 days of supply at its price, then by offer id; the admin's is
  ranked by `excessCapitalCost`.
- The analysis (`/api/stocks/analysis`): each matrix cell's `costBasis`, the
  blocks in `ANALYSIS_COST_BLOCKS` whole, and the liquidation's
  `LIQUIDATION_COST_FIELDS`.
- A brand (`/api/stocks/brand-rotation`): `BRAND_COST_FIELDS`, ranked by its
  stock at sale price, then by name. Its days to rotate are that stock over
  the 90-day pace: the admin's figure with the cost cancelled out.
- The turnover (`/api/stocks/turnover`): `currentStock.valueCost`, and the
  excess at cost with its yearly storage, `EXCESS_COST_FIELDS`.

What stays for everybody: stock, sales, the stock and its excess at sale
price, the decision (hold, promote, liquidate) and the liquidation queue's
size and money at sale price. A decision is computed from cost too, and it is
a recommendation, which the owner chose to keep for everybody: one per
product, at the standing rates. The rates a request may name are the admin's
alone, because a decision turns where the price less the discount meets the
cost, so asking again and again at other rates would find the cost.

Who counts as an admin is the routes' `_is_admin`, the rule `gpMonth` follows:
the admin role or an admin by id; a ticked `margin` tab hands nothing over.
"""
from __future__ import annotations

from typing import Any, Dict, Iterable, List, Mapping, Optional

SKU_COST_FIELDS = (
    "purchasedPrice",
    "effectiveUnitCost",
    "costQuality",
    "costBasis",
    "excessCapitalCost",
    "annualGrossProfit",
    "gmroi",
    "npvHold",
    "npvLiquidate",
)
BRAND_COST_FIELDS = ("costBasis", "annualGrossProfit", "gmroi")
ANALYSIS_COST_BLOCKS = ("concentration", "costQuality", "gmroiDistribution")
LIQUIDATION_COST_FIELDS = ("costBasis", "carryingCostSavedPerYear")
EXCESS_COST_FIELDS = ("excessCost", "carryingCostAnnual")


def rotation_health(rotation_days: Optional[float]) -> str:
    """A brand's health by the days its stock takes to sell."""
    if rotation_days is None or rotation_days > 365:
        return "critical"
    if rotation_days > 200:
        return "poor"
    if rotation_days > 120:
        return "warning"
    if rotation_days > 60:
        return "ok"
    return "great"


def sku_without_cost(item: Mapping[str, Any]) -> Dict[str, Any]:
    """One product with every figure computed from its cost set to null."""
    return {**item, **dict.fromkeys(SKU_COST_FIELDS)}


def skus_without_cost(items: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """The products without their cost, ranked by the excess at sale price.

    The tie-break is the offer id, never the order the items came in: that
    order is the admin's ranking by cost."""
    return sorted(
        (sku_without_cost(it) for it in items),
        key=lambda it: (-it["excessSaleValue"], it["offerId"]),
    )


def analysis_without_cost(answer: Mapping[str, Any]) -> Dict[str, Any]:
    """`get_dead_stock_deep`'s answer, whole, without what the stock cost."""
    out = dict(answer)
    out["items"] = skus_without_cost(answer["items"])
    out["quadrantMatrix"] = {
        abc: {tier: {**cell, "costBasis": None} for tier, cell in tiers.items()}
        for abc, tiers in answer["quadrantMatrix"].items()
    }
    for block in ANALYSIS_COST_BLOCKS:
        out[block] = None
    out["liquidationSummary"] = {
        **answer["liquidationSummary"],
        **dict.fromkeys(LIQUIDATION_COST_FIELDS),
    }
    return out


def brands_without_cost(rows: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """The brands without their cost, ranked by their stock at sale price."""
    out = []
    for row in rows:
        sale_value, revenue_90d = row["saleValue"], row["revenue90d"]
        days = (sale_value / (revenue_90d / 90.0)
                if revenue_90d > 0 and sale_value > 0 else None)
        out.append({
            **row,
            **dict.fromkeys(BRAND_COST_FIELDS),
            "rotationDays": int(days) if days is not None else None,
            "health": rotation_health(days),
        })
    return sorted(out, key=lambda r: (-r["saleValue"], r["brand"]))


def turnover_without_cost(answer: Mapping[str, Any]) -> Dict[str, Any]:
    """`get_inventory_turnover`'s answer without the stock, and its excess, at cost."""
    return {
        **answer,
        "currentStock": {**answer["currentStock"], "valueCost": None},
        "excess": {**answer["excess"], **dict.fromkeys(EXCESS_COST_FIELDS)},
    }
