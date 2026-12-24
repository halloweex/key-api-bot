"""
Dashboard service for analytics data.

Uses DuckDB as the primary data source for fast, persistent queries.
No in-memory caching needed - DuckDB queries are <10ms.
"""
import logging
from datetime import date, datetime
from typing import Dict, List, Optional, Any, Tuple

from core.store import get_store
from core.filters import parse_period as _parse_period_core

logger = logging.getLogger(__name__)


def parse_period(period: Optional[str], start_date: Optional[str], end_date: Optional[str]) -> Tuple[str, str]:
    """Parse period shortcut or dates into (start_date, end_date) tuple."""
    return _parse_period_core(period, start_date, end_date).as_str_tuple()


def _parse_dates(start_date: str, end_date: str) -> Tuple[date, date]:
    """Parse date strings to date objects."""
    start = datetime.strptime(start_date, "%Y-%m-%d").date()
    end = datetime.strptime(end_date, "%Y-%m-%d").date()
    return start, end


# ─── Dashboard Query Functions ────────────────────────────────────────────────


async def get_revenue_customer_split(
    start: date,
    through: date,
    granularity: str = "daily",
    include_previous: bool = True,
    category_id: Optional[int] = None,
    brand: Optional[str] = None,
    source_id: Optional[int] = None,
    sales_type: str = "retail",
    promocode: Optional[str] = None,
) -> Dict[str, Any]:
    """The chart's sold days split into returning and new customers' money,
    from the period's first day to `through`, the last that has happened.
    `include_previous` asks for the same dates a year earlier as well."""
    store = await get_store()
    return await store.get_revenue_customer_split(
        start, through,
        source_id=source_id,
        category_id=category_id,
        brand=brand,
        sales_type=sales_type,
        promocode=promocode,
        granularity=granularity,
        include_previous=include_previous,
    )


async def get_forecast_data(sales_type: str = "retail") -> Optional[Dict[str, Any]]:
    """Get ML revenue forecast for the current month.

    None is "no forecast": no model yet, nothing predicted, or a read that
    failed. A read refused because its engine failed
    (`read_fallback.refuse`) is not one of those (DN-20b): it passes
    through, so `/api/revenue/forecast` answers 503
    naming `goals` instead of "Forecast not available yet", which read an
    outage as a model nobody had trained.
    """
    from core.read_fallback import ReadUnavailable

    try:
        from core.prediction_service import get_prediction_service
        service = get_prediction_service()
        return await service.get_forecast(sales_type)
    except ReadUnavailable:
        raise
    except Exception as e:
        logger.warning(f"Forecast data unavailable: {e}")
        return None


async def get_sales_by_source(
    start_date: str,
    end_date: str,
    category_id: Optional[int] = None,
    brand: Optional[str] = None,
    source_id: Optional[int] = None,
    sales_type: str = "retail",
    promocode: Optional[str] = None,
) -> Dict[str, Any]:
    """Get sales data aggregated by source for bar/pie chart."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_sales_by_source(
        start, end,
        category_id=category_id,
        brand=brand,
        sales_type=sales_type,
        promocode=promocode,
    )


async def get_top_products(
    start_date: str,
    end_date: str,
    source_id: Optional[int] = None,
    limit: int = 10,
    category_id: Optional[int] = None,
    brand: Optional[str] = None,
    sales_type: str = "retail",
    promocode: Optional[str] = None,
) -> Dict[str, Any]:
    """Get top products for horizontal bar chart."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_top_products(
        start, end,
        source_id=source_id,
        category_id=category_id,
        brand=brand,
        limit=limit,
        sales_type=sales_type,
        promocode=promocode,
    )


async def get_summary_stats(
    start_date: str,
    end_date: str,
    category_id: Optional[int] = None,
    brand: Optional[str] = None,
    source_id: Optional[int] = None,
    sales_type: str = "retail",
    promocode: Optional[str] = None,
) -> Dict[str, Any]:
    """Get summary statistics for dashboard cards."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_summary_stats(
        start, end,
        source_id=source_id,
        category_id=category_id,
        brand=brand,
        sales_type=sales_type,
        promocode=promocode,
    )


async def get_customer_insights(
    start_date: str,
    end_date: str,
    brand: Optional[str] = None,
    source_id: Optional[int] = None,
    sales_type: str = "retail",
    promocode: Optional[str] = None,
    granularity: str = "daily",
    category_id: Optional[int] = None,
) -> Dict[str, Any]:
    """Get customer insights: new vs returning, AOV trend, repeat rate —
    over the slice the filters select, when any is set."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_customer_insights(
        start, end,
        source_id=source_id,
        brand=brand,
        sales_type=sales_type,
        promocode=promocode,
        granularity=granularity,
        category_id=category_id,
    )


async def get_product_performance(
    start_date: str,
    end_date: str,
    brand: Optional[str] = None,
    source_id: Optional[int] = None,
    sales_type: str = "retail",
    promocode: Optional[str] = None,
) -> Dict[str, Any]:
    """Get product performance: top by revenue, category breakdown."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_product_performance(
        start, end,
        source_id=source_id,
        brand=brand,
        sales_type=sales_type,
        promocode=promocode,
    )


async def get_brand_analytics(
    start_date: str,
    end_date: str,
    sales_type: str = "retail",
    source_id: Optional[int] = None,
    category_id: Optional[int] = None,
    brand: Optional[str] = None,
    promocode: Optional[str] = None,
) -> Dict[str, Any]:
    """Get brand analytics: top brands by revenue and quantity."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_brand_analytics(
        start, end, source_id=source_id, sales_type=sales_type,
        category_id=category_id, brand=brand, promocode=promocode)


async def get_promocode_analytics(start_date: str, end_date: str, sales_type: str = "retail") -> Dict[str, Any]:
    """Get promocode performance overview."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_promocode_analytics(start, end, sales_type=sales_type)


async def get_subcategory_breakdown(
    start_date: str,
    end_date: str,
    parent_category: str,
    source_id: Optional[int] = None,
    brand: Optional[str] = None,
    sales_type: str = "retail",
    promocode: Optional[str] = None,
) -> Dict[str, Any]:
    """Get sales breakdown by subcategories for a given parent category."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_subcategory_breakdown(
        start, end,
        parent_category_name=parent_category,
        source_id=source_id,
        brand=brand,
        sales_type=sales_type,
        promocode=promocode,
    )


async def get_expense_types() -> List[Dict[str, Any]]:
    """Get list of expense types for filter dropdown."""
    store = await get_store()
    return await store.get_expense_types()


async def get_expense_summary(
    start_date: str,
    end_date: str,
    source_id: Optional[int] = None,
    expense_type_id: Optional[int] = None,
    sales_type: str = "retail"
) -> Dict[str, Any]:
    """Get expense summary: breakdown by type, daily trend."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_expense_summary(
        start, end,
        source_id=source_id,
        expense_type_id=expense_type_id,
        sales_type=sales_type
    )


async def get_profit_analysis(
    start_date: str,
    end_date: str,
    source_id: Optional[int] = None,
    sales_type: str = "retail"
) -> Dict[str, Any]:
    """Get profit analysis: revenue vs expenses."""
    start, end = _parse_dates(start_date, end_date)
    store = await get_store()
    return await store.get_profit_analysis(
        start, end,
        source_id=source_id,
        sales_type=sales_type
    )
