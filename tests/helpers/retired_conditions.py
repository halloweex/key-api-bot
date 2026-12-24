"""Alert condition names nothing may use again: an image a rollback can reach
treats them as retired, or the journal holds findings filed under them.
"""
from __future__ import annotations


ROLLBACK_RETIRED = {
    "warehouse_cutover.retired_conditions": frozenset({
        "attribution_coverage_website", "gold_cell_values", "gold_missing_cells",
        "gold_orphan_cells", "goods_shipped_without_sale", "headline_vs_line_items",
        "silver_missing_rows", "silver_orphan_rows", "silver_row_values",
    }),
    "duckdb_off.retired_conditions": frozenset({
        "pk_uniqueness_buyers", "pk_uniqueness_categories", "pk_uniqueness_products",
        "shadow_duckdb_only_rows", "shadow_missing_in_duckdb", "shadow_pruned_rows",
        "shadow_row_values",
    }),
    "pg_orders_write.retired_conditions": frozenset({
        "fk_orphan_order_products_order_id", "not_null_orders_ordered_at",
        "not_null_orders_source_id", "not_null_orders_status_id",
        "orders_without_line_items", "pk_uniqueness_order_products",
        "pk_uniqueness_orders", "status_group_vs_return_list",
        "value_domain_orders_source_id", "value_domain_orders_status_id",
    }),
}

# К2's shadow: what its nightly judge filed on the layer `rust_k2_shadow`
# (dropped with the shadow, revision 0051), and a batch Python wrote in the
# worker's place, which nothing does since К2's step 5c.
K2_RETIRED = frozenset({
    "rust_k2_differs", "rust_k2_movements_differ", "rust_k2_journal_lost",
    "rust_k2_unwatched", "rust_k2_refused", "rust_k2_live_fallback",
})

# The Rust pilot's watch on the integrity layer, WARN lines of the 09:00
# digest while nginx handed what the pilot did not answer to web. The canary
# pages for the service since that ended (`trend_service_down`). And the
# evening's comparison of its answers with web's, on the layer
# `rust_trend_shadow`, which went with web's copy of the route.
RUST_WATCH_RETIRED = frozenset({
    "rust_pilot_unreachable", "rust_pilot_not_ready", "rust_pilot_unwatched",
    "rust_pilot_handover_share",
    "rust_trend_differs", "rust_trend_handed_over", "rust_trend_unwatched",
})

# К1's last step: the 07:30 job's own ship of ClickHouse's copy, the worker's
# shadow beside it, and the live copy judged in WARNs of its own beside the
# morning's verdict. The night files `ch_silver_roundtrip`, `ch_engines_gold_*`
# and `gold_values_unwatched` now (core/ch_rust_shadow.py), and the journal
# holds nights filed under these.
K1_RETIRED = frozenset({
    "ch_silver_sync_failed",
    "rust_shadow_silver_differs", "rust_shadow_gold_differs", "rust_shadow_history_differs",
    "rust_shadow_live_differs", "rust_shadow_stale", "rust_shadow_failing",
    "rust_shadow_unwatched",
    "rust_live_silver_differs", "rust_live_gold_differs", "rust_live_history_differs",
    "rust_live_unwatched",
})


ALL_RETIRED = frozenset().union(*ROLLBACK_RETIRED.values(), K1_RETIRED, K2_RETIRED,
                               RUST_WATCH_RETIRED)
