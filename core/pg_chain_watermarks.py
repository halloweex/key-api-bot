"""Sync watermarks that belong to Postgres — one store for every write chain.

A write chain that moves to Postgres takes its `last_sync_*` keys with it, and
the three things that touch a watermark must then agree about where it lives:
the setter, the getter the sync gate reads, and the freshness check that pages
on a stalled sync. They disagreed once — written to Postgres, read from DuckDB,
wiped hourly — and revision 0032 records how.

Chain-agnostic on purpose. Which keys are owned here was decided by
`core.write_chains.stood_down_sync_keys()` until step 14's S14-11; since then
every chain's key is (`write_chains.sync_keys()`), and the store's getter and
setter come here for every key without asking. This module only stores them. Chains 3, 4 and 5 each
carry `last_sync_*` keys of their own, and a store per chain is how the getter
and the setter came apart the first time.
"""
from __future__ import annotations

from datetime import datetime
from typing import Dict, Iterable, Optional, Tuple


async def _pool():
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    return pool


async def set_value(key: str, value: str) -> None:
    pool = await _pool()
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO meta.chain_watermarks (key, value, updated_at) "
            "VALUES ($1, $2, now()) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, "
            "updated_at = EXCLUDED.updated_at",
            key, value,
        )


async def get_value(key: str) -> Optional[datetime]:
    """The stamp as `get_last_sync_time` returns it: a datetime, or None."""
    pool = await _pool()
    async with pool.acquire() as conn:
        raw = await conn.fetchval(
            "SELECT value FROM meta.chain_watermarks WHERE key = $1", key)
    return datetime.fromisoformat(raw) if raw else None


async def read_values(keys: Iterable[str]) -> Dict[str, str]:
    """`{key: raw value}` for the given keys that exist — the freshness check's
    input, in the shape `sync_metadata` rows have. Missing keys are absent, so
    "never synced since the switch" still reads as never synced — except for a
    chain declaring `CHAIN_WATERMARK_INHERITS_DUCKDB`, whose absent key the
    check judges by DuckDB's frozen stamp instead (`_freshness_check`), as
    the store's getter answers it (`DuckDBStore.get_last_sync_time`)."""
    keys = list(keys)
    if not keys:
        return {}
    pool = await _pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT key, value FROM meta.chain_watermarks WHERE key = ANY($1)", keys)
    return {r["key"]: r["value"] for r in rows}


async def read_values_and_stamps(
        keys: Iterable[str]) -> Tuple[Dict[str, str], Dict[str, str]]:
    """`read_values`, and beside it `{key: when the row was last written}` —
    `updated_at`, Postgres's `now()` at the setter, read in the same statement
    so a value and its stamp are one row's.

    The two are different clocks for one key. `last_sync_orders` holds
    KeyCRM's newest `updated_at`, which stands still whenever nobody touches
    an order — every quiet night — while the order step rewrites the row on
    every tick that lands a batch, unless KeyCRM failed half of its window.
    The freshness check judges that one by the stamp
    (`data_quality.JUDGED_BY_LAST_WRITE`)."""
    keys = list(keys)
    if not keys:
        return {}, {}
    pool = await _pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT key, value, updated_at FROM meta.chain_watermarks "
            "WHERE key = ANY($1)", keys)
    return ({r["key"]: r["value"] for r in rows},
            {r["key"]: r["updated_at"].isoformat() for r in rows})
