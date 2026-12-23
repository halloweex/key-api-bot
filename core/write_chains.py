"""The write chains — the modules that write Postgres's tables in DuckDB's
place — and what each one declares.

Stage 4 moved WRITES chain by chain, and while a chain could still be routed
back to DuckDB this module was the one answer every consumer asked: where a
chain's writes went (`chain_modes`), which of its tables the hourly copy and
the daily comparison stood down on (`stood_down_*`), which flags disagreed
with the latch (`mismatched_chains`). Step 14's S14-00 made every answer a
constant — every chain writes Postgres — and S14-11 deleted the answers with
the flags: no `KS_WRITE_*` is read by this build.

What is left is the list and what each module declares on it:

- `CHAIN` — the name of the chain's latch marker and of its `/api/health`
  entry;
- `CHAIN_TABLES` — the tables it writes, which nothing else here may ship;
- `CHAIN_SYNC_KEYS` — the `last_sync_*` watermarks it stamps, which the
  store's getter and setter keep in `meta.chain_watermarks`
  (`chain_for_sync_key`).

Six of the chains are the Rust worker's: К2's landings (`LANDING_CHAINS`). Four
of those keep a module, for what Python still writes of their tables. The
other two have nothing left in Python and are declared here (`WorkerChain`).

`tests/unit/test_write_chains.py` walks `core/` for every module that declares
`CHAIN_TABLES` and a latch, and fails if one is not registered here — so a new
chain cannot be written and forgotten.
"""
from __future__ import annotations

from dataclasses import dataclass
from types import ModuleType
from typing import Dict, FrozenSet, Optional, Tuple, Union

from core.analytics_captures import CAPTURES
from core import (
    pg_buyers_write, pg_expenses_write, pg_goals_write,
    pg_inventory_write, pg_managers_write, pg_orders_write,
)
from core import pg_forecast_write
from core import (
    pg_dq_journal_write, pg_traffic_ledger_write, pg_watchdog_write,
    pg_weekly_ledger_write,
)



@dataclass(frozen=True)
class WorkerChain:
    """A chain nothing in Python writes: what its module declared, kept when
    К2 step 5c deleted the module with its writer. The worker writes the
    tables and checks their owner rows; `scripts/job_executor.py` claims those
    on a new database. The names are the old module's, which the latch marker,
    `/api/health` and the findings are keyed by."""
    CHAIN: str
    WRITE_ENV: str
    CHAIN_TABLES: Tuple[str, ...]
    CHAIN_SYNC_KEYS: Tuple[str, ...]
    # Neither is judged by `core.pg_chain_invariants`' 90 minutes, which are
    # arithmetic about the hourly stock sync: the catalogue is hourly and
    # weekly and the dictionary weekly, and `_freshness_check` judges all
    # three keys at their own thresholds. Saying one stall twice under two
    # names would make one page read as two problems.
    CHAIN_WATERMARK_MAX_AGE_MIN: Optional[int] = None


Chain = Union[ModuleType, WorkerChain]

# Chain 6. NOT `last_sync_meilisearch_pg` (OD-15): the search index's cursor
# moves with whichever of chains 3 and 6 lands last, and chain 3 declares it.
CATALOGUE = WorkerChain(
    CHAIN="pg_catalogue_write", WRITE_ENV="KS_WRITE_CATALOGUE",
    CHAIN_TABLES=("bronze.products", "bronze.categories"),
    CHAIN_SYNC_KEYS=("last_sync_products", "last_sync_categories"))
# Chain 6a: the 27-row dictionary that names every order-level cost.
EXPENSE_TYPES = WorkerChain(
    CHAIN="pg_expense_types_write", WRITE_ENV="KS_WRITE_EXPENSE_TYPES",
    CHAIN_TABLES=("bronze.expense_types",),
    CHAIN_SYNC_KEYS=("last_sync_expense_types",))

# In the order they were registered: chain 1 (inventory), 8 (manual
# expenses), 7a (goals), 6a (expense types), 4 (buyers), 3 (orders), 5
# (managers), 6 (catalogue), 7b-3 (goal tables and forecast), then the four
# that shadowed DuckDB until step 14's S14-10 — 9 (quality journal), 10
# (watchdog samples), 11a and 11b (the two report ledgers).
WRITE_CHAINS: Tuple[Chain, ...] = (
                pg_inventory_write, pg_expenses_write, pg_goals_write,
                EXPENSE_TYPES, pg_buyers_write, pg_orders_write,
                pg_managers_write, CATALOGUE, pg_forecast_write,
                pg_dq_journal_write, pg_watchdog_write,
                pg_weekly_ledger_write, pg_traffic_ledger_write)


# The chain each of К2's landings writes (`core.k2_journal.LANDINGS`): the
# Rust worker writes the batch and checks this chain's owner rows, which it
# may not write itself (`k2_live::owned`).
LANDING_CHAINS: Dict[str, Chain] = {
    "expense-types": EXPENSE_TYPES,
    "managers": pg_managers_write,
    "categories": CATALOGUE,
    "products": CATALOGUE,
    "offers": pg_inventory_write,
    "stocks": pg_inventory_write,
    "orders": pg_orders_write,
    "buyers": pg_buyers_write,
}

# The analysts' captures (revision 0036): each capture table and the one
# module that writes it, read off `core.analytics_captures.CAPTURES`.
# Deliberately NOT a chain's `CHAIN_TABLES` (the design's §3.3): a chain's
# tables must each succeed a DuckDB table in the frozen `FATES`, and none of
# these ever had one; and `chain_latch.claim` would stamp `owner:<table>` rows
# for them on every write, which an image from before step 14 reads. The walk
# in `tests/unit/test_write_chains.py` holds each to its one writer.
CAPTURE_TABLES: Dict[str, str] = {table: spec.writer
                                  for table, spec in CAPTURES.items()}

# The key tables revision 0036 creates beside the captures, and the module
# that will write them: the warehouse job, phase 2 (the buyer key's top-up and,
# by owner decision D3, the person key). Nothing in this build writes them,
# and the same walk holds that.
KEY_TABLES: Dict[str, str] = {
    "app.analytics_buyer_key": "core.ch_mart",
    "app.analytics_person_key": "core.ch_mart",
    "app.analytics_phone_excluded": "core.ch_mart",
    "app.analytics_person_merges": "core.ch_mart",
}


def chain_name(chain: Chain) -> str:
    return chain.CHAIN


def chain_for_sync_key(key: str) -> Optional[Chain]:
    """The one chain that declares `key` in its CHAIN_SYNC_KEYS, or None."""
    for chain in WRITE_CHAINS:
        if key in getattr(chain, "CHAIN_SYNC_KEYS", ()):
            return chain
    return None


def chain_tables() -> FrozenSet[str]:
    """Every table a registered chain writes. Pure.

    Since step 14's S14-11 this is what `stood_down_tables()` answered for
    every state production could be in: every chain writes Postgres, so every
    chain's tables are held from the hourly copy and the daily comparison out
    of DuckDB."""
    return frozenset(t for chain in WRITE_CHAINS for t in chain.CHAIN_TABLES)


def sync_keys() -> FrozenSet[str]:
    """Every `last_sync_*` key a registered chain stamps. Pure — what
    `stood_down_sync_keys()` answered since S14-00."""
    return frozenset(k for chain in WRITE_CHAINS
                     for k in getattr(chain, "CHAIN_SYNC_KEYS", ()))
