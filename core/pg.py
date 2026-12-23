"""The Postgres connection, and the version gate in front of it.

Nothing in this application reads or writes Postgres yet. This is the plumbing
step 05 needs before landing can be mirrored, and it is deliberately inert: the
pool is created on first use and never at import or startup, so a database that
is down, unreachable or not yet migrated changes nothing about the running
system. Charter rule 8 — every step leaves the system working.

**Why asyncpg and not SQLAlchemy.** The sibling repository already runs
`asyncpg==0.30.0` against this same engine, and matching it means one driver's
behaviour to know rather than two. SQLAlchemy arrives anyway as Alembic's
dependency, but only in the dev image: migrations are applied deliberately, by
a person or a deploy step, never by the application on boot.

**Why the application does not migrate itself.** Charter rule 11: the schema
belongs to the application, and the application *declares* the version it needs
and fails closed when the database offers less. Self-healing is what turned the
2026-08-09 incident from one failed `ALTER` into a rebuild every two minutes for
hours — a deploy that arrives before its column must stop, loudly and once.
"""
from __future__ import annotations

import asyncio
import logging
import os
from typing import Any, Optional

logger = logging.getLogger(__name__)

# The DSN. Not `DATABASE_URL`, which is what the sibling bot calls its only
# database: this repository's main store is DuckDB, and an unqualified name
# here would be read as that one by whoever comes next.
DSN_ENV = "KS_PG_DSN"

# Where Alembic keeps its bookkeeping. Named explicitly rather than left to the
# role's `search_path`, so the table cannot silently move when the search_path
# changes — which is the same failure #120 fixed for the application's own DDL.
VERSION_TABLE_SCHEMA = "meta"
VERSION_TABLE = "alembic_version"

# The revision this code requires. Bumped in the same commit as the migration
# that introduces it.
#
# `require_revision` is called by each Postgres operation, not by web at
# startup (`web/main.py` does not import this module). What a mismatch costs has
# grown with every port, and is no longer "the next morning's message": under
# `KS_USER_STORE=postgres` the session read raises, so the dashboard answers 401
# to everybody; the bot store checks it in `initialise()` and the bot refuses to
# start; every write chain, the buyers mirror and the paths that stand down on
# owner rows, the replication, the derivation and the reconciliations raise
# `SchemaVersionError` and record it. Two writers do not gate: the catalogue
# mirror of landing (`pg_landing._mirror`) and the alert journal, which stays
# up on purpose. The Rust worker compares the revision itself before every
# landing it writes (`rust/crates/ks-worker/src/k2_live.rs`). Compose runs `migrate` first and
# makes web and bot wait for it, which is what keeps a deploy out of that
# state.
#
# 0034 is chain 4's lock (owner decision 16): an image that does not know the
# buyers chain refuses a database that does. See the revision's docstring for
# what the lock does not cover — images below v3.0.249 — and why an image-only
# rollback after it needs `alembic downgrade` first, and none after the flip.
#
# 0035 is the same lock for the eight chains #280 registered — 3, 5, 6, 7b-3,
# 9, 10, 11a, 11b — shipped before the first of their flips. Its docstring says
# what it does not hold: the per-tick landing mirrors, which never gated, and
# DuckDB. An image-only rollback below it needs `alembic downgrade
# 0034_buyer_chain` with the new migrate image first, and none once one of
# those chains has latched. Each of the eight named it as its
# `LOCKOUT_REVISION`, and its flag moved nothing in a build that required less
# (`core.chain_latch.lockout_unmet`). Since step 14's S14-00 no flag moves
# anything; chains 3 and 6 lost the attribute in S14-09, and their lock-out
# is the literal `tests/unit/test_chain_lockout.LOCKOUT_RETIRED`.
#
# 0036 is the analysts' captures (owner decision D2): eleven new tables in
# `app`, landed before Z3. Every image before it requires 0035,
# `rollback-step14` included, so an image-only rollback below it needs
# `alembic downgrade 0035_batch_e_chains` with the 0036 migrate image first.
# That downgrade moves the stamp and nothing else; the tables and their rows
# stay, and the next `upgrade head` is a no-op.
#
# 0037 is the month's automatic goal, frozen on the 1st (the owner's decision
# of 2026-11-18): one table, `app.frozen_month_goals`. Its downgrade is the
# same stamp-only step — `alembic downgrade 0036_analytics_captures` with the
# migrate image at the database's revision, before the retag — for an image at
# 0036, and the same `downgrade 0035_batch_e_chains` as before for one at
# 0035; the frozen goals stay, and an older image computes every goal live
# while it runs.
#
# 0038 is the discount on orders and their lines (written 2026-11-16, numbered
# after 0037 by the owner's decision of 2026-11-18): eleven nullable columns
# on `bronze.orders` and `bronze.order_products`, which chain 3 writes from
# this image on. Same shape as 0036 and 0037: an image-only rollback below it
# needs `alembic downgrade 0037_frozen_month_goals` (or further) with the 0038
# migrate image first; the downgrade moves the stamp and keeps the columns,
# which an older image never names.
#
# 0039 is the promotions calendar, phase 1 (the owner's approval of
# 2026-11-19): `app.promotion_versions`, `app.promotion_checkins`,
# `app.promotion_asks` and the sequence `app.promotion_ids`. Same shape again:
# an image-only rollback below it needs `alembic downgrade 0038_order_discounts`
# (or further) with the 0039 migrate image first; the downgrade moves the
# stamp and keeps the tables, which an older image never names.
#
# 0040 lets `app.promotion_versions.source` hold 'sms_auto' (the owner's
# agreement of 2026-11-30): the server records a promotion, unconfirmed, when
# an SMS campaign is sent (`core/promo_from_sms.py`). An image-only rollback
# below it needs `alembic downgrade 0039_promotions` with the 0040 migrate
# image first, and that downgrade refuses while any version says 'sms_auto' —
# what those rows become is a person's decision (the revision's docstring).
#
# 0041 adds К2's shadow (the Rust plan, revision 4): thirteen `*_rust` tables
# beside the landing tables and the journal the Rust worker replays into them
# (`meta.k2_journal`, `meta.k2_payloads`). No image before it names any of
# them, so an image-only rollback below it needs only `alembic downgrade
# 0040_promotion_source_sms_auto` with the 0041 migrate image, which drops
# them.
#
# 0042 is К2 step 4: `meta.k2_journal.live` and `.claimed_at`, a batch Python
# hands to the Rust worker to write live (`core/k2_executor.py`), and the
# worker's grants on the live landing tables. An image before it journals no
# live batch and never reads either column, so an image-only rollback below it
# needs `alembic downgrade 0041_k2_shadow` with the 0042 migrate image, which
# drops the columns and revokes the grants — after every `executor:k2:*`
# switch is set back to `python`.
#
# 0043 is the ad spend imported from Meta (the owner's choice of 2026-12-02,
# «Импорт из Meta»): `app.ad_accounts`, `app.ad_spend_daily` and
# `bronze.nbu_rates`. The shape of 0036 to 0039: an image-only rollback below
# it needs `alembic downgrade 0042_k2_live` (or further) with the 0043
# migrate image first; the downgrade moves the stamp and keeps the tables,
# which an older image never names.
#
# 0044 is К2 step 4 for chain 6, the catalogue written live by the Rust
# worker: two SECURITY DEFINER functions that keep the chain's record of its
# write instants (`meta.k2_catalogue_record_open`/`_close`, Python's own
# statements, callable by the worker alone) and the worker's grants on the
# catalogue's history, `app.catalogue_versions`. No Python statement calls
# the functions, so an image-only rollback below it needs `alembic downgrade
# 0043_ad_spend` with the 0044 migrate image, which drops them and revokes
# the grants — after `executor:k2:categories` and `executor:k2:products` are
# set back to `python`.
#
# 0045 is the goods the shop no longer buys (the owner's choice of
# 2026-12-07, «Кнопкой на странице»): `app.purchase_stops`, written by
# `core/purchase_stops.py`, its first rows the owner's decisions of that day.
# The shape of 0043: an image-only rollback below it needs `alembic downgrade
# 0044_k2_catalogue_live` with the 0045 migrate image first; the downgrade
# moves the stamp and keeps the table, which an older image never names.
#
# 0046 is the bank statement KeyCRM holds (the owner's yes of 2026-12-08):
# `bronze.bank_transactions`, written by the hourly `bank_statement_sync`
# (`core/bank_statement.py`). The shape of 0045: an image-only rollback below
# it needs `alembic downgrade 0045_purchase_stops` with the 0046 migrate image
# first; the downgrade moves the stamp and keeps the table, which an older
# image never names.
#
# 0047 is KeyCRM's payment journal, the entries no order carries (the
# owner's «делаем робота» of 2026-12-08): `bronze.finance_payments`, written by
# the nightly `finance_journal_sync` (`core/finance_journal.py`) through the
# robot's session (`core/keycrm_cabinet.py`). The shape of 0046: an
# image-only rollback below it needs `alembic downgrade 0046_bank_transactions`
# with the 0047 migrate image first; the downgrade moves the stamp and keeps
# the table, which an older image never names.
#
# 0048 is KeyCRM's stock movements other than sales, with their positions
# (the owner's «Склад» of 2026-12-11): `bronze.goods_movements` and
# `bronze.goods_movement_lines`, written by the nightly `goods_movements_sync`
# (`core/goods_movements.py`) through the same robot. The shape of 0047: an
# image-only rollback below it needs `alembic downgrade 0047_finance_payments`
# with the 0048 migrate image first; the downgrade moves the stamp and keeps
# the tables, which an older image never names.
#
# 0049 is К3's shadow (the Rust plan, revision 4, step 3): five `*_rust`
# tables beside the ones `pg_warehouse_derive` writes — Silver, Gold, the UTM
# verdicts, the derivation's journal and the verdict log — and the Rust
# worker's grants on them. No image before it names any of them, so an
# image-only rollback below it needs only `alembic downgrade
# 0048_goods_movements` with the 0049 migrate image, which drops them.
#
# 0050 is the stock by warehouse (the owner, 2026-12-23: the offline store's
# stock read as the warehouse's): `bronze.offer_warehouse_stocks` and its daily
# history, written by the stock step (`core/warehouse_stocks.py`). The shape of
# 0045: an image-only rollback below it needs `alembic downgrade
# 0049_k3_shadow` with the 0050 migrate image first; the downgrade moves the
# stamp and keeps the tables, which an older image never names.
#
# 0051 drops К2's shadow (0041): the thirteen `*_rust` tables beside the
# landings, their state rows and the seed's record. Nothing has fed them since
# the Rust worker writes every landing. The journal stays. An image-only
# rollback below it needs `alembic downgrade 0050_warehouse_stocks` with the
# 0051 migrate image first; the downgrade makes the tables again, empty, and an
# older image's replay and nightly judge stand down on them until they are
# seeded.
REQUIRED_REVISION = "0051_k2_shadow_drop"

_pool: Optional[Any] = None
_pool_lock = asyncio.Lock()


class SchemaVersionError(RuntimeError):
    """The database is not at the revision this code was written against."""


def dsn() -> str:
    """The configured DSN, or a clear failure.

    Raises rather than defaulting to localhost: guessing a database is how you
    migrate the wrong one.
    """
    value = os.getenv(DSN_ENV, "").strip()
    if not value:
        raise RuntimeError(
            f"{DSN_ENV} is not set — refusing to guess a database. "
            f"Expected postgresql://ks_app:...@postgres:5432/ks"
        )
    return value


async def get_pool(**kwargs: Any):
    """The connection pool, created on first use.

    Coroutine-safe: the double-check under a lock is the same shape
    `get_store()` uses, and for the same reason — two concurrent first calls
    would otherwise each build a pool and one would be dropped on the floor
    still holding its connections.
    """
    global _pool
    if _pool is not None:
        return _pool
    async with _pool_lock:
        if _pool is None:
            import asyncpg

            _pool = await asyncpg.create_pool(
                dsn=dsn(),
                # Small on purpose: `max_connections=40` on a 512 MB server
                # shared with a second application and pg_receivewal's slot.
                min_size=int(os.getenv("KS_PG_POOL_MIN", "1")),
                max_size=int(os.getenv("KS_PG_POOL_MAX", "5")),
                command_timeout=float(os.getenv("KS_PG_TIMEOUT", "30")),
                **kwargs,
            )
            logger.info("Postgres pool opened")
    return _pool


async def close_pool() -> None:
    """Close the pool if one was ever opened. Safe to call when none was."""
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None
        logger.info("Postgres pool closed")


async def current_revision(conn=None, *, strict: bool = False) -> Optional[str]:
    """The revision Alembic has recorded, or None if it has never run.

    None and "a revision we do not recognise" are different answers and are
    kept apart: the first means nobody has migrated this database, the second
    means somebody migrated it to something else.

    By default None also stands for a read that failed — any exception from
    the SELECT. `strict=True` keeps None for the one thing it says, the
    version table absent (or empty), and lets every other failure raise: a
    connection lost in the middle of the read is not a database nobody
    migrated, and a caller that asks again must be able to tell them apart
    (step 13's switch, where after a flip that reading was the way back,
    asked it so until step 14's S14-15 deleted it).
    """
    sql = (
        f"SELECT version_num FROM {VERSION_TABLE_SCHEMA}.{VERSION_TABLE} LIMIT 1"
    )
    if conn is not None:
        return await _fetch_revision(conn, sql, strict)
    pool = await get_pool()
    async with pool.acquire() as acquired:
        return await _fetch_revision(acquired, sql, strict)


async def _fetch_revision(conn, sql: str, strict: bool) -> Optional[str]:
    if not strict:
        try:
            return await conn.fetchval(sql)
        except Exception:
            return None
    import asyncpg

    try:
        return await conn.fetchval(sql)
    except (asyncpg.UndefinedTableError, asyncpg.InvalidSchemaNameError):
        return None


async def require_revision(expected: str = REQUIRED_REVISION, conn=None) -> None:
    """Fail closed unless the database is at `expected`.

    Charter rule 11, as a callable. Deliberately raises on *any* mismatch and
    not only on "older": Alembic revisions are opaque strings with no order to
    compare, and a database ahead of this code is as much a reason to stop as
    one behind it — the code is about to read columns whose meaning it does not
    know.
    """
    found = await current_revision(conn)
    if found == expected:
        return
    if found is None:
        raise SchemaVersionError(
            f"{VERSION_TABLE_SCHEMA}.{VERSION_TABLE} is absent or empty: this "
            f"database has never been migrated. Run `alembic upgrade head`."
        )
    raise SchemaVersionError(
        f"schema is at {found!r}, this code requires {expected!r}. "
        f"Run `alembic upgrade head`, or deploy the code that matches."
    )
