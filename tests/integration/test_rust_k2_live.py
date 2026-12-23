"""К2 step 4 on a real Postgres and the real worker (`ks-worker k2-live`).

A landing switched to Rust is written live by the worker, through Python's own
writer call, and the live tables, the writer's answer and the derivation's
signal are what Python writes itself: every batch of the expense types', the
managers', the category tree's, the products', the offers' and the stock
levels' harnesses, their skipped rows, refusals and named gaps included — the
worker refuses the last two before writing anything, for Python to write or
refuse. A worker that is down, a chain whose owner rows are missing, a batch
older than Python's wait, or a switch set back leave the batch to Python
(`core/k2_executor.py`, the worker's `k2_live`).

Chain 1 is compared whole, whichever of its landings wrote: the offers and the
levels, which rows the batch stamped, the movements it recorded with their ids
— both runs start the live allocator from one seed — each stamped with its
level's instant and above every stored id, where the allocator stands, and the
six owner rows.

Chain 6 is compared whole: the table, which rows the batch stamped, the
watermark, the chain's record of its write instants (revision 0044's
functions), the owner rows and, for the products, the catalogue's history and
its stamp, with captures on and off and with each refusal of the history's
guard and self-check. Every instant a run stamps is named by what stamped it —
the write, the capture's clock, the capture's stamp — and each must be one
instant: the two runs are two transactions, and those instants are all that
may differ between them.

Chain 3 is compared whole, through the one call every order step makes
(`core.sync_service.land_orders`), with every batch of the orders' harness and
each of its three ways of writing (the minute's, the repairs' forced write and
the 05:15 refresh): the three tables and the rows each batch stamped, the
archive of versions — seeded as the migration's baseline left it, one order's a
status behind and one order without — the deleted expenses kept and their
stamp, the tables' watermarks, the owner rows, the derivation's signal and the
writer's whole answer. Every instant a run stamps is named by its rank: a batch
the worker writes is one transaction, and one Python writes order by order is
the same transactions on both sides. Since К2 step 5 the worker writes every
batch Python writes, an order Python's parse, judgement or Postgres refuses
answered refused alone, in Python's words where they are not CPython's; an
order holding a value the port does not read is refused alone and the rest
compared with Python's write of the rest. A gap not one order's and a batch
Python's write raises on are Python's.

Chain 4 is compared whole, through the buyers step itself
(`SyncService.sync_missing_buyers`, KeyCRM's answers the file's), with every
batch of the buyers' harness: the buyers and their contacts with the rows each
batch stamped, named by rank — a portion, or one buyer written again, is a
transaction on both sides — the verdicts in `app.buyer_gender`, the owner rows,
the state rows, the derivation's signal, the ids skipped, and the step's count,
record and watermark. The verdicts are seeded as earlier syncs left them: one
decided from a name its buyer no longer holds, a human's, one of older rules
and one equal to what the rules decide. The worker decides its verdicts with
the classifier's Rust copy and stamps them with its own clock, once a batch, as
Python does with its own: that instant is the one thing the two sides may
differ in, and each must be one. Postgres refusing a value of a portion, and
refusing the verdicts — marked stale on both sides — are made to happen by a
trigger.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import subprocess
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Set, Tuple
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from tests import migration_replay as replay
from tests.integration import test_rust_k2_buyers as customers
from tests.integration import test_rust_k2_categories as tree
from tests.integration import test_rust_k2_expense_types as dictionary
from tests.integration import test_rust_k2_managers as staff
from tests.integration import test_rust_k2_offers as variants
from tests.integration import test_rust_k2_orders as sales
from tests.integration import test_rust_k2_products as catalogue
from tests.integration import test_rust_k2_stocks as stockroom

DSN = os.getenv("KS_PG_DSN")
pytestmark = [
    pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not os.getenv("KS_RUST_WORKER_BIN"),
        reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it",
    ),
]

WORKER = "ks_rust_worker"
LANDING = "expense-types"
LIVE = dictionary.LIVE
OWNER = dictionary.OWNER


# Chain 6: its two landings, its owner rows in `CHAIN_TABLES`' order, the
# catalogue's history and the history's stamp.
CHAIN6 = (tree, catalogue)
CATALOGUE_OWNERS = ("owner:bronze.products", "owner:bronze.categories")
VERSIONS = "app.catalogue_versions"
CAPTURE_ROW = "capture.app.catalogue_versions"
CAPTURES = "KS_ANALYTICS_CAPTURES"
# The full write before the seeded one, which carried row 900 last: a batch
# that leaves 900 out again retires it, and the history tombstones it.
OLDER_AT = datetime(2000, 12, 31, tzinfo=timezone.utc)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
# Every seed is from 2000 or 2001: any instant after this one a run stamped.
FRESH = datetime(2020, 1, 1, tzinfo=timezone.utc)

# Chain 1: its two landings, and its six owner rows in `CHAIN_TABLES`' order,
# which each of Python's two writes claims whole.
CHAIN1 = (variants, stockroom)
INVENTORY_OWNERS = tuple(variants.CHAIN_KEYS)

# Chain 3: its one landing, its four owner rows in `CHAIN_TABLES`' order, the
# archive of versions, the deleted expenses kept, and the state rows a batch
# stamps: the three tables', the capture's, and the derivation signal's, which
# only a dropped mark writes.
ORDERS = "orders"
ORDERS_OWNERS = ("owner:bronze.orders", "owner:bronze.order_products",
                 "owner:bronze.expenses", "owner:app.order_backfill_misses")
ORDER_VERSIONS = "app.order_versions"
DELETIONS = "app.expense_deletions"
DELETIONS_ROW = "capture.app.expense_deletions"
SIGNAL_ROW = "meta.derivation_signal"
ORDER_STATES = (sales.LIVE, sales.LIVE_LINES, sales.LIVE_EXPENSES, DELETIONS_ROW, SIGNAL_ROW)
ORDERS_SEEDED_AT = datetime(2001, 1, 1, tzinfo=timezone.utc)

# Chain 4: its one landing, its three owner rows, the verdicts' table, and the
# state rows nothing of it may stamp but a dropped mark: the two tables' rows
# are the mirror's, never the chain's.
BUYERS = "buyers"
BUYERS_OWNERS = tuple(customers.OWNERS)
VERDICTS = customers.VERDICTS
BUYER_STATES = (customers.LIVE, customers.LIVE_CONTACTS, SIGNAL_ROW)
VERDICTS_SEEDED_AT = datetime(2001, 1, 1, tzinfo=timezone.utc)
# What a test makes Postgres refuse with: one function, a trigger per table.
REFUSING = "app.k2_live_test_refuses"


@dataclass(frozen=True)
class Case:
    """A landing the worker writes live, and its harness."""
    landing: str
    harness: Any
    owners: Tuple[str, ...]

    async def rows(self, pool) -> Any:
        if self.harness is dictionary:
            return await dictionary._rows(pool, dictionary.LIVE)
        if self.harness in CHAIN6:
            return await _chain6(pool, self.harness)
        if self.harness in CHAIN1:
            return await _chain1(pool)
        return (await staff._managers(pool, staff.LIVE),
                await staff._intervals(pool, staff.LIVE_CLASSIFICATIONS))

    async def stamps(self, pool) -> int:
        if self.harness is dictionary:
            return (await dictionary._touched(pool, dictionary.LIVE))[1]
        if self.harness in CHAIN6 or self.harness in CHAIN1:
            return (await self.harness._touched(pool, self.harness.LIVE))[1]
        return (await staff._touched(pool, staff.LIVE, staff.LIVE_CLASSIFICATIONS))[2]


CASES = (
    Case("expense-types", dictionary, (dictionary.OWNER,)),
    Case("managers", staff, tuple(staff.OWNERS)),
    Case("categories", tree, CATALOGUE_OWNERS),
    Case("products", catalogue, CATALOGUE_OWNERS),
    Case("offers", variants, INVENTORY_OWNERS),
    Case("stocks", stockroom, INVENTORY_OWNERS),
)
CATEGORIES, PRODUCTS, OFFERS, STOCKS = CASES[2], CASES[3], CASES[4], CASES[5]


def _us(at: datetime) -> int:
    """An instant as the chain's record keeps it: microseconds since the epoch."""
    return (at - EPOCH) // timedelta(microseconds=1)


def _seeded_at(harness) -> datetime:
    return datetime.fromisoformat(harness.SEEDED_AT.replace("+00", "+00:00"))


async def _seed_chain6(pool, harness) -> None:
    """Chain 6 as two earlier full writes left it: the seeded one, at the
    seeded rows' instant, carried every row but 900, which the one before it
    carried last. The watermark and the record say so, and the products'
    history holds every seeded product as it stands, live."""
    table, seeded_at = harness.LIVE, _seeded_at(harness)
    async with pool.acquire() as conn:
        await conn.execute(f"UPDATE {table} SET mirrored_at = $1 WHERE id = 900", OLDER_AT)
        await conn.execute(
            "INSERT INTO meta.mirror_state (table_name, last_attempted_at, last_ok_at, "
            "failures_since_ok, last_rows) VALUES ($1, $2, $2, 0, $3)",
            table, seeded_at, len(harness.SEEDED) - 1)
        await conn.execute(
            "INSERT INTO meta.chain_watermarks (key, value, updated_at) VALUES ($1, $2, $3)",
            f"writes:{table}",
            json.dumps({"stamps": [_us(OLDER_AT), _us(seeded_at)], "previous": _us(OLDER_AT)}),
            seeded_at)
        if harness is catalogue:
            from core import pg_catalogue_write as chain

            await conn.execute(f"DELETE FROM {VERSIONS}")
            await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1",
                               CAPTURE_ROW)
            await conn.execute(
                f"INSERT INTO {VERSIONS} (product_id, known_from, name, brand, category_id, "
                f"row_hash, is_deleted) SELECT p.id, $1, p.name, p.brand, p.category_id, "
                f"{chain._row_hash('p')}, false FROM {table} p", seeded_at)


async def _chain6(pool, harness) -> Dict[str, Any]:
    """Chain 6 as a batch leaves it, every instant this run stamped named by
    what stamped it, and each of those one instant."""
    table = harness.LIVE
    seen: Dict[str, Set[datetime]] = {}

    def named(at: Optional[datetime], label: str) -> Any:
        if at is None or at < FRESH:
            return at
        seen.setdefault(label, set()).add(at)
        return label

    def stamp(us: Optional[int]) -> Any:
        return None if us is None else named(EPOCH + timedelta(microseconds=us), "<write>")

    async with pool.acquire() as conn:
        stamped = [(r["id"], named(r["mirrored_at"], "<write>")) for r in await conn.fetch(
            f"SELECT id, mirrored_at FROM {table} ORDER BY id")]
        state = await conn.fetchrow(
            "SELECT last_attempted_at, last_ok_at, failures_since_ok, last_error, last_rows "
            "FROM meta.mirror_state WHERE table_name = $1", table)
        record = await conn.fetchrow(
            "SELECT value, updated_at FROM meta.chain_watermarks WHERE key = $1",
            f"writes:{table}")
        owners = [tuple(r) for r in await conn.fetch(
            "SELECT key, value FROM meta.chain_watermarks WHERE key = ANY($1::text[]) "
            "ORDER BY key", list(CATALOGUE_OWNERS))]
        history = capture = None
        if harness is catalogue:
            history = [
                (r["product_id"], named(r["known_from"], "<capture clock>"), r["name"],
                 r["brand"], r["category_id"], r["row_hash"], r["is_deleted"])
                for r in await conn.fetch(
                    f"SELECT product_id, known_from, name, brand, category_id, row_hash, "
                    f"is_deleted FROM {VERSIONS} ORDER BY product_id, known_from, id")]
            row = await conn.fetchrow(
                "SELECT last_attempted_at, last_ok_at, failures_since_ok, last_error, "
                "last_rows FROM meta.mirror_state WHERE table_name = $1", CAPTURE_ROW)
            capture = None if row is None else (
                named(row["last_attempted_at"], "<capture>"), named(row["last_ok_at"], "<capture>"),
                row["failures_since_ok"], row["last_error"], row["last_rows"])
    watermark = None if state is None else (
        named(state["last_attempted_at"], "<write>"), named(state["last_ok_at"], "<write>"),
        state["failures_since_ok"], state["last_error"], state["last_rows"])
    kept = None
    if record is not None:
        kept = {"updated_at": named(record["updated_at"], "<write>")}
        try:
            doc = json.loads(record["value"])
        except ValueError:
            kept["unreadable"] = record["value"]
        else:
            kept["stamps"] = [stamp(us) for us in doc["stamps"]]
            kept["previous"] = stamp(doc["previous"])
    for label, instants in seen.items():
        assert len(instants) == 1, f"{table}: {label} is {len(instants)} instants"
    return {"rows": await harness._rows(pool, table), "stamped": stamped,
            "watermark": watermark, "record": kept, "owners": owners,
            "history": history, "capture": capture}


def _comparable(rows: List[Tuple[Any, ...]]) -> List[Tuple[Any, ...]]:
    """Rows whose NaN compares equal to NaN. The stocks harness's named gap
    stores a text price "NaN", and `Decimal('NaN') == Decimal('NaN')` is
    False, so two identical tables would read as different."""
    return [tuple("NaN" if isinstance(value, Decimal) and value.is_nan() else value
                  for value in row) for row in rows]


async def _chain1(pool) -> Dict[str, Any]:
    """Chain 1 as a batch leaves it, both landings' tables whichever wrote:
    the offers and the levels with the rows the batch stamped, the movements
    it recorded with their ids (each run starts the live allocator from one
    seed, `_seed`), how many of those are not stamped with their level's
    instant or lie at or below a stored id, where the allocator stands, and
    the owner rows."""
    async with pool.acquire() as conn:
        moved = [tuple(r) for r in await conn.fetch(
            f"SELECT id, {stockroom.MOVE_COLUMNS} FROM {stockroom.LIVE_MOVES} "
            f"WHERE recorded_at > TIMESTAMPTZ '{stockroom.SEEDED_AT}' ORDER BY id")]
        allocator = tuple(await conn.fetchrow(
            f"SELECT last_value, is_called FROM {stockroom.LIVE_SEQUENCE}"))
        owners = [tuple(r) for r in await conn.fetch(
            "SELECT key, value FROM meta.chain_watermarks WHERE key = ANY($1::text[]) "
            "ORDER BY key", list(INVENTORY_OWNERS))]
    return {"offers": await variants._rows(pool, variants.LIVE),
            "offers stamped": (await variants._touched(pool, variants.LIVE))[0],
            "levels": _comparable(await stockroom._levels(pool, stockroom.LIVE)),
            "levels stamped": (await stockroom._touched(pool, stockroom.LIVE))[0],
            "movements": moved,
            "astray": await stockroom._astray(pool, stockroom.LIVE, stockroom.LIVE_MOVES),
            "allocator": allocator, "owners": owners}


async def _forget_history(pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute(f"DELETE FROM {VERSIONS}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", CAPTURE_ROW)


def _grants() -> List[str]:
    """What production's revisions grant the worker's login; the harness
    makes the login after migrating, so the revisions granted nothing here."""
    shadow = replay.load(replay.VERSIONS / "0041_k2_shadow.py")
    live = replay.load(replay.VERSIONS / "0042_k2_live.py")
    catalogue_live = replay.load(replay.VERSIONS / "0044_k2_catalogue_live.py")
    return [*shadow.JOURNAL_GRANTS, *live.LIVE_GRANTS, *catalogue_live.WORKER_GRANTS]


def _start_worker(extra: Optional[Dict[str, str]] = None) -> subprocess.Popen:
    env = {**os.environ, **(extra or {})}
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    return subprocess.Popen([os.environ["KS_RUST_WORKER_BIN"], "k2-live"], env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)


def _stop(worker: subprocess.Popen) -> str:
    if worker.poll() is None:
        worker.terminate()
    try:
        _, err = worker.communicate(timeout=15)
    except subprocess.TimeoutExpired:
        worker.kill()
        _, err = worker.communicate()
    return err or ""


async def _switch(pool, value: str, landing: str = LANDING) -> None:
    from core import job_lease, k2_executor

    async with pool.acquire() as conn:
        await conn.execute(job_lease.WRITE_SWITCH_SQL, k2_executor.switch_key(landing), value)


async def _seed(pool, *, owned: bool = True, case: Case = CASES[0]) -> None:
    await case.harness._seed(pool)
    if owned:
        async with pool.acquire() as conn:
            await conn.executemany(
                "INSERT INTO meta.chain_watermarks (key, value, updated_at) "
                "VALUES ($1, '2001-01-01T00:00:00+00:00', now()) ON CONFLICT (key) DO NOTHING",
                [(owner,) for owner in case.owners])
    if case.harness in CHAIN6:
        await _seed_chain6(pool, case.harness)
    if case.harness in CHAIN1:
        # Both runs draw from one allocator, behind the seeded movement's id,
        # so the floor is what puts every new id above it, and each run's ids
        # are the other's.
        async with pool.acquire() as conn:
            await conn.execute(f"SELECT setval('{stockroom.LIVE_SEQUENCE}', 1, false)")


async def _signal(pool) -> Optional[int]:
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT requested FROM meta.derivation_signal WHERE layer = 'warehouse'")


async def _last_live(pool) -> Optional[Dict[str, Any]]:
    """The last live row: its answer without the marks Python puts on a batch
    it leaves with the worker (step 5b), which are under `marks`."""
    from core import k2_executor

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, answer, claimed_at IS NOT NULL AS claimed, "
            "replayed_at IS NOT NULL AS answered FROM meta.k2_journal "
            "WHERE live ORDER BY id DESC LIMIT 1")
    if row is None:
        return None
    answer = row["answer"]
    answer = json.loads(answer) if isinstance(answer, str) else answer
    marks = {key: answer.pop(key) for key in (k2_executor.WAITS, k2_executor.LEFT)
             if isinstance(answer, dict) and key in answer}
    return {"id": row["id"], "claimed": row["claimed"], "answered": row["answered"],
            "answer": answer, "marks": marks}


def _waits(landing: str) -> Dict[str, Any]:
    """The marks a batch carries once written: `waits` on a landing the
    worker writes alone (step 5b), none on one Python takes back."""
    from core import k2_executor

    return {} if landing in k2_executor.TAKES_BACK else {k2_executor.WAITS: "worker"}


# What a snapshot holds besides the data: state rows a refusal may stamp,
# and how many instants were named.
_NOT_DATA = ("watermark", "capture", "states", "instants")


def _data(snapshot: Any) -> Any:
    if isinstance(snapshot, dict):
        return {key: value for key, value in snapshot.items() if key not in _NOT_DATA}
    return snapshot


def _refused_alone(state: Dict[str, Any], handed: Dict[str, Any], label: str) -> None:
    """Step 5b: a batch the worker refuses is nobody's write. The write call
    raised `BatchRefused`, and the refusal was raised as an alert."""
    from core import k2_executor

    assert str(handed.get("error", "")).startswith("BatchRefused"), (label, handed)
    raised = state["alerts"].await_args
    assert raised is not None, f"{label}: the refusal was not raised"
    assert raised.kwargs["conditions"] == [k2_executor.REFUSED_CONDITION], raised


_NOW = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?[+-]\d{2}(?::?\d{2})?")


def _answered(result: Dict[str, Any]) -> Dict[str, Any]:
    """The writer's result with the moment a refused row would have been
    written taken out: Postgres quotes the failing row, `now()` included,
    and the two runs are two transactions."""
    if isinstance(result.get("error"), str):
        return {**result, "error": _NOW.sub("<now>", result["error"])}
    return result


async def _forget_live(pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM meta.k2_journal WHERE live")


@pytest_asyncio.fixture
async def live(monkeypatch):
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=4)
    async with pool.acquire() as conn:
        await conn.execute(dictionary.SHADOW_DDL)
        for ddl in staff.SHADOW_DDL:
            await conn.execute(ddl)
        # The harnesses' seeds lay their rows into the shadows too.
        for harness in CHAIN6:
            await conn.execute(harness.SHADOW_DDL)
        for ddl in (variants.SHADOW_DDL, *stockroom.SHADOW_DDL, *sales.SHADOW_DDL,
                    *customers.SHADOW_DDL):
            await conn.execute(ddl)
        if await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            # The orders' harness's grants carry the bronze schema's USAGE.
            for grant in (*_grants(), *sales.SHADOW_GRANTS):
                await conn.execute(grant)
    from core import k2_executor

    monkeypatch.setattr(k2_executor, "LIVE_LANDINGS",
                        tuple(c.landing for c in CASES) + (ORDERS, BUYERS))
    monkeypatch.setattr(k2_executor, "_down_until", 0.0)
    monkeypatch.setattr(k2_executor, "_seen_waiting", set())
    await _forget_live(pool)
    await _forget_refusals(pool)
    worker = _start_worker()
    alerts = AsyncMock(return_value=1)
    state = {"worker": worker, "alerts": alerts}
    try:
        with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
                patch("core.pg.require_revision", new=AsyncMock()), \
                patch("core.alerting.raise_alert", new=alerts), \
                patch("core.alerting.resolve_group", new=AsyncMock(return_value=0)):
            yield pool, state
    finally:
        err = _stop(state["worker"])
        # Before any clean: a refusing trigger left behind would refuse it.
        await _forget_refusals(pool)
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])",
                               [k2_executor.switch_key(c.landing) for c in CASES]
                               + [k2_executor.switch_key(ORDERS),
                                  k2_executor.switch_key(BUYERS)])
            await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1",
                               k2_executor.STATE)
            await conn.execute(f"DELETE FROM {DELETIONS}")
            await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
                               [DELETIONS_ROW, SIGNAL_ROW])
        await _forget_live(pool)
        # The buyers' clean takes the verdicts and the chain's owner rows too.
        await customers._clean(pool)
        # The orders' clean takes the archive and the chain's owner rows too.
        await sales._clean(pool)
        await dictionary._clean(pool)
        await staff._clean(pool)
        for harness in CHAIN6:
            await harness._clean(pool)
        # The levels' clean takes the offers and the movements with it.
        await stockroom._clean(pool)
        await _forget_history(pool)
        await pool.close()
        assert "panicked" not in err, err[-4000:]


BATCHES = [(case, label, text, expected)
           for case in CASES for label, text, expected in case.harness.BATCHES]

# The harnesses' named gaps the journal closes: none since К2 step 5a, when
# the port read `-0` as Python does. NaN and a lone surrogate arrive as they
# were, and are refused.
JOURNAL_CLOSES: Set[Tuple[str, str]] = set()


def test_the_gaps_the_journal_closes_are_the_harnesses():
    """Kills: a renamed gap whose batch would then be held to the refusal."""
    assert JOURNAL_CLOSES <= {(case.landing, label) for case, label, _, _ in BATCHES}


@pytest.mark.asyncio
@pytest.mark.parametrize("case, label, text, expected", BATCHES,
                         ids=[f"{b[0].landing}: {b[1]}" for b in BATCHES])
async def test_the_worker_writes_live_what_python_writes(live, tmp_path, case, label, text,
                                                         expected):
    pool, state = live
    from core import k2_executor

    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")

    await _seed(pool, case=case)
    await _switch(pool, "python", case.landing)
    before = await _signal(pool)
    python = await case.harness._python(path)
    by_python = await case.rows(pool)
    python_marks = (await _signal(pool) or 0) - (before or 0)
    assert await _last_live(pool) is None, f"{label}: not switched, yet handed over"

    await _seed(pool, case=case)
    await _switch(pool, "rust", case.landing)
    seeded = await case.rows(pool)
    before = await _signal(pool)
    handed = await case.harness._python(path)
    by_rust = await case.rows(pool)
    rust_marks = (await _signal(pool) or 0) - (before or 0)
    entry = await _last_live(pool)

    written = expected in ("writes", "skips") or (case.landing, label) in JOURNAL_CLOSES
    if written or text == "[]" or case.landing in k2_executor.TAKES_BACK:
        assert _answered(handed) == _answered(python), (
            f"{label}: the writer answered otherwise through the worker")
        assert by_rust == by_python, f"{label}: the live tables differ"
        assert rust_marks == python_marks, f"{label}: the derivation's signal differs"
    if text == "[]":
        assert entry is None, "an empty batch is answered before any hand-over"
        return
    assert entry is not None and entry["claimed"], f"{label}: the worker never took it"
    if written:
        assert "refused" not in entry["answer"], entry
        assert entry["answer"] == {case.harness.ANSWER: python["written"]}
        assert entry["marks"] == _waits(case.landing), entry
        assert await case.stamps(pool) <= 1, "a batch is one transaction"
        return
    # Refused by Python too, or one of the named gaps Python writes: either
    # way the worker wrote nothing. Python writes it for a landing it still
    # takes back; for any other nobody does (step 5b).
    assert entry["answer"]["reason"] == "write", entry
    if case.landing not in k2_executor.TAKES_BACK:
        _refused_alone(state, handed, label)
        assert _data(by_rust) == _data(seeded), f"{label}: written by somebody"
        assert rust_marks == 0, f"{label}: the derivation marked for nothing written"


@pytest.mark.asyncio
async def test_a_chain_without_its_owner_rows_is_left_to_python_which_claims_them(live):
    pool, _ = live
    await _seed(pool, owned=False)
    await _switch(pool, "rust")
    from core.store import AnalyticsStore

    assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Нова"}]) == 1
    entry = await _last_live(pool)
    assert entry is not None and entry["answer"]["reason"] == "owner", entry
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT count(*) FROM meta.chain_watermarks WHERE key = $1", OWNER) == 1
        assert await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1") == "Нова"


@pytest.mark.asyncio
async def test_a_worker_that_is_down_costs_the_wait_and_python_writes(live, monkeypatch):
    """The reserve's protocol (`k2_executor.TAKES_BACK`). No landing has been
    in it since categories and expense types wrote live on 2026-12-13, and its
    code stays until step 5c, so expense types stand in for a landing in it."""
    pool, state = live
    from core import k2_executor
    from core.store import AnalyticsStore

    _stop(state["worker"])
    monkeypatch.setattr(k2_executor, "TAKES_BACK", (LANDING,))
    monkeypatch.setattr(k2_executor, "WAIT_S", 1.0)
    await _seed(pool)
    await _switch(pool, "rust")

    assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Нова"}]) == 1
    entry = await _last_live(pool)
    assert entry is not None and not entry["claimed"]
    assert entry["answer"].get("fallback") == "python", entry
    async with pool.acquire() as conn:
        assert await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1") == "Нова"
        failures = await conn.fetchval(
            "SELECT failures_since_ok FROM meta.mirror_state WHERE table_name = $1",
            k2_executor.STATE)
    assert failures == 1
    # Taken for down: the next batch is Python's without a wait or a row.
    assert await AnalyticsStore().upsert_expense_types([{"id": 2, "name": "Друга"}]) == 1
    assert (await _last_live(pool))["id"] == entry["id"]

    # The worker back never writes the batch Python took back.
    state["worker"] = _start_worker()
    await asyncio.sleep(6)
    after = await _last_live(pool)
    assert after["answer"] == entry["answer"] and not after["claimed"]


@pytest.mark.asyncio
async def test_a_database_at_another_revision_is_waited_out_never_refused(live, monkeypatch):
    """Steps 5a and 5b: while `meta.alembic_version` is not the worker's
    build's, as between a deploy's migration and the worker's new image, the
    worker claims nothing and the batch is left with it; with the revision
    back, the worker writes it, however late, and the next batch too. Kills:
    a worker that answers `revision` (a refusal, which nobody writes since
    5b), or claims a batch it then cannot answer as its build was proven to."""
    pool, _ = live
    from core import k2_executor
    from core.store import AnalyticsStore

    monkeypatch.setattr(k2_executor, "WAIT_S", 2.0)
    await _seed(pool)
    await _switch(pool, "rust")
    async with pool.acquire() as conn:
        revision = await conn.fetchval("SELECT version_num FROM meta.alembic_version")
        await conn.execute("UPDATE meta.alembic_version SET version_num = $1",
                           "0000_not_this_build")
    try:
        with pytest.raises(k2_executor.BatchWaits):
            await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Нова"}])
        entry = await _last_live(pool)
        assert entry is not None and not entry["claimed"] and not entry["answered"], entry
        assert set(entry["marks"]) == {k2_executor.WAITS, k2_executor.LEFT}, entry
    finally:
        async with pool.acquire() as conn:
            await conn.execute("UPDATE meta.alembic_version SET version_num = $1", revision)
    await _wait_answered(pool, entry["id"])
    written = await _last_live(pool)
    assert written is not None and written["id"] == entry["id"] and written["claimed"], written
    assert "refused" not in written["answer"], written
    async with pool.acquire() as conn:
        assert await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1") == "Нова"

    monkeypatch.setattr(k2_executor, "WAIT_S", 30.0)
    assert await AnalyticsStore().upsert_expense_types([{"id": 2, "name": "Друга"}]) == 1
    entry = await _last_live(pool)
    assert entry is not None and entry["claimed"], entry
    assert "refused" not in entry["answer"], entry
    async with pool.acquire() as conn:
        assert await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 2") == "Друга"


@pytest.mark.asyncio
async def test_a_failure_that_passes_is_written_again_by_the_worker_never_refused(live):
    """Step 5a: Postgres answers the worker's write with a deadlock twice;
    the worker writes the batch again, the third time through, and answers
    as the writer would. Kills: a worker that refuses a batch on a failure
    that passes, retries without end, or stamps its own retry mark."""
    pool, _ = live
    from core.store import AnalyticsStore

    await _seed(pool)
    await _switch(pool, "rust")
    async with pool.acquire() as conn:
        await conn.execute("CREATE SEQUENCE IF NOT EXISTS app.k2_live_test_tries")
        await conn.execute("SELECT setval('app.k2_live_test_tries', 1, false)")
        # As its owner: the worker's login may not draw from the sequence.
        await conn.execute(
            "CREATE OR REPLACE FUNCTION app.k2_live_test_deadlocks() RETURNS trigger "
            "LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN "
            "IF nextval('app.k2_live_test_tries') <= 2 THEN "
            "RAISE EXCEPTION 'a deadlock the test made' USING ERRCODE = '40P01'; END IF; "
            "RETURN NEW; END $$")
        await conn.execute(
            f"CREATE TRIGGER k2_live_test_deadlocks BEFORE INSERT ON {LIVE} FOR EACH ROW "
            "EXECUTE FUNCTION app.k2_live_test_deadlocks()")
    try:
        assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Нова"}]) == 1
        entry = await _last_live(pool)
        assert entry is not None and entry["claimed"], entry
        assert entry["answer"] == {"expense_types": 1}, entry
        async with pool.acquire() as conn:
            assert await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1") == "Нова"
            assert await conn.fetchval("SELECT last_value FROM app.k2_live_test_tries") >= 3
    finally:
        async with pool.acquire() as conn:
            await conn.execute(f"DROP TRIGGER IF EXISTS k2_live_test_deadlocks ON {LIVE}")
            await conn.execute("DROP FUNCTION IF EXISTS app.k2_live_test_deadlocks()")
            await conn.execute("DROP SEQUENCE IF EXISTS app.k2_live_test_tries")


@pytest.mark.asyncio
async def test_a_batch_older_than_the_wait_is_never_the_workers(live):
    """Kills: a worker back from a stop writing an old batch over a newer one,
    when the batch was not left with it (no `waits`: one Python took back, or
    journalled before step 5b)."""
    pool, _ = live
    await _seed(pool)
    await _switch(pool, "rust")
    async with pool.acquire() as conn:
        digest = bytes(32)
        await conn.execute("INSERT INTO meta.k2_payloads (sha256, body) VALUES ($1, $2) "
                           "ON CONFLICT DO NOTHING", digest, '{"id": 1, "name": "Стара"}')
        entry = await conn.fetchval(
            "INSERT INTO meta.k2_journal (landing, payloads, live, journalled_at) "
            "VALUES ($1, ARRAY[$2::bytea], TRUE, now() - interval '1 minute') RETURNING id",
            LANDING, digest)
    await asyncio.sleep(6)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT replayed_at, claimed_at FROM meta.k2_journal WHERE id = $1", entry)
        name = await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1")
        await conn.execute("DELETE FROM meta.k2_journal WHERE id = $1", entry)
        await conn.execute("DELETE FROM meta.k2_payloads WHERE sha256 = $1", digest)
    assert row["replayed_at"] is None and row["claimed_at"] is None
    assert name != "Стара"


@pytest.mark.asyncio
async def test_a_switch_set_back_is_pythons_write_again(live):
    pool, _ = live
    from core.store import AnalyticsStore

    await _seed(pool)
    await _switch(pool, "rust")
    assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Нова"}]) == 1
    first = await _last_live(pool)
    assert first is not None and "refused" not in first["answer"]

    await _switch(pool, "python")
    assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Ще новіша"}]) == 1
    assert (await _last_live(pool))["id"] == first["id"], "handed over after the way back"
    async with pool.acquire() as conn:
        assert await conn.fetchval(f"SELECT name FROM {LIVE} WHERE id = 1") == "Ще новіша"


@pytest.mark.asyncio
async def test_the_worker_may_write_no_switch_and_only_its_two_journal_columns(live):
    pool, _ = live
    async with pool.acquire() as conn:
        if not await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            pytest.skip("no worker login here")
        may = await conn.fetchval(
            "SELECT has_table_privilege($1, 'meta.chain_watermarks', 'INSERT') "
            "OR has_table_privilege($1, 'meta.chain_watermarks', 'UPDATE')", WORKER)
        claim = await conn.fetchval(
            "SELECT has_column_privilege($1, 'meta.k2_journal', 'claimed_at', 'UPDATE')",
            WORKER)
        payloads = await conn.fetchval(
            "SELECT has_column_privilege($1, 'meta.k2_journal', 'payloads', 'UPDATE')", WORKER)
    assert not may, "the worker could write an executor: switch"
    assert claim and not payloads


# ─── Chain 6: the record, the owner rows and the catalogue's history ──────────


async def _both(pool, case: Case, text: str, tmp_path, prepare=None):
    """The batch through Python's writer with the switch off, then on, each
    from the same seed and `prepare` after it: each answer and state, and the
    live row of the second."""
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")
    runs = []
    for switch in ("python", "rust"):
        await _seed(pool, case=case)
        if prepare is not None:
            await prepare(pool)
        await _switch(pool, switch, case.landing)
        runs.append((await case.harness._python(path), await case.rows(pool)))
    return runs[0], runs[1], await _last_live(pool)


def _products(*payloads: Dict[str, Any]) -> str:
    return json.dumps(list(payloads), ensure_ascii=False)


@pytest.mark.asyncio
async def test_with_captures_off_neither_side_keeps_the_history(live, tmp_path, monkeypatch):
    """`KS_ANALYTICS_CAPTURES=off`, each side reading its own environment:
    the history stays as seeded and nothing is stamped. Kills: a worker that
    keeps the history whatever the switch says."""
    pool, state = live
    _stop(state["worker"])
    state["worker"] = _start_worker({CAPTURES: "off"})
    monkeypatch.setenv(CAPTURES, "off")
    text = _products({"id": 1, "name": "Нова назва", "price": 2.5}, {"id": 3, "name": "Новий"})

    (python, by_python), (handed, by_rust), entry = await _both(pool, PRODUCTS, text, tmp_path)
    assert handed == python == {"written": 2}
    assert entry is not None and entry["answer"] == {"products": 2}, entry
    assert by_rust == by_python
    assert by_rust["capture"] is None
    seeded_at = _seeded_at(catalogue)
    assert [(v[0], v[1], v[6]) for v in by_rust["history"]] == [
        (1, seeded_at, False), (2, seeded_at, False), (900, seeded_at, False)]


async def _sixty_live_versions_bronze_lacks(pool) -> None:
    """Sixty products the history holds live and `bronze.products` lacks:
    with 900 retired, 61 tombstones of 63 held live, over the guard's 50."""
    from core import pg_catalogue_write as chain

    async with pool.acquire() as conn:
        await conn.execute(
            f"INSERT INTO {VERSIONS} (product_id, known_from, name, brand, category_id, "
            f"row_hash, is_deleted) SELECT v.id, $1, v.name, v.brand, v.category_id, "
            f"{chain._row_hash('v')}, false FROM (SELECT g AS id, 'Gone ' || g AS name, "
            "NULL::text AS brand, NULL::int AS category_id "
            "FROM generate_series(5000, 5059) AS g) v", _seeded_at(catalogue))


async def _a_hash_edited_by_hand(pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute(f"UPDATE {VERSIONS} SET row_hash = row_hash # 1 WHERE product_id = 2")


@pytest.mark.asyncio
@pytest.mark.parametrize("prepare, says", [
    (_sixty_live_versions_bronze_lacks,
     "mass-delete guard: 61 of the 63 products held live would be tombstoned in one run, "
     "over the 50 allowed (e.g. id 900, 5000, 5001, 5002, 5003, 5004, 5005, 5006, 5007, "
     "5008); nothing written."),
    (_a_hash_edited_by_hand, "self-check: 1 latest version(s) whose row_hash is not "),
], ids=["the mass-delete guard", "a hash edited by hand"])
async def test_a_history_python_refuses_is_refused_and_stamped_as_python_stamps_it(
        live, tmp_path, prepare, says):
    """The write lands and answers on both sides; the history writes nothing
    and its stamp counts a refused self-check in Python's words. Kills: a
    worker that keeps a history Python refuses, refuses the write with it, or
    stamps it as a plain failure (the watch tells the two apart)."""
    pool, _ = live
    text = _products({"id": 1, "name": "Нова назва"})

    (python, by_python), (handed, by_rust), entry = await _both(
        pool, PRODUCTS, text, tmp_path, prepare)
    assert handed == python == {"written": 1}
    assert entry is not None and entry["answer"] == {"products": 1}, entry
    assert by_rust == by_python
    attempted, ok_at, failures, error, rows = by_rust["capture"]
    assert (attempted, ok_at, failures, rows) == ("<capture>", None, 1, None)
    assert error.startswith("self_check: CaptureRefused: " + says), error


@pytest.mark.asyncio
async def test_a_record_nobody_can_read_is_refused_and_written_by_nobody(live):
    """Kills: a worker that writes the catalogue over a record it cannot read,
    guessing which instants were the chain's. Since categories left the
    reserve (2026-12-13) the refusal is nobody's write: `BatchRefused`, the
    chain as it was. Python's writer refused the same record the same way."""
    pool, _ = live
    from core import k2_executor
    from core.store import AnalyticsStore

    await _seed(pool, case=CATEGORIES)
    async with pool.acquire() as conn:
        await conn.execute("UPDATE meta.chain_watermarks SET value = 'not a record' "
                           "WHERE key = 'writes:bronze.categories'")
    before = await _chain6(pool, tree)
    await _switch(pool, "rust", "categories")
    with pytest.raises(k2_executor.BatchRefused):
        await AnalyticsStore().upsert_categories([{"id": 1, "name": "Нова"}])
    entry = await _last_live(pool)
    assert entry is not None and entry["answer"]["reason"] == "write", entry
    assert entry["answer"]["refused"].startswith("WriteRecordUnreadable: not JSON"), entry
    assert await _chain6(pool, tree) == before


@pytest.mark.asyncio
async def test_a_catalogue_missing_an_owner_row_is_left_to_python_which_claims_it(live):
    """The worker checks both of the chain's owner rows, as Python's claim
    writes both. Kills: a live write of a chain that has not latched."""
    pool, _ = live
    from core.store import AnalyticsStore

    await _seed(pool, case=CATEGORIES)
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = $1",
                           CATALOGUE_OWNERS[0])
    await _switch(pool, "rust", "categories")
    assert await AnalyticsStore().upsert_categories([{"id": 1, "name": "Нова"}]) == 1
    entry = await _last_live(pool)
    assert entry is not None and entry["answer"]["reason"] == "owner", entry
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT count(*) FROM meta.chain_watermarks WHERE key = ANY($1::text[])",
            list(CATALOGUE_OWNERS)) == 2
        assert await conn.fetchval(f"SELECT name FROM {tree.LIVE} WHERE id = 1") == "Нова"


@pytest.mark.asyncio
async def test_the_worker_reaches_the_chains_watermarks_through_two_functions_alone(live):
    """Revision 0044's functions, as the worker's login and as `ks_readonly`.
    Kills: a function anybody may call (`ks_readonly` would write the
    switches' table through it), one that keeps a record for another key, a
    worker that may write `meta.chain_watermarks` by itself, or one that may
    rewrite the catalogue's history."""
    pool, _ = live
    signatures = ("meta.k2_catalogue_record_open(text)",
                  "meta.k2_catalogue_record_close(text, bigint[], timestamptz)")
    async with pool.acquire() as conn:
        if not await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            pytest.skip("no worker login here")
        for signature in signatures:
            for role, may in ((WORKER, True), ("ks_readonly", False), ("public", False)):
                assert await conn.fetchval(
                    "SELECT has_function_privilege($1, $2, 'EXECUTE')", role, signature
                ) is may, (role, signature)
        history = {right: await conn.fetchval(
            "SELECT has_table_privilege($1, $2, $3)", WORKER, VERSIONS, right)
            for right in ("SELECT", "INSERT", "MAINTAIN", "UPDATE", "DELETE", "TRUNCATE")}
    assert history == {"SELECT": True, "INSERT": True, "MAINTAIN": True,
                       "UPDATE": False, "DELETE": False, "TRUNCATE": False}
    dsn = os.getenv("KS_K2_WORKER_PG_DSN")
    assert dsn, "the harness names the worker's login in KS_K2_WORKER_PG_DSN"
    worker = await asyncpg.connect(dsn)
    try:
        for target in ("bronze.orders", "executor:ch_sync", None):
            with pytest.raises(asyncpg.RaiseError, match="not a catalogue table"):
                await worker.fetchval("SELECT meta.k2_catalogue_record_open($1)", target)
            with pytest.raises(asyncpg.RaiseError, match="not a catalogue table"):
                await worker.execute(
                    "SELECT meta.k2_catalogue_record_close($1, '{}'::bigint[], NULL)", target)
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await worker.execute("INSERT INTO meta.chain_watermarks (key, value) "
                                 "VALUES ('executor:ch_sync', 'rust')")
    finally:
        await worker.close()


# ─── Chain 1: the owner rows, the allocator and the two landings together ────


async def _live_answers(pool) -> List[Tuple[str, Any]]:
    """Every live row's landing and answer, the marks of a batch left with the
    worker (step 5b) taken out, as `_last_live` takes them."""
    from core import k2_executor

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT landing, answer FROM meta.k2_journal WHERE live ORDER BY id")
    answers = []
    for r in rows:
        answer = json.loads(r["answer"]) if isinstance(r["answer"], str) else r["answer"]
        if isinstance(answer, dict):
            answer = {key: value for key, value in answer.items()
                      if key not in (k2_executor.WAITS, k2_executor.LEFT)}
        answers.append((r["landing"], answer))
    return answers


@pytest.mark.asyncio
@pytest.mark.parametrize("case, missing, payloads", [
    (OFFERS, "owner:app.inventory_history", [{"id": 70, "product_id": 7}]),
    (STOCKS, "owner:bronze.offers", [{"id": 1, "quantity": 9}]),
], ids=["offers", "stocks"])
async def test_an_inventory_chain_missing_an_owner_row_is_left_to_python_which_claims_it(
        live, case, missing, payloads):
    """The worker checks all six of the chain's owner rows, as each of
    Python's two writes claims all six, a table the landing never writes
    included. Kills: a live write of a chain that has not latched, or one
    that checks only its own landing's tables."""
    pool, _ = live
    from core.store import AnalyticsStore

    await _seed(pool, case=case)
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = $1", missing)
    await _switch(pool, "rust", case.landing)
    store = AnalyticsStore()
    write = store.upsert_offers if case is OFFERS else store.upsert_stocks
    assert await write(payloads) == 1
    entry = await _last_live(pool)
    assert entry is not None and entry["answer"]["reason"] == "owner", entry
    assert entry["answer"]["refused"].startswith("5 of the owner rows "), entry
    chain = await case.rows(pool)
    assert [key for key, _ in chain["owners"]] == sorted(INVENTORY_OWNERS), (
        "Python's write claims the row the worker found missing")
    if case is OFFERS:
        assert (70, 7, None) in chain["offers"]
    else:
        assert [m[1:4] for m in chain["movements"]] == [(1, 10, "stock_in")]


@pytest.mark.asyncio
async def test_the_movements_take_their_ids_from_the_live_allocator_never_moved_back(
        live, tmp_path):
    """An allocator already ahead of every stored id stays ahead, on both
    sides. Kills: a worker that allocates from the shadow's sequence, puts the
    floor on `MAX(id)` alone, or names its movements itself."""
    pool, _ = live

    async def ahead(pool) -> None:
        async with pool.acquire() as conn:
            await conn.execute(f"SELECT setval('{stockroom.LIVE_SEQUENCE}', 500, true)")

    text = json.dumps([{"id": 1, "quantity": 9}, {"id": 12, "quantity": 2}])
    (python, by_python), (handed, by_rust), entry = await _both(
        pool, STOCKS, text, tmp_path, ahead)
    assert handed == python == {"written": 2}
    assert entry is not None and entry["answer"] == {"stocks": 2}, entry
    assert by_rust == by_python
    assert [(m[0], m[1], m[3]) for m in by_rust["movements"]] == [
        (501, 1, "stock_in"), (502, 12, "initial")]
    assert by_rust["allocator"] == (502, True)


@pytest.mark.asyncio
async def test_a_new_offers_first_movement_names_the_product_the_worker_wrote_for_it(live):
    """One inventory step, both landings switched: the stock levels read the
    offers the worker has just written. Kills: a live stock write that reads
    the offers' shadow, or the offers as they stood before their write."""
    pool, _ = live
    from core.store import AnalyticsStore

    offers = [{"id": 70, "product_id": 7, "sku": "NEW-70"}]
    stocks = [{"id": 70, "quantity": 3, "sku": "NEW-70", "price": 12.5}]
    runs = []
    for switch in ("python", "rust"):
        await _seed(pool, case=STOCKS)
        for landing in ("offers", "stocks"):
            await _switch(pool, switch, landing)
        store = AnalyticsStore()
        runs.append((await store.upsert_offers(offers), await store.upsert_stocks(stocks),
                     await STOCKS.rows(pool)))
    assert runs[1] == runs[0]
    assert runs[1][:2] == (1, 1)
    assert [m[1:4] for m in runs[1][2]["movements"]] == [(70, 7, "initial")]
    assert await _live_answers(pool) == [("offers", {"offers": 1}), ("stocks", {"stocks": 1})]


# ─── Chain 3: the orders, their archive, the deleted expenses and the mark ───


@dataclass(frozen=True)
class _Clock:
    """An instant a run stamped, named by its rank once the run is read."""
    at: datetime


def _ranked(value: Any, names: Dict[datetime, str]) -> Any:
    if isinstance(value, _Clock):
        return names[value.at]
    if isinstance(value, list):
        return [_ranked(v, names) for v in value]
    if isinstance(value, tuple):
        return tuple(_ranked(v, names) for v in value)
    if isinstance(value, dict):
        return {k: _ranked(v, names) for k, v in value.items()}
    return value


async def _seed_orders(pool, *, owned: bool = True) -> None:
    """Chain 3 as an earlier sync left it: the orders' harness's seed, the
    archive as the migration's baseline left it for orders 1, 2 and 3 —
    order 2's a status behind its row, so any write of it archives a change
    — and none for 900, the chain's owner rows, nothing kept of a deletion
    and no stamp of one."""
    await sales._seed(pool)
    async with pool.acquire() as conn:
        await conn.execute(
            f"INSERT INTO {ORDER_VERSIONS} (order_id, captured_at, kind, source_id, status_id, "
            "status_group_id, grand_total, ordered_at, buyer_id, manager_id, manager_comment, "
            "promocode, updated_at) SELECT id, $1, 'baseline', source_id, "
            "CASE WHEN id = 2 THEN status_id + 1 ELSE status_id END, status_group_id, "
            "grand_total, ordered_at, buyer_id, manager_id, manager_comment, promocode, "
            f"updated_at FROM {sales.LIVE} WHERE id IN (1, 2, 3) ORDER BY id", ORDERS_SEEDED_AT)
        await conn.execute(f"DELETE FROM {DELETIONS}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
                           [DELETIONS_ROW, SIGNAL_ROW])
        if owned:
            await conn.executemany(
                "INSERT INTO meta.chain_watermarks (key, value, updated_at) "
                "VALUES ($1, '2001-01-01T00:00:00+00:00', now()) ON CONFLICT (key) DO NOTHING",
                [(owner,) for owner in ORDERS_OWNERS])


async def _chain3(pool) -> Dict[str, Any]:
    """Chain 3 as a batch leaves it: the three tables, the rows each batch
    stamped, the archive, the deleted expenses kept, the state rows and the
    owner rows; every instant a run stamped named by its rank, and how many
    there were."""
    clocks: Set[datetime] = set()

    def clock(at: Optional[datetime]) -> Any:
        if at is None or at < FRESH:
            return at
        clocks.add(at)
        return _Clock(at)

    tables = await sales._tables(pool, sales.LIVE, sales.LIVE_LINES, sales.LIVE_EXPENSES)
    async with pool.acquire() as conn:
        stamped = {}
        for table in (sales.LIVE, sales.LIVE_LINES, sales.LIVE_EXPENSES):
            stamped[table] = [(r["id"], clock(r["mirrored_at"])) for r in await conn.fetch(
                f"SELECT id, mirrored_at FROM {table} ORDER BY id")]
        versions = [
            (r["order_id"], r["kind"], r["source_id"], r["status_id"], r["status_group_id"],
             r["grand_total"], r["ordered_at"], r["buyer_id"], r["manager_id"],
             r["manager_comment"], r["promocode"], r["updated_at"], clock(r["captured_at"]))
            for r in await conn.fetch(
                f"SELECT * FROM {ORDER_VERSIONS} ORDER BY order_id, captured_at, id")]
        kept = [(r["expense_id"], r["order_id"], r["expense_type_id"], r["amount"],
                 clock(r["deleted_at"]))
                for r in await conn.fetch(
                    f"SELECT * FROM {DELETIONS} ORDER BY expense_id, deleted_at")]
        states = {r["table_name"]: (clock(r["last_attempted_at"]), clock(r["last_ok_at"]),
                                    r["failures_since_ok"], r["last_error"], r["last_rows"])
                  for r in await conn.fetch(
                      "SELECT table_name, last_attempted_at, last_ok_at, failures_since_ok, "
                      "last_error, last_rows FROM meta.mirror_state "
                      "WHERE table_name = ANY($1::text[]) ORDER BY table_name",
                      list(ORDER_STATES))}
        owners = [tuple(r) for r in await conn.fetch(
            "SELECT key, value FROM meta.chain_watermarks WHERE key = ANY($1::text[]) "
            "ORDER BY key", list(ORDERS_OWNERS))]
    names = {at: f"<instant {rank}>" for rank, at in enumerate(sorted(clocks))}
    return _ranked({
        "headers": _comparable(tables[0]), "lines": _comparable(tables[1]),
        "expenses": _comparable(tables[2]), "stamped": stamped, "versions": versions,
        "kept": kept, "states": states, "owners": owners, "instants": len(names),
    }, names)


async def _orders(path, flags: Tuple[str, ...]) -> Dict[str, Any]:
    """What the order steps' one write call answers (`land_orders`, where the
    hand-over sits): `UpsertResult` whole, and the expenses in their state."""
    from core.sync_service import land_orders

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        result, expenses = await land_orders(
            payloads, force_update="--force-update" in flags,
            skip_products="--skip-products" in flags)
    except Exception as exc:  # the order step's failure
        return {"error": f"{type(exc).__name__}: {exc}"}
    return {"count": result.count, "changed_ids": list(result.changed_ids),
            "skipped_unchanged": result.skipped_unchanged, "failed": result.failed,
            "deferred_to_full_sync": result.deferred_to_full_sync,
            "refused": [[oid, why] for oid, why in result.refused],
            "unparseable": result.unparseable, "expenses_deleted": result.expenses_deleted,
            "expenses": expenses}


def _as_the_worker_answers(python: Dict[str, Any]) -> Dict[str, Any]:
    """The answer the worker stamps for a batch it wrote: Python's own, under
    the keys `pg_orders_write.result_of_live_answer` reads."""
    return {"orders": python["count"], "changed_ids": python["changed_ids"],
            "skipped_unchanged": python["skipped_unchanged"], "failed": python["failed"],
            "deferred_to_full_sync": python["deferred_to_full_sync"],
            "refused_orders": python["refused"], "unparseable": python["unparseable"],
            "expenses_deleted": python["expenses_deleted"], "expenses": python["expenses"]}


# Batches Postgres refuses a value of, which Python writes order by order,
# and so does the worker since К2 step 5a: the orders that fail alone are
# refused, `Postgres refused: DataError`, and the rest written.
ORDERS_DATA_ERRORS = {
    "an instant past year 9999 is written order by order",
    "an expense instant past year 9999 is written order by order; one under no order is left",
    "reads as Python: an amount past asyncpg's places costs its order alone",
}
# Batches holding a value the port does not read, in one order Python writes:
# since К2 step 5 the worker writes the rest as Python writes it and refuses
# that order alone, counted unparseable. (label: {order: the worker's words})
ORDERS_NARROWED = {
    "gap: discount_data past 2^63": {
        73: "unparseable by this port: discount_data: an integral number of 2^63 or more"},
    "gap: discount_data with two keys that are one, beside an order to write": {
        84: "unparseable by this port: discount_data: two keys that are one without NUL"},
}
ORDER_BATCHES = list(sales.BATCHES)
# Python words a refusal of its parse, or of an order's expense list, in
# CPython's exception text, and the worker in words of its own behind the
# same prefix (`landing/orders/live.rs`): nothing reads past the prefix.
CPYTHON_WORDED = ("unparseable: ", "unparseable expenses: ")


def _worded(refused: List[List[Any]]) -> List[List[Any]]:
    """Each refusal by id and words, CPython's text and the worker's own
    behind the same prefix taken as one."""
    return [[oid, next((p for p in CPYTHON_WORDED if why.startswith(p)), why)]
            for oid, why in refused]


def _compared(result: Dict[str, Any], key: str = "refused") -> Dict[str, Any]:
    if key not in result:
        return result
    return {**result, key: _worded(result[key])}


def _the_workers(label: str, expected: str, python: Dict[str, Any]) -> bool:
    """Whether the worker writes the batch: one Python writes, an order its
    parse, its judgement or Postgres refuses refused alone (К2 step 5), and
    one holding a value the port does not read but in one order."""
    if "error" in python:
        return False
    return expected == sales.WRITES or label in ORDERS_NARROWED


def test_the_orders_batches_named_here_are_the_harnesses():
    """Kills: a renamed batch, whose expectation would then be the default."""
    labels = {label for label, _, _, _ in ORDER_BATCHES}
    assert ORDERS_DATA_ERRORS <= labels
    assert set(ORDERS_NARROWED) <= labels


@pytest.mark.asyncio
@pytest.mark.parametrize("label, text, flags, expected", ORDER_BATCHES,
                         ids=[b[0] for b in ORDER_BATCHES])
async def test_the_worker_writes_the_orders_live_as_python_writes_them(
        live, tmp_path, label, text, flags, expected):
    pool, state = live
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")
    # A batch the worker narrows is compared with Python's write of the rest:
    # the order it cannot read is the one difference, answered as refused.
    narrowed = ORDERS_NARROWED.get(label, {})
    rest = tmp_path / "rest.json"
    if narrowed:
        rest.write_text(json.dumps([p for p in json.loads(text) if p["id"] not in narrowed],
                                   ensure_ascii=False), encoding="utf-8")

    await _seed_orders(pool)
    await _switch(pool, "python", ORDERS)
    before = await _signal(pool)
    python = await _orders(rest if narrowed else path, flags)
    by_python = await _chain3(pool)
    python_marks = (await _signal(pool) or 0) - (before or 0)
    assert await _last_live(pool) is None, f"{label}: not switched, yet handed over"
    if narrowed:
        assert not python["refused"], f"{label}: keep the batch to the one refusal"
        python = {**python, "failed": python["failed"] + len(narrowed),
                  "unparseable": python["unparseable"] + len(narrowed),
                  "refused": [[oid, why] for oid, why in narrowed.items()]}

    await _seed_orders(pool)
    await _switch(pool, "rust", ORDERS)
    seeded = await _chain3(pool)
    before = await _signal(pool)
    handed = await _orders(path, flags)
    by_rust = await _chain3(pool)
    rust_marks = (await _signal(pool) or 0) - (before or 0)
    entry = await _last_live(pool)

    workers = _the_workers(label, expected, python)
    if workers or text == "[]":
        assert _compared(_answered(handed)) == _compared(_answered(python)), (
            f"{label}: the writer answered otherwise through the worker")
        for part, theirs in by_python.items():
            assert by_rust[part] == theirs, f"{label}: {part} differ"
        assert rust_marks == python_marks, f"{label}: the derivation's signal differs"
    if text == "[]":
        assert entry is None, "an empty batch is answered before any hand-over"
        return
    assert entry is not None and entry["claimed"], f"{label}: the worker never took it"
    if workers:
        assert entry["marks"] == _waits(ORDERS), entry
        answered = _as_the_worker_answers(python)
        assert _compared(entry["answer"], "refused_orders") == _compared(
            answered, "refused_orders"), entry
        if label in ORDERS_DATA_ERRORS:
            assert python["refused"], f"{label}: Postgres refused no order"
        else:
            assert by_rust["instants"] <= 1, "a batch is one transaction"
    else:
        # Python's write raises on it, or a gap not one order's: the worker
        # wrote nothing, and since step 5b nobody does.
        assert entry["answer"]["reason"] == "write", entry
        _refused_alone(state, handed, label)
        assert _data(by_rust) == _data(seeded), f"{label}: written by somebody"
        assert rust_marks == 0, f"{label}: the derivation marked for nothing written"


async def _both_orders(pool, batch: List[Dict[str, Any]], *, force_update: bool = False):
    """The batch through the order step's write with the switch off, then
    on, each from the same seed: each answer and chain 3 after it."""
    from core.sync_service import land_orders

    runs = []
    for switch in ("python", "rust"):
        await _seed_orders(pool)
        await _switch(pool, switch, ORDERS)
        result = await land_orders(batch, force_update=force_update)
        runs.append((result, await _chain3(pool)))
    return runs[0], runs[1], await _last_live(pool)


@pytest.mark.asyncio
async def test_a_header_rewritten_as_it_stands_archives_nothing(live):
    """Order 3 forced back over itself: written, stamped and marked, and no
    version, as its latest is its row; order 2 the same, whose latest is a
    status behind, archives a change. Kills: a worker that compares the
    payload with the archive, archives every write, or labels a moved
    header otherwise."""
    pool, _ = live
    same = {"id": 3, "source_id": 2, "status_id": 1, "status_group_id": 4, "grand_total": 70,
            "ordered_at": "2026-01-03T09:00:00Z", "updated_at": "2026-01-05T00:00:00Z",
            "buyer": {"id": 503}, "products": []}
    behind = {"id": 2, "source_id": 1, "status_id": 1, "grand_total": 50,
              "ordered_at": "2026-01-02T09:00:00Z", "promocode": "OLD", "products": []}
    (python, by_python), (handed, by_rust), entry = await _both_orders(
        pool, [same, behind], force_update=True)
    assert handed == python
    assert python[0].changed_ids == [3, 2]
    assert by_rust == by_python
    assert entry is not None and "refused" not in entry["answer"], entry
    fresh = [v for v in by_rust["versions"] if v[1] != "baseline"]
    assert [(v[0], v[1]) for v in fresh] == [(2, "change")]


@pytest.mark.asyncio
async def test_an_orders_chain_missing_an_owner_row_is_left_to_python_which_claims_it(live):
    """The worker checks all four of chain 3's owner rows, as Python's
    transaction claims all four, the misses' ledger included, which this
    landing never writes. Kills: a live write of a chain that has not
    latched, or one that checks only the tables it writes."""
    pool, _ = live
    from core.sync_service import land_orders

    await _seed_orders(pool)
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = $1",
                           "owner:app.order_backfill_misses")
    await _switch(pool, "rust", ORDERS)
    result, _ = await land_orders([sales._order(70)])
    assert result.changed_ids == [70]
    entry = await _last_live(pool)
    assert entry is not None and entry["answer"]["reason"] == "owner", entry
    assert entry["answer"]["refused"].startswith("3 of the owner rows "), entry
    chain = await _chain3(pool)
    assert [key for key, _ in chain["owners"]] == sorted(ORDERS_OWNERS), (
        "Python's write claims the row the worker found missing")
    assert 70 in [row[0] for row in chain["headers"]]


@pytest.mark.asyncio
async def test_an_orders_batch_older_than_the_wait_is_never_the_workers(live):
    """Kills: a worker back from a stop writing an old batch of orders over a
    newer one, when the batch was not left with it (no `waits`: one Python
    took back, or journalled before step 5b)."""
    pool, _ = live
    await _seed_orders(pool)
    await _switch(pool, "rust", ORDERS)
    body = json.dumps(sales._order(1, updated_at="2026-06-01T00:00:00Z", grand_total=1))
    digest = hashlib.sha256(body.encode("utf-8")).digest()
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO meta.k2_payloads (sha256, body) VALUES ($1, $2) "
                           "ON CONFLICT DO NOTHING", digest, body)
        entry = await conn.fetchval(
            "INSERT INTO meta.k2_journal (landing, payloads, live, journalled_at) "
            "VALUES ($1, ARRAY[$2::bytea], TRUE, now() - interval '1 minute') RETURNING id",
            ORDERS, digest)
    before = await _chain3(pool)
    await asyncio.sleep(6)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT replayed_at, claimed_at FROM meta.k2_journal WHERE id = $1", entry)
        await conn.execute("DELETE FROM meta.k2_journal WHERE id = $1", entry)
        await conn.execute("DELETE FROM meta.k2_payloads WHERE sha256 = $1", digest)
    assert row["replayed_at"] is None and row["claimed_at"] is None
    assert await _chain3(pool) == before


@pytest.mark.asyncio
async def test_an_order_python_refuses_costs_that_order_alone_in_pythons_words(live):
    """The worker writes the rest of the batch and answers the order Python
    refuses in Python's words: the step's ledger of refusals, which the
    repairs write into `app.order_backfill_misses`, is the same whoever
    wrote. Kills: a worker that leaves the batch to Python, or words a
    refusal Python words otherwise."""
    pool, _ = live
    from core.store import AnalyticsStore
    from core.sync_service import SyncService

    batch = [sales._order(70), sales._order(71, source_id=None),
             sales._order(72, grand_total=1e10)]
    runs = []
    for switch in ("python", "rust"):
        await _seed_orders(pool)
        await _switch(pool, switch, ORDERS)
        service = SyncService(AnalyticsStore())
        changed: List[int] = []
        counted = await service._upsert_orders_with_expenses(batch, changed_ids_out=changed)
        runs.append((counted, changed, service._last_refused, service._last_refused_ids,
                     service._last_unparseable, await _chain3(pool)))
    assert runs[1] == runs[0]
    assert runs[1][1] == [70]
    assert runs[1][3] == (
        (71, "source_id is NULL"),
        (72, "grand_total=10000000000.0 does not fit NUMERIC(12,2): it must round to under "
             "10^10"))
    entry = await _last_live(pool)
    assert entry is not None and "refused" not in entry["answer"], entry
    assert entry["answer"]["refused_orders"] == [[oid, why] for oid, why in runs[1][3]]


@pytest.mark.asyncio
async def test_a_capture_that_fails_is_stamped_and_the_write_carries_on(live):
    """Postgres refuses the kept deletions on both sides: the expenses are
    deleted and every row written, nothing kept, and the capture's row
    stamped failed, in each side's own words, inside the write's transaction.
    Kills: a worker that refuses the batch over its capture, or leaves the
    failure unstamped."""
    pool, _ = live
    batch = [sales._order(1, expenses=[sales.STORED_9001]), sales._order(2, expenses=[])]

    async def refusing(pool) -> None:
        await _refuse(pool, DELETIONS, "P0001")

    runs = []
    for switch in ("python", "rust"):
        await _seed_orders(pool)
        await refusing(pool)
        try:
            await _switch(pool, switch, ORDERS)
            from core.sync_service import land_orders

            result = await land_orders(batch)
            runs.append((result, await _chain3(pool)))
        finally:
            await _forget_refusals(pool)
    (python, by_python), (handed, by_rust) = runs
    assert handed == python
    assert python[0].expenses_deleted == 3
    assert by_rust["kept"] == by_python["kept"] == []
    failed = {table: (*state[:3], state[3] is not None, state[4])
              for table, state in by_rust["states"].items()}
    assert failed[DELETIONS_ROW][1:] == (None, 1, True, None), by_rust["states"]
    assert failed == {table: (*state[:3], state[3] is not None, state[4])
                      for table, state in by_python["states"].items()}
    for part in ("headers", "lines", "expenses", "stamped", "versions", "owners", "instants"):
        assert by_rust[part] == by_python[part], part
    entry = await _last_live(pool)
    assert entry is not None and "refused" not in entry["answer"], entry


@pytest.mark.asyncio
async def test_the_order_step_reads_the_workers_answer_as_its_own(live):
    """What every order step reads after the write — the counts, the ids
    written, the refusals and the unparseable — is the same whoever wrote,
    for a batch that writes headers, replaces lines, deletes and keeps
    expenses, skips one and archives versions. Kills: an answer the step
    reads otherwise than the writer's return."""
    pool, _ = live
    from core.store import AnalyticsStore
    from core.sync_service import SyncService

    batch = [sales._order(1, updated_at="2026-01-02T00:00:00Z", expenses=[sales.STORED_9001]),
             sales._order(2, expenses=[]), sales._order(70, expenses=[sales._cost(9701, 12)]),
             sales._order(3, updated_at="2026-01-04T00:00:00Z")]
    runs = []
    for switch in ("python", "rust"):
        await _seed_orders(pool)
        await _switch(pool, switch, ORDERS)
        service = SyncService(AnalyticsStore())
        changed: List[int] = []
        counted = await service._upsert_orders_with_expenses(batch, changed_ids_out=changed)
        runs.append((counted, changed, service._last_refused, service._last_refused_ids,
                     service._last_unparseable, await _chain3(pool)))
    assert runs[1] == runs[0]
    assert runs[1][:2] == ((4, 2), [1, 2, 70])
    entry = await _last_live(pool)
    assert entry is not None and "refused" not in entry["answer"], entry
    assert entry["answer"]["expenses_deleted"] == 3, entry
    assert [k[0] for k in runs[1][5]["kept"]] == [9002, 9003, 9004]


@pytest.mark.asyncio
async def test_with_captures_off_neither_side_keeps_the_deleted_expenses(live, monkeypatch):
    """`KS_ANALYTICS_CAPTURES=off`, each side reading its own environment:
    the expenses are deleted, nothing is kept and nothing stamped. Kills: a
    worker that keeps the deletions whatever the switch says."""
    pool, state = live
    _stop(state["worker"])
    state["worker"] = _start_worker({CAPTURES: "off"})
    monkeypatch.setenv(CAPTURES, "off")
    batch = [sales._order(1, expenses=[sales.STORED_9001]), sales._order(2, expenses=[])]
    (python, by_python), (handed, by_rust), entry = await _both_orders(pool, batch)
    assert handed == python
    assert python[0].expenses_deleted == 3
    assert by_rust == by_python
    assert by_rust["kept"] == [] and DELETIONS_ROW not in by_rust["states"]
    assert entry is not None and "refused" not in entry["answer"], entry


# ─── Chain 4: the buyers, their contacts, their verdicts and the mark ────────


async def _seed_buyers(pool, *, owned: bool = True) -> None:
    """Chain 4 as earlier syncs left it: the buyers' harness's seed — 900,
    which no batch here serves, and 1003, which the production shape serves
    again under another name — the chain's owner rows, and verdicts: 900's,
    1003's decided from a name it no longer holds, a human's for 1000, one of
    older rules for 1001 and one equal to what the rules decide for 1002, the
    buyers the production shape serves first. No state row of the two tables'
    or of the signal's."""
    from core.gender import RULES_VERSION, classify

    await customers._seed(pool)
    verdicts = [
        (900, *classify(customers.SEEDED[0][1]), RULES_VERSION, False),
        (1003, *classify("Олена Петренко"), RULES_VERSION, False),
        (1000, "m", "dictionary", "certain", "given", RULES_VERSION, True),
        (1001, *classify("Покупець 1"), RULES_VERSION - 1, False),
        (1002, *classify("Покупець 2"), RULES_VERSION, False),
    ]
    async with pool.acquire() as conn:
        await conn.executemany(
            f"INSERT INTO {VERDICTS} (buyer_id, gender, method, confidence, decided_from, "
            "rules_version, override_by_human, decided_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            [(*verdict, VERDICTS_SEEDED_AT) for verdict in verdicts])
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
                           list(BUYER_STATES))
        if owned:
            await conn.executemany(
                "INSERT INTO meta.chain_watermarks (key, value, updated_at) "
                "VALUES ($1, '2001-01-01T00:00:00+00:00', now()) ON CONFLICT (key) DO NOTHING",
                [(owner,) for owner in BUYERS_OWNERS])


async def _chain4(pool, batches: int = 1) -> Dict[str, Any]:
    """Chain 4 as `batches` batches leave it: the buyers, their contacts and
    the rows each batch stamped, every instant a transaction stamped named by
    its rank; the verdicts, the instant they were decided at named, and one a
    batch; the state rows and the owner rows."""
    clocks: Set[datetime] = set()
    decided: Set[datetime] = set()

    def clock(at: Optional[datetime]) -> Any:
        if at is None or at < FRESH:
            return at
        clocks.add(at)
        return _Clock(at)

    def decided_at(at: Optional[datetime]) -> Any:
        if at is None or at < FRESH:
            return at
        decided.add(at)
        return "<decided>"

    buyers = await customers._buyers(pool, customers.LIVE)
    contacts = await customers._contacts(pool, customers.LIVE_CONTACTS)
    async with pool.acquire() as conn:
        stamped = [(r["id"], clock(r["mirrored_at"])) for r in await conn.fetch(
            f"SELECT id, mirrored_at FROM {customers.LIVE} ORDER BY id")]
        stamped_contacts = [
            (r["buyer_id"], r["contact_type"], r["value"], clock(r["mirrored_at"]))
            for r in await conn.fetch(
                f"SELECT buyer_id, contact_type, value, mirrored_at "
                f"FROM {customers.LIVE_CONTACTS} ORDER BY buyer_id, contact_type, value")]
        verdicts = [
            (r["buyer_id"], r["gender"], r["method"], r["confidence"], r["decided_from"],
             r["rules_version"], r["override_by_human"], decided_at(r["decided_at"]))
            for r in await conn.fetch(f"SELECT * FROM {VERDICTS} ORDER BY buyer_id")]
        states = {r["table_name"]: (clock(r["last_attempted_at"]), clock(r["last_ok_at"]),
                                    r["failures_since_ok"], r["last_error"], r["last_rows"])
                  for r in await conn.fetch(
                      "SELECT table_name, last_attempted_at, last_ok_at, failures_since_ok, "
                      "last_error, last_rows FROM meta.mirror_state "
                      "WHERE table_name = ANY($1::text[]) ORDER BY table_name",
                      list(BUYER_STATES))}
        owners = [tuple(r) for r in await conn.fetch(
            "SELECT key, value FROM meta.chain_watermarks WHERE key = ANY($1::text[]) "
            "ORDER BY key", list(BUYERS_OWNERS))]
    assert len(decided) <= batches, (
        f"the verdicts carry {len(decided)} instants: one a batch")
    names = {at: f"<instant {rank}>" for rank, at in enumerate(sorted(clocks))}
    return _ranked({
        "buyers": _comparable(buyers), "contacts": contacts, "stamped": stamped,
        "stamped contacts": stamped_contacts, "verdicts": verdicts, "states": states,
        "owners": owners, "instants": len(names),
    }, names)


async def _buyers_step(payloads: List[Any]) -> Dict[str, Any]:
    """What the buyers step makes of KeyCRM's answers `payloads` through its
    one write call (`land_buyers`, where the hand-over sits): its count, its
    failure's class, the ids the write skipped, whether it reached the write,
    its record and whether it stamped its watermark. The step, its fetch, its
    reading and the writer are the app's; the selection names one id per
    answer, KeyCRM serves the answers in that order, and the stamp is
    counted rather than written (`tests.rust_k2_buyers_contract.run_step`)."""
    from core import sync_service
    from core.keycrm import KeyCRMClient
    from core.store import AnalyticsStore
    from core.sync_service import SyncService

    client = KeyCRMClient(api_key="contract-only")
    write = sync_service.land_buyers
    landed: List[List[Any]] = []

    async def land(store, answers, buyers, *, skipped_out):
        try:
            return await write(store, answers, buyers, skipped_out=skipped_out)
        finally:
            landed.append(list(skipped_out))

    async def answer(buyer_id: int) -> Any:
        return payloads[buyer_id]

    store = AnalyticsStore()
    service = SyncService(store)
    stamp = AsyncMock()
    with patch.object(client, "get_customer", new=answer), \
            patch.object(store, "get_missing_buyer_ids",
                         AsyncMock(return_value=list(range(len(payloads))))), \
            patch.object(store, "set_last_sync_time", stamp), \
            patch("core.sync_service.get_async_client", AsyncMock(return_value=client)), \
            patch("core.sync_service.land_buyers", new=land):
        written = await service.sync_missing_buyers()
    state = service.buyer_sync_state
    return {"written": written, "error": state.last_error_class,
            "skipped": landed[0] if landed else None, "landed": bool(landed),
            "record": (state.consecutive_failures, state.last_selected, state.last_written,
                       state.unreadable_birthdays, state.last_skipped_bad,
                       state.last_ok_at is not None),
            "stamped": stamp.await_count}


async def _refuse(pool, table: str, sqlstate: str, buyer: Optional[int] = None) -> None:
    """Postgres refuses every row inserted into `table`, or `buyer`'s alone,
    with `sqlstate`: a trigger, for both sides alike."""
    async with pool.acquire() as conn:
        await conn.execute(
            f"CREATE OR REPLACE FUNCTION {REFUSING}() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN IF TG_ARGV[1] = '' OR to_jsonb(NEW)->>'id' = TG_ARGV[1] THEN "
            "RAISE EXCEPTION 'refused by the test' USING ERRCODE = TG_ARGV[0]; END IF; "
            "RETURN NEW; END $$")
        await conn.execute(
            f"CREATE TRIGGER k2_live_test_refuses BEFORE INSERT ON {table} FOR EACH ROW "
            f"EXECUTE FUNCTION {REFUSING}('{sqlstate}', '{'' if buyer is None else buyer}')")


async def _forget_refusals(pool) -> None:
    async with pool.acquire() as conn:
        for table in (VERDICTS, customers.LIVE, DELETIONS):
            await conn.execute(f"DROP TRIGGER IF EXISTS k2_live_test_refuses ON {table}")
        await conn.execute(f"DROP FUNCTION IF EXISTS {REFUSING}()")


async def _both_buyers(pool, payloads: List[Any], prepare=None, seeded_out=None):
    """The answers through the buyers step with the switch off, then on, each
    from the same seed and `prepare` after it: each answer, chain 4 after it
    and the marks it raised, and the live row of the second. `seeded_out`
    gets chain 4 as the second run starts."""
    runs = []
    for switch in ("python", "rust"):
        await _seed_buyers(pool)
        if prepare is not None:
            await prepare(pool)
        if seeded_out is not None and switch == "rust":
            seeded_out.append(await _chain4(pool))
        try:
            await _switch(pool, switch, BUYERS)
            before = await _signal(pool)
            answered = await _buyers_step(payloads)
            runs.append((answered, await _chain4(pool),
                         (await _signal(pool) or 0) - (before or 0)))
        finally:
            await _forget_refusals(pool)
    return runs[0], runs[1], await _last_live(pool)


BUYER_BATCHES = [
    *[(label, text) for label, text, _ in customers.BATCHES],
    *[(f"the shadow refuses: {label}", text)
      for label, text, _ in customers.REFUSED_BY_THE_WORKER],
    *[(f"the shadow skips: {label}", text)
      for label, text, _ in customers.SKIPPED_BY_THE_WORKER],
]
# The buyers' batches the worker refuses: one Python's write raises on. NaN
# and a lone surrogate arrive as they were, in a journal row the worker does
# not read. Python wrote them until step 5b; nobody does since.
BUYERS_LEFT_TO_PYTHON = {
    "refused: a birthday past C's int",
    *(f"the shadow refuses: {label}" for label, _, _ in customers.REFUSED_BY_THE_WORKER),
}
# The port's one named gap left (К2 step 5a): a buyer the worker cannot say
# is left out and named in `skipped`, and the rest written as Python writes
# it. (label: the buyer)
BUYERS_SKIPPED_BY_THE_WORKER = {
    f"the shadow skips: {label}": buyer for label, _, buyer in customers.SKIPPED_BY_THE_WORKER}


def test_the_buyers_batches_named_here_are_the_harnesses():
    """Kills: a renamed batch, whose expectation would then be the worker's."""
    labels = {label for label, _ in BUYER_BATCHES}
    assert BUYERS_LEFT_TO_PYTHON <= labels
    assert set(BUYERS_SKIPPED_BY_THE_WORKER) <= labels
    assert len(labels) == len(BUYER_BATCHES)


@pytest.mark.asyncio
@pytest.mark.parametrize("label, text", BUYER_BATCHES, ids=[b[0] for b in BUYER_BATCHES])
async def test_the_worker_writes_the_buyers_live_as_python_writes_them(live, label, text):
    pool, state = live
    payloads = json.loads(text)
    seeded: List[Any] = []
    (python, by_python, python_marks), (handed, by_rust, rust_marks), entry = (
        await _both_buyers(pool, payloads, seeded_out=seeded))

    if label in BUYERS_SKIPPED_BY_THE_WORKER:
        buyer = BUYERS_SKIPPED_BY_THE_WORKER[label]
        assert entry is not None and entry["claimed"], f"{label}: the worker never took it"
        assert "reason" not in entry["answer"], f"{label}: the batch refused: {entry}"
        assert buyer in entry["answer"]["skipped"], f"{label}: not named: {entry}"
        ids = [row[0] for row in by_rust["buyers"]]
        assert ids == [row[0] for row in by_python["buyers"] if row[0] != buyer], label
        return
    if label in BUYERS_LEFT_TO_PYTHON:
        # Step 5b: nobody writes it. The step fails as a failed write fails
        # it, its watermark held, and asks again after its retry window.
        assert entry is not None and entry["claimed"], f"{label}: the worker never took it"
        assert entry["answer"]["reason"] == "write", entry
        _refused_alone(state, handed, label)
        assert (handed["written"], handed["stamped"]) == (0, 0), handed
        assert _data(by_rust) == _data(seeded[0]), f"{label}: written by somebody"
        assert rust_marks == 0, f"{label}: the derivation marked for nothing written"
        return
    assert handed == python, f"{label}: the step answered otherwise through the worker"
    for part, theirs in by_python.items():
        assert by_rust[part] == theirs, f"{label}: {part} differ"
    assert rust_marks == python_marks, f"{label}: the derivation's signal differs"
    if not python["landed"]:
        # Empty, or Python's step fails before its write: nothing handed.
        assert entry is None, f"{label}: handed over before the write"
        return
    assert entry is not None and entry["claimed"], f"{label}: the worker never took it"
    assert entry["answer"] == {"buyers": python["written"],
                               "skipped": python["skipped"]}, entry
    assert entry["marks"] == _waits(BUYERS), entry


@pytest.mark.asyncio
async def test_a_renamed_buyer_is_decided_again_and_a_humans_verdict_kept(live):
    """1003 renamed, decided from its new name; 1000 a human's, kept; 1001's
    rules older, decided again; 1002's equal, kept with its instant; 900 never
    served, kept. Kills: a worker that rewrites a human's verdict or an equal
    one, keeps a verdict of a name its buyer no longer holds, or skips one of
    older rules."""
    from core.gender import RULES_VERSION

    pool, _ = live
    batch = [customers.buyer_payload(i) for i in range(3)] + [
        {"id": 1003, "full_name": "Іван Петренко", "phone": ["+380500000003"]}]
    (python, by_python, python_marks), (handed, by_rust, rust_marks), entry = (
        await _both_buyers(pool, batch))
    assert handed == python and python["written"] == 4 and python["error"] is None
    assert by_rust == by_python and rust_marks == python_marks == 1
    assert entry is not None and entry["answer"] == {"buyers": 4, "skipped": []}, entry
    verdicts = {v[0]: v[1:] for v in by_rust["verdicts"]}
    assert verdicts[1000] == ("m", "dictionary", "certain", "given", RULES_VERSION, True,
                              VERDICTS_SEEDED_AT)
    assert verdicts[1001] == (None, "non_person", None, None, RULES_VERSION, False, "<decided>")
    assert verdicts[1002] == (None, "non_person", None, None, RULES_VERSION, False,
                              VERDICTS_SEEDED_AT)
    assert verdicts[1003] == ("m", "dictionary", "high", "given", RULES_VERSION, False,
                              "<decided>")
    assert verdicts[900][-1] == VERDICTS_SEEDED_AT


@pytest.mark.asyncio
async def test_verdicts_postgres_refuses_are_marked_stale_beside_the_buyers(live):
    """Every verdict refused: the buyers land, and the verdicts their portion
    holds are marked stale for the hourly derivation, a human's excepted; a
    buyer with none gets none. Kills: a worker that refuses the batch, drops
    the buyers with their verdicts, or marks a human's verdict stale."""
    from core.gender import RULES_VERSION

    pool, _ = live
    batch = [customers.buyer_payload(i) for i in range(4)] + [
        {"id": 1500, "full_name": "Олена Коваль"}]

    async def refused(pool) -> None:
        await _refuse(pool, VERDICTS, "P0001")

    (python, by_python, python_marks), (handed, by_rust, rust_marks), entry = (
        await _both_buyers(pool, batch, refused))
    assert handed == python and python["written"] == 5 and python["error"] is None
    assert by_rust == by_python and rust_marks == python_marks == 1
    assert entry is not None and entry["answer"] == {"buyers": 5, "skipped": []}, entry
    verdicts = {v[0]: v[1:] for v in by_rust["verdicts"]}
    assert set(verdicts) == {900, 1000, 1001, 1002, 1003}, "a refused verdict landed"
    assert verdicts[1000][4:] == (RULES_VERSION, True, VERDICTS_SEEDED_AT)
    for stale in (1001, 1002, 1003):
        assert verdicts[stale][4:] == (0, False, VERDICTS_SEEDED_AT), stale
    assert verdicts[900][4] == RULES_VERSION


@pytest.mark.asyncio
async def test_a_portion_postgres_refuses_a_value_of_is_written_buyer_by_buyer(live):
    """A data error the parse could not foresee (SQLSTATE 22023, from a
    trigger): the portion rolls back and is written again buyer by buyer, the
    buyer refused skipped, on both sides alike — four transactions, three
    written, three marks. Kills: a worker that refuses the batch, writes the
    portion round the buyer, or counts the skip otherwise."""
    pool, _ = live
    batch = [customers.buyer_payload(i) for i in range(4)]

    async def refused(pool) -> None:
        await _refuse(pool, customers.LIVE, "22023", buyer=1001)

    (python, by_python, python_marks), (handed, by_rust, rust_marks), entry = (
        await _both_buyers(pool, batch, refused))
    assert handed == python
    assert (python["written"], python["skipped"]) == (3, [1001])
    assert by_rust == by_python and by_rust["instants"] == 3
    assert rust_marks == python_marks == 3
    assert entry is not None and entry["answer"] == {"buyers": 3, "skipped": [1001]}, entry


@pytest.mark.asyncio
async def test_a_buyers_chain_missing_an_owner_row_is_left_to_python_which_claims_it(live):
    """The worker checks all three of chain 4's owner rows, as Python's
    transaction claims all three, the verdicts' included. Kills: a live write
    of a chain that has not latched, or one that checks only its bronze
    tables."""
    pool, _ = live
    await _seed_buyers(pool)
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = $1",
                           f"owner:{VERDICTS}")
    await _switch(pool, "rust", BUYERS)
    answered = await _buyers_step([customers.buyer_payload(5)])
    assert (answered["written"], answered["error"]) == (1, None)
    entry = await _last_live(pool)
    assert entry is not None and entry["answer"]["reason"] == "owner", entry
    assert entry["answer"]["refused"].startswith("2 of the owner rows "), entry
    chain = await _chain4(pool)
    assert [key for key, _ in chain["owners"]] == sorted(BUYERS_OWNERS), (
        "Python's write claims the row the worker found missing")
    assert 1005 in [row[0] for row in chain["buyers"]]


def _as_listed(i: int) -> Dict[str, Any]:
    """A buyer as `GET /buyer` lists it for the admin's sync, which alone asks
    for `include=loyalty,shipping`: the step's answer, with its addresses and
    programmes beside it. Every third has neither, as KeyCRM serves none."""
    listed = {**customers.buyer_payload(i), "shipping": [], "loyalty": []}
    if i % 3:
        listed["shipping"] = [{"city": f"Місто {i}", "region": "Область"},
                              {"city": "Друга адреса", "region": None}]
        listed["loyalty"] = [{"loyalty_program_name": "Клуб", "discount": 5.5,
                              "loyalty_program_level_name": f"Рівень {i}", "amount": 100 * i}]
    return listed


@pytest.mark.asyncio
async def test_the_admins_sync_of_every_buyer_is_written_as_python_writes_it(live, monkeypatch):
    """Step 5c: the admin's sync hands its portions over by the step's own
    call. Its payloads are KeyCRM's listing, not the step's answers, and carry
    what only this path writes: the city, the region and the loyalty columns.
    Kills: a worker that reads the listing otherwise than Python, a portion
    that leaves the worker without its payload, and a run whose count or
    outcome depends on who wrote."""
    from core.store import AnalyticsStore
    from tests.helpers.buyers_fixture import keycrm_serving_buyers
    from web.routes.api import admin

    pool, _ = live
    listed = [_as_listed(i) for i in range(7)]
    # One Postgres would refuse, skipped by either writer and named.
    listed.insert(3, {**customers.buyer_payload(40), "loyalty": [{"discount": 5000}]})
    keycrm_serving_buyers(monkeypatch, [listed[:5], listed[5:]])
    store = AnalyticsStore()
    store.BUYER_WRITE_PORTION = 3
    runs = []
    for switch in ("python", "rust"):
        await _seed_buyers(pool)
        await _switch(pool, switch, BUYERS)
        before = await _signal(pool)
        outcome = await admin._sync_all_buyers(store)
        runs.append((outcome, await _chain4(pool, batches=3),
                     (await _signal(pool) or 0) - (before or 0)))
    assert runs[1] == runs[0]
    outcome, chain, marks = runs[1]
    # 1003 is seeded: six of the seven written are new.
    assert outcome == {"status": "done", "buyers_fetched": 8, "buyers_written": 7,
                       "before_count": 2, "after_count": 8, "new_buyers": 6}
    assert marks == 3, "a mark a portion"
    assert await _live_answers(pool) == [
        ("buyers", {"buyers": 3, "skipped": []}), ("buyers", {"buyers": 2, "skipped": [1040]}),
        ("buyers", {"buyers": 2, "skipped": []})]
    city, region, level = (customers.COLUMNS.index(column)
                           for column in ("city", "region", "loyalty_level_name"))
    rows = {row[0]: row for row in chain["buyers"]}
    assert (rows[1001][city], rows[1001][region], rows[1001][level]) == (
        "Місто 1", "Область", "Рівень 1")
    assert (rows[1003][city], rows[1003][region], rows[1003][level]) == (None, None, None)


# ─── Step 5b: a batch left with the worker ──────────────────────────────────

MANAGERS = CASES[1]


async def _wait_answered(pool, entry: int, budget_s: float = 30.0) -> None:
    deadline = asyncio.get_running_loop().time() + budget_s
    while asyncio.get_running_loop().time() < deadline:
        async with pool.acquire() as conn:
            if await conn.fetchval(
                    "SELECT replayed_at IS NOT NULL FROM meta.k2_journal WHERE id = $1", entry):
                return
        await asyncio.sleep(0.2)
    raise AssertionError(f"batch {entry} never answered")


async def _left_with_a_stopped_worker(pool, state, monkeypatch, write) -> Dict[str, Any]:
    """`write` once the worker is stopped and the wait a second: what it
    answered, and the live row it left."""
    from core import k2_executor

    _stop(state["worker"])
    monkeypatch.setattr(k2_executor, "WAIT_S", 1.0)
    left = await write()
    assert str(left.get("error", "")).startswith("BatchWaits"), left
    return await _last_live(pool)


@pytest.mark.asyncio
async def test_a_batch_left_with_the_worker_holds_its_step_and_is_written_late_at_any_age(
        live, tmp_path, monkeypatch):
    """Kills: Python writing a batch the worker did not answer in time, a
    second batch journalled beside the first, a step that asks KeyCRM while
    one waits, a worker that leaves an old batch left with it unwritten, and
    a late answer never collected."""
    pool, state = live
    from core import k2_executor, sync_service
    from core.store import AnalyticsStore

    path = tmp_path / "payloads.json"
    path.write_text(staff.BATCHES[0][1], encoding="utf-8")
    await _seed(pool, case=MANAGERS)
    await _switch(pool, "python", MANAGERS.landing)
    await staff._python(path)
    by_python = await MANAGERS.rows(pool)

    await _seed(pool, case=MANAGERS)
    seeded = await MANAGERS.rows(pool)
    await _switch(pool, "rust", MANAGERS.landing)
    entry = await _left_with_a_stopped_worker(
        pool, state, monkeypatch, lambda: staff._python(path))
    assert not entry["claimed"] and not entry["answered"], entry
    assert set(entry["marks"]) == {k2_executor.WAITS, k2_executor.LEFT}, entry
    assert await MANAGERS.rows(pool) == seeded, "Python wrote what it left with the worker"

    again = await staff._python(path)
    assert str(again.get("error", "")).startswith("BatchWaits"), again
    assert (await _last_live(pool))["id"] == entry["id"], "a second batch journalled"
    held = await k2_executor.waiting(MANAGERS.landing)
    assert held is not None and held.entry == entry["id"]
    service = sync_service.SyncService(AnalyticsStore())
    with patch.object(sync_service, "get_async_client",
                      new=AsyncMock(side_effect=AssertionError("KeyCRM asked"))):
        assert await service.sync_managers() == 0
    assert service._managers_retry_in() is None, "a batch that waits is no failure"

    # An hour past the wait, the worker still claims it: it was left with it.
    async with pool.acquire() as conn:
        await conn.execute("UPDATE meta.k2_journal SET journalled_at = journalled_at "
                           "- interval '1 hour' WHERE id = $1", entry["id"])
    state["worker"] = _start_worker()
    await _wait_answered(pool, entry["id"])
    assert await MANAGERS.rows(pool) == by_python, "the late write is not Python's write"
    assert await k2_executor.waiting(MANAGERS.landing) is None

    monkeypatch.setattr(k2_executor, "WAIT_S", 30.0)
    assert "written" in await staff._python(path)
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT count(*) FROM meta.k2_journal WHERE live AND answer ? 'left'") == 0, (
            "the late answer was never collected")
    state["alerts"].assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("claimed", [False, True], ids=["unclaimed", "claimed"])
async def test_a_batch_left_with_the_worker_stands_aside_once_the_switch_is_set_back(
        live, tmp_path, monkeypatch, claimed):
    """Kills: an old batch the worker writes over what Python wrote with the
    switch at python — one the stopped worker had claimed included, which
    the next worker would otherwise claim again — and a step it holds once
    the switch says rust again."""
    pool, state = live
    from core import k2_executor

    path = tmp_path / "payloads.json"
    path.write_text(staff.BATCHES[0][1], encoding="utf-8")
    await _seed(pool, case=MANAGERS)
    await _switch(pool, "rust", MANAGERS.landing)
    old = await _left_with_a_stopped_worker(
        pool, state, monkeypatch, lambda: staff._python(path))
    async with pool.acquire() as conn:
        if claimed:
            # Past Python's `CLAIM_WAIT_S`, by the worker that stopped.
            await conn.execute("UPDATE meta.k2_journal SET claimed_at = now() "
                               "- interval '3 minutes' WHERE id = $1", old["id"])
        claimed_at = await conn.fetchval(
            "SELECT claimed_at FROM meta.k2_journal WHERE id = $1", old["id"])

    await _switch(pool, "python", MANAGERS.landing)
    assert "written" in await staff._python(path)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT replayed_at IS NOT NULL AS answered, claimed_at, answer "
            "FROM meta.k2_journal WHERE id = $1", old["id"])
    answer = json.loads(row["answer"]) if isinstance(row["answer"], str) else row["answer"]
    assert row["answered"] and row["claimed_at"] == claimed_at, dict(row)
    assert (answer[k2_executor.REASON], answer["by"]) == (k2_executor.SWITCH_SET_BACK,
                                                          "python"), answer

    await _switch(pool, "rust", MANAGERS.landing)
    monkeypatch.setattr(k2_executor, "WAIT_S", 30.0)
    state["worker"] = _start_worker()
    assert "written" in await staff._python(path), "held by the batch stood aside"
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT claimed_at FROM meta.k2_journal WHERE id = $1", old["id"]) == claimed_at, (
            "a batch stood aside claimed again")


async def _wait_claimed(pool, budget_s: float = 30.0) -> Dict[str, Any]:
    deadline = asyncio.get_running_loop().time() + budget_s
    while asyncio.get_running_loop().time() < deadline:
        entry = await _last_live(pool)
        if entry is not None and entry["claimed"]:
            return entry
        await asyncio.sleep(0.1)
    raise AssertionError("no live batch claimed")


@pytest.mark.asyncio
async def test_a_claim_a_stopped_worker_left_is_claimed_again_and_written_after_a_restart(
        live, tmp_path, monkeypatch):
    """A deploy that lands between the worker's claim and its stamp. Kills: a
    claim left by a worker that is gone holding its landing until a person
    acts, a worker that takes over a claim without `waits`, and the late
    answer never collected."""
    pool, state = live
    from core import k2_executor

    path = tmp_path / "payloads.json"
    path.write_text(staff.BATCHES[0][1], encoding="utf-8")
    await _seed(pool, case=MANAGERS)
    await _switch(pool, "python", MANAGERS.landing)
    await staff._python(path)
    by_python = await MANAGERS.rows(pool)

    await _seed(pool, case=MANAGERS)
    await _switch(pool, "rust", MANAGERS.landing)
    entry = await _left_with_a_stopped_worker(
        pool, state, monkeypatch, lambda: staff._python(path))
    # The worker that stopped had claimed it, and a batch without `waits` too.
    digest = bytes(32)
    async with pool.acquire() as conn:
        await conn.execute("UPDATE meta.k2_journal SET claimed_at = now() "
                           "- interval '5 seconds' WHERE id = $1", entry["id"])
        await conn.execute("INSERT INTO meta.k2_payloads (sha256, body) VALUES ($1, $2) "
                           "ON CONFLICT DO NOTHING", digest, '{"id": 1, "name": "Стара"}')
        unmarked = await conn.fetchval(
            "INSERT INTO meta.k2_journal (landing, payloads, live, journalled_at, claimed_at) "
            "VALUES ($1, ARRAY[$2::bytea], TRUE, now() - interval '10 seconds', "
            "now() - interval '5 seconds') RETURNING id", LANDING, digest)
        before = await conn.fetchval(
            "SELECT claimed_at FROM meta.k2_journal WHERE id = $1", entry["id"])
    held = await staff._python(path)
    assert str(held.get("error", "")).startswith("BatchWaits"), "a claimed batch holds its step"

    state["worker"] = _start_worker()
    await _wait_answered(pool, entry["id"])
    await asyncio.sleep(2)
    assert await MANAGERS.rows(pool) == by_python, "the batch claimed again is not Python's write"
    async with pool.acquire() as conn:
        again = await conn.fetchval(
            "SELECT claimed_at FROM meta.k2_journal WHERE id = $1", entry["id"])
        other = await conn.fetchrow(
            "SELECT claimed_at < now() - interval '4 seconds' AS old, replayed_at "
            "FROM meta.k2_journal WHERE id = $1", unmarked)
        await conn.execute("DELETE FROM meta.k2_journal WHERE id = $1", unmarked)
        await conn.execute("DELETE FROM meta.k2_payloads WHERE sha256 = $1", digest)
    assert again > before, "answered without being claimed again"
    assert other["old"] and other["replayed_at"] is None, "a claim without `waits` taken over"

    monkeypatch.setattr(k2_executor, "WAIT_S", 30.0)
    assert "written" in await staff._python(path)
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT count(*) FROM meta.k2_journal WHERE live AND answer ? 'left'") == 0, (
            "the late answer was never collected")


@pytest.mark.asyncio
async def test_a_stop_finishes_the_batch_in_flight(live, tmp_path):
    """SIGTERM while the worker writes a batch, held on a lock. Kills: a stop
    that drops the batch in flight and leaves its claim for the next worker."""
    pool, state = live
    path = tmp_path / "payloads.json"
    path.write_text(staff.BATCHES[0][1], encoding="utf-8")
    await _seed(pool, case=MANAGERS)
    await _switch(pool, "rust", MANAGERS.landing)
    locker = await pool.acquire()
    try:
        held = locker.transaction()
        await held.start()
        await locker.execute(f"LOCK TABLE {staff.LIVE} IN ACCESS EXCLUSIVE MODE")
        handed = asyncio.create_task(staff._python(path))
        entry = await _wait_claimed(pool)
        state["worker"].terminate()
        await asyncio.sleep(1.0)
        await held.rollback()
    finally:
        await pool.release(locker)
    assert "written" in await handed, "the batch in flight was not finished"
    err = _stop(state["worker"])
    assert state["worker"].returncode == 0, err[-2000:]
    answered = await _last_live(pool)
    assert answered["id"] == entry["id"] and answered["answered"], answered


@pytest.mark.asyncio
async def test_the_orders_a_late_answer_wrote_count_with_the_next_batch(
        live, tmp_path, monkeypatch):
    """Kills: what the late write changed lost to the adaptive backoff, which
    reads the step's `changed_ids`."""
    pool, state = live
    from core import k2_executor

    _, text, flags, _ = next(b for b in ORDER_BATCHES
                             if b[3] == sales.WRITES and b[2] == sales.PLAIN and b[1] != "[]")
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")
    await _seed_orders(pool)
    await _switch(pool, "python", ORDERS)
    python = await _orders(path, flags)
    assert python["changed_ids"], "a batch that writes"

    await _seed_orders(pool)
    await _switch(pool, "rust", ORDERS)
    entry = await _left_with_a_stopped_worker(
        pool, state, monkeypatch, lambda: _orders(path, flags))
    state["worker"] = _start_worker()
    await _wait_answered(pool, entry["id"])
    monkeypatch.setattr(k2_executor, "WAIT_S", 30.0)
    again = await _orders(path, flags)
    assert sorted(again["changed_ids"]) == sorted(python["changed_ids"]), again
