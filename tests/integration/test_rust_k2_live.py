"""К2's landings on a real Postgres and the real worker (`ks-worker k2-live`).

The worker writes the eight landings alone (step 5c). Every batch of
`tests/k2_batches/` goes to it by the app's own call, and the live tables, the
writer's answer and the derivation's signal are what Python's writers left from
the same batch over the same seed, recorded before they were deleted
(`tests/helpers/k2_golden.py`): the skipped rows, the refusals and the named
gaps included. What Python never did — a batch left with a stopped worker, a
database nobody has loaded, a revision that does not match, a refusal that is
nobody's write (`core/k2_executor.py`, the worker's `k2_live`) — is stated by
the test itself.

Chain 1 is compared whole, whichever of its landings wrote: the offers and the
levels, which rows the batch stamped, the movements it recorded with their ids
— every run starts the live allocator from one seed — each stamped with its
level's instant and above every stored id, where the allocator stands, and the
six owner rows.

Chain 6 is compared whole: the table, which rows the batch stamped, the
watermark, the chain's record of its write instants (revision 0044's
functions), the owner rows and, for the products, the catalogue's history and
its stamp, with captures on and off and with each refusal of the history's
guard and self-check. Every instant a run stamps is named by what stamped it —
the write, the capture's clock, the capture's stamp — and each must be one
instant: those instants are all that may differ between two runs.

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
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from core import job_lease, k2_executor
from tests import migration_replay as replay
from tests.helpers import k2_golden
from tests.k2_batches import buyers as customers
from tests.k2_batches import categories as tree
from tests.k2_batches import expense_types as dictionary
from tests.k2_batches import managers as staff
from tests.k2_batches import offers as variants
from tests.k2_batches import orders as sales
from tests.k2_batches import products as catalogue
from tests.k2_batches import stocks as stockroom

ROOT = Path(__file__).resolve().parents[2]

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


def _row_hash(alias: str) -> str:
    """A product's version as the history hashes it: name, brand and category,
    `\\N` for NULL, chr(31) between them, the md5's first 64 bits."""
    return (f"('x' || substr(md5(COALESCE({alias}.name, '\\N') || chr(31) || "
            f"COALESCE({alias}.brand, '\\N') || chr(31) || "
            f"COALESCE({alias}.category_id::text, '\\N')), 1, 16))::bit(64)::bigint")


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
            await conn.execute(f"DELETE FROM {VERSIONS}")
            await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1",
                               CAPTURE_ROW)
            await conn.execute(
                f"INSERT INTO {VERSIONS} (product_id, known_from, name, brand, category_id, "
                f"row_hash, is_deleted) SELECT p.id, $1, p.name, p.brand, p.category_id, "
                f"{_row_hash('p')}, false FROM {table} p", seeded_at)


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
    return [f"GRANT USAGE ON SCHEMA bronze TO {WORKER}", *shadow.JOURNAL_GRANTS,
            *live.LIVE_GRANTS, *catalogue_live.WORKER_GRANTS]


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


async def _row(pool, value: Optional[str], landing: str = LANDING) -> None:
    """The landing's row as the worker reads it; None, no row at all."""
    async with pool.acquire() as conn:
        if value is None:
            await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = $1",
                               k2_executor.switch_key(landing))
        else:
            await conn.execute(job_lease.WRITE_SWITCH_SQL, k2_executor.switch_key(landing),
                               value)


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


# The marks a batch carries once written.
WRITTEN = {k2_executor.WAITS: "worker"}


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
        if await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            for grant in _grants():
                await conn.execute(grant)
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


@pytest.fixture
def pythons(request) -> Tuple[Any, Any, Any]:
    """What Python's writers did in the test that asks, recorded before step 5c
    deleted them: their answer, the tables after it and the marks they raised."""
    return k2_golden.of(request.node.name)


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
async def test_the_worker_writes_live_what_python_writes(live, pythons, tmp_path, case, label,
                                                         text, expected):
    pool, state = live
    python, by_python, python_marks = pythons
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")

    await _seed(pool, case=case)
    await _row(pool, "rust", case.landing)
    seeded = await case.rows(pool)
    before = await _signal(pool)
    handed = await case.harness._door(path)
    by_rust = await case.rows(pool)
    rust_marks = (await _signal(pool) or 0) - (before or 0)
    entry = await _last_live(pool)

    written = expected in ("writes", "skips") or (case.landing, label) in JOURNAL_CLOSES
    if written or text == "[]":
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
        assert entry["marks"] == WRITTEN, entry
        assert await case.stamps(pool) <= 1, "a batch is one transaction"
        return
    # Refused by Python too, or one of the named gaps Python writes: either
    # way the worker wrote nothing, and nobody else does (step 5b).
    assert entry["answer"]["reason"] == "write", entry
    _refused_alone(state, handed, label)
    assert _data(by_rust) == _data(seeded), f"{label}: written by somebody"
    assert rust_marks == 0, f"{label}: the derivation marked for nothing written"


async def _set_rust(landing: str) -> int:
    """`scripts/job_executor.py set k2:<landing> rust`, as a person runs it."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "_job_executor_cli", ROOT / "scripts" / "job_executor.py")
    assert spec is not None and spec.loader is not None
    cli = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cli)
    return await cli.run(["set", k2_executor.switch_name(landing), "rust"])


def _one(landing: str) -> Any:
    """One batch of `landing` through its door: the call, not yet made."""
    from core.store import AnalyticsStore
    from core.sync_service import land_buyers, land_orders

    store = AnalyticsStore()
    return {
        "expense-types": lambda: store.upsert_expense_types([{"id": 1, "name": "Нова"}]),
        "managers": lambda: store.upsert_managers([{"id": 1, "name": "Нова"}]),
        "categories": lambda: store.upsert_categories([{"id": 1, "name": "Нова"}]),
        "products": lambda: store.upsert_products([{"id": 1, "name": "Нова"}]),
        "offers": lambda: store.upsert_offers([{"id": 70, "product_id": 7}]),
        "stocks": lambda: store.upsert_stocks([{"id": 1, "quantity": 9}]),
        ORDERS: lambda: land_orders([sales._order(70)]),
        BUYERS: lambda: land_buyers([customers.buyer_payload(5)], skipped_out=[]),
    }[landing]


async def _refusal(pool, landing: str) -> Tuple[str, str]:
    """The reason and the words of the refusal `landing`'s next batch meets."""
    with pytest.raises(k2_executor.BatchRefused):
        await _one(landing)()
    entry = await _last_live(pool)
    assert entry is not None and entry["claimed"], entry
    return entry["answer"]["reason"], entry["answer"]["refused"]


async def _owner_rows(pool, owners: List[str]) -> Dict[str, str]:
    async with pool.acquire() as conn:
        return {r["key"]: r["value"] for r in await conn.fetch(
            "SELECT key, value FROM meta.chain_watermarks WHERE key = ANY($1::text[])", owners)}


@pytest.mark.asyncio
@pytest.mark.parametrize("landing, table", [
    ("expense-types", LIVE), ("managers", staff.LIVE), ("categories", tree.LIVE),
    ("products", catalogue.LIVE), ("offers", variants.LIVE), ("stocks", stockroom.LIVE),
    (ORDERS, sales.LIVE), (BUYERS, customers.LIVE)])
async def test_a_database_nobody_has_loaded_is_the_workers_after_one_command(
        live, landing, table):
    """No row says rust and no chain owns its tables, as on a new database:
    the batch is refused `switch`, then, with the row alone, `owner`, and each
    is nobody's write. `job_executor.py set k2:<landing> rust` sets the row
    and claims the chain's owner rows, and the next batch lands. Kills: a new
    database К2 can never be loaded into, now that no Python write claims the
    owner rows, a refusal that writes, and a command that does half of it."""
    from core.write_chains import LANDING_CHAINS

    pool, state = live
    owners = [f"owner:{t}" for t in LANDING_CHAINS[landing].CHAIN_TABLES]
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])",
                           owners)
    await _row(pool, None, landing)
    assert (await _refusal(pool, landing))[0] == "switch"
    assert f"set k2:{landing} rust" in state["alerts"].await_args.args[0]
    await _row(pool, "rust", landing)
    reason, why = await _refusal(pool, landing)
    assert reason == "owner" and why.startswith("0 of the owner rows "), why
    assert f"set k2:{landing} rust" in state["alerts"].await_args.args[0]
    async with pool.acquire() as conn:
        assert await conn.fetchval(f"SELECT count(*) FROM {table}") == 0, "a refusal wrote"
    await _row(pool, None, landing)

    assert await _set_rust(landing) == 0
    await _one(landing)()
    entry = await _last_live(pool)
    assert entry is not None and "refused" not in entry["answer"], entry
    async with pool.acquire() as conn:
        assert await conn.fetchval(f"SELECT count(*) FROM {table}") == 1
    claimed = await _owner_rows(pool, owners)
    assert sorted(claimed) == sorted(owners)
    assert await _set_rust(landing) == 0
    assert await _owner_rows(pool, owners) == claimed, "run again, it changes nothing"


@pytest.mark.asyncio
@pytest.mark.parametrize("landing, missing, stand", [
    ("categories", CATALOGUE_OWNERS[0], 1), ("offers", "owner:app.inventory_history", 5),
    ("stocks", "owner:bronze.offers", 5), (ORDERS, "owner:app.order_backfill_misses", 3),
    (BUYERS, f"owner:{VERDICTS}", 2)])
async def test_the_worker_checks_every_owner_row_of_the_chain(live, landing, missing, stand):
    """A table the landing never writes included. Kills: a live write of a
    chain that has not latched whole, or one that checks only the tables its
    own landing writes."""
    from core.write_chains import LANDING_CHAINS

    pool, _ = live
    async with pool.acquire() as conn:
        await conn.executemany(
            "INSERT INTO meta.chain_watermarks (key, value, updated_at) "
            "VALUES ($1, '2001-01-01T00:00:00+00:00', now()) ON CONFLICT (key) DO NOTHING",
            [(f"owner:{t}",) for t in LANDING_CHAINS[landing].CHAIN_TABLES])
        await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = $1", missing)
    await _row(pool, "rust", landing)
    reason, why = await _refusal(pool, landing)
    assert reason == "owner" and why.startswith(f"{stand} of the owner rows "), why


@pytest.mark.asyncio
async def test_a_database_at_another_revision_is_waited_out_never_refused(live, monkeypatch):
    """Steps 5a and 5b: while `meta.alembic_version` is not the worker's
    build's, as between a deploy's migration and the worker's new image, the
    worker claims nothing and the batch is left with it; with the revision
    back, the worker writes it, however late, and the next batch too. Kills:
    a worker that answers `revision` (a refusal, which nobody writes since
    5b), or claims a batch it then cannot answer as its build was proven to."""
    pool, _ = live
    from core.store import AnalyticsStore

    monkeypatch.setattr(k2_executor, "WAIT_S", 2.0)
    await _seed(pool)
    await _row(pool, "rust")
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
    await _row(pool, "rust")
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
    when the batch was not left with it (no `waits`: one journalled before step
    5b)."""
    pool, _ = live
    await _seed(pool)
    await _row(pool, "rust")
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
async def test_a_row_that_says_python_is_refused_and_nothing_is_written(live):
    """Only a web from before step 5c can mean it, and it writes the batch
    itself: the worker must not write beside it. Kills: a worker that writes
    whatever its row says, and a refusal of this build's batch in silence."""
    from core.store import AnalyticsStore

    pool, state = live
    await _seed(pool)
    await _row(pool, "python")
    before = await dictionary._rows(pool, LIVE)
    assert (await _refusal(pool, LANDING))[0] == "switch"
    assert await dictionary._rows(pool, LIVE) == before
    assert state["alerts"].await_args.kwargs["conditions"] == [k2_executor.REFUSED_CONDITION]
    await _row(pool, "rust")
    assert await AnalyticsStore().upsert_expense_types([{"id": 1, "name": "Ще новіша"}]) == 1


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


async def _written(pool, case: Case, text: str, tmp_path, prepare=None):
    """The batch through its step's call and the worker, from the seed and
    `prepare` after it: the call's answer, the tables, and the live row."""
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")
    await _seed(pool, case=case)
    if prepare is not None:
        await prepare(pool)
    await _row(pool, "rust", case.landing)
    return await case.harness._door(path), await case.rows(pool), await _last_live(pool)


def _products(*payloads: Dict[str, Any]) -> str:
    return json.dumps(list(payloads), ensure_ascii=False)


@pytest.mark.asyncio
async def test_with_captures_off_neither_side_keeps_the_history(
        live, pythons, tmp_path, monkeypatch):
    """`KS_ANALYTICS_CAPTURES=off`, each side reading its own environment:
    the history stays as seeded and nothing is stamped. Kills: a worker that
    keeps the history whatever the switch says."""
    pool, state = live
    _stop(state["worker"])
    state["worker"] = _start_worker({CAPTURES: "off"})
    monkeypatch.setenv(CAPTURES, "off")
    text = _products({"id": 1, "name": "Нова назва", "price": 2.5}, {"id": 3, "name": "Новий"})

    python, by_python, _ = pythons
    handed, by_rust, entry = await _written(pool, PRODUCTS, text, tmp_path)
    assert handed == python == {"written": 2}
    assert entry is not None and entry["answer"] == {"products": 2}, entry
    assert by_rust == by_python
    assert by_rust["capture"] is None
    seeded_at = _seeded_at(catalogue)
    assert [(v[0], v[1], v[6]) for v in by_rust["history"]] == [
        (1, seeded_at, False), (2, seeded_at, False), (900, seeded_at, False)]


async def _sixty_live_versions_bronze_lacks(pool, count: int = 60) -> None:
    """`count` products the history holds live and `bronze.products` lacks:
    with 900 retired, sixty are 61 tombstones of 63 held live, over the
    guard's 50."""
    async with pool.acquire() as conn:
        await conn.execute(
            f"INSERT INTO {VERSIONS} (product_id, known_from, name, brand, category_id, "
            f"row_hash, is_deleted) SELECT v.id, $1, v.name, v.brand, v.category_id, "
            f"{_row_hash('v')}, false FROM (SELECT g AS id, 'Gone ' || g AS name, "
            "NULL::text AS brand, NULL::int AS category_id "
            "FROM generate_series(5000, 4999 + $2::int) AS g) v", _seeded_at(catalogue), count)


# What the guard's refusal names a person to run: Python's then, the worker's now.
PYTHONS_LEVER = "accepted with guard=False (pg_catalogue_write._capture_versions)"
THE_WORKERS_LEVER = ("accepted, once, by "
                     "`ks-worker catalogue-versions --accept-mass-retirement`")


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
        live, pythons, tmp_path, prepare, says):
    """The write lands and answers on both sides; the history writes nothing
    and its stamp counts a refused self-check in Python's words. Kills: a
    worker that keeps a history Python refuses, refuses the write with it, or
    stamps it as a plain failure (the watch tells the two apart)."""
    pool, _ = live
    text = _products({"id": 1, "name": "Нова назва"})

    python, by_python, _ = pythons
    handed, by_rust, entry = await _written(
        pool, PRODUCTS, text, tmp_path, prepare)
    assert handed == python == {"written": 1}
    assert entry is not None and entry["answer"] == {"products": 1}, entry
    # Python's own words but the lever they end on, which went with it.
    stamped = tuple(said.replace(PYTHONS_LEVER, THE_WORKERS_LEVER) if isinstance(said, str)
                    else said for said in by_python["capture"])
    assert by_rust == {**by_python, "capture": stamped}
    attempted, ok_at, failures, error, rows = by_rust["capture"]
    assert (attempted, ok_at, failures, rows) == ("<capture>", None, 1, None)
    assert error.startswith("self_check: CaptureRefused: " + says), error


@pytest.mark.asyncio
@pytest.mark.parametrize("lacking, kept", [(49, True), (50, False)],
                         ids=["fifty retired at once", "fifty-one"])
async def test_the_history_keeps_fifty_retirements_at_once_and_refuses_one_more(
        live, tmp_path, lacking, kept):
    """Product 900 is retired beside `lacking` others. Kills: a guard off by
    one, which holds back a retirement it should keep, or lets one through."""
    pool, _ = live
    _, after, _ = await _written(
        pool, PRODUCTS, _products({"id": 1, "name": "Нова назва"}), tmp_path,
        lambda pool: _sixty_live_versions_bronze_lacks(pool, lacking))
    tombstones = [v for v in after["history"] if v[6]]
    assert len(tombstones) == (lacking + 1 if kept else 0)
    assert after["capture"][2] == (0 if kept else 1)


async def _versions_stored_one_bit_off(pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            f"CREATE OR REPLACE FUNCTION {REFUSING}() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN NEW.row_hash := NEW.row_hash # 1; RETURN NEW; END $$")
        await conn.execute(
            f"CREATE TRIGGER k2_live_test_refuses BEFORE INSERT ON {VERSIONS} FOR EACH ROW "
            f"EXECUTE FUNCTION {REFUSING}()")


async def _versions_refused_outright(pool) -> None:
    await _refuse(pool, VERSIONS, "P0001")


@pytest.mark.asyncio
@pytest.mark.parametrize("prepare, says", [
    (_versions_stored_one_bit_off, "self_check: CaptureRefused: self-check: "),
    (_versions_refused_outright, "refused by the test"),
], ids=["what a run wrote is not what it meant to", "Postgres refuses a version"])
async def test_a_history_that_fails_as_it_is_written_keeps_nothing_and_costs_the_write_nothing(
        live, tmp_path, prepare, says):
    """Kills: a run whose own check after it is never asked, a history half
    kept, a products write refused with its history, and a plain failure
    stamped as a refused self-check (the watch tells the two apart)."""
    pool, _ = live
    try:
        handed, after, entry = await _written(
            pool, PRODUCTS, _products({"id": 1, "name": "Нова назва"}), tmp_path, prepare)
    finally:
        await _forget_refusals(pool)
    assert handed == {"written": 1}
    assert entry is not None and entry["answer"] == {"products": 1}, entry
    assert [(v[0], v[1]) for v in after["history"]] == [
        (i, _seeded_at(catalogue)) for i in (1, 2, 900)], "a version was kept"
    _, ok_at, failures, error, _ = after["capture"]
    assert (ok_at, failures) == (None, 1) and says in error, error
    assert error.startswith("self_check: ") == says.startswith("self_check: "), error


def _accept(*args: str) -> Tuple[int, str]:
    """`ks-worker catalogue-versions …`, as a person runs it: the worker's own
    binary and login. Its exit code and what it prints."""
    env = dict(os.environ)
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    ran = subprocess.run([os.environ["KS_RUST_WORKER_BIN"], "catalogue-versions", *args],
                         capture_output=True, text=True, timeout=60, env=env)
    return ran.returncode, ran.stdout.strip()


@pytest.mark.asyncio
async def test_a_mass_retirement_is_kept_once_a_person_accepts_it(live, tmp_path):
    """Kills: a guard nobody can lift, which would leave the catalogue without
    a history from the first real mass retirement on, and a command that lifts
    it without being told to."""
    pool, _ = live
    _, refused, _ = await _written(
        pool, PRODUCTS, _products({"id": 1, "name": "Нова назва"}), tmp_path,
        _sixty_live_versions_bronze_lacks)
    assert refused["capture"][2] == 1
    assert _accept() == (2, "") and (await PRODUCTS.rows(pool)) == refused

    # Sixty-one gone and one renamed.
    assert _accept("--accept-mass-retirement") == (0, '{"catalogue_versions":62}')
    accepted = await PRODUCTS.rows(pool)
    assert len([v for v in accepted["history"] if v[6]]) == 61
    attempted, ok_at, failures, error, _ = accepted["capture"]
    assert (attempted, ok_at, failures, error) == ("<capture>", "<capture>", 0, None)


@pytest.mark.asyncio
async def test_accepting_a_mass_retirement_accepts_nothing_else(live, tmp_path):
    """Kills: a command that lifts the self-check together with the guard."""
    pool, _ = live
    await _written(pool, PRODUCTS, _products({"id": 1, "name": "Нова назва"}), tmp_path,
                   _a_hash_edited_by_hand)
    code, said = _accept("--accept-mass-retirement")
    assert code == 1 and "row_hash is not " in json.loads(said)["error"], said
    assert not [v for v in (await PRODUCTS.rows(pool))["history"] if v[6]]


@pytest.mark.asyncio
async def test_a_record_nobody_can_read_is_refused_and_written_by_nobody(live):
    """Kills: a worker that writes the catalogue over a record it cannot read,
    guessing which instants were the chain's. Since categories left the
    reserve (2026-12-13) the refusal is nobody's write: `BatchRefused`, the
    chain as it was. Python's writer refused the same record the same way."""
    pool, _ = live
    from core.store import AnalyticsStore

    await _seed(pool, case=CATEGORIES)
    async with pool.acquire() as conn:
        await conn.execute("UPDATE meta.chain_watermarks SET value = 'not a record' "
                           "WHERE key = 'writes:bronze.categories'")
    before = await _chain6(pool, tree)
    await _row(pool, "rust", "categories")
    with pytest.raises(k2_executor.BatchRefused):
        await AnalyticsStore().upsert_categories([{"id": 1, "name": "Нова"}])
    entry = await _last_live(pool)
    assert entry is not None and entry["answer"]["reason"] == "write", entry
    assert entry["answer"]["refused"].startswith("WriteRecordUnreadable: not JSON"), entry
    assert await _chain6(pool, tree) == before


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
async def test_the_movements_take_their_ids_from_the_live_allocator_never_moved_back(
        live, pythons, tmp_path):
    """An allocator already ahead of every stored id stays ahead, on both
    sides. Kills: a worker that allocates from a sequence of its own, puts the
    floor on `MAX(id)` alone, or names its movements itself."""
    pool, _ = live

    async def ahead(pool) -> None:
        async with pool.acquire() as conn:
            await conn.execute(f"SELECT setval('{stockroom.LIVE_SEQUENCE}', 500, true)")

    text = json.dumps([{"id": 1, "quantity": 9}, {"id": 12, "quantity": 2}])
    python, by_python, _ = pythons
    handed, by_rust, entry = await _written(
        pool, STOCKS, text, tmp_path, ahead)
    assert handed == python == {"written": 2}
    assert entry is not None and entry["answer"] == {"stocks": 2}, entry
    assert by_rust == by_python
    assert [(m[0], m[1], m[3]) for m in by_rust["movements"]] == [
        (501, 1, "stock_in"), (502, 12, "initial")]
    assert by_rust["allocator"] == (502, True)


@pytest.mark.asyncio
async def test_an_offer_postgres_refuses_a_value_of_costs_itself_alone(live, tmp_path):
    """A data error nothing foresaw: the batch is rolled back and written offer
    by offer. Kills: a worker that gives the whole map up for one offer, or
    counts the one that did not land."""
    pool, _ = live
    try:
        handed, after, entry = await _written(
            pool, OFFERS, json.dumps([{"id": i, "product_id": 7} for i in (70, 71, 72)]),
            tmp_path, lambda pool: _refuse(pool, variants.LIVE, "22023", 71))
    finally:
        await _forget_refusals(pool)
    assert handed == {"written": 2}
    assert entry is not None and entry["answer"] == {"offers": 2}, entry
    assert [row[0] for row in after["offers"] if 70 <= row[0] < 80] == [70, 72]


@pytest.mark.asyncio
async def test_a_new_offers_first_movement_names_the_product_the_worker_wrote_for_it(
        live, pythons):
    """One inventory step: the stock levels read the offers the worker has just
    written. Kills: a live stock write that reads the offers as they stood
    before their write."""
    pool, _ = live
    from core.store import AnalyticsStore

    offers = [{"id": 70, "product_id": 7, "sku": "NEW-70"}]
    stocks = [{"id": 70, "quantity": 3, "sku": "NEW-70", "price": 12.5}]
    await _seed(pool, case=STOCKS)
    for landing in ("offers", "stocks"):
        await _row(pool, "rust", landing)
    store = AnalyticsStore()
    counts = (await store.upsert_offers(offers), await store.upsert_stocks(stocks))
    after = await STOCKS.rows(pool)
    assert (counts, after) == pythons[:2] and counts == (1, 1)
    assert [m[1:4] for m in after["movements"]] == [(70, 7, "initial")]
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
    try:
        return await _landed(json.loads(path.read_text(encoding="utf-8")),
                             force_update="--force-update" in flags,
                             skip_products="--skip-products" in flags)
    except Exception as exc:  # the order step's failure
        return {"error": f"{type(exc).__name__}: {exc}"}


async def _landed(payloads: List[Dict[str, Any]], *, force_update: bool = False,
                  skip_products: bool = False) -> Dict[str, Any]:
    from core.sync_service import land_orders

    result, expenses = await land_orders(payloads, force_update=force_update,
                                         skip_products=skip_products)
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
        live, pythons, tmp_path, label, text, flags, expected):
    pool, state = live
    python, by_python, python_marks = pythons
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")
    # A batch the worker narrows was written by Python without the order it
    # cannot read: that order, answered as refused, is the one difference.
    narrowed = ORDERS_NARROWED.get(label, {})
    if narrowed:
        assert not python["refused"], f"{label}: keep the batch to the one refusal"
        python = {**python, "failed": python["failed"] + len(narrowed),
                  "unparseable": python["unparseable"] + len(narrowed),
                  "refused": [[oid, why] for oid, why in narrowed.items()]}

    await _seed_orders(pool)
    await _row(pool, "rust", ORDERS)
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
        assert entry["marks"] == WRITTEN, entry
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


async def _written_orders(pool, batch: List[Dict[str, Any]], *, force_update: bool = False):
    """The batch through the order step's write and the worker, from the seed:
    the answer, chain 3 after it and the live row."""
    await _seed_orders(pool)
    await _row(pool, "rust", ORDERS)
    handed = await _landed(batch, force_update=force_update)
    return handed, await _chain3(pool), await _last_live(pool)


@pytest.mark.asyncio
async def test_a_header_rewritten_as_it_stands_archives_nothing(live, pythons):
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
    python, by_python, _ = pythons
    handed, by_rust, entry = await _written_orders(
        pool, [same, behind], force_update=True)
    assert handed == python
    assert python["changed_ids"] == [3, 2]
    assert by_rust == by_python
    assert entry is not None and "refused" not in entry["answer"], entry
    fresh = [v for v in by_rust["versions"] if v[1] != "baseline"]
    assert [(v[0], v[1]) for v in fresh] == [(2, "change")]


@pytest.mark.asyncio
async def test_an_orders_batch_older_than_the_wait_is_never_the_workers(live):
    """Kills: a worker back from a stop writing an old batch of orders over a
    newer one, when the batch was not left with it (no `waits`: one
    journalled before step 5b)."""
    pool, _ = live
    await _seed_orders(pool)
    await _row(pool, "rust", ORDERS)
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


async def _order_step(pool, batch: List[Dict[str, Any]]) -> Tuple[Any, ...]:
    """What an order step reads after its write, through the worker."""
    from core.store import AnalyticsStore
    from core.sync_service import SyncService

    await _seed_orders(pool)
    await _row(pool, "rust", ORDERS)
    service = SyncService(AnalyticsStore())
    changed: List[int] = []
    counted = await service._upsert_orders_with_expenses(batch, changed_ids_out=changed)
    return (counted, changed, service._last_refused, service._last_refused_ids,
            service._last_unparseable)


@pytest.mark.asyncio
async def test_a_newer_order_committed_while_the_worker_waited_stands(live):
    """The discount backfill writes an order without the heavy-job lock and
    leans on this one: the decision is read `FOR UPDATE`, so a newer version
    committed while the worker waits is read after it commits, and the older
    payload is skipped. Kills: the decision read unlocked, whose upsert then
    waits on the same row and writes over it."""
    pool, _ = live
    await _seed_orders(pool)
    await _row(pool, "rust", ORDERS)
    newer = datetime(2026, 3, 1, tzinfo=timezone.utc)
    other = await asyncpg.connect(DSN)
    try:
        held = other.transaction()
        await held.start()
        await other.execute(f"UPDATE {sales.LIVE} SET status_id = 21, updated_at = $1 "
                            "WHERE id = 1", newer)
        write = asyncio.ensure_future(_landed([sales._order(1)]))
        for _ in range(400):
            if await other.fetchval(      # somebody waits for this very transaction
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
                    "AND transactionid = pg_current_xact_id()::xid)"):
                break
            await asyncio.sleep(0.025)
        assert not write.done(), "the worker never waited on the row"
        await held.commit()
        answer = await asyncio.wait_for(write, 30)
    finally:
        await other.close()
    row = await pool.fetchrow(f"SELECT status_id, updated_at FROM {sales.LIVE} WHERE id = 1")
    assert (answer["changed_ids"], answer["skipped_unchanged"]) == ([], 1)
    assert tuple(row) == (21, newer)


@pytest.mark.asyncio
async def test_an_order_python_refuses_costs_that_order_alone_in_pythons_words(live, pythons):
    """The worker writes the rest of the batch and answers the order Python
    refuses in Python's words: the step's ledger of refusals, which the
    repairs write into `app.order_backfill_misses`, is the same whoever
    wrote. Kills: a worker that leaves the batch to Python, or words a
    refusal Python words otherwise."""
    pool, _ = live
    batch = [sales._order(70), sales._order(71, source_id=None),
             sales._order(72, grand_total=1e10)]
    read = await _order_step(pool, batch)
    after = await _chain3(pool)
    assert (read, after) == pythons[:2]
    assert read[1] == [70]
    assert read[3] == (
        (71, "source_id is NULL"),
        (72, "grand_total=10000000000.0 does not fit NUMERIC(12,2): it must round to under "
             "10^10"))
    entry = await _last_live(pool)
    assert entry is not None and "refused" not in entry["answer"], entry
    assert entry["answer"]["refused_orders"] == [[oid, why] for oid, why in read[3]]


@pytest.mark.asyncio
async def test_a_capture_that_fails_is_stamped_and_the_write_carries_on(live, pythons):
    """Postgres refuses the kept deletions on both sides: the expenses are
    deleted and every row written, nothing kept, and the capture's row
    stamped failed, in each side's own words, inside the write's transaction.
    Kills: a worker that refuses the batch over its capture, or leaves the
    failure unstamped."""
    pool, _ = live
    batch = [sales._order(1, expenses=[sales.STORED_9001]), sales._order(2, expenses=[])]

    python, by_python, _ = pythons
    await _seed_orders(pool)
    await _refuse(pool, DELETIONS, "P0001")
    try:
        await _row(pool, "rust", ORDERS)
        handed, by_rust = await _landed(batch), await _chain3(pool)
    finally:
        await _forget_refusals(pool)
    assert handed == python
    assert python["expenses_deleted"] == 3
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
async def test_the_order_step_reads_the_workers_answer_as_its_own(live, pythons):
    """What every order step reads after the write — the counts, the ids
    written, the refusals and the unparseable — is the same whoever wrote,
    for a batch that writes headers, replaces lines, deletes and keeps
    expenses, skips one and archives versions. Kills: an answer the step
    reads otherwise than the writer's return."""
    pool, _ = live
    batch = [sales._order(1, updated_at="2026-01-02T00:00:00Z", expenses=[sales.STORED_9001]),
             sales._order(2, expenses=[]), sales._order(70, expenses=[sales._cost(9701, 12)]),
             sales._order(3, updated_at="2026-01-04T00:00:00Z")]
    read = await _order_step(pool, batch)
    after = await _chain3(pool)
    assert (read, after) == pythons[:2]
    assert read[:2] == ((4, 2), [1, 2, 70])
    entry = await _last_live(pool)
    assert entry is not None and "refused" not in entry["answer"], entry
    assert entry["answer"]["expenses_deleted"] == 3, entry
    assert [k[0] for k in after["kept"]] == [9002, 9003, 9004]


@pytest.mark.asyncio
async def test_with_captures_off_neither_side_keeps_the_deleted_expenses(
        live, pythons, monkeypatch):
    """`KS_ANALYTICS_CAPTURES=off`, each side reading its own environment:
    the expenses are deleted, nothing is kept and nothing stamped. Kills: a
    worker that keeps the deletions whatever the switch says."""
    pool, state = live
    _stop(state["worker"])
    state["worker"] = _start_worker({CAPTURES: "off"})
    monkeypatch.setenv(CAPTURES, "off")
    batch = [sales._order(1, expenses=[sales.STORED_9001]), sales._order(2, expenses=[])]
    python, by_python, _ = pythons
    handed, by_rust, entry = await _written_orders(pool, batch)
    assert handed == python
    assert python["expenses_deleted"] == 3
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
    counted rather than written."""
    from core import sync_service
    from core.keycrm import KeyCRMClient
    from core.store import AnalyticsStore
    from core.sync_service import SyncService

    client = KeyCRMClient(api_key="contract-only")
    write = sync_service.land_buyers
    landed: List[List[Any]] = []

    async def land(answers, *, skipped_out):
        try:
            return await write(answers, skipped_out=skipped_out)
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


async def _refuse(pool, table: str, sqlstate: str, row: Optional[int] = None) -> None:
    """Postgres refuses every row inserted into `table`, or the row of id
    `row` alone, with `sqlstate`: a trigger."""
    async with pool.acquire() as conn:
        await conn.execute(
            f"CREATE OR REPLACE FUNCTION {REFUSING}() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN IF TG_ARGV[1] = '' OR to_jsonb(NEW)->>'id' = TG_ARGV[1] THEN "
            "RAISE EXCEPTION 'refused by the test' USING ERRCODE = TG_ARGV[0]; END IF; "
            "RETURN NEW; END $$")
        await conn.execute(
            f"CREATE TRIGGER k2_live_test_refuses BEFORE INSERT ON {table} FOR EACH ROW "
            f"EXECUTE FUNCTION {REFUSING}('{sqlstate}', '{'' if row is None else row}')")


async def _forget_refusals(pool) -> None:
    async with pool.acquire() as conn:
        for table in (VERDICTS, customers.LIVE, DELETIONS, variants.LIVE, VERSIONS):
            await conn.execute(f"DROP TRIGGER IF EXISTS k2_live_test_refuses ON {table}")
        await conn.execute(f"DROP FUNCTION IF EXISTS {REFUSING}()")


async def _written_buyers(pool, payloads: List[Any], prepare=None, seeded_out=None):
    """The answers through the buyers step and the worker, from the seed and
    `prepare` after it: the step's answer, chain 4 after it, the marks it
    raised, and the live row. `seeded_out` gets chain 4 as the run starts."""
    await _seed_buyers(pool)
    if prepare is not None:
        await prepare(pool)
    if seeded_out is not None:
        seeded_out.append(await _chain4(pool))
    try:
        await _row(pool, "rust", BUYERS)
        before = await _signal(pool)
        answered = await _buyers_step(payloads)
        return (answered, await _chain4(pool),
                (await _signal(pool) or 0) - (before or 0), await _last_live(pool))
    finally:
        await _forget_refusals(pool)


# "The shadow refuses" and "skips" are the names the recorded answers are kept
# under (`tests/helpers/k2_golden.py`): the worker does, and did first in the
# shadow it was proven on.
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
async def test_the_worker_writes_the_buyers_live_as_python_writes_them(
        live, pythons, label, text):
    pool, state = live
    payloads = json.loads(text)
    seeded: List[Any] = []
    python, by_python, python_marks = pythons
    handed, by_rust, rust_marks, entry = await _written_buyers(pool, payloads, seeded_out=seeded)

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
    assert entry["marks"] == WRITTEN, entry


@pytest.mark.asyncio
async def test_a_renamed_buyer_is_decided_again_and_a_humans_verdict_kept(live, pythons):
    """1003 renamed, decided from its new name; 1000 a human's, kept; 1001's
    rules older, decided again; 1002's equal, kept with its instant; 900 never
    served, kept. Kills: a worker that rewrites a human's verdict or an equal
    one, keeps a verdict of a name its buyer no longer holds, or skips one of
    older rules."""
    from core.gender import RULES_VERSION

    pool, _ = live
    batch = [customers.buyer_payload(i) for i in range(3)] + [
        {"id": 1003, "full_name": "Іван Петренко", "phone": ["+380500000003"]}]
    python, by_python, python_marks = pythons
    handed, by_rust, rust_marks, entry = await _written_buyers(pool, batch)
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
async def test_verdicts_postgres_refuses_are_marked_stale_beside_the_buyers(live, pythons):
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

    python, by_python, python_marks = pythons
    handed, by_rust, rust_marks, entry = await _written_buyers(pool, batch, refused)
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
async def test_a_portion_postgres_refuses_a_value_of_is_written_buyer_by_buyer(live, pythons):
    """A data error the parse could not foresee (SQLSTATE 22023, from a
    trigger): the portion rolls back and is written again buyer by buyer, the
    buyer refused skipped, on both sides alike — four transactions, three
    written, three marks. Kills: a worker that refuses the batch, writes the
    portion round the buyer, or counts the skip otherwise."""
    pool, _ = live
    batch = [customers.buyer_payload(i) for i in range(4)]

    async def refused(pool) -> None:
        await _refuse(pool, customers.LIVE, "22023", row=1001)

    python, by_python, python_marks = pythons
    handed, by_rust, rust_marks, entry = await _written_buyers(pool, batch, refused)
    assert handed == python
    assert (python["written"], python["skipped"]) == (3, [1001])
    assert by_rust == by_python and by_rust["instants"] == 3
    assert rust_marks == python_marks == 3
    assert entry is not None and entry["answer"] == {"buyers": 3, "skipped": [1001]}, entry


@pytest.mark.asyncio
async def test_an_error_that_is_no_buyers_refuses_the_portion_whole(live):
    """A trigger's error, as a constraint's or a timeout's: no buyer's value
    is to blame. Kills: a portion written again buyer by buyer over it, each
    buyer then skipped by name, and the step told it went well."""
    pool, state = live
    seeded: List[Any] = []
    handed, after, marks, entry = await _written_buyers(
        pool, [customers.buyer_payload(i) for i in range(3)],
        lambda pool: _refuse(pool, customers.LIVE, "P0001"), seeded)
    assert entry is not None and entry["answer"]["reason"] == "write", entry
    _refused_alone(state, handed, "a trigger's error")
    assert (handed["written"], handed["stamped"], handed["skipped"]) == (0, 0, [])
    assert _data(after) == _data(seeded[0]) and marks == 0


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
async def test_the_admins_sync_of_every_buyer_is_written_as_python_writes_it(
        live, pythons, monkeypatch):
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
    await _seed_buyers(pool)
    await _row(pool, "rust", BUYERS)
    before = await _signal(pool)
    outcome = await admin._sync_all_buyers(store)
    chain, marks = await _chain4(pool, batches=3), (await _signal(pool) or 0) - (before or 0)
    assert (outcome, chain, marks) == pythons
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
    _stop(state["worker"])
    monkeypatch.setattr(k2_executor, "WAIT_S", 1.0)
    left = await write()
    assert str(left.get("error", "")).startswith("BatchWaits"), left
    return await _last_live(pool)


@pytest.mark.asyncio
async def test_a_batch_left_with_the_worker_holds_its_step_and_is_written_late_at_any_age(
        live, pythons, tmp_path, monkeypatch):
    """Kills: Python writing a batch the worker did not answer in time, a
    second batch journalled beside the first, a step that asks KeyCRM while
    one waits, a worker that leaves an old batch left with it unwritten, and
    a late answer never collected."""
    pool, state = live
    from core import sync_service
    from core.store import AnalyticsStore

    path = tmp_path / "payloads.json"
    path.write_text(staff.BATCHES[0][1], encoding="utf-8")
    _, by_python, _ = pythons
    await _seed(pool, case=MANAGERS)
    seeded = await MANAGERS.rows(pool)
    await _row(pool, "rust", MANAGERS.landing)
    entry = await _left_with_a_stopped_worker(
        pool, state, monkeypatch, lambda: staff._door(path))
    assert not entry["claimed"] and not entry["answered"], entry
    assert set(entry["marks"]) == {k2_executor.WAITS, k2_executor.LEFT}, entry
    assert await MANAGERS.rows(pool) == seeded, "Python wrote what it left with the worker"

    again = await staff._door(path)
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
    assert "written" in await staff._door(path)
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT count(*) FROM meta.k2_journal WHERE live AND answer ? 'left'") == 0, (
            "the late answer was never collected")
    state["alerts"].assert_not_awaited()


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
        live, pythons, tmp_path, monkeypatch):
    """A deploy that lands between the worker's claim and its stamp. Kills: a
    claim left by a worker that is gone holding its landing until a person
    acts, a worker that takes over a claim without `waits`, and the late
    answer never collected."""
    pool, state = live
    path = tmp_path / "payloads.json"
    path.write_text(staff.BATCHES[0][1], encoding="utf-8")
    _, by_python, _ = pythons
    await _seed(pool, case=MANAGERS)
    await _row(pool, "rust", MANAGERS.landing)
    entry = await _left_with_a_stopped_worker(
        pool, state, monkeypatch, lambda: staff._door(path))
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
    held = await staff._door(path)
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
    assert "written" in await staff._door(path)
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
    await _row(pool, "rust", MANAGERS.landing)
    locker = await pool.acquire()
    try:
        held = locker.transaction()
        await held.start()
        await locker.execute(f"LOCK TABLE {staff.LIVE} IN ACCESS EXCLUSIVE MODE")
        handed = asyncio.create_task(staff._door(path))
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
        live, pythons, tmp_path, monkeypatch):
    """Kills: what the late write changed lost to the adaptive backoff, which
    reads the step's `changed_ids`."""
    pool, state = live
    _, text, flags, _ = next(b for b in ORDER_BATCHES
                             if b[3] == sales.WRITES and b[2] == sales.PLAIN and b[1] != "[]")
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")
    python, _, _ = pythons
    assert python["changed_ids"], "a batch that writes"

    await _seed_orders(pool)
    await _row(pool, "rust", ORDERS)
    entry = await _left_with_a_stopped_worker(
        pool, state, monkeypatch, lambda: _orders(path, flags))
    state["worker"] = _start_worker()
    await _wait_answered(pool, entry["id"])
    monkeypatch.setattr(k2_executor, "WAIT_S", 30.0)
    again = await _orders(path, flags)
    assert sorted(again["changed_ids"]) == sorted(python["changed_ids"]), again
