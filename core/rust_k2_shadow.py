"""К2's shadow: seeded once, judged every night (the Rust plan, revision 4,
К2 step 3).

WHAT IS COMPARED

Every К2 landing table against the shadow the Rust worker writes beside it
from the journal of what Python's writers were handed (`core/k2_journal.py`,
`rust/crates/ks-worker/src/k2_replay.rs`): thirteen pairs, tolerance zero, by
the columns their harnesses compare (`tests/integration/test_rust_k2_*.py`) —
every column but the write's own clock (`mirrored_at`, `synced_at`, `set_at`,
a movement's id and `recorded_at`) and what another writer keeps:

- `bronze.managers`' order statistics (`first_order_date`, `last_order_date`,
  `order_count`), which `update_manager_stats` writes, not the landing;
- a manager a person classified after the seed
  (`pg_managers_write.set_classification`, `POST /api/managers/{id}/
  retail-status`): its row and its intervals are left out and named, because
  the journal carries no person.

Categories and products are compared with whether each row is carried —
stamped at its table's last full write, the `last_ok_at` of its state row —
or retired, each side by its own clock. The stock movements are those
recorded since the seed, in their order, ids apart: each side draws its own.

WHEN THE TWO ARE COMPARABLE

Only when nothing writes either. The night holds the leases (К0) of every
scheduler job whose run reaches a К2 writer (`WRITERS`), so none of them runs
meanwhile — the scheduler skips them, `lease_held`, and the next tick asks
again — then waits for the worker to replay everything journalled, then takes
the worker's own lease, `k2:shadow`, and reads both sides in one snapshot. An
attempt that cannot take the leases, or whose worker does not catch up,
compares nothing and waits for the next one.

A path that writes a К2 table outside those jobs is not held, and a run of
one shows as the rows it wrote: the UTM comment restore
(`pg_orders_write.restore_manager_comments`), which is not journalled either,
and the admin's sync of every buyer (`web/routes/api/admin._sync_all_buyers`),
which is since step 5c, when it runs while a night compares. The remedy is a
new seed.

THE SEED

`python -m core.rust_k2_shadow seed`, as the web container's login, after
`KS_WORKER_SHADOW` lists `k2` on web and on the worker. Under the same
leases, in one transaction: the shadows become copies of the live tables (the
movements' shadow starts empty), their state rows copies of the live ones,
every batch journalled so far is stamped as before the seed, the journal's
count of lost batches goes back to zero, and `SEED_KEY` records the instant
and the last live movement. The worker replays nothing before it.

WHEN IT RUNS

At 02:40, 03:40 and 04:40 Kyiv, after the night's inventory snapshot and
before the 05:15 status refresh. The first attempt that compares everything,
or finds a difference, journals the night as layer `rust_k2_shadow`; the last
journals what it has. Every finding is WARN, read in the 09:00 digest, never
a page; the batches the worker refused are INFO beside them. After a
journalled night the journal loses every batch the previous journalled night
had already compared — and, whatever the night compared, every live batch
without `waits` nobody answered for `ORPHAN_AGE_S`, and every payload no
batch names: the bound `core/k2_journal.py` declares. A live batch left with
the worker (`waits`) and not yet answered is never deleted: the worker
writes it at any age.
"""
from __future__ import annotations

import asyncio
import json
import logging
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from core import k2_executor, k2_journal
from core.job_lease import lease_key

logger = logging.getLogger(__name__)

LAYER = "rust_k2_shadow"
SEED_KEY = "rust_shadow:k2:seed"
REPLAY_LEASE = "k2:shadow"
STATE_PREFIX = "rust_shadow."
JOURNAL_STATE = k2_journal.STATE
APPLICATION_NAME = "ks-k2-shadow"

# Every scheduler job whose run reaches a К2 writer: the minute's sync
# (orders, buyers, and the managers', catalogue's and inventory's steps), the
# weekly full sync, and the four that write orders by id.
WRITERS = ("incremental_sync", "full_sync_weekly", "order_gap_backfill",
           "order_status_refresh", "halfwritten_repair", "dq_reconciliation")

KYIV = ZoneInfo("Europe/Kyiv")
ATTEMPT_HOURS = "2-4"
ATTEMPT_MINUTE = 40
FINAL_HOUR = 4
# How long an attempt waits for the writers' leases, then for the worker.
FREEZE_WAIT_S = 120.0
DRAIN_WAIT_S = 240.0
POLL_S = 2.0
MAX_SAMPLES = 10

BASELINE_NOTE = "baseline frozen from managers.is_retail"

# A live batch without `waits` that nobody answered in an hour is no hand-over
# any more: the worker claims one only while it is younger than
# `k2_executor.WAIT_S` (30 s), and answers a claim within its retries
# (`k2_live::RETRY_BUDGET`, 45 s) and its write's statement timeouts (120 s at
# most); Python stops waiting on one after `WAIT_S + CLAIM_WAIT_S` (150 s).
# One that old is a step 4 batch web gave up on, or one journalled before
# step 5b and never claimed: pruned, so they do not accumulate.
ORPHAN_AGE_S = 3600.0


@dataclass(frozen=True)
class Pair:
    """A live table, its shadow, how a row is named and what is compared."""
    live: str
    key: Tuple[str, ...]
    columns: Tuple[str, ...]
    # Carried or retired by the table's own state row (categories, products).
    clock: bool = False

    @property
    def shadow(self) -> str:
        return self.live + "_rust"


MANAGERS = "bronze.managers"
CLASSIFICATIONS = "app.manager_classifications"

PAIRS: Tuple[Pair, ...] = (
    Pair("bronze.expense_types", ("id",), ("id", "name", "alias", "is_active")),
    Pair(MANAGERS, ("id",), ("id", "name", "email", "status", "is_retail")),
    Pair(CLASSIFICATIONS, ("manager_id", "valid_from"),
         ("manager_id", "is_retail", "valid_from", "valid_to", "set_by", "note")),
    Pair("bronze.categories", ("id",), ("id", "name", "parent_id"), clock=True),
    Pair("bronze.products", ("id",), ("id", "name", "category_id", "brand", "sku", "price"),
         clock=True),
    Pair("bronze.offers", ("id",), ("id", "product_id", "sku")),
    Pair("bronze.offer_stocks", ("id",),
         ("id", "sku", "price", "purchased_price", "quantity", "reserve")),
    Pair("bronze.orders", ("id",),
         ("id", "source_id", "status_id", "status_group_id", "grand_total", "ordered_at",
          "created_at", "updated_at", "buyer_id", "manager_id", "manager_comment",
          "promocode", "products_total", "total_discount", "discount_amount",
          "discount_percent", "discount_data")),
    Pair("bronze.order_products", ("id",),
         ("id", "order_id", "product_id", "name", "quantity", "price_sold", "price",
          "total_discount", "discount_percent", "discount_amount", "loyalty_discount",
          "individual_discount")),
    Pair("bronze.expenses", ("id",),
         ("id", "order_id", "expense_type_id", "amount", "description", "status",
          "payment_date", "created_at")),
    Pair("bronze.buyers", ("id",),
         ("id", "full_name", "birthday", "note", "phone", "email", "manager_id", "company_id",
          "company_name", "city", "region", "loyalty_program_name", "loyalty_level_name",
          "loyalty_discount", "loyalty_amount", "created_at", "updated_at")),
    Pair("bronze.buyer_contacts", ("buyer_id", "contact_type", "value"),
         ("buyer_id", "contact_type", "value", "is_primary")),
)

MOVEMENTS = "app.stock_movements"
MOVEMENTS_SHADOW = "app.stock_movements_rust"
MOVEMENT_COLUMNS = ("offer_id", "product_id", "movement_type", "quantity_before",
                    "quantity_after", "delta", "reserve_before", "reserve_after", "source")

# The live state rows the seed copies under `STATE_PREFIX`: what each landing
# stamps, and the clocks categories and products are judged by.
STATE_ROWS = ("bronze.expense_types", "bronze.managers", "bronze.categories",
              "bronze.products", "bronze.offers", "bronze.offer_stocks", "bronze.orders",
              "bronze.order_products", "bronze.expenses", "bronze.buyers")

# К2 step 4: each landing's tables as the night compares them. A landing
# switched to Rust (`executor:k2:<landing>` says rust, `core.k2_executor`) is
# written live by the worker and journals nothing for the shadow: its pairs
# are skipped, and its hand-overs are what the night reads instead.
LANDING_TABLES: Dict[str, Tuple[str, ...]] = {
    "expense-types": ("bronze.expense_types",),
    "managers": (MANAGERS, CLASSIFICATIONS),
    "categories": ("bronze.categories",),
    "products": ("bronze.products",),
    "offers": ("bronze.offers",),
    "stocks": ("bronze.offer_stocks", MOVEMENTS),
    "orders": ("bronze.orders", "bronze.order_products", "bronze.expenses"),
    "buyers": ("bronze.buyers", "bronze.buyer_contacts"),
}
# A live batch the worker refused for one of these reasons was Python's to
# write when it should have been the worker's: named. The others — the switch
# set back, a landing not written live yet — are the protocol working. A
# revision deployed ahead of the worker is no refusal since step 5a: the
# worker claims nothing while it lasts, and Python takes each batch of a
# landing it still takes back after its wait, which `taken_back` counts.
# Since step 5b a refusal of any other landing is written by nobody: it is
# `LIVE_REFUSED`, not a fallback.
LIVE_REFUSALS_NAMED = ("write", "owner", "payloads")

# The conditions this files, WARN on its own layer.
DIFFERS = "rust_k2_differs"
MOVEMENTS_DIFFER = "rust_k2_movements_differ"
LOST = "rust_k2_journal_lost"
UNWATCHED = "rust_k2_unwatched"
REFUSED = "rust_k2_refused"
LIVE_FALLBACK = "rust_k2_live_fallback"
# Step 5b's two (`core.k2_executor`): a live batch the worker has not
# answered for `k2_executor.WAITS_ALERT_S`, and one it refused that nobody
# writes. The executor raises each through the alert gate as it meets it;
# the night names them in the digest.
LIVE_WAITS = k2_executor.WAITS_CONDITION
LIVE_REFUSED = k2_executor.REFUSED_CONDITION
CONDITIONS = (DIFFERS, MOVEMENTS_DIFFER, LOST, UNWATCHED, REFUSED, LIVE_FALLBACK,
              LIVE_WAITS, LIVE_REFUSED)

CLEARS: Dict[str, str] = {
    DIFFERS: "a night's comparison finds every К2 shadow equal to its live table",
    MOVEMENTS_DIFFER: "a night's comparison finds the shadow's stock movements equal",
    LOST: "a new seed, after which every batch is journalled",
    UNWATCHED: "a night compares every К2 shadow",
    REFUSED: "a night with no batch the worker refused",
    LIVE_FALLBACK: "a night in which the worker wrote every batch handed to it",
    LIVE_WAITS: "the worker answers every live batch inside ten minutes",
    LIVE_REFUSED: "a night in which the worker refused no live batch",
}

HUMAN_NAMES: Dict[str, str] = {
    DIFFERS: "a К2 shadow differs from its live table",
    MOVEMENTS_DIFFER: "the К2 shadow's stock movements differ",
    LOST: "batches never reached the К2 journal",
    UNWATCHED: "the К2 shadow not compared tonight",
    REFUSED: "the Rust worker refused К2 batches",
    LIVE_FALLBACK: "Python wrote К2 batches switched to the Rust worker",
    LIVE_WAITS: "К2 batches waited over ten minutes for the Rust worker",
    LIVE_REFUSED: "the Rust worker refused К2 batches nobody wrote",
}


def configured() -> bool:
    """Whether `KS_WORKER_SHADOW` lists `k2`: the journal and the judge run."""
    return k2_journal.configured()


# ─── What a comparison asks ──────────────────────────────────────────────────

def _side(pair: Pair, table: str, clock_row: str, skip_managers: bool) -> str:
    columns = ", ".join(f"t.{c}" for c in pair.columns)
    if pair.clock:
        columns += (", (t.mirrored_at = (SELECT last_ok_at FROM meta.mirror_state "
                    f"WHERE table_name = '{clock_row}')) IS TRUE AS carried")
    where = ""
    if skip_managers and pair.live in (MANAGERS, CLASSIFICATIONS):
        column = "id" if pair.live == MANAGERS else "manager_id"
        where = f" WHERE NOT (t.{column} = ANY($1::int[]))"
    return f"SELECT {columns} FROM {table} t{where}"


def difference_sql(pair: Pair) -> str:
    """Rows only one side holds, by key: differing (both sides hold the key),
    missing from the shadow, or extra in it; a few keys; both sides' counts.
    The managers' two tables take `$1`, the managers a person classified."""
    skip = pair.live in (MANAGERS, CLASSIFICATIONS)
    live = _side(pair, pair.live, pair.live, skip)
    shadow = _side(pair, pair.shadow, STATE_PREFIX + pair.live, skip)
    key = ", ".join(pair.key)
    return (
        f"WITH l AS ({live}), s AS ({shadow}), "
        "a AS (SELECT * FROM l EXCEPT ALL SELECT * FROM s), "
        "b AS (SELECT * FROM s EXCEPT ALL SELECT * FROM l), "
        f"differ AS (SELECT {key} FROM a INTERSECT SELECT {key} FROM b), "
        f"missing AS (SELECT {key} FROM a EXCEPT SELECT {key} FROM b), "
        f"extra AS (SELECT {key} FROM b EXCEPT SELECT {key} FROM a) "
        "SELECT (SELECT count(*) FROM differ) AS differ, "
        "(SELECT count(*) FROM missing) AS missing, "
        "(SELECT count(*) FROM extra) AS extra, "
        f"ARRAY(SELECT concat_ws('/', {key}) FROM (SELECT {key} FROM differ "
        f"UNION SELECT {key} FROM missing UNION SELECT {key} FROM extra) AS u "
        f"ORDER BY 1 LIMIT {MAX_SAMPLES}) AS samples, "
        "(SELECT count(*) FROM l) AS live_rows, (SELECT count(*) FROM s) AS shadow_rows"
    )


def movements_sql() -> str:
    """The live movements recorded since the seed (`$1`, its last live id) and
    the shadow's, each numbered in its order, compared position by position."""
    columns = ", ".join(MOVEMENT_COLUMNS)
    return (
        f"WITH l AS (SELECT row_number() OVER (ORDER BY id) AS n, {columns} "
        f"FROM {MOVEMENTS} WHERE id > $1), "
        f"s AS (SELECT row_number() OVER (ORDER BY id) AS n, {columns} "
        f"FROM {MOVEMENTS_SHADOW}), "
        "a AS (SELECT * FROM l EXCEPT ALL SELECT * FROM s), "
        "b AS (SELECT * FROM s EXCEPT ALL SELECT * FROM l) "
        "SELECT (SELECT count(*) FROM l) AS live_rows, (SELECT count(*) FROM s) AS shadow_rows, "
        "(SELECT count(*) FROM a) AS only_live, (SELECT count(*) FROM b) AS only_shadow, "
        "(SELECT min(n) FROM (SELECT n FROM a UNION ALL SELECT n FROM b) AS d) AS first"
    )


# ─── What a night finds ─────────────────────────────────────────────────────

@dataclass
class Difference:
    table: str
    differ: int
    missing: int
    extra: int
    samples: Tuple[str, ...]
    live_rows: int
    shadow_rows: int

    @property
    def rows(self) -> int:
        return self.differ + self.missing + self.extra


@dataclass
class Night:
    """One attempt's reading."""
    seed: Optional[Mapping[str, Any]] = None
    differences: List[Difference] = field(default_factory=list)
    movements: Optional[Mapping[str, Any]] = None
    compared: List[str] = field(default_factory=list)
    unwatched: List[str] = field(default_factory=list)
    lost: Optional[Mapping[str, Any]] = None
    refused: List[Tuple[int, str, str]] = field(default_factory=list)
    classified: List[int] = field(default_factory=list)
    switched: List[str] = field(default_factory=list)
    live: Dict[str, Any] = field(default_factory=dict)

    def skipped(self) -> List[str]:
        """The tables of the landings switched to Rust: no shadow to compare."""
        return [t for landing in self.switched for t in LANDING_TABLES.get(landing, ())]

    def expected(self) -> List[str]:
        skip = set(self.skipped())
        return [t for t in (*(p.live for p in PAIRS), MOVEMENTS) if t not in skip]

    @property
    def complete(self) -> bool:
        return not self.unwatched and set(self.compared) == set(self.expected())

    @property
    def differs(self) -> bool:
        moved = self.movements or {}
        return bool(self.differences) or bool(moved.get("only_live") or moved.get("only_shadow"))


def _issue(name: str, table: str, count: int, description: str,
           samples: Sequence[int] = (), severity: Any = None) -> Any:
    from core.data_quality import IntegrityIssue, Severity

    return IntegrityIssue(check_name=name, table_name=table,
                          severity=severity or Severity.WARN, count=max(int(count), 1),
                          sample_ids=tuple(samples[:MAX_SAMPLES]), description=description)


def findings(night: Night) -> List[Any]:
    """The night's findings for the digest, or none."""
    from core.data_quality import Severity

    issues: List[Any] = []
    for d in night.differences:
        issues.append(_issue(DIFFERS, d.table, d.rows, (
            f"{d.table}: {d.differ} rows differ, {d.missing} missing from the shadow, "
            f"{d.extra} only in the shadow ({d.live_rows} live, {d.shadow_rows} shadow); "
            f"first keys: {', '.join(d.samples) or '-'}. The batches that wrote them are in "
            "meta.k2_journal; a write outside the journalled jobs needs a new seed")))
    moved = night.movements or {}
    if moved.get("only_live") or moved.get("only_shadow"):
        issues.append(_issue(MOVEMENTS_DIFFER, MOVEMENTS,
                             int(moved.get("only_live") or 0) + int(moved.get("only_shadow") or 0), (
            f"the stock movements since the seed differ from position {moved.get('first')}: "
            f"{moved.get('live_rows')} live, {moved.get('shadow_rows')} in the shadow, "
            f"{moved.get('only_live')} only live and {moved.get('only_shadow')} only in the "
            "shadow, compared in their order")))
    if night.lost and int(night.lost.get("failures_since_ok") or 0):
        issues.append(_issue(LOST, k2_journal.JOURNAL, int(night.lost["failures_since_ok"]), (
            f"{night.lost['failures_since_ok']} batches did not reach the journal since the "
            f"seed, last: {night.lost.get('last_error')}. The shadow cannot equal the live "
            "tables until it is seeded again (python -m core.rust_k2_shadow seed)")))
    if night.unwatched:
        issues.append(_issue(UNWATCHED, k2_journal.JOURNAL, len(night.unwatched), (
            "tonight's last attempt could not compare the К2 shadow: "
            + "; ".join(night.unwatched) + ". The night does not count towards the clean ones")))
    if night.refused:
        first = "; ".join(f"#{i} {landing}: {why}" for i, landing, why in night.refused[:3])
        issues.append(_issue(REFUSED, k2_journal.JOURNAL, len(night.refused), (
            f"the worker refused {len(night.refused)} batches since the last judged night; "
            f"first: {first}. A refusal Python made too changes no row; one it did not "
            "shows as a difference beside this"),
            samples=[i for i, _, _ in night.refused], severity=Severity.INFO))
    live = night.live or {}
    fell_back = (int(live.get("taken_back") or 0) + int(live.get("refused") or 0)
                 + int(live.get("fallbacks_since_ok") or 0))
    if fell_back:
        issues.append(_issue(LIVE_FALLBACK, k2_journal.JOURNAL, fell_back, (
            f"since the last judged night the worker wrote {live.get('written') or 0} "
            f"switched batches; Python took back {live.get('taken_back') or 0} it did not "
            f"answer in time, wrote {live.get('refused') or 0} it refused "
            f"({', '.join(LIVE_REFUSALS_NAMED)}; first #{live.get('first')}), and "
            f"{live.get('fallbacks_since_ok') or 0} without asking since the worker's last "
            f"write (last: {live.get('last_error') or '-'}). Every one was written by "
            "Python: of a landing it still takes back "
            f"({', '.join(k2_executor.TAKES_BACK) or 'none'}), or of a chain whose owner "
            "rows did not stand")))
    unwritten = int(live.get("refused_unwritten") or 0)
    if unwritten:
        issues.append(_issue(LIVE_REFUSED, k2_journal.JOURNAL, unwritten, (
            f"the worker refused {unwritten} live batches since the last judged night, and "
            f"nobody wrote them (first #{live.get('first_unwritten')}); each one's data was "
            "fetched again by its landing's next sync and handed over again")))
    waiting = int(live.get("waiting") or 0)
    if waiting:
        issues.append(_issue(LIVE_WAITS, k2_journal.JOURNAL, waiting, (
            f"{waiting} live batches have waited over "
            f"{k2_executor.WAITS_ALERT_S / 60:.0f} min for the worker (oldest "
            f"#{live.get('oldest_waiting')}, {live.get('oldest_waiting_min')} min); their "
            "landings' steps skip until each is written")))
    return issues


# ─── The database ───────────────────────────────────────────────────────────

async def _connect():
    import asyncpg

    from core.pg import dsn

    return await asyncpg.connect(dsn(), server_settings={"application_name": APPLICATION_NAME},
                                 timeout=10)


async def _hold(conn, names: Sequence[str], wait_s: float) -> List[str]:
    """Take each name's lease on `conn`, waiting up to `wait_s` for the jobs
    that hold one to finish; the names still held elsewhere."""
    deadline = time.monotonic() + wait_s
    pending = list(names)
    while True:
        still = []
        for name in pending:
            if not await conn.fetchval("SELECT pg_try_advisory_lock($1::bigint)",
                                       lease_key(name)):
                still.append(name)
        pending = still
        if not pending or time.monotonic() >= deadline:
            return pending
        await asyncio.sleep(POLL_S)


async def _waiting(conn) -> int:
    return int(await conn.fetchval(
        f"SELECT count(*) FROM {k2_journal.JOURNAL} WHERE replayed_at IS NULL AND NOT live"))


async def _drain(conn, wait_s: float) -> int:
    """Wait for the worker to replay everything journalled; what still waits."""
    deadline = time.monotonic() + wait_s
    while True:
        left = await _waiting(conn)
        if not left or time.monotonic() >= deadline:
            return left
        await asyncio.sleep(POLL_S)


async def read_seed(conn) -> Optional[Dict[str, Any]]:
    raw = await conn.fetchval("SELECT value FROM meta.chain_watermarks WHERE key = $1",
                              SEED_KEY)
    return json.loads(raw) if raw else None


async def _classified_since(conn, at: datetime) -> List[int]:
    rows = await conn.fetch(
        f"SELECT DISTINCT manager_id FROM {CLASSIFICATIONS} "
        "WHERE set_at > $1 AND note IS DISTINCT FROM $2 ORDER BY manager_id",
        at, BASELINE_NOTE)
    return [int(r[0]) for r in rows]


async def _compare(conn, night: Night) -> None:
    """Every pair and the movements, in the snapshot of `conn`'s transaction,
    but a switched landing's."""
    seed = night.seed or {}
    at = datetime.fromisoformat(seed["at"])
    skip = set(night.skipped())
    night.classified = await _classified_since(conn, at)
    for pair in PAIRS:
        if pair.live in skip:
            continue
        args = [night.classified] if pair.live in (MANAGERS, CLASSIFICATIONS) else []
        row = await conn.fetchrow(difference_sql(pair), *args)
        night.compared.append(pair.live)
        if row["differ"] or row["missing"] or row["extra"]:
            night.differences.append(Difference(
                table=pair.live, differ=int(row["differ"]), missing=int(row["missing"]),
                extra=int(row["extra"]), samples=tuple(row["samples"] or ()),
                live_rows=int(row["live_rows"]), shadow_rows=int(row["shadow_rows"])))
    if MOVEMENTS in skip:
        return
    moved = await conn.fetchrow(movements_sql(), int(seed.get("movement_id") or 0))
    night.movements = dict(moved)
    night.compared.append(MOVEMENTS)


async def _switched(conn) -> List[str]:
    """The landings whose switch says rust (`core.k2_executor.switch_key`)."""
    from core import job_lease

    prefix = k2_executor.switch_key("")
    rows = await conn.fetch(
        "SELECT key FROM meta.chain_watermarks WHERE starts_with(key, $1) AND value = $2 "
        "ORDER BY key", prefix, job_lease.RUST)
    return [r[0][len(prefix):] for r in rows if r[0][len(prefix):] in LANDING_TABLES]


async def _live_since(conn, since: Optional[datetime]) -> Dict[str, Any]:
    """What became of the batches handed to the worker since the last judged
    night, and the ones Python wrote without asking while it took the worker
    for down (`core.k2_executor.STATE`)."""
    # A refusal Python wrote: of a landing it takes back, or one Python
    # writes on every landing (`k2_executor.PYTHON_WRITES`). Named, it is a
    # fallback; otherwise the protocol working. Any other is nobody's write.
    pythons = ("(landing = ANY($3) OR COALESCE(answer->>'reason', '') = ANY($4))")
    named = "COALESCE(answer->>'reason', '') = ANY($2)"
    row = await conn.fetchrow(
        f"SELECT count(*) FILTER (WHERE replayed_at IS NOT NULL AND NOT answer ? 'refused' "
        "AND NOT answer ? 'fallback') AS written, "
        "count(*) FILTER (WHERE answer ? 'fallback') AS taken_back, "
        f"count(*) FILTER (WHERE answer ? 'refused' AND {pythons} AND {named}) AS refused, "
        f"count(*) FILTER (WHERE answer ? 'refused' AND {pythons} AND NOT {named}) "
        "AS stood_aside, "
        f"min(id) FILTER (WHERE answer ? 'fallback' OR (answer ? 'refused' AND {pythons} "
        f"AND {named})) AS first, "
        f"count(*) FILTER (WHERE answer ? 'refused' AND NOT {pythons}) AS refused_unwritten, "
        f"min(id) FILTER (WHERE answer ? 'refused' AND NOT {pythons}) AS first_unwritten "
        f"FROM {k2_journal.JOURNAL} WHERE live "
        "AND ($1::timestamptz IS NULL OR journalled_at > $1)",
        since, list(LIVE_REFUSALS_NAMED), list(k2_executor.TAKES_BACK),
        list(k2_executor.PYTHON_WRITES))
    # Whatever its age: a batch left with the worker waits until it answers.
    waiting = await conn.fetchrow(
        "SELECT count(*) AS waiting, min(id) AS oldest_waiting, "
        "(extract(epoch FROM now() - min(journalled_at)) / 60)::bigint AS oldest_waiting_min "
        f"FROM {k2_journal.JOURNAL} WHERE live AND replayed_at IS NULL "
        f"AND answer ? '{k2_executor.WAITS}' "
        "AND journalled_at < now() - make_interval(secs => $1)",
        k2_executor.WAITS_ALERT_S)
    state = await conn.fetchrow(
        "SELECT failures_since_ok, last_error FROM meta.mirror_state WHERE table_name = $1",
        k2_executor.STATE)
    live = {k: (int(v) if v is not None else None)
            for k, v in (*dict(row).items(), *dict(waiting).items())}
    live["fallbacks_since_ok"] = int(state["failures_since_ok"] or 0) if state else 0
    live["last_error"] = state["last_error"] if state else None
    return live


async def _refused_since(conn, since: Optional[datetime]) -> List[Tuple[int, str, str]]:
    rows = await conn.fetch(
        f"SELECT id, landing, answer::text FROM {k2_journal.JOURNAL} "
        "WHERE replayed_at IS NOT NULL AND NOT live "
        "AND ($1::timestamptz IS NULL OR replayed_at > $1) "
        "AND EXISTS (SELECT 1 FROM jsonb_object_keys(answer) AS k WHERE k LIKE '%error') "
        "ORDER BY id", since)
    return [(int(r[0]), r[1], (r[2] or "")[:300]) for r in rows]


async def _last_judged(conn) -> Optional[datetime]:
    return await conn.fetchval(
        "SELECT max(started_at) FROM app.data_quality_runs WHERE layer = $1", LAYER)


async def judge(*, freeze_wait_s: float = FREEZE_WAIT_S,
                drain_wait_s: float = DRAIN_WAIT_S) -> Night:
    """One attempt: hold the writers, let the worker catch up, compare."""
    night = Night()
    conn = await _connect()
    try:
        night.seed = await read_seed(conn)
        night.lost = dict(await conn.fetchrow(
            "SELECT failures_since_ok, last_error FROM meta.mirror_state "
            "WHERE table_name = $1", JOURNAL_STATE) or {})
        last_judged = await _last_judged(conn)
        night.refused = await _refused_since(conn, last_judged)
        night.switched = await _switched(conn)
        night.live = await _live_since(conn, last_judged)
        if not night.expected():
            # Every landing switched: no shadow is fed and nothing is
            # compared; the night is whole with what the live batches say,
            # and no writer is held for it.
            return night
        if night.seed is None:
            night.unwatched.append(
                "the shadow was never seeded (python -m core.rust_k2_shadow seed)")
            return night
        held = await _hold(conn, WRITERS, freeze_wait_s)
        if held:
            night.unwatched.append(
                f"the leases of {', '.join(held)} stayed held for {freeze_wait_s:.0f} s")
            return night
        left = await _drain(conn, drain_wait_s)
        if left:
            night.unwatched.append(
                f"the worker left {left} batches unreplayed after {drain_wait_s:.0f} s")
            return night
        if await _hold(conn, (REPLAY_LEASE,), drain_wait_s):
            night.unwatched.append("the worker's lease stayed held")
            return night
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            await _compare(conn, night)
        return night
    finally:
        await conn.close()


# ─── The seed ───────────────────────────────────────────────────────────────

async def seed(*, freeze_wait_s: float = FREEZE_WAIT_S) -> Dict[str, Any]:
    """Copy every live table into its shadow under the writers' leases."""
    if not configured():
        raise RuntimeError(f"{k2_journal.SHADOW_ENV} does not list k2: nothing journals, "
                           "so a seed would be stale at once")
    conn = await _connect()
    try:
        held = await _hold(conn, (*WRITERS, REPLAY_LEASE), freeze_wait_s)
        if held:
            raise RuntimeError(f"the leases of {', '.join(held)} stayed held")
        async with conn.transaction():
            for pair in PAIRS:
                await conn.execute(f"TRUNCATE {pair.shadow}")
                await conn.execute(f"INSERT INTO {pair.shadow} SELECT * FROM {pair.live}")
            await conn.execute(f"TRUNCATE {MOVEMENTS_SHADOW}")
            await conn.execute(
                "DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
                [STATE_PREFIX + t for t in STATE_ROWS])
            await conn.execute(
                "INSERT INTO meta.mirror_state (table_name, last_attempted_at, last_ok_at, "
                "failures_since_ok, last_error, last_rows, backfilled_at) "
                "SELECT $2::text || table_name, last_attempted_at, last_ok_at, 0, NULL, "
                "last_rows, "
                "backfilled_at FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
                list(STATE_ROWS), STATE_PREFIX)
            stamped = await conn.fetchval(
                f"WITH s AS (UPDATE {k2_journal.JOURNAL} SET replayed_at = now(), "
                "answer = '{\"skipped\": \"before the seed\"}'::jsonb "
                # Never a live batch: Python waits for the worker's answer on
                # it, and would read this stamp as one (core.k2_executor).
                "WHERE replayed_at IS NULL AND NOT live RETURNING 1) SELECT count(*) FROM s")
            await conn.execute(
                "INSERT INTO meta.mirror_state (table_name, last_attempted_at, last_ok_at, "
                "failures_since_ok, last_error) VALUES ($1, now(), now(), 0, NULL) "
                "ON CONFLICT (table_name) DO UPDATE SET failures_since_ok = 0, "
                "last_error = NULL", JOURNAL_STATE)
            at = await conn.fetchval("SELECT now()")
            record = {
                "at": at.isoformat(),
                "movement_id": int(await conn.fetchval(
                    f"SELECT COALESCE(max(id), 0) FROM {MOVEMENTS}")),
                "journal_id": int(await conn.fetchval(
                    f"SELECT COALESCE(max(id), 0) FROM {k2_journal.JOURNAL}")),
            }
            await conn.execute(
                "INSERT INTO meta.chain_watermarks (key, value, updated_at) "
                "VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET "
                "value = EXCLUDED.value, updated_at = now()", SEED_KEY, json.dumps(record))
            counts = {pair.live: int(await conn.fetchval(f"SELECT count(*) FROM {pair.shadow}"))
                      for pair in PAIRS}
        return {**record, "stamped_before_seed": int(stamped), "rows": counts}
    finally:
        await conn.close()


# ─── The bound ──────────────────────────────────────────────────────────────

_DELETE_ORPHANS = (
    f"WITH d AS (DELETE FROM {k2_journal.JOURNAL} WHERE live AND replayed_at IS NULL "
    f"AND NOT COALESCE(answer ? '{k2_executor.WAITS}', false) "
    "AND journalled_at < now() - make_interval(secs => $1) RETURNING 1) "
    "SELECT count(*) FROM d")


async def trim(conn, before: Optional[datetime]) -> Dict[str, int]:
    """Batches the previous judged night compared (none when `before` is
    None), the orphans (`ORPHAN_AGE_S`), then bodies none names."""
    batches = 0
    if before is not None:
        batches = int(await conn.fetchval(
            f"WITH d AS (DELETE FROM {k2_journal.JOURNAL} WHERE replayed_at IS NOT NULL "
            "AND replayed_at < $1 RETURNING 1) SELECT count(*) FROM d", before))
    orphans = int(await conn.fetchval(_DELETE_ORPHANS, ORPHAN_AGE_S))
    bodies = int(await conn.fetchval(
        f"WITH d AS (DELETE FROM {k2_journal.PAYLOADS} WHERE sha256 NOT IN "
        f"(SELECT DISTINCT unnest(payloads) FROM {k2_journal.JOURNAL}) RETURNING 1) "
        "SELECT count(*) FROM d"))
    return {"batches": batches, "orphans": orphans, "payloads": bodies}


async def clear() -> Dict[str, int]:
    """Everything journalled, when nothing replays it any more — but a live
    batch younger than `ORPHAN_AGE_S` (`core.k2_executor`), which Python may
    still be waiting on, any live batch left with the worker (`waits`) not
    yet answered, which it still writes (step 5b), and the bodies such a
    batch names."""
    conn = await _connect()
    try:
        batches = int(await conn.fetchval(
            f"WITH d AS (DELETE FROM {k2_journal.JOURNAL} WHERE NOT live "
            "OR (journalled_at < now() - make_interval(secs => $1) "
            f"AND (replayed_at IS NOT NULL OR NOT COALESCE(answer ? '{k2_executor.WAITS}', "
            "false))) RETURNING 1) SELECT count(*) FROM d", ORPHAN_AGE_S))
        bodies = int(await conn.fetchval(
            f"WITH d AS (DELETE FROM {k2_journal.PAYLOADS} WHERE sha256 NOT IN "
            f"(SELECT DISTINCT unnest(payloads) FROM {k2_journal.JOURNAL}) RETURNING 1) "
            "SELECT count(*) FROM d"))
        return {"batches": batches, "payloads": bodies}
    finally:
        await conn.close()


# ─── The night ──────────────────────────────────────────────────────────────

def kyiv_midnight(now: datetime) -> datetime:
    local = now.astimezone(KYIV)
    return datetime(local.year, local.month, local.day, tzinfo=KYIV).astimezone(timezone.utc)


def should_journal(night: Night, *, final: bool) -> bool:
    """Everything compared, a difference found, or the night's last attempt."""
    return final or night.differs or night.complete


async def run_nightly(*, now: Optional[datetime] = None, final: Optional[bool] = None,
                      freeze_wait_s: float = FREEZE_WAIT_S,
                      drain_wait_s: float = DRAIN_WAIT_S) -> Dict[str, Any]:
    """The job: judge the shadow and journal the night once. Never raises."""
    from core import dq_journal

    started = now or datetime.now(timezone.utc)
    if final is None:
        final = started.astimezone(KYIV).hour >= FINAL_HOUR
    try:
        if not configured():
            if await _journal_holds_rows():
                cleared = await clear()
                logger.info("K2 shadow off: the journal cleared: %s", cleared)
                return {"skipped": f"{k2_journal.SHADOW_ENV} does not list k2",
                        "cleared": cleared}
            return {"skipped": f"{k2_journal.SHADOW_ENV} does not list k2"}
        previous = await _previous_run()
        if previous is not None and previous >= kyiv_midnight(started):
            return {"skipped": "tonight's comparison is journalled"}
        night = await judge(freeze_wait_s=freeze_wait_s, drain_wait_s=drain_wait_s)
        if not should_journal(night, final=final):
            logger.info("K2 shadow: not comparable yet: %s", "; ".join(night.unwatched))
            return {"pending": night.unwatched}
        issues = findings(night)
        # Nothing expected — every landing switched — is a whole night that
        # files what the live batches say, not one that compared nothing.
        error = (("compared nothing: " + "; ".join(night.unwatched))
                 if night.expected() and not night.compared else None)
        ended = datetime.now(timezone.utc)
        run_id = await dq_journal.journal_run(
            started_at=started, ended_at=ended, as_of=ended,
            window_start=ended.date(), window_end=ended.date(), layer=LAYER,
            issues=issues, discrepancies=[], error_message=error)
        # The batches only after a night that compared them; the orphans and
        # the bodies nothing names after every journalled night.
        conn = await _connect()
        try:
            trimmed = await trim(
                conn, previous if night.compared or not night.expected() else None)
        finally:
            await conn.close()
        result = {"run_id": run_id, "compared": night.compared, "switched": night.switched,
                  "live": night.live,
                  "findings": [i.check_name for i in issues], "trimmed": trimmed,
                  "classified_by_a_person": night.classified}
        logger.info("K2 shadow judged: %s", result)
        return result
    except Exception as e:  # noqa: BLE001 — an optional comparison never fails the scheduler
        logger.exception("K2 shadow check failed")
        return {"error": f"{type(e).__name__}: {e}"}


async def _previous_run() -> Optional[datetime]:
    conn = await _connect()
    try:
        return await _last_judged(conn)
    finally:
        await conn.close()


async def _journal_holds_rows() -> bool:
    conn = await _connect()
    try:
        return bool(await conn.fetchval(f"SELECT EXISTS (SELECT 1 FROM {k2_journal.JOURNAL})"))
    finally:
        await conn.close()


def _main(argv: Sequence[str]) -> int:
    """`seed` copies the live tables into the shadows; `judge` reads them now,
    holding the writers as the night does, and journals nothing."""
    logging.basicConfig(level=logging.INFO)
    if argv == ["seed"]:
        print(json.dumps(asyncio.run(seed()), default=str))
        return 0
    if argv == ["judge"]:
        night = asyncio.run(judge())
        print(json.dumps({"compared": night.compared, "switched": night.switched,
                          "live": night.live, "unwatched": night.unwatched,
                          "findings": [i.description for i in findings(night)],
                          "classified_by_a_person": night.classified}, default=str))
        return 0
    print("usage: python -m core.rust_k2_shadow seed|judge", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(_main(sys.argv[1:]))
