"""Parsing `silver.order_utm` inside Postgres, from `bronze.orders` (step 9b).

Postgres has computed this table itself since step 13 (`KS_UTM_PARSE=postgres`,
DN-19), and since step 14's S14-15 nothing else writes it: the copy out of
DuckDB (`core/pg_order_utm.py`, `ship_order_utm`) and the mode that chose
between the two are deleted, and DuckDB's own parse with them. The parse
reads `bronze.orders.manager_comment`, which chain 3 writes, and is the
derivation's last step: `parse_incremental_locked`, run once the derivation
has let `PG_LAYER_LOCK` go. Four doors re-parse outside the derivation, all
through `reparse_router` — see THE ROUTER below.

ONE PARSER, NOT TWO

The verdict comes from `core.utm_classify.utm_columns` — the function DuckDB's
parse calls — over the same selection: an order with a non-empty comment and
either no row yet or `updated_at > parsed_at`, stamped with `parsed_at =` the
order's own `updated_at`. `tests/integration/test_pg_utm_parse.py` holds this
parse over the golden fixtures to what DuckDB's parse stored for them, every
column at zero tolerance (`tests/integration/golden/utm_parse.json`, captured
before step 14's S14-15 removed DuckDB's side).
A SQL re-derivation of the classifier would be a second one (revision 0018's
argument); running the first one against a second store is not.

TWO SHAPES

- `parse_incremental` — the tick's shape: what is new or changed, upserted.
  **Stamps the watermark on every success, including zero rows**, so
  `last_ok_at` measures that the parser is alive rather than that somebody
  ordered something. `mirror_orders` refuses to move its watermark on nothing
  shipped, and the ~90-minute canary limit would then page every quiet night.
- `parse_full` — the reclassify's shape: every commented order re-parsed, the
  table replaced whole in one transaction, so a reader sees the old verdicts
  or the new ones and never DuckDB's 281-second half-deleted middle. It is the
  only way a rule change reaches orders whose `updated_at` has not moved.

WHAT SERIALISES THEM

`PG_LAYER_LOCK` is per process, and every parse in production runs under it,
waited for at most `LOCK_WAIT_S`: doors behind HTTP handlers wait on it, and
the ClickHouse shippers hold it across network I/O. `parse_full` takes it
itself. `parse_incremental` does not — `parse_incremental_locked` takes it and
then calls it, and that wrapper is what every caller uses: the derivation's
last step and the two doors that only add. The derivation's step runs *after*
`_derive_and_journal_pg_layers` has released the lock, not inside it.
`asyncio.Lock` is not reentrant, so neither lock-taking shape may be called
by code already holding it: moved inside the derivation's
`async with PG_LAYER_LOCK`, the parse would wait `LOCK_WAIT_S` on its own
caller, then record a failure, on every run. `parse_incremental` on its own
assumes its caller holds the lock or needs no ordering against another
in-process writer of the table.

A full parse can also be run from a `docker exec` CLI, which is a process of
its own, so both shapes take `pg_advisory_xact_lock(ADVISORY_LOCK_KEY)` inside
their write transaction and read `bronze.orders` only once they hold it. Two
parses therefore never interleave anywhere, and the second always reads what
the first committed.

A full parse also holds the key for its session, across its three
transactions (`_whole_parse`). `PG_LAYER_LOCK` spans them inside this process
only, and since К3 step 4 the derivation's own parse may run in the Rust
worker (`executor:pg_warehouse_derive`): its capture, queued for the key,
would be granted it between a reclassify's commit and the reclassify's own
capture, and log what the reclassify moved as `change`.

Every wait for a lock inside Postgres is bounded by `lock_timeout`, rendered
in milliseconds. A parse waits on the advisory key while it holds
`PG_LAYER_LOCK` and, as the derivation's last step, the scheduler's
`_heavy_job_lock` too, which every orders writer takes. An unbounded wait on a
key a stuck CLI or an idle psql holds would therefore hang the derivation and,
behind it, the sync.

WHY THE FULL PARSE DELETES AND NEVER TRUNCATES

TRUNCATE is not MVCC-safe: a REPEATABLE READ snapshot taken before it commits
reads the table empty afterwards. In process that is held off by
`PG_LAYER_LOCK` — `core/pg_warehouse_dq.py` takes its snapshot under it for
exactly that reason — but a CLI's full parse holds a `PG_LAYER_LOCK` of its
own, so its TRUNCATE would land inside the twins' snapshot and file 0 %
website attribution against a table that was only being replaced. `DELETE`
is versioned like every other write, so every snapshot sees the old verdicts
or the new ones. It also takes no ACCESS EXCLUSIVE lock, which would queue
every `/traffic` read behind the parse for up to `LOCK_WAIT_S`. The price is
~33 K dead tuples per full parse, which is rare, for autovacuum to reclaim.

A FULL PARSE REFUSES A SHRINK

Replacing the table whole replaces it with whatever `bronze.orders` holds, and
a `bronze.orders` that was truncated, half-restored or read from the wrong
database holds less than the truth. A missing row here is not a gap anybody
sees — the order falls through the readers' `COALESCE` to organic or
unattributed, on `/traffic` and in the Monday traffic report. So a full parse
yielding under `FULL_PARSE_FLOOR_PCT` of the rows the table holds is refused,
returned rather than raised, and logged at ERROR, unless `force=True`. It is
also written into the watermark, but that row is the incremental's liveness
stamp too, and the next successful incremental clears it — see `parse_full`.

FAILURES

Any error is written to `meta.mirror_state` through `core.pg_landing`'s
`_record_failure` and then raised — loud, as the copy out of DuckDB was: the caller
decides what a failure costs, and a parser that reported success while writing
nothing is the worst outcome available. Every write is one transaction, so a
failure leaves the table exactly as it was. No migration: `parsed_at` exists
since revision 0018.

THE ROUTER

Four doors re-parse outside the derivation: `POST /api/traffic/refresh`,
`/traffic/reclassify`, the `manager_comment` backfill behind
`/traffic/backfill-utm`, and `scripts/backfill_utm.py`. Each calls
`reparse_router`, and nothing else reaches the table from them:
`parse_full` for the two doors that re-parse everything (the reclassify and
the CLI), `parse_incremental_locked` for the two that only add. `force`
reaches `parse_full` from the CLI's flag and from nowhere else. The router
never raises: the doors read its answer. Until step 14's S14-15 each door ran
DuckDB's parse first, and under `KS_UTM_PARSE=duckdb` the router shipped
DuckDB's copy instead (`ship_after_reparse`).

THE VERDICT LOG (revision 0036, the analysts' captures)

Both parses overwrite a verdict in place, and a reclassify (OD-06, PR #380)
overwrites thousands at once, so nothing would say what an order was called
last month. `app.order_channel_verdicts` keeps one row per change of an
order's verdict — `traffic_type`, `platform`, `utm_source`, `utm_medium`,
`utm_campaign` — appended by `capture_verdicts` once the parse's own
transaction has committed, in a transaction of its own
(`analytics_captures.run_own_transaction`): a content diff of the whole of
`silver.order_utm` against each order's latest captured verdict. Whole, not
the rows this run parsed, so a missed run is caught up by the next and only
coarsens `known_from`. It never fails the parse: a capture that raises is
rolled back alone and stamped in `meta.mirror_state`
(`capture.app.order_channel_verdicts`), which the integrity job digests as a
WARN (owner decision D8 (b)); `KS_ANALYTICS_CAPTURES=off` skips it. A full
parse's result, and so its log line, says whether the log kept it
(`verdicts_logged`): that is the reclassify, read there by its operator.

A full parse also captures BEFORE it replaces the table (owner decision D12:
the log lands before any reclassify, and the verdicts a reclassify overwrites
are the ones it lands for). That run is incremental — a change the last parse
moved is `change`, and against an empty log it is the seed — and a full parse
whose pre-capture was not kept, the switch off or the capture failing, is
refused (`UNLOGGED_REFUSAL`, the reclassify door's 409) unless forced.

- `change_kind` is `first` for an order with no row yet; otherwise
  `reclassify` after a full parse and `change` after an incremental one. A
  full parse is the only way a rule change reaches an order whose comment
  has not moved, and its two callers are the reclassify door and the backfill
  CLI, whose restored comments land on orders that had no verdict (`first`).
  The one mislabel: an order whose comment moved and that the incremental had
  not yet re-parsed when a full parse ran is called `reclassify` — the orders
  synced since the last derivation, minutes' worth.
- `rule_version` is `utm_classify.RULE_VERSION` of the process that captured
  the row. For a verdict a parse just decided, those are its rules. A `first`
  row whose verdict those rules do not make of the order's comment today says
  `pre-r1` (`earlier_rules`) instead: on the seed — the first run writes
  `first` for every verdict already stored — those are the verdicts decided
  under earlier rules, since `silver.order_utm` keeps a verdict until its
  order moves or a reclassify runs (the dry run counted 3 769 such on
  2026-08-31). Labelled `r1`, a reclassify's move of them would read as the
  next version's drift. The one other case is an order whose comment moved
  and is not re-parsed yet, which the parse just before the capture leaves
  only when the capture runs ahead of a full parse.
- `known_from` is the capture's clock, read after it holds the advisory key.
- An order whose row left `silver.order_utm` — only a full parse deletes, for
  a comment KeyCRM has since emptied — is recorded, as a row of NULLs: the
  readers' `LEFT JOIN … COALESCE` reads a missing row and a row of NULLs
  alike (`utm_columns` writes NULLs for a comment with no tracking data for
  that reason), so in the log they are one state, and the log says what
  /traffic said. A row of NULLs after a row of NULLs is no change. No guard
  on the count: the full parse refuses a shrink under `FULL_PARSE_FLOOR_PCT`
  unless forced, and a row lost outside a parse is re-parsed by the parse
  that runs just before the capture.
- Its self-check, zero tolerance, before it commits: every order's latest
  captured verdict equals `silver.order_utm`'s, column by column, and every
  latest row's `row_hash` is its columns' hash. Either failing raises
  `CaptureRefused`: nothing is kept and the stamp says so.

It runs inside the parse's `PG_LAYER_LOCK` hold, so no in-process parse lands
between a parse and its capture, and takes `ADVISORY_LOCK_KEY` in its own
transaction, so no parse in any process does while it reads. That lengthens
the derivation's last step, and the scheduler's heavy-job lock the order sync
waits on, by the capture: measured on 50 000 synthetic orders, 0.53 s for the
seed and 0.12 s for a run with nothing to append
(`.planning/clickhouse-dwh/impl-0036/WRITER-verdicts.md`).

Append-only and unbounded by design, like `app.order_versions`, and for its
reason: it is the only record. Its bound is arithmetic — about 170 bytes a
row with its index (measured), the seed once (~33 000 rows), then one row for
each new order's first verdict and one per verdict that moves: 15–50 000 rows
a year (the design's §3.3), a reclassify included — under 10 MB a year.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import Any, AsyncIterator, Dict, List, Optional, Sequence, Tuple

from core.pg_derivation import DERIVED_MAX_AGE_S
from core.utm_classify import RULE_VERSION, utm_columns

logger = logging.getLogger(__name__)

UTM_TABLE = "silver.order_utm"

# The write order, and the read order. Postgres holds one column the verdict
# does not (`mirrored_at`, bookkeeping), so this tuple is both the projection
# and every comparison's column list. It lived in `core/pg_order_utm.py`, the
# copy out of DuckDB, until step 14's S14-15 deleted that module.
UTM_COLUMNS: Tuple[str, ...] = (
    "order_id",
    "utm_source", "utm_medium", "utm_campaign", "utm_content",
    "utm_term", "utm_lang",
    "fbp", "fbc", "ttp", "fbclid",
    "traffic_type", "platform",
    "parsed_at",
)

# ─── Who writes silver.order_utm: Postgres' own parse ────────────────────────
#
# `KS_UTM_PARSE` chose between DuckDB's copy shipped to Postgres (`duckdb`)
# and Postgres' own parse (`postgres`, which needed `KS_PG_DERIVE=own`).
# Production has parsed in Postgres since step 13; step 14's S14-00 made it a
# constant and S14-15 removed the variable's last trace — `ENV`,
# `configure_mode`, `mode`, `mode_error` and `parses_in_postgres` — with the
# `utm_parse` block of `/api/health` and the canary's `utm_parse_mode_invalid`.

# The age `/api/health` declares for this table's watermark under `postgres`,
# which the canary judges (never looser than its own ceiling). The parse is
# the derivation's last step and stamps the watermark on every success, zero
# rows included, so it runs exactly as often as the derivation does — at least
# once a heartbeat, past the floor — and the derived tables' limit is its
# limit. Its own name because it is its own watermark: a derivation that runs
# while this step keeps failing ages this row and not theirs.
MAX_AGE_S = DERIVED_MAX_AGE_S


# `int.from_bytes(b"ks:utm", "big")`. One key for every UTM parse in every
# process, and for nothing else: an advisory lock is a number, and a number
# another module happened to pick would serialise two unrelated jobs.
ADVISORY_LOCK_KEY = 118142646187117

# How long either parse waits for `PG_LAYER_LOCK`, in this process. A normal
# wait is one Silver tick (~3 s), so this fires only on a genuine hang, and an
# admin request is not parked indefinitely behind a stuck shipper.
LOCK_WAIT_S = 120

# How long a wait inside Postgres may last (`lock_timeout`): the advisory lock
# and any row lock the writes meet. Kept below the production pool's
# `command_timeout` (`KS_PG_TIMEOUT`, 30 s, core/pg.py) on purpose. Above it,
# asyncpg cancels the statement first and the watermark records a bare
# `TimeoutError` — naming no lock, no key and no lever — which is what every
# failed tick would have said while a stuck CLI or an idle psql held the key.
# Below it, Postgres ends the wait itself and the watermark reads
# `LockNotAvailableError: canceling statement due to lock timeout`.
PG_LOCK_WAIT_S = 20

# The share of the table's current rows a full parse must yield to replace it,
# as a whole percentage so the comparison is integer arithmetic and 90 of 100
# is on the line rather than a float's rounding either side of it. Not zero
# tolerance: a comment KeyCRM has since emptied loses its verdict on a full
# parse (the DuckDB reclassify does the same), and that is legitimate. Ten per
# cent is ~3,300 orders at 2026-09 volume — far more than that, and nowhere
# near the whole-table loss an emptied `bronze.orders` makes.
FULL_PARSE_FLOOR_PCT = 90

# One `executemany` carrying every row is a single round trip holding one very
# large parameter list; this many rows at a time instead.
CHUNK = 5000

# What needs parsing: `TrafficMixin._parse_utm_into_silver`'s predicate over
# DuckDB's `orders`, read against `bronze.orders`. Ordered so a run's writes
# and its log are reproducible.
INCREMENTAL_SELECT_SQL = f"""
SELECT o.id, o.manager_comment, o.updated_at
FROM bronze.orders o
LEFT JOIN {UTM_TABLE} u ON u.order_id = o.id
WHERE o.manager_comment IS NOT NULL
  AND o.manager_comment != ''
  AND (
      u.order_id IS NULL
      OR o.updated_at > u.parsed_at
  )
ORDER BY o.id
"""

# Every order the parse could say anything about. The DuckDB reclassify is a
# DELETE followed by the incremental parse, which after the DELETE selects
# exactly this.
FULL_SELECT_SQL = """
SELECT o.id, o.manager_comment, o.updated_at
FROM bronze.orders o
WHERE o.manager_comment IS NOT NULL
  AND o.manager_comment != ''
ORDER BY o.id
"""

COUNT_SQL = f"SELECT count(*) FROM {UTM_TABLE}"

# ─── The verdict log (revision 0036) — THE VERDICT LOG in the docstring ──────

VERDICTS_TABLE = "app.order_channel_verdicts"

# A verdict, to the log: the two columns /traffic charts by and the three tags
# its tables name. `verdict_hash_sql` reads them in this order.
VERDICT_COLUMNS: Tuple[str, ...] = (
    "traffic_type", "platform", "utm_source", "utm_medium", "utm_campaign")

FIRST, CHANGE, RECLASSIFY = "first", "change", "reclassify"


def verdict_hash_sql(alias: str) -> str:
    """The design's row hash (§3.4) over `alias`'s verdict columns: the first
    60 bits of the md5 of the canonical row — `\\N` for NULL, chr(31) between
    columns — so it is never negative and ClickHouse computes the same number.
    A missing row and a row of NULLs hash alike."""
    canon = " || chr(31) || ".join(
        f"COALESCE({alias}.{c}, '\\N')" for c in VERDICT_COLUMNS)
    return f"('x' || substr(md5({canon}), 1, 15))::bit(60)::bigint"


def _verdict_columns(alias: str) -> str:
    return ", ".join(f"{alias}.{c}" for c in VERDICT_COLUMNS)


# Each order's latest captured verdict: `known_from` first, as the analysts
# read the log, and `id` for a tie.
_LATEST_VERDICTS = f"""
latest AS (
    SELECT DISTINCT ON (v.order_id) v.order_id, {_verdict_columns('v')}, v.row_hash
    FROM app.order_channel_verdicts v
    ORDER BY v.order_id, v.known_from DESC, v.id DESC
)"""

# Every order whose latest captured verdict is not what the table says: no row
# yet (`is_first`), a verdict that moved, or a row that left the table — whose
# columns read NULL here, as they do through the readers' LEFT JOIN, so a
# missing row after a row of NULLs is no change.
_VERDICT_DIFF = f"""
SELECT COALESCE(u.order_id, l.order_id) AS order_id,
       l.order_id IS NULL AS is_first,
       {_verdict_columns('u')}
FROM {UTM_TABLE} u
FULL JOIN latest l ON l.order_id = u.order_id
WHERE l.order_id IS NULL
   OR ({_verdict_columns('u')}) IS DISTINCT FROM ({_verdict_columns('l')})
"""

# A `first` row whose verdict the current rules do not make of the order's
# comment was decided under earlier ones, and says so: `pre-r1` under `r1`.
def earlier_rules(version: str = RULE_VERSION) -> str:
    return f"pre-{version}"


# The orders that have no row in the log yet, with what the table holds and
# the comment it was parsed from — the candidates for `first`. On the seed
# every verdict held; after it, the orders new since the last capture.
_UNLOGGED_SQL = f"""
SELECT u.order_id, {_verdict_columns('u')}, o.manager_comment
FROM {UTM_TABLE} u
LEFT JOIN bronze.orders o ON o.id = u.order_id
WHERE NOT EXISTS (SELECT 1 FROM app.order_channel_verdicts v
                  WHERE v.order_id = u.order_id)
"""

# $1 known_from, $2 rule_version, $3 the change_kind of an order that has a
# row, $4 the orders whose `first` verdict the current rules do not make,
# $5 the rule_version those say.
VERDICT_INSERT_SQL = f"""
WITH {_LATEST_VERDICTS}
INSERT INTO app.order_channel_verdicts
       (order_id, known_from, rule_version, change_kind,
        {', '.join(VERDICT_COLUMNS)}, row_hash)
SELECT d.order_id, $1::timestamptz,
       CASE WHEN d.is_first AND d.order_id = ANY($4::int[]) THEN $5::text
            ELSE $2::text END,
       CASE WHEN d.is_first THEN '{FIRST}' ELSE $3::text END,
       {_verdict_columns('d')}, {verdict_hash_sql('d')}
FROM ({_VERDICT_DIFF}) d
ORDER BY d.order_id
"""


def not_these_rules(records: Sequence[Any]) -> List[int]:
    """`_UNLOGGED_SQL`'s records → the order ids whose stored verdict is not
    what `utm_columns` makes of their comment today. Pure and synchronous,
    for a thread: on the seed it parses every comment once (~0.4 s)."""
    index = {c: i for i, c in enumerate(UTM_COLUMNS[1:-1])}
    out = []
    for r in records:
        decided = utm_columns(r["manager_comment"])
        if tuple(decided[index[c]] for c in VERDICT_COLUMNS) != tuple(
                r[c] for c in VERDICT_COLUMNS):
            out.append(r["order_id"])
    return out

# The self-check, zero tolerance, in the capture's transaction after its
# INSERT: nothing differs any more, column by column, and every latest row's
# hash is its columns'. Up to five order ids of each, for the stamp.
VERDICT_CHECK_SQL = f"""
WITH {_LATEST_VERDICTS},
differing AS ({_VERDICT_DIFF}),
mishashed AS (
    SELECT l.order_id FROM latest l WHERE l.row_hash <> {verdict_hash_sql('l')}
)
SELECT (SELECT count(*) FROM differing) AS differing,
       (SELECT array_agg(order_id) FROM (SELECT order_id FROM differing
                                         ORDER BY order_id LIMIT 5) s) AS differing_ids,
       (SELECT count(*) FROM mishashed) AS mishashed,
       (SELECT array_agg(order_id) FROM (SELECT order_id FROM mishashed
                                         ORDER BY order_id LIMIT 5) s) AS mishashed_ids
"""


def _values() -> str:
    # `parsed_at` is the order's `updated_at`, and the wall clock only when the
    # order has none — DuckDB's `COALESCE(?, CURRENT_TIMESTAMP)`, so an order
    # with no `updated_at` still gets a verdict and is not re-parsed forever.
    params = [f"${i}" for i in range(1, len(UTM_COLUMNS))]
    params.append(f"COALESCE(${len(UTM_COLUMNS)}::timestamptz, now())")
    return ", ".join(params)


def insert_sql() -> str:
    return f"INSERT INTO {UTM_TABLE} ({', '.join(UTM_COLUMNS)}) VALUES ({_values()})"


def upsert_sql() -> str:
    # Every column replaced, as DuckDB's `INSERT OR REPLACE` does: a re-parse
    # that now finds nothing in a field must clear it, not keep the old value.
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in UTM_COLUMNS if c != "order_id")
    return (
        f"{insert_sql()}\n"
        f"ON CONFLICT (order_id) DO UPDATE SET {sets}, mirrored_at = now()"
    )


def parse_rows(records: Sequence[Any]) -> List[tuple]:
    """`(id, manager_comment, updated_at)` records → rows in `UTM_COLUMNS` order.

    Pure and synchronous, so it runs in a thread: 0.39 s for 32,656 comments,
    measured, is long enough to matter on the event loop that serves the
    dashboard. The last element is `updated_at` itself, possibly None; the SQL
    turns None into the transaction's clock.
    """
    return [(r[0], *utm_columns(r[1]), r[2]) for r in records]


def refusal(parsed_rows: int, current_rows: int) -> Optional[str]:
    """Why a full parse must not replace the table, or None if it may.

    Pure. The text goes into `meta.mirror_state.last_error`, whose first 300
    characters `mirror_failing` quotes, so both counts and the lever come first.
    """
    # `current_rows > 0` is implied by the inequality and stated anyway: a
    # first parse into an empty table has nothing to protect.
    if current_rows > 0 and parsed_rows * 100 < current_rows * FULL_PARSE_FLOOR_PCT:
        return (
            f"refused: a full UTM parse of bronze.orders yields {parsed_rows} "
            f"rows against the {current_rows} in {UTM_TABLE}, under "
            f"{FULL_PARSE_FLOOR_PCT}%; nothing replaced. → check bronze.orders "
            f"is whole; a shrink that is meant runs with force=True"
        )
    return None


async def _write_chunked(conn, sql: str, rows: Sequence[tuple]) -> None:
    for start in range(0, len(rows), CHUNK):
        await conn.executemany(sql, rows[start:start + CHUNK])


def lock_timeout_setting(seconds: float) -> str:
    """`seconds` as a `lock_timeout` value Postgres cannot read as "no limit".

    Milliseconds, and never under one: Postgres reads `0` as no timeout at all,
    so whole seconds would turn any bound under a second — a test's, or a
    tuned one — into an unbounded wait.
    """
    return f"{max(1, int(seconds * 1000))}ms"


async def _lock(conn) -> None:
    """Bound every lock wait in this transaction, then take the parse's own.

    `SET LOCAL`, so the bound ends with the transaction and never leaks into a
    pooled connection's next user.
    """
    await conn.execute(f"SET LOCAL lock_timeout = '{lock_timeout_setting(PG_LOCK_WAIT_S)}'")
    await conn.execute("SELECT pg_advisory_xact_lock($1)", ADVISORY_LOCK_KEY)


@contextlib.asynccontextmanager
async def _whole_parse(conn) -> AsyncIterator[None]:
    """The parse's key for the session, held across a full parse's three
    transactions: WHAT SERIALISES THEM. Waited for as `_lock` waits. A
    session's advisory locks are re-entrant, so `_lock` is granted at once
    inside it."""
    async with conn.transaction():
        await conn.execute(f"SET LOCAL lock_timeout = '{lock_timeout_setting(PG_LOCK_WAIT_S)}'")
        await conn.execute("SELECT pg_advisory_lock($1)", ADVISORY_LOCK_KEY)
    try:
        yield
    finally:
        # A session that ended has let it go already, and the pool's reset
        # unlocks whatever a failure here would leave.
        with contextlib.suppress(Exception):
            await conn.execute("SELECT pg_advisory_unlock($1)", ADVISORY_LOCK_KEY)


async def _append_verdicts(conn, kind: str) -> int:
    """The verdict log's content diff, inside `run_own_transaction`'s
    transaction: the parse's key, the rows, the self-check. Returns how many
    rows it appended; raises `CaptureRefused` when the self-check refuses."""
    from core.analytics_captures import CaptureRefused

    started = time.monotonic()
    # After the key: no parse commits between this read of the table and the
    # self-check, and `known_from` is later than every earlier capture's,
    # whose transaction held the key until it committed.
    await _lock(conn)
    known_from = await conn.fetchval("SELECT clock_timestamp()")
    unlogged = await conn.fetch(_UNLOGGED_SQL)
    earlier = await asyncio.to_thread(not_these_rules, unlogged) if unlogged else []
    status = await conn.execute(VERDICT_INSERT_SQL, known_from, RULE_VERSION, kind,
                                earlier, earlier_rules())
    check = await conn.fetchrow(VERDICT_CHECK_SQL)
    if check["differing"] or check["mishashed"]:
        raise CaptureRefused(
            f"{check['differing']} order(s) whose latest captured verdict is not "
            f"{UTM_TABLE}'s after the capture (e.g. {check['differing_ids'] or []}), "
            f"{check['mishashed']} whose latest row_hash is not its columns' "
            f"(e.g. {check['mishashed_ids'] or []}); nothing appended",
            differing=check["differing"],
            differing_ids=tuple(check["differing_ids"] or ()),
            mishashed=check["mishashed"],
            mishashed_ids=tuple(check["mishashed_ids"] or ()))
    appended = int(str(status).rsplit(" ", 1)[-1])
    if appended:
        logger.info("Order channel verdicts: %d appended (%s, %s) in %d ms",
                    appended, kind, RULE_VERSION,
                    int((time.monotonic() - started) * 1000))
    return appended


async def capture_verdicts(conn, *, full: bool) -> bool:
    """Append what this parse moved to `app.order_channel_verdicts`, in a
    transaction of its own on the parse's connection once the parse has
    committed. Never raises, a cancellation apart: a failure is the capture's,
    rolled back, stamped and logged by `run_own_transaction`, and never the
    parse's. `full` is a full parse's, whose changes are `reclassify`."""
    from core.analytics_captures import run_own_transaction

    kind = RECLASSIFY if full else CHANGE
    return await run_own_transaction(
        VERDICTS_TABLE, lambda c: _append_verdicts(c, kind), conn=conn)


async def parse_incremental(pool=None) -> Dict[str, Any]:
    """Parse what is new or changed in `bronze.orders` into the table. Raises.

    One transaction: the advisory lock, the selection, the parse (in a thread),
    the upsert and the OK watermark. Reading after the lock is what makes a
    concurrent full parse harmless — this run sees what that one committed and
    never overwrites it with a verdict read before it.

    The caller holds `PG_LAYER_LOCK`, or needs no ordering against another
    in-process writer of this table; see the module docstring.
    """
    from core.pg import get_pool, require_revision
    from core.pg_landing import _WATERMARK_OK, _record_failure

    started = time.monotonic()
    try:
        # Both inside the try: `require_revision`
        # raising is `web` deployed ahead of `migrate`, which is exactly the
        # failure worth naming in the watermark.
        pool = pool or await get_pool()
        await require_revision()

        async with pool.acquire() as conn:
            async with conn.transaction():
                await _lock(conn)
                records = await conn.fetch(INCREMENTAL_SELECT_SQL)
                rows = await asyncio.to_thread(parse_rows, records)
                if rows:
                    await _write_chunked(conn, upsert_sql(), rows)
                # The whole table, not this run's delta: the watermark's
                # `last_rows` reads as "how much should be here" everywhere
                # else, and a quiet run recording zero would read as empty.
                total = await conn.fetchval(COUNT_SQL)
                # Zero parsed is a success like any other. See the docstring.
                await conn.execute(_WATERMARK_OK, UTM_TABLE, total)
            # Committed: the verdict log reads what this run left. Never
            # raises, so nothing it does reaches the `except` below.
            await capture_verdicts(conn, full=False)
    except Exception as exc:
        await _record_failure(UTM_TABLE, f"{type(exc).__name__}: {exc}")
        raise

    result = {
        "parsed": len(rows),
        "rows": total,
        "duration_ms": int((time.monotonic() - started) * 1000),
    }
    logger.info("Order UTM parsed in Postgres (incremental): %s", result)
    return result


async def parse_full(pool=None, *, force: bool = False) -> Dict[str, Any]:
    """Re-parse every commented order and replace the table whole. Raises on a
    fault; refuses a shrink.

    A refusal returns `{"refused": why, "parsed_rows": n, "current_rows": m}`
    rather than raising — the copy out of DuckDB's contract, for its reason: nothing
    is wrong with Postgres, the input is what is wrong, and the table holding
    its previous verdicts is the correct state.

    Where a refusal, or a failure, stays on record: in what this returns or
    raises to its caller, and — for a refusal — in the ERROR log. It is also written into the
    watermark, but `silver.order_utm`'s row there is the incremental's liveness
    stamp, and the next successful incremental resets `failures_since_ok` and
    clears `last_error`. Under `KS_PG_DERIVE=own` that is the next derivation,
    which a reclassify does not trigger, so it can be up to the 60-minute
    heartbeat away: the canary or the 07:30 check may or may not see the
    refusal in between. That is right for the row, which says whether the
    parser is alive, and it means the watermark is not where a turned-away
    reclassify is kept. A raised failure reaches a log only through the
    caller; this module logs refusals, not exceptions.

    Refused too, with nothing parsed into the table, when the verdict log did
    not keep what the table holds first (`UNLOGGED_REFUSAL`, owner decision
    D12): the switch off, or the capture failing. `force` passes both.

    Takes `PG_LAYER_LOCK` itself, so it must never be called by code already
    holding it: `asyncio.Lock` is not reentrant, and the call would wait out
    `LOCK_WAIT_S` on itself and then fail.
    """
    from core.pg_landing import _record_failure
    from core.pg_silver import PG_LAYER_LOCK

    try:
        await asyncio.wait_for(PG_LAYER_LOCK.acquire(), timeout=LOCK_WAIT_S)
    except Exception as exc:
        await _record_failure(
            UTM_TABLE,
            f"{type(exc).__name__}: PG_LAYER_LOCK was not free within "
            f"{LOCK_WAIT_S} s; the full UTM parse did not run",
        )
        raise
    try:
        return await _parse_full_locked(pool, force=force)
    finally:
        PG_LAYER_LOCK.release()


# Why a full parse is refused when the verdict log did not keep what it would
# replace (owner decision D12). `meta.mirror_state.last_error` quotes the
# first 300 characters, so the lever comes early.
UNLOGGED_REFUSAL = (
    "refused: the verdict log did not keep the verdicts a full parse would "
    f"replace (owner decision D12: {VERDICTS_TABLE} lands before any "
    "reclassify); nothing replaced. → unset KS_ANALYTICS_CAPTURES=off, or read "
    "last_error in meta.mirror_state capture.app.order_channel_verdicts; a "
    "parse that is meant without it runs with force=True")


async def _parse_full_locked(pool, *, force: bool) -> Dict[str, Any]:
    from core.pg import get_pool, require_revision
    from core.pg_landing import _WATERMARK_OK, _record_failure

    started = time.monotonic()
    refused: Optional[str] = None
    logged = False
    try:
        pool = pool or await get_pool()
        await require_revision()

        async with pool.acquire() as conn, _whole_parse(conn):
            # D12: what the table holds is in the log before anything
            # replaces it — the verdicts a reclassify overwrites are the ones
            # the log exists for. An incremental capture, so a change the
            # last parse moved and no capture has kept yet is `change`, and
            # the seed against an empty log is `first`. Under PG_LAYER_LOCK
            # and the key, so no parse of any process lands in between.
            pre_logged = await capture_verdicts(conn, full=False)
            async with conn.transaction():
                await _lock(conn)
                # Counted in the transaction that would replace the table,
                # after the lock, so the number compared is what it replaces.
                current = await conn.fetchval(COUNT_SQL)
                records = await conn.fetch(FULL_SELECT_SQL)
                rows = await asyncio.to_thread(parse_rows, records)
                if not force:
                    refused = (UNLOGGED_REFUSAL if not pre_logged
                               else refusal(len(rows), current))
                if refused is None:
                    # DELETE, never TRUNCATE: see the module docstring.
                    await conn.execute(f"DELETE FROM {UTM_TABLE}")
                    await _write_chunked(conn, insert_sql(), rows)
                    await conn.execute(_WATERMARK_OK, UTM_TABLE, len(rows))
            # A refused parse replaced nothing, so it has nothing to log.
            if refused is None:
                logged = await capture_verdicts(conn, full=True)
    except Exception as exc:
        await _record_failure(UTM_TABLE, f"{type(exc).__name__}: {exc}")
        raise

    if refused is not None:
        # After the transaction has closed: the recorder takes a connection of
        # its own, and one asked for while this still held one would wait on
        # itself in a pool of size one.
        await _record_failure(UTM_TABLE, refused)
        logger.error("Order UTM full parse refused; the table keeps its rows: %s", refused)
        return {"refused": refused, "parsed_rows": len(rows), "current_rows": current}

    result = {
        "rows": len(rows),
        "replaced": current,
        "duration_ms": int((time.monotonic() - started) * 1000),
        # Whether the verdict log kept what this parse moved, as `reclassify`
        # — where the operator of a reclassify reads its outcome, this line.
        # False is a gap the next derivation's capture fills as `change`.
        "verdicts_logged": logged,
    }
    if force:
        result["forced"] = True
    logger.info("Order UTM parsed in Postgres (full): %s", result)
    return result


async def parse_incremental_locked(pool=None) -> Dict[str, Any]:
    """`parse_incremental` under `PG_LAYER_LOCK`, waited for at most
    `LOCK_WAIT_S`. Raises.

    For the callers that do not hold the lock already: the derivation's last
    step, which runs after the derivations have let it go, and the two doors
    that only add. A bounded wait for `parse_full`'s reason — two of those
    callers are HTTP handlers, and the ClickHouse shippers hold the same lock
    across network I/O — and a wait that runs out is written into the
    watermark the way `parse_full` writes its own: the parse did not run.
    """
    from core.pg_landing import _record_failure
    from core.pg_silver import PG_LAYER_LOCK

    try:
        await asyncio.wait_for(PG_LAYER_LOCK.acquire(), timeout=LOCK_WAIT_S)
    except Exception as exc:
        await _record_failure(
            UTM_TABLE,
            f"{type(exc).__name__}: PG_LAYER_LOCK was not free within "
            f"{LOCK_WAIT_S} s; the incremental UTM parse did not run",
        )
        raise
    try:
        return await parse_incremental(pool)
    finally:
        PG_LAYER_LOCK.release()


async def reparse_router(*, full: bool = False,
                         force: bool = False) -> Dict[str, Any]:
    """Carry a re-parse that went round the derivation to the table. Never
    raises.

    Called by the four doors; see THE ROUTER in the module docstring. `full`
    says the door re-parses everything, so the table is replaced whole
    rather than topped up. `force` is the CLI's flag and nobody else's.

    The parse reads `bronze.orders`, which the backfills reach before they
    get here — through `pg_orders_write.restore_manager_comments` since step
    14's S14-09. It took the DuckDB store as its first argument until S14-15,
    for the copy out of DuckDB it shipped under `KS_UTM_PARSE=duckdb`.
    """
    from core.mirror_reconciliation import configured

    if not configured():
        return {"skipped": "KS_PG_DSN is not set"}
    try:
        if full:
            return await parse_full(force=force)
        return await parse_incremental_locked()
    except Exception as exc:  # noqa: BLE001 — see the docstring
        # The failure is already in the watermark (both parses record before
        # they raise); this is the line in the log beside it.
        logger.error(
            "Order UTM not parsed in Postgres after a re-parse — /traffic "
            "keeps the previous verdicts until the next derivation: %s",
            exc, exc_info=True,
        )
        return {"error": f"{type(exc).__name__}: {exc}"}
