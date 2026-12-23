"""К3's shadow: the Rust worker's derivation, judged every night against the
live one (the Rust plan, revision 4, К3 step 3).

WHAT IS COMPARED

The worker runs `pg_warehouse_derive` into a `_rust` table beside each table
the job writes (`ks_worker::derive`, revision 0049), every minute while
`KS_WORKER_SHADOW` lists `derive`, as web's scheduler runs the live job. Each
night both are read in one REPEATABLE READ snapshot and compared, tolerance
zero, every row both ways (`EXCEPT ALL`):

- Silver, every column the derivation writes (`pg_silver.SILVER_COLUMNS`);
- Gold, every column of both grains (`pg_gold.GOLD_COLUMNS`);
- the UTM verdicts, every column the parse writes (`pg_utm_parse.
  UTM_COLUMNS`), `parsed_at` apart where the order has no `updated_at`:
  there the parse writes its own clock;
- the verdict log, each order's latest row (as its readers take it, the
  latest `known_from`), every column but the log's id and that clock.

WHEN THE TWO ARE COMPARABLE

They derive at different moments, each on its own floor, and nothing is held
for the comparison. Two derivations read the same rows when both read the
signal as it stands now: every write to what the derivation reads raises
`meta.derivation_signal.requested` in the writer's own transaction
(`pg_derivation.mark`), so a run whose `requested_seen` is today's
`requested` began after the last such write had committed, and none has
committed since. A mark that was dropped (`heal_dropped_marks`'s case) still
moved `bronze.orders.mirrored_at`, so the high water each run's validation
recorded must be today's too. In one snapshot the judge reads the signal, the
high water and both journals' last rows, then:

- Silver and Gold are comparable when each side's last run succeeded, passed
  its validation, saw today's `requested` and recorded today's high water;
- the UTM verdicts, when besides each side's parse succeeded after that run
  began (its state row's `last_ok_at`) and the shadow has been seeded;
- the verdict log, when besides each side's capture succeeded after its
  parse, and captures are on (`KS_ANALYTICS_CAPTURES`, read by both).

A side that read the signal before the last write is owed a run and takes it
within its floor, so the judge looks again every `POLL_S` for `WAIT_S`, then
compares what is comparable and names the rest. Comparing in one snapshot
matters too: a run in flight commits Silver, Gold and its journal row in
three transactions, and a snapshot taken between them reads a table the
journal does not describe yet — which can only be one derived from today's
rows, or the stamps would not be today's.

THE SEED

The shadow's UTM table and verdict log start as copies of the live ones,
which the worker takes before its first parse (`rust_shadow.k3.seed` in
`meta.mirror_state`), so its incremental parse starts where the live one
stands, and a verdict the live table keeps from earlier rules is kept in the
shadow too. A reclassify (`POST /api/traffic/reclassify`) re-parses every
order in the live table and nowhere else: the shadow then differs until it
is seeded again, and the finding says so. `python -m core.rust_k3_shadow
reseed` forgets the seed, and the worker copies again before its next parse.

WHILE THE WORKER RUNS THE JOB ITSELF (К3 step 4)

Once `executor:pg_warehouse_derive` says rust, the live tables are the same
worker's as the shadow's, and comparing them says nothing about the port. So
the comparison stands down, whatever `KS_WORKER_SHADOW` lists, and comes back
by itself with the switch. Most of what it held has another judge that is
not the worker, none of them new: Silver, every row four times a day against a
recompute from bronze (`pg_silver_row_values`); Gold, every cell each morning
against ClickHouse's own aggregation, and its two grains against each other;
the orders themselves against KeyCRM at 05:30; that every order has a verdict,
each morning (`pg_order_utm_*`). What had none is what a verdict says. The
worker's parser decides it alone, and the log's self-check compares the log
with the table, not with the rules. So the night asks that instead
(`live_findings`): Python's parser decides again every verdict stored since
the switch and compares every column, and every label of the log is held to
this code's rules. `rust_k3_live_differs`, WARN, in the digest.

WHEN IT RUNS

At 02:50, 03:50 and 04:50 Kyiv, quiet hours for the order sync and before
the 05:15 status refresh. The first attempt that compares everything, or
finds a difference, journals the night as layer `rust_k3_shadow`; the last
journals what it has. Every finding is WARN, read in the 09:00 digest, never
a page.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from core import job_lease
from core.rust_derive_live import JOB

logger = logging.getLogger(__name__)

LAYER = "rust_k3_shadow"
SHADOW_ENV = "KS_WORKER_SHADOW"
SHADOW_NAME = "derive"
APPLICATION_NAME = "ks-k3-shadow"

# `pg_derivation.LAYER`, the signal's and the journals' layer.
DERIVATION_LAYER = "warehouse"
LIVE_RUNS = "meta.derivation_runs"
SHADOW_RUNS = "meta.derivation_runs_rust"

STATE_PREFIX = "rust_shadow."
# The state rows each side stamps: the parse's (`pg_utm_parse.UTM_TABLE`) and
# the capture's (`analytics_captures.state_row`), and the shadow's own.
UTM_STATE = "silver.order_utm"
CAPTURE_STATE = "capture.app.order_channel_verdicts"
SEED_STATE = STATE_PREFIX + "k3.seed"
SHADOW_STATES = tuple(STATE_PREFIX + row for row in (
    "silver.orders", "gold.daily_revenue", "meta.derivation_runs", UTM_STATE,
    CAPTURE_STATE)) + (SEED_STATE,)

KYIV = ZoneInfo("Europe/Kyiv")
ATTEMPT_HOURS = "2-4"
ATTEMPT_MINUTE = 50
FINAL_HOUR = 4
WAIT_S = 900.0
POLL_S = 15.0
MAX_SAMPLES = 10
STATEMENT_TIMEOUT = "120s"
# `pg_derivation.HEARTBEAT` twice: a shadow derives at least hourly while
# the worker runs it, and one silent for longer is not running.
SILENT_AFTER = timedelta(hours=2)


# ─── the pairs ───────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Pair:
    name: str          # the finding's table: the live table's name
    live: str
    shadow: str
    projection: str    # `SELECT …` over `{table}`, the columns compared
    key: str           # each differing row's sample id, over the projection


def _silver() -> Pair:
    from core.pg_silver import SILVER_COLUMNS

    return Pair("silver.orders", "silver.orders", "silver.orders_rust",
                f"SELECT {', '.join(SILVER_COLUMNS)} FROM {{table}}", "id")


def _gold() -> Pair:
    from core.pg_gold import GOLD_COLUMNS

    # A cell's sample is its day, as YYYYMMDD: the journal keeps integers.
    return Pair("gold.daily_revenue", "gold.daily_revenue", "gold.daily_revenue_rust",
                f"SELECT {', '.join(GOLD_COLUMNS)} FROM {{table}}",
                "to_char(date, 'YYYYMMDD')::int")


def _utm() -> Pair:
    from core.pg_utm_parse import UTM_COLUMNS

    columns = ", ".join(
        "CASE WHEN o.updated_at IS NULL THEN NULL ELSE u.parsed_at END AS parsed_at"
        if c == "parsed_at" else f"u.{c}" for c in UTM_COLUMNS)
    return Pair("silver.order_utm", "silver.order_utm", "silver.order_utm_rust",
                f"SELECT {columns} FROM {{table}} u "
                f"LEFT JOIN bronze.orders o ON o.id = u.order_id", "order_id")


def _verdicts() -> Pair:
    from core.pg_utm_parse import VERDICT_COLUMNS

    columns = ", ".join(f"v.{c}" for c in ("order_id", "rule_version", "change_kind",
                                           *VERDICT_COLUMNS, "row_hash"))
    return Pair("app.order_channel_verdicts", "app.order_channel_verdicts",
                "app.order_channel_verdicts_rust",
                f"SELECT DISTINCT ON (v.order_id) {columns} FROM {{table}} v "
                f"ORDER BY v.order_id, v.known_from DESC, v.id DESC", "order_id")


def pairs(*, captures: bool) -> Tuple[Pair, ...]:
    """What a night compares: the verdict log only while captures are on."""
    found = (_silver(), _gold(), _utm())
    return found + (_verdicts(),) if captures else found


def difference_sql(pair: Pair) -> str:
    """One statement: both sides' rows, what each has the other lacks, and up
    to `MAX_SAMPLES` keys of those rows."""
    live = pair.projection.format(table=pair.live)
    shadow = pair.projection.format(table=pair.shadow)
    return f"""
WITH live AS ({live}),
shadow AS ({shadow}),
only_live AS (SELECT * FROM live EXCEPT ALL SELECT * FROM shadow),
only_shadow AS (SELECT * FROM shadow EXCEPT ALL SELECT * FROM live)
SELECT (SELECT count(*) FROM live) AS rows_live,
       (SELECT count(*) FROM shadow) AS rows_shadow,
       (SELECT count(*) FROM only_live) AS only_live,
       (SELECT count(*) FROM only_shadow) AS only_shadow,
       (SELECT array_agg(k ORDER BY k) FROM (
            SELECT DISTINCT {pair.key} AS k
            FROM (SELECT * FROM only_live UNION ALL SELECT * FROM only_shadow) d
            ORDER BY 1 LIMIT {MAX_SAMPLES}) s) AS sample
"""


# ─── what the night found ────────────────────────────────────────────────────

@dataclass
class Difference:
    table: str
    only_live: int
    only_shadow: int
    rows_live: int
    rows_shadow: int
    sample: Tuple[int, ...] = ()

    @property
    def differs(self) -> bool:
        return bool(self.only_live or self.only_shadow)


@dataclass
class Night:
    expected: List[str] = field(default_factory=list)
    compared: List[str] = field(default_factory=list)
    differences: List[Difference] = field(default_factory=list)
    unwatched: List[str] = field(default_factory=list)
    failing: List[str] = field(default_factory=list)
    # Live verdicts a reclassify wrote since the shadow's seed.
    reclassified: int = 0

    @property
    def differs(self) -> bool:
        return any(d.differs for d in self.differences)

    @property
    def complete(self) -> bool:
        return bool(self.expected) and set(self.compared) == set(self.expected)


# The conditions this files, WARN on its own layer.
DIFFERS = "rust_k3_differs"
UNWATCHED = "rust_k3_unwatched"
FAILING = "rust_k3_failing"
LIVE_DIFFERS = "rust_k3_live_differs"
CONDITIONS = (DIFFERS, UNWATCHED, FAILING, LIVE_DIFFERS)

CLEARS: Dict[str, str] = {
    DIFFERS: "a night's comparison finds every К3 shadow equal to its live table",
    UNWATCHED: "a night compares every К3 shadow",
    FAILING: "a night on which the shadow's derivation, seed, parse and capture all "
             "last succeeded",
    LIVE_DIFFERS: "a night finds every UTM verdict the worker stored to be the one "
                  "Python's parser makes",
}

HUMAN_NAMES: Dict[str, str] = {
    DIFFERS: "a К3 shadow differs from its live table",
    UNWATCHED: "the К3 shadow not compared tonight",
    FAILING: "the Rust worker's shadow derivation is failing",
    LIVE_DIFFERS: "UTM verdicts the Rust worker stored are not Python's",
}


def configured() -> bool:
    """Whether `KS_WORKER_SHADOW` lists `derive`: the worker derives the
    shadow and the night judges it."""
    listed = os.getenv(SHADOW_ENV, "")
    return SHADOW_NAME in {name.strip() for name in listed.split(",")}


def _issue(name: str, table: str, count: int, description: str,
           samples: Sequence[int] = ()) -> Any:
    from core.data_quality import IntegrityIssue, Severity

    return IntegrityIssue(check_name=name, table_name=table, severity=Severity.WARN,
                          count=max(int(count), 1),
                          sample_ids=tuple(samples[:MAX_SAMPLES]), description=description)


RESEED_HINT = ("; a reclassify wrote {n} live verdicts since the seed, which the shadow "
               "does not run: python -m core.rust_k3_shadow reseed")


def findings(night: Night) -> List[Any]:
    """The night's findings for the digest, or none."""
    issues = []
    for d in night.differences:
        if not d.differs:
            continue
        description = (f"{d.table}: {d.only_live} of Python's {d.rows_live} rows are not "
                       f"the shadow's, {d.only_shadow} of the shadow's {d.rows_shadow} are "
                       f"not Python's")
        if night.reclassified and d.table in ("silver.order_utm",
                                              "app.order_channel_verdicts"):
            description += RESEED_HINT.format(n=night.reclassified)
        issues.append(_issue(DIFFERS, d.table, d.only_live + d.only_shadow, description,
                             d.sample))
    if night.unwatched:
        issues.append(_issue(UNWATCHED, SHADOW_RUNS, len(night.unwatched),
                             "not compared tonight: " + "; ".join(night.unwatched)))
    if night.failing:
        issues.append(_issue(FAILING, SHADOW_RUNS, len(night.failing),
                             "; ".join(night.failing)))
    return issues


# ─── when the two are comparable ─────────────────────────────────────────────

_RUN_SQL = """
SELECT started_at, ended_at, requested_seen, error, validation_passed,
       (validation->>'bronze_max_mirrored_at')::timestamptz AS high_water
FROM {table} WHERE layer = $1 ORDER BY id DESC LIMIT 1
"""

_STAMPS_SQL = """
SELECT table_name, last_ok_at, failures_since_ok, last_error
FROM meta.mirror_state WHERE table_name = ANY($1::text[])
"""

_RECLASSIFIED_SQL = """
SELECT count(*) FROM app.order_channel_verdicts
WHERE change_kind = 'reclassify' AND known_from > $1
"""


@dataclass
class State:
    """What one snapshot says about both sides."""
    requested: Optional[int]
    high_water: Optional[datetime]
    live_run: Optional[Mapping[str, Any]]
    shadow_run: Optional[Mapping[str, Any]]
    stamps: Dict[str, Mapping[str, Any]]
    reclassified: int = 0


async def read_state(conn) -> State:
    requested = await conn.fetchval(
        "SELECT requested FROM meta.derivation_signal WHERE layer = $1", DERIVATION_LAYER)
    high_water = await conn.fetchval("SELECT max(mirrored_at) FROM bronze.orders")
    live_run = await conn.fetchrow(_RUN_SQL.format(table=LIVE_RUNS), DERIVATION_LAYER)
    shadow_run = await conn.fetchrow(_RUN_SQL.format(table=SHADOW_RUNS), DERIVATION_LAYER)
    names = [UTM_STATE, CAPTURE_STATE, *SHADOW_STATES]
    stamps = {r["table_name"]: r for r in await conn.fetch(_STAMPS_SQL, names)}
    seeded = (stamps.get(SEED_STATE) or {}).get("last_ok_at")
    reclassified = (int(await conn.fetchval(_RECLASSIFIED_SQL, seeded))
                    if seeded is not None else 0)
    return State(requested, high_water, live_run, shadow_run, stamps, reclassified)


def _derived(side: str, run: Optional[Mapping[str, Any]], state: State) -> Optional[str]:
    """Why `side`'s last run did not read the rows as they stand, or None."""
    if run is None:
        return f"{side} has not derived yet"
    if run["error"] is not None:
        return f"{side}'s last derivation failed"
    if not run["validation_passed"]:
        return f"{side}'s last derivation did not pass its validation"
    if run["requested_seen"] != state.requested:
        return (f"{side}'s last derivation saw signal {run['requested_seen']}, "
                f"it stands at {state.requested}")
    if run["high_water"] != state.high_water:
        return f"bronze.orders was written after {side}'s last derivation"
    return None


def _stamped(side: str, what: str, stamp: Optional[Mapping[str, Any]],
             after: Optional[datetime], since: str) -> Optional[str]:
    """Why `side`'s `what` has not succeeded since `after`, or None."""
    if stamp is None or stamp["last_ok_at"] is None:
        return f"{side}'s {what} never succeeded"
    if stamp["failures_since_ok"]:
        return f"{side}'s last {what} failed"
    if after is not None and stamp["last_ok_at"] < after:
        return f"{side} has not run its {what} since {since}"
    return None


def readiness(state: State, compared: Sequence[Pair]) -> Dict[str, Optional[str]]:
    """Each pair's reason not to be compared in this snapshot, or None."""
    sides = (("Python", state.live_run, ""), ("the shadow", state.shadow_run, STATE_PREFIX))
    derived: Optional[str] = None
    for side, run, _ in sides:
        derived = derived or _derived(side, run, state)
    parsed = derived
    if parsed is None and (state.stamps.get(SEED_STATE) or {}).get("last_ok_at") is None:
        parsed = "the shadow was never seeded (the worker seeds it before its next parse)"
    for side, run, prefix in sides:
        if parsed is None and run is not None:
            parsed = _stamped(side, "UTM parse", state.stamps.get(prefix + UTM_STATE),
                              run["started_at"], "its last derivation")
    captured = parsed
    for side, _, prefix in sides:
        utm = state.stamps.get(prefix + UTM_STATE)
        if captured is None and utm is not None:
            captured = _stamped(side, "verdict capture",
                                state.stamps.get(prefix + CAPTURE_STATE),
                                utm["last_ok_at"], "its last parse")
    reasons = {"silver.orders": derived, "gold.daily_revenue": derived,
               "silver.order_utm": parsed, "app.order_channel_verdicts": captured}
    return {pair.name: reasons[pair.name] for pair in compared}


def failing(state: State, now: datetime) -> List[str]:
    """The shadow's own failures, whatever is comparable."""
    found = []
    run = state.shadow_run
    if run is not None and run["error"] is not None:
        found.append(f"the shadow's last derivation failed: {str(run['error'])[:300]}")
    elif run is not None and not run["validation_passed"]:
        found.append("the shadow's last derivation did not pass its validation")
    if run is not None and run["ended_at"] is not None and now - run["ended_at"] > SILENT_AFTER:
        found.append(f"the shadow has not derived since {run['ended_at'].isoformat()}: is the "
                     f"worker running, and does its {SHADOW_ENV} list {SHADOW_NAME}?")
    for row in SHADOW_STATES:
        stamp = state.stamps.get(row)
        if stamp is not None and stamp["failures_since_ok"]:
            found.append(f"{row}: {stamp['failures_since_ok']} failure(s) since its last "
                         f"success: {str(stamp['last_error'] or '')[:300]}")
    return found


# ─── while the worker runs the job itself ────────────────────────────────────

_SWITCH_SQL = "SELECT value, updated_at FROM meta.chain_watermarks WHERE key = $1"

# Since when the log carries this code's rules: a verdict stored earlier may be
# one of the rules before them, which the table keeps until its order moves.
_RULES_SINCE_SQL = "SELECT min(known_from) FROM app.order_channel_verdicts WHERE rule_version = $1"

# A label no rules of this code's write, on a row captured since $1.
_MISLABELLED_SQL = """
SELECT count(*) AS n, (array_agg(order_id ORDER BY id DESC))[1:$3] AS sample,
       array_agg(DISTINCT rule_version) AS versions
FROM app.order_channel_verdicts
WHERE known_from >= $1 AND rule_version <> ALL($2::text[])
"""


async def switched_at() -> Optional[datetime]:
    """When the job became the worker's, or None while it is Python's."""
    conn = await _connect()
    try:
        row = await conn.fetchrow(_SWITCH_SQL, job_lease.switch_key(JOB))
    finally:
        await conn.close()
    if row is None or job_lease.executor_of(row["value"]) != job_lease.RUST:
        return None
    return row["updated_at"]


async def journals_nightly() -> bool:
    """Whether a night is journalled here, so that the 09:00 digest reads the
    layer only where one is owed: the shadow is listed, or the worker runs the
    job. Never raises: the digest goes out whatever this says."""
    if configured():
        return True
    try:
        return _has_store() and await switched_at() is not None
    except Exception as e:  # noqa: BLE001 — the digest is not this check's to fail
        logger.warning("K3 night: %s could not be read for the digest: %s: %s",
                       job_lease.switch_key(JOB), type(e).__name__, e)
        return False


def _has_store() -> bool:
    from core.pg import DSN_ENV

    return bool(os.getenv(DSN_ENV, "").strip())


def _decided_sql() -> str:
    """The verdicts stored since $1 beside the comment each was read from: an
    order whose comment has moved since, or was emptied, waits for its parse."""
    from core.pg_utm_parse import UTM_COLUMNS, UTM_TABLE

    columns = ", ".join(f"u.{c}" for c in UTM_COLUMNS[:-1])
    return (f"SELECT {columns}, o.manager_comment FROM {UTM_TABLE} u "
            f"JOIN bronze.orders o ON o.id = u.order_id "
            f"WHERE u.mirrored_at >= $1 AND o.manager_comment <> '' "
            f"AND (o.updated_at IS NULL OR o.updated_at <= u.parsed_at) ORDER BY u.order_id")


def decided_otherwise(records: Sequence[Any]) -> Dict[int, Tuple[str, ...]]:
    """The orders whose stored verdict is not what Python's parser makes of
    their comment, with the columns that differ. Pure, for a thread."""
    from core.pg_utm_parse import UTM_COLUMNS
    from core.utm_classify import utm_columns

    names = UTM_COLUMNS[1:-1]
    found = {}
    for record in records:
        columns = tuple(name for name, value in zip(names, utm_columns(record["manager_comment"]))
                        if record[name] != value)
        if columns:
            found[int(record["order_id"])] = columns
    return found


async def live_findings(switched: datetime) -> Tuple[List[Any], int]:
    """What the night files about the worker's own verdicts, and how many it
    decided again."""
    from core.pg_silver import RULE_LOADED_AT
    from core.pg_utm_parse import UTM_TABLE, VERDICTS_TABLE, earlier_rules
    from core.pg_warehouse_dq import WORKER_DEPLOY_GAP
    from core.utm_classify import RULE_VERSION

    conn = await _connect()
    try:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            rules = await conn.fetchval(_RULES_SINCE_SQL, RULE_VERSION)
            since = None if rules is None else max(switched, rules)
            decided = [] if since is None else await conn.fetch(_decided_sql(), since)
            # Labels from when this process had its rules and a worker of the
            # same deploy had taken over: a deploy that changes the rules
            # leaves a day of rows labelled with the ones before.
            labels = await conn.fetchrow(
                _MISLABELLED_SQL, max(switched, RULE_LOADED_AT + WORKER_DEPLOY_GAP),
                [RULE_VERSION, earlier_rules()], MAX_SAMPLES)
    finally:
        await conn.close()
    issues = []
    wrong = await asyncio.to_thread(decided_otherwise, decided)
    if wrong:
        columns = sorted({c for named in wrong.values() for c in named})
        issues.append(_issue(
            LIVE_DIFFERS, UTM_TABLE, len(wrong),
            f"{len(wrong)} of the {len(decided)} UTM verdicts stored since "
            f"{since:%Y-%m-%d %H:%M} UTC are not what core.utm_classify makes of their "
            f"comments: {', '.join(columns)}", sorted(wrong)))
    if labels["n"]:
        issues.append(_issue(
            LIVE_DIFFERS, VERDICTS_TABLE, labels["n"],
            f"{labels['n']} verdict-log rows are labelled {', '.join(sorted(labels['versions']))}, "
            f"and this code's rules are {RULE_VERSION}", tuple(labels["sample"])))
    return issues, len(decided)


# ─── the night ───────────────────────────────────────────────────────────────

async def _connect():
    import asyncpg

    from core.pg import dsn

    return await asyncpg.connect(dsn(), server_settings={"application_name": APPLICATION_NAME},
                                 timeout=10)


async def _compare(conn, pair: Pair) -> Difference:
    row = await conn.fetchrow(difference_sql(pair))
    return Difference(pair.name, int(row["only_live"]), int(row["only_shadow"]),
                      int(row["rows_live"]), int(row["rows_shadow"]),
                      tuple(int(k) for k in row["sample"] or ()))


async def judge(*, wait_s: float = WAIT_S, poll_s: float = POLL_S) -> Night:
    """Look every `poll_s` until both sides are comparable or `wait_s` has
    passed, then compare what is comparable, in one snapshot."""
    from core.analytics_captures import captures_on

    compared = pairs(captures=captures_on())
    deadline = time.monotonic() + wait_s
    conn = await _connect()
    try:
        while True:
            last = time.monotonic() >= deadline
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
                state = await read_state(conn)
                ready = readiness(state, compared)
                if last or all(why is None for why in ready.values()):
                    night = Night(expected=[p.name for p in compared],
                                  failing=failing(state, datetime.now(timezone.utc)),
                                  reclassified=state.reclassified)
                    for pair in compared:
                        why = ready[pair.name]
                        if why is not None:
                            night.unwatched.append(f"{pair.name}: {why}")
                            continue
                        night.compared.append(pair.name)
                        night.differences.append(await _compare(conn, pair))
                    return night
            await asyncio.sleep(poll_s)
    finally:
        await conn.close()


def kyiv_midnight(now: datetime) -> datetime:
    local = now.astimezone(KYIV)
    return datetime(local.year, local.month, local.day, tzinfo=KYIV).astimezone(timezone.utc)


def should_journal(night: Night, *, final: bool) -> bool:
    """Everything compared, a difference found, or the night's last attempt."""
    return final or night.differs or night.complete


async def _previous_run() -> Optional[datetime]:
    conn = await _connect()
    try:
        return await conn.fetchval(
            "SELECT max(started_at) FROM app.data_quality_runs WHERE layer = $1", LAYER)
    finally:
        await conn.close()


async def run_nightly(*, now: Optional[datetime] = None, final: Optional[bool] = None,
                      wait_s: float = WAIT_S, poll_s: float = POLL_S) -> Dict[str, Any]:
    """The job: judge the shadow and journal the night once, or, while the
    worker runs the job itself, its live verdicts. Never raises."""
    from core import dq_journal

    started = now or datetime.now(timezone.utc)
    if final is None:
        final = started.astimezone(KYIV).hour >= FINAL_HOUR
    try:
        switched = await switched_at() if _has_store() else None
        if switched is None and not configured():
            return {"skipped": f"{SHADOW_ENV} does not list {SHADOW_NAME}"}
        previous = await _previous_run()
        if previous is not None and previous >= kyiv_midnight(started):
            return {"skipped": "tonight's comparison is journalled"}
        if switched is not None:
            issues, decided = await live_findings(switched)
            ended = datetime.now(timezone.utc)
            run_id = await dq_journal.journal_run(
                started_at=started, ended_at=ended, as_of=ended,
                window_start=ended.date(), window_end=ended.date(), layer=LAYER,
                issues=issues, discrepancies=[], error_message=None)
            result = {"run_id": run_id, "live": True, "decided_again": decided,
                      "findings": [i.check_name for i in issues]}
            logger.info("K3 live verdicts judged: %s", result)
            return result
        night = await judge(wait_s=wait_s, poll_s=poll_s)
        if not should_journal(night, final=final):
            logger.info("K3 shadow: not comparable yet: %s", "; ".join(night.unwatched))
            return {"pending": night.unwatched}
        issues = findings(night)
        error = ("compared nothing: " + "; ".join(night.unwatched)) if not night.compared else None
        ended = datetime.now(timezone.utc)
        run_id = await dq_journal.journal_run(
            started_at=started, ended_at=ended, as_of=ended,
            window_start=ended.date(), window_end=ended.date(), layer=LAYER,
            issues=issues, discrepancies=[], error_message=error)
        result = {"run_id": run_id, "compared": night.compared,
                  "findings": [i.check_name for i in issues]}
        logger.info("K3 shadow judged: %s", result)
        return result
    except Exception as e:  # noqa: BLE001 — an optional comparison never fails the scheduler
        logger.exception("K3 shadow check failed")
        return {"error": f"{type(e).__name__}: {e}"}


async def reseed() -> Dict[str, Any]:
    """Forget the seed: the worker copies the live UTM table and verdict log
    into the shadow again before its next parse."""
    conn = await _connect()
    try:
        status = await conn.execute(
            "DELETE FROM meta.mirror_state WHERE table_name = $1", SEED_STATE)
    finally:
        await conn.close()
    return {"forgotten": status == "DELETE 1", "state_row": SEED_STATE}


def _main(argv: Sequence[str]) -> int:
    """`judge` compares now, waiting as the night does, and journals nothing;
    `reseed` forgets the seed."""
    logging.basicConfig(level=logging.INFO)
    if argv == ["judge"]:
        night = asyncio.run(judge())
        print(json.dumps({"compared": night.compared, "unwatched": night.unwatched,
                          "failing": night.failing,
                          "findings": [i.description for i in findings(night)]},
                         default=str))
        return 0
    if argv == ["reseed"]:
        print(json.dumps(asyncio.run(reseed())))
        return 0
    print("usage: python -m core.rust_k3_shadow judge|reseed", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(_main(sys.argv[1:]))
