"""ClickHouse's copy judged at night: the one verdict on it (the Rust plan,
revision 4, К1).

The Rust worker (`rust/crates/ks-worker`) ships the copy hourly while
`executor:ch_sync` says rust: Postgres' Silver whole, and Gold derived from it
inside ClickHouse. This reads that copy, the one everything reading ClickHouse
reads, and holds it against Postgres. Silver compares exact. Gold is compared
as two independent aggregations of one Silver, exact but for the cent
`avg_order_value` is allowed: the only independent check of Gold there is, and
required every day (the owner's decision OD-08 (a)).

Two checks stood here until К1's last step. The 07:30 job shipped a copy of its
own before it compared, so it judged Python's derivation and never the
worker's; and this module judged the worker's shadow, a second copy it shipped
beside Python's. Both went with Python's ship. The layer `rust_shadow`, the job
`rust_shadow_check` and this file keep their names: the journal's history and
the layer's age go on under them, and a renamed layer would have no last
success and page on the day it was deployed.

The archive (`history.order_versions`) is not read here: `reconcile_ch_history`
judges it at 07:30, with its stall and its heals.

WHY PYTHON JUDGES, NOT THE WORKER

A worker judging itself could share a bug between what it ships and how it
reads it back, and the comparison would agree with the copy. The worker needs
no new right either: it writes its tables and their state rows, and the
journal, the digest and the alert Gate stay Python's. When the checks move to
Rust (К4), this moves with them.

WHEN A COPY AND POSTGRES ARE COMPARABLE

A copy is shipped at some minute of the hour, and Silver may be rebuilt
after it. A copy is of the Silver it read, and `rebuild_silver` stamps
`meta.mirror_state['silver.orders']` in the same transaction as the rows,
with the transaction's start. So, read in one snapshot with that stamp:

- a copy equal to Postgres' Silver is right, whenever it was shipped;
- a copy that differs, shipped more than `MARGIN` after the stamp, read the
  Silver Postgres holds now, so the difference is the copy's;
- a copy that differs, shipped before the stamp or within `MARGIN` of it,
  may be of the previous Silver. Nothing can be said; the next attempt asks
  again.

`MARGIN` covers the seconds between a ship's read and its stamp, and between
a rebuild's stamp and its commit. The hourly heartbeat rebuilds Silver with
nothing changed, which moves the stamp and not the rows, so on a quiet night
the first rule decides. Gold is compared only when each side derived it after
its own Silver.

WHEN IT RUNS, AND WHAT A NIGHT COMES TO

Every ten minutes from 01:05 to 04:55 Kyiv, while orders mostly stand, until
one attempt settles the night. They were four, an hour apart, while a missed
night was a line in the digest. The worker ships hourly too, so those four
stood at one distance from its ships, and with a change an hour in Silver
about one night in six could miss all four; ten minutes apart, one lands soon
after a ship. That matters now that a missed night pages:

- everything compared and equal: journalled, and the conditions a night of
  this layer paged are announced resolved;
- a difference: `ch_silver_roundtrip` or `ch_engines_gold_*`, CRITICAL, paged
  at once, and the night is settled;
- nothing comparable yet, or nothing readable: the attempt answers `pending`
  and the next one asks again. The last one files `gold_values_unwatched`,
  CRITICAL, and pages it: nobody checked Gold that night. That run carries an
  error, so it moves no age and resolves nothing.

A run a person asked for (the alert's button, `/api/jobs/…/trigger`) judges
again at any hour, a settled night or not, and is always journalled, because
the layer's latest run is where the button sends them to look. By day orders
move, so it may well find the copy not comparable yet: that is a WARN,
`ch_reconcile_pending`, and never a page. Ship by hand first
(`docker exec ks-rust-worker /usr/local/bin/ks-worker ch-sync`).

The age of the last verdict is watched from the bot's container at 30 h
(`bot/canary.py`), so a judge that stops running pages too.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from core.ch_common import URL_ENV, configured, execute as _execute
from core.ch_silver import (
    GOLD_STATE as GOLD_SHIP,
    GOLD_TABLE,
    GOLD_WATCH_CONDITIONS,
    SILVER_STATE as SILVER_SHIP,
    SILVER_TABLE,
    compare_gold_cells,
    gold_values_unwatched,
)
from core.data_quality import IntegrityIssue, Severity
from core.job_lease import READ_SWITCH_SQL, RUST, executor_of, switch_key

logger = logging.getLogger(__name__)

JOB = "ch_sync"
LAYER = "rust_shadow"
SWITCH_KEY = switch_key(JOB)

# The state rows: Postgres' two rebuilds, and the worker's two ships.
SILVER_STAMP = "silver.orders"
GOLD_STAMP = "gold.daily_revenue"
SHIPS = (SILVER_SHIP, GOLD_SHIP)

MARGIN = timedelta(minutes=5)
# The worker ships hourly; a copy older than this is a worker not running.
STALE = timedelta(hours=3)
KYIV = ZoneInfo("Europe/Kyiv")
MAX_SAMPLES = 10

# The job's slots (Kyiv), and the first and the last of them. The last one
# ends the night, by the clock: a slot that fires late still does until
# `NIGHT_OVER`, and a catch-up at noon does not.
ATTEMPT_HOURS = "1-4"
ATTEMPT_MINUTES = "5-55/10"
FIRST_ATTEMPT = time(1, 5)
LAST_ATTEMPT = time(4, 55)
NIGHT_OVER = time(6)

# The longest normal silence between two verdicts: settled at the first slot
# one night and at the last the next. The Gate tells a new incident from a
# standing one by it. The slots' own gap, twenty hours, would call tomorrow's
# page of today's fault a new incident.
VERDICT_CADENCE_S = (
    timedelta(days=1)
    + (datetime.combine(datetime.min, LAST_ATTEMPT)
       - datetime.combine(datetime.min, FIRST_ATTEMPT))
).total_seconds()

# The worker's own state rows, never a page: the comparison says what a copy
# not shipped costs, and these say why.
LIVE_STALE = "rust_live_stale"
LIVE_FAILING = "rust_live_failing"
UNREACHABLE = "ch_silver_unreachable"
PENDING = "ch_reconcile_pending"

# What a night must have compared to be a verdict.
REQUIRED = ("silver", "gold")


# ─── What one snapshot of Postgres says ─────────────────────────────────────

@dataclass(frozen=True)
class State:
    """One `meta.mirror_state` row; an absent row is all None."""
    last_ok_at: Optional[datetime] = None
    failures: int = 0
    last_error: Optional[str] = None


@dataclass
class Snapshot:
    now: datetime
    states: Dict[str, State]
    switch: Optional[str]
    silver: List[Tuple[Any, ...]]
    gold: List[Tuple[Any, ...]]

    def state(self, name: str) -> State:
        return self.states.get(name, State())


def comparable(stamp: Optional[datetime], ship: Optional[datetime],
               margin: timedelta = MARGIN) -> bool:
    """Whether a copy shipped at `ship` read the Silver stamped `stamp`."""
    return stamp is not None and ship is not None and stamp + margin < ship


def silver_rows(records: Sequence[Mapping[str, Any]]) -> List[Tuple[Any, ...]]:
    """Postgres' Silver as the copy holds it: the timestamps in UTC to the
    second, which is what the table's `DateTime` stores."""
    from core.ch_silver import _TYPES
    from core.pg_silver import SILVER_COLUMNS

    out = []
    for record in records:
        row = []
        for name in SILVER_COLUMNS:
            value = record[name]
            if _TYPES[name] == "ts" and value is not None:
                value = value.astimezone(timezone.utc).replace(microsecond=0)
            row.append(value)
        out.append(tuple(row))
    return out


async def read_snapshot() -> Snapshot:
    """The stamps, the switch, Silver and Gold in one REPEATABLE READ
    snapshot: whatever commits meanwhile, they agree."""
    from core.pg import get_pool
    from core.pg_gold import GOLD_COLUMNS
    from core.pg_silver import SILVER_COLUMNS

    pool = await get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            now = await conn.fetchval("SELECT now()")
            states = {
                r["table_name"]: State(r["last_ok_at"], int(r["failures_since_ok"] or 0),
                                       r["last_error"])
                for r in await conn.fetch(
                    "SELECT table_name, last_ok_at, failures_since_ok, last_error "
                    "FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
                    [SILVER_STAMP, GOLD_STAMP, *SHIPS])
            }
            switch = await conn.fetchval(READ_SWITCH_SQL, SWITCH_KEY)
            silver = silver_rows(await conn.fetch(
                f"SELECT {', '.join(SILVER_COLUMNS)} FROM silver.orders"))
            gold = [tuple(r) for r in await conn.fetch(
                f"SELECT {', '.join(GOLD_COLUMNS)} FROM gold.daily_revenue")]
    return Snapshot(now=now, states=states, switch=switch, silver=silver, gold=gold)


# ─── The findings ───────────────────────────────────────────────────────────

def _issue(*, check_name: str, severity: Severity, count: int, description: str,
           samples: Sequence[int] = ()) -> IntegrityIssue:
    return IntegrityIssue(check_name=check_name, table_name=SILVER_TABLE, severity=severity,
                          count=max(int(count), 1), sample_ids=tuple(samples[:MAX_SAMPLES]),
                          description=description)


def liveness(states: Mapping[str, State], switch: Optional[str], now: datetime,
             stale: timedelta = STALE) -> List[IntegrityIssue]:
    """The worker's own state rows for the copy: never shipped, behind, or
    failing. The archive's row is `reconcile_ch_history`'s."""
    behind, failing = [], []
    for name in SHIPS:
        row = states.get(name, State())
        if row.last_ok_at is None:
            behind.append(f"{name} records no successful ship")
        elif now - row.last_ok_at > stale:
            behind.append(f"{name} last shipped "
                          f"{(now - row.last_ok_at).total_seconds() / 3600:.1f} h ago")
        if row.failures:
            error = (row.last_error or "").strip().splitlines()
            failing.append(f"{name}: {row.failures} failure(s) since its last "
                           f"success, the last {error[0][:200] if error else 'unrecorded'}")
    issues = []
    if behind:
        executor = executor_of(switch)
        hint = (
            "ks-rust-worker ships it hourly, and its log says why it did not"
            if executor == RUST else
            f"{SWITCH_KEY} says {switch or 'nothing'}, so the worker leaves it alone, and "
            f"Python has no ship left: `scripts/job_executor.py set {JOB} {RUST}`")
        issues.append(_issue(
            check_name=LIVE_STALE, severity=Severity.WARN, count=len(behind),
            description="ClickHouse's copy is not being shipped: " + "; ".join(behind)
            + f". {hint}"))
    if failing:
        issues.append(_issue(
            check_name=LIVE_FAILING, severity=Severity.WARN, count=len(failing),
            description="the ships of ClickHouse's copy are failing: " + "; ".join(failing)))
    return issues


def compare_rows(want: Mapping[Any, Tuple[Any, ...]], got: Mapping[Any, Tuple[Any, ...]],
                 ) -> Tuple[List[Any], List[Any], List[Any]]:
    """(lost, invented, changed) keys, each sorted."""
    lost = sorted(set(want) - set(got))
    invented = sorted(set(got) - set(want))
    changed = sorted(k for k in set(want) & set(got) if want[k] != got[k])
    return lost, invented, changed


@dataclass
class Verdict:
    """One attempt's comparison."""
    issues: List[IntegrityIssue] = field(default_factory=list)
    compared: List[str] = field(default_factory=list)
    # Why a part was not compared: only time is missing (`waits`), or nothing
    # there could be looked at (`blind`).
    waits: List[str] = field(default_factory=list)
    blind: List[str] = field(default_factory=list)

    @property
    def complete(self) -> bool:
        return all(part in self.compared for part in REQUIRED)

    @property
    def differs(self) -> bool:
        return any(i.check_name in GOLD_WATCH_CONDITIONS for i in self.issues)

    @property
    def reasons(self) -> List[str]:
        return [*self.blind, *self.waits]


def judge_copy(snap: Snapshot, copy_silver: Sequence[Tuple[Any, ...]],
               copy_gold: Sequence[Tuple[Any, ...]], verdict: Verdict,
               margin: timedelta = MARGIN) -> None:
    """ClickHouse's Silver against Postgres', then the two engines' Gold."""
    stamp = snap.state(SILVER_STAMP).last_ok_at
    ship = snap.state(SILVER_SHIP).last_ok_at
    lost, invented, changed = compare_rows({r[0]: r for r in snap.silver},
                                           {r[0]: r for r in copy_silver})
    if lost or invented or changed:
        if not comparable(stamp, ship, margin):
            verdict.waits.append(
                f"Silver was rebuilt at {stamp} and the copy last shipped at {ship}, and "
                f"the two differ: the copy may be of the Silver before")
            return
        verdict.issues.append(_issue(
            check_name="ch_silver_roundtrip", severity=Severity.CRITICAL,
            count=len(lost) + len(invented) + len(changed),
            description=f"the silver copy differs: {len(lost)} lost, {len(invented)} "
            f"invented, {len(changed)} changed, though it was shipped at {ship}, after "
            f"Silver was rebuilt at {stamp}. A copy that differs is a defect in the "
            f"copy — tolerance zero",
            samples=(lost + invented + changed)))
    verdict.compared.append("silver")

    gold_ship = snap.state(GOLD_SHIP).last_ok_at
    gold_stamp = snap.state(GOLD_STAMP).last_ok_at
    if gold_ship is None or ship is None or gold_ship < ship:
        verdict.waits.append(f"ClickHouse's last Gold ({gold_ship}) is not derived from its "
                             f"last Silver ({ship})")
    elif gold_stamp is None or stamp is None or gold_stamp < stamp:
        verdict.waits.append(f"Postgres' Gold ({gold_stamp}) is older than its Silver "
                             f"({stamp})")
    elif not snap.gold and not copy_gold:
        # Zero cells against zero cells agree perfectly and check nothing.
        verdict.blind.append("both engines' Gold came back empty, so there was nothing to "
                             "compare")
    else:
        try:
            found = compare_gold_cells(snap.gold, copy_gold, max_samples=MAX_SAMPLES)
        except Exception as e:  # noqa: BLE001 — Silver's finding must not go with it
            logger.exception("ClickHouse copy: the comparison of Gold raised")
            verdict.blind.append(f"the comparison of Gold raised ({type(e).__name__}: {e})")
            return
        verdict.compared.append("gold")
        verdict.issues += found


# ─── One attempt ────────────────────────────────────────────────────────────

async def read_copy() -> Tuple[List[Tuple[Any, ...]], List[Tuple[Any, ...]]]:
    """The copy's Silver and Gold, as ClickHouse holds them."""
    from core.ch_gold import parse_tsv as parse_gold
    from core.ch_silver import parse_tsv as parse_silver
    from core.pg_gold import GOLD_COLUMNS
    from core.pg_silver import SILVER_COLUMNS

    silver = parse_silver(await _execute(
        f"SELECT {', '.join(SILVER_COLUMNS)} FROM {SILVER_TABLE} FORMAT TabSeparated"))
    gold = parse_gold(await _execute(
        f"SELECT {', '.join(GOLD_COLUMNS)} FROM {GOLD_TABLE} FORMAT TabSeparated"))
    return silver, gold


async def ship_stamps() -> Dict[str, Optional[datetime]]:
    """The ships' stamps, now."""
    from core.pg import get_pool

    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT table_name, last_ok_at FROM meta.mirror_state "
            "WHERE table_name = ANY($1::text[])", list(SHIPS))
    return {r["table_name"]: r["last_ok_at"] for r in rows}


async def settled(snap: Snapshot, verdict: Verdict) -> Verdict:
    """`verdict`, unless a ship landed while the copy was read. It was read
    after the snapshot: a ship in between replaced the copy the snapshot's
    stamps describe, and a rebuild committed in the same seconds would read
    as the copy's difference."""
    stamps = await ship_stamps()
    moved = [n for n in SHIPS if stamps.get(n) != snap.state(n).last_ok_at]
    if moved:
        return Verdict(issues=liveness(snap.states, snap.switch, snap.now), waits=[
            f"{', '.join(moved)} shipped while the copy was read"])
    return verdict


async def judge(*, margin: timedelta = MARGIN) -> Verdict:
    """The worker's copy against Postgres, once. Raises only if Postgres
    cannot be read."""
    if not configured():
        return Verdict(blind=[f"{URL_ENV} is not set"])
    snap = await read_snapshot()
    verdict = Verdict(issues=liveness(snap.states, snap.switch, snap.now))
    try:
        silver, gold = await read_copy()
    except Exception as e:  # noqa: BLE001 — ClickHouse down is a wait, not a raise
        detail = f"{type(e).__name__}: {e}"
        verdict.blind.append(f"the copy could not be read ({detail})")
        verdict.issues.append(_issue(
            check_name=UNREACHABLE, severity=Severity.WARN, count=1,
            description=f"ClickHouse's Silver and Gold could not be read: {detail}"))
        return verdict
    judge_copy(snap, silver, gold, verdict, margin)
    return await settled(snap, verdict)


# ─── The night ──────────────────────────────────────────────────────────────

def ends_the_night(at: datetime) -> bool:
    """Whether a scheduled attempt at `at` is the night's last word."""
    return LAST_ATTEMPT <= at.astimezone(KYIV).time() < NIGHT_OVER


def kyiv_midnight(now: datetime) -> datetime:
    local = now.astimezone(KYIV)
    return datetime(local.year, local.month, local.day, tzinfo=KYIV).astimezone(timezone.utc)


async def judged_since(at: datetime) -> bool:
    """Whether a verdict was journalled since `at`. A run with an error is
    none: it compared nothing whole and found nothing."""
    from core.pg import get_pool

    pool = await get_pool()
    async with pool.acquire() as conn:
        last = await conn.fetchval(
            "SELECT max(started_at) FROM app.data_quality_runs "
            "WHERE layer = $1 AND error_message IS NULL", LAYER)
    return last is not None and last >= at


@dataclass
class Attempt:
    """What one run of the job came to."""
    # The job's answer, for `/api/jobs`.
    result: Dict[str, Any]
    # Whether it was journalled, or tried to be: the scheduler pages and
    # resolves from `issues` and `error` then, and only then.
    spoke: bool = False
    issues: List[IntegrityIssue] = field(default_factory=list)
    error: Optional[str] = None
    run_id: Optional[int] = None


async def run_nightly(*, now: Optional[datetime] = None, final: Optional[bool] = None,
                      requested: bool = False, margin: timedelta = MARGIN) -> Attempt:
    """One attempt: judge the copy, and journal what settles the night.

    `requested`: a person asked for this run (`alerting.ALERT_REQUESTED`).
    Never raises: what stopped the comparison is the attempt's reason, and the
    last attempt's reason is paged."""
    from core import dq_journal
    from core.mirror_reconciliation import configured as postgres_configured

    if not postgres_configured():
        return Attempt({"skipped": "KS_PG_DSN is not set"})
    started = now or datetime.now(timezone.utc)
    if final is None:
        final = not requested and ends_the_night(started)
    step = "the journal could not say whether tonight is judged already"
    try:
        if not requested and await judged_since(kyiv_midnight(started)):
            return Attempt({"skipped": "tonight's comparison is journalled"})
        step = "the comparison raised"
        verdict = await judge(margin=margin)
    except Exception as e:  # noqa: BLE001 — the attempt's reason, paged by the last one
        logger.exception("ClickHouse copy: %s", step)
        verdict = Verdict(blind=[f"{step} ({type(e).__name__}: {e})"])
    judged = verdict.complete or verdict.differs
    if not (judged or final or requested):
        logger.info("ClickHouse copy: not compared yet: %s", "; ".join(verdict.reasons))
        return Attempt({"pending": verdict.reasons, "compared": verdict.compared})

    issues = list(verdict.issues)
    reasons = "; ".join(verdict.reasons)
    if "gold" not in verdict.compared:
        if final or verdict.differs or verdict.blind:
            issues.append(gold_values_unwatched(reasons))
        else:
            issues.append(_issue(
                check_name=PENDING, severity=Severity.WARN, count=1,
                description=f"the copy is not comparable yet: {reasons}. The worker ships "
                f"it hourly; a night judges it"))
    error = None if judged else f"the copy was not compared: {reasons}"
    ended = datetime.now(timezone.utc)
    run_id = None
    try:
        run_id = await dq_journal.journal_run(
            started_at=started, ended_at=ended, as_of=ended,
            window_start=ended.date(), window_end=ended.date(), layer=LAYER,
            issues=issues, discrepancies=[], error_message=error)
    except Exception:  # noqa: BLE001 — a verdict nobody could journal still pages
        logger.exception("ClickHouse copy: the verdict could not be journalled")
    result = {"run_id": run_id, "compared": verdict.compared, "error": error,
              "findings": [f"{i.severity.value}:{i.check_name}:{i.count}" for i in issues]}
    logger.info("ClickHouse copy judged: %s", result)
    return Attempt(result, spoke=True, issues=issues, error=error, run_id=run_id)
