"""
Background job scheduler using APScheduler.

Manages all background tasks:
- Incremental sync (every 60 seconds)
- Full sync (weekly on Sunday at 2 AM)
- Inventory snapshot (daily at 1 AM)

There is no cache-warming job. This docstring claimed one for months and no
`_add_job` ever matched it, which is how an audit came to rate a missing cache
as the standing cause of dashboard latency. Do not re-add the line without the
job.

Features:
- Job retry with exponential backoff
- Job execution history
- Prevents job pile-up (max_instances=1)
- Graceful shutdown
- Who executes each job, Python or a Rust process, and a lease in Postgres
  that keeps one job to one process at a time (`core/job_lease.py`, K0)
"""
import asyncio
import functools
import os
import threading
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, Any, List, Callable, Mapping, Sequence, cast
from dataclasses import dataclass
from enum import Enum
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.cron import CronTrigger
from apscheduler.events import (
    EVENT_JOB_EXECUTED,
    EVENT_JOB_ERROR,
    EVENT_JOB_MISSED,
    JobExecutionEvent,
)

from core.observability import get_logger, correlation_context
# The data-quality journal's one door (chain 9, OD-02 (c)): every check
# job journals its run through it, and the digest reads through it.
from core import dq_journal
# Who executes a job and the lease that keeps it to one process (K0).
from core import job_lease
# The application's data directory, `/app/data`: what the disk watchdog
# samples and where it leaves the heartbeat host cron reads (S14-01).
from core.paths import DATA_DIR, DUCKDB_FILE_NAME

logger = get_logger(__name__)

# Timezone for scheduling
SCHEDULER_TIMEZONE = ZoneInfo("Europe/Kyiv")

# APScheduler drops a job as MISSED when it cannot be dispatched within this many
# seconds of its scheduled instant. The default is ONE SECOND, and it was never
# overridden: the 05:00 reconciliation vanished every Sunday because the weekly
# full sync was still holding the heavy-job lock at the moment it was due. The
# other half of the original evidence — 108 missed `bronze_promotion` runs in
# five hours — is kept as a date rather than a name: that job was retired with
# the H3 subsystem on 2026-09-14, and the measurement is why this number is not
# one second. Nothing here is
# time-critical to the second — an invariant check running forty minutes late is
# worth infinitely more than one that never runs.
DEFAULT_MISFIRE_GRACE_SECONDS = 3600

# Six-hourly jobs used IntervalTrigger, whose next fire is computed from
# registration. _add_job re-registers on every scheduler start with
# replace_existing=True, so each deploy pushed the next run another six hours
# out — the integrity scan ran 6 times in 79 days. CronTrigger computes from the
# wall clock and is immune. Hours avoid the 03:00-04:00 DST window; do not move
# these to hour 3 or 4.
INVARIANT_CHECK_HOURS = "1,7,13,19"

# When the two goal/forecast writers are due, as `CronTrigger` keyword
# arguments in `SCHEDULER_TIMEZONE`. Constants rather than literals at the
# `_add_job` call because a second reader needs them: chain 7b-3's standing
# watch (`core/pg_chain_invariants.py`) judges the four forecast tables stale
# against the last slot these name, so the slot it judges by is the one the
# scheduler fires on — a copy of "Mon and Thu 03:30" there would drift the day
# either moved. Training is twice weekly, not daily.
REVENUE_TRAIN_SCHEDULE = {"day_of_week": "mon,thu", "hour": 3, "minute": 30}
SEASONALITY_SCHEDULE = {"day_of_week": "mon", "hour": 4, "minute": 0}

# Checks whose scheduled instant we may simply not have been alive for, and how
# stale their last *successful* verdict may be at process start before we run a
# one-off catch-up. Shape: job_id -> (data_quality layer, max age s, delay s).
# The layer is None for a job whose every layer is a sibling below —
# `dq_reconciliation`, whose DuckDB half wrote `reconciliation` until step
# 14's S14-12 (standing down from chain 3's flip, so its age decided nothing
# since).
#
# A CronTrigger computes its next fire from the moment of registration, so a
# process that starts at 02:00:51 for a job due at 02:00:00 sets the next run a
# full day out. The job is not late — it does not exist when it is due, and
# misfire_grace_time has nothing to forgive. It was not a rare event while the
# host cron `0 2 * * 0 weekly_compact.sh` stopped the containers at exactly
# 02:00 UTC every Sunday (its line was retired on 2026-10-16 and its script
# deleted in step 14's S14-18), and any deploy or restart landing on a cron
# instant still does the same.
#
# The delay keeps the catch-up out of the startup rush (initial sync, model
# training, first warehouse refresh) and staggers the two checks.
CATCHUP_CHECKS = {
    "dq_reconciliation": (None, 26 * 3600, 300),
    "dq_integrity_check": ("integrity", 8 * 3600, 120),
    "dq_mirror_landing": ("mirror_landing", 26 * 3600, 180),
}

# Layers a job above writes besides its own, whose age decides its catch-up
# too. `dq_reconciliation` writes two: the Postgres and ClickHouse arms
# against the same snapshot, each a layer of its own so that an arm that
# stopped cannot hide behind a fresh sibling — and the canary pages each at
# 30 h. (It wrote a third, DuckDB's `reconciliation`, until step 14's S14-12;
# keyed on that one alone, an arm that failed its last run while the DuckDB
# half succeeded got no catch-up.) The 26 h limit is what keeps the canary's first probe,
# 90 s after a start, from paging a layer the catch-up is about to refresh.
# It cannot hold a page back that is owed: a run that compared nothing — the
# ClickHouse arm against a copy over 3 h old included — is a failed run and
# moves no age, so while ClickHouse stays down each restart past 26 h costs
# one KeyCRM fetch and the page still fires at 30 h.
#
# An arm counts only where this process would write it — `_reconcile_postgres`
# and `_reconcile_clickhouse` return None without their store (the ClickHouse
# arm without Postgres too: its watermark and exclusion set live there), and
# a host without one would otherwise queue a KeyCRM re-fetch on every start
# for a layer it can never write. And only an age the reader reported: an
# absent entry is no evidence either way.
CATCHUP_SIBLING_LAYERS = {
    "dq_reconciliation": ("reconciliation_pg", "reconciliation_ch"),
}


def _writes_layer(layer: str) -> bool:
    """Whether this process's `dq_reconciliation` writes the sibling `layer`
    — the gates its two arms return None on. Never raises: the catch-up must
    not be able to stop the scheduler starting."""
    try:
        from core import ch_common
        from core.mirror_reconciliation import configured as postgres_configured

        if layer == "reconciliation_pg":
            return postgres_configured()
        if layer == "reconciliation_ch":
            return postgres_configured() and ch_common.configured()
    except Exception as e:  # noqa: BLE001 — the job's own layer still decides
        logger.warning(f"Catch-up: cannot tell whether {layer} is written: {e}")
    return False


# The page conditions a reconciliation arm's CRITICAL discrepancies raise, one
# per (layer, class). A page made only of discrepancies used to carry
# `conditions=[]`: the Gate journalled no series and kept no delivered entry
# for it, so the clean run after it announced nothing resolved, and the next
# CRITICAL morning was a new incident with no history (L4-01). Registered in
# `core.alerting.REGISTRY`; held by `_resolve_dq_layer` while they stand.
RECON_CONDITION_PREFIX = {
    "reconciliation_pg": "recon_pg",
    "reconciliation_ch": "recon_ch",
}


def discrepancy_conditions(layer: str, discrepancies) -> List[str]:
    """`recon_pg:status_drift` and its kin: one name per CRITICAL class the
    run found, for the layers that compare against KeyCRM; [] elsewhere."""
    from core.data_quality import Severity

    prefix = RECON_CONDITION_PREFIX.get(layer)
    if prefix is None:
        return []
    return sorted({
        f"{prefix}:{d.diff_class.value.lower()}" for d in discrepancies
        if d.severity == Severity.CRITICAL
    })


# How long a derivation waits for `PG_LAYER_LOCK` (L2-11). The derivation runs
# under `_heavy_job_lock`, and the lock's other holders — the hourly ClickHouse
# ship and the daily ClickHouse read-back — hold it across HTTP round trips of
# up to `ch_common.TIMEOUT_S` each. Unbounded, a slow ClickHouse held the heavy
# lock with it, and the minute sync, which waits for the heavy lock, stopped
# taking orders. Past this the tick gives up, the signal stays owed, and the
# next tick asks again.
DERIVE_LOCK_WAIT_S = 60

# How the daily ClickHouse comparison waits for `ch_sync`'s lease (K0, for
# K1). Its ship writes `ch_sync`'s tables — Silver's staging and EXCHANGE,
# Gold's derivation — which `PG_LAYER_LOCK` keeps apart from the hourly ship
# inside this process only; `ch_sync` running in another process (the Rust
# worker) is kept apart by the lease, held for the ship and the comparison
# whoever the switch names. A few tries over two minutes, never a blocking
# wait: a ship takes seconds, so a lease still held after them is a run that
# is stuck, and the comparison says so instead of queueing behind it.
CH_SYNC_LEASE_ATTEMPTS = 5
CH_SYNC_LEASE_RETRY_S = 30


async def _acquire_within(lock: asyncio.Lock, timeout: float) -> bool:
    """Take `lock` within `timeout` s, or report False holding nothing.

    The acquire runs as a task of its own, shielded: a timeout, or a
    cancellation of the caller, can then never leave the lock taken by a
    waiter that gave up — if the task wins after all, it releases."""
    task = asyncio.ensure_future(lock.acquire())

    def release_if_won(t: "asyncio.Future") -> None:
        if not t.cancelled() and t.exception() is None:
            lock.release()

    try:
        await asyncio.wait_for(asyncio.shield(task), timeout)
        return True
    except asyncio.TimeoutError:
        if task.done() and not task.cancelled() and task.exception() is None:
            return True
        task.cancel()
        task.add_done_callback(release_if_won)
        return False
    except BaseException:
        if task.done() and not task.cancelled() and task.exception() is None:
            lock.release()
        else:
            task.cancel()
            task.add_done_callback(release_if_won)
        raise


# Where the digest remembers its last delivery. In `sync_metadata` and not on
# the scheduler object, because the weekly restatement beat has to outlive a
# deploy — otherwise every release re-announces the same standing WARN.
# Chain 9 moves it to `meta.chain_watermarks` with the journal; the spelling
# lives in `core.dq_journal`, beside both of its readers.
DQ_DIGEST_LAST_SENT_KEY = dq_journal.DIGEST_MARKER_KEY

# The inventory snapshot gets its own catch-up rather than a row above, because
# its liveness signal is not a data_quality layer age — it is whether
# inventory_sku_history has a row for today. See _schedule_catchup_runs.
# Staggered after the two checks there so the startup rush stays spread out.
INVENTORY_CATCHUP_DELAY_S = 420

# Which book the weekly report reads from. Retail is the business; b2b is one
# manager's nine orders a week, where a percentage move says nothing, and
# `internal` is not sales at all — staff orders and shipments to bloggers that
# carry line items and no money.
WEEKLY_REPORT_SALES_TYPE = "retail"

# The rich form (Bot API 10.1) is what the report sends; this turns it off
# without a deploy, and the job falls back to the card with the report as its
# caption — the form it sent until 2026-09-08.
#
# Off only on an explicitly falsy value. Unlike `KS_BOT_STORE`, a typo here
# must not raise: that variable decides where the approval list lives, this
# one decides what a message looks like, and taking the report down over a
# misspelling would be the worse failure. An unrecognised value keeps the
# default and says so.
WEEKLY_REPORT_RICH_ENV = "KS_WEEKLY_REPORT_RICH"
_FALSY = {"0", "false", "no", "off"}
_TRUTHY = {"1", "true", "yes", "on", ""}


def weekly_report_rich_enabled() -> bool:
    """Whether the weekly report sends the rich form. Default: yes."""
    value = os.getenv(WEEKLY_REPORT_RICH_ENV, "").strip().lower()
    if value in _FALSY:
        return False
    if value not in _TRUTHY:
        logger.warning(
            "%s=%r is not a yes/no value; keeping the rich form on",
            WEEKLY_REPORT_RICH_ENV, value,
        )
    return True


class JobStatus(Enum):
    """Job execution status."""
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    MISSED = "missed"
    # Not run in this process: the switch gives the job to Rust, or its lease
    # is held by another process (`core/job_lease.py`). Not a failure.
    SKIPPED = "skipped"


@dataclass
class JobExecution:
    """Record of a job execution."""
    job_id: str
    started_at: datetime
    finished_at: Optional[datetime] = None
    status: JobStatus = JobStatus.RUNNING
    duration_ms: Optional[float] = None
    error: Optional[str] = None
    result: Optional[Dict[str, Any]] = None


@dataclass
class JobInfo:
    """Information about a scheduled job."""
    id: str
    name: str
    description: str
    trigger: str = ""  # Human-readable trigger description
    next_run: Optional[datetime] = None
    last_run: Optional[datetime] = None
    last_status: Optional[JobStatus] = None
    run_count: int = 0
    error_count: int = 0
    last_error: Optional[str] = None


async def _inventory_snapshot_taken_today_pg():
    """Whether today's per-SKU snapshot exists in Postgres.

    Returns a truthy row or an empty tuple, matching the DuckDB probe's shape
    so the caller's `if not inventory_today` reads the same either way. A
    Postgres fault answers "taken" rather than raising: the catch-up is an
    optimisation, and a boot that cannot reach the database has a larger
    problem than a missed snapshot.
    """
    try:
        from core.pg import get_pool

        pool = await get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchval(
                "SELECT 1 FROM app.inventory_sku_history "
                "WHERE date = (now() AT TIME ZONE 'Europe/Kyiv')::date LIMIT 1"
            )
        return (row,) if row else None
    except Exception as exc:                       # pragma: no cover
        logger.debug("inventory catch-up probe (postgres) skipped: %s", exc)
        return ()


# What an integrity run in which the Postgres twins and the chain invariants
# could look at nothing is journalled with (O10 (a)). Static on purpose: the
# reasons are in the run's own `*_unwatched` findings, and this text is what
# a reader of the run sees first.
BLIND_INTEGRITY_RUN = (
    "blind run: the Postgres twins and the chain invariants could look at "
    "nothing (every one filed its *_unwatched finding; the reasons are there)"
)


def blind_integrity_run(pg_issues, chain_facts, chain_issues) -> Optional[str]:
    """`BLIND_INTEGRITY_RUN` when neither the twins nor the chain invariants
    saw anything this run, else None. Pure; reads only the run's findings."""
    from core import pg_chain_invariants, pg_warehouse_dq

    if (pg_warehouse_dq.looked_at_nothing(pg_issues)
            and pg_chain_invariants.looked_at_nothing(chain_facts, chain_issues)):
        return BLIND_INTEGRITY_RUN
    return None


class BackgroundScheduler:
    """
    Background job scheduler with monitoring.

    Usage:
        scheduler = BackgroundScheduler()
        await scheduler.start()

        # Later...
        scheduler.shutdown()
    """

    # Jobs that consume significant DuckDB/Python memory.
    # Only one heavy job runs at a time to prevent compounding OOM.
    _HEAVY_JOBS = frozenset({
        "incremental_sync", "full_sync_weekly", "order_status_refresh",
        "revenue_prediction_train", "meilisearch_sync",
    })

    # This process's job leases (`core/job_lease.py`), opened by `start()`.
    # None — every run made here, no switch read, no lease taken — for a
    # scheduler nobody started (an instance made without `__init__`, as some
    # tests make one, included), `KS_JOB_LEASES=off`, or a process without
    # Postgres.
    _leases: Optional[job_lease.JobLeases] = None

    def __init__(self):
        self._scheduler: Optional[AsyncIOScheduler] = None
        self._job_history: Dict[str, List[JobExecution]] = {}
        self._job_info: Dict[str, JobInfo] = {}
        # Jobs whose next run was asked for by a human (`run_job_now`). The
        # cadence wrapper consumes the mark on that run and tells the alert
        # Gate, so the verdict the button promised is not held by a cooldown.
        self._requested_runs: set = set()
        self._max_history = 50  # Keep last N executions per job
        self._started = False
        # Protects _job_info and _job_history: APScheduler event listeners
        # are called from its internal thread, not the asyncio event loop.
        self._state_lock = threading.Lock()
        # Serializes memory-heavy jobs to prevent OOM from compounding, and
        # every orders writer with the derivation. Held in Postgres too
        # (`core/heavy_lock.py`), so a job another process runs is ordered
        # with these the same way.
        from core.heavy_lock import HeavyJobLock

        self._heavy_job_lock = HeavyJobLock()
        # When the memory monitor last sent each level (epoch seconds). Per
        # instance, not a class-level dict: one shared dict let one
        # scheduler's alert hold back another's.
        self._mem_last_alert: Dict[str, float] = {}

    async def start(self) -> None:
        """Start the scheduler and register all jobs."""
        if self._started:
            logger.warning("Scheduler already started")
            return

        self._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)

        # Add job event listeners
        self._scheduler.add_listener(
            self._on_job_executed,
            EVENT_JOB_EXECUTED
        )
        self._scheduler.add_listener(
            self._on_job_error,
            EVENT_JOB_ERROR
        )
        self._scheduler.add_listener(
            self._on_job_missed,
            EVENT_JOB_MISSED
        )

        # Who derives Postgres' Silver and Gold, read once for the life of the
        # process — never on the write path, where the marks ride inside the
        # landing writers' transactions. See `core/pg_derivation.py`. Web's
        # startup has already done this before its boot sync; calling it again
        # is harmless, and keeps a scheduler started anywhere else correct.
        from core.runtime_modes import configure_modes

        configure_modes()

        # Before any job can fire: every run, the catch-ups' included, asks
        # its switch and takes its lease through these.
        self._leases = job_lease.from_environment()

        # Register jobs
        await self._register_jobs()

        # Start scheduler
        self._scheduler.start()
        self._started = True
        logger.info("Background scheduler started")

        await self._schedule_catchup_runs()

    async def _schedule_catchup_runs(self) -> None:
        """Queue a one-off run for any check whose due instant we missed.

        Only the *successful* runs count — a row written on the error path is
        not a verdict — so this reads the same freshness the canary judges on.
        One attempt per process start, never on a schedule of its own: if the
        check is broken rather than skipped, this costs one extra attempt per
        restart and no more.

        Best-effort throughout. A watchdog that can stop the scheduler from
        starting is worse than no watchdog.

        Under `KS_DUCKDB=off` Postgres is asked first and alone — the layer
        ages out of the journal's Postgres store, today's snapshot out of
        `app.inventory_sku_history` — and the DuckDB block, read under `on`
        and then replaced by those same two answers once their chains moved,
        is not opened (stage 5, PR-7).
        """
        from datetime import datetime, timedelta, timezone

        from apscheduler.triggers.date import DateTrigger

        # Both probes ask Postgres, which writes both tables (chain 1's
        # snapshot, chain 9's journal). Until step 14's S14-11 a process
        # under `KS_DUCKDB=on` opened DuckDB first and asked it whenever chain
        # 1 still wrote DuckDB; S14-00 made web `off`, and S14-11 deleted that
        # branch with the flag.
        try:
            inventory_today = await _inventory_snapshot_taken_today_pg()
            ages = await dq_journal.last_success_ages_pg()
        except Exception as e:
            logger.warning(f"Catch-up check skipped: {e}")
            return

        now = datetime.now(timezone.utc)

        # The inventory snapshot is the one job whose missed run cannot be
        # repaid later: it photographs current per-SKU stock, and the API serves
        # current stock only, so the day it did not run is gone. A CronTrigger
        # at 01:00 does not fire for a process that was not alive at 01:00, and
        # misfire_grace_time has nothing to forgive — the job did not exist when
        # it was due. This cannot recover a past day; it turns "the container was
        # down at 01:00, so today is lost too" into "today was recorded late".
        #
        # Safe unconditionally: record_sku_inventory_snapshot is idempotent per
        # day and returns False when today is already there. The probe above only
        # avoids queueing a run that would certainly be a no-op.
        if inventory_today is None:
            job = self._scheduler.get_job("inventory_snapshot") if self._scheduler else None
            if job is not None:
                run_at = now + timedelta(seconds=INVENTORY_CATCHUP_DELAY_S)
                try:
                    self._scheduler.add_job(
                        job.func,
                        trigger=DateTrigger(run_date=run_at),
                        id="inventory_snapshot_catchup",
                        name=f"{job.name} (catch-up)",
                        misfire_grace_time=DEFAULT_MISFIRE_GRACE_SECONDS,
                        max_instances=1,
                        coalesce=True,
                        replace_existing=True,
                    )
                    logger.warning(
                        "No inventory snapshot for today yet — catch-up run "
                        "queued for %s. A day without one cannot be backfilled.",
                        run_at.isoformat(timespec="seconds"),
                    )
                except Exception as e:
                    logger.warning(f"Could not queue inventory catch-up: {e}")
        for job_id, (layer, max_age_s, delay_s) in CATCHUP_CHECKS.items():
            # The layers this process writes for the job, and their ages: its
            # own, if it has one — absent counts as never succeeded — and each
            # sibling arm this process writes (`CATCHUP_SIBLING_LAYERS`), where
            # absence is no evidence.
            candidates = []
            if layer is not None:
                candidates.append((layer, (ages.get(layer) or {}).get("age_seconds")))
            for sibling in CATCHUP_SIBLING_LAYERS.get(job_id, ()):
                sibling_entry = ages.get(sibling)
                if not isinstance(sibling_entry, dict) or not _writes_layer(sibling):
                    continue
                candidates.append((sibling, sibling_entry.get("age_seconds")))
            if not candidates:
                continue
            # The oldest decides; null — never succeeded — is the oldest of all.
            layer, age = max(candidates, key=lambda c: float("inf") if c[1] is None else c[1])
            # A layer that has never succeeded is exactly the case worth
            # catching up, so a null age counts as overdue, not as unknown.
            if age is not None and age <= max_age_s:
                continue

            job = self._scheduler.get_job(job_id) if self._scheduler else None
            if job is None:
                continue

            run_at = now + timedelta(seconds=delay_s)
            try:
                self._scheduler.add_job(
                    job.func,
                    trigger=DateTrigger(run_date=run_at),
                    id=f"{job_id}_catchup",
                    name=f"{job.name} (catch-up)",
                    misfire_grace_time=DEFAULT_MISFIRE_GRACE_SECONDS,
                    max_instances=1,
                    coalesce=True,
                    replace_existing=True,
                )
                logger.warning(
                    "%s (layer %s) last succeeded %s ago (limit %dh) — catch-up "
                    "run queued for %s",
                    job_id, layer,
                    f"{age / 3600:.1f}h" if age is not None else "never",
                    max_age_s // 3600,
                    run_at.isoformat(timespec="seconds"),
                )
            except Exception as e:
                logger.warning(f"Could not queue catch-up for {job_id}: {e}")

    async def _register_jobs(self) -> None:
        """Register all background jobs."""

        # Job: Incremental sync (every 60 seconds)
        self._add_job(
            job_id="incremental_sync",
            name="Incremental Sync",
            description="Sync new/updated orders from KeyCRM",
            func=self._run_incremental_sync,
            trigger=IntervalTrigger(seconds=60),
            max_instances=1,
            coalesce=True,
        )

        # Job: Full sync (weekly on Sunday at 2 AM Kyiv time)
        self._add_job(
            job_id="full_sync_weekly",
            name="Weekly Full Sync",
            description="Complete resync of all data (90 days)",
            func=self._run_full_sync,
            trigger=CronTrigger(day_of_week="sun", hour=2, minute=0),
            max_instances=1,
            coalesce=True,
        )

        # Job: Order gap backfill (hourly). Detection is free — holes in our own
        # id sequence — so this costs one API call per missing order and nothing
        # at all once the holes are closed.
        self._add_job(
            job_id="order_gap_backfill",
            name="Order Gap Backfill",
            description="Re-fetch orders missing from our id sequence",
            func=self._run_order_gap_backfill,
            trigger=IntervalTrigger(hours=1),
            max_instances=1,
            coalesce=True,
        )

        # Job: Inventory snapshot (daily at 1 AM)
        self._add_job(
            job_id="inventory_snapshot",
            name="Inventory Snapshot",
            description="Record daily inventory snapshot",
            func=self._run_inventory_snapshot,
            trigger=CronTrigger(hour=1, minute=0),
            max_instances=1,
            coalesce=True,
        )

        # Job: Manager stats update (daily at 3 AM)
        self._add_job(
            job_id="manager_stats",
            name="Manager Stats",
            description="Update manager order statistics",
            func=self._run_manager_stats,
            trigger=CronTrigger(hour=3, minute=0),
            max_instances=1,
            coalesce=True,
        )

        # Job: Seasonality calculation (weekly on Monday at 4 AM)
        self._add_job(
            job_id="seasonality_calc",
            name="Seasonality Calculation",
            description="Calculate seasonality indices and goals",
            func=self._run_seasonality_calc,
            trigger=CronTrigger(**SEASONALITY_SCHEDULE),
            max_instances=1,
            coalesce=True,
        )

        # Job: Revenue prediction model training (2x weekly: Mon & Thu at 3:30 AM)
        # Training daily is overkill - model quality doesn't improve with daily retraining
        # and consumes unnecessary CPU. 2x weekly keeps model fresh with historical patterns.
        self._add_job(
            job_id="revenue_prediction_train",
            name="Revenue Prediction",
            description="Train LightGBM model and generate revenue forecasts",
            func=self._run_revenue_prediction,
            trigger=CronTrigger(**REVENUE_TRAIN_SCHEDULE),
            max_instances=1,
            coalesce=True,
        )

        # Job: Order status refresh (daily at 5 AM)
        # KeyCRM doesn't update updated_at when status changes, so we need to
        # periodically re-fetch recent orders to catch status changes (like cancellations)
        #
        # 05:15 and not 05:00. The host cron `0 2 * * 0 weekly_compact.sh` was
        # 02:00 UTC = 05:00 Kyiv: it stopped the containers at 02:00:01, swapped
        # the database and started them at 02:00:39, and the scheduler came up
        # at 02:00:51 — past the cron instant, so CronTrigger set the next fire
        # a day out (the compaction is retired since 2026-10-16 and deleted in
        # step 14's S14-18; a deploy on the instant does the same). The job was
        # not late; it did not exist when it was due, which
        # is why misfire_grace_time cannot help. That mechanism was diagnosed on
        # 2026-08-09 for dq_reconciliation and fixed there with a catch-up. This
        # job sat on the same instant and nobody checked: it ran 35 times in 42
        # days, missing 12/19/26 Jul and 2/9/16 Aug — every Sunday, no other day.
        # 05:15 clears both the restart and dq_reconciliation at 05:30.
        self._add_job(
            job_id="order_status_refresh",
            name="Order Status Refresh",
            description="Re-fetch recent orders to catch status changes (KeyCRM workaround)",
            func=self._run_order_status_refresh,
            trigger=CronTrigger(hour=5, minute=15),
            max_instances=1,
            coalesce=True,
        )

        # Job: Meilisearch sync (every 5 minutes)
        # Sync buyers, orders, and products to Meilisearch for chat search
        self._add_job(
            job_id="meilisearch_sync",
            name="Meilisearch Sync",
            description="Sync data to Meilisearch for chat search",
            func=self._run_meilisearch_sync,
            trigger=IntervalTrigger(minutes=5),
            max_instances=1,
            coalesce=True,
        )

        # `duckdb_checkpoint` (an hourly CHECKPOINT of the DuckDB file) and
        # `db_backup` (its nightly copy, 04:30) were registered here, under
        # KS_DUCKDB=on only, until step 14's S14-18. Web has run off since
        # 2026-10-16, so neither was registered since; the last backup and the
        # Ark were taken before the week of silence began. The job names are
        # not reused (rule 15).

        # `warehouse_refresh` (DuckDB's Silver/Gold rebuild every two minutes,
        # off a dirty flag) was registered here until step 14's S14-15. It was
        # not registered since step 13 (2026-10-09): Postgres alone derives,
        # in `pg_warehouse_derive` below. The job name is not reused (rule 15).

        # Job: Data Quality — Layer 1 integrity (every 6h)
        # Cheap DB-only scans (PK uniqueness, FK orphans, value domains).
        # Catches schema drift and corruption before it propagates.
        self._add_job(
            job_id="dq_integrity_check",
            name="DQ: Integrity",
            description="Layer 1 internal integrity scan (PK/FK/NULL/domain)",
            func=self._run_dq_integrity,
            trigger=CronTrigger(hour=INVARIANT_CHECK_HOURS),
            max_instances=1,
            coalesce=True,
        )

        # Job: Disk capacity watchdog (every 6h)
        # Captures a (db_size, disk_pct) sample into disk_samples, then alerts
        # on the capacity thresholds (75% / 90%). The 24h DB delta is recorded
        # in the job result and the log but is NOT an alerting condition: the
        # docstring in core/disk_monitor.py explains what the percentage-growth
        # rule did here and what has to replace it.
        # Job: the button on an alert (every minute)
        # Drains what an admin authorised in Telegram. A minute is the delay an
        # operator feels between the tap and the work; anything rarer and the
        # button stops reading as a button.
        self._add_job(
            job_id="alert_actions",
            name="Alert Actions",
            description="Run what an admin authorised from an alert button",
            func=self._run_alert_actions,
            trigger=IntervalTrigger(minutes=1),
            max_instances=1,
            coalesce=True,
        )

        self._add_job(
            job_id="disk_watchdog",
            name="Disk Capacity Watchdog",
            description="Sample disk + DB size, alert on a disk capacity breach",
            func=self._run_disk_watchdog,
            trigger=CronTrigger(hour=INVARIANT_CHECK_HOURS),
            max_instances=1,
            coalesce=True,
        )

        # Job: Data Quality — Layer 2 reconciliation (daily at 05:30 Kyiv)
        # Aggregate (month, source) comparison vs KeyCRM with 2h watermark.
        # Classifies discrepancies, persists to data_quality_runs, alerts
        # admin on CRITICAL severity.
        #
        # 05:00 Kyiv was FORBIDDEN — it is 02:00 UTC, and the host cron
        # `0 2 * * 0 weekly_compact.sh` stopped both containers at that exact
        # instant every Sunday. The scheduler came back at 02:00:51, after the
        # cron instant, so CronTrigger set the next fire a day out and the run
        # was lost. Not late — absent, which no misfire grace can forgive. The
        # compaction is retired (2026-10-16) and deleted (S14-18); the lesson
        # stands for any restart on a cron instant, and 05:30 stays.
        self._add_job(
            job_id="dq_reconciliation",
            name="DQ: Reconciliation",
            description="Layer 2 source-of-truth reconciliation vs KeyCRM (90d window)",
            func=self._run_dq_reconciliation,
            trigger=CronTrigger(hour=5, minute=30),
            max_instances=1,
            coalesce=True,
        )

        # Job: Reconciliation A — landing in Postgres against landing in DuckDB
        # (daily at 07:30 Kyiv). Step 05's closing criterion: zero findings,
        # with a tolerance of zero, because landing is a copy and not a
        # computation. Between the 07:00 integrity scan and the 09:00 digest so
        # the morning's message carries the same morning's verdict.
        self._add_job(
            job_id="dq_mirror_landing",
            name="DQ: Mirror (landing)",
            description="Reconciliation A: Postgres landing vs DuckDB landing",
            func=self._run_dq_mirror_landing,
            trigger=CronTrigger(hour=7, minute=30),
            max_instances=1,
            coalesce=True,
        )

        # Job: the buyers' gender (hourly).
        #
        # The id is the one this job has always had, so `/api/jobs`' history
        # and the catch-up do not break. Until step 14's S14-13 it copied the
        # operational history out of DuckDB (`core.pg_operational`), with the
        # three ids-diffs, the SMS state and the dashboard's user list riding
        # along; each had stood down since its chain or store moved, and they
        # went with S14-13. The copy of `data/bot.db`, standing down under
        # `KS_BOT_STORE=postgres` since 2026-08-27, went on 2026-11-19. What
        # is left: `derive_gender_pg`, the one writer of new gender verdicts.
        self._add_job(
            job_id="replicate_operational",
            name="Gender derivation",
            description="Derive new buyers' gender in Postgres",
            func=self._run_replicate_operational,
            trigger=IntervalTrigger(hours=1),
            max_instances=1,
            coalesce=True,
            # Ninety seconds after start, not an hour: a buyer KeyCRM added
            # while web was down gets its verdict within two minutes of the
            # start, and the delay is there at all so the job does not compete
            # with the app's own startup.
            first_run_delay_s=90,
        )

        # Job: Postgres derives on its own signal (chain 2). Every minute, but
        # it rebuilds only when something is owed, on the first tick of a
        # process, or on the hourly heartbeat — and never inside the floor.
        # Registered unconditionally since step 14's S14-15, which removed
        # `KS_PG_DERIVE` (`own` since step 13, a constant since S14-00).
        self._add_job(
            job_id="pg_warehouse_derive",
            name="Postgres: derive Silver and Gold",
            description="Rebuild the derived layers when meta.derivation_signal says one is owed",
            func=self._run_pg_derivation,
            trigger=IntervalTrigger(minutes=1),
            max_instances=1,
            coalesce=True,
        )

        # Job: ClickHouse sync (hourly) — steps 5–6 of «Одна бронза»
        #
        # Silver ships whole (staging + EXCHANGE), Gold is then DERIVED inside
        # ClickHouse from that silver — the same GOLD_MEASURES text, third
        # engine — and the archive appends above its own MAX(id). Stands down
        # silently while KS_CH_URL is unset, so registering it is safe on a
        # host with no ClickHouse at all. Freshness rides meta.mirror_state
        # ('clickhouse.silver_orders' / 'gold_daily_revenue' /
        # 'order_versions'); fidelity and the engine-vs-engine Gold verdict
        # are checked daily inside dq_mirror_landing.
        self._add_job(
            job_id="ch_sync",
            name="ClickHouse: silver → gold + history",
            description="Ship silver, derive gold in ClickHouse, append the archive (steps 5–6)",
            func=self._run_ch_sync,
            trigger=IntervalTrigger(hours=1),
            max_instances=1,
            coalesce=True,
        )

        # Job: the Rust worker's ClickHouse copy of ch_sync, judged at night
        # (the Rust plan, К1). While executor:ch_sync says python it judges
        # the worker's shadow, and stands down unless KS_WORKER_SHADOW lists
        # ch_sync; while it says rust it judges the live copy the worker
        # ships, which the morning check never reads (it ships its own). So
        # it is safe to register on a host with no worker. Four attempts,
        # 01:20 to 04:20 Kyiv while orders stand; the first that compares the
        # whole copy, or finds a difference, journals layer `rust_shadow`,
        # the last journals what it has. WARN only, read in the 09:00 digest
        # (core/ch_rust_shadow.py).
        from core.ch_rust_shadow import ATTEMPT_HOURS as RUST_SHADOW_HOURS
        self._add_job(
            job_id="rust_shadow_check",
            name="Rust ch_sync copy: judged",
            description="Compare the Rust worker's ClickHouse copy with Postgres: the live copy "
                        "while it runs ch_sync, else its shadow, also against Python's copy",
            func=self._run_rust_shadow_check,
            trigger=CronTrigger(hour=RUST_SHADOW_HOURS, minute=20),
            max_instances=1,
            coalesce=True,
        )

        # Job: the Rust trend in shadow (the Rust plan, revision 3, step 4).
        # The page's trend requests are asked of web itself and of
        # ks-rust-api, on production's data, and the answers are compared
        # byte for byte. It runs once a Kyiv day, in the evening: attempts at
        # 20:40, 21:40 and 22:40, and the first that asks everything, or finds
        # something, journals layer `rust_trend_shadow`. Stands down without
        # KS_RUST_API_URL. WARN only, read in the 09:00 digest
        # (core/rust_trend_shadow.py).
        from core.rust_trend_shadow import (
            ATTEMPT_HOURS as TREND_SHADOW_HOURS,
            ATTEMPT_MINUTE as TREND_SHADOW_MINUTE,
        )
        self._add_job(
            job_id="rust_trend_shadow_check",
            name="Rust shadow: the trend compared",
            description="Ask web and ks-rust-api the page's trend requests and compare the answers",
            func=self._run_rust_trend_shadow_check,
            trigger=CronTrigger(hour=TREND_SHADOW_HOURS, minute=TREND_SHADOW_MINUTE),
            max_instances=1,
            coalesce=True,
        )

        # Job: the bound of the journal the Rust worker's batches go through
        # (`core/k2_journal.py` says what stays): nightly, at a minute no
        # other job has. A night missed to a deploy is the next one's; two
        # are said by the integrity job (`core/k2_watch.py`).
        self._add_job(
            job_id="k2_journal_trim",
            name="К2 journal trimmed",
            description="Delete the batches handed to the Rust worker and answered over a "
                        "day ago, and the payloads no batch names",
            func=self._run_k2_journal_trim,
            trigger=CronTrigger(hour=4, minute=10),
            max_instances=1,
            coalesce=True,
        )

        # Job: К3's shadow judged at night (the Rust plan, revision 4, К3
        # step 3). The Rust worker runs pg_warehouse_derive into a `_rust`
        # table beside each table the job writes; this compares Silver, Gold,
        # the UTM verdicts and the verdict log with the live tables, tolerance
        # zero, once both sides have derived from the rows as they stand.
        # Attempts at 02:50, 03:50 and 04:50 Kyiv; the first that compares
        # everything, or finds a difference, journals layer `rust_k3_shadow`.
        # Stands down unless KS_WORKER_SHADOW lists derive. WARN only, read in
        # the 09:00 digest (core/rust_k3_shadow.py).
        from core.rust_k3_shadow import (
            ATTEMPT_HOURS as K3_SHADOW_HOURS,
            ATTEMPT_MINUTE as K3_SHADOW_MINUTE,
        )
        self._add_job(
            job_id="rust_k3_shadow_check",
            name="Rust shadow: К3's derivation compared",
            description="Compare the Rust worker's shadow of Silver, Gold, the UTM verdicts "
                        "and the verdict log with the live tables",
            func=self._run_rust_k3_shadow_check,
            trigger=CronTrigger(hour=K3_SHADOW_HOURS, minute=K3_SHADOW_MINUTE),
            max_instances=1,
            coalesce=True,
        )

        # Job: Half-written order repair (every 2 h)
        # Orders with revenue and no line items. Detection is a table scan of
        # our own data, so an idle run costs nothing; a working one costs one
        # API call per order, capped at REPAIR_BATCH_LIMIT.
        self._add_job(
            job_id="halfwritten_repair",
            name="Half-written Order Repair",
            description="Re-fetch orders that have revenue but no line items",
            func=self._run_halfwritten_repair,
            trigger=IntervalTrigger(hours=2),
            max_instances=1,
            coalesce=True,
        )

        # Job: Data Quality — daily digest (09:00 Kyiv)
        # After the 05:00 reconciliation and the 07:00 integrity scan, so it
        # reports the day's verdicts rather than yesterday's. WARN findings
        # reach a human here and nowhere else.
        self._add_job(
            job_id="dq_digest",
            name="DQ: Daily Digest",
            description="One daily message with WARN+ findings from both DQ layers",
            func=self._run_dq_digest,
            trigger=CronTrigger(hour=9, minute=0),
            max_instances=1,
            coalesce=True,
        )

        # Job: Weekly sales report (daily tick at 09:30 Kyiv, delivers once)
        #
        # Fires every day and reports the last *complete* week, going quiet on
        # the six days that week has already been delivered. A weekly
        # CronTrigger would be the obvious thing and the wrong one: it computes
        # its next fire from registration, so a container that was not alive at
        # its Monday instant — any deploy or restart, as the Sunday compaction
        # did until it was retired — pushes the next run a full week out and the week is never
        # reported at all. A daily tick against a ledger turns that into a
        # Tuesday delivery. 09:30 is after the DQ digest at 09:00, so a broken
        # warehouse is heard about before its numbers are read.
        self._add_job(
            job_id="weekly_report",
            name="Weekly Sales Report",
            description="Last complete week's numbers and drivers, once a week",
            func=self._run_weekly_report,
            trigger=CronTrigger(hour=9, minute=30),
            max_instances=1,
            coalesce=True,
        )

        # Job: Weekly traffic report (daily tick at 09:45 Kyiv, delivers once)
        #
        # Same shape and same reasons as the sales report above, fifteen
        # minutes later: two messages rather than one long one, because the
        # question "how much did we sell" and the question "where did it come
        # from" are read by different people for different reasons, and the
        # second buried under the first is the second not being read.
        self._add_job(
            job_id="traffic_report",
            name="Weekly Traffic Report",
            description="Last complete week's attribution, platforms and campaigns",
            func=self._run_traffic_report,
            trigger=CronTrigger(hour=9, minute=45),
            max_instances=1,
            coalesce=True,
        )

        # Job: Weekly store report (daily tick at 10:00 Kyiv, delivers once)
        #
        # The offline store's week (`core/store_report.py`), the same shape
        # again and a quarter of an hour after the traffic report: its own
        # message, because the store is run by different people from the
        # online shop and its levers are the till's, not the ads'.
        self._add_job(
            job_id="store_report",
            name="Weekly Store Report",
            description="Last complete week of the offline store: receipts, items, days, hours",
            func=self._run_store_report,
            trigger=CronTrigger(hour=10, minute=0),
            max_instances=1,
            coalesce=True,
        )

        # The legacy 06:00 `reconciliation_check` (DuckDB order counts per day
        # against KeyCRM, 14 days, logged to `reconciliation_log`) was retired
        # by the owner's decision OD-10 (2026-09-30): `dq_reconciliation`
        # compares 90 days per order against all three stores from one fetch.
        # The one repair only the legacy job made — a status or total that
        # moved on a backdated order (created before `order_status_refresh`'s
        # 30-day window, ordered inside it; the legacy fetch was padded by 30
        # days for it) — is now `order_status_refresh`'s: it re-fetches those
        # by id at 05:15, before `dq_reconciliation` looks at 05:30.
        # `dq_reconciliation` itself still repairs only orders we do not hold.
        # `reconciliation_log` keeps its history, in DuckDB and Postgres alike;
        # nothing writes it any more.

        # Job: the GA4 funnel capture (daily, 02:40 Kyiv), revision 0036.
        #
        # GA4 drops a funnel's events after fourteen months. This keeps each
        # closed day, week and month in `app.ga4_funnel`, oldest first, at
        # most 24 periods a run and an hour (`core/ga4_capture.py`, which
        # states the quota arithmetic). 02:40 is clear of the 01/07/13/19
        # checks, 05:00-05:50, 07:20-07:45, 08:55-09:55 and the 03:00-04:00
        # DST hour. It is also night, when nobody on /traffic spends the same
        # hourly GA4 quota. It stands down without a GA4 key. The time is
        # `ga4_capture.RUN_AT`, which the backlog's slack counts runs from.
        from core.ga4_capture import RUN_AT as GA4_RUN_AT

        self._add_job(
            job_id="ga4_capture",
            name="GA4 funnel capture",
            description="Keep each closed period's GA4 funnel before the 14-month horizon drops it",
            func=self._run_ga4_capture,
            trigger=CronTrigger(hour=GA4_RUN_AT.hour, minute=GA4_RUN_AT.minute),
            max_instances=1,
            coalesce=True,
        )

        # Job: freeze the month's automatic goal (at half past the hours of
        # `RUN_HOURS`, 00:30 Kyiv the first, and a few minutes after a
        # start), revision 0037.
        #
        # The smart goal moved inside its month as its ML term drifted toward
        # the actual (a median 4-6 %, ₴0.5M in July 2026), so the owner froze
        # it on the 1st (2026-11-18). This keeps the month's answer for every
        # sales type once, and `/goals/smart` reads it (`core/goal_freeze.py`).
        # Hourly so a run turned away — a refused read, a derivation that has
        # not yet taken in the month that has just ended, or an answer whose
        # ML signal rests on part of a forecast, which waits for the next
        # training — is asked again within the hour, and a 1st the process
        # missed is frozen on the day it runs; once the month is frozen a run
        # is one SELECT and stops. The hours skip the windows the schedule
        # keeps clear (`goal_freeze.RUN_HOURS`). It has earned
        # `first_run_delay_s`: idempotent and that cheap, and the start is
        # what freezes the month in progress on the day this ships and on the
        # day a 1st spent down comes back. Never before 00:30 on the 1st,
        # which the module enforces: a start at 00:05 leaves it to 00:30. No
        # heavy lock: it reads Postgres and writes one small table.
        from core.goal_freeze import FIRST_RUN_DELAY_S as GOAL_FREEZE_DELAY_S
        from core.goal_freeze import FREEZE_AT as GOAL_FREEZE_AT
        from core.goal_freeze import RUN_HOURS as GOAL_FREEZE_HOURS

        self._add_job(
            job_id="month_goal_freeze",
            name="Month goal freeze",
            description="Freeze this month's automatic goal for every sales type, once",
            func=self._run_month_goal_freeze,
            trigger=CronTrigger(hour=",".join(str(h) for h in GOAL_FREEZE_HOURS),
                                minute=GOAL_FREEZE_AT.minute),
            max_instances=1,
            coalesce=True,
            first_run_delay_s=GOAL_FREEZE_DELAY_S,
        )

        # Job: the Monday question about promotions (daily tick at 10:05
        # Kyiv, asks once an ISO week), revision 0039.
        #
        # The forecast cannot know a promotion in advance, so the bot asks
        # the admins and `KS_PROMO_ASK_RECIPIENTS` which promotions the two
        # weeks from the Monday hold: [Немає] is an answer and is stored,
        # [Додати] opens the calendar (`core/promo_asks.py`). The weekly
        # reports' shape — a daily tick against its own ledger,
        # `app.promotion_asks` — so a Monday spent down becomes a Tuesday
        # question. 10:05 is after the 09:30 and 09:45 reports and outside
        # every window the schedule keeps clear.
        from core.promo_asks import RUN_AT as PROMO_ASK_AT

        self._add_job(
            job_id="promo_weekly_ask",
            name="Promotions: the Monday question",
            description="Ask which promotions the next two weeks hold, once a week",
            func=self._run_promo_weekly_ask,
            trigger=CronTrigger(hour=PROMO_ASK_AT.hour, minute=PROMO_ASK_AT.minute),
            max_instances=1,
            coalesce=True,
        )

        # Job: the Meta ad spend import (daily, 06:10 Kyiv), revision 0043.
        #
        # Each configured ad account's daily spend into `app.ad_spend_daily`:
        # the last 7 days pulled again every run, because Meta revises them,
        # and a first run backfilling from 2023-12 a month at a time
        # (`core/ad_spend.py`). Then the NBU rates the new days need. 06:10 is
        # clear of every window the schedule keeps clear and of the goal
        # freeze at 06:30. It stands down without `KS_META_ACCESS_TOKEN` or
        # `KS_META_AD_ACCOUNT_IDS`, and never raises: a failure is its stamp
        # in `meta.mirror_state` and `/api/health`'s `meta_ads` block. No
        # first-run delay: a day missed by a deploy costs nothing, the next
        # run starts where the last one stopped.
        from core.ad_spend import RUN_AT as META_ADS_RUN_AT

        self._add_job(
            job_id="meta_ads_sync",
            name="Meta ad spend import",
            description="Daily ad spend from Meta's Marketing API, and the NBU rates it needs",
            func=self._run_meta_ads_sync,
            trigger=CronTrigger(hour=META_ADS_RUN_AT.hour, minute=META_ADS_RUN_AT.minute),
            max_instances=1,
            coalesce=True,
        )

        # Job: the bank statement KeyCRM holds (hourly at :23 Kyiv, not at
        # 05), revision 0046.
        #
        # The recent days pulled again, the totals compared, and the months
        # that differ read again, at most 60 pages a run, six seconds apart:
        # KeyCRM's 20 requests a minute are shared with the order sync
        # (`core/bank_statement.py`). The 05 hour is the 05:15 refresh's and
        # the 05:30 reconciliation's. Never raises: a failure is its stamp in
        # `meta.mirror_state` and `/api/health`'s `bank_statement` block.
        from core.bank_statement import RUN_MINUTE as BANK_RUN_MINUTE
        from core.bank_statement import SKIPPED_HOURS as BANK_SKIPPED_HOURS

        self._add_job(
            job_id="bank_statement_sync",
            name="Bank statement import",
            description="The bank accounts' operations KeyCRM holds, into bronze.bank_transactions",
            func=self._run_bank_statement_sync,
            trigger=CronTrigger(
                hour=",".join(str(h) for h in range(24) if h not in BANK_SKIPPED_HOURS),
                minute=BANK_RUN_MINUTE),
            max_instances=1,
            coalesce=True,
        )

        # Job: KeyCRM's payment journal, the entries no order carries
        # (nightly at 02:20 Kyiv), revision 0047.
        #
        # Every kind read whole through the robot's session, which only
        # reads, three seconds a request, about six minutes
        # (`core/finance_journal.py`).
        # Never raises: a failure is its stamp in `meta.mirror_state` and
        # `/api/health`'s `finance_journal` block.
        from core.finance_journal import RUN_AT as JOURNAL_RUN_AT

        self._add_job(
            job_id="finance_journal_sync",
            name="Finance journal import",
            description=("KeyCRM's general expenses and the journal's other entries no "
                         "order carries, into bronze.finance_payments"),
            func=self._run_finance_journal_sync,
            trigger=CronTrigger(hour=JOURNAL_RUN_AT.hour, minute=JOURNAL_RUN_AT.minute),
            max_instances=1,
            coalesce=True,
        )

        # Job: KeyCRM's stock movements other than sales, with their
        # positions (nightly at 02:50 Kyiv), revision 0048.
        #
        # Through the same robot, half an hour after the journal, so it never
        # holds two sessions: about five minutes of movements, then the owed
        # positions within 2 400 requests (`core/goods_movements.py`). Never
        # raises: a failure is its stamp in `meta.mirror_state` and
        # `/api/health`'s `goods_movements` block.
        from core.goods_movements import RUN_AT as MOVEMENTS_RUN_AT

        self._add_job(
            job_id="goods_movements_sync",
            name="Goods movements import",
            description=("KeyCRM's stock movements other than sales, with their positions, "
                         "into bronze.goods_movements and bronze.goods_movement_lines"),
            func=self._run_goods_movements_sync,
            trigger=CronTrigger(hour=MOVEMENTS_RUN_AT.hour, minute=MOVEMENTS_RUN_AT.minute),
            max_instances=1,
            coalesce=True,
        )

        # Jobs: is buying on the site broken? (every ten minutes on the
        # clock, `core/checkout_watch.py`)
        #
        # Five checks, each its own job and its own switch: add to cart in
        # GA4 realtime, the checkout probe (off until KS_CHECKOUT_WATCH_PROBE
        # is on: it puts an item in a cart), the gap since the last site
        # order, Chekly's script loaded once by the cart page, and adds to
        # cart with nobody reaching a checkout (GA4 realtime). They tell
        # KS_CHECKOUT_ALERT_RECIPIENTS and nobody else, keep one incident to
        # one message in `data/checkout-watch.json`, and never raise. The two
        # that ask the shop run five minutes apart.
        from core import checkout_watch

        for check, method, minute in (
            (checkout_watch.CART, self._run_checkout_cart_watch, "*/10"),
            (checkout_watch.PROBE, self._run_checkout_probe, "5-59/10"),
            (checkout_watch.ORDERS, self._run_checkout_orders_watch, "*/10"),
            (checkout_watch.SCRIPT, self._run_checkout_script_watch, "*/10"),
            (checkout_watch.BEGIN, self._run_checkout_begin_watch, "*/10"),
        ):
            self._add_job(
                job_id=check.job_id,
                name=f"Checkout watch: {check.title.lower()}",
                description=f"Alert when buying on the site breaks: {check.title.lower()}",
                func=method,
                trigger=CronTrigger(minute=minute),
                max_instances=1,
                coalesce=True,
            )

        # Job: Memory monitor (every 30 minutes)
        # Reads cgroup memory stats and alerts admin via Telegram
        # when usage crosses warning/critical thresholds
        self._add_job(
            job_id="memory_monitor",
            name="Memory Monitor",
            description="Monitor container memory and alert admin when upgrade needed",
            func=self._run_memory_monitor,
            trigger=IntervalTrigger(minutes=30),
            max_instances=1,
            coalesce=True,
        )

        logger.info(f"Registered {len(self._job_info)} background jobs")

    @staticmethod
    def _trigger_cadence_s(trigger, now: Optional[datetime] = None) -> Optional[float]:
        """The longest normal gap between two firings of `trigger`, in seconds.

        What the alert Gate needs to know to tell a new incident from the next
        pass of a standing one — see `core.alerting.ALERT_CADENCE_S`. The
        longest gap, not the typical one: a cron across a DST change has one
        hour-longer period, and a day that fires at uneven hours has a longest
        silence that is still normal. Overestimating only keeps an incident
        open slightly longer; underestimating re-announces a standing one.

        None for a trigger that fires once (a catch-up, a DateTrigger), which
        has no rhythm — and the Gate then behaves exactly as it always has.
        """
        if isinstance(trigger, IntervalTrigger):
            return trigger.interval.total_seconds()
        if not isinstance(trigger, CronTrigger):
            return None
        try:
            t = trigger.get_next_fire_time(
                None, now or datetime.now(SCHEDULER_TIMEZONE))
            gaps = []
            for _ in range(12):
                if t is None:
                    break
                nxt = trigger.get_next_fire_time(t, t + timedelta(microseconds=1))
                if nxt is None:
                    break
                # Elapsed seconds, not a wall-clock difference: two aware
                # datetimes in the same ZoneInfo subtract as wall time, so the
                # night the clocks go back reads 6h for a gap that is 7h.
                gaps.append(nxt.timestamp() - t.timestamp())
                t = nxt
            return max(gaps) if gaps else None
        except Exception:  # noqa: BLE001 — a cadence is advice; the job must register
            return None

    def _add_job(
        self,
        job_id: str,
        name: str,
        description: str,
        func: Callable,
        trigger,
        max_instances: int = 1,
        coalesce: bool = True,
        misfire_grace_time: int = DEFAULT_MISFIRE_GRACE_SECONDS,
        first_run_delay_s: Optional[int] = None,
    ) -> None:
        """Add a job to the scheduler.

        `first_run_delay_s` overrides when the *first* firing happens, and
        exists because `IntervalTrigger(hours=1)` counts that first firing from
        the moment the scheduler starts. Every deploy restarts the scheduler,
        so on a day with five deploys an hourly job can wait most of the day —
        measured 2026-09-08, where the gap between two runs of the operational
        replication was **138 minutes against a grace window of 90 sized for
        the interval**, and the same delay held up a rollout three times over.

        Not a default. A job that fires on every restart is a job that runs
        five times on a deploy-heavy afternoon, which is right for a cheap
        idempotent copy and wrong for anything that costs. Passed explicitly by
        the jobs that have earned it.
        """
        extra = {}
        if first_run_delay_s is not None:
            extra["next_run_time"] = (
                datetime.now(timezone.utc) + timedelta(seconds=first_run_delay_s)
            )

        # Every alert raised while this job runs is raised at this job's
        # rhythm, and the Gate uses that to decide what is a new incident.
        # Captured here, from the trigger the job was registered with, so the
        # catch-up (which reuses `job.func` under a one-shot DateTrigger) and a
        # manual trigger (`job.modify(next_run_time=now)`) carry the same
        # cadence as the scheduled runs. Every job here is a coroutine
        # function, and a test pins that — a sync one would need its own path.
        cadence_s = self._trigger_cadence_s(trigger)

        @functools.wraps(func)
        async def _at_cadence(*args, **kwargs):
            from core.alerting import ALERT_CADENCE_S, ALERT_REQUESTED

            requested = job_id in self._requested_runs
            self._requested_runs.discard(job_id)
            # Who executes, and the lease (`core/job_lease.py`). Taken here,
            # in the one wrapper every run of the job goes through — its
            # schedule, a catch-up and a manual trigger alike — and before
            # the body, so `_heavy_job_lock` and the order it keeps stay
            # inside. A run the switch gives to Rust, or that another process
            # is making, is not made: the decision is returned in place of
            # the job's result, and the history records it as `skipped`.
            claim = await self._claim(job_id)
            if isinstance(claim, job_lease.NotRunHere):
                job_lease.log_not_run(claim)
                await self._while_rust_runs(claim, cadence_s)
                return claim
            token = ALERT_CADENCE_S.set(cadence_s)
            req_token = ALERT_REQUESTED.set(requested)
            try:
                return await func(*args, **kwargs)
            finally:
                ALERT_REQUESTED.reset(req_token)
                ALERT_CADENCE_S.reset(token)
                await claim.release()

        self._scheduler.add_job(
            _at_cadence,
            trigger=trigger,
            id=job_id,
            name=name,
            misfire_grace_time=misfire_grace_time,
            max_instances=max_instances,
            coalesce=coalesce,
            replace_existing=True,
            **extra,
        )

        self._job_info[job_id] = JobInfo(
            id=job_id,
            name=name,
            description=description,
        )
        self._job_history[job_id] = []

        # Get next run time (may not be available until scheduler starts)
        try:
            job = self._scheduler.get_job(job_id)
            if job and hasattr(job, 'next_run_time') and job.next_run_time:
                self._job_info[job_id].next_run = job.next_run_time
        except Exception:
            pass  # next_run_time will be updated when scheduler starts

    async def _while_rust_runs(self, claim: job_lease.NotRunHere,
                               cadence_s: Optional[float]) -> None:
        """What web still does on the tick of a job the Rust worker runs: the
        derivation's pages, read from what the worker journalled
        (`core/rust_derive_live.py`). Nothing for any other job, and nothing
        for a run skipped because a lease is held."""
        from core import rust_derive_live
        from core.alerting import ALERT_CADENCE_S

        if (claim.job_id != rust_derive_live.JOB
                or claim.reason != job_lease.EXECUTED_BY_RUST):
            return
        token = ALERT_CADENCE_S.set(cadence_s)
        try:
            await rust_derive_live.watch(self)
        finally:
            ALERT_CADENCE_S.reset(token)

    async def _claim(self, job_id: str) -> job_lease.Claim:
        """The switch and the lease for one run of `job_id`; a run made here
        with nothing taken while this scheduler has no leases."""
        leases = self._leases
        if leases is None:
            return job_lease.unguarded(job_id)
        return await leases.claim(job_id)

    async def claim_job_run(self, job_id: str) -> job_lease.Lease:
        """The switch and the lease for a door that runs a job's body itself,
        outside the schedule — an admin lever calling `_run_pg_derivation` or
        `_run_dq_reconciliation` — exactly as a scheduled run takes them.

        Raises `job_lease.RunsElsewhere` when the job is Rust's or running in
        another process; the caller answers that (a 409) rather than run it.
        Release the lease after the body, in a `finally`.
        """
        claim = await self._claim(job_id)
        if isinstance(claim, job_lease.NotRunHere):
            job_lease.log_not_run(claim)
            raise job_lease.RunsElsewhere(claim)
        return claim

    async def claim_job_lease(self, job_id: str) -> job_lease.Lease:
        """`job_id`'s lease alone, whoever the switch names: for Python code
        that writes what the job writes without being the job — the daily
        ClickHouse comparison's ship beside `ch_sync` — so that it never runs
        beside the job in another process.

        A try, never a wait. Raises `job_lease.RunsElsewhere` (`lease_held`,
        naming the holder) when another process holds it; with no leases, or
        none reachable, an unguarded lease, as a scheduled run gets. Logs
        nothing: what the caller does next is its own line.
        """
        leases = self._leases
        claim = (job_lease.unguarded(job_id) if leases is None
                 else await leases.claim_lease(job_id))
        if isinstance(claim, job_lease.NotRunHere):
            raise job_lease.RunsElsewhere(claim)
        return claim

    # ═══════════════════════════════════════════════════════════════════════════
    # JOB IMPLEMENTATIONS
    # ═══════════════════════════════════════════════════════════════════════════

    async def _run_incremental_sync(self) -> Dict[str, Any]:
        """Run incremental sync job.

        The wait for `_heavy_job_lock` is recorded on the order step's state
        (`OrdersStepState.waiting`): the Sunday full sync, training, the
        backup and the 05:15 refresh hold the lock, and under chain 3 the
        canary judges the order step by its ages — a tick queued behind them
        is not a tick that stopped (the chain-3 review)."""
        from core.sync_service import get_sync_service

        sync_service = await get_sync_service()
        sync_service.orders_step.waiting()
        try:
            async with self._heavy_job_lock:
                sync_service.orders_step.done_waiting()
                with correlation_context():
                    logger.debug("Starting incremental sync job")

                    stats = await sync_service.incremental_sync()

                    logger.debug(
                        "Incremental sync job complete",
                        extra={"stats": stats}
                    )
                    return stats
        finally:
            sync_service.orders_step.done_waiting()

    async def _run_full_sync(self) -> Dict[str, Any]:
        """Run full sync job (90 days)."""
        async with self._heavy_job_lock:
            with correlation_context():
                logger.info("Starting weekly full sync job")

                from core.sync_service import get_sync_service
                sync_service = await get_sync_service()
                stats = await sync_service.full_sync(days_back=365)

                logger.info(
                    "Weekly full sync job complete",
                    extra={"stats": stats}
                )
                return stats

    async def _run_inventory_snapshot(self) -> Dict[str, Any]:
        """Run inventory snapshot job."""
        with correlation_context():
            logger.info("Starting inventory snapshot job")

            from core.store import get_store
            store = await get_store()

            # Refresh Layer 1
            sku_count = await store.refresh_sku_inventory_status()

            # Record Layer 2 snapshot
            recorded = await store.record_sku_inventory_snapshot()

            # Legacy snapshot
            await store.record_inventory_snapshot()

            result = {
                "sku_count": sku_count,
                "snapshot_recorded": recorded,
            }
            logger.info(
                "Inventory snapshot job complete",
                extra=result
            )
            return result

    async def _run_replicate_operational(self) -> Dict[str, Any]:
        """The hourly job that kept its id: the buyers' gender.

        The id `replicate_operational` stays — `/api/jobs`' history and the
        catch-up read it — but since step 14's S14-13 nothing here copies out
        of DuckDB. Until then it carried the operational history
        (`core.pg_operational`), the three ids-diffs (`pg_buyers`,
        `pg_backfill`, `pg_expense_backfill`), the SMS state and the
        dashboard's user list; every one of them had stood down since its
        write chain or store switch moved, and they went with S14-13. The
        copy of `data/bot.db` (`core.pg_bot_state`) stood down under
        `KS_BOT_STORE=postgres` from 2026-08-27 and went on 2026-11-19.

        What is left is the one writer of new gender verdicts. Never raises:
        it returns its error rather than propagating, so a Postgres fault
        cannot take a scheduler job into the failure history it shares with
        the sync.
        """
        with correlation_context():
            # Chain 4 writes the verdicts in Postgres
            # (`core/pg_buyers_write.py`), so the derivation is Postgres's:
            # `derive_gender_pg`, always — the only writer of new verdicts. It
            # picks up the ~19 buyers a day KeyCRM adds, and KeyCRM has no
            # gender field for any of them. Until step 14's S14-11 it followed
            # the chain's `mode()` — DuckDB's `derive_gender`, or nothing for a
            # flag nobody could read. Its own `try`: the derivation never
            # raises, and a fault in it must not become the job's.
            from core import pg_buyers_write

            result: Dict[str, Any] = {}
            try:
                gender = await pg_buyers_write.derive_gender_pg()
            except Exception as exc:  # noqa: BLE001 — carried, not raised
                logger.error("gender derivation failed: %s", exc,
                             exc_info=True)
                gender = {"error": f"{type(exc).__name__}: {exc}"}
            result["gender"] = gender
            logger.info("Operational replication: %s", result)
            return result

    async def _run_ch_sync(self) -> Dict[str, Any]:
        """Silver into ClickHouse, Gold derived there, the archive appended.

        Never raises: each half returns its own error rather than propagating,
        `_run_replicate_operational`'s contract — an optional store's fault
        must not enter the failure history the scheduler shares with the sync.
        """
        from core.ch_history import ship_history
        from core.ch_silver import ch_silver_sync

        with correlation_context():
            result = await ch_silver_sync()
            result["history"] = await ship_history()
            if "skipped" not in result:
                logger.info("ClickHouse sync: %s", result)
            return result

    async def _run_rust_shadow_check(self) -> Dict[str, Any]:
        """The Rust worker's ClickHouse copy of ch_sync against Postgres: the
        live copy while it runs ch_sync, else its shadow (and Python's copy).

        Never raises, `_run_ch_sync`'s contract: the check is optional, and
        its faults are the run's result, not the scheduler's failure history.
        """
        from core.ch_rust_shadow import run_nightly

        with correlation_context():
            return await run_nightly()

    async def _run_rust_trend_shadow_check(self) -> Dict[str, Any]:
        """The page's trend requests asked of web and of the Rust pilot, compared.

        Never raises, `_run_rust_shadow_check`'s contract: the shadow is
        optional, and its faults are the run's result, not the scheduler's
        failure history.
        """
        from core.rust_trend_shadow import run_daily

        with correlation_context():
            return await run_daily()

    async def _run_k2_journal_trim(self) -> Dict[str, Any]:
        """The К2 journal's bound (`core.k2_journal.trim`). No heavy lock: it
        deletes what is answered, and holds a hand-over up for the moment of
        its own transaction."""
        from core.k2_journal import run_trim

        with correlation_context():
            return await run_trim()

    async def _run_rust_k3_shadow_check(self) -> Dict[str, Any]:
        """К3's shadow derivation against the live tables, once comparable.

        Never raises, `_run_rust_shadow_check`'s contract: the shadow is
        optional, and its faults are the run's result, not the scheduler's
        failure history. No heavy lock: it reads, and holds nothing.
        """
        from core.rust_k3_shadow import run_nightly

        with correlation_context():
            return await run_nightly()

    async def _run_ga4_capture(self) -> Dict[str, Any]:
        """The GA4 funnel of each closed period, kept before GA4 drops it.

        Never raises, as `_run_ch_sync` does not: a GA4 or Postgres fault is
        the capture's stamp and its result's `error`, not the failure history
        the scheduler shares with the sync. No heavy lock: it reads GA4 and
        writes only `app.ga4_funnel`.
        """
        from core.ga4_capture import run_capture

        with correlation_context():
            return await run_capture()

    async def _run_month_goal_freeze(self) -> Dict[str, Any]:
        """Freeze the Kyiv month's automatic goal, once per sales type
        (revision 0037, `core/goal_freeze.py`).

        A refused read — `generate_smart_goals` reads through `/goals`'
        router — defers the whole month with nothing written (DN-20c): the
        month is read live until a run freezes it, and the next run, within
        the hour, or the next start, asks again. Any other failure raises into the job's
        history, with nothing written either.
        """
        with correlation_context():
            from core import goal_freeze, read_fallback
            from core.store import get_store

            store = await get_store()
            try:
                return await goal_freeze.freeze_month(store)
            except read_fallback.ReadUnavailable as exc:
                return {"skipped": True, **read_fallback.answered(
                    "month_goal_freeze", exc,
                    "nothing frozen; the month's goal is computed live "
                    "until a run freezes it")}

    async def _run_meta_ads_sync(self) -> Dict[str, Any]:
        """The Meta ad spend import (revision 0043, `core/ad_spend.py`).

        Never raises, as `_run_ga4_capture` does not: a Meta, NBU or Postgres
        fault is the import's stamp and its result's `error`, not the failure
        history the scheduler shares with the sync. No heavy lock: it reads
        Meta and the NBU and writes only its own three tables."""
        from core.ad_spend import run_sync

        with correlation_context():
            return await run_sync()

    async def _run_bank_statement_sync(self) -> Dict[str, Any]:
        """The bank statement import (revision 0046, `core/bank_statement.py`).

        Never raises, as `_run_meta_ads_sync` does not: a KeyCRM or Postgres
        fault is the import's stamp and its result's `error`. No heavy lock:
        it reads KeyCRM and writes only its own table."""
        from core.bank_statement import run_sync

        with correlation_context():
            return await run_sync()

    async def _run_finance_journal_sync(self) -> Dict[str, Any]:
        """KeyCRM's payment journal, the entries no order carries (revision
        0047, `core/finance_journal.py`).

        Never raises, as `_run_bank_statement_sync` does not: a cabinet or
        Postgres fault is the import's stamp and its result's `error`. No
        heavy lock: it reads KeyCRM and writes only its own table."""
        from core.finance_journal import run_sync

        with correlation_context():
            return await run_sync()

    async def _run_goods_movements_sync(self) -> Dict[str, Any]:
        """KeyCRM's stock movements other than sales, with their positions
        (revision 0048, `core/goods_movements.py`).

        Never raises, as `_run_finance_journal_sync` does not: a cabinet or
        Postgres fault is the import's stamp and its result's `error`. No
        heavy lock: it reads KeyCRM and writes only its own tables."""
        from core.goods_movements import run_sync

        with correlation_context():
            return await run_sync()

    async def _run_checkout_cart_watch(self) -> Dict[str, Any]:
        """Product views with no add to cart, from GA4 realtime
        (`core/checkout_watch.py`). Never raises; no heavy lock."""
        from core import checkout_watch

        with correlation_context():
            return await checkout_watch.run(checkout_watch.CART)

    async def _run_checkout_probe(self) -> Dict[str, Any]:
        """A cart, the storefront and Chekly's checkout, as a customer meets
        them (`core/checkout_probe.py`). Never raises; no heavy lock."""
        from core import checkout_watch

        with correlation_context():
            return await checkout_watch.run(checkout_watch.PROBE)

    async def _run_checkout_orders_watch(self) -> Dict[str, Any]:
        """The daytime gap since the last site order (`core/checkout_watch.py`).
        Never raises; no heavy lock."""
        from core import checkout_watch

        with correlation_context():
            return await checkout_watch.run(checkout_watch.ORDERS)

    async def _run_checkout_script_watch(self) -> Dict[str, Any]:
        """Chekly's script, loaded exactly once by the shop's cart page
        (`core/checkout_watch.py`). Never raises; no heavy lock."""
        from core import checkout_watch

        with correlation_context():
            return await checkout_watch.run(checkout_watch.SCRIPT)

    async def _run_checkout_begin_watch(self) -> Dict[str, Any]:
        """Adds to cart with nobody reaching a checkout, from GA4 realtime
        (`core/checkout_watch.py`). Never raises; no heavy lock."""
        from core import checkout_watch

        with correlation_context():
            return await checkout_watch.run(checkout_watch.BEGIN)

    async def _run_promo_weekly_ask(self) -> Dict[str, Any]:
        """Ask about the next two weeks' promotions, once an ISO week
        (revision 0039, `core/promo_asks.py`). A run that reached nobody
        records nothing, and the next day's asks again."""
        with correlation_context():
            from core import promo_asks

            return await promo_asks.run_weekly_ask()

    async def _run_manager_stats(self) -> Dict[str, Any]:
        """Run manager stats update job."""
        with correlation_context():
            logger.info("Starting manager stats job")

            from core.store import get_store
            store = await get_store()
            updated = await store.update_manager_stats()

            result = {"managers_updated": updated}
            logger.info(
                "Manager stats job complete",
                extra=result
            )
            return result

    async def _run_revenue_prediction(self) -> Dict[str, Any]:
        """Train revenue prediction model and generate forecasts."""
        async with self._heavy_job_lock:
            with correlation_context():
                logger.info("Starting revenue prediction training job")

                from core import read_fallback
                from core.prediction_service import get_prediction_service
                service = get_prediction_service()

                # The training input may be refused when its engine fails
                # (DN-20c). The refusal is the
                # first read `train` makes, so nothing was fitted, saved or
                # predicted: the previous model keeps serving, and tomorrow's
                # 03:30 run asks again.
                try:
                    result = await service.train(sales_type="retail")
                except read_fallback.ReadUnavailable as exc:
                    return {"status": "skipped", **read_fallback.answered(
                        "revenue_prediction", exc,
                        "training skipped, the previous model is kept")}

                logger.info(
                    "Revenue prediction job complete",
                    extra={"result": result}
                )
                return result

    async def _run_seasonality_calc(self) -> Dict[str, Any]:
        """Run seasonality calculation job."""
        with correlation_context():
            logger.info("Starting seasonality calculation job")

            from core.store import get_store
            store = await get_store()

            # Retail only. `seasonal_indices` and `growth_metrics` are keyed
            # on month / metric type with no sales_type, so the b2b pass that
            # used to follow wrote b2b values over the retail ones every
            # Monday — and the retail goal on every dashboard was then built
            # from b2b seasonality (where b2b cleared the sample threshold)
            # and from b2b's overall YoY (always; it has no threshold and
            # falls back to a hard-coded 0.10). Nothing read the b2b rows as
            # b2b: a b2b caller got the same shared rows. Until sales_type is
            # part of the keys, the shared rows mean retail.
            #
            # Nothing is written until everything has been read (DN-20c, and
            # chain 7b's one-transaction persist). A read here can be
            # refused when its engine fails — the suggestions go through
            # `/goals`' router — and a refusal must leave last week's
            # `seasonal_indices` and `growth_metrics` whole, never this week's
            # indices beside last week's growth. `recalculate_goal_tables`
            # computes both before its single transaction, so a refusal
            # anywhere defers the whole job with nothing written. The weekly
            # patterns are not stored here: the job never did (OQ-2).
            from core import read_fallback
            try:
                retail_goals = await store.calculate_suggested_goals(
                    sales_type="retail", growth_factor=1.10)
                tables = await store.recalculate_goal_tables(include_weekly=False)
            except read_fallback.ReadUnavailable as exc:
                return {"skipped": True, **read_fallback.answered(
                    "seasonality_calc", exc,
                    "nothing written; seasonal_indices and growth_metrics "
                    "keep their previous values")}

            result = {
                "retail_months": len(tables["seasonal"]),
                "retail_goals": retail_goals,
            }
            logger.info(
                "Seasonality calculation job complete",
                extra=result
            )
            return result

    async def _run_order_status_refresh(self) -> Dict[str, Any]:
        """
        Re-fetch recent orders to catch status changes.

        KeyCRM doesn't update updated_at when order status changes (e.g., cancellations),
        so the incremental sync misses these. This job re-fetches the orders
        created in the last 30 days, and by id those dated into the last 30
        days but created before them (backdated B2B orders), so that every
        status change is captured.
        """
        async with self._heavy_job_lock:
            with correlation_context():
                logger.info("Starting order status refresh job")

                from core.sync_service import get_sync_service
                sync_service = await get_sync_service()
                stats = await sync_service.refresh_order_statuses(days_back=30)

                logger.info(
                    "Order status refresh job complete",
                    extra={"stats": stats}
                )
                return stats

    async def _run_meilisearch_sync(self) -> Dict[str, Any]:
        """Sync data to Meilisearch for chat search."""
        async with self._heavy_job_lock:
            with correlation_context():
                logger.debug("Starting Meilisearch sync job")

                from core.sync_service import get_sync_service
                from core.meilisearch_client import get_meili_client

                # Check if Meilisearch is available
                meili = get_meili_client()
                health = await meili.health_check()
                if health.get("status") != "available":
                    logger.debug("Meilisearch not available, skipping sync")
                    return {"skipped": True, "reason": "Meilisearch not available"}

                sync_service = await get_sync_service()
                # The index's read may be refused when its engine fails
                # (DN-20c). The refusal comes
                # before anything is indexed or the watermark moves, so the
                # step is skipped whole and the next tick asks again.
                from core import read_fallback
                try:
                    stats = await sync_service.sync_to_meilisearch()
                except read_fallback.ReadUnavailable as exc:
                    return {"skipped": True, **read_fallback.answered(
                        "meilisearch_sync", exc,
                        "index not refreshed this tick, watermark held")}

                logger.debug(
                    "Meilisearch sync job complete",
                    extra={"stats": stats}
                )
                return stats

    # `_run_warehouse_refresh`, `_rebuild_postgres_layers` and
    # `_rebuild_pg_layers` stood here until step 14's S14-15: DuckDB's
    # warehouse tick, and the Postgres rebuild and UTM ship that rode it
    # under `KS_PG_DERIVE=piggyback`. Neither ran since step 13.

    # Whether this process has derived yet. The first tick rebuilds regardless
    # of the signal: a deploy is exactly when an owed rebuild used to be lost.
    _pg_derive_ran = False

    # When this process last started a derivation — the same instant the run's
    # journal row records as `started_at`. The floor is judged against the later
    # of this and the journal (DN-05a): the journal alone let a run whose row
    # could not be written be followed by another on the very next tick, and
    # the next, for as long as the journal stayed unwritable — exactly while
    # Postgres was already in trouble. The journal still carries the floor
    # across a deploy, which this cannot.
    _pg_derive_started: Optional[datetime] = None

    async def _run_pg_derivation(
        self, *, trigger: Optional[str] = None, force: bool = False,
    ) -> Dict[str, Any]:
        """Rebuild Postgres' derived layers on Postgres' own signal. Never raises.

        Chain 2, steps 4–6. Owed state is durable (`meta.derivation_signal`),
        so a kill or a deploy cannot lose a rebuild; the floor is measured
        against the last attempt recorded there, not a process clock; every
        attempt writes a journal row; a failure is stamped on the layer that
        raised, alerted, and leaves `built` where it was.

        `requested` is read before Silver's snapshot is taken, so a mark that
        lands during the rebuild stays owed and is rebuilt next time — at least
        once, and every rebuild is whole, so twice is harmless.

        Takes `_heavy_job_lock`: the validation's exact row count relies on no
        orders writer running beside it, and every one of them holds that lock.
        """
        import os

        from core import pg_derivation as derivation
        from core.pg import get_pool, require_revision

        async def read_signal():
            pool = await get_pool()
            await require_revision()
            async with pool.acquire() as conn:
                requested, built, built_at = await derivation.read_owed(conn)
                journal_attempt = await derivation.last_attempt_at(conn)
            return pool, requested, built, built_at, journal_attempt

        try:
            floor = timedelta(seconds=int(os.getenv("KS_PG_SILVER_INTERVAL_S", "600")))
            # Bounded: `pg_derivation.read_bounded` says why a read can hang.
            pool, requested, built, built_at, journal_attempt = (
                await derivation.read_bounded(read_signal))
            last_attempt = max(
                (t for t in (journal_attempt, BackgroundScheduler._pg_derive_started)
                 if t is not None),
                default=None,
            )
            run, why = derivation.due(
                requested=requested, built=built, built_at=built_at,
                last_attempt=last_attempt, now=datetime.now(timezone.utc),
                floor=floor, first_tick=not BackgroundScheduler._pg_derive_ran,
                force=force,
            )
        except Exception as e:
            logger.error("Postgres derivation could not read its signal: %s", e,
                         exc_info=True)
            await self._pg_signal_unreadable(e)
            return {"skipped": True, "reason": f"signal unreadable: {e}"}
        await self._pg_signal_read()
        if not run:
            return {"skipped": True, "reason": why}

        async with self._heavy_job_lock:
            return await self._derive_pg_layers(pool, trigger or why)

    @staticmethod
    async def _pg_signal_read() -> None:
        """The signal was read: the count starts again. Readable again after
        this process paged on it, the page is resolved. A run that follows
        resolves the whole group anyway; one skipped by the floor or with
        nothing owed would otherwise leave the page standing until the
        heartbeat's run, up to an hour after the fault had gone."""
        from core import pg_derivation as derivation

        if derivation.note_signal_read() < derivation.SIGNAL_UNREADABLE_TICKS:
            return
        try:
            from core.alerting import resolve_group

            await resolve_group("warehouse_pg",
                                only_prefix="warehouse_pg:signal_unreadable")
        except Exception as resolve_error:  # noqa: BLE001
            logger.warning("warehouse_pg resolve failed: %s", resolve_error)

    async def _pg_signal_unreadable(self, error: Exception) -> None:
        """Count a tick that could not read the signal, and page from the fifth.

        Raised on every tick past the threshold, not once at it: the gate turns
        a standing condition into a loud half hour and then a daily reminder,
        and a send the transport dropped is retried by the next tick rather than
        lost. Nothing is written to Postgres — it is the thing that could not be
        read.

        The page carries the error's own words, not only its class, and the
        lever claims no more than they do. The class alone was read as a
        diagnosis — "a SchemaVersionError means migrate has not run" — and it
        is not one: `core.pg.current_revision` returns None on *any* failure of
        its read, a timeout included, so a migrated database that is merely
        slow raises "absent or empty: never been migrated". Only an error that
        names two revisions has read one of them."""
        import html

        from core import pg_derivation as derivation

        ticks = derivation.note_signal_unreadable()
        if ticks < derivation.SIGNAL_UNREADABLE_TICKS:
            return
        # 120 characters: enough for what tells require_revision's two messages
        # apart — "absent or empty", or both revisions by name — and short
        # enough that an asyncpg error does not become the whole page. Escaped
        # after cutting, so the cut cannot land inside an entity.
        said = " ".join(str(error).split()) or "(no message)"
        if len(said) > 120:
            said = said[:120] + "…"
        await self._pg_derivation_alert(
            f"Postgres derivation: signal unreadable — {ticks} ticks in a row, "
            "nothing derived meanwhile\n"
            f"{html.escape(type(error).__name__)}: {html.escape(said)}\n"
            "→ Read the web log; only an error naming two revisions means migrate and web disagree",
            key="warehouse_pg:signal_unreadable",
        )

    async def _derive_pg_layers(self, pool, trigger: str) -> Dict[str, Any]:
        """One whole derivation, then the UTM parse, as its last step.

        **In its own try, after the journal row, and whatever the derivation
        did.** Nothing is computed from `silver.order_utm`, so nothing waits
        for it; but after step 9 this parse is the only classifier there is,
        and inside the derivation's try a persistent Gold fault would stop
        it too — every new order falling through the COALESCE to
        organic or unattributed for the length of an unrelated outage, with
        the page naming Gold (the chain-2 review, "the order of steps inside
        the derivation job"). So the derivation journals itself first, and
        the parse's failure is its own: recorded against `silver.order_utm`
        by the parse, judged by the canary through that row, and never the
        derivation's verdict.
        """
        result = await self._derive_and_journal_pg_layers(pool, trigger)
        if result.get("skipped"):
            # The layer lock was busy: the parse would wait for the same lock,
            # up to `pg_utm_parse.LOCK_WAIT_S`, still under the heavy lock.
            return result
        result["order_utm"] = await self._parse_order_utm_in_postgres(pool)
        return result

    @staticmethod
    async def _parse_order_utm_in_postgres(pool) -> Dict[str, Any]:
        """The incremental UTM parse. Never raises: the parse has written its
        failure into the watermark before raising, and this is the ERROR line
        beside it. (None until step 14's S14-15 under `KS_UTM_PARSE=duckdb`,
        where Postgres did not parse the table.)"""
        from core import pg_utm_parse

        try:
            return await pg_utm_parse.parse_incremental_locked(pool)
        except Exception as e:  # noqa: BLE001 — see the docstring
            logger.error("Order UTM parse in Postgres failed after the derivation: %s",
                         e, exc_info=True)
            return {"status": "error", "error": f"{type(e).__name__}: {e}"}

    async def _derive_and_journal_pg_layers(self, pool, trigger: str) -> Dict[str, Any]:
        """One whole derivation, its validation, its journal row and its alerts."""
        import html

        from core import pg_derivation as derivation
        from core.pg_gold import GOLD_TABLE, rebuild_gold
        from core.pg_landing import _record_failure
        from core.pg_silver import PG_LAYER_LOCK, SILVER_TABLE, rebuild_silver

        # Where a failure at each stage is recorded in `meta.mirror_state`. The
        # two layers against their own watermark, which their next rebuild
        # clears; the tail against the journal (`pg_derivation.RUNS_TABLE`
        # says why). Not the signal read inside the lock: its failure is the
        # journal row and the alert below, and the signal's own row counts
        # dropped marks, which the canary pages on by that name.
        #
        # The tail's row has no reader yet, on purpose. It is not in
        # WATCHED_MIRRORS or DERIVED_TABLES, so /api/health does not publish
        # it and the canary does not judge it, and soak check D6 lists Silver
        # and Gold alone. A failure there reaches a human as
        # `warehouse_pg:derive_failed`, as it did before; the row is the
        # record, kept so that whoever decides to watch it has one. Which of
        # health, the canary or D6 reads it is the owner's follow-up — a
        # watched row is a new page, and this change does not add one quietly.
        #
        # `app.customer_profile` was a third stage between Gold and the tail
        # until the owner's decision O6 (2026-11-11): nothing read it, it was
        # a tenth of the run's row writes, and its failure skipped the
        # validation of Silver and Gold. The table keeps its last contents and
        # the journal's `profile_rows` is written NULL.
        failure_rows = {SILVER_TABLE: SILVER_TABLE, GOLD_TABLE: GOLD_TABLE,
                        "validation": derivation.RUNS_TABLE}

        if not await _acquire_within(PG_LAYER_LOCK, DERIVE_LOCK_WAIT_S):
            # Not a failure: nothing was read, nothing journalled, and the
            # signal stays owed for the next tick. Returned under the heavy
            # lock's `async with`, which releases it (L2-11).
            logger.warning(
                "Postgres derivation skipped: PG_LAYER_LOCK was not free within "
                "%ss (the ClickHouse ship or read-back holds it); the rebuild "
                "stays owed", DERIVE_LOCK_WAIT_S)
            return {"skipped": True, "reason": "layer_lock_busy", "trigger": trigger}

        started = datetime.now(timezone.utc)
        counts: Dict[str, Optional[int]] = {}
        stage = "signal"
        seen: Optional[int] = None
        BackgroundScheduler._pg_derive_ran = True
        BackgroundScheduler._pg_derive_started = started
        try:
            try:
                async with pool.acquire() as conn:
                    seen, _built, _at = await derivation.read_owed(conn)
                stage = SILVER_TABLE
                counts["silver_rows"] = (await rebuild_silver(pool))["rows"]
                stage = GOLD_TABLE
                gold = await rebuild_gold(pool)
                counts["gold_rows"], counts["gold_cells"] = gold["rows"], gold["cells"]
                stage = "validation"
                async with pool.acquire() as conn:
                    validation = await derivation.validate(conn)
                    await derivation.complete(conn, seen)
                    # Only a validated rebuild covers a dropped mark: one that
                    # failed validation may not say what bronze holds, and the
                    # count is the only trace the loss left. An errored rebuild
                    # never reaches this line. `pg_derivation.heal_dropped_marks`
                    # says why `started` is the right bound.
                    if validation["passed"]:
                        await derivation.heal_dropped_marks(conn, started)
                    await derivation.record_run(
                        conn, trigger=trigger, started_at=started,
                        ended_at=datetime.now(timezone.utc), requested_seen=seen,
                        counts=counts, validation_passed=validation["passed"],
                        validation=validation,
                    )
                    await derivation.clear_tail_failures(conn)
            finally:
                PG_LAYER_LOCK.release()
        except Exception as e:
            logger.error("Postgres derivation failed at %s: %s", stage, e, exc_info=True)
            if stage in failure_rows:
                await _record_failure(failure_rows[stage], f"{type(e).__name__}: {e}")
            try:
                async with pool.acquire() as conn:
                    await derivation.record_run(
                        conn, trigger=trigger, started_at=started,
                        ended_at=datetime.now(timezone.utc), requested_seen=seen,
                        counts=counts, error=f"{stage}: {type(e).__name__}: {e}",
                    )
            except Exception as journal_error:  # noqa: BLE001 — already logged above
                logger.error("Postgres derivation journal unwritable: %s", journal_error)
            await self._pg_derivation_alert(
                f"Postgres derivation: failed at {html.escape(stage)} — {type(e).__name__}\n"
                "→ The rebuild stays owed; check the web log, then POST /api/warehouse/refresh",
                key="warehouse_pg:derive_failed",
            )
            return {"status": "error", "stage": stage, "error": str(e), "trigger": trigger}

        await self._pg_derivation_verdict(validation)
        result = {"status": "success", "trigger": trigger, "requested_seen": seen,
                  **counts, "validation_passed": validation["passed"]}
        logger.info("Postgres derivation complete: %s", result)
        return result

    async def _pg_derivation_verdict(self, validation: Mapping[str, Any],
                                     standing: Sequence[str] = ()) -> None:
        """The pages a completed derivation's validation document owes, and
        every other of the group resolved but those `standing`, which this run
        says nothing about. One text whoever derived: a run made here hands
        its own document, and `core/rust_derive_live.py` the journal's, once
        the Rust worker runs the job."""
        import html

        still: List[str] = list(standing)
        if not validation["passed"]:
            still.append("warehouse_pg:validation_failed")
            failed = [k for k in ("row_count_match", "checksum_match", "cells_match",
                                  "rollup_match") if not validation[k]]
            await self._pg_derivation_alert(
                f"Postgres derivation: validation failed ({', '.join(failed)})\n"
                f"missing cells {validation['missing_cells']}, extra {validation['extra_cells']}, "
                f"roll-up mismatches {validation['rollup_mismatch_cells']}\n"
                "→ Read meta.derivation_runs.validation for the last run",
                key="warehouse_pg:validation_failed",
            )
        if not validation["partition_exhaustive"]:
            still.append("warehouse_pg:sales_type_partition")
            detail = ", ".join(
                f"{html.escape(str(u['sales_type'] or 'NULL'))}=₴{u['revenue']:,.2f}"
                for u in validation["unknown_sales_types"]) or "Gold is short of Silver"
            await self._pg_derivation_alert(
                f"Postgres Gold: revenue in an unknown sales_type — {detail}\n"
                "→ A type outside the known set; check the managers",
                key="warehouse_pg:sales_type_partition",
            )
        try:
            from core.alerting import resolve_group

            await resolve_group("warehouse_pg", still_firing=still)
        except Exception as e:  # noqa: BLE001
            logger.warning("warehouse_pg resolve failed: %s", e)

    @staticmethod
    async def _pg_derivation_alert(message: str, *, key: str) -> None:
        try:
            from core.alerting import raise_alert

            await raise_alert(message, conditions=[key], bucket=key,
                              group="warehouse_pg")
        except Exception as e:  # noqa: BLE001 — an alert must not break the job
            logger.warning("warehouse_pg alert failed (%s): %s", key, e)

    # ─── Data Quality framework (Layer 1 + 2) ─────────────────────────────────

    async def _resolve_dq_layer(
        self, layer: str, issues, error_message: "Optional[str]",
        unverified: "Sequence[str]" = (),
        discrepancies: "Sequence[Any]" = (),
    ) -> None:
        """Announce the layer's cleared page-conditions after a run.

        Only after a run that actually produced a verdict: a failed run
        proves nothing — the condition is unknown, not cleared, and calling
        this on error would announce recoveries nobody verified. Checks
        still present at CRITICAL stay firing; a check that dropped to WARN
        cleared as a *page* condition — the digest still carries it, which
        is the page/digest lane split the charter draws.

        `unverified` are conditions a check in this run could not re-examine —
        it raised, or said it was not watching. They are held as still firing:
        unknown, not cleared, for the same reason a failed run resolves nothing.
        Everything the run did verify still resolves.

        `discrepancies` are a reconciliation arm's: each CRITICAL class still
        found holds its `recon_*` condition (`discrepancy_conditions`).
        """
        if error_message:
            return
        try:
            from core.data_quality import Severity
            from core.alerting import resolve_group

            still = [
                i.check_name for i in issues
                if i.severity == Severity.CRITICAL
            ] + list(unverified) + discrepancy_conditions(layer, discrepancies)
            await resolve_group(f"dq:{layer}", still_firing=still)
        except Exception as e:
            logger.warning(f"DQ resolve for {layer} failed: {e}")

    async def _send_dq_alert_throttled(
        self, layer: str, message: str, key: Optional[str] = None,
        conditions: "Sequence[str]" = (),
        evidence: Optional[dict] = None,
    ) -> bool:
        """Send a Data Quality alert through the Gate.

        The dedup bucket is still the fingerprint (`key`) — per problem, not
        per layer, so a second unrelated CRITICAL in the same layer is not
        swallowed by the first one's cooldown. `conditions` are the canonical
        check names involved, which is what gives the Gate its standing/event
        judgement and, from step 03 on, the ledger its series.

        The private 24h dict this method used to keep is gone: the Gate's
        standing cooldown *is* daily, it pays for the slot only on delivery,
        and it is one policy instead of a sixth.

        Returns True if the alert reached at least one admin.
        """
        bucket = key or layer
        try:
            from core.alerting import raise_alert

            # `dq_recheck` on the layer that raised this. Half the diagnoses
            # this system has produced end in "wait for the next run and see
            # whether the same ids come back", and the next run is hours away.
            # `buttons_for` drops it silently where the layer is not one the
            # action declares; both reconciliation layers are declared since
            # L4-07, and re-run the 05:30 job.
            return await raise_alert(
                message, conditions=list(conditions), bucket=bucket,
                group=f"dq:{layer}", evidence=evidence,
                actions=("dq_recheck",), subject=layer,
            ) > 0
        except Exception as e:
            logger.warning(f"DQ alert send failed ({bucket}): {e}")
            return False

    async def _run_dq_integrity(self) -> Dict[str, Any]:
        """Layer-1 integrity scan. Postgres reads only, no external I/O.

        Since step 14's S14-14 it opens no DuckDB connection at all: the
        freshness and snapshot-continuity checks judge facts read from
        Postgres here, the Postgres twins (`core/pg_warehouse_dq.py`) are the
        checks of Silver, Gold, UTM and the order tables, and the chain
        invariants watch the tables the chains write. Until then a DuckDB
        scan ran first — under `KS_DUCKDB=off`, production's since
        2026-10-16, over a connection that refused, with every check that
        would have reached for the file stood down."""
        from datetime import datetime, timedelta, timezone
        from core.data_quality import (
            Severity,
            alert_fingerprint,
            evidence_for_agent,
            check_internal_integrity,
            format_alert_message,
            machine_attempts_note,
            overall_severity,
        )

        with correlation_context():
            started_at = datetime.now(timezone.utc)
            logger.info("DQ Layer-1 integrity scan starting")

            error_message = None
            issues = []

            # The continuity check over `inventory_sku_history` runs inside a
            # sync function, so this reads its facts and hands them over. A
            # read that fails leaves the calendar None, and the check then
            # says out loud that it is not watching rather than reporting
            # gaps it cannot see.
            inventory_calendar = None
            try:
                from core.data_quality import INVENTORY_CONTINUITY_WINDOW_DAYS
                from core.pg_inventory_write import read_snapshot_calendar

                floor = (datetime.now().astimezone().date()
                         - timedelta(days=INVENTORY_CONTINUITY_WINDOW_DAYS))
                inventory_calendar = await read_snapshot_calendar(floor)
            except Exception as e:
                logger.error(
                    "inventory snapshot calendar unreadable, continuity check "
                    "will report itself unwatched: %s", e)

            # Same reason for the sync watermarks a chain took with it: the
            # freshness check is sync, `meta.chain_watermarks` is not. With
            # them, when each row was last written: `last_sync_orders` holds
            # KeyCRM's clock and stands still every quiet night, so the check
            # judges the order step by its own stamp (JUDGED_BY_LAST_WRITE).
            chain_watermarks = None
            chain_stamps = None
            try:
                from core.write_chains import sync_keys
                moved_keys = sync_keys()
                if moved_keys:
                    from core.pg_chain_watermarks import read_values_and_stamps
                    chain_watermarks, chain_stamps = await read_values_and_stamps(
                        moved_keys)
            except Exception as e:
                logger.error(
                    "chain watermarks unreadable, freshness check will report "
                    "the moved syncs unwatched: %s", e)

            # DuckDB's own `sync_metadata` rows — the inherited stamps and the
            # bootstrap gate — are read as Postgres last copied them, for the
            # same reason (stage 5, PR-5; under every mode since step 14's
            # S14-14). A read that fails leaves them None, and the check names
            # what it then cannot judge rather than reading the file.
            frozen_sync_rows = None
            try:
                from core.pg_frozen_metadata import frozen_sync_rows as read_copy
                frozen_sync_rows = await read_copy()
            except Exception as e:
                logger.error(
                    "app.sync_metadata unreadable, freshness check will "
                    "report what it rests on unwatched: %s", e)

            raised_checks: list = []
            try:
                issues = check_internal_integrity(
                    inventory_calendar=inventory_calendar,
                    chain_watermarks=chain_watermarks,
                    chain_stamps=chain_stamps,
                    frozen_sync_rows=frozen_sync_rows,
                    raised_out=raised_checks)
            except Exception as e:
                error_message = f"{type(e).__name__}: {e}"
                logger.exception("DQ integrity scan raised")

            # The Postgres twins (chain 2 step 8a, `core/pg_warehouse_dq.py`
            # has the design): the checks of Silver, Gold, UTM and the order
            # tables. Their facts are read here and judged purely, after the
            # checks above whatever they did, so a fault there cannot discard
            # a Postgres finding. Step 8b's recompute of Silver from bronze
            # (`pg_silver_row_values`), DN-14's reading of the derivation
            # journal (`pg_signal_missed`) and DN-23's landing twins are
            # groups in the same read and budget. Until step 14's S14-14 they
            # ran beside the DuckDB checks they replaced, compared with them
            # while those looked, and recorded both engines' numbers in an
            # INFO pairing row each run.
            from core import pg_warehouse_dq

            pg_held: list = []
            try:
                pg_facts = await pg_warehouse_dq.read_facts()
            except Exception as e:  # noqa: BLE001 — it promises not to; if it does, it is blindness
                logger.exception("Postgres twins' read raised")
                pg_facts = pg_warehouse_dq.Facts.blind(f"{type(e).__name__}: {e}")
            pg_issues = pg_warehouse_dq.check_pg_warehouse(pg_facts, held_out=pg_held)

            # The standing watch on the tables a write chain has taken to
            # Postgres (DN-07), here beside the twins and for their reason:
            # they are read and judged after the checks above whatever those
            # did — never inside `check_internal_integrity`, where a fault
            # would discard every one of them and hold back the page. No flag: every
            # chain is watched (since step 14's S14-11; until then who was
            # watched was `chain_modes()`'s answer). Neither call raises; a failure comes back as
            # `chain_invariants_unwatched`, which holds every condition. The
            # `except` is for that promise being broken, not the failure it
            # handles.
            from core import pg_chain_invariants

            try:
                chain_facts = await pg_chain_invariants.read_facts()
            except Exception as e:  # noqa: BLE001 — it promises not to; if it does, it is blindness
                logger.exception("chain invariants' read raised")
                chain_facts = pg_chain_invariants.Facts.blind(
                    (), f"{type(e).__name__}: {e}")
            chain_issues = pg_chain_invariants.judge(chain_facts)
            chain_unverified = pg_chain_invariants.unverified_conditions(chain_issues)

            # The analysts' captures (revision 0036): their stamps, judged
            # here beside the chains' invariants and for their reason. WARN
            # at most — owner decision D8 (b): digested, never a page — so
            # nothing below pages on them nor builds a page with them, and a
            # blind read or the switch off holds them through its finding's
            # `unverified`.
            from core import analytics_captures

            try:
                capture_facts = await analytics_captures.read_facts()
            except Exception as e:  # noqa: BLE001 — it promises not to; if it does, it is blindness
                logger.exception("capture stamps' read raised")
                capture_facts = analytics_captures.Facts(
                    unwatched=f"{type(e).__name__}: {e}")
            capture_issues = analytics_captures.judge(capture_facts)
            # The Rust pilot's watch (core/rust_api_watch.py): WARN at most, a
            # line in the 09:00 digest and never a page (the owner's decision
            # of 2026-11-25). It asks nothing where KS_RUST_API_URL is unset,
            # and never raises: a pilot that does not answer is its finding.
            from core import rust_api_watch

            rust_issues = rust_api_watch.judge(await rust_api_watch.read_facts())
            # The batches handed to the Rust worker (core/k2_watch.py): one
            # that waits, one refused, a journal nobody trimmed. WARN, the
            # digest's: the hand-over raises its own alert, and this finds what
            # no step has come back to say. Never raises.
            from core import k2_watch

            k2_issues = k2_watch.judge(await k2_watch.read_facts())
            issues = (issues + pg_issues + chain_issues + capture_issues + rust_issues
                      + k2_issues)

            # A run in which the twins and the chain invariants could look at
            # nothing is journalled failed (O10 (a), 2026-11-11), the way the
            # ClickHouse arm journals a run that compared nothing: as a
            # success it moved the layer's age, and the canary's 12 h on
            # `integrity` could never fire however long Postgres stayed
            # unreadable to them. Judged from the run's own findings; one twin
            # or one chain part seeing anything keeps the run a success. Only
            # the journal (and the job's result) carry it: the scan above did
            # look, so its CRITICALs still page and its verified conditions
            # still resolve, as before.
            journal_error = error_message or blind_integrity_run(
                pg_issues, chain_facts, chain_issues)

            ended_at = datetime.now(timezone.utc)
            window_day = ended_at.date()

            # Persist in a separate transaction (uses store wrapper).
            run_id = None
            try:
                run_id = await dq_journal.journal_run(
                    started_at=started_at, ended_at=ended_at,
                    as_of=ended_at,
                    window_start=window_day, window_end=window_day,
                    layer="integrity",
                    issues=issues, discrepancies=[],
                    error_message=journal_error,
                )
            except Exception as e:
                logger.exception(f"DQ integrity persist failed: {e}")

            sev = overall_severity(issues, [])
            # A failed scan above leaves `issues` holding only the twins' and
            # the chain invariants' findings, and a CRITICAL among them still
            # pages: they did look, and their verdict does not depend on it.
            pg_critical = any(i.severity == Severity.CRITICAL for i in pg_issues)
            chain_critical = any(i.severity == Severity.CRITICAL for i in chain_issues)
            # The page is built without the captures' findings (D8 (b): they
            # are journalled and digested, never paged). Riding along they
            # would enter its bullets and its Gate bucket, and a capture
            # stamping between two runs would deliver a standing CRITICAL
            # again as a new incident.
            # The Rust pilot's watch and the worker's are digested, never
            # paged, for the same reason.
            paged = [i for i in issues if not analytics_captures.is_capture_finding(i)
                     and not rust_api_watch.is_watch_finding(i)
                     and not k2_watch.is_watch_finding(i)]
            if sev == Severity.CRITICAL and (
                    not error_message or pg_critical or chain_critical):
                msg = format_alert_message(
                    "integrity", sev, paged, [],
                    machine_note=machine_attempts_note(),
                )
                await self._send_dq_alert_throttled(
                    "integrity", msg,
                    alert_fingerprint("integrity", sev, paged, []),
                    conditions=[i.check_name for i in paged
                                if i.severity == Severity.CRITICAL],
                    evidence=evidence_for_agent("integrity", paged, run_id=run_id),
                )
            from core.data_quality import unverified_conditions

            pg_unverified = pg_warehouse_dq.unverified_pg_conditions(pg_held)
            await self._resolve_dq_layer(
                "integrity", issues, error_message,
                unverified=(unverified_conditions(raised_checks, issues)
                            + pg_unverified + chain_unverified))
            if error_message:
                # The scan above failed, so its conditions stay unknown — but
                # the twins did look, and a pg_* page they now see clear must
                # not wait for it to recover before it is announced.
                try:
                    from core.alerting import resolve_group

                    await resolve_group(
                        "dq:integrity",
                        still_firing=[i.check_name for i in pg_issues
                                      if i.severity == Severity.CRITICAL] + pg_unverified,
                        only_prefix="pg_")
                except Exception as e:  # noqa: BLE001
                    logger.warning(f"DQ resolve for the Postgres twins failed: {e}")
            if error_message and chain_facts.watched:
                # The same for the chain invariants, whenever a chain is watched
                # — they looked, whatever the scan above did. A blind read holds
                # every condition through `chain_unverified`, so this can only
                # clear what was re-examined. With no chain watched, nothing
                # looked this run, and a leftover page clears on the next run
                # whose scan above finishes.
                try:
                    from core.alerting import resolve_group

                    await resolve_group(
                        "dq:integrity",
                        still_firing=[i.check_name for i in chain_issues
                                      if i.severity == Severity.CRITICAL]
                        + chain_unverified,
                        only_prefix=pg_chain_invariants.PREFIX)
                except Exception as e:  # noqa: BLE001
                    logger.warning(f"DQ resolve for the chain invariants failed: {e}")

            result = {
                "run_id": run_id,
                "issues_count": len(issues),
                "severity": sev.value,
                "duration_ms": int((ended_at - started_at).total_seconds() * 1000),
                "error": journal_error,
            }
            logger.info("DQ Layer-1 integrity scan complete", extra=result)
            return result

    async def _under_ch_sync_lease(self, reconcile) -> List[Any]:
        """`reconcile()` — `ch_silver.reconcile_clickhouse` — holding
        `ch_sync`'s lease, so that its ship never interleaves with a `ch_sync`
        run in another process: two EXCHANGEs crossing can swap an empty
        staging table into place under a fresh watermark (`core/pg_silver.py`,
        `PG_LAYER_LOCK`, which sees this process only).

        And `pg_warehouse_derive`'s, for the same reason: it reads Postgres'
        Silver, ships it, and only then reads Postgres' Gold, so a derivation
        committing in between, in the Rust worker, would set ClickHouse's
        Gold of one Silver against Postgres' of the next — a CRITICAL about
        two engines that agree.

        Taken whoever the switch names (`claim_job_lease`), and tried
        `CH_SYNC_LEASE_ATTEMPTS` times `CH_SYNC_LEASE_RETRY_S` apart. A lease
        still held after the last try ships and compares nothing and files
        `gold_values_unwatched` naming the holder, which holds the comparison's
        conditions as they were. With nothing switched, both jobs run in this
        process, whose session holds the leases re-entrantly, so the first try
        always succeeds and the run is the one it was before the leases.
        """
        leases: List[job_lease.Lease] = []
        try:
            for job_id in ("ch_sync", "pg_warehouse_derive"):
                lease = await self._lease_in_a_few_tries(job_id)
                if isinstance(lease, job_lease.NotRunHere):
                    return [self._gold_not_compared(lease)]
                leases.append(lease)
            return await reconcile()
        finally:
            for lease in reversed(leases):
                await lease.release()

    async def _lease_in_a_few_tries(
            self, job_id: str) -> "job_lease.Lease | job_lease.NotRunHere":
        """`job_id`'s lease, or the last refusal."""
        held: Optional[job_lease.NotRunHere] = None
        for attempt in range(1, CH_SYNC_LEASE_ATTEMPTS + 1):
            try:
                return await self.claim_job_lease(job_id)
            except job_lease.RunsElsewhere as exc:
                held = exc.decision
                logger.info(
                    "ClickHouse comparison: %s's lease is held by pid %s "
                    "(%s), try %d of %d", job_id, held.detail.get("holder_pid"),
                    held.detail.get("holder_application"), attempt,
                    CH_SYNC_LEASE_ATTEMPTS)
                if attempt < CH_SYNC_LEASE_ATTEMPTS:
                    await asyncio.sleep(CH_SYNC_LEASE_RETRY_S)
        assert held is not None   # every try but a successful one set it
        return held

    @staticmethod
    def _gold_not_compared(held: job_lease.NotRunHere) -> Any:
        from core.ch_silver import gold_values_unwatched

        return gold_values_unwatched(
            f"{held.job_id} held its lease through {CH_SYNC_LEASE_ATTEMPTS} tries "
            f"over {(CH_SYNC_LEASE_ATTEMPTS - 1) * CH_SYNC_LEASE_RETRY_S} s "
            f"(pid {held.detail.get('holder_pid')}, "
            f"{held.detail.get('holder_application') or 'no application_name'}), "
            f"so nothing was shipped or compared")

    async def _run_dq_mirror_landing(self) -> Dict[str, Any]:
        """The `mirror_landing` layer: the Postgres-alone completeness and
        liveness checks and ClickHouse against Postgres
        (`core/mirror_reconciliation.py`'s docstring). Until step 14's S14-12
        it was Reconciliation A, Postgres against DuckDB, and the closing
        criterion of step 05.

        Its own layer with its own age rather than riding along with the
        integrity scan — one layer covering two jobs would make a stale check
        invisible behind a fresh integrity one.

        07:30 Kyiv: after the 07:00 integrity scan, before the 09:00 digest, so
        the morning's message carries the same morning's verdict. Nowhere near
        05:00–05:05, which the Sunday host cron takes away.

        Skips when there is no Postgres configured at all. That is a developer's
        machine, and persisting a failed run every morning there would teach
        the layer ages (`dq_journal.last_success_ages_pg`) that the layer is
        broken rather than absent.
        """
        from datetime import datetime, timezone
        from core.data_quality import (
            Severity,
            alert_fingerprint,
            evidence_for_agent,
            format_alert_message,
            machine_attempts_note,
            overall_severity,
        )
        from core.mirror_reconciliation import (
            MIRROR_LAYER,
            configured,
            pg_gold_internal_check,
            reconcile_buyer_completeness,
            reconcile_order_utm_completeness,
            reconcile_order_versions,
        )

        with correlation_context():
            if not configured():
                logger.info("Mirror reconciliation skipped: KS_PG_DSN is not set")
                return {"skipped": "KS_PG_DSN is not set"}

            started_at = datetime.now(timezone.utc)
            logger.info("Mirror reconciliation starting")

            error_message = None
            issues = []
            # Each check in its own try, and why that is not a second layer.
            #
            # This used to be one try around all fifteen, so an exception in
            # any check skipped every check after it — including the five
            # irreplaceable tables, the bot's state and the order archive —
            # and the alert gate below then withheld the page for any CRITICAL
            # already found above it. One flaky round-trip silenced fourteen
            # verdicts. The ClickHouse comment below already states the rule
            # for one store ("an optional store being down must not silence
            # the comparisons of the mandatory ones"); this applies it to all.
            #
            # What deliberately does NOT change: the run is still ONE verdict
            # with ONE age. If any check raised, `error_message` is set — naming
            # every one, not only the first — so the run still counts as failed
            # for the run-age watchdog, the digest's delta and alert resolution.
            # A check that fails every day still goes stale for the canary. The
            # only change is that the checks that did complete are no longer
            # thrown away, and a CRITICAL among them still pages.
            raised: list = []
            # Every check this run asked, verdict or raise, in order — so that
            # what ran can be read off the run itself: absent findings cannot
            # say whether a check ran. The step-13 rehearsal judged P5 on this
            # list, until S14-03 deleted it.
            checks_run: list = []

            async def check(name, run) -> bool:
                """Run one check; True when it returned a verdict."""
                nonlocal issues
                checks_run.append(name)
                try:
                    found = await run()
                except Exception as exc:  # noqa: BLE001 — recorded and named
                    raised.append(f"{name}: {type(exc).__name__}: {exc}")
                    logger.exception("Mirror reconciliation check %s raised", name)
                    return False
                issues += found
                return True

            # Whether ClickHouse re-aggregated Gold this run (OD-08). The
            # comparison files `gold_values_unwatched` itself for every cause
            # it can return from; a raise, or a job that never reached it,
            # leaves it nothing to return, so those two are filed below.
            gold_compared = False
            # And whether the archive's buckets were counted: a run that did
            # not count them cannot clear `ch_history_buckets` either.
            history_compared = False

            try:
                # Until step 14's S14-12 the job opened with Reconciliation A —
                # Postgres against DuckDB: the landing mirror, the orders by
                # fingerprint, Silver, the UTM verdicts and Gold (those three
                # standing down since step 13), the order-level expenses, the
                # replicated operational tables with the latch's two copies
                # (`chain_latch_disagrees`, which the integrity layer's chain
                # invariants judge since), the buyers, the SMS tables and the
                # dashboard's users. Every chain writes Postgres since S14-00,
                # so there was no second copy left to compare.
                #
                # Whether every order the UTM parser reads has a current
                # verdict (DN-16). Postgres alone. Report-only, like the rest
                # of the layer.
                await check(
                    "reconcile_order_utm_completeness",
                    lambda: reconcile_order_utm_completeness(),
                )
                # Gold's two grains against each other (DN-28): Postgres
                # alone, asked on every run since `reconcile_gold` went.
                await check("pg_gold_internal_check", lambda: pg_gold_internal_check())
                # `reconcile_bot_state`, `data/bot.db` against its copy in
                # `app.*`, ran here until 2026-11-19: it stood down under
                # `KS_BOT_STORE=postgres`, and went with the copy.
                # And the archive, which is none of the above: it has no
                # counterpart to be compared against, so this asks whether it
                # is still being written rather than whether it agrees with
                # anything. Same layer as the rest for the same reason — one
                # call, one age, and a fourth layer would invent one.
                await check("reconcile_order_versions", lambda: reconcile_order_versions())
                # And whether every landed buyer has a verdict and every buyer
                # an order names exists — Postgres alone (chain 4 PR-1 step 4).
                await check("reconcile_buyer_completeness",
                            lambda: reconcile_buyer_completeness())
                # `reconcile_customer_profile` rebuilt the витрина and checked
                # it here until the owner's decision O6 (2026-11-11) stopped
                # both; its `customer_profile_mismatch` is never reused.
                # And the third engine — steps 5–6. Silver round-trips, then
                # the two engines' independent Gold aggregations are set
                # against each other («сверка навсегда»), then the archive's
                # buckets. An unreachable ClickHouse is a WARN finding rather
                # than an exception — one store being down must not silence
                # the comparisons of the others. And never silent: without
                # KS_CH_URL, or on any run that did not compare, the Gold half
                # files `gold_values_unwatched`, CRITICAL: it is the only
                # independent check of Gold (OD-08 (a)). The archive half
                # still stands down without KS_CH_URL.
                from core.ch_history import reconcile_ch_history
                from core.ch_silver import reconcile_clickhouse
                # Under `ch_sync`'s lease, whoever the switch names: its ship
                # writes `ch_sync`'s tables (`_under_ch_sync_lease`).
                gold_compared = await check(
                    "reconcile_clickhouse",
                    lambda: self._under_ch_sync_lease(reconcile_clickhouse))
                history_compared = await check(
                    "reconcile_ch_history", lambda: reconcile_ch_history())
            except Exception as e:
                # Only the imports between the checks can land here now.
                raised.append(f"setup: {type(e).__name__}: {e}")
                logger.exception("Mirror reconciliation raised outside a check")
            if not gold_compared:
                try:
                    from core.ch_silver import gold_values_unwatched

                    cause = next(
                        (r for r in raised if r.startswith("reconcile_clickhouse:")),
                        None)
                    issues.append(gold_values_unwatched(
                        f"the comparison raised — {cause}" if cause else
                        "the job never reached the comparison — "
                        + (" | ".join(raised) or "no cause recorded")))
                except Exception:  # noqa: BLE001 — the run still persists
                    logger.exception("Mirror reconciliation: could not file "
                                     "gold_values_unwatched")
            if raised:
                error_message = f"{len(raised)} check(s) raised — " + " | ".join(raised)

            ended_at = datetime.now(timezone.utc)
            window_day = ended_at.date()

            run_id = None
            try:
                run_id = await dq_journal.journal_run(
                    started_at=started_at, ended_at=ended_at,
                    as_of=ended_at,
                    window_start=window_day, window_end=window_day,
                    layer=MIRROR_LAYER,
                    issues=issues, discrepancies=[],
                    error_message=error_message,
                )
            except Exception as e:
                logger.exception(f"Mirror reconciliation persist failed: {e}")

            sev = overall_severity(issues, [])
            # A CRITICAL from a check that completed is a verdict, whatever any
            # other check did; withholding it because an unrelated check raised
            # is how one flaky round-trip used to silence a lost row. The four
            # other DQ jobs keep `and not error_message`: each produces a single
            # verdict, so for them an exception really does mean there is none.
            # Resolution below stays gated: a run with an unverified check
            # cannot announce that anything recovered.
            if sev == Severity.CRITICAL:
                msg = format_alert_message(
                    MIRROR_LAYER, sev, issues, [],
                    machine_note=machine_attempts_note(),
                )
                await self._send_dq_alert_throttled(
                    MIRROR_LAYER, msg,
                    alert_fingerprint(MIRROR_LAYER, sev, issues, []),
                    conditions=[i.check_name for i in issues
                                if i.severity == Severity.CRITICAL],
                    evidence=evidence_for_agent(MIRROR_LAYER, issues, run_id=run_id),
                )
            # A run marked the delivered pages the comparisons step 13
            # retired were still reporting while they ran; none has run since
            # step 13, step 14's S14-12 deleted them, and S14-15 the marking
            # (`warehouse_cutover`, `AlertGate.mark_delivered`). The marks
            # already on `data/alert-gate-*.json` entries stay: the Gate keeps
            # every entry's keys when it rewrites the file.
            # A run in which ClickHouse did not compare cannot announce what
            # only that comparison re-examines as resolved (OD-08) — the Gold
            # half's or the archive's.
            try:
                from core.ch_history import history_unverified_conditions
                from core.ch_silver import gold_unverified_conditions

                unverified = gold_unverified_conditions(issues) + \
                    history_unverified_conditions(issues, compared=history_compared)
            except Exception:  # noqa: BLE001 — then nothing is announced
                logger.exception("Mirror reconciliation: unverified set unknown")
                unverified = None
            if unverified is not None:
                await self._resolve_dq_layer(
                    MIRROR_LAYER, issues, error_message, unverified=unverified)

            result = {
                "run_id": run_id,
                "issues_count": len(issues),
                "severity": sev.value,
                "duration_ms": int((ended_at - started_at).total_seconds() * 1000),
                "error": error_message,
                # Name the findings, or the severity is a dead end: the audit
                # hit a WARN verdict here and had no way to learn WHICH checks
                # fired — the issue rows live in DuckDB (one process, no
                # outside reader), /api/jobs and the DQ health detail sit
                # behind a session, and the digest goes to Telegram. Check
                # name, table and count only — no descriptions, no sample ids.
                "findings": [
                    f"{i.severity.value}:{i.check_name}:{i.table_name}:{i.count}"
                    for i in issues
                    if i.severity is not Severity.INFO
                ][:10],
                # Names only, as above; on the completion line, which is the
                # one record of this run a reader outside the process has.
                "checks_run": list(checks_run),
            }
            logger.info("Mirror reconciliation complete", extra=result)
            return result

    # ─── Disk capacity watchdog ───────────────────────────────────────────────

    # The disk watchdog's private cooldown is gone (29.08): the Gate keys per
    # condition — so a WARN cannot mute the escalation to CRITICAL — and its
    # standing policy is the daily reminder this 24h float was approximating.
    _DISK_ALERT_COOLDOWN_S = 86400  # 24h

    async def _run_alert_actions(self) -> Dict[str, Any]:
        """Drain the buttons an admin tapped. Runs in web; the tap arrived at
        the bot.

        Rule 5 of the charter is intact: nothing here decides to act. Every row
        this reads exists because a person read a diagnosis and chose, and the
        row records who. What this adds is the hands, not the judgement.

        Failures are recorded rather than raised: a request that cannot run has
        an outcome too, and an executor that dies on one would leave every
        later tap queued behind it.
        """
        import json as _json

        from core.alert_actions import complete, job_for, pending
        from core.pg import get_pool
        from core.telegram_alerts import instance_name

        if not os.getenv("KS_PG_DSN", "").strip():
            return {"skipped": "no KS_PG_DSN"}

        done: List[Dict[str, Any]] = []
        pool = await get_pool()
        async with pool.acquire() as conn:
            queued = await pending(conn)

        for row in queued:
            ctx = row.get("context") or {}
            if isinstance(ctx, str):
                ctx = _json.loads(ctx)
            action, subject = ctx.get("action", ""), ctx.get("subject", "")
            job_id = job_for(action, subject)
            ok, detail = False, ""

            if job_id is None:
                # The action was retired, or the row predates it. Recorded as
                # an outcome anyway, so it leaves the queue instead of being
                # retried every minute forever.
                detail = f"{action}/{subject}: no job answers this any more"
            else:
                try:
                    await self.trigger_job(job_id)
                    ok, detail = True, f"{job_id} ran"
                except Exception as exc:
                    detail = f"{job_id} failed: {type(exc).__name__}: {exc}"
                    logger.exception("Alert action %s failed", job_id)

            async with pool.acquire() as conn:
                await complete(
                    conn, request_id=row["id"],
                    condition_key=row["condition_key"],
                    instance=instance_name(), ok=ok, detail=detail,
                )
            done.append({"id": row["id"], "ok": ok, "detail": detail})

            try:
                from bot.main import send_admin_message

                icon = "✅" if ok else "🚨"
                await send_admin_message(
                    f"{icon} <b>{subject}: перепроверено по запросу</b>\n"
                    f"{detail}\n"
                    "→ смотри слой в /api/health/data-quality",
                    pre_throttled=True,
                )
            except Exception as exc:
                logger.warning("Could not report an alert action outcome: %s", exc)

        return {"executed": len(done), "results": done}

    async def _run_disk_watchdog(self) -> Dict[str, Any]:
        """Sample disk + DB state, alert on a capacity breach.

        Independent of dq_* jobs: this is about RESOURCES (disk filling),
        not data quality. Co-located in scheduler only because the cadence
        is the same (6h).

        The 24h DB delta is measured and logged but never paged on — see
        the module docstring in core/disk_monitor.py for why the old
        percentage-growth alert was incapable of returning "OK", and what
        has to replace it. Sampling continues regardless: that history is
        what the replacement will be calibrated from.
        """
        from core.disk_monitor import (
            BOOTSTRAP_STEP_GB,
            UNATTRIBUTED,
            evaluate_disk_capacity,
            evaluate_growth,
            evidence_for_growth,
            sample_data_dir,
            sample_disk_state,
        )
        from core import watchdog_samples

        with correlation_context():
            # The DuckDB file itself: its size is the sample's `db_size_mb`,
            # 0 since the final stage deleted it (2026-11-12). It sat in the
            # data directory, `core.paths.DATA_DIR`, where everything below is
            # sampled too. Until step 14's S14-18 the path was the store's
            # `db_path`; the store holds no file since.
            sample = sample_disk_state(str(DATA_DIR / DUCKDB_FILE_NAME))

            # The whole directory, not just the database file. The 27 GB that
            # arrived in August 2026 sat next to analytics.duckdb, so a check
            # that sampled only the file could not see it — and blamed the file.
            #
            # And the whole disk, not just the directory: only ./data and
            # ./logs are mounted here, so the ~11 GB of Docker images, journald
            # and WAL archive that filled the host on 2026-08-30 was in none of
            # the groups above. `disk_used_bytes` turns that into a remainder
            # this job can at least name.
            # `.get`, not `[...]`: a sample without the key predates it, and a
            # watchdog that raises rather than measuring one thing less is a
            # watchdog that is off.
            dir_now = sample_data_dir(
                str(DATA_DIR),
                disk_used_bytes=sample.get("disk_used_bytes"),
            )

            # The insert, its prune and the differencing reads beside them, in
            # one Postgres transaction (chain 10, OD-02 (c)). A Postgres that
            # refuses hands back no history, and capacity is judged anyway.
            reads = await watchdog_samples.disk_tick(sample, dir_now)
            history = reads["history"]
            deleted = reads["deleted"]
            dir_week_ago = reads["dir_week_ago"]
            dir_six_ago = reads["dir_six_ago"]
            remainder = reads["remainder"]

            growth = evaluate_growth(
                current=dir_now, baseline=dir_week_ago,
                remainder_series=remainder,
            )
            if growth is None and dir_week_ago is None:
                # Bootstrap: no week of history yet. A step change is still a
                # step change, and a detector silent for its first seven days is
                # missing exactly when a fresh deploy is most likely to regress.
                # One GB in six hours is a step wherever it lands, so the
                # remainder gets the same bootstrap limits as the directory.
                # No `remainder_series` here on purpose: persistence needs a
                # week-old window to hold anything above, and this branch runs
                # precisely because there is not one yet.
                growth = evaluate_growth(
                    current=dir_now, baseline=dir_six_ago, window_hours=6,
                    warn_gb=BOOTSTRAP_STEP_GB, critical_gb=BOOTSTRAP_STEP_GB * 2,
                    fs_warn_gb=BOOTSTRAP_STEP_GB, fs_critical_gb=BOOTSTRAP_STEP_GB * 2,
                )

            # A heartbeat something outside this process can read. The
            # watchdog spent eleven weeks taking no samples and nothing said
            # so, because a monitor that has stopped and one with nothing to
            # report emit the same silence. No in-process check can close that
            # — it would be the same process attesting to itself — so the
            # attestation is a file, and the reader is host cron.
            try:
                from datetime import timezone as _tz
                health_dir = DATA_DIR / "health"
                health_dir.mkdir(exist_ok=True)
                (health_dir / "watchdog_last_sample").write_text(
                    datetime.now(_tz.utc).isoformat(timespec="seconds")
                )
            except Exception as exc:
                logger.warning(f"Could not write watchdog heartbeat: {exc}")

            db_24h_ago = history["db_size_mb"] if history else None
            growth_mb_24h = (
                round(sample["db_size_mb"] - db_24h_ago, 2)
                if db_24h_ago is not None else None
            )

            alert = evaluate_disk_capacity(
                disk_pct_used=sample["disk_pct_used"],
                disk_free_gb=sample["disk_free_gb"],
                db_size_mb=sample["db_size_mb"],
            )

            # Capacity outranks growth only when it is worse: a filling disk is
            # a deadline, a growing directory is a cause. Reporting the cause
            # first is what the last incident needed and did not get.
            if growth is not None and (
                alert is None or growth.severity.rank() >= alert.severity.rank()
            ):
                from core.disk_monitor import DiskAlert
                alert = DiskAlert(
                    severity=growth.severity,
                    reason=growth.reason + (f" | {alert.reason}" if alert else ""),
                    disk_pct_used=sample["disk_pct_used"],
                    disk_free_gb=sample["disk_free_gb"],
                    db_size_mb=sample["db_size_mb"],
                )

            result = {
                "db_size_mb": sample["db_size_mb"],
                "disk_pct_used": sample["disk_pct_used"],
                "disk_free_gb": sample["disk_free_gb"],
                "db_24h_ago_mb": db_24h_ago,
                "db_growth_mb_24h": growth_mb_24h,
                # The directory, not the disk: `dir_now` now carries the
                # remainder too, and summing it here would report the whole
                # filesystem under a key named for one folder.
                "data_dir_mb": round(
                    sum(b for g, b in dir_now.items() if g != UNATTRIBUTED) / (1024 ** 2)
                ) if dir_now else None,
                "unattributed_mb": round(dir_now[UNATTRIBUTED] / (1024 ** 2))
                if dir_now.get(UNATTRIBUTED) is not None else None,
                "data_dir_growth_gb_168h": growth.total_delta_gb if growth else None,
                "pruned_old_samples": deleted,
                "alert_fired": False,
            }

            if alert is None:
                growth_str = (
                    f"{growth_mb_24h:+,.0f} MB/24h" if growth_mb_24h is not None
                    else "no 24h baseline"
                )
                # info, not debug: a watchdog that only speaks on bad news is
                # indistinguishable from a dead one, and this one has already
                # been on the wrong side of that. Silence must mean something.
                logger.info(
                    f"Disk OK: {sample['disk_pct_used']:.1f}% used, "
                    f"{sample['disk_free_gb']:.1f} GB free, "
                    f"DB={sample['db_size_mb']:,.0f} MB ({growth_str})"
                )
                # A breach that was announced and has cleared says so once
                # (step 04) — silence after an alert used to be
                # indistinguishable from the throttle holding it.
                try:
                    from core.alerting import resolve_group

                    await resolve_group("disk")
                except Exception as e:
                    logger.warning(f"Disk resolve failed: {e}")
                return result

            logger.warning(f"Disk watchdog: {alert.severity.value} — {alert.reason}")

            disk_key = "disk:" + alert.severity.value

            # A step DOWN is news too. The key carries its severity, so a pass
            # that lands at WARN after a CRITICAL would otherwise leave the
            # CRITICAL series firing for as long as the WARN holds — which,
            # since the remainder is judged by persistence, can be days. That
            # is what happened after 2026-09-17: a transient cliff paged at
            # 22:00, the real growth behind it kept the watchdog at WARN, and
            # `disk:CRITICAL` stood in the ledger and every digest tail as a
            # live page about bytes that had gone by 04:00.
            #
            # Only downward. A pass that climbs from WARN to CRITICAL does not
            # announce the WARN "resolved": telling someone a condition cleared
            # at the moment it got worse is the one message here that would be
            # both true and misleading. The WARN clears with the CRITICAL on
            # the next quiet pass, through the branch above.
            #
            # The DQ emitter has done exactly this since step 04
            # (`_resolve_dq_layer`, `still_firing`); disk was the one family
            # that never learned it.
            if alert.severity.value == "WARN":
                try:
                    from core.alerting import resolve_group

                    await resolve_group("disk", still_firing=[disk_key])
                except Exception as e:
                    logger.warning(f"Disk step-down resolve failed: {e}")

            try:
                from core.alerting import raise_alert
                icon = "🚨" if alert.severity.value == "CRITICAL" else "⚠️"
                msg = (
                    f"{icon} <b>Disk: {alert.disk_pct_used:.0f}% used, "
                    f"{alert.disk_free_gb:.0f} GB free</b>\n"
                    f"{alert.reason}\n"
                    # The compaction this once warned off is deleted (S14-18).
                    "→ du -xd1 data; du -sx /var /opt; docker system df"
                )
                # The three-line message names one mover; this carries the
                # whole group table, so the reader can see that everything
                # else held still. Against the baseline the comparison
                # actually used — the bootstrap path differences at 6h, and
                # handing it the 168h one would caption the numbers wrongly.
                baseline = (
                    dir_six_ago
                    if growth is not None and growth.window_hours == 6
                    else dir_week_ago
                )
                delivered = await raise_alert(
                    msg, conditions=[disk_key], bucket=disk_key, group="disk",
                    evidence=evidence_for_growth(
                        current=dir_now, baseline=baseline, sample=sample,
                        window_hours=growth.window_hours if growth else 168,
                    ),
                )
                result["alert_fired"] = delivered > 0
            except Exception as e:
                logger.warning(f"Disk alert send failed: {e}")

            return result

    async def _reconcile_postgres(
        self, kc_orders, kc_rollup, *, window_start, window_end, as_of, inflight_ids,
    ):
        """Compare the Postgres mirror against the KeyCRM snapshot already in hand.

        The owner's closing criterion for step 05 is two things, not one: zero
        differences between the stores, **and** a reconciliation against the
        source. Reconciliation A gives the first. Two copies can agree
        perfectly and both be wrong — that is not a hypothetical here, it is
        the whole reason the warehouse validation cannot see a lie arriving
        from Bronze — so this gives the second.

        **No extra API calls, by construction.** It is handed the orders and
        the rollup the job already fetched once for all its arms (the DuckDB
        arm among them until step 14's S14-12). Doubling KeyCRM
        traffic for a second opinion would be a poor trade at any time and a
        particularly poor one on a job that spent 57 runs out of 84 failing on
        429s.

        Returns what the caller needs to persist, or `None` when there is
        nothing to say — which is not the same as a clean run and is never
        recorded as one.
        """
        from core.data_quality import IntegrityIssue, Severity
        from core.mirror_reconciliation import configured
        from core.reconciliation_io import (
            carries_discounts,
            carries_expenses,
            classify_discount_discrepancies,
            classify_expense_discrepancies,
            left_as_stored,
            postgres_discounts_of,
            postgres_expenses_of,
            postgres_orders_in_window,
            rollup_from_orders,
        )

        if not configured():
            return None

        from core.data_quality import (
            classify_discrepancies,
            classify_order_discrepancies,
        )
        from core.mirror_reconciliation import fetch_watermarks
        from core.pg import get_pool, require_revision
        from core.pg_landing import ORDERS_TABLE

        issues: list = []
        discrepancies: list = []
        error_message = None

        try:
            pool = await get_pool()
            await require_revision()

            # The same gate Reconciliation A uses, and for the same reason: the
            # mirror ships a delta, so before the backfill has carried history
            # across, every order older than the mirror is missing from
            # Postgres and none of it is a discrepancy with KeyCRM.
            watermarks = await fetch_watermarks(pool)
            if (watermarks.get(ORDERS_TABLE) or {}).get("backfilled_at") is None:
                issues.append(IntegrityIssue(
                    check_name="mirror_backfill_pending",
                    table_name=ORDERS_TABLE,
                    severity=Severity.WARN,
                    count=0,
                    description=(
                        "Postgres has not been backfilled, so it cannot be "
                        "reconciled against KeyCRM: every order predating the "
                        "mirror would read as missing from the source's point "
                        "of view. Restore bronze.orders from the nightly "
                        "Postgres dump, which carries backfilled_at with it."
                    ),
                ))
                # Gated, not a verdict: nothing was compared with KeyCRM, so
                # the run is written as one that did not run — the ClickHouse
                # arm's stale gate's form. Written as a success, it reset the
                # layer's age every morning the backfill stayed missing, and
                # the canary never paged a Postgres compared with nothing
                # (L4-05).
                return {
                    "issues": issues, "discrepancies": [],
                    "error": (
                        "mirror_backfill_pending: bronze.orders has no "
                        "backfilled_at, so nothing was compared with KeyCRM — "
                        "read meta.mirror_state 'bronze.orders'"
                    ),
                }

            pg_orders = await postgres_orders_in_window(
                pool, window_start, window_end,
                watermark=as_of, exclude_ids=inflight_ids,
            )
            pg_rollup = rollup_from_orders(pg_orders)
            # `classify_discrepancies` compares money with a tolerance, and on
            # this path that is not politeness — it is required. Measured over
            # 90 days of production: the per-order facts from the two stores
            # are *identical* (`dk == pg` is True), and their rollups still
            # differ, because the two databases return rows in different orders
            # and float addition is not associative. Largest observed gap:
            # 2.1e-09 on a 1,834,807.24 revenue cell. Anyone who "tightens"
            # this to exact equality buys a daily discrepancy of two
            # nanohryvnia.
            discrepancies = classify_discrepancies(pg_rollup, kc_rollup)
            discrepancies += classify_order_discrepancies(pg_orders, kc_orders)
            # Each order's expenses, count and sum, against the same snapshot
            # (owner decision O3 (a)): VALUE_MISMATCH on `n_expenses` and
            # `expense_amount`, WARN, and repaired by id below. Only where
            # KeyCRM's payload carried them, and only orders both sides hold
            # after the watermark's exclusion. Only what chain 3 would store
            # (C-1): an entry it refuses is on neither side.
            pg_expenses = await postgres_expenses_of(
                pool, carries_expenses(kc_orders, pg_orders),
                leave_out=left_as_stored(kc_orders))
            discrepancies += classify_expense_discrepancies(pg_expenses, kc_orders)
            # Each order's discount, the same way (revision 0038):
            # VALUE_MISMATCH on `products_total`, `total_discount` and the
            # lines' discount in money, WARN, exact, and repaired by id below
            # with the expenses. Only the figures KeyCRM's payload carried,
            # and only orders chain 3 writes.
            pg_discounts = await postgres_discounts_of(
                pool, carries_discounts(kc_orders, pg_orders))
            discrepancies += classify_discount_discrepancies(pg_discounts, kc_orders)
            logger.info(
                f"DQ reconciliation (Postgres): pg_cells={len(pg_rollup)} "
                f"kc_cells={len(kc_rollup)} discrepancies={len(discrepancies)}"
            )
        except Exception as e:
            error_message = f"{type(e).__name__}: {e}"
            logger.exception("DQ reconciliation against Postgres raised")

        return {
            "issues": issues,
            "discrepancies": discrepancies,
            "error": error_message,
        }

    async def _persist_postgres_reconciliation(
        self, result, *, started_at, as_of, window_start, window_end,
    ) -> None:
        """Write the Postgres verdict as its own run, and alert on CRITICAL.

        Its own layer rather than extra findings on `reconciliation`: one layer
        covering two comparisons would give them one age between them, and a
        Postgres comparison that stopped running would hide behind a fresh
        DuckDB one. It is also the number that closes step 05, so it deserves
        to be readable on its own.

        **No repair here.** The job repairs after both arms have persisted
        (`_run_dq_reconciliation`, step 3), from this arm's discrepancies
        alone. Until step 14's S14-12 the DuckDB layer was the one that
        re-fetched; the history is in `.claude/CLAUDE.md`.
        """
        from datetime import datetime, timezone
        from core.data_quality import (
            Severity,
            alert_fingerprint,
            evidence_for_agent,
            format_alert_message,
            machine_attempts_note,
            overall_severity,
        )

        layer = "reconciliation_pg"
        issues = result["issues"]
        discrepancies = result["discrepancies"]
        error_message = result["error"]

        # The run's id goes into the alert's evidence, so the agent can read the
        # findings behind it. These two layers once passed `run_id` without ever
        # assigning it: the first CRITICAL raised NameError before the page went
        # out, and the rest of the reconciliation job with it.
        run_id = None
        try:
            run_id = await dq_journal.journal_run(
                started_at=started_at,
                ended_at=datetime.now(timezone.utc),
                as_of=as_of,
                window_start=window_start, window_end=window_end,
                layer=layer,
                issues=issues, discrepancies=discrepancies,
                # Zero, and that is the point: this comparison rides on the
                # fetch the DuckDB one already paid for.
                api_calls_used=0,
                error_message=error_message,
            )
        except Exception as e:
            logger.exception(f"DQ Postgres reconciliation persist failed: {e}")

        sev = overall_severity(issues, discrepancies)
        if sev == Severity.CRITICAL and not error_message:
            msg = format_alert_message(
                layer, sev, issues, discrepancies,
                machine_note=machine_attempts_note(),
            )
            await self._send_dq_alert_throttled(
                layer, msg, alert_fingerprint(layer, sev, issues, discrepancies),
                conditions=[i.check_name for i in issues
                                if i.severity == Severity.CRITICAL]
                + discrepancy_conditions(layer, discrepancies),
                evidence=evidence_for_agent(layer, issues, discrepancies,
                                            run_id=run_id),
            )
        await self._resolve_dq_layer(layer, issues, error_message,
                                     discrepancies=discrepancies)

    async def _reconcile_clickhouse(
        self, kc_orders, *, window_start, window_end, as_of, inflight_ids,
    ):
        """The third arm: ClickHouse's silver against the same KeyCRM snapshot.

        The owner's criterion, applied to the third store: two copies can
        agree perfectly and both be wrong, and until now ClickHouse's honesty
        against the source was only transitive — through Postgres, with a
        two-hour gap between the links. When ClickHouse becomes a reader of
        Gold, this stops being optional; it is built while the snapshot
        machinery is warm.

        **Still no extra API calls** — the fetch happened once, at 05:30, and
        all three verdicts are against the identical snapshot, which is what
        makes them comparable at all.

        Header grain only: silver carries no line items, so the three
        line-level fields are out of scope here — the DuckDB and Postgres
        arms cover them. And the watermark exclusion is computed in Postgres
        bronze (where `updated_at` lives), because ClickHouse's copy has no
        such column and skipping the rule would ghost the ~1,400 orders the
        05:15 status refresh force-rewrites every morning.

        No repair path, more firmly than anywhere: the copy's medicine is its
        own hourly re-ship (ch_sync), which will have run before any human
        reads this verdict.
        """
        from core import ch_common
        from core.data_quality import (
            IntegrityIssue,
            Severity,
            classify_order_discrepancies,
        )
        from core.mirror_reconciliation import configured, fetch_watermarks
        from core.reconciliation_io import (
            CH_HEADER_FIELDS,
            clickhouse_orders_in_window,
            pg_ids_updated_since,
        )

        if not ch_common.configured() or not configured():
            return None

        issues: list = []
        discrepancies: list = []
        error_message = None

        try:
            from core.pg import get_pool

            pool = await get_pool()

            # The gate: a copy that never shipped, or shipped before the
            # snapshot's orders could have reached it, must not be reconciled
            # against the source — the verdict would measure the ship's lag
            # and call it a lie. The copy holds every order KeyCRM last touched
            # before the watermark only if it shipped after the watermark plus
            # Silver's derivation floor (bronze → silver.orders); the inflight
            # exclusion covers the rest. Three hours from now was the gate
            # until L2-03: a copy whose last ship was 2 h 40 min ago passed it
            # and an order updated 2 h 20 min ago was filed MISSING_IN_DK,
            # CRITICAL.
            watermarks = await fetch_watermarks(pool)
            silver_state = watermarks.get("clickhouse.silver_orders") or {}
            last_ok = silver_state.get("last_ok_at")
            from datetime import datetime, timedelta, timezone
            from core.pg_warehouse_dq import floor_seconds

            needed = as_of + timedelta(seconds=floor_seconds())
            stale = last_ok is None or last_ok < needed
            if stale:
                # Gated, not blamed — and not a verdict either. The run
                # compared nothing against KeyCRM, so it is written the way
                # a run that raised is: `error` set, which is what keeps it
                # out of the layer's last-success age, the resolution of its
                # conditions and the digest. Written as a success it reset
                # the age every morning ClickHouse stayed down, so the canary
                # paged a dead ClickHouse at most once and then announced it
                # resolved while it was still down (OD-08 review).
                issues.append(IntegrityIssue(
                    check_name="ch_reconcile_pending",
                    table_name="silver.orders",
                    severity=Severity.WARN,
                    count=0,
                    description=(
                        "ClickHouse silver has not shipped recently enough to "
                        "be reconciled against KeyCRM (last_ok_at="
                        f"{last_ok}, needed after {needed.isoformat()}); "
                        "comparing now would measure the ship's lag and call "
                        "it a lie. The hourly ch_sync is the fix."
                    ),
                ))
                shipped = (
                    "has never shipped" if last_ok is None else
                    "last shipped "
                    f"{(datetime.now(timezone.utc) - last_ok).total_seconds() / 3600:.1f} h ago"
                )
                return {
                    "issues": issues, "discrepancies": [],
                    "error": (
                        f"ch_reconcile_pending: the ClickHouse copy {shipped} "
                        f"(it must have shipped after {needed.isoformat()}, the "
                        f"watermark plus Silver's derivation floor), so nothing "
                        f"was compared with KeyCRM — read meta.mirror_state "
                        f"'clickhouse.silver_orders'"
                    ),
                }

            exclude = set(inflight_ids or ())
            exclude |= await pg_ids_updated_since(
                pool, window_start, window_end, as_of,
            )
            ch_orders = await clickhouse_orders_in_window(
                window_start, window_end, exclude_ids=exclude,
            )
            # The KeyCRM side must shrink by the same exclusion set — the
            # other arms apply the watermark inside their own SQL; here both
            # sides get it applied once, symmetrically.
            kc_comparable = {
                oid: facts for oid, facts in kc_orders.items()
                if oid not in exclude
            }
            discrepancies = classify_order_discrepancies(
                ch_orders, kc_comparable, fields=CH_HEADER_FIELDS,
            )
            logger.info(
                f"DQ reconciliation (ClickHouse): ch_orders={len(ch_orders)} "
                f"kc={len(kc_comparable)} excluded={len(exclude)} "
                f"discrepancies={len(discrepancies)}"
            )
        except Exception as e:
            error_message = f"{type(e).__name__}: {e}"
            logger.exception("DQ reconciliation against ClickHouse raised")

        return {
            "issues": issues,
            "discrepancies": discrepancies,
            "error": error_message,
        }

    async def _persist_ch_reconciliation(
        self, result, *, started_at, as_of, window_start, window_end,
    ) -> None:
        """Write the ClickHouse verdict as its own run — `reconciliation_pg`'s
        reasons, verbatim: one layer per comparison, so an arm that stops
        running cannot hide behind a fresh sibling."""
        from datetime import datetime, timezone
        from core.data_quality import (
            Severity,
            alert_fingerprint,
            evidence_for_agent,
            format_alert_message,
            machine_attempts_note,
            overall_severity,
        )

        layer = "reconciliation_ch"
        issues = result["issues"]
        discrepancies = result["discrepancies"]
        error_message = result["error"]

        # The run's id goes into the alert's evidence, so the agent can read the
        # findings behind it. These two layers once passed `run_id` without ever
        # assigning it: the first CRITICAL raised NameError before the page went
        # out, and the rest of the reconciliation job with it.
        run_id = None
        try:
            run_id = await dq_journal.journal_run(
                started_at=started_at,
                ended_at=datetime.now(timezone.utc),
                as_of=as_of,
                window_start=window_start, window_end=window_end,
                layer=layer,
                issues=issues, discrepancies=discrepancies,
                api_calls_used=0,
                error_message=error_message,
            )
        except Exception as e:
            logger.exception(f"DQ ClickHouse reconciliation persist failed: {e}")

        sev = overall_severity(issues, discrepancies)
        if sev == Severity.CRITICAL and not error_message:
            msg = format_alert_message(
                layer, sev, issues, discrepancies,
                machine_note=machine_attempts_note(),
            )
            await self._send_dq_alert_throttled(
                layer, msg, alert_fingerprint(layer, sev, issues, discrepancies),
                conditions=[i.check_name for i in issues
                                if i.severity == Severity.CRITICAL]
                + discrepancy_conditions(layer, discrepancies),
                evidence=evidence_for_agent(layer, issues, discrepancies,
                                            run_id=run_id),
            )
        await self._resolve_dq_layer(layer, issues, error_message,
                                     discrepancies=discrepancies)

    async def _run_dq_reconciliation(self, window_days: int = 90) -> Dict[str, Any]:
        """Layer-2 source-of-truth reconciliation vs KeyCRM.

        Fetches the last 90 days of orders from KeyCRM once, with a 2-hour
        watermark, and compares that one snapshot against Postgres (layer
        `reconciliation_pg`) and ClickHouse (layer `reconciliation_ch`), each
        persisted and alerted on CRITICAL by its own arm. Then re-fetches by
        id the orders the Postgres arm found missing (MISSING_IN_DK) or held
        wrong (STATUS_DRIFT, VALUE_MISMATCH — an order's expenses included
        since O3 (a), and its discount since revision 0038, both last), and
        writes them under force.

        Until step 14's S14-12 the snapshot was compared against DuckDB too,
        on layer `reconciliation`; that arm stood down from chain 3's flip
        (2026-10-15) and was deleted with the layer.
        """
        from datetime import datetime, timedelta, timezone
        from zoneinfo import ZoneInfo
        from core.data_quality import DiscrepancyClass
        from core.reconciliation_io import (
            REPAIRED_LAST,
            keycrm_orders_in_window,
            rollup_from_orders,
        )
        from core.sync_service import get_sync_service

        WATERMARK_HOURS = 2
        # The daily run covers 90 days. Older months are checked by nobody —
        # they were inside the window once, during the months this job was
        # dying on 429s. `POST /api/reconcile?days=N` widens it on demand.
        WINDOW_DAYS = max(1, int(window_days))

        with correlation_context():
            started_at = datetime.now(timezone.utc)
            kyiv_now = started_at.astimezone(ZoneInfo("Europe/Kyiv"))
            as_of = started_at - timedelta(hours=WATERMARK_HOURS)
            window_end = kyiv_now.date()
            window_start = window_end - timedelta(days=WINDOW_DAYS)

            logger.info(
                f"DQ Layer-2 reconciliation starting "
                f"window={window_start}..{window_end} as_of={as_of.isoformat()}"
            )

            error_message = None
            api_calls = 0
            pg_result = None
            ch_result = None

            try:
                # 1. KeyCRM orders (counts API calls). Runs first because it
                #    decides which orders are in-flight — the stores' copies
                #    can only be older, so KeyCRM's cut is the wider one and
                #    every side must honour it.
                kc_orders, api_calls, inflight_ids = await keycrm_orders_in_window(
                    window_start, window_end, watermark=as_of,
                )

                kc_rollup = rollup_from_orders(kc_orders)
                # The KeyCRM snapshot, compared against Postgres. Comparing
                # every store to the *identical* fetch is what makes the
                # verdicts mean anything next to each other, and the API calls
                # are the expensive part.
                pg_result = await self._reconcile_postgres(
                    kc_orders, kc_rollup,
                    window_start=window_start, window_end=window_end,
                    as_of=as_of, inflight_ids=inflight_ids,
                )
                # …and a second time, against ClickHouse. Same snapshot, zero
                # API calls, own layer.
                ch_result = await self._reconcile_clickhouse(
                    kc_orders,
                    window_start=window_start, window_end=window_end,
                    as_of=as_of, inflight_ids=inflight_ids,
                )
            except Exception as e:
                error_message = f"{type(e).__name__}: {e}"
                logger.exception("DQ reconciliation raised")

            ended_at = datetime.now(timezone.utc)

            # 1b. The fetch (or anything before an arm) raised: no arm has a
            #     verdict to write, and a morning whose check never ran used to
            #     leave no row on either layer — only the canary's age, a day
            #     later, said so (L4-09). A failed run on each layer this
            #     process writes, the way an arm that raised is written: it
            #     moves no age, resolves nothing and pages nothing.
            if error_message:
                for layer, arm in (("reconciliation_pg", pg_result),
                                   ("reconciliation_ch", ch_result)):
                    if arm is not None or not _writes_layer(layer):
                        continue
                    try:
                        await dq_journal.journal_run(
                            started_at=started_at, ended_at=ended_at,
                            as_of=as_of,
                            window_start=window_start, window_end=window_end,
                            layer=layer, issues=[], discrepancies=[],
                            api_calls_used=api_calls,
                            error_message=error_message,
                        )
                    except Exception:
                        logger.exception("DQ reconciliation: the failed run "
                                         "on %s was not journalled", layer)

            # 2. Each arm's verdict, on its own layer so it gets its own age
            #    and its own digest section, and neither may disturb the other
            #    or the repair below.
            if pg_result is not None:
                try:
                    await self._persist_postgres_reconciliation(
                        pg_result, started_at=started_at, as_of=as_of,
                        window_start=window_start, window_end=window_end,
                    )
                except Exception:
                    logger.exception("DQ Postgres reconciliation verdict failed")
            if ch_result is not None:
                try:
                    await self._persist_ch_reconciliation(
                        ch_result, started_at=started_at, as_of=as_of,
                        window_start=window_start, window_end=window_end,
                    )
                except Exception:
                    logger.exception("DQ ClickHouse reconciliation verdict failed")

            # 3. Repair what can only be repaired by id. A delta sync keyed on
            #    updated_at can never reach an order we do not hold, so finding
            #    them and doing nothing would mean finding them again tomorrow.
            #    The orders we do not hold are the ones Postgres lacks: its arm
            #    classified the snapshot with Postgres on the store's side, so
            #    MISSING_IN_DK there means missing from the store the chain
            #    writes. Then the orders we hold wrong — STATUS_DRIFT and
            #    VALUE_MISMATCH: KeyCRM does not bump `updated_at` on a status
            #    change, so an order created and ordered more than 30 days ago
            #    is reached by neither the incremental sync, nor the 05:15
            #    refresh (created in its window, or backdated into it), nor the
            #    weekly full sync (unforced, it skips it as unchanged), and was
            #    filed CRITICAL every morning with nothing to fix it (L1-04).
            #    `repair_orders` writes by id under force, so the fetch puts
            #    KeyCRM's state over ours. The missing come first: the run is
            #    bounded by `repair_orders` and its remainder is reported.
            #    Additive only — MISSING_IN_KC is deliberately not
            #    touched, because deleting on the strength of one API reading
            #    is how you turn a fetch glitch into data loss. Nothing is
            #    taken from the ClickHouse arm: it compares a copy, and a copy
            #    that differs is ClickHouse's defect, not an order to re-fetch.
            #    Half-written orders used to be repaired here too. They are
            #    found by scanning our own tables, owe nothing to the comparison
            #    or its 90-day window, and cost one API call each — so they hung
            #    their fate on a job that failed 57 runs out of 68 and died at
            #    120 s before ever reaching this line. They have their own job
            #    now: `halfwritten_repair`.
            #    An order whose expenses differ (O3 (a): VALUE_MISMATCH on the
            #    expense fields) is re-fetched too, last: since O2 (a) the
            #    write of the re-fetched order deletes what KeyCRM no longer
            #    lists and writes what moved, and a cost moves no revenue, so
            #    the CRITICAL drifts keep the front of the bounded batch. An
            #    order whose discount differs (revision 0038) goes with them,
            #    for the same reason: the write puts KeyCRM's figures on the
            #    header and on every line, and archives no version — the
            #    discount is not versioned.
            repair = None
            if not error_message:
                source = (pg_result or {}).get("discrepancies") or []

                def ids_of(*classes, last: bool = False) -> list:
                    return sorted({oid for d in source if d.diff_class in classes
                                   and (d.field in REPAIRED_LAST) == last
                                   for oid in d.order_ids})

                missing = ids_of(DiscrepancyClass.MISSING_IN_DK)
                drifted = [oid for oid in ids_of(DiscrepancyClass.STATUS_DRIFT,
                                                 DiscrepancyClass.VALUE_MISMATCH)
                           if oid not in set(missing)]
                costed = [oid for oid in ids_of(DiscrepancyClass.VALUE_MISMATCH,
                                                last=True)
                          if oid not in set(missing) | set(drifted)]
                repairable = missing + drifted + costed

                if repairable:
                    try:
                        sync_service = await get_sync_service()
                        repair = await sync_service.repair_orders(
                            repairable, lock=self._heavy_job_lock,
                        )
                        if repair.get("remaining"):
                            logger.warning(
                                "DQ repair: %d order(s) left for the next run "
                                "(%d missing, %d drifted, %d with expenses or "
                                "a discount differing found)",
                                repair["remaining"], len(missing), len(drifted),
                                len(costed))
                    except Exception as e:
                        logger.exception(f"DQ repair failed: {e}")

            result = {
                "duration_ms": int((ended_at - started_at).total_seconds() * 1000),
                "api_calls_used": api_calls,
                "repair": repair,
                "error": error_message,
            }
            logger.info("DQ Layer-2 reconciliation complete", extra=result)
            return result

    async def _run_halfwritten_repair(self) -> Dict[str, Any]:
        """Re-fetch orders that carry revenue but no line items.

        523 of them, ₴1,422,610.30: revenue counts them because it reads
        `grand_total`, while every product, brand and category figure cannot,
        because those read line items. Only a fetch by id can fill them — a
        delta sync keyed on `updated_at` sees a complete-looking header and
        moves on.

        An order KeyCRM re-serves still empty is recorded, so the next run asks
        about something else. Recorded ids come back up for another try after
        30 days: the alternative is being permanently blind to an order whose
        line items someone eventually fixes upstream.
        """
        from core.store import get_store
        from core.sync_service import SyncService, get_sync_service

        with correlation_context():
            store = await get_store()

            # The store's own selection, so that under chain 3 it is asked of
            # Postgres, where the repair lands and the misses are recorded —
            # a scan of a frozen DuckDB would re-fetch the same orders every
            # two hours for ever.
            candidates = await store.find_halfwritten_orders(
                SyncService.REPAIR_BATCH_LIMIT)

            if not candidates:
                logger.debug("Half-written repair: nothing to fetch")
                return {"candidates": 0, "repaired": 0, "still_empty": 0}

            sync_service = await get_sync_service()
            result = await sync_service.repair_orders(
                candidates, lock=self._heavy_job_lock,
            )

            # Which ones KeyCRM served without line items anyway — of those
            # it served at all. A fetch that failed (a 503, an open breaker) or
            # a fetch Postgres held a newer write of is not KeyCRM saying "no
            # line items", and ledgered as one it hid a real order from this
            # job for 30 days (L1-07).
            failures = result.get("failures", {})
            not_served = set(failures) | set(
                result.get("rewritten_since_fetch", ()))
            empty_now = await store.halfwritten_among(candidates)
            still_empty = [oid for oid in empty_now if oid not in not_served]
            # An order KeyCRM did serve, and Postgres refused (a NUL in a line's
            # name): asked again it is refused again, so left out of the ledger
            # it was offered every two hours for ever, one KeyCRM call and one
            # ERROR each time. Ledgered under the refusal, as the gap backfill
            # does, it comes back after the misses' retry window like any other.
            refused = {oid: str(failures[oid]) for oid in empty_now
                       if str(failures.get(oid, "")).startswith("Postgres refused: ")}
            misses = {oid: "re-fetched by id; KeyCRM served no line items"
                      for oid in still_empty}
            misses.update(refused)
            await store.record_backfill_misses(misses)

            out = {
                "candidates": len(candidates),
                "repaired": result.get("repaired", 0),
                "failed": result.get("failed", 0),
                "still_empty": len(still_empty),
                "refused": len(refused),
            }
            logger.info(f"Half-written repair: {out}")
            return out

    async def _run_dq_digest(self) -> Dict[str, Any]:
        """Say out loud, once a day, what the checks have been writing down.

        WARN findings are persisted on every run and pushed on none — only
        CRITICAL is alerted at the moment it happens. So two standing WARNs
        covering ₴5.6M sat in `data_quality_issues` where nobody reads them.
        This job is their surface: one message, both layers, with a delta
        against the previous run so a growing problem does not read like the
        one you already know about.

        Sends nothing when every layer is fresh and clean, and nothing when
        the only findings are ones it already reported at the same numbers —
        a standing WARN goes out again on the weekly beat, not every morning.
        Silence here means "nothing new to report"; proving the checks are
        still running is the canary's job, off this host and on its own clock.

        The last send is remembered in `sync_metadata` rather than on this
        object, so the weekly beat survives a deploy. Restarting the process
        used to be the one reliable way to make an alert repeat itself.
        """
        from datetime import datetime, timezone
        from core.data_quality import (
            build_digest,
            WATCHED_LAYERS,
        )

        with correlation_context():
            now = datetime.now(timezone.utc)
            # Every watched layer is written by a job that runs: DuckDB's
            # `reconciliation`, which chain 3 stood down, left the list in
            # step 14's S14-12.
            layers = list(WATCHED_LAYERS)
            # The nightly verdict on the Rust worker's ClickHouse copy, only
            # where nights are judged — a shadow listed, or the worker running
            # ch_sync: a layer with no run reads "no successful run" every
            # morning.
            from core import ch_rust_shadow
            if await ch_rust_shadow.journals_nightly():
                layers.append(ch_rust_shadow.LAYER)
            # The Rust trend's daily comparison, while there is a pilot to ask.
            from core import rust_trend_shadow
            if rust_trend_shadow.configured():
                layers.append(rust_trend_shadow.LAYER)
            # К3's nightly verdict, while the shadow runs.
            from core import rust_k3_shadow
            if await rust_k3_shadow.journals_nightly():
                layers.append(rust_k3_shadow.LAYER)
            # The beat and every layer's runs, from Postgres (chain 9): the
            # beat inherited from the copy of DuckDB's `sync_metadata` while
            # `meta.chain_watermarks` lacks it.
            last_sent_at, sections = await dq_journal.digest_inputs(layers, now)

            message = build_digest(sections, last_sent_at=last_sent_at, now=now)
            if message:
                # Step 06: the ledger's tail — standing conditions with their
                # ages, escalations, the acknowledged count. It rides a digest
                # that news already earned and can never summon one: on a
                # quiet day the tail is not even fetched.
                from core.alert_archive import fetch_digest_tail

                tail = await fetch_digest_tail()
                if tail:
                    message = f"{message}\n\n{tail}"
            sent = False
            if message:
                try:
                    from bot.main import send_admin_message
                    # The beat moves only on delivery — "did not raise" also
                    # covered kill-switched, throttled and Telegram-rejected
                    # sends, and each of those muted the next seven days on
                    # the strength of a message nobody received.
                    sent = await send_admin_message(message, key="dq:digest") > 0
                except Exception as e:
                    logger.warning(f"DQ digest send failed: {e}")

            if sent:
                # Only a delivered digest moves the beat. Marking a failed
                # send as delivered would mute the next seven days on the
                # strength of a message nobody received.
                await dq_journal.mark_digest_sent(now.isoformat())

            result = {
                "layers": len(sections),
                "sent": sent,
                "quiet": message is None,
            }
            logger.info("DQ digest complete", extra=result)
            return result

    async def _run_weekly_report(self) -> Dict[str, Any]:
        """Deliver last week's numbers, once, to the admins.

        Three gates, in order of cost: already delivered, warehouse not yet
        past the week end, nothing to say. The middle one matters — the report
        is read as fact, and a week rendered while Gold is still catching up
        would understate revenue with total confidence. It is checked against
        the warehouse's own last date rather than against seven rows for this
        sales type, because a quiet type legitimately has days with no orders.

        Failing to send leaves the ledger untouched, so tomorrow's tick tries
        again rather than dropping the week.
        """
        from datetime import datetime as _datetime

        from core import read_fallback
        from core.config import ADMIN_USER_IDS, DASHBOARD_URL
        from core.store import get_store
        from core import report_ledger
        from core.weekly_report import (
            build_report,
            format_report,
            last_complete_week,
            warehouse_max_date,
        )

        sales_type = WEEKLY_REPORT_SALES_TYPE

        with correlation_context():
            store = await get_store()
            today = _datetime.now(SCHEDULER_TIMEZONE).date()
            week_start, week_end = last_complete_week(today)
            week = week_start.isoformat()

            # The ledger, in Postgres (chain 11a, OD-02 (c)), counting a
            # spooled week as sent. `warehouse_max_date` and `build_report`
            # stay outside any store block: until step 14's S14-07 both were
            # routed by KS_READ_WEEKLY, and the DuckDB side of that router
            # took `store.connection()` itself. They read Postgres alone now.
            if await report_ledger.already_sent(
                    report_ledger.WEEKLY, week_start, sales_type):
                logger.debug("Weekly report for %s already sent", week)
                return {"sent": False, "week": week, "reason": "already_sent"}

            # A read whose engine fails is refused (DN-20c). Both reads come
            # before the ledger
            # write, so a refusal defers exactly like `warehouse_behind`: no
            # row, and tomorrow's tick asks again. A report built from a store
            # that has stopped being written cannot be recalled from anybody's
            # phone.
            try:
                max_date = await warehouse_max_date(store)
                if max_date is None or max_date < week_end:
                    logger.info(
                        "Weekly report deferred: warehouse at %s, week ends %s",
                        max_date, week_end,
                    )
                    return {"sent": False, "week": week, "reason": "warehouse_behind"}

                report = await build_report(store, today, sales_type)
            except read_fallback.ReadUnavailable as exc:
                return {"sent": False, "week": week, **read_fallback.answered(
                    "weekly_report", exc,
                    f"week {week} deferred to tomorrow's tick, no ledger row")}

            if report.current.orders == 0:
                logger.warning("Weekly report skipped: no orders in %s", week)
                return {"sent": False, "week": week, "reason": "no_orders"}

            # Deliberately outside the connection block: store.connection()
            # holds the single-writer lock for its whole body, and Telegram is
            # allowed ten seconds per admin — longer for the card upload. Every
            # other DuckDB reader in this process would wait behind it.
            #
            # Everyone the bot has approved, plus the admins — who are always
            # on the list whether or not they ever went through approval. The
            # report is `retail` only, which is exactly what an approved user
            # already sees on the dashboard, so this widens the audience
            # without widening what is disclosed.
            #
            # One render per language, not per reader: most people share one,
            # so this is a pass or two however long the list. The grouping
            # exists so that nobody quietly gets somebody else's language.
            from core.bot_prefs import (
                default_language_for,
                group_by_language,
                read_approved_user_ids,
            )
            from core.telegram_alerts import (
                send_admin_message_http,
                send_admin_photo_http,
                send_rich_message_http,
            )
            from core.weekly_report import (
                FIGURE_CARD,
                FIGURE_CHANNELS,
                FIGURE_DAYS,
                FIGURE_WHY,
                format_report_rich,
            )
            from core.weekly_report_image import (
                render_channels_chart,
                render_days_chart,
                render_waterfall,
                render_weekly_card,
            )

            audience = list(dict.fromkeys(
                [int(a) for a in ADMIN_USER_IDS] + read_approved_user_ids()
            ))
            defaults = {
                uid: default_language_for(uid, ADMIN_USER_IDS) for uid in audience
            }

            delivered = 0
            with_card = 0
            with_rich = 0
            rich_enabled = weekly_report_rich_enabled()
            for lang, recipients in group_by_language(audience, defaults).items():
                message = format_report(report, DASHBOARD_URL or None, lang)

                # Pictures are drawn once per language, not per reader: the
                # labels are translated, the numbers are not.
                pictures = {
                    FIGURE_CARD: render_weekly_card(report, lang),
                    FIGURE_DAYS: render_days_chart(report, lang),
                    FIGURE_WHY: render_waterfall(report, lang),
                    FIGURE_CHANNELS: render_channels_chart(report, lang),
                }
                pictures = {k: v for k, v in pictures.items() if v}
                card = pictures.get(FIGURE_CARD)

                # Three forms, each a fallback for the one before it, and the
                # ladder is the whole safety story: a rich message rejected
                # for a tag Telegram does not know, or a reader on a client
                # too old to render one, costs the shape of the report and
                # never the report itself.
                sent_here = 0
                if rich_enabled:
                    sent_here = await send_rich_message_http(
                        format_report_rich(
                            report, DASHBOARD_URL or None, lang,
                            figures={role: role for role in pictures},
                        ),
                        media=pictures, chat_ids=recipients,
                    )
                    if sent_here:
                        with_rich += sent_here
                        with_card += sent_here if card else 0
                    else:
                        logger.warning(
                            "Weekly report: the rich form reached nobody in %s, "
                            "falling back to the card", lang,
                        )
                if not sent_here and card is not None:
                    # The card with the report as its caption, so one message
                    # carries both. A host with no fonts or a caption over
                    # Telegram's limit costs the picture and nothing else.
                    sent_here = await send_admin_photo_http(
                        card, caption=message, chat_ids=recipients,
                        filename=f"week-{week}-{lang}.png",
                    )
                    with_card += sent_here
                if not sent_here:
                    sent_here = await send_admin_message_http(
                        message, chat_ids=recipients,
                    )
                delivered += sent_here

            # Nobody heard it, so it did not happen: leaving the ledger untouched
            # is what makes tomorrow's tick try again instead of dropping the week.
            if not delivered:
                logger.warning("Weekly report for %s reached no admin", week)
                return {"sent": False, "week": week, "reason": "not_delivered"}

            # At least once, never twice (OD-16 (a)): under Postgres a record
            # that fails is retried and then spooled, and the gate counts a
            # spooled week as sent.
            ledger = await report_ledger.mark_sent(
                report_ledger.WEEKLY, week_start, sales_type,
                report.current.revenue, report.current.orders,
            )

            result = {
                "sent": True,
                "week": week,
                "ledger": ledger,
                "sales_type": sales_type,
                "revenue": round(report.current.revenue, 2),
                "orders": report.current.orders,
                "recipients": len(audience),
                "delivered": delivered,
                "card": bool(with_card),
                "rich": bool(with_rich),
            }
            logger.info("Weekly report sent", extra=result)
            return result

    async def _run_traffic_report(self) -> Dict[str, Any]:
        """Deliver last week's traffic to the admins, once.

        The sales report's gates in the same order, and one more: this reads
        `silver_order_utm`, which the traffic backfill fills behind the orders
        themselves, so a week with orders and no attribution at all is a week
        the report would describe as "nothing came from anywhere". That is not
        a finding, it is a missing read, and it defers rather than states it.

        Admins only, for now (owner, 2026-09-08). The tab is visible to
        seventeen of the eighteen approved dashboard accounts, so "everyone
        who can see the tab" would have been the whole company; narrowing it
        later is a change of one list, widening it after a wrong number went
        out is not.
        """
        from datetime import datetime as _datetime

        from core import read_fallback
        from core.config import DASHBOARD_URL
        from core.store import get_store
        from core import report_ledger
        from core.traffic_report import (
            TRAFFIC_SALES_TYPE,
            build_report,
            first_week,
            format_report,
            format_report_rich,
        )
        from core.weekly_report import last_complete_week, warehouse_max_date

        sales_type = TRAFFIC_SALES_TYPE

        with correlation_context():
            store = await get_store()
            today = _datetime.now(SCHEDULER_TIMEZONE).date()
            week_start, week_end = last_complete_week(today)
            week = week_start.isoformat()

            # Before the ledger, because this is not a delivery question: the
            # week ended before the report existed, and nothing about it will
            # change by tomorrow.
            floor = first_week()
            if floor is not None and week_start < floor:
                logger.info(
                    "Traffic report skipped: %s is before the first week %s",
                    week, floor,
                )
                return {"sent": False, "week": week, "reason": "before_first_week"}

            # The ledger, in Postgres (chain 11b).
            if await report_ledger.already_sent(
                    report_ledger.TRAFFIC, week_start, sales_type):
                logger.debug("Traffic report for %s already sent", week)
                return {"sent": False, "week": week, "reason": "already_sent"}

            # A refusal defers, as in the sales report: the tab's router
            # refuses when its engine fails, and the ledger is written only
            # after a delivery (DN-20c).
            try:
                max_date = await warehouse_max_date(store)
                if max_date is None or max_date < week_end:
                    logger.info(
                        "Traffic report deferred: warehouse at %s, week ends %s",
                        max_date, week_end,
                    )
                    return {"sent": False, "week": week, "reason": "warehouse_behind"}

                report = await build_report(store, today, sales_type)
            except read_fallback.ReadUnavailable as exc:
                return {"sent": False, "week": week, **read_fallback.answered(
                    "traffic_report", exc,
                    f"week {week} deferred to tomorrow's tick, no ledger row")}

            if report.orders == 0:
                logger.warning("Traffic report skipped: no orders in %s", week)
                return {"sent": False, "week": week, "reason": "no_orders"}
            if not report.buckets:
                # Orders exist and not one of them could be placed anywhere:
                # the UTM read has not caught up, not a week without traffic.
                logger.warning("Traffic report deferred: no attribution for %s", week)
                return {"sent": False, "week": week, "reason": "no_attribution"}

            # Outside the connection block, like the sales report: that lock is
            # held for its whole body and Telegram is allowed ten seconds.
            from core.bot_prefs import default_language_for, group_by_language
            from core.config import ADMIN_USER_IDS
            from core.telegram_alerts import (
                send_admin_message_http,
                send_rich_message_http,
            )
            from core.traffic_report import chart_view
            from core.weekly_report_image import render_channels_chart

            from core.traffic_report import audience

            dashboard = DASHBOARD_URL or None
            # Admins plus whoever the owner listed. Language comes from the
            # same rule as everywhere else — Ukrainian unless they are an
            # admin or have chosen otherwise in the bot — so a curator added
            # to the list is written to in Ukrainian without anybody setting
            # anything.
            readers = audience(ADMIN_USER_IDS)
            defaults = {uid: default_language_for(uid, ADMIN_USER_IDS)
                        for uid in readers}

            delivered = 0
            with_rich = 0
            for lang, recipients in group_by_language(readers, defaults).items():
                # Pictures carry translated labels, so they are drawn per
                # language rather than once and reused.
                chart = (render_channels_chart(chart_view(report, lang), lang)
                         if report.platforms else None)
                media = {"platforms": chart} if chart else {}
                sent_here = await send_rich_message_http(
                    format_report_rich(
                        report, dashboard, lang,
                        figures={"platforms": "platforms"} if chart else None,
                    ),
                    media=media, chat_ids=recipients,
                )
                if sent_here:
                    with_rich += sent_here
                else:
                    logger.warning(
                        "Traffic report: the rich form reached nobody in %s, "
                        "falling back to text", lang,
                    )
                    sent_here = await send_admin_message_http(
                        format_report(report, dashboard, lang),
                        chat_ids=recipients,
                    )
                delivered += sent_here

            if not delivered:
                logger.warning("Traffic report for %s reached no admin", week)
                return {"sent": False, "week": week, "reason": "not_delivered"}

            ledger = await report_ledger.mark_sent(
                report_ledger.TRAFFIC, week_start, sales_type,
                report.revenue, report.orders)

            result = {
                "sent": True,
                "week": week,
                "ledger": ledger,
                "sales_type": sales_type,
                "revenue": round(report.revenue, 2),
                "orders": report.orders,
                "delivered": delivered,
                "recipients": len(readers),
                "rich": bool(with_rich),
            }
            logger.info("Traffic report sent", extra=result)
            return result

    async def _run_store_report(self) -> Dict[str, Any]:
        """Deliver last week of the offline store, once, to the admins.

        The weekly report's gates in its order — already delivered, warehouse
        not yet past the week end, nothing to say — and the traffic report's
        audience: the admins and a list a human typed
        (`KS_STORE_REPORT_RECIPIENTS`, empty by default), never everyone who
        can open a tab. Its weeks go in the sales report's ledger under the
        store's own sales type, `offline`: the ledger is keyed by sales type
        and the store is one, so a week of the store and a week of the shop
        never share a row.
        """
        from datetime import datetime as _datetime

        from core import read_fallback
        from core.store import get_store
        from core import report_ledger
        from core.store_report import STORE_SALES_TYPE, build_report
        from core.weekly_report import last_complete_week, warehouse_max_date

        sales_type = STORE_SALES_TYPE

        with correlation_context():
            store = await get_store()
            today = _datetime.now(SCHEDULER_TIMEZONE).date()
            week_start, week_end = last_complete_week(today)
            week = week_start.isoformat()

            if await report_ledger.already_sent(
                    report_ledger.WEEKLY, week_start, sales_type):
                logger.debug("Store report for %s already sent", week)
                return {"sent": False, "week": week, "reason": "already_sent"}

            try:
                max_date = await warehouse_max_date(store)
                if max_date is None or max_date < week_end:
                    logger.info(
                        "Store report deferred: warehouse at %s, week ends %s",
                        max_date, week_end,
                    )
                    return {"sent": False, "week": week, "reason": "warehouse_behind"}

                report = await build_report(store, today, sales_type)
            except read_fallback.ReadUnavailable as exc:
                return {"sent": False, "week": week, **read_fallback.answered(
                    "store_report", exc,
                    f"week {week} deferred to tomorrow's tick, no ledger row")}

            if report.current.receipts == 0:
                # A closed week or a store not yet open: nothing to say, and
                # nothing recorded, so a late receipt is still reported.
                logger.warning("Store report skipped: no receipts in %s", week)
                return {"sent": False, "week": week, "reason": "no_orders"}

            from core.bot_prefs import default_language_for, group_by_language
            from core.config import ADMIN_USER_IDS, DASHBOARD_URL
            from core.store_report import (
                FIGURE_CARD,
                FIGURE_DAYS,
                FIGURE_HOURS,
                FIGURE_WHY,
                audience,
                format_report,
                format_report_rich,
            )
            from core.store_report_image import (
                render_hours_chart,
                render_store_card,
                render_store_days,
                render_store_waterfall,
            )
            from core.telegram_alerts import (
                send_admin_message_http,
                send_admin_photo_http,
                send_rich_message_http,
            )

            readers = audience(ADMIN_USER_IDS)
            defaults = {uid: default_language_for(uid, ADMIN_USER_IDS)
                        for uid in readers}

            # The sales report's ladder, and its rollback switch: the rich
            # form, then the card with the plain report as its caption, then
            # plain text. Each rung costs the shape, never the report.
            delivered = 0
            with_rich = 0
            with_card = 0
            rich_enabled = weekly_report_rich_enabled()
            for lang, recipients in group_by_language(readers, defaults).items():
                message = format_report(report, DASHBOARD_URL or None, lang)
                # Drawn once per language, not per reader.
                pictures = {
                    FIGURE_CARD: render_store_card(report, lang),
                    FIGURE_WHY: render_store_waterfall(report, lang),
                    FIGURE_DAYS: render_store_days(report, lang),
                    FIGURE_HOURS: render_hours_chart(report, lang),
                }
                pictures = {k: v for k, v in pictures.items() if v}
                card = pictures.get(FIGURE_CARD)

                sent_here = 0
                if rich_enabled:
                    sent_here = await send_rich_message_http(
                        format_report_rich(
                            report, DASHBOARD_URL or None, lang,
                            figures={role: role for role in pictures},
                        ),
                        media=pictures, chat_ids=recipients,
                    )
                    if sent_here:
                        with_rich += sent_here
                        with_card += sent_here if card else 0
                    else:
                        logger.warning(
                            "Store report: the rich form reached nobody in %s, "
                            "falling back to the card", lang,
                        )
                if not sent_here and card is not None:
                    sent_here = await send_admin_photo_http(
                        card, caption=message, chat_ids=recipients,
                        filename=f"store-{week}-{lang}.png",
                    )
                    with_card += sent_here
                if not sent_here:
                    sent_here = await send_admin_message_http(
                        message, chat_ids=recipients,
                    )
                delivered += sent_here

            if not delivered:
                logger.warning("Store report for %s reached no admin", week)
                return {"sent": False, "week": week, "reason": "not_delivered"}

            ledger = await report_ledger.mark_sent(
                report_ledger.WEEKLY, week_start, sales_type,
                report.current.revenue, report.current.receipts)

            result = {
                "sent": True,
                "week": week,
                "ledger": ledger,
                "sales_type": sales_type,
                "revenue": round(report.current.revenue, 2),
                "orders": report.current.receipts,
                "delivered": delivered,
                "recipients": len(readers),
                "rich": bool(with_rich),
                "card": bool(with_card),
            }
            logger.info("Store report sent", extra=result)
            return result

    async def _run_order_gap_backfill(self) -> Dict[str, Any]:
        """Fill holes in our order-id sequence by fetching them from KeyCRM.

        The daily reconciliation only looks at the last 90 days, so the 1 616
        orders missing from 2023–2025 would never have come up. Holes in the id
        sequence find them without spending a single API call, and the repair
        drains them a batch at a time until there is nothing left to ask for.
        """
        from core.store import get_store
        from core.sync_service import get_sync_service

        with correlation_context():
            store = await get_store()
            gaps = await store.find_order_id_gaps(limit=200)
            if not gaps:
                logger.debug("Order gap backfill: no holes left")
                return {"gaps_found": 0, "repaired": 0}

            sync_service = await get_sync_service()
            result = await sync_service.repair_orders(gaps, lock=self._heavy_job_lock)

            # An id KeyCRM does not have is a hole that will never close.
            # Recording it is what lets the job finish rather than loop. So is
            # an order Postgres refuses (a NUL in its comment): asked again it
            # is refused again, and the scan offered the same 200 ids every run
            # with `failed` 0 (L1-10). Ledgered as refused, it comes back after
            # the misses' retry window like any other.
            permanent = {
                oid: reason for oid, reason in result.get("failures", {}).items()
                if "not found" in str(reason).lower()
                or str(reason).startswith("Postgres refused: ")
            }
            recorded = await store.record_backfill_misses(permanent)

            out = {
                "gaps_found": len(gaps),
                "repaired": result.get("repaired", 0),
                "absent_upstream": recorded,
                "failed": result.get("failed", 0),
            }
            logger.info(f"Order gap backfill: {out}")
            return out

    # ─── Memory Monitor ───────────────────────────────────────────────────────
    #
    # Thresholds, the working-set definition and the evaluator live in
    # core/memory_monitor.py, which explains at length why this no longer
    # judges memory.current. Short version: that number is half page cache on
    # this host, so it tracked database size rather than memory pressure.

    # Cooldowns per level to avoid alert spam (seconds). The clock they are
    # measured against, `_mem_last_alert`, is set in `__init__`. Both were
    # deleted with the bronze alert above them on 2026-09-14, and every alert
    # this job raised was an AttributeError until the type checker named it.
    _MEM_ALERT_COOLDOWNS = {
        "WARN": 86400,      # 24 hours
        "CRITICAL": 21600,  # 6 hours
    }

    @staticmethod
    def _get_db_size_mb() -> Optional[float]:
        """Get DuckDB file size in MB."""
        import pathlib

        for path in [
            pathlib.Path("/app/data/analytics.duckdb"),
            pathlib.Path("data/analytics.duckdb"),
        ]:
            if path.exists():
                return path.stat().st_size / (1024 * 1024)
        return None

    async def _run_memory_monitor(self) -> Dict[str, Any]:
        """Sample container memory, persist it, and alert on real pressure.

        Persisting is not bookkeeping. The kernel's oom_kill counter resets
        when the container is recreated, so comparing against the previous
        *stored* sample is the only way a kill that happened before a restart
        is still visible afterwards.
        """
        from core.memory_monitor import (
            evaluate_memory,
            read_cgroup_memory,
        )
        from core import watchdog_samples

        mem = read_cgroup_memory()
        if not mem:
            return {"skipped": True, "reason": "not in a cgroup v2 container"}

        previous_oom = None
        peak_24h = None
        try:
            # From Postgres, where chain 10 keeps the samples (OD-02 (c)).
            reads = await watchdog_samples.memory_tick(mem)
            last = reads["last"]
            previous_oom = last["oom_kills"] if last else None
            peak_24h = reads["peak_24h"]
        except Exception as e:
            # A memory check that cannot reach the database must still report
            # memory. Losing the OOM-across-restart comparison is the only cost.
            logger.warning(f"Memory sample not persisted: {e}")

        mb = 1024 * 1024
        alert = evaluate_memory(
            working_set_bytes=mem["working_set"],
            page_cache_bytes=mem["page_cache"],
            limit_bytes=mem["limit"],
            oom_kills=mem["oom_kills"],
            previous_oom_kills=previous_oom,
        )

        result = {
            "working_set_mb": round(mem["working_set"] / mb),
            "page_cache_mb": round(mem["page_cache"] / mb),
            "limit_mb": round(mem["limit"] / mb) if mem["limit"] else None,
            "oom_kills": mem["oom_kills"],
            "peak_working_set_mb_24h": round(peak_24h) if peak_24h else None,
            "alert_sent": None,
        }

        db_size = self._get_db_size_mb()
        if db_size:
            result["db_size_mb"] = round(db_size)

        if alert is None:
            try:
                from core.alerting import resolve_group

                await resolve_group("memory")
            except Exception as e:
                logger.warning(f"Memory resolve failed: {e}")
            pct = (mem["working_set"] / mem["limit"]) if mem["limit"] else 0
            # info, not debug, and it names both halves: the whole point is that
            # the big number and the number that matters are different.
            logger.info(
                f"Memory OK: working set {result['working_set_mb']:,} MB"
                + (f" of {result['limit_mb']:,} MB ({pct:.0%})" if mem["limit"] else "")
                + f", page cache {result['page_cache_mb']:,} MB (not counted)"
            )
            result["status"] = "ok"
            return result

        level = alert.severity.value
        now = datetime.now(SCHEDULER_TIMEZONE).timestamp()
        cooldown = self._MEM_ALERT_COOLDOWNS.get(level, 21600)
        last_sent = self._mem_last_alert.get(level, 0)

        logger.warning(f"Memory {level}: {alert.reason}")

        # An OOM kill is a fact about the past and is never throttled: it can
        # only be reported once per occurrence anyway, since the comparison is
        # against the previous stored sample.
        if alert.oom_kills_delta == 0 and now - last_sent < cooldown:
            result["alert_suppressed"] = level
            return result

        self._mem_last_alert[level] = now
        icon = "\U0001f4a5" if alert.oom_kills_delta else (
            "\u26a0\ufe0f" if level == "WARN" else "\U0001f6a8"
        )
        title = (
            "OOM kill (web)" if alert.oom_kills_delta
            else f"Web memory {level}"
        )

        head = f"{alert.working_set_mb:,.0f}"
        if alert.limit_mb:
            head += f" of {alert.limit_mb:,.0f}"
        lines = [f"{icon} <b>{title}: {head} MB</b>"]
        if alert.oom_kills_delta:
            lines.append(f"processes killed: {alert.oom_kills_delta}")
        lines.append(f"<i>{alert.reason}</i>")
        if level == "CRITICAL":
            lines.append(
                "→ docker logs keycrm-web to see what ran; the lever is "
                "DUCKDB_MEMORY_LIMIT or the container limit"
            )

        # Through the shared path since 29.08 — the raw transport this used
        # to hold bypassed KS_ALERTS_DISABLED, the signature and the escaping
        # net, which is exactly the phantom-from-a-laptop scenario the kill
        # switch was built against. An OOM kill goes unkeyed on purpose: it is
        # a fact about the past, each occurrence is its own message, and the
        # per-level cooldown above already decided this one should go.
        from core.alerting import raise_alert

        if alert.oom_kills_delta:
            # An OOM kill is an event: no conditions (never resolvable), no
            # bucket (each kill is its own fact) — but a diagnosis is exactly
            # what a kill deserves, so it spools.
            delivered = await raise_alert(
                "\n".join(lines), conditions=[],
                bucket=None, spool_as="memory:web:oom",
            )
        else:
            # bucket=None: the per-level cooldown above already decided this
            # one goes; the Gate contributes the delivered-conditions map so
            # the recovery can be announced (step 04), and spool_as summons
            # the diagnostician the bucket-less path otherwise skips.
            delivered = await raise_alert(
                "\n".join(lines), conditions=[f"memory:web:{level}"],
                bucket=None, group="memory", spool_as=f"memory:web:{level}",
            )
        result["alert_sent"] = level
        result["alert_delivered"] = delivered
        return result

    # ═══════════════════════════════════════════════════════════════════════════
    # EVENT HANDLERS
    # ═══════════════════════════════════════════════════════════════════════════

    def _on_job_executed(self, event: JobExecutionEvent) -> None:
        """Handle successful job execution."""
        job_id = event.job_id
        # _state_lock: APScheduler calls listeners from its own thread,
        # not the asyncio event loop. Lock prevents races with get_jobs().
        with self._state_lock:
            if job_id not in self._job_info:
                return

            info = self._job_info[job_id]
            retval = getattr(event, "retval", None)
            if isinstance(retval, job_lease.NotRunHere):
                # Not a run: `last_run` and `run_count` stay the last real
                # run's, and the entry carries why (`get_job_history`).
                info.last_status = JobStatus.SKIPPED
                job = self._scheduler.get_job(job_id) if self._scheduler else None
                if job and job.next_run_time:
                    info.next_run = job.next_run_time
                now = datetime.now(SCHEDULER_TIMEZONE)
                self._add_execution(job_id, JobExecution(
                    job_id=job_id, started_at=now, finished_at=now,
                    status=JobStatus.SKIPPED, result=retval.as_result(),
                ))
                return

            info.last_run = datetime.now(SCHEDULER_TIMEZONE)
            info.last_status = JobStatus.SUCCESS
            info.run_count += 1

            # Update next run time
            job = self._scheduler.get_job(job_id)
            if job and job.next_run_time:
                info.next_run = job.next_run_time

            # Record execution
            execution = JobExecution(
                job_id=job_id,
                started_at=info.last_run,
                finished_at=datetime.now(SCHEDULER_TIMEZONE),
                status=JobStatus.SUCCESS,
                result=event.retval if hasattr(event, 'retval') else None,
            )
            if execution.finished_at and execution.started_at:
                execution.duration_ms = (
                    execution.finished_at - execution.started_at
                ).total_seconds() * 1000

            self._add_execution(job_id, execution)

    def _on_job_error(self, event: JobExecutionEvent) -> None:
        """Handle job execution error."""
        job_id = event.job_id
        last_error = ""
        with self._state_lock:
            if job_id not in self._job_info:
                return

            info = self._job_info[job_id]
            info.last_run = datetime.now(SCHEDULER_TIMEZONE)
            info.last_status = JobStatus.FAILED
            info.run_count += 1
            info.error_count += 1
            info.last_error = str(event.exception) if event.exception else "Unknown error"
            last_error = info.last_error

            # Update next run time
            job = self._scheduler.get_job(job_id)
            if job and job.next_run_time:
                info.next_run = job.next_run_time

            # Record execution
            execution = JobExecution(
                job_id=job_id,
                started_at=info.last_run,
                finished_at=datetime.now(SCHEDULER_TIMEZONE),
                status=JobStatus.FAILED,
                error=info.last_error,
            )
            self._add_execution(job_id, execution)

        logger.error(
            f"Job {job_id} failed: {last_error}",
            extra={"job_id": job_id, "error": last_error}
        )

    def _on_job_missed(self, event: JobExecutionEvent) -> None:
        """Handle missed job execution."""
        job_id = event.job_id
        with self._state_lock:
            if job_id not in self._job_info:
                return

            info = self._job_info[job_id]
            info.last_status = JobStatus.MISSED

            # Record execution
            execution = JobExecution(
                job_id=job_id,
                started_at=datetime.now(SCHEDULER_TIMEZONE),
                finished_at=datetime.now(SCHEDULER_TIMEZONE),
                status=JobStatus.MISSED,
            )
            self._add_execution(job_id, execution)

        logger.warning(
            f"Job {job_id} missed scheduled execution",
            extra={"job_id": job_id}
        )

    def _add_execution(self, job_id: str, execution: JobExecution) -> None:
        """Add execution to history, keeping only last N."""
        if job_id not in self._job_history:
            self._job_history[job_id] = []

        history = self._job_history[job_id]
        history.append(execution)

        # Trim to max history
        if len(history) > self._max_history:
            self._job_history[job_id] = history[-self._max_history:]

    # ═══════════════════════════════════════════════════════════════════════════
    # PUBLIC API
    # ═══════════════════════════════════════════════════════════════════════════

    def get_jobs(self) -> List[Dict[str, Any]]:
        """Get list of all jobs with their status."""
        with self._state_lock:
            items = list(self._job_info.items())

        jobs = []
        for job_id, info in items:
            # Get trigger description from APScheduler job (outside lock — APScheduler is thread-safe)
            trigger_desc = ""
            job = self._scheduler.get_job(job_id) if self._scheduler else None
            if job and job.trigger:
                trigger_desc = str(job.trigger)

            # Ask APScheduler, don't trust the cached copy. `_add_job` reads
            # next_run_time during registration — before `scheduler.start()`,
            # when it is always None — and only the post-execution listener
            # ever refreshes it. So every job that had not yet run in this
            # process reported "next_run: null", which reads as "this will
            # never fire" for exactly the daily jobs whose silence we have
            # twice mistaken for absence.
            next_run = getattr(job, "next_run_time", None) or info.next_run

            jobs.append({
                "id": info.id,
                "name": info.name,
                "description": info.description,
                "trigger": trigger_desc,
                "next_run": next_run.isoformat() if next_run else None,
                "last_run": info.last_run.isoformat() if info.last_run else None,
                "last_status": info.last_status.value if info.last_status else None,
                "run_count": info.run_count,
                "error_count": info.error_count,
                "last_error": info.last_error,
            })
        return jobs

    def get_job_history(self, job_id: str, limit: int = 10) -> List[Dict[str, Any]]:
        """Get execution history for a job."""
        with self._state_lock:
            if job_id not in self._job_history:
                return []
            history = list(self._job_history[job_id][-limit:])

        entries = []
        for e in reversed(history):
            entry: Dict[str, Any] = {
                "started_at": e.started_at.isoformat() if e.started_at else None,
                "finished_at": e.finished_at.isoformat() if e.finished_at else None,
                "status": e.status.value,
                "duration_ms": e.duration_ms,
                "error": e.error,
            }
            # A skip says why, and only a skip carries a result: every other
            # entry is what it was before the leases.
            if e.status is JobStatus.SKIPPED:
                entry["result"] = e.result
            entries.append(entry)
        return entries

    async def run_job_now(self, job_id: str) -> Dict[str, Any]:
        """Manually trigger a job to run immediately."""
        if job_id not in self._job_info:
            raise ValueError(f"Unknown job: {job_id}")

        job = self._scheduler.get_job(job_id)
        if not job:
            raise ValueError(f"Job not found: {job_id}")

        # Run the job immediately
        logger.info(f"Manually triggering job: {job_id}")
        self._requested_runs.add(job_id)
        job.modify(next_run_time=datetime.now(SCHEDULER_TIMEZONE))

        return {"status": "triggered", "job_id": job_id}

    # Alias for API compatibility
    async def trigger_job(self, job_id: str) -> Dict[str, Any]:
        """Alias for run_job_now (API compatibility)."""
        return await self.run_job_now(job_id)

    def pause_job(self, job_id: str) -> None:
        """Pause a job."""
        if job_id not in self._job_info:
            raise ValueError(f"Unknown job: {job_id}")

        self._scheduler.pause_job(job_id)
        logger.info(f"Paused job: {job_id}")

    def resume_job(self, job_id: str) -> None:
        """Resume a paused job."""
        if job_id not in self._job_info:
            raise ValueError(f"Unknown job: {job_id}")

        self._scheduler.resume_job(job_id)
        logger.info(f"Resumed job: {job_id}")

    def shutdown(self, wait: bool = True) -> None:
        """Shutdown the scheduler."""
        if self._scheduler and self._started:
            self._scheduler.shutdown(wait=wait)
            self._started = False
            logger.info("Background scheduler stopped")
        # Postgres releases every lease the session held.
        if self._leases is not None:
            self._leases.terminate()

    @property
    def is_running(self) -> bool:
        """Check if scheduler is running."""
        return self._started and self._scheduler is not None


# ═══════════════════════════════════════════════════════════════════════════════
# SINGLETON INSTANCE
# ═══════════════════════════════════════════════════════════════════════════════

_scheduler: Optional[BackgroundScheduler] = None


def get_scheduler() -> BackgroundScheduler:
    """Get the singleton scheduler instance."""
    global _scheduler
    if _scheduler is None:
        _scheduler = BackgroundScheduler()
    return _scheduler


async def registered_job_ids() -> List[str]:
    """Every job id `_register_jobs` registers, in its order, with nothing
    scheduled or started: what `scripts/job_executor.py` accepts a switch
    for, so a mistyped id is refused rather than silently switching nothing."""

    class _Recorder:
        def add_job(self, *_args, **_kwargs) -> None:
            return None

        def get_job(self, _job_id):
            return None

    probe = BackgroundScheduler()
    probe._scheduler = cast(Any, _Recorder())
    await probe._register_jobs()
    return list(probe._job_info)


async def start_scheduler() -> BackgroundScheduler:
    """Start the background scheduler."""
    scheduler = get_scheduler()
    await scheduler.start()
    return scheduler


def stop_scheduler() -> None:
    """Stop the background scheduler."""
    if _scheduler:
        _scheduler.shutdown()
