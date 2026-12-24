"""One night of ClickHouse's copy (`core/ch_rust_shadow.py`), its stores faked.

`Night` is what Postgres and ClickHouse hold and when each was written. The
judge reads it at its own four reads; everything between them and the
journal's door runs as production runs it. `run_the_job` is the scheduler's
job over the same night, its pages and resolutions read at `core.alerting`
(`tests/helpers/recon_chains_alerts.py`).

The reads themselves, against a real Postgres and ClickHouse, are К1's
harness: `tests/integration/test_rust_k1_ch_sync.py`.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Set, Tuple
from unittest.mock import patch

from core import ch_rust_shadow
from core.ch_rust_shadow import (
    GOLD_SHIP, GOLD_STAMP, LAYER, SHIPS, SILVER_SHIP, SILVER_STAMP, Snapshot, State,
)
from core.pg_gold import GOLD_COLUMNS
from tests.helpers.recon_chains_alerts import alert_boundary

GROUP = f"dq:{LAYER}"
# 01:15 in Kyiv, a slot in the middle of the night's own day.
NOW = datetime(2026, 11, 27, 23, 15, tzinfo=timezone.utc)
DAY = date(2026, 11, 27)


def orders(n: int = 3, changed: Optional[int] = None) -> List[Tuple[Any, ...]]:
    """`n` orders, one of them with another total."""
    return [(i, 1, 4, Decimal("101.00") if i == changed else Decimal("100.00"))
            for i in range(1, n + 1)]


def cell(revenue: str = "100.00", source: Optional[int] = None, day: date = DAY,
         **values: Any) -> Tuple[Any, ...]:
    row: Dict[str, Any] = dict(
        date=day, sales_type="retail", source_id=source, revenue=Decimal(revenue),
        orders_count=1, unique_customers=1, new_customers=1, returning_customers=0,
        returns_count=0, returns_revenue=Decimal("0"), avg_order_value=Decimal(revenue))
    row.update(values)
    return tuple(row[c] for c in GOLD_COLUMNS)


def gold_day() -> List[Tuple[Any, ...]]:
    """One day in both grains."""
    return [cell(), cell(source=4)]


@dataclass
class Night:
    """Equal stores: Silver rebuilt an hour ago, the copy shipped 20 minutes
    ago and Gold derived from each. A test changes one thing."""
    now: datetime = NOW
    silver: List[Tuple[Any, ...]] = field(default_factory=orders)
    gold: List[Tuple[Any, ...]] = field(default_factory=gold_day)
    copy_silver: List[Tuple[Any, ...]] = field(default_factory=orders)
    copy_gold: List[Tuple[Any, ...]] = field(default_factory=gold_day)
    # Each state row's last success, in minutes from `now`; None: no row.
    written: Dict[str, Optional[float]] = field(default_factory=lambda: {
        SILVER_STAMP: -60, GOLD_STAMP: -59.9, SILVER_SHIP: -20, GOLD_SHIP: -19.9})
    failing: Dict[str, Tuple[int, str]] = field(default_factory=dict)
    switch: Optional[str] = "rust"
    # A store that does not answer: what reading it raises.
    postgres: Optional[Exception] = None
    clickhouse: Optional[Exception] = None
    # Ships that land while the copy is read, in minutes from `now`.
    landing: Dict[str, float] = field(default_factory=dict)
    # Whether tonight is journalled already, or what asking that raises.
    judged: Any = False
    journal_down: Optional[Exception] = None
    journalled: List[Dict[str, Any]] = field(default_factory=list)
    reads: List[str] = field(default_factory=list)

    def at(self, minutes: Optional[float]) -> Optional[datetime]:
        return None if minutes is None else self.now + timedelta(minutes=minutes)

    def states(self) -> Dict[str, State]:
        out = {}
        for name, minutes in self.written.items():
            failures, error = self.failing.get(name, (0, ""))
            if minutes is not None or failures:
                out[name] = State(self.at(minutes), failures, error or None)
        return out

    def snapshot(self) -> Snapshot:
        return Snapshot(now=self.now, states=self.states(), switch=self.switch,
                        silver=self.silver, gold=self.gold)

    def names(self) -> List[str]:
        """What the night's one journalled run found."""
        [run] = self.journalled
        return [i.check_name for i in run["issues"]]

    def install(self, monkeypatch) -> "Night":
        # An address nothing listens on: a read this does not fake is refused.
        monkeypatch.setenv("KS_PG_DSN", "postgresql://nobody:x@127.0.0.1:1/none")
        monkeypatch.setenv("KS_CH_URL", "http://127.0.0.1:1")

        async def read_snapshot():
            self.reads.append("postgres")
            if self.postgres is not None:
                raise self.postgres
            return self.snapshot()

        async def read_copy():
            self.reads.append("clickhouse")
            if self.clickhouse is not None:
                raise self.clickhouse
            return self.copy_silver, self.copy_gold

        async def ship_stamps():
            return {name: self.at(self.landing.get(name, self.written[name]))
                    for name in SHIPS}

        async def judged_since(at):
            if isinstance(self.judged, Exception):
                raise self.judged
            return self.judged

        async def journal_run(**run):
            if self.journal_down is not None:
                raise self.journal_down
            self.journalled.append(run)
            return len(self.journalled)

        for name, fake in (("read_snapshot", read_snapshot), ("read_copy", read_copy),
                           ("ship_stamps", ship_stamps), ("judged_since", judged_since)):
            monkeypatch.setattr(ch_rust_shadow, name, fake)
        monkeypatch.setattr("core.dq_journal.journal_run", journal_run)
        return self


@dataclass
class JobRun:
    result: Dict[str, Any]           # what `/api/jobs` shows
    pages: List[List[str]]           # each page's conditions
    held: Optional[Set[str]]         # what the resolution kept firing; None: no resolution


async def run_the_job(*, final: bool = False, requested: bool = False) -> JobRun:
    """The scheduler's `rust_shadow_check`, over the installed night: `final`
    is the 04:55 slot, `requested` a person's own trigger."""
    from core.alerting import ALERT_REQUESTED
    from core.scheduler import BackgroundScheduler

    token = ALERT_REQUESTED.set(requested)
    try:
        with alert_boundary() as alerts, \
             patch.object(ch_rust_shadow, "ends_the_night", return_value=final):
            result = await BackgroundScheduler()._run_rust_shadow_check()
    finally:
        ALERT_REQUESTED.reset(token)
    assert {page.group for page in alerts.pages} <= {GROUP}
    return JobRun(result, [page.conditions for page in alerts.pages], alerts.held(GROUP))
