"""Does every order touched in KeyCRM reach us, with its status and its total?
Asked every hour, by a client of its own.

The 05:30 reconciliation asks it of 90 days, once a night. This asks it of the
last three hours, so an order the loader's window or filter misses is heard of
the same morning.

**An order is judged by its own stamps**, which carry an offset. How KeyCRM reads
the zone of its `*_between` filters nobody has verified: its docs say UTC, and
the loader writes Kyiv time at one end. So the window here is written in UTC and
ends a day ahead. Read in Kyiv's zone or in KeyCRM's own +04:00 it only starts
earlier, and the orders that brings are judged too. One touched in the last
quarter of an hour is not: the loader may not have come to it yet.

**Wrong once is remembered, wrong twice pages.** An order may move between the two
reads. The memory is the last run's own findings: `load_orders_noticed` (INFO)
names the ids, and one still wrong an hour later is `load_orders_wrong`
(CRITICAL).

Nothing deletes from `app.data_quality_*`, so a look with nothing to say writes no
row while the last one is under six hours old: about four a day, not 24.
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, AbstractSet, Dict, FrozenSet, List, Mapping, Optional, Tuple

from core.load_completeness import journal, what

logger = logging.getLogger(__name__)

LAYER = "load_orders"
WRONG = "load_orders_wrong"
NOTICED = "load_orders_noticed"
UNWATCHED = "load_orders_unwatched"
TABLE = "bronze.orders"

CONDITIONS = (WRONG, UNWATCHED)
EVENTS = (NOTICED,)
CLEARS: Dict[str, str] = {
    WRONG: "a look in which every order named is as KeyCRM has it",
    UNWATCHED: "a look that reads KeyCRM and the table",
}
HUMAN_NAMES: Dict[str, str] = {
    WRONG: "orders missing or not as KeyCRM has them, two hours running",
    NOTICED: "orders not as KeyCRM has them, seen once",
    UNWATCHED: "the last hours' orders were not held to KeyCRM",
}

REACH = timedelta(hours=3)
SETTLES = timedelta(minutes=15)
AHEAD = timedelta(days=1)
QUIET = timedelta(hours=6)
# Ids a finding names, and so the most of them remembered, told again and asked for
# one by one: the page of a larger loss counts these alone.
NAMED = 20

WINDOWS = ("filter[created_between]", "filter[updated_between]")
# All the writer reads of an order, or it could not be asked what it refuses.
INCLUDE = "products.offer,manager,buyer,expenses"


def instant(stamp: Any) -> Optional[datetime]:
    """A KeyCRM stamp, or None for one nobody can read. Without an offset it is
    UTC, as the reconciliation reads it."""
    try:
        at = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
    except ValueError:
        return None
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def ours(order: Dict[str, Any]) -> bool:
    """Should we hold this order at all? The reconciliation's rules: a source we
    sync, a date, and nothing the orders' chain refuses."""
    from core.pg_orders_write import payload_refusal
    from core.reconciliation_io import ACTIVE_SOURCES

    return (order.get("source_id") in ACTIVE_SOURCES
            and instant(order.get("ordered_at")) is not None
            and payload_refusal(order) is None)


def settled(order: Mapping[str, Any], now: datetime) -> bool:
    """Has the loader had its time? One with no stamp to read counts as settled:
    a second look judges it before anybody is told."""
    stamps = [at for at in map(instant, (order.get("created_at"), order.get("updated_at"))) if at]
    return not stamps or max(stamps) <= now - SETTLES


def fault(order: Mapping[str, Any], stored: Optional[Mapping[str, Any]]) -> Optional[str]:
    if stored is None:
        return "not in the table"
    status = order.get("status_id")
    if status is None:
        status = (order.get("status") or {}).get("id")
    if (status or 0) != stored["status_id"]:
        return "another status"
    # Over half a kopeck: a total is rounded to the kopeck when it is stored.
    if abs(float(order.get("grand_total") or 0) - float(stored["grand_total"])) > 0.006:
        return "another total"
    return None


@dataclass
class Look:
    judged: int = 0
    wrong: Dict[int, str] = field(default_factory=dict)       # by id, what is wrong
    unsettled: Tuple[int, ...] = ()        # remembered, and touched again just now


async def look(client: Any, now: datetime, remembered: AbstractSet[int]) -> Look:
    """KeyCRM first, then our rows: what was loaded in between is only newer."""
    from core.keycrm import KeyCRMAPIError
    from core.pg import get_pool

    window = f"{now - REACH:%Y-%m-%d %H:%M:%S}, {now + AHEAD:%Y-%m-%d %H:%M:%S}"
    orders: Dict[int, Dict[str, Any]] = {}
    for which in WINDOWS:
        async for page in client.paginate("order", {"include": INCLUDE, which: window}):
            orders.update((one["id"], one) for one in page)
    for one in sorted(remembered - orders.keys()):
        try:
            orders[one] = await client.get_order(one, include=INCLUDE)
        except KeyCRMAPIError as exc:
            if exc.status_code != 404:          # deleted there: nothing to hold
                raise
    due = {i: order for i, order in orders.items() if ours(order)}
    judged = {i: order for i, order in due.items() if settled(order, now)}
    async with (await get_pool()).acquire() as conn:
        rows = {row["id"]: row for row in await conn.fetch(
            f"SELECT id, status_id, grand_total FROM {TABLE} WHERE id = ANY($1::int[])",
            list(judged))}
    faults = {i: fault(order, rows.get(i)) for i, order in judged.items()}
    return Look(len(judged), {i: why for i, why in faults.items() if why},
                tuple(sorted(remembered & (due.keys() - judged.keys()))))


def _finding(name: str, severity: Any, faults: Mapping[int, str], said: str) -> Any:
    from core.data_quality import IntegrityIssue

    kinds: Dict[str, List[int]] = {}
    for one, why in sorted(faults.items()):
        kinds.setdefault(why, []).append(one)
    return IntegrityIssue(
        check_name=name, table_name=TABLE, severity=severity, count=len(faults),
        sample_ids=tuple(sorted(faults)[:NAMED]),
        description=said + "; ".join(
            f"{why}: {len(ids)} (ids {', '.join(map(str, ids[:NAMED]))})"
            for why, ids in kinds.items()))


def findings(seen: Look, remembered: AbstractSet[int]) -> List[Any]:
    from core.data_quality import Severity

    again = {one: why for one, why in seen.wrong.items() if one in remembered}
    once = {one: why for one, why in seen.wrong.items() if one not in remembered}
    once.update(dict.fromkeys(seen.unsettled, "touched again, not judged yet"))
    found = []
    if again:
        found.append(_finding(WRONG, Severity.CRITICAL, again,
                              "Orders KeyCRM has and we do not, or not as it has them, at two "
                              "looks an hour apart. "))
    if once:
        found.append(_finding(NOTICED, Severity.INFO, once, "To be looked at again in an hour. "))
    return found


# ─── the hour ────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Hour:
    """One run, as the scheduler pages and resolves by it."""
    issues: List[Any]
    error: Optional[str]
    result: Dict[str, Any]
    run_id: Optional[int] = None
    held: Tuple[str, ...] = ()             # conditions this look could not settle


def _remembered(last: Optional[Mapping[str, Any]]) -> FrozenSet[int]:
    return frozenset(one for issue in (last["issues"] if last else ())
                     if issue["check_name"] in (WRONG, NOTICED) for one in issue["sample_ids"])


def _row_owed(newest: Optional[Mapping[str, Any]], now: datetime) -> bool:
    """Does a look with nothing to say write its row? After a run that said
    something, which it closes, and every six hours."""
    return (newest is None or bool(newest["error_message"])
            or newest["integrity_issues_count"] > 0
            or now - datetime.fromisoformat(newest["started_at"]) >= QUIET)


async def run_hourly() -> Hour:
    """The job. Never raises. A look that failed is a failed run with its WARN:
    it settles nothing, and what the last good one remembered stays."""
    from core import dq_journal
    from core.data_quality import IntegrityIssue, Severity
    from core.keycrm import KeyCRMClient
    from core.pg import DSN_ENV

    if not os.getenv(DSN_ENV):
        skipped = f"{DSN_ENV} is not set"
        return Hour([], skipped, {"skipped": skipped})
    now = datetime.now(timezone.utc)
    newest, seen, error = None, Look(), None
    try:
        newest, last = await dq_journal.last_runs(LAYER)
        remembered = _remembered(last)
        async with KeyCRMClient() as client:
            seen = await look(client, now, remembered)
        issues = findings(seen, remembered)
    except Exception as exc:  # noqa: BLE001 — a failed run, told in the digest
        error = f"judged nothing: {what(exc)}"
        issues = [IntegrityIssue(check_name=UNWATCHED, table_name=TABLE, severity=Severity.WARN,
                                 count=1, description=f"The last hours' orders were not judged: "
                                                      f"{what(exc)}")]
    run_id = None
    if issues or _row_owed(newest, now):
        run_id = await journal(LAYER, now, issues, error)
    result = {"run_id": run_id, "judged": seen.judged, "error": error,
              "findings": {i.check_name: i.count for i in issues}}
    logger.info("load orders: %s", result)
    return Hour(issues, error, result, run_id, (WRONG,) if seen.unsettled else ())
