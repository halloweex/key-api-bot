"""Is what we load from KeyCRM all there is? Asked before the 09:00 digest, by a
client of its own.

`core/landing_values.py` judges the write: the rows against the answers the
journal holds. A record the loader never asked KeyCRM about is in neither, and
nor is a nested part it forgot to ask for. This judges the load. Of six lists it
asks KeyCRM

- `total`, which the newest whole list in `meta.k2_journal` should hold;
- one page at random: every id on it should be in that list, and every key of
  its records, nested ones too, in the list's own copy of the record.

Two more facts need Postgres alone, and each is a part of a question gone
missing: order lines that name no product (the orders' `products.offer`), and an
offer's stock against the sum of its warehouses (the stocks' `filter[details]`).

**What to ask is written here, not imported from the loader**: an eye that shares
the loader's constants shares its mistakes. A test holds the two together
(`tests/unit/test_load_completeness.py`), so the loader's question cannot change
without somebody looking here.

**A record created between the load and the question is not a loss.** So a
difference is only noticed (INFO) at first, and is a finding (WARN) when the next
look still sees it against a later list. There are two looks a morning: a list
loaded every hour is settled before the digest, one loaded once a day the next
day.

It never pages. What could not be judged is a WARN of its own.
Findings name ids and keys, never a value: one may be somebody's phone.
"""
from __future__ import annotations

import json
import logging
import math
import os
import random
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Dict, List, Mapping, Optional, Sequence, Tuple

from core import k2_journal

logger = logging.getLogger(__name__)

LAYER = "load_completeness"
UNWATCHED = "load_completeness_unwatched"
COMPARED = "load_completeness_compared"

PAGE = 50
MAX_SAMPLES = 10
# Under a tenth of the lines name no product; without `products.offer` none
# would name one. Fewer lines than this say nothing either way.
MIN_LINES = 20


@dataclass(frozen=True)
class Listing:
    """A whole list KeyCRM holds, by its name in the journal."""
    landing: str
    table: str
    path: str
    params: Mapping[str, str] = field(default_factory=dict)
    # Parts some record always has: KeyCRM may answer one nobody asked for as
    # empty instead of leaving it out.
    parts: Tuple[str, ...] = ()

    @property
    def name(self) -> str:
        return self.landing.replace("-", "_")


LISTINGS: Tuple[Listing, ...] = (
    Listing("products", "bronze.products", "products", {"include": "custom_fields"},
            ("custom_fields",)),
    Listing("categories", "bronze.categories", "products/categories"),
    Listing("offers", "bronze.offers", "offers"),
    # Without the loader's `filter[details]`: the breakdown it brings is taken out
    # before the journal, and `stock_breakdown` below judges it.
    Listing("stocks", "bronze.offer_stocks", "offers/stocks"),
    Listing("managers", "bronze.managers", "users"),
    Listing("expense-types", "bronze.expense_types", "order/expense-type"),
)
ORDER_LINES = ("order_lines", "bronze.order_products")
STOCK_BREAKDOWN = ("stock_breakdown", "bronze.offer_warehouse_stocks")
WATCHED: Tuple[Tuple[str, str], ...] = (
    *((one.name, one.table) for one in LISTINGS), ORDER_LINES, STOCK_BREAKDOWN)


def incomplete(name: str) -> str:
    return f"load_incomplete_{name}"


def noticed(name: str) -> str:
    return f"load_noticed_{name}"


CONDITIONS = (*(incomplete(name) for name, _table in WATCHED), UNWATCHED)
EVENTS = (*(noticed(name) for name, _table in WATCHED), COMPARED)
CLEARS: Dict[str, str] = {
    **{incomplete(name): "a look in which the load holds all KeyCRM has"
       for name, _table in WATCHED},
    UNWATCHED: "a look that judges every list",
}
HUMAN_NAMES: Dict[str, str] = {
    **{incomplete(name): f"the load is not all KeyCRM has: {name.replace('_', ' ')}"
       for name, _table in WATCHED},
    **{noticed(name): f"the load differs from KeyCRM, seen once: {name.replace('_', ' ')}"
       for name, _table in WATCHED},
    incomplete("order_lines"): "most order lines name no product",
    incomplete("stock_breakdown"): "stock by warehouse does not add up to the total",
    UNWATCHED: "loads not held to KeyCRM",
    COMPARED: "loads held to KeyCRM",
}


class Unjudged(Exception):
    """Why a list cannot be judged, in words that quote no value."""


@dataclass
class Look:
    """What was seen of one list, or of one fact of Postgres."""
    name: str
    table: str
    said: str = ""
    count: int = 0                             # records, parts or lines that are wrong
    ids: Tuple[int, ...] = ()
    loaded_at: Optional[datetime] = None
    blind: Optional[str] = None                # why it could not be judged


# ─── KeyCRM against the list we hold ─────────────────────────────────────────

_NEWEST_SQL = f"""
SELECT id, journalled_at FROM {k2_journal.JOURNAL}
WHERE live AND landing = $1 AND replayed_at IS NOT NULL ORDER BY id DESC LIMIT 1
"""
# LEFT JOIN: an answer nobody stores must fail the read, not shorten the list.
_RECORDS_SQL = f"""
SELECT p.body FROM {k2_journal.JOURNAL} j CROSS JOIN LATERAL unnest(j.payloads) AS named (sha256)
LEFT JOIN {k2_journal.PAYLOADS} p ON p.sha256 = named.sha256 WHERE j.id = $1
"""


def _opened(value: Any) -> Dict[str, Any]:
    """A record's keys; of a list, its records' keys together."""
    if isinstance(value, list):
        return {key: one for record in value if isinstance(record, dict)
                for key, one in record.items()}
    return value if isinstance(value, dict) else {}


def lacking(theirs: Any, ours: Any, under: str = "") -> List[str]:
    """The keys of KeyCRM's record that our copy does not have, by their path.
    Only a key that is absent counts. One that is null or empty on either side
    is not opened: that is a value, and it may have changed since."""
    theirs, ours = _opened(theirs), _opened(ours)
    if not theirs or not ours:
        return []
    gone = [under + key for key in theirs if key not in ours]
    for key in theirs.keys() & ours.keys():
        gone += lacking(theirs[key], ours[key], f"{under}{key}.")
    return sorted(gone)


async def _asked(client: Any, listing: Listing) -> Tuple[int, int, List[Dict[str, Any]]]:
    """KeyCRM's `total`, the page picked and its records."""
    params = dict(listing.params)
    total = (await client._request("GET", listing.path, params={**params, "limit": 1})).get("total")
    if type(total) is not int:
        raise Unjudged("KeyCRM's answer gives no total")
    page = random.randint(1, max(1, math.ceil(total / PAGE)))
    answer = await client._request("GET", listing.path,
                                   params={**params, "limit": PAGE, "page": page})
    records = answer.get("data")
    if not records and total:
        raise Unjudged(f"KeyCRM counts {total} and its page {page} is empty")
    return total, page, records or []


async def _held(listing: Listing) -> Tuple[int, datetime, Dict[int, Dict[str, Any]]]:
    """The newest list handed to the worker and answered, by the records' ids.
    A refused one counts: it is what the loader brought."""
    from core.pg import get_pool

    async with (await get_pool()).acquire() as conn:
        batch = await conn.fetchrow(_NEWEST_SQL, listing.landing)
        if batch is None:
            raise Unjudged("the journal holds no list of it")
        bodies = await conn.fetch(_RECORDS_SQL, batch["id"])
    records = [json.loads(one["body"]) for one in bodies]
    return batch["id"], batch["journalled_at"], {one["id"]: one for one in records}


async def listed(client: Any, listing: Listing) -> Look:
    total, page, theirs = await _asked(client, listing)
    batch, loaded_at, ours = await _held(listing)
    unseen = sorted(one["id"] for one in theirs if one["id"] not in ours)
    parts = {part for one in theirs for part in lacking(one, ours.get(one["id"]))}
    parts |= {part for part in listing.parts if not any(one.get(part) for one in ours.values())}
    said = f"KeyCRM counts {total} {listing.name}, the list loaded last ({batch}) holds {len(ours)}"
    if unseen:
        said += (f"; on KeyCRM's page {page} and not in it: {len(unseen)} "
                 f"(ids {', '.join(map(str, unseen[:MAX_SAMPLES]))})")
    if parts:
        said += f"; answered by KeyCRM and absent from it: {', '.join(sorted(parts))}"
    return Look(listing.name, listing.table, said, loaded_at=loaded_at,
                count=max(abs(total - len(ours)), len(unseen), len(parts)),
                ids=tuple(unseen[:MAX_SAMPLES]))


# ─── two parts of a question, read in Postgres ───────────────────────────────

_LINES_SQL = """
SELECT count(*) AS lines, count(*) FILTER (WHERE p.product_id IS NULL) AS nameless
FROM bronze.orders o JOIN bronze.order_products p ON p.order_id = o.id
WHERE o.created_at > now() - interval '1 day'
"""
# An offer KeyCRM no longer lists keeps its last stock and has no warehouses, so
# only the rows the last load wrote are held to them.
_BREAKDOWN_SQL = """
SELECT count(*) AS offers, max(s.mirrored_at) AS loaded_at,
       array_agg(s.id ORDER BY s.id) FILTER (WHERE s.quantity <> COALESCE(w.quantity, 0)) AS off
FROM bronze.offer_stocks s
LEFT JOIN (SELECT offer_id, sum(quantity) AS quantity
           FROM bronze.offer_warehouse_stocks GROUP BY 1) w ON w.offer_id = s.id
WHERE s.mirrored_at > (SELECT max(mirrored_at) FROM bronze.offer_stocks) - interval '30 minutes'
"""


async def _fact(sql: str) -> Any:
    from core.pg import get_pool

    async with (await get_pool()).acquire() as conn:
        return await conn.fetchrow(sql)


async def order_lines() -> Look:
    lines, nameless = await _fact(_LINES_SQL)
    return Look(*ORDER_LINES, f"{nameless} of {lines} lines of the last day's orders name no product",
                count=nameless if lines >= MIN_LINES and nameless * 2 > lines else 0,
                loaded_at=datetime.now(timezone.utc))         # orders come every minute


async def stock_breakdown() -> Look:
    offers, loaded_at, off = await _fact(_BREAKDOWN_SQL)
    if not offers:
        raise Unjudged("no stock is held")
    off = off or []
    return Look(*STOCK_BREAKDOWN, f"the warehouses of {len(off)} of {offers} offers do not add up "
                                  "to the offer's stock",
                count=len(off), ids=tuple(off[:MAX_SAMPLES]), loaded_at=loaded_at)


# ─── what a look says ────────────────────────────────────────────────────────

def _seen_before(one: Look, last: Mapping[str, Any]) -> bool:
    """Did the last run say the same of an older list?"""
    before = {issue["check_name"]: issue["sample_ids"] for issue in last["issues"]}
    if incomplete(one.name) in before:
        return True
    ids = before.get(noticed(one.name))
    if ids is None or not one.loaded_at:
        return False
    # Ids named both times and none the same are other records, each newer than
    # the list it was held to.
    return (one.loaded_at > datetime.fromisoformat(last["ended_at"])
            and (not ids or not one.ids or not set(ids).isdisjoint(one.ids)))


def findings(looks: Sequence[Look], last: Optional[Mapping[str, Any]]) -> List[Any]:
    """`last` is the last run that judged anything: what this check remembers."""
    from core.data_quality import IntegrityIssue, Severity

    found = []
    for one in looks:
        if one.count:
            sure = last is not None and _seen_before(one, last)
            found.append(IntegrityIssue(
                check_name=(incomplete if sure else noticed)(one.name), table_name=one.table,
                severity=Severity.WARN if sure else Severity.INFO, count=one.count,
                sample_ids=one.ids, description=one.said))
    blind = [f"{one.table}: {one.blind}" for one in looks if one.blind is not None]
    if blind:
        found.append(IntegrityIssue(
            check_name=UNWATCHED, table_name=k2_journal.JOURNAL, severity=Severity.WARN,
            count=len(blind), description="Not judged. " + "; ".join(blind)))
    judged = [one.said for one in looks if one.blind is None]
    found.append(IntegrityIssue(
        check_name=COMPARED, table_name=k2_journal.JOURNAL, severity=Severity.INFO,
        count=len(judged), description=". ".join(judged)))
    return found


def what(exc: BaseException) -> str:
    """An error by its class and the line of the check it came through. Never its
    text, which may quote a value."""
    if isinstance(exc, Unjudged):
        return str(exc)
    lines = [f"{one.name}:{one.lineno}" for one in traceback.extract_tb(exc.__traceback__)
             if os.path.basename(one.filename) in ("load_completeness.py", "load_orders.py")]
    return " in ".join([type(exc).__name__, *lines[-1:]])


async def _guarded(watched: Tuple[str, str], look: Awaitable[Look]) -> Look:
    try:
        return await look
    except Exception as exc:  # noqa: BLE001 — a WARN of its own; the others are judged
        logger.warning("load completeness: %s not judged: %s", watched[1], what(exc))
        return Look(*watched, blind=what(exc))


async def look() -> List[Look]:
    from core.keycrm import KeyCRMClient

    async with KeyCRMClient() as client:
        looks = [await _guarded((one.name, one.table), listed(client, one)) for one in LISTINGS]
    return [*looks, await _guarded(ORDER_LINES, order_lines()),
            await _guarded(STOCK_BREAKDOWN, stock_breakdown())]


async def journal(layer: str, started: datetime, issues: List[Any],
                  error: Optional[str]) -> Optional[int]:
    """The run's row, or None: a check never fails the scheduler."""
    from core import dq_journal

    ended = datetime.now(timezone.utc)
    try:
        return await dq_journal.journal_run(
            started_at=started, ended_at=ended, as_of=ended, window_start=ended.date(),
            window_end=ended.date(), layer=layer, issues=issues, discrepancies=[],
            error_message=error)
    except Exception as exc:  # noqa: BLE001
        logger.error("%s: the run was not journalled: %s", layer, what(exc))
        return None


async def run_nightly() -> Dict[str, Any]:
    """The job. Never raises. A run that judged no list is a failed one, with its
    WARNs: it moves no age and is not remembered."""
    from core import dq_journal
    from core.pg import DSN_ENV

    if not os.getenv(DSN_ENV):
        return {"skipped": f"{DSN_ENV} is not set"}
    started = datetime.now(timezone.utc)
    try:
        _newest, last = await dq_journal.last_runs(LAYER)
        looks = await look()
    except Exception as exc:  # noqa: BLE001 — no client, or no journal
        last, looks = None, [Look(*one, blind=what(exc)) for one in WATCHED]
    issues = findings(looks, last)
    blind = all(one.blind is not None for one in looks[:len(LISTINGS)])
    error = "judged no list" if blind else None
    result = {"run_id": await journal(LAYER, started, issues, error), "error": error,
              "findings": [i.check_name for i in issues if i.check_name != COMPARED]}
    logger.info("load completeness: %s", result)
    return result
