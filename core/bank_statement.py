"""The bank statement KeyCRM holds, kept hourly: the job `bank_statement_sync`
(revision 0046).

KeyCRM serves the statements of the bank accounts connected to it as
`GET /payments/external-transactions`: every operation, both ways, from
2023-12-01 on. Its API has no other door to the business's costs: no payment
journal, no general expenses, no supplier receipts (read 2026-12-08, the
whole OpenAPI document). This job keeps the statement in
`bronze.bank_transactions`, as served. Which expense an operation is, is not
decided here.

WHAT A RUN DOES

1. Pulls every operation that reached KeyCRM in the last `REPULL_DAYS` days
   (`filter[created_between]`, the one date filter KeyCRM takes here), and
   upserts it: new ones, and KeyCRM's later changes to recent ones.
2. Asks KeyCRM how many operations it holds in all, and compares that with
   the table. Equal, and the run is done: two or three requests an hour.
3. Unequal (the first runs, or an operation lost or deleted): it walks the
   calendar months of `created_at`, in UTC as KeyCRM dates them. Months the
   table holds nothing for go first, newest first, then the others, newest
   first. A month's first page says how many KeyCRM holds for it; equal to
   the table's count, it is skipped, and unequal, every page of it is read
   and upserted. A month read whole, whose rows add up to what KeyCRM said
   it holds, also loses the rows KeyCRM no longer lists (`write_page`). An
   empty answer deletes nothing.

No cursor is stored. The counts are the progress: a run that stops anywhere
leaves rows a later run counts and skips.

WHAT IT COSTS

KeyCRM allows 20 requests a minute per API key, and the order sync, the
reconciliation and the shop's bot share this key. So the job waits
`PAGE_PAUSE_S` (6 s) before every request after its first, ten a minute at
most, and asks at most `PAGES_PER_RUN` (60) pages a run, six minutes. A
month is started only with `MONTH_PAGES` (25) pages of the budget left: no
month has held 1 200 operations, so a started month is read whole. The
history lands over about a dozen hourly runs.
The hour of 05 Kyiv is skipped: the 05:15 refresh and the 05:30
reconciliation are KeyCRM's heaviest users.

FAILURE

A failure becomes the run's stamp in `meta.mirror_state` (`STATE_ROW`) and
its result's `error`, never an exception, as the Meta import's does
(`core/ad_spend.py`). A row KeyCRM serves that cannot be kept (no id, no
amount, no date, a currency that is not three letters) fails the run, naming
its id and field: a change of KeyCRM's contract is for a person to read, not
for the import to step round. `/api/health` publishes the stamp as
`bank_statement`, ages and the error's class, never its text, and the canary
warns as `bank_statement_sync_failing` (`bot/canary.py`).

It takes no heavy lock: it reads KeyCRM and writes only its own table.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

JOB_ID = "bank_statement_sync"
#: The job's row in `meta.mirror_state`.
STATE_ROW = "bronze.bank_transactions"
#: The first month KeyCRM holds an operation for: its first order is
#: 2023-12-02, and the oldest operation reached it on 2023-12-03.
HISTORY_FROM = date(2023, 12, 1)
PAGE_SIZE = 50
#: The days of `created_at` pulled again on every run.
REPULL_DAYS = 7
#: The wait before every request after a run's first: ten a minute, half of
#: KeyCRM's 20 per key, which the order sync shares.
PAGE_PAUSE_S = 6.0
#: The most requests one run makes.
PAGES_PER_RUN = 60
#: The budget a month needs before it is started: no month has held 1 200
#: operations (24 pages), so a started month is read whole.
MONTH_PAGES = 25
#: The minute of every hour the job fires, and the Kyiv hours it skips.
RUN_MINUTE = 23
SKIPPED_HOURS = (5,)
STATEMENT_TIMEOUT = "30s"
ACQUIRE_TIMEOUT_S = 20
CREATED_FILTER = "filter[created_between]"

_CURRENCY = re.compile(r"^[A-Z]{3}$")
_ERROR_CLASS = re.compile(r"([A-Za-z_][A-Za-z0-9_]*):")

Sleep = Callable[[float], Awaitable[Any]]


class StatementRefused(ValueError):
    """An operation KeyCRM served that this table cannot keep as it is."""

    def __init__(self, transaction_id: Any, field: str, value: Any):
        self.transaction_id = transaction_id
        self.field = field
        super().__init__(f"bank operation {transaction_id!r}: {field} is "
                         f"{type(value).__name__} {str(value)[:40]!r}")


# ─── What KeyCRM serves ──────────────────────────────────────────────────────


@dataclass(frozen=True)
class Operation:
    """One operation as the table keeps it."""

    id: int
    uuid: Optional[str]
    source_uuid: Optional[str]
    gateway_id: int
    amount: Decimal
    currency: str
    description: Optional[str]
    transaction_date: datetime
    is_archived: bool
    payments_data: Optional[str]
    payload: Optional[str]
    created_at: datetime
    updated_at: Optional[datetime]


def _when(value: Any) -> Optional[datetime]:
    """KeyCRM's timestamp, UTC: `2026-12-08T08:31:13.000000Z`, or the
    documented `2020-05-16 17:00:07`. A naive one is UTC, as KeyCRM's API
    says all its times are. None for an absent value; ValueError for one that
    is not a time."""
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError(value)
    parsed = datetime.fromisoformat(value.strip())
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _int(raw: Dict[str, Any], field: str, *, positive: bool = False) -> int:
    value = raw.get(field)
    if isinstance(value, bool) or not isinstance(value, int) or (positive and value <= 0):
        raise StatementRefused(raw.get("id"), field, value)
    return value


def _amount(raw: Dict[str, Any]) -> Decimal:
    """The amount as written, never through a binary float: `str()` of the
    float KeyCRM's JSON parsed to is its shortest exact spelling."""
    value = raw.get("amount")
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise StatementRefused(raw.get("id"), "amount", value)
    try:
        amount = Decimal(str(value).strip())
    except InvalidOperation:
        raise StatementRefused(raw.get("id"), "amount", value) from None
    if not amount.is_finite() or abs(amount) >= Decimal("1e12"):
        raise StatementRefused(raw.get("id"), "amount", value)
    return amount


def _text(raw: Dict[str, Any], field: str) -> Optional[str]:
    value = raw.get(field)
    if value is None:
        return None
    if not isinstance(value, (str, int)) or isinstance(value, bool):
        raise StatementRefused(raw.get("id"), field, value)
    return str(value).replace("\x00", "")


def _json(value: Any) -> Optional[str]:
    return None if value is None else json.dumps(value, ensure_ascii=False)


def parse_row(raw: Dict[str, Any]) -> Operation:
    """One served operation, checked. Raises `StatementRefused` naming the
    operation and the field that cannot be kept."""
    if not isinstance(raw, dict):
        raise StatementRefused(None, "row", raw)
    currency = raw.get("currency")
    if not isinstance(currency, str) or not _CURRENCY.match(currency):
        raise StatementRefused(raw.get("id"), "currency", currency)
    archived = raw.get("is_archived")
    if archived is not None and not isinstance(archived, bool):
        raise StatementRefused(raw.get("id"), "is_archived", archived)
    stamps: Dict[str, Optional[datetime]] = {}
    for field in ("transaction_date", "created_at", "updated_at"):
        try:
            stamps[field] = _when(raw.get(field))
        except ValueError:
            raise StatementRefused(raw.get("id"), field, raw.get(field)) from None
    for field in ("transaction_date", "created_at"):
        if stamps[field] is None:
            raise StatementRefused(raw.get("id"), field, raw.get(field))
    transaction_date = stamps["transaction_date"]
    created_at = stamps["created_at"]
    assert transaction_date is not None and created_at is not None
    description = _text(raw, "description")
    return Operation(
        id=_int(raw, "id", positive=True),
        uuid=_text(raw, "uuid"),
        source_uuid=_text(raw, "source_uuid"),
        gateway_id=_int(raw, "gateway_id"),
        amount=_amount(raw),
        currency=currency,
        description=description,
        transaction_date=transaction_date,
        is_archived=bool(archived),
        payments_data=_json(raw.get("payments_data")),
        payload=_json(raw.get("payload")),
        created_at=created_at,
        updated_at=stamps["updated_at"],
    )


# ─── Which months ────────────────────────────────────────────────────────────


def month_start(day: date) -> date:
    return day.replace(day=1)


def next_month(day: date) -> date:
    return (day.replace(day=28) + timedelta(days=4)).replace(day=1)


def months(first: date, last: date) -> List[date]:
    """The first day of every calendar month from `first`'s to `last`'s,
    oldest first."""
    out: List[date] = []
    start = month_start(first)
    while start <= last:
        out.append(start)
        start = next_month(start)
    return out


def month_order(all_months: Sequence[date], held: Dict[date, int]) -> List[date]:
    """The order a run asks about months in: those the table holds nothing
    for, newest first, then the rest, newest first. A backfill thereby
    spends its budget on months it has not read, not on recounting those it
    has."""
    newest_first = sorted(all_months, reverse=True)
    return ([m for m in newest_first if not held.get(m)]
            + [m for m in newest_first if held.get(m)])


def between(first: datetime, last: datetime) -> str:
    """`filter[created_between]`'s value: two UTC times, inclusive."""
    fmt = "%Y-%m-%d %H:%M:%S"
    return f"{first.astimezone(timezone.utc).strftime(fmt)}, {last.astimezone(timezone.utc).strftime(fmt)}"


def month_window(month: date) -> Tuple[datetime, datetime]:
    """A calendar month, UTC, as the bounds of a half-open interval."""
    first = datetime.combine(month, time(0), tzinfo=timezone.utc)
    return first, datetime.combine(next_month(month), time(0), tzinfo=timezone.utc)


def month_filter(month: date) -> str:
    first, after = month_window(month)
    return between(first, after - timedelta(seconds=1))


# ─── What is written ─────────────────────────────────────────────────────────

_COLUMNS = ("id", "uuid", "source_uuid", "gateway_id", "amount", "currency", "description",
            "transaction_date", "is_archived", "payments_data", "payload", "created_at",
            "updated_at")

_UPSERT_SQL = """
INSERT INTO bronze.bank_transactions
    (id, uuid, source_uuid, gateway_id, amount, currency, description, transaction_date,
     is_archived, payments_data, payload, created_at, updated_at, fetched_at)
SELECT r.id, r.uuid, r.source_uuid, r.gateway_id, r.amount, r.currency, r.description,
       r.transaction_date, r.is_archived, r.payments_data::jsonb, r.payload::jsonb,
       r.created_at, r.updated_at, now()
FROM unnest($1::integer[], $2::text[], $3::text[], $4::integer[], $5::numeric[],
            $6::text[], $7::text[], $8::timestamptz[], $9::boolean[], $10::text[],
            $11::text[], $12::timestamptz[], $13::timestamptz[])
     AS r(id, uuid, source_uuid, gateway_id, amount, currency, description,
          transaction_date, is_archived, payments_data, payload, created_at, updated_at)
ON CONFLICT (id) DO UPDATE SET
    uuid = EXCLUDED.uuid,
    source_uuid = EXCLUDED.source_uuid,
    gateway_id = EXCLUDED.gateway_id,
    amount = EXCLUDED.amount,
    currency = EXCLUDED.currency,
    description = EXCLUDED.description,
    transaction_date = EXCLUDED.transaction_date,
    is_archived = EXCLUDED.is_archived,
    payments_data = EXCLUDED.payments_data,
    payload = EXCLUDED.payload,
    created_at = EXCLUDED.created_at,
    updated_at = EXCLUDED.updated_at,
    fetched_at = EXCLUDED.fetched_at
"""

# The rows of a month KeyCRM, asked for the whole of it, no longer lists.
_PRUNE_SQL = """
DELETE FROM bronze.bank_transactions
WHERE created_at >= $1 AND created_at < $2 AND id <> ALL($3::integer[])
"""

_COUNT_SQL = "SELECT count(*) FROM bronze.bank_transactions"

_MONTHS_SQL = """
SELECT date_trunc('month', created_at AT TIME ZONE 'UTC')::date AS month, count(*) AS n
FROM bronze.bank_transactions GROUP BY 1
"""


async def _pool() -> Any:
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    return pool


async def write_page(pool: Any, operations: Sequence[Operation], *,
                     prune: Optional[Tuple[datetime, datetime, Sequence[int]]] = None) -> int:
    """Upsert one page of operations, in one transaction. `prune`, for a
    month read whole and adding up: its bounds and every id KeyCRM listed in
    it; the month's other rows are deleted in the same transaction. Returns
    the rows upserted."""
    by_id = {op.id: op for op in operations}  # one row per id: an upsert may not touch a row twice
    rows = list(by_id.values())
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            if rows:
                await conn.execute(_UPSERT_SQL, *[[getattr(r, c) for r in rows] for c in _COLUMNS])
            if prune is not None:
                first, after, ids = prune
                await conn.execute(_PRUNE_SQL, first, after, list(ids))
    return len(rows)


async def held_counts(pool: Any) -> Tuple[int, Dict[date, int]]:
    """What the table holds: in all, and per UTC month of `created_at`."""
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        total = await conn.fetchval(_COUNT_SQL)
        by_month = {r["month"]: int(r["n"]) for r in await conn.fetch(_MONTHS_SQL)}
    return int(total or 0), by_month


# ─── Asking KeyCRM ───────────────────────────────────────────────────────────


class Pager:
    """The run's requests: at most `limit`, `pause` seconds apart."""

    def __init__(self, api: Any, limit: int, *, pause: float = PAGE_PAUSE_S,
                 sleep: Sleep = asyncio.sleep):
        self.api = api
        self.limit = limit
        self.pause = pause
        self.sleep = sleep
        self.used = 0

    @property
    def left(self) -> int:
        return self.limit - self.used

    async def ask(self, params: Dict[str, Any]) -> Dict[str, Any]:
        if self.used >= self.limit:
            raise RuntimeError("the run's request budget is spent")
        if self.used:
            await self.sleep(self.pause)
        self.used += 1
        answer = await self.api.get_external_transactions(params)
        if not isinstance(answer, dict) or not isinstance(answer.get("data"), list):
            raise StatementRefused(None, "page", answer)
        return answer


def _total(answer: Dict[str, Any]) -> int:
    value = answer.get("total")
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise StatementRefused(None, "total", value)
    return value


def _last_page(answer: Dict[str, Any]) -> int:
    value = answer.get("last_page")
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 1


@dataclass
class Window:
    """What reading one `created_between` window gave."""

    rows: int = 0
    total: int = 0
    ids: Optional[List[int]] = None
    whole: bool = False


async def read_window(pool: Any, pager: Pager, value: str, *, first_page: Optional[Dict[str, Any]] = None,
                      prune: Optional[Tuple[datetime, datetime]] = None) -> Window:
    """Every page of one `created_between` window, each upserted as it
    comes. `first_page`: page 1, already asked. `prune`: the window's
    bounds, to delete what KeyCRM no longer lists once the whole of it was
    read and adds up. Stops early, `whole` False, when the budget runs out."""
    out = Window(ids=[])
    page = 1
    answer = first_page
    while True:
        if answer is None:
            if pager.left <= 0:
                return out
            answer = await pager.ask({CREATED_FILTER: value, "limit": PAGE_SIZE, "page": page})
        out.total = _total(answer)
        operations = [parse_row(raw) for raw in answer["data"]]
        assert out.ids is not None
        out.ids.extend(op.id for op in operations)
        last = page >= _last_page(answer) or not operations
        whole = last and len(set(out.ids)) == out.total and out.total > 0
        out.rows += await write_page(
            pool, operations,
            prune=(prune[0], prune[1], sorted(set(out.ids))) if prune and whole else None)
        if last:
            out.whole = len(set(out.ids)) == out.total
            return out
        page += 1
        answer = None


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


async def reconcile(pool: Any, pager: Pager, now: datetime) -> Dict[str, Any]:
    """Step 2 and 3 of a run: the totals compared, and the months that
    differ read again while the budget lasts."""
    answer = await pager.ask({"limit": 1, "page": 1})
    keycrm_total = _total(answer)
    held_total, held = await held_counts(pool)
    result: Dict[str, Any] = {"keycrm_total": keycrm_total, "held_before": held_total,
                              "months_read": 0, "months_checked": 0, "rows": 0}
    if keycrm_total == held_total:
        result["complete"] = True
        return result
    result["complete"] = False
    for month in month_order(months(HISTORY_FROM, now.date()), held):
        if pager.left < MONTH_PAGES:
            break
        value = month_filter(month)
        first = await pager.ask({CREATED_FILTER: value, "limit": PAGE_SIZE, "page": 1})
        result["months_checked"] += 1
        if _total(first) == held.get(month, 0):
            continue
        window = await read_window(pool, pager, value, first_page=first,
                                   prune=month_window(month))
        result["months_read"] += 1
        result["rows"] += window.rows
        result.setdefault("months", []).append(
            {"month": month.isoformat()[:7], "keycrm": window.total,
             "held": held.get(month, 0), "whole": window.whole})
    return result


# ─── The run ─────────────────────────────────────────────────────────────────


def describe(exc: BaseException) -> str:
    """`Class: message`, as the stamp and the result carry it. KeyCRM's key
    never reaches a message: it travels in a header."""
    return f"{type(exc).__name__}: {exc}"[:2000]


async def stamp(pool: Any, failure: Optional[BaseException], rows: int) -> None:
    """The run's verdict in `meta.mirror_state`, with the mirror's own
    statements. A stamp that cannot be written is logged and nothing more."""
    from core.pg_landing import RECORD_FAILURE_SQL, WATERMARK_OK_SQL

    try:
        async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
            if failure is None:
                await conn.execute(WATERMARK_OK_SQL, STATE_ROW, rows)
            else:
                await conn.execute(RECORD_FAILURE_SQL, STATE_ROW, describe(failure))
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — a double fault, logged
        logger.error("Bank statement import: the run could not be stamped either: %s",
                     describe(exc))


def configured() -> bool:
    """KeyCRM's key and Postgres: what a run needs."""
    return bool(os.getenv("KEYCRM_API_KEY", "").strip()) and bool(os.getenv("KS_PG_DSN", "").strip())


async def run_sync(*, api: Any = None, now: Optional[datetime] = None,
                   sleep: Sleep = asyncio.sleep, pages: int = PAGES_PER_RUN) -> Dict[str, Any]:
    """Pull the recent days, compare the totals, read the months that
    differ, and stamp the run. Never raises, a cancellation apart. `api` is
    the tests' fake KeyCRM (anything with `get_external_transactions`)."""
    if api is None and not os.getenv("KEYCRM_API_KEY", "").strip():
        return {"skipped": "KEYCRM_API_KEY is not set"}
    if not os.getenv("KS_PG_DSN", "").strip():
        return {"skipped": "KS_PG_DSN is not set"}
    try:
        pool = await _pool()
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — no store, no stamp: the health block says it
        logger.error("Bank statement import: Postgres cannot be asked: %s", describe(exc))
        return {"error": describe(exc)}

    at = now or utc_now()
    result: Dict[str, Any] = {"rows": 0}
    failure: Optional[BaseException] = None
    if api is None:
        from core.keycrm import KeyCRMClient

        context: Any = KeyCRMClient()
    else:
        context = contextlib.nullcontext(api)
    async with context as client:
        pager = Pager(client, pages, sleep=sleep)
        try:
            recent = await read_window(
                pool, pager, between(at - timedelta(days=REPULL_DAYS), at + timedelta(days=1)))
            result["recent"] = recent.rows
            result["rows"] += recent.rows
            if pager.left > 0:
                checked = await reconcile(pool, pager, at)
                result["rows"] += checked.pop("rows")
                result.update(checked)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — stamped; the next run starts over
            failure = exc
            result["error"] = describe(exc)
            # A refused row names itself; anything else gets its traceback.
            logger.error("Bank statement import failed: %s", result["error"],
                         exc_info=None if isinstance(exc, StatementRefused) else exc)
        result["requests"] = pager.used
    try:
        result["held"], _ = await held_counts(pool)
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001 — the count is a courtesy of the result
        pass
    await stamp(pool, failure, int(result.get("held") or 0))
    (logger.warning if failure is not None else logger.info)("Bank statement import: %s", result)
    return result


# ─── What /api/health publishes ──────────────────────────────────────────────

_STATE_SQL = """
SELECT EXTRACT(EPOCH FROM now() - last_ok_at)::bigint        AS ok_age,
       EXTRACT(EPOCH FROM now() - last_attempted_at)::bigint AS attempt_age,
       failures_since_ok, last_error, last_rows
FROM meta.mirror_state WHERE table_name = $1
"""


def error_class(last_error: Optional[str]) -> Optional[str]:
    """The class name a stamp's `last_error` starts with, or None."""
    match = _ERROR_CLASS.match(last_error or "")
    return match.group(1) if match else None


async def health_state(pool: Any) -> Dict[str, Any]:
    """The stamp, for `/api/health`: ages in seconds, the runs failed in a
    row, the last error's class (never its text), and the rows held at the
    last successful run."""
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        row = await conn.fetchrow(_STATE_SQL, STATE_ROW)
    if row is None:
        return {"last_ok_age_s": None, "last_attempt_age_s": None, "failures_since_ok": 0,
                "last_error_class": None, "rows": None}
    failures = int(row["failures_since_ok"] or 0)
    return {
        "last_ok_age_s": row["ok_age"],
        "last_attempt_age_s": row["attempt_age"],
        "failures_since_ok": failures,
        "last_error_class": error_class(row["last_error"]) if failures else None,
        "rows": row["last_rows"],
    }
