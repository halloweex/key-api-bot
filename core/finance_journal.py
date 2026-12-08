"""KeyCRM's payment journal, the entries no order carries, kept nightly: the
job `finance_journal_sync` (revision 0047).

KeyCRM's public API has no general expenses (its support, 2026-12-08: the
feature request FR-2169, with no date). The web cabinet keeps them in its
payment journal, which answers an employee's session only; the owner chose
that day to read it through a KeyCRM user of their own with view rights
only, the robot (`core/keycrm_cabinet.py`). This job keeps the journal's four
kinds no order carries in `bronze.finance_payments`, as the cabinet's own
filter names them (`KINDS`): `global`, the general expenses and incomes;
`source`, a sales channel's expenses; `balance_adjustment`; `transfer`. Not
the order payments and the order expenses: they belong to orders, the order
expenses land through the public API (`bronze.expenses`), and an order
payment embeds the whole order with the client's phone. Which expense type an
entry is, KeyCRM says (`expense_type_id`); nothing is decided here.

WHAT A RUN DOES

It logs in as the robot and reads each kind whole, `PAGE_SIZE` entries a page
(the cabinet's ceiling), newest payment first as the cabinet's own page asks,
upserting every page as it comes. A kind read to its last page, whose
distinct ids add up to the total KeyCRM named on its first page and again on
its last, also loses the rows KeyCRM no longer lists (`prune`), at most
`PRUNE_SHARE` of the kind in a night: the robot's rights narrowed in KeyCRM
would list fewer entries that add up just as well, so a night that would
delete more deletes nothing and fails the run (`JournalShrank`). A kind KeyCRM
answers empty deletes nothing. A kind that does not add up, or that the run's
`MAX_PAGES` cut short, deletes nothing and fails the run (`JournalIncomplete`):
the pages it read are kept, and the next night reads it again.

Reading everything every night is the design, not a shortcut: an entry can be
edited, cancelled, deleted or back-dated at any time, the journal has no
filter by when an entry changed, and the whole of it is about a hundred and
ten pages (about 5 400 entries in December 2026).

WHAT IT COSTS

`core.keycrm_cabinet.PAUSE_S` (3 s) between requests: about six minutes a
night, the pace of a person paging through the journal, at `RUN_AT` (02:20
Kyiv), when nobody enters expenses. The requests carry the robot's session,
not the API key the order sync and the shop's bot share.

FAILURE

As the bank statement's (`core/bank_statement.py`): a failure becomes the
run's stamp in `meta.mirror_state` (`STATE_ROW`) and its result's `error`,
never an exception. An entry that cannot be kept fails the run naming its id
and field (`JournalRefused`): a change of KeyCRM's undocumented contract is
for a person to read, not for the import to step round. A refused login is
`CabinetAuthError`: the robot's password changed, or its user was blocked or
given two-factor login. `JournalShrank` is a night that would delete too much
(above). `/api/health` publishes the stamp as
`finance_journal`, ages and the error's class, never its text, and the canary
warns as `finance_journal_sync_failing` (`bot/canary.py`).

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
from datetime import datetime, time, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional, Sequence

from core import keycrm_cabinet as cabinet

logger = logging.getLogger(__name__)

JOB_ID = "finance_journal_sync"
#: The job's row in `meta.mirror_state`.
STATE_ROW = "bronze.finance_payments"
#: The journal's kinds no order carries, as the cabinet's filter names them.
KINDS = ("global", "source", "balance_adjustment", "transfer")
PATH = "/finance/payments"
#: The order the cabinet's own page asks for: without it the journal answers 500.
ORDER = {"orderBy": "payment_date", "direction": "desc"}
#: The kind filter, in the list form the cabinet takes: the scalar one answers 500.
KIND_FILTER = "filters[payment_type][]"
PAGE_SIZE = cabinet.PAGE_CAP
#: The most requests one run reads with, every kind together: 20 000 entries.
MAX_PAGES = 400
#: When the job fires, Kyiv.
RUN_AT = time(2, 20)
STATEMENT_TIMEOUT = "30s"
ACQUIRE_TIMEOUT_S = 20
#: The objects an entry embeds beside their ids, left out of `payload`: the
#: user who entered it (a name), the order or channel it belongs to, the
#: account, the gateway and the related entries.
EMBEDDED = ("user", "destination", "bill", "gateway", "related")
#: Amounts kept: within `NUMERIC(14,2)`.
MAX_AMOUNT = Decimal("1e12")
#: Ids kept: within `INTEGER`.
MAX_ID = 2**31 - 1
#: The most of a kind one night may delete: this share of what KeyCRM listed,
#: and never less than `PRUNE_FLOOR` entries. KeyCRM deletes an entry rarely;
#: many at once is the robot's rights narrowed or KeyCRM answering wrong.
PRUNE_SHARE = 0.05
PRUNE_FLOOR = 20

_CURRENCY = re.compile(r"^[A-Z]{3}$")
_ERROR_CLASS = re.compile(r"([A-Za-z_][A-Za-z0-9_]*):")


class JournalRefused(ValueError):
    """A journal entry the cabinet served that this table cannot keep as it is."""

    def __init__(self, payment_id: Any, field: str, value: Any):
        self.payment_id = payment_id
        self.field = field
        super().__init__(f"journal entry {payment_id!r}: {field} is "
                         f"{type(value).__name__} {str(value)[:40]!r}")


class JournalIncomplete(RuntimeError):
    """A kind read without adding up, or cut short: what was read is kept,
    nothing is deleted, and the run is a failure."""


class JournalShrank(RuntimeError):
    """A prune that would delete more of a kind than a night may: it is
    rolled back, and the run is a failure."""


def prune_limit(listed: int) -> int:
    """The most entries a night may delete from a kind KeyCRM listed
    `listed` of."""
    return max(PRUNE_FLOOR, int(listed * PRUNE_SHARE))


# ─── What the cabinet serves ─────────────────────────────────────────────────


@dataclass(frozen=True)
class Payment:
    """One journal entry as the table keeps it."""

    id: int
    kind: str
    is_expense: bool
    expense_type_id: Optional[int]
    amount: Decimal
    source_currency: str
    actual_amount: Optional[Decimal]
    actual_currency: Optional[str]
    status: str
    description: Optional[str]
    payment_date: datetime
    created_at: datetime
    updated_at: Optional[datetime]
    user_id: Optional[int]
    bill_id: Optional[int]
    destination_type: Optional[str]
    destination_id: Optional[int]
    gateway_id: Optional[int]
    gateway_transaction_id: Optional[int]
    payload: str


def _when(value: Any) -> Optional[datetime]:
    """The cabinet's timestamp, UTC: `2026-12-08T08:31:13.000000Z`. A naive
    one is taken as UTC. None for an absent value; ValueError for one that is
    not a time."""
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError(value)
    parsed = datetime.fromisoformat(value.strip())
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _id(raw: Dict[str, Any], name: str, value: Any = None, *, required: bool = False) -> Optional[int]:
    value = raw.get(name) if value is None else value
    if value is None and not required:
        return None
    if (isinstance(value, bool) or not isinstance(value, int) or value > MAX_ID
            or (required and value <= 0) or value < 0):
        raise JournalRefused(raw.get("id"), name, value)
    return value


def _money(raw: Dict[str, Any], name: str, *, required: bool) -> Optional[Decimal]:
    """An amount as written, never through a binary float: `str()` of the
    float the JSON parsed to is its shortest exact spelling."""
    value = raw.get(name)
    if value is None and not required:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise JournalRefused(raw.get("id"), name, value)
    try:
        amount = Decimal(str(value).strip())
    except InvalidOperation:
        raise JournalRefused(raw.get("id"), name, value) from None
    if not amount.is_finite() or abs(amount) >= MAX_AMOUNT:
        raise JournalRefused(raw.get("id"), name, value)
    return amount


def _currency(raw: Dict[str, Any], name: str, *, required: bool) -> Optional[str]:
    value = raw.get(name)
    if value is None and not required:
        return None
    if not isinstance(value, str) or not _CURRENCY.match(value):
        raise JournalRefused(raw.get("id"), name, value)
    return value


def _text(raw: Dict[str, Any], name: str, *, limit: Optional[int] = None) -> Optional[str]:
    value = raw.get(name)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise JournalRefused(raw.get("id"), name, value)
    text = str(value).replace("\x00", "")
    if limit is not None and len(text) > limit:
        raise JournalRefused(raw.get("id"), name, value)
    return text


def _without_nul(value: Any) -> Any:
    """`value` with U+0000 dropped from every string in it: neither TEXT nor
    JSONB holds one."""
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, list):
        return [_without_nul(v) for v in value]
    if isinstance(value, dict):
        return {_without_nul(k): _without_nul(v) for k, v in value.items()}
    return value


def parse_row(raw: Dict[str, Any], kind: str) -> Payment:
    """One served entry of `kind`, checked. Raises `JournalRefused` naming
    the entry and the field that cannot be kept."""
    if kind not in KINDS:
        raise ValueError(f"not a journal kind kept here: {kind!r}")
    if not isinstance(raw, dict):
        raise JournalRefused(None, "row", raw)
    payment_id = _id(raw, "id", required=True)
    assert payment_id is not None
    expense = raw.get("is_expense")
    if not isinstance(expense, bool):
        raise JournalRefused(payment_id, "is_expense", expense)
    status = _text(raw, "status", limit=40)
    if not status:
        raise JournalRefused(payment_id, "status", raw.get("status"))
    stamps: Dict[str, Optional[datetime]] = {}
    for name in ("payment_date", "created_at", "updated_at"):
        try:
            stamps[name] = _when(raw.get(name))
        except ValueError:
            raise JournalRefused(payment_id, name, raw.get(name)) from None
    payment_date, created_at = stamps["payment_date"], stamps["created_at"]
    if payment_date is None:
        raise JournalRefused(payment_id, "payment_date", raw.get("payment_date"))
    if created_at is None:
        raise JournalRefused(payment_id, "created_at", raw.get("created_at"))
    user = raw.get("user")
    amount = _money(raw, "amount", required=True)
    source_currency = _currency(raw, "source_currency", required=True)
    assert amount is not None and source_currency is not None
    return Payment(
        id=payment_id,
        kind=kind,
        is_expense=expense,
        expense_type_id=_id(raw, "expense_type_id"),
        amount=amount,
        source_currency=source_currency,
        actual_amount=_money(raw, "actual_amount", required=False),
        actual_currency=_currency(raw, "actual_currency", required=False),
        status=status,
        description=_text(raw, "description"),
        payment_date=payment_date,
        created_at=created_at,
        updated_at=stamps["updated_at"],
        user_id=_id(raw, "user.id", user.get("id") if isinstance(user, dict) else None),
        bill_id=_id(raw, "bill_id"),
        destination_type=_text(raw, "destination_type", limit=100),
        destination_id=_id(raw, "destination_id"),
        gateway_id=_id(raw, "gateway_id"),
        gateway_transaction_id=_id(raw, "gateway_transaction_id"),
        payload=json.dumps(_without_nul({k: v for k, v in raw.items() if k not in EMBEDDED}),
                           ensure_ascii=False),
    )


# ─── What is written ─────────────────────────────────────────────────────────

_COLUMNS = ("id", "kind", "is_expense", "expense_type_id", "amount", "source_currency",
            "actual_amount", "actual_currency", "status", "description", "payment_date",
            "created_at", "updated_at", "user_id", "bill_id", "destination_type",
            "destination_id", "gateway_id", "gateway_transaction_id", "payload")

_UPSERT_SQL = """
INSERT INTO bronze.finance_payments
    (id, kind, is_expense, expense_type_id, amount, source_currency, actual_amount,
     actual_currency, status, description, payment_date, created_at, updated_at, user_id,
     bill_id, destination_type, destination_id, gateway_id, gateway_transaction_id, payload,
     fetched_at)
SELECT r.id, r.kind, r.is_expense, r.expense_type_id, r.amount, r.source_currency,
       r.actual_amount, r.actual_currency, r.status, r.description, r.payment_date,
       r.created_at, r.updated_at, r.user_id, r.bill_id, r.destination_type,
       r.destination_id, r.gateway_id, r.gateway_transaction_id, r.payload::jsonb, now()
FROM unnest($1::integer[], $2::text[], $3::boolean[], $4::integer[], $5::numeric[],
            $6::text[], $7::numeric[], $8::text[], $9::text[], $10::text[],
            $11::timestamptz[], $12::timestamptz[], $13::timestamptz[], $14::integer[],
            $15::integer[], $16::text[], $17::integer[], $18::integer[], $19::integer[],
            $20::text[])
     AS r(id, kind, is_expense, expense_type_id, amount, source_currency, actual_amount,
          actual_currency, status, description, payment_date, created_at, updated_at,
          user_id, bill_id, destination_type, destination_id, gateway_id,
          gateway_transaction_id, payload)
ON CONFLICT (id) DO UPDATE SET
    kind = EXCLUDED.kind,
    is_expense = EXCLUDED.is_expense,
    expense_type_id = EXCLUDED.expense_type_id,
    amount = EXCLUDED.amount,
    source_currency = EXCLUDED.source_currency,
    actual_amount = EXCLUDED.actual_amount,
    actual_currency = EXCLUDED.actual_currency,
    status = EXCLUDED.status,
    description = EXCLUDED.description,
    payment_date = EXCLUDED.payment_date,
    created_at = EXCLUDED.created_at,
    updated_at = EXCLUDED.updated_at,
    user_id = EXCLUDED.user_id,
    bill_id = EXCLUDED.bill_id,
    destination_type = EXCLUDED.destination_type,
    destination_id = EXCLUDED.destination_id,
    gateway_id = EXCLUDED.gateway_id,
    gateway_transaction_id = EXCLUDED.gateway_transaction_id,
    payload = EXCLUDED.payload,
    fetched_at = EXCLUDED.fetched_at
"""

# The entries of a kind KeyCRM, asked for the whole of it, no longer lists.
_PRUNE_SQL = """
DELETE FROM bronze.finance_payments WHERE kind = $1 AND id <> ALL($2::integer[])
"""

_HELD_SQL = "SELECT kind, count(*) AS n FROM bronze.finance_payments GROUP BY kind"


async def _pool() -> Any:
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    return pool


async def write_page(pool: Any, payments: Sequence[Payment]) -> int:
    """Upsert one page of entries, in one transaction. Returns the rows upserted."""
    by_id = {p.id: p for p in payments}  # one row per id: an upsert may not touch a row twice
    rows = list(by_id.values())
    if not rows:
        return 0
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            await conn.execute(_UPSERT_SQL, *[[getattr(r, c) for r in rows] for c in _COLUMNS])
    return len(rows)


async def prune(pool: Any, kind: str, ids: Sequence[int], *, limit: Optional[int] = None) -> int:
    """Delete the entries of `kind` not in `ids`, every id KeyCRM listed when
    asked for the whole kind. An empty listing deletes nothing. More than
    `limit` rows to delete is `JournalShrank`, and the transaction rolls back
    with nothing deleted. Returns the rows deleted."""
    if kind not in KINDS:
        raise ValueError(f"not a journal kind kept here: {kind!r}")
    if not ids:
        return 0
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            status = await conn.execute(_PRUNE_SQL, kind, sorted(set(ids)))
            deleted = int(str(status).split()[-1])
            if limit is not None and deleted > limit:
                raise JournalShrank(f"{kind}: {deleted} entries no longer listed, "
                                    f"more than the {limit} a night may delete")
    return deleted


async def held_counts(pool: Any) -> Dict[str, int]:
    """The entries the table holds, by kind."""
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        return {r["kind"]: int(r["n"]) for r in await conn.fetch(_HELD_SQL)}


# ─── Reading a kind ──────────────────────────────────────────────────────────


@dataclass
class KindRead:
    """What reading one kind gave."""

    kind: str
    requests: int = 0
    rows: int = 0
    first_total: Optional[int] = None
    last_total: Optional[int] = None
    final: bool = False
    ids: Optional[List[int]] = None
    pruned: int = 0

    @property
    def empty(self) -> bool:
        """KeyCRM listed nothing: no page came."""
        return self.first_total is None and not self.ids

    @property
    def whole(self) -> bool:
        """Read to its last page, and the distinct ids add up to the total
        KeyCRM named on its first page and on its last."""
        distinct = len(set(self.ids or ()))
        return (self.final and self.first_total is not None and self.first_total > 0
                and self.first_total == self.last_total == distinct)


async def read_kind(pool: Any, session: Any, kind: str, *, max_pages: int) -> KindRead:
    """Every page of one kind, each upserted as it comes, at most
    `max_pages` requests."""
    out = KindRead(kind=kind, ids=[])
    assert out.ids is not None
    if max_pages <= 0:
        raise ValueError("a kind is read with at least one request")
    before = session.requests
    try:
        async with contextlib.aclosing(session.pages(
                PATH, {**ORDER, KIND_FILTER: kind}, per_page=PAGE_SIZE,
                max_pages=max_pages)) as pages:
            async for page in pages:
                if out.first_total is None:
                    out.first_total = page.total
                out.last_total = page.total
                payments = [parse_row(raw, kind) for raw in page.rows]
                out.ids.extend(p.id for p in payments)
                out.rows += await write_page(pool, payments)
                out.final = page.final
    finally:
        out.requests = session.requests - before
    return out


# ─── The run ─────────────────────────────────────────────────────────────────


def describe(exc: BaseException) -> str:
    """`Class: message`, as the stamp and the result carry it. The cabinet's
    errors arrive redacted (`core.keycrm_cabinet.redact`)."""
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
        logger.error("Finance journal import: the run could not be stamped either: %s",
                     describe(exc))


def configured() -> bool:
    """The robot's login and Postgres: what a run needs."""
    return cabinet.configured() and bool(os.getenv("KS_PG_DSN", "").strip())


async def run_sync(*, session: Any = None, max_pages: int = MAX_PAGES) -> Dict[str, Any]:
    """Read every kind whole, prune what adds up, and stamp the run. Never
    raises, a cancellation apart. `session` is the tests' `CabinetSession`
    over a fake cabinet."""
    if session is None and not cabinet.configured():
        return {"skipped": f"{cabinet.USERNAME_ENV} and {cabinet.PASSWORD_ENV} are not set"}
    if not os.getenv("KS_PG_DSN", "").strip():
        return {"skipped": "KS_PG_DSN is not set"}
    try:
        pool = await _pool()
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — no store, no stamp: the health block says it
        logger.error("Finance journal import: Postgres cannot be asked: %s", describe(exc))
        return {"error": describe(exc)}

    result: Dict[str, Any] = {"rows": 0, "kinds": {}}
    failure: Optional[BaseException] = None
    context = session if session is not None else cabinet.CabinetSession()
    try:
        async with context as cab:
            left = max_pages
            short: List[str] = []
            shrank: List[str] = []
            for kind in KINDS:
                if left <= 0:
                    short.append(f"{kind} not read, the run's {max_pages} requests spent")
                    result["kinds"][kind] = {"total": None, "read": 0, "whole": False, "pruned": 0}
                    continue
                read = await read_kind(pool, cab, kind, max_pages=left)
                left -= read.requests
                if read.whole:
                    listed = sorted(set(read.ids or ()))
                    try:
                        read.pruned = await prune(pool, kind, listed,
                                                  limit=prune_limit(len(listed)))
                    except JournalShrank as exc:
                        shrank.append(str(exc))
                elif not read.empty:
                    short.append(f"{kind} read {len(set(read.ids or ()))} of "
                                 f"{read.last_total} (first page said {read.first_total}"
                                 f"{'' if read.final else ', not to its end'})")
                result["kinds"][kind] = {"total": read.first_total, "read": read.rows,
                                         "whole": read.whole, "pruned": read.pruned}
                result["rows"] += read.rows
            result["requests"] = cab.requests
            if shrank:
                raise JournalShrank("; ".join(shrank + short))
            if short:
                raise JournalIncomplete("; ".join(short))
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — stamped; the next night starts over
        failure = exc
        result["error"] = describe(exc)
        # A refusal names itself; anything else gets its traceback.
        expected = (JournalRefused, JournalIncomplete, JournalShrank, cabinet.CabinetError)
        logger.error("Finance journal import failed: %s", result["error"],
                     exc_info=None if isinstance(exc, expected) else exc)
    held = 0
    try:
        counts = await held_counts(pool)
        held = sum(counts.values())
        result["held"] = counts
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001 — the count is a courtesy of the result
        pass
    await stamp(pool, failure, held)
    (logger.warning if failure is not None else logger.info)("Finance journal import: %s", result)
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
    row, the last error's class (never its text) and the rows held at the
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
