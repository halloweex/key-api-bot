"""KeyCRM's stock movements other than sales, with their positions, kept
nightly: the job `goods_movements_sync` (revision 0048).

KeyCRM's public API has no stock movements (its support, 2026-12-08: the
feature requests FR-2955 and FR-3089, with no date). The web cabinet lists
them, KeyCRM's «Рух товарів», and the robot's session (`core/keycrm_cabinet.py`),
which only reads, reads them as it reads the payment journal
(`core/finance_journal.py`). This
job keeps the kinds a sale is not (`EVENTS`, as the cabinet's filter names
them) in `bronze.goods_movements`, and each one's positions in
`bronze.goods_movement_lines`. The sales and the cancelled sales stay out:
they belong to orders, and a sale's destination is the client.

WHAT A RUN DOES

1. It counts the movements KeyCRM lists, all of them, then the sales and the
   cancelled sales: three requests. Whatever the kinds kept here and those
   two do not add up to is a kind this job does not know, and fails the run
   (`unknown_events` in the result): the cabinet answers a filter it does
   not know with nothing, so a kind KeyCRM adds would otherwise never be
   read.
2. It reads each kind of `EVENTS` whole, `PAGE_SIZE` movements a page,
   upserting each page. A movement whose row changed (an edited receipt, a
   transfer re-priced) owes its positions again. A movement KeyCRM no longer
   lists keeps its row, its `last_seen_at` left behind: the stock history is
   kept here even where KeyCRM loses it. A kind that does not add up, or
   that the run's requests cut short, fails the run; what was read is kept.
3. With what is left of `MAX_REQUESTS`, it reads the positions of the
   movements that owe them and were listed by this run, newest first, and
   replaces each movement's positions in one transaction with its mark. A
   movement whose positions do not add up to what its row says, or cannot be
   kept, is marked with why (`lines_error`), and the run fails at its end,
   after reading the others. A movement whose row holds no positions is
   marked read without a request.

The movement list has no order the robot can choose: every `sort` offered on
2026-12-11 was ignored, and `orderBy` answered 500. It lists by id, oldest
first, so a movement made while a run reads lands on the last page; the kind
then does not add up, and the next night reads it again.

WHAT IT COSTS

`core.keycrm_cabinet.PAUSE_S` (3 s) between requests. A night reads about a
hundred pages of movements (five minutes) and the positions of the day's new
ones. The first nights read the positions of every movement since December
2023, about five thousand requests: `MAX_REQUESTS` (2 400, two hours) a
night, newest first, so three nights. At `RUN_AT` (02:50 Kyiv), half an
hour after the payment journal's import (02:20, six minutes), so the robot
never holds two sessions at once.

FAILURE

As the payment journal's: a failure becomes the run's stamp in
`meta.mirror_state` (`STATE_ROW`) and its result's `error`, never an
exception. A movement that cannot be kept fails the run naming its id and
field (`MovementRefused`); positions that cannot be kept or do not add up
mark their movement and fail the run at its end (`MovementsIncomplete`, as
does a kind that does not add up or a kind this job does not know). A
refused login is `CabinetAuthError`. `/api/health` publishes the stamp as
`goods_movements` with the positions still owed, ages and the error's class,
never its text, and the canary warns as `goods_movements_sync_failing`
(`bot/canary.py`).

It takes no heavy lock: it reads KeyCRM and writes only its own tables.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import os
import re
import time as clock
from dataclasses import dataclass, field
from datetime import datetime, time, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from core import keycrm_cabinet as cabinet

logger = logging.getLogger(__name__)

JOB_ID = "goods_movements_sync"
#: The job's row in `meta.mirror_state`.
STATE_ROW = "bronze.goods_movements"
#: The kinds kept, as the cabinet's filter names them: every kind a sale is not.
EVENTS = ("edit", "receipt", "receipt_canceled", "imported", "income", "transfer",
          "stocktaking", "stocktaking_canceled")
#: The kinds an order makes: counted, so that a kind nobody knows shows, never read.
SALE_EVENTS = ("sold", "canceled")
PATH = "/stocks/movements"
#: A movement's positions.
LINES_PATH = "/stocks/inventories/{}"
#: The kind filter, a scalar: its list form is ignored, and lists every movement.
EVENT_FILTER = "filters[event]"
PAGE_SIZE = cabinet.PAGE_CAP
#: The most requests one run makes, the movements first, then the positions.
MAX_REQUESTS = 2_400
#: The most pages one kind is read with: 20 000 movements.
MAX_KIND_PAGES = 400
#: A run starts no movement's positions after this many seconds.
MAX_RUN_S = 3 * 3600
#: When the job fires, Kyiv.
RUN_AT = time(2, 50)
#: The owed movements asked of the table at a time.
OWED_BATCH = 200
STATEMENT_TIMEOUT = "30s"
ACQUIRE_TIMEOUT_S = 20
#: The objects a movement's row embeds beside their ids, left out of
#: `payload`: the user who made it (a name) and its destination.
EMBEDDED = ("user", "destination")
#: Left out of a position's `payload`: the offer with its product (its
#: current state, which `bronze.offers` keeps) and their pictures.
LINE_EMBEDDED = ("offer", "picture", "thumbnail_url")
#: Amounts kept: within `NUMERIC(14,2)`.
MAX_AMOUNT = Decimal("1e12")
#: Ids and quantities kept: within `INTEGER`.
MAX_ID = 2**31 - 1
#: The refused movements a failure names; the rest are counted.
NAMED = 5

_CURRENCY = re.compile(r"^[A-Z]{3}$")
_ERROR_CLASS = re.compile(r"([A-Za-z_][A-Za-z0-9_]*):")


class MovementRefused(ValueError):
    """A movement, or one of its positions, the cabinet served that these
    tables cannot keep as it is."""

    def __init__(self, movement_id: Any, field: str, value: Any, *, position: Any = None):
        self.movement_id = movement_id
        self.position = position
        self.field = field
        where = f"movement {movement_id!r}" + (
            f" position {position!r}" if position is not None else "")
        super().__init__(f"{where}: {field} is {type(value).__name__} {str(value)[:40]!r}")


class LinesShort(RuntimeError):
    """A movement's positions read without adding up to what its row says."""


class MovementsIncomplete(RuntimeError):
    """A kind that did not add up or was cut short, a kind this job does not
    know, or positions refused: what was read is kept, and the run is a
    failure."""


# ─── What the cabinet serves ─────────────────────────────────────────────────


@dataclass(frozen=True)
class Movement:
    """One movement as `bronze.goods_movements` keeps it."""

    id: int
    event: str
    created_at: datetime
    user_id: Optional[int]
    destination_type: Optional[str]
    destination_id: Optional[int]
    target_id: Optional[int]
    comment: Optional[str]
    positions: int
    payload: str


@dataclass(frozen=True)
class Line:
    """One position as `bronze.goods_movement_lines` keeps it."""

    id: int
    movement_id: int
    offer_id: int
    warehouse_id: int
    quantity: int
    quantity_before: int
    in_fact: int
    price: Optional[Decimal]
    purchased_price: Optional[Decimal]
    currency_code: Optional[str]
    created_at: datetime
    payload: str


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


class _Fields:
    """One served object's fields, each refused by its name."""

    def __init__(self, raw: Dict[str, Any], movement_id: Any, position: Any = None):
        self.raw = raw
        self.movement_id = movement_id
        self.position = position

    def refuse(self, name: str, value: Any) -> MovementRefused:
        return MovementRefused(self.movement_id, name, value, position=self.position)

    def key(self, name: str) -> int:
        """An id these tables key or check: an integer above 0."""
        value = self.raw.get(name)
        if isinstance(value, bool) or not isinstance(value, int) or not 0 < value <= MAX_ID:
            raise self.refuse(name, value)
        return value

    def id(self, name: str) -> Optional[int]:
        """An id kept as served, absent when absent."""
        value = self.raw.get(name)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= MAX_ID:
            raise self.refuse(name, value)
        return value

    def _number(self, name: str) -> Decimal:
        value = self.raw.get(name)
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            raise self.refuse(name, value)
        try:
            # `str()` of the float the JSON parsed to is its shortest exact
            # spelling: never a binary float's expansion.
            number = Decimal(str(value).strip())
        except InvalidOperation:
            raise self.refuse(name, value) from None
        if not number.is_finite():
            raise self.refuse(name, value)
        return number

    def count(self, name: str) -> int:
        """A signed whole quantity."""
        number = self._number(name)
        if number != number.to_integral_value() or abs(number) > MAX_ID:
            raise self.refuse(name, self.raw.get(name))
        return int(number)

    def money(self, name: str) -> Optional[Decimal]:
        if self.raw.get(name) is None:
            return None
        amount = self._number(name)
        if abs(amount) >= MAX_AMOUNT:
            raise self.refuse(name, self.raw.get(name))
        return amount

    def currency(self, name: str) -> Optional[str]:
        value = self.raw.get(name)
        if value is None:
            return None
        if not isinstance(value, str) or not _CURRENCY.match(value):
            raise self.refuse(name, value)
        return value

    def text(self, name: str, *, limit: Optional[int] = None) -> Optional[str]:
        value = self.raw.get(name)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, (str, int)):
            raise self.refuse(name, value)
        text = str(value).replace("\x00", "")
        if limit is not None and len(text) > limit:
            raise self.refuse(name, value)
        return text

    def when(self, name: str) -> datetime:
        """The cabinet's time, `2026-12-10 14:03:22`: written with no zone,
        and UTC (the 2026-12-11 measurement, in revision 0048's docstring).
        One that carries a zone is taken in it."""
        value = self.raw.get(name)
        if not isinstance(value, str) or not value.strip():
            raise self.refuse(name, value)
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            raise self.refuse(name, value) from None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)


def parse_movement(raw: Any, event: str) -> Movement:
    """One listed movement of `event`, checked. Raises `MovementRefused`
    naming the movement and the field that cannot be kept, a row of another
    kind included: the filter ignored would otherwise land the sales."""
    if event not in EVENTS:
        raise ValueError(f"not a movement kind kept here: {event!r}")
    if not isinstance(raw, dict):
        raise MovementRefused(None, "row", raw)
    movement_id = _Fields(raw, raw.get("id")).key("id")
    fields = _Fields(raw, movement_id)
    if raw.get("event") != event:
        raise fields.refuse("event", raw.get("event"))
    warehouses = raw.get("inventories")
    if not isinstance(warehouses, list):
        raise fields.refuse("inventories", warehouses)
    positions = 0
    for entry in warehouses:
        if not isinstance(entry, dict):
            raise fields.refuse("inventories", entry)
        count = entry.get("positions")
        if isinstance(count, bool) or not isinstance(count, int) or not 0 <= count <= MAX_ID:
            raise fields.refuse("inventories.positions", count)
        positions += count
    if positions > MAX_ID:
        raise fields.refuse("inventories.positions", positions)
    return Movement(
        id=movement_id,
        event=event,
        created_at=fields.when("created_at"),
        user_id=fields.id("user_id"),
        destination_type=fields.text("destination_type", limit=100),
        destination_id=fields.id("destination_id"),
        target_id=fields.id("target_id"),
        comment=fields.text("comment"),
        positions=positions,
        payload=json.dumps(_without_nul({k: v for k, v in raw.items() if k not in EMBEDDED}),
                           ensure_ascii=False),
    )


def parse_line(raw: Any, movement_id: int) -> Line:
    """One position of movement `movement_id`, checked. Raises
    `MovementRefused` naming the movement, the position and the field."""
    if not isinstance(raw, dict):
        raise MovementRefused(movement_id, "position", raw)
    line_id = _Fields(raw, movement_id, raw.get("id")).key("id")
    fields = _Fields(raw, movement_id, line_id)
    if raw.get("movement_id") != movement_id:
        raise fields.refuse("movement_id", raw.get("movement_id"))
    return Line(
        id=line_id,
        movement_id=movement_id,
        offer_id=fields.key("offer_id"),
        warehouse_id=fields.key("warehouse_id"),
        quantity=fields.count("quantity"),
        quantity_before=fields.count("quantity_before"),
        in_fact=fields.count("in_fact"),
        price=fields.money("price"),
        purchased_price=fields.money("purchased_price"),
        currency_code=fields.currency("currency_code"),
        created_at=fields.when("created_at"),
        payload=json.dumps(_without_nul({k: v for k, v in raw.items() if k not in LINE_EMBEDDED}),
                           ensure_ascii=False),
    )


# ─── What is written ─────────────────────────────────────────────────────────

_MOVEMENT_COLUMNS = ("id", "event", "created_at", "user_id", "destination_type",
                     "destination_id", "target_id", "comment", "positions", "payload")

# A row that changed owes its positions again, and loses the refusal of its
# old positions; one that did not keeps both. `last_seen_at` is the run's.
_UPSERT_MOVEMENTS_SQL = """
INSERT INTO bronze.goods_movements AS m
    (id, event, created_at, user_id, destination_type, destination_id, target_id, comment,
     positions, payload, first_seen_at, last_seen_at)
SELECT r.id, r.event, r.created_at, r.user_id, r.destination_type, r.destination_id,
       r.target_id, r.comment, r.positions, r.payload::jsonb, $11, $11
FROM unnest($1::integer[], $2::text[], $3::timestamptz[], $4::integer[], $5::text[],
            $6::integer[], $7::integer[], $8::text[], $9::integer[], $10::text[])
     AS r(id, event, created_at, user_id, destination_type, destination_id, target_id,
          comment, positions, payload)
ON CONFLICT (id) DO UPDATE SET
    event = EXCLUDED.event,
    created_at = EXCLUDED.created_at,
    user_id = EXCLUDED.user_id,
    destination_type = EXCLUDED.destination_type,
    destination_id = EXCLUDED.destination_id,
    target_id = EXCLUDED.target_id,
    comment = EXCLUDED.comment,
    positions = EXCLUDED.positions,
    payload = EXCLUDED.payload,
    last_seen_at = EXCLUDED.last_seen_at,
    lines_fetched_at = CASE WHEN m.payload IS DISTINCT FROM EXCLUDED.payload
                            THEN NULL ELSE m.lines_fetched_at END,
    lines_error = CASE WHEN m.payload IS DISTINCT FROM EXCLUDED.payload
                       THEN NULL ELSE m.lines_error END
"""

_LINE_COLUMNS = ("id", "movement_id", "offer_id", "warehouse_id", "quantity",
                 "quantity_before", "in_fact", "price", "purchased_price", "currency_code",
                 "created_at", "payload")

# A movement's positions KeyCRM no longer lists under it.
_DROP_LINES_SQL = """
DELETE FROM bronze.goods_movement_lines WHERE movement_id = $1 AND id <> ALL($2::integer[])
"""

_UPSERT_LINES_SQL = """
INSERT INTO bronze.goods_movement_lines
    (id, movement_id, offer_id, warehouse_id, quantity, quantity_before, in_fact, price,
     purchased_price, currency_code, created_at, payload, fetched_at)
SELECT r.id, r.movement_id, r.offer_id, r.warehouse_id, r.quantity, r.quantity_before,
       r.in_fact, r.price, r.purchased_price, r.currency_code, r.created_at, r.payload::jsonb,
       now()
FROM unnest($1::integer[], $2::integer[], $3::integer[], $4::integer[], $5::integer[],
            $6::integer[], $7::integer[], $8::numeric[], $9::numeric[], $10::text[],
            $11::timestamptz[], $12::text[])
     AS r(id, movement_id, offer_id, warehouse_id, quantity, quantity_before, in_fact, price,
          purchased_price, currency_code, created_at, payload)
ON CONFLICT (id) DO UPDATE SET
    movement_id = EXCLUDED.movement_id,
    offer_id = EXCLUDED.offer_id,
    warehouse_id = EXCLUDED.warehouse_id,
    quantity = EXCLUDED.quantity,
    quantity_before = EXCLUDED.quantity_before,
    in_fact = EXCLUDED.in_fact,
    price = EXCLUDED.price,
    purchased_price = EXCLUDED.purchased_price,
    currency_code = EXCLUDED.currency_code,
    created_at = EXCLUDED.created_at,
    payload = EXCLUDED.payload,
    fetched_at = EXCLUDED.fetched_at
"""

_MARK_READ_SQL = """
UPDATE bronze.goods_movements SET lines_fetched_at = now(), lines_error = NULL WHERE id = $1
"""

_MARK_REFUSED_SQL = """
UPDATE bronze.goods_movements SET lines_error = $2 WHERE id = $1
"""

# The movements that owe their positions and were listed by this run, newest
# first, below the last one taken. The cursor is a BIGINT: it starts above
# every INTEGER id.
_OWED_SQL = """
SELECT id, positions FROM bronze.goods_movements
WHERE lines_fetched_at IS NULL AND last_seen_at >= $1 AND id < $2::bigint
ORDER BY id DESC
LIMIT $3
"""

_HELD_SQL = """
SELECT event, count(*) AS n,
       count(*) FILTER (WHERE lines_fetched_at IS NULL) AS owed,
       count(*) FILTER (WHERE lines_error IS NOT NULL) AS refused,
       count(*) FILTER (WHERE last_seen_at < $1) AS unlisted
FROM bronze.goods_movements GROUP BY event
"""

_LINES_HELD_SQL = "SELECT count(*) FROM bronze.goods_movement_lines"


async def _pool() -> Any:
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    return pool


async def write_movements(pool: Any, movements: Sequence[Movement], seen_at: datetime) -> int:
    """Upsert one page of movements, in one transaction, as seen at
    `seen_at` (the run's start). Returns the rows upserted."""
    rows = list({m.id: m for m in movements}.values())  # an upsert may not touch a row twice
    if not rows:
        return 0
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            await conn.execute(_UPSERT_MOVEMENTS_SQL,
                               *[[getattr(r, c) for r in rows] for c in _MOVEMENT_COLUMNS],
                               seen_at)
    return len(rows)


async def write_lines(pool: Any, movement_id: int, lines: Sequence[Line]) -> int:
    """Replace movement `movement_id`'s positions with `lines` and mark them
    read, in one transaction. Returns the positions written."""
    rows = list({line.id: line for line in lines}.values())
    if any(r.movement_id != movement_id for r in rows):
        raise ValueError(f"positions of another movement handed to movement {movement_id}")
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            await conn.execute(_DROP_LINES_SQL, movement_id, [r.id for r in rows])
            if rows:
                await conn.execute(_UPSERT_LINES_SQL,
                                   *[[getattr(r, c) for r in rows] for c in _LINE_COLUMNS])
            await conn.execute(_MARK_READ_SQL, movement_id)
    return len(rows)


async def refuse_lines(pool: Any, movement_id: int, reason: str) -> None:
    """Mark movement `movement_id`'s positions refused, for `reason`. Its
    positions stay owed and its old ones, if any, stay as they were."""
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        await conn.execute(_MARK_REFUSED_SQL, movement_id, reason[:2000])


async def owed(pool: Any, seen_at: datetime, below: int, limit: int) -> List[Tuple[int, int]]:
    """Up to `limit` movements listed since `seen_at` whose positions are
    owed, newest first, ids under `below`: (id, the positions its row says)."""
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        found = await conn.fetch(_OWED_SQL, seen_at, below, limit)
    return [(int(r["id"]), int(r["positions"])) for r in found]


async def held_counts(pool: Any, seen_at: datetime) -> Dict[str, Any]:
    """What the tables hold: movements by kind with their owed, refused and
    unlisted (not seen since `seen_at`) counts, and the positions."""
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        kinds = await conn.fetch(_HELD_SQL, seen_at)
        lines = await conn.fetchval(_LINES_HELD_SQL)
    return {
        "movements": {r["event"]: int(r["n"]) for r in kinds},
        "owed": sum(int(r["owed"]) for r in kinds),
        "refused": sum(int(r["refused"]) for r in kinds),
        "unlisted": {r["event"]: int(r["unlisted"]) for r in kinds if r["unlisted"]},
        "lines": int(lines or 0),
    }


# ─── Reading ─────────────────────────────────────────────────────────────────


@dataclass
class EventRead:
    """What reading one kind gave."""

    event: str
    requests: int = 0
    rows: int = 0
    first_total: Optional[int] = None
    last_total: Optional[int] = None
    final: bool = False
    ids: List[int] = field(default_factory=list)

    @property
    def empty(self) -> bool:
        """KeyCRM listed nothing: no page came."""
        return self.first_total is None and not self.ids

    @property
    def whole(self) -> bool:
        """Read to its last page, and the distinct ids add up to the total
        KeyCRM named on its first page and on its last."""
        return (self.final and self.first_total is not None and self.first_total > 0
                and self.first_total == self.last_total == len(set(self.ids)))


async def count_listed(session: Any, event: Optional[str] = None) -> Optional[int]:
    """How many movements KeyCRM lists, of `event` or of every kind: one
    request."""
    params: Dict[str, Any] = {"page": 1, "per_page": 1}
    if event is not None:
        params[EVENT_FILTER] = event
    return cabinet.pagination(await session.get(PATH, params)).total


async def read_event(pool: Any, session: Any, event: str, *, max_pages: int,
                     seen_at: datetime) -> EventRead:
    """Every page of one kind, each upserted as it comes, at most
    `max_pages` requests."""
    if max_pages <= 0:
        raise ValueError("a kind is read with at least one request")
    out = EventRead(event=event)
    before = session.requests
    try:
        async with contextlib.aclosing(session.pages(
                PATH, {EVENT_FILTER: event}, per_page=PAGE_SIZE, max_pages=max_pages)) as pages:
            async for page in pages:
                if out.first_total is None:
                    out.first_total = page.total
                out.last_total = page.total
                movements = [parse_movement(raw, event) for raw in page.rows]
                out.ids.extend(m.id for m in movements)
                out.rows += await write_movements(pool, movements, seen_at)
                out.final = page.final
    finally:
        out.requests = session.requests - before
    return out


def pages_for(positions: int) -> int:
    """The requests a movement's positions take: none for none."""
    return math.ceil(positions / PAGE_SIZE) if positions > 0 else 0


async def read_lines(session: Any, movement_id: int, positions: int) -> List[Line]:
    """Movement `movement_id`'s positions, every page, checked against the
    `positions` its row says it holds. Raises `MovementRefused` for one that
    cannot be kept and `LinesShort` for a reading that does not add up."""
    lines: List[Line] = []
    totals: List[Optional[int]] = []
    final = False
    async with contextlib.aclosing(session.pages(
            LINES_PATH.format(movement_id), per_page=PAGE_SIZE,
            max_pages=max(1, pages_for(positions)))) as pages:
        async for page in pages:
            totals.append(page.total)
            lines.extend(parse_line(raw, movement_id) for raw in page.rows)
            final = page.final
    distinct = len({line.id for line in lines})
    if not lines and positions == 0:
        return []
    if not (final and totals and totals[0] == totals[-1] == distinct == positions):
        raise LinesShort(f"movement {movement_id}: {distinct} positions read of {positions} "
                         f"its row says (pages said {totals[0] if totals else None}"
                         f"{'' if final else ', not to their end'})")
    return lines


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
        logger.error("Goods movements import: the run could not be stamped either: %s",
                     describe(exc))


def configured() -> bool:
    """The robot's login and Postgres: what a run needs."""
    return cabinet.configured() and bool(os.getenv("KS_PG_DSN", "").strip())


def _fatal(exc: BaseException) -> bool:
    """A cabinet error that ends the run rather than one movement's
    positions: KeyCRM unreachable, or the robot refused."""
    return isinstance(exc, (cabinet.CabinetUnavailable, cabinet.CabinetAuthError))


async def _read_owed(pool: Any, cab: Any, seen_at: datetime, *, max_requests: int,
                     deadline: float, now: Callable[[], float],
                     out: Dict[str, Any]) -> List[str]:
    """The owed positions, newest first, while the run's requests and time
    last. Returns the refusals, each naming its movement."""
    refused: List[str] = []
    below = MAX_ID + 1
    while True:
        batch = await owed(pool, seen_at, below, OWED_BATCH)
        if not batch:
            return refused
        for movement_id, positions in batch:
            below = movement_id
            if pages_for(positions) and (cab.requests + pages_for(positions) > max_requests
                                         or now() >= deadline):
                out["stopped"] = ("the run's requests spent" if now() < deadline
                                  else "the run's time spent")
                return refused
            try:
                lines = await read_lines(cab, movement_id, positions) if positions else []
            except (MovementRefused, LinesShort, cabinet.CabinetError) as exc:
                if isinstance(exc, cabinet.CabinetError) and _fatal(exc):
                    raise
                reason = describe(exc)
                refused.append(reason)
                await refuse_lines(pool, movement_id, reason)
                out["refused"] += 1
                continue
            out["lines"] += await write_lines(pool, movement_id, lines)
            out["movements"] += 1


async def run_sync(*, session: Any = None, max_requests: int = MAX_REQUESTS,
                   max_seconds: float = MAX_RUN_S,
                   now: Callable[[], float] = clock.monotonic) -> Dict[str, Any]:
    """Count the kinds, read every kept kind whole, then the owed positions,
    and stamp the run. Never raises, a cancellation apart. `session` is the
    tests' `CabinetSession` over a fake cabinet; `now` their clock."""
    if session is None and not cabinet.configured():
        return {"skipped": f"{cabinet.USERNAME_ENV} and {cabinet.PASSWORD_ENV} are not set"}
    if not os.getenv("KS_PG_DSN", "").strip():
        return {"skipped": "KS_PG_DSN is not set"}
    try:
        pool = await _pool()
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — no store, no stamp: the health block says it
        logger.error("Goods movements import: Postgres cannot be asked: %s", describe(exc))
        return {"error": describe(exc)}

    seen_at = datetime.now(timezone.utc)
    deadline = now() + max_seconds
    result: Dict[str, Any] = {"movements": 0, "events": {},
                              "lines": {"movements": 0, "lines": 0, "refused": 0}}
    failure: Optional[BaseException] = None
    context = session if session is not None else cabinet.CabinetSession()
    try:
        async with context as cab:
            problems: List[str] = []
            listed = await count_listed(cab)
            sales = {event: await count_listed(cab, event) for event in SALE_EVENTS}
            totals: Dict[str, Optional[int]] = dict(sales)
            for event in EVENTS:
                left = min(MAX_KIND_PAGES, max_requests - cab.requests)
                if left <= 0:
                    problems.append(f"{event} not read, the run's {max_requests} requests spent")
                    result["events"][event] = {"total": None, "read": 0, "whole": False}
                    totals[event] = None
                    continue
                read = await read_event(pool, cab, event, max_pages=left, seen_at=seen_at)
                totals[event] = read.first_total or 0
                if not read.whole and not read.empty:
                    problems.append(f"{event} read {len(set(read.ids))} of {read.last_total} "
                                    f"(first page said {read.first_total}"
                                    f"{'' if read.final else ', not to its end'})")
                result["events"][event] = {"total": read.first_total, "read": read.rows,
                                           "whole": read.whole}
                result["movements"] += read.rows
            known = list(totals.values())
            if listed is not None and None not in known:
                unknown = listed - sum(v or 0 for v in known)
                result["unknown_events"] = max(unknown, 0)
                if unknown > 0:
                    problems.append(f"{unknown} movements of a kind not kept here: KeyCRM lists "
                                    f"{listed}, the kinds known add up to {listed - unknown}")
            refused = await _read_owed(pool, cab, seen_at, max_requests=max_requests,
                                       deadline=deadline, now=now, out=result["lines"])
            if refused:
                problems.append(f"positions refused for {len(refused)} movements: "
                                + "; ".join(refused[:NAMED])
                                + (f"; and {len(refused) - NAMED} more" if len(refused) > NAMED
                                   else ""))
            result["requests"] = cab.requests
            if problems:
                raise MovementsIncomplete("; ".join(problems))
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 — stamped; the next night starts over
        failure = exc
        result["error"] = describe(exc)
        # A refusal names itself; anything else gets its traceback.
        expected = (MovementRefused, MovementsIncomplete, cabinet.CabinetError)
        logger.error("Goods movements import failed: %s", result["error"],
                     exc_info=None if isinstance(exc, expected) else exc)
    held = 0
    try:
        counts = await held_counts(pool, seen_at)
        held = sum(counts["movements"].values())
        result["held"] = counts
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001 — the count is a courtesy of the result
        pass
    await stamp(pool, failure, held)
    (logger.warning if failure is not None else logger.info)("Goods movements import: %s", result)
    return result


# ─── What /api/health publishes ──────────────────────────────────────────────

_STATE_SQL = """
SELECT EXTRACT(EPOCH FROM now() - last_ok_at)::bigint        AS ok_age,
       EXTRACT(EPOCH FROM now() - last_attempted_at)::bigint AS attempt_age,
       failures_since_ok, last_error, last_rows
FROM meta.mirror_state WHERE table_name = $1
"""

_OWED_COUNT_SQL = """
SELECT count(*) FILTER (WHERE lines_fetched_at IS NULL) AS owed,
       count(*) FILTER (WHERE lines_error IS NOT NULL) AS refused
FROM bronze.goods_movements
"""


def error_class(last_error: Optional[str]) -> Optional[str]:
    """The class name a stamp's `last_error` starts with, or None."""
    match = _ERROR_CLASS.match(last_error or "")
    return match.group(1) if match else None


async def health_state(pool: Any) -> Dict[str, Any]:
    """The stamp, for `/api/health`: ages in seconds, the runs failed in a
    row, the last error's class (never its text), the movements held at the
    last successful run, and the movements whose positions are owed and
    refused now."""
    async with pool.acquire(timeout=ACQUIRE_TIMEOUT_S) as conn:
        row = await conn.fetchrow(_STATE_SQL, STATE_ROW)
        lines = await conn.fetchrow(_OWED_COUNT_SQL)
    owed_now = int(lines["owed"] or 0) if lines is not None else 0
    refused_now = int(lines["refused"] or 0) if lines is not None else 0
    if row is None:
        return {"last_ok_age_s": None, "last_attempt_age_s": None, "failures_since_ok": 0,
                "last_error_class": None, "rows": None, "lines_owed": owed_now,
                "lines_refused": refused_now}
    failures = int(row["failures_since_ok"] or 0)
    return {
        "last_ok_age_s": row["ok_age"],
        "last_attempt_age_s": row["attempt_age"],
        "failures_since_ok": failures,
        "last_error_class": error_class(row["last_error"]) if failures else None,
        "rows": row["last_rows"],
        "lines_owed": owed_now,
        "lines_refused": refused_now,
    }
