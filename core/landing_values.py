"""What the Rust worker wrote to seven landing tables, held once a night to what
KeyCRM answered.

Every answer handed to the worker stays in `meta.k2_payloads` for a day
(`core/k2_journal.py`). Since revision 0051 dropped the К2 shadow nothing else
compares the rows with them: buyers are checked for presence, the catalogue for
counts and stamps, and the 05:30 reconciliation knows orders only. At 03:40
Kyiv, before the journal's trim at 04:10, this reads the answers again and
compares them value by value. It judges the write, not the load: what was never
asked of KeyCRM, or was spoiled before the journal, it cannot see.

**The reading is its own.** It imports no parser of the writer's and opens no
`rust/contract/*.json`: a value both misread alike would compare equal. It is
short for the same reason, so a value of a kind it does not know (text for a
number, a null name, a fraction for a count) leaves its row "not compared":
counted, named by id, never a finding.

Which answer a row is held to:

- The one written last that names it. Six landings arrive as whole lists, so
  their last written batch is enough; buyers arrive in parts, so every batch
  held is read in order. A row KeyCRM no longer lists stays in its table and is
  not judged.
- A batch without an answer may be written already: the worker stamps the answer
  after its commit. Its landing is looked at again a minute later, then left for
  the next night.
- A refused batch may have committed some of its rows, so the rows it names are
  skipped. So is a buyer the worker's answer names as skipped.

Which columns, and why not the others (`Landing.left_out`; a test holds both
lists to the tables):

- `mirrored_at` and `synced_at` are the writer's clock.
- `bronze.managers`: `is_retail` is a person's decision, and the order dates and
  count are `update_manager_stats`'. Python writes all four.
- `bronze.buyers`: the name, the phone and the e-mail, for now. Birthdays,
  stamps and loyalty figures need a second parser, not a short reading.
- `bronze.offer_stocks` holds an offer's totals. What each warehouse holds is
  Python's own (`core/warehouse_stocks.py`), from a part of the answer the
  worker is never handed.
- No other landing writes the seven, the orders' nested buyer included, and none
  of their upserts keeps a stored value where an answer leaves the field out:
  what is left out is stored as its default, which the reading knows.

WARN only, a line of the 09:00 digest, never a page. Findings and logs name ids
and columns; a value may be somebody's phone and is never written anywhere.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import re
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Callable, Dict, FrozenSet, List, Mapping, Optional, Sequence, Tuple, Union

from core import k2_journal

logger = logging.getLogger(__name__)

LAYER = "landing_values"
APPLICATION_NAME = "ks-landing-values"

# How often a landing whose newest batch has no answer yet is looked at.
LOOKS = 3
LOOK_AGAIN_S = 60.0
# The journal keeps an answered batch a day and trims once a night; a refused
# one stays for weeks, and what it names has been written since.
HELD_S = 2 * 86_400.0
STATEMENT_TIMEOUT = "60s"
PREFETCH = 100
MAX_SAMPLES = 10

UNKNOWN = "Unknown"                       # stands in for a name KeyCRM left out
INT4 = range(-2**31, 2**31)
KOPECK = Decimal("0.01")
MOST_MONEY = Decimal("9999999999.99")     # NUMERIC(12,2)
PLAIN_NUMBER = re.compile(r"-?[0-9]{1,10}(\.[0-9]{1,20})?")
BRAND_FIELD = ("CT_1001", "Brand")        # the custom field's uuid, its name
LOCALISED = "dictionaries.expense_types."

Row = Tuple[Any, ...]


# ─── the reading ─────────────────────────────────────────────────────────────

class Unusual(Exception):
    """A value of a kind this reading does not know."""


def _whole(value: Any) -> Optional[int]:
    if value is None or (type(value) is int and value in INT4):
        return value
    raise Unusual


def _text(value: Any) -> Optional[str]:
    if value is None:
        return None
    if type(value) is not str or "\0" in value:
        raise Unusual
    try:
        value.encode()
    except UnicodeEncodeError:
        raise Unusual from None
    return value


def _named(value: Any) -> str:
    """A name: `Unknown` stands in for one left out, never for a null."""
    name = _text(value)
    if name is None:
        raise Unusual
    return name


def _money(value: Any) -> Optional[Decimal]:
    """To the kopeck, a half away from zero, by the number's binary value."""
    if value is None:
        return None
    if type(value) not in (int, float, Decimal):
        raise Unusual
    exact = Decimal(value)
    if not exact.is_finite() or abs(exact) > MOST_MONEY:
        raise Unusual
    return exact.quantize(KOPECK, ROUND_HALF_UP)


def _units(value: Any) -> int:
    if type(value) is float and value.is_integer():
        value = int(value)
    units = _whole(value)
    if units is None:
        raise Unusual
    return units


def _buyer(answer: Dict[str, Any]) -> Row:
    name = _named(answer.get("full_name") or UNKNOWN)
    return (name if name.strip() else UNKNOWN,
            _first(answer.get("phone")), _first(answer.get("email")))


def _first(value: Any) -> Optional[str]:
    """A buyer's phone, or e-mail: text, or a list whose first is the main one."""
    if type(value) is list:
        return _text(value[0]) if value else None
    return _text(value) or None


def _product(answer: Dict[str, Any]) -> Row:
    return (_named(answer.get("name", UNKNOWN)), _whole(answer.get("category_id")),
            _brand(answer.get("custom_fields")), _text(answer.get("sku")),
            _money(answer.get("min_price") or answer.get("price")))


def _brand(fields: Any) -> Optional[str]:
    if fields and type(fields) is not list:
        raise Unusual
    for custom in fields or ():
        if type(custom) is not dict:
            raise Unusual
        if BRAND_FIELD[0] == custom.get("uuid") or BRAND_FIELD[1] == custom.get("name"):
            value = custom.get("value")
            if value and type(value) is not list:
                raise Unusual
            return _text(value[0]) if value else None
    return None


def _offer(answer: Dict[str, Any]) -> Row:
    return (_units(answer.get("product_id")), _text(answer.get("sku")))


def _stock(answer: Dict[str, Any]) -> Row:
    return (_text(answer.get("sku")), _stock_price(answer.get("price")),
            _stock_price(answer.get("purchased_price")),
            _units(answer.get("quantity", 0)), _units(answer.get("reserve", 0)))


def _stock_price(value: Any) -> Optional[Decimal]:
    """The stock writer takes a price as text too, by the number written."""
    if type(value) is str and PLAIN_NUMBER.fullmatch(value):
        value = Decimal(value)
    return _money(value)


def _category(answer: Dict[str, Any]) -> Row:
    return (_named(answer.get("name", UNKNOWN)), _whole(answer.get("parent_id")))


def _manager(answer: Dict[str, Any]) -> Row:
    return (_named(answer.get("name") or answer.get("full_name", UNKNOWN)),
            _text(answer.get("email")), _text(answer.get("status")))


def _expense_type(answer: Dict[str, Any]) -> Row:
    """KeyCRM names some types by a localisation key; the name shown is made of
    the alias, or of the key's own tail."""
    name, alias = _named(answer.get("name", UNKNOWN)), _text(answer.get("alias"))
    if name.startswith(LOCALISED):
        name = (alias or name.replace(LOCALISED, "")).replace("_", " ").title()
    active = answer.get("is_active", True)
    if active is not None and type(active) is not bool:
        raise Unusual
    return (name, alias, active)


@dataclass(frozen=True)
class Landing:
    name: str                                 # as `meta.k2_journal` spells it
    table: str
    columns: Tuple[str, ...]                  # compared, as `read` answers them
    left_out: Tuple[str, ...]                 # the table's others, by name
    read: Callable[[Dict[str, Any]], Row]
    in_parts: bool = False                    # a batch is not the whole list


LANDINGS: Tuple[Landing, ...] = (
    Landing("buyers", "bronze.buyers", ("full_name", "phone", "email"),
            ("birthday", "note", "manager_id", "company_id", "company_name", "city", "region",
             "loyalty_program_name", "loyalty_level_name", "loyalty_discount",
             "loyalty_amount", "created_at", "updated_at", "mirrored_at"),
            _buyer, in_parts=True),
    Landing("products", "bronze.products", ("name", "category_id", "brand", "sku", "price"),
            ("mirrored_at",), _product),
    Landing("offers", "bronze.offers", ("product_id", "sku"), ("synced_at",), _offer),
    Landing("stocks", "bronze.offer_stocks",
            ("sku", "price", "purchased_price", "quantity", "reserve"), ("mirrored_at",), _stock),
    Landing("categories", "bronze.categories", ("name", "parent_id"), ("mirrored_at",),
            _category),
    Landing("managers", "bronze.managers", ("name", "email", "status"),
            ("is_retail", "first_order_date", "last_order_date", "order_count", "mirrored_at"),
            _manager),
    Landing("expense-types", "bronze.expense_types", ("name", "alias", "is_active"),
            ("mirrored_at",), _expense_type),
)


# ─── the names ───────────────────────────────────────────────────────────────

def differs(landing: Landing) -> str:
    """The landing's condition: one a table, so the digest's line says which."""
    return "landing_differs_" + landing.table.split(".")[1]


UNWATCHED = "landing_values_unwatched"
COMPARED = "landing_values_compared"          # the night's count, INFO, every night
CONDITIONS = (*map(differs, LANDINGS), UNWATCHED)

CLEARS: Dict[str, str] = {
    **{differs(one): f"a night finds every {one.table} row as KeyCRM answered"
       for one in LANDINGS},
    UNWATCHED: "a night reads the landing's answers and its table",
}
HUMAN_NAMES: Dict[str, str] = {
    **{differs(one): f"{one.table} rows are not what KeyCRM answered" for one in LANDINGS},
    UNWATCHED: "landing values could not be compared with KeyCRM's answers",
    COMPARED: "landing rows compared with KeyCRM's answers",
}


# ─── the comparison ──────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Batch:
    id: int
    rows: int
    waits: bool = False                       # no answer yet
    refused: bool = False
    skipped: FrozenSet[int] = frozenset()     # rows its answer says were not written


# What a row's newest answer comes to when it is not a row to compare.
NOT_COMPARED = "not compared"
SKIPPED = "skipped"
Said = Union[Row, str]


@dataclass
class Verdict:
    """One landing's night."""
    landing: Landing
    compared: int = 0
    not_compared: List[int] = field(default_factory=list)
    nameless: int = 0                         # answers that name no row
    skipped: int = 0
    notes: List[str] = field(default_factory=list)
    missing: List[int] = field(default_factory=list)
    differing: Dict[str, List[int]] = field(default_factory=dict)
    waits: bool = False
    unread: Optional[str] = None

    @property
    def wrong(self) -> List[int]:
        return sorted({*self.missing, *(i for ids in self.differing.values() for i in ids)})

    @property
    def blind(self) -> Optional[str]:
        """Why it was not watched, where nothing else says so: a batch that
        waits or was refused is `core/k2_watch.py`'s line."""
        if self.unread is None and not self.compared and not self.skipped and (
                self.not_compared or self.nameless):
            return "every answer holds a value of a kind the reading does not know"
        return self.unread

    def __str__(self) -> str:
        unusual = len(self.not_compared) + self.nameless
        notes = ([f"ids {_ids(self.not_compared)}"] if self.not_compared else []) + self.notes
        return (f"{self.landing.name}: compared {self.compared}, not compared {unusual}, "
                f"skipped {self.skipped}" + (f" ({'; '.join(notes)})" if notes else ""))


def _ids(ids: Sequence[int]) -> str:
    more = len(ids) - MAX_SAMPLES
    return ", ".join(map(str, sorted(ids)[:MAX_SAMPLES])) + (f" and {more} more" if more > 0
                                                           else "")


def _row_named(value: Any) -> Optional[int]:
    """The row an id names: a cast to INTEGER drops a fraction, so 5.0 is 5."""
    if type(value) is float and not math.isfinite(value):
        return None
    if isinstance(value, (int, float)) and int(value) in INT4:
        return int(value)
    return None


def said(landing: Landing, batch: Batch, answer: Any) -> Tuple[Optional[int], Said]:
    """The row one answer names, and what it says of it."""
    given = answer.get("id") if type(answer) is dict else None
    row = _row_named(given)
    if row is None:
        return None, NOT_COMPARED
    if batch.refused or row in batch.skipped:
        return row, SKIPPED
    try:
        return row, landing.read(answer) if type(given) is int else NOT_COMPARED
    except Unusual:
        return row, NOT_COMPARED


def to_read(landing: Landing, batches: Sequence[Batch]) -> Sequence[Batch]:
    """The batches whose answers decide the rows, in the order of the writes."""
    written = [place for place, one in enumerate(batches) if not one.refused]
    if landing.in_parts or not written:
        return batches
    return batches[written[-1]:]


def hold(verdict: Verdict, newest: Mapping[int, Said], stored: Mapping[int, Row]) -> None:
    """The rows as stored, held to what was said last of each."""
    for row, answer in newest.items():
        if answer == SKIPPED:
            verdict.skipped += 1
        elif not isinstance(answer, tuple):
            verdict.not_compared.append(row)
        else:
            verdict.compared += 1
            if row not in stored:
                verdict.missing.append(row)
                continue
            for column, meant, kept in zip(verdict.landing.columns, answer, stored[row]):
                if meant != kept:
                    verdict.differing.setdefault(column, []).append(row)


def findings(verdicts: Sequence[Verdict]) -> List[Any]:
    """A WARN a landing that differs or could not be watched, and always the
    one INFO line that says how much was compared."""
    from core.data_quality import IntegrityIssue, Severity

    found = []
    for one in verdicts:
        table = one.landing.table
        if one.blind is not None:
            found.append(IntegrityIssue(
                check_name=UNWATCHED, table_name=table, severity=Severity.WARN, count=1,
                description=f"{table} was not compared with KeyCRM's answers: {one.blind}"))
        if one.wrong:
            parts = [f"not in the table: {len(one.missing)} (ids {_ids(one.missing)})"
                     ] if one.missing else []
            parts += [f"{column}: {len(ids)} (ids {_ids(ids)})"
                      for column, ids in one.differing.items()]
            found.append(IntegrityIssue(
                check_name=differs(one.landing), table_name=table, severity=Severity.WARN,
                count=len(one.wrong), sample_ids=tuple(one.wrong[:MAX_SAMPLES]),
                description=f"{len(one.wrong)} of {one.compared} {table} row(s) are not what "
                            f"KeyCRM answered. {'; '.join(parts)}"))
    found.append(IntegrityIssue(
        check_name=COMPARED, table_name=k2_journal.PAYLOADS, severity=Severity.INFO,
        count=sum(one.compared for one in verdicts), description=". ".join(map(str, verdicts))))
    return found


# ─── the night ───────────────────────────────────────────────────────────────

# In the order the worker wrote them, one at a time a landing: an id is allotted
# before its batch is visible to it.
_BATCHES_SQL = f"""
SELECT landing, id, cardinality(payloads) AS rows, replayed_at IS NULL AS waits,
       COALESCE(answer ? '{k2_journal.REFUSED}', FALSE) AS refused, answer -> 'skipped' AS skipped
FROM {k2_journal.JOURNAL}
WHERE live AND (replayed_at IS NULL OR replayed_at > now() - make_interval(secs => $1))
ORDER BY replayed_at, id
"""
# LEFT JOIN: an answer nobody stores must fail the read. It may be the newest a
# row has, and the one before it would accuse the row.
_ANSWERS_SQL = f"""
SELECT p.body FROM {k2_journal.JOURNAL} j
CROSS JOIN LATERAL unnest(j.payloads) WITH ORDINALITY AS named (sha256, place)
LEFT JOIN {k2_journal.PAYLOADS} p ON p.sha256 = named.sha256
WHERE j.id = $1 ORDER BY named.place
"""


async def _connect() -> Any:
    import asyncpg

    from core.pg import dsn

    return await asyncpg.connect(dsn(), server_settings={"application_name": APPLICATION_NAME},
                                 timeout=10)


async def _batches(conn: Any) -> Dict[str, List[Batch]]:
    held: Dict[str, List[Batch]] = {}
    for row in await conn.fetch(_BATCHES_SQL, HELD_S):
        named = json.loads(row["skipped"]) if row["skipped"] else None
        rows = map(_row_named, named if isinstance(named, list) else ())
        held.setdefault(row["landing"], []).append(Batch(
            row["id"], row["rows"], row["waits"], row["refused"],
            frozenset(one for one in rows if one is not None)))
    return held


async def _look(conn: Any, landing: Landing, batches: Sequence[Batch]) -> Verdict:
    """One landing, inside the look's snapshot."""
    verdict = Verdict(landing)
    waiting = [one for one in batches if one.waits]
    if waiting:
        verdict.waits = True
        verdict.skipped = sum(one.rows for one in waiting)
        verdict.notes.append(f"batch {waiting[0].id} has no answer yet")
        return verdict
    read = to_read(landing, batches)
    refused = [one.id for one in read if one.refused]
    if refused:
        verdict.notes.append(f"{len(refused)} batch(es) refused, the last {refused[-1]}")
    newest: Dict[int, Said] = {}
    for batch in read:
        # One answer at a time, and of each only the columns compared are kept.
        async for record in conn.cursor(_ANSWERS_SQL, batch.id, prefetch=PREFETCH):
            row, answer = said(landing, batch, json.loads(record["body"]))
            if row is None:
                verdict.nameless += 1
            else:
                newest[row] = answer
    if not newest and not verdict.nameless:
        verdict.notes.append("no batch held")
        return verdict
    stored = await conn.fetch(
        f"SELECT id, {', '.join(landing.columns)} FROM {landing.table} WHERE id = ANY($1::int[])",
        [row for row, answer in newest.items() if isinstance(answer, tuple)])
    hold(verdict, newest, {one["id"]: tuple(one)[1:] for one in stored})
    return verdict


async def judge(*, looks: int = LOOKS, again_s: float = LOOK_AGAIN_S) -> List[Verdict]:
    """Every landing in one snapshot; those that wait for the worker's answer
    again in a new one, a minute later. It only reads, and takes no lock but a
    reader's, which holds up neither the worker nor the trim."""
    night: Dict[str, Verdict] = {}
    conn = await _connect()
    try:
        for look in range(looks):
            if look:
                await asyncio.sleep(again_s)
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                await conn.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
                held = await _batches(conn)
                for landing in LANDINGS:
                    if landing.name in night and not night[landing.name].waits:
                        continue
                    try:
                        async with conn.transaction():    # a savepoint: one landing's own
                            night[landing.name] = await _look(conn, landing,
                                                              held.get(landing.name, ()))
                    except Exception as exc:  # noqa: BLE001 — the other landings are read
                        logger.error("landing values: %s not read: %s", landing.name, _what(exc))
                        night[landing.name] = Verdict(landing, unread=_what(exc))
            if not any(one.waits for one in night.values()):
                break
    finally:
        await conn.close()
    return [night[landing.name] for landing in LANDINGS]


def _what(exc: BaseException) -> str:
    """An error by its class and the line here it came through. Never its text,
    which may quote a value."""
    lines = [f"{one.name}:{one.lineno}" for one in traceback.extract_tb(exc.__traceback__)
             if one.filename == __file__]
    return " in ".join([type(exc).__name__, *lines[-1:]])


async def run_nightly(*, looks: int = LOOKS, again_s: float = LOOK_AGAIN_S) -> Dict[str, Any]:
    """The job: compare, and journal the night. Never raises."""
    from core import dq_journal
    from core.pg import DSN_ENV

    if not os.getenv(DSN_ENV):
        return {"skipped": f"{DSN_ENV} is not set"}
    started = datetime.now(timezone.utc)
    try:
        verdicts = await judge(looks=looks, again_s=again_s)
        issues = findings(verdicts)
        error = None if any(one.compared for one in verdicts) else (
            "compared nothing: " + ". ".join(
                f"{one}{': ' + one.unread if one.unread else ''}" for one in verdicts))
    except Exception as exc:  # noqa: BLE001 — a night nobody looked is a failed run
        issues, error = [], f"compared nothing: {_what(exc)}"
    ended = datetime.now(timezone.utc)
    try:
        run_id = await dq_journal.journal_run(
            started_at=started, ended_at=ended, as_of=ended, window_start=ended.date(),
            window_end=ended.date(), layer=LAYER, issues=issues, discrepancies=[],
            error_message=error)
    except Exception as exc:  # noqa: BLE001 — a check never fails the scheduler
        logger.error("landing values: the run was not journalled: %s", _what(exc))
        return {"error": _what(exc)}
    result = {"run_id": run_id, "compared": sum(i.count for i in issues
                                                if i.check_name == COMPARED),
              "findings": [i.check_name for i in issues if i.check_name != COMPARED],
              "error": error}
    logger.info("landing values: %s", result)
    return result
