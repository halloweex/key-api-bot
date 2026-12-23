"""The К2 harness's batches of the buyers: the payloads, the tables they are
written over, the door they go through and the readers of what came of them.

KeyCRM's answers to the buyers step, the parse's shapes from the frozen
contract among them (`rust/contract/buyers.json`).
Run by `tests/integration/test_rust_k2_live.py`, against what Python's writer did
with each (`tests/helpers/k2_golden.py`).
"""
from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Tuple, Union


# The parse's cases, and how Python's writer judged each: frozen with the
# contract the worker is held to.
CASES = json.loads((Path(__file__).resolve().parents[2] / "rust" / "contract" / "buyers.json")
                   .read_text(encoding="utf-8"))["parse_cases"]


LIVE = "bronze.buyers"
LIVE_CONTACTS = "bronze.buyer_contacts"
VERDICTS = "app.buyer_gender"
OWNERS = [f"owner:{table}" for table in (LIVE, LIVE_CONTACTS, VERDICTS)]
ANSWER = "buyers"


COLUMNS = (
    "id", "full_name", "birthday", "note", "phone", "email", "manager_id", "company_id",
    "company_name", "city", "region", "loyalty_program_name", "loyalty_level_name",
    "loyalty_discount", "loyalty_amount", "created_at", "updated_at")
CONTACT_COLUMNS = ("buyer_id", "contact_type", "value", "is_primary")
SEEDED_AT = "2001-01-01 00:00:00+00"
UTC = timezone.utc

# The buyers as earlier syncs left them, in both pairs of tables.
SEEDED = [
    # Never named by a batch here: kept, row and contacts.
    (900, "Kept, though no longer served", date(1990, 1, 5), "Примітка", "+380509000000",
     "kept@example.com", 4, 300, "ТОВ Збережене", "Київ", "Київська", "Програма", "Gold",
     Decimal("5.00"), Decimal("1200.50"), datetime(2024, 1, 5, 10, tzinfo=UTC),
     datetime(2024, 1, 6, 12, tzinfo=UTC)),
    # `buyer_payload(3)`: the production shape serves it again.
    (1003, "Старе ім'я", None, None, "+380500000003", None, None, None, None, None, None,
     None, None, None, None, None, None),
]
SEEDED_CONTACTS = [
    (900, "email", "kept@example.com", True),
    (900, "phone", "+380509000000", True),
    (1003, "phone", "+380500000003", True),
    # KeyCRM no longer lists it: a batch serving 1003 drops it.
    (1003, "phone", "+380671111111", False),
]


def buyer_payload(i: int) -> Dict[str, Any]:
    """A buyer as KeyCRM serves one, varied by `i`."""
    buyer: Dict[str, Any] = {
        "id": 1000 + i, "full_name": f"Покупець {i}",
        "phone": [f"+38050{i:07d}"] + ([f"+38067{i:07d}"] if i % 3 == 0 else []),
        "email": [f"buyer{i}@example.com"] if i % 2 else [],
        "created_at": f"2024-0{1 + i % 9}-1{i % 10}T0{i % 10}:15:00.000000Z",
        "updated_at": f"2025-0{1 + i % 9}-1{i % 10} 12:00:00+0{i % 5}:00",
    }
    if i % 4 == 0:
        buyer["birthday"] = f"19{60 + i % 40}-{1 + i % 12}-{1 + i % 28}"
    if i % 5 == 0:
        buyer["loyalty"] = [{"loyalty_program_name": "Програма", "loyalty_program_level_name": "L",
                             "discount": i % 20, "amount": f"{i * 101.25}"}]
    if i % 6 == 0:
        buyer["shipping"] = [{"city": "Київ", "region": "Київська"}]
    if i % 7 == 0:
        buyer["manager"] = {"id": 4 + i % 5}
        buyer["company"] = {"id": 300 + i, "name": f"ТОВ {i}"}
    return buyer


def _text(payloads: Any) -> str:
    return json.dumps(payloads, ensure_ascii=False)


VALID = {"id": 50, "full_name": "Valid", "phone": ["+380500000050"]}


def _after_valid(raw: str) -> str:
    """A payload written as JSON text by hand, after a valid one."""
    return _text([VALID]).rstrip("]") + ", " + raw + "]"


def _shapes() -> List[Dict[str, Any]]:
    """Every payload of the contract's that Python reads and writes, each
    under an id of its own: the parse's shapes against a real Postgres."""
    shapes: List[Dict[str, Any]] = []
    ids = set()
    for n, case in enumerate(CASES):
        payload, judged = case["payload"], case["python"]
        if case["gap"] or not isinstance(payload, dict):
            continue
        if "error" in judged or judged["refused"] or "OverflowError" in judged["sent"].values():
            continue
        payload = dict(payload)
        if payload.get("id") == 200:
            payload["id"] = 3000 + n
        if payload.get("id", 0) not in ids:
            ids.add(payload.get("id", 0))
            shapes.append(payload)
    return shapes


def _skipped() -> List[Tuple[str, str]]:
    """Every payload of the contract's that `_refusal` refuses, each after a
    valid one, which the batch writes. Its id kept where the refusal is the
    id's and sorts beside 50; text, null and a list do not, and stop the
    batch (`STOPPED`)."""
    skipped = []
    for n, case in enumerate(CASES):
        label, payload, judged = case["label"], case["payload"], case["python"]
        if case["gap"] or not isinstance(payload, dict):
            continue
        if "error" in judged or not judged["refused"]:
            continue
        payload = dict(payload)
        if payload.get("id") == 200:
            payload["id"] = 3000 + n
        elif isinstance(payload.get("id"), (str, list)) or payload.get("id", 0) is None:
            continue
        skipped.append((label, _text([VALID, payload])))
    return skipped


SHAPES = _shapes()
# What the worker refused or skipped until К2 step 5a, written as Python
# writes it: `VALID` and the other. (label, text)
READ_AS_PYTHON: List[Tuple[str, str]] = [
    ("-0 for an id", _after_valid('{"id": -0, "full_name": "Zero"}')),
    ("-0 for a phone", _after_valid('{"id": 51, "phone": [-0]}')),
    # A bare `-0` is false and no email at all, on both sides; in the list
    # it is Python's "0".
    ("-0 for a second email", _after_valid('{"id": 51, "email": ["x@example.com", -0]}')),
    ("-0 for a manager", _after_valid('{"id": 51, "manager": {"id": -0}}')),
    ("-0 for a company", _after_valid('{"id": 51, "company": {"id": -0}}')),
    ("-0.0 for a phone", _after_valid('{"id": 51, "phone": ["p", -0.0]}')),
    ("a stamp without a zone", _text([VALID, {"id": 51, "created_at": "2024-01-05T10:00:00"}])),
    ("a date for a stamp", _text([VALID, {"id": 51, "updated_at": "2024-01-05"}])),
    ("a discount in Arabic-Indic digits",
     _text([VALID, {"id": 51, "loyalty": [{"discount": "١٢", "amount": "\u3000１_０\xa0"}]}])),
]
WRITES = [
    # 48 buyers out of order, one of them seeded: its contacts are replaced.
    ("the production shape, out of order",
     _text([buyer_payload((i * 17) % 48) for i in range(48)]), 48),
    ("two portions: 600 buyers, 500 to a transaction",
     _text([buyer_payload(i) for i in range(600)]), 600),
    ("the parse's shapes", _text(SHAPES), len(SHAPES)),
    ("a buyer served again: its row and its contacts replaced",
     _text([{"id": 1003, "full_name": "Нове ім'я", "phone": ["+380500000003"]}]), 1),
    ("a buyer served with no phone and no email loses its contacts",
     _text([{"id": 1003, "full_name": "Старе ім'я"}]), 1),
    ("one id twice: the later payload wins",
     _text([{"id": 61, "full_name": "First", "phone": ["a"]},
            {"id": 61, "full_name": "Second", "phone": ["b"]}]), 1),
    ("one key twice in an object: the later value wins",
     '[{"id": 62, "full_name": "First", "full_name": "Second"}]', 1),
    ("5 and 5.0 are one key: the float wins, and is skipped",
     _text([VALID, {"id": 5}, {"id": 5.0}]), 1),
    ("true and 1 are one key: true wins, and is skipped",
     _text([VALID, {"id": 1, "full_name": "one"}, {"id": True}]), 1),
    ("answers that are not objects are skipped", _text([None, "x", [], {}, 5, VALID]), 1),
    ("the edges of int4",
     _text([{"id": 2 ** 31 - 1, "full_name": "Max"}, {"id": -2 ** 31, "full_name": "Min"}]), 2),
    ("an empty batch writes nothing", "[]", 0),
    # asyncpg's encoder refuses the stamp inside the portion's transaction:
    # Python rolls it back and writes the portion buyer by buyer, and so
    # does the worker. Five transactions on each side.
    ("a stamp asyncpg refuses: the portion is written buyer by buyer",
     _text([buyer_payload(i) for i in range(5)]
           + [{"id": 1700, "created_at": "0001-01-01T00:00:00+04:00"}]), 5),
    *[(f"skips a buyer: {label}", text, 1) for label, text in _skipped()],
    *[(f"reads as Python: {label}", text, 2) for label, text in READ_AS_PYTHON],
]
# Batches Python refuses whole, writing nothing.
REFUSES = "refuses"
STOPPED: List[Tuple[str, str]] = [
    ("every buyer skipped", _text([{"id": 1, "note": 5}, {"id": 2, "city": None, "note": ["x"]}])),
    ("a null id alone", _text([{"id": None}])),
    ("a null id beside another", _text([VALID, {"id": None}])),
    ("text ids beside numbers", _text([VALID, {"id": "2"}])),
    ("text ids alone", _text([{"id": "1"}, {"id": "2"}])),
    ("a list for an id", _text([VALID, {"id": [1]}])),
    ("a stamp that is a number", _text([VALID, {"id": 2, "created_at": 5}])),
    ("phones that are an object", _text([VALID, {"id": 2, "phone": {"a": 1}}])),
    ("a shipping address that is text", _text([VALID, {"id": 2, "shipping": ["x"]}])),
    ("a discount float() cannot read", _text([VALID, {"id": 2, "loyalty": [{"discount": "x"}]}])),
    # Python's defect, kept: `date()` raises OverflowError past C's int.
    ("a birthday past C's int", _text([VALID, {"id": 2, "birthday": "3000000000-01-01"}])),
    ("every buyer's stamp refused by asyncpg",
     _text([{"id": 2, "updated_at": "9999-12-31T23:00:00-02:00"}])),
]
BATCHES: List[Tuple[str, str, Union[int, str]]] = [
    *WRITES, *[(f"refused: {label}", text, REFUSES) for label, text in STOPPED]]

# Files Python reads and serde_json does not: Python writes `VALID` and
# skips or writes the other, and the worker refuses the batch. (label, text,
# what Python writes)
REFUSED_BY_THE_WORKER: List[Tuple[str, str, int]] = [
    ("NaN for an id", _after_valid('{"id": NaN}'), 1),
    ("NaN for a discount", _after_valid('{"id": 51, "loyalty": [{"discount": NaN}]}'), 1),
    ("Infinity for an amount", _after_valid('{"id": 51, "loyalty": [{"amount": Infinity}]}'), 1),
    ("a number past f64 for a note", _after_valid('{"id": 51, "note": 1e400}'), 1),
    ("a lone surrogate in a name", _after_valid('{"id": 51, "full_name": "a\\ud800b"}'), 1),
    ("a lone surrogate in a phone", _after_valid('{"id": 51, "phone": ["a\\ud800b"]}'), 1),
    ("nesting past 128",
     _after_valid('{"id": 51, "note": ' + "[" * 130 + "]" * 130 + "}"), 1),
]
# Buyers Python writes and the worker skips, writing the rest:
# (label, text, the buyer's id).
SKIPPED_BY_THE_WORKER: List[Tuple[str, str, int]] = [
    ("an integer past u64 for a phone",
     _after_valid('{"id": 51, "phone": ["p", 100000000000000000000]}'), 51),
]


async def _clean(pool) -> None:
    async with pool.acquire() as conn:
        for table in (LIVE_CONTACTS, LIVE, VERDICTS):
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", OWNERS)


async def _seed(pool) -> None:
    await _clean(pool)
    placeholders = ", ".join(f"${i}" for i in range(1, len(COLUMNS) + 1))
    async with pool.acquire() as conn:
        await conn.executemany(
            f"INSERT INTO {LIVE} ({', '.join(COLUMNS)}, mirrored_at) "
            f"VALUES ({placeholders}, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)
        await conn.executemany(
            f"INSERT INTO {LIVE_CONTACTS} ({', '.join(CONTACT_COLUMNS)}, mirrored_at) "
            f"VALUES ($1, $2, $3, $4, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED_CONTACTS)


async def _buyers(pool, table: str) -> List[Tuple[Any, ...]]:
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(
            f"SELECT {', '.join(COLUMNS)} FROM {table} ORDER BY id")]


async def _contacts(pool, table: str) -> List[Tuple[Any, ...]]:
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(
            f"SELECT {', '.join(CONTACT_COLUMNS)} FROM {table} "
            f"ORDER BY buyer_id, contact_type, value")]


async def _tables(pool, buyers: str, contacts: str) -> Tuple[List[Any], List[Any]]:
    return await _buyers(pool, buyers), await _contacts(pool, contacts)


async def _touched(pool, buyers: str, contacts: str) -> Tuple[List[int], List[Any], int]:
    """The buyers and the contacts a batch stamped, and how many stamps they
    carry between them: one a transaction, `now()` being the transaction's."""
    since = f"mirrored_at > TIMESTAMPTZ '{SEEDED_AT}'"
    async with pool.acquire() as conn:
        ids = [r[0] for r in await conn.fetch(
            f"SELECT id FROM {buyers} WHERE {since} ORDER BY id")]
        rows = [tuple(r) for r in await conn.fetch(
            f"SELECT buyer_id, contact_type, value FROM {contacts} WHERE {since} "
            f"ORDER BY buyer_id, contact_type, value")]
        stamps = await conn.fetchval(
            f"SELECT count(DISTINCT mirrored_at) FROM ("
            f"SELECT mirrored_at FROM {buyers} WHERE {since} UNION ALL "
            f"SELECT mirrored_at FROM {contacts} WHERE {since}) AS written")
    return ids, rows, stamps
