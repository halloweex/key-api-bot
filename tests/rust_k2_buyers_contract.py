"""The contract the Rust buyers load (rust/crates/ks-worker) is held to.

The plan's К2 (revision 4): chain 4's buyers ported to Rust and written
beside `bronze.buyers` and `bronze.buyer_contacts` before they ever write
them. What the load does that is a text or a rule is exported here, from the
Python modules that own it, into `rust/contract/buyers.json`:

* the tables, the row's and the contact's fields (`core.landing_rows`), the
  name of a buyer without one, and the portion and the loyalty NUMERICs
  (`core.pg_buyers_write`);
* every statement `core.pg_buyers_write.upsert_buyers` sends in a portion's
  transaction, in order: the upsert and the contacts' delete and insert,
  which the port sends into its shadows, and the chain's own, which its live
  write sends too (К2 step 4, `landing/buyers/live.rs`) — and the same
  transaction when the verdicts fail, which marks them stale; the stale
  mark's text; the wait for a connection and the write phase's deadline;
* CPython's own answers where the port reads through `ks_worker::py`:
  `datetime.fromisoformat`, `float(str)` and `repr(float)`;
* what `Buyer.from_api` and `parse_buyers` make of every payload below, the
  column `_refusal` refuses it on, and what asyncpg's encoder makes of its
  stamps (`astimezone(timezone.utc)`, or the `OverflowError` it raises);
* what the buyers step does with every batch below (`run_step`, the real
  `SyncService.sync_missing_buyers` with KeyCRM and the pool stood in for):
  what each transaction is sent, or the failure it records.

A payload marked with a gap is one the port names rather than reproduces
(the module's docs in `landing/buyers.rs`): Python writes it, and the port
leaves that buyer out and names it. Since К2 step 5a one is left: an integer
past u64 as a contact, which serde_json reads as a float. A stamp without an
offset is sent as asyncpg sends it, in the process's zone, which this file
states as UTC (`local_zone`), the zone the Rust tests read in; the worker
reads its own `TZ`, set as web's. `-0`, `NaN` and a lone surrogate cannot be
said in a payload Python writes as JSON; the harness sends them as text.

`rust/crates/ks-worker/tests/k2_buyers_contract.rs` holds the Rust side to
the file, and `tests/unit/test_rust_k2_buyers_contract.py` holds the file to
the app. The write itself is the harness's to prove against a real Postgres
(`tests/integration/test_rust_k2_buyers.py`), which drives the same step.

Every payload is synthetic: the repository is public.

Regenerate (in the Python image CI uses):

    python tests/rust_k2_buyers_contract.py
"""
from __future__ import annotations

import asyncio
import json
import pathlib
import re
import struct
import sys
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterator, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "buyers.json"

# The chain's claim of its owner rows, patched out and named in its place.
CLAIM = "<chain_latch.claim>"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


async def run_step(payloads: List[Any], hand_over: Any = None) -> Dict[str, Any]:
    """What the buyers step does with KeyCRM's answers `payloads`: the count
    it returns, or the class of the failure it records.

    The step, its fetch's filter, `Buyer.from_api`, the sort and the writer
    are the app's. Around them: the selection names one id per answer, KeyCRM
    serves the answers in that order, the watermark's stamp is not written,
    and the hand-over is `hand_over`, Python's own write unless one is given
    (`tests/helpers/worker_stand_in.py`). The writer reaches whatever
    `core.pg.get_pool` gives."""
    from tests.helpers import worker_stand_in
    from core.keycrm import KeyCRMClient
    from core.store import AnalyticsStore
    from core.sync_service import SyncService

    client = KeyCRMClient(api_key="contract-only")

    async def answer(buyer_id: int) -> Any:
        return payloads[buyer_id]

    store = AnalyticsStore()
    service = SyncService(store)
    with patch.object(client, "get_customer", new=answer), \
            patch.object(store, "get_missing_buyer_ids",
                         AsyncMock(return_value=list(range(len(payloads))))), \
            patch.object(store, "set_last_sync_time", AsyncMock()), \
            patch("core.k2_executor.hand_over", hand_over or worker_stand_in.hand_over), \
            patch("core.sync_service.get_async_client", AsyncMock(return_value=client)):
        written = await service.sync_missing_buyers()
    error = service.buyer_sync_state.last_error_class
    return {"error": error} if error else {"written": written}


def _bits(value: float) -> str:
    return struct.pack(">d", value).hex()


def _stamp(value: Optional[datetime]) -> Optional[List[Any]]:
    """`fromisoformat`'s fields, and the offset in microseconds or null."""
    if value is None:
        return None
    offset = value.utcoffset()
    return [value.year, value.month, value.day, value.hour, value.minute, value.second,
            value.microsecond, None if offset is None else offset // timedelta(microseconds=1)]


# The process zone this file is written for: asyncpg's encoder reads a
# stamp without an offset in it (`astimezone`).
LOCAL_ZONE = "UTC"


def _sent(value: Optional[datetime]) -> Any:
    """What asyncpg's timestamptz encoder sends: the UTC instant in
    microseconds since 1970, a stamp without an offset read in
    `LOCAL_ZONE`, or the error `astimezone` raises."""
    if value is None:
        return None
    if value.utcoffset() is None:
        from zoneinfo import ZoneInfo

        value = value.replace(tzinfo=ZoneInfo(LOCAL_ZONE))
    try:
        utc = value.astimezone(timezone.utc)
    except OverflowError:
        return "OverflowError"
    return (utc - EPOCH) // timedelta(microseconds=1)


# `datetime.fromisoformat`, where the C parser parts from `_pydatetime` too.
ISO_CASES: List[str] = [
    "2026-09-07T14:31:22.000000+00:00", "2026-09-07T14:31:22+04:00", "2026-09-07T14:31:22",
    "2026-09-07", "2024-01-05T10:00:00-05:30", "2024-01-05T10:00:00+0400", "2024-01-05T10:00+04",
    "20240105T100000", "2024W011T10", "2024-W01-1T10:00", "2020-W53-7", "2024-W53-1", "2024W53",
    "2024-W01", "2024-001", "0000-01-01", "0001-01-01T00:00:00+04:00",
    "9999-12-31T23:59:59.999999", "9999-12-31T24:00", "2024-01-05T24:00", "2024-12-31T24:00:00",
    "2024-01-05T24:00:01", "2024-02-30T24:00", "2024-01-00T24:00", "2024-00-00T24:00",
    "2024-01-05T10:00:00.1234567", "2024-01-05T10:00:00,5", "2024-01-05T10", "2024-01-05T1",
    "2024-01-05T", "2024-01-05T10:00:00+24:00", "2024-01-05T10:00:00+23:59:59.999999",
    "2024-01-05T10:00:00-00:00", "2024-01-05T10:00:00+04:0", "2024-01-05T10:00:00+00:00Z",
    "2024-01-05x10:00", "2024-01-05é10:00", "2024-01-05\U0001F60010:00", "2024-01-05\x0010:00",
    "2024-01-05T10:00:00 +04:00", "2024-01-05T10:00:00xZ", "2024-01-05T10:00:00xx+04:00",
    "2024-01-05T10:00:00.+04:00", "2024-01-05T10:00:00,Z", "2024-01-05T10:00:00.",
    "2024-01-05T10:00:00.1x+04:00", "2024-01-05T10:00:00.1234567x+04:00",
    "2024-01-05T10:00:00.123456é+04:00", "2024-01-05T10:00:00.12é+04:00",
    "2024-01-05T10:00:00+04:00\x00", "2024-01-05T10:00:00+04:00\x00x", "2024-01-05T10:00:00\x00",
    "2024-01-05T10:00:00Z\x00", "2024-01-05T10\x00:00", "2024-01-05T10x+04:00",
    "2024-01-05T100000x+04:00", "2024-01-05T10000012", "2024-01-05T1000001234",
    "2024-01-05T10:00:00+00:60", "2024-01-05T10:00:00+99:99", "2024-01-05T10:00:00+000000.5",
    "2024-01-05T10:00:00-04:00:00.5", "2024-01-05T10:00:00+04:00:30,5", "2024-01-05T10:00:00+4",
    "2024-01-05T10:00:00+0000000", "2024-01-05T10Z", "2024-01-05TZ", "2024-01-05T-04:00",
    "2024-01-05T25:00", "2024-01-05T23:60", "2024-01-05T23:59:60", "2024-13-01", "2024-1-5",
    "+2024-01-05", "2024/01/05", "abcdefg", "2024-01", "2024-01-0510:00", "2024-01-05-10:00",
    "2024W0110:00", "2024W01110:00", "2024-W01é10:00", "٢٠٢٤-01-05",
    "2024-01-05T١٠:00",
]

# `float(text)`, as a loyalty figure given as text goes through it.
FLOAT_CASES: List[str] = [
    "12.5", " 12.5 ", "1_000", "1__0", "_1", "1_", "1_.5", "1.5_0", "1e1_0", "nan", "-NaN", "inf",
    "+Infinity", "infinit", "1e400", "-1e400", "1e-400", "0x10", "1.", ".5", ".", "\xa012\xa0",
    "\x1c12", "12\x85", " 12", "1 2", "", " ", "+-1", "1e", "1e+", "12\x00", "1.5e+3",
    "  -0  ", "1E5", "١٫٥", "½", "1\x7f", "999.995", "2.675",
]

# `repr(float)`: the shortest digits, the notation's thresholds, and a tie.
REPR_CASES: List[float] = [
    1e16, 1e15, 9999999999999998.0, 1e-4, 1e-5, 1.5e-7, 0.1, 380501234567.0, 1e22, 5e-324,
    1.7976931348623157e308, 2.675, -0.0, 0.0, -1.5, 123456789012345678.0, 1767992716437333.25,
    1686640716139064.25,
]

FULL = {
    "id": 101, "full_name": "Тестова Покупниця", "birthday": "1990-01-05", "note": "Примітка",
    "phone": ["+380500000001", "+380500000002"], "email": ["buyer101@example.com"],
    "manager": {"id": 4}, "company": {"id": 3, "name": "Компанія"},
    "shipping": [{"city": "Київ", "region": "Київська"}, {"city": "Львів"}],
    "loyalty": [{"loyalty_program_name": "Програма", "loyalty_program_level_name": "Gold",
                 "discount": 5, "amount": 1200.5}],
    "created_at": "2024-01-05T10:00:00.000000Z", "updated_at": "2024-01-06 12:00:00+02:00",
}


def _with(**fields: Any) -> Dict[str, Any]:
    return {"id": 200, **fields}


# (label, payload, gap): every shape `from_api`, the parse and `_refusal`
# distinguish. The gap names the reason the port refuses a payload Python
# writes (`Reason` in `landing/buyers.rs`).
CASES: List[Tuple[str, Any, Optional[str]]] = [
    # The shapes KeyCRM serves.
    ("a buyer", FULL, None),
    ("only an id", {"id": 102}, None),
    ("no id is 0", {"full_name": "x"}, None),
    ("a stamp with an offset", _with(created_at="2024-01-05T10:00:00+04:00"), None),
    ("a stamp with a space and microseconds",
     _with(updated_at="2024-01-05 10:00:00.123456+00:00"), None),
    ("a stamp in lowercase z is not read", _with(created_at="2024-01-05T10:00:00z"), None),
    ("a space before the zone becomes a T, which the C parser passes",
     _with(created_at="2024-01-05 10:00:00 +04:00"), None),
    ("a stamp at 24:00", _with(created_at="2024-01-05T24:00:00Z"), None),
    ("more than six fraction digits", _with(created_at="2024-01-05T10:00:00.123456789Z"), None),
    ("an unreadable stamp is null", _with(created_at="garbage"), None),
    ("an empty stamp is null", _with(created_at=""), None),
    ("an empty list for a stamp is null", _with(updated_at=[]), None),
    # The name.
    ("an empty name", _with(full_name=""), None),
    ("a null name", _with(full_name=None), None),
    ("a name of spaces", _with(full_name="   "), None),
    ("a name of Unicode spaces", _with(full_name="　 \x1c"), None),
    ("a name of NUL", _with(full_name="\x00\x00"), None),
    ("a name with NUL", _with(full_name="a\x00b"), None),
    ("a name kept with its spaces", _with(full_name="\xa0Ім'я\xa0"), None),
    ("zero for a name", _with(full_name=0), None),
    ("false for a name", _with(full_name=False), None),
    ("an empty list for a name", _with(full_name=[]), None),
    ("a number for a name", _with(full_name=5), None),
    ("true for a name", _with(full_name=True), None),
    ("a list for a name", _with(full_name=["x"]), None),
    # The birthday: DuckDB's grammar.
    ("a birthday without leading zeros", _with(birthday="1990-1-5"), None),
    ("a birthday with slashes", _with(birthday="1990/01/05"), None),
    ("a birthday with backslashes", _with(birthday="1990\\01\\05"), None),
    ("a birthday with spaces", _with(birthday="1990 01 05"), None),
    ("a birthday after spaces", _with(birthday=" \t1990-01-05"), None),
    ("a birthday after NUL", _with(birthday="\x00 1990-01-05"), None),
    ("a birthday with a time", _with(birthday="1990-01-05T10:00"), None),
    ("a birthday with a third day digit", _with(birthday="1990-01-051"), None),
    ("a birthday that is no date", _with(birthday="1990-02-30"), None),
    ("a birthday in year 0", _with(birthday="0000-01-01"), None),
    ("a birthday past year 9999", _with(birthday="10000-01-01"), None),
    ("a birthday in C's largest int", _with(birthday="2147483647-01-01"), None),
    ("a birthday with leading zeros", _with(birthday="000000000001990-01-05"), None),
    ("a birthday at epoch", _with(birthday="EPOCH "), None),
    ("a birthday at epoch and more", _with(birthday="epochx"), None),
    ("a birthday before Christ", _with(birthday="1990-01-05 (bc)"), None),
    ("a birthday with BC unspaced", _with(birthday="1990-01-05(BC)"), None),
    ("an empty birthday", _with(birthday=""), None),
    ("a number for a birthday", _with(birthday=19900105), None),
    ("true for a birthday", _with(birthday=True), None),
    ("a list for a birthday", _with(birthday=[1990, 1, 5]), None),
    ("a birthday in Arabic-Indic digits", _with(birthday="١٩٩٠-01-05"), None),
    # Phones and emails.
    ("a phone as text", _with(phone="+380500000003"), None),
    ("an empty phone", _with(phone=""), None),
    ("phones with an empty first", _with(phone=["", "p", "p"]), None),
    ("phones repeated", _with(phone=["p", "p"]), None),
    ("phones the same once NUL is dropped", _with(phone=["a\x00", "a"]), None),
    ("a phone as an integer", _with(phone=[380501234567]), None),
    ("a phone as a float", _with(phone=[380501234567.0, 1e16, 1.5e-7]), None),
    ("phones that are not text", _with(phone=[True, None, {"a": 1}, [1], "p"]), None),
    ("an email and a phone with one value", _with(phone=["x@example.com"], email=["x@example.com"]),
     None),
    ("an empty object for phones", _with(phone={}), None),
    ("zero for phones", _with(phone=0), None),
    ("a phone of -0.0", _with(phone=[-0.0]), None),
    ("a phone past u64", _with(phone=["p", 10 ** 20]), "IntegerPastU64"),
    # The manager and the company.
    ("a null manager beside a manager_id", _with(manager=None, manager_id=9), None),
    ("no manager beside a manager_id", _with(manager_id=9), None),
    ("a manager that is a number", _with(manager=1, manager_id=9), None),
    ("a manager that is text, with no manager_id", _with(manager="x"), None),
    ("an empty manager object", _with(manager={}, manager_id=9), None),
    ("a company without an id", _with(company={"name": "C"}), None),
    ("a company that is a list", _with(company=[1]), None),
    ("an empty company", _with(company={}), None),
    # Shipping and loyalty.
    ("no shipping address", _with(shipping=[]), None),
    ("an empty shipping address", _with(shipping=[{}]), None),
    ("shipping that is an object", _with(shipping={"city": "x"}), None),
    ("loyalty figures as text", _with(loyalty=[{"discount": " 12.5 ", "amount": "1_000.25"}]), None),
    ("loyalty figures false", _with(loyalty=[{"discount": "", "amount": None}]), None),
    ("loyalty figures true", _with(loyalty=[{"discount": True, "amount": False}]), None),
    ("an empty loyalty programme", _with(loyalty=[{}]), None),
    ("no loyalty programme", _with(loyalty=[]), None),
    ("loyalty that is an object", _with(loyalty={"discount": 5}), None),
    ("a discount just under its bound", _with(loyalty=[{"discount": 999.994}]), None),
    ("a discount of 2.675", _with(loyalty=[{"discount": 2.675}]), None),
    ("an amount just under its bound", _with(loyalty=[{"amount": 9999999999.994}]), None),
    ("a discount in Arabic-Indic digits", _with(loyalty=[{"discount": "١٢"}]), None),
    ("an amount in fullwidth digits and spaces",
     _with(loyalty=[{"amount": "\u3000１_０.５\u00a0"}]), None),
    # Rows `_refusal` refuses, by the column it names first.
    ("a null id", {"id": None}, None),
    ("a string id", {"id": "5"}, None),
    ("a float id", {"id": 5.0}, None),
    ("-0.0 for an id", {"id": -0.0}, None),
    ("true for an id", {"id": True}, None),
    ("a list for an id", {"id": [5]}, None),
    ("an id past int4", {"id": 2 ** 31}, None),
    ("an id past u64", {"id": 10 ** 20}, None),
    ("the largest int4", {"id": 2 ** 31 - 1}, None),
    ("the smallest int4", {"id": -2 ** 31}, None),
    ("a number for a note", _with(note=5), None),
    ("a NUL in a note", _with(note="a\x00b"), None),
    ("a manager id that is text", _with(manager={"id": "4"}), None),
    ("a manager id that is a float", _with(manager={"id": 4.0}), None),
    ("a manager id that is true", _with(manager={"id": True}), None),
    ("a manager id past int4", _with(manager={"id": 2 ** 31}), None),
    ("a company id that is text", _with(company={"id": "3"}), None),
    ("a company name that is a number", _with(company={"id": 3, "name": 5}), None),
    ("a city that is a number", _with(shipping=[{"city": 5}]), None),
    ("a region that is a list", _with(shipping=[{"region": ["x"]}]), None),
    ("a programme name that is a number", _with(loyalty=[{"loyalty_program_name": 5}]), None),
    ("a NaN discount", _with(loyalty=[{"discount": "nan"}]), None),
    ("an infinite amount", _with(loyalty=[{"amount": "1e400"}]), None),
    ("a discount on its bound", _with(loyalty=[{"discount": 999.995}]), None),
    ("a discount of 1000", _with(loyalty=[{"discount": 1000}]), None),
    ("an amount of 10^10", _with(loyalty=[{"amount": 1e10}]), None),
    ("the id is judged before the name", {"id": "5", "full_name": 5}, None),
    ("the note before the city", _with(note=5, shipping=[{"city": 5}]), None),
    ("the text before the figures", _with(note=5, loyalty=[{"discount": "nan"}]), None),
    # Stamps asyncpg cannot send, and stamps without a zone.
    ("an instant before year 1", _with(created_at="0001-01-01T00:00:00+04:00"), None),
    ("an instant past year 9999", _with(updated_at="9999-12-31T23:00:00-02:00"), None),
    ("a stamp without a zone", _with(created_at="2024-01-05T10:00:00"), None),
    ("a date for a stamp", _with(updated_at="2024-01-05"), None),
    # Payloads that stop the batch.
    ("a number for a stamp", _with(created_at=5), None),
    ("true for a stamp", _with(updated_at=True), None),
    ("an object for phones", _with(phone={"a": 1}), None),
    ("a number for phones", _with(phone=5), None),
    ("true for emails", _with(email=True), None),
    ("a shipping address that is text", _with(shipping=["x"]), None),
    ("a null shipping address", _with(shipping=[None]), None),
    ("a loyalty programme that is text", _with(loyalty=["x"]), None),
    ("a discount float() cannot read", _with(loyalty=[{"discount": "abc"}]), None),
    ("a list for a discount", _with(loyalty=[{"discount": [1]}]), None),
    ("a birthday past C's int", _with(birthday="2147483648-01-01"), None),
    ("a birthday far past C's int", _with(birthday="99999999999999999999-13-45"), None),
]


def buyer_payload(i: int) -> Dict[str, Any]:
    """A buyer as KeyCRM serves one, varied by `i`. The harness's too."""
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


VALID = {"id": 50, "full_name": "Valid", "phone": ["+380500000050"]}

# (label, payloads): what the step does with a batch, which the contract
# records as each transaction's statements, or the failure.
BATCHES: List[Tuple[str, List[Any]]] = [
    ("the production shape, out of order",
     [buyer_payload(i) for i in (7, 3, 12, 1, 9, 4, 0, 6, 10, 5)]),
    ("one id twice: the later payload wins",
     [{"id": 61, "full_name": "First", "phone": ["a"]},
      {"id": 61, "full_name": "Second", "phone": ["b"]}]),
    ("5 and 5.0 are one key: the float wins and is refused", [VALID, {"id": 5}, {"id": 5.0}]),
    ("true and 1 are one key", [VALID, {"id": 1, "full_name": "one"}, {"id": True}]),
    ("answers that are not objects are skipped", [None, "x", [], {}, 5, VALID]),
    ("a buyer Postgres would refuse is skipped", [VALID, {"id": 51, "note": 5}]),
    ("an empty batch", []),
    ("every buyer refused", [{"id": 1, "note": 5}, {"id": 2, "city": None, "note": ["x"]}]),
    ("a null id alone", [{"id": None}]),
    ("a null id beside another", [VALID, {"id": None}]),
    ("text ids beside numbers", [VALID, {"id": "2"}]),
    ("text ids alone", [{"id": "1"}, {"id": "2"}]),
    ("a list for an id", [VALID, {"id": [1]}]),
    ("a stamp that is a number", [VALID, {"id": 2, "created_at": 5}]),
    ("a birthday past C's int", [VALID, {"id": 2, "birthday": "3000000000-01-01"}]),
]


def _column(why: Optional[str]) -> Optional[str]:
    """The column `_refusal` names first: `<column> …` or `<column>=…`; a
    contact's reason starts `a contact`."""
    if not why:
        return None
    found = re.match(r"[a-z_]+", why)
    column = found.group(0) if found else why
    return "contacts" if column == "a" else column


def _judged(payload: Any) -> Dict[str, Any]:
    from core.landing_rows import parse_buyers
    from core.models import Buyer
    from core.pg_buyers_write import _refusal

    try:
        buyer = Buyer.from_api(payload)
        parsed = parse_buyers([buyer])
    except Exception as exc:  # the type is the contract, the text is not
        return {"error": type(exc).__name__}
    row, contacts = parsed.rows[0], parsed.contacts[0][1]
    why = _refusal(row, contacts)
    return {
        "row": {
            "id": row.id, "full_name": row.full_name,
            "birthday": row.birthday.isoformat() if row.birthday else None,
            "note": row.note, "phone": row.phone, "email": row.email,
            "manager_id": row.manager_id, "company_id": row.company_id,
            "company_name": row.company_name, "city": row.city, "region": row.region,
            "loyalty_program_name": row.loyalty_program_name,
            "loyalty_level_name": row.loyalty_level_name,
            "loyalty_discount": _bits(row.loyalty_discount),
            "loyalty_amount": _bits(row.loyalty_amount),
            "created_at": _stamp(row.created_at), "updated_at": _stamp(row.updated_at),
        },
        "contacts": [[c.contact_type, c.value, c.is_primary] for c in contacts],
        "unreadable_birthday": bool(parsed.unreadable_birthdays),
        "refused": _column(why),
        "why": why,
        "sent": {"created_at": _sent(row.created_at), "updated_at": _sent(row.updated_at)},
    }


class _Recorder:
    """A pool whose one connection records every statement, by top-level
    transaction: what each portion is sent. `refuse`, when given, is a
    fragment of the statements it answers with a Postgres error, after
    recording them. The К2 hand-over is stood in for too, as a landing not
    switched: it reads the switch from Postgres, which this stands in for."""

    def __init__(self, refuse: Optional[str] = None) -> None:
        self.transactions: List[List[Tuple[str, Tuple[Any, ...]]]] = []
        self.depth = 0
        self.refuse = refuse

    def sent(self, sql: str, args: Tuple[Any, ...]) -> None:
        if self.depth == 0:
            self.transactions.append([])
        self.transactions[-1].append((sql, args))

    @contextmanager
    def patched(self) -> Iterator[None]:
        from core import pg_buyers_write as chain

        recorder = self

        class _Transaction:
            async def __aenter__(self):
                if recorder.depth == 0:
                    recorder.transactions.append([])
                recorder.depth += 1
                return self

            async def __aexit__(self, *exc):
                recorder.depth -= 1
                return False

        class _Conn:
            def transaction(self):
                return _Transaction()

            async def execute(self, sql, *args):
                recorder.sent(sql, args)
                if recorder.refuse and recorder.refuse in sql:
                    import asyncpg

                    raise asyncpg.exceptions.RaiseError("refused by the recorder")
                return "UPDATE 1"

            async def executemany(self, sql, args):
                for row in args:
                    recorder.sent(sql, tuple(row))

            async def fetchval(self, sql, *args):
                recorder.sent(sql, args)
                return "5s"

        class _Acquire:
            async def __aenter__(self):
                return _Conn()

            async def __aexit__(self, *exc):
                return False

        class _Pool:
            def acquire(self, timeout=None):
                return _Acquire()

        async def _claim(conn, tables, stamp):
            recorder.sent(CLAIM, ())

        with patch.object(chain, "_pool", AsyncMock(return_value=_Pool())), \
                patch.object(chain, "_latch", return_value="stamp"), \
                patch.object(chain.chain_latch, "claim", new=_claim), \
                patch("core.k2_executor.hand_over", AsyncMock(return_value=None)):
            yield


def _encoded(row: Tuple[Any, ...]) -> List[Any]:
    """An upsert's parameters as the contract writes them: dates in ISO,
    floats by their bits, stamps as what asyncpg sends."""
    from core.landing_rows import BUYER_COLUMNS

    out: List[Any] = []
    for column, value in zip(BUYER_COLUMNS, row):
        if column == "birthday":
            out.append(value.isoformat() if value else None)
        elif column in ("loyalty_discount", "loyalty_amount"):
            out.append(_bits(value))
        elif column in ("created_at", "updated_at"):
            out.append(_sent(value))
        else:
            out.append(value)
    return out


def _stepped(payloads: List[Any]) -> Dict[str, Any]:
    """The step's answer, and what each portion's transaction was sent."""
    from core.pg_buyer_rows import _DELETE_CONTACTS, _INSERT_CONTACT, _UPSERT_BUYER

    recorder = _Recorder()
    with recorder.patched():
        result = asyncio.run(run_step(payloads))
    if "error" in result:
        return result
    portions = []
    for sent in recorder.transactions:
        rows = [_encoded(args) for sql, args in sent if sql == _UPSERT_BUYER]
        contacts: List[List[Any]] = []
        for sql, args in sent:
            if sql == _DELETE_CONTACTS:
                contacts.append(["delete", *args])
            elif sql == _INSERT_CONTACT:
                contacts.append(["insert", *args])
        portions.append({"rows": rows, "contacts": contacts})
    return {"written": result["written"], "portions": portions}


def _transaction(*, refused_verdicts: bool = False) -> List[str]:
    """Every statement one portion's transaction sends, in order, for a
    buyer with contacts; with `refused_verdicts`, when Postgres refuses the
    verdicts' statement and the portion's verdicts are marked stale. The
    latch is not taken, and the claim is named rather than run."""
    from core import pg_buyers_write as chain
    from core.models import Buyer

    recorder = _Recorder(refuse="app.buyer_gender AS g" if refused_verdicts else None)
    with recorder.patched():
        asyncio.run(chain.upsert_buyers([Buyer.from_api(FULL)]))
    assert len(recorder.transactions) == 1, recorder.transactions
    return [sql for sql, _ in recorder.transactions[0]]


def render() -> str:
    from core.landing_rows import BUYER_COLUMNS, UNKNOWN_NAME, ContactRow
    from core.pg_buyer_rows import _DELETE_CONTACTS, _INSERT_CONTACT, _UPSERT_BUYER
    from core.pg_buyers_write import (
        _STALE_VERDICTS, ACQUIRE_TIMEOUT_S, CHAIN_TABLES, NUMERIC_COLUMNS, WRITE_DEADLINE_S,
        WRITE_PORTION,
    )

    def iso(text: str) -> Optional[List[Any]]:
        try:
            return _stamp(datetime.fromisoformat(text))
        except ValueError:
            return None

    def as_float(text: str) -> Optional[str]:
        try:
            value = float(text)
        except ValueError:
            return None
        return "nan" if value != value else _bits(value)

    contract = {
        "about": "Generated by tests/rust_k2_buyers_contract.py from the Python app; "
                 "regenerate with `python tests/rust_k2_buyers_contract.py`. Do not edit.",
        "tables": list(CHAIN_TABLES[:2]),
        "chain_tables": list(CHAIN_TABLES),
        "columns": list(BUYER_COLUMNS),
        "contact_columns": list(ContactRow._fields),
        "unknown_name": UNKNOWN_NAME,
        "write_portion": WRITE_PORTION,
        "acquire_timeout_s": ACQUIRE_TIMEOUT_S,
        "write_deadline_s": WRITE_DEADLINE_S,
        "numeric_columns": {column: list(spec) for column, spec in NUMERIC_COLUMNS.items()},
        "upsert_sql": _UPSERT_BUYER,
        "delete_contacts_sql": _DELETE_CONTACTS,
        "insert_contact_sql": _INSERT_CONTACT,
        "transaction": _transaction(),
        "stale_verdicts_sql": _STALE_VERDICTS,
        "stale_transaction": _transaction(refused_verdicts=True),
        "fromisoformat_cases": [{"text": text, "python": iso(text)} for text in ISO_CASES],
        "float_cases": [{"text": text, "python": as_float(text)} for text in FLOAT_CASES],
        "repr_cases": [{"bits": _bits(value), "python": repr(value)} for value in REPR_CASES],
        "parse_cases": [{"label": label, "payload": payload, "gap": gap,
                         "python": _judged(payload)} for label, payload, gap in CASES],
        "batch_cases": [{"label": label, "payloads": payloads, "python": _stepped(payloads)}
                        for label, payloads in BATCHES],
    }
    return json.dumps(contract, ensure_ascii=False, indent=1) + "\n"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
