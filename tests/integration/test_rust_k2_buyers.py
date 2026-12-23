"""К2's harness for chain 4's buyers: written by Python and by the Rust
worker from the same bytes, compared with tolerance zero (the plan, revision
4).

Python writes what it writes in production through the buyers step itself,
`SyncService.sync_missing_buyers` (`tests.rust_k2_buyers_contract.run_step`:
KeyCRM's answers are the file's, and the step's selection and watermark
stamp are stood in for): `bronze.buyers`, `bronze.buyer_contacts`, and the
gender verdicts and the derivation signal beside them, which the shadows
leave to the switch. The worker writes the two shadows,
`bronze.buyers_rust` and `bronze.buyer_contacts_rust`, and their row
`rust_shadow.bronze.buyers` in `meta.mirror_state`, as its own login where
the harness made one (`deploy/rust/ks_rust_worker.sql`), so a grant it lacks
fails here. Each batch is one file: Python reads it with `json`, the worker
with serde_json. Then both tables are compared row for row, with which rows
the batch stamped, how many transactions stamped them, and whether each side
wrote, skipped buyers or refused the batch.

Both sides start from the same buyers: one the production batch serves
again, whose contacts it replaces, and one it never names, which keeps its
row and contacts.

The differences the module names (`landing/buyers.rs`) are pinned apart:
files Python reads and the worker refuses (`NaN`, `Infinity`, a number past
f64, a lone surrogate, nesting past 128), and a buyer Python writes and the
worker skips (an integer past u64 for a contact). Either way the worker
writes less, never a different row. What К2 step 5a closed is written as
Python writes it (`READ_AS_PYTHON`): `-0`, a stamp without a zone (in the
process's zone, which the worker reads as Python does), a figure in other
digits.

The shadow tables and their grants are made here, by the statements the
revision that brings them to production will run. Until that revision
(after Z3) nothing in production holds them.

Runs where `rust/harness/k2.sh` or CI's `k2` job starts it: a throwaway
Postgres 17.2 (`postgres/initdb`, `alembic upgrade head`) and the worker
built from `rust/`. It empties the tables it uses. Every name in it is
synthetic: the repository is public.
"""
from __future__ import annotations

import json
import os
import subprocess
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Tuple, Union
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from tests.rust_k2_buyers_contract import CASES, _judged, buyer_payload, run_step

DSN = os.getenv("KS_PG_DSN")
# Two markers, as the dictionary's harness has: CI's suite has a Postgres and
# no worker, so the store's skip says "needs a live PostgreSQL" (the CI step
# that refuses store skips reads that phrase) and the worker's must not name
# Postgres.
pytestmark = [pytest.mark.usefixtures("the_worker_stands_in"),
              pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not os.getenv("KS_RUST_WORKER_BIN"),
        reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it",
    )]

LIVE = "bronze.buyers"
LIVE_CONTACTS = "bronze.buyer_contacts"
SHADOW = "bronze.buyers_rust"
SHADOW_CONTACTS = "bronze.buyer_contacts_rust"
# Each shadow, and the live table it stands beside.
SHADOWS = {SHADOW: LIVE, SHADOW_CONTACTS: LIVE_CONTACTS}
STATE = "rust_shadow.bronze.buyers"
# Python's verdicts beside the names, which the shadows leave to the switch.
VERDICTS = "app.buyer_gender"
OWNERS = [f"owner:{table}" for table in (LIVE, LIVE_CONTACTS, VERDICTS)]
WORKER = "ks_rust_worker"
ANSWER, ERROR = "buyers", "buyers_error"

# What the revision that brings the shadows to production runs; until then,
# this harness.
SHADOW_DDL = tuple(
    f"CREATE TABLE IF NOT EXISTS {shadow} (LIKE {live} INCLUDING ALL)"
    for shadow, live in SHADOWS.items())
SHADOW_GRANTS = (
    f"GRANT USAGE ON SCHEMA bronze TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON {SHADOW} TO {WORKER}",
    # A buyer's contacts are deleted and written again, never updated.
    f"GRANT SELECT, INSERT, DELETE ON {SHADOW_CONTACTS} TO {WORKER}",
)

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
    for n, (_, payload, gap) in enumerate(CASES):
        if gap or not isinstance(payload, dict):
            continue
        judged = _judged(payload)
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
    for n, (label, payload, gap) in enumerate(CASES):
        if gap or not isinstance(payload, dict):
            continue
        judged = _judged(payload)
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
        for table in (LIVE_CONTACTS, SHADOW_CONTACTS, LIVE, SHADOW, VERDICTS):
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", STATE)
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])", OWNERS)


async def _seed(pool) -> None:
    await _clean(pool)
    placeholders = ", ".join(f"${i}" for i in range(1, len(COLUMNS) + 1))
    async with pool.acquire() as conn:
        for buyers, contacts in ((LIVE, LIVE_CONTACTS), (SHADOW, SHADOW_CONTACTS)):
            await conn.executemany(
                f"INSERT INTO {buyers} ({', '.join(COLUMNS)}, mirrored_at) "
                f"VALUES ({placeholders}, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED)
            await conn.executemany(
                f"INSERT INTO {contacts} ({', '.join(CONTACT_COLUMNS)}, mirrored_at) "
                f"VALUES ($1, $2, $3, $4, TIMESTAMPTZ '{SEEDED_AT}')", SEEDED_CONTACTS)


@pytest_asyncio.fixture
async def stores():
    """A live Postgres with the shadows and their grants, and the Python
    writer's pool pointed at it."""
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    async with pool.acquire() as conn:
        for ddl in SHADOW_DDL:
            await conn.execute(ddl)
        if await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            for grant in SHADOW_GRANTS:
                await conn.execute(grant)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
            patch("core.pg.require_revision", new=AsyncMock()):
        yield pool
    await _clean(pool)
    await pool.close()


async def _python(path) -> Dict[str, Any]:
    """What the buyers step does with KeyCRM's answers: the count it
    returns, or the class of the failure it records."""
    return await run_step(json.loads(path.read_text(encoding="utf-8")))


def _rust(path) -> Tuple[Dict[str, Any], int, str]:
    env = dict(os.environ)
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    process = subprocess.run(
        [os.environ["KS_RUST_WORKER_BIN"], "buyers", "--payloads", str(path)],
        capture_output=True, text=True, timeout=120, env=env,
    )
    assert process.stdout.strip(), process.stderr[-4000:]
    return json.loads(process.stdout), process.returncode, process.stderr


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


async def _state(pool) -> Tuple[Any, ...]:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT failures_since_ok, last_error IS NOT NULL, last_rows, "
            "last_ok_at IS NOT NULL FROM meta.mirror_state WHERE table_name = $1", STATE)
    return tuple(row) if row else ()


async def _run(pool, tmp_path, text: str):
    """Both sides on one file, from the same seed."""
    await _seed(pool)
    seeded = await _tables(pool, SHADOW, SHADOW_CONTACTS)
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")
    python = await _python(path)
    rust, code, stderr = _rust(path)
    return seeded, python, rust, code, stderr


@pytest.mark.asyncio
@pytest.mark.parametrize("label, text, expected", BATCHES, ids=[b[0] for b in BATCHES])
async def test_python_and_rust_write_the_same_buyers(stores, tmp_path, label, text, expected):
    pool = stores
    seeded, python, rust, code, stderr = await _run(pool, tmp_path, text)
    live = await _tables(pool, LIVE, LIVE_CONTACTS)
    shadow = await _tables(pool, SHADOW, SHADOW_CONTACTS)
    state = await _state(pool)

    # Python first, so a batch both sides refuse cannot pass for one both
    # write, nor the other way round.
    if expected == REFUSES:
        assert "error" in python, f"{label}: Python {python}"
    else:
        assert python == {"written": expected}, f"{label}: Python {python}"
    assert ("error" in python) == (ERROR in rust), (python, rust, stderr[-2000:])
    assert code == (1 if "error" in python else 0), stderr[-2000:]
    assert shadow == live, f"{label}: the shadows are not the buyers and their contacts"
    live_ids, live_contacts, live_stamps = await _touched(pool, LIVE, LIVE_CONTACTS)
    ids, contacts, stamps = await _touched(pool, SHADOW, SHADOW_CONTACTS)
    assert (ids, contacts) == (live_ids, live_contacts), f"{label}: the batch touched other rows"
    assert stamps == live_stamps, f"{label}: written in other transactions than Python's"
    if "error" in python:
        assert live == shadow == seeded, f"{label}: a refusal wrote something"
        assert state[:2] == (1, True), state
    else:
        assert rust == {ANSWER: python["written"]}
        assert state == (0, False, python["written"], True)


@pytest.mark.asyncio
@pytest.mark.parametrize("label, text, written", REFUSED_BY_THE_WORKER,
                         ids=[b[0] for b in REFUSED_BY_THE_WORKER])
async def test_a_batch_python_reads_and_the_worker_refuses(stores, tmp_path, label, text,
                                                           written):
    """The module's docs name each: JSON serde_json does not read, or a
    figure this port does not. The worker writes nothing and counts the
    refusal; Python writes what it writes."""
    pool = stores
    seeded, python, rust, code, stderr = await _run(pool, tmp_path, text)
    assert python == {"written": written}, python
    assert ERROR in rust and code == 1, (rust, stderr[-2000:])
    assert await _tables(pool, SHADOW, SHADOW_CONTACTS) == seeded, (
        f"{label}: a refused batch wrote a shadow")
    assert (await _state(pool))[:2] == (1, True)


@pytest.mark.asyncio
@pytest.mark.parametrize("label, text, buyer", SKIPPED_BY_THE_WORKER,
                         ids=[b[0] for b in SKIPPED_BY_THE_WORKER])
async def test_a_buyer_python_writes_and_the_worker_skips(stores, tmp_path, label, text, buyer):
    """The module's docs name each: the worker skips that buyer and writes
    the rest, never a different row."""
    pool = stores
    _, python, rust, code, stderr = await _run(pool, tmp_path, text)
    assert python == {"written": 2}, python
    assert (rust, code) == ({ANSWER: 1}, 0), stderr[-2000:]
    live_buyers, live_contacts = await _tables(pool, LIVE, LIVE_CONTACTS)
    assert buyer in [row[0] for row in live_buyers], f"{label}: Python did not write it"
    assert await _tables(pool, SHADOW, SHADOW_CONTACTS) == (
        [row for row in live_buyers if row[0] != buyer],
        [row for row in live_contacts if row[0] != buyer]), label
    assert await _state(pool) == (0, False, 1, True)


@pytest.mark.asyncio
async def test_a_buyer_served_again_keeps_only_the_contacts_keycrm_lists(stores, tmp_path):
    """The contacts are replaced, not merged: the phone KeyCRM no longer
    lists goes on both sides, and a buyer the batch never names keeps all of
    its own."""
    pool = stores
    _, python, rust, _, _ = await _run(pool, tmp_path, _text([buyer_payload(3)]))
    assert python == {"written": 1} and rust == {ANSWER: 1}
    for contacts in (LIVE_CONTACTS, SHADOW_CONTACTS):
        rows = await _contacts(pool, contacts)
        assert [row for row in rows if row[0] == 1003] == [
            (1003, "email", "buyer3@example.com", True),
            (1003, "phone", "+380500000003", True),
            (1003, "phone", "+380670000003", False),
        ], contacts
        assert [row for row in rows if row[0] == 900] == SEEDED_CONTACTS[:2], contacts


@pytest.mark.asyncio
async def test_a_float_figure_lands_as_its_binary_value(stores, tmp_path):
    """asyncpg sends a float's binary value and Postgres rounds it to the
    cent: 2.675 is 2.67499… and lands as 2.67, 0.125 is exact and lands as
    0.13. The worker sends the same value."""
    pool = stores
    payload = [{"id": 70, "loyalty": [{"discount": 2.675, "amount": 0.125}]}]
    _, python, rust, _, _ = await _run(pool, tmp_path, _text(payload))
    assert python == {"written": 1} and rust == {ANSWER: 1}
    for table in (LIVE, SHADOW):
        row = [row for row in await _buyers(pool, table) if row[0] == 70][0]
        assert row[13:15] == (Decimal("2.67"), Decimal("0.13")), table


@pytest.mark.asyncio
async def test_the_worker_writes_the_shadows_and_cannot_touch_the_buyers(stores):
    async with stores.acquire() as conn:
        if not await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            pytest.fail(f"{WORKER} is not here: the harness makes it from "
                        "deploy/rust/ks_rust_worker.sql")
        can = {
            (table, privilege): await conn.fetchval(
                "SELECT has_table_privilege($1, $2, $3)", WORKER, table, privilege)
            for table in (LIVE, LIVE_CONTACTS, VERDICTS, SHADOW, SHADOW_CONTACTS)
            for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE")
        }
    assert {key for key, granted in can.items() if granted} == {
        (SHADOW, "SELECT"), (SHADOW, "INSERT"), (SHADOW, "UPDATE"),
        (SHADOW_CONTACTS, "SELECT"), (SHADOW_CONTACTS, "INSERT"), (SHADOW_CONTACTS, "DELETE")}
