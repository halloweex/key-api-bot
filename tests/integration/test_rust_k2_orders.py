"""К2's harness for chain 3's orders: written by Python and by the Rust
worker from the same bytes, compared with tolerance zero (the plan, revision
4).

Python writes what it writes in production, `bronze.orders` and
`bronze.order_products`, through `pg_orders_write.upsert_orders_with_expenses`,
the writer every order step calls, with the minute sync's flags, the
repairs' (`force_update`) or the 05:15 refresh's (both). It also claims the
chain's owner rows, archives the versions and raises the derivation signal,
which the worker leaves to the switch. The worker writes the shadows,
`bronze.orders_rust` and `bronze.order_products_rust`, and stamps
`rust_shadow.bronze.orders` and `rust_shadow.bronze.order_products` with the
same statement, as its own login where the harness made one
(`deploy/rust/ks_rust_worker.sql`). Each batch is one file, read by Python's
`json` and by serde_json, written over the same seeded tables. Then the
tables are compared row for row, with which rows each batch touched and in
how many transactions, the state rows, and `UpsertResult`'s counts.

The money is where this table parts from the products: an order's total and
a line's price are sent as the float's shortest text, so 2.675 is stored as
2.68, where a product's price is stored as 2.67.

Seven batches are expected to differ, and are named: a timestamp without an
offset, `-0` as an id, a quantity with an underscore, a grand total in digits
outside ASCII, a discount written outside ASCII, `discount_data` past 2^63
and a `NaN` in a field nothing reads. Python writes each, and the worker
refuses it. A total or a discount with underscores, or with whitespace
outside ASCII around a total, is read as Python reads it, through the shared
`ks_worker::py`, and so is a float on a tie in `discount_data`.

The shadow tables and their grants are made here, by the statements the
revision that brings them to production will run. Until that revision
(after Z3) nothing in production holds them. Every value in it is synthetic:
the repository is public.
"""
from __future__ import annotations

import json
import os
import subprocess
from datetime import datetime
from decimal import Decimal
from typing import Any, Dict, List, Tuple
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

DSN = os.getenv("KS_PG_DSN")
# Two markers, as the other К2 harnesses have: CI's suite has a Postgres and
# no worker, so the store's skip says "needs a live PostgreSQL" and the
# worker's must not name Postgres.
pytestmark = [
    pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not os.getenv("KS_RUST_WORKER_BIN"),
        reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it",
    ),
]

LIVE, LIVE_LINES = "bronze.orders", "bronze.order_products"
SHADOW, SHADOW_LINES = "bronze.orders_rust", "bronze.order_products_rust"
# Each shadow, and the live table it stands beside.
SHADOWS = {SHADOW: LIVE, SHADOW_LINES: LIVE_LINES}
STATE, LINES_STATE = "rust_shadow.bronze.orders", "rust_shadow.bronze.order_products"
WORKER = "ks_rust_worker"
ANSWER, ERROR = "orders", "orders_error"
COLUMNS = ("id, source_id, status_id, status_group_id, grand_total, ordered_at, created_at, "
           "updated_at, buyer_id, manager_id, manager_comment, promocode, products_total, "
           "total_discount, discount_amount, discount_percent, discount_data")
LINE_COLUMNS = ("id, order_id, product_id, name, quantity, price_sold, price, total_discount, "
                "discount_percent, discount_amount, loyalty_discount, individual_discount")

SHADOW_DDL = tuple(f"CREATE TABLE IF NOT EXISTS {shadow} (LIKE {live} INCLUDING ALL)"
                   for shadow, live in SHADOWS.items())
SHADOW_GRANTS = (
    f"GRANT USAGE ON SCHEMA bronze TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON {SHADOW} TO {WORKER}",
    # A line's id is positional: an order's lines are deleted and laid down
    # again, never upserted.
    f"GRANT SELECT, INSERT, UPDATE, DELETE ON {SHADOW_LINES} TO {WORKER}",
)

SEEDED_AT = "2001-01-01 00:00:00+00"


def _at(text: str) -> datetime:
    return datetime.fromisoformat(text)


# The tables as an earlier sync left them, in both stores.
SEEDED = [
    (1, 4, 1, 4, Decimal("100.00"), _at("2026-01-01T09:00:00+00:00"),
     _at("2026-01-01T08:00:00+00:00"), _at("2026-01-01T10:00:00+00:00"), 501, 4,
     "UTM: kept", None, None, None, None, None, None),
    (2, 1, 1, None, Decimal("50.00"), _at("2026-01-02T09:00:00+00:00"), None, None,
     None, None, None, "OLD", None, None, None, None, None),
    (3, 2, 1, 4, Decimal("70.00"), _at("2026-01-03T09:00:00+00:00"), None,
     _at("2026-01-05T00:00:00+00:00"), 503, None, None, None, None, None, None, None, None),
    (900, 4, 19, 6, Decimal("10.00"), _at("2025-01-01T09:00:00+00:00"), None,
     _at("2025-01-01T10:00:00+00:00"), None, None, "kept, no longer served", None,
     None, None, None, None, None),
]
SEEDED_LINES = [
    (1000, 1, 77, "Old A", 1, Decimal("60.00")) + (None,) * 6,
    (1001, 1, 78, "Old B", 1, Decimal("40.00")) + (None,) * 6,
    (2000, 2, None, "Old C", 1, Decimal("50.00")) + (None,) * 6,
    (900000, 900, 1, "Kept", 1, Decimal("10.00")) + (None,) * 6,
]


def _text(payloads: Any) -> str:
    return json.dumps(payloads, ensure_ascii=False)


def _line(n: int, **changes: Any) -> Dict[str, Any]:
    line = {"name": f"Товар {n}", "quantity": 1 + n % 3, "price_sold": 100 + n * 12.5,
            "offer": {"product_id": n, "sku": f"SKU-{n}"}}
    line.update(changes)
    return line


def _order(oid: Any, **changes: Any) -> Dict[str, Any]:
    order = {"id": oid, "source_id": 4, "status_id": 1, "status_group_id": 4,
             "grand_total": 100.5, "ordered_at": "2026-02-01T10:00:00+04:00",
             "created_at": "2026-02-01 09:00:00+04:00", "updated_at": "2026-02-01T11:00:00Z",
             "buyer": {"id": 500, "full_name": "Покупець"}, "manager": {"id": 4},
             "products": [_line(1)]}
    order.update(changes)
    return order


def _shop() -> List[Dict[str, Any]]:
    """Production's shapes: offsets of +04:00 and Z, fractions of a second,
    a discount on some, no manager or buyer on some, up to three lines."""
    orders = []
    for i in range(10, 50):
        order = _order(
            i, source_id=(1, 2, 4, 7)[i % 4], status_id=1 + i % 20,
            status_group_id=None if i % 9 == 0 else 1 + i % 6,
            grand_total=(i * 37.5) if i % 2 else i * 100,
            ordered_at=f"2026-02-{1 + i % 27:02d}T{i % 24:02d}:{i % 60:02d}:00+04:00",
            updated_at=f"2026-02-{1 + i % 27:02d}T{i % 24:02d}:30:00.{i:06d}Z",
            buyer={"id": 500 + i, "full_name": "Покупець"},
            products=[_line(i * 10 + n) for n in range(i % 4)])
        if i % 5 == 0:
            order.update(products_total=i * 110, total_discount=i * 10, discount_percent=9.0909,
                         discount_data={"loyalty": {"percent": 5, "amount": i * 1.5}},
                         promocode=f"PROMO{i}")
        if i % 7 == 0:
            order.update(manager=None, buyer=None, manager_comment=f"UTM: utm_source=s{i}")
        orders.append(order)
    return orders


WRITES, GAP = "writes", "gap"
PLAIN, FORCED, REFRESH = (), ("--force-update",), ("--force-update", "--skip-products")
BATCHES: List[Tuple[str, str, Tuple[str, ...], str]] = [
    ("the production shape", _text(_shop()), PLAIN, WRITES),
    ("the production shape, forced", _text(_shop()), FORCED, WRITES),
    ("a newer payload moves the header and replaces the lines, the comment kept",
     _text([_order(1, updated_at="2026-01-02T00:00:00Z", products=[_line(5)])]), PLAIN, WRITES),
    ("an older or equal payload is skipped",
     _text([_order(3, updated_at="2026-01-04T00:00:00Z"),
            _order(1, updated_at="2026-01-01T10:00:00+00:00")]), PLAIN, WRITES),
    ("forced, an equal payload is written and an older one is not",
     _text([_order(3, updated_at="2026-01-04T00:00:00Z"),
            _order(1, updated_at="2026-01-01T14:00:00+04:00")]), FORCED, WRITES),
    ("no updated_at never rewrites a stored one, and does write a NULL one",
     _text([_order(1, updated_at=None), _order(2, updated_at=None)]), PLAIN, WRITES),
    ("the 05:15 refresh: headers only, an unknown id deferred",
     _text([_order(1, updated_at="2026-01-02T00:00:00Z", status_id=19, products=[]),
            _order(50)]), REFRESH, WRITES),
    ("the refresh leaves the lines a payload would have replaced",
     _text([_order(2, products=[_line(1), _line(2)])]), REFRESH, WRITES),
    ("one id twice: the last copy, where the first stood, with every copy's lines",
     _text([_order(7, products=[_line(1), _line(2)]), _order(8),
            _order(7, grand_total=5, products=[_line(3)])]), PLAIN, WRITES),
    ("a refused order and its copies, a bad line, and the rest written",
     _text([_order(7), _order(7, products=None), _order(8),
            _order(9, products=[_line(1, name=None)]), _order(10, source_id="4")]),
     PLAIN, WRITES),
    ("an expense list nobody can walk refuses its order",
     _text([_order(11, expenses=[{"id": 1, "amount": 5}, "x"]), _order(12, expenses="x"),
            _order(13, expenses={})]), PLAIN, WRITES),
    ("dropped without ordered_at, and payloads that are not orders",
     _text([_order(14, ordered_at=None), _order(15, ordered_at="soon"), "order", None,
            [1], _order(16)]), PLAIN, WRITES),
    ("no id is order 0, and ids that are no integer",
     _text([{"ordered_at": "2026-02-01T10:00:00Z"}, _order("abc", products=[]),
            _order(1.5, products=[])]), PLAIN, WRITES),
    ("an id past u64 is refused on both sides", '[{"id": 100000000000000000000, '
     '"source_id": 4, "status_id": 1, "ordered_at": "2026-02-01T10:00:00Z", '
     '"products": [{"name": "x"}]}]', PLAIN, WRITES),
    ("money: the shortest text, half away from zero",
     _text([_order(20, grand_total=2.675, products=[_line(1, price_sold=0.125),
                                                    _line(2, price_sold=-0.125)]),
            _order(21, grand_total="3676.50", products=[_line(3, price_sold="12")]),
            _order(22, grand_total=9999999999.99), _order(23, grand_total=True),
            _order(24, grand_total=1e10), _order(25, grand_total="nan")]), PLAIN, WRITES),
    ("discounts, as text, past their column and not finite",
     _text([_order(30, products_total="4085.00", total_discount=" 409.005 ",
                   discount_amount=1e10, discount_percent="Infinity",
                   discount_data={"b": [1, 2.0, "щ\n"], "a\u0000": None, "c": 1e16},
                   products=[_line(1, price="1.005", total_discount=0.00005,
                                   loyalty_discount="x", individual_discount=-0.001)]),
            _order(31, discount_data=[], promocode="")]), PLAIN, WRITES),
    ("timestamps: offsets, fractions, basic forms and ones nobody reads",
     _text([_order(40, ordered_at="2026-02-01T10:00:00.123456789+05:30",
                   created_at="20260201T100000Z", updated_at="2026-W05-7 23:59:59-00:00:01.5"),
            _order(41, created_at="2026-02-30T00:00:00Z", updated_at="2026-02-01T24:00+04:00"),
            _order(42, ordered_at="2026-02-01TZ")]), PLAIN, WRITES),
    ("an instant past year 9999 is written order by order",
     _text([_order(43), _order(44, ordered_at="9999-12-31T23:00:00-02:00"), _order(45)]),
     PLAIN, WRITES),
    ("the status object, the group's int() and the defaults",
     _text([_order(46, status_id=None, status_group_id=None,
                   status={"id": 5, "status_group_id": "2"}),
            _order(47, status_id="", status_group_id=6.9, buyer={"name": "no id"},
                   manager={"name": "no id"}, products=[{}])]), PLAIN, WRITES),
    ("underscores and spaces outside ASCII, as float() and Decimal() read them",
     _text([_order(80, grand_total="1_000.5", products_total="_4_085_",
                   total_discount="1__0", discount_amount="N_a_N",
                   discount_percent=" 1_0.5_e-1 ",
                   products=[_line(1, price_sold="1_2.5", price="_1_0.0_5")]),
            _order(81, grand_total="\xa0250\u3000"),
            _order(82, grand_total="1__0")]), PLAIN, WRITES),
    ("floats on a tie in discount_data, as repr writes them",
     _text([_order(83, discount_data={"a": 27595006953357.3125,
                                      "b": [1767992716437333.25, -152485417165623.625]})]),
     PLAIN, WRITES),
    ("an empty batch writes nothing, the clocks included", "[]", PLAIN, WRITES),
    ("a batch of refusals writes nothing", _text([_order(60, source_id=None)]), PLAIN, WRITES),
    ("gap: a timestamp without an offset",
     _text([_order(70), _order(71, updated_at="2026-02-01T11:00:00")]), PLAIN, GAP),
    ("gap: -0 as an id", '[{"id": -0, "source_id": 4, "status_id": 1, '
     '"ordered_at": "2026-02-01T10:00:00Z"}]', PLAIN, GAP),
    ("gap: a quantity with an underscore",
     _text([_order(72, products=[_line(1, quantity="1_0")])]), PLAIN, GAP),
    ("gap: a grand total in digits outside ASCII",
     _text([_order(75), _order(76, grand_total="١٢")]), PLAIN, GAP),
    ("gap: a discount written outside ASCII",
     _text([_order(77, products_total="\xa012")]), PLAIN, GAP),
    ("gap: discount_data past 2^63", _text([_order(73, discount_data={"a": 2 ** 64})]),
     PLAIN, GAP),
    ("gap: NaN where nothing reads it",
     '[{"id": 74, "source_id": 4, "status_id": 1, "ordered_at": "2026-02-01T10:00:00Z", '
     '"extra": NaN}]', PLAIN, GAP),
]


async def _clean(pool) -> None:
    from core.pg_orders_write import CHAIN_TABLES

    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM app.order_versions")
        for table in (LIVE_LINES, SHADOW_LINES, LIVE, SHADOW, "bronze.expenses"):
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute(
            "DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
            [LIVE, LIVE_LINES, "bronze.expenses", STATE, LINES_STATE])
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])",
            [f"owner:{table}" for table in CHAIN_TABLES])


async def _seed(pool) -> None:
    await _clean(pool)
    async with pool.acquire() as conn:
        for table, lines in ((LIVE, LIVE_LINES), (SHADOW, SHADOW_LINES)):
            await conn.executemany(
                f"INSERT INTO {table} ({COLUMNS}, mirrored_at) VALUES "
                f"({', '.join(f'${i}' for i in range(1, 18))}, TIMESTAMPTZ '{SEEDED_AT}')",
                SEEDED)
            await conn.executemany(
                f"INSERT INTO {lines} ({LINE_COLUMNS}, mirrored_at) VALUES "
                f"({', '.join(f'${i}' for i in range(1, 13))}, TIMESTAMPTZ '{SEEDED_AT}')",
                SEEDED_LINES)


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


async def _python(path, flags: Tuple[str, ...]) -> Dict[str, Any]:
    """What the order step does with the payloads: the counts it reads."""
    from core import pg_orders_write

    try:
        payloads = json.loads(path.read_text(encoding="utf-8"))
        result, _ = await pg_orders_write.upsert_orders_with_expenses(
            payloads, force_update="--force-update" in flags,
            skip_products="--skip-products" in flags)
    except Exception as exc:  # the order step's failure
        return {"error": f"{type(exc).__name__}: {exc}"}
    return {ANSWER: result.count, "written": list(result.changed_ids),
            "skipped_unchanged": result.skipped_unchanged,
            "deferred_to_full_sync": result.deferred_to_full_sync, "failed": result.failed,
            "unparseable": result.unparseable,
            "refused": sorted(oid for oid, _ in result.refused)}


def _rust(path, flags: Tuple[str, ...] = ()) -> Tuple[Dict[str, Any], int, str]:
    env = dict(os.environ)
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    process = subprocess.run(
        [os.environ["KS_RUST_WORKER_BIN"], "orders", "--payloads", str(path), *flags],
        capture_output=True, text=True, timeout=120, env=env,
    )
    assert process.stdout.strip(), process.stderr[-4000:]
    answer = json.loads(process.stdout)
    if "refused" in answer:
        answer["refused"] = sorted(int(oid) for oid in answer["refused"])
    return answer, process.returncode, process.stderr


async def _rows(pool, table: str, columns: str) -> List[Tuple[Any, ...]]:
    # `discount_data` as Postgres prints it: one text per value.
    columns = columns.replace("discount_data", "discount_data::text")
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(f"SELECT {columns} FROM {table} ORDER BY id")]


async def _touched(pool, table: str) -> Tuple[List[int], int]:
    async with pool.acquire() as conn:
        ids = [r[0] for r in await conn.fetch(
            f"SELECT id FROM {table} WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}' ORDER BY id")]
        stamps = await conn.fetchval(
            f"SELECT count(DISTINCT mirrored_at) FROM {table} "
            f"WHERE mirrored_at > TIMESTAMPTZ '{SEEDED_AT}'")
    return ids, stamps


async def _state(pool, table: str) -> Tuple[Any, ...]:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT failures_since_ok, last_error IS NOT NULL, last_rows, "
            "last_ok_at IS NOT NULL FROM meta.mirror_state WHERE table_name = $1", table)
    return tuple(row) if row else ()


@pytest.mark.asyncio
@pytest.mark.parametrize("label, text, flags, expected", BATCHES, ids=[b[0] for b in BATCHES])
async def test_python_and_rust_write_the_same_orders(stores, tmp_path, label, text, flags,
                                                     expected):
    pool = stores
    await _seed(pool)
    seeded = (await _rows(pool, SHADOW, COLUMNS), await _rows(pool, SHADOW_LINES, LINE_COLUMNS))
    path = tmp_path / "payloads.json"
    path.write_text(text, encoding="utf-8")

    python = await _python(path, flags)
    rust, code, stderr = _rust(path, flags)
    live = (await _rows(pool, LIVE, COLUMNS), await _rows(pool, LIVE_LINES, LINE_COLUMNS))
    shadow = (await _rows(pool, SHADOW, COLUMNS),
              await _rows(pool, SHADOW_LINES, LINE_COLUMNS))

    if expected == GAP:
        assert "error" not in python, python
        assert ERROR in rust and code == 1, (rust, stderr[-2000:])
        assert shadow == seeded, f"{label}: a refused batch wrote the shadows"
        assert (await _state(pool, STATE))[:2] == (1, True), label
        return

    assert "error" not in python, f"{label}: Python {python}"
    assert code == 0 and ERROR not in rust, (rust, stderr[-2000:])
    assert rust == python, f"{label}: the counts differ"
    assert shadow[0] == live[0], f"{label}: the headers differ"
    assert shadow[1] == live[1], f"{label}: the lines differ"
    for mine, theirs in ((SHADOW, LIVE), (SHADOW_LINES, LIVE_LINES)):
        assert await _touched(pool, mine) == await _touched(pool, theirs), (
            f"{label}: {mine} was written in other rows or other transactions")
    assert await _state(pool, STATE) == await _state(pool, LIVE), label
    assert await _state(pool, LINES_STATE) == await _state(pool, LIVE_LINES), label


@pytest.mark.asyncio
async def test_money_is_the_shortest_text_rounded_half_away_from_zero(stores, tmp_path):
    """2.675 is stored as 2.68 and 0.125 as 0.13: Python sends an order's
    money as the float's shortest text. A product's price, sent by its
    binary value, would be 2.67."""
    pool = stores
    await _seed(pool)
    path = tmp_path / "payloads.json"
    path.write_text(_text([_order(20, grand_total=2.675,
                                  products=[_line(1, price_sold=0.125)])]), encoding="utf-8")
    assert (await _python(path, PLAIN))["written"] == [20]
    assert _rust(path)[0]["written"] == [20]
    for table, lines in ((LIVE, LIVE_LINES), (SHADOW, SHADOW_LINES)):
        totals = {row[0]: row[4] for row in await _rows(pool, table, COLUMNS)}
        prices = {row[0]: row[5] for row in await _rows(pool, lines, LINE_COLUMNS)}
        assert (totals[20], prices[20000]) == (Decimal("2.68"), Decimal("0.13")), table


@pytest.mark.asyncio
async def test_a_refusal_counts_and_a_success_starts_over(stores, tmp_path):
    pool = stores
    await _seed(pool)
    bad, good = tmp_path / "bad.json", tmp_path / "good.json"
    bad.write_text('[{"id": 1, "extra": NaN}]', encoding="utf-8")
    good.write_text(_text(_shop()), encoding="utf-8")

    for _ in range(2):
        assert ERROR in _rust(bad)[0]
    assert await _state(pool, STATE) == (2, True, None, False)
    assert _rust(good)[0][ANSWER] == 40
    assert await _state(pool, STATE) == (0, False, 40, True)
    assert ERROR in _rust(bad)[0]
    assert await _state(pool, STATE) == (1, True, 40, True), "a failure keeps the last success"


@pytest.mark.asyncio
async def test_the_worker_writes_the_shadows_and_cannot_touch_the_orders(stores):
    async with stores.acquire() as conn:
        if not await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            pytest.fail(f"{WORKER} is not here: the harness makes it from "
                        "deploy/rust/ks_rust_worker.sql")
        can = {
            (table, privilege): await conn.fetchval(
                "SELECT has_table_privilege($1, $2, $3)", WORKER, table, privilege)
            for table in (LIVE, LIVE_LINES, SHADOW, SHADOW_LINES)
            for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE")
        }
    assert {key for key, granted in can.items() if granted} == {
        (SHADOW, "SELECT"), (SHADOW, "INSERT"), (SHADOW, "UPDATE"),
        (SHADOW_LINES, "SELECT"), (SHADOW_LINES, "INSERT"), (SHADOW_LINES, "UPDATE"),
        (SHADOW_LINES, "DELETE")}
