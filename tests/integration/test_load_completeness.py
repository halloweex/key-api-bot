"""A morning of `core/load_completeness.py`, end to end: a KeyCRM over HTTP
(`tests/helpers/fake_keycrm.py`), the lists loaded last in `meta.k2_journal`, the
stock and the orders' lines in their tables, and the run in the DQ journal.

Every loss it claims to see is put in here and looked at twice. What it asks and
what it remembers, case by case, is `tests/unit/test_load_completeness.py`. Each
test names the mutation it kills. Every record is invented.
"""
from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, Tuple
from unittest.mock import patch

import pytest
import pytest_asyncio

from core import k2_journal, load_completeness as lc, pg_dq_journal_write as journal
from core.load_completeness import COMPARED, UNWATCHED, incomplete, noticed
from tests.helpers.dq_journal_pg import DSN, pool  # noqa: F401
from tests.helpers.fake_keycrm import Answer, FakeKeyCRM, crm  # noqa: F401
from tests.helpers.k2_journal_rows import HOUR, OWED, REFUSED, WRITTEN, clear, put

pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

Records = List[Dict[str, Any]]
Spoil = Callable[[Records], Records]
# What a look says of one check: its severity, its count and the ids it names.
Said = Dict[str, Tuple[str, int, List[int]]]

THERE: Dict[str, Records] = {
    "products": [{"id": n, "name": f"Крем {n}", "custom_fields": [
        {"uuid": "CT_1", "value": ["Бренд"]}] if n % 2 else []} for n in range(1, 121)],
    "products/categories": [{"id": n, "name": f"Розділ {n}"} for n in range(1, 101)],
    "offers": [{"id": n, "product_id": n, "properties": [
        {"name": "Об'єм", "value": "50"}]} for n in range(1, 131)],
    "offers/stocks": [{"id": n, "quantity": n % 5} for n in range(1, 131)],
    "users": [{"id": n, "full_name": f"Менеджер {n}"} for n in range(1, 8)],
    "order/expense-type": [{"id": n, "name": f"Витрата {n}"} for n in range(1, 28)],
}
TABLES = ("bronze.order_products", "bronze.orders", "bronze.offer_stocks",
          "bronze.offer_warehouse_stocks")


async def _forget(conn: Any) -> None:
    await clear(conn)
    for table in TABLES:
        await conn.execute(f"DELETE FROM {table}")


async def loaded(conn: Any, spoiled: Optional[Dict[str, Spoil]] = None, *,
                 but: Tuple[str, ...] = (), **marks: Any) -> None:
    """The loader's six lists and its stock, loaded now: as KeyCRM has them, or
    as `spoiled` makes one."""
    for one in lc.LISTINGS:
        if one.name not in but:
            records = (spoiled or {}).get(one.name, list)(THERE[one.path])
            await put(conn, one.landing, payloads=records, **{
                "claimed": 0, "answered": 0, "answer": WRITTEN, **marks})
    await conn.execute("UPDATE bronze.offer_stocks SET mirrored_at = now() WHERE id < 900")


async def lines(conn: Any, named: int, nameless: int, *, age: float = HOUR) -> None:
    """An order entered `age` seconds ago, with so many lines of each kind."""
    order = 1_900_000_001 + await conn.fetchval("SELECT count(*) FROM bronze.orders")
    await conn.execute(
        "INSERT INTO bronze.orders (id, source_id, status_id, grand_total, created_at) "
        "VALUES ($1, 1, 12, 100, now() - make_interval(secs => $2))", order, float(age))
    await conn.executemany(
        "INSERT INTO bronze.order_products (id, order_id, product_id, name, quantity, price_sold) "
        "VALUES ($1, $2, $3, 'Крем', 1, 1)",
        [(order * 1000 + n, order, 7 if n < named else None) for n in range(named + nameless)])


@pytest_asyncio.fixture
async def conn(pool, crm, monkeypatch):  # noqa: F811
    """All that KeyCRM has, loaded; the page asked for is always the last."""
    monkeypatch.setattr(lc, "random", SimpleNamespace(randint=lambda first, last: last))
    crm.lists.update(THERE)
    async with pool.acquire() as held:
        await _forget(held)
        stocks = [(one["id"], one["quantity"]) for one in THERE["offers/stocks"]]
        await held.executemany("INSERT INTO bronze.offer_stocks (id, quantity) VALUES ($1, $2)",
                               stocks)
        await held.executemany(
            "INSERT INTO bronze.offer_warehouse_stocks (offer_id, warehouse_id, quantity, reserve, "
            "fetched_at) VALUES ($1, $2, $3, 0, now())",
            [(offer, house, part) for offer, whole in stocks if whole
             for house, part in ((1, 1), (2, whole - 1))])
        # Gone from KeyCRM: its last stock stands, no warehouse holds it.
        await held.execute("INSERT INTO bronze.offer_stocks (id, quantity, mirrored_at) "
                           "VALUES (900, 3, now() - interval '2 hours')")
        await lines(held, 29, 1)
        await loaded(held)
        yield held
        await _forget(held)


async def look(pool: Any) -> Tuple[Dict[str, Any], Said, Dict[str, str]]:  # noqa: F811
    """The job, once: its run, and what the journal has it say."""
    result = await lc.run_nightly()
    async with pool.acquire() as held:
        run = await journal.run_by_id(held, result["run_id"])
        issues = await journal.run_issues(held, result["run_id"])
    assert run["layer"] == lc.LAYER
    assert result["findings"] == [i["check_name"] for i in issues if i["check_name"] != COMPARED]
    return (run, {i["check_name"]: (i["severity"], i["count"], i["sample_ids"]) for i in issues},
            {i["check_name"]: i["description"] for i in issues})


# ─── All of it loaded ───────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_a_morning_with_everything_loaded_tells_nobody(conn, pool, crm):  # noqa: F811
    """Twelve requests: a count and a page of each list. Kills: a difference seen
    where there is none, an offer KeyCRM no longer lists held to its warehouses, a
    list left out, and an `include` the check itself forgets to ask."""
    run, said, words = await look(pool)
    assert (run["status"], run["error_message"]) == ("PASS", None)
    assert said == {COMPARED: ("INFO", 8, [])}
    assert "KeyCRM counts 120 products, the list loaded last" in words[COMPARED]
    assert [target.removeprefix("/v1/") for target in crm.asked] == [
        "products?include=custom_fields&limit=1", "products?include=custom_fields&limit=50&page=3",
        "products/categories?limit=1", "products/categories?limit=50&page=2",
        "offers?limit=1", "offers?limit=50&page=3",
        "offers/stocks?limit=1", "offers/stocks?limit=50&page=3",
        "users?limit=1", "users?limit=50&page=1",
        "order/expense-type?limit=1", "order/expense-type?limit=50&page=1"]


# ─── Each loss, seen twice ──────────────────────────────────────────────────

def each(change: Callable[[Dict[str, Any]], Dict[str, Any]]) -> Spoil:
    return lambda records: [change(dict(one)) for one in records]


LOST = {
    # A record nobody loaded: one of every list, by the number and by its id.
    **{f"a-record-of-{one.name}": (one.name, lambda records: records[:-1],
                                   1, [len(THERE[one.path])], "and not in it: 1")
       for one in lc.LISTINGS},
    # As many as KeyCRM counts, and one of them another.
    "a-record-for-another": ("products", lambda records: [*records[:-1], {**records[0], "id": 999}],
                             1, [120], "holds 120; on KeyCRM's page 3 and not in it: 1 (ids 120)"),
    # As many as KeyCRM counts, one of them twice, and the one lost is on a page
    # nobody asks for: only the number of ids tells.
    "a-record-twice": ("offers", lambda records: [records[1], *records[1:]],
                       1, [], "holds 129"),
    "the-first-page-alone": ("offers", lambda records: records[:50], 80,
                             list(range(101, 111)), "holds 50"),
    # A part nobody asked for: its key is not there, inside another too, or KeyCRM
    # answers it empty.
    "an-include": ("products", each(lambda one: {k: v for k, v in one.items()
                                                 if k != "custom_fields"}),
                   1, [], "absent from it: custom_fields"),
    "an-include-answered-empty": ("products", each(lambda one: {**one, "custom_fields": []}),
                                  1, [], "absent from it: custom_fields"),
    "a-nested-part": ("offers", each(lambda one: {**one, "properties": [{"name": "Об'єм"}]}),
                      1, [], "absent from it: properties.value"),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("name, spoil, count, ids, words", LOST.values(), ids=LOST)
async def test_what_was_not_loaded_is_noticed_and_then_told(
        conn, pool, name, spoil, count, ids, words):  # noqa: F811
    """At the first look a record may be new; the second is held to a later list.
    Kills: the number not compared, or by the answers and not their ids; a page
    not looked up; a missing part passed over, or read off the first level."""
    await loaded(conn, {name: spoil})
    _, said, _ = await look(pool)
    assert said == {noticed(name): ("INFO", count, ids), COMPARED: ("INFO", 8, [])}
    await loaded(conn, {name: spoil})
    run, said, described = await look(pool)
    assert said == {incomplete(name): ("WARN", count, ids), COMPARED: ("INFO", 8, [])}
    assert words in described[incomplete(name)]
    assert (run["status"], run["error_message"]) == ("WARN", None)

    await loaded(conn)
    _, said, _ = await look(pool)
    assert list(said) == [COMPARED], "a loss made good is still told"


@pytest.mark.asyncio
@pytest.mark.parametrize("spoil, offer", [
    ("UPDATE bronze.offer_warehouse_stocks SET quantity = quantity + 1 "
     "WHERE offer_id = 7 AND warehouse_id = 2", 7),
    ("DELETE FROM bronze.offer_warehouse_stocks WHERE offer_id = 12", 12),
    ("INSERT INTO bronze.offer_warehouse_stocks VALUES (10, 1, 'Склад', 1, 0, now())", 10),
], ids=["another-sum", "no-warehouses", "one-too-many"])
async def test_a_stock_its_warehouses_do_not_add_up_to_is_told(
        conn, pool, spoil, offer):  # noqa: F811
    """The breakdown is a question's filter; without it an offer has none. Kills:
    an offer without warehouses passed over, and one warehouse taken for the sum."""
    await conn.execute(spoil)
    _, said, _ = await look(pool)
    assert said[noticed("stock_breakdown")] == ("INFO", 1, [offer])
    # The stock not loaded since: the same reading says nothing new.
    assert noticed("stock_breakdown") in (await look(pool))[1]
    await loaded(conn)
    _, said, words = await look(pool)
    assert said[incomplete("stock_breakdown")] == ("WARN", 1, [offer])
    assert "of 1 of 130 offers" in words[incomplete("stock_breakdown")]


@pytest.mark.asyncio
async def test_order_lines_that_name_no_product_are_told(conn, pool):  # noqa: F811
    """Without `products.offer` none of them does. Kills: the share not read."""
    await conn.execute("UPDATE bronze.order_products SET product_id = NULL")
    assert (await look(pool))[1][noticed("order_lines")] == ("INFO", 30, [])
    _, said, words = await look(pool)
    assert said[incomplete("order_lines")] == ("WARN", 30, [])
    assert "30 of 30 lines" in words[incomplete("order_lines")]


@pytest.mark.asyncio
@pytest.mark.parametrize("named, nameless, age, wrong", [
    (9, 11, HOUR, 11), (10, 10, HOUR, 0), (0, 19, HOUR, 0), (0, 30, 25 * HOUR, 0)],
    ids=["most", "half", "too-few-to-say", "yesterdays"])
async def test_the_share_of_nameless_lines_is_a_crude_one(
        conn, pool, named, nameless, age, wrong):  # noqa: F811
    """A certificate or a wrapping names no product, and a quiet night has few
    lines of any kind. Kills: either bound, and lines older than a day."""
    await conn.execute("DELETE FROM bronze.order_products")
    await lines(conn, named, nameless, age=age)
    assert (await lc.order_lines()).count == wrong


# ─── No loss ────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_a_record_created_since_the_load_is_never_told(conn, pool, crm):  # noqa: F811
    """Created after the list was loaded, it is in the next one. Kills: a
    difference told at first sight, and the list a look already saw confirming
    it."""
    crm.lists["products"] = [*THERE["products"], {"id": 121, "name": "Нове", "custom_fields": []}]
    for _ in range(2):
        _, said, _ = await look(pool)
        assert said == {noticed("products"): ("INFO", 1, [121]), COMPARED: ("INFO", 8, [])}
    await loaded(conn, {"products": lambda records: crm.lists["products"]})
    # Another, a minute ago: the list since the last look lacks this one alone.
    crm.lists["products"] = [*crm.lists["products"], {"id": 122, "name": "Ще", "custom_fields": []}]
    _, said, _ = await look(pool)
    assert said == {noticed("products"): ("INFO", 1, [122]), COMPARED: ("INFO", 8, [])}


@pytest.mark.asyncio
async def test_the_newest_answered_list_is_the_one_held(conn, pool):  # noqa: F811
    """A refused list is still what the loader brought. One the worker has not
    answered may yet be, and a row of the old shadow never was. Kills: either read
    for the list loaded last, and a refused one passed over."""
    short: Dict[str, Spoil] = {"offers": lambda records: records[:-1]}
    others = tuple(one.name for one in lc.LISTINGS if one.name != "offers")
    await loaded(conn, short, but=others, answered=None, answer=OWED)
    await loaded(conn, short, but=others, live=False)
    assert list((await look(pool))[1]) == [COMPARED]
    await loaded(conn, short, but=others, answer=REFUSED)
    assert noticed("offers") in (await look(pool))[1]


# ─── What could not be judged ───────────────────────────────────────────────

@pytest.mark.asyncio
async def test_what_cannot_be_judged_is_told_by_name_and_costs_the_rest_nothing(
        conn, pool, crm):  # noqa: F811
    """No list held, no answer from KeyCRM, an answer the journal lost, no stock.
    Kills: any of them silent, passed for whole, or taking the others along; and
    KeyCRM's own words in the journal."""
    await clear(conn)
    await loaded(conn, but=("managers",))
    [lost], _ = k2_journal.encode(THERE["products/categories"][:1])
    await conn.execute("DELETE FROM meta.k2_payloads WHERE sha256 = $1", lost)
    await conn.execute("DELETE FROM bronze.offer_stocks")
    crm.on("products?include=custom_fields&limit=1", lambda _: Answer(b"+380500000001", 422))
    run, said, words = await look(pool)
    assert said == {UNWATCHED: ("WARN", 4, []), COMPARED: ("INFO", 4, [])}
    assert (run["status"], run["error_message"]) == ("WARN", None)
    told = dict(part.split(": ", 1) for part in
                words[UNWATCHED].removeprefix("Not judged. ").split("; "))
    assert told["bronze.managers"] == "the journal holds no list of it"
    assert told["bronze.offer_warehouse_stocks"] == "no stock is held"
    assert told["bronze.products"].startswith("KeyCRMAPIError in _asked:")
    assert told["bronze.categories"].startswith("TypeError in _held:")
    assert "380500000001" not in str(words)


@pytest.mark.asyncio
async def test_a_morning_that_judged_no_list_is_a_failed_run_and_not_remembered(
        conn, pool, crm):  # noqa: F811
    """Kills: such a run moving the layer's age, or taken for a look in which
    nothing was noticed, which would put off what the last one noticed."""
    short: Dict[str, Spoil] = {"offers": lambda records: records[:-1]}
    await loaded(conn, short)
    assert noticed("offers") in (await look(pool))[1]
    crm.on("limit=1", lambda _: Answer(b"{}", 422), times=6)
    run, said, _ = await look(pool)
    assert (run["status"], run["error_message"]) == ("FAILED", "judged no list")
    assert said == {UNWATCHED: ("WARN", 6, []), COMPARED: ("INFO", 2, [])}
    await loaded(conn, short)
    assert incomplete("offers") in (await look(pool))[1]


@pytest.mark.asyncio
async def test_a_morning_without_postgres_or_a_client_never_raises(conn):
    """Kills: a raise out of the job, and a run that never started passed for a
    look."""
    def refuse(*_: Any) -> None:
        raise ValueError("KEYCRM_API_KEY is required")

    # Not monkeypatch: undone after `pool`, it would leave the closed pool behind.
    with patch("core.keycrm.KeyCRMClient", new=refuse):
        result = await lc.run_nightly()
        assert (result["error"], result["findings"]) == ("judged no list", [UNWATCHED])
        with patch("core.pg.get_pool", new=refuse):
            result = await lc.run_nightly()
            assert (result["run_id"], result["error"]) == (None, "judged no list")
