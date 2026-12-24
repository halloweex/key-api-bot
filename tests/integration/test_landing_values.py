"""A night of `core/landing_values.py` on a real Postgres: KeyCRM's answers in
`meta.k2_payloads` beside the seven tables, as a hand-over and the Rust worker
leave both.

The journal is emptied before and after each test, and so are this file's rows
of the tables. The reading, field by field, is `tests/unit/test_landing_values.py`.
Each test names the mutation it kills. Every buyer, price and name is invented.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import replace
from decimal import Decimal
from typing import Any, Dict, List, Tuple
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import dq_journal, k2_journal, landing_values as lv
from core.data_quality import Severity
from tests.helpers.dq_journal_pg import DSN, pool  # noqa: F401
from tests.helpers.k2_journal_rows import (
    DAY, HOUR, OWED, REFUSED, WRITTEN, clear, put)

pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

LANDINGS = {one.name: one for one in lv.LANDINGS}
FIRST, SECOND, THIRD = 1_900_000_001, 1_900_000_002, 1_900_000_003
KEY = "dictionaries.expense_types."

# What KeyCRM answered and what the worker stores of it: a row it said almost
# nothing of, and one whole.
ANSWERED: Dict[str, List[Tuple[Dict[str, Any], Tuple[Any, ...]]]] = {
    "buyers": [
        ({"id": FIRST}, ("Unknown", None, None)),
        ({"id": SECOND, "full_name": "Олена Тестова", "phone": ["+380500000001", "+380500000002"],
          "email": "olena@example.com", "note": "—", "manager_id": 4},
         ("Олена Тестова", "+380500000001", "olena@example.com"))],
    "products": [
        ({"id": FIRST}, ("Unknown", None, None, None, None)),
        ({"id": SECOND, "name": "Крем", "category_id": 3, "sku": "S-2", "min_price": 450.125,
          "price": 500, "custom_fields": [{"uuid": "CT_1001", "value": ["Бренд"]}]},
         ("Крем", 3, "Бренд", "S-2", Decimal("450.13")))],
    "offers": [
        ({"id": FIRST, "product_id": 7}, (7, None)),
        ({"id": SECOND, "product_id": 8, "sku": "S-2", "price": 1}, (8, "S-2"))],
    "stocks": [
        ({"id": FIRST}, (None, None, None, 0, 0)),
        ({"id": SECOND, "sku": "S-2", "price": 450.125, "purchased_price": 200, "quantity": 5,
          "reserve": 1}, ("S-2", Decimal("450.13"), Decimal("200.00"), 5, 1))],
    "categories": [
        ({"id": FIRST}, ("Unknown", None)),
        ({"id": SECOND, "name": "Догляд", "parent_id": 3}, ("Догляд", 3))],
    "managers": [
        ({"id": FIRST}, ("Unknown", None, None)),
        ({"id": SECOND, "full_name": "Менеджер Тест", "email": "m@example.com",
          "status": "active"}, ("Менеджер Тест", "m@example.com", "active"))],
    "expense-types": [
        ({"id": FIRST, "name": KEY + "bank_fee", "is_active": None}, ("Bank Fee", None, None)),
        ({"id": SECOND, "name": KEY + "x", "alias": "own_delivery"},
         ("Own Delivery", "own_delivery", True))],
}


async def _forget(conn: Any) -> None:
    await clear(conn)
    for one in lv.LANDINGS:
        await conn.execute(f"DELETE FROM {one.table} WHERE id >= $1", FIRST)


@pytest_asyncio.fixture
async def conn(pool):  # noqa: F811
    async with pool.acquire() as held:
        await _forget(held)
        yield held
        await _forget(held)


async def write(conn: Any, name: str, row: int, values: Tuple[Any, ...]) -> None:
    """The row as the worker's upsert leaves it."""
    one = LANDINGS[name]
    places = ", ".join(f"${i + 2}" for i in range(len(values)))
    await conn.execute(
        f"INSERT INTO {one.table} (id, {', '.join(one.columns)}) VALUES ($1, {places}) "
        "ON CONFLICT (id) DO UPDATE SET "
        + ", ".join(f"{column} = EXCLUDED.{column}" for column in one.columns), row, *values)


async def all_written(conn: Any, *names: str, age: float = HOUR) -> None:
    """The landings' two answers, written by the worker `age` seconds ago."""
    for name in names or LANDINGS:
        rows = ANSWERED[name]
        await put(conn, name, payloads=[answer for answer, _ in rows], handed=age,
                  claimed=age, answered=age, answer=WRITTEN)
        for answer, values in rows:
            await write(conn, name, answer["id"], values)


async def night(**kwargs: Any) -> Tuple[Dict[str, lv.Verdict], List[Any]]:
    """The night's verdicts by landing, and the warnings it files."""
    verdicts = await lv.judge(**{"looks": 1, **kwargs})
    return ({one.landing.name: one for one in verdicts},
            [i for i in lv.findings(verdicts) if i.severity is Severity.WARN])


# ─── What it compares ───────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_every_column_is_compared_or_left_out_by_name(conn):
    """Kills: a column a revision adds and nobody decides about."""
    for one in lv.LANDINGS:
        columns = [r[0] for r in await conn.fetch(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema || '.' || table_name = $1", one.table)]
        assert sorted(["id", *one.columns, *one.left_out]) == sorted(columns), one.table


@pytest.mark.asyncio
async def test_a_night_the_worker_wrote_rightly_accuses_nobody(conn):
    """A field KeyCRM leaves out is stored as its default, a price to the
    kopeck. Kills: either taken for a difference, and rows no answer names
    judged."""
    await all_written(conn)
    await write(conn, "offers", THIRD, (9, "GONE"))
    verdicts, found = await night()
    assert found == []
    assert {name: (one.compared, one.not_compared, one.nameless, one.skipped)
            for name, one in verdicts.items()} == {name: (2, [], 0, 0) for name in LANDINGS}


def another(value: Any) -> Any:
    """The nearest value that is not `value`."""
    if isinstance(value, bool):
        return not value
    if isinstance(value, Decimal):
        return value + Decimal("0.01")
    return value + 1 if isinstance(value, int) else f"{value} "


@pytest.mark.asyncio
@pytest.mark.parametrize("name, column", [
    (one.name, column) for one in lv.LANDINGS for column in one.columns])
async def test_one_value_stored_otherwise_is_found_with_its_id_and_column(conn, name, column):
    """A kopeck, a unit, a space at the end. Kills: any one column not read,
    not compared, or named as another."""
    await all_written(conn)
    one = LANDINGS[name]
    stored = ANSWERED[name][1][1][one.columns.index(column)]
    await conn.execute(f"UPDATE {one.table} SET {column} = $1 WHERE id = $2",
                       another(stored), SECOND)
    _, [found] = await night()
    assert (found.check_name, found.table_name, found.count, found.sample_ids) == (
        lv.differs(one), one.table, 1, (SECOND,))
    assert found.description == (f"1 of 2 {one.table} row(s) are not what KeyCRM answered. "
                                 f"{column}: 1 (ids {SECOND})")


@pytest.mark.asyncio
async def test_a_row_that_never_landed_is_found(conn):
    """Kills: a row the table lacks passed over, or not counted as compared."""
    await all_written(conn)
    await conn.execute("DELETE FROM bronze.buyers WHERE id = $1", FIRST)
    _, [found] = await night()
    assert (found.check_name, found.count, found.sample_ids) == (
        "landing_differs_buyers", 1, (FIRST,))
    assert found.description == ("1 of 2 bronze.buyers row(s) are not what KeyCRM answered. "
                                 f"not in the table: 1 (ids {FIRST})")


@pytest.mark.asyncio
async def test_what_a_person_or_python_wrote_beside_the_landing_is_not_its_fault(conn):
    """A manager's flag and statistics, and the writers' clocks. Kills: any of
    them compared."""
    await all_written(conn)
    await conn.execute(
        "UPDATE bronze.managers SET is_retail = NOT is_retail, first_order_date = '2024-01-05', "
        "last_order_date = '2026-12-01', order_count = 812, mirrored_at = now() WHERE id >= $1",
        FIRST)
    await conn.execute("UPDATE bronze.offers SET synced_at = now() WHERE id >= $1", FIRST)
    verdicts, found = await night()
    assert found == [] and verdicts["managers"].compared == 2


# ─── Which answer it holds a row to ─────────────────────────────────────────

@pytest.mark.asyncio
async def test_the_newest_answer_wins(conn):
    """Buyers arrive in parts: one answered yesterday and again today is held
    to today's, one of yesterday's alone to yesterday's. Newest is last
    written, whatever the ids say: they are allotted before the worker sees a
    batch. Inside a batch it is the last named. Kills: the batches read newest
    first or by id, the last batch read alone, and a batch's answers read in
    any order but its own."""
    await all_written(conn, "buyers", age=DAY + HOUR)
    for name, age in (("Нове", HOUR), ("Раніше", 2 * HOUR)):
        await put(conn, "buyers", handed=2 * HOUR, claimed=age, answered=age, answer=WRITTEN,
                  payloads=[{"id": FIRST, "full_name": f"{name} {n}"} for n in range(4)])
    await write(conn, "buyers", FIRST, ("Нове 3", None, None))
    verdicts, found = await night()
    assert found == [] and verdicts["buyers"].compared == 2
    await write(conn, "buyers", FIRST, ("Unknown", None, None))
    await write(conn, "buyers", SECOND, ("Хтось", "+380500000001", "olena@example.com"))
    _, [found] = await night()
    assert found.description.endswith(f"full_name: 2 (ids {FIRST}, {SECOND})")


@pytest.mark.asyncio
async def test_a_batch_without_an_answer_is_looked_at_again_a_minute_later(conn):
    """The worker commits a batch, then stamps its answer: between the two the
    table is ahead of the journal. Kills: the row accused, the landing given
    up on at the first look, the wait spent inside the snapshot, where the
    answer is never seen, and the other landings read again."""
    await all_written(conn)
    entry = await put(conn, "offers", payloads=[{"id": FIRST, "product_id": 9}], handed=5,
                      claimed=4, answer=OWED)
    await write(conn, "offers", FIRST, (9, None))

    verdicts, found = await night()
    offers = verdicts["offers"]
    assert found == [] and (offers.compared, offers.skipped) == (0, 1)
    assert offers.notes == [f"batch {entry} has no answer yet"]
    assert verdicts["stocks"].compared == 2

    async def answers(_seconds: float) -> None:
        await conn.execute("UPDATE meta.k2_journal SET replayed_at = now() WHERE id = $1", entry)
        await conn.execute("UPDATE bronze.offer_stocks SET quantity = 6 WHERE id = $1", FIRST)

    with patch("asyncio.sleep", new=AsyncMock(side_effect=answers)) as slept:
        verdicts, found = await night(looks=3)
    slept.assert_awaited_once_with(lv.LOOK_AGAIN_S)
    assert found == [] and (verdicts["offers"].compared, verdicts["offers"].skipped) == (1, 0)

    await conn.execute("UPDATE meta.k2_journal SET replayed_at = NULL WHERE id = $1", entry)
    with patch("asyncio.sleep", new=AsyncMock()) as slept:
        await night(looks=3)
    assert slept.await_count == 2


@pytest.mark.asyncio
async def test_a_refused_batch_and_a_skipped_buyer_are_counted_not_accused(conn):
    """A refused batch may have committed some of its rows, and the worker
    names the buyers it could not write. Kills: either row held to an answer
    that may not have been written."""
    await all_written(conn)
    refused = await put(conn, "stocks", payloads=[{"id": SECOND, "quantity": 99}], handed=9,
                        claimed=9, answered=9, answer=REFUSED)
    await put(conn, "buyers", payloads=[{"id": SECOND, "full_name": "Ніхто", "note": 5}],
              handed=9, claimed=9, answered=9,
              answer={**WRITTEN, "buyers": 0, "skipped": [SECOND, "x", None]})
    verdicts, found = await night()
    assert found == []
    assert [(verdicts[name].compared, verdicts[name].skipped) for name in ("stocks", "buyers")
            ] == [(1, 1), (1, 1)]
    assert verdicts["stocks"].notes == [f"1 batch(es) refused, the last {refused}"]


@pytest.mark.asyncio
async def test_what_the_journal_keeps_for_other_readers_is_not_last_nights(conn):
    """The trim keeps refusals for weeks, and old rows of the shadow are not
    the worker's writes. Kills: a buyer counted skipped every night for a
    refusal long since answered again."""
    await all_written(conn, "offers")
    wrong = [{"id": FIRST, "full_name": "Ніхто", "product_id": 1}]
    await put(conn, "buyers", payloads=wrong, handed=9 * DAY, answered=9 * DAY, answer=REFUSED)
    await put(conn, "offers", payloads=wrong, handed=9, answered=9, answer=WRITTEN, live=False)
    verdicts, found = await night()
    assert found == [] and verdicts["offers"].compared == 2
    assert (verdicts["buyers"].skipped, verdicts["buyers"].notes) == (0, ["no batch held"])


# ─── It reads, and stands in nobody's way ───────────────────────────────────

@pytest.mark.asyncio
async def test_it_reads_one_snapshot_that_can_write_nothing_and_is_bounded(conn):
    """Kills: READ ONLY, the isolation or the timeout dropped."""
    seen = []
    look = lv._look

    async def asked(held: Any, landing: lv.Landing, batches: Any) -> lv.Verdict:
        seen.append(tuple(await held.fetchrow(
            "SELECT current_setting('transaction_read_only'), "
            "current_setting('transaction_isolation'), current_setting('statement_timeout')")))
        return await look(held, landing, batches)

    with patch.object(lv, "_look", new=asked):
        await night()
    assert seen == [("on", "repeatable read", "1min")] * len(lv.LANDINGS)


@pytest.mark.asyncio
async def test_the_worker_and_the_trim_wait_for_nothing_it_holds(conn):
    """Its snapshot taken, the rows and the journal it is about to read are
    deleted: neither waits, and it still finds both as they were. Kills: a
    lock kept on the journal or the tables, and a look that reads the answers
    at one moment and the rows at another."""
    await all_written(conn, age=DAY + HOUR)
    await conn.execute("UPDATE meta.k2_payloads SET stored_at = now() - interval '25 hours'")
    paused, go = asyncio.Event(), asyncio.Event()
    look = lv._look

    async def paused_look(held: Any, landing: lv.Landing, batches: Any) -> lv.Verdict:
        paused.set()
        await go.wait()
        return await look(held, landing, batches)

    with patch.object(lv, "_look", new=paused_look):
        judged = asyncio.create_task(night())
        await asyncio.wait_for(paused.wait(), 10)
        try:
            await conn.execute("SET lock_timeout = '1s'")
            for one in lv.LANDINGS:
                await conn.execute(f"DELETE FROM {one.table} WHERE id >= $1", FIRST)
            await k2_journal.trim(conn)
            assert await conn.fetchval("SELECT count(*) FROM meta.k2_payloads") == 0
        finally:
            await conn.execute("RESET lock_timeout")
            go.set()
        verdicts, found = await judged
    assert found == []
    assert [one.compared for one in verdicts.values()] == [2] * len(LANDINGS)


@pytest.mark.asyncio
async def test_one_landing_that_cannot_be_read_costs_the_others_nothing(conn):
    """An answer nobody stores, and a table Postgres does not read. Kills: the
    row accused by an answer older than the missing one, a night lost to one
    landing, and the landings after an error of Postgres's read in the
    transaction it aborted."""
    await all_written(conn)
    entry = await put(conn, "buyers", payloads=[{"id": SECOND, "full_name": "Новіша"}],
                      handed=9, claimed=9, answered=9, answer=WRITTEN)
    await write(conn, "buyers", SECOND, ("Новіша", None, None))
    gone = await conn.execute("DELETE FROM meta.k2_payloads WHERE sha256 IN "
                              "(SELECT unnest(payloads) FROM meta.k2_journal WHERE id = $1)", entry)
    assert gone == "DELETE 1"
    with patch.object(lv, "LANDINGS", tuple(
            replace(one, table="bronze.nowhere") if one.name == "offers" else one
            for one in lv.LANDINGS)):
        verdicts, found = await night()
    assert [(i.check_name, i.table_name) for i in found] == [
        (lv.UNWATCHED, "bronze.buyers"), (lv.UNWATCHED, "bronze.nowhere")]
    assert "TypeError in _look:" in found[0].description
    assert "UndefinedTableError in _look:" in found[1].description
    assert [one.compared for one in verdicts.values()] == [0, 2, 0, 2, 2, 2, 2]


# ─── The run it journals ────────────────────────────────────────────────────

async def journalled(conn: Any) -> Dict[str, Any]:
    run = await conn.fetchrow("SELECT * FROM app.data_quality_runs ORDER BY run_id DESC LIMIT 1")
    issues = await conn.fetch(
        "SELECT * FROM app.data_quality_issues WHERE run_id = $1 ORDER BY check_name",
        run["run_id"])
    return {**dict(run), "issues": [dict(one) for one in issues]}


@pytest.mark.asyncio
async def test_a_night_is_journalled_with_its_count_and_nobodys_name(conn, caplog):
    """Kills: a value in what is stored or logged, a clean night with no count,
    and a finding that pages."""
    caplog.set_level(logging.DEBUG)
    await all_written(conn)
    await conn.execute("UPDATE bronze.buyers SET full_name = 'Інша Людина', "
                       "phone = '+380500000009', email = 'other@example.com' WHERE id = $1", SECOND)
    result = await lv.run_nightly(looks=1)
    run = await journalled(conn)
    assert (run["run_id"], run["layer"], run["status"], run["error_message"]) == (
        result["run_id"], "landing_values", "WARN", None)
    assert [(i["check_name"], i["severity"], i["count"]) for i in run["issues"]] == [
        ("landing_differs_buyers", "WARN", 1), ("landing_values_compared", "INFO", 14)]
    assert "buyers: compared 2, not compared 0, skipped 0. products:" in (
        run["issues"][1]["description"])
    ages = await dq_journal.last_success_ages_pg(["landing_values"])
    assert ages["landing_values"]["age_seconds"] is not None

    said = str((run, result, caplog.text))
    assert str(SECOND) in said
    for value in ("Олена", "Інша", "38050", "example.com", "Менеджер", "Крем"):
        assert value not in said, value


@pytest.mark.asyncio
async def test_a_night_with_nothing_to_compare_is_a_failed_run(conn):
    """Kills: an empty journal read as a clean night, which moves the age."""
    result = await lv.run_nightly(looks=1)
    run = await journalled(conn)
    assert run["status"] == "FAILED" and run["error_message"] == result["error"]
    assert run["error_message"].startswith(
        "compared nothing: buyers: compared 0, not compared 0, skipped 0 (no batch held). ")
    assert [i["check_name"] for i in run["issues"]] == ["landing_values_compared"]
    ages = await dq_journal.last_success_ages_pg(["landing_values"])
    assert ages["landing_values"]["age_seconds"] is None
