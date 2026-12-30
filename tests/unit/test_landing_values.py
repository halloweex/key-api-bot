"""What the Rust worker wrote, held to KeyCRM's answers (`core/landing_values.py`),
without a database: the reading, the comparison, what is filed and how the job
is wired.

The reading is held to the two records of what the landings do: every payload
of `rust/contract/*.json`, and every batch of the К2 harness with the tables
it left (`tests/helpers/k2_golden.py`). What a night finds in a real Postgres
is `tests/integration/test_landing_values.py`. Each test names the mutation it
kills. Every buyer, price and name here is invented.
"""
from __future__ import annotations

import ast
import asyncio
import json
import logging
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from importlib import import_module
from pathlib import Path
from typing import Any, Dict, List, Sequence, Tuple
from unittest.mock import AsyncMock, patch

import pytest

from core import data_quality, k2_journal, landing_values as lv
from core.alerting import REGISTRY, Kind
from core.data_quality import DigestSection, Severity, build_digest
from tests.helpers import k2_golden

ROOT = Path(__file__).resolve().parents[2]
LANDINGS = {one.name: one for one in lv.LANDINGS}


@dataclass
class Journal:
    """A connection over batches and one landing's table, given as dicts."""
    answers: Dict[int, Sequence[Any]]
    stored: Dict[int, Tuple[Any, ...]]

    async def _bodies(self, batch: int):
        for answer in self.answers[batch]:
            yield {"body": json.dumps(answer)}

    def cursor(self, _sql: str, batch: int, prefetch: int):
        return self._bodies(batch)

    async def fetch(self, _sql: str, ids: List[int]) -> List[Any]:
        class Record(tuple):
            def __getitem__(self, key):
                return tuple.__getitem__(self, 0 if key == "id" else key)

        return [Record((row, *values)) for row, values in self.stored.items() if row in ids]


def look(name: str, answers: Dict[int, Sequence[Any]], stored: Dict[int, Tuple[Any, ...]],
         **marks: Dict[str, Any]) -> lv.Verdict:
    """One landing's look over `answers`, batch by batch; `marks` are what is
    said of a batch beside its answers, by `b<id>`."""
    batches = [lv.Batch(one, len(rows), **marks.get(f"b{one}", {}))
               for one, rows in answers.items()]
    return asyncio.run(lv._look(Journal(answers, stored), LANDINGS[name], batches))


# ─── The reading ────────────────────────────────────────────────────────────

# How many of a contract's payloads the reading must still answer with a row:
# without it a reading that answers "not compared" to everything passes.
READ = {"buyers": 75, "products": 18, "offers": 5, "stocks": 9, "categories": 10,
        "managers": 28, "expense-types": 26}


@pytest.mark.parametrize("name", sorted(LANDINGS))
def test_every_recorded_payload_is_read_as_the_landing_stores_it_or_not_at_all(name):
    """Kills: a field read otherwise than the landing reads it, in the column
    it is stored in, and a value the reading does not know taken for one."""
    landing = LANDINGS[name]
    contract = json.loads((ROOT / "rust" / "contract" / f"{name.replace('-', '_')}.json")
                          .read_text(encoding="utf-8"))
    same = 0
    for case in contract["parse_cases"]:
        python = case["python"]
        _, read = lv.said(landing, lv.Batch(1, 1), case["payload"])
        if "error" in python or python.get("refused") or case.get("gap"):
            continue        # nothing of it is stored: the worker's answer says so, not the reading
        if not isinstance(read, tuple):
            continue
        stored = python["row"] if "row" in python else python["sent"]
        same += 1
        assert read == tuple(
            Decimal(stored[column]).quantize(Decimal("0.01"), ROUND_HALF_UP)
            if isinstance(value, Decimal) else stored[column]
            for column, value in zip(landing.columns, read)), case["label"]
    assert same >= READ[name]


def _recorded() -> List[Tuple[str, str, str]]:
    """(landing, the recorded run's name, the batch) of every К2 batch."""
    runs = []
    for name in sorted(set(LANDINGS) - {"buyers"}):
        batches = import_module(f"tests.k2_batches.{name.replace('-', '_')}").BATCHES
        runs += [(name, "test_the_worker_writes_live_what_python_writes"
                        f"[{name}: {label}]", text) for label, text, _ in batches]
    from tests.k2_batches import buyers

    for said, batches in (("", buyers.BATCHES),
                          ("the shadow refuses: ", buyers.REFUSED_BY_THE_WORKER),
                          ("the shadow skips: ", buyers.SKIPPED_BY_THE_WORKER)):
        runs += [("buyers", "test_the_worker_writes_the_buyers_live_as_python_writes_them"
                            f"[{said}{label}]", text) for label, text, _ in batches]
    return runs


# Where each landing's columns stand in the recorded tables.
_TABLES = {
    "buyers": lambda t: {r[0]: (r[1], r[4], r[5]) for r in t["buyers"]},
    "categories": lambda t: {r[0]: r[1:] for r in t["rows"]},
    "products": lambda t: {r[0]: r[1:] for r in t["rows"]},
    "expense-types": lambda t: {r[0]: r[1:] for r in t},
    "managers": lambda t: {r[0]: r[1:4] for r in t[0]},
    "offers": lambda t: {r[0]: r[1:] for r in t["offers"]},
    "stocks": lambda t: {r[0]: r[1:] for r in t["levels"]},
}


def test_the_landings_records_accuse_nobody_but_the_row_postgres_refused():
    """Every batch of the harness beside the tables it left: values stored
    rounded, defaulted, titlecased, one id twice, rows skipped, batches
    refused. The one row accused is one Postgres refuses alone — a level whose
    change does not fit its movement — which the worker names in its log only.
    Kills: any reading or rule that would accuse a table written rightly, and
    a check that would find nothing."""
    accused, compared = [], dict.fromkeys(LANDINGS, 0)
    for name, run, text in _recorded():
        answer, tables, _ = k2_golden.of(run)
        refused = answer.get("error") is not None if name == "buyers" else "written" not in answer
        skipped = [i for i in answer.get("skipped") or () if lv._row_named(i) is not None]
        verdict = look(name, {1: json.loads(text)}, _TABLES[name](tables),
                       b1={"refused": refused, "skipped": frozenset(map(lv._row_named, skipped))})
        compared[name] += verdict.compared
        if verdict.wrong:
            accused.append((run.split("[")[1], verdict.wrong, sorted(verdict.differing)))
    assert accused == [("stocks: refuses a row alone: a change past int4]", [901], ["quantity"])]
    assert min(compared.values()) >= 40, compared


ODD = [None, True, False, 0, -0.0, 1, 1.5, -1, 2**31, 2**63, 2**64, 10**400, 1e16, 1e308,
       math.inf, -math.inf, math.nan, "", " ", "x", "1.50", "-1", "1e3", "٣", "\0", "\ud800",
       [], [None], [""], ["x"], [5], [[]], [{}], [{"uuid": "CT_1001", "value": 5}],
       [{"name": "Brand", "value": [5]}], [5], {}, {"a": 1}]


@pytest.mark.parametrize("name", sorted(LANDINGS))
def test_no_value_is_too_odd_for_the_reading(name):
    """An answer is a row or "not compared", whatever stands in its fields: a
    raise would cost the landing its night. Kills: a kind of value nobody
    thought of."""
    fields = {"id", "full_name", "phone", "email", "name", "category_id", "custom_fields",
              "sku", "price", "min_price", "product_id", "purchased_price", "quantity",
              "reserve", "parent_id", "status", "alias", "is_active"}
    usual = {"id": 7, "name": lv.LOCALISED + "x", "product_id": 1}
    for key in fields:
        for odd in ODD:
            row, answer = lv.said(LANDINGS[name], lv.Batch(1, 1), {**usual, key: odd})
            assert answer == lv.NOT_COMPARED or (
                type(row) is int and len(answer) == len(LANDINGS[name].columns)), (key, odd)
    for answer in ODD:
        assert lv.said(LANDINGS[name], lv.Batch(1, 1), answer) == (None, lv.NOT_COMPARED)


@pytest.mark.parametrize("name, answer", [
    ("buyers", {"phone": 380500000001}), ("buyers", {"email": [5]}),
    ("products", {"name": None}), ("products", {"price": "450"}), ("products", {"price": True}),
    ("products", {"category_id": True}), ("products", {"category_id": "7"}),
    ("offers", {"product_id": 1.5}), ("offers", {"product_id": None}),
    ("stocks", {"quantity": "5"}), ("stocks", {"quantity": None}), ("stocks", {"price": "1e3"}),
    ("categories", {"parent_id": 2**31}), ("categories", {"name": "a\0b"}),
    ("managers", {"status": ["active"]}), ("expense-types", {"is_active": 1})])
def test_a_value_of_another_kind_leaves_its_row_not_compared(name, answer):
    """Each landing casts it, refuses the row or refuses the batch, by rules of
    its own. Kills: one of them read as a value, and its row accused."""
    usual = {"id": 7, "product_id": 1}
    assert isinstance(lv.said(LANDINGS[name], lv.Batch(1, 1), usual)[1], tuple)
    assert lv.said(LANDINGS[name], lv.Batch(1, 1), {**usual, **answer}) == (7, lv.NOT_COMPARED)


@pytest.mark.parametrize("value, stored", [
    (450, "450.00"), (0, "0.00"), (0.125, "0.13"), (-0.125, "-0.13"), (2.675, "2.67"),
    (0.005, "0.01"), (1.005, "1.00"), (9999999999.99, "9999999999.99")])
def test_money_is_held_to_the_kopeck_as_the_column_rounds_it(value, stored):
    """Kills: a half rounded to the even kopeck, and a float rounded by the
    text it prints as rather than by its binary value."""
    assert lv._money(value) == Decimal(stored)


# ─── Which answer a row is held to ──────────────────────────────────────────

def buyer(i: int, name: str = "Олена", phone: str = "+380500000001") -> Dict[str, Any]:
    return {"id": i, "full_name": name, "phone": [phone], "email": []}


def kept(name: str = "Олена", phone: str = "+380500000001") -> Tuple[Any, ...]:
    return (name, phone, None)


def test_the_newest_answer_decides_across_batches_and_within_one():
    """Kills: an older answer accusing a row a newer one rewrote, buyers held
    to their last batch alone, and the first of two answers in one batch."""
    verdict = look("buyers", {1: [buyer(1, "Стара"), buyer(2)],
                              2: [buyer(1, "Проміжна"), buyer(1, "Нова")]},
                   {1: kept("Нова"), 2: kept()})
    assert (verdict.compared, verdict.wrong) == (2, [])
    assert look("buyers", {1: [buyer(1, "Стара")], 2: [buyer(1, "Нова")]},
                {1: kept("Стара")}).differing == {"full_name": [1]}


@pytest.mark.parametrize("meant, stored", [
    ("Крем", None), (None, "Крем"), ("", None), (None, ""), ("Крем", "крем"), ("Крем", "Крем ")])
def test_the_smallest_difference_is_one(meant, stored):
    """An old value kept where the answer has none is what an upsert that
    coalesces leaves. Kills: a NULL on either side, the case or a space
    forgiven."""
    one = verdict("offers")
    lv.hold(one, {1: (5, meant), 2: (5, meant)}, {1: (5, stored), 2: (5, meant)})
    assert (one.compared, one.differing) == (2, {"sku": [1]})


def test_a_newer_answer_nobody_can_hold_the_row_to_silences_the_older():
    """Unusual, skipped by the worker, or in a batch it refused, which may have
    written it or not. Kills: the row held to the answer before."""
    old = [buyer(1, "Стара")]
    unusual = look("buyers", {1: old, 2: [{**buyer(1), "phone": 380}]}, {1: kept()})
    assert (unusual.compared, unusual.not_compared, unusual.skipped) == (0, [1], 0)
    skipped = look("buyers", {1: old, 2: [buyer(1)]}, {1: kept()},
                   b2={"skipped": frozenset({1})})
    refused = look("buyers", {1: old, 2: [buyer(1)]}, {1: kept()}, b2={"refused": True})
    for one in (skipped, refused):
        assert (one.compared, one.not_compared, one.skipped) == (0, [], 1)


def test_a_whole_list_is_read_from_its_newest_written_batch():
    """What a refused batch after it names is skipped, and the rest compared.
    Kills: a row the older list alone names accused (KeyCRM may have dropped
    it), and a night a refusal silences whole."""
    row = {"id": 1, "product_id": 5, "sku": "A"}
    answers = {1: [row, {**row, "id": 9}], 2: [row, {**row, "id": 2}, {**row, "id": 3}],
               3: [{**row, "id": 3, "sku": "B"}]}
    verdict = look("offers", answers, {1: (5, "A"), 2: (5, "wrong"), 3: (5, "A"), 9: (0, "x")},
                   b3={"refused": True})
    assert (verdict.compared, verdict.skipped, verdict.wrong) == (2, 1, [2])
    assert verdict.differing == {"sku": [2]}
    assert verdict.notes == ["1 batch(es) refused, the last 3"]


def test_an_id_written_as_a_fraction_or_a_flag_names_a_row_and_is_not_compared():
    """The landing casts or refuses it, by its own rules. Kills: the row
    beside it held to an answer that the odd one may have overwritten."""
    offer = {"product_id": 5, "sku": "A"}
    answers = {1: [{**offer, "id": 1}, {**offer, "id": 2}, {**offer, "id": 1.9},
                   {**offer, "id": True}, {**offer, "id": "2"}, {**offer, "id": math.nan}]}
    verdict = look("offers", answers, {1: (6, "B"), 2: (5, "A")})
    assert (verdict.compared, verdict.not_compared, verdict.nameless) == (1, [1], 2)
    assert verdict.wrong == []


def test_a_landing_that_waits_counts_what_waits_and_reads_nothing():
    """Kills: a row accused between the worker's commit and its answer."""
    verdict = look("offers", {4: [{"id": 1}] * 3, 5: [{"id": 1}] * 2}, {}, b5={"waits": True})
    assert (verdict.waits, verdict.skipped, verdict.compared) == (True, 2, 0)
    assert verdict.notes == ["batch 5 has no answer yet"]


# ─── What is filed ──────────────────────────────────────────────────────────

def verdict(name: str, **fields: Any) -> lv.Verdict:
    return lv.Verdict(LANDINGS[name], **fields)


NIGHT = [verdict("buyers", compared=30, missing=[4], differing={"phone": [7, 4], "email": [9]}),
         verdict("products", unread="TypeError in _look:1"),
         verdict("offers", not_compared=[2]), verdict("stocks", compared=12, not_compared=[8, 3]),
         verdict("categories", notes=["no batch held"]), verdict("managers", skipped=3),
         verdict("expense-types", compared=1, differing={"alias": list(range(40, 60))})]


def test_a_night_files_one_warning_a_landing_and_its_count_always():
    """Ids and columns, and a WARN at most: a digest's line, never a page.
    Kills: a landing's difference filed under another's name, the count left
    out of a clean night, and a blind landing passing for a clean one."""
    filed = {(i.check_name, i.table_name): i for i in lv.findings(NIGHT)}
    assert {key: (i.severity.name, i.count) for key, i in filed.items()} == {
        ("landing_differs_buyers", "bronze.buyers"): ("WARN", 3),
        ("landing_differs_expense_types", "bronze.expense_types"): ("WARN", 20),
        ("landing_values_unwatched", "bronze.products"): ("WARN", 1),
        ("landing_values_unwatched", "bronze.offers"): ("WARN", 1),
        ("landing_values_compared", "meta.k2_payloads"): ("INFO", 43)}
    buyers = filed["landing_differs_buyers", "bronze.buyers"]
    assert buyers.sample_ids == (4, 7, 9)
    assert buyers.description == (
        "3 of 30 bronze.buyers row(s) are not what KeyCRM answered. "
        "not in the table: 1 (ids 4); phone: 2 (ids 4, 7); email: 1 (ids 9)")
    many = filed["landing_differs_expense_types", "bronze.expense_types"]
    assert many.sample_ids == tuple(range(40, 50))
    assert many.description.endswith("48, 49 and 10 more)")
    assert filed["landing_values_compared", "meta.k2_payloads"].description == (
        "buyers: compared 30, not compared 0, skipped 0. "
        "products: compared 0, not compared 0, skipped 0. "
        "offers: compared 0, not compared 1, skipped 0 (ids 2). "
        "stocks: compared 12, not compared 2, skipped 0 (ids 3, 8). "
        "categories: compared 0, not compared 0, skipped 0 (no batch held). "
        "managers: compared 0, not compared 0, skipped 3. "
        "expense-types: compared 1, not compared 0, skipped 0")
    assert [i.check_name for i in lv.findings([verdict("offers", compared=5)])] == [lv.COMPARED]


def test_each_condition_is_registered_with_words_and_a_lever_of_its_own():
    """Kills: a finding the registry, the digest or the reader never heard of."""
    for name in (*lv.CONDITIONS, lv.COMPARED):
        assert REGISTRY[name].kind is (Kind.EVENT if name == lv.COMPARED else Kind.CONDITION)
        assert data_quality.HUMAN_CHECK_NAMES[name] == lv.HUMAN_NAMES[name]
        assert data_quality.remediation_for([name]) != [data_quality.DEFAULT_REMEDIATION]
    assert set(lv.CONDITIONS) == {lv.differs(one) for one in lv.LANDINGS} | {lv.UNWATCHED}
    assert len(set(lv.CONDITIONS)) == len(lv.LANDINGS) + 1


MORNING = datetime(2026, 12, 25, 7, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize("before, today, told", [
    ([verdict("offers", compared=5)], [verdict("offers", compared=900)], False),
    ([verdict("offers", compared=5)], [verdict("offers", compared=5, missing=[1])], True),
    ([verdict("offers", unread="x")], [verdict("offers", unread="x")], True)])
def test_the_digest_is_written_for_a_warning_and_never_for_the_count(before, today, told):
    """The count moves every night. Kills: a message a day about a check that
    is well, and a landing nobody could look at falling silent on its second
    morning."""
    def filed(verdicts):
        return [{"check_name": i.check_name, "table_name": i.table_name, "count": i.count,
                 "severity": i.severity.name} for i in lv.findings(verdicts)]

    digest = build_digest([DigestSection(
        layer=lv.LAYER, run={"status": "PASS", "started_at": "2026-12-25T01:40:00"},
        issues=filed(today), previous_issues=filed(before), age_hours=5.3)],
        now=MORNING, last_sent_at=MORNING - timedelta(days=1))
    assert (digest is not None) == told


# ─── The run ────────────────────────────────────────────────────────────────

@pytest.fixture
def journalled(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", "postgresql://nobody@127.0.0.1:1/none")
    with patch("core.dq_journal.journal_run", new=AsyncMock(return_value=11)) as journal:
        yield journal


def test_a_night_that_compared_nothing_is_a_failed_run(journalled):
    """Kills: a night with no batches, or none that could be read, journalled
    as a success, which moves the layer's age."""
    empty = [verdict("offers", notes=["no batch held"]), verdict("stocks", unread="X in _look:1")]
    with patch.object(lv, "judge", new=AsyncMock(return_value=empty)):
        result = asyncio.run(lv.run_nightly())
    run = journalled.await_args.kwargs
    assert (run["layer"], run["error_message"]) == (
        lv.LAYER, "compared nothing: offers: compared 0, not compared 0, skipped 0 "
                  "(no batch held). stocks: compared 0, not compared 0, skipped 0: X in _look:1")
    assert [i.check_name for i in run["issues"]] == [lv.UNWATCHED, lv.COMPARED]
    assert result["error"] == run["error_message"]

    one = [verdict("offers", notes=["no batch held"]), verdict("stocks", compared=1)]
    with patch.object(lv, "judge", new=AsyncMock(return_value=one)):
        asyncio.run(lv.run_nightly())
    assert journalled.await_args.kwargs["error_message"] is None


def test_what_goes_wrong_is_said_by_its_class_and_place_never_in_its_words(journalled, caplog):
    """A driver's error may quote the row it stopped on. Kills: the error's
    text in the journal or in the log, and a raise out of the job."""
    caplog.set_level(logging.DEBUG)
    told = "invalid input for query argument $1: ['Олена', '+380500000001']"

    class Connection:
        async def close(self):
            pass

        def transaction(self, **_):
            raise ValueError(told)

    with patch.object(lv, "_connect", new=AsyncMock(return_value=Connection())):
        result = asyncio.run(lv.run_nightly())
        journalled.side_effect = ValueError(told)
        unwritten = asyncio.run(lv.run_nightly())
    run = journalled.await_args_list[0].kwargs
    assert run["error_message"].startswith("compared nothing: ValueError in judge:")
    assert unwritten["error"].startswith("ValueError in run_nightly:")
    assert "380500000001" not in str((run, result, unwritten, caplog.text))


def test_without_postgres_it_stands_down(monkeypatch, journalled):
    monkeypatch.delenv("KS_PG_DSN")
    assert asyncio.run(lv.run_nightly()) == {"skipped": "KS_PG_DSN is not set"}
    journalled.assert_not_awaited()


# ─── What it is made of, and how it is wired ────────────────────────────────

def test_it_reads_with_no_parser_and_no_contract_of_the_writers():
    """The judge must be able to disagree with the writer. Kills: the writer's
    parser, or its contract, borrowed for a field."""
    tree = ast.parse(Path(lv.__file__).read_text(encoding="utf-8"))
    borrowed = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "core":
            borrowed |= {f"{node.module}.{one.name}" for one in node.names}
        elif isinstance(node, ast.Import):
            borrowed |= {one.name for one in node.names if one.name.startswith("core")}
    assert borrowed == {
        "core.k2_journal",                                  # its tables and its marks
        "core.data_quality.IntegrityIssue", "core.data_quality.Severity", "core.dq_journal",
        "core.pg.dsn", "core.pg.DSN_ENV"}
    named = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
    assert not named & {"open", "Path", "import_module", "__import__"}


def test_every_landing_but_the_orders_is_compared():
    """The orders are the 05:30 reconciliation's. Kills: a landing the journal
    gains and nobody compares."""
    assert set(LANDINGS) | {"orders"} == set(k2_journal.LANDINGS)


def test_the_job_runs_at_night_before_the_journal_is_trimmed():
    """Kills: the job not registered, and a run after the trim deleted the
    answers it reads."""
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.cron import CronTrigger

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())

    def due(job_id: str) -> Tuple[int, int]:
        job = scheduler._scheduler.get_job(job_id)
        assert job is not None and isinstance(job.trigger, CronTrigger), job_id
        fields = {f.name: str(f) for f in job.trigger.fields}
        assert (fields["day"], fields["day_of_week"]) == ("*", "*")
        return int(fields["hour"]), int(fields["minute"])

    assert due("landing_values_check") == (3, 40) < due("k2_journal_trim")
    with patch.object(lv, "run_nightly", new=AsyncMock(return_value={"run_id": 1})) as night:
        assert asyncio.run(scheduler._run_landing_values_check()) == {"run_id": 1}
    night.assert_awaited_once_with()


def test_the_layer_is_watched_by_the_digest():
    """Kills: a layer whose silence nobody says."""
    assert lv.LAYER in data_quality.WATCHED_LAYERS
    assert data_quality.DIGEST_MAX_AGE_HOURS[lv.LAYER] == 30
    assert lv.UNWATCHED in data_quality.blindness_names()
    assert all(i.severity in (Severity.WARN, Severity.INFO) for i in lv.findings(NIGHT))


@pytest.mark.parametrize("entry, paged", [
    ({"age_seconds": 26 * 3600}, []),
    ({"age_seconds": 31 * 3600}, ["dq_stale:landing_values"]),
    ({"age_seconds": None}, ["dq_never:landing_values"]),
    (None, ["dq_missing:landing_values"])], ids=["a-late-night", "silent", "never", "gone"])
def test_the_canary_pages_a_check_that_fell_silent(entry, paged):
    """KeyCRM's answers are kept a day, so what a missed night did not compare
    nobody will. Kills: the layer out of the canary, a page web's own catch-up
    would have spared, and a key the registry does not know, delivered as an
    event with no resolve."""
    from bot import canary
    from core.scheduler import CATCHUP_CHECKS
    from tests.helpers.canary_payload import _healthy_payload

    payload = _healthy_payload()
    assert canary.check_dq_freshness(payload)[0] == []
    payload["data_quality"][lv.LAYER] = entry
    assert [key for key, _ in canary.check_dq_freshness(payload)[0]] == paged
    assert all(REGISTRY[key].kind is Kind.CONDITION for key in paged)
    assert CATCHUP_CHECKS["landing_values_check"][:2] == (lv.LAYER, 26 * 3600)
