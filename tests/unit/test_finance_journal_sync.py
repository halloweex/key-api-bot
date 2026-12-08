"""The finance journal import's logic (`core/finance_journal.py`, revision
0047), over a fake cabinet (`tests/helpers/finance_journal_fakes.py`) and an
in-memory table. The SQL itself is `tests/integration/test_finance_journal_pg.py`'s.

Each test names the mutation it kills.
"""
from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from decimal import Decimal
from typing import Dict, List, Optional, Tuple

import pytest
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from core import finance_journal as fj
from core import keycrm_cabinet as kc
from tests.helpers.finance_journal_fakes import PAID, USER, FakeCabinet, entry, journal, session


# ─── Parsing what the cabinet serves ─────────────────────────────────────────

class TestParse:
    def test_an_entry_is_kept_as_served(self):
        p = fj.parse_row(entry(7, amount=1250.5), "global")
        assert (p.id, p.kind, p.is_expense, p.expense_type_id) == (7, "global", True, 7)
        assert p.amount == Decimal("1250.5") and p.source_currency == "UAH"
        assert p.actual_amount == Decimal("1250.5") and p.actual_currency == "UAH"
        assert p.payment_date == PAID and p.created_at == PAID + timedelta(hours=2)
        assert p.status == "paid" and p.user_id == 41 and p.destination_type is None
        assert p.description == "Оренда складу, листопад"

    def test_the_embedded_objects_stay_out_of_the_payload(self):
        """The user's name, and for an order the whole order with the
        client's phone. Kills: the row stored whole."""
        served = entry(7, destination={"client": {"phone": "+380000000000"}},
                       bill={"name": "Каса"}, related=[{"id": 8}])
        payload = json.loads(fj.parse_row(served, "global").payload)
        assert not set(fj.EMBEDDED) & set(payload)
        assert payload["id"] == 7 and payload["type"] == "Оренда"
        assert "+380000000000" not in fj.parse_row(served, "global").payload

    @pytest.mark.parametrize("served, kept", [
        (1250.5, Decimal("1250.5")), (1500, Decimal("1500")), (0.1, Decimal("0.1")),
        (2.675, Decimal("2.675")), ("12.30", Decimal("12.30")), (-40.2, Decimal("-40.2"))])
    def test_an_amount_never_passes_through_a_binary_float(self, served, kept):
        """`Decimal(0.1)` is 0.1000000000000000055…; the writer must get what
        KeyCRM wrote. Kills: `Decimal(value)` on the float."""
        p = fj.parse_row(entry(1, amount=served), "global")
        assert p.amount == kept and str(p.amount) == str(kept)

    @pytest.mark.parametrize("field, value", [
        ("id", None), ("id", 0), ("id", "12"), ("id", True), ("id", 2**31),
        ("is_expense", None), ("is_expense", "yes"),
        ("amount", None), ("amount", "abc"), ("amount", float("inf")), ("amount", True),
        ("amount", 1e12), ("actual_amount", "x"),
        ("source_currency", "uah"), ("source_currency", None), ("actual_currency", "eur"),
        ("status", ""), ("status", None), ("status", "x" * 41),
        ("payment_date", None), ("payment_date", "yesterday"), ("created_at", ""),
        ("updated_at", 5),
        ("expense_type_id", "7"), ("expense_type_id", True), ("expense_type_id", -1),
        ("gateway_transaction_id", 2**31),
        ("description", {"x": 1}), ("destination_type", "x" * 101)])
    def test_an_entry_that_cannot_be_kept_is_refused_by_name(self, field, value):
        """Kills: an entry with no id or a mangled amount written, or a
        refusal that does not say which entry and field."""
        with pytest.raises(fj.JournalRefused) as caught:
            fj.parse_row(entry(42, **{field: value}), "global")
        assert caught.value.field == field
        assert caught.value.payment_id == (42 if field != "id" else value)

    def test_a_user_id_that_is_not_an_id_is_refused_by_its_path(self):
        with pytest.raises(fj.JournalRefused) as caught:
            fj.parse_row(entry(42, user={"id": "41"}), "global")
        assert caught.value.field == "user.id" and caught.value.payment_id == 42

    def test_a_nul_is_dropped_from_the_text_and_the_payload(self):
        """Neither TEXT nor JSONB holds U+0000. Kills: one such entry
        failing every night."""
        p = fj.parse_row(entry(1, description="a\x00b", type="x\x00y"), "global")
        assert p.description == "ab" and "\\u0000" not in p.payload
        assert json.loads(p.payload)["type"] == "xy"

    def test_absent_optional_fields_are_kept_absent(self):
        p = fj.parse_row(entry(1, actual_amount=None, actual_currency=None, updated_at=None,
                               expense_type_id=None, user=None, description=None), "global")
        assert (p.actual_amount, p.actual_currency, p.updated_at, p.expense_type_id,
                p.user_id, p.description) == (None,) * 6

    @pytest.mark.parametrize("kind", ["payments", "expenses", ""])
    def test_only_the_kinds_kept_here_are_parsed(self, kind):
        """The order payments embed the client. Kills: a caller landing them
        through this parser."""
        with pytest.raises(ValueError, match="not a journal kind"):
            fj.parse_row(entry(1), kind)


# ─── The in-memory table ─────────────────────────────────────────────────────

class _Table:
    """`write_page`, `prune`, `held_counts`, `_pool` and `stamp`, in memory."""

    def __init__(self) -> None:
        self.rows: Dict[int, fj.Payment] = {}
        self.stamps: List[Tuple[Optional[str], int]] = []
        self.pruned: List[Tuple[str, List[int]]] = []

    def install(self, monkeypatch) -> "_Table":
        async def write_page(_pool, payments):
            for p in payments:
                self.rows[p.id] = p
            return len({p.id for p in payments})

        async def prune(_pool, kind, ids, *, limit=None):
            keep = set(ids)
            gone = [i for i, p in self.rows.items() if p.kind == kind and i not in keep]
            if limit is not None and len(gone) > limit:
                raise fj.JournalShrank(f"{kind}: {len(gone)} entries no longer listed, "
                                       f"more than the {limit} a night may delete")
            self.pruned.append((kind, sorted(keep)))
            for i in gone:
                del self.rows[i]
            return len(gone)

        async def held_counts(_pool):
            out: Dict[str, int] = {}
            for p in self.rows.values():
                out[p.kind] = out.get(p.kind, 0) + 1
            return out

        async def pool():
            return object()

        async def stamp(_pool, failure, rows):
            self.stamps.append((fj.describe(failure) if failure else None, rows))

        monkeypatch.setattr(fj, "write_page", write_page)
        monkeypatch.setattr(fj, "prune", prune)
        monkeypatch.setattr(fj, "held_counts", held_counts)
        monkeypatch.setattr(fj, "_pool", pool)
        monkeypatch.setattr(fj, "stamp", stamp)
        monkeypatch.setenv("KS_PG_DSN", "postgresql://fake")
        return self


def _run(fake: FakeCabinet, *, sleep=None, **kw):
    return asyncio.run(fj.run_sync(session=session(fake, sleep=sleep), **kw))


class TestTheRun:
    def test_a_run_lands_every_kind_and_stamps_the_rows_held(self, monkeypatch):
        table = _Table().install(monkeypatch)
        result = _run(FakeCabinet(journal()))
        assert "error" not in result and len(table.rows) == 123
        assert table.stamps == [(None, 123)]
        assert result["kinds"]["global"] == {"total": 120, "read": 120, "whole": True, "pruned": 0}
        assert result["kinds"]["transfer"] == {"total": None, "read": 0, "whole": False, "pruned": 0}
        assert result["held"] == {"global": 120, "source": 2, "balance_adjustment": 1}

    def test_it_asks_only_the_kept_kinds_in_the_cabinet_s_own_form(self, monkeypatch):
        """Kills: the order payments asked for (each embeds the client), the
        scalar filter or the cabinet's order dropped (both a 500), or a page
        size the cabinet does not serve."""
        _Table().install(monkeypatch)
        fake = FakeCabinet(journal())
        _run(fake)
        asked = [r for r in fake.calls if r.url.path == fj.PATH]
        assert {tuple(r.url.params.get_list(fj.KIND_FILTER)) for r in asked} == {
            (kind,) for kind in fj.KINDS}
        assert all(r.url.params["orderBy"] == "payment_date"
                   and r.url.params["direction"] == "desc"
                   and r.url.params["per_page"] == "50" for r in asked)
        assert len(asked) == 3 + 1 + 1 + 1

    def test_it_logs_in_once_and_out_at_the_end(self, monkeypatch):
        """Kills: a session per kind, or one left open in KeyCRM."""
        _Table().install(monkeypatch)
        fake = FakeCabinet(journal())
        _run(fake)
        paths = [r.url.path for r in fake.calls]
        assert paths[0] == "/auth/login" and paths[-1] == "/auth/logout"
        assert paths.count("/auth/login") == 1

    def test_requests_are_paced_and_the_first_waits_for_nothing(self, monkeypatch):
        """The pace of a person paging the journal. Kills: a burst."""
        _Table().install(monkeypatch)
        fake = FakeCabinet(journal())
        waits: List[float] = []

        async def sleep(seconds: float) -> None:
            waits.append(seconds)

        _run(fake, sleep=sleep)
        assert waits == [kc.PAUSE_S] * (len(fake.calls) - 1)

    def test_an_entry_keycrm_no_longer_lists_is_deleted_from_its_kind_only(self, monkeypatch):
        """Kills: a deleted expense counted forever, or a prune across kinds."""
        table = _Table().install(monkeypatch)
        rows = journal()
        fake = FakeCabinet(rows)
        _run(fake)
        gone = rows["global"].pop(5)
        result = _run(fake)
        assert gone["id"] not in table.rows and len(table.rows) == 122
        assert result["kinds"]["global"]["pruned"] == 1
        assert {kind for kind, _ in table.pruned} == {"global", "source", "balance_adjustment"}

    def test_an_edited_entry_is_rewritten(self, monkeypatch):
        """Entries are edited and cancelled after the fact. Kills: an insert
        that keeps the first version."""
        table = _Table().install(monkeypatch)
        rows = journal()
        fake = FakeCabinet(rows)
        _run(fake)
        rows["global"][3]["status"] = "canceled"
        _run(fake)
        assert table.rows[rows["global"][3]["id"]].status == "canceled"

    def test_a_kind_keycrm_answers_empty_deletes_nothing_and_fails_nothing(self, monkeypatch):
        """An answer of none is not evidence that anything went. Kills: every
        held entry of a kind deleted on an empty answer."""
        table = _Table().install(monkeypatch)
        rows = journal(n_transfer=2)
        fake = FakeCabinet(rows)
        _run(fake)
        rows["transfer"].clear()
        result = _run(fake)
        assert sum(p.kind == "transfer" for p in table.rows.values()) == 2
        assert "error" not in result and table.stamps[-1][0] is None

    def test_a_listing_that_moved_while_read_deletes_nothing_and_fails(self, monkeypatch):
        """An entry added between the first page and the last shifts every
        page after it. Kills: a prune on a listing that moved."""
        table = _Table().install(monkeypatch)
        rows = journal()
        fake = FakeCabinet(rows)
        _run(fake)
        stale = rows["global"].pop(0)

        def add_one(n: int) -> None:
            if n == 2:
                rows["global"].append(entry(9999, paid=PAID + timedelta(days=1)))

        fake.journal_requests = 0
        fake.on_journal = add_one
        result = _run(fake)
        assert stale["id"] in table.rows
        assert result["kinds"]["global"]["whole"] is False
        assert result["error"] == ("JournalIncomplete: global read 119 of 120 "
                                   "(first page said 119)")
        assert table.stamps[-1][0] == result["error"]

    def test_a_total_that_does_not_add_up_deletes_nothing(self, monkeypatch):
        """A total counting what the list does not serve. Kills: a prune
        trusting the pages alone."""
        table = _Table().install(monkeypatch)
        rows = journal()
        fake = FakeCabinet(rows)
        _run(fake)
        stale = rows["global"].pop(0)
        fake.total_bias["global"] = 1
        result = _run(fake)
        assert stale["id"] in table.rows and result["error"].startswith("JournalIncomplete: global")

    def test_a_night_that_would_delete_too_much_deletes_nothing_and_fails(self, monkeypatch):
        """The robot's rights narrowed in KeyCRM list fewer entries that add
        up just as well. Kills: a prune with no ceiling, or one kind's
        refusal stopping the others."""
        table = _Table().install(monkeypatch)
        rows = journal()
        fake = FakeCabinet(rows)
        _run(fake)
        del rows["global"][:30]
        rows["source"].pop()
        result = _run(fake)
        assert sum(p.kind == "global" for p in table.rows.values()) == 120
        assert sum(p.kind == "source" for p in table.rows.values()) == 1
        assert result["error"] == ("JournalShrank: global: 30 entries no longer listed, "
                                   "more than the 20 a night may delete")
        assert table.stamps[-1][0] == result["error"]

    @pytest.mark.parametrize("listed, limit", [
        (0, 20), (90, 20), (400, 20), (401, 20), (420, 21), (5400, 270)])
    def test_the_prune_ceiling_is_a_share_with_a_floor(self, listed, limit):
        assert fj.prune_limit(listed) == limit

    def test_a_run_cut_short_deletes_nothing_and_names_every_kind_it_missed(self, monkeypatch):
        """Kills: a kind the budget never reached read as an empty one."""
        table = _Table().install(monkeypatch)
        rows = journal()
        fake = FakeCabinet(rows)
        _run(fake)
        stale = rows["global"].pop(0)
        result = _run(fake, max_pages=2)
        assert stale["id"] in table.rows
        assert "global read 100 of 119 (first page said 119, not to its end)" in result["error"]
        for kind in ("source", "balance_adjustment", "transfer"):
            assert f"{kind} not read, the run's 2 requests spent" in result["error"]

    def test_a_refused_entry_fails_the_run_by_name_keeps_what_was_read_and_logs_out(self, monkeypatch):
        table = _Table().install(monkeypatch)
        rows = journal()
        rows["global"][60]["source_currency"] = "hryvnia"
        fake = FakeCabinet(rows)
        result = _run(fake)
        assert result["error"].startswith("JournalRefused: journal entry 1060: source_currency")
        assert len(table.rows) == 50 and table.stamps == [(result["error"], 50)]
        assert fake.calls[-1].url.path == "/auth/logout"

    def test_a_refused_login_is_a_stamped_auth_error_naming_nobody(self, monkeypatch):
        """KeyCRM's refusal echoes the login. Kills: the user in the stamp,
        or a write before the session."""
        table = _Table().install(monkeypatch)
        result = _run(FakeCabinet(journal(), login_status=400))
        assert result["error"] == "CabinetAuthError: login refused: HTTP 400"
        assert USER not in result["error"]
        assert not table.rows and table.stamps == [(result["error"], 0)]

    def test_it_stands_down_without_the_robot_or_postgres(self, monkeypatch):
        monkeypatch.delenv(kc.USERNAME_ENV, raising=False)
        monkeypatch.setenv(kc.PASSWORD_ENV, "x")
        monkeypatch.setenv("KS_PG_DSN", "postgresql://fake")
        assert "skipped" in asyncio.run(fj.run_sync()) and fj.configured() is False
        monkeypatch.setenv(kc.USERNAME_ENV, "u")
        monkeypatch.delenv("KS_PG_DSN")
        assert "skipped" in asyncio.run(fj.run_sync()) and fj.configured() is False

    def test_the_error_class_is_read_back_from_a_stamp(self):
        assert fj.error_class("CabinetAuthError: login refused: HTTP 400") == "CabinetAuthError"
        assert fj.error_class(None) is None and fj.error_class("no class here") is None


# ─── When it fires ───────────────────────────────────────────────────────────

def _registered():
    from core.scheduler import BackgroundScheduler, SCHEDULER_TIMEZONE

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    return scheduler


class TestTheSchedule:
    def test_the_registered_job_runs_the_import(self, monkeypatch):
        """Kills: the job left unregistered, or wired to another body."""
        async def fake(**_kwargs):
            return {"rows": 3}

        monkeypatch.setattr(fj, "run_sync", fake)
        job = _registered()._scheduler.get_job(fj.JOB_ID)
        assert job is not None
        assert job.func.__wrapped__.__name__ == "_run_finance_journal_sync"
        assert asyncio.run(job.func()) == {"rows": 3}

    def test_it_fires_once_a_night_at_02_20(self):
        """Not 02:40, the GA4 capture's minute. Kills: an hourly trigger, or
        a minute moved without the docstring."""
        job = _registered()._scheduler.get_job(fj.JOB_ID)
        fields = {f.name: str(f) for f in job.trigger.fields}
        assert (fields["hour"], fields["minute"], fields["day"], fields["day_of_week"]) == (
            "2", "20", "*", "*")
        assert (fj.RUN_AT.hour, fj.RUN_AT.minute) == (2, 20)
