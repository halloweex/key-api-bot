"""The goods movements import's logic (`core/goods_movements.py`, revision
0048), over a fake cabinet (`tests/helpers/goods_movements_fakes.py`) and
in-memory tables. The SQL itself is `tests/integration/test_goods_movements_pg.py`'s.

Each test names the mutation it kills.
"""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

import httpx
import pytest
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from core import goods_movements as gm
from core import keycrm_cabinet as kc
from tests.helpers.goods_movements_fakes import (
    MADE, USER, FakeCabinet, movement, position, session, stock)

SALES = set(range(64, 70))  # stock()'s five sales and one cancelled sale


# ─── Parsing what the cabinet serves ─────────────────────────────────────────

def _edit(**over: Any) -> Dict[str, Any]:
    return movement(7, "edit", lines=[position(7001, 7, quantity=4)],
                    **{"comment": "Прихід від Тест", **over})


class TestParseAMovement:
    def test_a_movement_is_kept_as_served(self):
        m = gm.parse_movement(movement(7, "transfer", target_id=2, lines=[
            position(7001, 7, warehouse_id=1, quantity=-3),
            position(7002, 7, warehouse_id=2, quantity=3)]), "transfer")
        assert (m.id, m.event, m.user_id, m.destination_type, m.destination_id, m.target_id) == (
            7, "transfer", 41, "warehouse", 1, 2)
        assert m.created_at == MADE and m.positions == 2 and m.comment is None

    def test_the_cabinet_s_time_without_a_zone_is_utc(self):
        """Measured 2026-12-11: read as Kyiv time, no sale met its order.
        Kills: the naive time taken in the container's zone."""
        m = gm.parse_movement(_edit(created_at="2026-12-10 22:30:00"), "edit")
        assert m.created_at == datetime(2026, 12, 10, 22, 30, tzinfo=timezone.utc)
        zoned = gm.parse_movement(_edit(created_at="2026-12-10T22:30:00+02:00"), "edit")
        assert zoned.created_at == datetime(2026, 12, 10, 20, 30, tzinfo=timezone.utc)

    def test_the_user_and_the_destination_stay_out_of_the_payload(self):
        """The user's name and email, a sale's client with the phone. Kills:
        the row stored whole."""
        served = _edit(destination={"id": 1, "full_name": "Клієнт", "phone": "+380000000000"})
        m = gm.parse_movement(served, "edit")
        payload = json.loads(m.payload)
        assert not set(gm.EMBEDDED) & set(payload)
        assert payload["id"] == 7 and payload["inventories"][0]["positions"] == 1
        assert "+380000000000" not in m.payload and USER not in m.payload

    def test_the_positions_add_up_over_the_warehouses_and_none_is_zero(self):
        two = movement(7, "transfer", lines=[position(1, 7, warehouse_id=1, quantity=-1),
                                             position(2, 7, warehouse_id=2, quantity=1),
                                             position(3, 7, warehouse_id=2, quantity=1)])
        assert gm.parse_movement(two, "transfer").positions == 3
        assert gm.parse_movement(movement(8, "edit", lines=[]), "edit").positions == 0

    def test_a_row_of_another_kind_is_refused(self):
        """The cabinet ignoring the filter would list every sale. Kills: the
        row's own kind trusted, or the filter's taken without a look."""
        with pytest.raises(gm.MovementRefused) as caught:
            gm.parse_movement(movement(9, "sold"), "edit")
        assert (caught.value.movement_id, caught.value.field) == (9, "event")

    @pytest.mark.parametrize("field, value", [
        ("id", None), ("id", 0), ("id", "12"), ("id", True), ("id", 2**31),
        ("created_at", None), ("created_at", ""), ("created_at", "yesterday"), ("created_at", 5),
        ("inventories", None), ("inventories", "x"), ("inventories", [1]),
        ("user_id", "41"), ("user_id", -1), ("user_id", True), ("destination_id", 2**31),
        ("target_id", "2"), ("destination_type", "x" * 101), ("destination_type", {}),
        ("comment", {"x": 1})])
    def test_a_movement_that_cannot_be_kept_is_refused_by_name(self, field, value):
        """Kills: a movement with no id or a mangled time written, or a
        refusal that does not say which movement and field."""
        with pytest.raises(gm.MovementRefused) as caught:
            gm.parse_movement(_edit(**{field: value}), "edit")
        assert caught.value.field == field
        assert caught.value.movement_id == (7 if field != "id" else value)

    @pytest.mark.parametrize("count", [-1, "2", True, None, 1.5])
    def test_a_warehouse_s_positions_that_are_not_a_count_are_refused(self, count):
        served = _edit()
        served["inventories"][0]["positions"] = count
        with pytest.raises(gm.MovementRefused) as caught:
            gm.parse_movement(served, "edit")
        assert caught.value.field == "inventories.positions"

    def test_only_the_kinds_kept_here_are_parsed(self):
        """Kills: a sale parsed and landed."""
        for event in gm.SALE_EVENTS + ("write_off",):
            with pytest.raises(ValueError):
                gm.parse_movement(movement(1, event), event)

    def test_a_nul_is_dropped_from_the_text_and_the_payload(self):
        m = gm.parse_movement(_edit(comment="при\x00хід"), "edit")
        assert m.comment == "прихід" and "\\u0000" not in m.payload


class TestParseAPosition:
    def test_a_position_is_kept_as_served(self):
        line = gm.parse_line(position(7001, 7, offer_id=702, warehouse_id=3, quantity=-4,
                                      quantity_before=10, price=99.9, purchased_price=61.25,
                                      in_fact=6), 7)
        assert (line.id, line.movement_id, line.offer_id, line.warehouse_id) == (7001, 7, 702, 3)
        assert (line.quantity, line.quantity_before, line.in_fact) == (-4, 10, 6)
        assert line.price == Decimal("99.9") and line.purchased_price == Decimal("61.25")
        assert line.currency_code == "UAH" and line.created_at == MADE

    @pytest.mark.parametrize("served, kept", [
        (120.5, Decimal("120.5")), (1500, Decimal("1500")), (0.1, Decimal("0.1")),
        (2.675, Decimal("2.675")), ("12.30", Decimal("12.30")), (0, Decimal("0"))])
    def test_a_price_never_passes_through_a_binary_float(self, served, kept):
        """Kills: `Decimal(value)` on the float."""
        line = gm.parse_line(position(1, 7, price=served, purchased_price=served), 7)
        assert line.price == kept and str(line.purchased_price) == str(kept)

    def test_an_edit_s_position_carries_no_currency_and_absent_prices_stay_absent(self):
        line = gm.parse_line(position(1, 7, currency_code=None, price=None,
                                      purchased_price=None), 7)
        assert line.currency_code is None and line.price is None and line.purchased_price is None

    def test_a_whole_quantity_written_as_a_float_is_a_whole_quantity(self):
        line = gm.parse_line(position(1, 7, quantity=3.0, quantity_before="2", in_fact=5), 7)
        assert (line.quantity, line.quantity_before, line.in_fact) == (3, 2, 5)

    def test_the_offer_its_product_and_the_pictures_stay_out_of_the_payload(self):
        """The offer's current state is `bronze.offers`'; the pictures are
        noise. Kills: the position stored whole."""
        line = gm.parse_line(position(1, 7), 7)
        payload = json.loads(line.payload)
        assert not set(gm.LINE_EMBEDDED) & set(payload)
        assert payload["name"] == "Крем для обличчя тестовий" and payload["quantity"] == 5

    @pytest.mark.parametrize("field, value", [
        ("id", None), ("id", 0), ("id", "1"), ("movement_id", 8), ("movement_id", None),
        ("offer_id", None), ("offer_id", 0), ("warehouse_id", None), ("warehouse_id", "1"),
        ("quantity", 1.5), ("quantity", "x"), ("quantity", None), ("quantity", True),
        ("quantity", 2**31), ("quantity_before", None), ("in_fact", "2.5"),
        ("price", "abc"), ("price", float("inf")), ("price", 1e12), ("price", True),
        ("purchased_price", {"x": 1}), ("currency_code", "uah"), ("created_at", None),
        ("created_at", "soon")])
    def test_a_position_that_cannot_be_kept_is_refused_by_name(self, field, value):
        """Kills: a position written under another movement, or a refusal
        that does not name the movement, the position and the field."""
        served = position(7001, 7)
        served[field] = value
        with pytest.raises(gm.MovementRefused) as caught:
            gm.parse_line(served, 7)
        assert (caught.value.movement_id, caught.value.field) == (7, field)
        assert caught.value.position == (7001 if field != "id" else value)


# ─── The in-memory tables ────────────────────────────────────────────────────

class _Tables:
    """`write_movements`, `write_lines`, `refuse_lines`, `owed`,
    `held_counts`, `_pool` and `stamp`, in memory, as the SQL does them."""

    def __init__(self) -> None:
        self.movements: Dict[int, Dict[str, Any]] = {}
        self.lines: Dict[int, gm.Line] = {}
        self.stamps: List[Tuple[Optional[str], int]] = []

    def install(self, monkeypatch) -> "_Tables":
        async def write_movements(_pool, movements, seen_at):
            rows = {m.id: m for m in movements}
            for m in rows.values():
                held = self.movements.get(m.id)
                if held is None:
                    self.movements[m.id] = {"m": m, "first": seen_at, "seen": seen_at,
                                            "fetched": None, "error": None}
                    continue
                changed = json.loads(held["m"].payload) != json.loads(m.payload)
                held.update(m=m, seen=seen_at)
                if changed:
                    held.update(fetched=None, error=None)
            return len(rows)

        async def write_lines(_pool, movement_id, lines):
            rows = {line.id: line for line in lines}
            for gone in [i for i, line in self.lines.items()
                         if line.movement_id == movement_id and i not in rows]:
                del self.lines[gone]
            self.lines.update(rows)
            self.movements[movement_id].update(fetched=datetime.now(timezone.utc), error=None)
            return len(rows)

        async def refuse_lines(_pool, movement_id, reason):
            self.movements[movement_id]["error"] = reason

        async def owed(_pool, seen_at, below, limit):
            ids = sorted((i for i, r in self.movements.items()
                          if r["fetched"] is None and r["seen"] >= seen_at and i < below),
                         reverse=True)[:limit]
            return [(i, self.movements[i]["m"].positions) for i in ids]

        async def held_counts(_pool, seen_at):
            out: Dict[str, Any] = {"movements": {}, "owed": 0, "refused": 0, "unlisted": {},
                                   "lines": len(self.lines)}
            for r in self.movements.values():
                event = r["m"].event
                out["movements"][event] = out["movements"].get(event, 0) + 1
                out["owed"] += r["fetched"] is None
                out["refused"] += r["error"] is not None
                if r["seen"] < seen_at:
                    out["unlisted"][event] = out["unlisted"].get(event, 0) + 1
            return out

        async def pool():
            return object()

        async def stamp(_pool, failure, rows):
            self.stamps.append((gm.describe(failure) if failure else None, rows))

        for name, fake in (("write_movements", write_movements), ("write_lines", write_lines),
                           ("refuse_lines", refuse_lines), ("owed", owed),
                           ("held_counts", held_counts), ("_pool", pool), ("stamp", stamp)):
            monkeypatch.setattr(gm, name, fake)
        monkeypatch.setenv("KS_PG_DSN", "postgresql://fake")
        return self

    def lines_of(self, movement_id: int) -> List[gm.Line]:
        return sorted((x for x in self.lines.values() if x.movement_id == movement_id),
                      key=lambda x: x.id)

    def fetched(self) -> set:
        return {i for i, r in self.movements.items() if r["fetched"] is not None}


def _run(fake: FakeCabinet, *, sleep=None, **kw):
    return asyncio.run(gm.run_sync(session=session(fake, sleep=sleep), **kw))


class TestTheRun:
    def test_a_run_lands_every_kept_kind_with_its_positions_and_stamps_the_rows(self, monkeypatch):
        tables = _Tables().install(monkeypatch)
        result = _run(FakeCabinet(stock()))
        assert "error" not in result, result.get("error")
        assert len(tables.movements) == 63 and not set(tables.movements) & SALES
        assert len(tables.lines) == 60 + 2 * 3 + 60 and tables.fetched() == set(range(1, 64))
        assert tables.stamps == [(None, 63)]
        assert result["events"]["edit"] == {"total": 60, "read": 60, "whole": True}
        assert result["events"]["income"] == {"total": None, "read": 0, "whole": False}
        assert result["lines"] == {"movements": 63, "lines": 126, "refused": 0}
        assert result["unknown_events"] == 0 and result["held"]["owed"] == 0
        assert result["held"]["movements"] == {"edit": 60, "receipt": 2, "transfer": 1}

    def test_a_transfer_lands_both_warehouses_and_a_signed_quantity(self, monkeypatch):
        tables = _Tables().install(monkeypatch)
        _run(FakeCabinet(stock()))
        transfer = tables.lines_of(63)
        assert {x.warehouse_id for x in transfer} == {1, 2}
        assert sum(x.quantity for x in transfer) == 0 and min(x.quantity for x in transfer) == -3

    def test_it_asks_the_kept_kinds_in_the_cabinet_s_own_form_and_never_a_sale_s_positions(
            self, monkeypatch):
        """Kills: the list form of the filter (it lists every kind), a sort
        or an `orderBy` (ignored, or a 500), a page size the cabinet does not
        serve, or a sale's positions asked for."""
        _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        _run(fake)
        listed = fake.asked(gm.PATH)
        filtered = [r.url.params.get(gm.EVENT_FILTER) for r in listed]
        assert filtered.count(None) == 1
        assert {f for f in filtered if f} == set(gm.EVENTS) | set(gm.SALE_EVENTS)
        assert all("filters[event][]" not in r.url.params and "sort" not in r.url.params
                   and "orderBy" not in r.url.params for r in fake.calls)
        pages = [r for r in listed if r.url.params.get(gm.EVENT_FILTER) in gm.EVENTS]
        assert all(r.url.params["per_page"] == "50" for r in pages)
        assert not fake.asked_lines() & SALES and fake.asked_lines() == set(range(1, 64))

    def test_it_logs_in_once_and_out_at_the_end_and_paces_every_request(self, monkeypatch):
        """The pace of a person. Kills: a session per kind, one left open in
        KeyCRM, or a burst."""
        _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        waits: List[float] = []

        async def sleep(seconds: float) -> None:
            waits.append(seconds)

        _run(fake, sleep=sleep)
        paths = [r.url.path for r in fake.calls]
        assert paths[0] == "/auth/login" and paths[-1] == "/auth/logout"
        assert paths.count("/auth/login") == 1
        assert waits == [kc.PAUSE_S] * (len(fake.calls) - 1)

    def test_a_movement_holding_no_positions_is_read_without_a_request(self, monkeypatch):
        """Kills: a request per empty edit, or one left owed forever."""
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock(empty_edits=3))
        result = _run(fake)
        assert "error" not in result and not fake.asked_lines() & {1, 2, 3}
        assert {1, 2, 3} <= tables.fetched() and not tables.lines_of(1)

    def test_the_positions_go_newest_first_within_the_requests_and_resume(self, monkeypatch):
        """2 400 requests a night take the history in three. Kills: the
        oldest first (December 2023 before this week), a movement started
        that the budget cannot finish, a short night called a failure, or a
        second night reading the first's again."""
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        # login 1, the counts 3, the kinds 9; then ten requests for positions
        result = _run(fake, max_requests=23)
        assert "error" not in result and tables.stamps == [(None, 63)]
        assert result["lines"]["stopped"] == "the run's requests spent"
        assert tables.fetched() == set(range(55, 64)) and result["held"]["owed"] == 54
        second = FakeCabinet(fake.store)
        assert "error" not in _run(second)
        assert second.asked_lines() == set(range(1, 55)) and tables.fetched() == set(range(1, 64))

    def test_out_of_time_it_stops_starting_movements_and_fails_nothing(self, monkeypatch):
        tables = _Tables().install(monkeypatch)
        result = _run(FakeCabinet(stock()), max_seconds=0)
        assert "error" not in result and result["lines"]["stopped"] == "the run's time spent"
        assert not tables.fetched() and len(tables.movements) == 63

    def test_an_edited_document_owes_its_positions_and_loses_the_gone_ones(self, monkeypatch):
        """A receipt can be edited after it is made. Kills: positions read
        once forever, a removed position kept, or every movement re-read."""
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        _run(fake)
        store = fake.store
        store.lines[61].append(position(61004, 61, offer_id=799, quantity=2, price=100))
        store.relist(61)
        store.lines[62] = store.lines[62][:2]
        store.relist(62)
        again = FakeCabinet(store)
        assert "error" not in _run(again)
        assert again.asked_lines() == {61, 62}
        assert [x.id for x in tables.lines_of(61)] == [61001, 61002, 61003, 61004]
        assert [x.id for x in tables.lines_of(62)] == [62001, 62002]

    def test_a_movement_keycrm_stops_listing_keeps_its_row_and_positions(self, monkeypatch):
        """The stock history is kept here even where KeyCRM loses it. Kills:
        a prune, as the payment journal's."""
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        _run(fake)
        del fake.store.rows[5]
        result = _run(FakeCabinet(fake.store))
        assert "error" not in result and 5 in tables.movements and tables.lines_of(5)
        assert result["held"]["unlisted"] == {"edit": 1}

    def test_a_kind_keycrm_adds_fails_the_run_and_keeps_the_rest(self, monkeypatch):
        """The cabinet answers a kind it does not know with nothing, so the
        counts are the only way to see one. Kills: the counts left out, or a
        new kind that silently never lands."""
        tables = _Tables().install(monkeypatch)
        store = stock()
        store.rows[100] = movement(100, "write_off")
        result = _run(FakeCabinet(store))
        assert result["error"].startswith("MovementsIncomplete: 1 movements of a kind not kept")
        assert result["unknown_events"] == 1 and len(tables.movements) == 63
        assert tables.fetched() == set(range(1, 64))

    def test_a_listing_that_moved_while_read_fails_and_the_next_night_reads_it(self, monkeypatch):
        """A movement made between two pages. Kills: a moving list read as
        whole."""
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())

        def grow(path: str, n: int) -> None:
            if n == 5:  # the edits' second page: the counts, then page one
                fake.store.add(70, "edit")

        fake.on_request = grow
        result = _run(fake)
        assert result["error"].startswith("MovementsIncomplete: edit read 61 of 61 "
                                          "(first page said 60)")
        assert 70 in tables.movements
        assert "error" not in _run(FakeCabinet(fake.store))

    def test_a_total_that_does_not_add_up_fails(self, monkeypatch):
        _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        fake.total_bias["receipt"] = 1
        assert "receipt read 2 of 3" in _run(fake)["error"]

    def test_positions_that_do_not_add_up_mark_their_movement_and_the_others_land(
            self, monkeypatch):
        """Kills: a short reading written as the movement's positions, the
        rest of the night lost to one movement, or a refusal left after the
        positions came back."""
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        fake.store.lines[61] = fake.store.lines[61][:2]
        result = _run(fake)
        assert result["error"].startswith("MovementsIncomplete: positions refused for 1 movements: "
                                          "LinesShort: movement 61: 2 positions read of 3")
        assert tables.movements[61]["error"].startswith("LinesShort") and not tables.lines_of(61)
        assert tables.fetched() == set(range(1, 64)) - {61}
        fake.store.lines[61].append(position(61003, 61, offer_id=702, quantity=7, price=100))
        assert "error" not in _run(FakeCabinet(fake.store))
        assert tables.movements[61]["error"] is None and len(tables.lines_of(61)) == 3

    def test_a_position_that_cannot_be_kept_names_movement_position_and_field(self, monkeypatch):
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        fake.store.lines[62][0]["quantity"] = 1.5
        result = _run(fake)
        assert "MovementRefused: movement 62 position 62001: quantity is float '1.5'" in (
            result["error"])
        assert 62 not in tables.fetched() and 61 in tables.fetched()

    def test_a_movement_the_cabinet_will_not_serve_is_marked_and_the_night_goes_on(
            self, monkeypatch):
        """A 404 for one movement. Kills: one movement's answer ending the night."""
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        fake.line_status[61] = 404
        result = _run(fake)
        assert "CabinetError: GET /stocks/inventories/61: HTTP 404" in result["error"]
        assert tables.fetched() == set(range(1, 64)) - {61}

    def test_a_cabinet_that_is_down_ends_the_night(self, monkeypatch):
        """Retried, then given up: nothing more is asked. Kills: hundreds of
        movements marked refused for an outage."""
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        fake.line_status[61] = 503
        result = _run(fake)
        assert result["error"].startswith("CabinetUnavailable: GET /stocks/inventories/61: HTTP 503")
        assert tables.fetched() == {63, 62} and tables.movements[61]["error"] is None
        assert tables.stamps[-1][0].startswith("CabinetUnavailable")

    def test_a_row_of_another_kind_fails_the_run_by_name_and_keeps_what_was_read(
            self, monkeypatch):
        """The filter ignored for one kind lists every sale. Kills: the sales
        landed as that kind."""
        tables = _Tables().install(monkeypatch)
        fake = FakeCabinet(stock())
        handler = fake.handler

        def ignoring(request: httpx.Request) -> httpx.Response:
            if request.url.params.get(gm.EVENT_FILTER) == "imported":
                request = httpx.Request("GET", request.url.copy_remove_param(gm.EVENT_FILTER),
                                        headers=request.headers)
            return handler(request)

        fake.handler = ignoring  # type: ignore[method-assign]
        result = _run(fake)
        assert result["error"].startswith("MovementRefused: movement 1: event is str 'edit'")
        assert {m["m"].event for m in tables.movements.values()} == {"edit", "receipt"}
        assert not tables.fetched()

    def test_a_refused_login_is_a_stamped_auth_error_naming_nobody(self, monkeypatch):
        tables = _Tables().install(monkeypatch)
        result = _run(FakeCabinet(stock(), login_status=400))
        assert result["error"] == "CabinetAuthError: login refused: HTTP 400"
        assert USER not in result["error"] and tables.stamps[-1][0] == result["error"]

    def test_it_stands_down_without_the_robot_or_postgres(self, monkeypatch):
        monkeypatch.delenv("KEYCRM_ROBOT_USERNAME", raising=False)
        monkeypatch.delenv("KEYCRM_ROBOT_PASSWORD", raising=False)
        assert "skipped" in asyncio.run(gm.run_sync())
        monkeypatch.setenv("KEYCRM_ROBOT_USERNAME", USER)
        monkeypatch.setenv("KEYCRM_ROBOT_PASSWORD", "pw")
        monkeypatch.delenv("KS_PG_DSN", raising=False)
        assert asyncio.run(gm.run_sync()) == {"skipped": "KS_PG_DSN is not set"}

    def test_the_error_class_is_read_back_from_a_stamp(self):
        assert gm.error_class("MovementsIncomplete: edit read 3 of 4") == "MovementsIncomplete"
        assert gm.error_class(None) is None and gm.error_class("no class here") is None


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
            return {"movements": 3}

        monkeypatch.setattr(gm, "run_sync", fake)
        job = _registered()._scheduler.get_job(gm.JOB_ID)
        assert job is not None
        assert job.func.__wrapped__.__name__ == "_run_goods_movements_sync"
        assert asyncio.run(job.func()) == {"movements": 3}

    def test_it_fires_once_a_night_at_02_50_after_the_journal(self):
        """Half an hour after the journal's six minutes: the robot never
        holds two sessions. Kills: an hourly trigger, or the two jobs moved
        together."""
        from core import finance_journal

        job = _registered()._scheduler.get_job(gm.JOB_ID)
        fields = {f.name: str(f) for f in job.trigger.fields}
        assert (fields["hour"], fields["minute"], fields["day"], fields["day_of_week"]) == (
            "2", "50", "*", "*")
        journal = datetime.combine(MADE.date(), finance_journal.RUN_AT)
        assert datetime.combine(MADE.date(), gm.RUN_AT) - journal >= timedelta(minutes=30)
