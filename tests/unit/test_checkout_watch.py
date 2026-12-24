"""The checkout watch (`core/checkout_watch.py`): who is told, one message per
incident, and every check but the probe, which has a file of its own
(`test_checkout_probe.py`). Every value is invented."""
from __future__ import annotations

import ast
import asyncio
import json
import re
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
import pytest

from core import checkout_watch as cw
from core import ga4

ROOT = Path(__file__).resolve().parents[2]
KYIV = ZoneInfo("Europe/Kyiv")


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    for name in ("KS_CHECKOUT_ALERT_RECIPIENTS", "KS_CHECKOUT_WATCH_CART",
                 "KS_CHECKOUT_WATCH_PROBE", "KS_CHECKOUT_WATCH_ORDERS",
                 "KS_CHECKOUT_CART_VIEWS", "KS_CHECKOUT_CART_MINUTES",
                 "KS_CHECKOUT_PROBE_FAILURES", "KS_CHECKOUT_ORDERS_GAP_MINUTES",
                 "KS_CHECKOUT_ORDERS_HOURS", "KS_CHECKOUT_BLIND_MINUTES",
                 "KS_CHECKOUT_WATCH_SCRIPT", "KS_CHECKOUT_SCRIPT_FAILURES",
                 "KS_CHECKOUT_WATCH_BEGIN", "KS_CHECKOUT_BEGIN_ADD_MINUTES",
                 "KS_CHECKOUT_BEGIN_MINUTES", "KS_CHECKOUT_BEGIN_HOURS",
                 "KS_CHECKOUT_WATCH_CHEKLY", "KS_CHECKOUT_CHEKLY_PEOPLE",
                 "KS_CHECKOUT_CHEKLY_SHARE", "KS_CHECKOUT_WATCH_WEEK",
                 "KS_CHECKOUT_WEEK_PEOPLE", "KS_CHECKOUT_WEEK_SHARE",
                 "KS_CHECKOUT_WATCH_ZERO_LINES"):
        monkeypatch.delenv(name, raising=False)
    cw.reset_state()
    yield
    cw.reset_state()


def _at(text: str) -> float:
    """A Kyiv wall time as epoch seconds."""
    return datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=KYIV).timestamp()


class Outbox:
    """Stands in for the transport: what would have been sent."""

    def __init__(self, delivered: int = 1) -> None:
        self.sent: list[str] = []
        self.delivered = delivered

    async def __call__(self, text: str) -> int:
        self.sent.append(text)
        return self.delivered


# ─── Who is told ────────────────────────────────────────────────────────────

class TestRecipients:
    def test_the_list_a_human_typed_and_nothing_else(self, monkeypatch):
        monkeypatch.setenv("ADMIN_USER_IDS", "111,222")
        monkeypatch.setenv("KS_CHECKOUT_ALERT_RECIPIENTS", " 333 ; 444,333, x1 ")
        assert cw.recipients() == [333, 444]

    def test_empty_by_default_is_nobody_never_the_admins(self, monkeypatch):
        monkeypatch.setenv("ADMIN_USER_IDS", "111,222")
        assert cw.recipients() == []

    @pytest.mark.asyncio
    async def test_a_send_goes_to_the_recipients_alone(self, monkeypatch):
        seen = []

        async def transport(text, parse_mode="HTML", *, chat_ids=None, **_):
            seen.append((text, parse_mode, list(chat_ids) if chat_ids is not None else None))
            return 1

        monkeypatch.setattr("core.telegram_alerts.send_admin_message_http", transport)
        monkeypatch.setenv("KS_CHECKOUT_ALERT_RECIPIENTS", "333")
        assert await cw._send("hello") == 1
        assert seen == [("hello", "HTML", [333])]

    @pytest.mark.asyncio
    async def test_with_nobody_listed_nothing_is_sent_at_all(self, monkeypatch):
        """Not `chat_ids=None`, which the transport reads as every admin."""
        async def transport(*_args, **_kwargs):
            raise AssertionError("nothing may be sent without a recipient")

        monkeypatch.setattr("core.telegram_alerts.send_admin_message_http", transport)
        assert await cw._send("hello") == 0


class TestTheOneSend:
    """The guard `tests/unit/test_alert_recipients.py` runs over the module,
    here in full: one `chat_ids=`, fed by `recipients()` alone, and no read of
    the admin list anywhere in the module."""

    def _tree(self) -> ast.Module:
        return ast.parse((ROOT / "core/checkout_watch.py").read_text())

    def test_one_send_and_its_audience_is_recipients(self):
        tree = self._tree()
        sends = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
                 and any(kw.arg == "chat_ids" for kw in node.keywords)]
        assert len(sends) == 1
        (fn,) = [f for f in ast.walk(tree) if isinstance(f, ast.AsyncFunctionDef)
                 and f.lineno <= sends[0].lineno <= (f.end_lineno or f.lineno)]
        assert fn.name == "_send"
        (value,) = [kw.value for kw in sends[0].keywords if kw.arg == "chat_ids"]
        assert isinstance(value, ast.Name) and value.id == "readers"
        binders = [n for n in ast.walk(fn) if isinstance(n, ast.Name)
                   and n.id == "readers" and isinstance(n.ctx, ast.Store)]
        assert len(binders) == 1
        (assign,) = [n for n in ast.walk(fn) if isinstance(n, ast.Assign)
                     and binders[0] in n.targets]
        assert isinstance(assign.value, ast.Call) and isinstance(assign.value.func, ast.Name)
        assert assign.value.func.id == "recipients"
        for call in ast.walk(fn):
            if isinstance(call, ast.Call):
                assert all(kw.arg is not None for kw in call.keywords), "a ** splat"

    def test_the_module_never_reads_the_admin_list(self):
        tree = self._tree()
        names = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
        names |= {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
        names |= {alias.name for node in ast.walk(tree)
                  if isinstance(node, ast.ImportFrom) for alias in node.names}
        assert "ADMIN_USER_IDS" not in names
        assert "send_admin_message" not in names and "raise_alert" not in names


# ─── One incident, one message ──────────────────────────────────────────────

def _fail(summary: str = "broken") -> cw.Verdict:
    return cw.Verdict(cw.FAIL, summary, ("detail",))


def _ok() -> cw.Verdict:
    return cw.Verdict(cw.OK, "fine")


class TestOneIncidentOneMessage:
    @pytest.mark.asyncio
    async def test_confirmed_once_announced_once_recovered_once(self):
        out = Outbox()
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.PROBE, _fail(), now=t, confirm_after=2, send=out)
        assert out.sent == []  # one failure is not yet an incident
        await cw.settle(cw.PROBE, _fail(), now=t + 600, confirm_after=2, send=out)
        await cw.settle(cw.PROBE, _fail(), now=t + 1200, confirm_after=2, send=out)
        assert len(out.sent) == 1 and out.sent[0].startswith("🛒 Checkout: broken")
        assert out.sent[0].splitlines()[-1].startswith("→ ")
        await cw.settle(cw.PROBE, _ok(), now=t + 1800, confirm_after=2, send=out)
        await cw.settle(cw.PROBE, _ok(), now=t + 2400, confirm_after=2, send=out)
        assert len(out.sent) == 2
        assert out.sent[1] == "✅ Checkout works again: fine (stood 30 min)"

    @pytest.mark.asyncio
    async def test_a_cannot_look_between_two_failures_does_not_reset_the_count(self):
        out = Outbox()
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.PROBE, _fail(), now=t, confirm_after=2, send=out)
        await cw.settle(cw.PROBE, cw.Verdict(cw.UNKNOWN, "429"), now=t + 600,
                        confirm_after=2, send=out)
        await cw.settle(cw.PROBE, _fail(), now=t + 1200, confirm_after=2, send=out)
        assert len(out.sent) == 1

    @pytest.mark.asyncio
    async def test_an_ok_between_two_failures_does(self):
        out = Outbox()
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.PROBE, _fail(), now=t, confirm_after=2, send=out)
        await cw.settle(cw.PROBE, _ok(), now=t + 600, confirm_after=2, send=out)
        await cw.settle(cw.PROBE, _fail(), now=t + 1200, confirm_after=2, send=out)
        assert out.sent == []

    @pytest.mark.asyncio
    async def test_an_alert_nobody_received_is_tried_again_and_never_recovered(self):
        silent = Outbox(delivered=0)
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.ORDERS, _fail(), now=t, send=silent)
        await cw.settle(cw.ORDERS, _fail(), now=t + 600, send=silent)
        assert len(silent.sent) == 2
        await cw.settle(cw.ORDERS, _ok(), now=t + 1200, send=silent)
        assert len(silent.sent) == 2, "a recovery of an alert nobody read"

    @pytest.mark.asyncio
    async def test_pending_neither_starts_nor_ends_an_incident(self):
        out = Outbox()
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.CART, _fail(), now=t, send=out)
        await cw.settle(cw.CART, cw.Verdict(cw.PENDING, "not yet"), now=t + 600, send=out)
        assert len(out.sent) == 1
        await cw.settle(cw.CART, _ok(), now=t + 1200, send=out)
        assert len(out.sent) == 2

    @pytest.mark.asyncio
    async def test_a_check_that_cannot_look_says_so_once_and_once_more_when_it_can(self):
        out = Outbox()
        t = _at("2026-12-10 12:00")
        for step in range(0, 18):  # three hours of ten-minute runs, less one
            await cw.settle(cw.CART, cw.Verdict(cw.UNKNOWN, "GA4 answered 403"),
                            now=t + step * 600, blind_minutes=180, send=out)
        assert out.sent == []
        await cw.settle(cw.CART, cw.Verdict(cw.UNKNOWN, "GA4 answered 403"),
                        now=t + 180 * 60, blind_minutes=180, send=out)
        await cw.settle(cw.CART, cw.Verdict(cw.UNKNOWN, "GA4 answered 403"),
                        now=t + 190 * 60, blind_minutes=180, send=out)
        assert len(out.sent) == 1
        assert out.sent[0].startswith("👁 Add to cart: cannot check for 3h 00m")
        await cw.settle(cw.CART, cw.Verdict(cw.PENDING, "not yet"),
                        now=t + 200 * 60, blind_minutes=180, send=out)
        assert len(out.sent) == 2 and out.sent[1].startswith("✅ Add to cart: checking again")

    @pytest.mark.asyncio
    async def test_a_restart_inside_an_incident_neither_repeats_nor_loses_it(
            self, monkeypatch, tmp_path):
        monkeypatch.setenv("KS_ALERT_GATE_STATE_DIR", str(tmp_path))
        out = Outbox()
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.ORDERS, _fail(), now=t, send=out)
        assert json.loads((tmp_path / "checkout-watch.json").read_text())["orders"]["incident"]
        cw.reset_state()  # the deploy
        await cw.settle(cw.ORDERS, _fail(), now=t + 600, send=out)
        assert len(out.sent) == 1
        cw.reset_state()
        await cw.settle(cw.ORDERS, _ok(), now=t + 1200, send=out)
        assert len(out.sent) == 2 and out.sent[1].startswith("✅ Site orders works again")

    @pytest.mark.asyncio
    async def test_a_message_is_escaped_for_telegram_html(self):
        out = Outbox()
        await cw.settle(cw.ORDERS, _fail("a <b> & c"), now=_at("2026-12-10 12:00"), send=out)
        assert "a &lt;b&gt; &amp; c" in out.sent[0]


class TestTheRun:
    @pytest.mark.asyncio
    async def test_a_check_switched_off_asks_nothing(self, monkeypatch):
        async def judge(*_):
            raise AssertionError("asked")

        monkeypatch.setitem(cw.JUDGES, "probe", judge)
        assert (await cw.run(cw.PROBE))["reason"] == "switched_off"  # nobody to tell
        monkeypatch.setenv("KS_CHECKOUT_WATCH_CART", "off")
        monkeypatch.setitem(cw.JUDGES, "cart", judge)
        assert (await cw.run(cw.CART))["reason"] == "switched_off"

    def test_the_probe_runs_where_somebody_is_told_unless_switched_off(self, monkeypatch):
        """It puts an item in a cart on the live shop: a web without readers,
        a laptop or a test, must not."""
        assert not cw.enabled(cw.PROBE)
        assert all(cw.enabled(check) for check in cw.CHECKS if check is not cw.PROBE)
        monkeypatch.setenv("KS_CHECKOUT_ALERT_RECIPIENTS", "333")
        assert all(cw.enabled(check) for check in cw.CHECKS)
        monkeypatch.setenv("KS_CHECKOUT_WATCH_PROBE", "off")
        assert not cw.enabled(cw.PROBE)
        monkeypatch.setenv("KS_CHECKOUT_ALERT_RECIPIENTS", "")
        monkeypatch.setenv("KS_CHECKOUT_WATCH_PROBE", "on")
        assert cw.enabled(cw.PROBE)

    @pytest.mark.asyncio
    async def test_a_check_that_raises_is_a_check_that_cannot_look(self, monkeypatch):
        async def judge(*_):
            raise KeyError("boom")

        monkeypatch.setitem(cw.JUDGES, "orders", judge)
        result = await cw.run(cw.ORDERS, now=_at("2026-12-10 12:00"))
        assert result["verdict"] == cw.UNKNOWN and "KeyError" in result["summary"]

    def test_thresholds_come_from_the_environment_and_a_typo_keeps_the_default(
            self, monkeypatch):
        monkeypatch.setenv("KS_CHECKOUT_CART_VIEWS", "500")
        monkeypatch.setenv("KS_CHECKOUT_ORDERS_HOURS", "10-22")
        monkeypatch.setenv("KS_CHECKOUT_ORDERS_GAP_MINUTES", "four hours")
        conf = cw.settings()
        assert conf.cart_views == 500
        assert conf.orders_hours == (10, 22)
        assert conf.orders_gap_minutes == cw.ORDERS_GAP_MINUTES


# ─── 1. Add to cart ─────────────────────────────────────────────────────────

def _minutes(views: dict[int, int], adds: dict[int, int] | None = None) -> dict:
    out: dict[int, dict[str, int]] = {}
    for ago, n in views.items():
        out.setdefault(ago, {})[cw.VIEW_ITEM] = n
    for ago, n in (adds or {}).items():
        out.setdefault(ago, {})[cw.ADD_TO_CART] = n
    return out


class TestAddToCart:
    NOW = int(_at("2026-12-10 14:00") // 60)

    def _judge(self, minutes, st, now_min, views=350, after=45):
        return cw.cart_verdict(minutes, st, now_min=now_min, min_views=views,
                               min_minutes=after)

    def test_an_add_in_the_window_is_ok_and_counts_only_the_views_after_it(self):
        st: dict = {}
        verdict = self._judge(_minutes({k: 10 for k in range(30)}, {12: 3}), st, self.NOW)
        assert verdict.status == cw.OK
        assert st["views"] == 10 * 11  # minutes 1..11 ago; minute 0 is still open
        assert st["stretch_start"] == self.NOW - 11

    def test_the_count_carries_from_run_to_run_without_counting_a_minute_twice(self):
        st: dict = {}
        self._judge(_minutes({k: 4 for k in range(30)}, {25: 1}), st, self.NOW)
        assert st["views"] == 4 * 24
        # Ten minutes on: the add has left the window, ten new minutes came.
        verdict = self._judge(_minutes({k: 4 for k in range(30)}), st, self.NOW + 10)
        assert st["views"] == 4 * 34
        assert verdict.status == cw.PENDING

    def test_enough_views_and_long_enough_is_a_failure(self):
        st: dict = {}
        self._judge(_minutes({k: 12 for k in range(30)}, {29: 2}), st, self.NOW)
        verdict = None
        for step in range(1, 4):
            verdict = self._judge(_minutes({k: 12 for k in range(30)}), st,
                                  self.NOW + 10 * step)
        assert verdict is not None and verdict.status == cw.FAIL
        assert st["views"] >= 350
        quiet = self.NOW + 30 - st["stretch_start"]
        assert verdict.summary == f"{st['views']} product views and no add to cart for {quiet} min"
        assert verdict.details[0].startswith("last add_to_cart ")

    def test_a_burst_of_views_is_not_yet_long_enough(self):
        st: dict = {}
        verdict = self._judge(_minutes({k: 50 for k in range(30)}), st, self.NOW)
        assert st["views"] == 50 * 29
        assert verdict.status == cw.PENDING  # 29 minutes < 45

    def test_a_gap_in_looking_starts_the_count_again_from_the_window(self):
        st: dict = {}
        self._judge(_minutes({k: 12 for k in range(30)}, {29: 1}), st, self.NOW)
        self._judge(_minutes({k: 12 for k in range(30)}), st, self.NOW + 10)
        before = st["views"]
        # The next look comes 60 minutes later: what happened between is unknown.
        verdict = self._judge(_minutes({k: 12 for k in range(30)}), st, self.NOW + 70)
        assert st["views"] == 12 * 29 < before + 12 * 60
        assert st["stretch_start"] == self.NOW + 70 - 29
        assert st["last_add"] is None
        assert verdict.status == cw.PENDING

    def test_an_add_in_the_minute_still_open_counts_at_once(self):
        st: dict = {"views": 900, "stretch_start": self.NOW - 200,
                    "counted_through": self.NOW - 11}
        verdict = self._judge(_minutes({0: 1}, {0: 1}), st, self.NOW)
        assert verdict.status == cw.OK and st["views"] == 0


class TestTheRealtimeReport:
    def test_the_request_counts_two_events_per_minute_in_two_countries(self):
        body = ga4.realtime_request(("view_item", "add_to_cart"), ("Ukraine", "(not set)"))
        assert [d["name"] for d in body["dimensions"]] == ["eventName", "minutesAgo"]
        assert body["metrics"] == [{"name": "eventCount"}]
        assert body["minuteRanges"] == [{"startMinutesAgo": 29, "endMinutesAgo": 0}]
        filters = [e["filter"] for e in body["dimensionFilter"]["andGroup"]["expressions"]]
        assert {f["fieldName"]: f["inListFilter"]["values"] for f in filters} == {
            "eventName": ["view_item", "add_to_cart"], "country": ["Ukraine", "(not set)"]}

    def test_the_answer_is_read_minute_by_minute(self):
        payload = {
            "dimensionHeaders": [{"name": "eventName"}, {"name": "minutesAgo"}],
            "metricHeaders": [{"name": "eventCount", "type": "TYPE_INTEGER"}],
            "rows": [
                {"dimensionValues": [{"value": "view_item"}, {"value": "05"}],
                 "metricValues": [{"value": "12"}]},
                {"dimensionValues": [{"value": "add_to_cart"}, {"value": "05"}],
                 "metricValues": [{"value": "3"}]},
                {"dimensionValues": [{"value": "view_item"}, {"value": "00"}],
                 "metricValues": [{"value": "1"}]},
                {"dimensionValues": [{"value": "view_item"}, {"value": "x"}],
                 "metricValues": [{"value": "9"}]},
            ],
        }
        assert ga4.parse_realtime(payload) == {
            5: {"view_item": 12, "add_to_cart": 3}, 0: {"view_item": 1}}

    @pytest.mark.asyncio
    async def test_a_refusal_is_ga4_unavailable_with_google_s_message(self, monkeypatch):
        monkeypatch.setenv("KS_GA4_PROPERTY_ID", "123")
        asked = []

        def handler(request: httpx.Request) -> httpx.Response:
            asked.append(str(request.url))
            return httpx.Response(403, json={"error": {"message": "no access"}})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(ga4.GA4Unavailable, match="403: no access"):
                await ga4.run_realtime(client, "t", ("view_item",))
        assert asked == [
            "https://analyticsdata.googleapis.com/v1beta/properties/123:runRealtimeReport"]

    @pytest.mark.asyncio
    async def test_without_ga4_the_check_cannot_look(self, monkeypatch):
        monkeypatch.setenv("KS_GA4_PROPERTY_ID", "")
        verdict = await cw.judge_cart({}, _at("2026-12-10 12:00"), cw.settings())
        assert verdict.status == cw.UNKNOWN and "not configured" in verdict.summary


# ─── 3. Site orders ─────────────────────────────────────────────────────────

class TestActiveMinutes:
    def test_a_night_is_not_a_gap(self):
        assert cw.active_minutes(_at("2026-12-09 22:00"), _at("2026-12-10 10:00"),
                                 (9, 23)) == 60 + 60

    def test_inside_one_day(self):
        assert cw.active_minutes(_at("2026-12-10 08:30"), _at("2026-12-10 12:15"),
                                 (9, 23)) == 195

    def test_hours_to_midnight_count_the_last_hour(self):
        assert cw.active_minutes(_at("2026-12-09 22:00"), _at("2026-12-10 10:00"),
                                 (9, 24)) == 120 + 60

    def test_the_spring_night_is_an_hour_short_and_the_autumn_one_an_hour_long(self):
        assert cw.active_minutes(_at("2026-03-29 00:00"), _at("2026-03-30 00:00"),
                                 (0, 24)) == 23 * 60
        assert cw.active_minutes(_at("2026-10-25 00:00"), _at("2026-10-26 00:00"),
                                 (0, 24)) == 25 * 60

    def test_backwards_is_nothing(self):
        assert cw.active_minutes(_at("2026-12-10 12:00"), _at("2026-12-10 11:00"),
                                 (9, 23)) == 0


class TestSiteOrders:
    def _judge(self, last, now, synced=None, gap=240):
        st: dict = {}
        verdict = cw.orders_verdict(
            {"last_order_at": _at(last) if last else None,
             "sync_at": _at(synced) if synced else _at(now) - 60},
            st, now=_at(now), gap_minutes=gap, hours=(9, 23))
        return verdict, st

    def test_a_recent_order_is_ok(self):
        verdict, st = self._judge("2026-12-10 11:00", "2026-12-10 13:00")
        assert verdict.status == cw.OK
        assert st["last_order_at"] == _at("2026-12-10 11:00")

    def test_a_daytime_gap_past_the_threshold_fails(self):
        verdict, _ = self._judge("2026-12-10 10:00", "2026-12-10 14:10")
        assert verdict.status == cw.FAIL
        assert verdict.summary == "no site order for 4h 10m"
        assert verdict.details[0] == "last at 10:00"

    def test_by_default_the_hour_before_midnight_counts(self):
        # 23-24 brings as many site orders as 09-10 (90 days to 2026-12-10).
        assert cw.ORDERS_HOURS == (9, 24)
        verdict = cw.orders_verdict(
            {"last_order_at": _at("2026-12-10 19:20"), "sync_at": _at("2026-12-10 23:29")},
            {}, now=_at("2026-12-10 23:30"), gap_minutes=240, hours=cw.ORDERS_HOURS)
        assert verdict.status == cw.FAIL
        assert verdict.details[1] == "250 min of it in 09-24"

    def test_an_evening_order_and_a_quiet_night_is_not_a_failure_in_the_morning(self):
        verdict, _ = self._judge("2026-12-09 21:30", "2026-12-10 10:00")
        assert verdict.status == cw.OK  # 90 + 60 daytime minutes

    def test_an_order_sync_that_stopped_is_no_verdict(self):
        verdict, _ = self._judge("2026-12-10 08:00", "2026-12-10 14:00",
                                 synced="2026-12-10 13:00")
        assert verdict.status == cw.UNKNOWN
        assert "has not landed for 1h 00m" in verdict.summary

    def test_no_order_at_all_is_no_verdict(self):
        verdict, _ = self._judge(None, "2026-12-10 14:00")
        assert verdict.status == cw.UNKNOWN

    @pytest.mark.asyncio
    async def test_postgres_refused_is_no_verdict(self, monkeypatch):
        async def refused():
            raise ConnectionRefusedError("no")

        monkeypatch.setattr(cw, "read_order_facts", refused)
        verdict = await cw.judge_orders({}, _at("2026-12-10 12:00"), cw.settings())
        assert verdict.status == cw.UNKNOWN and "ConnectionRefusedError" in verdict.summary

    def test_the_query_asks_shopify_orders_and_the_sync_stamp(self):
        sql = " ".join(cw.ORDER_FACTS_SQL.split())
        assert "FROM bronze.orders WHERE source_id = $1" in sql
        assert "key = 'last_sync_orders'" in sql

    def test_the_order_step_s_success_is_read_without_starting_a_sync(self, monkeypatch):
        import sys
        import types

        step = types.SimpleNamespace(last_ok_at=datetime(2026, 12, 10, 12, tzinfo=KYIV))
        fake = types.ModuleType("core.sync_service")
        setattr(fake, "_sync_service", types.SimpleNamespace(orders_step=step))
        monkeypatch.setitem(sys.modules, "core.sync_service", fake)
        assert cw._order_step_ok_at() == step.last_ok_at
        monkeypatch.setitem(sys.modules, "core.sync_service", types.ModuleType("x"))
        assert cw._order_step_ok_at() is None


# ─── 4. Chekly's script ─────────────────────────────────────────────────────

THEME_JS = '<script>Shopify.theme = {"name":"shop\\/main","id":1,"role":"main"};</script>'
CHEKLY_BLOCK = ('<script data-chekly-url="https://chekly.example" data-chekly-theme="chekly" '
                'data-chekly-script="GLOBAL" data-checkout-domain="https://pay.example" '
                'src="//shop.example/cdn/shop/t/1/assets/chekly-script.js?v=1" async></script>')
CHEKLY_SNIPPET = ('<script\n  data-chekly-url="https://chekly.example"\n'
                  '  data-chekly-script="GLOBAL"\n'
                  '  src="//shop.example/cdn/shop/t/1/assets/chekly-script.js?v=1"\n'
                  '  async\n></script>')


def _page(*tags: str) -> str:
    return (f"<html><head>{THEME_JS}{''.join(tags)}</head>"
            "<body><p>chekly-script.js, mentioned in text</p></body></html>")


class TestCheklyScript:
    def test_one_loader_is_ok_and_names_the_theme(self):
        verdict = cw.script_verdict(200, _page(CHEKLY_BLOCK))
        assert verdict.status == cw.OK
        assert verdict.evidence == {"loaders": 1, "theme": "shop/main"}

    def test_a_loader_is_counted_in_every_form_a_theme_writes(self):
        assert cw.chekly_loaders(_page(CHEKLY_SNIPPET)) == 1
        assert cw.chekly_loaders('<SCRIPT data-chekly-script="GLOBAL"></SCRIPT>') == 1
        assert cw.chekly_loaders(
            "<script src=https://cdn.example/chekly-script.min.js></script>") == 1

    def test_text_and_other_scripts_are_not_loaders(self):
        page = _page('<script src="/assets/theme.js"></script>',
                     '<script>var name = "chekly-script.js";</script>')
        assert cw.chekly_loaders(page) == 0

    def test_twice_is_a_failure_that_says_how_many(self):
        # 2026-12-11: the theme's snippet and the block Chekly's app added.
        verdict = cw.script_verdict(200, _page(CHEKLY_SNIPPET, CHEKLY_BLOCK))
        assert verdict.status == cw.FAIL
        assert verdict.summary == "loads 2 times on the cart page"
        assert verdict.details == ("theme shop/main",)

    def test_none_is_a_failure(self):
        verdict = cw.script_verdict(200, _page())
        assert (verdict.status, verdict.summary) == (cw.FAIL, "not on the cart page")

    def test_a_redirect_inside_the_shop_is_judged_and_named(self):
        verdict = cw.script_verdict(200, _page(), "/password")
        assert verdict.status == cw.FAIL
        assert verdict.details[0] == "redirected to /password"

    @pytest.mark.parametrize("status, page", [
        (429, _page(CHEKLY_BLOCK)), (403, ""), (503, ""), (200, "<html>Please wait</html>"),
    ])
    def test_a_page_that_is_not_the_storefront_is_no_verdict(self, status, page):
        assert cw.script_verdict(status, page).status == cw.UNKNOWN

    @pytest.mark.asyncio
    async def test_the_cart_page_is_asked_once_and_says_who_asks(self, monkeypatch):
        seen = []

        def handler(request):
            seen.append((str(request.url), request.headers["user-agent"]))
            return httpx.Response(200, text=_page(CHEKLY_BLOCK))

        monkeypatch.setattr(cw, "_storefront_transport", httpx.MockTransport(handler))
        verdict = await cw.judge_script({}, _at("2026-12-11 18:00"), cw.settings())
        assert verdict.status == cw.OK
        assert seen == [(cw.STOREFRONT_PAGE, cw.STOREFRONT_AGENT)]

    @pytest.mark.asyncio
    async def test_no_answer_is_no_verdict(self, monkeypatch):
        def handler(request):
            raise httpx.ConnectTimeout("slow", request=request)

        monkeypatch.setattr(cw, "_storefront_transport", httpx.MockTransport(handler))
        verdict = await cw.judge_script({}, _at("2026-12-11 18:00"), cw.settings())
        assert verdict.status == cw.UNKNOWN
        assert verdict.summary == "the cart page did not answer in 20 s"

    @pytest.mark.asyncio
    async def test_two_readings_in_a_row_make_one_message(self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)

        async def twice(*_):
            return cw.script_verdict(200, _page(CHEKLY_SNIPPET, CHEKLY_BLOCK))

        monkeypatch.setitem(cw.JUDGES, "script", twice)
        await cw.run(cw.SCRIPT, now=_at("2026-12-11 16:30"))
        assert out.sent == []
        await cw.run(cw.SCRIPT, now=_at("2026-12-11 16:40"))
        await cw.run(cw.SCRIPT, now=_at("2026-12-11 16:50"))
        assert len(out.sent) == 1
        assert out.sent[0].startswith("🛒 Chekly script: loads 2 times on the cart page")

    def test_how_many_readings_comes_from_the_environment(self, monkeypatch):
        assert cw.settings().script_failures == cw.SCRIPT_FAILURES == 2
        monkeypatch.setenv("KS_CHECKOUT_SCRIPT_FAILURES", "3")
        assert cw.settings().script_failures == 3


# ─── 5. Going to checkout ───────────────────────────────────────────────────

def _window(adds: dict[int, int], checkouts: dict[int, int] | None = None) -> dict:
    out: dict[int, dict[str, int]] = {}
    for ago, n in adds.items():
        out.setdefault(ago, {})[cw.ADD_TO_CART] = n
    for ago, n in (checkouts or {}).items():
        out.setdefault(ago, {})[cw.BEGIN_CHECKOUT] = n
    return out


def _every(step: int) -> dict[int, int]:
    """An add (three events, as the site's tags send one) every `step` minutes."""
    return {ago: 3 for ago in range(0, 30, step)}


class TestGoingToCheckout:
    NOW = _at("2026-12-10 14:00")

    def _judge(self, minutes, st, now, add_minutes=cw.BEGIN_ADD_MINUTES, after=90,
               hours=(9, 24)):
        return cw.begin_verdict(minutes, st, now=now, min_add_minutes=add_minutes,
                                min_minutes=after, hours=hours)

    def test_a_checkout_in_the_window_is_ok_and_counts_the_minutes_with_an_add_after_it(
            self):
        st: dict = {}
        verdict = self._judge(_window(_every(1), {12: 2}), st, self.NOW)
        assert verdict.status == cw.OK and verdict.summary == "a checkout at 13:48"
        assert st["add_minutes"] == 11  # minutes 1..11 ago; minute 0 is still open
        assert st["stretch_start"] == int(self.NOW // 60) - 11

    def test_a_minute_counts_once_however_many_adds_it_held(self):
        st: dict = {}
        self._judge(_window({5: 36, 6: 3, 7: 0}), st, self.NOW)
        assert st["add_minutes"] == 2

    def test_the_count_carries_from_run_to_run_without_counting_a_minute_twice(self):
        st: dict = {}
        self._judge(_window(_every(1), {25: 2}), st, self.NOW)
        assert st["add_minutes"] == 24
        verdict = self._judge(_window(_every(1)), st, self.NOW + 600)
        assert st["add_minutes"] == 34
        assert verdict.status == cw.PENDING
        assert verdict.summary == "34 minutes with adds to cart in 34 min since the last checkout"

    def test_enough_minutes_with_adds_and_long_enough_in_the_day_is_a_failure(self):
        st: dict = {}
        start = _at("2026-12-10 12:00")
        self._judge(_window(_every(2), {29: 2}), st, start)  # the last checkout, 11:31
        verdicts = [self._judge(_window(_every(2)), st, start + 600 * step)
                    for step in range(1, 8)]
        # 30 minutes with an add came at 12:40; 90 daytime minutes at 13:10.
        assert [v.status for v in verdicts] == [cw.PENDING] * 6 + [cw.FAIL]
        fail = verdicts[-1]
        assert fail.summary == "no checkout for 1h 38m, while 49 minutes had adds to cart"
        assert fail.details == ("last begin_checkout 11:31", "GA4 realtime, Ukraine")
        assert fail.evidence == {"add_minutes_since_checkout": 49,
                                 "daytime_minutes_since_checkout": 98}

    def test_the_night_is_not_quiet_time_and_its_adds_still_count(self):
        """The shape of 2026-12-12, with invented counts: the last checkout
        just before one in the morning, adds all night and morning, and no
        checkout at all. Enough minutes with an add long before nine; the
        alert waits for 90 minutes of the day."""
        st: dict = {}
        night = _at("2026-12-05 01:00")
        self._judge(_window(_every(1), {3: 2}), st, night)  # the last checkout, 00:57
        seen = {}
        for step in range(1, 61):
            now = night + 600 * step
            seen[datetime.fromtimestamp(now, KYIV).strftime("%H:%M")] = self._judge(
                _window(_every(5)), st, now)
        assert seen["09:00"].status == cw.PENDING
        assert seen["09:00"].evidence["add_minutes_since_checkout"] >= cw.BEGIN_ADD_MINUTES
        assert seen["10:20"].status == cw.PENDING
        assert seen["10:30"].status == cw.FAIL
        assert seen["10:30"].evidence["daytime_minutes_since_checkout"] == 90

    def test_at_night_a_count_that_is_enough_waits_for_the_morning(self):
        """The shape of 2026-10-25, with invented counts: the day's minutes
        were enough by midnight and the adds came after it. Told at nine,
        not at half past midnight."""
        st: dict = {}
        evening = _at("2026-12-05 22:00")
        self._judge(_window(_every(5), {1: 2}), st, evening)  # the last checkout, 21:59
        seen = {}
        for step in range(1, 67):
            now = evening + 600 * step
            seen[datetime.fromtimestamp(now, KYIV).strftime("%H:%M")] = self._judge(
                _window(_every(5)), st, now)
        assert seen["23:50"].summary == ("22 minutes with adds to cart in 1h 50m "
                                         "since the last checkout")
        assert seen["00:30"].status == cw.PENDING
        assert seen["00:30"].summary == ("30 minutes with adds to cart in 2h 30m "
                                         "since the last checkout, told from 09:00")
        assert seen["08:50"].status == cw.PENDING
        assert seen["09:00"].status == cw.FAIL

    @pytest.mark.asyncio
    async def test_an_incident_raised_before_midnight_stays_open_until_a_checkout(
            self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)
        windows = [_window(_every(2), {1: 2})]  # the last checkout, 21:59
        windows += [_window(_every(2)) for _ in range(66)]
        windows.append(_window(_every(2), {4: 2}))  # a checkout at 09:06

        async def realtime(_events):
            return windows.pop(0)

        monkeypatch.setattr(cw, "read_realtime", realtime)
        evening = _at("2026-12-05 22:00")
        results = [await cw.run(cw.BEGIN, now=evening + 600 * step) for step in range(68)]
        assert results[9]["verdict"] == cw.FAIL  # 23:30
        assert results[12]["verdict"] == cw.PENDING  # 00:00
        assert results[12]["incident"]["kind"] == cw.FAIL
        assert results[66]["verdict"] == cw.FAIL  # 09:00
        assert len(out.sent) == 2
        assert out.sent[0].startswith("🛒 Going to checkout: no checkout for 1h 30m, "
                                      "while 45 minutes had adds to cart\n")
        assert out.sent[1] == ("✅ Going to checkout works again: a checkout at 09:06 "
                               "(stood 9h 40m)")

    def test_a_checkout_in_the_minute_still_open_counts_at_once(self):
        now_min = int(self.NOW // 60)
        st: dict = {"add_minutes": 40, "stretch_start": now_min - 200,
                    "counted_through": now_min - 11, "last_checkout": now_min - 201}
        verdict = self._judge(_window({0: 3}, {0: 2}), st, self.NOW)
        assert verdict.status == cw.OK and st["add_minutes"] == 0
        assert st["last_checkout"] == now_min

    def test_a_gap_in_looking_starts_the_count_again_from_the_window(self):
        st: dict = {}
        self._judge(_window(_every(1), {29: 2}), st, self.NOW)
        self._judge(_window(_every(1)), st, self.NOW + 600)
        assert st["add_minutes"] == 38
        # The next look comes an hour later: what happened between is unknown.
        verdict = self._judge(_window(_every(1)), st, self.NOW + 4200)
        assert st["add_minutes"] == 29
        assert st["stretch_start"] == int((self.NOW + 4200) // 60) - 29
        assert st["last_checkout"] is None
        assert verdict.status == cw.PENDING

    def test_the_alert_names_what_it_knows_of_the_last_checkout_and_order(self):
        now_min = int(self.NOW // 60)
        cw._section(cw.ORDERS.name)["last_order_at"] = _at("2026-12-10 10:21")
        st: dict = {"add_minutes": 30, "stretch_start": now_min - 120,
                    "counted_through": now_min - 11, "last_checkout": None}
        verdict = self._judge(_window({k: 3 for k in range(1, 11)}), st, self.NOW)
        assert verdict.status == cw.FAIL
        assert verdict.details == ("none since 12:00", "last site order 10:21",
                                   "GA4 realtime, Ukraine")

    @pytest.mark.asyncio
    async def test_one_incident_one_message_and_the_recovery(self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)
        windows = [_window(_every(2), {29: 2})]
        windows += [_window(_every(2)) for _ in range(9)]
        windows.append(_window(_every(2), {4: 2}))

        async def realtime(events):
            assert events == (cw.ADD_TO_CART, cw.BEGIN_CHECKOUT)
            return windows.pop(0)

        monkeypatch.setattr(cw, "read_realtime", realtime)
        start = _at("2026-12-10 12:00")
        for step in range(11):
            await cw.run(cw.BEGIN, now=start + 600 * step)
        assert len(out.sent) == 2
        assert out.sent[0].startswith(
            "🛒 Going to checkout: no checkout for 1h 38m, while 49 minutes had adds to cart\n"
            "last begin_checkout 11:31 · GA4 realtime, Ukraine\n"
            "→ add a product on the site yourself and press «Оформити замовлення»")
        assert out.sent[1] == ("✅ Going to checkout works again: a checkout at 13:36 "
                               "(stood 30 min)")

    @pytest.mark.asyncio
    async def test_it_asks_realtime_for_adds_and_checkouts_from_ukraine(self, monkeypatch):
        asked: dict = {}

        async def token(_client):
            return "t"

        async def run_realtime(_client, _token, events, countries=None):
            asked.update(events=tuple(events), countries=countries)
            return {}

        monkeypatch.setattr(ga4, "configured", lambda: True)
        monkeypatch.setattr(ga4, "access_token", token)
        monkeypatch.setattr(ga4, "run_realtime", run_realtime)
        verdict = await cw.judge_begin({}, self.NOW, cw.settings())
        # Abroad, bots open Shopify's checkout all night: they must not reset it.
        assert asked == {"events": ("add_to_cart", "begin_checkout"),
                         "countries": ("Ukraine", "(not set)")}
        assert verdict.status == cw.PENDING

    @pytest.mark.asyncio
    async def test_without_ga4_the_check_cannot_look(self, monkeypatch):
        monkeypatch.setenv("KS_GA4_PROPERTY_ID", "")
        verdict = await cw.judge_begin({}, self.NOW, cw.settings())
        assert verdict.status == cw.UNKNOWN and "not configured" in verdict.summary

    @pytest.mark.asyncio
    async def test_on_by_default_and_switched_off_asks_nothing(self, monkeypatch):
        assert cw.enabled(cw.BEGIN)

        async def judge(*_):
            raise AssertionError("asked")

        monkeypatch.setenv("KS_CHECKOUT_WATCH_BEGIN", "off")
        monkeypatch.setitem(cw.JUDGES, "begin", judge)
        assert (await cw.run(cw.BEGIN))["reason"] == "switched_off"

    def test_thresholds_come_from_the_environment_and_a_typo_keeps_the_default(
            self, monkeypatch):
        conf = cw.settings()
        assert (conf.begin_add_minutes, conf.begin_minutes, conf.begin_hours) == (30, 90, (9, 24))
        monkeypatch.setenv("KS_CHECKOUT_BEGIN_ADD_MINUTES", "35")
        monkeypatch.setenv("KS_CHECKOUT_BEGIN_MINUTES", "two hours")
        monkeypatch.setenv("KS_CHECKOUT_BEGIN_HOURS", "8-23")
        conf = cw.settings()
        assert (conf.begin_add_minutes, conf.begin_minutes, conf.begin_hours) == (35, 90, (8, 23))


# ─── 6. Sent away by Chekly ─────────────────────────────────────────────────

class TestPeopleOnAPage:
    SCOPE = ("Ukraine", "(not set)")

    def _filters(self, body) -> list:
        return [e["filter"] for e in body["dimensionFilter"]["andGroup"]["expressions"]]

    def test_the_live_request_counts_visitors_by_the_page_s_whole_title(self):
        body = ga4.live_people_request("Checkout", self.SCOPE)
        assert body["metrics"] == [{"name": "activeUsers"}]
        assert "dimensions" not in body  # one number, each visitor once
        assert body["minuteRanges"] == [{"startMinutesAgo": 29, "endMinutesAgo": 0}]
        title, country = self._filters(body)
        assert title == {"fieldName": "unifiedScreenName", "stringFilter": {
            "matchType": "FULL_REGEXP", "value": "Checkout", "caseSensitive": True}}
        assert country["inListFilter"]["values"] == ["Ukraine", "(not set)"]

    def test_the_daily_request_counts_visitors_by_host_and_path(self):
        body = ga4.people_request("shop.example", "/checkouts/", date(2026, 12, 25),
                                  date(2026, 12, 31), self.SCOPE)
        assert body["metrics"] == [{"name": "totalUsers"}] and "dimensions" not in body
        assert body["dateRanges"] == [{"startDate": "2026-12-25", "endDate": "2026-12-31"}]
        host, path, country = self._filters(body)
        assert (host["fieldName"], host["stringFilter"]["value"],
                host["stringFilter"]["matchType"]) == ("hostName", "shop.example", "EXACT")
        assert (path["fieldName"], path["stringFilter"]["value"],
                path["stringFilter"]["matchType"]) == ("pagePath", "/checkouts/", "BEGINS_WITH")
        assert country["inListFilter"]["values"] == ["Ukraine", "(not set)"]

    def test_the_answer_is_one_number_and_no_row_is_nobody(self):
        assert ga4.parse_people({"rows": [{"metricValues": [{"value": "12"}]}]}) == 12
        assert ga4.parse_people({"kind": "analyticsData#runReport"}) == 0

    @pytest.mark.asyncio
    async def test_each_asks_its_own_report_and_a_refusal_carries_google_s_message(
            self, monkeypatch):
        monkeypatch.setenv("KS_GA4_PROPERTY_ID", "123")
        asked = []

        def handler(request: httpx.Request) -> httpx.Response:
            asked.append(str(request.url).rsplit("/", 1)[1])
            if len(asked) == 3:
                return httpx.Response(429, json={"error": {"message": "quota"}})
            return httpx.Response(200, json={"rows": [{"metricValues": [{"value": "7"}]}]})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            assert await ga4.run_live_people(client, "t", "Checkout") == 7
            days = date(2026, 12, 25), date(2026, 12, 31)
            assert await ga4.run_people(client, "t", "shop.example", "/x", *days) == 7
            with pytest.raises(ga4.GA4Unavailable, match="429: quota"):
                await ga4.run_live_people(client, "t", "Checkout")
        assert asked == ["123:runRealtimeReport", "123:runReport", "123:runRealtimeReport"]


class TestSentAwayByChekly:
    NOW = _at("2026-12-28 16:00")

    def _runs(self, *readings, st=None, people=cw.CHEKLY_PEOPLE, share=cw.CHEKLY_SHARE):
        """The last of the runs that saw `readings`, ten minutes apart, at NOW."""
        st = {} if st is None else st
        for back, (away, there) in zip(range(len(readings) - 1, -1, -1), readings):
            verdict = cw.chekly_verdict(away, there, st, now=self.NOW - 600 * back,
                                        min_people=people, min_share=share)
        return verdict

    def test_three_people_in_two_hours_one_at_a_time_are_a_failure(self):
        verdict = self._runs((1, 3), (0, 3), (0, 2), (1, 2), (0, 2), (0, 2), (1, 2))
        assert verdict.status == cw.FAIL
        assert verdict.summary == ("3 people on Shopify's checkout (PayPal only) in 2h 00m, "
                                   "7 on Chekly's")
        assert verdict.evidence == {"on_shopify": 3, "on_chekly": 7}

    def test_one_person_seen_by_three_runs_in_a_row_counts_once(self):
        # Every run looks back half an hour, so the three windows overlap.
        verdict = self._runs((1, 2), (1, 2), (1, 2))
        assert verdict.status == cw.PENDING
        assert verdict.evidence == {"on_shopify": 1, "on_chekly": 2}

    def test_four_windows_of_half_an_hour_are_the_two_hours_and_no_more(self):
        st: dict = {}
        assert self._runs((3, 3), *[(0, 1)] * 9, st=st).evidence == {
            "on_shopify": 3, "on_chekly": 6}
        assert self._runs((3, 3), *[(0, 1)] * 10, st={}).evidence == {
            "on_shopify": 0, "on_chekly": 4}
        assert len(st["readings"]) == 10  # what the state holds at most

    def test_a_few_among_many_are_not_a_failure(self):
        assert self._runs((3, 13)).status == cw.PENDING
        assert self._runs((3, 12)).status == cw.FAIL
        assert self._runs((2, 2)).status == cw.PENDING

    def test_people_ga4_never_saw_on_chekly_s_page_count(self):
        # The page can send them away before it has reported a visit.
        assert self._runs((3, 0)).status == cw.FAIL

    def test_runs_that_did_not_happen_are_nobody_and_the_rest_still_count(self):
        st: dict = {"readings": [[int(self.NOW // 60) - 70, 2, 4]]}
        assert self._runs((1, 1), st=st).evidence == {"on_shopify": 3, "on_chekly": 5}

    def test_it_works_again_only_when_people_stay_on_chekly_s_page(self):
        assert self._runs((0, 0)).status == cw.PENDING  # an empty night
        assert self._runs((0, 2)).status == cw.PENDING
        assert self._runs((1, 9)).status == cw.PENDING
        verdict = self._runs((0, 3))
        assert verdict.status == cw.OK
        assert verdict.summary == "3 people on it in 2h 00m, nobody on Shopify's checkout"

    def test_the_two_checkouts_are_told_apart_by_title(self):
        def shopify(title: str) -> bool:
            return re.fullmatch(cw.SHOPIFY_TITLES, title) is not None

        for title in ("Оформлення замовлення - Korean Story", "Checkout - Korean Story",
                      "Checkout - Stock problems", "Оформление заказа - Корейская история"):
            assert shopify(title) and not re.fullmatch(cw.CHEKLY_TITLES, title)
        for title in ("Checkout", "Thank you", "Кошик - Korean Story"):
            assert not shopify(title)
        assert re.fullmatch(cw.CHEKLY_TITLES, "Checkout")

    @pytest.mark.asyncio
    async def test_it_asks_for_both_checkouts_from_ukraine(self, monkeypatch):
        asked = []

        async def token(_client):
            return "t"

        async def run_live_people(_client, _token, titles, countries=None):
            asked.append((titles, countries))
            return {cw.SHOPIFY_TITLES: 3, cw.CHEKLY_TITLES: 8}[titles]

        monkeypatch.setattr(ga4, "configured", lambda: True)
        monkeypatch.setattr(ga4, "access_token", token)
        monkeypatch.setattr(ga4, "run_live_people", run_live_people)
        verdict = await cw.judge_chekly({}, self.NOW, cw.settings())
        # Abroad, bots open Shopify's checkout all night.
        assert asked == [(cw.SHOPIFY_TITLES, ("Ukraine", "(not set)")),
                         (cw.CHEKLY_TITLES, ("Ukraine", "(not set)"))]
        assert verdict.evidence == {"on_shopify": 3, "on_chekly": 8}

    @pytest.mark.asyncio
    async def test_without_ga4_the_check_cannot_look(self, monkeypatch):
        monkeypatch.setenv("KS_GA4_PROPERTY_ID", "")
        verdict = await cw.judge_chekly({}, self.NOW, cw.settings())
        assert verdict.status == cw.UNKNOWN and "not configured" in verdict.summary

    @pytest.mark.asyncio
    async def test_one_incident_one_message_and_the_recovery(self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)
        readings = [(1, 3)] * 3 + [(2, 4)] * 3 + [(0, 2)] * 12

        async def people():
            return readings.pop(0)

        monkeypatch.setattr(cw, "read_people", people)
        cw._section(cw.ORDERS.name)["last_order_at"] = _at("2026-12-28 15:41")
        for step in range(18):
            await cw.run(cw.CHEKLY, now=self.NOW + 600 * step)
        assert len(out.sent) == 2
        assert out.sent[0].startswith(
            "🛒 Chekly's page: 3 people on Shopify's checkout (PayPal only) in 2h 00m, "
            "7 on Chekly's\nlast site order 15:41 · GA4 realtime, Ukraine\n"
            "→ put a product in the cart on the site and press «Оформити замовлення»")
        # Told at 16:30; the last window with somebody sent away, 16:20-16:50,
        # is out of the two hours at 18:30.
        assert out.sent[1] == ("✅ Chekly's page works again: 8 people on it in 2h 00m, "
                               "nobody on Shopify's checkout (stood 2h 00m)")

    def test_the_alert_names_our_own_fix_when_that_is_off_the_site(self, monkeypatch):
        cw._section(cw.ZERO_LINES.name)["incident"] = {"kind": cw.FAIL, "since": self.NOW}
        assert self._runs((3, 3)).details[0] == "our sold-out lines fix is off the site"
        monkeypatch.setenv("KS_CHECKOUT_WATCH_ZERO_LINES", "off")
        assert self._runs((3, 3)).details == ("GA4 realtime, Ukraine",)

    def test_the_orders_alert_says_whether_chekly_sends_people_away(self):
        assert "chekly's page: ok" in cw._others_line()
        cw._section(cw.CHEKLY.name)["incident"] = {"kind": cw.FAIL, "since": self.NOW}
        assert "chekly's page: failing" in cw._others_line()


# ─── 7. The same over seven days ────────────────────────────────────────────

class TestSentAwayOverAWeek:
    def _judge(self, away: int, there: int) -> cw.Verdict:
        return cw.week_verdict(away, there, first=date(2027, 1, 4), last=date(2027, 1, 10),
                               min_people=cw.WEEK_PEOPLE, min_share=cw.WEEK_SHARE)

    def test_it_takes_enough_people_and_a_share_of_the_buyers(self):
        verdict = self._judge(10, 250)
        assert verdict.status == cw.FAIL
        assert verdict.summary == "10 people on Shopify's checkout, 250 on Chekly's (4.0%)"
        assert verdict.details == ("04.01-10.01", "GA4, Ukraine")
        assert self._judge(9, 100).status == cw.PENDING
        assert self._judge(12, 400).status == cw.PENDING
        assert self._judge(10, 0).status == cw.FAIL

    def test_the_week_is_calm_well_under_either_bound(self):
        assert self._judge(6, 60).status == cw.OK
        assert self._judge(7, 100).status == cw.PENDING
        assert self._judge(20, 1000).status == cw.OK
        assert self._judge(0, 0).status == cw.OK

    @pytest.mark.asyncio
    async def test_a_week_near_the_bound_is_not_told_every_morning(self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)
        weeks = [(11, 250), (9, 250), (11, 250), (8, 250), (6, 250)]

        async def week(_first, _last):
            return weeks.pop(0)

        monkeypatch.setattr(cw, "read_week", week)
        for day in range(5):
            await cw.run(cw.WEEK, now=_at("2027-01-11 10:20") + 86_400 * day)
        assert [text.split(":")[0] for text in out.sent] == [
            "🛒 Chekly's page, 7 days", "✅ Chekly's page, 7 days works again"]
        assert out.sent[1].endswith("6 people on Shopify's checkout, 250 on Chekly's (2.4%) "
                                    "(stood 4 days)")

    @pytest.mark.asyncio
    async def test_it_asks_for_seven_whole_days_by_address(self, monkeypatch):
        asked = []

        async def token(_client):
            return "t"

        async def run_people(_client, _token, host, path, start, end, countries=None):
            asked.append((host, path, start.isoformat(), end.isoformat(), countries))
            return 1

        monkeypatch.setattr(ga4, "configured", lambda: True)
        monkeypatch.setattr(ga4, "access_token", token)
        monkeypatch.setattr(ga4, "run_people", run_people)
        await cw.judge_week({}, _at("2027-01-11 10:20"), cw.settings())
        week, scope = ("2027-01-04", "2027-01-10"), ("Ukraine", "(not set)")
        assert asked == [("koreanstory.com.ua", "/checkouts/", *week, scope),
                         ("pay.koreanstory.com.ua", "/checkout", *week, scope)]

    @pytest.mark.asyncio
    async def test_the_days_before_our_fix_are_not_counted(self, monkeypatch):
        asked = []

        async def week(first, last):
            asked.append((first.isoformat(), last.isoformat()))
            return 0, 40

        monkeypatch.setattr(cw, "read_week", week)
        verdict = await cw.judge_week({}, _at("2026-12-25 10:20"), cw.settings())
        assert (verdict.status, verdict.summary) == (cw.PENDING, "counts from 25.12.2026")
        await cw.judge_week({}, _at("2026-12-28 10:20"), cw.settings())
        await cw.judge_week({}, _at("2027-01-02 10:20"), cw.settings())
        assert asked == [("2026-12-25", "2026-12-27"), ("2026-12-26", "2027-01-01")]

    @pytest.mark.asyncio
    async def test_without_ga4_the_check_cannot_look(self, monkeypatch):
        monkeypatch.setenv("KS_GA4_PROPERTY_ID", "")
        verdict = await cw.judge_week({}, _at("2027-01-11 10:20"), cw.settings())
        assert verdict.status == cw.UNKNOWN and "not configured" in verdict.summary

    def test_the_bounds_of_both_come_from_the_environment(self, monkeypatch):
        def bounds():
            conf = cw.settings()
            return (conf.chekly_people, conf.chekly_share, conf.week_people, conf.week_share)

        assert bounds() == (3, 25, 10, 4)
        for name, value in (("CHEKLY_PEOPLE", "4"), ("CHEKLY_SHARE", "a third"),
                            ("WEEK_PEOPLE", "15"), ("WEEK_SHARE", "101")):
            monkeypatch.setenv(f"KS_CHECKOUT_{name}", value)
        assert bounds() == (4, 25, 15, 4)


# ─── 8. Our fix for sold-out lines ──────────────────────────────────────────

FIX = "<script>report('ks_zero_line_fix', 1);</script>"


class TestSoldOutLinesFix:
    START = _at("2026-12-28 12:00")

    async def _pages(self, monkeypatch, *pages) -> list[dict]:
        """Every ten minutes the script check reads the next page, and two
        minutes later the fix check judges it. None is a page not read."""
        answers = list(pages)
        asked = []

        def handler(request):
            asked.append(str(request.url))
            page = answers.pop(0)
            return httpx.Response(429) if page is None else httpx.Response(200, text=page)

        monkeypatch.setattr(cw, "_storefront_transport", httpx.MockTransport(handler))
        results = []
        for step in range(len(pages)):
            await cw.run(cw.SCRIPT, now=self.START + 600 * step)
            results.append(await cw.run(cw.ZERO_LINES, now=self.START + 600 * step + 120))
        assert len(asked) == len(pages)  # one request for the two checks
        return results

    @pytest.mark.asyncio
    async def test_two_pages_in_a_row_without_it_make_one_message(self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)
        with_it, without = _page(CHEKLY_BLOCK, FIX), _page(CHEKLY_BLOCK)
        results = await self._pages(monkeypatch, with_it, without, with_it,
                                    without, without, without, with_it)
        assert [r["verdict"] for r in results] == [
            cw.OK, cw.FAIL, cw.OK, cw.FAIL, cw.FAIL, cw.FAIL, cw.OK]
        assert len(out.sent) == 2
        assert out.sent[0].startswith(
            "🛒 Sold-out lines fix: not on the cart page, so Chekly refuses carts with a "
            "sold-out product\n→ in the theme settings, «Korean Story: оплата», tick ")
        assert out.sent[1] == ("✅ Sold-out lines fix works again: on the cart page "
                               "(stood 30 min)")

    @pytest.mark.asyncio
    async def test_a_page_the_shop_refused_is_no_verdict_and_no_second_failure(
            self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)
        results = await self._pages(monkeypatch, _page(CHEKLY_BLOCK), None, None)
        assert [r["verdict"] for r in results] == [cw.FAIL, cw.PENDING, cw.PENDING]
        assert out.sent == []

    @pytest.mark.asyncio
    async def test_another_page_of_the_shop_says_nothing_about_it(self, monkeypatch):
        def handler(request):
            if request.url.path == "/cart":
                return httpx.Response(302, headers={"location": "/password"})
            return httpx.Response(200, text=_page(CHEKLY_BLOCK))

        monkeypatch.setattr(cw, "_storefront_transport", httpx.MockTransport(handler))
        await cw.run(cw.SCRIPT, now=self.START)
        assert (await cw.run(cw.ZERO_LINES, now=self.START + 120))["verdict"] == cw.PENDING

    @pytest.mark.asyncio
    async def test_with_the_script_check_off_nobody_reads_the_page(self, monkeypatch):
        monkeypatch.setenv("KS_CHECKOUT_WATCH_SCRIPT", "off")
        result = await cw.run(cw.ZERO_LINES, now=self.START)
        assert (result["verdict"], result["summary"]) == (
            cw.UNKNOWN, "the Chekly script check is switched off")


# ─── The schedule ───────────────────────────────────────────────────────────

def _registered():
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    return scheduler


class TestTheSchedule:
    def test_each_check_is_its_own_job_every_ten_minutes(self):
        """The seven-day one once a day: it reads whole days."""
        s = _registered()
        bodies = {"checkout_cart_watch": "_run_checkout_cart_watch",
                  "checkout_probe": "_run_checkout_probe",
                  "checkout_orders_watch": "_run_checkout_orders_watch",
                  "checkout_script_watch": "_run_checkout_script_watch",
                  "checkout_begin_watch": "_run_checkout_begin_watch",
                  "checkout_chekly_watch": "_run_checkout_chekly_watch",
                  "checkout_week_watch": "_run_checkout_week_watch",
                  "checkout_zero_lines_watch": "_run_checkout_zero_lines_watch"}
        assert set(bodies) == {check.job_id for check in cw.CHECKS}
        for job_id, body in bodies.items():
            job = s._scheduler.get_job(job_id)
            assert job is not None, job_id
            assert job.func.__wrapped__.__name__ == body
            assert s._trigger_cadence_s(job.trigger) == (
                86_400 if job_id == "checkout_week_watch" else 600)

    def test_the_registered_job_runs_its_check(self, monkeypatch):
        ran = []

        async def fake_run(check, **_):
            ran.append(check.name)
            return {"verdict": "ok"}

        monkeypatch.setattr(cw, "run", fake_run)
        job = _registered()._scheduler.get_job("checkout_orders_watch")
        assert asyncio.run(job.func()) == {"verdict": "ok"}
        assert ran == ["orders"]
