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


class TestWords:
    """In Russian and in plain words."""

    @pytest.mark.parametrize("check", cw.CHECKS, ids=lambda check: check.name)
    def test_every_check_speaks_russian_and_says_what_to_do(self, check):
        for text in (check.title, check.lever, check.blind_lever):
            assert re.search("[а-яё]{3}", text), text

    def test_nouns_follow_their_numbers(self):
        assert [cw._people(n) for n in (1, 2, 5, 11, 12, 21, 22, 111)] == [
            "1 человек", "2 человека", "5 человек", "11 человек", "12 человек",
            "21 человек", "22 человека", "111 человек"]
        assert [cw._there(n) for n in (0, 1, 3)] == [
            "не было никого", "был 1 человек", "было 3 человека"]
        assert [cw._opened(n) for n in (0, 1, 3, 5)] == [
            "не открылась ни разу", "открылась 1 раз", "открылась 3 раза", "открылась 5 раз"]

    def test_spans(self):
        assert [cw._span(60 * m) for m in (0, 45, 60, 125)] == [
            "0 мин", "45 мин", "1 ч", "2 ч 05 мин"]
        assert [cw._span(86_400 * d) for d in (2, 5, 11, 21, 22)] == [
            "2 дня", "5 дней", "11 дней", "21 день", "22 дня"]


class TestOneIncidentOneMessage:
    @pytest.mark.asyncio
    async def test_confirmed_once_announced_once_recovered_once(self):
        out = Outbox()
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.PROBE, _fail(), now=t, confirm_after=2, send=out)
        assert out.sent == []  # one failure is not yet an incident
        await cw.settle(cw.PROBE, _fail(), now=t + 600, confirm_after=2, send=out)
        await cw.settle(cw.PROBE, _fail(), now=t + 1200, confirm_after=2, send=out)
        assert len(out.sent) == 1 and out.sent[0].startswith("🛒 Пробная корзина: broken")
        assert out.sent[0].splitlines()[-1].startswith("→ ")
        await cw.settle(cw.PROBE, _ok(), now=t + 1800, confirm_after=2, send=out)
        await cw.settle(cw.PROBE, _ok(), now=t + 2400, confirm_after=2, send=out)
        assert len(out.sent) == 2
        assert out.sent[1] == "✅ Пробная корзина: снова в порядке, fine. Не работало 30 мин"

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
    async def test_an_alert_nobody_received_is_sent_again_whatever_the_check_says_next(self):
        # Three of the checks are «not yet» between two failures most of the time.
        out = Outbox(delivered=0)
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.CHEKLY, _fail(), now=t, send=out)
        assert len(out.sent) == 1
        await cw.settle(cw.CHEKLY, cw.Verdict(cw.UNKNOWN, "429"), now=t + 600, send=out)
        out.delivered = 1
        await cw.settle(cw.CHEKLY, cw.Verdict(cw.PENDING, "not yet"), now=t + 1200, send=out)
        assert len(out.sent) == 3 and len(set(out.sent)) == 1
        await cw.settle(cw.CHEKLY, cw.Verdict(cw.PENDING, "not yet"), now=t + 1800, send=out)
        assert len(out.sent) == 3, "it has arrived"
        await cw.settle(cw.CHEKLY, _ok(), now=t + 2400, send=out)
        assert out.sent[3] == "✅ Страница Chekly: сейчас спокойно, fine. Длилось 40 мин"

    @pytest.mark.asyncio
    async def test_a_message_that_waited_long_says_when_it_was(self):
        out = Outbox(delivered=0)
        t = _at("2026-12-10 23:00")
        await cw.settle(cw.CHEKLY, _fail(), now=t, send=out)
        out.delivered = 1
        await cw.settle(cw.CHEKLY, cw.Verdict(cw.PENDING, "not yet"), now=t + 2 * 3600, send=out)
        assert out.sent[1] == out.sent[0] + "\nСообщение опоздало, это было в 23:00 10.12"

    @pytest.mark.asyncio
    async def test_a_failure_told_and_over_while_telegram_was_away_arrives_whole(
            self, monkeypatch, tmp_path):
        monkeypatch.setenv("KS_ALERT_GATE_STATE_DIR", str(tmp_path))
        out = Outbox(delivered=0)
        t = _at("2026-12-10 12:00")
        first = await cw.settle(cw.ORDERS, _fail(), now=t, send=out)
        assert (first["alert"], first["waiting"]) == ("not delivered", 1)
        await cw.settle(cw.ORDERS, _fail(), now=t + 600, send=out)
        await cw.settle(cw.ORDERS, _ok(), now=t + 1200, send=out)
        cw.reset_state()  # a deploy: what waits is in the file
        out.sent.clear()
        out.delivered = 1
        last = await cw.settle(cw.ORDERS, _ok(), now=t + 2400, send=out)
        assert out.sent == [
            "🛒 Заказы с сайта: broken\ndetail\n→ " + cw.ORDERS.lever
            + "\nСообщение опоздало, это было в 12:00",
            "✅ Заказы с сайта: снова в порядке, fine. Не работало 20 мин"]
        assert "waiting" not in last
        await cw.settle(cw.ORDERS, _ok(), now=t + 3000, send=out)
        assert len(out.sent) == 2

    @pytest.mark.asyncio
    async def test_a_message_telegram_never_takes_holds_no_other_and_goes_after_two_days(self):
        sent = []

        async def send(text):
            if "broken" not in text:
                sent.append(text)
            return int("broken" not in text)

        t = _at("2026-12-10 12:00")
        await cw.settle(cw.ORDERS, _fail(), now=t, send=send)
        await cw.settle(cw.ORDERS, _ok(), now=t + 600, send=send)
        assert len(sent) == 1 and sent[0].startswith("✅ Заказы с сайта: снова в порядке")
        for hours, waiting in ((1, 1), (47, 1), (48, None)):
            result = await cw.settle(cw.ORDERS, _ok(), now=t + 3600 * hours, send=send)
            assert result.get("waiting") == waiting

    @pytest.mark.asyncio
    async def test_a_failure_never_confirmed_ends_without_a_word(self):
        out = Outbox()
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.PROBE, _fail(), now=t, confirm_after=2, send=out)
        await cw.settle(cw.PROBE, _ok(), now=t + 600, confirm_after=2, send=out)
        assert out.sent == [] and cw._section(cw.PROBE.name)["incident"] is None

    @pytest.mark.asyncio
    async def test_a_checkout_that_fails_every_other_time_is_one_incident(self):
        out = Outbox()
        t = _at("2026-12-10 12:00")
        steps = [_fail(), _fail(), *[_ok(), _fail()] * 6, _ok(), _ok(), _fail(),
                 _ok(), cw.Verdict(cw.UNKNOWN, "429"), _ok(), _ok(), _ok()]
        for step, verdict in enumerate(steps):
            await cw.settle(cw.PROBE, verdict, now=t + 600 * step, confirm_after=2,
                            clear_after=3, send=out)
        assert len(out.sent) == 2
        # Three good ones in a row end it, and it lasted until the first of them.
        assert out.sent[1] == ("✅ Пробная корзина: снова в порядке, fine. "
                               "Не работало 2 ч 50 мин")

    @pytest.mark.asyncio
    async def test_a_leak_that_doubles_is_told_again(self):
        out = Outbox()
        t = _at("2027-01-10 10:20")
        for day, share in enumerate((4.0, 5.5, 7.9, 8.0, 12.0, 16.1)):
            await cw.settle(cw.WEEK, cw.Verdict(cw.FAIL, f"{share} %", level=share),
                            now=t + 86_400 * day, send=out)
        assert [text.splitlines()[0].rsplit(": ", 1)[1] for text in out.sent] == [
            "4.0 %", "8.0 %", "16.1 %"]
        await cw.settle(cw.WEEK, _ok(), now=t + 86_400 * 6, send=out)
        assert out.sent[3].endswith("сейчас спокойно, fine. Длилось 6 дней")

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
        assert out.sent[0].startswith(
            "👁 Добавление в корзину: бот не может это проверить уже 3 ч, GA4 answered 403\n→ ")
        await cw.settle(cw.CART, cw.Verdict(cw.PENDING, "not yet"),
                        now=t + 200 * 60, blind_minutes=180, send=out)
        assert len(out.sent) == 2
        assert out.sent[1] == ("✅ Добавление в корзину: бот снова это проверяет, "
                               "перерыв был 3 ч 20 мин")

    @pytest.mark.asyncio
    async def test_one_failure_and_then_blindness_is_told_as_blindness(self):
        # The probe fails once, and then the shop refuses the probe itself.
        out = Outbox()
        t = _at("2026-12-10 12:00")
        await cw.settle(cw.PROBE, _fail(), now=t, confirm_after=2, send=out)
        for step in range(1, 40):
            await cw.settle(cw.PROBE, cw.Verdict(cw.UNKNOWN, "429"), now=t + step * 600,
                            confirm_after=2, blind_minutes=180, send=out)
        assert [text.split(":")[0] for text in out.sent] == ["👁 Пробная корзина"]
        # What it sees when it can look again is the second failure in a row.
        await cw.settle(cw.PROBE, _fail(), now=t + 40 * 600, confirm_after=2, send=out)
        assert len(out.sent) == 2 and out.sent[1].startswith("🛒 Пробная корзина: broken")

    @pytest.mark.asyncio
    async def test_a_failure_told_of_can_go_blind_and_that_is_told_too(self):
        unknown = cw.Verdict(cw.UNKNOWN, "429")
        for sees, last in (
                (_ok(), "✅ Заказы с сайта: снова в порядке, fine. Не работало 6 ч 40 мин"),
                (_fail(), "👁 Заказы с сайта: бот снова это проверяет, перерыв был 6 ч 30 мин. "
                          "Сбой остался: broken")):
            cw.reset_state()
            out = Outbox()
            t = _at("2026-12-10 12:00")
            await cw.settle(cw.ORDERS, _fail(), now=t, send=out)
            for step in range(1, 40):
                await cw.settle(cw.ORDERS, unknown, now=t + step * 600, send=out)
            assert [text.split(":")[0] for text in out.sent] == [
                "🛒 Заказы с сайта", "👁 Заказы с сайта"]
            await cw.settle(cw.ORDERS, sees, now=t + 40 * 600, send=out)
            await cw.settle(cw.ORDERS, sees, now=t + 41 * 600, send=out)
            assert out.sent[2:] == [last]

    @pytest.mark.asyncio
    async def test_a_google_that_does_not_answer_is_told_once_for_all_its_checks(self):
        out = Outbox()
        t = _at("2026-12-10 12:00")
        silent = cw.Verdict(cw.UNKNOWN, "нет ответа (HTTP 503)", ga4=True)
        for step in range(30):
            for check in (cw.CART, cw.BEGIN, cw.CHEKLY):
                await cw.settle(check, silent, now=t + step * 600, send=out)
        assert len(out.sent) == 1
        assert out.sent[0].splitlines()[0] == (
            "👁 Google Analytics: бот не видит его данных уже 3 ч, нет ответа (HTTP 503). "
            "Не может проверить: «Добавление в корзину», «Переход к оплате», «Страница Chekly»")
        # What Google has no part in speaks for itself meanwhile.
        for step in range(19):
            await cw.settle(cw.PROBE, cw.Verdict(cw.UNKNOWN, "429"), now=t + step * 600, send=out)
        assert out.sent.pop().startswith("👁 Пробная корзина: бот не может это проверить уже 3 ч")
        # One of them sees again; another, still blind, then speaks for itself.
        await cw.settle(cw.CART, _ok(), now=t + 300 * 60, send=out)
        assert out.sent[1:] == [
            "✅ Google Analytics: бот снова видит его данные, перерыв был 5 ч"]
        await cw.settle(cw.BEGIN, silent, now=t + 300 * 60, send=out)
        await cw.settle(cw.CHEKLY, silent, now=t + 300 * 60, send=out)
        assert len(out.sent) == 3 and out.sent[2].startswith(
            "👁 Google Analytics: бот не видит его данных уже 5 ч, нет ответа (HTTP 503). "
            "Не может проверить: «Переход к оплате», «Страница Chekly»")

    @pytest.mark.asyncio
    async def test_the_state_of_the_version_before_is_read(self):
        # It kept one record for a failure and for blindness.
        out = Outbox()
        t = _at("2026-12-10 12:00")
        cw._section(cw.CART.name)["incident"] = {
            "kind": cw.BLIND, "since": t - 4 * 3600, "alerted_at": t - 3600}
        await cw.settle(cw.CART, cw.Verdict(cw.PENDING, "not yet"), now=t, send=out)
        assert out.sent == [
            "✅ Добавление в корзину: бот снова это проверяет, перерыв был 4 ч"]
        assert cw._section(cw.CART.name)["incident"] is None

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
        assert len(out.sent) == 2 and out.sent[1].startswith("✅ Заказы с сайта: снова")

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
        assert verdict.summary == (f"{st['views']} просмотров товаров и ни одного добавления "
                                   f"за {quiet} мин")
        assert verdict.details[0].startswith("последнее добавление в ")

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
        assert verdict.ga4

    @pytest.mark.asyncio
    async def test_an_answer_without_a_single_view_is_no_look_either(self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)
        answers = [_minutes({3: 5}), *[{}] * 19, _minutes({3: 5})]

        async def realtime(*_):
            return answers.pop(0)

        monkeypatch.setattr(cw, "read_realtime", realtime)
        t = _at("2026-12-10 12:00")
        verdicts = [(await cw.run(cw.CART, now=t + 600 * step))["verdict"] for step in range(21)]
        assert verdicts == [cw.PENDING, *[cw.UNKNOWN] * 19, cw.PENDING]
        assert [text.splitlines()[0] for text in out.sent] == [
            "👁 Добавление в корзину: бот не может это проверить уже 3 ч, в Google Analytics "
            "нет ни одного просмотра товара",
            "✅ Добавление в корзину: бот снова это проверяет, перерыв был 3 ч 10 мин"]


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

    def test_the_last_day_of_the_year_can_end_sooner(self):
        for hours, until, minutes in (((9, 24), 18, 60 + 60), ((9, 24), 24, 420 + 60),
                                      ((9, 15), 18, 60)):
            assert cw.active_minutes(_at("2026-12-31 17:00"), _at("2027-01-01 10:00"),
                                     hours, new_years_eve_until=until) == minutes
        assert cw.active_minutes(_at("2026-12-30 17:00"), _at("2026-12-31 10:00"),
                                 (9, 24), new_years_eve_until=18) == 420 + 60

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
        assert verdict.summary == "ни одного за 4 ч 10 мин"
        assert verdict.details[0] == "последний в 10:00"

    def test_nobody_orders_on_the_last_evening_of_the_year(self):
        # Last winter nobody ordered from six in the evening until the morning.
        verdict, _ = self._judge("2026-12-31 18:05", "2026-12-31 23:50")
        assert verdict.status == cw.OK
        # A shop that stood still from the evening on is told by lunch.
        assert self._judge("2026-12-31 18:05", "2027-01-01 12:50")[0].status == cw.OK
        assert self._judge("2026-12-31 18:05", "2027-01-01 13:00")[0].status == cw.FAIL
        # The evening before is an evening like the others.
        assert self._judge("2026-12-30 18:05", "2026-12-30 22:10")[0].status == cw.FAIL

    def test_an_order_of_another_day_is_named_with_its_day(self):
        verdict, _ = self._judge("2026-12-09 20:32", "2026-12-10 11:00")
        assert (verdict.status, verdict.details[0]) == (cw.FAIL, "последний в 20:32 09.12")

    def test_by_default_the_hour_before_midnight_counts(self):
        # 23-24 brings as many site orders as 09-10 (90 days to 2026-12-10).
        assert cw.ORDERS_HOURS == (9, 24)
        verdict = cw.orders_verdict(
            {"last_order_at": _at("2026-12-10 19:20"), "sync_at": _at("2026-12-10 23:29")},
            {}, now=_at("2026-12-10 23:30"), gap_minutes=240, hours=cw.ORDERS_HOURS)
        assert verdict.status == cw.FAIL
        assert verdict.evidence["active_minutes"] == 250

    def test_an_evening_order_and_a_quiet_night_is_not_a_failure_in_the_morning(self):
        verdict, _ = self._judge("2026-12-09 21:30", "2026-12-10 10:00")
        assert verdict.status == cw.OK  # 90 + 60 daytime minutes

    def test_an_order_sync_that_stopped_is_no_verdict(self):
        verdict, _ = self._judge("2026-12-10 08:00", "2026-12-10 14:00",
                                 synced="2026-12-10 13:00")
        assert verdict.status == cw.UNKNOWN
        assert verdict.summary == "заказы из KeyCRM не загружались 1 ч"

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
        assert verdict.summary == "стоит на странице корзины 2 раза вместо одного"
        assert verdict.details == ("тема shop/main",)

    def test_none_is_a_failure(self):
        verdict = cw.script_verdict(200, _page())
        assert (verdict.status, verdict.summary) == (cw.FAIL, "пропал со страницы корзины")

    def test_a_redirect_inside_the_shop_is_judged_and_named(self):
        verdict = cw.script_verdict(200, _page(), "/password")
        assert verdict.status == cw.FAIL
        assert verdict.details[0] == "вместо корзины открылась /password"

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
        assert verdict.summary == "страница корзины не ответила за 20 секунд"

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
        assert out.sent[0].startswith("🛒 Скрипт Chekly: стоит на странице корзины 2 раза")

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
        assert verdict.status == cw.OK and verdict.summary == "к оплате перешли в 13:48"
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
        assert verdict.summary == ("минут с добавлениями в корзину после последнего "
                                   "перехода: 34 за 34 мин")

    def test_enough_minutes_with_adds_and_long_enough_in_the_day_is_a_failure(self):
        st: dict = {}
        start = _at("2026-12-10 12:00")
        self._judge(_window(_every(2), {29: 2}), st, start)  # the last checkout, 11:31
        verdicts = [self._judge(_window(_every(2)), st, start + 600 * step)
                    for step in range(1, 8)]
        # 30 minutes with an add came at 12:40; 90 daytime minutes at 13:10.
        assert [v.status for v in verdicts] == [cw.PENDING] * 6 + [cw.FAIL]
        fail = verdicts[-1]
        assert fail.summary == "никто не дошёл за 1 ч 38 мин, хотя товары в корзину кладут"
        assert fail.details == ("последний переход в 11:31",)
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
        assert seen["23:50"].summary == ("минут с добавлениями в корзину после последнего "
                                         "перехода: 22 за 1 ч 50 мин")
        assert seen["00:30"].status == cw.PENDING
        assert seen["00:30"].summary == ("минут с добавлениями в корзину после последнего "
                                         "перехода: 30 за 2 ч 30 мин, сообщение придёт "
                                         "после 09:00")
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
        assert out.sent[0].startswith("🛒 Переход к оплате: никто не дошёл за 1 ч 30 мин, ")
        assert out.sent[1] == ("✅ Переход к оплате: снова в порядке, к оплате перешли в 09:06. "
                               "Не работало 9 ч 40 мин")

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
        assert verdict.details == ("переходов нет с 12:00", "последний заказ с сайта в 10:21")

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
            "🛒 Переход к оплате: никто не дошёл за 1 ч 38 мин, хотя товары в корзину кладут\n"
            "последний переход в 11:31\n"
            "→ Положите товар в корзину и нажмите «Оформити замовлення»")
        assert out.sent[1] == ("✅ Переход к оплате: снова в порядке, к оплате перешли в 13:36. "
                               "Не работало 30 мин")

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

    def test_the_daily_request_can_leave_days_out(self):
        week = date(2026, 12, 25), date(2026, 12, 31)
        skip = date(2026, 12, 27), date(2026, 12, 29)
        body = ga4.people_request("shop.example", "/x", *week, self.SCOPE, skip)
        without = [e for e in body["dimensionFilter"]["andGroup"]["expressions"]
                   if "notExpression" in e]
        assert without == [{"notExpression": {"filter": {
            "fieldName": "date", "inListFilter": {"values": ["20261227", "20261229"]}}}}]
        assert "notExpression" not in str(ga4.people_request("shop.example", "/x", *week))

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
        # Openings, not people: who came back for the third time counts three times.
        assert verdict.summary == ("за 2 ч вместо неё 3 раза открылась Shopify, "
                                   "где только PayPal. Chekly открылась 7 раз")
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
        assert verdict.summary == "за 2 ч она открылась 3 раза, Shopify ни разу"

    @pytest.mark.asyncio
    async def test_a_page_nobody_opens_for_fourteen_hours_is_a_page_ga4_has_lost(
            self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)
        readings = [(0, 2), *[(0, 0)] * 90, (0, 3)]

        async def people():
            return readings.pop(0)

        monkeypatch.setattr(cw, "read_people", people)
        for step in range(92):
            if step == 84:
                assert out.sent == [], "the longest quiet night was eleven hours"
            await cw.run(cw.CHEKLY, now=self.NOW + 600 * step)
        assert [text.splitlines()[0] for text in out.sent] == [
            "👁 Страница Chekly: бот не может это проверить уже 14 ч, в Google Analytics нет "
            "ни одного визита на страницу оплаты",
            "✅ Страница Chekly: бот снова это проверяет, перерыв был 15 ч 10 мин"]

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
            "🛒 Страница Chekly: за 2 ч вместо неё 3 раза открылась Shopify, "
            "где только PayPal. Chekly открылась 7 раз\n"
            "последний заказ с сайта в 15:41\n"
            "→ Положите товар в корзину на сайте и нажмите «Оформити замовлення»")
        # Told at 16:30; the last window with somebody sent away, 16:20-16:50,
        # is out of the two hours at 18:30.
        # Calm, not repaired: such a leak pauses for an hour and goes on.
        assert out.sent[1] == ("✅ Страница Chekly: сейчас спокойно, за 2 ч она открылась 8 раз, "
                               "Shopify ни разу. Длилось 2 ч")

    def test_the_alert_names_our_own_fix_when_that_is_off_the_site(self, monkeypatch):
        cw._section(cw.ZERO_LINES.name)["incident"] = {"kind": cw.FAIL, "since": self.NOW}
        assert self._runs((3, 3)).details == (
            "с сайта пропал наш обход, скорее всего дело в этом",)
        monkeypatch.setenv("KS_CHECKOUT_WATCH_ZERO_LINES", "off")
        assert self._runs((3, 3)).details == ()

    def test_the_orders_alert_says_whether_chekly_sends_people_away(self):
        assert cw._others_line() == "остальные проверки сбоев не видят"
        cw._section(cw.CHEKLY.name)["incident"] = {"kind": cw.FAIL, "since": self.NOW}
        assert cw._others_line() == "сбой видит и «Страница Chekly»"
        # A check that cannot look does not see that all is well.
        cw._section(cw.CART.name)["unknown_since"] = self.NOW
        assert cw._others_line() == ("сбой видит и «Страница Chekly» · "
                                     "сейчас бот не может проверить: «Добавление в корзину»")


# ─── 7. The same over seven days ────────────────────────────────────────────

class TestSentAwayOverAWeek:
    def _judge(self, away: int, there: int) -> cw.Verdict:
        return cw.week_verdict(away, there, first=date(2027, 1, 4), last=date(2027, 1, 10),
                               min_people=cw.WEEK_PEOPLE, min_share=cw.WEEK_SHARE)

    def test_it_takes_enough_people_and_a_share_of_the_buyers(self):
        verdict = self._judge(10, 250)
        assert verdict.status == cw.FAIL
        assert verdict.summary == ("10 человек (4,0%) попали вместо неё на Shopify, "
                                   "где только PayPal. На Chekly было 250 человек")
        assert verdict.details == ("04.01 – 10.01",)
        assert self._judge(9, 100).status == cw.PENDING
        assert self._judge(12, 400).status == cw.PENDING
        assert (verdict.level, self._judge(20, 40).level) == (4.0, 50.0)

    def test_the_week_is_calm_well_under_either_bound(self):
        assert self._judge(6, 60).status == cw.OK
        assert self._judge(7, 100).status == cw.PENDING
        assert self._judge(20, 1000).status == cw.OK
        assert self._judge(0, 40).status == cw.OK

    def test_a_week_with_nobody_on_chekly_s_page_is_no_week(self):
        # Seven days without one visit to the checkout: GA4 has lost the page.
        for away in (0, 10):
            assert self._judge(away, 0).status == cw.UNKNOWN

    @pytest.mark.asyncio
    async def test_a_week_near_the_bound_is_not_told_every_morning(self, monkeypatch):
        out = Outbox()
        monkeypatch.setattr(cw, "_send", out)
        weeks = [(11, 250), (9, 250), (11, 250), (8, 250), (6, 250)]

        async def week(*_):
            return weeks.pop(0)

        monkeypatch.setattr(cw, "read_week", week)
        for day in range(5):
            for hour in range(11):  # 10:20 to 20:20: the job comes every hour
                await cw.run(cw.WEEK, now=_at("2027-01-11 10:20") + 86_400 * day + 3600 * hour)
        assert weeks == []  # and counts once a day
        assert [text.split(":")[0] for text in out.sent] == [
            "🛒 Страница Chekly за неделю", "✅ Страница Chekly за неделю"]
        assert out.sent[1] == ("✅ Страница Chekly за неделю: сейчас спокойно, 6 человек (2,4%) "
                               "попали вместо неё на Shopify, где только PayPal. На Chekly было "
                               "250 человек. Длилось 4 дня")

    @pytest.mark.asyncio
    async def test_a_google_that_refuses_costs_an_hour_and_not_a_day(self, monkeypatch):
        answers = [ga4.GA4Unavailable("503"), KeyError("boom"), (0, 40), (0, 40)]

        async def week(*_):
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        monkeypatch.setattr(cw, "read_week", week)
        ran = [await cw.run(cw.WEEK, now=_at(f"2027-01-{day} {hour}:20"))
               for day in (11, 12) for hour in range(10, 14)]
        assert [r.get("verdict") or r["reason"] for r in ran] == [
            cw.UNKNOWN, cw.UNKNOWN, cw.OK, "counted_today",
            cw.OK, "counted_today", "counted_today", "counted_today"]

    @pytest.mark.asyncio
    async def test_a_message_that_did_not_arrive_goes_an_hour_later(self, monkeypatch):
        out = Outbox(delivered=0)
        monkeypatch.setattr(cw, "_send", out)

        async def week(*_):
            return 11, 250

        monkeypatch.setattr(cw, "read_week", week)
        t = _at("2027-01-11 10:20")
        await cw.run(cw.WEEK, now=t)
        out.delivered = 1
        await cw.run(cw.WEEK, now=t + 3600)
        assert out.sent[1:] == [out.sent[0] + "\nСообщение опоздало, это было в 10:20"]
        assert (await cw.run(cw.WEEK, now=t + 7200))["reason"] == "counted_today"

    @pytest.mark.asyncio
    async def test_a_day_the_live_check_told_of_is_left_out(self, monkeypatch):
        """A four-hour outage would otherwise be told again next morning, after
        it is over, and hide a leak that begins later in the same week."""
        asked = []

        async def week(first, last, skip):
            asked.append([f"{day:%d.%m}" for day in (first, last, *skip)])
            return 12, 250

        monkeypatch.setattr(cw, "read_week", week)
        cw.chekly_verdict(3, 1, cw._section(cw.CHEKLY.name), now=_at("2027-01-08 00:40"),
                          min_people=3, min_share=25)  # its two hours began on the 7th
        verdict = await cw.judge_week({}, _at("2027-01-11 10:20"), cw.settings())
        assert asked == [["04.01", "10.01", "07.01", "08.01"]]
        assert verdict.summary == (
            "12 человек (4,8%) попали вместо неё на Shopify, где только PayPal. На Chekly было "
            "250 человек (без 07.01, 08.01: о сбое тогда бот уже писал)")
        cw._section(cw.CHEKLY.name)["days"] = [f"2027-01-{day:02d}" for day in range(4, 11)]
        verdict = await cw.judge_week({}, _at("2027-01-11 10:20"), cw.settings())
        assert verdict.status == cw.PENDING
        assert len(asked) == 1  # no day is left to ask about

    @pytest.mark.asyncio
    async def test_it_asks_for_seven_whole_days_by_address(self, monkeypatch):
        asked = []

        async def token(_client):
            return "t"

        async def run_people(_client, _token, host, path, start, end, countries, skip):
            asked.append((host, path, start.isoformat(), end.isoformat(), countries))
            assert skip == ()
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

        async def week(first, last, _skip):
            asked.append((first.isoformat(), last.isoformat()))
            return 0, 40

        monkeypatch.setattr(cw, "read_week", week)
        verdict = await cw.judge_week({}, _at("2026-12-25 10:20"), cw.settings())
        assert (verdict.status, verdict.summary) == (cw.PENDING, "считает с 25.12.2026")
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
            "🛒 Наш обход для Chekly: пропал со страницы корзины. Корзины с распроданным "
            "товаром Chekly снова не откроет\n→ Проверьте галочку в настройках темы: ")
        assert out.sent[1] == ("✅ Наш обход для Chekly: снова в порядке, стоит на странице "
                               "корзины. Не работало 30 мин")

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
    async def test_the_cart_under_a_language_s_address_is_the_cart(self, monkeypatch):
        def handler(request):
            if request.url.path == "/cart":
                return httpx.Response(302, headers={"location": "/uk/cart"})
            return httpx.Response(200, text=_page(CHEKLY_BLOCK))

        monkeypatch.setattr(cw, "_storefront_transport", httpx.MockTransport(handler))
        await cw.run(cw.SCRIPT, now=self.START)
        assert (await cw.run(cw.ZERO_LINES, now=self.START + 120))["verdict"] == cw.FAIL

    @pytest.mark.asyncio
    async def test_with_the_script_check_off_nobody_reads_the_page(self, monkeypatch):
        monkeypatch.setenv("KS_CHECKOUT_WATCH_SCRIPT", "off")
        result = await cw.run(cw.ZERO_LINES, now=self.START)
        assert (result["verdict"], result["summary"]) == (
            cw.UNKNOWN, "выключена проверка скрипта Chekly")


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
        """The seven-day one every hour from 10:20 to 20:20, until it has
        counted that day."""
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
                14 * 3600 if job_id == "checkout_week_watch" else 600)

    @pytest.mark.parametrize("check", cw.CHECKS, ids=lambda check: check.name)
    def test_each_registered_job_runs_its_own_check(self, monkeypatch, check):
        ran = []

        async def fake_run(asked, **_):
            ran.append(asked.name)
            return {"verdict": "ok"}

        monkeypatch.setattr(cw, "run", fake_run)
        job = _registered()._scheduler.get_job(check.job_id)
        assert asyncio.run(job.func()) == {"verdict": "ok"}
        assert ran == [check.name]
