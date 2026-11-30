"""A promotion recorded by itself when an SMS campaign is sent (revision
0040), without a database.

Pinned here, each named by the mutation it kills:

- the draft: the Kyiv date of the send; the end after «до»/«по» or a range,
  by number or by a Ukrainian or Russian genitive month, the first one in
  the 61 days after the start; a date without a year in the start's year or
  the next; the largest percentage in 1..90; Black Friday in the name or the
  text, in three languages;
- the hook: what it records and when it records nothing (a follow-up, no
  accepted message, a campaign not frozen); never a raise — a failing read,
  insert or a slow one is a WARNING naming the campaign; the message in a
  task of its own; both send routes call it after the send is recorded and
  before the answer, and a failing hook leaves that answer as it was;
- the message in three languages, its keyboard and its callbacks, matched
  strictly; written to the Monday question's readers, one render a language;
- the bot's handler: authorised as the Monday question's; [Верно] and
  [Не акция] written through the store port; a second tap says what the
  promotion is; the keyboard goes once it is decided.

The server's half — the CHECK, the hook through the send routes over a real
store, the bot's adapter — is `tests/integration/test_promo_from_sms_pg.py`.
"""
from __future__ import annotations

import ast
import asyncio
import importlib
import logging
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, MagicMock
from zoneinfo import ZoneInfo

import pytest

from core import promo_asks, promo_from_sms, promotions
from core.i18n import LANGUAGES, t
from core.promo_from_sms import CANCELLED, CONFIRMED, MISSING, Tap

KYIV = ZoneInfo("Europe/Kyiv")
ROOT = Path(__file__).resolve().parents[2]
BF_TEXT = "🖤BLACK FRIDAY до -50%! Лише до 30.11 на koreanstory.com.ua"
BF_SENT = datetime(2026, 11, 26, 10, 0, tzinfo=KYIV)
NBSP = " "


def _start(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 12, 0, tzinfo=KYIV)


# ─── The draft ───────────────────────────────────────────────────────────────

class TestTheBlackFridaySend:
    def test_it_is_the_contracts_example(self):
        """The text that went out on 2026-11-26. Kills: «до -50%» read as an
        end date, the discount missed, BLACK FRIDAY in capitals missed."""
        data = promo_from_sms.draft("black-friday-2026-11-26", BF_TEXT, BF_SENT)
        assert data == promotions.PromotionIn(
            name="black-friday-2026-11-26", starts_on=date(2026, 11, 26),
            ends_on=date(2026, 11, 30), kind="black_friday", scope="store",
            discount_pct=Decimal("50.00"), scope_items=(), channels=("sms",),
            sms_campaign="black-friday-2026-11-26", note=promo_from_sms.NOTE,
            source="sms_auto")
        assert promo_from_sms.NOTE == (
            "Заведена автоматически при отправке рассылки. Проверьте даты и скидку.")

    def test_the_start_is_the_kyiv_date_of_the_send(self):
        """00:30 in Kyiv on the 26th is still the 25th in UTC. Kills: the
        UTC date, a day early for every send after midnight."""
        sent = datetime(2026, 11, 25, 22, 30, tzinfo=timezone.utc)
        assert promo_from_sms.draft("bf", "-50%", sent).starts_on == date(2026, 11, 26)

    def test_a_naive_moment_is_refused(self):
        with pytest.raises(ValueError):
            promo_from_sms.draft("bf", "x", datetime(2026, 11, 26, 10))

    def test_the_name_is_cut_to_what_the_table_holds(self):
        data = promo_from_sms.draft("x" * 130, "", BF_SENT)
        assert data.name == "x" * promotions.NAME_MAX and data.sms_campaign == "x" * 130


class TestTheEnd:
    START = date(2026, 11, 26)

    @pytest.mark.parametrize("text,expected", [
        ("до 30.11", date(2026, 11, 30)),
        ("по 30.11", date(2026, 11, 30)),
        ("до 30.11.2026", date(2026, 11, 30)),
        ("до 30.11.26", date(2026, 11, 30)),
        ("до 30/11", date(2026, 11, 30)),
        ("Лише до 30.11!", date(2026, 11, 30)),
        ("только до 30.11", date(2026, 11, 30)),
        ("ДО 30.11", date(2026, 11, 30)),
        ("до 30 листопада", date(2026, 11, 30)),
        ("до 30 ноября", date(2026, 11, 30)),
        ("по 2 грудня", date(2026, 12, 2)),
        ("по 2 декабря 2026", date(2026, 12, 2)),
        ("до 1 ГРУДНЯ", date(2026, 12, 1)),
        ("лише до 30 листопада включно", date(2026, 11, 30)),
        ("з 26 по 30 листопада", date(2026, 11, 30)),
        ("з 26.11 до 30.11", date(2026, 11, 30)),
        ("Знижки 26–30 листопада", date(2026, 11, 30)),
        ("26.11 - 30.11", date(2026, 11, 30)),
        ("до26.11", date(2026, 11, 26)),
    ])
    def test_the_forms_that_end_it(self, text, expected):
        assert promo_from_sms.end_date(text, self.START) == expected

    @pytest.mark.parametrize("text", [
        "Знижки на все!",                  # nothing
        "до -50%",                         # a discount, not a day
        "до 50%",
        "до 23:59",                        # a time
        "додаток 30.11",                   # «до» inside a word
        "подарунок 30.11",
        "30.11",                           # a day that ends nothing
        "до 31.11",                        # no such day
        "до 30.13",
        "по 50 грн",
        "до 30 листопад",                  # a nominative month after a day
    ])
    def test_what_ends_nothing(self, text):
        assert promo_from_sms.end_date(text, self.START) is None

    def test_a_december_send_ends_in_the_next_year(self):
        """«до 5 січня» on 20 December is January the 5th after it. Kills:
        the start's year, a date before the start and so no end at all."""
        assert promo_from_sms.end_date("до 5 січня", date(2026, 12, 20)) == date(2027, 1, 5)
        assert promo_from_sms.end_date("до 05.01", date(2026, 12, 20)) == date(2027, 1, 5)
        assert promo_from_sms.draft(
            "ny", "Лише до 5 січня -20%", _start(date(2026, 12, 20))).ends_on == date(2027, 1, 5)

    def test_a_day_past_61_days_is_passed_over(self):
        """At most 62 days, the first and the last included: the table's
        CHECK. Kills: an insert the CHECK refuses after every such send."""
        start = self.START
        assert promo_from_sms.end_date("до 26.01", start) == start + timedelta(days=61)
        assert promo_from_sms.end_date("до 27.01", start) is None
        assert promo_from_sms.end_date("до 30.11.2027", start) is None

    def test_a_day_before_the_start_is_passed_over(self):
        """With its year it is before the start; without one it is next
        year's, which is past the 61 days. Kills: a promotion ending before
        it starts, refused by the CHECK."""
        assert promo_from_sms.end_date("до 25.11.2026", self.START) is None
        assert promo_from_sms.end_date("до 25.11", self.START) is None

    def test_the_first_one_that_fits_in_the_order_written(self):
        """Kills: the last date, the latest, or the first date whether it
        fits or not."""
        assert promo_from_sms.end_date("до 25.11.2026 і до 30.11, потім до 2.12",
                                       self.START) == date(2026, 11, 30)
        assert promo_from_sms.end_date("по 3 грудня, а знижка до 30.11",
                                       self.START) == date(2026, 12, 3)

    def test_the_start_itself_is_a_day_it_may_end(self):
        assert promo_from_sms.end_date("Тільки сьогодні, до 26.11", self.START) == self.START

    def test_none_found_is_one_day(self):
        data = promo_from_sms.draft("flash", "Знижка 20% на все", BF_SENT)
        assert data.starts_on == data.ends_on == date(2026, 11, 26)


class TestTheDiscount:
    @pytest.mark.parametrize("text,expected", [
        ("-50%", Decimal("50.00")),
        ("−50 %", Decimal("50.00")),                  # a minus sign, a space
        (f"до 50{NBSP}%", Decimal("50.00")),
        ("до 50%", Decimal("50.00")),
        ("-20% на все і до -35% на набори", Decimal("35.00")),
        ("знижка 12,5 %", Decimal("12.50")),
        ("1%", Decimal("1.00")),
        ("90%", Decimal("90.00")),
        ("100% оригінал і 20% знижки", Decimal("20.00")),
    ])
    def test_the_largest_in_one_to_ninety(self, text, expected):
        assert promo_from_sms.discount(text) == expected

    @pytest.mark.parametrize("text", [
        "Знижки!", "100% оригінал", "0%", "95%", "2026%", "", None,
    ])
    def test_none_that_the_table_could_hold(self, text):
        assert promo_from_sms.discount(text) is None

    def test_no_percent_is_null(self):
        assert promo_from_sms.draft("x", "Нова колекція до 30.11", BF_SENT).discount_pct is None


class TestBlackFriday:
    @pytest.mark.parametrize("text", [
        "BLACK FRIDAY", "black friday", "Black-Friday", "#blackfriday", "black_friday_26",
        "Чорна п'ятниця", "ЧОРНА П’ЯТНИЦЯ", "чорна пʼятниця", "до Чорної п'ятниці",
        "на Чорну пятницю", "Черная пятница", "чёрная пятница", "Чёрную пятницу",
        "в Черную Пятницу",
    ])
    def test_every_way_it_is_written(self, text):
        assert promo_from_sms.names_black_friday(text)

    @pytest.mark.parametrize("text", ["friday", "п'ятниця", "black", "чорний чай", "", None])
    def test_what_is_not_it(self, text):
        assert not promo_from_sms.names_black_friday(text)

    def test_the_name_or_the_text(self):
        assert promo_from_sms.draft("black-friday-push", "-30%", BF_SENT).kind == "black_friday"
        assert promo_from_sms.draft("nov-26", "Чорна п'ятниця -30%", BF_SENT).kind == \
            "black_friday"
        assert promo_from_sms.draft("nov-26", "-30% до 30.11", BF_SENT).kind == "other"


# ─── The message ─────────────────────────────────────────────────────────────

def _promotion(promotion_id: int = 12, **over) -> promotions.Promotion:
    data = promo_from_sms.draft("black-friday-2026-11-26", BF_TEXT, BF_SENT)
    from dataclasses import replace

    data = replace(data, **over)
    stamp = datetime(2026, 11, 26, 8, 0, tzinfo=timezone.utc)
    return promotions.Promotion(id=promotion_id, version=1, status="planned",
                                recorded_at=stamp, recorded_by=None, created_at=stamp,
                                data=data)


class TestTheMessage:
    def test_it_is_the_contracts_sentence(self):
        assert promo_from_sms.render("ru", _promotion()) == (
            "Рассылка «black-friday-2026-11-26» ушла. Записал её как акцию: "
            f"с 26 по 30 ноября, скидка до 50{NBSP}%, весь магазин. Верно?")

    def test_in_ukrainian_and_english(self):
        assert promo_from_sms.render("uk", _promotion()) == (
            "Розсилка «black-friday-2026-11-26» пішла. Записав її як акцію: "
            f"з 26 по 30 листопада, знижка до 50{NBSP}%, весь магазин. Вірно?")
        assert promo_from_sms.render("en", _promotion()) == (
            "The SMS campaign “black-friday-2026-11-26” went out. I recorded it as a "
            f"promotion: 26–30 November, up to 50{NBSP}% off, the whole store. Is that right?")

    def test_one_day_and_no_discount(self):
        one = _promotion(ends_on=date(2026, 11, 26), discount_pct=None)
        assert "один день — 26 ноября, скидка не указана" in promo_from_sms.render("ru", one)
        assert "один день — 26 листопада, знижку не вказано" in promo_from_sms.render("uk", one)
        assert "one day, 26 November, no discount stated" in promo_from_sms.render("en", one)

    def test_across_two_months_each_day_has_its_month(self):
        across = _promotion(ends_on=date(2026, 12, 2))
        assert "с 26 ноября по 2 декабря" in promo_from_sms.render("ru", across)
        assert "з 26 листопада по 2 грудня" in promo_from_sms.render("uk", across)
        assert "26 November–2 December" in promo_from_sms.render("en", across)

    def test_a_fraction_is_written_as_each_language_writes_it(self):
        half = _promotion(discount_pct=Decimal("12.50"))
        assert f"скидка до 12,5{NBSP}%" in promo_from_sms.render("ru", half)
        assert f"up to 12.5{NBSP}% off" in promo_from_sms.render("en", half)

    def test_the_campaign_is_escaped(self):
        odd = _promotion(sms_campaign="a<b>&c")
        assert "«a&lt;b&gt;&amp;c»" in promo_from_sms.render("uk", odd)

    @pytest.mark.parametrize("lang", LANGUAGES)
    def test_every_language_has_every_month_in_the_genitive(self, lang):
        """`date.month_gen.*`: «26 листопада», never «26 листопад». Kills: a
        month left untranslated, which `t` would hand back as its key."""
        for month in range(1, 13):
            name = t(f"date.month_gen.{month}", lang)
            assert name and not name.startswith("date."), (lang, month)


class TestTheKeyboard:
    def test_confirm_edit_dismiss_with_edit_a_web_app(self):
        """[Змінити] opens this promotion's form inside Telegram, as the
        Monday question's [Додати] opens the calendar. Kills: a link the page
        does not read, or a plain link where a Web App signs in."""
        (row,) = promo_from_sms.keyboard("uk", 12, "https://ks.example/")["inline_keyboard"]
        assert row == [
            {"text": "Вірно", "callback_data": "psms:ok:12"},
            {"text": "Змінити",
             "web_app": {"url": "https://ks.example/marketing?promotion=12#promotions"}},
            {"text": "Не акція", "callback_data": "psms:no:12"},
        ]

    @pytest.mark.parametrize("lang,labels", [
        ("ru", ["Верно", "Изменить", "Не акция"]),
        ("en", ["Correct", "Edit", "Not a promo"]),
    ])
    def test_the_labels_in_every_language(self, lang, labels):
        (row,) = promo_from_sms.keyboard(lang, 12, "https://ks.example")["inline_keyboard"]
        assert [b["text"] for b in row] == labels

    def test_an_address_telegram_takes_no_web_app_at_is_a_link(self):
        (row,) = promo_from_sms.keyboard("uk", 7, "http://localhost:8080")["inline_keyboard"]
        assert row[1] == {"text": "Змінити",
                          "url": "http://localhost:8080/marketing?promotion=7#promotions"}

    def test_the_sign_in_returns_to_the_form(self):
        """Signed out, the dashboard sends the visitor to /login with the
        page asked for in `next`, query and all (`web.routes.auth.safe_next`),
        and the Mini App's sign-in keeps the #fragment. Kills: an edit link
        whose `?promotion=` the sign-in drops, opening /marketing bare."""
        from web.routes.auth import safe_next

        url = promo_from_sms.edit_url("https://ks.example", 12)
        assert url is not None
        asked = url.removeprefix("https://ks.example").split("#", 1)[0]
        assert safe_next(asked) == "/marketing?promotion=12"

    def test_no_dashboard_no_edit(self):
        (row,) = promo_from_sms.keyboard("uk", 7, "")["inline_keyboard"]
        assert [b["callback_data"] for b in row] == ["psms:ok:7", "psms:no:7"]

    def test_the_monday_questions_add_is_unchanged(self):
        """`link_button` is shared now. Kills: the refactor moving [Додати]."""
        (row,) = promo_asks.keyboard("uk", date(2026, 11, 23),
                                     "https://ks.example")["inline_keyboard"]
        assert row[1] == {"text": "Додати",
                          "web_app": {"url": "https://ks.example/marketing#promotions"}}


class TestTheCallbacks:
    @pytest.mark.parametrize("action", [promo_from_sms.CONFIRM, promo_from_sms.DISMISS])
    @pytest.mark.parametrize("promotion_id", [1, 12, 2 ** 63 - 1])
    def test_it_round_trips_and_the_handlers_pattern_matches_it(self, action, promotion_id):
        import re

        data = promo_from_sms.callback_for(action, promotion_id)
        assert promo_from_sms.parse_callback(data) == (action, promotion_id)
        assert re.match(promo_from_sms.CALLBACK_PATTERN, data)
        assert len(data.encode()) <= promo_from_sms.CALLBACK_MAX_BYTES

    @pytest.mark.parametrize("data", [
        None, "", "psms:ok:", "psms:ok:0", "psms:ok:012", "psms:yes:12", "psms:ok:12 ",
        "psms:ok:-1", "pask:none:2026-11-23", "psms:ok:9223372036854775808",
        "psms:ok:12:x",
    ])
    def test_anything_else_is_refused(self, data):
        assert promo_from_sms.parse_callback(data) is None

    @pytest.mark.parametrize("action,promotion_id", [("maybe", 1), ("ok", 0), ("ok", 2 ** 63)])
    def test_it_makes_none_it_would_refuse(self, action, promotion_id):
        with pytest.raises(ValueError):
            promo_from_sms.callback_for(action, promotion_id)

    def test_the_monday_questions_pattern_takes_none_of_these(self):
        import re

        assert not re.match(promo_asks.CALLBACK_PATTERN, "psms:ok:12")
        assert not re.match(promo_from_sms.CALLBACK_PATTERN, "pask:none:2026-11-23")


# ─── Who is told ─────────────────────────────────────────────────────────────

@pytest.fixture
def told(monkeypatch):
    """`send_admin_message_http` recording each send; the admins 10 and 20,
    10 reading English and 20 Russian; nobody named in the list."""
    sent: List[dict] = []

    async def send(text, parse_mode="HTML", *, token=None, chat_ids=None,
                   reply_markup=None):
        sent.append({"text": text, "chat_ids": list(chat_ids or ()),
                     "reply_markup": reply_markup})
        return len(list(chat_ids or ()))

    # By the module, not its dotted name: `core.config` names the settings
    # object inside the package as well as the module.
    config = importlib.import_module("core.config")
    monkeypatch.setattr("core.telegram_alerts.send_admin_message_http", send)
    monkeypatch.setattr(config, "ADMIN_USER_IDS", {10, 20})
    monkeypatch.setattr(config, "DASHBOARD_URL", "https://ks.example")
    monkeypatch.setattr("core.bot_prefs.read_user_languages",
                        lambda ids, defaults=None: {i: {10: "en", 20: "ru"}[i] for i in ids})
    monkeypatch.delenv(promo_asks.RECIPIENTS_ENV, raising=False)
    return sent


class TestWhoIsTold:
    @pytest.mark.asyncio
    async def test_the_monday_questions_readers_each_in_their_language(self, told):
        delivered = await promo_from_sms.notify(_promotion())
        assert delivered == 2
        by_reader = {tuple(m["chat_ids"]): m for m in told}
        assert set(by_reader) == {(10,), (20,)}
        assert by_reader[(20,)]["text"] == promo_from_sms.render("ru", _promotion())
        assert by_reader[(10,)]["text"] == promo_from_sms.render("en", _promotion())
        assert by_reader[(20,)]["reply_markup"] == promo_from_sms.keyboard(
            "ru", 12, "https://ks.example")

    @pytest.mark.asyncio
    async def test_a_named_reader_the_bot_approves_is_told_too(self, told, monkeypatch):
        monkeypatch.setenv(promo_asks.RECIPIENTS_ENV, "30, 40")
        monkeypatch.setattr(promo_asks, "approved_ids", lambda: {30})
        monkeypatch.setattr("core.bot_prefs.read_user_languages",
                            lambda ids, defaults=None: {i: "uk" for i in ids})
        await promo_from_sms.notify(_promotion())
        (message,) = told
        assert message["chat_ids"] == [10, 20, 30]

    @pytest.mark.asyncio
    async def test_nobody_reached_is_a_warning_and_the_promotion_stays(
            self, told, monkeypatch, caplog):
        async def nobody(*_a, **_k):
            return 0

        monkeypatch.setattr("core.telegram_alerts.send_admin_message_http", nobody)
        with caplog.at_level(logging.WARNING, logger="core.promo_from_sms"):
            assert await promo_from_sms.notify(_promotion()) == 0
        assert "reached nobody" in caplog.text and "black-friday-2026-11-26" in caplog.text

    @pytest.mark.asyncio
    async def test_a_transport_that_raises_is_a_warning(self, told, monkeypatch, caplog):
        async def broken(*_a, **_k):
            raise RuntimeError("telegram is down")

        monkeypatch.setattr("core.telegram_alerts.send_admin_message_http", broken)
        with caplog.at_level(logging.WARNING, logger="core.promo_from_sms"):
            assert await promo_from_sms.notify(_promotion()) == 0
        assert "telegram is down" in caplog.text


# ─── The hook ────────────────────────────────────────────────────────────────

class _Store:
    """What the send's store answers `get_sms_campaign_sent` with."""

    def __init__(self, sent: Optional[dict] = None, raises: Optional[BaseException] = None,
                 delay: float = 0.0):
        self.sent = sent
        self.raises = raises
        self.delay = delay
        self.asked: List[str] = []

    async def get_sms_campaign_sent(self, campaign):
        self.asked.append(campaign)
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.raises is not None:
            raise self.raises
        return self.sent


def _sent(**over) -> Dict[str, Any]:
    out = {"sentAt": BF_SENT, "messageText": BF_TEXT, "followUpOf": None, "accepted": 3}
    out.update(over)
    return out


@pytest.fixture
def hook(monkeypatch):
    """`create_from_sms` recording what it is handed and answering with a
    promotion of id 41 (or None when told), and `notify` recording."""
    state: Dict[str, Any] = {"recorded": [], "notified": [], "answer": "made",
                             "raises": None}

    async def create_from_sms(data, *, conn=None):
        state["recorded"].append(data)
        if state["raises"] is not None:
            raise state["raises"]
        if state["answer"] is None:
            return None
        stamp = datetime.now(timezone.utc)
        return promotions.Promotion(id=41, version=1, status="planned", recorded_at=stamp,
                                    recorded_by=None, created_at=stamp, data=data)

    async def notify(promotion):
        state["notified"].append(promotion.id)
        return 1

    monkeypatch.setattr(promotions, "create_from_sms", create_from_sms)
    monkeypatch.setattr(promo_from_sms, "notify", notify)
    return state


class TestTheHook:
    @pytest.mark.asyncio
    async def test_a_send_records_the_draft_and_tells_the_readers(self, hook):
        made = await promo_from_sms.after_send(_Store(_sent()), "black-friday-2026-11-26")
        await promo_from_sms.settle()
        assert made is not None and made.id == 41
        assert hook["recorded"] == [
            promo_from_sms.draft("black-friday-2026-11-26", BF_TEXT, BF_SENT)]
        assert hook["notified"] == [41]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("sent,why", [
        (_sent(followUpOf="black-friday-2026-11-26"), "a follow-up repeats a promotion"),
        (_sent(accepted=0), "the gateway accepted nothing of it"),
        (_sent(sentAt=None), "it never went"),
        (None, "it is not frozen"),
    ])
    async def test_what_records_nothing(self, hook, sent, why):
        assert await promo_from_sms.after_send(_Store(sent), "bf") is None, why
        assert hook["recorded"] == [] and hook["notified"] == []

    @pytest.mark.asyncio
    async def test_a_campaign_a_promotion_names_tells_nobody(self, hook):
        hook["answer"] = None
        assert await promo_from_sms.after_send(_Store(_sent()), "bf") is None
        await promo_from_sms.settle()
        assert len(hook["recorded"]) == 1 and hook["notified"] == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("where", ["read", "insert"])
    async def test_a_failure_is_a_warning_naming_the_campaign_and_nothing_else(
            self, hook, caplog, where):
        store = _Store(_sent(), raises=RuntimeError("pool closed") if where == "read" else None)
        if where == "insert":
            hook["raises"] = RuntimeError("check violation")
        with caplog.at_level(logging.WARNING, logger="core.promo_from_sms"):
            assert await promo_from_sms.after_send(store, "nov-bf") is None
        (record,) = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert "nov-bf" in record.getMessage()
        assert hook["notified"] == []

    @pytest.mark.asyncio
    async def test_a_store_that_knows_nothing_of_promotions_stops_it(self, hook, caplog):
        """A stand-in store of the send's tests: the hook reads through the
        store first, so it never reaches `core.pg`. Kills: the read moved to
        `core.pg`'s own pool, which a test's loop would leave bound to it."""
        with caplog.at_level(logging.WARNING, logger="core.promo_from_sms"):
            assert await promo_from_sms.after_send(object(), "bf") is None
        assert "AttributeError" in caplog.text and hook["recorded"] == []

    @pytest.mark.asyncio
    async def test_a_slow_one_is_given_up_on(self, hook, monkeypatch, caplog):
        """Bounded, so the send's answer waits at most `RECORD_TIMEOUT_S`.
        Kills: a pool that hands out no connection holding the answer."""
        monkeypatch.setattr(promo_from_sms, "RECORD_TIMEOUT_S", 0.05)
        with caplog.at_level(logging.WARNING, logger="core.promo_from_sms"):
            assert await promo_from_sms.after_send(_Store(_sent(), delay=5), "bf") is None
        assert "TimeoutError" in caplog.text

    @pytest.mark.asyncio
    async def test_the_message_does_not_hold_the_hook(self, hook, monkeypatch):
        """The message goes in a task of its own: the hook is back before it
        is sent. Kills: a slow Telegram holding the send's answer."""
        gate = asyncio.Event()

        async def slow_notify(promotion):
            await gate.wait()
            hook["notified"].append(promotion.id)
            return 1

        monkeypatch.setattr(promo_from_sms, "notify", slow_notify)
        made = await promo_from_sms.after_send(_Store(_sent()), "bf")
        assert made is not None and hook["notified"] == []
        gate.set()
        await promo_from_sms.settle()
        assert hook["notified"] == [41]

    @pytest.mark.asyncio
    async def test_a_cancellation_is_not_swallowed(self, hook):
        """Only failures are: a request cancelled from outside stays
        cancelled."""
        task = asyncio.ensure_future(promo_from_sms.after_send(_Store(_sent(), delay=5), "bf"))
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


# ─── Where the routes call it ────────────────────────────────────────────────

def _route(name: str) -> ast.AsyncFunctionDef:
    tree = ast.parse((ROOT / "web/routes/api/customers.py").read_text(encoding="utf-8"))
    (fn,) = [n for n in ast.walk(tree)
             if isinstance(n, ast.AsyncFunctionDef) and n.name == name]
    return fn


def _calls(fn: ast.AST, attr: str) -> List[ast.Call]:
    return [n for n in ast.walk(fn) if isinstance(n, ast.Call)
            and isinstance(n.func, ast.Attribute) and n.func.attr == attr]


class TestTheRoutesCallIt:
    @pytest.mark.parametrize("route", ["send_sms_campaign", "send_rest_of_sms_campaign"])
    def test_after_the_send_is_recorded_and_before_its_answer(self, route):
        """An awaited statement of its own, its result unused, after the
        final `record_sms_send` and before the answer or the 502 that follows
        it. Kills: the hook before the record (no roster to read), after the
        answer (never reached on a partial send's 502), or its result put in
        the answer."""
        fn = _route(route)
        (hook,) = _calls(fn, "after_send")
        assert isinstance(hook.func, ast.Attribute) and isinstance(hook.func.value, ast.Name)
        assert hook.func.value.id == "promo_from_sms"
        assert [type(a).__name__ for a in hook.args] == ["Name", "Name"]
        assert [a.id for a in hook.args if isinstance(a, ast.Name)] == ["store", "campaign"]
        statement = [n for n in ast.walk(fn) if isinstance(n, ast.Expr)
                     and isinstance(n.value, ast.Await) and n.value.value is hook]
        assert statement, "the hook's result is used"
        recorded = [c for c in _calls(fn, "record_sms_send")
                    if not any(k.arg == "final" for k in c.keywords)]
        (final,) = recorded
        answer = _calls(fn, "_answer_send") or []
        answers = [n for n in ast.walk(fn) if isinstance(n, ast.Call)
                   and isinstance(n.func, ast.Name) and n.func.id == "_answer_send"]
        assert final.lineno < hook.lineno < min(c.lineno for c in answers + answer)
        refusals_after = [n for n in ast.walk(fn) if isinstance(n, ast.Raise)
                          and n.lineno > final.lineno]
        assert all(hook.lineno < r.lineno for r in refusals_after)


class _ClaimingStore:
    """A stand-in for the send, as `tests/integration/test_sms_send_guards_api.py`
    uses, which also answers the hook's read."""

    def __init__(self, sent: Any = None, raises: Optional[BaseException] = None):
        self.targets = [{"buyerId": i, "phone": f"38050{i:07d}", "tier": "ALL"}
                        for i in range(1, 4)]
        self.claimed = False
        self.sent = sent
        self.raises = raises

    async def get_sms_campaign_targets(self, campaign):
        if self.claimed:
            raise ValueError(f"campaign {campaign!r} was already sent")
        self.claimed = True
        return list(self.targets)

    async def release_sms_campaign(self, campaign):
        self.claimed = False

    async def find_sms_send_conflicts(self, campaign):
        return []

    async def record_sms_send(self, campaign, accepted, stoplisted, failed, **kw):
        return {"campaign": campaign, "accepted": len(accepted),
                "stoplisted": len(stoplisted), "failed": len(failed), "notSent": 0}

    async def get_sms_campaign_sent(self, campaign):
        if self.raises is not None:
            raise self.raises
        return self.sent


class TestAFailingHookLeavesTheAnswer:
    """The send through the route, the gateway faked at its transport. The
    answer with the hook failing, and with it recording, is the answer
    without it. Kills: any path by which the hook changes the send's status
    or body."""

    def _send(self, monkeypatch, store) -> Any:
        from fastapi.testclient import TestClient

        from tests.helpers.sms_send_gateway import install_gateway
        from tests.sessions import hardcoded_admin, session_cookie
        from web.main import app
        from web.ratelimit import limiter

        install_gateway(monkeypatch)

        async def get_store():
            return store

        monkeypatch.setattr("web.routes.api.customers.get_store", get_store)
        limiter.reset()
        client = TestClient(app)
        response = client.post(
            "/api/customers/sms-campaigns/bf/send",
            params={"text": BF_TEXT, "confirm_campaign": "bf"},
            headers={"Cookie": session_cookie(hardcoded_admin(), "admin")})
        limiter.reset()
        return response

    def test_failing_recording_and_absent_answer_alike(self, monkeypatch, hook):
        hook["answer"] = "made"
        quiet = AsyncMock(return_value=None)
        with monkeypatch.context() as m:
            m.setattr(promo_from_sms, "after_send", quiet)
            baseline = self._send(m, _ClaimingStore())
        assert baseline.status_code == 200, baseline.text
        quiet.assert_awaited_once()

        failing = self._send(monkeypatch, _ClaimingStore(raises=RuntimeError("down")))
        recording = self._send(monkeypatch, _ClaimingStore(sent=_sent()))
        assert (failing.status_code, failing.json()) == (baseline.status_code, baseline.json())
        assert (recording.status_code, recording.json()) == (
            baseline.status_code, baseline.json())
        assert len(hook["recorded"]) == 1


# ─── The taps ────────────────────────────────────────────────────────────────

def _conflict(status: str, source: str) -> promotions.PromotionConflict:
    current = _promotion()
    from dataclasses import replace

    current = replace(current, status=status, data=replace(current.data, source=source))
    return promotions.PromotionConflict(current.id, "refused", current)


class TestTheTaps:
    @pytest.mark.asyncio
    async def test_confirm_on_the_adapters_connection(self, monkeypatch):
        calls = []

        async def confirm(promotion_id, *, by, conn=None):
            calls.append((promotion_id, by, conn))
            return _promotion()

        monkeypatch.setattr(promotions, "confirm", confirm)
        conn = object()
        assert await promo_from_sms.confirm_tap(conn, promotion_id=12, by_user_id=5) == \
            Tap(CONFIRMED, True)
        assert calls == [(12, 5, conn)]

    @pytest.mark.asyncio
    async def test_dismiss_cancels_only_an_unconfirmed_one(self, monkeypatch):
        calls = []

        async def cancel(promotion_id, *, by, conn=None, unconfirmed_only=False):
            calls.append((promotion_id, by, conn, unconfirmed_only))
            return _promotion()

        monkeypatch.setattr(promotions, "cancel", cancel)
        conn = object()
        assert await promo_from_sms.dismiss_tap(conn, promotion_id=12, by_user_id=5) == \
            Tap(CANCELLED, True)
        assert calls == [(12, 5, conn, True)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tap", ["confirm_tap", "dismiss_tap"])
    @pytest.mark.parametrize("status,source,state", [
        ("planned", "form_from_sms", CONFIRMED),
        ("planned", "form", CONFIRMED),
        ("cancelled", "sms_auto", CANCELLED),
        ("cancelled", "form_from_sms", CANCELLED),
    ])
    async def test_a_decided_one_answers_what_it_is(self, monkeypatch, tap, status, source,
                                                     state):
        async def refused(*_a, **_k):
            raise _conflict(status, source)

        monkeypatch.setattr(promotions, "confirm", refused)
        monkeypatch.setattr(promotions, "cancel", refused)
        assert await getattr(promo_from_sms, tap)(object(), promotion_id=12,
                                                  by_user_id=5) == Tap(state, False)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tap", ["confirm_tap", "dismiss_tap"])
    async def test_an_unknown_one_is_missing(self, monkeypatch, tap):
        async def missing(promotion_id, **_k):
            raise promotions.PromotionNotFound(promotion_id)

        monkeypatch.setattr(promotions, "confirm", missing)
        monkeypatch.setattr(promotions, "cancel", missing)
        assert await getattr(promo_from_sms, tap)(object(), promotion_id=99,
                                                  by_user_id=5) == Tap(MISSING)

    @pytest.mark.parametrize("tap,key", [
        (Tap(CONFIRMED, True), "promo_sms.confirmed"),
        (Tap(CANCELLED, True), "promo_sms.dismissed"),
        (Tap(CONFIRMED, False), "promo_sms.already_confirmed"),
        (Tap(CANCELLED, False), "promo_sms.already_dismissed"),
        (Tap(MISSING), "promo_ask.unknown"),
    ])
    def test_what_the_bot_says(self, tap, key):
        assert promo_from_sms.tap_line("ru", tap) == t(key, "ru")

    def test_the_contracts_lines(self):
        assert promo_from_sms.tap_line("ru", Tap(CONFIRMED, True)) == "Готово: акция в календаре."
        assert promo_from_sms.tap_line("ru", Tap(CANCELLED, True)) == "Убрал из календаря."


# ─── The bot's handler ──────────────────────────────────────────────────────

ADMIN, NAMED, STRANGER = 101, 202, 303
QUESTION = ("Розсилка «bf» пішла. Записав її як акцію: з 26 по 30 листопада, "
            "знижка до 50 %, весь магазин. Вірно?")


@pytest.fixture
def bot(monkeypatch):
    """`promo_sms_callback` as an approved person, with a store that answers
    each tap with `answer` and records what it was asked."""
    from bot import handlers_legacy as h

    asked: List[tuple] = []
    touched: List[int] = []

    class Asks:
        ok = True
        raises: Optional[BaseException] = None
        answer: Optional[Tap] = None

        def available(self):
            return self.ok

        def record_none(self, **kwargs):
            raise AssertionError("the Monday question's answer, not this one")

        def _tap(self, kind, kwargs, default):
            if self.raises is not None:
                raise self.raises
            asked.append((kind, kwargs))
            return self.answer if self.answer is not None else default

        def confirm_from_sms(self, **kwargs):
            return self._tap("confirm", kwargs, Tap(CONFIRMED, True))

        def dismiss_from_sms(self, **kwargs):
            return self._tap("dismiss", kwargs, Tap(CANCELLED, True))

    store = SimpleNamespace(promo_asks=Asks())
    auth: Dict[str, Any] = {"row": {"status": h.database.STATUS_APPROVED}}
    monkeypatch.setattr(h, "is_admin", lambda uid: uid == ADMIN)
    monkeypatch.setattr(h, "ADMIN_USER_IDS", {ADMIN})
    monkeypatch.setattr(h.database, "get_user_auth_status", lambda uid: auth["row"])
    monkeypatch.setattr(h.database, "update_last_activity", touched.append)
    monkeypatch.setattr(h, "_lang", lambda update: "uk")
    monkeypatch.setattr("core.bot_store.get_bot_store", lambda: store)
    monkeypatch.setenv(promo_asks.RECIPIENTS_ENV, str(NAMED))
    return SimpleNamespace(h=h, store=store, asked=asked, auth=auth, touched=touched)


def _tap(user_id, data="psms:ok:12"):
    from telegram import Chat, Message

    message = Message(message_id=1, date=datetime(2026, 11, 26, 8, 5, tzinfo=timezone.utc),
                      chat=Chat(id=user_id, type="private"), text=QUESTION)
    query = MagicMock()
    query.data = data
    query.from_user = MagicMock(id=user_id)
    query.message = message
    query.answer = AsyncMock()
    query.edit_message_text = AsyncMock()
    query.edit_message_reply_markup = AsyncMock()
    update = MagicMock()
    update.callback_query = query
    update.effective_user = MagicMock(id=user_id, username="u", first_name="U", last_name="")
    update.message = None
    return update, query


class TestTheHandler:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("who", [ADMIN, NAMED])
    async def test_correct_confirms_and_the_keyboard_goes(self, bot, who):
        update, query = _tap(who)
        await bot.h.promo_sms_callback(update, None)
        assert bot.asked == [("confirm", {"promotion_id": 12, "by_user_id": who})]
        query.answer.assert_awaited_once_with("Готово: акція в календарі.")
        text = query.edit_message_text.await_args.args[0]
        assert text == f"{QUESTION}\n\n✅ Готово: акція в календарі."
        assert query.edit_message_text.await_args.kwargs["reply_markup"] is None

    @pytest.mark.asyncio
    async def test_not_a_promotion_dismisses(self, bot):
        update, query = _tap(ADMIN, "psms:no:12")
        await bot.h.promo_sms_callback(update, None)
        assert bot.asked == [("dismiss", {"promotion_id": 12, "by_user_id": ADMIN})]
        query.answer.assert_awaited_once_with("Прибрав з календаря.")
        assert query.edit_message_text.await_args.args[0].endswith(
            "✅ Прибрав з календаря.")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data,answer,said", [
        ("psms:ok:12", Tap(CONFIRMED, False), "Вже підтверджено: акція в календарі."),
        ("psms:no:12", Tap(CONFIRMED, False), "Вже підтверджено: акція в календарі."),
        ("psms:ok:12", Tap(CANCELLED, False), "Вже прибрано з календаря."),
        ("psms:no:12", Tap(CANCELLED, False), "Вже прибрано з календаря."),
    ])
    async def test_a_second_tap_says_what_it_is(self, bot, data, answer, said):
        """Another recipient's copy, or a tap twice: decided already, so it
        is answered, not failed, and the keyboard goes. Kills: an error
        alert, or [Не акція] undoing a confirmation."""
        bot.store.promo_asks.answer = answer
        update, query = _tap(NAMED, data)
        await bot.h.promo_sms_callback(update, None)
        query.answer.assert_awaited_once_with(said)
        assert query.edit_message_text.await_args.args[0].endswith(f"✅ {said}")
        assert query.edit_message_text.await_args.kwargs["reply_markup"] is None

    @pytest.mark.asyncio
    async def test_an_approved_person_who_was_not_told_changes_nothing(self, bot):
        update, query = _tap(STRANGER)
        await bot.h.promo_sms_callback(update, None)
        assert bot.asked == []
        query.answer.assert_awaited_once_with(t("promo_ask.not_recipient", "uk"),
                                              show_alert=True)
        query.edit_message_text.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("row", [None, "denied", "pending", "frozen"])
    async def test_an_unapproved_tapper_gets_an_alert_and_the_message_stays(self, bot, row):
        """Authorised as the Monday question is. Kills: a listed id that the
        bot does not approve deciding a promotion."""
        bot.auth["row"] = None if row is None else {"status": row}
        update, query = _tap(NAMED)
        await bot.h.promo_sms_callback(update, None)
        assert bot.asked == []
        query.answer.assert_awaited_once_with(t("promo_ask.not_approved", "uk"),
                                              show_alert=True)
        query.edit_message_text.assert_not_awaited()
        query.edit_message_reply_markup.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_approved_tap_is_activity(self, bot):
        await bot.h.promo_sms_callback(_tap(NAMED)[0], None)
        assert bot.touched == [NAMED]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data", ["psms:ok:0", "psms:maybe:12", "psms:ok:x"])
    async def test_a_callback_it_did_not_send_changes_nothing(self, bot, data):
        update, query = _tap(ADMIN, data)
        await bot.h.promo_sms_callback(update, None)
        assert bot.asked == []
        assert query.answer.await_args.args[0] == t("promo_ask.unknown", "uk")

    @pytest.mark.asyncio
    async def test_a_promotion_that_is_not_there(self, bot):
        bot.store.promo_asks.answer = Tap(MISSING)
        update, query = _tap(ADMIN)
        await bot.h.promo_sms_callback(update, None)
        assert query.answer.await_args.args[0] == t("promo_ask.unknown", "uk")
        query.edit_message_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_sqlite_says_so(self, bot):
        bot.store.promo_asks.ok = False
        update, query = _tap(ADMIN)
        await bot.h.promo_sms_callback(update, None)
        assert bot.asked == []
        assert query.answer.await_args.args[0] == t("promo_ask.unavailable", "uk")

    @pytest.mark.asyncio
    async def test_a_failed_write_keeps_the_buttons(self, bot):
        bot.store.promo_asks.raises = RuntimeError("pool closed")
        update, query = _tap(ADMIN)
        await bot.h.promo_sms_callback(update, None)
        assert query.answer.await_args.args[0] == t("promo_ask.failed", "uk")
        query.edit_message_text.assert_not_awaited()
        query.edit_message_reply_markup.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_message_it_cannot_edit_still_loses_its_keyboard(self, bot):
        update, query = _tap(ADMIN)
        query.edit_message_text.side_effect = RuntimeError("message is too old")
        await bot.h.promo_sms_callback(update, None)
        query.edit_message_reply_markup.assert_awaited_once_with(reply_markup=None)

    def test_the_bot_registers_it_by_the_pattern(self):
        """Kills: the handler written and never registered, or registered on
        a pattern of its own."""
        source = (ROOT / "bot" / "main.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        registered = [
            node for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "CallbackQueryHandler"
            and node.args and isinstance(node.args[0], ast.Attribute)
            and node.args[0].attr == "promo_sms_callback"]
        assert len(registered) == 1
        (call,) = registered
        assert {k.arg: getattr(k.value, "id", None) for k in call.keywords} == {
            "pattern": "PROMO_SMS_PATTERN"}
        assert "from core.promo_from_sms import CALLBACK_PATTERN as PROMO_SMS_PATTERN" in source

    def test_the_facade_exports_it(self):
        import bot.handlers as facade
        from bot import handlers_legacy

        assert facade.promo_sms_callback is handlers_legacy.promo_sms_callback
        assert "promo_sms_callback" in facade.__all__


class TestTheAdapters:
    def test_sqlite_has_no_answer_to_give(self):
        from bot.store_sqlite import SqliteBotStore

        asks = SqliteBotStore().promo_asks
        assert asks.available() is False
        assert asks.confirm_from_sms(promotion_id=1, by_user_id=1) is None
        assert asks.dismiss_from_sms(promotion_id=1, by_user_id=1) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method,tap", [("_confirm_from_sms", "confirm_tap"),
                                            ("_dismiss_from_sms", "dismiss_tap")])
    async def test_postgres_runs_the_tap_on_its_own_pool(self, monkeypatch, method, tap):
        from contextlib import asynccontextmanager

        from bot.store_postgres import PostgresPromoAsks

        conn = object()
        seen = []

        class Pool:
            @asynccontextmanager
            async def acquire(self):
                yield conn

        async def fake(c, *, promotion_id, by_user_id):
            seen.append((c, promotion_id, by_user_id))
            return Tap(CONFIRMED, True)

        monkeypatch.setattr(promo_from_sms, tap, fake)
        asks = PostgresPromoAsks(lambda c: c, Pool())
        assert await getattr(asks, method)(12, 5) == Tap(CONFIRMED, True)
        assert seen == [(conn, 12, 5)]
