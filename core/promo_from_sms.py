"""A promotion recorded by itself when an SMS campaign is sent (revision 0040).

WHY

The promotions calendar (`core/promotions.py`, revision 0039) exists so the
revenue forecast knows a promotion before it starts, and promotions are
usually announced by SMS. Typing each one in by hand is the step that gets
skipped, so the owner agreed on 2026-11-30: when a campaign is sent, the
server records a promotion from it, unconfirmed, and the owner confirms its
days and discount with one tap.

THE TRIGGER

`after_send(store, campaign)` is called by `POST /api/customers/sms-campaigns
/{campaign}/send` and `…/send-rest` once the send is recorded. It records a
promotion when the gateway accepted at least one message of the campaign (its
roster says so), the campaign is not a follow-up (`followUpOf` in its
criteria: a follow-up repeats a promotion already recorded), and no version of
any promotion names the campaign — checked under `PROMOTIONS_LOCK_KEY` by
`core.promotions.create_from_sms`, so a send and its rest cannot both record
one, and nor can a person who typed it in already.

It never changes the send's answer or status. Everything it does is inside
one `try`, bounded by `RECORD_TIMEOUT_S`; a failure — the read, the parse,
the lock, the insert — is a WARNING naming the campaign and nothing else. It
reads the campaign through the store the send used, so a test's stand-in
store that knows nothing of promotions stops it before it reaches Postgres.
The message to the bot's readers goes in a task of its own (`notify`), so a
slow Telegram never holds the send's answer either: if it cannot be sent, the
promotion stays, unconfirmed, and /marketing shows it.

WHAT IS RECORDED (`draft`)

Version 1, planned, source `sms_auto`, nobody's: the campaign's name as the
promotion's name (cut to 120) and as its `sms_campaign`; the whole store;
channel `sms`; `note` asking for a check. From the message as it went out:

- `starts_on`: the Kyiv date of the campaign's `sent_at`;
- `ends_on` (`end_date`): the first date in the text, in the order written,
  that ends something — after «до» or «по» («до 30.11», «по 30.11.2026»,
  «лише до 30 листопада», «только до 30 ноября»), or the second day of a
  range («26–30 листопада», «26.11–30.11») — and lies on `starts_on` or in the
  61 days after it. Months by number or by their Ukrainian or Russian
  genitive name. A date without a year takes the start's year, or the next
  one when that would be before the start (a December send «до 5 січня»).
  None found: one day, `ends_on = starts_on`;
- `discount_pct` (`discount`): the largest percentage in the text between 1
  and 90 («-50%», «−50 %», «до 50%»); none: NULL;
- `kind` (`names_black_friday`): `black_friday` when the name or the text
  says Black Friday — «black friday», «чорна п'ятниця», «черная/чёрная
  пятница», in any case of the letters or of the grammar, any apostrophe or
  none — else `other`.

THE MESSAGE

Right after the promotion is recorded, the Monday question's readers
(`core.promo_asks.audience`: the admins and `KS_PROMO_ASK_RECIPIENTS` the bot
approves) are told, each in their language, through the same transport:
«Рассылка «…» ушла. Записал её как акцию: с 26 по 30 ноября, скидка до 50 %,
весь магазин. Верно?», with [Верно], [Изменить] — the dashboard's /marketing
with this promotion's form open (`?promotion=<id>`), as a Web App the way the
Monday question's [Додати] is — and [Не акция]. Days are written with their
genitive month names here, which `core.i18n` keeps declined
(`date.month_gen.*`), not numerically as elsewhere in the bot.

THE BUTTONS

`psms:ok:<id>` and `psms:no:<id>` (`callback_for`, matched strictly by
`parse_callback`). The bot authorises a tap as it does the Monday question's
(`bot/handlers_legacy.promo_sms_callback`) and writes through its store port,
whose Postgres adapter runs `confirm_tap` or `dismiss_tap` here on its own
connection. [Верно] confirms (`core.promotions.confirm`); [Не акция] cancels
only while the promotion is unconfirmed. A promotion somebody already
confirmed, edited or cancelled is not changed by a tap: the tap is answered
with what it is (`Tap`).
"""
from __future__ import annotations

import asyncio
import html
import logging
import re
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any, Dict, List, NamedTuple, Optional, Set, Tuple

from core import promotions
from core.duckdb_constants import DEFAULT_TZ
from core.filters import EARLIEST_DATE, LATEST_DATE
from core.i18n import EN, RU, UK, normalize, t
from core.promo_asks import audience, link_button

logger = logging.getLogger(__name__)

# How long the send waits for the promotion to be recorded before it answers
# without it. The read and the insert take milliseconds; this bounds a pool
# that cannot hand out a connection, or a lock somebody holds.
RECORD_TIMEOUT_S = 10.0

NOTE = "Заведена автоматически при отправке рассылки. Проверьте даты и скидку."

# Where [Изменить] opens the dashboard: this promotion's form on /marketing.
EDIT_PATH = "/marketing?promotion={id}#promotions"

DISCOUNT_MIN = Decimal(1)


# ─── What the text says ──────────────────────────────────────────────────────

_APOSTROPHES = "'’ʼ‘`´"
_BLACK_FRIDAY = re.compile(
    r"black[\s_-]*friday"
    rf"|ч[оеё]рн\w*[\s_-]*п[{_APOSTROPHES}]?ятниц",
    re.IGNORECASE)

# A number of percent: not part of a longer number before it, at most three
# digits and two decimals, the sign after it, spaced or not.
_PERCENT = re.compile(r"(?<![\d.,])(\d{1,3}(?:[.,]\d{1,2})?)\s*%")


def _month_names() -> Dict[str, int]:
    """Ukrainian and Russian genitive month names, as `core.i18n` declines
    them, to their month."""
    names: Dict[str, int] = {}
    for month in range(1, 13):
        for lang in (UK, RU):
            names[t(f"date.month_gen.{month}", lang).lower()] = month
    return names


_MONTHS = _month_names()
_MONTH_NAMES = "|".join(sorted(map(re.escape, _MONTHS), key=len, reverse=True))

# A day and a month: `30.11`, `30/11`, `30.11.2026`, `30.11.26`; or
# `30 листопада`, `30 ноября 2026`.
_DAY = (
    r"(?:(?P<d>\d{1,2})[./](?P<m>\d{1,2})(?:[./](?P<y>\d{4}|\d{2}))?(?!\d)"
    rf"|(?P<wd>\d{{1,2}})\s+(?P<mn>{_MONTH_NAMES})(?![^\W\d_])(?:\s+(?P<wy>\d{{4}}))?)"
)
# What ends something: «до …» or «по …», a word of its own; or the second day
# of a range, `26–30 листопада`, `26.11 - 30.11`.
_UNTIL = re.compile(rf"(?<![^\W\d_])(?:до|по)\s*{_DAY}", re.IGNORECASE)
_RANGE = re.compile(rf"(?<![\d.,/])\d{{1,2}}(?:[./]\d{{1,2}})?\s*[-–—]\s*{_DAY}",
                    re.IGNORECASE)


def names_black_friday(text: Optional[str]) -> bool:
    """Whether `text` says Black Friday, in English, Ukrainian or Russian."""
    return bool(text) and _BLACK_FRIDAY.search(text or "") is not None


def discount(text: Optional[str]) -> Optional[Decimal]:
    """The largest percentage in `text` between 1 and 90, to two places, or
    None. A percentage outside that is not a discount this table can hold
    («100% оригінал»), and is passed over."""
    found: List[Decimal] = []
    for match in _PERCENT.finditer(text or ""):
        try:
            value = Decimal(match.group(1).replace(",", "."))
        except InvalidOperation:
            continue
        if DISCOUNT_MIN <= value <= promotions.DISCOUNT_MAX:
            found.append(value)
    if not found:
        return None
    return max(found).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _year(raw: Optional[str]) -> Optional[int]:
    if raw is None:
        return None
    return int(raw) + 2000 if len(raw) == 2 else int(raw)


def _on_or_after(day: int, month: int, year: Optional[int], start: date) -> Optional[date]:
    """The date a day and a month name, in `year`; without one, in the
    start's year, or the next when that would be before the start. None for
    a day the calendar does not have."""
    if year is not None:
        try:
            return date(year, month, day)
        except ValueError:
            return None
    for candidate_year in (start.year, start.year + 1):
        try:
            found = date(candidate_year, month, day)
        except ValueError:
            continue
        if found >= start:
            return found
    return None


def end_date(text: Optional[str], starts_on: date) -> Optional[date]:
    """The first date in `text` that ends something (the module docstring)
    and lies in `starts_on`..`starts_on` + 61 days, or None."""
    latest = starts_on + timedelta(days=promotions.SPAN_MAX_DAYS - 1)
    candidates: List[Tuple[int, date]] = []
    for pattern in (_UNTIL, _RANGE):
        for match in pattern.finditer(text or ""):
            if match.group("d") is not None:
                day, month = int(match.group("d")), int(match.group("m"))
                year = _year(match.group("y"))
            else:
                day, month = int(match.group("wd")), _MONTHS[match.group("mn").lower()]
                year = _year(match.group("wy"))
            if not 1 <= month <= 12:
                continue
            found = _on_or_after(day, month, year, starts_on)
            if found is not None and starts_on <= found <= latest:
                candidates.append((match.start(), found))
    return min(candidates)[1] if candidates else None


def draft(campaign: str, text: Optional[str], sent_at: datetime) -> promotions.PromotionIn:
    """The promotion a send of `campaign` with `text` announces, as recorded
    when it is unconfirmed (the module docstring). `sent_at` is the
    campaign's, an aware moment."""
    if sent_at.tzinfo is None:
        raise ValueError("draft needs an aware moment")
    starts_on = sent_at.astimezone(DEFAULT_TZ).date()
    if not EARLIEST_DATE <= starts_on <= LATEST_DATE:
        raise ValueError(f"{starts_on} is outside the dashboard's dates")
    black_friday = names_black_friday(campaign) or names_black_friday(text)
    return promotions.PromotionIn(
        name=campaign.strip()[:promotions.NAME_MAX],
        starts_on=starts_on,
        ends_on=end_date(text, starts_on) or starts_on,
        kind="black_friday" if black_friday else "other",
        scope="store",
        discount_pct=discount(text),
        scope_items=(),
        channels=("sms",),
        sms_campaign=campaign,
        note=NOTE,
        source=promotions.SMS_AUTO,
    )


# ─── The hook ────────────────────────────────────────────────────────────────

# The messages on their way: a task nothing else holds can be collected
# before it runs.
_NOTIFYING: Set["asyncio.Task[int]"] = set()


async def _record(store: Any, campaign: str) -> Optional[promotions.Promotion]:
    sent = await store.get_sms_campaign_sent(campaign)
    if sent is None:
        return None
    if sent["followUpOf"]:
        logger.info("SMS campaign %s follows up %s: no promotion of its own",
                    campaign, sent["followUpOf"])
        return None
    if not sent["accepted"] or sent["sentAt"] is None:
        return None
    promotion = await promotions.create_from_sms(
        draft(campaign, sent["messageText"], sent["sentAt"]))
    if promotion is None:
        logger.info("SMS campaign %s: a promotion names it already, none recorded", campaign)
        return None
    data = promotion.data
    logger.info("Promotion %s recorded from SMS campaign %s, unconfirmed: %s..%s, "
                "discount %s, %s", promotion.id, campaign, data.starts_on, data.ends_on,
                data.discount_pct, data.kind)
    return promotion


async def after_send(store: Any, campaign: str) -> Optional[promotions.Promotion]:
    """Record the promotion a send of `campaign` announces, and tell the
    bot's readers in a task of its own. The promotion, or None when none was
    recorded. Never raises: a failure is a WARNING naming the campaign."""
    try:
        async with asyncio.timeout(RECORD_TIMEOUT_S):
            promotion = await _record(store, campaign)
    except Exception as exc:  # noqa: BLE001 — the send's answer must not change
        logger.warning("SMS campaign %s: no promotion recorded from its send (%s: %s)",
                       campaign, type(exc).__name__, exc)
        return None
    if promotion is not None:
        try:
            task = asyncio.create_task(notify(promotion), name=f"promo_from_sms:{campaign}")
            _NOTIFYING.add(task)
            task.add_done_callback(_NOTIFYING.discard)
        except Exception as exc:  # noqa: BLE001 — the promotion is recorded; the page shows it
            logger.warning("SMS campaign %s: promotion %s recorded, its message not sent "
                           "(%s: %s)", campaign, promotion.id, type(exc).__name__, exc)
    return promotion


async def settle() -> None:
    """Wait for every message `after_send` set on its way in this loop."""
    loop = asyncio.get_running_loop()
    while True:
        mine = [task for task in _NOTIFYING if task.get_loop() is loop and not task.done()]
        if not mine:
            return
        await asyncio.gather(*mine, return_exceptions=True)


# ─── The message ─────────────────────────────────────────────────────────────

def _day_month(day: date, lang: str) -> str:
    return f"{day.day} {t(f'date.month_gen.{day.month}', lang)}"


def dates_phrase(lang: str, first: date, last: date) -> str:
    """«с 26 по 30 ноября», «с 30 ноября по 2 декабря», «один день — 26
    ноября», in `lang`."""
    if first == last:
        return t("promo_sms.one_day", lang, day=_day_month(first, lang))
    same_month = (first.year, first.month) == (last.year, last.month)
    head = str(first.day) if same_month else _day_month(first, lang)
    return t("promo_sms.days", lang, first=head, last=_day_month(last, lang))


def _percent(value: Decimal, lang: str) -> str:
    """50 as `50`, 12.5 as `12,5` (or `12.5` in English)."""
    if value == value.to_integral_value():
        return str(int(value))
    text = format(value.normalize(), "f")
    return text if normalize(lang) == EN else text.replace(".", ",")


def render(lang: str, promotion: promotions.Promotion) -> str:
    """The message about `promotion` in `lang`, as HTML."""
    data = promotion.data
    if data.discount_pct is None:
        said = t("promo_sms.no_discount", lang)
    else:
        said = t("promo_sms.discount", lang, pct=_percent(data.discount_pct, lang))
    return t("promo_sms.recorded", lang,
             campaign=html.escape(data.sms_campaign or data.name),
             dates=dates_phrase(lang, data.starts_on, data.ends_on), discount=said)


def edit_url(dashboard_url: Optional[str], promotion_id: int) -> Optional[str]:
    """Where [Изменить] goes, or None without a dashboard address."""
    base = (dashboard_url or "").strip().rstrip("/")
    return f"{base}{EDIT_PATH.format(id=int(promotion_id))}" if base else None


def keyboard(lang: str, promotion_id: int, dashboard_url: Optional[str]) -> Dict[str, Any]:
    """[Верно], [Изменить] and [Не акция], as the Bot API's `reply_markup`.
    [Изменить] is a Web App over https, a link otherwise, and absent without
    a dashboard address (`core.promo_asks.link_button`)."""
    row: List[Dict[str, Any]] = [
        {"text": t("promo_sms.btn_confirm", lang),
         "callback_data": callback_for(CONFIRM, promotion_id)},
    ]
    url = edit_url(dashboard_url, promotion_id)
    if url:
        row.append(link_button(t("promo_sms.btn_edit", lang), url))
    row.append({"text": t("promo_sms.btn_dismiss", lang),
                "callback_data": callback_for(DISMISS, promotion_id)})
    return {"inline_keyboard": [row]}


async def notify(promotion: promotions.Promotion) -> int:
    """Tell the Monday question's readers about `promotion`, each in their
    language. How many it reached; never raises."""
    from core.bot_prefs import default_language_for, group_by_language
    from core.config import ADMIN_USER_IDS, DASHBOARD_URL
    from core.telegram_alerts import send_admin_message_http

    campaign = promotion.data.sms_campaign
    delivered = 0
    try:
        # `readers` is the whole audience: every send below goes to a bucket
        # of it (`tests/unit/test_alert_recipients.py`).
        readers = audience(ADMIN_USER_IDS)
        defaults = {uid: default_language_for(uid, ADMIN_USER_IDS) for uid in readers}
        for lang, recipients in group_by_language(readers, defaults).items():
            delivered += await send_admin_message_http(
                render(lang, promotion),
                chat_ids=recipients,
                reply_markup=keyboard(lang, promotion.id, DASHBOARD_URL),
            )
    except Exception as exc:  # noqa: BLE001 — the promotion stays; the page shows it
        logger.warning("SMS campaign %s: the message about promotion %s failed (%s: %s)",
                       campaign, promotion.id, type(exc).__name__, exc)
        return delivered
    if not delivered:
        logger.warning("SMS campaign %s: the message about promotion %s reached nobody; "
                       "it stays unconfirmed on /marketing", campaign, promotion.id)
    return delivered


# ─── The buttons ─────────────────────────────────────────────────────────────

CALLBACK_PREFIX = "psms"
CONFIRM = "ok"
DISMISS = "no"
# For the bot's `CallbackQueryHandler`; `parse_callback` is the strict reader.
CALLBACK_PATTERN = r"^psms:(?:ok|no):[1-9]\d{0,18}$"
_CALLBACK = re.compile(r"psms:(ok|no):([1-9]\d{0,18})")
CALLBACK_MAX_BYTES = 64
_ID_MAX = 2 ** 63 - 1

# What a promotion is, as a tap finds it.
CONFIRMED = "confirmed"
CANCELLED = "cancelled"
UNCONFIRMED = "unconfirmed"
MISSING = "missing"


def callback_for(action: str, promotion_id: int) -> str:
    """A button's callback_data, or raise: a keyboard Telegram would refuse
    costs the whole message, not the button."""
    if action not in (CONFIRM, DISMISS):
        raise ValueError(f"no such action {action!r}")
    if not 1 <= int(promotion_id) <= _ID_MAX:
        raise ValueError(f"no such promotion id {promotion_id!r}")
    data = f"{CALLBACK_PREFIX}:{action}:{int(promotion_id)}"
    if len(data.encode("utf-8")) > CALLBACK_MAX_BYTES:
        raise ValueError(f"callback_data too long: {data!r}")
    return data


def parse_callback(data: Any) -> Optional[Tuple[str, int]]:
    """`psms:ok:12` → ("ok", 12); None for anything `callback_for` did not
    make: the whole string, an action it knows, an id a BIGINT holds."""
    if not isinstance(data, str):
        return None
    match = _CALLBACK.fullmatch(data)
    if match is None:
        return None
    promotion_id = int(match.group(2))
    if promotion_id > _ID_MAX:
        return None
    return match.group(1), promotion_id


class Tap(NamedTuple):
    """What a tap found and did: the promotion's state after it, and whether
    this tap is what made it so."""

    state: str
    changed: bool = False


def state_of(promotion: promotions.Promotion) -> str:
    if promotion.status == promotions.CANCELLED:
        return CANCELLED
    if promotions.is_unconfirmed(promotion):
        return UNCONFIRMED
    return CONFIRMED


def _refused(exc: promotions.PromotionConflict) -> Tap:
    return Tap(state_of(exc.current) if exc.current is not None else MISSING)


async def confirm_tap(conn: Any, *, promotion_id: int, by_user_id: int) -> Tap:
    """[Верно], on the bot adapter's connection: confirmed now, or what the
    promotion is when there is nothing to confirm."""
    try:
        await promotions.confirm(promotion_id, by=by_user_id, conn=conn)
    except promotions.PromotionNotFound:
        return Tap(MISSING)
    except promotions.PromotionConflict as exc:
        return _refused(exc)
    return Tap(CONFIRMED, True)


async def dismiss_tap(conn: Any, *, promotion_id: int, by_user_id: int) -> Tap:
    """[Не акция], on the bot adapter's connection: cancelled now while it is
    unconfirmed, or what the promotion is when somebody decided first."""
    try:
        await promotions.cancel(promotion_id, by=by_user_id, conn=conn,
                                unconfirmed_only=True)
    except promotions.PromotionNotFound:
        return Tap(MISSING)
    except promotions.PromotionConflict as exc:
        return _refused(exc)
    return Tap(CANCELLED, True)


_TAP_LINES = {
    (CONFIRMED, True): "promo_sms.confirmed",
    (CANCELLED, True): "promo_sms.dismissed",
    (CONFIRMED, False): "promo_sms.already_confirmed",
    (CANCELLED, False): "promo_sms.already_dismissed",
}


def tap_line(lang: str, tap: Tap) -> str:
    """What the bot says after a tap, in `lang`."""
    key = _TAP_LINES.get((tap.state, tap.changed), "promo_ask.unknown")
    return t(key, lang)
