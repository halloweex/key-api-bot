"""Three languages, one string table.

Small enough not to need gettext: no extraction step, no .po files to keep in
sync with the code, no compile stage in the Docker build. A dict of keys to
translations is inspectable, diffable, and testable — and a test can assert
that every key carries every language, which is the one guarantee a translation
system actually owes you.

A missing key or a missing language falls back to English rather than raising.
A report that arrives with one English line in it is a blemish; a report that
does not arrive because a translator forgot a key is a failure.

**Flags are deliberately absent from the language picker.** This is a Ukrainian
company, and putting a Russian flag in its internal tooling is not a neutral
act. Languages have names; the names are enough.
"""
from __future__ import annotations

from typing import Dict, Optional, Tuple

EN = "en"
UK = "uk"
RU = "ru"

LANGUAGES: Tuple[str, ...] = (EN, UK, RU)
DEFAULT_LANGUAGE = EN

LANGUAGE_NAMES: Dict[str, str] = {
    EN: "English",
    UK: "Українська",
    RU: "Русский",
}

# English groups thousands with a comma; Ukrainian and Russian use a space.
# Non-breaking, so "₴ 968 638" never wraps mid-number in a Telegram bubble.
_GROUP_SEPARATOR: Dict[str, str] = {EN: ",", UK: " ", RU: " "}


def normalize(language: Optional[str]) -> str:
    """The nearest supported language, or English.

    Accepts what Telegram hands over in `language_code` too — "uk-UA", "ru",
    "en-GB" — so a first-time user can be met in their own language before
    they have set anything.
    """
    if not language:
        return DEFAULT_LANGUAGE
    code = language.strip().lower().replace("_", "-").split("-")[0]
    return code if code in LANGUAGES else DEFAULT_LANGUAGE


def has_key(key: str) -> bool:
    """Whether the table carries `key` at all, for a caller with a fallback."""
    return key in _STRINGS


def t(key: str, language: str = DEFAULT_LANGUAGE, **fmt) -> str:
    """The translation for `key`, formatted with `fmt`.

    Never raises on a missing key, a missing language, or a placeholder the
    translation does not use — the worst case is an untranslated or unformatted
    line, which still carries the number it was there to carry.
    """
    entry = _STRINGS.get(key)
    if entry is None:
        return key
    text = entry.get(normalize(language)) or entry.get(DEFAULT_LANGUAGE) or key
    if not fmt:
        return text
    try:
        return text.format(**fmt)
    except (KeyError, IndexError, ValueError):
        return text


def fmt_int(value: float, language: str = DEFAULT_LANGUAGE) -> str:
    """A whole number with the thousands separator the language expects."""
    return f"{value:,.0f}".replace(",", _GROUP_SEPARATOR.get(normalize(language), ","))


def fmt_money(value: float, language: str = DEFAULT_LANGUAGE) -> str:
    """Hryvnia, spaced away from the digits.

    DejaVu sets ₴ tight against a following digit and the two read as one
    glyph; the space is what keeps ₴968 from looking like a single character.
    """
    return f"₴ {fmt_int(value, language)}"


def fmt_window(start, end, language: str = DEFAULT_LANGUAGE) -> str:
    """The reported week as `18.05 – 24.05.2026`.

    Numeric on purpose. Month names in Ukrainian and Russian inflect — a date
    takes the genitive ("24 травня", not "травень") — so a table of month names
    is a table of wrong month names unless it carries a case per position. The
    numbers say the same thing in every language and cannot be declined wrong.
    """
    return f"{start.strftime('%d.%m')} – {end.strftime('%d.%m.%Y')}"


# ─── The table ──────────────────────────────────────────────────────────────
#
# Keys are namespaced by surface: `report.*` is the weekly message and its
# card, `settings.*` is the bot's settings screen.

_STRINGS: Dict[str, Dict[str, str]] = {
    # ── The weekly report ──
    "report.title": {
        EN: "Weekly report",
        UK: "Тижневий звіт",
        RU: "Недельный отчёт",
    },
    "report.revenue": {EN: "Revenue", UK: "Виручка", RU: "Выручка"},
    "report.orders": {EN: "Orders", UK: "Замовлення", RU: "Заказы"},
    "report.avg_check": {EN: "Avg check", UK: "Серед. чек", RU: "Сред. чек"},
    "report.flat": {EN: "≈ flat", UK: "≈ без змін", RU: "≈ без изменений"},
    "report.no_base": {EN: "—", UK: "—", RU: "—"},

    "report.vs_average": {
        EN: "vs {weeks}-week average",
        UK: "проти середнього за {weeks} тиж.",
        RU: "против среднего за {weeks} нед.",
    },
    "report.vs_last_year": {
        EN: "vs same week {year}",
        UK: "проти того ж тижня {year}",
        RU: "против той же недели {year}",
    },
    "report.normal_range": {
        EN: "Inside the normal range",
        UK: "У межах норми",
        RU: "В пределах нормы",
    },
    "report.unusually_high": {
        EN: "Unusually high",
        UK: "Незвично високо",
        RU: "Необычно высоко",
    },
    "report.unusually_low": {
        EN: "Unusually low",
        UK: "Незвично низько",
        RU: "Необычно низко",
    },
    "report.over_weeks": {
        EN: "over {weeks}w",
        UK: "за {weeks} тиж.",
        RU: "за {weeks} нед.",
    },

    "report.what_moved": {
        EN: "What moved",
        UK: "Що зрушило",
        RU: "Что сдвинулось",
    },
    "report.revenue_wow": {
        EN: "Revenue {delta} week on week",
        UK: "Виручка {delta} тиждень до тижня",
        RU: "Выручка {delta} неделя к неделе",
    },
    "report.lever_orders": {
        EN: ": order count, not basket size",
        UK: ": кількість замовлень, а не чек",
        RU: ": количество заказов, а не чек",
    },
    "report.lever_basket": {
        EN: ": basket size, not order count",
        UK: ": чек, а не кількість замовлень",
        RU: ": чек, а не количество заказов",
    },
    "report.effect_orders": {
        EN: "order count",
        UK: "кількість замовлень",
        RU: "количество заказов",
    },
    "report.effect_check": {
        EN: "avg check",
        UK: "середній чек",
        RU: "средний чек",
    },

    "report.new_orders": {
        EN: "Orders from new customers",
        UK: "Замовлення від нових клієнтів",
        RU: "Заказы от новых клиентов",
    },
    "report.repeat_orders": {
        EN: "Repeat orders",
        UK: "Повторні замовлення",
        RU: "Повторные заказы",
    },

    # Which half of the order count moved, in orders rather than in a share
    # of a difference: "5% of the drop" made a reader ask 5% of what, and the
    # answer was a number they could not see. These are the numbers.
    "report.orders_split_drop": {
        EN: "Orders are down by {total}: repeat {repeat}, new customers {new}.",
        UK: "Замовлень менше на {total}: повторних {repeat}, від нових клієнтів {new}.",
        RU: "Заказов меньше на {total}: повторных {repeat}, от новых клиентов {new}.",
    },
    "report.orders_split_gain": {
        EN: "Orders are up by {total}: repeat {repeat}, new customers {new}.",
        UK: "Замовлень більше на {total}: повторних {repeat}, від нових клієнтів {new}.",
        RU: "Заказов больше на {total}: повторных {repeat}, от новых клиентов {new}.",
    },
    "report.top_movers": {
        EN: "Top movers vs previous week",
        UK: "Найбільші зрушення проти минулого тижня",
        RU: "Наибольшие сдвиги против прошлой недели",
    },
    "report.movers_share": {
        EN: "These {count} are {share}% of the week's product-revenue move",
        UK: "Ці {count} дають {share}% усього руху виручки за товарами",
        RU: "Эти {count} дают {share}% всего движения выручки по товарам",
    },
    "report.open_dashboard": {
        EN: "Open the dashboard",
        UK: "Відкрити дашборд",
        RU: "Открыть дашборд",
    },

    # ── The rich form of the report (Bot API 10.1+): table headers and the
    # one row the caption spelled out as two lines ──
    "report.col_week": {EN: "week", UK: "тиждень", RU: "неделя"},
    "report.col_vs_prev": {EN: "vs prev.", UK: "до минулого", RU: "к прошлой"},
    "report.new_repeat": {
        EN: "New / repeat",
        UK: "Нові / повторні",
        RU: "Новые / повторные",
    },
    "report.by_day": {EN: "By day", UK: "По днях", RU: "По дням"},
    "report.note_z": {
        EN: "An ordinary week: |z| < 1.5. This week z = {z}, σ = {sigma} over {weeks} weeks.",
        UK: "Звичайний тиждень: |z| < 1.5. Цього тижня z = {z}, σ = {sigma} за {weeks} тиж.",
        RU: "Обычная неделя: |z| < 1.5. На этой неделе z = {z}, σ = {sigma} за {weeks} нед.",
    },
    "report.howto": {
        EN: "How to read this report",
        UK: "Як читати цей звіт",
        RU: "Как читать этот отчёт",
    },
    # The one word the formulas need that no other key carries. The LaTeX
    # itself is composed in code: braces in this table read as placeholders.
    "report.f_mean": {EN: "Mean", UK: "Середнє", RU: "Среднее"},
    "report.howto_split": {
        EN: "So a change splits into “more or fewer orders” and “a bigger or smaller check” with nothing left over. The part behind ≥ 60% is marked.",
        UK: "Тому зміна ділиться на «більше чи менше замовлень» і «більший чи менший чек» без залишку. Виділено те, що дає ≥ 60%.",
        RU: "Поэтому изменение делится на «заказов больше или меньше» и «чек больше или меньше» без остатка. Выделено то, что даёт ≥ 60%.",
    },
    "report.howto_normal": {
        EN: "An ordinary week: {rule}, where {formula}",
        UK: "Звичайний тиждень: {rule}, де {formula}",
        RU: "Обычная неделя: {rule}, где {formula}",
    },
    "report.howto_days": {
        EN: "Each day is compared with the same weekday a week earlier.",
        UK: "Кожен день порівнюється з тим самим днем тижня тиждень тому.",
        RU: "Каждый день сравнивается с тем же днём недели неделю назад.",
    },
    "report.howto_products": {
        EN: "Products are ranked by hryvnia moved, not by percent.",
        UK: "Товари ранжовані за гривнями зміни, не за відсотками.",
        RU: "Товары ранжированы по гривнам изменения, не по процентам.",
    },
    # ── Plain words for the rich form: what a reader who is not an analyst
    # needs to be told, in sentences ──
    "report.sales_type.retail": {EN: "Retail", UK: "Роздріб", RU: "Розница"},
    "report.sales_type.b2b": {EN: "Wholesale", UK: "Гурт", RU: "Опт"},
    "report.sales_type.internal": {EN: "Internal", UK: "Внутрішні", RU: "Внутренние"},
    "report.sales_type.exhibition": {EN: "Exhibition", UK: "Виставка", RU: "Выставка"},
    "report.sales_type.offline": {
        EN: "Offline store", UK: "Офлайн-магазин", RU: "Офлайн-магазин",
    },
    "report.sales_type.all": {EN: "All sales", UK: "Усі продажі", RU: "Все продажи"},
    "report.summary_normal": {EN: "An ordinary week.", UK: "Звичайний тиждень.", RU: "Обычная неделя."},
    "report.summary_high": {EN: "An unusually strong week.", UK: "Незвично сильний тиждень.", RU: "Необычно сильная неделя."},
    "report.summary_low": {EN: "An unusually weak week.", UK: "Незвично слабкий тиждень.", RU: "Необычно слабая неделя."},
    "report.summary_revenue": {
        EN: "Revenue {revenue}: {clauses}.",
        UK: "Виручка {revenue}: {clauses}.",
        RU: "Выручка {revenue}: {clauses}.",
    },
    "report.clause_vs_prev": {EN: "{delta} vs last week", UK: "{delta} до минулого тижня", RU: "{delta} к прошлой неделе"},
    "report.clause_vs_avg": {
        EN: "{delta} vs the {weeks}-week average",
        UK: "{delta} до середньої за {weeks} тиж.",
        RU: "{delta} к средней за {weeks} нед.",
    },
    "report.clause_vs_ly": {
        EN: "{delta} vs the same week of {year}",
        UK: "{delta} до того ж тижня {year}",
        RU: "{delta} к той же неделе {year}",
    },
    "report.lever_orders_down": {EN: "there were fewer orders", UK: "замовлень стало менше", RU: "заказов стало меньше"},
    "report.lever_orders_up": {EN: "there were more orders", UK: "замовлень стало більше", RU: "заказов стало больше"},
    "report.lever_check_down": {EN: "the average check fell", UK: "середній чек знизився", RU: "средний чек снизился"},
    "report.lever_check_up": {EN: "the average check rose", UK: "середній чек зріс", RU: "средний чек вырос"},
    "report.why_lever_orders": {
        EN: "Mainly, {lever}, and the average check barely moved.",
        UK: "Головне: {lever}, середній чек змінився слабко.",
        RU: "Главное: {lever}, средний чек изменился слабо.",
    },
    "report.why_lever_check": {
        EN: "Mainly, {lever}, and the number of orders barely moved.",
        UK: "Головне: {lever}, кількість замовлень змінилася слабко.",
        RU: "Главное: {lever}, число заказов изменилось слабо.",
    },
    "report.why_both": {
        EN: "Both the number of orders and the average check moved.",
        UK: "Зрушили і кількість замовлень, і середній чек.",
        RU: "Сдвинулись и число заказов, и средний чек.",
    },
    "report.why_title": {EN: "Why revenue changed", UK: "Чому змінилася виручка", RU: "Почему выручка изменилась"},
    "report.why_delta": {EN: "{delta} vs last week:", UK: "{delta} до минулого тижня:", RU: "{delta} к прошлой неделе:"},
    "report.effect_orders_down": {EN: "fewer orders", UK: "менше замовлень", RU: "меньше заказов"},
    "report.effect_orders_up": {EN: "more orders", UK: "більше замовлень", RU: "больше заказов"},
    "report.effect_check_down": {EN: "lower average check", UK: "нижчий середній чек", RU: "ниже средний чек"},
    "report.effect_check_up": {EN: "higher average check", UK: "вищий середній чек", RU: "выше средний чек"},
    "report.fig_days": {
        EN: "This week in dark against the same weekday last week; orders under each day",
        UK: "Цей тиждень темним проти того ж дня минулого тижня; під днем: замовлення",
        RU: "Эта неделя тёмным против того же дня прошлой; под днём: заказы",
    },
    "report.fig_why": {
        EN: "How {delta} came about",
        UK: "З чого склалося {delta}",
        RU: "Из чего сложилось {delta}",
    },
    "report.table_days": {EN: "Day table", UK: "Таблиця по днях", RU: "Таблица по дням"},
    "report.fig_channels": {
        EN: "Revenue by channel: this week filled, last week outlined",
        UK: "Виручка за каналами: цей тиждень заливкою, минулий контуром",
        RU: "Выручка по каналам: эта неделя заливкой, прошлая контуром",
    },
    "report.table_channels": {EN: "Channel table", UK: "Таблиця за каналами", RU: "Таблица по каналам"},
    "report.col_this_week": {EN: "this week", UK: "цей тиждень", RU: "эта неделя"},
    "report.col_last_week": {EN: "last week", UK: "минулий", RU: "прошлая"},
    "report.col_change": {EN: "change", UK: "зміна", RU: "изменение"},
    "report.col_week_ago": {EN: "a week ago", UK: "тиждень тому", RU: "неделю назад"},
    "report.avg_check_full": {EN: "Average check", UK: "Середній чек", RU: "Средний чек"},
    "report.movers_title_plain": {
        EN: "Products that moved revenue most",
        UK: "Товари, що найбільше змінили виручку",
        RU: "Товары, сильнее всего изменившие выручку",
    },
    "report.movers_share_plain": {
        EN: "Together they account for {share}% of all product-level change",
        UK: "Разом вони дають {share}% усіх змін за товарами",
        RU: "Вместе они дают {share}% всех изменений по товарам",
    },
    "report.by_channel": {EN: "By channel", UK: "За каналами", RU: "По каналам"},
    "report.col_revenue": {EN: "revenue", UK: "виручка", RU: "выручка"},
    "report.col_orders": {EN: "orders", UK: "замовл.", RU: "заказы"},
    "report.col_share": {EN: "share", UK: "частка", RU: "доля"},
    # Weekday abbreviations, standalone labels in a table column. Nominative,
    # like the month names — nothing here follows a day number.
    "weekday.0": {EN: "Mon", UK: "Пн", RU: "Пн"},
    "weekday.1": {EN: "Tue", UK: "Вт", RU: "Вт"},
    "weekday.2": {EN: "Wed", UK: "Ср", RU: "Ср"},
    "weekday.3": {EN: "Thu", UK: "Чт", RU: "Чт"},
    "weekday.4": {EN: "Fri", UK: "Пт", RU: "Пт"},
    "weekday.5": {EN: "Sat", UK: "Сб", RU: "Сб"},
    "weekday.6": {EN: "Sun", UK: "Нд", RU: "Вс"},

    # ── The weekly store report (core/store_report.py) ──
    # The sales report's form in the store's words: "receipts" where it says
    # "orders". Its other words (the verdict, the comparisons, the column
    # heads) are the sales report's own keys.
    "store.title": {EN: "Store report", UK: "Звіт магазину", RU: "Отчёт магазина"},
    "store.summary_basket": {
        EN: "{items} items per receipt against {was}; one item only on {single}% of receipts, a phone number on {phone}%.",
        UK: "У чеку {items} товару проти {was}; один товар у {single}% чеків, телефон записано у {phone}%.",
        RU: "В чеке {items} товара против {was}; один товар в {single}% чеков, телефон записан в {phone}%.",
    },
    "store.summary_basket_first": {
        EN: "{items} items per receipt; one item only on {single}% of receipts, a phone number on {phone}%.",
        UK: "У чеку {items} товару; один товар у {single}% чеків, телефон записано у {phone}%.",
        RU: "В чеке {items} товара; один товар в {single}% чеков, телефон записан в {phone}%.",
    },
    "store.lever_receipts_down": {EN: "there were fewer receipts", UK: "чеків стало менше", RU: "чеков стало меньше"},
    "store.lever_receipts_up": {EN: "there were more receipts", UK: "чеків стало більше", RU: "чеков стало больше"},
    "store.lever_receipt_down": {EN: "the average receipt fell", UK: "середній чек знизився", RU: "средний чек снизился"},
    "store.lever_receipt_up": {EN: "the average receipt rose", UK: "середній чек зріс", RU: "средний чек вырос"},
    "store.why_lever_receipts": {
        EN: "Mainly, {lever}, and the average receipt barely moved.",
        UK: "Головне: {lever}, середній чек змінився слабко.",
        RU: "Главное: {lever}, средний чек изменился слабо.",
    },
    "store.why_lever_receipt": {
        EN: "Mainly, {lever}, and the number of receipts barely moved.",
        UK: "Головне: {lever}, кількість чеків змінилася слабко.",
        RU: "Главное: {lever}, число чеков изменилось слабо.",
    },
    "store.why_both": {
        EN: "Both the number of receipts and the average receipt moved.",
        UK: "Зрушили і кількість чеків, і середній чек.",
        RU: "Сдвинулись и число чеков, и средний чек.",
    },
    "store.effect_receipts_down": {EN: "fewer receipts", UK: "менше чеків", RU: "меньше чеков"},
    "store.effect_receipts_up": {EN: "more receipts", UK: "більше чеків", RU: "больше чеков"},
    "store.effect_receipt_down": {EN: "lower average receipt", UK: "нижчий середній чек", RU: "ниже средний чек"},
    "store.effect_receipt_up": {EN: "higher average receipt", UK: "вищий середній чек", RU: "выше средний чек"},
    "store.row.revenue": {EN: "Revenue", UK: "Виручка", RU: "Выручка"},
    "store.row.receipts": {EN: "Receipts", UK: "Чеки", RU: "Чеки"},
    "store.row.avg_receipt": {EN: "Average receipt", UK: "Середній чек", RU: "Средний чек"},
    "store.row.items": {EN: "Items per receipt", UK: "Товарів у чеку", RU: "Товаров в чеке"},
    "store.row.single": {EN: "One-item receipts", UK: "Чеки з 1 товаром", RU: "Чеки с 1 товаром"},
    "store.row.phone": {EN: "With a phone number", UK: "З телефоном", RU: "С телефоном"},
    "store.row.new": {EN: "New customers", UK: "Нові клієнти", RU: "Новые клиенты"},
    "store.row.returning": {EN: "Came back", UK: "Прийшли вдруге", RU: "Пришли повторно"},
    "store.row.margin": {EN: "Margin", UK: "Маржа", RU: "Маржа"},
    "store.row.discount": {EN: "Discount", UK: "Знижка", RU: "Скидка"},
    # Percentage points: a share that moved from 50% to 53% moved 3 of them.
    "store.pp": {EN: "pp", UK: "в.п.", RU: "п.п."},
    "store.free": {
        EN: "Without payment at the till (a certificate redeemed or a gift): {count} orders, {value} at receipt prices. Not counted above.",
        UK: "Без оплати на касі (сертифікат або подарунок): {count} замовл. на {value} за цінами. У цифрах вище не враховано.",
        RU: "Без оплаты на кассе (сертификат или подарок): {count} заказ. на {value} по ценам. В цифрах выше не учтено.",
    },
    "store.fig_days": {
        EN: "This week in dark against the same weekday last week; receipts under each day",
        UK: "Цей тиждень темним проти того ж дня минулого тижня; під днем: чеки",
        RU: "Эта неделя тёмным против того же дня прошлой; под днём: чеки",
    },
    "store.by_hour": {EN: "By time of day", UK: "За часом дня", RU: "По времени дня"},
    "store.fig_hours": {
        EN: "Revenue by time of day: this week in dark, last week pale; receipts under each",
        UK: "Виручка за часом дня: цей тиждень темним, минулий світлим; під кожним: чеки",
        RU: "Выручка по времени дня: эта неделя тёмным, прошлая светлым; под каждым: чеки",
    },
    "store.table_hours": {EN: "Time-of-day table", UK: "Таблиця за часом дня", RU: "Таблица по времени дня"},
    # The four blocks of `core.store_report.HOUR_BLOCKS`, in its order.
    "store.block.0": {EN: "before 12", UK: "до 12:00", RU: "до 12:00"},
    "store.block.1": {EN: "12–16", UK: "12–16", RU: "12–16"},
    "store.block.2": {EN: "16–19", UK: "16–19", RU: "16–19"},
    "store.block.3": {EN: "after 19", UK: "після 19:00", RU: "после 19:00"},
    "store.col_receipts": {EN: "receipts", UK: "чеки", RU: "чеки"},
    "store.top": {EN: "Best sellers", UK: "Хіти тижня", RU: "Хиты недели"},
    "store.pcs": {EN: "pcs", UK: "шт.", RU: "шт."},
    "store.singles": {
        EN: "Most often bought on their own",
        UK: "Найчастіше купують одним товаром",
        RU: "Чаще всего покупают одним товаром",
    },
    "store.singles_note": {
        EN: "How many receipts held this product alone.",
        UK: "Скільки чеків, де цей товар був єдиним.",
        RU: "Сколько чеков, где этот товар был единственным.",
    },
    "store.howto_split": {
        EN: "So a change splits into “more or fewer receipts” and “a bigger or smaller average receipt” with nothing left over. The part behind ≥ 60% is marked.",
        UK: "Тому зміна ділиться на «більше чи менше чеків» і «більший чи менший середній чек» без залишку. Виділено те, що дає ≥ 60%.",
        RU: "Поэтому изменение делится на «чеков больше или меньше» и «средний чек больше или меньше» без остатка. Выделено то, что даёт ≥ 60%.",
    },
    "store.howto_free": {
        EN: "An order with goods and nothing paid (a certificate redeemed or a gift) is not a receipt: it is stated on its own line and counted nowhere else.",
        UK: "Замовлення з товаром без оплати (погашений сертифікат або подарунок) не є чеком: воно окремим рядком і більше ніде не враховане.",
        RU: "Заказ с товаром без оплаты (погашенный сертификат или подарок) — не чек: он отдельной строкой и больше нигде не учтён.",
    },
    "store.howto_margin": {
        EN: "Margin at today's purchase prices, after the discount on the receipt; products without a purchase price are left out of it.",
        UK: "Маржа за сьогоднішніми закупівельними цінами, після знижки на чек; товари без закупівельної ціни в неї не входять.",
        RU: "Маржа по сегодняшним закупочным ценам, после скидки на чек; товары без закупочной цены в неё не входят.",
    },
    "store.howto_people": {
        EN: "New customers and those who came back are people, not receipts; a gift certificate is not in the product lists.",
        UK: "Нові клієнти й ті, хто прийшов удруге, — це люди, а не чеки; подарунковий сертифікат не входить у списки товарів.",
        RU: "Новые клиенты и пришедшие повторно — это люди, а не чеки; подарочный сертификат не входит в списки товаров.",
    },

    # ── The weekly traffic report ──
    "traffic.title": {
        EN: "Traffic report",
        UK: "Звіт по трафіку",
        RU: "Отчёт по трафику",
    },
    "traffic.summary": {
        EN: "{revenue} from {orders} orders, {delta} vs last week.",
        UK: "{revenue} з {orders} замовлень, {delta} до минулого тижня.",
        RU: "{revenue} с {orders} заказов, {delta} к прошлой неделе.",
    },
    "traffic.named": {
        EN: "A campaign can be named for {named} of {orders} orders ({share}%); the rest is placed by pixel or by the channel it arrived through.",
        UK: "Кампанію можна назвати для {named} із {orders} замовлень ({share}%); решту віднесено за пікселем або каналом, яким прийшло замовлення.",
        RU: "Кампанию можно назвать для {named} из {orders} заказов ({share}%); остальные отнесены по пикселю или по каналу, которым пришёл заказ.",
    },
    "traffic.named_was": {
        EN: "Last week it was {was}%.",
        UK: "Минулого тижня було {was}%.",
        RU: "На прошлой неделе было {was}%.",
    },
    "traffic.by_type": {
        EN: "Where the orders came from",
        UK: "Звідки прийшли замовлення",
        RU: "Откуда пришли заказы",
    },
    "traffic.by_platform": {EN: "By platform", UK: "За майданчиками", RU: "По площадкам"},
    "traffic.table_platforms": {
        EN: "Platform table",
        UK: "Таблиця за майданчиками",
        RU: "Таблица по площадкам",
    },
    "traffic.movers": {
        EN: "Campaigns that moved most",
        UK: "Кампанії, що змінилися найбільше",
        RU: "Кампании, изменившиеся сильнее всего",
    },
    "traffic.open_tab": {
        EN: "Open the traffic tab",
        UK: "Відкрити вкладку трафіку",
        RU: "Открыть вкладку трафика",
    },
    # The five buckets the tab's cards show, in its own words.
    "traffic.bucket.paid": {EN: "Paid ads", UK: "Платна реклама", RU: "Платная реклама"},
    "traffic.bucket.organic": {EN: "Organic", UK: "Органіка", RU: "Органика"},
    "traffic.bucket.manager": {EN: "Sales manager", UK: "Менеджер", RU: "Менеджер"},
    "traffic.bucket.pixel_only": {EN: "Pixel only", UK: "Лише піксель", RU: "Только пиксель"},
    "traffic.bucket.unknown": {EN: "No tracking", UK: "Без міток", RU: "Без меток"},
    # Platform names are proper nouns and are listed here so they come out
    # capitalised — the label falls back to the raw key, and a key is
    # lowercase. Three are not proper nouns at all: "google_ads",
    # "google_organic" and "ai" are our own groupings, and need words.
    "traffic.platform.google_ads": {EN: "Google Ads", UK: "Google Ads", RU: "Google Ads"},
    "traffic.platform.google_organic": {
        EN: "Google organic", UK: "Google органіка", RU: "Google органика",
    },
    # Referrals out of ChatGPT, Perplexity, Claude, Gemini and their
    # neighbours — a group, not a company, so it is named rather than left as
    # the key the classifier writes.
    "traffic.platform.ai": {
        EN: "AI assistants", UK: "AI-асистенти", RU: "AI-ассистенты",
    },
    "traffic.platform.facebook": {EN: "Facebook", UK: "Facebook", RU: "Facebook"},
    "traffic.platform.instagram": {EN: "Instagram", UK: "Instagram", RU: "Instagram"},
    "traffic.platform.telegram": {EN: "Telegram", UK: "Telegram", RU: "Telegram"},
    "traffic.platform.tiktok": {EN: "TikTok", UK: "TikTok", RU: "TikTok"},
    "traffic.platform.email": {EN: "Email", UK: "Email", RU: "Email"},
    "traffic.platform.manager": {EN: "Manager", UK: "Менеджер", RU: "Менеджер"},
    "traffic.platform.organic": {EN: "Organic", UK: "Органіка", RU: "Органика"},
    "traffic.platform.unknown": {EN: "Unknown", UK: "Невідомо", RU: "Неизвестно"},
    "traffic.platform.google": {EN: "Google", UK: "Google", RU: "Google"},
    "traffic.platform.other": {EN: "Other", UK: "Інше", RU: "Прочее"},
    # The offline store's orders (source 7) that carry no tag, which is all of
    # them: a sale over the counter, which no link brought. Not a proper noun.
    "traffic.platform.offline_store": {
        EN: "Offline store", UK: "Офлайн-магазин", RU: "Офлайн-магазин",
    },
    # Not "Other": that is a source we were told and have not learned to name.
    # This is having been told nothing — our own pixels fired and no parameter
    # says where the buyer came from.
    "traffic.platform.unattributed": {
        EN: "Source not identified",
        UK: "Джерело не визначено",
        RU: "Источник не определён",
    },

    # ── The card ──
    "report.vs_last_week": {
        EN: "vs last week",
        UK: "проти минулого тижня",
        RU: "против прошлой недели",
    },
    "card.orders": {EN: "ORDERS", UK: "ЗАМОВЛЕННЯ", RU: "ЗАКАЗЫ"},
    "card.avg_check": {EN: "AVG CHECK", UK: "СЕРЕД. ЧЕК", RU: "СРЕД. ЧЕК"},
    # The store report's card (core/store_report_image.py).
    "card.receipts": {EN: "RECEIPTS", UK: "ЧЕКИ", RU: "ЧЕКИ"},
    "card.items": {EN: "ITEMS PER RECEIPT", UK: "ТОВАРІВ У ЧЕКУ", RU: "ТОВАРОВ В ЧЕКЕ"},
    "card.new_repeat": {
        EN: "NEW / REPEAT",
        UK: "НОВІ / ПОВТОРНІ",
        RU: "НОВЫЕ / ПОВТОРНЫЕ",
    },

    # ── Settings ──
    "settings.title": {EN: "Settings", UK: "Налаштування", RU: "Настройки"},
    "settings.language": {EN: "Language", UK: "Мова", RU: "Язык"},
    "settings.timezone": {EN: "Timezone", UK: "Часовий пояс", RU: "Часовой пояс"},
    "settings.date_range": {
        EN: "Default range",
        UK: "Період за умовчанням",
        RU: "Период по умолчанию",
    },
    "settings.notifications": {
        EN: "Notifications",
        UK: "Сповіщення",
        RU: "Уведомления",
    },
    "settings.on": {EN: "On", UK: "Увімк.", RU: "Вкл."},
    "settings.enable": {EN: "✅ Enable", UK: "✅ Увімкнути", RU: "✅ Включить"},
    "settings.disable": {EN: "❌ Disable", UK: "❌ Вимкнути", RU: "❌ Выключить"},
    "settings.off": {EN: "Off", UK: "Вимк.", RU: "Выкл."},
    "settings.back": {EN: "Back", UK: "Назад", RU: "Назад"},
    "settings.choose_language": {
        EN: "Choose a language",
        UK: "Оберіть мову",
        RU: "Выберите язык",
    },
    "settings.language_set": {
        EN: "Language set to {name}",
        UK: "Мову змінено на {name}",
        RU: "Язык изменён на {name}",
    },
    "settings.applies_to_report": {
        EN: "The weekly report will arrive in this language too.",
        UK: "Тижневий звіт теж надходитиме цією мовою.",
        RU: "Недельный отчёт тоже будет приходить на этом языке.",
    },
    "range.today": {EN: "Today", UK: "Сьогодні", RU: "Сегодня"},
    "range.week": {EN: "Week", UK: "Тиждень", RU: "Неделя"},
    "range.month": {EN: "Month", UK: "Місяць", RU: "Месяц"},

    # ── Month abbreviations, for standalone labels only ──
    # Safe here and nowhere else: a month on its own button is nominative, which
    # is what these are. Put one after a day number and Ukrainian and Russian
    # want the genitive — which is why dates are rendered numerically instead.
    "month.1": {EN: "Jan", UK: "Січ", RU: "Янв"},
    "month.2": {EN: "Feb", UK: "Лют", RU: "Фев"},
    "month.3": {EN: "Mar", UK: "Бер", RU: "Мар"},
    "month.4": {EN: "Apr", UK: "Кві", RU: "Апр"},
    "month.5": {EN: "May", UK: "Тра", RU: "Май"},
    "month.6": {EN: "Jun", UK: "Чер", RU: "Июн"},
    "month.7": {EN: "Jul", UK: "Лип", RU: "Июл"},
    "month.8": {EN: "Aug", UK: "Сер", RU: "Авг"},
    "month.9": {EN: "Sep", UK: "Вер", RU: "Сен"},
    "month.10": {EN: "Oct", UK: "Жов", RU: "Окт"},
    "month.11": {EN: "Nov", UK: "Лис", RU: "Ноя"},
    "month.12": {EN: "Dec", UK: "Гру", RU: "Дек"},

    # ── Buttons ──
    # The first five are reply-keyboard labels. Telegram sends them back as
    # plain text, so `bot/main.py` matches them with a regex built from every
    # translation of the key — see `all_translations`. Change a label here and
    # the matcher follows; type one into a regex by hand and the button dies.
    "btn.report": {EN: "📊 Report", UK: "📊 Звіт", RU: "📊 Отчёт"},
    "btn.search": {EN: "🔍 Search", UK: "🔍 Пошук", RU: "🔍 Поиск"},
    "btn.dashboard": {EN: "📈 Dashboard", UK: "📈 Дашборд", RU: "📈 Дашборд"},
    "btn.settings": {EN: "⚙️ Settings", UK: "⚙️ Налаштування", RU: "⚙️ Настройки"},
    "btn.help": {EN: "ℹ️ Help", UK: "ℹ️ Довідка", RU: "ℹ️ Помощь"},

    "btn.generate_report": {
        EN: "📊 Generate Report",
        UK: "📊 Створити звіт",
        RU: "📊 Создать отчёт",
    },
    "btn.new_report": {EN: "📊 New Report", UK: "📊 Новий звіт", RU: "📊 Новый отчёт"},
    "btn.new_search": {EN: "🔍 New Search", UK: "🔍 Новий пошук", RU: "🔍 Новый поиск"},
    "btn.main_menu": {EN: "🏠 Main Menu", UK: "🏠 Головне меню", RU: "🏠 Главное меню"},
    "btn.back_to_main": {
        EN: "🔙 Back to Main Menu",
        UK: "🔙 До головного меню",
        RU: "🔙 В главное меню",
    },
    "btn.back": {EN: "🔙 Back", UK: "🔙 Назад", RU: "🔙 Назад"},
    "btn.cancel": {EN: "🔙 Cancel", UK: "🔙 Скасувати", RU: "🔙 Отменить"},
    "btn.try_again": {EN: "🔄 Try Again", UK: "🔄 Спробувати ще", RU: "🔄 Попробовать ещё"},
    "btn.excel_version": {
        EN: "📑 Excel Version", UK: "📑 Версія Excel", RU: "📑 Версия Excel",
    },
    "btn.summary_view": {
        EN: "📊 Summary View", UK: "📊 Зведення", RU: "📊 Сводка",
    },
    "btn.summary_report": {
        EN: "📊 Summary Report", UK: "📊 Зведений звіт", RU: "📊 Сводный отчёт",
    },
    "btn.other_sources": {
        EN: "🏆 Other Sources", UK: "🏆 Інші джерела", RU: "🏆 Другие источники",
    },
    "btn.all_sources": {
        EN: "🌐 All Sources", UK: "🌐 Усі джерела", RU: "🌐 Все источники",
    },
    "btn.order_id": {EN: "🔢 Order ID", UK: "🔢 Номер замовлення", RU: "🔢 Номер заказа"},
    "btn.phone": {EN: "📱 Phone", UK: "📱 Телефон", RU: "📱 Телефон"},
    "btn.email": {EN: "📧 Email", UK: "📧 Пошта", RU: "📧 Почта"},
    "btn.open_dashboard": {
        EN: "📈 Open Dashboard", UK: "📈 Відкрити дашборд", RU: "📈 Открыть дашборд",
    },
    "btn.request_access": {
        EN: "🔑 Request Access", UK: "🔑 Запросити доступ", RU: "🔑 Запросить доступ",
    },

    # ── Report types and date ranges ──
    "report_type.summary": {
        EN: "📊 Summary Report", UK: "📊 Зведений звіт", RU: "📊 Сводный отчёт",
    },
    "report_type.excel": {
        EN: "📑 Excel Report", UK: "📑 Звіт у Excel", RU: "📑 Отчёт в Excel",
    },
    "report_type.top10": {
        EN: "🏆 TOP-10 Products", UK: "🏆 ТОП-10 товарів", RU: "🏆 ТОП-10 товаров",
    },

    "daterange.today": {EN: "📅 Today", UK: "📅 Сьогодні", RU: "📅 Сегодня"},
    "daterange.yesterday": {EN: "📅 Yesterday", UK: "📅 Учора", RU: "📅 Вчера"},
    "daterange.thisweek": {EN: "📆 This Week", UK: "📆 Цей тиждень", RU: "📆 Эта неделя"},
    "daterange.thismonth": {EN: "📆 This Month", UK: "📆 Цей місяць", RU: "📆 Этот месяц"},
    "daterange.custom": {
        EN: "🗓️ Custom Date Range", UK: "🗓️ Свій період", RU: "🗓️ Свой период",
    },

    # ── Commands, as Telegram shows them in the menu ──
    "cmd.start": {EN: "👋 Start the bot", UK: "👋 Запустити бота", RU: "👋 Запустить бота"},
    "cmd.report": {
        EN: "📊 Generate a sales report",
        UK: "📊 Створити звіт з продажів",
        RU: "📊 Создать отчёт по продажам",
    },
    "cmd.search": {EN: "🔍 Search orders", UK: "🔍 Пошук замовлень", RU: "🔍 Поиск заказов"},
    "cmd.settings": {
        EN: "⚙️ User settings", UK: "⚙️ Налаштування", RU: "⚙️ Настройки",
    },
    "cmd.dashboard": {
        EN: "📈 Open sales dashboard",
        UK: "📈 Відкрити дашборд продажів",
        RU: "📈 Открыть дашборд продаж",
    },
    "cmd.help": {
        EN: "ℹ️ Show help information", UK: "ℹ️ Показати довідку", RU: "ℹ️ Показать справку",
    },
    "cmd.cancel": {
        EN: "🛑 Cancel current operation",
        UK: "🛑 Скасувати поточну дію",
        RU: "🛑 Отменить текущее действие",
    },

    # ── Messages ──
    "msg.welcome": {
        EN: "👋 <b>Welcome, {name}</b>!\n\nI am your <b>KoreanStory Sales "
            "Report</b> assistant. I can build detailed sales reports and "
            "analytics.\n\n🚀 <i>What would you like to do?</i>",
        UK: "👋 <b>Вітаю, {name}</b>!\n\nЯ помічник зі <b>звітів про продажі "
            "KoreanStory</b>. Можу зібрати докладні звіти й аналітику.\n\n"
            "🚀 <i>Що зробимо?</i>",
        RU: "👋 <b>Привет, {name}</b>!\n\nЯ помощник по <b>отчётам о продажах "
            "KoreanStory</b>. Могу собрать подробные отчёты и аналитику.\n\n"
            "🚀 <i>Что сделаем?</i>",
    },
    "msg.help": {
        EN: "<b>📊 KoreanStory Sales Report Bot 📊</b>\n\n"
            "<b>Commands:</b>\n"
            "• /report — generate a sales report\n"
            "• /search — search orders by ID, phone or email\n"
            "• /settings — language and preferences\n"
            "• /dashboard — open the web dashboard\n"
            "• /cancel — cancel the current operation\n"
            "• /help — show this message\n\n"
            "<b>Report types:</b>\n"
            "📊 <b>Summary</b> — sales overview by source\n"
            "📑 <b>Excel</b> — detailed spreadsheet\n"
            "🏆 <b>TOP-10</b> — best-selling products\n\n"
            "<i>Version {version}</i>",
        UK: "<b>📊 Бот звітів про продажі KoreanStory 📊</b>\n\n"
            "<b>Команди:</b>\n"
            "• /report — створити звіт з продажів\n"
            "• /search — знайти замовлення за номером, телефоном чи поштою\n"
            "• /settings — мова та налаштування\n"
            "• /dashboard — відкрити вебдашборд\n"
            "• /cancel — скасувати поточну дію\n"
            "• /help — показати це повідомлення\n\n"
            "<b>Типи звітів:</b>\n"
            "📊 <b>Зведення</b> — огляд продажів за джерелами\n"
            "📑 <b>Excel</b> — докладна таблиця\n"
            "🏆 <b>ТОП-10</b> — найпопулярніші товари\n\n"
            "<i>Версія {version}</i>",
        RU: "<b>📊 Бот отчётов о продажах KoreanStory 📊</b>\n\n"
            "<b>Команды:</b>\n"
            "• /report — создать отчёт по продажам\n"
            "• /search — найти заказ по номеру, телефону или почте\n"
            "• /settings — язык и настройки\n"
            "• /dashboard — открыть вебдашборд\n"
            "• /cancel — отменить текущее действие\n"
            "• /help — показать это сообщение\n\n"
            "<b>Типы отчётов:</b>\n"
            "📊 <b>Сводка</b> — обзор продаж по источникам\n"
            "📑 <b>Excel</b> — подробная таблица\n"
            "🏆 <b>ТОП-10</b> — самые продаваемые товары\n\n"
            "<i>Версия {version}</i>",
    },
    "msg.cancelled": {
        EN: "<b>🛑 Operation Cancelled</b>\n\nI have cancelled the current "
            "operation.\nWhat would you like to do next?",
        UK: "<b>🛑 Дію скасовано</b>\n\nПоточну дію скасовано.\nЩо робимо далі?",
        RU: "<b>🛑 Действие отменено</b>\n\nТекущее действие отменено.\n"
            "Что делаем дальше?",
    },
    "msg.generator_title": {
        EN: "📊 Sales Report Generator",
        UK: "📊 Конструктор звітів",
        RU: "📊 Конструктор отчётов",
    },
    "msg.step": {
        EN: "Step {step} of {total}: {name}",
        UK: "Крок {step} з {total}: {name}",
        RU: "Шаг {step} из {total}: {name}",
    },
    "step.report_type": {
        EN: "Select Report Type", UK: "Оберіть тип звіту", RU: "Выберите тип отчёта",
    },
    "step.date_range": {
        EN: "Select Date Range", UK: "Оберіть період", RU: "Выберите период",
    },
    "step.generating": {
        EN: "Generating Report", UK: "Формування звіту", RU: "Формирование отчёта",
    },
    "msg.choose_report_type": {
        EN: "Please choose the type of report you would like:",
        UK: "Оберіть тип звіту, який потрібен:",
        RU: "Выберите тип отчёта, который нужен:",
    },
    "msg.selected_report_type": {
        EN: "Selected report type: <b>{type}</b>",
        UK: "Обраний тип звіту: <b>{type}</b>",
        RU: "Выбранный тип отчёта: <b>{type}</b>",
    },
    "msg.choose_date_range": {
        EN: "Now select the date range for your report:",
        UK: "Тепер оберіть період для звіту:",
        RU: "Теперь выберите период для отчёта:",
    },
    "msg.report_label": {EN: "Report", UK: "Звіт", RU: "Отчёт"},
    "msg.source_label": {EN: "Source", UK: "Джерело", RU: "Источник"},
    "msg.date_range_label": {EN: "Date Range", UK: "Період", RU: "Период"},
    "msg.report_type_label": {EN: "Report type", UK: "Тип звіту", RU: "Тип отчёта"},
    "msg.please_wait": {
        EN: "⏳ <i>Please wait while I build your report…</i>",
        UK: "⏳ <i>Зачекайте, збираю звіт…</i>",
        RU: "⏳ <i>Подождите, собираю отчёт…</i>",
    },
    "msg.excel_preparing": {
        EN: "<b>📑 Preparing Excel Report</b>\n\n📅 <b>Period</b>: {range}\n\n"
            "⏳ <i>Creating your spreadsheet…</i>\nThis may take a moment "
            "depending on how much data there is.",
        UK: "<b>📑 Готую звіт у Excel</b>\n\n📅 <b>Період</b>: {range}\n\n"
            "⏳ <i>Створюю таблицю…</i>\nЦе може зайняти трохи часу — залежить "
            "від обсягу даних.",
        RU: "<b>📑 Готовлю отчёт в Excel</b>\n\n📅 <b>Период</b>: {range}\n\n"
            "⏳ <i>Создаю таблицу…</i>\nЭто может занять немного времени — "
            "зависит от объёма данных.",
    },
    "msg.excel_success": {
        EN: "<b>✅ Excel Report Ready</b>\n\n📅 <b>Period</b>: {range}\n\n"
            "📎 The file has been sent as a separate message.\n"
            "📊 <i>What would you like to do next?</i>",
        UK: "<b>✅ Звіт у Excel готовий</b>\n\n📅 <b>Період</b>: {range}\n\n"
            "📎 Файл надіслано окремим повідомленням.\n"
            "📊 <i>Що робимо далі?</i>",
        RU: "<b>✅ Отчёт в Excel готов</b>\n\n📅 <b>Период</b>: {range}\n\n"
            "📎 Файл отправлен отдельным сообщением.\n"
            "📊 <i>Что делаем дальше?</i>",
    },
    "msg.report_error": {
        EN: "<b>⚠️ Could Not Build the Report</b>\n\nSomething went wrong:\n"
            "<i>{error}</i>\n\nTry a different date range, or contact support "
            "if this keeps happening.",
        UK: "<b>⚠️ Не вдалося зібрати звіт</b>\n\nЩось пішло не так:\n"
            "<i>{error}</i>\n\nСпробуйте інший період або зверніться до "
            "підтримки, якщо це повторюється.",
        RU: "<b>⚠️ Не удалось собрать отчёт</b>\n\nЧто-то пошло не так:\n"
            "<i>{error}</i>\n\nПопробуйте другой период или обратитесь в "
            "поддержку, если это повторяется.",
    },
    "msg.excel_error": {
        EN: "<b>⚠️ Excel Report Failed</b>\n\n<i>{error}</i>\n\nTry again, or "
            "take a summary report instead?",
        UK: "<b>⚠️ Звіт у Excel не вдався</b>\n\n<i>{error}</i>\n\nСпробувати "
            "ще раз чи взяти зведений звіт?",
        RU: "<b>⚠️ Отчёт в Excel не удался</b>\n\n<i>{error}</i>\n\nПопробовать "
            "ещё раз или взять сводный отчёт?",
    },
    "msg.excel_error_plain": {
        EN: "<b>⚠️ Excel Report Failed</b>\n\nI could not build your "
            "spreadsheet.\n\nTry again, or take a summary report instead?",
        UK: "<b>⚠️ Звіт у Excel не вдався</b>\n\nНе вдалося створити таблицю."
            "\n\nСпробувати ще раз чи взяти зведений звіт?",
        RU: "<b>⚠️ Отчёт в Excel не удался</b>\n\nНе удалось создать таблицу."
            "\n\nПопробовать ещё раз или взять сводный отчёт?",
    },
    "msg.api_error": {
        EN: "❌ <b>API Error</b>\n\nCould not reach KeyCRM. Please try again "
            "later.",
        UK: "❌ <b>Помилка API</b>\n\nНе вдалося зв'язатися з KeyCRM. "
            "Спробуйте пізніше.",
        RU: "❌ <b>Ошибка API</b>\n\nНе удалось связаться с KeyCRM. "
            "Попробуйте позже.",
    },
    "msg.session_expired": {
        EN: "⚠️ This report has expired. Start a new one with /report",
        UK: "⚠️ Цей звіт застарів. Почніть новий через /report",
        RU: "⚠️ Этот отчёт устарел. Начните новый через /report",
    },
    "msg.report_ready": {
        EN: "✅ Report ready!", UK: "✅ Звіт готовий!", RU: "✅ Отчёт готов!",
    },
    "msg.custom_dates_title": {
        EN: "📊 Custom Date Range", UK: "📊 Свій період", RU: "📊 Свой период",
    },
    "msg.dashboard": {
        EN: "📈 <b>Sales Dashboard</b>\n\nInteractive charts and analytics:",
        UK: "📈 <b>Дашборд продажів</b>\n\nІнтерактивні графіки й аналітика:",
        RU: "📈 <b>Дашборд продаж</b>\n\nИнтерактивные графики и аналитика:",
    },
    "msg.truncated": {
        EN: "⚠️ <i>Message truncated — it was too long.</i>",
        UK: "⚠️ <i>Повідомлення скорочено — воно було задовге.</i>",
        RU: "⚠️ <i>Сообщение сокращено — оно было слишком длинным.</i>",
    },

    # ── Custom date picker ──
    "pick.start_year": {EN: "Select start year", UK: "Оберіть рік початку",
                        RU: "Выберите год начала"},
    "pick.start_month": {EN: "Select start month", UK: "Оберіть місяць початку",
                         RU: "Выберите месяц начала"},
    "pick.start_day": {EN: "Select start day", UK: "Оберіть день початку",
                       RU: "Выберите день начала"},
    "pick.end_year": {EN: "Select end year", UK: "Оберіть рік кінця",
                      RU: "Выберите год конца"},
    "pick.end_month": {EN: "Select end month", UK: "Оберіть місяць кінця",
                       RU: "Выберите месяц конца"},
    "pick.end_day": {EN: "Select end day", UK: "Оберіть день кінця",
                     RU: "Выберите день конца"},
    "pick.prompt_start_year": {
        EN: "Pick the first year of your range:",
        UK: "Оберіть перший рік періоду:",
        RU: "Выберите первый год периода:",
    },
    "pick.prompt_start_month": {
        EN: "Start year: <b>{year}</b>\nNow pick the month:",
        UK: "Рік початку: <b>{year}</b>\nТепер оберіть місяць:",
        RU: "Год начала: <b>{year}</b>\nТеперь выберите месяц:",
    },
    "pick.prompt_start_day": {
        EN: "Start: <b>{month} {year}</b>\nNow pick the day:",
        UK: "Початок: <b>{month} {year}</b>\nТепер оберіть день:",
        RU: "Начало: <b>{month} {year}</b>\nТеперь выберите день:",
    },
    "pick.prompt_end_year": {
        EN: "Start date: <b>{start}</b>\n\nNow pick the end year:",
        UK: "Дата початку: <b>{start}</b>\n\nТепер оберіть рік кінця:",
        RU: "Дата начала: <b>{start}</b>\n\nТеперь выберите год конца:",
    },
    "pick.prompt_end_month": {
        EN: "Start date: <b>{start}</b>\nEnd year: <b>{year}</b>\n\n"
            "Now pick the end month:",
        UK: "Дата початку: <b>{start}</b>\nРік кінця: <b>{year}</b>\n\n"
            "Тепер оберіть місяць кінця:",
        RU: "Дата начала: <b>{start}</b>\nГод конца: <b>{year}</b>\n\n"
            "Теперь выберите месяц конца:",
    },
    "pick.prompt_end_day": {
        EN: "Start date: <b>{start}</b>\nEnd so far: <b>{month} {year}</b>\n\n"
            "Now pick the end day:",
        UK: "Дата початку: <b>{start}</b>\nКінець наразі: <b>{month} {year}</b>"
            "\n\nТепер оберіть день кінця:",
        RU: "Дата начала: <b>{start}</b>\nКонец пока: <b>{month} {year}</b>\n\n"
            "Теперь выберите день конца:",
    },
    "pick.current_year_note": {
        EN: "(current year)", UK: "(поточний рік)", RU: "(текущий год)",
    },

    # ── TOP-10 ──
    "top10.title": {
        EN: "🏆 TOP-10 Products Report",
        UK: "🏆 Звіт ТОП-10 товарів",
        RU: "🏆 Отчёт ТОП-10 товаров",
    },
    "top10.choose_source": {
        EN: "<i>Select a source to see its TOP-10:</i>",
        UK: "<i>Оберіть джерело, щоб побачити ТОП-10:</i>",
        RU: "<i>Выберите источник, чтобы увидеть ТОП-10:</i>",
    },
    "top10.no_sales": {
        EN: "<i>no sales in this period</i>",
        UK: "<i>продажів за цей період немає</i>",
        RU: "<i>продаж за этот период нет</i>",
    },
    "top10.total_sold": {EN: "Total sold", UK: "Усього продано", RU: "Всего продано"},
    "msg.generating": {
        EN: "⏳ <i>Building the report…</i>",
        UK: "⏳ <i>Збираю звіт…</i>",
        RU: "⏳ <i>Собираю отчёт…</i>",
    },

    # ── Summary report ──
    "summary.title": {
        EN: "📊 SALES SUMMARY", UK: "📊 ЗВЕДЕННЯ ПРОДАЖІВ", RU: "📊 СВОДКА ПРОДАЖ",
    },
    "summary.total_orders": {
        EN: "Total orders", UK: "Усього замовлень", RU: "Всего заказов",
    },
    "summary.by_source": {
        EN: "📦 Products by source",
        UK: "📦 Товари за джерелами",
        RU: "📦 Товары по источникам",
    },
    "summary.products": {EN: "Products", UK: "Товарів", RU: "Товаров"},
    "summary.orders": {EN: "Orders", UK: "Замовлень", RU: "Заказов"},
    "summary.avg_check": {EN: "Avg check", UK: "Середній чек", RU: "Средний чек"},
    "summary.returns": {
        EN: "Returns/cancelled", UK: "Повернення/скасування", RU: "Возвраты/отмены",
    },
    "summary.generated_at": {
        EN: "Generated {time}", UK: "Сформовано {time}", RU: "Сформировано {time}",
    },
    "milestone.daily_300k": {
        EN: "₴300K in a single day!",
        UK: "₴300 тис. за один день!",
        RU: "₴300 тыс. за один день!",
    },
    "milestone.weekly_1m": {
        EN: "₴1 MILLION in a week!",
        UK: "₴1 МІЛЬЙОН за тиждень!",
        RU: "₴1 МИЛЛИОН за неделю!",
    },
    "milestone.weekly_2m": {
        EN: "₴2 MILLION in a week!",
        UK: "₴2 МІЛЬЙОНИ за тиждень!",
        RU: "₴2 МИЛЛИОНА за неделю!",
    },
    "milestone.monthly_10m": {
        EN: "₴10 MILLION in a month!",
        UK: "₴10 МІЛЬЙОНІВ за місяць!",
        RU: "₴10 МИЛЛИОНОВ за месяц!",
    },

    # ── Search ──
    "search.title": {EN: "🔍 Order Search", UK: "🔍 Пошук замовлень", RU: "🔍 Поиск заказов"},
    "search.choose_type": {
        EN: "What do you want to search by?",
        UK: "За чим шукаємо?",
        RU: "По чему ищем?",
    },
    "search.prompt_id": {
        EN: "Send me the order number:",
        UK: "Надішліть номер замовлення:",
        RU: "Пришлите номер заказа:",
    },
    "search.prompt_phone": {
        EN: "Send me the phone number:",
        UK: "Надішліть номер телефону:",
        RU: "Пришлите номер телефона:",
    },
    "search.prompt_email": {
        EN: "Send me the email address:",
        UK: "Надішліть адресу пошти:",
        RU: "Пришлите адрес почты:",
    },
    "search.searching": {EN: "🔍 <i>Searching…</i>", UK: "🔍 <i>Шукаю…</i>",
                         RU: "🔍 <i>Ищу…</i>"},
    "search.nothing_found": {
        EN: "🔍 <b>Nothing found</b>\n\nNo orders match <code>{query}</code>.",
        UK: "🔍 <b>Нічого не знайдено</b>\n\nЖодне замовлення не збігається з "
            "<code>{query}</code>.",
        RU: "🔍 <b>Ничего не найдено</b>\n\nНи один заказ не совпадает с "
            "<code>{query}</code>.",
    },

    # ── Access control ──
    "access.required": {
        EN: "🔐 <b>Access Required</b>\n\nThis bot needs authorisation.\n"
            "Tap the button below to request it.",
        UK: "🔐 <b>Потрібен доступ</b>\n\nЦей бот потребує авторизації.\n"
            "Натисніть кнопку нижче, щоб надіслати запит.",
        RU: "🔐 <b>Нужен доступ</b>\n\nЭтот бот требует авторизации.\n"
            "Нажмите кнопку ниже, чтобы отправить запрос.",
    },
    "access.denied": {
        EN: "🔒 <b>Access Denied</b>\n\nYour request was declined.\n"
            "Please contact the administrator.",
        UK: "🔒 <b>Доступ відхилено</b>\n\nВаш запит відхилено.\n"
            "Зверніться до адміністратора.",
        RU: "🔒 <b>Доступ отклонён</b>\n\nВаш запрос отклонён.\n"
            "Обратитесь к администратору.",
    },
    "access.frozen": {
        EN: "🚫 <b>Account Frozen</b>\n\nYour account was frozen after several "
            "declined requests.\nPlease contact the administrator directly.",
        UK: "🚫 <b>Обліковий запис заморожено</b>\n\nЙого заморожено після "
            "кількох відхилених запитів.\nЗверніться до адміністратора напряму.",
        RU: "🚫 <b>Аккаунт заморожен</b>\n\nОн заморожен после нескольких "
            "отклонённых запросов.\nОбратитесь к администратору напрямую.",
    },
    "access.pending": {
        EN: "⏳ <b>Request Pending</b>\n\nYour request is being reviewed.\n"
            "Please wait for approval.",
        UK: "⏳ <b>Запит на розгляді</b>\n\nВаш запит розглядають.\n"
            "Зачекайте на схвалення.",
        RU: "⏳ <b>Запрос на рассмотрении</b>\n\nВаш запрос рассматривают.\n"
            "Дождитесь одобрения.",
    },
    "access.requested": {
        EN: "✅ <b>Request Sent</b>\n\nThe administrator has been notified.\n\n"
            "⏳ Please wait for approval.",
        UK: "✅ <b>Запит надіслано</b>\n\nАдміністратора сповіщено.\n\n"
            "⏳ Зачекайте на схвалення.",
        RU: "✅ <b>Запрос отправлен</b>\n\nАдминистратор уведомлён.\n\n"
            "⏳ Дождитесь одобрения.",
    },
    "access.granted": {
        EN: "🎉 <b>Access Granted</b>\n\nYour request was approved. "
            "You can use the bot now — send /start to begin.",
        UK: "🎉 <b>Доступ надано</b>\n\nВаш запит схвалено. Можна користуватися "
            "ботом — надішліть /start, щоб почати.",
        RU: "🎉 <b>Доступ выдан</b>\n\nВаш запрос одобрен. Можно пользоваться "
            "ботом — отправьте /start, чтобы начать.",
    },
    "access.request_again": {
        EN: "You can request access again:",
        UK: "Можна надіслати запит ще раз:",
        RU: "Можно отправить запрос ещё раз:",
    },
    "search.results_title": {
        EN: "🔍 <b>Search Results</b>", UK: "🔍 <b>Результати пошуку</b>",
        RU: "🔍 <b>Результаты поиска</b>",
    },
    "search.found": {
        EN: "Found {count} order(s) for <code>{query}</code>",
        UK: "Знайдено замовлень: {count} за запитом <code>{query}</code>",
        RU: "Найдено заказов: {count} по запросу <code>{query}</code>",
    },
    "search.more": {
        EN: "…and {count} more", UK: "…і ще {count}", RU: "…и ещё {count}",
    },
    "search.failed": {
        EN: "⚠️ Search failed: {error}", UK: "⚠️ Пошук не вдався: {error}",
        RU: "⚠️ Поиск не удался: {error}",
    },
    "search.order": {EN: "Order", UK: "Замовлення", RU: "Заказ"},
    "search.unknown": {EN: "Unknown", UK: "Невідомо", RU: "Неизвестно"},
    "admin.only": {
        EN: "⛔ Admin access required", UK: "⛔ Потрібні права адміністратора",
        RU: "⛔ Нужны права администратора",
    },
    "admin.approved_users": {
        EN: "👥 <b>Approved Users</b>", UK: "👥 <b>Схвалені користувачі</b>",
        RU: "👥 <b>Одобренные пользователи</b>",
    },
    "admin.frozen_users": {
        EN: "🧊 <b>Frozen Users</b>", UK: "🧊 <b>Заморожені користувачі</b>",
        RU: "🧊 <b>Замороженные пользователи</b>",
    },
    "admin.no_users": {
        EN: "📋 <b>No users</b>\n\nNobody is approved or frozen.",
        UK: "📋 <b>Користувачів немає</b>\n\nНікого не схвалено й не заморожено.",
        RU: "📋 <b>Пользователей нет</b>\n\nНикто не одобрен и не заморожен.",
    },
    "admin.last_active": {EN: "Last active", UK: "Востаннє активний", RU: "Последняя активность"},
    "admin.frozen_at": {EN: "Frozen", UK: "Заморожено", RU: "Заморожен"},
    "admin.and_more": {
        EN: "…and {count} more", UK: "…і ще {count}", RU: "…и ещё {count}",
    },
    "admin.revoke": {EN: "🚫 Revoke {name}", UK: "🚫 Відкликати {name}", RU: "🚫 Отозвать {name}"},
    "admin.unfreeze": {EN: "🔓 Unfreeze {name}", UK: "🔓 Розморозити {name}", RU: "🔓 Разморозить {name}"},
    "admin.panel_closed": {
        EN: "✅ Admin panel closed.", UK: "✅ Панель закрито.", RU: "✅ Панель закрыта.",
    },
    "admin.new_request": {
        EN: "🔔 <b>New Access Request</b>", UK: "🔔 <b>Новий запит доступу</b>",
        RU: "🔔 <b>Новый запрос доступа</b>",
    },
    "admin.choose_action": {
        EN: "Choose an action:", UK: "Оберіть дію:", RU: "Выберите действие:",
    },
    "admin.user_approved": {EN: "User approved", UK: "Користувача схвалено", RU: "Пользователь одобрен"},

    # ── Which tabs an approved person may open ──────────────────────────────
    #
    # The admin taps Approve and then picks the tabs on the same message. The
    # names below are the sidebar's, not the API's: an admin choosing what
    # somebody sees is looking at a dashboard, not at a feature key.
    # Shown when somebody approved for the bot asks it for data belonging to a
    # tab they were not given. Names the reason rather than saying "no": the
    # person did nothing wrong, and the admin who narrowed them is reachable.
    "access.not_your_tab": {
        EN: "This report is not part of your access. Ask an admin if you need it.",
        UK: "Цей звіт не входить у ваш доступ. Зверніться до адміністратора, якщо він потрібен.",
        RU: "Этот отчёт не входит в ваш доступ. Обратитесь к администратору, если он нужен.",
    },
    "access.tabs.title": {
        EN: "Which tabs?", UK: "Які вкладки?", RU: "Какие вкладки?",
    },
    "access.tabs.hint": {
        EN: "Tap to turn a tab on or off, then press Done.",
        UK: "Натисніть, щоб увімкнути або вимкнути вкладку, потім «Готово».",
        RU: "Нажмите, чтобы включить или выключить вкладку, затем «Готово».",
    },
    "access.tabs.done": {EN: "Done", UK: "Готово", RU: "Готово"},
    "access.tabs.granted": {
        EN: "Tabs: {tabs}", UK: "Вкладки: {tabs}", RU: "Вкладки: {tabs}",
    },
    "access.tabs.none": {
        EN: "no tabs — this account sees nothing",
        UK: "жодної вкладки — акаунт не бачить нічого",
        RU: "ни одной вкладки — аккаунт не видит ничего",
    },
    # Shown instead of the checklist when this process cannot reach the
    # dashboard's user list. Says what happened and where to finish the job,
    # because an admin who taps Approve and sees nothing assumes it is broken.
    "access.tabs.unavailable": {
        EN: "Bot access granted. Tabs are set on the dashboard: Admin → Users.",
        UK: "Доступ до бота надано. Вкладки налаштовуються на дашборді: Адмін → Користувачі.",
        RU: "Доступ к боту выдан. Вкладки настраиваются на дашборде: Админ → Пользователи.",
    },
    "access.tabs.failed": {
        EN: "Could not save the tabs — try again from the dashboard.",
        UK: "Не вдалося зберегти вкладки — спробуйте з дашборда.",
        RU: "Не удалось сохранить вкладки — попробуйте с дашборда.",
    },
    "access.preset.full": {EN: "All", UK: "Усі", RU: "Все"},
    "access.preset.standard": {EN: "Standard", UK: "Стандарт", RU: "Стандарт"},
    "access.preset.traffic_only": {EN: "Traffic only", UK: "Лише трафік", RU: "Только трафик"},
    "access.preset.marketing": {EN: "Marketing", UK: "Маркетинг", RU: "Маркетинг"},

    # The sidebar's own names. Kept beside the access strings rather than in a
    # `nav.*` group, because the bot has no navigation — these exist only so an
    # admin can read the checklist.
    "tab.dashboard": {EN: "Dashboard", UK: "Дашборд", RU: "Дашборд"},
    "tab.products": {EN: "Products", UK: "Товари", RU: "Товары"},
    "tab.traffic": {EN: "Traffic", UK: "Трафік", RU: "Трафик"},
    "tab.inventory": {EN: "Inventory", UK: "Склад", RU: "Склад"},
    "tab.reports": {EN: "Reports", UK: "Звіти", RU: "Отчёты"},
    "tab.marketing": {EN: "Marketing", UK: "Маркетинг", RU: "Маркетинг"},
    "tab.margin": {EN: "Margin", UK: "Маржа", RU: "Маржа"},
    "tab.tgbot": {EN: "Telegram bot", UK: "Telegram-бот", RU: "Telegram-бот"},
    "tab.expenses": {EN: "Expenses", UK: "Витрати", RU: "Расходы"},
    "tab.sms": {EN: "SMS", UK: "SMS", RU: "SMS"},
    "admin.user_denied": {EN: "User denied", UK: "Користувача відхилено", RU: "Пользователь отклонён"},
    "admin.user_frozen": {EN: "User frozen", UK: "Користувача заморожено", RU: "Пользователь заморожен"},
    "admin.user_unfrozen": {EN: "User unfrozen", UK: "Користувача розморожено", RU: "Пользователь разморожен"},
    "admin.user_not_found": {EN: "User not found", UK: "Користувача не знайдено", RU: "Пользователь не найден"},
    "admin.action_failed": {EN: "Action failed", UK: "Дія не вдалася", RU: "Действие не удалось"},
    "admin.already_decided": {
        EN: "This request was already decided",
        UK: "Цей запит уже вирішено",
        RU: "Этот запрос уже решён",
    },
    "msg.request_failed": {
        EN: "⚠️ Could not send the request. Try /start again.",
        UK: "⚠️ Не вдалося надіслати запит. Спробуйте /start ще раз.",
        RU: "⚠️ Не удалось отправить запрос. Попробуйте /start ещё раз.",
    },
    "access.unfrozen": {
        EN: "🔓 <b>Account Unfrozen</b>\n\nAn administrator has unfrozen your "
            "account. You can request access again:",
        UK: "🔓 <b>Обліковий запис розморожено</b>\n\nАдміністратор розморозив "
            "ваш обліковий запис. Можна знову надіслати запит доступу:",
        RU: "🔓 <b>Аккаунт разморожен</b>\n\nАдминистратор разморозил ваш "
            "аккаунт. Можно снова отправить запрос доступа:",
    },
    "access.pending_alert": {
        EN: "Your request is pending", UK: "Ваш запит на розгляді",
        RU: "Ваш запрос на рассмотрении",
    },
    "access.frozen_alert": {
        EN: "Account frozen", UK: "Обліковий запис заморожено", RU: "Аккаунт заморожен",
    },

    # ── The Monday question about promotions (`core/promo_asks.py`) ──
    # `{window}` is `fmt_window`'s numeric span; `{items}` is a list already
    # joined, each item escaped for HTML before it is put in.
    "promo_ask.question": {
        EN: "Promotions for {window}?",
        UK: "Акції на {window}?",
        RU: "Акции на {window}?",
    },
    "promo_ask.planned": {
        EN: "Already planned: {items}.",
        UK: "Вже заплановано: {items}.",
        RU: "Уже запланировано: {items}.",
    },
    "promo_ask.planned_item": {
        EN: "“{name}”, {dates}",
        UK: "«{name}», {dates}",
        RU: "«{name}», {dates}",
    },
    "promo_ask.sms": {
        EN: "SMS last week: {items}. If it was a promotion, add it.",
        UK: "SMS минулого тижня: {items}. Якщо це була акція, додайте її.",
        RU: "SMS на прошлой неделе: {items}. Если это была акция, добавьте её.",
    },
    "promo_ask.sms_item": {
        EN: "“{name}”",
        UK: "«{name}»",
        RU: "«{name}»",
    },
    "promo_ask.sms_item_code": {
        EN: "“{name}” (promo code {code})",
        UK: "«{name}» (промокод {code})",
        RU: "«{name}» (промокод {code})",
    },
    "promo_ask.btn_none": {EN: "None", UK: "Немає", RU: "Нет"},
    # Instead of `btn_none` when the question lists promotions already planned.
    "promo_ask.btn_no_other": {EN: "No others", UK: "Інших немає", RU: "Других нет"},
    "promo_ask.btn_add": {EN: "Add", UK: "Додати", RU: "Добавить"},
    "promo_ask.recorded_none": {
        EN: "Recorded: no promotions for {window}",
        UK: "Записано: акцій на {window} немає",
        RU: "Записано: акций на {window} нет",
    },
    "promo_ask.recorded_no_other": {
        EN: "Recorded: no other promotions for {window}",
        UK: "Записано: інших акцій на {window} немає",
        RU: "Записано: других акций на {window} нет",
    },
    "promo_ask.already_recorded": {
        EN: "Already recorded", UK: "Вже записано", RU: "Уже записано",
    },
    "promo_ask.not_approved": {
        EN: "Your access to the bot is not approved, so the answer is not recorded",
        UK: "Ваш доступ до бота не схвалено, тож відповідь не записано",
        RU: "Ваш доступ к боту не одобрен, поэтому ответ не записан",
    },
    "promo_ask.not_recipient": {
        EN: "Only the people this question was sent to can answer it",
        UK: "Відповісти можуть лише ті, кому надіслано це питання",
        RU: "Ответить могут только те, кому отправлен этот вопрос",
    },
    "promo_ask.unknown": {
        EN: "This button no longer works",
        UK: "Ця кнопка вже не діє",
        RU: "Эта кнопка больше не работает",
    },
    "promo_ask.unavailable": {
        EN: "The answer is recorded only when the bot keeps its state in Postgres",
        UK: "Відповідь записується лише тоді, коли бот зберігає дані в Postgres",
        RU: "Ответ записывается, только когда бот хранит данные в Postgres",
    },
    "promo_ask.failed": {
        EN: "Could not record the answer, try again",
        UK: "Не вдалося записати відповідь, спробуйте ще раз",
        RU: "Не удалось записать ответ, попробуйте ещё раз",
    },

    # ── A promotion recorded from an SMS send (`core/promo_from_sms.py`) ──
    # `{campaign}` is escaped for HTML before it is put in; `{dates}` is
    # `promo_sms.days` or `promo_sms.one_day`, `{discount}` is
    # `promo_sms.discount` or `promo_sms.no_discount`, already in the
    # reader's language. A tap the bot cannot place answers with
    # `promo_ask.*`'s refusals, which say the same in both places.
    "promo_sms.recorded": {
        EN: "The SMS campaign “{campaign}” went out. I recorded it as a promotion: "
            "{dates}, {discount}, the whole store. Is that right?",
        UK: "Розсилка «{campaign}» пішла. Записав її як акцію: "
            "{dates}, {discount}, весь магазин. Вірно?",
        RU: "Рассылка «{campaign}» ушла. Записал её как акцию: "
            "{dates}, {discount}, весь магазин. Верно?",
    },
    # `{first}` is a day alone when both days are in one month («с 26 по 30
    # ноября»), a day and its month otherwise («с 30 ноября по 2 декабря»).
    "promo_sms.days": {
        EN: "{first}–{last}",
        UK: "з {first} по {last}",
        RU: "с {first} по {last}",
    },
    "promo_sms.one_day": {
        EN: "one day, {day}",
        UK: "один день — {day}",
        RU: "один день — {day}",
    },
    # Non-breaking before the sign, so «50 %» never wraps in a narrow bubble.
    "promo_sms.discount": {
        EN: "up to {pct} % off",
        UK: "знижка до {pct} %",
        RU: "скидка до {pct} %",
    },
    "promo_sms.no_discount": {
        EN: "no discount stated",
        UK: "знижку не вказано",
        RU: "скидка не указана",
    },
    "promo_sms.btn_confirm": {EN: "Correct", UK: "Вірно", RU: "Верно"},
    "promo_sms.btn_edit": {EN: "Edit", UK: "Змінити", RU: "Изменить"},
    "promo_sms.btn_dismiss": {EN: "Not a promo", UK: "Не акція", RU: "Не акция"},
    "promo_sms.confirmed": {
        EN: "Done: the promotion is in the calendar.",
        UK: "Готово: акція в календарі.",
        RU: "Готово: акция в календаре.",
    },
    "promo_sms.dismissed": {
        EN: "Removed from the calendar.",
        UK: "Прибрав з календаря.",
        RU: "Убрал из календаря.",
    },
    "promo_sms.already_confirmed": {
        EN: "Already confirmed: the promotion is in the calendar.",
        UK: "Вже підтверджено: акція в календарі.",
        RU: "Уже подтверждена: акция в календаре.",
    },
    "promo_sms.already_dismissed": {
        EN: "Already removed from the calendar.",
        UK: "Вже прибрано з календаря.",
        RU: "Уже убрана из календаря.",
    },

    # ── A month after a day number: the genitive ──
    # «26 листопада», «30 ноября». `month.*` above is the nominative, for a
    # label standing alone; a date takes this. The SMS promotion's message
    # writes its days with it, and its parser reads «до 30 листопада» by it.
    "date.month_gen.1": {EN: "January", UK: "січня", RU: "января"},
    "date.month_gen.2": {EN: "February", UK: "лютого", RU: "февраля"},
    "date.month_gen.3": {EN: "March", UK: "березня", RU: "марта"},
    "date.month_gen.4": {EN: "April", UK: "квітня", RU: "апреля"},
    "date.month_gen.5": {EN: "May", UK: "травня", RU: "мая"},
    "date.month_gen.6": {EN: "June", UK: "червня", RU: "июня"},
    "date.month_gen.7": {EN: "July", UK: "липня", RU: "июля"},
    "date.month_gen.8": {EN: "August", UK: "серпня", RU: "августа"},
    "date.month_gen.9": {EN: "September", UK: "вересня", RU: "сентября"},
    "date.month_gen.10": {EN: "October", UK: "жовтня", RU: "октября"},
    "date.month_gen.11": {EN: "November", UK: "листопада", RU: "ноября"},
    "date.month_gen.12": {EN: "December", UK: "грудня", RU: "декабря"},
}


def all_translations(key: str) -> Tuple[str, ...]:
    """Every rendering of `key`, deduplicated, for building a matcher.

    Telegram sends a reply-keyboard tap back as the button's plain text, so the
    handler has to recognise every language's label. Deriving that set from the
    same table the buttons are drawn from is what keeps the two from drifting —
    a label typed by hand into a regex is a button that dies silently, which
    has happened here before over a single U+FE0F.
    """
    entry = _STRINGS.get(key)
    if not entry:
        return ()
    return tuple(dict.fromkeys(entry[lang] for lang in LANGUAGES if entry.get(lang)))
