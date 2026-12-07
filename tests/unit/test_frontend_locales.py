"""The frontend's three dictionaries, against the vocabularies in code.

`access.preset.marketer` reached a production screen as a raw key: the preset
was added to `ACCESS_PRESETS` and its label to nobody. Nothing could have
caught it — the backend's i18n test covers `core/i18n.py`, and the key is
built by interpolation (``t(`access.preset.${key}`)``), so no scan for string
literals would have found it either.

What is checkable is the shape that produced it: a **vocabulary in Python**
rendered through an interpolated key. Every member of one needs a label in all
three languages, and this asserts exactly that rather than pretending to check
every key the frontend uses.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from core.permissions import ACCESS_PRESETS, Role, TAB_FEATURE_KEYS
from core.restock import STATUSES as RESTOCK_STATUSES
from core.sms_refusals import REFUSAL_REASONS
from core.stock_margin import FLAGS as STOCK_MARGIN_FLAGS, KINDS as STOCK_MARGIN_KINDS
from core.ga4 import COLUMNS as FUNNEL_STEPS
from core.utm_classify import FIRST_CHANNEL_OTHER, ORGANIC_CHANNELS
from web.services.ga4_funnel_service import (
    COLD as FUNNEL_COLD, SCOPES as FUNNEL_SCOPES, TYPES as FUNNEL_TYPES, WARM as FUNNEL_WARM,
)

LOCALES = Path(__file__).resolve().parents[2] / "web" / "frontend" / "src" / "locales"
LANGUAGES = ("en", "uk", "ru")


def _load(language: str) -> dict:
    return json.loads((LOCALES / f"{language}.json").read_text(encoding="utf-8"))


DICTIONARIES = {language: _load(language) for language in LANGUAGES}


def _keys_for(prefix: str, vocabulary) -> list[str]:
    return [f"{prefix}{item}" for item in vocabulary]


VOCABULARIES = {
    # `t(`margin.stock.flag.${flag}`)` on a row of the stock-margin table and
    # `…flagLong.` in its panel; `t(`margin.stock.kind.${kind}`)` beside them.
    "margin.stock.flag.": list(STOCK_MARGIN_FLAGS),
    "margin.stock.flagLong.": list(STOCK_MARGIN_FLAGS),
    "margin.stock.kind.": list(STOCK_MARGIN_KINDS),
    # «Дозаказ» on /inventory names each status the server decides on its
    # tile, before a product's cover and in the CSV (`restock.status.${s}`).
    "restock.status.": list(RESTOCK_STATUSES),
    # `t(`access.tab.${tab}`)` in the checklist, the summary and the row.
    "access.tab.": list(TAB_FEATURE_KEYS),
    # `t(`access.preset.${preset.key}`)` on the preset buttons. This is the one
    # that shipped broken.
    "access.preset.": sorted(ACCESS_PRESETS),
    # `t(`profile.${user.role}`)` names the level beside the chips.
    "profile.": [role.value for role in Role],
    # `t(`sms.refusal.${reason}`)` says an SMS campaign refusal in the
    # reader's language (`utils/smsRefusal.ts`); a reason with no sentence
    # falls back to the server's English `detail`.
    "sms.refusal.": sorted(REFUSAL_REASONS),
    # `t(`traffic.organicChannel.${channel}`)` names a row of the organic
    # breakdown on /traffic, and its `…Desc.` twin says how it is decided.
    "traffic.organicChannel.": list(ORGANIC_CHANNELS),
    "traffic.organicChannelDesc.": list(ORGANIC_CHANNELS),
    # `t(`traffic.firstChannel.${channel}`)` names a pixel-only buyer's first
    # channel when it is neither organic nor an ad platform.
    "traffic.firstChannel.": list(FIRST_CHANNEL_OTHER),
    # The GA4 funnel block on /traffic names its traffic types and its steps
    # by interpolation (`traffic.funnelType.${key}`, `traffic.funnelStep.${step}`),
    # and says under each type what it holds (`traffic.funnelTypeDesc.${key}`).
    "traffic.funnelType.": list(FUNNEL_TYPES),
    "traffic.funnelTypeDesc.": list(FUNNEL_TYPES),
    "traffic.funnelStep.": list(FUNNEL_STEPS),
    # Under each GA4 channel the breakdown says, in our words, what it is
    # (`traffic.funnelChannelDesc.${GA4 name}`). A channel GA4 adds later stays
    # as GA4 names it (`i18n.exists`), so only the ones the service sorts into
    # cold and warm are required.
    "traffic.funnelChannelDesc.": sorted(FUNNEL_COLD | FUNNEL_WARM),
    # Whose visits the funnel counts: the scope's short name on the chip and
    # the segments (`traffic.funnel.country.${scope}`), and its label and what
    # it means in the phone's sheet (`…countryOption.`, `…countryNote.`).
    "traffic.funnel.country.": sorted(FUNNEL_SCOPES),
    "traffic.funnel.countryOption.": sorted(FUNNEL_SCOPES),
    "traffic.funnel.countryNote.": sorted(FUNNEL_SCOPES),
}


@pytest.mark.parametrize("language", LANGUAGES)
@pytest.mark.parametrize("prefix,vocabulary", sorted(VOCABULARIES.items()))
def test_every_member_has_a_label(language, prefix, vocabulary):
    missing = [
        key for key in _keys_for(prefix, vocabulary)
        if key not in DICTIONARIES[language]
    ]
    assert not missing, (
        f"{language}.json is missing {missing} — these are built by "
        f"interpolation, so the key itself is what a user sees on screen"
    )


def test_the_three_dictionaries_carry_the_same_keys():
    """A key in one language and not another renders as the key for whoever
    chose the other one — the same failure, one language at a time."""
    reference = set(DICTIONARIES["en"])
    for language in ("uk", "ru"):
        against = set(DICTIONARIES[language])
        assert reference == against, {
            f"only in en": sorted(reference - against),
            f"only in {language}": sorted(against - reference),
        }


def test_no_label_is_left_as_its_own_key():
    """A placeholder like `"access.preset.marketer": "access.preset.marketer"`
    passes the check above and still shows a key on screen."""
    for language, dictionary in DICTIONARIES.items():
        echoes = [k for k, v in dictionary.items() if k == v]
        assert not echoes, f"{language}.json: {echoes}"


def test_every_translation_fills_the_same_holes():
    """`{{count}}` in English and `{{кількість}}` in Ukrainian renders the
    second one as literal braces. i18next fills only the names the code
    passes, so every language must name exactly the same ones — the frontend's
    half of the rule `tests/unit/test_i18n.py` holds for `core/i18n.py`."""
    hole = re.compile(r"\{\{\s*([^}\s]+)\s*\}\}")
    mismatched = {}
    for key, english in DICTIONARIES["en"].items():
        expected = set(hole.findall(english))
        for language in ("uk", "ru"):
            got = set(hole.findall(DICTIONARIES[language].get(key, "")))
            if got != expected:
                mismatched[f"{language}:{key}"] = (sorted(expected), sorted(got))
    assert not mismatched, mismatched
