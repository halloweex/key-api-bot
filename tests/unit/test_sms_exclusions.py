"""Exclusions of an SMS audience, without a database: the wire, the rule, the text.

«Кроме тех, кто…» (the owner, 2026-11-30): up to three rules, each naming phone
numbers that get no SMS — "bought in the last 7 days", "got an SMS in
campaign X". What runs against Postgres — which numbers each rule names, that
the arms of everybody else do not move, the freeze and the CSV — is
`tests/integration/test_sms_exclusions.py`. Here:

* `exclude` is parsed as strictly as `or_groups`, every bound refused with a
  400 that names the rule (`exclude[N]`, counted from 1, as `group N` is), and
  the store is never asked;
* beside `follow_up_of` it is refused like every audience parameter;
* without it the store is asked exactly what it was asked before, and the
  query is the text main rendered before exclusions existed, byte for byte;
* with it, each rule renders its own set and binds its values in order;
* what a frozen campaign records of a rule: the rule, and the dates it
  resolved to.
"""
from __future__ import annotations

import hashlib
import json
from datetime import date, timedelta

import pytest
from fastapi.testclient import TestClient

from core.repositories.customers import (
    EXCLUSION_KINDS, MAX_EXCLUSION_RULES, SmsAudienceFilters, SmsAudienceGroup,
    SmsExclusionRule, exclusion_fragments, sms_segments_fragments,
)
from core.sql_dialect import DUCKDB, POSTGRES, sms_segments_select
from core.validators import INT32_MAX
from tests.helpers.sms_api import _FakeStore, _headers
from tests.sql_helper import strip_comments_and_literals
from web.main import app
from web.routes.api import customers as api

SEGMENTS = "/api/customers/sms-segments"
EXPORT = "/api/customers/sms-segments/export/csv"
CAMPAIGNS = "/api/customers/sms-campaigns"
TODAY = date(2026, 11, 30)


@pytest.fixture
def store(monkeypatch):
    from web.ratelimit import limiter

    limiter.reset()
    fake = _FakeStore()

    async def _get_store():
        return fake

    monkeypatch.setattr("web.routes.api.customers.get_store", _get_store)
    yield fake
    limiter.reset()


def _get(params, path=SEGMENTS):
    return TestClient(app).get(path, params=params, headers=_headers())


def _exclude(*rules) -> dict:
    return {"exclude": json.dumps(list(rules))}


# ─── The wire ────────────────────────────────────────────────────────────────

class TestARuleIsParsed:

    def test_every_field_of_a_purchase(self):
        (rule,) = api._exclusion_rules(json.dumps([{
            "kind": "bought", "period_from": "2026-11-26", "period_to": "2026-11-30",
            "brands": [" Anua ", "anua", "COSRX"], "category_ids": [10, 10, 11],
            "promocode": " BF2026 ", "source_ids": [4, 7, 4],
        }]))
        # Normalised as a group's filters are: blanks and duplicates gone,
        # the order kept, spacing forgiven.
        assert rule == SmsExclusionRule(
            kind="bought", period_from=date(2026, 11, 26), period_to=date(2026, 11, 30),
            brands=("Anua", "COSRX"), category_ids=(10, 11), promocode="BF2026",
            source_ids=(4, 7))

    @pytest.mark.parametrize("raw,rule", [
        ({"kind": "bought"}, SmsExclusionRule(kind="bought")),
        ({"kind": "bought", "period_days": 7}, SmsExclusionRule(kind="bought", period_days=7)),
        ({"kind": "bought", "period_from": "2026-11-26"},
         SmsExclusionRule(kind="bought", period_from=date(2026, 11, 26))),
        ({"kind": "bought", "period_to": "2026-11-26"},
         SmsExclusionRule(kind="bought", period_to=date(2026, 11, 26))),
        ({"kind": "bought", "brands": ["  "]}, SmsExclusionRule(kind="bought")),
        ({"kind": "bought", "promocode": "   "}, SmsExclusionRule(kind="bought")),
        ({"kind": "sms", "days": 3}, SmsExclusionRule(kind="sms", days=3)),
        ({"kind": "sms", "days": 0}, SmsExclusionRule(kind="sms", days=0)),
        ({"kind": "sms", "campaign": " bf-2026-11-26 "},
         SmsExclusionRule(kind="sms", campaign="bf-2026-11-26")),
    ], ids=["anything ever", "last N days", "since a date", "up to a date",
            "a blank brand is none", "a blank promocode is none", "sms days",
            "sms today", "sms campaign"])
    def test_each_shape(self, raw, rule):
        assert api._exclusion_rules(json.dumps([raw])) == [rule]

    def test_rules_keep_their_order(self):
        rules = api._exclusion_rules(json.dumps([
            {"kind": "sms", "days": 3}, {"kind": "bought", "period_days": 7},
            {"kind": "sms", "campaign": "x"}]))
        assert [r.kind for r in rules] == ["sms", "bought", "sms"]

    def test_absent_is_no_rule(self):
        assert api._exclusion_rules(None) == []


class TestEveryBoundIsRefusedNamingTheRule:
    """A 400 whose detail names the rule, and the store never asked."""

    @pytest.mark.parametrize("rules,needle", [
        # The shape.
        ("not json", "exclude: Invalid JSON"),
        ('{"kind": "bought"}', "exclude: Input should be a valid array"),
        ("[]", "exclude must hold at least one rule"),
        ("[1]", "exclude[1]"),
        ('[{}]', "exclude[1]: Unable to extract tag"),
        ('[{"kind": "bougth"}]', "exclude[1]: Input tag 'bougth'"),
        ('[{"kind": "bought", "period_dayz": 7}]', "exclude[1]: period_dayz: Extra inputs"),
        ('[{"kind": "sms", "days": 3, "brands": ["Anua"]}]', "exclude[1]: brands: Extra"),
        # Strict types: no quiet coercion.
        ('[{"kind": "bought", "period_days": "7"}]', "exclude[1]: period_days"),
        ('[{"kind": "bought", "period_days": true}]', "exclude[1]: period_days"),
        ('[{"kind": "bought", "period_days": 7.5}]', "exclude[1]: period_days"),
        ('[{"kind": "bought", "brands": "Anua"}]', "exclude[1]: brands"),
        ('[{"kind": "bought", "category_ids": ["10"]}]', "exclude[1]: category_ids.0"),
        ('[{"kind": "sms", "days": "3"}]', "exclude[1]: days"),
        ('[{"kind": "bought", "period_from": "yesterday"}]', "exclude[1]: period_from"),
        ('[{"kind": "bought", "period_to": "2026-11-30T00:00:00"}]', "exclude[1]: period_to"),
        # The numbers.
        ('[{"kind": "bought", "period_days": -1}]', "exclude[1]: period_days"),
        ('[{"kind": "bought", "period_days": 3651}]', "exclude[1]: period_days"),
        ('[{"kind": "sms", "days": -1}]', "exclude[1]: days"),
        ('[{"kind": "sms", "days": 366}]', "exclude[1]: days"),
        (json.dumps([{"kind": "bought", "category_ids": [INT32_MAX + 1]}]),
         "exclude[1]: category_ids.0"),
        (json.dumps([{"kind": "bought", "category_ids": [-INT32_MAX - 2]}]),
         "exclude[1]: category_ids.0"),
        (json.dumps([{"kind": "bought", "source_ids": [INT32_MAX + 1]}]),
         "exclude[1]: source_ids.0"),
        # The lengths.
        (json.dumps([{"kind": "bought", "brands": [f"b{i}" for i in range(51)]}]),
         "exclude[1]: brands"),
        (json.dumps([{"kind": "bought", "brands": ["x" * 201]}]), "exclude[1]: brands.0"),
        (json.dumps([{"kind": "bought", "promocode": "x" * 101}]), "exclude[1]: promocode"),
        (json.dumps([{"kind": "sms", "campaign": "x" * 101}]), "exclude[1]: campaign"),
        (json.dumps([{"kind": "bought", "category_ids": list(range(1, 102))}]),
         "exclude[1]: category_ids"),
        (json.dumps([{"kind": "bought"}] * (MAX_EXCLUSION_RULES + 1)),
         f"at most {MAX_EXCLUSION_RULES} exclusions"),
        # What a rule means.
        ('[{"kind": "bought", "period_days": 7, "period_from": "2026-11-01"}]',
         "exclude[1]: period_days and period_from/period_to are two ways"),
        ('[{"kind": "bought", "period_days": 7, "period_to": "2026-11-01"}]',
         "exclude[1]: period_days and period_from/period_to are two ways"),
        ('[{"kind": "bought", "period_from": "2026-11-30", "period_to": "2026-11-29"}]',
         "exclude[1]: period_from must not exceed period_to"),
        ('[{"kind": "bought", "period_from": "1999-12-31"}]',
         "exclude[1]: period_from: Date must be between 2000-01-01 and 2099-12-31"),
        ('[{"kind": "bought", "period_to": "2100-01-01"}]',
         "exclude[1]: period_to: Date must be between 2000-01-01 and 2099-12-31"),
        # Opencart (3) is synced and never revenue; 6 is no source at all.
        ('[{"kind": "bought", "source_ids": [3]}]', "exclude[1]: source_ids: 3 is not an active"),
        ('[{"kind": "bought", "source_ids": [4, 6]}]', "exclude[1]: source_ids: 6 is not an active"),
        ('[{"kind": "sms"}]', "exclude[1]: an SMS rule is the last N days or one campaign"),
        ('[{"kind": "sms", "days": 3, "campaign": "x"}]',
         "exclude[1]: an SMS rule is the last N days or one campaign"),
        ('[{"kind": "sms", "campaign": "  "}]', "exclude[1]: campaign must name a campaign"),
        # The rule is named by its place among the rules.
        ('[{"kind": "bought"}, {"kind": "sms", "days": 400}]', "exclude[2]: days"),
        ('[{"kind": "bought"}, {"kind": "sms"}, {"kind": "bought"}]', "exclude[2]: an SMS rule"),
        ('[{"kind": "bought"}, {"kind": "bought"}, {"kind": "bought", "period_days": -2}]',
         "exclude[3]: period_days"),
    ])
    def test_a_bad_rule_is_a_400_that_names_it(self, store, rules, needle):
        r = _get({"exclude": rules})
        assert r.status_code == 400, r.text
        assert needle in r.json()["detail"], r.json()["detail"]
        assert store.calls == []

    @pytest.mark.parametrize("rule", [
        {"kind": "bought", "period_days": 0},
        {"kind": "bought", "period_days": 3650},
        {"kind": "bought", "period_from": "2000-01-01", "period_to": "2099-12-31"},
        {"kind": "bought", "period_from": "2026-11-30", "period_to": "2026-11-30"},
        {"kind": "bought", "brands": [f"b{i}" for i in range(50)]},
        {"kind": "bought", "brands": ["x" * 200], "promocode": "x" * 100},
        {"kind": "bought", "category_ids": [INT32_MAX, -INT32_MAX - 1]},
        {"kind": "bought", "source_ids": [1, 2, 4, 5, 7]},
        {"kind": "sms", "days": 0},
        {"kind": "sms", "days": 365},
        {"kind": "sms", "campaign": "x" * 100},
    ], ids=["0 days", "3650 days", "the widest dates", "one day", "50 brands",
            "the longest texts", "int32 both ends", "every active source",
            "sms today", "sms a year", "the longest campaign"])
    def test_the_edges_of_every_bound_are_accepted(self, store, rule):
        r = _get(_exclude(rule))
        assert r.status_code == 200, r.text
        assert len(store.calls[0]["exclusions"]) == 1

    def test_three_rules_are_accepted(self, store):
        r = _get(_exclude(*[{"kind": "bought"}] * MAX_EXCLUSION_RULES))
        assert r.status_code == 200, r.text
        assert len(store.calls[0]["exclusions"]) == MAX_EXCLUSION_RULES

    def test_a_huge_parameter_is_refused_before_parsing(self, store):
        """As long as `or_groups` may be, and no longer."""
        r = _get({"exclude": "[" + " " * 8_000 + "]"})
        assert r.status_code == 400
        assert r.json()["detail"] == "exclude is too long"
        assert store.calls == []

    @pytest.mark.parametrize("path,params", [
        (EXPORT, {"campaign": "probe"}),
        (CAMPAIGNS, {"campaign": "probe"}),
    ])
    def test_the_export_and_the_freeze_refuse_the_same_way(self, store, path, params):
        bad = json.dumps([{"kind": "sms", "days": 400}])
        client = TestClient(app)
        if path == CAMPAIGNS:
            r = client.post(path, params=dict(params, exclude=bad), headers=_headers())
        else:
            r = client.get(path, params=dict(params, exclude=bad), headers=_headers())
        assert r.status_code == 400, r.text
        assert r.json()["detail"].startswith("exclude[1]: days")
        assert store.calls == [] and store.freezes == []


class TestTheStoreIsAskedWhatWasAsked:

    def test_without_exclude_the_call_is_the_one_before_exclusions(self, store):
        """No `exclusions` key at all — not an empty one: the store is asked
        exactly what it was asked before they existed."""
        r = _get({"grouping": "single"})
        assert r.status_code == 200, r.text
        assert "exclusions" not in store.calls[0]

    def test_the_rules_reach_the_store_in_order(self, store):
        r = _get(_exclude({"kind": "sms", "campaign": "bf"},
                          {"kind": "bought", "period_days": 7, "brands": ["Anua"]}))
        assert r.status_code == 200, r.text
        assert store.calls[0]["exclusions"] == [
            SmsExclusionRule(kind="sms", campaign="bf"),
            SmsExclusionRule(kind="bought", period_days=7, brands=("Anua",)),
        ]

    @pytest.mark.parametrize("path", [EXPORT, CAMPAIGNS])
    def test_the_export_and_the_freeze_pass_them_too(self, store, path):
        """One query string, one roster: the routes that freeze and export
        ask the store with the preview's rules."""
        params = dict(_exclude({"kind": "bought", "period_days": 7}), campaign="probe")
        client = TestClient(app)
        if path == CAMPAIGNS:
            r = client.post(path, params=params, headers=_headers())
        else:
            r = client.get(path, params=params, headers=_headers())
        assert r.status_code == 200, r.text
        assert store.calls[0]["exclusions"] == [
            SmsExclusionRule(kind="bought", period_days=7)]


class TestAFollowUpRefusesExclusions:

    def test_exclude_beside_follow_up_of_is_refused(self, store):
        """A follow-up goes to exactly the people its root reached, less
        whoever bought since; an exclusion would narrow it like any other
        audience parameter, so it is refused as they are."""
        r = _get(dict(_exclude({"kind": "bought", "period_days": 7}),
                      follow_up_of="oct-main", campaign="oct-push"))
        assert r.status_code == 400, r.text
        body = r.json()
        assert body["reason"] == "follow_up_narrowed"
        assert body["params"] == ["exclude"]
        assert store.calls == []

    def test_even_a_malformed_one(self, store):
        """Refused for being there, before it is read."""
        r = _get({"exclude": "not json", "follow_up_of": "oct-main",
                  "campaign": "oct-push"})
        assert r.status_code == 400
        assert r.json()["reason"] == "follow_up_narrowed"

    def test_it_is_an_audience_shaping_parameter(self):
        assert "exclude" in api._AUDIENCE_SHAPING_PARAMS

    def test_it_is_not_a_groups_condition(self):
        """`_sms_segment_params`' signature is a group's conditions, which
        `or_groups` mirrors; a rule is not one of them."""
        import inspect

        assert "exclude" not in inspect.signature(api._sms_segment_params).parameters


class TestTheWireIsTheRule:
    """The keys the page sends are the rule's own fields, so what a frozen
    campaign echoes (`as_dict`) reads back through the same parser."""

    def test_every_wire_key_is_a_field_of_the_rule(self):
        from dataclasses import fields

        own = {f.name for f in fields(SmsExclusionRule)}
        for model in (api._ExcludeBoughtParams, api._ExcludeSmsParams):
            assert set(model.model_fields) <= own, model.__name__
        assert set(EXCLUSION_KINDS) == {"bought", "sms"}

    @pytest.mark.parametrize("rule", [
        SmsExclusionRule(kind="bought", period_days=7, brands=("Anua",),
                         category_ids=(10,), promocode="BF", source_ids=(4, 7)),
        SmsExclusionRule(kind="bought", period_from=date(2026, 11, 26)),
        SmsExclusionRule(kind="sms", days=3),
        SmsExclusionRule(kind="sms", campaign="bf-2026-11-26"),
    ], ids=["a purchase", "since a date", "sms days", "sms campaign"])
    def test_an_echo_parses_back_into_the_same_rule(self, rule):
        echo = rule.as_dict(TODAY)
        echo.pop("resolved")
        assert api._exclusion_rules(json.dumps([echo])) == [rule]


# ─── The rule ────────────────────────────────────────────────────────────────

class TestTheRuleHoldsItsOwnShape:
    """The API refuses these first; the rule refuses them where the SQL is
    built, so no other caller can render a half-said exclusion."""

    @pytest.mark.parametrize("kwargs,message", [
        (dict(kind="nope"), "one of bought, sms"),
        (dict(kind="bought", days=3), "no days or campaign"),
        (dict(kind="bought", campaign="x"), "no days or campaign"),
        (dict(kind="bought", period_days=7, period_from=date(2026, 1, 1)), "not both"),
        (dict(kind="bought", period_days=7, period_to=date(2026, 1, 1)), "not both"),
        (dict(kind="bought", period_days=-1), "must not be negative"),
        (dict(kind="bought", period_from=date(2026, 3, 1), period_to=date(2026, 1, 1)),
         "period_from must not exceed period_to"),
        (dict(kind="sms"), "exactly one"),
        (dict(kind="sms", days=3, campaign="x"), "exactly one"),
        (dict(kind="sms", days=-1), "must not be negative"),
        (dict(kind="sms", campaign=""), "campaign must name a campaign"),
        (dict(kind="sms", days=3, brands=("Anua",)), "names no purchase"),
        (dict(kind="sms", days=3, period_days=7), "names no purchase"),
    ])
    def test_a_half_said_rule_cannot_be_built(self, kwargs, message):
        with pytest.raises(ValueError, match=message):
            SmsExclusionRule(**kwargs)


class TestWhatAFrozenCampaignRecords:
    """`criteria.exclude`: the rule as the API takes it, unset fields
    dropped, and `resolved` — the dates it used, so "the last 7 days" of a
    campaign frozen in November still says which seven."""

    @pytest.mark.parametrize("rule,echo", [
        (SmsExclusionRule(kind="bought", period_days=7),
         {"kind": "bought", "period_days": 7,
          # Seven days back and today: N days is N + 1 calendar days.
          "resolved": {"from": "2026-11-23", "to": "2026-11-30"}}),
        (SmsExclusionRule(kind="bought", period_days=0),
         {"kind": "bought", "period_days": 0,
          "resolved": {"from": "2026-11-30", "to": "2026-11-30"}}),
        (SmsExclusionRule(kind="bought", period_from=date(2026, 11, 26),
                          period_to=date(2026, 11, 30), brands=("Anua",)),
         {"kind": "bought", "period_from": "2026-11-26", "period_to": "2026-11-30",
          "brands": ["Anua"],
          "resolved": {"from": "2026-11-26", "to": "2026-11-30"}}),
        (SmsExclusionRule(kind="bought", period_from=date(2026, 11, 26)),
         {"kind": "bought", "period_from": "2026-11-26",
          "resolved": {"from": "2026-11-26", "to": None}}),
        (SmsExclusionRule(kind="bought", period_to=date(2026, 11, 1)),
         {"kind": "bought", "period_to": "2026-11-01",
          "resolved": {"from": None, "to": "2026-11-01"}}),
        (SmsExclusionRule(kind="bought", category_ids=(10, 11), promocode="BF",
                          source_ids=(7,)),
         {"kind": "bought", "category_ids": [10, 11], "promocode": "BF",
          "source_ids": [7], "resolved": {"from": None, "to": None}}),
        (SmsExclusionRule(kind="sms", days=3),
         {"kind": "sms", "days": 3, "resolved": {"since": "2026-11-27"}}),
        (SmsExclusionRule(kind="sms", days=0),
         {"kind": "sms", "days": 0, "resolved": {"since": "2026-11-30"}}),
    ], ids=["last 7 days", "today", "a range and a brand", "since a date",
            "up to a date", "all time, content only", "sms 3 days", "sms today"])
    def test_the_echo(self, rule, echo):
        assert rule.as_dict(TODAY) == echo
        json.dumps(echo)  # it travels as JSON, in the campaign's criteria

    def test_a_campaign_rule_records_when_that_campaign_went_out(self):
        from datetime import datetime, timezone

        sent = datetime(2026, 11, 26, 9, 0, tzinfo=timezone.utc)
        assert SmsExclusionRule(kind="sms", campaign="bf").as_dict(TODAY, sent) == {
            "kind": "sms", "campaign": "bf",
            "resolved": {"sentAt": "2026-11-26T09:00:00+00:00"}}


# ─── The text ────────────────────────────────────────────────────────────────

def _fragments(dialect, exclusions=(), today=TODAY):
    groups = [
        SmsAudienceGroup(365, SmsAudienceFilters(period_orders_min=2,
                                                 period_from=date(2026, 1, 1))),
        SmsAudienceGroup(92, SmsAudienceFilters(brands=("Anua",), bought_within_days=30)),
        SmsAudienceGroup(3650, SmsAudienceFilters(period_orders_max=0, period_days=60)),
    ]
    return sms_segments_fragments(
        groups, order_lines=dialect.order_lines, ltv_basis="margin",
        sales_type="retail", tiers=["VIP", "CORE"], grouping="rfm",
        vip_ltv=5500.0, core_ltv=2750.0, core_min_orders=2,
        reactivation_max_recency=120, exclusions=exclusions, today=today,
    )


EVERY_KIND = [
    SmsExclusionRule(kind="bought", period_days=7, brands=("Anua", "Cosrx"),
                     category_ids=(10,), source_ids=(4, 7), promocode="BF"),
    SmsExclusionRule(kind="sms", days=3),
    SmsExclusionRule(kind="sms", campaign="bf-2026-11-26"),
]


class TestWithoutExclusionsTheQueryIsMains:
    """The text main rendered at c010cde4, before exclusions existed, for
    these fragments — three groups, a period every way, a level subset. The
    goldens (`tests/integration/golden/sms_*.json`) hold what that text
    selects; these hold the text itself. A change to the audience body that
    is meant moves these too: update the literals in the same commit, as
    `tests/unit/test_warehouse_sql.py` holds the Silver text to 57fd7c22's."""

    MAIN = {
        "postgres": ("e28024b802760cf30f78a61e7a30b84b624e114e928d8d350334acc77c2f596c", 13906),
        "duckdb": ("2ceeb21383140b1c3d0a894a466c4f2142d36d343a1f0f84dc150b861d323c5b", 13880),
    }

    @pytest.mark.parametrize("dialect", [POSTGRES, DUCKDB], ids=lambda d: d.name)
    def test_byte_for_byte(self, dialect):
        fragments, params, _window = _fragments(dialect)
        sql = sms_segments_select(dialect, **fragments)
        assert (hashlib.sha256(sql.encode()).hexdigest(), len(sql)) == self.MAIN[dialect.name]
        assert sql.count("?") == len(params)

    def test_no_exclusions_key_and_no_new_parameter(self):
        fragments, params, _ = _fragments(POSTGRES)
        assert "exclusions" not in fragments
        with_none, params_none, _ = _fragments(POSTGRES, exclusions=[])
        assert with_none == fragments and params_none == params

    def test_nothing_of_the_exclusions_is_in_the_text(self):
        fragments, _params, _ = _fragments(POSTGRES)
        sql = sms_segments_select(POSTGRES, **fragments)
        for name in ("excluded_", "screened", "buyer_numbers", "notExcluded"):
            assert name not in sql
        assert "SELECT * FROM eligible\n" in sql


class TestWithExclusions:

    def _sql(self, rules, dialect=POSTGRES):
        fragments, params, _ = _fragments(dialect, exclusions=rules)
        return sms_segments_select(dialect, **fragments), params

    def test_every_placeholder_has_its_value(self):
        sql, params = self._sql(EVERY_KIND)
        assert sql.count("?") == len(params)
        assert "{" not in sql and "}" not in sql

    def test_the_values_bind_after_the_groups_and_before_the_level_subset(self):
        """Textual order: each rule's values in turn, between the last
        group's and the level subset's."""
        _sql, without = self._sql([])
        _sql, params = self._sql(EVERY_KIND)
        rule_values = [
            TODAY - timedelta(days=7), "Anua", "Cosrx", 10, 10, 4, 7, "BF",
            TODAY - timedelta(days=3),
            "bf-2026-11-26",
        ]
        assert params == without[:-2] + rule_values + ["VIP", "CORE"]

    def test_each_rule_is_its_own_set_and_one_bit(self):
        sql, _ = self._sql(EVERY_KIND)
        for n in (1, 2, 3):
            assert f"excluded_{n} AS (" in sql
            assert f"LEFT JOIN excluded_{n} x{n} ON x{n}.number = right(e.phone, 9)" in sql
            assert f"AS f_excluded_{n}" in sql
        assert "ELSE 1 END" in sql and "ELSE 2 END" in sql and "ELSE 4 END" in sql
        assert "SELECT * FROM screened\n" in sql
        # One pass over the buyers' numbers, shared by every purchase rule.
        assert sql.count("buyer_numbers AS (") == 1

    def test_an_sms_rule_alone_reads_no_buyers_numbers(self):
        sql, _ = self._sql([SmsExclusionRule(kind="sms", days=3)])
        assert "buyer_numbers" not in sql

    def test_after_the_dedupe(self):
        """The exclusions read `eligible`, the numbers the one-SMS-per-phone
        rule left, and nothing before it reads them — so they cannot change
        which record wins a number."""
        sql, _ = self._sql(EVERY_KIND)
        assert sql.index("eligible AS (") < sql.index("excluded_1 AS (") \
            < sql.index("screened AS (") < sql.index("selected AS (")
        before_dedupe = sql[:sql.index("eligible AS (")]
        assert "excluded" not in strip_comments_and_literals(before_dedupe)
        assert "FROM eligible e" in sql[sql.index("screened AS ("):]

    def test_a_purchase_is_any_sales_type_on_an_active_source_never_a_return(self):
        sql, _ = self._sql([SmsExclusionRule(kind="bought", period_days=7)])
        cte = sql[sql.index("excluded_1 AS ("):sql.index("screened AS (")]
        code = strip_comments_and_literals(cte)
        assert "NOT xl.is_return" in code and "xl.is_active_source" in code
        assert "sales_type" not in code

    def test_a_message_is_a_sent_campaigns_accepted_target(self):
        sql, _ = self._sql([SmsExclusionRule(kind="sms", days=3)])
        cte = sql[sql.index("excluded_1 AS ("):sql.index("screened AS (")]
        assert "c.sent_at IS NOT NULL" in cte
        assert "m.assignment = 'target'" in cte
        assert "(m.message_id IS NOT NULL OR m.delivery_status = 'Accepted')" in cte

    def test_the_two_engines_differ_only_in_table_names(self):
        undo = {
            POSTGRES: [(POSTGRES.order_lines, "@lines"), (POSTGRES.buyers, "@buyers"),
                       (POSTGRES.sms_campaign_members, "@members"),
                       (POSTGRES.sms_campaigns, "@campaigns")],
            DUCKDB: [(DUCKDB.order_lines, "@lines"), (DUCKDB.buyers, "@buyers"),
                     (DUCKDB.sms_campaign_members, "@members"),
                     (DUCKDB.sms_campaigns, "@campaigns")],
        }

        def exclusions_part(dialect):
            sql, _ = self._sql(EVERY_KIND, dialect)
            part = sql[sql.index("buyer_numbers AS ("):sql.index("selected AS (")]
            for name, hole in undo[dialect]:
                part = part.replace(name, hole)
            return part

        assert exclusions_part(POSTGRES) == exclusions_part(DUCKDB)

    def test_no_day_is_asked_of_the_engine(self):
        """A relative period is bound as the dates it resolved to — the dates
        frozen with the campaign — so the rules read no clock at all."""
        sql, _ = self._sql(EVERY_KIND)
        part = strip_comments_and_literals(
            sql[sql.index("buyer_numbers AS ("):sql.index("selected AS (")])
        assert "now()" not in part and "CURRENT_DATE" not in part

    def test_an_unknown_kind_is_refused_where_it_renders(self):
        with pytest.raises(ValueError, match="unknown exclusion kind"):
            sms_segments_select(POSTGRES, **dict(_fragments(POSTGRES)[0],
                                                 exclusions=[("nope", "TRUE")]))


class TestThePredicates:
    """What narrows each rule's set, over the order line `xl` or the member
    `m` and its campaign `c`."""

    @pytest.mark.parametrize("rule,sql,params", [
        (SmsExclusionRule(kind="bought"), "TRUE", []),
        (SmsExclusionRule(kind="bought", period_days=7),
         "xl.order_date >= ?", [date(2026, 11, 23)]),
        (SmsExclusionRule(kind="bought", period_from=date(2026, 11, 1),
                          period_to=date(2026, 11, 5)),
         "xl.order_date >= ? AND xl.order_date <= ?", [date(2026, 11, 1), date(2026, 11, 5)]),
        (SmsExclusionRule(kind="bought", period_to=date(2026, 11, 5)),
         "xl.order_date <= ?", [date(2026, 11, 5)]),
        (SmsExclusionRule(kind="bought", brands=("Anua",)), "xl.brand IN (?)", ["Anua"]),
        (SmsExclusionRule(kind="bought", category_ids=(10, 11)),
         "(xl.category_id IN (?, ?) OR xl.parent_category_id IN (?, ?))", [10, 11, 10, 11]),
        (SmsExclusionRule(kind="bought", source_ids=(7,)), "xl.source_id IN (?)", [7]),
        (SmsExclusionRule(kind="bought", promocode="bf"),
         "upper(xl.promocode) = upper(?)", ["bf"]),
        (SmsExclusionRule(kind="sms", days=3),
         "(c.sent_at AT TIME ZONE 'Europe/Kyiv')::date >= ?", [date(2026, 11, 27)]),
        (SmsExclusionRule(kind="sms", campaign="bf"), "c.campaign = ?", ["bf"]),
    ], ids=["anything ever", "last N days", "a range", "up to a date", "a brand",
            "a category's branch", "a source", "a promocode", "sms days", "sms campaign"])
    def test_the_predicate(self, rule, sql, params):
        assert rule.predicate(TODAY) == (sql, params)

    def test_the_count_of_rules_is_bounded(self):
        with pytest.raises(ValueError, match=f"at most {MAX_EXCLUSION_RULES}"):
            exclusion_fragments([SmsExclusionRule(kind="bought")] * (MAX_EXCLUSION_RULES + 1),
                                TODAY)
