"""Every key an emitter can produce is registered, and nothing else is.

The registry in core/alerting.py is only worth having if it cannot drift from
the code: an unregistered key would silently get the inert default, and a
stale entry would document a condition nobody can raise. So this test
*computes* the emittable set from the emitters themselves — AST for literals
and generator call-sites, imports for the enumerable families — and compares
both directions. Adding a check or an alert without registering it fails the
suite; that failure is the registration prompt.

AST, not grep: a name in a comment or a docstring must not count (the
project's standing rule — assert on structure, not prose).
"""
from __future__ import annotations

import ast
from pathlib import Path

from core.alerting import (
    EXCLUDED_MESSAGE_KEYS,
    REGISTRY,
    Kind,
    spec_for,
)

ROOT = Path(__file__).resolve().parents[2]


def _parse(path: str) -> ast.AST:
    return ast.parse((ROOT / path).read_text())


def _const_str(node: ast.AST) -> "str | None":
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


# ─── Collectors, one per family of emitted names ────────────────────────────

def collect_static_check_names() -> set:
    """Every literal check_name=... across the modules that build findings."""
    names = set()
    for path in ("core/data_quality.py", "core/mirror_reconciliation.py",
                 "core/ch_silver.py", "core/ch_gold.py", "core/ch_history.py",
                 "core/ch_rust_shadow.py",
                 "core/pg_order_versions.py",
                 "core/pg_warehouse_dq.py",
                 # The scheduler builds two gating findings of its own:
                 # mirror_backfill_pending (the PG arm) and
                 # ch_reconcile_pending (the ClickHouse arm).
                 "core/scheduler.py"):
        for node in ast.walk(_parse(path)):
            if isinstance(node, ast.Call):
                for kw in node.keywords:
                    if kw.arg == "check_name" and _const_str(kw.value) is not None:
                        names.add(kw.value.value)
    # The Postgres twins name their blindness findings from module constants,
    # one per guard plus the collapsed form — a declared family, like disk's
    # and memory's. (The invalid-flag form went with `KS_DQ_PG_WAREHOUSE`'s
    # reader in step 14's S14-14.)
    from core import pg_warehouse_dq

    names |= set(pg_warehouse_dq.UNWATCHED_NAMES.values())
    names.add(pg_warehouse_dq.WHOLE_UNWATCHED)
    # The chain invariants name theirs from module constants too, for the same
    # reason: the check functions read them, so a literal in the finding and a
    # literal in `CONDITIONS` would be two places to change.
    from core import pg_chain_invariants

    names |= set(pg_chain_invariants.CONDITIONS)
    names.add(pg_chain_invariants.UNWATCHED)
    # The analysts' captures (revision 0036): a family over their tables, one
    # key per table, from the function their watch files by — and that
    # `tests/unit/test_analytics_captures.py` holds to every name `judge` can
    # file.
    from core import analytics_captures

    names |= set(analytics_captures.conditions())
    # The batches handed to the Rust worker, the same way: `judge` files the
    # module's constants (tests/unit/test_k2_watch.py holds that).
    from core import k2_watch

    names |= set(k2_watch.CONDITIONS)
    # К3's shadow, the same way (tests/unit/test_rust_k3_shadow.py holds that).
    from core import rust_k3_shadow

    names |= set(rust_k3_shadow.CONDITIONS)
    # What the worker wrote against KeyCRM's answers, a condition a landing
    # (tests/unit/test_landing_values.py holds that).
    from core import landing_values

    names |= {*landing_values.CONDITIONS, landing_values.COMPARED}
    # What was loaded against what KeyCRM has, the same way
    # (tests/unit/test_load_completeness.py and test_load_orders.py hold that).
    from core import load_completeness, load_orders

    for module in (load_completeness, load_orders):
        names |= {*module.CONDITIONS, *module.EVENTS}
    # The night's judge of ClickHouse's copy: the WARNs it names from module
    # constants. Its CRITICALs are literals, here and in core/ch_silver.py.
    from core import ch_rust_shadow

    names |= {ch_rust_shadow.LIVE_STALE, ch_rust_shadow.LIVE_FAILING,
              ch_rust_shadow.UNREACHABLE, ch_rust_shadow.PENDING}
    return names


# `collect_generated_check_names` read the DuckDB scan's (table, column) call
# sites — `_pk_uniqueness_check`, `_fk_orphan_check`, `_null_constraint_check`,
# `_value_domain_check` — until step 14's S14-14 deleted them with the scan.
# Nothing generates a check name from call arguments any more;
# `tests/unit/test_rollback_condition_names.py` holds the families unregistered.


def collect_freshness_names() -> set:
    from core.data_quality import FRESHNESS_THRESHOLDS

    return {f"freshness_{entity}" for entity in FRESHNESS_THRESHOLDS}


def collect_literal_send_keys() -> set:
    """Every literal key=... passed to a send/throttle call, all emitters."""
    keys = set()
    for path in ("core/scheduler.py", "core/store.py", "bot/main.py",
                 # The derivation's pages while the Rust worker runs it.
                 "core/rust_derive_live.py",
                 "core/prediction_service.py", "web/routes/api/webhooks.py"):
        for node in ast.walk(_parse(path)):
            if isinstance(node, ast.Call):
                for kw in node.keywords:
                    # `key=` is the legacy throttle argument; `bucket=` and
                    # `conditions=[...]` are the Gate's (step 02). All three
                    # name conditions when they are literals.
                    if kw.arg in ("key", "bucket") and _const_str(kw.value) is not None:
                        keys.add(kw.value.value)
                    if kw.arg == "conditions" and isinstance(kw.value, ast.List):
                        for element in kw.value.elts:
                            value = _const_str(element)
                            if value is not None:
                                keys.add(value)
                # _send_warehouse_alert(msg, "warehouse:...") passes the key
                # positionally as the second argument.
                func = node.func
                if (isinstance(func, ast.Attribute)
                        and func.attr == "_send_warehouse_alert"
                        and len(node.args) == 2):
                    value = _const_str(node.args[1])
                    if value is not None:
                        keys.add(value)
            # The validator picks its key by assigning validation_alert_key
            # and sends it two hundred lines later — an assignment, not a
            # call argument, so the call-scanner above cannot see it.
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if getattr(target, "id", "") == "validation_alert_key":
                        value = _const_str(node.value)
                        if value is not None:
                            keys.add(value)
    return keys


def collect_family_keys() -> set:
    """Keys built at runtime from enumerable inputs, family by family.

    Each family here mirrors one f-string in the code; the inputs are imported
    from the same constants the code reads, so a new severity level or webhook
    kind extends this set without the test knowing the string by heart.
    """
    keys = set()

    # disk: "disk:" + alert.severity.value — WARN/CRITICAL only (INFO never
    # constructs an alert; evaluate_* return None below WARN).
    keys |= {"disk:WARN", "disk:CRITICAL"}

    # memory: f"memory:web:{level}" in the scheduler, "memory:bot:{level}"
    # in bot/memory_watch.py — one key per container, because the two have
    # different limits and different failure stories. OOM stays unkeyed.
    keys |= {f"memory:{role}:{level}"
             for role in ("web", "bot") for level in ("WARN", "CRITICAL")}

    # prediction: f"prediction:retrain_rejected:{sales_type}" — enumerate the
    # sales_type literals actually passed to train() anywhere in the codebase.
    trained = set()
    for path in ("core/scheduler.py", "core/prediction_service.py",
                 "web/routes/api/margin.py"):
        try:
            tree = _parse(path)
        except FileNotFoundError:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                for kw in node.keywords:
                    if kw.arg == "sales_type" and _const_str(kw.value) is not None:
                        func = node.func
                        name = getattr(func, "attr", getattr(func, "id", ""))
                        if name in {"train", "retrain"}:
                            trained.add(kw.value.value)
    trained.add("retail")  # train()'s own default
    keys |= {f"prediction:retrain_rejected:{st}" for st in trained}

    # turbosms: f"turbosms:webhook:{kind}" — kinds are the literal first args
    # of _note_rejection(...) plus the kind = "..." assignments feeding it.
    kinds = set()
    for node in ast.walk(_parse("web/routes/api/webhooks.py")):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == "_note_rejection" and node.args):
            value = _const_str(node.args[0])
            if value is not None:
                kinds.add(value)
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if getattr(target, "id", "") == "kind":
                    value = _const_str(node.value)
                    if value is not None:
                        kinds.add(value)
    assert kinds, "webhook rejection kinds moved — update the collector"
    keys |= {f"turbosms:webhook:{k}" for k in kinds}

    # reconciliation: f"{prefix}:{class.value.lower()}" in
    # `core.scheduler.discrepancy_conditions`, one per arm and class — the
    # prefixes and the classes imported from what the code reads (L4-01).
    from core.data_quality import DiscrepancyClass
    from core.scheduler import RECON_CONDITION_PREFIX

    keys |= {f"{prefix}:{klass.value.lower()}"
             for prefix in RECON_CONDITION_PREFIX.values()
             for klass in DiscrepancyClass}
    return keys


def collect_canary_keys() -> set:
    """The canary's failure keys: literal fail(...) calls plus the f-string
    families over the two threshold dicts it actually iterates."""
    from bot.canary import DQ_MAX_AGE_S, MIRROR_MAX_AGE_S

    keys = set()
    for node in ast.walk(_parse("bot/canary.py")):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == "fail" and node.args):
            value = _const_str(node.args[0])
            if value is not None:
                keys.add(value)
    for layer in DQ_MAX_AGE_S:
        keys |= {f"dq_missing:{layer}", f"dq_never:{layer}", f"dq_stale:{layer}"}
    for table in MIRROR_MAX_AGE_S:
        keys |= {f"mirror_missing:{table}", f"mirror_never:{table}",
                 f"mirror_stale:{table}", f"mirror_failing:{table}"}
    # Tables web declares a limit for (chain 2): judged by the same loop, never
    # absent from the block they are learnt from.
    from core.pg_derivation import DERIVED_TABLES

    for table in DERIVED_TABLES:
        keys |= {f"mirror_never:{table}", f"mirror_stale:{table}",
                 f"mirror_failing:{table}"}
    # And the UTM table, which web declares a limit for once Postgres parses
    # it (KS_UTM_PARSE=postgres, DN-19): the same loop, the same three keys.
    from core.pg_utm_parse import UTM_TABLE

    keys |= {f"mirror_never:{UTM_TABLE}", f"mirror_stale:{UTM_TABLE}",
             f"mirror_failing:{UTM_TABLE}"}
    # The stock by warehouse (revision 0050), declared the same way.
    from core.warehouse_stocks import STOCKS_TABLE

    keys |= {f"mirror_never:{STOCKS_TABLE}", f"mirror_stale:{STOCKS_TABLE}",
             f"mirror_failing:{STOCKS_TABLE}"}
    keys.add("dq_block_missing")
    keys.add("mirror_block_missing")
    keys.add("unkeyed")  # the guaranteed-fallback bucket in decide()
    # The check_* functions return their keys as `(key, message)` tuples rather
    # than through fail(). They used to be listed here by hand, one line per
    # check, and a new check whose key nobody added read as "registered but
    # never emitted" — or, worse, a key dropped from a check stayed registered
    # because the hand list still named it. A guard that names its subjects
    # only guards the ones already thought of, so it walks the module instead.
    keys |= collect_canary_check_keys()
    return keys


def collect_canary_check_keys() -> set:
    """Every string that opens a tuple returned from a `check_*` function in
    bot/canary.py — the `(key, message)` shape all of them use."""
    keys = set()
    for fn in ast.walk(_parse("bot/canary.py")):
        if not (isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef))
                and fn.name.startswith("check_")):
            continue
        for ret in ast.walk(fn):
            if not isinstance(ret, ast.Return) or ret.value is None:
                continue
            for tup in ast.walk(ret.value):
                if isinstance(tup, ast.Tuple) and tup.elts:
                    value = _const_str(tup.elts[0])
                    if value is not None:
                        keys.add(value)
    return keys


def emittable() -> set:
    return (collect_static_check_names()
            | collect_freshness_names() | collect_literal_send_keys()
            | collect_family_keys() | collect_canary_keys())


# ─── The two directions ─────────────────────────────────────────────────────

class TestCompleteness:
    def test_every_emittable_key_is_registered(self):
        """The direction that guards the future: a new check or alert lands in
        the registry, with a declared kind, before it can ship."""
        missing = emittable() - set(REGISTRY) - EXCLUDED_MESSAGE_KEYS
        assert not missing, (
            f"unregistered condition keys: {sorted(missing)} — declare each "
            "in core/alerting.py with a kind (condition or event)"
        )

    def test_every_registered_key_is_emittable(self):
        """The direction that keeps the registry honest: an entry nobody can
        emit is documentation of a condition that does not exist."""
        stale = set(REGISTRY) - emittable()
        assert not stale, (
            f"registry entries no emitter produces: {sorted(stale)} — delete "
            "them or fix the collector that should have found them"
        )

    def test_excluded_keys_are_not_registered(self):
        """The digest and the recovery notice are channel messages, not
        conditions; registering one would hand it a lifecycle."""
        assert not EXCLUDED_MESSAGE_KEYS & set(REGISTRY)


class TestTheModel:
    def test_no_key_carries_a_severity(self):
        """Severity inside the identity is what made WARN→CRITICAL mint a new
        series and orphan the old one. The two watchdog families carry their
        level as the *subject* (a WARN-level breach and a CRITICAL-level
        breach are different thresholds, hence different conditions) — but no
        DQ key may embed Severity."""
        for key in REGISTRY:
            if key.startswith(("disk:", "memory:")):
                continue
            assert not any(
                s in key for s in (":CRITICAL", ":WARN", ":INFO")
            ), key

    def test_unregistered_keys_default_to_the_inert_kind(self):
        spec = spec_for("something_nobody_declared")
        assert spec.kind is Kind.EVENT
        assert spec.clears == ""

    def test_every_condition_says_what_clears_it(self):
        """The `clears` sentence is step 04's worksheet: the emitter that can
        observe the clearing is the one that will call resolve."""
        for key, spec in REGISTRY.items():
            if spec.kind is Kind.CONDITION:
                assert spec.clears, f"{key} is a condition with no clearing note"
            else:
                assert not spec.clears, f"{key} is an event; events never clear"

    def test_the_facts_that_cannot_unhappen_are_events(self):
        """The review's finding 3, pinned: an OOM kill, a failed backup, a
        rejected model would otherwise escalate forever."""
        for key in ("prediction:retrain_rejected:retail", "ch_history_selfhealed"):
            assert key in REGISTRY and REGISTRY[key].kind is Kind.EVENT, key
