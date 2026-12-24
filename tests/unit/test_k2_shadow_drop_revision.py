"""Revision 0051: К2's shadow dropped, the journal kept.

Read by replaying the revision against a recorder (`tests/migration_replay.py`),
so what is asserted is the SQL Alembic would hand the server, and held to the
revision that made the shadow, 0041. The server's half — the tables, the rows
and the journal before and after — is
`tests/integration/test_k2_shadow_drop_pg.py`. Each test names the mutation it
kills.
"""
from __future__ import annotations

import re

from tests import migration_replay as replay

REV_ID = "0051_k2_shadow_drop"
BEFORE = "0050_warehouse_stocks"
JOURNAL = {"meta.k2_journal", "meta.k2_payloads"}
WORKER = "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ks_rust_worker')"


def _load(revision: str):
    return replay.load(replay.VERSIONS / f"{revision}.py")


def _sent(revision: str, way: str) -> list:
    return [" ".join(s.split()) for s in replay.statements(_load(revision), way)]


def _grants(block: str) -> list:
    """The statements a `DO` block runs for the worker's login, unquoted."""
    return [s.replace("''", "'") for s in re.findall(r"'(GRANT (?:[^']|'')*)'", block)]


def test_it_follows_0050_and_is_in_the_lineage_the_code_requires():
    """Kills: 0051 hung off anything but 0050, or left out of the lineage."""
    from core import pg

    rev = _load(REV_ID)
    assert rev.revision == REV_ID and rev.down_revision == BEFORE
    lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
    assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]


def test_it_drops_what_0041_made_but_the_journal():
    """Kills: a shadow table or the movements' sequence left behind, the
    journal dropped with them — every batch goes to the worker through it — and
    a drop that takes along what depends on a table, or cannot run twice (the
    revision tests stamp an older revision over a schema at the head)."""
    made = "\n".join(_sent("0041_k2_shadow", "upgrade"))
    tables = set(re.findall(r"CREATE TABLE IF NOT EXISTS (\S+)", made))
    sequences = set(re.findall(r"CREATE SEQUENCE IF NOT EXISTS (\S+)", made))
    assert len(tables) == 15 and JOURNAL < tables and len(sequences) == 1

    drops = [s for s in _sent(REV_ID, "upgrade") if "DROP" in s]
    assert sorted(drops) == sorted(
        [f"DROP TABLE IF EXISTS {t}" for t in tables - JOURNAL]
        + [f"DROP SEQUENCE IF EXISTS {s}" for s in sequences])


def test_the_rows_it_deletes_are_named_one_by_one():
    """The state rows the shadow's writes stamped, a landing table each but
    the three that never had one, and the journal's count of what the shadow
    missed; the seed's record; the batches journalled for the shadow.

    The seed's record is what holds the old worker still in the minute between
    `migrate` and its replacement: its replay reads that row before it asks
    the journal for a batch (`k2_replay::replay`, `SEED_SQL`), and without it
    answers `unseeded` and touches no shadow table. Kills: the row left, on
    which that worker replays into tables that are gone; a state row left for
    ever stale; and a pattern in place of the names, which takes К3's with
    them."""
    deletes = [s for s in _sent(REV_ID, "upgrade") if s.startswith("DELETE")]
    states, seed, batches = deletes
    head, _, listed = states.partition(" IN ")
    assert head == "DELETE FROM meta.mirror_state WHERE table_name"
    unstamped = {"app.manager_classifications", "app.stock_movements", "bronze.buyer_contacts"}
    live = {t.removesuffix("_rust") for t in _load("0041_k2_shadow").SHADOWS}
    assert unstamped < live
    assert sorted(re.findall(r"'([^']*)'", listed)) == sorted(
        {f"rust_shadow.{t}" for t in live - unstamped} | {"rust_shadow.k2.journal"})
    assert seed == "DELETE FROM meta.chain_watermarks WHERE key = 'rust_shadow:k2:seed'"
    assert batches == "DELETE FROM meta.k2_journal WHERE NOT live"


def test_nothing_is_taken_from_the_worker():
    """0041 granted USAGE on `bronze` with the shadow, and every live write
    needs it. Kills: a revoke of what 0041 granted."""
    assert not [s for s in _sent(REV_ID, "upgrade") if "REVOKE" in s or "GRANT" in s]


def test_the_way_down_makes_them_as_0041_did():
    """The same tables by the same statements in the same order, and the
    worker's grants on them, where its login exists. Kills: a way down that
    drifts from 0041, on which an older worker's shadow would write to a table
    of another shape or be refused, and a grant that fails a server without
    the login."""
    *made, made_grants = _sent("0041_k2_shadow", "upgrade")
    *again, again_grants = _sent(REV_ID, "downgrade")
    assert again == [s for s in made if "meta.k2_" not in s]
    wanted = [g for g in _grants(made_grants) if "meta.k2_" not in g and "ON SCHEMA" not in g]
    assert len(wanted) == 14, "the thirteen tables and the sequence"
    assert _grants(again_grants) == wanted
    assert WORKER in again_grants and not [s for s in again if "GRANT" in s]


def test_neither_way_names_another_shadow_or_the_hand_overs_state():
    """К1's shadow was ClickHouse's, its state rows here and left to the
    owner's hand; К3's is five tables and their rows (0049); `rust_k2.live` is
    the hand-over's own. Kills: a name of theirs in either direction."""
    from core import k2_executor, rust_k3_shadow

    k3 = _load("0049_k3_shadow")
    others = {*k3.SHADOWS.values(), k3.VERDICTS_SEQUENCE, *rust_k3_shadow.SHADOW_STATES,
              "rust_shadow.clickhouse.silver_orders",
              "rust_shadow.clickhouse.gold_daily_revenue",
              "rust_shadow.clickhouse.order_versions",
              k2_executor.STATE}
    assert len(others) >= 16
    sent = "\n".join([*_sent(REV_ID, "upgrade"), *_sent(REV_ID, "downgrade")])
    assert not [name for name in others if name in sent]


def test_the_journal_is_described_as_what_it_is_now():
    """The server said both tables were the shadow's. Kills: the old words
    left on them, or another table's changed."""
    before, after = replay.comments_at(BEFORE), replay.comments_at(REV_ID)
    for table in JOURNAL:
        assert "shadow" in before[table] and "shadow" not in after[table], table
    assert "core/k2_executor.py" in after["meta.k2_journal"]
    assert "core/k2_journal.py" in after["meta.k2_journal"]
    assert set(before) - set(after) == set(_load("0041_k2_shadow").SHADOWS)
    assert {t for t in after if before.get(t) != after[t]} == JOURNAL
