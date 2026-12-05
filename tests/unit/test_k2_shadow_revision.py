"""Revision 0041: К2's shadow and the journal the Rust worker replays into it.

Read by replaying the revision against a recorder (`tests/migration_replay.py`),
so what is asserted is the SQL Alembic would hand the server. The server's
half — the tables made, the worker's grants, journal, replay and judge end to
end — is `tests/integration/test_rust_k2_shadow.py`. Each test names the
mutation it kills.
"""
from __future__ import annotations

import importlib
import re

from tests import migration_replay as replay

REV_ID = "0041_k2_shadow"
REV = replay.VERSIONS / f"{REV_ID}.py"
BEFORE = "0040_promotion_source_sms_auto"
HARNESSES = (
    "tests.integration.test_rust_k2_buyers", "tests.integration.test_rust_k2_categories",
    "tests.integration.test_rust_k2_expense_types", "tests.integration.test_rust_k2_managers",
    "tests.integration.test_rust_k2_offers", "tests.integration.test_rust_k2_orders",
    "tests.integration.test_rust_k2_products", "tests.integration.test_rust_k2_stocks",
)


def _module():
    return replay.load(REV)


def _harness_ddl():
    statements = []
    for name in HARNESSES:
        ddl = importlib.import_module(name).SHADOW_DDL
        statements.extend([ddl] if isinstance(ddl, str) else ddl)
    return statements


class TestTheRevision:
    def test_it_follows_0040_and_is_in_the_lineage_the_code_requires(self):
        """Kills: 0041 hung off anything but 0040, or left out of the line
        the code requires — web would journal into tables a database at 0040
        does not have. It was the head until 0042, the ad spend, which
        follows it (`tests/unit/test_ad_spend_revision.py`);
        `test_pg_plumbing` holds the pin to the directory's head."""
        from core import pg

        rev = _module()
        assert rev.revision == REV_ID
        assert rev.down_revision == BEFORE
        lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
        assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]

    def test_it_runs_the_harnesses_shadow_statements_and_no_other(self):
        """The shadows production gets are the ones every harness proved the
        worker against. Kills: a shadow missing, added, or made another way
        (a live default on the movements' id would draw from the live
        allocator)."""
        rev = _module()
        harness = _harness_ddl()
        assert sorted(rev.SHADOW_DDL) == sorted(set(harness))
        up = replay.statements(rev, "upgrade")
        for statement in rev.SHADOW_DDL:
            assert statement in up
        made = set(re.findall(
            r"CREATE TABLE IF NOT EXISTS ([a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*)", "\n".join(up)))
        journal = {"meta.k2_journal", "meta.k2_payloads"}
        assert made == set(rev.SHADOWS) | journal
        assert all(t.endswith("_rust") for t in made - journal)

    def test_its_grants_are_the_harnesses_and_the_journals(self):
        """Kills: a grant the worker lacks in production but has in the
        harness, or one it never needed."""
        rev = _module()
        harness = {g for name in HARNESSES for g in importlib.import_module(name).SHADOW_GRANTS}
        assert set(rev.SHADOW_GRANTS) == harness
        body = "\n".join(replay.statements(rev, "upgrade"))
        for grant in (*rev.SHADOW_GRANTS, *rev.JOURNAL_GRANTS):
            assert grant.replace("'", "''") in body, grant
        # Only when the worker's login exists: a fresh store has none.
        assert "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ks_rust_worker')" in body
        assert not re.search(r"GRANT[^']*\b(DELETE|TRUNCATE)\b[^']*meta\.k2_", body)

    def test_the_journal_names_every_landing_the_worker_replays(self):
        """Kills: a landing the journal refuses, or one the worker cannot
        replay (`Landing::from_command`)."""
        from core import k2_journal

        rev = _module()
        assert rev.LANDINGS == k2_journal.LANDINGS
        body = "\n".join(replay.statements(rev, "upgrade"))
        for landing in rev.LANDINGS:
            assert f"'{landing}'" in body
        # IF NOT EXISTS: the revision tests stamp an older revision over a
        # schema already at head and upgrade again (test_it_applies_twice).
        assert "CREATE TABLE IF NOT EXISTS meta.k2_journal" in body
        assert "CREATE TABLE IF NOT EXISTS meta.k2_payloads" in body
        assert "WHERE replayed_at IS NULL" in body

    def test_the_downgrade_drops_everything_it_made(self):
        """Kills: a shadow or the journal left behind at 0040, which no image
        before 0041 names."""
        rev = _module()
        down = "\n".join(replay.statements(rev, "downgrade"))
        for table in (*rev.SHADOWS, "meta.k2_journal", "meta.k2_payloads"):
            assert f"DROP TABLE IF EXISTS {table}" in down, table
        assert "DROP SEQUENCE IF EXISTS app.stock_movements_rust_id_seq" in down
