"""Revision 0042: К2 step 4's live hand-over and the worker's live grants.

Read by replaying the revision against a recorder (`tests/migration_replay.py`),
so what is asserted is the SQL Alembic would hand the server. The server's
half — the worker writing live through Python's writer, its refusals and the
take-back — is `tests/integration/test_rust_k2_live.py`. Each test names the
mutation it kills.
"""
from __future__ import annotations

import re

from tests import migration_replay as replay

REV_ID = "0042_k2_live"
REV = replay.VERSIONS / f"{REV_ID}.py"
BEFORE = "0041_k2_shadow"


def _module():
    return replay.load(REV)


def _granted_tables(grants) -> set:
    return {name.strip() for grant in grants
            for clause in re.findall(r"\bON\s+(?:SEQUENCE\s+)?(.*?)\s+TO\s+ks_rust_worker", grant)
            for name in clause.split(",")}


def test_it_follows_0041_and_is_in_the_lineage_the_code_requires():
    """Kills: 0042 hung off anything but 0041, or left out of the lineage —
    web would journal live batches into a column a database at 0041 lacks.
    It was the head until 0043, the ad spend, which follows it
    (`tests/unit/test_ad_spend_revision.py`)."""
    from core import pg

    rev = _module()
    assert rev.revision == REV_ID and rev.down_revision == BEFORE
    lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
    assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]


def test_it_can_run_twice():
    """Kills: a statement the revision tests' stamp-and-upgrade cannot repeat
    (0041's journal failed CI exactly so)."""
    for statement in _module().COLUMN_DDL:
        if statement.startswith(("ALTER TABLE", "CREATE")):
            assert "IF NOT EXISTS" in statement, statement


def test_the_worker_may_write_no_switch_and_no_catalogue_history():
    """Kills: a grant that lets the worker write an `executor:` switch (only a
    person writes one, K0), or the catalogue's history before its live write."""
    granted = _granted_tables(_module().LIVE_GRANTS)
    assert "meta.chain_watermarks" not in granted
    assert "app.catalogue_versions" not in granted
    assert all("GRANT ALL" not in g and "TRUNCATE" not in g for g in _module().LIVE_GRANTS)


def test_the_worker_claims_and_stamps_only_its_journal_columns():
    grants = _module().LIVE_GRANTS
    assert "GRANT UPDATE (claimed_at) ON meta.k2_journal TO ks_rust_worker" in grants
    assert not [g for g in grants if "meta.k2_journal" in g and "UPDATE (claimed_at)" not in g]


def test_every_k2_live_table_is_granted():
    """The landings' thirteen tables, which are the ones 0041 made a shadow of.
    Kills: a live write the worker's login cannot make — a refusal of every
    batch of that landing, which nobody else writes."""
    shadows = replay.load(replay.VERSIONS / "0041_k2_shadow.py").SHADOWS
    tables = {shadow.removesuffix("_rust") for shadow in shadows}
    assert len(tables) == 13
    assert tables <= _granted_tables(_module().LIVE_GRANTS)


def test_its_grants_run_only_where_the_login_exists_and_the_downgrade_revokes_each():
    rev = _module()
    up = "\n".join(replay.statements(rev, "upgrade"))
    assert "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ks_rust_worker')" in up
    for grant in rev.LIVE_GRANTS:
        assert grant.replace("'", "''") in up
    down = "\n".join(replay.statements(rev, "downgrade"))
    for grant in rev.LIVE_GRANTS:
        revoke = (grant.replace("GRANT ", "REVOKE ", 1)
                  .replace(" TO ks_rust_worker", " FROM ks_rust_worker"))
        assert revoke.replace("'", "''") in down, revoke
    assert "DROP COLUMN IF EXISTS live" in down and "DROP COLUMN IF EXISTS claimed_at" in down


def test_the_live_rows_have_their_own_index():
    ddl = "\n".join(_module().COLUMN_DDL)
    assert "CREATE INDEX IF NOT EXISTS k2_journal_live ON meta.k2_journal (id)" in ddl
    assert "WHERE live AND replayed_at IS NULL" in ddl
