"""Revision 0049: К3's shadow, the tables the Rust worker's derivation writes
beside the live ones, and its grants.

Read by replaying the revision against a recorder (`tests/migration_replay.py`),
so what is asserted is the SQL Alembic would hand the server. The server's
half — the tables made, the worker's grants, the derivation, the seed, the
capture and the judge end to end — is `tests/integration/test_rust_k3_derive.py`
(CI's `k3` job, which also downgrades and upgrades again with the worker's
login present). The grants against the statements they serve are
`tests/unit/test_rust_worker_role.py`'s. Each test names the mutation it kills.
"""
from __future__ import annotations

import re

from tests import migration_replay as replay

REV_ID = "0049_k3_shadow"
REV = replay.VERSIONS / f"{REV_ID}.py"
BEFORE = "0048_goods_movements"


def _module():
    return replay.load(REV)


class TestTheRevision:
    def test_it_follows_0048_and_is_in_the_lineage_the_code_requires(self):
        """Kills: 0049 hung off anything but 0048, or left out of the lineage.
        It was the head until 0050, the stock by warehouse
        (`tests/unit/test_warehouse_stocks.py`)."""
        from core import pg

        rev = _module()
        assert rev.revision == REV_ID and rev.down_revision == BEFORE
        lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
        assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]

    def test_its_shadows_are_the_ones_the_worker_writes(self):
        """The contract's names, each its live table's with `_rust`. Kills: a
        shadow the worker writes and nothing creates, or one created for
        nothing."""
        from tests.rust_k3_derive_contract import SHADOW_TABLES

        rev = _module()
        assert rev.SHADOWS == SHADOW_TABLES
        for live, shadow in rev.SHADOWS.items():
            assert shadow == live + "_rust"

    def test_each_shadow_is_created_like_its_live_table(self):
        """Kills: a shadow made another way, or the verdict log's drawing its
        id from the live allocator (a copied BIGSERIAL default would)."""
        rev = _module()
        up = replay.statements(rev, "upgrade")
        for live, shadow in rev.SHADOWS.items():
            created = [s for s in up if s.startswith(f"CREATE TABLE IF NOT EXISTS {shadow} ")]
            assert len(created) == 1, shadow
            assert f"(LIKE {live} INCLUDING ALL" in created[0], shadow
        log = rev.SHADOWS["app.order_channel_verdicts"]
        assert any("(LIKE app.order_channel_verdicts INCLUDING ALL EXCLUDING DEFAULTS)" in s
                   for s in up if log in s)
        assert (f"ALTER TABLE {log} ALTER COLUMN id SET DEFAULT "
                f"nextval('{rev.VERDICTS_SEQUENCE}')") in up
        assert f"ALTER SEQUENCE {rev.VERDICTS_SEQUENCE} OWNED BY {log}.id" in up
        assert up.index(f"CREATE SEQUENCE IF NOT EXISTS {rev.VERDICTS_SEQUENCE}") < up.index(
            f"ALTER TABLE {log} ALTER COLUMN id SET DEFAULT nextval('{rev.VERDICTS_SEQUENCE}')")

    def test_the_grants_run_only_where_the_login_exists(self):
        """A fresh store has no worker login. Kills: an unguarded GRANT, which
        fails the migration there."""
        rev = _module()
        up = replay.statements(rev, "upgrade")
        block = up[-1]
        assert "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ks_rust_worker')" in block
        for grant in rev.SHADOW_GRANTS:
            assert "'" + grant.replace("'", "''") + "'" in block, grant
        assert not any(s.lstrip().startswith("GRANT") for s in up)

    def test_nothing_live_is_granted_but_reading(self):
        """Kills: a write on a live table slipped into the shadow's grants."""
        rev = _module()
        for grant in rev.SHADOW_GRANTS:
            found = re.match(r"GRANT (.*?) ON (?:SCHEMA |SEQUENCE )?(.*) TO ks_rust_worker$", grant)
            assert found, grant
            privileges, clause = found.groups()
            names = [n.strip() for n in clause.split(",")]
            if privileges in ("USAGE", "SELECT"):
                continue
            assert all(n.endswith("_rust") for n in names), grant

    def test_the_downgrade_drops_the_shadows_and_revokes_only_its_own(self):
        """Kills: a shadow left behind, or a revoke of a grant 0041, 0042 or
        the login's script made, which would break К2's writes."""
        rev = _module()
        down = replay.statements(rev, "downgrade")
        for shadow in rev.SHADOWS.values():
            assert f"DROP TABLE IF EXISTS {shadow}" in down, shadow
        block = down[-1]
        assert "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ks_rust_worker')" in block
        assert rev.REVOKED_ON_DOWNGRADE == (
            "REVOKE SELECT ON silver.order_utm, app.order_channel_verdicts FROM ks_rust_worker",
            "REVOKE USAGE ON SCHEMA gold FROM ks_rust_worker",
        )
        for revoke in rev.REVOKED_ON_DOWNGRADE:
            assert "'" + revoke + "'" in block
        assert "bronze" not in block

    def test_every_shadow_says_what_it_is(self):
        rev = _module()
        comments = replay.comments_at(REV_ID)
        for shadow in rev.SHADOWS.values():
            assert (comments.get(shadow) or "").startswith("К3 shadow: "), shadow
        before = replay.comments_at(BEFORE)
        assert not set(rev.SHADOWS.values()) & set(before)
