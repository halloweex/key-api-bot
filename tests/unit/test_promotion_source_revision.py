"""Revision 0040: `sms_auto` in the CHECK on `app.promotion_versions.source`,
and a downgrade that refuses while a version says it.

Read by replaying the revision against a recorder (`tests/migration_replay.py`),
so what is asserted is the SQL Alembic would hand the server. The server's
half — the CHECK accepting `sms_auto` at the head, the downgrade refusing with
such a row and putting 0039's CHECK back without one — is
`tests/integration/test_promo_from_sms_pg.py`. Each test names the mutation it
kills.
"""
from __future__ import annotations

import re

from tests import migration_replay as replay

REV_ID = "0040_promotion_source_sms_auto"
REV = replay.VERSIONS / f"{REV_ID}.py"
BEFORE = "0039_promotions"
CONSTRAINT = "promotion_versions_source_check"

_LISTED = re.compile(
    rf"ALTER TABLE app\.promotion_versions ADD CONSTRAINT {CONSTRAINT} "
    r"CHECK \(source IN \(([^)]*)\)\)")


def _module():
    return replay.load(REV)


def _up():
    return replay.statements(_module(), "upgrade")


def _down():
    return replay.statements(_module(), "downgrade")


def _listed(sql: str):
    match = _LISTED.search(sql)
    assert match, sql
    return tuple(v.strip().strip("'") for v in match.group(1).split(","))


class TestTheRevision:
    def test_it_follows_0039_and_is_in_the_lineage_the_code_requires(self):
        """Kills: 0040 hung off anything but the promotions calendar, or left
        out of the line the code requires — web would write a source a
        database at 0039 refuses. It was the head until 0041, К2's shadow,
        which follows it (`tests/unit/test_k2_shadow_revision.py`);
        `test_pg_plumbing` holds the pin to the directory's head."""
        from core import pg

        rev = _module()
        assert rev.revision == REV_ID
        assert rev.down_revision == BEFORE
        lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
        assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]

    def test_it_replaces_the_one_check_and_comments_the_column(self):
        """Drop, add, comment — nothing else. Kills: a table created or
        dropped, a row written, any other constraint or column touched."""
        up = _up()
        assert up[0] == f"ALTER TABLE app.promotion_versions DROP CONSTRAINT IF EXISTS {CONSTRAINT}"
        assert _LISTED.fullmatch(up[1].strip())
        assert up[2].strip().startswith("COMMENT ON COLUMN app.promotion_versions.source IS")
        assert len(up) == 3
        text = re.sub(r"'(?:[^']|'')*'", "''", "\n".join(up)).upper()
        for word in ("CREATE", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "DROP TABLE",
                     "GRANT", "REVOKE"):
            assert not re.search(rf"\b{word}\b", text), word

    def test_the_check_holds_what_the_writer_writes(self):
        """What a request may say, and the one the server writes. Kills: a
        source added on one side only — the hook's insert refused (a WARNING
        after every send), or the API accepting what the table refuses."""
        from core import promotions

        assert _listed(_up()[1]) == promotions.SOURCES + (promotions.SMS_AUTO,)
        assert promotions.SMS_AUTO not in promotions.SOURCES

    def test_the_constraint_is_the_one_0039_declared(self):
        """PostgreSQL names a column CHECK `<table>_<column>_check`, and 0039
        declared this one on `source` of `promotion_versions`. A DROP IF
        EXISTS of any other name would drop nothing, and 0039's CHECK would
        go on refusing `sms_auto` beside the new one. The integration test
        reads the catalogue."""
        sql = "\n".join(replay.statements(replay.load(replay.VERSIONS / f"{BEFORE}.py"),
                                          "upgrade"))
        assert re.search(r"CREATE TABLE IF NOT EXISTS app\.promotion_versions \(", sql)
        assert re.search(r"\n\s*source\s+TEXT\s+NOT NULL CHECK \(source IN \(", sql)
        assert _module().CONSTRAINT == CONSTRAINT == "promotion_versions_source_check"

    def test_no_table_or_its_comment_moves(self):
        assert replay.comments_at(REV_ID) == replay.comments_at(BEFORE)


class TestTheDowngradeRefusesWhileTheServerRecordedAny:
    def test_it_drops_then_counts_then_puts_0039s_check_back(self):
        """The count runs after the DROP, under its ACCESS EXCLUSIVE lock, so
        no `sms_auto` version lands between the count and the old CHECK.
        Kills: the refusal dropped, moved before the DROP, or the old CHECK
        not restored."""
        from core import promotions

        down = _down()
        assert len(down) == 4
        assert down[0] == f"ALTER TABLE app.promotion_versions DROP CONSTRAINT IF EXISTS {CONSTRAINT}"
        refusal = down[1]
        assert refusal.strip().startswith("DO $$")
        assert re.search(r"WHERE source = 'sms_auto'", refusal)
        assert re.search(r"IF held > 0 THEN\s+RAISE EXCEPTION", refusal)
        assert _listed(down[2]) == promotions.SOURCES
        assert down[3] == "COMMENT ON COLUMN app.promotion_versions.source IS NULL"

    def test_the_check_it_restores_is_0039s(self):
        sql = "\n".join(replay.statements(replay.load(replay.VERSIONS / f"{BEFORE}.py"),
                                          "upgrade"))
        before = re.search(r"source\s+TEXT\s+NOT NULL CHECK \(source IN \(([^)]*)\)\)", sql)
        assert before
        assert _listed(_down()[2]) == tuple(
            v.strip().strip("'") for v in before.group(1).split(","))
