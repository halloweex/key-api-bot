"""Revision 0043: the ad spend imported from Meta, and one writer per table.

Read by replaying the revision against a recorder (`tests/migration_replay.py`),
so what is asserted is the SQL Alembic would hand the server; the server's
half is `tests/integration/test_ad_spend_pg.py`. The writers are read off the
repository walk `tests/unit/test_write_chains.py` keeps. Each test names the
mutation it kills.
"""
from __future__ import annotations

import re

import pytest

from tests import migration_replay as replay

REV_ID = "0043_ad_spend"
BEFORE = "0042_k2_live"
TABLES = {"app.ad_accounts", "app.ad_spend_daily", "bronze.nbu_rates"}
WRITERS = {
    "app.ad_accounts": "core/ad_spend.py",
    "app.ad_spend_daily": "core/ad_spend.py",
    "bronze.nbu_rates": "core/nbu_rates.py",
}
_CREATED = re.compile(r"CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?([\w.]+)", re.I)


def _module():
    return replay.load(replay.VERSIONS / f"{REV_ID}.py")


def _up():
    return replay.statements(_module(), "upgrade")


def _sql_without_comments() -> str:
    return re.sub(r"--[^\n]*", "", "\n".join(_up()))


class TestTheRevision:
    def test_it_follows_0042_and_is_in_the_lineage_the_code_requires(self):
        """Kills: 0043 hung off anything but 0042, or left out of the
        lineage — web would read tables a database at 0042 does not have.
        It was the head until 0044, the catalogue written live, which follows
        it (`tests/unit/test_k2_catalogue_live_revision.py`);
        `test_pg_plumbing` holds the pin to the directory's head."""
        from core import pg

        rev = _module()
        assert rev.revision == REV_ID and rev.down_revision == BEFORE
        lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
        assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]

    def test_it_creates_exactly_the_three_tables_idempotently(self):
        """Kills: a table left out or added, one in the wrong schema, or the
        IF NOT EXISTS the keep-the-tables downgrade relies on dropped."""
        sql = _sql_without_comments()
        found = list(_CREATED.finditer(sql))
        assert {m.group(2) for m in found} == TABLES == set(_module().TABLES)
        assert all(m.group(1) for m in found)
        assert not re.search(r"\bCREATE\s+(UNIQUE\s+)?INDEX\b", sql, re.I)

    def test_it_writes_nothing_but_ddl_and_comments(self):
        sql = re.sub(r"'(?:[^']|'')*'", "''", _sql_without_comments()).upper()
        for word in ("CREATE SCHEMA", "GRANT", "REVOKE", "INSERT", "UPDATE", "DELETE",
                     "ALTER", "DROP", "TRUNCATE"):
            assert not re.search(rf"\b{word}\b", sql), word

    def test_every_table_carries_a_comment_naming_its_writer(self):
        state = replay.apply({}, _up())
        assert set(state) == TABLES
        for table, writer in WRITERS.items():
            comment = state[table]
            assert comment and writer[:-3].replace("/", ".") in comment, table

    def test_the_spend_is_keyed_with_the_accounts_own_row(self):
        """`campaign_id IS NULL` is the account's total, one a day: the key
        treats NULLs as equal. Kills: a plain UNIQUE, under which a re-pull
        would add a second total for the day instead of replacing it."""
        sql = _sql_without_comments()
        assert re.search(r"CONSTRAINT ad_spend_daily_key\s+UNIQUE NULLS NOT DISTINCT "
                         r"\(platform, account_id, campaign_id, date\)", sql)
        assert "FOREIGN KEY (platform, account_id) REFERENCES app.ad_accounts" in sql
        assert "spend          NUMERIC(14,2)  NOT NULL CHECK (spend >= 0)" in sql

    def test_the_bound_is_stated(self):
        """Anything that accumulates declares its bound in the same change."""
        doc = _module().__doc__ or ""
        assert "BOUND" in doc and "11 300 rows a year" in doc and "under 3 MB a year" in doc


class TestTheDowngradeKeepsTheTables:
    def test_it_executes_nothing(self):
        """Spend older than Meta's 37 months is ours alone. Kills: any
        statement in the downgrade, a DROP above all."""
        assert replay.statements(_module(), "downgrade") == []

    def test_after_the_downgrade_the_replay_still_holds_them(self):
        up = replay.apply(replay.comments_at(BEFORE), _up())
        down = replay.apply(up, replay.statements(_module(), "downgrade"))
        assert TABLES <= set(down)


# ─── One writer each ─────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def walk():
    from tests.helpers.write_walk import _CAPTURE_WALKED, _Walk

    return _Walk(_CAPTURE_WALKED)


class TestOneWriterEach:
    @pytest.mark.parametrize("table", sorted(TABLES))
    def test_the_table_has_its_one_writer_module(self, walk, table):
        """Read off the walk over every tree a container runs. Kills: a route,
        a script or the bot writing a row of its own, or the writer moved."""
        modules = {key[0] for key, targets in walk.writers().items() if table in targets}
        assert modules == {WRITERS[table]}, modules

    def test_the_writers_are_the_job_s_functions(self, walk):
        writers = {key for key, targets in walk.writers().items() if targets & TABLES}
        assert writers == {
            ("core/ad_spend.py", "record_account"),
            ("core/ad_spend.py", "write_month"),
            ("core/nbu_rates.py", "_store"),
        }

    def test_they_are_no_write_chains_tables(self):
        """No DuckDB table ever preceded them, so they are not a chain's:
        `chain_latch.claim` would stamp owner rows for them, which an image
        from before step 14 reads. Kills: the tables put in a CHAIN_TABLES."""
        from core.write_chains import CAPTURE_TABLES, KEY_TABLES, chain_tables

        assert not TABLES & (chain_tables() | set(CAPTURE_TABLES) | set(KEY_TABLES))

    def test_no_route_writes_them(self, walk):
        """The endpoint reads; only the job writes. Kills: a write reached
        from `web/`."""
        assert not [key for key, targets in walk.writers().items()
                    if targets & TABLES and key[0].startswith("web/")]
