"""Revision 0047: KeyCRM's payment journal, the entries no order carries, and
its one writer.

Read by replaying the revision against a recorder (`tests/migration_replay.py`),
so what is asserted is the SQL Alembic would hand the server; the server's
half is `tests/integration/test_finance_journal_pg.py`. The writer is read off
the repository walk `tests/unit/test_write_chains.py` keeps. Each test names
the mutation it kills.
"""
from __future__ import annotations

import re

import pytest

from tests import migration_replay as replay

REV_ID = "0047_finance_payments"
BEFORE = "0046_bank_transactions"
TABLE = "bronze.finance_payments"
WRITER = "core/finance_journal.py"
_CREATED = re.compile(r"CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?([\w.]+)", re.I)


def _module():
    return replay.load(replay.VERSIONS / f"{REV_ID}.py")


def _up():
    return replay.statements(_module(), "upgrade")


def _sql() -> str:
    return re.sub(r"--[^\n]*", "", "\n".join(_up()))


class TestTheRevision:
    def test_it_follows_0046_and_is_in_the_lineage_the_code_requires(self):
        """Kills: 0047 hung off anything but 0046, or left out of the
        lineage. It was the head until 0048, KeyCRM's stock movements, which
        follows it (`tests/unit/test_goods_movements_revision.py`)."""
        from core import pg

        rev = _module()
        assert rev.revision == REV_ID and rev.down_revision == BEFORE
        lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
        assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]

    def test_it_creates_the_one_table_idempotently(self):
        """Kills: a second table, the wrong schema, or the IF NOT EXISTS the
        keep-the-table downgrade relies on dropped."""
        found = list(_CREATED.finditer(_sql()))
        assert [m.group(2) for m in found] == [TABLE] and all(m.group(1) for m in found)
        assert _module().TABLES == (TABLE,)
        indexes = re.findall(r"CREATE\s+INDEX\s+(IF\s+NOT\s+EXISTS\s+)?(\w+)\s+ON\s+([\w.]+)",
                             _sql(), re.I)
        assert {(name, table) for _, name, table in indexes} == {
            ("finance_payments_date", TABLE), ("finance_payments_kind", TABLE)}
        assert all(if_not for if_not, _, _ in indexes)

    def test_it_writes_nothing_but_ddl_and_comments(self):
        sql = re.sub(r"'(?:[^']|'')*'", "''", _sql()).upper()
        for word in ("CREATE SCHEMA", "GRANT", "REVOKE", "INSERT", "UPDATE", "DELETE",
                     "ALTER", "DROP", "TRUNCATE"):
            assert not re.search(rf"\b{word}\b", sql), word

    def test_money_is_numeric_and_signed(self):
        """An income and an expense share the column, so no CHECK on the
        sign; never a binary float. Kills: `amount >= 0`, or `double
        precision`."""
        sql = " ".join(_sql().split())
        assert "amount NUMERIC(14,2) NOT NULL," in sql and "actual_amount NUMERIC(14,2)," in sql
        assert "amount >=" not in sql and "double precision" not in sql.lower()

    def test_keycrm_s_id_is_the_key(self):
        """One row per entry, a re-read entry updating it. Kills: a surrogate
        key, under which every night would duplicate the journal."""
        assert "id INTEGER PRIMARY KEY CHECK (id > 0)," in " ".join(_sql().split())

    def test_the_kinds_the_table_takes_are_the_kinds_the_job_reads(self):
        """Kills: a kind read and refused by the table every night, or one
        the table takes that nothing reads."""
        from core.finance_journal import KINDS

        (listed,) = re.findall(r"CHECK \(kind IN \(([^)]*)\)\)", " ".join(_sql().split()))
        assert tuple(k.strip().strip("'") for k in listed.split(",")) == KINDS

    def test_the_table_carries_a_comment_naming_its_writer(self):
        state = replay.apply({}, _up())
        assert set(state) == {TABLE}
        assert "core.finance_journal" in (state[TABLE] or "")

    def test_the_bound_is_stated(self):
        """Anything that accumulates declares its bound in the same change."""
        doc = _module().__doc__ or ""
        assert "BOUND" in doc and "Under 2 000 entries a year" in doc and "under 2 MB a" in doc


class TestTheDowngradeKeepsTheTable:
    def test_it_executes_nothing(self):
        assert replay.statements(_module(), "downgrade") == []

    def test_after_the_downgrade_the_replay_still_holds_it(self):
        up = replay.apply(replay.comments_at(BEFORE), _up())
        down = replay.apply(up, replay.statements(_module(), "downgrade"))
        assert TABLE in down


# ─── One writer ──────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def walk():
    from tests.helpers.write_walk import _CAPTURE_WALKED, _Walk

    return _Walk(_CAPTURE_WALKED)


class TestOneWriter:
    def test_the_job_s_writers_are_the_only_writers(self, walk):
        """Read off the walk over every tree a container runs. Kills: a
        route, a script or the bot writing a row of its own, or the writer
        moved."""
        writers = {key for key, targets in walk.writers().items() if TABLE in targets}
        assert writers == {(WRITER, "write_page"), (WRITER, "prune")}

    def test_it_is_no_write_chain_s_table(self):
        """No DuckDB table ever preceded it. Kills: the table put in a
        CHAIN_TABLES, whose latch an image from before step 14 reads."""
        from core.write_chains import CAPTURE_TABLES, KEY_TABLES, chain_tables

        assert TABLE not in chain_tables() | set(CAPTURE_TABLES) | set(KEY_TABLES)
