"""Revision 0048: KeyCRM's stock movements other than sales, with their
positions, and their one writer.

Read by replaying the revision against a recorder (`tests/migration_replay.py`),
so what is asserted is the SQL Alembic would hand the server; the server's
half is `tests/integration/test_goods_movements_pg.py`. The writer is read off
the repository walk `tests/unit/test_write_chains.py` keeps. Each test names
the mutation it kills.
"""
from __future__ import annotations

import re

import pytest

from tests import migration_replay as replay

REV_ID = "0048_goods_movements"
BEFORE = "0047_finance_payments"
MOVEMENTS = "bronze.goods_movements"
LINES = "bronze.goods_movement_lines"
WRITER = "core/goods_movements.py"
_CREATED = re.compile(r"CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?([\w.]+)", re.I)


def _module():
    return replay.load(replay.VERSIONS / f"{REV_ID}.py")


def _up():
    return replay.statements(_module(), "upgrade")


def _sql() -> str:
    return re.sub(r"--[^\n]*", "", "\n".join(_up()))


def _flat() -> str:
    return " ".join(_sql().split())


class TestTheRevision:
    def test_it_follows_0047_and_is_in_the_lineage_the_code_requires(self):
        """Kills: 0048 hung off anything but 0047, or left out of the
        lineage. It was the head until 0049, К3's shadow, which follows it
        (`tests/unit/test_k3_shadow_revision.py`)."""
        from core import pg

        rev = _module()
        assert rev.revision == REV_ID and rev.down_revision == BEFORE
        lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
        assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]

    def test_it_creates_the_two_tables_idempotently(self):
        """Kills: a third table, the wrong schema, or the IF NOT EXISTS the
        keep-the-tables downgrade relies on dropped."""
        found = list(_CREATED.finditer(_sql()))
        assert [m.group(2) for m in found] == [MOVEMENTS, LINES] and all(m.group(1) for m in found)
        assert _module().TABLES == (MOVEMENTS, LINES)
        indexes = re.findall(r"CREATE\s+INDEX\s+(IF\s+NOT\s+EXISTS\s+)?(\w+)\s+ON\s+([\w.]+)",
                             _sql(), re.I)
        assert {(name, table) for _, name, table in indexes} == {
            ("goods_movements_created", MOVEMENTS), ("goods_movements_event", MOVEMENTS),
            ("goods_movements_owed", MOVEMENTS), ("goods_movement_lines_movement", LINES),
            ("goods_movement_lines_offer", LINES)}
        assert all(if_not for if_not, _, _ in indexes)

    def test_the_owed_index_is_the_owed_query_s(self):
        """The nightly read of what is owed, newest first. Kills: a full
        index where the partial one serves, or the predicate drifting from
        the job's."""
        from core import goods_movements as gm

        assert ("CREATE INDEX IF NOT EXISTS goods_movements_owed ON bronze.goods_movements "
                "(id DESC) WHERE lines_fetched_at IS NULL") in _flat()
        assert "lines_fetched_at IS NULL" in gm._OWED_SQL and "ORDER BY id DESC" in gm._OWED_SQL

    def test_it_writes_nothing_but_ddl_and_comments(self):
        sql = re.sub(r"'(?:[^']|'')*'", "''", _sql()).upper()
        for word in ("CREATE SCHEMA", "GRANT", "REVOKE", "INSERT", "UPDATE", "DELETE",
                     "ALTER", "DROP", "TRUNCATE"):
            assert not re.search(rf"\b{word}\b", sql), word

    def test_quantities_are_signed_integers_and_money_is_numeric(self):
        """A write-off and a transfer's way out are negative; prices may be
        absent. Kills: a CHECK on the sign, a quantity kept as text or a
        float, or a price that must be there."""
        flat = _flat()
        for column in ("quantity", "quantity_before", "in_fact"):
            assert f"{column} INTEGER NOT NULL," in flat
            assert f"{column} >=" not in flat and f"{column} >" not in flat
        assert "price NUMERIC(14,2)," in flat and "purchased_price NUMERIC(14,2)," in flat
        assert "double precision" not in flat.lower() and "real" not in flat.lower().split()

    def test_keycrm_s_ids_are_the_keys(self):
        """One row per movement and per position, a re-read one updating it.
        Kills: a surrogate key, under which every night would duplicate the
        history."""
        assert _flat().count("id INTEGER PRIMARY KEY CHECK (id > 0),") == 2

    def test_the_kinds_the_table_takes_are_the_kinds_the_job_reads(self):
        """Kills: a kind read and refused by the table every night, a sale
        taken, or a kind the table takes that nothing reads."""
        from core.goods_movements import EVENTS, SALE_EVENTS

        (listed,) = re.findall(r"CHECK \(event IN \(([^)]*)\)\)", _flat())
        kinds = tuple(k.strip().strip("'") for k in listed.split(","))
        assert kinds == EVENTS and not set(kinds) & set(SALE_EVENTS)

    def test_both_tables_carry_a_comment_naming_their_writer(self):
        state = replay.apply({}, _up())
        assert set(state) == {MOVEMENTS, LINES}
        assert all("core.goods_movements" in (state[t] or "") for t in (MOVEMENTS, LINES))

    def test_the_bound_is_stated(self):
        """Anything that accumulates declares its bound in the same change."""
        doc = _module().__doc__ or ""
        assert "BOUND" in doc and "Under 3 000 movements and 20 000 positions a year" in doc
        assert "under 25 MB a year" in doc


class TestTheDowngradeKeepsTheTables:
    def test_it_executes_nothing(self):
        assert replay.statements(_module(), "downgrade") == []

    def test_after_the_downgrade_the_replay_still_holds_them(self):
        up = replay.apply(replay.comments_at(BEFORE), _up())
        down = replay.apply(up, replay.statements(_module(), "downgrade"))
        assert MOVEMENTS in down and LINES in down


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
        writers = walk.writers()
        assert {key for key, targets in writers.items() if MOVEMENTS in targets} == {
            (WRITER, "write_movements"), (WRITER, "write_lines"), (WRITER, "refuse_lines")}
        assert {key for key, targets in writers.items() if LINES in targets} == {
            (WRITER, "write_lines")}

    def test_they_are_no_write_chain_s_tables(self):
        """No DuckDB table ever preceded them. Kills: a table put in a
        CHAIN_TABLES, whose latch an image from before step 14 reads."""
        from core.write_chains import CAPTURE_TABLES, KEY_TABLES, chain_tables

        taken = chain_tables() | set(CAPTURE_TABLES) | set(KEY_TABLES)
        assert MOVEMENTS not in taken and LINES not in taken
