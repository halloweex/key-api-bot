"""Revision 0044: К2 step 4 for chain 6 — the catalogue's record of its write
instants, kept through two functions the Rust worker may call, and the
worker's grants on the catalogue's history.

Read by replaying the revision against a recorder (`tests/migration_replay.py`),
so what is asserted is the SQL Alembic would hand the server, and by reading
the worker's source for the two calls. The server's half — the worker writing
the catalogue live through Python's own writer, its table, record, watermark
and history compared with Python's — is `tests/integration/test_rust_k2_live.py`.
Each test names the mutation it kills.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

from tests import migration_replay as replay

REPO = Path(__file__).resolve().parents[2]
REV_ID = "0044_k2_catalogue_live"
REV = replay.VERSIONS / f"{REV_ID}.py"
BEFORE = "0043_ad_spend"
WORKER = "ks_rust_worker"
CATALOGUE_RS = REPO / "rust" / "crates" / "ks-worker" / "src" / "k2_catalogue.rs"


def _module():
    return replay.load(REV)


def _statements(direction: str):
    return replay.statements(_module(), direction)


def test_it_follows_0043_and_is_in_the_lineage_the_code_requires():
    """Kills: 0044 hung off anything but 0043, or left out of the lineage —
    the functions the worker calls would be missing on a database the code
    calls current. It was the head until 0045, the goods no longer bought,
    which follows it (`tests/unit/test_purchase_stops.py`); `test_pg_plumbing`
    holds the pin to the directory's head."""
    from core import pg

    rev = _module()
    assert rev.revision == REV_ID and rev.down_revision == BEFORE
    lineage = [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]
    assert lineage[lineage.index(REV_ID) - 1:lineage.index(REV_ID) + 1] == [BEFORE, REV_ID]


def _contract(table):
    """The write of `table` as `rust/contract/` keeps it: its transaction, and
    the products' capture."""
    return json.loads((REPO / "rust" / "contract" / f"{table}.json").read_text(encoding="utf-8"))


def test_the_functions_run_the_writes_own_record_statements():
    """Kills: a record kept otherwise than the write of the contract keeps it —
    the standing watch would read the worker's rows as written round the
    chain (CRITICAL). Each statement is run once, between delimiters that
    leave it unescaped."""
    from core.catalogue_record import RECORD_PREFIX, WriteRecord, parse_record
    from core.write_chains import CATALOGUE

    rev = _module()
    assert rev.TABLES == CATALOGUE.CHAIN_TABLES
    assert rev.RECORD_PREFIX == RECORD_PREFIX
    assert parse_record(rev.EMPTY_RECORD) == WriteRecord()
    for table in CATALOGUE.CHAIN_TABLES:
        sent = _contract(table.split(".")[1])["transaction"]
        for statement in (rev.RECORD_CREATE, rev.RECORD_LOCK, rev.RECORD_WRITE[table]):
            assert sent.count(statement) == 1, (table, statement)
    up = "\n".join(_statements("upgrade"))
    for statement in (rev.RECORD_CREATE, rev.RECORD_LOCK, *rev.RECORD_WRITE.values()):
        assert up.count(f"{rev.QUOTE}{statement}{rev.QUOTE}") == 1, statement
    assert f"'{rev.EMPTY_RECORD}'::text" in up


def test_each_half_keeps_a_catalogue_tables_record_and_nothing_else():
    """Kills: a function that writes another key of `meta.chain_watermarks` —
    an `executor:` switch is a person's (K0) — or keeps a record for a table
    the chain does not write. The open half refuses any other table before
    its first statement; the close half runs each table's own statement on
    that table's own key, and refuses any other."""
    rev = _module()
    open_ddl, close_ddl = rev.FUNCTION_DDL
    tables = ", ".join(f"'{table}'" for table in rev.TABLES)
    guard = f"IF target IS NULL OR target NOT IN ({tables}) THEN"
    assert guard in open_ddl
    assert open_ddl.index(guard) < open_ddl.index("EXECUTE")
    assert open_ddl.count(f"USING '{rev.RECORD_PREFIX}' || target") == 2
    branches = re.findall(
        r"(?:IF|ELSIF) target = '([a-z_.]+)' THEN\s+EXECUTE \$sql\$(.*?)\$sql\$\s+"
        r"USING '([^']+)'::text, stamps, previous;", close_ddl, re.S)
    assert [(table, statement, key) for table, statement, key in branches] == [
        (table, rev.RECORD_WRITE[table], f"{rev.RECORD_PREFIX}{table}") for table in rev.TABLES]
    assert re.search(r"ELSE\s+RAISE EXCEPTION 'not a catalogue table: %', target;\s+END IF;",
                     close_ddl)
    for ddl in rev.FUNCTION_DDL:
        assert "executor:" not in ddl


def test_they_run_as_ks_app_on_a_pinned_path_and_only_the_worker_may_call_them():
    """Kills: SECURITY DEFINER callable by PUBLIC — `ks_readonly` would write
    `meta.chain_watermarks` through it — names resolved through the caller's
    `search_path`, or a function owned by whoever happened to migrate."""
    rev = _module()
    statements = _statements("upgrade")
    up = "\n".join(statements)
    for ddl in rev.FUNCTION_DDL:
        assert "SECURITY DEFINER\nSET search_path = pg_catalog, pg_temp\n" in ddl
        assert ddl.lstrip().startswith("CREATE OR REPLACE FUNCTION meta.k2_catalogue_record_")
    for signature in (rev.OPEN_SIGNATURE, rev.CLOSE_SIGNATURE):
        assert f"ALTER FUNCTION {signature} OWNER TO ks_app;" in up
        # Revoked from PUBLIC always, as a statement of its own: not inside
        # the block that runs only where the worker's login exists.
        assert f"REVOKE EXECUTE ON FUNCTION {signature} FROM PUBLIC" in statements
        assert f"'GRANT EXECUTE ON FUNCTION {signature} TO {WORKER}'" in up
    granted_at = up.index(f"IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{WORKER}')")
    assert granted_at > max(up.index(s) for s in rev.REVOKE_PUBLIC)
    assert up.index("OWNER TO ks_app") > max(up.index(ddl) for ddl in rev.FUNCTION_DDL)


def test_the_worker_appends_to_the_history_and_rewrites_none_of_it():
    """Kills: UPDATE, DELETE or TRUNCATE on the history, which is append-only;
    a grant on `meta.chain_watermarks`; or the capture's lock left ungranted
    — SHARE ROW EXCLUSIVE needs more than INSERT, and without MAINTAIN every
    products batch's history would fail, stamped, every hour."""
    capture = _contract("products")["capture"]

    rev = _module()
    assert set(rev.CATALOGUE_GRANTS) == {
        f"GRANT SELECT, INSERT, MAINTAIN ON {capture["table"]} TO {WORKER}",
        f"GRANT USAGE ON SEQUENCE {capture["table"]}_id_seq TO {WORKER}",
    }
    assert capture["statements"][2] == (
        f"LOCK TABLE {capture["table"]} IN SHARE ROW EXCLUSIVE MODE")
    for grant in rev.WORKER_GRANTS:
        assert not re.search(r"\b(?:UPDATE|DELETE|TRUNCATE|ALL)\b", grant), grant
        assert "chain_watermarks" not in grant, grant
    up = "\n".join(_statements("upgrade"))
    for grant in rev.WORKER_GRANTS:
        assert f"'{grant}'" in up


def test_the_downgrade_revokes_each_grant_and_drops_both_functions():
    rev = _module()
    down = "\n".join(_statements("downgrade"))
    for grant in rev.WORKER_GRANTS:
        revoke = (grant.replace("GRANT ", "REVOKE ", 1)
                  .replace(f" TO {WORKER}", f" FROM {WORKER}"))
        assert f"'{revoke}'" in down, revoke
    for signature in (rev.CLOSE_SIGNATURE, rev.OPEN_SIGNATURE):
        assert f"DROP FUNCTION IF EXISTS {signature}" in down


def test_it_can_run_twice():
    """Kills: a statement the revision tests' stamp-and-upgrade cannot repeat."""
    for statement in _statements("upgrade"):
        if "FUNCTION" in statement and "CREATE" in statement:
            assert "CREATE OR REPLACE FUNCTION" in statement


def _worker_calls() -> dict:
    """`{name: (function, arguments)}` of the worker's two calls."""
    found = re.findall(
        r'pub const (RECORD_(?:OPEN|CLOSE)_SQL): &str = "SELECT (meta\.\w+)\(([^)]*)\)";',
        CATALOGUE_RS.read_text())
    return {name: (function, len(args.split(","))) for name, function, args in found}


def test_the_worker_calls_these_two_functions_with_their_arity():
    """Kills: a worker that calls a function this revision does not create,
    or with other arguments — every catalogue batch refused and written by
    Python, counted, every hour."""
    rev = _module()
    arity = {rev.OPEN: rev.OPEN_SIGNATURE.count(",") + 1,
             rev.CLOSE: rev.CLOSE_SIGNATURE.count(",") + 1}
    assert _worker_calls() == {
        "RECORD_OPEN_SQL": (rev.OPEN, arity[rev.OPEN]),
        "RECORD_CLOSE_SQL": (rev.CLOSE, arity[rev.CLOSE]),
    }


def test_the_worker_checks_the_chains_owner_rows_in_its_order():
    """Kills: a live write that checks other owner rows than Python's claim
    writes — a chain that has not latched would be written around its latch."""
    from core.write_chains import CATALOGUE

    found = re.search(r'pub const OWNED: \[&str; 2\] = \["([a-z_.]+)", "([a-z_.]+)"\];',
                      CATALOGUE_RS.read_text())
    assert found and found.groups() == CATALOGUE.CHAIN_TABLES
