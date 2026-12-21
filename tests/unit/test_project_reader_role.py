"""The login our own projects read Postgres with (deploy/ks_project_reader.sql),
held to what the owner's decision of 2026-12-21 gives them: everything
`ks_readonly` reads, through membership and nothing granted by name, no way
to write, and limits on every session.

The integration test (tests/integration/test_project_reader_role_pg.py) reads
as such a login on the migrated schema; this one holds the text, where a
changed line is a decision.
"""
from __future__ import annotations

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SQL = (REPO / "deploy" / "ks_project_reader.sql").read_text()
STATEMENTS = re.sub(r"--[^\n]*", "", SQL)


def test_the_only_role_granted_is_ks_readonly_and_never_as_itself():
    granted = re.findall(r"GRANT\s+(\w+)\s+TO\s+:\"reader\"(.*?);", STATEMENTS, re.S)
    roles = [(name, opts.strip()) for name, opts in granted if name != "CONNECT"]
    assert roles == [("ks_readonly", "WITH INHERIT TRUE, SET FALSE")]


def test_nothing_else_is_granted():
    grants = re.findall(r"GRANT\s+(.+?)\s+TO\s", STATEMENTS)
    assert sorted(grants) == ["CONNECT ON DATABASE ks", "ks_readonly"]
    assert "TEMPORARY" not in STATEMENTS and "DEFAULT PRIVILEGES" not in STATEMENTS


def test_the_login_itself_can_do_nothing_else():
    attrs = re.search(r'ALTER ROLE :"reader" WITH (.*?);', STATEMENTS, re.S)
    assert attrs
    words = attrs.group(1).split()
    for word in ("LOGIN", "NOSUPERUSER", "NOCREATEDB", "NOCREATEROLE",
                 "NOREPLICATION", "NOBYPASSRLS"):
        assert word in words, word
    assert "CONNECTION LIMIT 3" in " ".join(words)


def test_the_limits_every_session_carries():
    for setting in ("statement_timeout = '30s'", "lock_timeout = '1s'",
                    "idle_in_transaction_session_timeout = '60s'",
                    "default_transaction_read_only = on"):
        assert f'ALTER ROLE :"reader" SET {setting};' in STATEMENTS, setting


def test_the_password_is_never_written_down():
    assert "PASSWORD :'password'" in STATEMENTS
    assert not re.search(r"PASSWORD\s+'", STATEMENTS)
    assert "\\getenv password KS_READER_PASSWORD" in STATEMENTS


def test_the_name_is_checked_before_anything_changes():
    """`:"reader"` is quoted as an identifier, so a name cannot carry SQL;
    the pattern is what keeps the script off `postgres`, `ks_app` and every
    other role that is not a project's reader."""
    check = STATEMENTS.index("~ '^ks_[a-z]+_read$' AS reader_ok")
    first_change = min(STATEMENTS.index(word) for word in ("CREATE ROLE", "ALTER ROLE", "GRANT"))
    assert check < first_change
    assert STATEMENTS.index("AS password_given") < first_change
    # Every use of the name is the identifier form, never the bare value.
    assert not re.search(r":reader\b", STATEMENTS)
