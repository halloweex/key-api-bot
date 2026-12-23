"""The core worker's own logins (deploy/rust/ks_rust_worker.sql and
deploy/rust/ks_rust_worker_clickhouse.sql), held to what the worker does.

In Postgres: SELECT on exactly the tables its statements read, INSERT and
UPDATE on exactly the ones they write, the schemas they live in, and the
limits every session carries. In ClickHouse: the shadow's five tables and
nothing live, until the switch's half is uncommented on its own yes. The K1
harness ships the shadow as both logins, so a grant they lack fails there; a
grant nobody needs fails here.

What К2's live write needs is the one named exception: the migrations grant
it, as ks_app, which owns the tables — 0041 the journal its batches come
through, 0042 the landings and what is written beside them, 0044 the
catalogue's history — so this file grants none of it. A landing module renders
its statements from its `LIVE_*` constants, so no statement's text names a
table; the guard reads the statements from the contracts (`rust/contract/`),
which the crate's own tests hold the sources to, and holds them to what the
revisions up to the head leave granted. The shadow К2 was proven on is not
among it: revision 0051 dropped its tables, and their grants with them.

К3's shadow is the second: revision 0049 creates and grants the shadows of
what `pg_warehouse_derive` writes, and the derivation's statements are
Python's own text in `rust/contract/derive.json`, not the sources, so the
guard reads them there: every table they write is a shadow or the state
rows, every live table they read is granted SELECT, and each shadow's
privileges are exactly what its statements do.

The live derivation (К3 step 4) is the third: no revision and no script grants
its writes. The command that switches the job does
(`core.rust_derive_live.LIVE_GRANTS`, `scripts/job_executor.py`), held here to
the live statements the same way.
"""
from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

import yaml

from tests import migration_replay as replay

REPO = Path(__file__).resolve().parents[2]
SQL = (REPO / "deploy" / "rust" / "ks_rust_worker.sql").read_text()
STATEMENTS = re.sub(r"--[^\n]*", "", SQL)
CH_SQL = (REPO / "deploy" / "rust" / "ks_rust_worker_clickhouse.sql").read_text()
CH_STATEMENTS = re.sub(r"--[^\n]*", "", CH_SQL)
SOURCES = "\n".join(
    p.read_text()
    for crate in ("ks-core", "ks-worker")
    for p in sorted((REPO / "rust/crates" / crate / "src").rglob("*.rs")))
LANDING = REPO / "rust/crates/ks-worker/src/landing"

# The revision that made К2's journal and its shadow, and granted both: the
# journal is what is left of them.
REVISION = REPO / "migrations" / "versions" / "0041_k2_shadow.py"
JOURNAL_TABLES = {"meta.k2_journal", "meta.k2_payloads"}
# К2 step 4's revision grants the live tables the worker writes, and what its
# live loop reads (`k2_live.rs`); 0044 adds the catalogue's history, which the
# live products write keeps after it (`catalogue_versions.rs`). Its EXECUTE on
# the record's two functions names no table: the worker writes
# `meta.chain_watermarks` only through them.
LIVE_REVISION = REPO / "migrations" / "versions" / "0042_k2_live.py"
CATALOGUE_REVISION = REPO / "migrations" / "versions" / "0044_k2_catalogue_live.py"


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


LIVE_GRANTED = {
    name.strip()
    for grant in (*_load(LIVE_REVISION, "k2_live_revision").LIVE_GRANTS,
                  *_load(CATALOGUE_REVISION, "k2_catalogue_live_revision").CATALOGUE_GRANTS)
    for clause in re.findall(r"\bON\s+(?:SEQUENCE\s+)?(.*?)\s+TO\s+ks_rust_worker", grant)
    for name in clause.split(",")}
# What the login's own script grants SELECT on stays this file's to hold,
# whatever a revision adds to it (0042's INSERT on app.order_versions).
_SCRIPT_SELECT = {
    name.strip()
    for clause in re.findall(r"GRANT\s+SELECT\s+ON\s+(.*?)\s+TO\s+ks_rust_worker\s*;",
                             STATEMENTS, re.S)
    for name in clause.split(",")}
REVISION_TABLES = JOURNAL_TABLES | (LIVE_GRANTED - _SCRIPT_SELECT)
# What those revisions grant the worker to write: the live orders' write
# inserts into `app.order_versions`, whose SELECT is this file's, and the
# grant to insert there is 0042's. This file grants writes on the state rows
# alone.
LIVE_WRITE_GRANTED = {
    name.strip()
    for grant in (*_load(LIVE_REVISION, "k2_live_revision").LIVE_GRANTS,
                  *_load(CATALOGUE_REVISION, "k2_catalogue_live_revision").CATALOGUE_GRANTS)
    for privileges, clause in re.findall(
        r"GRANT\s+(.*?)\s+ON\s+(?:SEQUENCE\s+)?(.*?)\s+TO\s+ks_rust_worker", grant)
    if re.search(r"\b(?:INSERT|UPDATE|DELETE)\b", privileges)
    for name in clause.split(",")}
# The landings the worker writes live, as Python names them
# (`core.k2_journal.LANDINGS`), and the renderings of each module's live
# constants its live write uses. Any other rendering of a live table is a
# write nothing granted and nothing hands over.
LIVE_WRITES = {
    "expense_types.rs": ("expense-types", ("upsert_sql(LIVE_TABLE)",)),
    "managers.rs": ("managers", ("upsert_sql(LIVE_TABLE)",
                                 "baseline_sql(LIVE_TABLE, LIVE_CLASSIFICATIONS)")),
    "categories.rs": ("categories", ("upsert_sql(LIVE_TABLE)",)),
    "products.rs": ("products", ("upsert_sql(LIVE_TABLE)",)),
    "offers.rs": ("offers", ("upsert_sql(LIVE_TABLE)", "synced_sql(LIVE_TABLE)")),
    "stocks.rs": ("stocks", ("upsert_sql(LIVE_TABLE)", "levels_sql(LIVE_TABLE)",
                             "products_sql(offers::LIVE_TABLE)", "movements_sql(LIVE_MOVEMENTS)",
                             "floor_sql(LIVE_MOVEMENTS, LIVE_SEQUENCE)")),
    "orders.rs": ("orders", ("stored_sql(LIVE_TABLE)", "upsert_sql(LIVE_TABLE)",
                             "lines_delete_sql(LIVE_LINES)", "lines_insert_sql(LIVE_LINES)",
                             "expenses::stored_sql(LIVE_EXPENSES)",
                             "expenses::delete_sql(LIVE_EXPENSES)",
                             "expenses::upsert_sql(LIVE_EXPENSES)")),
    # The verdicts' two statements are Python's texts, written out
    # (`VERDICTS_SQL`, `STALE_VERDICTS_SQL`): the walk over the sources reads
    # their tables, `app.buyer_gender` and `bronze.buyers`, which 0042 grants.
    "buyers.rs": ("buyers", ("upsert_sql(LIVE_TABLE)", "delete_contacts_sql(LIVE_CONTACTS)",
                             "insert_contact_sql(LIVE_CONTACTS)")),
}
# A table a statement reads: after FROM or JOIN, but not the right side of
# `IS [NOT] DISTINCT FROM`, which compares (the catalogue history's
# `l.name IS DISTINCT FROM p.name`).
READS = r"(?<!DISTINCT\s)\b(?:FROM|JOIN)\s+([a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*)"


def _revision():
    return _load(REVISION, "k2_shadow_revision")


def _without_tests(path: Path) -> str:
    """The file up to its own tests module."""
    return re.split(r"^#\[cfg\(test\)\]\nmod \w+ \{", path.read_text(), maxsplit=1,
                    flags=re.M)[0]


def _module_source(module: str) -> str:
    """A landing module's text with its submodules': `orders.rs` with
    `orders/*.rs`, where its live write lives."""
    path = LANDING / module
    nested = sorted((LANDING / path.stem).rglob("*.rs"))
    return "\n".join(_without_tests(p) for p in (path, *nested))


def _granted(kind: str) -> set:
    found = re.findall(
        rf"GRANT\s+{kind}\s+ON\s+(?:SCHEMA\s+)?(.*?)\s+TO\s+ks_rust_worker\s*;",
        STATEMENTS, re.S)
    return {name.strip() for clause in found for name in clause.split(",")}


def test_select_is_granted_on_what_the_worker_reads_and_the_state_it_updates():
    read = set(re.findall(READS, SOURCES))
    written = set(re.findall(r"\b(?:INTO|UPDATE)\s+([a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*)",
                             SOURCES))
    assert read and written, "no statement found in the worker's sources"
    # ON CONFLICT … DO UPDATE reads the row it updates. What К2's live write
    # needs is the revisions': test_the_worker_holds_what_k2s_live_write_needs.
    assert _granted("SELECT") == (read | written) - REVISION_TABLES


def test_insert_and_update_on_exactly_what_it_writes():
    written = set(re.findall(r"\b(?:INTO|UPDATE)\s+([a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*)",
                             SOURCES))
    assert _granted(r"INSERT,\s*UPDATE") == (
        written - REVISION_TABLES - LIVE_WRITE_GRANTED) == {"meta.mirror_state"}
    # The one write a revision grants on a table this file grants SELECT on.
    assert written & _SCRIPT_SELECT & LIVE_WRITE_GRANTED == {"app.order_versions"}


def _granted_at_head() -> dict:
    """What the revisions up to the head leave the worker, name by name: a
    table dropped takes its grants with it."""
    from core.pg import REQUIRED_REVISION

    held: dict = {}
    for module in replay.lineage(REQUIRED_REVISION):
        for sql in replay.statements(module, "upgrade"):
            for gone in re.findall(r"DROP (?:TABLE|SEQUENCE) IF EXISTS (\S+)", sql):
                held.pop(gone, None)
            for verb, privileges, names in re.findall(
                    r"\b(GRANT|REVOKE) ([^']+?) ON (?:SCHEMA |SEQUENCE )?([\w., ]+?) "
                    r"(?:TO|FROM) ks_rust_worker\b", sql):
                for name in names.split(", "):
                    mine = held.setdefault(name, set())
                    each = set(re.findall(r"[A-Z]+(?: \([^)]*\))?", privileges))
                    mine.update(each) if verb == "GRANT" else mine.difference_update(each)
    return held


def _live_statements() -> set:
    """Every statement К2's live writes send, as their contracts keep it."""
    found: set = set()

    def walk(value):
        if isinstance(value, str):
            found.add(value)
        elif isinstance(value, (dict, list)):
            for each in value.values() if isinstance(value, dict) else value:
                walk(each)

    for module in LIVE_WRITES:
        contract = json.loads(
            (REPO / "rust/contract" / module.replace(".rs", ".json")).read_text())
        walk({key: value for key, value in contract.items()
              if key.endswith("_sql") or "transaction" in key or key == "capture"})
    return found


def _privileges(statements) -> dict:
    """What the statements use, table by table. A row that is updated,
    deleted or locked is found first, so it is read too."""
    need: dict = {}
    for sql in statements:
        upserts = {"SELECT", "UPDATE"} if "DO UPDATE" in sql else set()
        for verb, uses in (("INSERT INTO", {"INSERT"} | upserts),
                           ("UPDATE", {"SELECT", "UPDATE"}), ("DELETE FROM", {"DELETE"}),
                           ("LOCK TABLE", {"MAINTAIN"})):
            for table in re.findall(rf"\b{verb}\s+([a-z_]+\.[a-z_]+)", sql):
                need.setdefault(table, set()).update(uses)
        for table in re.findall(READS, sql):
            need.setdefault(table, set()).update(
                {"SELECT", "UPDATE"} if "FOR UPDATE" in sql else {"SELECT"})
    return need


def test_no_k2_shadow_is_granted_or_named_any_more():
    """Kills: a shadow's table made again or granted by a revision after 0051,
    and a statement of the worker's, or a grant here, that still names one."""
    revision = _revision()
    gone = {*revision.SHADOWS, "app.stock_movements_rust_id_seq"}
    assert len(gone) == 14
    granted = _granted_at_head()
    assert not gone & set(granted)
    k3 = _load(K3_REVISION, "k3_shadow_revision")
    assert {name for name in granted if "_rust" in name} == {
        *k3.SHADOWS.values(), k3.VERDICTS_SEQUENCE}
    assert not [name for name in gone if name in SOURCES or name in SQL]


def test_the_worker_holds_what_k2s_live_write_needs():
    """Table by table, what the live writes' statements use is what the
    worker's login is granted, by the revisions up to the head and its own
    script. Kills: a grant lost on the way to the head — the worker would
    refuse every batch of that landing, and nobody else writes one — and one
    nothing uses."""
    need = _privileges(_live_statements())
    # The catalogue's record of its instants is written through 0044's two
    # functions, which run as ks_app: the worker may write no row of the table
    # that holds the switches, which are a person's (К0).
    assert need.pop("meta.chain_watermarks") == {"INSERT", "SELECT", "UPDATE"}
    granted = _granted_at_head()
    for table in _granted("SELECT"):
        granted.setdefault(table, set()).add("SELECT")
    for table in _granted(r"INSERT,\s*UPDATE"):
        granted.setdefault(table, set()).update({"INSERT", "UPDATE"})
    assert granted["meta.chain_watermarks"] == {"SELECT"}
    # The ids of what it appends are drawn, and the movements' allocator is
    # read and set by the floor.
    assert need.pop("app.stock_movements_id_seq") == {"SELECT"}
    assert granted["app.stock_movements_id_seq"] == {"SELECT", "UPDATE", "USAGE"}
    assert granted["app.order_versions_id_seq"] == {"USAGE"}
    assert granted["app.catalogue_versions_id_seq"] == {"USAGE"}
    assert {table: granted.get(table) for table in need} == need
    # Every landing's tables are among them, and every schema they live in.
    assert {t.removesuffix("_rust") for t in _revision().SHADOWS} <= set(need)
    assert all("USAGE" in granted[table.split(".")[0]] for table in need)
    assert "bronze" not in STATEMENTS, "the landings are the revisions' to grant"


def test_the_worker_reads_the_journal_and_stamps_it_and_no_more():
    """A batch and its payloads are read; its claim, and its answer with the
    instant, are written. Kills: a statement that writes another column, which
    the login would be refused, and a grant to delete, which is the trim's."""
    granted = _granted_at_head()
    assert granted["meta.k2_payloads"] == {"SELECT"}
    assert granted["meta.k2_journal"] == {
        "SELECT", "UPDATE (claimed_at)", "UPDATE (replayed_at, answer)"}
    live = re.sub(r"\\\n\s*", "", _without_tests(LANDING.parent / "k2_live.rs"))
    written = re.findall(r"UPDATE meta\.k2_journal(?: \w+)? SET (.+?)(?: FROM | WHERE )", live)
    assert len(written) == 2
    assert {column for each in written for column in re.findall(r"(\w+) = ", each)} == {
        "claimed_at", "replayed_at", "answer"}


def test_a_landing_module_renders_the_live_statements_known_here_and_no_other():
    """Kills: a live table written by a statement `LIVE_WRITES` does not list,
    a landing Python hands over and the worker does not write, and a live table
    0042 does not grant."""
    from core import k2_journal

    assert {p.name for p in LANDING.glob("*.rs")} - {"mod.rs"} == set(LIVE_WRITES)
    assert {landing for landing, _ in LIVE_WRITES.values()} == set(k2_journal.LANDINGS)
    for module, (_, known) in LIVE_WRITES.items():
        source = _module_source(module)
        rendered = re.findall(
            r"\b((?:\w+::)?\w+_sql\((?:\w+::)?LIVE_\w+(?:, LIVE_\w+)*\))", source)
        assert set(rendered) == set(known), module
        for table in re.findall(r'^pub const LIVE_[A-Z_]*: &str = "([a-z_]+\.[a-z_]+)";',
                                source, re.M):
            assert table in LIVE_GRANTED, (module, table)


# К3 step 3's revision, and the derivation's statements it grants.
K3_REVISION = REPO / "migrations" / "versions" / "0049_k3_shadow.py"
DERIVE = json.loads((REPO / "rust" / "contract" / "derive.json").read_text())
WRITES = r"\b(?:INTO|UPDATE|DELETE\s+FROM)\s+([a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*)"


def _derive_statements(*sent) -> list:
    """Every statement in `sent`, by default the shadow's: its target's and
    the seed's, the state rows' names apart."""
    found: list = []

    def walk(value, key=""):
        if isinstance(value, dict):
            for k, v in value.items():
                walk(v, k)
        elif isinstance(value, str) and not key.endswith("state_row"):
            found.append(value)

    for part in sent or (DERIVE["targets"]["shadow"], DERIVE["seed"]):
        walk(part)
    return found


def _needed(table: str, statements: list) -> set:
    """The privileges `statements` use on `table`."""
    def names(verb: str) -> list:
        return [s for s in statements if re.search(rf"{verb} {re.escape(table)}(?!\w)", s)]

    inserts = names("INSERT INTO")
    return ({"SELECT"}
            | ({"INSERT"} if inserts else set())
            | ({"DELETE"} if names("DELETE FROM") else set())
            | ({"UPDATE"} if names("UPDATE") or any("DO UPDATE" in s for s in inserts)
               else set()))


def _k3_privileges(grants) -> dict:
    out: dict = {}
    for privileges, clause in (re.match(r"GRANT (.*?) ON (?:SEQUENCE )?(.*) TO ks_rust_worker$",
                                        g).groups() for g in grants
                               if not g.startswith("GRANT USAGE ON SCHEMA")):
        for table in clause.split(","):
            out.setdefault(table.strip(), set()).update(
                p.strip() for p in privileges.split(","))
    return out


def test_k3s_shadow_writes_only_its_tables_and_reads_what_0049_grants():
    """The shadow derivation writes its five tables and the state rows,
    nothing live; reads the live tables 0049 grants it SELECT on, no more and
    no fewer; and each shadow carries exactly the privileges its statements
    use. Kills: a live table written, a read nobody granted (the worker would
    fail in production, not in a harness that grants as the revision does),
    or a grant nothing needs."""
    revision = _load(K3_REVISION, "k3_shadow_revision")
    statements = _derive_statements()
    shadows = set(revision.SHADOWS.values())
    read = {t for s in statements for t in re.findall(READS, s)}
    written = {t for s in statements for t in re.findall(WRITES, s)}
    assert written == shadows | {"meta.mirror_state"}
    assert set(revision.LIVE_READS) == read - shadows - {"meta.mirror_state"}
    granted = _k3_privileges(revision.SHADOW_GRANTS)
    for table in shadows:
        assert granted.pop(table) == _needed(table, statements), table
    sequence = revision.VERDICTS_SEQUENCE
    assert granted.pop(sequence) == {"USAGE"}
    assert granted == {table: {"SELECT"} for table in revision.LIVE_READS}
    assert revision.SHADOW_GRANTS[0] == (
        "GRANT USAGE ON SCHEMA bronze, silver, gold, app, meta TO ks_rust_worker")
    # The state rows it stamps are the shadow's, and its key is not the live
    # parse's.
    shadow, live = DERIVE["targets"]["shadow"], DERIVE["targets"]["live"]
    assert shadow["utm"]["advisory_key"] == shadow["capture"]["advisory_key"]
    assert shadow["utm"]["advisory_key"] != live["utm"]["advisory_key"]
    assert DERIVE["seed"]["state_row"].startswith("rust_shadow.")


def test_the_switch_grants_the_live_derivation_exactly_what_it_writes():
    """The live run (К3 step 4) writes the job's five tables, the signal and
    the state rows. `LIVE_GRANTS` holds each table's privileges and no more;
    what it only reads the worker holds already, from 0049; and nothing else
    in the repository grants the writes, so until a person switches the job
    the worker may not make one. Kills: a statement the switched worker would
    be refused, a right it does not need, and a right it holds before the
    switch."""
    from core.rust_derive_live import LIVE_GRANTS

    statements = _derive_statements(DERIVE["targets"]["live"])
    written = {t for s in statements for t in re.findall(WRITES, s)}
    tables = set(DERIVE["shadow_tables"]) | {"meta.derivation_signal"}
    assert written == tables | {"meta.mirror_state"}
    granted = _k3_privileges(LIVE_GRANTS)
    for table in tables:
        assert granted.pop(table) == _needed(table, statements), table
    assert granted == {"app.order_channel_verdicts_id_seq": {"USAGE"}}
    reads = {t for s in statements for t in re.findall(READS, s)} - written
    assert reads <= set(_load(K3_REVISION, "k3_shadow_revision").LIVE_READS)
    for path in (*sorted((REPO / "migrations" / "versions").glob("*.py")),
                 REPO / "deploy" / "rust" / "ks_rust_worker.sql"):
        for privileges, clause in re.findall(
                r"GRANT\s+([A-Z ,]+?)\s+ON\s+(?!SCHEMA|SEQUENCE)([^;\"']*?)\s+TO\b",
                re.sub(r"--[^\n]*", "", path.read_text())):
            writes = {"INSERT", "UPDATE", "DELETE"} & {p.strip() for p in privileges.split(",")}
            early = {t.strip() for t in clause.split(",")} & set(DERIVE["shadow_tables"])
            assert not (writes and early), (path.name, privileges, early)


def test_usage_on_exactly_their_schemas():
    assert _granted("USAGE") == {table.split(".")[0] for table in _granted("SELECT")}


def test_the_limits_every_session_carries():
    for setting in ("statement_timeout = '60s'", "lock_timeout = '5s'",
                    "idle_in_transaction_session_timeout = '60s'"):
        assert f"ALTER ROLE ks_rust_worker SET {setting};" in STATEMENTS, setting
    assert "CONNECTION LIMIT 4" in STATEMENTS


def test_nothing_but_reading_and_the_stamps():
    assert re.search(r"\bNOSUPERUSER\b.*\bNOCREATEDB\b.*\bNOCREATEROLE\b", STATEMENTS, re.S)
    assert not re.search(r"GRANT\s+(?!SELECT\b|USAGE\b|CONNECT\b|INSERT,\s*UPDATE\b)\w+",
                         STATEMENTS)
    assert "TEMPORARY" not in STATEMENTS and "DEFAULT PRIVILEGES" not in STATEMENTS
    assert "DELETE" not in STATEMENTS and "TRUNCATE" not in STATEMENTS


def test_the_password_is_never_written_down():
    assert "PASSWORD :'password'" in STATEMENTS
    assert not re.search(r"PASSWORD\s+'", STATEMENTS)
    assert CH_STATEMENTS.count("BY '@PASSWORD_SHA256@'") == 2


SHADOW_TABLES = {
    "silver.orders_rust", "silver.orders_rust_staging",
    "gold.daily_revenue_rust", "gold.daily_revenue_rust_staging",
    "history.order_versions_rust",
}


def _ch_grants(text: str) -> dict:
    return {table: {p.strip() for p in privileges.split(",")}
            for privileges, table in re.findall(
                r"^\s*GRANT\s+(.*?)\s+ON\s+([a-z_]+\.[a-z_]+)\s+TO\s+ks_rust_worker\s*;",
                text, re.M)}


def test_clickhouse_grants_the_shadow_and_nothing_live():
    granted = _ch_grants(CH_STATEMENTS)
    assert set(granted) == SHADOW_TABLES
    for table, privileges in granted.items():
        assert privileges <= {"SELECT", "INSERT", "CREATE TABLE", "DROP TABLE", "TRUNCATE"}, table
        # The archive is appended to, never swapped or truncated.
        if table.startswith("history."):
            assert privileges == {"SELECT", "INSERT", "CREATE TABLE"}
    assert not re.search(r"\bON\s+\*|\.\*\s+TO", CH_STATEMENTS)


def test_the_switchs_half_is_written_down_and_commented_out():
    """The live tables' grants exist only as comments: a yes of their own."""
    live = _ch_grants("\n".join(line.lstrip("- ") for line in CH_SQL.splitlines()
                                if line.startswith("-- GRANT")))
    assert {t.replace("_rust", "") for t in SHADOW_TABLES} == set(live)


def test_the_names_are_the_ones_the_worker_writes():
    """The shadow's names, as `Names::new(Target::Shadow, "history")` makes them."""
    worker = (REPO / "rust/crates/ks-worker/src/ch_sync.rs").read_text()
    assert 'SHADOW_SUFFIX: &str = "_rust"' in worker
    for name in ("silver.orders{suffix}", "silver.orders{suffix}_staging",
                 "gold.daily_revenue{suffix}", "gold.daily_revenue{suffix}_staging",
                 "{history_db}.order_versions{suffix}"):
        assert f'format!("{name}")' in worker, name


def test_the_service_reads_as_these_logins_and_nothing_starts_it():
    compose = yaml.safe_load((REPO / "docker-compose.yml").read_text())
    service = compose["services"]["rust-worker"]
    env = service["environment"]
    assert env["KS_PG_DSN"].startswith(
        "postgresql://ks_rust_worker:${KS_RUST_WORKER_PASSWORD:-}@postgres:5432/")
    assert env["KS_CH_USER"] == "ks_rust_worker"
    assert env["KS_CH_PASSWORD"] == "${KS_RUST_WORKER_CH_PASSWORD:-}"
    assert env["KS_WORKER_SHADOW"] == "${KS_WORKER_SHADOW:-}"
    # The live products write keeps the catalogue's history as web does, by
    # web's switch from the same .env (`catalogue_versions::captures_on`).
    assert env["KS_ANALYTICS_CAPTURES"] == "${KS_ANALYTICS_CAPTURES:-}"
    assert service["profiles"] == ["rust-worker"]
    assert "ports" not in service
    assert set(service["networks"]) == {"default", "ks-data"}
    assert service["read_only"] is True and service["cap_drop"] == ["ALL"]


def test_a_deploy_updates_a_running_worker_and_starts_none():
    deploy = (REPO / ".github/workflows/deploy.yml").read_text()
    assert "target: worker" in deploy
    assert "keycrm-rust-worker:latest" in deploy
    guard = re.search(r"if \[ -n \"\$\(docker ps -q --filter name='\^ks-rust-worker\$'\)\" \]; then"
                      r"\s+docker compose --profile rust-worker pull rust-worker"
                      r"\s+docker compose --profile rust-worker up -d --no-deps rust-worker"
                      r"\s+fi", deploy)
    assert guard, "the Rust deploy must touch the worker only when it is already running"
    # Nowhere else does a deploy's script name the worker's profile.
    commands = [line for line in deploy.splitlines() if not line.strip().startswith("#")]
    assert sum(line.count("--profile rust-worker") for line in commands) == 2
