"""The core worker's own logins (deploy/rust/ks_rust_worker.sql and
deploy/rust/ks_rust_worker_clickhouse.sql), held to what the worker does.

In Postgres: SELECT on exactly the tables its statements read, INSERT and
UPDATE on exactly the ones they write, the schemas they live in, and the
limits every session carries. In ClickHouse: the shadow's five tables and
nothing live, until the switch's half is uncommented on its own yes. The K1
harness ships the shadow as both logins, so a grant they lack fails there; a
grant nobody needs fails here.

К2's shadow tables and its journal are the one named exception: revision
0041 creates them and grants them, as ks_app, which owns them, so this file
grants none of them. Each K2 harness runs the revision's statements too,
and the worker writes the shadows there as this login. A landing module
renders its statements from its `SHADOW_*` constants, so no statement's text
names a table; the guard reads the names from those constants and holds them
to the harnesses' grants and the revision's.

К3's shadow is the second: revision 0049 creates and grants the shadows of
what `pg_warehouse_derive` writes, and the derivation's statements are
Python's own text in `rust/contract/derive.json`, not the sources, so the
guard reads them there: every table they write is a shadow or the state
rows, every live table they read is granted SELECT, and each shadow's
privileges are exactly what its statements do.
"""
from __future__ import annotations

import importlib
import importlib.util
import json
import re
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
SQL = (REPO / "deploy" / "rust" / "ks_rust_worker.sql").read_text()
STATEMENTS = re.sub(r"--[^\n]*", "", SQL)
CH_SQL = (REPO / "deploy" / "rust" / "ks_rust_worker_clickhouse.sql").read_text()
CH_STATEMENTS = re.sub(r"--[^\n]*", "", CH_SQL)
SOURCES = "\n".join(
    p.read_text()
    for crate in ("ks-core", "ks-worker")
    for p in sorted((REPO / "rust/crates" / crate / "src").rglob("*.rs")))
# К2's shadows, read from each landing module's `SHADOW_*` table constants
# (its state row, `rust_shadow.<schema>.<table>`, is no table).
LANDING = REPO / "rust/crates/ks-worker/src/landing"
LANDING_SHADOWS = {
    name
    for p in sorted(LANDING.glob("*.rs"))
    for name in re.findall(r'^pub const SHADOW_[A-Z_]+: &str = "([a-z_]+\.[a-z_]+)";',
                           p.read_text(), re.M)}
# Each landing module, and the harness that writes its shadows beside the
# live tables Python writes.
K2_HARNESSES = {
    "buyers.rs": "tests.integration.test_rust_k2_buyers",
    "categories.rs": "tests.integration.test_rust_k2_categories",
    "expense_types.rs": "tests.integration.test_rust_k2_expense_types",
    "managers.rs": "tests.integration.test_rust_k2_managers",
    "offers.rs": "tests.integration.test_rust_k2_offers",
    "orders.rs": "tests.integration.test_rust_k2_orders",
    "products.rs": "tests.integration.test_rust_k2_products",
    "stocks.rs": "tests.integration.test_rust_k2_stocks",
}


# The revision that brought К2's shadow and journal to production, and grants
# them: the tables this file leaves to it.
REVISION = REPO / "migrations" / "versions" / "0041_k2_shadow.py"
JOURNAL_TABLES = {"meta.k2_journal", "meta.k2_payloads"}
# К2 step 4's revision grants the live tables the worker writes when a landing
# is switched to it, and what its live loop reads (`k2_live.rs`); 0044 adds the
# catalogue's history, which the live products write keeps after it
# (`catalogue_versions.rs`). Its EXECUTE on the record's two functions names
# no table: the worker reaches `meta.chain_watermarks` only through them.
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
REVISION_TABLES = LANDING_SHADOWS | JOURNAL_TABLES | (LIVE_GRANTED - _SCRIPT_SELECT)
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
# (`core.k2_executor.LIVE_LANDINGS`), and the renderings of each module's live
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


def _module_source(module: str) -> str:
    """A landing module's text with its submodules': `orders.rs` with
    `orders/*.rs`, where its live write lives."""
    path = LANDING / module
    nested = LANDING / path.stem
    texts = [path.read_text()]
    if nested.is_dir():
        texts += [p.read_text() for p in sorted(nested.rglob("*.rs"))]
    return "\n".join(texts)


def _granted(kind: str) -> set:
    found = re.findall(
        rf"GRANT\s+{kind}\s+ON\s+(?:SCHEMA\s+)?(.*?)\s+TO\s+ks_rust_worker\s*;",
        STATEMENTS, re.S)
    return {name.strip() for clause in found for name in clause.split(",")}


def test_select_is_granted_on_what_the_worker_reads_and_the_state_it_updates():
    read = set(re.findall(READS, SOURCES))
    written = set(re.findall(r"\b(?:INTO|UPDATE)\s+([a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*)",
                             SOURCES))
    written |= LANDING_SHADOWS
    assert read and written, "no statement found in the worker's sources"
    # ON CONFLICT … DO UPDATE reads the row it updates. К2's shadows and
    # journal are the revision's: test_k2s_shadows_and_journal_are_the_revisions.
    assert _granted("SELECT") == (read | written) - REVISION_TABLES


def test_insert_and_update_on_exactly_what_it_writes():
    written = set(re.findall(r"\b(?:INTO|UPDATE)\s+([a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*)",
                             SOURCES))
    written |= LANDING_SHADOWS
    assert _granted(r"INSERT,\s*UPDATE") == (
        written - REVISION_TABLES - LIVE_WRITE_GRANTED) == {"meta.mirror_state"}
    # The one write a revision grants on a table this file grants SELECT on.
    assert written & _SCRIPT_SELECT & LIVE_WRITE_GRANTED == {"app.order_versions"}


def test_k2s_shadows_and_journal_are_the_revisions():
    """Each К2 shadow is granted by revision 0041 and by its harness, with the
    same statements, and by nothing in this file. The worker writes the
    shadows as this login in the harness, so a grant it lacks fails there.
    Every statement is rendered from the shadows' names, never from the live
    tables'. The journal it replays is read, and only its stamp written."""
    assert {p.name for p in LANDING.glob("*.rs")} - {"mod.rs"} == set(K2_HARNESSES)
    harnesses = [importlib.import_module(name) for name in K2_HARNESSES.values()]
    shadows = {shadow: live for k2 in harnesses for shadow, live in k2.SHADOWS.items()}
    assert LANDING_SHADOWS == set(shadows)
    for shadow, live in shadows.items():
        assert shadow == live + "_rust"
    assert {grant for k2 in harnesses for grant in k2.SHADOW_GRANTS} == {
        "GRANT USAGE ON SCHEMA bronze TO ks_rust_worker",
        # A buyer's contacts are deleted and written again, never updated.
        "GRANT SELECT, INSERT, DELETE ON bronze.buyer_contacts_rust TO ks_rust_worker",
        "GRANT SELECT, INSERT, UPDATE ON bronze.buyers_rust TO ks_rust_worker",
        "GRANT SELECT, INSERT, UPDATE ON bronze.categories_rust TO ks_rust_worker",
        "GRANT SELECT, INSERT, UPDATE ON bronze.expense_types_rust TO ks_rust_worker",
        "GRANT SELECT, INSERT, UPDATE ON bronze.managers_rust TO ks_rust_worker",
        "GRANT SELECT, INSERT, UPDATE ON bronze.offers_rust TO ks_rust_worker",
        "GRANT SELECT, INSERT, UPDATE ON bronze.orders_rust TO ks_rust_worker",
        # A line's id is positional: an order's lines are deleted and laid
        # down again, so the lines' shadow is deleted from.
        "GRANT SELECT, INSERT, UPDATE, DELETE ON bronze.order_products_rust TO ks_rust_worker",
        # What KeyCRM no longer lists under an order is deleted (O2 (a)).
        "GRANT SELECT, INSERT, UPDATE, DELETE ON bronze.expenses_rust TO ks_rust_worker",
        "GRANT SELECT, INSERT, UPDATE ON bronze.products_rust TO ks_rust_worker",
        "GRANT SELECT, INSERT, UPDATE ON bronze.offer_stocks_rust TO ks_rust_worker",
        # The baseline is only ever inserted: ON CONFLICT DO NOTHING.
        "GRANT SELECT, INSERT ON app.manager_classifications_rust TO ks_rust_worker",
        # The movements are only ever inserted, from the shadow's own
        # allocator, which the floor reads and sets.
        "GRANT SELECT, INSERT ON app.stock_movements_rust TO ks_rust_worker",
        "GRANT USAGE, SELECT, UPDATE ON SEQUENCE app.stock_movements_rust_id_seq "
        "TO ks_rust_worker",
    }
    revision = _revision()
    assert set(revision.SHADOW_GRANTS) == {
        grant for k2 in harnesses for grant in k2.SHADOW_GRANTS}
    assert set(revision.SHADOWS) == LANDING_SHADOWS
    assert set(revision.JOURNAL_GRANTS) == {
        "GRANT SELECT ON meta.k2_journal, meta.k2_payloads TO ks_rust_worker",
        "GRANT UPDATE (replayed_at, answer) ON meta.k2_journal TO ks_rust_worker",
    }
    replay = (REPO / "rust/crates/ks-worker/src/k2_replay.rs").read_text()
    assert replay.count("UPDATE meta.k2_journal") == 1
    assert '"UPDATE meta.k2_journal SET replayed_at = now(), answer = $2::jsonb ' in replay
    assert "bronze" not in STATEMENTS
    for module in K2_HARNESSES:
        source = (LANDING / module).read_text()
        assert "LazyLock::new(|| upsert_sql(SHADOW_TABLE))" in source, module
    managers = (LANDING / "managers.rs").read_text()
    assert "LazyLock::new(|| baseline_sql(SHADOW_TABLE, SHADOW_CLASSIFICATIONS))" in managers
    buyers = (LANDING / "buyers.rs").read_text()
    assert "LazyLock::new(|| delete_contacts_sql(SHADOW_CONTACTS))" in buyers
    assert "LazyLock::new(|| insert_contact_sql(SHADOW_CONTACTS))" in buyers
    orders = (LANDING / "orders.rs").read_text()
    for rendered in ("stored_sql(SHADOW_TABLE)", "lines_delete_sql(SHADOW_LINES)",
                     "lines_insert_sql(SHADOW_LINES)", "expenses::stored_sql(SHADOW_EXPENSES)",
                     "expenses::delete_sql(SHADOW_EXPENSES)",
                     "expenses::upsert_sql(SHADOW_EXPENSES)"):
        assert f"LazyLock::new(|| {rendered})" in orders, rendered
    stocks = (LANDING / "stocks.rs").read_text()
    for rendered in ("levels_sql(SHADOW_TABLE)", "products_sql(offers::SHADOW_TABLE)",
                     "movements_sql(SHADOW_MOVEMENTS)",
                     "floor_sql(SHADOW_MOVEMENTS, MOVEMENT_SEQUENCE)"):
        assert f"LazyLock::new(|| {rendered})" in stocks, rendered
    offers = (LANDING / "offers.rs").read_text()
    assert "LazyLock::new(|| synced_sql(SHADOW_TABLE))" in offers
    for rendered_live in ("upsert_sql(LIVE_TABLE)", "baseline_sql(LIVE_TABLE",
                          "delete_contacts_sql(LIVE", "insert_contact_sql(LIVE",
                          "stored_sql(LIVE_TABLE)", "lines_delete_sql(LIVE_LINES)",
                          "lines_insert_sql(LIVE_LINES)", "stored_sql(LIVE_EXPENSES)",
                          "delete_sql(LIVE_EXPENSES)", "upsert_sql(LIVE_EXPENSES)",
                          "synced_sql(LIVE_", "levels_sql(LIVE_",
                          "products_sql(offers::LIVE_", "movements_sql(LIVE_",
                          "floor_sql(LIVE_", "LIVE_SEQUENCE)"):
        for module in K2_HARNESSES:
            if rendered_live in _module_source(module):
                ported = LIVE_WRITES.get(module, ("", ()))[1]
                assert any(rendered_live in mine for mine in ported), (module, rendered_live)
    # A live write is handed over only for a landing Python knows the worker
    # writes, and every live table such a write names is granted by 0042.
    from core import k2_executor

    assert set(k2_executor.LIVE_LANDINGS) == {landing for landing, _ in LIVE_WRITES.values()}
    for module in LIVE_WRITES:
        source = _module_source(module)
        for table in re.findall(r'^pub const LIVE_[A-Z_]*: &str = "([a-z_]+\.[a-z_]+)";',
                                source, re.M):
            assert table in LIVE_GRANTED, (module, table)


# К3 step 3's revision, and the derivation's statements it grants.
K3_REVISION = REPO / "migrations" / "versions" / "0049_k3_shadow.py"
DERIVE = json.loads((REPO / "rust" / "contract" / "derive.json").read_text())
WRITES = r"\b(?:INTO|UPDATE|DELETE\s+FROM)\s+([a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*)"


def _derive_statements() -> list:
    """Every statement the shadow sends: its target's and the seed's, the
    state rows' names apart."""
    found: list = []

    def walk(value, key=""):
        if isinstance(value, dict):
            for k, v in value.items():
                walk(v, k)
        elif isinstance(value, str) and not key.endswith("state_row"):
            found.append(value)

    walk(DERIVE["targets"]["shadow"])
    walk(DERIVE["seed"])
    return found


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
        mine = [s for s in statements if table in s]
        need = {"SELECT"}
        if any(re.search(rf"INSERT INTO {re.escape(table)}\b(?!_)", s) for s in mine):
            need.add("INSERT")
        if any(re.search(rf"DELETE FROM {re.escape(table)}\b(?!_)", s) for s in mine):
            need.add("DELETE")
        if any(re.search(rf"INSERT INTO {re.escape(table)}\b(?!_)", s) and "DO UPDATE" in s
               for s in mine):
            need.add("UPDATE")
        assert granted.pop(table) == need, table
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
