"""К2's shadow in production: the tables the Rust worker writes beside each
landing table, and the journal of what Python's writers were handed, which the
worker replays into them (the Rust plan, revision 4, К2 step 3).

Revision ID: 0041_k2_shadow
Revises: 0040_promotion_source_sms_auto
Created: 2026-12-04

WHY

Every К2 table is ported (#414 … #442): the Rust worker writes the payloads
Python's writers receive into a shadow beside each live table, and the harness
proves it answer for answer on synthetic batches. Step 3 runs it on
production's own batches. Nothing here touches a live table, and no image
reads or writes any of these tables unless `KS_WORKER_SHADOW` lists `k2`
(`core/k2_journal.py`, `core/rust_k2_shadow.py`, the worker's `run`).

WHAT IT CREATES

- The thirteen shadows, by exactly the statements their harnesses run
  (`tests/integration/test_rust_k2_*.py`, `SHADOW_DDL`;
  `tests/unit/test_k2_shadow_revision.py` holds the two to each other):
  `LIKE … INCLUDING ALL` beside each live table, and the movements' own
  sequence, because the live default draws from the live allocator.
- `meta.k2_payloads`: each payload Python's writers were handed, once, by the
  sha256 of its JSON text. The minute sync hands the writer the trailing 24
  hours of orders on every tick, ~200 orders of which almost none changed:
  journalled verbatim that is about 1.4 GB a day, by content about 15 MB.
- `meta.k2_journal`: one row per writer call, in order — the landing (the
  worker's command name), the orders' two flags, and the batch as the list of
  its payloads' hashes. The worker stamps `replayed_at` and its `answer`;
  nothing else is updated.
- The worker's grants, on its own tables only, when its login exists here
  (production made it on 2026-11-27 from `deploy/rust/ks_rust_worker.sql`; a
  fresh store has none, and the harness grants after making it). ks_app owns
  every schema here (`postgres/initdb`), so it may grant on them.

THE BOUND

Owned by the code that fills and empties it, declared there: Python stops
journalling past `core.k2_journal.MAX_BACKLOG` unreplayed batches or
`MAX_PAYLOAD_BYTES` of bodies, and the nightly judge deletes what the
previous judged night already compared, then every body no batch names.

DOWNGRADE

Drops all of it. The shadows hold nothing the live tables do not, and the
journal is a working buffer.
"""
from alembic import op

revision = "0041_k2_shadow"
down_revision = "0040_promotion_source_sms_auto"
branch_labels = None
depends_on = None

WORKER = "ks_rust_worker"

# The shadows, beside their live tables, by their harnesses' statements.
SHADOW_DDL = (
    "CREATE TABLE IF NOT EXISTS bronze.expense_types_rust "
    "(LIKE bronze.expense_types INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS bronze.managers_rust (LIKE bronze.managers INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS app.manager_classifications_rust "
    "(LIKE app.manager_classifications INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS bronze.categories_rust (LIKE bronze.categories INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS bronze.products_rust (LIKE bronze.products INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS bronze.offers_rust (LIKE bronze.offers INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS bronze.offer_stocks_rust "
    "(LIKE bronze.offer_stocks INCLUDING ALL)",
    "CREATE SEQUENCE IF NOT EXISTS app.stock_movements_rust_id_seq",
    "CREATE TABLE IF NOT EXISTS app.stock_movements_rust "
    "(LIKE app.stock_movements INCLUDING ALL EXCLUDING DEFAULTS)",
    "ALTER TABLE app.stock_movements_rust ALTER COLUMN id "
    "SET DEFAULT nextval('app.stock_movements_rust_id_seq')",
    "ALTER SEQUENCE app.stock_movements_rust_id_seq OWNED BY app.stock_movements_rust.id",
    "CREATE TABLE IF NOT EXISTS bronze.orders_rust (LIKE bronze.orders INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS bronze.order_products_rust "
    "(LIKE bronze.order_products INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS bronze.expenses_rust (LIKE bronze.expenses INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS bronze.buyers_rust (LIKE bronze.buyers INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS bronze.buyer_contacts_rust "
    "(LIKE bronze.buyer_contacts INCLUDING ALL)",
)

SHADOWS = (
    "bronze.expense_types_rust", "bronze.managers_rust", "app.manager_classifications_rust",
    "bronze.categories_rust", "bronze.products_rust", "bronze.offers_rust",
    "bronze.offer_stocks_rust", "app.stock_movements_rust", "bronze.orders_rust",
    "bronze.order_products_rust", "bronze.expenses_rust", "bronze.buyers_rust",
    "bronze.buyer_contacts_rust",
)

# The worker commands a batch is replayed by (`ks-worker <landing> --payloads`).
LANDINGS = ("buyers", "categories", "expense-types", "managers", "offers", "orders",
            "products", "stocks")

JOURNAL_DDL = (
    """
    CREATE TABLE IF NOT EXISTS meta.k2_payloads (
        sha256    BYTEA PRIMARY KEY CHECK (octet_length(sha256) = 32),
        body      TEXT NOT NULL,
        stored_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS meta.k2_journal (
        id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        landing       TEXT NOT NULL CHECK (landing IN ({landings})),
        force_update  BOOLEAN NOT NULL DEFAULT FALSE,
        skip_products BOOLEAN NOT NULL DEFAULT FALSE,
        payloads      BYTEA[] NOT NULL,
        journalled_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        replayed_at   TIMESTAMPTZ,
        answer        JSONB
    )
    """.format(landings=", ".join(f"'{name}'" for name in LANDINGS)),
    # What the worker reads every minute, and what the bound counts.
    "CREATE INDEX IF NOT EXISTS k2_journal_unreplayed ON meta.k2_journal (id) "
    "WHERE replayed_at IS NULL",
    "COMMENT ON TABLE meta.k2_journal IS 'К2 shadow: one row per Python writer call, its "
    "batch as payload hashes in order; replayed by the Rust worker (revision 0041)'",
    "COMMENT ON TABLE meta.k2_payloads IS 'К2 shadow: each payload a writer was handed, once, "
    "by the sha256 of its JSON text (revision 0041)'",
)

# The worker's grants: its harnesses' `SHADOW_GRANTS`, and the journal it
# reads and stamps.
SHADOW_GRANTS = (
    f"GRANT USAGE ON SCHEMA bronze TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.expense_types_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.managers_rust TO {WORKER}",
    f"GRANT SELECT, INSERT ON app.manager_classifications_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.categories_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.products_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.offers_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.offer_stocks_rust TO {WORKER}",
    f"GRANT SELECT, INSERT ON app.stock_movements_rust TO {WORKER}",
    f"GRANT USAGE, SELECT, UPDATE ON SEQUENCE app.stock_movements_rust_id_seq TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.orders_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE, DELETE ON bronze.order_products_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE, DELETE ON bronze.expenses_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.buyers_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, DELETE ON bronze.buyer_contacts_rust TO {WORKER}",
)
JOURNAL_GRANTS = (
    f"GRANT SELECT ON meta.k2_journal, meta.k2_payloads TO {WORKER}",
    f"GRANT UPDATE (replayed_at, answer) ON meta.k2_journal TO {WORKER}",
)


def _quoted(statement: str) -> str:
    return "'" + statement.replace("'", "''") + "'"


def upgrade() -> None:
    for statement in SHADOW_DDL:
        op.execute(statement)
    for statement in JOURNAL_DDL:
        op.execute(statement)
    grants = ",\n            ".join(_quoted(s) for s in (*SHADOW_GRANTS, *JOURNAL_GRANTS))
    op.execute(f"""
    DO $$
    DECLARE
        statement TEXT;
    BEGIN
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{WORKER}') THEN
            FOREACH statement IN ARRAY ARRAY[
            {grants}
            ] LOOP
                EXECUTE statement;
            END LOOP;
        END IF;
    END
    $$
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS meta.k2_journal")
    op.execute("DROP TABLE IF EXISTS meta.k2_payloads")
    for table in reversed(SHADOWS):
        op.execute(f"DROP TABLE IF EXISTS {table}")
    op.execute("DROP SEQUENCE IF EXISTS app.stock_movements_rust_id_seq")
    op.execute(f"""
    DO $$
    BEGIN
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{WORKER}') THEN
            REVOKE USAGE ON SCHEMA bronze FROM {WORKER};
        END IF;
    END
    $$
    """)
