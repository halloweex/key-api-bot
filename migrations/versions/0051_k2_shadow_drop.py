"""К2's shadow is dropped: the thirteen `*_rust` tables beside the landings.

Revision ID: 0051_k2_shadow_drop
Revises: 0050_warehouse_stocks
Create Date: 2026-12-23

Revision 0041 made a shadow beside every landing table, for the Rust worker to
write what Python had just written and a nightly judge to compare the two. The
worker is the landings' one writer now (К2 step 5c) and Python's writers are
deleted: nothing has fed the shadow since, and there is nothing left to compare
it with.

WHAT GOES

- the thirteen tables, and the sequence of the movements' one;
- their rows of `meta.mirror_state`, `rust_shadow.bronze.*`, and the journal's
  count of what the shadow missed, `rust_shadow.k2.journal`;
- the seed's record, `rust_shadow:k2:seed` in `meta.chain_watermarks`;
- the batches journalled for the shadow alone (`live` false). None has been
  written since the last landing was switched.

WHAT STAYS

`meta.k2_journal` and `meta.k2_payloads`, which every batch handed to the
worker goes through (0042), with the worker's grants on them and on the schema
`bronze`. Their bound was the judge's work and is the job `k2_journal_trim`'s
(`core/k2_journal.py`). The column `live` stays: an image from before this
revision writes and reads it, in the minute before it is replaced and after a
rollback. К1's shadow (`rust_shadow.clickhouse.*`) and К3's five tables and
their state rows (0049) are not this revision's.

THE MINUTE BEFORE THE NEW IMAGES

The migration runs first. The worker that is still running looks for the seed's
record before it reads anything else of the shadow (`k2_replay::replay`), finds
none, and skips, at DEBUG; web's judge runs at 02:40, 03:40 and 04:40 Kyiv and
at no other time.

DOWNGRADE

Makes the tables again as 0041 did, empty, with the worker's grants. The rows
are not restored: they were copies of the landings. An image from before this
revision finds no seed, so its replay and its judge stand down until somebody
runs `python -m core.rust_k2_shadow seed` there.
"""
from alembic import op

revision = "0051_k2_shadow_drop"
down_revision = "0050_warehouse_stocks"
branch_labels = None
depends_on = None

WORKER = "ks_rust_worker"

# 0041's thirteen, in the order it made them.
SHADOWS = (
    "bronze.expense_types_rust", "bronze.managers_rust", "app.manager_classifications_rust",
    "bronze.categories_rust", "bronze.products_rust", "bronze.offers_rust",
    "bronze.offer_stocks_rust", "app.stock_movements_rust", "bronze.orders_rust",
    "bronze.order_products_rust", "bronze.expenses_rust", "bronze.buyers_rust",
    "bronze.buyer_contacts_rust",
)
SEQUENCE = "app.stock_movements_rust_id_seq"

STATE_ROWS = (
    "rust_shadow.bronze.expense_types", "rust_shadow.bronze.managers",
    "rust_shadow.bronze.categories", "rust_shadow.bronze.products",
    "rust_shadow.bronze.offers", "rust_shadow.bronze.offer_stocks",
    "rust_shadow.bronze.orders", "rust_shadow.bronze.order_products",
    "rust_shadow.bronze.expenses", "rust_shadow.bronze.buyers",
    "rust_shadow.k2.journal",
)
SEED_KEY = "rust_shadow:k2:seed"

COMMENTS = (
    "COMMENT ON TABLE meta.k2_journal IS 'К2: the batches handed to the Rust worker, and its "
    "answer to each (core/k2_executor.py; trimmed nightly, core/k2_journal.py)'",
    "COMMENT ON TABLE meta.k2_payloads IS 'К2: each payload a batch names, once, by the sha256 "
    "of its JSON text; deleted with the last batch that names it'",
)

# 0041's statements, for the way down.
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
SHADOW_GRANTS = (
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


def _quoted(statement: str) -> str:
    return "'" + statement.replace("'", "''") + "'"


def upgrade() -> None:
    for table in reversed(SHADOWS):
        op.execute(f"DROP TABLE IF EXISTS {table}")
    op.execute(f"DROP SEQUENCE IF EXISTS {SEQUENCE}")
    rows = ", ".join(_quoted(row) for row in STATE_ROWS)
    op.execute(f"DELETE FROM meta.mirror_state WHERE table_name IN ({rows})")
    op.execute(f"DELETE FROM meta.chain_watermarks WHERE key = {_quoted(SEED_KEY)}")
    op.execute("DELETE FROM meta.k2_journal WHERE NOT live")
    for statement in COMMENTS:
        op.execute(statement)


def downgrade() -> None:
    for statement in SHADOW_DDL:
        op.execute(statement)
    grants = ",\n            ".join(_quoted(s) for s in SHADOW_GRANTS)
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
