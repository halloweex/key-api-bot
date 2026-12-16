"""К3's shadow in production: the tables the Rust worker's derivation writes
beside Silver, Gold, the UTM verdicts, the derivation's journal and the
verdict log, and the worker's grants on them (the Rust plan, revision 4, К3
step 3).

Revision ID: 0049_k3_shadow
Revises: 0048_goods_movements
Created: 2026-12-16

WHY

The `pg_warehouse_derive` job is ported (#466, #470): `ks-worker derive
--target shadow` runs Python's own statements (`rust/contract/derive.json`)
into a `_rust` table beside each table the job writes, and the harness proves
it equal to Python's run on one Postgres (`tests/integration/
test_rust_k3_derive.py`). Step 3 runs it in production, every minute the
worker is asked to, and judges it at night against the live tables
(`core/rust_k3_shadow.py`). Nothing here touches a live table, and no image
reads or writes any of these tables unless `KS_WORKER_SHADOW` lists `derive`.

WHAT IT CREATES

- Four shadows by `LIKE … INCLUDING ALL` beside the live table, their keys,
  indexes and defaults with them: `silver.orders_rust`,
  `gold.daily_revenue_rust`, `silver.order_utm_rust` and
  `meta.derivation_runs_rust`, whose identity is its own (a `LIKE` copies an
  identity as a new sequence).
- The verdict log's shadow, `app.order_channel_verdicts_rust`, with a
  sequence of its own: the live log's id is a `BIGSERIAL`, and a copied
  default would draw from the live allocator.
- The worker's grants, when its login exists here (production made it from
  `deploy/rust/ks_rust_worker.sql`; a fresh store has none, and the harness
  grants after making it). It reads what the shadow derivation reads — the
  live signal, `bronze.orders`, the managers and their classification, and,
  for the seed, the live UTM table and verdict log — and writes the shadows
  alone. ks_app owns every schema here (`postgres/initdb`), so it may grant
  on them. `tests/unit/test_rust_worker_role.py` holds the grants to the
  statements in `derive.json`.

THE BOUND

Silver and Gold's shadows are rebuilt whole on each run, as the live tables
are. The UTM shadow holds a row per order with a comment, as the live one.
The journal's shadow keeps the live journal's bound (`RUNS_KEPT` rows, its
own `DELETE` after each insert). The verdict log's shadow is replaced whole
by each seed and grows by the shadow's captures as the live log grows by
Python's: it is never larger than the live log was at the seed plus what
the live log gained since.

DOWNGRADE

Drops all of it and revokes what only this revision granted. The shadows hold
nothing the live tables do not.
"""
from alembic import op

revision = "0049_k3_shadow"
down_revision = "0048_goods_movements"
branch_labels = None
depends_on = None

WORKER = "ks_rust_worker"

# Each live table the derivation writes and its shadow: the names
# `tests/rust_k3_derive_contract.py` renders the shadow's statements over.
SHADOWS = {
    "silver.orders": "silver.orders_rust",
    "gold.daily_revenue": "gold.daily_revenue_rust",
    "silver.order_utm": "silver.order_utm_rust",
    "meta.derivation_runs": "meta.derivation_runs_rust",
    "app.order_channel_verdicts": "app.order_channel_verdicts_rust",
}
VERDICTS_SEQUENCE = "app.order_channel_verdicts_rust_id_seq"

SHADOW_DDL = (
    "CREATE TABLE IF NOT EXISTS silver.orders_rust (LIKE silver.orders INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS gold.daily_revenue_rust "
    "(LIKE gold.daily_revenue INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS silver.order_utm_rust (LIKE silver.order_utm INCLUDING ALL)",
    "CREATE TABLE IF NOT EXISTS meta.derivation_runs_rust "
    "(LIKE meta.derivation_runs INCLUDING ALL)",
    f"CREATE SEQUENCE IF NOT EXISTS {VERDICTS_SEQUENCE}",
    "CREATE TABLE IF NOT EXISTS app.order_channel_verdicts_rust "
    "(LIKE app.order_channel_verdicts INCLUDING ALL EXCLUDING DEFAULTS)",
    "ALTER TABLE app.order_channel_verdicts_rust ALTER COLUMN id "
    f"SET DEFAULT nextval('{VERDICTS_SEQUENCE}')",
    f"ALTER SEQUENCE {VERDICTS_SEQUENCE} OWNED BY app.order_channel_verdicts_rust.id",
    "COMMENT ON TABLE silver.orders_rust IS 'К3 shadow: silver.orders as the Rust worker "
    "derives it (revision 0049)'",
    "COMMENT ON TABLE gold.daily_revenue_rust IS 'К3 shadow: gold.daily_revenue as the "
    "Rust worker derives it (revision 0049)'",
    "COMMENT ON TABLE silver.order_utm_rust IS 'К3 shadow: silver.order_utm as the Rust "
    "worker parses it, seeded from the live table (revision 0049)'",
    "COMMENT ON TABLE meta.derivation_runs_rust IS 'К3 shadow: the Rust worker''s "
    "derivation journal (revision 0049)'",
    "COMMENT ON TABLE app.order_channel_verdicts_rust IS 'К3 shadow: the verdict log as the "
    "Rust worker captures it, seeded from the live log (revision 0049)'",
)

# What the shadow's statements read that is not a shadow: the live signal and
# the rows the derivation reads, and the two the seed copies.
LIVE_READS = (
    "bronze.orders", "bronze.managers", "app.manager_classifications",
    "meta.derivation_signal", "silver.order_utm", "app.order_channel_verdicts",
)

SHADOW_GRANTS = (
    f"GRANT USAGE ON SCHEMA bronze, silver, gold, app, meta TO {WORKER}",
    f"GRANT SELECT ON {', '.join(LIVE_READS)} TO {WORKER}",
    # Rebuilt whole: cleared and inserted, never updated.
    f"GRANT SELECT, INSERT, DELETE ON silver.orders_rust TO {WORKER}",
    f"GRANT SELECT, INSERT, DELETE ON gold.daily_revenue_rust TO {WORKER}",
    # Upserted by the parse, cleared by the seed.
    f"GRANT SELECT, INSERT, UPDATE, DELETE ON silver.order_utm_rust TO {WORKER}",
    # A row a run, and the bound's delete.
    f"GRANT SELECT, INSERT, DELETE ON meta.derivation_runs_rust TO {WORKER}",
    # Appended to by the capture, cleared by the seed.
    f"GRANT SELECT, INSERT, DELETE ON app.order_channel_verdicts_rust TO {WORKER}",
    f"GRANT USAGE ON SEQUENCE {VERDICTS_SEQUENCE} TO {WORKER}",
)

# What no other revision or the login's script grants, revoked on the way
# down: `bronze`, `silver`, `app` and `meta` and the other live reads are
# 0041's, 0042's and the script's too.
REVOKED_ON_DOWNGRADE = (
    f"REVOKE SELECT ON silver.order_utm, app.order_channel_verdicts FROM {WORKER}",
    f"REVOKE USAGE ON SCHEMA gold FROM {WORKER}",
)


def _quoted(statement: str) -> str:
    return "'" + statement.replace("'", "''") + "'"


def _for_the_worker(statements) -> str:
    listed = ",\n            ".join(_quoted(s) for s in statements)
    return f"""
    DO $$
    DECLARE
        statement TEXT;
    BEGIN
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{WORKER}') THEN
            FOREACH statement IN ARRAY ARRAY[
            {listed}
            ]::text[] LOOP
                EXECUTE statement;
            END LOOP;
        END IF;
    END
    $$
    """


def upgrade() -> None:
    for statement in SHADOW_DDL:
        op.execute(statement)
    op.execute(_for_the_worker(SHADOW_GRANTS))


def downgrade() -> None:
    for shadow in reversed(tuple(SHADOWS.values())):
        op.execute(f"DROP TABLE IF EXISTS {shadow}")
    op.execute(f"DROP SEQUENCE IF EXISTS {VERDICTS_SEQUENCE}")
    op.execute(_for_the_worker(REVOKED_ON_DOWNGRADE))
