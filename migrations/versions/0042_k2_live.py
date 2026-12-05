"""К2 step 4: a batch Python hands to the Rust worker to write live, and
the worker's grants on the live tables (the Rust plan, revision 4).

Revision ID: 0042_k2_live
Revises: 0041_k2_shadow
Created: 2026-12-05

WHY

A К2 landing whose switch, `executor:k2:<landing>` in `meta.chain_watermarks`,
says `rust` is written by the worker: Python journals the batch `live`,
announces it on `k2_live`, and waits for the worker's answer on the row
(`core/k2_executor.py`, the worker's `k2_live`). `python`, or no row, is the
way back, live.

WHAT IT CHANGES

- `meta.k2_journal.live`: false for the shadow's batches, which the worker
  replays into the shadows a minute later; true for a batch Python waits on.
  The shadow's replay, its seed, the night's drain and the journal's bound
  leave live rows alone, and the worker takes a live row only while it is
  younger than Python's wait.
- `k2_journal_live`: what the worker's live loop reads on every notification.
- The worker's grants on the live tables and on every table Python's writers
  touch beside them (`LIVE_GRANTS`), when its login exists here. A grant is
  not a switch: the worker writes a live table only for a landing switched to
  rust, and re-reads the switch in the transaction that takes the batch.

DOWNGRADE

Revokes the live grants and drops the column and its index. A live batch in
flight is lost to the worker and taken back by Python after its wait.
"""
from alembic import op

revision = "0042_k2_live"
down_revision = "0041_k2_shadow"
branch_labels = None
depends_on = None

WORKER = "ks_rust_worker"

COLUMN_DDL = (
    "ALTER TABLE meta.k2_journal ADD COLUMN IF NOT EXISTS live BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE meta.k2_journal ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ",
    "CREATE INDEX IF NOT EXISTS k2_journal_live ON meta.k2_journal (id) "
    "WHERE live AND replayed_at IS NULL",
    "COMMENT ON COLUMN meta.k2_journal.live IS 'К2 step 4: a batch Python waits on, "
    "for the Rust worker to write live (revision 0042)'",
    "COMMENT ON COLUMN meta.k2_journal.claimed_at IS 'К2 step 4: when the Rust worker "
    "claimed a live batch; Python takes back only an unclaimed one (revision 0042)'",
)

# What Python's writers touch, from the survey of their transactions
# (tests/unit/test_k2_live_revision.py holds these to the writers' tables).
# Not here, and not granted: `meta.chain_watermarks` writes — the worker
# checks the chains' owner rows instead of claiming them, so it can write no
# `executor:` switch — and the catalogue's history, `app.catalogue_versions`,
# which arrive with the catalogue's live write.
LIVE_GRANTS = (
    f"GRANT UPDATE (claimed_at) ON meta.k2_journal TO {WORKER}",
    f"GRANT SELECT ON meta.alembic_version TO {WORKER}",
    f"GRANT SELECT, UPDATE ON meta.derivation_signal TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.expense_types TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.managers TO {WORKER}",
    f"GRANT SELECT, INSERT ON app.manager_classifications TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.categories TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.products TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.offers TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.offer_stocks TO {WORKER}",
    f"GRANT SELECT, INSERT ON app.stock_movements TO {WORKER}",
    f"GRANT USAGE, SELECT, UPDATE ON SEQUENCE app.stock_movements_id_seq TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.orders TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE, DELETE ON bronze.order_products TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE, DELETE ON bronze.expenses TO {WORKER}",
    # SELECT is the login's own, for К1's hourly copy.
    f"GRANT INSERT ON app.order_versions TO {WORKER}",
    f"GRANT USAGE ON SEQUENCE app.order_versions_id_seq TO {WORKER}",
    f"GRANT INSERT ON app.expense_deletions TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON bronze.buyers TO {WORKER}",
    f"GRANT SELECT, INSERT, DELETE ON bronze.buyer_contacts TO {WORKER}",
    f"GRANT SELECT, INSERT, UPDATE ON app.buyer_gender TO {WORKER}",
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


def _revoke(grant: str) -> str:
    return grant.replace("GRANT ", "REVOKE ", 1).replace(f" TO {WORKER}", f" FROM {WORKER}")



def upgrade() -> None:
    for statement in COLUMN_DDL:
        op.execute(statement)
    op.execute(_for_the_worker(LIVE_GRANTS))


def downgrade() -> None:
    op.execute(_for_the_worker([_revoke(g) for g in reversed(LIVE_GRANTS)]))
    op.execute("DROP INDEX IF EXISTS meta.k2_journal_live")
    op.execute("ALTER TABLE meta.k2_journal DROP COLUMN IF EXISTS claimed_at")
    op.execute("ALTER TABLE meta.k2_journal DROP COLUMN IF EXISTS live")
