"""Stock by warehouse: `bronze.offer_warehouse_stocks` and its daily history,
`app.offer_warehouse_history`.

Revision ID: 0050_warehouse_stocks
Revises: 0049_k3_shadow
Created: 2026-12-23

WHY

The offline store opened in November 2026 with a warehouse of its own in
KeyCRM, and `GET /offers/stocks` answers the sum over the warehouses unless
asked for `filter[details]=true`. It never was, so `bronze.offer_stocks`, and
everything on /inventory with it, read goods that stand only in the store as
in stock for the website. The owner, 2026-12-23: the dashboard confuses the
warehouse's stock with the store's.

WHAT IT CREATES

`bronze.offer_warehouse_stocks`, one row per offer and warehouse as KeyCRM
served them last: replaced whole by every stock sync, in one transaction, so
an offer KeyCRM no longer lists has none.

`app.offer_warehouse_history`, the day's first reading of the same, one row
per offer and warehouse that held or reserved something. A day with any row
was photographed; an offer absent from such a day held nothing. `app`, not
`bronze`: KeyCRM keeps no history, so a day not written is gone.

`bronze.offer_stocks`, `app.stock_movements` and the total's history are
untouched: the total stays the sum over the warehouses, as it always was.

ONE WRITER

`core/warehouse_stocks.py`, from the hourly stock step. Not a write chain's
(`core/write_chains.py`): no DuckDB table ever preceded them.

BOUND

The first table is the catalogue times the warehouses, about two thousand
rows. The history gains about five hundred short rows a day, under two
hundred thousand a year; the arithmetic is the bound.

THE DOWNGRADE KEEPS THE TABLES

As 0043 and 0045 do (owner decision D2): nothing can give the history back.
It moves the stamp and executes nothing; no older image names either table,
and the next `upgrade head` is a no-op.

NO GRANTS

The default privileges of `postgres/initdb` let `ks_readonly` read both.

LOCKS

New relations only.
"""
from alembic import op

revision = "0050_warehouse_stocks"
down_revision = "0049_k3_shadow"
branch_labels = None
depends_on = None

STATEMENTS = (
    """
CREATE TABLE IF NOT EXISTS bronze.offer_warehouse_stocks (
    offer_id        INTEGER      NOT NULL,
    warehouse_id    INTEGER      NOT NULL,
    warehouse_name  TEXT,
    quantity        INTEGER      NOT NULL,
    reserve         INTEGER      NOT NULL,
    fetched_at      TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (offer_id, warehouse_id)
)""",
    """
COMMENT ON TABLE bronze.offer_warehouse_stocks IS
  'KeyCRM''s stock per offer and warehouse (revision 0050), replaced whole by every stock sync. bronze.offer_stocks holds the sum. One writer, core.warehouse_stocks.'""",
    """
CREATE TABLE IF NOT EXISTS app.offer_warehouse_history (
    date          DATE     NOT NULL,
    offer_id      INTEGER  NOT NULL,
    warehouse_id  INTEGER  NOT NULL,
    quantity      INTEGER  NOT NULL,
    reserve       INTEGER  NOT NULL,
    PRIMARY KEY (date, offer_id, warehouse_id)
)""",
    """
COMMENT ON TABLE app.offer_warehouse_history IS
  'The Kyiv day''s first stock reading per offer and warehouse (revision 0050), only where something was held or reserved: an offer absent from a day that has rows held nothing. KeyCRM keeps no history. One writer, core.warehouse_stocks.'""",
)

# What `upgrade()` creates: the relations the downgrade keeps.
TABLES = ("bronze.offer_warehouse_stocks", "app.offer_warehouse_history")


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    """Nothing: Alembic moves the stamp to 0049 and the tables stay."""
