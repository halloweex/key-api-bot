"""KeyCRM's stock movements other than sales, with their positions:
`bronze.goods_movements` and `bronze.goods_movement_lines`.

Revision ID: 0048_goods_movements
Revises: 0047_finance_payments
Created: 2026-12-11

WHY

The owner asked on 2026-12-08 for the business's costs beyond what an order
carries: the general expenses landed with revision 0047, and the warehouse
was the owner's next choice on 2026-12-11. KeyCRM's public API has no stock
movements (its support, 2026-12-08: the feature requests FR-2955 and FR-3089,
with no date). The web cabinet lists them, `GET /stocks/movements` (KeyCRM's
«Рух товарів»), each movement's positions at `GET /stocks/inventories/{id}`,
and the robot's session (`core/keycrm_cabinet.py`), which only reads, reads
both.

Read as the robot on 2026-12-11: about 4 900 manual stock edits (`edit`,
from the first stock entered in December 2023 to this week), a few dozen
receipts and transfers between warehouses, all since November 2026, and one
stocktaking, beside about 162 000 sales and 1 300 cancelled sales. No
imported stock, no other income, no cancelled receipt or stocktaking yet.

WHAT IT CREATES

`bronze.goods_movements`, one row per movement of the kinds a sale is not:

- `id`, KeyCRM's own; `event`, the kind as the cabinet's filter names it;
- `created_at`, KeyCRM's, in UTC: the cabinet writes it with no zone, and it
  is UTC (21 of 50 sales read that day fell on their order's last update to
  the second when read as UTC, and none when read in Kyiv time);
- `user_id`, who made it, without the name;
- `destination_type` and `destination_id` (a warehouse, for every kind kept
  here) and `target_id` (the warehouse a transfer reaches), as served;
- `comment`, the movement's text, which can name people;
- `positions`, how many positions the movement's row says it holds, over
  its warehouses;
- `payload`, the row as served without the user and destination objects;
- `first_seen_at` and `last_seen_at`, the runs that first and last found it
  listed;
- `lines_fetched_at`, when its positions were last read whole: NULL while
  they are owed. `lines_error`: why the last read of them was refused.

`bronze.goods_movement_lines`, one row per position:

- `id`, KeyCRM's own; `movement_id`; `offer_id` (`bronze.offers`);
  `warehouse_id`;
- `quantity`, the signed change (a transfer lists each offer twice: out of
  one warehouse and into the other); `quantity_before` and `in_fact`,
  KeyCRM's own, which satisfied `in_fact = quantity_before + quantity` in
  every position read on 2026-12-11, and carry a stock level only in a
  receipt and a stocktaking: `quantity_before` is 0 in edits and transfers;
- `price`, as served, which means what the kind makes it mean: the purchase
  price the document carries in a receipt and a stocktaking, the offer's
  current retail price in a transfer, 0 in this year's edits;
- `purchased_price`, the offer's purchase price WHEN THE POSITION WAS READ,
  never the movement day's: it equalled the offer's current one in all 295
  positions read on 2026-12-11, December 2023's included. A position first
  read the night after its movement carries that night's price;
- `currency_code` (none on an edit), `created_at` in UTC, `payload` (the
  position without the offer, its product and their pictures) and
  `fetched_at`.

Not the sales and the cancelled sales. They belong to orders, whose lines
land through the public API (`bronze.order_products`), and a sale's
destination is the client.

WHY `bronze`

KeyCRM keeps the movements and serves them again, so a lost row is read by
the next run. That is `bronze`, the landing of an external source, as
`bronze.finance_payments` is (revision 0047). Not `app.stock_movements`,
which is this system's own record of a quantity changing, derived from the
hourly stock snapshots: the two answer the same question from two sides,
and neither is derived from the other.

ONE WRITER

`core/goods_movements.py`, inside the nightly job `goods_movements_sync`. No
route writes them. No DuckDB table ever preceded them, so they are no write
chain's (`core/write_chains.py`); `tests/unit/test_goods_movements_revision.py`
walks the repository for the one writer.

NOTHING IS DELETED BUT A MOVEMENT'S OWN POSITIONS

A movement KeyCRM stops listing keeps its row, `last_seen_at` then older
than the last run that read its kind whole: the stock history is kept here
even where KeyCRM loses it, as `bronze.products` keeps a retired product. A
movement re-read whole replaces its own positions: a receipt, a transfer or
a stocktaking can be edited after it is made.

WHO READS IT

The comments can name people. `ks_readonly` reads both tables as it reads
the rest of `bronze`. What reaches a page is a later change's, admins only.

BOUND

Under 3 000 movements and 20 000 positions a year, as measured in December
2026 (about 3 edits, a receipt and two transfers of about twenty positions a
day), at under 1 KB a row with its JSON and the keys: under 25 MB a year.
Kept on purpose, and that arithmetic is the bound.

THE DOWNGRADE KEEPS THE TABLES

As 0043 and 0045 to 0047 keep theirs. `alembic downgrade 0047_finance_payments`
moves the stamp and executes nothing. An image at 0047 never names the
tables, and the next `upgrade head` is a no-op, every statement here being
IF NOT EXISTS.

NO GRANTS

`postgres/initdb/10-roles-and-schemas.sql` sets default privileges for
`ks_app` in `bronze`, and migrations run as `ks_app`, so `ks_readonly` reads
the tables as it reads the rest of the schema.

LOCKS

New relations only. Nothing waits on this revision except DDL on its names.
"""
from alembic import op

revision = "0048_goods_movements"
down_revision = "0047_finance_payments"
branch_labels = None
depends_on = None

STATEMENTS = (
    """
-- One row per stock movement of a kind no sale is, as the cabinet lists it.
CREATE TABLE IF NOT EXISTS bronze.goods_movements (
    id                INTEGER      PRIMARY KEY CHECK (id > 0),
    event             TEXT         NOT NULL
                                   CHECK (event IN ('edit', 'receipt', 'receipt_canceled', 'imported', 'income', 'transfer', 'stocktaking', 'stocktaking_canceled')),
    created_at        TIMESTAMPTZ  NOT NULL,
    user_id           INTEGER,
    destination_type  TEXT         CHECK (char_length(destination_type) <= 100),
    destination_id    INTEGER,
    target_id         INTEGER,
    comment           TEXT,
    positions         INTEGER      NOT NULL CHECK (positions >= 0),
    payload           JSONB        NOT NULL,
    first_seen_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_seen_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    lines_fetched_at  TIMESTAMPTZ,
    lines_error       TEXT
)""",
    """
COMMENT ON TABLE bronze.goods_movements IS
  'KeyCRM''s stock movements of the kinds no sale is (manual edits, receipts, transfers between warehouses, stocktakings and their cancellations), as the web cabinet''s GET /stocks/movements lists them to the robot''s session (revision 0048). comment names people. Never deleted: one KeyCRM stops listing keeps its row with an old last_seen_at. One writer, core.goods_movements.'""",
    """
COMMENT ON COLUMN bronze.goods_movements.created_at IS
  'When the movement was made, in UTC. The cabinet writes it with no zone, and it is UTC.'""",
    """
COMMENT ON COLUMN bronze.goods_movements.lines_fetched_at IS
  'When the positions were last read whole. NULL: owed, the movement new or its row changed since.'""",
    """
-- One row per position of a movement, as GET /stocks/inventories/{movement} serves it.
CREATE TABLE IF NOT EXISTS bronze.goods_movement_lines (
    id               INTEGER        PRIMARY KEY CHECK (id > 0),
    movement_id      INTEGER        NOT NULL CHECK (movement_id > 0),
    offer_id         INTEGER        NOT NULL CHECK (offer_id > 0),
    warehouse_id     INTEGER        NOT NULL CHECK (warehouse_id > 0),
    quantity         INTEGER        NOT NULL,
    quantity_before  INTEGER        NOT NULL,
    in_fact          INTEGER        NOT NULL,
    price            NUMERIC(14,2),
    purchased_price  NUMERIC(14,2),
    currency_code    TEXT           CHECK (currency_code ~ '^[A-Z]{3}$'),
    created_at       TIMESTAMPTZ    NOT NULL,
    payload          JSONB          NOT NULL,
    fetched_at       TIMESTAMPTZ    NOT NULL DEFAULT now()
)""",
    """
COMMENT ON TABLE bronze.goods_movement_lines IS
  'The positions of bronze.goods_movements, as the web cabinet serves them to the robot''s session (revision 0048). Replaced per movement when the movement is re-read. One writer, core.goods_movements.'""",
    """
COMMENT ON COLUMN bronze.goods_movement_lines.quantity IS
  'The signed change. A transfer lists each offer twice, out of one warehouse and into the other.'""",
    """
COMMENT ON COLUMN bronze.goods_movement_lines.price IS
  'As served, meaning what the kind makes it mean: the purchase price the document carries in a receipt and a stocktaking, the offer''s current retail price in a transfer, 0 in recent edits.'""",
    """
COMMENT ON COLUMN bronze.goods_movement_lines.purchased_price IS
  'The offer''s purchase price when the position was read (fetched_at), never the movement day''s.'""",
    """
-- The reads go by the day a movement was made, and by its kind.
CREATE INDEX IF NOT EXISTS goods_movements_created ON bronze.goods_movements (created_at)""",
    """
CREATE INDEX IF NOT EXISTS goods_movements_event ON bronze.goods_movements (event)""",
    """
-- The movements whose positions are owed, newest first.
CREATE INDEX IF NOT EXISTS goods_movements_owed ON bronze.goods_movements (id DESC)
    WHERE lines_fetched_at IS NULL""",
    """
-- A movement's positions are replaced together; an offer's history is read across them.
CREATE INDEX IF NOT EXISTS goods_movement_lines_movement ON bronze.goods_movement_lines (movement_id)""",
    """
CREATE INDEX IF NOT EXISTS goods_movement_lines_offer ON bronze.goods_movement_lines (offer_id)""",
)

# What `upgrade()` creates: the relations the downgrade keeps.
TABLES = ("bronze.goods_movements", "bronze.goods_movement_lines")


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    """Nothing: Alembic moves the stamp to 0047 and the tables stay.

    The module docstring has the reason: an image at 0047 never names them,
    and the next upgrade is a no-op.
    """
