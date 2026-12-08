"""Goods the shop no longer buys: `app.purchase_stops`.

Revision ID: 0045_purchase_stops
Revises: 0044_k2_catalogue_live
Created: 2026-12-07

WHY

The owner, going through «Дозаказ» on /inventory on 2026-12-07, said which
goods will not be bought again: the LALARECIPE Hemp Seed line, the brand
Orgahue, and the Bakuchinol Eye Cream 20 + 20 ml. Nothing could hold that.
KeyCRM's `is_archived` is not landed, and archiving there is a decision for
the whole CRM, not for purchasing. So the page kept advising to order them,
and the assortment matrices kept counting them. He chose a mark on the page
(«Кнопкой на странице»): this table, written by `core/purchase_stops.py`.

WHAT IT CREATES

`app.purchase_stops`, one row per mark: a product (`product_id`) or a whole
brand (`brand` as the catalogue spells it, `brand_key` its case- and
space-folded form, computed in Python), never both. It records who stopped it
and when, and who restored it and when. Restoring sets `restored_at`. A row
is never deleted, so the table is the history of the decisions. Two partial
unique indexes keep at most one standing mark per product and per brand key.

`app`, not `bronze`: a person's decision, which nothing can re-fetch.

THE OWNER'S DECISIONS ARE ITS FIRST ROWS

The three decisions of 2026-12-07 are inserted with no `stopped_by`. They
were said in a chat, not pressed on the page. The insert runs only into an
empty table, so an upgrade after a downgrade never stops again what someone
has since restored. The product ids are KeyCRM's:

- 449–452: the Hemp Seed line;
- 437, 439, 442, 444, 744: its testers;
- 447: the Bakuchinol Eye Cream 20 + 20 ml.

The EMS Lift Pro eye cream is another product and stays.

BOUND

A row per human decision: dozens a year, never deleted. The arithmetic is
the bound.

THE DOWNGRADE KEEPS THE TABLE

As 0043 keeps its own (owner decision D2), and for the same reason: these are
decisions nothing can give back. `alembic downgrade 0044_k2_catalogue_live`
moves the stamp and executes nothing. An image at 0044 never names the table,
and the next `upgrade head` is a no-op: every statement is IF NOT EXISTS, and
the first rows go only into an empty table.

NO GRANTS

The default privileges `postgres/initdb/30-app.sql` sets for `ks_app` in
`app` let `ks_readonly` read it, as it reads the rest of `app`.

LOCKS

A new relation only.
"""
from alembic import op

revision = "0045_purchase_stops"
down_revision = "0044_k2_catalogue_live"
branch_labels = None
depends_on = None

# The owner's decisions of 2026-12-07, as KeyCRM's ids and the catalogue's
# spelling of the brand.
HEMP_SEED_LINE = (449, 450, 451, 452, 437, 439, 442, 444, 744)
BAKUCHINOL_EYE_CREAM_20_20 = 447
ORGAHUE = "Orgahue"

STATEMENTS = (
    """
-- One row per mark: a product or a whole brand that is no longer bought.
CREATE TABLE IF NOT EXISTS app.purchase_stops (
    id           BIGSERIAL    PRIMARY KEY,
    product_id   INTEGER      CHECK (product_id > 0),
    brand        TEXT         CHECK (char_length(brand) BETWEEN 1 AND 200),
    brand_key    TEXT         CHECK (char_length(brand_key) BETWEEN 1 AND 200),
    note         TEXT         CHECK (char_length(note) <= 500),
    stopped_by   BIGINT,
    stopped_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    restored_by  BIGINT,
    restored_at  TIMESTAMPTZ,
    CHECK ((product_id IS NULL) <> (brand IS NULL)),
    CHECK ((brand IS NULL) = (brand_key IS NULL)),
    CHECK (restored_at IS NULL OR restored_at >= stopped_at),
    CHECK (restored_by IS NULL OR restored_at IS NOT NULL)
)""",
    """
CREATE UNIQUE INDEX IF NOT EXISTS purchase_stops_product_standing
    ON app.purchase_stops (product_id)
    WHERE restored_at IS NULL AND product_id IS NOT NULL""",
    """
CREATE UNIQUE INDEX IF NOT EXISTS purchase_stops_brand_standing
    ON app.purchase_stops (brand_key)
    WHERE restored_at IS NULL AND brand_key IS NOT NULL""",
    """
COMMENT ON TABLE app.purchase_stops IS
  'Goods the shop no longer buys, marked on /inventory''s «Дозаказ» (revision 0045): a product, or a whole brand by brand_key (the brand casefolded and stripped, in Python). Standing while restored_at is NULL; restoring sets it, and a row is never deleted. A standing mark takes the good out of the assortment matrices and out of «Дозаказ»''s order. One writer, core.purchase_stops.'""",
    f"""
-- The owner's decisions of 2026-12-07, only into an empty table.
INSERT INTO app.purchase_stops (product_id, brand, brand_key, note)
SELECT product_id, brand, brand_key, note
FROM (VALUES
    {", ".join(f"({p}, NULL::text, NULL::text, 'The Hemp Seed line is no longer bought (the owner, 2026-12-07)')"
               for p in HEMP_SEED_LINE)},
    ({BAKUCHINOL_EYE_CREAM_20_20}, NULL, NULL, 'No longer bought (the owner, 2026-12-07)'),
    (NULL, '{ORGAHUE}', '{ORGAHUE.strip().casefold()}', 'The brand is no longer bought (the owner, 2026-12-07)')
) AS decided (product_id, brand, brand_key, note)
WHERE NOT EXISTS (SELECT 1 FROM app.purchase_stops)""",
)

# What `upgrade()` creates: the relation the downgrade keeps.
TABLES = ("app.purchase_stops",)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    """Nothing: Alembic moves the stamp to 0044 and the table stays.

    The marks are people's decisions, which no upgrade can give back. The
    module docstring has the rest.
    """
