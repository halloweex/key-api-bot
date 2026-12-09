"""KeyCRM's payment journal, the entries no order carries: `bronze.finance_payments`.

Revision ID: 0047_finance_payments
Revises: 0046_bank_transactions
Created: 2026-12-08

WHY

The owner asked on 2026-12-08 for the business's costs beyond what an order
carries, general expenses first of all. KeyCRM's public API has none: its
support named the feature request (FR-2169) the same day, with no date. Its
web cabinet keeps them in the payment journal, `GET /finance/payments`, which
answers an employee's session only. The owner chose to read it through a
KeyCRM user of their own with view rights only (`core/keycrm_cabinet.py`).
Read as that user that evening, the journal held its general entries
(`global`: rent, salaries, taxes, advertising, each under an expense type),
a sales channel's own expenses (`source`), balance adjustments and transfers
between accounts, beside the order payments and order expenses.

WHAT IT CREATES

`bronze.finance_payments`, one row per journal entry of the four kinds no
order carries, as the cabinet serves it:

- `id`, KeyCRM's own; `kind`, the cabinet's filter it was listed under:
  `global`, `source`, `balance_adjustment` or `transfer`;
- `is_expense`, KeyCRM's own mark; `expense_type_id`, the expense type
  (`bronze.expense_types` lands their names from the public API);
- `amount` in `source_currency`, as entered, and `actual_amount` in
  `actual_currency`, as KeyCRM converted it;
- `status` (`paid`, `not_paid`, `canceled` as read), kept and not
  interpreted;
- `description`, the entry's text, which can name people;
- `payment_date`, when the money moved as entered, and `created_at` and
  `updated_at`, KeyCRM's, all in UTC;
- `user_id`, who entered it, without the name;
- `bill_id`, `destination_type`, `destination_id`, `gateway_id` and
  `gateway_transaction_id` (the bank operation it settles: an id of
  `bronze.bank_transactions`), as served;
- `payload`, the row as served without the objects it embeds (the user, the
  account, the gateway, the related entries);
- `fetched_at`, when the import last read the row.

Not the order payments and the order expenses. They belong to orders; the
order expenses land through the public API (`bronze.expenses`), and an order
payment embeds the whole order with the client's phone.

WHY `bronze`

KeyCRM keeps the journal and serves all of it again, so a lost row is read by
the next run. That is `bronze`, the landing of an external source, as
`bronze.bank_transactions` is (revision 0046).

ONE WRITER

`core/finance_journal.py`, inside the nightly job `finance_journal_sync`. No
route writes it. No DuckDB table ever preceded it, so it is no write chain's
(`core/write_chains.py`); `tests/unit/test_finance_journal_revision.py` walks
the repository for its one writer.

WHO READS IT

The descriptions name people: the staff a salary went to. `ks_readonly`
reads it as it reads the rest of `bronze`. What reaches a page is a later
change's, admins only.

BOUND

Under 2 000 entries a year, as measured in December 2026 (about 5 400 in
three years), at under 1 KB a row with its JSON and the key: under 2 MB a
year. Kept on purpose, and that arithmetic is the bound. A row is deleted
only when KeyCRM, asked for the whole of its kind again, answers completely
and no longer lists it (`core/finance_journal.py`, `prune`).

THE DOWNGRADE KEEPS THE TABLE

As 0043, 0045 and 0046 keep theirs. `alembic downgrade 0046_bank_transactions`
moves the stamp and executes nothing. An image at 0046 never names the
table, and the next `upgrade head` is a no-op, every statement here being
IF NOT EXISTS.

NO GRANTS

`postgres/initdb/10-roles-and-schemas.sql` sets default privileges for
`ks_app` in `bronze`, and migrations run as `ks_app`, so `ks_readonly` reads
the table as it reads the rest of the schema.

LOCKS

A new relation only. Nothing waits on this revision except DDL on its name.
"""
from alembic import op

revision = "0047_finance_payments"
down_revision = "0046_bank_transactions"
branch_labels = None
depends_on = None

STATEMENTS = (
    """
-- One row per entry of KeyCRM's payment journal that no order carries, as the cabinet serves it.
CREATE TABLE IF NOT EXISTS bronze.finance_payments (
    id                      INTEGER        PRIMARY KEY CHECK (id > 0),
    kind                    TEXT           NOT NULL
                                           CHECK (kind IN ('global', 'source', 'balance_adjustment', 'transfer')),
    is_expense              BOOLEAN        NOT NULL,
    expense_type_id         INTEGER,
    amount                  NUMERIC(14,2)  NOT NULL,
    source_currency         TEXT           NOT NULL CHECK (source_currency ~ '^[A-Z]{3}$'),
    actual_amount           NUMERIC(14,2),
    actual_currency         TEXT           CHECK (actual_currency ~ '^[A-Z]{3}$'),
    status                  TEXT           NOT NULL CHECK (char_length(status) BETWEEN 1 AND 40),
    description             TEXT,
    payment_date            TIMESTAMPTZ    NOT NULL,
    created_at              TIMESTAMPTZ    NOT NULL,
    updated_at              TIMESTAMPTZ,
    user_id                 INTEGER,
    bill_id                 INTEGER,
    destination_type        TEXT           CHECK (char_length(destination_type) <= 100),
    destination_id          INTEGER,
    gateway_id              INTEGER,
    gateway_transaction_id  INTEGER,
    payload                 JSONB          NOT NULL,
    fetched_at              TIMESTAMPTZ    NOT NULL DEFAULT now()
)""",
    """
COMMENT ON TABLE bronze.finance_payments IS
  'KeyCRM''s payment journal, the entries no order carries (general expenses and incomes, a channel''s expenses, balance adjustments, transfers), as the web cabinet''s GET /finance/payments serves them to a view-only robot user (revision 0047). description names people. Re-read whole every night. One writer, core.finance_journal.'""",
    """
COMMENT ON COLUMN bronze.finance_payments.kind IS
  'The cabinet''s filter the entry was listed under (filters[payment_type][]): global, source, balance_adjustment or transfer.'""",
    """
COMMENT ON COLUMN bronze.finance_payments.payment_date IS
  'When the money moved, as the entry says, in UTC. An entry can be back-dated, so the import never reads by it.'""",
    """
-- The reads go by the day the money moved; the import's prune goes by the kind.
CREATE INDEX IF NOT EXISTS finance_payments_date ON bronze.finance_payments (payment_date)""",
    """
CREATE INDEX IF NOT EXISTS finance_payments_kind ON bronze.finance_payments (kind)""",
)

# What `upgrade()` creates: the relation the downgrade keeps.
TABLES = ("bronze.finance_payments",)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    """Nothing: Alembic moves the stamp to 0046 and the table stays.

    The module docstring has the reason: an image at 0046 never names it, and
    the next upgrade is a no-op.
    """
