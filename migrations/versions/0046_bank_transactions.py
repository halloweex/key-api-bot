"""The bank statement KeyCRM holds: `bronze.bank_transactions`.

Revision ID: 0046_bank_transactions
Revises: 0045_purchase_stops
Created: 2026-12-08

WHY

The owner asked on 2026-12-08 whether the business's costs can be pulled from
KeyCRM, beyond what an order carries. KeyCRM's API has no method for the
general expenses, the payment journal, the supplier receipts or the
write-offs. It does serve `GET /payments/external-transactions`: the
statements of the bank accounts connected to KeyCRM, every operation both
ways, from 2023-12-01 on. Read on production that day, the outgoing ones
were payments to suppliers, for
advertising, to Nova Poshta, taxes, salaries, the bank's commission, cash
withdrawals and transfers to cards. The owner chose to keep them here and to
sort them into expense articles («Да, делай»).

WHAT IT CREATES

`bronze.bank_transactions`, one row per operation, as KeyCRM serves it:

- `id`, KeyCRM's own; `uuid` and `source_uuid`, the bank's identifiers;
- `gateway_id`, the bank account (KeyCRM's payment service) it came from;
- `amount`, signed: below zero is money that left the account;
- `currency`, `description` (the payment's purpose, the counterparty's name
  in it), `transaction_date`;
- `is_archived`, KeyCRM's own mark, kept and not interpreted;
- `payments_data` and `payload`, as served, in JSONB;
- `created_at` and `updated_at`, KeyCRM's, in UTC: `created_at` is when the
  operation reached KeyCRM, and the import reads by it;
- `fetched_at`, when the import last read the row.

No article here. Which expense an operation is, is a person's rule over the
description (the next revision), and a rule changed later must not need this
table rewritten.

WHY `bronze`

KeyCRM serves the whole history and answers any past month again, so a lost
row is re-fetched by the next run. That is `bronze`, the landing of an
external source, as `bronze.nbu_rates` is (revision 0043).

ONE WRITER

`core/bank_statement.py`, inside the hourly job `bank_statement_sync`. No
route writes it. No DuckDB table ever preceded it, so it is no write chain's
(`core/write_chains.py`); `tests/unit/test_bank_statement_revision.py` walks
the repository for its one writer.

WHO READS IT

The descriptions carry people's names: customers who paid by card, the
staff a salary went to. `ks_readonly` reads it as it reads the rest of
`bronze` (and `bronze.buyers`, which holds more). What reaches a page is the
next revision's, admins only.

BOUND

Under 15 000 operations a year, as measured in December 2026, at about
400 bytes a row with its JSON and the key: under 6 MB a year. Kept on
purpose, and that arithmetic is the bound. A row is deleted only when KeyCRM,
asked for a whole month again, answers completely and no longer lists it
(`core/bank_statement.py`, `write_page`'s prune).

THE DOWNGRADE KEEPS THE TABLE

As 0043 and 0045 keep theirs. `alembic downgrade 0045_purchase_stops` moves
the stamp and executes nothing. An image at 0045 never names the table, and
the next `upgrade head` is a no-op, every statement here being IF NOT EXISTS.

NO GRANTS

`postgres/initdb/10-roles-and-schemas.sql` sets default privileges for
`ks_app` in `bronze`, and migrations run as `ks_app`, so `ks_readonly` reads
the table as it reads the rest of the schema.

LOCKS

A new relation only. Nothing waits on this revision except DDL on its name.
"""
from alembic import op

revision = "0046_bank_transactions"
down_revision = "0045_purchase_stops"
branch_labels = None
depends_on = None

STATEMENTS = (
    """
-- One row per operation of a bank account connected to KeyCRM, as KeyCRM serves it.
CREATE TABLE IF NOT EXISTS bronze.bank_transactions (
    id                INTEGER        PRIMARY KEY CHECK (id > 0),
    uuid              TEXT           CHECK (char_length(uuid) <= 200),
    source_uuid       TEXT           CHECK (char_length(source_uuid) <= 200),
    gateway_id        INTEGER        NOT NULL,
    amount            NUMERIC(14,2)  NOT NULL,
    currency          TEXT           NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    description       TEXT,
    transaction_date  TIMESTAMPTZ    NOT NULL,
    is_archived       BOOLEAN        NOT NULL DEFAULT false,
    payments_data     JSONB,
    payload           JSONB,
    created_at        TIMESTAMPTZ    NOT NULL,
    updated_at        TIMESTAMPTZ,
    fetched_at        TIMESTAMPTZ    NOT NULL DEFAULT now()
)""",
    """
COMMENT ON TABLE bronze.bank_transactions IS
  'The statements of the bank accounts connected to KeyCRM, every operation both ways, as GET /payments/external-transactions serves them (revision 0046). amount is signed: below zero left the account. description is the payment''s purpose and names people. Re-fetchable from KeyCRM a month at a time. One writer, core.bank_statement.'""",
    """
COMMENT ON COLUMN bronze.bank_transactions.created_at IS
  'When the operation reached KeyCRM, in UTC, as KeyCRM dates it. The import asks KeyCRM by this date, a calendar month (UTC) at a time.'""",
    """
COMMENT ON COLUMN bronze.bank_transactions.gateway_id IS
  'The bank account the operation belongs to: KeyCRM''s payment service id.'""",
    """
-- The reads go by the day of the operation; the import counts by the month it reached KeyCRM.
CREATE INDEX IF NOT EXISTS bank_transactions_date ON bronze.bank_transactions (transaction_date)""",
    """
CREATE INDEX IF NOT EXISTS bank_transactions_created ON bronze.bank_transactions (created_at)""",
)

# What `upgrade()` creates: the relation the downgrade keeps.
TABLES = ("bronze.bank_transactions",)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    """Nothing: Alembic moves the stamp to 0045 and the table stays.

    The module docstring has the reason: an image at 0045 never names it, and
    the next upgrade is a no-op.
    """
