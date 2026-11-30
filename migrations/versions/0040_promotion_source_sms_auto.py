"""A promotion the server records from an SMS send: `sms_auto` as a source.

Revision ID: 0040_promotion_source_sms_auto
Revises: 0039_promotions
Created: 2026-11-30

WHY

Promotions are usually announced by SMS, and the calendar exists so the
revenue forecast knows them in advance. The owner agreed on 2026-11-30 that
nobody should have to type one in by hand: when a campaign is sent, the server
records a promotion from it, unconfirmed, and the owner confirms its days and
discount with one tap (`core/promo_from_sms.py`). Such a version is written
with `source = 'sms_auto'`, and a promotion is unconfirmed while its current
version says so; confirming it writes a version with `'form_from_sms'`.

WHAT IT CHANGES

The CHECK on `app.promotion_versions.source` — `promotion_versions_source_check`,
the name PostgreSQL gave 0039's column constraint — is dropped and added again
with `'sms_auto'` beside `'form'` and `'form_from_sms'`, and the column gets a
comment that says what each value means. Nothing else: no column, no row.

The API still accepts only `'form'` and `'form_from_sms'` from a request body
(`core.promotions.SOURCES`); `'sms_auto'` is written by the server alone.

THE DOWNGRADE REFUSES WHILE AN 'sms_auto' ROW EXISTS

It puts 0039's CHECK back, which such a row would violate, so it stops first
and says how many there are. The rows are append-only versions of what the
server recorded, and turning them into anything else is a person's decision,
not a migration's. Confirming or cancelling the promotions on /marketing does
not clear them: the earlier versions keep their source. A human who has
decided may rewrite them (`UPDATE app.promotion_versions SET source =
'form_from_sms' WHERE source = 'sms_auto'`, as ks_app) and run the downgrade
again. Without such rows it moves the stamp and restores the old CHECK; an
image at 0039 never writes `'sms_auto'`.

The constraint is dropped before the rows are counted, so the count runs under
the ACCESS EXCLUSIVE lock the DROP takes and no `'sms_auto'` version can land
between the count and the old CHECK. Alembic runs the whole step in one
transaction, so a refusal leaves the database at 0040 with its CHECK intact.

LOCKS

ACCESS EXCLUSIVE on `app.promotion_versions` for the length of the step: a
table of a few hundred rows, validated in milliseconds. Saves of a promotion
and the forecast's read of the calendar wait that long.
"""
from alembic import op

revision = "0040_promotion_source_sms_auto"
down_revision = "0039_promotions"
branch_labels = None
depends_on = None

TABLE = "app.promotion_versions"
CONSTRAINT = "promotion_versions_source_check"

# What the column holds after this revision, and what it held before it.
SOURCES = ("form", "form_from_sms", "sms_auto")
SOURCES_BEFORE = ("form", "form_from_sms")


def _check(sources) -> str:
    listed = ", ".join(f"'{s}'" for s in sources)
    return (f"ALTER TABLE {TABLE} ADD CONSTRAINT {CONSTRAINT} "
            f"CHECK (source IN ({listed}))")


_DROP = f"ALTER TABLE {TABLE} DROP CONSTRAINT IF EXISTS {CONSTRAINT}"

UPGRADE = (
    _DROP,
    _check(SOURCES),
    f"""
COMMENT ON COLUMN {TABLE}.source IS
  'How this version was typed: form, by hand on /marketing; form_from_sms, by a person from an SMS campaign (by hand, or confirming what the server recorded); sms_auto, by the server when a campaign was sent (core.promo_from_sms). A promotion is unconfirmed while its current version is planned and sms_auto.'""",
)

# The refusal runs after the DROP, under its lock: see the module docstring.
REFUSE_WHILE_SMS_AUTO = f"""
DO $$
DECLARE
    held BIGINT;
BEGIN
    SELECT count(*) INTO held FROM {TABLE} WHERE source = 'sms_auto';
    IF held > 0 THEN
        RAISE EXCEPTION
            'refusing to downgrade below 0040_promotion_source_sms_auto: {TABLE} holds % version(s) with source sms_auto, which the CHECK of 0039 refuses',
            held
            USING HINT = 'Decide what they become first (see the revision''s docstring), then run the downgrade again.';
    END IF;
END
$$"""

DOWNGRADE = (
    _DROP,
    REFUSE_WHILE_SMS_AUTO,
    _check(SOURCES_BEFORE),
    f"COMMENT ON COLUMN {TABLE}.source IS NULL",
)


def upgrade() -> None:
    for statement in UPGRADE:
        op.execute(statement)


def downgrade() -> None:
    """0039's CHECK again — refused while any version says `sms_auto`."""
    for statement in DOWNGRADE:
        op.execute(statement)
