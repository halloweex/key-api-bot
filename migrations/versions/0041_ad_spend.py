"""Ad spend imported from Meta: two tables in `app`, one in `bronze`.

Revision ID: 0041_ad_spend
Revises: 0040_promotion_source_sms_auto
Created: 2026-12-02

WHY

The owner wants to know what a new customer costs: ad spend over the people
who bought for the first time. Nothing in this system knew the spend.
`app.manual_expenses`, the /traffic ROAS card's hand-typed input, held zero
rows when last measured, and no code computed an acquisition cost. The owner
chose to import daily spend from Meta's Marketing API (`core/meta_ads.py`,
job `meta_ads_sync` in `core/ad_spend.py`).

WHAT IT CREATES

- `app.ad_accounts`: one row per ad account the import has seen. It holds
  Meta's facts (name, currency, time zone, status) and the import's own
  progress: `synced_from` and `synced_through`, the first and last day a
  completed pull covers, and `backfilled_at`, when the first backfill
  finished.
- `app.ad_spend_daily`: one row per (platform, account, campaign, day) with
  the spend in the account's own currency, its currency code, impressions,
  clicks, the campaign's name, and when Meta last answered for the row.
  `campaign_id IS NULL` is the account's own total for the day. Meta asked
  `level=account` counts archived and deleted campaigns, which a
  `level=campaign` breakdown leaves out. So the total is a row of its own, as
  Gold's roll-up is (`source_id IS NULL`), and never the sum of the campaign
  rows. `UNIQUE NULLS NOT DISTINCT` makes it one row a day.
- `bronze.nbu_rates`: the National Bank of Ukraine's official rate, hryvnias
  per unit, per (currency, day), for the days a non-UAH account spent.
  `rate_date` is the day whose published rate it is. It is earlier than
  `date` only when the NBU published none for that day and the last published
  rate was carried forward.

WHY `app` FOR THE SPEND AND `bronze` FOR THE RATES

`bronze` is the landing of an external source, re-fetchable from it. `app` is
what nothing can rebuild. Meta keeps insights for 37 months (error 3018
refuses an older start), so a month of spend leaves Meta 37 months after it
happened. From then on this table holds the only copy. The import exists to
keep exactly that history: the cost of a newcomer since 2023-12. So the spend
and its accounts are `app`, the same answer `app.ga4_funnel` (revision 0036)
gave for GA4's 14-month horizon. The NBU publishes every rate it ever set and
answers any past date, so a lost rate is re-fetched by the next run: `bronze`.

ONE WRITER EACH

`core/ad_spend.py` writes `app.ad_accounts` and `app.ad_spend_daily`, and
`core/nbu_rates.py` writes `bronze.nbu_rates`. Both run inside the daily job
`meta_ads_sync`. No route writes either. These tables have no DuckDB
predecessor, so none of them is a write chain's (`core/write_chains.py`);
`tests/unit/test_ad_spend_revision.py` walks the repository for one writer
each.

BOUND

Spend: one total row a day per account, plus one row per campaign that
delivered that day. The shop runs one account and fewer than 30 campaigns a
day, so at most 31 rows a day, about 11 300 rows a year, at about 250 bytes
with the key: under 3 MB a year. Rates: at most one row per currency a day
(365 a year, USD alone today). Accounts: one row each. Kept on purpose, and
that arithmetic is the bound. A row is deleted only inside the 7-day re-pull
window, when Meta's answer no longer lists it and is not empty
(`core/ad_spend.py`, `REPULL_DAYS`).

THE DOWNGRADE KEEPS THE TABLES

As 0036 to 0039 do (owner decision D2), and for their reason: spend older
than 37 months cannot be asked of Meta again. `alembic downgrade
0040_promotion_source_sms_auto` moves the stamp and executes nothing. An image
at 0040 neither reads nor writes these tables, and the next `upgrade head` is
a no-op, every statement here being IF NOT EXISTS.

NO GRANTS

`postgres/initdb/30-app.sql` and `10-roles-and-schemas.sql` set default
privileges for `ks_app` in `app` and `bronze`, and migrations run as
`ks_app`, so `ks_readonly` reads the three tables as it reads the rest of
both schemas.

LOCKS

New relations only. Nothing waits on this revision except DDL on their names.
"""
from alembic import op

revision = "0041_ad_spend"
down_revision = "0040_promotion_source_sms_auto"
branch_labels = None
depends_on = None

STATEMENTS = (
    """
-- The ad accounts the import has seen: Meta's facts and the import's progress.
CREATE TABLE IF NOT EXISTS app.ad_accounts (
    platform        TEXT         NOT NULL CHECK (platform IN ('meta')),
    account_id      TEXT         NOT NULL CHECK (account_id ~ '^[0-9]{1,20}$'),
    name            TEXT         CHECK (char_length(name) <= 200),
    currency        TEXT         NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    timezone        TEXT         NOT NULL CHECK (char_length(timezone) BETWEEN 1 AND 64),
    account_status  SMALLINT,
    first_seen_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_seen_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    synced_from     DATE,
    synced_through  DATE,
    backfilled_at   TIMESTAMPTZ,
    PRIMARY KEY (platform, account_id),
    CHECK ((synced_from IS NULL) = (synced_through IS NULL)),
    CHECK (synced_through IS NULL OR synced_through >= synced_from),
    CHECK (backfilled_at IS NULL OR synced_through IS NOT NULL)
)""",
    """
COMMENT ON TABLE app.ad_accounts IS
  'The ad accounts the Meta import has seen (revision 0041): Meta''s facts as of last_seen_at, and the import''s progress. synced_from..synced_through is the span a completed pull covers, in the account''s own time zone; a day inside it with no spend row spent nothing. Never deleted. One writer, core.ad_spend.'""",
    """
-- One row per (platform, account, campaign, day); campaign_id NULL is the account's own total.
CREATE TABLE IF NOT EXISTS app.ad_spend_daily (
    platform       TEXT           NOT NULL,
    account_id     TEXT           NOT NULL,
    campaign_id    TEXT           CHECK (campaign_id ~ '^[0-9]{1,32}$'),
    date           DATE           NOT NULL,
    campaign_name  TEXT           CHECK (char_length(campaign_name) <= 400),
    currency       TEXT           NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    spend          NUMERIC(14,2)  NOT NULL CHECK (spend >= 0),
    impressions    BIGINT         NOT NULL DEFAULT 0 CHECK (impressions >= 0),
    clicks         BIGINT         NOT NULL DEFAULT 0 CHECK (clicks >= 0),
    fetched_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),
    CONSTRAINT ad_spend_daily_key
        UNIQUE NULLS NOT DISTINCT (platform, account_id, campaign_id, date),
    CONSTRAINT ad_spend_daily_account
        FOREIGN KEY (platform, account_id) REFERENCES app.ad_accounts (platform, account_id),
    CHECK (campaign_id IS NOT NULL OR campaign_name IS NULL)
)""",
    """
COMMENT ON TABLE app.ad_spend_daily IS
  'Daily ad spend as the platform reports it, in the account''s currency (revision 0041). campaign_id NULL is the account''s own total for the day, which counts archived and deleted campaigns that the campaign rows leave out: read one grain or the other, never their sum. Rows inside the last 7 days are re-pulled and replaced daily; older rows are history, and past 37 months the only copy. One writer, core.ad_spend.'""",
    """
COMMENT ON COLUMN app.ad_spend_daily.date IS
  'The day in the ad account''s own time zone (app.ad_accounts.timezone), as the platform dates it.'""",
    """
COMMENT ON COLUMN app.ad_spend_daily.fetched_at IS
  'When the platform last answered for this row: every pull that lists it moves it.'""",
    """
-- The NBU's official rate per (currency, day), for the days a non-UAH account spent.
CREATE TABLE IF NOT EXISTS bronze.nbu_rates (
    currency    TEXT           NOT NULL CHECK (currency ~ '^[A-Z]{3}$' AND currency <> 'UAH'),
    date        DATE           NOT NULL,
    rate        NUMERIC(18,6)  NOT NULL CHECK (rate > 0),
    rate_date   DATE           NOT NULL,
    fetched_at  TIMESTAMPTZ    NOT NULL DEFAULT now(),
    PRIMARY KEY (currency, date),
    CHECK (rate_date <= date AND rate_date > date - 15)
)""",
    """
COMMENT ON TABLE bronze.nbu_rates IS
  'The National Bank of Ukraine''s official rate, hryvnias per one unit of currency, for the days a non-UAH ad account spent (revision 0041). rate_date is the day the rate was published for; it is earlier than date only when the NBU published none for date and the last published rate was carried forward. Re-fetchable from the NBU at any time. One writer, core.nbu_rates.'""",
)

# What `upgrade()` creates: the relations the downgrade keeps.
TABLES = ("app.ad_accounts", "app.ad_spend_daily", "bronze.nbu_rates")


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    """Nothing: Alembic moves the stamp to 0040 and the tables stay.

    Spend older than Meta's 37 months cannot be asked for again, so a
    downgrade that dropped these tables would destroy what no upgrade can give
    back. The module docstring has the rest.
    """
