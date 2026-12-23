-- ks_rust_api: the Rust service's own login (rust/README.md; the Rust plan,
-- revision 3, step 2).
--
-- Nothing runs this file on its own: no migration, no initdb script, no
-- deploy step. CI runs it on its throwaway Postgres
-- (.github/workflows/rust-pilot.yml), so the service's harness reads as this
-- role and a grant it lacks fails there.
--
-- By hand, as the superuser, after the migrations — the tables must exist to
-- be granted — with the password .env holds as
-- KS_RUST_API_PASSWORD and never typed here. It travels as an environment
-- variable named on the command line, so it is in no argv and no output
-- (the runbook in PR #383 generates it on the host):
--
--   docker compose exec -T -e KS_RUST_API_PASSWORD postgres psql -U postgres \
--     -d ks -v ON_ERROR_STOP=1 -f - < deploy/rust/ks_rust_api.sql
--
-- `-v password=...` still wins where it is given: CI passes a throwaway one.
-- Neither given, the script stops before it changes anything.
--
-- Re-running it changes nothing but the password.
--
-- WHAT IT HOLDS, AND WHY THAT AND NOTHING ELSE
--
-- * SELECT on the nine tables the pilot reads, by name: the trend's Gold and
--   stored forecast; under a header filter Silver's orders, its order lines
--   (a view, read with its owner's rights) and the category tree; the three
--   tables the session check reads, and the schema stamp every read asks
--   first. `ks_readonly` reads every table in four
--   schemas, the customers' phone numbers among them; a service nobody has
--   reviewed for exposure has no reason to. A table it starts reading
--   is a line here, or its harness fails on a missing grant;
--   tests/unit/test_rust_api_role.py holds this list to the tables its
--   statements name. A migration that drops and recreates one of them loses
--   its grant, and web, which reads as another role, does not notice: until
--   this file is run again, every request that needs the table is a 503
--   counted `grants` in the service's `/stats` (the stored forecast's costs
--   the chart its forecast and no more).
-- * Limits on every session of the role, whatever the client sets. A
--   statement past `statement_timeout`, or a lock not had within
--   `lock_timeout` (behind a migration's DDL, say), is stopped, and that
--   request is a 503 the page asks again after (`outage::of_the_role`),
--   counted `timeout` in `/stats`. Its own pool waits 2.5 s for a connection
--   (`KS_PILOT_POOL_WAIT`), so one slow minute of Postgres is short refusals
--   here and not a pile of requests holding connections others need. The
--   trend's Gold statements take milliseconds. A header filter's Silver
--   statement scans the order lines of its window; one that ran past three
--   seconds is refused too, never answered wrong, and the bot's canary tells
--   (bot/canary.py, `trend_requests_refused`).
-- * Read-only by default, no temp tables, five connections: the pool holds
--   three (`KS_PG_POOL_MAX` in docker-compose.yml), and two spare cover a
--   reconnect while an old connection is still closing.

\set ON_ERROR_STOP on

\if :{?password}
\else
    \set password ''
    \getenv password KS_RUST_API_PASSWORD
\endif
SELECT :'password' <> '' AS password_given \gset
\if :password_given
\else
    DO $$ BEGIN RAISE EXCEPTION 'no password: export KS_RUST_API_PASSWORD, or pass -v password=...'; END $$;
\endif

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ks_rust_api') THEN
        CREATE ROLE ks_rust_api LOGIN;
    END IF;
END
$$;

ALTER ROLE ks_rust_api WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT
    NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 5 PASSWORD :'password';

ALTER ROLE ks_rust_api SET statement_timeout = '3s';
ALTER ROLE ks_rust_api SET lock_timeout = '1s';
ALTER ROLE ks_rust_api SET idle_in_transaction_session_timeout = '10s';
ALTER ROLE ks_rust_api SET default_transaction_read_only = on;

GRANT CONNECT ON DATABASE ks TO ks_rust_api;

GRANT USAGE ON SCHEMA app, bronze, gold, meta, silver TO ks_rust_api;

GRANT SELECT ON
    app.authorized_users,
    app.dashboard_users,
    app.revenue_predictions,
    app.role_permissions,
    bronze.categories,
    gold.daily_revenue,
    meta.alembic_version,
    silver.order_lines,
    silver.orders
TO ks_rust_api;
