-- A login of its own for one of our own projects that reads this database
-- directly: `ks_tgbot_read` for the shop's bot (ks-tg-bot, on our default
-- network), `ks_shop_read` for the shop's repository (koreanstory-shopify,
-- from the owner's Mac over SSH). The owner's decision of 2026-12-21: our own
-- projects read everything, third-party applications get the API.
-- CLAUDE.md, "Our own projects read Postgres directly", is the account.
--
-- Nothing runs this file on its own: no migration, no initdb script, no
-- deploy step. CI runs it on its throwaway Postgres (.github/workflows/ci.yml)
-- and tests/integration/test_project_reader_role_pg.py reads as that role.
--
-- On the host, by hand, as the superuser, once per project, with the password
-- .env holds under that project's name and never typed here. It travels as an
-- environment variable named on the command line, so it is in no argv and no
-- output:
--
--   KS_READER_PASSWORD="$(sed -n 's/^KS_TGBOT_READ_PASSWORD=//p' .env)" \
--     docker compose exec -T -e KS_READER_PASSWORD postgres psql -U postgres \
--     -d ks -v ON_ERROR_STOP=1 -v reader=ks_tgbot_read -f - \
--     < deploy/ks_project_reader.sql
--
-- `-v password=...` still wins where it is given: CI passes a throwaway one.
-- No reader, a name outside `ks_<project>_read`, or no password, and the
-- script stops before it changes anything. Re-running it changes nothing but
-- the password.
--
-- WHAT IT HOLDS, AND WHY THAT AND NOTHING ELSE
--
-- * Membership in `ks_readonly`, nothing granted by name. That role reads
--   every table in bronze, silver, gold, meta and app, and every table a
--   migration adds later (the default privileges in postgres/initdb), so a
--   reader never sees an older and older subset of the warehouse. That is
--   "everything", the customers' phone numbers and the bank statement among
--   it: these are our own projects, and the owner chose it.
--   `SET FALSE` on the membership: the login reads with ks_readonly's rights
--   and never becomes it, so pg_stat_activity always names the project.
-- * Writes nothing: SELECT is all ks_readonly holds, no TEMPORARY (a temp
--   table is a write), and read-only transactions by default on top.
-- * Limits on every session, whatever the client sets. Three connections. A
--   statement past 30 s is stopped: long enough for an aggregate over every
--   order line, short enough that a forgotten query cannot hold a migration's
--   lock queue (and every dashboard read behind it) for minutes. A lock not
--   had within a second gives up rather than queue behind DDL. A transaction
--   left open is closed after a minute, so no reader holds back vacuum.
--
-- To take a project's access away: `ALTER ROLE <reader> NOLOGIN;` and
-- `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename =
-- '<reader>';`. Running this file again gives it back.

\set ON_ERROR_STOP on

\if :{?reader}
\else
    \set reader ''
\endif
SELECT :'reader' ~ '^ks_[a-z]+_read$' AS reader_ok \gset
\if :reader_ok
\else
    DO $$ BEGIN RAISE EXCEPTION 'no reader: pass -v reader=ks_<project>_read'; END $$;
\endif

\if :{?password}
\else
    \set password ''
    \getenv password KS_READER_PASSWORD
\endif
SELECT :'password' <> '' AS password_given \gset
\if :password_given
\else
    DO $$ BEGIN RAISE EXCEPTION 'no password: export KS_READER_PASSWORD, or pass -v password=...'; END $$;
\endif

SELECT NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'reader') AS reader_missing \gset
\if :reader_missing
    CREATE ROLE :"reader" LOGIN;
\endif

ALTER ROLE :"reader" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT
    NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 3 PASSWORD :'password';

ALTER ROLE :"reader" SET statement_timeout = '30s';
ALTER ROLE :"reader" SET lock_timeout = '1s';
ALTER ROLE :"reader" SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE :"reader" SET default_transaction_read_only = on;

GRANT CONNECT ON DATABASE ks TO :"reader";

GRANT ks_readonly TO :"reader" WITH INHERIT TRUE, SET FALSE;
