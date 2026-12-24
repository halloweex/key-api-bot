-- ks_rust_worker in ClickHouse: the core's worker's own login there (the Rust
-- plan, revision 4, К1; docker-compose.yml's `rust-worker`).
--
-- Production has it, with these grants since К1's switch (2026-12-02): on the
-- owner's yes, and not by this project alone. ks-clickhouse is the platform's
-- container, and its users are the server's configuration (the databases
-- bronze, silver, gold and history inside it are ours). CI and
-- rust/harness/k1-ch-sync.sh run this file on their throwaway ClickHouse, so
-- the worker ships as this user there, and a grant it lacks fails there.
--
-- The password is .env's KS_RUST_WORKER_CH_PASSWORD, written here only as its
-- SHA-256, by a login that may manage users:
--
--   hash=$(printf %s "$KS_RUST_WORKER_CH_PASSWORD" | sha256sum | cut -d' ' -f1)
--   sed "s/@PASSWORD_SHA256@/$hash/" deploy/rust/ks_rust_worker_clickhouse.sql \
--     | docker exec -i ks-clickhouse clickhouse-client --multiquery \
--         --user <a login that may manage users> --ask-password
--
-- Re-running it changes nothing but the password. The archive's database is
-- `history`; a host that sets KS_CH_HISTORY_DB names its own here.
--
-- THE COPY, AND NOTHING ELSE
--
-- Five tables, each by name: Silver and Gold, their staging tables, and the
-- archive of order versions. The worker is their only writer: Python's ship
-- went with К1's last step. A ship sends CREATE TABLE IF NOT EXISTS, TRUNCATE,
-- INSERT, SELECT, and EXCHANGE TABLES, which swaps the two tables' names and
-- so takes DROP TABLE as well; the archive is appended, so it is never
-- truncated or dropped. CREATE DATABASE IF NOT EXISTS is refused and
-- tolerated, as it is for ks_app. tests/integration/test_rust_k1_ch_sync.py
-- ships as this user, whole and with these grants alone.

CREATE USER IF NOT EXISTS ks_rust_worker IDENTIFIED WITH sha256_hash BY '@PASSWORD_SHA256@';
ALTER USER ks_rust_worker IDENTIFIED WITH sha256_hash BY '@PASSWORD_SHA256@';

GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, TRUNCATE ON silver.orders TO ks_rust_worker;
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, TRUNCATE ON silver.orders_staging TO ks_rust_worker;
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, TRUNCATE ON gold.daily_revenue TO ks_rust_worker;
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, TRUNCATE ON gold.daily_revenue_staging TO ks_rust_worker;
GRANT SELECT, INSERT, CREATE TABLE ON history.order_versions TO ks_rust_worker;
