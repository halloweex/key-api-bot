//! One read the way a Python tab reader makes it (`core/pg_*_read.fetch`):
//! the schema's revision first, asked before every read as
//! `core.pg.require_revision` asks it — and judged by `crate::schema`, which
//! serves a database ahead of this build where Python refuses any other
//! revision — then the statement with its parameters in order, inside
//! asyncpg's `command_timeout`.

use std::future::Future;
use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::postgres::PgConnection;
use sqlx::{PgPool, Postgres};

use crate::outage::{ReadError, Reason};
use crate::schema::{Schema, Standing};

/// `statement` within `timeout`. A failure is `otherwise`, unless it is the
/// pool's wait, a limit on time or a missing grant (`ReadError::of`).
pub async fn within<T>(
    timeout: Duration,
    otherwise: Reason,
    statement: impl Future<Output = Result<T, sqlx::Error>>,
) -> Result<T, ReadError> {
    match tokio::time::timeout(timeout, statement).await {
        Ok(answer) => answer.map_err(|e| ReadError::of(&e, otherwise)),
        Err(_) => Err(ReadError::new(
            Reason::Timeout,
            format!("no answer within {timeout:?}"),
        )),
    }
}

/// A connection, and nothing asked of the schema: how the bot's store reads.
pub async fn acquire(
    pool: &PgPool,
    timeout: Duration,
) -> Result<PoolConnection<Postgres>, ReadError> {
    within(timeout, Reason::Database, pool.acquire()).await
}

/// The revision the database is at, when this build serves it.
pub async fn standing(
    conn: &mut PgConnection,
    schema: &Schema,
    timeout: Duration,
) -> Result<Standing, ReadError> {
    let found: Option<String> = within(
        timeout,
        Reason::Database,
        sqlx::query_scalar("SELECT version_num FROM meta.alembic_version LIMIT 1")
            .fetch_optional(conn),
    )
    .await?;
    schema
        .judge(found.as_deref())
        .map_err(|why| ReadError::new(Reason::Revision, why))
}

/// A connection for one read, the revision judged on it.
pub async fn connection(
    pool: &PgPool,
    schema: &Schema,
    timeout: Duration,
) -> Result<PoolConnection<Postgres>, ReadError> {
    let mut conn = acquire(pool, timeout).await?;
    standing(&mut conn, schema, timeout).await?;
    Ok(conn)
}
