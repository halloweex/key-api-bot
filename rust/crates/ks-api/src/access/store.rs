//! The three things access reads, in the stores production keeps them in:
//! `KS_USER_STORE=postgres` and `KS_BOT_STORE=postgres`, which the service
//! requires at start.
//!
//! The dashboard's user list and the role matrix are read the way
//! `core/pg_dashboard_users.py` reads them: the schema revision first. The
//! bot's list is read the way `bot/store_postgres.py` reads it — no revision
//! check, the bot store checks it once at `initialise()`.
//!
//! A statement here that failed is `Reason::Session`, and what the app makes
//! of it — a 401 for the user list, a 500 for the bot's, the code's own
//! matrix for an unread one — is `session`'s and `gate`'s to say. Any other
//! reason is one the app does not share (`crate::outage`).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;

use super::permissions::{Actions, StoredPermission};
use crate::outage::{ReadError, Reason};
use crate::pgread;
use crate::schema::{Schema, Standing};

/// The columns of `app.dashboard_users` a session needs.
#[derive(Clone, Debug)]
pub struct UserRow {
    pub role: String,
    pub status: String,
    pub allowed_features: Option<String>,
}

pub trait AccessStore: Sync {
    /// `store.get_user(user_id)`.
    fn dashboard_user(
        &self,
        user_id: i64,
    ) -> impl Future<Output = Result<Option<UserRow>, ReadError>> + Send;

    /// `get_bot_store().access.status(user_id)`: no row, or the row's status.
    fn bot_status(
        &self,
        user_id: i64,
    ) -> impl Future<Output = Result<Option<Option<String>>, ReadError>> + Send;

    /// `store.get_role_permissions(role)`.
    fn role_permissions(
        &self,
        role: &str,
    ) -> impl Future<Output = Result<Vec<StoredPermission>, ReadError>> + Send;
}

pub struct PgAccess {
    pool: PgPool,
    timeout: Duration,
    schema: Arc<Schema>,
}

impl PgAccess {
    pub fn new(pool: PgPool, timeout: Duration, schema: Arc<Schema>) -> Self {
        Self {
            pool,
            timeout,
            schema,
        }
    }

    /// Whether this service can answer anybody: Postgres answers its role,
    /// and the schema is at a revision this build serves. `/readyz` — the
    /// container's healthcheck, and the bot's canary — asks exactly this.
    pub async fn ready(&self) -> Result<Standing, ReadError> {
        let mut conn = pgread::acquire(&self.pool, self.timeout).await?;
        pgread::standing(&mut conn, &self.schema, self.timeout).await
    }
}

impl AccessStore for PgAccess {
    async fn dashboard_user(&self, user_id: i64) -> Result<Option<UserRow>, ReadError> {
        let mut conn = pgread::connection(&self.pool, &self.schema, self.timeout).await?;
        let row: Option<(String, String, Option<String>)> = pgread::within(
            self.timeout,
            Reason::Session,
            sqlx::query_as(
                "SELECT role, status, allowed_features FROM app.dashboard_users WHERE user_id = $1",
            )
            .bind(user_id)
            .fetch_optional(&mut *conn),
        )
        .await?;
        Ok(row.map(|(role, status, allowed_features)| UserRow {
            role,
            status,
            allowed_features,
        }))
    }

    async fn bot_status(&self, user_id: i64) -> Result<Option<Option<String>>, ReadError> {
        let mut conn = pgread::acquire(&self.pool, self.timeout).await?;
        let row: Option<(Option<String>,)> = pgread::within(
            self.timeout,
            Reason::Session,
            sqlx::query_as("SELECT status FROM app.authorized_users WHERE user_id = $1")
                .bind(user_id)
                .fetch_optional(&mut *conn),
        )
        .await?;
        Ok(row.map(|(status,)| status))
    }

    async fn role_permissions(&self, role: &str) -> Result<Vec<StoredPermission>, ReadError> {
        let mut conn = pgread::connection(&self.pool, &self.schema, self.timeout).await?;
        let rows: Vec<(String, bool, bool, bool)> = pgread::within(
            self.timeout,
            Reason::Session,
            sqlx::query_as(
                "SELECT feature, can_view, can_edit, can_delete \
                 FROM app.role_permissions WHERE role = $1",
            )
            .bind(role)
            .fetch_all(&mut *conn),
        )
        .await?;
        Ok(rows
            .into_iter()
            .map(|(feature, view, edit, delete)| StoredPermission {
                feature,
                actions: Actions { view, edit, delete },
            })
            .collect())
    }
}
