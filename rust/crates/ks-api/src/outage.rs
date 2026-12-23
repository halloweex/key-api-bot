//! Why this service could not answer a request, when it could not. Nobody
//! stands behind it: nginx passes on whatever it says
//! (`nginx/rust/proxy.conf`), so every failure is answered here.
//!
//! The answer is the app's for the same state. A read of the trend's data
//! that failed is the 503 naming its surface (`core/read_fallback.refuse` and
//! its handler in `web/main.py`): the page says the server is warming up and
//! asks again by itself. The session's three reads fail in three ways in the
//! app, and a statement of theirs that failed fails the same way here
//! (`access::session`, `access::gate`).
//!
//! What only this service can run into — its own role's time limits, its own
//! pool, a schema older than its build — is that 503 too, and never the 401
//! the app answers for a user list it could not read. The page asks again
//! after a 503 and not after a 401, and "Authentication required" is the
//! wrong thing to tell somebody who is signed in.
//!
//! The reason is for the log, for `/readyz` and for `/stats`, which the bot's
//! canary reads (`bot/canary.py`). No answer to a person names it.

/// Why a read this request needed returned nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// The schema is older than this build, or at a revision it cannot place
    /// (`crate::schema`).
    Revision,
    /// Postgres did not take the connection, or did not answer the revision
    /// check, the first thing every read asks.
    Database,
    /// No connection within the pool's wait. A Postgres that is down looks
    /// like this too: a refused connection is tried again until the wait ends.
    Pool,
    /// A statement the session needs failed.
    Session,
    /// A statement on the trend's data failed.
    Read,
    /// A limit on time: the role's own `statement_timeout` or `lock_timeout`
    /// (`deploy/rust/ks_rust_api.sql`), or `KS_PG_TIMEOUT` here.
    Timeout,
}

impl Reason {
    pub const ALL: [Reason; 6] = [
        Reason::Revision,
        Reason::Database,
        Reason::Pool,
        Reason::Session,
        Reason::Read,
        Reason::Timeout,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Reason::Revision => "revision",
            Reason::Database => "database",
            Reason::Pool => "pool",
            Reason::Session => "session",
            Reason::Read => "read",
            Reason::Timeout => "timeout",
        }
    }
}

/// A read that returned nothing: why, and the driver's words for the log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadError {
    pub reason: Reason,
    pub message: String,
}

impl ReadError {
    pub fn new(reason: Reason, message: impl Into<String>) -> Self {
        Self {
            reason,
            message: message.into(),
        }
    }

    /// The driver's error: the pool's wait and the role's own limits by their
    /// names, anything else `otherwise`.
    pub fn of(error: &sqlx::Error, otherwise: Reason) -> Self {
        let reason = match error {
            sqlx::Error::PoolTimedOut => Reason::Pool,
            sqlx::Error::Database(e) if stopped_by_own_limit(e.code().as_deref()) => {
                Reason::Timeout
            }
            _ => otherwise,
        };
        Self::new(reason, error.to_string())
    }
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.reason.as_str(), self.message)
    }
}

/// `statement_timeout` cancels a statement with SQLSTATE 57014, and
/// `lock_timeout` gives up waiting for a lock with 55P03 — behind a
/// migration's DDL, say. The app's role has neither limit, so this is this
/// service's failure and not the data's.
fn stopped_by_own_limit(sqlstate: Option<&str>) -> bool {
    matches!(sqlstate, Some("57014" | "55P03"))
}

#[cfg(test)]
mod tests {
    use super::{ReadError, Reason, stopped_by_own_limit};

    #[test]
    fn a_pool_with_nothing_to_give_is_never_the_statements_fault() {
        let error = ReadError::of(&sqlx::Error::PoolTimedOut, Reason::Session);
        assert_eq!(error.reason, Reason::Pool);
        let error = ReadError::of(&sqlx::Error::RowNotFound, Reason::Session);
        assert_eq!(error.reason, Reason::Session);
        let error = ReadError::of(&sqlx::Error::RowNotFound, Reason::Read);
        assert_eq!(error.reason, Reason::Read);
    }

    #[test]
    fn the_roles_own_limits_are_told_from_a_statement_that_failed() {
        assert!(stopped_by_own_limit(Some("57014")));
        assert!(stopped_by_own_limit(Some("55P03")));
        // undefined_table, insufficient_privilege: the statement's own.
        assert!(!stopped_by_own_limit(Some("42P01")));
        assert!(!stopped_by_own_limit(Some("42501")));
        assert!(!stopped_by_own_limit(None));
    }

    #[test]
    fn every_reason_has_a_name_of_its_own() {
        let names: std::collections::BTreeSet<_> = Reason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(names.len(), Reason::ALL.len());
    }
}
