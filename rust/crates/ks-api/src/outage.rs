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
//! What only this service can run into — its own role's time limits and
//! grants, its own pool, a schema older than its build — is that 503 too, and
//! never the 401 the app answers for a user list it could not read. The page
//! asks again after a 503 and not after a 401, and "Authentication required"
//! is the wrong thing to tell somebody who is signed in.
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
    /// This service's role may not read the table. A migration that drops
    /// and recreates one leaves it so: the app reads as another role and
    /// never notices. The same file, run again, gives the grant back.
    Grants,
}

impl Reason {
    pub const ALL: [Reason; 7] = [
        Reason::Revision,
        Reason::Database,
        Reason::Pool,
        Reason::Session,
        Reason::Read,
        Reason::Timeout,
        Reason::Grants,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Reason::Revision => "revision",
            Reason::Database => "database",
            Reason::Pool => "pool",
            Reason::Session => "session",
            Reason::Read => "read",
            Reason::Timeout => "timeout",
            Reason::Grants => "grants",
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

    /// The driver's error: the pool's wait and what the service's role ran
    /// into by their own names, anything else `otherwise`.
    pub fn of(error: &sqlx::Error, otherwise: Reason) -> Self {
        let reason = match error {
            sqlx::Error::PoolTimedOut => Reason::Pool,
            sqlx::Error::Database(e) => of_the_role(e.code().as_deref()).unwrap_or(otherwise),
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

/// What a SQLSTATE says of the service's role and not of the statement or the
/// data. `statement_timeout` cancels a statement with 57014 and
/// `lock_timeout` gives up waiting for a lock with 55P03 — behind a
/// migration's DDL, say; 42501 is a table or a schema the role may not read.
/// The app's role has neither limit and grants of its own, so in the same
/// state it answers as ever, and none of its answers to a failed read fits.
fn of_the_role(sqlstate: Option<&str>) -> Option<Reason> {
    match sqlstate? {
        "57014" | "55P03" => Some(Reason::Timeout),
        "42501" => Some(Reason::Grants),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{ReadError, Reason, of_the_role};

    /// An error Postgres answers with, of which only the SQLSTATE matters.
    #[derive(Debug)]
    struct Answered(&'static str);

    impl std::fmt::Display for Answered {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "SQLSTATE {}", self.0)
        }
    }

    impl std::error::Error for Answered {}

    impl sqlx::error::DatabaseError for Answered {
        fn message(&self) -> &str {
            self.0
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(self.0.into())
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn reason(sqlstate: &'static str, otherwise: Reason) -> Reason {
        let error = sqlx::Error::Database(Box::new(Answered(sqlstate)));
        ReadError::of(&error, otherwise).reason
    }

    #[test]
    fn a_pool_with_nothing_to_give_is_never_the_statements_fault() {
        let error = ReadError::of(&sqlx::Error::PoolTimedOut, Reason::Session);
        assert_eq!(error.reason, Reason::Pool);
        let error = ReadError::of(&sqlx::Error::RowNotFound, Reason::Session);
        assert_eq!(error.reason, Reason::Session);
        let error = ReadError::of(&sqlx::Error::RowNotFound, Reason::Read);
        assert_eq!(error.reason, Reason::Read);
    }

    /// Whichever read it was: the session's, where the statement's own
    /// failure is a 401, a 500 or the code's matrix, the trend's data, or the
    /// schema's revision.
    #[test]
    fn what_the_role_ran_into_is_told_from_a_statement_that_failed() {
        for otherwise in [Reason::Session, Reason::Read, Reason::Database] {
            assert_eq!(reason("57014", otherwise), Reason::Timeout);
            assert_eq!(reason("55P03", otherwise), Reason::Timeout);
            assert_eq!(reason("42501", otherwise), Reason::Grants);
            // A table or a column that is not there, for any role.
            assert_eq!(reason("42P01", otherwise), otherwise);
            assert_eq!(reason("42703", otherwise), otherwise);
        }
        assert_eq!(of_the_role(None), None);
    }

    #[test]
    fn every_reason_has_a_name_of_its_own() {
        let names: std::collections::BTreeSet<_> = Reason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(names.len(), Reason::ALL.len());
    }
}
