//! The schema's revision, as this build judges it.
//!
//! A deploy migrates the database first, replaces web next, and this service
//! two to four minutes later. For those minutes the database is AHEAD of this
//! build, and the build serves. It only reads, and every statement it sends
//! names its columns, so a column the migration dropped or renamed fails as a
//! 503 and is never read as something else. What that cannot see is a
//! migration that keeps a column's name and changes what it means: the old
//! image answers with the old meaning until it is replaced. Such a migration
//! wants a release of this service that reads both, first.
//!
//! A database BEHIND the build is refused: the build may name a column, or
//! rely on rows, that are not there yet, and a deploy never makes that state —
//! a migration that failed or a downgrade does. Refused too is a revision
//! this cannot place: none at all, one that does not begin with a number, or
//! the build's own number under another name.
//!
//! Before and after are read off the number every Alembic id here begins with
//! (`0051_k2_shadow_drop`); `tests/unit/test_migration_numbers.py` holds the
//! chain to numbers that only grow.

use std::sync::Mutex;
use std::time::Instant;

use serde::Serialize;

pub struct Schema {
    /// `core.pg.REQUIRED_REVISION` of the code the contract was exported from.
    built_for: String,
    number: u32,
    ahead: Mutex<Option<Ahead>>,
}

/// The later revision this process last saw, and since when it has seen one.
struct Ahead {
    revision: String,
    since: Instant,
}

/// A revision this build serves, as `/readyz` publishes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Standing {
    pub built_for: String,
    pub schema: String,
    /// Seconds since this process first saw the database ahead of its build;
    /// `None` at the build's own revision.
    pub ahead_s: Option<u64>,
}

/// The number an Alembic id begins with: `0051_k2_shadow_drop` is 51.
fn number(revision: &str) -> Option<u32> {
    let (digits, _) = revision.split_once('_')?;
    digits
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| digits.parse().ok())?
}

impl Schema {
    pub fn new(built_for: &str) -> Result<Self, String> {
        let number = number(built_for)
            .ok_or_else(|| format!("the contract's revision {built_for:?} carries no number"))?;
        Ok(Self {
            built_for: built_for.to_owned(),
            number,
            ahead: Mutex::new(None),
        })
    }

    /// Whether this build serves a database at `found`; why not, when not.
    /// Each later revision is logged once, when it is first seen.
    pub fn judge(&self, found: Option<&str>) -> Result<Standing, String> {
        let built_for = self.built_for.as_str();
        let Some(found) = found else {
            return Err(format!(
                "the database names no revision, this build needs {built_for:?}"
            ));
        };
        let is_ahead = number(found).is_some_and(|n| n > self.number);
        if found != built_for && !is_ahead {
            return Err(format!(
                "the schema is at {found:?}, this build needs {built_for:?} or a later one"
            ));
        }
        let mut ahead = self.ahead.lock().unwrap_or_else(|e| e.into_inner());
        if is_ahead {
            if ahead.as_ref().is_none_or(|a| a.revision != found) {
                tracing::warn!(
                    built_for,
                    schema = found,
                    "the database is ahead of this build; serving"
                );
            }
            // A second migration does not make the build newer: the first
            // sighting stands.
            let since = ahead.as_ref().map_or_else(Instant::now, |a| a.since);
            *ahead = Some(Ahead {
                revision: found.to_owned(),
                since,
            });
        } else {
            *ahead = None;
        }
        Ok(Standing {
            built_for: built_for.to_owned(),
            schema: found.to_owned(),
            ahead_s: ahead.as_ref().map(|a| a.since.elapsed().as_secs()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Schema, number};

    fn schema() -> Schema {
        Schema::new("0051_k2_shadow_drop").unwrap()
    }

    #[test]
    fn the_builds_own_revision_is_served_and_not_ahead() {
        let standing = schema().judge(Some("0051_k2_shadow_drop")).unwrap();
        assert_eq!(standing.ahead_s, None);
        assert_eq!(standing.schema, standing.built_for);
    }

    #[test]
    fn a_later_revision_is_served_and_says_since_when() {
        for later in ["0052_next", "0060_far", "0100_x", "1000_y"] {
            let standing = schema().judge(Some(later)).unwrap();
            assert_eq!(standing.ahead_s, Some(0), "{later}");
            assert_eq!(standing.schema, later);
            assert_eq!(standing.built_for, "0051_k2_shadow_drop");
        }
    }

    #[test]
    fn an_earlier_revision_or_one_that_cannot_be_placed_is_refused() {
        for (found, why) in [
            (Some("0050_offline_stock"), "an earlier one"),
            (Some("0001_mirror_state"), "the first one"),
            (Some("0051_another"), "the same number under another name"),
            (Some("pilot-elsewhere"), "no number"),
            (Some("9999"), "a number and nothing else"),
            (Some("+99_x"), "a sign, which u32 would parse"),
            (Some("_x"), "an empty number"),
            (Some("99999999999_x"), "a number past u32"),
            (Some(""), "an empty string"),
            (None, "no row"),
        ] {
            let refused = schema().judge(found);
            assert!(refused.is_err(), "{found:?} ({why}): {refused:?}");
        }
    }

    #[test]
    fn a_second_migration_keeps_the_first_sighting_and_the_builds_own_forgets_it() {
        let schema = schema();
        schema.judge(Some("0052_next")).unwrap();
        let first = schema.ahead.lock().unwrap().as_ref().unwrap().since;
        schema.judge(Some("0053_after")).unwrap();
        {
            let ahead = schema.ahead.lock().unwrap();
            let ahead = ahead.as_ref().unwrap();
            assert_eq!(
                (ahead.revision.as_str(), ahead.since),
                ("0053_after", first)
            );
        }
        // A refusal in between changes nothing: it is not a sighting.
        assert!(schema.judge(Some("0050_offline_stock")).is_err());
        assert!(schema.ahead.lock().unwrap().is_some());
        schema.judge(Some("0051_k2_shadow_drop")).unwrap();
        assert!(schema.ahead.lock().unwrap().is_none());
    }

    #[test]
    fn a_contract_without_a_number_stops_the_service_at_start() {
        assert!(Schema::new("k2_shadow_drop").is_err());
        assert_eq!(number("0051_k2_shadow_drop"), Some(51));
    }
}
