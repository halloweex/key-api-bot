//! К2 step 3 (the plan, revision 4): the journal of what Python's writers
//! were handed (`meta.k2_journal`, `core/k2_journal.py`), replayed into the
//! shadow beside each landing table, in the journal's order.
//!
//! A batch is read back as its payloads' JSON texts, joined in the order the
//! batch names them, and shipped exactly as `ks-worker <landing> --payloads`
//! ships a file ([`Landing::ship_text`]): the same parse, the same refusals,
//! the same shadow and state row. Its answer is stamped on its row with
//! `replayed_at`, the two columns the worker may update there (revision
//! 0041). A batch is replayed once. One replayed twice — its stamp lost
//! after its ship — writes what is already there: each landing writes the
//! state its payloads describe.
//!
//! Nothing is replayed before the seed ([`SEED_KEY`] in
//! `meta.chain_watermarks`, written by `python -m core.rust_k2_shadow seed`):
//! the shadows start as a copy of the live tables, and the seed stamps every
//! batch journalled before it. A batch one of whose payloads is gone is
//! stamped with an error and not shipped.
//!
//! The long-running worker replays every [`PERIOD`] while `KS_WORKER_SHADOW`
//! lists [`NAME`], under the lease `k2:shadow` (К0), which the seed and the
//! night's judge take to keep the replay still while they read.

use std::time::Duration;

use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::landing::{Landing, orders};

/// What `KS_WORKER_SHADOW` lists to replay, and the job the lease names.
pub const NAME: &str = "k2";
/// The seed's record in `meta.chain_watermarks`.
pub const SEED_KEY: &str = "rust_shadow:k2:seed";
pub const PERIOD: Duration = Duration::from_secs(60);
/// Batches read per round trip: an orders batch of the 05:15 refresh is
/// ~1 400 orders, a few megabytes of text.
const CHUNK: u64 = 5;

const SEED_SQL: &str = "SELECT value FROM meta.chain_watermarks WHERE key = $1";

const PENDING_SQL: &str = "SELECT j.id, j.landing, j.force_update, j.skip_products, \
     cardinality(j.payloads)::bigint AS listed, \
     (SELECT count(*) FROM unnest(j.payloads) AS h(sha256) \
        JOIN meta.k2_payloads p ON p.sha256 = h.sha256) AS found, \
     (SELECT string_agg(p.body, ',' ORDER BY h.ord) \
        FROM unnest(j.payloads) WITH ORDINALITY AS h(sha256, ord) \
        JOIN meta.k2_payloads p ON p.sha256 = h.sha256) AS bodies \
     FROM meta.k2_journal j WHERE j.replayed_at IS NULL AND NOT j.live \
     ORDER BY j.id LIMIT $1";

const STAMP_SQL: &str = "UPDATE meta.k2_journal SET replayed_at = now(), answer = $2::jsonb \
     WHERE id = $1 AND replayed_at IS NULL";

/// What one pass replayed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Replayed {
    pub batches: u64,
    /// Of them, how many the landing refused or failed.
    pub refused: u64,
    pub last_id: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// No seed: nothing is replayed onto shadows nobody copied.
    Unseeded,
    Replayed(Replayed),
}

impl Outcome {
    pub fn answer(&self) -> Value {
        match self {
            Outcome::Unseeded => json!({ "skipped": true, "reason": "unseeded" }),
            Outcome::Replayed(done) => json!({
                "replayed": done.batches,
                "refused": done.refused,
                "last_id": done.last_id,
            }),
        }
    }
}

/// The landing a journal row names, with the orders' two flags.
pub fn landing_of(command: &str, force_update: bool, skip_products: bool) -> Option<Landing> {
    match Landing::from_command(command)? {
        Landing::Orders(_) => Some(Landing::Orders(orders::Mode {
            force_update,
            skip_products,
        })),
        other => Some(other),
    }
}

/// The batch as a file would hold it: its payloads' texts as a JSON list.
pub fn batch_text(bodies: Option<&str>) -> String {
    format!("[{}]", bodies.unwrap_or(""))
}

/// Replay what waits, up to `limit` batches, in the journal's order.
pub async fn replay(pool: &PgPool, timeout: Duration, limit: u64) -> Result<Outcome, sqlx::Error> {
    let seeded: Option<String> = sqlx::query_scalar(SEED_SQL)
        .bind(SEED_KEY)
        .fetch_optional(pool)
        .await?;
    if seeded.is_none() {
        return Ok(Outcome::Unseeded);
    }
    let mut done = Replayed::default();
    while done.batches < limit {
        let take = CHUNK.min(limit - done.batches);
        let rows = sqlx::query(PENDING_SQL)
            .bind(i64::try_from(take).unwrap_or(1))
            .fetch_all(pool)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let id: i64 = row.try_get("id")?;
            let command: String = row.try_get("landing")?;
            let force_update: bool = row.try_get("force_update")?;
            let skip_products: bool = row.try_get("skip_products")?;
            let listed: i64 = row.try_get("listed")?;
            let found: i64 = row.try_get("found")?;
            let bodies: Option<String> = row.try_get("bodies")?;
            let answer = match landing_of(&command, force_update, skip_products) {
                None => json!({ "error": format!("not a К2 landing: {command}") }),
                Some(landing) if found != listed => json!({
                    landing.error_key(): format!(
                        "{} of the batch's {listed} payloads are not in meta.k2_payloads",
                        listed - found
                    )
                }),
                Some(landing) => {
                    let text = batch_text(bodies.as_deref());
                    landing.ship_text(pool, timeout, text.as_bytes()).await
                }
            };
            if answer
                .as_object()
                .is_some_and(|fields| fields.keys().any(|key| key.ends_with("error")))
            {
                done.refused += 1;
            }
            sqlx::query(STAMP_SQL)
                .bind(id)
                .bind(answer.to_string())
                .execute(pool)
                .await?;
            done.batches += 1;
            done.last_id = Some(id);
        }
    }
    Ok(Outcome::Replayed(done))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_names_its_landing_and_the_orders_their_flags() {
        assert_eq!(landing_of("stocks", true, true), Some(Landing::Stocks));
        assert_eq!(
            landing_of("orders", true, false),
            Some(Landing::Orders(orders::Mode {
                force_update: true,
                skip_products: false,
            }))
        );
        assert_eq!(
            landing_of("expense-types", false, false),
            Some(Landing::ExpenseTypes)
        );
        assert_eq!(landing_of("expense_types", false, false), None);
        for command in [
            "buyers",
            "categories",
            "expense-types",
            "managers",
            "offers",
            "orders",
            "products",
            "stocks",
        ] {
            let landing = landing_of(command, false, false).expect(command);
            assert_eq!(landing.command(), command);
        }
    }

    #[test]
    fn a_batch_is_its_bodies_as_a_list_and_none_is_empty() {
        assert_eq!(batch_text(None), "[]");
        assert_eq!(batch_text(Some(r#"{"id": 1}"#)), r#"[{"id": 1}]"#);
        assert_eq!(
            batch_text(Some(r#"{"id": 1},{"id": 2}"#)),
            r#"[{"id": 1},{"id": 2}]"#
        );
    }

    #[test]
    fn an_answer_says_what_a_pass_did() {
        assert_eq!(Outcome::Unseeded.answer()["reason"], "unseeded");
        let done = Outcome::Replayed(Replayed {
            batches: 3,
            refused: 1,
            last_id: Some(9),
        });
        assert_eq!(
            done.answer(),
            json!({ "replayed": 3, "refused": 1, "last_id": 9 })
        );
    }
}
