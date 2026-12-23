//! К2, the load from KeyCRM (the plan, revision 4): each landing table's
//! parse and write. The worker is the one writer of all eight
//! ([`Landing::ship_live`]): Python hands each batch over and waits
//! (`core/k2_executor.py`), and has no writer of its own since step 5c.
//!
//! PYTHON'S NAMES IN THESE MODULES
//!
//! Each landing was ported from a Python writer and proven against it, and
//! its docs say what it does in that writer's names: `pg_orders_write.
//! upsert_orders_with_expenses`, `pg_buyers_write._refusal`,
//! `landing_rows.product_row` and their like. Those are the modules as they
//! stood when step 5c deleted them. What they did is in two places now: the
//! contracts under `contract/`, frozen from them, for the parse and the
//! statements, and `tests/integration/golden/k2_live.json.gz`, their writes
//! of every batch of the harness (`tests/integration/test_rust_k2_live.py`).

use std::time::Duration;

use serde_json::{Map, Value};
use sqlx::PgPool;

pub mod buyers;
pub mod categories;
pub mod expense_types;
pub mod managers;
pub mod offers;
pub mod orders;
pub mod products;
pub mod stocks;

/// Python's `payload.get(key, default)`: a key present and null is null.
pub(crate) fn got(fields: &Map<String, Value>, key: &str, default: Value) -> Value {
    fields.get(key).cloned().unwrap_or(default)
}

/// Python's truth of a value its `json` produced.
pub(crate) fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(fields) => !fields.is_empty(),
    }
}

/// К2's tables, each by the name a row of the journal gives it
/// (`meta.k2_journal.landing`, revision 0041).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Landing {
    Buyers,
    ExpenseTypes,
    Managers,
    Categories,
    /// The orders, with `upsert_orders_with_expenses`' two flags.
    Orders(orders::Mode),
    Products,
    Offers,
    Stocks,
}

impl Landing {
    /// The landing a journal row names, the orders with the row's two flags.
    pub fn of_row(name: &str, force_update: bool, skip_products: bool) -> Option<Landing> {
        Some(match name {
            "buyers" => Landing::Buyers,
            "expense-types" => Landing::ExpenseTypes,
            "managers" => Landing::Managers,
            "categories" => Landing::Categories,
            "orders" => Landing::Orders(orders::Mode {
                force_update,
                skip_products,
            }),
            "products" => Landing::Products,
            "offers" => Landing::Offers,
            "stocks" => Landing::Stocks,
            _ => return None,
        })
    }

    /// What one payload is, as a refusal names it.
    pub fn kind(self) -> &'static str {
        match self {
            Landing::Buyers => "buyer",
            Landing::ExpenseTypes => "expense-type",
            Landing::Managers => "manager",
            Landing::Categories => "category",
            Landing::Orders(_) => "order",
            Landing::Products => "product",
            Landing::Offers => "offer",
            Landing::Stocks => "stock",
        }
    }

    /// The live write of a batch, with every side effect of Python's writer
    /// (К2 step 4, [`crate::k2_live`]): the writer's answer, or
    /// `{"refused": why}`, and then nobody wrote it.
    pub async fn ship_live(self, pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
        match self {
            Landing::Buyers => buyers::live::ship_live(pool, timeout, payloads).await,
            Landing::ExpenseTypes => expense_types::ship_live(pool, timeout, payloads).await,
            Landing::Managers => managers::ship_live(pool, timeout, payloads).await,
            Landing::Categories => categories::ship_live(pool, timeout, payloads).await,
            Landing::Products => products::ship_live(pool, timeout, payloads).await,
            Landing::Offers => offers::ship_live(pool, timeout, payloads).await,
            Landing::Stocks => stocks::ship_live(pool, timeout, payloads).await,
            Landing::Orders(mode) => orders::live::ship_live(pool, timeout, payloads, mode).await,
        }
    }

    /// [`Landing::ship_live`] of a batch as text, the journal row's bodies: a
    /// JSON list is written, anything else refused whole.
    pub async fn ship_live_text(self, pool: &PgPool, timeout: Duration, text: &[u8]) -> Value {
        let kind = self.kind();
        match serde_json::from_slice::<Value>(&python_zero(text)) {
            Ok(Value::Array(payloads)) => self.ship_live(pool, timeout, &payloads).await,
            Ok(_) => crate::k2_live::refusal(
                crate::k2_live::Reason::Write,
                format!("the {kind} payloads are not a JSON list"),
            ),
            Err(error) => crate::k2_live::refusal(
                crate::k2_live::Reason::Write,
                format!("the {kind} payloads are not JSON this port reads: {error}"),
            ),
        }
    }
}

/// The text as Python's `json` reads `-0`: the integer 0, where serde_json
/// reads the float -0.0 (its parser converts `-0` to a float). Every `-0`
/// that opens a number outside a string — at the start, or after `[`, `,`
/// or `:` — and is followed by neither a fraction, an exponent nor a digit
/// (Python reads the first two as the float -0.0, and refuses the third, as
/// serde_json does) loses its sign; nothing else changes. Python's
/// `k2_journal.encode` never writes one, since `json.dumps(0)` is `0`: only a
/// body another hand journalled can hold it.
pub fn python_zero(text: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    if !text.windows(2).any(|pair| pair == b"-0") {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = Vec::with_capacity(text.len());
    let (mut in_string, mut escaped) = (false, false);
    let mut previous: Option<u8> = None;
    for (i, &byte) in text.iter().enumerate() {
        if in_string {
            out.push(byte);
            match (escaped, byte) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => in_string = false,
                _ => {}
            }
            continue;
        }
        let opens = matches!(previous, None | Some(b'[' | b',' | b':'));
        let zero = text.get(i + 1) == Some(&b'0')
            && !matches!(text.get(i + 2), Some(b'.' | b'e' | b'E' | b'0'..=b'9'));
        if byte == b'-' && opens && zero {
            previous = Some(byte);
            continue;
        }
        out.push(byte);
        if byte == b'"' {
            in_string = true;
        }
        if !byte.is_ascii_whitespace() {
            previous = Some(byte);
        }
    }
    std::borrow::Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::{Landing, orders, python_zero};

    #[test]
    fn a_row_names_its_landing_and_the_orders_their_flags() {
        for (name, landing) in [
            ("buyers", Landing::Buyers),
            ("categories", Landing::Categories),
            ("expense-types", Landing::ExpenseTypes),
            ("managers", Landing::Managers),
            ("offers", Landing::Offers),
            ("orders", Landing::Orders(orders::Mode::default())),
            ("products", Landing::Products),
            ("stocks", Landing::Stocks),
        ] {
            assert_eq!(Landing::of_row(name, false, false), Some(landing), "{name}");
        }
        assert_eq!(
            Landing::of_row("orders", true, false),
            Some(Landing::Orders(orders::Mode {
                force_update: true,
                skip_products: false,
            }))
        );
        assert_eq!(
            Landing::of_row("orders", false, true),
            Some(Landing::Orders(orders::Mode {
                force_update: false,
                skip_products: true,
            }))
        );
        assert_eq!(Landing::of_row("stocks", true, true), Some(Landing::Stocks));
        assert_eq!(Landing::of_row("expense_types", false, false), None);
    }

    #[test]
    fn minus_zero_is_pythons_integer_and_nothing_else_moves() {
        let read =
            |text: &str| String::from_utf8(python_zero(text.as_bytes()).into_owned()).unwrap();
        assert_eq!(
            read(r#"[-0, -0.0, "-0", {"a": -0}, -0e1, -0E1, -01, "a\"-0", -5, 1-0]"#),
            r#"[0, -0.0, "-0", {"a": 0}, -0e1, -0E1, -01, "a\"-0", -5, 1-0]"#
        );
        assert_eq!(read("-0"), "0");
        assert_eq!(read("[ -0 ]"), "[ 0 ]");
        let value: serde_json::Value = serde_json::from_slice(&python_zero(b"[-0]")).unwrap();
        assert!(value[0].is_u64(), "an integer, as Python reads it");
    }
}
