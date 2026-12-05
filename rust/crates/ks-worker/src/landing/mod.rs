//! К2, the load from KeyCRM (the plan, revision 4): each landing table's
//! parse and write, ported one table at a time, cheapest first. Rust writes
//! only the shadow beside each table; the live tables stay Python's until
//! the owner says yes to a switch.
//!
//! Step 1 ported the first table, chain 6a's expense-type dictionary
//! ([`expense_types`]). Chain 5's managers ([`managers`]) are the second:
//! `bronze.managers` and the baseline classification every new manager
//! gets. Chain 6's category tree ([`categories`]) is the third, and its
//! products ([`products`]) the fourth. Chain 1's offers ([`offers`]) open
//! the inventory chain, and its stock levels with the movements they imply
//! ([`stocks`]) follow. Chain 3's order headers, their line items and the
//! expenses they carry ([`orders`]) open the orders'. Chain 4's buyers ([`buyers`]), with their
//! phones and emails, read the payload through Python's own answers
//! ([`crate::py`]). Each is
//! proven against Python on the same payloads: a contract under `contract/`
//! for the parse, and a harness under `tests/integration/test_rust_k2_*.py`
//! for the write.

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

/// К2's tables, each by the worker's command for it: what a batch file is
/// shipped by (`ks-worker <command> --payloads FILE`) and what a row of the
/// journal names (`meta.k2_journal.landing`, revision 0041).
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
    /// The landing a command names, the orders with neither flag.
    pub fn from_command(command: &str) -> Option<Landing> {
        Some(match command {
            "buyers" => Landing::Buyers,
            "expense-types" => Landing::ExpenseTypes,
            "managers" => Landing::Managers,
            "categories" => Landing::Categories,
            "orders" => Landing::Orders(orders::Mode::default()),
            "products" => Landing::Products,
            "offers" => Landing::Offers,
            "stocks" => Landing::Stocks,
            _ => return None,
        })
    }

    pub fn command(self) -> &'static str {
        match self {
            Landing::Buyers => "buyers",
            Landing::ExpenseTypes => "expense-types",
            Landing::Managers => "managers",
            Landing::Categories => "categories",
            Landing::Orders(_) => "orders",
            Landing::Products => "products",
            Landing::Offers => "offers",
            Landing::Stocks => "stocks",
        }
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

    pub fn error_key(self) -> &'static str {
        match self {
            Landing::Buyers => buyers::ERROR_KEY,
            Landing::ExpenseTypes => expense_types::ERROR_KEY,
            Landing::Managers => managers::ERROR_KEY,
            Landing::Categories => categories::ERROR_KEY,
            Landing::Orders(_) => orders::ERROR_KEY,
            Landing::Products => products::ERROR_KEY,
            Landing::Offers => offers::ERROR_KEY,
            Landing::Stocks => stocks::ERROR_KEY,
        }
    }

    pub async fn ship(self, pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
        match self {
            Landing::Buyers => buyers::ship_shadow(pool, timeout, payloads).await,
            Landing::ExpenseTypes => expense_types::ship_shadow(pool, timeout, payloads).await,
            Landing::Managers => managers::ship_shadow(pool, timeout, payloads).await,
            Landing::Categories => categories::ship_shadow(pool, timeout, payloads).await,
            Landing::Orders(mode) => orders::ship_shadow(pool, timeout, payloads, mode).await,
            Landing::Products => products::ship_shadow(pool, timeout, payloads).await,
            Landing::Offers => offers::ship_shadow(pool, timeout, payloads).await,
            Landing::Stocks => stocks::ship_shadow(pool, timeout, payloads).await,
        }
    }

    pub async fn refused(self, pool: &PgPool, timeout: Duration, why: &str) -> Value {
        match self {
            Landing::Buyers => buyers::refused(pool, timeout, why).await,
            Landing::ExpenseTypes => expense_types::refused(pool, timeout, why).await,
            Landing::Managers => managers::refused(pool, timeout, why).await,
            Landing::Categories => categories::refused(pool, timeout, why).await,
            Landing::Orders(_) => orders::refused(pool, timeout, why).await,
            Landing::Products => products::refused(pool, timeout, why).await,
            Landing::Offers => offers::refused(pool, timeout, why).await,
            Landing::Stocks => stocks::refused(pool, timeout, why).await,
        }
    }

    /// A batch as text — a file's bytes, a journal row's bodies — into the
    /// shadow: a JSON list is shipped, anything else refused whole and
    /// counted on the shadow's state row like any other refusal.
    pub async fn ship_text(self, pool: &PgPool, timeout: Duration, text: &[u8]) -> Value {
        let kind = self.kind();
        match serde_json::from_slice::<Value>(text) {
            Ok(Value::Array(payloads)) => self.ship(pool, timeout, &payloads).await,
            Ok(_) => {
                let why = format!("the {kind} payloads are not a JSON list");
                self.refused(pool, timeout, &why).await
            }
            Err(error) => {
                let why = format!("the {kind} payloads are not JSON this port reads: {error}");
                self.refused(pool, timeout, &why).await
            }
        }
    }

    /// The live write of a batch, with every side effect of Python's writer
    /// (К2 step 4, [`crate::k2_live`]): the writer's answer, or
    /// `{"refused": why}` for Python to write the batch itself. A landing not
    /// yet written live is refused whole.
    pub async fn ship_live(self, pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
        match self {
            Landing::ExpenseTypes => expense_types::ship_live(pool, timeout, payloads).await,
            Landing::Managers => managers::ship_live(pool, timeout, payloads).await,
            Landing::Categories => categories::ship_live(pool, timeout, payloads).await,
            Landing::Products => products::ship_live(pool, timeout, payloads).await,
            Landing::Offers => offers::ship_live(pool, timeout, payloads).await,
            Landing::Stocks => stocks::ship_live(pool, timeout, payloads).await,
            Landing::Orders(mode) => orders::live::ship_live(pool, timeout, payloads, mode).await,
            _ => crate::k2_live::refusal(
                crate::k2_live::Reason::Unported,
                format!("the worker does not write {} live yet", self.command()),
            ),
        }
    }

    /// [`Landing::ship_live`] of a batch as text, as [`Landing::ship_text`]
    /// reads one; a text that is not a JSON list is refused, nothing counted:
    /// Python writes it.
    pub async fn ship_live_text(self, pool: &PgPool, timeout: Duration, text: &[u8]) -> Value {
        let kind = self.kind();
        match serde_json::from_slice::<Value>(text) {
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
