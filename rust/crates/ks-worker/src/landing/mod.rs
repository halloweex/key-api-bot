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

use serde_json::{Map, Value};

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
