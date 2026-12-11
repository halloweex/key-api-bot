//! Chain 3's orders in Rust (the plan, revision 4, К2): the order headers
//! KeyCRM serves, `bronze.orders`, their line items,
//! `bronze.order_products`, and the expenses they carry, `bronze.expenses`.
//! A batch is parsed as `core.landing_rows.landed_orders` parses it, judged
//! as `core.pg_orders_write` judges it, decided as `decide` decides it, and
//! written as `pg_landing._write_order_rows` writes it: into the shadows
//! beside the live tables, [`SHADOW_TABLE`], [`SHADOW_LINES`] and
//! [`SHADOW_EXPENSES`]. The live tables stay Python's. Nothing here writes
//! them, and only the contract test names them.
//!
//! THE HEADERS, THEIR LINES AND THEIR EXPENSES ARE ONE UNIT
//!
//! As in Python (DN-22a): a line Postgres would refuse refuses its order,
//! and an order's lines are replaced in the transaction that writes its
//! header. A line's id is `order_id * 1000 + position`, so the lines are
//! deleted and laid down again, never upserted, and the shadow of the lines
//! is the first К2 shadow this worker deletes from. The order-level
//! expenses land in the same transactions, by rules of their own
//! ([`expenses`]): an `expenses` that is true and not a list of objects
//! raises in the parse and refuses its order, an expense is written when it
//! is new or has moved, and what KeyCRM no longer lists under an order is
//! deleted (owner decision O2 (a)).
//!
//! WHAT PYTHON DOES, AND THIS DOES
//!
//! - **The parse.** `Order.from_api` reads every payload; one that raises
//!   what the parse catches is that order refused, never the batch. An
//!   order without `ordered_at` is dropped, its lines with it, and counted
//!   nowhere. A missing id is 0, and an order 0 is written. The timestamps
//!   are `datetime.fromisoformat` (CPython's C module,
//!   [`crate::py::fromisoformat`]) of the text with every `Z` made
//!   `+00:00`; one it cannot read is none. `int()`, `float()`, `Decimal()`
//!   and `json.dumps` are [`py`]'s, which reads `int()`, `float()` and
//!   `Decimal()` through the shared [`crate::py`]: Unicode digits and
//!   whitespace, and each builtin's underscores, as CPython reads them.
//! - **The batch.** A refused id is refused in every copy; of the rest, the
//!   last copy of each id is the order, kept where its first copy stood.
//!   Each order is judged with the lines of every copy of its id, and those
//!   are the lines written, one per line id, the later one's.
//! - **The decision.** Read under lock in the writing transaction, in id
//!   order. A header-only refresh never creates an order (deferred); an
//!   order whose `updated_at` has not moved past the stored one is skipped
//!   (`force_update`: one older than the stored is); a payload without one
//!   never rewrites a stored order that has one. `_as_utc` reads a stamp
//!   without an offset by its wall time, as though it were UTC
//!   ([`OrderRow::decided_updated_at`]); asyncpg sends it in Python's local
//!   zone, `astimezone(utc)` ([`crate::py::PyDateTime::instant`]), the web
//!   container's `TZ`, which the worker's own `TZ` must name.
//! - **The write.** The header upsert keeps a stored `manager_comment`
//!   where the payload has none. Money is the float's shortest text, as
//!   `pg_landing._numeric` sends it, rounded half away from zero to the
//!   cent here rather than by Postgres: 2.675 is stored as 2.68. The three
//!   state rows are stamped as Python stamps its three watermarks: the
//!   headers' with the orders written, the lines' only when lines are
//!   replaced, with the lines handed over before one per id is kept, and
//!   the expenses' with the expenses written whenever one is written or
//!   deleted.
//! - **What Postgres refuses.** Python retries a batch Postgres refuses
//!   with a value error order by order, each in a transaction of its own,
//!   and refuses the orders that fail alone. So does this. Every row it
//!   writes has passed Python's judgement, which leaves two such values,
//!   both refused by asyncpg's encoder: a timestamp whose instant falls
//!   outside years 1..9999, and an expense amount with more than 16 383
//!   places. Each is found before it is sent, and costs its order.
//!
//! WHAT IS NOT PORTED
//!
//! Each refuses the batch loudly, with nothing written and a failure
//! counted on [`SHADOW_STATE`]: never a different row. The live write
//! ([`live`], [`Gaps::Order`]) refuses only the order holding one of the
//! values below, and writes the rest.
//!
//! - A timestamp with no offset when the worker's zone is one this build
//!   cannot name ([`NAIVE_UNKNOWN_ZONE`]).
//! - The values [`py`] does not read: in `discount_data`, an integral
//!   number of 2^63 or more and two keys that are one without NUL;
//!   `Decimal()` of text whose exponent is 10^9 or more.
//! - JSON that Python's `json` reads and serde_json does not: `NaN`,
//!   `Infinity`, a number past f64, a lone surrogate, nesting deeper than
//!   128. The file is refused before the parse.
//!
//! `-0` is read as Python's `json` reads the text, the integer 0
//! (`Landing::ship_text`); a `-0.0` is Python's float, refused as one where
//! an integer is judged.
//!
//! An integer past u64 is a float to serde_json and an int to Python; as an
//! id either is refused, though where two such ids collide in a float and
//! not in Python, the count of refused orders differs.
//!
//! The expenses' own gaps, and the one batch Python's write raises on that
//! this port refuses too ([`Refused::Raises`]), are [`expenses`]'.
//!
//! LEFT TO THE SWITCH
//!
//! Python's transaction also claims the chain's owner rows, archives a
//! version of every header that moved (`app.order_versions`), keeps the
//! expenses it deletes (`app.expense_deletions`) and raises the derivation
//! signal, which Silver needs; before it, it reads whether the batch would
//! write anything, so that an idle tick takes no latch. The shadows take
//! none of these; the live write ([`live`]), once a person has switched the
//! landing to the worker (К2 step 4), takes every one, the claim checked
//! rather than written. The contract test names each.

pub mod expenses;
pub mod live;
pub mod py;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::LazyLock;
use std::time::Duration;

use chrono::{DateTime, Datelike, NaiveDateTime, Utc};
use ks_core::pg::{PgError, within};
use ks_core::watermark;
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use sqlx::PgPool;

use super::{got, truthy};
use crate::py::{PyDateTime, fromisoformat};
use expenses::{Expense, ExpenseRow};
use py::{Dec, Int, Raise};

/// The live tables, Python's (chain 3). Named for the contract test alone.
pub const LIVE_TABLE: &str = "bronze.orders";
pub const LIVE_LINES: &str = "bronze.order_products";
/// Why a stamp without an offset is refused: the worker's `TZ` names a zone
/// this build cannot (`crate::py::local_zone`), so the instant asyncpg
/// sends in Python's is unknown.
pub const NAIVE_UNKNOWN_ZONE: &str =
    "a timestamp with no offset, in a local zone this build cannot name";

/// The shadows: the live names with `_rust`, as the other К2 shadows are.
pub const SHADOW_TABLE: &str = "bronze.orders_rust";
pub const SHADOW_LINES: &str = "bronze.order_products_rust";
/// The shadows' rows in `meta.mirror_state`: the headers', where a failure
/// is counted too, and the lines'.
pub const SHADOW_STATE: &str = "rust_shadow.bronze.orders";
pub const SHADOW_LINES_STATE: &str = "rust_shadow.bronze.order_products";
/// The order expenses: Python's table, its shadow, which [`expenses`] judges
/// and the orders' transactions write, and the shadow's state row.
pub const LIVE_EXPENSES: &str = "bronze.expenses";
pub const SHADOW_EXPENSES: &str = "bronze.expenses_rust";
pub const SHADOW_EXPENSES_STATE: &str = "rust_shadow.bronze.expenses";
/// `core.landing_rows.EXPENSE_COLUMNS`.
pub const EXPENSE_COLUMNS: [&str; 8] = [
    "id",
    "order_id",
    "expense_type_id",
    "amount",
    "description",
    "status",
    "payment_date",
    "created_at",
];
/// `core.landing_rows.ORDER_COLUMNS` and `ORDER_PRODUCT_COLUMNS`.
pub const COLUMNS: [&str; 17] = [
    "id",
    "source_id",
    "status_id",
    "status_group_id",
    "grand_total",
    "ordered_at",
    "created_at",
    "updated_at",
    "buyer_id",
    "manager_id",
    "manager_comment",
    "promocode",
    "products_total",
    "total_discount",
    "discount_amount",
    "discount_percent",
    "discount_data",
];
pub const LINE_COLUMNS: [&str; 12] = [
    "id",
    "order_id",
    "product_id",
    "name",
    "quantity",
    "price_sold",
    "price",
    "total_discount",
    "discount_percent",
    "discount_amount",
    "loyalty_discount",
    "individual_discount",
];
/// `core.landing_rows.LINE_ITEM_ID_STRIDE`.
pub const LINE_ITEM_ID_STRIDE: i128 = 1000;
/// `OrderProduct.from_api`'s name for a line without one.
pub const UNKNOWN_NAME: &str = "Unknown";
/// `ORDER_DISCOUNT_NUMERICS` and `LINE_DISCOUNT_NUMERICS`, in column order.
pub const ORDER_DISCOUNTS: [(&str, (u32, u32)); 4] = [
    ("products_total", (12, 2)),
    ("total_discount", (12, 2)),
    ("discount_amount", (12, 2)),
    ("discount_percent", (12, 4)),
];
pub const LINE_DISCOUNTS: [(&str, (u32, u32)); 6] = [
    ("price", (12, 2)),
    ("total_discount", (12, 4)),
    ("discount_percent", (12, 4)),
    ("discount_amount", (12, 4)),
    ("loyalty_discount", (12, 4)),
    ("individual_discount", (12, 4)),
];
/// `pg_orders_write._MONEY`: `grand_total` and `price_sold`.
pub const MONEY: (u32, u32) = (12, 2);
/// The answer's keys: the sync's `stats["orders"]`, and the failure its
/// order step records.
pub const ANSWER_KEY: &str = "orders";
pub const ERROR_KEY: &str = "orders_error";
/// What a refusal by Postgres is called, as Python names it.
pub const POSTGRES_REFUSED: &str = "Postgres refused: DataError";

/// How the batch is written: `upsert_orders_with_expenses`' two flags. The
/// minute sync passes neither; the 05:15 refresh both; the repairs force.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Mode {
    pub force_update: bool,
    pub skip_products: bool,
}

/// A batch this port does not read: the file is refused whole.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Gap {
    pub index: usize,
    pub why: &'static str,
}

impl fmt::Display for Gap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "order payload {}: {}, which this port does not read (the batch is refused)",
            self.index, self.why
        )
    }
}

/// Why [`plan`] refuses a batch whole: nothing is written, and the failure
/// is counted on [`SHADOW_STATE`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    /// A value this port does not read; Python writes the batch.
    Gap(Gap),
    /// A value Python's write raises on too, before it writes anything.
    Raises { index: usize, why: &'static str },
}

impl From<Gap> for Refused {
    fn from(gap: Gap) -> Refused {
        Refused::Gap(gap)
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refused::Gap(gap) => gap.fmt(f),
            Refused::Raises { index, why } => write!(
                f,
                "order payload {index}: {why}: Python's write raises there too (the batch is refused)"
            ),
        }
    }
}

/// How a payload's reading ends.
#[derive(Clone, Debug, PartialEq)]
pub enum Parse {
    /// `Order.from_api` or the shaping after it raised what the parse
    /// catches, on the field named: the order is refused.
    Unparseable(&'static str),
    /// No `ordered_at`: dropped, header and lines.
    Dropped,
    Landed(Box<Header>, Vec<Line>),
}

/// `order_row`'s answer before it is judged: the values as Python holds
/// them.
#[derive(Clone, Debug, PartialEq)]
pub struct Header {
    pub id: Value,
    pub source_id: Value,
    pub status_id: Value,
    pub status_group_id: Option<Int>,
    pub grand_total: f64,
    pub ordered_at: Option<PyDateTime>,
    pub created_at: Option<PyDateTime>,
    pub updated_at: Option<PyDateTime>,
    pub buyer_id: Value,
    pub manager_id: Value,
    pub manager_comment: Value,
    pub promocode: Value,
    pub discounts: [Option<Dec>; 4],
    pub discount_data: Option<String>,
}

/// A line's id: `order.id * 1000 + position`, an int or a float as the
/// order's id is.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum LineId {
    Int(i128),
    Float(f64),
}

/// `order_product_rows`' answer before it is judged.
#[derive(Clone, Debug, PartialEq)]
pub struct Line {
    pub id: LineId,
    pub order_id: Value,
    pub product_id: Value,
    pub name: Value,
    pub quantity: Int,
    pub price_sold: f64,
    pub discounts: [Option<Dec>; 6],
}

/// The column a judgement refuses on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Id,
    SourceId,
    StatusId,
    StatusGroupId,
    GrandTotal,
    BuyerId,
    ManagerId,
    ManagerComment,
    Promocode,
    OrderId,
    ProductId,
    Name,
    Quantity,
    PriceSold,
    ExpenseTypeId,
    Amount,
    Description,
    Status,
}

impl Field {
    /// The column `_row_refusal` names.
    pub fn name(self) -> &'static str {
        match self {
            Field::Id => "id",
            Field::SourceId => "source_id",
            Field::StatusId => "status_id",
            Field::StatusGroupId => "status_group_id",
            Field::GrandTotal => "grand_total",
            Field::BuyerId => "buyer_id",
            Field::ManagerId => "manager_id",
            Field::ManagerComment => "manager_comment",
            Field::Promocode => "promocode",
            Field::OrderId => "order_id",
            Field::ProductId => "product_id",
            Field::Name => "name",
            Field::Quantity => "quantity",
            Field::PriceSold => "price_sold",
            Field::ExpenseTypeId => "expense_type_id",
            Field::Amount => "amount",
            Field::Description => "description",
            Field::Status => "status",
        }
    }
}

/// A value's type as Python names it, `type(value).__name__`, for what
/// `json.loads` makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PyType {
    Bool,
    Int,
    Float,
    Str,
    List,
    Dict,
}

impl PyType {
    /// The type Python holds a value serde_json read as: an integer serde_json
    /// kept is an int, any other number a float.
    pub fn of(value: &Value) -> Option<PyType> {
        Some(match value {
            Value::Null => return None,
            Value::Bool(_) => PyType::Bool,
            Value::Number(number) if number.is_i64() || number.is_u64() => PyType::Int,
            Value::Number(_) => PyType::Float,
            Value::String(_) => PyType::Str,
            Value::Array(_) => PyType::List,
            Value::Object(_) => PyType::Dict,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            PyType::Bool => "bool",
            PyType::Int => "int",
            PyType::Float => "float",
            PyType::Str => "str",
            PyType::List => "list",
            PyType::Dict => "dict",
        }
    }
}

/// A float a refusal names, by its bits: `repr()` writes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FloatBits(u64);

impl FloatBits {
    pub fn of(value: f64) -> FloatBits {
        FloatBits(value.to_bits())
    }

    pub fn repr(self) -> String {
        crate::py::float_repr(f64::from_bits(self.0))
    }
}

/// Why it is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    Null,
    /// Not an integer: a float, a boolean or text included, by its type.
    NotInteger(PyType),
    OutOfRange,
    /// Not text, by its type.
    NotText(PyType),
    Nul,
    /// The float `pg_numeric.refusal` names, where it names one.
    NotFinite(Option<FloatBits>),
    TooLarge(Option<FloatBits>),
    /// Not a number: a boolean, a list, an object, or text that spells none.
    NotANumber,
}

/// What a judgement says: the column and why, or a gap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Judged {
    Refused(Field, Reason),
    Gap(&'static str),
}

impl Judged {
    /// Python's words for it: `_row_refusal`'s, and `pg_numeric.refusal`'s
    /// for a float. A header's or a line's are word for word Python's
    /// (`contract/orders.json`); an expense's, which only the log says, name
    /// no value.
    pub fn text(self) -> String {
        let (field, reason) = match self {
            Judged::Refused(field, reason) => (field.name(), reason),
            Judged::Gap(why) => return why.to_owned(),
        };
        let (precision, scale) = MONEY;
        let fit = format!("does not fit NUMERIC({precision},{scale})");
        match reason {
            Reason::Null => format!("{field} is NULL"),
            Reason::NotInteger(of) => format!("{field} is a {}, not an integer", of.name()),
            Reason::OutOfRange => format!("{field} is outside its integer range"),
            Reason::NotText(of) => format!("{field} is a {}, not text", of.name()),
            Reason::Nul => format!("{field} carries a NUL byte"),
            Reason::NotFinite(Some(value)) => {
                format!("{field}={} is not a finite number", value.repr())
            }
            Reason::NotFinite(None) => format!("{field} is not a finite number"),
            Reason::TooLarge(Some(value)) => format!(
                "{field}={} {fit}: it must round to under 10^{}",
                value.repr(),
                precision - scale
            ),
            Reason::TooLarge(None) => format!("{field} {fit}"),
            Reason::NotANumber => format!("{field} is not a number"),
        }
    }
}

/// A header Python's judgement lets through, typed as asyncpg sends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderRow {
    pub id: i32,
    pub source_id: i32,
    pub status_id: i32,
    pub status_group_id: Option<i32>,
    pub grand_total: Decimal,
    /// Instants, in UTC, as asyncpg sends them; a year outside 1..9999 is
    /// refused at the write.
    pub ordered_at: Option<NaiveDateTime>,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
    /// `updated_at` as [`decide`] compares it, `_as_utc`'s: a stamp without
    /// an offset by its wall time, as though it were UTC.
    pub decided_updated_at: Option<NaiveDateTime>,
    pub buyer_id: Option<i32>,
    pub manager_id: Option<i32>,
    pub manager_comment: Option<String>,
    pub promocode: Option<String>,
    pub discounts: [Option<Decimal>; 4],
    pub discount_data: Option<String>,
}

/// A line the judgement lets through.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineRow {
    pub id: i64,
    pub order_id: i32,
    pub product_id: Option<i32>,
    pub name: String,
    pub quantity: i32,
    pub price_sold: Decimal,
    pub discounts: [Option<Decimal>; 6],
}

/// What stopped a field's reading.
enum Fail {
    Caught(&'static str),
    Gap(&'static str),
}

impl Fail {
    fn of(field: &'static str) -> impl Fn(Raise) -> Fail {
        move |raise| match raise {
            Raise::Caught => Fail::Caught(field),
            Raise::Gap(why) => Fail::Gap(why),
        }
    }
}

/// The reading of one payload, Python's order of evaluation aside: what
/// raises decides, wherever it is, and a gap counts only where nothing
/// raises.
#[derive(Default)]
struct Reading {
    caught: Option<&'static str>,
    gap: Option<&'static str>,
}

impl Reading {
    fn take<T>(&mut self, result: Result<T, Fail>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(Fail::Caught(field)) => {
                self.caught.get_or_insert(field);
                None
            }
            Err(Fail::Gap(why)) => {
                self.gap.get_or_insert(why);
                None
            }
        }
    }

    fn end(&self) -> Option<Result<Parse, &'static str>> {
        if let Some(field) = self.caught {
            Some(Ok(Parse::Unparseable(field)))
        } else {
            self.gap.map(Err)
        }
    }
}

/// `data[key]` for a truthy timestamp: `.replace("Z", "+00:00")` on text,
/// which raises on anything else, then `fromisoformat`.
fn stamp(fields: &Map<String, Value>, key: &'static str) -> Result<Option<PyDateTime>, Fail> {
    match fields.get(key) {
        Some(Value::String(text)) if !text.is_empty() => {
            Ok(fromisoformat(&text.replace('Z', "+00:00")))
        }
        Some(value) if truthy(value) => Err(Fail::Caught(key)),
        _ => Ok(None),
    }
}

/// `Buyer.from_api`, for the one thing the order keeps, the buyer's id
/// (`data.get("id", 0)`); every other field is read only for what raises.
fn buyer_id(value: Option<&Value>) -> Result<Value, Fail> {
    let Some(data) = value.filter(|value| truthy(value)) else {
        return Ok(Value::Null);
    };
    let Value::Object(data) = data else {
        return Err(Fail::Caught("buyer"));
    };
    for key in ["created_at", "updated_at"] {
        if data.get(key).is_some_and(|v| truthy(v) && !v.is_string()) {
            return Err(Fail::Caught("buyer"));
        }
    }
    // `phones[0] if phones else None`, text being made a list first.
    for key in ["phone", "email"] {
        match data.get(key) {
            Some(Value::String(_) | Value::Array(_)) | None => {}
            Some(value) if !truthy(value) => {}
            Some(_) => return Err(Fail::Caught("buyer")),
        }
    }
    if let Some(Value::Array(addresses)) = data.get("shipping")
        && addresses.first().is_some_and(|first| !first.is_object())
    {
        return Err(Fail::Caught("buyer"));
    }
    if let Some(Value::Array(programmes)) = data.get("loyalty")
        && let Some(first) = programmes.first()
    {
        let Value::Object(first) = first else {
            return Err(Fail::Caught("buyer"));
        };
        // `float(first.get(key) or 0)`.
        for key in ["discount", "amount"] {
            if let Some(value) = first.get(key).filter(|value| truthy(value)) {
                py::float(value).map_err(Fail::of("buyer"))?;
            }
        }
    }
    Ok(got(data, "id", json!(0)))
}

/// `OrderProduct.from_api`'s reading of a line, before its id.
struct Item {
    name: Value,
    quantity: Int,
    price_sold: f64,
    product_id: Value,
}

fn item(product: &Map<String, Value>, reading: &mut Reading) -> Option<Item> {
    let name = got(product, "name", Value::String(UNKNOWN_NAME.to_owned()));
    let quantity =
        reading.take(py::int(&got(product, "quantity", json!(1))).map_err(Fail::of("quantity")));
    let price_sold = reading
        .take(py::float(&got(product, "price_sold", json!(0))).map_err(Fail::of("price_sold")));
    let product_id = reading.take(match product.get("offer") {
        Some(offer) if truthy(offer) => match offer {
            Value::Object(offer) => Ok(got(offer, "product_id", json!(0))),
            _ => Err(Fail::Caught("offer")),
        },
        _ => Ok(Value::Null),
    });
    Some(Item {
        name,
        quantity: quantity?,
        price_sold: price_sold?,
        product_id: product_id?,
    })
}

/// `data.get("products", [])`, iterated: a list of objects, or anything
/// Python can iterate to nothing.
fn products(fields: &Map<String, Value>) -> Result<Vec<&Map<String, Value>>, Fail> {
    match fields.get("products") {
        None => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| match item {
                Value::Object(item) => Ok(item),
                _ => Err(Fail::Caught("products")),
            })
            .collect(),
        Some(Value::Object(items)) if items.is_empty() => Ok(Vec::new()),
        Some(Value::String(text)) if text.is_empty() => Ok(Vec::new()),
        Some(_) => Err(Fail::Caught("products")),
    }
}

/// `order.id * 1000 + position`.
fn line_id(id: &Value, position: usize) -> Result<LineId, Fail> {
    let position = position as i128;
    match id {
        Value::Bool(b) => Ok(LineId::Int(i128::from(*b) * LINE_ITEM_ID_STRIDE + position)),
        Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(n), _) => Ok(LineId::Int(i128::from(n) * LINE_ITEM_ID_STRIDE + position)),
            (None, Some(n)) => Ok(LineId::Int(i128::from(n) * LINE_ITEM_ID_STRIDE + position)),
            (None, None) => Ok(LineId::Float(
                n.as_f64().unwrap_or(0.0) * 1000.0 + position as f64,
            )),
        },
        _ => Err(Fail::Caught("id")),
    }
}

fn discounts<const N: usize>(
    fields: &Map<String, Value>,
    columns: &[(&str, (u32, u32)); N],
) -> Result<[Option<Dec>; N], Fail> {
    let mut out: [Option<Dec>; N] = std::array::from_fn(|_| None);
    for (slot, (column, (precision, scale))) in out.iter_mut().zip(columns) {
        *slot = py::discount(&got(fields, column, Value::Null), *precision, *scale)
            .map_err(Fail::of("discount"))?;
    }
    Ok(out)
}

/// `landed_orders` for one payload: `Order.from_api`, the drop of an order
/// without `ordered_at`, then `order_row` and, with lines,
/// `order_product_rows`. `Err` is a gap.
pub fn parse(payload: &Value, with_products: bool) -> Result<Parse, &'static str> {
    let Value::Object(fields) = payload else {
        return Ok(Parse::Unparseable("payload"));
    };
    let mut reading = Reading::default();
    let ordered_at = reading.take(stamp(fields, "ordered_at"));
    let created_at = reading.take(stamp(fields, "created_at"));
    let updated_at = reading.take(stamp(fields, "updated_at"));
    // `status_id`, else the status object's `id`; the same for the group.
    let status = fields.get("status").filter(|status| truthy(status));
    let from_status = |key: &str| match status {
        Some(Value::Object(status)) => Ok(got(status, key, Value::Null)),
        _ => Err(Fail::Caught("status")),
    };
    let mut status_id = got(fields, "status_id", Value::Null);
    if status_id.is_null() && status.is_some() {
        status_id = reading.take(from_status("id")).unwrap_or(Value::Null);
    }
    let mut group = got(fields, "status_group_id", Value::Null);
    if group.is_null() && status.is_some() {
        group = reading
            .take(from_status("status_group_id"))
            .unwrap_or(Value::Null);
    }
    let status_group_id = if group.is_null() {
        None
    } else {
        reading.take(py::int(&group).map_err(Fail::of("status_group_id")))
    };
    let listed = reading.take(products(fields)).unwrap_or_default();
    let items: Vec<Option<Item>> = listed
        .iter()
        .map(|product| item(product, &mut reading))
        .collect();
    let grand_total = reading
        .take(py::float(&got(fields, "grand_total", json!(0))).map_err(Fail::of("grand_total")));
    let buyer_id = reading.take(buyer_id(fields.get("buyer")));
    let manager_id = reading.take(match fields.get("manager") {
        Some(manager) if truthy(manager) => match manager {
            Value::Object(manager) => Ok(got(manager, "id", json!(0))),
            _ => Err(Fail::Caught("manager")),
        },
        _ => Ok(Value::Null),
    });
    if let Some(end) = reading.end() {
        return end;
    }
    let Some(ordered_at) = ordered_at.flatten() else {
        return Ok(Parse::Dropped);
    };
    // `order_row` and `order_product_rows`, inside the same `try`.
    let id = got(fields, "id", json!(0));
    let header_discounts = reading.take(discounts(fields, &ORDER_DISCOUNTS));
    let discount_data = reading.take(
        py::discount_data_json(&got(fields, "discount_data", Value::Null))
            .map_err(Fail::of("discount_data")),
    );
    let mut lines = Vec::new();
    if with_products {
        for (position, (product, item)) in listed.iter().zip(&items).enumerate() {
            let line = reading.take(line_id(&id, position));
            let product_discounts = reading.take(discounts(product, &LINE_DISCOUNTS));
            if let (Some(line), Some(product_discounts), Some(item)) =
                (line, product_discounts, item)
            {
                lines.push(Line {
                    id: line,
                    order_id: id.clone(),
                    product_id: item.product_id.clone(),
                    name: item.name.clone(),
                    quantity: item.quantity.clone(),
                    price_sold: item.price_sold,
                    discounts: product_discounts,
                });
            }
        }
    }
    if let Some(end) = reading.end() {
        return end;
    }
    let (Some(grand_total), Some(header_discounts), Some(discount_data)) =
        (grand_total, header_discounts, discount_data)
    else {
        return Ok(Parse::Unparseable("payload"));
    };
    let header = Header {
        id,
        source_id: got(fields, "source_id", json!(0)),
        status_id: if truthy(&status_id) {
            status_id
        } else {
            json!(0)
        },
        status_group_id,
        grand_total,
        ordered_at: Some(ordered_at),
        created_at: created_at.flatten(),
        updated_at: updated_at.flatten(),
        buyer_id: buyer_id.unwrap_or(Value::Null),
        manager_id: manager_id.unwrap_or(Value::Null),
        manager_comment: got(fields, "manager_comment", Value::Null),
        promocode: fields
            .get("promocode")
            .filter(|promocode| truthy(promocode))
            .cloned()
            .unwrap_or(Value::Null),
        discounts: header_discounts,
        discount_data,
    };
    Ok(Parse::Landed(Box::new(header), lines))
}

/// Whether `expense_rows([payload])` raises: an `expenses` that is true and
/// not a list of objects.
pub fn expenses_raise(payload: &Value) -> bool {
    let Value::Object(fields) = payload else {
        return false;
    };
    match fields.get("expenses") {
        Some(Value::Array(items)) => items.iter().any(|item| !item.is_object()),
        Some(value) => truthy(value),
        None => false,
    }
}

/// Where a whole number serde_json reads as a float is one: inside
/// `(-2^63, 2^64)` it keeps an integer as one, and an integer just under
/// `-2^63` reads as `-2^63`.
fn kept_as_integer(n: f64) -> bool {
    n > -9_223_372_036_854_775_808.0 && n < 18_446_744_073_709_551_616.0
}

/// `_int_refusal` for a value as Python holds it: none, or an int inside
/// int4.
fn int4(value: &Value, field: Field) -> Result<Option<i32>, Judged> {
    let refuse = |reason| Judged::Refused(field, reason);
    match value {
        Value::Null => Ok(None),
        Value::Number(number) => match (number.as_i64(), number.as_u64()) {
            (Some(n), _) => i32::try_from(n)
                .map(Some)
                .map_err(|_| refuse(Reason::OutOfRange)),
            (None, Some(_)) => Err(refuse(Reason::OutOfRange)),
            // A whole number past what serde_json keeps as an integer is an
            // int Python's `json.dumps` wrote, which serde_json reads as a
            // float; or a float of that size, which it cannot tell from one.
            // Worded as the int, which it is out of either way.
            (None, None)
                if number
                    .as_f64()
                    .is_some_and(|n| n.fract() == 0.0 && !kept_as_integer(n)) =>
            {
                Err(refuse(Reason::OutOfRange))
            }
            // A float, `-0.0` included: `k2_journal.encode` writes Python's
            // `-0` as `0`, and the text is read as Python reads it.
            (None, None) => Err(refuse(Reason::NotInteger(PyType::Float))),
        },
        other => Err(refuse(Reason::NotInteger(
            PyType::of(other).unwrap_or(PyType::Dict),
        ))),
    }
}

fn int4_of(value: &Int, field: Field) -> Result<i32, Judged> {
    value
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .ok_or(Judged::Refused(field, Reason::OutOfRange))
}

/// `_text_refusal`.
fn text(value: &Value, field: Field) -> Result<Option<String>, Judged> {
    match value {
        Value::Null => Ok(None),
        Value::String(text) if text.contains('\0') => Err(Judged::Refused(field, Reason::Nul)),
        Value::String(text) => Ok(Some(text.clone())),
        other => Err(Judged::Refused(
            field,
            Reason::NotText(PyType::of(other).unwrap_or(PyType::Dict)),
        )),
    }
}

/// `_money_refusal` for a float, and the number sent: the float's shortest
/// text, rounded to the cent.
fn money(value: f64, field: Field) -> Result<Decimal, Judged> {
    let named = Some(FloatBits::of(value));
    if !value.is_finite() {
        return Err(Judged::Refused(field, Reason::NotFinite(named)));
    }
    let (precision, scale) = MONEY;
    let number = Dec::of_float(value);
    if !number.fits(precision, scale) {
        return Err(Judged::Refused(field, Reason::TooLarge(named)));
    }
    number
        .quantize(scale)
        .to_decimal()
        .ok_or(Judged::Refused(field, Reason::TooLarge(named)))
}

fn sent<const N: usize>(discounts: &[Option<Dec>; N]) -> [Option<Decimal>; N] {
    std::array::from_fn(|i| discounts[i].as_ref().and_then(Dec::to_decimal))
}

/// `order_refusal`: the NOT NULL columns, then the integers, the text and
/// the money, in `_row_refusal`'s order; then whether this port reads the
/// timestamps: a stamp without an offset only where the worker's zone is
/// one this build cannot name.
pub fn judge(header: &Header) -> Result<OrderRow, Judged> {
    for (field, value) in [
        (Field::Id, &header.id),
        (Field::SourceId, &header.source_id),
    ] {
        if value.is_null() {
            return Err(Judged::Refused(field, Reason::Null));
        }
    }
    let id = int4(&header.id, Field::Id)?.ok_or(Judged::Refused(Field::Id, Reason::Null))?;
    let source_id = int4(&header.source_id, Field::SourceId)?
        .ok_or(Judged::Refused(Field::SourceId, Reason::Null))?;
    let status_id = int4(&header.status_id, Field::StatusId)?
        .ok_or(Judged::Refused(Field::StatusId, Reason::Null))?;
    let status_group_id = header
        .status_group_id
        .as_ref()
        .map(|group| int4_of(group, Field::StatusGroupId))
        .transpose()?;
    let buyer_id = int4(&header.buyer_id, Field::BuyerId)?;
    let manager_id = int4(&header.manager_id, Field::ManagerId)?;
    let manager_comment = text(&header.manager_comment, Field::ManagerComment)?;
    let promocode = text(&header.promocode, Field::Promocode)?;
    let grand_total = money(header.grand_total, Field::GrandTotal)?;
    let instant = |stamp: &Option<PyDateTime>| -> Result<Option<NaiveDateTime>, Judged> {
        match stamp {
            None => Ok(None),
            Some(parsed) => parsed
                .instant()
                .map(Some)
                .ok_or(Judged::Gap(NAIVE_UNKNOWN_ZONE)),
        }
    };
    let decided_updated_at = header.updated_at.as_ref().and_then(PyDateTime::as_utc);
    Ok(OrderRow {
        id,
        source_id,
        status_id,
        status_group_id,
        grand_total,
        ordered_at: instant(&header.ordered_at)?,
        created_at: instant(&header.created_at)?,
        updated_at: instant(&header.updated_at)?,
        decided_updated_at,
        buyer_id,
        manager_id,
        manager_comment,
        promocode,
        discounts: sent(&header.discounts),
        discount_data: header.discount_data.clone(),
    })
}

/// `product_refusal`: the NOT NULL columns, then the id within int8, the
/// order, the product and the quantity within int4, the name, the price.
pub fn judge_line(line: &Line) -> Result<LineRow, Judged> {
    if line.order_id.is_null() {
        return Err(Judged::Refused(Field::OrderId, Reason::Null));
    }
    if line.name.is_null() {
        return Err(Judged::Refused(Field::Name, Reason::Null));
    }
    let id = match line.id {
        LineId::Int(id) => {
            i64::try_from(id).map_err(|_| Judged::Refused(Field::Id, Reason::OutOfRange))?
        }
        LineId::Float(_) => {
            return Err(Judged::Refused(
                Field::Id,
                Reason::NotInteger(PyType::Float),
            ));
        }
    };
    let order_id = int4(&line.order_id, Field::OrderId)?
        .ok_or(Judged::Refused(Field::OrderId, Reason::Null))?;
    let product_id = int4(&line.product_id, Field::ProductId)?;
    let quantity = int4_of(&line.quantity, Field::Quantity)?;
    let name = text(&line.name, Field::Name)?.ok_or(Judged::Refused(Field::Name, Reason::Null))?;
    let price_sold = money(line.price_sold, Field::PriceSold)?;
    Ok(LineRow {
        id,
        order_id,
        product_id,
        name,
        quantity,
        price_sold,
        discounts: sent(&line.discounts),
    })
}

/// What a batch decides before its transaction: Python's
/// `upsert_orders_with_expenses` up to the acquire.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Plan {
    /// The orders to decide on, each with its lines, where Python keeps them.
    pub orders: Vec<(OrderRow, Vec<LineRow>)>,
    /// Every refused id, and why, in the order Python's dict holds them.
    pub refusals: Refusals,
    /// The ids the parse refused.
    pub unparsed: BTreeSet<Int>,
    /// Payloads refused with no id an integer can be made of.
    pub unidentified: usize,
    /// The expenses to decide on, one per id, each one the judgement lets
    /// through: Python's `kept_expenses`.
    pub expenses: Vec<ExpenseRow>,
    /// The orders whose payload lists their expenses and which nothing
    /// refused: what their list no longer names is deleted.
    pub listed: BTreeSet<i32>,
    /// Every expense id any payload of the batch lists, its order refused
    /// or not, within int4, where every stored id lies.
    pub all_listed: BTreeSet<i32>,
}

/// Python's `refusals` dict: every refused id and why, in the order the dict
/// holds them, an id where it was first refused with the words it was last
/// refused in.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Refusals {
    words: BTreeMap<Int, String>,
    order: Vec<Int>,
}

impl Refusals {
    /// `refusals[key] = why`.
    pub fn insert(&mut self, key: Int, why: String) {
        if self.words.insert(key.clone(), why).is_none() {
            self.order.push(key);
        }
    }

    /// A refusal of this port's own, which never takes the place of words
    /// Python has for the id.
    fn insert_new(&mut self, key: Int, why: String) {
        if !self.words.contains_key(&key) {
            self.insert(key, why);
        }
    }

    pub fn contains_key(&self, key: &Int) -> bool {
        self.words.contains_key(key)
    }

    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// The ids, in the dict's order.
    pub fn keys(&self) -> impl Iterator<Item = &Int> {
        self.order.iter()
    }

    /// `refusals.items()`: each id and its words, in the dict's order.
    pub fn iter(&self) -> impl Iterator<Item = (&Int, &str)> {
        self.order
            .iter()
            .map(|key| (key, self.words.get(key).map_or("", String::as_str)))
    }
}

/// What a value this port does not read costs ([`Gaps`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gaps {
    /// The batch, refused whole: the shadow's rule.
    Batch,
    /// The order holding it, refused alone and counted unparseable: the
    /// live write's, since К2 step 5 (`live`).
    Order,
}

/// How an order the parse refuses, its expense list or a value this port
/// does not read is worded where Python's words are CPython's exception
/// text: words of the worker's own, behind Python's class of refusal.
pub const UNPARSEABLE: &str = "unparseable";
pub const UNPARSEABLE_EXPENSES: &str = "unparseable expenses: not a list of objects";
pub const UNREAD: &str = "unparseable by this port";

fn gap_at(index: usize, why: &'static str) -> Gap {
    Gap { index, why }
}

/// `_int_or_none`, its gaps placed at the payload.
fn key_of(value: &Value, index: usize) -> Result<Option<Int>, Gap> {
    py::int_or_none(value).map_err(|raise| match raise {
        Raise::Gap(why) => gap_at(index, why),
        Raise::Caught => gap_at(index, "an id"),
    })
}

/// The batch as Python handles it, up to its transaction. `Err` refuses
/// the batch.
pub fn plan(payloads: &[Value], mode: Mode) -> Result<Plan, Refused> {
    plan_into(payloads, mode, "the shadow", Gaps::Batch)
}

/// [`plan`], what it refuses or skips said as not written `into` the
/// shadow, or into Postgres for the live write ([`live`]); a value this
/// port does not read costing what `gaps` says.
pub fn plan_into(payloads: &[Value], mode: Mode, into: &str, gaps: Gaps) -> Result<Plan, Refused> {
    let mut plan = Plan::default();
    // `landed_orders`: every payload on its own.
    let mut landed: Vec<(usize, Header)> = Vec::new();
    let mut lines: Vec<Line> = Vec::new();
    for (index, payload) in payloads.iter().enumerate() {
        let id = match payload {
            Value::Object(fields) => got(fields, "id", Value::Null),
            _ => Value::Null,
        };
        let parsed = match parse(payload, !mode.skip_products) {
            Ok(parsed) => parsed,
            Err(why) if gaps == Gaps::Order => {
                // Python writes this order; the worker cannot write it as
                // Python would, and writes the rest. Refused as the parse
                // refuses, its expenses and its listing with it.
                match key_of(&id, index)? {
                    Some(key) => {
                        tracing::error!(
                            "orders: order {} not written to {into}: {UNREAD}: {why}",
                            key.text()
                        );
                        plan.refusals
                            .insert_new(key.clone(), format!("{UNREAD}: {why}"));
                        plan.unparsed.insert(key);
                    }
                    None => plan.unidentified += 1,
                }
                continue;
            }
            Err(why) => return Err(gap_at(index, why).into()),
        };
        match parsed {
            Parse::Landed(header, mine) => {
                landed.push((index, *header));
                lines.extend(mine);
            }
            Parse::Dropped => {}
            Parse::Unparseable(field) => match key_of(&id, index)? {
                Some(key) => {
                    plan.refusals
                        .insert(key.clone(), format!("{UNPARSEABLE}: {field}"));
                    plan.unparsed.insert(key);
                }
                None => plan.unidentified += 1,
            },
        }
    }
    // One header per id, the last copy, where the first stood.
    let mut order: Vec<Int> = Vec::new();
    let mut latest: HashMap<Int, (usize, Header)> = HashMap::new();
    for (index, header) in landed {
        match key_of(&header.id, index)? {
            None => {
                if !header.id.is_null() {
                    plan.unidentified += 1;
                }
            }
            Some(key) if !plan.refusals.contains_key(&key) => {
                if latest.insert(key.clone(), (index, header)).is_none() {
                    order.push(key);
                }
            }
            Some(_) => {}
        }
    }
    // An expense list the parse cannot read refuses its order. The rest is
    // read, beside what each payload lists, every payload's ids counted.
    let mut listing: BTreeMap<Int, usize> = BTreeMap::new();
    let mut read: Vec<(usize, Expense)> = Vec::new();
    for (index, payload) in payloads.iter().enumerate() {
        let Value::Object(fields) = payload else {
            continue;
        };
        let carried = fields.get("expenses");
        for id in expenses::listed_ids(carried).map_err(|why| gap_at(index, why))? {
            if let Some(id) = id.as_i64().and_then(|id| i32::try_from(id).ok()) {
                plan.all_listed.insert(id);
            }
        }
        let key = key_of(&got(fields, "id", Value::Null), index)?;
        if key
            .as_ref()
            .is_some_and(|key| plan.refusals.contains_key(key))
        {
            continue;
        }
        if let (Some(Value::Array(_)), Some(key)) = (carried, &key) {
            listing.entry(key.clone()).or_insert(index);
        }
        if !carried.is_some_and(truthy) {
            continue;
        }
        if expenses_raise(payload) {
            match key {
                Some(key) => {
                    plan.refusals
                        .insert(key.clone(), UNPARSEABLE_EXPENSES.to_owned());
                    plan.unparsed.insert(key.clone());
                    latest.remove(&key);
                }
                None => plan.unidentified += 1,
            }
            continue;
        }
        read.extend(
            expenses::rows(fields)
                .into_iter()
                .map(|expense| (index, expense)),
        );
    }
    // The expenses of every order the parse did not refuse: one refused
    // later, by its header or its lines, keeps them.
    let mut parsed: Vec<(usize, Expense)> = Vec::new();
    for (index, expense) in read {
        if let Some(key) = key_of(&expense.order_id, index)?
            && plan.refusals.contains_key(&key)
        {
            continue;
        }
        parsed.push((index, expense));
    }
    // Every copy's lines, by the order's id as an int.
    let mut by_order: HashMap<Int, Vec<&Line>> = HashMap::new();
    for line in &lines {
        if let Ok(Some(key)) = py::int_or_none(&line.order_id) {
            by_order.entry(key).or_default().push(line);
        }
    }
    for key in order {
        let Some((index, header)) = latest.remove(&key) else {
            continue;
        };
        let mine: &[&Line] = by_order.get(&key).map(Vec::as_slice).unwrap_or_default();
        let judged = judge(&header).and_then(|row| {
            let typed = mine
                .iter()
                .map(|line| judge_line(line))
                .collect::<Result<Vec<_>, _>>()?;
            Ok((row, typed))
        });
        match judged {
            Ok(order) => plan.orders.push(order),
            Err(Judged::Gap(why)) => return Err(gap_at(index, why).into()),
            Err(refused) => {
                tracing::error!(
                    "orders: order {} not written to {into}: {}",
                    key.text(),
                    refused.text()
                );
                plan.refusals.insert(key, refused.text());
            }
        }
    }
    // One expense per id, the last one given, then judged.
    let kept =
        expenses::deduplicated(parsed).map_err(|(index, why)| Refused::Raises { index, why })?;
    for (index, expense) in kept {
        match expenses::judge(&expense) {
            Ok(row) => plan.expenses.push(row),
            Err(Judged::Gap(why)) => return Err(gap_at(index, why).into()),
            Err(refused) => tracing::error!(
                "orders: expense {} not written to {into}: {}",
                expense.id,
                refused.text()
            ),
        }
    }
    // The listings acted on: their order refused nowhere.
    for (key, index) in listing {
        if plan.refusals.contains_key(&key) {
            continue;
        }
        let id = key
            .as_i64()
            .and_then(|id| i32::try_from(id).ok())
            .ok_or_else(|| gap_at(index, "an expense listing under an order id outside int4"))?;
        plan.listed.insert(id);
    }
    Ok(plan)
}

/// `decide`: `(to_write, skipped_ids, deferred)` over the stored
/// `updated_at` of the ids Postgres holds.
pub fn decide(
    orders: &[&OrderRow],
    stored: &HashMap<i32, Option<NaiveDateTime>>,
    mode: Mode,
) -> (Vec<usize>, Vec<i32>, usize) {
    let (mut write, mut skipped, mut deferred) = (Vec::new(), Vec::new(), 0);
    for (i, row) in orders.iter().enumerate() {
        match stored.get(&row.id) {
            None if mode.skip_products => deferred += 1,
            None => write.push(i),
            Some(held) => {
                let newer = match (held, row.decided_updated_at) {
                    (Some(_), None) => false,
                    (None, _) => true,
                    (Some(held), Some(incoming)) => {
                        if mode.force_update {
                            incoming >= *held
                        } else {
                            incoming > *held
                        }
                    }
                };
                if newer {
                    write.push(i);
                } else {
                    skipped.push(row.id);
                }
            }
        }
    }
    (write, skipped, deferred)
}

/// `pg_landing._ORDER_UPSERT`, for `table`: Python's text with the table
/// named.
pub fn upsert_sql(table: &str) -> String {
    format!(
        "
INSERT INTO {table}
       (id, source_id, status_id, status_group_id, grand_total,
        ordered_at, created_at, updated_at, buyer_id, manager_id,
        manager_comment, promocode,
        products_total, total_discount, discount_amount, discount_percent,
        discount_data)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
        $13, $14, $15, $16, $17::jsonb)
ON CONFLICT (id) DO UPDATE SET
    source_id       = EXCLUDED.source_id,
    status_id       = EXCLUDED.status_id,
    status_group_id = EXCLUDED.status_group_id,
    grand_total     = EXCLUDED.grand_total,
    ordered_at      = EXCLUDED.ordered_at,
    created_at      = EXCLUDED.created_at,
    updated_at      = EXCLUDED.updated_at,
    buyer_id        = EXCLUDED.buyer_id,
    manager_id      = EXCLUDED.manager_id,
    manager_comment = COALESCE(EXCLUDED.manager_comment, {table}.manager_comment),
    promocode       = EXCLUDED.promocode,
    products_total  = EXCLUDED.products_total,
    total_discount  = EXCLUDED.total_discount,
    discount_amount = EXCLUDED.discount_amount,
    discount_percent = EXCLUDED.discount_percent,
    discount_data   = EXCLUDED.discount_data,
    mirrored_at     = now()
"
    )
}

/// `pg_landing._ORDER_PRODUCT_INSERT`, for `table`.
pub fn lines_insert_sql(table: &str) -> String {
    format!(
        "
INSERT INTO {table}
       (id, order_id, product_id, name, quantity, price_sold,
        price, total_discount, discount_percent, discount_amount,
        loyalty_discount, individual_discount)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
ON CONFLICT (id) DO UPDATE SET
    order_id    = EXCLUDED.order_id,
    product_id  = EXCLUDED.product_id,
    name        = EXCLUDED.name,
    quantity    = EXCLUDED.quantity,
    price_sold  = EXCLUDED.price_sold,
    price               = EXCLUDED.price,
    total_discount      = EXCLUDED.total_discount,
    discount_percent    = EXCLUDED.discount_percent,
    discount_amount     = EXCLUDED.discount_amount,
    loyalty_discount    = EXCLUDED.loyalty_discount,
    individual_discount = EXCLUDED.individual_discount,
    mirrored_at = now()
"
    )
}

/// `_write_order_rows`' delete of the lines it replaces, for `table`.
pub fn lines_delete_sql(table: &str) -> String {
    format!("DELETE FROM {table} WHERE order_id = ANY($1::int[])")
}

/// `_stored_stamps`' read, locked, for `table`.
pub fn stored_sql(table: &str) -> String {
    format!("SELECT id, updated_at FROM {table} WHERE id = ANY($1::int[]) ORDER BY id FOR UPDATE")
}

/// The shadows' statements, made once. sqlx takes only `&'static str` for a
/// query, so that a text built from data cannot reach one: these are built
/// from the constants above and nothing else.
static SHADOW_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(SHADOW_TABLE));
static SHADOW_STORED: LazyLock<String> = LazyLock::new(|| stored_sql(SHADOW_TABLE));
static SHADOW_LINES_DELETE: LazyLock<String> = LazyLock::new(|| lines_delete_sql(SHADOW_LINES));
static SHADOW_LINES_INSERT: LazyLock<String> = LazyLock::new(|| lines_insert_sql(SHADOW_LINES));
static SHADOW_EXPENSES_STORED: LazyLock<String> =
    LazyLock::new(|| expenses::stored_sql(SHADOW_EXPENSES));
static SHADOW_EXPENSES_DELETE: LazyLock<String> =
    LazyLock::new(|| expenses::delete_sql(SHADOW_EXPENSES));
static SHADOW_EXPENSES_UPSERT: LazyLock<String> =
    LazyLock::new(|| expenses::upsert_sql(SHADOW_EXPENSES));

/// The live tables' statements, made once, as the shadows' are; the two
/// unlocked reads are Python's read before the latch ([`live`]).
static LIVE_STORED: LazyLock<String> = LazyLock::new(|| stored_sql(LIVE_TABLE));
static LIVE_STORED_IDLE: LazyLock<String> = LazyLock::new(|| unlocked(&stored_sql(LIVE_TABLE)));
static LIVE_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(LIVE_TABLE));
static LIVE_LINES_DELETE: LazyLock<String> = LazyLock::new(|| lines_delete_sql(LIVE_LINES));
static LIVE_LINES_INSERT: LazyLock<String> = LazyLock::new(|| lines_insert_sql(LIVE_LINES));
static LIVE_EXPENSES_STORED: LazyLock<String> =
    LazyLock::new(|| expenses::stored_sql(LIVE_EXPENSES));
static LIVE_EXPENSES_STORED_IDLE: LazyLock<String> =
    LazyLock::new(|| unlocked(&expenses::stored_sql(LIVE_EXPENSES)));
static LIVE_EXPENSES_DELETE: LazyLock<String> =
    LazyLock::new(|| expenses::delete_sql(LIVE_EXPENSES));
static LIVE_EXPENSES_UPSERT: LazyLock<String> =
    LazyLock::new(|| expenses::upsert_sql(LIVE_EXPENSES));

/// A locked read without its lock: Python's `lock=False`, the same text
/// without ` FOR UPDATE`.
pub fn unlocked(locked: &str) -> String {
    locked
        .strip_suffix(" FOR UPDATE")
        .unwrap_or(locked)
        .to_owned()
}

/// The batch into the shadows. The answer carries `UpsertResult`'s counts:
/// `{"orders": n, …}`, or `{"orders_error": why}` with the failure counted.
pub async fn ship_shadow(
    pool: &PgPool,
    timeout: Duration,
    payloads: &[Value],
    mode: Mode,
) -> Value {
    match write(pool, timeout, payloads, mode).await {
        Ok(answer) => answer,
        Err(error) => refused(pool, timeout, &error).await,
    }
}

/// A batch that never reached the parse, a file that is not JSON this port
/// reads or not a list, counted on the headers' state row like any other
/// failure, as the sync's order step records its own.
pub async fn refused(pool: &PgPool, timeout: Duration, error: &str) -> Value {
    watermark::mark_failed(pool, timeout, SHADOW_STATE, error).await;
    json!({ ERROR_KEY: error })
}

/// A transaction's failure: a value Postgres refuses, or anything else.
enum Failure {
    Data(String),
    Other(String),
}

fn failure(error: PgError) -> Failure {
    match &error {
        PgError::Sql(sqlx::Error::Database(database))
            if database.code().is_some_and(|code| code.starts_with("22")) =>
        {
            Failure::Data(error.to_string())
        }
        _ => Failure::Other(error.to_string()),
    }
}

fn utc(instant: Option<NaiveDateTime>) -> Option<DateTime<Utc>> {
    instant.map(|instant| instant.and_utc())
}

/// Whether asyncpg's encoder takes the header's instants: years 1..9999.
fn in_range(row: &OrderRow) -> bool {
    [row.ordered_at, row.created_at, row.updated_at]
        .into_iter()
        .flatten()
        .all(|instant| (1..=9999).contains(&instant.year()))
}

/// An expense as the shadow returns it.
type StoredExpense = (
    i32,
    i32,
    Option<i32>,
    Decimal,
    Option<String>,
    Option<String>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
);

fn stored_expense(row: StoredExpense) -> ExpenseRow {
    let (id, order_id, expense_type_id, amount, description, status, payment_date, created_at) =
        row;
    ExpenseRow::stored(
        (id, order_id, expense_type_id, amount, description, status),
        payment_date.map(|at| at.naive_utc()),
        created_at.map(|at| at.naive_utc()),
    )
}

/// Why an expense is not sent: asyncpg's encoder raises `DataError` on it
/// ([`ExpenseRow::sendable`]).
fn unsendable(cost: &ExpenseRow) -> String {
    format!(
        "expense {}: an amount past asyncpg's 16 383 places, or a timestamp whose instant \
         is outside years 1..9999",
        cost.id
    )
}

/// An expense the delete returned: its id, order, type and amount.
type Deleted = (i32, i32, Option<i32>, Decimal);

/// What one transaction is given, by place in the [`Plan`]: orders,
/// expenses, and the orders whose listing it acts on.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Group {
    orders: Vec<usize>,
    expenses: Vec<usize>,
    listed: BTreeSet<i32>,
}

impl Group {
    /// The whole batch.
    fn all(plan: &Plan) -> Group {
        Group {
            orders: (0..plan.orders.len()).collect(),
            expenses: (0..plan.expenses.len()).collect(),
            listed: plan.listed.clone(),
        }
    }

    /// `_one_by_one`: each order with its own expenses and its own
    /// listing, then the expenses and the listings of no order in the
    /// batch, together.
    fn one_by_one(plan: &Plan) -> VecDeque<Group> {
        let mut by_order: Vec<Vec<usize>> = Vec::new();
        let mut slot_of: HashMap<i32, usize> = HashMap::new();
        for (i, expense) in plan.expenses.iter().enumerate() {
            let slot = *slot_of.entry(expense.order_id).or_insert_with(|| {
                by_order.push(Vec::new());
                by_order.len() - 1
            });
            by_order[slot].push(i);
        }
        let mut groups: VecDeque<Group> = VecDeque::new();
        let mut ids: HashSet<i32> = HashSet::new();
        for (i, (row, _)) in plan.orders.iter().enumerate() {
            ids.insert(row.id);
            let expenses = slot_of
                .get(&row.id)
                .map(|&slot| std::mem::take(&mut by_order[slot]))
                .unwrap_or_default();
            let listed = plan
                .listed
                .iter()
                .copied()
                .filter(|id| *id == row.id)
                .collect();
            groups.push_back(Group {
                orders: vec![i],
                expenses,
                listed,
            });
        }
        let leftover: Vec<usize> = by_order.into_iter().flatten().collect();
        let rest: BTreeSet<i32> = plan
            .listed
            .iter()
            .copied()
            .filter(|id| !ids.contains(id))
            .collect();
        if !leftover.is_empty() || !rest.is_empty() {
            groups.push_back(Group {
                orders: Vec::new(),
                expenses: leftover,
                listed: rest,
            });
        }
        groups
    }
}

/// What one transaction did.
#[derive(Default)]
struct Done {
    written: Vec<i32>,
    skipped: Vec<i32>,
    deferred: usize,
    /// The expenses it was given, in their state once it committed.
    expenses: usize,
    deleted: Vec<Deleted>,
}

/// One transaction of the batch: the decisions under lock, then the rows
/// and the stamps.
async fn write_group(
    pool: &PgPool,
    timeout: Duration,
    plan: &Plan,
    group: &Group,
    mode: Mode,
) -> Result<Done, Failure> {
    let orders: Vec<&(OrderRow, Vec<LineRow>)> =
        group.orders.iter().map(|&i| &plan.orders[i]).collect();
    let costs: Vec<&ExpenseRow> = group.expenses.iter().map(|&i| &plan.expenses[i]).collect();
    let mut tx = within(timeout, pool.begin()).await.map_err(failure)?;
    // The orders' decision; `_stored_stamps` reads nothing for no ids.
    let mut ids: Vec<i32> = orders.iter().map(|(row, _)| row.id).collect();
    ids.sort_unstable();
    ids.dedup();
    let mut stored: HashMap<i32, Option<NaiveDateTime>> = HashMap::new();
    if !ids.is_empty() {
        let held: Vec<(i32, Option<DateTime<Utc>>)> = within(
            timeout,
            sqlx::query_as(SHADOW_STORED.as_str())
                .bind(&ids)
                .fetch_all(&mut *tx),
        )
        .await
        .map_err(failure)?;
        stored = held
            .into_iter()
            .map(|(id, at)| (id, at.map(|at| at.naive_utc())))
            .collect();
    }
    let rows: Vec<&OrderRow> = orders.iter().map(|(row, _)| row).collect();
    let (write, skipped, deferred) = decide(&rows, &stored, mode);
    // The expenses' decision, read under lock too when the transaction has
    // expenses or listings.
    let (changed, stale) = if costs.is_empty() && group.listed.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        let listed: Vec<i32> = group.listed.iter().copied().collect();
        let mut expense_ids: Vec<i32> = costs.iter().map(|cost| cost.id).collect();
        expense_ids.sort_unstable();
        expense_ids.dedup();
        let held: Vec<StoredExpense> = within(
            timeout,
            sqlx::query_as(SHADOW_EXPENSES_STORED.as_str())
                .bind(&listed)
                .bind(&expense_ids)
                .fetch_all(&mut *tx),
        )
        .await
        .map_err(failure)?;
        let held: Vec<ExpenseRow> = held.into_iter().map(stored_expense).collect();
        expenses::changes(&costs, &group.listed, &plan.all_listed, &held)
    };
    if let Some(&bad) = write.iter().find(|&&i| !in_range(&orders[i].0)) {
        return Err(Failure::Data(format!(
            "order {}: a timestamp whose instant is outside years 1..9999",
            orders[bad].0.id
        )));
    }
    if let Some(bad) = changed.iter().find(|cost| !cost.sendable()) {
        return Err(Failure::Data(unsendable(bad)));
    }
    // The expenses first, as Python writes them: the stale deleted, the
    // rest written, and the state row stamped with what was written.
    let mut deleted: Vec<Deleted> = Vec::new();
    if !stale.is_empty() {
        deleted = within(
            timeout,
            sqlx::query_as(SHADOW_EXPENSES_DELETE.as_str())
                .bind(&stale)
                .fetch_all(&mut *tx),
        )
        .await
        .map_err(failure)?;
    }
    if !changed.is_empty() || !stale.is_empty() {
        for cost in &changed {
            within(
                timeout,
                sqlx::query(SHADOW_EXPENSES_UPSERT.as_str())
                    .bind(cost.id)
                    .bind(cost.order_id)
                    .bind(cost.expense_type_id)
                    .bind(cost.sent.amount)
                    .bind(&cost.description)
                    .bind(&cost.status)
                    .bind(utc(cost.sent.payment_date))
                    .bind(utc(cost.sent.created_at))
                    .execute(&mut *tx),
            )
            .await
            .map_err(failure)?;
        }
        within(
            timeout,
            sqlx::query(watermark::MARK_OK_SQL)
                .bind(SHADOW_EXPENSES_STATE)
                .bind(i64::try_from(changed.len()).unwrap_or(i64::MAX))
                .execute(&mut *tx),
        )
        .await
        .map_err(failure)?;
    }
    let written: Vec<i32> = write.iter().map(|&i| orders[i].0.id).collect();
    if !write.is_empty() {
        for &i in &write {
            let row = &orders[i].0;
            within(
                timeout,
                sqlx::query(SHADOW_UPSERT.as_str())
                    .bind(row.id)
                    .bind(row.source_id)
                    .bind(row.status_id)
                    .bind(row.status_group_id)
                    .bind(row.grand_total)
                    .bind(utc(row.ordered_at))
                    .bind(utc(row.created_at))
                    .bind(utc(row.updated_at))
                    .bind(row.buyer_id)
                    .bind(row.manager_id)
                    .bind(&row.manager_comment)
                    .bind(&row.promocode)
                    .bind(row.discounts[0])
                    .bind(row.discounts[1])
                    .bind(row.discounts[2])
                    .bind(row.discounts[3])
                    .bind(&row.discount_data)
                    .execute(&mut *tx),
            )
            .await
            .map_err(failure)?;
        }
        let mut handed = 0usize;
        if !mode.skip_products {
            within(
                timeout,
                sqlx::query(SHADOW_LINES_DELETE.as_str())
                    .bind(&written)
                    .execute(&mut *tx),
            )
            .await
            .map_err(failure)?;
            // One row per line id, the later one's, where the first stood.
            let mut kept: Vec<&LineRow> = Vec::new();
            let mut at: HashMap<i64, usize> = HashMap::new();
            for line in write.iter().flat_map(|&i| &orders[i].1) {
                handed += 1;
                match at.get(&line.id) {
                    Some(&slot) => kept[slot] = line,
                    None => {
                        at.insert(line.id, kept.len());
                        kept.push(line);
                    }
                }
            }
            for line in kept {
                within(
                    timeout,
                    sqlx::query(SHADOW_LINES_INSERT.as_str())
                        .bind(line.id)
                        .bind(line.order_id)
                        .bind(line.product_id)
                        .bind(&line.name)
                        .bind(line.quantity)
                        .bind(line.price_sold)
                        .bind(line.discounts[0])
                        .bind(line.discounts[1])
                        .bind(line.discounts[2])
                        .bind(line.discounts[3])
                        .bind(line.discounts[4])
                        .bind(line.discounts[5])
                        .execute(&mut *tx),
                )
                .await
                .map_err(failure)?;
            }
        }
        let mut stamps = vec![(SHADOW_STATE, written.len())];
        if !mode.skip_products {
            stamps.push((SHADOW_LINES_STATE, handed));
        }
        for (state, rows) in stamps {
            within(
                timeout,
                sqlx::query(watermark::MARK_OK_SQL)
                    .bind(state)
                    .bind(i64::try_from(rows).unwrap_or(i64::MAX))
                    .execute(&mut *tx),
            )
            .await
            .map_err(failure)?;
        }
    }
    within(timeout, tx.commit()).await.map_err(failure)?;
    Ok(Done {
        written,
        skipped,
        deferred,
        expenses: costs.len(),
        deleted,
    })
}

/// A Python int for an answer, a JSON number: exactly while it fits 64 bits,
/// else as the float it was read from (serde_json reads such an int as one),
/// which `int()` reads back.
pub(crate) fn int_json(key: &Int) -> Value {
    if let Some(n) = key.as_i64() {
        return Value::from(n);
    }
    if let Ok(n) = key.text().parse::<u64>() {
        return Value::from(n);
    }
    key.text()
        .parse::<f64>()
        .ok()
        .and_then(serde_json::Number::from_f64)
        .map_or_else(|| Value::String(key.text().to_owned()), Value::Number)
}

/// The whole batch: the plan, then one transaction, or, after a value
/// Postgres refuses, one transaction per order and one for the rest.
async fn write(
    pool: &PgPool,
    timeout: Duration,
    payloads: &[Value],
    mode: Mode,
) -> Result<Value, String> {
    let mut plan = plan(payloads, mode).map_err(|refused| refused.to_string())?;
    let mut done = Done::default();
    let mut groups: VecDeque<Group> = VecDeque::new();
    if !(plan.orders.is_empty() && plan.expenses.is_empty() && plan.listed.is_empty()) {
        groups.push_back(Group::all(&plan));
    }
    let mut one_by_one = false;
    while let Some(group) = groups.pop_front() {
        match write_group(pool, timeout, &plan, &group, mode).await {
            Ok(one) => {
                done.written.extend(one.written);
                done.skipped.extend(one.skipped);
                done.deferred += one.deferred;
                done.expenses += one.expenses;
                done.deleted.extend(one.deleted);
            }
            Err(Failure::Data(why)) if !one_by_one => {
                tracing::warn!(
                    "orders: a batch of {} order(s) was refused ({why}); writing it order by order",
                    plan.orders.len()
                );
                one_by_one = true;
                groups = Group::one_by_one(&plan);
            }
            Err(Failure::Data(why)) => match group.orders.first() {
                Some(&i) => {
                    let id = plan.orders[i].0.id;
                    tracing::error!("orders: order {id} refused by Postgres: {why}");
                    plan.refusals
                        .insert(Int::of_i128(i128::from(id)), POSTGRES_REFUSED.to_owned());
                }
                None => {
                    let ids: Vec<i32> = group
                        .expenses
                        .iter()
                        .map(|&i| plan.expenses[i].id)
                        .collect();
                    tracing::error!("orders: expense(s) {ids:?} refused by Postgres: {why}");
                }
            },
            Err(Failure::Other(error)) => return Err(error),
        }
    }
    // Logged once the transactions that deleted them have committed.
    for (id, order_id, _, amount) in &done.deleted {
        tracing::info!(
            "orders: expense {id} of order {order_id} deleted from the shadow, amount {amount}: \
             KeyCRM no longer lists it"
        );
    }
    let failed = plan.refusals.len() + plan.unidentified;
    Ok(json!({
        ANSWER_KEY: done.written.len() + done.skipped.len(),
        "written": done.written,
        "skipped_unchanged": done.skipped.len(),
        "deferred_to_full_sync": done.deferred,
        "failed": failed,
        "unparseable": plan.unparsed.len() + plan.unidentified,
        "refused": plan.refusals.keys().map(int_json).collect::<Vec<_>>(),
        "expenses": done.expenses,
        "expenses_deleted": done.deleted.len(),
    }))
}

#[cfg(test)]
mod tests {
    //! What the contract cannot say: the batch's rules, which only the
    //! harness holds to Python's writer; restated here so `cargo test`
    //! fails first.

    use super::*;

    fn order(id: Value) -> Value {
        json!({
            "id": id, "source_id": 4, "status_id": 1, "grand_total": 100.5,
            "ordered_at": "2026-01-02T03:04:05+04:00",
            "updated_at": "2026-01-02T03:04:05+04:00",
            "products": [{ "name": "x", "quantity": 1, "price_sold": 100.5 }],
        })
    }

    fn landed(payload: Value) -> (Header, Vec<Line>) {
        match parse(&payload, true) {
            Ok(Parse::Landed(header, lines)) => (*header, lines),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn what_raises_refuses_the_order_and_what_is_missing_drops_it() {
        let parse_of = |payload: Value| parse(&payload, true);
        assert_eq!(parse_of(json!("text")), Ok(Parse::Unparseable("payload")));
        assert_eq!(parse_of(json!({ "id": 1 })), Ok(Parse::Dropped));
        assert_eq!(
            parse_of(json!({ "id": 1, "ordered_at": 20260101 })),
            Ok(Parse::Unparseable("ordered_at"))
        );
        assert_eq!(
            parse_of(json!({ "id": 1, "ordered_at": "2026-01-01T00:00:00Z", "products": null })),
            Ok(Parse::Unparseable("products"))
        );
        assert_eq!(
            parse_of(json!({ "id": 1, "products": [{ "price_sold": null }] })),
            Ok(Parse::Unparseable("price_sold")),
            "a raise refuses the order even without ordered_at"
        );
        assert_eq!(
            parse_of(json!({ "id": "7", "ordered_at": "2026-01-01T00:00:00Z",
                "products": [{ "name": "x" }] })),
            Ok(Parse::Unparseable("id")),
            "a text id times 1000 plus a position raises"
        );
        assert_eq!(
            parse_of(json!({ "id": 1, "ordered_at": "2026-01-01T00:00:00Z", "buyer": 5 })),
            Ok(Parse::Unparseable("buyer"))
        );
        assert_eq!(
            parse_of(json!({ "id": 1, "ordered_at": "2026-01-01T00:00:00Z",
                "buyer": { "phone": 380 } })),
            Ok(Parse::Unparseable("buyer"))
        );
        assert_eq!(
            parse_of(json!({ "id": 1, "ordered_at": "2026-01-01T00:00:00Z",
                "status": "new" })),
            Ok(Parse::Unparseable("status"))
        );
        match parse_of(json!({ "id": 1, "ordered_at": "2026-01-01T00:00:00Z",
            "grand_total": "1_0" }))
        {
            Ok(Parse::Landed(header, _)) => assert_eq!(header.grand_total, 10.0),
            other => panic!("float('1_0') is 10.0 to Python: {other:?}"),
        }
        match parse_of(json!({ "id": 1, "ordered_at": "2026-01-01T00:00:00Z",
            "grand_total": "١٠" }))
        {
            Ok(Parse::Landed(header, _)) => assert_eq!(header.grand_total, 10.0),
            other => panic!("float('١٠') is 10.0 to Python: {other:?}"),
        }
    }

    #[test]
    fn the_defaults_are_pythons() {
        let (header, lines) = landed(json!({
            "ordered_at": "2026-01-02T03:04:05Z",
            "status": { "id": 5, "status_group_id": "2" },
            "buyer": { "name": "no id" },
            "manager": { "id": 3 },
            "promocode": "",
            "products": [{ "offer": { "sku": "A" } }],
        }));
        assert_eq!(header.id, json!(0));
        assert_eq!(header.status_id, json!(5));
        assert_eq!(
            header.status_group_id.map(|g| g.text().to_owned()),
            Some("2".to_owned())
        );
        assert_eq!(header.buyer_id, json!(0));
        assert_eq!(header.manager_id, json!(3));
        assert_eq!(header.promocode, Value::Null);
        assert_eq!(header.grand_total, 0.0);
        assert_eq!(lines[0].name, json!(UNKNOWN_NAME));
        assert_eq!(lines[0].quantity.text(), "1");
        assert_eq!(lines[0].product_id, json!(0));
        assert_eq!(lines[0].id, LineId::Int(0));
    }

    #[test]
    fn the_judgement_is_pythons() {
        let refused = |payload: Value| judge(&landed(payload).0).unwrap_err();
        let base = |extra: Value| {
            let mut payload = order(json!(1));
            payload
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            payload
        };
        assert_eq!(
            refused(base(json!({ "source_id": null }))),
            Judged::Refused(Field::SourceId, Reason::Null)
        );
        assert_eq!(
            refused(base(json!({ "id": 1.0 }))),
            Judged::Refused(Field::Id, Reason::NotInteger(PyType::Float))
        );
        assert_eq!(
            refused(base(json!({ "buyer": { "id": true } }))),
            Judged::Refused(Field::BuyerId, Reason::NotInteger(PyType::Bool))
        );
        // Python's words, `repr()` of the float named.
        let words = |extra: Value| refused(base(extra)).text();
        assert_eq!(
            words(json!({ "grand_total": 1e10 })),
            "grand_total=10000000000.0 does not fit NUMERIC(12,2): it must round to under 10^10"
        );
        assert_eq!(
            words(json!({ "grand_total": "nan" })),
            "grand_total=nan is not a finite number"
        );
        assert_eq!(
            words(json!({ "grand_total": "-Infinity" })),
            "grand_total=-inf is not a finite number"
        );
        assert_eq!(
            words(json!({ "source_id": "4" })),
            "source_id is a str, not an integer"
        );
        assert_eq!(
            words(json!({ "manager_comment": 5 })),
            "manager_comment is a int, not text"
        );
        assert_eq!(
            words(json!({ "promocode": [1] })),
            "promocode is a list, not text"
        );
        assert_eq!(
            words(json!({ "buyer": { "id": 2147483648_i64 } })),
            "buyer_id is outside its integer range"
        );
        assert_eq!(
            refused(base(json!({ "promocode": "a\u{0}" }))),
            Judged::Refused(Field::Promocode, Reason::Nul)
        );
        // A stamp without an offset: decided as UTC, sent in the local
        // zone, which is UTC here.
        let naive = judge(&landed(base(json!({ "updated_at": "2026-01-02T03:04:05" }))).0).unwrap();
        assert_eq!(
            naive.decided_updated_at,
            fromisoformat("2026-01-02T03:04:05+00:00").and_then(|at| at.instant())
        );
        assert_eq!(naive.updated_at, naive.decided_updated_at);
        // `-0.0` is Python's float.
        let minus_zero: Value = serde_json::from_str("-0.0").unwrap();
        assert_eq!(
            refused(base(json!({ "source_id": minus_zero }))),
            Judged::Refused(Field::SourceId, Reason::NotInteger(PyType::Float))
        );
        let row = judge(&landed(base(json!({ "grand_total": 2.675 }))).0).unwrap();
        assert_eq!(
            row.grand_total.to_string(),
            "2.68",
            "the shortest text, to the cent"
        );
    }

    #[test]
    fn a_batch_keeps_the_last_copy_where_the_first_stood_with_every_copys_lines() {
        let mut first = order(json!(7));
        first["products"] = json!([
            { "name": "a", "quantity": 1, "price_sold": 1 },
            { "name": "b", "quantity": 1, "price_sold": 1 },
        ]);
        let mut second = order(json!(7));
        second["grand_total"] = json!(5);
        second["products"] = json!([{ "name": "c", "quantity": 2, "price_sold": 2 }]);
        let plan = plan(&[first, order(json!(3)), second], Mode::default()).unwrap();
        let ids: Vec<i32> = plan.orders.iter().map(|(row, _)| row.id).collect();
        assert_eq!(ids, [7, 3]);
        assert_eq!(plan.orders[0].0.grand_total.to_string(), "5.00");
        let names: Vec<&str> = plan.orders[0].1.iter().map(|l| l.name.as_str()).collect();
        assert_eq!(names, ["a", "b", "c"], "the writer keeps one per id later");
    }

    #[test]
    fn a_refused_id_is_refused_in_every_copy_and_a_bad_line_refuses_its_order() {
        let mut bad = order(json!(7));
        bad["products"] = json!(null);
        let mut nameless = order(json!(8));
        nameless["products"] = json!([{ "name": null, "quantity": 1, "price_sold": 1 }]);
        let mut float_copy = order(json!(9.0));
        float_copy["products"] = json!([{ "name": "x", "quantity": 1, "price_sold": 1 }]);
        let plan = plan(
            &[order(json!(7)), bad, nameless, order(json!(9)), float_copy],
            Mode::default(),
        )
        .unwrap();
        assert!(plan.orders.is_empty(), "{:?}", plan.orders);
        let refused: Vec<&str> = plan.refusals.keys().map(Int::text).collect();
        assert_eq!(refused, ["7", "8", "9"]);
        assert_eq!(plan.unparsed.len(), 1);
    }

    #[test]
    fn expenses_python_cannot_walk_refuse_the_order() {
        let mut listed = order(json!(5));
        listed["expenses"] = json!([{ "id": 1 }, "x"]);
        let mut empty = order(json!(6));
        empty["expenses"] = json!({});
        let mut text = order(json!(7));
        text["expenses"] = json!("x");
        let plan = plan(&[listed, empty, text], Mode::default()).unwrap();
        let ids: Vec<i32> = plan.orders.iter().map(|(row, _)| row.id).collect();
        assert_eq!(ids, [6]);
        assert_eq!(plan.unparsed.len(), 2);
    }

    #[test]
    fn the_expenses_of_a_batch_are_pythons() {
        let with = |mut payload: Value, expenses: Value| {
            payload["expenses"] = expenses;
            payload
        };
        let mut too_large = order(json!(5));
        too_large["grand_total"] = json!(1e10);
        let mut undated = order(json!(6));
        undated["ordered_at"] = Value::Null;
        let mut unparseable = order(json!(7));
        unparseable["products"] = Value::Null;
        let batch = plan(
            &[
                with(too_large, json!([{ "id": 51, "amount": 1 }])),
                with(undated, json!([{ "id": 61, "amount": 2 }])),
                with(unparseable, json!([{ "id": 71, "amount": 3 }])),
                with(
                    order(json!(8)),
                    json!([{ "id": 81, "amount": "x" }, { "id": 82 }]),
                ),
                with(order(json!(9)), json!({})),
                with(order(json!(10)), json!([])),
            ],
            Mode::default(),
        )
        .unwrap();
        let ids: Vec<i32> = batch.expenses.iter().map(|row| row.id).collect();
        assert_eq!(ids, [51, 61, 82], "a refused header keeps its expenses");
        assert_eq!(batch.expenses[2].amount, Decimal::ZERO);
        assert_eq!(batch.listed.iter().copied().collect::<Vec<_>>(), [6, 8, 10]);
        assert_eq!(
            batch.all_listed.iter().copied().collect::<Vec<_>>(),
            [51, 61, 71, 81, 82]
        );

        let unhashable = with(order(json!(11)), json!([{ "id": [1], "amount": 1 }]));
        assert!(matches!(
            plan(&[order(json!(3)), unhashable], Mode::default()),
            Err(Refused::Raises { index: 1, .. })
        ));
        let mut far = order(json!(2_147_483_648_i64));
        far["ordered_at"] = Value::Null;
        assert!(matches!(
            plan(&[with(far, json!([]))], Mode::default()),
            Err(Refused::Gap(_))
        ));
    }

    #[test]
    fn one_by_one_each_order_takes_its_own_expenses_and_listing() {
        let with = |mut payload: Value, expenses: Value| {
            payload["expenses"] = expenses;
            payload
        };
        let mut undated = order(json!(6));
        undated["ordered_at"] = Value::Null;
        let plan = plan(
            &[
                with(order(json!(1)), json!([{ "id": 11, "amount": 1 }])),
                with(undated, json!([{ "id": 61, "amount": 1 }])),
                with(order(json!(2)), json!([{ "id": 21, "amount": 1 }])),
                order(json!(3)),
            ],
            Mode::default(),
        )
        .unwrap();
        let groups: Vec<(Vec<usize>, Vec<usize>, Vec<i32>)> = Group::one_by_one(&plan)
            .into_iter()
            .map(|g| (g.orders, g.expenses, g.listed.into_iter().collect()))
            .collect();
        assert_eq!(
            groups,
            [
                (vec![0], vec![0], vec![1]),
                (vec![1], vec![2], vec![2]),
                (vec![2], vec![], vec![]),
                (vec![], vec![1], vec![6]),
            ]
        );
    }

    #[test]
    fn the_decision_is_pythons() {
        let at = |text: &str| Some(fromisoformat(text).unwrap().instant().unwrap());
        let row = |id, updated: Option<NaiveDateTime>| OrderRow {
            id,
            source_id: 1,
            status_id: 1,
            status_group_id: None,
            grand_total: Decimal::ZERO,
            ordered_at: updated,
            created_at: None,
            updated_at: updated,
            decided_updated_at: updated,
            buyer_id: None,
            manager_id: None,
            manager_comment: None,
            promocode: None,
            discounts: [None; 4],
            discount_data: None,
        };
        let noon = at("2026-01-01T12:00:00+00:00");
        let later = at("2026-01-01T13:00:00+00:00");
        let rows = [
            row(1, noon),
            row(2, later),
            row(3, None),
            row(4, noon),
            row(5, noon),
        ];
        let refs: Vec<&OrderRow> = rows.iter().collect();
        let stored: HashMap<i32, Option<NaiveDateTime>> =
            [(1, noon), (2, noon), (3, noon), (4, None)]
                .into_iter()
                .collect();
        assert_eq!(
            decide(&refs, &stored, Mode::default()),
            (vec![1, 3, 4], vec![1, 3], 0)
        );
        let forced = Mode {
            force_update: true,
            skip_products: false,
        };
        assert_eq!(
            decide(&refs, &stored, forced),
            (vec![0, 1, 3, 4], vec![3], 0)
        );
        let refresh = Mode {
            force_update: true,
            skip_products: true,
        };
        assert_eq!(decide(&refs, &stored, refresh), (vec![0, 1, 3], vec![3], 1));
    }

    #[test]
    fn the_statements_name_the_tables_they_are_given() {
        let upsert = upsert_sql(SHADOW_TABLE);
        assert!(upsert.starts_with("\nINSERT INTO bronze.orders_rust\n"));
        assert!(
            upsert
                .contains("COALESCE(EXCLUDED.manager_comment, bronze.orders_rust.manager_comment)")
        );
        assert!(
            lines_insert_sql(SHADOW_LINES)
                .starts_with("\nINSERT INTO bronze.order_products_rust\n")
        );
        assert!(lines_delete_sql(SHADOW_LINES).contains(SHADOW_LINES));
        assert!(stored_sql(SHADOW_TABLE).contains(SHADOW_TABLE));
    }
}
