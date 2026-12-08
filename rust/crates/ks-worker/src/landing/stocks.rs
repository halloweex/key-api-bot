//! Chain 1's stock levels in Rust (the plan, revision 4, К2), and the one
//! record nothing can rebuild: the movements they imply. KeyCRM serves
//! current stock and keeps no history, so a movement not written when the
//! level changes is gone. A batch is deduplicated as
//! `core.pg_inventory_write._deduplicated` does it, judged as
//! `stock_refusal` judges it, and written as `upsert_stocks` writes it:
//! the previous levels read, `core.landing_rows.plan_stock_movements`
//! applied, the levels upserted and the movements inserted, in one
//! transaction. Into the shadows beside the live tables, [`SHADOW_TABLE`]
//! and [`SHADOW_MOVEMENTS`], reading the previous levels from the shadow and
//! the products from the offers' shadow, with an allocator of their own
//! ([`MOVEMENT_SEQUENCE`]). And, once a person has switched the landing to
//! the worker (К2 step 4), into the live tables themselves ([`ship_live`]),
//! reading the live levels and offers and drawing from the live allocator
//! ([`LIVE_SEQUENCE`]), whose writer the worker then is. Both writes take
//! one body (`land`), so the delta is computed in one place.
//!
//! PYTHON'S VALUES, NOT JSON'S
//!
//! Python plans the movements on the payload's raw values and asyncpg sends
//! them afterwards, so both are reproduced here. A quantity of 3.0 equals a
//! stored 3 and moves nothing; 2.5 against 1 is a `stock_in` of 1.5, sent
//! as 1, because asyncpg's int4 encoder truncates; `true` is 1. An id is
//! looked up as Python's dict looks it up: 5.0 finds offer 5, 5.5 finds
//! nothing and is a new offer.
//!
//! THE BATCH
//!
//! - One row per id, the later payload's, in the order of the last
//!   occurrence. Ids that cannot be a dict key (a list, an object) come after
//!   them. Every row that is not an object, or has no id, falls under one
//!   key.
//! - A row Postgres would refuse is skipped and logged. That is a row that is
//!   not an object, or an id, quantity or reserve asyncpg cannot send as int4.
//!   A quantity or reserve that is absent is 0, but a null one is refused. So
//!   is a SKU that is not text, or a price or cost that is not a number that
//!   fits `NUMERIC(12,2)`. A batch with nothing left writes nothing.
//! - Prices are `Decimal(value)`: a whole number as it is, a float by its
//!   binary value, a boolean as 0 or 1, text as the number it spells (the
//!   spaces around it stripped, every underscore dropped, an exponent read),
//!   rounded half away from zero to the cent.
//!
//! WHERE RUST DOES OTHERWISE
//!
//! - JSON that Python's `json` reads and serde_json does not (`NaN`,
//!   `Infinity`, a number past a double's range such as `1e400`, a lone
//!   surrogate, nesting deeper than 128): Python skips the row and writes
//!   the rest, and here the file is refused.
//! - A price Python stores and rust_decimal cannot hold: text Python reads
//!   as NaN, or a list of three, which `Decimal` reads as a (sign, digits,
//!   exponent) tuple. Python writes it, and here the batch is refused. So is
//!   a price written as text outside ASCII, whose digits and spaces only
//!   Python reads.
//! - What asyncpg refuses at the execute, after the refusals let it through:
//!   a price written with more than 16 383 decimal places, or a quantity
//!   whose change from the stored one does not fit int4. Python writes such
//!   a batch row by row, each row in a transaction of its own, and skips the
//!   one asyncpg refuses; here the batch is refused.
//!
//! All are loud, none writes a row Python does not, and the harness pins
//! them. KeyCRM serves its numbers as JSON numbers. A batch the port
//! refuses is written by Python when the landing is switched, as every
//! refused live batch is.
//!
//! THE LIVE WRITE
//!
//! Python's transaction also claims the inventory chain's six owner rows
//! (`offers::OWNED`), which the shadow leaves out and the live write checks
//! instead (`k2_live::owned`): the worker may write no row of
//! `meta.chain_watermarks`. Nothing else: no statement timeout, no lock on
//! what it reads, no state row, no derivation signal. A movement takes its
//! id from the live allocator, put above every stored id first, as Python's
//! does: `app.stock_movements` has one writer at a time, the landing's
//! switch says which. Python's row-by-row retry on a data error is
//! reachable only from the batches named above, which the port refuses
//! whole, and a write that fails here rolls back and is refused whole too:
//! Python then writes the batch, its retry included.

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::sync::LazyLock;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ks_core::pg::{PgError, within};
use ks_core::watermark;
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Value, json};
use sqlx::encode::IsNull;
use sqlx::error::BoxDynError;
use sqlx::postgres::{PgArgumentBuffer, PgTypeInfo};
use sqlx::{PgPool, Postgres, Row, Transaction};

use super::offers;
use crate::k2_live;
use crate::py::{self, DecimalText};

/// The live tables (chain 1): Python's, and the worker's once a person has
/// switched the landing to it (`executor:k2:stocks`).
pub const LIVE_TABLE: &str = "bronze.offer_stocks";
pub const LIVE_MOVEMENTS: &str = "app.stock_movements";
/// The live allocator of movement ids (revision 0030), which the live write
/// draws from as Python's does.
pub const LIVE_SEQUENCE: &str = "app.stock_movements_id_seq";
/// The batch's one instant, read from the database as Python reads it.
pub const NOW_SQL: &str = "SELECT now()";
/// The shadows: the live names with `_rust`, as the other К2 shadows are.
pub const SHADOW_TABLE: &str = "bronze.offer_stocks_rust";
pub const SHADOW_MOVEMENTS: &str = "app.stock_movements_rust";
/// The shadow's own allocator of movement ids. The live sequence is never
/// touched: a second writer on it would give one movement two names.
pub const MOVEMENT_SEQUENCE: &str = "app.stock_movements_rust_id_seq";
/// The shadows' row in `meta.mirror_state`.
pub const SHADOW_STATE: &str = "rust_shadow.bronze.offer_stocks";
/// `_write_stock_rows`' upsert columns, in order.
pub const STOCK_COLUMNS: [&str; 7] = [
    "id",
    "sku",
    "price",
    "purchased_price",
    "quantity",
    "reserve",
    "mirrored_at",
];
/// `core.landing_rows.STOCK_MOVEMENT_COLUMNS`, then `recorded_at` and
/// `source`.
pub const MOVEMENT_COLUMNS: [&str; 10] = [
    "offer_id",
    "product_id",
    "movement_type",
    "quantity_before",
    "quantity_after",
    "delta",
    "reserve_before",
    "reserve_after",
    "recorded_at",
    "source",
];
/// `core.pg_inventory_write.MOVEMENT_SOURCE`.
pub const MOVEMENT_SOURCE: &str = "sync";
/// The four verdicts (`core.landing_rows.MOVEMENT_*`).
pub const MOVEMENT_INITIAL: &str = "initial";
pub const MOVEMENT_IN: &str = "stock_in";
pub const MOVEMENT_OUT: &str = "stock_out";
pub const MOVEMENT_RESERVE: &str = "reserve_change";
/// The money columns' `NUMERIC(12,2)`.
pub const MONEY: (u32, u32) = (12, 2);
/// asyncpg's `MAX_DSCALE`: a decimal with more places than this is a data
/// error at the execute, not a refusal.
pub const MAX_DSCALE: i64 = 16_383;
/// The answer's keys: the stock step's count, and its failure.
pub const ANSWER_KEY: &str = "stocks";
pub const ERROR_KEY: &str = "stocks_error";

/// Which part of a row a refusal is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Row,
    Id,
    Quantity,
    Reserve,
    Sku,
    Price,
    PurchasedPrice,
}

impl Field {
    /// The column `stock_refusal` names, or `row`.
    pub fn name(self) -> &'static str {
        match self {
            Field::Row => "row",
            Field::Id => "id",
            Field::Quantity => "quantity",
            Field::Reserve => "reserve",
            Field::Sku => "sku",
            Field::Price => "price",
            Field::PurchasedPrice => "purchased_price",
        }
    }
}

/// Why it is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    NotAnObject,
    Null,
    NotInteger,
    OutOfRange,
    NotText,
    Nul,
    NotANumber,
    TooLarge,
}

/// A row this port does not write, and why.
#[derive(Clone, Debug, PartialEq)]
pub struct Refusal {
    pub index: usize,
    pub id: Value,
    pub field: Field,
    pub reason: Reason,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "stock row {} (id {}): {} {:?}",
            self.index,
            self.id,
            self.field.name(),
            self.reason
        )
    }
}

/// A number as Python's `json` reads it: an int or a float. A boolean is
/// an int.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Num {
    Int(i128),
    Float(f64),
}

impl Num {
    /// The number a JSON value is to Python, if it is one.
    pub fn of(value: &Value) -> Option<Num> {
        match value {
            Value::Bool(value) => Some(Num::Int(i128::from(*value))),
            Value::Number(number) => Some(if let Some(integer) = number.as_i64() {
                Num::Int(i128::from(integer))
            } else if let Some(integer) = number.as_u64() {
                Num::Int(i128::from(integer))
            } else {
                Num::Float(number.as_f64().unwrap_or(f64::NAN))
            }),
            _ => None,
        }
    }

    /// Python's `==` between two numbers: exact, across int and float.
    pub fn equals(self, other: Num) -> bool {
        match (self, other) {
            (Num::Int(a), Num::Int(b)) => a == b,
            (Num::Float(a), Num::Float(b)) => a == b,
            (Num::Int(i), Num::Float(f)) | (Num::Float(f), Num::Int(i)) => integral(f) == Some(i),
        }
    }

    fn positive(self) -> bool {
        match self {
            Num::Int(i) => i > 0,
            Num::Float(f) => f > 0.0,
        }
    }

    fn negative(self) -> bool {
        match self {
            Num::Int(i) => i < 0,
            Num::Float(f) => f < 0.0,
        }
    }

    /// `self - stored`, as Python computes it.
    fn minus(self, stored: i32) -> Num {
        match self {
            Num::Int(i) => Num::Int(i - i128::from(stored)),
            Num::Float(f) => Num::Float(f - f64::from(stored)),
        }
    }

    /// asyncpg's int4 encoder: an int as it is, a float truncated, then
    /// int4's range.
    pub fn int4(self) -> Result<i32, Reason> {
        match self {
            Num::Int(i) => i32::try_from(i).map_err(|_| Reason::OutOfRange),
            Num::Float(f) => {
                let truncated = f.trunc();
                if (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&truncated) {
                    // In range and whole, so the cast is exact.
                    Ok(truncated as i32)
                } else {
                    Err(Reason::OutOfRange)
                }
            }
        }
    }
}

/// The integer a float equals exactly, if it is whole and in i128's range.
fn integral(f: f64) -> Option<i128> {
    if f.is_finite() && f.fract() == 0.0 && f.abs() < 1.7e38 {
        // Whole and in range, so the cast is exact.
        Some(f as i128)
    } else {
        None
    }
}

/// A dict key as Python hashes it: numbers equal across int and float.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Key {
    None,
    Int(i128),
    Float(u64),
    Text(String),
}

/// A value as a Python dict key, or `None` for one no dict can hold (a
/// list, an object): what `_stock_id` keys a row by, and what
/// `stored_expenses` keys an order expense by (`landing::orders::expenses`).
pub fn dict_key(value: Option<&Value>) -> Option<Key> {
    match value {
        None | Some(Value::Null) => Some(Key::None),
        Some(Value::String(text)) => Some(Key::Text(text.clone())),
        Some(Value::Array(_) | Value::Object(_)) => None,
        Some(value) => Num::of(value).map(|num| match num {
            Num::Int(i) => Key::Int(i),
            Num::Float(f) => integral(f).map_or(Key::Float(f.to_bits()), Key::Int),
        }),
    }
}

/// `_stock_id`'s key, or `None` for an id no dict can hold.
fn key_of(stock: &Value) -> Option<Key> {
    let Value::Object(fields) = stock else {
        return Some(Key::None);
    };
    dict_key(fields.get("id"))
}

/// `_deduplicated`: one row per key, the last one given, in the order of
/// the last occurrence; the rows no dict can key after them, as given.
pub fn deduplicated(stocks: &[Value]) -> Vec<(usize, Value)> {
    let keys: Vec<Option<Key>> = stocks.iter().map(key_of).collect();
    let mut last: HashMap<&Key, usize> = HashMap::new();
    for (index, key) in keys.iter().enumerate() {
        if let Some(key) = key {
            last.insert(key, index);
        }
    }
    let mut kept: Vec<(usize, Value)> = keys
        .iter()
        .enumerate()
        .filter(|(index, key)| key.as_ref().is_some_and(|key| last[key] == *index))
        .map(|(index, _)| (index, stocks[index].clone()))
        .collect();
    kept.extend(
        keys.iter()
            .enumerate()
            .filter(|(_, key)| key.is_none())
            .map(|(index, _)| (index, stocks[index].clone())),
    );
    kept
}

/// A row `stock_refusal` lets through: the values asyncpg sends, and the
/// raw numbers the plan reads.
#[derive(Clone, Debug, PartialEq)]
pub struct StockRow {
    pub id: i32,
    pub sku: Option<String>,
    pub price: Option<Money>,
    pub purchased_price: Option<Money>,
    pub quantity: i32,
    pub reserve: i32,
    /// `stock.get("id")`, `stock.get("quantity", 0)` and
    /// `stock.get("reserve", 0)` as Python's plan reads them.
    pub raw_id: Num,
    pub raw_quantity: Num,
    pub raw_reserve: Num,
}

/// `stock_refusal`, for the row at `index`: the row, the id, the quantity,
/// the reserve, the SKU, the price, the cost.
pub fn bind(index: usize, stock: &Value) -> Result<StockRow, Refusal> {
    let id_value = match stock {
        Value::Object(fields) => fields.get("id").cloned().unwrap_or(Value::Null),
        _ => Value::Null,
    };
    let refuse = |field, reason| Refusal {
        index,
        id: id_value.clone(),
        field,
        reason,
    };
    let Value::Object(fields) = stock else {
        return Err(refuse(Field::Row, Reason::NotAnObject));
    };
    let integer = |key: &str, field: Field| -> Result<(i32, Num), Refusal> {
        let num = match fields.get(key) {
            // `stock.get(key, 0)`: only the id has no default.
            None if field != Field::Id => Num::Int(0),
            None | Some(Value::Null) => return Err(refuse(field, Reason::Null)),
            Some(value) => Num::of(value).ok_or(refuse(field, Reason::NotInteger))?,
        };
        Ok((num.int4().map_err(|reason| refuse(field, reason))?, num))
    };
    let (id, raw_id) = integer("id", Field::Id)?;
    let (quantity, raw_quantity) = integer("quantity", Field::Quantity)?;
    let (reserve, raw_reserve) = integer("reserve", Field::Reserve)?;
    let sku = match fields.get("sku") {
        None | Some(Value::Null) => None,
        Some(Value::String(sku)) if sku.contains('\0') => {
            return Err(refuse(Field::Sku, Reason::Nul));
        }
        Some(Value::String(sku)) => Some(sku.clone()),
        Some(_) => return Err(refuse(Field::Sku, Reason::NotText)),
    };
    let price = money(fields.get("price")).map_err(|reason| refuse(Field::Price, reason))?;
    let purchased_price = money(fields.get("purchased_price"))
        .map_err(|reason| refuse(Field::PurchasedPrice, reason))?;
    Ok(StockRow {
        id,
        sku,
        price,
        purchased_price,
        quantity,
        reserve,
        raw_id,
        raw_quantity,
        raw_reserve,
    })
}

/// A money column's value as asyncpg sends it and Postgres keeps it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Money {
    /// The exact number rounded half away from zero to the cent, as
    /// Postgres rounds what asyncpg sends.
    Cents(Decimal),
    /// NaN, which `_money_refusal` lets through and `NUMERIC` stores.
    NaN,
    /// A number written with more than [`MAX_DSCALE`] places, which
    /// `_money_refusal` lets through and asyncpg's encoder refuses: a data
    /// error at the execute, which costs its row, written alone, and never
    /// the rest (`upsert_stocks`' retry row by row). Never sent. The cents
    /// are what `_cents` compares (an order expense's amount).
    PastAsyncpg(Decimal),
}

/// `NUMERIC`'s binary NaN: no digits, weight 0, the NaN sign, scale 0.
const NUMERIC_NAN: [u8; 8] = [0, 0, 0, 0, 0xC0, 0, 0, 0];

impl sqlx::Type<Postgres> for Money {
    fn type_info() -> PgTypeInfo {
        <Decimal as sqlx::Type<Postgres>>::type_info()
    }
}

impl sqlx::Encode<'_, Postgres> for Money {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        match self {
            Money::Cents(cents) => {
                <Decimal as sqlx::Encode<'_, Postgres>>::encode_by_ref(cents, buf)
            }
            Money::NaN => {
                buf.extend_from_slice(&NUMERIC_NAN);
                Ok(IsNull::No)
            }
            Money::PastAsyncpg(_) => Err("a number past asyncpg's places is never sent".into()),
        }
    }
}

/// `_money_refusal` for `NUMERIC(12,2)`, and the value Postgres stores
/// ([`Money`]).
pub fn money(value: Option<&Value>) -> Result<Option<Money>, Reason> {
    let limit = Decimal::from(10_i64.pow(MONEY.0 - MONEY.1));
    let (exact, past_asyncpg) = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(text)) => match python_decimal(text)? {
            Exact::NaN => return Ok(Some(Money::NaN)),
            Exact::Number {
                value,
                past_asyncpg,
            } => (value, past_asyncpg),
        },
        // `Decimal((sign, digits, exponent))`: a list of three is read as
        // that tuple. Any other list is refused.
        Some(Value::Array(items)) if items.len() == 3 => match tuple_decimal(items)? {
            Exact::NaN => return Ok(Some(Money::NaN)),
            Exact::Number {
                value,
                past_asyncpg,
            } => (value, past_asyncpg),
        },
        Some(Value::Array(_) | Value::Object(_)) => return Err(Reason::NotANumber),
        Some(value) => match Num::of(value).ok_or(Reason::NotANumber)? {
            Num::Int(i) if i.unsigned_abs() >= 10_u128.pow(MONEY.0 - MONEY.1) => {
                return Err(Reason::TooLarge);
            }
            Num::Int(i) => (Decimal::from_i128_with_scale(i, 0), false),
            Num::Float(f) if f.abs() >= 1e10 => return Err(Reason::TooLarge),
            // The float's binary value. Below a hundredth of a cent the two
            // agree on zero.
            Num::Float(f) => (Decimal::from_f64_retain(f).unwrap_or(Decimal::ZERO), false),
        },
    };
    let cents = exact.round_dp_with_strategy(MONEY.1, RoundingStrategy::MidpointAwayFromZero);
    if cents.abs() >= limit {
        return Err(Reason::TooLarge);
    }
    Ok(Some(if past_asyncpg {
        Money::PastAsyncpg(cents)
    } else {
        Money::Cents(cents)
    }))
}

/// What `Decimal(value)` is before `_money_refusal`'s rounding: NaN, or a
/// number (its leading digits, [`python_decimal`]) and whether asyncpg's
/// encoder refuses its places.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Exact {
    NaN,
    Number { value: Decimal, past_asyncpg: bool },
}

/// `Decimal((sign, digits, exponent))` of a list of three, as CPython's C
/// `_decimal` reads one (`dectuple_as_str`): a sign of 0 or 1, an exponent
/// that is an int or `F` (an infinity), `n` or `N` (NaN), and digits 0..9,
/// a boolean an int throughout; any other shape raises `ValueError`, which
/// `_money_refusal` refuses. The number is then the text it spells.
fn tuple_decimal(items: &[Value]) -> Result<Exact, Reason> {
    let int = |value: &Value| match value {
        Value::Bool(value) => Some(i128::from(*value)),
        Value::Number(number) => number
            .as_i64()
            .map(i128::from)
            .or_else(|| number.as_u64().map(i128::from)),
        _ => None,
    };
    let sign = match int(&items[0]) {
        Some(0) => "+",
        Some(1) => "-",
        _ => return Err(Reason::NotANumber),
    };
    // `PyLong_AsSsize_t`: past it, OverflowError, refused as well.
    let exponent = match &items[2] {
        Value::String(special) if special == "F" => None,
        Value::String(special) if special == "n" || special == "N" => {
            // The digits are still read, and refused when they are not digits.
            digits_of(&items[1], int)?;
            return Ok(Exact::NaN);
        }
        value => Some(
            int(value)
                .filter(|exponent| i64::try_from(*exponent).is_ok())
                .ok_or(Reason::NotANumber)?,
        ),
    };
    let digits = digits_of(&items[1], int)?;
    let Some(exponent) = exponent else {
        return Err(Reason::TooLarge);
    };
    match python_decimal(&format!("{sign}{digits}E{exponent}"))? {
        Exact::NaN => Err(Reason::NotANumber),
        number => Ok(number),
    }
}

/// The coefficient of a decimal tuple: a list of the digits 0..9.
fn digits_of(value: &Value, int: impl Fn(&Value) -> Option<i128>) -> Result<String, Reason> {
    let Value::Array(digits) = value else {
        return Err(Reason::NotANumber);
    };
    digits
        .iter()
        .map(|digit| match int(digit) {
            Some(digit @ 0..=9) => Ok(char::from(b'0' + u8::try_from(digit).unwrap_or(0))),
            _ => Err(Reason::NotANumber),
        })
        .collect()
}

/// `Decimal(text)` as Python 3.14's C decimal reads it: the shared parse,
/// [`py::decimal_text`] (the spaces around stripped, every underscore
/// dropped wherever it stands, a Unicode digit read as its ASCII one,
/// measured on the interpreter). Then `_money_refusal`'s verdict on its
/// magnitude, and asyncpg's limit on decimal places.
fn python_decimal(text: &str) -> Result<Exact, Reason> {
    let number = match py::decimal_text(text) {
        DecimalText::Number(number) => number,
        DecimalText::NaN { .. } => return Ok(Exact::NaN),
        DecimalText::Infinity { .. } => return Err(Reason::TooLarge),
        DecimalText::Invalid => return Err(Reason::NotANumber),
    };
    let (negative, whole, fraction) = (number.negative, &number.whole, &number.fraction);
    let exponent: i64 = match &number.exponent {
        None => 0,
        Some(exponent) => {
            let negative = exponent.starts_with('-');
            let magnitude = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            // Past i64 is past anything Python's context holds, either way.
            let magnitude: i64 = magnitude.parse().unwrap_or(i64::MAX / 4);
            if negative { -magnitude } else { magnitude }
        }
    };
    // Python's exponent: the one written, less the places after the point.
    let places = i64::try_from(fraction.len()).unwrap_or(i64::MAX / 4);
    let python_exponent = exponent.saturating_sub(places);
    let all = format!("{whole}{fraction}");
    let significant = all.trim_start_matches('0');
    let length = i64::try_from(significant.len()).unwrap_or(i64::MAX / 4);
    // `adjusted()`: the leading digit's power of ten; a zero's is its
    // exponent, so `0e10` does not fit either.
    let adjusted = if significant.is_empty() {
        python_exponent
    } else {
        python_exponent.saturating_add(length - 1)
    };
    if adjusted >= i64::from(MONEY.0 - MONEY.1) {
        return Err(Reason::TooLarge);
    }
    // asyncpg refuses to send it, and Python then writes the batch row by
    // row, each in a transaction of its own.
    let past_asyncpg = python_exponent < -MAX_DSCALE;
    // Under a ten-thousandth it rounds to no cents, whatever its sign.
    if significant.is_empty() || adjusted < -4 {
        return Ok(Exact::Number {
            value: Decimal::ZERO,
            past_asyncpg,
        });
    }
    // The leading digits down to 10^-28, at most 28 of them: what is dropped
    // lies far below the half cent that decides the rounding, and dropping
    // it toward zero cannot carry the value across it.
    let keep = significant
        .len()
        .min(28)
        .min(usize::try_from(adjusted + 29).unwrap_or(0));
    let last = python_exponent + (length - i64::try_from(keep).unwrap_or(0));
    let mut value = Decimal::from_str(&significant[..keep]).map_err(|_| Reason::NotANumber)?;
    if last < 0 {
        value
            .set_scale(u32::try_from(-last).map_err(|_| Reason::NotANumber)?)
            .map_err(|_| Reason::NotANumber)?;
    } else {
        for _ in 0..last {
            value = value.checked_mul(Decimal::TEN).ok_or(Reason::TooLarge)?;
        }
    }
    Ok(Exact::Number {
        value: if negative { -value } else { value },
        past_asyncpg,
    })
}

/// One movement, as `plan_stock_movements` plans it and asyncpg sends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Movement {
    pub offer_id: i32,
    pub product_id: Option<i32>,
    pub movement_type: &'static str,
    pub quantity_before: i32,
    pub quantity_after: i32,
    pub delta: i32,
    pub reserve_before: i32,
    pub reserve_after: i32,
}

/// `core.landing_rows.plan_stock_movements`, on the raw values, against
/// the stored levels and products, both keyed by id.
pub fn plan(
    rows: &[StockRow],
    current: &HashMap<i32, (i32, i32)>,
    products: &HashMap<i32, Option<i32>>,
) -> Result<Vec<Movement>, Reason> {
    let mut movements = Vec::new();
    for row in rows {
        // `current.get(offer_id)`: a dict of ints finds a float that equals
        // one, and nothing else.
        let found = match row.raw_id {
            Num::Int(i) => i32::try_from(i).ok(),
            Num::Float(f) => integral(f).and_then(|i| i32::try_from(i).ok()),
        };
        let old = found.and_then(|id| current.get(&id).copied());
        let product_id = found.and_then(|id| products.get(&id).copied().flatten());
        let (qty, rsv) = (row.raw_quantity, row.raw_reserve);
        let planned = match old {
            None if qty.positive() || rsv.positive() => Some((
                MOVEMENT_INITIAL,
                0,
                qty.int4()?,
                qty.int4()?,
                0,
                rsv.int4()?,
            )),
            None => None,
            Some((old_qty, old_rsv))
                if !qty.equals(Num::Int(i128::from(old_qty)))
                    || !rsv.equals(Num::Int(i128::from(old_rsv))) =>
            {
                let delta = qty.minus(old_qty);
                let kind = if delta.negative() {
                    MOVEMENT_OUT
                } else if !delta.equals(Num::Int(0)) {
                    MOVEMENT_IN
                } else {
                    MOVEMENT_RESERVE
                };
                Some((
                    kind,
                    old_qty,
                    qty.int4()?,
                    delta.int4()?,
                    old_rsv,
                    rsv.int4()?,
                ))
            }
            Some(_) => None,
        };
        if let Some((kind, before, after, delta, reserve_before, reserve_after)) = planned {
            movements.push(Movement {
                offer_id: row.id,
                product_id,
                movement_type: kind,
                quantity_before: before,
                quantity_after: after,
                delta,
                reserve_before,
                reserve_after,
            });
        }
    }
    Ok(movements)
}

/// The batch as Python handles it: deduplicated, then every row judged,
/// the rows `stock_refusal` refuses set aside to be said.
pub fn rows(stocks: &[Value]) -> (Vec<StockRow>, Vec<Refusal>) {
    let mut kept = Vec::new();
    let mut skipped = Vec::new();
    for (index, stock) in deduplicated(stocks) {
        match bind(index, &stock) {
            Ok(row) => kept.push(row),
            Err(refusal) => skipped.push(refusal),
        }
    }
    (kept, skipped)
}

/// The upsert, for `table`: `_upsert` with the table named.
pub fn upsert_sql(table: &str) -> String {
    let placeholders: Vec<String> = (1..=STOCK_COLUMNS.len()).map(|i| format!("${i}")).collect();
    let updates: Vec<String> = STOCK_COLUMNS
        .iter()
        .filter(|column| **column != "id")
        .map(|column| format!("{column} = EXCLUDED.{column}"))
        .collect();
    format!(
        "INSERT INTO {table} ({}) VALUES ({}) ON CONFLICT (id) DO UPDATE SET {}",
        STOCK_COLUMNS.join(", "),
        placeholders.join(", "),
        updates.join(", "),
    )
}

/// The movements' insert, for `table`: `_insert` with the table named.
pub fn movements_sql(table: &str) -> String {
    let placeholders: Vec<String> = (1..=MOVEMENT_COLUMNS.len())
        .map(|i| format!("${i}"))
        .collect();
    format!(
        "INSERT INTO {table} ({}) VALUES ({})",
        MOVEMENT_COLUMNS.join(", "),
        placeholders.join(", ")
    )
}

/// `_ensure_movement_id_floor`, for `table` and its `sequence`: Python's
/// text with both named.
pub fn floor_sql(table: &str, sequence: &str) -> String {
    format!(
        "SELECT setval('{sequence}', GREATEST(  (SELECT COALESCE(MAX(id), 0) FROM {table}),  \
         (SELECT last_value FROM {sequence})), true)"
    )
}

/// `_write_stock_rows`' read of the previous levels, from `table`.
pub fn levels_sql(table: &str) -> String {
    format!("SELECT id, quantity, reserve FROM {table}")
}

/// `_write_stock_rows`' read of the offer→product map, from `table`.
pub fn products_sql(table: &str) -> String {
    format!("SELECT id, product_id FROM {table}")
}

static SHADOW_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(SHADOW_TABLE));
static SHADOW_INSERT: LazyLock<String> = LazyLock::new(|| movements_sql(SHADOW_MOVEMENTS));
static SHADOW_FLOOR: LazyLock<String> =
    LazyLock::new(|| floor_sql(SHADOW_MOVEMENTS, MOVEMENT_SEQUENCE));
static SHADOW_LEVELS: LazyLock<String> = LazyLock::new(|| levels_sql(SHADOW_TABLE));
static SHADOW_PRODUCTS: LazyLock<String> = LazyLock::new(|| products_sql(offers::SHADOW_TABLE));

/// The live tables' statements, made once, as the shadows' are.
static LIVE_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(LIVE_TABLE));
static LIVE_INSERT: LazyLock<String> = LazyLock::new(|| movements_sql(LIVE_MOVEMENTS));
static LIVE_FLOOR: LazyLock<String> = LazyLock::new(|| floor_sql(LIVE_MOVEMENTS, LIVE_SEQUENCE));
static LIVE_LEVELS: LazyLock<String> = LazyLock::new(|| levels_sql(LIVE_TABLE));
static LIVE_PRODUCTS: LazyLock<String> = LazyLock::new(|| products_sql(offers::LIVE_TABLE));

/// `_write_stock_rows`' five statements for one set of tables: the levels
/// and the products read, the levels' upsert, the allocator's floor and the
/// movements' insert.
struct Statements {
    levels: &'static str,
    products: &'static str,
    upsert: &'static str,
    floor: &'static str,
    insert: &'static str,
}

impl Statements {
    /// The shadows', the offers' shadow and the shadow's own allocator.
    fn shadow() -> Statements {
        Statements {
            levels: SHADOW_LEVELS.as_str(),
            products: SHADOW_PRODUCTS.as_str(),
            upsert: SHADOW_UPSERT.as_str(),
            floor: SHADOW_FLOOR.as_str(),
            insert: SHADOW_INSERT.as_str(),
        }
    }

    /// The live tables', the live offers and the live allocator.
    fn live() -> Statements {
        Statements {
            levels: LIVE_LEVELS.as_str(),
            products: LIVE_PRODUCTS.as_str(),
            upsert: LIVE_UPSERT.as_str(),
            floor: LIVE_FLOOR.as_str(),
            insert: LIVE_INSERT.as_str(),
        }
    }
}

/// The batch into the shadows, then their state row: `{"stocks": n}` or
/// `{"stocks_error": why}`.
pub async fn ship_shadow(pool: &PgPool, timeout: Duration, stocks: &[Value]) -> Value {
    match write(pool, timeout, stocks).await {
        Ok(written) => json!({ ANSWER_KEY: written }),
        Err(error) => refused(pool, timeout, &error).await,
    }
}

/// К2 step 4: the batch into the live tables, as
/// `pg_inventory_write.upsert_stocks` writes it — one transaction: the owner
/// rows, then `_write_stock_rows` on the live levels, offers and allocator
/// (`land`); no state row — and the step's answer, `{"stocks": n}`, `n` the
/// rows written once the batch is deduplicated. A row Python skips is
/// skipped and said here. A batch with none kept writes nothing, the owner
/// rows unchecked, as Python's writer returns before its transaction. A
/// value asyncpg or Postgres refuses ([`Stop::Data`]) rolls the batch back,
/// and it is written row by row, each row in a transaction of its own with
/// its own read of the previous state, the row refused skipped and said, as
/// Python's retry writes it. A write that fails otherwise is refused whole,
/// what it began rolled back, for Python to write itself.
pub async fn ship_live(pool: &PgPool, timeout: Duration, stocks: &[Value]) -> Value {
    let (rows, skipped) = rows(stocks);
    for refusal in &skipped {
        tracing::error!("inventory: {refusal}; not written");
    }
    if rows.is_empty() {
        return json!({ ANSWER_KEY: 0 });
    }
    let live =
        |group: Vec<StockRow>, _whole: bool| async move { live_group(pool, timeout, &group).await };
    match one_by_one(&rows, live).await {
        Ok((written, moved)) => {
            tracing::info!(
                "inventory: {written} stock row(s) written live, {moved} movement(s) recorded"
            );
            json!({ ANSWER_KEY: written })
        }
        Err(Stop::Owner(refused)) => refused,
        Err(Stop::Failed(error)) => k2_live::write_failed(&error),
        Err(Stop::Data(why)) => k2_live::refusal(k2_live::Reason::Write, why),
    }
}

/// Why a group of rows did not commit, its transaction rolled back.
enum Stop {
    /// A value one row carries that asyncpg cannot send or Postgres refuses
    /// (SQLSTATE class 22): `upsert_stocks` writes the batch again row by
    /// row, and skips the row it stops on.
    Data(String),
    /// The chain's owner rows do not all stand: `k2_live::owned`'s answer.
    Owner(Value),
    /// Any other failure: the batch stops.
    Failed(PgError),
}

impl From<PgError> for Stop {
    fn from(error: PgError) -> Stop {
        if k2_live::is_data_error(&error) {
            Stop::Data(error.to_string())
        } else {
            Stop::Failed(error)
        }
    }
}

/// `upsert_stocks`' loop: the batch in one transaction (`write(rows,
/// true)`); on a data error, each row in one of its own (`write(row,
/// false)`), a row stopped by a data error skipped and said, any other
/// failure the end of it. The rows written and the movements recorded.
async fn one_by_one<F, Fut>(rows: &[StockRow], write: F) -> Result<(usize, usize), Stop>
where
    F: Fn(Vec<StockRow>, bool) -> Fut,
    Fut: Future<Output = Result<usize, Stop>>,
{
    match write(rows.to_vec(), true).await {
        Ok(moved) => return Ok((rows.len(), moved)),
        Err(Stop::Data(why)) => tracing::warn!(
            "inventory: a batch of {} stock row(s) was refused ({why}); writing it row by row",
            rows.len()
        ),
        Err(other) => return Err(other),
    }
    let (mut written, mut moved) = (0, 0);
    for row in rows {
        match write(vec![row.clone()], false).await {
            Ok(n) => {
                written += 1;
                moved += n;
            }
            Err(Stop::Data(why)) => {
                tracing::error!("inventory: stock {} refused by Postgres: {why}", row.id);
            }
            Err(other) => return Err(other),
        }
    }
    Ok((written, moved))
}

/// One transaction of the live write: the owner rows, then `land`.
async fn live_group(pool: &PgPool, timeout: Duration, rows: &[StockRow]) -> Result<usize, Stop> {
    let mut tx = within(timeout, pool.begin()).await?;
    k2_live::owned(&mut tx, timeout, &offers::OWNED)
        .await
        .map_err(Stop::Owner)?;
    let moved = land(&mut tx, timeout, &Statements::live(), rows).await?;
    within(timeout, tx.commit()).await?;
    Ok(moved)
}

/// A batch refused before it was written, counted on the state row.
pub async fn refused(pool: &PgPool, timeout: Duration, error: &str) -> Value {
    watermark::mark_failed(pool, timeout, SHADOW_STATE, error).await;
    json!({ ERROR_KEY: error })
}

/// The batch into the shadows as the live write writes it (`one_by_one`),
/// and the state row: in the batch's own transaction when it commits whole,
/// else alone after the rows. Rows skipped are logged; a batch with none
/// kept writes the state row alone.
async fn write(pool: &PgPool, timeout: Duration, stocks: &[Value]) -> Result<usize, String> {
    let (rows, skipped) = rows(stocks);
    for refusal in &skipped {
        tracing::error!("inventory: {refusal}; not written to the shadow");
    }
    let whole = rows.len();
    let shadow = |group: Vec<StockRow>, stamp: bool| async move {
        shadow_group(pool, timeout, &group, stamp.then_some(whole)).await
    };
    match one_by_one(&rows, shadow).await {
        Ok((written, _)) if written == whole => Ok(written),
        Ok((written, _)) => {
            stamp_shadow(pool, timeout, written)
                .await
                .map_err(|error| error.to_string())?;
            Ok(written)
        }
        Err(Stop::Owner(answer)) => Err(answer.to_string()),
        Err(Stop::Failed(error)) => Err(error.to_string()),
        Err(Stop::Data(why)) => Err(why),
    }
}

/// One transaction of the shadow write: `land`, and the state row when
/// `stamp` carries the rows to stamp it with.
async fn shadow_group(
    pool: &PgPool,
    timeout: Duration,
    rows: &[StockRow],
    stamp: Option<usize>,
) -> Result<usize, Stop> {
    let mut tx = within(timeout, pool.begin()).await?;
    let moved = if rows.is_empty() {
        0
    } else {
        land(&mut tx, timeout, &Statements::shadow(), rows).await?
    };
    if let Some(written) = stamp {
        within(
            timeout,
            sqlx::query(watermark::MARK_OK_SQL)
                .bind(SHADOW_STATE)
                .bind(i64::try_from(written).unwrap_or(i64::MAX))
                .execute(&mut *tx),
        )
        .await?;
    }
    within(timeout, tx.commit()).await?;
    Ok(moved)
}

/// The shadow's state row alone, after a batch written row by row.
async fn stamp_shadow(pool: &PgPool, timeout: Duration, written: usize) -> Result<(), PgError> {
    within(
        timeout,
        sqlx::query(watermark::MARK_OK_SQL)
            .bind(SHADOW_STATE)
            .bind(i64::try_from(written).unwrap_or(i64::MAX))
            .execute(pool),
    )
    .await?;
    Ok(())
}

/// `_write_stock_rows` on `tx`, for a batch of one row or more: the
/// previous levels and the products read, the plan, the batch's one
/// instant, the levels upserted with it, then, when anything moved, the
/// allocator put above every id and the movements inserted. The movements
/// recorded, or why the batch stops, its transaction to be rolled back. A
/// price asyncpg's encoder refuses stops it where Python's upsert does, and
/// a movement it cannot send where Python's insert does, the allocator's
/// floor (a `setval`, which no rollback undoes) put first as Python puts
/// it; each before any row of its statement is sent, as asyncpg encodes a
/// batch's rows before it sends them.
async fn land(
    tx: &mut Transaction<'_, Postgres>,
    timeout: Duration,
    statements: &Statements,
    rows: &[StockRow],
) -> Result<usize, Stop> {
    let unread = |error: sqlx::Error| Stop::Failed(PgError::Sql(error));
    // The previous state inside the transaction that overwrites it: the
    // whole correctness of the delta.
    let mut current: HashMap<i32, (i32, i32)> = HashMap::new();
    let stored_levels =
        within(timeout, sqlx::query(statements.levels).fetch_all(&mut **tx)).await?;
    for row in &stored_levels {
        let level = (
            row.try_get(1).map_err(unread)?,
            row.try_get(2).map_err(unread)?,
        );
        current.insert(row.try_get(0).map_err(unread)?, level);
    }
    let mut products: HashMap<i32, Option<i32>> = HashMap::new();
    let stored_offers = within(
        timeout,
        sqlx::query(statements.products).fetch_all(&mut **tx),
    )
    .await?;
    for row in &stored_offers {
        products.insert(
            row.try_get(0).map_err(unread)?,
            row.try_get(1).map_err(unread)?,
        );
    }
    let movements = plan(rows, &current, &products);
    let now: DateTime<Utc> = within(timeout, sqlx::query(NOW_SQL).fetch_one(&mut **tx))
        .await?
        .try_get(0)
        .map_err(unread)?;
    if let Some(row) = rows.iter().find(|row| {
        [row.price, row.purchased_price]
            .iter()
            .any(|money| matches!(money, Some(Money::PastAsyncpg(_))))
    }) {
        return Err(Stop::Data(format!(
            "stock {}: a price with more than {MAX_DSCALE} places, which asyncpg does not send",
            row.id
        )));
    }
    for row in rows {
        within(
            timeout,
            sqlx::query(statements.upsert)
                .bind(row.id)
                .bind(&row.sku)
                .bind(row.price)
                .bind(row.purchased_price)
                .bind(row.quantity)
                .bind(row.reserve)
                .bind(now)
                .execute(&mut **tx),
        )
        .await?;
    }
    let movements = match movements {
        Ok(movements) => movements,
        Err(reason) => {
            within(timeout, sqlx::query(statements.floor).execute(&mut **tx)).await?;
            return Err(Stop::Data(format!(
                "a movement asyncpg cannot send as int4 ({reason:?})"
            )));
        }
    };
    if !movements.is_empty() {
        within(timeout, sqlx::query(statements.floor).execute(&mut **tx)).await?;
        for movement in &movements {
            within(
                timeout,
                sqlx::query(statements.insert)
                    .bind(movement.offer_id)
                    .bind(movement.product_id)
                    .bind(movement.movement_type)
                    .bind(movement.quantity_before)
                    .bind(movement.quantity_after)
                    .bind(movement.delta)
                    .bind(movement.reserve_before)
                    .bind(movement.reserve_after)
                    .bind(now)
                    .bind(MOVEMENT_SOURCE)
                    .execute(&mut **tx),
            )
            .await?;
        }
    }
    Ok(movements.len())
}

#[cfg(test)]
mod tests {
    //! What the contract cannot say: how serde_json reads numbers, the
    //! plan on raw values, and the batch's rules; restated here so
    //! `cargo test` fails first.

    use super::*;

    fn row(payload: Value) -> StockRow {
        bind(0, &payload).unwrap()
    }

    #[test]
    fn the_live_write_names_the_live_tables_and_allocator_and_the_shadow_its_own() {
        let live = Statements::live();
        assert!(live.levels.ends_with(" FROM bronze.offer_stocks"));
        assert!(live.products.ends_with(" FROM bronze.offers"));
        assert!(live.upsert.starts_with("INSERT INTO bronze.offer_stocks ("));
        assert!(
            live.floor
                .starts_with("SELECT setval('app.stock_movements_id_seq', ")
        );
        assert!(live.insert.starts_with("INSERT INTO app.stock_movements ("));
        let shadow = Statements::shadow();
        let all = |s: &Statements| [s.levels, s.products, s.upsert, s.floor, s.insert];
        assert!(all(&live).iter().all(|sql| !sql.contains("_rust")));
        assert!(all(&shadow).iter().all(|sql| sql.contains("_rust")));
    }

    #[test]
    fn python_compares_ints_and_floats_exactly() {
        assert!(Num::Int(3).equals(Num::Float(3.0)));
        assert!(!Num::Int(3).equals(Num::Float(3.5)));
        assert_eq!(Num::Float(2.5).minus(1), Num::Float(1.5));
        assert_eq!(Num::Float(1.5).int4(), Ok(1));
        assert_eq!(Num::Float(-1.5).int4(), Ok(-1));
    }

    #[test]
    fn the_plan_reads_the_raw_values() {
        let current = HashMap::from([(5, (3, 0)), (6, (2, 1))]);
        let products = HashMap::from([(6, Some(60))]);
        let rows = vec![
            row(json!({ "id": 5.0, "quantity": 3.0 })),
            row(json!({ "id": 6, "quantity": 4.5, "reserve": 1 })),
            row(json!({ "id": 7, "quantity": 0, "reserve": 0 })),
            row(json!({ "id": 8, "quantity": 2 })),
        ];
        let planned = plan(&rows, &current, &products).unwrap();
        let summary: Vec<(i32, Option<i32>, &str, i32, i32)> = planned
            .iter()
            .map(|m| {
                (
                    m.offer_id,
                    m.product_id,
                    m.movement_type,
                    m.delta,
                    m.quantity_after,
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                (6, Some(60), MOVEMENT_IN, 2, 4),
                (8, None, MOVEMENT_INITIAL, 2, 2)
            ]
        );
    }

    #[test]
    fn rows_are_deduplicated_as_python_keys_them() {
        let kept = deduplicated(&[
            json!({ "id": 5, "quantity": 1 }),
            json!({ "id": 6, "quantity": 1 }),
            json!({ "id": 5.0, "quantity": 2 }),
            json!({ "id": [7] }),
            json!("text"),
            json!({ "quantity": 1 }),
        ]);
        let order: Vec<usize> = kept.iter().map(|(index, _)| *index).collect();
        assert_eq!(order, [1, 2, 5, 3]);
    }

    #[test]
    fn money_is_decimal_of_the_value_rounded_to_the_cent() {
        let d = |text: &str| Some(Money::Cents(Decimal::from_str(text).unwrap()));
        let past = |text: &str| Some(Money::PastAsyncpg(Decimal::from_str(text).unwrap()));
        assert_eq!(money(Some(&json!(2.675))), Ok(d("2.67")));
        assert_eq!(money(Some(&json!("2.675"))), Ok(d("2.68")));
        assert_eq!(money(Some(&json!(" 1_000.5 "))), Ok(d("1000.50")));
        assert_eq!(money(Some(&json!("1e3"))), Ok(d("1000.00")));
        assert_eq!(money(Some(&json!(".5"))), Ok(d("0.50")));
        assert_eq!(money(Some(&json!("-0"))), Ok(d("0.00")));
        assert_eq!(money(Some(&json!(true))), Ok(d("1.00")));
        assert_eq!(money(Some(&json!("1e-30"))), Ok(d("0.00")));
        assert_eq!(
            money(Some(&json!("0.000123456789012345678901234567890"))),
            Ok(d("0.00"))
        );
        assert_eq!(money(Some(&json!("abc"))), Err(Reason::NotANumber));
        // Python 3.14 drops every underscore, wherever it stands (measured).
        assert_eq!(money(Some(&json!("1__0"))), Ok(d("10.00")));
        assert_eq!(money(Some(&json!("_1_"))), Ok(d("1.00")));
        assert_eq!(money(Some(&json!("N_a_N"))), Ok(Some(Money::NaN)));
        assert_eq!(money(Some(&json!("in_f"))), Err(Reason::TooLarge));
        assert_eq!(money(Some(&json!("5."))), Ok(d("5.00")));
        assert_eq!(money(Some(&json!("."))), Err(Reason::NotANumber));
        assert_eq!(money(Some(&json!("1e"))), Err(Reason::NotANumber));
        assert_eq!(money(Some(&json!("+-1"))), Err(Reason::NotANumber));
        assert_eq!(money(Some(&json!("Infinity"))), Err(Reason::TooLarge));
        // NaN, which `_money_refusal` lets through and NUMERIC stores; its
        // payload is not sent.
        assert_eq!(money(Some(&json!("NaN"))), Ok(Some(Money::NaN)));
        assert_eq!(money(Some(&json!("nan12"))), Ok(Some(Money::NaN)));
        assert_eq!(money(Some(&json!("nanx"))), Err(Reason::NotANumber));
        // A zero's `adjusted()` is its exponent.
        assert_eq!(money(Some(&json!("0e9"))), Ok(d("0.00")));
        assert_eq!(money(Some(&json!("0e10"))), Err(Reason::TooLarge));
        // asyncpg's limit on decimal places: past it, never sent.
        assert_eq!(money(Some(&json!("1e-16383"))), Ok(d("0.00")));
        assert_eq!(money(Some(&json!("1e-16384"))), Ok(past("0.00")));
        assert_eq!(money(Some(&json!("0e-20000"))), Ok(past("0.00")));
        // Digits outside ASCII, as `Decimal()` reads them.
        assert_eq!(money(Some(&json!("١٢"))), Ok(d("12.00")));
        assert_eq!(money(Some(&json!("\u{a0}12\u{3000}"))), Ok(d("12.00")));
        assert_eq!(money(Some(&json!("9999999999.995"))), Err(Reason::TooLarge));
        assert_eq!(
            money(Some(&json!(10_000_000_000_i64))),
            Err(Reason::TooLarge)
        );
        assert_eq!(money(Some(&json!([1]))), Err(Reason::NotANumber));
        // A list of three is `Decimal((sign, digits, exponent))`.
        assert_eq!(money(Some(&json!([0, [1, 2], -2]))), Ok(d("0.12")));
        assert_eq!(money(Some(&json!([1, [5], 0]))), Ok(d("-5.00")));
        assert_eq!(money(Some(&json!([0, [], "n"]))), Ok(Some(Money::NaN)));
        assert_eq!(money(Some(&json!([2, [1], 0]))), Err(Reason::NotANumber));
    }
}
