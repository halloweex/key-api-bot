//! Chain 4's buyers in Rust (the plan, revision 4, К2): the people KeyCRM
//! serves as buyers, `bronze.buyers`, and each one's phones and emails,
//! `bronze.buyer_contacts`. A batch is what the buyers step does with
//! KeyCRM's answers: each read as `core.models.Buyer.from_api` reads it, the
//! batch sorted by id, each buyer parsed as `core.landing_rows.parse_buyers`
//! parses it, judged as `core.pg_buyers_write._refusal` judges it, and
//! written as `upsert_buyers` writes it: into the two shadows beside the
//! live tables, [`SHADOW_TABLE`] and [`SHADOW_CONTACTS`]. The live tables
//! are written only by [`live`], and only for a batch Python hands over once
//! a person has switched the landing to Rust.
//!
//! A BATCH IS THE STEP'S
//!
//! The buyers step (`SyncService.sync_missing_buyers`) asks KeyCRM for each
//! buyer an order names and this store lacks, one `GET /buyer/{id}` each, in
//! id order. A batch is those answers, a JSON list in the order asked. What
//! Python does with them, this does:
//!
//! - an answer that is false or not an object is skipped
//!   (`fetch_buyers_by_ids`);
//! - each other is read by `Buyer.from_api`. `full_name` false is `Unknown`;
//!   `id` absent is 0; a `phone` or `email` that is text is a list of one;
//!   `manager_id` is the `manager` object's `id`, and the payload's own
//!   `manager_id` only when `manager` is true and not an object; `city` and
//!   `region` are the first `shipping` address's; the loyalty figures are the
//!   first programme's, through `float(value or 0)`; a stamp has every `Z`
//!   made `+00:00` and every space a `T`, then goes through
//!   `datetime.fromisoformat` ([`crate::py::fromisoformat`]), and is `None`
//!   where that raises;
//! - the buyers are sorted by id with Python's `<`, stably;
//! - each is parsed: NUL dropped from every text; a name of whitespace is
//!   `Unknown`; a birthday read by DuckDB's own date grammar, and `None`
//!   where it cannot be a date; a phone or email that is a number kept as its
//!   digits, and one that is anything else but text dropped; the contacts
//!   collapsed on their value, the first occurrence deciding `is_primary`;
//! - one row per id, the last given, by Python's `==` (`5`, `5.0` and `true`
//!   beside `1` are one key);
//! - a buyer `_refusal` would refuse is skipped and logged before any
//!   portion, and the rest are written: an id that is not an int4 (a float
//!   or a boolean included), a text column holding anything but text, a
//!   loyalty figure that is not finite or does not round under 10^3
//!   (`NUMERIC(5,2)`) or 10^10 (`NUMERIC(12,2)`);
//! - the rest go in portions of [`WRITE_PORTION`] in the order the buyers
//!   first appeared, one transaction each, the portion's buyers upserted in
//!   id order, then each one's contacts deleted and written again; a portion
//!   Postgres refuses with a data error (SQLSTATE class 22) is written again
//!   buyer by buyer, and a buyer it still refuses is skipped;
//! - a buyer with a stamp whose instant falls outside years 1..9999 is one
//!   of those: asyncpg's encoder raises `DataError` on it inside the
//!   portion's transaction, so Python's portion rolls back, is written again
//!   buyer by buyer, and skips that buyer. This knows the stamp cannot be
//!   sent: it does not send that portion whole, writes it buyer by buyer
//!   from the start, and skips the buyer ([`Carried::Unsent`]). The
//!   portions and their transactions are Python's;
//! - nothing written and a buyer skipped is `BuyersRefused`: a failure;
//! - an empty batch, and every success, stamps the state row, as the step
//!   stamps `last_sync_buyers` after the write and outside it.
//!
//! WHAT STOPS A BATCH
//!
//! Python raises, writes nothing and holds the watermark:
//!
//! - `from_api` raises on a stamp that is true and not text (`.replace`), on
//!   a `phone` or `email` that is true and neither text nor a list
//!   (`phones[0]`), on a first shipping address or loyalty programme that is
//!   not an object (`.get`), and on a loyalty figure `float()` cannot read;
//! - the sort raises on ids it cannot compare: two buyers or more with a null
//!   id among them, or text ids beside numbers;
//! - the parse raises on an id it cannot hash (a list or an object), and on a
//!   birthday whose year does not fit C's `int`: `date()` raises
//!   `OverflowError` there, which `_as_date` does not catch. That one is a
//!   defect of Python's, kept: the same buyer is selected again every ten
//!   minutes, and the step fails each time until the birthday changes.
//!
//! WHERE THIS PORT CANNOT SAY WHAT PYTHON DOES
//!
//! Each is loud, never a different row, and the harness pins each:
//!
//! - JSON that Python's `json` reads and serde_json does not: `NaN`,
//!   `Infinity`, a number past f64's range, a lone surrogate escape, nesting
//!   deeper than 128. Python reads such a batch; this refuses the file.
//! - `-0`, an integer to Python and a float to serde_json. As an id, a
//!   manager or a company, Python stores 0 and this skips the buyer; as a
//!   phone or an email, Python stores `0` and this skips the buyer.
//! - An integer past u64 or below i64, a float to serde_json, as a phone or
//!   an email: Python stores its digits, this skips the buyer.
//! - A stamp without a zone. Python's asyncpg sends it in the web process's
//!   local zone, `Europe/Kyiv` in production and UTC in the harness; this
//!   skips the buyer. Every stamp seen from KeyCRM carries a zone.
//! - A loyalty figure given as text with a digit outside ASCII
//!   ([`crate::py::FloatText::NotPorted`]): this refuses the batch.
//!
//! A buyer skipped for one of these keeps its place in its portion, so the
//! portions stay Python's, and its portion's other buyers are written as
//! Python writes them. Nothing written at all and such a buyer skipped is a
//! refusal here, where Python writes it.
//!
//! THE LIVE WRITE
//!
//! Python's transaction also sets its statement timeout, claims the three
//! tables' owner rows, raises the derivation signal, and writes each buyer's
//! gender verdict beside the name it was decided from (`app.buyer_gender`).
//! None of them belongs to the shadows'. They are the live write's
//! ([`live`], К2 step 4): the verdicts decided by the classifier's Rust copy
//! ([`crate::gender`], the owner's decision of 2026-12-05), and the write's
//! two clocks, which hold the step's heavy-job lock — the 10 s wait for a
//! connection and the 120 s deadline on the write phase. The contract test
//! holds each statement to Python's, so a statement Python adds to that
//! transaction fails it. Each statement here is bounded by `KS_PG_TIMEOUT`.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;
use std::sync::LazyLock;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use ks_core::pg::{PgError, within};
use ks_core::watermark;
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Map, Number, Value, json};
use sqlx::{PgConnection, PgPool};

use super::{got, truthy};
use crate::py::{self, FloatText, PyDateTime};

pub mod live;

/// The live tables, Python's (chain 4), which [`live`] writes once switched.
pub const LIVE_TABLE: &str = "bronze.buyers";
pub const LIVE_CONTACTS: &str = "bronze.buyer_contacts";
/// The shadows: the live names with `_rust`, as the other К2 shadows are.
pub const SHADOW_TABLE: &str = "bronze.buyers_rust";
pub const SHADOW_CONTACTS: &str = "bronze.buyer_contacts_rust";
/// The shadows' row in `meta.mirror_state`, one for the two: they are
/// written by one batch.
pub const SHADOW_STATE: &str = "rust_shadow.bronze.buyers";
/// `core.landing_rows.BUYER_COLUMNS`: the write order.
pub const COLUMNS: [&str; 17] = [
    "id",
    "full_name",
    "birthday",
    "note",
    "phone",
    "email",
    "manager_id",
    "company_id",
    "company_name",
    "city",
    "region",
    "loyalty_program_name",
    "loyalty_level_name",
    "loyalty_discount",
    "loyalty_amount",
    "created_at",
    "updated_at",
];
/// `core.landing_rows.ContactRow`'s fields: the write order.
pub const CONTACT_COLUMNS: [&str; 4] = ["buyer_id", "contact_type", "value", "is_primary"];
/// `core.landing_rows.UNKNOWN_NAME`, the name of a buyer without one.
pub const UNKNOWN_NAME: &str = "Unknown";
/// `core.pg_buyers_write.WRITE_PORTION`: how many buyers one transaction
/// carries.
pub const WRITE_PORTION: usize = 500;
/// `core.pg_buyers_write.NUMERIC_COLUMNS`: the loyalty figures' precision
/// and scale.
pub const LOYALTY_DISCOUNT_NUMERIC: (u32, u32) = (5, 2);
pub const LOYALTY_AMOUNT_NUMERIC: (u32, u32) = (12, 2);
/// The answer's keys: the count the step returns, and the failure it
/// records.
pub const ANSWER_KEY: &str = "buyers";
pub const ERROR_KEY: &str = "buyers_error";

/// DuckDB's six whitespace characters, which `core.landing_rows` strips from
/// a birthday's start.
const DUCKDB_SPACE: [char; 6] = [' ', '\t', '\n', '\u{b}', '\u{c}', '\r'];

/// Which part of a payload a refusal is about: a column, or the key Python
/// raised on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Id,
    FullName,
    Note,
    Phone,
    Email,
    ManagerId,
    CompanyId,
    CompanyName,
    City,
    Region,
    LoyaltyProgramName,
    LoyaltyLevelName,
    LoyaltyDiscount,
    LoyaltyAmount,
    CreatedAt,
    UpdatedAt,
    Contacts,
    Shipping,
    Loyalty,
    Birthday,
}

impl Field {
    /// The column `_refusal` names first in its reason, or the payload's key.
    pub fn name(self) -> &'static str {
        match self {
            Field::Id => "id",
            Field::FullName => "full_name",
            Field::Note => "note",
            Field::Phone => "phone",
            Field::Email => "email",
            Field::ManagerId => "manager_id",
            Field::CompanyId => "company_id",
            Field::CompanyName => "company_name",
            Field::City => "city",
            Field::Region => "region",
            Field::LoyaltyProgramName => "loyalty_program_name",
            Field::LoyaltyLevelName => "loyalty_level_name",
            Field::LoyaltyDiscount => "loyalty_discount",
            Field::LoyaltyAmount => "loyalty_amount",
            Field::CreatedAt => "created_at",
            Field::UpdatedAt => "updated_at",
            Field::Contacts => "contacts",
            Field::Shipping => "shipping",
            Field::Loyalty => "loyalty",
            Field::Birthday => "birthday",
        }
    }
}

/// Why it is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    // A buyer Python skips: `_refusal`, then asyncpg's `DataError`.
    /// A null id.
    Null,
    /// Not an integer: a float or a boolean included.
    NotInteger,
    /// An integer outside int4.
    OutOfRange,
    /// Neither text nor null.
    NotText,
    /// A loyalty figure that is NaN or an infinity.
    NotFinite,
    /// A loyalty figure that does not round under its NUMERIC's bound.
    TooLarge,
    /// A stamp whose instant falls outside years 1..9999.
    InstantOutOfRange,
    // A batch Python raises on.
    /// A stamp that is true and not text.
    StampNotText,
    /// A `phone` or `email` that is true and neither text nor a list.
    NotAList,
    /// A first shipping address or loyalty programme that is not an object.
    NotAnObject,
    /// A loyalty figure `float()` cannot read.
    NotAFloat,
    /// Ids `sorted()` cannot compare.
    IdsNotComparable,
    /// An id Python cannot hash: a list or an object.
    IdNotHashable,
    /// A birthday whose year does not fit C's int.
    YearOverflow,
    // What this port cannot say (the module's docs).
    /// `-0`, which Python reads as the integer 0.
    MinusZero,
    /// An integer past u64 or below i64, which serde_json reads as a float.
    IntegerPastU64,
    /// A stamp without a zone.
    NaiveStamp,
    /// A loyalty figure's text with a digit outside ASCII.
    UnicodeDigits,
}

impl Reason {
    /// A difference this port names rather than reproduces.
    pub fn is_gap(self) -> bool {
        matches!(
            self,
            Reason::MinusZero | Reason::IntegerPastU64 | Reason::NaiveStamp | Reason::UnicodeDigits
        )
    }

    fn says(self) -> &'static str {
        match self {
            Reason::Null => "is null",
            Reason::NotInteger => "is not an integer",
            Reason::OutOfRange => "is outside int4",
            Reason::NotText => "is not text",
            Reason::NotFinite => "is not a finite number",
            Reason::TooLarge => "does not fit its NUMERIC",
            Reason::InstantOutOfRange => {
                "falls outside years 1..9999 in UTC, which asyncpg refuses"
            }
            Reason::StampNotText => "is true and not text, which from_api raises on",
            Reason::NotAList => "is true and neither text nor a list, which from_api raises on",
            Reason::NotAnObject => "starts with something that is not an object",
            Reason::NotAFloat => "is not what float() reads",
            Reason::IdsNotComparable => "cannot be sorted: Python's < raises between them",
            Reason::IdNotHashable => "is a list or an object, which Python cannot hash",
            Reason::YearOverflow => "has a year past C's int, which date() raises on",
            Reason::MinusZero => {
                "is -0, an integer to Python and a float to this port, which does not port it"
            }
            Reason::IntegerPastU64 => {
                "is an integer past u64, a float to this port, which does not port it"
            }
            Reason::NaiveStamp => {
                "has no zone, which Python sends in its local zone and this port does not"
            }
            Reason::UnicodeDigits => "has a digit outside ASCII, which this port does not read",
        }
    }
}

/// A buyer this port does not write, or the payload that stops the batch.
#[derive(Clone, Debug, PartialEq)]
pub struct Refusal {
    /// The payload's place in the batch.
    pub index: usize,
    /// Its `id` as `from_api` read it, which Python logs; null for a refusal
    /// of the batch's ids as a whole.
    pub id: Value,
    pub field: Field,
    pub reason: Reason,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = self.reason.says();
        match self.reason {
            Reason::IdsNotComparable => write!(f, "buyer payloads: the ids {reason}"),
            _ => write!(
                f,
                "buyer payload {} (id {}): {} {reason}",
                self.index,
                self.id,
                self.field.name()
            ),
        }
    }
}

/// A batch this port writes nothing of.
#[derive(Clone, Debug, PartialEq)]
pub enum Refused {
    /// Python raises (or, when the reason is a gap, this port cannot say
    /// what it does).
    Batch(Refusal),
    /// Every buyer skipped: `BuyersRefused`.
    EveryBuyer(Vec<Refusal>),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refused::Batch(refusal) => write!(f, "{refusal}"),
            Refused::EveryBuyer(skipped) => write!(f, "{}", every_buyer(skipped.len())),
        }
    }
}

/// `BuyersRefused`' text.
fn every_buyer(count: usize) -> String {
    format!("all {count} buyer(s) fetched were refused by Postgres; their ids are in the log above")
}

/// `core.models.Buyer` as `from_api` builds it: what the parse reads.
#[derive(Clone, Debug, PartialEq)]
pub struct Buyer {
    pub id: Value,
    pub full_name: Value,
    pub birthday: Value,
    pub note: Value,
    pub phone: Value,
    pub email: Value,
    /// `phones`, `None` when empty.
    pub phones: Vec<Value>,
    pub emails: Vec<Value>,
    pub manager_id: Value,
    pub company_id: Value,
    pub company_name: Value,
    pub city: Value,
    pub region: Value,
    pub loyalty_program_name: Value,
    pub loyalty_level_name: Value,
    pub loyalty_discount: f64,
    pub loyalty_amount: f64,
    pub created_at: Option<PyDateTime>,
    pub updated_at: Option<PyDateTime>,
}

/// A phone or an email as `_contact` makes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Contact {
    /// `None`: no value, or one that is neither text nor a number.
    Absent,
    /// The text, NUL dropped: a number as its digits.
    Text(String),
    /// A number whose digits this port cannot tell (the module's docs).
    NotPorted(Reason),
}

/// One row of `bronze.buyer_contacts`, the buyer's id aside.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContactRow {
    pub contact_type: &'static str,
    pub value: String,
    pub is_primary: bool,
}

/// `core.landing_rows.buyer_row` and `contact_rows`: the buyer as the
/// writer receives it, before `_refusal`.
#[derive(Clone, Debug, PartialEq)]
pub struct Parsed {
    pub id: Value,
    pub full_name: Value,
    pub birthday: Option<NaiveDate>,
    /// A birthday was given and could not be read: logged, never refused.
    pub birthday_unreadable: bool,
    pub note: Value,
    pub phone: Contact,
    pub email: Contact,
    pub manager_id: Value,
    pub company_id: Value,
    pub company_name: Value,
    pub city: Value,
    pub region: Value,
    pub loyalty_program_name: Value,
    pub loyalty_level_name: Value,
    pub loyalty_discount: f64,
    pub loyalty_amount: f64,
    pub created_at: Option<PyDateTime>,
    pub updated_at: Option<PyDateTime>,
    pub contacts: Vec<ContactRow>,
    /// A contact whose digits this port cannot tell, and why.
    pub contacts_not_ported: Option<Reason>,
}

/// A row `_refusal` and asyncpg let through, typed as it is sent.
#[derive(Clone, Debug, PartialEq)]
pub struct BuyerRow {
    pub id: i32,
    pub full_name: String,
    pub birthday: Option<NaiveDate>,
    pub note: Option<String>,
    pub phone: Option<String>,
    pub email: Option<String>,
    pub manager_id: Option<i32>,
    pub company_id: Option<i32>,
    pub company_name: Option<String>,
    pub city: Option<String>,
    pub region: Option<String>,
    pub loyalty_program_name: Option<String>,
    pub loyalty_level_name: Option<String>,
    /// The float Python holds; [`BuyerRow::loyalty_discount_sent`] is what
    /// goes to Postgres.
    pub loyalty_discount: f64,
    pub loyalty_amount: f64,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
    pub contacts: Vec<ContactRow>,
}

impl BuyerRow {
    /// What asyncpg sends for the float: its binary value, which Postgres
    /// rounds to the cent, so 2.675 is stored as 2.67 on both sides.
    pub fn loyalty_discount_sent(&self) -> Decimal {
        sent(self.loyalty_discount)
    }

    pub fn loyalty_amount_sent(&self) -> Decimal {
        sent(self.loyalty_amount)
    }
}

/// A buyer one of Python's portions carries: the row this port sends, or
/// why it sends none.
#[derive(Clone, Debug, PartialEq)]
pub enum Carried {
    Row(Box<BuyerRow>),
    /// A stamp asyncpg's encoder refuses ([`Reason::InstantOutOfRange`]),
    /// which fails Python's portion and is skipped when Python writes it
    /// again buyer by buyer; or a buyer this port cannot say (a gap), which
    /// Python writes.
    Unsent(Refusal),
}

impl Carried {
    /// The row, when this port sends one.
    pub fn row(&self) -> Option<&BuyerRow> {
        match self {
            Carried::Row(row) => Some(row.as_ref()),
            Carried::Unsent(_) => None,
        }
    }

    /// A buyer whose stamp fails Python's whole portion.
    fn fails_the_portion(&self) -> bool {
        matches!(self, Carried::Unsent(refusal) if refusal.reason == Reason::InstantOutOfRange)
    }
}

/// What a batch writes: Python's portions, each in id order; the buyers
/// `_refusal` skips before them; and the birthdays it could not read, for
/// the log.
#[derive(Clone, Debug, PartialEq)]
pub struct Batch {
    pub portions: Vec<Vec<Carried>>,
    pub skipped: Vec<Refusal>,
    pub unreadable_birthdays: Vec<Value>,
}

/// `Buyer.from_api` for the non-empty object at `index`, or why it raises.
pub fn from_api(index: usize, fields: &Map<String, Value>) -> Result<Buyer, Refusal> {
    let id = got(fields, "id", json!(0));
    let raise = |field, reason| Refusal {
        index,
        id: id.clone(),
        field,
        reason,
    };
    let created_at = stamp(fields, "created_at").map_err(|r| raise(Field::CreatedAt, r))?;
    let updated_at = stamp(fields, "updated_at").map_err(|r| raise(Field::UpdatedAt, r))?;
    let phones = listed(fields, "phone");
    let emails = listed(fields, "email");
    let (company_id, company_name) = match got(fields, "company", Value::Null) {
        Value::Object(company) if !company.is_empty() => (
            got(&company, "id", Value::Null),
            got(&company, "name", Value::Null),
        ),
        _ => (Value::Null, Value::Null),
    };
    let manager = got(fields, "manager", Value::Null);
    let manager_id = match &manager {
        _ if !truthy(&manager) => Value::Null,
        Value::Object(manager) => got(manager, "id", Value::Null),
        _ => got(fields, "manager_id", Value::Null),
    };
    let (city, region) = match got(fields, "shipping", json!([])) {
        Value::Array(addresses) if !addresses.is_empty() => match &addresses[0] {
            Value::Object(first) => (
                got(first, "city", Value::Null),
                got(first, "region", Value::Null),
            ),
            _ => return Err(raise(Field::Shipping, Reason::NotAnObject)),
        },
        _ => (Value::Null, Value::Null),
    };
    let mut loyalty = (Value::Null, Value::Null, 0.0, 0.0);
    if let Value::Array(programmes) = got(fields, "loyalty", json!([]))
        && !programmes.is_empty()
    {
        let Value::Object(first) = &programmes[0] else {
            return Err(raise(Field::Loyalty, Reason::NotAnObject));
        };
        loyalty = (
            got(first, "loyalty_program_name", Value::Null),
            got(first, "loyalty_program_level_name", Value::Null),
            figure(&got(first, "discount", Value::Null))
                .map_err(|r| raise(Field::LoyaltyDiscount, r))?,
            figure(&got(first, "amount", Value::Null))
                .map_err(|r| raise(Field::LoyaltyAmount, r))?,
        );
    }
    // `phones[0]` runs last, in the constructor's arguments.
    let phones = phones.map_err(|r| raise(Field::Phone, r))?;
    let emails = emails.map_err(|r| raise(Field::Email, r))?;
    let full_name = got(fields, "full_name", Value::Null);
    let (program, level, discount, amount) = loyalty;
    Ok(Buyer {
        full_name: if truthy(&full_name) {
            full_name
        } else {
            json!(UNKNOWN_NAME)
        },
        birthday: got(fields, "birthday", Value::Null),
        note: got(fields, "note", Value::Null),
        phone: phones.first().cloned().unwrap_or(Value::Null),
        email: emails.first().cloned().unwrap_or(Value::Null),
        phones,
        emails,
        manager_id,
        company_id,
        company_name,
        city,
        region,
        loyalty_program_name: program,
        loyalty_level_name: level,
        loyalty_discount: discount,
        loyalty_amount: amount,
        created_at,
        updated_at,
        id,
    })
}

/// `core.landing_rows.buyer_row` and `contact_rows`, or the `OverflowError`
/// of a birthday whose year does not fit C's int.
pub fn parse(index: usize, buyer: &Buyer) -> Result<Parsed, Refusal> {
    let (birthday, birthday_unreadable) = match &buyer.birthday {
        Value::Null => (None, false),
        Value::String(text) => match duckdb_date(text) {
            Ok(date) => (date, date.is_none()),
            Err(()) => {
                return Err(Refusal {
                    index,
                    id: buyer.id.clone(),
                    field: Field::Birthday,
                    reason: Reason::YearOverflow,
                });
            }
        },
        // `str()` of anything else never reads as a date: no number, list,
        // object or boolean starts with digits and one of `-/\ ` after them.
        _ => (None, true),
    };
    let mut contacts = Vec::new();
    let mut seen = HashSet::new();
    let mut contacts_not_ported = None;
    for (kind, values) in [("phone", &buyer.phones), ("email", &buyer.emails)] {
        for (i, value) in values.iter().enumerate() {
            match contact(value) {
                Contact::Text(text) if !text.is_empty() => {
                    if seen.insert((kind, text.clone())) {
                        contacts.push(ContactRow {
                            contact_type: kind,
                            value: text,
                            is_primary: i == 0,
                        });
                    }
                }
                Contact::NotPorted(reason) => {
                    contacts_not_ported.get_or_insert(reason);
                }
                _ => {}
            }
        }
    }
    Ok(Parsed {
        id: buyer.id.clone(),
        full_name: name(&buyer.full_name),
        birthday,
        birthday_unreadable,
        note: clean(&buyer.note),
        phone: contact(&buyer.phone),
        email: contact(&buyer.email),
        manager_id: buyer.manager_id.clone(),
        company_id: buyer.company_id.clone(),
        company_name: clean(&buyer.company_name),
        city: clean(&buyer.city),
        region: clean(&buyer.region),
        loyalty_program_name: clean(&buyer.loyalty_program_name),
        loyalty_level_name: clean(&buyer.loyalty_level_name),
        loyalty_discount: buyer.loyalty_discount,
        loyalty_amount: buyer.loyalty_amount,
        created_at: buyer.created_at,
        updated_at: buyer.updated_at,
        contacts,
        contacts_not_ported,
    })
}

/// `core.pg_buyers_write._refusal`, then what asyncpg's encoders refuse,
/// then what this port cannot say (the module's docs): the row as it is
/// sent, or the first reason not to send it.
pub fn bind(index: usize, parsed: &Parsed) -> Result<BuyerRow, Refusal> {
    let refuse = |field, reason| Refusal {
        index,
        id: parsed.id.clone(),
        field,
        reason,
    };
    // `_refusal`, column by column in its order. A value this port cannot
    // tell passes where Python's own value would.
    let id = int4(&parsed.id, false)
        .and_then(|id| id.ok_or(Reason::Null))
        .map_err(|r| refuse(Field::Id, r))?;
    let full_name = text(&parsed.full_name).map_err(|r| refuse(Field::FullName, r))?;
    let note = text(&parsed.note).map_err(|r| refuse(Field::Note, r))?;
    let manager_id = int4(&parsed.manager_id, true).map_err(|r| refuse(Field::ManagerId, r))?;
    let company_id = int4(&parsed.company_id, true).map_err(|r| refuse(Field::CompanyId, r))?;
    let company_name = text(&parsed.company_name).map_err(|r| refuse(Field::CompanyName, r))?;
    let city = text(&parsed.city).map_err(|r| refuse(Field::City, r))?;
    let region = text(&parsed.region).map_err(|r| refuse(Field::Region, r))?;
    let program =
        text(&parsed.loyalty_program_name).map_err(|r| refuse(Field::LoyaltyProgramName, r))?;
    let level = text(&parsed.loyalty_level_name).map_err(|r| refuse(Field::LoyaltyLevelName, r))?;
    numeric(parsed.loyalty_discount, LOYALTY_DISCOUNT_NUMERIC)
        .map_err(|r| refuse(Field::LoyaltyDiscount, r))?;
    numeric(parsed.loyalty_amount, LOYALTY_AMOUNT_NUMERIC)
        .map_err(|r| refuse(Field::LoyaltyAmount, r))?;
    // asyncpg's timestamptz encoder, in parameter order: an aware instant
    // outside years 1..9999 is a `DataError`, and the buyer is skipped.
    let created_at = instant(parsed.created_at).map_err(|r| refuse(Field::CreatedAt, r))?;
    let updated_at = instant(parsed.updated_at).map_err(|r| refuse(Field::UpdatedAt, r))?;
    // What this port cannot say, in column order.
    let id = known(id).map_err(|r| refuse(Field::Id, r))?;
    let phone = sent_contact(&parsed.phone).map_err(|r| refuse(Field::Phone, r))?;
    let email = sent_contact(&parsed.email).map_err(|r| refuse(Field::Email, r))?;
    let manager_id = manager_id
        .map(known)
        .transpose()
        .map_err(|r| refuse(Field::ManagerId, r))?;
    let company_id = company_id
        .map(known)
        .transpose()
        .map_err(|r| refuse(Field::CompanyId, r))?;
    let created_at = created_at.map_err(|r| refuse(Field::CreatedAt, r))?;
    let updated_at = updated_at.map_err(|r| refuse(Field::UpdatedAt, r))?;
    if let Some(reason) = parsed.contacts_not_ported {
        return Err(refuse(Field::Contacts, reason));
    }
    Ok(BuyerRow {
        id,
        // `_name` never leaves it null.
        full_name: full_name.unwrap_or_else(|| UNKNOWN_NAME.to_owned()),
        birthday: parsed.birthday,
        note,
        phone,
        email,
        manager_id,
        company_id,
        company_name,
        city,
        region,
        loyalty_program_name: program,
        loyalty_level_name: level,
        loyalty_discount: parsed.loyalty_discount,
        loyalty_amount: parsed.loyalty_amount,
        created_at,
        updated_at,
        contacts: parsed.contacts.clone(),
    })
}

/// The batch as the step handles it (the module's docs), the shadow's rule
/// on a batch that writes no buyer included: [`plan`], then nothing sent
/// and a buyer skipped is [`Refused::EveryBuyer`], `BuyersRefused`.
pub fn batch(payloads: &[Value]) -> Result<Batch, Refused> {
    let planned = plan(payloads).map_err(Refused::Batch)?;
    let sends_one = planned.portions.iter().flatten().any(|c| c.row().is_some());
    if sends_one || (planned.portions.is_empty() && planned.skipped.is_empty()) {
        return Ok(planned);
    }
    let mut skipped = planned.skipped;
    skipped.extend(
        planned
            .portions
            .into_iter()
            .flatten()
            .filter_map(|carried| match carried {
                Carried::Unsent(refusal) => Some(refusal),
                Carried::Row(_) => None,
            }),
    );
    Err(Refused::EveryBuyer(skipped))
}

/// The batch as the step handles it, up to what each of Python's portions
/// carries, or the payload that stops it: the step's reading of KeyCRM's
/// answers, the parse, `_refusal`, one row per id, and the portions in id
/// order. A batch that sends no buyer is planned too — the live write
/// answers it as `upsert_buyers` returns it ([`live`]).
pub fn plan(payloads: &[Value]) -> Result<Batch, Refusal> {
    let mut buyers = Vec::new();
    for (index, payload) in payloads.iter().enumerate() {
        // `fetch_buyers_by_ids`: `if result and isinstance(result, dict)`.
        if let Value::Object(fields) = payload
            && !fields.is_empty()
        {
            buyers.push((index, from_api(index, fields)?));
        }
    }
    let ids: Vec<(usize, &Value)> = buyers
        .iter()
        .map(|(index, buyer)| (*index, &buyer.id))
        .collect();
    sortable(&ids)?;
    // `sorted(buyers, key=lambda b: b.id)`, stable.
    buyers.sort_by(|(_, a), (_, b)| python_order(&a.id, &b.id));
    let mut parsed = Vec::with_capacity(buyers.len());
    for (index, buyer) in &buyers {
        parsed.push((*index, parse(*index, buyer)?));
    }
    let unreadable_birthdays = parsed
        .iter()
        .filter(|(_, row)| row.birthday_unreadable)
        .map(|(_, row)| row.id.clone())
        .collect();
    // `{row.id: row for row in parsed.rows}`: one row per key, the last
    // given, in the order each key first appeared.
    let mut latest: Vec<(usize, Parsed)> = Vec::new();
    let mut place: HashMap<Key, usize> = HashMap::new();
    for (index, row) in parsed {
        let Some(key) = Key::of(&row.id) else {
            continue; // refused by `sortable` before the sort
        };
        match place.get(&key) {
            Some(&at) => latest[at] = (index, row),
            None => {
                place.insert(key, latest.len());
                latest.push((index, row));
            }
        }
    }
    // Python's `rows`: every buyer `_refusal` lets through, with the id it
    // is written under, which orders its portion.
    let mut kept: Vec<(i32, Carried)> = Vec::new();
    let mut skipped = Vec::new();
    for (index, row) in &latest {
        match bind(*index, row) {
            Ok(row) => kept.push((row.id, Carried::Row(Box::new(row)))),
            Err(refusal)
                if refusal.reason == Reason::InstantOutOfRange || refusal.reason.is_gap() =>
            {
                kept.push((written_id(row), Carried::Unsent(refusal)));
            }
            Err(refusal) => skipped.push(refusal),
        }
    }
    let portions = kept
        .chunks(WRITE_PORTION)
        .map(|portion| {
            let mut portion = portion.to_vec();
            // `sorted(buyer_rows, key=lambda r: r[0])`: the ids are distinct.
            portion.sort_by_key(|(id, _)| *id);
            portion.into_iter().map(|(_, carried)| carried).collect()
        })
        .collect();
    Ok(Batch {
        portions,
        skipped,
        unreadable_birthdays,
    })
}

/// `_UPSERT_BUYER`, for `table`: Python's text, newlines and indent
/// included, with the table named. `mirrored_at` is the column's default on
/// an insert and `now()` on an update.
pub fn upsert_sql(table: &str) -> String {
    let placeholders: Vec<String> = (1..=COLUMNS.len()).map(|i| format!("${i}")).collect();
    let updates: Vec<String> = COLUMNS
        .iter()
        .filter(|column| **column != "id")
        .map(|column| format!("{column} = EXCLUDED.{column}"))
        .collect();
    format!(
        "\nINSERT INTO {table} ({})\nVALUES ({})\nON CONFLICT (id) DO UPDATE SET\n    {},\n    \
         mirrored_at = now()\n",
        COLUMNS.join(", "),
        placeholders.join(", "),
        updates.join(", "),
    )
}

/// `_DELETE_CONTACTS`, for `table`.
pub fn delete_contacts_sql(table: &str) -> String {
    format!("DELETE FROM {table} WHERE buyer_id = $1")
}

/// `_INSERT_CONTACT`, for `table`.
pub fn insert_contact_sql(table: &str) -> String {
    format!(
        "\nINSERT INTO {table} ({})\nVALUES ($1, $2, $3, $4)\n",
        CONTACT_COLUMNS.join(", ")
    )
}

/// The shadows' statements, made once. sqlx takes only `&'static str` for a
/// query, so that a text built from data cannot reach one: these are built
/// from the constants above and nothing else.
static SHADOW_UPSERT: LazyLock<String> = LazyLock::new(|| upsert_sql(SHADOW_TABLE));
static SHADOW_DELETE_CONTACTS: LazyLock<String> =
    LazyLock::new(|| delete_contacts_sql(SHADOW_CONTACTS));
static SHADOW_INSERT_CONTACT: LazyLock<String> =
    LazyLock::new(|| insert_contact_sql(SHADOW_CONTACTS));

/// The batch into the shadows, then their state row. The answer is in the
/// step's keys: `{"buyers": n}`, or `{"buyers_error": why}` with the failure
/// counted.
pub async fn ship_shadow(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Value {
    match write(pool, timeout, payloads).await {
        Ok(written) => json!({ ANSWER_KEY: written }),
        Err(error) => refused(pool, timeout, &error).await,
    }
}

/// A batch that never reached the parse, a file that is not JSON this port
/// reads or not a list, counted on the shadows' state row like any other
/// refusal.
pub async fn refused(pool: &PgPool, timeout: Duration, error: &str) -> Value {
    watermark::mark_failed(pool, timeout, SHADOW_STATE, error).await;
    json!({ ERROR_KEY: error })
}

/// Python's portions, each its own transaction, then the state row, as the
/// step stamps its watermark after the writer returns. A portion that
/// committed stays committed when a later one fails, as in Python.
async fn write(pool: &PgPool, timeout: Duration, payloads: &[Value]) -> Result<usize, String> {
    let batch = batch(payloads).map_err(|refused| refused.to_string())?;
    if !batch.unreadable_birthdays.is_empty() {
        let ids: Vec<String> = batch
            .unreadable_birthdays
            .iter()
            .map(Value::to_string)
            .collect();
        tracing::warn!(
            "buyers: {} unreadable birthday(s) stored as NULL, ids [{}]",
            ids.len(),
            ids.join(", ")
        );
    }
    for refusal in &batch.skipped {
        tracing::error!("buyers: {refusal}; not written to the shadow");
    }
    let mut written = 0;
    let mut unwritten = batch.skipped.len();
    for portion in &batch.portions {
        for carried in portion {
            if let Carried::Unsent(refusal) = carried {
                tracing::error!("buyers: {refusal}; not written to the shadow");
                unwritten += 1;
            }
        }
        let rows: Vec<&BuyerRow> = portion.iter().filter_map(Carried::row).collect();
        if rows.is_empty() {
            continue;
        }
        if portion.iter().any(Carried::fails_the_portion) {
            // Python sends it, asyncpg raises, and the portion rolls back.
            tracing::warn!(
                "buyers: a portion of {} holds a stamp asyncpg refuses; writing it buyer by buyer",
                portion.len()
            );
        } else {
            match write_portion(pool, timeout, &rows).await {
                Ok(()) => {
                    written += rows.len();
                    continue;
                }
                Err(error) if is_data_error(&error) => tracing::warn!(
                    "buyers: a portion of {} was refused ({}); writing it buyer by buyer",
                    portion.len(),
                    sqlstate(&error)
                ),
                Err(error) => return Err(error.to_string()),
            }
        }
        for row in rows {
            match write_portion(pool, timeout, &[row]).await {
                Ok(()) => written += 1,
                Err(error) if is_data_error(&error) => {
                    // The id only: the value may be somebody's phone.
                    tracing::error!(
                        "buyers: buyer {} refused by Postgres: {}",
                        row.id,
                        sqlstate(&error)
                    );
                    unwritten += 1;
                }
                Err(error) => return Err(error.to_string()),
            }
        }
    }
    if written == 0 && unwritten > 0 {
        return Err(every_buyer(unwritten));
    }
    let rows = i64::try_from(written).unwrap_or(i64::MAX);
    watermark::mark_ok(pool, timeout, SHADOW_STATE, rows)
        .await
        .map_err(|error| error.to_string())?;
    Ok(written)
}

/// One portion in one transaction: the buyers upserted in id order, then
/// each one's contacts deleted and written again.
async fn write_portion(
    pool: &PgPool,
    timeout: Duration,
    rows: &[&BuyerRow],
) -> Result<(), PgError> {
    let mut tx = within(timeout, pool.begin()).await?;
    let shadows = Statements {
        upsert: SHADOW_UPSERT.as_str(),
        delete_contacts: SHADOW_DELETE_CONTACTS.as_str(),
        insert_contact: SHADOW_INSERT_CONTACT.as_str(),
    };
    write_rows(&mut tx, timeout, shadows, rows).await?;
    within(timeout, tx.commit()).await?;
    Ok(())
}

/// The three statements a portion's rows are written by, rendered for one
/// pair of tables: the shadows here, the live tables in [`live`].
#[derive(Clone, Copy, Debug)]
struct Statements {
    upsert: &'static str,
    delete_contacts: &'static str,
    insert_contact: &'static str,
}

/// `_write_buyer_rows`' rows, on the caller's transaction: the buyers
/// upserted in the portion's id order, then each one's contacts deleted and
/// written again.
async fn write_rows(
    conn: &mut PgConnection,
    timeout: Duration,
    statements: Statements,
    rows: &[&BuyerRow],
) -> Result<(), PgError> {
    for row in rows {
        within(
            timeout,
            sqlx::query(statements.upsert)
                .bind(row.id)
                .bind(&row.full_name)
                .bind(row.birthday)
                .bind(&row.note)
                .bind(&row.phone)
                .bind(&row.email)
                .bind(row.manager_id)
                .bind(row.company_id)
                .bind(&row.company_name)
                .bind(&row.city)
                .bind(&row.region)
                .bind(&row.loyalty_program_name)
                .bind(&row.loyalty_level_name)
                .bind(row.loyalty_discount_sent())
                .bind(row.loyalty_amount_sent())
                .bind(row.created_at)
                .bind(row.updated_at)
                .execute(&mut *conn),
        )
        .await?;
    }
    for row in rows {
        within(
            timeout,
            sqlx::query(statements.delete_contacts)
                .bind(row.id)
                .execute(&mut *conn),
        )
        .await?;
        for contact in &row.contacts {
            within(
                timeout,
                sqlx::query(statements.insert_contact)
                    .bind(row.id)
                    .bind(contact.contact_type)
                    .bind(&contact.value)
                    .bind(contact.is_primary)
                    .execute(&mut *conn),
            )
            .await?;
        }
    }
    Ok(())
}

/// asyncpg's `DataError` from the server: SQLSTATE class 22.
fn is_data_error(error: &PgError) -> bool {
    match error {
        PgError::Sql(sqlx::Error::Database(database)) => {
            database.code().is_some_and(|code| code.starts_with("22"))
        }
        _ => false,
    }
}

/// The error's SQLSTATE, never its text: that may quote the value.
fn sqlstate(error: &PgError) -> String {
    match error {
        PgError::Sql(sqlx::Error::Database(database)) => database.code().map_or_else(
            || "a data error".to_owned(),
            |code| format!("SQLSTATE {code}"),
        ),
        _ => "a data error".to_owned(),
    }
}

/// A stamp as `from_api` reads it: false is `None`, text goes through
/// `fromisoformat` after its `Z`s and spaces are replaced, and anything else
/// true raises.
fn stamp(fields: &Map<String, Value>, key: &str) -> Result<Option<PyDateTime>, Reason> {
    let value = got(fields, key, Value::Null);
    if !truthy(&value) {
        return Ok(None);
    }
    let Value::String(text) = value else {
        return Err(Reason::StampNotText);
    };
    Ok(py::fromisoformat(
        &text.replace('Z', "+00:00").replace(' ', "T"),
    ))
}

/// `phones` as `from_api` reads `phone` (or `emails`, `email`): text as a
/// list of one, a list as it is, anything else false as empty, and anything
/// else true raises at `phones[0]`.
fn listed(fields: &Map<String, Value>, key: &str) -> Result<Vec<Value>, Reason> {
    match got(fields, key, json!([])) {
        Value::String(text) if text.is_empty() => Ok(Vec::new()),
        Value::String(text) => Ok(vec![Value::String(text)]),
        Value::Array(items) => Ok(items),
        other if !truthy(&other) => Ok(Vec::new()),
        _ => Err(Reason::NotAList),
    }
}

/// `float(value or 0)`.
fn figure(value: &Value) -> Result<f64, Reason> {
    if !truthy(value) {
        return Ok(0.0);
    }
    match value {
        Value::Bool(_) => Ok(1.0),
        // An integer converts to the nearest float, ties to even, as
        // Python's `float(int)` does.
        Value::Number(number) => number.as_f64().ok_or(Reason::NotAFloat),
        Value::String(text) => match py::float_of_text(text) {
            FloatText::Value(value) => Ok(value),
            FloatText::NotAFloat => Err(Reason::NotAFloat),
            FloatText::NotPorted => Err(Reason::UnicodeDigits),
        },
        _ => Err(Reason::NotAFloat),
    }
}

/// `_clean`: text without NUL, anything else as it is.
fn clean(value: &Value) -> Value {
    match value {
        Value::String(text) if text.contains('\0') => Value::String(text.replace('\0', "")),
        _ => value.clone(),
    }
}

/// `_name`: `Unknown` for text of whitespace alone; anything that is not
/// text stays as it is, for `_refusal` to refuse (its `str()` is never
/// whitespace).
fn name(value: &Value) -> Value {
    match clean(value) {
        Value::Null => json!(UNKNOWN_NAME),
        Value::String(text) if py::strip(&text).is_empty() => json!(UNKNOWN_NAME),
        cleaned => cleaned,
    }
}

/// `_contact`: text without NUL, a number as Python's `str()` of it, and
/// anything else `None`.
fn contact(value: &Value) -> Contact {
    match value {
        Value::String(text) => Contact::Text(text.replace('\0', "")),
        Value::Number(number) => match number_text(number) {
            Ok(text) => Contact::Text(text),
            Err(reason) => Contact::NotPorted(reason),
        },
        _ => Contact::Absent,
    }
}

/// Python's `str()` of a JSON number, where serde_json's reading says what
/// it was. A float serde_json made of an integer literal Python keeps exact
/// (`-0`, or past u64 and below i64) cannot be told from a float literal.
fn number_text(number: &Number) -> Result<String, Reason> {
    if let Some(integer) = number.as_i64() {
        return Ok(integer.to_string());
    }
    if let Some(integer) = number.as_u64() {
        return Ok(integer.to_string());
    }
    let float = number.as_f64().unwrap_or(f64::NAN);
    if float == 0.0 && float.is_sign_negative() {
        return Err(Reason::MinusZero);
    }
    if float >= 18_446_744_073_709_551_616.0 || float <= -9_223_372_036_854_775_808.0 {
        return Err(Reason::IntegerPastU64);
    }
    Ok(py::float_repr(float))
}

/// A phone or an email as it is sent, or why this port cannot say.
fn sent_contact(contact: &Contact) -> Result<Option<String>, Reason> {
    match contact {
        Contact::Absent => Ok(None),
        Contact::Text(text) => Ok(Some(text.clone())),
        Contact::NotPorted(reason) => Err(*reason),
    }
}

/// An int4 as `_value_refusal` judges it, or `-0`, which Python reads as 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Int4 {
    Value(i32),
    MinusZero,
}

/// The value sent, or the gap `-0` is.
fn known(value: Int4) -> Result<i32, Reason> {
    match value {
        Int4::Value(value) => Ok(value),
        Int4::MinusZero => Err(Reason::MinusZero),
    }
}

/// The id Python writes a buyer under, once `_refusal` let it through: its
/// int, or 0 for `-0`.
fn written_id(parsed: &Parsed) -> i32 {
    match int4(&parsed.id, false) {
        Ok(Some(Int4::Value(id))) => id,
        _ => 0,
    }
}

/// `_value_refusal` for an INTEGER column: null where the column takes it,
/// an int (never a bool) inside int4. serde_json reads `-0` and an integer
/// past u64 as floats: Python keeps the first as 0, and refuses the second
/// as out of range, as this does.
fn int4(value: &Value, nullable: bool) -> Result<Option<Int4>, Reason> {
    match value {
        Value::Null if nullable => Ok(None),
        Value::Null => Err(Reason::Null),
        Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                return i32::try_from(integer)
                    .map(|value| Some(Int4::Value(value)))
                    .map_err(|_| Reason::OutOfRange);
            }
            if number.is_u64() {
                return Err(Reason::OutOfRange);
            }
            let float = number.as_f64().unwrap_or(f64::NAN);
            if float == 0.0 && float.is_sign_negative() {
                Ok(Some(Int4::MinusZero))
            } else if float.fract() == 0.0 && float.abs() >= 9_223_372_036_854_775_808.0 {
                // An integer literal past i64 or u64 to Python: out of range.
                Err(Reason::OutOfRange)
            } else {
                Err(Reason::NotInteger)
            }
        }
        Value::Bool(_) | Value::String(_) | Value::Array(_) | Value::Object(_) => {
            Err(Reason::NotInteger)
        }
    }
}

/// `_value_refusal` for a TEXT column: null, or text. Python also refuses a
/// lone surrogate, which serde_json never lets into a string.
fn text(value: &Value) -> Result<Option<String>, Reason> {
    match value {
        Value::Null => Ok(None),
        Value::String(text) => Ok(Some(text.clone())),
        _ => Err(Reason::NotText),
    }
}

/// `core.pg_numeric.refusal` for a float, `nullable=True`: finite, and under
/// `10^(precision - scale)` once `Decimal(str(value))` is rounded half away
/// from zero to `scale` places.
fn numeric(value: f64, (precision, scale): (u32, u32)) -> Result<(), Reason> {
    if !value.is_finite() {
        return Err(Reason::NotFinite);
    }
    let bound = 10_i64.pow(precision - scale);
    #[allow(clippy::cast_precision_loss)]
    let bound_float = bound as f64;
    if value.abs() >= bound_float {
        return Err(Reason::TooLarge);
    }
    // Only a float within a cent of the bound can round onto it; there
    // Python decides on the shortest text that reads back as the float,
    // which is what Rust's `Display` writes.
    if value.abs() >= bound_float - 0.01 {
        let shortest = Decimal::from_str(&format!("{value}")).map_err(|_| Reason::TooLarge)?;
        let rounded =
            shortest.round_dp_with_strategy(scale, RoundingStrategy::MidpointAwayFromZero);
        if rounded.abs() >= Decimal::from(bound) {
            return Err(Reason::TooLarge);
        }
    }
    Ok(())
}

/// What asyncpg sends for a float: its binary value. Below a hundredth of a
/// cent the two agree on zero.
fn sent(value: f64) -> Decimal {
    Decimal::from_f64_retain(value).unwrap_or(Decimal::ZERO)
}

/// What asyncpg's timestamptz encoder makes of a stamp.
type Sent = Result<Option<DateTime<Utc>>, Reason>;

/// asyncpg's timestamptz encoder: an aware datetime as its UTC instant, or
/// a refusal outside years 1..9999. A naive one is passed on as a gap, to be
/// refused after every reason Python itself has.
fn instant(stamp: Option<PyDateTime>) -> Result<Sent, Reason> {
    let Some(stamp) = stamp else {
        return Ok(Ok(None));
    };
    if stamp.offset_us.is_none() {
        return Ok(Err(Reason::NaiveStamp));
    }
    stamp
        .utc()
        .map(|utc| Ok(Some(utc)))
        .ok_or(Reason::InstantOutOfRange)
}

/// `core.landing_rows._as_date`: DuckDB 1.5.5's date grammar as far as a
/// birthday reaches it. `Ok(None)` where it cannot be a date; `Err` where
/// Python's `date()` raises `OverflowError`, a year past C's int.
fn duckdb_date(value: &str) -> Result<Option<NaiveDate>, ()> {
    let mut text = value.trim_start_matches(DUCKDB_SPACE);
    if text.starts_with('\0') {
        text = text.trim_start_matches(|c| DUCKDB_SPACE.contains(&c) || c == '\0');
    }
    let head: String = text.chars().take(5).collect();
    if head.to_lowercase() == "epoch" {
        let rest: String = text.chars().skip(5).collect();
        if rest.trim_matches(DUCKDB_SPACE).is_empty() {
            return Ok(NaiveDate::from_ymd_opt(1970, 1, 1));
        }
    }
    // `([0-9]+)([-/\\ ])([0-9]{1,2})\2([0-9]{1,2})(?![0-9])`, anchored.
    let bytes = text.as_bytes();
    let run = |from: usize| {
        bytes
            .get(from..)
            .unwrap_or_default()
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count()
    };
    let year_len = run(0);
    if year_len == 0 {
        return Ok(None);
    }
    let separator = bytes.get(year_len).copied();
    if !matches!(separator, Some(b'-' | b'/' | b'\\' | b' ')) {
        return Ok(None);
    }
    let month_at = year_len + 1;
    let month_len = run(month_at);
    if !(1..=2).contains(&month_len) || bytes.get(month_at + month_len).copied() != separator {
        return Ok(None);
    }
    let day_at = month_at + month_len + 1;
    let day_len = run(day_at);
    if !(1..=2).contains(&day_len) {
        return Ok(None);
    }
    // `_BC_TAIL`: one of DuckDB's spaces, then `(BC)` in any case.
    let end = day_at + day_len;
    if bytes
        .get(end)
        .is_some_and(|b| DUCKDB_SPACE.contains(&char::from(*b)))
        && bytes
            .get(end + 1..end + 5)
            .is_some_and(|tail| tail.eq_ignore_ascii_case(b"(bc)"))
    {
        return Ok(None);
    }
    // `date(int(year), int(month), int(day))`: all three to C's int first.
    let year_digits = text[..year_len].trim_start_matches('0');
    if year_digits.len() > 10 {
        return Err(());
    }
    let year = year_digits.parse::<i64>().unwrap_or(0);
    if year > i64::from(i32::MAX) {
        return Err(());
    }
    let month: u32 = text[month_at..month_at + month_len].parse().unwrap_or(0);
    let day: u32 = text[day_at..day_at + day_len].parse().unwrap_or(0);
    let year = i32::try_from(year).unwrap_or(0);
    Ok(if (1..=9999).contains(&year) {
        NaiveDate::from_ymd_opt(year, month, day)
    } else {
        None
    })
}

/// A dict key as Python hashes and compares it: a number by its value (`1`,
/// `1.0` and `True` are one key), text by its text, null as itself.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Key {
    Null,
    Integer(i128),
    Float(u64),
    Text(String),
}

impl Key {
    /// `None` for a list or an object, which Python cannot hash.
    fn of(id: &Value) -> Option<Key> {
        match id {
            Value::Null => Some(Key::Null),
            Value::Bool(value) => Some(Key::Integer(i128::from(*value))),
            Value::Number(number) => Some(match (number.as_i64(), number.as_u64()) {
                (Some(integer), _) => Key::Integer(i128::from(integer)),
                (None, Some(integer)) => Key::Integer(i128::from(integer)),
                _ => {
                    let float = number.as_f64().unwrap_or(f64::NAN);
                    if float.fract() == 0.0 && float.abs() < 1.7e38 {
                        // Whole and in range, so the cast is exact; -0 is 0.
                        #[allow(clippy::cast_possible_truncation)]
                        Key::Integer(float as i128)
                    } else {
                        Key::Float(float.to_bits())
                    }
                }
            }),
            Value::String(text) => Some(Key::Text(text.clone())),
            Value::Array(_) | Value::Object(_) => None,
        }
    }
}

/// Whether `sorted()` and the dicts after it can take these ids: none a list
/// or an object, and, for two or more, no null among them and no text beside
/// a number.
fn sortable(ids: &[(usize, &Value)]) -> Result<(), Refusal> {
    if let Some((index, id)) = ids
        .iter()
        .find(|(_, id)| matches!(id, Value::Array(_) | Value::Object(_)))
    {
        return Err(Refusal {
            index: *index,
            id: (*id).clone(),
            field: Field::Id,
            reason: Reason::IdNotHashable,
        });
    }
    if ids.len() < 2 {
        return Ok(());
    }
    let null = ids.iter().any(|(_, id)| id.is_null());
    let text = ids.iter().any(|(_, id)| id.is_string());
    let number = ids
        .iter()
        .any(|(_, id)| matches!(id, Value::Number(_) | Value::Bool(_)));
    if null || (text && number) {
        return Err(Refusal {
            index: 0,
            id: Value::Null,
            field: Field::Id,
            reason: Reason::IdsNotComparable,
        });
    }
    Ok(())
}

/// Python's `<` between two ids `sortable` let through: numbers by their
/// exact values, text by its code points.
fn python_order(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::String(a), Value::String(b)) => a.cmp(b),
        _ => match (exact(a), exact(b)) {
            (Exact::Integer(a), Exact::Integer(b)) => a.cmp(&b),
            (Exact::Float(a), Exact::Float(b)) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
            (Exact::Integer(a), Exact::Float(b)) => integer_against_float(a, b),
            (Exact::Float(a), Exact::Integer(b)) => integer_against_float(b, a).reverse(),
        },
    }
}

enum Exact {
    Integer(i128),
    Float(f64),
}

fn exact(value: &Value) -> Exact {
    match value {
        Value::Bool(value) => Exact::Integer(i128::from(*value)),
        Value::Number(number) => match (number.as_i64(), number.as_u64()) {
            (Some(integer), _) => Exact::Integer(i128::from(integer)),
            (None, Some(integer)) => Exact::Integer(i128::from(integer)),
            _ => Exact::Float(number.as_f64().unwrap_or(0.0)),
        },
        _ => Exact::Integer(0),
    }
}

/// An integer against a float, exactly, as Python compares them.
fn integer_against_float(integer: i128, float: f64) -> Ordering {
    if float >= 1.7e38 {
        return Ordering::Less;
    }
    if float <= -1.7e38 {
        return Ordering::Greater;
    }
    let whole = float.trunc();
    // In range and whole, so the cast is exact.
    #[allow(clippy::cast_possible_truncation)]
    let whole_integer = whole as i128;
    match integer.cmp(&whole_integer) {
        Ordering::Equal if float > whole => Ordering::Less,
        Ordering::Equal if float < whole => Ordering::Greater,
        order => order,
    }
}

#[cfg(test)]
mod tests {
    //! What the contract cannot say: how serde_json reads numbers, and the
    //! batch's rules, which the harness holds to Python's step; restated
    //! here so `cargo test` fails first.

    use super::*;

    fn object(payload: Value) -> Map<String, Value> {
        match payload {
            Value::Object(fields) => fields,
            other => panic!("not an object: {other}"),
        }
    }

    fn row(payload: Value) -> Result<BuyerRow, Refusal> {
        let buyer = from_api(0, &object(payload))?;
        bind(0, &parse(0, &buyer)?)
    }

    fn reason(payload: Value) -> (Field, Reason) {
        let refusal = row(payload).unwrap_err();
        (refusal.field, refusal.reason)
    }

    #[test]
    fn a_buyer_keycrm_serves() {
        let row = row(json!({
            "id": 7, "full_name": "Тестова Покупниця", "birthday": "1990-01-05",
            "phone": ["+380500000001", "+380500000002"], "email": "a@example.com",
            "manager": {"id": 4}, "company": {"id": 3, "name": "Компанія"},
            "shipping": [{"city": "Київ", "region": "Київська"}],
            "loyalty": [{"loyalty_program_name": "P", "loyalty_program_level_name": "Gold",
                         "discount": 5, "amount": "1200.50"}],
            "created_at": "2024-01-05T10:00:00.000000Z",
            "updated_at": "2024-01-05 12:00:00+02:00",
        }))
        .unwrap();
        assert_eq!(row.id, 7);
        assert_eq!(row.birthday, NaiveDate::from_ymd_opt(1990, 1, 5));
        assert_eq!(row.phone.as_deref(), Some("+380500000001"));
        assert_eq!(row.manager_id, Some(4));
        assert_eq!(row.company_name.as_deref(), Some("Компанія"));
        assert_eq!(row.city.as_deref(), Some("Київ"));
        assert_eq!((row.loyalty_discount, row.loyalty_amount), (5.0, 1200.5));
        assert_eq!(
            row.updated_at.unwrap().to_rfc3339(),
            "2024-01-05T10:00:00+00:00"
        );
        let contacts: Vec<(&str, &str, bool)> = row
            .contacts
            .iter()
            .map(|c| (c.contact_type, c.value.as_str(), c.is_primary))
            .collect();
        assert_eq!(
            contacts,
            [
                ("phone", "+380500000001", true),
                ("phone", "+380500000002", false),
                ("email", "a@example.com", true)
            ]
        );
    }

    #[test]
    fn the_manager_is_the_objects_and_the_payloads_only_beside_a_true_non_object() {
        let manager = |payload: Value| from_api(0, &object(payload)).unwrap().manager_id;
        assert_eq!(
            manager(json!({"manager": {"id": 4}, "manager_id": 9})),
            json!(4)
        );
        assert_eq!(
            manager(json!({"manager": null, "manager_id": 9})),
            Value::Null
        );
        assert_eq!(manager(json!({"manager_id": 9})), Value::Null);
        assert_eq!(manager(json!({"manager": 1, "manager_id": 9})), json!(9));
    }

    #[test]
    fn serde_json_reads_minus_zero_and_a_huge_integer_as_floats() {
        let minus_zero: Value = serde_json::from_str("-0").unwrap();
        assert!(minus_zero.is_f64());
        assert_eq!(
            reason(json!({ "id": minus_zero.clone() })),
            (Field::Id, Reason::MinusZero)
        );
        assert_eq!(
            reason(json!({ "id": 1, "phone": [minus_zero] })),
            (Field::Phone, Reason::MinusZero)
        );
        let huge: Value = serde_json::from_str("100000000000000000000").unwrap();
        assert_eq!(
            reason(json!({ "id": 1, "phone": ["x", huge.clone()] })),
            (Field::Contacts, Reason::IntegerPastU64)
        );
        assert_eq!(
            reason(json!({ "id": huge })),
            (Field::Id, Reason::OutOfRange)
        );
        let row = row(json!({"id": 1, "phone": [380_501_234_567_u64, 1.5]})).unwrap();
        let values: Vec<&str> = row.contacts.iter().map(|c| c.value.as_str()).collect();
        assert_eq!(values, ["380501234567", "1.5"]);
    }

    #[test]
    fn python_refuses_before_this_port_names_a_gap() {
        let minus_zero: Value = serde_json::from_str("-0").unwrap();
        assert_eq!(
            reason(json!({ "id": minus_zero, "note": 5 })),
            (Field::Note, Reason::NotText)
        );
        assert_eq!(
            reason(json!({
                "id": 1, "created_at": "2024-01-05T10:00:00",
                "updated_at": "0001-01-01T00:00:00+04:00",
            })),
            (Field::UpdatedAt, Reason::InstantOutOfRange)
        );
        assert_eq!(
            reason(json!({ "id": 1, "created_at": "2024-01-05T10:00:00" })),
            (Field::CreatedAt, Reason::NaiveStamp)
        );
    }

    #[test]
    fn a_birthday_reads_as_duckdb_reads_it() {
        let date = |y, m, d| Ok(NaiveDate::from_ymd_opt(y, m, d));
        assert_eq!(duckdb_date("1990-01-05"), date(1990, 1, 5));
        assert_eq!(duckdb_date(" \t1990/1/5"), date(1990, 1, 5));
        assert_eq!(duckdb_date("1990-01-05T10:00"), date(1990, 1, 5));
        assert_eq!(duckdb_date("\0\0 1990-01-05"), date(1990, 1, 5));
        assert_eq!(duckdb_date("EPOCH  "), date(1970, 1, 1));
        assert_eq!(duckdb_date("1990-01-051"), Ok(None));
        assert_eq!(duckdb_date("1990-01-05 (bc)"), Ok(None));
        assert_eq!(duckdb_date("1990-02-30"), Ok(None));
        assert_eq!(duckdb_date("0000-01-01"), Ok(None));
        assert_eq!(duckdb_date("2147483647-01-01"), Ok(None));
        assert_eq!(duckdb_date("2147483648-01-01"), Err(()));
        assert_eq!(duckdb_date("99999999999999999999-13-45"), Err(()));
        assert_eq!(duckdb_date("000000000001990-01-05"), date(1990, 1, 5));
    }

    #[test]
    fn the_loyalty_figures_are_float_of_value_or_zero() {
        let figures = |loyalty: Value| {
            let buyer = from_api(0, &object(json!({ "loyalty": [loyalty] }))).unwrap();
            (buyer.loyalty_discount, buyer.loyalty_amount)
        };
        assert_eq!(figures(json!({"discount": "", "amount": null})), (0.0, 0.0));
        assert_eq!(
            figures(json!({"discount": true, "amount": " 1_000.5 "})),
            (1.0, 1000.5)
        );
        let raised = |loyalty: Value| {
            from_api(0, &object(json!({ "loyalty": [loyalty] })))
                .unwrap_err()
                .reason
        };
        assert_eq!(raised(json!({"discount": "abc"})), Reason::NotAFloat);
        assert_eq!(raised(json!({"discount": [1]})), Reason::NotAFloat);
        assert_eq!(raised(json!({"discount": "١٢"})), Reason::UnicodeDigits);
        let first = from_api(0, &object(json!({ "loyalty": ["x"] }))).unwrap_err();
        assert_eq!(
            (first.field, first.reason),
            (Field::Loyalty, Reason::NotAnObject)
        );
    }

    #[test]
    fn a_figure_is_judged_on_its_shortest_text_near_the_bound() {
        assert_eq!(numeric(999.994, (5, 2)), Ok(()));
        assert_eq!(numeric(999.995, (5, 2)), Err(Reason::TooLarge));
        assert_eq!(numeric(-999.995, (5, 2)), Err(Reason::TooLarge));
        assert_eq!(numeric(1000.0, (5, 2)), Err(Reason::TooLarge));
        assert_eq!(numeric(9_999_999_999.994, (12, 2)), Ok(()));
        assert_eq!(numeric(f64::NAN, (5, 2)), Err(Reason::NotFinite));
        assert_eq!(numeric(f64::INFINITY, (12, 2)), Err(Reason::NotFinite));
    }

    #[test]
    fn a_batch_keeps_the_later_payload_by_pythons_equality_in_portions() {
        let batch = batch(&[
            json!({"id": 9, "full_name": "nine"}),
            json!({"id": 1, "full_name": "first"}),
            json!(null),
            json!("not an object"),
            json!({}),
            json!({"id": 1.0, "full_name": "float one"}),
            json!({"id": 1, "full_name": "second"}),
        ])
        .unwrap();
        let rows: Vec<(i32, &str)> = batch.portions[0]
            .iter()
            .filter_map(Carried::row)
            .map(|row| (row.id, row.full_name.as_str()))
            .collect();
        assert_eq!(rows, [(1, "second"), (9, "nine")]);
        assert!(batch.skipped.is_empty());
        let many: Vec<Value> = (0..1100).rev().map(|id| json!({ "id": id })).collect();
        let many = super::batch(&many).unwrap();
        let sizes: Vec<usize> = many.portions.iter().map(Vec::len).collect();
        assert_eq!(sizes, [500, 500, 100]);
        // The step sorts the buyers by id before the parse: 0..499 first.
        assert_eq!(many.portions[0][0].row().map(|row| row.id), Some(0));
    }

    #[test]
    fn a_buyer_skipped_late_keeps_its_place_in_its_portion() {
        let batch = batch(&[
            json!({"id": 3, "created_at": "2024-01-05T10:00:00"}),
            json!({"id": 2, "created_at": "0001-01-01T00:00:00+04:00"}),
            json!({"id": 1}),
            json!({"id": 4, "note": 5}),
        ])
        .unwrap();
        let carried: Vec<(Option<i32>, Option<Reason>)> = batch.portions[0]
            .iter()
            .map(|carried| match carried {
                Carried::Row(row) => (Some(row.id), None),
                Carried::Unsent(refusal) => (None, Some(refusal.reason)),
            })
            .collect();
        assert_eq!(
            carried,
            [
                (Some(1), None),
                (None, Some(Reason::InstantOutOfRange)),
                (None, Some(Reason::NaiveStamp)),
            ]
        );
        assert!(batch.portions[0].iter().any(Carried::fails_the_portion));
        assert_eq!(batch.skipped.len(), 1, "the note, before any portion");
        // `-0` is Python's 0, and serde_json's -0.0: it sorts at 0, and is
        // one key with 0.
        let zero = super::batch(&[json!({"id": 5}), json!({"id": -0.0})]).unwrap();
        assert_eq!(
            zero.portions[0]
                .iter()
                .map(|carried| carried.row().map(|row| row.id))
                .collect::<Vec<_>>(),
            [None, Some(5)]
        );
        assert!(!zero.portions[0].iter().any(Carried::fails_the_portion));
        let one_key = super::batch(&[json!({"id": 0, "full_name": "x"}), json!({"id": -0.0})]);
        assert!(matches!(one_key, Err(Refused::EveryBuyer(skipped)) if skipped.len() == 1));
    }

    #[test]
    fn what_stops_a_batch() {
        let stopped = |payloads: &[Value]| match batch(payloads).unwrap_err() {
            Refused::Batch(refusal) => refusal.reason,
            Refused::EveryBuyer(_) => panic!("refused as every buyer"),
        };
        assert_eq!(
            stopped(&[json!({"id": 1}), json!({"id": null})]),
            Reason::IdsNotComparable
        );
        assert_eq!(
            stopped(&[json!({"id": 1}), json!({"id": "2"})]),
            Reason::IdsNotComparable
        );
        assert_eq!(stopped(&[json!({"id": [1]})]), Reason::IdNotHashable);
        assert_eq!(
            stopped(&[json!({"id": 1, "created_at": 5})]),
            Reason::StampNotText
        );
        assert_eq!(
            stopped(&[json!({"id": 1, "phone": {"a": 1}})]),
            Reason::NotAList
        );
        assert_eq!(
            stopped(&[json!({"id": 1, "birthday": "3000000000-01-01"})]),
            Reason::YearOverflow
        );
        assert!(matches!(
            batch(&[json!({"id": null})]),
            Err(Refused::EveryBuyer(_))
        ));
        assert!(matches!(
            batch(&[json!({"id": "1"}), json!({"id": "2"})]),
            Err(Refused::EveryBuyer(_))
        ));
        assert_eq!(
            batch(&[]).unwrap(),
            Batch {
                portions: vec![],
                skipped: vec![],
                unreadable_birthdays: vec![]
            }
        );
    }

    #[test]
    fn the_statements_name_the_tables_they_are_given() {
        assert!(upsert_sql(SHADOW_TABLE).starts_with("\nINSERT INTO bronze.buyers_rust ("));
        assert_eq!(
            delete_contacts_sql(SHADOW_CONTACTS),
            "DELETE FROM bronze.buyer_contacts_rust WHERE buyer_id = $1"
        );
        assert!(insert_contact_sql(SHADOW_CONTACTS).contains("bronze.buyer_contacts_rust ("));
    }
}
