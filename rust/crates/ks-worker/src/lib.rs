//! The core's jobs in Rust (plan, revision 4). К1 is [`ch_sync`], the hourly
//! ClickHouse copy. К2 is the load from KeyCRM, one landing at a time
//! ([`landing`]), reading the payloads with Python's own answers where Rust's
//! differ ([`py`]): every batch Python hands over is written live
//! ([`k2_live`]); chain 6's two share their transaction ([`k2_catalogue`])
//! and the products write the catalogue's history after it
//! ([`catalogue_versions`]). The buyers' gender verdicts are decided by a
//! copy of `core.gender`'s rules ([`gender`]), held to Python's by a contract
//! and a seeded comparison. Python has no writer left of either.
//! К3 begins with the UTM parse ([`utm`]): `core.utm_classify`'s parser and
//! classifier, the same way; and the `pg_warehouse_derive` job ([`derive`]),
//! Python's statements sent to the shadow's tables, and to the live ones once
//! a person switches the job. К5 begins with the client that will ask KeyCRM
//! ([`keycrm`]), which no job calls yet. `src/main.rs` is the process that
//! runs them.

pub mod catalogue_versions;
pub mod ch_sync;
pub mod derive;
pub mod gender;
pub mod k2_catalogue;
pub mod k2_live;
pub mod keycrm;
pub mod landing;
pub mod py;
pub mod utm;
