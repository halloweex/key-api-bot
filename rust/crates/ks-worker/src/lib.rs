//! The core's jobs in Rust (plan, revision 4). К1 ports one: [`ch_sync`],
//! the hourly ClickHouse copy. К2 ports the load from KeyCRM one table at a
//! time, into a shadow beside each ([`landing`]), reading the payloads with
//! Python's own answers where Rust's differ ([`py`]), and replays the journal
//! of what Python's writers were handed into those shadows ([`k2_replay`]).
//! A landing a person switches to it is written live ([`k2_live`]); chain
//! 6's two share their transaction ([`k2_catalogue`]) and the products write
//! the catalogue's history after it ([`catalogue_versions`]). The buyers'
//! gender verdicts are decided by a copy of `core.gender`'s rules
//! ([`gender`]), held to Python's by a contract and a seeded comparison.
//! К3 begins with the UTM parse ([`utm`]): `core.utm_classify`'s parser and
//! classifier, the same way; and the `pg_warehouse_derive` job as library
//! code ([`derive`]), Python's statements sent to the shadow's tables.
//! `src/main.rs` is the process that runs them.

pub mod catalogue_versions;
pub mod ch_sync;
pub mod derive;
pub mod gender;
pub mod k2_catalogue;
pub mod k2_live;
pub mod k2_replay;
pub mod landing;
pub mod py;
pub mod utm;
