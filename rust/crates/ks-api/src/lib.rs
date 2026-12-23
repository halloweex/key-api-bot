//! The Rust service behind `GET /api/revenue/trend` of the KoreanStory
//! dashboard, answer for answer with the Python app over the same Postgres.
//!
//! It answers the route in production since the owner's yes of 2026-12-02
//! (`nginx/rust/routes.conf`), and nobody stands behind it: a request it
//! cannot answer is refused in the app's own words (`outage`).
//! `tests/integration/test_rust_pilot_trend.py` sends both services the same
//! requests and requires the same answers, and `test_rust_pilot_access.py`
//! does the same for who may ask.

pub mod access;
pub mod gold;
pub mod health;
mod http;
pub mod outage;
pub mod params;
pub mod period;
pub mod pgread;
pub mod pyrt;
#[rustfmt::skip]
mod pytables;
pub mod schema;
pub mod stats;
pub mod strptime;
pub mod trend;
pub mod validate;

pub use http::{AppState, router};
