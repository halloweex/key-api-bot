//! The Rust service behind `GET /api/revenue/trend`, the chart of the
//! KoreanStory dashboard, over the Postgres the Python app reads.
//!
//! It answers the route in production since the owner's yes of 2026-12-02
//! (`nginx/rust/routes.conf`), and nobody else does: the app's copy is
//! deleted, and a request this cannot answer is refused in the app's own words
//! (`outage`). `tests/integration/test_rust_pilot_trend.py` holds the answers
//! to the app's, recorded before its copy went, and to what the app still
//! says beside the chart; `test_rust_pilot_access.py` asks both services who
//! may ask, and requires the same answer.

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
