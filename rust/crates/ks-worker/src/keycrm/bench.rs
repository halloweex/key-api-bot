//! `ks-worker keycrm-ask --questions FILE`: the client against the fake
//! KeyCRM of `tests/integration/test_rust_k5_keycrm.py`, which holds what
//! comes out to what Python's client gives. FILE is one JSON object:
//!
//! ```text
//! {"ask": [{"question": "users"},
//!          {"question": "orders_created", "values": {"start": …, "end": …}},
//!          {"question": "order", "id": 7, "after_s": 60},
//!          {"question": "buyer", "ids": [1, 2, 3]}],
//!  "silence_s": 0.3, "attempt_s": 1, "body": 1000}
//! ```
//!
//! The questions go one after another, `after_s` seconds apart by a clock that
//! nothing waits for, each through a client of its own: what they share is the
//! process's breaker. The last three are [`Bounds`]'. Out comes a JSON list of
//! how each ended. Only a KeyCRM on this machine is asked: nothing here can
//! send a request to the real one, by hand either.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use hyper::Uri;
use ks_core::config;
use serde_json::{Value, json};

use super::load::{LOAD, Question};
use super::{Bounds, Client, Element, Error, Listing, Unfinished, World};

/// A clock that waiting moves and nothing else does. What was waited, and
/// how often the gate was passed, is noted down.
struct Clock {
    start: Instant,
    notes: Mutex<Notes>,
}

#[derive(Default)]
struct Notes {
    passed: Duration,
    waits: Vec<f64>,
    gates: u32,
}

impl Clock {
    fn notes(&self) -> MutexGuard<'_, Notes> {
        self.notes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl World for Arc<Clock> {
    fn now(&self) -> Instant {
        self.start + self.notes().passed
    }

    async fn sleep(&self, time: Duration) {
        let mut notes = self.notes();
        notes.passed += time;
        notes.waits.push(time.as_secs_f64());
    }

    fn jitter(&self) -> f64 {
        0.5
    }

    async fn gate(&self) {
        self.notes().gates += 1;
    }
}

/// How each question in `file` ended, or why none was asked.
pub async fn ask(file: &str) -> Result<Value, String> {
    let file: Value = serde_json::from_str(file).map_err(|e| e.to_string())?;
    only_here()?;
    let usual = Bounds::default();
    let seconds = |name: &str, usual| file[name].as_f64().map_or(usual, Duration::from_secs_f64);
    let bounds = Bounds {
        silence: seconds("silence_s", usual.silence),
        attempt: seconds("attempt_s", usual.attempt),
        body: file["body"]
            .as_u64()
            .map_or(usual.body, |bytes| bytes as usize),
    };
    let clock = Arc::new(Clock {
        start: Instant::now(),
        notes: Mutex::default(),
    });
    let mut ends = Vec::new();
    for asked in file["ask"].as_array().ok_or("no list of questions")? {
        let question = asked["question"].as_str();
        let question = question.and_then(|name| LOAD.questions.get(name));
        let question = question.ok_or_else(|| format!("no question of the load: {asked}"))?;
        clock.notes().passed += Duration::from_secs_f64(asked["after_s"].as_f64().unwrap_or(0.0));
        let client = Client::new(bounds, Arc::clone(&clock)).map_err(|e| e.to_string())?;
        let mut end = answer(&client, question, asked).await;
        let mut notes = clock.notes();
        end["waits"] = json!(std::mem::take(&mut notes.waits));
        end["gates"] = json!(std::mem::take(&mut notes.gates));
        ends.push(end);
    }
    Ok(Value::Array(ends))
}

fn only_here() -> Result<(), String> {
    let name = &LOAD.rules.base_url_env;
    let url = config::raw(name).and_then(|url| url.parse::<Uri>().ok());
    match url.as_ref().and_then(Uri::host) {
        Some("127.0.0.1" | "localhost" | "[::1]") => Ok(()),
        _ => Err(format!("{name} is not a KeyCRM on this machine")),
    }
}

async fn answer<W: World>(client: &Client<W>, question: &Question, asked: &Value) -> Value {
    if let Some(ids) = asked["ids"].as_array() {
        let ids: Vec<i64> = ids.iter().filter_map(Value::as_i64).collect();
        let records = client.each(question, &ids).await;
        let failed = records.failed.iter();
        let failed: Vec<Value> = failed
            .map(|(id, error)| json!([id, failure(error)]))
            .collect();
        return json!({ "end": "records", "found": [texts(&records.found)],
                       "absent": records.absent, "failed": failed });
    }
    if let Some(id) = asked["id"].as_i64() {
        return match client.one(question, id).await {
            Ok(record) => json!({ "end": "record", "found": [texts(&[record])] }),
            Err(error) => failure(&error),
        };
    }
    let values = asked["values"].as_object().into_iter().flatten();
    let values: Vec<(&str, &str)> = values
        .filter_map(|(name, value)| Some((name.as_str(), value.as_str()?)))
        .collect();
    let unfinished = match client.list(question, &values).await {
        Ok(listing) => return pages("whole", &listing),
        Err(unfinished) => unfinished,
    };
    let mut end = match &unfinished {
        Unfinished::Short { listing, missing } => {
            let mut end = pages("short", listing);
            end["missing"] = json!(missing);
            end
        }
        Unfinished::Truncated { .. } => json!({ "end": "truncated" }),
        Unfinished::Failed { page, error } => {
            let mut end = failure(error);
            end["page"] = json!(page);
            end
        }
    };
    end["error"] = json!(unfinished.to_string());
    end
}

fn texts(elements: &[Element]) -> Vec<&str> {
    elements.iter().map(|element| element.text.get()).collect()
}

fn pages(end: &str, listing: &Listing) -> Value {
    let pages = listing.pages.iter();
    let (found, totals): (Vec<_>, Vec<_>) = pages
        .map(|page| (texts(&page.elements), page.total))
        .unzip();
    json!({ "end": end, "found": found, "totals": totals })
}

fn failure(error: &Error) -> Value {
    let (end, detail) = match error {
        Error::Connection { retry_after, .. } => ("connection", json!(retry_after)),
        Error::Api { status, .. } => ("api", json!(status)),
        Error::Data(_) => ("data", Value::Null),
        Error::BreakerOpen => ("breaker", Value::Null),
    };
    json!({ "end": end, "detail": detail, "error": error.to_string() })
}
