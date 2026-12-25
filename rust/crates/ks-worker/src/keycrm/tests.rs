//! What needs no KeyCRM: the contract, the breaker by its clock, the shapes
//! an answer can take, silence on a connection, and the key. The client whole
//! is held to Python's by `tests/integration/test_rust_k5_keycrm.py`.

use std::io;

use hyper::StatusCode;
use hyper::header::{HeaderMap, RETRY_AFTER};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

use super::load::{LOAD_JSON, Load, query};
use super::wire::{Quiet, retry_after, unanswered};
use super::*;

fn cases(name: &str) -> Vec<Value> {
    let contract: Value = serde_json::from_str(LOAD_JSON).unwrap();
    let cases = contract[name].as_array().unwrap().clone();
    assert!(cases.len() > 4, "{name}");
    cases
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

fn raw(json: &str) -> Box<RawValue> {
    RawValue::from_string(json.to_owned()).unwrap()
}

#[test]
fn the_load_asks_these_ten_questions() {
    let names: Vec<&str> = LOAD.questions.keys().map(String::as_str).collect();
    assert_eq!(
        names.join(" "),
        "buyer categories expense_types offers order orders_created orders_updated products \
         stocks users"
    );
    assert!(Load::read("{}").is_err());
}

#[test]
fn every_request_target_is_the_one_httpx_sends() {
    for case in cases("target_cases") {
        let values = case[1].as_object().unwrap();
        let values: Vec<(&str, &str)> = values.iter().map(|(k, v)| (k.as_str(), text(v))).collect();
        let question = &LOAD.questions[text(&case[0])];
        let target = question.target(&values, case[2].as_i64().unwrap());
        assert_eq!(target.as_deref(), Ok(text(&case[3])));
    }
    // A window without its end is no question.
    let half = LOAD.questions["orders_created"].target(&[("start", "2026-01-20")], 1);
    assert!(half.unwrap_err().contains("{end}"));
}

#[test]
fn every_query_is_written_as_httpx_writes_it() {
    for case in cases("query_cases") {
        let pairs = case[0].as_array().unwrap().iter();
        let pairs: Vec<(String, String)> = pairs
            .map(|pair| (text(&pair[0]).to_owned(), text(&pair[1]).to_owned()))
            .collect();
        assert_eq!(query(&pairs), text(&case[1]));
    }
}

fn wire() -> Wire {
    let key = ApiKey::new("not-a-key").unwrap();
    Wire::new("http://127.0.0.1:9".into(), key, Bounds::default()).unwrap()
}

#[test]
fn every_status_ends_as_in_python() {
    let wire = wire();
    let mut judged = 0;
    for run in cases("status_runs") {
        for status in run[0].as_u64().unwrap()..=run[1].as_u64().unwrap() {
            let code = StatusCode::from_u16(status as u16).unwrap();
            let end = match wire.judged(code, &HeaderMap::new(), b"{\"data\":[]}") {
                Ok(answer) => {
                    assert_eq!(answer.get(), "{\"data\":[]}");
                    "answer"
                }
                Err(Error::Api { status: told, .. }) => {
                    assert_eq!(u64::from(told), status);
                    "api"
                }
                Err(Error::Connection { .. }) => "connection",
                Err(error) => panic!("{status}: {error}"),
            };
            assert_eq!(end, text(&run[2]), "{status}");
            judged += 1;
        }
    }
    assert_eq!(judged, 400);
}

#[test]
fn every_retry_after_is_read_as_in_python() {
    for case in cases("retry_after_cases") {
        let mut headers = HeaderMap::new();
        if let Some(text) = case[0].as_str() {
            headers.insert(RETRY_AFTER, text.parse().unwrap());
        }
        assert_eq!(
            retry_after(&LOAD.rules, &headers),
            case[1].as_f64().unwrap(),
            "{case}"
        );
    }
    // httpx joins two of them, and "7, 9" is no number.
    let twice = HeaderMap::from_iter(["7", "9"].map(|s| (RETRY_AFTER, s.parse().unwrap())));
    assert_eq!(
        retry_after(&LOAD.rules, &twice),
        LOAD.rules.retry_after_default_s
    );
}

#[test]
fn a_repeated_attempt_waits_longer_and_never_less_than_keycrm_asks() {
    let pause = |attempt, jitter, asked| pause(&LOAD.rules, attempt, jitter, asked);
    assert_eq!(
        [1, 2, 3, 9].map(|n| pause(n, 0.0, None)),
        [1.0, 2.0, 4.0, 30.0]
    );
    assert_eq!(pause(2, 0.5, None), 2.1);
    assert_eq!(pause(1, 0.5, Some(7.0)), 7.0);
    assert_eq!(pause(9, 1.0, Some(7.0)), 33.0);
}

const SECOND: Duration = Duration::from_secs(1);

/// A breaker that five failures have opened, and when the last one was.
fn opened() -> (Breaker, Instant) {
    let (breaker, now) = (Breaker::new(), Instant::now());
    for _ in 0..5 {
        assert!(breaker.admits(&LOAD.rules, now));
        breaker.failed(&LOAD.rules, now);
    }
    (breaker, now)
}

#[test]
fn five_failures_in_a_row_open_the_breaker_for_a_minute() {
    let (rules, now) = (&LOAD.rules, Instant::now());
    let breaker = Breaker::new();
    for _ in 0..9 {
        for _ in 0..4 {
            breaker.failed(rules, now);
        }
        assert!(breaker.admits(rules, now));
        breaker.succeeded();
    }
    let (breaker, failed_at) = opened();
    assert!(!breaker.admits(rules, failed_at + 59 * SECOND));
    // The answer to a request sent before it opened does not close it, and
    // a failure of one starts the minute again.
    breaker.succeeded();
    assert!(!breaker.admits(rules, failed_at + 59 * SECOND));
    breaker.failed(rules, failed_at + 59 * SECOND);
    assert!(!breaker.admits(rules, failed_at + 60 * SECOND));
    assert!(breaker.admits(rules, failed_at + 119 * SECOND));
}

#[test]
fn a_trial_closes_the_breaker_or_opens_it_again() {
    let rules = &LOAD.rules;
    let (breaker, failed_at) = opened();
    let trial = failed_at + 60 * SECOND;
    assert!(breaker.admits(rules, trial));
    breaker.failed(rules, trial);
    assert!(!breaker.admits(rules, trial + 59 * SECOND));
    assert!(breaker.admits(rules, trial + 60 * SECOND));
    breaker.succeeded();
    for _ in 0..4 {
        breaker.failed(rules, trial + 60 * SECOND);
    }
    assert!(breaker.admits(rules, trial + 60 * SECOND));
}

#[test]
fn while_no_trial_gets_a_verdict_one_goes_out_a_minute() {
    // tests/unit/test_keycrm_breaker_recovers.py: a maintenance page for ten
    // minutes, asked for every second. Waiting for a verdict that never
    // comes, the breaker refused every request until the process restarted.
    let (breaker, failed_at) = opened();
    let trials = (60..660).filter(|n| breaker.admits(&LOAD.rules, failed_at + *n * SECOND));
    assert_eq!(trials.count(), 2 + 9);
    breaker.succeeded();
    assert!(breaker.admits(&LOAD.rules, failed_at + 660 * SECOND));
}

#[test]
fn an_answer_that_is_no_page_is_not_an_empty_one() {
    for no_page in [
        "{\"status\":\"success\"}",
        "{\"data\":null}",
        "{\"data\":{}}",
        "[]",
        "7",
    ] {
        assert!(
            matches!(Page::read(&raw(no_page)), Err(Error::Data(_))),
            "{no_page}"
        );
    }
    let page = Page::read(&raw("{\"total\":0,\"data\":[]}")).unwrap();
    assert_eq!((page.elements.len(), page.total), (0, Some(0)));
}

#[test]
fn an_element_is_the_text_keycrm_served() {
    let served = "{ \"id\": 7, \"price\": 1.50,\n \"sku\": 12345678901234567890123, \
                  \"n\": \"\\u0457\\/\", \"id\": 8 }";
    let page = raw(&format!(
        "{{\"data\":[{served}, {{\"id\":\"9\"}}, 5],\"total\":3.0}}"
    ));
    let page = Page::read(&page).unwrap();
    let elements: Vec<_> = page.elements.iter().map(|e| (e.id, e.text.get())).collect();
    // The last `id` of two, as Python reads it; no id where it is no number.
    assert_eq!(
        elements,
        [(Some(8), served), (None, "{\"id\":\"9\"}"), (None, "5")]
    );
    assert_eq!(page.total, None);
}

#[test]
fn a_listing_is_short_by_the_rows_keycrm_counted() {
    let listing = |pages: &[(&[i64], Value)]| Listing {
        pages: pages
            .iter()
            .map(|(ids, total)| {
                let data: Vec<Value> = ids.iter().map(|id| json!({ "id": id })).collect();
                let page = json!({ "data": data, "total": total }).to_string();
                Page::read(&raw(&page)).unwrap()
            })
            .collect(),
    };
    for (pages, missing) in [
        (&[(&[1, 2][..], json!(4)), (&[3, 4], json!(4))][..], Some(0)),
        (&[(&[1, 2], json!(4)), (&[2, 3], json!(4))], Some(1)),
        // A row came while the pages were read, or one left, or all did.
        (&[(&[1, 2], json!(3)), (&[3, 4], json!(4))], Some(0)),
        (&[(&[1, 2], json!(4)), (&[3], json!(3))], Some(1)),
        (&[(&[1, 2], json!(4)), (&[], json!(0))], Some(2)),
        (&[(&[1, 2], json!(1))], Some(0)),
        (&[(&[], json!(5))], Some(5)),
        // A page that does not say how many leaves the others' word.
        (&[(&[1, 2], json!(4)), (&[3], json!(null))], Some(1)),
        (&[(&[1, 2], json!(4)), (&[], json!("4"))], Some(2)),
        // Not to be known.
        (&[(&[1, 2], json!(null))], None),
        (&[], None),
    ] {
        let listing = listing(pages);
        assert_eq!(listing.missing(), missing, "{pages:?}");
        assert_eq!(
            listing.ended().is_ok(),
            missing.is_none_or(|n| n == 0),
            "{pages:?}"
        );
    }
}

#[test]
fn a_customer_is_not_in_what_an_unfinished_listing_says() {
    let page = raw("{\"total\":3,\"data\":[{\"id\":7,\"full_name\":\"Invented Name\"}]}");
    let pages = vec![Page::read(&page).unwrap()];
    let short = Listing { pages }.ended().unwrap_err();
    assert_eq!(
        short.to_string(),
        "short: KeyCRM counted 2 more than it served"
    );
    let printed = format!("{short:?}");
    assert!(
        printed.contains("Element(Some(7))") && !printed.contains("Invented"),
        "{printed}"
    );
}

#[test]
fn the_key_is_printed_nowhere() {
    let key = ApiKey::new("not-a-key").unwrap();
    let client = Client {
        wire: wire(),
        breaker: &BREAKER,
        world: Live,
    };
    let printed = format!("{key} {key:?} {:?} {:?}", key.header(), client.wire.headers);
    assert!(
        !printed.contains("not-a-key") && printed.contains("Sensitive"),
        "{printed}"
    );
    let echoed = client.wire.judged(
        StatusCode::UNAUTHORIZED,
        &HeaderMap::new(),
        format!("Bearer not-a-key is not known{}", "!".repeat(900)).as_bytes(),
    );
    let refused = echoed.unwrap_err().to_string();
    assert!(
        refused.contains("Bearer <key> is not known!") && refused.len() < 600,
        "{refused}"
    );
    assert!(ApiKey::new("not\na-key").is_none());
}

#[test]
fn only_a_timeout_asks_to_be_waited() {
    let wait = |error: io::Error| match unanswered(&error) {
        Error::Connection { retry_after, .. } => retry_after,
        other => panic!("{other}"),
    };
    let timeout = || io::Error::from(io::ErrorKind::TimedOut);
    assert_eq!(wait(timeout()), Some(LOAD.rules.retry_after_timeout_s));
    // As a TLS handshake that timed out comes out of hyper-rustls.
    assert_eq!(wait(io::Error::other(timeout())), Some(5.0));
    assert_eq!(wait(io::ErrorKind::ConnectionReset.into()), None);
}

const SILENCE: Duration = Duration::from_secs(30);

/// A connection held to `SILENCE`, and its other end.
fn connection() -> (TokioIo<Quiet<TokioIo<DuplexStream>>>, DuplexStream) {
    let (ours, theirs) = tokio::io::duplex(64);
    (
        TokioIo::new(Quiet::new(TokioIo::new(ours), SILENCE)),
        theirs,
    )
}

/// When the read of a second byte ended, in seconds, and how.
async fn second_byte(
    start: tokio::time::Instant,
    ours: &mut (impl AsyncReadExt + Unpin),
) -> (u64, bool) {
    let ended = ours.read_exact(&mut [0; 2]).await;
    let timed_out = ended.is_err_and(|error| error.kind() == io::ErrorKind::TimedOut);
    (start.elapsed().as_secs(), timed_out)
}

#[tokio::test(start_paused = true)]
async fn every_byte_starts_the_silence_again() {
    let start = tokio::time::Instant::now();
    let (mut ours, mut theirs) = connection();
    let trickle = async {
        for _ in 0..2 {
            tokio::time::sleep(SILENCE - SECOND).await;
            theirs.write_all(b".").await.unwrap();
        }
    };
    let (ended, ()) = tokio::join!(second_byte(start, &mut ours), trickle);
    assert_eq!(ended, (58, false));
    assert_eq!(second_byte(start, &mut ours).await, (88, true));
}

#[tokio::test(start_paused = true)]
async fn the_silence_counts_from_the_request_and_not_from_an_idle_read() {
    let start = tokio::time::Instant::now();
    let (ours, _theirs) = connection();
    let (mut read, mut write) = tokio::io::split(ours);
    let request = async {
        tokio::time::sleep(SILENCE - SECOND).await;
        write.write_all(b"GET").await.unwrap();
    };
    let (ended, ()) = tokio::join!(second_byte(start, &mut read), request);
    assert_eq!(ended, (59, true));
}
