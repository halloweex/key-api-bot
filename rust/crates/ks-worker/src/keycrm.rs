//! The KeyCRM client of the load (К5): `core/keycrm.py` and
//! `core/resilience.py` in Rust, asking what Python asks and ending the same
//! way. `tests/integration/test_rust_k5_keycrm.py` runs both against one fake
//! KeyCRM and compares what each asked and how each ended.
//!
//! Only the bench ([`bench`]) calls it: `ks-worker run` has no loader yet.
//!
//! A part of a listing never passes for the whole. [`Client::list`] is `Ok`
//! only for a listing that ended with a page shorter than the others and
//! brought every row that any of its pages counted; anything else is an
//! [`Unfinished`] that says why. Python's client ends a listing in silence at
//! an empty body, at a page without `data` and where fewer rows came than its
//! `total`: this one does not.

pub mod bench;
pub mod breaker;
pub mod load;
#[cfg(test)]
mod tests;
mod wire;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use hyper::header::HeaderValue;
use ks_core::config::{self, ConfigError};
use serde_json::value::RawValue;

use breaker::Breaker;
use load::{LOAD, Question, Rules};
pub use wire::Bounds;
use wire::Wire;

/// The process's one breaker: KeyCRM being down is one fact, whoever met it.
static BREAKER: Breaker = Breaker::new();

/// The key. It goes into the header of every request and nowhere else.
#[derive(Clone)]
pub struct ApiKey(HeaderValue);

impl ApiKey {
    /// None for a key no header can carry.
    pub fn new(key: &str) -> Option<ApiKey> {
        let mut header = HeaderValue::from_str(&format!("Bearer {key}")).ok()?;
        header.set_sensitive(true);
        Some(ApiKey(header))
    }

    fn header(&self) -> HeaderValue {
        self.0.clone()
    }

    /// The first `most` characters of an answer, without the key should it
    /// echo the request.
    fn hidden_in(&self, text: &str, most: usize) -> String {
        let header = self.0.to_str().unwrap_or_default();
        let key = header.strip_prefix("Bearer ").unwrap_or(header);
        text.replace(key, "<key>").chars().take(most).collect()
    }
}

impl fmt::Display for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<key>")
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// What the client takes from outside, so that no test waits.
pub trait World: Send + Sync {
    fn now(&self) -> Instant;
    fn sleep(&self, time: Duration) -> impl Future<Output = ()> + Send;
    /// `random.random()`.
    fn jitter(&self) -> f64;
    /// Waited for before every attempt, a repeated one too: the place of the
    /// request budget that Python and Rust will share.
    fn gate(&self) -> impl Future<Output = ()> + Send;
}

/// The process's clock, and a gate that is always open.
#[derive(Clone, Copy, Debug)]
pub struct Live;

impl World for Live {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep(&self, time: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(time)
    }

    fn jitter(&self) -> f64 {
        RandomState::new().build_hasher().finish() as f64 / u64::MAX as f64
    }

    async fn gate(&self) {}
}

/// How a request ended without what was asked for.
#[derive(Clone, Debug, PartialEq)]
pub enum Error {
    /// No answer, a 429 or a 5xx, at every attempt.
    Connection {
        what: String,
        /// Seconds the last attempt asked to be waited.
        retry_after: Option<f64>,
    },
    /// KeyCRM refused: any other 4xx.
    Api { status: u16, body: String },
    /// An answer that is not what was asked for.
    Data(String),
    /// Nothing was sent: too many requests in a row have failed.
    BreakerOpen,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Connection { what, .. } => write!(f, "KeyCRM did not answer: {what}"),
            Error::Api { status, body } => write!(f, "KeyCRM refused, HTTP {status}: {body}"),
            Error::Data(what) => write!(f, "KeyCRM's answer is no use: {what}"),
            Error::BreakerOpen => f.write_str("KeyCRM is not asked: its breaker is open"),
        }
    }
}

impl std::error::Error for Error {}

/// One order, product or buyer: the text KeyCRM served, untouched.
#[derive(Clone)]
pub struct Element {
    /// Its `id`, where it is a whole number.
    pub id: Option<i64>,
    pub text: Box<RawValue>,
}

/// Which one, and none of its text: that names a customer, and what holds
/// elements ends up in a log.
impl fmt::Debug for Element {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Element({:?})", self.id)
    }
}

#[derive(Clone, Debug)]
pub struct Page {
    pub elements: Vec<Element>,
    /// How many rows KeyCRM said the listing has, when it served this page.
    pub total: Option<i64>,
}

/// A listing, page by page as it was served.
#[derive(Clone, Debug, Default)]
pub struct Listing {
    pub pages: Vec<Page>,
}

/// Why a listing is not the whole one.
#[derive(Clone, Debug)]
pub enum Unfinished {
    /// The last page the client asks for came full: there may be more.
    Truncated { pages: usize, page_size: usize },
    /// A page did not come.
    Failed { page: usize, error: Error },
    /// The listing ended with rows missing: a short page in the middle, or
    /// rows that moved, came or left while the pages were read. What came is
    /// here, for a caller that knows better than KeyCRM's `total`.
    Short { listing: Listing, missing: usize },
}

impl fmt::Display for Unfinished {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Unfinished::Truncated { pages, page_size } => {
                write!(f, "cut: all {pages} pages of {page_size} came full")
            }
            Unfinished::Failed { page, error } => write!(f, "page {page} did not come: {error}"),
            Unfinished::Short { missing, .. } => {
                write!(f, "short: KeyCRM counted {missing} more than it served")
            }
        }
    }
}

impl std::error::Error for Unfinished {}

/// What came of asking for records by their ids.
#[derive(Clone, Debug, Default)]
pub struct Records {
    pub found: Vec<Element>,
    /// 404: KeyCRM has no such record. Python leaves these out in silence.
    pub absent: Vec<i64>,
    pub failed: Vec<(i64, Error)>,
}

/// An object's fields; the last of a repeated name, as Python reads it.
fn fields(raw: &RawValue) -> Option<HashMap<String, &RawValue>> {
    serde_json::from_str(raw.get()).ok()
}

impl Element {
    fn read(raw: &RawValue) -> Element {
        Element {
            id: fields(raw).and_then(|fields| fields.get("id")?.get().parse().ok()),
            text: raw.to_owned(),
        }
    }
}

impl Page {
    fn read(answer: &RawValue) -> Result<Page, Error> {
        let no_page = |why: &str| Error::Data(format!("no page of a listing, {why}"));
        let fields = fields(answer).ok_or_else(|| no_page("not an object"))?;
        let data = fields.get("data").ok_or_else(|| no_page("without data"))?;
        let elements: Vec<&RawValue> =
            serde_json::from_str(data.get()).map_err(|_| no_page("its data no list"))?;
        Ok(Page {
            elements: elements.into_iter().map(Element::read).collect(),
            total: fields
                .get("total")
                .and_then(|total| total.get().parse().ok()),
        })
    }
}

impl Listing {
    pub fn elements(&self) -> impl Iterator<Item = &Element> {
        self.pages.iter().flat_map(|page| &page.elements)
    }

    /// Rows KeyCRM counted and did not serve: the largest `total` of the
    /// pages against the distinct ids, a row without one being one of its own.
    /// `core.keycrm_meter` goes by the smallest, and is content where an
    /// empty page in the middle says 0, or where a row left and hid the one it
    /// pushed onto a page already read. None only where no page has a `total`:
    /// then nothing says whether the listing is whole.
    pub fn missing(&self) -> Option<usize> {
        let total = self.pages.iter().filter_map(|page| page.total).max()?;
        let (named, nameless): (Vec<_>, Vec<_>) = self
            .elements()
            .map(|element| element.id)
            .partition(Option::is_some);
        let came = named.into_iter().collect::<HashSet<_>>().len() + nameless.len();
        Some(usize::try_from(total).unwrap_or(0).saturating_sub(came))
    }

    fn ended(self) -> Result<Listing, Unfinished> {
        match self.missing() {
            Some(missing @ 1..) => Err(Unfinished::Short {
                listing: self,
                missing,
            }),
            _ => Ok(self),
        }
    }
}

/// `core.keycrm.KeyCRMClient`.
pub struct Client<W = Live> {
    wire: Wire,
    breaker: &'static Breaker,
    world: W,
}

impl Client {
    pub fn from_env() -> Result<Client, ConfigError> {
        Client::new(Bounds::default(), Live)
    }
}

impl<W: World> Client<W> {
    /// The key and the address from the environment, as `core/keycrm.py`
    /// reads them.
    pub fn new(bounds: Bounds, world: W) -> Result<Client<W>, ConfigError> {
        let rules = &LOAD.rules;
        let key = config::raw(&rules.key_env)
            .ok_or_else(|| ConfigError(format!("{} is required", rules.key_env)))?;
        let key = ApiKey::new(&key)
            .ok_or_else(|| ConfigError(format!("{} fits no header", rules.key_env)))?;
        // Set and empty is an address, and no good one: KeyCRM itself is
        // asked only when nobody said otherwise.
        let base_url = std::env::var_os(&rules.base_url_env);
        let base_url = base_url.map(|url| url.to_string_lossy().into_owned());
        let base_url = base_url.unwrap_or_else(|| rules.base_url.clone());
        Ok(Client {
            wire: Wire::new(base_url, key, bounds)?,
            breaker: &BREAKER,
            world,
        })
    }

    /// `_request`: the attempts and the breaker over them. The breaker is
    /// asked once and told once, however many attempts it took, and nothing
    /// at all of a request that ended in no verdict on KeyCRM's health.
    async fn request(&self, target: &str) -> Result<Box<RawValue>, Error> {
        let rules = &LOAD.rules;
        if !self.breaker.admits(rules, self.world.now()) {
            return Err(Error::BreakerOpen);
        }
        let mut attempt = 1;
        loop {
            self.world.gate().await;
            let ended = self.wire.attempt(target).await;
            match &ended {
                Err(Error::Connection { what, retry_after }) if attempt < rules.attempts => {
                    let wait = pause(rules, attempt, self.world.jitter(), *retry_after);
                    tracing::warn!(target, attempt, wait, "KeyCRM did not answer: {what}");
                    self.world.sleep(Duration::from_secs_f64(wait)).await;
                    attempt += 1;
                    continue;
                }
                Err(Error::Connection { .. }) => self.breaker.failed(rules, self.world.now()),
                Err(_) => {}
                Ok(_) => self.breaker.succeeded(),
            }
            return ended;
        }
    }

    async fn page(
        &self,
        question: &Question,
        values: &[(&str, &str)],
        page: usize,
    ) -> Result<Page, Error> {
        let target = question.target(values, page as i64).map_err(Error::Data)?;
        Page::read(&self.request(&target).await?)
    }

    /// A listing: the first page alone, then as many at once as the question
    /// says, until a page is shorter than the others. A page that failed
    /// after that one costs nothing. `paginate` and `fetch_all` in one.
    pub async fn list(
        &self,
        question: &Question,
        values: &[(&str, &str)],
    ) -> Result<Listing, Unfinished> {
        let (size, cap) = question
            .pages
            .map_or((0, 0), |pages| (pages.size, pages.cap));
        let mut listing = Listing::default();
        while listing.pages.len() < cap {
            let next = listing.pages.len() + 1;
            let last = if next == 1 {
                1
            } else {
                cap.min(next + question.at_once - 1)
            };
            let asked = (next..=last).map(|page| self.page(question, values, page));
            for (page, answer) in (next..).zip(join_all(asked).await) {
                let served = answer.map_err(|error| Unfinished::Failed { page, error })?;
                let ends = served.elements.len() < size;
                listing.pages.push(served);
                if ends {
                    return listing.ended();
                }
            }
        }
        Err(Unfinished::Truncated {
            pages: cap,
            page_size: size,
        })
    }

    /// One record by its id (`get_order`).
    pub async fn one(&self, question: &Question, id: i64) -> Result<Element, Error> {
        let target = question.target(&[], id).map_err(Error::Data)?;
        let record = Element::read(&self.request(&target).await?);
        match record.id {
            Some(_) => Ok(record),
            None => Err(Error::Data("no record, without an id".into())),
        }
    }

    /// Records by their ids, each asked for once (`fetch_buyers_by_ids`).
    pub async fn each(&self, question: &Question, ids: &[i64]) -> Records {
        let mut seen = HashSet::new();
        let ids: Vec<i64> = ids.iter().copied().filter(|id| seen.insert(*id)).collect();
        let mut records = Records::default();
        for ids in ids.chunks(question.at_once) {
            let asked = ids.iter().map(|id| self.one(question, *id));
            for (id, answer) in ids.iter().zip(join_all(asked).await) {
                match answer {
                    Ok(record) => records.found.push(record),
                    Err(Error::Api { status: 404, .. }) => records.absent.push(*id),
                    Err(error) => records.failed.push((*id, error)),
                }
            }
        }
        records
    }
}

/// `retry_with_backoff`: seconds before the next attempt.
fn pause(rules: &Rules, attempt: u32, jitter: f64, retry_after: Option<f64>) -> f64 {
    let doubled = rules.base_delay_s * rules.delay_factor.powi(attempt as i32 - 1);
    let delay = doubled.min(rules.max_delay_s);
    (delay + delay * rules.jitter * jitter).max(retry_after.unwrap_or(0.0))
}
