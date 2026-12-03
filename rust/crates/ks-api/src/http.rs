//! The HTTP shell: every request routed as the Python app routes it, its
//! gates run, and only then an answer — the bodies the app answers with, and
//! the bookkeeping `web/middleware.py` does for every request: a correlation
//! id, a start and an end log line, a 30-second timeout.
//!
//! Routing and the gates cover every route the app has
//! (`rust/contract/access.json`). Past the gates, the pilot answers two
//! endpoints: `GET /api/revenue/trend`, with its rate limit, and the SPA
//! catch-all's JSON 404 for an unmatched `/api` path. Every other route that
//! a request is let through to is a 501 naming it — the Python app serves it,
//! and nginx hands it there (`nginx/rust/proxy.conf`). So is a request whose
//! answer here could be wrong for a reason it does not carry — another schema
//! revision, a store that did not answer before the first read
//! (`crate::handover`). Three paths of its own, outside the app's table:
//! `/healthz` (alive), `/readyz` (able to answer, or why not) and `/stats`
//! (what it answered and what it handed over, for its watchdog).

use std::any::Any;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::HttpBody;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::{DateTime, Utc};
use regex::Regex;
use serde::Serialize;
use tower_http::catch_panic::CatchPanicLayer;

use crate::access::contract::{ApiRoute, RouteSpec};
use crate::access::cookie;
use crate::access::gate::{Access, Ask, Refusal, Verdict};
use crate::access::paths::uvicorn_path;
use crate::access::ratelimit::{Limiter, client_key};
use crate::access::routing::{Captures, Resolution, Router};
use crate::access::store::PgAccess;
use crate::gold::PgGold;
use crate::handover::Reason;
use crate::stats::{Branch, Outcome, Stats};
use crate::trend::{self, Failure, Filters, ReadError};

/// `DEFAULT_REQUEST_TIMEOUT` in `web/middleware.py`.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// The pilot's own paths: not the app's, not logged, not counted.
const OWN_PATHS: [&str; 3] = ["/healthz", "/readyz", "/stats"];
/// The endpoints the pilot answers past the gates, by the contract's name.
const TREND: &str = "web.routes.api.analytics.get_revenue_trend";
const SPA_CATCH_ALL: &str = "web.routes.pages.catch_all_spa";
/// `X-Pilot-Filters: serve` — the trend's header filters (a category, a
/// brand, a promocode, source 3) are answered here rather than handed to
/// Python. nginx sends it from `$rust_trend_filters` (nginx/rust/), empty —
/// so not sent, and a client's own dropped — until routes.conf switches the
/// filters on the owner's yes; the shadow (core/rust_trend_shadow.py) sends
/// it itself, around nginx. Exactly `serve`: anything else hands over.
const FILTERS_HEADER: &str = "x-pilot-filters";

fn filters(headers: &HeaderMap) -> Filters {
    match headers.get(FILTERS_HEADER) {
        Some(value) if value.as_bytes() == b"serve" => Filters::Serve,
        _ => Filters::HandOver,
    }
}

pub struct AppState {
    gold: PgGold,
    access: Access<PgAccess>,
    router: Router,
    limiter: Limiter,
    stats: Stats,
    /// What `scope["server"]` would say, for a redirect without a usable Host.
    listen: SocketAddr,
    #[cfg(feature = "test-clock")]
    test_clock: bool,
}

impl AppState {
    pub fn new(
        gold: PgGold,
        access: Access<PgAccess>,
        router: Router,
        listen: SocketAddr,
        #[cfg_attr(not(feature = "test-clock"), allow(unused_variables))] test_clock: bool,
    ) -> Self {
        Self {
            gold,
            access,
            router,
            limiter: Limiter::default(),
            stats: Stats::default(),
            listen,
            #[cfg(feature = "test-clock")]
            test_clock,
        }
    }

    /// The trend's "now": the real clock, or — in a harness build, switched
    /// on — the instant `X-Pilot-Now` names. Sessions never read this.
    fn trend_now(&self, headers: &HeaderMap) -> Option<DateTime<Utc>> {
        #[cfg(feature = "test-clock")]
        if self.test_clock
            && let Some(value) = headers.get("x-pilot-now")
        {
            let instant = DateTime::parse_from_rfc3339(value.to_str().ok()?).ok()?;
            return Some(instant.with_timezone(&Utc));
        }
        let _ = headers;
        Some(Utc::now())
    }
}

pub fn router(state: AppState) -> axum::Router {
    let state = Arc::new(state);
    axum::Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/stats", get(stats))
        .fallback(dispatch)
        .layer(middleware::from_fn(reject_nul))
        .layer(middleware::from_fn(vary))
        .layer(middleware::from_fn_with_state(state.clone(), observe))
        .layer(CatchPanicLayer::custom(panicked))
        .with_state(state)
}

#[derive(Serialize)]
struct Detail<T: Serialize> {
    detail: T,
}

/// Field order is the Python dicts', so the bytes match too.
#[derive(Serialize)]
struct ErrorBody<'a> {
    error: &'a str,
    detail: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    surface: Option<&'a str>,
}

#[derive(Serialize)]
struct NotInPilot<'a> {
    error: &'a str,
    detail: String,
    branch: &'a str,
}

#[derive(Serialize)]
struct TooMany<'a> {
    error: &'a str,
    detail: &'a str,
    retry_after: &'a str,
}

#[derive(Serialize)]
struct Timeout<'a> {
    error: &'a str,
    detail: &'a str,
    path: &'a str,
    correlation_id: &'a str,
}

fn json<T: Serialize>(status: StatusCode, body: &T) -> Response {
    raw_json(
        status,
        serde_json::to_vec(body).expect("error bodies are plain data"),
    )
}

fn raw_json(status: StatusCode, body: Vec<u8>) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// The 500 `ServerErrorMiddleware` writes for an unhandled exception, outside
/// every other middleware: `vary` leaves it as Python's GZip never sees it.
#[derive(Clone, Copy, Debug)]
struct Unhandled;

fn unhandled() -> Response {
    let mut response = json(StatusCode::INTERNAL_SERVER_ERROR, &INTERNAL);
    response.extensions_mut().insert(Unhandled);
    response
}

fn detail(status: StatusCode, detail: &str) -> Response {
    json(status, &Detail { detail })
}

const INTERNAL: ErrorBody<'static> = ErrorBody {
    error: "Internal Server Error",
    detail: "An unexpected error occurred.",
    surface: None,
};

fn not_in_pilot(what: String, branch: &'static str) -> Response {
    let mut response = json(
        StatusCode::NOT_IMPLEMENTED,
        &NotInPilot {
            error: "Not Implemented",
            detail: format!("{what} is not in the Rust pilot; the Python app serves it"),
            branch,
        },
    );
    response.extensions_mut().insert(Branch(branch));
    response
}

/// A request handed to the Python app: the 501 nginx does not pass on, its
/// `branch` the reason.
fn hand_over(reason: Reason) -> Response {
    let mut response = json(
        StatusCode::NOT_IMPLEMENTED,
        &NotInPilot {
            error: "Not Implemented",
            detail: format!("{}; the Python app serves it", reason.sentence()),
            branch: reason.as_str(),
        },
    );
    response.extensions_mut().insert(Branch(reason.as_str()));
    response
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        match self {
            Failure::Unprocessable(errors) => {
                json(StatusCode::UNPROCESSABLE_ENTITY, &Detail { detail: errors })
            }
            Failure::BadRequest(message) => detail(StatusCode::BAD_REQUEST, &message),
            Failure::Raised(why) => {
                tracing::error!(why, "the Python app raises here; answering its 500");
                unhandled()
            }
            Failure::Unavailable(surface, ReadError::HandOver(reason, why)) => {
                tracing::warn!(
                    surface,
                    reason = reason.as_str(),
                    why,
                    "handed to the Python app"
                );
                hand_over(reason)
            }
            Failure::Unavailable(surface, ReadError::Failed(error)) => {
                tracing::error!(surface, error, "read failed");
                let detail = format!(
                    "The data behind '{surface}' cannot be read right now. Try again shortly."
                );
                json(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &ErrorBody {
                        error: "Service Unavailable",
                        detail: &detail,
                        surface: Some(surface),
                    },
                )
            }
            Failure::NotInPilot(branch) => not_in_pilot(branch.to_owned(), branch),
            Failure::HandOver(reason, why) => {
                tracing::warn!(reason = reason.as_str(), why, "handed to the Python app");
                hand_over(reason)
            }
            Failure::RateLimited(limit) => json(
                StatusCode::TOO_MANY_REQUESTS,
                &TooMany {
                    error: "Rate limit exceeded",
                    detail: "Too many requests. Please try again later.",
                    retry_after: &limit,
                },
            ),
        }
    }
}

fn refused(refusal: Refusal) -> Response {
    match refusal {
        Refusal::Unauthenticated => detail(StatusCode::UNAUTHORIZED, "Authentication required"),
        Refusal::Forbidden(why) => {
            tracing::info!(wanted = %why, "Authorization refused");
            detail(StatusCode::FORBIDDEN, &why)
        }
        Refusal::Raised => {
            tracing::error!("the session check raises here in Python; answering its 500");
            unhandled()
        }
        Refusal::HandOver(reason) => hand_over(reason),
    }
}

fn unix_now() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

/// `^([a-z0-9.-]+|\[[a-f0-9]*:[a-f0-9.:]+\])(?::[0-9]+)?$`: a Host Starlette
/// puts in a URL; any other and it uses the server's address instead.
fn usable_host(host: &str) -> bool {
    static HOST: OnceLock<Regex> = OnceLock::new();
    HOST.get_or_init(|| {
        Regex::new(r"^([a-z0-9.-]+|\[[a-f0-9]*:[a-f0-9.:]+\])(?::[0-9]+)?$").expect("a literal")
    })
    .is_match(host)
}

/// `quote(url, safe=":/%#?=@[]!$&'()*+,;")`, which `RedirectResponse` applies.
fn quote(url: &str) -> String {
    const SAFE: &[u8] = b":/%#?=@[]!$&'()*+,;_.-~";
    let mut out = String::with_capacity(url.len());
    for b in url.bytes() {
        if b.is_ascii_alphanumeric() || SAFE.contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn redirect(state: &AppState, headers: &HeaderMap, path: &str, query: &str) -> Response {
    let host = headers
        .get(header::HOST)
        .map(|v| {
            v.as_bytes()
                .iter()
                .map(|&b| char::from(b))
                .collect::<String>()
        })
        .filter(|h| usable_host(h));
    let netloc = host.unwrap_or_else(|| match state.listen.port() {
        80 => state.listen.ip().to_string(),
        port => format!("{}:{port}", state.listen.ip()),
    });
    let mut url = format!("http://{netloc}{path}");
    if !query.is_empty() {
        url.push('?');
        url.push_str(query);
    }
    let location = HeaderValue::from_str(&quote(&url)).unwrap_or(HeaderValue::from_static("/"));
    (
        StatusCode::TEMPORARY_REDIRECT,
        [(header::LOCATION, location)],
    )
        .into_response()
}

async fn dispatch(
    State(state): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let path = uvicorn_path(uri.path());
    let query = uri.query().unwrap_or("");
    let contract = &state.access.contract;
    match state.router.resolve(contract, method.as_str(), &path) {
        Resolution::NotFound => detail(StatusCode::NOT_FOUND, "Not Found"),
        Resolution::MethodNotAllowed(route) => {
            let allow = route.methods().join(", ");
            let mut response = detail(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
            if let Ok(value) = HeaderValue::from_str(&allow) {
                response.headers_mut().insert(header::ALLOW, value);
            }
            response
        }
        Resolution::Redirect(target) => redirect(&state, &headers, &target, query),
        Resolution::Full(RouteSpec::Api(route), captures) => {
            let session = cookie::cookie(
                headers
                    .get_all(header::COOKIE)
                    .iter()
                    .map(HeaderValue::as_bytes),
                &contract.session.cookie,
            );
            let ask = Ask {
                path: &path,
                query,
                cookie: session.as_deref(),
                now: i64::try_from(unix_now().as_secs()).unwrap_or(i64::MAX),
            };
            match state.access.gates(route, &ask).await {
                Verdict::Refused(refusal) => refused(refusal),
                Verdict::Reached => endpoint(&state, route, &captures, query, &headers, peer).await,
            }
        }
        Resolution::Full(other, _) => {
            let path = match other {
                RouteSpec::Route(r) => &r.path,
                RouteSpec::Mount(r) => &r.path,
                RouteSpec::Api(r) => &r.path,
                RouteSpec::Websocket(r) => &r.path,
            };
            not_in_pilot(format!("{method} {path}"), "route")
        }
    }
}

/// Past the gates: an endpoint the pilot answers, or a 501.
async fn endpoint(
    state: &AppState,
    route: &ApiRoute,
    captures: &Captures,
    query: &str,
    headers: &HeaderMap,
    peer: SocketAddr,
) -> Response {
    match route.endpoint.as_str() {
        TREND => revenue_trend(state, route, query, headers, peer).await,
        SPA_CATCH_ALL => {
            // `path == "api" or path.startswith("api/")`, before any session check.
            let spa = captures.get("path").map_or("", String::as_str);
            if spa == "api" || spa.starts_with("api/") {
                detail(StatusCode::NOT_FOUND, "Not Found")
            } else {
                not_in_pilot(format!("GET {}", route.path), "route")
            }
        }
        _ => not_in_pilot(
            format!("{} {}", route.methods.join(","), route.path),
            "route",
        ),
    }
}

async fn revenue_trend(
    state: &AppState,
    route: &ApiRoute,
    query: &str,
    headers: &HeaderMap,
    peer: SocketAddr,
) -> Response {
    let Some(now) = state.trend_now(headers) else {
        return detail(
            StatusCode::BAD_REQUEST,
            "X-Pilot-Now must be an RFC 3339 instant",
        );
    };
    match trend::revenue_trend(
        &state.gold,
        query,
        now,
        admitter(state, route, headers, peer),
        filters(headers),
    )
    .await
    {
        Ok(body) => raw_json(StatusCode::OK, body),
        Err(failure) => failure.into_response(),
    }
}

/// The route's slowapi limits, checked when the endpoint is called: once the
/// parameters parse, before the route's own validators.
fn admitter<'a>(
    state: &'a AppState,
    route: &'a ApiRoute,
    headers: &HeaderMap,
    peer: SocketAddr,
) -> impl FnOnce() -> Result<(), Failure> + 'a {
    let key = client_key(
        headers.get("x-real-ip").map(HeaderValue::as_bytes),
        &peer.ip().to_string(),
    );
    move || {
        let Some(key) = key.as_deref() else {
            return Ok(());
        };
        let at = unix_now().as_secs_f64();
        match route
            .rate_limits
            .iter()
            .find(|l| !state.limiter.hit(l, key, at))
        {
            Some(limit) => Err(Failure::RateLimited(limit.limit.clone())),
            None => Ok(()),
        }
    }
}

/// Liveness only: it asks Postgres nothing. The pilot's, not the app's.
async fn healthz() -> Response {
    raw_json(StatusCode::OK, br#"{"status":"ok"}"#.to_vec())
}

/// Readiness, which the container's healthcheck asks (`ks-api healthcheck`):
/// Postgres answers this service's role, and the schema is at the contract's
/// revision. Not the app's either — nginx routes no client to it. Not ready
/// names the reason every request is being handed over for.
async fn readyz(State(state): State<Arc<AppState>>) -> Response {
    match state.access.store.ready().await {
        Ok(()) => raw_json(StatusCode::OK, br#"{"status":"ok"}"#.to_vec()),
        Err(error) => {
            let reason = error.reason.as_str();
            tracing::warn!(reason, "not ready: {}", error.message);
            raw_json(
                StatusCode::SERVICE_UNAVAILABLE,
                format!(r#"{{"status":"unavailable","reason":"{reason}"}}"#).into_bytes(),
            )
        }
    }
}

/// What the pilot answered and handed over (`crate::stats`): the last
/// `stats::WINDOW_MINUTES` minutes and the totals since start, for the
/// watch in `core/rust_api_watch.py`. The pilot's, not the app's, as `/healthz` is.
async fn stats(State(state): State<Arc<AppState>>) -> Response {
    json(StatusCode::OK, &state.stats.snapshot())
}

fn panicked(_payload: Box<dyn Any + Send + 'static>) -> Response {
    tracing::error!("handler panicked; answering the Python app's 500");
    unhandled()
}

/// Eight hex digits, unique enough to find one request in a log.
fn correlation_id() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    static KEYS: OnceLock<RandomState> = OnceLock::new();
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let hash = KEYS.get_or_init(RandomState::new).hash_one(n);
    format!("{:08x}", hash >> 32)
}

/// `RejectNulMiddleware`: an `/api/` request with a NUL in its path or its
/// query string is a 400 before routing, before anything reads a session.
/// It sits inside `observe`, as Python's sits inside the logging middleware.
async fn reject_nul(request: Request, next: Next) -> Response {
    if let Some(at) = nul_in(request.uri()) {
        let detail = format!("{at}: Must not contain a NUL character");
        return json(
            StatusCode::BAD_REQUEST,
            &ErrorBody {
                error: "Validation Error",
                detail: &detail,
                surface: None,
            },
        );
    }
    next.run(request).await
}

/// `_nul_in`: `path` when the decoded path holds a NUL, `query` when the raw
/// query string holds `%00` or a NUL — for a decoded path under `/api/`.
fn nul_in(uri: &Uri) -> Option<&'static str> {
    let path = unquoted(uri.path());
    if !path.starts_with(b"/api/") {
        return None;
    }
    if path.contains(&0) {
        return Some("path");
    }
    let query = uri.query().unwrap_or("");
    (query.contains("%00") || query.contains('\0')).then_some("query")
}

/// The raw path as uvicorn's `unquote` reads it, in bytes: each `%XX` one
/// byte, anything else as it stands.
fn unquoted(raw: &str) -> Vec<u8> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        if bytes[i] == b'%'
            && let (Some(hi), Some(lo)) = (
                bytes.get(i + 1).copied().and_then(hex),
                bytes.get(i + 2).copied().and_then(hex),
            )
        {
            out.push((hi * 16 + lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    out
}

/// `RequestLoggingMiddleware` and `RequestTimeoutMiddleware` in one, and the
/// count `/stats` publishes: every answer to the app's table, each 501 by the
/// branch its builder put on it.
async fn observe(State(state): State<Arc<AppState>>, request: Request, next: Next) -> Response {
    let id = request
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map_or_else(correlation_id, str::to_owned);
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let quiet = OWN_PATHS.contains(&path.as_str());
    let started = Instant::now();
    if !quiet {
        tracing::info!(%method, %path, request_id = %id, "Request started");
    }

    let mut response = match tokio::time::timeout(REQUEST_TIMEOUT, next.run(request)).await {
        Ok(response) => response,
        Err(_) => {
            tracing::warn!(%method, %path, request_id = %id, "Request timeout");
            json(
                StatusCode::GATEWAY_TIMEOUT,
                &Timeout {
                    error: "Request Timeout",
                    detail: "Request exceeded 30.0s timeout",
                    path: &path,
                    correlation_id: &id,
                },
            )
        }
    };

    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let headers = response.headers_mut();
    if let Ok(value) = HeaderValue::from_str(&id) {
        headers.insert("x-request-id", value);
    }
    if let Ok(value) = HeaderValue::from_str(&format!("{elapsed_ms:.2}ms")) {
        headers.insert("x-response-time", value);
    }
    if !quiet {
        let status = response.status().as_u16();
        if status < 400 {
            tracing::info!(%method, %path, status, elapsed_ms, "Request completed");
        } else {
            tracing::warn!(%method, %path, status, elapsed_ms, "Request completed");
        }
        state.stats.record(outcome(&response));
    }
    response
}

/// A 501 by the branch its builder put on it; any other status is answered.
fn outcome(response: &Response) -> Outcome {
    if response.status() != StatusCode::NOT_IMPLEMENTED {
        return Outcome::Answered;
    }
    let branch = response.extensions().get::<Branch>().map(|b| b.0);
    Outcome::HandedOver(branch.unwrap_or("unnamed"))
}

/// `GZipMiddleware`'s `Vary`, without its compression, as the app's stack
/// sets it — measured by the harnesses, not read off GZip's `minimum_size`.
/// The app's logging and timeout middlewares are `BaseHTTPMiddleware`s, which
/// hand GZip every body as a stream, and GZip puts `Vary: Accept-Encoding` on
/// any stream, whatever its size or the client accepts. So every answer with a
/// body carries it — a 36-byte 401 too — and three do not: an empty body (a
/// 307 reaches GZip as one empty message), the 504 the timeout middleware
/// writes itself (one short message, so `vary` sits inside `observe`), and the
/// 500 `ServerErrorMiddleware` writes outside GZip (`Unhandled`). nginx's
/// `gzip_vary` would not stand in: it covers only what it would compress, a
/// 200, 403 or 404 of 256 bytes or more.
async fn vary(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    if response.extensions().get::<Unhandled>().is_none()
        && needs_vary(response.body().size_hint().exact())
    {
        add_vary(response.headers_mut(), "Accept-Encoding");
    }
    response
}

/// A body GZip receives as a stream: any but an empty one.
fn needs_vary(body_len: Option<u64>) -> bool {
    body_len != Some(0)
}

/// `MutableHeaders.add_vary_header`: joined to a `Vary` already there.
fn add_vary(headers: &mut HeaderMap, value: &str) {
    let joined = match headers.get(header::VARY).and_then(|v| v.to_str().ok()) {
        Some(existing) => format!("{existing}, {value}"),
        None => value.to_owned(),
    };
    if let Ok(joined) = HeaderValue::from_str(&joined) {
        headers.insert(header::VARY, joined);
    }
}

#[cfg(test)]
mod tests {
    use axum::http::{HeaderMap, HeaderValue, header};

    use super::{add_vary, needs_vary};

    #[test]
    fn vary_is_on_every_body_but_an_empty_one() {
        assert!(!needs_vary(Some(0)));
        assert!(needs_vary(Some(1)));
        assert!(needs_vary(Some(36)));
        assert!(needs_vary(Some(64 * 1024)));
        assert!(needs_vary(None));
    }

    #[test]
    fn vary_is_joined_to_one_already_there() {
        let mut headers = HeaderMap::new();
        add_vary(&mut headers, "Accept-Encoding");
        assert_eq!(headers[header::VARY], "Accept-Encoding");
        let mut headers = HeaderMap::new();
        headers.insert(header::VARY, HeaderValue::from_static("Cookie"));
        add_vary(&mut headers, "Accept-Encoding");
        assert_eq!(headers[header::VARY], "Cookie, Accept-Encoding");
    }
}
