//! The HTTP shell: every request routed as the Python app routes it, its
//! gates run, and only then an answer — the bodies the app answers with, and
//! the bookkeeping `web/middleware.py` does for every request: a correlation
//! id, a start and an end log line, a 30-second timeout.
//!
//! Routing and the gates cover every route the app has, and this service's own
//! ahead of them (`rust/contract/access.json`). Past the gates, the service
//! answers two endpoints: `GET /api/revenue/trend`, with its rate limit, and the
//! SPA catch-all's JSON 404 for an unmatched `/api` path. Every other route that
//! a request is let through to is a 501 naming it: nginx sends none of them
//! here (`nginx/rust/routes.conf`), and the harness that compares the gates
//! with the app's asks them directly.
//!
//! nginx passes every answer on as it is, so a request this service cannot
//! answer is refused here in the app's own words for it (`crate::outage`).
//! Three paths of its own, outside the app's table: `/healthz` (alive),
//! `/readyz` (able to answer, or why not) and `/stats` (how many requests it
//! failed, and why).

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
use crate::access::session::Unresolved;
use crate::access::store::PgAccess;
use crate::gold::PgGold;
use crate::outage::Reason;
use crate::schema::Standing;
use crate::stats::{Failed, Stats};
use crate::trend::{self, Failure};

/// `DEFAULT_REQUEST_TIMEOUT` in `web/middleware.py`.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// The pilot's own paths: not the app's, not logged, not counted.
const OWN_PATHS: [&str; 3] = ["/healthz", "/readyz", "/stats"];
/// The endpoints the pilot answers past the gates, by the contract's name: the
/// chart, declared in `tests/rust_owned_routes.py` since the app has no copy,
/// and the app's own catch-all.
const TREND: &str = "tests.rust_owned_routes.get_revenue_trend";
const SPA_CATCH_ALL: &str = "web.routes.pages.catch_all_spa";
/// The surface a trend that cannot be answered names: the page's own, as the
/// app names it for the same reads (`core/repositories/revenue.py`).
const SURFACE: &str = "dashboard";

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
    let routes = axum::Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/stats", get(stats))
        .fallback(dispatch);
    layered(routes, state)
}

fn layered(routes: axum::Router<Arc<AppState>>, state: AppState) -> axum::Router {
    let state = Arc::new(state);
    routes
        .layer(middleware::from_fn(reject_nul))
        .layer(middleware::from_fn(vary))
        // Inside `observe`, so that a request a panic ended is logged and
        // counted like any other this service failed.
        .layer(CatchPanicLayer::custom(panicked))
        .layer(middleware::from_fn_with_state(state.clone(), observe))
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
struct NotPorted<'a> {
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

/// `response`, counted as a request this service failed (`crate::stats`).
fn failed(mut response: Response, why: &'static str) -> Response {
    response.extensions_mut().insert(Failed(why));
    response
}

/// A route the gates let a request through to and this service does not
/// answer. nginx sends it none, so a person who reads this was routed here by
/// a `routes.conf` ahead of the image.
fn not_ported(what: String) -> Response {
    let response = json(
        StatusCode::NOT_IMPLEMENTED,
        &NotPorted {
            error: "Not Implemented",
            detail: format!("{what} is not in the Rust service; the Python app serves it"),
            branch: "route",
        },
    );
    failed(response, "not_ported")
}

/// `ReadUnavailable`'s 503 (`web/main.py`): the page says the server is
/// warming up and asks again. nginx's own, for when this service does not
/// answer at all, is the same bytes (`nginx/rust/server.conf`).
fn unavailable(surface: &str, reason: Reason) -> Response {
    let detail =
        format!("The data behind '{surface}' cannot be read right now. Try again shortly.");
    let response = json(
        StatusCode::SERVICE_UNAVAILABLE,
        &ErrorBody {
            error: "Service Unavailable",
            detail: &detail,
            surface: Some(surface),
        },
    );
    failed(response, reason.as_str())
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        match self {
            Failure::Unprocessable(errors) => {
                json(StatusCode::UNPROCESSABLE_ENTITY, &Detail { detail: errors })
            }
            Failure::BadRequest(message) => detail(StatusCode::BAD_REQUEST, &message),
            Failure::Raised(why) => {
                tracing::error!(
                    why,
                    "a date stepped off the calendar; answering the app's 500"
                );
                unhandled()
            }
            Failure::Unavailable(surface, error) => {
                tracing::error!(surface, %error, "read refused");
                unavailable(surface, error.reason)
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
        Refusal::Unresolved(Unresolved::Raised) => {
            tracing::error!("the session check raises here in Python; answering its 500");
            unhandled()
        }
        // The two lists: what the app answers when the statement on one fails.
        Refusal::Unresolved(Unresolved::UserListFailed) => failed(
            detail(StatusCode::UNAUTHORIZED, "Authentication required"),
            Reason::Session.as_str(),
        ),
        Refusal::Unresolved(Unresolved::BotListFailed) => {
            failed(unhandled(), Reason::Session.as_str())
        }
        Refusal::Unresolved(Unresolved::Unavailable(reason)) => unavailable(SURFACE, reason),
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
            not_ported(format!("{method} {path}"))
        }
    }
}

/// Past the gates: an endpoint this service answers, or a 501.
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
                not_ported(format!("GET {}", route.path))
            }
        }
        _ => not_ported(format!("{} {}", route.methods.join(","), route.path)),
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

/// Liveness only: it asks Postgres nothing. This service's, not the app's.
async fn healthz() -> Response {
    raw_json(StatusCode::OK, br#"{"status":"ok"}"#.to_vec())
}

/// Readiness, which the container's healthcheck asks (`ks-api healthcheck`)
/// and the bot's canary: Postgres answers this service's role, and the schema
/// is at a revision this build serves (`crate::schema`), with how long it has
/// been ahead of the build when it is. Not the app's either — nginx routes no
/// client to it. Not ready names the reason every request is being refused for.
async fn readyz(State(state): State<Arc<AppState>>) -> Response {
    match state.access.store.ready().await {
        Ok(standing) => json(
            StatusCode::OK,
            &Ready {
                status: "ok",
                standing,
            },
        ),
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

#[derive(Serialize)]
struct Ready {
    status: &'static str,
    #[serde(flatten)]
    standing: Standing,
}

/// How many requests this service answered and failed (`crate::stats`): the
/// last `stats::WINDOW_MINUTES` minutes and the totals since start, for the
/// bot's canary. This service's, not the app's, as `/healthz` is.
async fn stats(State(state): State<Arc<AppState>>) -> Response {
    json(StatusCode::OK, &state.stats.snapshot())
}

fn panicked(_payload: Box<dyn Any + Send + 'static>) -> Response {
    tracing::error!("handler panicked; answering the Python app's 500");
    failed(unhandled(), "panic")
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
/// count `/stats` publishes: every answer to the app's table, and each one its
/// builder marked as this service's failure (`Failed`) by why.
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
            let response = json(
                StatusCode::GATEWAY_TIMEOUT,
                &Timeout {
                    error: "Request Timeout",
                    detail: "Request exceeded 30.0s timeout",
                    path: &path,
                    correlation_id: &id,
                },
            );
            failed(response, Reason::Timeout.as_str())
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
        state.stats.record(response.extensions().get().copied());
    }
    response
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
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use axum::http::{HeaderMap, HeaderValue, header};
    use axum::routing::get;
    use serde_json::{Value, json};
    use sqlx::postgres::PgPoolOptions;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::{AppState, add_vary, layered, needs_vary, router, unix_now};
    use crate::access::contract::Contract;
    use crate::access::gate::Access;
    use crate::access::routing::Router;
    use crate::access::signer::{self, SessionKey};
    use crate::access::store::PgAccess;
    use crate::gold::PgGold;
    use crate::schema::Schema;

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

    const ADMIN: i64 = 7;

    fn key() -> SessionKey {
        let contract = Contract::load().unwrap();
        SessionKey::derive(b"a test's key", contract.session.salt.as_bytes())
    }

    /// The service over a Postgres nobody runs: port 1 refuses, and the pool
    /// gives up after a tenth of a second.
    fn without_postgres() -> AppState {
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(100))
            .connect_lazy("postgresql://ks_rust_api:x@127.0.0.1:1/ks")
            .unwrap();
        let timeout = Duration::from_secs(1);
        let contract = Contract::load().unwrap();
        let schema = Arc::new(Schema::new(&contract.required_revision).unwrap());
        let routes = Router::new(&contract).unwrap();
        AppState::new(
            PgGold::new(pool.clone(), timeout, schema.clone()),
            Access {
                contract,
                key: key(),
                admins: [ADMIN].into(),
                store: PgAccess::new(pool, timeout, schema),
            },
            routes,
            "127.0.0.1:8090".parse().unwrap(),
            false,
        )
    }

    async fn listening(app: axum::Router) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = listener.local_addr().unwrap();
        let service = app.into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, service).await });
        at
    }

    /// `GET path` as the holder of `user_id`'s cookie: the status and the body.
    async fn get_as(at: SocketAddr, path: &str, user_id: Option<i64>) -> (u16, String) {
        let cookie = user_id.map_or(String::new(), |id| {
            let now = i64::try_from(unix_now().as_secs()).unwrap();
            let session = signer::dumps(&format!(r#"{{"user_id":{id}}}"#), &key(), now);
            format!("Cookie: dashboard_session={session}\r\n")
        });
        let mut stream = TcpStream::connect(at).await.unwrap();
        let request =
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{cookie}Connection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        let (head, body) = answer.split_once("\r\n\r\n").unwrap();
        (head[9..12].parse().unwrap(), body.to_owned())
    }

    fn refusal(surface: &str) -> String {
        format!(
            r#"{{"error":"Service Unavailable","detail":"The data behind '{surface}' cannot be read right now. Try again shortly.","surface":"{surface}"}}"#
        )
    }

    /// Postgres gone. The app answers a signed-in person 401 here and the
    /// hardcoded admin 503; this service answers both 503, which the page asks
    /// again after, and still tells whoever has no session to sign in.
    #[tokio::test]
    async fn with_postgres_gone_every_refusal_is_this_services_own_and_is_counted() {
        let at = listening(router(without_postgres())).await;
        let trend = "/api/revenue/trend?period=week";
        for user in [ADMIN, 5] {
            assert_eq!(
                get_as(at, trend, Some(user)).await,
                (503, refusal("dashboard")),
                "{user}"
            );
        }
        let category = "/api/revenue/trend?period=week&category_id=4";
        assert_eq!(
            get_as(at, category, Some(ADMIN)).await,
            (503, refusal("lookups"))
        );
        // What asks Postgres nothing is answered as ever.
        let anonymous = r#"{"detail":"Authentication required"}"#.to_owned();
        assert_eq!(get_as(at, trend, None).await, (401, anonymous));
        let (status, _) = get_as(at, "/api/revenue/trend?period=never", Some(ADMIN)).await;
        assert_eq!(status, 400);
        let (status, body) = get_as(at, "/readyz", None).await;
        let body: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            (status, body),
            (503, json!({"status": "unavailable", "reason": "pool"}))
        );
        let (status, stats) = get_as(at, "/stats", None).await;
        let stats: Value = serde_json::from_str(&stats).unwrap();
        assert_eq!(status, 200);
        assert_eq!(
            stats["window"],
            json!({"requests": 5, "failed": {"pool": 3}})
        );
        assert_eq!(stats["window"], stats["since_start"]);
    }

    /// A panic is the app's 500, logged and counted like any other failure.
    #[tokio::test]
    async fn a_panic_is_counted() {
        async fn boom() -> &'static str {
            panic!("a handler that panics")
        }
        let routes = axum::Router::new()
            .route("/api/boom", get(boom))
            .route("/stats", get(super::stats));
        let at = listening(layered(routes, without_postgres())).await;
        let (status, body) = get_as(at, "/api/boom", None).await;
        assert_eq!(status, 500);
        assert_eq!(
            body,
            r#"{"error":"Internal Server Error","detail":"An unexpected error occurred."}"#
        );
        let (_, stats) = get_as(at, "/stats", None).await;
        let stats: Value = serde_json::from_str(&stats).unwrap();
        assert_eq!(
            stats["window"],
            json!({"requests": 1, "failed": {"panic": 1}})
        );
    }

    /// A route the gates let through and nobody ported: nginx passes a 501 on
    /// now, so one is a failure of this service's to count.
    #[tokio::test]
    async fn a_route_not_ported_is_a_501_and_counted() {
        let at = listening(router(without_postgres())).await;
        let (status, body) = get_as(at, "/api/health", None).await;
        let body: Value = serde_json::from_str(&body).unwrap();
        assert_eq!((status, &body["branch"]), (501, &json!("route")));
        let (_, stats) = get_as(at, "/stats", None).await;
        let stats: Value = serde_json::from_str(&stats).unwrap();
        assert_eq!(stats["window"]["failed"], json!({"not_ported": 1}));
    }
}
