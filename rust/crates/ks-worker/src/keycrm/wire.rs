//! One attempt, `KeyCRMClient._do_request`: a GET over HTTP/1.1, its answer
//! read whole and judged. No redirect is followed.
//!
//! httpx's one timeout is two: how long a connection may take ([`Connect`])
//! and how long it may stay silent, which every byte starts again
//! ([`Quiet`]). Python has no other, so an answer trickling in byte by byte
//! holds it for ever, and one of any size is read whole: [`Bounds`] adds a
//! deadline for the attempt and a size.

use std::error::Error as StdError;
use std::io::{self, Read as _};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use flate2::read::GzDecoder;
use http_body_util::{BodyExt, Empty, LengthLimitError, Limited};
use hyper::body::Bytes;
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper::{Request, StatusCode, Uri};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client as Pool;
use hyper_util::client::legacy::connect::{Connected, Connection, HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioTimer};
use ks_core::config::{self, ConfigError};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use rustls::{ClientConfig, RootCertStore};
use serde_json::value::RawValue;
use tokio::time::{Instant, Sleep};
use tower_service::Service;

use super::load::{LOAD, Rules};
use super::{ApiKey, Error};
use crate::py::{FloatText, float_of_text};

/// Where the worker's image keeps the CA roots.
const CA_ROOTS: &str = "/etc/ssl/certs/ca-certificates.crt";

type BoxError = Box<dyn StdError + Send + Sync>;

/// How long an attempt may take and how much it may bring.
#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    /// httpx's `timeout`.
    pub silence: Duration,
    /// The whole attempt, the connection included.
    pub attempt: Duration,
    /// Bytes of an answer, as sent and once unpacked. The worker has 512 MB
    /// for everything and up to ten answers in the air.
    pub body: usize,
}

impl Default for Bounds {
    fn default() -> Self {
        Bounds {
            silence: LOAD.rules.silence,
            attempt: Duration::from_secs(120),
            body: 8 << 20,
        }
    }
}

/// The connections to KeyCRM and what every request carries.
pub(super) struct Wire {
    pool: Pool<HttpsConnector<Connect>, Empty<Bytes>>,
    base_url: String,
    pub headers: HeaderMap,
    key: ApiKey,
    bounds: Bounds,
}

impl Wire {
    pub fn new(base_url: String, key: ApiKey, bounds: Bounds) -> Result<Wire, ConfigError> {
        let name = &LOAD.rules.base_url_env;
        let scheme = base_url.parse::<Uri>().ok().and_then(|uri| {
            uri.host()?;
            uri.scheme_str().map(str::to_owned)
        });
        let roots = match scheme.as_deref() {
            Some("https") => ca_roots()?,
            Some("http") => RootCertStore::empty(),
            _ => return Err(ConfigError(format!("{name} is not an http or https URL"))),
        };
        #[expect(
            deprecated,
            reason = "ring has no post-quantum key exchange; aws-lc-rs has, and is a C library to build"
        )]
        let ring = rustls::crypto::ring::default_provider();
        let tls = ClientConfig::builder_with_provider(Arc::new(ring))
            .with_safe_default_protocol_versions()
            .map_err(|e| ConfigError(format!("TLS: {e}")))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_nodelay(true);
        let silence = bounds.silence;
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .wrap_connector(Connect { http, silence });
        let json = HeaderValue::from_static("application/json");
        Ok(Wire {
            pool: Pool::builder(TokioExecutor::new())
                .pool_timer(TokioTimer::new())
                .pool_idle_timeout(LOAD.rules.idle)
                .pool_max_idle_per_host(LOAD.rules.idle_connections)
                .build(connector),
            base_url,
            headers: HeaderMap::from_iter([
                (header::AUTHORIZATION, key.header()),
                (header::ACCEPT, json.clone()),
                (header::CONTENT_TYPE, json),
                (header::ACCEPT_ENCODING, HeaderValue::from_static("gzip")),
                (
                    header::USER_AGENT,
                    HeaderValue::from_static(concat!("ks-worker/", env!("CARGO_PKG_VERSION"))),
                ),
            ]),
            key,
            bounds,
        })
    }

    /// `target` asked once: the answer's JSON, or how the attempt ended.
    pub async fn attempt(&self, target: &str) -> Result<Box<RawValue>, Error> {
        match tokio::time::timeout(self.bounds.attempt, self.exchange(target)).await {
            Ok(ended) => ended,
            Err(_) => Err(Error::Connection {
                what: format!("no whole answer in {:?}", self.bounds.attempt),
                retry_after: Some(LOAD.rules.retry_after_timeout_s),
            }),
        }
    }

    async fn exchange(&self, target: &str) -> Result<Box<RawValue>, Error> {
        let mut request = Request::get(format!("{}/{target}", self.base_url))
            .body(Empty::new())
            .map_err(|e| Error::Data(format!("{target} is no request: {e}")))?;
        *request.headers_mut() = self.headers.clone();
        let answer = self.pool.request(request).await;
        let (head, body) = answer.map_err(|e| unanswered(&e))?.into_parts();
        // The body before the status, as httpx reads it: a 500 cut short is
        // a broken connection, not a 500.
        let body = Limited::new(body, self.bounds.body).collect().await;
        let body = body.map_err(|e| match e.is::<LengthLimitError>() {
            true => self.too_large(),
            false => unanswered(&*e),
        })?;
        let body = self.unpacked(&head.headers, body.to_bytes())?;
        self.judged(head.status, &head.headers, &body)
    }

    pub fn judged(
        &self,
        status: StatusCode,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<Box<RawValue>, Error> {
        match status.as_u16() {
            429 | 500.. => Err(Error::Connection {
                what: format!("HTTP {status}"),
                retry_after: Some(retry_after(&LOAD.rules, headers)),
            }),
            status @ 400.. => Err(Error::Api {
                status,
                body: self.key.hidden_in(&String::from_utf8_lossy(body), 500),
            }),
            _ if body.is_empty() => Err(Error::Data("empty".into())),
            _ => serde_json::from_slice::<&RawValue>(body)
                .map(ToOwned::to_owned)
                .map_err(|e| Error::Data(format!("not JSON: {e}"))),
        }
    }

    fn unpacked(&self, headers: &HeaderMap, body: Bytes) -> Result<Bytes, Error> {
        let coding = headers.get(header::CONTENT_ENCODING);
        if !coding.is_some_and(|name| name.as_bytes().eq_ignore_ascii_case(b"gzip")) {
            return Ok(body);
        }
        let mut text = Vec::new();
        let most = self.bounds.body as u64;
        match GzDecoder::new(&body[..])
            .take(most + 1)
            .read_to_end(&mut text)
        {
            Ok(_) if text.len() as u64 > most => Err(self.too_large()),
            Ok(_) => Ok(text.into()),
            // A stream that stops short is no error to httpx either: it hands
            // over what there is, which then is not JSON.
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(text.into()),
            Err(e) => Err(unanswered(&e)),
        }
    }

    fn too_large(&self) -> Error {
        Error::Data(format!("over {} bytes", self.bounds.body))
    }
}

/// `SSL_CERT_FILE`, as httpx honours it, or the image's own.
fn ca_roots() -> Result<RootCertStore, ConfigError> {
    let path = config::raw("SSL_CERT_FILE").unwrap_or_else(|| CA_ROOTS.to_owned());
    let unread = |e| ConfigError(format!("the CA roots of {path} are not read: {e}"));
    let roots = CertificateDer::pem_file_iter(&path).map_err(unread)?;
    let roots: Vec<_> = roots.collect::<Result<_, _>>().map_err(unread)?;
    let mut store = RootCertStore::empty();
    match store.add_parsable_certificates(roots) {
        (0, _) => Err(ConfigError(format!("{path} holds no CA root"))),
        _ => Ok(store),
    }
}

/// `_retry_after_seconds`: the header's seconds, kept from zero to the most,
/// or the default where it is absent or no number. The comparisons are
/// Python's `max(0.0, min(…))`, which a NaN goes through as zero.
pub(super) fn retry_after(rules: &Rules, headers: &HeaderMap) -> f64 {
    let mut given = headers.get_all(header::RETRY_AFTER).iter();
    // Two of them httpx joins with a comma, which is no number.
    let one = given.next().filter(|_| given.next().is_none());
    let text = one.and_then(|value| std::str::from_utf8(value.as_bytes()).ok());
    let FloatText::Value(seconds) = float_of_text(text.unwrap_or_default()) else {
        return rules.retry_after_default_s;
    };
    let most = rules.retry_after_max_s;
    let seconds = if most < seconds { most } else { seconds };
    if seconds > 0.0 { seconds } else { 0.0 }
}

/// A request with no answer. Only a timeout says how long to wait.
pub(super) fn unanswered(error: &(dyn StdError + 'static)) -> Error {
    let causes = causes(error);
    let timed_out = causes.iter().any(|cause| {
        let io = cause.downcast_ref::<io::Error>();
        io.is_some_and(|io| io.kind() == io::ErrorKind::TimedOut)
    });
    let mut texts: Vec<String> = causes.iter().map(ToString::to_string).collect();
    texts.dedup();
    Error::Connection {
        what: texts.join(": "),
        retry_after: timed_out.then_some(LOAD.rules.retry_after_timeout_s),
    }
}

/// The error and everything under it. An `io::Error` made of another error
/// leaves it out of its `source`, and a TLS handshake's timeout sits there.
fn causes<'e>(error: &'e (dyn StdError + 'static)) -> Vec<&'e (dyn StdError + 'static)> {
    let mut causes = vec![error];
    let mut last = error;
    loop {
        let inner = last
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref);
        match inner.map(|inner| inner as _).or_else(|| last.source()) {
            Some(cause) => last = cause,
            None => return causes,
        }
        causes.push(last);
    }
}

/// A TCP connection, its name looked up included, in `silence` or not at all.
#[derive(Clone)]
struct Connect {
    http: HttpConnector,
    silence: Duration,
}

impl Service<Uri> for Connect {
    type Response = Quiet<<HttpConnector as Service<Uri>>::Response>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        self.http.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let (connecting, silence) = (self.http.call(uri), self.silence);
        Box::pin(async move {
            match tokio::time::timeout(silence, connecting).await {
                Ok(stream) => Ok(Quiet::new(stream?, silence)),
                Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut).into()),
            }
        })
    }
}

/// A connection on which a read waits for `silence` and no longer.
pub(super) struct Quiet<S> {
    stream: S,
    silence: Duration,
    /// Runs while a read waits.
    timer: Option<Pin<Box<Sleep>>>,
}

impl<S> Quiet<S> {
    pub fn new(stream: S, silence: Duration) -> Quiet<S> {
        Quiet {
            stream,
            silence,
            timer: None,
        }
    }
}

impl<S: Read + Unpin> Read for Quiet<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let read = Pin::new(&mut self.stream).poll_read(cx, buf);
        if read.is_ready() {
            self.timer = None;
            return read;
        }
        let silence = self.silence;
        let timer = self
            .timer
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(silence)));
        let over = timer.as_mut().poll(cx);
        over.map(|()| Err(io::ErrorKind::TimedOut.into()))
    }
}

impl<S: Write + Unpin> Write for Quiet<S> {
    /// The pool reads an idle connection too, to see it close: the silence
    /// that counts is the one after the request.
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let (written, silence) = (Pin::new(&mut self.stream).poll_write(cx, buf), self.silence);
        if let (Poll::Ready(Ok(_)), Some(timer)) = (&written, &mut self.timer) {
            timer.as_mut().reset(Instant::now() + silence);
        }
        written
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

impl<S: Connection> Connection for Quiet<S> {
    fn connected(&self) -> Connected {
        self.stream.connected()
    }
}
