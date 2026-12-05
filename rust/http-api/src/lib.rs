//! Native HTTP API behavior for Guerite's monitor.
//!
//! The crate intentionally owns only the HTTP boundary. Update effects are exposed through a
//! neutral [`UpdateSink`], while metrics are read through [`MetricsSource`]. This keeps Docker,
//! scheduling, and service orchestration outside the component.

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::header::{ALLOW, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
use axum::routing::any;
use axum::serve::Listener;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;

const TEXT_CONTENT_TYPE: &str = "text/plain; charset=utf-8";

#[derive(Default)]
struct ConnectionGate {
    closed: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl ConnectionGate {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        if let Some(waker) = self
            .waker
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
        {
            waker.wake();
        }
    }

    fn poll_closed(&self, context: &Context<'_>) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return true;
        }
        *self.waker.lock().unwrap_or_else(|error| error.into_inner()) =
            Some(context.waker().clone());
        self.closed.load(Ordering::Acquire)
    }
}

#[derive(Default)]
struct ConnectionSet {
    closed: bool,
    active: Vec<Weak<ConnectionGate>>,
}

#[derive(Clone, Default)]
struct Connections {
    set: Arc<Mutex<ConnectionSet>>,
}

impl Connections {
    fn track(&self) -> Arc<ConnectionGate> {
        let gate = Arc::new(ConnectionGate::default());
        let mut set = self.set.lock().unwrap_or_else(|error| error.into_inner());
        if set.closed {
            // An accept racing shutdown must observe the same closed gate as a tracked peer.
            gate.close();
        } else {
            set.active.retain(|gate| gate.strong_count() > 0);
            set.active.push(Arc::downgrade(&gate));
        }
        gate
    }

    fn close_all(&self) {
        let active = {
            let mut set = self.set.lock().unwrap_or_else(|error| error.into_inner());
            set.closed = true;
            std::mem::take(&mut set.active)
        };
        for gate in active.iter().filter_map(Weak::upgrade) {
            gate.close();
        }
    }
}

struct TrackedListener {
    listener: TcpListener,
    connections: Connections,
}

impl Listener for TrackedListener {
    type Io = TrackedConnection;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.listener.accept().await {
                Ok((stream, address)) => {
                    return (
                        TrackedConnection {
                            stream,
                            gate: self.connections.track(),
                        },
                        address,
                    );
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

struct TrackedConnection {
    stream: TcpStream,
    gate: Arc<ConnectionGate>,
}

impl AsyncRead for TrackedConnection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.gate.poll_closed(context) {
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for TrackedConnection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.gate.poll_closed(context) {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "HTTP connection closed during shutdown",
            )));
        }
        Pin::new(&mut self.stream).poll_write(context, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.gate.poll_closed(context) {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "HTTP connection closed during shutdown",
            )));
        }
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

/// Binding and endpoint policy used by the HTTP component.
#[derive(Clone, Eq, PartialEq)]
pub struct HttpApiConfig {
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    pub bearer_token: Option<String>,
    pub metrics_enabled: bool,
}

impl fmt::Debug for HttpApiConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HttpApiConfig")
            .field("enabled", &self.enabled)
            .field("host", &self.host)
            .field("port", &self.port)
            .field(
                "bearer_token",
                &self.bearer_token.as_deref().map(|_| "[redacted]"),
            )
            .field("metrics_enabled", &self.metrics_enabled)
            .finish()
    }
}

impl Default for HttpApiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            host: "0.0.0.0".to_owned(),
            port: 8080,
            bearer_token: None,
            metrics_enabled: false,
        }
    }
}

/// Guerite's five published counter values.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MetricsSnapshot {
    pub scans_total: u64,
    pub scans_skipped: u64,
    pub containers_scanned: u64,
    pub containers_updated: u64,
    pub containers_failed: u64,
}

impl MetricsSnapshot {
    /// Format the snapshot exactly as Python's `_format_metrics` does.
    #[must_use]
    pub fn render(self) -> String {
        format!(
            "guerite_scans_total {}\nguerite_scans_skipped {}\nguerite_containers_scanned {}\nguerite_containers_updated {}\nguerite_containers_failed {}\n",
            self.scans_total,
            self.scans_skipped,
            self.containers_scanned,
            self.containers_updated,
            self.containers_failed
        )
    }
}

/// Supplies current metrics without coupling the HTTP server to monitor state storage.
pub trait MetricsSource: Send + Sync {
    fn snapshot(&self) -> MetricsSnapshot;
}

impl MetricsSource for MetricsSnapshot {
    fn snapshot(&self) -> MetricsSnapshot {
        *self
    }
}

/// Thread-safe, mutable metrics input for service assembly and tests.
#[derive(Clone, Debug, Default)]
pub struct MetricsStore(Arc<RwLock<MetricsSnapshot>>);

impl MetricsStore {
    #[must_use]
    pub fn new(initial: MetricsSnapshot) -> Self {
        Self(Arc::new(RwLock::new(initial)))
    }

    pub fn set(&self, snapshot: MetricsSnapshot) {
        *self.0.write().unwrap_or_else(|error| error.into_inner()) = snapshot;
    }

    /// Add one completed scan's counters to the process totals atomically.
    pub fn record_scan(&self, delta: MetricsSnapshot) {
        let mut totals = self.0.write().unwrap_or_else(|error| error.into_inner());
        totals.scans_total = totals.scans_total.saturating_add(delta.scans_total);
        totals.scans_skipped = totals.scans_skipped.saturating_add(delta.scans_skipped);
        totals.containers_scanned = totals
            .containers_scanned
            .saturating_add(delta.containers_scanned);
        totals.containers_updated = totals
            .containers_updated
            .saturating_add(delta.containers_updated);
        totals.containers_failed = totals
            .containers_failed
            .saturating_add(delta.containers_failed);
    }
}

impl MetricsSource for MetricsStore {
    fn snapshot(&self) -> MetricsSnapshot {
        *self.0.read().unwrap_or_else(|error| error.into_inner())
    }
}

/// Neutral effect called after an authorized update request.
///
/// Implementations must be cheap and non-blocking because they run on the HTTP worker. A sink may
/// enqueue work, set an event, or forward into an application callback.
pub trait UpdateSink: Send + Sync {
    fn trigger(&self);
}

/// No-op sink for direct router use where updates are intentionally not connected.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopUpdateSink;

impl UpdateSink for NoopUpdateSink {
    fn trigger(&self) {}
}

/// Adapts a service callback to [`UpdateSink`].
#[derive(Clone)]
pub struct CallbackUpdateSink<F> {
    callback: F,
}

impl<F> CallbackUpdateSink<F> {
    pub fn new(callback: F) -> Self {
        Self { callback }
    }
}

impl<F> fmt::Debug for CallbackUpdateSink<F> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CallbackUpdateSink")
            .finish_non_exhaustive()
    }
}

impl<F> UpdateSink for CallbackUpdateSink<F>
where
    F: Fn() + Send + Sync + 'static,
{
    fn trigger(&self) {
        (self.callback)();
    }
}

/// A single coalesced pending update signal, analogous to Python `threading.Event`.
///
/// Repeated triggers before a consumer calls [`Self::take_pending`] produce one observed wake-up.
/// Use [`Self::wait`] for one wake-up at a time. The pending state remains set until it is taken.
#[derive(Debug, Default)]
pub struct CoalescedUpdateSignal {
    pending: AtomicBool,
    notify: Notify,
}

impl CoalescedUpdateSignal {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn is_pending(&self) -> bool {
        self.pending.load(Ordering::Acquire)
    }

    pub fn take_pending(&self) -> bool {
        self.pending.swap(false, Ordering::AcqRel)
    }

    pub async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            if self.take_pending() {
                return;
            }
            notified.await;
        }
    }
}

impl UpdateSink for CoalescedUpdateSignal {
    fn trigger(&self) {
        self.pending.store(true, Ordering::Release);
        self.notify.notify_one();
    }
}

/// A cloneable HTTP application boundary suitable for a router or network runtime.
#[derive(Clone)]
pub struct HttpApi {
    inner: Arc<Inner>,
}

struct Inner {
    config: HttpApiConfig,
    update_sink: Arc<dyn UpdateSink>,
    metrics_source: Arc<dyn MetricsSource>,
}

impl fmt::Debug for HttpApi {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HttpApi")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl HttpApi {
    #[must_use]
    pub fn new(
        config: HttpApiConfig,
        update_sink: Arc<dyn UpdateSink>,
        metrics_source: Arc<dyn MetricsSource>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                config,
                update_sink,
                metrics_source,
            }),
        }
    }

    #[must_use]
    pub fn config(&self) -> &HttpApiConfig {
        &self.inner.config
    }

    /// Route one request directly. This is the unit-testable boundary used by the Axum runtime.
    #[must_use]
    pub fn route(&self, request: Request<Body>) -> Response<Body> {
        let method = request.method().clone();
        let decoded_path = decode_route_path(request.uri().path());

        match decoded_path.as_str() {
            "/v1/update" => self.route_update(method, request.headers()),
            "/v1/metrics" => self.route_metrics(method, request.headers()),
            _ => plain_response(
                StatusCode::NOT_FOUND,
                "404: Not Found",
                method == Method::HEAD,
            ),
        }
    }

    fn route_update(&self, method: Method, headers: &HeaderMap) -> Response<Body> {
        if method != Method::POST {
            return allowed_response(&[&Method::POST], method == Method::HEAD);
        }

        if !self.authorized(headers) {
            return plain_response(StatusCode::UNAUTHORIZED, "unauthorized", false);
        }

        self.inner.update_sink.trigger();
        plain_response(StatusCode::ACCEPTED, "scheduled", false)
    }

    fn route_metrics(&self, method: Method, headers: &HeaderMap) -> Response<Body> {
        if method != Method::GET && method != Method::HEAD {
            return allowed_response(&[&Method::GET, &Method::HEAD], false);
        }
        if !self.inner.config.metrics_enabled {
            return plain_response(
                StatusCode::NOT_FOUND,
                "metrics disabled",
                method == Method::HEAD,
            );
        }
        if !self.authorized(headers) {
            return plain_response(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                method == Method::HEAD,
            );
        }

        plain_response(
            StatusCode::OK,
            self.inner.metrics_source.snapshot().render(),
            method == Method::HEAD,
        )
    }

    fn authorized(&self, headers: &HeaderMap) -> bool {
        let Some(expected) = self
            .inner
            .config
            .bearer_token
            .as_deref()
            .filter(|token| !token.is_empty())
        else {
            return true;
        };
        let mut values = headers.get_all(AUTHORIZATION).iter();
        let (Some(authorization), None) = (values.next(), values.next()) else {
            return false;
        };
        let Some(token) = authorization.as_bytes().strip_prefix(b"Bearer ") else {
            return false;
        };
        token == expected.as_bytes()
    }

    /// Build an Axum router. Every method and path reaches the explicit policy in [`Self::route`].
    pub fn router(&self) -> Router {
        Router::new()
            .fallback(any(handle_request))
            .with_state(self.clone())
    }

    /// Bind and start the runtime. A disabled API performs no bind and returns `None`.
    pub async fn start(&self) -> io::Result<Option<RunningServer>> {
        if !self.inner.config.enabled {
            return Ok(None);
        }

        let listener = tokio::net::TcpListener::bind((
            self.inner.config.host.as_str(),
            self.inner.config.port,
        ))
        .await?;
        let local_addr = listener.local_addr()?;
        let router = self.router();
        let connections = Connections::default();
        let listener = TrackedListener {
            listener,
            connections: connections.clone(),
        };
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        Ok(Some(RunningServer {
            local_addr,
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
            connections,
        }))
    }
}

async fn handle_request(State(api): State<HttpApi>, request: Request<Body>) -> Response<Body> {
    api.route(request)
}

/// Aiohttp routes against a UTF-8-decoded path but preserves encoded slashes as segment delimiters
/// rather than turning `%2F` into another route slash. Decode safe percent bytes while retaining the
/// original encoded slash bytes; an invalid UTF-8 sequence becomes replacement data and cannot
/// match either known ASCII endpoint.
fn decode_route_path(path: &str) -> String {
    fn hex(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }

    let source = path.as_bytes();
    let mut decoded = Vec::with_capacity(source.len());
    let mut index = 0;
    while index < source.len() {
        if source[index] == b'%'
            && let (Some(high), Some(low)) = (
                source.get(index + 1).and_then(|byte| hex(*byte)),
                source.get(index + 2).and_then(|byte| hex(*byte)),
            )
        {
            let byte = high << 4 | low;
            if byte == b'/' {
                decoded.extend_from_slice(&source[index..index + 3]);
            } else {
                decoded.push(byte);
            }
            index += 3;
        } else {
            decoded.push(source[index]);
            index += 1;
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn allowed_response(methods: &[&Method], head: bool) -> Response<Body> {
    let allowed = methods
        .iter()
        .map(|method| method.as_str())
        .collect::<Vec<_>>()
        .join(",");
    let mut response = plain_response(
        StatusCode::METHOD_NOT_ALLOWED,
        "405: Method Not Allowed",
        head,
    );
    response.headers_mut().insert(
        ALLOW,
        HeaderValue::from_str(&allowed).expect("method names are valid header values"),
    );
    response
}

fn plain_response(status: StatusCode, body: impl Into<String>, head: bool) -> Response<Body> {
    let body = body.into();
    let content_length = body.len();
    let body = if head {
        Body::empty()
    } else {
        Body::from(body)
    };
    let mut response = Response::new(body);
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(TEXT_CONTENT_TYPE));
    response.headers_mut().insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&content_length.to_string())
            .expect("an integer is a valid content-length"),
    );
    response
}

/// Handle for a bound server with explicit graceful shutdown.
pub struct RunningServer {
    local_addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<io::Result<()>>>,
    connections: Connections,
}

impl fmt::Debug for RunningServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RunningServer")
            .field("local_addr", &self.local_addr)
            .finish_non_exhaustive()
    }
}

impl RunningServer {
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn shutdown(self) -> io::Result<()> {
        self.shutdown_with_timeout(Duration::from_secs(5)).await
    }

    /// Request graceful shutdown, then abort the serving task if active connections do not close
    /// before the deadline. This bounds partial HTTP requests and other stalled I/O.
    pub async fn shutdown_with_timeout(mut self, deadline: Duration) -> io::Result<()> {
        self.request_shutdown();
        let mut task = self
            .task
            .take()
            .expect("server task is present until shutdown");
        match tokio::time::timeout(deadline, &mut task).await {
            Ok(result) => {
                result.map_err(io::Error::other)??;
            }
            Err(_) => {
                self.connections.close_all();
                tokio::task::yield_now().await;
                task.abort();
                let _ = task.await;
            }
        }
        Ok(())
    }

    fn request_shutdown(&mut self) {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(());
        }
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        self.connections.close_all();
        self.request_shutdown();
    }
}

#[cfg(test)]
#[path = "tests/connections.rs"]
mod connection_tests;
