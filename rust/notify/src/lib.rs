//! Notification routing, formatting, and delivery for Guerite.
//!
//! The crate deliberately accepts notification-specific values rather than depending on a
//! monitor `Settings` type. The monitor can adapt its settings once without coupling this
//! transport to Docker, scheduling, or process state.

use std::collections::BTreeSet;
use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use log::{debug, warn};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use url::{Host, Url};

/// Python uses a fixed 30-second timeout for every outbound notification.
pub const DEFAULT_NOTIFICATION_TIMEOUT: Duration = Duration::from_secs(30);
/// Python's default Pushover messages endpoint.
pub const DEFAULT_PUSHOVER_API: &str = "https://api.pushover.net/1/messages.json";

/// A notification after routing and formatting have completed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Notification {
    pub title: String,
    pub message: String,
}

/// Notification-specific settings that a full application settings type can adapt into.
///
/// Secrets and endpoint values are private and are omitted from `Debug` output.
#[derive(Clone)]
pub struct NotificationSettings {
    enabled_events: BTreeSet<String>,
    pushover_token: Option<String>,
    pushover_user: Option<String>,
    pushover_api: String,
    webhook_url: Option<String>,
    tls_ca_file: Option<PathBuf>,
    timeout: Duration,
}

impl NotificationSettings {
    #[must_use]
    pub fn new(enabled_events: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            enabled_events: enabled_events.into_iter().map(Into::into).collect(),
            pushover_token: None,
            pushover_user: None,
            pushover_api: DEFAULT_PUSHOVER_API.to_owned(),
            webhook_url: None,
            tls_ca_file: None,
            timeout: DEFAULT_NOTIFICATION_TIMEOUT,
        }
    }

    /// Set Pushover credentials exactly as `Settings` exposes them. Either missing value
    /// disables the sink, matching the Python notifier.
    #[must_use]
    pub fn with_pushover_credentials(
        mut self,
        token: Option<impl Into<String>>,
        user: Option<impl Into<String>>,
    ) -> Self {
        self.pushover_token = token.map(Into::into);
        self.pushover_user = user.map(Into::into);
        self
    }

    #[must_use]
    pub fn with_pushover_api(mut self, endpoint: impl Into<String>) -> Self {
        self.pushover_api = endpoint.into();
        self
    }

    #[must_use]
    pub fn with_webhook_url(mut self, endpoint: Option<impl Into<String>>) -> Self {
        self.webhook_url = endpoint.map(Into::into);
        self
    }

    /// Override the native/`SSL_CERT_FILE` CA bundle with a private PEM file.
    ///
    /// This is primarily useful to embedders with an explicit trust configuration and to loopback
    /// TLS tests. A configured file is added to, rather than silently replacing, system roots.
    #[must_use]
    pub fn with_tls_ca_file(mut self, path: Option<impl Into<PathBuf>>) -> Self {
        self.tls_ca_file = path.map(Into::into);
        self
    }

    /// Override the timeout for adapters and deterministic timeout tests.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    #[must_use]
    pub fn enabled_events(&self) -> &BTreeSet<String> {
        &self.enabled_events
    }

    #[must_use]
    pub fn timeout(&self) -> Duration {
        self.timeout
    }
}

impl fmt::Debug for NotificationSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NotificationSettings")
            .field("enabled_events", &self.enabled_events)
            .field("pushover_token_present", &self.pushover_token.is_some())
            .field("pushover_user_present", &self.pushover_user.is_some())
            .field("pushover_api", &"<redacted>")
            .field(
                "webhook_url",
                &self.webhook_url.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "tls_ca_file",
                &self.tls_ca_file.as_ref().map(|_| "<configured>"),
            )
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl Default for NotificationSettings {
    fn default() -> Self {
        Self::new(["update"])
    }
}

/// Why a configured sink was not contacted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DisabledReason {
    MissingPushoverCredentials,
    MissingWebhookUrl,
}

/// A network failure classified without retaining request URLs, credentials, or bodies.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SafeFailure {
    Timeout,
    Connection,
    InvalidEndpoint,
    Request,
}

impl fmt::Display for SafeFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match self {
            Self::Timeout => "timed out",
            Self::Connection => "connection failed",
            Self::InvalidEndpoint => "invalid endpoint",
            Self::Request => "request failed",
        };
        formatter.write_str(value)
    }
}

/// One sink's result. Errors are logged and returned rather than propagated.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DeliveryOutcome {
    Disabled(DisabledReason),
    Sent { status: u16 },
    HttpError { status: u16, reason: String },
    Failed(SafeFailure),
}

/// Results follow the caller's Python order: Pushover, then webhook.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliveryReport {
    pub pushover: DeliveryOutcome,
    pub webhook: DeliveryOutcome,
}

/// Delivery adapter with synchronous, no-retry semantics matching `notifier.py`.
///
/// Prefer [`Notifier::deliver_async`] from an async executor. It moves this blocking transport
/// onto Tokio's blocking pool so an occupied current-thread runtime is not blocked or panicked.
#[derive(Clone, Debug)]
pub struct Notifier {
    settings: NotificationSettings,
}

impl Notifier {
    #[must_use]
    pub fn new(settings: NotificationSettings) -> Self {
        Self { settings }
    }

    #[must_use]
    pub fn settings(&self) -> &NotificationSettings {
        &self.settings
    }

    /// Deliver from an async application without performing blocking I/O on the runtime thread.
    ///
    /// A task cancellation or blocking-pool join failure becomes a redacted, non-fatal report.
    pub async fn deliver_async(&self, title: &str, message: &str) -> DeliveryReport {
        let notifier = self.clone();
        let title = title.to_owned();
        let message = message.to_owned();
        tokio::task::spawn_blocking(move || notifier.deliver(&title, &message))
            .await
            .unwrap_or(DeliveryReport {
                pushover: DeliveryOutcome::Failed(SafeFailure::Request),
                webhook: DeliveryOutcome::Failed(SafeFailure::Request),
            })
    }

    /// Deliver to both configured sinks. A failure in one sink never suppresses the other.
    #[must_use]
    pub fn deliver(&self, title: &str, message: &str) -> DeliveryReport {
        DeliveryReport {
            pushover: self.deliver_pushover(title, message),
            webhook: self.deliver_webhook(title, message),
        }
    }

    #[must_use]
    pub fn deliver_pushover(&self, title: &str, message: &str) -> DeliveryOutcome {
        let (Some(token), Some(user)) = (
            self.settings.pushover_token.as_deref(),
            self.settings.pushover_user.as_deref(),
        ) else {
            debug!("Pushover disabled; missing token or user");
            return DeliveryOutcome::Disabled(DisabledReason::MissingPushoverCredentials);
        };

        let body = pushover_payload(token, user, title, message);
        let endpoint = match transport_url(&self.settings.pushover_api, true) {
            Ok(endpoint) => endpoint,
            Err(failure) => {
                warn!("Failed to send Pushover notification: {failure}");
                return DeliveryOutcome::Failed(failure);
            }
        };
        match send(
            &endpoint,
            &body,
            "application/x-www-form-urlencoded",
            self.settings.timeout,
            self.settings.tls_ca_file.as_deref(),
        ) {
            Ok(response) => response_outcome(response, "Pushover"),
            Err(failure) => {
                warn!("Failed to send Pushover notification: {failure}");
                DeliveryOutcome::Failed(failure)
            }
        }
    }

    #[must_use]
    pub fn deliver_webhook(&self, title: &str, message: &str) -> DeliveryOutcome {
        let Some(configured_url) = self.settings.webhook_url.as_deref() else {
            debug!("Webhook disabled; missing URL");
            return DeliveryOutcome::Disabled(DisabledReason::MissingWebhookUrl);
        };

        let body = webhook_payload(title, message);
        let endpoint = match transport_url(configured_url, false) {
            Ok(endpoint) => endpoint,
            Err(failure) => {
                warn!("Failed to send webhook notification: {failure}");
                return DeliveryOutcome::Failed(failure);
            }
        };
        match send(
            &endpoint,
            &body,
            "application/json",
            self.settings.timeout,
            self.settings.tls_ca_file.as_deref(),
        ) {
            Ok(response) => response_outcome(response, "Webhook"),
            Err(failure) => {
                warn!("Failed to send webhook notification: {failure}");
                DeliveryOutcome::Failed(failure)
            }
        }
    }
}

/// Pure event-membership check, equivalent to `monitor._should_notify` for normal settings.
///
/// No case folding, aliasing, or wildcard expansion happens here. `all` expansion belongs in
/// the Settings/environment parser, as it does in Python.
#[must_use]
pub fn should_notify(enabled_events: &BTreeSet<String>, event: &str) -> bool {
    enabled_events.contains(event)
}

/// Route one event without coupling this crate to monitor state or a Settings implementation.
#[must_use]
pub fn route_event(
    enabled_events: &BTreeSet<String>,
    event: &str,
    title: impl Into<String>,
    message: impl Into<String>,
) -> Option<Notification> {
    should_notify(enabled_events, event).then(|| Notification {
        title: title.into(),
        message: message.into(),
    })
}

/// Format the title used by `run_once` and detect batching.
#[must_use]
pub fn host_title(hostname: &str) -> String {
    format!("Guerite on {hostname}")
}

/// Join monitor events exactly as the Python caller does before delivery.
#[must_use]
pub fn event_message(events: &[String]) -> String {
    events.join("\n")
}

/// Format, sort, and de-duplicate detect names exactly like `_flush_detect_notifications`.
#[must_use]
pub fn detect_message(names: impl IntoIterator<Item = impl AsRef<str>>) -> String {
    let unique: BTreeSet<String> = names
        .into_iter()
        .map(|name| {
            let name = name.as_ref();
            if name.is_empty() {
                "unknown".to_owned()
            } else {
                name.to_owned()
            }
        })
        .collect();
    format!(
        "New monitored containers: {}",
        unique.into_iter().collect::<Vec<_>>().join(", ")
    )
}

/// Build the exact `urllib.parse.urlencode` payload accepted by Pushover today.
#[must_use]
pub fn pushover_payload(token: &str, user: &str, title: &str, message: &str) -> String {
    format!(
        "token={}&user={}&title={}&message={}",
        form_component(token),
        form_component(user),
        form_component(title),
        form_component(message),
    )
}

/// Build the same ASCII JSON shape and field order as Python's default `json.dumps`.
#[must_use]
pub fn webhook_payload(title: &str, message: &str) -> String {
    format!(
        "{{\"title\": {}, \"message\": {}}}",
        python_json_string(title),
        python_json_string(message),
    )
}

fn form_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(*byte));
        } else if *byte == b' ' {
            encoded.push('+');
        } else {
            use fmt::Write as _;
            write!(encoded, "%{byte:02X}").expect("writing to String cannot fail");
        }
    }
    encoded
}

fn python_json_string(value: &str) -> String {
    let mut encoded = String::from("\"");
    for character in value.chars() {
        match character {
            '"' => encoded.push_str("\\\""),
            '\\' => encoded.push_str("\\\\"),
            '\u{0008}' => encoded.push_str("\\b"),
            '\u{000c}' => encoded.push_str("\\f"),
            '\n' => encoded.push_str("\\n"),
            '\r' => encoded.push_str("\\r"),
            '\t' => encoded.push_str("\\t"),
            '\u{0020}'..='\u{007e}' => encoded.push(character),
            character if character as u32 <= 0xffff => {
                use fmt::Write as _;
                write!(encoded, "\\u{:04x}", character as u32)
                    .expect("writing to String cannot fail");
            }
            character => {
                use fmt::Write as _;
                let scalar = character as u32 - 0x1_0000;
                let high = 0xd800 + (scalar >> 10);
                let low = 0xdc00 + (scalar & 0x3ff);
                write!(encoded, "\\u{high:04x}\\u{low:04x}")
                    .expect("writing to String cannot fail");
            }
        }
    }
    encoded.push('"');
    encoded
}

#[derive(Clone, Debug)]
struct TransportEndpoint {
    host: String,
    host_header: String,
    port: u16,
    target: String,
    tls: bool,
}

impl TransportEndpoint {
    fn addresses(&self) -> Result<Vec<SocketAddr>, SafeFailure> {
        let addresses: Vec<_> = (self.host.as_str(), self.port)
            .to_socket_addrs()
            .map_err(|error| map_network_error(&error))?
            .collect();
        if addresses.is_empty() {
            Err(SafeFailure::Connection)
        } else {
            Ok(addresses)
        }
    }
}

fn transport_url(configured: &str, pushover: bool) -> Result<TransportEndpoint, SafeFailure> {
    let parsed = Url::parse(configured).map_err(|_| SafeFailure::InvalidEndpoint)?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(SafeFailure::InvalidEndpoint);
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(SafeFailure::InvalidEndpoint);
    }

    let scheme_separator = configured.find("://").ok_or(SafeFailure::InvalidEndpoint)? + 3;
    let remainder = &configured[scheme_separator..];
    let authority_end = remainder.find(['/', '?', '#']).unwrap_or(remainder.len());
    let authority = &remainder[..authority_end];
    if authority.is_empty()
        || !authority.is_ascii()
        || authority.contains('@')
        || authority
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == 0x7f || byte == b' ')
    {
        return Err(SafeFailure::InvalidEndpoint);
    }

    let host = match parsed.host().ok_or(SafeFailure::InvalidEndpoint)? {
        Host::Domain(domain) => domain.to_owned(),
        Host::Ipv4(address) => address.to_string(),
        Host::Ipv6(address) => address.to_string(),
    };
    let tls = pushover || parsed.scheme().eq_ignore_ascii_case("https");
    let explicit_port = explicit_port(authority, &host)?;
    let port = explicit_port.unwrap_or(if tls { 443 } else { 80 });
    let default_port = if tls { 443 } else { 80 };
    let host_header = if explicit_port.is_some_and(|port| port != default_port) {
        authority.to_owned()
    } else if authority.starts_with('[') {
        format!("[{host}]")
    } else {
        host.clone()
    };
    let target = raw_request_target(configured, authority_end + scheme_separator)?;
    Ok(TransportEndpoint {
        host,
        host_header,
        port,
        target,
        tls,
    })
}

fn explicit_port(authority: &str, parsed_host: &str) -> Result<Option<u16>, SafeFailure> {
    if authority.starts_with('[') {
        let closing = authority.find(']').ok_or(SafeFailure::InvalidEndpoint)?;
        let suffix = &authority[closing + 1..];
        if suffix.is_empty() {
            return Ok(None);
        }
        if !suffix.starts_with(':') || suffix.len() == 1 {
            return Err(SafeFailure::InvalidEndpoint);
        }
        return suffix[1..]
            .parse()
            .map(Some)
            .map_err(|_| SafeFailure::InvalidEndpoint);
    }

    if authority.matches(':').count() > 1 {
        return Err(SafeFailure::InvalidEndpoint);
    }
    let Some((host, port)) = authority.rsplit_once(':') else {
        return Ok(None);
    };
    if host.eq_ignore_ascii_case(parsed_host) && !port.is_empty() {
        port.parse()
            .map(Some)
            .map_err(|_| SafeFailure::InvalidEndpoint)
    } else {
        Err(SafeFailure::InvalidEndpoint)
    }
}

fn raw_request_target(configured: &str, path_start: usize) -> Result<String, SafeFailure> {
    let suffix = &configured[path_start..];
    let without_fragment = suffix.split('#').next().unwrap_or(suffix);
    let (path, query) = without_fragment
        .split_once('?')
        .map_or((without_fragment, None), |(path, query)| {
            (path, Some(query))
        });
    let path = if path.is_empty() { "/" } else { path };
    if path.bytes().any(invalid_request_target_byte)
        || query.is_some_and(|value| value.bytes().any(invalid_request_target_byte))
    {
        return Err(SafeFailure::InvalidEndpoint);
    }
    let mut target = path.to_owned();
    if let Some(query) = query.filter(|value| !value.is_empty()) {
        target.push('?');
        target.push_str(query);
    }
    if !target.is_ascii() || !target.starts_with('/') {
        return Err(SafeFailure::InvalidEndpoint);
    }
    Ok(target)
}

fn invalid_request_target_byte(byte: u8) -> bool {
    byte <= b' ' || byte == 0x7f || !byte.is_ascii()
}

fn connect_all(endpoint: &TransportEndpoint, timeout: Duration) -> Result<TcpStream, SafeFailure> {
    let started = Instant::now();
    let addresses = endpoint.addresses()?;
    connect_addresses(addresses, timeout.saturating_sub(started.elapsed()))
}

fn connect_addresses(
    addresses: impl IntoIterator<Item = SocketAddr>,
    timeout: Duration,
) -> Result<TcpStream, SafeFailure> {
    if timeout.is_zero() {
        return Err(SafeFailure::Timeout);
    }
    let started = Instant::now();
    let mut last_failure = SafeFailure::Connection;
    for address in addresses {
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(SafeFailure::Timeout);
        }
        let address_timeout = remaining.min(Duration::from_secs(2));
        match TcpStream::connect_timeout(&address, address_timeout) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_failure = map_io_error(&error),
        }
    }
    Err(last_failure)
}

struct DeadlineSocket {
    stream: TcpStream,
    started: Instant,
    timeout: Duration,
}

impl DeadlineSocket {
    fn remaining(&self) -> io::Result<Duration> {
        let remaining = self.timeout.saturating_sub(self.started.elapsed());
        if remaining.is_zero() {
            Err(io::Error::from(io::ErrorKind::TimedOut))
        } else {
            Ok(remaining)
        }
    }
}

impl Read for DeadlineSocket {
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(Some(self.remaining()?))?;
        self.stream.read(data)
    }
}

impl Write for DeadlineSocket {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(Some(self.remaining()?))?;
        self.stream.write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

fn send(
    endpoint: &TransportEndpoint,
    body: &str,
    content_type: &'static str,
    timeout: Duration,
    ca_file: Option<&Path>,
) -> Result<u16, SafeFailure> {
    let started = Instant::now();
    let mut socket = DeadlineSocket {
        stream: connect_all(endpoint, timeout)?,
        started,
        timeout,
    };
    let request = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        endpoint.target,
        endpoint.host_header,
        content_type,
        body.len(),
        body,
    );

    if endpoint.tls {
        let roots = load_roots(ca_file)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| SafeFailure::Request)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let server_name = ServerName::try_from(endpoint.host.clone())
            .map_err(|_| SafeFailure::InvalidEndpoint)?;
        let connection = ClientConnection::new(Arc::new(config), server_name)
            .map_err(|_| SafeFailure::Request)?;
        exchange(
            &mut StreamOwned::new(connection, socket),
            request.as_bytes(),
        )
    } else {
        exchange(&mut socket, request.as_bytes())
    }
}

fn exchange(stream: &mut (impl Read + Write), request: &[u8]) -> Result<u16, SafeFailure> {
    stream
        .write_all(request)
        .map_err(|error| map_io_error(&error))?;
    stream.flush().map_err(|error| map_io_error(&error))?;
    read_response(stream)
}

fn load_roots(configured_file: Option<&Path>) -> Result<RootCertStore, SafeFailure> {
    let mut roots = RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    roots.add_parsable_certificates(native.certs);

    let environment_file = std::env::var_os("SSL_CERT_FILE").map(PathBuf::from);
    if let Some(path) = configured_file.map(Path::to_path_buf).or(environment_file) {
        let file = std::fs::File::open(path).map_err(|_| SafeFailure::Connection)?;
        let mut reader = BufReader::new(file);
        let certs = rustls_pemfile::certs(&mut reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| SafeFailure::Request)?;
        let (added, ignored) = roots.add_parsable_certificates(certs);
        if added == 0 && ignored != 0 {
            return Err(SafeFailure::Request);
        }
    }
    Ok(roots)
}

const MAX_RESPONSE_HEAD_BYTES: u64 = 64 * 1024;
const MAX_INTERIM_RESPONSES: usize = 8;

fn read_response(reader: &mut impl Read) -> Result<u16, SafeFailure> {
    let mut reader = BufReader::new(reader).take(MAX_RESPONSE_HEAD_BYTES);
    let mut line = Vec::new();
    for _ in 0..=MAX_INTERIM_RESPONSES {
        let mut fields = response_line(&mut reader, &mut line)?.splitn(3, |byte| *byte == b' ');
        if !matches!(fields.next(), Some(b"HTTP/1.0" | b"HTTP/1.1")) {
            return Err(SafeFailure::Request);
        }
        let code = fields
            .next()
            .filter(|code| code.len() == 3 && code.iter().all(u8::is_ascii_digit))
            .ok_or(SafeFailure::Request)?;
        let status = std::str::from_utf8(code)
            .ok()
            .and_then(|code| code.parse::<u16>().ok())
            .ok_or(SafeFailure::Request)?;
        if status == 101 || !(100..=599).contains(&status) {
            return Err(SafeFailure::Request);
        }
        // A status line alone is not an acknowledgement: require the blank
        // line ending a complete response head, including interim responses.
        loop {
            let header = response_line(&mut reader, &mut line)?;
            if header.is_empty() {
                break;
            }
            if !header.contains(&b':') {
                return Err(SafeFailure::Request);
            }
        }
        if status >= 200 {
            return Ok(status);
        }
    }
    Err(SafeFailure::Request)
}

fn response_line<'a>(
    reader: &mut impl BufRead,
    buffer: &'a mut Vec<u8>,
) -> Result<&'a [u8], SafeFailure> {
    buffer.clear();
    reader
        .read_until(b'\n', buffer)
        .map_err(|error| map_io_error(&error))?;
    buffer.strip_suffix(b"\r\n").ok_or(SafeFailure::Request)
}

fn response_outcome(status: u16, sink: &str) -> DeliveryOutcome {
    if (200..300).contains(&status) {
        DeliveryOutcome::Sent { status }
    } else {
        // A remote reason phrase may echo the request URL or credentials.
        warn!("{sink} returned HTTP {status}");
        DeliveryOutcome::HttpError {
            status,
            reason: "HTTP request failed".to_owned(),
        }
    }
}

fn map_io_error(error: &std::io::Error) -> SafeFailure {
    if matches!(
        error.kind(),
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
    ) {
        SafeFailure::Timeout
    } else if matches!(
        error.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::NotConnected
            | std::io::ErrorKind::AddrNotAvailable
            | std::io::ErrorKind::HostUnreachable
            | std::io::ErrorKind::NetworkUnreachable
    ) {
        SafeFailure::Connection
    } else {
        SafeFailure::Request
    }
}

fn map_network_error(error: &std::io::Error) -> SafeFailure {
    map_io_error(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn events(values: &[&str]) -> BTreeSet<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn routing_is_exact_and_does_not_expand_aliases() {
        let enabled = events(&["update", "health"]);
        assert!(should_notify(&enabled, "update"));
        assert!(should_notify(&enabled, "health"));
        assert!(!should_notify(&enabled, "health_check"));
        assert!(!should_notify(&enabled, "all"));
        assert_eq!(route_event(&enabled, "restart", "title", "message"), None);
    }

    #[test]
    fn routing_preserves_formatted_values() {
        let notification = route_event(&events(&["update"]), "update", "T", "M").unwrap();
        assert_eq!(
            notification,
            Notification {
                title: "T".into(),
                message: "M".into()
            }
        );
    }

    #[test]
    fn caller_formatting_matches_python() {
        assert_eq!(host_title("worker-1"), "Guerite on worker-1");
        assert_eq!(event_message(&["one".into(), "two".into()]), "one\ntwo");
        assert_eq!(
            detect_message(["z", "a", "z", "", "unknown"]),
            "New monitored containers: a, unknown, z"
        );
    }

    #[test]
    fn pushover_payload_matches_python_urlencode() {
        assert_eq!(
            pushover_payload("token&x", "u s e r", "Café / ~", "line 1\nline 2😀"),
            "token=token%26x&user=u+s+e+r&title=Caf%C3%A9+%2F+~&message=line+1%0Aline+2%F0%9F%98%80"
        );
    }

    #[test]
    fn webhook_payload_matches_default_python_json_dumps() {
        assert_eq!(
            webhook_payload("Café 😀", "quote \" slash \\ line\n\t\u{0001}"),
            "{\"title\": \"Caf\\u00e9 \\ud83d\\ude00\", \"message\": \"quote \\\" slash \\\\ line\\n\\t\\u0001\"}"
        );
    }

    #[test]
    fn missing_sinks_are_no_ops() {
        let notifier = Notifier::new(NotificationSettings::default());
        let report = notifier.deliver("secret-title", "secret-message");
        assert_eq!(
            report.pushover,
            DeliveryOutcome::Disabled(DisabledReason::MissingPushoverCredentials)
        );
        assert_eq!(
            report.webhook,
            DeliveryOutcome::Disabled(DisabledReason::MissingWebhookUrl)
        );
    }

    #[test]
    fn one_missing_pushover_credential_disables_sink() {
        let settings = NotificationSettings::default()
            .with_pushover_credentials(Some("secret"), None::<String>);
        assert_eq!(
            Notifier::new(settings).deliver_pushover("title", "message"),
            DeliveryOutcome::Disabled(DisabledReason::MissingPushoverCredentials)
        );
    }

    #[test]
    fn debug_output_redacts_every_endpoint_and_secret() {
        let settings = NotificationSettings::default()
            .with_pushover_credentials(Some("token-secret"), Some("user-secret"))
            .with_pushover_api("https://secret.example/path?token=bad")
            .with_webhook_url(Some("https://secret.example/hook?key=bad"))
            .with_tls_ca_file(Some("/private/custom-ca.pem"));
        let rendered = format!("{settings:?}");
        assert!(rendered.contains("<redacted>"));
        for secret in [
            "token-secret",
            "user-secret",
            "secret.example",
            "token=bad",
            "key=bad",
            "/private/custom-ca.pem",
        ] {
            assert!(!rendered.contains(secret));
        }
    }

    #[test]
    fn transport_selection_preserves_explicit_ports_and_raw_targets() {
        let pushover = transport_url("http://example.test:80/a/../%2e%2e/b?x=%2f", true).unwrap();
        assert!(pushover.tls);
        assert_eq!(pushover.port, 80);
        assert_eq!(pushover.host_header, "example.test:80");
        assert_eq!(pushover.target, "/a/../%2e%2e/b?x=%2f");

        let webhook = transport_url("http://example.test:8081/path?q=1", false).unwrap();
        assert!(!webhook.tls);
        assert_eq!(webhook.port, 8081);
        assert_eq!(webhook.host_header, "example.test:8081");
        assert_eq!(webhook.target, "/path?q=1");

        let webhook_tls = transport_url("https://example.test/path?q=1", false).unwrap();
        assert!(webhook_tls.tls);
        assert_eq!(webhook_tls.port, 443);
        assert_eq!(webhook_tls.host_header, "example.test");
        assert_eq!(
            transport_url("http://example.test:80/path", false)
                .unwrap()
                .host_header,
            "example.test"
        );
        assert_eq!(
            transport_url("https://example.test:443/path", false)
                .unwrap()
                .host_header,
            "example.test"
        );
    }

    #[test]
    fn rejects_userinfo_and_unsupported_schemes_before_io() {
        for endpoint in [
            "https://user:secret@example.test/hook",
            "https://user@example.test/hook",
            "ftp://example.test/hook",
            "file:///tmp/hook",
        ] {
            assert!(
                matches!(
                    transport_url(endpoint, false),
                    Err(SafeFailure::InvalidEndpoint)
                ),
                "accepted {endpoint}"
            );
        }
    }

    #[test]
    fn rejects_non_ascii_and_preserves_percent_encoded_targets() {
        assert!(matches!(
            transport_url("https://example.test/café", false),
            Err(SafeFailure::InvalidEndpoint)
        ));
        let endpoint = transport_url("https://example.test/line%0Ainjection", false).unwrap();
        assert_eq!(endpoint.target, "/line%0Ainjection");
    }

    #[test]
    fn connection_attempts_later_resolved_address() {
        use std::net::TcpListener;
        use std::thread;

        let closed = TcpListener::bind("127.0.0.1:0").unwrap();
        let refused = closed.local_addr().unwrap();
        drop(closed);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let available = listener.local_addr().unwrap();
        let accepted = thread::spawn(move || listener.accept().is_ok());

        let socket = connect_addresses([refused, available], Duration::from_secs(1)).unwrap();
        drop(socket);
        assert!(accepted.join().unwrap());
    }

    #[test]
    fn connection_deadline_does_not_expand_for_many_addresses() {
        let refused: Vec<_> = (0..5)
            .map(|_| {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let address = listener.local_addr().unwrap();
                drop(listener);
                address
            })
            .collect();
        let started = Instant::now();
        let result = connect_addresses(refused, Duration::from_millis(250));
        assert!(matches!(result, Err(SafeFailure::Connection)));
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn endpoint_failure_is_redacted() {
        let settings =
            NotificationSettings::default().with_webhook_url(Some("private-invalid-url"));
        let outcome = Notifier::new(settings).deliver_webhook("secret-title", "secret-message");
        assert_eq!(
            outcome,
            DeliveryOutcome::Failed(SafeFailure::InvalidEndpoint)
        );
        assert!(!format!("{outcome:?}").contains("private-invalid-url"));
    }
}
