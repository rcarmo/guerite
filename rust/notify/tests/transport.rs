use std::io::{BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use guerite_notify::{
    DeliveryOutcome, DisabledReason, NotificationSettings, Notifier, SafeFailure,
};
use rustls::ServerConfig;
use rustls::ServerConnection;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

#[derive(Debug, Eq, PartialEq)]
struct CapturedRequest {
    request_line: String,
    headers: Vec<(String, String)>,
    body: String,
}

fn capture_request(mut stream: impl Read) -> CapturedRequest {
    let mut request_bytes = Vec::new();
    let mut buffer = [0_u8; 4096];
    let header_end = loop {
        let count = stream.read(&mut buffer).unwrap();
        assert!(count != 0, "client closed before completing headers");
        request_bytes.extend_from_slice(&buffer[..count]);
        if let Some(position) = request_bytes
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
        {
            break position + 4;
        }
    };

    let header_text = std::str::from_utf8(&request_bytes[..header_end]).unwrap();
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next().unwrap().to_owned();
    let headers: Vec<(String, String)> = lines
        .filter(|line| !line.is_empty())
        .map(|line| {
            let (name, value) = line.split_once(':').unwrap();
            (name.to_ascii_lowercase(), value.trim().to_owned())
        })
        .collect();
    let content_length: usize = headers
        .iter()
        .find(|(name, _)| name == "content-length")
        .map_or(0, |(_, value)| value.parse().unwrap());
    while request_bytes.len() < header_end + content_length {
        let count = stream.read(&mut buffer).unwrap();
        assert!(count != 0, "client closed before completing body");
        request_bytes.extend_from_slice(&buffer[..count]);
    }
    let body =
        String::from_utf8(request_bytes[header_end..header_end + content_length].to_vec()).unwrap();
    CapturedRequest {
        request_line,
        headers,
        body,
    }
}

fn loopback_server(
    status: u16,
    delay_response: Duration,
) -> (String, Receiver<CapturedRequest>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = mpsc::channel();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        sender.send(capture_request(&mut stream)).unwrap();
        thread::sleep(delay_response);
        let reason = match status {
            200 => "OK",
            302 => "Found",
            503 => "Unavailable",
            _ => "Status",
        };
        let _ = write!(
            stream,
            "HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
    });
    (
        format!("http://{address}/hooks/update?region=test"),
        receiver,
        handle,
    )
}

fn tls_loopback_server() -> (String, Receiver<CapturedRequest>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let cert_bytes = include_bytes!("fixtures/localhost-cert.pem");
    let key_bytes = include_bytes!("fixtures/localhost-key.pem");
    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut BufReader::new(&cert_bytes[..]))
            .collect::<Result<_, _>>()
            .unwrap();
    let key: PrivateKeyDer<'static> =
        rustls_pemfile::private_key(&mut BufReader::new(&key_bytes[..]))
            .unwrap()
            .unwrap();
    let config =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap();
    let (sender, receiver) = mpsc::channel();
    let handle = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let connection = ServerConnection::new(Arc::new(config)).unwrap();
        let mut stream = rustls::StreamOwned::new(connection, socket);
        sender.send(capture_request(&mut stream)).unwrap();
        stream
            .write_all(
                b"HTTP/1.1 200 Custom TLS OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
    });
    (
        format!("http://{address}/a/../%2e%2e/b?x=%2f"),
        receiver,
        handle,
    )
}

#[test]
fn webhook_uses_exact_method_path_headers_and_json_body() {
    let (endpoint, received, server) = loopback_server(200, Duration::ZERO);
    let settings = NotificationSettings::default().with_webhook_url(Some(endpoint));

    let outcome = Notifier::new(settings).deliver_webhook("Guerite on host", "Café 😀\nupdated");

    assert_eq!(outcome, DeliveryOutcome::Sent { status: 200 });
    let request = received.recv_timeout(Duration::from_secs(2)).unwrap();
    server.join().unwrap();
    assert_eq!(
        request.request_line,
        "POST /hooks/update?region=test HTTP/1.1"
    );
    assert_eq!(
        request
            .headers
            .iter()
            .find(|(name, _)| name == "content-type")
            .map(|(_, value)| value.as_str()),
        Some("application/json")
    );
    assert_eq!(
        request.body,
        "{\"title\": \"Guerite on host\", \"message\": \"Caf\\u00e9 \\ud83d\\ude00\\nupdated\"}"
    );
}

#[test]
fn webhook_preserves_raw_dot_segments_percent_encoding_and_no_authorization() {
    let (base, received, server) = loopback_server(200, Duration::ZERO);
    let endpoint = base.replace("/hooks/update?region=test", "/a/../%2e%2e/b?x=%2f");
    let expected_host = endpoint
        .strip_prefix("http://")
        .unwrap()
        .split('/')
        .next()
        .unwrap()
        .to_owned();
    let settings = NotificationSettings::default().with_webhook_url(Some(endpoint));

    let outcome = Notifier::new(settings).deliver_webhook("title", "message");

    assert_eq!(outcome, DeliveryOutcome::Sent { status: 200 });
    let request = received.recv_timeout(Duration::from_secs(2)).unwrap();
    server.join().unwrap();
    assert_eq!(request.request_line, "POST /a/../%2e%2e/b?x=%2f HTTP/1.1");
    assert_eq!(
        request
            .headers
            .iter()
            .find(|(name, _)| name == "host")
            .map(|(_, value)| value.as_str()),
        Some(expected_host.as_str())
    );
    assert!(
        request
            .headers
            .iter()
            .all(|(name, _)| name != "authorization")
    );
}

#[test]
fn pushover_forces_tls_preserves_explicit_port_and_uses_custom_ca() {
    let (endpoint, received, server) = tls_loopback_server();
    let ca_file = format!("{}/tests/fixtures/ca-cert.pem", env!("CARGO_MANIFEST_DIR"));
    let settings = NotificationSettings::default()
        .with_pushover_credentials(Some("private-token"), Some("private-user"))
        .with_pushover_api(endpoint)
        .with_tls_ca_file(Some(ca_file));

    let outcome = Notifier::new(settings).deliver_pushover("secret-title", "secret-message");

    assert_eq!(outcome, DeliveryOutcome::Sent { status: 200 });
    let request = received.recv_timeout(Duration::from_secs(2)).unwrap();
    server.join().unwrap();
    assert_eq!(request.request_line, "POST /a/../%2e%2e/b?x=%2f HTTP/1.1");
    assert!(
        request
            .headers
            .iter()
            .all(|(name, _)| name != "authorization")
    );
    assert!(request.body.contains("token=private-token"));
}

#[test]
fn ssl_cert_file_child() {
    let Ok(endpoint) = std::env::var("GUERITE_NOTIFY_TEST_TLS_ENDPOINT") else {
        return;
    };
    let settings = NotificationSettings::default().with_webhook_url(Some(endpoint));
    assert_eq!(
        Notifier::new(settings).deliver_webhook("title", "message"),
        DeliveryOutcome::Sent { status: 200 }
    );
}

#[test]
fn ssl_cert_file_environment_is_used_for_https_webhooks() {
    let (http_endpoint, received, server) = tls_loopback_server();
    let endpoint = http_endpoint.replacen("http://", "https://", 1);
    let output = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("ssl_cert_file_child")
        .env("GUERITE_NOTIFY_TEST_TLS_ENDPOINT", endpoint)
        .env(
            "SSL_CERT_FILE",
            format!("{}/tests/fixtures/ca-cert.pem", env!("CARGO_MANIFEST_DIR")),
        )
        .output()
        .unwrap();
    let request = received.recv_timeout(Duration::from_secs(5)).unwrap();
    server.join().unwrap();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(request.request_line, "POST /a/../%2e%2e/b?x=%2f HTTP/1.1");
}

#[test]
fn malformed_authority_or_target_is_rejected_with_zero_loopback_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    for endpoint in [
        format!("http://127.0.0.1:{port}/safe path"),
        format!("http://127.0.0.1:{port}/safe\tX: injected"),
        format!("http://127.0.0.1:{port}/safe?value=has space"),
        format!("http://127.0.0.1:{port}/safe?value=has\tcontrol"),
        format!("http://127.0.0.1:{port}/safe\r\nX-Injected: yes"),
        format!("http://127.0.0.1\r\nX-Injected: yes:{port}/safe"),
        format!("http://127.0.0.1\t:{port}/safe"),
        format!("http://127.0.0.1\u{007f}:{port}/safe"),
    ] {
        let settings = NotificationSettings::default().with_webhook_url(Some(endpoint));
        assert_eq!(
            Notifier::new(settings).deliver_webhook("secret-title", "secret-message"),
            DeliveryOutcome::Failed(SafeFailure::InvalidEndpoint)
        );
        assert!(matches!(
            listener.accept(),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
        ));
    }
}

#[test]
fn configured_userinfo_is_rejected_without_connecting() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!(
        "http://configured-user:configured-password@127.0.0.1:{}/private?key=value",
        listener.local_addr().unwrap().port()
    );
    let settings = NotificationSettings::default().with_webhook_url(Some(endpoint));

    let outcome = Notifier::new(settings).deliver_webhook("secret-title", "secret-message");

    assert_eq!(
        outcome,
        DeliveryOutcome::Failed(SafeFailure::InvalidEndpoint)
    );
    assert!(matches!(
        listener.accept(),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
    ));
    let rendered = format!("{outcome:?}");
    for secret in [
        "configured-user",
        "configured-password",
        "private",
        "key=value",
        "secret-title",
        "secret-message",
    ] {
        assert!(!rendered.contains(secret));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn async_delivery_is_safe_on_a_current_thread_runtime() {
    let (endpoint, received, server) = loopback_server(200, Duration::ZERO);
    let settings = NotificationSettings::default().with_webhook_url(Some(endpoint));

    let report = Notifier::new(settings)
        .deliver_async("title", "message")
        .await;

    assert_eq!(report.webhook, DeliveryOutcome::Sent { status: 200 });
    let _ = received.recv_timeout(Duration::from_secs(2)).unwrap();
    server.join().unwrap();
}

#[test]
fn webhook_http_error_is_reported_without_following_redirects() {
    let (endpoint, received, server) = loopback_server(302, Duration::ZERO);
    let settings = NotificationSettings::default().with_webhook_url(Some(endpoint));

    let outcome = Notifier::new(settings).deliver_webhook("title", "message");

    assert!(matches!(
        outcome,
        DeliveryOutcome::HttpError { status: 302, .. }
    ));
    let request = received.recv_timeout(Duration::from_secs(2)).unwrap();
    server.join().unwrap();
    assert_eq!(
        request.request_line,
        "POST /hooks/update?region=test HTTP/1.1"
    );
}

fn scripted_webhook(chunks: Vec<(Duration, Vec<u8>)>, timeout: Duration) -> DeliveryOutcome {
    let listener = TcpListener::bind("127.0.0.1:0").expect("private sink");
    let endpoint = format!("http://{}/private", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept notifier");
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let _ = capture_request(&mut stream);
        for (delay, chunk) in chunks {
            thread::sleep(delay);
            if stream.write_all(&chunk).is_err() {
                break;
            }
        }
    });
    let outcome = Notifier::new(
        NotificationSettings::default()
            .with_webhook_url(Some(endpoint))
            .with_timeout(timeout),
    )
    .deliver_webhook("fixture", "private synthetic payload");
    server.join().unwrap();
    outcome
}

#[test]
fn only_a_complete_final_2xx_acknowledges_delivery() {
    let transcript = |text: &str| {
        scripted_webhook(
            vec![(Duration::ZERO, text.as_bytes().to_vec())],
            Duration::from_secs(2),
        )
    };
    assert_eq!(
        transcript("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 204 No Content\r\n\r\n"),
        DeliveryOutcome::Sent { status: 204 }
    );
    let refused = transcript(
        "HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 503 synthetic-secret\r\nContent-Length: 0\r\n\r\n",
    );
    assert!(matches!(
        refused,
        DeliveryOutcome::HttpError { status: 503, .. }
    ));
    assert!(!format!("{refused:?}").contains("synthetic-secret"));
    for message in [
        "HTTP/1.1 200 OK",
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n",
        "HTTP/1.1 100 Continue\r\n\r\n",
        "HTTP/1.1 101 Switching Protocols\r\n\r\n",
    ] {
        assert_eq!(
            transcript(message),
            DeliveryOutcome::Failed(SafeFailure::Request)
        );
    }
}

#[test]
fn oversized_response_head_cannot_acknowledge_delivery() {
    let head = format!(
        "HTTP/1.1 200 OK\r\nX-Oversized: {}\r\n\r\n",
        "x".repeat(64 * 1024)
    );
    assert_eq!(
        scripted_webhook(
            vec![(Duration::ZERO, head.into_bytes())],
            Duration::from_secs(2)
        ),
        DeliveryOutcome::Failed(SafeFailure::Request)
    );
}

#[test]
fn periodic_response_bytes_do_not_extend_the_socket_deadline() {
    let mut chunks = vec![(Duration::ZERO, b"HTTP/1.1 200 OK\r\n".to_vec())];
    chunks.extend((0..6).map(|_| {
        (
            Duration::from_millis(70),
            b"X-Progress: fixture\r\n".to_vec(),
        )
    }));
    chunks.push((Duration::ZERO, b"\r\n".to_vec()));
    assert_eq!(
        scripted_webhook(chunks, Duration::from_millis(240)),
        DeliveryOutcome::Failed(SafeFailure::Timeout)
    );
}

#[test]
fn timeout_is_bounded_and_contains_no_endpoint_or_body() {
    let (endpoint, received, server) = loopback_server(200, Duration::from_millis(250));
    let secret_endpoint = format!("{endpoint}&private=secret");
    let settings = NotificationSettings::default()
        .with_webhook_url(Some(secret_endpoint))
        .with_timeout(Duration::from_millis(50));

    let outcome = Notifier::new(settings).deliver_webhook("secret-title", "secret-message");

    assert_eq!(outcome, DeliveryOutcome::Failed(SafeFailure::Timeout));
    assert!(!format!("{outcome:?}").contains("secret"));
    let _ = received.recv_timeout(Duration::from_secs(2)).unwrap();
    server.join().unwrap();
}

#[test]
fn connection_failure_does_not_abort_the_other_sink() {
    let (endpoint, received, server) = loopback_server(200, Duration::ZERO);
    let settings = NotificationSettings::default()
        .with_pushover_credentials(Some("private-token"), Some("private-user"))
        .with_pushover_api("not-a-url")
        .with_webhook_url(Some(endpoint));

    let report = Notifier::new(settings).deliver("title", "message");

    assert_eq!(
        report.pushover,
        DeliveryOutcome::Failed(SafeFailure::InvalidEndpoint)
    );
    assert_eq!(report.webhook, DeliveryOutcome::Sent { status: 200 });
    assert!(!format!("{report:?}").contains("private-token"));
    assert!(!format!("{report:?}").contains("private-user"));
    let _ = received.recv_timeout(Duration::from_secs(2)).unwrap();
    server.join().unwrap();
}

#[test]
fn one_missing_pushover_key_leaves_webhook_active() {
    let (endpoint, received, server) = loopback_server(200, Duration::ZERO);
    let settings = NotificationSettings::default()
        .with_pushover_credentials(Some("token"), None::<String>)
        .with_webhook_url(Some(endpoint));

    let report = Notifier::new(settings).deliver("title", "message");

    assert_eq!(
        report.pushover,
        DeliveryOutcome::Disabled(DisabledReason::MissingPushoverCredentials)
    );
    assert_eq!(report.webhook, DeliveryOutcome::Sent { status: 200 });
    let _ = received.recv_timeout(Duration::from_secs(2)).unwrap();
    server.join().unwrap();
}
