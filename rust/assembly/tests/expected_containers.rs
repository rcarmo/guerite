use std::convert::Infallible;
use std::io::BufReader;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::task::JoinHandle;

const EXPECTED_ID: &str = "memento-123";
const EXPECTED_INSPECT_PATH: &str = "/containers/memento-123/json";
const EXPECTED_INSPECT_REQUEST: &str = "GET /v1.47/containers/memento-123/json";

#[derive(Debug)]
struct FakeDocker {
    endpoint: String,
    healthy: Arc<AtomicBool>,
    requests: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl FakeDocker {
    async fn start() -> Self {
        Self::start_with_expected_label(None).await
    }

    async fn start_with_expected_label(expected_label: Option<&'static str>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind private Docker fixture");
        let endpoint = format!("http://{}", listener.local_addr().expect("Docker address"));
        let healthy = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let task_healthy = healthy.clone();
        let task_requests = requests.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept Docker fixture");
                let healthy = task_healthy.clone();
                let requests = task_requests.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |request| {
                        let healthy = healthy.clone();
                        let requests = requests.clone();
                        async move {
                            Ok::<_, Infallible>(docker_response(
                                &request,
                                &healthy,
                                &requests,
                                expected_label,
                            ))
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        });
        Self {
            endpoint,
            healthy,
            requests,
            task,
        }
    }

    fn set_healthy(&self) {
        self.healthy.store(true, Ordering::Release);
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().expect("Docker transcript").clone()
    }
}

impl Drop for FakeDocker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn docker_response(
    request: &Request<Incoming>,
    healthy: &AtomicBool,
    requests: &Mutex<Vec<String>>,
    expected_label: Option<&str>,
) -> Response<Full<Bytes>> {
    let uri = request.uri().to_string();
    let method = request.method().clone();
    requests
        .lock()
        .expect("Docker transcript")
        .push(format!("{method} {uri}"));
    let path = request.uri().path();
    let (status, body) = if path == "/version" {
        (
            StatusCode::OK,
            serde_json::json!({
                "Version": "27.0.0-test",
                "ApiVersion": "1.47",
                "MinAPIVersion": "1.24",
                "Os": "linux",
                "Arch": "amd64"
            }),
        )
    } else if path.ends_with("/containers/json") {
        let all = request.uri().query().is_some_and(|query| {
            query
                .split('&')
                .any(|component| component == "all=true" || component == "all=1")
        });
        let containers = if all {
            vec![serde_json::json!({
                "Id": EXPECTED_ID,
                "Image": "example/memento:latest",
                "ImageID": "sha256:memento",
                "Names": ["/memento"],
                "State": if healthy.load(Ordering::Acquire) { "running" } else { "exited" },
                "Status": if healthy.load(Ordering::Acquire) { "Up 1 minute" } else { "Exited (0)" },
                "Labels": expected_label.map_or_else(|| serde_json::json!({}), |label| {
                    let mut labels = serde_json::Map::new();
                    labels.insert(label.to_owned(), Value::String("true".into()));
                    Value::Object(labels)
                })
            })]
        } else {
            Vec::new()
        };
        (StatusCode::OK, Value::Array(containers))
    } else if method == Method::POST && path.ends_with("/containers/memento-123/start") {
        healthy.store(true, Ordering::Release);
        return Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(Full::new(Bytes::new()))
            .expect("expected start response");
    } else if path.ends_with(EXPECTED_INSPECT_PATH) {
        let running = healthy.load(Ordering::Acquire);
        (
            StatusCode::OK,
            serde_json::json!({
                "Id": EXPECTED_ID,
                "Name": "/memento",
                "Config": {
                    "Image": "example/memento:latest",
                    "Labels": expected_label.map_or_else(|| serde_json::json!({}), |label| {
                        let mut labels = serde_json::Map::new();
                        labels.insert(label.to_owned(), Value::String("true".into()));
                        Value::Object(labels)
                    }),
                    "Healthcheck": null
                },
                "State": {
                    "Running": running,
                    "Status": if running { "running" } else { "exited" },
                    "Paused": false,
                    "Restarting": false
                }
            }),
        )
    } else if path.ends_with("/events") {
        return Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::new()))
            .expect("empty Docker events response");
    } else {
        (StatusCode::NOT_FOUND, serde_json::json!({}))
    };

    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("Docker fixture response")
}

#[derive(Debug)]
struct WebhookSink {
    endpoint: String,
    messages: Arc<Mutex<Vec<Value>>>,
    attempts: Arc<std::sync::atomic::AtomicUsize>,
    fail: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

impl WebhookSink {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind private webhook fixture");
        let endpoint = format!(
            "http://{}/notify",
            listener.local_addr().expect("sink address")
        );
        let messages = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fail = Arc::new(AtomicBool::new(false));
        let task_messages = messages.clone();
        let task_attempts = attempts.clone();
        let task_fail = fail.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept webhook fixture");
                let messages = task_messages.clone();
                let attempts = task_attempts.clone();
                let fail = task_fail.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |request: Request<Incoming>| {
                        let messages = messages.clone();
                        let attempts = attempts.clone();
                        let fail = fail.clone();
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            assert_eq!(request.method(), Method::POST);
                            assert_eq!(request.uri().path(), "/notify");
                            let body = request
                                .into_body()
                                .collect()
                                .await
                                .expect("collect webhook body")
                                .to_bytes();
                            let message = serde_json::from_slice(&body).expect("webhook JSON");
                            if fail.load(Ordering::SeqCst) {
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::SERVICE_UNAVAILABLE)
                                        .body(Full::new(Bytes::from_static(b"retry")))
                                        .expect("failed webhook response"),
                                )
                            } else {
                                messages.lock().expect("webhook messages").push(message);
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::NO_CONTENT)
                                        .body(Full::new(Bytes::new()))
                                        .expect("webhook response"),
                                )
                            }
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        });
        Self {
            endpoint,
            messages,
            attempts,
            fail,
            task,
        }
    }

    fn messages(&self) -> Vec<Value> {
        self.messages.lock().expect("webhook messages").clone()
    }

    fn fail_requests(&self, fail: bool) {
        self.fail.store(fail, Ordering::Release);
    }

    fn attempt_count(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }
}

impl Drop for WebhookSink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Debug)]
struct PushoverSink {
    endpoint: String,
    attempts: Arc<std::sync::atomic::AtomicUsize>,
    task: JoinHandle<()>,
}

impl PushoverSink {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind private Pushover fixture");
        let port = listener.local_addr().expect("sink address").port();
        let endpoint = format!("http://localhost:{port}/messages.json");
        let cert_bytes = include_bytes!("../../notify/tests/fixtures/localhost-cert.pem");
        let key_bytes = include_bytes!("../../notify/tests/fixtures/localhost-key.pem");
        let certificates: Vec<CertificateDer<'static>> =
            rustls_pemfile::certs(&mut BufReader::new(&cert_bytes[..]))
                .collect::<Result<_, _>>()
                .expect("fixture certificate");
        let key: PrivateKeyDer<'static> =
            rustls_pemfile::private_key(&mut BufReader::new(&key_bytes[..]))
                .expect("fixture private key")
                .expect("private key present");
        let config =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .expect("TLS protocol versions")
                .with_no_client_auth()
                .with_single_cert(certificates, key)
                .expect("TLS server config");
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let task_attempts = attempts.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept Pushover fixture");
                let attempts = task_attempts.clone();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let stream = acceptor
                        .accept(stream)
                        .await
                        .expect("Pushover TLS handshake");
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |request: Request<Incoming>| {
                        let attempts = attempts.clone();
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            assert_eq!(request.method(), Method::POST);
                            assert_eq!(request.uri().path(), "/messages.json");
                            let body = request
                                .into_body()
                                .collect()
                                .await
                                .expect("Pushover body")
                                .to_bytes();
                            let text = String::from_utf8_lossy(&body);
                            assert!(text.contains("token=fixture-token"));
                            assert!(text.contains("user=fixture-user"));
                            assert!(
                                text.contains("message=Expected+container+memento+is+stopped.")
                            );
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from_static(b"{\"status\":1}")))
                                    .expect("Pushover response"),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        });
        Self {
            endpoint,
            attempts,
            task,
        }
    }

    fn attempt_count(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }
}

impl Drop for PushoverSink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn run_once(
    docker: &FakeDocker,
    webhook: &WebhookSink,
    pushover: Option<&PushoverSink>,
    state_file: &std::path::Path,
) {
    run_once_with_notifications(
        docker,
        webhook,
        pushover,
        state_file,
        Some(r#"{"grace_seconds":0,"targets":[{"name":"memento"}]}"#),
        "restart",
    )
    .await;
}

async fn run_once_unset_config(
    docker: &FakeDocker,
    webhook: &WebhookSink,
    pushover: Option<&PushoverSink>,
    state_file: &std::path::Path,
) {
    run_once_with_notifications(docker, webhook, pushover, state_file, None, "restart").await;
}

async fn run_once_with_notifications(
    docker: &FakeDocker,
    webhook: &WebhookSink,
    pushover: Option<&PushoverSink>,
    state_file: &std::path::Path,
    expected_config: Option<&str>,
    notifications: &str,
) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_guerite"));
    command.kill_on_drop(true).env_clear();
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile);
    }
    command
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOSTNAME", "expected-fixture")
        .env("DOCKER_HOST", &docker.endpoint)
        .env("GUERITE_RUN_ONCE", "1")
        .env("GUERITE_STATE_FILE", state_file)
        .env("GUERITE_HTTP_API", "false")
        .env("GUERITE_TZ", "UTC")
        .env("GUERITE_DOCKER_CONNECT_RETRIES", "0")
        .env("GUERITE_WEBHOOK_URL", &webhook.endpoint)
        .env("GUERITE_NOTIFICATIONS", notifications);
    if let Some(pushover) = pushover {
        command
            .env("GUERITE_PUSHOVER_TOKEN", "fixture-token")
            .env("GUERITE_PUSHOVER_USER", "fixture-user")
            .env("GUERITE_PUSHOVER_API", &pushover.endpoint)
            .env(
                "SSL_CERT_FILE",
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../notify/tests/fixtures/ca-cert.pem"
                ),
            );
    }
    if let Some(expected_config) = expected_config {
        command.env("GUERITE_EXPECTED_CONTAINERS", expected_config);
    } else {
        command.env_remove("GUERITE_EXPECTED_CONTAINERS");
    }
    command.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = command.spawn().expect("spawn native Guerite");
    match tokio::time::timeout(Duration::from_secs(10), child.wait()).await {
        Ok(status) => assert!(status.expect("wait for native Guerite").success()),
        Err(error) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            panic!("native Guerite exceeded bounded run-once deadline: {error}");
        }
    }
}

#[tokio::test]
async fn expected_notify_label_is_discovered_when_env_unset_without_mutation() {
    let docker = FakeDocker::start_with_expected_label(Some("guerite.expected.notify")).await;
    let webhook = WebhookSink::start().await;
    let temporary = tempfile::tempdir().expect("temporary state directory");
    let state_file = temporary.path().join("guerite.json");

    run_once_unset_config(&docker, &webhook, None, &state_file).await;

    assert_eq!(webhook.messages(), [] as [Value; 0]);
    assert!(
        docker
            .requests()
            .iter()
            .all(|request| request.starts_with("GET "))
    );
    let journal: Value = serde_json::from_slice(
        &std::fs::read(temporary.path().join("guerite_expected.json"))
            .expect("label enrollment sidecar"),
    )
    .expect("label enrollment journal");
    assert_eq!(journal["targets"]["memento"]["label_notify"], true);
    let mut aged = journal;
    aged["targets"]["memento"]["outage_started_at"] = serde_json::json!(0);
    std::fs::write(
        temporary.path().join("guerite_expected.json"),
        serde_json::to_vec(&aged).expect("serialize aged journal"),
    )
    .expect("age expected outage");
    run_once_unset_config(&docker, &webhook, None, &state_file).await;
    let messages = webhook.messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(
        messages[0]["message"],
        "Expected container memento is stopped."
    );
    assert!(
        docker
            .requests()
            .iter()
            .all(|request| request.starts_with("GET "))
    );
}

#[tokio::test]
async fn expected_restart_label_is_discovered_when_env_unset_without_early_start() {
    let docker = FakeDocker::start_with_expected_label(Some("guerite.expected.restart")).await;
    let webhook = WebhookSink::start().await;
    let temporary = tempfile::tempdir().expect("temporary state directory");
    let state_file = temporary.path().join("guerite.json");

    run_once_unset_config(&docker, &webhook, None, &state_file).await;

    assert_eq!(webhook.messages(), [] as [Value; 0]);
    let requests = docker.requests();
    assert!(requests.iter().all(|request| request.starts_with("GET ")));
    let journal: Value = serde_json::from_slice(
        &std::fs::read(temporary.path().join("guerite_expected.json"))
            .expect("label enrollment sidecar"),
    )
    .expect("label enrollment journal");
    assert_eq!(journal["targets"]["memento"]["label_restart"], true);
    let mut aged = journal;
    aged["targets"]["memento"]["outage_started_at"] = serde_json::json!(0);
    std::fs::write(
        temporary.path().join("guerite_expected.json"),
        serde_json::to_vec(&aged).expect("serialize aged journal"),
    )
    .expect("age expected outage");
    run_once_unset_config(&docker, &webhook, None, &state_file).await;
    assert_eq!(webhook.messages(), [] as [Value; 0]);
    assert_eq!(
        docker
            .requests()
            .iter()
            .filter(|request| request.ends_with("POST /v1.47/containers/memento-123/start"))
            .count(),
        1
    );
}

#[tokio::test]
async fn unset_config_unlabeled_discovery_has_no_expected_effects_or_sidecar() {
    let docker = FakeDocker::start().await;
    let webhook = WebhookSink::start().await;
    let temporary = tempfile::tempdir().expect("temporary state directory");
    let state_file = temporary.path().join("guerite.json");

    run_once_unset_config(&docker, &webhook, None, &state_file).await;

    assert_eq!(webhook.messages(), [] as [Value; 0]);
    assert!(!temporary.path().join("guerite_expected.json").exists());
    let requests = docker.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.contains("/containers/json") && request.contains("all=true"))
            .count(),
        1
    );
    assert!(requests.iter().all(|request| request.starts_with("GET ")));
}

#[tokio::test]
async fn failed_expected_webhook_remains_pending_and_retries_after_process_restart() {
    let docker = FakeDocker::start().await;
    let webhook = WebhookSink::start().await;
    let pushover = PushoverSink::start().await;
    let temporary = tempfile::tempdir().expect("temporary state directory");
    let state_file = temporary.path().join("guerite.json");
    webhook.fail_requests(true);

    run_once(&docker, &webhook, Some(&pushover), &state_file).await;
    assert_eq!(webhook.attempt_count(), 1);
    assert_eq!(pushover.attempt_count(), 1);
    assert_eq!(webhook.messages(), [] as [Value; 0]);
    let journal: Value = serde_json::from_slice(
        &std::fs::read(temporary.path().join("guerite_expected.json"))
            .expect("failed delivery journal"),
    )
    .expect("parse failed delivery journal");
    assert_eq!(
        journal["pending_notifications"].as_array().unwrap().len(),
        1
    );

    run_once_with_notifications(
        &docker,
        &webhook,
        Some(&pushover),
        &state_file,
        Some(r#"{"grace_seconds":0,"targets":[{"name":"memento"}]}"#),
        "update",
    )
    .await;
    assert_eq!(webhook.attempt_count(), 1);
    assert_eq!(pushover.attempt_count(), 1);
    let journal: Value = serde_json::from_slice(
        &std::fs::read(temporary.path().join("guerite_expected.json"))
            .expect("filtered delivery journal"),
    )
    .expect("parse filtered delivery journal");
    assert_eq!(
        journal["pending_notifications"].as_array().unwrap().len(),
        1
    );

    webhook.fail_requests(false);
    run_once(&docker, &webhook, Some(&pushover), &state_file).await;
    let messages = webhook.messages();
    assert_eq!(webhook.attempt_count(), 2);
    assert_eq!(pushover.attempt_count(), 1);
    assert_eq!(messages.len(), 1);
    assert_eq!(
        messages[0]["message"],
        "Expected container memento is stopped."
    );
    let journal: Value = serde_json::from_slice(
        &std::fs::read(temporary.path().join("guerite_expected.json"))
            .expect("acknowledged delivery journal"),
    )
    .expect("parse acknowledged delivery journal");
    assert_eq!(
        journal["pending_notifications"]
            .as_array()
            .unwrap()
            .as_slice(),
        &[] as &[Value]
    );
}

#[tokio::test]
async fn expected_stopped_alert_is_deduplicated_then_recovers_without_engine_mutations() {
    let docker = FakeDocker::start().await;
    let webhook = WebhookSink::start().await;
    let temporary = tempfile::tempdir().expect("temporary state directory");
    let state_file = temporary.path().join("guerite.json");

    run_once(&docker, &webhook, None, &state_file).await;
    run_once(&docker, &webhook, None, &state_file).await;
    docker.set_healthy();
    run_once(&docker, &webhook, None, &state_file).await;

    let messages = webhook.messages();
    assert_eq!(messages.len(), 2, "one stopped alert and one recovery");
    assert_eq!(
        messages[0]["message"],
        "Expected container memento is stopped."
    );
    assert_eq!(
        messages[1]["message"],
        "Expected container memento recovered and is running/healthy."
    );
    assert_eq!(messages[0]["title"], "Guerite expected container memento");
    assert_eq!(messages[1]["title"], "Guerite expected container memento");

    let requests = docker.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.contains("all=true") && request.contains("/containers/json"))
            .count(),
        3,
        "each run-once launch performs exactly one expected list-all"
    );
    assert!(requests.iter().all(|request| request.starts_with("GET ")));
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.ends_with(EXPECTED_INSPECT_REQUEST))
            .count(),
        3
    );
}
