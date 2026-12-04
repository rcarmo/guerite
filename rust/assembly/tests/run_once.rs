use std::convert::Infallible;
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug)]
enum FixtureMode {
    NoWorkload,
    ScheduledRestart,
    HttpTrigger,
}

#[derive(Debug)]
struct FakeDocker {
    endpoint: String,
    transcript: Arc<Mutex<Vec<String>>>,
    request_notify: Arc<Notify>,
    task: JoinHandle<()>,
}

impl FakeDocker {
    async fn start(mode: FixtureMode) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("private bind");
        let endpoint = format!("http://{}", listener.local_addr().expect("address"));
        let transcript = Arc::new(Mutex::new(Vec::new()));
        let requests = transcript.clone();
        let request_notify = Arc::new(Notify::new());
        let list_requests = Arc::new(AtomicUsize::new(0));
        let listener_notify = request_notify.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept");
                let requests = requests.clone();
                let request_notify = listener_notify.clone();
                let list_requests = list_requests.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |request| {
                        let requests = requests.clone();
                        let request_notify = request_notify.clone();
                        let list_requests = list_requests.clone();
                        async move {
                            Ok::<_, Infallible>(handle(
                                &request,
                                &requests,
                                &request_notify,
                                &list_requests,
                                mode,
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
            transcript,
            request_notify,
            task,
        }
    }

    async fn wait_for_requests(&self, expected: impl Fn(&[String]) -> bool, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.request_notify.notified();
            let transcript = self.transcript.lock().expect("transcript").clone();
            if expected(&transcript) {
                return;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "request barrier timed out: {transcript:?}"
            );
            tokio::time::timeout(remaining, notified)
                .await
                .unwrap_or_else(|error| {
                    let transcript = self.transcript.lock().expect("transcript").clone();
                    panic!("request barrier timed out ({error}): {transcript:?}")
                });
        }
    }

    async fn assert_no_requests(
        &self,
        predicate: impl Fn(&str) -> bool,
        after_count: usize,
        timeout: Duration,
    ) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.request_notify.notified();
            let transcript = self.transcript.lock().expect("transcript").clone();
            for request in transcript.iter().skip(after_count) {
                assert!(
                    !predicate(request),
                    "unexpected request after barrier: {request}"
                );
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            if tokio::time::timeout(remaining, notified).await.is_err() {
                return;
            }
        }
    }
}

impl Drop for FakeDocker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn fixture_json(
    path: &str,
    all_containers: bool,
    list_requests: &Arc<AtomicUsize>,
    mode: FixtureMode,
) -> Option<serde_json::Value> {
    let label = if matches!(mode, FixtureMode::ScheduledRestart) {
        "guerite.restart"
    } else {
        "guerite.update"
    };
    let expression = if matches!(mode, FixtureMode::ScheduledRestart) {
        "* * * * *"
    } else {
        "0 0 1 1 *"
    };
    let body = if path == "/version" || path.ends_with("/version") {
        serde_json::json!({
            "Version": "27.0.0-test", "ApiVersion": "1.47",
            "MinAPIVersion": "1.24", "Os": "linux", "Arch": "amd64"
        })
    } else if path.ends_with("/containers/json") {
        if all_containers {
            return Some(serde_json::json!([]));
        }
        let request_number = list_requests.fetch_add(1, Ordering::AcqRel);
        // Four label-filtered discovery lists constitute one native scan. Empty recovery
        // stages do not make Docker list calls.
        let second_scan = matches!(mode, FixtureMode::HttpTrigger) && request_number >= 4;
        let mut containers = vec![serde_json::json!({
            "Id": "fixture-old-12345678",
            "Image": "example/app:1",
            "ImageID": "sha256:fixture",
            "Names": ["/fixture"],
            "State": "running",
            "Status": "Up",
            "Labels": {label: expression}
        })];
        if second_scan {
            containers.push(serde_json::json!({
                "Id": "fixture-added-87654321",
                "Image": "example/added:1",
                "ImageID": "sha256:added",
                "Names": ["/added"],
                "State": "running",
                "Status": "Up",
                "Labels": {label: expression}
            }));
        }
        serde_json::Value::Array(containers)
    } else if path.ends_with("/containers/fixture-old-12345678/json") {
        serde_json::json!({
            "Id": "fixture-old-12345678",
            "Name": "/fixture",
            "Image": "sha256:fixture",
            "Config": {
                "Image": "example/app:1",
                "Labels": {label: expression},
                "Healthcheck": null
            },
            "HostConfig": {"NetworkMode": "bridge"},
            "State": {"Running": true, "StartedAt": "2025-01-01T00:00:00Z"},
            "Mounts": [],
            "NetworkSettings": {"Networks": {}}
        })
    } else if path.ends_with("/containers/fixture-added-87654321/json") {
        serde_json::json!({
            "Id": "fixture-added-87654321",
            "Name": "/added",
            "Image": "sha256:added",
            "Config": {
                "Image": "example/added:1",
                "Labels": {label: expression},
                "Healthcheck": null
            },
            "HostConfig": {"NetworkMode": "bridge"},
            "State": {"Running": true, "StartedAt": "2025-01-01T00:00:00Z"},
            "Mounts": [],
            "NetworkSettings": {"Networks": {}}
        })
    } else if path.ends_with("/images/sha256:fixture/json") {
        serde_json::json!({"Id": "sha256:fixture", "RepoTags": ["example/app:1"]})
    } else if path.ends_with("/images/sha256:added/json") {
        serde_json::json!({"Id": "sha256:added", "RepoTags": ["example/added:1"]})
    } else if path.contains("/restart") {
        serde_json::json!({})
    } else if path.contains("/events") {
        if matches!(mode, FixtureMode::HttpTrigger) {
            return None;
        }
        serde_json::json!({"Type":"container","Action":"start","id":"fixture-old-12345678","Actor":{"ID":"fixture-old-12345678","Attributes":{}}})
    } else {
        return None;
    };
    Some(body)
}

fn handle(
    request: &Request<Incoming>,
    transcript: &Arc<Mutex<Vec<String>>>,
    request_notify: &Arc<Notify>,
    list_requests: &Arc<AtomicUsize>,
    mode: FixtureMode,
) -> Response<Full<Bytes>> {
    let path = request.uri().path().to_owned();
    let observed = format!(
        "{} {}",
        request.method(),
        request.uri().path_and_query().expect("request URI")
    );
    transcript.lock().expect("transcript").push(observed);
    request_notify.notify_waiters();
    let all_containers = request
        .uri()
        .query()
        .is_some_and(|query| query.split('&').any(|item| item == "all=true"));
    let Some(body) = fixture_json(&path, all_containers, list_requests, mode) else {
        let (status, body) = if path.contains("/events") {
            (StatusCode::OK, Bytes::new())
        } else {
            (StatusCode::NOT_FOUND, Bytes::from_static(b"{}"))
        };
        return Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(Full::new(body))
            .expect("response");
    };
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("response")
}

fn forward_coverage_profile(command: &mut Command) {
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile);
    }
}

fn spawn_binary(
    docker: &FakeDocker,
    state: &std::path::Path,
    run_once: bool,
) -> tokio::process::Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_guerite"));
    command.kill_on_drop(true).env_clear();
    forward_coverage_profile(&mut command);
    command
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOSTNAME", "fixture-host")
        .env("DOCKER_HOST", docker.endpoint.clone())
        .env("GUERITE_RUN_ONCE", if run_once { "true" } else { "false" })
        .env("GUERITE_STATE_FILE", state)
        .env("GUERITE_HTTP_API", "false")
        .env("GUERITE_TZ", "UTC")
        .env("GUERITE_NOTIFICATIONS", "")
        .env("GUERITE_DOCKER_CONNECT_RETRIES", "0")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn native binary")
}

fn list_count(requests: &[String]) -> usize {
    requests
        .iter()
        .filter(|request| request.contains("/containers/json") && !request.contains("all=true"))
        .count()
}

fn expected_list_count(requests: &[String]) -> usize {
    requests
        .iter()
        .filter(|request| request.contains("/containers/json") && request.contains("all=true"))
        .count()
}

fn private_port() -> u16 {
    for _ in 0..20 {
        let port = std::net::TcpListener::bind(("127.0.0.1", 0))
            .expect("private port")
            .local_addr()
            .expect("local address")
            .port();
        if port > 30_000 && port != 29_999 && port != 24_800 {
            return port;
        }
    }
    panic!("could not reserve a safe private high port")
}

fn http_command(docker: &FakeDocker, state: &std::path::Path, port: u16) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_guerite"));
    command.kill_on_drop(true).env_clear();
    forward_coverage_profile(&mut command);
    command
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOSTNAME", "fixture-host")
        .env("DOCKER_HOST", docker.endpoint.clone())
        .env("GUERITE_RUN_ONCE", "false")
        .env("GUERITE_STATE_FILE", state)
        .env("GUERITE_HTTP_API", "true")
        .env("GUERITE_HTTP_API_HOST", "127.0.0.1")
        .env("GUERITE_HTTP_API_PORT", port.to_string())
        .env("GUERITE_HTTP_API_TOKEN", "public-fixture-token")
        .env("GUERITE_HTTP_API_METRICS", "true")
        .env("GUERITE_TZ", "UTC")
        .env("GUERITE_NOTIFICATIONS", "")
        .env("GUERITE_DOCKER_CONNECT_RETRIES", "0")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

async fn spawn_http_binary(
    docker: &FakeDocker,
    state: &std::path::Path,
) -> (tokio::process::Child, u16) {
    for attempt in 0..10 {
        let port = private_port();
        let mut child = http_command(docker, state, port)
            .spawn()
            .expect("spawn HTTP-enabled native binary");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if let Some(status) = child.try_wait().expect("native child status") {
                let output = child.wait_with_output().await.expect("early exit output");
                let stderr = String::from_utf8_lossy(&output.stderr);
                if status.code().is_some()
                    && stderr.contains("Address already in use")
                    && attempt < 9
                {
                    break;
                }
                panic!("native HTTP child exited before readiness ({status}): {stderr}");
            }
            if tokio::time::timeout(
                Duration::from_millis(50),
                TcpStream::connect(("127.0.0.1", port)),
            )
            .await
            .is_ok_and(|result| result.is_ok())
            {
                return (child, port);
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                panic!("native HTTP listener did not become ready on port {port}");
            }
            tokio::task::yield_now().await;
        }
    }
    unreachable!("private port retry loop")
}

async fn http_request(
    port: u16,
    method: &str,
    path: &str,
    authorization: Option<&str>,
) -> (u16, String) {
    let bytes = tokio::time::timeout(Duration::from_secs(2), async {
        let mut stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect native HTTP API");
        let authorization = authorization
            .map_or_else(String::new, |value| format!("Authorization: {value}\r\n"));
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{authorization}Connection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .expect("write HTTP request");
        let mut bytes = Vec::new();
        stream
            .read_to_end(&mut bytes)
            .await
            .expect("read HTTP response");
        bytes
    })
    .await
    .expect("native HTTP request deadline");
    let response = String::from_utf8(bytes).expect("UTF-8 HTTP response");
    let (head, body) = response.split_once("\r\n\r\n").expect("HTTP separator");
    let status = head
        .lines()
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("numeric status");
    (status, body.to_owned())
}

async fn wait_for_metrics(port: u16, expected: &str) -> (u16, String) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let response = http_request(
                port,
                "GET",
                "/v1/metrics",
                Some("Bearer public-fixture-token"),
            )
            .await;
            if response.0 == 200 && response.1.contains(expected) {
                return response;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("metrics publication barrier")
}

async fn terminate_child(child: &mut tokio::process::Child) -> std::process::ExitStatus {
    let pid = child.id().expect("child PID");
    assert!(
        std::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("send SIGTERM")
            .success()
    );
    tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("SIGTERM deadline")
        .expect("wait for process")
}

#[tokio::test]
async fn cli_help_check_and_unknown_arguments_do_not_connect() {
    let binary = env!("CARGO_BIN_EXE_guerite");
    let mut help_command = Command::new(binary);
    help_command.env_clear();
    forward_coverage_profile(&mut help_command);
    let help = help_command.arg("--help").output().await.expect("--help");
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("--check"));

    let mut check_command = Command::new(binary);
    check_command.env_clear();
    forward_coverage_profile(&mut check_command);
    let check = check_command
        .env("DOCKER_HOST", "tcp://127.0.0.1:1")
        .env("GUERITE_STATE_FILE", "/tmp/guerite-cli-check.json")
        .arg("--check")
        .output()
        .await
        .expect("--check");
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );
    assert!(!String::from_utf8_lossy(&check.stderr).contains("configuration valid"));

    let mut unknown_command = Command::new(binary);
    unknown_command.env_clear();
    forward_coverage_profile(&mut unknown_command);
    let unknown = unknown_command
        .arg("--definitely-unknown")
        .output()
        .await
        .expect("unknown argument");
    assert_eq!(unknown.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&unknown.stderr).contains("unexpected argument"));
}

#[tokio::test]
async fn http_auth_triggers_exactly_one_observed_second_scan_and_live_metrics() {
    let docker = FakeDocker::start(FixtureMode::HttpTrigger).await;
    let temporary = tempfile::tempdir().expect("temporary state");
    let state = temporary.path().join("guerite.json");
    let (mut child, port) = spawn_http_binary(&docker, &state).await;

    docker
        .wait_for_requests(
            |requests| list_count(requests) == 4,
            Duration::from_secs(10),
        )
        .await;
    let (status, initial_metrics) = wait_for_metrics(port, "guerite_containers_scanned 1\n").await;
    assert_eq!(status, 200);
    assert!(initial_metrics.contains("guerite_scans_total 1\n"));
    assert!(initial_metrics.contains("guerite_containers_scanned 1\n"));
    assert!(initial_metrics.contains("guerite_containers_updated 0\n"));
    assert!(initial_metrics.contains("guerite_containers_failed 0\n"));

    let list_scans = list_count(&docker.transcript.lock().expect("transcript"));
    assert_eq!(
        list_scans, 4,
        "initial runtime cycle was not exactly one scan"
    );
    let after_request = docker.transcript.lock().expect("transcript").len();
    let (status, body) = http_request(port, "POST", "/v1/update", None).await;
    assert_eq!(status, 401);
    assert_eq!(body, "unauthorized");
    docker
        .assert_no_requests(
            |request| request.contains("/containers/json"),
            after_request,
            Duration::from_millis(250),
        )
        .await;
    assert_eq!(
        list_count(&docker.transcript.lock().expect("transcript")),
        list_scans,
        "unauthorized update caused a scan"
    );

    let (status, body) = http_request(
        port,
        "POST",
        "/v1/update?source=private-test",
        Some("Bearer public-fixture-token"),
    )
    .await;
    assert_eq!(status, 202);
    assert_eq!(body, "scheduled");
    docker
        .wait_for_requests(
            |requests| list_count(requests) >= list_scans + 4,
            Duration::from_secs(10),
        )
        .await;

    let (status, metrics_after_trigger) = wait_for_metrics(port, "guerite_scans_total 2\n").await;
    assert_eq!(status, 200);
    assert!(metrics_after_trigger.contains("guerite_containers_scanned 3\n"));
    assert!(metrics_after_trigger.contains("guerite_containers_updated 0\n"));
    let quiet_after = docker.transcript.lock().expect("transcript").len();
    docker
        .assert_no_requests(
            |request| request.contains("/containers/json"),
            quiet_after,
            Duration::from_millis(250),
        )
        .await;
    assert_eq!(
        list_count(&docker.transcript.lock().expect("transcript")),
        8,
        "authorized trigger caused duplicate or incomplete scans"
    );
    assert!(terminate_child(&mut child).await.success());
}

#[tokio::test]
async fn occupied_http_bind_fails_before_scan_or_mutation() {
    let docker = FakeDocker::start(FixtureMode::NoWorkload).await;
    let occupied = TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("occupy private port");
    let port = occupied.local_addr().expect("occupied address").port();
    let temporary = tempfile::tempdir().expect("temporary state");
    let state = temporary.path().join("guerite.json");
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        http_command(&docker, &state, port)
            .spawn()
            .expect("spawn bind-failure candidate")
            .wait_with_output(),
    )
    .await
    .expect("bind failure deadline")
    .expect("collect child output");

    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("Address already in use"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let transcript = docker.transcript.lock().expect("transcript").clone();
    assert!(
        transcript
            .iter()
            .any(|request| request.ends_with("/version"))
    );
    assert!(
        transcript
            .iter()
            .all(|request| !request.contains("/containers/json"))
    );
    assert!(
        transcript.iter().all(|request| request.starts_with("GET ")),
        "bind failure performed non-read traffic: {transcript:?}"
    );
}

#[tokio::test]
async fn native_binary_runs_one_private_docker_cycle_and_shuts_down() {
    let docker = FakeDocker::start(FixtureMode::NoWorkload).await;
    let temporary = tempfile::tempdir().expect("temporary state");
    let state = temporary.path().join("guerite.json");
    let mut child = spawn_binary(&docker, &state, true);

    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        if let Some(status) = child.try_wait().expect("child status") {
            break status;
        }
        assert!(Instant::now() < deadline, "native run-once did not finish");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let output = child.wait_with_output().await.expect("child output");
    assert!(
        status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !state.exists(),
        "no-workload shutdown must not create an initially absent empty health file"
    );
    assert!(temporary.path().join("guerite_known.json").is_file());
    assert!(temporary.path().join("guerite_upgrade.json").is_file());
    assert!(
        !temporary.path().join("guerite_expected.json").exists(),
        "unlabeled discovery must not create an empty expected sidecar"
    );
    let transcript = docker.transcript.lock().expect("transcript").clone();
    assert!(transcript.iter().any(|entry| entry.ends_with("/version")));
    assert_eq!(
        expected_list_count(&transcript),
        1,
        "run-once must perform one expected-label discovery read"
    );
    assert!(
        transcript
            .iter()
            .filter(|entry| entry.contains("/containers/json"))
            .count()
            >= 4,
        "discovery/recovery transcript was empty or incomplete: {transcript:?}"
    );
    assert!(
        transcript
            .iter()
            .filter(|entry| entry.contains("fixture-old-12345678/json"))
            .count()
            >= 4,
        "container was not inspected through production/recovery: {transcript:?}"
    );
    assert!(
        transcript.iter().all(|entry| {
            !entry.contains("/restart")
                && !entry.contains("/start")
                && !entry.contains("/kill")
                && !entry.contains("/delete")
        }),
        "unsupported mutation occurred: {transcript:?}"
    );
}

#[tokio::test]
async fn malformed_upgrade_evidence_aborts_without_rewrite_or_scan() {
    let docker = FakeDocker::start(FixtureMode::NoWorkload).await;
    let temporary = tempfile::tempdir().expect("temporary state");
    let state = temporary.path().join("guerite.json");
    let upgrades = temporary.path().join("guerite_upgrade.json");
    let evidence = br#"{"broken": no-json"#;
    std::fs::write(&upgrades, evidence).expect("malformed upgrade evidence");

    let output = spawn_binary(&docker, &state, true)
        .wait_with_output()
        .await
        .expect("candidate output");
    assert!(!output.status.success(), "malformed evidence was accepted");
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("unreadable or malformed authoritative state")
    );
    assert_eq!(
        std::fs::read(upgrades).expect("preserved evidence"),
        evidence
    );
    let transcript = docker.transcript.lock().expect("transcript").clone();
    assert!(
        transcript
            .iter()
            .all(|entry| !entry.contains("/containers/json"))
    );
}

#[tokio::test]
async fn malformed_expected_sidecar_is_preserved_and_does_not_stop_ordinary_restart() {
    let docker = FakeDocker::start(FixtureMode::ScheduledRestart).await;
    let temporary = tempfile::tempdir().expect("temporary state");
    let state = temporary.path().join("guerite.json");
    let sidecar = temporary.path().join("guerite_expected.json");
    let evidence = br#"{"broken": no-json"#;
    std::fs::write(&sidecar, evidence).expect("malformed expected evidence");

    let output = spawn_binary(&docker, &state, true)
        .wait_with_output()
        .await
        .expect("run-once output");
    assert!(output.status.success(), "{:?}", output.status);
    let log = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(log.contains("expected-container monitoring disabled"));
    assert_eq!(std::fs::read(sidecar).expect("preserved sidecar"), evidence);
    let transcript = docker.transcript.lock().expect("transcript").clone();
    assert_eq!(
        transcript
            .iter()
            .filter(|entry| entry.contains("fixture-old-12345678/restart"))
            .count(),
        1
    );
    assert_eq!(expected_list_count(&transcript), 0);
}

#[tokio::test]
async fn native_binary_executes_scheduled_restart_against_private_docker() {
    let docker = FakeDocker::start(FixtureMode::ScheduledRestart).await;
    let temporary = tempfile::tempdir().expect("temporary state");
    let state = temporary.path().join("guerite.json");
    let output = spawn_binary(&docker, &state, true)
        .wait_with_output()
        .await
        .expect("run-once output");
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let transcript = docker.transcript.lock().expect("transcript").clone();
    assert_eq!(
        transcript
            .iter()
            .filter(|entry| entry.contains("fixture-old-12345678/restart"))
            .count(),
        1,
        "scheduled restart transcript: {transcript:?}"
    );
}

#[tokio::test]
async fn native_binary_handles_sigterm_without_child_process_or_extra_health_file() {
    let docker = FakeDocker::start(FixtureMode::NoWorkload).await;
    let temporary = tempfile::tempdir().expect("temporary state");
    let state = temporary.path().join("guerite.json");
    let mut child = spawn_binary(&docker, &state, false);
    let pid = child.id().expect("child PID");
    let deadline = Instant::now() + Duration::from_secs(10);
    while docker.transcript.lock().expect("transcript").len() < 8 {
        assert!(
            Instant::now() < deadline,
            "native service did not complete startup"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let children = std::fs::read_to_string(format!("/proc/{pid}/task/{pid}/children"))
        .expect("Linux child-process table");
    assert!(
        children.trim().is_empty(),
        "native runtime spawned children: {children:?}"
    );
    assert!(
        std::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("send SIGTERM")
            .success()
    );
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("shutdown deadline")
        .expect("wait for process");
    assert!(status.success(), "SIGTERM exit: {status}");
    assert!(
        !state.exists(),
        "empty initially absent health file was retained"
    );
    assert!(temporary.path().join("guerite_known.json").is_file());
}
