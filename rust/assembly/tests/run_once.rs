use std::convert::Infallible;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::task::JoinHandle;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug)]
enum FixtureMode {
    NoWorkload,
    ScheduledRestart,
}

#[derive(Debug)]
struct FakeDocker {
    endpoint: String,
    transcript: Arc<Mutex<Vec<String>>>,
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
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept");
                let requests = requests.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |request| {
                        let requests = requests.clone();
                        async move { Ok::<_, Infallible>(handle(&request, &requests, mode)) }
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
            task,
        }
    }
}

impl Drop for FakeDocker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn handle(
    request: &Request<Incoming>,
    transcript: &Arc<Mutex<Vec<String>>>,
    mode: FixtureMode,
) -> Response<Full<Bytes>> {
    let path = request.uri().path().to_owned();
    transcript
        .lock()
        .expect("transcript")
        .push(format!("{} {path}", request.method()));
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
        serde_json::json!([{
            "Id": "fixture-old-12345678",
            "Image": "example/app:1",
            "ImageID": "sha256:fixture",
            "Names": ["/fixture"],
            "State": "running",
            "Status": "Up",
            "Labels": {label: expression}
        }])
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
    } else if path.ends_with("/images/sha256:fixture/json") {
        serde_json::json!({"Id": "sha256:fixture", "RepoTags": ["example/app:1"]})
    } else if path.contains("/restart") {
        serde_json::json!({})
    } else if path.contains("/events") {
        serde_json::json!({"Type":"container","Action":"start","id":"fixture-old-12345678","Actor":{"ID":"fixture-old-12345678","Attributes":{}}})
    } else {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from_static(b"{}")))
            .expect("response");
    };
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("response")
}

fn spawn_binary(
    docker: &FakeDocker,
    state: &std::path::Path,
    run_once: bool,
) -> tokio::process::Child {
    Command::new(env!("CARGO_BIN_EXE_guerite"))
        .env_clear()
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

#[tokio::test]
async fn cli_help_check_and_unknown_arguments_do_not_connect() {
    let binary = env!("CARGO_BIN_EXE_guerite");
    let help = Command::new(binary)
        .env_clear()
        .arg("--help")
        .output()
        .await
        .expect("--help");
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("--check"));

    let check = Command::new(binary)
        .env_clear()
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

    let unknown = Command::new(binary)
        .env_clear()
        .arg("--definitely-unknown")
        .output()
        .await
        .expect("unknown argument");
    assert_eq!(unknown.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&unknown.stderr).contains("unexpected argument"));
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
    let transcript = docker.transcript.lock().expect("transcript").clone();
    assert!(transcript.iter().any(|entry| entry.ends_with("/version")));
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
