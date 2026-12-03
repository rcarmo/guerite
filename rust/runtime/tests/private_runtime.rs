use std::convert::Infallible;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use guerite_native::Settings;
use guerite_runtime::{ReadOnlyDockerScanner, RealDockerConnector, Runtime, ScanReport, Scanner};
use guerite_runtime::{ScanRequest, connect_with_retry};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

struct FakeDocker {
    endpoint: String,
    requests: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl FakeDocker {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let task_requests = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let request_log = Arc::clone(&task_requests);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |request: Request<Incoming>| {
                        handle_docker(request, Arc::clone(&request_log))
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        });
        Self {
            endpoint,
            requests,
            task,
        }
    }
}

impl Drop for FakeDocker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone)]
struct ReconnectState {
    requests: Arc<Mutex<Vec<String>>>,
    event_requests: Arc<AtomicUsize>,
    changed: Arc<Notify>,
}

struct ReconnectDocker {
    endpoint: String,
    state: ReconnectState,
    task: JoinHandle<()>,
}

impl ReconnectDocker {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let state = ReconnectState {
            requests: Arc::new(Mutex::new(Vec::new())),
            event_requests: Arc::new(AtomicUsize::new(0)),
            changed: Arc::new(Notify::new()),
        };
        let task_state = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let connection_state = task_state.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |request: Request<Incoming>| {
                        handle_reconnect(request, connection_state.clone())
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        });
        Self {
            endpoint,
            state,
            task,
        }
    }

    async fn wait_for_event_requests(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(7), async {
            loop {
                let observed = self.state.changed.notified();
                if self.state.event_requests.load(Ordering::Acquire) >= count {
                    return;
                }
                observed.await;
            }
        })
        .await
        .expect("event stream reconnect");
    }
}

impl Drop for ReconnectDocker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_reconnect(
    request: Request<Incoming>,
    state: ReconnectState,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = request.uri().path().to_owned();
    state.requests.lock().unwrap().push(path.clone());
    let (status, body) = if path == "/version" {
        (
            StatusCode::OK,
            serde_json::json!({
                "Version": "27.0.0-test",
                "ApiVersion": "1.47",
                "MinAPIVersion": "1.24",
                "Os": "linux",
                "Arch": "amd64"
            })
            .to_string(),
        )
    } else if path.contains("/events") {
        let ordinal = state.event_requests.fetch_add(1, Ordering::AcqRel) + 1;
        state.changed.notify_waiters();
        let event = r#"{"Type":"container","Action":"start","id":"abc123","Actor":{"ID":"abc123","Attributes":{"name":"api","guerite.update":"*/5 * * * *"}}}"#;
        (
            StatusCode::OK,
            if ordinal == 1 {
                String::new()
            } else {
                format!("{event}\n{event}\n")
            },
        )
    } else {
        (StatusCode::NOT_FOUND, "{}".to_owned())
    };
    Ok(Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body)))
        .unwrap())
}

async fn handle_docker(
    request: Request<Incoming>,
    requests: Arc<Mutex<Vec<String>>>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = request.uri().path().to_owned();
    requests.lock().unwrap().push(path.clone());
    let body = if path == "/version" {
        serde_json::json!({
            "Version": "27.0.0-test",
            "ApiVersion": "1.47",
            "MinAPIVersion": "1.24",
            "Os": "linux",
            "Arch": "amd64"
        })
    } else if path.contains("/events") {
        serde_json::json!({
            "Type": "container",
            "Action": "start",
            "id": "abc123",
            "Actor": {"ID": "abc123", "Attributes": {"name": "api", "guerite.update": "*/5 * * * *"}}
        })
    } else if path.contains("/containers/json") {
        serde_json::json!([{
            "Id": "abc123",
            "Image": "example/app:latest",
            "ImageID": "sha256:old",
            "Names": ["/api"],
            "State": "running",
            "Status": "Up",
            "Labels": {
                "guerite.update": "*/5 * * * *",
                "guerite.scope": "production"
            }
        }])
    } else {
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::from("{}")))
            .unwrap());
    };
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap())
}

#[derive(Clone)]
struct NeverSleeper;
#[async_trait::async_trait]
impl guerite_runtime::Sleeper for NeverSleeper {
    async fn sleep(&self, _duration: Duration) {
        unreachable!("successful private Docker fixture must not retry")
    }
}

#[tokio::test]
async fn real_connector_and_read_only_scanner_use_private_docker_only() {
    let docker = FakeDocker::start().await;
    let settings = Settings {
        docker_host: docker.endpoint.clone(),
        scope: Some("production".into()),
        ..Settings::default()
    };
    let client = connect_with_retry(&settings, &RealDockerConnector, &NeverSleeper)
        .await
        .unwrap();
    let scanner = ReadOnlyDockerScanner::new(client, settings);
    let report = scanner
        .scan(ScanRequest {
            reason: guerite_runtime::TriggerReason::Startup,
            clock: guerite_schedule::Clock::new(1_735_732_800, "UTC"),
            cancellation: tokio_util::sync::CancellationToken::new(),
            mutation_journaled: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
        .await
        .unwrap();

    assert_eq!(report.entries.len(), 1);
    assert_eq!(report.entries[0].name, "api");
    assert_eq!(report.metrics.scans_total, 1);
    assert_eq!(report.metrics.containers_scanned, 1);
    let requests = docker.requests.lock().unwrap();
    assert_eq!(
        requests.iter().filter(|path| *path == "/version").count(),
        1
    );
    assert!(requests.iter().all(|path| {
        !path.contains("/restart") && !path.contains("/start") && !path.contains("/kill")
    }));
}

#[derive(Clone, Default)]
struct HttpScanner;

#[async_trait::async_trait]
impl Scanner for HttpScanner {
    async fn scan(
        &self,
        _request: ScanRequest,
    ) -> Result<ScanReport, guerite_runtime::RuntimeError> {
        Ok(ScanReport::default())
    }
}

fn http_request(address: std::net::SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = Vec::new();
    let mut buffer = [0_u8; 4096];
    loop {
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => response.extend_from_slice(&buffer[..read]),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) => panic!("read HTTP response: {error}"),
        }
    }
    String::from_utf8(response).unwrap()
}

#[tokio::test]
async fn docker_event_supervision_coalesces_private_event() {
    use guerite_runtime::{RuntimeTriggers, spawn_event_listener};
    use tokio_util::sync::CancellationToken;

    let docker = FakeDocker::start().await;
    let settings = Settings {
        docker_host: docker.endpoint.clone(),
        ..Settings::default()
    };
    let client = connect_with_retry(&settings, &RealDockerConnector, &NeverSleeper)
        .await
        .unwrap();
    let triggers = RuntimeTriggers::new();
    let cancellation = CancellationToken::new();
    let task = spawn_event_listener(client, settings, triggers.clone(), cancellation.clone());
    tokio::time::timeout(Duration::from_secs(2), triggers.docker_sink().wait())
        .await
        .unwrap();
    cancellation.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn event_stream_eof_reconnects_and_coalesces_exactly_one_wake() {
    use guerite_runtime::{
        EventGate, EventObservation, RuntimeTriggers, spawn_event_listener_with_gate,
    };
    use tokio_util::sync::CancellationToken;

    #[derive(Debug)]
    struct CountingGate {
        allowed: Arc<AtomicUsize>,
        complete: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl EventGate for CountingGate {
        async fn allows(&self, _observation: &EventObservation) -> bool {
            if self.allowed.fetch_add(1, Ordering::AcqRel) + 1 == 2 {
                self.complete.notify_waiters();
            }
            true
        }
    }

    let docker = ReconnectDocker::start().await;
    let settings = Settings {
        docker_host: docker.endpoint.clone(),
        ..Settings::default()
    };
    let client = connect_with_retry(&settings, &RealDockerConnector, &NeverSleeper)
        .await
        .unwrap();
    let allowed = Arc::new(AtomicUsize::new(0));
    let complete = Arc::new(Notify::new());
    let triggers = RuntimeTriggers::new();
    let cancellation = CancellationToken::new();
    let task = spawn_event_listener_with_gate(
        client,
        settings,
        triggers.clone(),
        cancellation.clone(),
        Arc::new(CountingGate {
            allowed: allowed.clone(),
            complete: complete.clone(),
        }),
    );

    docker.wait_for_event_requests(1).await;
    docker.wait_for_event_requests(2).await;
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let completed = complete.notified();
            if allowed.load(Ordering::Acquire) == 2 {
                break;
            }
            completed.await;
        }
    })
    .await
    .expect("both events reached the gate");
    tokio::time::timeout(Duration::from_secs(1), triggers.docker_sink().wait())
        .await
        .expect("one coalesced wake");

    assert_eq!(docker.state.event_requests.load(Ordering::Acquire), 2);
    assert_eq!(allowed.load(Ordering::Acquire), 2);
    assert!(!triggers.docker_sink().is_pending());
    {
        let requests = docker.state.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|path| path.contains("/events"))
                .count(),
            2
        );
    }

    cancellation.cancel();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("bounded event listener cancellation")
        .expect("event listener task");
}

#[tokio::test]
async fn docker_event_gate_can_reject_by_base_name() {
    use guerite_runtime::{
        EventGate, EventObservation, RuntimeTriggers, spawn_event_listener_with_gate,
    };
    use tokio_util::sync::CancellationToken;

    #[derive(Debug)]
    struct RejectApi;
    #[async_trait::async_trait]
    impl EventGate for RejectApi {
        async fn allows(&self, observation: &EventObservation) -> bool {
            observation.base_name != "api"
        }
    }

    let docker = FakeDocker::start().await;
    let settings = Settings {
        docker_host: docker.endpoint.clone(),
        ..Settings::default()
    };
    let client = connect_with_retry(&settings, &RealDockerConnector, &NeverSleeper)
        .await
        .unwrap();
    let triggers = RuntimeTriggers::new();
    let cancellation = CancellationToken::new();
    let task = spawn_event_listener_with_gate(
        client,
        settings,
        triggers.clone(),
        cancellation.clone(),
        std::sync::Arc::new(RejectApi),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!triggers.docker_sink().is_pending());
    cancellation.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn http_update_coalesces_and_cancels_runtime() {
    let settings = Settings {
        http_api_enabled: true,
        http_api_host: "127.0.0.1".into(),
        http_api_port: 0,
        http_api_token: Some("public-fixture".into()),
        http_api_metrics: true,
        run_once: true,
        ..Settings::default()
    };
    let mut runtime = Runtime::new(settings, HttpScanner).await.unwrap();
    let address = runtime.http_local_addr().unwrap();
    let response = tokio::task::spawn_blocking(move || {
        http_request(
            address,
            "POST /v1/update HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer public-fixture\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
    })
    .await
    .unwrap();
    assert!(
        response.starts_with("HTTP/1.1 202"),
        "unexpected response: {response:?}"
    );

    let triggers = runtime.triggers();
    assert!(triggers.http_sink().is_pending());
    runtime.run().await.unwrap();
    runtime.shutdown().await.unwrap();
}
