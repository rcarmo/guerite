use std::collections::BTreeMap;
use std::convert::Infallible;
use std::io::BufReader;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use guerite_docker::{
    ApiVersion, Client, ClientOptions, DockerError, ErrorKind, EventOptions, ListOptions,
    MutationEngine, RawRequest, ReadEngine, TlsOptions,
};

type BoxBody = UnsyncBoxBody<Bytes, Infallible>;
type RequestLog = Arc<Mutex<Vec<String>>>;

#[derive(Clone, Debug)]
struct EngineState {
    requests: RequestLog,
    api_version: &'static str,
    list_delay: Duration,
    minimum_api_version: &'static str,
    initial_events: Vec<Value>,
    event_body_drops: Arc<AtomicUsize>,
    mutation_delay: Duration,
    non_json_error: bool,
    pull_frames: Option<Vec<Bytes>>,
    not_modified: Vec<&'static str>,
}

impl Default for EngineState {
    fn default() -> Self {
        Self {
            requests: Arc::new(Mutex::new(Vec::new())),
            api_version: "1.47",
            list_delay: Duration::ZERO,
            minimum_api_version: "1.24",
            initial_events: Vec::new(),
            event_body_drops: Arc::new(AtomicUsize::new(0)),
            mutation_delay: Duration::ZERO,
            non_json_error: false,
            pull_frames: None,
            not_modified: Vec::new(),
        }
    }
}

struct FakeServer {
    endpoint: String,
    state: EngineState,
    task: JoinHandle<()>,
}

impl FakeServer {
    async fn tcp(state: EngineState) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind TCP");
        let address = listener.local_addr().expect("local TCP address");
        let task_state = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept TCP");
                let connection_state = task_state.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    serve(io, connection_state).await;
                });
            }
        });
        Self {
            endpoint: format!("http://{address}"),
            state,
            task,
        }
    }

    #[cfg(unix)]
    fn unix(state: EngineState, path: &Path) -> Self {
        if path.exists() {
            std::fs::remove_file(path).expect("remove stale socket");
        }
        let listener = UnixListener::bind(path).expect("bind Unix socket");
        let task_state = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept Unix socket");
                let connection_state = task_state.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    serve(io, connection_state).await;
                });
            }
        });
        Self {
            endpoint: format!("unix://{}", path.display()),
            state,
            task,
        }
    }

    async fn tls(state: EngineState) -> Self {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let fixture = fixture_directory();
        let server_config = tls_server_config(
            &fixture.join("server.pem"),
            &fixture.join("server-key.pem"),
            &fixture.join("ca.pem"),
        );
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind TLS");
        let address = listener.local_addr().expect("local TLS address");
        let task_state = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept TLS TCP");
                let connection_acceptor = acceptor.clone();
                let connection_state = task_state.clone();
                tokio::spawn(async move {
                    let tls_stream = connection_acceptor
                        .accept(stream)
                        .await
                        .expect("accept TLS handshake");
                    let io = TokioIo::new(tls_stream);
                    serve(io, connection_state).await;
                });
            }
        });
        Self {
            endpoint: format!("tcp://{address}"),
            state,
            task,
        }
    }

    fn options(&self) -> ClientOptions {
        ClientOptions {
            host: self.endpoint.clone(),
            timeout: Duration::from_secs(2),
            ..ClientOptions::default()
        }
    }

    fn requests(&self) -> Vec<String> {
        self.state.requests.lock().expect("request log").clone()
    }
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve<T>(io: T, state: EngineState)
where
    T: hyper::rt::Read + hyper::rt::Write + Unpin + 'static,
{
    let service = service_fn(move |request| handle(request, state.clone()));
    if let Err(error) = hyper::server::conn::http1::Builder::new()
        .serve_connection(io, service)
        .await
    {
        assert!(
            error.is_incomplete_message() || error.is_closed(),
            "fake Engine protocol failure: {error}"
        );
    }
}

#[allow(clippy::too_many_lines)]
async fn handle(
    request: Request<hyper::body::Incoming>,
    state: EngineState,
) -> Result<Response<BoxBody>, Infallible> {
    let request_uri = request.uri().to_string();
    state
        .requests
        .lock()
        .expect("request log")
        .push(request_uri.clone());
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    if path == "/version" {
        return Ok(json_response(
            StatusCode::OK,
            json!({
                "Version": "27.0.0-test",
                "ApiVersion": state.api_version,
                "MinAPIVersion": state.minimum_api_version,
                "Os": "linux",
                "Arch": "amd64"
            }),
        ));
    }

    let path = strip_api_version(&path).to_owned();
    if state.not_modified.contains(&path.as_str()) {
        return Ok(json_response(StatusCode::NOT_MODIFIED, Value::Null));
    }
    if method != Method::GET {
        return Ok(mutation_response(method, &path, request, &state).await);
    }
    let response = match path.as_str() {
        "/volumes" => json_response(StatusCode::OK, json!({"Volumes": [], "Warnings": []})),
        "/guerite/test/oversize" => {
            let chunk = Bytes::from(vec![b' '; 64 * 1024]);
            let stream = futures_util::stream::iter(
                (0..513).map(move |_| Ok::<_, Infallible>(Frame::data(chunk.clone()))),
            );
            Response::new(StreamBody::new(stream).boxed_unsync())
        }
        "/containers/json" => {
            tokio::time::sleep(state.list_delay).await;
            let running = json!({
                "Id": "container-123",
                "Image": "example/app:latest",
                "ImageID": "sha256:image-123",
                "Names": ["/app"],
                "State": "running",
                "Status": "Up 5 minutes",
                "Labels": {"guerite.update": "*"}
            });
            let mut containers = vec![running];
            if query_value(&request_uri, "all").as_deref() == Some("true") {
                containers.push(json!({
                    "Id": "stopped-123",
                    "Image": "example/worker:latest",
                    "ImageID": "sha256:worker-123",
                    "Names": ["/worker"],
                    "State": "exited",
                    "Status": "Exited (0) 2 minutes ago",
                    "Labels": {"guerite.expected": "true"}
                }));
            }
            json_response(StatusCode::OK, Value::Array(containers))
        }
        "/containers/container-123/json" => json_response(
            StatusCode::OK,
            json!({
                "Id": "container-123",
                "Name": "/app",
                "Image": "sha256:image-123",
                "Config": {
                    "Image": "example/app:latest",
                    "Labels": {"guerite.update": "*"}
                },
                "HostConfig": {"NetworkMode": "bridge"},
                "State": {"Status": "running"},
                "FutureEngineField": {"Opaque": true}
            }),
        ),
        "/containers/missing/json" if state.non_json_error => Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header("content-type", "text/plain")
            .body(
                Full::new(Bytes::from_static(b"daemon detail unavailable"))
                    .map_err(|error| match error {})
                    .boxed_unsync(),
            )
            .expect("plain Engine error response"),
        "/containers/missing/json" => json_response(
            StatusCode::NOT_FOUND,
            json!({"message": "No such container: missing"}),
        ),
        "/images/json" => json_response(
            StatusCode::OK,
            json!([{
                "Id": "sha256:image-123",
                "ParentId": "",
                "RepoTags": ["example/app:latest"],
                "RepoDigests": [],
                "Created": 0,
                "Size": 12345,
                "SharedSize": -1,
                "Labels": {},
                "Containers": 1
            }]),
        ),
        "/images/example%2Fapp%3Alatest/json" | "/images/example/app:latest/json" => json_response(
            StatusCode::OK,
            json!({
                "Id": "sha256:image-123",
                "RepoTags": ["example/app:latest"],
                "Config": {"Labels": {}}
            }),
        ),
        "/events" => event_response(&state.initial_events, Arc::clone(&state.event_body_drops)),
        _ => json_response(
            StatusCode::NOT_FOUND,
            json!({"message": "unknown fixture path", "path": path}),
        ),
    };
    Ok(response)
}

async fn mutation_response(
    method: Method,
    path: &str,
    request: Request<hyper::body::Incoming>,
    state: &EngineState,
) -> Response<BoxBody> {
    if !state.mutation_delay.is_zero() {
        tokio::time::sleep(state.mutation_delay).await;
    }
    let body = request
        .into_body()
        .collect()
        .await
        .expect("collect mutation body")
        .to_bytes();
    match (method, path) {
        (Method::POST, "/containers/create") => {
            let _: Value = if body.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&body).expect("container create JSON")
            };
            json_response(
                StatusCode::CREATED,
                json!({"Id": "created-id", "Warnings": []}),
            )
        }
        (Method::DELETE, "/containers/container-123")
        | (Method::POST, "/containers/stopped-123/start") => {
            json_response(StatusCode::NO_CONTENT, Value::Null)
        }
        (Method::POST, "/images/create") if state.pull_frames.is_some() => {
            let frames = state
                .pull_frames
                .clone()
                .unwrap_or_default()
                .into_iter()
                .map(|bytes| Ok::<_, Infallible>(Frame::data(bytes)));
            Response::new(StreamBody::new(futures_util::stream::iter(frames)).boxed_unsync())
        }
        (Method::POST, "/images/create") => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .body(
                Full::new(Bytes::from_static(
                    b"{\"status\":\"Pulling\"}\n{\"status\":\"Done\"}\n",
                ))
                .map_err(|error| match error {})
                .boxed_unsync(),
            )
            .expect("image pull response"),
        (Method::POST, "/images/prune") => json_response(
            StatusCode::OK,
            json!({"SpaceReclaimed": 42, "ImagesDeleted": []}),
        ),
        (Method::POST, "/custom") => json_response(StatusCode::OK, json!({"accepted": true})),
        _ => json_response(
            StatusCode::NOT_FOUND,
            json!({"message": "unknown fixture mutation", "path": path}),
        ),
    }
}

struct StreamDropGuard(Arc<AtomicUsize>);

impl Drop for StreamDropGuard {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn event_response(initial_events: &[Value], drops: Arc<AtomicUsize>) -> Response<BoxBody> {
    let (sender, receiver) = mpsc::channel(8);
    for event in initial_events {
        let mut encoded = serde_json::to_vec(event).expect("serialize event");
        encoded.push(b'\n');
        sender
            .try_send(Ok(Frame::data(Bytes::from(encoded))))
            .expect("fixture event capacity");
    }
    let guard = StreamDropGuard(drops);
    let frames = futures_util::stream::unfold(
        (receiver, sender, guard),
        |(mut receiver, sender, guard)| async move {
            let frame = receiver.recv().await?;
            Some((frame, (receiver, sender, guard)))
        },
    );
    let body = StreamBody::new(frames);
    let body = body.boxed_unsync();
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(body)
        .expect("event response")
}

#[allow(clippy::needless_pass_by_value)]
fn json_response(status: StatusCode, value: Value) -> Response<BoxBody> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(
            Full::new(Bytes::from(
                serde_json::to_vec(&value).expect("serialize fixture"),
            ))
            .map_err(|error| match error {})
            .boxed_unsync(),
        )
        .expect("JSON response")
}

fn strip_api_version(path: &str) -> &str {
    let Some(rest) = path.strip_prefix("/v") else {
        return path;
    };
    rest.find('/').map_or(path, |separator| &rest[separator..])
}

fn fixture_directory() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn private_temp_directory(label: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "guerite-docker-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).expect("create private TLS directory");
    path
}

async fn premature_response_server(status: StatusCode) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local address");
    let task = tokio::spawn(async move {
        let (mut stream, _) = tokio::time::timeout(Duration::from_secs(1), listener.accept())
            .await
            .expect("bounded accept")
            .expect("accept premature client");
        let mut request = vec![0_u8; 4096];
        let mut read = 0;
        tokio::time::timeout(Duration::from_secs(1), async {
            while !request[..read].windows(4).any(|value| value == b"\r\n\r\n") {
                let count = stream
                    .read(&mut request[read..])
                    .await
                    .expect("read request");
                if count == 0 {
                    break;
                }
                read += count;
            }
        })
        .await
        .expect("bounded request read");
        let reason = status.canonical_reason().unwrap_or("Error");
        let response = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{{}}",
            status.as_u16(),
            reason
        );
        stream
            .write_all(response.as_bytes())
            .await
            .expect("write response");
        stream.shutdown().await.expect("close response stream");
    });
    (format!("http://{address}"), task)
}

fn tls_server_config(server: &Path, key: &Path, ca: &Path) -> ServerConfig {
    let mut certificates = BufReader::new(std::fs::File::open(server).expect("server certificate"));
    let server_certificates: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut certificates)
            .collect::<Result<_, _>>()
            .expect("parse server certificate");
    let mut keys = BufReader::new(std::fs::File::open(key).expect("server key"));
    let server_key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut keys)
        .expect("parse server key")
        .expect("server key present");

    let mut roots = RootCertStore::empty();
    let mut ca_reader = BufReader::new(std::fs::File::open(ca).expect("client CA"));
    let (accepted, rejected) = roots.add_parsable_certificates(
        rustls_pemfile::certs(&mut ca_reader).map(|item| item.expect("parse CA")),
    );
    assert!(accepted > 0 && rejected == 0, "at least one CA certificate");
    let client_verifier = WebPkiClientVerifier::builder(Arc::new(roots))
        .build()
        .expect("client certificate verifier");

    ServerConfig::builder()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(server_certificates, server_key)
        .expect("TLS server configuration")
}

fn query_value(uri: &str, key: &str) -> Option<String> {
    let url = format!("http://fixture{uri}");
    url::Url::parse(&url)
        .expect("parse fixture URI")
        .query_pairs()
        .find_map(|(candidate, value)| (candidate == key).then(|| value.into_owned()))
}

#[test]
fn environment_mapping_is_allowlisted_and_tls_never_downgrades() {
    let options = ClientOptions::from_environment_map([
        ("DOCKER_HOST", "tcp://127.0.0.1:2376"),
        ("DOCKER_CERT_PATH", "/private/test-certs"),
        ("HTTP_PROXY", "http://must-not-leak.test"),
    ])
    .expect("valid Docker TLS mapping");
    assert_eq!(options.tls, Some(TlsOptions::new("/private/test-certs")));
    assert_eq!(options.host, "tcp://127.0.0.1:2376");

    let conflict = ClientOptions::from_environment_map([
        ("DOCKER_HOST", "http://127.0.0.1:2375"),
        ("DOCKER_TLS_VERIFY", "1"),
        ("DOCKER_CERT_PATH", "/private/test-certs"),
    ])
    .expect_err("explicit HTTP plus TLS must fail");
    assert_eq!(conflict.kind(), ErrorKind::InvalidConfiguration);

    let downgrade =
        ClientOptions::from_environment_map([("DOCKER_HOST", "https://127.0.0.1:2376")])
            .expect_err("HTTPS without certificates must fail closed");
    assert_eq!(downgrade.kind(), ErrorKind::InvalidConfiguration);
}

#[tokio::test]
async fn invalid_tls_material_is_rejected_before_any_connection() {
    let fixture = fixture_directory();
    for (label, bad_file, bad_bytes) in [
        ("empty-ca", "ca.pem", Vec::new()),
        (
            "unparseable-ca",
            "ca.pem",
            b"-----BEGIN CERTIFICATE-----\n!!!not-base64!!!\n-----END CERTIFICATE-----\n".to_vec(),
        ),
        ("empty-key", "key.pem", Vec::new()),
    ] {
        let directory = private_temp_directory(label);
        std::fs::copy(fixture.join("ca.pem"), directory.join("ca.pem")).unwrap();
        std::fs::copy(fixture.join("cert.pem"), directory.join("cert.pem")).unwrap();
        std::fs::copy(fixture.join("key.pem"), directory.join("key.pem")).unwrap();
        std::fs::File::create(directory.join(bad_file))
            .unwrap()
            .write_all(&bad_bytes)
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = ClientOptions {
            host: format!("https://{}", listener.local_addr().unwrap()),
            timeout: Duration::from_millis(100),
            tls: Some(TlsOptions::new(&directory)),
            ..ClientOptions::default()
        };
        let error = tokio::time::timeout(Duration::from_secs(1), Client::connect(options))
            .await
            .expect("bounded TLS validation")
            .expect_err(label);
        assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{label}");
        if label == "unparseable-ca" {
            assert!(
                std::error::Error::source(&error).is_some(),
                "malformed PEM must exercise parser error, not zero-roots fallback"
            );
        } else {
            assert!(
                std::error::Error::source(&error).is_none(),
                "{label} should exercise the missing/empty material branch"
            );
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err(),
            "{label} attempted a connection before rejecting TLS material"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[tokio::test]
async fn premature_success_and_error_bodies_are_transport_failures() {
    for status in [StatusCode::OK, StatusCode::INTERNAL_SERVER_ERROR] {
        let (endpoint, task) = premature_response_server(status).await;
        let error = tokio::time::timeout(
            Duration::from_secs(1),
            Client::connect(ClientOptions {
                host: endpoint,
                timeout: Duration::from_millis(500),
                ..ClientOptions::default()
            }),
        )
        .await
        .expect("bounded premature-body collection")
        .expect_err("incomplete body must fail");
        assert_eq!(error.kind(), ErrorKind::Transport, "status {status}");
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("bounded fixture cleanup")
            .expect("fixture task");
    }
}

#[tokio::test]
async fn tcp_reads_are_typed_filtered_and_negotiated() {
    let fake = FakeServer::tcp(EngineState::default()).await;
    let client = Client::connect(fake.options())
        .await
        .expect("connect fake TCP");
    assert_eq!(client.api_version().to_string(), "1.47");

    let containers = client
        .list_containers(ListOptions::running().with_label("guerite.update"))
        .await
        .expect("list containers");
    assert_eq!(containers[0].id, "container-123");
    assert_eq!(containers[0].labels["guerite.update"], "*");

    let inspection = client
        .inspect_container("container-123")
        .await
        .expect("inspect container");
    assert_eq!(inspection.name(), Some("/app"));
    assert_eq!(inspection.image_reference(), Some("example/app:latest"));
    assert_eq!(
        inspection.document().value()["FutureEngineField"]["Opaque"],
        true
    );

    let images = client
        .list_images(ListOptions::all().with_filter("reference", vec!["example/app".into()]))
        .await
        .expect("list images");
    assert_eq!(images[0].repo_tags, ["example/app:latest"]);
    let image = client
        .inspect_image("example/app:latest")
        .await
        .expect("inspect image");
    assert_eq!(image.id(), Some("sha256:image-123"));

    let requests = fake.requests();
    assert_eq!(requests.first().map(String::as_str), Some("/version"));
    let list_request = requests
        .iter()
        .find(|request| request.contains("/containers/json"))
        .expect("container list request");
    assert!(list_request.starts_with("/v1.47/containers/json"));
    let filters = query_value(list_request, "filters").expect("filters query");
    let parsed: Value = serde_json::from_str(&filters).expect("JSON filters");
    assert_eq!(parsed, json!({"label": ["guerite.update"]}));
}

#[tokio::test]
async fn all_container_listing_preserves_stopped_expected_targets() {
    let fake = FakeServer::tcp(EngineState::default()).await;
    let client = Client::connect(fake.options()).await.expect("connect");

    let containers = tokio::time::timeout(
        Duration::from_secs(1),
        client.list_containers(ListOptions::all()),
    )
    .await
    .expect("bounded all-container list")
    .expect("list stopped and running containers");

    assert_eq!(containers.len(), 2);
    assert_eq!(containers[0].state, "running");
    assert_eq!(containers[1].id, "stopped-123");
    assert_eq!(containers[1].state, "exited");
    assert_eq!(containers[1].labels["guerite.expected"], "true");
    assert!(fake.requests().iter().any(|uri| {
        uri.contains("/containers/json") && query_value(uri, "all").as_deref() == Some("true")
    }));
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_uses_the_explicit_private_path() {
    let socket = std::env::temp_dir().join(format!("guerite-docker-{}.sock", std::process::id()));
    let fake = FakeServer::unix(EngineState::default(), &socket);
    let client = Client::connect(fake.options())
        .await
        .expect("connect fake Unix socket");
    assert_eq!(
        client
            .list_containers(ListOptions::running())
            .await
            .expect("list")
            .len(),
        1
    );
    assert!(fake.requests().contains(&"/version".to_string()));
    drop(fake);
    let _ = std::fs::remove_file(socket);
}

#[tokio::test]
async fn tls_transport_verifies_ca_hostname_and_client_certificate() {
    let fake = FakeServer::tls(EngineState::default()).await;
    let mut options = fake.options();
    options.tls = Some(TlsOptions::new(fixture_directory()));
    let client = Client::connect(options)
        .await
        .expect("connect fake mutual TLS");
    client
        .list_images(ListOptions::running())
        .await
        .expect("TLS image list");
    assert!(
        fake.requests()
            .iter()
            .any(|uri| uri.contains("/images/json"))
    );
}

#[tokio::test]
async fn not_found_is_classified_and_request_data_remains_available() {
    let fake = FakeServer::tcp(EngineState::default()).await;
    let client = Client::connect(fake.options()).await.expect("connect");
    let error = client
        .inspect_container("missing")
        .await
        .expect_err("missing container");
    assert_eq!(error.kind(), ErrorKind::NotFound);
    assert!(!error.is_retryable());
    assert!(error.to_string().contains("404"));
}

#[tokio::test]
async fn non_json_engine_error_preserves_plain_text_fallback() {
    let fake = FakeServer::tcp(EngineState {
        non_json_error: true,
        ..EngineState::default()
    })
    .await;
    let client = Client::connect(fake.options()).await.expect("connect");
    let error = client
        .inspect_container("missing")
        .await
        .expect_err("plain-text 404");
    assert_eq!(error.kind(), ErrorKind::NotFound);
    assert!(error.to_string().contains("daemon detail unavailable"));
}

#[tokio::test]
async fn request_and_event_idle_timeouts_are_structured() {
    let list_state = EngineState {
        list_delay: Duration::from_millis(150),
        ..EngineState::default()
    };
    let fake = FakeServer::tcp(list_state).await;
    let mut options = fake.options();
    options.timeout = Duration::from_millis(25);
    let client = Client::connect(options)
        .await
        .expect("version request stays below timeout");
    let error = client
        .list_containers(ListOptions::running())
        .await
        .expect_err("list timeout");
    assert_eq!(error.kind(), ErrorKind::Timeout);
    assert!(error.is_retryable());

    let stream_fake = FakeServer::tcp(EngineState::default()).await;
    let mut stream_options = stream_fake.options();
    stream_options.timeout = Duration::from_millis(25);
    let stream_client = Client::connect(stream_options)
        .await
        .expect("stream client");
    let cancellation = CancellationToken::new();
    let mut events = stream_client.events(
        EventOptions {
            idle_timeout: Some(Duration::from_millis(25)),
            ..EventOptions::default()
        },
        cancellation,
    );
    let error = events
        .next()
        .await
        .expect("stream item")
        .expect_err("idle timeout");
    assert_eq!(error.kind(), ErrorKind::Timeout);
    assert!(events.next().await.is_none());
}

#[tokio::test]
async fn event_stream_decodes_and_cancellation_stops_polling() {
    let event = json!({
        "Type": "container",
        "Action": "start",
        "id": "container-123",
        "Actor": {"ID": "container-123", "Attributes": {"name": "app", "guerite.update": "*"}}
    });
    let fake = FakeServer::tcp(EngineState {
        initial_events: vec![event],
        ..EngineState::default()
    })
    .await;
    let client = Client::connect(fake.options()).await.expect("connect");
    let cancellation = CancellationToken::new();
    let mut stream = client.events(
        EventOptions {
            filters: BTreeMap::from([("type".into(), vec!["container".into()])]),
            ..EventOptions::default()
        },
        cancellation,
    );
    let event = stream.next().await.expect("event").expect("decoded event");
    assert_eq!(event.action.as_deref(), Some("start"));
    assert_eq!(event.id.as_deref(), Some("container-123"));
    assert_eq!(event.actor.attributes["name"], "app");
    stream.cancel();
    assert!(stream.is_cancelled());
    assert!(
        tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("bounded cancellation")
            .is_none()
    );
    assert!(fake.requests().iter().any(|uri| {
        uri.contains("/events")
            && query_value(uri, "filters").is_some_and(|filters| filters.contains("container"))
    }));
}

#[tokio::test]
async fn daemon_minimum_above_negotiated_api_is_rejected() {
    let fake = FakeServer::tcp(EngineState {
        api_version: "1.47",
        minimum_api_version: "1.48",
        ..EngineState::default()
    })
    .await;
    let error = Client::connect(fake.options())
        .await
        .expect_err("impossible daemon version range rejected");
    assert_eq!(error.kind(), ErrorKind::UnsupportedApi);
}

#[tokio::test]
async fn explicit_docker_api_version_has_to_fit_the_daemon_range() {
    let fake = FakeServer::tcp(EngineState {
        api_version: "1.43",
        ..EngineState::default()
    })
    .await;
    let mut options = fake.options();
    options.api_version = Some(ApiVersion::parse("1.44").unwrap());
    let error = Client::connect(options)
        .await
        .expect_err("override is above server maximum");
    assert_eq!(error.kind(), ErrorKind::UnsupportedApi);
    let mut options = fake.options();
    options.api_version = Some(ApiVersion::parse("1.42").unwrap());
    let client = Client::connect(options)
        .await
        .expect("supported explicit override");
    let volumes = client
        .request(RawRequest::get("/volumes"))
        .await
        .expect("versioned volume request");
    assert_eq!(volumes.status, 200);
    client
        .request(RawRequest::get("/v1.41/volumes"))
        .await
        .expect("keep an explicit version prefix");
    let requests = fake.state.requests.lock().unwrap().clone();
    assert!(requests.iter().any(|request| request == "/v1.42/volumes"));
    assert!(requests.iter().any(|request| request == "/v1.41/volumes"));
}

#[tokio::test]
async fn not_modified_is_only_success_for_idempotent_start_and_stop() {
    let fake = FakeServer::tcp(EngineState {
        not_modified: vec![
            "/containers/test/start",
            "/containers/test/stop",
            "/containers/create",
            "/containers/test",
            "/containers/test/rename",
            "/containers/test/json",
        ],
        ..EngineState::default()
    })
    .await;
    let client = Client::connect(fake.options()).await.expect("connect");
    for path in ["/containers/test/start", "/containers/test/stop"] {
        let response = client
            .request(RawRequest::post(path, Value::Null))
            .await
            .expect("already in the requested state");
        assert_eq!(response.status, 304);
    }
    for request in [
        RawRequest::post("/containers/create", json!({"Image": "example/private"})),
        RawRequest::delete("/containers/test"),
        RawRequest::post("/containers/test/rename", Value::Null),
        RawRequest::get("/containers/test/json"),
        RawRequest::get("/containers/test/start"),
    ] {
        let error = client
            .request(request)
            .await
            .expect_err("304 cannot acknowledge this operation");
        assert_eq!(error.kind(), ErrorKind::Transport);
        assert!(error.message.contains("status code 304"));
    }
}

#[tokio::test]
async fn oversized_raw_json_fails_at_the_transport_boundary() {
    let fake = FakeServer::tcp(EngineState::default()).await;
    let client = Client::connect(fake.options()).await.expect("connect");
    let error = client
        .request(RawRequest::get("/guerite/test/oversize"))
        .await
        .expect_err("raw JSON response limit");
    assert_eq!(error.kind(), ErrorKind::Transport);
    assert!(error.to_string().contains("32 MiB"));
}

#[tokio::test]
async fn daemons_below_python_docker_minimum_are_rejected() {
    let fake = FakeServer::tcp(EngineState {
        api_version: "1.23",
        ..EngineState::default()
    })
    .await;
    let error = Client::connect(fake.options())
        .await
        .expect_err("old API rejected");
    assert_eq!(error.kind(), ErrorKind::UnsupportedApi);
}

#[tokio::test]
async fn event_default_waits_indefinitely_and_cancellation_drops_private_body() {
    let drops = Arc::new(AtomicUsize::new(0));
    let fake = FakeServer::tcp(EngineState {
        event_body_drops: Arc::clone(&drops),
        ..EngineState::default()
    })
    .await;
    let client = Client::connect(fake.options()).await.expect("connect");
    let cancellation = CancellationToken::new();
    let mut stream = client.events(EventOptions::default(), cancellation.clone());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), stream.next())
            .await
            .is_err(),
        "default stream must remain pending without an idle timer"
    );
    cancellation.cancel();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("bounded cancellation")
            .is_none()
    );
    drop(stream);
    tokio::time::timeout(Duration::from_secs(1), async {
        while drops.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("server body was dropped promptly");
}

#[tokio::test]
async fn pull_validates_split_and_bounded_progress_records_without_logging_payloads() {
    let good = vec![
        Bytes::from_static(b"{\"sta"),
        Bytes::from_static(b"tus\":\"done\"}\r\n\n{\"status\":\"done\"}"),
    ];
    let fake = FakeServer::tcp(EngineState {
        pull_frames: Some(good),
        ..EngineState::default()
    })
    .await;
    let client = Client::connect(fake.options()).await.expect("connect");
    client
        .pull_image("example/app", None, None)
        .await
        .expect("split valid records");

    for (frames, kind) in [
        (
            vec![
                Bytes::from_static(b"{\"status\":\"running\"}\n{\"error\":\"secret-fixture"),
                Bytes::from_static(b"\"}\n"),
            ],
            ErrorKind::Server,
        ),
        (
            vec![Bytes::from_static(b"[\"secret-fixture\"]\n")],
            ErrorKind::Decode,
        ),
        (vec![Bytes::from_static(b"\r\n\n")], ErrorKind::Decode),
        (
            vec![Bytes::from(vec![b'x'; 1024 * 1024 + 1])],
            ErrorKind::Decode,
        ),
    ] {
        let fake = FakeServer::tcp(EngineState {
            pull_frames: Some(frames),
            ..EngineState::default()
        })
        .await;
        let client = Client::connect(fake.options()).await.expect("connect");
        let error = client
            .pull_image("example/app", None, None)
            .await
            .expect_err("invalid stream");
        assert_eq!(error.kind(), kind);
        assert!(!format!("{error:?} {error}").contains("secret-fixture"));
    }
}

#[tokio::test]
async fn raw_mutations_create_pull_prune_delete_and_custom_timeout_share_transport() {
    let fake = FakeServer::tcp(EngineState::default()).await;
    let client = Client::connect(fake.options()).await.expect("connect");

    let created = client
        .create_container(
            "app",
            json!({"Image": "example/app:new", "Future": {"Keep": true}}),
            None,
        )
        .await
        .expect("create");
    assert_eq!(created["Id"], "created-id");

    client
        .pull_image("example/app", Some("new"), Some(Duration::from_secs(1)))
        .await
        .expect("pull streamed to completion");

    let pruned = client
        .prune_images(json!({"dangling": ["false"]}), None)
        .await
        .expect("prune");
    assert_eq!(pruned["SpaceReclaimed"], 42);

    let deleted = client
        .request_raw(RawRequest::delete("/containers/container-123").with_query("force", "true"))
        .await
        .expect("delete");
    assert_eq!(deleted.status, StatusCode::NO_CONTENT.as_u16());

    let custom = client
        .request_raw(RawRequest::post("/custom", json!({"opaque": true})))
        .await
        .expect("custom POST");
    assert_eq!(custom.body["accepted"], true);

    let requests = fake.requests();
    assert!(
        requests
            .iter()
            .any(|uri| uri.contains("/containers/create") && uri.contains("name=app"))
    );
    assert!(
        requests
            .iter()
            .any(|uri| uri.contains("/images/create") && uri.contains("fromImage=example%2Fapp"))
    );
    assert!(requests.iter().any(|uri| uri.contains("/images/prune")));
    assert!(requests.iter().any(|uri| uri.contains("force=true")));
}

#[tokio::test]
async fn raw_start_uses_exact_versioned_endpoint_once_with_bounded_timeout() {
    let fake = FakeServer::tcp(EngineState::default()).await;
    let client = Client::connect(fake.options()).await.expect("connect");

    let response = tokio::time::timeout(
        Duration::from_secs(1),
        client.request_raw(
            RawRequest::post("/containers/stopped-123/start", Value::Null)
                .with_timeout(Duration::from_millis(250)),
        ),
    )
    .await
    .expect("raw start is bounded")
    .expect("start succeeds");

    assert_eq!(response.status, StatusCode::NO_CONTENT.as_u16());
    let start_requests: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|uri| uri.ends_with("/containers/stopped-123/start"))
        .collect();
    assert_eq!(
        start_requests,
        ["/v1.47/containers/stopped-123/start".to_owned()]
    );
}

#[tokio::test]
async fn raw_request_custom_timeout_is_applied_per_call() {
    let fake = FakeServer::tcp(EngineState {
        mutation_delay: Duration::from_millis(80),
        ..EngineState::default()
    })
    .await;
    let client = Client::connect(fake.options()).await.expect("connect");
    let error = client
        .request_raw(
            RawRequest::post("/custom", json!({"slow": true}))
                .with_timeout(Duration::from_millis(20)),
        )
        .await
        .expect_err("custom timeout");
    assert_eq!(error.kind(), ErrorKind::Timeout);
}

fn _assert_error_shape(_: &DockerError) {}
