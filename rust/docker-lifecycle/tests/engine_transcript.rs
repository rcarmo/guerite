use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use guerite_docker::{Client, ClientOptions};
use guerite_docker_lifecycle::{
    AdapterError, CreateMaterializer, DockerLifecycleAdapter, MaterializedCreate,
};
use guerite_lifecycle::{
    CreateContainerRequest, Engine, EngineErrorKind, HealthStatus, HookStartRequest,
    NetworkAttachment,
};

#[derive(Clone, Debug)]
struct RecordedRequest {
    method: Method,
    uri: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

#[derive(Clone, Debug)]
struct FakeState {
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    fail_path: Option<String>,
    fail_status: Option<StatusCode>,
    delay_path: Option<String>,
    delay: Duration,
    exec_inspections: Arc<Mutex<Vec<Value>>>,
}

impl Default for FakeState {
    fn default() -> Self {
        Self {
            requests: Arc::new(Mutex::new(Vec::new())),
            fail_path: None,
            fail_status: None,
            delay_path: None,
            delay: Duration::ZERO,
            exec_inspections: Arc::new(Mutex::new(vec![json!({
                "Running": false,
                "ExitCode": 75
            })])),
        }
    }
}

struct FakeEngine {
    endpoint: String,
    task: JoinHandle<()>,
    state: FakeState,
}

impl FakeEngine {
    async fn start(state: FakeState) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let task_state = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept");
                let connection_state = task_state.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    hyper::server::conn::http1::Builder::new()
                        .serve_connection(
                            io,
                            service_fn(move |request| handle(request, connection_state.clone())),
                        )
                        .await
                        .expect("serve");
                });
            }
        });
        Self {
            endpoint: format!("http://{address}"),
            task,
            state,
        }
    }

    async fn adapter(&self) -> DockerLifecycleAdapter {
        let client = Client::connect(ClientOptions {
            host: self.endpoint.clone(),
            timeout: Duration::from_secs(2),
            ..ClientOptions::default()
        })
        .await
        .expect("connect adapter client");
        DockerLifecycleAdapter::new(Arc::new(client))
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.state.requests.lock().expect("requests").clone()
    }
}

impl Drop for FakeEngine {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[allow(clippy::too_many_lines)]
async fn handle(
    request: Request<Incoming>,
    state: FakeState,
) -> Result<Response<BoxBody<Bytes, Infallible>>, Infallible> {
    let (parts, body) = request.into_parts();
    let bytes = body.collect().await.expect("body").to_bytes().to_vec();
    let headers = parts
        .headers
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_owned(), value.to_owned()))
        })
        .collect();
    state
        .requests
        .lock()
        .expect("record")
        .push(RecordedRequest {
            method: parts.method.clone(),
            uri: parts.uri.to_string(),
            headers,
            body: bytes,
        });

    let path = strip_version(parts.uri.path());
    if path == "/version" {
        return Ok(json_response(
            StatusCode::OK,
            json!({
                "ApiVersion": "1.47",
                "MinAPIVersion": "1.24",
                "Version": "test"
            }),
        ));
    }
    if state.delay_path.as_deref() == Some(path) {
        tokio::time::sleep(state.delay).await;
    }
    if state.fail_path.as_deref() == Some(path) {
        return Ok(json_response(
            state.fail_status.unwrap_or(StatusCode::NOT_FOUND),
            json!({"message": "fixture not found"}),
        ));
    }

    let response = match path {
        "/containers/create" => json_response(StatusCode::CREATED, json!({"Id": "new id/one"})),
        "/containers/container%20id%2Fpart/json" => json_response(
            StatusCode::OK,
            json!({
                "Id": "container id/part",
                "Name": "/app",
                "Image": "sha256:old",
                "Config": {
                    "Image": "example/app:old",
                    "Labels": {"guerite.update": "*"},
                    "Healthcheck": {"Test": ["CMD", "true"]}
                },
                "HostConfig": {"NetworkMode": "bridge"},
                "Mounts": [{"Type": "volume", "Name": "data", "Destination": "/data", "RW": false, "Mode": "ro,z"}],
                "NetworkSettings": {"Networks": {
                    "front/end": {
                        "Aliases": ["app"],
                        "IPAMConfig": {"IPv4Address": "172.20.0.8", "LinkLocalIPs": []},
                        "MacAddress": "02:42:ac:14:00:08",
                        "Links": ["db:database", "cache:cache"],
                        "DriverOpts": {"com.example.option": "value"},
                        "GatewayPriority": 3
                    }
                }},
                "State": {"Health": {"Status": "starting"}}
            }),
        ),
        "/images/example%2Fapp%3Alatest/json" => {
            json_response(StatusCode::OK, json!({"Id": "sha256:new"}))
        }
        "/containers/old%20id/rename"
        | "/containers/old%20id/start"
        | "/containers/old%20id/stop"
        | "/containers/old%20id/restart"
        | "/containers/old%20id"
        | "/networks/front%2Fend/connect"
        | "/networks/front%2Fend/disconnect" => json_response(StatusCode::NO_CONTENT, Value::Null),
        "/containers/old%20id/exec" => json_response(StatusCode::CREATED, json!({"Id": "exec/id"})),
        "/exec/exec%2Fid/start" => json_response(StatusCode::OK, json!({"stream": "fixture"})),
        "/exec/exec%2Fid/json" => {
            let response = {
                let mut responses = state.exec_inspections.lock().expect("exec responses");
                if responses.len() > 1 {
                    responses.remove(0)
                } else {
                    responses.first().cloned().unwrap_or_else(|| {
                        json!({
                            "Running": false,
                            "ExitCode": null
                        })
                    })
                }
            };
            json_response(StatusCode::OK, response)
        }
        _ => json_response(
            StatusCode::NOT_FOUND,
            json!({"message": "fixture path", "path": path}),
        ),
    };
    Ok(response)
}

fn strip_version(path: &str) -> &str {
    path.strip_prefix("/v1.47").unwrap_or(path)
}

#[allow(clippy::needless_pass_by_value)]
fn json_response(status: StatusCode, value: Value) -> Response<BoxBody<Bytes, Infallible>> {
    let bytes = if value.is_null() && status == StatusCode::NO_CONTENT {
        Bytes::new()
    } else {
        Bytes::from(serde_json::to_vec(&value).expect("JSON"))
    };
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(bytes).boxed())
        .expect("response")
}

fn body_json(request: &RecordedRequest) -> Value {
    serde_json::from_slice(&request.body).expect("request JSON")
}

fn request<'a>(
    requests: &'a [RecordedRequest],
    method: &Method,
    fragment: &str,
) -> &'a RecordedRequest {
    requests
        .iter()
        .find(|request| request.method == *method && request.uri.contains(fragment))
        .unwrap_or_else(|| panic!("missing {method} {fragment} in {requests:?}"))
}

fn simple_create_request() -> CreateContainerRequest {
    CreateContainerRequest {
        image: "example/app:new".into(),
        name: "app temp".into(),
        config: Map::from_iter([
            ("Cmd".into(), json!(["serve"])),
            ("Image".into(), json!("example/app:old")),
        ]),
        host_config: Map::from_iter([("NetworkMode".into(), json!("bridge"))]),
        inspected_mounts: Vec::new(),
        networks: vec![NetworkAttachment {
            network: "front/end".into(),
            aliases: Some(vec!["app".into()]),
            links: Some(BTreeMap::from([
                ("db".into(), "database".into()),
                ("cache".into(), "cache".into()),
            ])),
            ipv4_address: Some("172.20.0.8".into()),
            mac_address: Some("02:42:ac:14:00:08".into()),
            ..NetworkAttachment::default()
        }],
        source_has_shell_config: false,
    }
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn lifecycle_operations_emit_exact_paths_queries_and_json_without_auth_or_proxy_leaks() {
    let fake = FakeEngine::start(FakeState::default()).await;
    let adapter = fake.adapter().await;
    let network = simple_create_request().networks[0].clone();

    let created = adapter
        .create_container(simple_create_request())
        .await
        .expect("create");
    assert_eq!(created, "new id/one");
    adapter
        .rename_container("old id", "app temp")
        .await
        .expect("rename");
    adapter
        .stop_container("old id", Some(9))
        .await
        .expect("stop");
    adapter.start_container("old id").await.expect("start");
    adapter.restart_container("old id").await.expect("restart");
    adapter
        .remove_container("old id", true)
        .await
        .expect("remove");
    adapter
        .connect_network("new id", &network)
        .await
        .expect("connect");
    adapter
        .disconnect_network("new id", &network.network)
        .await
        .expect("disconnect");
    let exec = adapter
        .exec_create("old id", &["sh".into(), "-c".into(), "true".into()])
        .await
        .expect("exec create");
    adapter
        .exec_start(
            &exec,
            HookStartRequest::python_shape(Duration::from_secs(7)),
        )
        .await
        .expect("detached start and poll");
    let inspected = adapter.inspect_exec(&exec).await.expect("exec inspect");
    assert_eq!(inspected.exit_code, Some(75));

    let requests = fake.requests();
    let create = request(&requests, &Method::POST, "/containers/create");
    assert!(create.uri.contains("name=app+temp"));
    assert_eq!(body_json(create)["Image"], "example/app:new");
    assert_eq!(
        body_json(create)["NetworkingConfig"]["EndpointsConfig"]["front/end"]["MacAddress"],
        "02:42:ac:14:00:08"
    );
    assert_eq!(
        body_json(create)["NetworkingConfig"]["EndpointsConfig"]["front/end"]["Links"],
        json!(["cache:cache", "db:database"])
    );

    let rename = request(&requests, &Method::POST, "/containers/old%20id/rename");
    assert!(rename.body.is_empty(), "rename has no Python request body");
    assert!(rename.uri.contains("name=app+temp"));
    let stop = request(&requests, &Method::POST, "/containers/old%20id/stop");
    assert_eq!(stop.body, [] as [u8; 0]);
    assert!(stop.uri.ends_with("?t=9"));
    assert!(
        request(&requests, &Method::DELETE, "/containers/old%20id")
            .uri
            .contains("v=false&link=false&force=true")
    );

    let connect = request(&requests, &Method::POST, "/networks/front%2Fend/connect");
    assert_eq!(
        body_json(connect),
        json!({
            "Container": "new id",
            "EndpointConfig": {
                "Aliases": ["app"],
                "Links": ["cache:cache", "db:database"],
                "IPAMConfig": {"IPv4Address": "172.20.0.8"},
                "MacAddress": "02:42:ac:14:00:08"
            }
        })
    );
    let exec_create = request(&requests, &Method::POST, "/containers/old%20id/exec");
    assert_eq!(body_json(exec_create)["AttachStdout"], false);
    assert_eq!(body_json(exec_create)["AttachStderr"], false);
    assert_eq!(body_json(exec_create)["Cmd"], json!(["sh", "-c", "true"]));
    let exec_start = request(&requests, &Method::POST, "/exec/exec%2Fid/start");
    assert_eq!(body_json(exec_start), json!({"Detach": true, "Tty": false}));
    assert!(
        requests
            .iter()
            .filter(|request| request.uri.contains("/exec/exec%2Fid/json"))
            .count()
            >= 1
    );

    for request in requests {
        assert!(
            !request
                .headers
                .keys()
                .any(|name| name.eq_ignore_ascii_case("authorization"))
        );
        assert!(
            !request
                .headers
                .keys()
                .any(|name| name.to_ascii_lowercase().contains("proxy"))
        );
        assert!(request.uri.starts_with("/v1.47/") || request.uri == "/version");
    }
}

#[tokio::test]
async fn inspections_decode_neutral_lifecycle_models_and_health() {
    let fake = FakeEngine::start(FakeState::default()).await;
    let adapter = fake.adapter().await;
    let inspection = adapter
        .inspect_container("container id/part")
        .await
        .expect("inspect");
    assert_eq!(inspection.id, "container id/part");
    assert_eq!(inspection.labels["guerite.update"], "*");
    assert_eq!(inspection.mounts[0].name.as_deref(), Some("data"));
    assert_eq!(inspection.mounts[0].writable, Some(false));
    assert_eq!(inspection.mounts[0].mode.as_deref(), Some("ro,z"));
    assert_eq!(inspection.networks[0].network, "front/end");
    assert_eq!(inspection.networks[0].priority, Some(3));
    assert_eq!(
        inspection.networks[0].links.as_ref().expect("links")["db"],
        "database"
    );
    assert_eq!(
        inspection.networks[0].links.as_ref().expect("links")["cache"],
        "cache"
    );
    assert!(inspection.has_healthcheck);
    assert_eq!(
        adapter
            .health_status("container id/part")
            .await
            .expect("health"),
        HealthStatus::Starting
    );
    assert_eq!(
        adapter
            .inspect_image("example/app:latest")
            .await
            .expect("image")
            .id,
        "sha256:new"
    );
}

#[tokio::test]
async fn detached_hooks_poll_success_nonzero_and_fail_closed_on_timeout() {
    let success = FakeEngine::start(FakeState {
        exec_inspections: Arc::new(Mutex::new(vec![
            json!({"Running": true, "ExitCode": null}),
            json!({"Running": false, "ExitCode": 0}),
        ])),
        ..FakeState::default()
    })
    .await;
    let adapter = success.adapter().await;
    let exec = adapter
        .exec_create("old id", &["sh".into(), "-c".into(), "private".into()])
        .await
        .expect("create");
    adapter
        .exec_start(
            &exec,
            HookStartRequest::python_shape(Duration::from_millis(500)),
        )
        .await
        .expect("complete");
    assert_eq!(
        adapter.inspect_exec(&exec).await.unwrap().exit_code,
        Some(0)
    );

    let nonzero = FakeEngine::start(FakeState {
        exec_inspections: Arc::new(Mutex::new(vec![json!({
            "Running": false,
            "ExitCode": 23
        })])),
        ..FakeState::default()
    })
    .await;
    let adapter = nonzero.adapter().await;
    let exec = adapter
        .exec_create("old id", &["true".into()])
        .await
        .unwrap();
    adapter
        .exec_start(
            &exec,
            HookStartRequest::python_shape(Duration::from_millis(500)),
        )
        .await
        .unwrap();
    assert_eq!(
        adapter.inspect_exec(&exec).await.unwrap().exit_code,
        Some(23)
    );

    let timeout = FakeEngine::start(FakeState {
        exec_inspections: Arc::new(Mutex::new(vec![json!({
            "Running": true,
            "ExitCode": null
        })])),
        ..FakeState::default()
    })
    .await;
    let adapter = timeout.adapter().await;
    let exec = adapter
        .exec_create("old id", &["secret-command".into()])
        .await
        .unwrap();
    let error = adapter
        .exec_start(
            &exec,
            HookStartRequest::python_shape(Duration::from_millis(30)),
        )
        .await
        .expect_err("uncertain running hook is fatal");
    assert_eq!(error.kind, EngineErrorKind::AdapterIncompatible);
    assert!(!error.message.contains("secret-command"));
    let requests = timeout.requests();
    assert!(
        requests
            .iter()
            .any(|request| request.uri.contains("/exec/exec%2Fid/start"))
    );
    assert!(
        requests
            .iter()
            .any(|request| request.uri.contains("/exec/exec%2Fid/json"))
    );
}

#[tokio::test]
async fn zero_hook_timeout_uses_default_and_shares_deadline() {
    let fake = FakeEngine::start(FakeState {
        exec_inspections: Arc::new(Mutex::new(vec![json!({
            "Running": false,
            "ExitCode": 0
        })])),
        ..FakeState::default()
    })
    .await;
    let adapter = fake.adapter().await;
    let exec = adapter
        .exec_create("old id", &["true".into()])
        .await
        .unwrap();
    adapter
        .exec_start(&exec, HookStartRequest::python_shape(Duration::ZERO))
        .await
        .expect("zero timeout uses 60-second default");
}

#[tokio::test]
async fn definite_exec_start_rejections_are_typed_and_not_uncertain() {
    for status in [StatusCode::NOT_FOUND, StatusCode::CONFLICT] {
        let fake = FakeEngine::start(FakeState {
            fail_path: Some("/exec/exec%2Fid/start".into()),
            fail_status: Some(status),
            ..FakeState::default()
        })
        .await;
        let adapter = fake.adapter().await;
        let error = adapter
            .exec_start(
                "exec/id",
                HookStartRequest::python_shape(Duration::from_secs(1)),
            )
            .await
            .expect_err("definite rejection");
        let expected = match status {
            StatusCode::NOT_FOUND => EngineErrorKind::NotFound,
            StatusCode::CONFLICT => EngineErrorKind::Api,
            _ => unreachable!(),
        };
        assert_eq!(error.kind, expected);
        assert!(!error.message.contains("outcome is uncertain"));
        assert!(
            !fake
                .requests()
                .iter()
                .any(|request| request.uri.contains("/json"))
        );
    }
}

#[tokio::test]
async fn invalid_hook_is_rejected_before_exec_create() {
    let fake = FakeEngine::start(FakeState::default()).await;
    let adapter = fake.adapter().await;
    let error = adapter.exec_create("", &[String::new()]).await.unwrap_err();
    assert_eq!(error.kind, EngineErrorKind::AdapterIncompatible);
    assert!(
        fake.requests()
            .iter()
            .all(|request| !request.uri.contains("/exec"))
    );
}

#[tokio::test]
async fn restart_extends_request_timeout_and_preserves_safe_remove_flags() {
    let slow = FakeEngine::start(FakeState {
        delay_path: Some("/containers/old%20id/restart".into()),
        delay: Duration::from_millis(30),
        ..FakeState::default()
    })
    .await;
    let adapter = slow
        .adapter()
        .await
        .with_default_request_timeout(Duration::from_millis(10));
    adapter
        .restart_container("old id")
        .await
        .expect("restart timeout includes t");
    adapter
        .remove_container("old id", false)
        .await
        .expect("non-force remove");
    let requests = slow.requests();
    let restart = request(&requests, &Method::POST, "/containers/old%20id/restart");
    assert!(restart.uri.ends_with("?t=10"));
    let remove = request(&requests, &Method::DELETE, "/containers/old%20id");
    assert!(remove.uri.contains("v=false"));
    assert!(!remove.uri.contains("v=true"));

    let overflow = slow
        .adapter()
        .await
        .with_default_request_timeout(Duration::MAX);
    overflow
        .restart_container("missing-fast")
        .await
        .expect_err("bounded safe timeout");
}

#[tokio::test]
async fn engine_not_found_timeout_and_protocol_responses_are_classified() {
    let missing = FakeEngine::start(FakeState {
        fail_path: Some("/containers/old%20id/start".into()),
        ..FakeState::default()
    })
    .await;
    let adapter = missing.adapter().await;
    let error = adapter
        .start_container("old id")
        .await
        .expect_err("not found");
    assert_eq!(error.kind, EngineErrorKind::NotFound);

    let slow = FakeEngine::start(FakeState {
        delay_path: Some("/containers/old%20id/start".into()),
        delay: Duration::from_millis(100),
        ..FakeState::default()
    })
    .await;
    let adapter = slow
        .adapter()
        .await
        .with_default_request_timeout(Duration::from_millis(10));
    let error = adapter
        .start_container("old id")
        .await
        .expect_err("timeout");
    assert_eq!(error.kind, EngineErrorKind::Timeout);

    let ordinary = FakeEngine::start(FakeState::default()).await;
    let adapter = ordinary.adapter().await;
    let bad = CreateContainerRequest {
        source_has_shell_config: true,
        ..simple_create_request()
    };
    let error = adapter
        .create_container(bad)
        .await
        .expect_err("shell incompatibility");
    assert_eq!(error.kind, EngineErrorKind::AdapterIncompatible);
}

#[derive(Clone, Debug)]
struct ExactMaterializer;

impl CreateMaterializer for ExactMaterializer {
    fn materialize(
        &self,
        request: &CreateContainerRequest,
    ) -> Result<MaterializedCreate, AdapterError> {
        Ok(MaterializedCreate {
            body: json!({"Image": request.image, "FromCreateConfig": true}),
        })
    }
}

#[tokio::test]
async fn neutral_materializer_sends_only_supported_mounts_to_engine() {
    let fake = FakeEngine::start(FakeState::default()).await;
    let adapter = fake.adapter().await;
    let mut declared_volume = simple_create_request();
    declared_volume
        .config
        .insert("Volumes".into(), json!({"/anonymous": {}}));
    let mut configured_mount = simple_create_request();
    configured_mount.host_config.insert(
        "Mounts".into(),
        json!([{"Type": "volume", "Source": "fixture-data", "Target": "/data"}]),
    );
    for input in [declared_volume, configured_mount] {
        let error = adapter
            .create_container(input)
            .await
            .expect_err("the neutral adapter cannot verify the original volume identity");
        assert_eq!(error.kind, EngineErrorKind::AdapterIncompatible);
    }
    assert!(
        !fake
            .requests()
            .iter()
            .any(|request| request.uri.contains("/containers/create"))
    );

    let bind_mounts = json!([{"Type": "bind", "Source": "/fixture", "Target": "/data"}]);
    let mut bind_request = simple_create_request();
    bind_request.config.insert("Volumes".into(), json!({}));
    bind_request
        .host_config
        .insert("Mounts".into(), bind_mounts.clone());
    adapter
        .create_container(bind_request)
        .await
        .expect("bind mount");
    let requests = fake.requests();
    let create = request(&requests, &Method::POST, "/containers/create");
    assert_eq!(body_json(create)["HostConfig"]["Mounts"], bind_mounts);
}

#[tokio::test]
async fn create_materializer_is_replaceable_without_payload_duplication() {
    let fake = FakeEngine::start(FakeState::default()).await;
    let adapter = fake
        .adapter()
        .await
        .with_create_materializer(Arc::new(ExactMaterializer));
    adapter
        .create_container(simple_create_request())
        .await
        .expect("create");
    let requests = fake.requests();
    let create = request(&requests, &Method::POST, "/containers/create");
    assert_eq!(
        body_json(create),
        json!({"Image": "example/app:new", "FromCreateConfig": true})
    );
}
