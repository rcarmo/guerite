use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use guerite_docker::{DockerError, MutationEngine, RawRequest, RawResponse};
use guerite_docker_lifecycle::CreateMaterializer;
use guerite_effects::{DetachedHookOutcome, DockerCreateMaterializer, EffectsService};
use guerite_lifecycle::{ContainerInspection, CreateContainerRequest, NetworkAttachment};
use guerite_native::Settings;
use guerite_production::{LifecycleInvocation, LifecycleService};
use guerite_scan::{ActionKind, ActionRequest, HookRequest, PruneRequest, ScanContainer};
use guerite_state::{MonitorState, StatePaths, StateStore, UpgradeState};
use serde_json::{Map, Value, json};

type Requests = Arc<Mutex<Vec<RawRequest>>>;

#[derive(Clone, Debug, Default)]
struct FastClock(Arc<Mutex<Duration>>);

#[async_trait]
impl guerite_lifecycle::Clock for FastClock {
    fn now(&self) -> Duration {
        *self.0.lock().expect("clock")
    }

    async fn sleep(&self, duration: Duration) {
        *self.0.lock().expect("clock") += duration;
    }
}

#[derive(Clone, Debug, Default)]
struct FakeMutation {
    requests: Requests,
    list: Arc<Mutex<Vec<Value>>>,
    inspections: Arc<Mutex<BTreeMap<String, Value>>>,
    exec_exit_codes: Arc<Mutex<Vec<Option<i64>>>>,
    statuses: Arc<Mutex<BTreeMap<String, u16>>>,
    error_paths: Arc<Mutex<std::collections::BTreeSet<String>>>,
    status_sequences: Arc<Mutex<BTreeMap<String, std::collections::VecDeque<u16>>>>,
    reinspection_overrides: Arc<Mutex<BTreeMap<String, Value>>>,
    reinspection_override_at: Arc<Mutex<BTreeMap<String, usize>>>,
    inspection_counts: Arc<Mutex<BTreeMap<String, usize>>>,
    create_delay: Arc<Mutex<Duration>>,
    fail_create: Arc<Mutex<bool>>,
    create_response_id: Arc<Mutex<Option<String>>>,
}

impl FakeMutation {
    fn reinspection_override(&self, id: &str) -> Option<Value> {
        let mut counts = self.inspection_counts.lock().expect("inspection counts");
        let count = counts.entry(id.to_owned()).or_default();
        *count += 1;
        let current = *count;
        drop(counts);
        let override_at = self
            .reinspection_override_at
            .lock()
            .expect("override index")
            .get(id)
            .copied()
            .unwrap_or(2);
        if current < override_at {
            return None;
        }
        self.reinspection_overrides
            .lock()
            .expect("reinspection overrides")
            .get(id)
            .cloned()
    }
}

#[async_trait]
impl MutationEngine for FakeMutation {
    async fn request_raw(&self, request: RawRequest) -> Result<RawResponse, DockerError> {
        self.requests
            .lock()
            .expect("requests")
            .push(request.clone());
        if self
            .error_paths
            .lock()
            .expect("error paths")
            .contains(&request.path)
        {
            return Err(DockerError::configuration(
                guerite_docker::ConfigurationProblem::InvalidAddress,
            ));
        }
        let status = self
            .status_sequences
            .lock()
            .expect("status sequences")
            .get_mut(&request.path)
            .and_then(std::collections::VecDeque::pop_front)
            .or_else(|| {
                self.statuses
                    .lock()
                    .expect("statuses")
                    .get(&request.path)
                    .copied()
            })
            .unwrap_or(200);
        let body = if request.path == "/containers/json" {
            Value::Array(self.list.lock().expect("list").clone())
        } else if request.path.starts_with("/containers/") && request.path.ends_with("/json") {
            let encoded = request
                .path
                .trim_start_matches("/containers/")
                .trim_end_matches("/json");
            self.reinspection_override(encoded)
                .or_else(|| {
                    self.inspections
                        .lock()
                        .expect("inspections")
                        .get(encoded)
                        .cloned()
                })
                .unwrap_or_else(|| {
                    json!({
                        "Id": encoded,
                        "Name": "/app",
                        "Image": "sha256:old",
                        "Config": {"Image": "example/app:old", "Labels": {}},
                        "HostConfig": {},
                        "Mounts": [],
                        "NetworkSettings": {"Networks": {}},
                        "State": {"Running": true}
                    })
                })
        } else if request.path == "/images/prune" {
            json!({"SpaceReclaimed": 42, "ImagesDeleted": []})
        } else if request.path.ends_with("/exec") {
            json!({"Id": "exec-id"})
        } else if request.path == "/exec/exec-id/start" {
            Value::Null
        } else if request.path == "/exec/exec-id/json" {
            if status >= 400 {
                Value::Null
            } else {
                let exit = self
                    .exec_exit_codes
                    .lock()
                    .expect("exec exits")
                    .pop()
                    .unwrap_or(Some(0));
                json!({"Running": false, "ExitCode": exit})
            }
        } else {
            Value::Null
        };
        Ok(RawResponse {
            status,
            headers: BTreeMap::new(),
            body,
        })
    }

    async fn create_container(
        &self,
        name: &str,
        body: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, DockerError> {
        if *self.fail_create.lock().expect("fail create") {
            return Err(DockerError::configuration(
                guerite_docker::ConfigurationProblem::InvalidAddress,
            ));
        }
        let delay = *self.create_delay.lock().expect("create delay");
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        self.requests.lock().expect("requests").push(RawRequest {
            method: http::Method::POST,
            path: "/containers/create".into(),
            query: vec![("name".into(), name.into())],
            body: Some(body),
            timeout,
        });
        let id = self
            .create_response_id
            .lock()
            .expect("create response ID")
            .clone();
        Ok(json!({"Id": id.as_deref().unwrap_or("new-id"), "Warnings": []}))
    }

    async fn pull_image(
        &self,
        _from_image: &str,
        _tag: Option<&str>,
        _timeout: Option<Duration>,
    ) -> Result<(), DockerError> {
        Ok(())
    }

    async fn prune_images(
        &self,
        filters: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, DockerError> {
        self.requests.lock().expect("requests").push(RawRequest {
            method: http::Method::POST,
            path: "/images/prune".into(),
            query: Vec::new(),
            body: Some(filters),
            timeout,
        });
        Ok(json!({"SpaceReclaimed": 42, "ImagesDeleted": []}))
    }
}

fn inspection() -> ContainerInspection {
    ContainerInspection {
        id: "old-id".into(),
        name: "app".into(),
        image_id: Some("sha256:old".into()),
        image_reference: Some("example/app:old".into()),
        config: Map::from_iter([
            ("Image".into(), json!("example/app:old")),
            ("Cmd".into(), json!(["serve"])),
            ("Labels".into(), json!({"guerite.update": "*"})),
        ]),
        host_config: Map::from_iter([
            ("NetworkMode".into(), json!("bridge")),
            (
                "Mounts".into(),
                json!([{"Target": "/data", "Source": "data", "Type": "volume"}]),
            ),
        ]),
        mounts: vec![guerite_lifecycle::Mount {
            mount_type: "volume".into(),
            name: Some("data".into()),
            source: Some("data".into()),
            destination: Some("/data".into()),
            driver: Some("local".into()),
            mode: Some("rw".into()),
            writable: Some(true),
            ..guerite_lifecycle::Mount::default()
        }],
        networks: Vec::new(),
        labels: BTreeMap::from([("guerite.update".into(), "*".into())]),
        has_healthcheck: false,
    }
}

fn scan_container() -> ScanContainer {
    ScanContainer {
        view: guerite_native::monitor::ContainerView {
            id: "old-id".into(),
            name: "app".into(),
            labels: BTreeMap::from([("guerite.update".into(), "*".into())]),
            image_id: Some("sha256:old".into()),
            image_tags: vec!["example/app:old".into()],
            config_image: Some("example/app:old".into()),
            links: Vec::new(),
            running: Some(true),
            running_inspection_failed: false,
            health_status: Some("healthy".into()),
            started_at: Some("2025-01-01T00:00:00+00:00".into()),
        },
        running: true,
        has_healthcheck: false,
    }
}

fn action(kind: ActionKind) -> ActionRequest {
    ActionRequest {
        kind,
        container: scan_container(),
        image_ref: "example/app:new".into(),
        target_image_id: (kind == ActionKind::Update).then(|| "sha256:new".into()),
        failure_action: kind
            .as_retry_action()
            .map(|action| action.as_str().to_owned()),
        pre_update_hook: None,
        post_update_hook: None,
        pre_update_timeout: 7,
        post_update_timeout: 8,
        notify: true,
    }
}

fn store(temp: &tempfile::TempDir) -> StateStore {
    StateStore::new(StatePaths::from_primary(
        temp.path().join("state.json").to_string_lossy().to_string(),
    ))
}

fn service(fake: &FakeMutation, store: StateStore) -> EffectsService {
    let settings = Settings {
        state_file: store.paths().health_backoff.to_string_lossy().to_string(),
        ..Settings::default()
    };
    EffectsService::from_transport(Arc::new(fake.clone()), "1.47", settings, store)
        .expect("effects service")
}

fn requests(fake: &FakeMutation) -> Vec<RawRequest> {
    fake.requests.lock().expect("requests").clone()
}

#[tokio::test]
async fn normal_restart_uses_docker_restart_and_clears_authoritative_state() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut state = MonitorState::default();
    state.restart_fail_count.insert("old-id".into(), 2);
    state.restart_backoff.insert(
        "app".into(),
        chrono::DateTime::parse_from_rfc3339("2030-01-01T00:00:00Z")
            .expect("time")
            .with_timezone(&chrono::Utc),
    );

    let outcome = service
        .action(
            LifecycleInvocation {
                request: action(ActionKind::Restart),
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect("restart");

    assert!(outcome.succeeded);
    assert!(!state.restart_fail_count.contains_key("old-id"));
    assert_eq!(requests(&fake)[0].path, "/containers/old-id/restart");
    assert!(
        requests(&fake)[0]
            .query
            .contains(&("t".into(), "10".into()))
    );
}

#[tokio::test]
async fn cancelling_upgrade_future_keeps_authoritative_state_intact_and_persists_in_progress() {
    let fake = FakeMutation::default();
    *fake.create_delay.lock().expect("create delay") = Duration::from_millis(50);
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    let service = service(&fake, state_store.clone());
    let mut state = MonitorState::default();
    state.restart_fail_count.insert("old-id".into(), 2);
    let before = state.clone();
    let future = service.action(
        LifecycleInvocation {
            request: action(ActionKind::Update),
            inspection: inspection(),
        },
        &mut state,
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(5), future)
            .await
            .is_err(),
        "upgrade stays pending in create"
    );

    assert_eq!(
        state, before,
        "future cancellation cannot mem::take scan state"
    );
    assert_eq!(
        state_store.load().state.upgrades["old-id"].status,
        "in-progress"
    );
}

#[test]
fn create_materialization_keeps_endpoint_settings_at_the_negotiated_api_version() {
    let source = inspection();
    let request = CreateContainerRequest {
        image: "example/app:new".into(),
        name: "app".into(),
        config: source.config,
        host_config: source.host_config,
        inspected_mounts: source.mounts,
        networks: vec![NetworkAttachment {
            network: "bridge".into(),
            aliases: Some(vec!["app-alias".into()]),
            links: Some(BTreeMap::from([("db".into(), "cache".into())])),
            ipv4_address: Some("192.0.2.10".into()),
            ipv6_address: Some("2001:db8::10".into()),
            link_local_ips: vec!["169.254.2.5".into()],
            driver_opts: BTreeMap::from([("example.option".into(), "fixture-value".into())]),
            mac_address: Some("02:00:00:00:00:10".into()),
            priority: Some(5),
        }],
        source_has_shell_config: false,
    };
    for api in ["1.47", "1.48"] {
        let materialized = DockerCreateMaterializer::new(api)
            .materialize(&request)
            .expect("preserve explicit endpoint configuration");
        let mut endpoint = json!({
            "Aliases": ["app-alias"],
            "Links": ["/db:cache"],
            "IPAMConfig": {
                "IPv4Address": "192.0.2.10",
                "IPv6Address": "2001:db8::10",
                "LinkLocalIPs": ["169.254.2.5"],
            },
            "DriverOpts": {"example.option": "fixture-value"},
            "MacAddress": "02:00:00:00:00:10",
        });
        if api == "1.48" {
            endpoint["GwPriority"] = json!(5);
        }
        assert_eq!(
            materialized.body["NetworkingConfig"]["EndpointsConfig"]["bridge"], endpoint,
            "Engine API {api}"
        );
    }
}

#[tokio::test]
async fn recreate_and_health_restart_use_the_swap_without_upgrade_journaling() {
    for kind in [ActionKind::Recreate, ActionKind::HealthRestart] {
        let fake = FakeMutation::default();
        let temp = tempfile::tempdir().expect("temp");
        let service = service(&fake, store(&temp));
        let mut state = MonitorState::default();
        let outcome = service
            .action(
                LifecycleInvocation {
                    request: action(kind),
                    inspection: inspection(),
                },
                &mut state,
            )
            .await
            .expect("swap action");
        assert!(outcome.succeeded);
        assert!(state.upgrades.is_empty());
        assert!(
            requests(&fake)
                .iter()
                .any(|request| request.path == "/containers/create")
        );
        assert!(
            requests(&fake)
                .iter()
                .any(|request| request.path == "/containers/new-id/rename")
        );
    }
}

#[tokio::test]
async fn invalid_create_config_does_not_run_pre_update_hook_or_rename() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    let service = service(&fake, state_store.clone());
    let mut source = inspection();
    source
        .config
        .insert("Shell".into(), json!(["/bin/sh", "-c"]));
    let mut request = action(ActionKind::Update);
    request.pre_update_hook = Some("test-hook-must-not-run".into());
    let mut state = MonitorState::default();
    let outcome = service
        .action_parts(
            LifecycleInvocation {
                request,
                inspection: source,
            },
            &mut state,
        )
        .await
        .expect("a failed create preflight is a normal lifecycle outcome");
    assert!(!outcome.succeeded);
    assert!(
        outcome
            .event_log
            .iter()
            .any(|message| message.contains("Config.Shell"))
    );
    let observed = requests(&fake);
    assert!(
        observed.iter().all(|request| request.method == "GET"),
        "{observed:?}"
    );
    assert_eq!(state.upgrades, BTreeMap::new());
    assert_eq!(state_store.load().state.upgrades, BTreeMap::new());
}

#[tokio::test]
async fn invalid_volume_plan_fails_before_hooks_or_renaming_the_original() {
    for kind in [ActionKind::Recreate, ActionKind::Update] {
        let fake = FakeMutation::default();
        let temp = tempfile::tempdir().expect("temp");
        let state_store = store(&temp);
        let service = service(&fake, state_store.clone());
        let mut source = inspection();
        source.host_config.insert(
            "Mounts".into(),
            json!([{"Target": "/data", "Source": "wrong-volume", "Type": "volume"}]),
        );
        let mut request = action(kind);
        request.pre_update_hook = Some("test-hook-must-not-run".into());
        let mut state = MonitorState::default();
        let outcome = service
            .action_parts(
                LifecycleInvocation {
                    request,
                    inspection: source,
                },
                &mut state,
            )
            .await
            .expect("a failed create preflight is a normal lifecycle outcome");
        assert!(!outcome.succeeded);
        assert!(
            outcome
                .event_log
                .iter()
                .any(|message| message.contains("wrong-volume"))
        );
        let observed = requests(&fake);
        assert!(
            observed.iter().all(|request| request.method == "GET"),
            "{observed:?}"
        );
        assert_eq!(state.upgrades, BTreeMap::new());
        assert_eq!(state_store.load().state.upgrades, BTreeMap::new());
    }
}

#[tokio::test]
async fn create_reply_cannot_reuse_the_original_id_as_the_replacement() {
    for id in ["old-id", "old", "app-guerite-old-old-id", "app"] {
        expect_create_reply_does_not_target_original(id).await;
    }
}

async fn expect_create_reply_does_not_target_original(id: &str) {
    let fake = FakeMutation::default();
    *fake.create_response_id.lock().expect("create response ID") = Some(id.into());
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    let service = service(&fake, state_store.clone());
    let mut state = MonitorState::default();
    let outcome = service
        .action_parts(
            LifecycleInvocation {
                request: action(ActionKind::Update),
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect("an invalid create reply is a normal lifecycle failure");
    let observed = requests(&fake);
    assert!(
        observed
            .iter()
            .any(|request| request.path == "/containers/create")
    );
    assert!(
        observed
            .iter()
            .all(|request| request.method != "DELETE" && !request.path.ends_with("/stop")),
        "{observed:?}"
    );
    assert!(
        observed
            .iter()
            .any(|request| request.path == "/containers/old-id/rename"
                && request.query.contains(&("name".into(), "app".into())))
    );
    assert!(!outcome.succeeded);
    assert!(
        outcome
            .event_log
            .iter()
            .any(|message| message.contains("returned the original container ID"))
    );
    let durable = state_store.load().state;
    assert_eq!(durable.upgrades["old-id"].status, "failed");
    assert_eq!(durable.upgrades["old-id"].replacement_id, None);
}

#[tokio::test]
async fn recreate_reuses_the_inspected_anonymous_volume_and_its_options() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut source = inspection();
    source.config.insert("Volumes".into(), json!({"/data": {}}));
    source.host_config.remove("Mounts");
    source.mounts = serde_json::from_value(json!([{
        "Type": "volume", "Name": "existing-engine-volume", "Source": "/var/lib/docker/volumes/existing-engine-volume/_data",
        "Destination": "/data", "Driver": "local", "Mode": "ro", "RW": false,
        "VolumeOptions": {"NoCopy": true}
    }])).expect("inspect Mounts");
    let mut state = MonitorState::default();
    let outcome = service
        .action_parts(
            LifecycleInvocation {
                request: action(ActionKind::Recreate),
                inspection: source,
            },
            &mut state,
        )
        .await
        .expect("recreate with preserved volume");
    assert!(outcome.succeeded, "{:?}", outcome.event_log);
    let observed = requests(&fake);
    let create = observed
        .iter()
        .find(|request| request.path == "/containers/create")
        .and_then(|request| request.body.as_ref())
        .expect("Engine create body");
    assert_eq!(
        create["HostConfig"]["Mounts"],
        json!([{
            "Type": "volume", "Source": "existing-engine-volume", "Target": "/data",
            "ReadOnly": true, "VolumeOptions": {"NoCopy": true}
        }])
    );
}

#[tokio::test]
async fn upgrade_journals_before_swap_preserves_mounts_and_tracks_new_id() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    let service = service(&fake, state_store.clone());
    let mut state = MonitorState::default();

    let outcome = service
        .action(
            LifecycleInvocation {
                request: action(ActionKind::Update),
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect("upgrade");

    assert!(outcome.succeeded);
    assert!(state.guerite_created.contains("new-id"));
    assert_eq!(state.upgrades["old-id"].status, "completed");
    assert_eq!(
        state_store.load().state.upgrades["old-id"].status,
        "completed"
    );
    assert_eq!(
        state.upgrades["old-id"].original_image_id.as_deref(),
        Some("sha256:old")
    );
    assert_eq!(
        state.upgrades["old-id"].target_image_id.as_deref(),
        Some("sha256:new")
    );
    let requests = requests(&fake);
    let create = requests
        .iter()
        .find(|request| request.path == "/containers/create")
        .expect("create request");
    assert_eq!(
        create.body.as_ref().expect("body")["HostConfig"]["NetworkMode"],
        "bridge"
    );
    assert_eq!(
        create.body.as_ref().expect("body")["HostConfig"]["Mounts"][0]["Target"],
        "/data"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/old-id/rename")
    );
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/new-id/start")
    );
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/new-id/rename")
    );
}

#[tokio::test]
async fn detached_hooks_complete_before_pre_update_mutation() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut state = MonitorState::default();
    let mut request = action(ActionKind::Update);
    request.pre_update_hook = Some("true".into());

    let outcome = service
        .action(
            LifecycleInvocation {
                request,
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect("detached pre-update hook");

    assert!(outcome.succeeded);
    let requests = requests(&fake);
    let start = requests
        .iter()
        .find(|request| request.path == "/exec/exec-id/start")
        .expect("detached exec start");
    assert_eq!(start.body.as_ref().expect("start body")["Detach"], true);
    assert!(
        requests
            .iter()
            .position(|request| request.path == "/exec/exec-id/json")
            < requests
                .iter()
                .position(|request| request.path == "/containers/create")
    );

    let report = service
        .run_detached_hook(HookRequest {
            container: scan_container(),
            command: "true".into(),
            timeout_seconds: 3,
            name: "pre-check".into(),
        })
        .await;
    assert_eq!(report, DetachedHookOutcome::Completed);
}

#[tokio::test]
async fn hook_completion_requires_running_false_and_numeric_exit() {
    let fake = FakeMutation::default();
    *fake.exec_exit_codes.lock().expect("exec exits") = vec![Some(0)];
    fake.statuses
        .lock()
        .expect("statuses")
        .insert("/exec/exec-id/json".into(), 200);
    let temp = tempfile::tempdir().expect("temp");
    let effects = service(&fake, store(&temp)).with_clock(Arc::new(FastClock::default()));
    let outcome = effects
        .run_detached_hook(HookRequest {
            container: scan_container(),
            command: "true".into(),
            timeout_seconds: 1,
            name: "pre-check".into(),
        })
        .await;
    assert_eq!(outcome, DetachedHookOutcome::Completed);

    let incomplete = FakeMutation::default();
    *incomplete.exec_exit_codes.lock().expect("exec exits") = vec![None; 12];
    let temp = tempfile::tempdir().expect("temp");
    let effects = service(&incomplete, store(&temp)).with_clock(Arc::new(FastClock::default()));
    let outcome = effects
        .run_detached_hook(HookRequest {
            container: scan_container(),
            command: "wait".into(),
            timeout_seconds: 1,
            name: "pre-check".into(),
        })
        .await;
    assert!(matches!(outcome, DetachedHookOutcome::Uncertain { .. }));
}

#[tokio::test]
async fn definite_hook_rejection_is_warning_and_does_not_poison() {
    let fake = FakeMutation::default();
    fake.statuses
        .lock()
        .expect("statuses")
        .insert("/exec/exec-id/start".into(), 409);
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let hook = HookRequest {
        container: scan_container(),
        command: "true".into(),
        timeout_seconds: 1,
        name: "pre-check".into(),
    };

    assert!(matches!(
        service.run_detached_hook(hook.clone()).await,
        DetachedHookOutcome::Warning { .. }
    ));
    let warning = <EffectsService as LifecycleService>::run_hook(&service, hook)
        .await
        .expect_err("definite rejection is logged as a warning");
    assert!(warning.recoverable);

    let mut state = MonitorState::default();
    service
        .action(
            LifecycleInvocation {
                request: action(ActionKind::Restart),
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect("warning does not poison restart");
    assert!(
        requests(&fake)
            .iter()
            .any(|request| request.path == "/containers/old-id/restart")
    );
}

#[tokio::test]
async fn notify_messages_match_python_without_leaking_hook_commands() {
    let fake = FakeMutation::default();
    *fake.fail_create.lock().expect("fail create") = true;
    let temp = tempfile::tempdir().expect("temp");
    let failure_service = service(&fake, store(&temp));
    let mut request = action(ActionKind::Update);
    request.pre_update_hook = Some("private-command".into());
    let mut state = MonitorState::default();

    let outcome = failure_service
        .action(
            LifecycleInvocation {
                request,
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect("notified failure");

    assert!(!outcome.succeeded);
    assert!(
        outcome
            .event_log
            .iter()
            .any(|line| line.starts_with("Rolled back app; recreate failed:"))
    );
    assert!(
        outcome
            .event_log
            .iter()
            .any(|line| line.starts_with("Failed to restart app:"))
    );
    assert!(
        !outcome
            .event_log
            .iter()
            .any(|line| line.contains("private-command"))
    );

    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let success_service = service(&fake, store(&temp));
    let mut state = MonitorState::default();
    let outcome = success_service
        .action(
            LifecycleInvocation {
                request: action(ActionKind::Recreate),
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect("notified success");
    assert!(
        outcome
            .event_log
            .contains(&"Stopping container app (unknown)".to_owned())
    );

    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let silent_service = service(&fake, store(&temp));
    let mut request = action(ActionKind::Recreate);
    request.notify = false;
    let outcome = silent_service
        .action(
            LifecycleInvocation {
                request,
                inspection: inspection(),
            },
            &mut MonitorState::default(),
        )
        .await
        .expect("silent success");
    assert_eq!(outcome.event_log, [] as [String; 0]);
}

#[tokio::test]
async fn uncertain_precheck_poison_blocks_restart_and_pre_update_never_swaps() {
    let fake = FakeMutation::default();
    fake.statuses
        .lock()
        .expect("statuses")
        .insert("/exec/exec-id/json".into(), 503);
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp)).with_clock(Arc::new(FastClock::default()));

    let error = <EffectsService as LifecycleService>::run_hook(
        &service,
        HookRequest {
            container: scan_container(),
            command: "true".into(),
            timeout_seconds: 1,
            name: "pre-check".into(),
        },
    )
    .await
    .expect_err("uncertain hook");
    assert!(!error.recoverable);

    let mut state = MonitorState::default();
    let action_error = service
        .action(
            LifecycleInvocation {
                request: action(ActionKind::Restart),
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect_err("poisoned container action is blocked");
    assert!(action_error.message.contains("uncertain hook"));
    assert!(
        requests(&fake)
            .iter()
            .all(|request| request.path != "/containers/old-id/restart")
    );
}

#[tokio::test]
async fn later_unrelated_hook_cannot_clear_unresolved_exec_identity() {
    let fake = FakeMutation::default();
    fake.statuses
        .lock()
        .expect("statuses")
        .insert("/exec/exec-id/json".into(), 503);
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp)).with_clock(Arc::new(FastClock::default()));
    let first = HookRequest {
        container: scan_container(),
        command: "first".into(),
        timeout_seconds: 1,
        name: "pre-check".into(),
    };
    <EffectsService as LifecycleService>::run_hook(&service, first)
        .await
        .expect_err("first uncertainty");

    let later = HookRequest {
        container: scan_container(),
        command: "unrelated".into(),
        timeout_seconds: 1,
        name: "post-check".into(),
    };
    let error = <EffectsService as LifecycleService>::run_hook(&service, later)
        .await
        .expect_err("unrelated hook cannot clear prior exec");
    assert!(error.message.contains("exec exec-id"));
    assert_eq!(
        requests(&fake)
            .iter()
            .filter(|request| request.path.ends_with("/exec"))
            .count(),
        1,
        "no second exec is created while the first identity is unresolved"
    );
}

#[tokio::test]
async fn missing_exec_uncertainty_clears_only_after_container_is_proven_absent() {
    let fake = FakeMutation::default();
    fake.statuses
        .lock()
        .expect("statuses")
        .insert("/exec/exec-id/json".into(), 503);
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp)).with_clock(Arc::new(FastClock::default()));
    let hook = HookRequest {
        container: scan_container(),
        command: "uncertain".into(),
        timeout_seconds: 1,
        name: "pre-check".into(),
    };
    <EffectsService as LifecycleService>::run_hook(&service, hook.clone())
        .await
        .expect_err("first hook uncertain");

    fake.statuses
        .lock()
        .expect("statuses")
        .remove("/exec/exec-id/json");
    fake.status_sequences
        .lock()
        .expect("status sequences")
        .insert(
            "/exec/exec-id/json".into(),
            std::collections::VecDeque::from([404, 200]),
        );
    fake.statuses
        .lock()
        .expect("statuses")
        .insert("/containers/old-id/json".into(), 404);
    <EffectsService as LifecycleService>::run_hook(&service, hook)
        .await
        .expect("same container absence resolves old exec uncertainty");

    let requests = requests(&fake);
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/old-id/json")
    );
}

#[tokio::test]
async fn uncertain_pre_update_fails_before_create_or_rename() {
    let fake = FakeMutation::default();
    fake.statuses
        .lock()
        .expect("statuses")
        .insert("/exec/exec-id/json".into(), 503);
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp)).with_clock(Arc::new(FastClock::default()));
    let mut state = MonitorState::default();
    let mut request = action(ActionKind::Update);
    request.pre_update_hook = Some("true".into());
    request.pre_update_timeout = 1;

    let outcome = service
        .action(
            LifecycleInvocation {
                request,
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect("hook failure is an action outcome");

    assert!(!outcome.succeeded);
    assert_eq!(state.upgrades["old-id"].status, "failed");
    assert!(requests(&fake).iter().all(|request| {
        request.path != "/containers/create" && request.path != "/containers/old-id/rename"
    }));
}

#[tokio::test]
async fn three_empty_recovery_stages_make_no_container_list_requests() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut state = MonitorState::default();

    for stage in ["stalled-upgrades", "manual-intervention", "failed-upgrades"] {
        assert_eq!(
            service
                .recover(stage, &mut state)
                .await
                .expect("no-op recovery"),
            Vec::<String>::new()
        );
    }

    assert!(
        requests(&fake)
            .iter()
            .all(|request| request.path != "/containers/json")
    );
}

#[tokio::test]
async fn recovery_promotes_unique_old_orphan_through_same_mutation_transport() {
    let fake = FakeMutation::default();
    let old_name = "app-guerite-old-12345678";
    let summary = json!({
        "Id": "old-id", "Names": [format!("/{old_name}")], "ImageID": "sha256:old",
        "State": "exited", "Created": 1, "Labels": {}
    });
    *fake.list.lock().expect("list") = vec![summary];
    fake.inspections.lock().expect("inspect").insert(
        "old-id".into(),
        json!({
            "Id": "old-id", "Name": format!("/{old_name}"), "Image": "sha256:old",
            "Created": "2025-01-01T00:00:00Z", "Config": {"Labels": {}},
            "State": {"Running": true}
        }),
    );
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "old-id".into(),
        UpgradeState {
            status: "in-progress".into(),
            base_name: Some("app".into()),
            original_image_id: Some("sha256:old".into()),
            ..UpgradeState::default()
        },
    );

    let events = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect("recover");
    let requests = requests(&fake);
    assert!(
        events
            .iter()
            .any(|event| event.contains("Promoted old container")),
        "recovery events: {events:?}; requests: {requests:?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/old-id/rename")
    );
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/old-id/start")
    );
}

#[tokio::test]
async fn recovery_and_prune_hold_when_initial_inspect_does_not_match_listed_id() {
    let fake = FakeMutation::default();
    *fake.list.lock().expect("list") = vec![json!({
        "Id": "listed-id", "Names": ["/app-guerite-old-12345678"], "ImageID": "sha256:old",
        "State": "exited", "Created": 1, "Labels": {}
    })];
    fake.inspections.lock().expect("inspect").insert(
        "listed-id".into(),
        json!({
            "Id": "another-id", "Name": "/app-guerite-old-12345678", "Image": "sha256:old",
            "State": {"Running": false, "Status": "exited"}
        }),
    );
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "listed-id".into(),
        UpgradeState {
            status: "in-progress".into(),
            original_image_id: Some("sha256:old".into()),
            ..UpgradeState::default()
        },
    );
    let before = state.upgrades.clone();
    let recovery = service.recover("stalled-upgrades", &mut state).await;
    let prune = service
        .prune(PruneRequest { notify: true }, &mut MonitorState::default())
        .await;
    for result in [recovery.map(|_| ()), prune.map(|_| ())] {
        let error = result.expect_err("mismatched inspect identity must hold the operation");
        assert!(error.recoverable && error.message.contains("identity"));
    }
    assert_eq!(state.upgrades, before);
    assert!(
        requests(&fake)
            .iter()
            .all(|request| request.method == http::Method::GET)
    );
}

#[tokio::test]
async fn quarantined_failed_container_is_listed_inspected_and_never_promoted() {
    let fake = FakeMutation::default();
    let failed_name = "app-guerite-failed-12345678";
    *fake.list.lock().expect("list") = vec![json!({
        "Id": "failed-id", "Names": [format!("/{failed_name}")], "ImageID": "sha256:failed",
        "State": "exited", "Created": 1, "Labels": {}
    })];
    fake.inspections.lock().expect("inspect").insert(
        "failed-id".into(),
        json!({
            "Id": "failed-id", "Name": format!("/{failed_name}"), "Image": "sha256:failed",
            "Created": "2025-01-01T00:00:00Z", "Config": {"Labels": {}},
            "State": {"Running": false}
        }),
    );
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "failed-id".into(),
        UpgradeState {
            status: "failed".into(),
            base_name: Some("app".into()),
            original_image_id: Some("sha256:failed".into()),
            ..UpgradeState::default()
        },
    );

    service
        .recover("failed-upgrades", &mut state)
        .await
        .expect("quarantine remains visible");

    let requests = requests(&fake);
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/json")
    );
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/failed-id/json")
    );
    assert!(requests.iter().all(|request| {
        request.path != "/containers/failed-id/rename"
            && request.path != "/containers/failed-id/start"
    }));
    assert!(state.upgrades.contains_key("failed-id"));
}

#[tokio::test]
async fn partial_recovery_failure_marks_persisted_state_failed_after_real_effects() {
    let fake = FakeMutation::default();
    let containers = [("a-id", "a", "sha256:a"), ("b-id", "b", "sha256:b")];
    *fake.list.lock().expect("list") = containers
        .iter()
        .map(|(id, base, image)| {
            json!({
                "Id": id, "Names": [format!("/{base}-guerite-old-12345678")],
                "ImageID": image, "State": "exited", "Created": 1, "Labels": {}
            })
        })
        .collect();
    for (id, base, image) in containers {
        fake.inspections.lock().expect("inspect").insert(
            id.into(),
            json!({
                "Id": id, "Name": format!("/{base}-guerite-old-12345678"), "Image": image,
                "Created": "2025-01-01T00:00:00Z", "Config": {"Labels": {}},
                "State": {"Running": true}
            }),
        );
    }
    fake.error_paths
        .lock()
        .expect("error paths")
        .insert("/containers/b-id/start".into());
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    let service = service(&fake, state_store.clone());
    let mut state = MonitorState::default();
    for (id, base, image) in [("a-id", "a", "sha256:a"), ("b-id", "b", "sha256:b")] {
        state.upgrades.insert(
            id.into(),
            UpgradeState {
                status: "in-progress".into(),
                base_name: Some(base.into()),
                original_image_id: Some(image.into()),
                ..UpgradeState::default()
            },
        );
    }

    let error = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect_err("second promotion fails");
    assert!(error.recoverable);
    assert_eq!(state.upgrades["a-id"].status, "in-progress");
    assert_eq!(state.upgrades["b-id"].status, "failed");
    let persisted = state_store.load().state;
    assert_eq!(persisted.upgrades["a-id"].status, "in-progress");
    assert_eq!(persisted.upgrades["b-id"].status, "failed");
    let requests = requests(&fake);
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/a-id/start")
    );
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/containers/b-id/rename")
    );
    assert!(
        requests
            .iter()
            .all(|request| request.method != http::Method::DELETE)
    );
}

#[tokio::test]
async fn expected_recovery_starts_only_the_existing_exact_id() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));

    service
        .start_expected_container("stable-existing-id", Duration::from_secs(2))
        .await
        .expect("bounded exact-ID start");

    let requests = requests(&fake);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, http::Method::POST);
    assert_eq!(requests[0].path, "/containers/stable-existing-id/start");
    assert!(requests[0].body.is_none());
}

#[tokio::test]
async fn held_replacement_journal_rejects_new_upgrade_before_any_docker_mutation() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    let service = service(&fake, state_store);
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "old-id".into(),
        UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:held".into()),
            started_at: Some(chrono::Utc::now() - chrono::Duration::minutes(1)),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            replacement_id: Some("held-replacement".into()),
            old_temp_name: Some("app-guerite-old-held-123".into()),
            replacement_temp_name: Some("app-guerite-new-held-123".into()),
        },
    );
    let original = state.clone();
    let mut request = action(ActionKind::Update);
    request.notify = true;
    request.target_image_id = Some("sha256:different-target".into());

    let outcome = service
        .action(
            LifecycleInvocation {
                request,
                inspection: inspection(),
            },
            &mut state,
        )
        .await
        .expect("journal refusal is represented by action outcome");

    assert!(!outcome.succeeded);
    assert_eq!(state, original, "held lineage must not be overwritten");
    assert!(
        outcome
            .event_log
            .iter()
            .any(|entry| entry.contains("unresolved replacement identity")),
        "action outcome: {:?}",
        outcome.event_log
    );
    assert!(
        requests(&fake)
            .iter()
            .all(|request| request.method == http::Method::GET),
        "journal refusal must precede create/rename/stop/start/delete"
    );
}

#[tokio::test]
async fn proven_cleanup_save_failure_is_reported_and_same_process_retry_does_not_repeat_delete() {
    let fake = FakeMutation::default();
    let old_temp = "app-guerite-old-old-id";
    let new_temp = "app-guerite-new-old-id";
    fake.inspections.lock().expect("inspect").insert(
        "old-id".into(),
        json!({
            "Id": "old-id", "Name": format!("/{old_temp}"), "Image": "sha256:old",
            "Created": "2020-01-01T00:00:00Z", "Config": {"Labels": {}},
            "State": {"Running": false}
        }),
    );
    fake.reinspection_overrides
        .lock()
        .expect("overrides")
        .insert(
            "old-id".into(),
            json!({
                "Id": "old-id", "Name": "/app", "Image": "sha256:old",
                "Created": "2020-01-01T00:00:00Z",
                "Config": {"Labels": {}, "Healthcheck": {"Test": ["CMD", "true"]}},
                "State": {"Running": true, "Status": "running", "Health": {"Status": "healthy"}}
            }),
        );
    fake.inspections.lock().expect("inspect").insert(
        "replacement-id".into(),
        json!({
            "Id": "replacement-id", "Name": format!("/{new_temp}"), "Image": "sha256:new",
            "Created": "2020-01-01T00:00:01Z", "Config": {"Labels": {}},
            "State": {"Running": false, "Status": "exited"}
        }),
    );
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    std::fs::create_dir(&state_store.paths().upgrades).expect("make upgrade save fail");
    let service = service(&fake, state_store);
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "old-id".into(),
        UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            started_at: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            replacement_id: Some("replacement-id".into()),
            old_temp_name: Some(old_temp.into()),
            replacement_temp_name: Some(new_temp.into()),
        },
    );

    let error = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect_err("terminal journal save failure is surfaced");
    assert!(!error.recoverable);
    assert!(error.message.contains("proven cleanup save"));
    let after_failure = requests(&fake);
    assert_eq!(
        after_failure
            .iter()
            .filter(|request| {
                request.method == http::Method::DELETE
                    && request.path == "/containers/replacement-id"
            })
            .count(),
        1
    );

    assert!(
        state.upgrades.is_empty(),
        "proven cleanup must leave no journal"
    );
    let retry = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect("same-process retry uses the empty authoritative state");
    assert_eq!(retry, [] as [String; 0]);
    assert_eq!(
        requests(&fake)
            .iter()
            .filter(|request| {
                request.method == http::Method::DELETE
                    && request.path == "/containers/replacement-id"
            })
            .count(),
        1,
        "same-process retry must not repeat the proved non-force delete"
    );
}

#[tokio::test]
async fn proven_replacement_cleanup_restores_old_then_deletes_exact_stopped_new_nonforce() {
    let fake = recovery_drift_fixture("none");
    let old_temp = "app-guerite-old-old-id";
    let new_temp = "app-guerite-new-old-id";
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    let service = service(&fake, state_store.clone());
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "old-id".into(),
        UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            started_at: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            replacement_id: Some("replacement-id".into()),
            old_temp_name: Some(old_temp.into()),
            replacement_temp_name: Some(new_temp.into()),
        },
    );

    let events = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect("proven cleanup");

    assert!(state.upgrades.is_empty());
    assert!(state_store.load().state.upgrades.is_empty());
    assert!(
        events
            .iter()
            .any(|event| event.contains("Removed stopped replacement"))
    );
    let requests = requests(&fake);
    let restore = requests
        .iter()
        .position(|request| request.path == "/containers/old-id/rename")
        .expect("restore rename");
    let start = requests
        .iter()
        .position(|request| request.path == "/containers/old-id/start")
        .expect("restore start");
    let remove = requests
        .iter()
        .find(|request| {
            request.path == "/containers/replacement-id" && request.method == http::Method::DELETE
        })
        .expect("replacement delete");
    let old_proof = requests
        .iter()
        .enumerate()
        .filter(|(_, request)| request.path == "/containers/old-id/json")
        .nth(1)
        .map(|(index, _)| index)
        .expect("post-start old proof");
    let delete_index = requests
        .iter()
        .position(|request| {
            request.path == "/containers/replacement-id" && request.method == http::Method::DELETE
        })
        .expect("delete index");
    let replacement_proofs: Vec<_> = requests
        .iter()
        .enumerate()
        .filter_map(|(index, request)| {
            (request.path == "/containers/replacement-id/json").then_some(index)
        })
        .collect();
    let [initial, prestart, final_proof] = replacement_proofs.as_slice() else {
        panic!("expected three replacement proofs: {replacement_proofs:?}");
    };
    assert!(
        *initial < restore
            && restore < *prestart
            && *prestart < start
            && start < old_proof
            && old_proof < *final_proof
            && *final_proof < delete_index
    );
    assert!(remove.query.contains(&("force".into(), "false".into())));
    assert!(remove.query.contains(&("v".into(), "false".into())));
}

#[tokio::test]
async fn running_replacement_is_rejected_before_any_mutation() {
    let fake = FakeMutation::default();
    let old_temp = "app-guerite-old-old-id";
    let new_temp = "app-guerite-new-old-id";
    fake.inspections.lock().expect("inspect").insert(
        "old-id".into(),
        json!({
            "Id": "old-id", "Name": format!("/{old_temp}"), "Image": "sha256:old",
            "Config": {"Labels": {}}, "State": {"Running": false}
        }),
    );
    fake.inspections.lock().expect("inspect").insert(
        "replacement-id".into(),
        json!({
            "Id": "replacement-id", "Name": format!("/{new_temp}"), "Image": "sha256:new",
            "Config": {"Labels": {}}, "State": {"Running": true}
        }),
    );
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "old-id".into(),
        UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            started_at: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            replacement_id: Some("replacement-id".into()),
            old_temp_name: Some(old_temp.into()),
            replacement_temp_name: Some(new_temp.into()),
        },
    );

    let events = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect("running replacement retained");
    assert_ne!(events, [] as [String; 0]);
    assert!(state.upgrades.contains_key("old-id"));
    assert!(
        requests(&fake)
            .iter()
            .all(|request| request.method == http::Method::GET)
    );
}

#[tokio::test]
async fn restore_or_final_cleanup_engine_error_preserves_complete_journal() {
    for failure_path in ["/containers/old-id/rename", "/containers/replacement-id"] {
        let fake = FakeMutation::default();
        let old_temp = "app-guerite-old-old-id";
        let new_temp = "app-guerite-new-old-id";
        fake.inspections.lock().expect("inspect").insert(
            "old-id".into(),
            json!({
                "Id": "old-id", "Name": format!("/{old_temp}"), "Image": "sha256:old",
                "Config": {"Labels": {}},
                "State": {"Running": false, "Status": "exited"}
            }),
        );
        fake.reinspection_overrides
            .lock()
            .expect("old final")
            .insert(
                "old-id".into(),
                json!({
                    "Id": "old-id", "Name": "/app", "Image": "sha256:old",
                    "Config": {"Labels": {}, "Healthcheck": {"Test": ["CMD", "true"]}},
                    "State": {"Running": true, "Status": "running", "Health": {"Status": "healthy"}}
                }),
            );
        fake.inspections.lock().expect("inspect").insert(
            "replacement-id".into(),
            json!({
                "Id": "replacement-id", "Name": format!("/{new_temp}"), "Image": "sha256:new",
                "Config": {"Labels": {}},
                "State": {"Running": false, "Status": "exited"}
            }),
        );
        fake.error_paths
            .lock()
            .expect("failure paths")
            .insert(failure_path.into());
        let temp = tempfile::tempdir().expect("temp");
        let state_store = store(&temp);
        let service = service(&fake, state_store.clone());
        let mut state = MonitorState::default();
        state.upgrades.insert(
            "old-id".into(),
            UpgradeState {
                original_image_id: Some("sha256:old".into()),
                target_image_id: Some("sha256:new".into()),
                started_at: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
                status: "in-progress".into(),
                base_name: Some("app".into()),
                replacement_id: Some("replacement-id".into()),
                old_temp_name: Some(old_temp.into()),
                replacement_temp_name: Some(new_temp.into()),
            },
        );

        state_store
            .save_upgrades(&state)
            .expect("seed durable upgrade");
        let mut state = state_store.load().state;
        let persisted_before = state.upgrades["old-id"].clone();
        let events = service
            .recover("stalled-upgrades", &mut state)
            .await
            .expect("transport failure is a safe hold");
        assert_eq!(events.len(), 1);
        assert!(events[0].contains("manual intervention"));
        assert!(events[0].contains("old-id"));
        assert_eq!(state.upgrades["old-id"], persisted_before);
        assert_eq!(
            state_store.load().state.upgrades["old-id"],
            persisted_before
        );
        let requests = requests(&fake);
        if failure_path.ends_with("/rename") {
            assert_eq!(
                requests
                    .iter()
                    .filter(|request| request.method != http::Method::GET)
                    .map(|request| request.path.as_str())
                    .collect::<Vec<_>>(),
                ["/containers/old-id/rename"]
            );
        } else {
            let mutations: Vec<_> = requests
                .iter()
                .filter(|request| request.method != http::Method::GET)
                .collect();
            assert_eq!(mutations.len(), 3);
            assert_eq!(mutations[0].path, "/containers/old-id/rename");
            assert_eq!(mutations[1].path, "/containers/old-id/start");
            assert_eq!(mutations[2].path, "/containers/replacement-id");
            assert_eq!(mutations[2].method, http::Method::DELETE);
            assert!(
                mutations[2]
                    .query
                    .contains(&("force".into(), "false".into()))
            );
        }
    }
}

fn recovery_drift_fixture(drift: &str) -> FakeMutation {
    let fake = FakeMutation::default();
    let old_temp = "app-guerite-old-old-id";
    let new_temp = "app-guerite-new-old-id";
    fake.inspections.lock().expect("inspect").insert(
        "old-id".into(),
        json!({
            "Id": "old-id", "Name": format!("/{old_temp}"), "Image": "sha256:old",
            "Config": {"Labels": {}},
            "State": {"Running": false, "Status": "exited"}
        }),
    );
    fake.inspections.lock().expect("inspect").insert(
        "replacement-id".into(),
        json!({
            "Id": "replacement-id", "Name": format!("/{new_temp}"), "Image": "sha256:new",
            "Config": {"Labels": {}},
            "State": {"Running": false, "Status": "exited"}
        }),
    );
    let mut old_final = json!({
        "Id": "old-id", "Name": "/app", "Image": "sha256:old",
        "Config": {"Labels": {}, "Healthcheck": {"Test": ["CMD", "true"]}},
        "State": {"Running": true, "Status": "running", "Health": {"Status": "healthy"}}
    });
    let mut replacement_final = json!({
        "Id": "replacement-id", "Name": format!("/{new_temp}"), "Image": "sha256:new",
        "Config": {"Labels": {}},
        "State": {"Running": false, "Status": "exited"}
    });
    match drift {
        "none" => {}
        "replacement-running" | "prestart-running" => {
            replacement_final["State"]["Running"] = json!(true);
        }
        "replacement-name" | "prestart-name" => replacement_final["Name"] = json!("/other"),
        "replacement-image" | "prestart-image" => {
            replacement_final["Image"] = json!("sha256:other");
        }
        "old-health" => old_final["State"]["Health"]["Status"] = json!("unhealthy"),
        "old-health-malformed" => old_final["State"]["Health"] = json!("healthy"),
        "old-paused" => old_final["State"]["Paused"] = json!(true),
        "old-restarting" => old_final["State"]["Restarting"] = json!(true),
        "old-status" => old_final["State"]["Status"] = json!("paused"),
        "old-final-null" => old_final = Value::Null,
        "replacement-final-malformed" => {
            replacement_final = json!({
                "Id": "replacement-id", "Name": format!("/{new_temp}"),
                "Image": "sha256:new", "State": "not-an-object"
            });
        }
        _ => unreachable!(),
    }
    fake.reinspection_overrides
        .lock()
        .expect("overrides")
        .insert("old-id".into(), old_final);
    fake.reinspection_overrides
        .lock()
        .expect("overrides")
        .insert("replacement-id".into(), replacement_final);
    if drift.starts_with("replacement-") {
        // Change the third read, after the original has started. The second
        // must still attest that the replacement is stopped before Start.
        fake.reinspection_override_at
            .lock()
            .expect("override index")
            .insert("replacement-id".into(), 3);
    }
    fake
}

async fn assert_recovery_drift_held(drift: &str) {
    let old_temp = "app-guerite-old-old-id";
    let new_temp = "app-guerite-new-old-id";
    let fake = recovery_drift_fixture(drift);
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    let service = service(&fake, state_store.clone());
    let mut state = MonitorState::default();
    state.health_backoff.insert(
        "old-id".into(),
        chrono::DateTime::parse_from_rfc3339("2030-01-01T00:00:00Z")
            .expect("backoff")
            .with_timezone(&chrono::Utc),
    );
    state.upgrades.insert(
        "old-id".into(),
        UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            started_at: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            replacement_id: Some("replacement-id".into()),
            old_temp_name: Some(old_temp.into()),
            replacement_temp_name: Some(new_temp.into()),
        },
    );

    state_store
        .save_upgrades(&state)
        .expect("persist prior upgrade evidence");
    let durable_before = state_store.load().state.upgrades;
    let events = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect("drift is held or restored fail-closed");
    assert_eq!(
        state_store.load().state.upgrades,
        durable_before,
        "{drift}: preserve authoritative evidence"
    );
    let requests = requests(&fake);
    assert!(state.upgrades.contains_key("old-id"), "{drift}");
    let held_before_start = drift.starts_with("prestart-");
    assert_eq!(
        requests
            .iter()
            .any(|request| request.path == "/containers/old-id/start"),
        !held_before_start,
        "{drift}: only fresh stopped evidence permits Start"
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path == "/containers/old-id/json")
            .count(),
        if held_before_start { 1 } else { 2 },
        "{drift}: initial and allowed post-restore proof"
    );
    let replacement_proofs = if drift.starts_with("replacement-") {
        3
    } else {
        2
    };
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path == "/containers/replacement-id/json")
            .count(),
        replacement_proofs,
        "{drift}: final replacement proof follows only a healthy old proof"
    );
    let rename = requests
        .iter()
        .find(|request| request.path == "/containers/old-id/rename")
        .expect("restore rename after valid initial evidence");
    assert_eq!(rename.method, http::Method::POST);
    assert!(
        requests
            .iter()
            .all(|request| request.method != http::Method::DELETE),
        "{drift}"
    );
    assert_eq!(events.len(), 1, "{drift}");
    assert!(events[0].contains("manual intervention"), "{drift}");
    assert!(state.health_backoff.contains_key("old-id"), "{drift}");
    assert_eq!(state.upgrades["old-id"].status, "in-progress", "{drift}");
    assert_eq!(
        state.upgrades["old-id"].replacement_id.as_deref(),
        Some("replacement-id"),
        "{drift}"
    );
}

#[tokio::test]
async fn final_replacement_drift_never_deletes_replacement() {
    for drift in [
        "replacement-running",
        "replacement-name",
        "replacement-image",
        "replacement-final-malformed",
    ] {
        assert_recovery_drift_held(drift).await;
    }
}

#[tokio::test]
async fn replacement_drift_after_original_rename_blocks_start_and_delete() {
    for drift in ["prestart-running", "prestart-name", "prestart-image"] {
        assert_recovery_drift_held(drift).await;
    }
}

#[tokio::test]
async fn dry_run_does_not_restore_or_delete_an_interrupted_upgrade() {
    let fake = recovery_drift_fixture("none");
    let temp = tempfile::tempdir().expect("temp");
    let state_store = store(&temp);
    let settings = Settings {
        dry_run: true,
        ..Settings::default()
    };
    let service = EffectsService::from_transport(
        Arc::new(fake.clone()),
        "1.47",
        settings,
        state_store.clone(),
    )
    .expect("dry-run service");
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "old-id".into(),
        UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            started_at: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            replacement_id: Some("replacement-id".into()),
            old_temp_name: Some("app-guerite-old-old-id".into()),
            replacement_temp_name: Some("app-guerite-new-old-id".into()),
        },
    );
    state
        .health_backoff
        .insert("old-id".into(), chrono::Utc::now());
    state_store
        .save_upgrades(&state)
        .expect("initial durable evidence");
    let journal = &state_store.paths().upgrades;
    let durable_before = std::fs::read(journal).expect("prior evidence");
    let before = state.clone();
    for phase in ["stalled-upgrades", "manual-intervention", "failed-upgrades"] {
        let events = service
            .recover(phase, &mut state)
            .await
            .expect("dry-run recovery hold");
        assert_eq!(events, [] as [String; 0]);
    }
    assert_eq!(state.upgrades, before.upgrades);
    assert_eq!(state.health_backoff, before.health_backoff);
    assert_eq!(
        std::fs::read(journal).expect("retained evidence"),
        durable_before
    );
    assert_eq!(requests(&fake), [] as [RawRequest; 0]);
}

#[tokio::test]
async fn unhealthy_or_missing_old_proof_never_deletes_replacement() {
    for drift in [
        "old-health",
        "old-health-malformed",
        "old-paused",
        "old-restarting",
        "old-status",
        "old-final-null",
    ] {
        assert_recovery_drift_held(drift).await;
    }
}

#[tokio::test]
async fn unresolved_legacy_snapshots_hold_once_per_identity_without_mutation() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let settings = guerite_native::Settings::default();
    let service =
        EffectsService::from_transport(Arc::new(fake.clone()), "1.47", settings, store(&temp))
            .expect("service");
    let mut state = MonitorState::default();
    for id in ["legacy-one", "legacy-two"] {
        state.upgrades.insert(
            id.into(),
            UpgradeState {
                status: "in-progress".into(),
                started_at: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
                base_name: Some(id.into()),
                ..UpgradeState::default()
            },
        );
    }

    let first = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect("held once");
    assert_eq!(first.len(), 2);
    assert!(state.upgrade_notified.contains("legacy-one"));
    assert!(state.upgrade_notified.contains("legacy-two"));
    let second = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect("held second");
    assert_eq!(second, [] as [String; 0]);

    let silent = guerite_effects::EffectsServiceOptions {
        recovery_notify: false,
        ..guerite_effects::EffectsServiceOptions::default()
    };
    state.upgrade_notified.clear();
    let service = service.with_options(silent);
    assert_eq!(
        service
            .recover("stalled-upgrades", &mut state)
            .await
            .expect("silent hold"),
        [] as [String; 0]
    );
    assert!(!state.upgrade_notified.contains("legacy-one"));
    assert!(!state.upgrade_notified.contains("legacy-two"));
    assert!(
        requests(&fake)
            .iter()
            .all(|request| request.method == http::Method::GET),
        "legacy missing snapshots must never reach mutation endpoints"
    );
}

#[tokio::test]
async fn legacy_or_incomplete_evidence_never_enables_replacement_delete() {
    for missing in ["replacement-id", "old-name", "new-name"] {
        let fake = FakeMutation::default();
        let temp = tempfile::tempdir().expect("temp");
        let service = service(&fake, store(&temp));
        let mut state = MonitorState::default();
        let mut evidence = UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            started_at: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            replacement_id: Some("replacement-id".into()),
            old_temp_name: Some("app-guerite-old-old-id".into()),
            replacement_temp_name: Some("app-guerite-new-old-id".into()),
        };
        match missing {
            "replacement-id" => evidence.replacement_id = None,
            "old-name" => evidence.old_temp_name = None,
            "new-name" => evidence.replacement_temp_name = None,
            _ => unreachable!(),
        }
        state.upgrades.insert("old-id".into(), evidence);
        let before = state.clone();

        let result = service.recover("stalled-upgrades", &mut state).await;
        assert!(result.is_err() || !state.upgrades.is_empty());
        assert_eq!(state.upgrades, before.upgrades);
        assert!(
            requests(&fake)
                .iter()
                .all(|request| request.method != http::Method::DELETE)
        );
    }
}

#[tokio::test]
async fn destructive_stalled_recovery_is_blocked_and_state_is_restored() {
    let fake = FakeMutation::default();
    let old_name = "app-guerite-old-12345678";
    let new_name = "app-guerite-new-12345678";
    *fake.list.lock().expect("list") = vec![
        json!({
            "Id": "old-id", "Names": [format!("/{old_name}")], "ImageID": "sha256:old",
            "State": "exited", "Created": 1, "Labels": {}
        }),
        json!({
            "Id": "new-id", "Names": [format!("/{new_name}")], "ImageID": "sha256:new",
            "State": "running", "Created": 1, "Labels": {}
        }),
    ];
    for (id, name, image, running) in [
        ("old-id", old_name, "sha256:old", true),
        ("new-id", new_name, "sha256:new", true),
    ] {
        fake.inspections.lock().expect("inspect").insert(
            id.into(),
            json!({
                "Id": id, "Name": format!("/{name}"), "Image": image,
                "Created": "2020-01-01T00:00:00Z", "Config": {"Labels": {}},
                "State": {"Running": running}
            }),
        );
    }
    fake.reinspection_overrides
        .lock()
        .expect("overrides")
        .insert(
            "old-id".into(),
            json!({
                "Id": "old-id", "Name": "/app", "Image": "sha256:old",
                "Created": "2020-01-01T00:00:00Z", "Config": {"Labels": {}},
                "State": {"Running": true, "Health": {"Status": "healthy"}}
            }),
        );
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "old-id".into(),
        UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            started_at: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            replacement_id: Some("new-id".into()),
            old_temp_name: Some(old_name.into()),
            replacement_temp_name: Some(new_name.into()),
        },
    );
    state.restart_fail_count.insert("old-id".into(), 3);
    state.restart_backoff.insert(
        "old-id".into(),
        chrono::Utc::now() + chrono::Duration::hours(1),
    );
    let before = state.clone();
    let events = service
        .recover("stalled-upgrades", &mut state)
        .await
        .expect("same-lineage delete remains fail-closed");

    assert!(
        events
            .iter()
            .any(|event| event.contains("fully proved recoverable replacement"))
    );
    assert_eq!(state.upgrades, before.upgrades);
    assert_eq!(state.restart_backoff, before.restart_backoff);
    assert_eq!(state.restart_fail_count, before.restart_fail_count);
    assert!(
        requests(&fake)
            .iter()
            .all(|request| request.method != http::Method::DELETE)
    );
}

fn stale_rollback_fixture() -> FakeMutation {
    let fake = FakeMutation::default();
    let old = (chrono::Utc::now() - chrono::Duration::hours(2)).to_rfc3339();
    let normal = json!({
        "Id": "normal-id", "Names": ["/app"], "ImageID": "sha256:normal",
        "State": "running", "Created": (chrono::Utc::now()).timestamp(), "Labels": {}
    });
    let rollback = json!({
        "Id": "rollback-id", "Names": ["/app-guerite-old-12345678"], "ImageID": "sha256:old",
        "State": "exited", "Created": (chrono::Utc::now() - chrono::Duration::hours(2)).timestamp(), "Labels": {}
    });
    *fake.list.lock().expect("list") = vec![normal, rollback];
    fake.inspections.lock().expect("inspect").insert(
        "normal-id".into(),
        json!({
            "Id": "normal-id", "Name": "/app", "Image": "sha256:normal",
            "Created": chrono::Utc::now().to_rfc3339(), "Config": {"Labels": {}},
            "State": {"Running": true}
        }),
    );
    fake.inspections.lock().expect("inspect").insert(
        "rollback-id".into(),
        json!({
            "Id": "rollback-id", "Name": "/app-guerite-old-12345678", "Image": "sha256:old",
            "Created": old, "Config": {"Labels": {}}, "State": {"Running": false, "Status": "exited"}
        }),
    );
    fake
}

#[tokio::test]
async fn stale_rollback_removal_and_prune_are_transcribed() {
    let fake = stale_rollback_fixture();
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));

    service
        .prune(PruneRequest { notify: true }, &mut MonitorState::default())
        .await
        .expect("stale prune");
    let requests = requests(&fake);
    let remove = requests
        .iter()
        .find(|request| {
            request.method == http::Method::DELETE && request.path == "/containers/rollback-id"
        })
        .expect("stale rollback remove");
    assert!(remove.query.contains(&("v".into(), "false".into())));
    assert!(remove.query.contains(&("force".into(), "false".into())));
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/images/prune")
    );
}

#[tokio::test]
async fn prune_reinspection_refuses_identity_drift_and_unproven_stopped_state() {
    for drift in [
        "id",
        "name",
        "image",
        "running",
        "unknown-running",
        "status",
        "unknown-status",
        "paused",
        "restarting",
        "malformed-restarting",
        "canonical-missing",
        "canonical-vanished",
        "canonical-id-drift",
        "canonical-renamed",
    ] {
        let fake = stale_rollback_fixture();
        let mut inspection = fake.inspections.lock().expect("inspect")["rollback-id"].clone();
        match drift {
            "id" => inspection["Id"] = json!("replacement-id"),
            "name" => inspection["Name"] = json!("/different"),
            "image" => inspection["Image"] = json!("sha256:changed"),
            "running" => inspection["State"]["Running"] = json!(true),
            "unknown-running" => {
                inspection["State"]
                    .as_object_mut()
                    .expect("state")
                    .remove("Running");
            }
            "status" => inspection["State"]["Status"] = json!("removing"),
            "unknown-status" => {
                inspection["State"]
                    .as_object_mut()
                    .expect("state")
                    .remove("Status");
            }
            "paused" => inspection["State"]["Paused"] = json!(true),
            "restarting" => inspection["State"]["Restarting"] = json!(true),
            "malformed-restarting" => inspection["State"]["Restarting"] = json!("true"),
            "canonical-missing" => {
                fake.statuses
                    .lock()
                    .expect("statuses")
                    .insert("/containers/normal-id/json".into(), 404);
            }
            "canonical-vanished" => {
                fake.status_sequences
                    .lock()
                    .expect("status sequences")
                    .insert("/containers/normal-id/json".into(), [200, 200, 404].into());
            }
            "canonical-id-drift" => {
                // The initial inventory and prune preflight both see the
                // expected container. Only the final inspect returns a
                // different ID, while keeping the expected canonical name.
                fake.reinspection_override_at
                    .lock()
                    .expect("override index")
                    .insert("normal-id".into(), 3);
                fake.reinspection_overrides
                    .lock()
                    .expect("reinspection overrides")
                    .insert("normal-id".into(), json!({"Id":"other-id", "Name":"/app"}));
            }
            "canonical-renamed" => {
                fake.reinspection_overrides
                    .lock()
                    .expect("reinspection overrides")
                    .insert(
                        "normal-id".into(),
                        json!({"Id":"normal-id", "Name":"/other"}),
                    );
            }
            _ => unreachable!(),
        }
        fake.reinspection_overrides
            .lock()
            .expect("reinspection overrides")
            .insert("rollback-id".into(), inspection);
        let temp = tempfile::tempdir().expect("temp");
        let settings = Settings {
            rollback_grace_seconds: 0,
            ..Settings::default()
        };
        let store = store(&temp);
        let service =
            EffectsService::from_transport(Arc::new(fake.clone()), "1.47", settings, store)
                .expect("service");

        let result = service
            .prune(PruneRequest { notify: true }, &mut MonitorState::default())
            .await;
        if drift == "canonical-missing" {
            let error = result.expect_err("an incomplete inventory must prevent prune");
            assert!(error.recoverable);
        } else {
            let report = result.expect("changed inventory skips prune without aborting scan");
            assert!(
                report
                    .messages
                    .iter()
                    .any(|message| message.contains("Skipping prune")),
                "prune must hold on {drift}"
            );
            if drift == "canonical-id-drift" {
                assert_eq!(
                    fake.inspection_counts.lock().expect("inspection counts")["normal-id"],
                    3
                );
                assert!(report.messages.iter().any(|message| {
                    message.contains("canonical counterpart for rollback-id could not be inspected")
                }));
            }
        }
        assert!(
            requests(&fake).iter().all(|request| {
                request.method != http::Method::DELETE && request.path != "/images/prune"
            }),
            "unexpected mutation on {drift}"
        );
    }
}

#[tokio::test]
async fn incomplete_upgrade_state_holds_prune_without_guessing_image_identity() {
    for status in ["in-progress", "failed"] {
        let fake = FakeMutation::default();
        let temp = tempfile::tempdir().expect("temp");
        let service = service(&fake, store(&temp));
        let mut state = MonitorState::default();
        state.upgrades.insert(
            "old-id".into(),
            UpgradeState {
                status: status.into(),
                ..UpgradeState::default()
            },
        );
        let before = state.upgrades.clone();
        let report = service
            .prune(PruneRequest { notify: true }, &mut state)
            .await
            .expect("prune hold");
        assert!(
            report
                .messages
                .iter()
                .any(|message| message.contains("Skipping prune")),
            "missing hold for {status}"
        );
        assert_eq!(state.upgrades, before);
        assert_eq!(requests(&fake), [] as [RawRequest; 0]);
    }
}

#[tokio::test]
async fn failed_upgrade_state_protects_both_images_before_any_prune_read() {
    let fake = FakeMutation::default();
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "old-id".into(),
        UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            status: "failed".into(),
            ..UpgradeState::default()
        },
    );

    let report = service
        .prune(PruneRequest { notify: true }, &mut state)
        .await
        .expect("protected prune");
    assert!(
        report
            .messages
            .iter()
            .any(|message| { message.contains("sha256:old") && message.contains("sha256:new") })
    );
    assert_eq!(requests(&fake), [] as [RawRequest; 0]);
}

#[tokio::test]
async fn prune_uses_transport_and_protects_unexpired_rollback_images() {
    let fake = FakeMutation::default();
    let now = chrono::Utc::now();
    let normal = json!({
        "Id": "normal-id", "Names": ["/app"], "ImageID": "sha256:normal",
        "State": "running", "Created": now.timestamp(), "Labels": {}
    });
    let rollback = json!({
        "Id": "rollback-id", "Names": ["/app-guerite-old-12345678"], "ImageID": "sha256:old",
        "State": "exited", "Created": now.timestamp(), "Labels": {}
    });
    *fake.list.lock().expect("list") = vec![normal.clone(), rollback];
    for id in ["normal-id", "rollback-id"] {
        fake.inspections.lock().expect("inspect").insert(
            id.into(),
            json!({
                "Id": id, "Name": if id == "normal-id" { "/app" } else { "/app-guerite-old-12345678" },
                "Image": if id == "normal-id" { "sha256:normal" } else { "sha256:old" },
                "Created": now.to_rfc3339(), "Config": {"Labels": {}},
                "State": {"Running": id == "normal-id"}
            }),
        );
    }
    let temp = tempfile::tempdir().expect("temp");
    let service = service(&fake, store(&temp));

    let protected = service
        .prune(PruneRequest { notify: true }, &mut MonitorState::default())
        .await
        .expect("prune");
    assert!(
        protected
            .messages
            .iter()
            .any(|event| event.contains("protected images"))
    );
    assert!(
        requests(&fake)
            .iter()
            .all(|request| request.path != "/images/prune")
    );

    *fake.list.lock().expect("list") = vec![normal];
    fake.requests.lock().expect("clear").clear();
    let pruned = service
        .prune(PruneRequest { notify: true }, &mut MonitorState::default())
        .await
        .expect("prune");
    assert!(pruned.messages.iter().any(|event| event == "Pruned images"));
    assert!(
        requests(&fake)
            .iter()
            .any(|request| request.path == "/images/prune")
    );
}
