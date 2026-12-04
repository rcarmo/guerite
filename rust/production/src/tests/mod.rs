use super::*;
use std::collections::BTreeSet;
use std::sync::Mutex;

#[derive(Clone, Debug)]
struct FakeDocker {
    summaries: Vec<guerite_docker::ContainerSummary>,
    inspections: BTreeMap<String, Value>,
    images: BTreeMap<String, Value>,
    pulls: Arc<Mutex<Vec<String>>>,
    removals: Arc<Mutex<Vec<String>>>,
}

impl FakeDocker {
    fn one_container() -> Self {
        let id = "sha256:container-raw";
        let image_id = "sha256:image-old-raw";
        Self {
            summaries: vec![guerite_docker::ContainerSummary {
                id: id.into(),
                image: "repo/app:latest".into(),
                image_id: image_id.into(),
                names: vec!["/api".into()],
                state: "running".into(),
                status: "Up".into(),
                labels: BTreeMap::from([("guerite.update".into(), "0 1 * * *".into())]),
            }],
            inspections: BTreeMap::from([(
                id.into(),
                serde_json::json!({
                    "Id": id,
                    "Name": "/api",
                    "Image": image_id,
                    "Config": {
                        "Image": "repo/app:latest",
                        "Labels": {"guerite.update": "0 1 * * *", "com.docker.compose.project": "stack"},
                        "Healthcheck": {"Test": ["CMD", "true"]}
                    },
                    "HostConfig": {"Links": ["/db:database"]},
                    "State": {
                        "Running": true,
                        "StartedAt": "2025-01-01T00:00:00Z",
                        "Health": {"Status": "healthy"}
                    },
                    "Mounts": [],
                    "NetworkSettings": {"Networks": {}}
                }),
            )]),
            images: BTreeMap::from([
                (
                    image_id.into(),
                    serde_json::json!({"Id": image_id, "RepoTags": ["repo/app:v1"]}),
                ),
                (
                    "repo/app:latest".into(),
                    serde_json::json!({"Id": "sha256:image-new-raw", "RepoTags": ["repo/app:v2"]}),
                ),
                (
                    "repo@sha256:abc".into(),
                    serde_json::json!({"Id": "sha256:abc", "RepoTags": []}),
                ),
            ]),
            pulls: Arc::new(Mutex::new(Vec::new())),
            removals: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl DockerEffects for FakeDocker {
    async fn list_all(&self) -> Result<Vec<guerite_docker::ContainerSummary>, String> {
        Ok(self.summaries.clone())
    }

    async fn list(&self, _label: &str) -> Result<Vec<guerite_docker::ContainerSummary>, String> {
        Ok(self.summaries.clone())
    }

    async fn inspect_container(&self, id: &str) -> Result<Value, String> {
        self.inspections
            .get(id)
            .cloned()
            .ok_or_else(|| "missing".into())
    }

    async fn inspect_image(&self, image: &str) -> Result<Value, String> {
        self.images
            .get(image)
            .cloned()
            .ok_or_else(|| "missing".into())
    }

    async fn pull_image(&self, repository: &str, tag: &str) -> Result<(), String> {
        self.pulls
            .lock()
            .expect("pull lock")
            .push(format!("{repository}|{tag}"));
        Ok(())
    }

    async fn remove_image(&self, image_id: &str) -> Result<(), String> {
        self.removals
            .lock()
            .expect("removal lock")
            .push(image_id.into());
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
struct FakeNotifications {
    values: Arc<Mutex<Vec<Notification>>>,
    startup_values: Arc<Mutex<Vec<Notification>>>,
    startup_failure: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl NotificationEffects for FakeNotifications {
    async fn notify(&self, notification: &Notification) -> Result<(), String> {
        self.values
            .lock()
            .expect("notification lock")
            .push(notification.clone());
        Ok(())
    }

    async fn startup_pushover(&self, notification: &Notification) -> Result<(), String> {
        self.startup_values
            .lock()
            .expect("startup notification lock")
            .push(notification.clone());
        let failure = self
            .startup_failure
            .lock()
            .expect("startup failure lock")
            .clone();
        if let Some(failure) = failure {
            return Err(failure);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
struct FakeState {
    saves: Arc<Mutex<Vec<MonitorState>>>,
}

impl StateEffects for FakeState {
    fn load(&self) -> LoadReport {
        LoadReport {
            state: MonitorState::default(),
            issues: Vec::new(),
        }
    }

    fn save(&self, state: &MonitorState) -> Result<(), String> {
        self.saves.lock().expect("state lock").push(state.clone());
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct UnavailableState;

impl StateEffects for UnavailableState {
    fn load(&self) -> LoadReport {
        LoadReport {
            state: MonitorState::default(),
            issues: Vec::new(),
        }
    }

    fn save(&self, _state: &MonitorState) -> Result<(), String> {
        Err("state disk unavailable".into())
    }
}

#[derive(Clone, Debug, Default)]
struct FakeLifecycle {
    invocations: Arc<Mutex<Vec<LifecycleInvocation>>>,
    prunes: Arc<Mutex<Vec<PruneRequest>>>,
}

#[async_trait]
impl LifecycleService for FakeLifecycle {
    async fn action(
        &self,
        invocation: LifecycleInvocation,
        state: &mut MonitorState,
    ) -> Result<ActionOutcome, EngineError> {
        state.guerite_created.insert("new-id".into());
        self.invocations
            .lock()
            .expect("lifecycle lock")
            .push(invocation);
        Ok(ActionOutcome::success())
    }

    async fn prune(
        &self,
        request: PruneRequest,
        state: &mut MonitorState,
    ) -> Result<PruneReport, EngineError> {
        state.known_initialized = true;
        self.prunes.lock().expect("prune lock").push(request);
        Ok(PruneReport {
            messages: vec!["Pruned images".into()],
        })
    }

    async fn run_hook(&self, _request: HookRequest) -> Result<(), EngineError> {
        Ok(())
    }

    async fn recover(
        &self,
        stage: &str,
        snapshot: &mut MonitorState,
    ) -> Result<Vec<String>, EngineError> {
        snapshot.known_initialized = true;
        Ok(vec![format!("recovered {stage}")])
    }
}

fn settings(directory: &Path) -> Settings {
    Settings {
        state_file: directory.join("state.json").to_string_lossy().into_owned(),
        ..Settings::default()
    }
}

fn engine(
    directory: &Path,
) -> (
    ProductionScanEngine,
    FakeDocker,
    FakeNotifications,
    FakeState,
    FakeLifecycle,
) {
    let production = ProductionSettings::new(settings(directory)).expect("settings");
    let docker = FakeDocker::one_container();
    let notifications = FakeNotifications::default();
    let state = FakeState::default();
    let lifecycle = FakeLifecycle::default();
    (
        ProductionScanEngine::from_parts(
            production,
            Arc::new(docker.clone()),
            Arc::new(notifications.clone()),
            Arc::new(state.clone()),
            Arc::new(lifecycle.clone()),
        ),
        docker,
        notifications,
        state,
        lifecycle,
    )
}

#[tokio::test]
async fn splits_image_references_like_docker_sdk() {
    for (reference, repository, tag) in [
        ("ubuntu", "ubuntu", "latest"),
        ("ubuntu:22.04", "ubuntu", "22.04"),
        (
            "localhost:5000/team/app",
            "localhost:5000/team/app",
            "latest",
        ),
        (
            "localhost:5000/team/app:dev",
            "localhost:5000/team/app",
            "dev",
        ),
        ("repo@sha256:abc", "repo", "sha256:abc"),
        ("sha256:abc", "sha256", "abc"),
        ("repo:", "repo", "latest"),
        ("repo@", "repo", "latest"),
    ] {
        assert_eq!(
            split_image_reference(reference),
            (repository.into(), tag.into())
        );
    }
    assert_eq!(
        image_name_after_pull("repo", "sha256:abc"),
        "repo@sha256:abc"
    );
    assert_eq!(image_name_after_pull("repo", "latest"), "repo:latest");
}

#[tokio::test]
async fn rejects_non_object_or_mismatched_inspect_id_before_serializing_scan_container() {
    let error = map_container_inspection(&serde_json::json!([])).expect_err("root must be object");
    assert!(error.message.contains("expected object"));

    let directory = tempfile::tempdir().expect("tempdir");
    let (engine, mut docker, _, _, _) = engine(directory.path());
    docker.inspections.insert(
        "sha256:container-raw".into(),
        serde_json::json!({
            "Id": "different-id",
            "Name": "/api",
            "Config": {},
            "HostConfig": {},
            "State": {"Running": true},
            "Mounts": [],
            "NetworkSettings": {"Networks": {}}
        }),
    );
    let docker = Arc::new(docker);
    let production = ProductionScanEngine::from_parts(
        engine.settings.clone(),
        docker.clone(),
        Arc::new(FakeNotifications::default()),
        Arc::new(FakeState::default()),
        Arc::new(FakeLifecycle::default()),
    );
    let error = production
        .list_by_label("guerite.update")
        .await
        .expect_err("mismatched ID");
    assert!(!error.recoverable);
    assert!(error.message.contains("differs from listed ID"));
}

#[test]
fn decodes_docker_endpoint_inspection_with_null_collections_and_static_ipam() {
    let inspection = map_container_inspection(&serde_json::json!({
        "Id": "container",
        "Name": "/app",
        "NetworkSettings": {"Networks": {
            "none": {
                "IPAMConfig": null, "Links": null, "Aliases": null, "DriverOpts": null,
                "GwPriority": 0, "IPAddress": "", "GlobalIPv6Address": "", "MacAddress": ""
            },
            "shared": {
                "IPAMConfig": {
                    "IPv4Address": "192.0.2.11", "IPv6Address": "2001:db8::11",
                    "LinkLocalIPs": ["169.254.1.1"]
                },
                "Aliases": ["app"], "Links": ["db:database"],
                "DriverOpts": {"option": "value"}, "GwPriority": 2
            },
            "dynamic": {"IPAddress": "192.0.2.12", "GlobalIPv6Address": "2001:db8::12"}
        }}
    }))
    .expect("Docker network inspection");
    let [dynamic, none, shared] = inspection.lifecycle.networks.as_slice() else {
        panic!("expected three networks");
    };
    assert_eq!(dynamic.network, "dynamic");
    assert_eq!(dynamic.ipv4_address, None);
    assert_eq!(dynamic.ipv6_address, None);
    assert_eq!(none.network, "none");
    assert_eq!(none.link_local_ips, [] as [String; 0]);
    assert!(none.driver_opts.is_empty());
    assert_eq!(none.links, None);
    assert_eq!(none.priority, Some(0));
    assert_eq!(shared.network, "shared");
    assert_eq!(shared.ipv4_address.as_deref(), Some("192.0.2.11"));
    assert_eq!(shared.ipv6_address.as_deref(), Some("2001:db8::11"));
    assert_eq!(shared.link_local_ips, ["169.254.1.1"]);
    assert_eq!(
        shared.aliases.as_deref(),
        Some(["app".to_owned()].as_slice())
    );
    assert_eq!(shared.links.as_ref().unwrap()["db"], "database");
    assert_eq!(shared.driver_opts["option"], "value");
    assert_eq!(shared.priority, Some(2));
}

#[test]
fn rejects_malformed_network_inspection_instead_of_dropping_options() {
    for invalid in [
        serde_json::json!({"DriverOpts": ["invalid"]}),
        serde_json::json!({"Links": [42]}),
        serde_json::json!({"IPAMConfig": {"LinkLocalIPs": "invalid"}}),
    ] {
        let error = map_container_inspection(&serde_json::json!({
            "Id": "container", "Name": "/app",
            "NetworkSettings": {"Networks": {"net": invalid}}
        }))
        .expect_err("invalid endpoint must not be re-used");
        assert!(
            error
                .message
                .contains("invalid Docker network attachment net")
        );
    }
}

#[tokio::test]
async fn maps_real_docker_shapes_and_preserves_raw_ids() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (engine, _, _, _, _) = engine(directory.path());
    let containers = engine.list_by_label("guerite.update").await.expect("list");

    assert_eq!(containers.len(), 1);
    let container = &containers[0];
    assert_eq!(container.view.id, "sha256:container-raw");
    assert_eq!(
        container.view.image_id.as_deref(),
        Some("sha256:image-old-raw")
    );
    assert_eq!(container.view.image_tags, ["repo/app:v1"]);
    assert_eq!(
        container.view.config_image.as_deref(),
        Some("repo/app:latest")
    );
    assert_eq!(container.view.links, ["/db:database"]);
    assert_eq!(container.view.health_status.as_deref(), Some("healthy"));
    assert_eq!(
        container.view.started_at.as_deref(),
        Some("2025-01-01T00:00:00Z")
    );
    assert_eq!(container.view.running, Some(true));
    assert!(container.has_healthcheck);
}

#[tokio::test]
async fn inspect_revocation_is_returned_even_when_the_list_filter_no_longer_matches() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (engine, _, _, _, _) = engine(directory.path());
    let observed = engine
        .list_by_label("guerite.health_check")
        .await
        .expect("fresh observation from stale list");
    let [container] = observed.as_slice() else {
        panic!("expected one inspection to reconcile the stale list");
    };
    assert_eq!(container.view.id, "sha256:container-raw");
    assert!(!container.view.labels.contains_key("guerite.health_check"));
    assert!(container.view.labels.contains_key("guerite.update"));
}

#[tokio::test]
async fn background_state_save_failure_is_recoverable() {
    let directory = tempfile::tempdir().expect("tempdir");
    let production = ProductionSettings::new(settings(directory.path())).expect("settings");
    let engine = ProductionScanEngine::from_parts(
        production,
        Arc::new(FakeDocker::one_container()),
        Arc::new(FakeNotifications::default()),
        Arc::new(UnavailableState),
        Arc::new(FakeLifecycle::default()),
    );
    let error = engine
        .save(&MonitorState::default())
        .await
        .expect_err("save failure");
    assert!(error.recoverable);
    assert!(error.message.contains("state disk unavailable"));
}

#[tokio::test]
async fn empty_healthcheck_is_not_a_healthcheck() {
    let mut raw = FakeDocker::one_container()
        .inspections
        .values()
        .next()
        .expect("inspection")
        .clone();
    raw["Config"]["Healthcheck"] = serde_json::json!({});
    let mapped = map_container_inspection(&raw).expect("map");
    assert!(!mapped.lifecycle.has_healthcheck);
}

#[tokio::test]
async fn each_scan_requires_its_own_inspection_before_dispatching_an_action() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (engine, _, _, _, lifecycle) = engine(directory.path());
    let previous = engine.for_scan();
    let container = previous
        .list_by_label("guerite.update")
        .await
        .expect("list")[0]
        .clone();
    drop(previous);
    let request = ActionRequest {
        kind: ActionKind::Restart,
        container,
        image_ref: "repo/app:latest".into(),
        target_image_id: None,
        failure_action: None,
        pre_update_hook: None,
        post_update_hook: None,
        pre_update_timeout: 60,
        post_update_timeout: 60,
        notify: false,
    };
    let next = engine.for_scan();
    let mut state = MonitorState::default();
    let rejected = next
        .action(request.clone(), &mut state)
        .await
        .expect_err("a previous scan must not authorise an action");
    assert!(rejected.message.contains("no inspected lifecycle snapshot"));
    assert_eq!(lifecycle.invocations.lock().expect("invocations").len(), 0);
    next.list_by_label("guerite.update")
        .await
        .expect("scan again");
    assert!(
        next.action(request, &mut state)
            .await
            .expect("current inspection")
            .succeeded
    );
    assert_eq!(lifecycle.invocations.lock().expect("invocations").len(), 1);
}

#[tokio::test]
async fn composes_pull_compare_notify_state_and_lifecycle_delegation() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (engine, docker, notifications, state, lifecycle) = engine(directory.path());
    let container = engine.list_by_label("guerite.update").await.expect("list")[0].clone();
    let pulled = engine
        .pull_image("repo/app:latest")
        .await
        .expect("pull")
        .expect("image pull");
    assert_eq!(pulled.id, "sha256:image-new-raw");
    assert!(guerite_native::monitor::needs_update(
        container.view.image_id.as_deref(),
        Some(&pulled.id)
    ));

    engine
        .notify(Notification {
            title: "Guerite on test".into(),
            body: "Found new repo/app:latest image".into(),
        })
        .await
        .expect("notify");
    assert_eq!(
        notifications.values.lock().expect("notifications")[0].body,
        "Found new repo/app:latest image"
    );

    let monitor = MonitorState {
        known_initialized: true,
        ..MonitorState::default()
    };
    engine.save_state_snapshot(&monitor).expect("save snapshot");
    assert_eq!(state.saves.lock().expect("saves").len(), 1);

    let request = ActionRequest {
        kind: ActionKind::Update,
        notify: true,
        container: container.clone(),
        image_ref: "repo/app:latest".into(),
        target_image_id: Some(pulled.id),
        failure_action: Some("update".into()),
        pre_update_hook: None,
        post_update_hook: None,
        pre_update_timeout: 60,
        post_update_timeout: 60,
    };
    let mut authoritative = MonitorState::default();
    let outcome = engine
        .action(request, &mut authoritative)
        .await
        .expect("action");
    assert!(outcome.succeeded);
    assert!(authoritative.guerite_created.contains("new-id"));
    let invocation = lifecycle
        .invocations
        .lock()
        .expect("lifecycle invocations")
        .clone();
    assert_eq!(invocation[0].inspection.id, "sha256:container-raw");
    assert_eq!(
        docker.pulls.lock().expect("pulls").as_slice(),
        ["repo/app|latest"]
    );

    engine
        .remove_old_image("api", Some("sha256:image-old-raw"), "sha256:image-new-raw")
        .await
        .expect("remove old");
    assert_eq!(
        docker.removals.lock().expect("removals").as_slice(),
        ["sha256:image-old-raw"]
    );
}

#[tokio::test]
async fn pull_inspection_failure_is_recoverable_and_does_not_lose_pull_identity() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (engine, docker, _, _, _) = engine(directory.path());
    let pulled = engine
        .pull_image("registry.invalid:5000/team/app")
        .await
        .expect("pull fallback");
    assert_eq!(pulled, None);
    assert_eq!(
        docker.pulls.lock().expect("pulls").as_slice(),
        ["registry.invalid:5000/team/app|latest"]
    );
}

#[tokio::test]
async fn prune_default_fails_closed() {
    let directory = tempfile::tempdir().expect("tempdir");
    let production = ProductionSettings::new(settings(directory.path())).expect("settings");
    let engine = ProductionScanEngine::from_parts(
        production,
        Arc::new(FakeDocker::one_container()),
        Arc::new(FakeNotifications::default()),
        Arc::new(FakeState::default()),
        Arc::new(UnavailableLifecycle),
    );
    let error = engine
        .prune(PruneRequest { notify: true }, &mut MonitorState::default())
        .await
        .expect_err("prune must fail closed");
    assert!(!error.recoverable);
    assert!(error.message.contains("refusing a no-op prune"));
}

#[tokio::test]
async fn prune_delegates_and_authoritative_save_is_wired() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (engine, _, _, _, lifecycle) = engine(directory.path());

    let prune = engine
        .prune(PruneRequest { notify: true }, &mut MonitorState::default())
        .await
        .expect("prune");
    assert_eq!(prune.messages, ["Pruned images"]);
    assert_eq!(
        lifecycle.prunes.lock().expect("prunes")[0],
        PruneRequest { notify: true }
    );
    let mut authoritative = MonitorState::default();
    let recovery = engine
        .recover("stalled-upgrades", &mut authoritative)
        .await
        .expect("mock recovery");
    assert_eq!(recovery, ["recovered stalled-upgrades"]);
    assert!(authoritative.known_initialized);
    engine
        .save(&MonitorState::default())
        .await
        .expect("authoritative state save");
}

#[test]
fn native_state_adapter_saves_and_loads_a_single_snapshot() {
    let directory = tempfile::tempdir().expect("tempdir");
    let production = ProductionSettings::new(settings(directory.path())).expect("settings");
    let native_state = NativeStateEffects {
        store: StateStore::new(production.paths.state.clone()),
        last_saved: Arc::new(Mutex::new(None)),
    };
    let engine = ProductionScanEngine::from_parts(
        production,
        Arc::new(FakeDocker::one_container()),
        Arc::new(FakeNotifications::default()),
        Arc::new(native_state),
        Arc::new(FakeLifecycle::default()),
    );
    let snapshot = MonitorState {
        known_initialized: true,
        known_container_ids: BTreeSet::from(["sha256:container-raw".into()]),
        ..MonitorState::default()
    };

    engine
        .save_state_snapshot(&snapshot)
        .expect("save snapshot");
    let loaded = engine.load_state_snapshot();
    assert!(loaded.issues.is_empty(), "{:?}", loaded.issues);
    assert_eq!(
        loaded.state.known_container_ids,
        snapshot.known_container_ids
    );
    assert!(
        !engine.paths().state.health_backoff.exists(),
        "empty absent Python health state must stay absent"
    );
    assert!(engine.paths().state.known_containers.is_file());
    assert!(engine.paths().state.upgrades.is_file());
    std::fs::remove_file(&engine.paths().state.known_containers).expect("remove known");
    engine
        .save_state_snapshot(&snapshot)
        .expect("unchanged save skipped");
    assert!(
        !engine.paths().state.known_containers.exists(),
        "unchanged snapshot must not rewrite state files"
    );
}

#[test]
fn hostname_uses_os_value_in_a_sterile_environment() {
    let fake_environment = std::iter::empty::<(String, String)>().collect::<BTreeMap<_, _>>();
    assert!(fake_environment.is_empty());
    assert_eq!(
        system_hostname_from(|| Ok(OsString::from("worker-17"))),
        "worker-17"
    );
    assert_eq!(
        system_hostname_from(|| Err(std::io::Error::other("hostname unavailable"))),
        "localhost"
    );
    assert_eq!(
        system_hostname_from(|| Ok(OsString::from("   "))),
        "localhost"
    );
    assert_eq!(
        system_hostname(),
        hostname::get()
            .expect("OS hostname")
            .into_string()
            .expect("Unicode hostname")
            .trim()
    );
    let directory = tempfile::tempdir().expect("tempdir");
    let production = ProductionSettings::new(settings(directory.path())).expect("settings");
    assert_eq!(production.hostname(), system_hostname());
}

fn startup_entries(count: usize) -> Vec<guerite_schedule::ScheduleEntry> {
    (0..count)
        .map(|index| guerite_schedule::ScheduleEntry {
            name: format!("app-{index:02}"),
            label: format!(
                "guerite.{}",
                if index % 2 == 0 { "update" } else { "restart" }
            ),
            expression: "* * * * *".into(),
        })
        .collect()
}

#[tokio::test]
async fn startup_announcement_matches_python_rows_and_pushover_only() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut configured = settings(directory.path());
    configured.notifications = BTreeSet::from(["startup".into()]);
    let production = ProductionSettings::new(configured).expect("settings");
    let hostname = production.hostname().to_owned();
    let notifications = FakeNotifications::default();
    let engine = ProductionScanEngine::from_parts(
        production,
        Arc::new(FakeDocker::one_container()),
        Arc::new(notifications.clone()),
        Arc::new(FakeState::default()),
        Arc::new(FakeLifecycle::default()),
    );
    let clock = guerite_schedule::Clock::new(1_735_732_800, "UTC");

    let announcement = engine
        .announce_startup(&startup_entries(12), &clock)
        .await
        .expect("announcement");

    assert_eq!(announcement.rows.len(), 10);
    assert_eq!(announcement.rows[0], "today 12:01 app-00 (update)");
    assert_eq!(announcement.rows[9], "today 12:01 app-09 (restart)");
    assert_eq!(
        announcement.log_message,
        format!("Upcoming checks: {}", announcement.rows.join("; "))
    );
    let expected = Notification {
        title: format!("Guerite on {hostname}"),
        body: format!(
            "Starting Guerite, checks scheduled for:\n{}",
            announcement.rows.join("\n")
        ),
    };
    assert_eq!(announcement.notification, Some(expected.clone()));
    assert_eq!(
        notifications.startup_values.lock().expect("startup")[0],
        expected
    );
    assert_eq!(
        notifications
            .values
            .lock()
            .expect("webhook-capable sink")
            .len(),
        0
    );
}

#[tokio::test]
async fn startup_no_checks_logs_without_notifying() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut configured = settings(directory.path());
    configured.notifications = BTreeSet::from(["startup".into()]);
    let notifications = FakeNotifications::default();
    let engine = ProductionScanEngine::from_parts(
        ProductionSettings::new(configured).expect("settings"),
        Arc::new(FakeDocker::one_container()),
        Arc::new(notifications.clone()),
        Arc::new(FakeState::default()),
        Arc::new(FakeLifecycle::default()),
    );

    let announcement = engine
        .announce_startup(&[], &guerite_schedule::Clock::new(1_735_732_800, "UTC"))
        .await
        .expect("announcement");

    assert_eq!(announcement.log_message, "No upcoming checks found");
    assert_eq!(announcement.rows, [] as [String; 0]);
    assert!(announcement.notification.is_none());
    assert_eq!(
        notifications.startup_values.lock().expect("startup").len(),
        0
    );
}

#[tokio::test]
async fn startup_appends_prune_and_falls_back_to_utc() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut configured = settings(directory.path());
    configured.notifications = BTreeSet::from(["startup".into()]);
    configured.prune_cron = Some("30 13 * * *".into());
    let engine = ProductionScanEngine::from_parts(
        ProductionSettings::new(configured).expect("settings"),
        Arc::new(FakeDocker::one_container()),
        Arc::new(FakeNotifications::default()),
        Arc::new(FakeState::default()),
        Arc::new(FakeLifecycle::default()),
    );

    let announcement = engine
        .announce_startup(
            &[],
            &guerite_schedule::Clock::new(1_735_732_800, "Not/A-Timezone"),
        )
        .await
        .expect("announcement");

    assert_eq!(announcement.rows, ["today 13:30 (prune)"]);
    assert!(
        announcement
            .notification
            .as_ref()
            .expect("notification")
            .body
            .ends_with("today 13:30 (prune)")
    );
}

#[tokio::test]
async fn startup_respects_invalid_crons_and_disabled_startup_event() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut configured = settings(directory.path());
    configured.notifications = BTreeSet::from(["update".into()]);
    let notifications = FakeNotifications::default();
    let engine = ProductionScanEngine::from_parts(
        ProductionSettings::new(configured).expect("settings"),
        Arc::new(FakeDocker::one_container()),
        Arc::new(notifications.clone()),
        Arc::new(FakeState::default()),
        Arc::new(FakeLifecycle::default()),
    );

    let entries = vec![guerite_schedule::ScheduleEntry {
        name: "invalid".into(),
        label: "guerite.update".into(),
        expression: "not-a-cron".into(),
    }];
    let announcement = engine
        .announce_startup(
            &entries,
            &guerite_schedule::Clock::new(1_735_732_800, "UTC"),
        )
        .await
        .expect("announcement");

    assert_eq!(announcement.log_message, "No upcoming checks found");
    assert!(announcement.notification.is_none());
    assert_eq!(
        notifications.startup_values.lock().expect("startup").len(),
        0
    );
}

#[tokio::test]
async fn startup_failure_is_reported_without_secret_or_sink_details() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut configured = settings(directory.path());
    configured.notifications = BTreeSet::from(["startup".into()]);
    let notifications = FakeNotifications::default();
    notifications
        .startup_failure
        .lock()
        .expect("failure")
        .replace("secret token at https://private.invalid".into());
    let engine = ProductionScanEngine::from_parts(
        ProductionSettings::new(configured).expect("settings"),
        Arc::new(FakeDocker::one_container()),
        Arc::new(notifications),
        Arc::new(FakeState::default()),
        Arc::new(FakeLifecycle::default()),
    );

    let announcement = engine
        .announce_startup(
            &startup_entries(1),
            &guerite_schedule::Clock::new(1_735_732_800, "UTC"),
        )
        .await
        .expect("non-fatal announcement");

    assert_eq!(
        announcement.notification_warning.as_deref(),
        Some("Startup Pushover delivery failed")
    );
    assert!(
        !announcement
            .notification_warning
            .as_deref()
            .unwrap()
            .contains("secret")
    );
}

#[test]
fn validates_persistent_paths_without_touching_live_files() {
    assert!(ProductionPaths::validate("relative/state.json").is_err());
    assert!(ProductionPaths::validate("/").is_err());
    let directory = tempfile::tempdir().expect("tempdir");
    let paths =
        ProductionPaths::validate(directory.path().join("state.json")).expect("absolute path");
    assert!(paths.state.health_backoff.is_absolute());
}
