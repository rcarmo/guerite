use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use guerite_lifecycle::{
    Clock, ContainerInspection, CreateContainerRequest, Engine, EngineError, EngineErrorKind,
    ExecInspection, FailurePoint, HealthOutcome, HealthStatus, HealthWaiter, Hook, HookKind,
    HookStartRequest, ImageInspection, JournalError, Lifecycle, LifecycleOptions, Mount,
    NetworkAttachment, OutcomeStatus, PollingHealthWaiter, StateUpgradeJournalFactory,
    UpgradeEffect, UpgradeJournal, UpgradeJournalFactory,
};
use guerite_state::{MonitorState, StatePaths, StateStore};
use serde_json::json;

#[derive(Clone, Debug, Default)]
struct TestClock {
    state: Arc<Mutex<Duration>>,
    wall: guerite_state::DateTime<guerite_state::Utc>,
}

impl TestClock {
    fn advance(&self, amount: Duration) {
        *self.state.lock().expect("clock") += amount;
    }
}

#[async_trait]
impl Clock for TestClock {
    fn now(&self) -> Duration {
        *self.state.lock().expect("clock")
    }

    fn wall_now(&self) -> guerite_state::DateTime<guerite_state::Utc> {
        self.wall
    }

    async fn sleep(&self, duration: Duration) {
        self.advance(duration);
    }
}

#[derive(Clone, Debug)]
struct FakeHealth {
    outcome: HealthOutcome,
}

#[async_trait]
impl HealthWaiter for FakeHealth {
    async fn wait(
        &self,
        _engine: &dyn Engine,
        _container_id: &str,
        _timeout: Duration,
        _clock: &dyn Clock,
    ) -> HealthOutcome {
        self.outcome
    }
}

#[derive(Clone, Debug)]
struct EngineState {
    transcript: Vec<String>,
    failures: BTreeMap<String, VecDeque<EngineError>>,
    create_requests: Vec<CreateContainerRequest>,
    hook_exit_codes: VecDeque<i64>,
    health_statuses: VecDeque<Result<HealthStatus, EngineError>>,
    connect_attempts: usize,
    fail_connect_at: Option<usize>,
    journal_failures: VecDeque<guerite_lifecycle::UpgradeStatus>,
    journal_fail_at: Option<usize>,
    journal_effects: Vec<UpgradeEffect>,
}

#[derive(Clone, Debug)]
struct FakeEngine {
    state: Arc<Mutex<EngineState>>,
}

impl FakeEngine {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(EngineState {
                transcript: Vec::new(),
                failures: BTreeMap::new(),
                create_requests: Vec::new(),
                hook_exit_codes: VecDeque::from([0]),
                health_statuses: VecDeque::new(),
                connect_attempts: 0,
                fail_connect_at: None,
                journal_failures: VecDeque::new(),
                journal_fail_at: None,
                journal_effects: Vec::new(),
            })),
        }
    }

    fn fail(&self, operation: &str, kind: EngineErrorKind, message: &str) {
        self.state
            .lock()
            .expect("engine state")
            .failures
            .entry(operation.into())
            .or_default()
            .push_back(EngineError::new(kind, message));
    }

    fn fail_connect_at(&self, attempt: usize) {
        self.state.lock().expect("engine state").fail_connect_at = Some(attempt);
    }

    fn set_hook_exits(&self, values: impl IntoIterator<Item = i64>) {
        self.state.lock().expect("engine state").hook_exit_codes = values.into_iter().collect();
    }

    fn set_health_statuses(&self, values: impl IntoIterator<Item = HealthStatus>) {
        self.state.lock().expect("engine state").health_statuses =
            values.into_iter().map(Ok).collect();
    }

    fn fail_journal(&self, status: guerite_lifecycle::UpgradeStatus) {
        self.state
            .lock()
            .expect("engine state")
            .journal_failures
            .push_back(status);
    }

    fn fail_journal_at(&self, call: usize) {
        self.state.lock().expect("engine state").journal_fail_at = Some(call);
    }

    fn journal_effects(&self) -> Vec<UpgradeEffect> {
        self.state
            .lock()
            .expect("engine state")
            .journal_effects
            .clone()
    }

    fn record(&self, operation: &str, detail: impl Into<String>) -> Result<(), EngineError> {
        let mut state = self.state.lock().expect("engine state");
        state
            .transcript
            .push(format!("{operation}:{}", detail.into()));
        state
            .failures
            .get_mut(operation)
            .and_then(VecDeque::pop_front)
            .map_or(Ok(()), Err)
    }

    fn transcript(&self) -> Vec<String> {
        self.state.lock().expect("engine state").transcript.clone()
    }

    fn requests(&self) -> Vec<CreateContainerRequest> {
        self.state
            .lock()
            .expect("engine state")
            .create_requests
            .clone()
    }
}

#[async_trait]
impl Engine for FakeEngine {
    async fn inspect_container(&self, container: &str) -> Result<ContainerInspection, EngineError> {
        self.record("inspect", container)?;
        Ok(source_container())
    }

    async fn inspect_image(&self, image: &str) -> Result<ImageInspection, EngineError> {
        self.record("inspect_image", image)?;
        Ok(ImageInspection {
            id: "sha256:new".into(),
        })
    }

    async fn rename_container(&self, container: &str, name: &str) -> Result<(), EngineError> {
        let key = if container == "old-id-12345678" && name.contains("guerite-old-") {
            "rename_old"
        } else if container == "new-id" && name == "app" {
            "rename_promote"
        } else if container == "new-id" && name.contains("guerite-new-") {
            "rename_new_back"
        } else if container == "new-id" && name.contains("guerite-failed-") {
            "rename_new_away"
        } else if container == "old-id-12345678" && name == "app" {
            "rename_restore"
        } else {
            "rename_other"
        };
        self.state
            .lock()
            .expect("engine state")
            .transcript
            .push(format!("{key}:{container}:{name}"));
        let failure = self
            .state
            .lock()
            .expect("engine state")
            .failures
            .get_mut(key)
            .and_then(VecDeque::pop_front);
        failure.map_or(Ok(()), Err)
    }

    fn validate_create(&self, _request: &CreateContainerRequest) -> Result<(), EngineError> {
        Ok(())
    }

    async fn create_container(
        &self,
        request: CreateContainerRequest,
    ) -> Result<String, EngineError> {
        let mut state = self.state.lock().expect("engine state");
        state.transcript.push(format!("create:{}", request.name));
        state.create_requests.push(request);
        state
            .failures
            .get_mut("create")
            .and_then(VecDeque::pop_front)
            .map_or_else(|| Ok("new-id".into()), Err)
    }

    async fn stop_container(
        &self,
        container: &str,
        timeout_seconds: Option<u64>,
    ) -> Result<(), EngineError> {
        self.record("stop", format!("{container}:{timeout_seconds:?}"))
    }

    async fn start_container(&self, container: &str) -> Result<(), EngineError> {
        let key = if container == "new-id" {
            "start_new"
        } else {
            "start_old"
        };
        self.record(key, container)
    }

    async fn restart_container(&self, container: &str) -> Result<(), EngineError> {
        self.record("restart_in_place", container)
    }

    async fn remove_container(&self, container: &str, force: bool) -> Result<(), EngineError> {
        let key = if force { "remove_new" } else { "remove_old" };
        self.record(key, format!("{container}:{force}"))
    }

    async fn connect_network(
        &self,
        container: &str,
        network: &NetworkAttachment,
    ) -> Result<(), EngineError> {
        let mut state = self.state.lock().expect("engine state");
        state
            .transcript
            .push(format!("connect:{container}:{}", network.network));
        state.connect_attempts += 1;
        if state.fail_connect_at == Some(state.connect_attempts) {
            return Err(EngineError::new(
                EngineErrorKind::Api,
                "selected network failed",
            ));
        }
        state
            .failures
            .get_mut("connect")
            .and_then(VecDeque::pop_front)
            .map_or(Ok(()), Err)
    }

    async fn disconnect_network(&self, container: &str, network: &str) -> Result<(), EngineError> {
        self.record("disconnect", format!("{container}:{network}"))
    }

    async fn health_status(&self, container: &str) -> Result<HealthStatus, EngineError> {
        self.record("health", container)?;
        self.state
            .lock()
            .expect("engine state")
            .health_statuses
            .pop_front()
            .unwrap_or(Ok(HealthStatus::Healthy))
    }

    async fn exec_create(
        &self,
        container: &str,
        command: &[String],
    ) -> Result<String, EngineError> {
        self.record("exec_create", format!("{container}:{command:?}"))?;
        Ok("exec-id".into())
    }

    async fn exec_start(&self, exec: &str, request: HookStartRequest) -> Result<(), EngineError> {
        self.record(
            "exec_start",
            format!("{exec}:{}", request.timeout.as_secs()),
        )
    }

    async fn inspect_exec(&self, exec: &str) -> Result<ExecInspection, EngineError> {
        self.record("exec_inspect", exec)?;
        let code = self
            .state
            .lock()
            .expect("engine state")
            .hook_exit_codes
            .pop_front()
            .unwrap_or(0);
        Ok(ExecInspection {
            exit_code: Some(code),
        })
    }
}

fn source_container() -> ContainerInspection {
    ContainerInspection {
        id: "old-id-12345678".into(),
        name: "app".into(),
        image_id: Some("sha256:old".into()),
        image_reference: Some("example/app:old".into()),
        config: serde_json::from_value(json!({
            "Cmd": ["serve"],
            "Shell": ["/bin/bash", "-c"],
            "Healthcheck": {"Test": ["CMD", "true"]}
        }))
        .expect("config map"),
        host_config: serde_json::from_value(json!({"NetworkMode": "bridge"})).expect("host config"),
        mounts: vec![Mount {
            mount_type: "volume".into(),
            name: Some("data".into()),
            driver: Some("remote".into()),
            writable: Some(false),
            ..Mount::default()
        }],
        networks: vec![NetworkAttachment {
            network: "front".into(),
            aliases: Some(vec!["app".into()]),
            mac_address: Some("02:42:ac:11:00:02".into()),
            ..NetworkAttachment::default()
        }],
        labels: BTreeMap::from([("guerite.update".into(), "*".into())]),
        has_healthcheck: true,
    }
}

fn hook(kind: HookKind, command: &str) -> Hook {
    Hook {
        kind,
        command: command.into(),
        timeout: Duration::from_secs(7),
    }
}

fn options() -> LifecycleOptions {
    LifecycleOptions {
        image_reference: "example/app:new".into(),
        target_image_id: Some("sha256:new".into()),
        is_upgrade: true,
        stop_timeout: Some(Duration::from_secs(9)),
        health_timeout: Duration::from_secs(20),
        pre_check: None,
        pre_update: None,
        post_update: None,
        post_check: None,
    }
}

#[derive(Debug, Default)]
struct AcceptJournal;

#[async_trait]
impl UpgradeJournal for AcceptJournal {
    async fn persist(&self, _effect: &UpgradeEffect) -> Result<(), JournalError> {
        Ok(())
    }
}

#[derive(Debug)]
struct RecordingJournal {
    container_id: String,
    state: Arc<Mutex<EngineState>>,
}

#[async_trait]
impl UpgradeJournal for RecordingJournal {
    async fn persist(&self, effect: &UpgradeEffect) -> Result<(), JournalError> {
        assert_eq!(effect.container_id, self.container_id, "journal binding");
        let mut state = self.state.lock().expect("journal state");
        state
            .transcript
            .push(format!("journal:{:?}", effect.status));
        state.journal_effects.push(effect.clone());
        let call = state.journal_effects.len();
        let result = if state.journal_fail_at == Some(call)
            || state.journal_failures.front() == Some(&effect.status)
        {
            state.journal_fail_at = None;
            state.journal_failures.pop_front();
            Err(JournalError::new("injected durability failure"))
        } else {
            Ok(())
        };
        drop(state);
        result
    }
}

#[derive(Debug)]
struct RecordingJournalFactory {
    state: Arc<Mutex<EngineState>>,
}

impl UpgradeJournalFactory for RecordingJournalFactory {
    fn for_upgrade(&self, effect: &UpgradeEffect) -> Result<Arc<dyn UpgradeJournal>, JournalError> {
        Ok(Arc::new(RecordingJournal {
            container_id: effect.container_id.clone(),
            state: self.state.clone(),
        }))
    }
}

#[derive(Debug)]
struct AcceptJournalFactory;

impl UpgradeJournalFactory for AcceptJournalFactory {
    fn for_upgrade(
        &self,
        _effect: &UpgradeEffect,
    ) -> Result<Arc<dyn UpgradeJournal>, JournalError> {
        Ok(Arc::new(AcceptJournal))
    }
}

static JOURNALS: AcceptJournalFactory = AcceptJournalFactory;

fn lifecycle<'a>(
    engine: &'a FakeEngine,
    clock: &'a TestClock,
    health: &'a FakeHealth,
) -> Lifecycle<'a> {
    Lifecycle::new(engine, clock, health).with_journal_factory(&JOURNALS)
}

#[tokio::test]
async fn durable_in_progress_precedes_hooks_and_failed_write_aborts_mutation() {
    let engine = FakeEngine::new();
    let clock = TestClock {
        state: Arc::new(Mutex::new(Duration::ZERO)),
        wall: guerite_state::DateTime::from_timestamp(1_700_000_123, 0).expect("wall time"),
    };
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let journals = RecordingJournalFactory {
        state: engine.state.clone(),
    };
    engine.fail_journal(guerite_lifecycle::UpgradeStatus::InProgress);
    let mut request = options();
    request.pre_check = Some(hook(HookKind::PreCheck, "never-run-secret"));

    let outcome = Lifecycle::new(&engine, &clock, &health)
        .with_journal_factory(&journals)
        .recreate(source_container(), request)
        .await;

    assert_eq!(outcome.failure_point, Some(FailurePoint::Journal));
    assert_eq!(outcome.status, OutcomeStatus::RolledBack);
    assert_eq!(engine.transcript(), ["journal:InProgress"]);
    assert_eq!(
        engine.journal_effects()[0].started_at.timestamp(),
        1_700_000_123
    );
}

#[tokio::test]
async fn replacement_checkpoint_failure_keeps_initial_durable_checkpoint() {
    let engine = FakeEngine::new();
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let journals = RecordingJournalFactory {
        state: engine.state.clone(),
    };
    engine.fail_journal_at(2);

    let outcome = Lifecycle::new(&engine, &clock, &health)
        .with_journal_factory(&journals)
        .recreate(source_container(), options())
        .await;

    assert_eq!(outcome.failure_point, Some(FailurePoint::Journal));
    let effects = engine.journal_effects();
    assert_eq!(effects.len(), 3);
    assert!(effects[0].replacement_id.is_none());
    assert_eq!(effects[1].replacement_id.as_deref(), Some("new-id"));
    assert!(
        engine
            .transcript()
            .iter()
            .all(|call| !call.starts_with("stop:"))
    );
}

#[tokio::test]
async fn missing_or_late_failing_journal_is_fail_closed() {
    let engine = FakeEngine::new();
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };

    let missing = Lifecycle::new(&engine, &clock, &health)
        .recreate(source_container(), options())
        .await;
    assert_eq!(missing.failure_point, Some(FailurePoint::Journal));
    assert_eq!(engine.transcript(), [] as [String; 0]);

    let engine = FakeEngine::new();
    let journals = RecordingJournalFactory {
        state: engine.state.clone(),
    };
    engine.fail_journal(guerite_lifecycle::UpgradeStatus::Completed);
    let failed_terminal = Lifecycle::new(&engine, &clock, &health)
        .with_journal_factory(&journals)
        .recreate(source_container(), options())
        .await;
    assert_eq!(failed_terminal.failure_point, Some(FailurePoint::Journal));
    assert_eq!(failed_terminal.status, OutcomeStatus::RollbackFailed);
    assert_eq!(engine.journal_effects().len(), 3);
    assert!(
        engine
            .transcript()
            .last()
            .is_some_and(|call| call == "journal:Completed")
    );
}

#[tokio::test]
async fn successful_upgrade_persists_terminal_journal_after_last_effect() {
    let engine = FakeEngine::new();
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let journals = RecordingJournalFactory {
        state: engine.state.clone(),
    };
    let outcome = Lifecycle::new(&engine, &clock, &health)
        .with_journal_factory(&journals)
        .recreate(source_container(), options())
        .await;
    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    let transcript = engine.transcript();
    assert_eq!(
        transcript.first().map(String::as_str),
        Some("journal:InProgress")
    );
    assert_eq!(
        transcript.last().map(String::as_str),
        Some("journal:Completed")
    );
    let effects = engine.journal_effects();
    assert_eq!(effects.len(), 3);
    assert_eq!(effects[1].replacement_id.as_deref(), Some("new-id"));
    let second = transcript
        .iter()
        .position(|call| call == "journal:InProgress")
        .expect("first journal");
    let checkpoint = transcript
        .iter()
        .enumerate()
        .filter(|(_, call)| call.as_str() == "journal:InProgress")
        .nth(1)
        .map(|(index, _)| index)
        .expect("replacement checkpoint");
    let stop = transcript
        .iter()
        .position(|call| call.starts_with("stop:"))
        .expect("stop");
    assert!(second < checkpoint && checkpoint < stop);
}

#[tokio::test]
async fn state_bound_journal_writes_python_upgrade_file() {
    let directory = std::env::temp_dir().join(format!("guerite-lifecycle-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("fixture directory");
    let primary = directory.join("state.json");
    let paths = StatePaths::from_primary(primary.to_string_lossy().into_owned());
    let store = StateStore::new(paths.clone());
    let state = Arc::new(Mutex::new(MonitorState::default()));
    let factory = StateUpgradeJournalFactory::new(state, store);
    let wall = guerite_state::DateTime::from_timestamp(1_700_000_123, 0).expect("wall time");
    let effect = UpgradeEffect {
        container_id: "old-id".into(),
        base_name: "app".into(),
        status: guerite_lifecycle::UpgradeStatus::InProgress,
        original_image_id: Some("sha256:old".into()),
        target_image_id: Some("sha256:new".into()),
        started_at: wall,
        replacement_id: Some("new-id".into()),
        old_temp_name: Some("app-guerite-old-old-id".into()),
        replacement_temp_name: Some("app-guerite-new-old-id".into()),
    };
    let journal = UpgradeJournalFactory::for_upgrade(&factory, &effect).expect("bound journal");
    journal.persist(&effect).await.expect("durable write");
    let raw = std::fs::read_to_string(&paths.upgrades).expect("upgrade file");
    let parsed: serde_json::Value = serde_json::from_str(&raw).expect("JSON");
    assert_eq!(parsed["old-id"]["status"], "in-progress");
    assert_eq!(parsed["old-id"]["started_at"], "2023-11-14T22:15:23+00:00");
    assert_eq!(parsed["old-id"]["replacement_id"], "new-id");
    assert_eq!(parsed["old-id"]["old_temp_name"], "app-guerite-old-old-id");
    assert_eq!(
        parsed["old-id"]["replacement_temp_name"],
        "app-guerite-new-old-id"
    );
    let mut overwrite = effect.clone();
    overwrite.replacement_id = None;
    overwrite.old_temp_name = None;
    overwrite.replacement_temp_name = None;
    let rejected = journal
        .persist(&overwrite)
        .await
        .expect_err("evidence overwrite refused");
    assert!(
        rejected
            .to_string()
            .contains("unresolved replacement identity")
    );
    let retained = StateStore::new(paths.clone()).load().state;
    assert_eq!(
        retained.upgrades["old-id"].replacement_id.as_deref(),
        Some("new-id")
    );
    overwrite = effect;
    overwrite.base_name = "other".into();
    journal
        .persist(&overwrite)
        .await
        .expect_err("base identity drift refused");
    assert_eq!(
        StateStore::new(paths).load().state.upgrades["old-id"]
            .base_name
            .as_deref(),
        Some("app")
    );
    let _ = std::fs::remove_dir_all(directory);
}

#[tokio::test]
async fn success_transcript_preserves_swap_hook_and_upgrade_order() {
    let engine = FakeEngine::new();
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    engine.set_hook_exits([0, 75, 1, 0]);
    let mut request = options();
    request.pre_check = Some(hook(HookKind::PreCheck, "check"));
    request.pre_update = Some(hook(HookKind::PreUpdate, "before"));
    request.post_update = Some(hook(HookKind::PostUpdate, "after"));
    request.post_check = Some(hook(HookKind::PostCheck, "verify"));

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), request)
        .await;

    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    assert_eq!(outcome.hooks.len(), 4);
    assert_eq!(outcome.releasable_old_image_ids, ["sha256:old"]);
    assert_eq!(outcome.protected_image_ids, [] as [String; 0]);
    assert_eq!(
        outcome.upgrade_effects[0].status,
        guerite_lifecycle::UpgradeStatus::Completed
    );
    assert_eq!(outcome.warnings.len(), 2, "mount + hook exit 1");
    let transcript = engine.transcript();
    assert_eq!(
        transcript[0],
        "exec_create:old-id-12345678:[\"sh\", \"-c\", \"check\"]"
    );
    let old = transcript
        .iter()
        .position(|call| call.starts_with("rename_old:"))
        .expect("old rename");
    let create = transcript
        .iter()
        .position(|call| call.starts_with("create:"))
        .expect("create");
    let stop = transcript
        .iter()
        .position(|call| call.starts_with("stop:"))
        .expect("stop");
    let connect = transcript
        .iter()
        .position(|call| call.starts_with("connect:"))
        .expect("connect");
    let start = transcript
        .iter()
        .position(|call| call.starts_with("start_new:"))
        .expect("start");
    let promote = transcript
        .iter()
        .position(|call| call.starts_with("rename_promote:"))
        .expect("promote");
    let remove = transcript
        .iter()
        .position(|call| call.starts_with("remove_old:"))
        .expect("remove");
    assert!(
        old < create
            && create < stop
            && stop < connect
            && connect < start
            && start < promote
            && promote < remove
    );

    let request = &engine.requests()[0];
    assert_eq!(request.image, "example/app:new");
    assert_eq!(request.name, "app-guerite-new-old-id-1");
    assert!(request.source_has_shell_config);
    assert_eq!(request.host_config["NetworkMode"], "bridge");
}

#[tokio::test]
async fn ordinary_recreate_and_surviving_old_protect_old_image() {
    let engine = FakeEngine::new();
    engine.fail("remove_old", EngineErrorKind::Api, "old remains");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut request = LifecycleOptions::recreate("example/app:new");
    request.health_timeout = Duration::from_secs(20);
    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), request)
        .await;
    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    assert_eq!(outcome.releasable_old_image_ids, [] as [String; 0]);
    assert_eq!(outcome.protected_image_ids, ["sha256:old"]);

    let engine = FakeEngine::new();
    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(
            source_container(),
            LifecycleOptions::recreate("example/app:new"),
        )
        .await;
    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    assert_eq!(outcome.releasable_old_image_ids, [] as [String; 0]);
    assert_eq!(outcome.protected_image_ids, ["sha256:old"]);
}

#[tokio::test]
async fn empty_mac_and_ordinary_marker_name_do_not_widen_effects() {
    let engine = FakeEngine::new();
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut source = source_container();
    source.name = "service-guerite-worker".into();
    source.networks[0].mac_address = Some(String::new());
    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source, options())
        .await;
    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    assert_eq!(outcome.base_name, "service-guerite-worker");
    assert!(
        engine
            .transcript()
            .iter()
            .all(|call| !call.starts_with("connect:"))
    );

    let nested_engine = FakeEngine::new();
    let mut nested = source_container();
    nested.name = "service-guerite-old-a-guerite-new-b".into();
    let nested_outcome = lifecycle(&nested_engine, &clock, &health)
        .recreate(nested, options())
        .await;
    assert_eq!(nested_outcome.base_name, "service");
}

#[tokio::test]
async fn hook_warnings_never_echo_commands() {
    let engine = FakeEngine::new();
    engine.set_hook_exits([17]);
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let secret = "printf deployment-value-must-not-log";
    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(
            source_container(),
            LifecycleOptions {
                pre_check: Some(hook(HookKind::PreCheck, secret)),
                ..options()
            },
        )
        .await;
    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    assert!(
        outcome
            .warnings
            .iter()
            .all(|warning| !warning.contains(secret))
    );
    assert!(outcome.hooks.iter().all(|observation| {
        format!("{observation:?}").contains("Warning")
            && !format!("{observation:?}").contains(secret)
    }));
}

#[tokio::test]
async fn stop_failure_continues_and_old_remove_failure_is_nonfatal() {
    let engine = FakeEngine::new();
    engine.fail("stop", EngineErrorKind::Api, "stop refused");
    engine.fail("remove_old", EngineErrorKind::Api, "stale rollback");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), options())
        .await;

    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    assert_eq!(outcome.protected_image_ids, ["sha256:old"]);
    assert_eq!(outcome.releasable_old_image_ids, [] as [String; 0]);
    assert!(
        outcome
            .warnings
            .iter()
            .any(|warning| warning.contains("continuing"))
    );
    assert!(
        outcome
            .warnings
            .iter()
            .any(|warning| warning.contains("remove old rollback"))
    );
}

#[tokio::test]
async fn stop_failure_blocks_new_start_for_writable_shared_volume() {
    let engine = FakeEngine::new();
    engine.fail("stop", EngineErrorKind::Api, "stop refused");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut source = source_container();
    source.mounts[0].writable = Some(true);
    source.mounts[0].mode = Some("rw,nocopy".into());

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source, options())
        .await;

    assert_eq!(outcome.status, OutcomeStatus::RolledBack);
    assert_eq!(
        outcome.failure_point,
        Some(FailurePoint::StopOldSharedMount)
    );
    assert!(
        outcome
            .failure
            .as_deref()
            .is_some_and(|failure| { failure.contains("writable shared mount") })
    );
    let transcript = engine.transcript();
    assert!(
        transcript
            .iter()
            .any(|call| call.starts_with("remove_new:new-id:true"))
    );
    assert!(
        transcript
            .iter()
            .all(|call| !call.starts_with("start_new:"))
    );
    assert!(
        transcript
            .iter()
            .all(|call| !call.starts_with("remove_old:"))
    );
    assert!(transcript.iter().all(|call| !call.contains("volume")));
}

#[tokio::test]
async fn stop_failure_blocks_new_start_for_ambiguous_writable_bind() {
    let engine = FakeEngine::new();
    engine.fail("stop", EngineErrorKind::Api, "stop refused");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut source = source_container();
    source.mounts.clear();
    source.host_config = serde_json::from_value(json!({
        "Binds": ["/srv/app-data:/data"]
    }))
    .expect("host config");

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source, options())
        .await;

    assert_eq!(outcome.status, OutcomeStatus::RolledBack);
    assert_eq!(
        outcome.failure_point,
        Some(FailurePoint::StopOldSharedMount)
    );
    assert!(
        engine
            .transcript()
            .iter()
            .all(|call| !call.starts_with("start_new:"))
    );
}

#[tokio::test]
async fn stop_failure_blocks_new_start_when_inspect_access_modes_disagree() {
    for (writable, mode) in [(true, "ro"), (false, "rw"), (false, "ro,rw")] {
        let engine = FakeEngine::new();
        engine.fail("stop", EngineErrorKind::Api, "stop refused");
        let clock = TestClock::default();
        let health = FakeHealth {
            outcome: HealthOutcome::Healthy,
        };
        let mut source = source_container();
        source.mounts = vec![Mount {
            mount_type: "bind".into(),
            source: Some("/srv/data".into()),
            destination: Some("/data".into()),
            writable: Some(writable),
            mode: Some(mode.into()),
            ..Mount::default()
        }];
        let outcome = lifecycle(&engine, &clock, &health)
            .recreate(source, options())
            .await;
        assert_eq!(
            outcome.failure_point,
            Some(FailurePoint::StopOldSharedMount),
            "RW={writable}, Mode={mode}"
        );
        assert!(
            engine
                .transcript()
                .iter()
                .all(|call| !call.starts_with("start_new:"))
        );
    }
}

#[tokio::test]
async fn stop_failure_continues_for_explicitly_read_only_bind() {
    let engine = FakeEngine::new();
    engine.fail("stop", EngineErrorKind::Api, "stop refused");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut source = source_container();
    source.mounts.clear();
    source.host_config = serde_json::from_value(json!({
        "Binds": ["/srv/reference:/reference:ro,z"]
    }))
    .expect("host config");

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source, options())
        .await;

    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    assert!(
        engine
            .transcript()
            .iter()
            .any(|call| call.starts_with("start_new:"))
    );
}

#[tokio::test]
async fn all_primary_failure_points_roll_back_with_expected_tail() {
    let cases = [
        ("rename_old", FailurePoint::RenameOld, false),
        ("create", FailurePoint::Create, true),
        ("connect", FailurePoint::ConnectMacNetwork, true),
        ("start_new", FailurePoint::StartNew, true),
        ("rename_promote", FailurePoint::PromoteNew, true),
    ];
    for (operation, point, old_renamed) in cases {
        let engine = FakeEngine::new();
        engine.fail(operation, EngineErrorKind::Api, operation);
        let clock = TestClock::default();
        let health = FakeHealth {
            outcome: HealthOutcome::Healthy,
        };
        let outcome = lifecycle(&engine, &clock, &health)
            .recreate(source_container(), options())
            .await;
        assert_eq!(outcome.failure_point, Some(point), "{operation}");
        assert_eq!(outcome.status, OutcomeStatus::RolledBack, "{operation}");
        assert_eq!(outcome.protected_image_ids, ["sha256:old"], "{operation}");
        assert_eq!(
            outcome
                .rollback
                .as_ref()
                .expect("rollback")
                .old_name_restored,
            old_renamed,
            "{operation}"
        );
        if old_renamed {
            let transcript = engine.transcript().join("\n");
            let remove_new = transcript.find("remove_new:new-id:true");
            let restore = transcript.find("rename_restore:old-id-12345678:app");
            assert!(
                remove_new < restore,
                "new removal must free the name first: {transcript}"
            );
        }
    }
}

#[tokio::test]
async fn mac_network_partial_attachment_is_disconnected_before_container_rollback() {
    let engine = FakeEngine::new();
    engine.fail_connect_at(2);
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut source = source_container();
    source.networks.push(NetworkAttachment {
        network: "back".into(),
        mac_address: Some("02:42:ac:11:00:03".into()),
        ..NetworkAttachment::default()
    });

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source, options())
        .await;

    assert_eq!(outcome.failure_point, Some(FailurePoint::ConnectMacNetwork));
    let transcript = engine.transcript();
    let disconnect = transcript
        .iter()
        .position(|call| call == "disconnect:new-id:front")
        .expect("disconnect first attachment");
    let remove = transcript
        .iter()
        .position(|call| call.starts_with("remove_new:"))
        .expect("remove new container");
    assert!(disconnect < remove);
}

#[tokio::test]
async fn health_failure_rolls_back_before_promotion() {
    let engine = FakeEngine::new();
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Failed {
            last: HealthStatus::Unhealthy,
        },
    };
    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), options())
        .await;
    assert_eq!(outcome.failure_point, Some(FailurePoint::Health));
    assert_eq!(outcome.status, OutcomeStatus::RolledBack);
    assert!(
        !engine
            .transcript()
            .iter()
            .any(|call| call.starts_with("rename_promote:"))
    );
}

#[tokio::test]
async fn rollback_retries_new_removal_after_renaming_it_away() {
    let engine = FakeEngine::new();
    engine.fail(
        "rename_promote",
        EngineErrorKind::Api,
        "late promote failure",
    );
    engine.fail("remove_new", EngineErrorKind::Api, "first remove failed");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), options())
        .await;

    let rollback = outcome.rollback.expect("rollback");
    assert!(rollback.success);
    assert!(rollback.new_removed);
    let transcript = engine.transcript();
    let first = transcript
        .iter()
        .position(|call| call.starts_with("remove_new:"))
        .expect("first remove");
    let rename = transcript
        .iter()
        .position(|call| call.starts_with("rename_new_away:"))
        .expect("rename away");
    let second = transcript
        .iter()
        .enumerate()
        .filter(|(_, call)| call.starts_with("remove_new:"))
        .nth(1)
        .map(|(index, _)| index)
        .expect("second remove");
    let restore = transcript
        .iter()
        .position(|call| call.starts_with("rename_restore:"))
        .expect("restore");
    assert!(first < rename && rename < second && second < restore);
}

#[tokio::test]
async fn rollback_reports_survivors_and_protects_both_images_when_remove_sticks() {
    let engine = FakeEngine::new();
    engine.fail("start_new", EngineErrorKind::Api, "start failed");
    engine.fail("remove_new", EngineErrorKind::Api, "remove one");
    engine.fail("remove_new", EngineErrorKind::Api, "remove two");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), options())
        .await;

    assert_eq!(outcome.status, OutcomeStatus::RollbackFailed);
    assert_eq!(outcome.failure_point, Some(FailurePoint::Rollback));
    assert_eq!(outcome.protected_image_ids, ["sha256:new", "sha256:old"]);
    let rollback = outcome.rollback.expect("rollback");
    assert_eq!(
        rollback.survivor_container_ids,
        ["new-id", "old-id-12345678"]
    );
    assert!(rollback.old_name_restored);
    assert!(!rollback.old_start_attempted);
    assert!(
        engine
            .transcript()
            .iter()
            .all(|call| !call.starts_with("start_old:"))
    );
}

#[tokio::test]
async fn restored_original_that_cannot_start_is_a_failed_rollback() {
    let engine = FakeEngine::new();
    engine.fail(
        "start_new",
        EngineErrorKind::Api,
        "replacement start failed",
    );
    engine.fail("start_old", EngineErrorKind::Api, "original start failed");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), options())
        .await;
    assert_eq!(outcome.status, OutcomeStatus::RollbackFailed);
    assert_eq!(outcome.failure_point, Some(FailurePoint::Rollback));
    assert_eq!(outcome.protected_image_ids, ["sha256:old"]);
    assert!(
        outcome
            .upgrade_effects
            .iter()
            .all(|effect| effect.status == guerite_lifecycle::UpgradeStatus::Failed)
    );
    let rollback = outcome.rollback.expect("rollback");
    assert!(rollback.old_name_restored && rollback.old_start_attempted && rollback.new_removed);
    assert!(!rollback.success);
    assert_eq!(rollback.survivor_container_ids, ["old-id-12345678"]);
    assert!(
        rollback
            .errors
            .iter()
            .any(|error| error.contains("original start failed"))
    );
}

#[tokio::test]
async fn stop_failure_does_not_skip_attempting_to_start_old_during_rollback() {
    let engine = FakeEngine::new();
    engine.fail("stop", EngineErrorKind::Api, "stop failed");
    engine.fail("start_new", EngineErrorKind::Api, "new start failed");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), options())
        .await;

    assert_eq!(outcome.status, OutcomeStatus::RolledBack);
    assert!(
        engine
            .transcript()
            .iter()
            .any(|call| call == "start_old:old-id-12345678")
    );
}

#[tokio::test]
async fn precheck_adapter_failure_stops_before_swap_and_preflight_requires_identity() {
    let engine = FakeEngine::new();
    engine.fail(
        "exec_start",
        EngineErrorKind::AdapterIncompatible,
        "docker SDK exec_start rejects timeout=",
    );
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut request = options();
    request.pre_check = Some(hook(HookKind::PreCheck, "check"));
    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), request)
        .await;
    assert_eq!(outcome.failure_point, Some(FailurePoint::PreCheck));
    assert!(
        engine
            .transcript()
            .iter()
            .all(|call| !call.starts_with("rename_old:"))
    );

    let mut invalid = source_container();
    invalid.name.clear();
    let preflight = lifecycle(&FakeEngine::new(), &clock, &health)
        .recreate(invalid, options())
        .await;
    assert_eq!(preflight.failure_point, Some(FailurePoint::Preflight));
    assert_eq!(preflight.protected_image_ids, ["sha256:old"]);
}

#[tokio::test]
async fn ordinary_hook_api_errors_are_warnings_and_do_not_abort_swap() {
    let engine = FakeEngine::new();
    engine.fail("exec_create", EngineErrorKind::Api, "exec unavailable");
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut request = options();
    request.pre_update = Some(hook(HookKind::PreUpdate, "before"));
    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), request)
        .await;
    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    assert!(
        outcome
            .warnings
            .iter()
            .any(|warning| warning.contains("exec_create"))
    );
}

#[tokio::test]
async fn adapter_incompatibility_for_exec_timeout_is_not_relabelled_as_hook_api_error() {
    let engine = FakeEngine::new();
    engine.fail(
        "exec_start",
        EngineErrorKind::AdapterIncompatible,
        "docker SDK exec_start rejects timeout=",
    );
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut request = options();
    request.pre_update = Some(hook(HookKind::PreUpdate, "before"));

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), request)
        .await;

    assert_eq!(outcome.status, OutcomeStatus::RolledBack);
    assert_eq!(outcome.failure_point, Some(FailurePoint::PreUpdateHook));
    assert!(
        engine
            .transcript()
            .iter()
            .all(|call| !call.starts_with("rename_old:"))
    );
    assert!(
        outcome
            .failure
            .expect("failure")
            .contains("AdapterIncompatible")
    );
}

#[tokio::test]
async fn adapter_incompatibility_for_shell_rolls_back_create_failure() {
    let engine = FakeEngine::new();
    engine.fail(
        "create",
        EngineErrorKind::AdapterIncompatible,
        "docker SDK create_container rejects shell=",
    );
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), options())
        .await;

    assert_eq!(outcome.failure_point, Some(FailurePoint::Create));
    assert_eq!(outcome.status, OutcomeStatus::RolledBack);
    assert!(engine.requests()[0].source_has_shell_config);
    assert!(
        engine
            .transcript()
            .iter()
            .any(|call| call.starts_with("rename_restore:"))
    );
}

#[tokio::test]
async fn post_update_compatibility_failure_uses_late_rollback_protocol() {
    let engine = FakeEngine::new();
    let clock = TestClock::default();
    let health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let mut request = options();
    request.post_update = Some(hook(HookKind::PostUpdate, "after"));
    engine.fail(
        "exec_start",
        EngineErrorKind::AdapterIncompatible,
        "docker SDK exec_start rejects timeout=",
    );

    let outcome = lifecycle(&engine, &clock, &health)
        .recreate(source_container(), request)
        .await;

    assert_eq!(outcome.failure_point, Some(FailurePoint::Rollback));
    assert_eq!(outcome.status, OutcomeStatus::RollbackFailed);
    let transcript = engine.transcript();
    assert!(
        transcript
            .iter()
            .all(|call| !call.starts_with("rename_new_back:"))
    );
    assert!(
        transcript
            .iter()
            .all(|call| !call.starts_with("remove_new:"))
    );
    assert_eq!(
        outcome
            .rollback
            .expect("rollback evidence")
            .survivor_container_ids,
        ["new-id"]
    );
}

#[tokio::test]
async fn in_place_restart_and_polling_waiter_are_injectable() {
    let engine = FakeEngine::new();
    engine.set_health_statuses([HealthStatus::Starting, HealthStatus::Healthy]);
    let clock = TestClock::default();
    let waiter = PollingHealthWaiter::new();
    assert_eq!(
        PollingHealthWaiter::default().interval,
        Duration::from_secs(2)
    );
    let health = waiter
        .wait(&engine, "new-id", Duration::from_secs(5), &clock)
        .await;
    assert_eq!(health, HealthOutcome::Healthy);
    assert_eq!(clock.now(), Duration::from_secs(2));

    let fake_health = FakeHealth {
        outcome: HealthOutcome::Healthy,
    };
    let outcome = lifecycle(&engine, &clock, &fake_health)
        .restart_in_place(
            source_container(),
            Some(hook(HookKind::PreCheck, "check")),
            Some(hook(HookKind::PostCheck, "verify")),
        )
        .await;
    assert_eq!(outcome.status, OutcomeStatus::Succeeded);
    assert!(
        engine
            .transcript()
            .iter()
            .any(|call| call == "restart_in_place:old-id-12345678")
    );
}
