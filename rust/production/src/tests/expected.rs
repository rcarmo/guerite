use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use guerite_docker::ContainerSummary;
use guerite_native::Settings;
use guerite_scan::{ActionOutcome, EngineError, HookRequest, Notification};
use serde_json::{Value, json};

use super::*;
use crate::{
    DockerEffects, LifecycleInvocation, LifecycleService, NotificationEffects, ProductionSettings,
    StateEffects,
};

#[derive(Clone, Debug)]
struct FakeDocker {
    summaries: Arc<Mutex<Result<Vec<ContainerSummary>, String>>>,
    inspections: Arc<Mutex<VecDeque<Result<Value, String>>>>,
}

#[async_trait]
impl DockerEffects for FakeDocker {
    async fn list_all(&self) -> Result<Vec<ContainerSummary>, String> {
        self.summaries.lock().expect("summaries").clone()
    }

    async fn list(&self, _label: &str) -> Result<Vec<ContainerSummary>, String> {
        Ok(Vec::new())
    }

    async fn inspect_container(&self, _id: &str) -> Result<Value, String> {
        self.inspections
            .lock()
            .expect("inspections")
            .pop_front()
            .unwrap_or_else(|| Err("no inspection queued".into()))
    }

    async fn inspect_image(&self, _image: &str) -> Result<Value, String> {
        Err("not used".into())
    }

    async fn pull_image(&self, _repository: &str, _tag: &str) -> Result<(), String> {
        Err("not used".into())
    }

    async fn remove_image(&self, _image_id: &str) -> Result<(), String> {
        Err("not used".into())
    }
}

#[derive(Clone, Debug, Default)]
struct NoNotifications;

#[async_trait]
impl NotificationEffects for NoNotifications {
    async fn notify(&self, _notification: &Notification) -> Result<(), String> {
        Ok(())
    }

    async fn startup_pushover(&self, _notification: &Notification) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
struct MemoryState;

impl StateEffects for MemoryState {
    fn load(&self) -> guerite_state::LoadReport {
        guerite_state::LoadReport {
            state: guerite_state::MonitorState::default(),
            issues: Vec::new(),
        }
    }

    fn save(&self, _state: &guerite_state::MonitorState) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct StartRecorder {
    starts: Arc<AtomicUsize>,
    sidecar: ExpectedStateStore,
    fail_start: bool,
}

#[async_trait]
impl LifecycleService for StartRecorder {
    async fn start_expected_container(
        &self,
        _container_id: &str,
        _timeout: Duration,
    ) -> Result<(), EngineError> {
        let persisted = self.sidecar.load().expect("durable attempt journal");
        let target = persisted.targets.get("memento").expect("target journal");
        assert!(target.attempt_in_flight.is_some());
        self.starts.fetch_add(1, Ordering::AcqRel);
        if self.fail_start {
            Err(EngineError::recoverable(
                "start timed out after remote success",
            ))
        } else {
            Ok(())
        }
    }

    async fn action(
        &self,
        _invocation: LifecycleInvocation,
        _state: &mut guerite_state::MonitorState,
    ) -> Result<ActionOutcome, EngineError> {
        unreachable!("expected recovery cannot enter ordinary lifecycle")
    }

    async fn run_hook(&self, _request: HookRequest) -> Result<(), EngineError> {
        unreachable!()
    }

    async fn recover(
        &self,
        _stage: &str,
        _state: &mut guerite_state::MonitorState,
    ) -> Result<Vec<String>, EngineError> {
        unreachable!()
    }
}

fn summary() -> ContainerSummary {
    ContainerSummary {
        id: "stable-id".into(),
        names: vec!["/memento".into()],
        state: "exited".into(),
        ..ContainerSummary::default()
    }
}

fn labelled_summary(notify: &str, restart: &str) -> ContainerSummary {
    ContainerSummary {
        labels: BTreeMap::from([
            (EXPECTED_NOTIFY_LABEL.into(), notify.into()),
            (EXPECTED_RESTART_LABEL.into(), restart.into()),
        ]),
        ..summary()
    }
}

fn inspection(running: bool, health: Option<&str>, status: &str) -> Value {
    let mut state = json!({
        "Running": running,
        "Paused": false,
        "Restarting": false,
        "Status": status,
    });
    if let Some(health) = health {
        state["Health"] = json!({"Status": health});
    }
    json!({
        "Id": "stable-id",
        "Name": "/memento",
        "Config": {
            "Labels": {},
            "Healthcheck": {"Test": ["CMD-SHELL", "true"]}
        },
        "State": state
    })
}

fn labelled_inspection_with_readiness(
    notify: &str,
    restart: &str,
    running: bool,
    health: Option<&str>,
) -> Value {
    let status = if running { "running" } else { "exited" };
    let mut value = inspection(running, health, status);
    value["Config"]["Labels"] = json!({
        EXPECTED_NOTIFY_LABEL: notify,
        EXPECTED_RESTART_LABEL: restart,
    });
    value
}

fn labelled_inspection(notify: &str, restart: &str) -> Value {
    let mut value = inspection(false, Some("unhealthy"), "exited");
    value["Config"]["Labels"] = json!({
        EXPECTED_NOTIFY_LABEL: notify,
        EXPECTED_RESTART_LABEL: restart,
    });
    value
}

fn config(recover: bool) -> ExpectedContainersConfig {
    ExpectedContainersConfig::parse(&format!(
        r#"{{"poll_seconds":60,"grace_seconds":10,"start_timeout_seconds":2,"start_backoff_seconds":5,"start_attempt_limit":2,"targets":[{{"name":"memento","recover":{recover}}}]}}"#
    ))
    .expect("config")
}

fn engine(
    docker: FakeDocker,
    sidecar: ExpectedStateStore,
) -> (ProductionScanEngine, Arc<AtomicUsize>) {
    engine_with_start_result(docker, sidecar, false)
}

fn engine_with_start_result(
    docker: FakeDocker,
    sidecar: ExpectedStateStore,
    fail_start: bool,
) -> (ProductionScanEngine, Arc<AtomicUsize>) {
    let starts = Arc::new(AtomicUsize::new(0));
    let settings = ProductionSettings::new(Settings {
        state_file: "/tmp/guerite-expected-unit.json".into(),
        notifications: BTreeSet::from(["restart".into()]),
        ..Settings::default()
    })
    .expect("settings");
    let engine = ProductionScanEngine::from_parts(
        settings,
        Arc::new(docker),
        Arc::new(NoNotifications),
        Arc::new(MemoryState),
        Arc::new(StartRecorder {
            starts: starts.clone(),
            sidecar,
            fail_start,
        }),
    );
    (engine, starts)
}

#[test]
fn label_notification_obeys_restart_or_all_event_filter() {
    let mut settings = Settings::default();
    let target = ExpectedContainer {
        name: "memento".into(),
        grace_seconds: None,
        maintenance: false,
        recover: false,
        no_restart: false,
        notify: None,
    };
    let entry = ExpectedTargetState::default();
    settings.notifications = BTreeSet::from(["update".into()]);
    assert!(!expected_notifications_enabled(
        &entry, &target, true, &settings
    ));
    settings.notifications = BTreeSet::from(["restart".into()]);
    assert!(expected_notifications_enabled(
        &entry, &target, true, &settings
    ));
    let mut label_only = ExpectedTargetState {
        notification_override: Some(false),
        ..ExpectedTargetState::default()
    };
    assert!(!expected_notifications_enabled(
        &label_only,
        &target,
        false,
        &settings
    ));
    label_only.notification_override = Some(true);
    assert!(expected_notifications_enabled(
        &label_only,
        &target,
        false,
        &settings
    ));
}

#[test]
fn malformed_labels_fail_closed() {
    let raw = json!({
        "Id": "stable-id",
        "Name": "/memento",
        "Config": {"Labels": ["not-an-object"]},
        "State": {"Running": false, "Paused": false, "Restarting": false, "Status": "exited"}
    });
    assert!(decode_expected_inspection(&raw, "memento").is_err());
    for label in [EXPECTED_NOTIFY_LABEL, EXPECTED_RESTART_LABEL] {
        let mut raw = labelled_inspection("true", "true");
        raw["Config"]["Labels"][label] = json!("flase");
        let error = decode_expected_inspection(&raw, "memento").unwrap_err();
        assert!(error.contains(label));
    }
}

#[test]
fn stopped_with_healthcheck_no_health_and_null_labels_is_safe_start_candidate() {
    let raw = json!({
        "Id": "stable-id",
        "Name": "/memento",
        "Config": {"Labels": null, "Healthcheck": {"Test": ["CMD", "true"]}},
        "State": {"Running": false, "Paused": false, "Restarting": false, "Status": "exited"}
    });
    let value = decode_expected_inspection(&raw, "memento").expect("wire-shaped stopped inspect");
    assert_eq!(value.readiness, ExpectedReadiness::Stopped);
    assert!(value.labels.is_empty());
}

#[test]
fn docker_healthcheck_none_is_not_an_enabled_healthcheck() {
    let raw = json!({
        "Id": "stable-id",
        "Name": "/memento",
        "Config": {"Labels": {}, "Healthcheck": {"Test": ["NONE"]}},
        "State": {"Running": true, "Paused": false, "Restarting": false, "Status": "running"}
    });
    let value = decode_expected_inspection(&raw, "memento").expect("healthy without check");
    assert_eq!(value.readiness, ExpectedReadiness::Healthy);
}

#[tokio::test]
async fn alert_only_stopped_target_never_starts_and_recovers_once() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Ok(inspection(true, Some("healthy"), "running")),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let config = config(false);
    let mut journal = ExpectedJournal::default();
    let first = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(100, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("first observation");
    assert_eq!(first.notifications, Vec::<Notification>::new());
    let second = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(111, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("grace alert");
    assert_eq!(second.notifications.len(), 1);
    assert_eq!(starts.load(Ordering::Acquire), 0);
    let recovered = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(112, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("recovery");
    assert_eq!(recovered.notifications.len(), 1);
    assert!(recovered.recovered.contains(&"memento".to_owned()));
}

#[tokio::test]
async fn failed_journal_save_leaves_outage_claim_and_attempt_unpublished() {
    // Exercise the notice-write and Start-ledger paths independently.
    for recover in [false, true] {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let stopped = inspection(false, None, "exited");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
            inspections: Arc::new(Mutex::new(VecDeque::from(vec![Ok(stopped); 6]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let mut config = config(recover);
        config.targets[0].notify = Some(!recover);
        let mut journal = ExpectedJournal::default();
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("initial outage recorded before grace expires");
        let committed = sidecar.load().expect("initial outage on disk");
        let backup = directory.path().join("sidecar-backup.json");
        std::fs::rename(sidecar.path(), &backup).expect("keep previous journal");
        std::fs::create_dir(sidecar.path()).expect("force the next save to fail");

        let result = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(111, 0).unwrap(),
                CancellationToken::new(),
            )
            .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("must be a regular file")
        );
        assert_eq!(starts.load(Ordering::Acquire), 0);
        assert_eq!(journal, committed, "recover={recover}: uncommitted journal");

        std::fs::remove_dir(sidecar.path()).expect("restore a writable sidecar");
        std::fs::rename(&backup, sidecar.path()).expect("restore previous journal");
        let retry = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(112, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("retry after the write path recovers");
        assert_eq!(starts.load(Ordering::Acquire), usize::from(recover));
        assert_eq!(retry.notifications.len(), usize::from(!recover));
        assert_eq!(journal.targets["memento"].attempt_count, u32::from(recover));
        assert_eq!(sidecar.load().expect("committed retry"), journal);
    }
}

#[tokio::test]
async fn opted_in_recovery_journals_before_one_exact_start_and_rechecks() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Ok(inspection(true, Some("healthy"), "running")),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let config = config(true);
    let mut journal = ExpectedJournal::default();
    engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(100, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("start outage");
    let result = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(111, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("start attempt");
    assert_eq!(starts.load(Ordering::Acquire), 1);
    assert_eq!(result.start_attempted, ["memento"]);
    assert!(
        result
            .notifications
            .iter()
            .any(|item| item.body.contains("recovered"))
    );
    assert_eq!(journal.targets["memento"].attempt_in_flight, None);
}

#[tokio::test]
async fn invalid_live_restart_label_cannot_fall_back_to_json_at_preflight() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let stopped = inspection(false, None, "exited");
    let invalid = labelled_inspection("false", "flase");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(stopped.clone()),
            Ok(stopped.clone()),
            Ok(invalid),
            Ok(stopped),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let mut config = config(true);
    config.targets[0].notify = Some(false);
    let mut journal = ExpectedJournal::default();
    engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(100, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("initial outage recorded before grace expires");
    let report = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(111, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("preflight holds invalid policy evidence");
    assert_eq!(starts.load(Ordering::Acquire), 0);
    assert_eq!(report.start_attempted, Vec::<String>::new());
    assert_eq!(report.notifications, Vec::<Notification>::new());
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| warning.contains(EXPECTED_RESTART_LABEL))
    );
    assert_eq!(sidecar.load().unwrap().targets["memento"].attempt_count, 0);
}

#[tokio::test]
async fn failed_preflight_restores_unconsumed_attempt_ledger() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Err("preflight unavailable".into()),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let config = config(true);
    let mut journal = ExpectedJournal::default();
    for second in [100, 111] {
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(second, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("preflight hold");
    }
    assert_eq!(starts.load(Ordering::Acquire), 0);
    assert_eq!(journal.targets["memento"].attempt_count, 0);
    assert_eq!(journal.targets["memento"].next_attempt_at, None);
    assert_eq!(journal.targets["memento"].attempt_in_flight, None);
}

#[tokio::test]
async fn late_success_after_start_error_counts_as_observed_recovery() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Ok(inspection(false, Some("unhealthy"), "exited")),
            Ok(inspection(true, Some("healthy"), "running")),
        ]))),
    };
    let (engine, starts) = engine_with_start_result(docker, sidecar.clone(), true);
    let config = config(true);
    let mut journal = ExpectedJournal::default();
    engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(100, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("start outage");
    let report = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(111, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("late observed recovery");
    assert_eq!(starts.load(Ordering::Acquire), 1);
    assert!(report.recovered.contains(&"memento".to_owned()));
}

#[tokio::test]
async fn running_unhealthy_alerts_but_health_starting_is_pending() {
    for (status, expected_kind) in [("unhealthy", "alert"), ("starting", "pending")] {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(inspection(true, Some(status), "running")),
                Ok(inspection(true, Some(status), "running")),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = config(true);
        let mut journal = ExpectedJournal::default();
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("first health observation");
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(111, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("health grace observation");
        assert_eq!(starts.load(Ordering::Acquire), 0);
        if expected_kind == "alert" {
            assert_eq!(report.notifications.len(), 1);
            assert_eq!(
                journal.targets["memento"].condition,
                Some(ExpectedCondition::Unhealthy)
            );
        } else {
            assert_eq!(report.notifications, Vec::<Notification>::new());
            assert_eq!(
                journal.targets["memento"].condition,
                Some(ExpectedCondition::Pending)
            );
        }
    }
}

#[tokio::test]
async fn repeated_start_failures_exhaust_durable_budget_without_recreate() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let stopped = inspection(false, Some("unhealthy"), "exited");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(stopped.clone()),
            Ok(stopped.clone()),
            Ok(stopped.clone()),
            Ok(stopped.clone()),
            Ok(stopped.clone()),
            Ok(stopped.clone()),
            Ok(stopped.clone()),
            Ok(stopped),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let config = config(true);
    let mut journal = ExpectedJournal::default();
    for second in [100, 111, 117, 123] {
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(second, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("bounded recovery attempt");
    }
    assert_eq!(starts.load(Ordering::Acquire), 2);
    assert_eq!(journal.targets["memento"].attempt_count, 2);
    assert!(
        journal
            .pending_notifications
            .iter()
            .any(|notice| { notice.body.contains("recovery exhausted") })
    );
}

#[test]
fn merged_label_targets_preserve_independent_false_overrides() {
    let config =
        ExpectedContainersConfig::parse(r#"{"targets":[{"name":"memento","recover":true}]}"#)
            .expect("config");
    let summary = labelled_summary("false", "false");
    let targets = merge_expected_targets(&config, Some(&[summary]), &ExpectedJournal::default());
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].notify, None);
    assert!(targets[0].recover);

    let summary = labelled_summary("true", "false");
    let targets = merge_expected_targets(
        &ExpectedContainersConfig::parse("{}").expect("labels only"),
        Some(&[summary]),
        &ExpectedJournal::default(),
    );
    assert_eq!(targets[0].notify, None);
    assert!(!targets[0].recover);
}

#[tokio::test]
async fn healthy_label_enrollment_survives_reload_and_missing_poll() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let mut healthy = inspection(true, Some("healthy"), "running");
    healthy["Config"]["Labels"] = json!({
        EXPECTED_NOTIFY_LABEL: "true",
        EXPECTED_RESTART_LABEL: "false",
    });
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("true", "false")]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([Ok(healthy)]))),
    };
    let (engine, starts) = engine(docker.clone(), sidecar.clone());
    let config = ExpectedContainersConfig::parse("{}").expect("label watcher");
    let mut journal = ExpectedJournal::default();
    engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(100, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("healthy enrollment");
    let reloaded = sidecar.load().expect("persisted enrollment");
    assert_eq!(reloaded.targets["memento"].label_notify, Some(true));
    assert_eq!(reloaded.targets["memento"].label_restart, Some(false));
    *docker.summaries.lock().expect("summaries") = Ok(Vec::new());
    let report = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(221, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("missing after persisted enrollment");
    assert_eq!(report.notifications, Vec::<Notification>::new());
    assert_eq!(starts.load(Ordering::Acquire), 0);
    assert!(journal.targets.contains_key("memento"));
}

#[tokio::test]
async fn labels_enroll_notify_and_restart_independently_and_persist_across_missing_poll() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let summaries = labelled_summary("true", "false");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![summaries]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(labelled_inspection("true", "false")),
            Ok(labelled_inspection("true", "false")),
        ]))),
    };
    let (engine, starts) = engine(docker.clone(), sidecar.clone());
    let config = ExpectedContainersConfig::parse("{}").expect("watch labels");
    let mut journal = ExpectedJournal::default();
    engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(100, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("label enrollment");
    let report = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(221, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("notify-only grace");
    assert_eq!(report.notifications.len(), 1);
    assert_eq!(starts.load(Ordering::Acquire), 0);
    assert_eq!(journal.targets["memento"].label_notify, Some(true));
    assert_eq!(journal.targets["memento"].label_restart, Some(false));

    *docker.summaries.lock().expect("summaries") = Ok(Vec::new());
    let report = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(222, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("persisted missing target");
    assert_eq!(report.notifications, Vec::<Notification>::new());
    assert_eq!(starts.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn label_notify_false_overrides_explicit_inventory_notification() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("false", "false")]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(labelled_inspection("false", "false")),
            Ok(labelled_inspection("false", "false")),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let config = config(false);
    let mut journal = ExpectedJournal::default();
    engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(100, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("enroll false override");
    let report = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(111, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("false override");
    assert_eq!(report.notifications, Vec::<Notification>::new());
    assert_eq!(starts.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn restart_only_label_starts_without_notices() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let mut first = inspection(false, Some("unhealthy"), "exited");
    first["Config"]["Labels"] = json!({EXPECTED_RESTART_LABEL: "true"});
    let second = first.clone();
    let preflight = second.clone();
    let mut healthy = inspection(true, Some("healthy"), "running");
    healthy["Config"]["Labels"] = json!({EXPECTED_RESTART_LABEL: "true"});
    let mut summary = summary();
    summary.labels = BTreeMap::from([(EXPECTED_RESTART_LABEL.into(), "true".into())]);
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![summary]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(first),
            Ok(second),
            Ok(preflight),
            Ok(healthy),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let config = ExpectedContainersConfig::parse("{}").expect("labels-only config");
    let mut journal = ExpectedJournal::default();
    engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(100, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("enroll restart-only");
    let report = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(221, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("restart-only action");
    assert_eq!(starts.load(Ordering::Acquire), 1);
    assert_eq!(report.notifications, Vec::<Notification>::new());
}

#[tokio::test]
async fn confirmed_missing_alerts_but_never_starts() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(Vec::new()))),
        inspections: Arc::new(Mutex::new(VecDeque::new())),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let config = config(true);
    let mut journal = ExpectedJournal::default();
    let first = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(100, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("start outage");
    assert_eq!(first.notifications, Vec::<Notification>::new());
    let second = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(111, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("missing alert");
    assert_eq!(second.notifications.len(), 1);
    assert!(second.notifications[0].body.contains("missing"));
    assert_eq!(starts.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn malformed_ambiguous_and_api_error_never_authorize_start_or_alert() {
    for (summary, inspection, expected_warning) in [
        (
            Ok(vec![summary()]),
            Err("api failed".into()),
            "Docker inspect",
        ),
        (
            Ok(vec![summary(), summary()]),
            Ok(Value::Null),
            "multiple containers",
        ),
        (
            Ok(vec![summary()]),
            Ok(
                json!({"Id":"stable-id","Name":"/other","State":{"Running":false,"Status":"exited"},"Config":{"Labels":{}}}),
            ),
            "canonical inspect name",
        ),
    ] {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(summary)),
            inspections: Arc::new(Mutex::new(VecDeque::from([inspection]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = config(true);
        let mut journal = ExpectedJournal::default();
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(1_000, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("safe hold");
        assert_eq!(report.notifications, Vec::<Notification>::new());
        assert_eq!(starts.load(Ordering::Acquire), 0);
        if !expected_warning.is_empty() {
            assert!(
                report
                    .warnings
                    .iter()
                    .any(|warning| warning.contains(expected_warning))
            );
        }
    }
}

#[tokio::test]
async fn stale_restart_summary_requires_current_exact_restart_label() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let unlabeled = inspection(false, Some("unhealthy"), "exited");
    let labelled = labelled_inspection("false", "true");
    let healthy = labelled_inspection_with_readiness("true", "true", true, Some("healthy"));
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("false", "true")]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(unlabeled.clone()),
            Ok(unlabeled),
            Ok(labelled.clone()),
            Ok(labelled),
            Ok(healthy),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let config = ExpectedContainersConfig::parse("{}").expect("label watcher");
    let mut journal = ExpectedJournal::default();
    for second in [100, 221] {
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(second, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("unlabeled exact inspect");
    }
    assert_eq!(starts.load(Ordering::Acquire), 0);
    let report = engine
        .reconcile_expected(
            &config,
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(222, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("fresh restart grant");
    assert_eq!(starts.load(Ordering::Acquire), 1);
    assert_eq!(report.notifications, Vec::<Notification>::new());
}

#[tokio::test]
async fn remembered_enrollment_cannot_restart_unlabeled_replacement() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let mut replacement = summary();
    replacement.id = "replacement-id".into();
    replacement.labels.clear();
    let mut inspect = inspection(false, Some("unhealthy"), "exited");
    inspect["Id"] = json!("replacement-id");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![replacement]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(inspect.clone()),
            Ok(inspect),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let mut journal = ExpectedJournal::default();
    journal.targets.insert(
        "memento".into(),
        ExpectedTargetState {
            label_notify: Some(false),
            label_restart: Some(true),
            restart_override: Some(true),
            outage_started_at: Some(0),
            container_id: Some("old-id".into()),
            ..ExpectedTargetState::default()
        },
    );
    sidecar
        .save(&journal)
        .expect("persist remembered enrollment");
    journal = sidecar.load().expect("reload remembered enrollment");
    let report = engine
        .reconcile_expected(
            &ExpectedContainersConfig::parse("{}").expect("labels-only"),
            &sidecar,
            &mut journal,
            DateTime::from_timestamp(221, 0).unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("replacement observed");
    assert_eq!(starts.load(Ordering::Acquire), 0);
    assert_eq!(report.notifications, Vec::<Notification>::new());
    assert_eq!(journal.targets["memento"].label_restart, None);
    assert_eq!(
        journal.targets["memento"].container_id.as_deref(),
        Some("replacement-id")
    );
    assert_eq!(journal.targets["memento"].attempt_count, 0);
    assert!(
        report
            .warnings
            .iter()
            .all(|warning| !warning.contains("no inspection queued"))
    );
}

#[tokio::test]
async fn fresh_prestart_revocation_cannot_dispatch_engine_start() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let labelled = labelled_inspection("false", "true");
    let unlabeled = inspection(false, Some("unhealthy"), "exited");
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("false", "true")]))),
        inspections: Arc::new(Mutex::new(VecDeque::from([
            Ok(labelled.clone()),
            Ok(labelled),
            Ok(unlabeled),
        ]))),
    };
    let (engine, starts) = engine(docker, sidecar.clone());
    let config = ExpectedContainersConfig::parse("{}").expect("label watcher");
    let mut journal = ExpectedJournal::default();
    for second in [100, 221] {
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(second, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("pre-start revocation");
    }
    assert_eq!(starts.load(Ordering::Acquire), 0);
    assert_eq!(journal.targets["memento"].attempt_count, 0);
    assert_eq!(journal.targets["memento"].attempt_in_flight, None);
}

#[tokio::test]
async fn restart_only_exhaustion_never_creates_durable_notices() {
    let directory = tempfile::tempdir().expect("temp");
    let sidecar =
        ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
    let stopped = labelled_inspection("false", "true");
    let mut inspections = VecDeque::new();
    inspections.push_back(Ok(stopped.clone()));
    for _ in 0..2 {
        inspections.extend([
            Ok(stopped.clone()),
            Ok(stopped.clone()),
            Ok(stopped.clone()),
        ]);
    }
    inspections.push_back(Ok(stopped));
    let docker = FakeDocker {
        summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("false", "true")]))),
        inspections: Arc::new(Mutex::new(inspections)),
    };
    let (engine, starts) = engine_with_start_result(docker, sidecar.clone(), true);
    let config =
        ExpectedContainersConfig::parse(r#"{"start_attempt_limit":2,"start_backoff_seconds":5}"#)
            .expect("restart-only watcher");
    let mut journal = ExpectedJournal::default();
    for second in [100, 221, 227, 233] {
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(second, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("bounded restart-only attempt");
        assert_eq!(report.notifications, Vec::<Notification>::new());
        assert_eq!(
            journal.pending_notifications,
            Vec::<guerite_state::ExpectedNotice>::new()
        );
        assert_eq!(
            sidecar.load().unwrap().pending_notifications,
            Vec::<guerite_state::ExpectedNotice>::new()
        );
    }
    assert_eq!(starts.load(Ordering::Acquire), 2);
    assert_eq!(journal.targets["memento"].attempt_count, 2);
    assert!(journal.targets["memento"].exhaustion_claimed);
    assert!(sidecar.load().unwrap().targets["memento"].exhaustion_claimed);
}

#[tokio::test]
async fn cancelled_or_unsafe_stopped_target_cannot_start() {
    for (cancellation, inspect) in [
        (true, inspection(false, Some("unhealthy"), "exited")),
        (
            false,
            json!({
                "Id":"stable-id","Name":"/memento","Config":{"Labels":{}},
                "State":{"Running":false,"Paused":true,"Restarting":false,"Status":"exited"}
            }),
        ),
    ] {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([Ok(inspect)]))),
        };
        let unread = Arc::clone(&docker.inspections);
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = config(true);
        let mut journal = ExpectedJournal::default();
        journal.targets.insert(
            "memento".into(),
            ExpectedTargetState {
                outage_started_at: Some(0),
                alert_claimed: true,
                ..ExpectedTargetState::default()
            },
        );
        let before = journal.clone();
        let token = CancellationToken::new();
        if cancellation {
            token.cancel();
        }
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                token,
            )
            .await
            .expect("safe skip");
        assert_eq!(starts.load(Ordering::Acquire), 0);
        if cancellation {
            assert_eq!(unread.lock().expect("inspection queue").len(), 1);
            assert_eq!(journal, before);
            assert!(!sidecar.path().exists());
        }
    }
}
