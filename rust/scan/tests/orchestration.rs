use std::collections::VecDeque;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use guerite_native::Settings;
use guerite_native::monitor::ContainerView;
use guerite_scan::{
    ActionKind, ActionOutcome, ActionRequest, EngineError, HookRequest, ImagePull, Notification,
    PruneReport, PruneRequest, Scan, ScanContainer, ScanEngine, ScanState, TraceEvent,
};

#[derive(Debug, Default)]
struct FakeEngine {
    lists: BTreeMap<String, Result<Vec<ScanContainer>, EngineError>>,
    pull: Mutex<Option<ImagePull>>,
    action: Mutex<bool>,
    action_error: Mutex<Option<EngineError>>,
    action_events: Mutex<Vec<String>>,
    action_marks_created: bool,
    notify_errors: Mutex<VecDeque<EngineError>>,
    save_error: Mutex<Option<EngineError>>,
    saved_states: Mutex<Vec<guerite_state::MonitorState>>,
    calls: Mutex<Vec<String>>,
    prune: Mutex<PruneReport>,
    recover_error: Mutex<Option<(&'static str, EngineError)>>,
    hook_error: Mutex<Option<EngineError>>,
    cancel_on_action: Mutex<Option<tokio_util::sync::CancellationToken>>,
    cancel_on_pull: Mutex<Option<tokio_util::sync::CancellationToken>>,
    cancel_on_hook: Mutex<Option<tokio_util::sync::CancellationToken>>,
}

impl FakeEngine {
    fn new() -> Self {
        Self {
            pull: Mutex::new(Some(ImagePull {
                id: "sha256:new".into(),
            })),
            action: Mutex::new(true),
            action_error: Mutex::new(None),
            action_events: Mutex::new(Vec::new()),
            action_marks_created: false,
            notify_errors: Mutex::new(VecDeque::new()),
            save_error: Mutex::new(None),
            saved_states: Mutex::new(Vec::new()),
            ..Self::default()
        }
    }

    fn call(&self, call: impl Into<String>) {
        self.calls.lock().unwrap().push(call.into());
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl ScanEngine for FakeEngine {
    async fn list_by_label(&self, label: &str) -> Result<Vec<ScanContainer>, EngineError> {
        self.call(format!("list:{label}"));
        self.lists
            .get(label)
            .cloned()
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    async fn pull_image(&self, image_ref: &str) -> Result<Option<ImagePull>, EngineError> {
        self.call(format!("pull:{image_ref}"));
        if let Some(cancellation) = self.cancel_on_pull.lock().unwrap().take() {
            cancellation.cancel();
        }
        Ok(self.pull.lock().unwrap().clone())
    }

    async fn action(
        &self,
        request: ActionRequest,
        state: &mut guerite_state::MonitorState,
    ) -> Result<ActionOutcome, EngineError> {
        self.call(format!(
            "action:{:?}:{}:notify={}",
            request.kind, request.container.view.name, request.notify
        ));
        if let Some(cancellation) = self.cancel_on_action.lock().unwrap().take() {
            cancellation.cancel();
        }
        if let Some(error) = self.action_error.lock().unwrap().take() {
            return Err(error);
        }
        if self.action_marks_created {
            state.guerite_created.insert("created-by-action".into());
        }
        Ok(if *self.action.lock().unwrap() {
            ActionOutcome {
                succeeded: true,
                event_log: self.action_events.lock().unwrap().clone(),
            }
        } else {
            ActionOutcome::failure()
        })
    }

    async fn remove_old_image(
        &self,
        container: &str,
        old_image_id: Option<&str>,
        target_image_id: &str,
    ) -> Result<(), EngineError> {
        self.call(format!(
            "remove:{container}:{old}:{target_image_id}",
            old = old_image_id.unwrap_or("none")
        ));
        Ok(())
    }

    async fn run_hook(&self, request: HookRequest) -> Result<(), EngineError> {
        if let Some(cancellation) = self.cancel_on_hook.lock().unwrap().take() {
            cancellation.cancel();
        }
        self.call(format!(
            "hook:{}:{}",
            request.name, request.container.view.name
        ));
        self.hook_error.lock().unwrap().take().map_or(Ok(()), Err)
    }

    async fn prune(
        &self,
        _request: PruneRequest,
        _state: &mut guerite_state::MonitorState,
    ) -> Result<PruneReport, EngineError> {
        self.call("prune");
        Ok(self.prune.lock().unwrap().clone())
    }

    async fn recover(
        &self,
        stage: &str,
        _state: &mut guerite_state::MonitorState,
    ) -> Result<Vec<String>, EngineError> {
        self.call(format!("recover:{stage}"));
        let mut configured = self.recover_error.lock().unwrap();
        if configured.as_ref().is_some_and(|(name, _)| *name == stage) {
            return Err(configured.take().unwrap().1);
        }
        Ok(Vec::new())
    }

    async fn notify(&self, notification: Notification) -> Result<(), EngineError> {
        self.call(format!("notify:{}", notification.body.replace('\n', "|")));
        if let Some(error) = self.notify_errors.lock().unwrap().pop_front() {
            Err(error)
        } else {
            Ok(())
        }
    }

    async fn save(&self, state: &guerite_state::MonitorState) -> Result<(), EngineError> {
        self.call("save");
        self.saved_states.lock().unwrap().push(state.clone());
        if let Some(error) = self.save_error.lock().unwrap().take() {
            Err(error)
        } else {
            Ok(())
        }
    }
}

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2025, 1, 1, 12, 0, 0).single().unwrap()
}

fn container<'a>(
    name: &str,
    labels: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> ScanContainer {
    ScanContainer {
        view: ContainerView {
            id: format!("{name}-id"),
            name: name.into(),
            labels: labels
                .into_iter()
                .map(|(name, value)| (name.into(), value.into()))
                .collect(),
            image_id: Some("sha256:old".into()),
            image_tags: vec!["example/app:latest".into()],
            config_image: Some("example/app:latest".into()),
            health_status: Some("healthy".into()),
            started_at: Some("2025-01-01T11:00:00+00:00".into()),
            ..ContainerView::default()
        },
        running: true,
        has_healthcheck: true,
    }
}

fn settings() -> Settings {
    Settings {
        notifications: BTreeSet::new(),
        ..Settings::default()
    }
}

#[tokio::test]
async fn discovery_uses_four_queries_deduplicates_and_survives_partial_failure() {
    let mut fake = FakeEngine::new();
    let settings = settings();
    let app = container(
        "api",
        [
            (settings.update_label.as_str(), "1 13 * * *"),
            (settings.restart_label.as_str(), "1 13 * * *"),
        ],
    );
    fake.lists
        .insert(settings.update_label.clone(), Ok(vec![app.clone()]));
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![app.clone()]));
    fake.lists.insert(
        settings.recreate_label.clone(),
        Err(EngineError::recoverable("query unavailable")),
    );
    let mut state = ScanState::default();
    let report = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();

    assert_eq!(report.metrics.containers_scanned, 1);
    assert_eq!(
        fake.calls()[..4],
        [
            "list:guerite.update",
            "list:guerite.restart",
            "list:guerite.recreate",
            "list:guerite.health_check",
        ]
    );
    assert!(report
        .trace
        .iter()
        .any(|event| matches!(event, TraceEvent::DiscoveryFailed { label, .. } if label == "guerite.recreate")));
}

#[tokio::test]
async fn later_exact_inspection_revokes_an_earlier_update_even_if_the_query_label_was_removed() {
    let settings = settings();
    let earlier = container("api", [(settings.update_label.as_str(), "* * * * *")]);
    for (latest, monitored) in [
        (container("api", []), 0),
        (
            container("api", [(settings.health_label.as_str(), "0 1 * * *")]),
            1,
        ),
    ] {
        let mut fake = FakeEngine::new();
        fake.lists
            .insert(settings.update_label.clone(), Ok(vec![earlier.clone()]));
        // The restart query selected this ID, but the newer inspect shows both
        // Restart and Update are revoked. It must still supersede the first read.
        fake.lists
            .insert(settings.restart_label.clone(), Ok(vec![latest]));
        let mut state = ScanState::default();
        let report = Scan::new(&fake, &settings, &mut state, now(), "host")
            .run_once()
            .await
            .unwrap();
        assert_eq!(report.metrics.containers_scanned, monitored);
        assert_eq!(report.metrics.containers_updated, 0);
        assert!(
            fake.calls()
                .iter()
                .all(|call| !call.starts_with("action:") && !call.starts_with("pull:"))
        );
    }
}

#[tokio::test]
async fn incomplete_first_discovery_does_not_seed_a_false_detection_baseline() {
    let settings = settings();
    let app = container("existing", [(settings.update_label.as_str(), "1 13 * * *")]);
    for unavailable_labels in [1, 4] {
        let mut fake = FakeEngine::new();
        fake.lists
            .insert(settings.update_label.clone(), Ok(vec![app.clone()]));
        for label in [
            &settings.health_label,
            &settings.restart_label,
            &settings.recreate_label,
            &settings.update_label,
        ]
        .into_iter()
        .take(unavailable_labels)
        {
            fake.lists.insert(
                label.clone(),
                Err(EngineError::recoverable("temporary discovery failure")),
            );
        }
        let mut state = ScanState::default();
        Scan::new(&fake, &settings, &mut state, now(), "host")
            .run_once()
            .await
            .unwrap();
        assert!(!state.monitor.known_initialized);
        assert!(
            fake.calls()
                .iter()
                .any(|call| call == "recover:failed-upgrades")
        );

        fake.lists.clear();
        fake.lists
            .insert(settings.update_label.clone(), Ok(vec![app.clone()]));
        let baseline = Scan::new(&fake, &settings, &mut state, now(), "host")
            .run_once()
            .await
            .unwrap();
        assert!(state.monitor.known_initialized);
        assert!(
            !baseline
                .trace
                .iter()
                .any(|event| matches!(event, TraceEvent::Detection { .. }))
        );

        let new = container("new", [(settings.update_label.as_str(), "1 13 * * *")]);
        fake.lists
            .insert(settings.update_label.clone(), Ok(vec![app.clone(), new]));
        fake.lists.insert(
            settings.health_label.clone(),
            Err(EngineError::recoverable("temporary discovery failure")),
        );
        let later = Scan::new(&fake, &settings, &mut state, now(), "host")
            .run_once()
            .await
            .unwrap();
        assert!(
            later
                .trace
                .iter()
                .any(|event| matches!(event, TraceEvent::Detection { names } if names == &["new"]))
        );
    }
}

#[tokio::test]
async fn update_preserves_pull_action_remove_save_order_and_executes_only_once() {
    let mut fake = FakeEngine::new();
    let mut settings = settings();
    settings.notifications.insert("update".into());
    let app = container("api", [(settings.update_label.as_str(), "* * * * *")]);
    fake.lists
        .insert(settings.update_label.clone(), Ok(vec![app]));
    let mut state = ScanState::default();
    let report = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    let calls = fake.calls();
    let pull = calls
        .iter()
        .position(|call| call.starts_with("pull:"))
        .unwrap();
    let action = calls
        .iter()
        .position(|call| call.contains("action:Update"))
        .unwrap();
    let remove = calls
        .iter()
        .position(|call| call.starts_with("remove:"))
        .unwrap();
    let save = calls.iter().rposition(|call| call == "save").unwrap();
    assert!(pull < action && action < remove && save > remove);
    assert_eq!(report.metrics.containers_updated, 1);
    assert_eq!(
        report
            .trace
            .iter()
            .filter(|event| matches!(
                event,
                TraceEvent::Action {
                    kind: ActionKind::Update,
                    ..
                }
            ))
            .count(),
        1
    );
}

#[tokio::test]
async fn no_pull_and_no_restart_keep_python_update_short_circuit() {
    let mut fake = FakeEngine::new();
    let settings = settings();
    let app = container(
        "api",
        [
            (settings.update_label.as_str(), "* * * * *"),
            (settings.no_pull_label.as_str(), "true"),
            (settings.restart_label.as_str(), "* * * * *"),
        ],
    );
    fake.lists
        .insert(settings.update_label.clone(), Ok(vec![app]));
    let mut state = ScanState::default();
    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    let calls = fake.calls();
    assert!(!calls.iter().any(|call| call.starts_with("pull:")));
    assert!(calls.iter().any(|call| call.contains("action:Restart")));

    let mut fake = FakeEngine::new();
    let app = container(
        "api",
        [
            (settings.update_label.as_str(), "* * * * *"),
            (settings.no_restart_label.as_str(), "yes"),
        ],
    );
    fake.lists
        .insert(settings.update_label.clone(), Ok(vec![app]));
    let mut state = ScanState::default();
    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    assert!(!fake.calls().iter().any(|call| call.starts_with("action:")));
}

#[tokio::test]
async fn dependencies_cooldown_and_rolling_project_gate_actions() {
    let mut fake = FakeEngine::new();
    let settings = Settings {
        rolling_restart: true,
        action_cooldown_seconds: 60,
        ..settings()
    };
    let db = container("db", [("com.docker.compose.project", "stack")]);
    let mut stopped = db.clone();
    stopped
        .view
        .labels
        .insert(settings.health_label.clone(), "1 13 * * *".into());
    stopped.running = false;
    let app = container(
        "app",
        [
            (settings.restart_label.as_str(), "* * * * *"),
            (settings.depends_label.as_str(), "db"),
            ("com.docker.compose.project", "stack"),
        ],
    );
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![app]));
    fake.lists
        .insert(settings.health_label.clone(), Ok(vec![stopped]));
    let mut state = ScanState::default();
    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    assert!(!fake.calls().iter().any(|call| call.starts_with("action:")));

    let mut fake = FakeEngine::new();
    let one = container(
        "one",
        [
            (settings.restart_label.as_str(), "* * * * *"),
            ("com.docker.compose.project", "same"),
        ],
    );
    let two = container(
        "two",
        [
            (settings.restart_label.as_str(), "* * * * *"),
            ("com.docker.compose.project", "same"),
        ],
    );
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![one.clone(), two]));
    let mut state = ScanState::default();
    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    assert_eq!(
        fake.calls()
            .iter()
            .filter(|call| call.starts_with("action:Restart"))
            .count(),
        1
    );

    let mut fake = FakeEngine::new();
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![one]));
    let mut state = ScanState::default();
    state.monitor.last_action.insert("one".into(), now());
    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    assert!(!fake.calls().iter().any(|call| call.starts_with("action:")));
}

#[tokio::test]
async fn scope_include_and_exclude_filter_discovery_before_actions() {
    let mut fake = FakeEngine::new();
    let mut settings = settings();
    settings.scope = Some("production".into());
    settings.include_containers.insert("api".into());
    settings.exclude_containers.insert("legacy".into());
    let api = container(
        "api",
        [
            (settings.restart_label.as_str(), "* * * * *"),
            (settings.scope_label.as_str(), "production"),
        ],
    );
    let wrong_scope = container(
        "wrong",
        [
            (settings.restart_label.as_str(), "* * * * *"),
            (settings.scope_label.as_str(), "development"),
        ],
    );
    let excluded = container(
        "legacy",
        [
            (settings.restart_label.as_str(), "* * * * *"),
            (settings.scope_label.as_str(), "production"),
        ],
    );
    fake.lists.insert(
        settings.restart_label.clone(),
        Ok(vec![api, wrong_scope, excluded]),
    );
    let mut state = ScanState::default();
    let report = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    assert_eq!(report.metrics.containers_scanned, 1);
    assert_eq!(
        fake.calls()
            .iter()
            .filter(|call| call.starts_with("action:"))
            .count(),
        1
    );
}

#[tokio::test]
async fn retry_labels_turn_on_updates_and_failures_register_recovery_action() {
    let mut fake = FakeEngine::new();
    *fake.action.lock().unwrap() = false;
    let settings = settings();
    let app = container("api", [(settings.update_label.as_str(), "1 13 * * *")]);
    fake.lists
        .insert(settings.update_label.clone(), Ok(vec![app.clone()]));
    let mut state = ScanState::default();
    state
        .monitor
        .restart_fail_action
        .insert(app.view.id.clone(), "update".into());
    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    assert_eq!(
        state
            .monitor
            .pending_retry_action(&app.view.id, "api", now(), true, false),
        None // restart failure registered a fresh backoff
    );
    assert_eq!(
        state
            .monitor
            .restart_fail_action
            .get(&app.view.id)
            .map(String::as_str),
        Some("update")
    );
}

#[tokio::test]
async fn recreate_precedes_restart_and_health_precedes_failure_restart() {
    let mut fake = FakeEngine::new();
    let settings = settings();
    let app = container(
        "api",
        [
            (settings.recreate_label.as_str(), "* * * * *"),
            (settings.restart_label.as_str(), "* * * * *"),
        ],
    );
    fake.lists
        .insert(settings.recreate_label.clone(), Ok(vec![app]));
    let mut state = ScanState::default();
    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    assert!(
        fake.calls()
            .iter()
            .any(|call| call.contains("action:Recreate"))
    );
    assert!(
        !fake
            .calls()
            .iter()
            .any(|call| call.contains("action:Restart"))
    );

    let mut fake = FakeEngine::new();
    let mut unhealthy = container("db", [(settings.health_label.as_str(), "* * * * *")]);
    unhealthy.view.health_status = Some("unhealthy".into());
    fake.lists
        .insert(settings.health_label.clone(), Ok(vec![unhealthy]));
    let mut state = ScanState::default();
    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    assert!(
        fake.calls()
            .iter()
            .any(|call| call.contains("action:HealthRestart"))
    );
    assert!(state.monitor.health_backoff.contains_key("db-id"));
}

#[tokio::test]
async fn dry_run_monitor_only_hooks_prune_detect_and_notifications_are_effects() {
    let mut fake = FakeEngine::new();
    *fake.prune.lock().unwrap() = PruneReport {
        messages: vec!["Pruned images".into()],
    };
    let mut settings = Settings {
        dry_run: true,
        lifecycle_hooks_enabled: true,
        prune_cron: Some("* * * * *".into()),
        monitor_only: true,
        ..settings()
    };
    settings.notifications.insert("prune".into());
    settings.notifications.insert("detect".into());
    let app = container(
        "api",
        [
            (settings.recreate_label.as_str(), "* * * * *"),
            (settings.pre_check_label.as_str(), "check"),
        ],
    );
    fake.lists
        .insert(settings.recreate_label.clone(), Ok(vec![app]));
    let mut state = ScanState {
        monitor: guerite_state::MonitorState {
            known_initialized: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let report = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    let calls = fake.calls();
    assert!(calls.iter().any(|call| call == "hook:pre-check:api"));
    assert!(calls.iter().any(|call| call == "prune"));
    assert!(!calls.iter().any(|call| call.starts_with("action:")));
    assert!(
        calls
            .iter()
            .any(|call| call.starts_with("notify:New monitored containers: api"))
    );
    assert!(report.event_log.contains(&"Pruned images".into()));
}

#[tokio::test]
async fn rolling_restart_ties_are_stable_across_docker_list_orders() {
    let settings = Settings {
        rolling_restart: true,
        ..settings()
    };
    for names in [["alpha", "zeta"], ["zeta", "alpha"]] {
        let mut fake = FakeEngine::new();
        let discovered = names
            .into_iter()
            .map(|name| {
                container(
                    name,
                    [
                        (settings.restart_label.as_str(), "* * * * *"),
                        ("com.docker.compose.project", "stack"),
                    ],
                )
            })
            .collect();
        fake.lists
            .insert(settings.restart_label.clone(), Ok(discovered));
        let mut state = ScanState::default();
        Scan::new(&fake, &settings, &mut state, now(), "host")
            .run_once()
            .await
            .expect("scan");
        let actions: Vec<_> = fake
            .calls()
            .into_iter()
            .filter(|call| call.starts_with("action:"))
            .collect();
        assert_eq!(actions, ["action:Restart:alpha:notify=false"]);
    }
}

#[tokio::test]
async fn rolling_slot_is_consumed_only_by_success_and_stale_retry_is_cleared() {
    let mut settings = Settings {
        rolling_restart: true,
        ..settings()
    };
    settings.notifications.clear();
    let one = container(
        "one",
        [
            (settings.restart_label.as_str(), "* * * * *"),
            ("com.docker.compose.project", "stack"),
        ],
    );
    let two = container(
        "two",
        [
            (settings.restart_label.as_str(), "* * * * *"),
            ("com.docker.compose.project", "stack"),
        ],
    );
    let mut fake = FakeEngine::new();
    *fake.action.lock().unwrap() = false;
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![one, two]));
    let mut state = ScanState::default();
    for key in ["one-id", "one"] {
        state
            .monitor
            .restart_fail_action
            .insert(key.into(), "update".into());
    }

    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .expect("scan");

    assert_eq!(
        fake.calls()
            .iter()
            .filter(|call| call.starts_with("action:Restart"))
            .count(),
        2,
        "failed first action must not consume the project's rolling slot"
    );
    assert!(!state.monitor.restart_fail_action.contains_key("one-id"));
    assert!(!state.monitor.restart_fail_action.contains_key("one"));
}

#[tokio::test]
async fn discovery_preserves_first_seen_order_and_action_request_carries_notify_gate() {
    let mut fake = FakeEngine::new();
    let mut settings = settings();
    settings.notifications.insert("restart".into());
    let first = container("first", [(settings.restart_label.as_str(), "* * * * *")]);
    let second = container("second", [(settings.update_label.as_str(), "* * * * *")]);
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![first]));
    fake.lists
        .insert(settings.update_label.clone(), Ok(vec![second]));
    let mut state = ScanState::default();
    let report = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .expect("scan");

    assert!(
        fake.calls()
            .iter()
            .any(|call| call == "action:Restart:first:notify=true")
    );
    assert!(
        fake.calls()
            .iter()
            .any(|call| call == "action:Update:second:notify=false")
    );
    assert_eq!(
        report
            .schedules
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        ["second", "first"]
    );
}

#[tokio::test]
async fn failed_health_restart_does_not_keep_a_stale_update_retry() {
    let settings = settings();
    let mut unhealthy = container("api", [(settings.health_label.as_str(), "* * * * *")]);
    unhealthy.view.health_status = Some("unhealthy".into());
    let mut fake = FakeEngine::new();
    *fake.action.lock().unwrap() = false;
    fake.lists
        .insert(settings.health_label.clone(), Ok(vec![unhealthy]));
    let mut state = ScanState::default();
    for key in ["api-id", "api"] {
        state
            .monitor
            .restart_fail_action
            .insert(key.into(), "update".into());
    }

    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .expect("scan");

    assert!(!state.monitor.restart_fail_action.contains_key("api-id"));
    assert!(!state.monitor.restart_fail_action.contains_key("api"));
}

#[tokio::test]
async fn failure_backoff_uses_suffix_stripped_name_key() {
    let settings = settings();
    let mut app = container("api", [(settings.restart_label.as_str(), "* * * * *")]);
    app.view.name = "api-guerite-new-deadbeef".into();
    let mut fake = FakeEngine::new();
    *fake.action.lock().unwrap() = false;
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![app]));
    let mut state = ScanState::default();

    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .expect("scan");

    assert!(state.monitor.restart_backoff.contains_key("api"));
    assert!(
        !state
            .monitor
            .restart_backoff
            .contains_key("api-guerite-new-deadbeef")
    );
}

#[tokio::test]
async fn health_failure_metrics_follow_health_notification_gate() {
    for enabled in [false, true] {
        let mut settings = settings();
        if enabled {
            settings.notifications.insert("health_check".into());
        }
        let mut unhealthy = container("api", [(settings.health_label.as_str(), "* * * * *")]);
        unhealthy.view.health_status = Some("unhealthy".into());
        let mut fake = FakeEngine::new();
        *fake.action.lock().unwrap() = false;
        fake.lists
            .insert(settings.health_label.clone(), Ok(vec![unhealthy]));
        let mut state = ScanState::default();
        let report = Scan::new(&fake, &settings, &mut state, now(), "host")
            .run_once()
            .await
            .expect("scan");
        assert_eq!(report.metrics.containers_failed, u64::from(enabled));
    }
}

#[tokio::test]
async fn recoverable_action_error_registers_one_attempt_and_one_message() {
    let mut fake = FakeEngine::new();
    *fake.action_error.lock().unwrap() = Some(EngineError::recoverable("socket reset"));
    let mut settings = settings();
    settings.notifications.insert("restart".into());
    let app = container("api", [(settings.restart_label.as_str(), "* * * * *")]);
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![app]));
    let mut state = ScanState::default();

    let report = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .expect("recoverable action");

    assert_eq!(state.monitor.restart_fail_count.get("api"), Some(&1));
    assert_eq!(
        report
            .event_log
            .iter()
            .filter(|message| message.starts_with("Failed to restart api"))
            .count(),
        1
    );
}

#[tokio::test]
async fn fatal_action_clears_in_flight_and_saves_authoritative_state() {
    let mut fake = FakeEngine::new();
    *fake.action_error.lock().unwrap() = Some(EngineError::fatal("lifecycle exploded"));
    let settings = settings();
    let app = container("api", [(settings.restart_label.as_str(), "* * * * *")]);
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![app]));
    let mut state = ScanState::default();

    let error = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .expect_err("fatal action");

    assert!(error.message.contains("lifecycle exploded"));
    assert!(state.monitor.in_flight.is_empty());
    assert!(fake.calls().iter().any(|call| call == "save"));
    assert!(!fake.saved_states.lock().unwrap().is_empty());
}

#[tokio::test]
async fn ordinary_notifications_precede_detection_and_recoverable_failure_still_saves() {
    let mut fake = FakeEngine::new();
    let mut settings = settings();
    settings.notifications.insert("detect".into());
    settings.notifications.insert("restart".into());
    fake.action_events
        .lock()
        .unwrap()
        .push("Restarted api (scheduled)".into());
    fake.notify_errors
        .lock()
        .unwrap()
        .push_back(EngineError::recoverable("webhook unavailable"));
    let app = container("api", [(settings.restart_label.as_str(), "* * * * *")]);
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![app]));
    let mut state = ScanState {
        monitor: guerite_state::MonitorState {
            known_initialized: true,
            ..Default::default()
        },
        ..Default::default()
    };

    let report = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .expect("recoverable notify");
    let calls = fake.calls();
    let ordinary = calls
        .iter()
        .position(|call| call.starts_with("notify:Restarted api"))
        .expect("ordinary notification");
    let detection = calls
        .iter()
        .position(|call| call.starts_with("notify:New monitored containers"))
        .expect("detection notification");
    let save = calls.iter().rposition(|call| call == "save").expect("save");

    assert!(ordinary < detection && detection < save);
    assert!(report
        .trace
        .iter()
        .any(|event| matches!(event, TraceEvent::Skip { reason, .. } if reason.contains("webhook unavailable"))));
}

#[tokio::test]
async fn action_marks_events_and_health_state_are_saved_from_the_same_snapshot() {
    let mut fake = FakeEngine::new();
    fake.action_marks_created = true;
    fake.action_events
        .lock()
        .unwrap()
        .push("captured lifecycle effect".into());
    let settings = settings();
    let mut unhealthy = container("api", [(settings.health_label.as_str(), "* * * * *")]);
    unhealthy.view.health_status = Some("unhealthy".into());
    fake.lists
        .insert(settings.health_label.clone(), Ok(vec![unhealthy]));
    let mut state = ScanState::default();

    let report = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .expect("scan");

    assert!(
        report
            .event_log
            .contains(&"captured lifecycle effect".into())
    );
    assert!(state.monitor.guerite_created.contains("created-by-action"));
    assert!(state.monitor.health_backoff.contains_key("api-id"));
    assert!(fake.saved_states.lock().unwrap().iter().any(|snapshot| {
        snapshot.guerite_created.contains("created-by-action")
            && snapshot.health_backoff.contains_key("api-id")
    }));
}

#[tokio::test]
async fn invalid_timezone_uses_utc_for_cron_matching() {
    let mut fake = FakeEngine::new();
    let settings = Settings {
        timezone: "Not/A-Timezone".into(),
        ..settings()
    };
    let app = container("api", [(settings.restart_label.as_str(), "0 12 * * *")]);
    fake.lists
        .insert(settings.restart_label.clone(), Ok(vec![app]));
    let mut state = ScanState::default();

    Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .expect("scan");

    assert!(
        fake.calls()
            .iter()
            .any(|call| call.contains("action:Restart:api"))
    );
}

#[tokio::test]
async fn cancellation_stops_before_external_scan_work_and_flushes_state() {
    let fake = FakeEngine::new();
    let settings = settings();
    let mut state = ScanState::default();
    let cancellation = tokio_util::sync::CancellationToken::new();
    cancellation.cancel();

    let error = Scan::new(&fake, &settings, &mut state, now(), "host")
        .with_cancellation(cancellation)
        .run_once()
        .await
        .expect_err("pre-cancelled scan");
    assert!(error.recoverable);
    assert_eq!(fake.calls(), ["save"]);
}

#[tokio::test]
async fn cancellation_during_pull_prevents_starting_update_mutation() {
    let mut fake = FakeEngine::new();
    let settings = settings();
    fake.lists.insert(
        settings.update_label.clone(),
        Ok(vec![container(
            "api",
            [(settings.update_label.as_str(), "* * * * *")],
        )]),
    );
    let cancellation = tokio_util::sync::CancellationToken::new();
    *fake.cancel_on_pull.lock().unwrap() = Some(cancellation.clone());
    let mut state = ScanState::default();

    let error = Scan::new(&fake, &settings, &mut state, now(), "host")
        .with_cancellation(cancellation)
        .run_once()
        .await
        .expect_err("cancelled after pull");
    assert!(error.recoverable);
    assert!(fake.calls().iter().all(|call| !call.starts_with("action:")));
}

#[tokio::test]
async fn cancellation_during_pre_check_prevents_starting_mutation() {
    let mut fake = FakeEngine::new();
    let mut settings = settings();
    settings.lifecycle_hooks_enabled = true;
    let mut target = container("api", [(settings.recreate_label.as_str(), "* * * * *")]);
    target
        .view
        .labels
        .insert(settings.pre_check_label.clone(), "check-before".into());
    fake.lists
        .insert(settings.recreate_label.clone(), Ok(vec![target]));
    let cancellation = tokio_util::sync::CancellationToken::new();
    *fake.cancel_on_hook.lock().unwrap() = Some(cancellation.clone());
    let mut state = ScanState::default();

    let error = Scan::new(&fake, &settings, &mut state, now(), "host")
        .with_cancellation(cancellation)
        .run_once()
        .await
        .expect_err("cancelled after pre-check");
    assert!(error.recoverable);
    assert!(fake.calls().iter().all(|call| !call.starts_with("action:")));
}

#[tokio::test]
async fn cancellation_after_one_action_does_not_start_the_next_container() {
    let mut fake = FakeEngine::new();
    let settings = settings();
    fake.lists.insert(
        settings.restart_label.clone(),
        Ok(vec![
            container("first", [(settings.restart_label.as_str(), "* * * * *")]),
            container("second", [(settings.restart_label.as_str(), "* * * * *")]),
        ]),
    );
    let cancellation = tokio_util::sync::CancellationToken::new();
    *fake.cancel_on_action.lock().unwrap() = Some(cancellation.clone());
    let mut state = ScanState::default();

    let error = Scan::new(&fake, &settings, &mut state, now(), "host")
        .with_cancellation(cancellation)
        .run_once()
        .await
        .expect_err("cancelled after first action");
    assert!(error.recoverable);
    let calls = fake.calls();
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.starts_with("action:"))
            .count(),
        1
    );
    assert_eq!(calls.last().map(String::as_str), Some("save"));
}

#[tokio::test]
async fn recoverable_recovery_failure_emits_the_operator_warning_event() {
    let fake = FakeEngine::new();
    *fake.recover_error.lock().unwrap() = Some((
        "manual-intervention",
        EngineError::recoverable("inspection unavailable"),
    ));
    let settings = settings();
    let mut state = ScanState::default();
    let report = Scan::new(&fake, &settings, &mut state, now(), "host")
        .run_once()
        .await
        .unwrap();
    assert!(report
        .trace
        .iter()
        .any(|event| matches!(event, TraceEvent::Skip { reason, .. } if reason.contains("inspection unavailable"))));
    assert!(report.trace.iter().any(|event| matches!(event, TraceEvent::EffectFailed { stage, recoverable: true } if stage == "manual-intervention")));
    assert!(
        fake.calls()
            .iter()
            .any(|call| call == "recover:failed-upgrades")
    );
}

#[tokio::test]
async fn nonfatal_check_hook_failure_emits_a_warning_without_stopping_the_scan() {
    let mut fake = FakeEngine::new();
    let settings = Settings {
        lifecycle_hooks_enabled: true,
        ..settings()
    };
    *fake.hook_error.lock().unwrap() = Some(EngineError::recoverable("private fixture error"));
    fake.lists.insert(
        settings.restart_label.clone(),
        Ok(vec![container(
            "worker",
            [
                (settings.restart_label.as_str(), "* * * * *"),
                (settings.pre_check_label.as_str(), "echo fixture"),
            ],
        )]),
    );
    let report = Scan::new(&fake, &settings, &mut ScanState::default(), now(), "host")
        .run_once()
        .await
        .unwrap();
    assert!(report.trace.iter().any(|event| matches!(event, TraceEvent::EffectFailed { stage, recoverable: true } if stage == "pre-check")));
    assert_eq!(report.metrics.containers_updated, 1);
    assert!(
        fake.calls()
            .iter()
            .any(|call| call.starts_with("action:Restart:worker:"))
    );
}
