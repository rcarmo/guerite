use std::collections::BTreeMap;

use chrono::Duration;

use super::*;

fn now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2025-01-01T12:00:00Z")
        .unwrap()
        .to_utc()
}

fn container(id: &str, name: &str, image: &str, running: bool, age: i64) -> ContainerValue {
    ContainerValue {
        id: id.into(),
        name: name.into(),
        image_id: Some(image.into()),
        running: Some(running),
        created_at: Some(now() - Duration::seconds(age)),
        labels: BTreeMap::new(),
    }
}

#[derive(Clone, Debug, Default)]
struct FakeEngine {
    containers: Vec<ContainerValue>,
    calls: Vec<String>,
    fail: BTreeMap<String, EngineFailureKind>,
    prune_result: Option<PruneResultValue>,
    prune_timeout: Option<u64>,
    prune_filters: BTreeMap<String, String>,
}

impl FakeEngine {
    fn fail(&mut self, operation: impl Into<String>, kind: EngineFailureKind) {
        self.fail.insert(operation.into(), kind);
    }
}

impl RecoveryEngine for FakeEngine {
    fn list_all(&mut self) -> Result<Vec<ContainerValue>, EngineFailure> {
        self.calls.push("list".into());
        if let Some(kind) = self.fail.remove("list") {
            return Err(EngineFailure::new(kind, "list", "list failed"));
        }
        Ok(self.containers.clone())
    }

    fn inspect(&mut self, container_id: &str) -> Result<ContainerValue, EngineFailure> {
        self.calls.push(format!("inspect:{container_id}"));
        if let Some(kind) = self.fail.remove(&format!("inspect:{container_id}")) {
            return Err(EngineFailure::new(kind, "inspect", "inspect failed"));
        }
        self.containers
            .iter()
            .find(|container| container.id == container_id)
            .cloned()
            .ok_or_else(|| EngineFailure::new(EngineFailureKind::NotFound, "inspect", "missing"))
    }

    fn remove_container(&mut self, container_id: &str, force: bool) -> Result<(), EngineFailure> {
        self.calls
            .push(format!("remove:{container_id}:force={force}"));
        if let Some(kind) = self.fail.remove(&format!("remove:{container_id}")) {
            return Err(EngineFailure::new(
                kind,
                "remove_container",
                "remove failed",
            ));
        }
        self.containers
            .retain(|container| container.id != container_id);
        Ok(())
    }

    fn rename_container(&mut self, container_id: &str, name: &str) -> Result<(), EngineFailure> {
        self.calls.push(format!("rename:{container_id}:{name}"));
        if let Some(kind) = self.fail.remove(&format!("rename:{container_id}")) {
            return Err(EngineFailure::new(
                kind,
                "rename_container",
                "rename failed",
            ));
        }
        if let Some(value) = self
            .containers
            .iter_mut()
            .find(|container| container.id == container_id)
        {
            value.name = name.to_owned();
        }
        Ok(())
    }

    fn start_container(&mut self, container_id: &str) -> Result<(), EngineFailure> {
        self.calls.push(format!("start:{container_id}"));
        if let Some(kind) = self.fail.remove(&format!("start:{container_id}")) {
            return Err(EngineFailure::new(kind, "start_container", "start failed"));
        }
        if let Some(value) = self
            .containers
            .iter_mut()
            .find(|container| container.id == container_id)
        {
            value.running = Some(true);
        }
        Ok(())
    }
}

impl PruneEngine for FakeEngine {
    fn list_all(&mut self) -> Result<Vec<ContainerValue>, EngineFailure> {
        <Self as RecoveryEngine>::list_all(self)
    }

    fn remove_container(&mut self, container_id: &str, force: bool) -> Result<(), EngineFailure> {
        <Self as RecoveryEngine>::remove_container(self, container_id, force)
    }

    fn prune_images(
        &mut self,
        filters: &BTreeMap<String, String>,
        timeout_seconds: u64,
    ) -> Result<PruneResultValue, EngineFailure> {
        self.calls.push(format!("prune:{timeout_seconds}"));
        self.prune_timeout = Some(timeout_seconds);
        self.prune_filters = filters.clone();
        if let Some(kind) = self.fail.remove("prune") {
            return Err(EngineFailure::new(kind, "prune_images", "prune failed"));
        }
        Ok(self.prune_result.clone().unwrap_or(PruneResultValue {
            reclaimed_bytes: Some(0),
            deleted: Vec::new(),
        }))
    }
}

#[derive(Clone, Debug, Default)]
struct FakeSaves {
    snapshots: Vec<MonitorState>,
    fail_next: bool,
}

impl StateEffects for FakeSaves {
    fn save_state(&mut self, state: &MonitorState) -> Result<(), SaveStateFailure> {
        if self.fail_next {
            self.fail_next = false;
            return Err(SaveStateFailure {
                message: "save failed".into(),
            });
        }
        self.snapshots.push(state.clone());
        Ok(())
    }
}

fn options() -> RecoveryOptions {
    RecoveryOptions {
        stall_timeout_seconds: 30,
        notify: true,
    }
}

fn stalled_state() -> MonitorState {
    let mut state = MonitorState::default();
    state.upgrades.insert(
        "tracked".into(),
        guerite_state::UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            started_at: Some(now() - Duration::seconds(31)),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            ..guerite_state::UpgradeState::default()
        },
    );
    state
}

#[test]
fn stalled_rollback_removes_new_before_restoring_old() {
    let mut state = stalled_state();
    let mut engine = FakeEngine {
        containers: vec![
            container(
                "tracked",
                "app-guerite-old-swap-123-0",
                "sha256:old",
                false,
                100,
            ),
            container(
                "new-id",
                "app-guerite-new-swap-123-0",
                "sha256:new",
                true,
                90,
            ),
        ],
        ..FakeEngine::default()
    };
    let mut saves = FakeSaves::default();

    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut saves,
        &options(),
        now(),
        &BTreeMap::new(),
    );

    assert!(
        engine.calls.windows(3).any(|calls| calls
            == [
                "remove:new-id:force=true",
                "rename:tracked:app",
                "start:tracked"
            ]),
        "calls: {:?}",
        engine.calls
    );
    assert!(!state.upgrades.contains_key("tracked"));
    assert!(
        result
            .events
            .contains(&"Rolled back stalled upgrade for app".to_owned())
    );
    assert_eq!(saves.snapshots.len(), 1);
}

#[test]
fn failed_recovery_container_is_never_promoted() {
    let mut state = stalled_state();
    let mut engine = FakeEngine {
        containers: vec![container(
            "failed",
            "app-guerite-failed-failed-1-0",
            "sha256:failed",
            true,
            50,
        )],
        ..FakeEngine::default()
    };
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut FakeSaves::default(),
        &options(),
        now(),
        &BTreeMap::new(),
    );
    assert!(!engine.calls.iter().any(|call| call.starts_with("rename:")));
    assert!(!engine.calls.iter().any(|call| call.starts_with("start:")));
    assert!(
        result
            .outcomes
            .iter()
            .any(|outcome| matches!(outcome, RecoveryOutcome::ManualJoinAmbiguous { .. }))
    );
}

#[test]
fn ambiguous_join_does_not_delete_any_recovery_container() {
    let mut state = stalled_state();
    let mut engine = FakeEngine {
        containers: vec![
            container("old-a", "app-guerite-old-a", "old", false, 100),
            container("old-b", "app-guerite-old-b", "old", false, 100),
        ],
        ..FakeEngine::default()
    };
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut FakeSaves::default(),
        &options(),
        now(),
        &BTreeMap::new(),
    );

    assert!(!engine.calls.iter().any(|call| call.starts_with("remove:")));
    assert!(
        result
            .outcomes
            .contains(&RecoveryOutcome::ManualJoinAmbiguous {
                container_id: "old-a".into(),
                base_name: "app".into(),
            })
    );
    assert!(!state.upgrades.contains_key("tracked"));
}

#[test]
fn different_swap_new_container_is_not_removed_or_promoted() {
    let mut state = stalled_state();
    let mut engine = FakeEngine {
        containers: vec![
            container(
                "tracked",
                "app-guerite-old-swapA-1-0",
                "sha256:old",
                false,
                100,
            ),
            container(
                "other-new",
                "app-guerite-new-swapB-2-0",
                "sha256:new",
                true,
                90,
            ),
        ],
        ..FakeEngine::default()
    };
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut FakeSaves::default(),
        &options(),
        now(),
        &BTreeMap::new(),
    );
    assert!(!engine.calls.iter().any(|call| call.starts_with("remove:")));
    assert!(!engine.calls.iter().any(|call| call.starts_with("rename:")));
    assert!(
        result
            .outcomes
            .iter()
            .any(|outcome| matches!(outcome, RecoveryOutcome::StalledRollbackFailed { .. }))
    );
    assert_eq!(
        state
            .upgrades
            .get("tracked")
            .map(|value| value.status.as_str()),
        Some("failed")
    );
}

#[test]
fn persisted_original_image_mismatch_blocks_destructive_recovery() {
    let mut state = stalled_state();
    let mut engine = FakeEngine {
        containers: vec![
            container(
                "tracked",
                "app-guerite-old-swap-1-0",
                "sha256:other-old",
                false,
                100,
            ),
            container("new-id", "app-guerite-new-swap-1-0", "sha256:new", true, 90),
        ],
        ..FakeEngine::default()
    };
    recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut FakeSaves::default(),
        &options(),
        now(),
        &BTreeMap::new(),
    );
    assert!(!engine.calls.iter().any(|call| call.starts_with("remove:")));
    assert!(!engine.calls.iter().any(|call| call.starts_with("rename:")));
}

#[test]
fn stalled_recovery_reports_state_save_failure_without_hiding_transition() {
    let mut state = stalled_state();
    state.upgrade_notified.insert("tracked".into());
    let mut engine = FakeEngine {
        containers: vec![
            container("tracked", "app-guerite-old-a", "sha256:old", false, 100),
            container("other", "app-guerite-old-b", "sha256:old", false, 100),
        ],
        ..FakeEngine::default()
    };
    let mut saves = FakeSaves {
        fail_next: true,
        ..FakeSaves::default()
    };
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut saves,
        &options(),
        now(),
        &BTreeMap::new(),
    );

    assert!(result.outcomes.contains(&RecoveryOutcome::StateSaveFailed {
        message: "save failed".into()
    }));
    assert_eq!(
        state
            .upgrades
            .get("tracked")
            .map(|value| value.status.as_str()),
        Some("failed")
    );
}

#[test]
fn orphan_old_restore_renames_then_starts_and_reports_failed_start() {
    let mut state = stalled_state();
    let mut upgrade = state.upgrades.remove("tracked").unwrap();
    upgrade.started_at = Some(now());
    state.upgrades.insert("old".into(), upgrade);
    let mut engine = FakeEngine {
        containers: vec![container(
            "old",
            "app-guerite-old-deadbeef",
            "sha256:old",
            true,
            50,
        )],
        ..FakeEngine::default()
    };
    engine.fail("start:old", EngineFailureKind::Api);
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut FakeSaves::default(),
        &options(),
        now(),
        &BTreeMap::new(),
    );

    assert_eq!(
        engine
            .calls
            .iter()
            .position(|call| call == "rename:old:app")
            .unwrap()
            + 1,
        engine
            .calls
            .iter()
            .position(|call| call == "start:old")
            .unwrap()
    );
    assert!(result.outcomes.contains(&RecoveryOutcome::OrphanPromoted {
        container_id: "old".into(),
        name: "app".into(),
        source: RecoveryType::Old,
        start_succeeded: false,
    }));
    assert!(
        result
            .outcomes
            .contains(&RecoveryOutcome::RecoveredContainerStartFailed {
                container_id: "old".into(),
                base_name: "app".into(),
                source: RecoveryType::Old,
            })
    );
    assert_eq!(result.events, [] as [String; 0]);
}

#[test]
fn stalled_promotion_start_failure_retains_failed_tracking() {
    let mut state = stalled_state();
    let mut engine = FakeEngine {
        containers: vec![container(
            "tracked",
            "app-guerite-old-swap-123-0",
            "sha256:old",
            false,
            100,
        )],
        ..FakeEngine::default()
    };
    engine.fail("start:tracked", EngineFailureKind::Api);
    let mut saves = FakeSaves::default();

    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut saves,
        &options(),
        now(),
        &BTreeMap::new(),
    );

    assert!(engine.calls.contains(&"rename:tracked:app".to_owned()));
    assert!(engine.calls.contains(&"start:tracked".to_owned()));
    assert_eq!(state.upgrades["tracked"].status, "failed");
    assert_eq!(state.upgrades["tracked"].base_name.as_deref(), Some("app"));
    assert!(
        result
            .outcomes
            .contains(&RecoveryOutcome::RecoveredContainerStartFailed {
                container_id: "tracked".into(),
                base_name: "app".into(),
                source: RecoveryType::Old,
            })
    );
    assert!(
        result
            .outcomes
            .contains(&RecoveryOutcome::StalledRollbackFailed {
                container_id: "tracked".into(),
                base_name: "app".into(),
                age_seconds: 31,
            })
    );
    assert!(
        !result
            .outcomes
            .iter()
            .any(|outcome| matches!(outcome, RecoveryOutcome::StalledRollbackComplete { .. }))
    );
}

#[test]
fn missing_stalled_container_notifies_once_and_clears_state() {
    let mut state = stalled_state();
    state.upgrades.get_mut("tracked").unwrap().status = "failed".into();
    let mut engine = FakeEngine::default();
    let mut saves = FakeSaves::default();
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut saves,
        &options(),
        now(),
        &BTreeMap::new(),
    );

    assert!(
        result
            .outcomes
            .iter()
            .any(|outcome| matches!(outcome, RecoveryOutcome::ManualIntervention { .. }))
    );
    assert!(
        result
            .outcomes
            .contains(&RecoveryOutcome::MissingUpgradeContainerCleared {
                container_id: "tracked".into()
            })
    );
    assert!(state.upgrades.is_empty());
    assert!(state.upgrade_notified.contains("tracked"));
}

#[test]
fn orphan_new_with_old_peer_is_an_explicit_ambiguity_hold() {
    let mut state = stalled_state();
    state.upgrades.get_mut("tracked").unwrap().started_at = Some(now());
    let mut engine = FakeEngine {
        containers: vec![
            container("old", "app-guerite-old-swap", "sha256:old", true, 50),
            container("new", "app-guerite-new-swap", "sha256:new", true, 50),
        ],
        ..FakeEngine::default()
    };
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut FakeSaves::default(),
        &options(),
        now(),
        &BTreeMap::new(),
    );

    assert!(!engine.calls.iter().any(|call| call.starts_with("rename:")));
    assert!(!engine.calls.iter().any(|call| call.starts_with("start:")));
    assert!(
        result
            .outcomes
            .iter()
            .any(|outcome| matches!(outcome, RecoveryOutcome::ManualJoinAmbiguous { .. }))
    );
}

#[test]
fn orphan_promotion_requires_the_recorded_old_or_replacement_identity() {
    for (candidate, id, proof_id, proof_name, old_present) in [
        ("old", "decoy", None, None, false),
        (
            "old",
            "tracked",
            None,
            Some("app-guerite-old-different"),
            false,
        ),
        ("new", "new-id", None, None, false),
        (
            "new",
            "other-id",
            Some("new-id"),
            Some("app-guerite-new-test"),
            false,
        ),
        (
            "new",
            "new-id",
            Some("new-id"),
            Some("app-guerite-new-different"),
            false,
        ),
        (
            "new",
            "new-id",
            Some("new-id"),
            Some("app-guerite-new-test"),
            true,
        ),
        (
            "new",
            "tracked",
            Some("tracked"),
            Some("app-guerite-new-test"),
            false,
        ),
    ] {
        let mut state = stalled_state();
        let upgrade = state.upgrades.get_mut("tracked").unwrap();
        upgrade.started_at = Some(now());
        if candidate == "old" {
            upgrade.old_temp_name = proof_name.map(str::to_owned);
        } else {
            upgrade.replacement_id = proof_id.map(str::to_owned);
            upgrade.replacement_temp_name = proof_name.map(str::to_owned);
        }
        let before = state.upgrades.clone();
        let mut engine = FakeEngine {
            containers: vec![container(
                id,
                &format!("app-guerite-{candidate}-test"),
                &format!("sha256:{candidate}"),
                true,
                50,
            )],
            ..FakeEngine::default()
        };
        if old_present {
            engine.containers.push(container(
                "tracked",
                "renamed-out-of-band",
                "sha256:old",
                true,
                50,
            ));
        }
        let result = recover_upgrade_state(
            &mut state,
            &mut engine,
            &mut FakeSaves::default(),
            &options(),
            now(),
            &BTreeMap::new(),
        );
        assert!(
            engine
                .calls
                .iter()
                .all(|call| !call.starts_with("rename:") && !call.starts_with("start:")),
            "unsafe promotion: {candidate} {id} {proof_id:?} {proof_name:?} {old_present}"
        );
        assert!(
            result
                .outcomes
                .iter()
                .any(|outcome| matches!(outcome, RecoveryOutcome::ManualJoinAmbiguous { .. }))
        );
        assert_eq!(state.upgrades, before);
    }
}

#[test]
fn recorded_replacement_can_promote_when_its_original_is_absent() {
    let mut state = stalled_state();
    let upgrade = state.upgrades.get_mut("tracked").unwrap();
    upgrade.started_at = Some(now());
    upgrade.replacement_id = Some("new-id".into());
    upgrade.replacement_temp_name = Some("app-guerite-new-test".into());
    let mut engine = FakeEngine {
        containers: vec![container(
            "new-id",
            "app-guerite-new-test",
            "sha256:new",
            true,
            50,
        )],
        ..FakeEngine::default()
    };
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut FakeSaves::default(),
        &options(),
        now(),
        &BTreeMap::new(),
    );
    assert!(
        engine
            .calls
            .windows(2)
            .any(|pair| pair == ["rename:new-id:app", "start:new-id"])
    );
    assert!(result.outcomes.contains(&RecoveryOutcome::OrphanPromoted {
        container_id: "new-id".into(),
        name: "app".into(),
        source: RecoveryType::New,
        start_succeeded: true
    }));
}

#[test]
fn no_upgrades_returns_before_orphan_listing_and_preserves_engine_state() {
    let mut state = MonitorState::default();
    let mut engine = FakeEngine {
        containers: vec![container(
            "new",
            "app-guerite-new-swap",
            "sha256:new",
            true,
            50,
        )],
        ..FakeEngine::default()
    };
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut FakeSaves::default(),
        &options(),
        now(),
        &BTreeMap::new(),
    );

    assert!(
        engine.calls.is_empty(),
        "unexpected calls: {:?}",
        engine.calls
    );
    assert_eq!(result.outcomes, [] as [RecoveryOutcome; 0]);
    assert_eq!(result.events, [] as [String; 0]);
    assert!(state.upgrades.is_empty());
}

#[test]
fn manual_resolution_clears_all_restart_evidence_and_preserves_notification_marker_rules() {
    let mut state = stalled_state();
    let upgrade = state.upgrades.get_mut("tracked").unwrap();
    upgrade.status = "failed".into();
    let current = container("tracked", "app", "sha256:new", true, 1);
    let mut engine = FakeEngine {
        containers: vec![current],
        ..FakeEngine::default()
    };
    let known = BTreeMap::new();
    state.restart_backoff.insert("tracked".into(), now());
    state.restart_fail_count.insert("tracked".into(), 2);
    state
        .restart_fail_action
        .insert("app".into(), "update".into());
    let result = recover_upgrade_state(
        &mut state,
        &mut engine,
        &mut FakeSaves::default(),
        &options(),
        now(),
        &known,
    );

    assert!(
        result
            .outcomes
            .contains(&RecoveryOutcome::ManualUpgradeResolved {
                container_id: "tracked".into(),
                base_name: "app".into()
            })
    );
    assert!(state.restart_backoff.is_empty());
    assert!(state.restart_fail_count.is_empty());
    assert!(state.restart_fail_action.is_empty());
    assert!(state.upgrade_notified.is_empty());
}

#[test]
fn prune_protects_rollback_images_before_pruning() {
    let mut engine = FakeEngine {
        containers: vec![
            container("app", "app", "sha256:live", true, 10_000),
            container(
                "old",
                "app-guerite-old-deadbeef",
                "sha256:protected",
                false,
                10,
            ),
        ],
        ..FakeEngine::default()
    };
    let result = run_prune(
        &mut engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: Some(45),
            existing_timeout_seconds: Some(10),
            notify: true,
        },
        now(),
    );

    assert!(!engine.calls.iter().any(|call| call.starts_with("prune:")));
    assert!(result.outcomes.contains(&PruneOutcome::Protected {
        image_ids: vec!["sha256:protected".into()]
    }));
}

#[test]
fn prune_removes_stale_rollbacks_only_when_base_exists_and_threshold_passed() {
    let mut engine = FakeEngine {
        containers: vec![
            container("app", "app", "sha256:live", true, 10_000),
            container(
                "old",
                "app-guerite-old-deadbeef",
                "sha256:old",
                false,
                3_601,
            ),
        ],
        ..FakeEngine::default()
    };
    let result = run_prune(
        &mut engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: Some(0),
            existing_timeout_seconds: Some(20),
            notify: true,
        },
        now(),
    );

    assert_eq!(engine.prune_timeout, Some(60));
    assert!(
        engine
            .calls
            .iter()
            .any(|call| call == "remove:old:force=false")
    );
    assert_eq!(
        engine.prune_filters.get("dangling").map(String::as_str),
        Some("false")
    );
    assert!(
        result
            .outcomes
            .contains(&PruneOutcome::RemovedStaleRollback {
                container_id: "old".into(),
                name: "app-guerite-old-deadbeef".into(),
                age_seconds: 3_601
            })
    );
}

#[test]
fn prune_retains_stale_running_rollback_and_protects_its_image() {
    let mut engine = FakeEngine {
        containers: vec![
            container("app", "app", "live", true, 10_000),
            container("old", "app-guerite-old-deadbeef", "protected", true, 4_000),
        ],
        ..FakeEngine::default()
    };
    let result = run_prune(
        &mut engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: None,
            existing_timeout_seconds: None,
            notify: true,
        },
        now(),
    );
    assert_eq!(engine.calls, ["list"]);
    assert_eq!(
        result.outcomes,
        [PruneOutcome::Protected {
            image_ids: vec!["protected".into()]
        }]
    );
}

#[test]
fn prune_does_not_remove_ambiguous_recovery_join() {
    let mut engine = FakeEngine {
        containers: vec![
            container("app", "app", "live", true, 10_000),
            container("old-a", "app-guerite-old-a", "protected-a", false, 5_000),
            container("old-b", "app-guerite-old-b", "protected-b", false, 5_000),
        ],
        ..FakeEngine::default()
    };
    let result = run_prune(
        &mut engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: Some(30),
            existing_timeout_seconds: None,
            notify: true,
        },
        now(),
    );

    assert!(
        !engine
            .calls
            .iter()
            .any(|call| call.starts_with("remove:") || call.starts_with("prune:"))
    );
    assert!(result.outcomes.contains(&PruneOutcome::Protected {
        image_ids: vec!["protected-a".into(), "protected-b".into()]
    }));
}

#[test]
fn prune_remove_failure_keeps_image_protected() {
    let mut engine = FakeEngine {
        containers: vec![
            container("app", "app", "live", true, 10_000),
            container("old", "app-guerite-old-deadbeef", "protected", false, 4_000),
        ],
        ..FakeEngine::default()
    };
    engine.fail("remove:old", EngineFailureKind::Api);
    let result = run_prune(
        &mut engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: None,
            existing_timeout_seconds: None,
            notify: true,
        },
        now(),
    );

    assert!(
        result
            .outcomes
            .iter()
            .any(|outcome| matches!(outcome, PruneOutcome::RemoveFailed(_)))
    );
    assert!(result.outcomes.contains(&PruneOutcome::Protected {
        image_ids: vec!["protected".into()]
    }));
    assert!(!engine.calls.iter().any(|call| call.starts_with("prune:")));
}

#[test]
fn nested_rollback_prune_uses_shared_repeated_suffix_strip() {
    let mut engine = FakeEngine {
        containers: vec![
            container("prod", "app", "sha256:prod", true, 10_000),
            container(
                "nested",
                "app-guerite-old-inner-guerite-new-outer-123-0",
                "sha256:nested",
                false,
                7_200,
            ),
        ],
        ..FakeEngine::default()
    };

    let result = run_prune(
        &mut engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: None,
            existing_timeout_seconds: None,
            notify: false,
        },
        now(),
    );

    assert!(
        engine
            .calls
            .contains(&"remove:nested:force=false".to_owned())
    );
    assert!(result.outcomes.iter().any(|outcome| matches!(
        outcome,
        PruneOutcome::RemovedStaleRollback {
            container_id,
            ..
        } if container_id == "nested"
    )));
}

#[test]
fn prune_never_deletes_future_created_rollback_even_at_zero_grace() {
    let mut future = container(
        "future-old",
        "app-guerite-old-future",
        "sha256:old",
        false,
        100,
    );
    future.created_at = Some(now() + Duration::milliseconds(500));
    let mut engine = FakeEngine {
        containers: vec![container("prod", "app", "sha256:prod", true, 200), future],
        ..FakeEngine::default()
    };
    let result = run_prune(
        &mut engine,
        &PruneOptions {
            rollback_grace_seconds: 0,
            timeout_seconds: None,
            existing_timeout_seconds: None,
            notify: true,
        },
        now(),
    );
    assert!(!engine.calls.iter().any(|call| call.starts_with("remove:")));
    assert!(!engine.calls.iter().any(|call| call.starts_with("prune:")));
    assert!(
        result
            .outcomes
            .iter()
            .any(|outcome| matches!(outcome, PruneOutcome::Protected { .. }))
    );
}

#[test]
fn prune_skips_global_prune_when_retained_image_is_unknown() {
    let mut rollback = container(
        "unknown-old",
        "app-guerite-old-unknown",
        "sha256:ignored",
        false,
        100,
    );
    rollback.created_at = None;
    rollback.image_id = None;
    let mut engine = FakeEngine {
        containers: vec![container("prod", "app", "sha256:prod", true, 200), rollback],
        ..FakeEngine::default()
    };
    let result = run_prune(
        &mut engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: None,
            existing_timeout_seconds: None,
            notify: true,
        },
        now(),
    );
    assert!(!engine.calls.iter().any(|call| call.starts_with("prune:")));
    assert!(
        result
            .events
            .contains(&"Skipping prune while a rollback container has an unknown image".to_owned())
    );
}

#[test]
fn prune_uses_fallback_timeout_and_emits_bounded_entry_summary() {
    let mut engine = FakeEngine {
        prune_result: Some(PruneResultValue {
            reclaimed_bytes: Some(1_073_741_824),
            deleted: (0..7)
                .map(|index| PrunedEntry::Deleted(format!("sha256:{index}")))
                .collect(),
        }),
        ..FakeEngine::default()
    };
    let result = run_prune(
        &mut engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: None,
            existing_timeout_seconds: Some(7),
            notify: true,
        },
        now(),
    );

    assert_eq!(engine.prune_timeout, Some(21));
    assert_eq!(engine.prune_filters["dangling"], "false");
    assert!(result.events.iter().any(|event| event.contains("1.00 GB")));
    assert!(
        result
            .events
            .iter()
            .any(|event| event.contains("(+2 more)"))
    );
}

#[test]
fn prune_timeout_and_list_failures_are_structured() {
    let mut list_engine = FakeEngine::default();
    list_engine.fail("list", EngineFailureKind::Timeout);
    let result = run_prune(
        &mut list_engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: None,
            existing_timeout_seconds: None,
            notify: true,
        },
        now(),
    );
    assert!(matches!(
        result.outcomes.as_slice(),
        [PruneOutcome::ListFailed(_)]
    ));

    let mut prune_engine = FakeEngine::default();
    prune_engine.fail("prune", EngineFailureKind::Timeout);
    let result = run_prune(
        &mut prune_engine,
        &PruneOptions {
            rollback_grace_seconds: 3_600,
            timeout_seconds: None,
            existing_timeout_seconds: Some(25),
            notify: true,
        },
        now(),
    );
    assert_eq!(prune_engine.prune_timeout, Some(75));
    assert!(matches!(
        result.outcomes.as_slice(),
        [PruneOutcome::Failed(_)]
    ));
    assert!(
        result
            .events
            .contains(&"Image prune timed out: operation timed out".to_owned())
    );
}
