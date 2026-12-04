//! State-aware recovery and safe-prune orchestration for Guerite.
//!
//! This crate contains effects planning and execution, but no Docker SDK, daemon,
//! process-global state, clock, or filesystem I/O. The production adapter supplies
//! structured engine operations and explicit state persistence hooks.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use chrono::{DateTime, Utc};
use guerite_state::{
    MonitorState, RecoveryType, manual_upgrade_resolved, parse_recovery_info,
    resolve_recovery_base_name, strip_guerite_suffix,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContainerValue {
    pub id: String,
    pub name: String,
    pub image_id: Option<String>,
    pub running: Option<bool>,
    pub created_at: Option<DateTime<Utc>>,
    pub labels: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContainerJoin {
    pub created_id: Option<String>,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EngineFailureKind {
    NotFound,
    Timeout,
    Transport,
    Api,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EngineFailure {
    pub kind: EngineFailureKind,
    pub operation: &'static str,
    pub message: String,
}

impl EngineFailure {
    #[must_use]
    pub fn new(
        kind: EngineFailureKind,
        operation: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            operation,
            message: message.into(),
        }
    }

    #[must_use]
    pub fn timeout(operation: &'static str) -> Self {
        Self::new(EngineFailureKind::Timeout, operation, "operation timed out")
    }
}

pub trait RecoveryEngine {
    fn list_all(&mut self) -> Result<Vec<ContainerValue>, EngineFailure>;
    fn inspect(&mut self, container_id: &str) -> Result<ContainerValue, EngineFailure>;
    fn remove_container(&mut self, container_id: &str, force: bool) -> Result<(), EngineFailure>;
    fn rename_container(&mut self, container_id: &str, name: &str) -> Result<(), EngineFailure>;
    fn start_container(&mut self, container_id: &str) -> Result<(), EngineFailure>;
}

pub trait StateEffects {
    fn save_state(&mut self, state: &MonitorState) -> Result<(), SaveStateFailure>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SaveStateFailure {
    pub message: String,
}

impl fmt::Display for SaveStateFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RecoveryOutcome {
    OrphanPromoted {
        container_id: String,
        name: String,
        source: RecoveryType,
        start_succeeded: bool,
    },
    StalledRollbackComplete {
        container_id: String,
        base_name: String,
        age_seconds: i64,
    },
    StalledRollbackFailed {
        container_id: String,
        base_name: String,
        age_seconds: i64,
    },
    RecoveredContainerStartFailed {
        container_id: String,
        base_name: String,
        source: RecoveryType,
    },
    ManualUpgradeResolved {
        container_id: String,
        base_name: String,
    },
    ManualIntervention {
        container_id: String,
        base_name: String,
        original: String,
        target: String,
    },
    MissingUpgradeContainerCleared {
        container_id: String,
    },
    ManualJoinAmbiguous {
        container_id: String,
        base_name: String,
    },
    StateSaveFailed {
        message: String,
    },
    EngineFailed {
        operation: &'static str,
        kind: EngineFailureKind,
        message: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryOptions {
    pub stall_timeout_seconds: i64,
    pub notify: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryResult {
    pub outcomes: Vec<RecoveryOutcome>,
    pub events: Vec<String>,
}

impl RecoveryResult {
    fn new() -> Self {
        Self {
            outcomes: Vec::new(),
            events: Vec::new(),
        }
    }
}

pub fn recover_upgrade_state<E: RecoveryEngine, S: StateEffects>(
    state: &mut MonitorState,
    engine: &mut E,
    saves: &mut S,
    options: &RecoveryOptions,
    now: DateTime<Utc>,
    known_by_name: &BTreeMap<String, ContainerValue>,
) -> RecoveryResult {
    let mut result = RecoveryResult::new();
    if state.upgrades.is_empty() {
        return result;
    }

    recover_orphans(state, engine, &mut result, options.notify);
    let stalled = state.stalled_upgrades(now, options.stall_timeout_seconds);
    for item in stalled {
        let persisted = state.upgrades.get(&item.container_id).cloned();
        let Some(upgrade) = persisted else { continue };
        let live = match engine.inspect(&item.container_id) {
            Ok(container) => Some(container),
            Err(error) => {
                if error.kind != EngineFailureKind::NotFound {
                    result.outcomes.push(engine_outcome(error));
                }
                None
            }
        };
        let base_name = resolve_recovery_base_name(
            &item.container_id,
            upgrade.base_name.as_deref(),
            live.as_ref().map(|value| value.name.as_str()),
        );
        let rollback_succeeded = attempt_stalled_rollback(
            engine,
            &base_name,
            live.as_ref(),
            &upgrade,
            &mut result,
            options.notify,
        );
        if rollback_succeeded {
            state.complete_stalled_recovery(&item.container_id, &base_name, true);
        } else {
            upgrade_state_after_failed_recovery(
                state,
                &item.container_id,
                &base_name,
                live.as_ref(),
            );
        }
        if let Err(error) = saves.save_state(state) {
            result.outcomes.push(RecoveryOutcome::StateSaveFailed {
                message: error.message,
            });
        }
        let age_seconds = item.age.num_seconds();
        if rollback_succeeded {
            if options.notify {
                result
                    .events
                    .push(format!("Rolled back stalled upgrade for {base_name}"));
            }
            result
                .outcomes
                .push(RecoveryOutcome::StalledRollbackComplete {
                    container_id: item.container_id,
                    base_name,
                    age_seconds,
                });
        } else {
            if options.notify {
                result.events.push(format!(
                    "Stalled upgrade for {base_name} could not be rolled back; manual intervention required"
                ));
            }
            result
                .outcomes
                .push(RecoveryOutcome::StalledRollbackFailed {
                    container_id: item.container_id,
                    base_name,
                    age_seconds,
                });
        }
    }

    manual_intervention(state, engine, saves, &mut result, options.notify);
    reconcile_failed_upgrades(
        state,
        engine,
        saves,
        &mut result,
        options.notify,
        known_by_name,
    );
    result
}

fn recover_orphans<E: RecoveryEngine>(
    state: &MonitorState,
    engine: &mut E,
    result: &mut RecoveryResult,
    notify: bool,
) {
    let Ok(containers) = engine.list_all() else {
        return;
    };
    let names: BTreeSet<_> = containers
        .iter()
        .map(|container| container.name.clone())
        .collect();
    let mut restored = names;
    let mut old_bases: BTreeMap<String, usize> = BTreeMap::new();
    for container in &containers {
        if let Some(info) = parse_recovery_info(&container.name)
            && info.recovery_type == RecoveryType::Old
        {
            *old_bases
                .entry(strip_guerite_suffix(&container.name))
                .or_default() += 1;
        }
    }
    for container in &containers {
        let Some(mut info) = parse_recovery_info(&container.name) else {
            continue;
        };
        info.base_name = strip_guerite_suffix(&container.name);
        if restored.contains(&info.base_name) {
            continue;
        }
        if container.running != Some(true) && info.recovery_type == RecoveryType::Old {
            continue;
        }
        let group: Vec<_> = containers
            .iter()
            .filter(|candidate| {
                parse_recovery_info(&candidate.name)
                    .is_some_and(|_| strip_guerite_suffix(&candidate.name) == info.base_name)
            })
            .collect();
        let same_type = group
            .iter()
            .filter(|candidate| {
                parse_recovery_info(&candidate.name).is_some_and(|candidate_info| {
                    candidate_info.recovery_type == info.recovery_type
                })
            })
            .count();
        if !persisted_identity_matches(state, &info, container, &containers)
            || same_type != 1
            || group.len() != 1
            || (info.recovery_type == RecoveryType::New && old_bases.contains_key(&info.base_name))
        {
            result.outcomes.push(RecoveryOutcome::ManualJoinAmbiguous {
                container_id: container.id.clone(),
                base_name: info.base_name.clone(),
            });
            continue;
        }
        if promote(
            engine,
            container,
            &info.base_name,
            info.recovery_type,
            result,
            notify,
        ) {
            restored.insert(info.base_name);
        }
    }
}

fn persisted_identity_matches(
    state: &MonitorState,
    info: &guerite_state::RecoveryInfo,
    container: &ContainerValue,
    inventory: &[ContainerValue],
) -> bool {
    let mut matching = state
        .upgrades
        .iter()
        .filter(|(_, upgrade)| upgrade.base_name.as_deref() == Some(info.base_name.as_str()));
    let Some((original_id, upgrade)) = matching.next() else {
        return false;
    };
    if matching.next().is_some()
        || upgrade.status != "in-progress"
        || original_id.is_empty()
        || container.id.is_empty()
    {
        return false;
    }
    let expected_image = match info.recovery_type {
        RecoveryType::Old
            if original_id == &container.id
                && upgrade
                    .old_temp_name
                    .as_ref()
                    .is_none_or(|name| name == &container.name)
                && upgrade
                    .replacement_id
                    .as_ref()
                    .is_none_or(|id| !inventory.iter().any(|entry| &entry.id == id)) =>
        {
            upgrade.original_image_id.as_deref()
        }
        RecoveryType::New
            if original_id != &container.id
                && upgrade.replacement_id.as_ref() == Some(&container.id)
                && upgrade.replacement_temp_name.as_ref() == Some(&container.name)
                && !inventory.iter().any(|entry| &entry.id == original_id) =>
        {
            upgrade.target_image_id.as_deref()
        }
        _ => return false,
    };
    expected_image
        .is_some_and(|image| !image.is_empty() && container.image_id.as_deref() == Some(image))
}

fn attempt_stalled_rollback<E: RecoveryEngine>(
    engine: &mut E,
    base_name: &str,
    live_original: Option<&ContainerValue>,
    persisted: &guerite_state::UpgradeState,
    result: &mut RecoveryResult,
    notify: bool,
) -> bool {
    let containers = match engine.list_all() {
        Ok(containers) => containers,
        Err(error) => {
            result.outcomes.push(engine_outcome(error));
            return false;
        }
    };
    let production_exists = containers
        .iter()
        .any(|container| container.name == base_name);
    let mut old = Vec::new();
    let mut new = Vec::new();
    let mut failed = Vec::new();
    for container in &containers {
        let Some(info) = parse_recovery_info(&container.name) else {
            continue;
        };
        if strip_guerite_suffix(&container.name) != base_name {
            continue;
        }
        match info.recovery_type {
            RecoveryType::Old => old.push(container),
            RecoveryType::New => new.push(container),
            RecoveryType::Failed => failed.push(container),
        }
    }
    if old.len() > 1 || new.len() > 1 || !failed.is_empty() {
        result.outcomes.push(RecoveryOutcome::ManualJoinAmbiguous {
            container_id: old
                .first()
                .or_else(|| new.first())
                .map_or_else(String::new, |container| container.id.clone()),
            base_name: base_name.to_owned(),
        });
        return false;
    }
    let expected_original = persisted.original_image_id.as_deref();
    let live_matches_original = live_original.is_none_or(|container| {
        expected_original.is_none_or(|expected| container.image_id.as_deref() == Some(expected))
    });
    let swap_identity = [old.first(), new.first()]
        .into_iter()
        .flatten()
        .filter_map(|container| {
            parse_recovery_info(&container.name).map(|info| {
                (
                    strip_guerite_suffix(&container.name),
                    info.suffix,
                    info.timestamp,
                    info.fail_count,
                )
            })
        })
        .collect::<Vec<_>>();
    let same_swap = swap_identity.len() <= 1
        || swap_identity.windows(2).all(|pair| {
            pair[0].0 == pair[1].0
                && pair[0].1 == pair[1].1
                && pair[0].2 == pair[1].2
                && pair[0].3 == pair[1].3
        });
    let target_matches = new.first().is_none_or(|container| {
        persisted
            .target_image_id
            .as_deref()
            .is_none_or(|expected| container.image_id.as_deref() == Some(expected))
    });
    if !live_matches_original || !same_swap || !target_matches {
        result.outcomes.push(RecoveryOutcome::ManualJoinAmbiguous {
            container_id: live_original.map_or_else(String::new, |container| container.id.clone()),
            base_name: base_name.to_owned(),
        });
        return false;
    }
    if old.is_empty() && new.is_empty() {
        return true;
    }
    if old.is_empty() && !production_exists && new.len() == 1 {
        return promote(engine, new[0], base_name, RecoveryType::New, result, notify);
    }
    for container in new {
        if let Err(error) = engine.remove_container(&container.id, true) {
            result.outcomes.push(engine_outcome(error));
            return false;
        }
    }
    if old.len() == 1 && !production_exists {
        return promote(engine, old[0], base_name, RecoveryType::Old, result, notify);
    }
    true
}

fn promote<E: RecoveryEngine>(
    engine: &mut E,
    container: &ContainerValue,
    base_name: &str,
    source: RecoveryType,
    result: &mut RecoveryResult,
    notify: bool,
) -> bool {
    if let Err(error) = engine.rename_container(&container.id, base_name) {
        result.outcomes.push(engine_outcome(error));
        return false;
    }
    let start_succeeded = match engine.start_container(&container.id) {
        Ok(()) => true,
        Err(error) => {
            result.outcomes.push(engine_outcome(error));
            result
                .outcomes
                .push(RecoveryOutcome::RecoveredContainerStartFailed {
                    container_id: container.id.clone(),
                    base_name: base_name.to_owned(),
                    source,
                });
            false
        }
    };
    if notify && start_succeeded {
        result.events.push(format!(
            "Promoted {} container {} to {base_name}",
            recovery_word(source),
            container.name
        ));
    }
    result.outcomes.push(RecoveryOutcome::OrphanPromoted {
        container_id: container.id.clone(),
        name: base_name.to_owned(),
        source,
        start_succeeded,
    });
    start_succeeded
}

fn upgrade_state_after_failed_recovery(
    state: &mut MonitorState,
    container_id: &str,
    base_name: &str,
    live: Option<&ContainerValue>,
) {
    if let Some(upgrade) = state.upgrades.get_mut(container_id) {
        "failed".clone_into(&mut upgrade.status);
        if upgrade.base_name.is_none() {
            let name = live.map_or(base_name, |container| container.name.as_str());
            upgrade.base_name = Some(strip_guerite_suffix(name));
        }
    }
}

fn manual_intervention<E: RecoveryEngine, S: StateEffects>(
    state: &mut MonitorState,
    engine: &mut E,
    saves: &mut S,
    result: &mut RecoveryResult,
    notify: bool,
) {
    let failed: Vec<_> = state
        .upgrades
        .iter()
        .filter(|(id, upgrade)| upgrade.status == "failed" && !state.upgrade_notified.contains(*id))
        .map(|(id, upgrade)| (id.clone(), upgrade.clone()))
        .collect();
    for (container_id, upgrade) in failed {
        let inspection = engine.inspect(&container_id);
        let base_name = resolve_recovery_base_name(
            &container_id,
            upgrade.base_name.as_deref(),
            inspection.as_ref().ok().map(|value| value.name.as_str()),
        );
        if notify {
            result.events.push(format!(
                "Upgrade failed for {base_name}; manual intervention may be required. Original: {}, Target: {}",
                upgrade.original_image_id.as_deref().unwrap_or("unknown"),
                upgrade.target_image_id.as_deref().unwrap_or("unknown"),
            ));
        }
        result.outcomes.push(RecoveryOutcome::ManualIntervention {
            container_id: container_id.clone(),
            base_name,
            original: upgrade
                .original_image_id
                .unwrap_or_else(|| "unknown".into()),
            target: upgrade.target_image_id.unwrap_or_else(|| "unknown".into()),
        });
        state.upgrade_notified.insert(container_id.clone());
        if inspection
            .as_ref()
            .is_err_and(|error| error.kind == EngineFailureKind::NotFound)
        {
            state.clear_upgrade(&container_id);
            result
                .outcomes
                .push(RecoveryOutcome::MissingUpgradeContainerCleared { container_id });
        }
        if let Err(error) = saves.save_state(state) {
            result.outcomes.push(RecoveryOutcome::StateSaveFailed {
                message: error.message,
            });
        }
    }
}

fn reconcile_failed_upgrades<E: RecoveryEngine, S: StateEffects>(
    state: &mut MonitorState,
    engine: &mut E,
    saves: &mut S,
    result: &mut RecoveryResult,
    notify: bool,
    known_by_name: &BTreeMap<String, ContainerValue>,
) {
    let failed: Vec<_> = state
        .upgrades
        .iter()
        .filter(|(_, upgrade)| upgrade.status == "failed")
        .map(|(id, upgrade)| (id.clone(), upgrade.clone()))
        .collect();
    for (container_id, upgrade) in failed {
        let container = match engine.inspect(&container_id) {
            Ok(container) => container,
            Err(error) if error.kind == EngineFailureKind::NotFound => {
                let Some(base) = upgrade.base_name.as_deref() else {
                    continue;
                };
                let Some(container) = known_by_name.get(base) else {
                    continue;
                };
                container.clone()
            }
            Err(error) => {
                result.outcomes.push(engine_outcome(error));
                continue;
            }
        };
        if upgrade.base_name.is_none() {
            if let Some(persisted) = state.upgrades.get_mut(&container_id) {
                persisted.base_name = Some(strip_guerite_suffix(&container.name));
            }
            if let Err(error) = saves.save_state(state) {
                result.outcomes.push(RecoveryOutcome::StateSaveFailed {
                    message: error.message,
                });
            }
        }
        if !manual_upgrade_resolved(&upgrade, container.image_id.as_deref()) {
            continue;
        }
        let base_name = strip_guerite_suffix(&container.name);
        state.clear_upgrade(&container_id);
        state.upgrade_notified.remove(&container_id);
        state.clear_restart_state(&container_id, &base_name);
        state.clear_restart_state(&container.id, &base_name);
        if notify {
            result.events.push(format!(
                "Detected manual upgrade for {base_name}; clearing failed upgrade state"
            ));
        }
        result
            .outcomes
            .push(RecoveryOutcome::ManualUpgradeResolved {
                container_id: container_id.clone(),
                base_name,
            });
        if let Err(error) = saves.save_state(state) {
            result.outcomes.push(RecoveryOutcome::StateSaveFailed {
                message: error.message,
            });
        }
    }
}

fn engine_outcome(error: EngineFailure) -> RecoveryOutcome {
    RecoveryOutcome::EngineFailed {
        operation: error.operation,
        kind: error.kind,
        message: error.message,
    }
}

const fn recovery_word(recovery_type: RecoveryType) -> &'static str {
    match recovery_type {
        RecoveryType::Old => "old",
        RecoveryType::New => "new",
        RecoveryType::Failed => "failed",
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PruneOptions {
    pub rollback_grace_seconds: i64,
    pub timeout_seconds: Option<u64>,
    pub existing_timeout_seconds: Option<u64>,
    pub notify: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PrunedEntry {
    Deleted(String),
    Untagged(String),
    Unknown(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PruneResultValue {
    pub reclaimed_bytes: Option<u64>,
    pub deleted: Vec<PrunedEntry>,
}

pub trait PruneEngine {
    fn list_all(&mut self) -> Result<Vec<ContainerValue>, EngineFailure>;
    fn remove_container(&mut self, container_id: &str, force: bool) -> Result<(), EngineFailure>;
    fn prune_images(
        &mut self,
        filters: &BTreeMap<String, String>,
        timeout_seconds: u64,
    ) -> Result<PruneResultValue, EngineFailure>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PruneOutcome {
    ListFailed(EngineFailure),
    RemovedStaleRollback {
        container_id: String,
        name: String,
        age_seconds: i64,
    },
    RemoveFailed(EngineFailure),
    Protected {
        image_ids: Vec<String>,
    },
    Pruned {
        reclaimed_bytes: Option<u64>,
        deleted_count: usize,
    },
    Failed(EngineFailure),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PruneRunResult {
    pub outcomes: Vec<PruneOutcome>,
    pub events: Vec<String>,
}

#[allow(clippy::too_many_lines)]
pub fn run_prune<E: PruneEngine>(
    engine: &mut E,
    options: &PruneOptions,
    now: DateTime<Utc>,
) -> PruneRunResult {
    let containers = match engine.list_all() {
        Ok(containers) => containers,
        Err(error) => {
            return PruneRunResult {
                outcomes: vec![PruneOutcome::ListFailed(error)],
                events: Vec::new(),
            };
        }
    };
    let names: BTreeSet<_> = containers
        .iter()
        .map(|container| container.name.clone())
        .collect();
    let recovery_counts = recovery_group_counts(&containers);
    let mut remaining: Vec<OutcomeRef<'_>> = Vec::new();
    let mut events = Vec::new();
    let mut outcomes = Vec::new();
    for container in &containers {
        let Some(info) = parse_recovery_info(&container.name) else {
            continue;
        };
        let base = strip_guerite_suffix(&container.name);
        if recovery_counts
            .get(&(base.clone(), recovery_word(info.recovery_type)))
            .is_some_and(|count| *count > 1)
        {
            remaining.push(OutcomeRef::Kept(container));
            continue;
        }
        let age_seconds = container
            .created_at
            .map(|created| now.signed_duration_since(created).num_seconds());
        let eligible = names.contains(&base)
            && container.created_at.is_some_and(|created| created <= now)
            && age_seconds.is_some_and(|age| age >= options.rollback_grace_seconds)
            && container.running == Some(false);
        if !eligible {
            remaining.push(OutcomeRef::Kept(container));
            continue;
        }
        match engine.remove_container(&container.id, false) {
            Ok(()) => {
                let age = age_seconds.unwrap_or(0);
                if options.notify {
                    events.push(format!(
                        "Removed stale rollback container {}",
                        container.name
                    ));
                }
                outcomes.push(PruneOutcome::RemovedStaleRollback {
                    container_id: container.id.clone(),
                    name: container.name.clone(),
                    age_seconds: age,
                });
                remaining.push(OutcomeRef::Removed);
            }
            Err(error) => {
                remaining.push(OutcomeRef::Kept(container));
                outcomes.push(PruneOutcome::RemoveFailed(error));
            }
        }
    }
    let protected: Vec<_> = remaining
        .iter()
        .filter_map(|value| match value {
            OutcomeRef::Kept(container) => container.image_id.clone(),
            OutcomeRef::Removed => None,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let unknown_rollback_image = remaining
        .iter()
        .any(|value| matches!(value, OutcomeRef::Kept(container) if container.image_id.is_none()));
    if unknown_rollback_image {
        if options.notify {
            events
                .push("Skipping prune while a rollback container has an unknown image".to_owned());
        }
        outcomes.push(PruneOutcome::Protected {
            image_ids: Vec::new(),
        });
        return PruneRunResult { outcomes, events };
    }
    if !protected.is_empty() {
        let short: String = protected
            .iter()
            .map(|id| short_id(id))
            .collect::<Vec<_>>()
            .join(", ");
        if options.notify {
            events.push(format!(
                "Skipping prune while rollback containers exist; protected images: {short}"
            ));
        }
        outcomes.push(PruneOutcome::Protected {
            image_ids: protected,
        });
        return PruneRunResult { outcomes, events };
    }
    let timeout = options
        .timeout_seconds
        .filter(|value| *value > 0)
        .or_else(|| {
            options
                .existing_timeout_seconds
                .filter(|value| *value > 0)
                .map(|value| value.saturating_mul(3))
        })
        .unwrap_or(180);
    let mut filters = BTreeMap::new();
    filters.insert("dangling".into(), "false".into());
    match engine.prune_images(&filters, timeout) {
        Ok(result) => {
            if options.notify {
                events.push(
                    "Pruned images".to_owned()
                        + &result
                            .reclaimed_bytes
                            .map(|value| format!("; reclaimed {}", format_space(value)))
                            .unwrap_or_default(),
                );
                if !result.deleted.is_empty() {
                    let labels: Vec<_> = result
                        .deleted
                        .iter()
                        .map(|entry| match entry {
                            PrunedEntry::Deleted(v)
                            | PrunedEntry::Untagged(v)
                            | PrunedEntry::Unknown(v) => v.clone(),
                        })
                        .take(5)
                        .collect();
                    if !labels.is_empty() {
                        events.push(format!(
                            "Pruned entries:\n{}{}",
                            labels.join("\n"),
                            if result.deleted.len() > labels.len() {
                                format!("\n(+{} more)", result.deleted.len() - labels.len())
                            } else {
                                String::new()
                            }
                        ));
                    }
                }
            }
            outcomes.push(PruneOutcome::Pruned {
                reclaimed_bytes: result.reclaimed_bytes,
                deleted_count: result.deleted.len(),
            });
        }
        Err(error) => {
            if options.notify {
                events.push(if error.kind == EngineFailureKind::Timeout {
                    "Image prune timed out: operation timed out".to_owned()
                } else {
                    format!("Image prune failed: {}", error.message)
                });
            }
            outcomes.push(PruneOutcome::Failed(error));
        }
    }
    PruneRunResult { outcomes, events }
}

fn recovery_group_counts(containers: &[ContainerValue]) -> BTreeMap<(String, &'static str), usize> {
    let mut counts = BTreeMap::new();
    for container in containers {
        if let Some(info) = parse_recovery_info(&container.name) {
            *counts
                .entry((
                    strip_guerite_suffix(&container.name),
                    recovery_word(info.recovery_type),
                ))
                .or_default() += 1;
        }
    }
    counts
}

enum OutcomeRef<'a> {
    Kept(&'a ContainerValue),
    Removed,
}

fn short_id(value: &str) -> String {
    value
        .split(':')
        .next_back()
        .unwrap_or(value)
        .chars()
        .take(12)
        .collect()
}
#[allow(clippy::cast_precision_loss)]
fn format_space(bytes: u64) -> String {
    if bytes >= 1_073_741_824 {
        format!("{:.2} GB", bytes as f64 / 1_073_741_824_f64)
    } else {
        format!("{:.2} MB", bytes as f64 / 1_048_576_f64)
    }
}

#[cfg(test)]
mod tests;
