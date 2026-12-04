use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::engine::Engine;
use crate::error::{EngineError, EngineErrorKind};
use crate::journal::{UpgradeJournal, UpgradeJournalFactory};
use crate::model::{
    ContainerInspection, CreateContainerRequest, HealthOutcome, Hook, HookKind, HookStartRequest,
    LifecycleOptions, Mount,
};
use crate::runtime::{Clock, HealthWaiter};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FailurePoint {
    PreCheck,
    Preflight,
    Journal,
    PreUpdateHook,
    RenameOld,
    Create,
    StopOldSharedMount,
    ConnectMacNetwork,
    StartNew,
    Health,
    PromoteNew,
    PostUpdateHook,
    Rollback,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OutcomeStatus {
    Succeeded,
    RolledBack,
    RollbackFailed,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum HookObservation {
    Completed { hook: HookKind, exit_code: i64 },
    AcceptedTempfail { hook: HookKind, exit_code: i64 },
    Warning { hook: HookKind, message: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct UpgradeEffect {
    pub container_id: String,
    pub base_name: String,
    pub status: UpgradeStatus,
    pub original_image_id: Option<String>,
    pub target_image_id: Option<String>,
    pub started_at: guerite_state::DateTime<guerite_state::Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_temp_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement_temp_name: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UpgradeStatus {
    InProgress,
    Completed,
    Failed,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[allow(clippy::struct_excessive_bools)] // Mirrors Python's independently observable rollback state.
pub struct RollbackOutcome {
    pub success: bool,
    #[serde(default)]
    pub errors: Vec<String>,
    #[serde(default)]
    pub new_removed: bool,
    #[serde(default)]
    pub old_name_restored: bool,
    #[serde(default)]
    pub old_start_attempted: bool,
    #[serde(default)]
    pub survivor_container_ids: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LifecycleOutcome {
    pub status: OutcomeStatus,
    pub base_name: String,
    pub old_container_id: String,
    pub new_container_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_point: Option<FailurePoint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub hooks: Vec<HookObservation>,
    #[serde(default)]
    pub protected_image_ids: Vec<String>,
    #[serde(default)]
    pub releasable_old_image_ids: Vec<String>,
    #[serde(default)]
    pub upgrade_effects: Vec<UpgradeEffect>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rollback: Option<RollbackOutcome>,
}

#[derive(Clone, Debug)]
pub struct Lifecycle<'a> {
    engine: &'a dyn Engine,
    clock: &'a dyn Clock,
    health: &'a dyn HealthWaiter,
    journal_factory: Option<&'a dyn UpgradeJournalFactory>,
}

impl<'a> Lifecycle<'a> {
    #[must_use]
    pub const fn new(
        engine: &'a dyn Engine,
        clock: &'a dyn Clock,
        health: &'a dyn HealthWaiter,
    ) -> Self {
        Self {
            engine,
            clock,
            health,
            journal_factory: None,
        }
    }

    #[must_use]
    pub const fn with_journal_factory(mut self, factory: &'a dyn UpgradeJournalFactory) -> Self {
        self.journal_factory = Some(factory);
        self
    }

    /// Run the Python `restart_container` swap protocol. Engine operations always
    /// use recording-friendly neutral values; no production Docker adapter exists here.
    #[allow(clippy::too_many_lines)] // Keep the authoritative Python operation order in one audit surface.
    pub async fn recreate(
        &self,
        source: ContainerInspection,
        options: LifecycleOptions,
    ) -> LifecycleOutcome {
        let base_name = guerite_state::strip_guerite_suffix(source.base_name().as_str());
        let old_container_id = source.id.clone();
        if base_name.is_empty() || old_container_id.is_empty() {
            return failed_precondition(
                &base_name,
                &old_container_id,
                source.image_id.as_ref(),
                "container name and ID are required",
            );
        }

        let mut warnings = preflight_mounts(
            |path: &str| Path::new(path).exists(),
            &source.mounts,
            &base_name,
        );
        let suffix = old_container_id.chars().take(8).collect::<String>();
        let temp_old_name = format!("{base_name}-guerite-old-{suffix}");
        let temp_new_name = format!("{base_name}-guerite-new-{suffix}");
        let request = build_create_request(&source, &options, &temp_new_name);
        let mut hooks = Vec::new();
        if let Err(error) = self.engine.validate_create(&request) {
            return failed_before_mutation(
                base_name,
                old_container_id,
                FailurePoint::Preflight,
                error.to_string(),
                warnings,
                hooks,
                &source,
                Vec::new(),
            );
        }
        let started_at = self.clock.wall_now();
        let mut upgrade_effects = Vec::new();
        let journal = if options.is_upgrade && options.target_image_id.is_some() {
            let effect = UpgradeEffect {
                container_id: old_container_id.clone(),
                base_name: base_name.clone(),
                status: UpgradeStatus::InProgress,
                original_image_id: source.image_id.clone(),
                target_image_id: options.target_image_id.clone(),
                started_at,
                replacement_id: None,
                old_temp_name: Some(temp_old_name.clone()),
                replacement_temp_name: Some(temp_new_name.clone()),
            };
            let Some(factory) = self.journal_factory else {
                return failed_before_mutation(
                    base_name,
                    old_container_id,
                    FailurePoint::Journal,
                    "durable upgrade journal factory is required".into(),
                    warnings,
                    hooks,
                    &source,
                    vec![UpgradeEffect {
                        status: UpgradeStatus::Failed,
                        ..effect
                    }],
                );
            };
            let bound = match factory.for_upgrade(&effect) {
                Ok(bound) => bound,
                Err(error) => {
                    return failed_before_mutation(
                        base_name,
                        old_container_id,
                        FailurePoint::Journal,
                        error.to_string(),
                        warnings,
                        hooks,
                        &source,
                        vec![UpgradeEffect {
                            status: UpgradeStatus::Failed,
                            ..effect
                        }],
                    );
                }
            };
            if let Err(error) = bound.persist(&effect).await {
                return failed_before_mutation(
                    base_name,
                    old_container_id,
                    FailurePoint::Journal,
                    format!("could not persist in-progress upgrade: {error}"),
                    warnings,
                    hooks,
                    &source,
                    vec![UpgradeEffect {
                        status: UpgradeStatus::Failed,
                        ..effect
                    }],
                );
            }
            upgrade_effects.push(effect);
            Some(bound)
        } else {
            None
        };

        if let Some(hook) = options.pre_check.as_ref() {
            if let Some(error) = self
                .run_hook_into(&old_container_id, hook, &mut hooks, &mut warnings)
                .await
            {
                for effect in &mut upgrade_effects {
                    effect.status = UpgradeStatus::Failed;
                }
                let journal_error = persist_effects(journal.as_deref(), &upgrade_effects).await;
                let (point, failure) = if let Some(journal_error) = journal_error {
                    warnings.push(format!("could not persist failed upgrade: {journal_error}"));
                    (
                        FailurePoint::Journal,
                        format!("{error}; terminal journal save failed: {journal_error}"),
                    )
                } else {
                    (FailurePoint::PreCheck, error)
                };
                return failed_before_mutation(
                    base_name,
                    old_container_id,
                    point,
                    failure,
                    warnings,
                    hooks,
                    &source,
                    upgrade_effects,
                );
            }
        }

        let mut state = SwapState {
            original_name: base_name.clone(),
            temp_old_name,
            temp_new_name,
            old_id: old_container_id.clone(),
            old_renamed: false,
            new_id: None,
            new_renamed_to_production: false,
            old_removed: false,
        };

        if let Some(hook) = options.pre_update.as_ref() {
            if let Some(error) = self
                .run_hook_into(&old_container_id, hook, &mut hooks, &mut warnings)
                .await
            {
                return self
                    .finish_failure(
                        FailurePoint::PreUpdateHook,
                        error,
                        state,
                        &source,
                        options,
                        warnings,
                        hooks,
                        upgrade_effects,
                        journal.as_deref(),
                    )
                    .await;
            }
        }

        if let Err(error) = self
            .engine
            .rename_container(&old_container_id, &state.temp_old_name)
            .await
        {
            return self
                .finish_failure(
                    FailurePoint::RenameOld,
                    error.to_string(),
                    state,
                    &source,
                    options,
                    warnings,
                    hooks,
                    upgrade_effects,
                    journal.as_deref(),
                )
                .await;
        }
        state.old_renamed = true;

        let new_id = match self.engine.create_container(request).await {
            Ok(id)
                if !old_container_id.starts_with(&id)
                    && id != state.temp_old_name
                    && id != state.original_name =>
            {
                id
            }
            Ok(id) => {
                // Engine paths also accept short IDs and names. Never let a create
                // reply put any known alias of the original on the removal path.
                let error = if id.is_empty() {
                    "create_container returned no ID"
                } else {
                    "create_container returned the original container ID or a known alias"
                };
                return self
                    .finish_failure(
                        FailurePoint::Create,
                        error.into(),
                        state,
                        &source,
                        options,
                        warnings,
                        hooks,
                        upgrade_effects,
                        journal.as_deref(),
                    )
                    .await;
            }
            Err(error) => {
                return self
                    .finish_failure(
                        FailurePoint::Create,
                        error.to_string(),
                        state,
                        &source,
                        options,
                        warnings,
                        hooks,
                        upgrade_effects,
                        journal.as_deref(),
                    )
                    .await;
            }
        };
        state.new_id = Some(new_id.clone());
        for effect in &mut upgrade_effects {
            effect.replacement_id = Some(new_id.clone());
        }
        if let Some(error) = persist_effects(journal.as_deref(), &upgrade_effects).await {
            return self
                .finish_failure(
                    FailurePoint::Journal,
                    format!("could not persist replacement identity before old stop: {error}"),
                    state,
                    &source,
                    options,
                    warnings,
                    hooks,
                    upgrade_effects,
                    journal.as_deref(),
                )
                .await;
        }

        if let Err(error) = self
            .engine
            .stop_container(
                &old_container_id,
                options.stop_timeout.map(duration_seconds),
            )
            .await
        {
            if source.has_writable_shared_mount() {
                return self
                    .finish_failure(
                        FailurePoint::StopOldSharedMount,
                        format!(
                            "old container {base_name} could not be stopped and a writable shared mount is active: {error}"
                        ),
                        state,
                        &source,
                        options,
                        warnings,
                        hooks,
                        upgrade_effects,
                        journal.as_deref(),
                    )
                    .await;
            }
            warnings.push(format!(
                "failed to stop old container {base_name}: {error} (continuing without writable shared mounts)"
            ));
        }

        let mut attached = Vec::new();
        for network in source.mac_networks() {
            match self.engine.connect_network(&new_id, &network).await {
                Ok(()) => attached.push(network.network.clone()),
                Err(error) => {
                    for attached_network in attached {
                        if let Err(cleanup_error) = self
                            .engine
                            .disconnect_network(&new_id, &attached_network)
                            .await
                        {
                            warnings.push(format!(
                                "could not disconnect {attached_network} during MAC rollback: {cleanup_error}"
                            ));
                        }
                    }
                    return self
                        .finish_failure(
                            FailurePoint::ConnectMacNetwork,
                            error.to_string(),
                            state,
                            &source,
                            options,
                            warnings,
                            hooks,
                            upgrade_effects,
                            journal.as_deref(),
                        )
                        .await;
                }
            }
        }

        if let Err(error) = self.engine.start_container(&new_id).await {
            return self
                .finish_failure(
                    FailurePoint::StartNew,
                    error.to_string(),
                    state,
                    &source,
                    options,
                    warnings,
                    hooks,
                    upgrade_effects,
                    journal.as_deref(),
                )
                .await;
        }

        if source.has_healthcheck {
            if let HealthOutcome::Failed { last } = self
                .health
                .wait(self.engine, &new_id, options.health_timeout, self.clock)
                .await
            {
                return self
                    .finish_failure(
                        FailurePoint::Health,
                        format!("new container unhealthy (last status {last:?})"),
                        state,
                        &source,
                        options,
                        warnings,
                        hooks,
                        upgrade_effects,
                        journal.as_deref(),
                    )
                    .await;
            }
        }

        if let Err(error) = self
            .engine
            .rename_container(&new_id, &state.original_name)
            .await
        {
            return self
                .finish_failure(
                    FailurePoint::PromoteNew,
                    error.to_string(),
                    state,
                    &source,
                    options,
                    warnings,
                    hooks,
                    upgrade_effects,
                    journal.as_deref(),
                )
                .await;
        }
        state.new_renamed_to_production = true;

        match self.engine.remove_container(&old_container_id, false).await {
            Ok(()) => state.old_removed = true,
            Err(error) => warnings.push(format!(
                "could not remove old rollback container {}: {error}",
                state.temp_old_name
            )),
        }

        if let Some(hook) = options.post_update.as_ref() {
            if let Some(error) = self
                .run_hook_into(&new_id, hook, &mut hooks, &mut warnings)
                .await
            {
                return self
                    .finish_failure(
                        FailurePoint::PostUpdateHook,
                        error,
                        state,
                        &source,
                        options,
                        warnings,
                        hooks,
                        upgrade_effects,
                        journal.as_deref(),
                    )
                    .await;
            }
        }

        if let Some(hook) = options.post_check.as_ref() {
            if let Some(error) = self
                .run_hook_into(&new_id, hook, &mut hooks, &mut warnings)
                .await
            {
                warnings.push(format!(
                    "post-check compatibility failure after promotion: {error}"
                ));
            }
        }

        for effect in &mut upgrade_effects {
            effect.status = UpgradeStatus::Completed;
        }
        if let Some(error) = persist_effects(journal.as_deref(), &upgrade_effects).await {
            return LifecycleOutcome {
                status: OutcomeStatus::RollbackFailed,
                base_name,
                old_container_id,
                new_container_id: Some(new_id),
                failure_point: Some(FailurePoint::Journal),
                failure: Some(format!("could not persist terminal upgrade: {error}")),
                warnings,
                hooks,
                protected_image_ids: source
                    .image_id
                    .iter()
                    .chain(options.target_image_id.as_ref())
                    .cloned()
                    .collect(),
                releasable_old_image_ids: Vec::new(),
                upgrade_effects,
                rollback: None,
            };
        }
        let releasable_old_image_ids =
            if state.old_removed && options.is_upgrade && options.target_image_id.is_some() {
                source
                    .image_id
                    .iter()
                    .filter(|old| options.target_image_id.as_ref() != Some(*old))
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
        let protected_image_ids = source
            .image_id
            .iter()
            .filter(|old| !releasable_old_image_ids.contains(old))
            .cloned()
            .collect();

        LifecycleOutcome {
            status: OutcomeStatus::Succeeded,
            base_name,
            old_container_id,
            new_container_id: Some(new_id),
            failure_point: None,
            failure: None,
            warnings,
            hooks,
            protected_image_ids,
            releasable_old_image_ids,
            upgrade_effects,
            rollback: None,
        }
    }

    /// Python's scheduled restart uses an in-place container restart, with no swap.
    pub async fn restart_in_place(
        &self,
        source: ContainerInspection,
        pre_check: Option<Hook>,
        post_check: Option<Hook>,
    ) -> LifecycleOutcome {
        let base_name = source.base_name();
        let mut warnings = Vec::new();
        let mut hooks = Vec::new();
        if let Some(hook) = pre_check.as_ref() {
            if let Some(error) = self
                .run_hook_into(&source.id, hook, &mut hooks, &mut warnings)
                .await
            {
                return failed_before_mutation(
                    base_name,
                    source.id.clone(),
                    FailurePoint::PreCheck,
                    error,
                    warnings,
                    hooks,
                    &source,
                    Vec::new(),
                );
            }
        }
        if let Err(error) = self.engine.restart_container(&source.id).await {
            return failed_before_mutation(
                base_name,
                source.id.clone(),
                FailurePoint::StartNew,
                error.to_string(),
                warnings,
                hooks,
                &source,
                Vec::new(),
            );
        }
        if let Some(hook) = post_check.as_ref() {
            if let Some(error) = self
                .run_hook_into(&source.id, hook, &mut hooks, &mut warnings)
                .await
            {
                warnings.push(format!("post-check compatibility failure: {error}"));
            }
        }
        LifecycleOutcome {
            status: OutcomeStatus::Succeeded,
            base_name,
            old_container_id: source.id,
            new_container_id: None,
            failure_point: None,
            failure: None,
            warnings,
            hooks,
            protected_image_ids: Vec::new(),
            releasable_old_image_ids: Vec::new(),
            upgrade_effects: Vec::new(),
            rollback: None,
        }
    }

    async fn run_hook_into(
        &self,
        container: &str,
        hook: &Hook,
        observations: &mut Vec<HookObservation>,
        warnings: &mut Vec<String>,
    ) -> Option<String> {
        match run_hook(self.engine, container, hook).await {
            Ok(observation) => {
                if let HookObservation::Warning { message, .. } = &observation {
                    warnings.push(message.clone());
                }
                observations.push(observation);
                None
            }
            Err(HookFailure::Warning(message)) => {
                let observation = HookObservation::Warning {
                    hook: hook.kind,
                    message: message.clone(),
                };
                observations.push(observation);
                warnings.push(message);
                None
            }
            Err(HookFailure::Fatal(error)) => Some(error),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_failure(
        &self,
        point: FailurePoint,
        failure: String,
        state: SwapState,
        source: &ContainerInspection,
        options: LifecycleOptions,
        mut warnings: Vec<String>,
        hooks: Vec<HookObservation>,
        mut upgrade_effects: Vec<UpgradeEffect>,
        journal: Option<&dyn UpgradeJournal>,
    ) -> LifecycleOutcome {
        let rollback = rollback(self.engine, &state).await;
        let status = if rollback.success {
            OutcomeStatus::RolledBack
        } else {
            OutcomeStatus::RollbackFailed
        };
        for effect in &mut upgrade_effects {
            effect.status = UpgradeStatus::Failed;
        }
        let journal_failure = persist_effects(journal, &upgrade_effects).await;
        if let Some(error) = journal_failure.as_ref() {
            warnings.push(format!("could not persist failed upgrade: {error}"));
        }
        let mut protected = BTreeSet::<String>::new();
        if let Some(image) = source.image_id.as_ref() {
            protected.insert(image.clone());
        }
        if !rollback.new_removed {
            if let Some(target) = options.target_image_id {
                protected.insert(target);
            }
        }
        LifecycleOutcome {
            base_name: state.original_name,
            old_container_id: state.old_id,
            new_container_id: state.new_id,
            status,
            failure_point: Some(if journal_failure.is_some() {
                FailurePoint::Journal
            } else if rollback.success {
                point
            } else {
                FailurePoint::Rollback
            }),
            failure: Some(failure),
            warnings,
            hooks,
            protected_image_ids: protected.into_iter().collect(),
            releasable_old_image_ids: Vec::new(),
            upgrade_effects,
            rollback: Some(rollback),
        }
    }
}

#[derive(Clone, Debug)]
struct SwapState {
    original_name: String,
    temp_old_name: String,
    temp_new_name: String,
    old_id: String,
    old_renamed: bool,
    new_id: Option<String>,
    new_renamed_to_production: bool,
    old_removed: bool,
}

async fn rollback(engine: &dyn Engine, state: &SwapState) -> RollbackOutcome {
    let mut outcome = RollbackOutcome {
        success: true,
        ..RollbackOutcome::default()
    };

    if state.old_removed && state.new_renamed_to_production {
        outcome.success = false;
        outcome
            .errors
            .push("late failure after old removal; promoted replacement retained".to_owned());
        if let Some(new_id) = state.new_id.as_deref() {
            outcome.survivor_container_ids.push(new_id.to_owned());
        }
        return outcome;
    }

    if let Some(new_id) = state.new_id.as_deref() {
        if state.new_renamed_to_production {
            if let Err(error) = engine.rename_container(new_id, &state.temp_new_name).await {
                outcome
                    .errors
                    .push(format!("rename promoted new container back: {error}"));
            }
        }

        if let Err(error) = engine.remove_container(new_id, true).await {
            outcome
                .errors
                .push(format!("first remove of new container: {error}"));
            let failed_new_name = format!(
                "{}-guerite-failed-{}",
                state.original_name,
                new_id.chars().take(8).collect::<String>()
            );
            if let Err(rename_error) = engine.rename_container(new_id, &failed_new_name).await {
                outcome.success = false;
                outcome
                    .errors
                    .push(format!("rename failed new container away: {rename_error}"));
                outcome.survivor_container_ids.push(new_id.to_owned());
            } else if let Err(second_error) = engine.remove_container(new_id, true).await {
                outcome.success = false;
                outcome
                    .errors
                    .push(format!("remove new container after rename: {second_error}"));
                outcome.survivor_container_ids.push(new_id.to_owned());
            } else {
                outcome.new_removed = true;
            }
        } else {
            outcome.new_removed = true;
        }
    } else {
        outcome.new_removed = true;
    }

    if state.old_renamed {
        match engine
            .rename_container(&state.old_id, &state.original_name)
            .await
        {
            Ok(()) => {
                outcome.old_name_restored = true;
                if outcome.new_removed {
                    outcome.old_start_attempted = true;
                    if let Err(error) = engine.start_container(&state.old_id).await {
                        outcome.success = false;
                        outcome
                            .errors
                            .push(format!("start restored old container: {error}"));
                        outcome.survivor_container_ids.push(state.old_id.clone());
                    }
                } else {
                    // A failed Start or removal does not prove that the replacement is stopped.
                    // Starting the original could let both containers write the same volume.
                    outcome.success = false;
                    outcome.errors.push("restored original name without starting: replacement removal was not confirmed".to_owned());
                    outcome.survivor_container_ids.push(state.old_id.clone());
                }
            }
            Err(error) => {
                outcome.success = false;
                outcome
                    .errors
                    .push(format!("restore old container name: {error}"));
                outcome.survivor_container_ids.push(state.old_id.clone());
            }
        }
    }

    outcome.survivor_container_ids.sort();
    outcome.survivor_container_ids.dedup();
    outcome
}

async fn persist_effects(
    journal: Option<&dyn UpgradeJournal>,
    effects: &[UpgradeEffect],
) -> Option<String> {
    let journal = journal?;
    for effect in effects {
        if let Err(error) = journal.persist(effect).await {
            return Some(error.to_string());
        }
    }
    None
}

fn build_create_request(
    source: &ContainerInspection,
    options: &LifecycleOptions,
    temp_name: &str,
) -> CreateContainerRequest {
    CreateContainerRequest {
        image: options.image_reference.clone(),
        name: temp_name.into(),
        config: source.config.clone(),
        host_config: source.host_config.clone(),
        inspected_mounts: source.mounts.clone(),
        networks: source.networks.clone(),
        source_has_shell_config: source
            .config
            .get("Shell")
            .is_some_and(|value| !value.is_null()),
    }
}

fn failed_precondition(
    base_name: &str,
    old_container_id: &str,
    protected_image_id: Option<&String>,
    failure: &str,
) -> LifecycleOutcome {
    LifecycleOutcome {
        status: OutcomeStatus::RolledBack,
        base_name: base_name.into(),
        old_container_id: old_container_id.into(),
        new_container_id: None,
        failure_point: Some(FailurePoint::Preflight),
        failure: Some(failure.into()),
        warnings: Vec::new(),
        hooks: Vec::new(),
        protected_image_ids: protected_image_id.into_iter().cloned().collect(),
        releasable_old_image_ids: Vec::new(),
        upgrade_effects: Vec::new(),
        rollback: None,
    }
}

#[allow(clippy::too_many_arguments)]
fn failed_before_mutation(
    base_name: String,
    old_container_id: String,
    point: FailurePoint,
    failure: String,
    warnings: Vec<String>,
    hooks: Vec<HookObservation>,
    source: &ContainerInspection,
    mut upgrade_effects: Vec<UpgradeEffect>,
) -> LifecycleOutcome {
    for effect in &mut upgrade_effects {
        effect.status = UpgradeStatus::Failed;
    }
    LifecycleOutcome {
        status: OutcomeStatus::RolledBack,
        base_name,
        old_container_id,
        new_container_id: None,
        failure_point: Some(point),
        failure: Some(failure),
        warnings,
        hooks,
        protected_image_ids: source.image_id.iter().cloned().collect(),
        releasable_old_image_ids: Vec::new(),
        upgrade_effects,
        rollback: Some(RollbackOutcome {
            success: true,
            ..RollbackOutcome::default()
        }),
    }
}

fn preflight_mounts(
    path_exists: impl Fn(&str) -> bool,
    mounts: &[Mount],
    base_name: &str,
) -> Vec<String> {
    let mut warnings = Vec::new();
    for mount in mounts {
        if mount.mount_type == "bind" {
            if let Some(source) = mount.source.as_deref() {
                if !source.is_empty() && !path_exists(source) {
                    warnings.push(format!(
                        "bind source {source} is not visible while preflighting {base_name}"
                    ));
                }
            }
        } else if mount.mount_type == "volume" {
            if let Some(driver) = mount.driver.as_deref() {
                if driver != "local" {
                    warnings.push(format!(
                        "volume {} uses non-local driver {driver} for {base_name}",
                        mount.name.as_deref().unwrap_or("unknown")
                    ));
                }
            }
        }
    }
    warnings
}

fn duration_seconds(duration: Duration) -> u64 {
    duration.as_secs()
}

enum HookFailure {
    Warning(String),
    Fatal(String),
}

async fn run_hook(
    engine: &dyn Engine,
    container: &str,
    hook: &Hook,
) -> Result<HookObservation, HookFailure> {
    let exec = engine
        .exec_create(container, &hook.shell_command())
        .await
        .map_err(|error| hook_failure(hook.kind, "exec_create", &error))?;
    engine
        .exec_start(&exec, HookStartRequest::python_shape(hook.timeout))
        .await
        .map_err(|error| hook_failure(hook.kind, "exec_start", &error))?;
    let inspection = engine
        .inspect_exec(&exec)
        .await
        .map_err(|error| hook_failure(hook.kind, "exec_inspect", &error))?;
    match inspection.exit_code {
        Some(0) => Ok(HookObservation::Completed {
            hook: hook.kind,
            exit_code: 0,
        }),
        Some(75) => Ok(HookObservation::AcceptedTempfail {
            hook: hook.kind,
            exit_code: 75,
        }),
        Some(code) => Ok(HookObservation::Warning {
            hook: hook.kind,
            message: format!("{:?} hook failed with exit code {code}", hook.kind),
        }),
        None => Ok(HookObservation::Warning {
            hook: hook.kind,
            message: "exec_inspect returned no exit code".into(),
        }),
    }
}

fn hook_failure(kind: HookKind, stage: &str, error: &EngineError) -> HookFailure {
    let message = format!("{kind:?} hook {stage} failed: {error}");
    if error.kind == EngineErrorKind::AdapterIncompatible {
        HookFailure::Fatal(message)
    } else {
        HookFailure::Warning(message)
    }
}
