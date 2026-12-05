use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use guerite_docker::{Client, MutationEngine, RawRequest};
use guerite_docker_lifecycle::{
    CreateMaterializer, DockerLifecycleAdapter, Engine as LifecycleEngine,
};
use guerite_lifecycle::{
    Clock, HealthWaiter, Hook, HookKind, Lifecycle, LifecycleOptions, OutcomeStatus,
    PollingHealthWaiter, StateUpgradeJournalFactory, TokioClock, UpgradeStatus,
};
use guerite_native::Settings;
use guerite_production::{LifecycleInvocation, LifecycleService};
use guerite_recovery_effects::{
    EngineFailure, EngineFailureKind, PruneOptions, RecoveryOptions, run_prune,
};
use guerite_scan::{
    ActionKind, ActionOutcome, EngineError, HookRequest, PruneReport, PruneRequest,
};
use guerite_state::{MonitorState, StateStore};
use serde_json::Value;

use crate::create::DockerCreateMaterializer;
use crate::guard::{DetachedExecEngine, HookUncertainty, UncertainIdentity};
use crate::recovery::{self, Operation};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DetachedHookStage {
    Validate,
    Create,
    Start,
    Inspect,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DetachedHookOutcome {
    Completed,
    AcceptedTempFail,
    Warning {
        message: String,
    },
    Uncertain {
        stage: DetachedHookStage,
        message: String,
        exec_id: Option<String>,
    },
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum EffectsError {
    #[error("effects settings: {0}")]
    Settings(String),
    #[error("Docker effects: {0}")]
    Docker(String),
    #[error("state effects: {0}")]
    State(String),
}

#[derive(Clone, Copy, Debug)]
pub struct EffectsServiceOptions {
    pub default_request_timeout: Duration,
    pub recovery_notify: bool,
    pub prune_notify: bool,
}

impl Default for EffectsServiceOptions {
    fn default() -> Self {
        Self {
            default_request_timeout: Duration::from_secs(120),
            recovery_notify: true,
            prune_notify: true,
        }
    }
}

#[derive(Clone)]
pub struct EffectsService {
    settings: Settings,
    transport: Arc<dyn MutationEngine>,
    engine: Arc<dyn LifecycleEngine>,
    clock: Arc<dyn Clock>,
    health: Arc<dyn HealthWaiter>,
    materializer: Arc<dyn CreateMaterializer>,
    store: StateStore,
    options: EffectsServiceOptions,
    uncertain_hooks: HookUncertainty,
}

impl fmt::Debug for EffectsService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EffectsService")
            .field("state_paths", self.store.paths())
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl EffectsService {
    /// Stable assembly constructor. It uses one `Client` connection for lifecycle,
    /// recovery and prune operations and binds durable upgrade writes to the
    /// caller's operation state rather than loading a second state copy.
    pub fn new(
        client: Client,
        settings: Settings,
        store: StateStore,
    ) -> Result<Self, EffectsError> {
        let api_version = client.api_version().to_string();
        Self::from_transport(Arc::new(client), api_version, settings, store)
    }

    /// Alternate/private transport constructor. It follows the exact same
    /// production adapter path and is useful for deterministic transcript tests.
    pub fn from_transport(
        transport: Arc<dyn MutationEngine>,
        api_version: impl Into<String>,
        settings: Settings,
        store: StateStore,
    ) -> Result<Self, EffectsError> {
        let materializer: Arc<dyn CreateMaterializer> =
            Arc::new(DockerCreateMaterializer::new(api_version));
        let raw_engine: Arc<dyn LifecycleEngine> = Arc::new(
            DockerLifecycleAdapter::new(transport.clone())
                .with_create_materializer(materializer.clone()),
        );
        let clock: Arc<dyn Clock> = Arc::new(TokioClock);
        let uncertain_hooks = HookUncertainty::default();
        let engine: Arc<dyn LifecycleEngine> = Arc::new(DetachedExecEngine::new(
            raw_engine,
            transport.clone(),
            clock.clone(),
            uncertain_hooks.clone(),
        ));
        Ok(Self {
            settings,
            transport,
            engine,
            clock,
            health: Arc::new(PollingHealthWaiter::new()),
            materializer,
            store,
            options: EffectsServiceOptions::default(),
            uncertain_hooks,
        })
    }

    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self.rebuild_engine();
        self
    }

    #[must_use]
    pub fn with_health_waiter(mut self, health: Arc<dyn HealthWaiter>) -> Self {
        self.health = health;
        self
    }

    #[must_use]
    pub fn with_create_materializer(mut self, materializer: Arc<dyn CreateMaterializer>) -> Self {
        self.materializer = materializer;
        self.rebuild_engine();
        self
    }

    #[must_use]
    pub fn with_options(mut self, options: EffectsServiceOptions) -> Self {
        self.options = options;
        self.rebuild_engine();
        self
    }

    #[allow(clippy::too_many_lines)]
    pub async fn run_detached_hook(&self, request: HookRequest) -> DetachedHookOutcome {
        if request.command.is_empty() {
            return DetachedHookOutcome::Uncertain {
                stage: DetachedHookStage::Validate,
                message: "empty hook command".into(),
                exec_id: None,
            };
        }
        if request.container.view.id.is_empty() {
            return DetachedHookOutcome::Uncertain {
                stage: DetachedHookStage::Validate,
                message: "container ID is missing".into(),
                exec_id: None,
            };
        }
        if request.timeout_seconds == 0 {
            return DetachedHookOutcome::Uncertain {
                stage: DetachedHookStage::Validate,
                message: "hook timeout must be non-zero".into(),
                exec_id: None,
            };
        }

        let container = &request.container.view.id;
        let create = RawRequest::post(
            format!("/containers/{}/exec", escape_segment(container)),
            serde_json::json!({
                "Container": container,
                "User": "",
                "Privileged": false,
                "Tty": false,
                "AttachStdin": false,
                "AttachStdout": false,
                "AttachStderr": false,
                "Cmd": ["sh", "-c", request.command],
                "Env": null,
            }),
        )
        .with_timeout(Duration::from_secs(request.timeout_seconds));
        let create_response = match self.transport.request_raw(create).await {
            Ok(response) => response,
            Err(error) => {
                return DetachedHookOutcome::Uncertain {
                    stage: DetachedHookStage::Create,
                    message: redact_hook_error(&error.to_string()),
                    exec_id: None,
                };
            }
        };
        let Some(exec_id) = create_response.body.get("Id").and_then(Value::as_str) else {
            return DetachedHookOutcome::Uncertain {
                stage: DetachedHookStage::Create,
                message: "exec_create returned no ID".into(),
                exec_id: None,
            };
        };
        let start = RawRequest::post(
            format!("/exec/{}/start", escape_segment(exec_id)),
            serde_json::json!({"Detach": true, "Tty": false}),
        )
        .with_timeout(Duration::from_secs(request.timeout_seconds));
        match self.transport.request_raw(start).await {
            Ok(response) if response.status < 400 => {}
            Ok(response) => {
                return DetachedHookOutcome::Warning {
                    message: format!(
                        "detached exec start rejected with status {}",
                        response.status
                    ),
                };
            }
            Err(error)
                if matches!(
                    error.kind(),
                    guerite_docker::ErrorKind::Timeout | guerite_docker::ErrorKind::Transport
                ) =>
            {
                return DetachedHookOutcome::Uncertain {
                    stage: DetachedHookStage::Start,
                    message: "detached exec start outcome timed out".into(),
                    exec_id: Some(exec_id.to_owned()),
                };
            }
            Err(error) => {
                return DetachedHookOutcome::Warning {
                    message: format!(
                        "detached exec start rejected: {}",
                        redact_hook_error(&error.to_string())
                    ),
                };
            }
        }

        let interval = Duration::from_millis(100);
        let started = self.clock.now();
        let deadline = started + Duration::from_secs(request.timeout_seconds);
        loop {
            let inspect = RawRequest::get(format!("/exec/{}/json", escape_segment(exec_id)))
                .with_timeout(interval);
            match self.transport.request_raw(inspect).await {
                Ok(response) => {
                    let running = response.body.get("Running").and_then(Value::as_bool);
                    let exit_code = response.body.get("ExitCode").and_then(Value::as_i64);
                    if running == Some(false)
                        && let Some(exit_code) = exit_code
                    {
                        return match exit_code {
                            0 => DetachedHookOutcome::Completed,
                            75 => DetachedHookOutcome::AcceptedTempFail,
                            code => DetachedHookOutcome::Warning {
                                message: format!("hook exited {code}"),
                            },
                        };
                    }
                }
                Err(error) => {
                    return DetachedHookOutcome::Uncertain {
                        stage: DetachedHookStage::Inspect,
                        message: redact_hook_error(&error.to_string()),
                        exec_id: Some(exec_id.to_owned()),
                    };
                }
            }
            let now = self.clock.now();
            if now >= deadline {
                return DetachedHookOutcome::Uncertain {
                    stage: DetachedHookStage::Inspect,
                    message: "detached exec remained running past hook timeout".into(),
                    exec_id: Some(exec_id.to_owned()),
                };
            }
            let Some(remaining) = deadline.checked_sub(now) else {
                return DetachedHookOutcome::Uncertain {
                    stage: DetachedHookStage::Inspect,
                    message: "detached exec remained running past hook timeout".into(),
                    exec_id: Some(exec_id.to_owned()),
                };
            };
            self.clock.sleep(interval.min(remaining)).await;
        }
    }

    async fn resolve_uncertain_hook(&self, container_id: &str) -> Result<(), EngineError> {
        let Some(identity) = self
            .uncertain_hooks
            .poisoned_exec(container_id)
            .map_err(lifecycle_engine_error)?
        else {
            return Ok(());
        };
        let UncertainIdentity::Exec(exec_id) = identity else {
            return Err(EngineError::fatal(format!(
                "container {container_id} has unresolved hook with unknown exec identity"
            )));
        };
        let response = self
            .transport
            .request_raw(
                RawRequest::get(format!("/exec/{}/json", escape_segment(&exec_id)))
                    .with_timeout(Duration::from_secs(2)),
            )
            .await;
        let exec_missing = match &response {
            Ok(response) if response.status == 404 => true,
            Err(error) if error.kind() == guerite_docker::ErrorKind::NotFound => true,
            Ok(_) | Err(_) => false,
        };
        if exec_missing {
            let container = self
                .transport
                .request_raw(RawRequest::get(format!(
                    "/containers/{}/json",
                    escape_segment(container_id)
                )))
                .await;
            let resolved = match container {
                Err(error) if error.kind() == guerite_docker::ErrorKind::NotFound => true,
                Ok(response) if response.status == 404 => true,
                Ok(response) => {
                    response
                        .body
                        .get("State")
                        .and_then(|state| state.get("Running"))
                        .and_then(Value::as_bool)
                        == Some(false)
                }
                Err(_) => false,
            };
            if resolved {
                self.uncertain_hooks
                    .clear_for_exec(container_id, &exec_id)
                    .map_err(lifecycle_engine_error)?;
                return Ok(());
            }
        }
        let response = response.map_err(docker_engine_error)?;
        let running = response.body.get("Running").and_then(Value::as_bool);
        let exit_code = response.body.get("ExitCode").and_then(Value::as_i64);
        if running == Some(false) && exit_code.is_some() {
            self.uncertain_hooks
                .clear_for_exec(container_id, &exec_id)
                .map_err(lifecycle_engine_error)?;
            return Ok(());
        }
        Err(EngineError::fatal(format!(
            "container {container_id} hook exec {exec_id} is still unresolved"
        )))
    }

    fn rebuild_engine(&mut self) {
        let raw: Arc<dyn LifecycleEngine> = Arc::new(
            DockerLifecycleAdapter::new(self.transport.clone())
                .with_create_materializer(self.materializer.clone())
                .with_default_request_timeout(self.options.default_request_timeout),
        );
        self.engine = Arc::new(DetachedExecEngine::new(
            raw,
            self.transport.clone(),
            self.clock.clone(),
            self.uncertain_hooks.clone(),
        ));
    }

    async fn all_containers(&self) -> Result<Vec<Value>, EngineError> {
        let response = self
            .transport
            .request_raw(RawRequest::get("/containers/json").with_query("all", "true"))
            .await
            .map_err(docker_engine_error)?;
        response
            .body
            .as_array()
            .cloned()
            .ok_or_else(|| EngineError::fatal("Docker /containers/json did not return an array"))
    }

    async fn verified_old_image_display(&self, image_id: Option<&str>) -> String {
        let Some(image_id) = image_id.filter(|value| !value.is_empty()) else {
            return "unknown".into();
        };
        let sdk_short = image_id
            .split_once(':')
            .map_or(image_id, |(_, suffix)| suffix);
        let response = self
            .transport
            .request_raw(RawRequest::get(format!(
                "/images/{}/json",
                escape_segment(sdk_short)
            )))
            .await;
        response
            .ok()
            .and_then(|response| {
                response
                    .body
                    .get("Id")
                    .and_then(Value::as_str)
                    .map(short_image_id)
            })
            .unwrap_or_else(|| "unknown".into())
    }

    async fn inspect_value(&self, id: &str) -> Result<Value, EngineFailure> {
        let response = self
            .transport
            .request_raw(RawRequest::get(format!(
                "/containers/{}/json",
                escape_segment(id)
            )))
            .await
            .map_err(|error| recovery_failure("inspect", &error.to_string(), error.kind()))?;
        if response.status != 200 {
            let kind = if response.status == 404 {
                EngineFailureKind::NotFound
            } else {
                EngineFailureKind::Api
            };
            return Err(EngineFailure::new(
                kind,
                "inspect",
                format!("unexpected response status {}", response.status),
            ));
        }
        if id.is_empty() || response.body.get("Id").and_then(Value::as_str) != Some(id) {
            return Err(EngineFailure::new(
                EngineFailureKind::Api,
                "inspect",
                "response identity does not match the requested ID",
            ));
        }
        Ok(response.body)
    }

    async fn recovery_snapshot(
        &self,
        state: &MonitorState,
    ) -> Result<
        (
            BTreeMap<String, guerite_recovery_effects::ContainerValue>,
            RecoverySnapshot,
        ),
        EngineError,
    > {
        let summaries = self.all_containers().await?;
        let mut known = BTreeMap::new();
        let mut ids = BTreeMap::new();
        for summary in summaries {
            let container = crate::recovery::container_from_summary(&summary)?;
            let inspected = self.inspect_value(&container.id).await.map_err(|error| {
                EngineError::recoverable(format!(
                    "recovery inspect {} failed: {}",
                    container.id, error.message
                ))
            })?;
            let enriched = crate::recovery::container_from_inspect(&inspected, container)?;
            known.insert(enriched.name.clone(), enriched.clone());
            ids.insert(enriched.id.clone(), enriched);
        }
        for id in state.upgrades.keys() {
            if ids.contains_key(id) {
                continue;
            }
            match self.inspect_value(id).await {
                Ok(value) => {
                    let container = crate::recovery::container_from_inspect_only(&value)?;
                    ids.insert(id.clone(), container);
                }
                Err(error) if error.kind == EngineFailureKind::NotFound => {}
                Err(error) => {
                    return Err(EngineError::recoverable(format!(
                        "recovery upgrade inspect failed: {}",
                        error.message
                    )));
                }
            }
        }
        Ok((known, RecoverySnapshot { containers: ids }))
    }

    /// Prune seam ready for a later `ScanEngine::prune` adapter. It does not
    /// touch production or scan siblings.
    pub async fn prune(
        &self,
        request: PruneRequest,
        state: &mut MonitorState,
    ) -> Result<PruneReport, EngineError> {
        let unresolved = state
            .upgrades
            .values()
            .filter(|upgrade| upgrade.status != "completed");
        if unresolved.clone().next().is_some() {
            let protected: std::collections::BTreeSet<_> = unresolved
                .flat_map(|upgrade| {
                    [
                        upgrade.original_image_id.as_deref(),
                        upgrade.target_image_id.as_deref(),
                    ]
                })
                .flatten()
                .filter(|id| !id.is_empty())
                .collect();
            let message = if protected.is_empty() {
                "Skipping prune while unresolved upgrade state has no proven image identity"
                    .to_owned()
            } else {
                format!(
                    "Skipping prune while upgrade state protects images: {}",
                    protected.into_iter().collect::<Vec<_>>().join(", ")
                )
            };
            return Ok(PruneReport {
                messages: vec![message],
            });
        }
        let now = self.clock.wall_now();
        let snapshot = self.all_containers().await?;
        let mut values = Vec::new();
        for summary in snapshot {
            let id = required_string(&summary, "Id")?;
            let inspection = self.inspect_value(&id).await.map_err(|error| {
                EngineError::recoverable(format!("prune inspect failed: {}", error.message))
            })?;
            values.push(crate::recovery::container_from_inspect(
                &inspection,
                crate::recovery::container_from_summary(&summary)?,
            )?);
        }
        let mut engine = recovery::RecordingEngine::from_containers(values);
        let options = PruneOptions {
            rollback_grace_seconds: self.settings.rollback_grace_seconds,
            timeout_seconds: self
                .settings
                .prune_timeout_seconds
                .and_then(|value| u64::try_from(value).ok()),
            existing_timeout_seconds: None,
            notify: request.notify && self.options.prune_notify,
        };
        let result = run_prune(&mut engine, &options, now);
        if let Err(message) = self.preflight_prune_operations(engine.operations()).await {
            return Ok(PruneReport {
                messages: vec![format!(
                    "Skipping prune; protecting uncertain rollback candidates: {message}"
                )],
            });
        }
        if let Err(error) = self.apply_planned_operations(engine.operations()).await {
            if error.recoverable {
                return Ok(PruneReport {
                    messages: vec![format!(
                        "Skipping prune; protecting uncertain rollback candidates: {}",
                        error.message
                    )],
                });
            }
            return Err(error);
        }
        Ok(PruneReport {
            messages: result.events,
        })
    }

    #[allow(clippy::too_many_lines)]
    pub async fn action_parts(
        &self,
        invocation: LifecycleInvocation,
        state: &mut MonitorState,
    ) -> Result<ActionOutcome, EngineError> {
        let LifecycleInvocation {
            request,
            inspection,
        } = invocation;
        let base_name = inspection.base_name();
        if let Some(exec_id) = self
            .uncertain_hooks
            .poisoned_exec(&request.container.view.id)
            .map_err(lifecycle_engine_error)?
        {
            return Err(EngineError::fatal(format!(
                "container {} has uncertain hook exec {:?} still capable of running",
                request.container.view.id, exec_id
            )));
        }
        if request.kind == ActionKind::Restart {
            if let Err(error) = self
                .engine
                .restart_container(&request.container.view.id)
                .await
            {
                tracing::warn!(container = %base_name, kind = ?error.kind, "Docker restart failed");
                return Err(lifecycle_engine_error(error));
            }
            state.clear_restart_state(&request.container.view.id, &base_name);
            return Ok(ActionOutcome::success());
        }

        let notify = request.notify;
        let hook_commands = [
            request.pre_update_hook.clone(),
            request.post_update_hook.clone(),
        ];
        let old_image_display = if notify {
            self.verified_old_image_display(inspection.image_id.as_deref())
                .await
        } else {
            "unknown".to_owned()
        };
        let options = LifecycleOptions {
            image_reference: request.image_ref,
            target_image_id: request.target_image_id.clone(),
            is_upgrade: request.kind == ActionKind::Update,
            stop_timeout: self
                .settings
                .stop_timeout_seconds
                .and_then(|value| u64::try_from(value).ok())
                .map(Duration::from_secs),
            health_timeout: Duration::from_secs(
                u64::try_from(self.settings.health_check_timeout_seconds).unwrap_or(120),
            ),
            pre_check: None,
            pre_update: request.pre_update_hook.map(|command| Hook {
                kind: HookKind::PreUpdate,
                command,
                timeout: Duration::from_secs(request.pre_update_timeout),
            }),
            post_update: request.post_update_hook.map(|command| Hook {
                kind: HookKind::PostUpdate,
                command,
                timeout: Duration::from_secs(request.post_update_timeout),
            }),
            post_check: None,
        };

        let lifecycle = Lifecycle::new(
            self.engine.as_ref(),
            self.clock.as_ref(),
            self.health.as_ref(),
        );
        let outcome = if options.is_upgrade {
            let journal_state = Arc::new(Mutex::new(state.clone()));
            let journal =
                StateUpgradeJournalFactory::new(journal_state.clone(), self.store.clone());
            let outcome = {
                let lifecycle = lifecycle.with_journal_factory(&journal);
                lifecycle.recreate(inspection, options).await
            };
            drop(journal);
            apply_terminal_upgrade_effects(state, &outcome);
            let snapshot = journal_state
                .lock()
                .map_err(|_| EngineError::fatal("upgrade journal state mutex poisoned"))?;
            if let Some(effect) = outcome.upgrade_effects.last()
                && let Some(persisted) = snapshot.upgrades.get(&effect.container_id)
            {
                state
                    .upgrades
                    .insert(effect.container_id.clone(), persisted.clone());
            }
            drop(snapshot);
            outcome
        } else {
            lifecycle.recreate(inspection, options).await
        };

        if outcome.status == OutcomeStatus::Succeeded {
            if let Some(new_id) = &outcome.new_container_id {
                state.guerite_created.insert(new_id.clone());
            }
            state.clear_restart_state(&request.container.view.id, &base_name);
        } else {
            tracing::warn!(container = %base_name, point = ?outcome.failure_point, status = ?outcome.status, "container replacement failed");
        }
        Ok(ActionOutcome {
            succeeded: outcome.status == OutcomeStatus::Succeeded,
            event_log: lifecycle_messages(
                outcome,
                &base_name,
                &old_image_display,
                notify,
                &hook_commands,
            ),
        })
    }

    async fn preflight_prune_operations(&self, operations: &[Operation]) -> Result<(), String> {
        for operation in operations {
            let Operation::PruneRemove {
                id,
                expected_name,
                expected_image_id,
                canonical_id,
                ..
            } = operation
            else {
                continue;
            };
            self.verify_prune_removal(
                id,
                expected_name,
                expected_image_id.as_deref(),
                canonical_id,
            )
            .await
            .map_err(|error| error.message)?;
        }
        Ok(())
    }

    async fn verify_prune_removal(
        &self,
        id: &str,
        expected_name: &str,
        expected_image_id: Option<&str>,
        canonical_id: &str,
    ) -> Result<(), EngineError> {
        let inspection = self
            .inspect_value(id)
            .await
            .map_err(|error| EngineError::recoverable(error.message))?;
        validate_prune_identity(&inspection, id, expected_name, expected_image_id)?;

        // The list can outlive the canonical container. Check the same ID
        // under the canonical name before allowing removal of its rollback.
        let base = guerite_state::strip_guerite_suffix(expected_name);
        let canonical = self.inspect_value(canonical_id).await.map_err(|_| {
            EngineError::recoverable(format!(
                "canonical counterpart for {id} could not be inspected"
            ))
        })?;
        let name = canonical
            .get("Name")
            .and_then(Value::as_str)
            .map(|name| name.trim_start_matches('/'));
        if name != Some(base.as_str()) {
            return Err(EngineError::recoverable(format!(
                "canonical counterpart for {id} no longer has name {base}"
            )));
        }
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    async fn proven_replacement_cleanup(
        &self,
        state: &mut MonitorState,
    ) -> Result<Vec<String>, EngineError> {
        let now = self.clock.wall_now();
        let stalled: Vec<String> = state
            .stalled_upgrades(now, self.settings.upgrade_stall_timeout_seconds)
            .into_iter()
            .map(|item| item.container_id)
            .collect();
        let mut completed = Vec::new();
        for container_id in stalled {
            let Some(upgrade) = state.upgrades.get(&container_id).cloned() else {
                continue;
            };
            if upgrade.status != "in-progress" {
                continue;
            }
            let Some(replacement_id) = upgrade.replacement_id.as_deref() else {
                continue;
            };
            let Some(old_temp_name) = upgrade.old_temp_name.as_deref() else {
                continue;
            };
            let Some(replacement_temp_name) = upgrade.replacement_temp_name.as_deref() else {
                continue;
            };
            let Some(base_name) = upgrade.base_name.as_deref() else {
                continue;
            };
            let Some(original_image_id) = upgrade.original_image_id.as_deref() else {
                continue;
            };
            let Some(target_image_id) = upgrade.target_image_id.as_deref() else {
                continue;
            };
            if replacement_id == container_id {
                continue;
            }

            let Ok(old_initial) = self.inspect_value(&container_id).await else {
                continue;
            };
            let Ok(replacement_initial) = self.inspect_value(replacement_id).await else {
                continue;
            };
            let old_name = old_initial
                .get("Name")
                .and_then(Value::as_str)
                .map(|name| name.trim_start_matches('/'));
            if old_initial.get("Id").and_then(Value::as_str) != Some(container_id.as_str())
                || old_initial.get("Image").and_then(Value::as_str) != Some(original_image_id)
                || (old_name != Some(old_temp_name) && old_name != Some(base_name))
            {
                continue;
            }
            if !replacement_stopped_exact(
                &replacement_initial,
                replacement_id,
                replacement_temp_name,
                target_image_id,
            ) {
                continue;
            }

            if old_name == Some(old_temp_name) {
                if self
                    .engine
                    .rename_container(&container_id, base_name)
                    .await
                    .is_err()
                {
                    continue;
                }
                // The rename was a separate Engine operation. The replacement
                // may have started while it was in flight; hold before Start
                // so the two containers cannot be started on shared data by us.
                let Ok(replacement_before_start) = self.inspect_value(replacement_id).await else {
                    continue;
                };
                if !replacement_stopped_exact(
                    &replacement_before_start,
                    replacement_id,
                    replacement_temp_name,
                    target_image_id,
                ) {
                    continue;
                }
            }
            if self.engine.start_container(&container_id).await.is_err() {
                continue;
            }
            let Ok(old_proven) = self.inspect_value(&container_id).await else {
                continue;
            };
            if !old_healthy_canonical(&old_proven, &container_id, base_name, original_image_id) {
                continue;
            }
            let Ok(replacement_final) = self.inspect_value(replacement_id).await else {
                continue;
            };
            if !replacement_stopped_exact(
                &replacement_final,
                replacement_id,
                replacement_temp_name,
                target_image_id,
            ) {
                continue;
            }
            if self
                .engine
                .remove_container(replacement_id, false)
                .await
                .is_err()
            {
                continue;
            }
            state.upgrades.remove(&container_id);
            state.clear_restart_state(&container_id, base_name);
            self.store
                .save_upgrades(state)
                .map_err(|error| EngineError::fatal(format!("proven cleanup save: {error}")))?;
            if self.options.recovery_notify {
                completed.push(format!(
                    "Removed stopped replacement {replacement_id} after restoring {base_name}"
                ));
            }
        }
        Ok(completed)
    }

    async fn apply_recovery_operations(
        &self,
        operations: &[Operation],
        state: &mut MonitorState,
        planned: &MonitorState,
    ) -> Result<(), EngineError> {
        validate_plan(operations)?;
        if operations
            .iter()
            .any(|operation| matches!(operation, Operation::RecoveryRemove { .. }))
        {
            return Err(EngineError::fatal(
                "destructive recovery remove is blocked pending recovery-effects audit",
            ));
        }
        let mut active_rename: Option<&Operation> = None;
        for operation in operations {
            match operation {
                Operation::Rename { id, name, .. } => {
                    self.engine
                        .rename_container(id, name)
                        .await
                        .map_err(lifecycle_engine_error)?;
                    active_rename = Some(operation);
                }
                Operation::Start(id) => {
                    if let Err(error) = self.engine.start_container(id).await {
                        if let Some(Operation::Rename {
                            id: renamed,
                            previous,
                            ..
                        }) = active_rename
                            && renamed == id
                        {
                            let _ = self.engine.rename_container(renamed, previous).await;
                        }
                        if let Some(upgrade) = state.upgrades.get_mut(id) {
                            upgrade.status = "failed".into();
                        }
                        return Err(lifecycle_engine_error(error));
                    }
                    if let Some(Operation::Rename { name, .. }) = active_rename {
                        commit_recovery_identity(state, planned, id, name);
                    }
                    active_rename = None;
                }
                Operation::RecoveryRemove { .. } => unreachable!("validated before apply"),
                Operation::PruneRemove { .. } | Operation::Prune { .. } => {
                    return Err(EngineError::fatal(
                        "prune operation appeared in recovery plan",
                    ));
                }
            }
        }
        Ok(())
    }

    async fn apply_planned_operations(&self, operations: &[Operation]) -> Result<(), EngineError> {
        validate_plan(operations)?;
        if operations
            .iter()
            .any(|operation| matches!(operation, Operation::RecoveryRemove { .. }))
        {
            return Err(EngineError::fatal(
                "destructive recovery remove is blocked pending recovery-effects audit",
            ));
        }
        let mut active_rename: Option<&Operation> = None;
        for operation in operations {
            match operation {
                Operation::Rename { id, name, .. } => {
                    self.engine
                        .rename_container(id, name)
                        .await
                        .map_err(lifecycle_engine_error)?;
                    active_rename = Some(operation);
                }
                Operation::Start(id) => {
                    if let Err(error) = self.engine.start_container(id).await {
                        if let Some(Operation::Rename {
                            id: renamed,
                            previous,
                            ..
                        }) = active_rename
                            && renamed == id
                        {
                            let _ = self.engine.rename_container(renamed, previous).await;
                        }
                        return Err(lifecycle_engine_error(error));
                    }
                    active_rename = None;
                }
                Operation::RecoveryRemove { .. } => unreachable!("validated before apply"),
                Operation::PruneRemove {
                    id,
                    expected_name,
                    expected_image_id,
                    canonical_id,
                    force,
                } => {
                    self.verify_prune_removal(
                        id,
                        expected_name,
                        expected_image_id.as_deref(),
                        canonical_id,
                    )
                    .await?;
                    self.engine
                        .remove_container(id, false)
                        .await
                        .map_err(lifecycle_engine_error)?;
                    debug_assert!(!force);
                }
                Operation::Prune { timeout } => {
                    self.transport
                        .prune_images(
                            serde_json::json!({"dangling": ["false"]}),
                            Some(Duration::from_secs(*timeout)),
                        )
                        .await
                        .map_err(docker_engine_error)?;
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
impl LifecycleService for EffectsService {
    async fn start_expected_container(
        &self,
        container_id: &str,
        timeout: std::time::Duration,
    ) -> Result<(), EngineError> {
        tokio::time::timeout(timeout, self.engine.start_container(container_id))
            .await
            .map_err(|_| EngineError::recoverable("expected-container start timed out"))?
            .map_err(lifecycle_engine_error)
    }

    async fn prune(
        &self,
        request: PruneRequest,
        state: &mut MonitorState,
    ) -> Result<PruneReport, EngineError> {
        self.prune(request, state).await
    }

    async fn action(
        &self,
        invocation: LifecycleInvocation,
        state: &mut MonitorState,
    ) -> Result<ActionOutcome, EngineError> {
        self.action_parts(invocation, state).await
    }

    async fn run_hook(&self, request: HookRequest) -> Result<(), EngineError> {
        let container_id = request.container.view.id.clone();
        self.resolve_uncertain_hook(&container_id).await?;
        match self.run_detached_hook(request).await {
            DetachedHookOutcome::Completed | DetachedHookOutcome::AcceptedTempFail => {
                if let Some(UncertainIdentity::Exec(exec_id)) = self
                    .uncertain_hooks
                    .poisoned_exec(&container_id)
                    .map_err(lifecycle_engine_error)?
                {
                    self.uncertain_hooks
                        .clear_for_exec(&container_id, &exec_id)
                        .map_err(lifecycle_engine_error)?;
                }
                Ok(())
            }
            DetachedHookOutcome::Warning { message } => {
                if let Some(UncertainIdentity::Exec(exec_id)) = self
                    .uncertain_hooks
                    .poisoned_exec(&container_id)
                    .map_err(lifecycle_engine_error)?
                {
                    self.uncertain_hooks
                        .clear_for_exec(&container_id, &exec_id)
                        .map_err(lifecycle_engine_error)?;
                }
                Err(EngineError::recoverable(message))
            }
            DetachedHookOutcome::Uncertain {
                stage,
                message,
                exec_id,
            } => {
                self.uncertain_hooks
                    .record(&container_id, exec_id)
                    .map_err(lifecycle_engine_error)?;
                Err(EngineError::fatal(format!(
                    "detached hook is uncertain at {stage:?}: {message}"
                )))
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn recover(
        &self,
        phase: &str,
        state: &mut MonitorState,
    ) -> Result<Vec<String>, EngineError> {
        if state.upgrades.is_empty() {
            return Ok(Vec::new());
        }
        if self.settings.dry_run {
            if phase == "stalled-upgrades" {
                tracing::info!("Dry-run enabled; leaving upgrade recovery evidence in place");
            }
            return Ok(Vec::new());
        }
        let stalled_without_evidence = state
            .stalled_upgrades(
                self.clock.wall_now(),
                self.settings.upgrade_stall_timeout_seconds,
            )
            .into_iter()
            .filter(|item| {
                state
                    .upgrades
                    .get(&item.container_id)
                    .is_some_and(|upgrade| {
                        upgrade.replacement_id.is_none()
                            || upgrade.old_temp_name.is_none()
                            || upgrade.replacement_temp_name.is_none()
                    })
            })
            .map(|item| item.container_id)
            .collect::<BTreeSet<_>>();
        if !stalled_without_evidence.is_empty()
            && stalled_without_evidence.len() == state.upgrades.len()
        {
            return Ok(notify_unresolved_holds(
                state,
                &stalled_without_evidence,
                self.options.recovery_notify,
            ));
        }
        let mut events = self.proven_replacement_cleanup(state).await?;
        if state.upgrades.is_empty() {
            return Ok(events);
        }
        let held_stalled = state
            .stalled_upgrades(
                self.clock.wall_now(),
                self.settings.upgrade_stall_timeout_seconds,
            )
            .into_iter()
            .map(|item| item.container_id)
            .collect::<BTreeSet<_>>();
        if !held_stalled.is_empty() && held_stalled.len() == state.upgrades.len() {
            events.extend(notify_unresolved_holds(
                state,
                &held_stalled,
                self.options.recovery_notify,
            ));
            return Ok(events);
        }
        let (known, snapshot) = self.recovery_snapshot(state).await?;
        let mut planned_state = state.clone();
        for id in stalled_without_evidence.iter().chain(held_stalled.iter()) {
            planned_state.upgrades.remove(id);
        }
        let mut recovery_engine = recovery::RecordingEngine::from_snapshot(&snapshot);
        let mut saves = recovery::NoopStateEffects;
        let options = RecoveryOptions {
            stall_timeout_seconds: self.settings.upgrade_stall_timeout_seconds,
            notify: self.options.recovery_notify,
        };
        let result = guerite_recovery_effects::recover_upgrade_state(
            &mut planned_state,
            &mut recovery_engine,
            &mut saves,
            &options,
            self.clock.wall_now(),
            &known,
        );
        if recovery_engine
            .operations()
            .iter()
            .any(|operation| matches!(operation, Operation::RecoveryRemove { .. }))
        {
            return Err(EngineError::fatal(
                "destructive recovery remove is blocked; authoritative upgrade/backoff state retained",
            ));
        }
        if let Err(error) = self
            .apply_recovery_operations(recovery_engine.operations(), state, &planned_state)
            .await
        {
            self.store
                .save_upgrades(state)
                .map_err(|save| EngineError::fatal(format!("recovery failure save: {save}")))?;
            return Err(EngineError::recoverable(format!(
                "{phase} recovery effects failed: {}",
                error.message
            )));
        }
        for id in stalled_without_evidence.iter().chain(held_stalled.iter()) {
            if let Some(upgrade) = state.upgrades.get(id).cloned() {
                planned_state.upgrades.insert(id.clone(), upgrade);
            }
        }
        *state = planned_state;
        let all_held = stalled_without_evidence
            .iter()
            .chain(held_stalled.iter())
            .cloned()
            .collect::<BTreeSet<_>>();
        events.extend(notify_unresolved_holds(
            state,
            &all_held,
            self.options.recovery_notify,
        ));
        self.store
            .save_upgrades(state)
            .map_err(|save| EngineError::fatal(format!("recovery state save: {save}")))?;
        events.extend(result.events);
        Ok(events)
    }
}

#[derive(Clone, Debug)]
pub struct RecoverySnapshot {
    pub(crate) containers: BTreeMap<String, guerite_recovery_effects::ContainerValue>,
}

fn notify_unresolved_holds(
    state: &mut MonitorState,
    ids: &BTreeSet<String>,
    notify: bool,
) -> Vec<String> {
    if !notify {
        return Vec::new();
    }
    ids.iter()
        .filter(|id| state.upgrade_notified.insert((*id).clone()))
        .map(|id| {
            format!(
                "Stalled upgrade for {id} lacks a fully proved recoverable replacement; retained for manual intervention"
            )
        })
        .collect()
}

fn redact_hook_error(message: &str) -> String {
    const MAX: usize = 240;
    let sanitized = message.replace(['\n', '\r'], " ");
    if sanitized.chars().count() <= MAX {
        sanitized
    } else {
        format!("{}…", sanitized.chars().take(MAX).collect::<String>())
    }
}

fn commit_recovery_identity(
    state: &mut MonitorState,
    planned: &MonitorState,
    container_id: &str,
    base_name: &str,
) {
    match planned.upgrades.get(container_id) {
        Some(upgrade) => {
            state
                .upgrades
                .insert(container_id.to_owned(), upgrade.clone());
        }
        None => {
            state.upgrades.remove(container_id);
        }
    }
    if planned.upgrade_notified.contains(container_id) {
        state.upgrade_notified.insert(container_id.to_owned());
    } else {
        state.upgrade_notified.remove(container_id);
    }
    for key in [container_id, base_name] {
        match planned.restart_backoff.get(key) {
            Some(value) => {
                state.restart_backoff.insert(key.to_owned(), *value);
            }
            None => {
                state.restart_backoff.remove(key);
            }
        }
        match planned.restart_fail_count.get(key) {
            Some(value) => {
                state.restart_fail_count.insert(key.to_owned(), *value);
            }
            None => {
                state.restart_fail_count.remove(key);
            }
        }
        match planned.restart_fail_action.get(key) {
            Some(value) => {
                state
                    .restart_fail_action
                    .insert(key.to_owned(), value.clone());
            }
            None => {
                state.restart_fail_action.remove(key);
            }
        }
    }
}

fn old_healthy_canonical(
    value: &Value,
    expected_id: &str,
    expected_name: &str,
    expected_image: &str,
) -> bool {
    let Some(state) = value.get("State").and_then(Value::as_object) else {
        return false;
    };
    if value.get("Id").and_then(Value::as_str) != Some(expected_id)
        || value.get("Image").and_then(Value::as_str) != Some(expected_image)
        || value
            .get("Name")
            .and_then(Value::as_str)
            .map(|name| name.trim_start_matches('/'))
            != Some(expected_name)
        || state.get("Running").and_then(Value::as_bool) != Some(true)
        || state
            .get("Status")
            .and_then(Value::as_str)
            .is_none_or(|status| !status.eq_ignore_ascii_case("running"))
        || state.get("Paused").and_then(Value::as_bool) == Some(true)
        || state.get("Restarting").and_then(Value::as_bool) == Some(true)
    {
        return false;
    }
    let Some(config) = value.get("Config").and_then(Value::as_object) else {
        return false;
    };
    let healthcheck_configured = config
        .get("Healthcheck")
        .is_some_and(|healthcheck| !healthcheck.is_null());
    state
        .get("Health")
        .map_or(!healthcheck_configured, |health| {
            health
                .as_object()
                .and_then(|health| health.get("Status"))
                .and_then(Value::as_str)
                .is_some_and(|status| status.eq_ignore_ascii_case("healthy"))
        })
}

fn replacement_stopped_exact(
    value: &Value,
    expected_id: &str,
    expected_name: &str,
    expected_image: &str,
) -> bool {
    let Some(state) = value.get("State").and_then(Value::as_object) else {
        return false;
    };
    value.get("Id").and_then(Value::as_str) == Some(expected_id)
        && value.get("Image").and_then(Value::as_str) == Some(expected_image)
        && value
            .get("Name")
            .and_then(Value::as_str)
            .map(|name| name.trim_start_matches('/'))
            == Some(expected_name)
        && inspection_state_is_stopped(state)
}

fn inspection_state_is_stopped(state: &serde_json::Map<String, Value>) -> bool {
    state.get("Running").and_then(Value::as_bool) == Some(false)
        && matches!(
            state.get("Status").and_then(Value::as_str),
            Some("created" | "exited")
        )
        && ["Paused", "Restarting"].iter().all(|key| {
            state
                .get(*key)
                .is_none_or(|value| value.as_bool() == Some(false))
        })
}

fn validate_plan(operations: &[Operation]) -> Result<(), EngineError> {
    let mut renamed = std::collections::BTreeSet::new();
    let mut pruned = false;
    for operation in operations {
        match operation {
            Operation::Rename { id, .. } => {
                if !renamed.insert(id.clone()) {
                    return Err(EngineError::fatal(format!(
                        "recovery plan renames container {id} more than once"
                    )));
                }
            }
            Operation::Start(id) => {
                if !renamed.remove(id) {
                    return Err(EngineError::fatal(format!(
                        "recovery plan starts {id} without exactly one matching rename"
                    )));
                }
            }
            Operation::RecoveryRemove { id, .. } | Operation::PruneRemove { id, .. } => {
                if renamed.contains(id) {
                    return Err(EngineError::fatal(format!(
                        "recovery plan removes renamed container {id}"
                    )));
                }
            }
            Operation::Prune { .. } if pruned => {
                return Err(EngineError::fatal(
                    "recovery plan contains duplicate image prune",
                ));
            }
            Operation::Prune { .. } => pruned = true,
        }
    }
    if !renamed.is_empty() {
        return Err(EngineError::fatal(
            "recovery plan left one or more renamed containers without a start",
        ));
    }
    Ok(())
}

fn apply_terminal_upgrade_effects(
    state: &mut MonitorState,
    outcome: &guerite_lifecycle::LifecycleOutcome,
) {
    for effect in &outcome.upgrade_effects {
        state.upgrades.insert(
            effect.container_id.clone(),
            guerite_state::UpgradeState {
                original_image_id: effect.original_image_id.clone(),
                target_image_id: effect.target_image_id.clone(),
                started_at: Some(effect.started_at),
                status: match effect.status {
                    UpgradeStatus::InProgress => "in-progress",
                    UpgradeStatus::Completed => "completed",
                    UpgradeStatus::Failed => "failed",
                }
                .to_owned(),
                base_name: Some(effect.base_name.clone()),
                replacement_id: effect.replacement_id.clone(),
                old_temp_name: effect.old_temp_name.clone(),
                replacement_temp_name: effect.replacement_temp_name.clone(),
            },
        );
    }
}

fn validate_prune_identity(
    inspection: &Value,
    expected_id: &str,
    expected_name: &str,
    expected_image_id: Option<&str>,
) -> Result<(), EngineError> {
    let actual_id = inspection.get("Id").and_then(Value::as_str);
    if actual_id != Some(expected_id) {
        return Err(EngineError::recoverable(format!(
            "prune candidate ID changed: expected {expected_id}, got {actual_id:?}"
        )));
    }
    let actual_name = inspection
        .get("Name")
        .and_then(Value::as_str)
        .map(|name| name.trim_start_matches('/'));
    if actual_name != Some(expected_name) {
        return Err(EngineError::recoverable(format!(
            "prune candidate name changed for {expected_id}: expected {expected_name}, got {actual_name:?}"
        )));
    }
    if !inspection
        .get("State")
        .and_then(Value::as_object)
        .is_some_and(inspection_state_is_stopped)
    {
        return Err(EngineError::recoverable(format!(
            "prune candidate {expected_id} is not provably stopped"
        )));
    }
    let actual_image = inspection.get("Image").and_then(Value::as_str);
    if expected_image_id.is_none() || actual_image != expected_image_id {
        return Err(EngineError::recoverable(format!(
            "prune candidate image changed for {expected_id}: expected {expected_image_id:?}, got {actual_image:?}"
        )));
    }
    Ok(())
}

fn lifecycle_messages(
    outcome: guerite_lifecycle::LifecycleOutcome,
    base_name: &str,
    old_image_display: &str,
    notify: bool,
    hook_commands: &[Option<String>; 2],
) -> Vec<String> {
    let mut messages = Vec::new();
    if notify && outcome.new_container_id.is_some() {
        messages.push(format!(
            "Stopping container {base_name} ({old_image_display})"
        ));
    }
    let failure = outcome.failure.as_deref().unwrap_or("recreate failed");
    if notify {
        match outcome.status {
            OutcomeStatus::Succeeded => {}
            OutcomeStatus::RolledBack => {
                let detail = if failure.contains("unhealthy after recreate")
                    || failure.contains("new container unhealthy")
                {
                    "new container never became healthy".into()
                } else {
                    format!("recreate failed: {failure}")
                };
                messages.push(format!("Rolled back {base_name}; {detail}"));
                messages.push(format!("Failed to restart {base_name}: {failure}"));
            }
            OutcomeStatus::RollbackFailed => {
                messages.push(format!(
                    "CRITICAL: Rollback failed for {base_name}; check container state manually"
                ));
                messages.push(format!("Failed to restart {base_name}: {failure}"));
            }
        }
    }
    messages.extend(
        outcome
            .warnings
            .into_iter()
            .map(|message| redact_hook_commands(message, hook_commands)),
    );
    if notify && let Some(rollback) = outcome.rollback {
        messages.extend(
            rollback
                .errors
                .into_iter()
                .map(|message| redact_hook_commands(message, hook_commands)),
        );
    }
    messages
}

fn redact_hook_commands(message: String, commands: &[Option<String>; 2]) -> String {
    commands
        .iter()
        .flatten()
        .filter(|command| !command.is_empty())
        .fold(message, |message, command| {
            message.replace(command, "<redacted hook>")
        })
}

fn short_image_id(image_id: &str) -> String {
    image_id
        .split(':')
        .next_back()
        .unwrap_or(image_id)
        .chars()
        .take(12)
        .collect()
}

#[allow(clippy::needless_pass_by_value)]
fn docker_engine_error(error: guerite_docker::DockerError) -> EngineError {
    let mapped = match error.kind() {
        guerite_docker::ErrorKind::NotFound => EngineFailureKind::NotFound,
        guerite_docker::ErrorKind::Timeout => EngineFailureKind::Timeout,
        guerite_docker::ErrorKind::Transport => EngineFailureKind::Transport,
        _ => EngineFailureKind::Api,
    };
    let mut message = error.to_string();
    if mapped == EngineFailureKind::Timeout || mapped == EngineFailureKind::Transport {
        message.push_str("; operation may be safely retried after inspection");
    }
    EngineError::recoverable(message)
}

#[allow(clippy::needless_pass_by_value)]
fn lifecycle_engine_error(error: guerite_lifecycle::EngineError) -> EngineError {
    match error.kind {
        guerite_lifecycle::EngineErrorKind::NotFound
        | guerite_lifecycle::EngineErrorKind::Timeout
        | guerite_lifecycle::EngineErrorKind::Api => EngineError::recoverable(error.to_string()),
        _ => EngineError::fatal(error.to_string()),
    }
}

fn recovery_failure(
    operation: &'static str,
    message: &str,
    kind: guerite_docker::ErrorKind,
) -> EngineFailure {
    let kind = match kind {
        guerite_docker::ErrorKind::NotFound => EngineFailureKind::NotFound,
        guerite_docker::ErrorKind::Timeout => EngineFailureKind::Timeout,
        guerite_docker::ErrorKind::Transport => EngineFailureKind::Transport,
        _ => EngineFailureKind::Api,
    };
    EngineFailure::new(kind, operation, message)
}

fn required_string(value: &Value, key: &str) -> Result<String, EngineError> {
    value
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| EngineError::fatal(format!("Docker response missing string {key}")))
}

fn escape_segment(value: &str) -> String {
    value
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                char::from(byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect()
}
