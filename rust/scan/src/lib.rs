//! Central, Docker-independent orchestration for one Guerite monitor scan.
//!
//! Discovery, image pulls, lifecycle mutation, hooks, prune, recovery, and
//! notifications cross injected async boundaries. This crate never performs a
//! container swap itself; that responsibility belongs to `guerite-lifecycle`.

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use guerite_native::Settings;
use guerite_native::monitor::{ContainerView, HealthClass, health_class, image_display_name};
use guerite_schedule::{Clock, PruneState, ScheduleEntry};
use guerite_state::{Action, KnownContainer, MonitorState};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScanContainer {
    #[serde(flatten)]
    pub view: ContainerView,
    #[serde(default = "running_true")]
    pub running: bool,
    #[serde(default)]
    pub has_healthcheck: bool,
}

const fn running_true() -> bool {
    true
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ActionKind {
    Update,
    Recreate,
    Restart,
    HealthRestart,
}

impl ActionKind {
    #[must_use]
    pub const fn as_retry_action(self) -> Option<Action> {
        match self {
            Self::Update => Some(Action::Update),
            Self::Recreate => Some(Action::Recreate),
            Self::Restart | Self::HealthRestart => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ActionOutcome {
    pub succeeded: bool,
    #[serde(default)]
    pub event_log: Vec<String>,
}

impl ActionOutcome {
    #[must_use]
    pub const fn success() -> Self {
        Self {
            succeeded: true,
            event_log: Vec::new(),
        }
    }

    #[must_use]
    pub const fn failure() -> Self {
        Self {
            succeeded: false,
            event_log: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ActionRequest {
    pub kind: ActionKind,
    pub notify: bool,
    pub container: ScanContainer,
    pub image_ref: String,
    pub target_image_id: Option<String>,
    pub failure_action: Option<String>,
    pub pre_update_hook: Option<String>,
    pub post_update_hook: Option<String>,
    pub pre_update_timeout: u64,
    pub post_update_timeout: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ImagePull {
    pub id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HookRequest {
    pub container: ScanContainer,
    pub command: String,
    pub timeout_seconds: u64,
    pub name: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Notification {
    pub title: String,
    pub body: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PruneRequest {
    pub notify: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct PruneReport {
    pub messages: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScanMetrics {
    pub scans_total: u64,
    pub scans_skipped: u64,
    pub containers_scanned: u64,
    pub containers_updated: u64,
    pub containers_failed: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TraceEvent {
    Discovery {
        label: String,
        count: usize,
    },
    DiscoveryFailed {
        label: String,
        error: String,
    },
    EffectFailed {
        stage: String,
        recoverable: bool,
    },
    Detection {
        names: Vec<String>,
    },
    Recovery {
        stage: String,
    },
    Skip {
        container: String,
        reason: String,
    },
    Pull {
        container: String,
        image: String,
    },
    Hook {
        name: String,
        container: String,
    },
    Action {
        container: String,
        kind: ActionKind,
    },
    RemoveOldImage {
        container: String,
        old: Option<String>,
        target: String,
    },
    Prune,
    Notify {
        body: String,
    },
    Save,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScanReport {
    #[serde(default)]
    pub trace: Vec<TraceEvent>,
    #[serde(default)]
    pub event_log: Vec<String>,
    #[serde(default)]
    pub metrics: ScanMetrics,
    #[serde(default)]
    pub schedules: Vec<ScheduleEntry>,
}

impl Default for ScanMetrics {
    fn default() -> Self {
        Self {
            scans_total: 1,
            scans_skipped: 0,
            containers_scanned: 0,
            containers_updated: 0,
            containers_failed: 0,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EngineError {
    pub message: String,
    pub recoverable: bool,
}

impl EngineError {
    #[must_use]
    pub fn recoverable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            recoverable: true,
        }
    }

    #[must_use]
    pub fn fatal(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            recoverable: false,
        }
    }
}

/// High-level side effects required by `run_once`. Low-level swap/rollback is
/// deliberately hidden behind `action` and belongs in `guerite-lifecycle`.
#[async_trait]
pub trait ScanEngine: Send + Sync + std::fmt::Debug {
    async fn announce_startup(
        &self,
        _entries: &[ScheduleEntry],
        _now: &Clock,
    ) -> Result<(), EngineError> {
        Ok(())
    }

    /// Observe containers returned by the label query. A fresh inspect may show
    /// that the queried label was removed after listing.
    async fn list_by_label(&self, label: &str) -> Result<Vec<ScanContainer>, EngineError>;
    async fn pull_image(&self, image_ref: &str) -> Result<Option<ImagePull>, EngineError>;
    async fn action(
        &self,
        request: ActionRequest,
        state: &mut MonitorState,
    ) -> Result<ActionOutcome, EngineError>;
    async fn remove_old_image(
        &self,
        container: &str,
        old_image_id: Option<&str>,
        target_image_id: &str,
    ) -> Result<(), EngineError>;
    async fn run_hook(&self, request: HookRequest) -> Result<(), EngineError>;
    async fn prune(
        &self,
        request: PruneRequest,
        state: &mut MonitorState,
    ) -> Result<PruneReport, EngineError>;
    /// Recovery receives and may update the scan's sole authoritative state.
    async fn recover(
        &self,
        stage: &str,
        state: &mut MonitorState,
    ) -> Result<Vec<String>, EngineError>;
    async fn notify(&self, notification: Notification) -> Result<(), EngineError>;
    /// Persist the same state object passed to the scan and recovery stages.
    async fn save(&self, state: &MonitorState) -> Result<(), EngineError>;
}

/// Explicit mutable state replaces every Python `monitor.py` process global.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ScanState {
    pub monitor: MonitorState,
    pub prune: PruneState,
    pub no_health_warned: BTreeSet<String>,
}

/// One injected scan invocation. No wall clock or process-global lookup occurs.
#[derive(Debug)]
pub struct Scan<'a> {
    engine: &'a dyn ScanEngine,
    settings: &'a Settings,
    state: &'a mut ScanState,
    now: DateTime<Utc>,
    hostname: String,
    cancellation: Option<CancellationToken>,
}

impl<'a> Scan<'a> {
    pub fn new(
        engine: &'a dyn ScanEngine,
        settings: &'a Settings,
        state: &'a mut ScanState,
        now: DateTime<Utc>,
        hostname: impl Into<String>,
    ) -> Self {
        Self {
            engine,
            settings,
            state,
            now,
            hostname: hostname.into(),
            cancellation: None,
        }
    }

    #[must_use]
    pub fn with_cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = Some(cancellation);
        self
    }

    fn cancellation_checkpoint(&self) -> Result<(), EngineError> {
        if self
            .cancellation
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            Err(EngineError::recoverable("scan cancelled cooperatively"))
        } else {
            Ok(())
        }
    }

    /// Execute Python `run_once` ordering through neutral engine effects.
    pub async fn run_once(mut self) -> Result<ScanReport, EngineError> {
        let result = self.run_once_inner().await;
        self.state.monitor.in_flight.clear();
        if let Err(primary) = result {
            if let Err(save_error) = self.engine.save(&self.state.monitor).await {
                return Err(EngineError::fatal(format!(
                    "{}; state save also failed: {}",
                    primary.message, save_error.message
                )));
            }
            return Err(primary);
        }
        result
    }

    async fn run_once_inner(&mut self) -> Result<ScanReport, EngineError> {
        self.cancellation_checkpoint()?;
        let mut report = ScanReport::default();
        let clock = self.clock();
        let prune_due = guerite_schedule::prune_due(
            &mut self.state.prune,
            self.settings.prune_cron.as_deref(),
            &clock,
        )
        .due;

        let (discovered, discovery_succeeded) = self.discover(&mut report).await;
        self.cancellation_checkpoint()?;
        let ordered = stable_order_by_compose(discovered, self.settings);

        let known = ordered
            .iter()
            .map(|container| KnownContainer {
                id: container.view.id.clone(),
                name: container.view.name.clone(),
            })
            .collect::<Vec<_>>();
        report.schedules = schedules(&ordered, self.settings);
        if discovery_succeeded {
            self.engine
                .announce_startup(&report.schedules, &clock)
                .await?;
        }
        // A partial first snapshot cannot distinguish pre-existing workloads from new ones.
        // After the baseline is established, partial discovery still gives positive evidence.
        if self.state.monitor.known_initialized
            || !report
                .trace
                .iter()
                .any(|event| matches!(event, TraceEvent::DiscoveryFailed { .. }))
        {
            let detections = self.state.monitor.observe_known_containers(known);
            if !detections.is_empty() {
                report
                    .trace
                    .push(TraceEvent::Detection { names: detections });
            }
        }

        for stage in ["stalled-upgrades", "manual-intervention", "failed-upgrades"] {
            self.cancellation_checkpoint()?;
            report.trace.push(TraceEvent::Recovery {
                stage: stage.into(),
            });
            self.record_recover(stage, &mut report).await?;
            self.record_engine_result(
                self.engine.save(&self.state.monitor).await,
                &mut report,
                "recovery-save",
            )?;
        }

        report.metrics.containers_scanned = ordered.len() as u64;
        if ordered.is_empty() {
            report.metrics.scans_skipped = 1;
        }

        let mut rolling_seen: BTreeSet<Option<String>> = BTreeSet::new();
        let base_map: BTreeMap<String, ScanContainer> = ordered
            .iter()
            .map(|item| (guerite_native::monitor::base_name(&item.view), item.clone()))
            .collect();

        for container in ordered {
            self.cancellation_checkpoint()?;
            let base_name = guerite_native::monitor::base_name(&container.view);
            if self.settings.rolling_restart
                && rolling_seen.contains(&compose_project(&container.view))
            {
                report.trace.push(TraceEvent::Skip {
                    container: container.view.name.clone(),
                    reason: "rolling project already changed".into(),
                });
                continue;
            }
            if self.dependencies_blocked(&container, &base_map, &mut report) {
                continue;
            }
            if !self
                .state
                .monitor
                .action_gate(&base_name, self.now, self.settings.action_cooldown_seconds)
                .is_allowed()
            {
                report.trace.push(TraceEvent::Skip {
                    container: container.view.name.clone(),
                    reason: "action cooldown".into(),
                });
                continue;
            }

            self.handle_container(container, base_name, &mut rolling_seen, &mut report)
                .await?;
        }

        if prune_due {
            self.cancellation_checkpoint()?;
            report.trace.push(TraceEvent::Prune);
            let notify = self.notify_enabled("prune");
            match self
                .engine
                .prune(PruneRequest { notify }, &mut self.state.monitor)
                .await
            {
                Ok(result) => report.event_log.extend(result.messages),
                Err(error) => self.record_effect_error(error, &mut report, "prune")?,
            }
        }
        self.cancellation_checkpoint()?;
        self.flush_notifications(&mut report).await?;
        self.cancellation_checkpoint()?;
        report.trace.push(TraceEvent::Save);
        self.record_engine_result(
            self.engine.save(&self.state.monitor).await,
            &mut report,
            "save",
        )?;
        Ok(report)
    }

    async fn discover(&self, report: &mut ScanReport) -> (Vec<ScanContainer>, bool) {
        let mut found = Vec::new();
        let mut positions = BTreeMap::new();
        let mut succeeded = false;
        let monitored_labels = [
            &self.settings.update_label,
            &self.settings.restart_label,
            &self.settings.recreate_label,
            &self.settings.health_label,
        ];
        for label in monitored_labels {
            match self.engine.list_by_label(label).await {
                Ok(containers) => {
                    succeeded = true;
                    report.trace.push(TraceEvent::Discovery {
                        label: label.clone(),
                        count: containers.len(),
                    });
                    for container in containers {
                        if let Some(position) = positions.get(&container.view.id) {
                            found[*position] = container;
                        } else if container.view.labels.contains_key(label) {
                            positions.insert(container.view.id.clone(), found.len());
                            found.push(container);
                        }
                    }
                }
                Err(error) => report.trace.push(TraceEvent::DiscoveryFailed {
                    label: label.clone(),
                    error: error.message,
                }),
            }
        }
        let mut selected = found;
        selected.retain(|container| {
            monitored_labels
                .iter()
                .any(|label| container.view.labels.contains_key(*label))
                && self.settings.scope.as_ref().is_none_or(|scope| {
                    container.view.labels.get(&self.settings.scope_label) == Some(scope)
                })
        });
        if !self.settings.include_containers.is_empty() {
            selected.retain(|container| {
                self.settings
                    .include_containers
                    .contains(&container.view.name)
            });
        }
        if !self.settings.exclude_containers.is_empty() {
            selected.retain(|container| {
                !self
                    .settings
                    .exclude_containers
                    .contains(&container.view.name)
            });
        }
        (selected, succeeded)
    }

    fn dependencies_blocked(
        &self,
        container: &ScanContainer,
        base_map: &BTreeMap<String, ScanContainer>,
        report: &mut ScanReport,
    ) -> bool {
        let deps = guerite_native::monitor::label_dependencies(&container.view, self.settings)
            .union(&guerite_native::monitor::link_dependencies(&container.view))
            .cloned()
            .collect::<BTreeSet<_>>();
        for dependency in deps {
            let Some(dependency) = base_map.get(&dependency) else {
                continue;
            };
            if !dependency.running
                || health_class(dependency.view.health_status.as_deref()) == HealthClass::Unhealthy
            {
                report.trace.push(TraceEvent::Skip {
                    container: container.view.name.clone(),
                    reason: format!(
                        "dependency {dependency_name} unavailable",
                        dependency_name = dependency.view.name
                    ),
                });
                return true;
            }
        }
        false
    }

    #[allow(clippy::too_many_lines)]
    async fn handle_container(
        &mut self,
        container: ScanContainer,
        base_name: String,
        rolling_seen: &mut BTreeSet<Option<String>>,
        report: &mut ScanReport,
    ) -> Result<(), EngineError> {
        let clock = self.clock();
        let mut update_due = matches_cron(&container.view, &self.settings.update_label, &clock);
        let restart_due = matches_cron(&container.view, &self.settings.restart_label, &clock);
        let mut recreate_due = matches_cron(&container.view, &self.settings.recreate_label, &clock);
        let mut health_due = matches_cron(&container.view, &self.settings.health_label, &clock);
        let mut retry_action = None;
        if !update_due && !restart_due && !recreate_due && !health_due {
            retry_action = self.state.monitor.pending_retry_action(
                &container.view.id,
                &base_name,
                self.now,
                container
                    .view
                    .labels
                    .contains_key(&self.settings.update_label),
                container
                    .view
                    .labels
                    .contains_key(&self.settings.recreate_label),
            );
            match retry_action {
                Some(Action::Update) => update_due = true,
                Some(Action::Recreate) => recreate_due = true,
                None => {}
            }
        }

        if (update_due || recreate_due || health_due)
            && container
                .view
                .labels
                .contains_key("com.docker.swarm.service.id")
        {
            report.trace.push(TraceEvent::Skip {
                container: container.view.name.clone(),
                reason: "swarm-managed recreate risk".into(),
            });
            if self.action_notifications_enabled() {
                report.event_log.push(format!(
                    "Skipping swarm-managed container {}; secrets/configs not safely restorable",
                    container.view.name
                ));
            }
            return Ok(());
        }
        if health_due && !container.has_healthcheck {
            if self
                .state
                .no_health_warned
                .insert(container.view.id.clone())
            {
                report.trace.push(TraceEvent::Skip {
                    container: container.view.name.clone(),
                    reason: "health label without healthcheck".into(),
                });
            }
            health_due = false;
        }
        let recently_started = health_due
            && container.has_healthcheck
            && guerite_native::monitor::started_recently(
                container.view.started_at.as_deref(),
                &self.now.to_rfc3339(),
                self.settings.health_backoff_seconds,
            );
        let unhealthy_now = health_due
            && !recently_started
            && guerite_native::monitor::is_unhealthy(container.view.health_status.as_deref());

        if !update_due && !restart_due && !recreate_due && !unhealthy_now {
            report.trace.push(TraceEvent::Skip {
                container: container.view.name.clone(),
                reason: "no actions scheduled now".into(),
            });
            return Ok(());
        }
        let Some(image_ref) = guerite_native::monitor::get_image_reference(&container.view) else {
            report.trace.push(TraceEvent::Skip {
                container: container.view.name.clone(),
                reason: "missing image reference".into(),
            });
            return Ok(());
        };
        let modes =
            guerite_native::monitor::resolve_container_modes(&container.view, self.settings);
        let pre_check = container
            .view
            .labels
            .get(&self.settings.pre_check_label)
            .cloned();
        let post_check = container
            .view
            .labels
            .get(&self.settings.post_check_label)
            .cloned();
        if self.settings.lifecycle_hooks_enabled
            && let Some(command) = pre_check
        {
            self.run_hook(
                &container,
                &command,
                self.settings.hook_timeout_seconds,
                "pre-check",
                report,
            )
            .await;
            self.cancellation_checkpoint()?;
        }

        if update_due {
            let update_executed = self
                .handle_update(
                    &container,
                    &base_name,
                    &image_ref,
                    modes.no_pull,
                    modes.no_restart || modes.monitor_only,
                    rolling_seen,
                    report,
                )
                .await?;
            if update_executed {
                return Ok(());
            }
        }

        if recreate_due && !unhealthy_now {
            if !self
                .state
                .monitor
                .restart_gate(&container.view.id, &base_name, self.now)
                .is_allowed()
            {
                self.notify_deferred_backoff(&container, report);
                return Ok(());
            }
            self.state.monitor.mark_action(base_name.clone(), self.now);
            if self.settings.dry_run || modes.no_restart {
                report.trace.push(TraceEvent::Skip {
                    container: container.view.name.clone(),
                    reason: if self.settings.dry_run {
                        "dry-run"
                    } else {
                        "no-restart"
                    }
                    .into(),
                });
                self.state.monitor.clear_in_flight(&base_name);
                return Ok(());
            }
            let succeeded = self
                .run_action(
                    ActionKind::Recreate,
                    &container,
                    &image_ref,
                    container.view.image_id.clone(),
                    report,
                )
                .await?;
            if succeeded {
                rolling_seen.insert(compose_project(&container.view));
            }
            self.state.monitor.clear_in_flight(&base_name);
            return Ok(());
        }

        if unhealthy_now
            && !self
                .state
                .monitor
                .health_gate(&container.view.id, self.now)
                .is_allowed()
        {
            report.trace.push(TraceEvent::Skip {
                container: container.view.name.clone(),
                reason: "health backoff".into(),
            });
            return Ok(());
        }
        if health_due && recently_started {
            report.trace.push(TraceEvent::Skip {
                container: container.view.name.clone(),
                reason: "health grace period".into(),
            });
            return Ok(());
        }

        if restart_due && !unhealthy_now {
            self.state.monitor.mark_action(base_name.clone(), self.now);
            if self.settings.dry_run || modes.no_restart {
                report.trace.push(TraceEvent::Skip {
                    container: container.view.name.clone(),
                    reason: if self.settings.dry_run {
                        "dry-run"
                    } else {
                        "no-restart"
                    }
                    .into(),
                });
                self.state.monitor.clear_in_flight(&base_name);
                return Ok(());
            }
            let succeeded = self
                .run_action(
                    ActionKind::Restart,
                    &container,
                    &image_ref,
                    container.view.image_id.clone(),
                    report,
                )
                .await?;
            if succeeded {
                rolling_seen.insert(compose_project(&container.view));
            }
            self.state.monitor.clear_in_flight(&base_name);
            return Ok(());
        }

        if unhealthy_now {
            if !self
                .state
                .monitor
                .restart_gate(&container.view.id, &base_name, self.now)
                .is_allowed()
            {
                self.notify_deferred_backoff(&container, report);
                return Ok(());
            }
            self.state.monitor.mark_action(base_name.clone(), self.now);
            if self.settings.dry_run || modes.no_restart {
                self.state.monitor.clear_in_flight(&base_name);
                return Ok(());
            }
            let succeeded = self
                .run_action(
                    ActionKind::HealthRestart,
                    &container,
                    &image_ref,
                    container.view.image_id.clone(),
                    report,
                )
                .await?;
            if succeeded {
                self.state.monitor.defer_health(
                    container.view.id.clone(),
                    self.now + Duration::seconds(self.settings.health_backoff_seconds),
                );
                if self.notify_enabled("health") || self.notify_enabled("health_check") {
                    report.event_log.push(format!(
                        "Restarted {} after failed health check ({})",
                        container.view.name,
                        image_display_name(Some(&container.view), Some(&image_ref), None)
                    ));
                }
                rolling_seen.insert(compose_project(&container.view));
                self.record_engine_result(
                    self.engine.save(&self.state.monitor).await,
                    report,
                    "health-save",
                )?;
            }
            if self.settings.lifecycle_hooks_enabled
                && let Some(command) = post_check
            {
                self.run_hook(
                    &container,
                    &command,
                    self.settings.hook_timeout_seconds,
                    "post-check",
                    report,
                )
                .await;
            }
            self.state.monitor.clear_in_flight(&base_name);
        } else if self.settings.lifecycle_hooks_enabled
            && let Some(command) = post_check
        {
            self.run_hook(
                &container,
                &command,
                self.settings.hook_timeout_seconds,
                "post-check",
                report,
            )
            .await;
        }
        let _ = retry_action;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_update(
        &mut self,
        container: &ScanContainer,
        base_name: &str,
        image_ref: &str,
        no_pull: bool,
        no_restart: bool,
        rolling_seen: &mut BTreeSet<Option<String>>,
        report: &mut ScanReport,
    ) -> Result<bool, EngineError> {
        let pulled = if no_pull {
            None
        } else {
            report.trace.push(TraceEvent::Pull {
                container: container.view.name.clone(),
                image: image_ref.into(),
            });
            match self.engine.pull_image(image_ref).await {
                Ok(pulled) => pulled,
                Err(error) => {
                    self.record_effect_error(error, report, "pull")?;
                    None
                }
            }
        };
        let Some(pulled) = pulled else {
            if !no_pull && self.notify_enabled("update") {
                report.event_log.push(format!(
                    "Failed to pull {image_ref} for {}",
                    container.view.name
                ));
                report.metrics.containers_failed += 1;
            }
            return Ok(false);
        };
        if !guerite_native::monitor::needs_update(
            container.view.image_id.as_deref(),
            Some(&pulled.id),
        ) {
            return Ok(false);
        }

        self.state.monitor.mark_action(base_name, self.now);
        if self.notify_enabled("update") {
            report
                .event_log
                .push(format!("Found new {image_ref} image"));
        }
        if self.settings.dry_run {
            report.trace.push(TraceEvent::Skip {
                container: container.view.name.clone(),
                reason: "dry-run".into(),
            });
            self.state.monitor.clear_in_flight(base_name);
            return Ok(false);
        }
        if no_restart {
            if self.notify_enabled("update") {
                report.event_log.push(format!(
                    "Update available for {} but no-restart enabled",
                    container.view.name
                ));
            }
            self.state.monitor.clear_in_flight(base_name);
            return Ok(false);
        }
        if !self
            .state
            .monitor
            .restart_gate(&container.view.id, base_name, self.now)
            .is_allowed()
        {
            self.notify_deferred_backoff(container, report);
            self.state.monitor.clear_in_flight(base_name);
            return Ok(false);
        }

        let old_image = container.view.image_id.clone();
        let succeeded = self
            .run_action(
                ActionKind::Update,
                container,
                image_ref,
                Some(pulled.id.clone()),
                report,
            )
            .await?;
        if succeeded {
            report.trace.push(TraceEvent::RemoveOldImage {
                container: container.view.name.clone(),
                old: old_image.clone(),
                target: pulled.id.clone(),
            });
            let removal = self
                .engine
                .remove_old_image(&container.view.name, old_image.as_deref(), &pulled.id)
                .await;
            self.record_engine_result(removal, report, "remove-old-image")?;
            rolling_seen.insert(compose_project(&container.view));
        }
        self.state.monitor.clear_in_flight(base_name);
        Ok(succeeded)
    }

    async fn run_action(
        &mut self,
        kind: ActionKind,
        container: &ScanContainer,
        image_ref: &str,
        target_image_id: Option<String>,
        report: &mut ScanReport,
    ) -> Result<bool, EngineError> {
        let pre_update = self
            .settings
            .lifecycle_hooks_enabled
            .then(|| {
                container
                    .view
                    .labels
                    .get(&self.settings.pre_update_label)
                    .cloned()
            })
            .flatten();
        let post_update = self
            .settings
            .lifecycle_hooks_enabled
            .then(|| {
                container
                    .view
                    .labels
                    .get(&self.settings.post_update_label)
                    .cloned()
            })
            .flatten();
        self.cancellation_checkpoint()?;
        report.trace.push(TraceEvent::Action {
            container: container.view.name.clone(),
            kind,
        });
        if kind == ActionKind::Recreate && action_notify(self.settings, kind) {
            report.event_log.push(format!(
                "Recreating {} (scheduled recreate) ({})",
                container.view.name,
                image_display_name(Some(&container.view), Some(image_ref), None)
            ));
        }
        let request = ActionRequest {
            kind,
            container: container.clone(),
            image_ref: image_ref.into(),
            target_image_id,
            notify: action_notify(self.settings, kind),
            failure_action: kind
                .as_retry_action()
                .map(|value| value.as_str().into())
                .or_else(|| (kind == ActionKind::HealthRestart).then(|| "health".into())),
            pre_update_hook: pre_update,
            post_update_hook: post_update,
            pre_update_timeout: hook_timeout(
                &container.view.labels,
                &self.settings.pre_update_timeout_label,
                self.settings.hook_timeout_seconds,
            ),
            post_update_timeout: hook_timeout(
                &container.view.labels,
                &self.settings.post_update_timeout_label,
                self.settings.hook_timeout_seconds,
            ),
        };
        match self.engine.action(request, &mut self.state.monitor).await {
            Ok(outcome) => {
                report.event_log.extend(outcome.event_log);
                if outcome.succeeded {
                    report.metrics.containers_updated += 1;
                    self.state.monitor.clear_restart_state(
                        &container.view.id,
                        &guerite_native::monitor::strip_guerite_suffix(&container.view.name),
                    );
                    if kind == ActionKind::Restart && action_notify(self.settings, kind) {
                        report.event_log.push(format!(
                            "Restarted {} (scheduled restart) ({})",
                            container.view.name,
                            image_display_name(Some(&container.view), Some(image_ref), None)
                        ));
                    }
                    Ok(true)
                } else {
                    self.record_action_failure(
                        kind,
                        container,
                        report,
                        &EngineError::recoverable("restart failed"),
                    )?;
                    Ok(false)
                }
            }
            Err(error) => {
                self.record_action_failure(kind, container, report, &error)?;
                Ok(false)
            }
        }
    }

    fn record_action_failure(
        &mut self,
        kind: ActionKind,
        container: &ScanContainer,
        report: &mut ScanReport,
        error: &EngineError,
    ) -> Result<(), EngineError> {
        if kind != ActionKind::HealthRestart || action_notify(self.settings, kind) {
            report.metrics.containers_failed += 1;
        }
        if kind.as_retry_action().is_none() {
            for key in [&container.view.id, &container.view.name] {
                self.state.monitor.restart_fail_action.remove(key);
            }
        }
        self.state.monitor.register_restart_failure(
            &container.view.id,
            &guerite_native::monitor::strip_guerite_suffix(&container.view.name),
            self.now,
            self.settings.health_backoff_seconds,
            self.settings.restart_retry_limit,
            kind.as_retry_action(),
        );
        if action_notify(self.settings, kind) {
            let detail = if error.message == "restart failed" {
                format!("Failed to restart {}", container.view.name)
            } else {
                format!(
                    "Failed to restart {}: {}",
                    container.view.name, error.message
                )
            };
            let failure_prefix = format!("Failed to restart {}", container.view.name);
            if !report
                .event_log
                .iter()
                .any(|message| message.starts_with(&failure_prefix))
            {
                report.event_log.push(detail);
            }
            self.notify_deferred_backoff(container, report);
        }
        self.record_effect_error(error.clone(), report, "action")
    }

    async fn run_hook(
        &self,
        container: &ScanContainer,
        command: &str,
        timeout_seconds: i64,
        name: &str,
        report: &mut ScanReport,
    ) {
        report.trace.push(TraceEvent::Hook {
            name: name.into(),
            container: container.view.name.clone(),
        });
        if let Err(error) = self
            .engine
            .run_hook(HookRequest {
                container: container.clone(),
                command: command.into(),
                timeout_seconds: u64::try_from(timeout_seconds).unwrap_or(0),
                name: name.into(),
            })
            .await
        {
            report.trace.push(TraceEvent::EffectFailed {
                stage: name.into(),
                recoverable: error.recoverable,
            });
            report.event_log.push(format!(
                "{name} hook failed for {}: {}",
                container.view.name, error.message
            ));
        }
    }

    async fn record_recover(
        &mut self,
        stage: &str,
        report: &mut ScanReport,
    ) -> Result<(), EngineError> {
        match self.engine.recover(stage, &mut self.state.monitor).await {
            Ok(events) => {
                report.event_log.extend(events);
                Ok(())
            }
            Err(error) => self.record_effect_error(error, report, stage),
        }
    }

    async fn flush_notifications(&mut self, report: &mut ScanReport) -> Result<(), EngineError> {
        if !report.event_log.is_empty() {
            let body = report.event_log.join("\n");
            report.trace.push(TraceEvent::Notify { body: body.clone() });
            let result = self
                .engine
                .notify(Notification {
                    title: format!("Guerite on {}", self.hostname),
                    body,
                })
                .await;
            self.record_engine_result(result, report, "notify")?;
        }
        if self.notify_enabled("detect") {
            let names = std::mem::take(&mut self.state.monitor.pending_detects);
            if !names.is_empty() {
                let mut unique = names
                    .into_iter()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>();
                if self
                    .state
                    .monitor
                    .last_detect_notify
                    .is_none_or(|last| self.now - last >= Duration::seconds(60))
                {
                    unique.sort();
                    let body = format!("New monitored containers: {}", unique.join(", "));
                    report.trace.push(TraceEvent::Notify { body: body.clone() });
                    let result = self
                        .engine
                        .notify(Notification {
                            title: format!("Guerite on {}", self.hostname),
                            body,
                        })
                        .await;
                    match result {
                        Ok(()) => self.state.monitor.last_detect_notify = Some(self.now),
                        Err(error) => self.record_effect_error(error, report, "detect-notify")?,
                    }
                } else {
                    self.state.monitor.pending_detects.append(&mut unique);
                }
            }
        }
        Ok(())
    }

    fn notify_deferred_backoff(&mut self, container: &ScanContainer, report: &mut ScanReport) {
        if !self.action_notifications_enabled() {
            return;
        }
        let base = guerite_native::monitor::strip_guerite_suffix(&container.view.name);
        if let Some(until) = self
            .state
            .monitor
            .restart_backoff
            .get(&container.view.id)
            .or_else(|| self.state.monitor.restart_backoff.get(&base))
            && self
                .state
                .monitor
                .backoff_notified
                .insert(format!("{}-backoff", container.view.id))
        {
            report.event_log.push(format!(
                "Recreate for {} deferred until {} after repeated failures",
                container.view.name,
                until.to_rfc3339()
            ));
        }
    }

    fn record_effect_error(
        &self,
        error: EngineError,
        report: &mut ScanReport,
        stage: &str,
    ) -> Result<(), EngineError> {
        report.trace.push(TraceEvent::Skip {
            container: stage.into(),
            reason: error.message.clone(),
        });
        report.trace.push(TraceEvent::EffectFailed {
            stage: stage.into(),
            recoverable: error.recoverable,
        });
        if error.recoverable {
            Ok(())
        } else {
            Err(error)
        }
    }

    fn record_engine_result(
        &self,
        result: Result<(), EngineError>,
        report: &mut ScanReport,
        stage: &str,
    ) -> Result<(), EngineError> {
        if let Err(error) = result {
            self.record_effect_error(error, report, stage)?;
        }
        Ok(())
    }

    fn action_notifications_enabled(&self) -> bool {
        ["restart", "recreate", "update", "health"]
            .into_iter()
            .any(|event| self.notify_enabled(event))
    }

    fn notify_enabled(&self, event: &str) -> bool {
        self.settings.notifications.contains(event)
    }

    fn clock(&self) -> Clock {
        let requested = Clock::new(self.now.timestamp(), self.settings.timezone.clone());
        if requested.in_timezone().is_err() {
            Clock::new(self.now.timestamp(), "UTC")
        } else {
            requested
        }
    }
}

fn stable_order_by_compose(
    containers: Vec<ScanContainer>,
    settings: &Settings,
) -> Vec<ScanContainer> {
    let mut groups: Vec<(Option<String>, Vec<ScanContainer>)> = Vec::new();
    for container in containers {
        let project = compose_project(&container.view);
        if let Some((_, group)) = groups.iter_mut().find(|(known, _)| known == &project) {
            group.push(container);
        } else {
            groups.push((project, vec![container]));
        }
    }
    let mut result = Vec::new();
    for (_, group) in groups {
        if group.len() == 1 {
            result.extend(group);
            continue;
        }
        let known = group
            .iter()
            .map(|container| guerite_native::monitor::base_name(&container.view))
            .collect::<BTreeSet<_>>();
        let mut remaining = group;
        // A rolling project can consume one action slot. Docker listing order
        // and Python's set order are not reliable tie breakers.
        if settings.rolling_restart {
            remaining.sort_by_cached_key(|container| {
                guerite_native::monitor::base_name(&container.view)
            });
        }
        let mut emitted = BTreeSet::new();
        while !remaining.is_empty() {
            let next = remaining.iter().position(|container| {
                guerite_native::monitor::link_dependencies(&container.view)
                    .union(&guerite_native::monitor::label_dependencies(
                        &container.view,
                        settings,
                    ))
                    .all(|dependency| !known.contains(dependency) || emitted.contains(dependency))
            });
            let Some(index) = next else {
                result.extend(remaining);
                break;
            };
            let container = remaining.remove(index);
            emitted.insert(guerite_native::monitor::base_name(&container.view));
            result.push(container);
        }
    }
    result
}

fn compose_project(container: &ContainerView) -> Option<String> {
    container.labels.get("com.docker.compose.project").cloned()
}

fn matches_cron(container: &ContainerView, label: &str, clock: &Clock) -> bool {
    guerite_schedule::cron_matches(container.labels.get(label).map(String::as_str), clock)
}

fn schedules(containers: &[ScanContainer], settings: &Settings) -> Vec<ScheduleEntry> {
    let mut values = Vec::new();
    for container in containers {
        for label in [
            &settings.update_label,
            &settings.restart_label,
            &settings.recreate_label,
            &settings.health_label,
        ] {
            if let Some(expression) = container.view.labels.get(label) {
                values.push(ScheduleEntry {
                    name: container.view.name.clone(),
                    label: label.clone(),
                    expression: expression.clone(),
                });
            }
        }
    }
    values
}

fn action_notify(settings: &Settings, kind: ActionKind) -> bool {
    match kind {
        ActionKind::Update => settings.notifications.contains("update"),
        ActionKind::Recreate => settings.notifications.contains("recreate"),
        ActionKind::Restart => settings.notifications.contains("restart"),
        ActionKind::HealthRestart => {
            settings.notifications.contains("health")
                || settings.notifications.contains("health_check")
        }
    }
}

fn hook_timeout(labels: &BTreeMap<String, String>, label: &str, default: i64) -> u64 {
    labels
        .get(label)
        .and_then(|value| value.trim().parse::<i64>().ok())
        .filter(|value| *value >= 0)
        .and_then(|value| u64::try_from(value).ok())
        .unwrap_or_else(|| u64::try_from(default).unwrap_or(0))
}
