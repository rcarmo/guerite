//! Concrete effect adapters for Guerite's scan coordinator.
//!
//! This crate deliberately has no binary. It composes the reviewed Docker,
//! native-policy, notification, state, and lifecycle boundaries while keeping
//! mutation implementations injectable until the Docker lifecycle adapter is
//! complete.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use guerite_docker::{Client, ListOptions, MutationEngine, RawRequest, ReadEngine};
use guerite_native::Settings;
use guerite_notify::{DeliveryOutcome, NotificationSettings, Notifier};
use guerite_scan::{
    ActionOutcome, ActionRequest, EngineError, HookRequest, ImagePull, Notification, PruneReport,
    PruneRequest, ScanContainer, ScanEngine,
};
use guerite_state::{LoadReport, MonitorState, StatePaths, StateStore};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Mutex;
use tokio::sync::RwLock;

pub use guerite_lifecycle::ContainerInspection;
pub use guerite_scan::ActionKind;

const HOSTNAME_FALLBACK: &str = "localhost";

/// Capture the machine hostname without consulting `HOSTNAME`.
///
/// This matches Python's `gethostname()` path and is the integration source for
/// scheduled scanners and notifications.
#[must_use]
pub fn system_hostname() -> String {
    system_hostname_from(hostname::get)
}

fn system_hostname_from(read: impl FnOnce() -> std::io::Result<OsString>) -> String {
    read()
        .ok()
        .and_then(|value| value.into_string().ok())
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| HOSTNAME_FALLBACK.to_owned())
}

#[derive(Debug, thiserror::Error)]
pub enum ProductionError {
    #[error("invalid production settings: {0}")]
    Settings(String),
    #[error("state persistence failed: {0}")]
    State(String),
    #[error("Docker effect failed: {0}")]
    Docker(String),
    #[error("lifecycle integration failed: {0}")]
    Lifecycle(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProductionPaths {
    pub state: StatePaths,
}

impl ProductionPaths {
    pub fn validate(primary: impl AsRef<Path>) -> Result<Self, ProductionError> {
        let primary = primary.as_ref();
        if !primary.is_absolute() {
            return Err(ProductionError::Settings(format!(
                "state file must be absolute: {}",
                primary.display()
            )));
        }
        if primary.file_name().is_none() {
            return Err(ProductionError::Settings(format!(
                "state file must name a file: {}",
                primary.display()
            )));
        }
        let parent = primary.parent().ok_or_else(|| {
            ProductionError::Settings(format!("state file has no parent: {}", primary.display()))
        })?;
        if !parent.is_dir() {
            return Err(ProductionError::Settings(format!(
                "state parent is not an existing directory: {}",
                parent.display()
            )));
        }
        let primary_text = primary.to_str().ok_or_else(|| {
            ProductionError::Settings(
                "state file path must be valid UTF-8 for Python compatibility".into(),
            )
        })?;
        let state = StatePaths::from_primary(primary_text);
        if let Some((left, right)) = state.lexical_aliases().first() {
            return Err(ProductionError::Settings(format!(
                "derived {left} and {right} state files alias"
            )));
        }
        Ok(Self { state })
    }
}

#[derive(Clone)]
pub struct ProductionSettings {
    monitor: Settings,
    paths: ProductionPaths,
    notifications: NotificationSettings,
    hostname: String,
}

impl ProductionSettings {
    pub fn new(monitor: Settings) -> Result<Self, ProductionError> {
        guerite_native::ExpectedContainersConfig::from_optional(
            monitor.expected_containers.as_deref(),
        )
        .map_err(|error| ProductionError::Settings(error.to_string()))?;
        let paths = ProductionPaths::validate(&monitor.state_file)?;
        let notifications = NotificationSettings::new(monitor.notifications.iter().cloned())
            .with_pushover_credentials(
                monitor.pushover_token.clone(),
                monitor.pushover_user.clone(),
            )
            .with_pushover_api(monitor.pushover_api.clone())
            .with_webhook_url(monitor.webhook_url.clone());
        Ok(Self {
            monitor,
            paths,
            notifications,
            hostname: system_hostname(),
        })
    }

    #[must_use]
    pub const fn monitor(&self) -> &Settings {
        &self.monitor
    }

    #[must_use]
    pub const fn paths(&self) -> &ProductionPaths {
        &self.paths
    }

    #[must_use]
    pub const fn notifications(&self) -> &NotificationSettings {
        &self.notifications
    }

    #[must_use]
    pub fn hostname(&self) -> &str {
        &self.hostname
    }
}

impl fmt::Debug for ProductionSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProductionSettings")
            .field("monitor", &self.monitor)
            .field("state_paths", &self.paths)
            .field("notifications", &self.notifications)
            .field("hostname", &self.hostname)
            .finish()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StartupAnnouncement {
    pub log_message: String,
    pub rows: Vec<String>,
    pub notification: Option<Notification>,
    pub notification_warning: Option<String>,
}

impl StartupAnnouncement {
    #[must_use]
    pub const fn has_checks(&self) -> bool {
        !self.rows.is_empty()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LifecycleInvocation {
    pub request: ActionRequest,
    pub inspection: ContainerInspection,
}

#[async_trait]
pub trait LifecycleService: Send + Sync + fmt::Debug {
    async fn start_expected_container(
        &self,
        _container_id: &str,
        _timeout: std::time::Duration,
    ) -> Result<(), EngineError> {
        Err(EngineError::fatal(
            "expected-container recovery adapter is not wired",
        ))
    }

    async fn prune(
        &self,
        request: PruneRequest,
        state: &mut MonitorState,
    ) -> Result<PruneReport, EngineError> {
        let _ = (request, state);
        Err(EngineError::fatal(
            "production prune is not implemented; refusing a no-op prune",
        ))
    }

    async fn action(
        &self,
        invocation: LifecycleInvocation,
        state: &mut MonitorState,
    ) -> Result<ActionOutcome, EngineError>;

    async fn run_hook(&self, request: HookRequest) -> Result<(), EngineError>;

    /// Recovery must receive the authoritative state owned by the scan caller.
    /// The production adapter never loads a second state copy and silently applies it.
    async fn recover(
        &self,
        stage: &str,
        state: &mut MonitorState,
    ) -> Result<Vec<String>, EngineError>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct UnavailableLifecycle;

#[async_trait]
impl LifecycleService for UnavailableLifecycle {
    async fn action(
        &self,
        _invocation: LifecycleInvocation,
        _state: &mut MonitorState,
    ) -> Result<ActionOutcome, EngineError> {
        Err(EngineError::fatal(
            "lifecycle mutation adapter is not wired: rust/docker mutations are incomplete",
        ))
    }

    async fn run_hook(&self, _request: HookRequest) -> Result<(), EngineError> {
        Err(EngineError::fatal(
            "lifecycle hook adapter is not wired: rust/docker mutations are incomplete",
        ))
    }

    async fn recover(
        &self,
        _stage: &str,
        _state: &mut MonitorState,
    ) -> Result<Vec<String>, EngineError> {
        Err(EngineError::fatal(
            "production recovery adapter is not wired: refusing a duplicate/no-op state pass",
        ))
    }
}

#[derive(Clone, Debug)]
enum ExpectedDockerReadError {
    NotFound,
    Other(String),
}

impl ExpectedDockerReadError {
    fn detail(&self) -> &str {
        match self {
            Self::NotFound => "container disappeared before inspect",
            Self::Other(detail) => detail,
        }
    }
}

#[async_trait]
trait DockerEffects: Send + Sync + fmt::Debug {
    async fn list(&self, label: &str) -> Result<Vec<guerite_docker::ContainerSummary>, String>;
    async fn list_all(&self) -> Result<Vec<guerite_docker::ContainerSummary>, String>;
    async fn inspect_container(&self, id: &str) -> Result<Value, String>;
    async fn inspect_expected_container(&self, id: &str) -> Result<Value, ExpectedDockerReadError> {
        self.inspect_container(id)
            .await
            .map_err(ExpectedDockerReadError::Other)
    }
    async fn inspect_image(&self, image: &str) -> Result<Value, String>;
    async fn pull_image(&self, repository: &str, tag: &str) -> Result<(), String>;
    async fn remove_image(&self, image_id: &str) -> Result<(), String>;
}

#[derive(Clone, Debug)]
struct RealDockerEffects {
    client: Client,
}

#[async_trait]
impl DockerEffects for RealDockerEffects {
    async fn inspect_expected_container(&self, id: &str) -> Result<Value, ExpectedDockerReadError> {
        self.client
            .inspect_container(id)
            .await
            .map(|inspection| inspection.document().value().clone())
            .map_err(|error| match error.kind() {
                guerite_docker::ErrorKind::NotFound => ExpectedDockerReadError::NotFound,
                _ => ExpectedDockerReadError::Other(error.to_string()),
            })
    }

    async fn list_all(&self) -> Result<Vec<guerite_docker::ContainerSummary>, String> {
        self.client
            .list_containers(ListOptions::all())
            .await
            .map_err(|error| error.to_string())
    }

    async fn list(&self, label: &str) -> Result<Vec<guerite_docker::ContainerSummary>, String> {
        self.client
            .list_containers(ListOptions::running().with_label(label))
            .await
            .map_err(|error| error.to_string())
    }

    async fn inspect_container(&self, id: &str) -> Result<Value, String> {
        self.client
            .inspect_container(id)
            .await
            .map(|inspection| inspection.document().value().clone())
            .map_err(|error| error.to_string())
    }

    async fn inspect_image(&self, image: &str) -> Result<Value, String> {
        self.client
            .inspect_image(image)
            .await
            .map(|inspection| inspection.document().value().clone())
            .map_err(|error| error.to_string())
    }

    async fn pull_image(&self, repository: &str, tag: &str) -> Result<(), String> {
        MutationEngine::pull_image(&self.client, repository, Some(tag), None)
            .await
            .map_err(|error| {
                tracing::warn!(kind = ?error.kind(), repository, "Docker image pull failed");
                error.to_string()
            })
    }

    async fn remove_image(&self, image_id: &str) -> Result<(), String> {
        let encoded = percent_reference(image_id);
        MutationEngine::request_raw(
            &self.client,
            RawRequest::delete(format!("/images/{encoded}")),
        )
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
    }
}

/// Match Docker SDK `parse_repository_tag`, followed by `tag or image_tag or latest`.
fn split_image_reference(reference: &str) -> (String, String) {
    if let Some((repository, tag)) = reference.rsplit_once('@') {
        return (
            repository.into(),
            if tag.is_empty() { "latest" } else { tag }.into(),
        );
    }
    if let Some((repository, tag)) = reference.rsplit_once(':')
        && !tag.contains('/')
    {
        return (
            repository.into(),
            if tag.is_empty() { "latest" } else { tag }.into(),
        );
    }
    (reference.into(), "latest".into())
}

fn image_name_after_pull(repository: &str, tag: &str) -> String {
    let separator = if tag.starts_with("sha256:") { '@' } else { ':' };
    format!("{repository}{separator}{tag}")
}

fn percent_reference(value: &str) -> String {
    value
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                char::from(byte).to_string()
            } else if byte == b':' {
                "%3A".into()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect()
}

#[async_trait]
trait NotificationEffects: Send + Sync + fmt::Debug {
    async fn notify(&self, notification: &Notification) -> Result<(), String>;

    async fn deliver_expected_notice(
        &self,
        notification: &Notification,
        deliver_pushover: bool,
        deliver_webhook: bool,
    ) -> Result<(bool, bool), String> {
        self.notify(notification).await?;
        Ok((deliver_pushover, deliver_webhook))
    }

    async fn startup_pushover(&self, notification: &Notification) -> Result<(), String>;
}

#[derive(Clone, Debug)]
struct NativeNotifications {
    notifier: Notifier,
}

fn outcome_acknowledged(outcome: &DeliveryOutcome) -> bool {
    matches!(
        outcome,
        DeliveryOutcome::Sent { .. } | DeliveryOutcome::Disabled(_)
    )
}

#[async_trait]
impl NotificationEffects for NativeNotifications {
    async fn notify(&self, notification: &Notification) -> Result<(), String> {
        let report = self
            .notifier
            .deliver_async(&notification.title, &notification.body)
            .await;
        if matches!(
            report.pushover,
            guerite_notify::DeliveryOutcome::Failed(guerite_notify::SafeFailure::Request)
        ) && matches!(
            report.webhook,
            guerite_notify::DeliveryOutcome::Failed(guerite_notify::SafeFailure::Request)
        ) {
            return Err("both native notification sinks failed at the executor boundary".into());
        }
        Ok(())
    }

    async fn deliver_expected_notice(
        &self,
        notification: &Notification,
        deliver_pushover: bool,
        deliver_webhook: bool,
    ) -> Result<(bool, bool), String> {
        let notifier = self.notifier.clone();
        let title = notification.title.clone();
        let body = notification.body.clone();
        let outcomes = tokio::task::spawn_blocking(move || {
            let pushover = deliver_pushover.then(|| notifier.deliver_pushover(&title, &body));
            let webhook = deliver_webhook.then(|| notifier.deliver_webhook(&title, &body));
            (pushover, webhook)
        })
        .await
        .map_err(|_| "expected notification executor failed".to_owned())?;
        Ok((
            outcomes.0.as_ref().is_none_or(outcome_acknowledged),
            outcomes.1.as_ref().is_none_or(outcome_acknowledged),
        ))
    }

    async fn startup_pushover(&self, notification: &Notification) -> Result<(), String> {
        let notifier = self.notifier.clone();
        let title = notification.title.clone();
        let body = notification.body.clone();
        let outcome = tokio::task::spawn_blocking(move || notifier.deliver_pushover(&title, &body))
            .await
            .map_err(|_| "startup Pushover delivery failed")?;
        if matches!(outcome, DeliveryOutcome::Failed(_)) {
            Err("startup Pushover delivery failed".into())
        } else {
            Ok(())
        }
    }
}

trait StateEffects: Send + Sync + fmt::Debug {
    fn load(&self) -> LoadReport;
    fn save(&self, state: &MonitorState) -> Result<(), String>;
}

#[derive(Clone, Debug)]
struct NativeStateEffects {
    store: StateStore,
    last_saved: Arc<Mutex<Option<MonitorState>>>,
}

impl StateEffects for NativeStateEffects {
    fn load(&self) -> LoadReport {
        let report = self.store.load();
        if report.issues.is_empty()
            && let Ok(mut last_saved) = self.last_saved.lock()
        {
            *last_saved = Some(report.state.clone());
        }
        report
    }

    fn save(&self, state: &MonitorState) -> Result<(), String> {
        if self
            .last_saved
            .lock()
            .is_ok_and(|last| last.as_ref() == Some(state))
        {
            return Ok(());
        }
        let report = self.store.save_all(state);
        if report.is_ok() {
            if let Ok(mut last_saved) = self.last_saved.lock() {
                *last_saved = Some(state.clone());
            }
            Ok(())
        } else {
            Err(report
                .issues
                .iter()
                .map(|issue| {
                    format!(
                        "{} at {}: {}",
                        issue.file,
                        issue.path.display(),
                        issue.message
                    )
                })
                .collect::<Vec<_>>()
                .join("; "))
        }
    }
}

#[derive(Clone)]
pub struct ProductionScanEngine {
    settings: ProductionSettings,
    docker: Arc<dyn DockerEffects>,
    notifications: Arc<dyn NotificationEffects>,
    state: Arc<dyn StateEffects>,
    lifecycle: Arc<dyn LifecycleService>,
    inspections: Arc<RwLock<BTreeMap<String, ContainerInspection>>>,
    startup_announced: Arc<AtomicBool>,
}

impl fmt::Debug for ProductionScanEngine {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProductionScanEngine")
            .field("settings", &self.settings)
            .field("docker", &self.docker)
            .field("lifecycle", &self.lifecycle)
            .finish_non_exhaustive()
    }
}

impl ProductionScanEngine {
    pub fn new(
        settings: Settings,
        client: Client,
        lifecycle: Arc<dyn LifecycleService>,
    ) -> Result<Self, ProductionError> {
        let settings = ProductionSettings::new(settings)?;
        let notifications = settings.notifications.clone();
        let state = NativeStateEffects {
            store: StateStore::new(settings.paths.state.clone()),
            last_saved: Arc::new(Mutex::new(None)),
        };
        Ok(Self::from_parts(
            settings,
            Arc::new(RealDockerEffects { client }),
            Arc::new(NativeNotifications {
                notifier: Notifier::new(notifications),
            }),
            Arc::new(state),
            lifecycle,
        ))
    }

    fn from_parts(
        settings: ProductionSettings,
        docker: Arc<dyn DockerEffects>,
        notifications: Arc<dyn NotificationEffects>,
        state: Arc<dyn StateEffects>,
        lifecycle: Arc<dyn LifecycleService>,
    ) -> Self {
        Self {
            settings,
            docker,
            notifications,
            state,
            lifecycle,
            inspections: Arc::new(RwLock::new(BTreeMap::new())),
            startup_announced: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Use the same effects and state services, with an inspection cache for one scan.
    #[must_use]
    pub fn for_scan(&self) -> Self {
        Self {
            inspections: Arc::default(),
            ..self.clone()
        }
    }

    #[must_use]
    pub const fn settings(&self) -> &ProductionSettings {
        &self.settings
    }

    #[must_use]
    pub fn paths(&self) -> &ProductionPaths {
        &self.settings.paths
    }

    #[must_use]
    pub fn hostname(&self) -> &str {
        self.settings.hostname()
    }

    pub async fn deliver_expected_notice(
        &self,
        notification: &Notification,
        deliver_pushover: bool,
        deliver_webhook: bool,
    ) -> Result<(bool, bool), String> {
        self.notifications
            .deliver_expected_notice(notification, deliver_pushover, deliver_webhook)
            .await
    }

    #[must_use]
    pub fn load_state_snapshot(&self) -> LoadReport {
        self.state.load()
    }

    pub fn save_state_snapshot(&self, state: &MonitorState) -> Result<(), ProductionError> {
        self.state.save(state).map_err(ProductionError::State)
    }

    /// Evaluate and deliver the one-time startup schedule announcement at the
    /// caller-owned discovery instant. Call after the first discovery and before
    /// mutation effects; this method never reads a clock or Docker state.
    pub async fn announce_startup(
        &self,
        entries: &[guerite_schedule::ScheduleEntry],
        now: &guerite_schedule::Clock,
    ) -> Result<StartupAnnouncement, ProductionError> {
        let effective = now
            .in_timezone_or_utc()
            .map_err(|error| ProductionError::Settings(error.to_string()))?;
        let effective_clock =
            guerite_schedule::Clock::new(effective.unix_seconds, effective.timezone);
        let schedule_settings = guerite_schedule::ScheduleSettings::default();
        let mut rows =
            guerite_schedule::schedule_summary(entries, &effective_clock, &schedule_settings)
                .into_iter()
                .map(|item| item.rendered)
                .collect::<Vec<_>>();
        let mut prune_state = guerite_schedule::PruneState::default();
        if let Some(next_prune) = guerite_schedule::next_prune_time(
            &mut prune_state,
            self.settings.monitor.prune_cron.as_deref(),
            &effective_clock,
        ) {
            rows.push(format!(
                "{} (prune)",
                format_schedule_time(&next_prune, &effective_clock)?
            ));
        }

        let log_message = if rows.is_empty() {
            "No upcoming checks found".to_owned()
        } else {
            format!("Upcoming checks: {}", rows.join("; "))
        };
        log::info!("{log_message}");
        let notification = if rows.is_empty()
            || !self
                .settings
                .notifications
                .enabled_events()
                .contains("startup")
        {
            None
        } else {
            Some(Notification {
                title: format!("Guerite on {}", self.settings.hostname()),
                body: format!(
                    "Starting Guerite, checks scheduled for:\n{}",
                    rows.join("\n")
                ),
            })
        };
        let notification_warning = if let Some(notification) = notification.as_ref() {
            if self
                .notifications
                .startup_pushover(notification)
                .await
                .is_ok()
            {
                None
            } else {
                let warning = "Startup Pushover delivery failed".to_owned();
                log::warn!("{warning}");
                Some(warning)
            }
        } else {
            None
        };
        Ok(StartupAnnouncement {
            log_message,
            rows,
            notification,
            notification_warning,
        })
    }

    pub async fn recover_with_state(
        &self,
        stage: &str,
        snapshot: &mut MonitorState,
    ) -> Result<Vec<String>, EngineError> {
        self.lifecycle.recover(stage, snapshot).await
    }
}

#[async_trait]
impl ScanEngine for ProductionScanEngine {
    async fn announce_startup(
        &self,
        entries: &[guerite_schedule::ScheduleEntry],
        now: &guerite_schedule::Clock,
    ) -> Result<(), EngineError> {
        if self.startup_announced.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        match self.announce_startup(entries, now).await {
            Ok(announcement) => {
                tracing::info!("{}", announcement.log_message);
                Ok(())
            }
            Err(error) => {
                self.startup_announced.store(false, Ordering::Release);
                Err(EngineError::recoverable(error.to_string()))
            }
        }
    }

    async fn list_by_label(&self, label: &str) -> Result<Vec<ScanContainer>, EngineError> {
        let summaries = self
            .docker
            .list(label)
            .await
            .map_err(EngineError::recoverable)?;
        let mut mapped = Vec::with_capacity(summaries.len());
        for summary in summaries {
            let raw = self
                .docker
                .inspect_container(&summary.id)
                .await
                .map_err(|error| {
                    EngineError::fatal(format!(
                        "could not inspect container {}: {error}",
                        summary.id
                    ))
                })?;
            let mapped_inspection = map_container_inspection(&raw)?;
            let image_tags = if mapped_inspection.lifecycle.image_id.is_some() {
                let image = mapped_inspection
                    .lifecycle
                    .image_id
                    .as_deref()
                    .unwrap_or_default();
                self.docker
                    .inspect_image(image)
                    .await
                    .ok()
                    .and_then(|value| string_array(&value, &["RepoTags"]))
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            let scan = map_scan_container(&summary, &mapped_inspection, image_tags)?;
            // Return the fresh observation even when the list filter no longer
            // matches. It may revoke an earlier discovery of the same ID.
            mapped.push((scan, mapped_inspection.lifecycle));
        }
        let mut inspections = self.inspections.write().await;
        Ok(mapped
            .into_iter()
            .map(|(scan, inspection)| {
                inspections.insert(scan.view.id.clone(), inspection);
                scan
            })
            .collect())
    }

    async fn pull_image(&self, image_ref: &str) -> Result<Option<ImagePull>, EngineError> {
        let (repository, tag) = split_image_reference(image_ref);
        self.docker
            .pull_image(&repository, &tag)
            .await
            .map_err(EngineError::recoverable)?;
        let inspection_reference = image_name_after_pull(&repository, &tag);
        self.docker
            .inspect_image(&inspection_reference)
            .await
            .map_or(Ok(None), |image| {
                Ok(string_value(&image, &["Id"]).map(|id| ImagePull { id: id.to_owned() }))
            })
    }

    async fn action(
        &self,
        request: ActionRequest,
        state: &mut MonitorState,
    ) -> Result<ActionOutcome, EngineError> {
        let inspection = self
            .inspections
            .read()
            .await
            .get(&request.container.view.id)
            .cloned()
            .ok_or_else(|| {
                EngineError::fatal(format!(
                    "no inspected lifecycle snapshot for container {}",
                    request.container.view.id
                ))
            })?;
        self.lifecycle
            .action(
                LifecycleInvocation {
                    request,
                    inspection,
                },
                state,
            )
            .await
    }

    async fn remove_old_image(
        &self,
        _container: &str,
        old_image_id: Option<&str>,
        target_image_id: &str,
    ) -> Result<(), EngineError> {
        let Some(old_image_id) = old_image_id else {
            return Ok(());
        };
        if old_image_id == target_image_id {
            return Ok(());
        }
        self.docker
            .remove_image(old_image_id)
            .await
            .map_err(EngineError::recoverable)
    }

    async fn run_hook(&self, request: HookRequest) -> Result<(), EngineError> {
        self.lifecycle.run_hook(request).await
    }

    async fn prune(
        &self,
        request: PruneRequest,
        state: &mut MonitorState,
    ) -> Result<PruneReport, EngineError> {
        self.lifecycle.prune(request, state).await
    }

    async fn recover(
        &self,
        stage: &str,
        snapshot: &mut MonitorState,
    ) -> Result<Vec<String>, EngineError> {
        self.lifecycle.recover(stage, snapshot).await
    }

    async fn notify(&self, notification: Notification) -> Result<(), EngineError> {
        self.notifications
            .notify(&notification)
            .await
            .map_err(EngineError::recoverable)
    }

    async fn save(&self, state: &MonitorState) -> Result<(), EngineError> {
        self.state.save(state).map_err(EngineError::recoverable)
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DockerEndpointInspection {
    aliases: Option<Vec<String>>,
    links: Option<DockerEndpointLinks>,
    #[serde(rename = "IPAMConfig")]
    ipam: Option<DockerEndpointIpam>,
    driver_opts: Option<BTreeMap<String, String>>,
    mac_address: Option<String>,
    #[serde(rename = "GwPriority", alias = "GatewayPriority", alias = "Priority")]
    priority: Option<i64>,
}

#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DockerEndpointIpam {
    #[serde(rename = "IPv4Address")]
    ipv4_address: Option<String>,
    #[serde(rename = "IPv6Address")]
    ipv6_address: Option<String>,
    #[serde(rename = "LinkLocalIPs")]
    link_local_ips: Option<Vec<String>>,
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum DockerEndpointLinks {
    List(Vec<String>),
    Map(BTreeMap<String, String>),
}

fn map_network_attachment(
    network: &str,
    value: &Value,
) -> Result<guerite_lifecycle::NetworkAttachment, EngineError> {
    if !value.is_object() {
        return Err(EngineError::fatal(format!(
            "invalid Docker network attachment {network}: expected object"
        )));
    }
    let endpoint = DockerEndpointInspection::deserialize(value).map_err(|error| {
        EngineError::fatal(format!(
            "invalid Docker network attachment {network}: {error}"
        ))
    })?;
    let ipam = endpoint.ipam.unwrap_or_default();
    let links = endpoint.links.map(|links| match links {
        DockerEndpointLinks::Map(links) => links,
        DockerEndpointLinks::List(links) => links
            .into_iter()
            .map(|link| {
                let (name, alias) = link.split_once(':').unwrap_or((&link, &link));
                (name.to_owned(), alias.to_owned())
            })
            .collect(),
    });
    Ok(guerite_lifecycle::NetworkAttachment {
        network: network.to_owned(),
        aliases: endpoint.aliases,
        links,
        // Live endpoint addresses are not evidence of a requested static address.
        ipv4_address: ipam.ipv4_address,
        ipv6_address: ipam.ipv6_address,
        link_local_ips: ipam.link_local_ips.unwrap_or_default(),
        driver_opts: endpoint.driver_opts.unwrap_or_default(),
        mac_address: endpoint.mac_address.filter(|value| !value.is_empty()),
        priority: endpoint.priority,
    })
}

#[derive(Clone, Debug)]
struct MappedInspection {
    lifecycle: ContainerInspection,
    running: Option<bool>,
    health_status: Option<String>,
    started_at: Option<String>,
    links: Vec<String>,
}

#[allow(clippy::too_many_lines)]
fn map_container_inspection(raw: &Value) -> Result<MappedInspection, EngineError> {
    let root = raw.as_object().ok_or_else(|| {
        EngineError::fatal("invalid Docker container inspection: expected object")
    })?;
    let id = string_member(root, "Id")?.to_owned();
    let name = string_member(root, "Name")?
        .trim_start_matches('/')
        .to_owned();
    let image_id = root
        .get("Image")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let config = root
        .get("Config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let host_config = root
        .get("HostConfig")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let state = root.get("State").and_then(Value::as_object);
    let running = state
        .and_then(|state| state.get("Running"))
        .and_then(Value::as_bool);
    let health_status = state
        .and_then(|state| state.get("Health"))
        .and_then(Value::as_object)
        .and_then(|health| health.get("Status"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let started_at = state
        .and_then(|state| state.get("StartedAt"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let labels = config
        .get("Labels")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_owned())))
        .collect();
    let links = host_config
        .get("Links")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect();
    let image_reference = config
        .get("Image")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && !value.starts_with("sha256:"))
        .map(str::to_owned);
    let mounts = root
        .get("Mounts")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| EngineError::fatal(format!("invalid Docker Mounts shape: {error}")))?
        .unwrap_or_default();
    let networks = root
        .get("NetworkSettings")
        .and_then(|value| value.get("Networks"))
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .map(|(network, value)| map_network_attachment(network, value))
        .collect::<Result<Vec<_>, _>>()?;

    Ok(MappedInspection {
        lifecycle: ContainerInspection {
            id,
            name,
            image_id,
            image_reference,
            config,
            host_config,
            mounts,
            networks,
            labels,
            has_healthcheck: root
                .get("Config")
                .and_then(|config| config.get("Healthcheck"))
                .and_then(Value::as_object)
                .is_some_and(|healthcheck| !healthcheck.is_empty()),
        },
        running,
        health_status,
        started_at,
        links,
    })
}

fn map_scan_container(
    summary: &guerite_docker::ContainerSummary,
    inspection: &MappedInspection,
    image_tags: Vec<String>,
) -> Result<ScanContainer, EngineError> {
    if inspection.lifecycle.id != summary.id {
        return Err(EngineError::fatal(format!(
            "Docker inspect ID {} differs from listed ID {}",
            inspection.lifecycle.id, summary.id
        )));
    }
    let config_image = inspection
        .lifecycle
        .config
        .get("Image")
        .and_then(Value::as_str)
        .map(str::to_owned);
    Ok(ScanContainer {
        view: guerite_native::monitor::ContainerView {
            id: inspection.lifecycle.id.clone(),
            name: inspection.lifecycle.name.clone(),
            labels: inspection.lifecycle.labels.clone(),
            image_id: inspection.lifecycle.image_id.clone(),
            image_tags,
            config_image,
            links: inspection.links.clone(),
            running: inspection.running,
            running_inspection_failed: false,
            health_status: inspection.health_status.clone(),
            started_at: inspection.started_at.clone(),
        },
        running: inspection.running.unwrap_or(true),
        has_healthcheck: inspection.lifecycle.has_healthcheck,
    })
}

fn format_schedule_time(
    next: &guerite_schedule::ZonedClock,
    reference: &guerite_schedule::Clock,
) -> Result<String, ProductionError> {
    use chrono::DateTime;

    let next = DateTime::parse_from_rfc3339(&next.iso8601)
        .map_err(|error| ProductionError::Settings(error.to_string()))?;
    let reference = DateTime::from_timestamp(reference.unix_seconds, 0)
        .ok_or_else(|| ProductionError::Settings("startup clock is outside RFC 3339 range".into()))?
        .with_timezone(next.offset());
    let next_date = next.date_naive();
    let reference_date = reference.date_naive();
    let date = if next_date == reference_date {
        "today".to_owned()
    } else if next_date
        == reference_date
            .succ_opt()
            .expect("finite dates have a next day")
    {
        "tomorrow".to_owned()
    } else {
        next_date.to_string()
    };
    Ok(format!("{date} {}", next.format("%H:%M")))
}

fn string_member<'a>(
    object: &'a serde_json::Map<String, Value>,
    key: &str,
) -> Result<&'a str, EngineError> {
    object
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| EngineError::fatal(format!("Docker inspection missing string {key}")))
}

fn string_value<'a>(value: &'a Value, path: &[&str]) -> Option<&'a str> {
    let mut current = value;
    for part in path {
        current = current.as_object()?.get(*part)?;
    }
    current.as_str()
}

fn string_array(value: &Value, path: &[&str]) -> Option<Vec<String>> {
    let value = path
        .iter()
        .try_fold(value, |current, part| current.as_object()?.get(*part))?;
    value
        .as_array()?
        .iter()
        .map(|item| item.as_str().map(str::to_owned))
        .collect()
}

mod expected;
pub use expected::ExpectedTickReport;

#[cfg(test)]
mod tests;
