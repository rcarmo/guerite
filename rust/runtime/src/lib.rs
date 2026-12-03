//! Guerite native runtime composition shell.
//!
//! This crate composes settings, read-only Docker discovery, scheduling, event/HTTP
//! triggers, metrics, and cancellation. It deliberately does not claim to perform
//! container mutations: a runtime scanner must be explicitly wired and callers can
//! compile/run only this observation shell until lifecycle actions are complete.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use guerite_docker::{Client, ClientOptions, DockerError, EventOptions, ListOptions, ReadEngine};
use guerite_http_api::{
    CoalescedUpdateSignal, HttpApi, HttpApiConfig, MetricsSnapshot, MetricsStore, RunningServer,
    UpdateSink,
};
use guerite_native::monitor::ContainerView;
use guerite_native::{InvalidEnvironment, Settings};
use guerite_schedule::{Clock, ScheduleEntry, ScheduleSettings, Wakeup};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::fmt::time::ChronoUtc;

pub use guerite_native::monitor;
pub use guerite_state::MonitorState as NativeMonitorState;

/// Metrics and schedules produced by one read-only scan.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ScanReport {
    pub entries: Vec<ScheduleEntry>,
    pub metrics: MetricsSnapshot,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TriggerReason {
    HttpApi,
    DockerEvent,
    Schedule,
    Startup,
    Signal,
}

#[derive(Clone, Debug)]
pub struct ScanRequest {
    pub reason: TriggerReason,
    pub clock: Clock,
    /// Cooperative stop token for this scan. Adapters must observe it between
    /// externally visible steps and persist a mutation journal before setting
    /// `mutation_journaled`.
    pub cancellation: CancellationToken,
    pub mutation_journaled: Arc<std::sync::atomic::AtomicBool>,
}

impl ScanRequest {
    #[must_use]
    pub fn cancellation_requested(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    #[must_use]
    pub fn mutation_is_journaled(&self) -> bool {
        self.mutation_journaled
            .load(std::sync::atomic::Ordering::Acquire)
    }
}

/// The only lifecycle boundary owned by runtime supervision.
///
/// Implementations may perform read-only selection and schedule extraction, or a
/// later completed mutation scanner. They must return an error when integration is
/// incomplete; runtime never substitutes an empty scan.
#[async_trait]
pub trait Scanner: Send + Sync {
    async fn scan(&self, request: ScanRequest) -> Result<ScanReport, RuntimeError>;

    fn expected_poll_interval(&self) -> Option<Duration> {
        None
    }

    async fn expected_tick(&self, request: ScanRequest) -> Result<(), RuntimeError> {
        let _ = request;
        Ok(())
    }
}

/// Explicit connector permits private-socket tests and bounded retry policy checks.
#[async_trait]
pub trait DockerConnector: Send + Sync {
    async fn connect(&self, options: ClientOptions) -> Result<Client, DockerError>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RealDockerConnector;

#[async_trait]
impl DockerConnector for RealDockerConnector {
    async fn connect(&self, options: ClientOptions) -> Result<Client, DockerError> {
        Client::connect(options).await
    }
}

/// Injectable sleeper; runtime does not call wall-clock sleep directly in retry policy tests.
#[async_trait]
pub trait Sleeper: Send + Sync {
    async fn sleep(&self, duration: Duration);
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TokioSleeper;

#[async_trait]
impl Sleeper for TokioSleeper {
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

/// Time source used for loop decisions. It is injectable so sleep/trigger tests are finite.
#[derive(Clone, Debug)]
pub struct SystemClock {
    timezone: String,
}

impl SystemClock {
    #[must_use]
    pub fn new(timezone: impl Into<String>) -> Self {
        Self {
            timezone: timezone.into(),
        }
    }

    #[must_use]
    pub fn now(&self) -> Clock {
        Clock::new(chrono::Utc::now().timestamp(), self.timezone.clone())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error("invalid Docker options: {0}")]
    DockerConfiguration(#[from] DockerError),
    #[error("invalid environment: {0}")]
    Environment(#[from] InvalidEnvironment),
    #[error("Docker startup failed after {attempts} attempts: {source}")]
    DockerStartup {
        attempts: u64,
        #[source]
        source: DockerError,
    },
    #[error("scanner is not available: {0}")]
    ScannerUnavailable(String),
    #[error("scan failed: {0}")]
    Scan(String),
    #[error("HTTP API failed: {0}")]
    Http(#[from] std::io::Error),
    #[error("invalid HTTP port {0}")]
    HttpPort(i64),
    #[error("runtime arithmetic overflow")]
    ArithmeticOverflow,
    #[error("scheduler failed: {0}")]
    Schedule(#[from] guerite_schedule::ScheduleError),
    #[error("signal handling unavailable: {0}")]
    Signal(std::io::Error),
    #[error("production ScanEngine assembly is unavailable: {0}")]
    ProductionAssembly(String),
    #[error("invalid expected-container configuration: {0}")]
    ExpectedConfiguration(String),
    #[error("shutdown exceeded {seconds} seconds")]
    ShutdownTimeout { seconds: u64 },
    #[error("scanner stopped cooperatively before completing its journaled work")]
    ScanCancelled,
    #[error("scanner did not stop within {seconds} seconds; journaled={journaled}")]
    ScanStopTimeout { seconds: u64, journaled: bool },
}

/// Load the exact native Settings model from the process environment, preserving its fail-closed
/// non-Unicode behavior. Callers may use `load_settings_from` for injected environments.
pub fn load_settings() -> Result<Settings, RuntimeError> {
    guerite_native::load_settings().map_err(RuntimeError::from)
}

/// Validate all local startup configuration without connecting, binding, reading Docker
/// state, or invoking a scanner. Docker TLS environment is composed with the authoritative
/// native host so `--check` cannot approve a plaintext downgrade.
pub fn validate_configuration(settings: &Settings) -> Result<(), RuntimeError> {
    docker_client_options(settings)?;
    if let Err(error) = guerite_native::ExpectedContainersConfig::from_optional(
        settings.expected_containers.as_deref(),
    ) {
        return Err(RuntimeError::ExpectedConfiguration(error.to_string()));
    }
    if settings
        .expected_containers
        .as_deref()
        .is_some_and(|raw| !raw.trim().is_empty())
    {
        guerite_state::ExpectedStateStore::from_primary(&settings.state_file)
            .map_err(|error| RuntimeError::ExpectedConfiguration(error.to_string()))?;
    }
    if settings.http_api_enabled {
        u16::try_from(settings.http_api_port)
            .map_err(|_| RuntimeError::HttpPort(settings.http_api_port))?;
    }
    if settings.http_api_enabled && settings.http_api_host.is_empty() {
        return Err(RuntimeError::Scan("HTTP API host is empty".into()));
    }
    guerite_schedule::Clock::new(0, settings.timezone.clone())
        .in_timezone_or_utc()
        .map_err(RuntimeError::from)?;
    Ok(())
}

/// Exponential Docker startup retries matching Python: retries=max(0,n), backoff=max(1,s), cap 300s.
pub fn docker_client_options(settings: &Settings) -> Result<ClientOptions, RuntimeError> {
    ClientOptions::from_environment_with_host(&settings.docker_host).map_err(RuntimeError::from)
}

/// Testable equivalent of [`docker_client_options`] for an isolated environment map.
pub fn docker_client_options_from_map<I, K, V>(
    settings: &Settings,
    environment: I,
) -> Result<ClientOptions, RuntimeError>
where
    I: IntoIterator<Item = (K, V)>,
    K: Into<String>,
    V: Into<String>,
{
    let mut options = ClientOptions::from_environment_map(environment)?;
    options.host = settings.docker_host.clone();
    options.validate()?;
    Ok(options)
}

pub async fn connect_with_retry<C, S>(
    settings: &Settings,
    connector: &C,
    sleeper: &S,
) -> Result<Client, RuntimeError>
where
    C: DockerConnector,
    S: Sleeper,
{
    let retries = settings.docker_connect_retries.max(0) as u64;
    let backoff = settings.docker_connect_backoff_seconds.max(1) as u64;
    let options = docker_client_options(settings)?;
    let mut attempt = 0;
    loop {
        match connector.connect(options.clone()).await {
            Ok(client) => return Ok(client),
            Err(error) if attempt >= retries => {
                return Err(RuntimeError::DockerStartup {
                    attempts: attempt + 1,
                    source: error,
                });
            }
            Err(error) => {
                let exponent = 2_u64.saturating_pow(attempt.min(31) as u32);
                let delay = backoff.saturating_mul(exponent).min(300);
                tracing::warn!(
                    attempt = attempt + 1,
                    attempts = retries + 1,
                    delay_seconds = delay,
                    error = %error,
                    "Unable to connect to Docker; retrying"
                );
                sleeper.sleep(Duration::from_secs(delay)).await;
                attempt += 1;
            }
        }
    }
}

/// A real read-only Docker scanner. It is useful for supervision/scheduling only and does not
/// perform update/restart/recreate/health/prune notifications or state writes.
#[derive(Clone, Debug)]
pub struct ReadOnlyDockerScanner {
    client: Client,
    settings: Settings,
}

impl ReadOnlyDockerScanner {
    #[must_use]
    pub fn new(client: Client, settings: Settings) -> Self {
        Self { client, settings }
    }

    async fn summaries(&self) -> Result<Vec<guerite_docker::ContainerSummary>, RuntimeError> {
        let mut by_id = std::collections::BTreeMap::new();
        for label in [
            &self.settings.update_label,
            &self.settings.restart_label,
            &self.settings.recreate_label,
            &self.settings.health_label,
        ] {
            let values = self
                .client
                .list_containers(ListOptions::running().with_label(label))
                .await
                .map_err(|error| RuntimeError::Scan(error.to_string()))?;
            for summary in values {
                if summary.labels.contains_key(label) {
                    by_id.entry(summary.id.clone()).or_insert(summary);
                }
            }
        }
        let mut selected: Vec<_> = by_id.into_values().collect();
        if self.settings.scope.is_some() {
            selected.retain(|container| {
                container.labels.get(&self.settings.scope_label) == self.settings.scope.as_ref()
            });
        }
        if !self.settings.include_containers.is_empty() {
            selected.retain(|container| {
                display_name(container)
                    .is_some_and(|name| self.settings.include_containers.contains(name))
            });
        }
        if !self.settings.exclude_containers.is_empty() {
            selected.retain(|container| {
                display_name(container)
                    .is_none_or(|name| !self.settings.exclude_containers.contains(name))
            });
        }
        Ok(selected)
    }
}

fn display_name(summary: &guerite_docker::ContainerSummary) -> Option<&str> {
    summary
        .names
        .first()
        .map(|name| name.trim_start_matches('/'))
}

#[async_trait]
impl Scanner for ReadOnlyDockerScanner {
    async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
        let summaries = self.summaries().await?;
        let mut entries = Vec::new();
        for summary in summaries {
            let name = display_name(&summary).unwrap_or(&summary.id).to_owned();
            let container = ContainerView {
                id: summary.id,
                name: name.clone(),
                labels: summary.labels.clone(),
                image_id: (!summary.image_id.is_empty()).then_some(summary.image_id),
                config_image: (!summary.image.is_empty()).then_some(summary.image),
                ..ContainerView::default()
            };
            for label in [
                &self.settings.update_label,
                &self.settings.restart_label,
                &self.settings.recreate_label,
                &self.settings.health_label,
            ] {
                if let Some(expression) = container.labels.get(label) {
                    entries.push(ScheduleEntry {
                        name: name.clone(),
                        label: label.clone(),
                        expression: expression.clone(),
                    });
                }
            }
        }
        Ok(ScanReport {
            metrics: MetricsSnapshot {
                scans_total: 1,
                containers_scanned: entries
                    .iter()
                    .map(|entry| &entry.name)
                    .collect::<std::collections::BTreeSet<_>>()
                    .len() as u64,
                ..MetricsSnapshot::default()
            },
            entries,
        })
    }
}

/// Coalesced runtime triggers. A trigger source never owns scanner control flow.
#[derive(Clone, Debug)]
pub struct RuntimeTriggers {
    http: Arc<CoalescedUpdateSignal>,
    docker: Arc<CoalescedUpdateSignal>,
}

impl Default for RuntimeTriggers {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeTriggers {
    #[must_use]
    pub fn new() -> Self {
        Self {
            http: Arc::new(CoalescedUpdateSignal::new()),
            docker: Arc::new(CoalescedUpdateSignal::new()),
        }
    }

    #[must_use]
    pub fn http_sink(&self) -> Arc<CoalescedUpdateSignal> {
        Arc::clone(&self.http)
    }

    #[must_use]
    pub fn docker_sink(&self) -> Arc<CoalescedUpdateSignal> {
        Arc::clone(&self.docker)
    }

    pub fn trigger_docker(&self) {
        self.docker.trigger();
    }

    async fn reason(&self, wake: impl Future<Output = ()>) -> TriggerReason {
        // HTTP update requests retain Python's priority over Docker events when both
        // arrive while a scan is running. The pre-check also prevents `select!`'s
        // randomized ready-branch choice from making the policy nondeterministic.
        if self.http.take_pending() {
            self.docker.take_pending();
            return TriggerReason::HttpApi;
        }
        if self.docker.take_pending() {
            return TriggerReason::DockerEvent;
        }
        tokio::select! {
            biased;
            () = self.http.wait() => {
                self.docker.take_pending();
                TriggerReason::HttpApi
            },
            () = self.docker.wait() => {
                if self.http.take_pending() {
                    TriggerReason::HttpApi
                } else {
                    TriggerReason::DockerEvent
                }
            },
            () = wake => TriggerReason::Schedule,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventObservation {
    pub container_id: Option<String>,
    pub display_name: String,
    pub base_name: String,
    pub action: Option<String>,
    pub clock: Clock,
}

/// Production state/action-cooldown seam for Docker events. The default compatibility
/// gate permits every policy-monitored event; real assembly should supply the actual
/// `MonitorState` gate because Python consults `_action_allowed` before waking.
#[async_trait]
pub trait EventGate: Send + Sync {
    async fn allows(&self, observation: &EventObservation) -> bool;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct AllowAllEvents;

#[async_trait]
impl EventGate for AllowAllEvents {
    async fn allows(&self, _observation: &EventObservation) -> bool {
        true
    }
}

fn event_observation(event: &guerite_docker::DockerEvent, timezone: &str) -> EventObservation {
    let display = event
        .actor
        .attributes
        .get("name")
        .or_else(|| event.actor.attributes.get("container"))
        .or_else(|| event.actor.attributes.get("com.docker.compose.service"))
        .cloned()
        .or_else(|| event.id.clone())
        .unwrap_or_else(|| "unknown".into());
    let raw_name = display.rsplit('/').next().unwrap_or(&display).to_owned();
    EventObservation {
        container_id: event.id.clone(),
        display_name: display,
        base_name: guerite_native::monitor::strip_guerite_suffix(&raw_name),
        action: event.action.clone(),
        clock: Clock::new(chrono::Utc::now().timestamp(), timezone),
    }
}

/// Start the Docker event supervision loop. It never mutates containers and only
/// triggers one coalesced runtime wake for monitored, cooldown-allowed events.
pub fn spawn_event_listener(
    client: Client,
    settings: Settings,
    triggers: RuntimeTriggers,
    cancellation: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    spawn_event_listener_with_gate(
        client,
        settings,
        triggers,
        cancellation,
        Arc::new(AllowAllEvents),
    )
}

pub fn spawn_event_listener_with_gate(
    client: Client,
    settings: Settings,
    triggers: RuntimeTriggers,
    cancellation: CancellationToken,
    gate: Arc<dyn EventGate>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut backoff_seconds = 5_u64;
        loop {
            if cancellation.is_cancelled() {
                return;
            }
            let mut stream = client.events(EventOptions::default(), cancellation.clone());
            while let Some(item) = stream.next().await {
                match item {
                    Ok(event) => {
                        backoff_seconds = 5;
                        let observation = event_observation(&event, &settings.timezone);
                        let native = guerite_native::monitor::DockerEvent {
                            event_type: event.event_type,
                            action: event.action,
                            actor: guerite_native::monitor::DockerEventActor {
                                attributes: event
                                    .actor
                                    .attributes
                                    .into_iter()
                                    .map(|(name, value)| (name, serde_json::Value::String(value)))
                                    .collect(),
                            },
                        };
                        if guerite_native::monitor::is_monitored_event(&native, &settings)
                            && gate.allows(&observation).await
                        {
                            triggers.trigger_docker();
                        }
                    }
                    Err(error) => {
                        tracing::warn!(%error, "Docker event stream error");
                        break;
                    }
                }
                if cancellation.is_cancelled() {
                    return;
                }
            }
            tokio::select! {
                () = cancellation.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(backoff_seconds)) => {}
            }
            backoff_seconds = (backoff_seconds * 2).min(60);
        }
    })
}

/// Production-owned mutable state handshake. Implementations own `MonitorState`,
/// recovery files, and any locks behind their scanner; runtime only asks for a final flush.
#[async_trait]
pub trait RuntimeState: Send + Sync {
    async fn persist_shutdown(&self) -> Result<(), RuntimeError>;
}

/// Inputs handed to the sibling `rust/production` adapter. They deliberately exclude
/// process-global lookup and let the adapter share runtime triggers/metrics/state.
#[derive(Clone, Debug)]
pub struct AssemblyContext {
    pub settings: Settings,
    pub triggers: RuntimeTriggers,
    pub metrics: MetricsStore,
    pub cancellation: CancellationToken,
}

/// Complete production output. An absent lifecycle scanner is an error, never fallback behavior.
#[derive(Clone)]
pub struct ProductionAssembly<S> {
    pub scanner: Arc<S>,
    pub event_client: Option<Client>,
    pub state: Option<Arc<dyn RuntimeState>>,
    pub event_gate: Option<Arc<dyn EventGate>>,
}

/// Implemented by `rust/production`; this crate does not depend on that sibling until linked.
#[async_trait]
pub trait RuntimeFactory: Send + Sync {
    type Scanner: Scanner + 'static;
    async fn assemble(
        &self,
        context: AssemblyContext,
    ) -> Result<ProductionAssembly<Self::Scanner>, RuntimeError>;
}

pub struct Runtime<S> {
    settings: Settings,
    scanner: Arc<S>,
    state: Option<Arc<dyn RuntimeState>>,
    clock: SystemClock,
    triggers: RuntimeTriggers,
    metrics: MetricsStore,
    cancellation: CancellationToken,
    http_server: Option<RunningServer>,
    signal_task: Option<JoinHandle<Result<(), RuntimeError>>>,
    event_task: Option<JoinHandle<()>>,
    shutdown_timeout: Duration,
}

impl<S> std::fmt::Debug for Runtime<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Runtime")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl<S> Runtime<S>
where
    S: Scanner + 'static,
{
    pub async fn new(settings: Settings, scanner: S) -> Result<Self, RuntimeError> {
        Self::from_parts(settings, Arc::new(scanner), None, None, None).await
    }

    /// Assemble through the future `rust/production` adapter. The factory must
    /// provide the real scanner; runtime never falls back to read-only/no-op behavior.
    pub async fn from_factory<F>(factory: &F) -> Result<Self, RuntimeError>
    where
        F: RuntimeFactory<Scanner = S>,
    {
        let settings = load_settings()?;
        validate_configuration(&settings)?;
        let triggers = RuntimeTriggers::new();
        let metrics = MetricsStore::default();
        let cancellation = CancellationToken::new();
        let context = AssemblyContext {
            settings: settings.clone(),
            triggers: triggers.clone(),
            metrics: metrics.clone(),
            cancellation: cancellation.clone(),
        };
        let assembly = factory.assemble(context).await?;
        Self::from_parts_with_handles(
            settings,
            assembly.scanner,
            assembly.state,
            assembly.event_client,
            assembly.event_gate,
            triggers,
            metrics,
            cancellation,
        )
        .await
    }

    async fn from_parts(
        settings: Settings,
        scanner: Arc<S>,
        state: Option<Arc<dyn RuntimeState>>,
        event_client: Option<Client>,
        event_gate: Option<Arc<dyn EventGate>>,
    ) -> Result<Self, RuntimeError> {
        let triggers = RuntimeTriggers::new();
        let metrics = MetricsStore::default();
        let cancellation = CancellationToken::new();
        Self::from_parts_with_handles(
            settings,
            scanner,
            state,
            event_client,
            event_gate,
            triggers,
            metrics,
            cancellation,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn from_parts_with_handles(
        settings: Settings,
        scanner: Arc<S>,
        state: Option<Arc<dyn RuntimeState>>,
        event_client: Option<Client>,
        event_gate: Option<Arc<dyn EventGate>>,
        triggers: RuntimeTriggers,
        metrics: MetricsStore,
        cancellation: CancellationToken,
    ) -> Result<Self, RuntimeError> {
        validate_configuration(&settings)?;
        let clock = SystemClock::new(settings.timezone.clone());
        let mut runtime = Self {
            settings,
            scanner,
            state,
            clock,
            triggers,
            metrics,
            cancellation,
            http_server: None,
            signal_task: None,
            event_task: None,
            shutdown_timeout: Duration::from_secs(5),
        };
        if let Err(error) = runtime.start_http().await {
            runtime.cancellation.cancel();
            if let Some(state) = &runtime.state {
                let flush =
                    tokio::time::timeout(runtime.shutdown_timeout, state.persist_shutdown()).await;
                match flush {
                    Err(cleanup) => {
                        tracing::warn!(%cleanup, "state cleanup after HTTP startup failure timed out")
                    }
                    Ok(Err(cleanup)) => {
                        tracing::warn!(%cleanup, "state cleanup after HTTP startup failure failed")
                    }
                    Ok(Ok(())) => {}
                }
            }
            return Err(error);
        }
        if let Some(client) = event_client {
            runtime.event_task = Some(spawn_event_listener_with_gate(
                client,
                runtime.settings.clone(),
                runtime.triggers.clone(),
                runtime.cancellation.clone(),
                event_gate.unwrap_or_else(|| Arc::new(AllowAllEvents)),
            ));
        }
        Ok(runtime)
    }

    #[must_use]
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    #[must_use]
    pub fn triggers(&self) -> RuntimeTriggers {
        self.triggers.clone()
    }

    #[must_use]
    pub fn metrics(&self) -> MetricsStore {
        self.metrics.clone()
    }

    async fn start_http(&mut self) -> Result<(), RuntimeError> {
        let port = if self.settings.http_api_enabled {
            u16::try_from(self.settings.http_api_port)
                .map_err(|_| RuntimeError::HttpPort(self.settings.http_api_port))?
        } else {
            0
        };
        let config = HttpApiConfig {
            enabled: self.settings.http_api_enabled,
            host: self.settings.http_api_host.clone(),
            port,
            bearer_token: self.settings.http_api_token.clone(),
            metrics_enabled: self.settings.http_api_metrics,
        };
        self.http_server = HttpApi::new(
            config,
            self.triggers.http_sink(),
            Arc::new(self.metrics.clone()),
        )
        .start()
        .await?;
        Ok(())
    }

    /// Run startup + one scan, and continue only when not configured for run-once.
    ///
    /// This is an observation/supervision shell. A scanner implementation must own
    /// and implement the requested behavior; no empty/no-op scanner is provided.
    pub async fn run(&mut self) -> Result<(), RuntimeError> {
        if let Err(error) = self.start_signal_listener() {
            let cleanup = self.shutdown().await;
            if let Err(cleanup) = cleanup {
                tracing::warn!(%cleanup, "runtime cleanup after signal setup failure failed");
            }
            return Err(error);
        }
        let result = self.run_loop().await;
        if result.is_err() {
            let cleanup = self.shutdown().await;
            if let Err(cleanup) = cleanup {
                tracing::warn!(%cleanup, "runtime cleanup after failure failed");
            }
        }
        result
    }

    fn start_signal_listener(&mut self) -> Result<(), RuntimeError> {
        if self.signal_task.is_none() {
            let cancellation = self.cancellation.clone();
            self.signal_task = Some(spawn_signal_listener(cancellation)?);
        }
        Ok(())
    }

    async fn run_loop(&mut self) -> Result<(), RuntimeError> {
        tracing::info!("Starting Guerite");
        if self.cancellation.is_cancelled() {
            return Ok(());
        }
        let mut reason = TriggerReason::Startup;
        let expected_interval = self.scanner.expected_poll_interval();
        let mut expected_next =
            expected_interval.map(|interval| tokio::time::Instant::now() + interval);
        loop {
            let clock = self.clock.now();
            let report = match self.scan_once(reason.clone(), clock.clone()).await {
                Ok(report) => report,
                Err(RuntimeError::ScanCancelled) if self.cancellation.is_cancelled() => {
                    return Ok(());
                }
                Err(error) => return Err(error),
            };
            self.metrics.set(report.metrics);
            if self.settings.run_once {
                tracing::info!("Run-once enabled; exiting after single cycle");
                return Ok(());
            }

            let wakeup = guerite_schedule::next_wakeup(
                &report.entries,
                &clock,
                &ScheduleSettings::default(),
            )?;
            let delay = wake_delay(&wakeup, self.clock.now())?;
            tracing::info!(next = %wakeup.clock.iso8601, sleep_seconds = delay.as_secs(), "Next check");
            reason = loop {
                let remaining = wake_delay(&wakeup, self.clock.now())?;
                tokio::select! {
                    biased;
                    () = self.cancellation.cancelled() => return Ok(()),
                    () = async {
                        if let Some(due) = expected_next {
                            tokio::time::sleep_until(due).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {
                        let request = ScanRequest {
                            reason: TriggerReason::Schedule,
                            clock: self.clock.now(),
                            cancellation: self.cancellation.clone(),
                            mutation_journaled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                        };
                        tokio::select! {
                            biased;
                            () = self.cancellation.cancelled() => return Ok(()),
                            result = self.scanner.expected_tick(request) => result?,
                        }
                        if let (Some(interval), Some(previous)) =
                            (expected_interval, expected_next.take())
                        {
                            let now = tokio::time::Instant::now();
                            let next = previous + interval;
                            expected_next = Some(if next <= now { now + interval } else { next });
                        }
                    }
                    reason = self.triggers.reason(tokio::time::sleep(remaining)) => break reason,
                }
            };
        }
    }

    async fn scan_once(
        &self,
        reason: TriggerReason,
        clock: Clock,
    ) -> Result<ScanReport, RuntimeError> {
        if self.cancellation.is_cancelled() {
            return Err(RuntimeError::ScanCancelled);
        }
        let journaled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let scanner = self.scanner.clone();
        let cancellation = self.cancellation.clone();
        let request = ScanRequest {
            reason,
            clock,
            cancellation: cancellation.clone(),
            mutation_journaled: journaled.clone(),
        };
        let mut scan = tokio::spawn(async move { scanner.scan(request).await });
        tokio::select! {
            joined = &mut scan => joined
                .map_err(|error| RuntimeError::Scan(format!("scan task failed: {error}")))?,
            () = cancellation.cancelled() => {
                // A scan may currently be between or inside externally visible Docker steps.
                // Aborting after a supervision timeout can orphan an ordinary swap or state save.
                // Cancellation is observed cooperatively between scan actions; once in flight, the
                // operation is allowed to reach a terminal journaled/non-journaled outcome.
                match tokio::time::timeout(self.shutdown_timeout, &mut scan).await {
                    Ok(joined) => joined
                        .map_err(|error| RuntimeError::Scan(format!("scan task failed: {error}")))?,
                    Err(_) => {
                        tracing::warn!(
                            journaled = journaled.load(std::sync::atomic::Ordering::Acquire),
                            "scan exceeded the graceful deadline; awaiting terminal completion"
                        );
                        scan.await
                            .map_err(|error| RuntimeError::Scan(format!("scan task failed: {error}")))?
                    }
                }
            }
        }
    }

    #[must_use]
    pub fn http_local_addr(&self) -> Option<std::net::SocketAddr> {
        self.http_server.as_ref().map(RunningServer::local_addr)
    }

    pub async fn shutdown(&mut self) -> Result<(), RuntimeError> {
        self.cancellation.cancel();
        let mut first_error = Self::await_background(
            self.shutdown_timeout,
            &mut self.event_task,
            "Docker event listener",
        )
        .await
        .err();
        if let Err(error) = Self::await_background_result(
            self.shutdown_timeout,
            &mut self.signal_task,
            "signal listener",
        )
        .await
        {
            first_error.get_or_insert(error);
        }
        if let Some(state) = &self.state {
            let result = tokio::time::timeout(self.shutdown_timeout, state.persist_shutdown())
                .await
                .map_err(|_| RuntimeError::ShutdownTimeout {
                    seconds: self.shutdown_timeout.as_secs(),
                })
                .and_then(|result| result);
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
        }
        if let Some(server) = self.http_server.take()
            && let Err(error) = tokio::time::timeout(self.shutdown_timeout, server.shutdown())
                .await
                .map_err(|_| RuntimeError::ShutdownTimeout {
                    seconds: self.shutdown_timeout.as_secs(),
                })
                .and_then(|result| result.map_err(RuntimeError::from))
        {
            first_error.get_or_insert(error);
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn await_background(
        shutdown_timeout: Duration,
        task: &mut Option<JoinHandle<()>>,
        name: &str,
    ) -> Result<(), RuntimeError> {
        let Some(mut task) = task.take() else {
            return Ok(());
        };
        match tokio::time::timeout(shutdown_timeout, &mut task).await {
            Ok(result) => {
                result.map_err(|error| RuntimeError::Scan(format!("{name} task failed: {error}")))
            }
            Err(_) => {
                task.abort();
                let _ = task.await;
                Err(RuntimeError::ShutdownTimeout {
                    seconds: shutdown_timeout.as_secs(),
                })
            }
        }
    }

    async fn await_background_result(
        shutdown_timeout: Duration,
        task: &mut Option<JoinHandle<Result<(), RuntimeError>>>,
        name: &str,
    ) -> Result<(), RuntimeError> {
        let Some(task) = task.take() else {
            return Ok(());
        };
        let mut task = task;
        match tokio::time::timeout(shutdown_timeout, &mut task).await {
            Ok(joined) => joined
                .map_err(|error| RuntimeError::Scan(format!("{name} task failed: {error}")))?,
            Err(_) => {
                task.abort();
                let _ = task.await;
                Err(RuntimeError::ShutdownTimeout {
                    seconds: shutdown_timeout.as_secs(),
                })
            }
        }
    }
}

fn wake_delay(wakeup: &Wakeup, now: Clock) -> Result<Duration, RuntimeError> {
    let remaining = wakeup.clock.unix_seconds.saturating_sub(now.unix_seconds);
    let seconds = u64::try_from(remaining.max(1)).map_err(|_| RuntimeError::ArithmeticOverflow)?;
    Ok(Duration::from_secs(seconds))
}

/// Configure a UTC timestamp and level-filtered tracing subscriber for production composition.
pub fn init_logging(level: &str) -> Result<(), RuntimeError> {
    use tracing_subscriber::filter::LevelFilter;
    use tracing_subscriber::prelude::*;

    let filter = match level.trim().to_ascii_uppercase().as_str() {
        "TRACE" => LevelFilter::TRACE,
        "DEBUG" => LevelFilter::DEBUG,
        "INFO" => LevelFilter::INFO,
        "WARN" | "WARNING" => LevelFilter::WARN,
        "ERROR" => LevelFilter::ERROR,
        "OFF" => LevelFilter::OFF,
        _ => LevelFilter::INFO,
    };
    let subscriber = tracing_subscriber::registry().with(filter).with(
        tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_timer(ChronoUtc::rfc_3339()),
    );
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|error| RuntimeError::Scan(format!("logging initialization failed: {error}")))
}

fn spawn_signal_listener(
    cancellation: CancellationToken,
) -> Result<JoinHandle<Result<(), RuntimeError>>, RuntimeError> {
    #[cfg(unix)]
    let (mut interrupt, mut terminate) = {
        use tokio::signal::unix::{SignalKind, signal};
        (
            signal(SignalKind::interrupt()).map_err(RuntimeError::Signal)?,
            signal(SignalKind::terminate()).map_err(RuntimeError::Signal)?,
        )
    };
    Ok(tokio::spawn(async move {
        #[cfg(unix)]
        tokio::select! {
            biased;
            () = cancellation.cancelled() => Ok(()),
            _ = interrupt.recv() => {
                cancellation.cancel();
                Ok(())
            }
            _ = terminate.recv() => {
                cancellation.cancel();
                Ok(())
            }
        }
        #[cfg(not(unix))]
        {
            tokio::select! {
                () = cancellation.cancelled() => Ok(()),
                result = tokio::signal::ctrl_c() => result.map_err(RuntimeError::Signal).map(|()| cancellation.cancel()),
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct RecordingSleeper(Mutex<Vec<Duration>>);

    #[async_trait]
    impl Sleeper for RecordingSleeper {
        async fn sleep(&self, duration: Duration) {
            self.0.lock().unwrap().push(duration);
        }
    }

    struct FailingConnector {
        attempts: AtomicUsize,
        failures: usize,
    }

    #[async_trait]
    impl DockerConnector for FailingConnector {
        async fn connect(&self, options: ClientOptions) -> Result<Client, DockerError> {
            let _ = self.attempts.fetch_add(1, Ordering::SeqCst);
            let _ = options;
            assert!(self.failures > 0);
            Err(DockerError::configuration(
                guerite_docker::ConfigurationProblem::InvalidAddress,
            ))
        }
    }

    #[test]
    fn retry_backoff_matches_python_cap() {
        fn delay(backoff: u64, attempt: u64) -> u64 {
            backoff
                .saturating_mul(2_u64.saturating_pow(attempt.min(31) as u32))
                .min(300)
        }
        assert_eq!(delay(5, 0), 5);
        assert_eq!(delay(5, 1), 10);
        assert_eq!(delay(200, 2), 300);
    }

    #[tokio::test]
    async fn retry_policy_attempts_once_plus_retries() {
        let connector = FailingConnector {
            attempts: AtomicUsize::new(0),
            failures: 10,
        };
        let sleeper = RecordingSleeper::default();
        let settings = Settings {
            docker_connect_retries: 2,
            docker_connect_backoff_seconds: 3,
            docker_host: "tcp://127.0.0.1:9".into(),
            ..Settings::default()
        };
        let error = connect_with_retry(&settings, &connector, &sleeper)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            RuntimeError::DockerStartup { attempts: 3, .. }
        ));
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 3);
        assert_eq!(
            *sleeper.0.lock().unwrap(),
            vec![Duration::from_secs(3), Duration::from_secs(6)]
        );
    }

    #[tokio::test]
    async fn trigger_precedence_is_http_then_docker() {
        let triggers = RuntimeTriggers::new();
        triggers.docker_sink().trigger();
        triggers.http_sink().trigger();
        let reason = triggers.reason(std::future::pending()).await;
        assert_eq!(reason, TriggerReason::HttpApi);
        assert!(!triggers.docker_sink().is_pending());
    }

    #[test]
    fn docker_options_retain_tls_environment_but_authoritative_host() {
        let settings = Settings {
            docker_host: "https://docker.internal:2376".into(),
            ..Settings::default()
        };
        let options = docker_client_options_from_map(
            &settings,
            [
                ("DOCKER_HOST", "tcp://plaintext.example:2375"),
                ("DOCKER_CERT_PATH", "/fixture/docker-certs"),
                ("DOCKER_TLS_VERIFY", "1"),
            ],
        )
        .unwrap();
        assert_eq!(options.host, settings.docker_host);
        assert!(options.tls.is_some());
        assert_eq!(options.tls_verify, Some(true));
    }

    #[test]
    fn configuration_check_rejects_invalid_http_port_without_io() {
        let settings = Settings {
            http_api_enabled: true,
            http_api_port: 70_000,
            ..Settings::default()
        };
        assert!(matches!(
            validate_configuration(&settings),
            Err(RuntimeError::HttpPort(70_000))
        ));
    }

    #[tokio::test]
    async fn pre_cancelled_runtime_does_not_scan() {
        struct CountingScanner(Arc<AtomicUsize>);
        #[async_trait]
        impl Scanner for CountingScanner {
            async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(ScanReport::default())
            }
        }
        let scans = Arc::new(AtomicUsize::new(0));
        let mut runtime = Runtime::new(Settings::default(), CountingScanner(scans.clone()))
            .await
            .unwrap();
        runtime.cancellation_token().cancel();
        runtime.run().await.unwrap();
        assert_eq!(scans.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn stuck_unjournaled_scanner_finishes_after_grace_without_being_dropped() {
        #[derive(Clone)]
        struct StuckScanner(Arc<AtomicBool>);
        #[async_trait]
        impl Scanner for StuckScanner {
            async fn scan(&self, request: ScanRequest) -> Result<ScanReport, RuntimeError> {
                request.cancellation.cancelled().await;
                tokio::time::sleep(Duration::from_millis(40)).await;
                self.0.store(true, Ordering::Release);
                Ok(ScanReport::default())
            }
        }
        let finished = Arc::new(AtomicBool::new(false));
        let mut runtime = Runtime::new(Settings::default(), StuckScanner(finished.clone()))
            .await
            .unwrap();
        runtime.shutdown_timeout = Duration::from_millis(10);
        let cancellation = runtime.cancellation_token();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(2)).await;
            cancellation.cancel();
        });
        runtime.run().await.unwrap();
        assert!(finished.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn journaled_scanner_is_not_aborted_after_bounded_grace() {
        #[derive(Clone)]
        struct StuckScanner(Arc<AtomicBool>);
        #[async_trait]
        impl Scanner for StuckScanner {
            async fn scan(&self, request: ScanRequest) -> Result<ScanReport, RuntimeError> {
                request
                    .mutation_journaled
                    .store(true, std::sync::atomic::Ordering::Release);
                request.cancellation.cancelled().await;
                tokio::time::sleep(Duration::from_millis(40)).await;
                self.0.store(true, Ordering::Release);
                Ok(ScanReport::default())
            }
        }
        let finished = Arc::new(AtomicBool::new(false));
        let mut runtime = Runtime::new(Settings::default(), StuckScanner(finished.clone()))
            .await
            .unwrap();
        runtime.shutdown_timeout = Duration::from_millis(10);
        let cancellation = runtime.cancellation_token();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(2)).await;
            cancellation.cancel();
        });
        runtime.run().await.unwrap();
        assert!(finished.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn cancellation_during_scan_is_observed_without_an_extra_scan() {
        struct SlowScanner(Arc<AtomicUsize>);
        #[async_trait]
        impl Scanner for SlowScanner {
            async fn scan(&self, request: ScanRequest) -> Result<ScanReport, RuntimeError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                if request.reason == TriggerReason::Startup {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Ok(ScanReport::default())
            }
        }
        let scans = Arc::new(AtomicUsize::new(0));
        let mut runtime = Runtime::new(Settings::default(), SlowScanner(scans.clone()))
            .await
            .unwrap();
        let cancellation = runtime.cancellation_token();
        let canceller = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            cancellation.cancel();
        });
        runtime.run().await.unwrap();
        canceller.await.unwrap();
        assert_eq!(scans.load(Ordering::SeqCst), 1);
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn run_once_performs_exactly_one_scan_even_with_pending_triggers() {
        struct CountingScanner(Arc<AtomicUsize>);
        #[async_trait]
        impl Scanner for CountingScanner {
            async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(ScanReport::default())
            }
        }
        let scans = Arc::new(AtomicUsize::new(0));
        let mut runtime = Runtime::new(
            Settings {
                run_once: true,
                ..Settings::default()
            },
            CountingScanner(scans.clone()),
        )
        .await
        .unwrap();
        runtime.triggers().http_sink().trigger();
        runtime.run().await.unwrap();
        assert_eq!(scans.load(Ordering::SeqCst), 1);
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_attempts_state_flush_but_is_bounded() {
        struct NoopScanner;
        #[async_trait]
        impl Scanner for NoopScanner {
            async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
                Ok(ScanReport::default())
            }
        }
        struct SlowState;
        #[async_trait]
        impl RuntimeState for SlowState {
            async fn persist_shutdown(&self) -> Result<(), RuntimeError> {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(())
            }
        }
        let mut runtime = Runtime::from_parts(
            Settings::default(),
            Arc::new(NoopScanner),
            Some(Arc::new(SlowState)),
            None,
            None,
        )
        .await
        .unwrap();
        runtime.shutdown_timeout = Duration::from_millis(5);
        let error = runtime.shutdown().await.unwrap_err();
        assert!(matches!(error, RuntimeError::ShutdownTimeout { .. }));
    }

    #[tokio::test]
    async fn scheduler_fallback_fails_closed_on_scanner_error() {
        struct BrokenScanner;
        #[async_trait]
        impl Scanner for BrokenScanner {
            async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
                Err(RuntimeError::ScannerUnavailable("not integrated".into()))
            }
        }
        let mut runtime = Runtime::new(Settings::default(), BrokenScanner)
            .await
            .unwrap();
        let error = runtime.run().await.unwrap_err();
        assert!(matches!(error, RuntimeError::ScannerUnavailable(_)));
        runtime.shutdown().await.unwrap();
    }
}
