//! Native production assembly for the Guerite binary.
//!
//! This crate owns only composition. Production scanning, Docker, lifecycle, effects, and runtime
//! behavior stay in their reviewed sibling crates. One `MonitorState` is owned here and passed by
//! mutable reference through `Scan`; all persistence uses one shared `StateStore` schema.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use guerite_effects::EffectsService;
use guerite_http_api::MetricsSnapshot;
use guerite_production::{ProductionPaths, ProductionScanEngine};
use guerite_runtime::{
    AssemblyContext, DockerConnector, EventGate, EventObservation, ProductionAssembly,
    RealDockerConnector, RuntimeError, RuntimeFactory, RuntimeState, ScanReport as RuntimeReport,
    ScanRequest, Scanner, Sleeper, TokioSleeper, connect_with_retry,
};
use guerite_scan::{Scan, ScanState};
use guerite_state::{ExpectedJournal, ExpectedStateStore, LoadIssueKind, StateFile, StateStore};
use tokio::sync::Mutex;

#[derive(Clone, Debug)]
pub struct NativeRuntimeFactory<C = RealDockerConnector, S = TokioSleeper> {
    connector: C,
    sleeper: S,
}

impl Default for NativeRuntimeFactory {
    fn default() -> Self {
        Self::new(RealDockerConnector, TokioSleeper)
    }
}

impl<C, S> NativeRuntimeFactory<C, S> {
    #[must_use]
    pub const fn new(connector: C, sleeper: S) -> Self {
        Self { connector, sleeper }
    }
}

#[derive(Clone)]
pub struct ProductionScanner {
    engine: Arc<ProductionScanEngine>,
    settings: guerite_native::Settings,
    state: Arc<Mutex<OwnedRuntimeState>>,
    hostname: String,
    expected: Option<ExpectedRuntime>,
    expected_started: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Debug)]
struct OwnedRuntimeState {
    scan: ScanState,
    expected: ExpectedJournal,
}

#[derive(Clone, Debug)]
struct ExpectedRuntime {
    config: guerite_native::ExpectedContainersConfig,
    store: ExpectedStateStore,
    disabled: Arc<std::sync::atomic::AtomicBool>,
}

impl fmt::Debug for ProductionScanner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProductionScanner")
            .field("settings", &self.settings)
            .field("engine", &self.engine)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Scanner for ProductionScanner {
    async fn scan(&self, request: ScanRequest) -> Result<RuntimeReport, RuntimeError> {
        let now = DateTime::from_timestamp(request.clock.unix_seconds, 0)
            .ok_or_else(|| RuntimeError::Scan("scan clock is outside RFC 3339 range".into()))?;
        let mut state = self.state.lock().await;
        if request.cancellation_requested() {
            return Err(RuntimeError::ScanCancelled);
        }
        let cancellation = request.cancellation.clone();
        let scan_engine = self.engine.for_scan();
        let report = Scan::new(
            &scan_engine,
            &self.settings,
            &mut state.scan,
            now,
            self.hostname.clone(),
        )
        .with_cancellation(cancellation.clone())
        .run_once()
        .await
        .map_err(|error| {
            if cancellation.is_cancelled() && error.recoverable {
                RuntimeError::ScanCancelled
            } else {
                RuntimeError::Scan(error.message)
            }
        })?;
        drop(scan_engine);
        for event in &report.trace {
            match event {
                guerite_scan::TraceEvent::DiscoveryFailed { label, .. } => {
                    tracing::warn!(%label, "Docker container discovery failed");
                }
                guerite_scan::TraceEvent::EffectFailed { stage, recoverable } => {
                    // Trace details may contain arbitrary text from Docker or a hook.
                    tracing::warn!(%stage, recoverable, "monitor operation failed");
                }
                _ => {}
            }
        }
        if self
            .expected_started
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_ok()
        {
            self.reconcile_expected_locked(&mut state, request.clock, request.cancellation.clone())
                .await;
        }
        drop(state);
        Ok(RuntimeReport {
            entries: report.schedules,
            metrics: MetricsSnapshot {
                scans_total: report.metrics.scans_total,
                scans_skipped: report.metrics.scans_skipped,
                containers_scanned: report.metrics.containers_scanned,
                containers_updated: report.metrics.containers_updated,
                containers_failed: report.metrics.containers_failed,
            },
        })
    }

    fn expected_poll_interval(&self) -> Option<std::time::Duration> {
        self.expected
            .as_ref()
            .map(|expected| expected.config.poll_interval())
    }

    async fn expected_tick(&self, request: ScanRequest) -> Result<(), RuntimeError> {
        let mut state = self.state.lock().await;
        self.reconcile_expected_locked(&mut state, request.clock, request.cancellation)
            .await;
        drop(state);
        Ok(())
    }
}

impl ProductionScanner {
    async fn reconcile_expected_locked(
        &self,
        state: &mut OwnedRuntimeState,
        clock: guerite_schedule::Clock,
        cancellation: tokio_util::sync::CancellationToken,
    ) {
        let Some(expected) = &self.expected else {
            return;
        };
        if expected.disabled.load(Ordering::Acquire) {
            return;
        }
        if self
            .try_reconcile_expected(expected, state, clock, cancellation)
            .await
            .is_err()
        {
            expected.disabled.store(true, Ordering::Release);
            tracing::error!(
                path = %expected.store.path().display(),
                "expected-container monitoring disabled after a reconciliation error; ordinary monitoring will continue"
            );
        }
    }

    async fn try_reconcile_expected(
        &self,
        expected: &ExpectedRuntime,
        state: &mut OwnedRuntimeState,
        clock: guerite_schedule::Clock,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> Result<(), RuntimeError> {
        let now = chrono::DateTime::from_timestamp(clock.unix_seconds, 0)
            .ok_or_else(|| RuntimeError::Scan("expected clock is outside RFC 3339 range".into()))?;
        let report = self
            .engine
            .reconcile_expected(
                &expected.config,
                &expected.store,
                &mut state.expected,
                now,
                cancellation.clone(),
            )
            .await
            .map_err(|error| RuntimeError::Scan(error.to_string()))?;
        for warning in report.warnings {
            tracing::warn!("{warning}");
        }
        if !self.settings.notifications.contains("restart")
            && !self.settings.notifications.contains("all")
        {
            return Ok(());
        }
        let notices = state.expected.pending_notifications.clone();
        let mut pushover_blocked = false;
        let mut webhook_blocked = false;
        for notice in notices {
            if cancellation.is_cancelled() {
                break;
            }
            let mut progress = state
                .expected
                .notification_progress
                .get(&notice.id)
                .copied()
                .unwrap_or_default();
            let deliver_pushover = !progress.pushover && !pushover_blocked;
            let deliver_webhook = !progress.webhook && !webhook_blocked;
            if !deliver_pushover && !deliver_webhook {
                continue;
            }
            let notification = guerite_scan::Notification {
                title: notice.title.clone(),
                body: notice.body.clone(),
            };
            if deliver_pushover {
                match self
                    .engine
                    .deliver_expected_notice(&notification, true, false)
                    .await
                {
                    Ok((acknowledged, _)) => {
                        progress.pushover = acknowledged;
                        pushover_blocked = !acknowledged;
                    }
                    Err(error) => {
                        pushover_blocked = true;
                        tracing::warn!(%error, notice_id = %notice.id, sink = "pushover", "expected notification delivery failed; retained for retry");
                    }
                }
                Self::persist_expected_notice_progress(expected, state, &notice.id, progress)?;
            }
            if deliver_webhook && !cancellation.is_cancelled() {
                match self
                    .engine
                    .deliver_expected_notice(&notification, false, true)
                    .await
                {
                    Ok((_, acknowledged)) => {
                        progress.webhook = acknowledged;
                        webhook_blocked = !acknowledged;
                    }
                    Err(error) => {
                        webhook_blocked = true;
                        tracing::warn!(%error, notice_id = %notice.id, sink = "webhook", "expected notification delivery failed; retained for retry");
                    }
                }
                Self::persist_expected_notice_progress(expected, state, &notice.id, progress)?;
            }
        }
        Ok(())
    }

    fn persist_expected_notice_progress(
        expected: &ExpectedRuntime,
        state: &mut OwnedRuntimeState,
        notice_id: &str,
        progress: guerite_state::ExpectedDeliveryProgress,
    ) -> Result<(), RuntimeError> {
        let mut acknowledged = state.expected.clone();
        acknowledged
            .notification_progress
            .insert(notice_id.to_owned(), progress);
        if progress.pushover && progress.webhook {
            acknowledged
                .pending_notifications
                .retain(|pending| pending.id != notice_id);
            acknowledged.notification_progress.remove(notice_id);
        }
        expected
            .store
            .save(&acknowledged)
            .map_err(|error| RuntimeError::Scan(error.to_string()))?;
        state.expected = acknowledged;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct AssemblyState {
    state: Arc<Mutex<OwnedRuntimeState>>,
    store: StateStore,
}

#[async_trait]
impl RuntimeState for AssemblyState {
    async fn persist_shutdown(&self) -> Result<(), RuntimeError> {
        let report = {
            let state = self.state.lock().await;
            self.store.save_all(&state.scan.monitor)
        };
        if !report.is_ok() {
            return Err(RuntimeError::Scan(
                report
                    .issues
                    .iter()
                    .map(|issue| format!("{}: {}", issue.file, issue.message))
                    .collect::<Vec<_>>()
                    .join("; "),
            ));
        }
        // Expected transitions are committed at the point of change. Rewriting
        // the sidecar here could obscure the error that disabled that monitor.
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct AuthoritativeEventGate {
    state: Arc<Mutex<OwnedRuntimeState>>,
    cooldown_seconds: i64,
}

#[async_trait]
impl EventGate for AuthoritativeEventGate {
    async fn allows(&self, observation: &EventObservation) -> bool {
        let now = DateTime::<Utc>::from_timestamp(observation.clock.unix_seconds, 0);
        let Some(now) = now else {
            return false;
        };
        // Contention means a scan owns the authoritative state. Wait and then recheck rather than
        // discarding a real event; this is the single pending event reader, so events remain
        // ordered while the gate waits for the next safe state boundary.
        let state = self.state.lock().await;
        state
            .scan
            .monitor
            .action_gate(&observation.base_name, now, self.cooldown_seconds)
            .is_allowed()
    }
}

#[async_trait]
impl<C, S> RuntimeFactory for NativeRuntimeFactory<C, S>
where
    C: DockerConnector + Clone + fmt::Debug + 'static,
    S: Sleeper + Clone + fmt::Debug + 'static,
{
    type Scanner = ProductionScanner;

    async fn assemble(
        &self,
        context: AssemblyContext,
    ) -> Result<ProductionAssembly<Self::Scanner>, RuntimeError> {
        let expected_config = guerite_native::ExpectedContainersConfig::from_optional(
            context.settings.expected_containers.as_deref(),
        )
        .map_err(|error| RuntimeError::ProductionAssembly(error.to_string()))?;
        let paths = ProductionPaths::validate(&context.settings.state_file)
            .map_err(|error| RuntimeError::ProductionAssembly(error.to_string()))?;
        let expected = if let Some(config) = expected_config {
            let store = ExpectedStateStore::from_primary(&paths.state.health_backoff)
                .map_err(|error| RuntimeError::ProductionAssembly(error.to_string()))?;
            match store.load() {
                Ok(journal) => Some((config, store, journal)),
                Err(error) => {
                    tracing::error!(
                        path = %store.path().display(),
                        error_kind = ?error.kind(),
                        "expected-container monitoring disabled: cannot read its journal; ordinary monitoring will continue"
                    );
                    None
                }
            }
        } else {
            None
        };
        let client = connect_with_retry(&context.settings, &self.connector, &self.sleeper).await?;
        let store = StateStore::new(paths.state);
        let load = store.load();
        for issue in &load.issues {
            if matches!(issue.file, StateFile::Upgrades)
                || matches!(issue.kind, LoadIssueKind::AliasPaths)
            {
                return Err(RuntimeError::ProductionAssembly(format!(
                    "refusing to replace unreadable or malformed authoritative state: {} at {}: {}",
                    issue.file,
                    issue.path.display(),
                    issue.detail
                )));
            }
            tracing::warn!(
                file = %issue.file,
                path = %issue.path.display(),
                detail = %issue.detail,
                "state load issue"
            );
        }
        let state = Arc::new(Mutex::new(OwnedRuntimeState {
            scan: ScanState {
                monitor: load.state,
                ..ScanState::default()
            },
            expected: expected
                .as_ref()
                .map(|(_, _, journal)| journal.clone())
                .unwrap_or_default(),
        }));
        let effects = EffectsService::new(client.clone(), context.settings.clone(), store.clone())
            .map_err(|error| RuntimeError::ProductionAssembly(error.to_string()))?;
        let production =
            ProductionScanEngine::new(context.settings.clone(), client.clone(), Arc::new(effects))
                .map_err(|error| RuntimeError::ProductionAssembly(error.to_string()))?;
        let scanner_hostname = production.hostname().to_owned();
        let engine = Arc::new(production);
        let expected_runtime = expected.as_ref().map(|(config, store, _)| ExpectedRuntime {
            config: config.clone(),
            store: store.clone(),
            disabled: Arc::default(),
        });
        let scanner = ProductionScanner {
            engine,
            settings: context.settings.clone(),
            state: state.clone(),
            hostname: scanner_hostname,
            expected: expected_runtime,
            expected_started: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let runtime_state: Arc<dyn RuntimeState> = Arc::new(AssemblyState {
            state: state.clone(),
            store,
        });
        let gate: Arc<dyn EventGate> = Arc::new(AuthoritativeEventGate {
            state,
            cooldown_seconds: context.settings.action_cooldown_seconds,
        });
        Ok(ProductionAssembly {
            scanner: Arc::new(scanner),
            event_client: Some(client),
            state: Some(runtime_state),
            event_gate: Some(gate),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use guerite_runtime::EventObservation;
    use guerite_schedule::Clock;

    #[tokio::test]
    async fn event_gate_waits_for_scan_state_instead_of_dropping_event() {
        let state = Arc::new(Mutex::new(OwnedRuntimeState {
            scan: ScanState::default(),
            expected: ExpectedJournal::default(),
        }));
        let held = state.clone().lock_owned().await;
        let gate = AuthoritativeEventGate {
            state: state.clone(),
            cooldown_seconds: 60,
        };
        let observation = EventObservation {
            container_id: Some("container".into()),
            display_name: "api".into(),
            base_name: "api".into(),
            action: Some("restart".into()),
            clock: Clock::new(1_735_732_800, "UTC"),
        };
        let task = tokio::spawn(async move { gate.allows(&observation).await });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert!(!task.is_finished());
        drop(held);
        assert!(task.await.expect("event gate task"));
    }
}
