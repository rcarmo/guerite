//! Native production assembly for the Guerite binary.
//!
//! This crate owns only composition. Production scanning, Docker, lifecycle, effects, and runtime
//! behavior stay in their reviewed sibling crates. One `MonitorState` is owned here and passed by
//! mutable reference through `Scan`; all persistence uses one shared `StateStore` schema.

use std::fmt;
use std::sync::Arc;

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
use guerite_state::{LoadIssueKind, StateFile, StateStore};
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
    state: Arc<Mutex<ScanState>>,
    hostname: String,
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
        let report = Scan::new(
            self.engine.as_ref(),
            &self.settings,
            &mut state,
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
}

#[derive(Clone, Debug)]
pub struct AssemblyState {
    state: Arc<Mutex<ScanState>>,
    store: StateStore,
}

#[async_trait]
impl RuntimeState for AssemblyState {
    async fn persist_shutdown(&self) -> Result<(), RuntimeError> {
        let report = {
            let state = self.state.lock().await;
            self.store.save_all(&state.monitor)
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
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct AuthoritativeEventGate {
    state: Arc<Mutex<ScanState>>,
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
        let client = connect_with_retry(&context.settings, &self.connector, &self.sleeper).await?;
        let paths = ProductionPaths::validate(&context.settings.state_file)
            .map_err(|error| RuntimeError::ProductionAssembly(error.to_string()))?;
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
        let state = Arc::new(Mutex::new(ScanState {
            monitor: load.state,
            ..ScanState::default()
        }));
        let effects = EffectsService::new(client.clone(), context.settings.clone(), store.clone())
            .map_err(|error| RuntimeError::ProductionAssembly(error.to_string()))?;
        let production =
            ProductionScanEngine::new(context.settings.clone(), client.clone(), Arc::new(effects))
                .map_err(|error| RuntimeError::ProductionAssembly(error.to_string()))?;
        let scanner_hostname = production.hostname().to_owned();
        let engine = Arc::new(production);
        let scanner = ProductionScanner {
            engine,
            settings: context.settings.clone(),
            state: state.clone(),
            hostname: scanner_hostname,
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
        let state = Arc::new(Mutex::new(ScanState::default()));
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
