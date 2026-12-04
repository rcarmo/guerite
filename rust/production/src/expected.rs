use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use guerite_native::{
    EXPECTED_NOTIFY_LABEL, EXPECTED_RESTART_LABEL, ExpectedContainer, ExpectedContainersConfig,
};
use guerite_state::{
    ExpectedCondition, ExpectedJournal, ExpectedNotice, ExpectedStartAttempt, ExpectedStateStore,
    ExpectedTargetState,
};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::{ProductionError, ProductionScanEngine};
use guerite_scan::Notification;

#[derive(Clone, Debug, Eq, PartialEq)]
struct ExpectedInspection {
    id: String,
    name: String,
    readiness: ExpectedReadiness,
    labels: BTreeMap<String, String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExpectedReadiness {
    Healthy,
    Pending,
    Stopped,
    Unhealthy,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ObservedTarget {
    Healthy(ExpectedInspection),
    Stopped(ExpectedInspection),
    Unhealthy(ExpectedInspection),
    Pending(ExpectedInspection),
    Missing,
    Ambiguous,
    ApiError(String),
    Malformed(String),
}

impl ObservedTarget {
    const fn condition(&self) -> ExpectedCondition {
        match self {
            Self::Healthy(_) => ExpectedCondition::Healthy,
            Self::Stopped(_) => ExpectedCondition::Stopped,
            Self::Unhealthy(_) => ExpectedCondition::Unhealthy,
            Self::Pending(_) => ExpectedCondition::Pending,
            Self::Missing => ExpectedCondition::Missing,
            Self::Ambiguous => ExpectedCondition::Ambiguous,
            Self::ApiError(_) => ExpectedCondition::ApiError,
            Self::Malformed(_) => ExpectedCondition::Unknown,
        }
    }

    const fn inspection(&self) -> Option<&ExpectedInspection> {
        match self {
            Self::Healthy(value)
            | Self::Stopped(value)
            | Self::Unhealthy(value)
            | Self::Pending(value) => Some(value),
            _ => None,
        }
    }

    const fn confirmed_outage(&self) -> bool {
        matches!(self, Self::Missing | Self::Stopped(_) | Self::Unhealthy(_))
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ExpectedTickReport {
    pub notifications: Vec<Notification>,
    pub warnings: Vec<String>,
    pub start_attempted: Vec<String>,
    pub recovered: Vec<String>,
}

struct ExpectedStep<'a> {
    config: &'a ExpectedContainersConfig,
    store: &'a ExpectedStateStore,
    journal: &'a mut ExpectedJournal,
    target: &'a ExpectedContainer,
    now: DateTime<Utc>,
    cancellation: &'a CancellationToken,
    report: &'a mut ExpectedTickReport,
}

impl ProductionScanEngine {
    /// Reconcile configured exact Docker names. This never runs an ordinary policy scan and only
    /// performs one bounded, start-only mutation after durable attempt journaling.
    pub async fn reconcile_expected(
        &self,
        config: &ExpectedContainersConfig,
        store: &ExpectedStateStore,
        journal: &mut ExpectedJournal,
        now: DateTime<Utc>,
        cancellation: CancellationToken,
    ) -> Result<ExpectedTickReport, ProductionError> {
        let mut report = ExpectedTickReport::default();
        if cancellation.is_cancelled() {
            return Ok(report);
        }
        let (summaries, list_error) = match self.docker.list_all().await {
            Ok(values) => (Some(values), None),
            Err(error) => (
                None,
                Some(format!("Docker list-all request failed: {error}")),
            ),
        };
        let targets = merge_expected_targets(config, summaries.as_deref(), journal);
        for target in &targets {
            if cancellation.is_cancelled() {
                break;
            }
            let observed = match summaries.as_ref() {
                Some(values) => self.observe_expected_target(target, values).await,
                None => ObservedTarget::ApiError(
                    list_error
                        .clone()
                        .unwrap_or_else(|| "Docker list-all request failed".into()),
                ),
            };
            if cancellation.is_cancelled() {
                break;
            }
            let mut step = ExpectedStep {
                config,
                store,
                journal,
                target,
                now,
                cancellation: &cancellation,
                report: &mut report,
            };
            self.reconcile_one_expected(&mut step, observed).await?;
        }
        Ok(report)
    }

    async fn observe_expected_target(
        &self,
        target: &ExpectedContainer,
        summaries: &[guerite_docker::ContainerSummary],
    ) -> ObservedTarget {
        let matches = summaries
            .iter()
            .filter(|summary| {
                summary
                    .names
                    .iter()
                    .any(|name| name.trim_start_matches('/') == target.name)
            })
            .collect::<Vec<_>>();
        let summary = match matches.as_slice() {
            [] => return ObservedTarget::Missing,
            [summary] => *summary,
            _ => return ObservedTarget::Ambiguous,
        };
        let raw = match self.docker.inspect_expected_container(&summary.id).await {
            Ok(raw) => raw,
            Err(crate::ExpectedDockerReadError::NotFound) => return ObservedTarget::Missing,
            Err(error) => {
                return ObservedTarget::ApiError(format!(
                    "Docker inspect request failed: {}",
                    error.detail()
                ));
            }
        };
        match decode_expected_inspection(&raw, &target.name) {
            Ok(value) if value.id != summary.id => ObservedTarget::Malformed(
                "Docker inspect ID differs from the exact-name summary".into(),
            ),
            Ok(value) => match value.readiness {
                ExpectedReadiness::Healthy => ObservedTarget::Healthy(value),
                ExpectedReadiness::Pending => ObservedTarget::Pending(value),
                ExpectedReadiness::Stopped => ObservedTarget::Stopped(value),
                ExpectedReadiness::Unhealthy => ObservedTarget::Unhealthy(value),
            },
            Err(error) => ObservedTarget::Malformed(error),
        }
    }

    async fn reconcile_one_expected(
        &self,
        step: &mut ExpectedStep<'_>,
        observed: ObservedTarget,
    ) -> Result<(), ProductionError> {
        let config = step.config;
        let store = step.store;
        let target = step.target;
        let now = step.now;
        let mut entry = step
            .journal
            .targets
            .get(&target.name)
            .cloned()
            .unwrap_or_default();
        update_label_enrollment(&mut entry, &observed);
        if self.settle_expected_terminal(step, &mut entry, &observed)? {
            return Ok(());
        }
        let journal = &mut *step.journal;
        let report = &mut *step.report;

        let now_seconds = now.timestamp();
        if entry.outage_started_at.is_none() || !observed.confirmed_outage() {
            entry.outage_started_at = Some(now_seconds);
            entry.attempt_count = 0;
            entry.last_attempt_at = None;
            entry.next_attempt_at = None;
            entry.attempt_in_flight = None;
            entry.alert_claimed = false;
            entry.recovery_claimed = false;
            entry.exhaustion_claimed = false;
        }
        entry.condition = Some(observed.condition());
        entry.container_id = observed.inspection().map(|value| value.id.clone());

        let started = entry.outage_started_at.unwrap_or(now_seconds);
        let outage_age = u64::try_from(now_seconds.saturating_sub(started)).unwrap_or(0);
        let grace = config.grace_seconds(target);
        let explicit_target = config.targets.iter().any(|item| item.name == target.name);
        let notifications_enabled =
            expected_notifications_enabled(&entry, target, explicit_target, &self.settings.monitor);
        if outage_age >= grace && !entry.alert_claimed && notifications_enabled {
            entry.alert_claimed = true;
            let notice = ExpectedNotice {
                id: format!(
                    "{}:outage:{}",
                    target.name,
                    entry.outage_started_at.unwrap_or(0)
                ),
                title: format!("Guerite expected container {}", target.name),
                body: format!(
                    "Expected container {} is {}.",
                    target.name,
                    observed.condition().label()
                ),
            };
            persist_expected_notice(store, journal, &target.name, &entry, notice.clone())?;
            report.notifications.push(Notification {
                title: notice.title,
                body: notice.body,
            });
        }

        self.maybe_start_expected(step, &mut entry, &observed, outage_age, grace, now_seconds)
            .await
    }

    fn settle_expected_terminal(
        &self,
        step: &mut ExpectedStep<'_>,
        entry: &mut ExpectedTargetState,
        observed: &ObservedTarget,
    ) -> Result<bool, ProductionError> {
        let target = step.target;
        if target.maintenance {
            entry.condition = Some(ExpectedCondition::Maintenance);
            persist_expected_target(step.store, step.journal, &target.name, entry)?;
            return Ok(true);
        }
        if let Some(detail) = match observed {
            ObservedTarget::ApiError(detail) | ObservedTarget::Malformed(detail) => {
                Some(detail.clone())
            }
            ObservedTarget::Ambiguous => {
                Some("multiple containers have the exact configured name".into())
            }
            _ => None,
        } {
            step.report
                .warnings
                .push(format!("expected container {} held: {detail}", target.name));
            return Ok(true);
        }
        if matches!(observed, ObservedTarget::Healthy(_)) {
            entry.condition = Some(ExpectedCondition::Healthy);
            persist_expected_target(step.store, step.journal, &target.name, entry)?;
            let explicit = step
                .config
                .targets
                .iter()
                .any(|item| item.name == target.name);
            let notify =
                expected_notifications_enabled(entry, target, explicit, &self.settings.monitor);
            Self::finish_expected_recovery(step.store, step.journal, target, step.report, notify)?;
            return Ok(true);
        }
        if matches!(observed, ObservedTarget::Pending(_)) {
            entry.condition = Some(ExpectedCondition::Pending);
            persist_expected_target(step.store, step.journal, &target.name, entry)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn settle_in_flight_attempt(
        step: &mut ExpectedStep<'_>,
        entry: &mut ExpectedTargetState,
        observed: &ObservedTarget,
    ) -> Result<bool, ProductionError> {
        let Some(attempt) = entry.attempt_in_flight.clone() else {
            return Ok(true);
        };
        match observed {
            ObservedTarget::Stopped(inspection) if inspection.id == attempt.container_id => {
                entry.attempt_in_flight = None;
            }
            ObservedTarget::Unhealthy(inspection) if inspection.id == attempt.container_id => {
                entry.attempt_in_flight = None;
            }
            ObservedTarget::Missing => entry.attempt_in_flight = None,
            _ => {
                persist_expected_target(step.store, step.journal, &step.target.name, entry)?;
                return Ok(false);
            }
        }
        persist_expected_target(step.store, step.journal, &step.target.name, entry)?;
        Ok(true)
    }

    async fn maybe_start_expected(
        &self,
        step: &mut ExpectedStep<'_>,
        entry: &mut ExpectedTargetState,
        observed: &ObservedTarget,
        outage_age: u64,
        grace: u64,
        now_seconds: i64,
    ) -> Result<(), ProductionError> {
        if !Self::settle_in_flight_attempt(step, entry, observed)? {
            return Ok(());
        }
        let config = step.config;
        let store = step.store;
        let journal = &mut *step.journal;
        let target = step.target;
        let cancellation = step.cancellation;
        let report = &mut *step.report;

        if outage_age < grace
            || observed.condition() != ExpectedCondition::Stopped
            || !entry.restart_override.unwrap_or(target.recover)
            || target.no_restart
            || self.settings.monitor.dry_run
            || self.settings.monitor.no_restart
            || self.settings.monitor.monitor_only
        {
            persist_expected_target(store, journal, &target.name, entry)?;
            return Ok(());
        }
        let Some(inspection) = observed
            .inspection()
            .filter(|inspection| inspection.readiness == ExpectedReadiness::Stopped)
        else {
            persist_expected_target(store, journal, &target.name, entry)?;
            return Ok(());
        };
        let modes = guerite_native::monitor::resolve_container_modes(
            &guerite_native::monitor::ContainerView {
                id: inspection.id.clone(),
                name: inspection.name.clone(),
                labels: inspection.labels.clone(),
                ..guerite_native::monitor::ContainerView::default()
            },
            &self.settings.monitor,
        );
        if modes.no_restart {
            report.warnings.push(format!(
                "expected container {} has no-restart label; start recovery skipped",
                target.name
            ));
            persist_expected_target(store, journal, &target.name, entry)?;
            return Ok(());
        }
        if entry.attempt_count >= config.start_attempt_limit {
            if !entry.exhaustion_claimed {
                entry.exhaustion_claimed = true;
                let notice = ExpectedNotice {
                    id: format!(
                        "{}:exhausted:{}",
                        target.name,
                        entry.outage_started_at.unwrap_or(0)
                    ),
                    title: format!("Guerite expected container {}", target.name),
                    body: format!(
                        "Expected container {} remains stopped after {} start attempts; recovery exhausted.",
                        target.name, entry.attempt_count
                    ),
                };
                if expected_notifications_enabled(
                    entry,
                    target,
                    config.targets.iter().any(|item| item.name == target.name),
                    &self.settings.monitor,
                ) {
                    persist_expected_notice(store, journal, &target.name, entry, notice.clone())?;
                    report.notifications.push(Notification {
                        title: notice.title,
                        body: notice.body,
                    });
                } else {
                    persist_expected_target(store, journal, &target.name, entry)?;
                }
            }
            return Ok(());
        }
        if entry.next_attempt_at.is_some_and(|next| now_seconds < next)
            || cancellation.is_cancelled()
        {
            persist_expected_target(store, journal, &target.name, entry)?;
            return Ok(());
        }

        self.perform_expected_start(step, entry, inspection, now_seconds)
            .await
    }

    async fn perform_expected_start(
        &self,
        step: &mut ExpectedStep<'_>,
        entry: &mut ExpectedTargetState,
        inspection: &ExpectedInspection,
        now_seconds: i64,
    ) -> Result<(), ProductionError> {
        if step.cancellation.is_cancelled() {
            return Ok(());
        }
        if !self.authorize_expected_start(step, inspection).await {
            return Ok(());
        }
        if step.cancellation.is_cancelled() {
            return Ok(());
        }

        let previous_entry = entry.clone();
        entry.attempt_count += 1;
        entry.last_attempt_at = Some(now_seconds);
        entry.next_attempt_at =
            Some(now_seconds.saturating_add(
                i64::try_from(step.config.start_backoff_seconds).unwrap_or(i64::MAX),
            ));
        entry.attempt_in_flight = Some(ExpectedStartAttempt {
            container_id: inspection.id.clone(),
            started_at: now_seconds,
            container_name: inspection.name.clone(),
        });
        persist_expected_target(step.store, step.journal, &step.target.name, entry)?;
        if step.cancellation.is_cancelled() {
            *entry = previous_entry;
            return persist_expected_target(step.store, step.journal, &step.target.name, entry);
        }
        step.report.start_attempted.push(step.target.name.clone());
        let start_error = self
            .lifecycle
            .start_expected_container(
                &inspection.id,
                Duration::from_secs(step.config.start_timeout_seconds),
            )
            .await
            .err()
            .map(|error| error.message);
        self.observe_expected_start_result(
            step.store,
            step.journal,
            step.target,
            step.report,
            start_error,
            expected_notifications_enabled(
                entry,
                step.target,
                step.config
                    .targets
                    .iter()
                    .any(|item| item.name == step.target.name),
                &self.settings.monitor,
            ),
        )
        .await
    }

    async fn authorize_expected_start(
        &self,
        step: &mut ExpectedStep<'_>,
        inspection: &ExpectedInspection,
    ) -> bool {
        let raw = match self.docker.inspect_expected_container(&inspection.id).await {
            Ok(raw) => raw,
            Err(crate::ExpectedDockerReadError::NotFound) => {
                step.report.warnings.push(format!(
                    "expected container {} disappeared before Start; no attempt dispatched",
                    step.target.name
                ));
                return false;
            }
            Err(error) => {
                step.report.warnings.push(format!(
                    "expected container {} pre-start inspect failed: {}",
                    step.target.name,
                    error.detail()
                ));
                return false;
            }
        };
        let fresh = match decode_expected_inspection(&raw, &step.target.name) {
            Ok(value)
                if value.id == inspection.id && value.readiness == ExpectedReadiness::Stopped =>
            {
                value
            }
            Ok(_) => {
                step.report.warnings.push(format!(
                    "expected container {} changed state before Start; no attempt dispatched",
                    step.target.name
                ));
                return false;
            }
            Err(error) => {
                step.report.warnings.push(format!(
                    "expected container {} pre-start inspect held: {error}",
                    step.target.name
                ));
                return false;
            }
        };
        let explicit_recover = step
            .config
            .targets
            .iter()
            .find(|target| target.name == step.target.name)
            .is_some_and(|target| target.recover);
        if !expected_restart_granted(&fresh, explicit_recover, step.target)
            || expected_modes_block_start(&fresh, &self.settings.monitor)
        {
            step.report.warnings.push(format!(
                "expected container {} gained no-restart policy; no attempt dispatched",
                step.target.name
            ));
            return false;
        }
        true
    }

    async fn observe_expected_start_result(
        &self,
        store: &ExpectedStateStore,
        journal: &mut ExpectedJournal,
        target: &ExpectedContainer,
        report: &mut ExpectedTickReport,
        start_error: Option<String>,
        notifications_enabled: bool,
    ) -> Result<(), ProductionError> {
        let Some(attempt) = journal
            .targets
            .get(&target.name)
            .and_then(|entry| entry.attempt_in_flight.clone())
        else {
            return Ok(());
        };
        let observed = match self
            .docker
            .inspect_expected_container(&attempt.container_id)
            .await
        {
            Ok(raw) => decode_expected_inspection(&raw, &target.name).map_or_else(
                ObservedTarget::Malformed,
                |value| {
                    if value.id == attempt.container_id {
                        match value.readiness {
                            ExpectedReadiness::Healthy => ObservedTarget::Healthy(value),
                            ExpectedReadiness::Pending => ObservedTarget::Pending(value),
                            ExpectedReadiness::Stopped => ObservedTarget::Stopped(value),
                            ExpectedReadiness::Unhealthy => ObservedTarget::Unhealthy(value),
                        }
                    } else {
                        ObservedTarget::Malformed(
                            "post-start inspect ID differs from the journaled attempt".into(),
                        )
                    }
                },
            ),
            Err(crate::ExpectedDockerReadError::NotFound) => ObservedTarget::Missing,
            Err(error) => ObservedTarget::ApiError(error.detail().to_owned()),
        };
        if matches!(observed, ObservedTarget::Healthy(_)) {
            Self::finish_expected_recovery(store, journal, target, report, notifications_enabled)?;
            return Ok(());
        }
        if matches!(observed, ObservedTarget::Pending(_)) {
            let mut entry = journal
                .targets
                .get(&target.name)
                .cloned()
                .unwrap_or_default();
            entry.condition = Some(ExpectedCondition::Pending);
            persist_expected_target(store, journal, &target.name, &entry)?;
            return Ok(());
        }
        if matches!(observed, ObservedTarget::Stopped(_)) {
            journal
                .targets
                .entry(target.name.clone())
                .or_default()
                .attempt_in_flight = None;
        }
        let mut entry = journal
            .targets
            .get(&target.name)
            .cloned()
            .unwrap_or_default();
        entry.condition = Some(observed.condition());
        let detail = start_error.unwrap_or_else(|| observed.condition().label().to_owned());
        let notice = ExpectedNotice {
            id: format!(
                "{}:attempt:{}:{}",
                target.name,
                entry.outage_started_at.unwrap_or(0),
                entry.attempt_count
            ),
            title: format!("Guerite expected container {}", target.name),
            body: format!(
                "Expected container {} start attempt {} failed: {}.",
                target.name, entry.attempt_count, detail
            ),
        };
        if notifications_enabled {
            persist_expected_notice(store, journal, &target.name, &entry, notice.clone())?;
            report.notifications.push(Notification {
                title: notice.title,
                body: notice.body,
            });
        } else {
            persist_expected_target(store, journal, &target.name, &entry)?;
        }
        Ok(())
    }

    fn finish_expected_recovery(
        store: &ExpectedStateStore,
        journal: &mut ExpectedJournal,
        target: &ExpectedContainer,
        report: &mut ExpectedTickReport,
        notifications_enabled: bool,
    ) -> Result<(), ProductionError> {
        let Some(mut entry) = journal.targets.get(&target.name).cloned() else {
            return Ok(());
        };
        let should_notify = notifications_enabled && entry.alert_claimed && !entry.recovery_claimed;
        let outage_id = entry.outage_started_at.unwrap_or(0);
        entry.condition = Some(ExpectedCondition::Healthy);
        entry.outage_started_at = None;
        entry.container_id = None;
        entry.attempt_in_flight = None;
        entry.attempt_count = 0;
        entry.last_attempt_at = None;
        entry.next_attempt_at = None;
        entry.exhaustion_claimed = false;
        entry.recovery_claimed = true;
        if should_notify {
            let notice = ExpectedNotice {
                id: format!("{}:recovered:{outage_id}", target.name),
                title: format!("Guerite expected container {}", target.name),
                body: format!(
                    "Expected container {} recovered and is running/healthy.",
                    target.name
                ),
            };
            persist_expected_notice(store, journal, &target.name, &entry, notice.clone())?;
            report.notifications.push(Notification {
                title: notice.title,
                body: notice.body,
            });
            report.recovered.push(target.name.clone());
        } else {
            persist_expected_target(store, journal, &target.name, &entry)?;
        }
        Ok(())
    }
}

fn persist_expected_notice(
    store: &ExpectedStateStore,
    journal: &mut ExpectedJournal,
    name: &str,
    entry: &ExpectedTargetState,
    notice: ExpectedNotice,
) -> Result<(), ProductionError> {
    persist_expected_update(store, journal, name, entry, Some(notice))
}

fn persist_expected_target(
    store: &ExpectedStateStore,
    journal: &mut ExpectedJournal,
    name: &str,
    entry: &ExpectedTargetState,
) -> Result<(), ProductionError> {
    persist_expected_update(store, journal, name, entry, None)
}

fn persist_expected_update(
    store: &ExpectedStateStore,
    journal: &mut ExpectedJournal,
    name: &str,
    entry: &ExpectedTargetState,
    notice: Option<ExpectedNotice>,
) -> Result<(), ProductionError> {
    let mut next = journal.clone();
    next.targets.insert(name.to_owned(), entry.clone());
    if let Some(notice) = notice
        && !next
            .pending_notifications
            .iter()
            .any(|pending| pending.id == notice.id)
    {
        next.pending_notifications.push(notice);
    }
    // Shutdown also saves the in-memory journal. Never expose a claim or Start
    // attempt that did not make it through the initial durable save.
    store
        .save(&next)
        .map_err(|error| expected_save_error(&error))?;
    *journal = next;
    Ok(())
}

fn update_label_enrollment(entry: &mut ExpectedTargetState, observed: &ObservedTarget) {
    let Some(inspection) = observed.inspection() else {
        return;
    };
    let notify = guerite_native::monitor::label_bool(&inspection.labels, EXPECTED_NOTIFY_LABEL);
    let restart = guerite_native::monitor::label_bool(&inspection.labels, EXPECTED_RESTART_LABEL);
    entry.label_notify = notify;
    entry.notification_override = notify;
    entry.label_restart = restart;
    entry.restart_override = restart;
}

fn expected_notifications_enabled(
    entry: &ExpectedTargetState,
    target: &ExpectedContainer,
    explicit_target: bool,
    settings: &guerite_native::Settings,
) -> bool {
    let event_enabled = settings
        .notifications
        .iter()
        .any(|event| event == "restart" || event == "all");
    event_enabled
        && entry
            .notification_override
            .or(target.notify)
            .unwrap_or(explicit_target)
}

fn expected_restart_granted(
    fresh: &ExpectedInspection,
    explicit_recover: bool,
    target: &ExpectedContainer,
) -> bool {
    guerite_native::monitor::label_bool(
        &fresh.labels,
        guerite_native::expected::EXPECTED_RESTART_LABEL,
    )
    .unwrap_or(explicit_recover && target.recover)
}

fn expected_modes_block_start(
    inspection: &ExpectedInspection,
    settings: &guerite_native::Settings,
) -> bool {
    guerite_native::monitor::resolve_container_modes(
        &guerite_native::monitor::ContainerView {
            id: inspection.id.clone(),
            name: inspection.name.clone(),
            labels: inspection.labels.clone(),
            ..guerite_native::monitor::ContainerView::default()
        },
        settings,
    )
    .no_restart
}

fn expected_save_error(error: &std::io::Error) -> ProductionError {
    ProductionError::State(format!("expected-container sidecar: {error}"))
}

fn decode_expected_labels(
    config: &serde_json::Map<String, Value>,
) -> Result<BTreeMap<String, String>, String> {
    match config.get("Labels") {
        Some(Value::Null) => Ok(BTreeMap::new()),
        Some(Value::Object(values)) => values
            .iter()
            .map(|(name, value)| {
                value
                    .as_str()
                    .map(|value| (name.clone(), value.to_owned()))
                    .ok_or_else(|| format!("inspect label {name} is not a string"))
            })
            .collect(),
        Some(_) => Err("inspect Labels is not an object or null".into()),
        None => Err("inspect missing Labels field".into()),
    }
}

fn decode_expected_inspection(
    raw: &Value,
    expected_name: &str,
) -> Result<ExpectedInspection, String> {
    let root = raw
        .as_object()
        .ok_or_else(|| "malformed inspect object".to_owned())?;
    let config = root
        .get("Config")
        .and_then(Value::as_object)
        .ok_or_else(|| "inspect missing Config object".to_owned())?;
    let labels = decode_expected_labels(config)?;
    for key in [EXPECTED_NOTIFY_LABEL, EXPECTED_RESTART_LABEL] {
        if labels.contains_key(key) && guerite_native::monitor::label_bool(&labels, key).is_none() {
            return Err(format!("inspect label {key} is not a recognised boolean"));
        }
    }
    let id = root
        .get("Id")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "inspect missing ID".to_owned())?;
    let name = root
        .get("Name")
        .and_then(Value::as_str)
        .map(|name| name.trim_start_matches('/'))
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "inspect missing canonical name".to_owned())?;
    if name != expected_name {
        return Err(format!(
            "canonical inspect name {name} differs from configured exact name {expected_name}"
        ));
    }
    let state = root
        .get("State")
        .and_then(Value::as_object)
        .ok_or_else(|| "inspect missing State object".to_owned())?;
    let running = state
        .get("Running")
        .and_then(Value::as_bool)
        .ok_or_else(|| "inspect missing Running boolean".to_owned())?;
    let status = state
        .get("Status")
        .and_then(Value::as_str)
        .ok_or_else(|| "inspect missing Status string".to_owned())?;
    let paused = state
        .get("Paused")
        .and_then(Value::as_bool)
        .ok_or_else(|| "inspect missing Paused boolean".to_owned())?;
    let restarting = state
        .get("Restarting")
        .and_then(Value::as_bool)
        .ok_or_else(|| "inspect missing Restarting boolean".to_owned())?;
    let safely_running = running && !paused && !restarting && status == "running";
    let safely_startable =
        !running && !paused && !restarting && matches!(status, "created" | "exited");
    let has_healthcheck = match config.get("Healthcheck") {
        None | Some(Value::Null) => false,
        Some(Value::Object(health)) => {
            let test = health
                .get("Test")
                .and_then(Value::as_array)
                .ok_or_else(|| "inspect Healthcheck.Test is not an array".to_owned())?;
            let first = test
                .first()
                .and_then(Value::as_str)
                .ok_or_else(|| "inspect Healthcheck.Test has no string command".to_owned())?;
            !first.eq_ignore_ascii_case("NONE")
        }
        Some(_) => return Err("inspect Healthcheck is not an object or null".to_owned()),
    };
    let health_status = if safely_running && has_healthcheck {
        Some(
            state
                .get("Health")
                .and_then(Value::as_object)
                .and_then(|health| health.get("Status"))
                .and_then(Value::as_str)
                .ok_or_else(|| "inspect missing typed Health.Status".to_owned())?,
        )
    } else {
        None
    };
    let health_pending = health_status == Some("starting");
    let healthy = safely_running && (health_status.is_none() || health_status == Some("healthy"));
    Ok(ExpectedInspection {
        id: id.to_owned(),
        name: name.to_owned(),
        readiness: if safely_running && healthy {
            ExpectedReadiness::Healthy
        } else if safely_running && health_pending {
            ExpectedReadiness::Pending
        } else if safely_startable {
            ExpectedReadiness::Stopped
        } else {
            ExpectedReadiness::Unhealthy
        },
        labels,
    })
}

fn merge_expected_targets(
    config: &ExpectedContainersConfig,
    summaries: Option<&[guerite_docker::ContainerSummary]>,
    journal: &ExpectedJournal,
) -> Vec<ExpectedContainer> {
    let mut targets: BTreeMap<String, ExpectedContainer> = config
        .targets
        .iter()
        .cloned()
        .map(|target| (target.name.clone(), target))
        .collect();
    if let Some(summaries) = summaries {
        for summary in summaries {
            let labels = &summary.labels;
            let notify = guerite_native::monitor::label_bool(labels, EXPECTED_NOTIFY_LABEL);
            let restart = guerite_native::monitor::label_bool(labels, EXPECTED_RESTART_LABEL);
            if notify.is_none() && restart.is_none() {
                continue;
            }
            for raw_name in &summary.names {
                let name = raw_name.trim_start_matches('/');
                targets
                    .entry(name.to_owned())
                    .or_insert_with(|| ExpectedContainer {
                        name: name.to_owned(),
                        grace_seconds: None,
                        maintenance: false,
                        recover: false,
                        no_restart: false,
                        notify: None,
                    });
            }
        }
    }
    for (name, state) in &journal.targets {
        if state.label_notify.is_none() && state.label_restart.is_none() {
            continue;
        }
        targets
            .entry(name.clone())
            .or_insert_with(|| ExpectedContainer {
                name: name.clone(),
                grace_seconds: None,
                maintenance: false,
                recover: false,
                no_restart: false,
                notify: None,
            });
    }
    targets.into_values().collect()
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, VecDeque};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use guerite_docker::ContainerSummary;
    use guerite_native::Settings;
    use guerite_scan::{ActionOutcome, EngineError, HookRequest, Notification};
    use serde_json::{Value, json};

    use super::*;
    use crate::{
        DockerEffects, LifecycleInvocation, LifecycleService, NotificationEffects,
        ProductionSettings, StateEffects,
    };

    #[derive(Clone, Debug)]
    struct FakeDocker {
        summaries: Arc<Mutex<Result<Vec<ContainerSummary>, String>>>,
        inspections: Arc<Mutex<VecDeque<Result<Value, String>>>>,
    }

    #[async_trait]
    impl DockerEffects for FakeDocker {
        async fn list_all(&self) -> Result<Vec<ContainerSummary>, String> {
            self.summaries.lock().expect("summaries").clone()
        }

        async fn list(&self, _label: &str) -> Result<Vec<ContainerSummary>, String> {
            Ok(Vec::new())
        }

        async fn inspect_container(&self, _id: &str) -> Result<Value, String> {
            self.inspections
                .lock()
                .expect("inspections")
                .pop_front()
                .unwrap_or_else(|| Err("no inspection queued".into()))
        }

        async fn inspect_image(&self, _image: &str) -> Result<Value, String> {
            Err("not used".into())
        }

        async fn pull_image(&self, _repository: &str, _tag: &str) -> Result<(), String> {
            Err("not used".into())
        }

        async fn remove_image(&self, _image_id: &str) -> Result<(), String> {
            Err("not used".into())
        }
    }

    #[derive(Clone, Debug, Default)]
    struct NoNotifications;

    #[async_trait]
    impl NotificationEffects for NoNotifications {
        async fn notify(&self, _notification: &Notification) -> Result<(), String> {
            Ok(())
        }

        async fn startup_pushover(&self, _notification: &Notification) -> Result<(), String> {
            Ok(())
        }
    }

    #[derive(Clone, Debug, Default)]
    struct MemoryState;

    impl StateEffects for MemoryState {
        fn load(&self) -> guerite_state::LoadReport {
            guerite_state::LoadReport {
                state: guerite_state::MonitorState::default(),
                issues: Vec::new(),
            }
        }

        fn save(&self, _state: &guerite_state::MonitorState) -> Result<(), String> {
            Ok(())
        }
    }

    #[derive(Clone, Debug)]
    struct StartRecorder {
        starts: Arc<AtomicUsize>,
        sidecar: ExpectedStateStore,
        fail_start: bool,
    }

    #[async_trait]
    impl LifecycleService for StartRecorder {
        async fn start_expected_container(
            &self,
            _container_id: &str,
            _timeout: Duration,
        ) -> Result<(), EngineError> {
            let persisted = self.sidecar.load().expect("durable attempt journal");
            let target = persisted.targets.get("memento").expect("target journal");
            assert!(target.attempt_in_flight.is_some());
            self.starts.fetch_add(1, Ordering::AcqRel);
            if self.fail_start {
                Err(EngineError::recoverable(
                    "start timed out after remote success",
                ))
            } else {
                Ok(())
            }
        }

        async fn action(
            &self,
            _invocation: LifecycleInvocation,
            _state: &mut guerite_state::MonitorState,
        ) -> Result<ActionOutcome, EngineError> {
            unreachable!("expected recovery cannot enter ordinary lifecycle")
        }

        async fn run_hook(&self, _request: HookRequest) -> Result<(), EngineError> {
            unreachable!()
        }

        async fn recover(
            &self,
            _stage: &str,
            _state: &mut guerite_state::MonitorState,
        ) -> Result<Vec<String>, EngineError> {
            unreachable!()
        }
    }

    fn summary() -> ContainerSummary {
        ContainerSummary {
            id: "stable-id".into(),
            names: vec!["/memento".into()],
            state: "exited".into(),
            ..ContainerSummary::default()
        }
    }

    fn labelled_summary(notify: &str, restart: &str) -> ContainerSummary {
        ContainerSummary {
            labels: BTreeMap::from([
                (EXPECTED_NOTIFY_LABEL.into(), notify.into()),
                (EXPECTED_RESTART_LABEL.into(), restart.into()),
            ]),
            ..summary()
        }
    }

    fn inspection(running: bool, health: Option<&str>, status: &str) -> Value {
        let mut state = json!({
            "Running": running,
            "Paused": false,
            "Restarting": false,
            "Status": status,
        });
        if let Some(health) = health {
            state["Health"] = json!({"Status": health});
        }
        json!({
            "Id": "stable-id",
            "Name": "/memento",
            "Config": {
                "Labels": {},
                "Healthcheck": {"Test": ["CMD-SHELL", "true"]}
            },
            "State": state
        })
    }

    fn labelled_inspection_with_readiness(
        notify: &str,
        restart: &str,
        running: bool,
        health: Option<&str>,
    ) -> Value {
        let status = if running { "running" } else { "exited" };
        let mut value = inspection(running, health, status);
        value["Config"]["Labels"] = json!({
            EXPECTED_NOTIFY_LABEL: notify,
            EXPECTED_RESTART_LABEL: restart,
        });
        value
    }

    fn labelled_inspection(notify: &str, restart: &str) -> Value {
        let mut value = inspection(false, Some("unhealthy"), "exited");
        value["Config"]["Labels"] = json!({
            EXPECTED_NOTIFY_LABEL: notify,
            EXPECTED_RESTART_LABEL: restart,
        });
        value
    }

    fn config(recover: bool) -> ExpectedContainersConfig {
        ExpectedContainersConfig::parse(&format!(
            r#"{{"poll_seconds":60,"grace_seconds":10,"start_timeout_seconds":2,"start_backoff_seconds":5,"start_attempt_limit":2,"targets":[{{"name":"memento","recover":{recover}}}]}}"#
        ))
        .expect("config")
    }

    fn engine(
        docker: FakeDocker,
        sidecar: ExpectedStateStore,
    ) -> (ProductionScanEngine, Arc<AtomicUsize>) {
        engine_with_start_result(docker, sidecar, false)
    }

    fn engine_with_start_result(
        docker: FakeDocker,
        sidecar: ExpectedStateStore,
        fail_start: bool,
    ) -> (ProductionScanEngine, Arc<AtomicUsize>) {
        let starts = Arc::new(AtomicUsize::new(0));
        let settings = ProductionSettings::new(Settings {
            state_file: "/tmp/guerite-expected-unit.json".into(),
            notifications: BTreeSet::from(["restart".into()]),
            ..Settings::default()
        })
        .expect("settings");
        let engine = ProductionScanEngine::from_parts(
            settings,
            Arc::new(docker),
            Arc::new(NoNotifications),
            Arc::new(MemoryState),
            Arc::new(StartRecorder {
                starts: starts.clone(),
                sidecar,
                fail_start,
            }),
        );
        (engine, starts)
    }

    #[test]
    fn label_notification_obeys_restart_or_all_event_filter() {
        let mut settings = Settings::default();
        let target = ExpectedContainer {
            name: "memento".into(),
            grace_seconds: None,
            maintenance: false,
            recover: false,
            no_restart: false,
            notify: None,
        };
        let entry = ExpectedTargetState::default();
        settings.notifications = BTreeSet::from(["update".into()]);
        assert!(!expected_notifications_enabled(
            &entry, &target, true, &settings
        ));
        settings.notifications = BTreeSet::from(["restart".into()]);
        assert!(expected_notifications_enabled(
            &entry, &target, true, &settings
        ));
        let mut label_only = ExpectedTargetState {
            notification_override: Some(false),
            ..ExpectedTargetState::default()
        };
        assert!(!expected_notifications_enabled(
            &label_only,
            &target,
            false,
            &settings
        ));
        label_only.notification_override = Some(true);
        assert!(expected_notifications_enabled(
            &label_only,
            &target,
            false,
            &settings
        ));
    }

    #[test]
    fn malformed_labels_fail_closed() {
        let raw = json!({
            "Id": "stable-id",
            "Name": "/memento",
            "Config": {"Labels": ["not-an-object"]},
            "State": {"Running": false, "Paused": false, "Restarting": false, "Status": "exited"}
        });
        assert!(decode_expected_inspection(&raw, "memento").is_err());
        for label in [EXPECTED_NOTIFY_LABEL, EXPECTED_RESTART_LABEL] {
            let mut raw = labelled_inspection("true", "true");
            raw["Config"]["Labels"][label] = json!("flase");
            let error = decode_expected_inspection(&raw, "memento").unwrap_err();
            assert!(error.contains(label));
        }
    }

    #[test]
    fn stopped_with_healthcheck_no_health_and_null_labels_is_safe_start_candidate() {
        let raw = json!({
            "Id": "stable-id",
            "Name": "/memento",
            "Config": {"Labels": null, "Healthcheck": {"Test": ["CMD", "true"]}},
            "State": {"Running": false, "Paused": false, "Restarting": false, "Status": "exited"}
        });
        let value =
            decode_expected_inspection(&raw, "memento").expect("wire-shaped stopped inspect");
        assert_eq!(value.readiness, ExpectedReadiness::Stopped);
        assert!(value.labels.is_empty());
    }

    #[test]
    fn docker_healthcheck_none_is_not_an_enabled_healthcheck() {
        let raw = json!({
            "Id": "stable-id",
            "Name": "/memento",
            "Config": {"Labels": {}, "Healthcheck": {"Test": ["NONE"]}},
            "State": {"Running": true, "Paused": false, "Restarting": false, "Status": "running"}
        });
        let value = decode_expected_inspection(&raw, "memento").expect("healthy without check");
        assert_eq!(value.readiness, ExpectedReadiness::Healthy);
    }

    #[tokio::test]
    async fn alert_only_stopped_target_never_starts_and_recovers_once() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Ok(inspection(true, Some("healthy"), "running")),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = config(false);
        let mut journal = ExpectedJournal::default();
        let first = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("first observation");
        assert_eq!(first.notifications, Vec::<Notification>::new());
        let second = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(111, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("grace alert");
        assert_eq!(second.notifications.len(), 1);
        assert_eq!(starts.load(Ordering::Acquire), 0);
        let recovered = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(112, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("recovery");
        assert_eq!(recovered.notifications.len(), 1);
        assert!(recovered.recovered.contains(&"memento".to_owned()));
    }

    #[tokio::test]
    async fn failed_journal_save_leaves_outage_claim_and_attempt_unpublished() {
        // Exercise the notice-write and Start-ledger paths independently.
        for recover in [false, true] {
            let directory = tempfile::tempdir().expect("temp");
            let sidecar = ExpectedStateStore::from_primary(directory.path().join("state.json"))
                .expect("sidecar");
            let stopped = inspection(false, None, "exited");
            let docker = FakeDocker {
                summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
                inspections: Arc::new(Mutex::new(VecDeque::from(vec![Ok(stopped); 6]))),
            };
            let (engine, starts) = engine(docker, sidecar.clone());
            let mut config = config(recover);
            config.targets[0].notify = Some(!recover);
            let mut journal = ExpectedJournal::default();
            engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(100, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("initial outage recorded before grace expires");
            let committed = sidecar.load().expect("initial outage on disk");
            let backup = directory.path().join("sidecar-backup.json");
            std::fs::rename(sidecar.path(), &backup).expect("keep previous journal");
            std::fs::create_dir(sidecar.path()).expect("force the next save to fail");

            let result = engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(111, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await;
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("must be a regular file")
            );
            assert_eq!(starts.load(Ordering::Acquire), 0);
            assert_eq!(journal, committed, "recover={recover}: uncommitted journal");

            std::fs::remove_dir(sidecar.path()).expect("restore a writable sidecar");
            std::fs::rename(&backup, sidecar.path()).expect("restore previous journal");
            let retry = engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(112, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("retry after the write path recovers");
            assert_eq!(starts.load(Ordering::Acquire), usize::from(recover));
            assert_eq!(retry.notifications.len(), usize::from(!recover));
            assert_eq!(journal.targets["memento"].attempt_count, u32::from(recover));
            assert_eq!(sidecar.load().expect("committed retry"), journal);
        }
    }

    #[tokio::test]
    async fn opted_in_recovery_journals_before_one_exact_start_and_rechecks() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Ok(inspection(true, Some("healthy"), "running")),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = config(true);
        let mut journal = ExpectedJournal::default();
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("start outage");
        let result = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(111, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("start attempt");
        assert_eq!(starts.load(Ordering::Acquire), 1);
        assert_eq!(result.start_attempted, ["memento"]);
        assert!(
            result
                .notifications
                .iter()
                .any(|item| item.body.contains("recovered"))
        );
        assert_eq!(journal.targets["memento"].attempt_in_flight, None);
    }

    #[tokio::test]
    async fn invalid_live_restart_label_cannot_fall_back_to_json_at_preflight() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let stopped = inspection(false, None, "exited");
        let invalid = labelled_inspection("false", "flase");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(stopped.clone()),
                Ok(stopped.clone()),
                Ok(invalid),
                Ok(stopped),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let mut config = config(true);
        config.targets[0].notify = Some(false);
        let mut journal = ExpectedJournal::default();
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("initial outage recorded before grace expires");
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(111, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("preflight holds invalid policy evidence");
        assert_eq!(starts.load(Ordering::Acquire), 0);
        assert_eq!(report.start_attempted, Vec::<String>::new());
        assert_eq!(report.notifications, Vec::<Notification>::new());
        assert!(
            report
                .warnings
                .iter()
                .any(|warning| warning.contains(EXPECTED_RESTART_LABEL))
        );
        assert_eq!(sidecar.load().unwrap().targets["memento"].attempt_count, 0);
    }

    #[tokio::test]
    async fn failed_preflight_restores_unconsumed_attempt_ledger() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Err("preflight unavailable".into()),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = config(true);
        let mut journal = ExpectedJournal::default();
        for second in [100, 111] {
            engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(second, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("preflight hold");
        }
        assert_eq!(starts.load(Ordering::Acquire), 0);
        assert_eq!(journal.targets["memento"].attempt_count, 0);
        assert_eq!(journal.targets["memento"].next_attempt_at, None);
        assert_eq!(journal.targets["memento"].attempt_in_flight, None);
    }

    #[tokio::test]
    async fn late_success_after_start_error_counts_as_observed_recovery() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Ok(inspection(false, Some("unhealthy"), "exited")),
                Ok(inspection(true, Some("healthy"), "running")),
            ]))),
        };
        let (engine, starts) = engine_with_start_result(docker, sidecar.clone(), true);
        let config = config(true);
        let mut journal = ExpectedJournal::default();
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("start outage");
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(111, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("late observed recovery");
        assert_eq!(starts.load(Ordering::Acquire), 1);
        assert!(report.recovered.contains(&"memento".to_owned()));
    }

    #[tokio::test]
    async fn running_unhealthy_alerts_but_health_starting_is_pending() {
        for (status, expected_kind) in [("unhealthy", "alert"), ("starting", "pending")] {
            let directory = tempfile::tempdir().expect("temp");
            let sidecar = ExpectedStateStore::from_primary(directory.path().join("state.json"))
                .expect("sidecar");
            let docker = FakeDocker {
                summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
                inspections: Arc::new(Mutex::new(VecDeque::from([
                    Ok(inspection(true, Some(status), "running")),
                    Ok(inspection(true, Some(status), "running")),
                ]))),
            };
            let (engine, starts) = engine(docker, sidecar.clone());
            let config = config(true);
            let mut journal = ExpectedJournal::default();
            engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(100, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("first health observation");
            let report = engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(111, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("health grace observation");
            assert_eq!(starts.load(Ordering::Acquire), 0);
            if expected_kind == "alert" {
                assert_eq!(report.notifications.len(), 1);
                assert_eq!(
                    journal.targets["memento"].condition,
                    Some(ExpectedCondition::Unhealthy)
                );
            } else {
                assert_eq!(report.notifications, Vec::<Notification>::new());
                assert_eq!(
                    journal.targets["memento"].condition,
                    Some(ExpectedCondition::Pending)
                );
            }
        }
    }

    #[tokio::test]
    async fn repeated_start_failures_exhaust_durable_budget_without_recreate() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let stopped = inspection(false, Some("unhealthy"), "exited");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(stopped.clone()),
                Ok(stopped.clone()),
                Ok(stopped.clone()),
                Ok(stopped.clone()),
                Ok(stopped.clone()),
                Ok(stopped.clone()),
                Ok(stopped.clone()),
                Ok(stopped),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = config(true);
        let mut journal = ExpectedJournal::default();
        for second in [100, 111, 117, 123] {
            engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(second, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("bounded recovery attempt");
        }
        assert_eq!(starts.load(Ordering::Acquire), 2);
        assert_eq!(journal.targets["memento"].attempt_count, 2);
        assert!(
            journal
                .pending_notifications
                .iter()
                .any(|notice| { notice.body.contains("recovery exhausted") })
        );
    }

    #[test]
    fn merged_label_targets_preserve_independent_false_overrides() {
        let config =
            ExpectedContainersConfig::parse(r#"{"targets":[{"name":"memento","recover":true}]}"#)
                .expect("config");
        let summary = labelled_summary("false", "false");
        let targets =
            merge_expected_targets(&config, Some(&[summary]), &ExpectedJournal::default());
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].notify, None);
        assert!(targets[0].recover);

        let summary = labelled_summary("true", "false");
        let targets = merge_expected_targets(
            &ExpectedContainersConfig::parse("{}").expect("labels only"),
            Some(&[summary]),
            &ExpectedJournal::default(),
        );
        assert_eq!(targets[0].notify, None);
        assert!(!targets[0].recover);
    }

    #[tokio::test]
    async fn healthy_label_enrollment_survives_reload_and_missing_poll() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let mut healthy = inspection(true, Some("healthy"), "running");
        healthy["Config"]["Labels"] = json!({
            EXPECTED_NOTIFY_LABEL: "true",
            EXPECTED_RESTART_LABEL: "false",
        });
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("true", "false")]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([Ok(healthy)]))),
        };
        let (engine, starts) = engine(docker.clone(), sidecar.clone());
        let config = ExpectedContainersConfig::parse("{}").expect("label watcher");
        let mut journal = ExpectedJournal::default();
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("healthy enrollment");
        let reloaded = sidecar.load().expect("persisted enrollment");
        assert_eq!(reloaded.targets["memento"].label_notify, Some(true));
        assert_eq!(reloaded.targets["memento"].label_restart, Some(false));
        *docker.summaries.lock().expect("summaries") = Ok(Vec::new());
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(221, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("missing after persisted enrollment");
        assert_eq!(report.notifications, Vec::<Notification>::new());
        assert_eq!(starts.load(Ordering::Acquire), 0);
        assert!(journal.targets.contains_key("memento"));
    }

    #[tokio::test]
    async fn labels_enroll_notify_and_restart_independently_and_persist_across_missing_poll() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let summaries = labelled_summary("true", "false");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summaries]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(labelled_inspection("true", "false")),
                Ok(labelled_inspection("true", "false")),
            ]))),
        };
        let (engine, starts) = engine(docker.clone(), sidecar.clone());
        let config = ExpectedContainersConfig::parse("{}").expect("watch labels");
        let mut journal = ExpectedJournal::default();
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("label enrollment");
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(221, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("notify-only grace");
        assert_eq!(report.notifications.len(), 1);
        assert_eq!(starts.load(Ordering::Acquire), 0);
        assert_eq!(journal.targets["memento"].label_notify, Some(true));
        assert_eq!(journal.targets["memento"].label_restart, Some(false));

        *docker.summaries.lock().expect("summaries") = Ok(Vec::new());
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(222, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("persisted missing target");
        assert_eq!(report.notifications, Vec::<Notification>::new());
        assert_eq!(starts.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn label_notify_false_overrides_explicit_inventory_notification() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("false", "false")]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(labelled_inspection("false", "false")),
                Ok(labelled_inspection("false", "false")),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = config(false);
        let mut journal = ExpectedJournal::default();
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("enroll false override");
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(111, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("false override");
        assert_eq!(report.notifications, Vec::<Notification>::new());
        assert_eq!(starts.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn restart_only_label_starts_without_notices() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let mut first = inspection(false, Some("unhealthy"), "exited");
        first["Config"]["Labels"] = json!({EXPECTED_RESTART_LABEL: "true"});
        let second = first.clone();
        let preflight = second.clone();
        let mut healthy = inspection(true, Some("healthy"), "running");
        healthy["Config"]["Labels"] = json!({EXPECTED_RESTART_LABEL: "true"});
        let mut summary = summary();
        summary.labels = BTreeMap::from([(EXPECTED_RESTART_LABEL.into(), "true".into())]);
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![summary]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(first),
                Ok(second),
                Ok(preflight),
                Ok(healthy),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = ExpectedContainersConfig::parse("{}").expect("labels-only config");
        let mut journal = ExpectedJournal::default();
        engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("enroll restart-only");
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(221, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("restart-only action");
        assert_eq!(starts.load(Ordering::Acquire), 1);
        assert_eq!(report.notifications, Vec::<Notification>::new());
    }

    #[tokio::test]
    async fn confirmed_missing_alerts_but_never_starts() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(Vec::new()))),
            inspections: Arc::new(Mutex::new(VecDeque::new())),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = config(true);
        let mut journal = ExpectedJournal::default();
        let first = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(100, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("start outage");
        assert_eq!(first.notifications, Vec::<Notification>::new());
        let second = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(111, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("missing alert");
        assert_eq!(second.notifications.len(), 1);
        assert!(second.notifications[0].body.contains("missing"));
        assert_eq!(starts.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn malformed_ambiguous_and_api_error_never_authorize_start_or_alert() {
        for (summary, inspection, expected_warning) in [
            (
                Ok(vec![summary()]),
                Err("api failed".into()),
                "Docker inspect",
            ),
            (
                Ok(vec![summary(), summary()]),
                Ok(Value::Null),
                "multiple containers",
            ),
            (
                Ok(vec![summary()]),
                Ok(
                    json!({"Id":"stable-id","Name":"/other","State":{"Running":false,"Status":"exited"},"Config":{"Labels":{}}}),
                ),
                "canonical inspect name",
            ),
        ] {
            let directory = tempfile::tempdir().expect("temp");
            let sidecar = ExpectedStateStore::from_primary(directory.path().join("state.json"))
                .expect("sidecar");
            let docker = FakeDocker {
                summaries: Arc::new(Mutex::new(summary)),
                inspections: Arc::new(Mutex::new(VecDeque::from([inspection]))),
            };
            let (engine, starts) = engine(docker, sidecar.clone());
            let config = config(true);
            let mut journal = ExpectedJournal::default();
            let report = engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(1_000, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("safe hold");
            assert_eq!(report.notifications, Vec::<Notification>::new());
            assert_eq!(starts.load(Ordering::Acquire), 0);
            if !expected_warning.is_empty() {
                assert!(
                    report
                        .warnings
                        .iter()
                        .any(|warning| warning.contains(expected_warning))
                );
            }
        }
    }

    #[tokio::test]
    async fn stale_restart_summary_requires_current_exact_restart_label() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let unlabeled = inspection(false, Some("unhealthy"), "exited");
        let labelled = labelled_inspection("false", "true");
        let healthy = labelled_inspection_with_readiness("true", "true", true, Some("healthy"));
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("false", "true")]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(unlabeled.clone()),
                Ok(unlabeled),
                Ok(labelled.clone()),
                Ok(labelled),
                Ok(healthy),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = ExpectedContainersConfig::parse("{}").expect("label watcher");
        let mut journal = ExpectedJournal::default();
        for second in [100, 221] {
            engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(second, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("unlabeled exact inspect");
        }
        assert_eq!(starts.load(Ordering::Acquire), 0);
        let report = engine
            .reconcile_expected(
                &config,
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(222, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("fresh restart grant");
        assert_eq!(starts.load(Ordering::Acquire), 1);
        assert_eq!(report.notifications, Vec::<Notification>::new());
    }

    #[tokio::test]
    async fn remembered_enrollment_cannot_restart_unlabeled_replacement() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let mut replacement = summary();
        replacement.id = "replacement-id".into();
        replacement.labels.clear();
        let mut inspect = inspection(false, Some("unhealthy"), "exited");
        inspect["Id"] = json!("replacement-id");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![replacement]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(inspect.clone()),
                Ok(inspect),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let mut journal = ExpectedJournal::default();
        journal.targets.insert(
            "memento".into(),
            ExpectedTargetState {
                label_notify: Some(false),
                label_restart: Some(true),
                restart_override: Some(true),
                outage_started_at: Some(0),
                container_id: Some("old-id".into()),
                ..ExpectedTargetState::default()
            },
        );
        sidecar
            .save(&journal)
            .expect("persist remembered enrollment");
        journal = sidecar.load().expect("reload remembered enrollment");
        let report = engine
            .reconcile_expected(
                &ExpectedContainersConfig::parse("{}").expect("labels-only"),
                &sidecar,
                &mut journal,
                DateTime::from_timestamp(221, 0).unwrap(),
                CancellationToken::new(),
            )
            .await
            .expect("replacement observed");
        assert_eq!(starts.load(Ordering::Acquire), 0);
        assert_eq!(report.notifications, Vec::<Notification>::new());
        assert_eq!(journal.targets["memento"].label_restart, None);
        assert_eq!(
            journal.targets["memento"].container_id.as_deref(),
            Some("replacement-id")
        );
        assert_eq!(journal.targets["memento"].attempt_count, 0);
        assert!(
            report
                .warnings
                .iter()
                .all(|warning| !warning.contains("no inspection queued"))
        );
    }

    #[tokio::test]
    async fn fresh_prestart_revocation_cannot_dispatch_engine_start() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let labelled = labelled_inspection("false", "true");
        let unlabeled = inspection(false, Some("unhealthy"), "exited");
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("false", "true")]))),
            inspections: Arc::new(Mutex::new(VecDeque::from([
                Ok(labelled.clone()),
                Ok(labelled),
                Ok(unlabeled),
            ]))),
        };
        let (engine, starts) = engine(docker, sidecar.clone());
        let config = ExpectedContainersConfig::parse("{}").expect("label watcher");
        let mut journal = ExpectedJournal::default();
        for second in [100, 221] {
            engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(second, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("pre-start revocation");
        }
        assert_eq!(starts.load(Ordering::Acquire), 0);
        assert_eq!(journal.targets["memento"].attempt_count, 0);
        assert_eq!(journal.targets["memento"].attempt_in_flight, None);
    }

    #[tokio::test]
    async fn restart_only_exhaustion_never_creates_durable_notices() {
        let directory = tempfile::tempdir().expect("temp");
        let sidecar =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("sidecar");
        let stopped = labelled_inspection("false", "true");
        let mut inspections = VecDeque::new();
        inspections.push_back(Ok(stopped.clone()));
        for _ in 0..2 {
            inspections.extend([
                Ok(stopped.clone()),
                Ok(stopped.clone()),
                Ok(stopped.clone()),
            ]);
        }
        inspections.push_back(Ok(stopped));
        let docker = FakeDocker {
            summaries: Arc::new(Mutex::new(Ok(vec![labelled_summary("false", "true")]))),
            inspections: Arc::new(Mutex::new(inspections)),
        };
        let (engine, starts) = engine_with_start_result(docker, sidecar.clone(), true);
        let config = ExpectedContainersConfig::parse(
            r#"{"start_attempt_limit":2,"start_backoff_seconds":5}"#,
        )
        .expect("restart-only watcher");
        let mut journal = ExpectedJournal::default();
        for second in [100, 221, 227, 233] {
            let report = engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(second, 0).unwrap(),
                    CancellationToken::new(),
                )
                .await
                .expect("bounded restart-only attempt");
            assert_eq!(report.notifications, Vec::<Notification>::new());
            assert_eq!(
                journal.pending_notifications,
                Vec::<guerite_state::ExpectedNotice>::new()
            );
            assert_eq!(
                sidecar.load().unwrap().pending_notifications,
                Vec::<guerite_state::ExpectedNotice>::new()
            );
        }
        assert_eq!(starts.load(Ordering::Acquire), 2);
        assert_eq!(journal.targets["memento"].attempt_count, 2);
        assert!(journal.targets["memento"].exhaustion_claimed);
        assert!(sidecar.load().unwrap().targets["memento"].exhaustion_claimed);
    }

    #[tokio::test]
    async fn cancelled_or_unsafe_stopped_target_cannot_start() {
        for (cancellation, inspect) in [
            (true, inspection(false, Some("unhealthy"), "exited")),
            (
                false,
                json!({
                    "Id":"stable-id","Name":"/memento","Config":{"Labels":{}},
                    "State":{"Running":false,"Paused":true,"Restarting":false,"Status":"exited"}
                }),
            ),
        ] {
            let directory = tempfile::tempdir().expect("temp");
            let sidecar = ExpectedStateStore::from_primary(directory.path().join("state.json"))
                .expect("sidecar");
            let docker = FakeDocker {
                summaries: Arc::new(Mutex::new(Ok(vec![summary()]))),
                inspections: Arc::new(Mutex::new(VecDeque::from([Ok(inspect)]))),
            };
            let unread = Arc::clone(&docker.inspections);
            let (engine, starts) = engine(docker, sidecar.clone());
            let config = config(true);
            let mut journal = ExpectedJournal::default();
            journal.targets.insert(
                "memento".into(),
                ExpectedTargetState {
                    outage_started_at: Some(0),
                    alert_claimed: true,
                    ..ExpectedTargetState::default()
                },
            );
            let before = journal.clone();
            let token = CancellationToken::new();
            if cancellation {
                token.cancel();
            }
            engine
                .reconcile_expected(
                    &config,
                    &sidecar,
                    &mut journal,
                    DateTime::from_timestamp(100, 0).unwrap(),
                    token,
                )
                .await
                .expect("safe skip");
            assert_eq!(starts.load(Ordering::Acquire), 0);
            if cancellation {
                assert_eq!(unread.lock().expect("inspection queue").len(), 1);
                assert_eq!(journal, before);
                assert!(!sidecar.path().exists());
            }
        }
    }
}
