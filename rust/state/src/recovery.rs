use std::sync::LazyLock;

use chrono::{DateTime, Duration, Utc};
use regex::Regex;

use crate::state::{MonitorState, UpgradeState, duration_between};

static EXTENDED_RECOVERY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^(?P<base>.+)-guerite-(?P<kind>old|new|failed)-(?P<suffix>[^-]+)-(?P<ts>\d+)-(?P<count>\d+)(?:\n)?\z",
    )
    .expect("valid extended recovery expression")
});

static SIMPLE_RECOVERY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?P<base>.+)-guerite-(?P<kind>old|new|failed)-(?P<suffix>[^-]+)\z")
        .expect("valid simple recovery expression")
});

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryType {
    Old,
    New,
    Failed,
}

impl RecoveryType {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "old" => Some(Self::Old),
            "new" => Some(Self::New),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// Parsed information from a `-guerite-` temporary/recovery container name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryInfo {
    pub base_name: String,
    pub recovery_type: RecoveryType,
    pub suffix: String,
    /// Lexical Python `int` input. Keeping the digits avoids imposing Rust
    /// integer bounds on names that Python can recognize.
    pub timestamp: Option<String>,
    /// Lexical Python `int` input. Keeping the digits avoids imposing Rust
    /// integer bounds on names that Python can recognize.
    pub fail_count: Option<String>,
}

/// Evidence for a persisted upgrade that crossed the Python stall threshold.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StalledUpgrade {
    pub container_id: String,
    pub base_name: String,
    pub age: Duration,
}

/// Parse both Python-supported recovery naming formats with Python's regex
/// order and greedy base-name backtracking. Numeric captures remain lexical so
/// arbitrarily long Python integer strings still match.
pub fn parse_recovery_info(name: &str) -> Option<RecoveryInfo> {
    if let Some(captures) = EXTENDED_RECOVERY.captures(name) {
        return Some(RecoveryInfo {
            base_name: captures["base"].to_owned(),
            recovery_type: RecoveryType::parse(&captures["kind"])?,
            suffix: captures["suffix"].to_owned(),
            timestamp: Some(captures["ts"].to_owned()),
            fail_count: Some(captures["count"].to_owned()),
        });
    }
    let captures = SIMPLE_RECOVERY.captures(name)?;
    Some(RecoveryInfo {
        base_name: captures["base"].to_owned(),
        recovery_type: RecoveryType::parse(&captures["kind"])?,
        suffix: captures["suffix"].to_owned(),
        timestamp: None,
        fail_count: None,
    })
}

/// Generate the extended name. The timestamp is explicit to avoid hidden clock use.
pub fn recovery_name(
    base_name: &str,
    recovery_type: &str,
    suffix: &str,
    timestamp: i64,
    fail_count: u64,
) -> String {
    format!("{base_name}-guerite-{recovery_type}-{suffix}-{timestamp}-{fail_count}")
}

/// Strip nested generated recovery suffixes, matching Python's repeated parse.
pub fn strip_guerite_suffix(name: &str) -> String {
    let mut current = name.to_owned();
    while let Some(parsed) = parse_recovery_info(&current) {
        current = parsed.base_name;
    }
    current
}

/// Resolve the base name exactly at the recovery call site: use a live Docker
/// name when available, otherwise a non-empty persisted base, otherwise the
/// short container ID. Live names are stripped through nested recovery suffixes.
pub fn resolve_recovery_base_name(
    container_id: &str,
    persisted_base_name: Option<&str>,
    live_name: Option<&str>,
) -> String {
    if let Some(live_name) = live_name.filter(|name| !name.is_empty()) {
        return strip_guerite_suffix(live_name);
    }
    persisted_base_name
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| short_container_id(container_id))
}

impl MonitorState {
    /// Select persisted `in-progress` upgrades whose age is strictly greater
    /// than the threshold, matching `_recover_stalled_upgrades`.
    pub fn stalled_upgrades(
        &self,
        now: DateTime<Utc>,
        stall_timeout_seconds: i64,
    ) -> Vec<StalledUpgrade> {
        self.upgrades
            .iter()
            .filter_map(|(container_id, state)| {
                if state.status != "in-progress" {
                    return None;
                }
                let started_at = state.started_at?;
                let deadline = match Duration::try_seconds(stall_timeout_seconds) {
                    Some(threshold) => {
                        Some(started_at.checked_add_signed(threshold).unwrap_or_else(|| {
                            if threshold < Duration::zero() {
                                DateTime::<Utc>::MIN_UTC
                            } else {
                                DateTime::<Utc>::MAX_UTC
                            }
                        }))
                    }
                    None if stall_timeout_seconds < 0 => Some(DateTime::<Utc>::MIN_UTC),
                    None => Some(DateTime::<Utc>::MAX_UTC),
                };
                if !deadline.is_some_and(|deadline| now > deadline) {
                    return None;
                }
                let age = duration_between(now, started_at);
                Some(StalledUpgrade {
                    container_id: container_id.clone(),
                    base_name: state
                        .base_name
                        .as_deref()
                        .filter(|name| !name.is_empty())
                        .map(str::to_owned)
                        .unwrap_or_else(|| short_container_id(container_id)),
                    age,
                })
            })
            .collect()
    }

    /// Apply the state effects after a stalled-upgrade rollback attempt.
    ///
    /// Python records `failed` in both outcomes. A successful or no-op rollback
    /// also clears restart backoff and the persisted upgrade entry; a failed
    /// rollback retains the failed entry for later manual recovery.
    pub fn complete_stalled_recovery(
        &mut self,
        container_id: &str,
        resolved_base_name: &str,
        rollback_succeeded: bool,
    ) {
        if let Some(state) = self.upgrades.get_mut(container_id) {
            state.status = "failed".to_owned();
        }
        if rollback_succeeded {
            let resolved_base_name = if resolved_base_name.is_empty() {
                short_container_id(container_id)
            } else {
                resolved_base_name.to_owned()
            };
            self.clear_restart_state(container_id, &resolved_base_name);
            // `_clear_tracked_upgrade_state` removes only `_UPGRADE_STATE`.
            // In particular, `_UPGRADE_STATE_NOTIFIED` and backoff-notification
            // evidence are not changed here.
            self.upgrades.remove(container_id);
        }
    }
}

fn short_container_id(container_id: &str) -> String {
    container_id
        .split(':')
        .next_back()
        .unwrap_or(container_id)
        .chars()
        .take(12)
        .collect()
}

/// Determine whether `_reconcile_failed_upgrades` would treat an image as a
/// manual resolution. `None` means the live image could not be read.
pub fn manual_upgrade_resolved(upgrade: &UpgradeState, current_image_id: Option<&str>) -> bool {
    if upgrade.status != "failed" {
        return false;
    }
    let Some(current_image_id) = current_image_id else {
        return false;
    };
    let original = upgrade
        .original_image_id
        .as_deref()
        .filter(|value| !value.is_empty());
    let target = upgrade
        .target_image_id
        .as_deref()
        .filter(|value| !value.is_empty());
    if original.is_some_and(|value| value == current_image_id) {
        return false;
    }
    if original.is_none() && target.is_some_and(|value| value != current_image_id) {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0)
            .single()
            .expect("valid test time")
    }

    #[test]
    fn parses_simple_and_extended_names() {
        let parsed = parse_recovery_info("web-guerite-new-deadbeef-1700000000-3")
            .expect("extended recovery name");
        assert_eq!(parsed.base_name, "web");
        assert_eq!(parsed.recovery_type, RecoveryType::New);
        assert_eq!(parsed.timestamp.as_deref(), Some("1700000000"));
        assert_eq!(parsed.fail_count.as_deref(), Some("3"));

        let parsed = parse_recovery_info("web-guerite-old-deadbeef").expect("simple name");
        assert_eq!(parsed.timestamp, None);
    }

    #[test]
    fn strips_nested_suffixes_and_preserves_python_backtracking() {
        assert_eq!(
            strip_guerite_suffix("app-guerite-old-a-guerite-new-b"),
            "app"
        );
        assert!(parse_recovery_info("app-guerite-old-a-guerite-invalid-b").is_none());
        let parsed = parse_recovery_info("app-guerite-old-a-guerite-new-b")
            .expect("greedy Python base captures the prior recovery marker");
        assert_eq!(parsed.base_name, "app-guerite-old-a");
        assert_eq!(parsed.recovery_type, RecoveryType::New);
    }

    #[test]
    fn recognizes_arbitrarily_long_numeric_runs_without_conversion() {
        let timestamp = "9".repeat(250);
        let count = "8".repeat(300);
        let parsed =
            parse_recovery_info(&format!("web-guerite-failed-deadbeef-{timestamp}-{count}"))
                .expect("long Python integer strings remain recognizable");

        assert_eq!(parsed.timestamp.as_deref(), Some(timestamp.as_str()));
        assert_eq!(parsed.fail_count.as_deref(), Some(count.as_str()));
    }

    #[test]
    fn resolves_live_name_then_nonempty_persisted_name_then_short_id() {
        assert_eq!(
            resolve_recovery_base_name(
                "sha256:abcdefghijklmnop",
                Some("persisted"),
                Some("live-guerite-old-abc123"),
            ),
            "live"
        );
        assert_eq!(
            resolve_recovery_base_name("sha256:abcdefghijklmnop", Some(""), None),
            "abcdefghijkl"
        );
    }

    #[test]
    fn stalls_strictly_after_threshold_and_applies_failure_effects() {
        let mut state = MonitorState::default();
        state.upgrades.insert(
            "id".into(),
            UpgradeState {
                started_at: Some(now() - Duration::seconds(31)),
                status: "in-progress".into(),
                base_name: Some("app".into()),
                ..UpgradeState::default()
            },
        );
        state
            .restart_backoff
            .insert("id".into(), now() + Duration::seconds(30));
        state
            .restart_backoff
            .insert("app".into(), now() + Duration::seconds(30));
        state
            .restart_backoff
            .insert("live-app".into(), now() + Duration::seconds(30));

        assert_eq!(state.stalled_upgrades(now(), 30).len(), 1);
        state.upgrade_notified.insert("id".into());
        state.backoff_notified.insert("id-backoff".into());
        state.complete_stalled_recovery("id", "live-app", false);
        assert_eq!(state.upgrades["id"].status, "failed");

        state.complete_stalled_recovery("id", "live-app", true);
        assert!(!state.upgrades.contains_key("id"));
        assert!(!state.restart_backoff.contains_key("id"));
        assert!(!state.restart_backoff.contains_key("live-app"));
        assert!(state.restart_backoff.contains_key("app"));
        assert!(state.upgrade_notified.contains("id"));
        assert!(state.backoff_notified.contains("id-backoff"));
    }

    #[test]
    fn stalled_upgrade_limits_and_empty_base_are_deterministic() {
        let mut state = MonitorState::default();
        state.upgrades.insert(
            "sha256:abcdefghijklmnop".into(),
            UpgradeState {
                started_at: Some(now()),
                status: "in-progress".into(),
                base_name: Some(String::new()),
                ..UpgradeState::default()
            },
        );

        assert!(state.stalled_upgrades(now(), i64::MAX).is_empty());
        let stalled = state.stalled_upgrades(now(), i64::MIN);
        assert_eq!(stalled.len(), 1);
        assert_eq!(stalled[0].base_name, "abcdefghijkl");
    }

    #[test]
    fn manual_resolution_matches_python_ambiguity_rules() {
        let upgrade = UpgradeState {
            status: "failed".into(),
            original_image_id: Some("old".into()),
            target_image_id: Some("new".into()),
            ..UpgradeState::default()
        };
        assert!(!manual_upgrade_resolved(&upgrade, Some("old")));
        assert!(manual_upgrade_resolved(&upgrade, Some("new")));

        let ambiguous = UpgradeState {
            status: "failed".into(),
            original_image_id: None,
            target_image_id: Some("new".into()),
            ..UpgradeState::default()
        };
        assert!(!manual_upgrade_resolved(&ambiguous, Some("other")));
        assert!(manual_upgrade_resolved(&ambiguous, Some("new")));

        let empty_original = UpgradeState {
            original_image_id: Some(String::new()),
            ..ambiguous
        };
        assert!(!manual_upgrade_resolved(&empty_original, Some("other")));
    }
}
