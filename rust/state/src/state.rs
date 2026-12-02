use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Timelike, Utc};

/// Checked/clamped elapsed-time arithmetic across Chrono's full signed range.
/// It avoids timestamp-subtraction overflow and Chrono's unchecked duration
/// constructors while retaining nanosecond precision for ordinary values.
pub(crate) fn duration_between(later: DateTime<Utc>, earlier: DateTime<Utc>) -> Duration {
    let nanoseconds = (i128::from(later.timestamp()) - i128::from(earlier.timestamp()))
        * 1_000_000_000
        + i128::from(later.nanosecond())
        - i128::from(earlier.nanosecond());
    let maximum = i128::from(i64::MAX) * 1_000_000;
    let clamped = nanoseconds.clamp(-maximum, maximum);
    let seconds = clamped.div_euclid(1_000_000_000);
    let subsecond = clamped.rem_euclid(1_000_000_000);
    Duration::new(
        i64::try_from(seconds).expect("clamped duration seconds fit i64"),
        u32::try_from(subsecond).expect("Euclidean nanosecond remainder fits u32"),
    )
    .expect("clamped nanoseconds are a valid TimeDelta")
}

/// A persisted upgrade operation, matching the fields written by Python.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpgradeState {
    pub original_image_id: Option<String>,
    pub target_image_id: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub status: String,
    pub base_name: Option<String>,
    /// Durable evidence written only by the native migration after the replacement
    /// container has been created. Python state readers ignore this optional field.
    pub replacement_id: Option<String>,
    pub old_temp_name: Option<String>,
    pub replacement_temp_name: Option<String>,
}

impl Default for UpgradeState {
    fn default() -> Self {
        Self {
            original_image_id: None,
            target_image_id: None,
            started_at: None,
            status: "unknown".to_owned(),
            base_name: None,
            replacement_id: None,
            old_temp_name: None,
            replacement_temp_name: None,
        }
    }
}

impl UpgradeState {
    pub fn in_progress() -> Self {
        Self {
            status: "in-progress".to_owned(),
            ..Self::default()
        }
    }
}

/// One container identity observed during a monitor pass.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KnownContainer {
    pub id: String,
    pub name: String,
}

/// All monitor state currently held in `guerite.monitor` globals.
///
/// Health, known-container, and upgrade maps are persisted. Restart, action,
/// notification, and in-flight data remain process-local, as they do in Python.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MonitorState {
    pub health_backoff: BTreeMap<String, DateTime<Utc>>,
    pub restart_backoff: BTreeMap<String, DateTime<Utc>>,
    pub restart_fail_count: BTreeMap<String, u64>,
    pub restart_fail_action: BTreeMap<String, String>,
    pub last_action: BTreeMap<String, DateTime<Utc>>,
    pub in_flight: BTreeSet<String>,
    pub backoff_notified: BTreeSet<String>,

    pub known_container_ids: BTreeSet<String>,
    pub known_container_names: BTreeSet<String>,
    pub known_initialized: bool,
    pub pending_detects: Vec<String>,
    pub last_detect_notify: Option<DateTime<Utc>>,
    pub guerite_created: BTreeSet<String>,

    pub upgrades: BTreeMap<String, UpgradeState>,
    pub upgrade_notified: BTreeSet<String>,
}

impl MonitorState {
    /// Apply one Python-compatible known-container observation pass.
    ///
    /// The returned names are exactly the pending detection notifications that
    /// `_track_new_containers` would add. The first observation seeds state and
    /// does not report detections, unless persisted known state initialized it.
    pub fn observe_known_containers(
        &mut self,
        containers: impl IntoIterator<Item = KnownContainer>,
    ) -> Vec<String> {
        if !self.known_initialized {
            for container in containers {
                self.known_container_ids.insert(container.id);
                self.known_container_names.insert(container.name);
            }
            self.known_initialized = true;
            return Vec::new();
        }

        let mut detected = Vec::new();
        for container in containers {
            if self.known_container_ids.contains(&container.id) {
                continue;
            }
            self.known_container_ids.insert(container.id.clone());
            if self.known_container_names.insert(container.name.clone()) {
                if self.guerite_created.contains(&container.id) {
                    self.guerite_created.remove(&container.id);
                } else {
                    self.pending_detects.push(container.name.clone());
                    detected.push(container.name);
                }
            } else if self.guerite_created.contains(&container.id) {
                self.guerite_created.remove(&container.id);
            }
        }
        detected
    }

    pub fn mark_action(&mut self, base_name: impl Into<String>, when: DateTime<Utc>) {
        let base_name = base_name.into();
        self.last_action.insert(base_name.clone(), when);
        self.in_flight.insert(base_name);
    }

    pub fn clear_in_flight(&mut self, base_name: &str) {
        self.in_flight.remove(base_name);
    }

    pub fn defer_health(&mut self, container_id: impl Into<String>, until: DateTime<Utc>) {
        self.health_backoff.insert(container_id.into(), until);
    }

    pub fn clear_restart_state(&mut self, container_id: &str, base_name: &str) {
        for key in [container_id, base_name] {
            if !key.is_empty() {
                self.restart_backoff.remove(key);
                self.restart_fail_count.remove(key);
                self.restart_fail_action.remove(key);
            }
        }
    }

    pub fn track_upgrade(&mut self, container_id: impl Into<String>, state: UpgradeState) {
        let container_id = container_id.into();
        if !container_id.is_empty() {
            self.upgrades.insert(container_id, state);
        }
    }

    /// Match Python's `_clear_tracked_upgrade_state`, which only removes the
    /// persisted upgrade entry and deliberately leaves notification evidence.
    pub fn clear_upgrade(&mut self, container_id: &str) {
        self.upgrades.remove(container_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn elapsed_arithmetic_handles_full_datetime_bounds() {
        let positive = duration_between(DateTime::<Utc>::MAX_UTC, DateTime::<Utc>::MIN_UTC);
        let negative = duration_between(DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC);
        assert!(positive > Duration::zero());
        assert_eq!(positive, -negative);
        assert!(positive < Duration::MAX);
    }

    #[test]
    fn known_container_first_pass_initializes_without_detection() {
        let mut state = MonitorState::default();
        let detected = state.observe_known_containers([KnownContainer {
            id: "id-1".into(),
            name: "app".into(),
        }]);

        assert!(detected.is_empty());
        assert!(state.known_initialized);
        assert!(state.pending_detects.is_empty());
    }

    #[test]
    fn clear_upgrade_preserves_python_notification_state() {
        let mut state = MonitorState::default();
        state.track_upgrade("id", UpgradeState::default());
        state.upgrade_notified.insert("id".into());

        state.clear_upgrade("id");

        assert!(!state.upgrades.contains_key("id"));
        assert!(state.upgrade_notified.contains("id"));
    }

    #[test]
    fn known_container_reports_only_new_names_and_respects_created_ids() {
        let mut state = MonitorState {
            known_initialized: true,
            ..MonitorState::default()
        };
        state.known_container_ids.insert("old-id".to_owned());
        state.known_container_names.insert("app".to_owned());
        state.guerite_created.insert("created-id".to_owned());

        let detected = state.observe_known_containers([
            KnownContainer {
                id: "new-app-id".into(),
                name: "app".into(),
            },
            KnownContainer {
                id: "created-id".into(),
                name: "worker".into(),
            },
            KnownContainer {
                id: "new-id".into(),
                name: "cache".into(),
            },
        ]);

        assert_eq!(detected, ["cache"]);
        assert_eq!(state.pending_detects, ["cache"]);
        assert!(!state.guerite_created.contains("created-id"));
    }
}
