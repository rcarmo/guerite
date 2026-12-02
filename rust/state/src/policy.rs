use chrono::{DateTime, Duration, Utc};

use crate::state::{MonitorState, duration_between};

/// Result of a health, restart, or action gate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GateDecision {
    Allowed,
    Deferred {
        until: DateTime<Utc>,
        remaining: Duration,
    },
    InFlight,
}

impl GateDecision {
    pub fn is_allowed(&self) -> bool {
        matches!(self, Self::Allowed)
    }
}

/// Retry action stored after an update or recreate failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    Update,
    Recreate,
}

impl Action {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "update" => Some(Self::Update),
            "recreate" => Some(Self::Recreate),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Update => "update",
            Self::Recreate => "recreate",
        }
    }
}

/// Evidence from registering a failed restart operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestartFailure {
    pub failure_count: u64,
    pub delay_seconds: i64,
    pub backoff_until: DateTime<Utc>,
    pub reached_retry_limit: bool,
}

impl MonitorState {
    pub fn health_gate(&self, container_id: &str, now: DateTime<Utc>) -> GateDecision {
        gate_at(self.health_backoff.get(container_id).copied(), now)
    }

    /// Choose the later of the container-ID and base-name restart deadlines.
    pub fn restart_gate(
        &self,
        container_id: &str,
        base_name: &str,
        now: DateTime<Utc>,
    ) -> GateDecision {
        let until = [container_id, base_name]
            .into_iter()
            .filter_map(|key| self.restart_backoff.get(key).copied())
            .max();
        gate_at(until, now)
    }

    pub fn action_gate(
        &self,
        base_name: &str,
        now: DateTime<Utc>,
        cooldown_seconds: i64,
    ) -> GateDecision {
        if self.in_flight.contains(base_name) {
            return GateDecision::InFlight;
        }
        let Some(last) = self.last_action.get(base_name).copied() else {
            return GateDecision::Allowed;
        };
        let Some(cooldown) = Duration::try_seconds(cooldown_seconds) else {
            return if cooldown_seconds < 0 {
                GateDecision::Allowed
            } else {
                GateDecision::Deferred {
                    until: DateTime::<Utc>::MAX_UTC,
                    remaining: Duration::MAX,
                }
            };
        };
        let until = last.checked_add_signed(cooldown).unwrap_or_else(|| {
            if cooldown < Duration::zero() {
                DateTime::<Utc>::MIN_UTC
            } else {
                DateTime::<Utc>::MAX_UTC
            }
        });
        gate_at(Some(until), now)
    }

    /// Register a Python-compatible restart failure and calculate its backoff.
    ///
    /// The Python implementation caps each attempt at 3600 seconds, then raises
    /// the result to the retry-limit floor once the limit is reached. The second
    /// rule can intentionally exceed 3600 seconds.
    pub fn register_restart_failure(
        &mut self,
        container_id: &str,
        original_name: &str,
        now: DateTime<Utc>,
        health_backoff_seconds: i64,
        restart_retry_limit: i64,
        action: Option<Action>,
    ) -> RestartFailure {
        let failure_key = if original_name.is_empty() {
            container_id
        } else {
            original_name
        };
        let failure_count = self
            .restart_fail_count
            .get(failure_key)
            .copied()
            .unwrap_or(0)
            .saturating_add(1);

        for key in [container_id, original_name] {
            if key.is_empty() {
                continue;
            }
            self.restart_fail_count
                .insert(key.to_owned(), failure_count);
            if let Some(action) = action {
                self.restart_fail_action
                    .insert(key.to_owned(), action.as_str().to_owned());
            }
        }

        let failure_multiplier = i64::try_from(failure_count.max(1)).unwrap_or(i64::MAX);
        let linear = health_backoff_seconds.saturating_mul(failure_multiplier);
        let mut delay_seconds = linear.min(3600);
        let reached_retry_limit = restart_retry_limit <= 0
            || failure_count >= u64::try_from(restart_retry_limit).unwrap_or(u64::MAX);
        if reached_retry_limit {
            let floor = health_backoff_seconds.saturating_mul(restart_retry_limit);
            delay_seconds = delay_seconds.max(floor);
        }
        let backoff_until = match Duration::try_seconds(delay_seconds) {
            Some(delay) => now.checked_add_signed(delay).unwrap_or_else(|| {
                if delay < Duration::zero() {
                    DateTime::<Utc>::MIN_UTC
                } else {
                    DateTime::<Utc>::MAX_UTC
                }
            }),
            None if delay_seconds < 0 => DateTime::<Utc>::MIN_UTC,
            None => DateTime::<Utc>::MAX_UTC,
        };

        for key in [container_id, original_name] {
            if !key.is_empty() {
                self.restart_backoff.insert(key.to_owned(), backoff_until);
            }
        }

        RestartFailure {
            failure_count,
            delay_seconds,
            backoff_until,
            reached_retry_limit,
        }
    }

    /// Return and, when needed, clear a stored retry action exactly like
    /// Python's `_pending_retry_action`.
    pub fn pending_retry_action(
        &mut self,
        container_id: &str,
        base_name: &str,
        now: DateTime<Utc>,
        update_labeled: bool,
        recreate_labeled: bool,
    ) -> Option<Action> {
        if container_id.is_empty() {
            return None;
        }
        let raw = self
            .restart_fail_action
            .get(container_id)
            .filter(|value| !value.is_empty())
            .or_else(|| self.restart_fail_action.get(base_name));
        let action = raw.and_then(|value| Action::parse(value))?;

        let has_label = match action {
            Action::Update => update_labeled,
            Action::Recreate => recreate_labeled,
        };
        if !has_label {
            self.remove_retry_action(container_id, base_name);
            return None;
        }
        self.restart_gate(container_id, base_name, now)
            .is_allowed()
            .then_some(action)
    }

    pub fn mark_backoff_notified(&mut self, container_id: &str) -> bool {
        self.backoff_notified
            .insert(format!("{container_id}-backoff"))
    }

    fn remove_retry_action(&mut self, container_id: &str, base_name: &str) {
        for key in [container_id, base_name] {
            if !key.is_empty() {
                self.restart_fail_action.remove(key);
            }
        }
    }
}

fn gate_at(until: Option<DateTime<Utc>>, now: DateTime<Utc>) -> GateDecision {
    let Some(until) = until else {
        return GateDecision::Allowed;
    };
    if now >= until {
        GateDecision::Allowed
    } else {
        GateDecision::Deferred {
            until,
            remaining: duration_between(until, now),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2025, 12, 24, 12, 0, 0)
            .single()
            .expect("valid test time")
    }

    #[test]
    fn restart_gate_uses_later_id_or_name_deadline() {
        let mut state = MonitorState::default();
        state
            .restart_backoff
            .insert("id".into(), now() + Duration::seconds(10));
        state
            .restart_backoff
            .insert("app".into(), now() + Duration::seconds(20));

        assert_eq!(
            state.restart_gate("id", "app", now()),
            GateDecision::Deferred {
                until: now() + Duration::seconds(20),
                remaining: Duration::seconds(20),
            }
        );
    }

    #[test]
    fn action_gate_respects_in_flight_before_cooldown() {
        let mut state = MonitorState::default();
        state.in_flight.insert("app".into());
        state
            .last_action
            .insert("app".into(), now() - Duration::hours(1));

        assert_eq!(state.action_gate("app", now(), 60), GateDecision::InFlight);
    }

    #[test]
    fn restart_failure_matches_linear_cap_and_retry_floor() {
        let mut state = MonitorState::default();
        let first = state.register_restart_failure("id", "app", now(), 300, 3, None);
        let second = state.register_restart_failure("id", "app", now(), 300, 3, None);
        let third = state.register_restart_failure("id", "app", now(), 300, 3, None);

        assert_eq!(first.delay_seconds, 300);
        assert_eq!(second.delay_seconds, 600);
        assert_eq!(third.delay_seconds, 900);
        assert_eq!(state.restart_fail_count["id"], 3);
        assert!(third.reached_retry_limit);

        for _ in 0..15 {
            state.register_restart_failure("id", "app", now(), 300, 3, None);
        }
        let delay = state.restart_gate("id", "app", now());
        assert!(matches!(
            delay,
            GateDecision::Deferred { remaining, .. }
                if remaining.num_seconds() == 3600
        ));
    }

    #[test]
    fn action_cooldown_signed_limits_do_not_panic() {
        let mut state = MonitorState::default();
        state.last_action.insert("app".into(), now());

        assert!(state.action_gate("app", now(), i64::MIN).is_allowed());
        assert_eq!(
            state.action_gate("app", now(), i64::MAX),
            GateDecision::Deferred {
                until: DateTime::<Utc>::MAX_UTC,
                remaining: Duration::MAX,
            }
        );
        assert!(
            state
                .action_gate("app", now(), i64::MIN / 1_000_000)
                .is_allowed()
        );
    }

    #[test]
    fn retry_limit_floor_can_exceed_per_attempt_cap() {
        let mut state = MonitorState::default();
        for _ in 0..3 {
            state.register_restart_failure("id", "app", now(), 2000, 3, None);
        }
        let result = state.register_restart_failure("id", "app", now(), 2000, 3, None);

        assert_eq!(result.delay_seconds, 6000);
    }

    #[test]
    fn retry_arithmetic_overflow_has_deterministic_bounded_deadlines() {
        let mut state = MonitorState::default();
        let retry = state.register_restart_failure("id", "app", now(), i64::MAX, 1, None);
        assert_eq!(retry.delay_seconds, i64::MAX);
        assert_eq!(retry.backoff_until, DateTime::<Utc>::MAX_UTC);

        let mut state = MonitorState::default();
        let retry = state.register_restart_failure("id", "app", now(), i64::MIN, 1, None);
        assert_eq!(retry.delay_seconds, i64::MIN);
        assert_eq!(retry.backoff_until, DateTime::<Utc>::MIN_UTC);
    }

    #[test]
    fn missing_retry_label_clears_only_pending_action() {
        let mut state = MonitorState::default();
        state
            .restart_fail_action
            .insert("id".into(), "update".into());
        state
            .restart_backoff
            .insert("id".into(), now() - Duration::seconds(1));

        assert_eq!(
            state.pending_retry_action("id", "app", now(), false, true),
            None
        );
        assert!(!state.restart_fail_action.contains_key("id"));
        assert!(state.restart_backoff.contains_key("id"));
    }
}
