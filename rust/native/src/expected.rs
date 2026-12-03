use std::collections::BTreeSet;
use std::time::Duration;

use serde::Deserialize;

pub const DEFAULT_EXPECTED_POLL_SECONDS: u64 = 60;
pub const DEFAULT_EXPECTED_GRACE_SECONDS: u64 = 120;
pub const DEFAULT_EXPECTED_START_TIMEOUT_SECONDS: u64 = 30;
pub const DEFAULT_EXPECTED_START_BACKOFF_SECONDS: u64 = 60;
pub const DEFAULT_EXPECTED_START_ATTEMPT_LIMIT: u32 = 3;
pub const EXPECTED_NOTIFY_LABEL: &str = "guerite.expected.notify";
pub const EXPECTED_RESTART_LABEL: &str = "guerite.expected.restart";

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedContainersConfig {
    #[serde(default = "default_poll_seconds")]
    pub poll_seconds: u64,
    #[serde(default = "default_grace_seconds")]
    pub grace_seconds: u64,
    #[serde(default = "default_start_timeout_seconds")]
    pub start_timeout_seconds: u64,
    #[serde(default = "default_start_backoff_seconds")]
    pub start_backoff_seconds: u64,
    #[serde(default = "default_start_attempt_limit")]
    pub start_attempt_limit: u32,
    #[serde(default)]
    pub targets: Vec<ExpectedContainer>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedContainer {
    pub name: String,
    #[serde(default)]
    pub grace_seconds: Option<u64>,
    #[serde(default)]
    pub maintenance: bool,
    #[serde(default)]
    pub recover: bool,
    #[serde(default)]
    pub no_restart: bool,
    #[serde(skip)]
    pub notify: Option<bool>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExpectedConfigurationError(pub String);

impl std::fmt::Display for ExpectedConfigurationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ExpectedConfigurationError {}

impl Default for ExpectedContainersConfig {
    fn default() -> Self {
        Self {
            poll_seconds: default_poll_seconds(),
            grace_seconds: default_grace_seconds(),
            start_timeout_seconds: default_start_timeout_seconds(),
            start_backoff_seconds: default_start_backoff_seconds(),
            start_attempt_limit: default_start_attempt_limit(),
            targets: Vec::new(),
        }
    }
}

impl ExpectedContainersConfig {
    pub fn parse(raw: &str) -> Result<Self, ExpectedConfigurationError> {
        if raw.len() > 65_536 {
            return Err(ExpectedConfigurationError(
                "GUERITE_EXPECTED_CONTAINERS exceeds 65536 bytes".into(),
            ));
        }
        let config: Self = serde_json::from_str(raw).map_err(|error| {
            ExpectedConfigurationError(format!("GUERITE_EXPECTED_CONTAINERS: {error}"))
        })?;
        config.validate()?;
        Ok(config)
    }

    pub fn from_optional(raw: Option<&str>) -> Result<Option<Self>, ExpectedConfigurationError> {
        let Some(raw) = raw.map(crate::python_strip) else {
            return Ok(Some(Self::default()));
        };
        if raw.is_empty() {
            return Ok(Some(Self::default()));
        }
        Self::parse(raw).map(Some)
    }

    pub fn validate(&self) -> Result<(), ExpectedConfigurationError> {
        if !(1..=86_400).contains(&self.poll_seconds) {
            return Err(ExpectedConfigurationError(
                "GUERITE_EXPECTED_CONTAINERS poll_seconds must be 1..=86400".into(),
            ));
        }
        if self.grace_seconds > 31_536_000 {
            return Err(ExpectedConfigurationError(
                "GUERITE_EXPECTED_CONTAINERS grace_seconds exceeds one year".into(),
            ));
        }
        if self.start_timeout_seconds == 0 || self.start_timeout_seconds > 3_600 {
            return Err(ExpectedConfigurationError(
                "GUERITE_EXPECTED_CONTAINERS start_timeout_seconds must be 1..=3600".into(),
            ));
        }
        if !(1..=86_400).contains(&self.start_backoff_seconds) {
            return Err(ExpectedConfigurationError(
                "GUERITE_EXPECTED_CONTAINERS start_backoff_seconds must be 1..=86400".into(),
            ));
        }
        if self.start_attempt_limit == 0 {
            return Err(ExpectedConfigurationError(
                "GUERITE_EXPECTED_CONTAINERS start_attempt_limit must be positive".into(),
            ));
        }

        if self.targets.len() > 128 {
            return Err(ExpectedConfigurationError(
                "GUERITE_EXPECTED_CONTAINERS supports at most 128 targets".into(),
            ));
        }
        let mut names = BTreeSet::new();
        for target in &self.targets {
            let mut name = target.name.bytes();
            let valid_name = name.next().is_some_and(|byte| byte.is_ascii_alphanumeric())
                && name
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'));
            if target.name != crate::python_strip(&target.name) || !valid_name {
                return Err(ExpectedConfigurationError(format!(
                    "GUERITE_EXPECTED_CONTAINERS target name must be a non-empty exact Docker name: {:?}",
                    target.name
                )));
            }
            if target
                .grace_seconds
                .is_some_and(|seconds| seconds > 31_536_000)
            {
                return Err(ExpectedConfigurationError(format!(
                    "GUERITE_EXPECTED_CONTAINERS target {} grace_seconds exceeds one year",
                    target.name
                )));
            }
            if !names.insert(target.name.clone()) {
                return Err(ExpectedConfigurationError(format!(
                    "GUERITE_EXPECTED_CONTAINERS contains duplicate target name {}",
                    target.name
                )));
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn poll_interval(&self) -> Duration {
        Duration::from_secs(self.poll_seconds)
    }

    #[must_use]
    pub fn grace_seconds(&self, target: &ExpectedContainer) -> u64 {
        target.grace_seconds.unwrap_or(self.grace_seconds)
    }
}

const fn default_poll_seconds() -> u64 {
    DEFAULT_EXPECTED_POLL_SECONDS
}

const fn default_grace_seconds() -> u64 {
    DEFAULT_EXPECTED_GRACE_SECONDS
}

const fn default_start_timeout_seconds() -> u64 {
    DEFAULT_EXPECTED_START_TIMEOUT_SECONDS
}

const fn default_start_backoff_seconds() -> u64 {
    DEFAULT_EXPECTED_START_BACKOFF_SECONDS
}

const fn default_start_attempt_limit() -> u32 {
    DEFAULT_EXPECTED_START_ATTEMPT_LIMIT
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_defaults_and_per_target_overrides() {
        let parsed = ExpectedContainersConfig::parse(
            r#"{"targets":[{"name":"memento","recover":true,"grace_seconds":7}]}"#,
        )
        .expect("valid config");
        assert_eq!(parsed.poll_seconds, DEFAULT_EXPECTED_POLL_SECONDS);
        assert_eq!(parsed.grace_seconds(&parsed.targets[0]), 7);
    }

    #[test]
    fn blank_or_absent_config_uses_label_discovery_defaults() {
        assert_eq!(
            ExpectedContainersConfig::from_optional(None),
            Ok(Some(ExpectedContainersConfig::default()))
        );
        assert_eq!(
            ExpectedContainersConfig::from_optional(Some("  \n")),
            Ok(Some(ExpectedContainersConfig::default()))
        );
    }

    #[test]
    fn rejects_invalid_bounds_duplicate_names_and_slashes() {
        for raw in [
            r#"{"poll_seconds":0,"targets":[]}"#,
            r#"{"targets":[{"name":"a"},{"name":"a"}]}"#,
            r#"{"targets":[{"name":"/a"}]}"#,
            r#"{"targets":[{"name":"a","unknown":true}]}"#,
        ] {
            assert!(ExpectedContainersConfig::parse(raw).is_err(), "{raw}");
        }
    }
}
