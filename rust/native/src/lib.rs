use std::collections::{BTreeSet, HashMap};
use std::ffi::OsString;
use std::fmt;

pub mod expected;
pub mod monitor;

pub use expected::{
    EXPECTED_NOTIFY_LABEL, EXPECTED_RESTART_LABEL, ExpectedConfigurationError, ExpectedContainer,
    ExpectedContainersConfig,
};

pub const DEFAULT_UPDATE_LABEL: &str = "guerite.update";
pub const DEFAULT_RESTART_LABEL: &str = "guerite.restart";
pub const DEFAULT_RECREATE_LABEL: &str = "guerite.recreate";
pub const DEFAULT_HEALTH_LABEL: &str = "guerite.health_check";
pub const DEFAULT_HEALTH_BACKOFF_SECONDS: i64 = 300;
pub const DEFAULT_HEALTH_CHECK_TIMEOUT_SECONDS: i64 = 120;
pub const DEFAULT_NOTIFICATIONS: &str = "update";
pub const DEFAULT_DOCKER_HOST: &str = "unix://var/run/docker.sock";
pub const DEFAULT_PUSHOVER_API: &str = "https://api.pushover.net/1/messages.json";
pub const DEFAULT_LOG_LEVEL: &str = "INFO";
pub const DEFAULT_TZ: &str = "UTC";
pub const DEFAULT_STATE_FILE: &str = "/tmp/guerite_state.json";
pub const DEFAULT_ROLLBACK_GRACE_SECONDS: i64 = 3600;
pub const DEFAULT_RESTART_RETRY_LIMIT: i64 = 3;
pub const DEFAULT_DEPENDS_LABEL: &str = "guerite.depends_on";
pub const DEFAULT_ACTION_COOLDOWN_SECONDS: i64 = 60;
pub const DEFAULT_UPGRADE_STALL_TIMEOUT_SECONDS: i64 = 1800;
pub const DEFAULT_DOCKER_CONNECT_RETRIES: i64 = 5;
pub const DEFAULT_DOCKER_CONNECT_BACKOFF_SECONDS: i64 = 5;
pub const DEFAULT_NOTIFICATION_TIMEOUT_SECONDS: i64 = 30;
pub const DEFAULT_MONITOR_ONLY: bool = false;
pub const DEFAULT_NO_PULL: bool = false;
pub const DEFAULT_NO_RESTART: bool = false;
pub const DEFAULT_MONITOR_ONLY_LABEL: &str = "guerite.monitor_only";
pub const DEFAULT_NO_PULL_LABEL: &str = "guerite.no_pull";
pub const DEFAULT_NO_RESTART_LABEL: &str = "guerite.no_restart";
pub const DEFAULT_SCOPE_LABEL: &str = "guerite.scope";
pub const DEFAULT_ROLLING_RESTART: bool = false;
pub const DEFAULT_HOOK_TIMEOUT_SECONDS: i64 = 60;
pub const DEFAULT_PRE_CHECK_LABEL: &str = "guerite.lifecycle.pre_check";
pub const DEFAULT_PRE_UPDATE_LABEL: &str = "guerite.lifecycle.pre_update";
pub const DEFAULT_POST_UPDATE_LABEL: &str = "guerite.lifecycle.post_update";
pub const DEFAULT_POST_CHECK_LABEL: &str = "guerite.lifecycle.post_check";
pub const DEFAULT_PRE_UPDATE_TIMEOUT_LABEL: &str = "guerite.lifecycle.pre_update_timeout_seconds";
pub const DEFAULT_POST_UPDATE_TIMEOUT_LABEL: &str = "guerite.lifecycle.post_update_timeout_seconds";
pub const DEFAULT_HTTP_API_ENABLED: bool = false;
pub const DEFAULT_HTTP_API_HOST: &str = "0.0.0.0";
pub const DEFAULT_HTTP_API_PORT: i64 = 8080;
pub const DEFAULT_RUN_ONCE: bool = false;
pub const DEFAULT_PRUNE_TIMEOUT_SECONDS: Option<i64> = Some(300);

pub const ALL_NOTIFICATION_EVENTS: [&str; 8] = [
    "update",
    "restart",
    "recreate",
    "health",
    "health_check",
    "startup",
    "detect",
    "prune",
];

#[derive(Clone, Eq, PartialEq)]
pub struct Settings {
    pub docker_host: String,
    pub update_label: String,
    pub restart_label: String,
    pub recreate_label: String,
    pub health_label: String,
    pub health_backoff_seconds: i64,
    pub health_check_timeout_seconds: i64,
    pub prune_timeout_seconds: Option<i64>,
    pub notifications: BTreeSet<String>,
    pub timezone: String,
    pub pushover_token: Option<String>,
    pub pushover_user: Option<String>,
    pub pushover_api: String,
    pub webhook_url: Option<String>,
    pub dry_run: bool,
    pub log_level: String,
    pub state_file: String,
    pub prune_cron: Option<String>,
    pub rollback_grace_seconds: i64,
    pub restart_retry_limit: i64,
    pub depends_label: String,
    pub action_cooldown_seconds: i64,
    pub upgrade_stall_timeout_seconds: i64,
    pub docker_connect_retries: i64,
    pub docker_connect_backoff_seconds: i64,
    pub monitor_only: bool,
    pub no_pull: bool,
    pub no_restart: bool,
    pub monitor_only_label: String,
    pub no_pull_label: String,
    pub no_restart_label: String,
    pub scope_label: String,
    pub scope: Option<String>,
    pub include_containers: BTreeSet<String>,
    pub exclude_containers: BTreeSet<String>,
    pub rolling_restart: bool,
    pub stop_timeout_seconds: Option<i64>,
    pub lifecycle_hooks_enabled: bool,
    pub hook_timeout_seconds: i64,
    pub pre_check_label: String,
    pub pre_update_label: String,
    pub post_update_label: String,
    pub post_check_label: String,
    pub pre_update_timeout_label: String,
    pub post_update_timeout_label: String,
    pub http_api_enabled: bool,
    pub http_api_host: String,
    pub http_api_port: i64,
    pub http_api_token: Option<String>,
    pub http_api_metrics: bool,
    pub run_once: bool,
    pub expected_containers: Option<String>,
}

impl fmt::Debug for Settings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Settings")
            .field("docker_host", &self.docker_host)
            .field("pushover_token", &redacted(&self.pushover_token))
            .field("pushover_user", &redacted(&self.pushover_user))
            .field("webhook_url", &redacted(&self.webhook_url))
            .field("http_api_token", &redacted(&self.http_api_token))
            .finish_non_exhaustive()
    }
}

fn redacted(value: &Option<String>) -> &'static str {
    if value.is_some() {
        "<redacted>"
    } else {
        "None"
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            docker_host: DEFAULT_DOCKER_HOST.into(),
            update_label: DEFAULT_UPDATE_LABEL.into(),
            restart_label: DEFAULT_RESTART_LABEL.into(),
            recreate_label: DEFAULT_RECREATE_LABEL.into(),
            health_label: DEFAULT_HEALTH_LABEL.into(),
            health_backoff_seconds: DEFAULT_HEALTH_BACKOFF_SECONDS,
            health_check_timeout_seconds: DEFAULT_HEALTH_CHECK_TIMEOUT_SECONDS,
            prune_timeout_seconds: DEFAULT_PRUNE_TIMEOUT_SECONDS,
            notifications: BTreeSet::from([DEFAULT_NOTIFICATIONS.into()]),
            timezone: DEFAULT_TZ.into(),
            pushover_token: None,
            pushover_user: None,
            pushover_api: DEFAULT_PUSHOVER_API.into(),
            webhook_url: None,
            dry_run: false,
            log_level: DEFAULT_LOG_LEVEL.into(),
            state_file: DEFAULT_STATE_FILE.into(),
            prune_cron: None,
            rollback_grace_seconds: DEFAULT_ROLLBACK_GRACE_SECONDS,
            restart_retry_limit: DEFAULT_RESTART_RETRY_LIMIT,
            depends_label: DEFAULT_DEPENDS_LABEL.into(),
            action_cooldown_seconds: DEFAULT_ACTION_COOLDOWN_SECONDS,
            upgrade_stall_timeout_seconds: DEFAULT_UPGRADE_STALL_TIMEOUT_SECONDS,
            docker_connect_retries: DEFAULT_DOCKER_CONNECT_RETRIES,
            docker_connect_backoff_seconds: DEFAULT_DOCKER_CONNECT_BACKOFF_SECONDS,
            monitor_only: DEFAULT_MONITOR_ONLY,
            no_pull: DEFAULT_NO_PULL,
            no_restart: DEFAULT_NO_RESTART,
            monitor_only_label: DEFAULT_MONITOR_ONLY_LABEL.into(),
            no_pull_label: DEFAULT_NO_PULL_LABEL.into(),
            no_restart_label: DEFAULT_NO_RESTART_LABEL.into(),
            scope_label: DEFAULT_SCOPE_LABEL.into(),
            scope: None,
            include_containers: BTreeSet::new(),
            exclude_containers: BTreeSet::new(),
            rolling_restart: DEFAULT_ROLLING_RESTART,
            stop_timeout_seconds: None,
            lifecycle_hooks_enabled: false,
            hook_timeout_seconds: DEFAULT_HOOK_TIMEOUT_SECONDS,
            pre_check_label: DEFAULT_PRE_CHECK_LABEL.into(),
            pre_update_label: DEFAULT_PRE_UPDATE_LABEL.into(),
            post_update_label: DEFAULT_POST_UPDATE_LABEL.into(),
            post_check_label: DEFAULT_POST_CHECK_LABEL.into(),
            pre_update_timeout_label: DEFAULT_PRE_UPDATE_TIMEOUT_LABEL.into(),
            post_update_timeout_label: DEFAULT_POST_UPDATE_TIMEOUT_LABEL.into(),
            http_api_enabled: DEFAULT_HTTP_API_ENABLED,
            http_api_host: DEFAULT_HTTP_API_HOST.into(),
            http_api_port: DEFAULT_HTTP_API_PORT,
            http_api_token: None,
            http_api_metrics: false,
            run_once: DEFAULT_RUN_ONCE,
            expected_containers: None,
        }
    }
}

pub trait Environment {
    fn get(&self, name: &str) -> Option<String>;
}

impl<F> Environment for F
where
    F: Fn(&str) -> Option<String>,
{
    fn get(&self, name: &str) -> Option<String> {
        self(name)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InvalidEnvironment {
    pub variable: String,
}

impl fmt::Display for InvalidEnvironment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "environment variable {} contains non-Unicode data",
            self.variable
        )
    }
}

impl std::error::Error for InvalidEnvironment {}

pub struct ProcessEnvironment {
    values: HashMap<String, String>,
}

const ENVIRONMENT_KEYS: &[&str] = &[
    "DOCKER_HOST",
    "GUERITE_UPDATE_LABEL",
    "GUERITE_RESTART_LABEL",
    "GUERITE_RECREATE_LABEL",
    "GUERITE_HEALTH_CHECK_LABEL",
    "GUERITE_HEALTH_CHECK_BACKOFF_SECONDS",
    "GUERITE_HEALTH_CHECK_TIMEOUT_SECONDS",
    "GUERITE_PRUNE_TIMEOUT_SECONDS",
    "GUERITE_NOTIFICATIONS",
    "GUERITE_TZ",
    "GUERITE_PUSHOVER_TOKEN",
    "GUERITE_PUSHOVER_USER",
    "GUERITE_PUSHOVER_API",
    "GUERITE_WEBHOOK_URL",
    "GUERITE_DRY_RUN",
    "GUERITE_LOG_LEVEL",
    "GUERITE_STATE_FILE",
    "GUERITE_PRUNE_CRON",
    "GUERITE_ROLLBACK_GRACE_SECONDS",
    "GUERITE_RESTART_RETRY_LIMIT",
    "GUERITE_DEPENDS_LABEL",
    "GUERITE_ACTION_COOLDOWN_SECONDS",
    "GUERITE_UPGRADE_STALL_TIMEOUT_SECONDS",
    "GUERITE_DOCKER_CONNECT_RETRIES",
    "GUERITE_DOCKER_CONNECT_BACKOFF_SECONDS",
    "GUERITE_MONITOR_ONLY",
    "GUERITE_NO_PULL",
    "GUERITE_NO_RESTART",
    "GUERITE_MONITOR_ONLY_LABEL",
    "GUERITE_NO_PULL_LABEL",
    "GUERITE_NO_RESTART_LABEL",
    "GUERITE_SCOPE_LABEL",
    "GUERITE_SCOPE",
    "GUERITE_INCLUDE_CONTAINERS",
    "GUERITE_EXCLUDE_CONTAINERS",
    "GUERITE_ROLLING_RESTART",
    "GUERITE_STOP_TIMEOUT_SECONDS",
    "GUERITE_LIFECYCLE_HOOKS",
    "GUERITE_HOOK_TIMEOUT_SECONDS",
    "GUERITE_PRE_CHECK_LABEL",
    "GUERITE_PRE_UPDATE_LABEL",
    "GUERITE_POST_UPDATE_LABEL",
    "GUERITE_POST_CHECK_LABEL",
    "GUERITE_PRE_UPDATE_TIMEOUT_LABEL",
    "GUERITE_POST_UPDATE_TIMEOUT_LABEL",
    "GUERITE_HTTP_API",
    "GUERITE_HTTP_API_HOST",
    "GUERITE_HTTP_API_PORT",
    "GUERITE_HTTP_API_TOKEN",
    "GUERITE_HTTP_API_METRICS",
    "GUERITE_RUN_ONCE",
    "GUERITE_EXPECTED_CONTAINERS",
];

impl ProcessEnvironment {
    pub fn capture() -> Result<Self, InvalidEnvironment> {
        Self::capture_from(|name| std::env::var_os(name))
    }

    fn capture_from(
        mut read: impl FnMut(&str) -> Option<OsString>,
    ) -> Result<Self, InvalidEnvironment> {
        let mut values = HashMap::new();
        for name in ENVIRONMENT_KEYS {
            if let Some(value) = read(name) {
                let value = value.into_string().map_err(|_| InvalidEnvironment {
                    variable: (*name).into(),
                })?;
                values.insert((*name).into(), value);
            }
        }
        Ok(Self { values })
    }
}

impl Environment for ProcessEnvironment {
    fn get(&self, name: &str) -> Option<String> {
        self.values.get(name).cloned()
    }
}

pub fn load_settings() -> Result<Settings, InvalidEnvironment> {
    ProcessEnvironment::capture().map(|environment| load_settings_from(&environment))
}

#[allow(clippy::too_many_lines)]
pub fn load_settings_from(environment: &impl Environment) -> Settings {
    Settings {
        docker_host: env_or(environment, "DOCKER_HOST", DEFAULT_DOCKER_HOST),
        update_label: env_or(environment, "GUERITE_UPDATE_LABEL", DEFAULT_UPDATE_LABEL),
        restart_label: env_or(environment, "GUERITE_RESTART_LABEL", DEFAULT_RESTART_LABEL),
        recreate_label: env_or(
            environment,
            "GUERITE_RECREATE_LABEL",
            DEFAULT_RECREATE_LABEL,
        ),
        health_label: env_or(
            environment,
            "GUERITE_HEALTH_CHECK_LABEL",
            DEFAULT_HEALTH_LABEL,
        ),
        health_backoff_seconds: env_int(
            environment,
            "GUERITE_HEALTH_CHECK_BACKOFF_SECONDS",
            DEFAULT_HEALTH_BACKOFF_SECONDS,
        ),
        health_check_timeout_seconds: env_int(
            environment,
            "GUERITE_HEALTH_CHECK_TIMEOUT_SECONDS",
            DEFAULT_HEALTH_CHECK_TIMEOUT_SECONDS,
        ),
        prune_timeout_seconds: env_int_optional(
            environment,
            "GUERITE_PRUNE_TIMEOUT_SECONDS",
            DEFAULT_PRUNE_TIMEOUT_SECONDS,
        ),
        notifications: env_csv_set(environment, "GUERITE_NOTIFICATIONS", DEFAULT_NOTIFICATIONS),
        timezone: env_or(environment, "GUERITE_TZ", DEFAULT_TZ),
        pushover_token: environment.get("GUERITE_PUSHOVER_TOKEN"),
        pushover_user: environment.get("GUERITE_PUSHOVER_USER"),
        pushover_api: env_or(environment, "GUERITE_PUSHOVER_API", DEFAULT_PUSHOVER_API),
        webhook_url: env_str(environment, "GUERITE_WEBHOOK_URL", None),
        dry_run: env_bool(environment, "GUERITE_DRY_RUN", false),
        log_level: env_or(environment, "GUERITE_LOG_LEVEL", DEFAULT_LOG_LEVEL).to_uppercase(),
        state_file: env_or(environment, "GUERITE_STATE_FILE", DEFAULT_STATE_FILE),
        prune_cron: env_str(environment, "GUERITE_PRUNE_CRON", None),
        rollback_grace_seconds: env_int(
            environment,
            "GUERITE_ROLLBACK_GRACE_SECONDS",
            DEFAULT_ROLLBACK_GRACE_SECONDS,
        ),
        restart_retry_limit: env_int(
            environment,
            "GUERITE_RESTART_RETRY_LIMIT",
            DEFAULT_RESTART_RETRY_LIMIT,
        ),
        depends_label: env_or(environment, "GUERITE_DEPENDS_LABEL", DEFAULT_DEPENDS_LABEL),
        action_cooldown_seconds: env_int(
            environment,
            "GUERITE_ACTION_COOLDOWN_SECONDS",
            DEFAULT_ACTION_COOLDOWN_SECONDS,
        ),
        upgrade_stall_timeout_seconds: env_int(
            environment,
            "GUERITE_UPGRADE_STALL_TIMEOUT_SECONDS",
            DEFAULT_UPGRADE_STALL_TIMEOUT_SECONDS,
        ),
        docker_connect_retries: env_int(
            environment,
            "GUERITE_DOCKER_CONNECT_RETRIES",
            DEFAULT_DOCKER_CONNECT_RETRIES,
        ),
        docker_connect_backoff_seconds: env_int(
            environment,
            "GUERITE_DOCKER_CONNECT_BACKOFF_SECONDS",
            DEFAULT_DOCKER_CONNECT_BACKOFF_SECONDS,
        ),
        monitor_only: env_bool(environment, "GUERITE_MONITOR_ONLY", DEFAULT_MONITOR_ONLY),
        no_pull: env_bool(environment, "GUERITE_NO_PULL", DEFAULT_NO_PULL),
        no_restart: env_bool(environment, "GUERITE_NO_RESTART", DEFAULT_NO_RESTART),
        monitor_only_label: env_or(
            environment,
            "GUERITE_MONITOR_ONLY_LABEL",
            DEFAULT_MONITOR_ONLY_LABEL,
        ),
        no_pull_label: env_or(environment, "GUERITE_NO_PULL_LABEL", DEFAULT_NO_PULL_LABEL),
        no_restart_label: env_or(
            environment,
            "GUERITE_NO_RESTART_LABEL",
            DEFAULT_NO_RESTART_LABEL,
        ),
        scope_label: env_or(environment, "GUERITE_SCOPE_LABEL", DEFAULT_SCOPE_LABEL),
        scope: env_str(environment, "GUERITE_SCOPE", None),
        include_containers: env_csv_list(environment, "GUERITE_INCLUDE_CONTAINERS", ""),
        exclude_containers: env_csv_list(environment, "GUERITE_EXCLUDE_CONTAINERS", ""),
        rolling_restart: env_bool(
            environment,
            "GUERITE_ROLLING_RESTART",
            DEFAULT_ROLLING_RESTART,
        ),
        stop_timeout_seconds: env_int_optional(environment, "GUERITE_STOP_TIMEOUT_SECONDS", None),
        lifecycle_hooks_enabled: env_bool(environment, "GUERITE_LIFECYCLE_HOOKS", false),
        hook_timeout_seconds: env_int(
            environment,
            "GUERITE_HOOK_TIMEOUT_SECONDS",
            DEFAULT_HOOK_TIMEOUT_SECONDS,
        ),
        pre_check_label: env_or(
            environment,
            "GUERITE_PRE_CHECK_LABEL",
            DEFAULT_PRE_CHECK_LABEL,
        ),
        pre_update_label: env_or(
            environment,
            "GUERITE_PRE_UPDATE_LABEL",
            DEFAULT_PRE_UPDATE_LABEL,
        ),
        post_update_label: env_or(
            environment,
            "GUERITE_POST_UPDATE_LABEL",
            DEFAULT_POST_UPDATE_LABEL,
        ),
        post_check_label: env_or(
            environment,
            "GUERITE_POST_CHECK_LABEL",
            DEFAULT_POST_CHECK_LABEL,
        ),
        pre_update_timeout_label: env_or(
            environment,
            "GUERITE_PRE_UPDATE_TIMEOUT_LABEL",
            DEFAULT_PRE_UPDATE_TIMEOUT_LABEL,
        ),
        post_update_timeout_label: env_or(
            environment,
            "GUERITE_POST_UPDATE_TIMEOUT_LABEL",
            DEFAULT_POST_UPDATE_TIMEOUT_LABEL,
        ),
        http_api_enabled: env_bool(environment, "GUERITE_HTTP_API", DEFAULT_HTTP_API_ENABLED),
        http_api_host: env_or(environment, "GUERITE_HTTP_API_HOST", DEFAULT_HTTP_API_HOST),
        http_api_port: env_int(environment, "GUERITE_HTTP_API_PORT", DEFAULT_HTTP_API_PORT),
        http_api_token: env_str(environment, "GUERITE_HTTP_API_TOKEN", None),
        http_api_metrics: env_bool(environment, "GUERITE_HTTP_API_METRICS", false),
        run_once: env_bool(environment, "GUERITE_RUN_ONCE", DEFAULT_RUN_ONCE),
        expected_containers: env_str(environment, "GUERITE_EXPECTED_CONTAINERS", None),
    }
}

fn env_or(environment: &impl Environment, name: &str, default: &str) -> String {
    environment.get(name).unwrap_or_else(|| default.into())
}

fn env_str(environment: &impl Environment, name: &str, default: Option<&str>) -> Option<String> {
    match environment.get(name) {
        Some(value) if python_strip(&value).is_empty() => default.map(str::to_owned),
        Some(value) => Some(python_strip(&value).into()),
        None => default.map(str::to_owned),
    }
}

fn env_bool(environment: &impl Environment, name: &str, default: bool) -> bool {
    environment.get(name).map_or(default, |value| {
        matches!(
            python_strip(&value).to_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

fn python_whitespace(character: char) -> bool {
    character.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&character)
}

pub(crate) fn python_strip(value: &str) -> &str {
    value.trim_matches(python_whitespace)
}

fn python_split_whitespace(value: &str) -> impl Iterator<Item = &str> {
    value
        .split(python_whitespace)
        .filter(|part| !part.is_empty())
}

fn env_int(environment: &impl Environment, name: &str, default: i64) -> i64 {
    environment
        .get(name)
        .and_then(|value| parse_python_int(&value))
        .unwrap_or(default)
}

fn env_int_optional(
    environment: &impl Environment,
    name: &str,
    default: Option<i64>,
) -> Option<i64> {
    environment.get(name).map_or(default, |value| {
        parse_python_int(&value)
            .filter(|parsed| *parsed >= 0)
            .or(default)
    })
}

fn parse_python_int(value: &str) -> Option<i64> {
    let value = value.trim();
    let (sign, digits) = match value.as_bytes() {
        [b'+' | b'-', rest @ ..] => (value.as_bytes()[0] as char, rest),
        _ => ('+', value.as_bytes()),
    };
    if digits.is_empty()
        || digits.first() == Some(&b'_')
        || digits.last() == Some(&b'_')
        || digits.windows(2).any(|pair| pair == b"__")
        || digits
            .iter()
            .any(|byte| !byte.is_ascii_digit() && *byte != b'_')
    {
        return None;
    }

    let normalized: String = std::iter::once(sign)
        .chain(
            digits
                .iter()
                .filter(|byte| **byte != b'_')
                .map(|byte| *byte as char),
        )
        .collect();
    normalized.parse().ok()
}

fn env_csv_set(environment: &impl Environment, name: &str, default: &str) -> BTreeSet<String> {
    let raw = env_or(environment, name, default);
    let values: BTreeSet<String> = raw
        .split(',')
        .map(python_strip)
        .filter(|item| !item.is_empty())
        .map(str::to_lowercase)
        .collect();

    if values.is_empty() {
        if default.is_empty() {
            BTreeSet::new()
        } else {
            BTreeSet::from([default.into()])
        }
    } else if values.contains("all") {
        ALL_NOTIFICATION_EVENTS
            .map(str::to_owned)
            .into_iter()
            .collect()
    } else {
        values
    }
}

fn env_csv_list(environment: &impl Environment, name: &str, default: &str) -> BTreeSet<String> {
    let raw = env_or(environment, name, default);
    if python_strip(&raw).is_empty() {
        BTreeSet::new()
    } else {
        python_split_whitespace(&raw.replace(',', " "))
            .map(str::to_owned)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn environment(values: &[(&str, &str)]) -> impl Environment + use<> {
        let values: HashMap<String, String> = values
            .iter()
            .map(|(key, value)| ((*key).into(), (*value).into()))
            .collect();
        move |name: &str| values.get(name).cloned()
    }

    #[test]
    fn defaults_match_python_settings() {
        assert_eq!(load_settings_from(&environment(&[])), Settings::default());
    }

    #[test]
    fn booleans_only_accept_pythons_truthy_spellings() {
        for value in ["1", "true", "yes", "on", " TRUE ", "YeS"] {
            let env = environment(&[("GUERITE_DRY_RUN", value)]);
            assert!(load_settings_from(&env).dry_run, "{value:?}");
        }

        for value in ["", "0", "false", "no", "off", "enabled"] {
            let env = environment(&[("GUERITE_DRY_RUN", value)]);
            assert!(!load_settings_from(&env).dry_run, "{value:?}");
        }
    }

    #[test]
    fn integers_fall_back_but_optional_negative_values_use_default() {
        let env = environment(&[
            ("GUERITE_HTTP_API_PORT", "not-an-int"),
            ("GUERITE_PRUNE_TIMEOUT_SECONDS", "0"),
            ("GUERITE_STOP_TIMEOUT_SECONDS", "-4"),
            ("GUERITE_RESTART_RETRY_LIMIT", "7"),
        ]);
        let settings = load_settings_from(&env);

        assert_eq!(settings.http_api_port, DEFAULT_HTTP_API_PORT);
        assert_eq!(settings.prune_timeout_seconds, Some(0));
        assert_eq!(settings.stop_timeout_seconds, None);
        assert_eq!(settings.restart_retry_limit, 7);
    }

    #[test]
    fn strings_preserve_direct_values_but_trim_optional_values() {
        let env = environment(&[
            ("DOCKER_HOST", ""),
            ("GUERITE_LOG_LEVEL", "debug"),
            ("GUERITE_WEBHOOK_URL", "  https://example.test/hook  "),
            ("GUERITE_SCOPE", "   "),
        ]);
        let settings = load_settings_from(&env);

        assert_eq!(settings.docker_host, "");
        assert_eq!(settings.log_level, "DEBUG");
        assert_eq!(
            settings.webhook_url.as_deref(),
            Some("https://example.test/hook")
        );
        assert_eq!(settings.scope, None);
    }

    #[test]
    fn csv_sets_follow_notification_and_container_rules() {
        let env = environment(&[
            ("GUERITE_NOTIFICATIONS", "All, custom"),
            ("GUERITE_INCLUDE_CONTAINERS", "alpha,beta gamma,alpha"),
            ("GUERITE_EXCLUDE_CONTAINERS", "   "),
        ]);
        let settings = load_settings_from(&env);

        assert_eq!(
            settings.notifications,
            ALL_NOTIFICATION_EVENTS
                .map(str::to_owned)
                .into_iter()
                .collect()
        );
        assert_eq!(
            settings.include_containers,
            BTreeSet::from(["alpha".into(), "beta".into(), "gamma".into()])
        );
        assert!(settings.exclude_containers.is_empty());
    }

    #[test]
    fn an_empty_notification_list_uses_the_default() {
        let env = environment(&[("GUERITE_NOTIFICATIONS", " , ")]);
        assert_eq!(
            load_settings_from(&env).notifications,
            BTreeSet::from([DEFAULT_NOTIFICATIONS.into()])
        );
    }

    #[test]
    fn python_c0_whitespace_is_used_for_string_rules() {
        let env = environment(&[
            ("GUERITE_DRY_RUN", "\u{1c}yes\u{1f}"),
            ("GUERITE_SCOPE", "\u{1c} production \u{1f}"),
            ("GUERITE_INCLUDE_CONTAINERS", "alpha\u{1c}beta,\u{1f}gamma"),
            ("GUERITE_HTTP_API_PORT", "\u{1c}9001\u{1f}"),
        ]);
        let settings = load_settings_from(&env);

        assert!(settings.dry_run);
        assert_eq!(settings.scope.as_deref(), Some("production"));
        assert_eq!(
            settings.include_containers,
            BTreeSet::from(["alpha".into(), "beta".into(), "gamma".into()])
        );
        assert_eq!(settings.http_api_port, DEFAULT_HTTP_API_PORT);
    }

    #[cfg(unix)]
    #[test]
    fn process_environment_rejects_non_unicode_docker_host() {
        use std::os::unix::ffi::OsStringExt;

        let mut invalid_bytes = b"unix:///tmp/".to_vec();
        invalid_bytes.push(0xff);
        invalid_bytes.extend_from_slice(b".sock");
        let invalid = OsString::from_vec(invalid_bytes);
        let error = ProcessEnvironment::capture_from(|name| {
            (name == "DOCKER_HOST").then(|| invalid.clone())
        })
        .err()
        .expect("invalid Docker host must fail");

        assert_eq!(error.variable, "DOCKER_HOST");
        assert!(error.to_string().contains("DOCKER_HOST"));
    }

    #[test]
    fn debug_output_redacts_secret_bearing_values() {
        let settings = Settings {
            pushover_token: Some("pushover-secret".into()),
            pushover_user: Some("pushover-user".into()),
            webhook_url: Some("https://example.test/?secret=value".into()),
            http_api_token: Some("http-secret".into()),
            ..Settings::default()
        };
        let rendered = format!("{settings:?}");

        assert!(!rendered.contains("pushover-secret"));
        assert!(!rendered.contains("pushover-user"));
        assert!(!rendered.contains("secret=value"));
        assert!(!rendered.contains("http-secret"));
        assert_eq!(rendered.matches("<redacted>").count(), 4);
    }
}
