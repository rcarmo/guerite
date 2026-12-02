use guerite_native::{Settings, load_settings_from};
use std::collections::BTreeSet;

fn hex(value: &str) -> String {
    value
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn string(name: &str, value: &str) {
    println!("{name}\ts{}", hex(value));
}

fn optional_string(name: &str, value: Option<&str>) {
    match value {
        Some(value) => string(name, value),
        None => println!("{name}\tn"),
    }
}

fn integer(name: &str, value: i64) {
    println!("{name}\ti{value}");
}

fn optional_integer(name: &str, value: Option<i64>) {
    match value {
        Some(value) => println!("{name}\ti{value}"),
        None => println!("{name}\tn"),
    }
}

fn boolean(name: &str, value: bool) {
    println!("{name}\tb{}", u8::from(value));
}

fn set(name: &str, values: &BTreeSet<String>) {
    let values = values
        .iter()
        .map(|value| hex(value))
        .collect::<Vec<_>>()
        .join(",");
    println!("{name}\tl{values}");
}

fn dump(settings: &Settings) {
    string("docker_host", &settings.docker_host);
    string("update_label", &settings.update_label);
    string("restart_label", &settings.restart_label);
    string("recreate_label", &settings.recreate_label);
    string("health_label", &settings.health_label);
    integer("health_backoff_seconds", settings.health_backoff_seconds);
    integer(
        "health_check_timeout_seconds",
        settings.health_check_timeout_seconds,
    );
    optional_integer("prune_timeout_seconds", settings.prune_timeout_seconds);
    set("notifications", &settings.notifications);
    string("timezone", &settings.timezone);
    optional_string("pushover_token", settings.pushover_token.as_deref());
    optional_string("pushover_user", settings.pushover_user.as_deref());
    string("pushover_api", &settings.pushover_api);
    optional_string("webhook_url", settings.webhook_url.as_deref());
    boolean("dry_run", settings.dry_run);
    string("log_level", &settings.log_level);
    string("state_file", &settings.state_file);
    optional_string("prune_cron", settings.prune_cron.as_deref());
    integer("rollback_grace_seconds", settings.rollback_grace_seconds);
    integer("restart_retry_limit", settings.restart_retry_limit);
    string("depends_label", &settings.depends_label);
    integer("action_cooldown_seconds", settings.action_cooldown_seconds);
    integer(
        "upgrade_stall_timeout_seconds",
        settings.upgrade_stall_timeout_seconds,
    );
    integer("docker_connect_retries", settings.docker_connect_retries);
    integer(
        "docker_connect_backoff_seconds",
        settings.docker_connect_backoff_seconds,
    );
    boolean("monitor_only", settings.monitor_only);
    boolean("no_pull", settings.no_pull);
    boolean("no_restart", settings.no_restart);
    string("monitor_only_label", &settings.monitor_only_label);
    string("no_pull_label", &settings.no_pull_label);
    string("no_restart_label", &settings.no_restart_label);
    string("scope_label", &settings.scope_label);
    optional_string("scope", settings.scope.as_deref());
    set("include_containers", &settings.include_containers);
    set("exclude_containers", &settings.exclude_containers);
    boolean("rolling_restart", settings.rolling_restart);
    optional_integer("stop_timeout_seconds", settings.stop_timeout_seconds);
    boolean("lifecycle_hooks_enabled", settings.lifecycle_hooks_enabled);
    integer("hook_timeout_seconds", settings.hook_timeout_seconds);
    string("pre_check_label", &settings.pre_check_label);
    string("pre_update_label", &settings.pre_update_label);
    string("post_update_label", &settings.post_update_label);
    string("post_check_label", &settings.post_check_label);
    string(
        "pre_update_timeout_label",
        &settings.pre_update_timeout_label,
    );
    string(
        "post_update_timeout_label",
        &settings.post_update_timeout_label,
    );
    boolean("http_api_enabled", settings.http_api_enabled);
    string("http_api_host", &settings.http_api_host);
    integer("http_api_port", settings.http_api_port);
    optional_string("http_api_token", settings.http_api_token.as_deref());
    boolean("http_api_metrics", settings.http_api_metrics);
    boolean("run_once", settings.run_once);
}

fn main() {
    if std::env::var("GUERITE_NATIVE_PARITY_DUMP").as_deref() != Ok("1") {
        eprintln!(
            "refusing to dump live environment; set GUERITE_NATIVE_PARITY_DUMP=1 and provide synthetic GUERITE_NATIVE_PARITY_* values"
        );
        std::process::exit(2);
    }

    let settings = load_settings_from(&|name: &str| {
        std::env::var(format!("GUERITE_NATIVE_PARITY_{name}")).ok()
    });
    dump(&settings);
}
