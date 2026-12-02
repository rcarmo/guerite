//! Pure monitor policy shared by future native runtimes.
//!
//! This module deliberately has no Docker SDK types. Callers adapt SDK objects to
//! [`ContainerView`] and use the returned decisions to perform side effects.

use crate::Settings;
use serde::Deserializer;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

fn deserialize_nullable_links<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<Vec<String>>::deserialize(deserializer).map(Option::unwrap_or_default)
}

pub const MONITORED_EVENT_ACTIONS: [&str; 11] = [
    "create", "destroy", "die", "kill", "pause", "rename", "restart", "start", "stop", "unpause",
    "update",
];

pub type Labels = BTreeMap<String, String>;

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ContainerView {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub labels: Labels,
    #[serde(default)]
    pub image_id: Option<String>,
    #[serde(default)]
    pub image_tags: Vec<String>,
    #[serde(default)]
    pub config_image: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_links")]
    pub links: Vec<String>,
    #[serde(default)]
    pub running: Option<bool>,
    /// Mirrors Python's conservative DockerException path, which treats state
    /// inspection failures as running and continues to other gates.
    #[serde(default)]
    pub running_inspection_failed: bool,
    #[serde(default)]
    pub health_status: Option<String>,
    #[serde(default)]
    pub started_at: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ContainerModes {
    pub monitor_only: bool,
    pub no_pull: bool,
    pub no_restart: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HealthClass {
    Unknown,
    Healthy,
    Starting,
    Unhealthy,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct DockerEvent {
    #[serde(rename = "Type", default)]
    pub event_type: Option<String>,
    #[serde(rename = "Action", default)]
    pub action: Option<String>,
    #[serde(rename = "Actor", default)]
    pub actor: DockerEventActor,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct DockerEventActor {
    #[serde(rename = "Attributes", default)]
    pub attributes: BTreeMap<String, serde_json::Value>,
}

pub fn label_bool(labels: &Labels, key: &str) -> Option<bool> {
    if key.is_empty() {
        return None;
    }
    let lowered = crate::python_strip(labels.get(key)?).to_lowercase();
    match lowered.as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

pub fn effective_setting(labels: &Labels, key: &str, default: bool) -> bool {
    label_bool(labels, key).unwrap_or(default)
}

pub fn resolve_container_modes(container: &ContainerView, settings: &Settings) -> ContainerModes {
    let monitor_only = effective_setting(
        &container.labels,
        &settings.monitor_only_label,
        settings.monitor_only,
    );
    ContainerModes {
        monitor_only,
        no_pull: effective_setting(&container.labels, &settings.no_pull_label, settings.no_pull),
        no_restart: monitor_only
            || effective_setting(
                &container.labels,
                &settings.no_restart_label,
                settings.no_restart,
            ),
    }
}

/// Checks an action gate using integer Unix microseconds throughout.
/// Python datetimes retain microsecond precision; callers must not truncate it.
pub fn action_allowed(
    in_flight: bool,
    last_action_us: Option<i64>,
    now_us: i64,
    cooldown_us: i64,
) -> bool {
    if in_flight {
        return false;
    }
    last_action_us.is_none_or(|last| now_us.saturating_sub(last) >= cooldown_us)
}

/// Same integer Unix-microsecond clock domain as [`action_allowed`].
pub fn backoff_allowed(next_allowed_us: Option<i64>, now_us: i64) -> bool {
    next_allowed_us.is_none_or(|next| now_us >= next)
}

pub fn short_id(identifier: Option<&str>) -> String {
    identifier
        .and_then(|identifier| identifier.rsplit(':').next())
        .map(|identifier| identifier.chars().take(12).collect())
        .unwrap_or_else(|| "unknown".into())
}

pub fn needs_update(current_image_id: Option<&str>, pulled_image_id: Option<&str>) -> bool {
    current_image_id != pulled_image_id
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImageInspectionError {
    ContainerImage,
    PulledImage,
}

/// Preserves absent IDs (`Ok(None)`) versus an inspect failure (`Err`).
pub fn inspect_needs_update(
    current_image_id: Result<Option<&str>, ImageInspectionError>,
    pulled_image_id: Result<Option<&str>, ImageInspectionError>,
) -> Result<bool, ImageInspectionError> {
    Ok(current_image_id? != pulled_image_id?)
}

pub fn get_image_reference(container: &ContainerView) -> Option<String> {
    container.image_tags.first().cloned().or_else(|| {
        container
            .config_image
            .as_deref()
            .filter(|image| !image.is_empty() && !image.starts_with("sha256:"))
            .map(str::to_owned)
    })
}

pub fn image_display_name(
    container: Option<&ContainerView>,
    image_ref: Option<&str>,
    image_id: Option<&str>,
) -> String {
    if let Some(image_ref) = image_ref.filter(|value| !value.is_empty()) {
        return image_ref.into();
    }
    if let Some(container) = container {
        if let Some(config_image) = container
            .config_image
            .as_deref()
            .filter(|image| !image.is_empty() && !image.starts_with("sha256:"))
        {
            return config_image.into();
        }
        if let Some(tag) = container.image_tags.first() {
            return tag.clone();
        }
    }
    if let Some(image_id) = image_id.filter(|value| !value.is_empty()) {
        return short_id(Some(image_id));
    }
    "unknown".into()
}

pub fn clean_cron_expression(value: Option<&str>) -> Option<String> {
    let mut cleaned = crate::python_strip(value?).to_owned();
    if cleaned.len() >= 2 && cleaned.starts_with('[') && cleaned.ends_with(']') {
        cleaned = crate::python_strip(&cleaned[1..cleaned.len() - 1]).to_owned();
    }
    if (cleaned.starts_with('"') && cleaned.ends_with('"'))
        || (cleaned.starts_with('\'') && cleaned.ends_with('\''))
    {
        cleaned = if cleaned.len() == 1 {
            String::new()
        } else {
            crate::python_strip(&cleaned[1..cleaned.len() - 1]).to_owned()
        };
    }
    (!cleaned.is_empty()).then_some(cleaned)
}

pub fn strip_guerite_suffix(name: &str) -> String {
    let mut current = name;
    while let Some(base) = recovery_base_name(current) {
        current = base;
    }
    current.into()
}

fn recovery_base_name(name: &str) -> Option<&str> {
    let split = name.rfind("-guerite-")?;
    let (base, rest) = name.split_at(split);
    if base.is_empty() {
        return None;
    }
    let mut parts = rest.trim_start_matches("-guerite-").split('-');
    let kind = parts.next()?;
    if !matches!(kind, "old" | "new" | "failed") {
        return None;
    }
    let suffix = parts.next()?;
    if suffix.is_empty() {
        return None;
    }
    let remaining: Vec<_> = parts.collect();
    match remaining.as_slice() {
        [] => Some(base),
        [timestamp, fail_count]
            if !timestamp.is_empty()
                && timestamp.bytes().all(|byte| byte.is_ascii_digit())
                && !fail_count.is_empty()
                && fail_count.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            Some(base)
        }
        _ => None,
    }
}

pub fn link_dependencies(container: &ContainerView) -> BTreeSet<String> {
    container
        .links
        .iter()
        .filter_map(|entry| {
            entry
                .split_once(':')
                .map_or(Some(entry.as_str()), |(target, _)| Some(target))
        })
        .map(|target| target.trim_start_matches('/'))
        .filter(|target| !target.is_empty())
        .map(strip_guerite_suffix)
        .collect()
}

pub fn label_dependencies(container: &ContainerView, settings: &Settings) -> BTreeSet<String> {
    container
        .labels
        .get(&settings.depends_label)
        .into_iter()
        .flat_map(|raw| raw.split(','))
        .map(crate::python_strip)
        .filter(|item| !item.is_empty())
        .map(strip_guerite_suffix)
        .collect()
}

pub fn base_name(container: &ContainerView) -> String {
    if container.name.is_empty() {
        "unknown".into()
    } else {
        strip_guerite_suffix(&container.name)
    }
}

/// Readiness policy used by `run_once`: unknown dependencies are ignored and
/// known monitored dependencies must be running and not unhealthy.
pub fn dependencies_ready(
    container: &ContainerView,
    settings: &Settings,
    monitored: &[ContainerView],
) -> bool {
    let monitored = monitored
        .iter()
        .map(|container| (base_name(container), container))
        .collect::<BTreeMap<_, _>>();
    let dependencies = link_dependencies(container)
        .union(&label_dependencies(container, settings))
        .cloned()
        .collect::<BTreeSet<_>>();
    dependencies.iter().all(|dependency| {
        monitored
            .get(dependency)
            .is_none_or(|dependency_container| {
                (dependency_container.running_inspection_failed
                    || dependency_container.running == Some(true))
                    && !is_unhealthy(dependency_container.health_status.as_deref())
            })
    })
}

pub fn topological_order(
    names: &BTreeSet<String>,
    dependencies: &BTreeMap<String, BTreeSet<String>>,
) -> Vec<String> {
    let mut incoming: BTreeMap<_, _> = names
        .iter()
        .map(|name| {
            (
                name.clone(),
                dependencies
                    .get(name)
                    .into_iter()
                    .flatten()
                    .filter(|dependency| names.contains(*dependency))
                    .cloned()
                    .collect::<BTreeSet<_>>(),
            )
        })
        .collect();
    let mut ready: BTreeSet<String> = incoming
        .iter()
        .filter(|(_, incoming)| incoming.is_empty())
        .map(|(name, _)| name.clone())
        .collect();
    let mut result = Vec::with_capacity(names.len());

    while let Some(current) = ready.pop_first() {
        result.push(current.clone());
        for (other, incoming_dependencies) in &mut incoming {
            if incoming_dependencies.remove(&current) && incoming_dependencies.is_empty() {
                ready.insert(other.clone());
            }
        }
    }

    if result.len() == names.len() {
        result
    } else {
        names.iter().cloned().collect()
    }
}

pub fn order_by_compose(containers: &[ContainerView], settings: &Settings) -> Vec<ContainerView> {
    let mut groups: Vec<(Option<String>, Vec<&ContainerView>)> = Vec::new();
    for container in containers {
        let compose_project = container.labels.get("com.docker.compose.project").cloned();
        if let Some((_, items)) = groups
            .iter_mut()
            .find(|(project, _)| project == &compose_project)
        {
            items.push(container);
        } else {
            groups.push((compose_project, vec![container]));
        }
    }

    let mut result = Vec::with_capacity(containers.len());
    for (_, items) in groups {
        if items.len() == 1 {
            result.push(items[0].clone());
            continue;
        }
        let mut names = BTreeMap::new();
        let mut dependencies = BTreeMap::new();
        for container in items {
            let name = base_name(container);
            let deps = link_dependencies(container)
                .union(&label_dependencies(container, settings))
                .cloned()
                .collect();
            names.insert(name.clone(), container);
            dependencies.insert(name, deps);
        }
        let all_names = names.keys().cloned().collect();
        for container_name in topological_order(&all_names, &dependencies) {
            if let Some(container) = names.get(&container_name) {
                result.push((*container).clone());
            }
        }
    }
    result
}

pub fn health_class(status: Option<&str>) -> HealthClass {
    match status.map(str::to_lowercase).as_deref() {
        None => HealthClass::Unknown,
        Some("healthy") => HealthClass::Healthy,
        Some("starting") => HealthClass::Starting,
        Some(_) => HealthClass::Unhealthy,
    }
}

pub fn is_unhealthy(status: Option<&str>) -> bool {
    health_class(status) == HealthClass::Unhealthy
}

pub fn started_recently(started_at: Option<&str>, now: &str, grace_seconds: i64) -> bool {
    let Some(started) = started_at.and_then(parse_datetime_seconds) else {
        return false;
    };
    let Some(now) = parse_datetime_seconds(now) else {
        return false;
    };
    now - started < grace_seconds as f64
}

fn parse_datetime_seconds(value: &str) -> Option<f64> {
    let value = value.strip_suffix('Z').unwrap_or(value);
    if value.len() < 19
        || !value
            .as_bytes()
            .iter()
            .enumerate()
            .filter(|(index, _)| {
                matches!(
                    index,
                    0 | 1 | 2 | 3 | 5 | 6 | 8 | 9 | 11 | 12 | 14 | 15 | 17 | 18
                )
            })
            .all(|(_, byte)| byte.is_ascii_digit())
        || value.as_bytes().get(4) != Some(&b'-')
        || value.as_bytes().get(7) != Some(&b'-')
        || value.as_bytes().get(13) != Some(&b':')
        || value.as_bytes().get(16) != Some(&b':')
    {
        return None;
    }
    let year: i64 = value.get(0..4)?.parse().ok()?;
    let month: i64 = value.get(5..7)?.parse().ok()?;
    let day: i64 = value.get(8..10)?.parse().ok()?;
    let hour: i64 = value.get(11..13)?.parse().ok()?;
    let minute: i64 = value.get(14..16)?.parse().ok()?;
    let second: i64 = value.get(17..19)?.parse().ok()?;
    if !(1..=12).contains(&month)
        || day < 1
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let remainder = value.get(19..)?;
    let (fraction, offset) = if matches!(remainder.as_bytes().first(), Some(b'.' | b',')) {
        let rest = remainder.get(1..)?;
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        let retained = digits.min(6);
        let fraction =
            rest.get(..retained)?.parse::<u64>().ok()? as f64 / 10f64.powi(retained as i32);
        (fraction, rest.get(digits..)?)
    } else {
        (0.0, remainder)
    };
    let offset_seconds = if offset.is_empty() {
        0
    } else {
        let sign = match offset.as_bytes().first()? {
            b'+' => 1,
            b'-' => -1,
            _ => return None,
        };
        let offset = offset.get(1..)?;
        if offset.len() != 5 || offset.as_bytes().get(2) != Some(&b':') {
            return None;
        }
        let hours: i64 = offset.get(..2)?.parse().ok()?;
        let minutes: i64 = offset.get(3..)?.parse().ok()?;
        if hours > 23 || minutes > 59 {
            return None;
        }
        sign * (hours * 3600 + minutes * 60)
    };
    Some(
        days_from_civil(year, month, day) as f64 * 86400.0
            + (hour * 3600 + minute * 60 + second - offset_seconds) as f64
            + fraction,
    )
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        4 | 6 | 9 | 11 => 30,
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        _ => 31,
    }
}

fn days_from_civil(mut year: i64, month: i64, day: i64) -> i64 {
    year -= i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let shifted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * shifted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146097 + day_of_era - 719468
}

pub fn is_monitored_event(event: &DockerEvent, settings: &Settings) -> bool {
    if event.event_type.as_deref() != Some("container")
        || !event
            .action
            .as_deref()
            .is_some_and(|action| MONITORED_EVENT_ACTIONS.contains(&action))
    {
        return false;
    }
    [
        &settings.update_label,
        &settings.restart_label,
        &settings.recreate_label,
        &settings.health_label,
    ]
    .iter()
    .any(|label| event.actor.attributes.contains_key(*label))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn modes_preserve_global_defaults_and_monitor_only_gate() {
        let settings = Settings {
            no_pull: true,
            ..Settings::default()
        };
        let container = ContainerView {
            labels: BTreeMap::from([
                (settings.monitor_only_label.clone(), "YES".into()),
                (settings.no_restart_label.clone(), "false".into()),
                (settings.no_pull_label.clone(), "invalid".into()),
            ]),
            ..ContainerView::default()
        };
        assert_eq!(
            resolve_container_modes(&container, &settings),
            ContainerModes {
                monitor_only: true,
                no_pull: true,
                no_restart: true,
            }
        );
    }

    #[test]
    fn action_and_backoff_gates_match_boundaries() {
        assert!(!action_allowed(true, None, 100_000_000, 60_000_000));
        assert!(!action_allowed(
            false,
            Some(50_000_000),
            109_999_999,
            60_000_000
        ));
        assert!(action_allowed(
            false,
            Some(50_000_000),
            110_000_000,
            60_000_000
        ));
        assert!(!backoff_allowed(Some(111), 110));
        assert!(backoff_allowed(Some(110), 110));
    }

    #[test]
    fn image_helpers_strip_ids_and_prefer_tags() {
        let container = ContainerView {
            image_tags: vec!["repo/app:v2".into()],
            config_image: Some("repo/app:config".into()),
            ..ContainerView::default()
        };
        assert_eq!(short_id(Some("sha256:abc123def456789")), "abc123def456");
        assert_eq!(
            get_image_reference(&container).as_deref(),
            Some("repo/app:v2")
        );
        assert!(needs_update(Some("sha256:a"), None));
        assert_eq!(
            inspect_needs_update(
                Err(ImageInspectionError::ContainerImage),
                Ok(Some("sha256:b"))
            ),
            Err(ImageInspectionError::ContainerImage)
        );
        assert!(needs_update(Some("sha256:a"), Some("sha256:b")));
        assert_eq!(
            image_display_name(Some(&container), None, None),
            "repo/app:config"
        );
    }

    #[test]
    fn cron_cleaning_matches_nested_wrappers_and_empty_values() {
        assert_eq!(clean_cron_expression(None), None);
        assert_eq!(
            clean_cron_expression(Some(" [ ' 0 1 * * * ' ] ")),
            Some("0 1 * * *".into())
        );
        assert_eq!(clean_cron_expression(Some(" [ ] ")), None);
        assert_eq!(clean_cron_expression(Some("[")), Some("[".into()));
        assert_eq!(clean_cron_expression(Some("'")), None);
    }

    #[test]
    fn dependencies_are_extracted_and_cycles_sort() {
        let settings = Settings::default();
        let db = ContainerView {
            name: "db".into(),
            running: Some(true),
            labels: BTreeMap::from([("com.docker.compose.project".into(), "stack".into())]),
            ..ContainerView::default()
        };
        let app = ContainerView {
            name: "app-guerite-new-deadbeef".into(),
            labels: BTreeMap::from([
                (settings.depends_label.clone(), "db,cache".into()),
                ("com.docker.compose.project".into(), "stack".into()),
            ]),
            links: vec!["/db:database".into()],
            ..ContainerView::default()
        };
        assert_eq!(base_name(&app), "app");
        assert!(label_dependencies(&app, &settings).contains("db"));
        assert!(link_dependencies(&app).contains("db"));
        assert_eq!(
            topological_order(
                &BTreeSet::from(["a".into(), "b".into()]),
                &BTreeMap::from([
                    ("a".into(), BTreeSet::from(["b".into()])),
                    ("b".into(), BTreeSet::from(["a".into()])),
                ])
            ),
            vec!["a", "b"]
        );
        let ordered = order_by_compose(&[app.clone(), db.clone()], &settings);
        assert_eq!(ordered[0].name, "db");
        assert!(dependencies_ready(
            &app,
            &settings,
            std::slice::from_ref(&db)
        ));
    }

    #[test]
    fn health_status_and_grace_are_classified() {
        assert_eq!(health_class(None), HealthClass::Unknown);
        assert_eq!(health_class(Some("STARTING")), HealthClass::Starting);
        assert!(is_unhealthy(Some("unhealthy")));
        assert!(started_recently(
            Some("2025-01-01T00:00:00.000000000Z"),
            "2025-01-01T00:00:09+00:00",
            10
        ));
        assert!(!started_recently(
            Some("invalid"),
            "2025-01-01T00:00:09Z",
            10
        ));
    }

    #[test]
    fn monitored_events_require_type_action_and_label() {
        let settings = Settings::default();
        let event = DockerEvent {
            event_type: Some("container".into()),
            action: Some("start".into()),
            actor: DockerEventActor {
                attributes: BTreeMap::from([(
                    settings.update_label.clone(),
                    serde_json::Value::String("*".into()),
                )]),
            },
        };
        assert!(is_monitored_event(&event, &settings));
        assert!(!is_monitored_event(&DockerEvent::default(), &settings));
    }

    #[test]
    fn negative_image_and_dependency_inputs_are_safe() {
        assert_eq!(short_id(None), "unknown");
        assert_eq!(get_image_reference(&ContainerView::default()), None);
        assert_eq!(
            get_image_reference(&ContainerView {
                config_image: Some(String::new()),
                ..ContainerView::default()
            }),
            None
        );
        let null_links: ContainerView =
            serde_json::from_str(r#"{"name":"app","links":null}"#).expect("null links");
        assert!(null_links.links.is_empty());
        let app = ContainerView {
            labels: BTreeMap::from([("guerite.depends_on".into(), "db".into())]),
            ..ContainerView::default()
        };
        let stopped = ContainerView {
            name: "db".into(),
            running: Some(false),
            ..ContainerView::default()
        };
        assert!(!dependencies_ready(
            &app,
            &Settings::default(),
            std::slice::from_ref(&stopped)
        ));
    }
}
