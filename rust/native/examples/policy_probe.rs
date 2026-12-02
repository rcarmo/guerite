use guerite_native::Settings;
use guerite_native::monitor::{
    ContainerView, DockerEvent, ImageInspectionError, Labels, action_allowed, backoff_allowed,
    base_name, clean_cron_expression, dependencies_ready, get_image_reference, health_class,
    image_display_name, inspect_needs_update, is_monitored_event, is_unhealthy, label_dependencies,
    link_dependencies, order_by_compose, resolve_container_modes, short_id, started_recently,
    strip_guerite_suffix, topological_order,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead};

fn required_string(request: &Value, key: &str) -> String {
    request[key].as_str().unwrap_or_default().to_owned()
}

fn optional_string(request: &Value, key: &str) -> Option<String> {
    request.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn settings(request: &Value) -> Settings {
    let mut settings = Settings::default();
    if let Some(value) = request.get("monitor_only").and_then(Value::as_bool) {
        settings.monitor_only = value;
    }
    if let Some(value) = request.get("no_pull").and_then(Value::as_bool) {
        settings.no_pull = value;
    }
    if let Some(value) = request.get("no_restart").and_then(Value::as_bool) {
        settings.no_restart = value;
    }
    settings
}

fn labels(value: &Value) -> Labels {
    value
        .as_object()
        .into_iter()
        .flatten()
        .map(|(key, value)| {
            (
                key.clone(),
                value.as_str().unwrap_or(&value.to_string()).to_owned(),
            )
        })
        .collect()
}

fn decode<T: serde::de::DeserializeOwned>(value: &Value, kind: &str) -> T {
    serde_json::from_value(value.clone()).unwrap_or_else(|error| {
        eprintln!("invalid {kind} fixture: {error}");
        std::process::exit(2);
    })
}

fn image_inspection<'a>(
    request: &'a Value,
    prefix: &str,
    error: ImageInspectionError,
) -> Result<Option<&'a str>, ImageInspectionError> {
    if request
        .get(format!("{prefix}_inspect_error"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        Err(error)
    } else {
        Ok(request.get(format!("{prefix}_id")).and_then(Value::as_str))
    }
}

fn process(request: Value) -> Value {
    let operation = request["op"].as_str().unwrap_or("");
    match operation {
        "modes" => {
            let container = ContainerView {
                labels: labels(&request["labels"]),
                ..ContainerView::default()
            };
            let modes = resolve_container_modes(&container, &settings(&request));
            json!({
                "monitor_only": modes.monitor_only,
                "no_pull": modes.no_pull,
                "no_restart": modes.no_restart,
            })
        }
        "action-gates" => json!({
            "action": action_allowed(
                request["in_flight"].as_bool().unwrap_or(false),
                request.get("last_action_us").and_then(Value::as_i64),
                request["now_us"].as_i64().unwrap_or_default(),
                request["cooldown_us"].as_i64().unwrap_or_default(),
            ),
            "backoff": backoff_allowed(
                request.get("next_allowed_us").and_then(Value::as_i64),
                request["now_us"].as_i64().unwrap_or_default(),
            ),
        }),
        "images" => {
            let container: ContainerView = decode(&request["container"], "container");
            json!({
                "short_id": short_id(optional_string(&request, "id").as_deref()),
                "reference": get_image_reference(&container),
                "display": image_display_name(
                    Some(&container),
                    optional_string(&request, "image_ref").as_deref(),
                    optional_string(&request, "image_id").as_deref(),
                ),
                "needs_update": inspect_needs_update(
                    image_inspection(&request, "current", ImageInspectionError::ContainerImage),
                    image_inspection(&request, "pulled", ImageInspectionError::PulledImage),
                ).unwrap_or(false),
                "inspect_error": inspect_needs_update(
                    image_inspection(&request, "current", ImageInspectionError::ContainerImage),
                    image_inspection(&request, "pulled", ImageInspectionError::PulledImage),
                ).is_err(),
                "base_name": base_name(&container),
            })
        }
        "cron" => json!(clean_cron_expression(
            optional_string(&request, "value").as_deref()
        )),
        "dependencies" => {
            let container: ContainerView = decode(&request["container"], "container");
            let settings = Settings::default();
            let label = label_dependencies(&container, &settings);
            let links = link_dependencies(&container);
            let monitored: Vec<ContainerView> = request["monitored"]
                .as_array()
                .unwrap_or_else(|| {
                    eprintln!("invalid dependency fixture: monitored must be an array");
                    std::process::exit(2);
                })
                .iter()
                .map(|value| decode::<ContainerView>(value, "monitored container"))
                .collect();
            json!({
                "label": label,
                "links": links,
                "ready": dependencies_ready(&container, &settings, &monitored),
            })
        }
        "toposort" => {
            let names: BTreeSet<String> = request["names"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            let dependencies = request["dependencies"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(name, values)| {
                    (
                        name.clone(),
                        values
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect(),
                    )
                })
                .collect::<BTreeMap<_, _>>();
            json!(topological_order(&names, &dependencies))
        }
        "order" => {
            let containers: Vec<ContainerView> = decode(&request["containers"], "container list");
            json!(
                order_by_compose(&containers, &Settings::default())
                    .iter()
                    .map(|container| container.name.clone())
                    .collect::<Vec<_>>()
            )
        }
        "health" => {
            let status = optional_string(&request, "status");
            json!({
                "class": format!("{:?}", health_class(status.as_deref())).to_lowercase(),
                "unhealthy": is_unhealthy(status.as_deref()),
                "started_recently": started_recently(
                    optional_string(&request, "started_at").as_deref(),
                    &required_string(&request, "now"),
                    request["grace"].as_i64().unwrap_or_default(),
                ),
            })
        }
        "suffix" => json!(strip_guerite_suffix(&required_string(&request, "name"))),
        "event" => {
            let event: DockerEvent = decode(&request["event"], "event");
            json!(is_monitored_event(&event, &Settings::default()))
        }
        _ => json!({"error": format!("unknown operation: {operation}")}),
    }
}

fn main() {
    for line in io::stdin().lock().lines() {
        let line = line.unwrap_or_else(|error| {
            eprintln!("failed to read policy fixture: {error}");
            std::process::exit(2);
        });
        let request: Value = serde_json::from_str(&line).unwrap_or_else(|error| {
            eprintln!("invalid policy fixture JSON: {error}");
            std::process::exit(2);
        });
        println!("{}", process(request));
    }
}
