use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};

use crate::CreateConfigError;

/// Preserve Engine inspect mount identity in a fresh `HostConfig`.
///
/// Docker's create request needs a volume `Source`; `Config.Volumes` declares
/// only destinations and otherwise lets Engine allocate a new anonymous
/// volume. We recover the inspected volume name and mount options, or reject
/// ambiguous/unsupported input before the lifecycle rename step can run.
pub fn preserve_volumes(attrs: &Map<String, Value>) -> Result<Option<Value>, CreateConfigError> {
    let inspect_mounts = match attrs.get("Mounts") {
        None | Some(Value::Null) => &[][..],
        Some(Value::Array(mounts)) => mounts,
        Some(value) => {
            return Err(CreateConfigError::UnsafeVolume {
                destination: "<Mounts>".into(),
                reason: format!(
                    "inspect Mounts is {}, expected array or null",
                    json_kind(value)
                ),
            });
        }
    };
    let declared_destinations = declared_volume_destinations(attrs);
    if inspect_mounts.is_empty() && declared_destinations.is_empty() {
        return Ok(attrs.get("HostConfig").cloned());
    }

    let mut host = match attrs.get("HostConfig") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(host)) => host.clone(),
        Some(value) => {
            return Err(CreateConfigError::UnsafeVolume {
                destination: "<HostConfig>".into(),
                reason: format!(
                    "cannot preserve inspect volumes into {} HostConfig",
                    json_kind(value)
                ),
            });
        }
    };
    let by_destination = index_volume_mounts(inspect_mounts)?;
    let binds = parse_bind_entries(&host)?;
    validate_volume_binds(&binds, &by_destination)?;

    let existing_mounts = match host.get("Mounts") {
        Some(Value::Array(values)) => values.clone(),
        None | Some(Value::Null) => Vec::new(),
        Some(value) => {
            return Err(CreateConfigError::UnsafeVolume {
                destination: "<HostConfig.Mounts>".into(),
                reason: format!("expected an array, found {}", json_kind(value)),
            });
        }
    };
    let mut covered =
        validate_existing_mounts(&existing_mounts, &by_destination, &declared_destinations)?;
    for bind in binds {
        if !covered.insert(bind.target.clone()) {
            return Err(CreateConfigError::UnsafeVolume {
                destination: bind.target,
                reason: "HostConfig.Binds and HostConfig.Mounts use the same Target".to_owned(),
            });
        }
    }
    let mut mounts = existing_mounts;
    let mut additions = Vec::new();
    for (destination, inspect_mount) in by_destination {
        if covered.contains(&destination) {
            continue;
        }
        additions.push(reconstruct_volume_mount(&destination, inspect_mount)?);
    }

    for destination in declared_destinations {
        if covered.contains(&destination)
            || additions
                .iter()
                .any(|mount| mount_target(mount) == Some(destination.as_str()))
        {
            continue;
        }
        return Err(CreateConfigError::UnsafeVolume {
            destination,
            reason: "declared by Config.Volumes but no matching inspect Mount source exists"
                .to_owned(),
        });
    }

    if additions.is_empty() {
        return Ok(Some(Value::Object(host)));
    }
    mounts.extend(additions);
    host.insert("Mounts".into(), Value::Array(mounts));
    Ok(Some(Value::Object(host)))
}

fn validate_existing_mounts(
    mounts: &[Value],
    inspect_volume_destinations: &BTreeMap<String, &Map<String, Value>>,
    declared_destinations: &BTreeSet<String>,
) -> Result<BTreeSet<String>, CreateConfigError> {
    let mut targets = BTreeSet::new();
    for mount in mounts {
        let Some(object) = mount.as_object() else {
            continue;
        };
        let Some(destination) = object
            .get("Target")
            .or_else(|| object.get("Destination"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        if !targets.insert(destination.to_owned()) {
            return Err(CreateConfigError::UnsafeVolume {
                destination: destination.to_owned(),
                reason: "multiple HostConfig.Mounts use the same Target".to_owned(),
            });
        }
        if !inspect_volume_destinations.contains_key(destination)
            && !declared_destinations.contains(destination)
        {
            continue;
        }
        let Some(source) = object
            .get("Source")
            .and_then(Value::as_str)
            .filter(|source| !source.is_empty())
        else {
            return Err(CreateConfigError::UnsafeVolume {
                destination: destination.to_owned(),
                reason: "HostConfig mount matches an inspect volume but has no Source".to_owned(),
            });
        };
        if object.get("Type").and_then(Value::as_str) != Some("volume") {
            return Err(CreateConfigError::UnsafeVolume {
                destination: destination.to_owned(),
                reason: "inspect volume conflicts with a non-volume HostConfig mount".to_owned(),
            });
        }
        let host_read_only = match object.get("ReadOnly") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(value)) => *value,
            Some(value) => {
                return Err(CreateConfigError::UnsafeVolume {
                    destination: destination.to_owned(),
                    reason: format!(
                        "HostConfig.Mounts ReadOnly is {}, expected boolean or null",
                        json_kind(value)
                    ),
                });
            }
        };
        if let Some(inspect) = inspect_volume_destinations.get(destination) {
            let name = inspect
                .get("Name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if source != name {
                return Err(CreateConfigError::UnsafeVolume {
                    destination: destination.to_owned(),
                    reason: format!(
                        "HostConfig.Mounts source {source:?} does not match inspect volume Name {name:?}"
                    ),
                });
            }
            if volume_read_only(
                destination,
                inspect,
                &volume_mode_options(destination, inspect)?,
            )?
            .is_some_and(|read_only| read_only != host_read_only)
            {
                return Err(CreateConfigError::UnsafeVolume {
                    destination: destination.to_owned(),
                    reason: "HostConfig.Mounts and inspect Mount disagree about read-only state"
                        .to_owned(),
                });
            }
        }
    }
    Ok(targets)
}

fn declared_volume_destinations(attrs: &Map<String, Value>) -> BTreeSet<String> {
    let Some(Value::Object(config)) = attrs.get("Config") else {
        return BTreeSet::new();
    };
    match config.get("Volumes") {
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        Some(Value::String(value)) => BTreeSet::from([value.clone()]),
        Some(Value::Object(values)) => values.keys().cloned().collect(),
        _ => BTreeSet::new(),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct BindEntry {
    source: String,
    target: String,
    mode: BTreeSet<String>,
}

fn parse_bind_entries(host: &Map<String, Value>) -> Result<Vec<BindEntry>, CreateConfigError> {
    let binds = match host.get("Binds") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(binds)) => binds,
        Some(value) => {
            return Err(CreateConfigError::UnsafeVolume {
                destination: "<HostConfig.Binds>".into(),
                reason: format!("expected an array or null, found {}", json_kind(value)),
            });
        }
    };
    binds
        .iter()
        .map(|bind| {
            let bind = bind
                .as_str()
                .ok_or_else(|| CreateConfigError::UnsafeVolume {
                    destination: "<HostConfig.Binds>".into(),
                    reason: "bind entry must be a string".to_owned(),
                })?;
            let parts = bind.split(':').collect::<Vec<_>>();
            if !(2..=3).contains(&parts.len()) {
                return Err(CreateConfigError::UnsafeVolume {
                    destination: "<HostConfig.Binds>".into(),
                    reason: format!("unsupported bind syntax {bind:?}"),
                });
            }
            let mode = parts
                .get(2)
                .into_iter()
                .flat_map(|mode| mode.split(','))
                .filter(|option| !option.is_empty())
                .map(str::to_owned)
                .collect::<BTreeSet<_>>();
            let mut propagation_count = 0;
            for option in &mode {
                if parts[0].starts_with('/')
                    && matches!(
                        option.as_str(),
                        "private" | "rprivate" | "slave" | "rslave" | "shared" | "rshared"
                    )
                {
                    propagation_count += 1;
                } else if !matches!(
                    option.as_str(),
                    "ro" | "rw" | "nocopy" | "z" | "Z" | "consistent" | "cached" | "delegated"
                ) {
                    return Err(CreateConfigError::UnsafeVolume {
                        destination: parts[1].to_owned(),
                        reason: format!("unsupported HostConfig.Binds mode option {option}"),
                    });
                }
            }
            if mode.contains("ro") && mode.contains("rw")
                || mode.contains("z") && mode.contains("Z")
                || propagation_count > 1
            {
                return Err(CreateConfigError::UnsafeVolume {
                    destination: parts[1].to_owned(),
                    reason: "conflicting HostConfig.Binds mode options".to_owned(),
                });
            }
            Ok(BindEntry {
                source: parts[0].to_owned(),
                target: parts[1].to_owned(),
                mode,
            })
        })
        .collect()
}

fn validate_volume_binds(
    binds: &[BindEntry],
    inspect_volumes: &BTreeMap<String, &Map<String, Value>>,
) -> Result<(), CreateConfigError> {
    let mut targets = BTreeSet::new();
    for bind in binds {
        if !targets.insert(&bind.target) {
            return Err(CreateConfigError::UnsafeVolume {
                destination: bind.target.clone(),
                reason: "multiple HostConfig.Binds use the same Destination".to_owned(),
            });
        }
        let Some(inspect) = inspect_volumes.get(&bind.target) else {
            continue;
        };
        let name = inspect
            .get("Name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if bind.source.starts_with('/') || bind.source != name {
            return Err(CreateConfigError::UnsafeVolume {
                destination: bind.target.clone(),
                reason: format!(
                    "HostConfig bind source {:?} does not match inspect volume Name {name:?}",
                    bind.source
                ),
            });
        }
        if volume_read_only(
            &bind.target,
            inspect,
            &volume_mode_options(&bind.target, inspect)?,
        )?
        .is_some_and(|read_only| read_only != bind.mode.contains("ro"))
        {
            return Err(CreateConfigError::UnsafeVolume {
                destination: bind.target.clone(),
                reason: "HostConfig.Binds and inspect Mount disagree about read-only state"
                    .to_owned(),
            });
        }
    }
    Ok(())
}

fn index_volume_mounts(
    mounts: &[Value],
) -> Result<BTreeMap<String, &Map<String, Value>>, CreateConfigError> {
    let mut result = BTreeMap::new();
    for mount in mounts {
        let mount = mount
            .as_object()
            .ok_or_else(|| CreateConfigError::UnsafeVolume {
                destination: "<Mounts>".into(),
                reason: "inspect Mount must be an object".to_owned(),
            })?;
        let kind = mount
            .get("Type")
            .and_then(Value::as_str)
            .filter(|kind| !kind.is_empty())
            .ok_or_else(|| CreateConfigError::UnsafeVolume {
                destination: "<Mounts>".into(),
                reason: "inspect Mount has no valid Type".to_owned(),
            })?;
        if kind != "volume" {
            continue;
        }
        let destination = mount
            .get("Destination")
            .and_then(Value::as_str)
            .ok_or_else(|| CreateConfigError::UnsafeVolume {
                destination: "<missing>".into(),
                reason: "inspect volume Mount has no Destination".to_owned(),
            })?;
        if result.insert(destination.to_owned(), mount).is_some() {
            return Err(CreateConfigError::UnsafeVolume {
                destination: destination.to_owned(),
                reason: "multiple inspect volume Mounts use the same Destination".to_owned(),
            });
        }
    }
    Ok(result)
}

fn reconstruct_volume_mount(
    destination: &str,
    inspect: &Map<String, Value>,
) -> Result<Value, CreateConfigError> {
    let source = inspect
        .get("Name")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| CreateConfigError::UnsafeVolume {
            destination: destination.to_owned(),
            reason: "inspect volume Mount has no Name/source identity".to_owned(),
        })?;
    let mut mount = Map::from_iter([
        ("Type".into(), json!("volume")),
        ("Source".into(), json!(source)),
        ("Target".into(), json!(destination)),
    ]);

    let mode_options = volume_mode_options(destination, inspect)?;
    if mode_options.contains("z") || mode_options.contains("Z") {
        return Err(CreateConfigError::UnsafeVolume {
            destination: destination.to_owned(),
            reason: "SELinux relabel options require the original HostConfig.Binds source and mode"
                .to_owned(),
        });
    }
    let unsupported = mode_options.iter().find(|option| {
        !matches!(
            **option,
            "ro" | "rw" | "nocopy" | "consistent" | "cached" | "delegated"
        )
    });
    if let Some(option) = unsupported {
        return Err(CreateConfigError::UnsafeVolume {
            destination: destination.to_owned(),
            reason: format!("unsupported inspect volume Mode option {option}"),
        });
    }
    if volume_read_only(destination, inspect, &mode_options)?.unwrap_or(false) {
        mount.insert("ReadOnly".into(), json!(true));
    }
    if let Some(consistency) = inspect_string(destination, inspect, "Consistency")? {
        mount.insert("Consistency".into(), json!(consistency));
    }

    let volume_options = volume_options(destination, inspect, &mode_options)?;
    if !volume_options.is_empty() {
        mount.insert("VolumeOptions".into(), Value::Object(volume_options));
    }
    if inspect_string(destination, inspect, "Propagation")?
        .is_some_and(|value| !value.is_empty() && value != "rprivate")
    {
        return Err(CreateConfigError::UnsafeVolume {
            destination: destination.to_owned(),
            reason: "unexpected propagation on a volume mount".to_owned(),
        });
    }
    Ok(Value::Object(mount))
}

fn volume_mode_options<'a>(
    destination: &str,
    inspect: &'a Map<String, Value>,
) -> Result<BTreeSet<&'a str>, CreateConfigError> {
    Ok(inspect_string(destination, inspect, "Mode")?
        .unwrap_or("")
        .split(',')
        .filter(|value| !value.is_empty())
        .collect())
}

fn inspect_string<'a>(
    destination: &str,
    inspect: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a str>, CreateConfigError> {
    match inspect.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(value) => Err(CreateConfigError::UnsafeVolume {
            destination: destination.to_owned(),
            reason: format!(
                "inspect {key} is {}, expected string or null",
                json_kind(value)
            ),
        }),
    }
}

fn volume_read_only(
    destination: &str,
    inspect: &Map<String, Value>,
    mode_options: &BTreeSet<&str>,
) -> Result<Option<bool>, CreateConfigError> {
    let read_only_from_rw = match inspect.get("RW") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(rw)) => Some(!rw),
        Some(value) => {
            return Err(CreateConfigError::UnsafeVolume {
                destination: destination.to_owned(),
                reason: format!(
                    "inspect RW is {}, expected boolean or null",
                    json_kind(value)
                ),
            });
        }
    };
    let read_only_from_mode = mode_options.contains("ro");
    if mode_options.contains("ro") && mode_options.contains("rw") {
        return Err(CreateConfigError::UnsafeVolume {
            destination: destination.to_owned(),
            reason: "inspect volume Mode is both ro and rw".to_owned(),
        });
    }
    if let Some(read_only) = read_only_from_rw {
        if read_only && mode_options.contains("rw") || !read_only && read_only_from_mode {
            return Err(CreateConfigError::UnsafeVolume {
                destination: destination.to_owned(),
                reason: "inspect RW and Mode disagree about read-only state".to_owned(),
            });
        }
    }
    let mode = if read_only_from_mode {
        Some(true)
    } else if mode_options.contains("rw") {
        Some(false)
    } else {
        None
    };
    Ok(read_only_from_rw.or(mode))
}

fn volume_options(
    destination: &str,
    inspect: &Map<String, Value>,
    mode_options: &BTreeSet<&str>,
) -> Result<Map<String, Value>, CreateConfigError> {
    let mut volume_options = match inspect.get("VolumeOptions") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(options)) => options.clone(),
        Some(value) => {
            return Err(CreateConfigError::UnsafeVolume {
                destination: destination.to_owned(),
                reason: format!(
                    "inspect VolumeOptions is {}, expected object or null",
                    json_kind(value)
                ),
            });
        }
    };
    let no_copy = match inspect.get("NoCopy") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(value) => {
            return Err(CreateConfigError::UnsafeVolume {
                destination: destination.to_owned(),
                reason: format!(
                    "inspect NoCopy is {}, expected boolean or null",
                    json_kind(value)
                ),
            });
        }
    };
    if no_copy || mode_options.contains("nocopy") {
        volume_options.insert("NoCopy".into(), json!(true));
    }
    Ok(volume_options)
}

fn mount_target(mount: &Value) -> Option<&str> {
    mount
        .as_object()?
        .get("Target")
        .or_else(|| mount.as_object()?.get("Destination"))
        .and_then(Value::as_str)
}

fn json_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_malformed_mount_evidence_instead_of_dropping_an_effective_mount() {
        for mounts in [json!({}), json!([null]), json!([{}])] {
            let attrs = json!({"Mounts": mounts, "HostConfig": {}});
            let error = preserve_volumes(attrs.as_object().unwrap()).unwrap_err();
            assert!(
                matches!(error, CreateConfigError::UnsafeVolume { destination, .. } if destination == "<Mounts>")
            );
        }
        let attrs = json!({"Mounts": null, "HostConfig": {"NetworkMode":"none"}});
        assert_eq!(
            preserve_volumes(attrs.as_object().unwrap()).unwrap(),
            Some(attrs["HostConfig"].clone())
        );
    }

    #[test]
    fn rejects_invalid_mode_even_for_an_explicit_existing_bind() {
        let attrs = json!({
            "Mounts":[{"Type":"volume","Destination":"/data","Name":"fixture-data","Mode":{},"RW":true}],
            "HostConfig":{"Binds":["fixture-data:/data"]}
        });
        let error = preserve_volumes(attrs.as_object().unwrap()).unwrap_err();
        assert_eq!(
            error.to_string(),
            "unsafe volume preservation for destination /data: inspect Mode is object, expected string or null"
        );
    }

    #[test]
    fn refuses_untyped_options_when_reconstructing_a_volume() {
        for key in ["Propagation", "Consistency"] {
            let mut attrs =
                json!({"Mounts":[{"Type":"volume","Destination":"/data","Name":"fixture-data"}]});
            attrs["Mounts"][0][key] = json!(["rprivate"]);
            let error = preserve_volumes(attrs.as_object().unwrap()).unwrap_err();
            assert!(
                matches!(error, CreateConfigError::UnsafeVolume { destination, reason } if destination == "/data" && reason.contains(key))
            );
        }
    }
}
