//! The Rust port of `guerite/__main__.py`.
//!
//! Replace each `unimplemented!` with the port of the source function. Return `Err` where
//! the source throws or raises: the caller gets an error there too. After changing a
//! signature, run `rust-anything refresh` to regenerate the bindings. `rust-anything diff` checks
//! behavior against what the source recorded.

#![forbid(unsafe_code)]

/// Port of `is_monitored_event` (`guerite/__main__.py:89`).
pub fn is_monitored_event(
    event: serde_json::Value,
    settings: serde_json::Value,
) -> Result<bool, String> {
    fn as_mapping(
        value: &serde_json::Value,
    ) -> Result<&serde_json::Map<String, serde_json::Value>, String> {
        value.as_object().ok_or_else(|| {
            let python_type = match value {
                serde_json::Value::Null => "NoneType",
                serde_json::Value::Bool(_) => "bool",
                serde_json::Value::Number(number) if number.is_i64() || number.is_u64() => "int",
                serde_json::Value::Number(_) => "float",
                serde_json::Value::String(_) => "str",
                serde_json::Value::Array(_) => "list",
                serde_json::Value::Object(_) => "dict",
            };
            format!("AttributeError: '{python_type}' object has no attribute 'get'")
        })
    }

    let event = as_mapping(&event)?;
    if event.get("Type") != Some(&serde_json::Value::String("container".to_string())) {
        return Ok(false);
    }

    const MONITORED_ACTIONS: &[&str] = &[
        "create", "destroy", "die", "kill", "pause", "rename", "restart", "start", "stop",
        "unpause", "update",
    ];
    let action = event.get("Action").and_then(serde_json::Value::as_str);
    if !action.is_some_and(|action| MONITORED_ACTIONS.contains(&action)) {
        return Ok(false);
    }

    let empty = serde_json::Value::Object(Default::default());
    let actor = as_mapping(event.get("Actor").unwrap_or(&empty))?;
    let attributes = as_mapping(actor.get("Attributes").unwrap_or(&empty))?;
    let settings = as_mapping(&settings)?
        .get("attrs")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| {
            "AttributeError: Settings object has no serialized attributes".to_string()
        })?;

    for name in [
        "update_label",
        "restart_label",
        "recreate_label",
        "health_label",
    ] {
        if let Some(label) = settings.get(name).and_then(serde_json::Value::as_str)
            && attributes.contains_key(label)
        {
            return Ok(true);
        }
    }
    Ok(false)
}
