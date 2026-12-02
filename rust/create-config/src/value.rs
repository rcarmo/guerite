use serde_json::{Map, Value};

pub fn python_truthy(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(false) => false,
        Value::Bool(true) => true,
        Value::Number(number) => !number.as_f64().is_some_and(|value| value == 0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
    }
}

pub fn python_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => Some(String::new()),
        Value::Bool(true) => Some("True".to_owned()),
        Value::Bool(false) => Some("False".to_owned()),
        Value::Number(value) => Some(value.to_string()),
        Value::String(value) => Some(value.clone()),
        Value::Array(_) | Value::Object(_) => None,
    }
}

pub fn split_shell_string(value: &Value) -> Result<Value, String> {
    let Value::String(command) = value else {
        return Ok(value.clone());
    };
    shell_words::split(command)
        .map(|words| Value::Array(words.into_iter().map(Value::String).collect()))
        .map_err(|error| error.to_string())
}

pub fn environment(value: Option<&Value>) -> Result<Value, ()> {
    match value {
        None | Some(Value::Null) => Ok(Value::Null),
        Some(Value::Array(values)) => Ok(Value::Array(values.clone())),
        Some(Value::Object(values)) => {
            let mut output = Vec::with_capacity(values.len());
            for (key, value) in values {
                output.push(if value.is_null() {
                    Value::String(key.clone())
                } else {
                    let text = match value {
                        Value::String(text) => text.clone(),
                        Value::Bool(true) => "True".to_owned(),
                        Value::Bool(false) => "False".to_owned(),
                        other => other.to_string(),
                    };
                    Value::String(format!("{key}={text}"))
                });
            }
            Ok(Value::Array(output))
        }
        _ => Err(()),
    }
}

pub fn labels(value: Option<&Value>) -> Result<Value, ()> {
    match value {
        None | Some(Value::Null) => Ok(Value::Null),
        Some(Value::Object(value)) => Ok(Value::Object(value.clone())),
        Some(Value::Array(values)) => {
            let mut output = Map::new();
            for value in values {
                let key = match value {
                    Value::String(value) => value.clone(),
                    _ => return Err(()),
                };
                output.insert(key, Value::String(String::new()));
            }
            Ok(Value::Object(output))
        }
        _ => Err(()),
    }
}

pub fn volumes(value: Option<&Value>) -> Result<Value, ()> {
    match value {
        None | Some(Value::Null) => Ok(Value::Null),
        Some(Value::String(path)) => Ok(Value::Object(Map::from_iter([(
            path.clone(),
            Value::Object(Map::new()),
        )]))),
        Some(Value::Array(paths)) => {
            let mut output = Map::new();
            for path in paths {
                let Value::String(path) = path else {
                    return Err(());
                };
                output.insert(path.clone(), Value::Object(Map::new()));
            }
            Ok(Value::Object(output))
        }
        Some(Value::Object(value)) => Ok(Value::Object(value.clone())),
        Some(value @ (Value::Bool(_) | Value::Number(_))) => Ok(value.clone()),
    }
}
