use std::collections::BTreeMap;
use std::time::Duration;

use http::Method;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ListOptions {
    pub all: bool,
    pub limit: Option<i64>,
    #[serde(default)]
    pub filters: BTreeMap<String, Vec<String>>,
}

impl ListOptions {
    #[must_use]
    pub const fn running() -> Self {
        Self {
            all: false,
            limit: None,
            filters: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn all() -> Self {
        Self {
            all: true,
            limit: None,
            filters: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn with_filter(mut self, name: impl Into<String>, values: Vec<String>) -> Self {
        self.filters.insert(name.into(), values);
        self
    }

    #[must_use]
    pub fn with_label(self, label: impl Into<String>) -> Self {
        self.with_filter("label", vec![label.into()])
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct ContainerSummary {
    pub id: String,
    #[serde(rename = "Image")]
    pub image: String,
    #[serde(rename = "ImageID")]
    pub image_id: String,
    pub names: Vec<String>,
    pub state: String,
    pub status: String,
    pub labels: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct ImageSummary {
    pub id: String,
    pub repo_tags: Vec<String>,
    pub repo_digests: Vec<String>,
    pub labels: BTreeMap<String, String>,
    pub size: i64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JsonDocument {
    value: Value,
}

impl JsonDocument {
    pub(crate) fn from_value(value: Value) -> Self {
        Self { value }
    }

    #[must_use]
    pub const fn value(&self) -> &Value {
        &self.value
    }

    #[must_use]
    pub fn string(&self, path: &[&str]) -> Option<&str> {
        self.at(path).and_then(Value::as_str)
    }

    #[must_use]
    pub fn array(&self, path: &[&str]) -> Option<&[Value]> {
        self.at(path).and_then(Value::as_array).map(Vec::as_slice)
    }

    #[must_use]
    pub fn object(&self, path: &[&str]) -> Option<&Map<String, Value>> {
        self.at(path).and_then(Value::as_object)
    }

    #[must_use]
    fn at(&self, path: &[&str]) -> Option<&Value> {
        let mut current = &self.value;
        for segment in path {
            current = current.as_object()?.get(*segment)?;
        }
        Some(current)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ContainerInspect {
    document: JsonDocument,
}

impl ContainerInspect {
    pub(crate) fn from_value(value: Value) -> Self {
        Self {
            document: JsonDocument::from_value(value),
        }
    }

    #[must_use]
    pub const fn document(&self) -> &JsonDocument {
        &self.document
    }

    #[must_use]
    pub fn id(&self) -> Option<&str> {
        self.document.string(&["Id"])
    }

    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.document.string(&["Name"])
    }

    #[must_use]
    pub fn image_id(&self) -> Option<&str> {
        self.document.string(&["Image"])
    }

    #[must_use]
    pub fn image_reference(&self) -> Option<&str> {
        self.document.string(&["Config", "Image"])
    }

    #[must_use]
    pub fn labels(&self) -> Option<&Map<String, Value>> {
        self.document.object(&["Config", "Labels"])
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ImageInspect {
    document: JsonDocument,
}

impl ImageInspect {
    pub(crate) fn from_value(value: Value) -> Self {
        Self {
            document: JsonDocument::from_value(value),
        }
    }

    #[must_use]
    pub const fn document(&self) -> &JsonDocument {
        &self.document
    }

    #[must_use]
    pub fn id(&self) -> Option<&str> {
        self.document.string(&["Id"])
    }

    #[must_use]
    pub fn tags(&self) -> Option<&[Value]> {
        self.document.array(&["RepoTags"])
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DockerEvent {
    #[serde(rename = "Type")]
    pub event_type: Option<String>,
    #[serde(rename = "Action")]
    pub action: Option<String>,
    #[serde(rename = "id")]
    pub id: Option<String>,
    #[serde(rename = "Actor", default)]
    pub actor: EventActor,
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct EventActor {
    #[serde(rename = "ID")]
    pub id: Option<String>,
    #[serde(rename = "Attributes", default)]
    pub attributes: BTreeMap<String, String>,
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct EventOptions {
    pub since: Option<String>,
    pub until: Option<String>,
    #[serde(default)]
    pub filters: BTreeMap<String, Vec<String>>,
    /// Python docker-py receives events without an application-level idle timeout.
    /// `None` waits indefinitely; set a value only for explicit supervision policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_timeout: Option<Duration>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RawRequest {
    #[serde(with = "http_method_serde")]
    pub method: Method,
    pub path: String,
    #[serde(default)]
    pub query: Vec<(String, String)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Duration>,
}

impl RawRequest {
    #[must_use]
    pub fn get(path: impl Into<String>) -> Self {
        Self {
            method: Method::GET,
            path: path.into(),
            query: Vec::new(),
            body: None,
            timeout: None,
        }
    }

    #[must_use]
    pub fn post(path: impl Into<String>, body: Value) -> Self {
        Self {
            method: Method::POST,
            path: path.into(),
            query: Vec::new(),
            body: Some(body),
            timeout: None,
        }
    }

    #[must_use]
    pub fn delete(path: impl Into<String>) -> Self {
        Self {
            method: Method::DELETE,
            path: path.into(),
            query: Vec::new(),
            body: None,
            timeout: None,
        }
    }

    #[must_use]
    pub fn with_query(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.query.push((name.into(), value.into()));
        self
    }

    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct RawResponse {
    pub status: u16,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}

mod http_method_serde {
    use http::Method;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(method: &Method, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(method.as_str())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Method, D::Error>
    where
        D: Deserializer<'de>,
    {
        let method = String::deserialize(deserializer)?;
        Method::from_bytes(method.as_bytes()).map_err(serde::de::Error::custom)
    }
}
