use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Mount {
    #[serde(default, rename = "Type")]
    pub mount_type: String,
    #[serde(default, rename = "Source")]
    pub source: Option<String>,
    #[serde(default, rename = "Destination")]
    pub destination: Option<String>,
    #[serde(default, rename = "Name")]
    pub name: Option<String>,
    #[serde(default, rename = "Driver")]
    pub driver: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct NetworkAttachment {
    pub network: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aliases: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub links: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ipv4_address: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ipv6_address: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub link_local_ips: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub driver_opts: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mac_address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ContainerInspection {
    pub id: String,
    pub name: String,
    pub image_id: Option<String>,
    pub image_reference: Option<String>,
    #[serde(default)]
    pub config: Map<String, Value>,
    #[serde(default)]
    pub host_config: Map<String, Value>,
    #[serde(default)]
    pub mounts: Vec<Mount>,
    #[serde(default)]
    pub networks: Vec<NetworkAttachment>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub has_healthcheck: bool,
}

impl ContainerInspection {
    #[must_use]
    pub fn base_name(&self) -> String {
        self.name.trim_start_matches('/').to_owned()
    }

    #[must_use]
    pub fn mac_networks(&self) -> Vec<NetworkAttachment> {
        self.networks
            .iter()
            .filter(|network| {
                network
                    .mac_address
                    .as_deref()
                    .is_some_and(|mac| !mac.is_empty())
            })
            .cloned()
            .collect()
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CreateContainerRequest {
    pub image: String,
    pub name: String,
    #[serde(default)]
    pub config: Map<String, Value>,
    #[serde(default)]
    pub host_config: Map<String, Value>,
    #[serde(default)]
    pub networks: Vec<NetworkAttachment>,
    /// Python passes this as the docker-py `create_container(shell=...)` keyword.
    /// Current docker-py rejects that keyword; an adapter must not hide this fact.
    #[serde(default)]
    pub source_has_shell_config: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Hook {
    pub kind: HookKind,
    pub command: String,
    pub timeout: Duration,
}

impl Hook {
    #[must_use]
    pub fn shell_command(&self) -> Vec<String> {
        vec!["sh".into(), "-c".into(), self.command.clone()]
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HookKind {
    PreCheck,
    PreUpdate,
    PostUpdate,
    PostCheck,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HookStartRequest {
    pub detach: bool,
    pub tty: bool,
    pub stream: bool,
    pub timeout: Duration,
}

impl HookStartRequest {
    #[must_use]
    pub const fn python_shape(timeout: Duration) -> Self {
        Self {
            detach: false,
            tty: false,
            stream: false,
            timeout,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecInspection {
    pub exit_code: Option<i64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ImageInspection {
    pub id: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HealthStatus {
    Healthy,
    Starting,
    Unhealthy,
    None,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HealthOutcome {
    Healthy,
    Failed { last: HealthStatus },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LifecycleOptions {
    pub image_reference: String,
    pub target_image_id: Option<String>,
    pub is_upgrade: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop_timeout: Option<Duration>,
    pub health_timeout: Duration,
    #[serde(default)]
    pub pre_check: Option<Hook>,
    #[serde(default)]
    pub pre_update: Option<Hook>,
    #[serde(default)]
    pub post_update: Option<Hook>,
    #[serde(default)]
    pub post_check: Option<Hook>,
}

impl LifecycleOptions {
    #[must_use]
    pub fn recreate(image_reference: impl Into<String>) -> Self {
        Self {
            image_reference: image_reference.into(),
            target_image_id: None,
            is_upgrade: false,
            stop_timeout: None,
            health_timeout: Duration::from_secs(120),
            pre_check: None,
            pre_update: None,
            post_update: None,
            post_check: None,
        }
    }
}
