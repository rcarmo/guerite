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
    #[serde(default, rename = "Mode")]
    pub mode: Option<String>,
    #[serde(default, rename = "RW")]
    pub writable: Option<bool>,
    /// Retain additional inspect options for replacement materialization.
    #[serde(flatten)]
    pub inspect_options: Map<String, Value>,
}

impl Mount {
    fn is_writable_shared(&self) -> bool {
        if !matches!(self.mount_type.as_str(), "bind" | "volume" | "") {
            return false;
        }
        let mode = self.mode.as_deref().unwrap_or_default();
        let explicitly_writable =
            self.writable == Some(true) || mode.split(',').any(|option| option == "rw");
        let explicitly_read_only =
            self.writable == Some(false) || mode.split(',').any(|option| option == "ro");
        if explicitly_read_only && !explicitly_writable {
            return false;
        }
        // Reused container mounts are shared only when a source identity is
        // present. For ambiguous bind/volume inspect data, fail safe because the
        // new create path may still reconstruct that same source later.
        self.mount_type == "bind"
            || self.mount_type == "volume"
            || self.source.is_some()
            || self.name.is_some()
    }
}

fn host_config_has_writable_shared_mount(host: &Map<String, Value>) -> bool {
    if let Some(Value::Array(binds)) = host.get("Binds") {
        if binds.iter().any(|bind| {
            bind.as_str().is_none_or(|bind| {
                !bind
                    .rsplit_once(':')
                    .is_some_and(|(_, mode)| mode.split(',').any(|option| option == "ro"))
            })
        }) {
            return true;
        }
    }
    match host.get("Mounts") {
        Some(Value::Array(mounts)) => mounts.iter().any(|mount| {
            let Some(mount) = mount.as_object() else {
                return true;
            };
            if mount
                .get("Type")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind == "tmpfs")
            {
                return false;
            }
            !mount
                .get("ReadOnly")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        }),
        Some(Value::Null) | None => false,
        Some(_) => true,
    }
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
    pub fn has_writable_shared_mount(&self) -> bool {
        self.mounts.iter().any(Mount::is_writable_shared)
            || host_config_has_writable_shared_mount(&self.host_config)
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
    /// Effective mount identity from the original container inspection.
    #[serde(default)]
    pub inspected_mounts: Vec<Mount>,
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
