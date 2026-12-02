use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Filesystem visibility explicitly supplied by the caller; the crate never
/// probes deployment paths implicitly.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum MountVisibility {
    Visible,
    NotVisible,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MountPreflightFinding {
    pub mount_type: String,
    pub destination: Option<String>,
    pub message: String,
    pub blocks_create: bool,
    pub notify_event: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct PreflightMountResult {
    pub findings: Vec<MountPreflightFinding>,
}

impl PreflightMountResult {
    #[must_use]
    pub fn blocking_error(&self) -> Option<&MountPreflightFinding> {
        self.findings.iter().find(|finding| finding.blocks_create)
    }
}

/// Reproduce `_preflight_mounts` without ambient filesystem access.
///
/// Bind sources that are `NotVisible` produce only a debug-level typed finding
/// and never block. Non-local volume drivers produce warning-level findings and
/// (when `notify` is true) Python-compatible event-log text.
pub fn preflight_mounts(
    container_name: &str,
    mounts: &[Value],
    bind_visibility: impl Fn(&str) -> MountVisibility,
    notify: bool,
) -> PreflightMountResult {
    let mut findings = Vec::new();
    for mount in mounts {
        let Some(mount) = mount.as_object() else {
            continue;
        };
        let mount_type = mount
            .get("Type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let destination = mount
            .get("Destination")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if mount_type == "bind" {
            if let Some(source) = mount.get("Source").and_then(Value::as_str) {
                if !source.is_empty() && bind_visibility(source) == MountVisibility::NotVisible {
                    findings.push(MountPreflightFinding {
                        mount_type: mount_type.to_owned(),
                        destination,
                        message: format!(
                            "Cannot validate bind source {source} for {container_name}; path not visible here; recreate may fail"
                        ),
                        blocks_create: false,
                        notify_event: None,
                    });
                }
            }
        } else if mount_type == "volume" {
            if let Some(driver) = mount.get("Driver").and_then(Value::as_str) {
                if !driver.is_empty() && driver != "local" {
                    let mount_name = mount.get("Name").and_then(Value::as_str).unwrap_or("None");
                    findings.push(MountPreflightFinding {
                        mount_type: mount_type.to_owned(),
                        destination,
                        message: format!(
                            "Volume {mount_name} uses driver {driver} for {container_name}; ensure driver is available"
                        ),
                        blocks_create: false,
                        notify_event: notify.then(|| {
                            format!(
                                "Volume driver {driver} for {container_name} at {}",
                                mount.get("Destination").and_then(Value::as_str).unwrap_or("None")
                            )
                        }),
                    });
                }
            }
        }
    }
    PreflightMountResult { findings }
}
