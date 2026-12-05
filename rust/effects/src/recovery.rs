use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use guerite_recovery_effects::{
    ContainerValue, EngineFailure, EngineFailureKind, PruneEngine, PruneResultValue,
    RecoveryEngine, SaveStateFailure, StateEffects,
};
use guerite_scan::EngineError;
use guerite_state::MonitorState;
use serde_json::Value;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operation {
    Rename {
        id: String,
        previous: String,
        name: String,
    },
    Start(String),
    RecoveryRemove {
        id: String,
        force: bool,
    },
    PruneRemove {
        id: String,
        expected_name: String,
        expected_image_id: Option<String>,
        canonical_id: String,
        force: bool,
    },
    Prune {
        timeout: u64,
    },
}

#[derive(Clone, Debug, Default)]
pub struct RecordingEngine {
    containers: BTreeMap<String, ContainerValue>,
    operations: Vec<Operation>,
}

impl RecordingEngine {
    pub(crate) fn from_snapshot(snapshot: &crate::service::RecoverySnapshot) -> Self {
        Self::from_containers(snapshot.containers.values().cloned().collect())
    }

    pub(crate) fn from_containers(containers: Vec<ContainerValue>) -> Self {
        Self {
            containers: containers
                .into_iter()
                .map(|container| (container.id.clone(), container))
                .collect(),
            operations: Vec::new(),
        }
    }

    pub(crate) fn operations(&self) -> &[Operation] {
        &self.operations
    }
}

impl RecoveryEngine for RecordingEngine {
    fn list_all(&mut self) -> Result<Vec<ContainerValue>, EngineFailure> {
        Ok(self.containers.values().cloned().collect())
    }

    fn inspect(&mut self, container_id: &str) -> Result<ContainerValue, EngineFailure> {
        self.containers
            .get(container_id)
            .cloned()
            .ok_or_else(|| EngineFailure::new(EngineFailureKind::NotFound, "inspect", container_id))
    }

    fn remove_container(&mut self, container_id: &str, force: bool) -> Result<(), EngineFailure> {
        self.containers.remove(container_id);
        self.operations.push(Operation::RecoveryRemove {
            id: container_id.into(),
            force,
        });
        Ok(())
    }

    fn rename_container(&mut self, container_id: &str, name: &str) -> Result<(), EngineFailure> {
        let previous = self
            .containers
            .get_mut(container_id)
            .map(|container| {
                let previous = container.name.clone();
                name.clone_into(&mut container.name);
                previous
            })
            .ok_or_else(|| {
                EngineFailure::new(EngineFailureKind::NotFound, "rename", container_id)
            })?;
        self.operations.push(Operation::Rename {
            id: container_id.into(),
            previous,
            name: name.into(),
        });
        Ok(())
    }

    fn start_container(&mut self, container_id: &str) -> Result<(), EngineFailure> {
        self.containers
            .get_mut(container_id)
            .ok_or_else(|| EngineFailure::new(EngineFailureKind::NotFound, "start", container_id))?
            .running = Some(true);
        self.operations.push(Operation::Start(container_id.into()));
        Ok(())
    }
}

impl PruneEngine for RecordingEngine {
    fn list_all(&mut self) -> Result<Vec<ContainerValue>, EngineFailure> {
        Ok(self.containers.values().cloned().collect())
    }

    fn remove_container(&mut self, container_id: &str, _force: bool) -> Result<(), EngineFailure> {
        let expected = self.containers.get(container_id).ok_or_else(|| {
            EngineFailure::new(EngineFailureKind::NotFound, "remove", container_id)
        })?;
        let base = guerite_state::strip_guerite_suffix(&expected.name);
        let mut canonical = self
            .containers
            .values()
            .filter(|value| value.id != container_id && value.name == base);
        let (Some(production), None) = (canonical.next(), canonical.next()) else {
            return Err(EngineFailure::new(
                EngineFailureKind::Api,
                "remove",
                "rollback has no unique canonical counterpart",
            ));
        };
        self.operations.push(Operation::PruneRemove {
            id: container_id.into(),
            expected_name: expected.name.clone(),
            expected_image_id: expected.image_id.clone(),
            canonical_id: production.id.clone(),
            force: false,
        });
        self.containers.remove(container_id);
        Ok(())
    }

    fn prune_images(
        &mut self,
        _filters: &BTreeMap<String, String>,
        timeout_seconds: u64,
    ) -> Result<PruneResultValue, EngineFailure> {
        self.operations.push(Operation::Prune {
            timeout: timeout_seconds,
        });
        Ok(PruneResultValue {
            reclaimed_bytes: None,
            deleted: Vec::new(),
        })
    }
}

pub struct NoopStateEffects;

impl StateEffects for NoopStateEffects {
    fn save_state(&mut self, _state: &MonitorState) -> Result<(), SaveStateFailure> {
        // The scan coordinator is the sole state persistence owner. In-memory
        // recovery updates are retained and saved by the surrounding scan.
        Ok(())
    }
}

pub fn container_from_summary(value: &Value) -> Result<ContainerValue, EngineError> {
    let id = required(value, "Id")?;
    let names = value
        .get("Names")
        .and_then(Value::as_array)
        .ok_or_else(|| EngineError::fatal("Docker container summary missing Names"))?;
    let name = names
        .first()
        .and_then(Value::as_str)
        .map(|name| name.trim_start_matches('/').to_owned())
        .ok_or_else(|| EngineError::fatal("Docker container summary has no name"))?;
    Ok(ContainerValue {
        id,
        name,
        image_id: value
            .get("ImageID")
            .and_then(Value::as_str)
            .map(str::to_owned),
        running: value
            .get("State")
            .and_then(Value::as_str)
            .map(|state| state == "running"),
        created_at: value
            .get("Created")
            .and_then(Value::as_i64)
            .and_then(|seconds| DateTime::from_timestamp(seconds, 0)),
        labels: value
            .get("Labels")
            .and_then(Value::as_object)
            .map(|labels| {
                labels
                    .iter()
                    .filter_map(|(key, value)| {
                        value.as_str().map(|value| (key.clone(), value.to_owned()))
                    })
                    .collect()
            })
            .unwrap_or_default(),
    })
}

pub fn container_from_inspect_only(value: &Value) -> Result<ContainerValue, EngineError> {
    container_from_inspect(
        value,
        ContainerValue {
            id: String::new(),
            name: String::new(),
            image_id: None,
            running: None,
            created_at: None,
            labels: BTreeMap::new(),
        },
    )
}

pub fn container_from_inspect(
    value: &Value,
    mut container: ContainerValue,
) -> Result<ContainerValue, EngineError> {
    container.id = required(value, "Id")?;
    required(value, "Name")?
        .trim_start_matches('/')
        .clone_into(&mut container.name);
    container.image_id = value
        .get("Image")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or(container.image_id);
    container.running = value
        .get("State")
        .and_then(|state| state.get("Running"))
        .and_then(Value::as_bool)
        .or(container.running);
    container.created_at = value
        .get("Created")
        .and_then(Value::as_str)
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.with_timezone(&Utc))
        .or(container.created_at);
    if let Some(labels) = value
        .get("Config")
        .and_then(|config| config.get("Labels"))
        .and_then(Value::as_object)
    {
        container.labels = labels
            .iter()
            .filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_owned())))
            .collect();
    }
    Ok(container)
}

fn required(value: &Value, key: &str) -> Result<String, EngineError> {
    value
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| EngineError::fatal(format!("Docker response missing string {key}")))
}
