use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use guerite_docker::{MutationEngine, RawRequest};
use guerite_lifecycle::{
    Clock, ContainerInspection, CreateContainerRequest, Engine, EngineError, EngineErrorKind,
    ExecInspection, HealthStatus, HookStartRequest, ImageInspection, NetworkAttachment,
};

#[derive(Clone, Debug, Default)]
pub struct HookUncertainty {
    entries: Arc<Mutex<BTreeMap<String, UncertainIdentity>>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UncertainIdentity {
    Unknown,
    Exec(String),
}

impl HookUncertainty {
    pub fn poisoned_exec(&self, container: &str) -> Result<Option<UncertainIdentity>, EngineError> {
        self.entries
            .lock()
            .map(|entries| entries.get(container).cloned())
            .map_err(|_| EngineError::new(EngineErrorKind::Protocol, "hook poison mutex poisoned"))
    }

    pub fn record(&self, container: &str, exec_id: Option<String>) -> Result<(), EngineError> {
        self.entries
            .lock()
            .map(|mut entries| {
                entries.insert(
                    container.to_owned(),
                    exec_id.map_or(UncertainIdentity::Unknown, UncertainIdentity::Exec),
                );
            })
            .map_err(|_| EngineError::new(EngineErrorKind::Protocol, "hook poison mutex poisoned"))
    }

    pub fn clear_for_exec(&self, container: &str, exec_id: &str) -> Result<(), EngineError> {
        self.entries
            .lock()
            .map(|mut entries| {
                if entries.get(container) == Some(&UncertainIdentity::Exec(exec_id.to_owned())) {
                    entries.remove(container);
                }
            })
            .map_err(|_| EngineError::new(EngineErrorKind::Protocol, "hook poison mutex poisoned"))
    }
}

#[derive(Clone)]
pub struct DetachedExecEngine {
    inner: Arc<dyn Engine>,
    transport: Arc<dyn MutationEngine>,
    clock: Arc<dyn Clock>,
    uncertainty: HookUncertainty,
    exec_containers: Arc<Mutex<BTreeMap<String, String>>>,
}

impl std::fmt::Debug for DetachedExecEngine {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DetachedExecEngine")
            .finish_non_exhaustive()
    }
}

impl DetachedExecEngine {
    pub(crate) fn new(
        inner: Arc<dyn Engine>,
        transport: Arc<dyn MutationEngine>,
        clock: Arc<dyn Clock>,
        uncertainty: HookUncertainty,
    ) -> Self {
        Self {
            inner,
            transport,
            clock,
            uncertainty,
            exec_containers: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn container_for_exec(&self, exec: &str) -> Result<Option<String>, EngineError> {
        self.exec_containers
            .lock()
            .map(|values| values.get(exec).cloned())
            .map_err(|_| EngineError::new(EngineErrorKind::Protocol, "exec binding mutex poisoned"))
    }
}

fn uncertain(message: impl Into<String>) -> EngineError {
    EngineError::new(EngineErrorKind::AdapterIncompatible, message)
}

#[async_trait]
impl Engine for DetachedExecEngine {
    async fn inspect_container(&self, container: &str) -> Result<ContainerInspection, EngineError> {
        self.inner.inspect_container(container).await
    }

    async fn inspect_image(&self, image: &str) -> Result<ImageInspection, EngineError> {
        self.inner.inspect_image(image).await
    }

    async fn rename_container(&self, container: &str, name: &str) -> Result<(), EngineError> {
        self.inner.rename_container(container, name).await
    }

    fn validate_create(&self, request: &CreateContainerRequest) -> Result<(), EngineError> {
        self.inner.validate_create(request)
    }

    async fn create_container(
        &self,
        request: CreateContainerRequest,
    ) -> Result<String, EngineError> {
        self.inner.create_container(request).await
    }

    async fn stop_container(
        &self,
        container: &str,
        timeout_seconds: Option<u64>,
    ) -> Result<(), EngineError> {
        self.inner.stop_container(container, timeout_seconds).await
    }

    async fn start_container(&self, container: &str) -> Result<(), EngineError> {
        self.inner.start_container(container).await
    }

    async fn restart_container(&self, container: &str) -> Result<(), EngineError> {
        self.inner.restart_container(container).await
    }

    async fn remove_container(&self, container: &str, force: bool) -> Result<(), EngineError> {
        self.inner.remove_container(container, force).await
    }

    async fn connect_network(
        &self,
        container: &str,
        network: &NetworkAttachment,
    ) -> Result<(), EngineError> {
        self.inner.connect_network(container, network).await
    }

    async fn disconnect_network(&self, container: &str, network: &str) -> Result<(), EngineError> {
        self.inner.disconnect_network(container, network).await
    }

    async fn health_status(&self, container: &str) -> Result<HealthStatus, EngineError> {
        self.inner.health_status(container).await
    }

    async fn exec_create(
        &self,
        container: &str,
        command: &[String],
    ) -> Result<String, EngineError> {
        if self.uncertainty.poisoned_exec(container)?.is_some() {
            return Err(uncertain(format!(
                "container {container} has an unresolved detached exec"
            )));
        }
        let exec = self.inner.exec_create(container, command).await?;
        self.exec_containers
            .lock()
            .map_err(|_| {
                EngineError::new(EngineErrorKind::Protocol, "exec binding mutex poisoned")
            })?
            .insert(exec.clone(), container.to_owned());
        Ok(exec)
    }

    async fn exec_start(&self, exec: &str, request: HookStartRequest) -> Result<(), EngineError> {
        if request.timeout.is_zero() {
            return Err(uncertain("detached hook timeout must be non-zero"));
        }
        let container = self
            .container_for_exec(exec)?
            .ok_or_else(|| uncertain(format!("detached exec {exec} has no container identity")))?;
        let started_response = self
            .transport
            .request_raw(
                RawRequest::post(
                    format!("/exec/{}/start", escape_segment(exec)),
                    serde_json::json!({"Detach": true, "Tty": false}),
                )
                .with_timeout(request.timeout),
            )
            .await
            .map_err(|error| {
                let error = if matches!(
                    error.kind(),
                    guerite_docker::ErrorKind::Timeout | guerite_docker::ErrorKind::Transport
                ) {
                    uncertain(format!(
                        "detached exec {exec} start outcome is uncertain: {}",
                        redact(&error.to_string())
                    ))
                } else {
                    EngineError::new(
                        EngineErrorKind::Api,
                        format!(
                            "detached exec start rejected: {}",
                            redact(&error.to_string())
                        ),
                    )
                };
                if error.kind == EngineErrorKind::AdapterIncompatible {
                    let _ = self.uncertainty.record(&container, Some(exec.to_owned()));
                }
                error
            })?;
        if started_response.status >= 400 {
            return Err(EngineError::new(
                EngineErrorKind::Api,
                format!(
                    "detached exec start rejected with status {}",
                    started_response.status
                ),
            ));
        }

        let started = self.clock.now();
        let deadline = started + request.timeout;
        let interval = Duration::from_millis(100);
        loop {
            let response = self
                .transport
                .request_raw(
                    RawRequest::get(format!("/exec/{}/json", escape_segment(exec)))
                        .with_timeout(interval),
                )
                .await
                .map_err(|error| {
                    let _ = self.uncertainty.record(&container, Some(exec.to_owned()));
                    uncertain(format!(
                        "detached exec {exec} completion is uncertain: {}",
                        redact(&error.to_string())
                    ))
                })?;
            let running = response
                .body
                .get("Running")
                .and_then(serde_json::Value::as_bool);
            let exit_code = response
                .body
                .get("ExitCode")
                .and_then(serde_json::Value::as_i64);
            if running == Some(false) && exit_code.is_some() {
                self.uncertainty.clear_for_exec(&container, exec)?;
                return Ok(());
            }
            let now = self.clock.now();
            if now >= deadline {
                self.uncertainty.record(&container, Some(exec.to_owned()))?;
                return Err(uncertain(format!(
                    "detached exec {exec} remained running past hook timeout"
                )));
            }
            let Some(remaining) = deadline.checked_sub(now) else {
                self.uncertainty.record(&container, Some(exec.to_owned()))?;
                return Err(uncertain(format!(
                    "detached exec {exec} remained running past hook timeout"
                )));
            };
            self.clock.sleep(interval.min(remaining)).await;
        }
    }

    async fn inspect_exec(&self, exec: &str) -> Result<ExecInspection, EngineError> {
        self.inner.inspect_exec(exec).await
    }
}

fn escape_segment(value: &str) -> String {
    value
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                char::from(byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect()
}

fn redact(message: &str) -> String {
    const MAX: usize = 240;
    let message: String = message.replace(['\r', '\n'], " ");
    if message.chars().count() <= MAX {
        message
    } else {
        format!("{}…", message.chars().take(MAX).collect::<String>())
    }
}
