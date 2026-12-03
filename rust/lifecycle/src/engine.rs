use async_trait::async_trait;

use crate::error::EngineError;
use crate::model::{
    ContainerInspection, CreateContainerRequest, ExecInspection, HealthStatus, HookStartRequest,
    ImageInspection, NetworkAttachment,
};

/// Neutral mutation boundary. A reviewed Docker adapter can implement this trait;
/// lifecycle tests use only a recording fake.
#[async_trait]
pub trait Engine: Send + Sync + std::fmt::Debug {
    async fn inspect_container(&self, container: &str) -> Result<ContainerInspection, EngineError>;

    async fn inspect_image(&self, image: &str) -> Result<ImageInspection, EngineError>;

    async fn rename_container(&self, container: &str, name: &str) -> Result<(), EngineError>;

    /// Validate local create configuration without contacting the Engine.
    fn validate_create(&self, request: &CreateContainerRequest) -> Result<(), EngineError>;

    async fn create_container(
        &self,
        request: CreateContainerRequest,
    ) -> Result<String, EngineError>;

    async fn stop_container(
        &self,
        container: &str,
        timeout_seconds: Option<u64>,
    ) -> Result<(), EngineError>;

    async fn start_container(&self, container: &str) -> Result<(), EngineError>;

    async fn restart_container(&self, container: &str) -> Result<(), EngineError>;

    async fn remove_container(&self, container: &str, force: bool) -> Result<(), EngineError>;

    async fn connect_network(
        &self,
        container: &str,
        network: &NetworkAttachment,
    ) -> Result<(), EngineError>;

    async fn disconnect_network(&self, container: &str, network: &str) -> Result<(), EngineError>;

    async fn health_status(&self, container: &str) -> Result<HealthStatus, EngineError>;

    async fn exec_create(&self, container: &str, command: &[String])
    -> Result<String, EngineError>;

    async fn exec_start(&self, exec: &str, request: HookStartRequest) -> Result<(), EngineError>;

    async fn inspect_exec(&self, exec: &str) -> Result<ExecInspection, EngineError>;
}
