use std::sync::Arc;
use std::time::Duration;

use tokio::time::{Instant, sleep};

use async_trait::async_trait;
use guerite_docker::{MutationEngine, RawRequest};
use guerite_lifecycle::{
    ContainerInspection, CreateContainerRequest, Engine, EngineError, EngineErrorKind,
    ExecInspection, HealthStatus, HookStartRequest, ImageInspection, Mount, NetworkAttachment,
};
use http::Method;
use serde_json::{Map, Value, json};

use crate::error::{docker_error, missing};
use crate::materializer::{CreateMaterializer, NeutralCreateMaterializer, network_endpoint};

const DEFAULT_EXEC_TIMEOUT: Duration = Duration::from_secs(120);
const DEFAULT_HOOK_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_SAFE_REQUEST_TIMEOUT: Duration = Duration::from_secs(365 * 24 * 60 * 60);

#[derive(Clone)]
pub struct DockerLifecycleAdapter {
    transport: Arc<dyn MutationEngine>,
    create_materializer: Arc<dyn CreateMaterializer>,
    default_request_timeout: Option<Duration>,
}

impl std::fmt::Debug for DockerLifecycleAdapter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DockerLifecycleAdapter")
            .field("default_request_timeout", &self.default_request_timeout)
            .finish_non_exhaustive()
    }
}

impl DockerLifecycleAdapter {
    #[must_use]
    pub fn new(transport: Arc<dyn MutationEngine>) -> Self {
        Self {
            transport,
            create_materializer: Arc::new(NeutralCreateMaterializer),
            default_request_timeout: None,
        }
    }

    #[must_use]
    pub fn with_create_materializer(mut self, materializer: Arc<dyn CreateMaterializer>) -> Self {
        self.create_materializer = materializer;
        self
    }

    #[must_use]
    pub const fn with_default_request_timeout(mut self, timeout: Duration) -> Self {
        self.default_request_timeout = Some(timeout);
        self
    }

    /// Recovery/pruning orchestration may issue the same versioned raw requests
    /// through this adapter without opening another client.
    pub async fn raw(
        &self,
        request: RawRequest,
    ) -> Result<guerite_docker::RawResponse, EngineError> {
        self.transport
            .request_raw(with_default_timeout(request, self.default_request_timeout))
            .await
            .map_err(docker_error)
    }

    async fn value_request(&self, request: RawRequest) -> Result<Value, EngineError> {
        Ok(self.raw(request).await?.body)
    }

    fn escaped_path(prefix: &str, identifier: &str, suffix: &str) -> String {
        format!("{prefix}{}{suffix}", escape_segment(identifier))
    }

    async fn poll_exec(&self, exec: &str, deadline: Instant) -> Result<(), EngineError> {
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(exec_uncertain_raw(
                    "detached hook may still be running after its deadline",
                ));
            }
            let response = self
                .value_request(
                    RawRequest::get(Self::escaped_path("/exec/", exec, "/json"))
                        .with_timeout(remaining.min(Duration::from_secs(2))),
                )
                .await
                .map_err(|error| exec_uncertain(&error))?;
            let running = response
                .get("Running")
                .and_then(Value::as_bool)
                .ok_or_else(|| exec_uncertain_raw("exec inspect omitted typed Running field"))?;
            if !running {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(exec_uncertain_raw(
                    "detached hook may still be running after its deadline",
                ));
            }
            sleep(remaining.min(Duration::from_millis(50))).await;
        }
    }
}

#[async_trait]
impl Engine for DockerLifecycleAdapter {
    async fn inspect_container(&self, container: &str) -> Result<ContainerInspection, EngineError> {
        let value = self
            .value_request(RawRequest::get(Self::escaped_path(
                "/containers/",
                container,
                "/json",
            )))
            .await?;
        decode_container_inspection(&value)
    }

    async fn inspect_image(&self, image: &str) -> Result<ImageInspection, EngineError> {
        let value = self
            .value_request(RawRequest::get(Self::escaped_path(
                "/images/", image, "/json",
            )))
            .await?;
        let id = required_string(&value, "Id")?;
        Ok(ImageInspection { id })
    }

    async fn rename_container(&self, container: &str, name: &str) -> Result<(), EngineError> {
        self.value_request(
            post_without_body(Self::escaped_path("/containers/", container, "/rename"))
                .with_query("name", name),
        )
        .await?;
        Ok(())
    }

    fn validate_create(&self, request: &CreateContainerRequest) -> Result<(), EngineError> {
        self.create_materializer
            .materialize(request)
            .map(|_| ())
            .map_err(EngineError::from)
    }

    async fn create_container(
        &self,
        request: CreateContainerRequest,
    ) -> Result<String, EngineError> {
        let materialized = self
            .create_materializer
            .materialize(&request)
            .map_err(EngineError::from)?;
        let response = self
            .transport
            .create_container(
                &request.name,
                materialized.body,
                self.default_request_timeout,
            )
            .await
            .map_err(docker_error)?;
        required_string(&response, "Id")
    }

    async fn stop_container(
        &self,
        container: &str,
        timeout_seconds: Option<u64>,
    ) -> Result<(), EngineError> {
        let mut request = post_without_body(Self::escaped_path("/containers/", container, "/stop"));
        let request_timeout = timeout_seconds.map(|seconds| {
            extended_request_timeout(
                self.default_request_timeout.unwrap_or(DEFAULT_EXEC_TIMEOUT),
                Duration::from_secs(seconds),
            )
        });
        if let Some(seconds) = timeout_seconds {
            request = request.with_query("t", seconds.to_string());
        }
        if let Some(timeout) = request_timeout {
            request = request.with_timeout(timeout);
        }
        self.value_request(request).await?;
        Ok(())
    }

    async fn start_container(&self, container: &str) -> Result<(), EngineError> {
        self.value_request(post_without_body(Self::escaped_path(
            "/containers/",
            container,
            "/start",
        )))
        .await?;
        Ok(())
    }

    async fn restart_container(&self, container: &str) -> Result<(), EngineError> {
        let restart_stop_timeout = Duration::from_secs(10);
        let request_timeout = extended_request_timeout(
            self.default_request_timeout.unwrap_or(DEFAULT_EXEC_TIMEOUT),
            restart_stop_timeout,
        );
        self.value_request(
            post_without_body(Self::escaped_path("/containers/", container, "/restart"))
                .with_query("t", restart_stop_timeout.as_secs().to_string())
                .with_timeout(request_timeout),
        )
        .await?;
        Ok(())
    }

    async fn remove_container(&self, container: &str, force: bool) -> Result<(), EngineError> {
        self.value_request(
            RawRequest::delete(Self::escaped_path("/containers/", container, ""))
                .with_query("v", "false")
                .with_query("link", "false")
                .with_query("force", force.to_string()),
        )
        .await?;
        Ok(())
    }

    async fn connect_network(
        &self,
        container: &str,
        network: &NetworkAttachment,
    ) -> Result<(), EngineError> {
        self.value_request(RawRequest::post(
            Self::escaped_path("/networks/", &network.network, "/connect"),
            json!({
                "Container": container,
                "EndpointConfig": network_endpoint(network),
            }),
        ))
        .await?;
        Ok(())
    }

    async fn disconnect_network(&self, container: &str, network: &str) -> Result<(), EngineError> {
        self.value_request(RawRequest::post(
            Self::escaped_path("/networks/", network, "/disconnect"),
            json!({"Container": container}),
        ))
        .await?;
        Ok(())
    }

    async fn health_status(&self, container: &str) -> Result<HealthStatus, EngineError> {
        let inspection = self
            .value_request(RawRequest::get(Self::escaped_path(
                "/containers/",
                container,
                "/json",
            )))
            .await?;
        Ok(match inspection["State"]["Health"]["Status"].as_str() {
            None => HealthStatus::None,
            Some("healthy") => HealthStatus::Healthy,
            Some("starting") => HealthStatus::Starting,
            Some("unhealthy") => HealthStatus::Unhealthy,
            Some(_) => HealthStatus::Unknown,
        })
    }

    async fn exec_create(
        &self,
        container: &str,
        command: &[String],
    ) -> Result<String, EngineError> {
        if container.is_empty() || command.is_empty() || command.iter().any(String::is_empty) {
            return Err(crate::AdapterError::adapter_incompatible(
                "Docker lifecycle hook requires a non-empty container and command",
            )
            .into());
        }
        let response = self
            .value_request(RawRequest::post(
                Self::escaped_path("/containers/", container, "/exec"),
                json!({
                    "Container": container,
                    "User": "",
                    "Privileged": false,
                    "Tty": false,
                    "AttachStdin": false,
                    "AttachStdout": false,
                    "AttachStderr": false,
                    "Cmd": command,
                    "Env": null,
                }),
            ))
            .await?;
        required_string(&response, "Id")
    }

    async fn exec_start(&self, exec: &str, request: HookStartRequest) -> Result<(), EngineError> {
        if exec.is_empty() {
            return Err(crate::AdapterError::adapter_incompatible(
                "Docker lifecycle hook has no exec ID",
            )
            .into());
        }
        if request.tty || request.stream {
            return Err(crate::AdapterError::adapter_incompatible(
                "Docker lifecycle hook requires non-TTY, non-streaming mode",
            )
            .into());
        }

        // Lifecycle currently supplies python_shape (detach=false) for historical parity. The
        // reviewed adapter deliberately translates that policy to Docker detach=true because
        // output is unused. This avoids hijacked output and bounds completion with typed inspect.
        let timeout = if request.timeout.is_zero() {
            DEFAULT_HOOK_TIMEOUT
        } else {
            request.timeout.min(MAX_SAFE_REQUEST_TIMEOUT)
        };
        let deadline = Instant::now() + timeout;
        let path = Self::escaped_path("/exec/", exec, "/start");
        let start_remaining = deadline.saturating_duration_since(Instant::now());
        if let Err(error) = self
            .value_request(
                RawRequest::post(path, json!({"Detach": true, "Tty": false}))
                    .with_timeout(start_remaining),
            )
            .await
        {
            return Err(classify_exec_start_error(&error));
        }
        self.poll_exec(exec, deadline).await
    }

    async fn inspect_exec(&self, exec: &str) -> Result<ExecInspection, EngineError> {
        let response = self
            .value_request(RawRequest::get(Self::escaped_path("/exec/", exec, "/json")))
            .await?;
        Ok(decode_exec_inspection(&response))
    }
}

fn classify_exec_start_error(error: &EngineError) -> EngineError {
    if matches!(error.kind, EngineErrorKind::NotFound | EngineErrorKind::Api) {
        return EngineError::new(
            error.kind,
            format!("Docker definitely rejected detached hook start: {error}"),
        );
    }
    exec_uncertain(error)
}

fn exec_uncertain(error: &EngineError) -> EngineError {
    EngineError::new(
        guerite_lifecycle::EngineErrorKind::AdapterIncompatible,
        format!("detached hook outcome is uncertain; destructive continuation is blocked: {error}"),
    )
}

fn exec_uncertain_raw(message: &str) -> EngineError {
    EngineError::new(
        guerite_lifecycle::EngineErrorKind::AdapterIncompatible,
        format!(
            "detached hook outcome is uncertain; destructive continuation is blocked: {message}"
        ),
    )
}

fn decode_exec_inspection(value: &Value) -> ExecInspection {
    let running = value.get("Running").and_then(Value::as_bool);
    if running == Some(true) {
        return ExecInspection { exit_code: None };
    }
    let exit_code = value.get("ExitCode").and_then(Value::as_i64).or_else(|| {
        value
            .get("ExitCode")
            .and_then(Value::as_u64)
            .and_then(|value| i64::try_from(value).ok())
    });
    ExecInspection { exit_code }
}

fn decode_container_inspection(value: &Value) -> Result<ContainerInspection, EngineError> {
    let id = required_string(value, "Id")?;
    let name = required_string(value, "Name")?;
    let image_id = value
        .get("Image")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let config = value
        .get("Config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let host_config = value
        .get("HostConfig")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let labels = config
        .get("Labels")
        .and_then(Value::as_object)
        .map(object_strings)
        .unwrap_or_default();
    let mounts = decode_mounts(value.get("Mounts"))?;
    let networks = value["NetworkSettings"]["Networks"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, endpoint)| decode_network(name, endpoint))
        .collect();
    let has_healthcheck = config.get("Healthcheck").is_some_and(python_truthy);
    let image_reference = config
        .get("Image")
        .and_then(Value::as_str)
        .map(str::to_owned);

    Ok(ContainerInspection {
        id,
        name,
        image_id,
        image_reference,
        config,
        host_config,
        mounts,
        networks,
        labels,
        has_healthcheck,
    })
}

fn decode_mounts(value: Option<&Value>) -> Result<Vec<Mount>, EngineError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let values = value.as_array().ok_or_else(|| {
        EngineError::new(
            EngineErrorKind::Protocol,
            "container inspection Mounts field is not an array",
        )
    })?;
    values
        .iter()
        .map(|mount| {
            serde_json::from_value(mount.clone()).map_err(|error| {
                EngineError::new(
                    EngineErrorKind::Protocol,
                    format!("container inspection contains an undecodable mount: {error}"),
                )
            })
        })
        .collect()
}

fn decode_network(name: &str, value: &Value) -> NetworkAttachment {
    let ipam = value.get("IPAMConfig").and_then(Value::as_object);
    NetworkAttachment {
        network: name.to_owned(),
        aliases: value
            .get("Aliases")
            .and_then(Value::as_array)
            .map(|values| array_strings(values)),
        links: normalize_links(value.get("Links")),
        ipv4_address: ipam
            .and_then(|value| value.get("IPv4Address"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        ipv6_address: ipam
            .and_then(|value| value.get("IPv6Address"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        link_local_ips: ipam
            .and_then(|value| value.get("LinkLocalIPs"))
            .and_then(Value::as_array)
            .map(|values| array_strings(values))
            .unwrap_or_default(),
        driver_opts: value
            .get("DriverOpts")
            .and_then(Value::as_object)
            .map(object_strings)
            .unwrap_or_default()
            .into_iter()
            .collect(),
        mac_address: value
            .get("MacAddress")
            .and_then(Value::as_str)
            .map(str::to_owned),
        priority: value.get("GatewayPriority").and_then(Value::as_i64),
    }
}

fn normalize_links(value: Option<&Value>) -> Option<std::collections::BTreeMap<String, String>> {
    match value {
        Some(Value::Object(object)) => Some(object_strings(object)),
        Some(Value::Array(values)) => {
            let links = values.iter().filter_map(Value::as_str).fold(
                std::collections::BTreeMap::new(),
                |mut links, link| {
                    if let Some((container, alias)) = link.split_once(':') {
                        links.insert(container.to_owned(), alias.to_owned());
                    } else if !link.is_empty() {
                        links.insert(link.to_owned(), link.to_owned());
                    }
                    links
                },
            );
            (!links.is_empty()).then_some(links)
        }
        None | Some(_) => None,
    }
}

fn python_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64().is_some_and(|value| value != 0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
    }
}

fn object_strings(value: &Map<String, Value>) -> std::collections::BTreeMap<String, String> {
    value
        .iter()
        .filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_owned())))
        .collect()
}

fn array_strings(value: &[Value]) -> Vec<String> {
    value
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

fn extended_request_timeout(base: Duration, stop_timeout: Duration) -> Duration {
    base.checked_add(stop_timeout)
        .unwrap_or(MAX_SAFE_REQUEST_TIMEOUT)
        .min(MAX_SAFE_REQUEST_TIMEOUT)
}

fn required_string(value: &Value, field: &'static str) -> Result<String, EngineError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| missing(field))
}

fn escape_segment(value: &str) -> String {
    percent_encode(value.as_bytes())
}

fn percent_encode(value: &[u8]) -> String {
    let mut output = String::with_capacity(value.len());
    for byte in value {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            output.push(*byte as char);
        } else {
            use std::fmt::Write;
            write!(&mut output, "%{byte:02X}").expect("writing to String cannot fail");
        }
    }
    output
}

fn post_without_body(path: String) -> RawRequest {
    RawRequest {
        method: Method::POST,
        path,
        query: Vec::new(),
        body: None,
        timeout: None,
    }
}

fn with_default_timeout(mut request: RawRequest, timeout: Option<Duration>) -> RawRequest {
    if request.timeout.is_none() {
        request.timeout = timeout;
    }
    request
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn healthcheck_uses_python_truthiness() {
        for (healthcheck, expected) in [
            (Value::Null, false),
            (json!({}), false),
            (json!([]), false),
            (json!(false), false),
            (json!(0), false),
            (json!(""), false),
            (json!({"Test": []}), true),
            (json!(true), true),
            (json!(1), true),
            (json!("NONE"), true),
        ] {
            let inspection = decode_container_inspection(&json!({
                "Id": "id", "Name": "/app", "Config": {"Healthcheck": healthcheck}
            }))
            .unwrap();
            assert_eq!(inspection.has_healthcheck, expected, "{healthcheck}");
        }
    }

    #[test]
    fn timeout_extension_is_bounded_without_overflow() {
        assert_eq!(
            extended_request_timeout(Duration::MAX, Duration::from_secs(10)),
            MAX_SAFE_REQUEST_TIMEOUT
        );
        assert_eq!(
            extended_request_timeout(Duration::from_secs(5), Duration::from_secs(10)),
            Duration::from_secs(15)
        );
    }

    #[test]
    fn malformed_mount_fields_are_protocol_errors() {
        for mounts in [json!({}), json!([42]), json!([{"Type": 4}])] {
            let error = decode_container_inspection(&json!({
                "Id": "id", "Name": "/app", "Mounts": mounts
            }))
            .expect_err("malformed mounts must fail inspection");
            assert_eq!(error.kind, EngineErrorKind::Protocol);
        }
    }

    #[test]
    fn normalize_link_array_and_object_inputs() {
        assert_eq!(
            normalize_links(Some(&json!(["db:database", "cache", 7]))),
            Some(std::collections::BTreeMap::from([
                ("cache".into(), "cache".into()),
                ("db".into(), "database".into()),
            ]))
        );
        assert_eq!(
            normalize_links(Some(&json!({"db": "database"}))),
            Some(std::collections::BTreeMap::from([(
                "db".into(),
                "database".into()
            )]))
        );
        assert_eq!(normalize_links(Some(&json!(7))), None);
    }
}
