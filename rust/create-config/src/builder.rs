use std::collections::BTreeMap;

use guerite_lifecycle::{CreateContainerRequest, NetworkAttachment};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::error::{CreateConfigError, EndpointBuildError, LifecycleAdapterError};
use crate::value::{environment, labels, python_text, python_truthy, split_shell_string, volumes};
use crate::{DEFAULT_API_VERSION, mount::PreflightMountResult};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DeferredNetworkArguments {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aliases: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub links: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ipv4_address: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ipv6_address: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link_local_ips: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub driver_opt: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mac_address: Option<Value>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DeferredNetworkAttachment {
    pub network: String,
    pub arguments: DeferredNetworkArguments,
    /// Exact JSON passed as `EndpointConfig` by docker-py's
    /// `connect_container_to_network` at the selected Engine API version.
    pub engine_endpoint_config: Value,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CreatePlan {
    pub image: String,
    /// Docker's `name` create-container query parameter; it is not part of
    /// the JSON request body emitted by docker-py.
    pub requested_name: String,
    /// Exact `ContainerConfig` JSON after docker-py 7.2.0 normalization,
    /// assuming an empty proxy configuration and the selected API version.
    pub engine_request: Map<String, Value>,
    pub deferred_mac_attachments: Vec<DeferredNetworkAttachment>,
    /// Neutral attachments for the lifecycle crate, including non-MAC
    /// networks and the inspect-only `GatewayPriority` value.
    pub network_attachments: Vec<NetworkAttachment>,
    /// Original inspect `Config` for the lifecycle model; the exact Engine body
    /// remains separately available as `engine_request`.
    pub source_config: Map<String, Value>,
    /// Current Guerite passes `shell=` whenever inspect `Config.Shell` is
    /// non-null. Docker SDK 7.2.0 does not accept this keyword, so no Engine
    /// request is sent until an adapter either reports this error or strips the
    /// keyword intentionally.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_shell_config: Option<Value>,
    /// Inspect fields intentionally not sent by the selected Python/Engine
    /// fallback. `GwPriority` (or legacy `GatewayPriority`) is retained here
    /// for API versions below 1.48.
    pub ignored_fields: BTreeMap<String, Value>,
    pub preflight: PreflightMountResult,
}

impl CreatePlan {
    #[must_use]
    pub const fn python_sdk_rejected_shell_keyword(&self) -> bool {
        self.source_shell_config.is_some()
    }

    /// Adapter payload for `guerite-lifecycle` without importing or changing
    /// its implementation. It intentionally retains the shell defect marker.
    pub fn lifecycle_payload(&self) -> Result<CreateContainerRequest, LifecycleAdapterError> {
        let host_config = match self.engine_request.get("HostConfig") {
            None | Some(Value::Null) => Map::new(),
            Some(Value::Object(value)) => value.clone(),
            Some(Value::Bool(_)) => {
                return Err(LifecycleAdapterError::HostConfigMustBeObject { actual: "boolean" });
            }
            Some(Value::Number(_)) => {
                return Err(LifecycleAdapterError::HostConfigMustBeObject { actual: "number" });
            }
            Some(Value::String(_)) => {
                return Err(LifecycleAdapterError::HostConfigMustBeObject { actual: "string" });
            }
            Some(Value::Array(_)) => {
                return Err(LifecycleAdapterError::HostConfigMustBeObject { actual: "array" });
            }
        };
        Ok(CreateContainerRequest {
            image: self.image.clone(),
            name: self.requested_name.clone(),
            config: self.source_config.clone(),
            host_config,
            inspected_mounts: Vec::new(), // Mount identity is already materialized in HostConfig.
            networks: self.network_attachments.clone(),
            source_has_shell_config: self.python_sdk_rejected_shell_keyword(),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateConfig {
    api_version: String,
    notify_mount_events: bool,
}

impl Default for CreateConfig {
    fn default() -> Self {
        Self {
            api_version: DEFAULT_API_VERSION.to_owned(),
            notify_mount_events: false,
        }
    }
}

impl CreateConfig {
    #[must_use]
    pub fn api_version(mut self, version: impl Into<String>) -> Self {
        self.api_version = version.into();
        self
    }

    #[must_use]
    pub const fn notify_mount_events(mut self, notify: bool) -> Self {
        self.notify_mount_events = notify;
        self
    }

    pub fn build(
        &self,
        inspect_attributes: &Value,
        image: impl Into<String>,
        name: impl Into<String>,
        bind_visibility: impl Fn(&str) -> crate::MountVisibility,
    ) -> Result<CreatePlan, CreateConfigError> {
        let attrs = inspect_attributes
            .as_object()
            .ok_or(CreateConfigError::InspectAttributesMustBeObject)?;
        let config = match attrs.get("Config") {
            None => Map::new(),
            Some(Value::Object(config)) => config.clone(),
            Some(_) => return Err(CreateConfigError::ConfigMustBeObject),
        };
        let image = image.into();
        let name = name.into();
        let (networking_config, deferred, network_attachments, ignored) =
            build_networking(attrs, &self.api_version)?;
        let host_config = crate::volume::preserve_volumes(attrs)?;
        let request = container_config(
            &config,
            &image,
            &name,
            host_config.as_ref(),
            networking_config,
            &self.api_version,
        )?;
        let mounts = attrs
            .get("Mounts")
            .filter(|value| python_truthy(value))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let preflight = crate::mount::preflight_mounts(
            attrs
                .get("Name")
                .and_then(Value::as_str)
                .map_or(name.as_str(), |name| name.trim_start_matches('/')),
            &mounts,
            bind_visibility,
            self.notify_mount_events,
        );
        Ok(CreatePlan {
            image,
            requested_name: name,
            engine_request: request,
            deferred_mac_attachments: deferred,
            network_attachments,
            source_config: config.clone(),
            source_shell_config: config
                .get("Shell")
                .filter(|value| !value.is_null())
                .cloned(),
            ignored_fields: ignored,
            preflight,
        })
    }
}

#[allow(clippy::too_many_lines)]
fn container_config(
    config: &Map<String, Value>,
    image: &str,
    name: &str,
    host_config: Option<&Value>,
    networking_config: Option<Value>,
    api_version: &str,
) -> Result<Map<String, Value>, CreateConfigError> {
    let _ = name;
    validate_container_api(config, api_version)?;
    let command = split_shell_string(config.get("Cmd").unwrap_or(&Value::Null))
        .map_err(|message| CreateConfigError::InvalidCommand { message })?;
    let entrypoint = split_shell_string(config.get("Entrypoint").unwrap_or(&Value::Null))
        .map_err(|message| CreateConfigError::InvalidEntrypoint { message })?;
    let stdin_open = nullable_bool(config.get("OpenStdin"));
    let tty = nullable_bool(config.get("Tty"));
    let attach_stdin = if !python_truthy(&Value::Bool(false)) && python_truthy(&stdin_open) {
        Value::Bool(true)
    } else {
        Value::Bool(false)
    };
    let exposed_ports = extract_ports(config);
    let environment =
        environment(config.get("Env")).map_err(|()| CreateConfigError::InvalidEnvironment)?;
    let volumes = volumes(config.get("Volumes")).map_err(|()| CreateConfigError::InvalidVolumes)?;
    let labels = labels(config.get("Labels")).map_err(|()| CreateConfigError::InvalidLabels)?;
    let healthcheck = normalized_healthcheck(config.get("Healthcheck"))?;
    let user = config
        .get("User")
        .filter(|value| !value.is_null())
        .and_then(python_text);
    let runtime = host_config
        .and_then(Value::as_object)
        .and_then(|host| host.get("Runtime"))
        .cloned();

    let mut request = Map::from_iter([
        (
            "Hostname".into(),
            config.get("Hostname").cloned().unwrap_or(Value::Null),
        ),
        (
            "Domainname".into(),
            config.get("Domainname").cloned().unwrap_or(Value::Null),
        ),
        ("ExposedPorts".into(), exposed_ports),
        ("User".into(), user.map_or(Value::Null, Value::String)),
        ("Tty".into(), tty),
        ("OpenStdin".into(), stdin_open),
        ("StdinOnce".into(), attach_stdin.clone()),
        ("AttachStdin".into(), attach_stdin),
        ("AttachStdout".into(), Value::Bool(true)),
        ("AttachStderr".into(), Value::Bool(true)),
        ("Env".into(), environment),
        ("Cmd".into(), command),
        ("Image".into(), Value::String(image.to_owned())),
        ("Volumes".into(), volumes),
        (
            "NetworkDisabled".into(),
            nullable_bool(config.get("NetworkDisabled")),
        ),
        ("Entrypoint".into(), entrypoint),
        (
            "WorkingDir".into(),
            config.get("WorkingDir").cloned().unwrap_or(Value::Null),
        ),
        (
            "HostConfig".into(),
            host_config.cloned().unwrap_or(Value::Null),
        ),
        (
            "NetworkingConfig".into(),
            networking_config.unwrap_or(Value::Null),
        ),
        (
            "MacAddress".into(),
            config.get("MacAddress").cloned().unwrap_or(Value::Null),
        ),
        ("Labels".into(), labels),
        (
            "StopSignal".into(),
            config.get("StopSignal").cloned().unwrap_or(Value::Null),
        ),
        ("Healthcheck".into(), healthcheck),
        (
            "StopTimeout".into(),
            config.get("StopTimeout").cloned().unwrap_or(Value::Null),
        ),
        ("Runtime".into(), runtime.unwrap_or(Value::Null)),
    ]);
    if request
        .get("Env")
        .is_some_and(|value| value.as_array().is_some_and(Vec::is_empty))
    {
        request.remove("Env");
    }
    for key in [
        "Entrypoint",
        "Env",
        "Healthcheck",
        "MacAddress",
        "NetworkingConfig",
        "Runtime",
        "StopTimeout",
        "Volumes",
    ] {
        if request.get(key).is_some_and(Value::is_null) {
            request.remove(key);
        }
    }
    Ok(request)
}

fn validate_container_api(
    config: &Map<String, Value>,
    api_version: &str,
) -> Result<(), CreateConfigError> {
    if config
        .get("StopTimeout")
        .is_some_and(|value| !value.is_null())
        && version_lt(api_version, "1.25")
    {
        return Err(CreateConfigError::ApiTooOld {
            feature: "StopTimeout",
            required: "1.25",
        });
    }
    if let Some(healthcheck) = config.get("Healthcheck").filter(|value| !value.is_null()) {
        if version_lt(api_version, "1.24") {
            return Err(CreateConfigError::ApiTooOld {
                feature: "healthcheck",
                required: "1.24",
            });
        }
        if version_lt(api_version, "1.29")
            && healthcheck
                .as_object()
                .is_some_and(|healthcheck| healthcheck.contains_key("StartPeriod"))
        {
            return Err(CreateConfigError::ApiTooOld {
                feature: "healthcheck start period",
                required: "1.29",
            });
        }
    }
    Ok(())
}

fn normalized_healthcheck(value: Option<&Value>) -> Result<Value, CreateConfigError> {
    let Some(value) = value else {
        return Ok(Value::Null);
    };
    if value.is_null() || !python_truthy(value) {
        return Ok(value.clone());
    }
    let Some(object) = value.as_object() else {
        return Err(CreateConfigError::InvalidHealthcheck);
    };
    let test = object
        .get("test")
        .or_else(|| object.get("Test"))
        .cloned()
        .map_or(Value::Null, |test| match test {
            Value::String(command) => json!(["CMD-SHELL", command]),
            other => other,
        });
    Ok(json!({
        "Test": test,
        "Interval": object.get("interval").or_else(|| object.get("Interval")).cloned(),
        "Timeout": object.get("timeout").or_else(|| object.get("Timeout")).cloned(),
        "Retries": object.get("retries").or_else(|| object.get("Retries")).cloned(),
        "StartPeriod": object.get("start_period").or_else(|| object.get("StartPeriod")).cloned(),
    }))
}

fn nullable_bool(value: Option<&Value>) -> Value {
    match value {
        None | Some(Value::Null) => Value::Bool(false),
        Some(value) => value.clone(),
    }
}

fn extract_ports(config: &Map<String, Value>) -> Value {
    let Some(Value::Object(ports)) = config.get("ExposedPorts") else {
        return Value::Null;
    };
    Value::Object(
        ports
            .keys()
            .map(|port| {
                let normalized = if ["tcp", "udp", "sctp"]
                    .iter()
                    .any(|protocol| port.ends_with(&format!("/{protocol}")))
                {
                    port.clone()
                } else {
                    format!("{port}/tcp")
                };
                (normalized, json!({}))
            })
            .collect(),
    )
}

type NetworkingResult = (
    Option<Value>,
    Vec<DeferredNetworkAttachment>,
    Vec<NetworkAttachment>,
    BTreeMap<String, Value>,
);

fn build_networking(
    attrs: &Map<String, Value>,
    api_version: &str,
) -> Result<NetworkingResult, CreateConfigError> {
    let networks = match attrs.get("NetworkSettings") {
        Some(Value::Object(settings)) => settings.get("Networks"),
        _ => None,
    };
    if networks.is_none_or(|value| !python_truthy(value)) {
        return Ok((None, Vec::new(), Vec::new(), BTreeMap::new()));
    }
    let networks = networks
        .and_then(Value::as_object)
        .ok_or(CreateConfigError::NetworksMustBeObject)?;
    let mut endpoints = Map::new();
    let mut deferred = Vec::new();
    let mut network_attachments = Vec::new();
    let mut ignored = BTreeMap::new();
    for (network, raw_settings) in networks {
        let settings = raw_settings.as_object().ok_or_else(|| {
            CreateConfigError::NetworkSettingsMustBeObject {
                network: network.clone(),
            }
        })?;
        let links = normalize_links(settings.get("Links")).map_err(|source| {
            CreateConfigError::Endpoint {
                network: network.clone(),
                source,
            }
        })?;
        let args = DeferredNetworkArguments {
            aliases: settings
                .get("Aliases")
                .filter(|value| !value.is_null())
                .cloned(),
            links: links.clone(),
            ipv4_address: ipam_value(settings, "IPv4Address", network)?,
            ipv6_address: ipam_value(settings, "IPv6Address", network)?,
            link_local_ips: ipam_value(settings, "LinkLocalIPs", network)?,
            driver_opt: settings
                .get("DriverOpts")
                .filter(|value| !value.is_null())
                .cloned(),
            mac_address: settings
                .get("MacAddress")
                .filter(|value| !value.is_null())
                .cloned(),
        };
        let priority_value = settings
            .get("GwPriority")
            .or_else(|| settings.get("GatewayPriority"));
        let priority = priority_value.map_or(Ok(None), |value| {
            if value.is_null() {
                Ok(None)
            } else {
                value
                    .as_i64()
                    .map(Some)
                    .ok_or_else(|| CreateConfigError::InvalidGatewayPriority {
                        network: network.clone(),
                    })
            }
        })?;
        let endpoint =
            endpoint_config(api_version, settings, links.as_ref()).map_err(|source| {
                CreateConfigError::Endpoint {
                    network: network.clone(),
                    source,
                }
            })?;
        endpoints.insert(network.clone(), endpoint.clone());
        network_attachments.push(network_attachment_from_arguments(network, &args, priority));
        if settings.get("MacAddress").is_some_and(python_truthy) {
            deferred.push(DeferredNetworkAttachment {
                network: network.clone(),
                arguments: args,
                engine_endpoint_config: endpoint,
            });
        }
        if let Some(priority) = priority_value {
            let key = if settings.contains_key("GwPriority") {
                "GwPriority"
            } else {
                "GatewayPriority"
            };
            if version_lt(api_version, "1.48") {
                ignored.insert(
                    format!("NetworkSettings.Networks.{network}.{key}"),
                    priority.clone(),
                );
            }
        }
    }
    let networking = (!endpoints.is_empty()).then(|| json!({ "EndpointsConfig": endpoints }));
    Ok((networking, deferred, network_attachments, ignored))
}

fn ipam_value(
    settings: &Map<String, Value>,
    key: &str,
    network: &str,
) -> Result<Option<Value>, CreateConfigError> {
    match settings.get("IPAMConfig") {
        None | Some(Value::Null) => Ok(None),
        Some(value) if !python_truthy(value) => Ok(None),
        Some(Value::Object(ipam)) => Ok(ipam.get(key).cloned()),
        Some(_) => Err(CreateConfigError::Endpoint {
            network: network.to_owned(),
            source: EndpointBuildError::IpamConfigMustBeObject,
        }),
    }
}

fn endpoint_config(
    api_version: &str,
    settings: &Map<String, Value>,
    links: Option<&Map<String, Value>>,
) -> Result<Value, EndpointBuildError> {
    if version_lt(api_version, "1.22") {
        return Err(EndpointBuildError::ApiTooOld { required: "1.22" });
    }
    let mut endpoint = Map::new();
    if let Some(aliases) = settings.get("Aliases").filter(|value| python_truthy(value)) {
        endpoint.insert("Aliases".into(), aliases.clone());
    }
    if let Some(links) = links {
        endpoint.insert(
            "Links".into(),
            Value::Array(
                links
                    .iter()
                    .map(|(container, alias)| {
                        Value::String(if python_truthy(alias) {
                            format!("{container}:{}", python_text(alias).unwrap_or_default())
                        } else {
                            container.clone()
                        })
                    })
                    .collect(),
            ),
        );
    }
    let ipam = settings
        .get("IPAMConfig")
        .filter(|value| python_truthy(value));
    let mut ipam_output = Map::new();
    if let Some(ipam) = ipam {
        let ipam = ipam
            .as_object()
            .ok_or(EndpointBuildError::IpamConfigMustBeObject)?;
        for key in ["IPv4Address", "IPv6Address"] {
            if let Some(value) = ipam.get(key).filter(|value| python_truthy(value)) {
                ipam_output.insert(key.into(), value.clone());
            }
        }
        if version_lt(api_version, "1.24") {
            if ipam.contains_key("LinkLocalIPs")
                && ipam.get("LinkLocalIPs").is_some_and(|v| !v.is_null())
            {
                return Err(EndpointBuildError::ApiTooOld { required: "1.24" });
            }
        } else if let Some(value) = ipam.get("LinkLocalIPs") {
            if !value.is_null() {
                ipam_output.insert("LinkLocalIPs".into(), value.clone());
            }
        }
    }
    if !ipam_output.is_empty() {
        endpoint.insert("IPAMConfig".into(), Value::Object(ipam_output));
    }
    if let Some(mac) = settings
        .get("MacAddress")
        .filter(|value| python_truthy(value))
    {
        if version_lt(api_version, "1.25") {
            return Err(EndpointBuildError::ApiTooOld { required: "1.25" });
        }
        endpoint.insert("MacAddress".into(), mac.clone());
    }
    if let Some(driver) = settings
        .get("DriverOpts")
        .filter(|value| python_truthy(value))
    {
        if version_lt(api_version, "1.32") {
            return Err(EndpointBuildError::ApiTooOld { required: "1.32" });
        }
        if !driver.is_object() {
            return Err(EndpointBuildError::DriverOptionsMustBeObject);
        }
        endpoint.insert("DriverOpts".into(), driver.clone());
    }
    if let Some(priority) = settings
        .get("GwPriority")
        .or_else(|| settings.get("GatewayPriority"))
    {
        if !priority.is_null() {
            let priority = priority
                .as_i64()
                .ok_or(EndpointBuildError::PriorityMustBeInteger)?;
            if !version_lt(api_version, "1.48") {
                endpoint.insert("GwPriority".into(), Value::Number(priority.into()));
            }
        }
    }
    Ok(Value::Object(endpoint))
}

fn normalize_links(
    value: Option<&Value>,
) -> Result<Option<Map<String, Value>>, EndpointBuildError> {
    let Some(value) = value else {
        return Ok(None);
    };
    if !python_truthy(value) {
        return Ok(None);
    }
    match value {
        Value::Object(values) => {
            let mut output = Map::new();
            for (key, value) in values {
                if matches!(value, Value::Array(_) | Value::Object(_)) {
                    return Err(EndpointBuildError::LinksMustBeStringEntries);
                }
                output.insert(key.clone(), value.clone());
            }
            Ok((!output.is_empty()).then_some(output))
        }
        Value::Array(values) => {
            let mut output = Map::new();
            for value in values {
                let Value::String(value) = value else {
                    continue;
                };
                let (key, alias) = value
                    .split_once(':')
                    .unwrap_or((value.as_str(), value.as_str()));
                output.insert(key.to_owned(), Value::String(alias.to_owned()));
            }
            Ok((!output.is_empty()).then_some(output))
        }
        _ => Ok(None),
    }
}

fn version_lt(left: &str, right: &str) -> bool {
    let parse = |value: &str| {
        value
            .split('.')
            .map(|part| part.parse::<u32>().unwrap_or(0))
            .collect::<Vec<_>>()
    };
    let left = parse(left);
    let right = parse(right);
    left < right
}

fn network_attachment_from_arguments(
    network: &str,
    args: &DeferredNetworkArguments,
    priority: Option<i64>,
) -> NetworkAttachment {
    let as_string = |value: Option<&Value>| value.and_then(Value::as_str).map(str::to_owned);
    let aliases = args
        .aliases
        .as_ref()
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        });
    NetworkAttachment {
        network: network.to_owned(),
        aliases,
        links: args.links.as_ref().map(|links| {
            links
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        if python_truthy(value) {
                            python_text(value).unwrap_or_default()
                        } else {
                            String::new()
                        },
                    )
                })
                .collect()
        }),
        ipv4_address: as_string(args.ipv4_address.as_ref()),
        ipv6_address: as_string(args.ipv6_address.as_ref()),
        link_local_ips: args
            .link_local_ips
            .as_ref()
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default(),
        driver_opts: args
            .driver_opt
            .as_ref()
            .and_then(Value::as_object)
            .map(|values| {
                values
                    .iter()
                    .filter_map(|(key, value)| {
                        value.as_str().map(|value| (key.clone(), value.to_owned()))
                    })
                    .collect()
            })
            .unwrap_or_default(),
        mac_address: as_string(args.mac_address.as_ref()),
        priority,
    }
}
