use std::collections::BTreeMap;

use guerite_create_config::{CreateConfig, MountVisibility};
use guerite_docker_lifecycle::{AdapterError, CreateMaterializer, MaterializedCreate};
use guerite_lifecycle::{CreateContainerRequest, NetworkAttachment};
use serde_json::{Map, Value, json};

#[derive(Clone, Debug)]
pub struct DockerCreateMaterializer {
    config: CreateConfig,
}

impl DockerCreateMaterializer {
    #[must_use]
    pub fn new(api_version: impl Into<String>) -> Self {
        Self {
            config: CreateConfig::default().api_version(api_version),
        }
    }
}

impl CreateMaterializer for DockerCreateMaterializer {
    fn materialize(
        &self,
        request: &CreateContainerRequest,
    ) -> Result<MaterializedCreate, AdapterError> {
        if request.source_has_shell_config {
            return Err(AdapterError::adapter_incompatible(
                "source Config.Shell is present; the Docker SDK 7.2 shell keyword remains rejected",
            ));
        }
        let attributes = json!({
            "Config": request.config,
            "HostConfig": request.host_config,
            "NetworkSettings": {
                "Networks": network_inspection(&request.networks),
            },
            "Mounts": request.inspected_mounts
        });
        let plan = self
            .config
            .build(
                &attributes,
                request.image.clone(),
                request.name.clone(),
                |_source| MountVisibility::Unknown,
            )
            .map_err(|error| AdapterError::materialization(error.to_string()))?;
        Ok(MaterializedCreate {
            body: Value::Object(plan.engine_request),
        })
    }
}

fn network_inspection(networks: &[NetworkAttachment]) -> Map<String, Value> {
    networks
        .iter()
        .map(|network| {
            let mut value = Map::new();
            if let Some(aliases) = &network.aliases {
                value.insert("Aliases".into(), json!(aliases));
            }
            if let Some(links) = &network.links {
                value.insert("Links".into(), links_to_inspect(links));
            }
            let mut ipam = Map::new();
            if let Some(ipv4) = &network.ipv4_address {
                ipam.insert("IPv4Address".into(), Value::String(ipv4.clone()));
            }
            if let Some(ipv6) = &network.ipv6_address {
                ipam.insert("IPv6Address".into(), Value::String(ipv6.clone()));
            }
            if !network.link_local_ips.is_empty() {
                ipam.insert("LinkLocalIPs".into(), json!(network.link_local_ips));
            }
            value.insert("IPAMConfig".into(), Value::Object(ipam));
            if !network.driver_opts.is_empty() {
                value.insert("DriverOpts".into(), json!(network.driver_opts));
            }
            if let Some(mac) = &network.mac_address {
                value.insert("MacAddress".into(), Value::String(mac.clone()));
            }
            if let Some(priority) = network.priority {
                value.insert("GatewayPriority".into(), json!(priority));
            }
            (network.network.clone(), Value::Object(value))
        })
        .collect()
}

fn links_to_inspect(links: &BTreeMap<String, String>) -> Value {
    let values = links
        .iter()
        .map(|(container, alias)| format!("/{container}:{alias}"))
        .collect::<Vec<_>>();
    json!(values)
}
