use std::fmt::Debug;

use guerite_lifecycle::{CreateContainerRequest, NetworkAttachment};
use serde_json::{Map, Value, json};

use crate::AdapterError;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializedCreate {
    pub body: Value,
}

/// The create-config owned sibling is expected to provide a high-fidelity
/// materializer that preserves docker-py normalization. This adapter deliberately
/// does not duplicate that machinery.
pub trait CreateMaterializer: Send + Sync + Debug {
    fn materialize(
        &self,
        request: &CreateContainerRequest,
    ) -> Result<MaterializedCreate, AdapterError>;
}

/// Conservative fallback for simple neutral lifecycle payloads.
///
/// It preserves raw config and `HostConfig` JSON but does not attempt docker-py
/// defaults or proxy injection. Use a reviewed `guerite-create-config` bridge
/// for production parity.
#[derive(Clone, Copy, Debug, Default)]
pub struct NeutralCreateMaterializer;

impl CreateMaterializer for NeutralCreateMaterializer {
    fn materialize(
        &self,
        request: &CreateContainerRequest,
    ) -> Result<MaterializedCreate, AdapterError> {
        if request.source_has_shell_config {
            return Err(AdapterError::adapter_incompatible(
                "source Config.Shell is present; Docker SDK 7.2 rejects the corresponding shell keyword and native compatibility is not yet attested",
            ));
        }
        let mut body = request.config.clone();
        reject_undescribed_anonymous_volumes(request)?;
        body.insert("Image".into(), Value::String(request.image.clone()));
        body.insert(
            "HostConfig".into(),
            Value::Object(request.host_config.clone()),
        );
        if !request.networks.is_empty() {
            body.insert(
                "NetworkingConfig".into(),
                json!({"EndpointsConfig": network_endpoints(&request.networks)}),
            );
        }
        Ok(MaterializedCreate {
            body: Value::Object(body),
        })
    }
}

fn reject_undescribed_anonymous_volumes(
    request: &CreateContainerRequest,
) -> Result<(), AdapterError> {
    let Some(volumes) = request.config.get("Volumes").and_then(Value::as_object) else {
        return Ok(());
    };
    if volumes.is_empty() {
        return Ok(());
    }
    let binds = request
        .host_config
        .get("Binds")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter_map(|bind| bind.split(':').nth(1).map(str::to_owned))
        .collect::<std::collections::BTreeSet<_>>();
    let unspecified = volumes
        .keys()
        .filter(|path| !binds.contains(*path))
        .cloned()
        .collect::<Vec<_>>();
    if unspecified.is_empty() {
        Ok(())
    } else {
        Err(AdapterError::adapter_incompatible(format!(
            "neutral create materializer will not allocate undescribed anonymous volumes: {}",
            unspecified.join(", ")
        )))
    }
}

pub fn network_endpoint(network: &NetworkAttachment) -> Value {
    let mut endpoint = Map::new();
    if let Some(aliases) = &network.aliases {
        endpoint.insert("Aliases".into(), json!(aliases));
    }
    if let Some(links) = &network.links {
        let links = normalized_link_array(links);
        if !links.is_empty() {
            endpoint.insert("Links".into(), json!(links));
        }
    }
    let mut ipam = Map::new();
    if let Some(ipv4_address) = &network.ipv4_address {
        ipam.insert("IPv4Address".into(), Value::String(ipv4_address.clone()));
    }
    if let Some(ipv6_address) = &network.ipv6_address {
        ipam.insert("IPv6Address".into(), Value::String(ipv6_address.clone()));
    }
    if !network.link_local_ips.is_empty() {
        ipam.insert("LinkLocalIPs".into(), json!(network.link_local_ips));
    }
    if !ipam.is_empty() {
        endpoint.insert("IPAMConfig".into(), Value::Object(ipam));
    }
    if !network.driver_opts.is_empty() {
        endpoint.insert("DriverOpts".into(), json!(network.driver_opts));
    }
    if let Some(mac_address) = &network.mac_address {
        endpoint.insert("MacAddress".into(), json!(mac_address));
    }
    Value::Object(endpoint)
}

fn normalized_link_array(links: &std::collections::BTreeMap<String, String>) -> Vec<String> {
    links
        .iter()
        .filter_map(|(container, alias)| {
            let container = container.trim();
            let alias = alias.trim();
            if container.is_empty() || alias.is_empty() {
                None
            } else {
                Some(format!("{container}:{alias}"))
            }
        })
        .collect()
}

fn network_endpoints(networks: &[NetworkAttachment]) -> Map<String, Value> {
    networks
        .iter()
        .map(|network| (network.network.clone(), network_endpoint(network)))
        .collect()
}
