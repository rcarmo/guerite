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
/// defaults, proxy injection, or volume identity preservation. Use the reviewed
/// `guerite-create-config` bridge for payloads that require those policies.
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
        reject_volume_replacement(request)?;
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

fn reject_volume_replacement(request: &CreateContainerRequest) -> Result<(), AdapterError> {
    let declares_volume = request.config.get("Volumes").is_some_and(|volumes| {
        !volumes.is_null()
            && volumes
                .as_object()
                .is_none_or(|entries| !entries.is_empty())
    });
    let has_inspected_volume = request
        .inspected_mounts
        .iter()
        .any(|mount| mount.mount_type == "volume");
    let has_volume_mount = request
        .host_config
        .get("Mounts")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .any(|mount| mount.get("Type").and_then(Value::as_str) == Some("volume"));
    if declares_volume || has_inspected_volume || has_volume_mount {
        return Err(AdapterError::adapter_incompatible(
            "volume replacement requires a materializer that preserves inspected volume identity",
        ));
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use guerite_lifecycle::Mount;
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn neutral_materializer_will_not_lose_an_effective_undeclared_volume() {
        let request = CreateContainerRequest {
            image: "example/app:new".into(),
            name: "app".into(),
            inspected_mounts: vec![Mount {
                mount_type: "volume".into(),
                destination: Some("/data".into()),
                name: Some("fixture-data".into()),
                ..Mount::default()
            }],
            ..CreateContainerRequest::default()
        };
        let error = NeutralCreateMaterializer.materialize(&request).unwrap_err();
        assert!(error.to_string().contains("inspected volume identity"));
    }

    #[test]
    fn neutral_materializer_keeps_simple_config_and_renders_endpoint_options() {
        let attachment = NetworkAttachment {
            network: "test-net".into(),
            aliases: Some(vec!["app".into()]),
            links: Some(BTreeMap::from([
                (" database ".into(), " db ".into()),
                ("disabled".into(), " ".into()),
            ])),
            ipv4_address: Some("192.0.2.2".into()),
            ipv6_address: Some("2001:db8::2".into()),
            link_local_ips: vec!["169.254.1.2".into()],
            driver_opts: BTreeMap::from([("example".into(), "option".into())]),
            mac_address: Some("02:42:00:00:00:01".into()),
            ..NetworkAttachment::default()
        };
        let want = json!({"Aliases":["app"],"Links":["database:db"],
            "IPAMConfig":{"IPv4Address":"192.0.2.2","IPv6Address":"2001:db8::2","LinkLocalIPs":["169.254.1.2"]},
            "DriverOpts":{"example":"option"},"MacAddress":"02:42:00:00:00:01"});
        assert_eq!(network_endpoint(&attachment), want);
        let request = CreateContainerRequest {
            image: "example/app:new".into(),
            config: Map::from_iter([
                ("Image".into(), json!("example/app:old")),
                ("Cmd".into(), json!(["app"])),
            ]),
            host_config: Map::from_iter([("NetworkMode".into(), json!("test-net"))]),
            networks: vec![attachment],
            ..CreateContainerRequest::default()
        };
        let materializer: &dyn CreateMaterializer = &NeutralCreateMaterializer;
        let output = materializer.materialize(&request).unwrap().body;
        assert_eq!(
            output,
            json!({"Image":"example/app:new","Cmd":["app"],"HostConfig":{"NetworkMode":"test-net"},"NetworkingConfig":{"EndpointsConfig":{"test-net":want}}})
        );
    }
}
