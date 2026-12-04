use thiserror::Error;

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub enum EndpointBuildError {
    #[error("Docker API {required} or newer is required")]
    ApiTooOld { required: &'static str },
    #[error("endpoint Links must contain only strings")]
    LinksMustBeStringEntries,
    #[error("network IPAMConfig must be a JSON object or falsey")]
    IpamConfigMustBeObject,
    #[error("network DriverOpts must be a dictionary when truthy")]
    DriverOptionsMustBeObject,
    #[error("network GwPriority must be an integer or null")]
    PriorityMustBeInteger,
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum CreateConfigError {
    #[error("inspect attributes must be a JSON object")]
    InspectAttributesMustBeObject,
    #[error("inspect Config must be a JSON object")]
    ConfigMustBeObject,
    #[error("NetworkSettings.Networks must be a JSON object when truthy")]
    NetworksMustBeObject,
    #[error("network {network} settings must be a JSON object")]
    NetworkSettingsMustBeObject { network: String },
    #[error("network {network}: {source}")]
    Endpoint {
        network: String,
        #[source]
        source: EndpointBuildError,
    },
    #[error("environment must be a JSON object or array compatible with docker-py")]
    InvalidEnvironment,
    #[error("volumes must be a string, array, object, or null compatible with docker-py")]
    InvalidVolumes,
    #[error("labels must be an array or object compatible with docker-py")]
    InvalidLabels,
    #[error("command is a shell-like string that cannot be split: {message}")]
    InvalidCommand { message: String },
    #[error("entrypoint is a shell-like string that cannot be split: {message}")]
    InvalidEntrypoint { message: String },
    #[error("healthcheck must be a JSON object when truthy")]
    InvalidHealthcheck,
    #[error("unsafe volume preservation for destination {destination}: {reason}")]
    UnsafeVolume { destination: String, reason: String },
    #[error("network {network} GwPriority must be an integer or null")]
    InvalidGatewayPriority { network: String },
    #[error("{feature} requires Docker API {required} or newer")]
    ApiTooOld {
        feature: &'static str,
        required: &'static str,
    },
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum LifecycleAdapterError {
    #[error("lifecycle HostConfig must be an object or null, not {actual}")]
    HostConfigMustBeObject { actual: &'static str },
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn endpoint_error_preserves_context_and_cause_for_operators() {
        let error = CreateConfigError::Endpoint {
            network: "fixture-net".into(),
            source: EndpointBuildError::ApiTooOld { required: "1.25" },
        };
        assert_eq!(
            error.to_string(),
            "network fixture-net: Docker API 1.25 or newer is required"
        );
        assert_eq!(
            error.source().unwrap().downcast_ref::<EndpointBuildError>(),
            Some(&EndpointBuildError::ApiTooOld { required: "1.25" })
        );
    }
}
