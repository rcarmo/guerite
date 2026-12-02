use std::fmt;

use thiserror::Error;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EndpointBuildError {
    ApiTooOld { required: &'static str },
    LinksMustBeStringEntries,
    IpamConfigMustBeObject,
    DriverOptionsMustBeObject,
    PriorityMustBeInteger,
}

impl fmt::Display for EndpointBuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ApiTooOld { required } => {
                write!(formatter, "Docker API {required} or newer is required")
            }
            Self::LinksMustBeStringEntries => {
                formatter.write_str("endpoint Links must contain only strings")
            }
            Self::IpamConfigMustBeObject => {
                formatter.write_str("network IPAMConfig must be a JSON object or falsey")
            }
            Self::DriverOptionsMustBeObject => {
                formatter.write_str("network DriverOpts must be a dictionary when truthy")
            }
            Self::PriorityMustBeInteger => {
                formatter.write_str("network GwPriority must be an integer or null")
            }
        }
    }
}

impl std::error::Error for EndpointBuildError {}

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
