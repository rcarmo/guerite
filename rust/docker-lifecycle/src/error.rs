use guerite_docker::{DockerError, ErrorKind};
use guerite_lifecycle::{EngineError, EngineErrorKind};
use thiserror::Error;

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum AdapterError {
    #[error("create materialization failed: {0}")]
    Materialization(String),
    #[error("adapter incompatibility: {0}")]
    Incompatible(String),
    #[error("Docker response is missing {field}")]
    MissingResponseField { field: &'static str },
    #[error("Docker response field {field} is {actual}")]
    InvalidResponseField {
        field: &'static str,
        actual: &'static str,
    },
}

impl AdapterError {
    #[must_use]
    pub fn materialization(message: impl Into<String>) -> Self {
        Self::Materialization(message.into())
    }

    #[must_use]
    pub fn adapter_incompatible(message: impl Into<String>) -> Self {
        Self::Incompatible(message.into())
    }
}

impl From<AdapterError> for EngineError {
    fn from(error: AdapterError) -> Self {
        let kind = match error {
            AdapterError::Incompatible(_) => EngineErrorKind::AdapterIncompatible,
            _ => EngineErrorKind::Protocol,
        };
        Self::new(kind, error.to_string())
    }
}

#[allow(clippy::needless_pass_by_value)]
pub fn docker_error(error: DockerError) -> EngineError {
    let kind = match error.kind() {
        ErrorKind::Timeout => EngineErrorKind::Timeout,
        ErrorKind::NotFound => EngineErrorKind::NotFound,
        ErrorKind::InvalidConfiguration | ErrorKind::UnsupportedApi => {
            EngineErrorKind::AdapterIncompatible
        }
        ErrorKind::Decode => EngineErrorKind::Protocol,
        ErrorKind::Conflict
        | ErrorKind::Unauthorized
        | ErrorKind::Server
        | ErrorKind::Transport
        | ErrorKind::Cancelled => EngineErrorKind::Api,
    };
    EngineError::new(kind, error.to_string())
}

pub fn missing(field: &'static str) -> EngineError {
    AdapterError::MissingResponseField { field }.into()
}
