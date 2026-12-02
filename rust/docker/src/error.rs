use std::fmt;

use bollard::errors::Error as BollardError;

/// Stable error classes for callers that need retry or user-visible behavior.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorKind {
    InvalidConfiguration,
    UnsupportedApi,
    Timeout,
    Cancelled,
    NotFound,
    Unauthorized,
    Conflict,
    Server,
    Decode,
    Transport,
}

impl ErrorKind {
    #[must_use]
    pub const fn retryable(self) -> bool {
        matches!(self, Self::Timeout | Self::Transport | Self::Server)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfigurationProblem {
    NonUnicodeEnvironment(&'static str),
    EmptyHost,
    UnsupportedScheme(String),
    MissingPort,
    InvalidAddress,
    AddressHasCredentials,
    AddressHasQueryOrFragment,
    InvalidTimeout,
    TlsOnUnix,
    HttpWithTlsEnabled,
    MissingTlsConfiguration,
    MissingTlsFile(&'static str),
    InvalidApiVersion(String),
}

impl fmt::Display for ConfigurationProblem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonUnicodeEnvironment(name) => {
                write!(
                    formatter,
                    "environment variable {name} contains non-Unicode data"
                )
            }
            Self::EmptyHost => formatter.write_str("Docker host is empty"),
            Self::UnsupportedScheme(value) => {
                write!(formatter, "unsupported Docker host scheme {value:?}")
            }
            Self::MissingPort => formatter.write_str("Docker TCP host requires a port"),
            Self::InvalidAddress => formatter.write_str("invalid Docker host address"),
            Self::AddressHasCredentials => {
                formatter.write_str("Docker host credentials are not supported")
            }
            Self::AddressHasQueryOrFragment => {
                formatter.write_str("Docker host cannot contain a query or fragment")
            }
            Self::InvalidTimeout => formatter.write_str("Docker request timeout must be non-zero"),
            Self::TlsOnUnix => formatter.write_str("TLS options cannot be used with a Unix socket"),
            Self::HttpWithTlsEnabled => {
                formatter.write_str("explicit HTTP Docker host conflicts with TLS configuration")
            }
            Self::MissingTlsConfiguration => formatter.write_str(
                "HTTPS or Docker TLS requires DOCKER_CERT_PATH with ca.pem, cert.pem and key.pem",
            ),
            Self::MissingTlsFile(file) => {
                write!(
                    formatter,
                    "Docker TLS file is missing or unreadable: {file}"
                )
            }
            Self::InvalidApiVersion(version) => {
                write!(formatter, "invalid Docker API version {version:?}")
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{kind:?}: {message}")]
pub struct DockerError {
    pub kind: ErrorKind,
    pub message: String,
    #[source]
    source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl DockerError {
    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    pub fn configuration(problem: ConfigurationProblem) -> Self {
        Self::new(ErrorKind::InvalidConfiguration, problem.to_string())
    }

    #[must_use]
    pub fn unsupported_api(actual: &str, minimum: &str) -> Self {
        Self::new(
            ErrorKind::UnsupportedApi,
            format!("Docker API {actual} is older than Guerite's minimum {minimum}"),
        )
    }

    #[must_use]
    pub fn cancelled() -> Self {
        Self::new(ErrorKind::Cancelled, "operation was cancelled")
    }

    #[must_use]
    pub(crate) fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            source: None,
        }
    }

    #[must_use]
    pub const fn kind(&self) -> ErrorKind {
        self.kind
    }

    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        self.kind.retryable()
    }

    pub(crate) fn response(status: http::StatusCode, message: impl Into<String>) -> Self {
        let kind = match status.as_u16() {
            404 => ErrorKind::NotFound,
            401 | 403 => ErrorKind::Unauthorized,
            409 => ErrorKind::Conflict,
            500..=599 => ErrorKind::Server,
            _ => ErrorKind::Transport,
        };
        Self::new(
            kind,
            format!(
                "Docker responded with status code {}: {}",
                status.as_u16(),
                message.into()
            ),
        )
    }

    pub(crate) fn with_source(
        kind: ErrorKind,
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            kind,
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }
}

impl From<BollardError> for DockerError {
    fn from(error: BollardError) -> Self {
        let kind = match &error {
            BollardError::RequestTimeoutError => ErrorKind::Timeout,
            BollardError::DockerResponseServerError {
                status_code: 404, ..
            } => ErrorKind::NotFound,
            BollardError::DockerResponseServerError {
                status_code: 401 | 403,
                ..
            } => ErrorKind::Unauthorized,
            BollardError::DockerResponseServerError {
                status_code: 409, ..
            } => ErrorKind::Conflict,
            BollardError::DockerResponseServerError {
                status_code: 500..=599,
                ..
            } => ErrorKind::Server,
            BollardError::JsonDataError { .. }
            | BollardError::JsonSerdeError { .. }
            | BollardError::StrParseError { .. } => ErrorKind::Decode,
            _ => ErrorKind::Transport,
        };
        Self::with_source(kind, error.to_string(), error)
    }
}

impl From<serde_json::Error> for DockerError {
    fn from(error: serde_json::Error) -> Self {
        Self::with_source(ErrorKind::Decode, error.to_string(), error)
    }
}
