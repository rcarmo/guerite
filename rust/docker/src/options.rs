use std::collections::BTreeMap;
use std::env;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bollard::ClientVersion;
use url::Url;

use crate::error::{ConfigurationProblem, DockerError};

pub const DEFAULT_DOCKER_HOST: &str = "unix://var/run/docker.sock";
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
pub const MINIMUM_DOCKER_API_VERSION: &str = "1.24";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TlsOptions {
    pub directory: PathBuf,
}

impl TlsOptions {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }

    #[must_use]
    pub fn ca(&self) -> PathBuf {
        self.directory.join("ca.pem")
    }

    #[must_use]
    pub fn cert(&self) -> PathBuf {
        self.directory.join("cert.pem")
    }

    #[must_use]
    pub fn key(&self) -> PathBuf {
        self.directory.join("key.pem")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ApiVersion {
    pub major: usize,
    pub minor: usize,
}

impl ApiVersion {
    pub fn parse(value: &str) -> Result<Self, DockerError> {
        let (major, minor) = value.split_once('.').ok_or_else(|| {
            DockerError::configuration(ConfigurationProblem::InvalidApiVersion(value.into()))
        })?;
        if minor.contains('.') || major.is_empty() || minor.is_empty() {
            return Err(DockerError::configuration(
                ConfigurationProblem::InvalidApiVersion(value.into()),
            ));
        }
        Ok(Self {
            major: major.parse().map_err(|_| {
                DockerError::configuration(ConfigurationProblem::InvalidApiVersion(value.into()))
            })?,
            minor: minor.parse().map_err(|_| {
                DockerError::configuration(ConfigurationProblem::InvalidApiVersion(value.into()))
            })?,
        })
    }

    #[must_use]
    pub(crate) const fn bollard(self) -> ClientVersion {
        ClientVersion {
            major_version: self.major,
            minor_version: self.minor,
        }
    }

    #[must_use]
    pub(crate) const fn at_least(self, minimum: Self) -> bool {
        self.major > minimum.major || (self.major == minimum.major && self.minor >= minimum.minor)
    }
}

impl std::fmt::Display for ApiVersion {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}", self.major, self.minor)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientOptions {
    pub host: String,
    pub timeout: Duration,
    pub tls: Option<TlsOptions>,
    pub api_version: Option<ApiVersion>,
    pub tls_verify: Option<bool>,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            host: DEFAULT_DOCKER_HOST.into(),
            timeout: DEFAULT_REQUEST_TIMEOUT,
            tls: None,
            api_version: None,
            tls_verify: None,
        }
    }
}

impl ClientOptions {
    /// Build options from the four Docker connection variables Guerite documents.
    ///
    /// This deliberately does not read proxy, credential-store, or unrelated Docker
    /// context configuration. Supplying a map also keeps tests independent from the
    /// process environment.
    pub fn from_environment_map<I, K, V>(entries: I) -> Result<Self, DockerError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let values: BTreeMap<String, String> = entries
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect();
        Self::from_lookup(&|name| values.get(name).cloned())
    }

    pub fn from_environment() -> Result<Self, DockerError> {
        Self::from_process_environment()
    }

    /// Compose connection variables with the authoritative native Settings host.
    ///
    /// This preserves TLS intent from the process environment while preventing a
    /// second host source from silently disagreeing with `settings.docker_host`.
    pub fn from_environment_with_host(host: impl Into<String>) -> Result<Self, DockerError> {
        let mut options = Self::from_process_environment()?;
        options.host = host.into();
        options.validate()?;
        Ok(options)
    }

    fn from_process_environment() -> Result<Self, DockerError> {
        Self::from_process_lookup(|name| env::var_os(name))
    }

    fn from_process_lookup(
        mut read: impl FnMut(&str) -> Option<OsString>,
    ) -> Result<Self, DockerError> {
        let values = [
            "DOCKER_HOST",
            "DOCKER_CERT_PATH",
            "DOCKER_TLS_VERIFY",
            "HOME",
        ]
        .into_iter()
        .map(|name| {
            read(name)
                .map(|value| unicode_environment(name, value))
                .transpose()
                .map(|value| (name, value))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
        Self::from_lookup(&|name| values.get(name).and_then(Clone::clone))
    }

    pub fn validate(&self) -> Result<(), DockerError> {
        self.parsed_host().map(|_| ())
    }

    pub(crate) fn parsed_host(&self) -> Result<ParsedHost, DockerError> {
        if self.timeout.is_zero() {
            return Err(DockerError::configuration(
                ConfigurationProblem::InvalidTimeout,
            ));
        }
        parse_host(&self.host, self.tls.as_ref())
    }

    fn from_lookup(lookup: &dyn Fn(&str) -> Option<String>) -> Result<Self, DockerError> {
        let host = lookup("DOCKER_HOST")
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| DEFAULT_DOCKER_HOST.into());
        let cert_path = lookup("DOCKER_CERT_PATH").filter(|value| !value.is_empty());
        let tls_verify = lookup("DOCKER_TLS_VERIFY").map(|value| parse_tls_verify(&value));
        let tls_requested =
            cert_path.is_some() || tls_verify == Some(true) || host.starts_with("https://");

        let tls = if tls_requested {
            let directory = cert_path
                .or_else(|| home_docker_directory(lookup))
                .ok_or_else(|| {
                    DockerError::configuration(ConfigurationProblem::MissingTlsConfiguration)
                })?;
            Some(TlsOptions::new(directory))
        } else {
            None
        };

        let options = Self {
            host,
            tls,
            tls_verify,
            ..Self::default()
        };
        options.validate()?;
        Ok(options)
    }
}

fn unicode_environment(name: &'static str, value: OsString) -> Result<String, DockerError> {
    value
        .into_string()
        .map_err(|_| DockerError::configuration(ConfigurationProblem::NonUnicodeEnvironment(name)))
}

fn parse_tls_verify(value: &str) -> bool {
    !matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "" | "0" | "false" | "no" | "off"
    )
}

fn home_docker_directory(lookup: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    lookup("HOME")
        .map(PathBuf::from)
        .map(|home| home.join(".docker"))
        .and_then(|path| path.to_str().map(str::to_owned))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParsedHost {
    Unix(PathBuf),
    Http(String),
    Https { address: String, tls: TlsOptions },
}

fn parse_host(host: &str, tls: Option<&TlsOptions>) -> Result<ParsedHost, DockerError> {
    let host = if host.is_empty() {
        DEFAULT_DOCKER_HOST
    } else {
        host
    };
    if host == "unix://" {
        if tls.is_some() {
            return Err(DockerError::configuration(ConfigurationProblem::TlsOnUnix));
        }
        return Ok(ParsedHost::Unix(PathBuf::from("/var/run/docker.sock")));
    }
    if let Some(path) = host.strip_prefix("unix://") {
        if tls.is_some() {
            return Err(DockerError::configuration(ConfigurationProblem::TlsOnUnix));
        }
        let normalized = if path.starts_with('/') {
            PathBuf::from(path)
        } else if path.is_empty() {
            PathBuf::from("/var/run/docker.sock")
        } else {
            Path::new("/").join(path)
        };
        return Ok(ParsedHost::Unix(normalized));
    }
    if let Some(path) = host.strip_prefix("http+unix://") {
        if tls.is_some() {
            return Err(DockerError::configuration(ConfigurationProblem::TlsOnUnix));
        }
        let normalized = if path.starts_with('/') {
            PathBuf::from(path)
        } else {
            Path::new("/").join(path)
        };
        return Ok(ParsedHost::Unix(normalized));
    }

    let parsed = Url::parse(host)
        .map_err(|_| DockerError::configuration(ConfigurationProblem::InvalidAddress))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(DockerError::configuration(
            ConfigurationProblem::AddressHasCredentials,
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(DockerError::configuration(
            ConfigurationProblem::AddressHasQueryOrFragment,
        ));
    }

    match parsed.scheme() {
        "tcp" => {
            require_tcp_port(host)?;
            tls.map_or_else(
                || Ok(ParsedHost::Http(with_scheme(host, "http"))),
                |tls| {
                    Ok(ParsedHost::Https {
                        address: with_scheme(host, "https"),
                        tls: tls.clone(),
                    })
                },
            )
        }
        "http" => {
            require_tcp_port(host)?;
            if tls.is_some() {
                Err(DockerError::configuration(
                    ConfigurationProblem::HttpWithTlsEnabled,
                ))
            } else {
                Ok(ParsedHost::Http(host.into()))
            }
        }
        "https" => {
            require_tcp_port(host)?;
            tls.map_or_else(
                || {
                    Err(DockerError::configuration(
                        ConfigurationProblem::MissingTlsConfiguration,
                    ))
                },
                |tls| {
                    Ok(ParsedHost::Https {
                        address: host.into(),
                        tls: tls.clone(),
                    })
                },
            )
        }
        scheme => Err(DockerError::configuration(
            ConfigurationProblem::UnsupportedScheme(scheme.into()),
        )),
    }
}

fn require_tcp_port(host: &str) -> Result<(), DockerError> {
    let authority = host
        .split_once("://")
        .map_or(host, |(_, rest)| rest)
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    let port = authority.rfind(']').map_or_else(
        || authority.rsplit_once(':').map(|(_, port)| port),
        |bracket| {
            authority
                .get(bracket + 1..)
                .and_then(|suffix| suffix.strip_prefix(':'))
        },
    );
    port.and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .map(|_| ())
        .ok_or_else(|| DockerError::configuration(ConfigurationProblem::MissingPort))
}

fn with_scheme(host: &str, scheme: &str) -> String {
    host.split_once("://").map_or_else(
        || format!("{scheme}://{host}"),
        |(_, rest)| format!("{scheme}://{rest}"),
    )
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;

    use super::*;

    #[test]
    fn empty_host_uses_python_default() {
        let options = ClientOptions::from_environment_map([("DOCKER_HOST", "")])
            .expect("empty host is defaulted");
        assert_eq!(options.host, DEFAULT_DOCKER_HOST);
    }

    #[test]
    fn explicit_standard_ports_are_accepted() {
        ClientOptions::from_environment_map([("DOCKER_HOST", "http://127.0.0.1:80")])
            .expect("HTTP port 80");
        ClientOptions {
            host: "https://127.0.0.1:443".into(),
            tls: Some(TlsOptions::new("/private/test-certs")),
            ..ClientOptions::default()
        }
        .validate()
        .expect("HTTPS port 443");
    }

    #[test]
    fn explicit_zero_disables_environment_tls_but_not_https_intent() {
        let plain = ClientOptions::from_environment_map([
            ("DOCKER_HOST", "tcp://127.0.0.1:2375"),
            ("DOCKER_TLS_VERIFY", "0"),
        ])
        .expect("explicit zero requests plaintext TCP");
        assert_eq!(plain.tls_verify, Some(false));
        assert!(plain.tls.is_none());

        let https = ClientOptions::from_environment_map([
            ("DOCKER_HOST", "https://127.0.0.1:443"),
            ("DOCKER_TLS_VERIFY", "0"),
        ])
        .expect_err("HTTPS never becomes plaintext");
        assert_eq!(https.kind(), crate::ErrorKind::InvalidConfiguration);
    }

    #[cfg(unix)]
    #[test]
    fn used_non_unicode_docker_environment_is_rejected() {
        use std::os::unix::ffi::OsStringExt;

        let invalid = OsString::from_vec(vec![b'u', b'n', 0xff]);
        let error = ClientOptions::from_process_lookup(|name| {
            (name == "DOCKER_HOST").then(|| invalid.clone())
        })
        .expect_err("non-Unicode Docker host");
        assert_eq!(error.kind(), crate::ErrorKind::InvalidConfiguration);
        assert!(error.to_string().contains("DOCKER_HOST"));
    }

    #[test]
    fn native_settings_host_composes_with_tls_environment() {
        let options = ClientOptions::from_environment_map([
            ("DOCKER_HOST", "tcp://ignored:2375"),
            ("DOCKER_CERT_PATH", "/private/certs"),
        ])
        .expect("environment");
        let mut composed = options;
        composed.host = "tcp://settings-host:2376".into();
        composed.validate().expect("composed host");
        assert_eq!(composed.host, "tcp://settings-host:2376");
        assert_eq!(
            composed.tls.as_ref().map(|tls| tls.directory.as_path()),
            Some(Path::new("/private/certs"))
        );
    }
}
