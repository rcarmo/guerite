use std::collections::BTreeMap;
use std::io::BufReader;
use std::time::Duration;

use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use http_body_util::{BodyExt, Full, Limited};
use hyper::Request;
use hyper::body::Incoming;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use hyperlocal::{UnixConnector, Uri as UnixUri};
use rustls::{ClientConfig, RootCertStore};
use serde_json::Value;
use tokio::time::timeout;

use crate::error::{DockerError, ErrorKind};
use crate::options::{ApiVersion, ParsedHost, TlsOptions};

pub type HttpClient = HyperClient<HttpConnector, Full<Bytes>>;
pub type UnixClient = HyperClient<UnixConnector, Full<Bytes>>;
pub type HttpsClient = HyperClient<HttpsConnector<HttpConnector>, Full<Bytes>>;

#[derive(Clone, Debug)]
pub enum RawConnection {
    Http(HttpClient),
    Unix {
        client: UnixClient,
        socket: std::path::PathBuf,
    },
    Https(HttpsClient),
}

#[derive(Clone, Debug)]
pub struct RawTransport {
    connection: RawConnection,
    endpoint: String,
}

impl RawTransport {
    pub(crate) fn new(parsed: ParsedHost) -> Result<Self, DockerError> {
        let connection = match &parsed {
            ParsedHost::Http(_) | ParsedHost::Https { .. } => {
                let mut connector = HttpConnector::new();
                connector.enforce_http(false);
                if let ParsedHost::Https { tls, .. } = &parsed {
                    Self::https(tls)?
                } else {
                    let client = HyperClient::builder(TokioExecutor::new()).build(connector);
                    RawConnection::Http(client)
                }
            }
            ParsedHost::Unix(path) => {
                let client = HyperClient::builder(TokioExecutor::new()).build(UnixConnector);
                RawConnection::Unix {
                    client,
                    socket: path.clone(),
                }
            }
        };
        let endpoint = match parsed {
            ParsedHost::Http(address) | ParsedHost::Https { address, .. } => address,
            ParsedHost::Unix(_) => "http://localhost".into(),
        };
        Ok(Self {
            connection,
            endpoint,
        })
    }

    fn https(tls: &TlsOptions) -> Result<RawConnection, DockerError> {
        validate_tls_files(tls)?;
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut roots = RootCertStore::empty();
        let mut ca_reader = BufReader::new(std::fs::File::open(tls.ca()).map_err(|error| {
            DockerError::with_source(ErrorKind::InvalidConfiguration, error.to_string(), error)
        })?);
        let certificates = rustls_pemfile::certs(&mut ca_reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                DockerError::with_source(
                    ErrorKind::InvalidConfiguration,
                    format!("could not parse {}", tls.ca().display()),
                    error,
                )
            })?;
        let (accepted, rejected) = roots.add_parsable_certificates(certificates);
        if accepted == 0 || rejected != 0 {
            return Err(DockerError::new(
                ErrorKind::InvalidConfiguration,
                format!("could not parse {}", tls.ca().display()),
            ));
        }

        let mut cert_reader = BufReader::new(std::fs::File::open(tls.cert()).map_err(|error| {
            DockerError::with_source(ErrorKind::InvalidConfiguration, error.to_string(), error)
        })?);
        let client_certificates = rustls_pemfile::certs(&mut cert_reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                DockerError::with_source(
                    ErrorKind::InvalidConfiguration,
                    format!("could not parse {}", tls.cert().display()),
                    error,
                )
            })?;
        let mut key_reader = BufReader::new(std::fs::File::open(tls.key()).map_err(|error| {
            DockerError::with_source(ErrorKind::InvalidConfiguration, error.to_string(), error)
        })?);
        let key = rustls_pemfile::private_key(&mut key_reader)
            .map_err(|error| {
                DockerError::with_source(
                    ErrorKind::InvalidConfiguration,
                    format!("could not parse {}", tls.key().display()),
                    error,
                )
            })?
            .ok_or_else(|| {
                DockerError::new(
                    ErrorKind::InvalidConfiguration,
                    format!("{} contains no private key", tls.key().display()),
                )
            })?;

        let config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(client_certificates, key)
            .map_err(|error| {
                DockerError::with_source(
                    ErrorKind::InvalidConfiguration,
                    "Docker TLS client identity is invalid",
                    error,
                )
            })?;
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config(config)
            .https_only()
            .enable_http1()
            .build();
        let client = HyperClient::builder(TokioExecutor::new()).build(connector);
        Ok(RawConnection::Https(client))
    }

    pub(crate) async fn send(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        body: Option<&[u8]>,
        request_timeout: Option<Duration>,
        registry_auth: Option<HeaderValue>,
    ) -> Result<http::Response<Incoming>, DockerError> {
        let target = self.path(path, query)?;
        // Docker uses 304 to report that a requested start/stop is already
        // satisfied. It is not a successful create, removal or other mutation.
        let accepts_304 = method == Method::POST && idempotent_start_or_stop(path);
        let mut builder = Request::builder()
            .method(method)
            .uri(target)
            .header(CONTENT_TYPE, "application/json");
        if let Some(auth) = registry_auth {
            builder = builder.header("X-Registry-Auth", auth);
        }
        let request = builder
            .body(Full::new(Bytes::copy_from_slice(body.unwrap_or_default())))
            .map_err(|error| DockerError::new(ErrorKind::Transport, error.to_string()))?;
        let future = self.execute(request);
        let response = match request_timeout {
            Some(duration) => timeout(duration, future).await.map_err(|error| {
                DockerError::with_source(
                    ErrorKind::Timeout,
                    "Docker Engine request timed out",
                    error,
                )
            })??,
            None => future.await?,
        };
        if response.status().is_success()
            || (accepts_304 && response.status() == StatusCode::NOT_MODIFIED)
        {
            Ok(response)
        } else {
            let status = response.status();
            let message = if registry_request(path) {
                // The daemon or registry can echo request data; never return it for pulls.
                "Docker image pull rejected".to_owned()
            } else {
                let body = Limited::new(response.into_body(), 64 * 1024)
                    .collect()
                    .await
                    .map_err(|_| {
                        DockerError::new(
                            ErrorKind::Transport,
                            "Docker error body was truncated or exceeded its size limit",
                        )
                    })?;
                parse_error_message(&body.to_bytes())
            };
            Err(DockerError::response(status, message))
        }
    }

    async fn execute(
        &self,
        request: Request<Full<Bytes>>,
    ) -> Result<http::Response<Incoming>, DockerError> {
        match &self.connection {
            RawConnection::Http(client) => client.request(request).await.map_err(|error| {
                DockerError::with_source(ErrorKind::Transport, error.to_string(), error)
            }),
            RawConnection::Https(client) => client.request(request).await.map_err(|error| {
                DockerError::with_source(ErrorKind::Transport, error.to_string(), error)
            }),
            RawConnection::Unix { client, .. } => client.request(request).await.map_err(|error| {
                DockerError::with_source(ErrorKind::Transport, error.to_string(), error)
            }),
        }
    }

    fn path(&self, path: &str, query: &[(String, String)]) -> Result<Uri, DockerError> {
        let mut target = path.to_owned();
        if !query.is_empty() {
            let mut serializer = url::form_urlencoded::Serializer::new(String::new());
            serializer.extend_pairs(query);
            target.push('?');
            target.push_str(&serializer.finish());
        }
        match &self.connection {
            RawConnection::Unix { socket, .. } => Ok(UnixUri::new(socket, &target).into()),
            RawConnection::Http(_) | RawConnection::Https(_) => {
                format!("{}{}", self.endpoint.trim_end_matches('/'), target)
                    .parse()
                    .map_err(|error| {
                        DockerError::with_source(
                            ErrorKind::InvalidConfiguration,
                            "invalid Docker request URI",
                            error,
                        )
                    })
            }
        }
    }
}

fn validate_tls_files(tls: &TlsOptions) -> Result<(), DockerError> {
    for (name, path) in [
        ("ca.pem", tls.ca()),
        ("cert.pem", tls.cert()),
        ("key.pem", tls.key()),
    ] {
        if !path.is_file() {
            return Err(DockerError::configuration(
                crate::ConfigurationProblem::MissingTlsFile(name),
            ));
        }
    }
    Ok(())
}

fn parse_error_message(bytes: &[u8]) -> String {
    serde_json::from_slice::<Value>(bytes)
        .ok()
        .and_then(|value| {
            value
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .or_else(|| String::from_utf8(bytes.to_vec()).ok())
        .unwrap_or_else(|| "Docker Engine error".into())
}

const MAX_JSON_BODY_BYTES: usize = 32 * 1024 * 1024;

pub async fn json_body(response: http::Response<Incoming>) -> Result<Value, DockerError> {
    let bytes = Limited::new(response.into_body(), MAX_JSON_BODY_BYTES)
        .collect()
        .await
        .map_err(|_| {
            DockerError::new(
                ErrorKind::Transport,
                "Docker JSON body was truncated or exceeded its 32 MiB limit",
            )
        })?
        .to_bytes();
    if bytes.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_slice(&bytes).map_err(DockerError::from)
}

pub fn path_without_api_version(path: &str) -> &str {
    let Some((version, _)) = path
        .strip_prefix("/v")
        .and_then(|path| path.split_once('/'))
    else {
        return path;
    };
    let Some((major, minor)) = version.split_once('.') else {
        return path;
    };
    let numeric = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    if numeric(major) && numeric(minor) {
        &path[2 + version.len()..]
    } else {
        path
    }
}

fn idempotent_start_or_stop(path: &str) -> bool {
    let Some(path) = path_without_api_version(path).strip_prefix("/containers/") else {
        return false;
    };
    matches!(path.split_once('/'), Some((id, "start" | "stop")) if !id.is_empty())
}

fn registry_request(path: &str) -> bool {
    path_without_api_version(path) == "/images/create"
}

const MAX_PULL_RECORD_BYTES: usize = 1024 * 1024;

pub async fn check_pull_stream(response: http::Response<Incoming>) -> Result<(), DockerError> {
    let mut body = response.into_body();
    let mut pending = Vec::new();
    let mut seen_record = false;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| {
            DockerError::new(
                ErrorKind::Transport,
                "Docker image pull response ended unexpectedly",
            )
        })?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        for chunk in data.split_inclusive(|byte| *byte == b'\n') {
            let complete = chunk.last() == Some(&b'\n');
            let payload = if complete {
                &chunk[..chunk.len() - 1]
            } else {
                chunk
            };
            if payload.len() > MAX_PULL_RECORD_BYTES - pending.len() {
                return Err(DockerError::new(
                    ErrorKind::Decode,
                    "Docker pull record exceeded its size limit",
                ));
            }
            pending.extend_from_slice(payload);
            if complete {
                seen_record |= validate_pull_record(&pending)?;
                pending.clear();
            }
        }
    }
    seen_record |= validate_pull_record(&pending)?;
    if !seen_record {
        return Err(DockerError::new(
            ErrorKind::Decode,
            "Docker image pull returned no progress records",
        ));
    }
    Ok(())
}

fn validate_pull_record(line: &[u8]) -> Result<bool, DockerError> {
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(false);
    }
    let record: serde_json::Map<String, Value> = serde_json::from_slice(line).map_err(|_| {
        DockerError::new(
            ErrorKind::Decode,
            "Docker image pull returned an invalid progress record",
        )
    })?;
    if ["error", "errorDetail"]
        .iter()
        .any(|key| record.get(*key).is_some_and(|value| !value.is_null()))
    {
        return Err(DockerError::new(
            ErrorKind::Server,
            "Docker image pull reported a stream error",
        ));
    }
    Ok(true)
}

pub fn version_from_response(
    value: &Value,
) -> Result<(ApiVersion, Option<ApiVersion>), DockerError> {
    let api = value
        .get("ApiVersion")
        .and_then(Value::as_str)
        .ok_or_else(|| DockerError::new(ErrorKind::Decode, "Docker /version omitted ApiVersion"))?;
    let minimum = value
        .get("MinAPIVersion")
        .and_then(Value::as_str)
        .map(ApiVersion::parse)
        .transpose()?;
    Ok((ApiVersion::parse(api)?, minimum))
}

pub fn response_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    headers
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_owned(), value.to_owned()))
        })
        .collect()
}
