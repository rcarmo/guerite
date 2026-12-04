use std::env;
use std::fmt;
use std::io::Read;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE};
use http::HeaderValue;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

use crate::{DockerError, ErrorKind};

const CONFIG_LIMIT: u64 = 1024 * 1024;
const HELPER_LIMIT: u64 = 128 * 1024;
const HELPER_TIMEOUT: Duration = Duration::from_secs(10);
const HUB: &str = "docker.io";
const HUB_URL: &str = "https://index.docker.io/v1/";

#[derive(Clone, Default)]
pub struct DockerClientConfig {
    values: Value,
    host: String,
}

impl fmt::Debug for DockerClientConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DockerClientConfig([redacted])")
    }
}

impl DockerClientConfig {
    pub(crate) fn load(host: String) -> Self {
        let path = env::var_os("DOCKER_CONFIG")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".docker")));
        let values = path
            .map(|directory| directory.join("config.json"))
            .filter(|path| path.metadata().is_ok_and(|meta| meta.is_file()))
            .and_then(|path| std::fs::File::open(path).ok())
            .and_then(|file| {
                let mut bytes = Vec::new();
                file.take(CONFIG_LIMIT + 1).read_to_end(&mut bytes).ok()?;
                if bytes.len() as u64 > CONFIG_LIMIT {
                    return None;
                }
                serde_json::from_slice(&bytes).ok()
            })
            .unwrap_or_default();
        Self { values, host }
    }

    pub(crate) async fn registry_header(
        &self,
        image: &str,
    ) -> Result<Option<HeaderValue>, DockerError> {
        let registry = image_registry(image);
        let service = if registry == HUB { HUB_URL } else { &registry };
        let helper = registry_entry(&self.values["credHelpers"], &registry)
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .or_else(|| {
                self.values["credsStore"]
                    .as_str()
                    .filter(|name| !name.is_empty())
            });
        let auth = if let Some(helper) = helper {
            helper_auth(helper, service).await?
        } else {
            registry_entry(&self.values["auths"], &registry)
                .and_then(|entry| static_auth(entry, service))
        };
        auth.map(|auth| {
            let mut value = HeaderValue::from_str(&URL_SAFE.encode(auth.to_string()))
                .map_err(|_| bad_credentials("could not encode Docker registry credentials"))?;
            value.set_sensitive(true);
            Ok(value)
        })
        .transpose()
    }

    pub(crate) fn apply_proxy_defaults(&self, body: &mut Value) {
        let proxies = &self.values["proxies"];
        let Some(proxy) = proxies.get(&self.host).or_else(|| proxies.get("default")) else {
            return;
        };
        let Some(body) = body.as_object_mut() else {
            return;
        };
        let current = match body.get("Env") {
            Some(Value::Array(entries)) => entries.as_slice(),
            None | Some(Value::Null) => &[],
            _ => return,
        };
        let mut defaults = Vec::new();
        for (field, keys) in [
            ("httpProxy", ["http_proxy", "HTTP_PROXY"]),
            ("httpsProxy", ["https_proxy", "HTTPS_PROXY"]),
            ("ftpProxy", ["ftp_proxy", "FTP_PROXY"]),
            ("noProxy", ["no_proxy", "NO_PROXY"]),
        ] {
            let Some(value) = proxy[field].as_str().filter(|value| !value.is_empty()) else {
                continue;
            };
            for key in keys {
                if !current
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|entry| env_key(entry) == key)
                {
                    defaults.push(Value::String(format!("{key}={value}")));
                }
            }
        }
        if !defaults.is_empty() {
            defaults.extend_from_slice(current);
            body.insert("Env".into(), Value::Array(defaults));
        }
    }
}

fn env_key(entry: &str) -> &str {
    entry.split_once('=').map_or(entry, |(key, _)| key)
}

fn image_registry(image: &str) -> String {
    let Some((first, _)) = image.split_once('/') else {
        return HUB.to_owned();
    };
    if !(first.contains('.') || first.contains(':') || first.eq_ignore_ascii_case("localhost")) {
        return HUB.to_owned();
    }
    normalise_registry(first)
}

fn normalise_registry(value: &str) -> String {
    let token = value
        .strip_prefix("https://")
        .or_else(|| value.strip_prefix("http://"))
        .unwrap_or(value);
    let host = token
        .split('/')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if host == "index.docker.io" {
        HUB.to_owned()
    } else {
        host
    }
}

fn registry_entry<'a>(entries: &'a Value, registry: &str) -> Option<&'a Value> {
    entries.get(registry).or_else(|| {
        entries
            .as_object()?
            .iter()
            .find_map(|(name, value)| (normalise_registry(name) == registry).then_some(value))
    })
}

fn static_auth(entry: &Value, service: &str) -> Option<Value> {
    if let Some(token) = entry["identitytoken"]
        .as_str()
        .filter(|token| !token.is_empty())
    {
        return Some(json!({"identitytoken": token, "serveraddress": service}));
    }
    let auth = entry["auth"].as_str()?;
    let decoded = STANDARD
        .decode(auth)
        .or_else(|_| STANDARD_NO_PAD.decode(auth))
        .ok()?;
    let decoded = std::str::from_utf8(&decoded).ok()?;
    let (username, password) = decoded.split_once(':')?;
    Some(json!({"username": username, "password": password, "serveraddress": service}))
}

fn bad_credentials(message: &'static str) -> DockerError {
    DockerError::new(ErrorKind::Unauthorized, message)
}

async fn helper_auth(helper: &str, service: &str) -> Result<Option<Value>, DockerError> {
    if !helper
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(bad_credentials("invalid Docker credential helper name"));
    }
    let read = async {
        let mut child = Command::new(format!("docker-credential-{helper}"))
            .arg("get")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| bad_credentials("could not start Docker credential helper"))?;
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| bad_credentials("Docker helper stdin unavailable"))?;
        stdin
            .write_all(service.as_bytes())
            .await
            .map_err(|_| bad_credentials("could not query Docker credential helper"))?;
        drop(stdin);
        let mut bytes = Vec::new();
        child
            .stdout
            .take()
            .ok_or_else(|| bad_credentials("Docker helper stdout unavailable"))?
            .take(HELPER_LIMIT + 1)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| bad_credentials("could not read Docker credential helper response"))?;
        if bytes.len() as u64 > HELPER_LIMIT {
            return Err(bad_credentials(
                "Docker credential helper response exceeded its size limit",
            ));
        }
        if !child
            .wait()
            .await
            .map_err(|_| bad_credentials("Docker credential helper failed"))?
            .success()
        {
            if std::str::from_utf8(&bytes)
                .is_ok_and(|text| text.trim() == "credentials not found in native keychain")
            {
                return Ok(None);
            }
            return Err(bad_credentials(
                "Docker credential helper rejected the request",
            ));
        }
        let reply: Value = serde_json::from_slice(&bytes)
            .map_err(|_| bad_credentials("invalid Docker credential helper response"))?;
        let username = reply["Username"]
            .as_str()
            .ok_or_else(|| bad_credentials("Docker credential helper omitted a username"))?;
        let secret = reply["Secret"]
            .as_str()
            .ok_or_else(|| bad_credentials("Docker credential helper omitted a secret"))?;
        if username == "<token>" {
            Ok(Some(
                json!({"identitytoken": secret, "serveraddress": service}),
            ))
        } else {
            Ok(Some(
                json!({"username": username, "password": secret, "serveraddress": service}),
            ))
        }
    };
    tokio::time::timeout(HELPER_TIMEOUT, read)
        .await
        .map_err(|_| DockerError::new(ErrorKind::Timeout, "Docker credential helper timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn registry_auth_is_scoped_and_secret_headers_are_marked_sensitive() {
        let values = json!({"auths": {
            "https://index.docker.io/v1/": {"identitytoken": "test-bearer"},
            "registry.invalid:5443": {"auth": STANDARD.encode("user:password:part-two")},
            "registry.invalid": {"auth": "not-base64"}
        }});
        let config = DockerClientConfig {
            values,
            host: String::new(),
        };
        let header = config
            .registry_header("registry.invalid:5443/project/app")
            .await
            .unwrap()
            .unwrap();
        assert!(header.is_sensitive());
        let wire: Value =
            serde_json::from_slice(&URL_SAFE.decode(header.as_bytes()).unwrap()).unwrap();
        assert_eq!(
            wire,
            json!({"username": "user", "password": "password:part-two", "serveraddress": "registry.invalid:5443"})
        );
        for image in [
            "team/app",
            "index.docker.io/team/app",
            "docker.io/library/app",
        ] {
            let token = config.registry_header(image).await.unwrap().unwrap();
            let wire: Value =
                serde_json::from_slice(&URL_SAFE.decode(token.as_bytes()).unwrap()).unwrap();
            assert_eq!(
                wire,
                json!({"identitytoken": "test-bearer", "serveraddress": HUB_URL})
            );
        }
        for image in [
            "other.invalid/team/app",
            "registry.invalid/team/app",
            "localhost/team/app",
        ] {
            assert_eq!(config.registry_header(image).await.unwrap(), None);
        }
        let rendered = format!("{config:?} {header:?}");
        assert!(!rendered.contains("password") && !rendered.contains("test-bearer"));
    }

    #[tokio::test]
    async fn a_bad_helper_identifier_cannot_invoke_an_executable() {
        let config = DockerClientConfig {
            values: json!({"credHelpers": {"registry.invalid": "../other"}}),
            host: String::new(),
        };
        let error = config
            .registry_header("registry.invalid/team/app")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unauthorized);
        assert!(!error.to_string().contains("../other"));
        assert_eq!(
            config
                .registry_header("elsewhere.invalid/team/app")
                .await
                .unwrap(),
            None
        );
    }

    #[test]
    fn proxy_defaults_respect_the_exact_host_and_case_sensitive_keys() {
        let config = DockerClientConfig {
            values: json!({"proxies": {
                "default": {"httpProxy": "http://default.invalid"},
                "tcp://engine.invalid:2376": {"httpProxy": "http://host.invalid", "httpsProxy": "http://tls.invalid", "ftpProxy": "http://ftp.invalid", "noProxy": "internal.invalid"}
            }}),
            host: "tcp://engine.invalid:2376".into(),
        };
        let mut body = json!({"Env": ["HTTP_PROXY=http://explicit.invalid", "NO_PROXY", "KEEP=1"]});
        config.apply_proxy_defaults(&mut body);
        assert_eq!(
            body["Env"],
            json!([
                "http_proxy=http://host.invalid",
                "https_proxy=http://tls.invalid",
                "HTTPS_PROXY=http://tls.invalid",
                "ftp_proxy=http://ftp.invalid",
                "FTP_PROXY=http://ftp.invalid",
                "no_proxy=internal.invalid",
                "HTTP_PROXY=http://explicit.invalid",
                "NO_PROXY",
                "KEEP=1"
            ])
        );
        assert!(!format!("{config:?}").contains("host.invalid"));
        let defaults = DockerClientConfig {
            host: "unix:///engine.sock".into(),
            ..config
        };
        let mut body = json!({"Env": null});
        defaults.apply_proxy_defaults(&mut body);
        assert_eq!(
            body["Env"],
            json!([
                "http_proxy=http://default.invalid",
                "HTTP_PROXY=http://default.invalid"
            ])
        );
    }
}
