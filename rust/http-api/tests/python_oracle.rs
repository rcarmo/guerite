use guerite_http_api::{CoalescedUpdateSignal, HttpApi, HttpApiConfig, MetricsSnapshot};
use reqwest::header::{ALLOW, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderValue};
use reqwest::{Client, Method};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

const ORACLE_METRICS: MetricsSnapshot = MetricsSnapshot {
    scans_total: 1,
    scans_skipped: 2,
    containers_scanned: 3,
    containers_updated: 4,
    containers_failed: 5,
};

#[derive(Clone, Debug, Eq, PartialEq)]
struct Observed {
    status: u16,
    content_type: Option<String>,
    content_length: Option<String>,
    allow: Option<String>,
    body: String,
}

struct PythonFixture {
    child: Child,
    port_file: PathBuf,
    trigger_file: PathBuf,
}

impl PythonFixture {
    fn was_triggered(&self) -> bool {
        self.trigger_file.is_file()
    }
}

impl Drop for PythonFixture {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.port_file);
        let _ = std::fs::remove_file(&self.trigger_file);
    }
}

fn private_loopback_port() -> u16 {
    for _ in 0..50 {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("loopback bind");
        let port = listener.local_addr().expect("local address").port();
        drop(listener);
        if port > 30_000 && port != 2999 && port != 24_800 {
            return port;
        }
    }
    panic!("could not reserve a private loopback port")
}

fn python_executable() -> PathBuf {
    if let Some(path) = std::env::var_os("GUERITE_PYTHON") {
        return PathBuf::from(path);
    }
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("crate is under rust/");
    repository.join(".venv/bin/python")
}

fn start_python(port: u16, token: Option<&str>, metrics_enabled: bool) -> PythonFixture {
    let python = python_executable();
    assert!(
        python.is_file(),
        "Python oracle not found: {}",
        python.display()
    );
    let port_file = std::env::temp_dir().join(format!(
        "guerite-http-api-oracle-{}-{port}",
        std::process::id()
    ));
    let trigger_file = std::env::temp_dir().join(format!(
        "guerite-http-api-trigger-{}-{port}",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&port_file);
    let _ = std::fs::remove_file(&trigger_file);

    let mut command = Command::new(python);
    command
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/python_oracle.py"))
        .arg("--host")
        .arg("127.0.0.1")
        .arg("--port")
        .arg(port.to_string())
        .arg("--port-file")
        .arg(&port_file)
        .arg("--trigger-file")
        .arg(&trigger_file)
        .arg("--metrics")
        .arg(if metrics_enabled { "yes" } else { "no" })
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if let Some(token) = token {
        command.arg("--token").arg(token);
    }
    let mut child = command.spawn().expect("start Python oracle");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if port_file.is_file() {
            break;
        }
        if let Some(status) = child.try_wait().expect("Python process status") {
            panic!("Python oracle exited before bind: {status}");
        }
        assert!(
            Instant::now() < deadline,
            "Python oracle did not bind in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    PythonFixture {
        child,
        port_file,
        trigger_file,
    }
}

fn header(headers: &HeaderMap, name: axum::http::header::HeaderName) -> Option<String> {
    headers
        .get(name)
        .map(|value| value.to_str().expect("ASCII header").to_owned())
}

async fn observe(
    client: &Client,
    base: &str,
    method: Method,
    path: &str,
    authorization: Option<&HeaderValue>,
) -> Observed {
    let mut request = client.request(method, format!("{base}{path}"));
    if let Some(authorization) = authorization {
        request = request.header(AUTHORIZATION, authorization.clone());
    }
    let response = request.send().await.expect("HTTP response");
    let status = response.status().as_u16();
    let content_type = header(response.headers(), CONTENT_TYPE);
    let content_length = header(response.headers(), CONTENT_LENGTH);
    let allow = header(response.headers(), ALLOW);
    let body = response.text().await.expect("UTF-8 response body");
    Observed {
        status,
        content_type,
        content_length,
        allow,
        body,
    }
}

#[tokio::test]
async fn standalone_python_oracle_matches_native_http_surface() {
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("loopback client");
    let methods = [
        Method::GET,
        Method::HEAD,
        Method::POST,
        Method::PUT,
        Method::DELETE,
        Method::PATCH,
        Method::OPTIONS,
        Method::TRACE,
    ];
    let paths = [
        "/v1/update",
        "/v1/update?source=http",
        "/v1/%75pdate",
        "/v1/up%64ate",
        "/v1%2Fupdate",
        "/v1/update%C3%A9",
        "/v1/updateé",
        "/v1/metrics",
        "/v1/metrics?format=text",
        "/v1/update/",
        "/v1/metrics/",
        "/v1/not-found",
        "/",
    ];
    let configurations = [
        (None, true),
        (Some("public-test-token"), true),
        (Some("public-test-token"), false),
        (Some("tøkén-秘密"), true),
    ];

    for (token, metrics_enabled) in configurations {
        let mut authorizations = vec![
            None,
            Some(HeaderValue::from_static("Basic invalid")),
            Some(HeaderValue::from_static("bearer invalid")),
        ];
        if let Some(token) = token {
            authorizations.push(Some(
                HeaderValue::from_bytes(format!("Bearer {token}").as_bytes())
                    .expect("test bearer bytes are valid header field bytes"),
            ));
            authorizations.push(Some(
                HeaderValue::from_bytes(format!("Bearer {token} ").as_bytes())
                    .expect("test bearer bytes are valid header field bytes"),
            ));
        } else {
            authorizations.push(Some(HeaderValue::from_static("Bearer anything")));
        }
        let rust_port = private_loopback_port();
        let python_port = private_loopback_port();
        let api = HttpApi::new(
            HttpApiConfig {
                enabled: true,
                host: "127.0.0.1".to_owned(),
                port: rust_port,
                bearer_token: token.map(str::to_owned),
                metrics_enabled,
            },
            Arc::new(CoalescedUpdateSignal::new()),
            Arc::new(ORACLE_METRICS),
        );
        let server = api.start().await.expect("Rust start").expect("enabled");
        let rust_base = format!("http://{}", server.local_addr());
        let python = start_python(python_port, token, metrics_enabled);
        let python_base = format!("http://127.0.0.1:{python_port}");

        for method in &methods {
            for path in paths {
                for authorization in &authorizations {
                    let rust = observe(
                        &client,
                        &rust_base,
                        method.clone(),
                        path,
                        authorization.as_ref(),
                    )
                    .await;
                    let oracle = observe(
                        &client,
                        &python_base,
                        method.clone(),
                        path,
                        authorization.as_ref(),
                    )
                    .await;
                    assert_eq!(
                        rust, oracle,
                        "configuration token={token:?} metrics={metrics_enabled}; {method} {path}; authorization={authorization:?}"
                    );
                }
            }
        }

        assert!(
            python.was_triggered(),
            "real HttpServer observed an update trigger"
        );
        server.shutdown().await.expect("Rust shutdown");
        drop(python);
    }
}
