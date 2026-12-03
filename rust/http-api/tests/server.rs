use guerite_http_api::{
    CoalescedUpdateSignal, HttpApi, HttpApiConfig, MetricsSnapshot, MetricsSource, MetricsStore,
};
use reqwest::{Client, Method, StatusCode};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

fn private_loopback_port() -> u16 {
    for _ in 0..20 {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("loopback bind");
        let port = listener.local_addr().expect("local address").port();
        drop(listener);
        if port > 30_000 && port != 2999 && port != 24_800 {
            return port;
        }
    }
    panic!("could not reserve a private loopback port")
}

fn client() -> Client {
    Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .expect("loopback HTTP client")
}

#[test]
fn completed_scan_metrics_accumulate_without_overflow() {
    let store = MetricsStore::new(MetricsSnapshot {
        scans_total: u64::MAX - 1,
        scans_skipped: 1,
        containers_scanned: 10,
        containers_updated: 2,
        containers_failed: 3,
    });
    store.record_scan(MetricsSnapshot {
        scans_total: 1,
        containers_scanned: 4,
        containers_updated: 1,
        containers_failed: 2,
        ..MetricsSnapshot::default()
    });
    store.record_scan(MetricsSnapshot {
        scans_total: 1,
        scans_skipped: 1,
        ..MetricsSnapshot::default()
    });
    assert_eq!(
        store.snapshot(),
        MetricsSnapshot {
            scans_total: u64::MAX,
            scans_skipped: 2,
            containers_scanned: 14,
            containers_updated: 3,
            containers_failed: 5,
        }
    );
}

#[tokio::test]
async fn disabled_api_does_not_bind_its_configured_address() {
    let port = private_loopback_port();
    let occupied = TcpListener::bind(("127.0.0.1", port)).expect("occupy configured address");
    let api = HttpApi::new(
        HttpApiConfig {
            enabled: false,
            host: "127.0.0.1".to_owned(),
            port,
            metrics_enabled: true,
            bearer_token: Some("secret".to_owned()),
        },
        Arc::new(CoalescedUpdateSignal::new()),
        Arc::new(MetricsSnapshot::default()),
    );

    assert!(
        api.start()
            .await
            .expect("disabled start succeeds")
            .is_none()
    );
    assert_eq!(occupied.local_addr().expect("local address").port(), port);
}

#[tokio::test]
async fn loopback_server_exposes_real_metrics_and_actual_coalesced_triggers() {
    let port = private_loopback_port();
    let signal = Arc::new(CoalescedUpdateSignal::new());
    let metrics = Arc::new(MetricsStore::new(MetricsSnapshot {
        scans_total: 1,
        scans_skipped: 2,
        containers_scanned: 3,
        containers_updated: 4,
        containers_failed: 5,
    }));
    let api = HttpApi::new(
        HttpApiConfig {
            enabled: true,
            host: "127.0.0.1".to_owned(),
            port,
            bearer_token: Some("public-test-token".to_owned()),
            metrics_enabled: true,
        },
        signal.clone(),
        metrics.clone(),
    );
    let server = api.start().await.expect("start").expect("enabled server");
    assert_eq!(server.local_addr().port(), port);
    let base = format!("http://{}", server.local_addr());
    let client = client();

    let unauthorized = client
        .post(format!("{base}/v1/update"))
        .send()
        .await
        .expect("unauthorized response");
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    assert!(!signal.is_pending());

    for _ in 0..3 {
        let accepted = client
            .post(format!("{base}/v1/update?source=test"))
            .bearer_auth("public-test-token")
            .send()
            .await
            .expect("accepted response");
        assert_eq!(accepted.status(), StatusCode::ACCEPTED);
        assert_eq!(accepted.text().await.expect("response text"), "scheduled");
    }
    assert!(signal.is_pending());
    assert!(signal.take_pending());
    assert!(!signal.take_pending());

    metrics.set(MetricsSnapshot {
        scans_total: 101,
        scans_skipped: 2,
        containers_scanned: 103,
        containers_updated: 104,
        containers_failed: 5,
    });
    let response = client
        .get(format!("{base}/v1/metrics?view=text"))
        .bearer_auth("public-test-token")
        .send()
        .await
        .expect("metrics response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; charset=utf-8"
    );
    assert_eq!(
        response.text().await.expect("metrics text"),
        "guerite_scans_total 101\nguerite_scans_skipped 2\nguerite_containers_scanned 103\nguerite_containers_updated 104\nguerite_containers_failed 5\n"
    );

    server.shutdown().await.expect("graceful shutdown");
    assert!(
        client
            .get(format!("{base}/v1/metrics"))
            .send()
            .await
            .is_err()
    );
}

#[tokio::test]
async fn shutdown_aborts_a_stalled_partial_request_at_its_deadline() {
    let port = private_loopback_port();
    let api = HttpApi::new(
        HttpApiConfig {
            enabled: true,
            host: "127.0.0.1".to_owned(),
            port,
            bearer_token: None,
            metrics_enabled: true,
        },
        Arc::new(CoalescedUpdateSignal::new()),
        Arc::new(MetricsSnapshot::default()),
    );
    let server = api.start().await.expect("start").expect("enabled server");
    let mut stalled = TcpStream::connect(server.local_addr()).expect("partial connection");
    stalled
        .write_all(b"POST /v1/update HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer")
        .expect("write partial headers");
    tokio::time::sleep(Duration::from_millis(20)).await;

    let started = std::time::Instant::now();
    server
        .shutdown_with_timeout(Duration::from_millis(50))
        .await
        .expect("bounded shutdown");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "shutdown did not honor its deadline"
    );

    stalled
        .set_read_timeout(Some(Duration::from_secs(1)))
        .expect("read timeout");
    let mut byte = [0];
    let closed = match stalled.read(&mut byte) {
        Ok(0) => true,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::NotConnected
            ) =>
        {
            true
        }
        Ok(_) | Err(_) => false,
    };
    assert!(closed, "stalled connection remained open after abort");
}

#[tokio::test]
async fn head_and_method_errors_cross_the_network_without_bodies() {
    let port = private_loopback_port();
    let api = HttpApi::new(
        HttpApiConfig {
            enabled: true,
            host: "127.0.0.1".to_owned(),
            port,
            bearer_token: None,
            metrics_enabled: true,
        },
        Arc::new(CoalescedUpdateSignal::new()),
        Arc::new(MetricsSnapshot::default()),
    );
    let server = api.start().await.expect("start").expect("enabled server");
    let base = format!("http://{}", server.local_addr());
    let client = client();

    let head = client
        .head(format!("{base}/v1/metrics"))
        .send()
        .await
        .expect("HEAD response");
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers()["content-length"], "132");
    assert!(head.bytes().await.expect("empty HEAD body").is_empty());

    let wrong = client
        .request(Method::HEAD, format!("{base}/v1/update"))
        .send()
        .await
        .expect("HEAD method error");
    assert_eq!(wrong.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(wrong.headers()["allow"], "POST");
    assert_eq!(wrong.headers()["content-length"], "23");
    assert!(wrong.bytes().await.expect("empty HEAD body").is_empty());

    server.shutdown().await.expect("graceful shutdown");
}
