use axum::body::{Body, to_bytes};
use axum::http::header::{ALLOW, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderValue, Method, Request, Response, StatusCode};
use guerite_http_api::{
    CallbackUpdateSink, CoalescedUpdateSignal, HttpApi, HttpApiConfig, MetricsSnapshot,
    MetricsStore, NoopUpdateSink, UpdateSink,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn app(metrics_enabled: bool, token: Option<&str>) -> HttpApi {
    HttpApi::new(
        HttpApiConfig {
            enabled: true,
            host: "127.0.0.1".to_owned(),
            port: 49152,
            bearer_token: token.map(str::to_owned),
            metrics_enabled,
        },
        Arc::new(NoopUpdateSink),
        Arc::new(MetricsSnapshot::default()),
    )
}

fn request(method: Method, uri: &str, authorization: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(authorization) = authorization {
        builder = builder.header(AUTHORIZATION, authorization);
    }
    builder.body(Body::empty()).expect("valid test request")
}

#[derive(Debug, Eq, PartialEq)]
struct Observed {
    status: StatusCode,
    content_type: String,
    content_length: Option<String>,
    allow: Option<String>,
    body: String,
}

async fn observe(response: Response<Body>) -> Observed {
    let status = response.status();
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .expect("text responses have content type")
        .to_str()
        .expect("ASCII content type")
        .to_owned();
    let content_length = response
        .headers()
        .get(CONTENT_LENGTH)
        .map(|value| value.to_str().expect("ASCII length").to_owned());
    let allow = response
        .headers()
        .get(ALLOW)
        .map(|value| value.to_str().expect("ASCII methods").to_owned());
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("test body is bounded");
    Observed {
        status,
        content_type,
        content_length,
        allow,
        body: String::from_utf8(body.to_vec()).expect("UTF-8 body"),
    }
}

#[tokio::test]
async fn bearer_tokens_are_compared_as_raw_utf8_bytes() {
    let secured = app(true, Some("tøkén-秘密"));
    let exact =
        HeaderValue::from_bytes("Bearer tøkén-秘密".as_bytes()).expect("opaque header bytes");
    let request = Request::builder()
        .method(Method::POST)
        .uri("/v1/update")
        .header(AUTHORIZATION, exact)
        .body(Body::empty())
        .expect("request");
    assert_eq!(
        observe(secured.route(request)).await.status,
        StatusCode::ACCEPTED
    );

    let invalid = HeaderValue::from_bytes(b"Bearer t\xFFk\xE9n").expect("opaque header bytes");
    let request = Request::builder()
        .method(Method::POST)
        .uri("/v1/update")
        .header(AUTHORIZATION, invalid)
        .body(Body::empty())
        .expect("request");
    assert_eq!(
        observe(secured.route(request)).await.status,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn duplicate_authorization_is_rejected_without_scheduling_an_update() {
    let configured = app(true, Some("public-test-token"));
    let updates = Arc::new(CoalescedUpdateSignal::new());
    let secured = HttpApi::new(
        configured.config().clone(),
        updates.clone(),
        Arc::new(MetricsStore::default()),
    );
    for (method, path) in [(Method::POST, "/v1/update"), (Method::GET, "/v1/metrics")] {
        for extra in ["Bearer another-test-token", "Bearer public-test-token"] {
            let mut request = request(method.clone(), path, Some("Bearer public-test-token"));
            request
                .headers_mut()
                .append(AUTHORIZATION, HeaderValue::from_static(extra));
            assert_eq!(
                observe(secured.route(request)).await.status,
                StatusCode::UNAUTHORIZED
            );
        }
    }
    assert!(!updates.take_pending());
    assert_eq!(
        observe(secured.route(request(
            Method::POST,
            "/v1/update",
            Some("Bearer public-test-token")
        )))
        .await
        .status,
        StatusCode::ACCEPTED
    );
    assert!(updates.take_pending());
}

#[test]
fn config_debug_redacts_bearer_tokens() {
    let config = HttpApiConfig {
        bearer_token: Some("deployment-secret-must-not-log".to_owned()),
        ..HttpApiConfig::default()
    };
    let debug = format!("{config:?}");
    assert!(debug.contains("[redacted]"));
    assert!(!debug.contains("deployment-secret-must-not-log"));
}

#[tokio::test]
async fn update_auth_and_queries_match_python_ordering() {
    let no_auth = app(true, None);
    let observed =
        observe(no_auth.route(request(Method::POST, "/v1/update?source=http", None))).await;
    assert_eq!(observed.status, StatusCode::ACCEPTED);
    assert_eq!(observed.body, "scheduled");

    let empty_token = app(true, Some(""));
    let observed = observe(empty_token.route(request(Method::POST, "/v1/update", None))).await;
    assert_eq!(observed.status, StatusCode::ACCEPTED);

    let secured = app(true, Some("public-test-token"));
    for invalid in [
        None,
        Some("Basic public-test-token"),
        Some("bearer public-test-token"),
        Some("Bearer public-test-token "),
    ] {
        let observed = observe(secured.route(request(Method::POST, "/v1/update", invalid))).await;
        assert_eq!(observed.status, StatusCode::UNAUTHORIZED, "{invalid:?}");
        assert_eq!(observed.body, "unauthorized");
    }

    let observed = observe(secured.route(request(
        Method::POST,
        "/v1/update",
        Some("Bearer public-test-token"),
    )))
    .await;
    assert_eq!(observed.status, StatusCode::ACCEPTED);
    assert_eq!(observed.body, "scheduled");
}

#[tokio::test]
async fn metrics_disabled_precedes_authentication() {
    let disabled = app(false, Some("secret"));

    let unauthenticated = observe(disabled.route(request(Method::GET, "/v1/metrics", None))).await;
    assert_eq!(unauthenticated.status, StatusCode::NOT_FOUND);
    assert_eq!(unauthenticated.body, "metrics disabled");

    let wrong_method = observe(disabled.route(request(Method::POST, "/v1/metrics", None))).await;
    assert_eq!(wrong_method.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(wrong_method.allow.as_deref(), Some("GET,HEAD"));
}

#[tokio::test]
async fn metrics_are_dynamic_and_keep_python_format() {
    let store = Arc::new(MetricsStore::new(MetricsSnapshot::default()));
    let api = HttpApi::new(
        HttpApiConfig {
            enabled: true,
            metrics_enabled: true,
            ..HttpApiConfig::default()
        },
        Arc::new(NoopUpdateSink),
        store.clone(),
    );
    let initial = observe(api.route(request(Method::GET, "/v1/metrics", None))).await;
    assert_eq!(initial.body, MetricsSnapshot::default().render());

    let values = MetricsSnapshot {
        scans_total: 11,
        scans_skipped: 12,
        containers_scanned: 13,
        containers_updated: 14,
        containers_failed: 15,
    };
    store.set(values);
    let changed = observe(api.route(request(Method::GET, "/v1/metrics?view=plain", None))).await;
    assert_eq!(changed.status, StatusCode::OK);
    assert_eq!(changed.content_type, "text/plain; charset=utf-8");
    assert_eq!(changed.body, values.render());
}

#[tokio::test]
async fn methods_paths_head_and_allow_are_exact() {
    let api = app(true, None);
    let standard_verbs = [
        Method::GET,
        Method::HEAD,
        Method::POST,
        Method::PUT,
        Method::DELETE,
        Method::PATCH,
        Method::OPTIONS,
        Method::TRACE,
        Method::CONNECT,
    ];

    for method in standard_verbs {
        let update = observe(api.route(request(method.clone(), "/v1/update", None))).await;
        if method == Method::POST {
            assert_eq!(update.status, StatusCode::ACCEPTED);
            assert_eq!(update.body, "scheduled");
        } else {
            assert_eq!(update.status, StatusCode::METHOD_NOT_ALLOWED);
            assert_eq!(update.body.is_empty(), method == Method::HEAD);
            assert_eq!(update.allow.as_deref(), Some("POST"));
        }

        let metrics = observe(api.route(request(method.clone(), "/v1/metrics", None))).await;
        if method == Method::GET {
            assert_eq!(metrics.status, StatusCode::OK);
        } else if method == Method::HEAD {
            assert_eq!(metrics.status, StatusCode::OK);
            assert!(metrics.body.is_empty());
            assert_eq!(
                metrics.content_length,
                Some(MetricsSnapshot::default().render().len().to_string())
            );
        } else {
            assert_eq!(metrics.status, StatusCode::METHOD_NOT_ALLOWED);
            assert_eq!(metrics.allow.as_deref(), Some("GET,HEAD"));
        }
    }

    for path in ["/", "/v1", "/v1/update/", "/v1/metrics/"] {
        let missing = observe(api.route(request(Method::HEAD, path, None))).await;
        assert_eq!(missing.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(missing.body, "");
        assert_eq!(missing.content_length.as_deref(), Some("14"));
    }
}

#[tokio::test]
async fn update_effect_coalesces_and_callback_adapter_observes_actual_requests() {
    let signal = Arc::new(CoalescedUpdateSignal::new());
    let api = HttpApi::new(
        HttpApiConfig {
            enabled: true,
            ..HttpApiConfig::default()
        },
        signal.clone(),
        Arc::new(MetricsSnapshot::default()),
    );

    for _ in 0..3 {
        assert_eq!(
            observe(api.route(request(Method::POST, "/v1/update", None)))
                .await
                .status,
            StatusCode::ACCEPTED
        );
    }
    assert!(signal.is_pending());
    assert!(signal.take_pending());
    assert!(!signal.take_pending());

    let calls = Arc::new(AtomicUsize::new(0));
    let callback_calls = calls.clone();
    let callback = CallbackUpdateSink::new(move || {
        callback_calls.fetch_add(1, Ordering::AcqRel);
    });
    let callback_api = HttpApi::new(
        HttpApiConfig {
            enabled: true,
            ..HttpApiConfig::default()
        },
        Arc::new(callback),
        Arc::new(MetricsSnapshot::default()),
    );
    assert_eq!(
        observe(callback_api.route(request(Method::POST, "/v1/update", None)))
            .await
            .status,
        StatusCode::ACCEPTED
    );
    assert_eq!(calls.load(Ordering::Acquire), 1);
}

#[tokio::test]
async fn waiting_on_a_coalesced_signal_consumes_one_pending_wake() {
    let signal = Arc::new(CoalescedUpdateSignal::new());
    let waiter_signal = signal.clone();
    let waiter = tokio::spawn(async move { waiter_signal.wait().await });
    signal.trigger();
    tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("trigger wakes waiter")
        .expect("waiter task succeeds");
    assert!(!signal.is_pending());
}
