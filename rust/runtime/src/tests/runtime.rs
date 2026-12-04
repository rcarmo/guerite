use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct RecordingSleeper(Mutex<Vec<Duration>>);

#[async_trait]
impl Sleeper for RecordingSleeper {
    async fn sleep(&self, duration: Duration) {
        self.0.lock().unwrap().push(duration);
    }
}

struct FailingConnector {
    attempts: AtomicUsize,
    failures: usize,
}

#[async_trait]
impl DockerConnector for FailingConnector {
    async fn connect(&self, options: ClientOptions) -> Result<Client, DockerError> {
        let _ = self.attempts.fetch_add(1, Ordering::SeqCst);
        let _ = options;
        assert!(self.failures > 0);
        Err(DockerError::configuration(
            guerite_docker::ConfigurationProblem::InvalidAddress,
        ))
    }
}

#[test]
fn retry_backoff_matches_python_cap() {
    fn delay(backoff: u64, attempt: u64) -> u64 {
        backoff
            .saturating_mul(2_u64.saturating_pow(attempt.min(31) as u32))
            .min(300)
    }
    assert_eq!(delay(5, 0), 5);
    assert_eq!(delay(5, 1), 10);
    assert_eq!(delay(200, 2), 300);
}

#[tokio::test]
async fn retry_policy_attempts_once_plus_retries() {
    let connector = FailingConnector {
        attempts: AtomicUsize::new(0),
        failures: 10,
    };
    let sleeper = RecordingSleeper::default();
    let settings = Settings {
        docker_connect_retries: 2,
        docker_connect_backoff_seconds: 3,
        docker_host: "tcp://127.0.0.1:9".into(),
        ..Settings::default()
    };
    let error = connect_with_retry(&settings, &connector, &sleeper)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        RuntimeError::DockerStartup { attempts: 3, .. }
    ));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(
        *sleeper.0.lock().unwrap(),
        vec![Duration::from_secs(3), Duration::from_secs(6)]
    );
}

#[tokio::test]
async fn trigger_precedence_is_http_then_docker() {
    let triggers = RuntimeTriggers::new();
    triggers.docker_sink().trigger();
    triggers.http_sink().trigger();
    let reason = triggers.reason(std::future::pending()).await;
    assert_eq!(reason, TriggerReason::HttpApi);
    assert!(!triggers.docker_sink().is_pending());
}

#[test]
fn docker_options_retain_tls_environment_but_authoritative_host() {
    let settings = Settings {
        docker_host: "https://docker.internal:2376".into(),
        ..Settings::default()
    };
    let options = docker_client_options_from_map(
        &settings,
        [
            ("DOCKER_HOST", "tcp://plaintext.example:2375"),
            ("DOCKER_CERT_PATH", "/fixture/docker-certs"),
            ("DOCKER_TLS_VERIFY", "1"),
        ],
    )
    .unwrap();
    assert_eq!(options.host, settings.docker_host);
    assert!(options.tls.is_some());
    assert_eq!(options.tls_verify, Some(true));
}

#[test]
fn configuration_check_rejects_invalid_http_port_without_io() {
    let settings = Settings {
        http_api_enabled: true,
        http_api_port: 70_000,
        ..Settings::default()
    };
    assert!(matches!(
        validate_configuration(&settings),
        Err(RuntimeError::HttpPort(70_000))
    ));
}

#[tokio::test]
async fn pre_cancelled_runtime_does_not_scan() {
    struct CountingScanner(Arc<AtomicUsize>);
    #[async_trait]
    impl Scanner for CountingScanner {
        async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ScanReport::default())
        }
    }
    let scans = Arc::new(AtomicUsize::new(0));
    let mut runtime = Runtime::new(Settings::default(), CountingScanner(scans.clone()))
        .await
        .unwrap();
    runtime.cancellation_token().cancel();
    runtime.run().await.unwrap();
    assert_eq!(scans.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn stuck_unjournaled_scanner_finishes_after_grace_without_being_dropped() {
    #[derive(Clone)]
    struct StuckScanner(Arc<AtomicBool>);
    #[async_trait]
    impl Scanner for StuckScanner {
        async fn scan(&self, request: ScanRequest) -> Result<ScanReport, RuntimeError> {
            request.cancellation.cancelled().await;
            tokio::time::sleep(Duration::from_millis(40)).await;
            self.0.store(true, Ordering::Release);
            Ok(ScanReport::default())
        }
    }
    let finished = Arc::new(AtomicBool::new(false));
    let mut runtime = Runtime::new(Settings::default(), StuckScanner(finished.clone()))
        .await
        .unwrap();
    runtime.shutdown_timeout = Duration::from_millis(10);
    let cancellation = runtime.cancellation_token();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(2)).await;
        cancellation.cancel();
    });
    runtime.run().await.unwrap();
    assert!(finished.load(Ordering::Acquire));
}

#[tokio::test]
async fn journaled_scanner_is_not_aborted_after_bounded_grace() {
    #[derive(Clone)]
    struct StuckScanner(Arc<AtomicBool>);
    #[async_trait]
    impl Scanner for StuckScanner {
        async fn scan(&self, request: ScanRequest) -> Result<ScanReport, RuntimeError> {
            request
                .mutation_journaled
                .store(true, std::sync::atomic::Ordering::Release);
            request.cancellation.cancelled().await;
            tokio::time::sleep(Duration::from_millis(40)).await;
            self.0.store(true, Ordering::Release);
            Ok(ScanReport::default())
        }
    }
    let finished = Arc::new(AtomicBool::new(false));
    let mut runtime = Runtime::new(Settings::default(), StuckScanner(finished.clone()))
        .await
        .unwrap();
    runtime.shutdown_timeout = Duration::from_millis(10);
    let cancellation = runtime.cancellation_token();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(2)).await;
        cancellation.cancel();
    });
    runtime.run().await.unwrap();
    assert!(finished.load(Ordering::Acquire));
}

#[tokio::test]
async fn cancellation_during_scan_is_observed_without_an_extra_scan() {
    struct SlowScanner(Arc<AtomicUsize>);
    #[async_trait]
    impl Scanner for SlowScanner {
        async fn scan(&self, request: ScanRequest) -> Result<ScanReport, RuntimeError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            if request.reason == TriggerReason::Startup {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok(ScanReport::default())
        }
    }
    let scans = Arc::new(AtomicUsize::new(0));
    let mut runtime = Runtime::new(Settings::default(), SlowScanner(scans.clone()))
        .await
        .unwrap();
    let cancellation = runtime.cancellation_token();
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        cancellation.cancel();
    });
    runtime.run().await.unwrap();
    canceller.await.unwrap();
    assert_eq!(scans.load(Ordering::SeqCst), 1);
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn run_once_performs_exactly_one_scan_even_with_pending_triggers() {
    struct CountingScanner(Arc<AtomicUsize>);
    #[async_trait]
    impl Scanner for CountingScanner {
        async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ScanReport::default())
        }
    }
    let scans = Arc::new(AtomicUsize::new(0));
    let mut runtime = Runtime::new(
        Settings {
            run_once: true,
            ..Settings::default()
        },
        CountingScanner(scans.clone()),
    )
    .await
    .unwrap();
    runtime.triggers().http_sink().trigger();
    runtime.run().await.unwrap();
    assert_eq!(scans.load(Ordering::SeqCst), 1);
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn runtime_shutdown_closes_stalled_http_using_the_server_deadline() {
    use std::io::{Read, Write};

    struct NoopScanner;
    #[async_trait]
    impl Scanner for NoopScanner {
        async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
            Ok(ScanReport::default())
        }
    }
    let mut runtime = Runtime::new(
        Settings {
            http_api_enabled: true,
            http_api_host: "127.0.0.1".into(),
            http_api_port: 0,
            ..Settings::default()
        },
        NoopScanner,
    )
    .await
    .expect("private HTTP runtime");
    runtime.shutdown_timeout = Duration::from_millis(50);
    let mut peer =
        std::net::TcpStream::connect(runtime.http_local_addr().unwrap()).expect("loopback peer");
    peer.write_all(b"POST /v1/update HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer")
        .expect("partial headers");
    tokio::time::sleep(Duration::from_millis(25)).await;
    tokio::time::timeout(Duration::from_secs(2), runtime.shutdown())
        .await
        .expect("runtime shutdown is bounded")
        .expect("forced socket close is successful shutdown");
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    let closed = match peer.read(&mut [0]) {
        Ok(0) => true,
        Err(error) => matches!(
            error.kind(),
            std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::NotConnected
        ),
        Ok(_) => false,
    };
    assert!(closed, "stalled HTTP peer remains connected");
    assert_eq!(runtime.http_local_addr(), None);
}

#[tokio::test]
async fn shutdown_attempts_state_flush_but_is_bounded() {
    struct NoopScanner;
    #[async_trait]
    impl Scanner for NoopScanner {
        async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
            Ok(ScanReport::default())
        }
    }
    struct SlowState;
    #[async_trait]
    impl RuntimeState for SlowState {
        async fn persist_shutdown(&self) -> Result<(), RuntimeError> {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(())
        }
    }
    let mut runtime = Runtime::from_parts(
        Settings::default(),
        Arc::new(NoopScanner),
        Some(Arc::new(SlowState)),
        None,
        None,
    )
    .await
    .unwrap();
    runtime.shutdown_timeout = Duration::from_millis(5);
    let error = runtime.shutdown().await.unwrap_err();
    assert!(matches!(error, RuntimeError::ShutdownTimeout { .. }));
}

#[tokio::test]
async fn scheduler_fallback_fails_closed_on_scanner_error() {
    struct BrokenScanner;
    #[async_trait]
    impl Scanner for BrokenScanner {
        async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
            Err(RuntimeError::ScannerUnavailable("not integrated".into()))
        }
    }
    let mut runtime = Runtime::new(Settings::default(), BrokenScanner)
        .await
        .unwrap();
    let error = runtime.run().await.unwrap_err();
    assert!(matches!(error, RuntimeError::ScannerUnavailable(_)));
    runtime.shutdown().await.unwrap();
}
