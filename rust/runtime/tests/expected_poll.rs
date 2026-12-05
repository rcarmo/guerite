use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use guerite_http_api::UpdateSink;
use guerite_native::Settings;
use guerite_runtime::{Runtime, RuntimeError, ScanReport, ScanRequest, Scanner, TriggerReason};
use tokio::sync::Notify;

#[derive(Clone)]
struct ExpectedPollScanner {
    scans: Arc<AtomicUsize>,
    http_scans: Arc<AtomicUsize>,
    ticks: Arc<AtomicUsize>,
    scan_started: Arc<Notify>,
    tick_started: Arc<Notify>,
    interval: Duration,
    block_ticks_from: Option<usize>,
    finished_ticks: Arc<AtomicUsize>,
    finished_tick_changed: Arc<Notify>,
}

#[async_trait::async_trait]
impl Scanner for ExpectedPollScanner {
    async fn scan(&self, request: ScanRequest) -> Result<ScanReport, RuntimeError> {
        match request.reason {
            TriggerReason::Startup => {}
            TriggerReason::HttpApi => {
                self.http_scans.fetch_add(1, Ordering::SeqCst);
            }
            reason => panic!("unexpected normal scan reason: {reason:?}"),
        }
        self.scans.fetch_add(1, Ordering::SeqCst);
        self.scan_started.notify_waiters();
        Ok(ScanReport::default())
    }

    fn expected_poll_interval(&self) -> Option<Duration> {
        Some(self.interval)
    }

    async fn expected_tick(&self, request: ScanRequest) -> Result<(), RuntimeError> {
        assert_eq!(request.reason, TriggerReason::Schedule);
        let ordinal = self.ticks.fetch_add(1, Ordering::SeqCst) + 1;
        self.tick_started.notify_waiters();
        if self
            .block_ticks_from
            .is_some_and(|first_blocked| ordinal >= first_blocked)
        {
            request.cancellation.cancelled().await;
            self.finished_ticks.fetch_add(1, Ordering::SeqCst);
            self.finished_tick_changed.notify_waiters();
        }
        Ok(())
    }
}

#[tokio::test]
async fn default_expected_tick_does_not_scan_or_mark_a_mutation() {
    struct DefaultTickScanner;

    #[async_trait::async_trait]
    impl Scanner for DefaultTickScanner {
        async fn scan(&self, _: ScanRequest) -> Result<ScanReport, RuntimeError> {
            panic!("a default expected tick must not initiate a scan");
        }
    }

    let mutation_journaled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let request = ScanRequest {
        reason: TriggerReason::Schedule,
        clock: guerite_schedule::Clock::new(0, "UTC"),
        cancellation: tokio_util::sync::CancellationToken::new(),
        mutation_journaled: Arc::clone(&mutation_journaled),
    };
    Scanner::expected_tick(&DefaultTickScanner, request)
        .await
        .expect("an unimplemented expected tick succeeds as a no-op");
    assert!(!mutation_journaled.load(Ordering::Acquire));
}

async fn wait_for_count(counter: &AtomicUsize, changed: &Notify, expected: usize) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let notified = changed.notified();
            if counter.load(Ordering::SeqCst) >= expected {
                return;
            }
            notified.await;
        }
    })
    .await
    .expect("private runtime notification should be bounded");
}

#[tokio::test]
async fn expected_ticks_preserve_http_wake_without_scanning_and_cancel_boundedly() {
    let scans = Arc::new(AtomicUsize::new(0));
    let http_scans = Arc::new(AtomicUsize::new(0));
    let ticks = Arc::new(AtomicUsize::new(0));
    let scan_started = Arc::new(Notify::new());
    let tick_started = Arc::new(Notify::new());
    let finished_ticks = Arc::new(AtomicUsize::new(0));
    let finished_tick_changed = Arc::new(Notify::new());
    let scanner = ExpectedPollScanner {
        scans: scans.clone(),
        http_scans,
        ticks: ticks.clone(),
        scan_started: scan_started.clone(),
        tick_started: tick_started.clone(),
        interval: Duration::from_millis(5),
        block_ticks_from: Some(2),
        finished_ticks: finished_ticks.clone(),
        finished_tick_changed: finished_tick_changed.clone(),
    };
    let mut runtime = Runtime::new(Settings::default(), scanner).await.unwrap();
    let triggers = runtime.triggers();
    let cancellation = runtime.cancellation_token();

    let runner = tokio::spawn(async move {
        let run_result = runtime.run().await;
        let shutdown_result = runtime.shutdown().await;
        (run_result, shutdown_result)
    });

    wait_for_count(&scans, &scan_started, 1).await;
    wait_for_count(&ticks, &tick_started, 2).await;

    assert_eq!(scans.load(Ordering::SeqCst), 1);
    triggers.http_sink().trigger();
    assert!(triggers.http_sink().is_pending());
    assert_eq!(scans.load(Ordering::SeqCst), 1);

    cancellation.cancel();

    let (run_result, shutdown_result) = tokio::time::timeout(Duration::from_secs(2), runner)
        .await
        .expect("runtime shutdown should be bounded")
        .expect("runtime task should not panic");
    run_result.unwrap();
    shutdown_result.unwrap();

    assert_eq!(scans.load(Ordering::SeqCst), 1);
    assert_eq!(finished_ticks.load(Ordering::SeqCst), 0);
    assert!(triggers.http_sink().is_pending());
}

#[tokio::test]
async fn cancellation_drops_a_pending_journaled_expected_tick_boundedly() {
    struct PendingTickScanner {
        entered: Arc<Notify>,
        journaled: Arc<AtomicUsize>,
        completed: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Scanner for PendingTickScanner {
        async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
            Ok(ScanReport::default())
        }

        fn expected_poll_interval(&self) -> Option<Duration> {
            Some(Duration::from_millis(10))
        }

        async fn expected_tick(&self, request: ScanRequest) -> Result<(), RuntimeError> {
            request.mutation_journaled.store(true, Ordering::Release);
            self.journaled.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_waiters();
            std::future::pending::<()>().await;
            self.completed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let entered = Arc::new(Notify::new());
    let journaled = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let scanner = PendingTickScanner {
        entered: entered.clone(),
        journaled: journaled.clone(),
        completed: completed.clone(),
    };
    let mut runtime = Runtime::new(Settings::default(), scanner).await.unwrap();
    let cancellation = runtime.cancellation_token();
    let runner = tokio::spawn(async move {
        let run_result = runtime.run().await;
        let shutdown_result = runtime.shutdown().await;
        (run_result, shutdown_result)
    });

    wait_for_count(&journaled, &entered, 1).await;
    assert_eq!(completed.load(Ordering::SeqCst), 0);
    cancellation.cancel();

    let (run_result, shutdown_result) = tokio::time::timeout(Duration::from_secs(1), runner)
        .await
        .expect("cancellation must drop a pending expected tick")
        .expect("runtime task should not panic");
    run_result.unwrap();
    shutdown_result.unwrap();
    assert_eq!(journaled.load(Ordering::SeqCst), 1);
    assert_eq!(completed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn ordinary_wakes_do_not_starve_the_expected_poll_deadline() {
    let scans = Arc::new(AtomicUsize::new(0));
    let http_scans = Arc::new(AtomicUsize::new(0));
    let ticks = Arc::new(AtomicUsize::new(0));
    let scan_started = Arc::new(Notify::new());
    let tick_started = Arc::new(Notify::new());
    let scanner = ExpectedPollScanner {
        scans: scans.clone(),
        http_scans: http_scans.clone(),
        ticks: ticks.clone(),
        scan_started: scan_started.clone(),
        tick_started: tick_started.clone(),
        interval: Duration::from_millis(50),
        block_ticks_from: None,
        finished_ticks: Arc::new(AtomicUsize::new(0)),
        finished_tick_changed: Arc::new(Notify::new()),
    };
    let mut runtime = Runtime::new(Settings::default(), scanner).await.unwrap();
    let triggers = runtime.triggers();
    let cancellation = runtime.cancellation_token();

    let runner = tokio::spawn(async move {
        let run_result = runtime.run().await;
        let shutdown_result = runtime.shutdown().await;
        (run_result, shutdown_result)
    });

    wait_for_count(&scans, &scan_started, 1).await;
    let wake_cancellation = cancellation.clone();
    let wake_triggers = triggers.clone();
    let wake_task = tokio::spawn(async move {
        loop {
            wake_triggers.http_sink().trigger();
            tokio::select! {
                () = wake_cancellation.cancelled() => break,
                () = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
        }
    });

    wait_for_count(&http_scans, &scan_started, 2).await;
    wait_for_count(&ticks, &tick_started, 1).await;
    assert!(!wake_task.is_finished(), "wake traffic must remain active");
    assert!(
        http_scans.load(Ordering::SeqCst) >= 2,
        "ordinary HTTP scans should have run while expected polling waited"
    );

    cancellation.cancel();
    tokio::time::timeout(Duration::from_secs(2), wake_task)
        .await
        .expect("wake producer cancellation should be bounded")
        .expect("wake producer should not panic");
    let (run_result, shutdown_result) = tokio::time::timeout(Duration::from_secs(2), runner)
        .await
        .expect("runtime cancellation should be bounded")
        .expect("runtime task should not panic");
    run_result.unwrap();
    shutdown_result.unwrap();
}
