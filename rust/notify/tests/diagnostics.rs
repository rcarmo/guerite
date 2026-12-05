use std::sync::Mutex;

use guerite_notify::{DeliveryOutcome, NotificationSettings, Notifier, SafeFailure};
use log::{Level, LevelFilter, Log, Metadata, Record};

struct Warnings(Mutex<Vec<String>>);

impl Log for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() == Level::Warn
    }

    fn log(&self, record: &Record<'_>) {
        if self.enabled(record.metadata()) {
            self.0.lock().unwrap().push(record.args().to_string());
        }
    }

    fn flush(&self) {}
}

static WARNINGS: Warnings = Warnings(Mutex::new(Vec::new()));

#[test]
fn invalid_endpoints_emit_redacted_warnings_for_both_sinks() {
    // This integration binary owns its logger. Invalid schemes fail before I/O.
    log::set_logger(&WARNINGS).unwrap();
    log::set_max_level(LevelFilter::Warn);
    let settings = NotificationSettings::default()
        .with_pushover_credentials(Some("private-token"), Some("private-user"))
        .with_pushover_api("ftp://private-pushover.invalid")
        .with_webhook_url(Some("ftp://private-webhook.invalid"));
    let report = Notifier::new(settings).deliver("private-title", "private-message");

    assert_eq!(
        report.pushover,
        DeliveryOutcome::Failed(SafeFailure::InvalidEndpoint)
    );
    assert_eq!(
        report.webhook,
        DeliveryOutcome::Failed(SafeFailure::InvalidEndpoint)
    );
    assert_eq!(
        WARNINGS.0.lock().unwrap().as_slice(),
        [
            "Failed to send Pushover notification: invalid endpoint",
            "Failed to send webhook notification: invalid endpoint",
        ],
    );
}
