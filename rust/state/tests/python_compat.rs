use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use guerite_state::{
    MonitorState, RecoveryType, StatePaths, StateStore, UpgradeState, parse_recovery_info,
};
use serde_json::Value;

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "guerite-state-python-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("create test directory");
        Self(path)
    }

    fn state_file(&self) -> PathBuf {
        self.0.join("guerite.json")
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn manifest_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn python() -> PathBuf {
    let path = manifest_directory().join("../../.venv/bin/python");
    assert!(
        path.is_file(),
        "expected repository Python environment at {}",
        path.display()
    );
    path
}

fn oracle() -> PathBuf {
    manifest_directory().join("tests/python_oracle.py")
}

fn run_oracle(command: &str, state_file: &Path) -> Value {
    let output = Command::new(python())
        .arg(oracle())
        .arg(command)
        .arg(state_file)
        .output()
        .expect("run Python oracle");
    assert!(
        output.status.success(),
        "Python oracle failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    if command == "write" {
        return Value::Null;
    }
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "Python oracle returned invalid JSON ({error}): {}",
            String::from_utf8_lossy(&output.stdout)
        )
    })
}

fn recovery_oracle(name: &str) -> Value {
    let output = Command::new(python())
        .arg(oracle())
        .arg("recovery")
        .arg(name)
        .output()
        .expect("run Python recovery oracle");
    assert!(
        output.status.success(),
        "Python recovery oracle failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("valid oracle JSON")
}

fn parse_time(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .expect("valid timestamp")
        .with_timezone(&Utc)
}

#[test]
fn rust_loads_files_written_by_python_monitor() {
    let directory = TestDirectory::new();
    let state_file = directory.state_file();
    run_oracle("write", &state_file);

    let report = StateStore::new(StatePaths::from_primary(
        state_file.to_string_lossy().into_owned(),
    ))
    .load();

    assert!(report.issues.is_empty(), "load issues: {:?}", report.issues);
    assert_eq!(
        report.state.health_backoff["python-health"],
        parse_time("2030-04-05T06:07:08.123456+00:00")
    );
    assert_eq!(
        report.state.health_backoff["expired"],
        parse_time("2020-01-01T00:00:00+00:00")
    );
    assert_eq!(
        report.state.known_container_ids,
        ["known-id".to_owned(), "second-id".to_owned()]
            .into_iter()
            .collect()
    );
    assert!(report.state.known_initialized);
    let upgrade = &report.state.upgrades["upgrade-id"];
    assert_eq!(upgrade.status, "in-progress");
    assert_eq!(
        upgrade.started_at,
        Some(parse_time("2030-04-05T06:07:08.654321+00:00"))
    );
}

#[test]
fn recovery_parser_matches_python_greedy_and_long_integer_behavior() {
    let long_timestamp = "9".repeat(250);
    let long_count = "8".repeat(300);
    let cases = [
        "web-guerite-new-deadbeef".to_owned(),
        "web-guerite-new-deadbeef-1700000000-3".to_owned(),
        "web-guerite-new-deadbeef\n".to_owned(),
        "web-guerite-new-deadbeef-1700000000-3\n".to_owned(),
        "app-guerite-old-a-guerite-new-b".to_owned(),
        "app-guerite-old-a-guerite-invalid-b".to_owned(),
        format!("web-guerite-failed-deadbeef-{long_timestamp}-{long_count}"),
    ];

    for name in cases {
        let expected = recovery_oracle(&name);
        let actual = parse_recovery_info(&name);
        if expected.is_null() {
            assert!(actual.is_none(), "Rust unexpectedly parsed {name}");
            continue;
        }
        let actual = actual.expect("Rust must parse Python-recognized name");
        assert_eq!(actual.base_name, expected["base_name"]);
        assert_eq!(actual.suffix, expected["suffix"]);
        assert_eq!(actual.timestamp.as_deref(), expected["timestamp"].as_str());
        assert_eq!(
            actual.fail_count.as_deref(),
            expected["fail_count"].as_str()
        );
        let expected_kind = match expected["recovery_type"].as_str() {
            Some("old") => RecoveryType::Old,
            Some("new") => RecoveryType::New,
            Some("failed") => RecoveryType::Failed,
            other => panic!("unexpected Python recovery type: {other:?}"),
        };
        assert_eq!(actual.recovery_type, expected_kind);
    }
}

#[test]
fn python_monitor_loads_files_written_by_rust() {
    let directory = TestDirectory::new();
    let state_file = directory.state_file();
    let store = StateStore::new(StatePaths::from_primary(
        state_file.to_string_lossy().into_owned(),
    ));
    let mut state = MonitorState {
        known_initialized: true,
        ..MonitorState::default()
    };
    state.health_backoff.insert(
        "rust-health".into(),
        parse_time("2031-05-06T07:08:09.987654+00:00"),
    );
    state.known_container_ids.insert("rust-id".into());
    state.known_container_names.insert("rust-container".into());
    state.upgrades.insert(
        "rust-upgrade".into(),
        UpgradeState {
            original_image_id: Some("sha256:rust-old".into()),
            target_image_id: Some("sha256:rust-new".into()),
            started_at: Some(parse_time("2031-05-06T07:08:09.456789+00:00")),
            status: "failed".into(),
            base_name: Some("rust-app".into()),
            replacement_id: Some("rust-replacement".into()),
            old_temp_name: Some("rust-app-guerite-old-rust-upg".into()),
            replacement_temp_name: Some("rust-app-guerite-new-rust-upg".into()),
        },
    );
    assert!(store.save_all(&state).is_ok());

    let loaded = run_oracle("read", &state_file);
    let rust_loaded = store.load().state;
    assert_eq!(
        rust_loaded.upgrades["rust-upgrade"]
            .replacement_id
            .as_deref(),
        Some("rust-replacement")
    );
    let raw: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&store.paths().upgrades).expect("read upgrade JSON"))
            .expect("parse upgrade JSON");
    assert_eq!(raw["rust-upgrade"]["replacement_id"], "rust-replacement");

    assert_eq!(
        loaded["health_backoff"]["rust-health"],
        "2031-05-06T07:08:09.987654+00:00"
    );
    assert_eq!(
        loaded["known_container_ids"],
        serde_json::json!(["rust-id"])
    );
    assert_eq!(
        loaded["known_container_names"],
        serde_json::json!(["rust-container"])
    );
    assert_eq!(loaded["known_initialized"], true);
    assert_eq!(loaded["upgrades"]["rust-upgrade"]["status"], "failed");
    assert_eq!(
        loaded["upgrades"]["rust-upgrade"]["started_at"],
        "2031-05-06T07:08:09.456789+00:00"
    );
    assert_eq!(loaded["upgrades"]["rust-upgrade"]["base_name"], "rust-app");
}
