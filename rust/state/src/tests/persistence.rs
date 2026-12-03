use std::cell::Cell;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::TimeZone;

use super::*;

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "guerite-state-unit-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("create temp directory");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct FailingFiles {
    writes: Cell<usize>,
}

#[derive(Clone, Default)]
struct RecordingFiles {
    reads: Rc<Cell<usize>>,
    writes: Rc<Cell<usize>>,
}

impl FileOperations for RecordingFiles {
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let _ = path;
        self.reads.set(self.reads.get() + 1);
        Err(io::Error::new(io::ErrorKind::NotFound, "missing"))
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let _ = (path, data);
        self.writes.set(self.writes.get() + 1);
        Ok(())
    }
}

impl FileOperations for FailingFiles {
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let _ = path;
        Err(io::Error::new(io::ErrorKind::NotFound, "missing"))
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let _ = (path, data);
        self.writes.set(self.writes.get() + 1);
        Err(io::Error::new(io::ErrorKind::PermissionDenied, "blocked"))
    }
}

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2025, 1, 2, 3, 4, 5)
        .single()
        .expect("valid test time")
}

#[test]
fn derives_python_filenames_with_global_replace_semantics() {
    let paths = StatePaths::from_primary("/tmp/archive.json/state.json");
    assert_eq!(
        paths.known_containers,
        PathBuf::from("/tmp/archive_known.json/state_known.json")
    );
    assert_eq!(
        paths.upgrades,
        PathBuf::from("/tmp/archive_upgrade.json/state_upgrade.json")
    );
}

#[test]
fn missing_and_malformed_files_fall_back_without_losing_valid_entries() {
    let directory = TestDirectory::new();
    let base = directory.path().join("state.json");
    let paths = StatePaths::from_primary(base.to_string_lossy().into_owned());
    fs::write(
        &paths.health_backoff,
        br#"{"good":"2025-01-02T03:04:05+00:00","bad":"not-a-date"}"#,
    )
    .expect("write health");
    fs::write(&paths.known_containers, b"not json").expect("write known");

    let report = StateStore::new(paths).load();

    assert_eq!(report.state.health_backoff["good"], now());
    assert!(!report.state.health_backoff.contains_key("bad"));
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.kind == LoadIssueKind::IgnoredEntries)
    );
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.kind == LoadIssueKind::InvalidJson)
    );
    assert!(report.state.upgrades.is_empty());
}

#[test]
fn save_all_preserves_absent_empty_health_but_clears_existing_file() {
    let directory = TestDirectory::new();
    let base = directory.path().join("state.json");
    let store = StateStore::new(StatePaths::from_primary(
        base.to_string_lossy().into_owned(),
    ));
    let empty = MonitorState::default();

    assert!(store.save_all(&empty).is_ok());
    assert!(!base.exists());
    assert!(store.paths().known_containers.exists());
    assert!(store.paths().upgrades.exists());

    fs::write(&base, br#"{"old":"2025-01-02T03:04:05+00:00"}"#).expect("seed old health");
    assert!(store.save_all(&empty).is_ok());
    assert_eq!(fs::read(&base).expect("read cleared health"), b"{}");

    let mut with_health = MonitorState::default();
    with_health.health_backoff.insert("id".into(), now());
    assert!(store.save_all(&with_health).is_ok());
    assert!(base.exists());
}

#[test]
fn explicit_always_create_health_policy_remains_available() {
    let directory = TestDirectory::new();
    let base = directory.path().join("state.json");
    let store = StateStore::new(StatePaths::from_primary(
        base.to_string_lossy().into_owned(),
    ));

    assert!(
            store
                .save_all_with_health_policy(
                    &MonitorState::default(),
                    HealthFileCreation::AlwaysCreate,
                )
                .is_ok()
        );
    assert_eq!(fs::read(base).expect("read health"), b"{}");
}

#[test]
fn saves_python_schema_and_replaces_atomically() {
    let directory = TestDirectory::new();
    let base = directory.path().join("state.json");
    fs::write(&base, br#"{"old":true}"#).expect("seed old state");
    let store = StateStore::new(StatePaths::from_primary(
        base.to_string_lossy().into_owned(),
    ));
    let mut state = MonitorState::default();
    state.health_backoff.insert("id".into(), now());
    state.known_initialized = true;
    state.known_container_ids.insert("cid".into());
    state.known_container_names.insert("app".into());
    state.upgrades.insert(
        "cid".into(),
        UpgradeState {
            original_image_id: Some("sha256:old".into()),
            target_image_id: Some("sha256:new".into()),
            started_at: Some(now()),
            status: "in-progress".into(),
            base_name: Some("app".into()),
            ..UpgradeState::default()
        },
    );

    assert!(store.save_all(&state).is_ok());
    let health: Value =
        serde_json::from_slice(&fs::read(&base).expect("read health")).expect("parse health");
    assert_eq!(health["id"], "2025-01-02T03:04:05+00:00");
    let known: Value = serde_json::from_slice(
        &fs::read(store.paths().path(StateFile::KnownContainers)).expect("read known"),
    )
    .expect("parse known");
    assert_eq!(known["container_ids"], serde_json::json!(["cid"]));
    assert_eq!(known["container_names"], serde_json::json!(["app"]));
    let upgrade: Value = serde_json::from_slice(
        &fs::read(store.paths().path(StateFile::Upgrades)).expect("read upgrades"),
    )
    .expect("parse upgrade");
    assert_eq!(upgrade["cid"]["status"], "in-progress");
    assert_eq!(upgrade["cid"]["original_image_id"], "sha256:old");
    assert!(store.load().state.upgrades.contains_key("cid"));
    assert!(
        fs::read_dir(directory.path())
            .expect("read directory")
            .all(|entry| !entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .contains(".tmp"))
    );
}

#[test]
fn atomic_write_failure_leaves_destination_and_removes_temporary_file() {
    let directory = TestDirectory::new();
    let destination = directory.path().join("state.json");
    fs::create_dir(&destination).expect("create destination directory");

    let error = atomic_write_json(&destination, &serde_json::json!({"new": true}))
        .expect_err("rename onto a directory must fail");

    assert!(error.kind() != io::ErrorKind::InvalidInput);
    assert!(destination.is_dir());
    assert!(
        fs::read_dir(directory.path())
            .expect("read directory")
            .all(|entry| !entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .contains(".guerite.tmp-"))
    );
}

#[cfg(unix)]
#[test]
fn replacement_files_are_private_like_python_named_temporary_files() {
    use std::os::unix::fs::PermissionsExt;

    let directory = TestDirectory::new();
    let path = directory.path().join("state.json");
    atomic_write_json(&path, &serde_json::json!({"ok": true})).expect("atomic write");
    let mode = fs::metadata(path).expect("metadata").permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
}

#[test]
fn reports_malformed_known_upgrade_and_leap_second_entries() {
    let directory = TestDirectory::new();
    let base = directory.path().join("state.json");
    let paths = StatePaths::from_primary(base.to_string_lossy().into_owned());
    fs::write(
        &paths.health_backoff,
        br#"{"leap":"2016-12-31T23:59:60+00:00","valid":"2025-01-02T03:04:05Z"}"#,
    )
    .expect("write health");
    fs::write(
        &paths.known_containers,
        br#"{"container_ids":["good",3],"container_names":42}"#,
    )
    .expect("write known");
    fs::write(
        &paths.upgrades,
        br#"{
                "leap":{"status":"in-progress","started_at":"2016-12-31T23:59:60Z"},
                "valid":{"status":"failed","base_name":"app"},
                "bad-field":{"status":42}
            }"#,
    )
    .expect("write upgrades");

    let report = StateStore::new(paths).load();

    assert_eq!(report.state.health_backoff.len(), 1);
    assert_eq!(
        report
            .state
            .known_container_ids
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["good"]
    );
    assert_eq!(report.state.upgrades.len(), 1);
    assert!(report.state.upgrades.contains_key("valid"));
    for file in [
        StateFile::HealthBackoff,
        StateFile::KnownContainers,
        StateFile::Upgrades,
    ] {
        assert!(
            report
                .issues
                .iter()
                .any(|issue| { issue.file == file && issue.kind == LoadIssueKind::IgnoredEntries })
        );
    }
}

#[test]
fn alias_primary_fails_closed_before_any_load_or_save_io() {
    let files = RecordingFiles::default();
    let reads = Rc::clone(&files.reads);
    let writes = Rc::clone(&files.writes);
    let store = StateStore::with_file_operations(
        StatePaths::from_primary("/tmp/guerite-state-no-extension"),
        files,
    );

    let load = store.load();
    let save = store.save_all(&MonitorState::default());

    assert_eq!(load.state, MonitorState::default());
    assert!(
        load.issues
            .iter()
            .any(|issue| issue.kind == LoadIssueKind::AliasPaths)
    );
    assert_eq!(save.issues.len(), 1);
    assert_eq!(save.issues[0].kind, io::ErrorKind::InvalidInput);
    assert_eq!(reads.get(), 0);
    assert_eq!(writes.get(), 0);
}

#[cfg(unix)]
#[test]
fn existing_hard_link_aliases_are_rejected_before_replacement() {
    let directory = TestDirectory::new();
    let base = directory.path().join("state.json");
    let paths = StatePaths::from_primary(base.to_string_lossy().into_owned());
    fs::write(&paths.health_backoff, b"{}").expect("write primary");
    fs::hard_link(&paths.health_backoff, &paths.known_containers).expect("create hard-link alias");
    let store = StateStore::new(paths);

    let save = store.save_all(&MonitorState::default());

    assert!(!save.is_ok());
    assert!(save.issues[0].message.contains("alias"));
    assert_eq!(
        fs::read(store.paths().path(StateFile::HealthBackoff)).expect("read"),
        b"{}"
    );
}

#[test]
fn directory_artifact_is_typed_read_error_while_valid_siblings_load() {
    let directory = TestDirectory::new();
    let paths = StatePaths::from_primary(
        directory
            .path()
            .join("state.json")
            .to_string_lossy()
            .into_owned(),
    );
    fs::create_dir(&paths.health_backoff).expect("create directory artifact");
    fs::write(
        &paths.known_containers,
        br#"{"container_ids":["known-id"],"container_names":["app"]}"#,
    )
    .expect("write known sibling");
    fs::write(
        &paths.upgrades,
        br#"{"upgrade-id":{"status":"in-progress","base_name":"app"}}"#,
    )
    .expect("write upgrade sibling");

    let report = StateStore::new(paths.clone()).load();

    assert!(report.state.health_backoff.is_empty());
    assert!(report.state.known_container_ids.contains("known-id"));
    assert!(report.state.upgrades.contains_key("upgrade-id"));
    let issue = report
        .issues
        .iter()
        .find(|issue| issue.file == StateFile::HealthBackoff)
        .expect("health read issue");
    assert_eq!(issue.kind, LoadIssueKind::Read);
    assert_eq!(issue.path, paths.health_backoff);
    assert!(
        issue.detail.contains("directory"),
        "unexpected read detail: {}",
        issue.detail
    );
}

#[test]
fn top_level_arrays_are_invalid_shapes_without_hiding_valid_siblings() {
    for invalid_file in [
        StateFile::HealthBackoff,
        StateFile::KnownContainers,
        StateFile::Upgrades,
    ] {
        let directory = TestDirectory::new();
        let paths = StatePaths::from_primary(
            directory
                .path()
                .join("state.json")
                .to_string_lossy()
                .into_owned(),
        );
        fs::write(
            &paths.health_backoff,
            br#"{"healthy":"2025-01-02T03:04:05+00:00"}"#,
        )
        .expect("write health");
        fs::write(
            &paths.known_containers,
            br#"{"container_ids":["known-id"],"container_names":["app"]}"#,
        )
        .expect("write known");
        fs::write(
            &paths.upgrades,
            br#"{"upgrade-id":{"status":"in-progress","base_name":"app"}}"#,
        )
        .expect("write upgrades");
        fs::write(paths.path(invalid_file), b"[]").expect("write wrong top-level shape");

        let report = StateStore::new(paths.clone()).load();

        let issue = report
            .issues
            .iter()
            .find(|issue| issue.file == invalid_file)
            .unwrap_or_else(|| panic!("missing invalid-shape issue for {invalid_file}"));
        assert_eq!(issue.kind, LoadIssueKind::InvalidShape);
        assert_eq!(issue.path, paths.path(invalid_file));
        assert!(issue.detail.contains("expected a JSON object"));
        assert_eq!(
            report.state.health_backoff.contains_key("healthy"),
            invalid_file != StateFile::HealthBackoff
        );
        assert_eq!(
            report.state.known_container_ids.contains("known-id"),
            invalid_file != StateFile::KnownContainers
        );
        assert_eq!(
            report.state.upgrades.contains_key("upgrade-id"),
            invalid_file != StateFile::Upgrades
        );
    }
}

#[test]
fn upgrade_non_object_entries_are_counted_while_valid_entry_survives() {
    let directory = TestDirectory::new();
    let paths = StatePaths::from_primary(
        directory
            .path()
            .join("state.json")
            .to_string_lossy()
            .into_owned(),
    );
    fs::write(
        &paths.upgrades,
        br#"{
            "null-entry":null,
            "array-entry":[],
            "valid-entry":{"status":"failed","base_name":"app"}
        }"#,
    )
    .expect("write mixed upgrades");

    let report = StateStore::new(paths).load();

    assert_eq!(report.state.upgrades.len(), 1);
    assert_eq!(report.state.upgrades["valid-entry"].status, "failed");
    let issue = report
        .issues
        .iter()
        .find(|issue| {
            issue.file == StateFile::Upgrades && issue.kind == LoadIssueKind::IgnoredEntries
        })
        .expect("ignored-entry issue");
    assert_eq!(issue.detail, "ignored 2 malformed state entries");
}

#[test]
fn save_failures_are_reported_but_all_parts_are_attempted() {
    let files = FailingFiles::default();
    let store = StateStore::with_file_operations(
        StatePaths::from_primary("/tmp/guerite-state-failure.json"),
        files,
    );
    let report = store.save_all(&MonitorState::default());

    assert_eq!(report.issues.len(), 2);
    assert!(
        report
            .issues
            .iter()
            .all(|issue| issue.kind == io::ErrorKind::PermissionDenied)
    );
    assert!(
        report
            .issues
            .iter()
            .all(|issue| issue.file != StateFile::HealthBackoff)
    );
}
