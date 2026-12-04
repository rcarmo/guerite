use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use chrono::{DateTime, SecondsFormat, Timelike, Utc};
use serde::Serialize;
use serde_json::{Map, Value};
use tempfile::Builder;

use crate::state::{MonitorState, UpgradeState};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HealthFileCreation {
    /// Historical/debug behavior: always atomically create or replace the file.
    AlwaysCreate,
    /// Python parity for ordinary monitor cycles: skip an empty absent health
    /// file, but atomically replace an existing file with `{}` to clear stale data.
    PreserveAbsent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StateFile {
    HealthBackoff,
    KnownContainers,
    Upgrades,
}

impl fmt::Display for StateFile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::HealthBackoff => "health backoff",
            Self::KnownContainers => "known containers",
            Self::Upgrades => "upgrades",
        };
        formatter.write_str(name)
    }
}

/// The three on-disk paths derived by Python's `str.replace(".json", ...)` calls.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatePaths {
    pub health_backoff: PathBuf,
    pub known_containers: PathBuf,
    pub upgrades: PathBuf,
}

impl StatePaths {
    pub fn from_primary(primary: impl Into<String>) -> Self {
        let primary = primary.into();
        Self {
            health_backoff: PathBuf::from(&primary),
            known_containers: PathBuf::from(primary.replace(".json", "_known.json")),
            upgrades: PathBuf::from(primary.replace(".json", "_upgrade.json")),
        }
    }

    pub fn path(&self, file: StateFile) -> &Path {
        match file {
            StateFile::HealthBackoff => &self.health_backoff,
            StateFile::KnownContainers => &self.known_containers,
            StateFile::Upgrades => &self.upgrades,
        }
    }

    pub fn ordered(&self) -> [(StateFile, &Path); 3] {
        [
            (
                StateFile::HealthBackoff,
                self.path(StateFile::HealthBackoff),
            ),
            (
                StateFile::KnownContainers,
                self.path(StateFile::KnownContainers),
            ),
            (StateFile::Upgrades, self.path(StateFile::Upgrades)),
        ]
    }

    /// Cheap lexical validation available before opening any file.
    pub fn lexical_aliases(&self) -> Vec<(StateFile, StateFile)> {
        let files = self.ordered();
        files
            .iter()
            .enumerate()
            .flat_map(|(index, (left_file, left_path))| {
                files
                    .iter()
                    .skip(index + 1)
                    .filter_map(move |(right_file, right_path)| {
                        (lexically_normalize(left_path) == lexically_normalize(right_path))
                            .then_some((*left_file, *right_file))
                    })
            })
            .collect()
    }
}

fn lexically_normalize(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() && !normalized.has_root() {
                    normalized.push(component.as_os_str());
                }
            }
            Component::Normal(segment) => normalized.push(segment),
        }
    }
    normalized
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LoadIssueKind {
    Read,
    InvalidJson,
    InvalidShape,
    IgnoredEntries,
    AliasPaths,
}

/// Non-fatal evidence from loading one file. Missing files are normal and are
/// intentionally omitted, matching Python startup behavior.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LoadIssue {
    pub file: StateFile,
    pub path: PathBuf,
    pub kind: LoadIssueKind,
    pub detail: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LoadReport {
    pub state: MonitorState,
    pub issues: Vec<LoadIssue>,
}

impl LoadReport {
    pub fn has_issues(&self) -> bool {
        !self.issues.is_empty()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SaveIssue {
    pub file: StateFile,
    pub path: PathBuf,
    pub message: String,
    pub kind: io::ErrorKind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SaveReport {
    pub issues: Vec<SaveIssue>,
}

impl SaveReport {
    pub fn is_ok(&self) -> bool {
        self.issues.is_empty()
    }
}

/// Injectable file boundary. This keeps state policy independent of process I/O
/// and permits deterministic failure tests without touching deployment files.
pub trait FileOperations {
    fn read(&self, path: &Path) -> io::Result<Vec<u8>>;
    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()>;

    /// Detect a lexical or filesystem alias before one state schema overwrites
    /// another. The default keeps custom in-memory backends deterministic.
    fn same_file(&self, left: &Path, right: &Path) -> io::Result<bool> {
        Ok(lexically_normalize(left) == lexically_normalize(right))
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct OsFileOperations;

impl FileOperations for OsFileOperations {
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        fs::read(path)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        atomic_write_bytes(path, data)
    }

    fn same_file(&self, left: &Path, right: &Path) -> io::Result<bool> {
        if lexically_normalize(left) == lexically_normalize(right) {
            return Ok(true);
        }
        let left_metadata = match fs::metadata(left) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        let right_metadata = match fs::metadata(right) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(left_metadata.dev() == right_metadata.dev()
                && left_metadata.ino() == right_metadata.ino())
        }
        #[cfg(not(unix))]
        {
            Ok(fs::canonicalize(left)? == fs::canonicalize(right)?)
        }
    }
}

/// A repository for Python-compatible state files, without ambient path or
/// clock state. Every load is explicit and every policy timestamp remains in
/// `MonitorState`.
#[derive(Clone, Debug)]
pub struct StateStore<F = OsFileOperations> {
    paths: StatePaths,
    files: F,
}

impl StateStore<OsFileOperations> {
    pub fn new(paths: StatePaths) -> Self {
        Self::with_file_operations(paths, OsFileOperations)
    }
}

impl<F: FileOperations> StateStore<F> {
    pub fn with_file_operations(paths: StatePaths, files: F) -> Self {
        Self { paths, files }
    }

    pub fn paths(&self) -> &StatePaths {
        &self.paths
    }

    pub fn load(&self) -> LoadReport {
        let mut report = LoadReport {
            state: MonitorState::default(),
            issues: Vec::new(),
        };
        match self.find_alias() {
            Ok(Some((left, right))) => {
                report.issues.push(LoadIssue {
                    file: left,
                    path: self.paths.path(left).to_owned(),
                    kind: LoadIssueKind::AliasPaths,
                    detail: format!("{left} and {right} state paths alias the same file"),
                });
                return report;
            }
            Ok(None) => {}
            Err(error) => {
                report.issues.push(LoadIssue {
                    file: StateFile::HealthBackoff,
                    path: self.paths.path(StateFile::HealthBackoff).to_owned(),
                    kind: LoadIssueKind::AliasPaths,
                    detail: format!("could not verify distinct state paths: {error}"),
                });
                return report;
            }
        }
        self.load_health(&mut report);
        self.load_known(&mut report);
        self.load_upgrades(&mut report);
        report
    }

    fn read_value(&self, file: StateFile, issues: &mut Vec<LoadIssue>) -> Option<Value> {
        let path = self.paths.path(file);
        let bytes = match self.files.read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return None,
            Err(error) => {
                issues.push(LoadIssue {
                    file,
                    path: path.to_owned(),
                    kind: LoadIssueKind::Read,
                    detail: error.to_string(),
                });
                return None;
            }
        };
        match serde_json::from_slice(&bytes) {
            Ok(value) => Some(value),
            Err(error) => {
                issues.push(LoadIssue {
                    file,
                    path: path.to_owned(),
                    kind: LoadIssueKind::InvalidJson,
                    detail: error.to_string(),
                });
                None
            }
        }
    }

    fn load_health(&self, report: &mut LoadReport) {
        let Some(value) = self.read_value(StateFile::HealthBackoff, &mut report.issues) else {
            return;
        };
        let Some(object) = value.as_object() else {
            report.issues.push(shape_issue(
                StateFile::HealthBackoff,
                self.paths.path(StateFile::HealthBackoff),
                "expected a JSON object mapping container IDs to ISO datetimes",
            ));
            return;
        };

        let mut ignored = 0;
        for (container_id, value) in object {
            let parsed = value.as_str().and_then(parse_python_datetime);
            if let Some(parsed) = parsed {
                report
                    .state
                    .health_backoff
                    .insert(container_id.clone(), parsed);
            } else {
                ignored += 1;
            }
        }
        push_ignored(
            &mut report.issues,
            StateFile::HealthBackoff,
            self.paths.path(StateFile::HealthBackoff),
            ignored,
        );
    }

    fn load_known(&self, report: &mut LoadReport) {
        let Some(value) = self.read_value(StateFile::KnownContainers, &mut report.issues) else {
            return;
        };
        let Some(object) = value.as_object() else {
            report.issues.push(shape_issue(
                StateFile::KnownContainers,
                self.paths.path(StateFile::KnownContainers),
                "expected a JSON object with container_ids and container_names arrays",
            ));
            return;
        };

        let mut ignored = 0;
        match object.get("container_ids") {
            Some(Value::Array(values)) => {
                for value in values {
                    if let Some(value) = value.as_str() {
                        report.state.known_container_ids.insert(value.to_owned());
                    } else {
                        ignored += 1;
                    }
                }
            }
            None => {}
            Some(_) => ignored += 1,
        }
        match object.get("container_names") {
            Some(Value::Array(values)) => {
                for value in values {
                    if let Some(value) = value.as_str() {
                        report.state.known_container_names.insert(value.to_owned());
                    } else {
                        ignored += 1;
                    }
                }
            }
            None => {}
            Some(_) => ignored += 1,
        }
        if !report.state.known_container_ids.is_empty()
            || !report.state.known_container_names.is_empty()
        {
            report.state.known_initialized = true;
        }
        push_ignored(
            &mut report.issues,
            StateFile::KnownContainers,
            self.paths.path(StateFile::KnownContainers),
            ignored,
        );
    }

    fn load_upgrades(&self, report: &mut LoadReport) {
        let Some(value) = self.read_value(StateFile::Upgrades, &mut report.issues) else {
            return;
        };
        let Some(object) = value.as_object() else {
            report.issues.push(shape_issue(
                StateFile::Upgrades,
                self.paths.path(StateFile::Upgrades),
                "expected a JSON object mapping container IDs to upgrade objects",
            ));
            return;
        };

        let mut ignored = 0;
        for (container_id, value) in object {
            let Some(fields) = value.as_object() else {
                ignored += 1;
                continue;
            };
            let Some(state) = parse_upgrade_state(fields) else {
                ignored += 1;
                continue;
            };
            report.state.upgrades.insert(container_id.clone(), state);
        }
        push_ignored(
            &mut report.issues,
            StateFile::Upgrades,
            self.paths.path(StateFile::Upgrades),
            ignored,
        );
    }

    pub fn save_health(&self, state: &MonitorState) -> io::Result<()> {
        self.save_health_with_policy(state, HealthFileCreation::AlwaysCreate)
    }

    /// Save health state with explicit file-creation semantics.
    pub fn save_health_with_policy(
        &self,
        state: &MonitorState,
        creation: HealthFileCreation,
    ) -> io::Result<()> {
        if creation == HealthFileCreation::PreserveAbsent && state.health_backoff.is_empty() {
            match self.files.read(self.paths.path(StateFile::HealthBackoff)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
                Ok(_) => {}
            }
        }
        let serializable: BTreeMap<&str, String> = state
            .health_backoff
            .iter()
            .map(|(key, value)| (key.as_str(), format_python_datetime(*value)))
            .collect();
        self.save_json(StateFile::HealthBackoff, &serializable)
    }

    pub fn save_known_containers(&self, state: &MonitorState) -> io::Result<()> {
        let serializable = KnownFile {
            container_ids: &state.known_container_ids,
            container_names: &state.known_container_names,
        };
        self.save_json(StateFile::KnownContainers, &serializable)
    }

    pub fn save_upgrades(&self, state: &MonitorState) -> io::Result<()> {
        let serializable: BTreeMap<&str, UpgradeFile<'_>> = state
            .upgrades
            .iter()
            .map(|(container_id, state)| {
                (
                    container_id.as_str(),
                    UpgradeFile {
                        status: &state.status,
                        original_image_id: state
                            .original_image_id
                            .as_deref()
                            .filter(|value| !value.is_empty()),
                        target_image_id: state
                            .target_image_id
                            .as_deref()
                            .filter(|value| !value.is_empty()),
                        base_name: state.base_name.as_deref().filter(|value| !value.is_empty()),
                        started_at: state.started_at.map(format_python_datetime),
                        replacement_id: state
                            .replacement_id
                            .as_deref()
                            .filter(|value| !value.is_empty()),
                        old_temp_name: state
                            .old_temp_name
                            .as_deref()
                            .filter(|value| !value.is_empty()),
                        replacement_temp_name: state
                            .replacement_temp_name
                            .as_deref()
                            .filter(|value| !value.is_empty()),
                    },
                )
            })
            .collect();
        self.save_json(StateFile::Upgrades, &serializable)
    }

    /// Best-effort save all persisted slices in the same order as a completed
    /// Python monitor pass: health, upgrades, then known containers.
    pub fn save_all(&self, state: &MonitorState) -> SaveReport {
        self.save_all_with_health_policy(state, HealthFileCreation::PreserveAbsent)
    }

    /// Save the persisted monitor snapshot with configurable health-primary
    /// creation. Assembly shutdown and ordinary scan flush should use this
    /// reusable default policy through `save_all` while durable upgrade writes
    /// continue to call `save_upgrades` directly.
    pub fn save_all_with_health_policy(
        &self,
        state: &MonitorState,
        health_creation: HealthFileCreation,
    ) -> SaveReport {
        match self.find_alias() {
            Ok(Some((left, right))) => {
                return SaveReport {
                    issues: vec![SaveIssue {
                        file: left,
                        path: self.paths.path(left).to_owned(),
                        message: format!(
                            "refusing to save: {left} and {right} state paths alias the same file"
                        ),
                        kind: io::ErrorKind::InvalidInput,
                    }],
                };
            }
            Ok(None) => {}
            Err(error) => {
                return SaveReport {
                    issues: vec![SaveIssue {
                        file: StateFile::HealthBackoff,
                        path: self.paths.path(StateFile::HealthBackoff).to_owned(),
                        message: format!("refusing to save without distinct state paths: {error}"),
                        kind: error.kind(),
                    }],
                };
            }
        }

        let attempts = [
            (
                StateFile::HealthBackoff,
                self.save_health_with_policy(state, health_creation),
            ),
            (StateFile::Upgrades, self.save_upgrades(state)),
            (
                StateFile::KnownContainers,
                self.save_known_containers(state),
            ),
        ];
        SaveReport {
            issues: attempts
                .into_iter()
                .filter_map(|(file, result)| {
                    result.err().map(|error| SaveIssue {
                        file,
                        path: self.paths.path(file).to_owned(),
                        message: error.to_string(),
                        kind: error.kind(),
                    })
                })
                .collect(),
        }
    }

    fn save_json(&self, file: StateFile, value: &impl Serialize) -> io::Result<()> {
        let data = serde_json::to_vec(value)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        self.files.atomic_write(self.paths.path(file), &data)
    }

    fn find_alias(&self) -> io::Result<Option<(StateFile, StateFile)>> {
        if let Some(alias) = self.paths.lexical_aliases().into_iter().next() {
            return Ok(Some(alias));
        }
        let files = self.paths.ordered();
        for (index, (left_file, left_path)) in files.iter().enumerate() {
            for (right_file, right_path) in files.iter().skip(index + 1) {
                if self.files.same_file(left_path, right_path)? {
                    return Ok(Some((*left_file, *right_file)));
                }
            }
        }
        Ok(None)
    }
}

/// Serialize and atomically replace a JSON value at an explicit path.
///
/// The temporary file is created in the destination directory and receives
/// mode `0600` on Unix, matching `NamedTemporaryFile` replacement semantics.
pub fn atomic_write_json<T: Serialize>(path: impl AsRef<Path>, value: &T) -> io::Result<()> {
    let data = serde_json::to_vec(value)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    atomic_write_bytes(path.as_ref(), &data)
}

pub(super) fn atomic_write_bytes(path: &Path, data: &[u8]) -> io::Result<()> {
    let directory = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "state path has no filename"))?;
    let mut temporary = Builder::new()
        .prefix(&format!(".{}.guerite.tmp-", file_name.to_string_lossy()))
        .rand_bytes(12)
        .tempfile_in(directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        temporary
            .as_file_mut()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    temporary.write_all(data)?;
    temporary.as_file().sync_all()?;
    temporary.persist(path).map_err(|error| error.error)?;
    // `fsync` the directory only after the atomic rename. If this returns an
    // error, the replacement can already be visible; callers receive that
    // durability uncertainty rather than a false persistence guarantee.
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;
    Ok(())
}

fn parse_python_datetime(raw: &str) -> Option<DateTime<Utc>> {
    // Chrono accepts RFC 3339 leap seconds by representing them with a
    // nanosecond value >= 1e9; Python datetime.fromisoformat rejects them.
    let time = raw.split_once(['T', ' '])?.1;
    let clock = time.split(['+', '-']).next()?;
    let seconds = clock.split(':').nth(2)?;
    if seconds
        .trim_end_matches('Z')
        .split('.')
        .next()
        .is_some_and(|seconds| seconds == "60")
    {
        return None;
    }
    let parsed = DateTime::parse_from_rfc3339(raw).ok()?;
    let parsed = parsed.with_timezone(&Utc);
    let microsecond = parsed.timestamp_subsec_micros();
    let nanos = microsecond.saturating_mul(1000);
    Some(
        parsed
            .with_nanosecond(nanos)
            .expect("microsecond always valid"),
    )
}

fn format_python_datetime(value: DateTime<Utc>) -> String {
    let format = if value.timestamp_subsec_micros() == 0 {
        SecondsFormat::Secs
    } else {
        SecondsFormat::Micros
    };
    value.to_rfc3339_opts(format, false)
}

fn parse_upgrade_state(fields: &Map<String, Value>) -> Option<UpgradeState> {
    let status = match fields.get("status") {
        None => "unknown".to_owned(),
        Some(Value::String(status)) => status.clone(),
        _ => return None,
    };
    let original_image_id = optional_string(fields.get("original_image_id"))?;
    let target_image_id = optional_string(fields.get("target_image_id"))?;
    let base_name = optional_string(fields.get("base_name"))?;
    let replacement_id = optional_string(fields.get("replacement_id"))?;
    let old_temp_name = optional_string(fields.get("old_temp_name"))?;
    let replacement_temp_name = optional_string(fields.get("replacement_temp_name"))?;
    let started_at = match fields.get("started_at") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => None,
        Some(Value::String(value)) if value.is_empty() => None,
        Some(Value::Number(value)) if value.as_i64() == Some(0) => None,
        Some(Value::String(value)) => Some(parse_python_datetime(value)?),
        Some(_) => return None,
    };
    Some(UpgradeState {
        original_image_id,
        target_image_id,
        started_at,
        status,
        base_name,
        replacement_id,
        old_temp_name,
        replacement_temp_name,
    })
}

fn optional_string(value: Option<&Value>) -> Option<Option<String>> {
    match value {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(value)) => Some(Some(value.clone())),
        Some(_) => None,
    }
}

fn shape_issue(file: StateFile, path: &Path, detail: &str) -> LoadIssue {
    LoadIssue {
        file,
        path: path.to_owned(),
        kind: LoadIssueKind::InvalidShape,
        detail: detail.to_owned(),
    }
}

fn push_ignored(issues: &mut Vec<LoadIssue>, file: StateFile, path: &Path, count: usize) {
    if count != 0 {
        issues.push(LoadIssue {
            file,
            path: path.to_owned(),
            kind: LoadIssueKind::IgnoredEntries,
            detail: format!("ignored {count} malformed state entries"),
        });
    }
}

#[derive(Serialize)]
struct KnownFile<'a> {
    container_ids: &'a std::collections::BTreeSet<String>,
    container_names: &'a std::collections::BTreeSet<String>,
}

#[derive(Serialize)]
struct UpgradeFile<'a> {
    status: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    original_image_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_image_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replacement_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    old_temp_name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replacement_temp_name: Option<&'a str>,
}

#[cfg(test)]
#[path = "tests/persistence.rs"]
mod tests;
