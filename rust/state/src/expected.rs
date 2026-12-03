use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::persistence::atomic_write_json;

pub const EXPECTED_STATE_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ExpectedCondition {
    Healthy,
    Missing,
    Stopped,
    Unhealthy,
    Pending,
    Unknown,
    Maintenance,
    Ambiguous,
    ApiError,
}

impl ExpectedCondition {
    #[must_use]
    pub const fn is_outage(self) -> bool {
        matches!(
            self,
            Self::Missing | Self::Stopped | Self::Unhealthy | Self::Ambiguous
        )
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Missing => "missing",
            Self::Stopped => "stopped",
            Self::Unhealthy => "unhealthy",
            Self::Pending => "health check starting",
            Self::Unknown => "unknown",
            Self::Maintenance => "maintenance",
            Self::Ambiguous => "ambiguous",
            Self::ApiError => "Docker API error",
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedTargetState {
    #[serde(default)]
    pub condition: Option<ExpectedCondition>,
    #[serde(default)]
    pub outage_started_at: Option<i64>,
    #[serde(default)]
    pub alert_claimed: bool,
    #[serde(default)]
    pub recovery_claimed: bool,
    #[serde(default)]
    pub exhaustion_claimed: bool,
    #[serde(default)]
    pub container_id: Option<String>,
    #[serde(default)]
    pub attempt_count: u32,
    #[serde(default)]
    pub last_attempt_at: Option<i64>,
    #[serde(default)]
    pub next_attempt_at: Option<i64>,
    #[serde(default)]
    pub attempt_in_flight: Option<ExpectedStartAttempt>,
    #[serde(default)]
    pub label_notify: Option<bool>,
    #[serde(default)]
    pub label_restart: Option<bool>,
    #[serde(default)]
    pub notification_override: Option<bool>,
    #[serde(default)]
    pub restart_override: Option<bool>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedStartAttempt {
    pub container_id: String,
    pub started_at: i64,
    pub container_name: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedJournal {
    pub version: u32,
    #[serde(default)]
    pub targets: BTreeMap<String, ExpectedTargetState>,
    #[serde(default)]
    pub pending_notifications: Vec<ExpectedNotice>,
    #[serde(default)]
    pub notification_progress: BTreeMap<String, ExpectedDeliveryProgress>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedDeliveryProgress {
    #[serde(default)]
    pub pushover: bool,
    #[serde(default)]
    pub webhook: bool,
}

impl ExpectedDeliveryProgress {
    #[must_use]
    pub const fn complete(self) -> bool {
        self.pushover && self.webhook
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedNotice {
    pub id: String,
    pub title: String,
    pub body: String,
}

impl Default for ExpectedJournal {
    fn default() -> Self {
        Self {
            version: EXPECTED_STATE_VERSION,
            targets: BTreeMap::new(),
            pending_notifications: Vec::new(),
            notification_progress: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ExpectedStateStore {
    path: PathBuf,
    peers: Vec<PathBuf>,
}

impl ExpectedStateStore {
    pub fn from_primary(primary: impl AsRef<Path>) -> io::Result<Self> {
        let primary = primary.as_ref();
        let file_name = primary
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "state path is not UTF-8")
            })?;
        let stem = file_name.strip_suffix(".json").ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected-container state requires a primary .json state file",
            )
        })?;
        if stem.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "state filename has no stem",
            ));
        }
        let path = primary
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(format!("{stem}_expected.json"));
        let peers = vec![
            primary.to_owned(),
            primary.with_file_name(format!("{stem}_known.json")),
            primary.with_file_name(format!("{stem}_upgrade.json")),
        ];
        Ok(Self { path, peers })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load(&self) -> io::Result<ExpectedJournal> {
        self.ensure_safe_file()?;
        match fs::read(&self.path) {
            Ok(bytes) => {
                let journal: ExpectedJournal = serde_json::from_slice(&bytes)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                if journal.version != EXPECTED_STATE_VERSION {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "unsupported expected-container journal version {}",
                            journal.version
                        ),
                    ));
                }
                Ok(journal)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(ExpectedJournal::default()),
            Err(error) => Err(error),
        }
    }

    pub fn save(&self, journal: &ExpectedJournal) -> io::Result<()> {
        self.ensure_safe_file()?;
        if journal.version != EXPECTED_STATE_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "refusing to persist unsupported expected-container journal version",
            ));
        }
        atomic_write_json(&self.path, journal)
    }

    fn ensure_safe_file(&self) -> io::Result<()> {
        let sidecar = match fs::symlink_metadata(&self.path) {
            Ok(metadata) => Some(metadata),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        if let Some(metadata) = sidecar.as_ref() {
            if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected-container sidecar must be a regular file",
                ));
            }
        }
        for peer in &self.peers {
            if let (Some(sidecar), Ok(other)) = (sidecar.as_ref(), fs::metadata(peer)) {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if sidecar.dev() == other.dev() && sidecar.ino() == other.ino() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "expected-container sidecar aliases another state file",
                        ));
                    }
                }
                #[cfg(not(unix))]
                if fs::canonicalize(&self.path)? == fs::canonicalize(peer)? {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "expected-container sidecar aliases another state file",
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sidecar_derives_from_filename_without_replacing_parent_segments() {
        let path = Path::new("/tmp/project.json/guerite.json");
        let store = ExpectedStateStore::from_primary(path).expect("valid primary");
        assert_eq!(
            store.path(),
            Path::new("/tmp/project.json/guerite_expected.json")
        );
        assert!(ExpectedStateStore::from_primary("/tmp/state").is_err());
    }

    #[test]
    fn malformed_sidecar_is_an_error_and_missing_is_empty() {
        let directory = tempfile::tempdir().expect("temp");
        let primary = directory.path().join("state.json");
        let store = ExpectedStateStore::from_primary(&primary).expect("store");
        assert_eq!(store.load().expect("missing"), ExpectedJournal::default());
        fs::write(store.path(), b"{not-json").expect("malformed");
        assert!(store.load().is_err());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlink_and_hardlink_aliases() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("temp");
        let primary = directory.path().join("state.json");
        fs::write(&primary, b"{}").expect("primary");
        let store = ExpectedStateStore::from_primary(&primary).expect("store");
        fs::hard_link(&primary, store.path()).expect("hard link");
        assert!(store.load().is_err());
        fs::remove_file(store.path()).expect("remove hard link");
        symlink(directory.path().join("missing.json"), store.path()).expect("symlink");
        assert!(store.load().is_err());
    }

    #[test]
    fn round_trips_attempt_identity_without_touching_python_state() {
        let directory = tempfile::tempdir().expect("temp");
        let store =
            ExpectedStateStore::from_primary(directory.path().join("state.json")).expect("store");
        let mut journal = ExpectedJournal::default();
        journal.pending_notifications.push(ExpectedNotice {
            id: "memento:outage:123".into(),
            title: "title".into(),
            body: "body".into(),
        });
        journal.targets.insert(
            "memento".into(),
            ExpectedTargetState {
                condition: Some(ExpectedCondition::Stopped),
                attempt_in_flight: Some(ExpectedStartAttempt {
                    container_id: "abc123".into(),
                    started_at: 123,
                    container_name: "memento".into(),
                }),
                ..ExpectedTargetState::default()
            },
        );
        store.save(&journal).expect("save");
        assert_eq!(store.load().expect("load"), journal);
    }
}
