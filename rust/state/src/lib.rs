//! Python-compatible persistent and transient state for Guerite's monitor.
//!
//! The crate deliberately has no process-global state and no Docker, notification,
//! environment, or clock access. Callers provide both the state-file path and every
//! time used by a policy decision.

mod expected;
mod persistence;
mod policy;
mod recovery;
mod state;

pub use chrono::{DateTime, Duration, Utc};
pub use expected::{
    EXPECTED_STATE_VERSION, ExpectedCondition, ExpectedDeliveryProgress, ExpectedJournal,
    ExpectedNotice, ExpectedStartAttempt, ExpectedStateStore, ExpectedTargetState,
};
pub use persistence::{
    FileOperations, HealthFileCreation, LoadIssue, LoadIssueKind, LoadReport, OsFileOperations,
    SaveIssue, SaveReport, StateFile, StatePaths, StateStore, atomic_write_json,
};
pub use policy::{Action, GateDecision, RestartFailure};
pub use recovery::{
    RecoveryInfo, RecoveryType, StalledUpgrade, manual_upgrade_resolved, parse_recovery_info,
    recovery_name, resolve_recovery_base_name, strip_guerite_suffix,
};
pub use state::{KnownContainer, MonitorState, UpgradeState};
