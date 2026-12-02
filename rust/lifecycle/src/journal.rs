use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use guerite_state::{FileOperations, MonitorState, StateStore, UpgradeState};

use crate::lifecycle::{UpgradeEffect, UpgradeStatus};

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("upgrade journal: {message}")]
pub struct JournalError {
    message: String,
}

impl JournalError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

/// A journal already bound to the operation's state key and persistence owner.
#[async_trait]
pub trait UpgradeJournal: Send + Sync + std::fmt::Debug {
    async fn persist(&self, effect: &UpgradeEffect) -> Result<(), JournalError>;
}

/// Binds a durable journal to one immutable operation identity before any hook or Docker effect.
pub trait UpgradeJournalFactory: Send + Sync + std::fmt::Debug {
    fn for_upgrade(&self, effect: &UpgradeEffect) -> Result<Arc<dyn UpgradeJournal>, JournalError>;
}

/// Durable Python-compatible upgrade journal backed by one caller-owned `MonitorState` and
/// `StateStore`. A failed atomic save restores the previous in-memory entry and returns an error.
#[derive(Clone, Debug)]
pub struct StateUpgradeJournalFactory<F> {
    state: Arc<Mutex<MonitorState>>,
    store: Arc<StateStore<F>>,
}

impl<F> StateUpgradeJournalFactory<F> {
    #[must_use]
    pub fn new(state: Arc<Mutex<MonitorState>>, store: StateStore<F>) -> Self {
        Self {
            state,
            store: Arc::new(store),
        }
    }
}

impl<F> UpgradeJournalFactory for StateUpgradeJournalFactory<F>
where
    F: FileOperations + Send + Sync + std::fmt::Debug + 'static,
{
    fn for_upgrade(&self, effect: &UpgradeEffect) -> Result<Arc<dyn UpgradeJournal>, JournalError> {
        if effect.container_id.is_empty() {
            return Err(JournalError::new("container ID is required"));
        }
        Ok(Arc::new(StateUpgradeJournal {
            container_id: effect.container_id.clone(),
            state: self.state.clone(),
            store: self.store.clone(),
        }))
    }
}

#[derive(Debug)]
struct StateUpgradeJournal<F> {
    container_id: String,
    state: Arc<Mutex<MonitorState>>,
    store: Arc<StateStore<F>>,
}

#[async_trait]
impl<F> UpgradeJournal for StateUpgradeJournal<F>
where
    F: FileOperations + Send + Sync + std::fmt::Debug + 'static,
{
    async fn persist(&self, effect: &UpgradeEffect) -> Result<(), JournalError> {
        if effect.container_id != self.container_id {
            return Err(JournalError::new(
                "journal is bound to a different container",
            ));
        }
        let value = UpgradeState {
            original_image_id: effect.original_image_id.clone(),
            target_image_id: effect.target_image_id.clone(),
            started_at: Some(effect.started_at),
            status: match effect.status {
                UpgradeStatus::InProgress => "in-progress",
                UpgradeStatus::Completed => "completed",
                UpgradeStatus::Failed => "failed",
            }
            .to_owned(),
            base_name: Some(effect.base_name.clone()),
            replacement_id: effect.replacement_id.clone(),
            old_temp_name: effect.old_temp_name.clone(),
            replacement_temp_name: effect.replacement_temp_name.clone(),
        };
        let mut state = self
            .state
            .lock()
            .map_err(|_| JournalError::new("state mutex poisoned"))?;
        if let Some(previous) = state.upgrades.get(&self.container_id) {
            let holds_replacement = previous.replacement_id.is_some();
            if holds_replacement
                && previous.status == "in-progress"
                && (effect.replacement_id.is_none()
                    || previous.base_name.as_deref() != Some(effect.base_name.as_str()))
            {
                return Err(JournalError::new(
                    "refusing to overwrite unresolved replacement identity with a new operation",
                ));
            }
        }
        let previous = state.upgrades.insert(self.container_id.clone(), value);
        if let Err(error) = self.store.save_upgrades(&state) {
            if let Some(previous) = previous {
                state.upgrades.insert(self.container_id.clone(), previous);
            } else {
                state.upgrades.remove(&self.container_id);
            }
            let error = JournalError::new(error.to_string());
            drop(state);
            return Err(error);
        }
        drop(state);
        Ok(())
    }
}
