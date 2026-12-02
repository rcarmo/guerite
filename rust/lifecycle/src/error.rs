use thiserror::Error;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EngineErrorKind {
    Api,
    NotFound,
    Timeout,
    /// The reviewed adapter cannot reproduce the Python docker SDK call shape.
    /// This intentionally propagates instead of being relabeled as an API error.
    AdapterIncompatible,
    Protocol,
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
#[error("{kind:?}: {message}")]
pub struct EngineError {
    pub kind: EngineErrorKind,
    pub message: String,
}

impl EngineError {
    #[must_use]
    pub fn new(kind: EngineErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    #[must_use]
    pub const fn is_adapter_incompatible(&self) -> bool {
        matches!(self.kind, EngineErrorKind::AdapterIncompatible)
    }
}
