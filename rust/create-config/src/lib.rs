//! Docker create-request construction for Guerite recreation.
//!
//! This crate is pure with respect to paths, Docker, clocks, and process
//! environment. It converts inspected attributes to the body emitted by the
//! Python helper plus the current Docker SDK normalization rules, and exposes
//! the deferred MAC-network reattachments performed after create. It hardens
//! Python's unsafe volume-reallocation and exposed-port protocol bugs while
//! retaining those Python behaviors as executable oracle evidence.

mod builder;
mod error;
mod mount;
mod value;
mod volume;

pub use builder::{CreateConfig, CreatePlan, DeferredNetworkArguments, DeferredNetworkAttachment};
pub use error::{CreateConfigError, EndpointBuildError, LifecycleAdapterError};
pub use guerite_lifecycle::{CreateContainerRequest, NetworkAttachment};
pub use mount::{MountPreflightFinding, MountVisibility, PreflightMountResult, preflight_mounts};

/// Stable Docker SDK/API model covered by the implementation and oracle.
pub const DOCKER_SDK_VERSION: &str = "7.2.0";
pub const DEFAULT_API_VERSION: &str = "1.45";
