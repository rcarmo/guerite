use std::time::Duration;

use async_trait::async_trait;

use guerite_state::{DateTime, Utc};

use crate::engine::Engine;
use crate::model::{HealthOutcome, HealthStatus};

#[async_trait]
pub trait Clock: Send + Sync + std::fmt::Debug {
    /// Monotonic elapsed duration for health wait deadlines.
    fn now(&self) -> Duration;
    /// Real wall time used for durable upgrade journals and crash recovery.
    fn wall_now(&self) -> DateTime<Utc> {
        let now = std::time::SystemTime::now();
        DateTime::<Utc>::from(now)
    }
    async fn sleep(&self, duration: Duration);
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TokioClock;

#[async_trait]
impl Clock for TokioClock {
    fn now(&self) -> Duration {
        static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        START.get_or_init(std::time::Instant::now).elapsed()
    }

    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

#[async_trait]
pub trait HealthWaiter: Send + Sync + std::fmt::Debug {
    async fn wait(
        &self,
        engine: &dyn Engine,
        container_id: &str,
        timeout: Duration,
        clock: &dyn Clock,
    ) -> HealthOutcome;
}

#[derive(Clone, Copy, Debug)]
pub struct PollingHealthWaiter {
    pub interval: Duration,
}

impl Default for PollingHealthWaiter {
    fn default() -> Self {
        Self::new()
    }
}

impl PollingHealthWaiter {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            interval: Duration::from_secs(2),
        }
    }
}

#[async_trait]
impl HealthWaiter for PollingHealthWaiter {
    async fn wait(
        &self,
        engine: &dyn Engine,
        container_id: &str,
        timeout: Duration,
        clock: &dyn Clock,
    ) -> HealthOutcome {
        let started = clock.now();
        let deadline = started + timeout;
        let mut last = HealthStatus::Unknown;

        while clock.now() < deadline {
            let status = engine.health_status(container_id).await;
            match status {
                Ok(HealthStatus::Healthy | HealthStatus::None) => {
                    return HealthOutcome::Healthy;
                }
                Ok(HealthStatus::Unhealthy) => {
                    return HealthOutcome::Failed {
                        last: HealthStatus::Unhealthy,
                    };
                }
                Ok(status) => last = status,
                Err(_) => {}
            }
            let now = clock.now();
            if now >= deadline {
                break;
            }
            let Some(remaining) = deadline.checked_sub(now) else {
                break;
            };
            clock.sleep(self.interval.min(remaining)).await;
        }

        HealthOutcome::Failed { last }
    }
}
