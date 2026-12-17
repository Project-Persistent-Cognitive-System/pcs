use std::time::{Duration, SystemTime, UNIX_EPOCH};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::future::BoxFuture;

/// Milliseconds on the monotonic clock, relative to its origin.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
pub struct MonoMs(pub u64);

impl MonoMs {
    #[inline]
    pub fn elapsed_since(self, earlier: Self) -> u64 {
        self.0.saturating_sub(earlier.0)
    }
}

/// UTC wall-clock milliseconds since the Unix epoch. Not a duration clock.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
pub struct UnixMs(pub i64);

pub trait TimeSource: Send + Sync + 'static {
    fn mono_now(&self) -> MonoMs;
    fn unix_now(&self) -> UnixMs;
    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()>;
}

/// Pairs Tokio's monotonic time (including paused test time) with the OS wall clock.
#[derive(Debug, Clone)]
pub struct TokioWallClock {
    origin: Instant,
}

impl TokioWallClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for TokioWallClock {
    fn default() -> Self {
        Self::new()
    }
}

impl TimeSource for TokioWallClock {
    fn mono_now(&self) -> MonoMs {
        MonoMs(u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX))
    }

    fn unix_now(&self) -> UnixMs {
        unix_ms(SystemTime::now())
    }

    /// The returned future must be polled on a Tokio runtime with time enabled.
    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move { tokio::time::sleep(duration).await })
    }
}

fn unix_ms(time: SystemTime) -> UnixMs {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => UnixMs(i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)),
        Err(before_epoch) => {
            let duration = before_epoch.duration();
            // Floor fractional negative milliseconds instead of rounding toward zero.
            let ms = duration.as_nanos().div_ceil(1_000_000);
            UnixMs(i64::try_from(ms).map_or(i64::MIN, |ms| -ms))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mono_elapsed_is_saturating() {
        assert_eq!(MonoMs(8).elapsed_since(MonoMs(3)), 5);
        assert_eq!(MonoMs(3).elapsed_since(MonoMs(u64::MAX)), 0);
    }

    #[test]
    fn unix_time_has_signed_millisecond_precision() {
        assert_eq!(unix_ms(UNIX_EPOCH), UnixMs(0));
        assert_eq!(unix_ms(UNIX_EPOCH + Duration::from_millis(3)), UnixMs(3));
        assert_eq!(unix_ms(UNIX_EPOCH - Duration::from_micros(1)), UnixMs(-1));
    }

    #[tokio::test(start_paused = true)]
    async fn injected_sleep_and_monotonic_clock_share_tokio_time() {
        let clock: &dyn TimeSource = &TokioWallClock::new();
        let before = clock.mono_now();
        clock.sleep(Duration::from_millis(27)).await;
        assert_eq!(clock.mono_now().elapsed_since(before), 27);
    }
}
