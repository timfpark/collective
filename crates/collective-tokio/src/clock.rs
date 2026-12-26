use std::future::pending;
use std::time::Duration;

use collective_runtime::{BoxFuture, Clock, DurationNs, InstantNs};
use tokio::time::{Instant, sleep_until};

/// Monotonic time relative to this clock's creation. Clones share the origin.
///
/// Poll sleeps on a Tokio runtime with time enabled. Deadlines are expressed
/// in nanoseconds, but wakeups have Tokio's timer granularity. Dropping a
/// pending sleep cancels its timer.
#[derive(Clone, Debug)]
pub struct TokioClock {
    origin: Instant,
}

impl TokioClock {
    /// Start a new monotonic timeline at [`InstantNs::ZERO`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for TokioClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for TokioClock {
    fn now(&self) -> InstantNs {
        let elapsed = DurationNs::saturating_from_std(self.origin.elapsed());
        InstantNs::from_nanos(elapsed.as_nanos())
    }

    fn sleep_until(&self, deadline: InstantNs) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let offset = Duration::from_nanos(deadline.as_nanos());
            let Some(target) = self.origin.checked_add(offset) else {
                // A deadline beyond the platform's Instant range cannot be reached.
                return pending().await;
            };
            if target > Instant::now() {
                sleep_until(target).await;
            }
        })
    }
}
