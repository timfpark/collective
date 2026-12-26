//! Standalone adapters for the [`collective_runtime`] contracts.
//!
//! The caller owns a Tokio runtime with timers enabled. Give each host a
//! shared [`TokioClock`], a fresh [`os_rng_source`], and a
//! [`collective_runtime::TaskGroup`] backed by [`TokioTaskSpawner`].

mod clock;
mod rng;
mod task;

pub use clock::TokioClock;
pub use rng::os_rng_source;
pub use task::TokioTaskSpawner;
