//! Runtime-neutral deterministic execution primitives for Collective.
//!
//! Core host and contract crates depend on `collective-runtime` (`kind = "kit"`,
//! `runtime = "deterministic"`) instead of ambient OS clocks, OS entropy,
//! unmanaged threads, `HashMap`, or randomized `tokio::select!` (ADRs 0005 and
//! 0007).

pub mod cancel;
pub mod channel;
pub mod clock;
pub mod rng;
pub mod select;
pub mod semaphore;
pub mod task;

use core::future::Future;
use core::pin::Pin;

/// Object-safe boxed `Send` future used across runtime-neutral contracts.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub use cancel::{CancellationToken, CancelledFuture, DropGuard};
pub use channel::{
    Receiver, RecvFuture, ReserveFuture, SendError, SendPermit, Sender, TryRecvError, TrySendError,
    bounded_channel,
};
pub use clock::{
    Clock, ClockExt, DurationNs, InstantNs, ManualClock, TimeoutError, WallClockEpoch, WallTimeNs,
    timeout, timeout_at,
};
pub use rng::{
    ChaCha20Rng, ChaCha20RngSource, CryptoRng, CryptoRngStream, DeterministicRng,
    DeterministicRngExt, RngSource, RngStream,
};
pub use select::{
    Either, Either3, Either4, SelectBiased2, SelectBiased3, SelectBiased4, SelectBiasedAll,
    select_biased, select_biased_3, select_biased_4, select_biased_all,
};
pub use semaphore::{
    AcquireError, AcquireFuture, OwnedAcquireFuture, OwnedSemaphorePermit, Semaphore,
    SemaphorePermit, TryAcquireError,
};
pub use task::{
    NoopAbortHandle, SpawnError, TaskAbortHandle, TaskGroup, TaskGroupHandle, TaskHandle,
    TaskJoinError, TaskSpawner, WaitIdleFuture,
};
