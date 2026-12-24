//! Simulated host identifiers, lifecycle states, configuration, and
//! runtime-neutral capability bundles (ADR 0005).

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use collective_runtime::{
    CancellationToken, ChaCha20RngSource, Clock, CryptoRngStream, InstantNs, RngSource, RngStream,
    SpawnError, TaskGroupHandle, TaskHandle, WallClockEpoch,
};
use collective_storage::LocalStore;
use collective_transport::{PeerId, ReachabilityMode};

use crate::executor::SimClock;
use crate::store::SimLocalStore;

/// Default fixed scenario wall-clock epoch in Unix seconds
/// (`2026-01-01T00:00:00Z`).
pub const DEFAULT_SCENARIO_EPOCH_UNIX_SECS: u64 = 1_767_225_600;

/// Default fixed display wall-clock epoch anchoring `InstantNs::ZERO` to
/// `2026-01-01T00:00:00Z` (ADR 0005).
pub const DEFAULT_SCENARIO_EPOCH: WallClockEpoch =
    WallClockEpoch::from_unix_secs(InstantNs::ZERO, DEFAULT_SCENARIO_EPOCH_UNIX_SECS);

/// Stable numeric identifier for a host inside a [`crate::Simulator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HostId(pub u64);

impl HostId {
    /// Construct a [`HostId`] from a numeric slot index.
    #[must_use]
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    /// Return the underlying numeric host identifier.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Derive the default canonical 8-byte big-endian [`PeerId`] for this host.
    #[must_use]
    pub fn to_peer_id(self) -> PeerId {
        PeerId::from_u64(self.0)
    }
}

impl From<u64> for HostId {
    fn from(id: u64) -> Self {
        Self(id)
    }
}

impl fmt::Display for HostId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "host-{}", self.0)
    }
}

/// Lifecycle state of a simulated host (ADR 0005).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HostState {
    /// Host is powered on, executing tasks, and reachable according to its
    /// configured [`ReachabilityMode`].
    Running,
    /// Laptop sleep: host tasks and timers are frozen and reachability is
    /// dropped while in-memory state and volatile/durable storage remain
    /// intact across wake.
    Sleeping,
    /// Host is powered off (after graceful stop or abrupt crash); tasks and
    /// timers are cancelled, reachability is dropped, and only crash-durable
    /// storage survives until restart.
    Stopped,
    /// Host has permanently departed; tasks are cancelled, reachability is
    /// permanently dropped, and all local storage is erased forever.
    Departed,
}

impl HostState {
    /// Return `true` if the host is currently executing tasks and reachable.
    #[must_use]
    pub const fn is_running(self) -> bool {
        matches!(self, Self::Running)
    }

    /// Return `true` if the host is currently in laptop sleep.
    #[must_use]
    pub const fn is_sleeping(self) -> bool {
        matches!(self, Self::Sleeping)
    }

    /// Return `true` if the host is stopped (gracefully stopped or crashed).
    #[must_use]
    pub const fn is_stopped(self) -> bool {
        matches!(self, Self::Stopped)
    }

    /// Return `true` if the host has permanently departed.
    #[must_use]
    pub const fn is_departed(self) -> bool {
        matches!(self, Self::Departed)
    }
}

impl fmt::Display for HostState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Running => f.write_str("running"),
            Self::Sleeping => f.write_str("sleeping"),
            Self::Stopped => f.write_str("stopped"),
            Self::Departed => f.write_str("departed"),
        }
    }
}

/// Configuration for registering a new host in a [`crate::Simulator`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostConfig {
    /// Optional human-readable label for trace diagnostics (for example,
    /// `"oak-branch"`).
    pub name: Option<String>,
    /// Optional logical [`PeerId`]; defaults to `host_id.to_peer_id()`.
    pub peer_id: Option<PeerId>,
    /// Storage capacity budget in bytes enforced by the host's
    /// [`SimLocalStore`] across objects, namespaced metadata, and pin records.
    pub storage_budget_bytes: u64,
    /// Coarse network reachability mode (ADR 0005, ADR 0006).
    pub reachability: ReachabilityMode,
}

impl HostConfig {
    /// Create a default [`HostConfig`] with `storage_budget_bytes` and
    /// [`ReachabilityMode::PublicDirect`].
    #[must_use]
    pub const fn new(storage_budget_bytes: u64) -> Self {
        Self {
            name: None,
            peer_id: None,
            storage_budget_bytes,
            reachability: ReachabilityMode::PublicDirect,
        }
    }

    /// Attach a human-readable diagnostic name to this host.
    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Override the default derived [`PeerId`] for this host.
    #[must_use]
    pub fn with_peer_id(mut self, peer_id: PeerId) -> Self {
        self.peer_id = Some(peer_id);
        self
    }

    /// Set the host's network [`ReachabilityMode`].
    #[must_use]
    pub const fn with_reachability(mut self, reachability: ReachabilityMode) -> Self {
        self.reachability = reachability;
        self
    }
}

/// Runtime-neutral capability bundle handed to one simulated host boot
/// generation (ADR 0005).
///
/// Exposes the host's injected [`Clock`], isolated per-host ChaCha20
/// [`RngSource`], structured [`TaskGroupHandle`], and crash-consistent
/// [`SimLocalStore`] without any simulator-detection flags.
#[derive(Clone)]
pub struct HostContext {
    host_id: HostId,
    peer_id: PeerId,
    boot_generation: u64,
    clock: SimClock,
    rng: Arc<ChaCha20RngSource>,
    boot_rng: Arc<ChaCha20RngSource>,
    tasks: TaskGroupHandle,
    store: SimLocalStore,
}

impl fmt::Debug for HostContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostContext")
            .field("host_id", &self.host_id)
            .field("peer_id", &self.peer_id)
            .field("boot_generation", &self.boot_generation)
            .field("active_tasks", &self.tasks.active_tasks())
            .field("closed", &self.tasks.is_closed())
            .finish_non_exhaustive()
    }
}

impl HostContext {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        host_id: HostId,
        peer_id: PeerId,
        boot_generation: u64,
        clock: SimClock,
        rng: Arc<ChaCha20RngSource>,
        boot_rng: Arc<ChaCha20RngSource>,
        tasks: TaskGroupHandle,
        store: SimLocalStore,
    ) -> Self {
        Self {
            host_id,
            peer_id,
            boot_generation,
            clock,
            rng,
            boot_rng,
            tasks,
            store,
        }
    }

    /// Return this host's stable [`HostId`].
    #[must_use]
    pub const fn host_id(&self) -> HostId {
        self.host_id
    }

    /// Return this host's logical [`PeerId`].
    #[must_use]
    pub fn peer_id(&self) -> &PeerId {
        &self.peer_id
    }

    /// Return this boot generation (`0` on initial boot, incremented on each
    /// restart).
    #[must_use]
    pub const fn boot_generation(&self) -> u64 {
        self.boot_generation
    }

    /// Borrow the host's simulated [`SimClock`] (implementing [`Clock`]).
    #[must_use]
    pub fn clock(&self) -> &SimClock {
        &self.clock
    }

    /// Return the host's clock as a trait object `Arc<dyn Clock>`.
    #[must_use]
    pub fn clock_arc(&self) -> Arc<dyn Clock> {
        Arc::new(self.clock.clone())
    }

    /// Borrow the host's stable ChaCha20 [`ChaCha20RngSource`] derived from
    /// `(master_seed, host_id)`.
    #[must_use]
    pub fn rng_source(&self) -> &Arc<ChaCha20RngSource> {
        &self.rng
    }

    /// Return the host's stable RNG source as a trait object
    /// `Arc<dyn RngSource>`.
    #[must_use]
    pub fn rng_source_arc(&self) -> Arc<dyn RngSource> {
        Arc::clone(&self.rng) as Arc<dyn RngSource>
    }

    /// Borrow the per-boot ChaCha20 [`ChaCha20RngSource`] scoped additionally
    /// by `boot_generation`.
    #[must_use]
    pub fn boot_rng_source(&self) -> &Arc<ChaCha20RngSource> {
        &self.boot_rng
    }

    /// Derive an isolated protocol PRNG sub-stream from
    /// `(master_seed, host_id, subsystem_tag)`.
    #[must_use]
    pub fn substream(&self, subsystem_tag: &str) -> RngStream {
        self.rng.substream(subsystem_tag)
    }

    /// Derive an isolated `CryptoRng`-compatible stream from
    /// `(master_seed, host_id, subsystem_tag)`.
    #[must_use]
    pub fn crypto_stream(&self, subsystem_tag: &str) -> CryptoRngStream {
        self.rng.crypto_stream(subsystem_tag)
    }

    /// Borrow the host's structured [`TaskGroupHandle`].
    #[must_use]
    pub fn tasks(&self) -> &TaskGroupHandle {
        &self.tasks
    }

    /// Return the host's boot-scoped [`CancellationToken`].
    #[must_use]
    pub fn cancellation_token(&self) -> CancellationToken {
        self.tasks.cancellation_token()
    }

    /// Spawn a future into this host's [`collective_runtime::TaskGroup`].
    pub fn spawn<F>(&self, future: F) -> Result<TaskHandle<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.tasks.spawn(future)
    }

    /// Spawn a future receiving a child [`CancellationToken`] scoped to this
    /// host's task group.
    pub fn spawn_with_token<F, Fut>(
        &self,
        make_future: F,
    ) -> Result<TaskHandle<Fut::Output>, SpawnError>
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
    {
        self.tasks.spawn_with_token(make_future)
    }

    /// Borrow the host's crash-consistent [`SimLocalStore`].
    #[must_use]
    pub fn store(&self) -> &SimLocalStore {
        &self.store
    }

    /// Return the host's store as a trait object `Arc<dyn LocalStore>`.
    #[must_use]
    pub fn store_arc(&self) -> Arc<dyn LocalStore> {
        Arc::new(self.store.clone())
    }
}
