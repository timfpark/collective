//! Simulated host identifiers, lifecycle states, configuration, and
//! runtime-neutral capability bundles (ADR 0005).

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use collective_object::FormatPolicy;
use collective_runtime::{
    CancellationToken, ChaCha20RngSource, Clock, CryptoRngStream, InstantNs, RngSource, RngStream,
    SpawnError, TaskGroupHandle, TaskHandle, WallClockEpoch,
};
use collective_storage::LocalStore;
use collective_transport::{
    DEFAULT_MAX_REQUEST_BYTES, PeerHandler, PeerId, PeerTransport, ReachabilityMode,
};

use crate::executor::SimClock;
use crate::network::{LinkProfile, NetworkProfile, SimPeerTransport, TorCircuitProfile};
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
    /// CID profile fixed for this simulated store, including across reboots.
    pub storage_policy: FormatPolicy,
    /// Coarse network reachability mode (ADR 0005, ADR 0006).
    pub reachability: ReachabilityMode,
    /// Optional explicit simulated network profile (access-link bitrates, RTT,
    /// jitter, drop rates, and optional 6-hop Tor circuit profile).
    ///
    /// When `None`, inherits [`crate::SimConfig::default_network_profile`] if
    /// configured, or otherwise derives a sensible default from
    /// [`Self::reachability`].
    pub network_profile: Option<NetworkProfile>,
    /// Receiver-side maximum inbound request payload length in bytes enforced
    /// before invoking [`PeerHandler`] (defaults to
    /// [`DEFAULT_MAX_REQUEST_BYTES`], 64 KiB, per ADR 0006).
    pub max_request_bytes: usize,
    /// Optional bounded outbound concurrency limit (requests + open streams);
    /// excess outbound calls fail immediately with
    /// [`collective_transport::TransportError::Overloaded`].
    pub max_concurrent_outbound: Option<usize>,
    /// Optional bounded inbound concurrency limit (requests + open streams);
    /// excess inbound calls fail with
    /// [`collective_transport::TransportError::Overloaded`].
    pub max_concurrent_inbound: Option<usize>,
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
            storage_policy: FormatPolicy::AllowDraft,
            reachability: ReachabilityMode::PublicDirect,
            network_profile: None,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            max_concurrent_outbound: None,
            max_concurrent_inbound: None,
        }
    }

    /// Select the store's verification profile before registering this host.
    #[must_use]
    pub const fn with_storage_policy(mut self, policy: FormatPolicy) -> Self {
        self.storage_policy = policy;
        self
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

    /// Set an explicit [`NetworkProfile`] without altering [`Self::reachability`].
    #[must_use]
    pub const fn with_network_profile(mut self, profile: NetworkProfile) -> Self {
        self.network_profile = Some(profile);
        self
    }

    /// Set a direct [`LinkProfile`] for this host.
    #[must_use]
    pub const fn with_link_profile(mut self, link: LinkProfile) -> Self {
        self.network_profile = Some(NetworkProfile::Direct(link));
        self
    }

    /// Configure this host as Tor-only over `access_link` with `circuit`.
    ///
    /// If [`Self::reachability`] is still the default
    /// [`ReachabilityMode::PublicDirect`], promotes it to
    /// [`ReachabilityMode::TorEnabled`] so the host accepts inbound onion
    /// connections; an explicit [`ReachabilityMode::NatRestricted`] is
    /// preserved for outbound-only Tor clients.
    #[must_use]
    pub const fn with_tor_profile(
        mut self,
        access_link: LinkProfile,
        circuit: TorCircuitProfile,
    ) -> Self {
        self.network_profile = Some(NetworkProfile::Tor {
            access_link,
            circuit,
        });
        if matches!(self.reachability, ReachabilityMode::PublicDirect) {
            self.reachability = ReachabilityMode::TorEnabled;
        }
        self
    }

    /// Configure this host as dual-transport (direct + Tor onion service).
    ///
    /// Promotes the default [`ReachabilityMode::PublicDirect`] to
    /// [`ReachabilityMode::TorEnabled`] while preserving explicit
    /// [`ReachabilityMode::NatRestricted`].
    #[must_use]
    pub const fn with_dual_profile(
        mut self,
        access_link: LinkProfile,
        circuit: TorCircuitProfile,
        prefer_tor: bool,
    ) -> Self {
        self.network_profile = Some(NetworkProfile::Dual {
            access_link,
            circuit,
            prefer_tor,
        });
        if matches!(self.reachability, ReachabilityMode::PublicDirect) {
            self.reachability = ReachabilityMode::TorEnabled;
        }
        self
    }

    /// Override the receiver-side maximum inbound request payload byte limit.
    #[must_use]
    pub const fn with_max_request_bytes(mut self, max_request_bytes: usize) -> Self {
        self.max_request_bytes = max_request_bytes;
        self
    }

    /// Set a bounded outbound concurrency cap for this host.
    #[must_use]
    pub const fn with_max_concurrent_outbound(mut self, limit: usize) -> Self {
        self.max_concurrent_outbound = Some(limit);
        self
    }

    /// Set a bounded inbound concurrency cap for this host.
    #[must_use]
    pub const fn with_max_concurrent_inbound(mut self, limit: usize) -> Self {
        self.max_concurrent_inbound = Some(limit);
        self
    }
}

/// Runtime-neutral capability bundle handed to one simulated host boot
/// generation (ADR 0005).
///
/// Exposes all five host capabilities — injected [`Clock`], isolated per-host
/// ChaCha20 [`RngSource`], structured [`TaskGroupHandle`], simulated
/// [`SimPeerTransport`] (`PeerTransport`), and crash-consistent
/// [`SimLocalStore`] (`LocalStore`) — without any simulator-detection flags.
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
    transport: SimPeerTransport,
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
        transport: SimPeerTransport,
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
            transport,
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

    /// Borrow the host's simulated [`SimPeerTransport`] (implementing
    /// [`PeerTransport`]).
    #[must_use]
    pub fn transport(&self) -> &SimPeerTransport {
        &self.transport
    }

    /// Return the host's simulated peer transport as a trait object
    /// `Arc<dyn PeerTransport>`.
    #[must_use]
    pub fn transport_arc(&self) -> Arc<dyn PeerTransport> {
        Arc::new(self.transport.clone())
    }

    /// Register (or replace) the inbound [`PeerHandler`] for this host's active
    /// boot generation.
    ///
    /// Returns `true` if the host boot generation is still active and the
    /// handler was installed, or `false` if this context belongs to an older
    /// stopped/crashed/departed boot generation.
    pub fn register_handler(&self, handler: Arc<dyn PeerHandler>) -> bool {
        self.transport.register_handler(handler)
    }

    /// Unregister the inbound [`PeerHandler`] for this host's active boot
    /// generation.
    ///
    /// Returns `true` if a handler was registered and removed.
    pub fn clear_handler(&self) -> bool {
        self.transport.clear_handler()
    }

    /// Return currently available outbound concurrency permits if an outbound
    /// concurrency cap was configured for this host.
    #[must_use]
    pub fn outbound_available_permits(&self) -> Option<usize> {
        self.transport.outbound_available_permits()
    }

    /// Return currently available inbound concurrency permits if an inbound
    /// concurrency cap was configured for this host.
    #[must_use]
    pub fn inbound_available_permits(&self) -> Option<usize> {
        self.transport.inbound_available_permits()
    }
}
