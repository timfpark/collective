//! Top-level deterministic [`Simulator`] orchestrating the discrete-event
//! executor, simulated hosts, crash-consistent storage, lifecycle operations,
//! and canonical trace fingerprinting (ADR 0005).

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex};

use collective_runtime::{
    ChaCha20Rng, ChaCha20RngSource, DurationNs, InstantNs, SpawnError, TaskGroup, TaskHandle,
    TaskSpawner, WallClockEpoch, WallTimeNs,
};
use collective_transport::{OperationId, PeerHandler, PeerId, ReachabilityMode};

use crate::activity::{HostActivity, UplinkCapture};
use crate::error::SimError;
use crate::executor::{
    EventId, PoppedWork, SimClock, SimCore, SimScheduler, SimTaskSpawner, TieBreakingMode,
};
use crate::host::{DEFAULT_SCENARIO_EPOCH, HostConfig, HostContext, HostId, HostState};
use crate::network::{
    HostNetworkTelemetry, NetworkFaultHook, NetworkProfile, NetworkTelemetrySnapshot,
    RegisterHostNet, ScopedCapture, ScopedEvent, SimFaultAction, SimNetwork, SimPeerTransport,
};
use crate::store::SimLocalStore;
use crate::trace::{TraceEvent, TraceEventKind, TraceFingerprint, TraceMode};

type ScenarioAction = Box<dyn FnOnce(&mut Simulator) + Send + 'static>;

/// Configuration for a deterministic [`Simulator`] instance (ADR 0005).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SimConfig {
    /// Master 64-bit scenario seed driving all per-host ChaCha20 sub-streams,
    /// scenario RNG, isolated network RNG, and optional chaos tie-breaking.
    pub seed: u64,
    /// Tie-breaking policy for same-nanosecond ready events.
    pub tie_breaking: TieBreakingMode,
    /// Fixed scenario display wall-clock epoch (defaults to
    /// [`DEFAULT_SCENARIO_EPOCH`], `2026-01-01T00:00:00Z`).
    pub wall_clock_epoch: Option<WallClockEpoch>,
    /// Trace retention mode (`Full` or `FingerprintOnly`).
    pub trace_mode: TraceMode,
    /// Optional total step ceiling guarding against infinite zero-delay loops.
    pub max_steps: Option<u64>,
    /// Optional default [`NetworkProfile`] applied to hosts whose
    /// [`HostConfig::network_profile`] is `None` (enabling single-switch
    /// `direct` vs. `tor` scorecard runs per ADR 0008).
    pub default_network_profile: Option<NetworkProfile>,
}

impl SimConfig {
    /// Create a default [`SimConfig`] for `seed` with strict creation-order
    /// tie-breaking, [`DEFAULT_SCENARIO_EPOCH`], and [`TraceMode::Full`].
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self {
            seed,
            tie_breaking: TieBreakingMode::Strict,
            wall_clock_epoch: Some(DEFAULT_SCENARIO_EPOCH),
            trace_mode: TraceMode::Full,
            max_steps: None,
            default_network_profile: None,
        }
    }

    /// Set the same-nanosecond tie-breaking mode.
    #[must_use]
    pub const fn with_tie_breaking(mut self, tie_breaking: TieBreakingMode) -> Self {
        self.tie_breaking = tie_breaking;
        self
    }

    /// Enable seeded chaos tie-breaking for same-nanosecond ready events.
    #[must_use]
    pub const fn with_chaos_tie_breaking(mut self) -> Self {
        self.tie_breaking = TieBreakingMode::Chaos;
        self
    }

    /// Configure a custom fixed scenario display [`WallClockEpoch`].
    #[must_use]
    pub const fn with_wall_clock_epoch(mut self, epoch: WallClockEpoch) -> Self {
        self.wall_clock_epoch = Some(epoch);
        self
    }

    /// Disable display wall-clock projection (`display_wall_time()` returns
    /// `None`).
    #[must_use]
    pub const fn without_wall_clock_epoch(mut self) -> Self {
        self.wall_clock_epoch = None;
        self
    }

    /// Configure trace log retention mode.
    #[must_use]
    pub const fn with_trace_mode(mut self, trace_mode: TraceMode) -> Self {
        self.trace_mode = trace_mode;
        self
    }

    /// Configure a maximum total discrete-event step limit.
    #[must_use]
    pub const fn with_max_steps(mut self, max_steps: u64) -> Self {
        self.max_steps = Some(max_steps);
        self
    }

    /// Configure a scenario-wide default [`NetworkProfile`] for hosts that do
    /// not specify an explicit [`HostConfig::network_profile`].
    #[must_use]
    pub const fn with_default_network_profile(mut self, profile: NetworkProfile) -> Self {
        self.default_network_profile = Some(profile);
        self
    }
}

struct HostEntry {
    host_id: HostId,
    name: Option<String>,
    peer_id: PeerId,
    reachability: ReachabilityMode,
    state: HostState,
    boot_generation: u64,
    rng: Arc<ChaCha20RngSource>,
    boot_rng: Arc<ChaCha20RngSource>,
    clock: SimClock,
    task_group: Option<TaskGroup>,
    store: SimLocalStore,
    transport: SimPeerTransport,
}

impl HostEntry {
    fn build_context(&self) -> Result<HostContext, SimError> {
        match self.state {
            HostState::Running | HostState::Sleeping => {
                let tasks = self
                    .task_group
                    .as_ref()
                    .expect("running or sleeping host must own an active task group")
                    .handle();
                Ok(HostContext::new(
                    self.host_id,
                    self.peer_id.clone(),
                    self.boot_generation,
                    self.clock.clone(),
                    Arc::clone(&self.rng),
                    Arc::clone(&self.boot_rng),
                    tasks,
                    self.store.clone(),
                    self.transport.clone(),
                ))
            }
            HostState::Stopped => Err(SimError::HostNotRunning {
                host_id: self.host_id,
                state: self.state,
            }),
            HostState::Departed => Err(SimError::HostDeparted(self.host_id)),
        }
    }
}

/// Owned, single-threaded deterministic simulator engine (ADR 0005).
///
/// Manages virtual monotonic time, the `(virtual_time_ns, seq)` discrete-event
/// executor, isolated per-host ChaCha20 RNG sources, per-host [`TaskGroup`]s,
/// simulated [`SimPeerTransport`] networking (directional bandwidth queues,
/// NAT, Tor circuits, partitions, faults, and wire telemetry),
/// crash-consistent [`SimLocalStore`]s, host lifecycle transitions, and the
/// canonical ordered trace log.
pub struct Simulator {
    seed: u64,
    default_network_profile: Option<NetworkProfile>,
    core: Arc<SimCore>,
    network: Arc<SimNetwork>,
    scenario_rng: Arc<ChaCha20RngSource>,
    scenario_tasks: TaskGroup,
    next_host_id: u64,
    hosts: BTreeMap<HostId, HostEntry>,
    peer_to_host: BTreeMap<PeerId, HostId>,
    actions: BTreeMap<EventId, ScenarioAction>,
}

impl fmt::Debug for Simulator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Simulator")
            .field("seed", &self.seed)
            .field("now", &self.now())
            .field("tie_breaking", &self.tie_breaking_mode())
            .field("hosts", &self.hosts.len())
            .field("pending_events", &self.pending_events())
            .field("total_steps", &self.total_steps())
            .finish()
    }
}

impl Simulator {
    /// Construct a new deterministic [`Simulator`] from `config`.
    #[must_use]
    pub fn new(config: SimConfig) -> Self {
        let core = SimCore::new(
            config.seed,
            config.tie_breaking,
            config.wall_clock_epoch,
            config.trace_mode,
            config.max_steps,
        );
        let scheduler = SimScheduler::new(Arc::clone(&core));
        let network = SimNetwork::new(config.seed, Arc::clone(&core), scheduler, config.trace_mode);
        let root_rng = ChaCha20RngSource::new(config.seed);
        let scenario_rng = Arc::new(root_rng.derive_scope("scenario"));
        let scenario_spawner: Arc<dyn TaskSpawner> =
            Arc::new(SimTaskSpawner::new(Arc::clone(&core), None));
        let scenario_tasks = TaskGroup::new(scenario_spawner);

        Self {
            seed: config.seed,
            default_network_profile: config.default_network_profile,
            core,
            network,
            scenario_rng,
            scenario_tasks,
            next_host_id: 0,
            hosts: BTreeMap::new(),
            peer_to_host: BTreeMap::new(),
            actions: BTreeMap::new(),
        }
    }

    /// Construct a [`Simulator`] with default settings for `seed`.
    #[must_use]
    pub fn with_seed(seed: u64) -> Self {
        Self::new(SimConfig::new(seed))
    }

    /// Return the master 64-bit simulation seed.
    #[must_use]
    pub const fn seed(&self) -> u64 {
        self.seed
    }

    /// Return the active same-nanosecond [`TieBreakingMode`].
    #[must_use]
    pub fn tie_breaking_mode(&self) -> TieBreakingMode {
        self.core.tie_breaking()
    }

    /// Return the current exact monotonic virtual timestamp.
    #[must_use]
    pub fn now(&self) -> InstantNs {
        self.core.now()
    }

    /// Return the current display wall-clock timestamp rooted at the
    /// configured fixed scenario epoch, if enabled.
    #[must_use]
    pub fn display_wall_time(&self) -> Option<WallTimeNs> {
        self.core.display_wall_time()
    }

    /// Return a scenario-level [`SimClock`] (not bound to any host crash
    /// lifecycle).
    #[must_use]
    pub fn clock(&self) -> SimClock {
        SimClock::new(Arc::clone(&self.core), None)
    }

    /// Return a cloneable [`SimScheduler`] handle sharing this simulator's
    /// discrete-event queue and ordered trace log.
    #[must_use]
    pub fn scheduler(&self) -> SimScheduler {
        SimScheduler::new(Arc::clone(&self.core))
    }

    /// Return the isolated scenario-driver ChaCha20 [`ChaCha20RngSource`].
    ///
    /// Drawing from this source never perturbs any host's RNG streams or
    /// executor chaos tie-breaking.
    #[must_use]
    pub fn scenario_rng(&self) -> &Arc<ChaCha20RngSource> {
        &self.scenario_rng
    }

    /// Derive an isolated ChaCha20 sub-stream directly from
    /// `(master_seed, host_id, subsystem_tag)` (ADR 0005).
    ///
    /// # Errors
    ///
    /// Returns [`SimError::UnknownHost`] if `host_id` is not registered.
    pub fn host_rng(&self, host_id: HostId, subsystem_tag: &str) -> Result<ChaCha20Rng, SimError> {
        let host = self
            .hosts
            .get(&host_id)
            .ok_or(SimError::UnknownHost(host_id))?;
        Ok(host.rng.derive_chacha(subsystem_tag))
    }

    /// Spawn a scenario-level future outside any individual host's task group.
    pub fn spawn_scenario<F>(&self, future: F) -> Result<TaskHandle<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.scenario_tasks.spawn(future)
    }

    /// Register a new simulated host with an automatically assigned sequential
    /// [`HostId`] and return its initial [`HostContext`].
    pub fn add_host(&mut self, config: HostConfig) -> Result<HostContext, SimError> {
        let mut candidate = self.next_host_id;
        while self.hosts.contains_key(&HostId(candidate)) {
            candidate = candidate
                .checked_add(1)
                .expect("simulated host id counter exhausted");
        }
        let id = HostId(candidate);
        let ctx = self.add_host_with_id(id, config)?;
        self.next_host_id = candidate
            .checked_add(1)
            .expect("simulated host id counter exhausted");
        Ok(ctx)
    }

    /// Register a new simulated host with an explicit [`HostId`] and return
    /// its initial [`HostContext`].
    pub fn add_host_with_id(
        &mut self,
        host_id: HostId,
        config: HostConfig,
    ) -> Result<HostContext, SimError> {
        if self.hosts.contains_key(&host_id) {
            return Err(SimError::DuplicateHostId(host_id));
        }

        let peer_id = config.peer_id.unwrap_or_else(|| host_id.to_peer_id());
        if self.peer_to_host.contains_key(&peer_id) {
            return Err(SimError::DuplicatePeerId(peer_id));
        }

        let boot_generation = 0;
        self.core.register_host(host_id, boot_generation);

        let rng = Arc::new(ChaCha20RngSource::for_host(self.seed, host_id.as_u64()));
        let boot_rng = Arc::new(rng.derive_scope(&format!("boot-{boot_generation}")));
        let owner = Some((host_id, boot_generation));
        let clock = SimClock::new(Arc::clone(&self.core), owner);
        let spawner: Arc<dyn TaskSpawner> =
            Arc::new(SimTaskSpawner::new(Arc::clone(&self.core), owner));
        let task_group = TaskGroup::new(spawner);
        let host_cancel = task_group.cancellation_token();
        let store = SimLocalStore::new(
            host_id,
            config.storage_budget_bytes,
            config.storage_policy,
            Arc::clone(&self.core),
        );

        let (profile, reachability) = match (config.network_profile, self.default_network_profile) {
            (Some(explicit), _) => (explicit, config.reachability),
            (None, Some(default_profile)) => (
                default_profile,
                default_profile.resolve_default_reachability(config.reachability),
            ),
            (None, None) => (
                NetworkProfile::default_for_reachability(config.reachability),
                config.reachability,
            ),
        };

        self.network.register_host(RegisterHostNet {
            host_id,
            peer_id: peer_id.clone(),
            reachability,
            profile,
            max_request_bytes: config.max_request_bytes,
            max_concurrent_outbound: config.max_concurrent_outbound,
            max_concurrent_inbound: config.max_concurrent_inbound,
            boot_generation,
            host_cancel: host_cancel.clone(),
        });

        let transport = SimPeerTransport::new(
            host_id,
            boot_generation,
            clock.clone(),
            host_cancel,
            Arc::clone(&self.network),
        );

        let name_detail = config
            .name
            .as_deref()
            .map(|n| format!(" name={n}"))
            .unwrap_or_default();
        self.core.record_trace(
            Some(host_id),
            TraceEventKind::HostAdded,
            format!(
                "peer_id={peer_id} budget={} reachability={reachability} profile={profile}{name_detail}",
                config.storage_budget_bytes
            ),
        );
        self.core.record_trace(
            Some(host_id),
            TraceEventKind::HostStarted,
            format!("boot_gen={boot_generation}"),
        );

        let entry = HostEntry {
            host_id,
            name: config.name,
            peer_id: peer_id.clone(),
            reachability,
            state: HostState::Running,
            boot_generation,
            rng,
            boot_rng,
            clock,
            task_group: Some(task_group),
            store,
            transport,
        };
        let ctx = entry.build_context()?;
        self.peer_to_host.insert(peer_id, host_id);
        self.hosts.insert(host_id, entry);
        Ok(ctx)
    }

    /// Return the current active [`HostContext`] for a running or sleeping host.
    pub fn host_context(&self, host_id: HostId) -> Result<HostContext, SimError> {
        let host = self
            .hosts
            .get(&host_id)
            .ok_or(SimError::UnknownHost(host_id))?;
        host.build_context()
    }

    /// Return the current [`HostState`] for `host_id`.
    pub fn host_state(&self, host_id: HostId) -> Result<HostState, SimError> {
        self.hosts
            .get(&host_id)
            .map(|h| h.state)
            .ok_or(SimError::UnknownHost(host_id))
    }

    /// Return `true` if `host_id` is currently reachable (powered on and not
    /// sleeping, stopped, or departed).
    pub fn host_is_reachable(&self, host_id: HostId) -> Result<bool, SimError> {
        Ok(self.host_state(host_id)? == HostState::Running)
    }

    /// Return `true` if `host_id` is both `Running` and eligible to accept
    /// inbound connections under its resolved [`NetworkProfile`] and
    /// [`ReachabilityMode`].
    pub fn host_accepts_inbound(&self, host_id: HostId) -> Result<bool, SimError> {
        let host = self
            .hosts
            .get(&host_id)
            .ok_or(SimError::UnknownHost(host_id))?;
        let profile = self
            .network
            .host_profile(host_id)
            .expect("registered host must have network profile");
        Ok(host.state == HostState::Running
            && (profile.accepts_direct_inbound(host.reachability)
                || profile.accepts_tor_inbound(host.reachability)))
    }

    /// Return the configured [`ReachabilityMode`] for `host_id`.
    pub fn host_reachability_mode(&self, host_id: HostId) -> Result<ReachabilityMode, SimError> {
        self.hosts
            .get(&host_id)
            .map(|h| h.reachability)
            .ok_or(SimError::UnknownHost(host_id))
    }

    /// Return the optional diagnostic name for `host_id`.
    pub fn host_name(&self, host_id: HostId) -> Result<Option<&str>, SimError> {
        self.hosts
            .get(&host_id)
            .map(|h| h.name.as_deref())
            .ok_or(SimError::UnknownHost(host_id))
    }

    /// Return the logical [`PeerId`] assigned to `host_id`.
    pub fn host_peer_id(&self, host_id: HostId) -> Result<&PeerId, SimError> {
        self.hosts
            .get(&host_id)
            .map(|h| &h.peer_id)
            .ok_or(SimError::UnknownHost(host_id))
    }

    /// Look up the [`HostId`] owning `peer_id`, if registered.
    #[must_use]
    pub fn host_id_for_peer(&self, peer_id: &PeerId) -> Option<HostId> {
        self.peer_to_host.get(peer_id).copied()
    }

    /// Return the [`SimLocalStore`] handle for `host_id` (fails with
    /// [`SimError::HostDeparted`] if the host permanently departed).
    pub fn host_store(&self, host_id: HostId) -> Result<SimLocalStore, SimError> {
        let host = self
            .hosts
            .get(&host_id)
            .ok_or(SimError::UnknownHost(host_id))?;
        if host.state == HostState::Departed {
            return Err(SimError::HostDeparted(host_id));
        }
        Ok(host.store.clone())
    }

    /// Return the current boot generation of `host_id`.
    pub fn host_boot_generation(&self, host_id: HostId) -> Result<u64, SimError> {
        self.hosts
            .get(&host_id)
            .map(|h| h.boot_generation)
            .ok_or(SimError::UnknownHost(host_id))
    }

    /// Return the number of active tasks currently tracked by `host_id`.
    pub fn host_active_tasks(&self, host_id: HostId) -> Result<usize, SimError> {
        if !self.hosts.contains_key(&host_id) {
            return Err(SimError::UnknownHost(host_id));
        }
        Ok(self.core.host_active_tasks(host_id))
    }

    /// Return the number of pending (or sleep-parked) timers owned by
    /// `host_id`.
    pub fn host_pending_timers(&self, host_id: HostId) -> Result<usize, SimError> {
        if !self.hosts.contains_key(&host_id) {
            return Err(SimError::UnknownHost(host_id));
        }
        Ok(self.core.host_pending_timers(host_id))
    }

    /// Return all registered [`HostId`]s in deterministic ascending order.
    #[must_use]
    pub fn host_ids(&self) -> Vec<HostId> {
        self.hosts.keys().copied().collect()
    }

    // -----------------------------------------------------------------------
    // Simulated network registration, partitions, faults, and telemetry
    // -----------------------------------------------------------------------

    /// Register (or replace) the inbound [`PeerHandler`] for a running or
    /// sleeping host.
    pub fn register_handler(
        &self,
        host_id: HostId,
        handler: Arc<dyn PeerHandler>,
    ) -> Result<(), SimError> {
        let state = self.host_state(host_id)?;
        match state {
            HostState::Running | HostState::Sleeping => {
                let _ = self.network.register_handler(host_id, None, handler);
                Ok(())
            }
            HostState::Stopped => Err(SimError::HostNotRunning { host_id, state }),
            HostState::Departed => Err(SimError::HostDeparted(host_id)),
        }
    }

    /// Remove any registered inbound [`PeerHandler`] for `host_id`.
    pub fn clear_handler(&self, host_id: HostId) -> Result<bool, SimError> {
        let state = self.host_state(host_id)?;
        if state == HostState::Departed {
            return Err(SimError::HostDeparted(host_id));
        }
        Ok(self.network.clear_handler(host_id, None))
    }

    /// Return the active [`SimPeerTransport`] for a running or sleeping host.
    pub fn host_transport(&self, host_id: HostId) -> Result<SimPeerTransport, SimError> {
        let host = self
            .hosts
            .get(&host_id)
            .ok_or(SimError::UnknownHost(host_id))?;
        match host.state {
            HostState::Running | HostState::Sleeping => Ok(host.transport.clone()),
            HostState::Stopped => Err(SimError::HostNotRunning {
                host_id,
                state: host.state,
            }),
            HostState::Departed => Err(SimError::HostDeparted(host_id)),
        }
    }

    /// Return the resolved [`NetworkProfile`] assigned to `host_id`.
    pub fn host_network_profile(&self, host_id: HostId) -> Result<NetworkProfile, SimError> {
        self.network
            .host_profile(host_id)
            .ok_or(SimError::UnknownHost(host_id))
    }

    /// Return exact per-host integer wire telemetry (`tx_bytes`, `rx_bytes`,
    /// request/stream/circuit/error counts) for `host_id` (ADR 0008).
    pub fn host_network_telemetry(
        &self,
        host_id: HostId,
    ) -> Result<HostNetworkTelemetry, SimError> {
        self.network
            .host_telemetry(host_id)
            .ok_or(SimError::UnknownHost(host_id))
    }

    /// Return a complete snapshot of exact network telemetry across all
    /// simulated hosts (ADR 0008).
    #[must_use]
    pub fn network_telemetry(&self) -> NetworkTelemetrySnapshot {
        self.network.telemetry_snapshot()
    }

    /// Start a fresh observation of this physical slot, including the current
    /// storage usage and any transmission in progress. At most `max_spans`
    /// online periods and upload spans combined are retained for this host.
    pub fn begin_host_activity(&mut self, id: HostId, max_spans: usize) -> Result<(), SimError> {
        let host = self.hosts.get(&id).ok_or(SimError::UnknownHost(id))?;
        let uplink = self
            .network
            .host_uplink(id)
            .ok_or(SimError::UnknownHost(id))?;
        let bps = self.host_network_profile(id)?.access_link().uplink_bps;
        host.store.begin_usage_capture()?;
        uplink.begin_capture(UplinkCapture::new(
            self.now(),
            host.state.is_running(),
            bps,
            max_spans,
        ));
        Ok(())
    }

    /// Stop observation without committing or cancelling in-flight work.
    /// Works after departure. `None` means there was no active observation;
    /// reject [`HostActivity::truncated`] before using the timeline.
    pub fn take_host_activity(&mut self, id: HostId) -> Option<HostActivity> {
        let now = self.now();
        let capture = self.network.host_uplink(id)?.take_capture(now)?;
        Some(capture.finish(now, self.hosts.get(&id)?.store.take_usage_capture()?))
    }

    /// Ordered observations of scoped traffic for the scenario driver only.
    /// Like [`Self::trace_events`], empty in [`TraceMode::FingerprintOnly`].
    #[must_use]
    pub fn scoped_events(&self) -> Vec<ScopedEvent> {
        self.network.scoped_events()
    }

    /// Retain sensitive, in-memory scoped evidence for a bounded trial.
    /// Enable before registering any services. No effect on trace or timing.
    pub fn enable_scoped_capture(&mut self) {
        self.network.enable_scoped_capture();
    }

    /// Drain the evidence after the trial. `None` means capture was disabled.
    /// Do not print or persist the contents.
    pub fn take_scoped_capture(&mut self) -> Option<ScopedCapture> {
        self.network.take_scoped_capture()
    }

    /// Return available outbound concurrency permits for `host_id` (`None` if
    /// uncapped).
    pub fn host_outbound_available_permits(
        &self,
        host_id: HostId,
    ) -> Result<Option<usize>, SimError> {
        self.network
            .host_outbound_available_permits(host_id)
            .ok_or(SimError::UnknownHost(host_id))
    }

    /// Return available inbound concurrency permits for `host_id` (`None` if
    /// uncapped).
    pub fn host_inbound_available_permits(
        &self,
        host_id: HostId,
    ) -> Result<Option<usize>, SimError> {
        self.network
            .host_inbound_available_permits(host_id)
            .ok_or(SimError::UnknownHost(host_id))
    }

    /// Return the number of cached or building simulated Tor circuits across
    /// all peer pairs.
    #[must_use]
    pub fn active_tor_circuit_count(&self) -> usize {
        self.network.active_tor_circuit_count()
    }

    /// Return `true` if `(from, to)` currently holds an unexpired simulated
    /// Tor circuit.
    #[must_use]
    pub fn has_active_tor_circuit(&self, from: HostId, to: HostId) -> bool {
        self.network.has_active_tor_circuit(from, to)
    }

    /// Return the number of currently active in-flight network requests and
    /// open streams across all hosts.
    #[must_use]
    pub fn active_transfer_count(&self) -> usize {
        self.network.active_transfer_count()
    }

    /// Install a symmetric network partition blocking traffic in both
    /// directions between `a` and `b`, immediately collapsing active transfers
    /// and Tor circuits across the cut with `TransportError::Unreachable`.
    pub fn partition_hosts(&mut self, a: HostId, b: HostId) -> Result<(), SimError> {
        if !self.hosts.contains_key(&a) {
            return Err(SimError::UnknownHost(a));
        }
        if !self.hosts.contains_key(&b) {
            return Err(SimError::UnknownHost(b));
        }
        self.network.install_symmetric_partition(a, b);
        Ok(())
    }

    /// Heal a symmetric network partition between `a` and `b`.
    pub fn heal_partition(&mut self, a: HostId, b: HostId) -> Result<(), SimError> {
        if !self.hosts.contains_key(&a) {
            return Err(SimError::UnknownHost(a));
        }
        if !self.hosts.contains_key(&b) {
            return Err(SimError::UnknownHost(b));
        }
        self.network.heal_symmetric_partition(a, b);
        Ok(())
    }

    /// Install a one-way network partition blocking traffic strictly from
    /// `from` to `to` (leaving `to -> from` unaffected).
    pub fn partition_one_way(&mut self, from: HostId, to: HostId) -> Result<(), SimError> {
        if !self.hosts.contains_key(&from) {
            return Err(SimError::UnknownHost(from));
        }
        if !self.hosts.contains_key(&to) {
            return Err(SimError::UnknownHost(to));
        }
        self.network.install_one_way_partition(from, to);
        Ok(())
    }

    /// Heal a one-way network partition from `from` to `to`.
    pub fn heal_one_way_partition(&mut self, from: HostId, to: HostId) -> Result<(), SimError> {
        if !self.hosts.contains_key(&from) {
            return Err(SimError::UnknownHost(from));
        }
        if !self.hosts.contains_key(&to) {
            return Err(SimError::UnknownHost(to));
        }
        self.network.heal_one_way_partition(from, to);
        Ok(())
    }

    /// Install symmetric partitions between every host in `group_a` and every
    /// host in `group_b` (skipping identical host pairs).
    pub fn partition_groups(
        &mut self,
        group_a: &[HostId],
        group_b: &[HostId],
    ) -> Result<(), SimError> {
        for &a in group_a {
            if !self.hosts.contains_key(&a) {
                return Err(SimError::UnknownHost(a));
            }
        }
        for &b in group_b {
            if !self.hosts.contains_key(&b) {
                return Err(SimError::UnknownHost(b));
            }
        }
        for &a in group_a {
            for &b in group_b {
                if a != b {
                    self.network.install_symmetric_partition(a, b);
                }
            }
        }
        Ok(())
    }

    /// Heal all active symmetric and one-way network partitions.
    pub fn heal_all_partitions(&mut self) {
        self.network.heal_all_partitions();
    }

    /// Return `true` if directional traffic from `from` to `to` is currently
    /// partitioned.
    #[must_use]
    pub fn is_partitioned(&self, from: HostId, to: HostId) -> bool {
        self.network.is_partitioned(from, to)
    }

    /// Register a custom pluggable [`NetworkFaultHook`] evaluated at the
    /// simulated `PeerTransport` seam and return its handle ID.
    pub fn add_fault_hook(&mut self, hook: Arc<dyn NetworkFaultHook>) -> u64 {
        self.network.add_fault_hook(hook)
    }

    /// Remove a previously registered [`NetworkFaultHook`] by ID.
    pub fn remove_fault_hook(&mut self, hook_id: u64) -> bool {
        self.network.remove_fault_hook(hook_id)
    }

    /// Queue a one-shot [`SimFaultAction`] matching optional `(from, to, op)`
    /// filters (evaluated in FIFO order).
    pub fn inject_next_fault(
        &mut self,
        from: Option<HostId>,
        to: Option<HostId>,
        op: Option<OperationId>,
        action: SimFaultAction,
    ) {
        self.network.inject_next_fault(from, to, op, action);
    }

    /// Install (or replace) a persistent [`SimFaultAction`] matching optional
    /// `(from, to, op)` filters (most-specific match wins deterministically).
    pub fn set_persistent_fault(
        &mut self,
        from: Option<HostId>,
        to: Option<HostId>,
        op: Option<OperationId>,
        action: SimFaultAction,
    ) {
        self.network.set_persistent_fault(from, to, op, action);
    }

    /// Remove a specific persistent fault rule matching `(from, to, op)`.
    pub fn clear_persistent_fault(
        &mut self,
        from: Option<HostId>,
        to: Option<HostId>,
        op: Option<OperationId>,
    ) -> bool {
        self.network.clear_persistent_fault(from, to, op)
    }

    /// Clear all custom fault hooks, queued one-shot faults, and persistent
    /// fault rules.
    pub fn clear_faults(&mut self) {
        self.network.clear_faults();
    }

    /// Stop `host_id` gracefully: synchronously shut down its [`TaskGroup`],
    /// flush all volatile storage writes to crash-durable state, and leave the
    /// host in [`HostState::Stopped`] ready for [`Self::restart_host`].
    ///
    /// If `flush` fails, the host still transitions to [`HostState::Stopped`]
    /// and discards any unflushed volatile mutations so a subsequent
    /// [`Self::restart_host`] observes only the last durable snapshot.
    pub fn graceful_stop_host(&mut self, host_id: HostId) -> Result<(), SimError> {
        let state = self.host_state(host_id)?;
        match state {
            HostState::Departed => return Err(SimError::HostDeparted(host_id)),
            HostState::Stopped => return Ok(()),
            HostState::Running | HostState::Sleeping => {}
        }

        self.stop_host_tasks(host_id);
        self.network.on_host_stopped(host_id);

        let store = self
            .hosts
            .get(&host_id)
            .expect("validated host must exist")
            .store
            .clone();
        let flush_res = store.flush_sync();

        let host = self
            .hosts
            .get_mut(&host_id)
            .expect("validated host must exist");
        host.state = HostState::Stopped;
        if flush_res.is_err() {
            let _ = host.store.crash_recover();
        }

        let durable_bytes = flush_res?;
        self.core.record_trace(
            Some(host_id),
            TraceEventKind::HostGracefulStop,
            format!("durable_bytes={durable_bytes}"),
        );
        Ok(())
    }

    /// Perform an atomic **graceful restart** of `host_id` (ADR 0005):
    /// synchronously stop all tasks, flush volatile storage to durable state,
    /// and restart on durable state with a fresh [`TaskGroup`] and incremented
    /// boot generation.
    ///
    /// If `flush` fails, the host transitions to [`HostState::Stopped`] and
    /// discards any unflushed volatile mutations so a subsequent
    /// [`Self::restart_host`] observes only the last durable snapshot.
    pub fn graceful_restart_host(&mut self, host_id: HostId) -> Result<HostContext, SimError> {
        let state = self.host_state(host_id)?;
        match state {
            HostState::Departed => return Err(SimError::HostDeparted(host_id)),
            HostState::Stopped => {
                return Err(SimError::InvalidHostTransition {
                    host_id,
                    from: state,
                    action: "graceful_restart_host",
                });
            }
            HostState::Running | HostState::Sleeping => {}
        }

        self.stop_host_tasks(host_id);
        self.network.on_host_stopped(host_id);

        let store = self
            .hosts
            .get(&host_id)
            .expect("validated host must exist")
            .store
            .clone();
        let durable_bytes = match store.flush_sync() {
            Ok(bytes) => bytes,
            Err(err) => {
                if let Some(host) = self.hosts.get_mut(&host_id) {
                    host.state = HostState::Stopped;
                    let _ = host.store.crash_recover();
                }
                return Err(SimError::Store(err));
            }
        };

        let ctx = self.boot_stopped_host_inner(host_id)?;
        self.core.record_trace(
            Some(host_id),
            TraceEventKind::HostGracefulRestart,
            format!(
                "boot_gen={} durable_bytes={durable_bytes}",
                ctx.boot_generation()
            ),
        );
        Ok(ctx)
    }

    /// Perform an **abrupt crash** of `host_id` (ADR 0005): synchronously drop
    /// its [`TaskGroup`] (cancelling every pending future, timer, permit, and
    /// waiter immediately with zero ghost wakeups), discard all unflushed
    /// volatile storage mutations, and recover strictly from the last flushed
    /// durable snapshot in [`HostState::Stopped`].
    pub fn crash_host(&mut self, host_id: HostId) -> Result<(), SimError> {
        let state = self.host_state(host_id)?;
        if state == HostState::Departed {
            return Err(SimError::HostDeparted(host_id));
        }

        self.stop_host_tasks(host_id);
        self.network.on_host_stopped(host_id);

        let summary = {
            let host = self
                .hosts
                .get_mut(&host_id)
                .expect("validated host must exist");
            host.state = HostState::Stopped;
            host.store.crash_recover()
        };

        self.core.record_trace(
            Some(host_id),
            TraceEventKind::HostAbruptCrash,
            format!(
                "discarded_volatile_bytes={} surviving_durable_bytes={} had_unflushed={}",
                summary.discarded_volatile_bytes,
                summary.surviving_durable_bytes,
                summary.had_unflushed_changes
            ),
        );
        Ok(())
    }

    /// Restart a [`HostState::Stopped`] host on its recovered durable
    /// [`SimLocalStore`] with a fresh [`TaskGroup`] and incremented boot
    /// generation.
    pub fn restart_host(&mut self, host_id: HostId) -> Result<HostContext, SimError> {
        let state = self.host_state(host_id)?;
        match state {
            HostState::Departed => return Err(SimError::HostDeparted(host_id)),
            HostState::Stopped => {}
            HostState::Running | HostState::Sleeping => {
                return Err(SimError::InvalidHostTransition {
                    host_id,
                    from: state,
                    action: "restart_host",
                });
            }
        }

        let ctx = self.boot_stopped_host_inner(host_id)?;
        let durable_bytes = ctx.store().usage_snapshot().durable_bytes();
        self.core.record_trace(
            Some(host_id),
            TraceEventKind::HostRestarted,
            format!(
                "boot_gen={} durable_bytes={durable_bytes}",
                ctx.boot_generation()
            ),
        );
        Ok(ctx)
    }

    /// Convenience helper combining [`Self::crash_host`] and
    /// [`Self::restart_host`] at the current virtual instant.
    pub fn crash_and_restart_host(&mut self, host_id: HostId) -> Result<HostContext, SimError> {
        self.crash_host(host_id)?;
        self.restart_host(host_id)
    }

    /// Put `host_id` into **laptop sleep** (ADR 0005): freeze all tasks and
    /// pending timers and drop peer reachability while keeping all in-memory
    /// state and volatile/durable storage intact until [`Self::wake_host`].
    pub fn sleep_host(&mut self, host_id: HostId) -> Result<(), SimError> {
        let state = self.host_state(host_id)?;
        match state {
            HostState::Departed => return Err(SimError::HostDeparted(host_id)),
            HostState::Running => {}
            HostState::Sleeping | HostState::Stopped => {
                return Err(SimError::InvalidHostTransition {
                    host_id,
                    from: state,
                    action: "sleep_host",
                });
            }
        }

        self.core.sleep_host(host_id);
        self.network.on_host_slept(host_id);
        let host = self
            .hosts
            .get_mut(&host_id)
            .expect("validated host must exist");
        host.state = HostState::Sleeping;
        self.core.record_trace(
            Some(host_id),
            TraceEventKind::HostSlept,
            format!("boot_gen={}", host.boot_generation),
        );
        Ok(())
    }

    /// Wake `host_id` from **laptop sleep** (ADR 0005): restore reachability,
    /// resume frozen tasks, and fire any timers that expired while asleep.
    pub fn wake_host(&mut self, host_id: HostId) -> Result<(), SimError> {
        let state = self.host_state(host_id)?;
        match state {
            HostState::Departed => return Err(SimError::HostDeparted(host_id)),
            HostState::Sleeping => {}
            HostState::Running | HostState::Stopped => {
                return Err(SimError::InvalidHostTransition {
                    host_id,
                    from: state,
                    action: "wake_host",
                });
            }
        }

        let boot_gen = {
            let host = self
                .hosts
                .get_mut(&host_id)
                .expect("validated host must exist");
            host.state = HostState::Running;
            host.boot_generation
        };
        self.network.on_host_woke(host_id);
        self.core.record_trace(
            Some(host_id),
            TraceEventKind::HostWoke,
            format!("boot_gen={boot_gen}"),
        );
        self.core.wake_host(host_id);
        Ok(())
    }

    /// Permanently remove `host_id` from the network (**permanent departure**,
    /// ADR 0005): synchronously cancel its [`TaskGroup`] and timers with zero
    /// ghost wakeups, erase all durable and volatile storage forever, and mark
    /// the host permanently departed.
    pub fn depart_host(&mut self, host_id: HostId) -> Result<(), SimError> {
        let state = self.host_state(host_id)?;
        if state == HostState::Departed {
            return Err(SimError::HostDeparted(host_id));
        }

        self.stop_host_tasks(host_id);
        self.network.on_host_departed(host_id);

        let host = self
            .hosts
            .get_mut(&host_id)
            .expect("validated host must exist");
        host.state = HostState::Departed;
        host.store.destroy_permanently();

        self.core.record_trace(
            Some(host_id),
            TraceEventKind::HostDeparted,
            format!("peer_id={}", host.peer_id),
        );
        Ok(())
    }

    /// Schedule a scenario action with `&mut Simulator` access at exact
    /// monotonic timestamp `at`.
    pub fn schedule_action_at<F>(&mut self, at: InstantNs, action: F) -> Result<EventId, SimError>
    where
        F: FnOnce(&mut Simulator) + Send + 'static,
    {
        let event_id = self.core.schedule_action_at(at)?;
        self.actions.insert(event_id, Box::new(action));
        Ok(event_id)
    }

    /// Schedule a scenario action with `&mut Simulator` access after `delay`
    /// from [`Self::now`].
    pub fn schedule_action_after<F>(&mut self, delay: DurationNs, action: F) -> EventId
    where
        F: FnOnce(&mut Simulator) + Send + 'static,
    {
        let at = self.now().saturating_add(delay);
        self.schedule_action_at(at, action)
            .expect("saturating_add(delay) is never earlier than now")
    }

    /// Cancel a previously scheduled scenario action by [`EventId`].
    pub fn cancel_action(&mut self, event_id: EventId) -> bool {
        let removed_core = self.core.cancel_action(event_id);
        let removed_local = self.actions.remove(&event_id).is_some();
        removed_core || removed_local
    }

    /// Record a custom structured event in the ordered trace log at the
    /// current monotonic simulation timestamp.
    pub fn record_trace(
        &self,
        host_id: Option<HostId>,
        kind: TraceEventKind,
        detail: impl Into<String>,
    ) {
        self.core.record_trace(host_id, kind, detail);
    }

    /// Return the earliest scheduled event timestamp, if any.
    #[must_use]
    pub fn next_event_time(&self) -> Option<InstantNs> {
        self.core.next_event_time()
    }

    /// Return the number of events currently pending in the discrete-event
    /// queue.
    #[must_use]
    pub fn pending_events(&self) -> usize {
        self.core.pending_events()
    }

    /// Return the total number of registered pending timers across all hosts
    /// and the scenario clock.
    #[must_use]
    pub fn pending_timers(&self) -> usize {
        self.core.pending_timers()
    }

    /// Return the total number of active tasks across all hosts and the
    /// scenario task group.
    #[must_use]
    pub fn active_tasks(&self) -> usize {
        self.core.active_tasks()
    }

    /// Return the total number of discrete events executed so far.
    #[must_use]
    pub fn total_steps(&self) -> u64 {
        self.core.total_steps()
    }

    /// Execute at most one next discrete event from the queue, jumping virtual
    /// time directly to that event's timestamp if earlier than the event.
    ///
    /// Returns `Ok(true)` if an event ran, `Ok(false)` if the queue is empty.
    pub fn step(&mut self) -> Result<bool, SimError> {
        self.step_with_limit(None)
    }

    /// Execute all events ready at the current monotonic instant `self.now()`
    /// without advancing virtual time.
    ///
    /// Returns the number of events executed.
    pub fn run_until_stalled(&mut self) -> Result<u64, SimError> {
        let now = self.now();
        let mut ran = 0u64;
        while self.step_with_limit(Some(now))? {
            ran += 1;
        }
        Ok(ran)
    }

    /// Execute all scheduled events until the discrete-event queue is empty,
    /// jumping instantly across idle gaps between events.
    ///
    /// Returns the number of events executed in this call.
    pub fn run_until_idle(&mut self) -> Result<u64, SimError> {
        let mut ran = 0u64;
        while self.step()? {
            ran += 1;
        }
        Ok(ran)
    }

    /// Execute all events scheduled at or before `deadline`, then advance the
    /// virtual clock to `deadline` (instant idle jump over any trailing gap).
    ///
    /// Returns the number of events executed.
    ///
    /// # Errors
    ///
    /// Returns [`SimError::TimeMovedBackwards`] if `deadline < self.now()`.
    pub fn run_until(&mut self, deadline: InstantNs) -> Result<u64, SimError> {
        if deadline < self.now() {
            return Err(SimError::TimeMovedBackwards {
                current: self.now(),
                requested: deadline,
            });
        }
        let mut ran = 0u64;
        while self.step_with_limit(Some(deadline))? {
            ran += 1;
        }
        self.core.advance_clock_to(deadline)?;
        Ok(ran)
    }

    /// Execute all events scheduled strictly before `deadline`, then advance
    /// the virtual clock to `deadline` without executing events scheduled at
    /// `deadline`.
    ///
    /// Enables exact measurement-window boundary snapshots (such as `t_warm`)
    /// without injecting extra events or perturbing tie-breaking or trace
    /// fingerprints.
    ///
    /// # Errors
    ///
    /// Returns [`SimError::TimeMovedBackwards`] if `deadline < self.now()`.
    pub fn run_before(&mut self, deadline: InstantNs) -> Result<u64, SimError> {
        if deadline < self.now() {
            return Err(SimError::TimeMovedBackwards {
                current: self.now(),
                requested: deadline,
            });
        }
        let mut ran = 0u64;
        if let Some(prev_ns) = deadline.as_nanos().checked_sub(1) {
            let exclusive_limit = InstantNs::from_nanos(prev_ns);
            while self.step_with_limit(Some(exclusive_limit))? {
                ran += 1;
            }
        }
        self.core.advance_clock_to(deadline)?;
        Ok(ran)
    }

    /// Execute all events within `duration` from [`Self::now`] and advance the
    /// virtual clock by `duration`.
    pub fn run_for(&mut self, duration: DurationNs) -> Result<u64, SimError> {
        let target = self.now().saturating_add(duration);
        self.run_until(target)
    }

    /// Spawn `future` onto the scenario task group and drive the simulator
    /// until `future` produces its output.
    ///
    /// On any unsuccessful exit (such as [`SimError::Stalled`] or
    /// [`SimError::StepLimitExceeded`]), the spawned scenario task is
    /// synchronously aborted so it leaves behind no active tasks, pending
    /// timers, or channel/semaphore waiters.
    ///
    /// # Errors
    ///
    /// Returns [`SimError::Stalled`] if the discrete-event queue empties
    /// before `future` completes, or propagates [`SimError::StepLimitExceeded`].
    pub fn block_on<F>(&mut self, future: F) -> Result<F::Output, SimError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        struct AbortOnDrop(Option<TaskHandle<()>>);

        impl AbortOnDrop {
            fn disarm(&mut self) {
                self.0 = None;
            }
        }

        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                if let Some(handle) = self.0.take() {
                    handle.abort();
                }
            }
        }

        let result_slot: Arc<Mutex<Option<F::Output>>> = Arc::new(Mutex::new(None));
        let slot_for_task = Arc::clone(&result_slot);
        let handle = self.spawn_scenario(async move {
            let output = future.await;
            *slot_for_task.lock().expect("block_on result lock poisoned") = Some(output);
        })?;
        let mut abort_guard = AbortOnDrop(Some(handle));

        loop {
            if let Some(output) = result_slot
                .lock()
                .expect("block_on result lock poisoned")
                .take()
            {
                abort_guard.disarm();
                return Ok(output);
            }
            if !self.step()? {
                if let Some(output) = result_slot
                    .lock()
                    .expect("block_on result lock poisoned")
                    .take()
                {
                    abort_guard.disarm();
                    return Ok(output);
                }
                return Err(SimError::Stalled);
            }
        }
    }

    /// Return the total number of structured trace events recorded so far.
    #[must_use]
    pub fn trace_len(&self) -> u64 {
        self.core.trace_len()
    }

    /// Return a cloned snapshot of all retained [`TraceEvent`] entries (empty
    /// when configured with [`TraceMode::FingerprintOnly`]).
    #[must_use]
    pub fn trace_events(&self) -> Vec<TraceEvent> {
        self.core.trace_events()
    }

    /// Return the canonical deterministic SHA-256 [`TraceFingerprint`] over
    /// all trace events recorded so far.
    #[must_use]
    pub fn trace_fingerprint(&self) -> TraceFingerprint {
        self.core.trace_fingerprint()
    }

    fn step_with_limit(&mut self, limit: Option<InstantNs>) -> Result<bool, SimError> {
        loop {
            match self.core.pop_next_work(limit)? {
                PoppedWork::Empty | PoppedWork::BeyondLimit => return Ok(false),
                PoppedWork::Skipped => continue,
                PoppedWork::PollTask { task_id, future } => {
                    self.core.poll_task(task_id, future);
                    return Ok(true);
                }
                PoppedWork::Wake(waker) => {
                    waker.wake();
                    return Ok(true);
                }
                PoppedWork::Callback(callback) => {
                    callback();
                    return Ok(true);
                }
                PoppedWork::Action(event_id) => {
                    if let Some(action) = self.actions.remove(&event_id) {
                        action(self);
                    }
                    return Ok(true);
                }
            }
        }
    }

    fn stop_host_tasks(&mut self, host_id: HostId) {
        self.core.mark_host_stopped(host_id);
        let old_group = self
            .hosts
            .get_mut(&host_id)
            .and_then(|host| host.task_group.take());
        if let Some(group) = old_group {
            group.shutdown();
            drop(group);
        }
        self.core.purge_host_state(host_id);
    }

    fn boot_stopped_host_inner(&mut self, host_id: HostId) -> Result<HostContext, SimError> {
        let host = self
            .hosts
            .get_mut(&host_id)
            .expect("validated host must exist");
        // Guarantee every boot starts strictly from the last flushed durable
        // snapshot even if a prior shutdown failed to flush.
        let _ = host.store.crash_recover();
        let next_gen = host
            .boot_generation
            .checked_add(1)
            .expect("host boot generation counter exhausted");
        host.boot_generation = next_gen;
        self.core.register_host(host_id, next_gen);

        let owner = Some((host_id, next_gen));
        host.boot_rng = Arc::new(host.rng.derive_scope(&format!("boot-{next_gen}")));
        host.clock = SimClock::new(Arc::clone(&self.core), owner);
        let spawner: Arc<dyn TaskSpawner> =
            Arc::new(SimTaskSpawner::new(Arc::clone(&self.core), owner));
        let task_group = TaskGroup::new(spawner);
        let host_cancel = task_group.cancellation_token();
        self.network
            .on_host_restarted(host_id, next_gen, host_cancel.clone());
        host.transport = SimPeerTransport::new(
            host_id,
            next_gen,
            host.clock.clone(),
            host_cancel,
            Arc::clone(&self.network),
        );
        host.task_group = Some(task_group);
        host.state = HostState::Running;
        host.build_context()
    }
}

impl Drop for Simulator {
    fn drop(&mut self) {
        self.actions.clear();
        self.network.shutdown_scoped();
        for host in self.hosts.values_mut() {
            if let Some(group) = host.task_group.take() {
                group.shutdown();
                drop(group);
            }
        }
        self.scenario_tasks.shutdown();
        self.core.shutdown_all();
    }
}
