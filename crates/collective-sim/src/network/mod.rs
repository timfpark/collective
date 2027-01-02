//! Deterministic discrete-event simulated network layer implementing
//! [`PeerTransport`](collective_transport::PeerTransport) and [`PeerHandler`]
//! dispatch over directional bandwidth queues, NAT reachability modes, 6-hop
//! Tor circuits, partitions, pluggable fault hooks, and exact wire telemetry
//! (ADRs 0005, 0006, and 0008).

mod delivery;
pub mod fault;
pub mod profile;
pub mod queue;
mod scoped;
mod stream;
pub mod telemetry;
mod tor;
mod transfer;
mod transport;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock};

use collective_runtime::{CancellationToken, ChaCha20Rng, ChaCha20RngSource, Semaphore};
use collective_transport::{OperationId, PeerHandler, PeerId, ReachabilityMode};

use crate::executor::{SimCore, SimScheduler};
use crate::host::{HostId, HostState};
use crate::trace::{TraceEventKind, TraceMode};

use self::fault::FaultRegistry;
use self::queue::HostLinkQueues;
use self::scoped::ScopedNetwork;
use self::tor::{CircuitKey, TorCircuit};
use self::transfer::{ActiveTransfer, DisconnectedTransfer, HostNetEntry};

pub use fault::{FaultCallContext, FaultDecision, NetworkFaultHook, SimFaultAction};
pub use profile::{
    DEFAULT_JITTER_QUANTUM, DropRate, LinkProfile, NetworkProfile, TorCircuitProfile,
    bytes_per_sec, gbps, mbps, serialization_delay_ns, serialized_bytes_in,
};
pub use scoped::{
    CircuitAction, ScopedCapture, ScopedEvent, ScopedEventKind, ScopedFrame, ScopedFrameKind,
    ScopedLookup,
};
pub use telemetry::{
    HostNetworkTelemetry, NetworkTelemetrySnapshot, OperationWireTelemetry, OutboundWireCounter,
    RequestWireMeter, RequestWireSnapshot,
};
pub use transport::SimPeerTransport;

struct SimNetworkState {
    next_call_id: u64,
    next_transfer_id: u64,
    next_circuit_id: u64,
    next_rx_id: u64,
    jitter_rng: ChaCha20Rng,
    drop_rng: ChaCha20Rng,
    tor_rng: ChaCha20Rng,
    hosts: BTreeMap<HostId, HostNetEntry>,
    peer_to_host: BTreeMap<PeerId, HostId>,
    partitions: BTreeSet<(HostId, HostId)>,
    active_transfers: BTreeMap<u64, ActiveTransfer>,
    tor_circuits: BTreeMap<CircuitKey, Arc<TorCircuit>>,
    scoped: ScopedNetwork,
    faults: FaultRegistry,
}

/// Shared discrete-event simulated network owned by [`crate::Simulator`].
pub(crate) struct SimNetwork {
    core: Arc<SimCore>,
    scheduler: SimScheduler,
    state: Mutex<SimNetworkState>,
    scoped_events: Option<Mutex<Vec<ScopedEvent>>>,
    scoped_capture: OnceLock<Mutex<ScopedCapture>>,
}

/// Host registration parameters passed from [`crate::Simulator`] to
/// [`SimNetwork`].
pub(crate) struct RegisterHostNet {
    pub(crate) host_id: HostId,
    pub(crate) peer_id: PeerId,
    pub(crate) reachability: ReachabilityMode,
    pub(crate) profile: NetworkProfile,
    pub(crate) max_request_bytes: usize,
    pub(crate) max_concurrent_outbound: Option<usize>,
    pub(crate) max_concurrent_inbound: Option<usize>,
    pub(crate) boot_generation: u64,
    pub(crate) host_cancel: CancellationToken,
}

impl SimNetwork {
    pub(crate) fn new(
        seed: u64,
        core: Arc<SimCore>,
        scheduler: SimScheduler,
        trace_mode: TraceMode,
    ) -> Arc<Self> {
        let root_rng = ChaCha20RngSource::new(seed);
        let net_scope = root_rng.derive_scope("sim-network");
        let jitter_rng = net_scope.derive_chacha("jitter");
        let drop_rng = net_scope.derive_chacha("drops");
        let tor_rng = net_scope.derive_chacha("tor-circuits");

        Arc::new(Self {
            core,
            scheduler,
            scoped_events: (trace_mode == TraceMode::Full).then(Mutex::default),
            scoped_capture: OnceLock::new(),
            state: Mutex::new(SimNetworkState {
                next_call_id: 0,
                next_transfer_id: 0,
                next_circuit_id: 0,
                next_rx_id: 0,
                jitter_rng,
                drop_rng,
                tor_rng,
                hosts: BTreeMap::new(),
                peer_to_host: BTreeMap::new(),
                partitions: BTreeSet::new(),
                active_transfers: BTreeMap::new(),
                tor_circuits: BTreeMap::new(),
                scoped: ScopedNetwork::new(net_scope.derive_chacha("session-bindings")),
                faults: FaultRegistry::default(),
            }),
        })
    }

    pub(crate) fn register_host(&self, params: RegisterHostNet) {
        let queues = HostLinkQueues::new(self.scheduler.clone());
        let outbound_sem = params
            .max_concurrent_outbound
            .map(|n| Arc::new(Semaphore::new(n)));
        let inbound_sem = params
            .max_concurrent_inbound
            .map(|n| Arc::new(Semaphore::new(n)));

        let mut state = self.state.lock().expect("sim network lock poisoned");
        state
            .peer_to_host
            .insert(params.peer_id.clone(), params.host_id);
        state.hosts.insert(
            params.host_id,
            HostNetEntry {
                peer_id: params.peer_id,
                reachability: params.reachability,
                profile: params.profile,
                max_request_bytes: params.max_request_bytes,
                max_concurrent_outbound: params.max_concurrent_outbound,
                max_concurrent_inbound: params.max_concurrent_inbound,
                state: HostState::Running,
                boot_generation: params.boot_generation,
                host_cancel: params.host_cancel,
                queues,
                outbound_sem,
                inbound_sem,
                handler: None,
                telemetry: HostNetworkTelemetry::default(),
                unscoped_rx_by_op: BTreeMap::new(),
                active_rx: BTreeMap::new(),
            },
        );
    }

    pub(crate) fn register_handler(
        &self,
        host_id: HostId,
        expected_boot_generation: Option<u64>,
        handler: Arc<dyn PeerHandler>,
    ) -> bool {
        let old_handler = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let Some(entry) = state.hosts.get_mut(&host_id) else {
                return false;
            };
            if matches!(entry.state, HostState::Stopped | HostState::Departed) {
                return false;
            }
            if let Some(expected) = expected_boot_generation
                && entry.boot_generation != expected
            {
                return false;
            }
            let boot_gen = entry.boot_generation;
            let old = entry.handler.replace(handler);
            drop(state);
            self.core.record_trace(
                Some(host_id),
                TraceEventKind::NetHandlerRegistered,
                format!("boot_gen={boot_gen}"),
            );
            old
        };
        drop(old_handler);
        true
    }

    pub(crate) fn clear_handler(
        &self,
        host_id: HostId,
        expected_boot_generation: Option<u64>,
    ) -> bool {
        let old_handler = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let Some(entry) = state.hosts.get_mut(&host_id) else {
                return false;
            };
            if let Some(expected) = expected_boot_generation
                && entry.boot_generation != expected
            {
                return false;
            }
            let boot_gen = entry.boot_generation;
            let old = entry.handler.take();
            if old.is_some() {
                drop(state);
                self.core.record_trace(
                    Some(host_id),
                    TraceEventKind::NetHandlerCleared,
                    format!("boot_gen={boot_gen}"),
                );
            }
            old
        };
        let existed = old_handler.is_some();
        drop(old_handler);
        existed
    }

    pub(crate) fn on_host_slept(&self, host_id: HostId) {
        self.mark_host_offline_inner(host_id, HostState::Sleeping, false, "host_slept");
    }

    pub(crate) fn on_host_woke(&self, host_id: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(entry) = state.hosts.get_mut(&host_id) {
            entry.state = HostState::Running;
            entry.queues.uplink.set_online(true);
        }
    }

    pub(crate) fn on_host_stopped(&self, host_id: HostId) {
        self.mark_host_offline_inner(host_id, HostState::Stopped, true, "host_stopped");
    }

    pub(crate) fn on_host_departed(&self, host_id: HostId) {
        self.mark_host_offline_inner(host_id, HostState::Departed, true, "host_departed");
    }

    pub(crate) fn on_host_restarted(
        &self,
        host_id: HostId,
        boot_generation: u64,
        host_cancel: CancellationToken,
    ) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(entry) = state.hosts.get_mut(&host_id) {
            entry.state = HostState::Running;
            entry.queues.uplink.set_online(true);
            entry.boot_generation = boot_generation;
            entry.host_cancel = host_cancel;
            entry.handler = None;
            entry.outbound_sem = entry
                .max_concurrent_outbound
                .map(|n| Arc::new(Semaphore::new(n)));
            entry.inbound_sem = entry
                .max_concurrent_inbound
                .map(|n| Arc::new(Semaphore::new(n)));
        }
    }

    fn take_matching_transfers_locked(
        state: &mut SimNetworkState,
        mut pred: impl FnMut(&ActiveTransfer) -> bool,
    ) -> Vec<DisconnectedTransfer> {
        let ids: Vec<u64> = state
            .active_transfers
            .iter()
            .filter_map(|(&id, transfer)| pred(transfer).then_some(id))
            .collect();
        let mut disconnected = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(transfer) = state.active_transfers.remove(&id) {
                disconnected.push(DisconnectedTransfer {
                    disconnect: transfer.disconnect,
                    lease: transfer.lease,
                });
            }
        }
        disconnected
    }

    fn disconnect_transfers_outside_lock(disconnected: Vec<DisconnectedTransfer>) {
        for item in disconnected {
            item.lease.release_all();
            item.disconnect.cancel();
        }
    }

    fn mark_host_offline_inner(
        &self,
        host_id: HostId,
        new_state: HostState,
        clear_handler: bool,
        reason: &'static str,
    ) {
        self.disconnect_sessions(|a, b| a == host_id || b == host_id);
        if clear_handler {
            self.remove_services(host_id);
        }
        let (dropped_handler, disconnected, cancelled_events, wake_waiters) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let dropped_handler = if let Some(entry) = state.hosts.get_mut(&host_id) {
                entry.state = new_state;
                entry.queues.uplink.set_online(false);
                if clear_handler {
                    entry.handler.take()
                } else {
                    None
                }
            } else {
                None
            };

            let disconnected = Self::take_matching_transfers_locked(&mut state, |t| {
                t.from == host_id || t.to == host_id
            });

            let circuit_keys: Vec<_> = state
                .tor_circuits
                .keys()
                .copied()
                .filter(|&(a, b, _)| a == host_id || b == host_id)
                .collect();

            let mut cancelled_events = Vec::new();
            let mut wake_waiters = Vec::new();
            for key in circuit_keys {
                if let Some(circuit) = state.tor_circuits.remove(&key) {
                    self.close_circuit_locked(
                        &mut state,
                        &circuit,
                        reason,
                        &mut cancelled_events,
                        &mut wake_waiters,
                    );
                }
            }

            (
                dropped_handler,
                disconnected,
                cancelled_events,
                wake_waiters,
            )
        };

        drop(dropped_handler);
        for event_id in cancelled_events {
            let _ = self.scheduler.cancel_event(event_id);
        }
        for waker in wake_waiters {
            waker.wake();
        }
        Self::disconnect_transfers_outside_lock(disconnected);
    }

    // -----------------------------------------------------------------------
    // Partitions
    // -----------------------------------------------------------------------

    pub(crate) fn install_one_way_partition(&self, from: HostId, to: HostId) {
        self.disconnect_sessions(|a, b| (a == from && b == to) || (a == to && b == from));
        let (inserted, disconnected, cancelled_events, wake_waiters) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let inserted = state.partitions.insert((from, to));

            // Interrupt only transfers currently traversing the blocked
            // direction `(from -> to)` (or bidirectional Tor circuit setup),
            // allowing opposite-direction traffic (e.g. `to -> from` forward
            // requests) to continue reaching the target handler before failing
            // on the blocked return leg.
            let disconnected = Self::take_matching_transfers_locked(&mut state, |t| {
                t.traverses_direction(from, to)
            });

            let mut cancelled_events = Vec::new();
            let mut wake_waiters = Vec::new();
            for pair in [(from, to, None), (to, from, None)] {
                if let Some(circuit) = state.tor_circuits.remove(&pair) {
                    if circuit.should_close_on_one_way_partition() {
                        self.close_circuit_locked(
                            &mut state,
                            &circuit,
                            "partitioned",
                            &mut cancelled_events,
                            &mut wake_waiters,
                        );
                    } else {
                        self.retire_circuit_locked(&mut state, &circuit, "partitioned");
                    }
                }
            }

            (inserted, disconnected, cancelled_events, wake_waiters)
        };

        if inserted {
            self.core.record_trace(
                Some(from),
                TraceEventKind::NetPartitionInstalled,
                format!("from={from} to={to} mode=one_way"),
            );
        }
        for event_id in cancelled_events {
            let _ = self.scheduler.cancel_event(event_id);
        }
        for waker in wake_waiters {
            waker.wake();
        }
        Self::disconnect_transfers_outside_lock(disconnected);
    }

    pub(crate) fn install_symmetric_partition(&self, a: HostId, b: HostId) {
        self.disconnect_sessions(|x, y| (x == a && y == b) || (x == b && y == a));
        let (inserted_any, disconnected, cancelled_events, wake_waiters) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let i1 = state.partitions.insert((a, b));
            let i2 = state.partitions.insert((b, a));

            let disconnected = Self::take_matching_transfers_locked(&mut state, |t| {
                (t.from == a && t.to == b) || (t.from == b && t.to == a)
            });

            let mut cancelled_events = Vec::new();
            let mut wake_waiters = Vec::new();
            for pair in [(a, b, None), (b, a, None)] {
                if let Some(circuit) = state.tor_circuits.remove(&pair) {
                    self.close_circuit_locked(
                        &mut state,
                        &circuit,
                        "partitioned",
                        &mut cancelled_events,
                        &mut wake_waiters,
                    );
                }
            }

            (i1 || i2, disconnected, cancelled_events, wake_waiters)
        };

        if inserted_any {
            self.core.record_trace(
                None,
                TraceEventKind::NetPartitionInstalled,
                format!("a={a} b={b} mode=symmetric"),
            );
        }
        for event_id in cancelled_events {
            let _ = self.scheduler.cancel_event(event_id);
        }
        for waker in wake_waiters {
            waker.wake();
        }
        Self::disconnect_transfers_outside_lock(disconnected);
    }

    pub(crate) fn heal_one_way_partition(&self, from: HostId, to: HostId) {
        let removed = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            state.partitions.remove(&(from, to))
        };
        if removed {
            self.core.record_trace(
                Some(from),
                TraceEventKind::NetPartitionHealed,
                format!("from={from} to={to} mode=one_way"),
            );
        }
    }

    pub(crate) fn heal_symmetric_partition(&self, a: HostId, b: HostId) {
        let removed_any = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let r1 = state.partitions.remove(&(a, b));
            let r2 = state.partitions.remove(&(b, a));
            r1 || r2
        };
        if removed_any {
            self.core.record_trace(
                None,
                TraceEventKind::NetPartitionHealed,
                format!("a={a} b={b} mode=symmetric"),
            );
        }
    }

    pub(crate) fn heal_all_partitions(&self) {
        let cleared = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let count = state.partitions.len();
            state.partitions.clear();
            count
        };
        if cleared > 0 {
            self.core.record_trace(
                None,
                TraceEventKind::NetPartitionHealed,
                format!("cleared={cleared} mode=all"),
            );
        }
    }

    pub(crate) fn is_partitioned(&self, from: HostId, to: HostId) -> bool {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .partitions
            .contains(&(from, to))
    }

    // -----------------------------------------------------------------------
    // Fault hooks & rules
    // -----------------------------------------------------------------------

    pub(crate) fn add_fault_hook(&self, hook: Arc<dyn NetworkFaultHook>) -> u64 {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .faults
            .add_hook(hook)
    }

    pub(crate) fn remove_fault_hook(&self, hook_id: u64) -> bool {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .faults
            .remove_hook(hook_id)
    }

    pub(crate) fn inject_next_fault(
        &self,
        from: Option<HostId>,
        to: Option<HostId>,
        op: Option<OperationId>,
        action: SimFaultAction,
    ) {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .faults
            .inject_next(from, to, op, action);
    }

    pub(crate) fn set_persistent_fault(
        &self,
        from: Option<HostId>,
        to: Option<HostId>,
        op: Option<OperationId>,
        action: SimFaultAction,
    ) {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .faults
            .set_persistent(from, to, op, action);
    }

    pub(crate) fn clear_persistent_fault(
        &self,
        from: Option<HostId>,
        to: Option<HostId>,
        op: Option<OperationId>,
    ) -> bool {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .faults
            .clear_persistent(from, to, op)
    }

    pub(crate) fn clear_faults(&self) {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .faults
            .clear_all();
    }

    // -----------------------------------------------------------------------
    // Telemetry & inspection queries
    // -----------------------------------------------------------------------

    pub(crate) fn host_profile(&self, host_id: HostId) -> Option<NetworkProfile> {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .hosts
            .get(&host_id)
            .map(|h| h.profile)
    }

    pub(crate) fn host_uplink(&self, host_id: HostId) -> Option<Arc<queue::LinkQueue>> {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .hosts
            .get(&host_id)
            .map(|h| Arc::clone(&h.queues.uplink))
    }

    pub(crate) fn host_telemetry(&self, host_id: HostId) -> Option<HostNetworkTelemetry> {
        let now = self.scheduler.now();
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .hosts
            .get(&host_id)
            .map(|h| h.telemetry_at(now))
    }

    pub(crate) fn host_unscoped_per_operation_telemetry(
        &self,
        host_id: HostId,
    ) -> Option<BTreeMap<OperationId, OperationWireTelemetry>> {
        let now = self.scheduler.now();
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .hosts
            .get(&host_id)
            .map(|h| h.unscoped_per_operation_at(now))
    }

    pub(crate) fn telemetry_snapshot(&self) -> NetworkTelemetrySnapshot {
        let now = self.scheduler.now();
        let state = self.state.lock().expect("sim network lock poisoned");
        let per_host = state
            .hosts
            .iter()
            .map(|(&id, entry)| (id, entry.telemetry_at(now)))
            .collect();
        NetworkTelemetrySnapshot { per_host }
    }

    pub(crate) fn host_outbound_available_permits(&self, host_id: HostId) -> Option<Option<usize>> {
        let state = self.state.lock().expect("sim network lock poisoned");
        state
            .hosts
            .get(&host_id)
            .map(|h| h.outbound_sem.as_ref().map(|s| s.available_permits()))
    }

    pub(crate) fn host_inbound_available_permits(&self, host_id: HostId) -> Option<Option<usize>> {
        let state = self.state.lock().expect("sim network lock poisoned");
        state
            .hosts
            .get(&host_id)
            .map(|h| h.inbound_sem.as_ref().map(|s| s.available_permits()))
    }

    pub(crate) fn active_transfer_count(&self) -> usize {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .active_transfers
            .len()
    }
}
