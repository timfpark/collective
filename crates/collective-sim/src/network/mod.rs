//! Deterministic discrete-event simulated network layer implementing
//! [`PeerTransport`] and [`PeerHandler`] dispatch over directional bandwidth
//! queues, NAT reachability modes, 6-hop Tor circuits, partitions, pluggable
//! fault hooks, and exact wire telemetry (ADRs 0005, 0006, and 0008).

pub mod fault;
pub mod profile;
pub mod queue;
pub mod telemetry;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_runtime::{
    BoxFuture, CancellationToken, CancelledFuture, ChaCha20Rng, ChaCha20RngSource, DropGuard,
    DurationNs, Either, Either3, InstantNs, OwnedSemaphorePermit, Semaphore, select_biased,
    select_biased_3, timeout,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallKind, CallOptions, ChunkStream, OperationId, PeerContext,
    PeerHandler, PeerId, PeerTransport, ReachabilityMode, StreamOptions, TransportError,
    TransportKind,
};

use crate::executor::{EventId, SimClock, SimCore, SimScheduler};
use crate::host::{HostId, HostState};
use crate::network::fault::{FaultRegistry, apply_bit_flip};
use crate::network::profile::{
    ResolvedPath, direct_leg_jitter_bounds, direct_one_way_base_delays, effective_tor_circuit_bps,
    resolve_path, sample_quantized_jitter, tor_leg_jitter_bounds, tor_one_way_base_delays,
    tor_setup_bounds,
};
use crate::network::queue::{
    CancelTracker, HostLinkQueues, LinkQueue, NetworkDelay, RxProgress, WireDelivery,
    deliver_wire_frame,
};
use crate::trace::TraceEventKind;

pub use fault::{FaultCallContext, FaultDecision, NetworkFaultHook, SimFaultAction};
pub use profile::{
    DEFAULT_JITTER_QUANTUM, DropRate, LinkProfile, NetworkProfile, TorCircuitProfile,
    bytes_per_sec, gbps, mbps, serialization_delay_ns, serialized_bytes_in,
};
pub use telemetry::{
    HostNetworkTelemetry, NetworkTelemetrySnapshot, OperationWireTelemetry, OutboundWireCounter,
};

// ---------------------------------------------------------------------------
// Per-host network state, live rx accounting & active transfer tracking
// ---------------------------------------------------------------------------

struct RxByteGuard {
    network: Arc<SimNetwork>,
    host_id: HostId,
    rx_id: u64,
    finished: bool,
}

impl RxByteGuard {
    fn finish(mut self) {
        self.finished = true;
        self.network.finish_rx_bytes(self.host_id, self.rx_id, true);
    }
}

impl Drop for RxByteGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.finished = true;
            self.network
                .finish_rx_bytes(self.host_id, self.rx_id, false);
        }
    }
}

struct ActiveRx {
    op: OperationId,
    progress: RxProgress,
    counter: Option<OutboundWireCounter>,
    counter_scoped: bool,
}

struct HostNetEntry {
    peer_id: PeerId,
    reachability: ReachabilityMode,
    profile: NetworkProfile,
    max_request_bytes: usize,
    max_concurrent_outbound: Option<usize>,
    max_concurrent_inbound: Option<usize>,
    state: HostState,
    boot_generation: u64,
    host_cancel: CancellationToken,
    queues: HostLinkQueues,
    outbound_sem: Option<Arc<Semaphore>>,
    inbound_sem: Option<Arc<Semaphore>>,
    handler: Option<Arc<dyn PeerHandler>>,
    telemetry: HostNetworkTelemetry,
    unscoped_rx_by_op: BTreeMap<OperationId, u64>,
    active_rx: BTreeMap<u64, ActiveRx>,
}

impl HostNetEntry {
    fn telemetry_at(&self, now: InstantNs) -> HostNetworkTelemetry {
        let mut tel = self.telemetry.clone();
        let (tx_bytes, tx_by_op) = self.queues.uplink.serialized_bytes_now_by_op();
        tel.tx_bytes = tx_bytes;
        for (op, bytes) in tx_by_op {
            if bytes > 0 {
                tel.per_operation.entry(op).or_default().add_tx(bytes);
            }
        }
        let mut active_rx_bytes = 0u64;
        for rx in self.active_rx.values() {
            let bytes = rx.progress.bytes_at(now);
            if bytes > 0 {
                active_rx_bytes = active_rx_bytes.saturating_add(bytes);
                tel.per_operation
                    .entry(rx.op.clone())
                    .or_default()
                    .add_rx(bytes);
            }
        }
        tel.rx_bytes = tel.rx_bytes.saturating_add(active_rx_bytes);
        tel
    }

    fn unscoped_per_operation_at(
        &self,
        now: InstantNs,
    ) -> BTreeMap<OperationId, OperationWireTelemetry> {
        let mut per_op: BTreeMap<OperationId, OperationWireTelemetry> = BTreeMap::new();
        for (op, &rx_bytes) in &self.unscoped_rx_by_op {
            if rx_bytes > 0 {
                per_op.entry(op.clone()).or_default().add_rx(rx_bytes);
            }
        }
        for (op, tx_bytes) in self.queues.uplink.serialized_unscoped_bytes_now_by_op() {
            if tx_bytes > 0 {
                per_op.entry(op).or_default().add_tx(tx_bytes);
            }
        }
        for rx in self.active_rx.values() {
            if !rx.counter_scoped {
                let bytes = rx.progress.bytes_at(now);
                if bytes > 0 {
                    per_op.entry(rx.op.clone()).or_default().add_rx(bytes);
                }
            }
        }
        per_op
    }
}

/// Active wire-delivery phase of an in-flight transfer used to enforce
/// directional one-way partitions accurately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransferPhase {
    /// Not currently transmitting bytes on the wire (executing handler or idle
    /// between stream chunks).
    Idle,
    /// Establishing a bidirectional 6-hop Tor rendezvous circuit.
    TorSetup,
    /// Transmitting request / stream-open payload from `from -> to`.
    Forward,
    /// Transmitting response / stream chunk from `to -> from`.
    Return,
}

struct TransferLeaseInner {
    disconnected: bool,
    outbound_permit: Option<OwnedSemaphorePermit>,
    inbound_permit: Option<OwnedSemaphorePermit>,
    circuit_guard: Option<CircuitUseGuard>,
    handler_cancel: Option<CancellationToken>,
    cancel_tracker: CancelTracker,
    next_rx_slot: u64,
    rx_guards: BTreeMap<u64, RxByteGuard>,
}

/// Network-owned resource lease shared between [`ActiveTransfer`] and the
/// caller's request/stream state.
///
/// Calling [`Self::release_all`] eagerly releases concurrency permits,
/// Tor-circuit refcounts, remote handler cancellation tokens, link-queue
/// reservations, propagation delays, and partial `rx_bytes` trackers without
/// waiting for the consumer to poll or drop its future/stream.
#[derive(Clone)]
struct TransferLease {
    op: OperationId,
    wire_counter: Option<OutboundWireCounter>,
    inner: Arc<Mutex<TransferLeaseInner>>,
}

impl TransferLease {
    fn new(
        op: OperationId,
        outbound_permit: Option<OwnedSemaphorePermit>,
        wire_counter: Option<OutboundWireCounter>,
    ) -> Self {
        Self {
            op,
            wire_counter,
            inner: Arc::new(Mutex::new(TransferLeaseInner {
                disconnected: false,
                outbound_permit,
                inbound_permit: None,
                circuit_guard: None,
                handler_cancel: None,
                cancel_tracker: CancelTracker::new(),
                next_rx_slot: 0,
                rx_guards: BTreeMap::new(),
            })),
        }
    }

    fn op(&self) -> &OperationId {
        &self.op
    }

    fn outbound_wire_counter(&self) -> Option<OutboundWireCounter> {
        self.wire_counter.clone()
    }

    fn has_wire_counter(&self) -> bool {
        self.wire_counter.is_some()
    }

    fn cancel_tracker(&self) -> CancelTracker {
        self.inner
            .lock()
            .expect("transfer lease lock poisoned")
            .cancel_tracker
            .clone()
    }

    fn is_disconnected(&self) -> bool {
        self.inner
            .lock()
            .expect("transfer lease lock poisoned")
            .disconnected
    }

    fn set_inbound_permit(&self, permit: OwnedSemaphorePermit) -> Result<(), TransportError> {
        let rejected = {
            let mut inner = self.inner.lock().expect("transfer lease lock poisoned");
            if inner.disconnected {
                Some(permit)
            } else {
                let old = inner.inbound_permit.replace(permit);
                drop(old);
                None
            }
        };
        if let Some(permit) = rejected {
            drop(permit);
            return Err(TransportError::Unreachable);
        }
        Ok(())
    }

    fn set_circuit_guard(&self, guard: CircuitUseGuard) -> Result<(), TransportError> {
        let (rejected, replaced) = {
            let mut inner = self.inner.lock().expect("transfer lease lock poisoned");
            if inner.disconnected {
                (Some(guard), None)
            } else {
                (None, inner.circuit_guard.replace(guard))
            }
        };
        drop(replaced);
        if let Some(guard) = rejected {
            drop(guard);
            return Err(TransportError::Unreachable);
        }
        Ok(())
    }

    fn set_handler_cancel(&self, token: CancellationToken) -> Result<(), TransportError> {
        let rejected = {
            let mut inner = self.inner.lock().expect("transfer lease lock poisoned");
            if inner.disconnected {
                Some(token)
            } else {
                inner.handler_cancel = Some(token);
                None
            }
        };
        if let Some(token) = rejected {
            token.cancel();
            return Err(TransportError::Unreachable);
        }
        Ok(())
    }

    fn clear_handler_cancel(&self) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.handler_cancel = None;
        }
    }

    fn alloc_rx_slot(&self) -> u64 {
        let mut inner = self.inner.lock().expect("transfer lease lock poisoned");
        let slot = inner.next_rx_slot;
        inner.next_rx_slot = inner
            .next_rx_slot
            .checked_add(1)
            .expect("transfer lease rx slot counter exhausted");
        slot
    }

    fn store_rx_guard(&self, slot: u64, guard: RxByteGuard) {
        let (rejected, replaced) = {
            let mut inner = self.inner.lock().expect("transfer lease lock poisoned");
            if inner.disconnected {
                (Some(guard), None)
            } else {
                (None, inner.rx_guards.insert(slot, guard))
            }
        };
        drop(replaced);
        drop(rejected);
    }

    fn take_rx_guard(&self, slot: u64) -> Option<RxByteGuard> {
        self.inner
            .lock()
            .ok()
            .and_then(|mut inner| inner.rx_guards.remove(&slot))
    }

    fn release_all(&self) {
        let (
            cancel_tracker,
            rx_guards,
            handler_cancel,
            inbound_permit,
            outbound_permit,
            circuit_guard,
        ) = {
            let Ok(mut inner) = self.inner.lock() else {
                return;
            };
            inner.disconnected = true;
            (
                inner.cancel_tracker.clone(),
                core::mem::take(&mut inner.rx_guards),
                inner.handler_cancel.take(),
                inner.inbound_permit.take(),
                inner.outbound_permit.take(),
                inner.circuit_guard.take(),
            )
        };

        // Release all resources strictly outside `TransferLease` and
        // `SimNetwork::state` locks so drops never nest locks.
        cancel_tracker.cancel_all();
        drop(rx_guards);
        if let Some(token) = handler_cancel {
            token.cancel();
        }
        drop(inbound_permit);
        drop(outbound_permit);
        drop(circuit_guard);
    }
}

struct RxSlotGuard {
    lease: TransferLease,
    slot: u64,
    active: bool,
}

impl RxSlotGuard {
    fn new(lease: TransferLease, slot: u64) -> Self {
        Self {
            lease,
            slot,
            active: true,
        }
    }

    fn finish(mut self) {
        self.active = false;
        if let Some(guard) = self.lease.take_rx_guard(self.slot) {
            guard.finish();
        }
    }
}

impl Drop for RxSlotGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            drop(self.lease.take_rx_guard(self.slot));
        }
    }
}

struct ActiveTransfer {
    from: HostId,
    to: HostId,
    phase: TransferPhase,
    tor_circuit_id: Option<u64>,
    disconnect: CancellationToken,
    lease: TransferLease,
}

impl ActiveTransfer {
    fn traverses_direction(&self, cut_from: HostId, cut_to: HostId) -> bool {
        match self.phase {
            TransferPhase::Forward => self.from == cut_from && self.to == cut_to,
            TransferPhase::Return => self.to == cut_from && self.from == cut_to,
            TransferPhase::TorSetup => {
                (self.from == cut_from && self.to == cut_to)
                    || (self.from == cut_to && self.to == cut_from)
            }
            TransferPhase::Idle => false,
        }
    }
}

struct DisconnectedTransfer {
    disconnect: CancellationToken,
    lease: TransferLease,
}

// ---------------------------------------------------------------------------
// Simulated 6-hop Tor circuit with reuse, idle expiry, and rotation
// ---------------------------------------------------------------------------

enum TorCircuitStatus {
    Building {
        event_id: Option<EventId>,
        waiters: BTreeMap<u64, Waker>,
        next_waiter_id: u64,
    },
    Ready,
    /// Gracefully retired from the pool due to `max_lifetime` rotation while
    /// existing active users finish draining. Distinct from `Closed` (collapse).
    Retired,
    Closed,
}

struct TorCircuitInner {
    status: TorCircuitStatus,
    established_at: Option<InstantNs>,
    last_activity_at: InstantNs,
    active_users: usize,
    close_recorded: bool,
}

struct TorCircuit {
    id: u64,
    from: HostId,
    to: HostId,
    circuit_bps: u64,
    idle_expiry: DurationNs,
    max_lifetime: Option<DurationNs>,
    setup_delay_ns: u64,
    fwd_queue: Arc<LinkQueue>,
    rev_queue: Arc<LinkQueue>,
    inner: Mutex<TorCircuitInner>,
}

impl TorCircuit {
    fn is_closed(&self) -> bool {
        self.inner
            .lock()
            .is_ok_and(|inner| matches!(inner.status, TorCircuitStatus::Closed))
    }

    fn touch_activity(&self, now: InstantNs) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.last_activity_at = now;
        }
    }

    fn fwd_queue(&self) -> (Arc<LinkQueue>, u64) {
        (Arc::clone(&self.fwd_queue), self.circuit_bps)
    }

    fn rev_queue(&self) -> (Arc<LinkQueue>, u64) {
        (Arc::clone(&self.rev_queue), self.circuit_bps)
    }
}

struct CircuitUseGuard {
    network: Arc<SimNetwork>,
    circuit: Arc<TorCircuit>,
    active: bool,
}

impl CircuitUseGuard {
    fn new(network: Arc<SimNetwork>, circuit: Arc<TorCircuit>) -> Self {
        Self {
            network,
            circuit,
            active: true,
        }
    }
}

impl Drop for CircuitUseGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        self.network.release_tor_circuit_use(&self.circuit);
    }
}

enum TorCircuitAcquire {
    Ready(Arc<TorCircuit>, CircuitUseGuard),
    Building(Arc<TorCircuit>, CircuitUseGuard),
}

struct WaitTorCircuitFuture {
    circuit: Arc<TorCircuit>,
    waiter_id: Option<u64>,
}

impl Future for WaitTorCircuitFuture {
    type Output = Result<(), TransportError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let (poll_res, displaced_waker) = {
            let mut inner = this
                .circuit
                .inner
                .lock()
                .expect("tor circuit lock poisoned");
            match &mut inner.status {
                TorCircuitStatus::Ready | TorCircuitStatus::Retired => {
                    this.waiter_id = None;
                    (Poll::Ready(Ok(())), None)
                }
                TorCircuitStatus::Closed => {
                    this.waiter_id = None;
                    (Poll::Ready(Err(TransportError::Unreachable)), None)
                }
                TorCircuitStatus::Building {
                    waiters,
                    next_waiter_id,
                    ..
                } => {
                    if let Some(id) = this.waiter_id {
                        let old = waiters.insert(id, cx.waker().clone());
                        (Poll::Pending, old)
                    } else {
                        let id = *next_waiter_id;
                        *next_waiter_id = next_waiter_id
                            .checked_add(1)
                            .expect("tor circuit waiter counter exhausted");
                        waiters.insert(id, cx.waker().clone());
                        this.waiter_id = Some(id);
                        (Poll::Pending, None)
                    }
                }
            }
        };
        drop(displaced_waker);
        poll_res
    }
}

impl Drop for WaitTorCircuitFuture {
    fn drop(&mut self) {
        let Some(waiter_id) = self.waiter_id.take() else {
            return;
        };
        let removed = {
            let Ok(mut inner) = self.circuit.inner.lock() else {
                return;
            };
            if let TorCircuitStatus::Building { waiters, .. } = &mut inner.status {
                waiters.remove(&waiter_id)
            } else {
                None
            }
        };
        drop(removed);
    }
}

// ---------------------------------------------------------------------------
// Core SimNetwork state
// ---------------------------------------------------------------------------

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
    tor_circuits: BTreeMap<(HostId, HostId), Arc<TorCircuit>>,
    faults: FaultRegistry,
}

/// Shared discrete-event simulated network owned by [`crate::Simulator`].
pub(crate) struct SimNetwork {
    core: Arc<SimCore>,
    scheduler: SimScheduler,
    state: Mutex<SimNetworkState>,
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

struct PreparedCall {
    call_id: u64,
    transfer_id: u64,
    from_host: HostId,
    to_host: HostId,
    from_peer: PeerId,
    to_peer: PeerId,
    path: ResolvedPath,
    transport_kind: TransportKind,
    caller_profile: NetworkProfile,
    target_profile: NetworkProfile,
    target_max_request_bytes: usize,
    caller_queues: HostLinkQueues,
    target_queues: HostLinkQueues,
    target_inbound_sem: Option<Arc<Semaphore>>,
    target_host_cancel: CancellationToken,
    transfer_guard: TransferRegistrationGuard,
    disconnect: CancellationToken,
    lease: TransferLease,
}

struct TransferRegistrationGuard {
    network: Arc<SimNetwork>,
    transfer_id: u64,
    lease: TransferLease,
    active: bool,
}

impl Drop for TransferRegistrationGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let removed = if let Ok(mut state) = self.network.state.lock() {
            state.active_transfers.remove(&self.transfer_id)
        } else {
            None
        };
        drop(removed);
        self.lease.release_all();
    }
}

struct TransferPhaseGuard {
    network: Arc<SimNetwork>,
    transfer_id: u64,
    active: bool,
}

impl TransferPhaseGuard {
    fn enter(
        network: &Arc<SimNetwork>,
        transfer_id: u64,
        phase: TransferPhase,
        circuit: Option<&Arc<TorCircuit>>,
    ) -> Result<Self, TransportError> {
        if circuit.is_some_and(|c| c.is_closed()) {
            return Err(TransportError::Unreachable);
        }
        let mut state = network.state.lock().expect("sim network lock poisoned");
        let Some(transfer) = state.active_transfers.get_mut(&transfer_id) else {
            return Err(TransportError::Unreachable);
        };
        let from = transfer.from;
        let to = transfer.to;
        match phase {
            TransferPhase::Forward => {
                if state.partitions.contains(&(from, to)) {
                    return Err(TransportError::Unreachable);
                }
            }
            TransferPhase::Return => {
                let target_running = state
                    .hosts
                    .get(&to)
                    .is_some_and(|h| h.state == HostState::Running);
                if !target_running || state.partitions.contains(&(to, from)) {
                    return Err(TransportError::Unreachable);
                }
            }
            TransferPhase::TorSetup => {
                if state.partitions.contains(&(from, to)) || state.partitions.contains(&(to, from))
                {
                    return Err(TransportError::Unreachable);
                }
            }
            TransferPhase::Idle => {}
        }
        if let Some(transfer) = state.active_transfers.get_mut(&transfer_id) {
            transfer.phase = phase;
        }
        Ok(Self {
            network: Arc::clone(network),
            transfer_id,
            active: true,
        })
    }
}

impl Drop for TransferPhaseGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        if let Ok(mut state) = self.network.state.lock()
            && let Some(transfer) = state.active_transfers.get_mut(&self.transfer_id)
        {
            transfer.phase = TransferPhase::Idle;
        }
    }
}

struct CancelFirstFuture<F> {
    // Rust drops struct fields in declaration order: `cancel_guard` ALWAYS
    // drops (cancelling `PeerContext`) BEFORE `inner` drops.
    cancel_guard: Option<DropGuard>,
    inner: F,
}

impl<F: Future + Unpin> Future for CancelFirstFuture<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        Pin::new(&mut this.inner).poll(cx)
    }
}

impl<F> CancelFirstFuture<F> {
    fn new(cancel_guard: DropGuard, inner: F) -> Self {
        Self {
            cancel_guard: Some(cancel_guard),
            inner,
        }
    }

    fn take_guard(&mut self) -> Option<DropGuard> {
        self.cancel_guard.take()
    }
}

struct RequestOutcomeGuard {
    network: Arc<SimNetwork>,
    from_host: HostId,
    call_id: Option<u64>,
    finished: bool,
}

impl RequestOutcomeGuard {
    fn complete(mut self, result: Result<usize, TransportError>) {
        self.finished = true;
        self.network
            .record_request_completed(self.from_host, self.call_id, result);
    }
}

impl Drop for RequestOutcomeGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.finished = true;
            self.network.record_request_completed(
                self.from_host,
                self.call_id,
                Err(TransportError::Cancelled),
            );
        }
    }
}

struct StreamOpenOutcomeGuard {
    network: Arc<SimNetwork>,
    from_host: HostId,
    to_host: HostId,
    call_id: u64,
    finished: bool,
}

impl StreamOpenOutcomeGuard {
    fn complete(mut self, result: Result<(), TransportError>) {
        self.finished = true;
        self.network
            .record_stream_open_result(self.from_host, result);
        if let Err(err) = result {
            self.network.core.record_trace(
                Some(self.from_host),
                TraceEventKind::NetStreamCompleted,
                format!(
                    "call={} to={} outcome=open_err error={err:?}",
                    self.call_id, self.to_host
                ),
            );
        }
    }
}

impl Drop for StreamOpenOutcomeGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.finished = true;
            self.network
                .record_stream_open_result(self.from_host, Err(TransportError::Cancelled));
            self.network.core.record_trace(
                Some(self.from_host),
                TraceEventKind::NetStreamCompleted,
                format!(
                    "call={} to={} outcome=open_err error=Cancelled",
                    self.call_id, self.to_host
                ),
            );
        }
    }
}

impl SimNetwork {
    pub(crate) fn new(seed: u64, core: Arc<SimCore>, scheduler: SimScheduler) -> Arc<Self> {
        let root_rng = ChaCha20RngSource::new(seed);
        let net_scope = root_rng.derive_scope("sim-network");
        let jitter_rng = net_scope.derive_chacha("jitter");
        let drop_rng = net_scope.derive_chacha("drops");
        let tor_rng = net_scope.derive_chacha("tor-circuits");

        Arc::new(Self {
            core,
            scheduler,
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
        let (dropped_handler, disconnected, cancelled_events, wake_waiters) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let dropped_handler = if let Some(entry) = state.hosts.get_mut(&host_id) {
                entry.state = new_state;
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

            let circuit_keys: Vec<(HostId, HostId)> = state
                .tor_circuits
                .keys()
                .copied()
                .filter(|&(a, b)| a == host_id || b == host_id)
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
            for pair in [(from, to), (to, from)] {
                if let Some(circuit) = state.tor_circuits.remove(&pair) {
                    let (is_building, active_users) = {
                        let inner = circuit.inner.lock().expect("tor circuit lock poisoned");
                        (
                            matches!(inner.status, TorCircuitStatus::Building { .. }),
                            inner.active_users,
                        )
                    };
                    if is_building || active_users == 0 {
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
        let (inserted_any, disconnected, cancelled_events, wake_waiters) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let i1 = state.partitions.insert((a, b));
            let i2 = state.partitions.insert((b, a));

            let disconnected = Self::take_matching_transfers_locked(&mut state, |t| {
                (t.from == a && t.to == b) || (t.from == b && t.to == a)
            });

            let mut cancelled_events = Vec::new();
            let mut wake_waiters = Vec::new();
            for pair in [(a, b), (b, a)] {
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

    pub(crate) fn active_tor_circuit_count(&self) -> usize {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .tor_circuits
            .len()
    }

    pub(crate) fn has_active_tor_circuit(&self, from: HostId, to: HostId) -> bool {
        let state = self.state.lock().expect("sim network lock poisoned");
        let Some(circuit) = state.tor_circuits.get(&(from, to)) else {
            return false;
        };
        let now = self.scheduler.now();
        let inner = circuit.inner.lock().expect("tor circuit lock poisoned");
        match inner.status {
            TorCircuitStatus::Closed | TorCircuitStatus::Retired => false,
            TorCircuitStatus::Building { .. } => true,
            TorCircuitStatus::Ready => {
                let idle_expired = inner.active_users == 0
                    && now.saturating_duration_since(inner.last_activity_at) >= circuit.idle_expiry;
                let age_expired = circuit.max_lifetime.is_some_and(|max_life| {
                    inner
                        .established_at
                        .is_some_and(|est| now.saturating_duration_since(est) >= max_life)
                });
                !idle_expired && !age_expired
            }
        }
    }

    pub(crate) fn active_transfer_count(&self) -> usize {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .active_transfers
            .len()
    }

    // -----------------------------------------------------------------------
    // Internal Tor circuit pool helpers
    // -----------------------------------------------------------------------

    fn close_circuit_locked(
        &self,
        state: &mut SimNetworkState,
        circuit: &Arc<TorCircuit>,
        reason: &'static str,
        cancelled_events: &mut Vec<EventId>,
        wake_waiters: &mut Vec<Waker>,
    ) {
        let should_record_close = {
            let mut inner = circuit.inner.lock().expect("tor circuit lock poisoned");
            let record = inner.established_at.is_some() && !inner.close_recorded;
            if record {
                inner.close_recorded = true;
            }
            match core::mem::replace(&mut inner.status, TorCircuitStatus::Closed) {
                TorCircuitStatus::Building {
                    mut event_id,
                    waiters,
                    ..
                } => {
                    if let Some(id) = event_id.take() {
                        cancelled_events.push(id);
                    }
                    wake_waiters.extend(waiters.into_values());
                }
                TorCircuitStatus::Ready | TorCircuitStatus::Retired | TorCircuitStatus::Closed => {}
            }
            record
        };

        if should_record_close {
            if let Some(host) = state.hosts.get_mut(&circuit.from) {
                host.telemetry.tor_circuits_closed =
                    host.telemetry.tor_circuits_closed.saturating_add(1);
            }
            self.core.record_trace(
                Some(circuit.from),
                TraceEventKind::NetTorCircuitClosed,
                format!("circuit={} to={} reason={reason}", circuit.id, circuit.to),
            );
        }
    }

    fn retire_circuit_locked(
        &self,
        state: &mut SimNetworkState,
        circuit: &Arc<TorCircuit>,
        reason: &'static str,
    ) {
        let should_record_close = {
            let mut inner = circuit.inner.lock().expect("tor circuit lock poisoned");
            if matches!(inner.status, TorCircuitStatus::Ready) {
                inner.status = TorCircuitStatus::Retired;
            }
            let record = inner.established_at.is_some() && !inner.close_recorded;
            if record {
                inner.close_recorded = true;
            }
            record
        };

        if should_record_close {
            if let Some(host) = state.hosts.get_mut(&circuit.from) {
                host.telemetry.tor_circuits_closed =
                    host.telemetry.tor_circuits_closed.saturating_add(1);
            }
            self.core.record_trace(
                Some(circuit.from),
                TraceEventKind::NetTorCircuitClosed,
                format!("circuit={} to={} reason={reason}", circuit.id, circuit.to),
            );
        }
    }

    /// Hard-collapse `circuit`, removing it from the pool (if still active),
    /// marking it [`TorCircuitStatus::Closed`], and eagerly disconnecting every
    /// active transfer bound to this circuit generation with
    /// [`TransportError::Unreachable`].
    fn collapse_tor_circuit(&self, circuit: &Arc<TorCircuit>, reason: &'static str) {
        let (disconnected, cancelled_events, wake_waiters) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let mut cancelled_events = Vec::new();
            let mut wake_waiters = Vec::new();
            if state
                .tor_circuits
                .get(&(circuit.from, circuit.to))
                .is_some_and(|c| c.id == circuit.id)
            {
                state.tor_circuits.remove(&(circuit.from, circuit.to));
            }
            self.close_circuit_locked(
                &mut state,
                circuit,
                reason,
                &mut cancelled_events,
                &mut wake_waiters,
            );
            let disconnected = Self::take_matching_transfers_locked(&mut state, |t| {
                t.tor_circuit_id == Some(circuit.id)
            });
            (disconnected, cancelled_events, wake_waiters)
        };

        for event_id in cancelled_events {
            let _ = self.scheduler.cancel_event(event_id);
        }
        for waker in wake_waiters {
            waker.wake();
        }
        Self::disconnect_transfers_outside_lock(disconnected);
    }

    fn release_tor_circuit_use(&self, circuit: &Arc<TorCircuit>) {
        let now = self.scheduler.now();
        let (cancelled_event, wake_waiters) = {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            let Ok(mut inner) = circuit.inner.lock() else {
                return;
            };
            inner.active_users = inner.active_users.saturating_sub(1);
            inner.last_activity_at = now;

            if inner.active_users == 0 && matches!(inner.status, TorCircuitStatus::Building { .. })
            {
                let mut cancelled_event = None;
                let mut wake_waiters = Vec::new();
                if let TorCircuitStatus::Building {
                    mut event_id,
                    waiters,
                    ..
                } = core::mem::replace(&mut inner.status, TorCircuitStatus::Closed)
                {
                    cancelled_event = event_id.take();
                    wake_waiters.extend(waiters.into_values());
                }
                if state
                    .tor_circuits
                    .get(&(circuit.from, circuit.to))
                    .is_some_and(|c| c.id == circuit.id)
                {
                    state.tor_circuits.remove(&(circuit.from, circuit.to));
                }
                (cancelled_event, wake_waiters)
            } else {
                (None, Vec::new())
            }
        };

        if let Some(event_id) = cancelled_event {
            let _ = self.scheduler.cancel_event(event_id);
        }
        for waker in wake_waiters {
            waker.wake();
        }
    }

    fn acquire_tor_circuit(
        self: &Arc<Self>,
        from: HostId,
        to: HostId,
        caller_tor: TorCircuitProfile,
        target_tor: TorCircuitProfile,
    ) -> Result<TorCircuitAcquire, TransportError> {
        let now = self.scheduler.now();
        let (outcome, cancelled_events, wake_waiters) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let mut cancelled_events = Vec::new();
            let mut wake_waiters = Vec::new();

            if let Some(existing) = state.tor_circuits.get(&(from, to)).cloned() {
                enum Check {
                    ReuseReady,
                    JoinBuilding,
                    Remove(&'static str),
                    DropClosed,
                }
                let check = {
                    let mut inner = existing.inner.lock().expect("tor circuit lock poisoned");
                    match inner.status {
                        TorCircuitStatus::Closed | TorCircuitStatus::Retired => Check::DropClosed,
                        TorCircuitStatus::Building { .. } => {
                            inner.active_users = inner.active_users.saturating_add(1);
                            inner.last_activity_at = now;
                            Check::JoinBuilding
                        }
                        TorCircuitStatus::Ready => {
                            let idle_expired = inner.active_users == 0
                                && now.saturating_duration_since(inner.last_activity_at)
                                    >= existing.idle_expiry;
                            let age_expired = existing.max_lifetime.is_some_and(|max_life| {
                                inner.established_at.is_some_and(|est| {
                                    now.saturating_duration_since(est) >= max_life
                                })
                            });
                            if idle_expired {
                                Check::Remove("idle_expired")
                            } else if age_expired {
                                Check::Remove("rotated")
                            } else {
                                inner.active_users = inner.active_users.saturating_add(1);
                                inner.last_activity_at = now;
                                Check::ReuseReady
                            }
                        }
                    }
                };

                match check {
                    Check::ReuseReady => {
                        if let Some(h) = state.hosts.get_mut(&from) {
                            h.telemetry.tor_circuits_reused =
                                h.telemetry.tor_circuits_reused.saturating_add(1);
                        }
                        self.core.record_trace(
                            Some(from),
                            TraceEventKind::NetTorCircuitReused,
                            format!("circuit={} to={to}", existing.id),
                        );
                        let guard = CircuitUseGuard::new(Arc::clone(self), Arc::clone(&existing));
                        return Ok(TorCircuitAcquire::Ready(existing, guard));
                    }
                    Check::JoinBuilding => {
                        if let Some(h) = state.hosts.get_mut(&from) {
                            h.telemetry.tor_circuits_reused =
                                h.telemetry.tor_circuits_reused.saturating_add(1);
                        }
                        self.core.record_trace(
                            Some(from),
                            TraceEventKind::NetTorCircuitReused,
                            format!("circuit={} to={to} coalesced=true", existing.id),
                        );
                        let guard = CircuitUseGuard::new(Arc::clone(self), Arc::clone(&existing));
                        return Ok(TorCircuitAcquire::Building(existing, guard));
                    }
                    Check::Remove(reason) => {
                        state.tor_circuits.remove(&(from, to));
                        // If no active users remain, close the circuit fully.
                        // If active users remain on a rotating circuit, retire
                        // it gracefully so draining streams continue cleanly
                        // without triggering collapse.
                        let active_users = existing
                            .inner
                            .lock()
                            .expect("tor circuit lock poisoned")
                            .active_users;
                        if active_users == 0 {
                            self.close_circuit_locked(
                                &mut state,
                                &existing,
                                reason,
                                &mut cancelled_events,
                                &mut wake_waiters,
                            );
                        } else {
                            self.retire_circuit_locked(&mut state, &existing, reason);
                        }
                    }
                    Check::DropClosed => {
                        state.tor_circuits.remove(&(from, to));
                    }
                }
            }

            // Building a new 6-hop Tor rendezvous circuit requires bidirectional
            // connectivity between `from` and `to`.
            if state.partitions.contains(&(from, to)) || state.partitions.contains(&(to, from)) {
                (
                    Err(TransportError::Unreachable),
                    cancelled_events,
                    wake_waiters,
                )
            } else {
                let (base_setup, setup_jitter_max, quantum) =
                    tor_setup_bounds(caller_tor, target_tor);
                let jitter = sample_quantized_jitter(setup_jitter_max, quantum, &mut state.tor_rng);
                let setup_delay = base_setup.saturating_add(jitter);
                let circuit_bps = effective_tor_circuit_bps(caller_tor, target_tor);

                let id = state.next_circuit_id;
                state.next_circuit_id = state
                    .next_circuit_id
                    .checked_add(1)
                    .expect("tor circuit id counter exhausted");

                let fwd_queue = LinkQueue::new(self.scheduler.clone());
                let rev_queue = LinkQueue::new(self.scheduler.clone());

                if setup_delay.is_zero() {
                    let circuit = Arc::new(TorCircuit {
                        id,
                        from,
                        to,
                        circuit_bps,
                        idle_expiry: caller_tor.idle_expiry,
                        max_lifetime: caller_tor.max_lifetime,
                        setup_delay_ns: 0,
                        fwd_queue,
                        rev_queue,
                        inner: Mutex::new(TorCircuitInner {
                            status: TorCircuitStatus::Ready,
                            established_at: Some(now),
                            last_activity_at: now,
                            active_users: 1,
                            close_recorded: false,
                        }),
                    });
                    state.tor_circuits.insert((from, to), Arc::clone(&circuit));
                    if let Some(h) = state.hosts.get_mut(&from) {
                        h.telemetry.tor_circuits_opened =
                            h.telemetry.tor_circuits_opened.saturating_add(1);
                    }
                    self.core.record_trace(
                        Some(from),
                        TraceEventKind::NetTorCircuitOpened,
                        format!("circuit={id} to={to} setup_ns=0"),
                    );
                    let guard = CircuitUseGuard::new(Arc::clone(self), Arc::clone(&circuit));
                    (
                        Ok(TorCircuitAcquire::Ready(circuit, guard)),
                        cancelled_events,
                        wake_waiters,
                    )
                } else {
                    let net_clone = Arc::clone(self);
                    let event_id = self.scheduler.schedule_after(setup_delay, move || {
                        net_clone.complete_tor_circuit_build(id, from, to);
                    });
                    let circuit = Arc::new(TorCircuit {
                        id,
                        from,
                        to,
                        circuit_bps,
                        idle_expiry: caller_tor.idle_expiry,
                        max_lifetime: caller_tor.max_lifetime,
                        setup_delay_ns: setup_delay.as_nanos(),
                        fwd_queue,
                        rev_queue,
                        inner: Mutex::new(TorCircuitInner {
                            status: TorCircuitStatus::Building {
                                event_id: Some(event_id),
                                waiters: BTreeMap::new(),
                                next_waiter_id: 0,
                            },
                            established_at: None,
                            last_activity_at: now,
                            active_users: 1,
                            close_recorded: false,
                        }),
                    });
                    state.tor_circuits.insert((from, to), Arc::clone(&circuit));
                    let guard = CircuitUseGuard::new(Arc::clone(self), Arc::clone(&circuit));
                    (
                        Ok(TorCircuitAcquire::Building(circuit, guard)),
                        cancelled_events,
                        wake_waiters,
                    )
                }
            }
        };

        for event_id in cancelled_events {
            let _ = self.scheduler.cancel_event(event_id);
        }
        for waker in wake_waiters {
            waker.wake();
        }
        outcome
    }

    fn complete_tor_circuit_build(&self, circuit_id: u64, from: HostId, to: HostId) {
        let now = self.scheduler.now();
        let waiters = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let Some(circuit) = state.tor_circuits.get(&(from, to)).cloned() else {
                return;
            };
            if circuit.id != circuit_id {
                return;
            }

            let both_running = state
                .hosts
                .get(&from)
                .is_some_and(|h| h.state == HostState::Running)
                && state
                    .hosts
                    .get(&to)
                    .is_some_and(|h| h.state == HostState::Running);
            let partitioned =
                state.partitions.contains(&(from, to)) || state.partitions.contains(&(to, from));

            if !both_running || partitioned {
                state.tor_circuits.remove(&(from, to));
                let mut inner = circuit.inner.lock().expect("tor circuit lock poisoned");
                match core::mem::replace(&mut inner.status, TorCircuitStatus::Closed) {
                    TorCircuitStatus::Building { waiters, .. } => {
                        waiters.into_values().collect::<Vec<_>>()
                    }
                    TorCircuitStatus::Ready
                    | TorCircuitStatus::Retired
                    | TorCircuitStatus::Closed => Vec::new(),
                }
            } else {
                let mut inner = circuit.inner.lock().expect("tor circuit lock poisoned");
                let wakers = match core::mem::replace(&mut inner.status, TorCircuitStatus::Ready) {
                    TorCircuitStatus::Building { waiters, .. } => {
                        waiters.into_values().collect::<Vec<_>>()
                    }
                    TorCircuitStatus::Ready
                    | TorCircuitStatus::Retired
                    | TorCircuitStatus::Closed => Vec::new(),
                };
                inner.established_at = Some(now);
                inner.last_activity_at = now;
                drop(inner);

                if let Some(h) = state.hosts.get_mut(&from) {
                    h.telemetry.tor_circuits_opened =
                        h.telemetry.tor_circuits_opened.saturating_add(1);
                }
                self.core.record_trace(
                    Some(from),
                    TraceEventKind::NetTorCircuitOpened,
                    format!(
                        "circuit={circuit_id} to={to} setup_ns={}",
                        circuit.setup_delay_ns
                    ),
                );
                wakers
            }
        };

        for waker in waiters {
            waker.wake();
        }
    }

    fn bind_transfer_tor_circuit(
        &self,
        transfer_id: u64,
        circuit_id: u64,
    ) -> Result<(), TransportError> {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        let Some(transfer) = state.active_transfers.get_mut(&transfer_id) else {
            return Err(TransportError::Unreachable);
        };
        transfer.tor_circuit_id = Some(circuit_id);
        Ok(())
    }

    async fn ensure_tor_circuit(
        self: &Arc<Self>,
        prepared: &PreparedCall,
    ) -> Result<Option<Arc<TorCircuit>>, TransportError> {
        if prepared.path != ResolvedPath::Tor {
            return Ok(None);
        }
        let caller_tor = prepared
            .caller_profile
            .tor_circuit()
            .ok_or(TransportError::Unreachable)?;
        let target_tor = prepared
            .target_profile
            .tor_circuit()
            .ok_or(TransportError::Unreachable)?;

        let acquired =
            self.acquire_tor_circuit(prepared.from_host, prepared.to_host, caller_tor, target_tor)?;
        match acquired {
            TorCircuitAcquire::Ready(circuit, guard) => {
                prepared.lease.set_circuit_guard(guard)?;
                self.bind_transfer_tor_circuit(prepared.transfer_id, circuit.id)?;
                if circuit.is_closed() {
                    return Err(TransportError::Unreachable);
                }
                Ok(Some(circuit))
            }
            TorCircuitAcquire::Building(circuit, guard) => {
                prepared.lease.set_circuit_guard(guard)?;
                self.bind_transfer_tor_circuit(prepared.transfer_id, circuit.id)?;
                let _phase = TransferPhaseGuard::enter(
                    self,
                    prepared.transfer_id,
                    TransferPhase::TorSetup,
                    Some(&circuit),
                )?;
                let wait_fut = pin!(WaitTorCircuitFuture {
                    circuit: Arc::clone(&circuit),
                    waiter_id: None,
                });
                match select_biased(prepared.disconnect.cancelled(), wait_fut).await {
                    Either::First(()) => Err(TransportError::Unreachable),
                    Either::Second(Ok(())) => {
                        if circuit.is_closed() || prepared.lease.is_disconnected() {
                            Err(TransportError::Unreachable)
                        } else {
                            Ok(Some(circuit))
                        }
                    }
                    Either::Second(Err(err)) => Err(err),
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Call preparation, fault evaluation, timing & drop sampling
    // -----------------------------------------------------------------------

    fn prepare_call(
        self: &Arc<Self>,
        from_host: HostId,
        expected_boot_generation: u64,
        target_peer: &PeerId,
        op: OperationId,
        kind: CallKind,
        wire_counter: Option<OutboundWireCounter>,
    ) -> Result<PreparedCall, TransportError> {
        let mut state = self.state.lock().expect("sim network lock poisoned");

        let caller_state = {
            let Some(caller) = state.hosts.get(&from_host) else {
                return Err(TransportError::Cancelled);
            };
            if caller.boot_generation != expected_boot_generation
                || matches!(caller.state, HostState::Stopped | HostState::Departed)
            {
                return Err(TransportError::Cancelled);
            }
            caller.state
        };

        if caller_state == HostState::Sleeping {
            return Err(TransportError::Unreachable);
        }

        // Acquire outbound concurrency permit if configured on caller host.
        let outbound_permit = {
            let caller = state
                .hosts
                .get(&from_host)
                .expect("validated caller must exist");
            match &caller.outbound_sem {
                Some(sem) => match Arc::clone(sem).try_acquire_owned() {
                    Ok(permit) => Some(permit),
                    Err(_) => return Err(TransportError::Overloaded),
                },
                None => None,
            }
        };

        let Some(&to_host) = state.peer_to_host.get(target_peer) else {
            return Err(TransportError::Unreachable);
        };

        let (
            from_peer,
            caller_profile,
            caller_queues,
            to_peer,
            target_state,
            target_reachability,
            target_profile,
            target_max_request_bytes,
            target_queues,
            target_inbound_sem,
            target_host_cancel,
        ) = {
            let caller = state
                .hosts
                .get(&from_host)
                .expect("validated caller must exist");
            let Some(target) = state.hosts.get(&to_host) else {
                return Err(TransportError::Unreachable);
            };
            (
                caller.peer_id.clone(),
                caller.profile,
                caller.queues.clone(),
                target.peer_id.clone(),
                target.state,
                target.reachability,
                target.profile,
                target.max_request_bytes,
                target.queues.clone(),
                target.inbound_sem.clone(),
                target.host_cancel.clone(),
            )
        };

        // Sleeping, stopped, or permanently departed hosts fail dials
        // immediately with Unreachable (ADR 0005).
        if target_state != HostState::Running {
            return Err(TransportError::Unreachable);
        }

        let Some(path) = resolve_path(&caller_profile, &target_profile, target_reachability) else {
            return Err(TransportError::Unreachable);
        };

        // Forward partition check (one-way or symmetric).
        if state.partitions.contains(&(from_host, to_host)) {
            return Err(TransportError::Unreachable);
        }

        let call_id = state.next_call_id;
        state.next_call_id = state
            .next_call_id
            .checked_add(1)
            .expect("sim network call id counter exhausted");

        let transfer_id = state.next_transfer_id;
        state.next_transfer_id = state
            .next_transfer_id
            .checked_add(1)
            .expect("sim network transfer id counter exhausted");

        let disconnect = CancellationToken::new();
        let lease = TransferLease::new(op, outbound_permit, wire_counter);
        state.active_transfers.insert(
            transfer_id,
            ActiveTransfer {
                from: from_host,
                to: to_host,
                phase: TransferPhase::Idle,
                tor_circuit_id: None,
                disconnect: disconnect.clone(),
                lease: lease.clone(),
            },
        );

        let transport_kind = match path {
            ResolvedPath::Direct => TransportKind::Sim,
            ResolvedPath::Tor => TransportKind::Tor,
        };

        let _ = kind;
        Ok(PreparedCall {
            call_id,
            transfer_id,
            from_host,
            to_host,
            from_peer,
            to_peer,
            path,
            transport_kind,
            caller_profile,
            target_profile,
            target_max_request_bytes,
            caller_queues,
            target_queues,
            target_inbound_sem,
            target_host_cancel,
            transfer_guard: TransferRegistrationGuard {
                network: Arc::clone(self),
                transfer_id,
                lease: lease.clone(),
                active: true,
            },
            disconnect,
            lease,
        })
    }

    fn evaluate_fault(
        &self,
        prepared: &PreparedCall,
        op: &OperationId,
        kind: CallKind,
        payload: &Bytes,
    ) -> Option<SimFaultAction> {
        let hooks = {
            let state = self.state.lock().expect("sim network lock poisoned");
            state.faults.snapshot_hooks()
        };

        if !hooks.is_empty() {
            let ctx = FaultCallContext {
                call_id: prepared.call_id,
                sim_time_ns: self.scheduler.now().as_nanos(),
                from_host: prepared.from_host,
                to_host: prepared.to_host,
                from_peer: prepared.from_peer.clone(),
                to_peer: prepared.to_peer.clone(),
                op: op.clone(),
                kind,
                transport: prepared.transport_kind,
                payload: payload.clone(),
            };
            for hook in hooks {
                if let FaultDecision::Inject(action) = hook.on_call(&ctx) {
                    self.core.record_trace(
                        Some(prepared.from_host),
                        TraceEventKind::NetFaultInjected,
                        format!(
                            "call={} to={} op={} fault={}",
                            prepared.call_id,
                            prepared.to_host,
                            op,
                            action.tag()
                        ),
                    );
                    return Some(action);
                }
            }
        }

        let rule_fault = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            state
                .faults
                .take_rule_fault(prepared.from_host, prepared.to_host, op)
        };
        if let Some(action) = &rule_fault {
            self.core.record_trace(
                Some(prepared.from_host),
                TraceEventKind::NetFaultInjected,
                format!(
                    "call={} to={} op={} fault={}",
                    prepared.call_id,
                    prepared.to_host,
                    op,
                    action.tag()
                ),
            );
        }
        rule_fault
    }

    fn sample_leg_delay(
        &self,
        path: ResolvedPath,
        caller_profile: &NetworkProfile,
        target_profile: &NetworkProfile,
        is_forward: bool,
    ) -> DurationNs {
        let (base, max_jitter, quantum) = match path {
            ResolvedPath::Direct => {
                let a = caller_profile.access_link();
                let b = target_profile.access_link();
                let (fwd, ret) = direct_one_way_base_delays(a, b);
                let (max_j, q) = direct_leg_jitter_bounds(a, b);
                (if is_forward { fwd } else { ret }, max_j, q)
            }
            ResolvedPath::Tor => {
                let a = caller_profile
                    .tor_circuit()
                    .unwrap_or_else(TorCircuitProfile::standard);
                let b = target_profile
                    .tor_circuit()
                    .unwrap_or_else(TorCircuitProfile::standard);
                let (fwd, ret) = tor_one_way_base_delays(a, b);
                let (max_j, q) = tor_leg_jitter_bounds(a, b);
                (if is_forward { fwd } else { ret }, max_j, q)
            }
        };

        if max_jitter.is_zero() {
            return base;
        }
        let jitter = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            sample_quantized_jitter(max_jitter, quantum, &mut state.jitter_rng)
        };
        base.saturating_add(jitter)
    }

    fn sample_drop(
        &self,
        path: ResolvedPath,
        caller_profile: &NetworkProfile,
        target_profile: &NetworkProfile,
        mid_stream: bool,
    ) -> bool {
        let a_link = caller_profile.access_link();
        let b_link = target_profile.access_link();
        let mut rates: [DropRate; 4] = [
            if mid_stream {
                a_link.mid_stream_drop_rate
            } else {
                a_link.drop_rate
            },
            if mid_stream {
                b_link.mid_stream_drop_rate
            } else {
                b_link.drop_rate
            },
            DropRate::ZERO,
            DropRate::ZERO,
        ];
        if path == ResolvedPath::Tor {
            if let Some(a_tor) = caller_profile.tor_circuit() {
                rates[2] = if mid_stream {
                    a_tor.mid_stream_drop_rate
                } else {
                    a_tor.drop_rate
                };
            }
            if let Some(b_tor) = target_profile.tor_circuit() {
                rates[3] = if mid_stream {
                    b_tor.mid_stream_drop_rate
                } else {
                    b_tor.drop_rate
                };
            }
        }
        if rates.iter().all(|r| r.is_zero()) {
            return false;
        }

        let mut state = self.state.lock().expect("sim network lock poisoned");
        for rate in rates {
            if rate.sample(&mut state.drop_rng) {
                return true;
            }
        }
        false
    }

    fn lookup_target_handler(
        &self,
        target_host: HostId,
    ) -> Result<Arc<dyn PeerHandler>, TransportError> {
        let state = self.state.lock().expect("sim network lock poisoned");
        let Some(target) = state.hosts.get(&target_host) else {
            return Err(TransportError::Unreachable);
        };
        if target.state != HostState::Running {
            return Err(TransportError::Unreachable);
        }
        target.handler.clone().ok_or(TransportError::Unreachable)
    }

    fn check_return_path_live(
        &self,
        from_host: HostId,
        to_host: HostId,
    ) -> Result<(), TransportError> {
        let state = self.state.lock().expect("sim network lock poisoned");
        let target_running = state
            .hosts
            .get(&to_host)
            .is_some_and(|h| h.state == HostState::Running);
        if !target_running {
            return Err(TransportError::Unreachable);
        }
        if state.partitions.contains(&(to_host, from_host)) {
            return Err(TransportError::Unreachable);
        }
        Ok(())
    }

    fn begin_rx_bytes(
        self: &Arc<Self>,
        host_id: HostId,
        op: OperationId,
        progress: RxProgress,
        counter: Option<OutboundWireCounter>,
        counter_scoped: bool,
    ) -> RxByteGuard {
        let rx_id = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let id = state.next_rx_id;
            state.next_rx_id = state
                .next_rx_id
                .checked_add(1)
                .expect("sim network rx tracker id exhausted");
            if let Some(host) = state.hosts.get_mut(&host_id) {
                host.active_rx.insert(
                    id,
                    ActiveRx {
                        op,
                        progress,
                        counter,
                        counter_scoped,
                    },
                );
            }
            id
        };
        RxByteGuard {
            network: Arc::clone(self),
            host_id,
            rx_id,
            finished: false,
        }
    }

    fn finish_rx_bytes(&self, host_id: HostId, rx_id: u64, completed_full: bool) {
        let now = self.scheduler.now();
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if let Some(host) = state.hosts.get_mut(&host_id)
            && let Some(active) = host.active_rx.remove(&rx_id)
        {
            let bytes = if completed_full {
                active.progress.total_bytes
            } else {
                active.progress.bytes_at(now)
            };
            host.telemetry.rx_bytes = host.telemetry.rx_bytes.saturating_add(bytes);
            if bytes > 0 {
                if !active.counter_scoped {
                    let entry = host.unscoped_rx_by_op.entry(active.op.clone()).or_insert(0);
                    *entry = entry.saturating_add(bytes);
                }
                host.telemetry
                    .per_operation
                    .entry(active.op)
                    .or_default()
                    .add_rx(bytes);
            }
            if let Some(counter) = active.counter {
                counter.add_rx(bytes);
            }
        }
    }

    fn record_network_drop(&self, caller_host: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&caller_host) {
            host.telemetry.network_drops = host.telemetry.network_drops.saturating_add(1);
        }
    }

    fn record_request_sent(&self, from_host: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&from_host) {
            host.telemetry.requests_sent = host.telemetry.requests_sent.saturating_add(1);
        }
    }

    fn record_request_received(&self, to_host: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&to_host) {
            host.telemetry.requests_received = host.telemetry.requests_received.saturating_add(1);
        }
    }

    fn record_request_completed(
        &self,
        from_host: HostId,
        call_id: Option<u64>,
        result: Result<usize, TransportError>,
    ) {
        let call_tag = match call_id {
            Some(id) => format!("call={id}"),
            None => "call=none".to_string(),
        };
        let detail = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            if let Some(host) = state.hosts.get_mut(&from_host) {
                match result {
                    Ok(bytes) => {
                        host.telemetry.requests_succeeded =
                            host.telemetry.requests_succeeded.saturating_add(1);
                        format!("{call_tag} outcome=ok resp_bytes={bytes}")
                    }
                    Err(err) => {
                        host.telemetry.requests_failed =
                            host.telemetry.requests_failed.saturating_add(1);
                        host.telemetry.record_error(err);
                        format!("{call_tag} outcome=err error={err:?}")
                    }
                }
            } else {
                match result {
                    Ok(bytes) => format!("{call_tag} outcome=ok resp_bytes={bytes}"),
                    Err(err) => format!("{call_tag} outcome=err error={err:?}"),
                }
            }
        };
        self.core
            .record_trace(Some(from_host), TraceEventKind::NetRequestCompleted, detail);
    }

    fn record_stream_open_result(&self, from_host: HostId, result: Result<(), TransportError>) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&from_host) {
            match result {
                Ok(()) => {
                    host.telemetry.streams_opened = host.telemetry.streams_opened.saturating_add(1);
                }
                Err(err) => {
                    host.telemetry.streams_open_failed =
                        host.telemetry.streams_open_failed.saturating_add(1);
                    host.telemetry.record_error(err);
                }
            }
        }
    }

    fn record_stream_received(&self, to_host: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&to_host) {
            host.telemetry.streams_received = host.telemetry.streams_received.saturating_add(1);
        }
    }

    fn record_stream_chunk_stats(&self, from_host: HostId, to_host: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(target) = state.hosts.get_mut(&to_host) {
            target.telemetry.stream_chunks_sent =
                target.telemetry.stream_chunks_sent.saturating_add(1);
        }
        if let Some(caller) = state.hosts.get_mut(&from_host) {
            caller.telemetry.stream_chunks_received =
                caller.telemetry.stream_chunks_received.saturating_add(1);
        }
    }

    fn record_stream_error(&self, from_host: HostId, err: TransportError) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&from_host) {
            host.telemetry.record_error(err);
        }
    }

    async fn deliver_forward_leg(
        self: &Arc<Self>,
        prepared: &PreparedCall,
        circuit: Option<&Arc<TorCircuit>>,
        bytes: u64,
        allow_drop: bool,
    ) -> Result<(), TransportError> {
        let _phase =
            TransferPhaseGuard::enter(self, prepared.transfer_id, TransferPhase::Forward, circuit)?;

        let delay = self.sample_leg_delay(
            prepared.path,
            &prepared.caller_profile,
            &prepared.target_profile,
            true,
        );
        let dropped = allow_drop
            && self.sample_drop(
                prepared.path,
                &prepared.caller_profile,
                &prepared.target_profile,
                false,
            );

        let rx_slot = if !dropped && bytes > 0 {
            let slot = prepared.lease.alloc_rx_slot();
            Some(RxSlotGuard::new(prepared.lease.clone(), slot))
        } else {
            None
        };
        let on_rx_started = rx_slot.as_ref().map(|slot_guard| {
            let net = Arc::clone(self);
            let to_host = prepared.to_host;
            let lease = prepared.lease.clone();
            let slot = slot_guard.slot;
            let op = lease.op().clone();
            Box::new(move |progress: RxProgress| {
                if lease.is_disconnected() {
                    return;
                }
                let guard =
                    net.begin_rx_bytes(to_host, op, progress, None, lease.has_wire_counter());
                lease.store_rx_guard(slot, guard);
            }) as Box<dyn FnOnce(RxProgress) + Send + 'static>
        });

        let delivery = WireDelivery {
            scheduler: self.scheduler.clone(),
            bytes,
            sender_uplink: Arc::clone(&prepared.caller_queues.uplink),
            sender_uplink_bps: prepared.caller_profile.access_link().uplink_bps,
            sender_tx_counter: prepared.lease.outbound_wire_counter(),
            sender_op: Some(prepared.lease.op().clone()),
            sender_counter_scoped: prepared.lease.has_wire_counter(),
            receiver_downlink: Arc::clone(&prepared.target_queues.downlink),
            receiver_downlink_bps: prepared.target_profile.access_link().downlink_bps,
            tor_circuit_queue: circuit.map(|c| c.fwd_queue()),
            one_way_delay: delay,
            disconnect: &prepared.disconnect,
            cancel_tracker: prepared.lease.cancel_tracker(),
            on_rx_started,
        };
        deliver_wire_frame(delivery).await?;

        if circuit.is_some_and(|c| c.is_closed()) {
            return Err(TransportError::Unreachable);
        }

        if dropped {
            self.record_network_drop(prepared.from_host);
            if let Some(c) = circuit {
                self.collapse_tor_circuit(c, "dropped");
            }
            return Err(TransportError::Unreachable);
        }

        if let Some(slot_guard) = rx_slot {
            slot_guard.finish();
        }
        if let Some(c) = circuit {
            c.touch_activity(self.scheduler.now());
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn deliver_return_leg(
        self: &Arc<Self>,
        transfer_id: u64,
        from_host: HostId,
        to_host: HostId,
        path: ResolvedPath,
        caller_profile: &NetworkProfile,
        target_profile: &NetworkProfile,
        caller_queues: &HostLinkQueues,
        target_queues: &HostLinkQueues,
        circuit: Option<&Arc<TorCircuit>>,
        disconnect: &CancellationToken,
        lease: &TransferLease,
        bytes: u64,
        mid_stream: bool,
        allow_drop: bool,
    ) -> Result<(), TransportError> {
        let _phase = TransferPhaseGuard::enter(self, transfer_id, TransferPhase::Return, circuit)?;

        let delay = self.sample_leg_delay(path, caller_profile, target_profile, false);
        let dropped =
            allow_drop && self.sample_drop(path, caller_profile, target_profile, mid_stream);

        let rx_slot = if !dropped && bytes > 0 {
            let slot = lease.alloc_rx_slot();
            Some(RxSlotGuard::new(lease.clone(), slot))
        } else {
            None
        };
        let on_rx_started = rx_slot.as_ref().map(|slot_guard| {
            let net = Arc::clone(self);
            let lease_clone = lease.clone();
            let slot = slot_guard.slot;
            let op = lease_clone.op().clone();
            Box::new(move |progress: RxProgress| {
                if lease_clone.is_disconnected() {
                    return;
                }
                let guard = net.begin_rx_bytes(
                    from_host,
                    op,
                    progress,
                    lease_clone.outbound_wire_counter(),
                    lease_clone.has_wire_counter(),
                );
                lease_clone.store_rx_guard(slot, guard);
            }) as Box<dyn FnOnce(RxProgress) + Send + 'static>
        });

        let delivery = WireDelivery {
            scheduler: self.scheduler.clone(),
            bytes,
            sender_uplink: Arc::clone(&target_queues.uplink),
            sender_uplink_bps: target_profile.access_link().uplink_bps,
            sender_tx_counter: None,
            sender_op: Some(lease.op().clone()),
            sender_counter_scoped: lease.has_wire_counter(),
            receiver_downlink: Arc::clone(&caller_queues.downlink),
            receiver_downlink_bps: caller_profile.access_link().downlink_bps,
            tor_circuit_queue: circuit.map(|c| c.rev_queue()),
            one_way_delay: delay,
            disconnect,
            cancel_tracker: lease.cancel_tracker(),
            on_rx_started,
        };
        deliver_wire_frame(delivery).await?;

        self.check_return_path_live(from_host, to_host)?;
        if circuit.is_some_and(|c| c.is_closed()) {
            return Err(TransportError::Unreachable);
        }

        if dropped {
            self.record_network_drop(from_host);
            if let Some(c) = circuit {
                self.collapse_tor_circuit(c, "collapsed");
            }
            return Err(TransportError::Unreachable);
        }

        if let Some(slot_guard) = rx_slot {
            slot_guard.finish();
        }
        if let Some(c) = circuit {
            c.touch_activity(self.scheduler.now());
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Per-host SimPeerTransport implementing collective_transport::PeerTransport
// ---------------------------------------------------------------------------

/// Simulated runtime-neutral [`PeerTransport`] bound to one simulated host boot
/// generation (ADRs 0005 and 0006).
///
/// [`PeerTransport::request`] and [`PeerTransport::open_stream`] carry real
/// wire bytes. The receiver rejects oversized requests and stream opens with
/// [`TransportError::Rejected`] before dispatch to its [`PeerHandler`].
/// Callers must verify received object bytes against their CIDs even when
/// transport succeeds.
///
/// Streams pull one chunk at a time and hold any configured concurrency
/// permits beyond the open call. Dropping a stream early cancels the handler
/// and releases the permits on both hosts.
#[derive(Clone)]
pub struct SimPeerTransport {
    host_id: HostId,
    boot_generation: u64,
    clock: SimClock,
    host_cancel: CancellationToken,
    network: Arc<SimNetwork>,
}

impl fmt::Debug for SimPeerTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimPeerTransport")
            .field("host_id", &self.host_id)
            .field("boot_generation", &self.boot_generation)
            .field("cancelled", &self.host_cancel.is_cancelled())
            .finish()
    }
}

impl SimPeerTransport {
    pub(crate) fn new(
        host_id: HostId,
        boot_generation: u64,
        clock: SimClock,
        host_cancel: CancellationToken,
        network: Arc<SimNetwork>,
    ) -> Self {
        Self {
            host_id,
            boot_generation,
            clock,
            host_cancel,
            network,
        }
    }

    /// Return the owning [`HostId`].
    #[must_use]
    pub const fn host_id(&self) -> HostId {
        self.host_id
    }

    /// Return the boot generation this transport is bound to.
    #[must_use]
    pub const fn boot_generation(&self) -> u64 {
        self.boot_generation
    }

    pub(crate) fn register_handler(&self, handler: Arc<dyn PeerHandler>) -> bool {
        self.network
            .register_handler(self.host_id, Some(self.boot_generation), handler)
    }

    pub(crate) fn clear_handler(&self) -> bool {
        self.network
            .clear_handler(self.host_id, Some(self.boot_generation))
    }

    pub(crate) fn outbound_available_permits(&self) -> Option<usize> {
        self.network
            .host_outbound_available_permits(self.host_id)
            .flatten()
    }

    pub(crate) fn inbound_available_permits(&self) -> Option<usize> {
        self.network
            .host_inbound_available_permits(self.host_id)
            .flatten()
    }
    /// Return exact current integer wire telemetry (including
    /// per-[`OperationId`] `tx_bytes`/`rx_bytes`) for the owning simulated
    /// host.
    #[must_use]
    pub fn telemetry(&self) -> HostNetworkTelemetry {
        self.network
            .host_telemetry(self.host_id)
            .unwrap_or_default()
    }

    /// Return exact current per-[`OperationId`] `tx_bytes`/`rx_bytes` telemetry
    /// for this simulated host excluding calls initiated with an attached
    /// [`OutboundWireCounter`] (both caller-side requests and responder-side
    /// replies/chunks).
    #[must_use]
    pub fn unscoped_per_operation_telemetry(
        &self,
    ) -> BTreeMap<OperationId, OperationWireTelemetry> {
        self.network
            .host_unscoped_per_operation_telemetry(self.host_id)
            .unwrap_or_default()
    }

    /// Execute a bounded request-response call identical to
    /// [`PeerTransport::request`], attaching `wire_counter` to record exact
    /// caller-side wire bytes (`tx_bytes` + `rx_bytes`) for this call only.
    pub fn request_with_wire_counter<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
        wire_counter: OutboundWireCounter,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.request_inner(peer, op, payload, opts, Some(wire_counter))
    }

    /// Open a chunked stream identical to [`PeerTransport::open_stream`],
    /// attaching `wire_counter` to record exact caller-side wire bytes across
    /// the stream-open request and all chunks delivered on this stream.
    pub fn open_stream_with_wire_counter<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
        wire_counter: OutboundWireCounter,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.open_stream_inner(peer, op, payload, opts, Some(wire_counter))
    }

    fn request_inner<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
        wire_counter: Option<OutboundWireCounter>,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if self.host_cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }

            self.network.record_request_sent(self.host_id);

            if opts.cancel.is_cancelled() {
                self.network.record_request_completed(
                    self.host_id,
                    None,
                    Err(TransportError::Cancelled),
                );
                return Err(TransportError::Cancelled);
            }

            let prepared = match self.network.prepare_call(
                self.host_id,
                self.boot_generation,
                peer,
                op.clone(),
                CallKind::Request,
                wire_counter,
            ) {
                Ok(p) => p,
                Err(err) => {
                    self.network
                        .record_request_completed(self.host_id, None, Err(err));
                    return Err(err);
                }
            };

            let call_id = prepared.call_id;
            let outcome_guard = RequestOutcomeGuard {
                network: Arc::clone(&self.network),
                from_host: self.host_id,
                call_id: Some(call_id),
                finished: false,
            };

            self.network.core.record_trace(
                Some(self.host_id),
                TraceEventKind::NetRequestSent,
                format!(
                    "call={call_id} to={} op={op} bytes={} transport={}",
                    prepared.to_host,
                    payload.len(),
                    prepared.transport_kind
                ),
            );

            let fault = self
                .network
                .evaluate_fault(&prepared, &op, CallKind::Request, &payload);

            let call_inner = execute_request(
                Arc::clone(&self.network),
                prepared,
                op,
                payload,
                opts.max_response_bytes,
                fault,
            );

            let timed = pin!(timeout(&self.clock, opts.timeout, call_inner));
            let result =
                match select_biased_3(self.host_cancel.cancelled(), opts.cancel.cancelled(), timed)
                    .await
                {
                    Either3::First(()) | Either3::Second(()) => Err(TransportError::Cancelled),
                    Either3::Third(Ok(res)) => res,
                    Either3::Third(Err(_timeout)) => Err(TransportError::TimedOut),
                };

            match &result {
                Ok(bytes) => outcome_guard.complete(Ok(bytes.len())),
                Err(err) => outcome_guard.complete(Err(*err)),
            }
            result
        })
    }

    fn open_stream_inner<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
        wire_counter: Option<OutboundWireCounter>,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            if self.host_cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }

            if opts.cancel.is_cancelled() {
                self.network
                    .record_stream_open_result(self.host_id, Err(TransportError::Cancelled));
                return Err(TransportError::Cancelled);
            }

            let prepared = match self.network.prepare_call(
                self.host_id,
                self.boot_generation,
                peer,
                op.clone(),
                CallKind::OpenStream,
                wire_counter,
            ) {
                Ok(p) => p,
                Err(err) => {
                    self.network
                        .record_stream_open_result(self.host_id, Err(err));
                    return Err(err);
                }
            };

            let call_id = prepared.call_id;
            let to_host = prepared.to_host;
            let open_outcome_guard = StreamOpenOutcomeGuard {
                network: Arc::clone(&self.network),
                from_host: self.host_id,
                to_host,
                call_id,
                finished: false,
            };
            self.network.core.record_trace(
                Some(self.host_id),
                TraceEventKind::NetStreamOpened,
                format!(
                    "call={call_id} to={to_host} op={op} bytes={} transport={}",
                    payload.len(),
                    prepared.transport_kind
                ),
            );

            let fault = self
                .network
                .evaluate_fault(&prepared, &op, CallKind::OpenStream, &payload);

            let open_inner = execute_open_stream(
                Arc::clone(&self.network),
                prepared,
                op,
                payload,
                opts.clone(),
                self.host_cancel.clone(),
                self.clock.clone(),
                fault,
            );

            let timed = pin!(timeout(&self.clock, opts.open_timeout, open_inner));
            let result =
                match select_biased_3(self.host_cancel.cancelled(), opts.cancel.cancelled(), timed)
                    .await
                {
                    Either3::First(()) | Either3::Second(()) => Err(TransportError::Cancelled),
                    Either3::Third(Ok(res)) => res,
                    Either3::Third(Err(_timeout)) => Err(TransportError::TimedOut),
                };

            match result {
                Ok(stream) => {
                    open_outcome_guard.complete(Ok(()));
                    Ok(stream)
                }
                Err(err) => {
                    open_outcome_guard.complete(Err(err));
                    Err(err)
                }
            }
        })
    }
}

impl PeerTransport for SimPeerTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.request_inner(peer, op, payload, opts, None)
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.open_stream_inner(peer, op, payload, opts, None)
    }
}

async fn execute_silent_drop(
    network: &Arc<SimNetwork>,
    prepared: &PreparedCall,
    circuit: Option<&Arc<TorCircuit>>,
    payload_len: u64,
) -> Result<(), TransportError> {
    {
        let _phase = TransferPhaseGuard::enter(
            network,
            prepared.transfer_id,
            TransferPhase::Forward,
            circuit,
        )?;
        let start_fut = pin!(prepared.caller_queues.uplink.start_tracked(
            payload_len,
            prepared.caller_profile.access_link().uplink_bps,
            Some(prepared.lease.cancel_tracker()),
            prepared.lease.outbound_wire_counter(),
            Some(prepared.lease.op().clone()),
            prepared.lease.has_wire_counter(),
        ));
        let started = match select_biased(prepared.disconnect.cancelled(), start_fut).await {
            Either::First(()) => return Err(TransportError::Unreachable),
            Either::Second(s) => s,
        };
        let finish_fut = pin!(started);
        match select_biased(prepared.disconnect.cancelled(), finish_fut).await {
            Either::First(()) => return Err(TransportError::Unreachable),
            Either::Second(()) => {}
        }
    }
    // Packet vanished after leaving the caller's uplink; wait silently until
    // caller timeout, cancellation, or host/symmetric disconnect.
    prepared.disconnect.cancelled().await;
    Err(TransportError::Unreachable)
}

async fn execute_request(
    network: Arc<SimNetwork>,
    prepared: PreparedCall,
    op: OperationId,
    payload: Bytes,
    max_response_bytes: usize,
    fault: Option<SimFaultAction>,
) -> Result<Bytes, TransportError> {
    if let Some(SimFaultAction::Fail(err)) = fault {
        return Err(err);
    }

    let circuit = network.ensure_tor_circuit(&prepared).await?;

    if matches!(fault, Some(SimFaultAction::SilentDrop)) {
        execute_silent_drop(&network, &prepared, circuit.as_ref(), payload.len() as u64).await?;
        return Err(TransportError::Unreachable);
    }

    // Receiver-side transport-edge request cap enforcement (ADR 0006, ADR 0008):
    // pace up to `max_request_bytes + 1` bytes on the wire before rejecting with
    // `Rejected` without invoking `PeerHandler`, matching incremental
    // response-cap accounting for hostile oversized traffic.
    if payload.len() > prepared.target_max_request_bytes {
        let reject_wire_bytes = (prepared.target_max_request_bytes as u64)
            .saturating_add(1)
            .min(payload.len() as u64);
        network
            .deliver_forward_leg(&prepared, circuit.as_ref(), reject_wire_bytes, true)
            .await?;
        network
            .deliver_return_leg(
                prepared.transfer_id,
                prepared.from_host,
                prepared.to_host,
                prepared.path,
                &prepared.caller_profile,
                &prepared.target_profile,
                &prepared.caller_queues,
                &prepared.target_queues,
                circuit.as_ref(),
                &prepared.disconnect,
                &prepared.lease,
                0,
                false,
                true,
            )
            .await?;
        return Err(TransportError::Rejected);
    }

    network
        .deliver_forward_leg(&prepared, circuit.as_ref(), payload.len() as u64, true)
        .await?;

    // Acquire target inbound concurrency permit if configured and attach it to
    // the network-owned transfer lease so lifecycle disconnects release it
    // immediately.
    if let Some(sem) = &prepared.target_inbound_sem {
        match Arc::clone(sem).try_acquire_owned() {
            Ok(permit) => prepared.lease.set_inbound_permit(permit)?,
            Err(_) => {
                network
                    .deliver_return_leg(
                        prepared.transfer_id,
                        prepared.from_host,
                        prepared.to_host,
                        prepared.path,
                        &prepared.caller_profile,
                        &prepared.target_profile,
                        &prepared.caller_queues,
                        &prepared.target_queues,
                        circuit.as_ref(),
                        &prepared.disconnect,
                        &prepared.lease,
                        0,
                        false,
                        false,
                    )
                    .await?;
                return Err(TransportError::Overloaded);
            }
        }
    }

    // Handle faults that synthesize or short-circuit the response directly.
    match &fault {
        Some(SimFaultAction::MalformedResponse) => {
            network
                .deliver_return_leg(
                    prepared.transfer_id,
                    prepared.from_host,
                    prepared.to_host,
                    prepared.path,
                    &prepared.caller_profile,
                    &prepared.target_profile,
                    &prepared.caller_queues,
                    &prepared.target_queues,
                    circuit.as_ref(),
                    &prepared.disconnect,
                    &prepared.lease,
                    0,
                    false,
                    false,
                )
                .await?;
            return Err(TransportError::MalformedResponse);
        }
        Some(SimFaultAction::OversizedResponse { extra_bytes }) => {
            let synthetic_len =
                (max_response_bytes as u64).saturating_add((*extra_bytes).max(1) as u64);
            let wire_bytes = (max_response_bytes as u64)
                .saturating_add(1)
                .min(synthetic_len);
            network
                .deliver_return_leg(
                    prepared.transfer_id,
                    prepared.from_host,
                    prepared.to_host,
                    prepared.path,
                    &prepared.caller_profile,
                    &prepared.target_profile,
                    &prepared.caller_queues,
                    &prepared.target_queues,
                    circuit.as_ref(),
                    &prepared.disconnect,
                    &prepared.lease,
                    wire_bytes,
                    false,
                    false,
                )
                .await?;
            return Err(TransportError::MalformedResponse);
        }
        Some(SimFaultAction::MidStreamDrop { .. }) => {
            network.record_network_drop(prepared.from_host);
            if let Some(c) = circuit.as_ref() {
                network.collapse_tor_circuit(c, "fault_mid_stream_drop");
            }
            return Err(TransportError::Unreachable);
        }
        Some(SimFaultAction::ReturnBytes(bytes)) => {
            let bytes = bytes.clone();
            return send_request_response(
                &network,
                &prepared,
                circuit.as_ref(),
                bytes,
                max_response_bytes,
            )
            .await;
        }
        Some(SimFaultAction::Tarpit {
            initial_delay,
            per_chunk_delay,
            chunk_bytes,
            ..
        }) => {
            let total_delay = initial_delay.saturating_add(*per_chunk_delay);
            let wait = pin!(NetworkDelay::new_tracked(
                network.scheduler.clone(),
                total_delay,
                Some(prepared.lease.cancel_tracker()),
            ));
            if let Either::First(()) = select_biased(prepared.disconnect.cancelled(), wait).await {
                return Err(TransportError::Unreachable);
            }
            let len = (*chunk_bytes).max(1);
            let bytes = Bytes::from(vec![0xAAu8; len]);
            return send_request_response(
                &network,
                &prepared,
                circuit.as_ref(),
                bytes,
                max_response_bytes,
            )
            .await;
        }
        Some(SimFaultAction::CorruptBytes { .. }) | None => {}
        Some(SimFaultAction::Fail(_) | SimFaultAction::SilentDrop) => unreachable!(),
    }

    let handler = network.lookup_target_handler(prepared.to_host)?;
    network.record_request_received(prepared.to_host);

    // Link inbound handler cancellation to BOTH target host lifecycle and
    // caller request drop/cancellation/timeout via `CancelFirstFuture` so
    // `ctx.cancel()` always fires synchronously BEFORE `handler_fut` drops,
    // and register it on `prepared.lease` so eager lifecycle disconnect cancels
    // it immediately even if the caller's task is frozen in sleep.
    let handler_cancel = prepared.target_host_cancel.child_token();
    prepared.lease.set_handler_cancel(handler_cancel.clone())?;
    let ctx = PeerContext::authenticated(
        prepared.from_peer.clone(),
        prepared.transport_kind,
        handler_cancel.clone(),
    );

    let mut guarded_handler = CancelFirstFuture::new(
        handler_cancel.drop_guard(),
        handler.handle_request(&ctx, op, payload),
    );
    let handler_res =
        match select_biased(prepared.disconnect.cancelled(), &mut guarded_handler).await {
            Either::First(()) => return Err(TransportError::Unreachable),
            Either::Second(res) => res,
        };
    prepared.lease.clear_handler_cancel();
    if let Some(guard) = guarded_handler.take_guard() {
        let _ = guard.disarm();
    }

    let mut response = match handler_res {
        Ok(bytes) => bytes,
        Err(err) => {
            // Propagate handler error back across the return leg.
            network
                .deliver_return_leg(
                    prepared.transfer_id,
                    prepared.from_host,
                    prepared.to_host,
                    prepared.path,
                    &prepared.caller_profile,
                    &prepared.target_profile,
                    &prepared.caller_queues,
                    &prepared.target_queues,
                    circuit.as_ref(),
                    &prepared.disconnect,
                    &prepared.lease,
                    0,
                    false,
                    true,
                )
                .await?;
            return Err(err);
        }
    };

    if let Some(SimFaultAction::CorruptBytes {
        byte_offset,
        xor_mask,
        ..
    }) = fault
    {
        response = apply_bit_flip(response, byte_offset, xor_mask);
    }

    send_request_response(
        &network,
        &prepared,
        circuit.as_ref(),
        response,
        max_response_bytes,
    )
    .await
}

async fn send_request_response(
    network: &Arc<SimNetwork>,
    prepared: &PreparedCall,
    circuit: Option<&Arc<TorCircuit>>,
    response: Bytes,
    max_response_bytes: usize,
) -> Result<Bytes, TransportError> {
    let oversized = response.len() > max_response_bytes;
    let wire_bytes = if oversized {
        (max_response_bytes as u64)
            .saturating_add(1)
            .min(response.len() as u64)
    } else {
        response.len() as u64
    };

    network
        .deliver_return_leg(
            prepared.transfer_id,
            prepared.from_host,
            prepared.to_host,
            prepared.path,
            &prepared.caller_profile,
            &prepared.target_profile,
            &prepared.caller_queues,
            &prepared.target_queues,
            circuit,
            &prepared.disconnect,
            &prepared.lease,
            wire_bytes,
            false,
            true,
        )
        .await?;

    if oversized {
        Err(TransportError::MalformedResponse)
    } else {
        Ok(response)
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_open_stream(
    network: Arc<SimNetwork>,
    prepared: PreparedCall,
    op: OperationId,
    payload: Bytes,
    opts: StreamOptions,
    caller_host_cancel: CancellationToken,
    caller_clock: SimClock,
    fault: Option<SimFaultAction>,
) -> Result<BoxChunkStream, TransportError> {
    if let Some(SimFaultAction::Fail(err)) = fault {
        return Err(err);
    }

    let circuit = network.ensure_tor_circuit(&prepared).await?;

    if matches!(fault, Some(SimFaultAction::SilentDrop)) {
        execute_silent_drop(&network, &prepared, circuit.as_ref(), payload.len() as u64).await?;
        return Err(TransportError::Unreachable);
    }

    // Receiver-side transport-edge request cap enforcement (ADR 0006, ADR 0008).
    if payload.len() > prepared.target_max_request_bytes {
        let reject_wire_bytes = (prepared.target_max_request_bytes as u64)
            .saturating_add(1)
            .min(payload.len() as u64);
        network
            .deliver_forward_leg(&prepared, circuit.as_ref(), reject_wire_bytes, true)
            .await?;
        network
            .deliver_return_leg(
                prepared.transfer_id,
                prepared.from_host,
                prepared.to_host,
                prepared.path,
                &prepared.caller_profile,
                &prepared.target_profile,
                &prepared.caller_queues,
                &prepared.target_queues,
                circuit.as_ref(),
                &prepared.disconnect,
                &prepared.lease,
                0,
                false,
                true,
            )
            .await?;
        return Err(TransportError::Rejected);
    }

    network
        .deliver_forward_leg(&prepared, circuit.as_ref(), payload.len() as u64, true)
        .await?;

    if let Some(sem) = &prepared.target_inbound_sem {
        match Arc::clone(sem).try_acquire_owned() {
            Ok(permit) => prepared.lease.set_inbound_permit(permit)?,
            Err(_) => {
                network
                    .deliver_return_leg(
                        prepared.transfer_id,
                        prepared.from_host,
                        prepared.to_host,
                        prepared.path,
                        &prepared.caller_profile,
                        &prepared.target_profile,
                        &prepared.caller_queues,
                        &prepared.target_queues,
                        circuit.as_ref(),
                        &prepared.disconnect,
                        &prepared.lease,
                        0,
                        false,
                        false,
                    )
                    .await?;
                return Err(TransportError::Overloaded);
            }
        }
    }

    let handler_cancel = prepared.target_host_cancel.child_token();

    let (inner_stream, stream_fault, handler_cancel_guard) = match fault {
        Some(SimFaultAction::MalformedResponse) => {
            network
                .deliver_return_leg(
                    prepared.transfer_id,
                    prepared.from_host,
                    prepared.to_host,
                    prepared.path,
                    &prepared.caller_profile,
                    &prepared.target_profile,
                    &prepared.caller_queues,
                    &prepared.target_queues,
                    circuit.as_ref(),
                    &prepared.disconnect,
                    &prepared.lease,
                    0,
                    false,
                    false,
                )
                .await?;
            return Err(TransportError::MalformedResponse);
        }
        Some(SimFaultAction::ReturnBytes(bytes)) => (
            BoxChunkStream::from_chunks([Ok(bytes)]),
            StreamFault::None,
            handler_cancel.drop_guard(),
        ),
        Some(SimFaultAction::OversizedResponse { extra_bytes }) => {
            // Represent the synthetic oversized chunk strictly by its wire
            // length so incremental cap enforcement, bandwidth pacing,
            // telemetry, and idle timeouts behave identically at every cap
            // size with zero large allocations.
            let synthetic_len =
                (opts.max_chunk_bytes as u64).saturating_add(extra_bytes.max(1) as u64);
            (
                BoxChunkStream::empty(),
                StreamFault::OversizedNextChunk { synthetic_len },
                handler_cancel.drop_guard(),
            )
        }
        Some(SimFaultAction::Tarpit {
            initial_delay,
            per_chunk_delay,
            chunk_bytes,
            total_chunks,
        }) => {
            let wait = pin!(NetworkDelay::new_tracked(
                network.scheduler.clone(),
                initial_delay,
                Some(prepared.lease.cancel_tracker()),
            ));
            if let Either::First(()) = select_biased(prepared.disconnect.cancelled(), wait).await {
                return Err(TransportError::Unreachable);
            }
            let tarpit = BoxChunkStream::new(TarpitChunkStream {
                scheduler: network.scheduler.clone(),
                per_chunk_delay,
                chunk_bytes: chunk_bytes.max(1),
                total_chunks,
                emitted: 0,
                delay_fut: None,
                cancel_tracker: prepared.lease.cancel_tracker(),
            });
            (tarpit, StreamFault::None, handler_cancel.drop_guard())
        }
        other => {
            let handler = network.lookup_target_handler(prepared.to_host)?;
            network.record_stream_received(prepared.to_host);
            prepared.lease.set_handler_cancel(handler_cancel.clone())?;
            let ctx = PeerContext::authenticated(
                prepared.from_peer.clone(),
                prepared.transport_kind,
                handler_cancel.clone(),
            );
            let mut guarded_open = CancelFirstFuture::new(
                handler_cancel.drop_guard(),
                handler.handle_stream(&ctx, op, payload),
            );
            let opened =
                match select_biased(prepared.disconnect.cancelled(), &mut guarded_open).await {
                    Either::First(()) => return Err(TransportError::Unreachable),
                    Either::Second(res) => res,
                };
            let open_cancel_guard = guarded_open
                .take_guard()
                .expect("open cancel guard must remain armed until handoff");
            let stream = match opened {
                Ok(s) => s,
                Err(err) => {
                    prepared.lease.clear_handler_cancel();
                    let _ = open_cancel_guard.disarm();
                    network
                        .deliver_return_leg(
                            prepared.transfer_id,
                            prepared.from_host,
                            prepared.to_host,
                            prepared.path,
                            &prepared.caller_profile,
                            &prepared.target_profile,
                            &prepared.caller_queues,
                            &prepared.target_queues,
                            circuit.as_ref(),
                            &prepared.disconnect,
                            &prepared.lease,
                            0,
                            false,
                            true,
                        )
                        .await?;
                    return Err(err);
                }
            };

            let sf = match other {
                Some(SimFaultAction::CorruptBytes {
                    byte_offset,
                    xor_mask,
                    chunk_index,
                }) => StreamFault::CorruptChunk {
                    target_chunk: chunk_index,
                    byte_offset,
                    xor_mask,
                    corrupted: false,
                },
                Some(SimFaultAction::MidStreamDrop { after_chunks }) => {
                    StreamFault::MidStreamDrop { after_chunks }
                }
                _ => StreamFault::None,
            };
            (stream, sf, open_cancel_guard)
        }
    };

    // Initial stream acceptance return propagation (1/2 RTT, 0 payload bytes).
    network
        .deliver_return_leg(
            prepared.transfer_id,
            prepared.from_host,
            prepared.to_host,
            prepared.path,
            &prepared.caller_profile,
            &prepared.target_profile,
            &prepared.caller_queues,
            &prepared.target_queues,
            circuit.as_ref(),
            &prepared.disconnect,
            &prepared.lease,
            0,
            false,
            true,
        )
        .await?;

    let call_id = prepared.call_id;
    let transfer_id = prepared.transfer_id;
    let from_host = prepared.from_host;
    let to_host = prepared.to_host;
    let disconnect_fut = prepared.disconnect.cancelled();
    let caller_host_cancel_fut = caller_host_cancel.cancelled();

    let resources = Arc::new(StreamResources {
        network: Arc::clone(&network),
        call_id,
        transfer_id,
        from_host,
        to_host,
        path: prepared.path,
        caller_profile: prepared.caller_profile,
        target_profile: prepared.target_profile,
        caller_queues: prepared.caller_queues,
        target_queues: prepared.target_queues,
        disconnect: prepared.disconnect,
        lease: prepared.lease,
        _transfer_guard: prepared.transfer_guard,
        circuit,
    });

    let sim_stream = BoxChunkStream::new(SimChunkStream {
        // `handler_cancel_guard` drops before `inner` so the remote handler
        // sees `ctx.is_cancelled() == true` immediately on early drop.
        handler_cancel_guard: Some(handler_cancel_guard),
        inner: Some(inner_stream),
        resources: Some(resources),
        caller_host_cancel,
        caller_host_cancel_fut,
        disconnect_fut,
        max_chunk_bytes: opts.max_chunk_bytes,
        max_total_bytes: opts.max_total_bytes,
        total_bytes_delivered: 0,
        chunks_delivered: 0,
        fault: stream_fault,
        delivering: None,
    });

    let stream_cancel = opts.cancel.child_token();
    let bounded =
        sim_stream.enforce_limits(opts.max_chunk_bytes, opts.max_total_bytes, stream_cancel);
    let timed = bounded.with_idle_timeout(Arc::new(caller_clock), opts.idle_chunk_timeout);
    let observed = BoxChunkStream::new(TelemetryChunkStream {
        inner: Some(timed),
        network,
        from_host,
        to_host,
        call_id,
        finished: false,
    });
    Ok(observed)
}

// ---------------------------------------------------------------------------
// Pull-based backpressured simulated chunk streams
// ---------------------------------------------------------------------------

enum StreamFault {
    None,
    CorruptChunk {
        target_chunk: usize,
        byte_offset: usize,
        xor_mask: u8,
        corrupted: bool,
    },
    MidStreamDrop {
        after_chunks: usize,
    },
    OversizedNextChunk {
        synthetic_len: u64,
    },
}

struct StreamResources {
    network: Arc<SimNetwork>,
    call_id: u64,
    transfer_id: u64,
    from_host: HostId,
    to_host: HostId,
    path: ResolvedPath,
    caller_profile: NetworkProfile,
    target_profile: NetworkProfile,
    caller_queues: HostLinkQueues,
    target_queues: HostLinkQueues,
    disconnect: CancellationToken,
    lease: TransferLease,
    _transfer_guard: TransferRegistrationGuard,
    circuit: Option<Arc<TorCircuit>>,
}

struct SimChunkStream {
    // Field drop order is significant: `delivering` drops first, then
    // `handler_cancel_guard` drops BEFORE `inner` so any producer woken by
    // `inner` dropping observes `ctx.is_cancelled() == true`, and `resources`
    // drops last releasing permits, Tor circuit refcount, and transfer
    // registration.
    delivering: Option<BoxFuture<'static, Result<Bytes, TransportError>>>,
    handler_cancel_guard: Option<DropGuard>,
    inner: Option<BoxChunkStream>,
    resources: Option<Arc<StreamResources>>,
    caller_host_cancel: CancellationToken,
    caller_host_cancel_fut: CancelledFuture,
    disconnect_fut: CancelledFuture,
    max_chunk_bytes: usize,
    max_total_bytes: Option<u64>,
    total_bytes_delivered: u64,
    chunks_delivered: usize,
    fault: StreamFault,
}

impl SimChunkStream {
    fn check_return_path_live(&self) -> Result<(), TransportError> {
        let Some(res) = &self.resources else {
            return Err(TransportError::Unreachable);
        };
        if res.lease.is_disconnected() || res.disconnect.is_cancelled() {
            return Err(TransportError::Unreachable);
        }
        if res.circuit.as_ref().is_some_and(|c| c.is_closed()) {
            return Err(TransportError::Unreachable);
        }
        res.network
            .check_return_path_live(res.from_host, res.to_host)
    }

    fn abort_cleanup(&mut self) {
        self.delivering = None;
        drop(self.handler_cancel_guard.take());
        self.inner = None;
        if let Some(res) = self.resources.take() {
            res.lease.release_all();
        }
    }

    fn clean_eof_cleanup(&mut self) {
        self.delivering = None;
        if let Some(res) = &self.resources {
            res.lease.clear_handler_cancel();
        }
        if let Some(guard) = self.handler_cancel_guard.take() {
            let _ = guard.disarm();
        }
        self.inner = None;
        if let Some(res) = self.resources.take() {
            res.lease.release_all();
        }
    }
}

impl Drop for SimChunkStream {
    fn drop(&mut self) {
        self.abort_cleanup();
    }
}

impl ChunkStream for SimChunkStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        let this = self.as_mut().get_mut();
        if this.resources.is_none() {
            return Poll::Ready(None);
        }

        // Priority 1: local host shutdown cancels immediately.
        if this.caller_host_cancel.is_cancelled()
            || Pin::new(&mut this.caller_host_cancel_fut)
                .poll(cx)
                .is_ready()
        {
            this.abort_cleanup();
            return Poll::Ready(Some(Err(TransportError::Cancelled)));
        }

        // Priority 2: remote host offline, Tor circuit collapse, or network
        // partition collapses the stream immediately with Unreachable (never
        // MalformedResponse).
        let lease_disconnected = this
            .resources
            .as_ref()
            .is_some_and(|res| res.lease.is_disconnected());
        if lease_disconnected || Pin::new(&mut this.disconnect_fut).poll(cx).is_ready() {
            this.abort_cleanup();
            return Poll::Ready(Some(Err(TransportError::Unreachable)));
        }

        loop {
            if let Some(fut) = this.delivering.as_mut() {
                return match fut.as_mut().poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Ok(chunk)) => {
                        this.delivering = None;
                        this.chunks_delivered = this.chunks_delivered.saturating_add(1);
                        this.total_bytes_delivered = this
                            .total_bytes_delivered
                            .saturating_add(chunk.len() as u64);
                        if let Some(res) = &this.resources {
                            res.network
                                .record_stream_chunk_stats(res.from_host, res.to_host);
                            res.network.core.record_trace(
                                Some(res.from_host),
                                TraceEventKind::NetStreamChunkDelivered,
                                format!(
                                    "call={} chunk={} bytes={}",
                                    res.call_id,
                                    this.chunks_delivered - 1,
                                    chunk.len()
                                ),
                            );
                        }
                        Poll::Ready(Some(Ok(chunk)))
                    }
                    Poll::Ready(Err(err)) => {
                        this.abort_cleanup();
                        Poll::Ready(Some(Err(err)))
                    }
                };
            }

            if let StreamFault::OversizedNextChunk { synthetic_len } = this.fault {
                this.fault = StreamFault::None;
                let remaining_total = this
                    .max_total_bytes
                    .map(|limit| limit.saturating_sub(this.total_bytes_delivered))
                    .unwrap_or(u64::MAX);
                let effective_cap = (this.max_chunk_bytes as u64).min(remaining_total);
                let wire_bytes = effective_cap.saturating_add(1).min(synthetic_len);

                let res = Arc::clone(
                    this.resources
                        .as_ref()
                        .expect("stream resources present while active"),
                );
                let deliver_fut = Box::pin(async move {
                    res.network
                        .deliver_return_leg(
                            res.transfer_id,
                            res.from_host,
                            res.to_host,
                            res.path,
                            &res.caller_profile,
                            &res.target_profile,
                            &res.caller_queues,
                            &res.target_queues,
                            res.circuit.as_ref(),
                            &res.disconnect,
                            &res.lease,
                            wire_bytes,
                            true,
                            false,
                        )
                        .await?;
                    Err(TransportError::MalformedResponse)
                });
                this.delivering = Some(deliver_fut);
                continue;
            }

            if let StreamFault::MidStreamDrop { after_chunks } = this.fault
                && this.chunks_delivered >= after_chunks
            {
                if let Some(res) = &this.resources {
                    res.network.record_network_drop(res.from_host);
                    if let Some(c) = res.circuit.as_ref() {
                        res.network.collapse_tor_circuit(c, "fault_mid_stream_drop");
                    }
                }
                this.abort_cleanup();
                return Poll::Ready(Some(Err(TransportError::Unreachable)));
            }

            let Some(inner) = this.inner.as_mut() else {
                if let Err(err) = this.check_return_path_live() {
                    this.abort_cleanup();
                    return Poll::Ready(Some(Err(err)));
                }
                this.clean_eof_cleanup();
                return Poll::Ready(None);
            };

            match inner.poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    if let Err(err) = this.check_return_path_live() {
                        this.abort_cleanup();
                        return Poll::Ready(Some(Err(err)));
                    }
                    this.clean_eof_cleanup();
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(Err(err))) => {
                    let result_err = match this.check_return_path_live() {
                        Ok(()) => err,
                        Err(unreachable) => unreachable,
                    };
                    this.abort_cleanup();
                    return Poll::Ready(Some(Err(result_err)));
                }
                Poll::Ready(Some(Ok(mut chunk))) => {
                    if let StreamFault::CorruptChunk {
                        target_chunk,
                        byte_offset,
                        xor_mask,
                        corrupted,
                    } = &mut this.fault
                        && !*corrupted
                        && this.chunks_delivered >= *target_chunk
                        && !chunk.is_empty()
                    {
                        chunk = apply_bit_flip(chunk, *byte_offset, *xor_mask);
                        *corrupted = true;
                    }

                    // Enforce incremental cap before serializing arbitrarily
                    // huge malicious chunks across bandwidth queues.
                    let chunk_oversized = chunk.len() > this.max_chunk_bytes;
                    let total_oversized = this.max_total_bytes.is_some_and(|limit| {
                        this.total_bytes_delivered
                            .checked_add(chunk.len() as u64)
                            .is_none_or(|t| t > limit)
                    });
                    let oversized = chunk_oversized || total_oversized;

                    let wire_bytes = if oversized {
                        let remaining_total = this
                            .max_total_bytes
                            .map(|limit| limit.saturating_sub(this.total_bytes_delivered))
                            .unwrap_or(u64::MAX);
                        let effective_cap = (this.max_chunk_bytes as u64).min(remaining_total);
                        effective_cap.saturating_add(1).min(chunk.len() as u64)
                    } else {
                        chunk.len() as u64
                    };

                    let res = Arc::clone(
                        this.resources
                            .as_ref()
                            .expect("stream resources present while active"),
                    );
                    let deliver_fut = Box::pin(async move {
                        res.network
                            .deliver_return_leg(
                                res.transfer_id,
                                res.from_host,
                                res.to_host,
                                res.path,
                                &res.caller_profile,
                                &res.target_profile,
                                &res.caller_queues,
                                &res.target_queues,
                                res.circuit.as_ref(),
                                &res.disconnect,
                                &res.lease,
                                wire_bytes,
                                true,
                                !oversized,
                            )
                            .await?;
                        if oversized {
                            Err(TransportError::MalformedResponse)
                        } else {
                            Ok(chunk)
                        }
                    });
                    this.delivering = Some(deliver_fut);
                }
            }
        }
    }
}

struct TarpitChunkStream {
    scheduler: SimScheduler,
    per_chunk_delay: DurationNs,
    chunk_bytes: usize,
    total_chunks: usize,
    emitted: usize,
    delay_fut: Option<NetworkDelay>,
    cancel_tracker: CancelTracker,
}

impl ChunkStream for TarpitChunkStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        let this = self.as_mut().get_mut();
        if this.total_chunks > 0 && this.emitted >= this.total_chunks {
            return Poll::Ready(None);
        }

        let delay = this.delay_fut.get_or_insert_with(|| {
            NetworkDelay::new_tracked(
                this.scheduler.clone(),
                this.per_chunk_delay,
                Some(this.cancel_tracker.clone()),
            )
        });
        match Pin::new(delay).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(()) => {
                this.delay_fut = None;
                this.emitted = this.emitted.saturating_add(1);
                Poll::Ready(Some(Ok(Bytes::from(vec![0xAAu8; this.chunk_bytes]))))
            }
        }
    }
}

struct TelemetryChunkStream {
    inner: Option<BoxChunkStream>,
    network: Arc<SimNetwork>,
    from_host: HostId,
    to_host: HostId,
    call_id: u64,
    finished: bool,
}

impl ChunkStream for TelemetryChunkStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        let this = self.as_mut().get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(None);
        };
        match inner.poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.finished = true;
                this.inner = None;
                this.network.core.record_trace(
                    Some(this.from_host),
                    TraceEventKind::NetStreamCompleted,
                    format!("call={} to={} outcome=ok", this.call_id, this.to_host),
                );
                Poll::Ready(None)
            }
            Poll::Ready(Some(Ok(chunk))) => Poll::Ready(Some(Ok(chunk))),
            Poll::Ready(Some(Err(err))) => {
                this.finished = true;
                this.inner = None;
                this.network.record_stream_error(this.from_host, err);
                this.network.core.record_trace(
                    Some(this.from_host),
                    TraceEventKind::NetStreamCompleted,
                    format!(
                        "call={} to={} outcome=err error={err:?}",
                        this.call_id, this.to_host
                    ),
                );
                Poll::Ready(Some(Err(err)))
            }
        }
    }
}

impl Drop for TelemetryChunkStream {
    fn drop(&mut self) {
        self.inner = None;
        if !self.finished {
            self.finished = true;
            self.network
                .record_stream_error(self.from_host, TransportError::Cancelled);
            self.network.core.record_trace(
                Some(self.from_host),
                TraceEventKind::NetStreamCompleted,
                format!(
                    "call={} to={} outcome=err error=Cancelled",
                    self.call_id, self.to_host
                ),
            );
        }
    }
}
