//! Per-host network state, active transfers, and guards for cancellation and completion.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use collective_runtime::{
    CancellationToken, DropGuard, InstantNs, OwnedSemaphorePermit, Semaphore,
};
use collective_transport::{
    OperationId, PeerHandler, PeerId, ReachabilityMode, TransportError, TransportKind,
};

use crate::host::{HostId, HostState};
use crate::trace::TraceEventKind;

use super::profile::ResolvedPath;
use super::queue::{CancelTracker, HostLinkQueues, RxProgress};
use super::scoped::Connection;
use super::tor::{CircuitUseGuard, TorCircuit};
use super::{
    HostNetworkTelemetry, NetworkProfile, OperationWireTelemetry, OutboundWireCounter, SimNetwork,
};

pub(super) struct RxByteGuard {
    network: Arc<SimNetwork>,
    host_id: HostId,
    rx_id: u64,
    finished: bool,
}

impl RxByteGuard {
    pub(super) fn new(network: Arc<SimNetwork>, host_id: HostId, rx_id: u64) -> Self {
        Self {
            network,
            host_id,
            rx_id,
            finished: false,
        }
    }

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

pub(super) struct ActiveRx {
    pub(super) op: OperationId,
    pub(super) progress: RxProgress,
    pub(super) counter: Option<OutboundWireCounter>,
    pub(super) counter_scoped: bool,
}

pub(super) struct HostNetEntry {
    pub(super) peer_id: PeerId,
    pub(super) reachability: ReachabilityMode,
    pub(super) profile: NetworkProfile,
    pub(super) max_request_bytes: usize,
    pub(super) max_concurrent_outbound: Option<usize>,
    pub(super) max_concurrent_inbound: Option<usize>,
    pub(super) state: HostState,
    pub(super) boot_generation: u64,
    pub(super) host_cancel: CancellationToken,
    pub(super) queues: HostLinkQueues,
    pub(super) outbound_sem: Option<Arc<Semaphore>>,
    pub(super) inbound_sem: Option<Arc<Semaphore>>,
    pub(super) handler: Option<Arc<dyn PeerHandler>>,
    pub(super) telemetry: HostNetworkTelemetry,
    pub(super) unscoped_rx_by_op: BTreeMap<OperationId, u64>,
    pub(super) active_rx: BTreeMap<u64, ActiveRx>,
}

impl HostNetEntry {
    pub(super) fn telemetry_at(&self, now: InstantNs) -> HostNetworkTelemetry {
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

    pub(super) fn unscoped_per_operation_at(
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
pub(super) enum TransferPhase {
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
pub(super) struct TransferLease {
    op: OperationId,
    wire_counter: Option<OutboundWireCounter>,
    responder_counter: Option<OutboundWireCounter>,
    inner: Arc<Mutex<TransferLeaseInner>>,
}

impl TransferLease {
    pub(super) fn new(
        op: OperationId,
        outbound_permit: Option<OwnedSemaphorePermit>,
        wire_counter: Option<OutboundWireCounter>,
        responder_counter: Option<OutboundWireCounter>,
    ) -> Self {
        Self {
            op,
            wire_counter,
            responder_counter,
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

    pub(super) fn op(&self) -> &OperationId {
        &self.op
    }

    pub(super) fn outbound_wire_counter(&self) -> Option<OutboundWireCounter> {
        self.wire_counter.clone()
    }

    pub(super) fn responder_wire_counter(&self) -> Option<OutboundWireCounter> {
        self.responder_counter.clone()
    }

    pub(super) fn has_wire_counter(&self) -> bool {
        // Internal observations must not change the caller's accounting split.
        self.wire_counter.is_some() && self.responder_counter.is_none()
    }

    pub(super) fn cancel_tracker(&self) -> CancelTracker {
        self.inner
            .lock()
            .expect("transfer lease lock poisoned")
            .cancel_tracker
            .clone()
    }

    pub(super) fn is_disconnected(&self) -> bool {
        self.inner
            .lock()
            .expect("transfer lease lock poisoned")
            .disconnected
    }

    pub(super) fn set_inbound_permit(
        &self,
        permit: OwnedSemaphorePermit,
    ) -> Result<(), TransportError> {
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

    pub(super) fn set_circuit_guard(&self, guard: CircuitUseGuard) -> Result<(), TransportError> {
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

    pub(super) fn set_handler_cancel(
        &self,
        token: CancellationToken,
    ) -> Result<(), TransportError> {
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

    pub(super) fn clear_handler_cancel(&self) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.handler_cancel = None;
        }
    }

    pub(super) fn alloc_rx_slot(&self) -> u64 {
        let mut inner = self.inner.lock().expect("transfer lease lock poisoned");
        let slot = inner.next_rx_slot;
        inner.next_rx_slot = inner
            .next_rx_slot
            .checked_add(1)
            .expect("transfer lease rx slot counter exhausted");
        slot
    }

    pub(super) fn store_rx_guard(&self, slot: u64, guard: RxByteGuard) {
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

    pub(super) fn release_all(&self) {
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

pub(super) struct RxSlotGuard {
    lease: TransferLease,
    pub(super) slot: u64,
    active: bool,
}

impl RxSlotGuard {
    pub(super) fn new(lease: TransferLease, slot: u64) -> Self {
        Self {
            lease,
            slot,
            active: true,
        }
    }

    pub(super) fn finish(mut self) {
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

pub(super) struct ActiveTransfer {
    pub(super) from: HostId,
    pub(super) to: HostId,
    pub(super) session: Option<u64>,
    pub(super) phase: TransferPhase,
    pub(super) tor_circuit_id: Option<u64>,
    pub(super) disconnect: CancellationToken,
    pub(super) lease: TransferLease,
}

impl ActiveTransfer {
    pub(super) fn traverses_direction(&self, cut_from: HostId, cut_to: HostId) -> bool {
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

pub(super) struct DisconnectedTransfer {
    pub(super) disconnect: CancellationToken,
    pub(super) lease: TransferLease,
}

pub(super) struct PreparedCall {
    pub(super) call_id: u64,
    pub(super) transfer_id: u64,
    pub(super) from_host: HostId,
    pub(super) to_host: HostId,
    pub(super) from_peer: PeerId,
    pub(super) to_peer: PeerId,
    pub(super) connection: Option<Arc<Connection>>,
    pub(super) path: ResolvedPath,
    pub(super) transport_kind: TransportKind,
    pub(super) caller_profile: NetworkProfile,
    pub(super) target_profile: NetworkProfile,
    pub(super) target_max_request_bytes: usize,
    pub(super) caller_queues: HostLinkQueues,
    pub(super) target_queues: HostLinkQueues,
    pub(super) target_inbound_sem: Option<Arc<Semaphore>>,
    pub(super) target_host_cancel: CancellationToken,
    pub(super) transfer_guard: TransferRegistrationGuard,
    pub(super) disconnect: CancellationToken,
    pub(super) lease: TransferLease,
}

pub(super) struct TransferRegistrationGuard {
    network: Arc<SimNetwork>,
    transfer_id: u64,
    lease: TransferLease,
    active: bool,
}

impl TransferRegistrationGuard {
    pub(super) fn new(network: Arc<SimNetwork>, transfer_id: u64, lease: TransferLease) -> Self {
        Self {
            network,
            transfer_id,
            lease,
            active: true,
        }
    }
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

pub(super) struct TransferPhaseGuard {
    network: Arc<SimNetwork>,
    transfer_id: u64,
    active: bool,
}

impl TransferPhaseGuard {
    pub(super) fn enter(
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

pub(super) struct CancelFirstFuture<F> {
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
    pub(super) fn new(cancel_guard: DropGuard, inner: F) -> Self {
        Self {
            cancel_guard: Some(cancel_guard),
            inner,
        }
    }

    pub(super) fn take_guard(&mut self) -> Option<DropGuard> {
        self.cancel_guard.take()
    }
}

pub(super) struct RequestOutcomeGuard {
    network: Arc<SimNetwork>,
    from_host: HostId,
    call_id: Option<u64>,
    finished: bool,
}

impl RequestOutcomeGuard {
    pub(super) fn new(network: Arc<SimNetwork>, call: &PreparedCall) -> Self {
        Self {
            network,
            from_host: call.from_host,
            call_id: Some(call.call_id),
            finished: false,
        }
    }

    pub(super) fn complete(mut self, result: Result<usize, TransportError>) {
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

pub(super) struct StreamOpenOutcomeGuard {
    network: Arc<SimNetwork>,
    from_host: HostId,
    to_host: HostId,
    call_id: u64,
    finished: bool,
}

impl StreamOpenOutcomeGuard {
    pub(super) fn new(network: Arc<SimNetwork>, call: &PreparedCall) -> Self {
        Self {
            network,
            from_host: call.from_host,
            to_host: call.to_host,
            call_id: call.call_id,
            finished: false,
        }
    }

    pub(super) fn complete(mut self, result: Result<(), TransportError>) {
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
