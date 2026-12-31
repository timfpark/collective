//! Per-boot peer transport and execution of requests and stream opens.

use std::collections::BTreeMap;
use std::fmt;
use std::pin::pin;
use std::sync::Arc;

use collective_runtime::{
    BoxFuture, CancellationToken, Either, Either3, select_biased, select_biased_3, timeout,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallKind, CallOptions, OperationId, PeerHandler, PeerId, PeerTransport,
    SessionValidity, StreamOptions, TransportError,
};

use crate::executor::SimClock;
use crate::host::HostId;
use crate::trace::TraceEventKind;

use super::fault::{SimFaultAction, apply_bit_flip};
use super::queue::NetworkDelay;
use super::scoped::Destination;
use super::stream::{StreamFault, StreamResources, tarpit_stream};
use super::telemetry::{CallAccounting, RequestWireMeter};
use super::tor::TorCircuit;
use super::transfer::{
    CancelFirstFuture, PreparedCall, RequestOutcomeGuard, StreamOpenOutcomeGuard, TransferPhase,
    TransferPhaseGuard,
};
use super::{
    HostNetworkTelemetry, OperationWireTelemetry, OutboundWireCounter, ScopedFrameKind, SimNetwork,
};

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
    pub(super) host_cancel: CancellationToken,
    pub(super) network: Arc<SimNetwork>,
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
        self.request_inner(
            Destination::Peer(peer),
            op,
            payload,
            opts,
            CallAccounting {
                counter: Some(wire_counter),
                meter: None,
            },
        )
    }

    /// Run the ordinary request with a separate, scenario-only meter for both
    /// interfaces. Pass the same optional reader counter as without the meter:
    /// its scope and commit points (including cancellation) are unchanged.
    pub fn measured_request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
        counter: Option<OutboundWireCounter>,
    ) -> (
        RequestWireMeter,
        BoxFuture<'a, Result<Bytes, TransportError>>,
    ) {
        let meter = RequestWireMeter::default();
        let request = self.request_inner(
            Destination::Peer(peer),
            op,
            payload,
            opts,
            CallAccounting {
                counter,
                meter: Some(meter.clone()),
            },
        );
        (meter, request)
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
        self.open_stream_inner(
            Destination::Peer(peer),
            op,
            payload,
            opts,
            Some(wire_counter),
        )
    }

    pub(super) fn request_inner<'a>(
        &'a self,
        destination: Destination<'a>,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
        accounting: CallAccounting,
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
                destination,
                op.clone(),
                Some(CallKind::Request),
                accounting,
            ) {
                Ok(p) => p,
                Err(err) => {
                    self.network
                        .record_request_completed(self.host_id, None, Err(err));
                    return Err(err);
                }
            };

            let call_id = prepared.call_id;
            let outcome_guard = RequestOutcomeGuard::new(Arc::clone(&self.network), &prepared);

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

            let call_inner = async {
                let (circuit, validity) =
                    send_call(&self.network, &prepared, &payload, fault.as_ref()).await?;
                let response = receive_request(
                    self.network.clone(),
                    prepared,
                    circuit,
                    op,
                    payload,
                    opts.max_response_bytes,
                    fault,
                );
                match validity {
                    Some(lease) => lease.guard(response).await,
                    None => response.await,
                }
            };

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

    pub(super) fn open_stream_inner<'a>(
        &'a self,
        destination: Destination<'a>,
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
                destination,
                op.clone(),
                Some(CallKind::OpenStream),
                CallAccounting {
                    counter: wire_counter,
                    meter: None,
                },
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
            let open_outcome_guard =
                StreamOpenOutcomeGuard::new(Arc::clone(&self.network), &prepared);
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

            let open_inner = async {
                let (circuit, validity) =
                    send_call(&self.network, &prepared, &payload, fault.as_ref()).await?;
                let open =
                    receive_stream(self, prepared, circuit, op, payload, opts.clone(), fault);
                if let Some(lease) = validity {
                    let stream = lease.guard(open).await?;
                    Ok(lease.guard_stream(stream))
                } else {
                    open.await
                }
            };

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
        self.request_inner(
            Destination::Peer(peer),
            op,
            payload,
            opts,
            CallAccounting::default(),
        )
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.open_stream_inner(Destination::Peer(peer), op, payload, opts, None)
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
            prepared.lease.counter_scoped(),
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

// Both request forms reach the same receiving edge. Refresh admission there,
// after queueing and propagation, not at the caller before transmission.
async fn send_call(
    network: &Arc<SimNetwork>,
    prepared: &PreparedCall,
    payload: &Bytes,
    fault: Option<&SimFaultAction>,
) -> Result<(Option<Arc<TorCircuit>>, Option<SessionValidity>), TransportError> {
    if let Some(SimFaultAction::Fail(err)) = fault {
        return Err(*err);
    }

    let circuit = network.ensure_tor_circuit(prepared).await?;
    let payload_len = payload.len();
    if let Some(link) = &prepared.connection {
        network.capture_frame(
            link.id,
            prepared.call_id,
            circuit.as_deref(),
            ScopedFrameKind::Request,
            payload,
        );
    }

    if matches!(fault, Some(SimFaultAction::SilentDrop)) {
        execute_silent_drop(network, prepared, circuit.as_ref(), payload_len as u64).await?;
        return Err(TransportError::Unreachable);
    }

    // Receiver-side transport-edge request cap enforcement (ADR 0006, ADR 0008):
    // pace up to `max_request_bytes + 1` bytes on the wire before rejecting with
    // `Rejected` without invoking `PeerHandler`, matching incremental
    // response-cap accounting for hostile oversized traffic.
    if payload_len > prepared.target_max_request_bytes {
        let reject_wire_bytes = (prepared.target_max_request_bytes as u64)
            .saturating_add(1)
            .min(payload_len as u64);
        network
            .deliver_forward_leg(prepared, circuit.as_ref(), reject_wire_bytes, true)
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
        .deliver_forward_leg(prepared, circuit.as_ref(), payload_len as u64, true)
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

    let validity = prepared
        .connection
        .as_ref()
        .map(|link| link.for_call())
        .transpose()?;
    Ok((circuit, validity))
}

async fn receive_request(
    network: Arc<SimNetwork>,
    prepared: PreparedCall,
    circuit: Option<Arc<TorCircuit>>,
    op: OperationId,
    payload: Bytes,
    max_response_bytes: usize,
    fault: Option<SimFaultAction>,
) -> Result<Bytes, TransportError> {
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
            network.drop_connection(
                prepared.transfer_id,
                circuit.as_ref(),
                "fault_mid_stream_drop",
            );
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

    let handler = network.lookup_target_handler(&prepared)?;
    network.record_request_received(prepared.to_host);

    // Link inbound handler cancellation to BOTH target host lifecycle and
    // caller request drop/cancellation/timeout via `CancelFirstFuture` so
    // `ctx.cancel()` always fires synchronously BEFORE `handler_fut` drops,
    // and register it on `prepared.lease` so eager lifecycle disconnect cancels
    // it immediately even if the caller's task is frozen in sleep.
    let ctx = prepared.context();
    let handler_cancel = ctx.cancel().clone();
    prepared.lease.set_handler_cancel(handler_cancel.clone())?;

    let mut guarded_handler = CancelFirstFuture::new(
        handler_cancel.drop_guard(),
        handler.handle_request_reply(&ctx, op, payload),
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

    let mut reply = match handler_res {
        Ok(reply) => reply,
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
        reply = reply.map_bytes(|response| apply_bit_flip(response, byte_offset, xor_mask));
    }

    let delivery = send_request_response(
        &network,
        &prepared,
        circuit.as_ref(),
        reply.bytes().clone(),
        max_response_bytes,
    );
    let delivered = match reply.validity() {
        Some(validity) => validity.guard(delivery).await,
        None => delivery.await,
    };
    drop(reply);
    delivered
}

async fn send_request_response(
    network: &Arc<SimNetwork>,
    prepared: &PreparedCall,
    circuit: Option<&Arc<TorCircuit>>,
    response: Bytes,
    max_response_bytes: usize,
) -> Result<Bytes, TransportError> {
    if let Some(link) = &prepared.connection {
        network.capture_frame(
            link.id,
            prepared.call_id,
            circuit.map(Arc::as_ref),
            ScopedFrameKind::Reply,
            &response,
        );
    }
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

async fn receive_stream(
    caller: &SimPeerTransport,
    prepared: PreparedCall,
    circuit: Option<Arc<TorCircuit>>,
    op: OperationId,
    payload: Bytes,
    opts: StreamOptions,
    fault: Option<SimFaultAction>,
) -> Result<BoxChunkStream, TransportError> {
    let network = caller.network.clone();
    let ctx = prepared.context();
    let handler_cancel = ctx.cancel().clone();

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
            let tarpit = tarpit_stream(
                network.scheduler.clone(),
                per_chunk_delay,
                chunk_bytes,
                total_chunks,
                prepared.lease.cancel_tracker(),
            );
            (tarpit, StreamFault::None, handler_cancel.drop_guard())
        }
        other => {
            let handler = network.lookup_target_handler(&prepared)?;
            network.record_stream_received(prepared.to_host);
            prepared.lease.set_handler_cancel(handler_cancel.clone())?;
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
    if let Some(link) = &prepared.connection {
        network.capture_frame(
            link.id,
            prepared.call_id,
            circuit.as_deref(),
            ScopedFrameKind::Reply,
            &Bytes::new(),
        );
    }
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

    let resources = StreamResources::new(network, prepared, circuit);
    Ok(resources.into_stream(
        inner_stream,
        stream_fault,
        handler_cancel_guard,
        caller.host_cancel.clone(),
        caller.clock.clone(),
        &opts,
    ))
}
