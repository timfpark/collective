//! Lightweight in-memory [`LoopbackPeerTransport`] contract test double with
//! configurable error and byte injection (ADR 0006, ADR 0007).
//!
//! Enables `collective-host` and other crates depending on
//! `collective-transport` to unit-test request/stream round trips, byte caps,
//! timeouts, cancellation, and fault handling without depending on
//! `collective-sim`.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use collective_runtime::{BoxFuture, Clock, Either, select_biased, timeout};

use crate::address::{OperationId, PeerContext, PeerId, TransportKind};
use crate::contract::{PeerHandler, PeerTransport};
use crate::error::TransportError;
use crate::options::{CallOptions, DEFAULT_MAX_REQUEST_BYTES, StreamOptions};
use crate::stream::BoxChunkStream;

/// Fault action injected by [`LoopbackPeerTransport`] for deterministic unit
/// testing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FaultAction {
    /// Fail the call immediately with `err` without invoking the peer handler.
    Fail(TransportError),
    /// Return raw bytes directly (subject to the caller's byte caps).
    ///
    /// Useful for injecting tampered object bytes (testing core CID
    /// verification) or oversized responses (testing `max_response_bytes`).
    ReturnBytes(Bytes),
    /// Deliver an explicit sequence of chunk outcomes on a stream (subject to
    /// the caller's chunk/total byte caps), or concatenate them on a request.
    ///
    /// Useful for injecting mid-stream [`TransportError::Unreachable`] drops or
    /// oversized chunks.
    ReturnStream(Vec<Result<Bytes, TransportError>>),
}

/// Kind of outbound transport call recorded by [`LoopbackPeerTransport`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallKind {
    /// Bounded request-response call.
    Request,
    /// Pull-based chunked stream open.
    OpenStream,
}

/// Summary of one outbound call observed by [`LoopbackPeerTransport`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedCall {
    /// Target logical peer identifier.
    pub peer: PeerId,
    /// Requested operation identifier.
    pub op: OperationId,
    /// Whether this was a `request` or `open_stream` call.
    pub kind: CallKind,
    /// Length of the outbound request payload in bytes.
    pub payload_len: usize,
}

struct QueuedFault {
    peer: Option<PeerId>,
    op: Option<OperationId>,
    action: FaultAction,
}

struct LoopbackState {
    handlers: BTreeMap<PeerId, Arc<dyn PeerHandler>>,
    queued_faults: VecDeque<QueuedFault>,
    persistent_faults: BTreeMap<(Option<PeerId>, Option<OperationId>), FaultAction>,
    recorded_calls: Vec<RecordedCall>,
}

/// Lightweight in-memory [`PeerTransport`] contract test double supporting
/// registered [`PeerHandler`]s, deterministic timeout/cap/cancellation
/// enforcement via an injected [`Clock`], receiver-side request payload limits,
/// call recording, and configurable fault/byte injection.
pub struct LoopbackPeerTransport {
    local_peer: Option<PeerId>,
    transport_kind: TransportKind,
    clock: Arc<dyn Clock>,
    max_request_bytes: usize,
    state: Mutex<LoopbackState>,
}

impl fmt::Debug for LoopbackPeerTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock().expect("loopback transport lock poisoned");
        f.debug_struct("LoopbackPeerTransport")
            .field("local_peer", &self.local_peer)
            .field("transport_kind", &self.transport_kind)
            .field("max_request_bytes", &self.max_request_bytes)
            .field("registered_peers", &state.handlers.len())
            .field("queued_faults", &state.queued_faults.len())
            .field("persistent_faults", &state.persistent_faults.len())
            .field("recorded_calls", &state.recorded_calls.len())
            .finish()
    }
}

impl LoopbackPeerTransport {
    /// Construct a new in-memory [`LoopbackPeerTransport`] wired to an injected
    /// [`Clock`] so `CallOptions::timeout`, `StreamOptions::open_timeout`, and
    /// `StreamOptions::idle_chunk_timeout` are always enforced
    /// deterministically.
    ///
    /// Inbound request payloads default to [`DEFAULT_MAX_REQUEST_BYTES`] and
    /// can be customized with [`Self::with_max_request_bytes`].
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            local_peer: None,
            transport_kind: TransportKind::Sim,
            clock,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            state: Mutex::new(LoopbackState {
                handlers: BTreeMap::new(),
                queued_faults: VecDeque::new(),
                persistent_faults: BTreeMap::new(),
                recorded_calls: Vec::new(),
            }),
        }
    }

    /// Return the injected monotonic [`Clock`] used for timeout enforcement.
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Label the source of this test channel, without authenticating it.
    #[must_use]
    pub fn with_local_peer(mut self, local_peer: PeerId) -> Self {
        self.local_peer = Some(local_peer);
        self
    }

    /// Configure the [`TransportKind`] reported in inbound [`PeerContext`]s.
    #[must_use]
    pub const fn with_transport_kind(mut self, transport_kind: TransportKind) -> Self {
        self.transport_kind = transport_kind;
        self
    }

    /// Configure the receiver-side maximum inbound request payload length in
    /// bytes enforced before dispatching to [`PeerHandler::handle_request`] or
    /// [`PeerHandler::handle_stream`].
    ///
    /// Payloads exceeding this cap fail with [`TransportError::Rejected`]
    /// without invoking the peer handler.
    #[must_use]
    pub const fn with_max_request_bytes(mut self, max_request_bytes: usize) -> Self {
        self.max_request_bytes = max_request_bytes;
        self
    }

    /// Return the configured receiver-side maximum inbound request payload
    /// length in bytes.
    #[must_use]
    pub const fn max_request_bytes(&self) -> usize {
        self.max_request_bytes
    }

    /// Register (or replace) the inbound [`PeerHandler`] for `peer`.
    pub fn register_peer(&self, peer: PeerId, handler: Arc<dyn PeerHandler>) {
        let mut state = self.state.lock().expect("loopback transport lock poisoned");
        state.handlers.insert(peer, handler);
    }

    /// Unregister and return the [`PeerHandler`] for `peer`, if present.
    pub fn unregister_peer(&self, peer: &PeerId) -> Option<Arc<dyn PeerHandler>> {
        let mut state = self.state.lock().expect("loopback transport lock poisoned");
        state.handlers.remove(peer)
    }

    /// Queue a one-shot [`FaultAction`] matching optional `peer` and `op`
    /// filters.
    ///
    /// One-shot faults are evaluated in FIFO insertion order before persistent
    /// faults and consumed on first match.
    pub fn inject_next_fault(
        &self,
        peer: Option<PeerId>,
        op: Option<OperationId>,
        action: FaultAction,
    ) {
        let mut state = self.state.lock().expect("loopback transport lock poisoned");
        state
            .queued_faults
            .push_back(QueuedFault { peer, op, action });
    }

    /// Install (or replace) a persistent [`FaultAction`] matching optional
    /// `peer` and `op` filters.
    ///
    /// When multiple persistent rules match a call, the most specific rule wins
    /// deterministically: `(Some(peer), Some(op))`, then `(Some(peer), None)`,
    /// then `(None, Some(op))`, then `(None, None)`.
    pub fn set_persistent_fault(
        &self,
        peer: Option<PeerId>,
        op: Option<OperationId>,
        action: FaultAction,
    ) {
        let mut state = self.state.lock().expect("loopback transport lock poisoned");
        state.persistent_faults.insert((peer, op), action);
    }

    /// Clear all queued and persistent injected faults.
    pub fn clear_faults(&self) {
        let mut state = self.state.lock().expect("loopback transport lock poisoned");
        state.queued_faults.clear();
        state.persistent_faults.clear();
    }

    /// Return a snapshot of all calls recorded since creation or the last
    /// [`Self::clear_recorded_calls`].
    #[must_use]
    pub fn recorded_calls(&self) -> Vec<RecordedCall> {
        let state = self.state.lock().expect("loopback transport lock poisoned");
        state.recorded_calls.clone()
    }

    /// Clear the recorded call log.
    pub fn clear_recorded_calls(&self) {
        let mut state = self.state.lock().expect("loopback transport lock poisoned");
        state.recorded_calls.clear();
    }

    fn prepare_call(
        &self,
        peer: &PeerId,
        op: &OperationId,
        kind: CallKind,
        payload_len: usize,
    ) -> (Option<FaultAction>, Option<Arc<dyn PeerHandler>>) {
        let mut state = self.state.lock().expect("loopback transport lock poisoned");
        state.recorded_calls.push(RecordedCall {
            peer: peer.clone(),
            op: op.clone(),
            kind,
            payload_len,
        });

        let fault = take_matching_fault(&mut state, peer, op);
        let handler = if fault.is_none() {
            state.handlers.get(peer).cloned()
        } else {
            None
        };
        (fault, handler)
    }
}

fn take_matching_fault(
    state: &mut LoopbackState,
    peer: &PeerId,
    op: &OperationId,
) -> Option<FaultAction> {
    if let Some(pos) = state.queued_faults.iter().position(|rule| {
        rule.peer.as_ref().is_none_or(|p| p == peer) && rule.op.as_ref().is_none_or(|o| o == op)
    }) {
        return state.queued_faults.remove(pos).map(|rule| rule.action);
    }

    let lookup_order = [
        (Some(peer.clone()), Some(op.clone())),
        (Some(peer.clone()), None),
        (None, Some(op.clone())),
        (None, None),
    ];
    for key in lookup_order {
        if let Some(action) = state.persistent_faults.get(&key) {
            return Some(action.clone());
        }
    }
    None
}

fn enforce_response_cap(bytes: Bytes, max_response_bytes: usize) -> Result<Bytes, TransportError> {
    if bytes.len() > max_response_bytes {
        Err(TransportError::MalformedResponse)
    } else {
        Ok(bytes)
    }
}

impl PeerTransport for LoopbackPeerTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if opts.cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }

            let (fault, handler) = self.prepare_call(peer, &op, CallKind::Request, payload.len());

            if let Some(action) = fault {
                return match action {
                    FaultAction::Fail(err) => Err(err),
                    FaultAction::ReturnBytes(bytes) => {
                        enforce_response_cap(bytes, opts.max_response_bytes)
                    }
                    FaultAction::ReturnStream(chunks) => {
                        let mut buf = BytesMut::new();
                        for chunk_res in chunks {
                            let chunk = chunk_res?;
                            let Some(new_len) = buf.len().checked_add(chunk.len()) else {
                                return Err(TransportError::MalformedResponse);
                            };
                            if new_len > opts.max_response_bytes {
                                return Err(TransportError::MalformedResponse);
                            }
                            buf.extend_from_slice(&chunk);
                        }
                        Ok(buf.freeze())
                    }
                };
            }

            let Some(handler) = handler else {
                return Err(TransportError::Unreachable);
            };

            if payload.len() > self.max_request_bytes {
                return Err(TransportError::Rejected);
            }

            let call_cancel = opts.cancel.child_token();
            let cancel_guard = call_cancel.drop_guard();
            let ctx = PeerContext::new(self.transport_kind, call_cancel.clone())
                .with_source(self.local_peer.clone());

            let handler_fut = handler.handle_request_reply(&ctx, op, payload);
            let timed = pin!(timeout(self.clock.as_ref(), opts.timeout, handler_fut));
            let result = match select_biased(call_cancel.cancelled(), timed).await {
                Either::First(()) => Err(TransportError::Cancelled),
                Either::Second(Ok(res)) => res,
                Either::Second(Err(_timeout_err)) => Err(TransportError::TimedOut),
            };

            let reply = result?;
            let bytes = reply.into_bytes()?;
            let checked = enforce_response_cap(bytes, opts.max_response_bytes)?;
            let _ = cancel_guard.disarm();
            Ok(checked)
        })
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            if opts.cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }

            let (fault, handler) =
                self.prepare_call(peer, &op, CallKind::OpenStream, payload.len());

            let stream_cancel = opts.cancel.child_token();
            let raw_stream = if let Some(action) = fault {
                match action {
                    FaultAction::Fail(err) => return Err(err),
                    FaultAction::ReturnBytes(bytes) => BoxChunkStream::from_chunks([Ok(bytes)]),
                    FaultAction::ReturnStream(chunks) => BoxChunkStream::from_chunks(chunks),
                }
            } else {
                let Some(handler) = handler else {
                    return Err(TransportError::Unreachable);
                };

                if payload.len() > self.max_request_bytes {
                    return Err(TransportError::Rejected);
                }

                let open_guard = stream_cancel.drop_guard();
                let ctx = PeerContext::new(self.transport_kind, stream_cancel.clone())
                    .with_source(self.local_peer.clone());

                let open_fut = handler.handle_stream(&ctx, op, payload);
                let timed = pin!(timeout(self.clock.as_ref(), opts.open_timeout, open_fut));
                let opened = match select_biased(stream_cancel.cancelled(), timed).await {
                    Either::First(()) => Err(TransportError::Cancelled),
                    Either::Second(Ok(res)) => res,
                    Either::Second(Err(_timeout_err)) => Err(TransportError::TimedOut),
                };

                let stream = opened?;
                // Stream open succeeded: hand off `stream_cancel` lifecycle
                // ownership to the returned `BoxChunkStream`.
                let _ = open_guard.disarm();
                stream
            };

            let bounded = raw_stream.enforce_limits(
                opts.max_chunk_bytes,
                opts.max_total_bytes,
                stream_cancel,
            );
            let stream =
                bounded.with_idle_timeout(Arc::clone(&self.clock), opts.idle_chunk_timeout);
            Ok(stream)
        })
    }
}
