//! Pull-based, backpressured chunk delivery and stream teardown.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use collective_runtime::{BoxFuture, CancellationToken, CancelledFuture, DropGuard, DurationNs};
use collective_transport::{BoxChunkStream, Bytes, ChunkStream, StreamOptions, TransportError};

use crate::executor::{SimClock, SimScheduler};
use crate::host::HostId;
use crate::trace::TraceEventKind;

use super::fault::apply_bit_flip;
use super::profile::{NetworkProfile, ResolvedPath};
use super::queue::{CancelTracker, HostLinkQueues, NetworkDelay};
use super::tor::TorCircuit;
use super::transfer::{PreparedCall, TransferLease, TransferRegistrationGuard};
use super::{ScopedEventKind, ScopedFrameKind, SimNetwork};

pub(super) enum StreamFault {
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

pub(super) struct StreamResources {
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
    session: Option<u64>,
}

impl StreamResources {
    pub(super) fn new(
        network: Arc<SimNetwork>,
        prepared: PreparedCall,
        circuit: Option<Arc<TorCircuit>>,
    ) -> Self {
        Self {
            network,
            call_id: prepared.call_id,
            transfer_id: prepared.transfer_id,
            from_host: prepared.from_host,
            to_host: prepared.to_host,
            path: prepared.path,
            caller_profile: prepared.caller_profile,
            target_profile: prepared.target_profile,
            caller_queues: prepared.caller_queues,
            target_queues: prepared.target_queues,
            disconnect: prepared.disconnect,
            lease: prepared.lease,
            _transfer_guard: prepared.transfer_guard,
            circuit,
            session: prepared.connection.map(|link| link.id),
        }
    }

    pub(super) fn into_stream(
        self,
        inner_stream: BoxChunkStream,
        stream_fault: StreamFault,
        handler_cancel_guard: DropGuard,
        caller_host_cancel: CancellationToken,
        caller_clock: SimClock,
        opts: &StreamOptions,
    ) -> BoxChunkStream {
        let network = Arc::clone(&self.network);
        let call_id = self.call_id;
        let from_host = self.from_host;
        let to_host = self.to_host;
        let disconnect_fut = self.disconnect.cancelled();
        let caller_host_cancel_fut = caller_host_cancel.cancelled();

        let sim_stream = BoxChunkStream::new(SimChunkStream {
            handler_cancel_guard: Some(handler_cancel_guard),
            inner: Some(inner_stream),
            resources: Some(Arc::new(self)),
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
        BoxChunkStream::new(TelemetryChunkStream {
            inner: Some(timed),
            network,
            from_host,
            to_host,
            call_id,
            finished: false,
        })
    }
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
                            if let Some(session) = res.session {
                                res.network.observe(
                                    session,
                                    ScopedEventKind::Chunk {
                                        call: res.call_id,
                                        bytes: chunk.len() as u64,
                                    },
                                );
                            }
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
                    res.network.drop_connection(
                        res.transfer_id,
                        res.circuit.as_ref(),
                        "fault_mid_stream_drop",
                    );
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
                    if let Some(session) = res.session {
                        res.network.capture_frame(
                            session,
                            res.call_id,
                            res.circuit.as_deref(),
                            ScopedFrameKind::Chunk,
                            &chunk,
                        );
                    }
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

pub(super) fn tarpit_stream(
    scheduler: SimScheduler,
    per_chunk_delay: DurationNs,
    chunk_bytes: usize,
    total_chunks: usize,
    cancel_tracker: CancelTracker,
) -> BoxChunkStream {
    BoxChunkStream::new(TarpitChunkStream {
        scheduler,
        per_chunk_delay,
        chunk_bytes: chunk_bytes.max(1),
        total_chunks,
        emitted: 0,
        delay_fut: None,
        cancel_tracker,
    })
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
