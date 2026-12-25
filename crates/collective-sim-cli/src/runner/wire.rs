//! Zero-perturbation per-read-attempt `PeerTransport` attribution backed by
//! `collective-sim`'s exact transfer accounting (`OutboundWireCounter`).

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use collective_runtime::BoxFuture;
use collective_sim::{OutboundWireCounter, SimPeerTransport};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerId, PeerTransport, StreamOptions,
    TransportError,
};

thread_local! {
    static ACTIVE_READ_WIRE_COUNTER: RefCell<Option<OutboundWireCounter>> =
        const { RefCell::new(None) };
}

pub(super) struct ActiveWireCounterGuard {
    previous: Option<OutboundWireCounter>,
}

impl ActiveWireCounterGuard {
    pub(super) fn enter(counter: OutboundWireCounter) -> Self {
        let previous = ACTIVE_READ_WIRE_COUNTER.with(|slot| slot.borrow_mut().replace(counter));
        Self { previous }
    }
}

impl Drop for ActiveWireCounterGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        ACTIVE_READ_WIRE_COUNTER.with(|slot| {
            *slot.borrow_mut() = previous;
        });
    }
}

fn current_active_wire_counter() -> Option<OutboundWireCounter> {
    ACTIVE_READ_WIRE_COUNTER.with(|slot| slot.borrow().clone())
}

pub(super) struct WithWireCounter<F> {
    counter: OutboundWireCounter,
    inner: F,
}

impl<F> WithWireCounter<F> {
    pub(super) fn new(counter: OutboundWireCounter, inner: F) -> Self {
        Self { counter, inner }
    }
}

impl<F: Future + Unpin> Future for WithWireCounter<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _guard = ActiveWireCounterGuard::enter(this.counter.clone());
        Pin::new(&mut this.inner).poll(cx)
    }
}

pub(super) struct AttemptScopedTransport {
    inner: SimPeerTransport,
}

impl AttemptScopedTransport {
    pub(super) fn new(inner: SimPeerTransport) -> Self {
        Self { inner }
    }
}

impl PeerTransport for AttemptScopedTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        let eager_counter = current_active_wire_counter();
        Box::pin(async move {
            match eager_counter.or_else(current_active_wire_counter) {
                Some(counter) => {
                    self.inner
                        .request_with_wire_counter(peer, op, payload, opts, counter)
                        .await
                }
                None => self.inner.request(peer, op, payload, opts).await,
            }
        })
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        let eager_counter = current_active_wire_counter();
        Box::pin(async move {
            match eager_counter.or_else(current_active_wire_counter) {
                Some(counter) => {
                    self.inner
                        .open_stream_with_wire_counter(peer, op, payload, opts, counter)
                        .await
                }
                None => self.inner.open_stream(peer, op, payload, opts).await,
            }
        })
    }
}
