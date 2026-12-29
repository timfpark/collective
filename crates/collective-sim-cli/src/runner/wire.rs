//! Zero-perturbation per-read-attempt `PeerTransport` attribution backed by
//! `collective-sim`'s exact transfer accounting (`OutboundWireCounter`).

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_object::{FormatPolicy, ObjectBounds, verify_and_decode_envelope};
use collective_runtime::{BoxFuture, Clock};
use collective_sim::{OutboundWireCounter, SimClock, SimPeerTransport};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerId, PeerTransport, StreamOptions,
    TransportError,
};

use crate::stage2::WeakStage2Observer;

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

pub(crate) struct WithWireCounter<F> {
    counter: OutboundWireCounter,
    inner: F,
}

impl<F> WithWireCounter<F> {
    pub(crate) fn new(counter: OutboundWireCounter, inner: F) -> Self {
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

pub(crate) struct AttemptScopedTransport {
    inner: SimPeerTransport,
    gets: Option<(WeakStage2Observer, SimClock)>,
}

impl AttemptScopedTransport {
    pub(crate) fn new(inner: SimPeerTransport) -> Self {
        Self { inner, gets: None }
    }

    pub(super) fn observe_gets(&mut self, observer: WeakStage2Observer, clock: SimClock) {
        self.gets = Some((observer, clock));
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
            let get = self
                .gets
                .as_ref()
                .filter(|_| op == OP_GET_OBJECT)
                .and_then(|_| GetObjectRequest::decode(&payload).ok());
            let reply = match eager_counter.or_else(current_active_wire_counter) {
                Some(counter) => {
                    self.inner
                        .request_with_wire_counter(peer, op, payload, opts, counter)
                        .await
                }
                None => self.inner.request(peer, op, payload, opts).await,
            };
            // A HasObject claim, timeout or corrupt response is not evidence of access.
            if let (Some((observer, clock)), Some(get), Ok(raw)) = (&self.gets, get, &reply)
                && verify_and_decode_envelope(
                    get.cid(),
                    raw,
                    &ObjectBounds::DRAFT_DEFAULT,
                    FormatPolicy::AllowDraft,
                )
                .is_ok()
                && let Some(observer) = observer.upgrade()
            {
                observer.verified_get(clock.now().as_nanos(), peer, get.into_cid());
            }
            reply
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
