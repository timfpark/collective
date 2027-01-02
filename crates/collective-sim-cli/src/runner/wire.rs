//! Poll-local work labels and per-read counters. Only actual reader scopes
//! supply an `OutboundWireCounter` and thus opt out of edit-window charges.

use std::cell::RefCell;
use std::future::Future;
use std::pin::{Pin, pin};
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
use crate::traffic::{Monitor, Origin};

thread_local! {
    static ACTIVE: RefCell<Option<WireScope>> = const { RefCell::new(None) };
}

#[derive(Clone, Default)]
pub(super) struct WireScope {
    origin: Option<Origin>,
    counter: Option<OutboundWireCounter>,
}

impl WireScope {
    pub(super) fn read(counter: &OutboundWireCounter, seq: u64, eligible: bool) -> Self {
        Self {
            origin: Some(Origin::Read { seq, eligible }),
            counter: Some(counter.clone()),
        }
    }

    pub(super) fn wrap<F>(&self, inner: F) -> WithWireCounter<F> {
        WithWireCounter {
            scope: self.clone(),
            inner,
        }
    }

    fn active() -> Option<Self> {
        ACTIVE.with_borrow(Clone::clone)
    }
}

pub(crate) async fn during<F: Future>(origin: Origin, future: F) -> F::Output {
    WireScope {
        origin: Some(origin),
        counter: None,
    }
    .wrap(pin!(future))
    .await
}

struct Restore(Option<WireScope>);

impl Drop for Restore {
    fn drop(&mut self) {
        ACTIVE.set(self.0.take());
    }
}

pub(crate) struct WithWireCounter<F> {
    scope: WireScope,
    inner: F,
}

impl<F> WithWireCounter<F> {
    pub(crate) fn new(counter: OutboundWireCounter, inner: F) -> Self {
        Self {
            scope: WireScope {
                counter: Some(counter),
                origin: None,
            },
            inner,
        }
    }
}

impl<F: Future + Unpin> Future for WithWireCounter<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _guard = Restore(ACTIVE.replace(Some(this.scope.clone())));
        Pin::new(&mut this.inner).poll(cx)
    }
}

pub(crate) struct AttemptScopedTransport {
    inner: SimPeerTransport,
    gets: Option<(WeakStage2Observer, SimClock)>,
    monitor: Option<Monitor>,
}

impl AttemptScopedTransport {
    pub(crate) fn new(inner: SimPeerTransport) -> Self {
        Self {
            inner,
            gets: None,
            monitor: None,
        }
    }

    pub(super) fn observe_gets(&mut self, observer: WeakStage2Observer, clock: SimClock) {
        self.gets = Some((observer, clock));
    }

    pub(crate) fn with_monitor(mut self, monitor: Monitor) -> Self {
        self.monitor = Some(monitor);
        self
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
        let eager = WireScope::active();
        Box::pin(async move {
            let get = self
                .gets
                .as_ref()
                .filter(|_| op == OP_GET_OBJECT)
                .and_then(|_| GetObjectRequest::decode(&payload).ok());
            let scope = eager.or_else(WireScope::active).unwrap_or_default();
            let reply = if let Some(monitor) = &self.monitor {
                let (meter, request) = self.inner.measured_request(
                    peer,
                    op.clone(),
                    payload.clone(),
                    opts,
                    scope.counter,
                );
                let pending = monitor.begin(
                    self.inner.host_id(),
                    peer,
                    op,
                    &payload,
                    scope.origin,
                    meter,
                );
                let result = request.await;
                if let Some(pending) = pending {
                    pending.complete(&result);
                }
                result
            } else {
                match scope.counter {
                    Some(counter) => {
                        self.inner
                            .request_with_wire_counter(peer, op, payload, opts, counter)
                            .await
                    }
                    None => self.inner.request(peer, op, payload, opts).await,
                }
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
        let eager = WireScope::active();
        Box::pin(async move {
            match eager.or_else(WireScope::active).and_then(|s| s.counter) {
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
