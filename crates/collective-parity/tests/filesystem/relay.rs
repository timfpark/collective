//! Observe the reader's HTTP hop only. Forward every GetObject to the actual
//! `collective serve` process using the normal HTTP adapters, without caching.

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};

use collective_http::{
    HttpPeerTransport, LoopbackTcpDialer, LoopbackTcpListener, serve_connection,
};
use collective_runtime::{BoxFuture, CancellationToken, Semaphore};
use collective_tokio::TokioClock;
use collective_transport::{
    AcceptedStream, BoxAsyncStream, BoxChunkStream, Bytes, CallOptions, EndpointDescriptor,
    EndpointTransport, OperationId, PeerContext, PeerHandler, PeerId, StreamListener,
    TransportError, TransportKind, box_async_stream,
};
use futures_io::{AsyncRead, AsyncWrite};

use crate::{Requests, Step, Traffic};

pub struct Relay {
    listener: LoopbackTcpListener,
    clock: Arc<TokioClock>,
    client: HttpPeerTransport<LoopbackTcpDialer>,
    publisher: EndpointDescriptor,
    pub requests: Requests,
    disconnected: CancellationToken,
    tx: AtomicU64,
    rx: AtomicU64,
    wire: Arc<AtomicU64>,
}

impl Relay {
    pub async fn bind(publisher: SocketAddr) -> Self {
        let clock = Arc::new(TokioClock::new());
        Self {
            listener: LoopbackTcpListener::bind(Ipv4Addr::LOCALHOST.into())
                .await
                .unwrap(),
            client: HttpPeerTransport::new(LoopbackTcpDialer, clock.clone(), 1, 1),
            clock,
            publisher: EndpointDescriptor::new(TransportKind::DirectTcp, publisher.to_string()),
            requests: Requests::default(),
            disconnected: CancellationToken::new(),
            tx: AtomicU64::default(),
            rx: AtomicU64::default(),
            wire: Arc::default(),
        }
    }

    pub fn address(&self) -> SocketAddr {
        self.listener.local_addr()
    }

    pub async fn serve(&self) {
        let slots = Semaphore::new(1);
        loop {
            let accepted = self
                .listener
                .accept(self.disconnected.clone())
                .await
                .unwrap()
                .unwrap();
            let measured = Counted {
                stream: accepted.into_stream(),
                wire: self.wire.clone(),
            };
            let stream = AcceptedStream::new(box_async_stream(measured), TransportKind::DirectTcp);
            let result = serve_connection(
                stream,
                self,
                self.clock.as_ref(),
                &slots,
                &self.disconnected,
            )
            .await;
            if self.disconnected.is_cancelled() {
                assert_eq!(result, Err(TransportError::Cancelled));
                return;
            }
            result.unwrap();
        }
    }

    pub fn take(&self, step: Step) -> Traffic {
        let requested = self.requests.take();
        let request_bytes = self.tx.swap(0, Ordering::Relaxed);
        let reply_bytes = self.rx.swap(0, Ordering::Relaxed);
        let total = self.wire.swap(0, Ordering::Relaxed);
        let framing = total.checked_sub(request_bytes + reply_bytes).unwrap();
        assert_eq!(framing == 0, requested.is_empty(), "{step:?}: HTTP framing");
        eprintln!(
            "{step:?}: {} GetObject, {request_bytes} request B, {reply_bytes} raw reply B, {framing} HTTP framing B",
            requested.len()
        );
        if self.disconnected.is_cancelled() {
            assert_eq!(reply_bytes, 0, "{step:?}: reply after disconnect");
            let [cid] = requested
                .try_into()
                .expect("expected one unreachable request");
            Traffic::Unreachable(cid)
        } else {
            Traffic::Exchanges {
                requested,
                request_bytes,
                reply_bytes,
            }
        }
    }
}

impl PeerHandler for Relay {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let (cid, corrupt) = self.requests.record(&op, &payload);
            self.tx.fetch_add(payload.len() as u64, Ordering::Relaxed);
            let result = self
                .client
                .request_endpoint(
                    &PeerId::from_static(b"publisher"),
                    &self.publisher,
                    op,
                    payload,
                    CallOptions::default().with_cancel(ctx.cancel().clone()),
                )
                .await;
            if matches!(result, Err(TransportError::Unreachable)) {
                // Propagate the lost connection as EOF, not an HTTP 503
                // from the observer (which would mean overload).
                self.disconnected.cancel();
            }
            let raw = result?;
            cid.verify_raw_bytes(&raw)
                .expect("publisher returned wrong bytes");
            self.rx.fetch_add(raw.len() as u64, Ordering::Relaxed);
            if corrupt {
                let mut bad = raw.to_vec();
                bad[0] ^= 1;
                return Ok(bad.into());
            }
            Ok(raw)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        panic!("unexpected bulk read")
    }
}

struct Counted {
    stream: BoxAsyncStream,
    wire: Arc<AtomicU64>,
}

impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let n = ready!(self.stream.as_mut().poll_read(cx, buf))?;
        self.wire.fetch_add(n as u64, Ordering::Relaxed);
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for Counted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = ready!(self.stream.as_mut().poll_write(cx, buf))?;
        self.wire.fetch_add(n as u64, Ordering::Relaxed);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream.as_mut().poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream.as_mut().poll_close(cx)
    }
}
