//! One scoped dial, one router verification, one pool reservation. Only the
//! router can establish this private channel and dispatch on it.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use collective_runtime::{BoxFuture, CancellationToken, TaskGroupHandle, select_biased};
use collective_transport::{
    AsyncByteStream, AsyncRead, AsyncWrite, BoxAsyncStream, BoxChunkStream, Bytes, CallOptions,
    ChannelBinding, ClientIdentity, OperationId, RouterConfigError, SessionCall, SessionChannel,
    SessionDialer, SessionProofs, SessionTarget, SessionValidity, StreamDialer, StreamOptions,
    TransportError, TransportKind, TransportRouter, box_async_stream,
};

use super::{Destination, HttpPeerTransport, pool};

impl<D: StreamDialer + 'static> HttpPeerTransport<D> {
    /// Register the scoped path separately from address-only requests.
    /// Supply [`StreamDialer::dial_session`] and the host's task group for
    /// expiry watches. [`TransportRouter::open_session`] verifies a fresh
    /// connection; reuse it only through the resulting `RoutedSession`.
    /// Neither a busy channel nor a lost connection triggers another dial.
    pub fn register_session_dialer(
        self: &Arc<Self>,
        router: &TransportRouter,
        tasks: TaskGroupHandle,
    ) -> Result<(), RouterConfigError> {
        router.register_session_dialer(Arc::new(Dialer {
            http: self.clone(),
            tasks,
        }))
    }
}

struct Dialer<D> {
    http: Arc<HttpPeerTransport<D>>,
    tasks: TaskGroupHandle,
}

impl<D: StreamDialer + 'static> SessionDialer for Dialer<D> {
    fn kind(&self) -> TransportKind {
        self.http.dialer.kind()
    }

    fn dial<'a>(
        &'a self,
        target: &'a SessionTarget,
        client: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Box<dyn SessionChannel>, TransportError>> {
        Box::pin(async move {
            let shutdown = self.tasks.cancellation_token();
            if shutdown.is_cancelled() || cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            let (slot, _) = self.http.pool.reserve(&target.server.peer_id, None)?;
            let opened = select_biased! {
                () = shutdown.cancelled() => return Err(TransportError::Cancelled),
                result = self.http.dialer.dial_session(target, client, cancel) => result?,
            };
            Ok(Box::new(Channel {
                http: self.http.clone(),
                tasks: self.tasks.clone(),
                slot,
                pending: Mutex::new(Some(opened.stream)),
                binding: opened.binding,
                proofs: opened.proofs,
            }) as Box<dyn SessionChannel>)
        })
    }
}

struct Channel<D> {
    http: Arc<HttpPeerTransport<D>>,
    tasks: TaskGroupHandle,
    slot: pool::Slot,
    pending: Mutex<Option<BoxAsyncStream>>,
    binding: ChannelBinding,
    proofs: SessionProofs,
}

impl<D> Drop for Channel<D> {
    fn drop(&mut self) {
        self.binding.disconnected.cancel();
    }
}

impl<D: StreamDialer> SessionChannel for Channel<D> {
    fn binding(&self) -> &ChannelBinding {
        &self.binding
    }

    fn proofs(&self) -> &SessionProofs {
        &self.proofs
    }

    fn established(&self, validity: &SessionValidity) -> Result<(), TransportError> {
        let stream = self
            .pending
            .lock()
            .expect("HTTP handshake lock poisoned")
            .take()
            .ok_or(TransportError::Rejected)?;
        self.slot.establish(
            stream,
            validity,
            self.binding.disconnected.clone(),
            &self.tasks,
        )
    }

    fn request<'a>(
        &'a self,
        call: &'a SessionCall,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.http
            .request_on(Destination::Session(&self.slot, call), op, payload, opts)
    }

    fn open_stream<'a>(
        &'a self,
        call: &'a SessionCall,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.http
            .open_stream_on(Destination::Session(&self.slot, call), op, payload, opts)
    }
}

// Only the pool owns the stream between polls. Invalidation can therefore
// close even a checked-out connection whose consumer has stopped polling.
struct BorrowedStream {
    stream: Weak<Mutex<BoxAsyncStream>>,
    call: SessionCall,
}

pub(super) fn borrow(stream: &Arc<Mutex<BoxAsyncStream>>, call: &SessionCall) -> BoxAsyncStream {
    box_async_stream(BorrowedStream {
        stream: Arc::downgrade(stream),
        call: call.clone(),
    })
}

impl BorrowedStream {
    fn poll<T>(
        &self,
        io: impl FnOnce(Pin<&mut dyn AsyncByteStream>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        let stream = self.stream.upgrade().ok_or(io::ErrorKind::NotConnected)?;
        let mut stream = stream.lock().expect("HTTP session stream lock poisoned");
        if !self.call.validity().is_current() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        io(stream.as_mut())
    }
}

impl AsyncRead for BorrowedStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.poll(|stream| stream.poll_read(cx, buf))
    }
}

impl AsyncWrite for BorrowedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll(|stream| stream.poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll(|stream| stream.poll_flush(cx))
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll(|stream| stream.poll_close(cx))
    }
}
