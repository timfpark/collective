//! Runtime-neutral [`StreamDialer`] and [`StreamListener`] seams over
//! `futures_io::AsyncRead + AsyncWrite` (ADR 0006, ADR 0007).
//!
//! Keeping these traits inside `collective-transport` allows `collective-http`
//! (shared HTTP/1.1 client and server framing) and `collective-tor` (isolated
//! Arti stream dialing and onion-service listening) to compose inside
//! `collective-cli` with zero sibling `implementation` dependency edges.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;

use collective_runtime::{BoxFuture, CancellationToken};
use futures_io::{AsyncRead, AsyncWrite};

use crate::address::{EndpointDescriptor, PeerContext, PeerId, TransportKind};
use crate::error::TransportError;
use crate::session::{
    ChannelBinding, ClientIdentity, SessionAcceptor, SessionProofs, SessionTarget,
};

/// Runtime-neutral bidirectional async byte stream combining
/// [`futures_io::AsyncRead`] and [`futures_io::AsyncWrite`].
pub trait AsyncByteStream: AsyncRead + AsyncWrite + Send {}

impl<T: AsyncRead + AsyncWrite + Send + ?Sized> AsyncByteStream for T {}

impl fmt::Debug for dyn AsyncByteStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AsyncByteStream(..)")
    }
}

/// Type-erased, `Unpin` bidirectional async byte stream exchanged across
/// [`StreamDialer`] and [`StreamListener`].
pub type BoxAsyncStream = Pin<Box<dyn AsyncByteStream>>;

/// Wrap any concrete `futures_io::AsyncRead + AsyncWrite + Send + 'static`
/// byte stream into a [`BoxAsyncStream`].
#[must_use]
pub fn box_async_stream<S>(stream: S) -> BoxAsyncStream
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    Box::pin(stream)
}

/// Incoming bidirectional async byte stream accepted by a [`StreamListener`]
/// paired with transport-neutral caller metadata.
pub struct AcceptedStream {
    stream: BoxAsyncStream,
    context: PeerContext,
}

impl AcceptedStream {
    /// Construct an [`AcceptedStream`] with no pre-authenticated peer identity.
    #[must_use]
    pub fn new(stream: BoxAsyncStream, transport: TransportKind) -> Self {
        Self {
            stream,
            context: PeerContext::new(transport, CancellationToken::new()),
        }
    }

    /// Consume the stream on failure. In particular, a bad optional caller
    /// proof cannot be retried as an anonymous public request.
    pub fn authenticate(
        mut self,
        listener: &SessionAcceptor,
        client: ClientIdentity,
        channel: &ChannelBinding,
        proofs: &SessionProofs,
    ) -> Result<Self, TransportError> {
        if self.context.session().is_some()
            || self.transport() != channel.endpoint.descriptor.kind()
        {
            channel.disconnected.cancel();
            return Err(TransportError::Rejected);
        }
        self.context = listener.accept(client, channel, proofs, self.context.cancel().clone())?;
        Ok(self)
    }

    #[must_use]
    pub fn transport(&self) -> TransportKind {
        self.context.transport()
    }

    #[must_use]
    pub fn peer_id(&self) -> Option<&PeerId> {
        self.context.peer_id()
    }

    /// Hand the byte stream to framing after deriving its connection context.
    #[must_use]
    pub fn into_stream(self) -> BoxAsyncStream {
        self.stream
    }

    /// Build a transport-neutral [`PeerContext`] for requests arriving on this
    /// accepted stream.
    #[must_use]
    pub fn peer_context(&self, cancel: CancellationToken) -> PeerContext {
        self.context.with_cancel(cancel)
    }
}

impl fmt::Debug for AcceptedStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcceptedStream")
            .field("context", &self.context)
            .finish_non_exhaustive()
    }
}

/// A fresh stream and the evidence from that exact connection. Not yet
/// authenticated: the router must verify both the local observations and
/// the offered proofs before framing can send application bytes.
pub struct SessionStream {
    pub stream: BoxAsyncStream,
    pub binding: ChannelBinding,
    pub proofs: SessionProofs,
}

/// Object-safe runtime-neutral outbound async byte-stream dialer (ADR 0006,
/// ADR 0007).
///
/// Direct TCP (`collective-http`), Tor/Arti (`collective-tor`), and in-memory
/// duplex conformance harnesses each implement `StreamDialer` so one shared
/// HTTP/1.1 client framing engine serves every stream transport identically.
pub trait StreamDialer: Send + Sync {
    /// Transport kind handled by this dialer.
    fn kind(&self) -> TransportKind;

    /// Open a bidirectional async byte stream to an opaque `endpoint`.
    ///
    /// Implementations must validate `endpoint.kind == self.kind()`, observe
    /// `cancel`, and map failures into [`TransportError`].
    fn dial<'a>(
        &'a self,
        endpoint: &'a EndpointDescriptor,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>>;

    /// Set up one isolated connection for the selected contact and temporary
    /// caller. Never fall back to an address-only dial or another session.
    /// Plain dialers (including the loopback preview) cannot supply proof.
    fn dial_session<'a>(
        &'a self,
        _target: &'a SessionTarget,
        _client: &'a ClientIdentity,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SessionStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}

impl<D: StreamDialer + ?Sized> StreamDialer for &D {
    fn kind(&self) -> TransportKind {
        (**self).kind()
    }

    fn dial<'a>(
        &'a self,
        endpoint: &'a EndpointDescriptor,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        (**self).dial(endpoint, cancel)
    }

    fn dial_session<'a>(
        &'a self,
        target: &'a SessionTarget,
        client: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SessionStream, TransportError>> {
        (**self).dial_session(target, client, cancel)
    }
}

impl<D: StreamDialer + ?Sized> StreamDialer for Box<D> {
    fn kind(&self) -> TransportKind {
        (**self).kind()
    }

    fn dial<'a>(
        &'a self,
        endpoint: &'a EndpointDescriptor,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        (**self).dial(endpoint, cancel)
    }

    fn dial_session<'a>(
        &'a self,
        target: &'a SessionTarget,
        client: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SessionStream, TransportError>> {
        (**self).dial_session(target, client, cancel)
    }
}

impl<D: StreamDialer + ?Sized> StreamDialer for Arc<D> {
    fn kind(&self) -> TransportKind {
        (**self).kind()
    }

    fn dial<'a>(
        &'a self,
        endpoint: &'a EndpointDescriptor,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        (**self).dial(endpoint, cancel)
    }

    fn dial_session<'a>(
        &'a self,
        target: &'a SessionTarget,
        client: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SessionStream, TransportError>> {
        (**self).dial_session(target, client, cancel)
    }
}

/// Object-safe runtime-neutral inbound async byte-stream listener (ADR 0006,
/// ADR 0007).
///
/// Direct TCP (`collective-http`), Tor onion services (`collective-tor`), and
/// in-memory duplex harnesses implement `StreamListener` so one shared HTTP/1.1
/// connection server can serve all listeners into a single [`crate::PeerHandler`].
pub trait StreamListener: Send + Sync {
    /// Transport kind accepted by this listener.
    fn kind(&self) -> TransportKind;

    /// Opaque local endpoint descriptors advertised for this listener (if any).
    fn local_endpoints(&self) -> Vec<EndpointDescriptor>;

    /// Accept the next incoming byte stream until `cancel` triggers or the
    /// listener shuts down.
    ///
    /// Returns `Ok(None)` when the listener has shut down cleanly, or
    /// `Err(TransportError::Cancelled)` when `cancel` fires.
    fn accept<'a>(
        &'a self,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Option<AcceptedStream>, TransportError>>;
}

impl<L: StreamListener + ?Sized> StreamListener for &L {
    fn kind(&self) -> TransportKind {
        (**self).kind()
    }

    fn local_endpoints(&self) -> Vec<EndpointDescriptor> {
        (**self).local_endpoints()
    }

    fn accept<'a>(
        &'a self,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Option<AcceptedStream>, TransportError>> {
        (**self).accept(cancel)
    }
}

impl<L: StreamListener + ?Sized> StreamListener for Box<L> {
    fn kind(&self) -> TransportKind {
        (**self).kind()
    }

    fn local_endpoints(&self) -> Vec<EndpointDescriptor> {
        (**self).local_endpoints()
    }

    fn accept<'a>(
        &'a self,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Option<AcceptedStream>, TransportError>> {
        (**self).accept(cancel)
    }
}

impl<L: StreamListener + ?Sized> StreamListener for Arc<L> {
    fn kind(&self) -> TransportKind {
        (**self).kind()
    }

    fn local_endpoints(&self) -> Vec<EndpointDescriptor> {
        (**self).local_endpoints()
    }

    fn accept<'a>(
        &'a self,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Option<AcceptedStream>, TransportError>> {
        (**self).accept(cancel)
    }
}
