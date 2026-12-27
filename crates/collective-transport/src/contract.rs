//! Object-safe runtime-neutral [`PeerTransport`] (outbound) and
//! [`PeerHandler`] (inbound) contracts (ADR 0006).
//!
//! Core host crates own typed peer protocol facades, canonical wire codecs, and
//! cryptographic CID verification above this seam; every transport below it
//! (simulator, direct HTTP/1.1, and Tor) moves only bounded byte requests,
//! bounded byte responses, and pull-based chunked byte streams between logical
//! [`PeerId`]s.

use std::sync::Arc;

use bytes::Bytes;
use collective_runtime::BoxFuture;

use crate::address::{OperationId, PeerContext, PeerId};
use crate::error::TransportError;
use crate::options::{CallOptions, StreamOptions};
use crate::router::{RoutedSession, SessionQuery};
use crate::stream::BoxChunkStream;

/// Object-safe outbound peer networking contract implemented by every
/// transport backend, [`crate::TransportRouter`], and runtime-neutral
/// middleware decorator (ADR 0006).
pub trait PeerTransport: Send + Sync {
    /// Return an already checked channel, never a name or a hint. Scoped
    /// consumers dispatch on the returned session itself, not on `self`.
    /// Address-only transports have no such channel.
    fn scoped_session(&self, _query: SessionQuery<'_>) -> Option<RoutedSession> {
        None
    }

    /// Execute a bounded request-response exchange with `peer`.
    ///
    /// Implementations must enforce `opts.timeout`, `opts.max_response_bytes`
    /// (incrementally while reading), and `opts.cancel`, mapping transport
    /// failures into [`TransportError`]. Receiving transport edges also enforce
    /// a receiver-side maximum request payload size (defaulting to
    /// [`crate::DEFAULT_MAX_REQUEST_BYTES`]) and reject oversized requests with
    /// [`TransportError::Rejected`]. Returned bytes are unverified raw wire or
    /// object bytes; callers verify CID integrity above this seam.
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>>;

    /// Open a pull-based, backpressured, cancellable chunked byte stream from
    /// `peer`.
    ///
    /// Implementations must enforce `opts.open_timeout`,
    /// `opts.idle_chunk_timeout`, `opts.max_chunk_bytes`,
    /// `opts.max_total_bytes`, and `opts.cancel`. Receiving transport edges
    /// enforce a receiver-side maximum request payload size on `payload` and
    /// reject oversized opens with [`TransportError::Rejected`]. Dropping the
    /// returned [`BoxChunkStream`] cancels the transfer immediately and
    /// releases permits on both sides.
    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>>;
}

impl<T: PeerTransport + ?Sized> PeerTransport for &T {
    fn scoped_session(&self, query: SessionQuery<'_>) -> Option<RoutedSession> {
        (**self).scoped_session(query)
    }

    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        (**self).request(peer, op, payload, opts)
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        (**self).open_stream(peer, op, payload, opts)
    }
}

impl<T: PeerTransport + ?Sized> PeerTransport for Box<T> {
    fn scoped_session(&self, query: SessionQuery<'_>) -> Option<RoutedSession> {
        (**self).scoped_session(query)
    }

    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        (**self).request(peer, op, payload, opts)
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        (**self).open_stream(peer, op, payload, opts)
    }
}

impl<T: PeerTransport + ?Sized> PeerTransport for Arc<T> {
    fn scoped_session(&self, query: SessionQuery<'_>) -> Option<RoutedSession> {
        (**self).scoped_session(query)
    }

    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        (**self).request(peer, op, payload, opts)
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        (**self).open_stream(peer, op, payload, opts)
    }
}

/// Object-safe inbound peer request and stream handler implemented by core host
/// code and registered with simulated, direct HTTP, and Tor listeners
/// (ADR 0006).
///
/// Register distinct scoped handlers for direct, Tor-only and private
/// listeners. A transport's source label cannot authenticate a caller.
///
/// # Transport-edge obligation
///
/// Every inbound transport server (the deterministic simulator, shared HTTP/1.1
/// `serve_connection`, Tor onion-service listener, and
/// [`crate::LoopbackPeerTransport`]) **must** enforce a receiver-side maximum
/// request payload byte cap (defaulting to
/// [`crate::DEFAULT_MAX_REQUEST_BYTES`]) **before** invoking
/// [`Self::handle_request`] or [`Self::handle_stream`], rejecting oversized
/// payloads with [`TransportError::Rejected`] without delivering them to the
/// handler.
pub trait PeerHandler: Send + Sync {
    /// Handle an inbound bounded request from a remote peer.
    ///
    /// `payload` has already been bounded by the receiving transport edge's
    /// maximum request payload limit.
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>>;

    /// Handle an inbound request to open a pull-based response byte stream.
    ///
    /// `payload` has already been bounded by the receiving transport edge's
    /// maximum request payload limit.
    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>>;
}

impl<H: PeerHandler + ?Sized> PeerHandler for &H {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        (**self).handle_request(ctx, op, payload)
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        (**self).handle_stream(ctx, op, payload)
    }
}

impl<H: PeerHandler + ?Sized> PeerHandler for Box<H> {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        (**self).handle_request(ctx, op, payload)
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        (**self).handle_stream(ctx, op, payload)
    }
}

impl<H: PeerHandler + ?Sized> PeerHandler for Arc<H> {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        (**self).handle_request(ctx, op, payload)
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        (**self).handle_stream(ctx, op, payload)
    }
}
