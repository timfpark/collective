//! Runtime-neutral peer transport contracts, unified error taxonomy, pull-based
//! chunked byte streams, policy-gated endpoint router, scoped contact and session checks,
//! and contract test double for Collective (ADRs 0006, 0007 and 0021).
//!
//! `collective-transport` (`kind = "contract"`, `runtime = "deterministic"`)
//! depends strictly on `collective-runtime` and never imports
//! `collective-storage`, Tokio, Hyper, HTTP, or Tor.

pub mod address;
pub mod contact;
pub mod contract;
pub mod dialer;
pub mod error;
pub mod loopback;
pub mod options;
pub mod router;
pub mod session;
pub mod stream;

pub use bytes::Bytes;
pub use futures_io::{AsyncRead, AsyncWrite};

pub use address::{
    EndpointDescriptor, InvalidOperationId, InvalidPeerId, MAX_OPERATION_ID_BYTES,
    MAX_PEER_ID_BYTES, OperationId, PeerContext, PeerId, ReachabilityMode, TransportKind,
};
pub use contact::{
    ContactBody, ContactClock, ContactEndpoint, ContactError, ContactLimits, ContactPurpose,
    ContactRecord, ContactRevision, ContactRoutes, ContactScope, ContactTimeNs, ContactUpdate,
    ContactVerifier, Freshness, ResolvedContact, ScopedPeer, ServingRole, SessionRoute,
};
pub use contract::{PeerHandler, PeerTransport, RequestReply};
pub use dialer::{
    AcceptedStream, AsyncByteStream, BoxAsyncStream, SessionStream, StreamDialer, StreamListener,
    box_async_stream,
};
pub use error::TransportError;
pub use loopback::{CallKind, FaultAction, LoopbackPeerTransport, RecordedCall};
pub use options::{
    CallOptions, DEFAULT_CALL_TIMEOUT, DEFAULT_MAX_CHUNK_BYTES, DEFAULT_MAX_REQUEST_BYTES,
    DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_STREAM_IDLE_CHUNK_TIMEOUT, DEFAULT_STREAM_OPEN_TIMEOUT,
    StreamOptions,
};
pub use router::{
    EndpointTransport, PeerTransportBackend, RoutedSession, RouterConfigError, RoutingPolicy,
    SessionChannel, SessionDialer, SessionQuery, TransportRouter,
};
pub use session::{
    ChannelBinding, ClientIdentity, ClientRole, ClientWindow, ClientWindows, Permission,
    ProofDirection, SessionAcceptor, SessionAdmission, SessionBinding, SessionCall, SessionPolicy,
    SessionProofs, SessionTarget, SessionValidity, SessionVerifier, VerifiedSession,
};
pub use stream::{BoxChunkStream, ChunkStream, NextChunkFuture};
