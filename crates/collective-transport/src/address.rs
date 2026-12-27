//! Transport-neutral peer addressing, operation identifiers, opaque endpoint
//! descriptors, reachability modes, and inbound caller context (ADR 0006).
//!
//! Core host logic addresses peers strictly by logical [`PeerId`] and never
//! parses, validates syntax for, or branches on IP addresses, ports, URLs, or
//! `.onion` strings.

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use collective_runtime::CancellationToken;

/// Maximum byte length accepted for a logical [`PeerId`].
pub const MAX_PEER_ID_BYTES: usize = 256;

/// Maximum byte length accepted for a canonical [`OperationId`].
pub const MAX_OPERATION_ID_BYTES: usize = 64;

/// Error returned when constructing a [`PeerId`] from invalid bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidPeerId {
    /// A logical peer identifier cannot be empty.
    Empty,
    /// The supplied byte slice exceeded [`MAX_PEER_ID_BYTES`].
    TooLong {
        /// Actual byte length supplied.
        len: usize,
        /// Maximum permitted byte length.
        max: usize,
    },
}

impl fmt::Display for InvalidPeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "peer id must not be empty"),
            Self::TooLong { len, max } => {
                write!(f, "peer id length {len} exceeds maximum {max} bytes")
            }
        }
    }
}

impl std::error::Error for InvalidPeerId {}

/// Opaque logical peer identifier (ADR 0006).
///
/// `PeerId` holds raw opaque identifier bytes (never an IP address, port, URL,
/// or `.onion` hostname) with canonical unsigned-byte lexicographic ordering
/// and unambiguous lowercase-hex [`fmt::Display`].
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerId(Bytes);

impl PeerId {
    /// Maximum byte length of a [`PeerId`].
    pub const MAX_LEN: usize = MAX_PEER_ID_BYTES;

    /// Validate and construct a [`PeerId`] from raw opaque bytes.
    pub fn try_new(bytes: impl Into<Bytes>) -> Result<Self, InvalidPeerId> {
        let bytes = bytes.into();
        if bytes.is_empty() {
            return Err(InvalidPeerId::Empty);
        }
        if bytes.len() > Self::MAX_LEN {
            return Err(InvalidPeerId::TooLong {
                len: bytes.len(),
                max: Self::MAX_LEN,
            });
        }
        Ok(Self(bytes))
    }

    /// Construct a [`PeerId`] from raw opaque bytes.
    ///
    /// # Panics
    ///
    /// Panics if `bytes` is empty or exceeds [`Self::MAX_LEN`].
    #[must_use]
    pub fn new(bytes: impl Into<Bytes>) -> Self {
        Self::try_new(bytes).expect("invalid peer id bytes")
    }

    /// Construct a zero-allocation [`PeerId`] from a static byte slice.
    ///
    /// # Panics
    ///
    /// Panics if `bytes` is empty or exceeds [`Self::MAX_LEN`].
    #[must_use]
    pub fn from_static(bytes: &'static [u8]) -> Self {
        Self::new(Bytes::from_static(bytes))
    }

    /// Construct a canonical 8-byte big-endian [`PeerId`] from a numeric slot
    /// identifier (useful in deterministic simulations and tests).
    ///
    /// Big-endian encoding preserves numerical ordering under [`Ord`].
    #[must_use]
    pub fn from_u64(id: u64) -> Self {
        Self(Bytes::copy_from_slice(&id.to_be_bytes()))
    }

    /// Borrow the underlying raw opaque bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consume `self` and return the underlying reference-counted [`Bytes`].
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.0
    }

    /// Return the byte length of this identifier.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Return `true` if this identifier has zero bytes (always `false` for
    /// validated `PeerId` instances).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl AsRef<[u8]> for PeerId {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl TryFrom<Bytes> for PeerId {
    type Error = InvalidPeerId;

    fn try_from(value: Bytes) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<Vec<u8>> for PeerId {
    type Error = InvalidPeerId;

    fn try_from(value: Vec<u8>) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<&[u8]> for PeerId {
    type Error = InvalidPeerId;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        Self::try_new(Bytes::copy_from_slice(value))
    }
}

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in &self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PeerId({self})")
    }
}

/// Error returned when constructing an [`OperationId`] from a non-canonical
/// string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidOperationId {
    /// Operation identifiers must not be empty.
    Empty,
    /// Operation identifier exceeded [`MAX_OPERATION_ID_BYTES`].
    TooLong {
        /// Actual byte length supplied.
        len: usize,
        /// Maximum permitted byte length.
        max: usize,
    },
    /// Operation identifier contained characters outside canonical lowercase
    /// ASCII `[a-z0-9._-]`, did not start with `[a-z0-9]`, or contained `..`.
    InvalidFormat,
}

impl fmt::Display for InvalidOperationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "operation id must not be empty"),
            Self::TooLong { len, max } => {
                write!(f, "operation id length {len} exceeds maximum {max} bytes")
            }
            Self::InvalidFormat => write!(
                f,
                "operation id must start with [a-z0-9], contain only [a-z0-9._-], and avoid '..'"
            ),
        }
    }
}

impl std::error::Error for InvalidOperationId {}

const fn validate_operation_id_bytes(bytes: &[u8]) -> Result<(), InvalidOperationId> {
    if bytes.is_empty() {
        return Err(InvalidOperationId::Empty);
    }
    if bytes.len() > MAX_OPERATION_ID_BYTES {
        return Err(InvalidOperationId::TooLong {
            len: bytes.len(),
            max: MAX_OPERATION_ID_BYTES,
        });
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(InvalidOperationId::InvalidFormat);
    }
    let mut i = 0;
    let mut prev_dot = false;
    while i < bytes.len() {
        let b = bytes[i];
        let valid =
            b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-' || b == b'_';
        if !valid {
            return Err(InvalidOperationId::InvalidFormat);
        }
        if b == b'.' && prev_dot {
            return Err(InvalidOperationId::InvalidFormat);
        }
        prev_dot = b == b'.';
        i += 1;
    }
    Ok(())
}

#[derive(Clone)]
enum OperationIdRepr {
    Static(&'static str),
    Owned(Arc<str>),
}

/// Compact canonical identifier for a peer protocol operation (ADR 0006).
///
/// Operations use compact lowercase ASCII tokens (`[a-z0-9][a-z0-9._-]*`, up to
/// [`MAX_OPERATION_ID_BYTES`] bytes, forbidding `..`) so they map cleanly to
/// versioned HTTP routes, simulator traces, and metrics without percent-encoding
/// ambiguity.
#[derive(Clone)]
pub struct OperationId(OperationIdRepr);

impl OperationId {
    /// Maximum byte length of an [`OperationId`].
    pub const MAX_LEN: usize = MAX_OPERATION_ID_BYTES;

    /// Construct a compile-time validated [`OperationId`] from a static string
    /// literal with zero heap allocation.
    ///
    /// # Panics
    ///
    /// Panics (at compile time when evaluated in a `const` context) if `name`
    /// is empty, longer than [`Self::MAX_LEN`], or not canonical ASCII.
    #[must_use]
    pub const fn from_static(name: &'static str) -> Self {
        match validate_operation_id_bytes(name.as_bytes()) {
            Ok(()) => Self(OperationIdRepr::Static(name)),
            Err(InvalidOperationId::Empty) => panic!("operation id must not be empty"),
            Err(InvalidOperationId::TooLong { .. }) => panic!("operation id exceeds max length"),
            Err(InvalidOperationId::InvalidFormat) => panic!("invalid operation id format"),
        }
    }

    /// Validate and construct an [`OperationId`] from a dynamic string.
    pub fn try_new(name: impl AsRef<str>) -> Result<Self, InvalidOperationId> {
        let name = name.as_ref();
        validate_operation_id_bytes(name.as_bytes())?;
        Ok(Self(OperationIdRepr::Owned(Arc::<str>::from(name))))
    }

    /// Return the canonical string form of this operation identifier.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match &self.0 {
            OperationIdRepr::Static(s) => s,
            OperationIdRepr::Owned(s) => s,
        }
    }
}

impl AsRef<str> for OperationId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl TryFrom<&str> for OperationId {
    type Error = InvalidOperationId;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for OperationId {
    type Error = InvalidOperationId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl PartialEq for OperationId {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for OperationId {}

impl PartialOrd for OperationId {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OperationId {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl std::hash::Hash for OperationId {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl fmt::Display for OperationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for OperationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OperationId({:?})", self.as_str())
    }
}

/// Extensible transport backend classification (ADR 0006).
///
/// Core host code treats `TransportKind` as an opaque tag paired with an
/// [`EndpointDescriptor`]; only transport adapters and process-edge routing
/// policies branch on specific kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum TransportKind {
    /// Deterministic in-process simulated network (`collective-sim`).
    Sim,
    /// Direct TCP transport (`collective-http`).
    DirectTcp,
    /// Tor onion-service transport (`collective-tor`).
    Tor,
    /// Extension tag for experimental or future wire transports (for example,
    /// QUIC) without breaking existing descriptors.
    Custom(u16),
}

impl fmt::Display for TransportKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sim => f.write_str("sim"),
            Self::DirectTcp => f.write_str("direct-tcp"),
            Self::Tor => f.write_str("tor"),
            Self::Custom(tag) => write!(f, "custom({tag})"),
        }
    }
}

/// Opaque, transport-tagged endpoint address descriptor (ADR 0006).
///
/// Core host logic stores and relays `EndpointDescriptor`s without parsing
/// `bytes`; only the process-edge transport registered for `kind` interprets
/// them.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EndpointDescriptor {
    /// Transport backend that knows how to interpret [`Self::bytes`].
    pub kind: TransportKind,
    /// Opaque transport-specific address bytes.
    pub bytes: Bytes,
}

impl EndpointDescriptor {
    /// Construct an opaque [`EndpointDescriptor`] for `kind`.
    #[must_use]
    pub fn new(kind: TransportKind, bytes: impl Into<Bytes>) -> Self {
        Self {
            kind,
            bytes: bytes.into(),
        }
    }

    /// Construct a zero-allocation [`EndpointDescriptor`] from a static byte
    /// slice.
    #[must_use]
    pub const fn from_static(kind: TransportKind, bytes: &'static [u8]) -> Self {
        Self {
            kind,
            bytes: Bytes::from_static(bytes),
        }
    }

    /// Return the transport kind tag.
    #[must_use]
    pub const fn kind(&self) -> TransportKind {
        self.kind
    }

    /// Borrow the opaque endpoint address bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// Coarse host reachability capability exposed to core host logic (ADR 0005,
/// ADR 0006).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum ReachabilityMode {
    /// Host dials outbound and accepts inbound direct connections.
    PublicDirect,
    /// Host sits behind NAT (outbound-only) and accepts no inbound connections.
    NatRestricted,
    /// Host accepts inbound connections over Tor (standalone or dual-transport).
    TorEnabled,
}

impl ReachabilityMode {
    /// Return `true` if a host in this mode can accept inbound peer
    /// connections.
    #[must_use]
    pub const fn accepts_inbound(self) -> bool {
        match self {
            Self::PublicDirect | Self::TorEnabled => true,
            Self::NatRestricted => false,
        }
    }

    /// Return `true` if a host in this reachability mode may advertise a local
    /// inbound endpoint of `kind` (ADR 0006).
    ///
    /// - [`Self::NatRestricted`] accepts no inbound connections and advertises
    ///   no local endpoints.
    /// - [`Self::PublicDirect`] advertises direct/non-Tor inbound endpoints
    ///   (never [`TransportKind::Tor`], which requires [`Self::TorEnabled`]).
    /// - [`Self::TorEnabled`] may advertise [`TransportKind::Tor`] and, when
    ///   also permitted by routing policy in dual-transport mode, direct
    ///   inbound endpoints.
    #[must_use]
    pub const fn allows_local_endpoint(self, kind: TransportKind) -> bool {
        match self {
            Self::NatRestricted => false,
            Self::PublicDirect => !matches!(kind, TransportKind::Tor),
            Self::TorEnabled => true,
        }
    }
}

impl fmt::Display for ReachabilityMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PublicDirect => f.write_str("public-direct"),
            Self::NatRestricted => f.write_str("nat-restricted"),
            Self::TorEnabled => f.write_str("tor-enabled"),
        }
    }
}

/// Transport-neutral inbound caller context supplied to [`crate::PeerHandler`]
/// (ADR 0006).
///
/// Only a [`crate::SessionAcceptor`] can establish a caller. A simulator
/// slot, source hint or header is never an authenticated identity.
#[derive(Clone)]
pub struct PeerContext {
    source: Option<PeerId>,
    verified: Option<(crate::SessionAcceptor, crate::VerifiedSession)>,
    transport: TransportKind,
    cancel: CancellationToken,
}

impl fmt::Debug for PeerContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerContext")
            .field("transport", &self.transport)
            .field("verified_session", &self.verified.is_some())
            .finish_non_exhaustive()
    }
}

impl PeerContext {
    /// Create an unauthenticated inbound [`PeerContext`].
    #[must_use]
    pub fn new(transport: TransportKind, cancel: CancellationToken) -> Self {
        Self {
            source: None,
            verified: None,
            transport,
            cancel,
        }
    }

    pub(crate) fn verified(
        listener: crate::SessionAcceptor,
        session: crate::VerifiedSession,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            source: None,
            transport: session.server().scope.transport(),
            verified: Some((listener, session)),
            cancel,
        }
    }

    /// Label an in-memory channel for simulation accounting. This cannot
    /// change the caller or confer any session rights.
    #[must_use]
    pub fn with_source(mut self, source: Option<PeerId>) -> Self {
        self.source = source;
        self
    }

    #[must_use]
    pub fn source(&self) -> Option<&PeerId> {
        self.source.as_ref()
    }

    /// Only a proof from the caller can populate this, not the server's
    /// proof or even the client's proposed name in the transcript.
    #[must_use]
    pub fn peer_id(&self) -> Option<&PeerId> {
        self.session()?.caller()
    }

    /// Retain the original evidence even on expiry. An invalid session
    /// must be rejected, never reclassified as anonymous.
    #[must_use]
    pub fn session(&self) -> Option<&crate::VerifiedSession> {
        self.verified.as_ref().map(|(_, session)| session)
    }

    pub fn admitted_by(
        &self,
        expected: &crate::SessionAcceptor,
    ) -> Result<&crate::VerifiedSession, crate::TransportError> {
        let (listener, session) = self
            .verified
            .as_ref()
            .ok_or(crate::TransportError::Rejected)?;
        if !expected.same_listener(listener) {
            return Err(crate::TransportError::Rejected);
        }
        self.check()?;
        Ok(session)
    }

    /// A separate call on this connection, with its own cancellation scope.
    #[must_use]
    pub fn child(&self) -> Self {
        Self {
            cancel: self.cancel.child_token(),
            ..self.clone()
        }
    }

    pub(crate) fn with_cancel(&self, cancel: CancellationToken) -> Self {
        Self {
            cancel,
            ..self.clone()
        }
    }

    /// Return the coarse [`TransportKind`] over which this call arrived.
    #[must_use]
    pub const fn transport(&self) -> TransportKind {
        self.transport
    }

    /// Return the cancellation token triggered if the remote caller disconnects
    /// or the local host shuts down.
    #[must_use]
    pub fn cancel(&self) -> &CancellationToken {
        &self.cancel
    }

    /// Return `true` if this inbound call has been cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.check().is_err()
    }

    pub fn check(&self) -> Result<(), crate::TransportError> {
        if self.cancel.is_cancelled() {
            return Err(crate::TransportError::Cancelled);
        }
        if let Some(session) = self.session() {
            session.check()?;
        }
        Ok(())
    }
}
