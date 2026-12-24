//! Typed outbound peer client with mandatory raw-byte CID verification and
//! read-only inbound [`PeerHandler`] over [`LocalStore`] (ADRs 0002, 0003,
//! 0006, 0009, and 0010).

use std::fmt;
use std::sync::Arc;

use collective_object::{Cid, FormatPolicy, ObjectBounds, ObjectError};
use collective_runtime::{BoxFuture, DurationNs};
use collective_storage::{LocalStore, LocalStoreError};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, DEFAULT_CALL_TIMEOUT, OperationId, PeerContext,
    PeerHandler, PeerId, PeerTransport, TransportError,
};

use crate::wire::{
    GetObjectRequest, OP_GET_OBJECT, decode_get_object_request_with_policy,
    encode_get_object_request_with_policy, encode_get_object_response_from_arc,
};

/// Typed error returned by [`PeerClient`] operations (ADR 0006, ADR 0009).
///
/// Explicitly separates peer transport failures ([`Self::Transport`]) from
/// core content-address verification failures ([`Self::IntegrityMismatch`],
/// raised above `PeerTransport` whenever a peer delivers wire-valid bytes whose
/// recomputed digest disagrees with the requested [`Cid`]) and locally
/// unverifiable CIDs ([`Self::UnverifiableCid`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerClientError {
    /// Underlying peer transport error (below CID verification).
    Transport(TransportError),
    /// Core CID integrity verification failure (above `PeerTransport`, ADR 0006):
    /// the peer returned wire-valid bytes whose hash did not match the
    /// requested [`Cid`]. The bytes were discarded without storing; callers
    /// should penalize the peer and try another peer.
    IntegrityMismatch {
        /// The requested content identifier.
        expected: Cid,
        /// The content identifier computed over the received raw bytes.
        actual: Cid,
    },
    /// The requested [`Cid`] uses an unsupported or policy-disallowed CID
    /// version or hash algorithm, so received bytes could not be verified
    /// (ADR 0002, ADR 0003, ADR 0009).
    UnverifiableCid(ObjectError),
}

impl PeerClientError {
    /// Return `true` if the peer served bytes failing raw-byte CID
    /// verification.
    #[must_use]
    pub const fn is_integrity_mismatch(&self) -> bool {
        matches!(self, Self::IntegrityMismatch { .. })
    }

    /// Return `true` if the peer validly reported [`TransportError::NotFound`].
    #[must_use]
    pub const fn is_not_found(&self) -> bool {
        matches!(self, Self::Transport(TransportError::NotFound))
    }

    /// Return `true` if the operation was cancelled locally.
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self, Self::Transport(TransportError::Cancelled))
    }

    /// Return `true` if a caller should fail over and try another peer
    /// (ADR 0006).
    ///
    /// Returns `true` for [`Self::IntegrityMismatch`] and for transport errors
    /// where [`TransportError::should_try_another_peer`] is `true`. Returns
    /// `false` for [`Self::UnverifiableCid`], [`TransportError::Cancelled`],
    /// and [`TransportError::Rejected`].
    #[must_use]
    pub const fn should_try_another_peer(&self) -> bool {
        match self {
            Self::IntegrityMismatch { .. } => true,
            Self::Transport(err) => err.should_try_another_peer(),
            Self::UnverifiableCid(_) => false,
        }
    }

    /// Return `true` if this error reflects a provable peer protocol or
    /// integrity violation warranting peer-reputation penalties (ADR 0006,
    /// ADR 0012).
    ///
    /// Returns `true` strictly for [`Self::IntegrityMismatch`] and
    /// [`TransportError::MalformedResponse`].
    #[must_use]
    pub const fn should_penalize_peer(&self) -> bool {
        match self {
            Self::IntegrityMismatch { .. } => true,
            Self::Transport(err) => err.should_penalize_peer(),
            Self::UnverifiableCid(_) => false,
        }
    }

    /// Return `true` if retrying the same peer after bounded backoff is
    /// appropriate for an operation with the given `idempotent` flag.
    ///
    /// Never retries [`Self::IntegrityMismatch`] or [`Self::UnverifiableCid`].
    #[must_use]
    pub const fn should_retry_same_peer(&self, idempotent: bool) -> bool {
        match self {
            Self::Transport(err) => err.should_retry_same_peer(idempotent),
            Self::IntegrityMismatch { .. } | Self::UnverifiableCid(_) => false,
        }
    }
}

impl From<TransportError> for PeerClientError {
    fn from(err: TransportError) -> Self {
        Self::Transport(err)
    }
}

impl fmt::Display for PeerClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(err) => write!(f, "peer transport error: {err}"),
            Self::IntegrityMismatch { expected, actual } => write!(
                f,
                "integrity mismatch: peer returned bytes with CID {actual}, expected {expected}"
            ),
            Self::UnverifiableCid(err) => write!(f, "unverifiable CID: {err}"),
        }
    }
}

impl std::error::Error for PeerClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(err) => Some(err),
            Self::IntegrityMismatch { .. } => None,
            Self::UnverifiableCid(err) => Some(err),
        }
    }
}

/// Combined error returned by [`PeerClient::get_object_into_store`] and
/// [`PeerClient::get_object_into_store_with_options`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FetchAndStoreError {
    /// Fetching or verifying the object from the remote peer failed; nothing
    /// was written to [`LocalStore`].
    Peer(PeerClientError),
    /// The object passed raw-byte CID verification, but storing it in
    /// [`LocalStore`] failed (for example, [`LocalStoreError::CapacityExceeded`]).
    LocalStore(LocalStoreError),
}

impl From<PeerClientError> for FetchAndStoreError {
    fn from(err: PeerClientError) -> Self {
        Self::Peer(err)
    }
}

impl From<LocalStoreError> for FetchAndStoreError {
    fn from(err: LocalStoreError) -> Self {
        Self::LocalStore(err)
    }
}

impl fmt::Display for FetchAndStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Peer(err) => write!(f, "peer fetch failed: {err}"),
            Self::LocalStore(err) => write!(f, "local store write failed: {err}"),
        }
    }
}

impl std::error::Error for FetchAndStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Peer(err) => Some(err),
            Self::LocalStore(err) => Some(err),
        }
    }
}

fn check_cid_verifiable(cid: &Cid, policy: FormatPolicy) -> Result<(), PeerClientError> {
    let version = cid.version();
    if !version.is_supported() || (!policy.allows_draft() && version.is_draft()) {
        return Err(PeerClientError::UnverifiableCid(
            ObjectError::UnsupportedCidVersion { version },
        ));
    }
    let algorithm = cid.hash_algorithm();
    if !algorithm.is_supported() || (!policy.allows_draft() && algorithm.is_draft()) {
        return Err(PeerClientError::UnverifiableCid(
            ObjectError::UnsupportedHashAlgorithm { algorithm },
        ));
    }
    Ok(())
}

/// Outbound typed peer client wrapping [`PeerTransport`] with mandatory
/// raw-byte [`Cid`] verification (ADRs 0002, 0003, 0006, and 0009).
///
/// Every `GetObject` call:
/// - rejects locally unverifiable CIDs before hitting the network,
/// - enforces [`CallOptions`] (`timeout`, normative
///   `ObjectBounds::max_raw_object_bytes`, `idempotent = true`, `cancel`), and
/// - hashes the exact received raw bytes against the requested [`Cid`] before
///   returning or storing them, discarding tampered bytes and returning
///   [`PeerClientError::IntegrityMismatch`].
#[derive(Clone)]
pub struct PeerClient<T = Arc<dyn PeerTransport>> {
    transport: T,
    bounds: ObjectBounds,
    policy: FormatPolicy,
    default_timeout: DurationNs,
}

impl<T> fmt::Debug for PeerClient<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerClient")
            .field("bounds", &self.bounds)
            .field("policy", &self.policy)
            .field("default_timeout", &self.default_timeout)
            .finish_non_exhaustive()
    }
}

impl<T: PeerTransport> PeerClient<T> {
    /// Construct a [`PeerClient`] wrapping `transport` with Stage 1 draft
    /// defaults ([`ObjectBounds::DRAFT_DEFAULT`], [`FormatPolicy::AllowDraft`],
    /// and [`DEFAULT_CALL_TIMEOUT`]).
    #[must_use]
    pub const fn new(transport: T) -> Self {
        Self {
            transport,
            bounds: ObjectBounds::DRAFT_DEFAULT,
            policy: FormatPolicy::AllowDraft,
            default_timeout: DEFAULT_CALL_TIMEOUT,
        }
    }

    /// Override the normative [`ObjectBounds`] enforced on inbound responses
    /// (including `max_raw_object_bytes`).
    #[must_use]
    pub const fn with_bounds(mut self, bounds: ObjectBounds) -> Self {
        self.bounds = bounds;
        self
    }

    /// Override the [`FormatPolicy`] governing CID and wire version support.
    #[must_use]
    pub const fn with_policy(mut self, policy: FormatPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Override the default per-call timeout used by [`Self::get_object`] and
    /// [`Self::default_call_options`].
    #[must_use]
    pub const fn with_default_timeout(mut self, timeout: DurationNs) -> Self {
        self.default_timeout = timeout;
        self
    }

    /// Return the configured normative [`ObjectBounds`].
    #[must_use]
    pub const fn bounds(&self) -> &ObjectBounds {
        &self.bounds
    }

    /// Return the active [`FormatPolicy`].
    #[must_use]
    pub const fn policy(&self) -> FormatPolicy {
        self.policy
    }

    /// Return the default per-call timeout.
    #[must_use]
    pub const fn default_timeout(&self) -> DurationNs {
        self.default_timeout
    }

    /// Borrow the wrapped [`PeerTransport`].
    #[must_use]
    pub const fn transport(&self) -> &T {
        &self.transport
    }

    /// Build default [`CallOptions`] for `GetObject`: configured
    /// `default_timeout`, normative `bounds.max_raw_object_bytes`, and
    /// `idempotent = true`.
    #[must_use]
    pub fn default_call_options(&self) -> CallOptions {
        CallOptions::new(self.default_timeout, self.bounds.max_raw_object_bytes)
            .with_idempotent(true)
    }

    /// Fetch and verify raw stored object bytes for bare `cid` from `peer`
    /// using [`Self::default_call_options`].
    ///
    /// # Errors
    ///
    /// - [`PeerClientError::IntegrityMismatch`] if the peer returned wire-valid
    ///   bytes whose recomputed hash disagrees with `cid`.
    /// - [`PeerClientError::Transport`] on any peer transport failure
    ///   (`NotFound`, `Unreachable`, `TimedOut`, `Cancelled`, `Overloaded`,
    ///   `Rejected`, or `MalformedResponse`).
    /// - [`PeerClientError::UnverifiableCid`] if `cid` uses an unsupported or
    ///   policy-disallowed CID version or hash algorithm.
    pub async fn get_object(&self, peer: &PeerId, cid: &Cid) -> Result<Bytes, PeerClientError> {
        self.get_object_with_options(peer, cid, self.default_call_options())
            .await
    }

    /// Fetch and verify raw stored object bytes for bare `cid` from `peer`
    /// using explicit `opts`.
    ///
    /// Always clamps `opts.max_response_bytes` to at most
    /// `self.bounds.max_raw_object_bytes` and marks `idempotent = true`.
    ///
    /// # Errors
    ///
    /// Returns the same [`PeerClientError`] variants as [`Self::get_object`].
    pub async fn get_object_with_options(
        &self,
        peer: &PeerId,
        cid: &Cid,
        opts: CallOptions,
    ) -> Result<Bytes, PeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(PeerClientError::Transport(TransportError::Cancelled));
        }

        // Step 1a pre-flight: avoid dialing the network for a CID we cannot
        // verify under the active format policy.
        check_cid_verifiable(cid, self.policy)?;

        let request = GetObjectRequest::new(cid.clone());
        let request_bytes = encode_get_object_request_with_policy(&request, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;

        let effective_max_bytes = opts
            .max_response_bytes
            .min(self.bounds.max_raw_object_bytes);
        let effective_opts = opts
            .with_max_response_bytes(effective_max_bytes)
            .with_idempotent(true);

        let raw_bytes = self
            .transport
            .request(peer, OP_GET_OBJECT, request_bytes, effective_opts)
            .await
            .map_err(PeerClientError::Transport)?;

        // Defense-in-depth byte cap check before hashing in case a transport
        // backend failed to enforce `opts.max_response_bytes`.
        if raw_bytes.len() > effective_max_bytes {
            return Err(PeerClientError::Transport(
                TransportError::MalformedResponse,
            ));
        }

        // Step 1b/1c mandatory raw-byte CID verification before returning or
        // trusting any byte received from the peer.
        match cid.verify_raw_bytes_within_bounds(&raw_bytes, &self.bounds, self.policy) {
            Ok(()) => Ok(raw_bytes),
            Err(ObjectError::CidMismatch { expected, actual }) => {
                Err(PeerClientError::IntegrityMismatch { expected, actual })
            }
            Err(ObjectError::RawObjectTooLarge { .. }) => Err(PeerClientError::Transport(
                TransportError::MalformedResponse,
            )),
            Err(err) => Err(PeerClientError::UnverifiableCid(err)),
        }
    }

    /// Fetch raw object bytes for `cid` from `peer`, perform mandatory raw-byte
    /// CID verification, and — **only if verification succeeds** — store the
    /// verified bytes in `store` (volatile until the caller calls
    /// [`LocalStore::flush`]).
    ///
    /// On [`PeerClientError::IntegrityMismatch`] or any transport error, the
    /// received bytes are discarded and `store` is never written to.
    ///
    /// # Errors
    ///
    /// Returns [`FetchAndStoreError::Peer`] if fetching or CID verification
    /// fails, or [`FetchAndStoreError::LocalStore`] if storing verified bytes
    /// fails.
    pub async fn get_object_into_store<S: LocalStore + ?Sized>(
        &self,
        store: &S,
        peer: &PeerId,
        cid: &Cid,
    ) -> Result<Arc<[u8]>, FetchAndStoreError> {
        self.get_object_into_store_with_options(store, peer, cid, self.default_call_options())
            .await
    }

    /// Fetch, verify, and store raw object bytes for `cid` from `peer` using
    /// explicit `opts`.
    ///
    /// The write to `store` remains volatile until the caller explicitly calls
    /// [`LocalStore::flush`] (ADR 0005, ADR 0006).
    ///
    /// # Errors
    ///
    /// Returns [`FetchAndStoreError::Peer`] or [`FetchAndStoreError::LocalStore`].
    pub async fn get_object_into_store_with_options<S: LocalStore + ?Sized>(
        &self,
        store: &S,
        peer: &PeerId,
        cid: &Cid,
        opts: CallOptions,
    ) -> Result<Arc<[u8]>, FetchAndStoreError> {
        let verified_bytes = self.get_object_with_options(peer, cid, opts).await?;
        let stored: Arc<[u8]> = Arc::from(verified_bytes.as_ref());
        store.put_object(cid, Arc::clone(&stored)).await?;
        Ok(stored)
    }
}

/// Read-only inbound [`PeerHandler`] serving Stage 1 `GetObject` requests
/// strictly from [`LocalStore`] (ADR 0006).
///
/// Security invariants:
/// - Never mutates, deletes, pins, unpins, or flushes [`LocalStore`] on behalf
///   of remote peers.
/// - Rejects unknown operations, all Stage 1 stream opens, oversized requests,
///   and malformed wire frames with [`TransportError::Rejected`].
/// - Maps [`LocalStoreError::UnavailableLocally`] (and local bit-rot
///   [`LocalStoreError::CorruptLocalData`], never serving corrupt bytes) to
///   [`TransportError::NotFound`] so callers cleanly fail over to another peer.
/// - Maps transient local [`LocalStoreError::Io`] failures to
///   [`TransportError::Overloaded`].
/// - Returns raw stored object bytes directly in the response body without
///   redundant outer framing.
#[derive(Clone)]
pub struct HostPeerHandler<S = Arc<dyn LocalStore>> {
    store: S,
    policy: FormatPolicy,
}

impl<S> fmt::Debug for HostPeerHandler<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostPeerHandler")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl<S: LocalStore> HostPeerHandler<S> {
    /// Construct a read-only [`HostPeerHandler`] backed by `store` using
    /// [`FormatPolicy::AllowDraft`].
    #[must_use]
    pub const fn new(store: S) -> Self {
        Self {
            store,
            policy: FormatPolicy::AllowDraft,
        }
    }

    /// Override the [`FormatPolicy`] enforced on inbound wire requests.
    #[must_use]
    pub const fn with_policy(mut self, policy: FormatPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Return the active [`FormatPolicy`].
    #[must_use]
    pub const fn policy(&self) -> FormatPolicy {
        self.policy
    }

    /// Borrow the backing [`LocalStore`].
    #[must_use]
    pub const fn store(&self) -> &S {
        &self.store
    }
}

fn map_local_store_read_error(err: LocalStoreError) -> TransportError {
    match err {
        LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_) => {
            TransportError::NotFound
        }
        LocalStoreError::Io(_)
        | LocalStoreError::CapacityExceeded { .. }
        | LocalStoreError::Pinned(_) => TransportError::Overloaded,
    }
}

impl<S: LocalStore> PeerHandler for HostPeerHandler<S> {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if ctx.is_cancelled() {
                return Err(TransportError::Cancelled);
            }

            if op != OP_GET_OBJECT {
                return Err(TransportError::Rejected);
            }

            let request = decode_get_object_request_with_policy(&payload, self.policy)
                .map_err(|_| TransportError::Rejected)?;

            let raw_bytes = self
                .store
                .get_object(request.cid())
                .await
                .map_err(map_local_store_read_error)?;

            if ctx.is_cancelled() {
                return Err(TransportError::Cancelled);
            }

            Ok(encode_get_object_response_from_arc(raw_bytes))
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            if ctx.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            // Stage 1 exposes only read-only bounded GetObject requests;
            // remote stream opens are explicitly rejected.
            Err(TransportError::Rejected)
        })
    }
}
