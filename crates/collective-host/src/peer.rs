//! Typed outbound peer client with mandatory raw-byte CID verification and
//! read-only inbound [`PeerHandler`] over [`LocalStore`] (ADRs 0002, 0003,
//! 0006, 0009, and 0010).

use std::fmt;
use std::sync::Arc;

use collective_object::{
    Cid, EnvelopeVersion, FormatPolicy, ObjectBounds, ObjectError, ShardBounds,
    verify_and_decode_envelope,
};
use collective_runtime::{BoxFuture, DurationNs, Semaphore};
use collective_storage::{LocalStore, LocalStoreError};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, DEFAULT_CALL_TIMEOUT, OperationId, PeerContext,
    PeerHandler, PeerId, PeerTransport, RequestReply, TransportError,
};

use crate::collection::wire::{
    CollectionAccess, InboundScope, OP_GET_PUBLIC_RELEASE, is_collection_control_operation,
};
use crate::replication::{CompletenessCheckError, HostControlState, evaluate_has_object_durable};
use crate::shard::state::ShardHostState;
use crate::shard_replication::ShardControlState;
use crate::wire::{
    ANNOUNCE_ROOT_RESPONSE_BYTES, AnnounceRootRequest, AnnounceRootResponse, GetObjectRequest,
    HAS_OBJECT_RESPONSE_BYTES, HasObjectRequest, HasObjectResponse, ListRootsResponse,
    MAX_LIST_ROOTS_RESPONSE_BYTES, OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_HAS_OBJECT, OP_LIST_ROOTS,
    decode_announce_root_request_with_policy, decode_announce_root_response_with_policy,
    decode_get_object_request_with_policy, decode_has_object_request_with_policy,
    decode_has_object_response_with_policy, decode_list_roots_request_with_policy,
    decode_list_roots_response_with_policy, encode_announce_root_request_with_policy,
    encode_announce_root_response_with_policy, encode_get_object_request_with_policy,
    encode_get_object_response_from_arc, encode_has_object_request_with_policy,
    encode_has_object_response_with_policy, encode_list_roots_request_with_policy,
    encode_list_roots_response_with_policy,
};

/// Typed error returned by [`PeerClient`] operations (ADR 0003, ADR 0006,
/// ADR 0009).
///
/// Explicitly separates:
/// - peer transport failures ([`Self::Transport`]),
/// - Step 1 core content-address verification failures
///   ([`Self::IntegrityMismatch`], raised above `PeerTransport` whenever a peer
///   delivers wire-valid bytes whose recomputed digest disagrees with the
///   requested [`Cid`]),
/// - pre-flight local rejections ([`Self::UnverifiableCid`] and
///   [`Self::IncompatibleResponseCap`]), and
/// - Step 2 post-CID host-envelope results ([`Self::UnknownEnvelopeVersion`]
///   and [`Self::InvalidEnvelope`], which implicate format support or the
///   object writer — never the serving peer).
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
    /// A local or per-call response cap is smaller than the operation's
    /// normative limit.
    ///
    /// Rejected locally before dialing because `GetObject` does not advertise
    /// per-call byte caps to the serving peer; dialing with a sub-normative
    /// transport cap would cause the transport to abort honest spec-valid
    /// objects with [`TransportError::MalformedResponse`] (ADR 0009).
    IncompatibleResponseCap {
        /// The tighter of the applicable caller-supplied caps.
        requested: usize,
        /// Normative [`ObjectBounds::max_raw_object_bytes`] required for `GetObject`.
        normative_limit: usize,
    },
    /// Post-CID host-envelope result: the peer served intact bytes matching the
    /// requested [`Cid`], but the object declares an unfamiliar or
    /// policy-disallowed [`EnvelopeVersion`] (intact bytes with unknown
    /// children — never treated as empty links and never blamed on the serving
    /// peer; ADR 0003, ADR 0009).
    UnknownEnvelopeVersion {
        /// The unrecognized or policy-disallowed envelope version identifier.
        version: EnvelopeVersion,
    },
    /// Post-CID writer fault: the peer served intact bytes matching the
    /// requested [`Cid`], but the known-version host-visible envelope is
    /// malformed, non-canonical (unsorted or duplicate links), or exceeds
    /// normative [`ObjectBounds`] (for example, `max_links`).
    ///
    /// Implicates the object writer — never penalizes the serving peer and
    /// never triggers blind retries or failover (ADR 0003, ADR 0009).
    InvalidEnvelope(ObjectError),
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

    /// Return `true` if the request was rejected locally because
    /// `CallOptions::max_response_bytes` was below the normative object bound.
    #[must_use]
    pub const fn is_incompatible_response_cap(&self) -> bool {
        matches!(self, Self::IncompatibleResponseCap { .. })
    }

    /// Return `true` if the peer served intact CID-verified bytes whose
    /// envelope version is unfamiliar or disallowed by policy.
    #[must_use]
    pub const fn is_unknown_envelope_version(&self) -> bool {
        matches!(self, Self::UnknownEnvelopeVersion { .. })
    }

    /// Return `true` if the peer served intact CID-verified bytes whose
    /// known-version host-visible envelope failed canonical or bound checks
    /// (writer fault).
    #[must_use]
    pub const fn is_invalid_envelope(&self) -> bool {
        matches!(self, Self::InvalidEnvelope(_))
    }

    /// Return `true` if raw-byte CID verification succeeded and failure
    /// occurred during post-CID host-envelope validation (never a peer fault).
    #[must_use]
    pub const fn is_post_cid_error(&self) -> bool {
        matches!(
            self,
            Self::UnknownEnvelopeVersion { .. } | Self::InvalidEnvelope(_)
        )
    }

    /// Return `true` if a caller should fail over and try another peer
    /// (ADR 0006, ADR 0009).
    ///
    /// Returns `true` for [`Self::IntegrityMismatch`] and for transport errors
    /// where [`TransportError::should_try_another_peer`] is `true`. Returns
    /// `false` for local pre-flight rejections ([`Self::UnverifiableCid`],
    /// [`Self::IncompatibleResponseCap`]), post-CID envelope results
    /// ([`Self::UnknownEnvelopeVersion`], [`Self::InvalidEnvelope`]),
    /// [`TransportError::Cancelled`], and [`TransportError::Rejected`].
    #[must_use]
    pub const fn should_try_another_peer(&self) -> bool {
        match self {
            Self::IntegrityMismatch { .. } => true,
            Self::Transport(err) => err.should_try_another_peer(),
            Self::UnverifiableCid(_)
            | Self::IncompatibleResponseCap { .. }
            | Self::UnknownEnvelopeVersion { .. }
            | Self::InvalidEnvelope(_) => false,
        }
    }

    /// Return `true` if this error reflects a provable peer protocol or
    /// integrity violation warranting peer-reputation penalties (ADR 0006,
    /// ADR 0009, ADR 0012).
    ///
    /// Returns `true` strictly for [`Self::IntegrityMismatch`] and
    /// [`TransportError::MalformedResponse`]. Post-CID envelope faults and
    /// local option rejections never penalize the serving peer.
    #[must_use]
    pub const fn should_penalize_peer(&self) -> bool {
        match self {
            Self::IntegrityMismatch { .. } => true,
            Self::Transport(err) => err.should_penalize_peer(),
            Self::UnverifiableCid(_)
            | Self::IncompatibleResponseCap { .. }
            | Self::UnknownEnvelopeVersion { .. }
            | Self::InvalidEnvelope(_) => false,
        }
    }

    /// Return `true` if retrying the same peer after bounded backoff is
    /// appropriate for an operation with the given `idempotent` flag.
    ///
    /// Never retries [`Self::IntegrityMismatch`], pre-flight local rejections,
    /// or post-CID envelope errors.
    #[must_use]
    pub const fn should_retry_same_peer(&self, idempotent: bool) -> bool {
        match self {
            Self::Transport(err) => err.should_retry_same_peer(idempotent),
            Self::IntegrityMismatch { .. }
            | Self::UnverifiableCid(_)
            | Self::IncompatibleResponseCap { .. }
            | Self::UnknownEnvelopeVersion { .. }
            | Self::InvalidEnvelope(_) => false,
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
            Self::IncompatibleResponseCap {
                requested,
                normative_limit,
            } => write!(
                f,
                "incompatible response cap: caller max_response_bytes ({requested}) is below normative max_raw_object_bytes ({normative_limit})"
            ),
            Self::UnknownEnvelopeVersion { version } => write!(
                f,
                "unknown object envelope version 0x{:02x} (intact bytes, unknown children)",
                version.as_u8()
            ),
            Self::InvalidEnvelope(err) => {
                write!(f, "invalid object envelope (writer fault): {err}")
            }
        }
    }
}

impl std::error::Error for PeerClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(err) => Some(err),
            Self::IntegrityMismatch { .. }
            | Self::IncompatibleResponseCap { .. }
            | Self::UnknownEnvelopeVersion { .. } => None,
            Self::UnverifiableCid(err) | Self::InvalidEnvelope(err) => Some(err),
        }
    }
}

/// Combined error returned by [`PeerClient::get_object_into_store`] and
/// [`PeerClient::get_object_into_store_with_options`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FetchAndStoreError {
    /// Fetching, CID verification, or host-visible envelope validation failed;
    /// nothing was written to [`LocalStore`].
    Peer(PeerClientError),
    /// The object passed raw-byte CID verification and host-visible envelope
    /// validation, but storing it in [`LocalStore`] failed (for example,
    /// [`LocalStoreError::CapacityExceeded`]).
    LocalStore(LocalStoreError),
}

impl FetchAndStoreError {
    /// Return `true` if a caller should fail over and try another peer.
    #[must_use]
    pub const fn should_try_another_peer(&self) -> bool {
        match self {
            Self::Peer(err) => err.should_try_another_peer(),
            Self::LocalStore(_) => false,
        }
    }

    /// Return `true` if this error warrants penalizing the serving peer.
    #[must_use]
    pub const fn should_penalize_peer(&self) -> bool {
        match self {
            Self::Peer(err) => err.should_penalize_peer(),
            Self::LocalStore(_) => false,
        }
    }

    /// Return `true` if retrying the same peer after bounded backoff is
    /// appropriate for an operation with the given `idempotent` flag.
    #[must_use]
    pub const fn should_retry_same_peer(&self, idempotent: bool) -> bool {
        match self {
            Self::Peer(err) => err.should_retry_same_peer(idempotent),
            Self::LocalStore(_) => false,
        }
    }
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

pub(crate) fn validate_cid_verifiable(cid: &Cid, policy: FormatPolicy) -> Result<(), ObjectError> {
    cid.check_verifiable(policy)
}

fn check_cid_verifiable(cid: &Cid, policy: FormatPolicy) -> Result<(), PeerClientError> {
    validate_cid_verifiable(cid, policy).map_err(PeerClientError::UnverifiableCid)
}

/// Outbound typed peer client wrapping [`PeerTransport`] with mandatory
/// raw-byte [`Cid`] verification and host-visible envelope validation
/// (ADRs 0002, 0003, 0006, and 0009).
///
/// Every `GetObject` call:
/// - rejects locally unverifiable CIDs and sub-normative response byte caps
///   before hitting the network,
/// - enforces [`CallOptions`] (`timeout`, normative
///   `ObjectBounds::max_raw_object_bytes`, `idempotent = true`, `cancel`),
/// - hashes the exact received raw bytes against the requested [`Cid`] before
///   parsing or storing them, discarding tampered bytes and returning
///   [`PeerClientError::IntegrityMismatch`], and
/// - validates the host-visible object envelope (keeping `payload_section`
///   strictly opaque), surfacing [`PeerClientError::UnknownEnvelopeVersion`]
///   and [`PeerClientError::InvalidEnvelope`] without penalizing the serving
///   peer.
///
/// Draft collection calls require [`Self::with_collection_scope`] or a
/// client from [`crate::Host::new_for_collection`]. [`Self::get_public_release`]
/// requires a public-direct reader session for the expected collection.
///
/// # Outbound session boundary
///
/// `PeerClient` is intentionally generic over `T: PeerTransport` so contract
/// doubles such as [`collective_transport::LoopbackPeerTransport`] can inject
/// raw response faults without a handshake. It does **not** authenticate `T`.
/// For durable public reads ([`FormatPolicy::DurableOnly`]), callers must
/// construct `PeerClient` or [`crate::Host`] over a verified
/// [`collective_transport::ContactScope::PublicDirect`]
/// [`collective_transport::ClientRole::Reader`]
/// [`collective_transport::RoutedSession`] opened via
/// [`collective_transport::TransportRouter::open_session`] with no
/// address-only fallback backend. `RoutedSession` rechecks the verified server
/// identity, route generation and live validity before writing any request
/// bytes, rejecting unverified, mismatched, expired or revoked routes without
/// sending the requested [`Cid`]. Wiring and enforcing real TLS-bound HTTP
/// public-reader sessions belongs to issue #556.
#[derive(Clone)]
pub struct PeerClient<T = Arc<dyn PeerTransport>> {
    pub(crate) transport: T,
    pub(crate) collection: Option<CollectionAccess>,
    pub(crate) bounds: ObjectBounds,
    pub(crate) shard_bounds: ShardBounds,
    pub(crate) policy: FormatPolicy,
    pub(crate) default_timeout: DurationNs,
}

impl<T> fmt::Debug for PeerClient<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerClient")
            .field("bounds", &self.bounds)
            .field("shard_bounds", &self.shard_bounds)
            .field("policy", &self.policy)
            .field("default_timeout", &self.default_timeout)
            .finish_non_exhaustive()
    }
}

impl<T: PeerTransport> PeerClient<T> {
    /// Construct a [`PeerClient`] wrapping `transport` with Stage 1 draft
    /// defaults ([`ObjectBounds::DRAFT_DEFAULT`], [`ShardBounds::DRAFT_DEFAULT`],
    /// [`FormatPolicy::AllowDraft`], and [`DEFAULT_CALL_TIMEOUT`]).
    #[must_use]
    pub const fn new(transport: T) -> Self {
        Self {
            transport,
            collection: None,
            bounds: ObjectBounds::DRAFT_DEFAULT,
            shard_bounds: ShardBounds::DRAFT_DEFAULT,
            policy: FormatPolicy::AllowDraft,
            default_timeout: DEFAULT_CALL_TIMEOUT,
        }
    }

    /// Override the normative [`ObjectBounds`] enforced on inbound responses
    /// (including `max_raw_object_bytes`, also aligning
    /// `shard_bounds.max_raw_object_bytes`).
    #[must_use]
    pub const fn with_bounds(mut self, bounds: ObjectBounds) -> Self {
        self.bounds = bounds;
        self.shard_bounds.max_raw_object_bytes = bounds.max_raw_object_bytes;
        self
    }

    /// Override the normative [`ShardBounds`] enforced on inbound shard
    /// descriptor and manifest page fetches.
    #[must_use]
    pub const fn with_shard_bounds(mut self, shard_bounds: ShardBounds) -> Self {
        self.shard_bounds = shard_bounds;
        self
    }

    /// Select the CID and wire profile. [`FormatPolicy::DurableOnly`] enables
    /// only exact object and public release reads, with no draft fallback.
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

    /// Return the configured normative [`ShardBounds`].
    #[must_use]
    pub const fn shard_bounds(&self) -> &ShardBounds {
        &self.shard_bounds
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

    fn object_response_limit(&self) -> usize {
        match self.policy {
            FormatPolicy::DurableOnly => ObjectBounds::PUBLIC_V1.max_raw_object_bytes,
            FormatPolicy::AllowDraft => self.bounds.max_raw_object_bytes,
        }
    }

    /// Build default [`CallOptions`] for `GetObject`: configured timeout,
    /// the selected profile's raw object limit, and `idempotent = true`.
    #[must_use]
    pub fn default_call_options(&self) -> CallOptions {
        CallOptions::new(self.default_timeout, self.object_response_limit()).with_idempotent(true)
    }

    /// Fetch, CID-verify, and envelope-validate raw stored object bytes for
    /// bare `cid` from `peer` using [`Self::default_call_options`].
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
    /// - [`PeerClientError::IncompatibleResponseCap`] if a local cap is
    ///   below the selected profile's raw object limit.
    /// - [`PeerClientError::UnknownEnvelopeVersion`] if CID-verified bytes
    ///   declare an unfamiliar or policy-disallowed envelope version (no peer
    ///   penalty).
    /// - [`PeerClientError::InvalidEnvelope`] if CID-verified bytes contain a
    ///   malformed, non-canonical, or over-limit known-version envelope (writer
    ///   fault; no peer penalty).
    pub async fn get_object(&self, peer: &PeerId, cid: &Cid) -> Result<Bytes, PeerClientError> {
        self.get_object_with_options(peer, cid, self.default_call_options())
            .await
    }

    /// Fetch, CID-verify, and envelope-validate raw stored object bytes for
    /// bare `cid` from `peer` using explicit `opts`.
    ///
    /// Rejects a local or per-call cap below the wire limit before dialing
    /// (ADR 0009: transport caps must never penalize honest peers), clamps
    /// larger caps, and marks `idempotent = true`. The public wire limit is
    /// always [`ObjectBounds::PUBLIC_V1`], not a configurable draft bound.
    ///
    /// In [`FormatPolicy::DurableOnly`], `PeerClient` remains transport-generic
    /// and relies on the caller (and issue #556 for real HTTP + TLS) to supply
    /// a verified public-direct reader [`collective_transport::RoutedSession`]
    /// so unverified routes are rejected before sending the CID.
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

        // Reject sub-normative response caps locally before dialing: GetObject
        // does not advertise a per-call cap to the peer, so dialing with a
        // tighter cap would cause the transport to misclassify an honest peer's
        // spec-valid object as MalformedResponse (ADR 0009).
        let normative_max_bytes = self.object_response_limit();
        let requested = opts
            .max_response_bytes
            .min(self.bounds.max_raw_object_bytes);
        if requested < normative_max_bytes {
            return Err(PeerClientError::IncompatibleResponseCap {
                requested,
                normative_limit: normative_max_bytes,
            });
        }

        // Step 1a pre-flight: avoid dialing the network for a CID we cannot
        // verify under the active format policy.
        check_cid_verifiable(cid, self.policy)?;
        if self.policy == FormatPolicy::DurableOnly && self.collection.is_some() {
            // Collection sessions are still keyed by a draft CollectionId.
            return Err(TransportError::Rejected.into());
        }

        let request = GetObjectRequest::new(cid.clone());
        let request_bytes = encode_get_object_request_with_policy(&request, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;

        let effective_opts = opts
            .with_max_response_bytes(normative_max_bytes)
            .with_idempotent(true);

        let raw_bytes = self
            .transport
            .request(peer, OP_GET_OBJECT, request_bytes, effective_opts)
            .await
            .map_err(PeerClientError::Transport)?;

        // Defense-in-depth byte cap check before hashing in case a transport
        // backend failed to enforce `opts.max_response_bytes`.
        if raw_bytes.len() > normative_max_bytes {
            return Err(PeerClientError::Transport(
                TransportError::MalformedResponse,
            ));
        }

        // Step 1 (mandatory raw-byte CID verification) followed by Step 2
        // (host-visible envelope validation with opaque payload_section).
        match verify_and_decode_envelope(cid, &raw_bytes, &self.bounds, self.policy) {
            Ok(_envelope) => Ok(raw_bytes),
            Err(ObjectError::CidMismatch { expected, actual }) => {
                Err(PeerClientError::IntegrityMismatch { expected, actual })
            }
            Err(ObjectError::RawObjectTooLarge { .. }) => Err(PeerClientError::Transport(
                TransportError::MalformedResponse,
            )),
            Err(
                err @ (ObjectError::UnsupportedCidVersion { .. }
                | ObjectError::UnsupportedHashAlgorithm { .. }),
            ) => Err(PeerClientError::UnverifiableCid(err)),
            Err(ObjectError::UnknownEnvelopeVersion { version }) => {
                Err(PeerClientError::UnknownEnvelopeVersion { version })
            }
            Err(err) => Err(PeerClientError::InvalidEnvelope(err)),
        }
    }

    /// Fetch raw object bytes for `cid` from `peer`, perform mandatory raw-byte
    /// CID verification and host-visible envelope validation (leaving the
    /// payload section opaque), and — **only if both checks succeed** — store
    /// the verified bytes in `store` (volatile until the caller calls
    /// [`LocalStore::flush`]).
    ///
    /// On [`PeerClientError::IntegrityMismatch`], any post-CID envelope error,
    /// or any transport/option error, the received bytes are discarded and
    /// `store` is never written to.
    ///
    /// # Errors
    ///
    /// Returns [`FetchAndStoreError::Peer`] if fetching, CID verification, or
    /// host-visible envelope validation fails, or
    /// [`FetchAndStoreError::LocalStore`] if storing verified bytes fails.
    pub async fn get_object_into_store<S: LocalStore + ?Sized>(
        &self,
        store: &S,
        peer: &PeerId,
        cid: &Cid,
    ) -> Result<Arc<[u8]>, FetchAndStoreError> {
        self.get_object_into_store_with_options(store, peer, cid, self.default_call_options())
            .await
    }

    /// Fetch, CID-verify, envelope-validate, and store raw object bytes for
    /// `cid` from `peer` using explicit `opts`.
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

    /// Build default [`CallOptions`] for Stage 2 `HasObject(Cid)` control
    /// queries (`idempotent = true`, response cap [`HAS_OBJECT_RESPONSE_BYTES`]).
    #[must_use]
    pub fn default_has_object_call_options(&self) -> CallOptions {
        CallOptions::new(self.default_timeout, HAS_OBJECT_RESPONSE_BYTES).with_idempotent(true)
    }

    /// Build default [`CallOptions`] for Stage 2 `ListRoots()` control queries
    /// (`idempotent = true`, response cap [`MAX_LIST_ROOTS_RESPONSE_BYTES`]).
    #[must_use]
    pub fn default_list_roots_call_options(&self) -> CallOptions {
        CallOptions::new(self.default_timeout, MAX_LIST_ROOTS_RESPONSE_BYTES).with_idempotent(true)
    }

    /// Build default [`CallOptions`] for Stage 2 `AnnounceRoot(Cid)` control
    /// announcements (`idempotent = true`, response cap
    /// [`ANNOUNCE_ROOT_RESPONSE_BYTES`]).
    #[must_use]
    pub fn default_announce_root_call_options(&self) -> CallOptions {
        CallOptions::new(self.default_timeout, ANNOUNCE_ROOT_RESPONSE_BYTES).with_idempotent(true)
    }

    /// Query `peer` via `OP_HAS_OBJECT` to check whether it holds a verified
    /// durable (flushed) copy of bare `cid` and whether its reachable link
    /// subtree is complete (ADR 0003, ADR 0005, ADR 0008).
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::UnverifiableCid`] if `cid` is unverifiable
    /// under `self.policy`, or [`PeerClientError::Transport`] on transport or
    /// malformed-response failures.
    pub async fn has_object(
        &self,
        peer: &PeerId,
        cid: &Cid,
    ) -> Result<HasObjectResponse, PeerClientError> {
        self.has_object_with_options(peer, cid, self.default_has_object_call_options())
            .await
    }

    /// Query `peer` via `OP_HAS_OBJECT` with explicit `opts`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::IncompatibleResponseCap`] if
    /// `opts.max_response_bytes < HAS_OBJECT_RESPONSE_BYTES`,
    /// [`PeerClientError::UnverifiableCid`] if `cid` is unverifiable under
    /// `self.policy`, or [`PeerClientError::Transport`] on transport or
    /// malformed-response failures.
    pub async fn has_object_with_options(
        &self,
        peer: &PeerId,
        cid: &Cid,
        opts: CallOptions,
    ) -> Result<HasObjectResponse, PeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(PeerClientError::Transport(TransportError::Cancelled));
        }
        if opts.max_response_bytes < HAS_OBJECT_RESPONSE_BYTES {
            return Err(PeerClientError::IncompatibleResponseCap {
                requested: opts.max_response_bytes,
                normative_limit: HAS_OBJECT_RESPONSE_BYTES,
            });
        }
        check_cid_verifiable(cid, self.policy)?;

        let request = HasObjectRequest::new(cid.clone());
        let request_bytes = encode_has_object_request_with_policy(&request, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;

        let effective_opts = opts
            .with_max_response_bytes(HAS_OBJECT_RESPONSE_BYTES)
            .with_idempotent(true);

        let raw = self
            .transport
            .request(peer, OP_HAS_OBJECT, request_bytes, effective_opts)
            .await
            .map_err(PeerClientError::Transport)?;

        decode_has_object_response_with_policy(&raw, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::MalformedResponse))
    }

    /// Query `peer` via `OP_LIST_ROOTS` for its canonically sorted list of
    /// tracked bare root [`Cid`]s (ADR 0008).
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::Transport`] on transport or
    /// malformed/non-canonical response failures.
    pub async fn list_roots(&self, peer: &PeerId) -> Result<Vec<Cid>, PeerClientError> {
        self.list_roots_with_options(peer, self.default_list_roots_call_options())
            .await
    }

    /// Query `peer` via `OP_LIST_ROOTS` with explicit `opts`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::IncompatibleResponseCap`] if
    /// `opts.max_response_bytes < MAX_LIST_ROOTS_RESPONSE_BYTES`, or
    /// [`PeerClientError::Transport`] on transport or malformed/non-canonical
    /// response failures.
    pub async fn list_roots_with_options(
        &self,
        peer: &PeerId,
        opts: CallOptions,
    ) -> Result<Vec<Cid>, PeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(PeerClientError::Transport(TransportError::Cancelled));
        }
        if opts.max_response_bytes < MAX_LIST_ROOTS_RESPONSE_BYTES {
            return Err(PeerClientError::IncompatibleResponseCap {
                requested: opts.max_response_bytes,
                normative_limit: MAX_LIST_ROOTS_RESPONSE_BYTES,
            });
        }

        let request_bytes = encode_list_roots_request_with_policy(self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;

        let effective_opts = opts
            .with_max_response_bytes(MAX_LIST_ROOTS_RESPONSE_BYTES)
            .with_idempotent(true);

        let raw = self
            .transport
            .request(peer, OP_LIST_ROOTS, request_bytes, effective_opts)
            .await
            .map_err(PeerClientError::Transport)?;

        let response = decode_list_roots_response_with_policy(&raw, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::MalformedResponse))?;
        Ok(response.into_roots())
    }

    /// Send an advisory `OP_ANNOUNCE_ROOT` bare-[`Cid`] notification to
    /// `peer`, returning whether `peer` accepted the hint into its bounded
    /// tracked-root table (ADR 0006, ADR 0008).
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::UnverifiableCid`] if `root_cid` is
    /// unverifiable under `self.policy`, or [`PeerClientError::Transport`] on
    /// transport or malformed-response failures.
    pub async fn announce_root(
        &self,
        peer: &PeerId,
        root_cid: &Cid,
    ) -> Result<bool, PeerClientError> {
        self.announce_root_with_options(peer, root_cid, self.default_announce_root_call_options())
            .await
    }

    /// Send an advisory `OP_ANNOUNCE_ROOT` bare-[`Cid`] notification to
    /// `peer` with explicit `opts`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::IncompatibleResponseCap`] if
    /// `opts.max_response_bytes < ANNOUNCE_ROOT_RESPONSE_BYTES`,
    /// [`PeerClientError::UnverifiableCid`] if `root_cid` is unverifiable, or
    /// [`PeerClientError::Transport`] on transport or malformed-response
    /// failures.
    pub async fn announce_root_with_options(
        &self,
        peer: &PeerId,
        root_cid: &Cid,
        opts: CallOptions,
    ) -> Result<bool, PeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(PeerClientError::Transport(TransportError::Cancelled));
        }
        if opts.max_response_bytes < ANNOUNCE_ROOT_RESPONSE_BYTES {
            return Err(PeerClientError::IncompatibleResponseCap {
                requested: opts.max_response_bytes,
                normative_limit: ANNOUNCE_ROOT_RESPONSE_BYTES,
            });
        }
        check_cid_verifiable(root_cid, self.policy)?;

        let request = AnnounceRootRequest::new(root_cid.clone());
        let request_bytes = encode_announce_root_request_with_policy(&request, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;

        let effective_opts = opts
            .with_max_response_bytes(ANNOUNCE_ROOT_RESPONSE_BYTES)
            .with_idempotent(true);

        let raw = self
            .transport
            .request(peer, OP_ANNOUNCE_ROOT, request_bytes, effective_opts)
            .await
            .map_err(PeerClientError::Transport)?;

        let response = decode_announce_root_response_with_policy(&raw, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::MalformedResponse))?;
        Ok(response.accepted())
    }
}

/// Inbound [`PeerHandler`] serving objects and control-plane operations
/// without permitting remote mutation or deletion of [`LocalStore`] (ADR 0006,
/// ADR 0008). Durable service requires [`crate::Host::with_public_object_share`]
/// or [`crate::Host::with_public_release_share`]; selecting a format is not consent.
///
/// Security invariants:
/// - Never mutates, deletes, pins, unpins, or flushes [`LocalStore`] on behalf
///   of remote peers (`OP_ANNOUNCE_ROOT` updates only a bounded in-memory hint
///   set when enabled on a [`crate::Host`], and is rejected on standalone
///   handlers or hosts with announcement intake disabled).
/// - Rejects unknown operations, all Stage 1/2 stream opens, oversized
///   requests, and malformed wire frames with [`TransportError::Rejected`].
/// - Maps [`LocalStoreError::UnavailableLocally`] (and local bit-rot
///   [`LocalStoreError::CorruptLocalData`], never serving corrupt bytes or
///   claiming corrupt copies are present) to [`TransportError::NotFound`] on
///   `OP_GET_OBJECT` and `absent` on `OP_HAS_OBJECT`.
/// - Maps local I/O, ownership, protection and recovery failures to
///   [`TransportError::Overloaded`] without exposing account state.
/// - Returns raw stored object bytes directly in `OP_GET_OBJECT` responses
///   without redundant outer framing.
/// - `OP_HAS_OBJECT` checks per-CID durability, not just presence. A flushed
///   object with an unfamiliar envelope is present but cannot establish
///   `complete_copy`. `OP_LIST_ROOTS` lists tracked CIDs in canonical order
///   (none on a standalone handler), not confirmed durable copies.
/// - [`crate::Host::new_for_collection`] requires an explicit share and a
///   live scoped session for every operation, even untyped presence probes.
///   Unscoped simulation and preview handlers never accept scoped traffic.
#[derive(Clone)]
pub struct HostPeerHandler<S = Arc<dyn LocalStore>> {
    pub(crate) store: Arc<S>,
    pub(crate) scope: Option<InboundScope>,
    pub(crate) bounds: ObjectBounds,
    pub(crate) shard_bounds: ShardBounds,
    pub(crate) policy: FormatPolicy,
    control: Option<Arc<HostControlState>>,
    pub(crate) shard_state: Option<Arc<ShardHostState>>,
    pub(crate) shard_control: Option<Arc<ShardControlState>>,
    pub(crate) storage_write_gate: Option<Arc<Semaphore>>,
}

impl<S> fmt::Debug for HostPeerHandler<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostPeerHandler")
            .field("bounds", &self.bounds)
            .field("shard_bounds", &self.shard_bounds)
            .field("policy", &self.policy)
            .field("has_control_state", &self.control.is_some())
            .field("has_shard_state", &self.shard_state.is_some())
            .field("has_shard_control", &self.shard_control.is_some())
            .finish_non_exhaustive()
    }
}

impl<S: LocalStore + 'static> HostPeerHandler<S> {
    /// Construct a read-only [`HostPeerHandler`] backed by `store` using
    /// [`ObjectBounds::DRAFT_DEFAULT`], [`ShardBounds::DRAFT_DEFAULT`], and
    /// [`FormatPolicy::AllowDraft`].
    #[must_use]
    pub fn new(store: S) -> Self {
        Self {
            store: Arc::new(store),
            scope: None,
            bounds: ObjectBounds::DRAFT_DEFAULT,
            shard_bounds: ShardBounds::DRAFT_DEFAULT,
            policy: FormatPolicy::AllowDraft,
            control: None,
            shard_state: None,
            shard_control: None,
            storage_write_gate: None,
        }
    }

    /// Override the normative [`ObjectBounds`] used when inspecting local
    /// envelopes for `OP_HAS_OBJECT` and shard structural completeness checks
    /// (also aligning `shard_bounds.max_raw_object_bytes`).
    #[must_use]
    pub const fn with_bounds(mut self, bounds: ObjectBounds) -> Self {
        self.bounds = bounds;
        self.shard_bounds.max_raw_object_bytes = bounds.max_raw_object_bytes;
        self
    }

    /// Override the normative [`ShardBounds`] enforced on inbound shard
    /// metadata and replica-advertisement checks.
    #[must_use]
    pub const fn with_shard_bounds(mut self, shard_bounds: ShardBounds) -> Self {
        self.shard_bounds = shard_bounds;
        self
    }

    /// Override the [`FormatPolicy`] enforced on inbound wire requests.
    #[must_use]
    pub const fn with_policy(mut self, policy: FormatPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub(crate) fn with_control_state(mut self, control: Arc<HostControlState>) -> Self {
        self.control = Some(control);
        self
    }

    pub(crate) fn with_shard_state(mut self, shard_state: Arc<ShardHostState>) -> Self {
        self.shard_state = Some(shard_state);
        self
    }

    pub(crate) fn with_shard_control(mut self, shard_control: Arc<ShardControlState>) -> Self {
        self.shard_control = Some(shard_control);
        self
    }

    pub(crate) fn with_storage_write_gate(mut self, gate: Arc<Semaphore>) -> Self {
        self.storage_write_gate = Some(gate);
        self
    }

    /// Return the configured normative [`ObjectBounds`].
    #[must_use]
    pub const fn bounds(&self) -> &ObjectBounds {
        &self.bounds
    }

    /// Return the configured normative [`ShardBounds`].
    #[must_use]
    pub const fn shard_bounds(&self) -> &ShardBounds {
        &self.shard_bounds
    }

    /// Return the active [`FormatPolicy`].
    #[must_use]
    pub const fn policy(&self) -> FormatPolicy {
        self.policy
    }

    /// Borrow the backing [`LocalStore`].
    #[must_use]
    pub fn store(&self) -> &S {
        self.store.as_ref()
    }
}

pub(crate) fn map_local_store_read_error(err: LocalStoreError) -> TransportError {
    match err {
        LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_) => {
            TransportError::NotFound
        }
        LocalStoreError::Io(_)
        | LocalStoreError::Busy
        | LocalStoreError::Protection(_)
        | LocalStoreError::OutcomeUnknown
        | LocalStoreError::CapacityExceeded { .. }
        | LocalStoreError::Pinned(_) => TransportError::Overloaded,
    }
}

impl<S: LocalStore + 'static> HostPeerHandler<S> {
    fn dispatch_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if ctx.is_cancelled() {
                return Err(TransportError::Cancelled);
            }

            if op == OP_GET_PUBLIC_RELEASE {
                let Some(InboundScope::Public {
                    release: Some(release),
                    ..
                }) = &self.scope
                else {
                    return Err(TransportError::Rejected);
                };
                return release.response(&payload);
            }
            if let Some(InboundScope::Collection(service)) = &self.scope
                && is_collection_control_operation(&op)
            {
                return service.handle_request(ctx, &op, &payload).await;
            }

            if op == OP_GET_OBJECT {
                let request = decode_get_object_request_with_policy(&payload, self.policy)
                    .map_err(|_| TransportError::Rejected)?;
                request
                    .cid()
                    .check_verifiable(self.policy)
                    .map_err(|_| TransportError::NotFound)?;

                let raw_bytes = self
                    .store
                    .get_object(request.cid())
                    .await
                    .map_err(map_local_store_read_error)?;

                if ctx.is_cancelled() {
                    return Err(TransportError::Cancelled);
                }

                if self.policy == FormatPolicy::DurableOnly {
                    verify_and_decode_envelope(
                        request.cid(),
                        &raw_bytes,
                        &ObjectBounds::PUBLIC_V1,
                        self.policy,
                    )
                    .map_err(|_| TransportError::NotFound)?;
                }
                return Ok(encode_get_object_response_from_arc(raw_bytes));
            }

            if op == OP_HAS_OBJECT {
                let request = decode_has_object_request_with_policy(&payload, self.policy)
                    .map_err(|_| TransportError::Rejected)?;

                let response = evaluate_has_object_durable(
                    self.store.as_ref(),
                    request.cid(),
                    &self.bounds,
                    self.policy,
                    ctx.cancel(),
                )
                .await
                .map_err(|err| match err {
                    CompletenessCheckError::Cancelled => TransportError::Cancelled,
                    CompletenessCheckError::LocalStore(local_err) => {
                        map_local_store_read_error(local_err)
                    }
                })?;

                if ctx.is_cancelled() {
                    return Err(TransportError::Cancelled);
                }

                return encode_has_object_response_with_policy(response, self.policy)
                    .map_err(|_| TransportError::Rejected);
            }

            if op == OP_LIST_ROOTS {
                let _request = decode_list_roots_request_with_policy(&payload, self.policy)
                    .map_err(|_| TransportError::Rejected)?;

                let roots = match &self.control {
                    Some(control) => control.advertised_roots_for_wire(),
                    None => Vec::new(),
                };
                let response = ListRootsResponse::from_canonical(roots)
                    .map_err(|_| TransportError::Rejected)?;

                if ctx.is_cancelled() {
                    return Err(TransportError::Cancelled);
                }

                return encode_list_roots_response_with_policy(&response, self.policy)
                    .map_err(|_| TransportError::Rejected);
            }

            if op == OP_ANNOUNCE_ROOT {
                let request = decode_announce_root_request_with_policy(&payload, self.policy)
                    .map_err(|_| TransportError::Rejected)?;

                let Some(control) = &self.control else {
                    return Err(TransportError::Rejected);
                };
                if !control.accepts_announced_roots() {
                    return Err(TransportError::Rejected);
                }

                let accepted = control.receive_remote_announcement(request.into_root_cid());

                if ctx.is_cancelled() {
                    return Err(TransportError::Cancelled);
                }

                return encode_announce_root_response_with_policy(
                    AnnounceRootResponse::new(accepted),
                    self.policy,
                )
                .map_err(|_| TransportError::Rejected);
            }

            if op == crate::recovery::OP_GET_RECOVERY_RECORD
                || op == crate::recovery::OP_GET_RECOVERY_FRAGMENT
            {
                return self.handle_recovery_request(ctx, &op, &payload).await;
            }

            if let Some(shard_result) = self.handle_shard_request(ctx, &op, payload).await {
                return shard_result;
            }

            Err(TransportError::Rejected)
        })
    }
}

impl<S: LocalStore + 'static> PeerHandler for HostPeerHandler<S> {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            self.handle_request_reply(ctx, op, payload)
                .await?
                .into_bytes()
        })
    }

    fn handle_request_reply<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<RequestReply, TransportError>> {
        if self.policy.allows_draft() && self.scope.is_none() && ctx.session().is_none() {
            return Box::pin(async move {
                self.dispatch_request(ctx, op, payload)
                    .await
                    .map(RequestReply::new)
            });
        }
        Box::pin(async move {
            if ctx.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            let scope = self.scope.as_ref().ok_or(TransportError::Rejected)?;
            let permit = scope.admit(ctx, &op, &payload, false, self.policy)?;
            permit
                .request(self.dispatch_request(ctx, op, payload))
                .await
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            if ctx.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            if !self.policy.allows_draft() {
                return Err(TransportError::Rejected);
            }
            if let Some(scope) = &self.scope {
                let permit = scope.admit(ctx, &op, &payload, true, self.policy)?;
                return permit
                    .stream(self.handle_shard_stream(ctx, &op, payload))
                    .await;
            }
            if ctx.session().is_some() {
                return Err(TransportError::Rejected);
            }
            self.handle_shard_stream(ctx, &op, payload).await
        })
    }
}
