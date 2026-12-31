//! Typed outbound [`PeerClient`] bare-`ShardId` wire methods,
//! [`ShardObjectStream`], and pull-based streaming [`PeerShardFetchSource`]
//! wiring ADR 0014 peer wire ops directly into [`crate::Host::admit_shard`]
//! (ADRs 0002, 0003, 0006, 0009, and 0014).

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex};

use collective_object::{
    Cid, FormatPolicy, ObjectError, ShardBoundKind, ShardDescriptor, ShardError,
    ShardFaultAttribution, ShardId, verify_and_decode_shard_descriptor,
};
use collective_runtime::{BoxFuture, DurationNs};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, PeerId, PeerTransport, StreamOptions, TransportError,
};

use crate::peer::{PeerClient, PeerClientError, validate_cid_verifiable};
use crate::shard::error::ShardFetchError;
use crate::shard::fetch::{
    FetchedShardObject, FetchedShardObjectBatch, FetchedShardRecord, ShardFetchRequest,
    ShardFetchSource,
};
use crate::shard::intake::{map_verifiability_to_shard_error, verify_page_cid_within_bounds};
use crate::shard_wire::codec::{
    ANNOUNCE_SHARD_RESPONSE_BYTES, AnnounceShardRequest, GetManifestPageRequest,
    GetShardDescriptorRequest, HAS_SHARD_RESPONSE_BYTES, HasShardRequest, HasShardResponse,
    MAX_LIST_SHARDS_RESPONSE_BYTES, OP_ANNOUNCE_SHARD, OP_GET_MANIFEST_PAGE,
    OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS, OP_HAS_SHARD, OP_LIST_SHARDS,
    decode_announce_shard_response_with_policy, decode_has_shard_response_with_policy,
    decode_list_shards_response_with_policy, encode_announce_shard_request_with_policy,
    encode_get_manifest_page_request_with_policy, encode_get_shard_descriptor_request_with_policy,
    encode_has_shard_request_with_policy, encode_list_shards_request_with_policy,
};
use crate::shard_wire::stream_codec::{
    GetShardObjectsRequest, decode_shard_object_stream_frame_bytes_with_policy,
    encode_get_shard_objects_request_with_policy, shard_object_stream_frame_max_bytes,
};

/// Verified `ShardDescriptor` paired with its exact CID-verified canonical raw
/// wire bytes returned by [`PeerClient::get_shard_descriptor`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedShardDescriptor {
    /// Verified bare [`ShardId`].
    pub shard_id: ShardId,
    /// Decoded canonical [`ShardDescriptor`].
    pub descriptor: ShardDescriptor,
    /// Exact raw canonical bytes whose digest equals `shard_id`.
    pub raw_bytes: Bytes,
}

/// Typed error returned by [`PeerClient::get_shard_descriptor`] and
/// [`PeerClient::get_manifest_page`], preserving ADR 0014's exact separation
/// between peer faults, local pre-flight rejections, policy gaps, and
/// post-CID publisher faults (never penalizing honest serving peers for
/// publisher faults).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardPeerClientError {
    /// Underlying transport error (below raw-byte CID verification).
    Transport(TransportError),
    /// Step 1 raw-byte CID verification failure (peer fault).
    IntegrityMismatch {
        /// Expected [`Cid`] (`ShardId` or manifest page CID).
        expected: Cid,
        /// Actual [`Cid`] computed over received raw bytes.
        actual: Cid,
    },
    /// Requested `ShardId` or page `Cid` uses an unsupported or
    /// policy-disallowed CID version or hash algorithm (`PolicyGap`; local
    /// pre-flight rejection before dialing).
    UnverifiableCid(ShardError),
    /// Caller supplied a `CallOptions::max_response_bytes` cap strictly below
    /// the normative `ShardBounds` record ceiling (rejected locally before
    /// dialing so transport caps never penalize honest peers; ADR 0009).
    IncompatibleResponseCap {
        /// Caller-supplied `CallOptions::max_response_bytes`.
        requested: usize,
        /// Normative ceiling required for this record type.
        normative_limit: usize,
    },
    /// Post-CID record validation failure (`Publisher` fault warranting
    /// `ShardId` quarantine, or `PolicyGap` such as an unsupported
    /// `descriptor_version`). Never penalizes the honest serving peer.
    ShardRecord(ShardError),
}

impl ShardPeerClientError {
    /// Return `true` if raw-byte CID verification failed (peer fault).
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

    /// Return `true` if rejected locally for a sub-normative byte cap.
    #[must_use]
    pub const fn is_incompatible_response_cap(&self) -> bool {
        matches!(self, Self::IncompatibleResponseCap { .. })
    }

    /// Return `true` iff this failure is a provable post-CID publisher fault
    /// warranting permanent quarantine of `ShardId` without penalizing the
    /// serving peer (ADR 0014).
    #[must_use]
    pub const fn should_quarantine_shard(&self) -> bool {
        match self {
            Self::ShardRecord(err) => err.is_publisher_fault(),
            Self::Transport(_)
            | Self::IntegrityMismatch { .. }
            | Self::UnverifiableCid(_)
            | Self::IncompatibleResponseCap { .. } => false,
        }
    }

    /// Return `true` iff this failure warrants penalizing the serving peer
    /// (`IntegrityMismatch` or `TransportError::MalformedResponse` only).
    #[must_use]
    pub const fn should_penalize_peer(&self) -> bool {
        match self {
            Self::IntegrityMismatch { .. } => true,
            Self::Transport(err) => err.should_penalize_peer(),
            Self::UnverifiableCid(_)
            | Self::IncompatibleResponseCap { .. }
            | Self::ShardRecord(_) => false,
        }
    }

    /// Return `true` if callers should fail over and try another peer.
    #[must_use]
    pub const fn should_try_another_peer(&self) -> bool {
        match self {
            Self::IntegrityMismatch { .. } => true,
            Self::Transport(err) => err.should_try_another_peer(),
            Self::UnverifiableCid(_)
            | Self::IncompatibleResponseCap { .. }
            | Self::ShardRecord(_) => false,
        }
    }

    /// Return `true` if retrying the same peer after bounded backoff is
    /// appropriate for an operation with `idempotent`.
    #[must_use]
    pub const fn should_retry_same_peer(&self, idempotent: bool) -> bool {
        match self {
            Self::Transport(err) => err.should_retry_same_peer(idempotent),
            Self::IntegrityMismatch { .. }
            | Self::UnverifiableCid(_)
            | Self::IncompatibleResponseCap { .. }
            | Self::ShardRecord(_) => false,
        }
    }

    /// Return ADR 0014 [`ShardFaultAttribution`] when this error carries a
    /// shard-layer fault classification (`None` for pure local/transport
    /// errors).
    #[must_use]
    pub const fn shard_fault_attribution(&self) -> Option<ShardFaultAttribution> {
        match self {
            Self::IntegrityMismatch { .. } | Self::Transport(TransportError::MalformedResponse) => {
                Some(ShardFaultAttribution::Peer)
            }
            Self::UnverifiableCid(err) | Self::ShardRecord(err) => Some(err.fault_attribution()),
            Self::Transport(_) | Self::IncompatibleResponseCap { .. } => None,
        }
    }
}

impl From<TransportError> for ShardPeerClientError {
    fn from(err: TransportError) -> Self {
        Self::Transport(err)
    }
}

impl fmt::Display for ShardPeerClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(err) => write!(f, "shard peer transport error: {err}"),
            Self::IntegrityMismatch { expected, actual } => write!(
                f,
                "shard integrity mismatch: peer returned bytes with CID {actual}, expected {expected}"
            ),
            Self::UnverifiableCid(err) => write!(f, "unverifiable shard CID: {err}"),
            Self::IncompatibleResponseCap {
                requested,
                normative_limit,
            } => write!(
                f,
                "incompatible shard response cap: caller cap ({requested}) is below normative limit ({normative_limit})"
            ),
            Self::ShardRecord(err) => write!(f, "post-CID shard record validation failed: {err}"),
        }
    }
}

impl std::error::Error for ShardPeerClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(err) => Some(err),
            Self::UnverifiableCid(err) | Self::ShardRecord(err) => Some(err),
            Self::IntegrityMismatch { .. } | Self::IncompatibleResponseCap { .. } => None,
        }
    }
}

/// Pull-based, backpressured, drop-cancellable typed stream of missing edition
/// objects returned by [`PeerClient::stream_shard_objects`] (ADR 0006,
/// ADR 0014).
///
/// Enforces:
/// - canonical [`crate::shard_wire::ShardObjectStreamFrame`] decoding within
///   normative `max_raw_object_bytes`,
/// - immediate rejection of any unsolicited object whose CID was not requested
///   (including any CID absent from `M(S)`) as
///   [`TransportError::MalformedResponse`],
/// - immediate rejection of any duplicate object CID already yielded on this
///   stream as [`TransportError::MalformedResponse`], and
/// - mandatory raw-byte CID digest verification
///   ([`PeerClientError::IntegrityMismatch`]) on [`Self::next_object`].
///
/// Dropping this stream synchronously cancels the underlying transport stream.
pub struct ShardObjectStream {
    inner: Option<BoxChunkStream>,
    requested_cids: BTreeSet<Cid>,
    received_cids: BTreeSet<Cid>,
    max_raw_object_bytes: usize,
    policy: FormatPolicy,
}

impl fmt::Debug for ShardObjectStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardObjectStream")
            .field("active", &self.inner.is_some())
            .field("requested_count", &self.requested_cids.len())
            .field("received_count", &self.received_cids.len())
            .field("max_raw_object_bytes", &self.max_raw_object_bytes)
            .finish()
    }
}

impl ShardObjectStream {
    fn new(
        stream: BoxChunkStream,
        requested_cids: BTreeSet<Cid>,
        max_raw_object_bytes: usize,
        policy: FormatPolicy,
    ) -> Self {
        Self {
            inner: Some(stream),
            requested_cids,
            received_cids: BTreeSet::new(),
            max_raw_object_bytes,
            policy,
        }
    }

    /// Return the number of requested CIDs still outstanding on this stream.
    #[must_use]
    pub fn remaining_count(&self) -> usize {
        self.requested_cids
            .len()
            .saturating_sub(self.received_cids.len())
    }

    /// Pull, frame-decode, unsolicited/duplicate-check, and raw-byte
    /// CID-verify the next edition object from this stream.
    ///
    /// Leaves manifest `raw_byte_length` and `ObjectEnvelope` checks to the
    /// shard admission layer so post-CID publisher faults never penalize an
    /// honest serving peer.
    ///
    /// # Errors
    ///
    /// - [`PeerClientError::Transport`] (`MalformedResponse` on bad framing,
    ///   oversized chunk, unsolicited CID outside requested `M(S)` subset, or
    ///   duplicate CID; plus transport timeout/cancel/disconnect errors).
    /// - [`PeerClientError::IntegrityMismatch`] if raw bytes fail CID hash
    ///   verification (peer fault).
    pub async fn next_object(&mut self) -> Result<Option<FetchedShardObject>, PeerClientError> {
        let Some(stream) = self.inner.as_mut() else {
            return Ok(None);
        };
        let chunk_res = match stream.next_chunk().await {
            Some(res) => res,
            None => {
                self.inner = None;
                return Ok(None);
            }
        };
        let chunk = match chunk_res {
            Ok(bytes) => bytes,
            Err(err) => {
                self.inner = None;
                return Err(PeerClientError::Transport(err));
            }
        };
        let frame = match decode_shard_object_stream_frame_bytes_with_policy(
            chunk,
            self.max_raw_object_bytes,
            self.policy,
        ) {
            Ok(frame) => frame,
            Err(_) => {
                self.inner = None;
                return Err(PeerClientError::Transport(
                    TransportError::MalformedResponse,
                ));
            }
        };
        let (cid, raw_bytes) = frame.into_parts();

        // Reject unsolicited CIDs absent from the requested M(S) subset and
        // duplicate CIDs already received on this stream as peer
        // MalformedResponse (ADR 0014).
        if !self.requested_cids.contains(&cid) || !self.received_cids.insert(cid.clone()) {
            self.inner = None;
            return Err(PeerClientError::Transport(
                TransportError::MalformedResponse,
            ));
        }

        if let Err(err) = cid.verify_raw_bytes(&raw_bytes) {
            self.inner = None;
            return match err {
                ObjectError::CidMismatch { expected, actual } => {
                    Err(PeerClientError::IntegrityMismatch { expected, actual })
                }
                other => Err(PeerClientError::UnverifiableCid(other)),
            };
        }

        Ok(Some(FetchedShardObject::new(cid, raw_bytes)))
    }
}

impl<T: PeerTransport> PeerClient<T> {
    /// Build default [`CallOptions`] for `OP_HAS_SHARD` control queries
    /// (`idempotent = true`, response cap [`HAS_SHARD_RESPONSE_BYTES`]).
    #[must_use]
    pub fn default_has_shard_call_options(&self) -> CallOptions {
        CallOptions::new(self.default_timeout, HAS_SHARD_RESPONSE_BYTES).with_idempotent(true)
    }

    /// Build default [`CallOptions`] for `OP_LIST_SHARDS` control queries
    /// (`idempotent = true`, response cap [`MAX_LIST_SHARDS_RESPONSE_BYTES`]).
    #[must_use]
    pub fn default_list_shards_call_options(&self) -> CallOptions {
        CallOptions::new(self.default_timeout, MAX_LIST_SHARDS_RESPONSE_BYTES).with_idempotent(true)
    }

    /// Build default [`CallOptions`] for `OP_ANNOUNCE_SHARD` control
    /// announcements (`idempotent = true`, response cap
    /// [`ANNOUNCE_SHARD_RESPONSE_BYTES`]).
    #[must_use]
    pub fn default_announce_shard_call_options(&self) -> CallOptions {
        CallOptions::new(self.default_timeout, ANNOUNCE_SHARD_RESPONSE_BYTES).with_idempotent(true)
    }

    /// Build default [`CallOptions`] for `OP_GET_SHARD_DESCRIPTOR` using this
    /// client's normative `shard_bounds.max_descriptor_bytes`.
    #[must_use]
    pub fn default_get_shard_descriptor_call_options(&self) -> CallOptions {
        CallOptions::new(self.default_timeout, self.shard_bounds.max_descriptor_bytes)
            .with_idempotent(true)
    }

    /// Build default [`CallOptions`] for `OP_GET_MANIFEST_PAGE` using this
    /// client's normative `shard_bounds.max_manifest_page_bytes`.
    #[must_use]
    pub fn default_get_manifest_page_call_options(&self) -> CallOptions {
        CallOptions::new(
            self.default_timeout,
            self.shard_bounds.max_manifest_page_bytes,
        )
        .with_idempotent(true)
    }

    /// Build default [`StreamOptions`] for `OP_GET_SHARD_OBJECTS` with
    /// normative `max_chunk_bytes = shard_object_stream_frame_max_bytes(max_raw_object_bytes)`.
    #[must_use]
    pub fn default_shard_objects_stream_options(&self) -> StreamOptions {
        let chunk_cap = shard_object_stream_frame_max_bytes(self.bounds.max_raw_object_bytes);
        StreamOptions::new(self.default_timeout, self.default_timeout, chunk_cap)
    }

    /// Query `peer` via `OP_HAS_SHARD` to check whether it holds a
    /// structurally complete, durably flushed replica of bare `shard_id`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::UnverifiableCid`] if `shard_id` is
    /// unverifiable under `self.policy`, or [`PeerClientError::Transport`] on
    /// transport or malformed-response failures.
    pub async fn has_shard(
        &self,
        peer: &PeerId,
        shard_id: &ShardId,
    ) -> Result<HasShardResponse, PeerClientError> {
        self.has_shard_with_options(peer, shard_id, self.default_has_shard_call_options())
            .await
    }

    /// Query `peer` via `OP_HAS_SHARD` with explicit `opts`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::IncompatibleResponseCap`] if
    /// `opts.max_response_bytes < HAS_SHARD_RESPONSE_BYTES`,
    /// [`PeerClientError::UnverifiableCid`] if `shard_id` is unverifiable, or
    /// [`PeerClientError::Transport`] on transport or malformed-response
    /// failures.
    pub async fn has_shard_with_options(
        &self,
        peer: &PeerId,
        shard_id: &ShardId,
        opts: CallOptions,
    ) -> Result<HasShardResponse, PeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(PeerClientError::Transport(TransportError::Cancelled));
        }
        if opts.max_response_bytes < HAS_SHARD_RESPONSE_BYTES {
            return Err(PeerClientError::IncompatibleResponseCap {
                requested: opts.max_response_bytes,
                normative_limit: HAS_SHARD_RESPONSE_BYTES,
            });
        }
        validate_cid_verifiable(shard_id.as_cid(), self.policy)
            .map_err(PeerClientError::UnverifiableCid)?;

        let request = HasShardRequest::new(shard_id.clone());
        let request_bytes = encode_has_shard_request_with_policy(&request, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;

        let effective_opts = opts
            .with_max_response_bytes(HAS_SHARD_RESPONSE_BYTES)
            .with_idempotent(true);

        let raw = self
            .transport
            .request(peer, OP_HAS_SHARD, request_bytes, effective_opts)
            .await
            .map_err(PeerClientError::Transport)?;

        decode_has_shard_response_with_policy(&raw, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::MalformedResponse))
    }

    /// Query `peer` via `OP_LIST_SHARDS` for its canonically sorted list of
    /// bare [`ShardId`]s advertised as structurally complete, durably flushed
    /// replicas (ADR 0014).
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::Transport`] on transport or
    /// malformed/non-canonical response failures.
    pub async fn list_shards(&self, peer: &PeerId) -> Result<Vec<ShardId>, PeerClientError> {
        self.list_shards_with_options(peer, self.default_list_shards_call_options())
            .await
    }

    /// Query `peer` via `OP_LIST_SHARDS` with explicit `opts`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::IncompatibleResponseCap`] if
    /// `opts.max_response_bytes < MAX_LIST_SHARDS_RESPONSE_BYTES`, or
    /// [`PeerClientError::Transport`] on transport or malformed/non-canonical
    /// response failures.
    pub async fn list_shards_with_options(
        &self,
        peer: &PeerId,
        opts: CallOptions,
    ) -> Result<Vec<ShardId>, PeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(PeerClientError::Transport(TransportError::Cancelled));
        }
        if opts.max_response_bytes < MAX_LIST_SHARDS_RESPONSE_BYTES {
            return Err(PeerClientError::IncompatibleResponseCap {
                requested: opts.max_response_bytes,
                normative_limit: MAX_LIST_SHARDS_RESPONSE_BYTES,
            });
        }

        let request_bytes = encode_list_shards_request_with_policy(self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;

        let effective_opts = opts
            .with_max_response_bytes(MAX_LIST_SHARDS_RESPONSE_BYTES)
            .with_idempotent(true);

        let raw = self
            .transport
            .request(peer, OP_LIST_SHARDS, request_bytes, effective_opts)
            .await
            .map_err(PeerClientError::Transport)?;

        let response = decode_list_shards_response_with_policy(&raw, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::MalformedResponse))?;
        Ok(response.into_shards())
    }

    /// Send an advisory `OP_ANNOUNCE_SHARD` bare-[`ShardId`] notification to
    /// `peer`, returning whether `peer` accepted the hint into its bounded
    /// in-memory tracked-shard table.
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::UnverifiableCid`] if `shard_id` is
    /// unverifiable, or [`PeerClientError::Transport`] on transport or
    /// malformed-response failures.
    pub async fn announce_shard(
        &self,
        peer: &PeerId,
        shard_id: &ShardId,
    ) -> Result<bool, PeerClientError> {
        self.announce_shard_with_options(peer, shard_id, self.default_announce_shard_call_options())
            .await
    }

    /// Send an advisory `OP_ANNOUNCE_SHARD` bare-[`ShardId`] notification to
    /// `peer` with explicit `opts`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError::IncompatibleResponseCap`] if
    /// `opts.max_response_bytes < ANNOUNCE_SHARD_RESPONSE_BYTES`,
    /// [`PeerClientError::UnverifiableCid`] if `shard_id` is unverifiable, or
    /// [`PeerClientError::Transport`] on transport or malformed-response
    /// failures.
    pub async fn announce_shard_with_options(
        &self,
        peer: &PeerId,
        shard_id: &ShardId,
        opts: CallOptions,
    ) -> Result<bool, PeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(PeerClientError::Transport(TransportError::Cancelled));
        }
        if opts.max_response_bytes < ANNOUNCE_SHARD_RESPONSE_BYTES {
            return Err(PeerClientError::IncompatibleResponseCap {
                requested: opts.max_response_bytes,
                normative_limit: ANNOUNCE_SHARD_RESPONSE_BYTES,
            });
        }
        validate_cid_verifiable(shard_id.as_cid(), self.policy)
            .map_err(PeerClientError::UnverifiableCid)?;

        let request = AnnounceShardRequest::new(shard_id.clone());
        let request_bytes = encode_announce_shard_request_with_policy(&request, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;

        let effective_opts = opts
            .with_max_response_bytes(ANNOUNCE_SHARD_RESPONSE_BYTES)
            .with_idempotent(true);

        let raw = self
            .transport
            .request(peer, OP_ANNOUNCE_SHARD, request_bytes, effective_opts)
            .await
            .map_err(PeerClientError::Transport)?;

        let response = decode_announce_shard_response_with_policy(&raw, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::MalformedResponse))?;
        Ok(response.accepted())
    }

    /// Fetch, raw-byte `ShardId`-verify, and canonically decode a
    /// [`ShardDescriptor`] from `peer` via `OP_GET_SHARD_DESCRIPTOR` using
    /// default [`CallOptions`].
    ///
    /// # Errors
    ///
    /// Returns [`ShardPeerClientError`] separating peer faults
    /// (`IntegrityMismatch`, `Transport(MalformedResponse)`) from post-CID
    /// publisher faults (`ShardRecord`) and `PolicyGap`.
    pub async fn get_shard_descriptor(
        &self,
        peer: &PeerId,
        shard_id: &ShardId,
    ) -> Result<VerifiedShardDescriptor, ShardPeerClientError> {
        self.get_shard_descriptor_with_options(
            peer,
            shard_id,
            self.default_get_shard_descriptor_call_options(),
        )
        .await
    }

    /// Fetch, raw-byte `ShardId`-verify, and canonically decode a
    /// [`ShardDescriptor`] from `peer` with explicit `opts`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardPeerClientError`] preserving exact ADR 0014 fault
    /// attribution.
    pub async fn get_shard_descriptor_with_options(
        &self,
        peer: &PeerId,
        shard_id: &ShardId,
        opts: CallOptions,
    ) -> Result<VerifiedShardDescriptor, ShardPeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(ShardPeerClientError::Transport(TransportError::Cancelled));
        }
        let normative_limit = self.shard_bounds.max_descriptor_bytes;
        if opts.max_response_bytes < normative_limit {
            return Err(ShardPeerClientError::IncompatibleResponseCap {
                requested: opts.max_response_bytes,
                normative_limit,
            });
        }
        // Pre-flight ShardId format/policy check before dialing.
        if let Err(err) = map_verifiability_to_shard_error(shard_id.as_cid(), self.policy) {
            return Err(ShardPeerClientError::UnverifiableCid(err));
        }
        // Also enforce draft-shard-v0 ShardId parameters pre-flight.
        if let Err(err) =
            shard_id.verify_raw_bytes_within_bounds(&[], &self.shard_bounds, self.policy)
            && err.is_policy_gap()
        {
            return Err(ShardPeerClientError::UnverifiableCid(err));
        }

        let request = GetShardDescriptorRequest::new(shard_id.clone());
        let request_bytes = encode_get_shard_descriptor_request_with_policy(&request, self.policy)
            .map_err(|_| ShardPeerClientError::Transport(TransportError::Rejected))?;

        let effective_opts = opts
            .with_max_response_bytes(normative_limit)
            .with_idempotent(true);

        let raw_bytes = self
            .transport
            .request(peer, OP_GET_SHARD_DESCRIPTOR, request_bytes, effective_opts)
            .await
            .map_err(ShardPeerClientError::Transport)?;

        if raw_bytes.len() > normative_limit {
            return Err(ShardPeerClientError::Transport(
                TransportError::MalformedResponse,
            ));
        }

        match verify_and_decode_shard_descriptor(
            shard_id,
            &raw_bytes,
            &self.shard_bounds,
            self.policy,
        ) {
            Ok(descriptor) => Ok(VerifiedShardDescriptor {
                shard_id: shard_id.clone(),
                descriptor,
                raw_bytes,
            }),
            Err(ShardError::IntegrityMismatch { expected, actual }) => {
                Err(ShardPeerClientError::IntegrityMismatch { expected, actual })
            }
            Err(ShardError::RawRecordTooLarge { .. }) => Err(ShardPeerClientError::Transport(
                TransportError::MalformedResponse,
            )),
            Err(
                err @ (ShardError::UnsupportedCidVersion { .. }
                | ShardError::UnsupportedHashAlgorithm { .. }),
            ) => Err(ShardPeerClientError::UnverifiableCid(err)),
            Err(err) => Err(ShardPeerClientError::ShardRecord(err)),
        }
    }

    /// Fetch and raw-byte CID-verify a canonical `ManifestPage` from `peer`
    /// via `OP_GET_MANIFEST_PAGE` using default [`CallOptions`].
    ///
    /// Leaves tree-level page layout and `DescriptorVersionMismatch` auditing
    /// to [`collective_object::verify_manifest`] so post-CID manifest faults
    /// stay accurately attributed to the publisher.
    ///
    /// # Errors
    ///
    /// Returns [`ShardPeerClientError`] separating peer faults
    /// (`IntegrityMismatch`, `Transport(MalformedResponse)`) from pre-flight
    /// rejections and `PolicyGap`.
    pub async fn get_manifest_page(
        &self,
        peer: &PeerId,
        page_cid: &Cid,
    ) -> Result<Bytes, ShardPeerClientError> {
        self.get_manifest_page_with_options(
            peer,
            page_cid,
            self.default_get_manifest_page_call_options(),
        )
        .await
    }

    /// Fetch and raw-byte CID-verify a canonical `ManifestPage` from `peer`
    /// with explicit `opts`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardPeerClientError`] preserving exact ADR 0014 fault
    /// attribution.
    pub async fn get_manifest_page_with_options(
        &self,
        peer: &PeerId,
        page_cid: &Cid,
        opts: CallOptions,
    ) -> Result<Bytes, ShardPeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(ShardPeerClientError::Transport(TransportError::Cancelled));
        }
        let normative_limit = self.shard_bounds.max_manifest_page_bytes;
        if opts.max_response_bytes < normative_limit {
            return Err(ShardPeerClientError::IncompatibleResponseCap {
                requested: opts.max_response_bytes,
                normative_limit,
            });
        }
        if let Err(err) = map_verifiability_to_shard_error(page_cid, self.policy) {
            return Err(ShardPeerClientError::UnverifiableCid(err));
        }

        let request = GetManifestPageRequest::new(page_cid.clone());
        let request_bytes = encode_get_manifest_page_request_with_policy(&request, self.policy)
            .map_err(|_| ShardPeerClientError::Transport(TransportError::Rejected))?;

        let effective_opts = opts
            .with_max_response_bytes(normative_limit)
            .with_idempotent(true);

        let raw_bytes = self
            .transport
            .request(peer, OP_GET_MANIFEST_PAGE, request_bytes, effective_opts)
            .await
            .map_err(ShardPeerClientError::Transport)?;

        if raw_bytes.len() > normative_limit {
            return Err(ShardPeerClientError::Transport(
                TransportError::MalformedResponse,
            ));
        }

        match verify_page_cid_within_bounds(page_cid, &raw_bytes, &self.shard_bounds, self.policy) {
            Ok(()) => Ok(raw_bytes),
            Err(ShardError::IntegrityMismatch { expected, actual }) => {
                Err(ShardPeerClientError::IntegrityMismatch { expected, actual })
            }
            Err(ShardError::RawRecordTooLarge {
                kind: ShardBoundKind::ManifestPageBytes,
                ..
            }) => Err(ShardPeerClientError::Transport(
                TransportError::MalformedResponse,
            )),
            Err(
                err @ (ShardError::UnsupportedCidVersion { .. }
                | ShardError::UnsupportedHashAlgorithm { .. }),
            ) => Err(ShardPeerClientError::UnverifiableCid(err)),
            Err(err) => Err(ShardPeerClientError::ShardRecord(err)),
        }
    }

    /// Open a pull-based chunked [`ShardObjectStream`] from `peer` via
    /// `OP_GET_SHARD_OBJECTS` requesting only `missing_cids` (a non-empty
    /// subset of `M(S)`) using default [`StreamOptions`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError`] on pre-flight validation failure
    /// (`UnverifiableCid`, `IncompatibleResponseCap`, `Transport(Rejected)`)
    /// or transport open failure.
    pub async fn stream_shard_objects(
        &self,
        peer: &PeerId,
        shard_id: &ShardId,
        missing_cids: Vec<Cid>,
    ) -> Result<ShardObjectStream, PeerClientError> {
        self.stream_shard_objects_with_options(
            peer,
            shard_id,
            missing_cids,
            self.default_shard_objects_stream_options(),
        )
        .await
    }

    /// Open a pull-based chunked [`ShardObjectStream`] from `peer` via
    /// `OP_GET_SHARD_OBJECTS` with explicit `opts`.
    ///
    /// Rejects sub-normative `opts.max_chunk_bytes` locally before dialing so
    /// transport caps never penalize honest peers serving spec-valid objects
    /// (ADR 0009, ADR 0014).
    ///
    /// # Errors
    ///
    /// Returns [`PeerClientError`] on pre-flight validation or stream-open
    /// failure.
    pub async fn stream_shard_objects_with_options(
        &self,
        peer: &PeerId,
        shard_id: &ShardId,
        missing_cids: Vec<Cid>,
        opts: StreamOptions,
    ) -> Result<ShardObjectStream, PeerClientError> {
        if opts.cancel.is_cancelled() {
            return Err(PeerClientError::Transport(TransportError::Cancelled));
        }
        let normative_chunk_cap =
            shard_object_stream_frame_max_bytes(self.bounds.max_raw_object_bytes);
        if opts.max_chunk_bytes < normative_chunk_cap {
            return Err(PeerClientError::IncompatibleResponseCap {
                requested: opts.max_chunk_bytes,
                normative_limit: normative_chunk_cap,
            });
        }

        validate_cid_verifiable(shard_id.as_cid(), self.policy)
            .map_err(PeerClientError::UnverifiableCid)?;

        let request = GetShardObjectsRequest::canonicalize(shard_id.clone(), missing_cids)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;
        for cid in request.cids() {
            validate_cid_verifiable(cid, self.policy).map_err(PeerClientError::UnverifiableCid)?;
        }

        let request_bytes = encode_get_shard_objects_request_with_policy(&request, self.policy)
            .map_err(|_| PeerClientError::Transport(TransportError::Rejected))?;

        let max_total_for_request =
            (request.cids().len() as u64).saturating_mul(normative_chunk_cap as u64);
        let effective_total = match opts.max_total_bytes {
            Some(user_total) if user_total < max_total_for_request => {
                return Err(PeerClientError::IncompatibleResponseCap {
                    requested: usize::try_from(user_total).unwrap_or(usize::MAX),
                    normative_limit: usize::try_from(max_total_for_request).unwrap_or(usize::MAX),
                });
            }
            Some(user_total) => Some(user_total.min(max_total_for_request)),
            None => Some(max_total_for_request),
        };

        let effective_opts = opts
            .with_max_chunk_bytes(normative_chunk_cap)
            .with_max_total_bytes(effective_total);

        let requested_set: BTreeSet<Cid> = request.cids().iter().cloned().collect();
        let raw_stream = self
            .transport
            .open_stream(peer, OP_GET_SHARD_OBJECTS, request_bytes, effective_opts)
            .await
            .map_err(PeerClientError::Transport)?;

        Ok(ShardObjectStream::new(
            raw_stream,
            requested_set,
            self.bounds.max_raw_object_bytes,
            self.policy,
        ))
    }
}

// ---------------------------------------------------------------------------
// Pull-based streaming PeerShardFetchSource for Host::admit_shard (ADR 0014)
// ---------------------------------------------------------------------------

struct ActiveObjectStream {
    shard_id: ShardId,
    peer: PeerId,
    stream: BoxChunkStream,
    remaining_expected: BTreeSet<Cid>,
}

/// Live bare-`ShardId` peer wire [`ShardFetchSource`] pulling descriptors via
/// [`OP_GET_SHARD_DESCRIPTOR`], manifest pages via [`OP_GET_MANIFEST_PAGE`],
/// and missing/corrupt edition objects over pull-based chunked
/// [`OP_GET_SHARD_OBJECTS`] streams (ADR 0006, ADR 0014).
///
/// Reuses one open [`OP_GET_SHARD_OBJECTS`] stream across consecutive
/// [`ShardFetchSource::fetch_objects`] pulls for one peer (one object in memory
/// at a time for pull-based backpressure), and synchronously drops/cancels the
/// stream whenever the serving peer is excluded/penalized, returns a malformed
/// frame, or emits an unsolicited/duplicate CID — enabling seamless resumable
/// failover to the next peer for only the remaining missing CIDs.
pub struct PeerShardFetchSource {
    transport: Arc<dyn PeerTransport>,
    preferred_peers: Vec<PeerId>,
    fallback_peers: Vec<PeerId>,
    request_timeout: DurationNs,
    stream_idle_timeout: DurationNs,
    policy: FormatPolicy,
    active_stream: Mutex<Option<ActiveObjectStream>>,
}

impl fmt::Debug for PeerShardFetchSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerShardFetchSource")
            .field("preferred_peers", &self.preferred_peers.len())
            .field("fallback_peers", &self.fallback_peers.len())
            .field("request_timeout", &self.request_timeout)
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl PeerShardFetchSource {
    /// Construct a [`PeerShardFetchSource`] over `transport` trying
    /// `preferred_peers` first (for example, peers confirmed via
    /// `OP_HAS_SHARD` / `OP_LIST_SHARDS`) before falling back to
    /// `fallback_peers`.
    #[must_use]
    pub fn new(
        transport: Arc<dyn PeerTransport>,
        preferred_peers: Vec<PeerId>,
        fallback_peers: Vec<PeerId>,
        request_timeout: DurationNs,
        policy: FormatPolicy,
    ) -> Self {
        let mut seen = BTreeSet::new();
        let mut dedup_preferred = Vec::with_capacity(preferred_peers.len());
        for peer in preferred_peers {
            if seen.insert(peer.clone()) {
                dedup_preferred.push(peer);
            }
        }
        let mut dedup_fallback = Vec::with_capacity(fallback_peers.len());
        for peer in fallback_peers {
            if seen.insert(peer.clone()) {
                dedup_fallback.push(peer);
            }
        }
        Self {
            transport,
            preferred_peers: dedup_preferred,
            fallback_peers: dedup_fallback,
            request_timeout,
            stream_idle_timeout: request_timeout,
            policy,
            active_stream: Mutex::new(None),
        }
    }

    /// Override the per-chunk idle timeout enforced on [`OP_GET_SHARD_OBJECTS`]
    /// streams.
    #[must_use]
    pub const fn with_stream_idle_timeout(mut self, timeout: DurationNs) -> Self {
        self.stream_idle_timeout = timeout;
        self
    }

    fn select_peer(&self, excluded: &BTreeSet<PeerId>, attempt: u32) -> Option<PeerId> {
        let eligible_preferred: Vec<&PeerId> = self
            .preferred_peers
            .iter()
            .filter(|p| !excluded.contains(*p))
            .collect();
        if !eligible_preferred.is_empty() {
            let idx = (attempt as usize) % eligible_preferred.len();
            return Some(eligible_preferred[idx].clone());
        }
        let eligible_fallback: Vec<&PeerId> = self
            .fallback_peers
            .iter()
            .filter(|p| !excluded.contains(*p))
            .collect();
        if !eligible_fallback.is_empty() {
            let idx = (attempt as usize) % eligible_fallback.len();
            return Some(eligible_fallback[idx].clone());
        }
        None
    }

    fn take_reusable_stream(
        &self,
        shard_id: &ShardId,
        cids: &[Cid],
        excluded: &BTreeSet<PeerId>,
    ) -> Option<ActiveObjectStream> {
        let current = self
            .active_stream
            .lock()
            .expect("peer shard fetch active_stream lock poisoned")
            .take()?;
        let still_valid = &current.shard_id == shard_id
            && !excluded.contains(&current.peer)
            && !current.remaining_expected.is_empty()
            && cids
                .iter()
                .any(|cid| current.remaining_expected.contains(cid));
        if still_valid {
            Some(current)
        } else {
            // Drop synchronously cancels the stale or penalized peer's stream.
            drop(current);
            None
        }
    }

    fn restore_stream(&self, active: ActiveObjectStream) {
        if active.remaining_expected.is_empty() {
            return;
        }
        *self
            .active_stream
            .lock()
            .expect("peer shard fetch active_stream lock poisoned") = Some(active);
    }
}

impl ShardFetchSource for PeerShardFetchSource {
    fn fetch_descriptor<'a>(
        &'a self,
        shard_id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            let Some(peer) = self.select_peer(&request.excluded_peers, request.attempt) else {
                return Err(ShardFetchError::transport(TransportError::Unreachable));
            };
            let payload = encode_get_shard_descriptor_request_with_policy(
                &GetShardDescriptorRequest::new(shard_id.clone()),
                self.policy,
            )
            .map_err(|_| ShardFetchError::from_peer(peer.clone(), TransportError::Rejected))?;

            let call_opts = CallOptions::new(self.request_timeout, request.max_item_bytes)
                .with_idempotent(true)
                .with_cancel(request.cancel);

            match self
                .transport
                .request(&peer, OP_GET_SHARD_DESCRIPTOR, payload, call_opts)
                .await
            {
                Ok(raw_bytes) => Ok(FetchedShardRecord::new(Some(peer), raw_bytes)),
                Err(err) => Err(ShardFetchError::from_peer(peer, err)),
            }
        })
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        page_cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            let Some(peer) = self.select_peer(&request.excluded_peers, request.attempt) else {
                return Err(ShardFetchError::transport(TransportError::Unreachable));
            };
            let payload = encode_get_manifest_page_request_with_policy(
                &GetManifestPageRequest::new(page_cid.clone()),
                self.policy,
            )
            .map_err(|_| ShardFetchError::from_peer(peer.clone(), TransportError::Rejected))?;

            let call_opts = CallOptions::new(self.request_timeout, request.max_item_bytes)
                .with_idempotent(true)
                .with_cancel(request.cancel);

            match self
                .transport
                .request(&peer, OP_GET_MANIFEST_PAGE, payload, call_opts)
                .await
            {
                Ok(raw_bytes) => Ok(FetchedShardRecord::new(Some(peer), raw_bytes)),
                Err(err) => Err(ShardFetchError::from_peer(peer, err)),
            }
        })
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            if cids.is_empty() {
                return Ok(FetchedShardObjectBatch::batch(None, Vec::new()));
            }

            let mut active = if let Some(reused) =
                self.take_reusable_stream(&request.shard_id, cids, &request.excluded_peers)
            {
                reused
            } else {
                let Some(peer) = self.select_peer(&request.excluded_peers, request.attempt) else {
                    return Err(ShardFetchError::transport(TransportError::Unreachable));
                };
                let wire_req = GetShardObjectsRequest::pack_prefix(
                    request.shard_id.clone(),
                    cids.iter().cloned(),
                )
                .map_err(|_| ShardFetchError::from_peer(peer.clone(), TransportError::Rejected))?;
                let req_bytes =
                    encode_get_shard_objects_request_with_policy(&wire_req, self.policy).map_err(
                        |_| ShardFetchError::from_peer(peer.clone(), TransportError::Rejected),
                    )?;

                let chunk_cap = shard_object_stream_frame_max_bytes(request.max_item_bytes);
                let total_cap = (wire_req.cids().len() as u64).saturating_mul(chunk_cap as u64);
                let stream_opts =
                    StreamOptions::new(self.request_timeout, self.stream_idle_timeout, chunk_cap)
                        .with_max_total_bytes(Some(total_cap))
                        .with_cancel(request.cancel);

                let stream = self
                    .transport
                    .open_stream(&peer, OP_GET_SHARD_OBJECTS, req_bytes, stream_opts)
                    .await
                    .map_err(|err| ShardFetchError::from_peer(peer.clone(), err))?;

                ActiveObjectStream {
                    shard_id: request.shard_id.clone(),
                    peer,
                    stream,
                    remaining_expected: wire_req.cids().iter().cloned().collect(),
                }
            };

            match active.stream.next_chunk().await {
                Some(Ok(chunk)) => {
                    let frame = decode_shard_object_stream_frame_bytes_with_policy(
                        chunk,
                        request.max_item_bytes,
                        self.policy,
                    )
                    .map_err(|_| {
                        ShardFetchError::from_peer(
                            active.peer.clone(),
                            TransportError::MalformedResponse,
                        )
                    })?;
                    let (cid, raw_bytes) = frame.into_parts();
                    let peer = active.peer.clone();

                    // Only keep the stream open if the delivered CID matched
                    // an outstanding requested CID; on any unsolicited or
                    // duplicate CID, drop the stream immediately so the bad
                    // peer is cancelled and Host::admit_shard records the
                    // exact unsolicited/duplicate MalformedResponse penalty.
                    if active.remaining_expected.remove(&cid) {
                        self.restore_stream(active);
                    }
                    Ok(FetchedShardObjectBatch::single(Some(peer), cid, raw_bytes))
                }
                Some(Err(err)) => Err(ShardFetchError::from_peer(active.peer, err)),
                None => {
                    // Peer closed stream before delivering all requested CIDs;
                    // treat as NotFound so Host::admit_shard fails over to
                    // another peer for the remaining missing CIDs.
                    Err(ShardFetchError::from_peer(
                        active.peer,
                        TransportError::NotFound,
                    ))
                }
            }
        })
    }
}
