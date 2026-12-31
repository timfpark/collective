//! Canonical draft (`0x80..=0xFE`) bare-`ShardId` peer wire request, response,
//! and chunked-stream frame codecs (ADRs 0004, 0006, 0008, 0009, 0010, and
//! 0014).
//!
//! Every peer message uses an explicit, definite-length canonical byte
//! encoding with zero derived serialization traits. Raw `ShardDescriptor` and
//! `ManifestPage` responses pass exact raw stored bytes without redundant outer
//! framing (matching `OP_GET_OBJECT`), and `OP_GET_SHARD_OBJECTS` streams
//! length-delimited canonical `(object_cid, raw_object_bytes)` frames over
//! pull-based [`collective_transport::BoxChunkStream`].

use std::sync::Arc;

use collective_object::{
    CID_HEADER_LEN, Cid, FormatPolicy, MAX_DIGEST_LEN, MAX_UVARINT_LEN, MIN_CID_WIRE_LEN,
    ObjectError, ShardId, canonicalize_links, decode_uvarint, encode_uvarint, uvarint_encoded_len,
};
use collective_transport::{Bytes, OperationId};

use crate::wire::{
    PEER_WIRE_VERSION_DRAFT_V1, PeerWireError, check_wire_version_for_encode,
    decode_single_cid_frame, encode_single_cid_frame, split_and_validate_wire_version,
};

/// Canonical [`OperationId`] for read-only durable complete shard-replica
/// presence checks (`HasShard(ShardId)`).
///
/// Control-plane discovery/inventory operation (included in ADR 0008
/// `control_traffic_fraction`).
pub const OP_HAS_SHARD: OperationId = OperationId::from_static("v1.shard.has");

/// Canonical [`OperationId`] for read-only advertisement listing of durably
/// retained, structurally complete bare [`ShardId`]s (`ListShards()`).
///
/// Control-plane discovery/inventory operation (included in ADR 0008
/// `control_traffic_fraction`).
pub const OP_LIST_SHARDS: OperationId = OperationId::from_static("v1.shards.list");

/// Canonical [`OperationId`] for advisory bare-[`ShardId`] shard replication
/// announcements (`AnnounceShard(ShardId)`).
///
/// Control-plane discovery/inventory operation (included in ADR 0008
/// `control_traffic_fraction`). Receiving an announcement never mutates or
/// deletes `LocalStore` directly (ADR 0006).
pub const OP_ANNOUNCE_SHARD: OperationId = OperationId::from_static("v1.shards.announce");

/// Canonical [`OperationId`] for fetching raw canonical `ShardDescriptor`
/// bytes by bare [`ShardId`] (`GetShardDescriptor(ShardId)`).
///
/// Control-plane inventory metadata operation (included in ADR 0008
/// `control_traffic_fraction`).
pub const OP_GET_SHARD_DESCRIPTOR: OperationId =
    OperationId::from_static("v1.shard.descriptor.get");

/// Canonical [`OperationId`] for fetching raw canonical `ManifestPage` bytes
/// by bare page [`Cid`] (`GetManifestPage(Cid)`).
///
/// Control-plane inventory metadata operation (included in ADR 0008
/// `control_traffic_fraction`).
pub const OP_GET_MANIFEST_PAGE: OperationId =
    OperationId::from_static("v1.shard.manifest_page.get");

/// Canonical [`OperationId`] for pull-based chunked streaming of requested
/// missing/corrupt bare edition objects belonging to a shard
/// (`GetShardObjects(ShardId, [Cid])`).
///
/// Data-plane bulk shard object transfer operation (excluded from ADR 0008
/// `control_traffic_fraction`).
pub const OP_GET_SHARD_OBJECTS: OperationId = OperationId::from_static("v1.shard.objects.get");

/// Return `true` if `op` is a shard control-plane (discovery/inventory)
/// operation counted in ADR 0008 `control_traffic_fraction`.
#[must_use]
pub fn is_shard_control_operation(op: &OperationId) -> bool {
    op == &OP_HAS_SHARD
        || op == &OP_LIST_SHARDS
        || op == &OP_ANNOUNCE_SHARD
        || op == &OP_GET_SHARD_DESCRIPTOR
        || op == &OP_GET_MANIFEST_PAGE
}

/// Return `true` if `op` is a shard data-plane bulk object transfer operation
/// excluded from ADR 0008 `control_traffic_fraction`.
#[must_use]
pub fn is_shard_payload_operation(op: &OperationId) -> bool {
    op == &OP_GET_SHARD_OBJECTS
}

/// Minimum canonical wire byte length of a [`GetShardDescriptorRequest`] (5 bytes).
pub const MIN_GET_SHARD_DESCRIPTOR_REQUEST_BYTES: usize = 1 + MIN_CID_WIRE_LEN;

/// Maximum canonical wire byte length of a [`GetShardDescriptorRequest`] (259 bytes).
pub const MAX_GET_SHARD_DESCRIPTOR_REQUEST_BYTES: usize = 1 + CID_HEADER_LEN + MAX_DIGEST_LEN;

/// Minimum canonical wire byte length of a [`GetManifestPageRequest`] (5 bytes).
pub const MIN_GET_MANIFEST_PAGE_REQUEST_BYTES: usize = 1 + MIN_CID_WIRE_LEN;

/// Maximum canonical wire byte length of a [`GetManifestPageRequest`] (259 bytes).
pub const MAX_GET_MANIFEST_PAGE_REQUEST_BYTES: usize = 1 + CID_HEADER_LEN + MAX_DIGEST_LEN;

/// Minimum canonical wire byte length of a [`HasShardRequest`] (5 bytes).
pub const MIN_HAS_SHARD_REQUEST_BYTES: usize = 1 + MIN_CID_WIRE_LEN;

/// Maximum canonical wire byte length of a [`HasShardRequest`] (259 bytes).
pub const MAX_HAS_SHARD_REQUEST_BYTES: usize = 1 + CID_HEADER_LEN + MAX_DIGEST_LEN;

/// Exact canonical wire byte length of a [`HasShardResponse`] (2 bytes:
/// 1-byte wire version + 1-byte durable-complete-replica flag).
pub const HAS_SHARD_RESPONSE_BYTES: usize = 2;

/// Exact canonical wire byte length of a [`ListShardsRequest`] (1 byte:
/// 1-byte wire version).
pub const LIST_SHARDS_REQUEST_BYTES: usize = 1;

/// Maximum number of bare [`ShardId`]s carried in a single
/// [`ListShardsResponse`].
pub const MAX_LIST_SHARDS_ENTRIES: usize = 256;

/// Minimum canonical wire byte length of a [`ListShardsResponse`] (2 bytes:
/// 1-byte wire version + 1-byte uvarint count `0`).
pub const MIN_LIST_SHARDS_RESPONSE_BYTES: usize = 2;

/// Maximum canonical wire byte length of a [`ListShardsResponse`]:
/// 1-byte wire version + [`MAX_UVARINT_LEN`] +
/// `MAX_LIST_SHARDS_ENTRIES * (CID_HEADER_LEN + MAX_DIGEST_LEN)`.
pub const MAX_LIST_SHARDS_RESPONSE_BYTES: usize =
    1 + MAX_UVARINT_LEN + MAX_LIST_SHARDS_ENTRIES * (CID_HEADER_LEN + MAX_DIGEST_LEN);

/// Minimum canonical wire byte length of an [`AnnounceShardRequest`] (5 bytes).
pub const MIN_ANNOUNCE_SHARD_REQUEST_BYTES: usize = 1 + MIN_CID_WIRE_LEN;

/// Maximum canonical wire byte length of an [`AnnounceShardRequest`] (259 bytes).
pub const MAX_ANNOUNCE_SHARD_REQUEST_BYTES: usize = 1 + CID_HEADER_LEN + MAX_DIGEST_LEN;

/// Exact canonical wire byte length of an [`AnnounceShardResponse`] (2 bytes:
/// 1-byte wire version + 1-byte accepted boolean).
pub const ANNOUNCE_SHARD_RESPONSE_BYTES: usize = 2;

const HAS_SHARD_STATUS_ABSENT: u8 = 0x00;
const HAS_SHARD_STATUS_COMPLETE_REPLICA: u8 = 0x01;

const ANNOUNCE_SHARD_REJECTED: u8 = 0x00;
const ANNOUNCE_SHARD_ACCEPTED: u8 = 0x01;

// ---------------------------------------------------------------------------
// GetShardDescriptor
// ---------------------------------------------------------------------------

/// Canonical draft `GetShardDescriptor(ShardId)` peer wire request (ADR 0014).
///
/// Wire layout (`5..=259` bytes):
/// ```text
/// get_shard_descriptor_request := wire_version (u8 = 0x81) || shard_id (cid_bytes)
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GetShardDescriptorRequest {
    shard_id: ShardId,
}

impl GetShardDescriptorRequest {
    /// Construct a `GetShardDescriptor` request targeting bare `shard_id`.
    #[must_use]
    pub const fn new(shard_id: ShardId) -> Self {
        Self { shard_id }
    }

    /// Borrow the requested bare [`ShardId`].
    #[must_use]
    pub const fn shard_id(&self) -> &ShardId {
        &self.shard_id
    }

    /// Consume this request and return the bare [`ShardId`].
    #[must_use]
    pub fn into_shard_id(self) -> ShardId {
        self.shard_id
    }

    /// Encode this request into canonical draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_get_shard_descriptor_request(self)
    }

    /// Decode and validate a [`GetShardDescriptorRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_get_shard_descriptor_request(bytes)
    }

    /// Decode and validate a [`GetShardDescriptorRequest`] under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_get_shard_descriptor_request_with_policy(bytes, policy)
    }
}

/// Encode a [`GetShardDescriptorRequest`] into canonical draft wire bytes.
#[must_use]
pub fn encode_get_shard_descriptor_request(request: &GetShardDescriptorRequest) -> Bytes {
    encode_single_cid_frame(request.shard_id.as_cid())
}

/// Encode a [`GetShardDescriptorRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_get_shard_descriptor_request_with_policy(
    request: &GetShardDescriptorRequest,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_get_shard_descriptor_request(request))
}

/// Decode and validate a [`GetShardDescriptorRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_get_shard_descriptor_request(
    bytes: &[u8],
) -> Result<GetShardDescriptorRequest, PeerWireError> {
    decode_get_shard_descriptor_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`GetShardDescriptorRequest`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_get_shard_descriptor_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<GetShardDescriptorRequest, PeerWireError> {
    let cid = decode_single_cid_frame(
        bytes,
        MAX_GET_SHARD_DESCRIPTOR_REQUEST_BYTES,
        "GetShardDescriptor request payload is empty",
        "invalid ShardId encoding in GetShardDescriptor request",
        policy,
    )?;
    Ok(GetShardDescriptorRequest::new(ShardId::from_cid(cid)))
}

/// Pass raw canonical `ShardDescriptor` bytes through directly as a
/// `GetShardDescriptor` wire response with zero outer framing (ADR 0006,
/// ADR 0014).
#[must_use]
pub const fn encode_get_shard_descriptor_response(raw_descriptor_bytes: Bytes) -> Bytes {
    raw_descriptor_bytes
}

/// Wrap reference-counted raw `ShardDescriptor` bytes from `LocalStore`
/// directly as a `GetShardDescriptor` wire response with zero copy and zero
/// outer framing.
#[must_use]
pub fn encode_get_shard_descriptor_response_from_arc(raw_descriptor_bytes: Arc<[u8]>) -> Bytes {
    Bytes::from_owner(raw_descriptor_bytes)
}

// ---------------------------------------------------------------------------
// GetManifestPage
// ---------------------------------------------------------------------------

/// Canonical draft `GetManifestPage(Cid)` peer wire request (ADR 0014).
///
/// Wire layout (`5..=259` bytes):
/// ```text
/// get_manifest_page_request := wire_version (u8 = 0x81) || page_cid (cid_bytes)
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GetManifestPageRequest {
    page_cid: Cid,
}

impl GetManifestPageRequest {
    /// Construct a `GetManifestPage` request targeting bare `page_cid`.
    #[must_use]
    pub const fn new(page_cid: Cid) -> Self {
        Self { page_cid }
    }

    /// Borrow the requested bare manifest page [`Cid`].
    #[must_use]
    pub const fn page_cid(&self) -> &Cid {
        &self.page_cid
    }

    /// Consume this request and return the bare manifest page [`Cid`].
    #[must_use]
    pub fn into_page_cid(self) -> Cid {
        self.page_cid
    }

    /// Encode this request into canonical draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_get_manifest_page_request(self)
    }

    /// Decode and validate a [`GetManifestPageRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_get_manifest_page_request(bytes)
    }

    /// Decode and validate a [`GetManifestPageRequest`] under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_get_manifest_page_request_with_policy(bytes, policy)
    }
}

/// Encode a [`GetManifestPageRequest`] into canonical draft wire bytes.
#[must_use]
pub fn encode_get_manifest_page_request(request: &GetManifestPageRequest) -> Bytes {
    encode_single_cid_frame(&request.page_cid)
}

/// Encode a [`GetManifestPageRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_get_manifest_page_request_with_policy(
    request: &GetManifestPageRequest,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_get_manifest_page_request(request))
}

/// Decode and validate a [`GetManifestPageRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_get_manifest_page_request(
    bytes: &[u8],
) -> Result<GetManifestPageRequest, PeerWireError> {
    decode_get_manifest_page_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`GetManifestPageRequest`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_get_manifest_page_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<GetManifestPageRequest, PeerWireError> {
    let cid = decode_single_cid_frame(
        bytes,
        MAX_GET_MANIFEST_PAGE_REQUEST_BYTES,
        "GetManifestPage request payload is empty",
        "invalid page CID encoding in GetManifestPage request",
        policy,
    )?;
    Ok(GetManifestPageRequest::new(cid))
}

/// Pass raw canonical `ManifestPage` bytes through directly as a
/// `GetManifestPage` wire response with zero outer framing.
#[must_use]
pub const fn encode_get_manifest_page_response(raw_page_bytes: Bytes) -> Bytes {
    raw_page_bytes
}

/// Wrap reference-counted raw `ManifestPage` bytes from `LocalStore` directly
/// as a `GetManifestPage` wire response with zero copy and zero outer framing.
#[must_use]
pub fn encode_get_manifest_page_response_from_arc(raw_page_bytes: Arc<[u8]>) -> Bytes {
    Bytes::from_owner(raw_page_bytes)
}

// ---------------------------------------------------------------------------
// HasShard
// ---------------------------------------------------------------------------

/// Canonical draft `HasShard(ShardId)` read-only control-plane request
/// (ADR 0014).
///
/// Wire layout (`5..=259` bytes):
/// ```text
/// has_shard_request := wire_version (u8 = 0x81) || shard_id (cid_bytes)
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct HasShardRequest {
    shard_id: ShardId,
}

impl HasShardRequest {
    /// Construct a `HasShard` request targeting bare `shard_id`.
    #[must_use]
    pub const fn new(shard_id: ShardId) -> Self {
        Self { shard_id }
    }

    /// Borrow the queried bare [`ShardId`].
    #[must_use]
    pub const fn shard_id(&self) -> &ShardId {
        &self.shard_id
    }

    /// Consume this request and return the bare [`ShardId`].
    #[must_use]
    pub fn into_shard_id(self) -> ShardId {
        self.shard_id
    }

    /// Encode this request into canonical draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_has_shard_request(self)
    }

    /// Decode and validate a [`HasShardRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_has_shard_request(bytes)
    }

    /// Decode and validate a [`HasShardRequest`] under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_has_shard_request_with_policy(bytes, policy)
    }
}

/// Encode a [`HasShardRequest`] into canonical draft wire bytes.
#[must_use]
pub fn encode_has_shard_request(request: &HasShardRequest) -> Bytes {
    encode_single_cid_frame(request.shard_id.as_cid())
}

/// Encode a [`HasShardRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_has_shard_request_with_policy(
    request: &HasShardRequest,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_has_shard_request(request))
}

/// Decode and validate a [`HasShardRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_has_shard_request(bytes: &[u8]) -> Result<HasShardRequest, PeerWireError> {
    decode_has_shard_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`HasShardRequest`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_has_shard_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<HasShardRequest, PeerWireError> {
    let cid = decode_single_cid_frame(
        bytes,
        MAX_HAS_SHARD_REQUEST_BYTES,
        "HasShard request payload is empty",
        "invalid ShardId encoding in HasShard request",
        policy,
    )?;
    Ok(HasShardRequest::new(ShardId::from_cid(cid)))
}

/// Canonical draft `HasShard` control-plane response reporting whether the
/// peer holds a **structurally complete AND durably flushed** replica of the
/// queried [`ShardId`] (ADR 0014 Rule 3).
///
/// Wire layout (`2` bytes):
/// ```text
/// has_shard_response := wire_version (u8 = 0x81) || status (u8)
///   0x00 = absent (not retained, incomplete, UnknownChildren, corrupt,
///          quarantined, or unflushed)
///   0x01 = structurally complete and durably flushed shard replica
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct HasShardResponse {
    durable_complete_replica: bool,
}

impl HasShardResponse {
    /// Response indicating this peer does NOT advertise a complete durable
    /// replica (absent, incomplete, `UnknownChildren`, locally corrupt,
    /// quarantined, or unflushed).
    #[must_use]
    pub const fn absent() -> Self {
        Self {
            durable_complete_replica: false,
        }
    }

    /// Response indicating this peer holds a verified, structurally complete,
    /// crash-durable (flushed) replica of the queried [`ShardId`].
    #[must_use]
    pub const fn complete_replica() -> Self {
        Self {
            durable_complete_replica: true,
        }
    }

    /// Construct a [`HasShardResponse`] from a boolean durable-complete flag.
    #[must_use]
    pub const fn new(durable_complete_replica: bool) -> Self {
        Self {
            durable_complete_replica,
        }
    }

    /// Return `true` iff the peer advertised a structurally complete and
    /// durably flushed shard replica.
    #[must_use]
    pub const fn is_durable_complete_replica(&self) -> bool {
        self.durable_complete_replica
    }

    /// Encode this response into canonical 2-byte draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_has_shard_response(*self)
    }

    /// Decode and validate a [`HasShardResponse`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_has_shard_response(bytes)
    }

    /// Decode and validate a [`HasShardResponse`] under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_has_shard_response_with_policy(bytes, policy)
    }
}

/// Encode a [`HasShardResponse`] into canonical 2-byte draft wire bytes.
#[must_use]
pub fn encode_has_shard_response(response: HasShardResponse) -> Bytes {
    let status = if response.durable_complete_replica {
        HAS_SHARD_STATUS_COMPLETE_REPLICA
    } else {
        HAS_SHARD_STATUS_ABSENT
    };
    Bytes::copy_from_slice(&[PEER_WIRE_VERSION_DRAFT_V1, status])
}

/// Encode a [`HasShardResponse`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_has_shard_response_with_policy(
    response: HasShardResponse,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_has_shard_response(response))
}

/// Decode and validate a [`HasShardResponse`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_has_shard_response(bytes: &[u8]) -> Result<HasShardResponse, PeerWireError> {
    decode_has_shard_response_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`HasShardResponse`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_has_shard_response_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<HasShardResponse, PeerWireError> {
    let rest = split_and_validate_wire_version(
        bytes,
        HAS_SHARD_RESPONSE_BYTES,
        "HasShard response payload is empty",
        policy,
    )?;
    let &[status] = rest else {
        return Err(PeerWireError::MalformedEncoding {
            detail: "HasShard response must contain exactly 1 status byte after version",
        });
    };
    match status {
        HAS_SHARD_STATUS_ABSENT => Ok(HasShardResponse::absent()),
        HAS_SHARD_STATUS_COMPLETE_REPLICA => Ok(HasShardResponse::complete_replica()),
        _ => Err(PeerWireError::MalformedEncoding {
            detail: "HasShard response contains invalid status byte",
        }),
    }
}

// ---------------------------------------------------------------------------
// ListShards
// ---------------------------------------------------------------------------

/// Canonical draft `ListShards` read-only control-plane request (ADR 0014).
///
/// Wire layout (`1` byte):
/// ```text
/// list_shards_request := wire_version (u8 = 0x81)
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct ListShardsRequest;

impl ListShardsRequest {
    /// Construct a [`ListShardsRequest`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Encode this request into its canonical 1-byte draft wire frame.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_list_shards_request()
    }

    /// Decode and validate a [`ListShardsRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_list_shards_request(bytes)
    }

    /// Decode and validate a [`ListShardsRequest`] under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_list_shards_request_with_policy(bytes, policy)
    }
}

/// Encode a [`ListShardsRequest`] into its canonical 1-byte draft wire frame.
#[must_use]
pub fn encode_list_shards_request() -> Bytes {
    Bytes::from_static(&[PEER_WIRE_VERSION_DRAFT_V1])
}

/// Encode a [`ListShardsRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_list_shards_request_with_policy(
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_list_shards_request())
}

/// Decode and validate a [`ListShardsRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_list_shards_request(bytes: &[u8]) -> Result<ListShardsRequest, PeerWireError> {
    decode_list_shards_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`ListShardsRequest`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_list_shards_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<ListShardsRequest, PeerWireError> {
    let rest = split_and_validate_wire_version(
        bytes,
        LIST_SHARDS_REQUEST_BYTES,
        "ListShards request payload is empty",
        policy,
    )?;
    if !rest.is_empty() {
        return Err(PeerWireError::MalformedEncoding {
            detail: "trailing bytes after ListShards request",
        });
    }
    Ok(ListShardsRequest)
}

/// Canonical draft `ListShards` control-plane response carrying a sorted,
/// duplicate-free list of bare [`ShardId`]s advertised as structurally
/// complete, durably flushed replicas by the responding peer (ADR 0014).
///
/// Wire layout (`2..=MAX_LIST_SHARDS_RESPONSE_BYTES` bytes):
/// ```text
/// list_shards_response := wire_version (u8 = 0x81) || uvarint(count) || shard_id_0 || ... || shard_id_{count-1}
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListShardsResponse {
    shards: Vec<ShardId>,
}

impl ListShardsResponse {
    /// Construct an empty [`ListShardsResponse`].
    #[must_use]
    pub const fn empty() -> Self {
        Self { shards: Vec::new() }
    }

    /// Construct a [`ListShardsResponse`] from an already canonically sorted,
    /// duplicate-free list of bare [`ShardId`]s within
    /// [`MAX_LIST_SHARDS_ENTRIES`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError::MalformedEncoding`] if `shards` is unsorted,
    /// contains duplicates, or exceeds [`MAX_LIST_SHARDS_ENTRIES`].
    pub fn from_canonical(shards: Vec<ShardId>) -> Result<Self, PeerWireError> {
        if shards.len() > MAX_LIST_SHARDS_ENTRIES {
            return Err(PeerWireError::MalformedEncoding {
                detail: "ListShards response shard count exceeds MAX_LIST_SHARDS_ENTRIES",
            });
        }
        for pair in shards.windows(2) {
            if pair[0].as_canonical_bytes() >= pair[1].as_canonical_bytes() {
                return Err(PeerWireError::MalformedEncoding {
                    detail: "ListShards response shard IDs must be canonically sorted and duplicate-free",
                });
            }
        }
        Ok(Self { shards })
    }

    /// Sort and deduplicate `shards` into canonical unsigned-byte
    /// lexicographic order, enforcing [`MAX_LIST_SHARDS_ENTRIES`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError::MalformedEncoding`] if the deduplicated count
    /// exceeds [`MAX_LIST_SHARDS_ENTRIES`].
    pub fn canonicalize(shards: impl IntoIterator<Item = ShardId>) -> Result<Self, PeerWireError> {
        let cids = canonicalize_links(shards.into_iter().map(ShardId::into_cid));
        if cids.len() > MAX_LIST_SHARDS_ENTRIES {
            return Err(PeerWireError::MalformedEncoding {
                detail: "ListShards response shard count exceeds MAX_LIST_SHARDS_ENTRIES",
            });
        }
        Ok(Self {
            shards: cids.into_iter().map(ShardId::from_cid).collect(),
        })
    }

    /// Borrow the canonically sorted bare [`ShardId`] slice.
    #[must_use]
    pub fn shards(&self) -> &[ShardId] {
        &self.shards
    }

    /// Consume this response and return the canonically sorted bare
    /// [`ShardId`] vector.
    #[must_use]
    pub fn into_shards(self) -> Vec<ShardId> {
        self.shards
    }

    /// Encode this response into canonical draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_list_shards_response(self)
    }

    /// Decode and validate a [`ListShardsResponse`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, canonicality, bound, or
    /// policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_list_shards_response(bytes)
    }

    /// Decode and validate a [`ListShardsResponse`] under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, canonicality, bound, or
    /// policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_list_shards_response_with_policy(bytes, policy)
    }
}

/// Encode a [`ListShardsResponse`] into canonical draft wire bytes.
#[must_use]
pub fn encode_list_shards_response(response: &ListShardsResponse) -> Bytes {
    let count = response.shards.len() as u64;
    let payload_len: usize = response
        .shards
        .iter()
        .map(|id| id.as_canonical_bytes().len())
        .sum();
    let mut buf = Vec::with_capacity(1 + uvarint_encoded_len(count) + payload_len);
    buf.push(PEER_WIRE_VERSION_DRAFT_V1);
    encode_uvarint(count, &mut buf);
    for id in &response.shards {
        buf.extend_from_slice(id.as_canonical_bytes());
    }
    Bytes::from(buf)
}

/// Encode a [`ListShardsResponse`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_list_shards_response_with_policy(
    response: &ListShardsResponse,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_list_shards_response(response))
}

/// Decode and validate a [`ListShardsResponse`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, canonicality, bound, or policy
/// violation.
pub fn decode_list_shards_response(bytes: &[u8]) -> Result<ListShardsResponse, PeerWireError> {
    decode_list_shards_response_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`ListShardsResponse`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on oversized payloads, non-canonical uvarints,
/// shard counts exceeding [`MAX_LIST_SHARDS_ENTRIES`], unsorted or duplicate
/// IDs, invalid CID encodings, or trailing bytes.
pub fn decode_list_shards_response_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<ListShardsResponse, PeerWireError> {
    let rest = split_and_validate_wire_version(
        bytes,
        MAX_LIST_SHARDS_RESPONSE_BYTES,
        "ListShards response payload is empty",
        policy,
    )?;

    let (count_u64, mut cursor) = decode_uvarint(rest).map_err(|err| match err {
        ObjectError::MalformedEncoding { detail } => PeerWireError::MalformedEncoding { detail },
        _ => PeerWireError::MalformedEncoding {
            detail: "invalid shard count uvarint in ListShards response",
        },
    })?;

    let count = usize::try_from(count_u64).map_err(|_| PeerWireError::MalformedEncoding {
        detail: "ListShards response shard count exceeds platform limits",
    })?;
    if count > MAX_LIST_SHARDS_ENTRIES {
        return Err(PeerWireError::MalformedEncoding {
            detail: "ListShards response shard count exceeds MAX_LIST_SHARDS_ENTRIES",
        });
    }

    let mut shards = Vec::with_capacity(count);
    for _ in 0..count {
        let (cid, remaining) = Cid::decode_prefix(cursor).map_err(|err| match err {
            ObjectError::MalformedEncoding { detail } => {
                PeerWireError::MalformedEncoding { detail }
            }
            _ => PeerWireError::MalformedEncoding {
                detail: "invalid ShardId encoding in ListShards response",
            },
        })?;
        shards.push(ShardId::from_cid(cid));
        cursor = remaining;
    }

    if !cursor.is_empty() {
        return Err(PeerWireError::MalformedEncoding {
            detail: "trailing bytes after ListShards response entries",
        });
    }

    ListShardsResponse::from_canonical(shards)
}

// ---------------------------------------------------------------------------
// AnnounceShard
// ---------------------------------------------------------------------------

/// Canonical draft `AnnounceShard(ShardId)` advisory control-plane request
/// (ADR 0006, ADR 0014).
///
/// Wire layout (`5..=259` bytes):
/// ```text
/// announce_shard_request := wire_version (u8 = 0x81) || shard_id (cid_bytes)
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AnnounceShardRequest {
    shard_id: ShardId,
}

impl AnnounceShardRequest {
    /// Construct an `AnnounceShard` request for bare `shard_id`.
    #[must_use]
    pub const fn new(shard_id: ShardId) -> Self {
        Self { shard_id }
    }

    /// Borrow the announced bare [`ShardId`].
    #[must_use]
    pub const fn shard_id(&self) -> &ShardId {
        &self.shard_id
    }

    /// Consume this request and return the announced bare [`ShardId`].
    #[must_use]
    pub fn into_shard_id(self) -> ShardId {
        self.shard_id
    }

    /// Encode this request into canonical draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_announce_shard_request(self)
    }

    /// Decode and validate an [`AnnounceShardRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_announce_shard_request(bytes)
    }

    /// Decode and validate an [`AnnounceShardRequest`] under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_announce_shard_request_with_policy(bytes, policy)
    }
}

/// Encode an [`AnnounceShardRequest`] into canonical draft wire bytes.
#[must_use]
pub fn encode_announce_shard_request(request: &AnnounceShardRequest) -> Bytes {
    encode_single_cid_frame(request.shard_id.as_cid())
}

/// Encode an [`AnnounceShardRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_announce_shard_request_with_policy(
    request: &AnnounceShardRequest,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_announce_shard_request(request))
}

/// Decode and validate an [`AnnounceShardRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_announce_shard_request(bytes: &[u8]) -> Result<AnnounceShardRequest, PeerWireError> {
    decode_announce_shard_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate an [`AnnounceShardRequest`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_announce_shard_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<AnnounceShardRequest, PeerWireError> {
    let cid = decode_single_cid_frame(
        bytes,
        MAX_ANNOUNCE_SHARD_REQUEST_BYTES,
        "AnnounceShard request payload is empty",
        "invalid ShardId encoding in AnnounceShard request",
        policy,
    )?;
    Ok(AnnounceShardRequest::new(ShardId::from_cid(cid)))
}

/// Canonical draft `AnnounceShard` control-plane response acknowledging
/// whether the peer recorded the announced shard hint in its bounded in-memory
/// tracked-shard table.
///
/// Wire layout (`2` bytes):
/// ```text
/// announce_shard_response := wire_version (u8 = 0x81) || accepted (u8: 0x00 | 0x01)
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AnnounceShardResponse {
    accepted: bool,
}

impl AnnounceShardResponse {
    /// Construct an [`AnnounceShardResponse`].
    #[must_use]
    pub const fn new(accepted: bool) -> Self {
        Self { accepted }
    }

    /// Return `true` if the peer accepted (or already tracked) the shard hint.
    #[must_use]
    pub const fn accepted(&self) -> bool {
        self.accepted
    }

    /// Encode this response into canonical 2-byte draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_announce_shard_response(*self)
    }

    /// Decode and validate an [`AnnounceShardResponse`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_announce_shard_response(bytes)
    }

    /// Decode and validate an [`AnnounceShardResponse`] under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_announce_shard_response_with_policy(bytes, policy)
    }
}

/// Encode an [`AnnounceShardResponse`] into canonical 2-byte draft wire bytes.
#[must_use]
pub fn encode_announce_shard_response(response: AnnounceShardResponse) -> Bytes {
    let flag = if response.accepted {
        ANNOUNCE_SHARD_ACCEPTED
    } else {
        ANNOUNCE_SHARD_REJECTED
    };
    Bytes::copy_from_slice(&[PEER_WIRE_VERSION_DRAFT_V1, flag])
}

/// Encode an [`AnnounceShardResponse`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_announce_shard_response_with_policy(
    response: AnnounceShardResponse,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_announce_shard_response(response))
}

/// Decode and validate an [`AnnounceShardResponse`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_announce_shard_response(
    bytes: &[u8],
) -> Result<AnnounceShardResponse, PeerWireError> {
    decode_announce_shard_response_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate an [`AnnounceShardResponse`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_announce_shard_response_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<AnnounceShardResponse, PeerWireError> {
    let rest = split_and_validate_wire_version(
        bytes,
        ANNOUNCE_SHARD_RESPONSE_BYTES,
        "AnnounceShard response payload is empty",
        policy,
    )?;
    let &[flag] = rest else {
        return Err(PeerWireError::MalformedEncoding {
            detail: "AnnounceShard response must contain exactly 1 boolean byte after version",
        });
    };
    match flag {
        ANNOUNCE_SHARD_REJECTED => Ok(AnnounceShardResponse::new(false)),
        ANNOUNCE_SHARD_ACCEPTED => Ok(AnnounceShardResponse::new(true)),
        _ => Err(PeerWireError::MalformedEncoding {
            detail: "AnnounceShard response contains invalid boolean byte",
        }),
    }
}
