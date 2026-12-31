//! Canonical draft (`0x80..=0xFE`) `OP_GET_SHARD_OBJECTS` stream-open request
//! and per-object chunk frame codecs (ADRs 0004, 0006, 0009, 0010, and 0014).

use collective_object::{
    CID_HEADER_LEN, Cid, FormatPolicy, MAX_DIGEST_LEN, MAX_UVARINT_LEN, MIN_CID_WIRE_LEN,
    ObjectError, ShardId, canonicalize_links, decode_uvarint, encode_uvarint, uvarint_encoded_len,
    validate_canonical_links,
};
use collective_transport::{Bytes, DEFAULT_MAX_REQUEST_BYTES};

use crate::wire::{
    PEER_WIRE_VERSION_DRAFT_V1, PeerWireError, check_wire_version_for_encode,
    split_and_validate_wire_version,
};

/// Maximum number of requested bare missing object [`Cid`]s carried in a
/// single [`GetShardObjectsRequest`].
pub const MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES: usize = 256;

/// Minimum canonical wire byte length of a [`GetShardObjectsRequest`]:
/// 1-byte version + min `ShardId` (4) + 1-byte count `1` + min `Cid` (4) = 10 bytes.
pub const MIN_GET_SHARD_OBJECTS_REQUEST_BYTES: usize = 1 + MIN_CID_WIRE_LEN + 1 + MIN_CID_WIRE_LEN;

/// Maximum canonical wire byte length of a [`GetShardObjectsRequest`], aligned
/// with [`DEFAULT_MAX_REQUEST_BYTES`] (64 KiB) so valid requests never breach
/// transport-edge inbound caps.
pub const MAX_GET_SHARD_OBJECTS_REQUEST_BYTES: usize = DEFAULT_MAX_REQUEST_BYTES;

/// Maximum per-frame header overhead of a [`ShardObjectStreamFrame`]:
/// 1-byte wire version + max `Cid` (258) + [`MAX_UVARINT_LEN`] (10) = 269 bytes.
pub const SHARD_OBJECT_STREAM_FRAME_MAX_OVERHEAD: usize =
    1 + CID_HEADER_LEN + MAX_DIGEST_LEN + MAX_UVARINT_LEN;

/// Minimum canonical wire byte length of a [`ShardObjectStreamFrame`]:
/// 1-byte version + min `Cid` (4) + 1-byte length `1` + 1-byte raw payload = 7 bytes.
pub const MIN_SHARD_OBJECT_STREAM_FRAME_BYTES: usize = 1 + MIN_CID_WIRE_LEN + 1 + 1;

/// Compute the normative maximum wire byte length of a single
/// [`ShardObjectStreamFrame`] carrying an edition object up to
/// `max_raw_object_bytes`.
#[must_use]
pub const fn shard_object_stream_frame_max_bytes(max_raw_object_bytes: usize) -> usize {
    max_raw_object_bytes.saturating_add(SHARD_OBJECT_STREAM_FRAME_MAX_OVERHEAD)
}

/// Canonical draft `GetShardObjects(ShardId, [Cid])` stream-open request
/// requesting a non-empty, sorted, duplicate-free set of missing or corrupt
/// edition object bare [`Cid`]s belonging to `shard_id` (ADR 0006, ADR 0014).
///
/// Wire layout (`10..=MAX_GET_SHARD_OBJECTS_REQUEST_BYTES` bytes):
/// ```text
/// get_shard_objects_request := wire_version (u8 = 0x81)
///                           || shard_id (cid_bytes)
///                           || uvarint(count)     // 1..=MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES
///                           || cid_0 (cid_bytes)
///                           || ...
///                           || cid_{count-1} (cid_bytes)
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GetShardObjectsRequest {
    shard_id: ShardId,
    cids: Vec<Cid>,
}

impl GetShardObjectsRequest {
    /// Construct a [`GetShardObjectsRequest`] from an already canonically
    /// sorted, non-empty, duplicate-free list of bare [`Cid`]s fitting within
    /// [`MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES`] and
    /// [`MAX_GET_SHARD_OBJECTS_REQUEST_BYTES`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError::MalformedEncoding`] on empty, unsorted,
    /// duplicate, or over-entry-limit `cids`, or [`PeerWireError::TooLarge`]
    /// if the canonical wire length exceeds
    /// [`MAX_GET_SHARD_OBJECTS_REQUEST_BYTES`].
    pub fn from_canonical(shard_id: ShardId, cids: Vec<Cid>) -> Result<Self, PeerWireError> {
        if cids.is_empty() {
            return Err(PeerWireError::MalformedEncoding {
                detail: "GetShardObjects request must list at least one object CID",
            });
        }
        if cids.len() > MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES {
            return Err(PeerWireError::MalformedEncoding {
                detail: "GetShardObjects request CID count exceeds MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES",
            });
        }
        validate_canonical_links(&cids).map_err(|_| PeerWireError::MalformedEncoding {
            detail: "GetShardObjects request CIDs must be canonically sorted and duplicate-free",
        })?;
        let encoded_len = Self::compute_encoded_len(&shard_id, &cids);
        if encoded_len > MAX_GET_SHARD_OBJECTS_REQUEST_BYTES {
            return Err(PeerWireError::TooLarge {
                actual: encoded_len,
                limit: MAX_GET_SHARD_OBJECTS_REQUEST_BYTES,
            });
        }
        Ok(Self { shard_id, cids })
    }

    /// Sort and deduplicate `cids` into canonical order and validate entry and
    /// byte bounds.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] if `cids` is empty or exceeds entry or byte
    /// caps.
    pub fn canonicalize(
        shard_id: ShardId,
        cids: impl IntoIterator<Item = Cid>,
    ) -> Result<Self, PeerWireError> {
        let canonical = canonicalize_links(cids);
        Self::from_canonical(shard_id, canonical)
    }

    /// Pack the largest non-empty canonical prefix of `cids` that fits within
    /// both [`MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES`] and
    /// [`MAX_GET_SHARD_OBJECTS_REQUEST_BYTES`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] if `cids` is empty or even the first CID
    /// cannot fit.
    pub fn pack_prefix(
        shard_id: ShardId,
        cids: impl IntoIterator<Item = Cid>,
    ) -> Result<Self, PeerWireError> {
        let canonical = canonicalize_links(cids);
        if canonical.is_empty() {
            return Err(PeerWireError::MalformedEncoding {
                detail: "GetShardObjects request must list at least one object CID",
            });
        }
        let base_overhead = 1usize.saturating_add(shard_id.as_canonical_bytes().len());
        let mut chosen = Vec::new();
        let mut cids_bytes_len = 0usize;
        for cid in canonical
            .into_iter()
            .take(MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES)
        {
            let next_count = chosen.len() + 1;
            let next_cids_bytes = cids_bytes_len.saturating_add(cid.as_canonical_bytes().len());
            let next_total = base_overhead
                .saturating_add(uvarint_encoded_len(next_count as u64))
                .saturating_add(next_cids_bytes);
            if next_total > MAX_GET_SHARD_OBJECTS_REQUEST_BYTES {
                break;
            }
            cids_bytes_len = next_cids_bytes;
            chosen.push(cid);
        }
        Self::from_canonical(shard_id, chosen)
    }

    fn compute_encoded_len(shard_id: &ShardId, cids: &[Cid]) -> usize {
        let cids_len: usize = cids.iter().map(|c| c.as_canonical_bytes().len()).sum();
        1usize
            .saturating_add(shard_id.as_canonical_bytes().len())
            .saturating_add(uvarint_encoded_len(cids.len() as u64))
            .saturating_add(cids_len)
    }

    /// Borrow the target bare [`ShardId`].
    #[must_use]
    pub const fn shard_id(&self) -> &ShardId {
        &self.shard_id
    }

    /// Borrow the canonically sorted requested bare object [`Cid`] slice.
    #[must_use]
    pub fn cids(&self) -> &[Cid] {
        &self.cids
    }

    /// Consume this request and return `(shard_id, cids)`.
    #[must_use]
    pub fn into_parts(self) -> (ShardId, Vec<Cid>) {
        (self.shard_id, self.cids)
    }

    /// Encode this request into canonical draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_get_shard_objects_request(self)
    }

    /// Decode and validate a [`GetShardObjectsRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, canonicality, bound, or
    /// policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_get_shard_objects_request(bytes)
    }

    /// Decode and validate a [`GetShardObjectsRequest`] under `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, canonicality, bound, or
    /// policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_get_shard_objects_request_with_policy(bytes, policy)
    }
}

/// Encode a [`GetShardObjectsRequest`] into canonical draft wire bytes.
#[must_use]
pub fn encode_get_shard_objects_request(request: &GetShardObjectsRequest) -> Bytes {
    let encoded_len = GetShardObjectsRequest::compute_encoded_len(&request.shard_id, &request.cids);
    let mut buf = Vec::with_capacity(encoded_len);
    buf.push(PEER_WIRE_VERSION_DRAFT_V1);
    buf.extend_from_slice(request.shard_id.as_canonical_bytes());
    encode_uvarint(request.cids.len() as u64, &mut buf);
    for cid in &request.cids {
        buf.extend_from_slice(cid.as_canonical_bytes());
    }
    Bytes::from(buf)
}

/// Encode a [`GetShardObjectsRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_get_shard_objects_request_with_policy(
    request: &GetShardObjectsRequest,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_get_shard_objects_request(request))
}

/// Decode and validate a [`GetShardObjectsRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, canonicality, bound, or policy
/// violation.
pub fn decode_get_shard_objects_request(
    bytes: &[u8],
) -> Result<GetShardObjectsRequest, PeerWireError> {
    decode_get_shard_objects_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`GetShardObjectsRequest`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on oversized payloads, non-canonical uvarints,
/// empty/oversized CID counts, unsorted/duplicate CIDs, invalid CID encodings,
/// or trailing bytes.
pub fn decode_get_shard_objects_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<GetShardObjectsRequest, PeerWireError> {
    let rest = split_and_validate_wire_version(
        bytes,
        MAX_GET_SHARD_OBJECTS_REQUEST_BYTES,
        "GetShardObjects request payload is empty",
        policy,
    )?;

    let (shard_cid, after_shard) = Cid::decode_prefix(rest).map_err(|err| match err {
        ObjectError::MalformedEncoding { detail } => PeerWireError::MalformedEncoding { detail },
        _ => PeerWireError::MalformedEncoding {
            detail: "invalid ShardId encoding in GetShardObjects request",
        },
    })?;

    let (count_u64, mut cursor) = decode_uvarint(after_shard).map_err(|err| match err {
        ObjectError::MalformedEncoding { detail } => PeerWireError::MalformedEncoding { detail },
        _ => PeerWireError::MalformedEncoding {
            detail: "invalid object count uvarint in GetShardObjects request",
        },
    })?;

    let count = usize::try_from(count_u64).map_err(|_| PeerWireError::MalformedEncoding {
        detail: "GetShardObjects request CID count exceeds platform limits",
    })?;
    if count == 0 {
        return Err(PeerWireError::MalformedEncoding {
            detail: "GetShardObjects request must list at least one object CID",
        });
    }
    if count > MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES {
        return Err(PeerWireError::MalformedEncoding {
            detail: "GetShardObjects request CID count exceeds MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES",
        });
    }

    let mut cids = Vec::with_capacity(count);
    for _ in 0..count {
        let (cid, remaining) = Cid::decode_prefix(cursor).map_err(|err| match err {
            ObjectError::MalformedEncoding { detail } => {
                PeerWireError::MalformedEncoding { detail }
            }
            _ => PeerWireError::MalformedEncoding {
                detail: "invalid object CID encoding in GetShardObjects request",
            },
        })?;
        cids.push(cid);
        cursor = remaining;
    }

    if !cursor.is_empty() {
        return Err(PeerWireError::MalformedEncoding {
            detail: "trailing bytes after GetShardObjects request entries",
        });
    }

    GetShardObjectsRequest::from_canonical(ShardId::from_cid(shard_cid), cids)
}

/// One canonical length-delimited object chunk yielded on an
/// [`crate::shard_wire::OP_GET_SHARD_OBJECTS`] stream (ADR 0006, ADR 0014).
///
/// Wire layout:
/// ```text
/// shard_object_stream_frame := wire_version (u8 = 0x81)
///                           || object_cid (cid_bytes)
///                           || uvarint(raw_len)       // 1..=max_raw_object_bytes
///                           || raw_object_bytes (raw_len octets)
/// ```
///
/// Carries strictly a bare [`Cid`] and exact unverified raw object bytes —
/// callers perform mandatory raw-byte CID verification before `raw_byte_length`
/// or `ObjectEnvelope` inspection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardObjectStreamFrame {
    cid: Cid,
    raw_bytes: Bytes,
}

impl ShardObjectStreamFrame {
    /// Construct a validated [`ShardObjectStreamFrame`], rejecting empty raw
    /// object payloads (`raw_bytes.is_empty()`).
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError::MalformedEncoding`] if `raw_bytes` is empty.
    pub fn try_new(cid: Cid, raw_bytes: Bytes) -> Result<Self, PeerWireError> {
        if raw_bytes.is_empty() {
            return Err(PeerWireError::MalformedEncoding {
                detail: "ShardObjectStreamFrame raw_bytes cannot be empty",
            });
        }
        Ok(Self { cid, raw_bytes })
    }

    /// Borrow the object's bare [`Cid`].
    #[must_use]
    pub const fn cid(&self) -> &Cid {
        &self.cid
    }

    /// Borrow the unverified raw object bytes.
    #[must_use]
    pub const fn raw_bytes(&self) -> &Bytes {
        &self.raw_bytes
    }

    /// Consume this frame and return `(cid, raw_bytes)`.
    #[must_use]
    pub fn into_parts(self) -> (Cid, Bytes) {
        (self.cid, self.raw_bytes)
    }

    /// Encode this frame into canonical draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_shard_object_stream_frame(&self.cid, &self.raw_bytes)
    }
}

/// Encode `(cid, raw_bytes)` into a canonical [`ShardObjectStreamFrame`] wire
/// chunk.
#[must_use]
pub fn encode_shard_object_stream_frame(cid: &Cid, raw_bytes: &[u8]) -> Bytes {
    let cid_bytes = cid.as_canonical_bytes();
    let len_u64 = raw_bytes.len() as u64;
    let mut buf =
        Vec::with_capacity(1 + cid_bytes.len() + uvarint_encoded_len(len_u64) + raw_bytes.len());
    buf.push(PEER_WIRE_VERSION_DRAFT_V1);
    buf.extend_from_slice(cid_bytes);
    encode_uvarint(len_u64, &mut buf);
    buf.extend_from_slice(raw_bytes);
    Bytes::from(buf)
}

/// Encode a [`ShardObjectStreamFrame`] under an explicit [`FormatPolicy`] and
/// normative `max_raw_object_bytes`.
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions, [`PeerWireError::MalformedEncoding`] on empty `raw_bytes`, or
/// [`PeerWireError::TooLarge`] when `raw_bytes.len() > max_raw_object_bytes`.
pub fn encode_shard_object_stream_frame_with_policy(
    cid: &Cid,
    raw_bytes: &[u8],
    max_raw_object_bytes: usize,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    if raw_bytes.is_empty() {
        return Err(PeerWireError::MalformedEncoding {
            detail: "ShardObjectStreamFrame raw_bytes cannot be empty",
        });
    }
    if raw_bytes.len() > max_raw_object_bytes {
        return Err(PeerWireError::TooLarge {
            actual: raw_bytes.len(),
            limit: max_raw_object_bytes,
        });
    }
    Ok(encode_shard_object_stream_frame(cid, raw_bytes))
}

/// Decode and validate a [`ShardObjectStreamFrame`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, length, bound, or policy
/// violation.
pub fn decode_shard_object_stream_frame(
    bytes: &[u8],
    max_raw_object_bytes: usize,
) -> Result<ShardObjectStreamFrame, PeerWireError> {
    decode_shard_object_stream_frame_with_policy(
        bytes,
        max_raw_object_bytes,
        FormatPolicy::AllowDraft,
    )
}

/// Decode and validate a [`ShardObjectStreamFrame`] from a byte slice under
/// `policy` and normative `max_raw_object_bytes`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, length, bound, or policy
/// violation.
pub fn decode_shard_object_stream_frame_with_policy(
    bytes: &[u8],
    max_raw_object_bytes: usize,
    policy: FormatPolicy,
) -> Result<ShardObjectStreamFrame, PeerWireError> {
    decode_shard_object_stream_frame_bytes_with_policy(
        Bytes::copy_from_slice(bytes),
        max_raw_object_bytes,
        policy,
    )
}

/// Decode and validate a [`ShardObjectStreamFrame`] with zero-copy payload
/// slicing from an owned [`Bytes`] chunk under `policy` and normative
/// `max_raw_object_bytes`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, length, bound, or policy
/// violation.
pub fn decode_shard_object_stream_frame_bytes_with_policy(
    bytes: Bytes,
    max_raw_object_bytes: usize,
    policy: FormatPolicy,
) -> Result<ShardObjectStreamFrame, PeerWireError> {
    let max_frame_len = shard_object_stream_frame_max_bytes(max_raw_object_bytes);
    let rest = split_and_validate_wire_version(
        &bytes,
        max_frame_len,
        "ShardObjectStreamFrame payload is empty",
        policy,
    )?;

    let (cid, after_cid) = Cid::decode_prefix(rest).map_err(|err| match err {
        ObjectError::MalformedEncoding { detail } => PeerWireError::MalformedEncoding { detail },
        _ => PeerWireError::MalformedEncoding {
            detail: "invalid object CID encoding in ShardObjectStreamFrame",
        },
    })?;

    let (raw_len_u64, payload_slice) = decode_uvarint(after_cid).map_err(|err| match err {
        ObjectError::MalformedEncoding { detail } => PeerWireError::MalformedEncoding { detail },
        _ => PeerWireError::MalformedEncoding {
            detail: "invalid object byte length uvarint in ShardObjectStreamFrame",
        },
    })?;

    let raw_len = usize::try_from(raw_len_u64).map_err(|_| PeerWireError::TooLarge {
        actual: usize::MAX,
        limit: max_raw_object_bytes,
    })?;
    if raw_len == 0 {
        return Err(PeerWireError::MalformedEncoding {
            detail: "ShardObjectStreamFrame raw_bytes length must be >= 1",
        });
    }
    if raw_len > max_raw_object_bytes {
        return Err(PeerWireError::TooLarge {
            actual: raw_len,
            limit: max_raw_object_bytes,
        });
    }
    if payload_slice.len() != raw_len {
        return Err(PeerWireError::MalformedEncoding {
            detail: "ShardObjectStreamFrame raw_bytes length does not match remaining chunk bytes",
        });
    }

    let payload_offset = bytes.len() - payload_slice.len();
    let raw_bytes = bytes.slice(payload_offset..);
    Ok(ShardObjectStreamFrame { cid, raw_bytes })
}
