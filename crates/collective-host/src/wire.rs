//! Canonical peer request/response codecs and operation identifiers for
//! public reads and draft traffic (ADRs 0004, 0006, 0008, and 0009).
//!
//! Every peer request uses an explicit, definite-length canonical byte
//! encoding — never derived serialization traits. For `GetObject`, the
//! response body carries the **raw unverified object bytes directly** without
//! redundant outer framing (ADR 0006).

use std::fmt;
use std::sync::Arc;

use collective_object::{
    CID_HEADER_LEN, Cid, FormatPolicy, MAX_DIGEST_LEN, MAX_UVARINT_LEN, MIN_CID_WIRE_LEN,
    ObjectError, RESERVED_MAX, RESERVED_ZERO, canonicalize_links, decode_uvarint, encode_uvarint,
    is_draft_id, uvarint_encoded_len, validate_canonical_links,
};
use collective_transport::{Bytes, OperationId};

/// Single-object retrieval (`GetObject(Cid)`). The request's wire version
/// distinguishes public reads from the draft protocol.
///
/// Object payload transfer operation (data plane); excluded from ADR 0008
/// `control_traffic_fraction`.
pub const OP_GET_OBJECT: OperationId = OperationId::from_static("v1.object.get");

/// Canonical [`OperationId`] for Stage 2 read-only durable object/subtree
/// presence checks (`HasObject(Cid)`).
///
/// Control-plane operation distinct from [`OP_GET_OBJECT`] for ADR 0008
/// `control_traffic_fraction` accounting.
pub const OP_HAS_OBJECT: OperationId = OperationId::from_static("v1.object.has");

/// Canonical [`OperationId`] for Stage 2 read-only tracked root discovery
/// (`ListRoots()`).
///
/// Control-plane operation distinct from [`OP_GET_OBJECT`] for ADR 0008
/// `control_traffic_fraction` accounting.
pub const OP_LIST_ROOTS: OperationId = OperationId::from_static("v1.roots.list");

/// Canonical [`OperationId`] for Stage 2 advisory bare-`Cid` root
/// announcement (`AnnounceRoot(Cid)`).
///
/// Control-plane operation distinct from [`OP_GET_OBJECT`] for ADR 0008
/// `control_traffic_fraction` accounting. Receiving an announcement never
/// mutates or deletes `LocalStore` directly (ADR 0006).
pub const OP_ANNOUNCE_ROOT: OperationId = OperationId::from_static("v1.roots.announce");

/// Return `true` if `op` is a control-plane peer operation distinct from bulk
/// object/shard data transfers (`OP_GET_OBJECT`, `OP_GET_SHARD_OBJECTS`), for
/// ADR 0008 `control_traffic_fraction` telemetry.
#[must_use]
pub fn is_control_operation(op: &OperationId) -> bool {
    op == &OP_HAS_OBJECT
        || op == &OP_LIST_ROOTS
        || op == &OP_ANNOUNCE_ROOT
        || op == &crate::recovery::OP_GET_RECOVERY_RECORD
        || crate::collection::wire::is_collection_control_operation(op)
        || crate::shard_wire::is_shard_control_operation(op)
}

/// Return `true` if `op` is a bulk object or shard data-plane transfer
/// operation (`OP_GET_OBJECT`, `OP_GET_SHARD_OBJECTS`) excluded from ADR 0008
/// `control_traffic_fraction`.
#[must_use]
pub fn is_payload_operation(op: &OperationId) -> bool {
    op == &OP_GET_OBJECT
        || op == &crate::recovery::OP_GET_RECOVERY_FRAGMENT
        || crate::shard_wire::is_shard_payload_operation(op)
}

/// Public object and release reads under [`FormatPolicy::DurableOnly`].
/// Independent of all stored-format versions.
pub const PEER_WIRE_VERSION_PUBLIC_V1: u8 = 0x01;

/// Unstable Stage 1/2 draft peer wire framing version (`0x80..=0xFE` draft
/// namespace per ADR 0009; rejected under [`FormatPolicy::DurableOnly`]).
pub const PEER_WIRE_VERSION_DRAFT_V1: u8 = 0x81;

/// Minimum canonical wire byte length of a [`GetObjectRequest`]:
/// 1-byte wire version + [`MIN_CID_WIRE_LEN`] (4 bytes).
pub const MIN_GET_OBJECT_REQUEST_BYTES: usize = 1 + MIN_CID_WIRE_LEN;

/// Maximum canonical wire byte length of a [`GetObjectRequest`]:
/// 1-byte wire version + [`CID_HEADER_LEN`] (3 bytes) + [`MAX_DIGEST_LEN`]
/// (255 bytes) = 259 bytes.
pub const MAX_GET_OBJECT_REQUEST_BYTES: usize = 1 + CID_HEADER_LEN + MAX_DIGEST_LEN;

/// Minimum canonical wire byte length of a [`HasObjectRequest`] (5 bytes).
pub const MIN_HAS_OBJECT_REQUEST_BYTES: usize = 1 + MIN_CID_WIRE_LEN;

/// Maximum canonical wire byte length of a [`HasObjectRequest`] (259 bytes).
pub const MAX_HAS_OBJECT_REQUEST_BYTES: usize = 1 + CID_HEADER_LEN + MAX_DIGEST_LEN;

/// Exact canonical wire byte length of a [`HasObjectResponse`] (2 bytes:
/// 1-byte wire version + 1-byte presence/completeness status flags).
pub const HAS_OBJECT_RESPONSE_BYTES: usize = 2;

/// Exact canonical wire byte length of a [`ListRootsRequest`] (1 byte:
/// 1-byte wire version).
pub const LIST_ROOTS_REQUEST_BYTES: usize = 1;

/// Maximum number of bare root [`Cid`]s carried in a single
/// [`ListRootsResponse`].
pub const MAX_LIST_ROOTS_ENTRIES: usize = 256;

/// Minimum canonical wire byte length of a [`ListRootsResponse`] (2 bytes:
/// 1-byte wire version + 1-byte uvarint count `0`).
pub const MIN_LIST_ROOTS_RESPONSE_BYTES: usize = 2;

/// Maximum canonical wire byte length of a [`ListRootsResponse`]:
/// 1-byte wire version + [`MAX_UVARINT_LEN`] +
/// `MAX_LIST_ROOTS_ENTRIES * (CID_HEADER_LEN + MAX_DIGEST_LEN)`.
pub const MAX_LIST_ROOTS_RESPONSE_BYTES: usize =
    1 + MAX_UVARINT_LEN + MAX_LIST_ROOTS_ENTRIES * (CID_HEADER_LEN + MAX_DIGEST_LEN);

/// Minimum canonical wire byte length of an [`AnnounceRootRequest`] (5 bytes).
pub const MIN_ANNOUNCE_ROOT_REQUEST_BYTES: usize = 1 + MIN_CID_WIRE_LEN;

/// Maximum canonical wire byte length of an [`AnnounceRootRequest`]
/// (259 bytes).
pub const MAX_ANNOUNCE_ROOT_REQUEST_BYTES: usize = 1 + CID_HEADER_LEN + MAX_DIGEST_LEN;

/// Exact canonical wire byte length of an [`AnnounceRootResponse`] (2 bytes:
/// 1-byte wire version + 1-byte accepted boolean).
pub const ANNOUNCE_ROOT_RESPONSE_BYTES: usize = 2;

const HAS_OBJECT_STATUS_ABSENT: u8 = 0x00;
const HAS_OBJECT_STATUS_PRESENT_PARTIAL: u8 = 0x01;
const HAS_OBJECT_STATUS_PRESENT_COMPLETE: u8 = 0x03;

const ANNOUNCE_ROOT_REJECTED: u8 = 0x00;
const ANNOUNCE_ROOT_ACCEPTED: u8 = 0x01;

/// Typed error returned when encoding or decoding canonical peer wire frames.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerWireError {
    /// Request payload exceeded the operation's hard byte ceiling.
    TooLarge {
        /// Actual byte length received.
        actual: usize,
        /// Maximum permitted byte length for this operation.
        limit: usize,
    },
    /// Wire framing version byte is unrecognized.
    UnsupportedVersion {
        /// Raw version byte observed on the wire.
        version: u8,
    },
    /// Wire framing or a CID uses a draft identifier rejected under
    /// [`FormatPolicy::DurableOnly`].
    DraftNotAllowed {
        /// Raw draft identifier byte.
        version: u8,
    },
    /// Request bytes violated canonical framing rules (empty, truncated,
    /// reserved sentinel, invalid CID encoding, or trailing bytes).
    MalformedEncoding {
        /// Static diagnostic describing the framing violation.
        detail: &'static str,
    },
}

impl fmt::Display for PeerWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge { actual, limit } => {
                write!(
                    f,
                    "peer wire request length {actual} exceeds maximum {limit} bytes"
                )
            }
            Self::UnsupportedVersion { version } => {
                write!(f, "unsupported peer wire version 0x{version:02x}")
            }
            Self::DraftNotAllowed { version } => {
                write!(
                    f,
                    "draft identifier 0x{version:02x} rejected under durable format policy"
                )
            }
            Self::MalformedEncoding { detail } => {
                write!(f, "malformed peer wire encoding: {detail}")
            }
        }
    }
}

impl std::error::Error for PeerWireError {}

/// Canonical `GetObject(Cid)` peer wire request (ADR 0006).
///
/// Carries only a bare [`Cid`] — never decryption keys or `ObjectRef`
/// capabilities (ADR 0010).
///
/// Wire layout (`5..=259` bytes):
/// ```text
/// get_object_request := wire_version (u8: public 0x01, draft 0x81) || cid (cid_bytes)
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GetObjectRequest {
    cid: Cid,
}

impl GetObjectRequest {
    /// Construct a `GetObject` request targeting bare `cid`.
    #[must_use]
    pub const fn new(cid: Cid) -> Self {
        Self { cid }
    }

    /// Borrow the requested bare [`Cid`].
    #[must_use]
    pub const fn cid(&self) -> &Cid {
        &self.cid
    }

    /// Consume this request and return the bare [`Cid`].
    #[must_use]
    pub fn into_cid(self) -> Cid {
        self.cid
    }

    /// Encode this request into its canonical Stage 1 draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_get_object_request(self)
    }

    /// Decode and validate a [`GetObjectRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] if `bytes` is oversized, uses an unsupported
    /// version, contains a malformed CID, or has trailing bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_get_object_request(bytes)
    }

    /// Decode and validate a [`GetObjectRequest`] under an explicit
    /// [`FormatPolicy`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_get_object_request_with_policy(bytes, policy)
    }
}

/// Encode a [`GetObjectRequest`] into canonical Stage 1 draft wire bytes:
/// `[PEER_WIRE_VERSION_DRAFT_V1] || cid_bytes`.
#[must_use]
pub fn encode_get_object_request(request: &GetObjectRequest) -> Bytes {
    encode_single_cid_frame(request.cid())
}

/// Select exactly one wire version. Framing a CID does not imply the local
/// client can verify its digest.
///
/// # Errors
///
/// Returns [`PeerWireError`] if the CID mixes profiles.
pub fn encode_get_object_request_with_policy(
    request: &GetObjectRequest,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    match policy {
        FormatPolicy::DurableOnly => {
            request
                .cid
                .validate_public_reference()
                .map_err(get_object_cid_error)?;
            Ok(encode_cid_frame(PEER_WIRE_VERSION_PUBLIC_V1, request.cid()))
        }
        FormatPolicy::AllowDraft => {
            check_draft_object_cid(request.cid())?;
            Ok(encode_get_object_request(request))
        }
    }
}

fn check_draft_object_cid(cid: &Cid) -> Result<(), PeerWireError> {
    if !cid.version().is_draft() || !cid.hash_algorithm().is_draft() {
        return Err(PeerWireError::MalformedEncoding {
            detail: "non-draft CID in draft GetObject request",
        });
    }
    Ok(())
}

fn get_object_cid_error(error: ObjectError) -> PeerWireError {
    match error {
        ObjectError::MalformedEncoding { detail } => PeerWireError::MalformedEncoding { detail },
        ObjectError::DraftNotAllowed { id } => PeerWireError::DraftNotAllowed { version: id },
        ObjectError::UnsupportedCidVersion { version } => PeerWireError::DraftNotAllowed {
            version: version.as_u8(),
        },
        ObjectError::UnsupportedHashAlgorithm { algorithm } => PeerWireError::DraftNotAllowed {
            version: algorithm.as_u8(),
        },
        _ => PeerWireError::MalformedEncoding {
            detail: "invalid CID encoding in GetObject request",
        },
    }
}

/// Decode and validate a canonical [`GetObjectRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] if `bytes` is oversized, empty, uses an
/// unsupported version, has an invalid CID encoding, or has trailing bytes.
pub fn decode_get_object_request(bytes: &[u8]) -> Result<GetObjectRequest, PeerWireError> {
    decode_get_object_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a canonical [`GetObjectRequest`] under `policy`.
///
/// Syntactically valid self-delimiting [`Cid`] values with unfamiliar hash
/// algorithms or CID versions are preserved so hosts can respond with
/// `TransportError::NotFound` rather than `TransportError::Rejected` when they
/// do not hold the requested object.
///
/// # Errors
///
/// - [`PeerWireError::TooLarge`] if `bytes.len() > MAX_GET_OBJECT_REQUEST_BYTES`.
/// - [`PeerWireError::UnsupportedVersion`] or [`PeerWireError::DraftNotAllowed`]
///   if the leading wire version byte is unsupported or disallowed by `policy`.
/// - [`PeerWireError::MalformedEncoding`] on empty input, reserved `0x00`/`0xff`
///   version, invalid/truncated CID encoding, or trailing bytes.
pub fn decode_get_object_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<GetObjectRequest, PeerWireError> {
    let rest = split_read_version(bytes, MAX_GET_OBJECT_REQUEST_BYTES, policy)?;
    let cid = Cid::from_canonical_bytes_with_policy(rest, policy).map_err(get_object_cid_error)?;
    if policy.allows_draft() {
        check_draft_object_cid(&cid)?;
    }
    Ok(GetObjectRequest::new(cid))
}

pub(crate) fn split_read_version(
    bytes: &[u8],
    limit: usize,
    policy: FormatPolicy,
) -> Result<&[u8], PeerWireError> {
    if bytes.len() > limit {
        return Err(PeerWireError::TooLarge {
            actual: bytes.len(),
            limit,
        });
    }
    let (&version, rest) = bytes
        .split_first()
        .ok_or(PeerWireError::MalformedEncoding {
            detail: "empty peer read frame",
        })?;
    match version {
        RESERVED_ZERO | RESERVED_MAX => {
            return Err(PeerWireError::MalformedEncoding {
                detail: "reserved peer wire version",
            });
        }
        PEER_WIRE_VERSION_PUBLIC_V1 if policy == FormatPolicy::DurableOnly => {}
        PEER_WIRE_VERSION_DRAFT_V1 if policy.allows_draft() => {}
        _ if is_draft_id(version) && !policy.allows_draft() => {
            return Err(PeerWireError::DraftNotAllowed { version });
        }
        other => {
            return Err(PeerWireError::UnsupportedVersion { version: other });
        }
    }

    Ok(rest)
}

/// Pass raw stored object bytes through directly as a `GetObject` wire
/// response with zero outer framing (ADR 0006).
#[must_use]
pub const fn encode_get_object_response(raw_object_bytes: Bytes) -> Bytes {
    raw_object_bytes
}

/// Wrap reference-counted raw stored object bytes from `LocalStore` directly
/// as a `GetObject` wire response with zero copy and zero outer framing
/// (ADR 0006).
#[must_use]
pub fn encode_get_object_response_from_arc(raw_object_bytes: Arc<[u8]>) -> Bytes {
    Bytes::from_owner(raw_object_bytes)
}

pub(crate) fn check_wire_version_for_encode(policy: FormatPolicy) -> Result<(), PeerWireError> {
    if !policy.allows_draft() {
        return Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1,
        });
    }
    Ok(())
}

pub(crate) fn split_and_validate_wire_version<'a>(
    bytes: &'a [u8],
    max_len: usize,
    empty_detail: &'static str,
    policy: FormatPolicy,
) -> Result<&'a [u8], PeerWireError> {
    if bytes.len() > max_len {
        return Err(PeerWireError::TooLarge {
            actual: bytes.len(),
            limit: max_len,
        });
    }
    let (&version, rest) = bytes
        .split_first()
        .ok_or(PeerWireError::MalformedEncoding {
            detail: empty_detail,
        })?;
    match version {
        RESERVED_ZERO => Err(PeerWireError::MalformedEncoding {
            detail: "peer wire version 0x00 is reserved",
        }),
        PEER_WIRE_VERSION_DRAFT_V1 => {
            if !policy.allows_draft() {
                Err(PeerWireError::DraftNotAllowed { version })
            } else {
                Ok(rest)
            }
        }
        other => Err(PeerWireError::UnsupportedVersion { version: other }),
    }
}

pub(crate) fn encode_single_cid_frame(cid: &Cid) -> Bytes {
    encode_cid_frame(PEER_WIRE_VERSION_DRAFT_V1, cid)
}

fn encode_cid_frame(version: u8, cid: &Cid) -> Bytes {
    let cid_bytes = cid.as_canonical_bytes();
    let mut buf = Vec::with_capacity(1 + cid_bytes.len());
    buf.push(version);
    buf.extend_from_slice(cid_bytes);
    Bytes::from(buf)
}

pub(crate) fn decode_single_cid_frame(
    bytes: &[u8],
    max_len: usize,
    empty_detail: &'static str,
    invalid_cid_detail: &'static str,
    policy: FormatPolicy,
) -> Result<Cid, PeerWireError> {
    let rest = split_and_validate_wire_version(bytes, max_len, empty_detail, policy)?;
    Cid::from_canonical_bytes(rest).map_err(|err| match err {
        ObjectError::MalformedEncoding { detail } => PeerWireError::MalformedEncoding { detail },
        _ => PeerWireError::MalformedEncoding {
            detail: invalid_cid_detail,
        },
    })
}

/// Canonical Stage 2 `HasObject(Cid)` read-only control-plane request
/// (ADR 0003, ADR 0005, ADR 0006, ADR 0008).
///
/// Carries only a bare [`Cid`] — never decryption keys or `ObjectRef`
/// capabilities (ADR 0010).
///
/// Wire layout (`5..=259` bytes):
/// ```text
/// has_object_request := wire_version (u8 = 0x81) || cid (cid_bytes)
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct HasObjectRequest {
    cid: Cid,
}

impl HasObjectRequest {
    /// Construct a `HasObject` request targeting bare `cid`.
    #[must_use]
    pub const fn new(cid: Cid) -> Self {
        Self { cid }
    }

    /// Borrow the queried bare [`Cid`].
    #[must_use]
    pub const fn cid(&self) -> &Cid {
        &self.cid
    }

    /// Consume this request and return the bare [`Cid`].
    #[must_use]
    pub fn into_cid(self) -> Cid {
        self.cid
    }

    /// Encode this request into canonical Stage 2 draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_has_object_request(self)
    }

    /// Decode and validate a [`HasObjectRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_has_object_request(bytes)
    }

    /// Decode and validate a [`HasObjectRequest`] under an explicit
    /// [`FormatPolicy`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_has_object_request_with_policy(bytes, policy)
    }
}

/// Encode a [`HasObjectRequest`] into canonical draft wire bytes.
#[must_use]
pub fn encode_has_object_request(request: &HasObjectRequest) -> Bytes {
    encode_single_cid_frame(&request.cid)
}

/// Encode a [`HasObjectRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_has_object_request_with_policy(
    request: &HasObjectRequest,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_has_object_request(request))
}

/// Decode and validate a [`HasObjectRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_has_object_request(bytes: &[u8]) -> Result<HasObjectRequest, PeerWireError> {
    decode_has_object_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`HasObjectRequest`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_has_object_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<HasObjectRequest, PeerWireError> {
    let cid = decode_single_cid_frame(
        bytes,
        MAX_HAS_OBJECT_REQUEST_BYTES,
        "HasObject request payload is empty",
        "invalid CID encoding in HasObject request",
        policy,
    )?;
    Ok(HasObjectRequest::new(cid))
}

/// Canonical Stage 2 `HasObject` control-plane response reporting durable
/// (flushed) local presence and link-graph completeness (ADR 0003, ADR 0005).
///
/// Wire layout (`2` bytes):
/// ```text
/// has_object_response := wire_version (u8 = 0x81) || status_flags (u8)
///   0x00 = absent (not durably held)
///   0x01 = durably present, subtree not known complete
///   0x03 = durably present and complete durable copy (all reachable children
///          present, verified, flushed, with known envelope versions)
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct HasObjectResponse {
    present: bool,
    complete_copy: bool,
}

impl HasObjectResponse {
    /// Response indicating the queried object is not durably held locally.
    #[must_use]
    pub const fn absent() -> Self {
        Self {
            present: false,
            complete_copy: false,
        }
    }

    /// Response indicating the queried object itself is durably held locally,
    /// but its reachable link subtree is incomplete or has an unfamiliar
    /// envelope version (ADR 0003).
    #[must_use]
    pub const fn present_partial() -> Self {
        Self {
            present: true,
            complete_copy: false,
        }
    }

    /// Response indicating the queried object and every object reachable via
    /// its visible `links` are durably held, verified, and have recognized
    /// envelope versions (ADR 0003, ADR 0005).
    #[must_use]
    pub const fn present_complete() -> Self {
        Self {
            present: true,
            complete_copy: true,
        }
    }

    /// Construct a validated [`HasObjectResponse`], rejecting the impossible
    /// combination `present == false && complete_copy == true`.
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError::MalformedEncoding`] if `complete_copy` is
    /// `true` while `present` is `false`.
    pub const fn try_new(present: bool, complete_copy: bool) -> Result<Self, PeerWireError> {
        if complete_copy && !present {
            return Err(PeerWireError::MalformedEncoding {
                detail: "HasObject response cannot claim complete_copy when absent",
            });
        }
        Ok(Self {
            present,
            complete_copy,
        })
    }

    /// Return `true` if the peer holds a verified durable copy of the queried
    /// object.
    #[must_use]
    pub const fn is_present(&self) -> bool {
        self.present
    }

    /// Return `true` if the peer holds a verified durable complete copy of the
    /// entire link graph reachable from the queried object.
    #[must_use]
    pub const fn is_complete_copy(&self) -> bool {
        self.complete_copy
    }

    /// Encode this response into canonical 2-byte Stage 2 draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_has_object_response(*self)
    }

    /// Decode and validate a [`HasObjectResponse`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_has_object_response(bytes)
    }

    /// Decode and validate a [`HasObjectResponse`] under an explicit
    /// [`FormatPolicy`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_has_object_response_with_policy(bytes, policy)
    }
}

/// Encode a [`HasObjectResponse`] into canonical 2-byte draft wire bytes.
#[must_use]
pub fn encode_has_object_response(response: HasObjectResponse) -> Bytes {
    let status = match (response.present, response.complete_copy) {
        (false, _) => HAS_OBJECT_STATUS_ABSENT,
        (true, false) => HAS_OBJECT_STATUS_PRESENT_PARTIAL,
        (true, true) => HAS_OBJECT_STATUS_PRESENT_COMPLETE,
    };
    Bytes::copy_from_slice(&[PEER_WIRE_VERSION_DRAFT_V1, status])
}

/// Encode a [`HasObjectResponse`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_has_object_response_with_policy(
    response: HasObjectResponse,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_has_object_response(response))
}

/// Decode and validate a [`HasObjectResponse`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_has_object_response(bytes: &[u8]) -> Result<HasObjectResponse, PeerWireError> {
    decode_has_object_response_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`HasObjectResponse`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_has_object_response_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<HasObjectResponse, PeerWireError> {
    let rest = split_and_validate_wire_version(
        bytes,
        HAS_OBJECT_RESPONSE_BYTES,
        "HasObject response payload is empty",
        policy,
    )?;
    let &[status] = rest else {
        return Err(PeerWireError::MalformedEncoding {
            detail: "HasObject response must contain exactly 1 status byte after version",
        });
    };
    match status {
        HAS_OBJECT_STATUS_ABSENT => Ok(HasObjectResponse::absent()),
        HAS_OBJECT_STATUS_PRESENT_PARTIAL => Ok(HasObjectResponse::present_partial()),
        HAS_OBJECT_STATUS_PRESENT_COMPLETE => Ok(HasObjectResponse::present_complete()),
        _ => Err(PeerWireError::MalformedEncoding {
            detail: "HasObject response contains invalid status flags byte",
        }),
    }
}

/// Canonical Stage 2 `ListRoots` read-only control-plane request.
///
/// Wire layout (`1` byte):
/// ```text
/// list_roots_request := wire_version (u8 = 0x81)
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct ListRootsRequest;

impl ListRootsRequest {
    /// Construct a [`ListRootsRequest`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Encode this request into its canonical 1-byte Stage 2 draft wire frame.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_list_roots_request()
    }

    /// Decode and validate a [`ListRootsRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_list_roots_request(bytes)
    }

    /// Decode and validate a [`ListRootsRequest`] under an explicit
    /// [`FormatPolicy`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_list_roots_request_with_policy(bytes, policy)
    }
}

/// Encode a [`ListRootsRequest`] into its canonical 1-byte draft wire frame.
#[must_use]
pub fn encode_list_roots_request() -> Bytes {
    Bytes::from_static(&[PEER_WIRE_VERSION_DRAFT_V1])
}

/// Encode a [`ListRootsRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_list_roots_request_with_policy(policy: FormatPolicy) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_list_roots_request())
}

/// Decode and validate a [`ListRootsRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_list_roots_request(bytes: &[u8]) -> Result<ListRootsRequest, PeerWireError> {
    decode_list_roots_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`ListRootsRequest`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_list_roots_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<ListRootsRequest, PeerWireError> {
    let rest = split_and_validate_wire_version(
        bytes,
        LIST_ROOTS_REQUEST_BYTES,
        "ListRoots request payload is empty",
        policy,
    )?;
    if !rest.is_empty() {
        return Err(PeerWireError::MalformedEncoding {
            detail: "trailing bytes after ListRoots request",
        });
    }
    Ok(ListRootsRequest)
}

/// Canonical Stage 2 `ListRoots` control-plane response carrying a sorted,
/// duplicate-free list of bare root [`Cid`]s tracked by the responding peer.
///
/// Wire layout (`2..=MAX_LIST_ROOTS_RESPONSE_BYTES` bytes):
/// ```text
/// list_roots_response := wire_version (u8 = 0x81) || uvarint(count) || cid_0 || ... || cid_{count-1}
/// ```
/// Roots are sorted in unsigned-byte lexicographic order of their canonical
/// binary CID encodings with zero duplicates (ADR 0003, ADR 0004).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListRootsResponse {
    roots: Vec<Cid>,
}

impl ListRootsResponse {
    /// Construct an empty [`ListRootsResponse`].
    #[must_use]
    pub const fn empty() -> Self {
        Self { roots: Vec::new() }
    }

    /// Construct a [`ListRootsResponse`] from an already canonically sorted,
    /// duplicate-free list of bare [`Cid`]s within [`MAX_LIST_ROOTS_ENTRIES`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError::MalformedEncoding`] if `roots` is unsorted,
    /// contains duplicates, or exceeds [`MAX_LIST_ROOTS_ENTRIES`].
    pub fn from_canonical(roots: Vec<Cid>) -> Result<Self, PeerWireError> {
        if roots.len() > MAX_LIST_ROOTS_ENTRIES {
            return Err(PeerWireError::MalformedEncoding {
                detail: "ListRoots response root count exceeds MAX_LIST_ROOTS_ENTRIES",
            });
        }
        validate_canonical_links(&roots).map_err(|_| PeerWireError::MalformedEncoding {
            detail: "ListRoots response roots must be canonically sorted and duplicate-free",
        })?;
        Ok(Self { roots })
    }

    /// Sort and deduplicate `roots` into canonical unsigned-byte lexicographic
    /// order, enforcing [`MAX_LIST_ROOTS_ENTRIES`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError::MalformedEncoding`] if the deduplicated count
    /// exceeds [`MAX_LIST_ROOTS_ENTRIES`].
    pub fn canonicalize(roots: impl IntoIterator<Item = Cid>) -> Result<Self, PeerWireError> {
        let canonical = canonicalize_links(roots);
        if canonical.len() > MAX_LIST_ROOTS_ENTRIES {
            return Err(PeerWireError::MalformedEncoding {
                detail: "ListRoots response root count exceeds MAX_LIST_ROOTS_ENTRIES",
            });
        }
        Ok(Self { roots: canonical })
    }

    /// Borrow the canonically sorted bare root [`Cid`] slice.
    #[must_use]
    pub fn roots(&self) -> &[Cid] {
        &self.roots
    }

    /// Consume this response and return the canonically sorted bare root
    /// [`Cid`] vector.
    #[must_use]
    pub fn into_roots(self) -> Vec<Cid> {
        self.roots
    }

    /// Encode this response into canonical Stage 2 draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_list_roots_response(self)
    }

    /// Decode and validate a [`ListRootsResponse`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, canonicality, bound, or
    /// policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_list_roots_response(bytes)
    }

    /// Decode and validate a [`ListRootsResponse`] under an explicit
    /// [`FormatPolicy`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, canonicality, bound, or
    /// policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_list_roots_response_with_policy(bytes, policy)
    }
}

/// Encode a [`ListRootsResponse`] into canonical draft wire bytes.
#[must_use]
pub fn encode_list_roots_response(response: &ListRootsResponse) -> Bytes {
    let count = response.roots.len() as u64;
    let payload_len: usize = response
        .roots
        .iter()
        .map(|cid| cid.as_canonical_bytes().len())
        .sum();
    let mut buf = Vec::with_capacity(1 + uvarint_encoded_len(count) + payload_len);
    buf.push(PEER_WIRE_VERSION_DRAFT_V1);
    encode_uvarint(count, &mut buf);
    for cid in &response.roots {
        buf.extend_from_slice(cid.as_canonical_bytes());
    }
    Bytes::from(buf)
}

/// Encode a [`ListRootsResponse`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_list_roots_response_with_policy(
    response: &ListRootsResponse,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_list_roots_response(response))
}

/// Decode and validate a [`ListRootsResponse`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, canonicality, bound, or policy
/// violation.
pub fn decode_list_roots_response(bytes: &[u8]) -> Result<ListRootsResponse, PeerWireError> {
    decode_list_roots_response_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a [`ListRootsResponse`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on oversized payloads, non-canonical uvarints,
/// root counts exceeding [`MAX_LIST_ROOTS_ENTRIES`], unsorted or duplicate
/// CIDs, invalid CID encodings, or trailing bytes.
pub fn decode_list_roots_response_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<ListRootsResponse, PeerWireError> {
    let rest = split_and_validate_wire_version(
        bytes,
        MAX_LIST_ROOTS_RESPONSE_BYTES,
        "ListRoots response payload is empty",
        policy,
    )?;

    let (count_u64, mut cursor) = decode_uvarint(rest).map_err(|err| match err {
        ObjectError::MalformedEncoding { detail } => PeerWireError::MalformedEncoding { detail },
        _ => PeerWireError::MalformedEncoding {
            detail: "invalid root count uvarint in ListRoots response",
        },
    })?;

    let count = usize::try_from(count_u64).map_err(|_| PeerWireError::MalformedEncoding {
        detail: "ListRoots response root count exceeds platform limits",
    })?;
    if count > MAX_LIST_ROOTS_ENTRIES {
        return Err(PeerWireError::MalformedEncoding {
            detail: "ListRoots response root count exceeds MAX_LIST_ROOTS_ENTRIES",
        });
    }

    let mut roots = Vec::with_capacity(count);
    for _ in 0..count {
        let (cid, remaining) = Cid::decode_prefix(cursor).map_err(|err| match err {
            ObjectError::MalformedEncoding { detail } => {
                PeerWireError::MalformedEncoding { detail }
            }
            _ => PeerWireError::MalformedEncoding {
                detail: "invalid CID encoding in ListRoots response",
            },
        })?;
        roots.push(cid);
        cursor = remaining;
    }

    if !cursor.is_empty() {
        return Err(PeerWireError::MalformedEncoding {
            detail: "trailing bytes after ListRoots response entries",
        });
    }

    ListRootsResponse::from_canonical(roots)
}

/// Canonical Stage 2 `AnnounceRoot(Cid)` advisory control-plane request.
///
/// Carries only a bare [`Cid`] — never decryption keys, object bytes, or
/// storage mutation instructions (ADR 0006, ADR 0010).
///
/// Wire layout (`5..=259` bytes):
/// ```text
/// announce_root_request := wire_version (u8 = 0x81) || root_cid (cid_bytes)
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AnnounceRootRequest {
    root_cid: Cid,
}

impl AnnounceRootRequest {
    /// Construct an `AnnounceRoot` request for bare `root_cid`.
    #[must_use]
    pub const fn new(root_cid: Cid) -> Self {
        Self { root_cid }
    }

    /// Borrow the announced bare root [`Cid`].
    #[must_use]
    pub const fn root_cid(&self) -> &Cid {
        &self.root_cid
    }

    /// Consume this request and return the announced bare root [`Cid`].
    #[must_use]
    pub fn into_root_cid(self) -> Cid {
        self.root_cid
    }

    /// Encode this request into canonical Stage 2 draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_announce_root_request(self)
    }

    /// Decode and validate an [`AnnounceRootRequest`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_announce_root_request(bytes)
    }

    /// Decode and validate an [`AnnounceRootRequest`] under an explicit
    /// [`FormatPolicy`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_announce_root_request_with_policy(bytes, policy)
    }
}

/// Encode an [`AnnounceRootRequest`] into canonical draft wire bytes.
#[must_use]
pub fn encode_announce_root_request(request: &AnnounceRootRequest) -> Bytes {
    encode_single_cid_frame(&request.root_cid)
}

/// Encode an [`AnnounceRootRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_announce_root_request_with_policy(
    request: &AnnounceRootRequest,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_announce_root_request(request))
}

/// Decode and validate an [`AnnounceRootRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_announce_root_request(bytes: &[u8]) -> Result<AnnounceRootRequest, PeerWireError> {
    decode_announce_root_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate an [`AnnounceRootRequest`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_announce_root_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<AnnounceRootRequest, PeerWireError> {
    let cid = decode_single_cid_frame(
        bytes,
        MAX_ANNOUNCE_ROOT_REQUEST_BYTES,
        "AnnounceRoot request payload is empty",
        "invalid CID encoding in AnnounceRoot request",
        policy,
    )?;
    Ok(AnnounceRootRequest::new(cid))
}

/// Canonical Stage 2 `AnnounceRoot` control-plane response acknowledging
/// whether the peer recorded the announced root hint in its bounded in-memory
/// tracked-root table.
///
/// Wire layout (`2` bytes):
/// ```text
/// announce_root_response := wire_version (u8 = 0x81) || accepted (u8: 0x00 | 0x01)
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AnnounceRootResponse {
    accepted: bool,
}

impl AnnounceRootResponse {
    /// Construct an [`AnnounceRootResponse`].
    #[must_use]
    pub const fn new(accepted: bool) -> Self {
        Self { accepted }
    }

    /// Return `true` if the peer accepted (or already tracked) the root hint.
    #[must_use]
    pub const fn accepted(&self) -> bool {
        self.accepted
    }

    /// Encode this response into canonical 2-byte Stage 2 draft wire bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        encode_announce_root_response(*self)
    }

    /// Decode and validate an [`AnnounceRootResponse`] under
    /// [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        decode_announce_root_response(bytes)
    }

    /// Decode and validate an [`AnnounceRootResponse`] under an explicit
    /// [`FormatPolicy`].
    ///
    /// # Errors
    ///
    /// Returns [`PeerWireError`] on any framing, bound, or policy violation.
    pub fn decode_with_policy(bytes: &[u8], policy: FormatPolicy) -> Result<Self, PeerWireError> {
        decode_announce_root_response_with_policy(bytes, policy)
    }
}

/// Encode an [`AnnounceRootResponse`] into canonical 2-byte draft wire bytes.
#[must_use]
pub fn encode_announce_root_response(response: AnnounceRootResponse) -> Bytes {
    let flag = if response.accepted {
        ANNOUNCE_ROOT_ACCEPTED
    } else {
        ANNOUNCE_ROOT_REJECTED
    };
    Bytes::copy_from_slice(&[PEER_WIRE_VERSION_DRAFT_V1, flag])
}

/// Encode an [`AnnounceRootResponse`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` disallows draft
/// versions.
pub fn encode_announce_root_response_with_policy(
    response: AnnounceRootResponse,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    check_wire_version_for_encode(policy)?;
    Ok(encode_announce_root_response(response))
}

/// Decode and validate an [`AnnounceRootResponse`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_announce_root_response(bytes: &[u8]) -> Result<AnnounceRootResponse, PeerWireError> {
    decode_announce_root_response_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate an [`AnnounceRootResponse`] under `policy`.
///
/// # Errors
///
/// Returns [`PeerWireError`] on any framing, bound, or policy violation.
pub fn decode_announce_root_response_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<AnnounceRootResponse, PeerWireError> {
    let rest = split_and_validate_wire_version(
        bytes,
        ANNOUNCE_ROOT_RESPONSE_BYTES,
        "AnnounceRoot response payload is empty",
        policy,
    )?;
    let &[flag] = rest else {
        return Err(PeerWireError::MalformedEncoding {
            detail: "AnnounceRoot response must contain exactly 1 boolean byte after version",
        });
    };
    match flag {
        ANNOUNCE_ROOT_REJECTED => Ok(AnnounceRootResponse::new(false)),
        ANNOUNCE_ROOT_ACCEPTED => Ok(AnnounceRootResponse::new(true)),
        _ => Err(PeerWireError::MalformedEncoding {
            detail: "AnnounceRoot response boolean byte must be 0x00 or 0x01",
        }),
    }
}
