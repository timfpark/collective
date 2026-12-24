//! Canonical Stage 1 peer wire request/response codecs and operation
//! identifiers (ADR 0004, ADR 0006, ADR 0009).
//!
//! Every peer request uses an explicit, definite-length canonical byte
//! encoding — never derived serialization traits. For `GetObject`, the
//! response body carries the **raw unverified object bytes directly** without
//! redundant outer framing (ADR 0006).

use std::fmt;
use std::sync::Arc;

use collective_object::{
    CID_HEADER_LEN, Cid, FormatPolicy, MAX_DIGEST_LEN, MIN_CID_WIRE_LEN, ObjectError, RESERVED_ZERO,
};
use collective_transport::{Bytes, OperationId};

/// Canonical [`OperationId`] for Stage 1 single-object retrieval
/// (`GetObject(Cid)`).
pub const OP_GET_OBJECT: OperationId = OperationId::from_static("v1.object.get");

/// Unstable Stage 1 draft peer wire framing version (`0x80..=0xFE` draft
/// namespace per ADR 0009; rejected under [`FormatPolicy::DurableOnly`]).
pub const PEER_WIRE_VERSION_DRAFT_V1: u8 = 0x81;

/// Minimum canonical wire byte length of a [`GetObjectRequest`]:
/// 1-byte wire version + [`MIN_CID_WIRE_LEN`] (4 bytes).
pub const MIN_GET_OBJECT_REQUEST_BYTES: usize = 1 + MIN_CID_WIRE_LEN;

/// Maximum canonical wire byte length of a [`GetObjectRequest`]:
/// 1-byte wire version + [`CID_HEADER_LEN`] (3 bytes) + [`MAX_DIGEST_LEN`]
/// (255 bytes) = 259 bytes.
pub const MAX_GET_OBJECT_REQUEST_BYTES: usize = 1 + CID_HEADER_LEN + MAX_DIGEST_LEN;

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
    /// Wire framing uses an unstable draft version rejected under
    /// [`FormatPolicy::DurableOnly`].
    DraftNotAllowed {
        /// Raw draft version byte.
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
                    "draft peer wire version 0x{version:02x} rejected under durable format policy"
                )
            }
            Self::MalformedEncoding { detail } => {
                write!(f, "malformed peer wire encoding: {detail}")
            }
        }
    }
}

impl std::error::Error for PeerWireError {}

/// Canonical Stage 1 `GetObject(Cid)` peer wire request (ADR 0006).
///
/// Carries only a bare [`Cid`] — never decryption keys or `ObjectRef`
/// capabilities (ADR 0010).
///
/// Wire layout (`5..=259` bytes):
/// ```text
/// get_object_request := wire_version (u8 = 0x81) || cid (cid_bytes)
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
    let cid_bytes = request.cid.as_canonical_bytes();
    let mut buf = Vec::with_capacity(1 + cid_bytes.len());
    buf.push(PEER_WIRE_VERSION_DRAFT_V1);
    buf.extend_from_slice(cid_bytes);
    Bytes::from(buf)
}

/// Encode a [`GetObjectRequest`] under an explicit [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`PeerWireError::DraftNotAllowed`] when `policy` is
/// [`FormatPolicy::DurableOnly`].
pub fn encode_get_object_request_with_policy(
    request: &GetObjectRequest,
    policy: FormatPolicy,
) -> Result<Bytes, PeerWireError> {
    if !policy.allows_draft() {
        return Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1,
        });
    }
    Ok(encode_get_object_request(request))
}

/// Decode and validate a canonical Stage 1 [`GetObjectRequest`] under
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`PeerWireError`] if `bytes` is oversized, empty, uses an
/// unsupported version, has an invalid CID encoding, or has trailing bytes.
pub fn decode_get_object_request(bytes: &[u8]) -> Result<GetObjectRequest, PeerWireError> {
    decode_get_object_request_with_policy(bytes, FormatPolicy::AllowDraft)
}

/// Decode and validate a canonical Stage 1 [`GetObjectRequest`] under `policy`.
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
/// - [`PeerWireError::MalformedEncoding`] on empty input, reserved `0x00`
///   version, invalid/truncated CID encoding, or trailing bytes.
pub fn decode_get_object_request_with_policy(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<GetObjectRequest, PeerWireError> {
    if bytes.len() > MAX_GET_OBJECT_REQUEST_BYTES {
        return Err(PeerWireError::TooLarge {
            actual: bytes.len(),
            limit: MAX_GET_OBJECT_REQUEST_BYTES,
        });
    }
    let (&version, rest) = bytes
        .split_first()
        .ok_or(PeerWireError::MalformedEncoding {
            detail: "GetObject request payload is empty",
        })?;
    match version {
        RESERVED_ZERO => {
            return Err(PeerWireError::MalformedEncoding {
                detail: "peer wire version 0x00 is reserved",
            });
        }
        PEER_WIRE_VERSION_DRAFT_V1 => {
            if !policy.allows_draft() {
                return Err(PeerWireError::DraftNotAllowed { version });
            }
        }
        other => {
            return Err(PeerWireError::UnsupportedVersion { version: other });
        }
    }

    let cid = Cid::from_canonical_bytes(rest).map_err(|err| match err {
        ObjectError::MalformedEncoding { detail } => PeerWireError::MalformedEncoding { detail },
        _ => PeerWireError::MalformedEncoding {
            detail: "invalid CID encoding in GetObject request",
        },
    })?;
    Ok(GetObjectRequest::new(cid))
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
