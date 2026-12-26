//! Bounded mutable [`SignedHead`], lexicographic [`HeadPosition`],
//! epoch-pinned [`HeadHash`], and injected-timestamp soft freshness evaluation
//! ([`HeadFreshness`], [`evaluate_head_freshness`]) (ADR 0013).

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;
use core::hash::{Hash, Hasher};

use crate::cid::{Cid, HashAlgorithm, MAX_DIGEST_LEN};
use crate::collection::error::{
    CollectionBoundKind, CollectionBounds, CollectionError, CollectionFormatField,
    CollectionKeyListField,
};
use crate::collection::id::{CollectionId, check_not_sentinel, check_version_id};
use crate::collection::policy::{PublisherSignature, validate_signature_list};
use crate::collection::wire::signed_head_encoded_len;
use crate::id::{FormatPolicy, is_draft_id, is_durable_id};

/// Fixed length in bytes of the [`HeadHash`] binary header
/// (`hash_algorithm || digest_len`).
pub const HEAD_HASH_HEADER_LEN: usize = 2;

/// Minimum canonical binary length of a self-delimiting [`HeadHash`].
pub const MIN_HEAD_HASH_WIRE_LEN: usize = HEAD_HASH_HEADER_LEN + 1;

/// Human-facing soft staleness banner emitted by [`HeadFreshness::Stale`]
/// (ADR 0013).
pub const STALE_HEAD_WARNING_BANNER: &str = "STALE HEAD WARNING";

/// Version identifier for mutable [`SignedHead`] records (ADR 0013).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HeadVersion(u8);

impl HeadVersion {
    /// Unstable Stage 2 draft signed-head version (`0x81`).
    pub const DRAFT_V1: Self = Self(0x81);

    /// Wraps a raw numeric version byte.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric version byte.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns `true` if this identifier lies in the unstable draft namespace.
    #[must_use]
    pub const fn is_draft(self) -> bool {
        is_draft_id(self.0)
    }

    /// Returns `true` if this identifier lies in the frozen durable namespace.
    #[must_use]
    pub const fn is_durable(self) -> bool {
        is_durable_id(self.0)
    }

    /// Returns `true` if this build implements decoding for this version.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::DRAFT_V1)
    }
}

impl fmt::Debug for HeadVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_V1 => f.write_str("HeadVersion::DRAFT_V1"),
            Self(raw) => write!(f, "HeadVersion(0x{raw:02x})"),
        }
    }
}

/// Lexicographic head position `(policy_seq, seq)` used for anti-rollback and
/// sequence-exhaustion recovery (`(k + 1, 1) > (k, u64::MAX)`, ADR 0013).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HeadPosition {
    pub policy_seq: u64,
    pub seq: u64,
}

impl HeadPosition {
    /// Constructs a [`HeadPosition`].
    #[must_use]
    pub const fn new(policy_seq: u64, seq: u64) -> Self {
        Self { policy_seq, seq }
    }
}

impl fmt::Display for HeadPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "({}, {})", self.policy_seq, self.seq)
    }
}

/// Self-describing canonical digest of a [`SignedHead`] body pinned to the
/// active epoch's `HashAlgorithm` (ADR 0013).
#[derive(Clone)]
pub struct HeadHash {
    canonical_bytes: Box<[u8]>,
}

impl HeadHash {
    /// Constructs a validated [`HeadHash`] from `(hash_algorithm, digest)`.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] or
    /// [`CollectionError::BoundsExceeded`].
    pub fn from_parts(
        hash_algorithm: HashAlgorithm,
        digest: &[u8],
    ) -> Result<Self, CollectionError> {
        validate_head_hash_parts(hash_algorithm, digest)?;
        let mut buf = Vec::with_capacity(HEAD_HASH_HEADER_LEN + digest.len());
        buf.push(hash_algorithm.as_u8());
        buf.push(digest.len() as u8);
        buf.extend_from_slice(digest);
        Ok(Self {
            canonical_bytes: buf.into_boxed_slice(),
        })
    }

    /// Parses one self-delimiting [`HeadHash`] prefix from `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] on truncation or invalid parts.
    pub fn decode_prefix(bytes: &[u8]) -> Result<(Self, &[u8]), CollectionError> {
        if bytes.len() < HEAD_HASH_HEADER_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "HeadHash binary encoding shorter than 2-byte header",
            });
        }
        let hash_algorithm = HashAlgorithm::from_u8(bytes[0]);
        let digest_len = usize::from(bytes[1]);
        let expected_len = HEAD_HASH_HEADER_LEN + digest_len;
        if bytes.len() < expected_len {
            return Err(CollectionError::MalformedEncoding {
                detail: "HeadHash binary bytes truncated before declared digest length",
            });
        }
        let hash_bytes = &bytes[..expected_len];
        validate_head_hash_parts(hash_algorithm, &hash_bytes[HEAD_HASH_HEADER_LEN..])?;
        Ok((
            Self {
                canonical_bytes: Box::from(hash_bytes),
            },
            &bytes[expected_len..],
        ))
    }

    /// Parses a standalone canonical binary [`HeadHash`], rejecting trailing bytes.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] on syntax errors or trailing bytes.
    pub fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, CollectionError> {
        let (hash, remaining) = Self::decode_prefix(bytes)?;
        if !remaining.is_empty() {
            return Err(CollectionError::MalformedEncoding {
                detail: "trailing bytes after HeadHash canonical encoding",
            });
        }
        Ok(hash)
    }

    /// Returns the hash algorithm identifier used to compute this digest.
    #[must_use]
    pub fn hash_algorithm(&self) -> HashAlgorithm {
        HashAlgorithm::from_u8(self.canonical_bytes[0])
    }

    /// Returns the raw digest bytes.
    #[must_use]
    pub fn digest(&self) -> &[u8] {
        &self.canonical_bytes[HEAD_HASH_HEADER_LEN..]
    }

    /// Returns the self-delimiting canonical binary encoding.
    #[must_use]
    pub fn as_canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }

    /// Formats the canonical binary encoding as lowercase hexadecimal.
    #[must_use]
    pub fn to_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(self.canonical_bytes.len() * 2);
        for &byte in self.canonical_bytes.as_ref() {
            out.push(HEX[usize::from(byte >> 4)] as char);
            out.push(HEX[usize::from(byte & 0x0F)] as char);
        }
        out
    }
}

impl PartialEq for HeadHash {
    fn eq(&self, other: &Self) -> bool {
        self.canonical_bytes == other.canonical_bytes
    }
}

impl Eq for HeadHash {}

impl PartialOrd for HeadHash {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeadHash {
    fn cmp(&self, other: &Self) -> Ordering {
        self.canonical_bytes
            .as_ref()
            .cmp(other.canonical_bytes.as_ref())
    }
}

impl Hash for HeadHash {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical_bytes.hash(state);
    }
}

impl fmt::Display for HeadHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.canonical_bytes.as_ref() {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for HeadHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeadHash")
            .field("hash_algorithm", &self.hash_algorithm())
            .field("hex", &self.to_hex())
            .finish()
    }
}

/// Parameters for constructing a [`SignedHead`].
#[derive(Clone, Debug)]
pub struct SignedHeadParams {
    pub head_version: HeadVersion,
    pub collection_id: CollectionId,
    pub policy_seq: u64,
    pub policy_cid: Cid,
    pub seq: u64,
    pub target_cid: Cid,
    pub prev_head_hash: Option<HeadHash>,
    pub history_index: Option<Cid>,
    pub issued_at: Option<u64>,
    pub valid_until: Option<u64>,
    pub publisher_signatures: Vec<PublisherSignature>,
}

/// Bounded mutable [`SignedHead`] record advancing a living collection tip
/// (ADR 0013).
///
/// Carries strictly bare [`Cid`] values (`policy_cid`, `target_cid`, optional
/// `history_index`) — zero `ObjectKey` or `ObjectRef` bytes on the wire.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedHead {
    head_version: HeadVersion,
    collection_id: CollectionId,
    policy_seq: u64,
    policy_cid: Cid,
    seq: u64,
    target_cid: Cid,
    prev_head_hash: Option<HeadHash>,
    history_index: Option<Cid>,
    issued_at: Option<u64>,
    valid_until: Option<u64>,
    publisher_signatures: Vec<PublisherSignature>,
}

impl SignedHead {
    /// Constructs and validates a [`SignedHead`] against `bounds` and `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] if `head_version` is unsupported, `seq == 0`,
    /// `valid_until` violates timestamp consistency (`issued_at` required and
    /// `valid_until >= issued_at`), or `publisher_signatures` is empty,
    /// oversized, unsorted, or contains duplicate signer keys.
    pub fn new(
        params: SignedHeadParams,
        bounds: &CollectionBounds,
        policy: FormatPolicy,
    ) -> Result<Self, CollectionError> {
        let head = Self {
            head_version: params.head_version,
            collection_id: params.collection_id,
            policy_seq: params.policy_seq,
            policy_cid: params.policy_cid,
            seq: params.seq,
            target_cid: params.target_cid,
            prev_head_hash: params.prev_head_hash,
            history_index: params.history_index,
            issued_at: params.issued_at,
            valid_until: params.valid_until,
            publisher_signatures: params.publisher_signatures,
        };
        head.validate(bounds, policy)?;
        Ok(head)
    }

    /// Re-validates structural invariants on this [`SignedHead`] (clock-free).
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] on any invariant violation.
    pub fn validate(
        &self,
        bounds: &CollectionBounds,
        policy: FormatPolicy,
    ) -> Result<(), CollectionError> {
        bounds.validate()?;
        check_head_version_supported(self.head_version, policy)?;
        if self.seq == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "SignedHead.seq must be at least 1",
            });
        }
        match (self.issued_at, self.valid_until) {
            (None, Some(_)) => {
                return Err(CollectionError::MalformedEncoding {
                    detail: "SignedHead.valid_until requires issued_at to be present",
                });
            }
            (Some(issued), Some(until)) if until < issued => {
                return Err(CollectionError::MalformedEncoding {
                    detail: "SignedHead.valid_until must be >= issued_at",
                });
            }
            _ => {}
        }
        validate_signature_list(
            &self.publisher_signatures,
            bounds.max_publisher_keys,
            bounds,
            CollectionKeyListField::PublisherSignatures,
            CollectionBoundKind::PublisherKeys,
            |s| s.public_key.as_bytes(),
            |s| s.signature.as_bytes(),
        )?;
        let encoded_len = signed_head_encoded_len(self).ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::SignedHeadBytes,
            actual: usize::MAX,
            limit: bounds.max_signed_head_bytes,
        })?;
        if encoded_len > bounds.max_signed_head_bytes {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::SignedHeadBytes,
                actual: encoded_len,
                limit: bounds.max_signed_head_bytes,
            });
        }
        Ok(())
    }

    /// Returns the head record version.
    #[must_use]
    pub const fn head_version(&self) -> HeadVersion {
        self.head_version
    }

    /// Returns the domain-bound `CollectionId`.
    #[must_use]
    pub const fn collection_id(&self) -> &CollectionId {
        &self.collection_id
    }

    /// Returns the active `PolicyRecord` epoch sequence.
    #[must_use]
    pub const fn policy_seq(&self) -> u64 {
        self.policy_seq
    }

    /// Returns the canonical `Cid(PolicyRecord(policy_seq))`.
    #[must_use]
    pub const fn policy_cid(&self) -> &Cid {
        &self.policy_cid
    }

    /// Returns the epoch-local head sequence (`>= 1`).
    #[must_use]
    pub const fn seq(&self) -> u64 {
        self.seq
    }

    /// Returns the lexicographic head position `(policy_seq, seq)`.
    #[must_use]
    pub const fn position(&self) -> HeadPosition {
        HeadPosition::new(self.policy_seq, self.seq)
    }

    /// Returns the bare target CID (`Cid(C_i)` or `Cid(E_i)`; zero key bytes).
    #[must_use]
    pub const fn target_cid(&self) -> &Cid {
        &self.target_cid
    }

    /// Returns the optional epoch-pinned audit hash of the prior clean head.
    #[must_use]
    pub const fn prev_head_hash(&self) -> Option<&HeadHash> {
        self.prev_head_hash.as_ref()
    }

    /// Returns the optional bare `HistoryIndex` CID for blind archival hosts.
    #[must_use]
    pub const fn history_index(&self) -> Option<&Cid> {
        self.history_index.as_ref()
    }

    /// Returns the optional advisory UTC issuance timestamp (seconds since epoch).
    #[must_use]
    pub const fn issued_at(&self) -> Option<u64> {
        self.issued_at
    }

    /// Returns the optional soft freshness deadline (seconds since epoch).
    #[must_use]
    pub const fn valid_until(&self) -> Option<u64> {
        self.valid_until
    }

    /// Returns the canonically sorted, distinct-signer publisher signatures.
    #[must_use]
    pub fn publisher_signatures(&self) -> &[PublisherSignature] {
        &self.publisher_signatures
    }

    /// Evaluates soft freshness against an explicitly injected UTC Unix
    /// timestamp without invalidating cryptographic verification (ADR 0013).
    #[must_use]
    pub const fn evaluate_freshness(&self, now_unix_secs: u64) -> HeadFreshness {
        evaluate_head_freshness(self, now_unix_secs)
    }
}

/// Soft freshness classification returned by [`evaluate_head_freshness`]
/// (ADR 0013).
///
/// Staleness surfaces an unmistakable `STALE HEAD WARNING` (detecting freeze
/// attacks on active collections) without ever invalidating cryptographic
/// verification or bricking offline archival reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum HeadFreshness {
    /// `valid_until == None`; no freshness deadline was declared.
    Unbounded,
    /// `now_unix_secs <= valid_until`; head is within its freshness window.
    Fresh {
        valid_until: u64,
        remaining_secs: u64,
    },
    /// `now_unix_secs > valid_until`; soft `STALE HEAD WARNING` (cannot locally
    /// distinguish a freeze attack from publisher inactivity).
    Stale { valid_until: u64, overdue_secs: u64 },
}

impl HeadFreshness {
    /// Returns `true` when `now_unix_secs > valid_until`.
    #[must_use]
    pub const fn is_stale(self) -> bool {
        matches!(self, Self::Stale { .. })
    }

    /// Returns `true` when the head is fresh or unbounded.
    #[must_use]
    pub const fn is_fresh_or_unbounded(self) -> bool {
        !self.is_stale()
    }

    /// Returns `Some("STALE HEAD WARNING")` when stale, or `None` otherwise.
    #[must_use]
    pub const fn warning_banner(self) -> Option<&'static str> {
        match self {
            Self::Stale { .. } => Some(STALE_HEAD_WARNING_BANNER),
            Self::Unbounded | Self::Fresh { .. } => None,
        }
    }
}

impl fmt::Display for HeadFreshness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Unbounded => f.write_str("unbounded (no valid_until deadline)"),
            Self::Fresh {
                valid_until,
                remaining_secs,
            } => write!(
                f,
                "fresh (valid_until={valid_until}, remaining_secs={remaining_secs})"
            ),
            Self::Stale {
                valid_until,
                overdue_secs,
            } => write!(
                f,
                "{STALE_HEAD_WARNING_BANNER}: head expired at {valid_until} ({overdue_secs}s overdue; freeze attack or inactive publisher)"
            ),
        }
    }
}

/// Evaluates soft freshness of `head` using an explicitly injected timestamp
/// `now_unix_secs` (zero wall-clock access, ADR 0004, ADR 0005, ADR 0013).
///
/// Surfaces [`HeadFreshness::Stale`] (`STALE HEAD WARNING`) strictly when
/// `now_unix_secs > valid_until` while leaving cryptographic verification intact.
#[must_use]
pub const fn evaluate_head_freshness(head: &SignedHead, now_unix_secs: u64) -> HeadFreshness {
    match head.valid_until {
        None => HeadFreshness::Unbounded,
        Some(valid_until) => {
            if now_unix_secs > valid_until {
                HeadFreshness::Stale {
                    valid_until,
                    overdue_secs: now_unix_secs - valid_until,
                }
            } else {
                HeadFreshness::Fresh {
                    valid_until,
                    remaining_secs: valid_until - now_unix_secs,
                }
            }
        }
    }
}

pub(crate) const fn check_head_version_supported(
    version: HeadVersion,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    check_version_id(
        CollectionFormatField::HeadVersion,
        version.as_u8(),
        version.is_supported(),
        version.is_draft(),
        "head_version 0x00 or 0xFF is reserved",
        policy,
    )
}

fn validate_head_hash_parts(
    hash_algorithm: HashAlgorithm,
    digest: &[u8],
) -> Result<(), CollectionError> {
    check_not_sentinel(
        hash_algorithm.as_u8(),
        "HeadHash hash algorithm 0x00 or 0xFF is reserved",
    )?;
    if digest.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "HeadHash digest must not be empty",
        });
    }
    if digest.len() > MAX_DIGEST_LEN {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::DigestBytes,
            actual: digest.len(),
            limit: MAX_DIGEST_LEN,
        });
    }
    if hash_algorithm
        .digest_len()
        .is_some_and(|expected| digest.len() != expected)
    {
        return Err(CollectionError::MalformedEncoding {
            detail: "HeadHash digest length does not match hash algorithm canonical length",
        });
    }
    Ok(())
}
