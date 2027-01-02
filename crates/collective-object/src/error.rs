//! Typed error hierarchy, fault attribution, and normative format bounds.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;

use crate::cid::{Cid, CidVersion, HashAlgorithm};
use crate::envelope::EnvelopeVersion;
use crate::id::FormatPolicy;

/// Normative format bounds enforced against untrusted object inputs (ADR 0004, ADR 0009).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ObjectBounds {
    /// Maximum raw encoded object length in bytes.
    pub max_raw_object_bytes: usize,
    /// Maximum number of visible child links in an object envelope.
    pub max_links: usize,
    /// Maximum decompressed payload size in bytes.
    pub max_decompressed_bytes: usize,
}

impl ObjectBounds {
    /// Frozen public-object-v1 ceilings. The entity budget also subtracts
    /// the actual link list and its count from the raw byte budget.
    pub const PUBLIC_V1: Self = Self {
        max_raw_object_bytes: 4_194_304,
        max_links: 4_096,
        max_decompressed_bytes: 4_194_298,
    };

    /// Stage 1 draft default bounds for in-memory simulation and validation.
    pub const DRAFT_DEFAULT: Self = Self {
        max_raw_object_bytes: 4 * 1024 * 1024,
        max_links: 4_096,
        max_decompressed_bytes: 16 * 1024 * 1024,
    };

    pub(crate) fn link_count(
        &self,
        count: u64,
        policy: FormatPolicy,
    ) -> Result<usize, ObjectError> {
        check_bound(
            count,
            BoundKind::LinkCount,
            self.max_links,
            Self::PUBLIC_V1.max_links,
            policy,
        )
    }

    pub(crate) fn check_encoded_size(
        &self,
        len: usize,
        policy: FormatPolicy,
    ) -> Result<(), ObjectError> {
        check_bound(
            len as u64,
            BoundKind::RawObjectBytes,
            self.max_raw_object_bytes,
            Self::PUBLIC_V1.max_raw_object_bytes,
            policy,
        )?;
        Ok(())
    }

    pub(crate) fn check_entity_size(
        &self,
        len: usize,
        header_bytes: usize,
        policy: FormatPolicy,
    ) -> Result<(), ObjectError> {
        check_bound(
            len as u64,
            BoundKind::DecompressedBytes,
            self.max_decompressed_bytes,
            Self::PUBLIC_V1
                .max_raw_object_bytes
                .saturating_sub(header_bytes)
                .min(Self::PUBLIC_V1.max_decompressed_bytes),
            policy,
        )?;
        Ok(())
    }
}

// A caller can spend less than the frozen limit, but cannot relax it or
// turn a local resource decision into a format violation.
pub(crate) fn check_bound(
    value: u64,
    kind: BoundKind,
    configured: usize,
    frozen: usize,
    policy: FormatPolicy,
) -> Result<usize, ObjectError> {
    let limit = if policy.allows_draft() {
        configured
    } else {
        frozen
    };
    if value > limit as u64 {
        return Err(ObjectError::BoundsExceeded {
            kind,
            actual: usize::try_from(value).unwrap_or(usize::MAX),
            limit,
        });
    }
    let actual = value as usize;
    if actual > configured {
        return Err(ObjectError::ResourceLimit {
            kind,
            actual,
            limit: configured,
        });
    }
    Ok(actual)
}

/// Fault classification distinguishing peer transport faults from post-CID writer
/// or reader faults (ADR 0006, ADR 0009).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FaultAttribution {
    /// Step 1 failure on unverified raw bytes: either the raw byte length
    /// exceeded the normative raw-object bound before hashing
    /// ([`ObjectError::RawObjectTooLarge`]) or the recomputed cryptographic
    /// digest did not match the expected CID ([`ObjectError::CidMismatch`]).
    /// The serving peer delivered invalid or mismatched bytes.
    Peer,
    /// This node cannot verify the CID because its version or hash is unsupported
    /// or a local limit stopped hashing. Neither peer nor writer fault is established.
    Unverifiable,
    /// Raw bytes passed Step 1 CID verification, so the serving peer delivered
    /// exact requested bytes. Failure implicates the object writer, format
    /// support, or caller credentials — never the serving peer.
    PostCid,
}

/// Reason a link list failed canonical ordering validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LinkOrderViolation {
    /// Two adjacent links appeared out of unsigned-byte lexicographic order.
    Unsorted,
    /// Two adjacent links held the exact same canonical CID bytes.
    Duplicate,
}

impl fmt::Display for LinkOrderViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsorted => f.write_str("unsorted"),
            Self::Duplicate => f.write_str("duplicate"),
        }
    }
}

/// Specific normative bound that was exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BoundKind {
    /// Raw object byte length exceeded the normative ceiling.
    RawObjectBytes,
    /// Visible or subgroup link count exceeded the normative ceiling.
    LinkCount,
    /// Decompressed payload length exceeded the normative ceiling.
    DecompressedBytes,
    /// Access-envelope nesting depth exceeded the ADR 0010 cap of 2.
    AccessEnvelopeDepth,
    /// CID digest length exceeded the canonical byte representation bound.
    DigestBytes,
    /// Symmetric object key length exceeded the supported key bound.
    KeyBytes,
    /// Commit parent count exceeded `max_commit_parents` (ADR 0013).
    CommitParents,
    /// Commit UTF-8 message byte length exceeded `max_commit_message_bytes` (ADR 0013).
    CommitMessageBytes,
    /// Commit advisory author label UTF-8 byte length exceeded `max_author_label_bytes` (ADR 0013).
    CommitAuthorLabelBytes,
    /// Commit signed author public key byte length exceeded `max_author_public_key_bytes` (ADR 0013).
    CommitAuthorPublicKeyBytes,
    /// Commit signed author signature byte length exceeded `max_author_signature_bytes` (ADR 0013).
    CommitAuthorSignatureBytes,
    /// HistoryIndex entry count exceeded `max_history_index_entries` (ADR 0013).
    HistoryIndexEntries,
}

impl fmt::Display for BoundKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RawObjectBytes => f.write_str("raw object bytes"),
            Self::LinkCount => f.write_str("link count"),
            Self::DecompressedBytes => f.write_str("decompressed payload bytes"),
            Self::AccessEnvelopeDepth => f.write_str("access envelope nesting depth"),
            Self::DigestBytes => f.write_str("CID digest bytes"),
            Self::KeyBytes => f.write_str("object key bytes"),
            Self::CommitParents => f.write_str("commit parent count"),
            Self::CommitMessageBytes => f.write_str("commit message bytes"),
            Self::CommitAuthorLabelBytes => f.write_str("commit author label bytes"),
            Self::CommitAuthorPublicKeyBytes => f.write_str("commit author public key bytes"),
            Self::CommitAuthorSignatureBytes => f.write_str("commit author signature bytes"),
            Self::HistoryIndexEntries => f.write_str("history index entry count"),
        }
    }
}

/// Payload codec slot that failed validation (ADR 0009).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CodecStage {
    /// The `payload_codec_version` header field.
    PayloadCodecVersion,
    /// The required serialization stage slot.
    Serialization,
    /// The optional compression stage slot.
    Compression,
    /// The optional key-committing AEAD encryption stage slot.
    Encryption,
}

impl fmt::Display for CodecStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PayloadCodecVersion => f.write_str("payload codec version"),
            Self::Serialization => f.write_str("serialization stage"),
            Self::Compression => f.write_str("compression stage"),
            Self::Encryption => f.write_str("encryption stage"),
        }
    }
}

/// Why a declared payload codec identifier was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UnsupportedCodecReason {
    /// This reader does not recognize or implement the identifier.
    Unknown,
    /// The identifier is in the unstable/draft namespace and rejected by durable readers.
    DraftNotAllowed,
}

/// The verified object and complete identity that a reader could not interpret.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsupportedSchema {
    pub cid: Cid,
    pub namespace_uuid: [u8; 16],
    pub entity_type: Box<str>,
    pub schema_version: u64,
}

/// Typed errors across CID verification, envelope validation, codec checking,
/// access control, and link verification (ADRs 0002, 0003, 0009, 0010).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectError {
    /// Step 1 peer fault: recomputed hash of raw bytes did not match expected CID.
    CidMismatch { expected: Cid, actual: Cid },

    /// Step 1 peer fault: unverified raw bytes exceeded the normative raw-object
    /// byte ceiling before CID hashing could run (ADR 0006, ADR 0009).
    RawObjectTooLarge { actual: usize, limit: usize },

    /// Step 1 unverifiable CID: CID version is unknown or disallowed by policy.
    UnsupportedCidVersion { version: CidVersion },

    /// Step 1 unverifiable CID: hash algorithm is unknown or disallowed by policy.
    UnsupportedHashAlgorithm { algorithm: HashAlgorithm },

    /// Step 2 post-CID fault: intact bytes use an unfamiliar or disallowed
    /// envelope version (unknown children — never treated as empty links).
    UnknownEnvelopeVersion { version: EnvelopeVersion },

    /// A CID embedded in a public object uses a draft version or hash.
    DraftNotAllowed { id: u8 },

    /// Step 2 post-CID fault: visible or subgroup links are not strictly sorted
    /// and duplicate-free in canonical unsigned-byte lexicographic CID order.
    UnsortedOrDuplicateLinks {
        index: usize,
        kind: LinkOrderViolation,
    },

    /// Post-CID or structural normative size, count, or nesting bound exceeded.
    BoundsExceeded {
        kind: BoundKind,
        actual: usize,
        limit: usize,
    },

    /// The object fits the frozen format but exceeds a tighter local budget.
    ResourceLimit {
        kind: BoundKind,
        actual: usize,
        limit: usize,
    },

    /// Step 3 post-CID fault: payload codec version or stage identifier is
    /// unrecognized or disallowed under the active format policy.
    UnsupportedCodec {
        stage: CodecStage,
        id: u8,
        reason: UnsupportedCodecReason,
    },

    /// Step 4 post-CID fault: object declares encryption but no decryption key
    /// was supplied by the caller.
    MissingPermission,

    /// Step 4 post-CID fault: caller supplied or expected a decryption key
    /// (`ObjectRef::Keyed`) for an object whose codec declares `encryption = none`
    /// (confidentiality downgrade rejected per ADR 0009 and ADR 0010).
    ReferenceCodecMismatch,

    /// Step 4 post-CID fault: key-committing AEAD decryption or authentication
    /// failed on hash-verified bytes (wrong key or writer header/ciphertext fault).
    DecryptionFailed,

    /// Step 5 post-CID fault: compressed payload stream could not be decoded.
    DecompressionFailed,

    /// Canonical encoding or structural invariant violation on intact bytes.
    MalformedEncoding { detail: &'static str },

    /// Step 6: intact namespaced entity with no matching decoder (ADR 0016).
    UnsupportedSchema(Box<UnsupportedSchema>),

    /// A recognized, well-formed entity was opened in the wrong role.
    WrongEntityType,

    /// Step 6 post-CID fault: decoded entity's required child references disagree
    /// with the object envelope's visible `links`.
    LinkMismatch { missing: Vec<Cid>, extra: Vec<Cid> },

    /// Post-CID / write-side security fault: an unencrypted object payload
    /// (`encryption = none`) attempted to carry symmetric decryption key bytes
    /// (such as `ObjectRef::Keyed` or `CommitParentRef::Keyed`), violating
    /// ADR 0010, ADR 0012, and ADR 0013 zero-key-leak invariants.
    KeyInPlaintext,

    /// Post-CID fault: cryptographic signature verification failed over a
    /// canonical domain-separated transcript (such as `CommitAuthor::Signed`
    /// per ADR 0013).
    InvalidSignature,
}

impl ObjectError {
    /// Classifies fault attribution per ADR 0006 and ADR 0009.
    ///
    /// Step 1 rejections on unverified raw bytes ([`ObjectError::CidMismatch`]
    /// and [`ObjectError::RawObjectTooLarge`]) blame the serving peer. Every
    /// failure after raw-byte CID verification succeeds implicates the writer,
    /// format support, or caller credentials — never the peer that served the
    /// verified bytes.
    #[must_use]
    pub const fn fault_attribution(&self) -> FaultAttribution {
        match self {
            Self::CidMismatch { .. } | Self::RawObjectTooLarge { .. } => FaultAttribution::Peer,
            Self::UnsupportedCidVersion { .. }
            | Self::UnsupportedHashAlgorithm { .. }
            | Self::ResourceLimit {
                kind: BoundKind::RawObjectBytes,
                ..
            } => FaultAttribution::Unverifiable,
            Self::UnknownEnvelopeVersion { .. }
            | Self::DraftNotAllowed { .. }
            | Self::UnsortedOrDuplicateLinks { .. }
            | Self::BoundsExceeded { .. }
            | Self::ResourceLimit { .. }
            | Self::UnsupportedCodec { .. }
            | Self::MissingPermission
            | Self::ReferenceCodecMismatch
            | Self::DecryptionFailed
            | Self::DecompressionFailed
            | Self::MalformedEncoding { .. }
            | Self::UnsupportedSchema(_)
            | Self::WrongEntityType
            | Self::LinkMismatch { .. }
            | Self::KeyInPlaintext
            | Self::InvalidSignature => FaultAttribution::PostCid,
        }
    }

    /// Returns `true` if this error is a Step 1 serving-peer fault
    /// ([`ObjectError::CidMismatch`] or [`ObjectError::RawObjectTooLarge`]).
    #[must_use]
    pub const fn is_peer_fault(&self) -> bool {
        matches!(self.fault_attribution(), FaultAttribution::Peer)
    }

    /// Returns `true` if this error occurred after CID verification succeeded.
    #[must_use]
    pub const fn is_post_cid_fault(&self) -> bool {
        matches!(self.fault_attribution(), FaultAttribution::PostCid)
    }
}

impl fmt::Display for ObjectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CidMismatch { expected, actual } => {
                write!(f, "CID mismatch: expected {expected}, computed {actual}")
            }
            Self::RawObjectTooLarge { actual, limit } => {
                write!(
                    f,
                    "raw object bytes exceed normative bound before CID verification: {actual} > {limit}"
                )
            }
            Self::UnsupportedCidVersion { version } => {
                write!(f, "unsupported CID version 0x{:02x}", version.as_u8())
            }
            Self::UnsupportedHashAlgorithm { algorithm } => {
                write!(f, "unsupported hash algorithm 0x{:02x}", algorithm.as_u8())
            }
            Self::UnknownEnvelopeVersion { version } => {
                write!(
                    f,
                    "unknown object envelope version 0x{:02x} (intact bytes, unknown children)",
                    version.as_u8()
                )
            }
            Self::DraftNotAllowed { id } => {
                write!(f, "draft identifier 0x{id:02x} in a durable reference")
            }
            Self::UnsortedOrDuplicateLinks { index, kind } => {
                write!(f, "non-canonical link list ({kind} link at index {index})")
            }
            Self::BoundsExceeded {
                kind,
                actual,
                limit,
            } => {
                write!(f, "{kind} bound exceeded: {actual} > {limit}")
            }
            Self::ResourceLimit {
                kind,
                actual,
                limit,
            } => {
                write!(f, "local {kind} limit exceeded: {actual} > {limit}")
            }
            Self::UnsupportedCodec { stage, id, reason } => match reason {
                UnsupportedCodecReason::Unknown => {
                    write!(f, "unsupported {stage} identifier 0x{id:02x}")
                }
                UnsupportedCodecReason::DraftNotAllowed => {
                    write!(
                        f,
                        "draft {stage} identifier 0x{id:02x} rejected under durable reader policy"
                    )
                }
            },
            Self::MissingPermission => {
                f.write_str("missing permission: decryption key required for encrypted object")
            }
            Self::ReferenceCodecMismatch => f.write_str(
                "reference/codec mismatch: keyed reference points to unencrypted object",
            ),
            Self::DecryptionFailed => {
                f.write_str("decryption failed: AEAD tag or key commitment verification failed")
            }
            Self::DecompressionFailed => f.write_str("decompression failed on compressed payload"),
            Self::MalformedEncoding { detail } => write!(f, "malformed encoding: {detail}"),
            Self::UnsupportedSchema(schema) => write!(
                f,
                "unsupported schema for {}: {:032x}/{} v{}",
                schema.cid,
                u128::from_be_bytes(schema.namespace_uuid),
                schema.entity_type,
                schema.schema_version,
            ),
            Self::WrongEntityType => f.write_str("known entity in the wrong role"),
            Self::LinkMismatch { missing, extra } => {
                write!(
                    f,
                    "link mismatch: {} missing link(s), {} extra link(s)",
                    missing.len(),
                    extra.len()
                )
            }
            Self::KeyInPlaintext => f.write_str(
                "key in plaintext: unencrypted object payload must not carry decryption keys",
            ),
            Self::InvalidSignature => {
                f.write_str("invalid signature: cryptographic signature verification failed")
            }
        }
    }
}

impl core::error::Error for ObjectError {}
