//! Typed error hierarchy, normative bounds, and fault attribution for ADR 0013
//! living collection identifiers, policy chains, endorsements, and signed heads
//! (`spec/formats/draft-collection-v0.md`).

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;

use crate::cid::Cid;
use crate::collection::head::HeadPosition;
use crate::collection::id::{CollectionId, PolicySchema};
use crate::error::LinkOrderViolation;

/// Minimum wire byte length of a domain-separated collection protocol record
/// header (`COLLECTION_RECORD_DOMAIN_MAGIC (8) + record_kind (1) + version (1)`).
pub const COLLECTION_RECORD_HEADER_LEN: usize = 10;

/// Three-way fault classification for collection policy-chain and signed-head
/// verification (ADR 0009, ADR 0012, ADR 0013).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CollectionFaultAttribution {
    /// Raw-byte integrity failure before parsing: oversized raw object bytes,
    /// CID digest mismatch, or `GenesisPolicy` raw bytes failing to match
    /// `CollectionId`. Blames the serving **peer** — discard and try another
    /// peer.
    Peer,
    /// This build or active [`crate::FormatPolicy`] does not support a required
    /// format, hash, codec, or version identifier (including an un-upgraded
    /// host encountering a scheduled `next_policy_format`). Never penalize
    /// honest serving peers and never misclassify as a governance fork.
    PolicyGap,
    /// Canonical encoding, mandated `PolicyFormatSpec` non-canonicality,
    /// signature, authorization, quorum, sequence continuity, link, anchor, or
    /// rollback violation on verified bytes or protocol records.
    Protocol,
}

impl fmt::Display for CollectionFaultAttribution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Peer => f.write_str("peer"),
            Self::PolicyGap => f.write_str("policy_gap"),
            Self::Protocol => f.write_str("protocol"),
        }
    }
}

/// Specific format or version field implicated by
/// [`CollectionError::UnsupportedFormat`] or
/// [`CollectionError::NonCanonicalFormat`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CollectionFormatField {
    /// `CollectionId` version byte.
    CollectionIdVersion,
    /// `Cid` version byte.
    CidVersion,
    /// Cryptographic `HashAlgorithm` byte.
    HashAlgorithm,
    /// Outer `ObjectEnvelope` version byte.
    EnvelopeVersion,
    /// Outer `PayloadCodecHeader` version byte.
    PayloadCodecVersion,
    /// Outer `PayloadCodecHeader` serialization stage byte.
    SerializationCodec,
    /// Outer `PayloadCodecHeader` compression stage byte (must be `0x00` on `PolicyRecord`).
    CompressionCodec,
    /// Outer `PayloadCodecHeader` encryption stage byte (must be `0x00` on `PolicyRecord`).
    EncryptionCodec,
    /// Legacy `PolicyRecord` entity `policy_version` byte.
    PolicyVersion,
    /// `PolicyEndorsement` `endorsement_version` byte.
    EndorsementVersion,
    /// `SignedHead` `head_version` byte.
    HeadVersion,
    /// `SignedHead.prev_head_hash` `hash_algorithm` byte (must match active epoch hash).
    PrevHeadHashAlgorithm,
    /// Conflict or equivocation proof `conflict_version` byte.
    ConflictVersion,
}

impl fmt::Display for CollectionFormatField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CollectionIdVersion => f.write_str("collection_id_version"),
            Self::CidVersion => f.write_str("cid_version"),
            Self::HashAlgorithm => f.write_str("hash_algorithm"),
            Self::EnvelopeVersion => f.write_str("envelope_version"),
            Self::PayloadCodecVersion => f.write_str("payload_codec_version"),
            Self::SerializationCodec => f.write_str("serialization_codec"),
            Self::CompressionCodec => f.write_str("compression_codec"),
            Self::EncryptionCodec => f.write_str("encryption_codec"),
            Self::PolicyVersion => f.write_str("policy_version"),
            Self::EndorsementVersion => f.write_str("endorsement_version"),
            Self::HeadVersion => f.write_str("head_version"),
            Self::PrevHeadHashAlgorithm => f.write_str("prev_head_hash.hash_algorithm"),
            Self::ConflictVersion => f.write_str("conflict_version"),
        }
    }
}

/// Why a format or version identifier was rejected as unsupported.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UnsupportedFormatReason {
    /// This reader does not recognize or implement the identifier.
    Unknown,
    /// The identifier lies in the unstable draft namespace (`0x80..=0xFE`) and
    /// is rejected under [`crate::FormatPolicy::DurableOnly`].
    DraftNotAllowed,
}

/// Record kind byte for domain-separated collection protocol records outside
/// the immutable object DAG (`spec/formats/draft-collection-v0.md` and
/// `spec/formats/draft-collection-conflict-v0.md`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CollectionRecordKind {
    /// Detached `PolicyEndorsement` governance certificate (`0x81`).
    PolicyEndorsement,
    /// Mutable `SignedHead` publisher record (`0x82`).
    SignedHead,
    /// Self-proving publisher `EquivocationProof` (`0x83`).
    EquivocationProof,
    /// Disjoint-quorum `ConcurrentHeadConflict` (`0x84`).
    ConcurrentHeadConflict,
    /// Self-proving governance `PolicyEquivocationProof` (`0x85`).
    PolicyEquivocationProof,
    /// Disjoint-quorum `GovernanceForkConflict` (`0x86`).
    GovernanceForkConflict,
}

impl CollectionRecordKind {
    /// Draft wire byte for [`Self::PolicyEndorsement`].
    pub const DRAFT_POLICY_ENDORSEMENT: u8 = 0x81;

    /// Draft wire byte for [`Self::SignedHead`].
    pub const DRAFT_SIGNED_HEAD: u8 = 0x82;

    /// Draft wire byte for [`Self::EquivocationProof`].
    pub const DRAFT_EQUIVOCATION_PROOF: u8 = 0x83;

    /// Draft wire byte for [`Self::ConcurrentHeadConflict`].
    pub const DRAFT_CONCURRENT_HEAD_CONFLICT: u8 = 0x84;

    /// Draft wire byte for [`Self::PolicyEquivocationProof`].
    pub const DRAFT_POLICY_EQUIVOCATION_PROOF: u8 = 0x85;

    /// Draft wire byte for [`Self::GovernanceForkConflict`].
    pub const DRAFT_GOVERNANCE_FORK_CONFLICT: u8 = 0x86;

    /// Returns the draft wire tag byte for this record kind.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::PolicyEndorsement => Self::DRAFT_POLICY_ENDORSEMENT,
            Self::SignedHead => Self::DRAFT_SIGNED_HEAD,
            Self::EquivocationProof => Self::DRAFT_EQUIVOCATION_PROOF,
            Self::ConcurrentHeadConflict => Self::DRAFT_CONCURRENT_HEAD_CONFLICT,
            Self::PolicyEquivocationProof => Self::DRAFT_POLICY_EQUIVOCATION_PROOF,
            Self::GovernanceForkConflict => Self::DRAFT_GOVERNANCE_FORK_CONFLICT,
        }
    }

    /// Parses a known draft record-kind byte.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            Self::DRAFT_POLICY_ENDORSEMENT => Some(Self::PolicyEndorsement),
            Self::DRAFT_SIGNED_HEAD => Some(Self::SignedHead),
            Self::DRAFT_EQUIVOCATION_PROOF => Some(Self::EquivocationProof),
            Self::DRAFT_CONCURRENT_HEAD_CONFLICT => Some(Self::ConcurrentHeadConflict),
            Self::DRAFT_POLICY_EQUIVOCATION_PROOF => Some(Self::PolicyEquivocationProof),
            Self::DRAFT_GOVERNANCE_FORK_CONFLICT => Some(Self::GovernanceForkConflict),
            _ => None,
        }
    }
}

impl fmt::Display for CollectionRecordKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PolicyEndorsement => f.write_str("PolicyEndorsement"),
            Self::SignedHead => f.write_str("SignedHead"),
            Self::EquivocationProof => f.write_str("EquivocationProof"),
            Self::ConcurrentHeadConflict => f.write_str("ConcurrentHeadConflict"),
            Self::PolicyEquivocationProof => f.write_str("PolicyEquivocationProof"),
            Self::GovernanceForkConflict => f.write_str("GovernanceForkConflict"),
        }
    }
}

/// Which canonically sorted key or signature list violated strict ordering.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CollectionKeyListField {
    /// `PolicyRecord.governance_keys`.
    GovernanceKeys,
    /// `PolicyRecord.publisher_keys`.
    PublisherKeys,
    /// `PolicyEndorsement.governance_signatures`.
    GovernanceSignatures,
    /// `SignedHead.publisher_signatures`.
    PublisherSignatures,
}

impl fmt::Display for CollectionKeyListField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::GovernanceKeys => f.write_str("governance_keys"),
            Self::PublisherKeys => f.write_str("publisher_keys"),
            Self::GovernanceSignatures => f.write_str("governance_signatures"),
            Self::PublisherSignatures => f.write_str("publisher_signatures"),
        }
    }
}

/// Which threshold field in a `PolicyRecord` was invalid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ThresholdRole {
    /// `PolicyRecord.governance_threshold`.
    Governance,
    /// `PolicyRecord.publisher_threshold`.
    Publisher,
}

impl fmt::Display for ThresholdRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Governance => f.write_str("governance"),
            Self::Publisher => f.write_str("publisher"),
        }
    }
}

/// Specific normative collection bound that was exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CollectionBoundKind {
    /// Number of governance keys or governance signatures.
    GovernanceKeys,
    /// Number of publisher keys or publisher signatures.
    PublisherKeys,
    /// Byte length of a single public key.
    PublicKeyBytes,
    /// Byte length of a single signature.
    SignatureBytes,
    /// Raw wire byte length of a `PolicyEndorsement` record.
    EndorsementBytes,
    /// Raw wire byte length of a `SignedHead` record.
    SignedHeadBytes,
    /// Number of `PolicyRecord` entries in a policy chain.
    PolicyChainLength,
    /// Digest length in `CollectionId` or `HeadHash`.
    DigestBytes,
    /// Raw stored object byte length of a `PolicyRecord`.
    RawObjectBytes,
    /// Visible link count on a `PolicyRecord` object envelope.
    LinkCount,
    /// Decoded payload byte length of a `PolicyRecord`.
    DecompressedBytes,
    /// Raw wire byte length of an `EquivocationProof` record.
    EquivocationProofBytes,
    /// Raw wire byte length of a `ConcurrentHeadConflict` record.
    ConcurrentHeadConflictBytes,
    /// Raw wire byte length of a `PolicyEquivocationProof` record.
    PolicyEquivocationProofBytes,
    /// Raw wire byte length of a `GovernanceForkConflict` record.
    GovernanceForkConflictBytes,
    /// Number of distinct head candidates in a `ConcurrentHeadConflict`.
    HeadConflictCandidates,
    /// Number of distinct policy candidates in a `GovernanceForkConflict`.
    PolicyConflictCandidates,
}

impl fmt::Display for CollectionBoundKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::GovernanceKeys => f.write_str("governance key count"),
            Self::PublisherKeys => f.write_str("publisher key count"),
            Self::PublicKeyBytes => f.write_str("public key bytes"),
            Self::SignatureBytes => f.write_str("signature bytes"),
            Self::EndorsementBytes => f.write_str("policy endorsement bytes"),
            Self::SignedHeadBytes => f.write_str("signed head bytes"),
            Self::PolicyChainLength => f.write_str("policy chain length"),
            Self::DigestBytes => f.write_str("digest bytes"),
            Self::RawObjectBytes => f.write_str("raw policy object bytes"),
            Self::LinkCount => f.write_str("policy link count"),
            Self::DecompressedBytes => f.write_str("policy payload bytes"),
            Self::EquivocationProofBytes => f.write_str("equivocation proof bytes"),
            Self::ConcurrentHeadConflictBytes => f.write_str("concurrent head conflict bytes"),
            Self::PolicyEquivocationProofBytes => f.write_str("policy equivocation proof bytes"),
            Self::GovernanceForkConflictBytes => f.write_str("governance fork conflict bytes"),
            Self::HeadConflictCandidates => f.write_str("head conflict candidate count"),
            Self::PolicyConflictCandidates => f.write_str("policy conflict candidate count"),
        }
    }
}

/// Normative bounds enforced on `PolicyRecord`, `PolicyEndorsement`,
/// `SignedHead`, and policy chains (`draft-collection-v0`, ADR 0013).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CollectionBounds {
    /// Maximum number of governance keys in one `PolicyRecord` (`1..=u16::MAX`).
    pub max_governance_keys: usize,
    /// Maximum number of publisher keys in one `PolicyRecord` (`1..=u16::MAX`).
    pub max_publisher_keys: usize,
    /// Maximum byte length of one governance or publisher public key (`>= 1`).
    pub max_public_key_bytes: usize,
    /// Maximum byte length of one governance or publisher signature (`>= 1`).
    pub max_signature_bytes: usize,
    /// Maximum raw wire byte length of one `PolicyEndorsement` (`>= 10`).
    pub max_endorsement_bytes: usize,
    /// Maximum raw wire byte length of one `SignedHead` (`>= 10`).
    pub max_signed_head_bytes: usize,
    /// Maximum number of `PolicyRecord`s in a single verified chain (`>= 1`).
    pub max_policy_chain_len: usize,
}

impl CollectionBounds {
    /// Unstable Stage 2 draft default bounds (`spec/formats/draft-collection-v0.md`).
    pub const DRAFT_DEFAULT: Self = Self {
        max_governance_keys: 64,
        max_publisher_keys: 64,
        max_public_key_bytes: 256,
        max_signature_bytes: 512,
        max_endorsement_bytes: 64 * 1024,
        max_signed_head_bytes: 64 * 1024,
        max_policy_chain_len: 1_024,
    };

    /// Validates that all bounds satisfy `draft-collection-v0` structural minimums.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] if any bound is below its
    /// minimum invariant or exceeds `u16::MAX` where required.
    pub const fn validate(&self) -> Result<(), CollectionError> {
        if self.max_governance_keys == 0 || self.max_governance_keys > u16::MAX as usize {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionBounds.max_governance_keys must be in 1..=65535",
            });
        }
        if self.max_publisher_keys == 0 || self.max_publisher_keys > u16::MAX as usize {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionBounds.max_publisher_keys must be in 1..=65535",
            });
        }
        if self.max_public_key_bytes == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionBounds.max_public_key_bytes must be at least 1",
            });
        }
        if self.max_signature_bytes == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionBounds.max_signature_bytes must be at least 1",
            });
        }
        if self.max_endorsement_bytes < COLLECTION_RECORD_HEADER_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionBounds.max_endorsement_bytes must be at least header length",
            });
        }
        if self.max_signed_head_bytes < COLLECTION_RECORD_HEADER_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionBounds.max_signed_head_bytes must be at least header length",
            });
        }
        if self.max_policy_chain_len == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "CollectionBounds.max_policy_chain_len must be at least 1",
            });
        }
        Ok(())
    }
}

/// Both complete identities for a violation of a supported predecessor pin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicySchemaMismatch {
    pub expected: PolicySchema,
    pub actual: PolicySchema,
}

/// Typed errors across `CollectionId`, `PolicyFormatSpec`, `PolicyRecord`,
/// `PolicyEndorsement`, `SignedHead`, and pure chain/head verifiers (ADR 0013).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectionError {
    /// Step 1 peer fault: unverified raw `PolicyRecord` bytes exceeded
    /// `max_raw_object_bytes` before hashing.
    RawRecordTooLarge { actual: usize, limit: usize },

    /// Step 1 peer fault: recomputed CID over raw `PolicyRecord` bytes did not
    /// match the endorsed `policy_cid`.
    CidMismatch { expected: Cid, actual: Cid },

    /// Step 1 peer fault: recomputed domain-separated `H_col(raw_bytes)` did
    /// not match the expected self-certifying `CollectionId`.
    GenesisBindingMismatch {
        expected: CollectionId,
        actual: CollectionId,
    },

    /// Policy gap (ADR 0009, ADR 0013): an un-upgraded host or
    /// [`crate::FormatPolicy::DurableOnly`] does not support a required version,
    /// hash algorithm, envelope, codec, or scheduled `next_policy_format`.
    /// Never misclassified as a fork or non-canonical format.
    UnsupportedFormat {
        field: CollectionFormatField,
        id: u8,
        reason: UnsupportedFormatReason,
    },

    /// Well-formed but unknown genesis schema or activated schedule.
    UnsupportedSchema(Box<PolicySchema>),

    /// Hard-rejected before any fork classification (ADR 0013): a `PolicyRecord`,
    /// `PolicyEndorsement`, or `SignedHead` violated the mandated
    /// `PolicyFormatSpec`, `GenesisCidFormat`, uncompressed/unencrypted policy
    /// requirement, or epoch-pinned `prev_head_hash` hash algorithm.
    NonCanonicalFormat {
        field: CollectionFormatField,
        expected: u8,
        actual: u8,
    },

    /// The verified successor's schema differs from the supported pin.
    NonCanonicalSchema(Box<PolicySchemaMismatch>),

    /// Canonical wire encoding, framing, timestamp consistency, or invariant
    /// violation.
    MalformedEncoding { detail: &'static str },

    /// Normative size, count, or chain-length bound exceeded.
    BoundsExceeded {
        kind: CollectionBoundKind,
        actual: usize,
        limit: usize,
    },

    /// Domain-separated record header matched `"COLCOLL"` but carried the wrong
    /// `record_kind` (for example, `SignedHead` bytes passed to
    /// `decode_policy_endorsement`).
    UnexpectedRecordKind {
        expected: CollectionRecordKind,
        actual: CollectionRecordKind,
    },

    /// Key or signature list was not strictly ascending and duplicate-free in
    /// unsigned-byte lexicographic order.
    UnsortedOrDuplicateKeys {
        field: CollectionKeyListField,
        index: usize,
        kind: LinkOrderViolation,
    },

    /// Governance or publisher threshold was `0` or exceeded the key list length.
    InvalidThreshold {
        role: ThresholdRole,
        threshold: u64,
        key_count: usize,
    },

    /// `PolicyRecord` outer `ObjectEnvelope.links` disagreed with `[]` (at
    /// `policy_seq == 0`) or `[prev_policy_cid]` (at `policy_seq >= 1`).
    LinkMismatch { missing: Vec<Cid>, extra: Vec<Cid> },

    /// `PolicyRecord`, `PolicyEndorsement`, or `SignedHead` referenced a
    /// different `CollectionId` than expected.
    CollectionIdMismatch {
        expected: CollectionId,
        actual: CollectionId,
    },

    /// `PolicyRecord` or `PolicyEndorsement` violated strict `+1` `policy_seq`
    /// progression (`0, 1, 2, ...`).
    PolicySequenceMismatch { expected: u64, actual: u64 },

    /// `PolicyRecord(k).prev_policy_cid` did not equal canonical `Cid(P_{k-1})`.
    PrevPolicyCidMismatch { expected: Cid, actual: Cid },

    /// `PolicyEndorsement.policy_cid` or `SignedHead.policy_cid` did not equal
    /// the active epoch's canonical `Cid(PolicyRecord)`.
    PolicyCidMismatch { expected: Cid, actual: Cid },

    /// Signature entry carried a public key not present in the governing
    /// `PolicyRecord`'s authorized key list for that role.
    UnauthorizedSigner { role: ThresholdRole, index: usize },

    /// Caller-supplied signature verifier callback rejected a signature over
    /// the canonical domain-separated transcript.
    InvalidSignature { role: ThresholdRole, index: usize },

    /// Fewer than the governing threshold of distinct valid authorized
    /// signatures were present.
    InsufficientQuorum {
        role: ThresholdRole,
        verified: usize,
        required: usize,
    },

    /// Incoming verified policy chain ended strictly below the local accepted
    /// `accepted_policy_seq` anchor.
    PolicyRollback {
        incoming_policy_seq: u64,
        accepted_policy_seq: u64,
    },

    /// Incoming verified policy chain reached `accepted_policy_seq` with a
    /// different canonical `policy_cid` than the local accepted anchor
    /// (competing governance branch).
    PolicyAnchorMismatch {
        policy_seq: u64,
        expected_policy_cid: Cid,
        actual_policy_cid: Cid,
    },

    /// Incoming head position `(policy_seq, seq)` is strictly below the active
    /// policy epoch or local `local_head_pos` rollback floor.
    HeadRollback {
        incoming: HeadPosition,
        floor: HeadPosition,
    },

    /// `SignedHead.seq` is below the active policy's epoch-local `min_head_seq`.
    HeadSeqBelowPolicyMin { seq: u64, min_head_seq: u64 },

    /// `SignedHead.policy_seq` is ahead of the provided `VerifiedPolicyChain`;
    /// verify the successor `PolicyRecord`(s) first.
    UnknownPolicyEpoch {
        head_policy_seq: u64,
        active_policy_seq: u64,
    },

    /// Candidates in a head conflict proof or classifier did not share the same
    /// lexicographic `(policy_seq, seq)` head position.
    ConflictPositionMismatch {
        expected: HeadPosition,
        actual: HeadPosition,
    },

    /// Conflict record carried fewer than the minimum required competing
    /// candidates (2).
    InsufficientConflictCandidates { actual: usize, minimum: usize },

    /// Competing candidates in a conflict record were not strictly ascending
    /// and duplicate-free in canonical order (`signed_head_body` bytes for head
    /// conflicts; canonical `policy_cid` bytes for policy conflicts).
    UnsortedOrDuplicateCandidates {
        index: usize,
        kind: LinkOrderViolation,
    },

    /// An equivocation proof (`EquivocationProof` or `PolicyEquivocationProof`)
    /// carried pairwise-disjoint signer sets (`S_a ∩ S_b == ∅` or
    /// `G_a ∩ G_b == ∅`) and therefore does not prove same-key equivocation.
    NoOverlappingSigners { role: ThresholdRole },

    /// A disjoint-quorum conflict (`ConcurrentHeadConflict` or
    /// `GovernanceForkConflict`) contained overlapping signers across
    /// candidates and must instead be escalated to an equivocation proof.
    OverlappingSigners {
        role: ThresholdRole,
        candidate_index: usize,
    },
}

impl CollectionError {
    /// Classifies fault attribution per ADR 0009, ADR 0012, and ADR 0013.
    #[must_use]
    pub const fn fault_attribution(&self) -> CollectionFaultAttribution {
        match self {
            Self::RawRecordTooLarge { .. }
            | Self::CidMismatch { .. }
            | Self::GenesisBindingMismatch { .. } => CollectionFaultAttribution::Peer,
            Self::UnsupportedFormat { .. } | Self::UnsupportedSchema(_) => {
                CollectionFaultAttribution::PolicyGap
            }
            Self::NonCanonicalFormat { .. }
            | Self::NonCanonicalSchema(_)
            | Self::MalformedEncoding { .. }
            | Self::BoundsExceeded { .. }
            | Self::UnexpectedRecordKind { .. }
            | Self::UnsortedOrDuplicateKeys { .. }
            | Self::InvalidThreshold { .. }
            | Self::LinkMismatch { .. }
            | Self::CollectionIdMismatch { .. }
            | Self::PolicySequenceMismatch { .. }
            | Self::PrevPolicyCidMismatch { .. }
            | Self::PolicyCidMismatch { .. }
            | Self::UnauthorizedSigner { .. }
            | Self::InvalidSignature { .. }
            | Self::InsufficientQuorum { .. }
            | Self::PolicyRollback { .. }
            | Self::PolicyAnchorMismatch { .. }
            | Self::HeadRollback { .. }
            | Self::HeadSeqBelowPolicyMin { .. }
            | Self::UnknownPolicyEpoch { .. }
            | Self::ConflictPositionMismatch { .. }
            | Self::InsufficientConflictCandidates { .. }
            | Self::UnsortedOrDuplicateCandidates { .. }
            | Self::NoOverlappingSigners { .. }
            | Self::OverlappingSigners { .. } => CollectionFaultAttribution::Protocol,
        }
    }

    /// Returns `true` if this error is a Step 1 serving-peer fault.
    #[must_use]
    pub const fn is_peer_fault(&self) -> bool {
        matches!(self.fault_attribution(), CollectionFaultAttribution::Peer)
    }

    /// Returns `true` for unsupported formats and schemas.
    #[must_use]
    pub const fn is_policy_gap(&self) -> bool {
        matches!(
            self.fault_attribution(),
            CollectionFaultAttribution::PolicyGap
        )
    }

    /// Returns `true` for violations of a supported format or schema pin.
    #[must_use]
    pub const fn is_non_canonical_format(&self) -> bool {
        matches!(
            self,
            Self::NonCanonicalFormat { .. } | Self::NonCanonicalSchema(_)
        )
    }

    /// Returns `true` if this error is a policy or head rollback rejection.
    #[must_use]
    pub const fn is_rollback(&self) -> bool {
        matches!(
            self,
            Self::PolicyRollback { .. } | Self::HeadRollback { .. }
        )
    }
}

impl fmt::Display for CollectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RawRecordTooLarge { actual, limit } => {
                write!(f, "raw policy bytes exceed limit: {actual} > {limit}")
            }
            Self::CidMismatch { expected, actual } => {
                write!(
                    f,
                    "policy CID mismatch: expected {expected}, computed {actual}"
                )
            }
            Self::GenesisBindingMismatch { expected, actual } => {
                write!(
                    f,
                    "genesis policy binding mismatch: expected {expected}, computed {actual}"
                )
            }
            Self::UnsupportedFormat { field, id, reason } => match reason {
                UnsupportedFormatReason::Unknown => {
                    write!(f, "unsupported {field} identifier 0x{id:02x}")
                }
                UnsupportedFormatReason::DraftNotAllowed => {
                    write!(
                        f,
                        "draft {field} identifier 0x{id:02x} rejected under durable policy"
                    )
                }
            },
            Self::UnsupportedSchema(schema) => write!(f, "unsupported policy schema: {schema}"),
            Self::NonCanonicalSchema(mismatch) => write!(
                f,
                "non-canonical policy schema: mandated {}, found {}",
                mismatch.expected, mismatch.actual
            ),
            Self::NonCanonicalFormat {
                field,
                expected,
                actual,
            } => write!(
                f,
                "non-canonical {field}: mandated 0x{expected:02x}, found 0x{actual:02x}"
            ),
            Self::MalformedEncoding { detail } => write!(f, "malformed encoding: {detail}"),
            Self::BoundsExceeded {
                kind,
                actual,
                limit,
            } => write!(f, "{kind} bound exceeded: {actual} > {limit}"),
            Self::UnexpectedRecordKind { expected, actual } => {
                write!(
                    f,
                    "unexpected collection record kind: expected {expected}, found {actual}"
                )
            }
            Self::UnsortedOrDuplicateKeys { field, index, kind } => {
                write!(f, "non-canonical {field} ({kind} entry at index {index})")
            }
            Self::InvalidThreshold {
                role,
                threshold,
                key_count,
            } => write!(
                f,
                "invalid {role} threshold {threshold} for {key_count} key(s)"
            ),
            Self::LinkMismatch { missing, extra } => write!(
                f,
                "policy envelope link mismatch: {} missing, {} extra",
                missing.len(),
                extra.len()
            ),
            Self::CollectionIdMismatch { expected, actual } => {
                write!(
                    f,
                    "collection_id mismatch: expected {expected}, found {actual}"
                )
            }
            Self::PolicySequenceMismatch { expected, actual } => {
                write!(
                    f,
                    "policy_seq mismatch: expected {expected}, found {actual}"
                )
            }
            Self::PrevPolicyCidMismatch { expected, actual } => {
                write!(
                    f,
                    "prev_policy_cid mismatch: expected {expected}, found {actual}"
                )
            }
            Self::PolicyCidMismatch { expected, actual } => {
                write!(
                    f,
                    "policy_cid mismatch: expected {expected}, found {actual}"
                )
            }
            Self::UnauthorizedSigner { role, index } => {
                write!(f, "unauthorized {role} signer at index {index}")
            }
            Self::InvalidSignature { role, index } => {
                write!(f, "invalid {role} signature at index {index}")
            }
            Self::InsufficientQuorum {
                role,
                verified,
                required,
            } => write!(
                f,
                "insufficient {role} quorum: {verified} verified < {required} required"
            ),
            Self::PolicyRollback {
                incoming_policy_seq,
                accepted_policy_seq,
            } => write!(
                f,
                "policy rollback rejected: incoming policy_seq {incoming_policy_seq} < accepted {accepted_policy_seq}"
            ),
            Self::PolicyAnchorMismatch {
                policy_seq,
                expected_policy_cid,
                actual_policy_cid,
            } => write!(
                f,
                "policy anchor mismatch at policy_seq {policy_seq}: expected {expected_policy_cid}, found {actual_policy_cid}"
            ),
            Self::HeadRollback { incoming, floor } => {
                write!(
                    f,
                    "head rollback rejected: incoming {incoming} < floor {floor}"
                )
            }
            Self::HeadSeqBelowPolicyMin { seq, min_head_seq } => write!(
                f,
                "head seq {seq} below active policy min_head_seq {min_head_seq}"
            ),
            Self::UnknownPolicyEpoch {
                head_policy_seq,
                active_policy_seq,
            } => write!(
                f,
                "head references unverified policy_seq {head_policy_seq} > active {active_policy_seq}"
            ),
            Self::ConflictPositionMismatch { expected, actual } => write!(
                f,
                "conflict candidate head position mismatch: expected {expected}, found {actual}"
            ),
            Self::InsufficientConflictCandidates { actual, minimum } => write!(
                f,
                "insufficient conflict candidates: found {actual}, minimum {minimum}"
            ),
            Self::UnsortedOrDuplicateCandidates { index, kind } => write!(
                f,
                "non-canonical conflict candidate order ({kind} candidate at index {index})"
            ),
            Self::NoOverlappingSigners { role } => write!(
                f,
                "equivocation proof has no overlapping {role} signers across candidates"
            ),
            Self::OverlappingSigners {
                role,
                candidate_index,
            } => write!(
                f,
                "disjoint conflict contains overlapping {role} signer at candidate index {candidate_index}"
            ),
        }
    }
}

impl core::error::Error for CollectionError {}
