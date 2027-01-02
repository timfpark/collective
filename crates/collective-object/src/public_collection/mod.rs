//! Frozen public-collection-v1 records (ADRs 0013, 0033 and 0037).
//!
//! Select [`FormatPolicy::DurableOnly`] before reading or writing. The wire
//! codecs check canonical structure, not authority. Only [`Reader`] verifies
//! the policy chain, keys, signatures, rollback floor and public continuity.
//! It never selects a directory, signs or publishes anything. The separate
//! [`crate::collection`] draft codecs do not implement this profile.

use crate::{
    Cid, CollectionError, CollectionId, CollectionIdVersion, FormatPolicy, HashAlgorithm, HeadHash,
    ObjectError, PolicySchema, Schema, UnsupportedCodecReason, is_draft_id,
};
use alloc::vec::Vec;
use sha2::{Digest, Sha256};

mod ed25519;
mod verify;
mod wire;

pub use verify::{Evidence, Failure, Fault, Outcome, Reader, Request, Step};
pub use wire::{
    Authority, Endorsement, Head, Linkage, PUBLIC_FORMAT, Policy, Quorum, decode_collection_id,
    decode_collection_text,
};

pub const COLLECTION: u8 = CollectionIdVersion::V1.as_u8();
pub const ENDORSEMENT: u8 = 0x22;
pub const HEAD: u8 = 0x23;
pub const ENDORSEMENT_V1: u8 = 0x24;
pub const HEAD_V1: u8 = 0x25;
pub const ED25519: u8 = 0x26;
pub const POLICY_NS: [u8; 16] = 0x201f811e_3ef0_4b3c_a152_7ac473540c0c_u128.to_be_bytes();
pub const POLICY: Schema<'static> = Schema {
    namespace_uuid: POLICY_NS,
    entity_type: "policy-record",
    schema_version: 1,
};

pub const MAX_KEYS: usize = 64;
pub const MAX_CHAIN: usize = 1024;
pub const MAX_RECORD: usize = 65_536;
pub const MAX_KEY_BYTES: usize = 4096;
pub const MAX_SIG_BYTES: usize = 8192;

/// A public Ed25519 verification key, never signing material.
pub type Key = [u8; 32];
pub type Signature = [u8; 64];
pub type Signatures = Vec<(Key, Signature)>;
pub type Result<T> = core::result::Result<T, Error>;

/// The first failed wire, authority or continuity check.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    MalformedEncoding,
    DraftNotAllowed,
    UnsupportedFormat,
    UnsupportedSchema(PolicySchema),
    NonCanonicalFormat,
    NonCanonicalSchema {
        expected: PolicySchema,
        actual: PolicySchema,
    },
    UnexpectedRecordKind,
    BoundsExceeded,
    RawObjectTooLarge,
    CidMismatch,
    GenesisBindingMismatch,
    UnsortedOrDuplicateLinks,
    LinkMismatch {
        missing: Vec<Cid>,
        extra: Vec<Cid>,
    },
    KeyInPlaintext,
    WrongEntityType,
    InvalidThreshold,
    UnsortedOrDuplicateKeys,
    InvalidPublicKey,
    RoleReuse,
    CollectionIdMismatch,
    PolicySequenceMismatch,
    PrevPolicyCidMismatch,
    PolicyCidMismatch,
    UnauthorizedSigner,
    InvalidSignature,
    InsufficientQuorum,
    PolicyRollback,
    HeadRollback,
    HeadSeqBelowPolicyMin,
    MissingPolicy,
    MissingHead,
    MissingTarget,
    PredecessorMismatch,
    PublicationMismatch,
    ParentMismatch,
    GovernanceFrozen,
    EpochFrozen,
    AuditRequired,
    ResourceLimit,
    Object(ObjectError),
}

impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl core::error::Error for Error {}

impl From<ObjectError> for Error {
    fn from(error: ObjectError) -> Self {
        match error {
            ObjectError::MalformedEncoding { .. } => Self::MalformedEncoding,
            ObjectError::DraftNotAllowed { .. }
            | ObjectError::UnsupportedCodec {
                reason: UnsupportedCodecReason::DraftNotAllowed,
                ..
            } => Self::DraftNotAllowed,
            ObjectError::UnknownEnvelopeVersion { version } if version.is_draft() => {
                Self::DraftNotAllowed
            }
            ObjectError::UnsupportedCodec { .. }
            | ObjectError::UnknownEnvelopeVersion { .. }
            | ObjectError::UnsupportedCidVersion { .. }
            | ObjectError::UnsupportedHashAlgorithm { .. } => Self::UnsupportedFormat,
            ObjectError::UnsupportedSchema(s) => PolicySchema::new(Schema {
                namespace_uuid: s.namespace_uuid,
                entity_type: &s.entity_type,
                schema_version: s.schema_version,
            })
            .map_or(Self::MalformedEncoding, Self::UnsupportedSchema),
            ObjectError::BoundsExceeded { .. } => Self::BoundsExceeded,
            ObjectError::ResourceLimit { .. } => Self::ResourceLimit,
            ObjectError::RawObjectTooLarge { .. } => Self::RawObjectTooLarge,
            ObjectError::CidMismatch { .. } => Self::CidMismatch,
            ObjectError::UnsortedOrDuplicateLinks { .. } => Self::UnsortedOrDuplicateLinks,
            ObjectError::LinkMismatch { missing, extra } => Self::LinkMismatch { missing, extra },
            ObjectError::KeyInPlaintext => Self::KeyInPlaintext,
            ObjectError::WrongEntityType => Self::WrongEntityType,
            other => Self::Object(other),
        }
    }
}

fn durable(format: FormatPolicy) -> Result<()> {
    match format {
        FormatPolicy::DurableOnly => Ok(()),
        FormatPolicy::AllowDraft => Err(Error::UnsupportedFormat),
    }
}

fn registry(id: u8) -> Result<()> {
    match id {
        0 | 0xff => Err(Error::MalformedEncoding),
        _ if is_draft_id(id) => Err(Error::DraftNotAllowed),
        _ => Ok(()),
    }
}

fn supported(id: u8, symbol: u8) -> Result<()> {
    registry(id)?;
    if id != symbol {
        return Err(Error::UnsupportedFormat);
    }
    Ok(())
}

fn check_id(id: &CollectionId) -> Result<()> {
    supported(id.version().as_u8(), COLLECTION)?;
    supported(id.hash_algorithm().as_u8(), HashAlgorithm::SHA256.as_u8())
}

/// Derive an ID from exact genesis bytes. This does not establish trust in
/// an ID supplied alongside those bytes; start a reader with the expected ID.
pub fn collection_id(raw: &[u8], format: FormatPolicy) -> Result<CollectionId> {
    durable(format)?;
    CollectionId::from_genesis_policy_bytes(
        CollectionIdVersion::V1,
        HashAlgorithm::SHA256,
        raw,
        format,
    )
    .map_err(|error| match error {
        CollectionError::RawRecordTooLarge { .. } => Error::RawObjectTooLarge,
        _ => Error::UnsupportedFormat,
    })
}

fn head_hash(body: &[u8]) -> HeadHash {
    let digest = Sha256::new()
        .chain_update(b"collective-head-hash-v1\0")
        .chain_update(body)
        .finalize();
    HeadHash::from_parts(HashAlgorithm::SHA256, &digest).expect("fixed-length SHA-256")
}
