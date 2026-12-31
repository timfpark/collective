//! Offline candidate shared by the object and parity tests only. There is
//! deliberately no feature, runtime profile or registry entry for this table.

use alloc::vec::Vec;
use collective_object::{
    Cid, CollectionId, CollectionIdVersion, HashAlgorithm, HeadHash, ObjectError, PolicySchema,
    Schema, UnsupportedCodecReason, is_draft_id,
};
use sha2::{Digest, Sha256};

pub mod fixtures;
pub mod verify;
pub mod wire;

pub const COLLECTION: u8 = 0xe1;
pub const ENDORSEMENT: u8 = 0xe2;
pub const HEAD: u8 = 0xe3;
pub const ENDORSEMENT_V1: u8 = 0xe4;
pub const HEAD_V1: u8 = 0xe5;
pub const ED25519: u8 = 0xe6;
pub const POLICY: Schema<'static> = Schema {
    namespace_uuid: 0x94ccb7da_4816_49e1_b20e_f592f2a69343_u128.to_be_bytes(),
    entity_type: "policy-record",
    schema_version: 1,
};

pub const MAX_KEYS: usize = 64;
pub const MAX_CHAIN: usize = 1024;
pub const MAX_RECORD: usize = 65_536;
pub const MAX_KEY_BYTES: usize = 4096;
pub const MAX_SIG_BYTES: usize = 8192;

pub type Key = [u8; 32];
pub type Signature = [u8; 64];
pub type Signatures = Vec<(Key, Signature)>;
pub type Result<T> = core::result::Result<T, Error>;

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
}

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
            ObjectError::UnsupportedSchema(s) => Self::UnsupportedSchema(
                PolicySchema::new(Schema {
                    namespace_uuid: s.namespace_uuid,
                    entity_type: &s.entity_type,
                    schema_version: s.schema_version,
                })
                .expect("validated public prefix"),
            ),
            ObjectError::BoundsExceeded { .. } => Self::BoundsExceeded,
            ObjectError::RawObjectTooLarge { .. } => Self::RawObjectTooLarge,
            ObjectError::CidMismatch { .. } => Self::CidMismatch,
            ObjectError::UnsortedOrDuplicateLinks { .. } => Self::UnsortedOrDuplicateLinks,
            ObjectError::LinkMismatch { missing, extra } => Self::LinkMismatch { missing, extra },
            ObjectError::KeyInPlaintext => Self::KeyInPlaintext,
            ObjectError::WrongEntityType => Self::WrongEntityType,
            other => panic!("unexpected public v1 error: {other}"),
        }
    }
}

fn supported(id: u8, symbol: u8) -> Result<()> {
    match id {
        _ if id == symbol => Ok(()),
        0 | 0xff => Err(Error::MalformedEncoding),
        _ if is_draft_id(id) => Err(Error::DraftNotAllowed),
        _ => Err(Error::UnsupportedFormat),
    }
}

pub fn check_id(id: &CollectionId) -> Result<()> {
    supported(id.version().as_u8(), COLLECTION)?;
    supported(id.hash_algorithm().as_u8(), HashAlgorithm::SHA256.as_u8())
}

pub fn collection_id(raw: &[u8]) -> CollectionId {
    let digest = Sha256::new()
        .chain_update(b"collective-collection-id-v1\0")
        .chain_update(raw)
        .finalize();
    CollectionId::from_parts(
        CollectionIdVersion::from_u8(COLLECTION),
        HashAlgorithm::SHA256,
        &digest,
    )
    .expect("fixed-length SHA-256")
}

pub fn head_hash(body: &[u8]) -> HeadHash {
    let digest = Sha256::new()
        .chain_update(b"collective-head-hash-v1\0")
        .chain_update(body)
        .finalize();
    HeadHash::from_parts(HashAlgorithm::SHA256, &digest).expect("fixed-length SHA-256")
}
