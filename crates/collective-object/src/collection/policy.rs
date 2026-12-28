//! Role-separated governance/publisher key and signature types, immutable
//! [`PolicyRecord`], and detached [`PolicyEndorsement`] (ADR 0013).

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;

use crate::cid::Cid;
use crate::collection::error::{
    CollectionBoundKind, CollectionBounds, CollectionError, CollectionFormatField,
    CollectionKeyListField, ThresholdRole,
};
use crate::collection::id::{
    CollectionId, GenesisCidFormat, PolicyFormatSpec, PolicyVersion, check_version_id,
};
use crate::collection::wire::policy_endorsement_encoded_len;
use crate::entity::CoreFormat;
use crate::error::LinkOrderViolation;
use crate::id::{FormatPolicy, is_draft_id, is_durable_id};

/// Fixed length in bytes of `PolicyRecord.genesis_salt` (`policy_seq == 0`).
pub const GENESIS_SALT_LEN: usize = 32;

/// Role-typed opaque governance public key (`PolicyRecord.governance_keys`,
/// `PolicyEndorsement.governance_signatures`).
///
/// Kept as a distinct Rust type from [`PublisherPublicKey`] so governance and
/// day-to-day publishing keys and verifier callbacks cannot be mixed up
/// (ADR 0013).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GovernancePublicKey(Box<[u8]>);

impl GovernancePublicKey {
    /// Constructs a validated [`GovernancePublicKey`] (`1..=bounds.max_public_key_bytes`).
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] if empty or
    /// [`CollectionError::BoundsExceeded`] if longer than `bounds.max_public_key_bytes`.
    pub fn from_slice(bytes: &[u8], bounds: &CollectionBounds) -> Result<Self, CollectionError> {
        validate_key_bytes(bytes, bounds)?;
        Ok(Self(Box::from(bytes)))
    }

    /// Returns the raw opaque public key bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Returns the byte length of this public key.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if empty (never true for validated instances).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for GovernancePublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GovernancePublicKey(len={})", self.0.len())
    }
}

/// Role-typed opaque publisher public key (`PolicyRecord.publisher_keys`,
/// `SignedHead.publisher_signatures`).
///
/// Distinct from [`GovernancePublicKey`] at the type level (ADR 0013).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PublisherPublicKey(Box<[u8]>);

impl PublisherPublicKey {
    /// Constructs a validated [`PublisherPublicKey`] (`1..=bounds.max_public_key_bytes`).
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] if empty or
    /// [`CollectionError::BoundsExceeded`] if longer than `bounds.max_public_key_bytes`.
    pub fn from_slice(bytes: &[u8], bounds: &CollectionBounds) -> Result<Self, CollectionError> {
        validate_key_bytes(bytes, bounds)?;
        Ok(Self(Box::from(bytes)))
    }

    /// Returns the raw opaque public key bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Returns the byte length of this public key.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if empty (never true for validated instances).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for PublisherPublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PublisherPublicKey(len={})", self.0.len())
    }
}

/// Opaque algorithm-agnostic cryptographic signature bytes.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SignatureBytes(Box<[u8]>);

impl SignatureBytes {
    /// Constructs a validated [`SignatureBytes`] (`1..=bounds.max_signature_bytes`).
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] if empty or
    /// [`CollectionError::BoundsExceeded`] if longer than `bounds.max_signature_bytes`.
    pub fn from_slice(bytes: &[u8], bounds: &CollectionBounds) -> Result<Self, CollectionError> {
        validate_signature_bytes(bytes, bounds)?;
        Ok(Self(Box::from(bytes)))
    }

    /// Returns the raw opaque signature bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Returns the byte length of this signature.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if empty (never true for validated instances).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SignatureBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SignatureBytes(len={})", self.0.len())
    }
}

/// One `(GovernancePublicKey, SignatureBytes)` entry inside a [`PolicyEndorsement`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GovernanceSignature {
    pub public_key: GovernancePublicKey,
    pub signature: SignatureBytes,
}

/// One `(PublisherPublicKey, SignatureBytes)` entry inside a [`crate::SignedHead`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublisherSignature {
    pub public_key: PublisherPublicKey,
    pub signature: SignatureBytes,
}

/// Epoch-specific linkage fields for [`PolicyRecord`] making invalid
/// genesis/successor field combinations unrepresentable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PolicyLinkage {
    /// `policy_seq == 0` (`GenesisPolicy`); `CollectionId` is derived implicitly
    /// as `H_col(raw_bytes(P_0))` and visible `links == []`.
    Genesis {
        genesis_salt: [u8; GENESIS_SALT_LEN],
        genesis_cid_format: GenesisCidFormat,
    },
    /// `policy_seq >= 1` successor policy explicitly naming `collection_id` and
    /// chaining via `prev_policy_cid` (`links == [prev_policy_cid]`).
    Successor {
        collection_id: CollectionId,
        prev_policy_cid: Cid,
    },
}

/// Parameters for constructing a [`PolicyRecord`].
#[derive(Clone, Debug)]
pub struct PolicyRecordParams {
    /// Selects both the record prefix and the layout of `next_policy_format`.
    pub policy_version: PolicyVersion,
    pub policy_seq: u64,
    pub linkage: PolicyLinkage,
    pub next_policy_format: PolicyFormatSpec,
    pub governance_threshold: u16,
    pub governance_keys: Vec<GovernancePublicKey>,
    pub publisher_threshold: u16,
    pub publisher_keys: Vec<PublisherPublicKey>,
    pub min_head_seq: u64,
}

/// Immutable, signature-free governance [`PolicyRecord`] entity (ADR 0013).
///
/// Always stored uncompressed (`compression = none`) and unencrypted
/// (`encryption = none`) inside an ordinary [`crate::ObjectEnvelope`] whose
/// visible links are `[]` at `policy_seq == 0` and `[prev_policy_cid]` for
/// `policy_seq >= 1`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyRecord {
    policy_version: PolicyVersion,
    policy_seq: u64,
    linkage: PolicyLinkage,
    next_policy_format: PolicyFormatSpec,
    governance_threshold: u16,
    governance_keys: Vec<GovernancePublicKey>,
    publisher_threshold: u16,
    publisher_keys: Vec<PublisherPublicKey>,
    min_head_seq: u64,
}

impl PolicyRecord {
    /// Constructs and validates a [`PolicyRecord`] against `bounds` and `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] if any version, format spec, linkage,
    /// threshold, canonical key-ordering, or `min_head_seq >= 1` invariant fails.
    pub fn new(
        params: PolicyRecordParams,
        bounds: &CollectionBounds,
        policy: FormatPolicy,
    ) -> Result<Self, CollectionError> {
        let record = Self {
            policy_version: params.policy_version,
            policy_seq: params.policy_seq,
            linkage: params.linkage,
            next_policy_format: params.next_policy_format,
            governance_threshold: params.governance_threshold,
            governance_keys: params.governance_keys,
            publisher_threshold: params.publisher_threshold,
            publisher_keys: params.publisher_keys,
            min_head_seq: params.min_head_seq,
        };
        record.validate(bounds, policy)?;
        Ok(record)
    }

    /// Re-validates all structural invariants and bounds on this [`PolicyRecord`].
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
        self.policy_version.validate_supported(policy)?;

        match (&self.linkage, self.policy_seq) {
            (
                PolicyLinkage::Genesis {
                    genesis_cid_format, ..
                },
                0,
            ) => {
                genesis_cid_format.validate_syntax(policy)?;
            }
            (PolicyLinkage::Successor { .. }, seq) if seq >= 1 => {}
            (PolicyLinkage::Genesis { .. }, _) => {
                return Err(CollectionError::MalformedEncoding {
                    detail: "Genesis linkage is valid only at policy_seq == 0",
                });
            }
            (PolicyLinkage::Successor { .. }, 0) => {
                return Err(CollectionError::MalformedEncoding {
                    detail: "Successor linkage requires policy_seq >= 1",
                });
            }
            (PolicyLinkage::Successor { .. }, _) => unreachable!(),
        }

        if self.format() != self.next_policy_format.policy_version.format() {
            return Err(CollectionError::MalformedEncoding {
                detail: "next_policy_format must use the enclosing policy's identity layout",
            });
        }
        self.next_policy_format.validate_scheduled(policy)?;

        validate_key_list(
            &self.governance_keys,
            self.governance_threshold,
            bounds.max_governance_keys,
            bounds,
            ThresholdRole::Governance,
            CollectionKeyListField::GovernanceKeys,
            CollectionBoundKind::GovernanceKeys,
            GovernancePublicKey::as_bytes,
        )?;
        validate_key_list(
            &self.publisher_keys,
            self.publisher_threshold,
            bounds.max_publisher_keys,
            bounds,
            ThresholdRole::Publisher,
            CollectionKeyListField::PublisherKeys,
            CollectionBoundKind::PublisherKeys,
            PublisherPublicKey::as_bytes,
        )?;

        if self.min_head_seq == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "PolicyRecord.min_head_seq must be at least 1",
            });
        }
        Ok(())
    }

    /// Returns the identity layout of this policy chain.
    #[must_use]
    pub const fn format(&self) -> CoreFormat {
        self.policy_version.format()
    }

    /// Returns the legacy version or the complete namespaced identity.
    #[must_use]
    pub const fn policy_version(&self) -> &PolicyVersion {
        &self.policy_version
    }

    /// Returns the strictly monotonic `+1` epoch sequence (`0` for genesis).
    #[must_use]
    pub const fn policy_seq(&self) -> u64 {
        self.policy_seq
    }

    /// Returns `true` if this is a `GenesisPolicy` (`policy_seq == 0`).
    #[must_use]
    pub const fn is_genesis(&self) -> bool {
        self.policy_seq == 0
    }

    /// Returns the genesis or successor linkage details.
    #[must_use]
    pub const fn linkage(&self) -> &PolicyLinkage {
        &self.linkage
    }

    /// Returns the explicit `CollectionId` (`None` at genesis, `Some` for successors).
    #[must_use]
    pub const fn collection_id(&self) -> Option<&CollectionId> {
        match &self.linkage {
            PolicyLinkage::Genesis { .. } => None,
            PolicyLinkage::Successor { collection_id, .. } => Some(collection_id),
        }
    }

    /// Returns the 32-byte genesis salt (`Some` at genesis, `None` for successors).
    #[must_use]
    pub const fn genesis_salt(&self) -> Option<&[u8; GENESIS_SALT_LEN]> {
        match &self.linkage {
            PolicyLinkage::Genesis { genesis_salt, .. } => Some(genesis_salt),
            PolicyLinkage::Successor { .. } => None,
        }
    }

    /// Returns the genesis CID format (`Some` at genesis, `None` for successors).
    #[must_use]
    pub const fn genesis_cid_format(&self) -> Option<GenesisCidFormat> {
        match &self.linkage {
            PolicyLinkage::Genesis {
                genesis_cid_format, ..
            } => Some(*genesis_cid_format),
            PolicyLinkage::Successor { .. } => None,
        }
    }

    /// Returns the parent policy CID (`None` at genesis, `Some` for successors).
    #[must_use]
    pub const fn prev_policy_cid(&self) -> Option<&Cid> {
        match &self.linkage {
            PolicyLinkage::Genesis { .. } => None,
            PolicyLinkage::Successor {
                prev_policy_cid, ..
            } => Some(prev_policy_cid),
        }
    }

    /// Returns the authenticated format specification governing `PolicyRecord(k + 1)`.
    #[must_use]
    pub const fn next_policy_format(&self) -> &PolicyFormatSpec {
        &self.next_policy_format
    }

    /// Returns the `t`-of-`n` governance quorum threshold (`>= 1`).
    #[must_use]
    pub const fn governance_threshold(&self) -> u16 {
        self.governance_threshold
    }

    /// Returns the canonically sorted, distinct governance public keys.
    #[must_use]
    pub fn governance_keys(&self) -> &[GovernancePublicKey] {
        &self.governance_keys
    }

    /// Returns the `t`-of-`n` publisher quorum threshold (`>= 1`).
    #[must_use]
    pub const fn publisher_threshold(&self) -> u16 {
        self.publisher_threshold
    }

    /// Returns the canonically sorted, distinct publisher public keys.
    #[must_use]
    pub fn publisher_keys(&self) -> &[PublisherPublicKey] {
        &self.publisher_keys
    }

    /// Returns the epoch-local minimum `SignedHead.seq` floor (`>= 1`).
    #[must_use]
    pub const fn min_head_seq(&self) -> u64 {
        self.min_head_seq
    }

    /// Returns the exact host-visible `ObjectEnvelope.links` required for this
    /// policy record (`[]` at genesis; `[prev_policy_cid]` for successors).
    #[must_use]
    pub fn required_links(&self) -> Vec<Cid> {
        match &self.linkage {
            PolicyLinkage::Genesis { .. } => Vec::new(),
            PolicyLinkage::Successor {
                prev_policy_cid, ..
            } => alloc::vec![prev_policy_cid.clone()],
        }
    }
}

/// Version identifier for detached [`PolicyEndorsement`] records (ADR 0013).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EndorsementVersion(u8);

impl EndorsementVersion {
    /// Unstable Stage 2 draft endorsement version (`0x81`).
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

impl fmt::Debug for EndorsementVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_V1 => f.write_str("EndorsementVersion::DRAFT_V1"),
            Self(raw) => write!(f, "EndorsementVersion(0x{raw:02x})"),
        }
    }
}

/// Detached governance endorsement certificate authenticating
/// `("collective.policy.v1", collection_id, policy_seq, policy_cid)` for
/// `policy_seq >= 1` (ADR 0013).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyEndorsement {
    endorsement_version: EndorsementVersion,
    collection_id: CollectionId,
    policy_seq: u64,
    policy_cid: Cid,
    governance_signatures: Vec<GovernanceSignature>,
}

impl PolicyEndorsement {
    /// Constructs and validates a [`PolicyEndorsement`] against `bounds` and `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] if `endorsement_version` is unsupported,
    /// `policy_seq == 0`, or `governance_signatures` is empty, oversized,
    /// unsorted, or contains duplicate signer keys.
    pub fn new(
        endorsement_version: EndorsementVersion,
        collection_id: CollectionId,
        policy_seq: u64,
        policy_cid: Cid,
        governance_signatures: Vec<GovernanceSignature>,
        bounds: &CollectionBounds,
        policy: FormatPolicy,
    ) -> Result<Self, CollectionError> {
        let endorsement = Self {
            endorsement_version,
            collection_id,
            policy_seq,
            policy_cid,
            governance_signatures,
        };
        endorsement.validate(bounds, policy)?;
        Ok(endorsement)
    }

    /// Re-validates structural invariants on this [`PolicyEndorsement`].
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
        check_endorsement_version_supported(self.endorsement_version, policy)?;
        if self.policy_seq == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "PolicyEndorsement requires policy_seq >= 1 (GenesisPolicy needs no endorsement)",
            });
        }
        validate_signature_list(
            &self.governance_signatures,
            bounds.max_governance_keys,
            bounds,
            CollectionKeyListField::GovernanceSignatures,
            CollectionBoundKind::GovernanceKeys,
            |s| s.public_key.as_bytes(),
            |s| s.signature.as_bytes(),
        )?;
        let encoded_len =
            policy_endorsement_encoded_len(self).ok_or(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::EndorsementBytes,
                actual: usize::MAX,
                limit: bounds.max_endorsement_bytes,
            })?;
        if encoded_len > bounds.max_endorsement_bytes {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::EndorsementBytes,
                actual: encoded_len,
                limit: bounds.max_endorsement_bytes,
            });
        }
        Ok(())
    }

    /// Returns the endorsement record version.
    #[must_use]
    pub const fn endorsement_version(&self) -> EndorsementVersion {
        self.endorsement_version
    }

    /// Returns the domain-bound `CollectionId`.
    #[must_use]
    pub const fn collection_id(&self) -> &CollectionId {
        &self.collection_id
    }

    /// Returns the endorsed policy epoch (`>= 1`).
    #[must_use]
    pub const fn policy_seq(&self) -> u64 {
        self.policy_seq
    }

    /// Returns the canonical `Cid(PolicyRecord(policy_seq))`.
    #[must_use]
    pub const fn policy_cid(&self) -> &Cid {
        &self.policy_cid
    }

    /// Returns the canonically sorted, distinct-signer governance signatures.
    #[must_use]
    pub fn governance_signatures(&self) -> &[GovernanceSignature] {
        &self.governance_signatures
    }
}

/// Canonically sorts and deduplicates governance public keys in unsigned-byte
/// lexicographic order for writers building a [`PolicyRecord`].
#[must_use]
pub fn canonicalize_governance_keys(
    keys: impl IntoIterator<Item = GovernancePublicKey>,
) -> Vec<GovernancePublicKey> {
    let mut out: Vec<GovernancePublicKey> = keys.into_iter().collect();
    out.sort();
    out.dedup();
    out
}

/// Canonically sorts and deduplicates publisher public keys in unsigned-byte
/// lexicographic order for writers building a [`PolicyRecord`].
#[must_use]
pub fn canonicalize_publisher_keys(
    keys: impl IntoIterator<Item = PublisherPublicKey>,
) -> Vec<PublisherPublicKey> {
    let mut out: Vec<PublisherPublicKey> = keys.into_iter().collect();
    out.sort();
    out.dedup();
    out
}

/// Canonically sorts governance signatures by signer public key (unsigned-byte
/// lexicographic order) for writers building a [`PolicyEndorsement`].
#[must_use]
pub fn canonicalize_governance_signatures(
    sigs: impl IntoIterator<Item = GovernanceSignature>,
) -> Vec<GovernanceSignature> {
    let mut out: Vec<GovernanceSignature> = sigs.into_iter().collect();
    out.sort_by(|a, b| a.public_key.cmp(&b.public_key));
    out
}

/// Canonically sorts publisher signatures by signer public key (unsigned-byte
/// lexicographic order) for writers building a [`crate::SignedHead`].
#[must_use]
pub fn canonicalize_publisher_signatures(
    sigs: impl IntoIterator<Item = PublisherSignature>,
) -> Vec<PublisherSignature> {
    let mut out: Vec<PublisherSignature> = sigs.into_iter().collect();
    out.sort_by(|a, b| a.public_key.cmp(&b.public_key));
    out
}

pub(crate) const fn check_endorsement_version_supported(
    version: EndorsementVersion,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    check_version_id(
        CollectionFormatField::EndorsementVersion,
        version.as_u8(),
        version.is_supported(),
        version.is_draft(),
        "endorsement_version 0x00 or 0xFF is reserved",
        policy,
    )
}

pub(crate) fn validate_key_bytes(
    bytes: &[u8],
    bounds: &CollectionBounds,
) -> Result<(), CollectionError> {
    if bytes.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "public key must not be empty",
        });
    }
    if bytes.len() > bounds.max_public_key_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PublicKeyBytes,
            actual: bytes.len(),
            limit: bounds.max_public_key_bytes,
        });
    }
    Ok(())
}

pub(crate) fn validate_signature_bytes(
    bytes: &[u8],
    bounds: &CollectionBounds,
) -> Result<(), CollectionError> {
    if bytes.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "signature must not be empty",
        });
    }
    if bytes.len() > bounds.max_signature_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::SignatureBytes,
            actual: bytes.len(),
            limit: bounds.max_signature_bytes,
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_key_list<K>(
    keys: &[K],
    threshold: u16,
    max_keys: usize,
    bounds: &CollectionBounds,
    role: ThresholdRole,
    field: CollectionKeyListField,
    bound_kind: CollectionBoundKind,
    key_bytes: impl Fn(&K) -> &[u8],
) -> Result<(), CollectionError> {
    if keys.len() > max_keys {
        return Err(CollectionError::BoundsExceeded {
            kind: bound_kind,
            actual: keys.len(),
            limit: max_keys,
        });
    }
    if keys.is_empty() || threshold == 0 || usize::from(threshold) > keys.len() {
        return Err(CollectionError::InvalidThreshold {
            role,
            threshold: u64::from(threshold),
            key_count: keys.len(),
        });
    }
    for (idx, item) in keys.iter().enumerate() {
        let raw = key_bytes(item);
        validate_key_bytes(raw, bounds)?;
        if idx > 0 {
            let prev = key_bytes(&keys[idx - 1]);
            match prev.cmp(raw) {
                Ordering::Less => {}
                Ordering::Equal => {
                    return Err(CollectionError::UnsortedOrDuplicateKeys {
                        field,
                        index: idx,
                        kind: LinkOrderViolation::Duplicate,
                    });
                }
                Ordering::Greater => {
                    return Err(CollectionError::UnsortedOrDuplicateKeys {
                        field,
                        index: idx,
                        kind: LinkOrderViolation::Unsorted,
                    });
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_signature_list<S>(
    sigs: &[S],
    max_sigs: usize,
    bounds: &CollectionBounds,
    field: CollectionKeyListField,
    bound_kind: CollectionBoundKind,
    key_bytes: impl Fn(&S) -> &[u8],
    sig_bytes: impl Fn(&S) -> &[u8],
) -> Result<(), CollectionError> {
    if sigs.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "signature list must contain at least one signature",
        });
    }
    if sigs.len() > max_sigs {
        return Err(CollectionError::BoundsExceeded {
            kind: bound_kind,
            actual: sigs.len(),
            limit: max_sigs,
        });
    }
    for (idx, item) in sigs.iter().enumerate() {
        let pk = key_bytes(item);
        let sig = sig_bytes(item);
        validate_key_bytes(pk, bounds)?;
        validate_signature_bytes(sig, bounds)?;
        if idx > 0 {
            let prev_pk = key_bytes(&sigs[idx - 1]);
            match prev_pk.cmp(pk) {
                Ordering::Less => {}
                Ordering::Equal => {
                    return Err(CollectionError::UnsortedOrDuplicateKeys {
                        field,
                        index: idx,
                        kind: LinkOrderViolation::Duplicate,
                    });
                }
                Ordering::Greater => {
                    return Err(CollectionError::UnsortedOrDuplicateKeys {
                        field,
                        index: idx,
                        kind: LinkOrderViolation::Unsorted,
                    });
                }
            }
        }
    }
    Ok(())
}
