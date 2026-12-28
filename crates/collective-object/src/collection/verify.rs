//! Pure, clock-free verifiers for ADR 0013 policy chains and signed heads
//! (`verify_policy_chain`, `verify_signed_head`).
//!
//! Callers supply explicit key-role-separated verification callbacks
//! (`&GovernancePublicKey` for [`PolicyEndorsement`] and `&PublisherPublicKey`
//! for [`SignedHead`]) with no permissive fallback and zero wall-clock access.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use crate::cid::{Cid, HashAlgorithm};
use crate::codec::{CompressionCodec, EncryptionCodec, SerializationCodec};
use crate::collection::error::{
    CollectionBoundKind, CollectionBounds, CollectionError, CollectionFormatField, ThresholdRole,
    UnsupportedFormatReason,
};
use crate::collection::head::{HeadHash, HeadPosition, SignedHead};
use crate::collection::id::{
    CollectionId, check_cid_version_supported, check_envelope_version_supported,
    check_payload_codec_version_supported, check_serialization_codec_supported,
};
use crate::collection::policy::{
    GovernancePublicKey, PolicyEndorsement, PolicyRecord, PublisherPublicKey,
};
use crate::collection::wire::{
    compute_signed_head_hash, decode_policy_payload, policy_endorsement_signing_transcript,
    signed_head_signing_transcript,
};
use crate::entity::CoreFormat;
use crate::envelope::EnvelopeVersion;
use crate::error::{BoundKind, ObjectBounds, ObjectError};
use crate::id::FormatPolicy;
use crate::wire::{decode_envelope, decode_payload_codec_header};

/// Local durability anchor `(accepted_policy_seq, accepted_policy_cid)`
/// optionally passed to [`verify_policy_chain`] to enforce policy anti-rollback
/// and canonical chain continuity (ADR 0013).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyAnchor {
    pub accepted_policy_seq: u64,
    pub accepted_policy_cid: Cid,
}

impl PolicyAnchor {
    /// Constructs a [`PolicyAnchor`].
    #[must_use]
    pub const fn new(accepted_policy_seq: u64, accepted_policy_cid: Cid) -> Self {
        Self {
            accepted_policy_seq,
            accepted_policy_cid,
        }
    }
}

/// One successor step (`policy_seq >= 1`) in a policy chain: exact raw
/// immutable [`PolicyRecord`] stored-object bytes paired with its detached
/// [`PolicyEndorsement`].
#[derive(Clone, Copy, Debug)]
pub struct PolicyChainStep<'a> {
    pub raw_policy_bytes: &'a [u8],
    pub endorsement: &'a PolicyEndorsement,
}

/// Unverified policy-chain inputs passed to [`verify_policy_chain`]: exact raw
/// `GenesisPolicy` stored-object bytes plus ordered successor steps
/// (`policy_seq = 1..=m`).
#[derive(Clone, Copy, Debug)]
pub struct PolicyChainInput<'a> {
    pub genesis_raw_bytes: &'a [u8],
    pub successors: &'a [PolicyChainStep<'a>],
}

impl<'a> PolicyChainInput<'a> {
    /// Constructs a [`PolicyChainInput`] from genesis bytes and successor steps.
    #[must_use]
    pub const fn new(genesis_raw_bytes: &'a [u8], successors: &'a [PolicyChainStep<'a>]) -> Self {
        Self {
            genesis_raw_bytes,
            successors,
        }
    }

    /// Constructs a genesis-only (`policy_seq == 0`) [`PolicyChainInput`].
    #[must_use]
    pub const fn genesis_only(genesis_raw_bytes: &'a [u8]) -> Self {
        Self {
            genesis_raw_bytes,
            successors: &[],
        }
    }
}

/// Verified entry in a [`VerifiedPolicyChain`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedPolicyEntry {
    pub record: PolicyRecord,
    pub policy_cid: Cid,
    pub epoch_hash_algorithm: HashAlgorithm,
    pub verified_governance_signers: BTreeSet<GovernancePublicKey>,
}

/// Output of [`verify_policy_chain`]: the fully verified immutable
/// `PolicyRecord` chain from `GenesisPolicy` (`policy_seq == 0`) through the
/// active epoch (`policy_seq == m`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedPolicyChain {
    collection_id: CollectionId,
    entries: Vec<VerifiedPolicyEntry>,
}

impl VerifiedPolicyChain {
    /// Returns the verified self-certifying `CollectionId`.
    #[must_use]
    pub const fn collection_id(&self) -> &CollectionId {
        &self.collection_id
    }

    /// Returns all verified policy entries ordered by `policy_seq` (`0..=m`).
    #[must_use]
    pub fn entries(&self) -> &[VerifiedPolicyEntry] {
        &self.entries
    }

    /// Returns the active (highest-epoch) verified policy entry.
    #[must_use]
    pub fn active_entry(&self) -> &VerifiedPolicyEntry {
        self.entries
            .last()
            .expect("VerifiedPolicyChain always contains GenesisPolicy")
    }

    /// Returns the active [`PolicyRecord`].
    #[must_use]
    pub fn active_policy(&self) -> &PolicyRecord {
        &self.active_entry().record
    }

    /// Returns the active epoch's canonical `Cid(PolicyRecord)`.
    #[must_use]
    pub fn active_policy_cid(&self) -> &Cid {
        &self.active_entry().policy_cid
    }

    /// Returns the active `policy_seq`.
    #[must_use]
    pub fn active_policy_seq(&self) -> u64 {
        self.active_entry().record.policy_seq()
    }

    /// Returns the active epoch's canonical [`HashAlgorithm`] (governing
    /// `policy_cid`, `head_hash`, and `prev_head_hash`).
    #[must_use]
    pub fn active_hash_algorithm(&self) -> HashAlgorithm {
        self.active_entry().epoch_hash_algorithm
    }

    /// Returns the verified entry at `policy_seq`, if present in this chain.
    #[must_use]
    pub fn entry_at(&self, policy_seq: u64) -> Option<&VerifiedPolicyEntry> {
        usize::try_from(policy_seq)
            .ok()
            .and_then(|idx| self.entries.get(idx))
    }

    /// Returns the local [`PolicyAnchor`] corresponding to this chain's active tip.
    #[must_use]
    pub fn as_anchor(&self) -> PolicyAnchor {
        PolicyAnchor::new(self.active_policy_seq(), self.active_policy_cid().clone())
    }

    /// Authenticate the next contiguous step of a paged chain without
    /// rechecking the prefix. Use the same bounds, policy and verifier as
    /// for genesis. A failed step leaves the verified prefix unchanged.
    pub fn verify_and_append<F>(
        &mut self,
        step: PolicyChainStep<'_>,
        object_bounds: &ObjectBounds,
        collection_bounds: &CollectionBounds,
        policy: FormatPolicy,
        mut verify_governance: F,
    ) -> Result<(), CollectionError>
    where
        F: FnMut(&GovernancePublicKey, &[u8], &[u8]) -> bool,
    {
        collection_bounds.validate()?;
        if self.entries.len() >= collection_bounds.max_policy_chain_len {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::PolicyChainLength,
                actual: self.entries.len() + 1,
                limit: collection_bounds.max_policy_chain_len,
            });
        }
        let entry = verify_successor_step(
            self.collection_id(),
            self.entries.len() as u64,
            self.active_entry(),
            step,
            object_bounds,
            collection_bounds,
            policy,
            &mut verify_governance,
        )?;
        self.entries.push(entry);
        Ok(())
    }
}

/// Relationship between a verified [`SignedHead`]'s position `(policy_seq, seq)`
/// and `local_head_pos` (ADR 0013).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum HeadOrdering {
    /// `incoming_pos > local_head_pos` (or `local_head_pos == None`): advances
    /// `latest_verified_head`.
    Advances,
    /// `incoming_pos == local_head_pos`: idempotent signer union if `head_hash`
    /// matches a stored candidate, or conflict classification if distinct.
    Equal,
}

/// Output of [`verify_signed_head`] (pure, clock-free).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedSignedHead {
    pub position: HeadPosition,
    pub ordering: HeadOrdering,
    pub head_hash: HeadHash,
    pub verified_publisher_signers: BTreeSet<PublisherPublicKey>,
}

/// Pure, clock-free verifier for a legacy ADR 0013 policy chain from `GenesisPolicy`
/// (`policy_seq == 0`) through `successors` (`policy_seq == 1..=m`).
/// Use [`CoreFormat::verify_policy_chain`] to opt into namespaced policies.
///
/// Enforces:
/// 1. Self-certifying `CollectionId` binding over exact raw `GenesisPolicy` bytes
///    (`H_col(raw_bytes(P_0)) == expected_collection_id`).
/// 2. Strict `+1` `policy_seq` continuity and exact `ObjectEnvelope.links`
///    (`[]` at `0`, `[prev_policy_cid]` for `seq >= 1`).
/// 3. Mandated per-position `GenesisCidFormat` and `PolicyFormatSpec`
///    (`UnsupportedFormat` on un-upgraded hosts before parsing;
///    `NonCanonicalFormat` before any fork classification), including two-epoch
///    `H1 -> H2` hash migrations and mixed-hash `prev_policy_cid` linking.
/// 4. Detached [`PolicyEndorsement`] quorum verification against
///    `PolicyRecord(k - 1).governance_keys` via the explicit governance
///    signature callback `verify_governance(public_key, transcript, signature)`.
/// 5. Optional local [`PolicyAnchor`] anti-rollback and canonical continuity.
///
/// # Errors
///
/// Returns the exact [`CollectionError`] and [`crate::CollectionFaultAttribution`]
/// defined in `spec/formats/draft-collection-v0.md`.
pub fn verify_policy_chain<F>(
    expected_collection_id: &CollectionId,
    input: PolicyChainInput<'_>,
    anchor: Option<&PolicyAnchor>,
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
    verify_governance: F,
) -> Result<VerifiedPolicyChain, CollectionError>
where
    F: FnMut(&GovernancePublicKey, &[u8], &[u8]) -> bool,
{
    CoreFormat::Legacy.verify_policy_chain(
        expected_collection_id,
        input,
        anchor,
        object_bounds,
        collection_bounds,
        policy,
        verify_governance,
    )
}

impl CoreFormat {
    /// Require a policy serialization enabled by this reader. Also use this
    /// before fetching policies against a chain verified by another reader.
    pub fn check_policy_serialization(
        self,
        serialization: SerializationCodec,
        policy: FormatPolicy,
    ) -> Result<(), CollectionError> {
        check_serialization_codec_supported(serialization, self.supported(), policy)
    }

    /// As [`verify_policy_chain`], but allow namespaced genesis records when
    /// opted in. The authenticated serialization fixes the chain layout. A
    /// future pin is checked for support only on entry to the next epoch.
    #[allow(clippy::too_many_arguments)]
    pub fn verify_policy_chain<F>(
        self,
        expected_collection_id: &CollectionId,
        input: PolicyChainInput<'_>,
        anchor: Option<&PolicyAnchor>,
        object_bounds: &ObjectBounds,
        collection_bounds: &CollectionBounds,
        policy: FormatPolicy,
        mut verify_governance: F,
    ) -> Result<VerifiedPolicyChain, CollectionError>
    where
        F: FnMut(&GovernancePublicKey, &[u8], &[u8]) -> bool,
    {
        collection_bounds.validate()?;

        let chain_len =
            1usize
                .checked_add(input.successors.len())
                .ok_or(CollectionError::BoundsExceeded {
                    kind: CollectionBoundKind::PolicyChainLength,
                    actual: usize::MAX,
                    limit: collection_bounds.max_policy_chain_len,
                })?;
        if chain_len > collection_bounds.max_policy_chain_len {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::PolicyChainLength,
                actual: chain_len,
                limit: collection_bounds.max_policy_chain_len,
            });
        }

        let mut entries = Vec::with_capacity(chain_len);
        let genesis_entry = verify_genesis_step(
            self,
            expected_collection_id,
            input.genesis_raw_bytes,
            object_bounds,
            collection_bounds,
            policy,
        )?;
        entries.push(genesis_entry);

        let mut chain = VerifiedPolicyChain {
            collection_id: expected_collection_id.clone(),
            entries,
        };
        for &step in input.successors {
            chain.verify_and_append(
                step,
                object_bounds,
                collection_bounds,
                policy,
                &mut verify_governance,
            )?;
        }

        if let Some(anchor) = anchor {
            let tip_seq = chain.active_policy_seq();
            if tip_seq < anchor.accepted_policy_seq {
                return Err(CollectionError::PolicyRollback {
                    incoming_policy_seq: tip_seq,
                    accepted_policy_seq: anchor.accepted_policy_seq,
                });
            }
            let anchor_idx = usize::try_from(anchor.accepted_policy_seq).map_err(|_| {
                CollectionError::PolicyRollback {
                    incoming_policy_seq: tip_seq,
                    accepted_policy_seq: anchor.accepted_policy_seq,
                }
            })?;
            let at_anchor = &chain.entries[anchor_idx];
            if at_anchor.policy_cid != anchor.accepted_policy_cid {
                return Err(CollectionError::PolicyAnchorMismatch {
                    policy_seq: anchor.accepted_policy_seq,
                    expected_policy_cid: anchor.accepted_policy_cid.clone(),
                    actual_policy_cid: at_anchor.policy_cid.clone(),
                });
            }
        }

        Ok(chain)
    }
}

fn verify_genesis_step(
    reader: CoreFormat,
    expected_collection_id: &CollectionId,
    genesis_raw_bytes: &[u8],
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<VerifiedPolicyEntry, CollectionError> {
    expected_collection_id.verify_genesis_policy_bytes(
        genesis_raw_bytes,
        object_bounds.max_raw_object_bytes,
        policy,
    )?;

    let (&env_raw, _) =
        genesis_raw_bytes
            .split_first()
            .ok_or(CollectionError::MalformedEncoding {
                detail: "GenesisPolicy object is empty",
            })?;
    check_envelope_version_supported(EnvelopeVersion::from_u8(env_raw), policy)?;

    let envelope = decode_envelope(genesis_raw_bytes, object_bounds, policy)
        .map_err(map_object_envelope_err)?;

    let (codec_header, payload_bytes) = decode_payload_codec_header(envelope.payload_section())
        .map_err(|_| CollectionError::MalformedEncoding {
            detail: "GenesisPolicy payload_section shorter than 4-byte codec header",
        })?;

    // Compression and encryption are unconditionally NONE on every PolicyRecord.
    if codec_header.compression() != CompressionCodec::NONE {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::CompressionCodec,
            expected: CompressionCodec::NONE.as_u8(),
            actual: codec_header.compression().as_u8(),
        });
    }
    if codec_header.encryption() != EncryptionCodec::NONE {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::EncryptionCodec,
            expected: EncryptionCodec::NONE.as_u8(),
            actual: codec_header.encryption().as_u8(),
        });
    }
    check_payload_codec_version_supported(codec_header.version(), policy)?;
    reader.check_policy_serialization(codec_header.serialization(), policy)?;
    let format = match codec_header.serialization() {
        SerializationCodec::DRAFT_CANONICAL_V1 => CoreFormat::Legacy,
        SerializationCodec::DRAFT_NAMESPACED_V1 => CoreFormat::NamespacedV1,
        _ => unreachable!("serialization checked against the enabled policy layouts"),
    };
    let record = format.decode_policy_record_payload(
        payload_bytes,
        object_bounds,
        collection_bounds,
        policy,
    )?;

    if record.policy_seq() != 0 {
        return Err(CollectionError::PolicySequenceMismatch {
            expected: 0,
            actual: record.policy_seq(),
        });
    }
    let genesis_cid_format =
        record
            .genesis_cid_format()
            .ok_or(CollectionError::MalformedEncoding {
                detail: "GenesisPolicy missing genesis_cid_format",
            })?;

    // Genesis visible links must be strictly empty.
    if !envelope.links().is_empty() {
        return Err(CollectionError::LinkMismatch {
            missing: Vec::new(),
            extra: envelope.links().to_vec(),
        });
    }

    if genesis_cid_format.hash_algorithm != expected_collection_id.hash_algorithm() {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::HashAlgorithm,
            expected: expected_collection_id.hash_algorithm().as_u8(),
            actual: genesis_cid_format.hash_algorithm.as_u8(),
        });
    }
    check_cid_version_supported(genesis_cid_format.cid_version, policy)?;

    let policy_cid = Cid::from_raw_bytes(
        genesis_cid_format.cid_version,
        genesis_cid_format.hash_algorithm,
        genesis_raw_bytes,
    )
    .map_err(|_| CollectionError::UnsupportedFormat {
        field: CollectionFormatField::CidVersion,
        id: genesis_cid_format.cid_version.as_u8(),
        reason: UnsupportedFormatReason::Unknown,
    })?;

    Ok(VerifiedPolicyEntry {
        record,
        policy_cid,
        epoch_hash_algorithm: genesis_cid_format.hash_algorithm,
        verified_governance_signers: BTreeSet::new(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn verify_successor_step<F>(
    expected_collection_id: &CollectionId,
    expected_seq: u64,
    prev: &VerifiedPolicyEntry,
    step: PolicyChainStep<'_>,
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
    verify_governance: &mut F,
) -> Result<VerifiedPolicyEntry, CollectionError>
where
    F: FnMut(&GovernancePublicKey, &[u8], &[u8]) -> bool,
{
    let mandated = prev.record.next_policy_format();
    // An unknown schedule is a policy gap before any inspection of this step.
    mandated.validate_supported(policy)?;

    let endorsement = step.endorsement;
    endorsement.validate(collection_bounds, policy)?;
    if endorsement.collection_id() != expected_collection_id {
        return Err(CollectionError::CollectionIdMismatch {
            expected: expected_collection_id.clone(),
            actual: endorsement.collection_id().clone(),
        });
    }
    if endorsement.policy_seq() != expected_seq {
        return Err(CollectionError::PolicySequenceMismatch {
            expected: expected_seq,
            actual: endorsement.policy_seq(),
        });
    }
    if endorsement.policy_cid().version() != mandated.cid_version {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::CidVersion,
            expected: mandated.cid_version.as_u8(),
            actual: endorsement.policy_cid().version().as_u8(),
        });
    }
    if endorsement.policy_cid().hash_algorithm() != mandated.hash_algorithm {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::HashAlgorithm,
            expected: mandated.hash_algorithm.as_u8(),
            actual: endorsement.policy_cid().hash_algorithm().as_u8(),
        });
    }

    // Step 1: raw-byte CID verification strictly precedes parsing (Peer fault).
    endorsement
        .policy_cid()
        .verify_raw_bytes_within_bounds(step.raw_policy_bytes, object_bounds, policy)
        .map_err(map_step1_cid_err)?;

    // Mandated outer format canonicality checks (PostCid / Protocol).
    let (&env_raw, _) =
        step.raw_policy_bytes
            .split_first()
            .ok_or(CollectionError::MalformedEncoding {
                detail: "PolicyRecord object is empty",
            })?;
    if EnvelopeVersion::from_u8(env_raw) != mandated.envelope_version {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::EnvelopeVersion,
            expected: mandated.envelope_version.as_u8(),
            actual: env_raw,
        });
    }

    let envelope = decode_envelope(step.raw_policy_bytes, object_bounds, policy)
        .map_err(map_object_envelope_err)?;

    let (codec_header, payload_bytes) = decode_payload_codec_header(envelope.payload_section())
        .map_err(|_| CollectionError::MalformedEncoding {
            detail: "PolicyRecord payload_section shorter than 4-byte codec header",
        })?;

    if codec_header.version() != mandated.payload_codec_version {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::PayloadCodecVersion,
            expected: mandated.payload_codec_version.as_u8(),
            actual: codec_header.version().as_u8(),
        });
    }
    if codec_header.serialization() != mandated.serialization_codec {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::SerializationCodec,
            expected: mandated.serialization_codec.as_u8(),
            actual: codec_header.serialization().as_u8(),
        });
    }
    if codec_header.compression() != CompressionCodec::NONE {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::CompressionCodec,
            expected: CompressionCodec::NONE.as_u8(),
            actual: codec_header.compression().as_u8(),
        });
    }
    if codec_header.encryption() != EncryptionCodec::NONE {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::EncryptionCodec,
            expected: EncryptionCodec::NONE.as_u8(),
            actual: codec_header.encryption().as_u8(),
        });
    }

    let record = decode_policy_payload(
        prev.record.format(),
        payload_bytes,
        Some(&mandated.policy_version),
        object_bounds,
        collection_bounds,
        policy,
    )?;

    if record.policy_seq() != expected_seq {
        return Err(CollectionError::PolicySequenceMismatch {
            expected: expected_seq,
            actual: record.policy_seq(),
        });
    }
    let rec_col_id = record
        .collection_id()
        .ok_or(CollectionError::MalformedEncoding {
            detail: "successor PolicyRecord missing collection_id",
        })?;
    if rec_col_id != expected_collection_id {
        return Err(CollectionError::CollectionIdMismatch {
            expected: expected_collection_id.clone(),
            actual: rec_col_id.clone(),
        });
    }
    let rec_prev = record
        .prev_policy_cid()
        .ok_or(CollectionError::MalformedEncoding {
            detail: "successor PolicyRecord missing prev_policy_cid",
        })?;
    if rec_prev != &prev.policy_cid {
        return Err(CollectionError::PrevPolicyCidMismatch {
            expected: prev.policy_cid.clone(),
            actual: rec_prev.clone(),
        });
    }

    envelope
        .verify_required_links([&prev.policy_cid])
        .map_err(map_link_mismatch_err)?;

    // Verify detached PolicyEndorsement quorum against PolicyRecord(k - 1).
    let transcript = policy_endorsement_signing_transcript(
        expected_collection_id,
        expected_seq,
        endorsement.policy_cid(),
    );
    let authorized_keys = prev.record.governance_keys();
    let mut verified_signers = BTreeSet::new();
    for (sig_idx, gov_sig) in endorsement.governance_signatures().iter().enumerate() {
        if authorized_keys.binary_search(&gov_sig.public_key).is_err() {
            return Err(CollectionError::UnauthorizedSigner {
                role: ThresholdRole::Governance,
                index: sig_idx,
            });
        }
        if !verify_governance(
            &gov_sig.public_key,
            &transcript,
            gov_sig.signature.as_bytes(),
        ) {
            return Err(CollectionError::InvalidSignature {
                role: ThresholdRole::Governance,
                index: sig_idx,
            });
        }
        verified_signers.insert(gov_sig.public_key.clone());
    }

    let required = usize::from(prev.record.governance_threshold());
    if verified_signers.len() < required {
        return Err(CollectionError::InsufficientQuorum {
            role: ThresholdRole::Governance,
            verified: verified_signers.len(),
            required,
        });
    }

    Ok(VerifiedPolicyEntry {
        record,
        policy_cid: endorsement.policy_cid().clone(),
        epoch_hash_algorithm: mandated.hash_algorithm,
        verified_governance_signers: verified_signers,
    })
}

/// Pure, clock-free verifier for an ADR 0013 [`SignedHead`] against an already
/// verified [`VerifiedPolicyChain`] and optional local head position floor.
///
/// Never reads wall-clock time and never rejects a head solely because
/// `valid_until` has passed; call [`crate::evaluate_head_freshness`] separately
/// with an explicitly injected timestamp for soft `STALE HEAD WARNING` reporting.
///
/// # Errors
///
/// Returns the exact [`CollectionError`] defined in
/// `spec/formats/draft-collection-v0.md`.
pub fn verify_signed_head<F>(
    head: &SignedHead,
    verified_chain: &VerifiedPolicyChain,
    local_head_pos: Option<HeadPosition>,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
    mut verify_publisher: F,
) -> Result<VerifiedSignedHead, CollectionError>
where
    F: FnMut(&PublisherPublicKey, &[u8], &[u8]) -> bool,
{
    head.validate(collection_bounds, policy)?;

    if head.collection_id() != verified_chain.collection_id() {
        return Err(CollectionError::CollectionIdMismatch {
            expected: verified_chain.collection_id().clone(),
            actual: head.collection_id().clone(),
        });
    }

    let active_entry = verified_chain.active_entry();
    let active_seq = active_entry.record.policy_seq();

    if head.policy_seq() < active_seq {
        let floor = match local_head_pos {
            Some(pos) if pos.policy_seq >= active_seq => pos,
            _ => HeadPosition::new(active_seq, active_entry.record.min_head_seq()),
        };
        return Err(CollectionError::HeadRollback {
            incoming: head.position(),
            floor,
        });
    }
    if head.policy_seq() > active_seq {
        return Err(CollectionError::UnknownPolicyEpoch {
            head_policy_seq: head.policy_seq(),
            active_policy_seq: active_seq,
        });
    }

    let (head_hash, verified_signers) = verify_signed_head_against_entry(
        head,
        verified_chain.collection_id(),
        active_entry,
        collection_bounds,
        policy,
        &mut verify_publisher,
    )?;
    let incoming = head.position();

    let ordering = match local_head_pos {
        Some(local_pos) if incoming < local_pos => {
            return Err(CollectionError::HeadRollback {
                incoming,
                floor: local_pos,
            });
        }
        Some(local_pos) if incoming == local_pos => HeadOrdering::Equal,
        _ => HeadOrdering::Advances,
    };

    Ok(VerifiedSignedHead {
        position: incoming,
        ordering,
        head_hash,
        verified_publisher_signers: verified_signers,
    })
}

/// Verifies a [`SignedHead`] against a specific already-verified policy epoch
/// entry (without applying `local_head_pos` rollback rejection, so both
/// `verify_signed_head` and direct conflict-proof / classifier verifiers share
/// one exact validation pipeline).
pub(crate) fn verify_signed_head_against_entry<F>(
    head: &SignedHead,
    expected_collection_id: &CollectionId,
    entry: &VerifiedPolicyEntry,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
    verify_publisher: &mut F,
) -> Result<(HeadHash, BTreeSet<PublisherPublicKey>), CollectionError>
where
    F: FnMut(&PublisherPublicKey, &[u8], &[u8]) -> bool,
{
    head.validate(collection_bounds, policy)?;

    if head.collection_id() != expected_collection_id {
        return Err(CollectionError::CollectionIdMismatch {
            expected: expected_collection_id.clone(),
            actual: head.collection_id().clone(),
        });
    }
    if head.policy_seq() != entry.record.policy_seq() {
        return Err(CollectionError::PolicySequenceMismatch {
            expected: entry.record.policy_seq(),
            actual: head.policy_seq(),
        });
    }

    if head.policy_cid().version() != entry.policy_cid.version() {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::CidVersion,
            expected: entry.policy_cid.version().as_u8(),
            actual: head.policy_cid().version().as_u8(),
        });
    }
    if head.policy_cid().hash_algorithm() != entry.policy_cid.hash_algorithm() {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::HashAlgorithm,
            expected: entry.policy_cid.hash_algorithm().as_u8(),
            actual: head.policy_cid().hash_algorithm().as_u8(),
        });
    }
    if head.policy_cid() != &entry.policy_cid {
        return Err(CollectionError::PolicyCidMismatch {
            expected: entry.policy_cid.clone(),
            actual: head.policy_cid().clone(),
        });
    }

    if let Some(prev_hash) = head.prev_head_hash()
        && prev_hash.hash_algorithm() != entry.epoch_hash_algorithm
    {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::PrevHeadHashAlgorithm,
            expected: entry.epoch_hash_algorithm.as_u8(),
            actual: prev_hash.hash_algorithm().as_u8(),
        });
    }

    if head.seq() < entry.record.min_head_seq() {
        return Err(CollectionError::HeadSeqBelowPolicyMin {
            seq: head.seq(),
            min_head_seq: entry.record.min_head_seq(),
        });
    }

    // Verify publisher signatures before any downstream ordering/classification
    // so forged signatures are never misclassified as valid rollbacks or forks.
    let transcript = signed_head_signing_transcript(head);
    let authorized_keys = entry.record.publisher_keys();
    let mut verified_signers = BTreeSet::new();
    for (sig_idx, pub_sig) in head.publisher_signatures().iter().enumerate() {
        if authorized_keys.binary_search(&pub_sig.public_key).is_err() {
            return Err(CollectionError::UnauthorizedSigner {
                role: ThresholdRole::Publisher,
                index: sig_idx,
            });
        }
        if !verify_publisher(
            &pub_sig.public_key,
            &transcript,
            pub_sig.signature.as_bytes(),
        ) {
            return Err(CollectionError::InvalidSignature {
                role: ThresholdRole::Publisher,
                index: sig_idx,
            });
        }
        verified_signers.insert(pub_sig.public_key.clone());
    }

    let required = usize::from(entry.record.publisher_threshold());
    if verified_signers.len() < required {
        return Err(CollectionError::InsufficientQuorum {
            role: ThresholdRole::Publisher,
            verified: verified_signers.len(),
            required,
        });
    }

    let head_hash = compute_signed_head_hash(head, entry.epoch_hash_algorithm, policy)?;
    Ok((head_hash, verified_signers))
}

fn map_step1_cid_err(err: ObjectError) -> CollectionError {
    match err {
        ObjectError::RawObjectTooLarge { actual, limit } => {
            CollectionError::RawRecordTooLarge { actual, limit }
        }
        ObjectError::CidMismatch { expected, actual } => {
            CollectionError::CidMismatch { expected, actual }
        }
        ObjectError::UnsupportedCidVersion { version } => CollectionError::UnsupportedFormat {
            field: CollectionFormatField::CidVersion,
            id: version.as_u8(),
            reason: if version.is_draft() {
                UnsupportedFormatReason::DraftNotAllowed
            } else {
                UnsupportedFormatReason::Unknown
            },
        },
        ObjectError::UnsupportedHashAlgorithm { algorithm } => CollectionError::UnsupportedFormat {
            field: CollectionFormatField::HashAlgorithm,
            id: algorithm.as_u8(),
            reason: if algorithm.is_draft() {
                UnsupportedFormatReason::DraftNotAllowed
            } else {
                UnsupportedFormatReason::Unknown
            },
        },
        _ => CollectionError::MalformedEncoding {
            detail: "policy CID verification failed",
        },
    }
}

fn map_object_envelope_err(err: ObjectError) -> CollectionError {
    match err {
        ObjectError::UnknownEnvelopeVersion { version } => CollectionError::UnsupportedFormat {
            field: CollectionFormatField::EnvelopeVersion,
            id: version.as_u8(),
            reason: if version.is_supported() && version.is_draft() {
                UnsupportedFormatReason::DraftNotAllowed
            } else {
                UnsupportedFormatReason::Unknown
            },
        },
        ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual,
            limit,
        } => CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::RawObjectBytes,
            actual,
            limit,
        },
        ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual,
            limit,
        } => CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::LinkCount,
            actual,
            limit,
        },
        ObjectError::BoundsExceeded { actual, limit, .. } => CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::DecompressedBytes,
            actual,
            limit,
        },
        ObjectError::MalformedEncoding { detail } => CollectionError::MalformedEncoding { detail },
        _ => CollectionError::MalformedEncoding {
            detail: "malformed PolicyRecord ObjectEnvelope",
        },
    }
}

fn map_link_mismatch_err(err: ObjectError) -> CollectionError {
    match err {
        ObjectError::LinkMismatch { missing, extra } => {
            CollectionError::LinkMismatch { missing, extra }
        }
        _ => CollectionError::MalformedEncoding {
            detail: "PolicyRecord envelope link verification failed",
        },
    }
}
