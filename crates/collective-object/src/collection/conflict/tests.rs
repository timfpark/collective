//! Focused unit tests for ADR 0013 conflict/equivocation proof codecs, direct
//! verifiers, and order-independent classifiers (`collection::conflict`).

use alloc::collections::BTreeSet;
use alloc::format;
use alloc::vec;
use alloc::vec::Vec;

use sha2::{Digest, Sha256};

use crate::cid::{Cid, CidVersion, HashAlgorithm};
use crate::codec::{
    CompressionCodec, EncryptionCodec, PayloadCodecHeader, PayloadCodecVersion, SerializationCodec,
};
use crate::collection::{
    CollectionBoundKind, CollectionBounds, CollectionError, CollectionFaultAttribution,
    CollectionFormatField, CollectionId, CollectionIdVersion, CollectionRecordKind,
    ConcurrentHeadConflict, ConflictBounds, ConflictVersion, EncodedGenesisPolicy,
    EncodedPolicyRecord, EndorsementVersion, EquivocationProof, GenesisCidFormat,
    GovernancePublicKey, GovernanceSignature, HeadConflictClassification, HeadHash, HeadPosition,
    HeadVersion, PolicyChainInput, PolicyChainStep, PolicyConflictClassification,
    PolicyEndorsement, PolicyFormatSpec, PolicyLinkage, PolicyRecord, PolicyRecordParams,
    PolicySchema, PublisherPublicKey, PublisherSignature, SignatureBytes, SignedHead,
    SignedHeadParams, ThresholdRole, UnsupportedFormatReason, VerifiedPolicyChain,
    canonicalize_governance_keys, canonicalize_governance_signatures, canonicalize_publisher_keys,
    canonicalize_publisher_signatures, classify_head_conflict, classify_policy_conflict,
    decode_concurrent_head_conflict, decode_equivocation_proof, decode_governance_fork_conflict,
    decode_policy_equivocation_proof, encode_concurrent_head_conflict, encode_equivocation_proof,
    encode_genesis_policy_object, encode_governance_fork_conflict,
    encode_policy_equivocation_proof, encode_policy_record_payload, encode_successor_policy_object,
    policy_endorsement_signing_transcript, signed_head_signing_transcript,
    verify_concurrent_head_conflict, verify_equivocation_proof, verify_governance_fork_conflict,
    verify_policy_chain, verify_policy_equivocation_proof,
};
use crate::envelope::EnvelopeVersion;
use crate::error::{LinkOrderViolation, ObjectBounds};
use crate::id::FormatPolicy;
use crate::wire::append_envelope_prefix;

const GOV_SIG_DOMAIN: &[u8] = b"unit-gov-sig-v1\x00";
const PUB_SIG_DOMAIN: &[u8] = b"unit-pub-sig-v1\x00";

fn test_gov_key(tag: u8) -> GovernancePublicKey {
    let mut raw = [0u8; 32];
    for (i, slot) in raw.iter_mut().enumerate() {
        *slot = tag.wrapping_add(i as u8);
    }
    GovernancePublicKey::from_slice(&raw, &CollectionBounds::DRAFT_DEFAULT).expect("valid gov key")
}

fn test_pub_key(tag: u8) -> PublisherPublicKey {
    let mut raw = [0u8; 32];
    for (i, slot) in raw.iter_mut().enumerate() {
        *slot = tag.wrapping_add(i as u8);
    }
    PublisherPublicKey::from_slice(&raw, &CollectionBounds::DRAFT_DEFAULT).expect("valid pub key")
}

fn sign_gov(pk: &GovernancePublicKey, transcript: &[u8]) -> GovernanceSignature {
    let mut h = Sha256::new();
    h.update(GOV_SIG_DOMAIN);
    h.update(pk.as_bytes());
    h.update(transcript);
    let sig = SignatureBytes::from_slice(&h.finalize(), &CollectionBounds::DRAFT_DEFAULT)
        .expect("valid sig");
    GovernanceSignature {
        public_key: pk.clone(),
        signature: sig,
    }
}

fn verify_gov(pk: &GovernancePublicKey, transcript: &[u8], sig: &[u8]) -> bool {
    let mut h = Sha256::new();
    h.update(GOV_SIG_DOMAIN);
    h.update(pk.as_bytes());
    h.update(transcript);
    h.finalize().as_slice() == sig
}

fn sign_pub(pk: &PublisherPublicKey, transcript: &[u8]) -> PublisherSignature {
    let mut h = Sha256::new();
    h.update(PUB_SIG_DOMAIN);
    h.update(pk.as_bytes());
    h.update(transcript);
    let sig = SignatureBytes::from_slice(&h.finalize(), &CollectionBounds::DRAFT_DEFAULT)
        .expect("valid sig");
    PublisherSignature {
        public_key: pk.clone(),
        signature: sig,
    }
}

fn verify_pub(pk: &PublisherPublicKey, transcript: &[u8], sig: &[u8]) -> bool {
    let mut h = Sha256::new();
    h.update(PUB_SIG_DOMAIN);
    h.update(pk.as_bytes());
    h.update(transcript);
    h.finalize().as_slice() == sig
}

fn test_cid(label: &[u8]) -> Cid {
    Cid::from_raw_bytes(CidVersion::DRAFT_V1, HashAlgorithm::DRAFT_SHA256, label)
        .expect("valid cid")
}

fn test_head_hash(alg: HashAlgorithm, byte: u8) -> HeadHash {
    let len = alg.digest_len().expect("known hash");
    HeadHash::from_parts(alg, &vec![byte; len]).expect("valid head hash")
}

fn make_genesis(
    salt_byte: u8,
    next_format: PolicyFormatSpec,
    gov_threshold: u16,
    gov_keys: Vec<GovernancePublicKey>,
    pub_threshold: u16,
    pub_keys: Vec<PublisherPublicKey>,
) -> (PolicyRecord, EncodedGenesisPolicy, VerifiedPolicyChain) {
    let record = PolicyRecord::new(
        PolicyRecordParams {
            policy_schema: PolicySchema::V1,
            policy_seq: 0,
            linkage: PolicyLinkage::Genesis {
                genesis_salt: [salt_byte; 32],
                genesis_cid_format: GenesisCidFormat::DRAFT_V1_SHA256,
            },
            next_policy_format: next_format,
            governance_threshold: gov_threshold,
            governance_keys: canonicalize_governance_keys(gov_keys),
            publisher_threshold: pub_threshold,
            publisher_keys: canonicalize_publisher_keys(pub_keys),
            min_head_seq: 1,
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid genesis");
    let encoded = encode_genesis_policy_object(
        &record,
        CollectionIdVersion::DRAFT_V1,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode genesis");
    let chain = verify_policy_chain(
        &encoded.collection_id,
        PolicyChainInput::genesis_only(&encoded.raw_bytes),
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("verify genesis");
    (record, encoded, chain)
}

#[allow(clippy::too_many_arguments)]
fn make_successor(
    collection_id: &CollectionId,
    policy_seq: u64,
    prev_policy_cid: &Cid,
    mandated: PolicyFormatSpec,
    next_format: PolicyFormatSpec,
    gov_threshold: u16,
    gov_keys: Vec<GovernancePublicKey>,
    pub_threshold: u16,
    pub_keys: Vec<PublisherPublicKey>,
    min_head_seq: u64,
    endorsers: &[&GovernancePublicKey],
) -> (EncodedPolicyRecord, PolicyEndorsement) {
    let record = PolicyRecord::new(
        PolicyRecordParams {
            policy_schema: mandated.policy_schema.clone(),
            policy_seq,
            linkage: PolicyLinkage::Successor {
                collection_id: collection_id.clone(),
                prev_policy_cid: prev_policy_cid.clone(),
            },
            next_policy_format: next_format,
            governance_threshold: gov_threshold,
            governance_keys: canonicalize_governance_keys(gov_keys),
            publisher_threshold: pub_threshold,
            publisher_keys: canonicalize_publisher_keys(pub_keys),
            min_head_seq,
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid successor");
    let encoded = encode_successor_policy_object(
        &record,
        mandated,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode successor");
    let endorsement = endorse_policy(collection_id, policy_seq, &encoded.policy_cid, endorsers);
    (encoded, endorsement)
}

fn endorse_policy(
    collection_id: &CollectionId,
    policy_seq: u64,
    policy_cid: &Cid,
    endorsers: &[&GovernancePublicKey],
) -> PolicyEndorsement {
    let transcript = policy_endorsement_signing_transcript(collection_id, policy_seq, policy_cid);
    let sigs =
        canonicalize_governance_signatures(endorsers.iter().map(|pk| sign_gov(pk, &transcript)));
    PolicyEndorsement::new(
        EndorsementVersion::DRAFT_V1,
        collection_id.clone(),
        policy_seq,
        policy_cid.clone(),
        sigs,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid endorsement")
}

#[allow(clippy::too_many_arguments)]
fn make_signed_head(
    chain: &VerifiedPolicyChain,
    policy_seq: u64,
    seq: u64,
    target_cid: Cid,
    prev_head_hash: Option<HeadHash>,
    history_index: Option<Cid>,
    issued_at: Option<u64>,
    valid_until: Option<u64>,
    signers: &[&PublisherPublicKey],
) -> SignedHead {
    let entry = chain.entry_at(policy_seq).expect("epoch exists");
    let placeholder_sig = SignatureBytes::from_slice(&[0xFF; 32], &CollectionBounds::DRAFT_DEFAULT)
        .expect("placeholder");
    let dummy = SignedHead::new(
        SignedHeadParams {
            head_version: HeadVersion::DRAFT_V1,
            collection_id: chain.collection_id().clone(),
            policy_seq,
            policy_cid: entry.policy_cid.clone(),
            seq,
            target_cid: target_cid.clone(),
            prev_head_hash: prev_head_hash.clone(),
            history_index: history_index.clone(),
            issued_at,
            valid_until,
            publisher_signatures: vec![PublisherSignature {
                public_key: signers[0].clone(),
                signature: placeholder_sig,
            }],
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("dummy head");
    let transcript = signed_head_signing_transcript(&dummy);
    let sigs =
        canonicalize_publisher_signatures(signers.iter().map(|pk| sign_pub(pk, &transcript)));
    SignedHead::new(
        SignedHeadParams {
            head_version: HeadVersion::DRAFT_V1,
            collection_id: chain.collection_id().clone(),
            policy_seq,
            policy_cid: entry.policy_cid.clone(),
            seq,
            target_cid,
            prev_head_hash,
            history_index,
            issued_at,
            valid_until,
            publisher_signatures: sigs,
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid signed head")
}

#[test]
fn equivalent_head_and_policy_endorsement_subsets_merge_without_false_forks() {
    let g1 = test_gov_key(0x10);
    let g2 = test_gov_key(0x20);
    let g3 = test_gov_key(0x30);
    let p1 = test_pub_key(0xA0);
    let p2 = test_pub_key(0xB0);
    let p3 = test_pub_key(0xC0);

    let (_, gen_enc, chain) = make_genesis(
        0x11,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        2,
        vec![g1.clone(), g2.clone(), g3.clone()],
        2,
        vec![p1.clone(), p2.clone(), p3.clone()],
    );

    // Equivalent PolicyRecord(1) signed by G1+G2 and G1+G3 -> Equivalent with union {G1, G2, G3}.
    let (p1_enc, end_ab) = make_successor(
        &gen_enc.collection_id,
        1,
        &gen_enc.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        2,
        vec![g1.clone(), g2.clone(), g3.clone()],
        2,
        vec![p1.clone(), p2.clone(), p3.clone()],
        1,
        &[&g1, &g2],
    );
    let end_ac = endorse_policy(&gen_enc.collection_id, 1, &p1_enc.policy_cid, &[&g1, &g3]);

    let step_ab = PolicyChainStep {
        raw_policy_bytes: &p1_enc.raw_bytes,
        endorsement: &end_ab,
    };
    let step_ac = PolicyChainStep {
        raw_policy_bytes: &p1_enc.raw_bytes,
        endorsement: &end_ac,
    };

    let res_12 = classify_policy_conflict(
        1,
        &[step_ab, step_ac],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("equivalent merge");
    let res_21 = classify_policy_conflict(
        1,
        &[step_ac, step_ab],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("equivalent merge reversed");
    assert_eq!(res_12, res_21);

    let PolicyConflictClassification::Equivalent { candidate } = res_12 else {
        panic!("expected Equivalent policy classification");
    };
    assert_eq!(candidate.policy_cid, p1_enc.policy_cid);
    assert_eq!(candidate.verified_signers, BTreeSet::from([g1, g2, g3]));
    assert_eq!(candidate.endorsement.governance_signatures().len(), 3);

    // Equivalent SignedHead at (0, 1) signed by P1+P2 and P1+P3 -> Equivalent with union {P1, P2, P3}.
    let h_ab = make_signed_head(
        &chain,
        0,
        1,
        test_cid(b"commit-c1"),
        None,
        None,
        Some(1_700_000_000),
        Some(1_700_003_600),
        &[&p1, &p2],
    );
    let h_ac = make_signed_head(
        &chain,
        0,
        1,
        test_cid(b"commit-c1"),
        None,
        None,
        Some(1_700_000_000),
        Some(1_700_003_600),
        &[&p1, &p3],
    );

    let h_res_12 = classify_head_conflict(
        &[h_ab.clone(), h_ac.clone()],
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("equivalent head merge");
    let h_res_21 = classify_head_conflict(
        &[h_ac, h_ab],
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("equivalent head merge reversed");
    assert_eq!(h_res_12, h_res_21);

    let HeadConflictClassification::Equivalent { candidate } = h_res_12 else {
        panic!("expected Equivalent head classification");
    };
    assert_eq!(candidate.verified_signers, BTreeSet::from([p1, p2, p3]));
    assert_eq!(candidate.head.publisher_signatures().len(), 3);
}

#[test]
fn head_conflict_2of4_escalates_order_independently_across_all_6_permutations() {
    let g1 = test_gov_key(0x10);
    let p1 = test_pub_key(0xA0);
    let p2 = test_pub_key(0xB0);
    let p3 = test_pub_key(0xC0);
    let p4 = test_pub_key(0xD0);

    let (_, _, chain) = make_genesis(
        0x22,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g1],
        2,
        vec![p1.clone(), p2.clone(), p3.clone(), p4.clone()],
    );

    // Body A signed by {P1, P2}, duplicate Body A signed by {P1, P3}, Body B signed by {P3, P4}.
    let h_a_12 = make_signed_head(
        &chain,
        0,
        5,
        test_cid(b"target-a"),
        Some(test_head_hash(HashAlgorithm::DRAFT_SHA256, 0x11)),
        Some(test_cid(b"hist-a")),
        Some(100),
        Some(200),
        &[&p1, &p2],
    );
    let h_a_13 = make_signed_head(
        &chain,
        0,
        5,
        test_cid(b"target-a"),
        Some(test_head_hash(HashAlgorithm::DRAFT_SHA256, 0x11)),
        Some(test_cid(b"hist-a")),
        Some(100),
        Some(200),
        &[&p1, &p3],
    );
    let h_b_34 = make_signed_head(
        &chain,
        0,
        5,
        test_cid(b"target-b"),
        Some(test_head_hash(HashAlgorithm::DRAFT_SHA256, 0x11)),
        None,
        Some(105),
        Some(250),
        &[&p3, &p4],
    );

    // First verify {h_a_12, h_b_34} alone is a disjoint ConcurrentHeadConflict.
    let disjoint = classify_head_conflict(
        &[h_a_12.clone(), h_b_34.clone()],
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("disjoint 2-of-4");
    let HeadConflictClassification::Concurrent { conflict, .. } = disjoint else {
        panic!("expected ConcurrentHeadConflict before duplicate arrival");
    };
    assert_eq!(conflict.candidates().len(), 2);

    // Now test ALL 6 permutations of [h_a_12, h_a_13, h_b_34] PLUS incremental escalation from conflict.
    let all = [&h_a_12, &h_a_13, &h_b_34];
    let perms = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut canonical_wire: Option<Vec<u8>> = None;
    for perm in perms {
        let batch = vec![
            all[perm[0]].clone(),
            all[perm[1]].clone(),
            all[perm[2]].clone(),
        ];
        let classified = classify_head_conflict(
            &batch,
            &chain,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_pub,
        )
        .expect("escalated equivocation");
        let HeadConflictClassification::Equivocation {
            proof,
            offending_keys,
            candidates,
        } = classified
        else {
            panic!("expected Equivocation for permutation {perm:?}");
        };
        assert_eq!(offending_keys, BTreeSet::from([p3.clone()]));
        assert_eq!(candidates.len(), 2);

        let wire = encode_equivocation_proof(
            &proof,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("encode proof");
        let decoded = decode_equivocation_proof(
            &wire,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("decode proof");
        assert_eq!(decoded, proof);

        let verified = verify_equivocation_proof(
            &decoded,
            &chain,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_pub,
        )
        .expect("direct verify proof");
        assert_eq!(verified.offending_keys, BTreeSet::from([p3.clone()]));

        match &canonical_wire {
            None => canonical_wire = Some(wire),
            Some(expected) => {
                assert_eq!(&wire, expected, "order-dependent wire bytes for {perm:?}")
            }
        }
    }

    // Incremental escalation from stored ConcurrentHeadConflict + arriving duplicate h_a_13.
    let mut incremental = conflict.candidates().to_vec();
    incremental.push(h_a_13);
    let escalated = classify_head_conflict(
        &incremental,
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("incremental escalation");
    let HeadConflictClassification::Equivocation { proof, .. } = escalated else {
        panic!("expected incremental escalation to Equivocation");
    };
    let inc_wire = encode_equivocation_proof(
        &proof,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode incremental proof");
    assert_eq!(inc_wire, canonical_wire.expect("set"));
}

#[test]
fn policy_conflict_2of4_escalates_order_independently_and_1of2_forks_cleanly() {
    let g1 = test_gov_key(0x10);
    let g2 = test_gov_key(0x20);
    let g3 = test_gov_key(0x30);
    let g4 = test_gov_key(0x40);
    let p1 = test_pub_key(0xA0);

    // 1) Default 1-of-2 governance -> GovernanceForkConflict.
    let (_, gen12, chain12) = make_genesis(
        0x31,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g1.clone(), g2.clone()],
        1,
        vec![p1.clone()],
    );
    let (p1a_12, end12_a) = make_successor(
        &gen12.collection_id,
        1,
        &gen12.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g1.clone()],
        1,
        vec![p1.clone()],
        1,
        &[&g1],
    );
    let (p1b_12, end12_b) = make_successor(
        &gen12.collection_id,
        1,
        &gen12.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g2.clone()],
        1,
        vec![p1.clone()],
        2,
        &[&g2],
    );
    let fork12 = classify_policy_conflict(
        1,
        &[
            PolicyChainStep {
                raw_policy_bytes: &p1b_12.raw_bytes,
                endorsement: &end12_b,
            },
            PolicyChainStep {
                raw_policy_bytes: &p1a_12.raw_bytes,
                endorsement: &end12_a,
            },
        ],
        &chain12,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("1-of-2 fork");
    let PolicyConflictClassification::GovernanceFork { conflict, .. } = fork12 else {
        panic!("expected GovernanceForkConflict for default 1-of-2");
    };
    assert_eq!(conflict.endorsements().len(), 2);
    let raw_ordered: Vec<&[u8]> = conflict
        .endorsements()
        .iter()
        .map(|e| {
            if e.policy_cid() == &p1a_12.policy_cid {
                p1a_12.raw_bytes.as_slice()
            } else {
                p1b_12.raw_bytes.as_slice()
            }
        })
        .collect();
    let verified_fork = verify_governance_fork_conflict(
        &conflict,
        &raw_ordered,
        &chain12,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("direct verify 1-of-2 fork");
    assert_eq!(verified_fork.candidates.len(), 2);

    // 2) 2-of-4 governance: {G1, G2} on P1a vs {G3, G4} on P1b -> GovernanceFork;
    //    then duplicate P1a endorsed by {G1, G3} -> order-independent escalation to PolicyEquivocationProof!
    let (_, gen24, chain24) = make_genesis(
        0x32,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone()],
        1,
        vec![p1.clone()],
    );
    let (p1a, end_a_12) = make_successor(
        &gen24.collection_id,
        1,
        &gen24.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        2,
        vec![g1.clone(), g2.clone(), g3.clone()],
        1,
        vec![p1.clone()],
        1,
        &[&g1, &g2],
    );
    let end_a_13 = endorse_policy(&gen24.collection_id, 1, &p1a.policy_cid, &[&g1, &g3]);
    let (p1b, end_b_34) = make_successor(
        &gen24.collection_id,
        1,
        &gen24.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        2,
        vec![g2.clone(), g3.clone(), g4.clone()],
        1,
        vec![p1],
        10,
        &[&g3, &g4],
    );

    let step_a12 = PolicyChainStep {
        raw_policy_bytes: &p1a.raw_bytes,
        endorsement: &end_a_12,
    };
    let step_a13 = PolicyChainStep {
        raw_policy_bytes: &p1a.raw_bytes,
        endorsement: &end_a_13,
    };
    let step_b34 = PolicyChainStep {
        raw_policy_bytes: &p1b.raw_bytes,
        endorsement: &end_b_34,
    };

    let all = [step_a12, step_a13, step_b34];
    let perms = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut canonical_wire: Option<Vec<u8>> = None;
    for perm in perms {
        let res = classify_policy_conflict(
            1,
            &[all[perm[0]], all[perm[1]], all[perm[2]]],
            &chain24,
            &ObjectBounds::DRAFT_DEFAULT,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_gov,
        )
        .expect("escalated policy equivocation");
        let PolicyConflictClassification::Equivocation {
            proof,
            offending_keys,
            ..
        } = res
        else {
            panic!("expected PolicyEquivocationProof for perm {perm:?}");
        };
        assert_eq!(offending_keys, BTreeSet::from([g3.clone()]));
        let wire = encode_policy_equivocation_proof(
            &proof,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("encode policy proof");
        let decoded = decode_policy_equivocation_proof(
            &wire,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("decode policy proof");
        assert_eq!(decoded, proof);

        let (raw_a, raw_b) = if decoded.endorsement_a().policy_cid() == &p1a.policy_cid {
            (p1a.raw_bytes.as_slice(), p1b.raw_bytes.as_slice())
        } else {
            (p1b.raw_bytes.as_slice(), p1a.raw_bytes.as_slice())
        };
        let verified = verify_policy_equivocation_proof(
            &decoded,
            raw_a,
            raw_b,
            &chain24,
            &ObjectBounds::DRAFT_DEFAULT,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_gov,
        )
        .expect("direct verify policy proof");
        assert_eq!(verified.offending_keys, BTreeSet::from([g3.clone()]));

        match &canonical_wire {
            None => canonical_wire = Some(wire),
            Some(expected) => assert_eq!(&wire, expected),
        }
    }
}

#[test]
fn three_way_1of3_head_conflict_preserves_full_canonical_bodies_and_round_trips() {
    let g1 = test_gov_key(0x10);
    let p1 = test_pub_key(0xA0);
    let p2 = test_pub_key(0xB0);
    let p3 = test_pub_key(0xC0);
    let (_, _, chain) = make_genesis(
        0x44,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g1],
        1,
        vec![p1.clone(), p2.clone(), p3.clone()],
    );

    let h1 = make_signed_head(
        &chain,
        0,
        7,
        test_cid(b"commit-1"),
        Some(test_head_hash(HashAlgorithm::DRAFT_SHA256, 0x01)),
        Some(test_cid(b"history-index-1")),
        Some(1_700_000_000),
        Some(1_700_010_000),
        &[&p1],
    );
    let h2 = make_signed_head(
        &chain,
        0,
        7,
        test_cid(b"commit-2"),
        Some(test_head_hash(HashAlgorithm::DRAFT_SHA256, 0x02)),
        None,
        Some(1_700_000_050),
        None,
        &[&p2],
    );
    let h3 = make_signed_head(
        &chain,
        0,
        7,
        test_cid(b"commit-1"), // Same target_cid as h1, distinct metadata!
        None,
        Some(test_cid(b"history-index-3")),
        Some(1_700_000_099),
        Some(1_700_020_000),
        &[&p3],
    );

    let res = classify_head_conflict(
        &[h3.clone(), h1.clone(), h2.clone()],
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("3-way concurrent conflict");
    let HeadConflictClassification::Concurrent {
        conflict,
        candidates,
    } = res
    else {
        panic!("expected 3-way ConcurrentHeadConflict");
    };
    assert_eq!(conflict.candidates().len(), 3);
    assert_eq!(candidates.len(), 3);
    assert_eq!(conflict.distinct_target_cids().len(), 2);

    let wire = encode_concurrent_head_conflict(
        &conflict,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode 3-way");
    let decoded = decode_concurrent_head_conflict(
        &wire,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode 3-way");
    assert_eq!(decoded, conflict);

    // Every single canonical head body field is preserved verbatim across wire round-trip.
    for original in [&h1, &h2, &h3] {
        assert!(decoded.candidates().contains(original));
    }

    let verified = verify_concurrent_head_conflict(
        &decoded,
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("verify 3-way");
    assert_eq!(verified.candidates.len(), 3);
}

#[test]
fn pre_classification_policy_format_spec_separates_noncanonical_from_unsupported() {
    let g1 = test_gov_key(0x10);
    let g2 = test_gov_key(0x20);
    let p1 = test_pub_key(0xA0);

    // 1) Mandated SHA-256, but candidate B is hashed under SHA-512 -> NonCanonicalFormat (NEVER fork!).
    let (_, gen_enc, chain) = make_genesis(
        0x51,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g1.clone(), g2.clone()],
        1,
        vec![p1.clone()],
    );
    let (p1_canon, end_canon) = make_successor(
        &gen_enc.collection_id,
        1,
        &gen_enc.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g1.clone(), g2.clone()],
        1,
        vec![p1.clone()],
        1,
        &[&g1],
    );
    // Same raw bytes hashed with SHA-512 instead of mandated SHA-256.
    let sha512_cid = Cid::from_raw_bytes(
        CidVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA512,
        &p1_canon.raw_bytes,
    )
    .expect("sha512 cid");
    let end_noncanon = endorse_policy(&gen_enc.collection_id, 1, &sha512_cid, &[&g2]);

    let err = classify_policy_conflict(
        1,
        &[
            PolicyChainStep {
                raw_policy_bytes: &p1_canon.raw_bytes,
                endorsement: &end_canon,
            },
            PolicyChainStep {
                raw_policy_bytes: &p1_canon.raw_bytes,
                endorsement: &end_noncanon,
            },
        ],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect_err("non-canonical hash must not produce a fork");
    assert_eq!(
        err,
        CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::HashAlgorithm,
            expected: HashAlgorithm::DRAFT_SHA256.as_u8(),
            actual: HashAlgorithm::DRAFT_SHA512.as_u8(),
        }
    );
    assert_eq!(
        err.fault_attribution(),
        CollectionFaultAttribution::Protocol
    );

    // 2) Candidate B has compressed PolicyRecord object -> NonCanonicalFormat (CompressionCodec).
    let rec_b = PolicyRecord::new(
        PolicyRecordParams {
            policy_schema: PolicySchema::V1,
            policy_seq: 1,
            linkage: PolicyLinkage::Successor {
                collection_id: gen_enc.collection_id.clone(),
                prev_policy_cid: gen_enc.policy_cid.clone(),
            },
            next_policy_format: PolicyFormatSpec::NAMESPACED_V1_SHA256,
            governance_threshold: 1,
            governance_keys: canonicalize_governance_keys(vec![g1.clone(), g2.clone()]),
            publisher_threshold: 1,
            publisher_keys: vec![p1.clone()],
            min_head_seq: 2,
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("rec_b");
    let mut compressed_raw = Vec::new();
    append_envelope_prefix(
        EnvelopeVersion::DRAFT_V1,
        core::slice::from_ref(&gen_enc.policy_cid),
        &mut compressed_raw,
    );
    let comp_hdr = PayloadCodecHeader::new_with_policy(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::DRAFT_V1,
        EncryptionCodec::NONE,
        FormatPolicy::AllowDraft,
    )
    .expect("header");
    compressed_raw.extend_from_slice(&comp_hdr.to_bytes());
    compressed_raw.extend_from_slice(&encode_policy_record_payload(&rec_b));
    let comp_cid = Cid::from_raw_bytes(
        CidVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA256,
        &compressed_raw,
    )
    .expect("comp cid");
    let end_comp = endorse_policy(&gen_enc.collection_id, 1, &comp_cid, &[&g2]);

    let err = classify_policy_conflict(
        1,
        &[
            PolicyChainStep {
                raw_policy_bytes: &p1_canon.raw_bytes,
                endorsement: &end_canon,
            },
            PolicyChainStep {
                raw_policy_bytes: &compressed_raw,
                endorsement: &end_comp,
            },
        ],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect_err("compressed policy must be rejected as NonCanonicalFormat");
    assert_eq!(
        err,
        CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::CompressionCodec,
            expected: CompressionCodec::NONE.as_u8(),
            actual: CompressionCodec::DRAFT_V1.as_u8(),
        }
    );

    // 3) Unrecognized scheduled next_policy_format (hash 0x82) -> UnsupportedFormat (PolicyGap), NEVER fork!
    let future_spec = PolicyFormatSpec {
        hash_algorithm: HashAlgorithm::from_u8(0x82),
        ..PolicyFormatSpec::NAMESPACED_V1_SHA256
    };
    let (_, _, future_chain) = make_genesis(0x52, future_spec, 1, vec![g1, g2], 1, vec![p1]);
    let err = classify_policy_conflict(
        1,
        &[PolicyChainStep {
            raw_policy_bytes: &p1_canon.raw_bytes,
            endorsement: &end_canon,
        }],
        &future_chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect_err("unrecognized scheduled format must yield UnsupportedFormat");
    assert_eq!(
        err,
        CollectionError::UnsupportedFormat {
            field: CollectionFormatField::HashAlgorithm,
            id: 0x82,
            reason: UnsupportedFormatReason::Unknown,
        }
    );
    assert_eq!(
        err.fault_attribution(),
        CollectionFaultAttribution::PolicyGap
    );
}

#[test]
fn durable_policy_rejects_all_four_draft_conflict_records_and_debug_redacts_keys() {
    let g1 = test_gov_key(0x10);
    let g2 = test_gov_key(0x20);
    let p1 = test_pub_key(0xA0);
    let p2 = test_pub_key(0xB0);

    let (_, gen_enc, chain) = make_genesis(
        0x66,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g1.clone(), g2.clone()],
        1,
        vec![p1.clone(), p2.clone()],
    );

    let h_a = make_signed_head(
        &chain,
        0,
        1,
        test_cid(b"ta"),
        None,
        None,
        Some(10),
        Some(20),
        &[&p1],
    );
    let h_b = make_signed_head(
        &chain,
        0,
        1,
        test_cid(b"tb"),
        None,
        None,
        Some(10),
        Some(30),
        &[&p1],
    );
    let h_c = make_signed_head(
        &chain,
        0,
        1,
        test_cid(b"tb"),
        None,
        None,
        Some(10),
        Some(30),
        &[&p2],
    );

    let HeadConflictClassification::Equivocation {
        proof: eq_proof, ..
    } = classify_head_conflict(
        &[h_a.clone(), h_b],
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("eq")
    else {
        panic!("expected eq");
    };
    let HeadConflictClassification::Concurrent {
        conflict: conc_head,
        ..
    } = classify_head_conflict(
        &[h_a, h_c],
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("conc")
    else {
        panic!("expected conc");
    };

    let (p1a, end_a1) = make_successor(
        &gen_enc.collection_id,
        1,
        &gen_enc.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g1.clone()],
        1,
        vec![p1.clone()],
        1,
        &[&g1],
    );
    let (p1b, end_b1) = make_successor(
        &gen_enc.collection_id,
        1,
        &gen_enc.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g2.clone()],
        1,
        vec![p1],
        2,
        &[&g1],
    );
    let end_b2 = endorse_policy(&gen_enc.collection_id, 1, &p1b.policy_cid, &[&g2]);

    let PolicyConflictClassification::Equivocation { proof: pol_eq, .. } =
        classify_policy_conflict(
            1,
            &[
                PolicyChainStep {
                    raw_policy_bytes: &p1a.raw_bytes,
                    endorsement: &end_a1,
                },
                PolicyChainStep {
                    raw_policy_bytes: &p1b.raw_bytes,
                    endorsement: &end_b1,
                },
            ],
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_gov,
        )
        .expect("pol eq")
    else {
        panic!("expected pol eq");
    };
    let PolicyConflictClassification::GovernanceFork {
        conflict: gov_fork, ..
    } = classify_policy_conflict(
        1,
        &[
            PolicyChainStep {
                raw_policy_bytes: &p1a.raw_bytes,
                endorsement: &end_a1,
            },
            PolicyChainStep {
                raw_policy_bytes: &p1b.raw_bytes,
                endorsement: &end_b2,
            },
        ],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("gov fork")
    else {
        panic!("expected gov fork");
    };

    let eq_wire = encode_equivocation_proof(
        &eq_proof,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc");
    let conc_wire = encode_concurrent_head_conflict(
        &conc_head,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc");
    let peq_wire = encode_policy_equivocation_proof(
        &pol_eq,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc");
    let gfork_wire = encode_governance_fork_conflict(
        &gov_fork,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc");

    let expected_durable_err = CollectionError::UnsupportedFormat {
        field: CollectionFormatField::ConflictVersion,
        id: ConflictVersion::DRAFT_V1.as_u8(),
        reason: UnsupportedFormatReason::DraftNotAllowed,
    };
    assert_eq!(
        decode_equivocation_proof(
            &eq_wire,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly
        )
        .unwrap_err(),
        expected_durable_err
    );
    assert_eq!(
        decode_concurrent_head_conflict(
            &conc_wire,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly
        )
        .unwrap_err(),
        expected_durable_err
    );
    assert_eq!(
        decode_policy_equivocation_proof(
            &peq_wire,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly
        )
        .unwrap_err(),
        expected_durable_err
    );
    assert_eq!(
        decode_governance_fork_conflict(
            &gfork_wire,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly
        )
        .unwrap_err(),
        expected_durable_err
    );

    // Cross-record-kind separation
    assert_eq!(
        decode_equivocation_proof(
            &conc_wire,
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft
        )
        .unwrap_err(),
        CollectionError::UnexpectedRecordKind {
            expected: CollectionRecordKind::EquivocationProof,
            actual: CollectionRecordKind::ConcurrentHeadConflict,
        }
    );

    // Redacted Debug output: zero raw key/sig hex bytes leaked.
    let dbg_eq = format!("{eq_proof:?}");
    let dbg_pol = format!("{pol_eq:?}");
    assert!(dbg_eq.contains("PublisherPublicKey(len=32)"));
    assert!(dbg_eq.contains("SignatureBytes(len=32)"));
    assert!(!dbg_eq.contains("a0a1a2"));
    assert!(dbg_pol.contains("GovernancePublicKey(len=32)"));
    assert!(!dbg_pol.contains("101112"));
}

#[test]
fn tight_proof_byte_bounds_fallback_selects_canonical_minimal_overlap_subset() {
    let g1 = test_gov_key(0x10);
    let p1 = test_pub_key(0xA0);
    let p2 = test_pub_key(0xB0);
    let p3 = test_pub_key(0xC0);
    let p4 = test_pub_key(0xD0);

    let (_, _, chain) = make_genesis(
        0x77,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        1,
        vec![g1],
        2,
        vec![p1.clone(), p2.clone(), p3.clone(), p4.clone()],
    );

    let h_a_12 = make_signed_head(
        &chain,
        0,
        1,
        test_cid(b"a"),
        None,
        None,
        None,
        None,
        &[&p1, &p2],
    );
    let h_a_13 = make_signed_head(
        &chain,
        0,
        1,
        test_cid(b"a"),
        None,
        None,
        None,
        None,
        &[&p1, &p3],
    );
    let h_b_34 = make_signed_head(
        &chain,
        0,
        1,
        test_cid(b"b"),
        None,
        None,
        None,
        None,
        &[&p3, &p4],
    );

    // Exact 2-sig head size fits each input, but NOT a 3-sig merged head.
    let two_sig_len = crate::collection::encode_signed_head(
        &h_a_12,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc")
    .len();
    let tight_coll = CollectionBounds {
        max_signed_head_bytes: two_sig_len,
        ..CollectionBounds::DRAFT_DEFAULT
    };

    let classified = classify_head_conflict(
        &[h_a_12, h_b_34, h_a_13],
        &chain,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("tight bound fallback must still produce self-proving proof");
    let HeadConflictClassification::Equivocation {
        proof,
        offending_keys,
        ..
    } = classified
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(offending_keys, BTreeSet::from([p3.clone()]));
    assert_eq!(proof.overlapping_signers(), BTreeSet::from([p3.clone()]));
    assert_eq!(proof.head_a().publisher_signatures().len(), 2);
    assert_eq!(proof.head_b().publisher_signatures().len(), 2);

    let verified = verify_equivocation_proof(
        &proof,
        &chain,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("fallback proof verifies cleanly");
    assert_eq!(verified.offending_keys, BTreeSet::from([p3]));
}

#[test]
fn late_arriving_proofs_verify_against_historical_policy_epoch_and_bounds_reject_oversize() {
    let g1 = test_gov_key(0x10);
    let g2 = test_gov_key(0x20);
    let g3 = test_gov_key(0x30);
    let p1 = test_pub_key(0xA0);
    let p2 = test_pub_key(0xB0);

    let (_, gen_enc, _) = make_genesis(
        0x88,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        2,
        vec![g1.clone(), g2.clone(), g3.clone()],
        1,
        vec![p1.clone(), p2.clone()],
    );
    let (p1_enc, end1) = make_successor(
        &gen_enc.collection_id,
        1,
        &gen_enc.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA512,
        2,
        vec![g1.clone(), g2.clone(), g3.clone()],
        1,
        vec![p1.clone(), p2.clone()],
        1,
        &[&g1, &g2],
    );
    let (p2_enc, end2) = make_successor(
        &gen_enc.collection_id,
        2,
        &p1_enc.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA512,
        PolicyFormatSpec::NAMESPACED_V1_SHA512,
        2,
        vec![g1.clone(), g2.clone(), g3.clone()],
        1,
        vec![p2.clone()], // p1 revoked in epoch 2!
        1,
        &[&g1, &g3],
    );

    let full_chain = verify_policy_chain(
        &gen_enc.collection_id,
        PolicyChainInput::new(
            &gen_enc.raw_bytes,
            &[
                PolicyChainStep {
                    raw_policy_bytes: &p1_enc.raw_bytes,
                    endorsement: &end1,
                },
                PolicyChainStep {
                    raw_policy_bytes: &p2_enc.raw_bytes,
                    endorsement: &end2,
                },
            ],
        ),
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("full 3-epoch chain");

    // Late-arriving epoch-0 publisher equivocation proof by p1 verifies even though chain is at epoch 2 (where p1 is revoked).
    let h0_a = make_signed_head(
        &full_chain,
        0,
        1,
        test_cid(b"e0-a"),
        None,
        None,
        None,
        None,
        &[&p1],
    );
    let h0_b = make_signed_head(
        &full_chain,
        0,
        1,
        test_cid(b"e0-b"),
        None,
        None,
        None,
        None,
        &[&p1],
    );
    let HeadConflictClassification::Equivocation {
        proof: late_head_proof,
        ..
    } = classify_head_conflict(
        &[h0_a, h0_b],
        &full_chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("epoch 0 proof")
    else {
        panic!("expected eq");
    };
    let verified = verify_equivocation_proof(
        &late_head_proof,
        &full_chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("late-arriving epoch 0 proof verifies");
    assert_eq!(verified.position, HeadPosition::new(0, 1));
    assert_eq!(verified.offending_keys, BTreeSet::from([p1]));

    // Late-arriving epoch-1 policy equivocation proof verifies even though chain is at epoch 2.
    let (p1_rival, end1_rival) = make_successor(
        &gen_enc.collection_id,
        1,
        &gen_enc.policy_cid,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        2,
        vec![g1.clone(), g2, g3],
        1,
        vec![p2],
        99,
        &[&g1, &test_gov_key(0x30)],
    );
    let PolicyConflictClassification::Equivocation {
        proof: late_pol_proof,
        ..
    } = classify_policy_conflict(
        1,
        &[
            PolicyChainStep {
                raw_policy_bytes: &p1_enc.raw_bytes,
                endorsement: &end1,
            },
            PolicyChainStep {
                raw_policy_bytes: &p1_rival.raw_bytes,
                endorsement: &end1_rival,
            },
        ],
        &full_chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("late policy proof")
    else {
        panic!("expected policy eq");
    };
    let (ra, rb) = if late_pol_proof.endorsement_a().policy_cid() == &p1_enc.policy_cid {
        (p1_enc.raw_bytes.as_slice(), p1_rival.raw_bytes.as_slice())
    } else {
        (p1_rival.raw_bytes.as_slice(), p1_enc.raw_bytes.as_slice())
    };
    let verified_pol = verify_policy_equivocation_proof(
        &late_pol_proof,
        ra,
        rb,
        &full_chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("late policy proof verifies");
    assert_eq!(verified_pol.policy_seq, 1);
    assert_eq!(verified_pol.offending_keys, BTreeSet::from([g1]));

    // Tight wire byte bound triggers exact BoundsExceeded.
    let wire = encode_equivocation_proof(
        &late_head_proof,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc");
    let tight = ConflictBounds {
        max_equivocation_proof_bytes: wire.len() - 1,
        ..ConflictBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        decode_equivocation_proof(
            &wire,
            &CollectionBounds::DRAFT_DEFAULT,
            &tight,
            FormatPolicy::AllowDraft
        )
        .unwrap_err(),
        CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EquivocationProofBytes,
            actual: wire.len(),
            limit: wire.len() - 1,
        }
    );

    // Structural ordering & overlap error sanity checks.
    assert_eq!(
        EquivocationProof::new(
            ConflictVersion::DRAFT_V1,
            late_head_proof.head_b().clone(),
            late_head_proof.head_a().clone(),
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap_err(),
        CollectionError::UnsortedOrDuplicateCandidates {
            index: 1,
            kind: LinkOrderViolation::Unsorted,
        }
    );
    assert_eq!(
        ConcurrentHeadConflict::new(
            ConflictVersion::DRAFT_V1,
            vec![
                late_head_proof.head_a().clone(),
                late_head_proof.head_b().clone()
            ],
            &CollectionBounds::DRAFT_DEFAULT,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap_err(),
        CollectionError::OverlappingSigners {
            role: ThresholdRole::Publisher,
            candidate_index: 1,
        }
    );
}
