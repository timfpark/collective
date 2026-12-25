//! Regression tests for ADR 0013 conflict classifier evidence retention and
//! deterministic size-aware quorum subset selection under tight wire bounds.
//!
//! Covers:
//! - Duplicate-first and rival-first incremental delivery under tight
//!   `max_signed_head_bytes`, `max_endorsement_bytes`,
//!   `max_concurrent_head_conflict_bytes`, and
//!   `max_governance_fork_conflict_bytes` bounds (including equivalent merges,
//!   disjoint intermediate states, and subsequent escalation to equivocation).
//! - Variable-length publisher and governance public keys and signatures
//!   (including same-key variable-length signature alternatives where a longer
//!   signature is lexicographically smaller than a shorter one) under
//!   individual-record and combined-proof byte bounds, verifying delivery-order
//!   independence across all batch permutations and incremental arrival orders.

use std::collections::BTreeSet;

use collective_object::{
    Cid, CidVersion, CollectionBounds, CollectionError, ConflictBounds, ConflictVersion,
    EncodedGenesisPolicy, EncodedPolicyRecord, EndorsementVersion, EquivocationProof, FormatPolicy,
    GenesisCidFormat, GovernancePublicKey, GovernanceSignature, HashAlgorithm,
    HeadConflictClassification, HeadVersion, ObjectBounds, PolicyChainInput, PolicyChainStep,
    PolicyConflictClassification, PolicyEndorsement, PolicyEquivocationProof, PolicyFormatSpec,
    PolicyLinkage, PolicyRecord, PolicyRecordParams, PolicyVersion, PublisherPublicKey,
    PublisherSignature, RetainedPolicyCandidate, SignatureBytes, SignedHead, SignedHeadParams,
    ThresholdRole, VerifiedPolicyChain, canonicalize_governance_keys,
    canonicalize_governance_signatures, canonicalize_publisher_keys,
    canonicalize_publisher_signatures, classify_head_conflict, classify_head_conflict_incremental,
    classify_policy_conflict, classify_policy_conflict_incremental,
    encode_concurrent_head_conflict, encode_equivocation_proof, encode_genesis_policy_object,
    encode_governance_fork_conflict, encode_policy_endorsement, encode_policy_equivocation_proof,
    encode_signed_head, encode_signed_head_body, encode_successor_policy_object,
    policy_endorsement_signing_transcript, signed_head_signing_transcript,
    verify_concurrent_head_conflict, verify_equivocation_proof, verify_governance_fork_conflict,
    verify_policy_chain, verify_policy_equivocation_proof,
};
use sha2::{Digest, Sha256};

const GOV_SIG_DOMAIN: &[u8] = b"reg-gov-sig-v1\x00";
const PUB_SIG_DOMAIN: &[u8] = b"reg-pub-sig-v1\x00";

fn gov_key(tag: u8, len: usize) -> GovernancePublicKey {
    let raw: Vec<u8> = (0..len).map(|i| tag.wrapping_add(i as u8)).collect();
    GovernancePublicKey::from_slice(&raw, &CollectionBounds::DRAFT_DEFAULT).expect("gov key")
}

fn pub_key(tag: u8, len: usize) -> PublisherPublicKey {
    let raw: Vec<u8> = (0..len).map(|i| tag.wrapping_add(i as u8)).collect();
    PublisherPublicKey::from_slice(&raw, &CollectionBounds::DRAFT_DEFAULT).expect("pub key")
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

fn make_genesis(
    salt_byte: u8,
    gov_threshold: u16,
    gov_keys: Vec<GovernancePublicKey>,
    pub_threshold: u16,
    pub_keys: Vec<PublisherPublicKey>,
) -> (EncodedGenesisPolicy, VerifiedPolicyChain) {
    let record = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 0,
            linkage: PolicyLinkage::Genesis {
                genesis_salt: [salt_byte; 32],
                genesis_cid_format: GenesisCidFormat::DRAFT_V1_SHA256,
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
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
        collective_object::CollectionIdVersion::DRAFT_V1,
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
    (encoded, chain)
}

fn make_successor(
    genesis: &EncodedGenesisPolicy,
    gov_threshold: u16,
    gov_keys: Vec<GovernancePublicKey>,
    pub_keys: Vec<PublisherPublicKey>,
    min_head_seq: u64,
    endorsers: &[&GovernancePublicKey],
) -> (EncodedPolicyRecord, PolicyEndorsement) {
    let record = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 1,
            linkage: PolicyLinkage::Successor {
                collection_id: genesis.collection_id.clone(),
                prev_policy_cid: genesis.policy_cid.clone(),
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
            governance_threshold: gov_threshold,
            governance_keys: canonicalize_governance_keys(gov_keys),
            publisher_threshold: 1,
            publisher_keys: canonicalize_publisher_keys(pub_keys),
            min_head_seq,
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid successor");
    let encoded = encode_successor_policy_object(
        &record,
        PolicyFormatSpec::DRAFT_V1_SHA256,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode successor");
    let endorsement = endorse_policy(genesis, &encoded.policy_cid, endorsers);
    (encoded, endorsement)
}

fn endorse_policy(
    genesis: &EncodedGenesisPolicy,
    policy_cid: &Cid,
    endorsers: &[&GovernancePublicKey],
) -> PolicyEndorsement {
    let transcript = policy_endorsement_signing_transcript(&genesis.collection_id, 1, policy_cid);
    let sigs =
        canonicalize_governance_signatures(endorsers.iter().map(|pk| sign_gov(pk, &transcript)));
    PolicyEndorsement::new(
        EndorsementVersion::DRAFT_V1,
        genesis.collection_id.clone(),
        1,
        policy_cid.clone(),
        sigs,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid endorsement")
}

fn make_head(
    chain: &VerifiedPolicyChain,
    target_cid: Cid,
    signers: &[&PublisherPublicKey],
) -> SignedHead {
    let entry = chain.entry_at(0).expect("genesis epoch");
    let placeholder =
        SignatureBytes::from_slice(&[0xFF; 32], &CollectionBounds::DRAFT_DEFAULT).expect("sig");
    let dummy = SignedHead::new(
        SignedHeadParams {
            head_version: HeadVersion::DRAFT_V1,
            collection_id: chain.collection_id().clone(),
            policy_seq: 0,
            policy_cid: entry.policy_cid.clone(),
            seq: 1,
            target_cid: target_cid.clone(),
            prev_head_hash: None,
            history_index: None,
            issued_at: None,
            valid_until: None,
            publisher_signatures: vec![PublisherSignature {
                public_key: signers[0].clone(),
                signature: placeholder,
            }],
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("dummy");
    let transcript = signed_head_signing_transcript(&dummy);
    let sigs =
        canonicalize_publisher_signatures(signers.iter().map(|pk| sign_pub(pk, &transcript)));
    SignedHead::new(
        SignedHeadParams {
            head_version: HeadVersion::DRAFT_V1,
            collection_id: chain.collection_id().clone(),
            policy_seq: 0,
            policy_cid: entry.policy_cid.clone(),
            seq: 1,
            target_cid,
            prev_head_hash: None,
            history_index: None,
            issued_at: None,
            valid_until: None,
            publisher_signatures: sigs,
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("head")
}

#[test]
fn incremental_head_delivery_under_tight_head_bound_preserves_evidence_across_equivalent_disjoint_and_escalation()
 {
    let g1 = gov_key(0x10, 32);
    let p1 = pub_key(0xA0, 32);
    let p2 = pub_key(0xB0, 32);
    let p3 = pub_key(0xC0, 32);
    let p4 = pub_key(0xD0, 32);
    let p5 = pub_key(0xE0, 32);

    // 2-of-4: A{1,2} + A{1,3} before B{3,4} under a 2-signature SignedHead limit.
    let (_, chain4) = make_genesis(
        0x91,
        1,
        vec![g1.clone()],
        2,
        vec![p1.clone(), p2.clone(), p3.clone(), p4.clone()],
    );
    let a_12 = make_head(&chain4, test_cid(b"inc-head-a"), &[&p1, &p2]);
    let a_13 = make_head(&chain4, test_cid(b"inc-head-a"), &[&p1, &p3]);
    let b_34 = make_head(&chain4, test_cid(b"inc-head-b"), &[&p3, &p4]);

    let two_sig_head_len = encode_signed_head(
        &a_12,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc")
    .len();
    let tight_coll = CollectionBounds {
        max_signed_head_bytes: two_sig_head_len,
        ..CollectionBounds::DRAFT_DEFAULT
    };

    let batch4 = classify_head_conflict(
        &[a_12.clone(), a_13.clone(), b_34.clone()],
        &chain4,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("batch 2-of-4 escalation");

    // Duplicate-first: A{1,2} -> +A{1,3} (Equivalent retaining all 3 sigs) -> +B{3,4} (Equivocation).
    let dup1 = classify_head_conflict(
        std::slice::from_ref(&a_12),
        &chain4,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("step 1");
    let dup2 = classify_head_conflict_incremental(
        dup1.candidates(),
        std::slice::from_ref(&a_13),
        &chain4,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("duplicate-first merge must succeed under 2-sig wire limit");
    let HeadConflictClassification::Equivalent { candidate: eq_cand } = &dup2 else {
        panic!("expected Equivalent after A{{1,2}} + A{{1,3}}");
    };
    assert_eq!(eq_cand.head.publisher_signatures().len(), 2);
    assert_eq!(
        eq_cand.verified_signers,
        BTreeSet::from([p1.clone(), p2.clone(), p3.clone()])
    );
    assert_eq!(eq_cand.verified_signatures.len(), 3);
    assert!(eq_cand.verified_signatures.contains_key(&p3));

    let dup3 = classify_head_conflict_incremental(
        dup2.candidates(),
        std::slice::from_ref(&b_34),
        &chain4,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("duplicate-first escalation must preserve p3 signature");
    assert_eq!(dup3, batch4);

    // Rival-first: A{1,2} -> +B{3,4} (Concurrent) -> +A{1,3} (Equivocation).
    let riv2 = classify_head_conflict_incremental(
        dup1.candidates(),
        &[b_34],
        &chain4,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("rival-first disjoint state");
    assert!(matches!(
        riv2,
        HeadConflictClassification::Concurrent { .. }
    ));
    let riv3 = classify_head_conflict_incremental(
        riv2.candidates(),
        &[a_13],
        &chain4,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("rival-first escalation");
    assert_eq!(riv3, batch4);

    let HeadConflictClassification::Equivocation {
        proof,
        offending_keys,
        candidates,
    } = &batch4
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(*offending_keys, BTreeSet::from([p3.clone()]));
    let cand_a4 = candidates
        .iter()
        .find(|c| *c.head.target_cid() == test_cid(b"inc-head-a"))
        .expect("head-a candidate");
    assert_eq!(cand_a4.verified_signatures.len(), 3);
    verify_equivocation_proof(
        proof,
        &chain4,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("resulting proof verifies under tight_coll");

    // 2-of-5: disjoint intermediate state with 3-sig merged A vs B{4,5} followed
    // by escalation via B{3,4} under tight head bytes AND tight combined conflict bytes.
    let (_, chain5) = make_genesis(
        0x92,
        1,
        vec![g1],
        2,
        vec![p1.clone(), p2.clone(), p3.clone(), p4.clone(), p5.clone()],
    );
    let a5_12 = make_head(&chain5, test_cid(b"inc5-a"), &[&p1, &p2]);
    let a5_13 = make_head(&chain5, test_cid(b"inc5-a"), &[&p1, &p3]);
    let b5_45 = make_head(&chain5, test_cid(b"inc5-b"), &[&p4, &p5]);
    let b5_34 = make_head(&chain5, test_cid(b"inc5-b"), &[&p3, &p4]);

    let two_sig_5_len = encode_signed_head(
        &a5_12,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc")
    .len();
    let tight_coll5 = CollectionBounds {
        max_signed_head_bytes: two_sig_5_len,
        ..CollectionBounds::DRAFT_DEFAULT
    };

    let expected_disjoint = classify_head_conflict(
        &[a5_12.clone(), a5_13.clone(), b5_45.clone()],
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("batch disjoint under tight head bound");
    let HeadConflictClassification::Concurrent {
        conflict: disjoint_conflict,
        candidates: disjoint_cands,
    } = &expected_disjoint
    else {
        panic!("expected Concurrent");
    };
    let cand_a5 = disjoint_cands
        .iter()
        .find(|c| *c.head.target_cid() == test_cid(b"inc5-a"))
        .expect("inc5-a candidate");
    assert_eq!(cand_a5.head.publisher_signatures().len(), 2);
    assert_eq!(cand_a5.verified_signatures.len(), 3);
    verify_concurrent_head_conflict(
        disjoint_conflict,
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("bounded ConcurrentHeadConflict verifies");

    let expected_escalated = classify_head_conflict(
        &[a5_12.clone(), a5_13.clone(), b5_45.clone(), b5_34.clone()],
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("batch escalation");

    // Duplicate-first through disjoint intermediate state -> escalation.
    let s1 = classify_head_conflict(
        std::slice::from_ref(&a5_12),
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("s1");
    let s2 = classify_head_conflict_incremental(
        s1.candidates(),
        std::slice::from_ref(&a5_13),
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("s2");
    let s3 = classify_head_conflict_incremental(
        s2.candidates(),
        std::slice::from_ref(&b5_45),
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("s3 disjoint");
    assert_eq!(s3, expected_disjoint);
    let s4 = classify_head_conflict_incremental(
        s3.candidates(),
        std::slice::from_ref(&b5_34),
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("s4 escalated");
    assert_eq!(s4, expected_escalated);

    // Rival-first through disjoint intermediate state -> escalation.
    let r2 = classify_head_conflict_incremental(
        s1.candidates(),
        std::slice::from_ref(&b5_45),
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("r2");
    let r3 = classify_head_conflict_incremental(
        r2.candidates(),
        std::slice::from_ref(&a5_13),
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("r3 disjoint with merged A");
    assert_eq!(r3, expected_disjoint);
    let r4 = classify_head_conflict_incremental(
        r3.candidates(),
        std::slice::from_ref(&b5_34),
        &chain5,
        &tight_coll5,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("r4 escalated");
    assert_eq!(r4, expected_escalated);

    // Combined ConcurrentHeadConflict byte bound fits 2+2 sigs (not 3+2) even
    // when individual SignedHead bound allows 3 sigs.
    let wire_2plus2 = encode_concurrent_head_conflict(
        disjoint_conflict,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc 2+2")
    .len();
    let tight_conflict = ConflictBounds {
        max_concurrent_head_conflict_bytes: wire_2plus2,
        ..ConflictBounds::DRAFT_DEFAULT
    };
    let comb_disjoint = classify_head_conflict(
        &[a5_12, a5_13, b5_45],
        &chain5,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("combined concurrent bound fallback succeeds");
    let comb_a = comb_disjoint
        .candidates()
        .iter()
        .find(|c| *c.head.target_cid() == test_cid(b"inc5-a"))
        .expect("inc5-a candidate");
    assert_eq!(comb_a.verified_signatures.len(), 3);
    let comb_escalated = classify_head_conflict_incremental(
        comb_disjoint.candidates(),
        &[b5_34],
        &chain5,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("escalation after combined concurrent bound fallback");
    assert!(matches!(
        comb_escalated,
        HeadConflictClassification::Equivocation { .. }
    ));

    // Tampered retained verified_signatures must be rejected.
    let mut bad_cand = eq_cand.clone();
    bad_cand.verified_signatures.insert(
        p3,
        SignatureBytes::from_slice(&[0x55; 32], &CollectionBounds::DRAFT_DEFAULT).expect("sig"),
    );
    assert!(matches!(
        classify_head_conflict_incremental(
            &[bad_cand],
            &[],
            &chain4,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_pub,
        ),
        Err(CollectionError::InvalidSignature {
            role: ThresholdRole::Publisher,
            ..
        })
    ));
}

#[test]
fn incremental_policy_delivery_under_tight_endorsement_bound_preserves_evidence_across_equivalent_fork_and_escalation()
 {
    let g1 = gov_key(0x10, 32);
    let g2 = gov_key(0x20, 32);
    let g3 = gov_key(0x30, 32);
    let g4 = gov_key(0x40, 32);
    let g5 = gov_key(0x50, 32);
    let p1 = pub_key(0xA0, 32);

    // 2-of-4 governance under tight 2-signature PolicyEndorsement byte limit.
    let (gen4, chain4) = make_genesis(
        0x93,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone()],
        1,
        vec![p1.clone()],
    );
    let (pa_enc, pa_12) = make_successor(
        &gen4,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone()],
        vec![p1.clone()],
        1,
        &[&g1, &g2],
    );
    let pa_13 = endorse_policy(&gen4, &pa_enc.policy_cid, &[&g1, &g3]);
    let (pb_enc, pb_34) = make_successor(
        &gen4,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone()],
        vec![p1.clone()],
        2,
        &[&g3, &g4],
    );

    let two_sig_end_len = encode_policy_endorsement(
        &pa_12,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc")
    .len();
    let tight_coll = CollectionBounds {
        max_endorsement_bytes: two_sig_end_len,
        ..CollectionBounds::DRAFT_DEFAULT
    };

    let step_a12 = PolicyChainStep {
        raw_policy_bytes: &pa_enc.raw_bytes,
        endorsement: &pa_12,
    };
    let step_a13 = PolicyChainStep {
        raw_policy_bytes: &pa_enc.raw_bytes,
        endorsement: &pa_13,
    };
    let step_b34 = PolicyChainStep {
        raw_policy_bytes: &pb_enc.raw_bytes,
        endorsement: &pb_34,
    };

    let batch4 = classify_policy_conflict(
        1,
        &[step_a12, step_a13, step_b34],
        &chain4,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("batch policy escalation");

    // Duplicate-first: Pa{1,2} -> +Pa{1,3} (Equivalent retaining 3 sigs) -> +Pb{3,4} (Equivocation).
    let d1 = classify_policy_conflict(
        1,
        &[step_a12],
        &chain4,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("d1");
    let d2 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa_enc.raw_bytes,
            candidate: &d1.candidates()[0],
        }],
        &[step_a13],
        &chain4,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("governance duplicate-first merge must succeed under tight endorsement limit");
    let PolicyConflictClassification::Equivalent { candidate: eq_pol } = &d2 else {
        panic!("expected Equivalent");
    };
    assert_eq!(eq_pol.endorsement.governance_signatures().len(), 2);
    assert_eq!(
        eq_pol.verified_signers,
        BTreeSet::from([g1.clone(), g2.clone(), g3.clone()])
    );
    assert_eq!(eq_pol.verified_signatures.len(), 3);

    let d3 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa_enc.raw_bytes,
            candidate: eq_pol,
        }],
        &[step_b34],
        &chain4,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("governance duplicate-first escalation");
    assert_eq!(d3, batch4);

    // Rival-first: Pa{1,2} -> +Pb{3,4} (GovernanceFork) -> +Pa{1,3} (Equivocation).
    let r2 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa_enc.raw_bytes,
            candidate: &d1.candidates()[0],
        }],
        &[step_b34],
        &chain4,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("r2 fork");
    assert!(matches!(
        r2,
        PolicyConflictClassification::GovernanceFork { .. }
    ));
    let retained_r2: Vec<RetainedPolicyCandidate<'_>> = r2
        .candidates()
        .iter()
        .map(|cand| RetainedPolicyCandidate {
            raw_policy_bytes: if cand.policy_cid == pa_enc.policy_cid {
                &pa_enc.raw_bytes
            } else {
                &pb_enc.raw_bytes
            },
            candidate: cand,
        })
        .collect();
    let r3 = classify_policy_conflict_incremental(
        1,
        &retained_r2,
        &[step_a13],
        &chain4,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("r3 escalation");
    assert_eq!(r3, batch4);

    // 2-of-5 governance: disjoint intermediate state (3-sig merged Pa vs Pb{4,5})
    // followed by escalation via Pb{3,4}, under tight endorsement and combined fork bounds.
    let (gen5, chain5) = make_genesis(
        0x94,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone(), g5.clone()],
        1,
        vec![p1.clone()],
    );
    let (pa5_enc, pa5_12) = make_successor(
        &gen5,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone(), g5.clone()],
        vec![p1.clone()],
        1,
        &[&g1, &g2],
    );
    let pa5_13 = endorse_policy(&gen5, &pa5_enc.policy_cid, &[&g1, &g3]);
    let (pb5_enc, pb5_45) = make_successor(
        &gen5,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone(), g5.clone()],
        vec![p1],
        2,
        &[&g4, &g5],
    );
    let pb5_34 = endorse_policy(&gen5, &pb5_enc.policy_cid, &[&g3, &g4]);

    let s_a12 = PolicyChainStep {
        raw_policy_bytes: &pa5_enc.raw_bytes,
        endorsement: &pa5_12,
    };
    let s_a13 = PolicyChainStep {
        raw_policy_bytes: &pa5_enc.raw_bytes,
        endorsement: &pa5_13,
    };
    let s_b45 = PolicyChainStep {
        raw_policy_bytes: &pb5_enc.raw_bytes,
        endorsement: &pb5_45,
    };
    let s_b34 = PolicyChainStep {
        raw_policy_bytes: &pb5_enc.raw_bytes,
        endorsement: &pb5_34,
    };

    let raw_by_cid = |cid: &Cid| -> &[u8] {
        if *cid == pa5_enc.policy_cid {
            &pa5_enc.raw_bytes
        } else {
            &pb5_enc.raw_bytes
        }
    };

    let expected_fork = classify_policy_conflict(
        1,
        &[s_a12, s_a13, s_b45],
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("2-of-5 fork under tight endorsement bound");
    let PolicyConflictClassification::GovernanceFork {
        conflict: fork_conflict,
        candidates: fork_cands,
    } = &expected_fork
    else {
        panic!("expected GovernanceFork");
    };
    let fork_raws: Vec<&[u8]> = fork_conflict
        .endorsements()
        .iter()
        .map(|e| raw_by_cid(e.policy_cid()))
        .collect();
    verify_governance_fork_conflict(
        fork_conflict,
        &fork_raws,
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("bounded GovernanceForkConflict verifies");
    let pa_cand = fork_cands
        .iter()
        .find(|c| c.policy_cid == pa5_enc.policy_cid)
        .expect("pa candidate present");
    assert_eq!(pa_cand.endorsement.governance_signatures().len(), 2);
    assert_eq!(pa_cand.verified_signatures.len(), 3);

    // Duplicate-first and rival-first incremental through the 2-of-5 disjoint intermediate state.
    let f1 = classify_policy_conflict(
        1,
        &[s_a12],
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("f1");
    let f_dup2 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa5_enc.raw_bytes,
            candidate: &f1.candidates()[0],
        }],
        &[s_a13],
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("f_dup2");
    let f_dup3 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa5_enc.raw_bytes,
            candidate: &f_dup2.candidates()[0],
        }],
        &[s_b45],
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("f_dup3 fork");
    assert_eq!(f_dup3, expected_fork);

    let f_riv2 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa5_enc.raw_bytes,
            candidate: &f1.candidates()[0],
        }],
        &[s_b45],
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("f_riv2 fork");
    let f_riv2_ret: Vec<RetainedPolicyCandidate<'_>> = f_riv2
        .candidates()
        .iter()
        .map(|c| RetainedPolicyCandidate {
            raw_policy_bytes: raw_by_cid(&c.policy_cid),
            candidate: c,
        })
        .collect();
    let f_riv3 = classify_policy_conflict_incremental(
        1,
        &f_riv2_ret,
        &[s_a13],
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("f_riv3 fork with merged Pa");
    assert_eq!(f_riv3, expected_fork);

    // Combined GovernanceForkConflict byte bound fits 2+2 sigs (not 3+2).
    let fork_2plus2_len = encode_governance_fork_conflict(
        fork_conflict,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc")
    .len();
    let tight_fork_bounds = ConflictBounds {
        max_governance_fork_conflict_bytes: fork_2plus2_len,
        ..ConflictBounds::DRAFT_DEFAULT
    };
    let comb_fork = classify_policy_conflict(
        1,
        &[s_a12, s_a13, s_b45],
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_fork_bounds,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("combined governance fork bound fallback succeeds");
    let retained_comb: Vec<RetainedPolicyCandidate<'_>> = comb_fork
        .candidates()
        .iter()
        .map(|c| RetainedPolicyCandidate {
            raw_policy_bytes: raw_by_cid(&c.policy_cid),
            candidate: c,
        })
        .collect();
    let escalated5 = classify_policy_conflict_incremental(
        1,
        &retained_comb,
        &[s_b34],
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_fork_bounds,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("escalation from combined-bound governance fork");
    let PolicyConflictClassification::Equivocation {
        proof: pol_proof,
        offending_keys,
        ..
    } = escalated5
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(offending_keys, BTreeSet::from([g3]));
    verify_policy_equivocation_proof(
        &pol_proof,
        raw_by_cid(pol_proof.endorsement_a().policy_cid()),
        raw_by_cid(pol_proof.endorsement_b().policy_cid()),
        &chain5,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_fork_bounds,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("policy equivocation proof verifies");
}

#[test]
fn variable_length_publisher_equivocation_selects_fitting_quorum_order_independently() {
    let g1 = gov_key(0x10, 32);
    // p1 < p2 < p3 < p4 lexicographically, but p1 is 64 bytes while p2..p4 are 32 bytes.
    let p1 = pub_key(0x10, 64);
    let p2 = pub_key(0x20, 32);
    let p3 = pub_key(0x30, 32);
    let p4 = pub_key(0x40, 32);
    assert!(p1 < p2 && p2 < p3 && p3 < p4);

    let (_, chain) = make_genesis(
        0x95,
        1,
        vec![g1.clone()],
        2,
        vec![p1.clone(), p2.clone(), p3.clone(), p4.clone()],
    );

    let a_12 = make_head(&chain, test_cid(b"var-pub-a"), &[&p1, &p2]);
    let a_23 = make_head(&chain, test_cid(b"var-pub-a"), &[&p2, &p3]);
    let b_34 = make_head(&chain, test_cid(b"var-pub-b"), &[&p3, &p4]);

    let (ref_a, ref_b) = if encode_signed_head_body(&a_23) < encode_signed_head_body(&b_34) {
        (a_23.clone(), b_34.clone())
    } else {
        (b_34.clone(), a_23.clone())
    };
    let expected_proof = EquivocationProof::new(
        ConflictVersion::DRAFT_V1,
        ref_a,
        ref_b,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("ref proof");
    let expected_wire = encode_equivocation_proof(
        &expected_proof,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc ref");
    let tight_conflict = ConflictBounds {
        max_equivocation_proof_bytes: expected_wire.len(),
        ..ConflictBounds::DRAFT_DEFAULT
    };

    // All 6 batch permutations produce the exact same fitting proof A{2,3} + B{3,4}.
    let items = [a_12.clone(), a_23.clone(), b_34.clone()];
    for perm in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let batch = [
            items[perm[0]].clone(),
            items[perm[1]].clone(),
            items[perm[2]].clone(),
        ];
        let classified = classify_head_conflict(
            &batch,
            &chain,
            &CollectionBounds::DRAFT_DEFAULT,
            &tight_conflict,
            FormatPolicy::AllowDraft,
            verify_pub,
        )
        .expect("size-aware selection must pick A{2,3} + B{3,4}");
        let HeadConflictClassification::Equivocation {
            proof,
            offending_keys,
            candidates,
        } = classified
        else {
            panic!("expected Equivocation");
        };
        assert_eq!(proof, expected_proof);
        assert_eq!(offending_keys, BTreeSet::from([p3.clone()]));
        let wire = encode_equivocation_proof(
            &proof,
            &CollectionBounds::DRAFT_DEFAULT,
            &tight_conflict,
            FormatPolicy::AllowDraft,
        )
        .expect("enc");
        assert_eq!(wire, expected_wire);
        verify_equivocation_proof(
            &proof,
            &chain,
            &CollectionBounds::DRAFT_DEFAULT,
            &tight_conflict,
            FormatPolicy::AllowDraft,
            verify_pub,
        )
        .expect("selected proof verifies");
        let a_cand = candidates
            .iter()
            .find(|c| *c.head.target_cid() == test_cid(b"var-pub-a"))
            .expect("a candidate");
        assert_eq!(a_cand.verified_signatures.len(), 3);
    }

    // Incremental duplicate-first and rival-first produce the exact same proof.
    let inc1 = classify_head_conflict(
        std::slice::from_ref(&a_12),
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("inc1");
    let inc_dup2 = classify_head_conflict_incremental(
        inc1.candidates(),
        std::slice::from_ref(&a_23),
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("inc_dup2");
    let inc_dup3 = classify_head_conflict_incremental(
        inc_dup2.candidates(),
        std::slice::from_ref(&b_34),
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("inc_dup3");
    let HeadConflictClassification::Equivocation {
        proof: dup_proof, ..
    } = inc_dup3
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(dup_proof, expected_proof);

    let inc_riv2 = classify_head_conflict_incremental(
        inc1.candidates(),
        &[b_34],
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("inc_riv2");
    let inc_riv3 = classify_head_conflict_incremental(
        inc_riv2.candidates(),
        std::slice::from_ref(&a_23),
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("inc_riv3");
    let HeadConflictClassification::Equivocation {
        proof: riv_proof, ..
    } = inc_riv3
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(riv_proof, expected_proof);

    // Individual max_signed_head_bytes limit: q1=48B, q2=16B, q3=32B, q4=32B;
    // fits A{q1,q2}, A{q2,q3}, B{q3,q4} (<= 64B keys), NOT A{q1,q3} (80B keys).
    let q1 = pub_key(0x10, 48);
    let q2 = pub_key(0x20, 16);
    let q3 = pub_key(0x30, 32);
    let q4 = pub_key(0x40, 32);
    let (_, chain_ind) = make_genesis(
        0x96,
        1,
        vec![g1],
        2,
        vec![q1.clone(), q2.clone(), q3.clone(), q4.clone()],
    );
    let ha_12 = make_head(&chain_ind, test_cid(b"ind-a"), &[&q1, &q2]);
    let ha_23 = make_head(&chain_ind, test_cid(b"ind-a"), &[&q2, &q3]);
    let hb_34 = make_head(&chain_ind, test_cid(b"ind-b"), &[&q3, &q4]);
    let ind_limit = encode_signed_head(
        &ha_12,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc")
    .len();
    let tight_ind = CollectionBounds {
        max_signed_head_bytes: ind_limit,
        ..CollectionBounds::DRAFT_DEFAULT
    };
    let ind_res = classify_head_conflict(
        &[ha_12, ha_23, hb_34],
        &chain_ind,
        &tight_ind,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("individual SignedHead byte limit must select fitting A{q2,q3}");
    let HeadConflictClassification::Equivocation {
        proof: ind_proof, ..
    } = ind_res
    else {
        panic!("expected Equivocation");
    };
    verify_equivocation_proof(
        &ind_proof,
        &chain_ind,
        &tight_ind,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("individual-bound proof verifies");

    // Multiple overlapping keys: overlap = {p1(64B), p2(32B)}, proof limit fits
    // A{p2, p3} + B{p2, p4} but NOT A{p1, p2} + B{p1, p2}.
    let b_12 = make_head(&chain, test_cid(b"var-pub-b"), &[&p1, &p2]);
    let b_24 = make_head(&chain, test_cid(b"var-pub-b"), &[&p2, &p4]);
    let multi_res = classify_head_conflict(
        &[a_12, a_23, b_12, b_24],
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("multi-overlap fallback must pick smaller shared key p2");
    let HeadConflictClassification::Equivocation {
        proof: multi_proof,
        offending_keys: multi_offending,
        ..
    } = multi_res
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(multi_offending, BTreeSet::from([p1, p2.clone()]));
    assert_eq!(multi_proof.overlapping_signers(), BTreeSet::from([p2]));
    verify_equivocation_proof(
        &multi_proof,
        &chain,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_pub,
    )
    .expect("multi-overlap proof verifies");
}

#[test]
fn variable_length_governance_equivocation_selects_fitting_quorum_order_independently() {
    let p1 = pub_key(0xA0, 32);
    // g1 < g2 < g3 < g4 lexicographically, with g1 64 bytes and g2..g4 32 bytes.
    let g1 = gov_key(0x10, 64);
    let g2 = gov_key(0x20, 32);
    let g3 = gov_key(0x30, 32);
    let g4 = gov_key(0x40, 32);
    assert!(g1 < g2 && g2 < g3 && g3 < g4);

    let (genesis, chain) = make_genesis(
        0x97,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone()],
        1,
        vec![p1.clone()],
    );
    let (pa_enc, pa_12) = make_successor(
        &genesis,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone()],
        vec![p1.clone()],
        1,
        &[&g1, &g2],
    );
    let pa_23 = endorse_policy(&genesis, &pa_enc.policy_cid, &[&g2, &g3]);
    let (pb_enc, pb_34) = make_successor(
        &genesis,
        2,
        vec![g1.clone(), g2.clone(), g3.clone(), g4.clone()],
        vec![p1.clone()],
        2,
        &[&g3, &g4],
    );

    let (ref_a, ref_b) = if pa_enc.policy_cid < pb_enc.policy_cid {
        (pa_23.clone(), pb_34.clone())
    } else {
        (pb_34.clone(), pa_23.clone())
    };
    let expected_proof = PolicyEquivocationProof::new(
        ConflictVersion::DRAFT_V1,
        genesis.policy_cid.clone(),
        ref_a,
        ref_b,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("ref policy proof");
    let expected_wire = encode_policy_equivocation_proof(
        &expected_proof,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc ref");
    let tight_conflict = ConflictBounds {
        max_policy_equivocation_proof_bytes: expected_wire.len(),
        ..ConflictBounds::DRAFT_DEFAULT
    };

    let raw_by_cid = |cid: &Cid| -> &[u8] {
        if *cid == pa_enc.policy_cid {
            &pa_enc.raw_bytes
        } else {
            &pb_enc.raw_bytes
        }
    };

    let steps = [
        PolicyChainStep {
            raw_policy_bytes: &pa_enc.raw_bytes,
            endorsement: &pa_12,
        },
        PolicyChainStep {
            raw_policy_bytes: &pa_enc.raw_bytes,
            endorsement: &pa_23,
        },
        PolicyChainStep {
            raw_policy_bytes: &pb_enc.raw_bytes,
            endorsement: &pb_34,
        },
    ];
    for perm in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let batch = [steps[perm[0]], steps[perm[1]], steps[perm[2]]];
        let classified = classify_policy_conflict(
            1,
            &batch,
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &CollectionBounds::DRAFT_DEFAULT,
            &tight_conflict,
            FormatPolicy::AllowDraft,
            verify_gov,
        )
        .expect("size-aware governance selection must pick Pa{2,3} + Pb{3,4}");
        let PolicyConflictClassification::Equivocation {
            proof,
            offending_keys,
            candidates,
        } = classified
        else {
            panic!("expected Equivocation");
        };
        assert_eq!(proof, expected_proof);
        assert_eq!(offending_keys, BTreeSet::from([g3.clone()]));
        let wire = encode_policy_equivocation_proof(
            &proof,
            &CollectionBounds::DRAFT_DEFAULT,
            &tight_conflict,
            FormatPolicy::AllowDraft,
        )
        .expect("enc");
        assert_eq!(wire, expected_wire);
        verify_policy_equivocation_proof(
            &proof,
            raw_by_cid(proof.endorsement_a().policy_cid()),
            raw_by_cid(proof.endorsement_b().policy_cid()),
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &CollectionBounds::DRAFT_DEFAULT,
            &tight_conflict,
            FormatPolicy::AllowDraft,
            verify_gov,
        )
        .expect("governance proof verifies");
        let pa_cand = candidates
            .iter()
            .find(|c| c.policy_cid == pa_enc.policy_cid)
            .expect("pa candidate");
        assert_eq!(pa_cand.verified_signatures.len(), 3);
    }

    // Incremental duplicate-first and rival-first also produce the exact same proof.
    let g_inc1 = classify_policy_conflict(
        1,
        &[steps[0]],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("g_inc1");
    let g_dup2 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa_enc.raw_bytes,
            candidate: &g_inc1.candidates()[0],
        }],
        &[steps[1]],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("g_dup2");
    let g_dup3 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa_enc.raw_bytes,
            candidate: &g_dup2.candidates()[0],
        }],
        &[steps[2]],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("g_dup3");
    let PolicyConflictClassification::Equivocation {
        proof: g_dup_proof, ..
    } = g_dup3
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(g_dup_proof, expected_proof);

    let g_riv2 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa_enc.raw_bytes,
            candidate: &g_inc1.candidates()[0],
        }],
        &[steps[2]],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("g_riv2");
    let g_riv2_ret: Vec<RetainedPolicyCandidate<'_>> = g_riv2
        .candidates()
        .iter()
        .map(|c| RetainedPolicyCandidate {
            raw_policy_bytes: raw_by_cid(&c.policy_cid),
            candidate: c,
        })
        .collect();
    let g_riv3 = classify_policy_conflict_incremental(
        1,
        &g_riv2_ret,
        &[steps[1]],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_conflict,
        FormatPolicy::AllowDraft,
        verify_gov,
    )
    .expect("g_riv3");
    let PolicyConflictClassification::Equivocation {
        proof: g_riv_proof, ..
    } = g_riv3
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(g_riv_proof, expected_proof);

    // Variable-length signatures with equal 32-byte keys: k1 uses a 64B signature
    // while k2..k4 use 32B signatures.
    let k1 = gov_key(0x11, 32);
    let k2 = gov_key(0x22, 32);
    let k3 = gov_key(0x33, 32);
    let k4 = gov_key(0x44, 32);
    let (gen_sig, chain_sig) = make_genesis(
        0x98,
        2,
        vec![k1.clone(), k2.clone(), k3.clone(), k4.clone()],
        1,
        vec![p1.clone()],
    );
    let (sa_enc, _) = make_successor(
        &gen_sig,
        2,
        vec![k1.clone(), k2.clone(), k3.clone(), k4.clone()],
        vec![p1.clone()],
        1,
        &[&k1, &k2],
    );
    let (sb_enc, _) = make_successor(
        &gen_sig,
        2,
        vec![k1.clone(), k2.clone(), k3.clone(), k4.clone()],
        vec![p1],
        2,
        &[&k3, &k4],
    );
    let sign_var = |pk: &GovernancePublicKey, transcript: &[u8]| -> GovernanceSignature {
        let mut h = Sha256::new();
        h.update(GOV_SIG_DOMAIN);
        h.update(pk.as_bytes());
        h.update(transcript);
        let mut bytes = h.finalize().to_vec();
        if *pk == k1 {
            bytes.extend_from_slice(&[0xAA; 32]);
        }
        GovernanceSignature {
            public_key: pk.clone(),
            signature: SignatureBytes::from_slice(&bytes, &CollectionBounds::DRAFT_DEFAULT)
                .expect("sig"),
        }
    };
    let verify_var = |pk: &GovernancePublicKey, transcript: &[u8], sig: &[u8]| -> bool {
        sign_var(pk, transcript).signature.as_bytes() == sig
    };
    let endorse_var = |policy_cid: &Cid, keys: &[&GovernancePublicKey]| -> PolicyEndorsement {
        let t = policy_endorsement_signing_transcript(&gen_sig.collection_id, 1, policy_cid);
        let sigs = canonicalize_governance_signatures(keys.iter().map(|k| sign_var(k, &t)));
        PolicyEndorsement::new(
            EndorsementVersion::DRAFT_V1,
            gen_sig.collection_id.clone(),
            1,
            policy_cid.clone(),
            sigs,
            &CollectionBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("end")
    };
    let ea_12 = endorse_var(&sa_enc.policy_cid, &[&k1, &k2]);
    let ea_23 = endorse_var(&sa_enc.policy_cid, &[&k2, &k3]);
    let eb_34 = endorse_var(&sb_enc.policy_cid, &[&k3, &k4]);
    let (sref_a, sref_b) = if sa_enc.policy_cid < sb_enc.policy_cid {
        (ea_23.clone(), eb_34.clone())
    } else {
        (eb_34.clone(), ea_23.clone())
    };
    let sref_proof = PolicyEquivocationProof::new(
        ConflictVersion::DRAFT_V1,
        gen_sig.policy_cid.clone(),
        sref_a,
        sref_b,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("sref");
    let sref_len = encode_policy_equivocation_proof(
        &sref_proof,
        &CollectionBounds::DRAFT_DEFAULT,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("enc")
    .len();
    let tight_sig_proof = ConflictBounds {
        max_policy_equivocation_proof_bytes: sref_len,
        ..ConflictBounds::DRAFT_DEFAULT
    };
    let sig_classified = classify_policy_conflict(
        1,
        &[
            PolicyChainStep {
                raw_policy_bytes: &sa_enc.raw_bytes,
                endorsement: &ea_12,
            },
            PolicyChainStep {
                raw_policy_bytes: &sa_enc.raw_bytes,
                endorsement: &ea_23,
            },
            PolicyChainStep {
                raw_policy_bytes: &sb_enc.raw_bytes,
                endorsement: &eb_34,
            },
        ],
        &chain_sig,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        &tight_sig_proof,
        FormatPolicy::AllowDraft,
        verify_var,
    )
    .expect("variable-length signature must pick shorter k2 filler");
    let PolicyConflictClassification::Equivocation {
        proof: sig_proof, ..
    } = sig_classified
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(sig_proof, sref_proof);
}

fn sign_variant_bytes(
    domain: &[u8],
    pk_bytes: &[u8],
    transcript: &[u8],
    prefix: u8,
    total_len: usize,
) -> SignatureBytes {
    assert!(total_len >= 32);
    let mut h1 = Sha256::new();
    h1.update(domain);
    h1.update(pk_bytes);
    h1.update(transcript);
    h1.update([prefix, total_len as u8, 0x01]);
    let d1 = h1.finalize();

    let mut out = Vec::with_capacity(total_len);
    out.push(prefix);
    out.extend_from_slice(&d1[..31]);
    if total_len > 32 {
        let mut h2 = Sha256::new();
        h2.update(domain);
        h2.update(pk_bytes);
        h2.update(transcript);
        h2.update([prefix, total_len as u8, 0x02]);
        let d2 = h2.finalize();
        while out.len() < total_len {
            let need = (total_len - out.len()).min(d2.len());
            out.extend_from_slice(&d2[..need]);
        }
    }
    SignatureBytes::from_slice(&out, &CollectionBounds::DRAFT_DEFAULT).expect("valid variant sig")
}

fn verify_variant_bytes(domain: &[u8], pk_bytes: &[u8], transcript: &[u8], sig: &[u8]) -> bool {
    const ALLOWED: [(u8, usize); 3] = [(0x00, 64), (0x80, 32), (0xFF, 32)];
    ALLOWED.iter().any(|&(prefix, len)| {
        sig.len() == len
            && sign_variant_bytes(domain, pk_bytes, transcript, prefix, len).as_bytes() == sig
    })
}

fn make_head_with_sigs(
    chain: &VerifiedPolicyChain,
    target_cid: Cid,
    sigs: Vec<PublisherSignature>,
) -> SignedHead {
    let entry = chain.entry_at(0).expect("genesis epoch");
    SignedHead::new(
        SignedHeadParams {
            head_version: HeadVersion::DRAFT_V1,
            collection_id: chain.collection_id().clone(),
            policy_seq: 0,
            policy_cid: entry.policy_cid.clone(),
            seq: 1,
            target_cid,
            prev_head_hash: None,
            history_index: None,
            issued_at: None,
            valid_until: None,
            publisher_signatures: canonicalize_publisher_signatures(sigs),
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("signed head")
}

#[test]
fn same_key_variable_length_publisher_signatures_prefer_shortest_for_equivalent_and_equivocation() {
    let g1 = gov_key(0x10, 32);
    let p1 = pub_key(0xA1, 32);
    let p2 = pub_key(0xB2, 32);

    let (_, chain) = make_genesis(0xA1, 1, vec![g1], 2, vec![p1.clone(), p2.clone()]);
    let target_a = test_cid(b"same-key-varlen-pub-a");
    let target_b = test_cid(b"same-key-varlen-pub-b");

    let verify_var_pub = |pk: &PublisherPublicKey, transcript: &[u8], sig: &[u8]| -> bool {
        verify_variant_bytes(PUB_SIG_DOMAIN, pk.as_bytes(), transcript, sig)
    };

    let transcript_a = signed_head_signing_transcript(&make_head(&chain, target_a.clone(), &[&p1]));
    let transcript_b = signed_head_signing_transcript(&make_head(&chain, target_b.clone(), &[&p1]));

    let p1_long = sign_variant_bytes(PUB_SIG_DOMAIN, p1.as_bytes(), &transcript_a, 0x00, 64);
    let p1_short_lo = sign_variant_bytes(PUB_SIG_DOMAIN, p1.as_bytes(), &transcript_a, 0x80, 32);
    let p1_short_hi = sign_variant_bytes(PUB_SIG_DOMAIN, p1.as_bytes(), &transcript_a, 0xFF, 32);
    let p2_long = sign_variant_bytes(PUB_SIG_DOMAIN, p2.as_bytes(), &transcript_a, 0x00, 64);
    let p2_short_lo = sign_variant_bytes(PUB_SIG_DOMAIN, p2.as_bytes(), &transcript_a, 0x80, 32);
    let p2_short_hi = sign_variant_bytes(PUB_SIG_DOMAIN, p2.as_bytes(), &transcript_a, 0xFF, 32);

    // Longer signature is strictly lexicographically smaller than both shorter alternatives.
    assert!(p1_long.as_bytes() < p1_short_lo.as_bytes());
    assert!(p1_short_lo.as_bytes() < p1_short_hi.as_bytes());
    assert!(p2_long.as_bytes() < p2_short_lo.as_bytes());
    assert!(p2_short_lo.as_bytes() < p2_short_hi.as_bytes());

    let h_a1 = make_head_with_sigs(
        &chain,
        target_a.clone(),
        vec![
            PublisherSignature {
                public_key: p1.clone(),
                signature: p1_long.clone(),
            },
            PublisherSignature {
                public_key: p2.clone(),
                signature: p2_short_hi.clone(),
            },
        ],
    );
    let h_a2 = make_head_with_sigs(
        &chain,
        target_a.clone(),
        vec![
            PublisherSignature {
                public_key: p1.clone(),
                signature: p1_short_hi.clone(),
            },
            PublisherSignature {
                public_key: p2.clone(),
                signature: p2_long.clone(),
            },
        ],
    );
    let h_a3 = make_head_with_sigs(
        &chain,
        target_a.clone(),
        vec![
            PublisherSignature {
                public_key: p1.clone(),
                signature: p1_short_lo.clone(),
            },
            PublisherSignature {
                public_key: p2.clone(),
                signature: p2_short_lo.clone(),
            },
        ],
    );
    let h_a_short_hi = make_head_with_sigs(
        &chain,
        target_a,
        vec![
            PublisherSignature {
                public_key: p1.clone(),
                signature: p1_short_hi.clone(),
            },
            PublisherSignature {
                public_key: p2.clone(),
                signature: p2_short_hi.clone(),
            },
        ],
    );
    let h_b = make_head_with_sigs(
        &chain,
        target_b,
        vec![
            PublisherSignature {
                public_key: p1.clone(),
                signature: sign_variant_bytes(
                    PUB_SIG_DOMAIN,
                    p1.as_bytes(),
                    &transcript_b,
                    0xFF,
                    32,
                ),
            },
            PublisherSignature {
                public_key: p2.clone(),
                signature: sign_variant_bytes(
                    PUB_SIG_DOMAIN,
                    p2.as_bytes(),
                    &transcript_b,
                    0xFF,
                    32,
                ),
            },
        ],
    );

    // Fits (64, 32) and (32, 64) (96 sig bytes + framing), but rejects (64, 64).
    let len_96 = encode_signed_head(
        &h_a1,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode h_a1")
    .len();
    assert_eq!(
        len_96,
        encode_signed_head(
            &h_a2,
            &CollectionBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft
        )
        .expect("encode h_a2")
        .len()
    );
    let tight_coll = CollectionBounds {
        max_signed_head_bytes: len_96,
        ..CollectionBounds::DRAFT_DEFAULT
    };

    // 1. Equivalent-body merging across both batch orders and both incremental orders.
    let eq_12 = classify_head_conflict(
        &[h_a1.clone(), h_a2.clone()],
        &chain,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_var_pub,
    )
    .expect("merging (64,32) and (32,64) must retain (32,32) and fit tight limit");
    let eq_21 = classify_head_conflict(
        &[h_a2.clone(), h_a1.clone()],
        &chain,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_var_pub,
    )
    .expect("reversed batch order");
    assert_eq!(eq_12, eq_21);
    let HeadConflictClassification::Equivalent { candidate } = &eq_12 else {
        panic!("expected Equivalent");
    };
    assert_eq!(candidate.head, h_a_short_hi);
    assert_eq!(candidate.verified_signatures.get(&p1), Some(&p1_short_hi));
    assert_eq!(candidate.verified_signatures.get(&p2), Some(&p2_short_hi));

    for (first, second) in [(&h_a1, &h_a2), (&h_a2, &h_a1)] {
        let step1 = classify_head_conflict(
            std::slice::from_ref(first),
            &chain,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_pub,
        )
        .expect("step1");
        let step2 = classify_head_conflict_incremental(
            step1.candidates(),
            std::slice::from_ref(second),
            &chain,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_pub,
        )
        .expect("incremental equivalent merge must succeed");
        assert_eq!(step2, eq_12);
    }

    // 2. Equal-length lexicographic tie-breaking across all 6 batch permutations and incremental.
    let tie_inputs = [&h_a1, &h_a2, &h_a3];
    let perms = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut expected_tie = None;
    for perm in perms {
        let batch: Vec<SignedHead> = perm.iter().map(|&i| tie_inputs[i].clone()).collect();
        let res = classify_head_conflict(
            &batch,
            &chain,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_pub,
        )
        .expect("tie-break merge");
        let HeadConflictClassification::Equivalent { candidate } = &res else {
            panic!("expected Equivalent");
        };
        assert_eq!(candidate.head, h_a3);
        assert_eq!(candidate.verified_signatures.get(&p1), Some(&p1_short_lo));
        assert_eq!(candidate.verified_signatures.get(&p2), Some(&p2_short_lo));
        if let Some(prev) = &expected_tie {
            assert_eq!(prev, &res);
        } else {
            expected_tie = Some(res);
        }
    }
    let expected_tie = expected_tie.expect("tie result");
    for perm in [[0, 1, 2], [2, 0, 1]] {
        let s1 = classify_head_conflict(
            std::slice::from_ref(tie_inputs[perm[0]]),
            &chain,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_pub,
        )
        .expect("s1");
        let s2 = classify_head_conflict_incremental(
            s1.candidates(),
            std::slice::from_ref(tie_inputs[perm[1]]),
            &chain,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_pub,
        )
        .expect("s2");
        let s3 = classify_head_conflict_incremental(
            s2.candidates(),
            std::slice::from_ref(tie_inputs[perm[2]]),
            &chain,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_pub,
        )
        .expect("s3");
        assert_eq!(s3, expected_tie);
    }

    // 3. Subsequent equivocation under tight proof limits across batch and incremental orders.
    let (ref_a, ref_b) = if encode_signed_head_body(&h_a_short_hi) < encode_signed_head_body(&h_b) {
        (h_a_short_hi.clone(), h_b.clone())
    } else {
        (h_b.clone(), h_a_short_hi.clone())
    };
    let expected_proof = EquivocationProof::new(
        ConflictVersion::DRAFT_V1,
        ref_a,
        ref_b,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("expected short proof");
    let min_proof_len = encode_equivocation_proof(
        &expected_proof,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode expected proof")
    .len();

    let (one_long_a, one_long_b) = if encode_signed_head_body(&h_a1) < encode_signed_head_body(&h_b)
    {
        (h_a1.clone(), h_b.clone())
    } else {
        (h_b.clone(), h_a1.clone())
    };
    let one_long_proof = EquivocationProof::new(
        ConflictVersion::DRAFT_V1,
        one_long_a,
        one_long_b,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("one-long proof");
    let one_long_proof_len = encode_equivocation_proof(
        &one_long_proof,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode one-long proof")
    .len();
    assert!(min_proof_len < one_long_proof_len);

    // 3a. Ultra-tight proof limit fitting ONLY A(32,32) + B(32,32): all 6 batch
    // permutations and duplicate-first incremental produce expected_proof.
    let ultra_tight_conflict = ConflictBounds {
        max_equivocation_proof_bytes: min_proof_len,
        ..ConflictBounds::DRAFT_DEFAULT
    };
    let eq_inputs = [&h_a1, &h_a2, &h_b];
    for perm in perms {
        let batch: Vec<SignedHead> = perm.iter().map(|&i| eq_inputs[i].clone()).collect();
        let res = classify_head_conflict(
            &batch,
            &chain,
            &tight_coll,
            &ultra_tight_conflict,
            FormatPolicy::AllowDraft,
            verify_var_pub,
        )
        .expect("batch equivocation must fit ultra-tight proof bound");
        let HeadConflictClassification::Equivocation {
            proof,
            offending_keys,
            ..
        } = res
        else {
            panic!("expected Equivocation");
        };
        assert_eq!(proof, expected_proof);
        assert_eq!(offending_keys, BTreeSet::from([p1.clone(), p2.clone()]));
        verify_equivocation_proof(
            &proof,
            &chain,
            &tight_coll,
            &ultra_tight_conflict,
            FormatPolicy::AllowDraft,
            verify_var_pub,
        )
        .expect("proof verifies under ultra-tight bounds");
    }

    let dup1 = classify_head_conflict(
        std::slice::from_ref(&h_a1),
        &chain,
        &tight_coll,
        &ultra_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_pub,
    )
    .expect("dup1");
    let dup2 = classify_head_conflict_incremental(
        dup1.candidates(),
        std::slice::from_ref(&h_a2),
        &chain,
        &tight_coll,
        &ultra_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_pub,
    )
    .expect("dup2");
    let dup3 = classify_head_conflict_incremental(
        dup2.candidates(),
        std::slice::from_ref(&h_b),
        &chain,
        &tight_coll,
        &ultra_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_pub,
    )
    .expect("dup3");
    let HeadConflictClassification::Equivocation {
        proof: dup_proof, ..
    } = dup3
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(dup_proof, expected_proof);

    // 3b. Rival-first incremental under limit fitting A(64,32)+B(32,32) but rejecting
    // A(64,64)+B(32,32) converges to the exact same canonical expected_proof.
    let mid_tight_conflict = ConflictBounds {
        max_equivocation_proof_bytes: one_long_proof_len,
        ..ConflictBounds::DRAFT_DEFAULT
    };
    let riv1 = classify_head_conflict(
        std::slice::from_ref(&h_a1),
        &chain,
        &tight_coll,
        &mid_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_pub,
    )
    .expect("riv1");
    let riv2 = classify_head_conflict_incremental(
        riv1.candidates(),
        std::slice::from_ref(&h_b),
        &chain,
        &tight_coll,
        &mid_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_pub,
    )
    .expect("riv2");
    let riv3 = classify_head_conflict_incremental(
        riv2.candidates(),
        std::slice::from_ref(&h_a2),
        &chain,
        &tight_coll,
        &mid_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_pub,
    )
    .expect("riv3 must converge to shortest signatures without BoundsExceeded");
    let HeadConflictClassification::Equivocation {
        proof: riv_proof, ..
    } = riv3
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(riv_proof, expected_proof);
    verify_equivocation_proof(
        &riv_proof,
        &chain,
        &tight_coll,
        &mid_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_pub,
    )
    .expect("rival-first proof verifies");
}

#[test]
fn same_key_variable_length_governance_signatures_prefer_shortest_for_equivalent_and_equivocation()
{
    let g1 = gov_key(0x11, 32);
    let g2 = gov_key(0x22, 32);
    let p1 = pub_key(0xA1, 32);

    let (gen_enc, chain) = make_genesis(0xB2, 2, vec![g1.clone(), g2.clone()], 1, vec![p1.clone()]);
    let (pa_enc, _) = make_successor(
        &gen_enc,
        2,
        vec![g1.clone(), g2.clone()],
        vec![p1.clone()],
        1,
        &[&g1, &g2],
    );
    let (pb_enc, _) = make_successor(
        &gen_enc,
        2,
        vec![g1.clone(), g2.clone()],
        vec![p1],
        2,
        &[&g1, &g2],
    );

    let verify_var_gov = |pk: &GovernancePublicKey, transcript: &[u8], sig: &[u8]| -> bool {
        verify_variant_bytes(GOV_SIG_DOMAIN, pk.as_bytes(), transcript, sig)
    };
    let make_endorsement =
        |policy_cid: &Cid, sigs: Vec<GovernanceSignature>| -> PolicyEndorsement {
            PolicyEndorsement::new(
                EndorsementVersion::DRAFT_V1,
                gen_enc.collection_id.clone(),
                1,
                policy_cid.clone(),
                canonicalize_governance_signatures(sigs),
                &CollectionBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("endorsement")
        };

    let transcript_a =
        policy_endorsement_signing_transcript(&gen_enc.collection_id, 1, &pa_enc.policy_cid);
    let transcript_b =
        policy_endorsement_signing_transcript(&gen_enc.collection_id, 1, &pb_enc.policy_cid);

    let g1_long = sign_variant_bytes(GOV_SIG_DOMAIN, g1.as_bytes(), &transcript_a, 0x00, 64);
    let g1_short_lo = sign_variant_bytes(GOV_SIG_DOMAIN, g1.as_bytes(), &transcript_a, 0x80, 32);
    let g1_short_hi = sign_variant_bytes(GOV_SIG_DOMAIN, g1.as_bytes(), &transcript_a, 0xFF, 32);
    let g2_long = sign_variant_bytes(GOV_SIG_DOMAIN, g2.as_bytes(), &transcript_a, 0x00, 64);
    let g2_short_lo = sign_variant_bytes(GOV_SIG_DOMAIN, g2.as_bytes(), &transcript_a, 0x80, 32);
    let g2_short_hi = sign_variant_bytes(GOV_SIG_DOMAIN, g2.as_bytes(), &transcript_a, 0xFF, 32);

    assert!(g1_long.as_bytes() < g1_short_lo.as_bytes());
    assert!(g1_short_lo.as_bytes() < g1_short_hi.as_bytes());
    assert!(g2_long.as_bytes() < g2_short_lo.as_bytes());
    assert!(g2_short_lo.as_bytes() < g2_short_hi.as_bytes());

    let end_a1 = make_endorsement(
        &pa_enc.policy_cid,
        vec![
            GovernanceSignature {
                public_key: g1.clone(),
                signature: g1_long.clone(),
            },
            GovernanceSignature {
                public_key: g2.clone(),
                signature: g2_short_hi.clone(),
            },
        ],
    );
    let end_a2 = make_endorsement(
        &pa_enc.policy_cid,
        vec![
            GovernanceSignature {
                public_key: g1.clone(),
                signature: g1_short_hi.clone(),
            },
            GovernanceSignature {
                public_key: g2.clone(),
                signature: g2_long.clone(),
            },
        ],
    );
    let end_a3 = make_endorsement(
        &pa_enc.policy_cid,
        vec![
            GovernanceSignature {
                public_key: g1.clone(),
                signature: g1_short_lo.clone(),
            },
            GovernanceSignature {
                public_key: g2.clone(),
                signature: g2_short_lo.clone(),
            },
        ],
    );
    let end_a_short_hi = make_endorsement(
        &pa_enc.policy_cid,
        vec![
            GovernanceSignature {
                public_key: g1.clone(),
                signature: g1_short_hi.clone(),
            },
            GovernanceSignature {
                public_key: g2.clone(),
                signature: g2_short_hi.clone(),
            },
        ],
    );
    let end_b = make_endorsement(
        &pb_enc.policy_cid,
        vec![
            GovernanceSignature {
                public_key: g1.clone(),
                signature: sign_variant_bytes(
                    GOV_SIG_DOMAIN,
                    g1.as_bytes(),
                    &transcript_b,
                    0xFF,
                    32,
                ),
            },
            GovernanceSignature {
                public_key: g2.clone(),
                signature: sign_variant_bytes(
                    GOV_SIG_DOMAIN,
                    g2.as_bytes(),
                    &transcript_b,
                    0xFF,
                    32,
                ),
            },
        ],
    );

    let step_a1 = PolicyChainStep {
        raw_policy_bytes: &pa_enc.raw_bytes,
        endorsement: &end_a1,
    };
    let step_a2 = PolicyChainStep {
        raw_policy_bytes: &pa_enc.raw_bytes,
        endorsement: &end_a2,
    };
    let step_a3 = PolicyChainStep {
        raw_policy_bytes: &pa_enc.raw_bytes,
        endorsement: &end_a3,
    };
    let step_b = PolicyChainStep {
        raw_policy_bytes: &pb_enc.raw_bytes,
        endorsement: &end_b,
    };
    let raw_by_cid = |cid: &Cid| -> &[u8] {
        if cid == &pa_enc.policy_cid {
            &pa_enc.raw_bytes
        } else {
            &pb_enc.raw_bytes
        }
    };

    // Fits (64, 32) and (32, 64) (96 sig bytes + framing), but rejects (64, 64).
    let len_96 = encode_policy_endorsement(
        &end_a1,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode end_a1")
    .len();
    assert_eq!(
        len_96,
        encode_policy_endorsement(
            &end_a2,
            &CollectionBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("encode end_a2")
        .len()
    );
    let tight_coll = CollectionBounds {
        max_endorsement_bytes: len_96,
        ..CollectionBounds::DRAFT_DEFAULT
    };

    // 1. Equivalent-body merging across both batch orders and both incremental orders.
    let eq_12 = classify_policy_conflict(
        1,
        &[step_a1, step_a2],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_var_gov,
    )
    .expect("merging (64,32) and (32,64) endorsements must retain (32,32)");
    let eq_21 = classify_policy_conflict(
        1,
        &[step_a2, step_a1],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        verify_var_gov,
    )
    .expect("reversed batch order");
    assert_eq!(eq_12, eq_21);
    let PolicyConflictClassification::Equivalent { candidate } = &eq_12 else {
        panic!("expected Equivalent");
    };
    assert_eq!(candidate.endorsement, end_a_short_hi);
    assert_eq!(candidate.verified_signatures.get(&g1), Some(&g1_short_hi));
    assert_eq!(candidate.verified_signatures.get(&g2), Some(&g2_short_hi));

    for (first, second) in [(step_a1, step_a2), (step_a2, step_a1)] {
        let s1 = classify_policy_conflict(
            1,
            &[first],
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_gov,
        )
        .expect("s1");
        let s2 = classify_policy_conflict_incremental(
            1,
            &[RetainedPolicyCandidate {
                raw_policy_bytes: &pa_enc.raw_bytes,
                candidate: &s1.candidates()[0],
            }],
            &[second],
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_gov,
        )
        .expect("incremental equivalent governance merge must succeed");
        assert_eq!(s2, eq_12);
    }

    // 2. Equal-length lexicographic tie-breaking across all 6 batch permutations and incremental.
    let tie_steps = [step_a1, step_a2, step_a3];
    let perms = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut expected_tie = None;
    for perm in perms {
        let batch = [tie_steps[perm[0]], tie_steps[perm[1]], tie_steps[perm[2]]];
        let res = classify_policy_conflict(
            1,
            &batch,
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_gov,
        )
        .expect("governance tie-break merge");
        let PolicyConflictClassification::Equivalent { candidate } = &res else {
            panic!("expected Equivalent");
        };
        assert_eq!(candidate.endorsement, end_a3);
        assert_eq!(candidate.verified_signatures.get(&g1), Some(&g1_short_lo));
        assert_eq!(candidate.verified_signatures.get(&g2), Some(&g2_short_lo));
        if let Some(prev) = &expected_tie {
            assert_eq!(prev, &res);
        } else {
            expected_tie = Some(res);
        }
    }
    let expected_tie = expected_tie.expect("tie result");
    for perm in [[0, 1, 2], [2, 0, 1]] {
        let s1 = classify_policy_conflict(
            1,
            &[tie_steps[perm[0]]],
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_gov,
        )
        .expect("s1");
        let s2 = classify_policy_conflict_incremental(
            1,
            &[RetainedPolicyCandidate {
                raw_policy_bytes: &pa_enc.raw_bytes,
                candidate: &s1.candidates()[0],
            }],
            &[tie_steps[perm[1]]],
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_gov,
        )
        .expect("s2");
        let s3 = classify_policy_conflict_incremental(
            1,
            &[RetainedPolicyCandidate {
                raw_policy_bytes: &pa_enc.raw_bytes,
                candidate: &s2.candidates()[0],
            }],
            &[tie_steps[perm[2]]],
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &tight_coll,
            &ConflictBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
            verify_var_gov,
        )
        .expect("s3");
        assert_eq!(s3, expected_tie);
    }

    // 3. Subsequent governance equivocation under tight proof limits across batch and incremental.
    let (ref_a, ref_b) = if pa_enc.policy_cid < pb_enc.policy_cid {
        (end_a_short_hi.clone(), end_b.clone())
    } else {
        (end_b.clone(), end_a_short_hi.clone())
    };
    let expected_proof = PolicyEquivocationProof::new(
        ConflictVersion::DRAFT_V1,
        gen_enc.policy_cid.clone(),
        ref_a,
        ref_b,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("expected short policy proof");
    let min_proof_len = encode_policy_equivocation_proof(
        &expected_proof,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode expected policy proof")
    .len();

    let (one_long_a, one_long_b) = if pa_enc.policy_cid < pb_enc.policy_cid {
        (end_a1.clone(), end_b.clone())
    } else {
        (end_b.clone(), end_a1.clone())
    };
    let one_long_proof = PolicyEquivocationProof::new(
        ConflictVersion::DRAFT_V1,
        gen_enc.policy_cid.clone(),
        one_long_a,
        one_long_b,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("one-long policy proof");
    let one_long_proof_len = encode_policy_equivocation_proof(
        &one_long_proof,
        &tight_coll,
        &ConflictBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode one-long policy proof")
    .len();
    assert!(min_proof_len < one_long_proof_len);

    // 3a. Ultra-tight proof limit fitting ONLY A(32,32) + B(32,32): all 6 batch
    // permutations and duplicate-first incremental produce expected_proof.
    let ultra_tight_conflict = ConflictBounds {
        max_policy_equivocation_proof_bytes: min_proof_len,
        ..ConflictBounds::DRAFT_DEFAULT
    };
    let eq_steps = [step_a1, step_a2, step_b];
    for perm in perms {
        let batch = [eq_steps[perm[0]], eq_steps[perm[1]], eq_steps[perm[2]]];
        let res = classify_policy_conflict(
            1,
            &batch,
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &tight_coll,
            &ultra_tight_conflict,
            FormatPolicy::AllowDraft,
            verify_var_gov,
        )
        .expect("batch governance equivocation must fit ultra-tight proof bound");
        let PolicyConflictClassification::Equivocation {
            proof,
            offending_keys,
            ..
        } = res
        else {
            panic!("expected Equivocation");
        };
        assert_eq!(proof, expected_proof);
        assert_eq!(offending_keys, BTreeSet::from([g1.clone(), g2.clone()]));
        verify_policy_equivocation_proof(
            &proof,
            raw_by_cid(proof.endorsement_a().policy_cid()),
            raw_by_cid(proof.endorsement_b().policy_cid()),
            &chain,
            &ObjectBounds::DRAFT_DEFAULT,
            &tight_coll,
            &ultra_tight_conflict,
            FormatPolicy::AllowDraft,
            verify_var_gov,
        )
        .expect("policy proof verifies under ultra-tight bounds");
    }

    let g_dup1 = classify_policy_conflict(
        1,
        &[step_a1],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ultra_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_gov,
    )
    .expect("g_dup1");
    let g_dup2 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa_enc.raw_bytes,
            candidate: &g_dup1.candidates()[0],
        }],
        &[step_a2],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ultra_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_gov,
    )
    .expect("g_dup2");
    let g_dup3 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa_enc.raw_bytes,
            candidate: &g_dup2.candidates()[0],
        }],
        &[step_b],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &ultra_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_gov,
    )
    .expect("g_dup3");
    let PolicyConflictClassification::Equivocation {
        proof: g_dup_proof, ..
    } = g_dup3
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(g_dup_proof, expected_proof);

    // 3b. Rival-first incremental under limit fitting A(64,32)+B(32,32) but rejecting
    // A(64,64)+B(32,32) converges to the exact same canonical expected_proof.
    let mid_tight_conflict = ConflictBounds {
        max_policy_equivocation_proof_bytes: one_long_proof_len,
        ..ConflictBounds::DRAFT_DEFAULT
    };
    let g_riv1 = classify_policy_conflict(
        1,
        &[step_a1],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &mid_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_gov,
    )
    .expect("g_riv1");
    let g_riv2 = classify_policy_conflict_incremental(
        1,
        &[RetainedPolicyCandidate {
            raw_policy_bytes: &pa_enc.raw_bytes,
            candidate: &g_riv1.candidates()[0],
        }],
        &[step_b],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &mid_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_gov,
    )
    .expect("g_riv2");
    let g_riv2_ret: Vec<RetainedPolicyCandidate<'_>> = g_riv2
        .candidates()
        .iter()
        .map(|c| RetainedPolicyCandidate {
            raw_policy_bytes: raw_by_cid(&c.policy_cid),
            candidate: c,
        })
        .collect();
    let g_riv3 = classify_policy_conflict_incremental(
        1,
        &g_riv2_ret,
        &[step_a2],
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &mid_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_gov,
    )
    .expect("g_riv3 must converge to shortest signatures without BoundsExceeded");
    let PolicyConflictClassification::Equivocation {
        proof: g_riv_proof, ..
    } = g_riv3
    else {
        panic!("expected Equivocation");
    };
    assert_eq!(g_riv_proof, expected_proof);
    verify_policy_equivocation_proof(
        &g_riv_proof,
        raw_by_cid(g_riv_proof.endorsement_a().policy_cid()),
        raw_by_cid(g_riv_proof.endorsement_b().policy_cid()),
        &chain,
        &ObjectBounds::DRAFT_DEFAULT,
        &tight_coll,
        &mid_tight_conflict,
        FormatPolicy::AllowDraft,
        verify_var_gov,
    )
    .expect("rival-first policy proof verifies");
}
