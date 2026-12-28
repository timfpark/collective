use alloc::format;
use alloc::vec;
use alloc::vec::Vec;

use sha2::{Digest, Sha256};

use crate::CoreFormat;
use crate::cid::{Cid, CidVersion, HashAlgorithm, SHA256_DIGEST_LEN, SHA512_DIGEST_LEN};
use crate::codec::{CompressionCodec, EncryptionCodec, PayloadCodecVersion, SerializationCodec};
use crate::collection::{
    COLLECTION_ID_TEXT_PREFIX, CollectionBoundKind, CollectionBounds, CollectionError,
    CollectionFaultAttribution, CollectionFormatField, CollectionId, CollectionIdVersion,
    CollectionKeyListField, CollectionRecordKind, EndorsementVersion, GenesisCidFormat,
    GovernancePublicKey, GovernanceSignature, HeadFreshness, HeadHash, HeadOrdering, HeadPosition,
    HeadVersion, PolicyAnchor, PolicyChainInput, PolicyChainStep, PolicyEndorsement,
    PolicyFormatSpec, PolicyLinkage, PolicyRecord, PolicyRecordParams, PolicyVersion,
    PublisherPublicKey, PublisherSignature, STALE_HEAD_WARNING_BANNER, SignatureBytes, SignedHead,
    SignedHeadParams, ThresholdRole, UnsupportedFormatReason, canonicalize_governance_keys,
    canonicalize_governance_signatures, canonicalize_publisher_keys,
    canonicalize_publisher_signatures, compute_signed_head_hash, decode_policy_endorsement,
    decode_policy_format_spec, decode_policy_record_payload, decode_signed_head,
    encode_genesis_policy_object, encode_policy_endorsement, encode_policy_format_spec,
    encode_policy_record_payload, encode_signed_head, encode_successor_policy_object,
    evaluate_head_freshness, policy_endorsement_signing_transcript, signed_head_signing_transcript,
    verify_policy_chain, verify_signed_head,
};
use crate::envelope::EnvelopeVersion;
use crate::error::{LinkOrderViolation, ObjectBounds};
use crate::id::FormatPolicy;

const FIXTURE_GOV_SIG_DOMAIN: &[u8] = b"fixture-gov-sig-v1\x00";
const FIXTURE_PUB_SIG_DOMAIN: &[u8] = b"fixture-pub-sig-v1\x00";

fn fixture_sign_governance(pk: &GovernancePublicKey, transcript: &[u8]) -> SignatureBytes {
    let mut h = Sha256::new();
    h.update(FIXTURE_GOV_SIG_DOMAIN);
    h.update(pk.as_bytes());
    h.update(transcript);
    SignatureBytes::from_slice(&h.finalize(), &CollectionBounds::DRAFT_DEFAULT).expect("32B sig")
}

fn fixture_verify_governance(pk: &GovernancePublicKey, transcript: &[u8], sig: &[u8]) -> bool {
    let expected = fixture_sign_governance(pk, transcript);
    expected.as_bytes() == sig
}

fn fixture_sign_publisher(pk: &PublisherPublicKey, transcript: &[u8]) -> SignatureBytes {
    let mut h = Sha256::new();
    h.update(FIXTURE_PUB_SIG_DOMAIN);
    h.update(pk.as_bytes());
    h.update(transcript);
    SignatureBytes::from_slice(&h.finalize(), &CollectionBounds::DRAFT_DEFAULT).expect("32B sig")
}

fn fixture_verify_publisher(pk: &PublisherPublicKey, transcript: &[u8], sig: &[u8]) -> bool {
    let expected = fixture_sign_publisher(pk, transcript);
    expected.as_bytes() == sig
}

fn gov_key(seed: u8) -> GovernancePublicKey {
    let bytes: Vec<u8> = (0u8..32).map(|i| seed.wrapping_add(i)).collect();
    GovernancePublicKey::from_slice(&bytes, &CollectionBounds::DRAFT_DEFAULT).expect("gov key")
}

fn pub_key(seed: u8) -> PublisherPublicKey {
    let bytes: Vec<u8> = (0u8..32).map(|i| seed.wrapping_add(i)).collect();
    PublisherPublicKey::from_slice(&bytes, &CollectionBounds::DRAFT_DEFAULT).expect("pub key")
}

fn sample_genesis_policy(next_policy_format: PolicyFormatSpec) -> PolicyRecord {
    let bounds = CollectionBounds::DRAFT_DEFAULT;
    PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 0,
            linkage: PolicyLinkage::Genesis {
                genesis_salt: [0x42; 32],
                genesis_cid_format: GenesisCidFormat::DRAFT_V1_SHA256,
            },
            next_policy_format,
            governance_threshold: 2,
            governance_keys: canonicalize_governance_keys([
                gov_key(0x10),
                gov_key(0x20),
                gov_key(0x30),
            ]),
            publisher_threshold: 1,
            publisher_keys: canonicalize_publisher_keys([pub_key(0xA0), pub_key(0xB0)]),
            min_head_seq: 1,
        },
        &bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("valid genesis policy")
}

fn sign_endorsement(
    collection_id: &CollectionId,
    policy_seq: u64,
    policy_cid: &Cid,
    signers: &[GovernancePublicKey],
) -> PolicyEndorsement {
    let transcript = policy_endorsement_signing_transcript(collection_id, policy_seq, policy_cid);
    let sigs = canonicalize_governance_signatures(signers.iter().map(|pk| GovernanceSignature {
        public_key: pk.clone(),
        signature: fixture_sign_governance(pk, &transcript),
    }));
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
fn build_signed_head(
    collection_id: &CollectionId,
    policy_seq: u64,
    policy_cid: &Cid,
    seq: u64,
    target_cid: &Cid,
    prev_head_hash: Option<HeadHash>,
    history_index: Option<Cid>,
    issued_at: Option<u64>,
    valid_until: Option<u64>,
    signers: &[PublisherPublicKey],
) -> SignedHead {
    let bounds = CollectionBounds::DRAFT_DEFAULT;
    let placeholder_sig = SignatureBytes::from_slice(&[0x01; 32], &bounds).expect("placeholder");
    let draft_head = SignedHead::new(
        SignedHeadParams {
            head_version: HeadVersion::DRAFT_V1,
            collection_id: collection_id.clone(),
            policy_seq,
            policy_cid: policy_cid.clone(),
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
        &bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("draft head");
    let transcript = signed_head_signing_transcript(&draft_head);
    let sigs = canonicalize_publisher_signatures(signers.iter().map(|pk| PublisherSignature {
        public_key: pk.clone(),
        signature: fixture_sign_publisher(pk, &transcript),
    }));
    SignedHead::new(
        SignedHeadParams {
            head_version: HeadVersion::DRAFT_V1,
            collection_id: collection_id.clone(),
            policy_seq,
            policy_cid: policy_cid.clone(),
            seq,
            target_cid: target_cid.clone(),
            prev_head_hash,
            history_index,
            issued_at,
            valid_until,
            publisher_signatures: sigs,
        },
        &bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("signed head")
}

#[test]
fn collection_id_domain_separation_and_text_prefix_distinction() {
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let col_bounds = CollectionBounds::DRAFT_DEFAULT;
    let genesis = sample_genesis_policy(PolicyFormatSpec::DRAFT_V1_SHA256);
    let encoded = encode_genesis_policy_object(
        &genesis,
        CollectionIdVersion::DRAFT_V1,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("encode genesis");

    // Same raw bytes and same SHA-256 hash algorithm, yet domain separation
    // guarantees CollectionId digest != Cid digest.
    assert_eq!(encoded.collection_id.digest().len(), SHA256_DIGEST_LEN);
    assert_ne!(encoded.collection_id.digest(), encoded.policy_cid.digest());

    let text = encoded.collection_id.to_text();
    assert!(text.starts_with(COLLECTION_ID_TEXT_PREFIX));
    assert_eq!(
        CollectionId::from_text(&text),
        Ok(encoded.collection_id.clone())
    );

    // Cid text cannot parse as CollectionId and CollectionId text cannot parse as Cid.
    assert!(CollectionId::from_text(&encoded.policy_cid.to_text()).is_err());
    assert!(Cid::from_text(&text).is_err());
    assert!(CollectionId::from_text(&text.to_uppercase()).is_err());

    // DurableOnly rejects draft CollectionId verification.
    assert_eq!(
        encoded
            .collection_id
            .check_verifiable(FormatPolicy::DurableOnly),
        Err(CollectionError::UnsupportedFormat {
            field: CollectionFormatField::CollectionIdVersion,
            id: CollectionIdVersion::DRAFT_V1.as_u8(),
            reason: UnsupportedFormatReason::DraftNotAllowed,
        })
    );
}

#[test]
fn policy_cid_independent_of_endorsement_subsets_and_host_writer_defaults() {
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let col_bounds = CollectionBounds::DRAFT_DEFAULT;
    let p0 = sample_genesis_policy(PolicyFormatSpec::DRAFT_V1_SHA256);
    let enc0 = encode_genesis_policy_object(
        &p0,
        CollectionIdVersion::DRAFT_V1,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("encode p0");

    let p1 = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 1,
            linkage: PolicyLinkage::Successor {
                collection_id: enc0.collection_id.clone(),
                prev_policy_cid: enc0.policy_cid.clone(),
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA512,
            governance_threshold: 2,
            governance_keys: p0.governance_keys().to_vec(),
            publisher_threshold: 1,
            publisher_keys: canonicalize_publisher_keys([pub_key(0xC0)]),
            min_head_seq: 1,
        },
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("p1");

    // Two independent steward hosts with different local writer defaults (one
    // prefers SHA-256, another prefers SHA-512) must both follow
    // p0.next_policy_format() and emit identical bytes and CIDs.
    let enc1_host_a = encode_successor_policy_object(
        &p1,
        p0.next_policy_format(),
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("host A");
    let enc1_host_b = encode_successor_policy_object(
        &p1,
        p0.next_policy_format(),
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("host B");
    assert_eq!(enc1_host_a, enc1_host_b);

    // Two interchangeable 2-of-3 endorsement subsets (A+B vs A+C) sign the
    // exact same policy_cid and both verify cleanly to the exact same chain tip.
    let end_ab = sign_endorsement(
        &enc0.collection_id,
        1,
        &enc1_host_a.policy_cid,
        &[gov_key(0x10), gov_key(0x20)],
    );
    let end_ac = sign_endorsement(
        &enc0.collection_id,
        1,
        &enc1_host_a.policy_cid,
        &[gov_key(0x10), gov_key(0x30)],
    );
    assert_ne!(
        encode_policy_endorsement(&end_ab, &col_bounds, FormatPolicy::AllowDraft).unwrap(),
        encode_policy_endorsement(&end_ac, &col_bounds, FormatPolicy::AllowDraft).unwrap()
    );

    let chain_ab = verify_policy_chain(
        &enc0.collection_id,
        PolicyChainInput::new(
            &enc0.raw_bytes,
            &[PolicyChainStep {
                raw_policy_bytes: &enc1_host_a.raw_bytes,
                endorsement: &end_ab,
            }],
        ),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("chain A+B");
    let chain_ac = verify_policy_chain(
        &enc0.collection_id,
        PolicyChainInput::new(
            &enc0.raw_bytes,
            &[PolicyChainStep {
                raw_policy_bytes: &enc1_host_a.raw_bytes,
                endorsement: &end_ac,
            }],
        ),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("chain A+C");
    assert_eq!(chain_ab.active_policy_cid(), chain_ac.active_policy_cid());
}

#[test]
fn two_epoch_h1_to_h2_migration_and_noncanonical_vs_unsupported_format() {
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let col_bounds = CollectionBounds::DRAFT_DEFAULT;

    // Epoch 0 (H1 = SHA-256)
    let p0 = sample_genesis_policy(PolicyFormatSpec::DRAFT_V1_SHA256);
    let enc0 = encode_genesis_policy_object(
        &p0,
        CollectionIdVersion::DRAFT_V1,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("enc0");

    // Epoch 1 (H1 = SHA-256) schedules H2 = SHA-512 for epoch 2
    let p1 = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 1,
            linkage: PolicyLinkage::Successor {
                collection_id: enc0.collection_id.clone(),
                prev_policy_cid: enc0.policy_cid.clone(),
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA512,
            governance_threshold: 2,
            governance_keys: p0.governance_keys().to_vec(),
            publisher_threshold: 1,
            publisher_keys: p0.publisher_keys().to_vec(),
            min_head_seq: 1,
        },
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("p1");
    let enc1 = encode_successor_policy_object(
        &p1,
        p0.next_policy_format(),
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("enc1");
    let end1 = sign_endorsement(
        &enc0.collection_id,
        1,
        &enc1.policy_cid,
        &[gov_key(0x10), gov_key(0x20)],
    );

    // Epoch 2 (H2 = SHA-512) links H1 prev_policy_cid (mixed-hash ADR 0009!)
    let p2 = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 2,
            linkage: PolicyLinkage::Successor {
                collection_id: enc0.collection_id.clone(),
                prev_policy_cid: enc1.policy_cid.clone(),
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA512,
            governance_threshold: 2,
            governance_keys: p0.governance_keys().to_vec(),
            publisher_threshold: 1,
            publisher_keys: p0.publisher_keys().to_vec(),
            min_head_seq: 1,
        },
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("p2");
    let enc2 = encode_successor_policy_object(
        &p2,
        p1.next_policy_format(),
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("enc2");
    assert_eq!(
        enc2.policy_cid.hash_algorithm(),
        HashAlgorithm::DRAFT_SHA512
    );
    assert_eq!(enc2.policy_cid.digest().len(), SHA512_DIGEST_LEN);
    let end2 = sign_endorsement(
        &enc0.collection_id,
        2,
        &enc2.policy_cid,
        &[gov_key(0x20), gov_key(0x30)],
    );

    let chain = verify_policy_chain(
        &enc0.collection_id,
        PolicyChainInput::new(
            &enc0.raw_bytes,
            &[
                PolicyChainStep {
                    raw_policy_bytes: &enc1.raw_bytes,
                    endorsement: &end1,
                },
                PolicyChainStep {
                    raw_policy_bytes: &enc2.raw_bytes,
                    endorsement: &end2,
                },
            ],
        ),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("two-epoch H1->H2 migration succeeds");
    assert_eq!(chain.active_policy_seq(), 2);
    assert_eq!(chain.active_hash_algorithm(), HashAlgorithm::DRAFT_SHA512);

    // NonCanonicalFormat: encoding P2 with host's old default H1 (SHA-256)
    // when P1 mandated H2 (SHA-512) is rejected before fork classification!
    let bad_enc2 = encode_successor_policy_object(
        &p2,
        PolicyFormatSpec::DRAFT_V1_SHA256,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("bad enc2");
    let bad_end2 = sign_endorsement(
        &enc0.collection_id,
        2,
        &bad_enc2.policy_cid,
        &[gov_key(0x20), gov_key(0x30)],
    );
    let mut prefix = verify_policy_chain(
        &enc0.collection_id,
        PolicyChainInput::new(
            &enc0.raw_bytes,
            &[PolicyChainStep {
                raw_policy_bytes: &enc1.raw_bytes,
                endorsement: &end1,
            }],
        ),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("verified prefix");
    let err = prefix
        .verify_and_append(
            PolicyChainStep {
                raw_policy_bytes: &bad_enc2.raw_bytes,
                endorsement: &bad_end2,
            },
            &obj_bounds,
            &col_bounds,
            FormatPolicy::AllowDraft,
            fixture_verify_governance,
        )
        .expect_err("wrong hash must be NonCanonicalFormat");
    assert_eq!(
        err,
        CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::HashAlgorithm,
            expected: HashAlgorithm::DRAFT_SHA512.as_u8(),
            actual: HashAlgorithm::DRAFT_SHA256.as_u8(),
        }
    );
    assert_eq!(prefix.active_policy_cid(), &enc1.policy_cid);
    prefix
        .verify_and_append(
            PolicyChainStep {
                raw_policy_bytes: &enc2.raw_bytes,
                endorsement: &end2,
            },
            &obj_bounds,
            &col_bounds,
            FormatPolicy::AllowDraft,
            fixture_verify_governance,
        )
        .expect("a rejected page leaves the prefix usable");
    assert_eq!(prefix, chain);

    // UnsupportedFormat: P0 scheduling unknown hash 0x82 is accepted at epoch 0,
    // and verifying epoch 1 yields UnsupportedFormat (PolicyGap), never NonCanonicalFormat.
    let future_spec = PolicyFormatSpec {
        hash_algorithm: HashAlgorithm::from_u8(0x82),
        ..PolicyFormatSpec::DRAFT_V1_SHA256
    };
    let p0_future = sample_genesis_policy(future_spec);
    let enc0_future = encode_genesis_policy_object(
        &p0_future,
        CollectionIdVersion::DRAFT_V1,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("p0 scheduling future format is valid");
    verify_policy_chain(
        &enc0_future.collection_id,
        PolicyChainInput::genesis_only(&enc0_future.raw_bytes),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("un-upgraded host accepts P0 scheduling future format");

    let dummy_end = sign_endorsement(
        &enc0_future.collection_id,
        1,
        &enc0_future.policy_cid,
        &[gov_key(0x10), gov_key(0x20)],
    );
    let unsup_err = verify_policy_chain(
        &enc0_future.collection_id,
        PolicyChainInput::new(
            &enc0_future.raw_bytes,
            &[PolicyChainStep {
                raw_policy_bytes: &[],
                endorsement: &dummy_end,
            }],
        ),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect_err("un-upgraded host returns UnsupportedFormat on epoch 1");
    assert_eq!(
        unsup_err,
        CollectionError::UnsupportedFormat {
            field: CollectionFormatField::HashAlgorithm,
            id: 0x82,
            reason: UnsupportedFormatReason::Unknown,
        }
    );
    assert_eq!(
        unsup_err.fault_attribution(),
        CollectionFaultAttribution::PolicyGap
    );
}

#[test]
fn namespaced_successor_cannot_replace_a_legacy_pin_even_with_valid_endorsements() {
    let objects = ObjectBounds::DRAFT_DEFAULT;
    let bounds = CollectionBounds::DRAFT_DEFAULT;
    let draft = FormatPolicy::AllowDraft;
    let parent = sample_genesis_policy(PolicyFormatSpec::DRAFT_V1_SHA256);
    let genesis = encode_genesis_policy_object(
        &parent,
        CollectionIdVersion::DRAFT_V1,
        &objects,
        &bounds,
        draft,
    )
    .unwrap();
    let mut params = PolicyRecordParams {
        policy_version: PolicyVersion::NAMESPACED_V1,
        policy_seq: 1,
        linkage: PolicyLinkage::Successor {
            collection_id: genesis.collection_id.clone(),
            prev_policy_cid: genesis.policy_cid,
        },
        next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
        governance_threshold: parent.governance_threshold(),
        governance_keys: parent.governance_keys().to_vec(),
        publisher_threshold: parent.publisher_threshold(),
        publisher_keys: parent.publisher_keys().to_vec(),
        min_head_seq: 1,
    };
    assert!(matches!(
        PolicyRecord::new(params.clone(), &bounds, draft),
        Err(CollectionError::MalformedEncoding { .. })
    ));
    params.next_policy_format = PolicyFormatSpec::NAMESPACED_V1_SHA512;
    let record = PolicyRecord::new(params, &bounds, draft).unwrap();
    let encoded = encode_successor_policy_object(
        &record,
        PolicyFormatSpec::NAMESPACED_V1_SHA256,
        &objects,
        &bounds,
        draft,
    )
    .unwrap();
    let cert = sign_endorsement(
        &genesis.collection_id,
        1,
        &encoded.policy_cid,
        parent.governance_keys(),
    );
    let steps = [PolicyChainStep {
        raw_policy_bytes: &encoded.raw_bytes,
        endorsement: &cert,
    }];
    assert_eq!(
        CoreFormat::NamespacedV1.verify_policy_chain(
            &genesis.collection_id,
            PolicyChainInput::new(&genesis.raw_bytes, &steps),
            None,
            &objects,
            &bounds,
            draft,
            |_, _, _| panic!("pin must precede signature checks"),
        ),
        Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::SerializationCodec,
            expected: 0x81,
            actual: 0x82,
        })
    );
}

#[test]
fn signed_head_rollback_exhaustion_recovery_and_soft_freshness() {
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let col_bounds = CollectionBounds::DRAFT_DEFAULT;
    let p0 = sample_genesis_policy(PolicyFormatSpec::DRAFT_V1_SHA256);
    let enc0 = encode_genesis_policy_object(
        &p0,
        CollectionIdVersion::DRAFT_V1,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("enc0");
    let chain0 = verify_policy_chain(
        &enc0.collection_id,
        PolicyChainInput::genesis_only(&enc0.raw_bytes),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("chain0");

    let target1 = Cid::from_draft_sha256(b"commit-1");
    let target2 = Cid::from_draft_sha256(b"commit-2");

    // Head at (0, u64::MAX) with an already-expired valid_until = 1000
    let exhausted_head = build_signed_head(
        &enc0.collection_id,
        0,
        &enc0.policy_cid,
        u64::MAX,
        &target1,
        None,
        None,
        Some(500),
        Some(1_000),
        &[pub_key(0xA0)],
    );

    // Clock-free verification succeeds even though valid_until = 1000 is far in the past!
    let verified_max = verify_signed_head(
        &exhausted_head,
        &chain0,
        None,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_publisher,
    )
    .expect("clock-free verify succeeds past valid_until");
    assert_eq!(verified_max.ordering, HeadOrdering::Advances);
    assert_eq!(verified_max.position, HeadPosition::new(0, u64::MAX));

    // Separate injected-timestamp freshness evaluation emits soft STALE HEAD WARNING.
    assert_eq!(
        evaluate_head_freshness(&exhausted_head, 1_000),
        HeadFreshness::Fresh {
            valid_until: 1_000,
            remaining_secs: 0,
        }
    );
    let stale = evaluate_head_freshness(&exhausted_head, 1_001);
    assert_eq!(
        stale,
        HeadFreshness::Stale {
            valid_until: 1_000,
            overdue_secs: 1,
        }
    );
    assert!(stale.is_stale());
    assert_eq!(stale.warning_banner(), Some(STALE_HEAD_WARNING_BANNER));
    assert!(format!("{stale}").contains(STALE_HEAD_WARNING_BANNER));

    // Rollback within epoch 0 is rejected.
    let older_head = build_signed_head(
        &enc0.collection_id,
        0,
        &enc0.policy_cid,
        5,
        &target1,
        None,
        None,
        None,
        None,
        &[pub_key(0xA0)],
    );
    assert_eq!(
        verify_signed_head(
            &older_head,
            &chain0,
            Some(HeadPosition::new(0, u64::MAX)),
            &col_bounds,
            FormatPolicy::AllowDraft,
            fixture_verify_publisher,
        ),
        Err(CollectionError::HeadRollback {
            incoming: HeadPosition::new(0, 5),
            floor: HeadPosition::new(0, u64::MAX),
        })
    );

    // Equal position returns HeadOrdering::Equal (for idempotency / #99 conflict checks).
    let equal_res = verify_signed_head(
        &exhausted_head,
        &chain0,
        Some(HeadPosition::new(0, u64::MAX)),
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_publisher,
    )
    .expect("equal pos");
    assert_eq!(equal_res.ordering, HeadOrdering::Equal);

    // Recovery past (0, u64::MAX): stewards endorse P1 revoking compromised pub_key(0xA0)
    // and installing pub_key(0xD0) with min_head_seq = 1.
    let p1 = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 1,
            linkage: PolicyLinkage::Successor {
                collection_id: enc0.collection_id.clone(),
                prev_policy_cid: enc0.policy_cid.clone(),
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
            governance_threshold: 2,
            governance_keys: p0.governance_keys().to_vec(),
            publisher_threshold: 1,
            publisher_keys: canonicalize_publisher_keys([pub_key(0xD0)]),
            min_head_seq: 1,
        },
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("p1 recovery");
    let enc1 = encode_successor_policy_object(
        &p1,
        p0.next_policy_format(),
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("enc1 recovery");
    let end1 = sign_endorsement(
        &enc0.collection_id,
        1,
        &enc1.policy_cid,
        &[gov_key(0x10), gov_key(0x30)],
    );
    let chain1 = verify_policy_chain(
        &enc0.collection_id,
        PolicyChainInput::new(
            &enc0.raw_bytes,
            &[PolicyChainStep {
                raw_policy_bytes: &enc1.raw_bytes,
                endorsement: &end1,
            }],
        ),
        Some(&chain0.as_anchor()),
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("chain1");

    // Old epoch (0, u64::MAX) is now rejected as HeadRollback under chain1!
    assert_eq!(
        verify_signed_head(
            &exhausted_head,
            &chain1,
            Some(HeadPosition::new(0, u64::MAX)),
            &col_bounds,
            FormatPolicy::AllowDraft,
            fixture_verify_publisher,
        ),
        Err(CollectionError::HeadRollback {
            incoming: HeadPosition::new(0, u64::MAX),
            floor: HeadPosition::new(1, 1),
        })
    );

    // Recovery head (1, 1) strictly supersedes (0, u64::MAX)!
    let recovery_head = build_signed_head(
        &enc0.collection_id,
        1,
        &enc1.policy_cid,
        1,
        &target2,
        Some(verified_max.head_hash),
        None,
        None,
        None,
        &[pub_key(0xD0)],
    );
    let recovered = verify_signed_head(
        &recovery_head,
        &chain1,
        Some(HeadPosition::new(0, u64::MAX)),
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_publisher,
    )
    .expect("(1, 1) recovers past (0, u64::MAX)");
    assert_eq!(recovered.ordering, HeadOrdering::Advances);
    assert_eq!(recovered.position, HeadPosition::new(1, 1));
    assert_eq!(
        evaluate_head_freshness(&recovery_head, 9_999_999),
        HeadFreshness::Unbounded
    );
}

#[test]
fn wire_round_trips_and_negative_invariants() {
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let col_bounds = CollectionBounds::DRAFT_DEFAULT;

    // PolicyFormatSpec encode/decode + DurableOnly rejection
    let spec_bytes = encode_policy_format_spec(PolicyFormatSpec::DRAFT_V1_SHA256);
    assert_eq!(
        decode_policy_format_spec(&spec_bytes, FormatPolicy::AllowDraft),
        Ok(PolicyFormatSpec::DRAFT_V1_SHA256)
    );
    assert!(matches!(
        decode_policy_format_spec(&spec_bytes, FormatPolicy::DurableOnly),
        Err(CollectionError::UnsupportedFormat {
            reason: UnsupportedFormatReason::DraftNotAllowed,
            ..
        })
    ));
    assert!(matches!(
        decode_policy_format_spec(
            &[0x00, 0x81, 0x81, 0x81, 0x81, 0x81],
            FormatPolicy::AllowDraft
        ),
        Err(CollectionError::MalformedEncoding { .. })
    ));

    // PolicyRecord payload round-trip + DurableOnly rejection
    let p0 = sample_genesis_policy(PolicyFormatSpec::DRAFT_V1_SHA256);
    let payload = encode_policy_record_payload(&p0);
    assert_eq!(
        decode_policy_record_payload(&payload, &obj_bounds, &col_bounds, FormatPolicy::AllowDraft),
        Ok(p0.clone())
    );
    assert!(matches!(
        decode_policy_record_payload(
            &payload,
            &obj_bounds,
            &col_bounds,
            FormatPolicy::DurableOnly
        ),
        Err(CollectionError::UnsupportedFormat {
            field: CollectionFormatField::PolicyVersion,
            reason: UnsupportedFormatReason::DraftNotAllowed,
            ..
        })
    ));

    // Cross-record-kind confusion rejected with UnexpectedRecordKind
    let enc0 = encode_genesis_policy_object(
        &p0,
        CollectionIdVersion::DRAFT_V1,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let end1 = sign_endorsement(&enc0.collection_id, 1, &enc0.policy_cid, &[gov_key(0x10)]);
    let end_bytes =
        encode_policy_endorsement(&end1, &col_bounds, FormatPolicy::AllowDraft).unwrap();
    assert_eq!(
        decode_policy_endorsement(&end_bytes, &col_bounds, FormatPolicy::AllowDraft),
        Ok(end1)
    );
    assert_eq!(
        decode_signed_head(&end_bytes, &col_bounds, FormatPolicy::AllowDraft),
        Err(CollectionError::UnexpectedRecordKind {
            expected: CollectionRecordKind::SignedHead,
            actual: CollectionRecordKind::PolicyEndorsement,
        })
    );
    assert!(matches!(
        decode_policy_endorsement(&end_bytes, &col_bounds, FormatPolicy::DurableOnly),
        Err(CollectionError::UnsupportedFormat {
            field: CollectionFormatField::EndorsementVersion,
            reason: UnsupportedFormatReason::DraftNotAllowed,
            ..
        })
    ));

    // SignedHead round-trip + wrong record kind + DurableOnly
    let head = build_signed_head(
        &enc0.collection_id,
        0,
        &enc0.policy_cid,
        1,
        &Cid::from_draft_sha256(b"target"),
        None,
        Some(Cid::from_draft_sha256(b"history-index")),
        Some(1_700_000_000),
        Some(1_700_086_400),
        &[pub_key(0xA0)],
    );
    let head_bytes = encode_signed_head(&head, &col_bounds, FormatPolicy::AllowDraft).unwrap();
    assert_eq!(
        decode_signed_head(&head_bytes, &col_bounds, FormatPolicy::AllowDraft),
        Ok(head.clone())
    );
    assert_eq!(
        decode_policy_endorsement(&head_bytes, &col_bounds, FormatPolicy::AllowDraft),
        Err(CollectionError::UnexpectedRecordKind {
            expected: CollectionRecordKind::PolicyEndorsement,
            actual: CollectionRecordKind::SignedHead,
        })
    );
    assert!(matches!(
        decode_signed_head(&head_bytes, &col_bounds, FormatPolicy::DurableOnly),
        Err(CollectionError::UnsupportedFormat {
            field: CollectionFormatField::HeadVersion,
            reason: UnsupportedFormatReason::DraftNotAllowed,
            ..
        })
    ));

    // HeadHash computation rejects unsupported hash 0x82 and draft under DurableOnly
    assert_eq!(
        compute_signed_head_hash(
            &head,
            HashAlgorithm::from_u8(0x82),
            FormatPolicy::AllowDraft
        ),
        Err(CollectionError::UnsupportedFormat {
            field: CollectionFormatField::HashAlgorithm,
            id: 0x82,
            reason: UnsupportedFormatReason::Unknown,
        })
    );
    assert_eq!(
        compute_signed_head_hash(
            &head,
            HashAlgorithm::DRAFT_SHA256,
            FormatPolicy::DurableOnly
        ),
        Err(CollectionError::UnsupportedFormat {
            field: CollectionFormatField::HashAlgorithm,
            id: HashAlgorithm::DRAFT_SHA256.as_u8(),
            reason: UnsupportedFormatReason::DraftNotAllowed,
        })
    );

    // Unsorted keys & invalid thresholds rejected
    assert_eq!(
        PolicyRecord::new(
            PolicyRecordParams {
                policy_version: PolicyVersion::DRAFT_V1,
                policy_seq: 0,
                linkage: PolicyLinkage::Genesis {
                    genesis_salt: [0u8; 32],
                    genesis_cid_format: GenesisCidFormat::DRAFT_V1_SHA256,
                },
                next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
                governance_threshold: 1,
                governance_keys: vec![gov_key(0x20), gov_key(0x10)],
                publisher_threshold: 1,
                publisher_keys: vec![pub_key(0xA0)],
                min_head_seq: 1,
            },
            &col_bounds,
            FormatPolicy::AllowDraft,
        ),
        Err(CollectionError::UnsortedOrDuplicateKeys {
            field: CollectionKeyListField::GovernanceKeys,
            index: 1,
            kind: LinkOrderViolation::Unsorted,
        })
    );
    assert_eq!(
        PolicyRecord::new(
            PolicyRecordParams {
                policy_version: PolicyVersion::DRAFT_V1,
                policy_seq: 0,
                linkage: PolicyLinkage::Genesis {
                    genesis_salt: [0u8; 32],
                    genesis_cid_format: GenesisCidFormat::DRAFT_V1_SHA256,
                },
                next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
                governance_threshold: 2,
                governance_keys: vec![gov_key(0x10)],
                publisher_threshold: 1,
                publisher_keys: vec![pub_key(0xA0)],
                min_head_seq: 1,
            },
            &col_bounds,
            FormatPolicy::AllowDraft,
        ),
        Err(CollectionError::InvalidThreshold {
            role: ThresholdRole::Governance,
            threshold: 2,
            key_count: 1,
        })
    );
    assert!(matches!(
        PolicyRecord::new(
            PolicyRecordParams {
                policy_version: PolicyVersion::DRAFT_V1,
                policy_seq: 0,
                linkage: PolicyLinkage::Genesis {
                    genesis_salt: [0u8; 32],
                    genesis_cid_format: GenesisCidFormat::DRAFT_V1_SHA256,
                },
                next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
                governance_threshold: 1,
                governance_keys: vec![gov_key(0x10)],
                publisher_threshold: 1,
                publisher_keys: vec![pub_key(0xA0)],
                min_head_seq: 1,
            },
            &CollectionBounds {
                max_public_key_bytes: 16,
                ..col_bounds
            },
            FormatPolicy::AllowDraft,
        ),
        Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PublicKeyBytes,
            actual: 32,
            limit: 16,
        })
    ));
}

#[test]
fn policy_anchor_rollback_and_divergence_and_all_six_spec_fields() {
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let col_bounds = CollectionBounds::DRAFT_DEFAULT;
    let p0 = sample_genesis_policy(PolicyFormatSpec::DRAFT_V1_SHA256);
    let enc0 = encode_genesis_policy_object(
        &p0,
        CollectionIdVersion::DRAFT_V1,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let p1 = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 1,
            linkage: PolicyLinkage::Successor {
                collection_id: enc0.collection_id.clone(),
                prev_policy_cid: enc0.policy_cid.clone(),
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
            governance_threshold: 2,
            governance_keys: p0.governance_keys().to_vec(),
            publisher_threshold: 1,
            publisher_keys: p0.publisher_keys().to_vec(),
            min_head_seq: 1,
        },
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let enc1 = encode_successor_policy_object(
        &p1,
        p0.next_policy_format(),
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let end1 = sign_endorsement(
        &enc0.collection_id,
        1,
        &enc1.policy_cid,
        &[gov_key(0x10), gov_key(0x20)],
    );

    let anchor1 = PolicyAnchor::new(1, enc1.policy_cid.clone());
    // Policy rollback: chain ending at seq 0 against anchor at seq 1
    assert_eq!(
        verify_policy_chain(
            &enc0.collection_id,
            PolicyChainInput::genesis_only(&enc0.raw_bytes),
            Some(&anchor1),
            &obj_bounds,
            &col_bounds,
            FormatPolicy::AllowDraft,
            fixture_verify_governance,
        ),
        Err(CollectionError::PolicyRollback {
            incoming_policy_seq: 0,
            accepted_policy_seq: 1,
        })
    );

    // Policy anchor mismatch: chain reaching seq 1 with a different policy_cid
    let alt_anchor = PolicyAnchor::new(1, Cid::from_draft_sha256(b"competing-p1"));
    assert_eq!(
        verify_policy_chain(
            &enc0.collection_id,
            PolicyChainInput::new(
                &enc0.raw_bytes,
                &[PolicyChainStep {
                    raw_policy_bytes: &enc1.raw_bytes,
                    endorsement: &end1,
                }],
            ),
            Some(&alt_anchor),
            &obj_bounds,
            &col_bounds,
            FormatPolicy::AllowDraft,
            fixture_verify_governance,
        ),
        Err(CollectionError::PolicyAnchorMismatch {
            policy_seq: 1,
            expected_policy_cid: Cid::from_draft_sha256(b"competing-p1"),
            actual_policy_cid: enc1.policy_cid,
        })
    );

    // All 6 PolicyFormatSpec fields report UnsupportedFormat individually when unknown (0x82)
    let cases = [
        (
            PolicyFormatSpec {
                cid_version: CidVersion::from_u8(0x82),
                ..PolicyFormatSpec::DRAFT_V1_SHA256
            },
            CollectionFormatField::CidVersion,
        ),
        (
            PolicyFormatSpec {
                hash_algorithm: HashAlgorithm::from_u8(0x82),
                ..PolicyFormatSpec::DRAFT_V1_SHA256
            },
            CollectionFormatField::HashAlgorithm,
        ),
        (
            PolicyFormatSpec {
                envelope_version: EnvelopeVersion::from_u8(0x82),
                ..PolicyFormatSpec::DRAFT_V1_SHA256
            },
            CollectionFormatField::EnvelopeVersion,
        ),
        (
            PolicyFormatSpec {
                payload_codec_version: PayloadCodecVersion::from_u8(0x82),
                ..PolicyFormatSpec::DRAFT_V1_SHA256
            },
            CollectionFormatField::PayloadCodecVersion,
        ),
        (
            PolicyFormatSpec {
                serialization_codec: SerializationCodec::from_u8(0x82),
                ..PolicyFormatSpec::DRAFT_V1_SHA256
            },
            CollectionFormatField::SerializationCodec,
        ),
        (
            PolicyFormatSpec {
                policy_version: PolicyVersion::from_u8(0x82),
                ..PolicyFormatSpec::DRAFT_V1_SHA256
            },
            CollectionFormatField::PolicyVersion,
        ),
    ];
    for (spec, expected_field) in cases {
        assert_eq!(
            spec.validate_supported(FormatPolicy::AllowDraft),
            Err(CollectionError::UnsupportedFormat {
                field: expected_field,
                id: 0x82,
                reason: UnsupportedFormatReason::Unknown,
            })
        );
    }

    // Strict verifier rejects flipped signature bit and wrong role
    let transcript =
        policy_endorsement_signing_transcript(&enc0.collection_id, 1, &enc0.policy_cid);
    let gk = gov_key(0x10);
    let mut sig = fixture_sign_governance(&gk, &transcript)
        .as_bytes()
        .to_vec();
    assert!(fixture_verify_governance(&gk, &transcript, &sig));
    sig[0] ^= 0x01;
    assert!(!fixture_verify_governance(&gk, &transcript, &sig));

    // Uncompressed / unencrypted enforcement on genesis PolicyRecord
    let mut compressed_genesis = enc0.raw_bytes.clone();
    // envelope: [0x81, 0x00] (2B), codec: [0x81, 0x81, comp, enc]
    compressed_genesis[4] = CompressionCodec::DRAFT_V1.as_u8();
    let col_id_comp = CollectionId::from_genesis_policy_bytes(
        CollectionIdVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA256,
        &compressed_genesis,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(
        verify_policy_chain(
            &col_id_comp,
            PolicyChainInput::genesis_only(&compressed_genesis),
            None,
            &obj_bounds,
            &col_bounds,
            FormatPolicy::AllowDraft,
            fixture_verify_governance,
        ),
        Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::CompressionCodec,
            expected: CompressionCodec::NONE.as_u8(),
            actual: CompressionCodec::DRAFT_V1.as_u8(),
        })
    );

    let mut encrypted_genesis = enc0.raw_bytes.clone();
    encrypted_genesis[5] = EncryptionCodec::DRAFT_AEAD_V1.as_u8();
    let col_id_enc = CollectionId::from_genesis_policy_bytes(
        CollectionIdVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA256,
        &encrypted_genesis,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(
        verify_policy_chain(
            &col_id_enc,
            PolicyChainInput::genesis_only(&encrypted_genesis),
            None,
            &obj_bounds,
            &col_bounds,
            FormatPolicy::AllowDraft,
            fixture_verify_governance,
        ),
        Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::EncryptionCodec,
            expected: EncryptionCodec::NONE.as_u8(),
            actual: EncryptionCodec::DRAFT_AEAD_V1.as_u8(),
        })
    );
}
