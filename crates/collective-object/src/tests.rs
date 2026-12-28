use alloc::collections::BTreeSet;
use alloc::format;
use alloc::vec;
use alloc::vec::Vec;

use zeroize::ZeroizeOnDrop;

use crate::{
    AccessEnvelope, AccessSlot, BoundKind, CID_HEADER_LEN, Cid, CidVersion, CodecStage,
    CompressionCodec, ENVELOPE_VERSION_LEN, EncryptionCodec, EnvelopeVersion, FaultAttribution,
    FormatPolicy, HashAlgorithm, LinkOrderViolation, MAX_DIGEST_LEN, MIN_LINK_COUNT_FRAMING_LEN,
    ObjectBounds, ObjectEnvelope, ObjectError, ObjectKey, ObjectRef, PayloadCodecHeader,
    PayloadCodecVersion, SHA256_DIGEST_LEN, SerializationCodec, UnsupportedCodecReason,
    canonical_links_from_refs, canonicalize_links, is_draft_id, is_durable_id,
    validate_canonical_links, validate_canonical_slots,
};

fn assert_zeroize_on_drop<T: ZeroizeOnDrop>() {}

fn cid_for(label: &[u8]) -> Cid {
    Cid::from_draft_sha256(label)
}

#[test]
fn namespace_ranges_partition_durable_and_draft_ids() {
    assert!(!is_durable_id(0x00));
    assert!(!is_draft_id(0x00));
    assert!(is_durable_id(0x01));
    assert!(is_durable_id(0x7F));
    assert!(!is_draft_id(0x7F));
    assert!(is_draft_id(0x80));
    assert!(is_draft_id(0xFE));
    assert!(!is_durable_id(0x80));
    assert!(!is_durable_id(0xFF));
    assert!(!is_draft_id(0xFF));
}

#[test]
fn cid_from_raw_bytes_matches_nist_sha256_vectors_and_verifies() {
    // NIST FIPS 180-4 SHA-256("")
    let expected_empty: [u8; SHA256_DIGEST_LEN] = [
        0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f, 0xb9,
        0x24, 0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b, 0x78, 0x52,
        0xb8, 0x55,
    ];
    let cid_empty = Cid::from_raw_bytes(CidVersion::DRAFT_V1, HashAlgorithm::DRAFT_SHA256, b"")
        .expect("draft SHA-256 must be supported");
    assert_eq!(cid_empty.version(), CidVersion::DRAFT_V1);
    assert_eq!(cid_empty.hash_algorithm(), HashAlgorithm::DRAFT_SHA256);
    assert_eq!(cid_empty.digest(), expected_empty.as_slice());
    assert!(cid_empty.is_draft());
    assert_eq!(
        cid_empty.as_canonical_bytes().len(),
        CID_HEADER_LEN + SHA256_DIGEST_LEN
    );
    assert_eq!(cid_empty.verify_raw_bytes(b""), Ok(()));

    // NIST FIPS 180-4 SHA-256("abc")
    let expected_abc: [u8; SHA256_DIGEST_LEN] = [
        0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22,
        0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00,
        0x15, 0xad,
    ];
    let cid_abc = Cid::from_raw_bytes(CidVersion::DRAFT_V1, HashAlgorithm::DRAFT_SHA256, b"abc")
        .expect("draft SHA-256 must be supported");
    assert_eq!(cid_abc.digest(), expected_abc.as_slice());
    assert_eq!(cid_abc.verify_raw_bytes(b"abc"), Ok(()));

    // Round-trip through canonical self-delimiting bytes.
    let parsed = Cid::from_canonical_bytes(cid_abc.as_canonical_bytes())
        .expect("canonical CID bytes must parse back identically");
    assert_eq!(parsed, cid_abc);
}

#[test]
fn cid_verify_raw_bytes_detects_bit_flip_as_peer_fault() {
    let raw = b"immutable edition bytes";
    let cid = Cid::from_draft_sha256(raw);
    assert_eq!(cid.verify_raw_bytes(raw), Ok(()));

    let mut tampered = raw.to_vec();
    tampered[0] ^= 0x01;
    let err = cid
        .verify_raw_bytes(&tampered)
        .expect_err("single bit flip must fail CID verification");
    assert!(err.is_peer_fault());
    assert!(!err.is_post_cid_fault());
    assert_eq!(err.fault_attribution(), FaultAttribution::Peer);
    match err {
        ObjectError::CidMismatch { expected, actual } => {
            assert_eq!(expected, cid);
            assert_eq!(actual, Cid::from_draft_sha256(&tampered));
        }
        other => panic!("expected CidMismatch, got {other:?}"),
    }
}

#[test]
fn cid_unknown_version_and_hash_algorithm_are_unverifiable_but_parseable_in_links() {
    let unknown_alg = HashAlgorithm::from_u8(0x02);
    let foreign_cid = Cid::from_parts(CidVersion::DRAFT_V1, unknown_alg, &[0xAB; 48])
        .expect("unknown hash algorithm must be preserved for self-delimiting link traversal");
    assert_eq!(foreign_cid.hash_algorithm(), unknown_alg);
    assert_eq!(foreign_cid.digest().len(), 48);

    let parsed = Cid::from_canonical_bytes(foreign_cid.as_canonical_bytes())
        .expect("self-delimiting foreign CID must parse cleanly");
    assert_eq!(parsed, foreign_cid);

    let err = foreign_cid
        .verify_raw_bytes(b"any bytes")
        .expect_err("unknown hash algorithm cannot be verified");
    assert_eq!(
        err,
        ObjectError::UnsupportedHashAlgorithm {
            algorithm: unknown_alg
        }
    );
    assert_eq!(err.fault_attribution(), FaultAttribution::Unverifiable);
    assert!(!err.is_peer_fault());

    let unknown_ver = CidVersion::from_u8(0x02);
    let future_ver_cid = Cid::from_parts(unknown_ver, HashAlgorithm::from_u8(0x01), &[0xCD; 20])
        .expect("unknown CID version must remain parseable for forward-compatible links");
    let err = future_ver_cid
        .verify_raw_bytes(b"any bytes")
        .expect_err("unknown CID version cannot be verified");
    assert_eq!(
        err,
        ObjectError::UnsupportedCidVersion {
            version: unknown_ver
        }
    );
    assert_eq!(err.fault_attribution(), FaultAttribution::Unverifiable);

    // DurableOnly rejects Stage 1 draft CIDs as unverifiable.
    let draft_cid = Cid::from_draft_sha256(b"stage 1 sim");
    assert_eq!(
        draft_cid.verify_raw_bytes_with_policy(b"stage 1 sim", FormatPolicy::DurableOnly),
        Err(ObjectError::UnsupportedCidVersion {
            version: CidVersion::DRAFT_V1
        })
    );

    // Bounds check runs before hashing in verify_raw_bytes_within_bounds and
    // must NOT be classified as PostCid even for unrelated oversized bytes.
    let tiny_bounds = ObjectBounds {
        max_raw_object_bytes: 4,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let oversized_err = draft_cid
        .verify_raw_bytes_within_bounds(b"exceeds 4 bytes", &tiny_bounds, FormatPolicy::AllowDraft)
        .expect_err("oversized input must fail before hashing");
    assert_eq!(
        oversized_err,
        ObjectError::RawObjectTooLarge {
            actual: 15,
            limit: 4,
        }
    );
    assert_eq!(oversized_err.fault_attribution(), FaultAttribution::Peer);
    assert!(oversized_err.is_peer_fault());
    assert!(!oversized_err.is_post_cid_fault());

    // Exact boundary passes when bytes match CID and fails with CidMismatch when they do not.
    let exact_cid = Cid::from_draft_sha256(b"abcd");
    assert_eq!(
        exact_cid.verify_raw_bytes_within_bounds(b"abcd", &tiny_bounds, FormatPolicy::AllowDraft),
        Ok(())
    );
    assert!(matches!(
        exact_cid.verify_raw_bytes_within_bounds(b"abce", &tiny_bounds, FormatPolicy::AllowDraft),
        Err(ObjectError::CidMismatch { .. })
    ));
}

#[test]
fn cid_rejects_malformed_parts_and_canonical_encodings() {
    assert!(matches!(
        Cid::from_parts(
            CidVersion::from_u8(0x00),
            HashAlgorithm::DRAFT_SHA256,
            &[1; 32]
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        Cid::from_parts(CidVersion::DRAFT_V1, HashAlgorithm::from_u8(0x00), &[1; 32]),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        Cid::from_parts(CidVersion::DRAFT_V1, HashAlgorithm::DRAFT_SHA256, &[]),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    // Known hash algorithm fixes exactly one canonical digest length (32 for SHA-256).
    assert!(matches!(
        Cid::from_parts(
            CidVersion::DRAFT_V1,
            HashAlgorithm::DRAFT_SHA256,
            &[0x11; 31]
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        Cid::from_parts(
            CidVersion::DRAFT_V1,
            HashAlgorithm::DRAFT_SHA256,
            &[0x11; 33]
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    // Over-long digest for unknown algorithm exceeds MAX_DIGEST_LEN.
    assert_eq!(
        Cid::from_parts(
            CidVersion::DRAFT_V1,
            HashAlgorithm::from_u8(0x42),
            &[0xAA; MAX_DIGEST_LEN + 1]
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DigestBytes,
            actual: MAX_DIGEST_LEN + 1,
            limit: MAX_DIGEST_LEN,
        })
    );
    // Known hash algorithm fixes exactly one canonical digest length (32 for SHA-256),
    // even when paired with an unrecognized CID version (ADR 0009).
    let unknown_ver = CidVersion::from_u8(0x02);
    for bad_len in [1usize, 31, 33] {
        let bad_digest = vec![0x11; bad_len];
        assert!(matches!(
            Cid::from_parts(unknown_ver, HashAlgorithm::DRAFT_SHA256, &bad_digest),
            Err(ObjectError::MalformedEncoding { .. })
        ));
        let mut raw = vec![
            unknown_ver.as_u8(),
            HashAlgorithm::DRAFT_SHA256.as_u8(),
            bad_len as u8,
        ];
        raw.extend_from_slice(&bad_digest);
        assert!(matches!(
            Cid::from_canonical_bytes(&raw),
            Err(ObjectError::MalformedEncoding { .. })
        ));
    }
    let unknown_ver_valid_sha = Cid::from_parts(
        unknown_ver,
        HashAlgorithm::DRAFT_SHA256,
        &[0x22; SHA256_DIGEST_LEN],
    )
    .expect("unknown version with valid canonical SHA-256 digest length must parse");
    assert_eq!(
        Cid::from_canonical_bytes(unknown_ver_valid_sha.as_canonical_bytes()),
        Ok(unknown_ver_valid_sha.clone())
    );
    assert_eq!(
        unknown_ver_valid_sha.verify_raw_bytes(b"any"),
        Err(ObjectError::UnsupportedCidVersion {
            version: unknown_ver,
        })
    );

    // Truncated / trailing canonical bytes rejected.
    assert!(matches!(
        Cid::from_canonical_bytes(&[0x81, 0x81]),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    let valid = Cid::from_draft_sha256(b"ok");
    let mut with_trailing = valid.as_canonical_bytes().to_vec();
    with_trailing.push(0x00);
    assert!(matches!(
        Cid::from_canonical_bytes(&with_trailing),
        Err(ObjectError::MalformedEncoding { .. })
    ));
}

#[test]
fn cid_ordering_is_unsigned_byte_lexicographic_across_mixed_algorithms() {
    let c_v01 = Cid::from_parts(
        CidVersion::from_u8(0x01),
        HashAlgorithm::from_u8(0x01),
        &[0xFF; 32],
    )
    .expect("valid cid");
    let c_draft_low = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA256,
        &[0x00; 32],
    )
    .expect("valid cid");
    let c_draft_high = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA256,
        &[0x80; 32],
    )
    .expect("valid cid");
    let c_foreign_alg = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x82),
        &[0x01; 16],
    )
    .expect("valid cid");

    let mut list = vec![
        c_foreign_alg.clone(),
        c_draft_high.clone(),
        c_v01.clone(),
        c_draft_low.clone(),
    ];
    list.sort();

    assert_eq!(list, vec![c_v01, c_draft_low, c_draft_high, c_foreign_alg]);
    for pair in list.windows(2) {
        assert!(pair[0].as_canonical_bytes() < pair[1].as_canonical_bytes());
    }

    let set: BTreeSet<Cid> = list.iter().cloned().collect();
    assert_eq!(set.len(), 4);
}

#[test]
fn object_envelope_enforces_sorted_unique_links_and_unknown_version() {
    let a = cid_for(b"alpha");
    let b = cid_for(b"beta");
    let c = cid_for(b"gamma");
    let sorted = canonicalize_links([c.clone(), a.clone(), b.clone(), a.clone()]);
    assert_eq!(sorted.len(), 3);
    assert_eq!(validate_canonical_links(&sorted), Ok(()));

    // Valid envelope keeps payload_section completely opaque (even empty).
    let env = ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, sorted.clone(), Vec::new())
        .expect("valid envelope");
    assert_eq!(env.version(), EnvelopeVersion::DRAFT_V1);
    assert_eq!(env.links(), sorted.as_slice());
    assert!(env.payload_section().is_empty());
    assert_eq!(env.validate(), Ok(()));

    // Unsorted links rejected (never silently repaired).
    let unsorted = vec![sorted[1].clone(), sorted[0].clone()];
    let err = ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, unsorted, vec![1, 2, 3])
        .expect_err("unsorted links must be rejected");
    assert_eq!(
        err,
        ObjectError::UnsortedOrDuplicateLinks {
            index: 1,
            kind: LinkOrderViolation::Unsorted,
        }
    );
    assert!(err.is_post_cid_fault());

    // Duplicate links rejected.
    let duplicate = vec![sorted[0].clone(), sorted[0].clone()];
    let err = ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, duplicate, vec![1, 2, 3])
        .expect_err("duplicate links must be rejected");
    assert_eq!(
        err,
        ObjectError::UnsortedOrDuplicateLinks {
            index: 1,
            kind: LinkOrderViolation::Duplicate,
        }
    );

    // Unknown envelope version MUST return UnknownEnvelopeVersion even with empty
    // links (never silently interpreted as an envelope with empty links).
    let unknown_v2 = EnvelopeVersion::from_u8(0x02);
    let err = ObjectEnvelope::new(unknown_v2, Vec::new(), vec![0xDE, 0xAD])
        .expect_err("unknown envelope version must fail");
    assert_eq!(
        err,
        ObjectError::UnknownEnvelopeVersion {
            version: unknown_v2
        }
    );
    assert!(err.is_post_cid_fault());

    // Unknown version takes precedence over link-order validation.
    let unknown_draft_v2 = EnvelopeVersion::from_u8(0x82);
    let bad_links = vec![sorted[1].clone(), sorted[0].clone()];
    assert_eq!(
        ObjectEnvelope::new(unknown_draft_v2, bad_links, Vec::new()),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: unknown_draft_v2
        })
    );

    // DurableOnly policy rejects draft envelope version.
    assert_eq!(
        ObjectEnvelope::new_with_policy(
            EnvelopeVersion::DRAFT_V1,
            Vec::new(),
            Vec::new(),
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly,
        ),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::DRAFT_V1
        })
    );

    // Link-count bound enforced.
    let tight_bounds = ObjectBounds {
        max_links: 2,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        ObjectEnvelope::new_with_policy(
            EnvelopeVersion::DRAFT_V1,
            sorted,
            Vec::new(),
            &tight_bounds,
            FormatPolicy::AllowDraft,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: 3,
            limit: 2,
        })
    );
}

#[test]
fn object_envelope_accounts_for_version_framing_and_link_bytes_in_raw_object_bound() {
    let header_overhead = ENVELOPE_VERSION_LEN + MIN_LINK_COUNT_FRAMING_LEN;
    let link_a = cid_for(b"link-a");
    let link_b = cid_for(b"link-b");
    let two_links = canonicalize_links([link_b, link_a.clone()]);
    let cid_len = link_a.as_canonical_bytes().len();
    assert_eq!(cid_len, CID_HEADER_LEN + SHA256_DIGEST_LEN);

    // Regression: 4-byte raw limit must reject a 4-byte payload paired with a 35-byte draft CID
    // in both new_with_policy and validate_with_policy.
    let four_byte_bounds = ObjectBounds {
        max_raw_object_bytes: 4,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let expected_min = header_overhead + cid_len + 4;
    assert_eq!(
        ObjectEnvelope::new_with_policy(
            EnvelopeVersion::DRAFT_V1,
            vec![link_a.clone()],
            vec![1, 2, 3, 4],
            &four_byte_bounds,
            FormatPolicy::AllowDraft,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: expected_min,
            limit: 4,
        })
    );
    let env_with_one_link = ObjectEnvelope::new(
        EnvelopeVersion::DRAFT_V1,
        vec![link_a.clone()],
        vec![1, 2, 3, 4],
    )
    .expect("syntactically valid envelope");
    assert_eq!(env_with_one_link.min_encoded_len(), Some(expected_min));
    assert_eq!(
        env_with_one_link.validate_with_policy(&four_byte_bounds, FormatPolicy::AllowDraft),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: expected_min,
            limit: 4,
        })
    );

    // Boundary for envelope overhead with no links (header_overhead + 4 payload bytes).
    let no_link_min = header_overhead + 4;
    let under_no_link = ObjectBounds {
        max_raw_object_bytes: no_link_min - 1,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let exact_no_link = ObjectBounds {
        max_raw_object_bytes: no_link_min,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        ObjectEnvelope::new_with_policy(
            EnvelopeVersion::DRAFT_V1,
            Vec::new(),
            vec![1, 2, 3, 4],
            &under_no_link,
            FormatPolicy::AllowDraft,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: no_link_min,
            limit: no_link_min - 1,
        })
    );
    let env_no_links = ObjectEnvelope::new_with_policy(
        EnvelopeVersion::DRAFT_V1,
        Vec::new(),
        vec![1, 2, 3, 4],
        &exact_no_link,
        FormatPolicy::AllowDraft,
    )
    .expect("exact min_encoded_len must pass");
    assert_eq!(
        env_no_links.validate_with_policy(&under_no_link, FormatPolicy::AllowDraft),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: no_link_min,
            limit: no_link_min - 1,
        })
    );
    assert_eq!(
        env_no_links.validate_with_policy(&exact_no_link, FormatPolicy::AllowDraft),
        Ok(())
    );

    // Boundary for multiple links + payload.
    let two_link_min = header_overhead + (2 * cid_len) + 3;
    let env_two_links =
        ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, two_links, vec![0xAA, 0xBB, 0xCC])
            .expect("valid envelope");
    assert_eq!(env_two_links.min_encoded_len(), Some(two_link_min));
    assert_eq!(
        env_two_links.validate_with_policy(
            &ObjectBounds {
                max_raw_object_bytes: two_link_min - 1,
                ..ObjectBounds::DRAFT_DEFAULT
            },
            FormatPolicy::AllowDraft,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: two_link_min,
            limit: two_link_min - 1,
        })
    );
    assert_eq!(
        env_two_links.validate_with_policy(
            &ObjectBounds {
                max_raw_object_bytes: two_link_min,
                ..ObjectBounds::DRAFT_DEFAULT
            },
            FormatPolicy::AllowDraft,
        ),
        Ok(())
    );

    // Exact wire-encoded length validation accounts for wider codec framing (e.g., 4-byte link count).
    let wire_len_with_u32_count = two_link_min + 3;
    let tight_wire_bounds = ObjectBounds {
        max_raw_object_bytes: wire_len_with_u32_count - 1,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let exact_wire_bounds = ObjectBounds {
        max_raw_object_bytes: wire_len_with_u32_count,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        env_two_links.validate_with_encoded_len(
            wire_len_with_u32_count,
            &tight_wire_bounds,
            FormatPolicy::AllowDraft,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: wire_len_with_u32_count,
            limit: wire_len_with_u32_count - 1,
        })
    );
    assert_eq!(
        env_two_links.validate_with_encoded_len(
            wire_len_with_u32_count,
            &exact_wire_bounds,
            FormatPolicy::AllowDraft,
        ),
        Ok(())
    );
    assert!(matches!(
        env_two_links.validate_with_encoded_len(
            two_link_min - 1,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));
}

#[test]
fn object_envelope_verifies_required_refs_and_reports_link_mismatch() {
    let p1 = ObjectRef::public(cid_for(b"page-7"));
    let key_q = ObjectKey::from_array([0x5A; ObjectKey::RECOMMENDED_LEN]);
    let q = ObjectRef::keyed(cid_for(b"page-8"), key_q);
    let extra_atlas = cid_for(b"atlas");

    let links = canonical_links_from_refs([&p1, &q, &p1]);
    assert_eq!(links.len(), 2);
    let env = ObjectEnvelope::new(
        EnvelopeVersion::DRAFT_V1,
        links,
        vec![0x81, 0x82, 0x00, 0x00],
    )
    .expect("valid envelope");

    assert_eq!(env.verify_required_refs([&q, &p1, &q]), Ok(()));

    // Omitting a required child (q) and adding an extra link (extra_atlas) are both reported.
    let flawed_links = canonicalize_links([p1.cid().clone(), extra_atlas.clone()]);
    let flawed_env = ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, flawed_links, Vec::new())
        .expect("valid envelope syntax");
    assert_eq!(
        flawed_env.verify_required_refs([&p1, &q]),
        Err(ObjectError::LinkMismatch {
            missing: vec![q.cid().clone()],
            extra: vec![extra_atlas],
        })
    );
}

#[test]
fn payload_codec_header_validates_stages_policies_and_key_agreement() {
    let plain = PayloadCodecHeader::new(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::NONE,
        EncryptionCodec::NONE,
    )
    .expect("valid plaintext Stage 1 header");
    assert!(!plain.is_compressed());
    assert!(!plain.is_encrypted());
    assert!(plain.has_draft_identifiers());
    assert_eq!(PayloadCodecHeader::from_bytes(plain.to_bytes()), plain);

    let encrypted = PayloadCodecHeader::new(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::DRAFT_V1,
        EncryptionCodec::DRAFT_AEAD_V1,
    )
    .expect("valid compressed+encrypted Stage 1 header");
    assert!(encrypted.is_compressed());
    assert!(encrypted.is_encrypted());

    // DurableOnly rejects draft identifiers with DraftNotAllowed.
    assert_eq!(
        plain.validate(FormatPolicy::DurableOnly),
        Err(ObjectError::UnsupportedCodec {
            stage: CodecStage::PayloadCodecVersion,
            id: PayloadCodecVersion::DRAFT_V1.as_u8(),
            reason: UnsupportedCodecReason::DraftNotAllowed,
        })
    );

    // Reserved 0x00 is rejected for version and required serialization slot.
    let zero_ser = PayloadCodecHeader::from_raw_parts(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::from_u8(0x00),
        CompressionCodec::NONE,
        EncryptionCodec::NONE,
    );
    assert!(matches!(
        zero_ser.validate(FormatPolicy::AllowDraft),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Unfamiliar compression stage reports UnsupportedCodec BEFORE asking for a key (ADR 0009).
    let future_comp = PayloadCodecHeader::from_raw_parts(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::from_u8(0x02),
        EncryptionCodec::DRAFT_AEAD_V1,
    );
    assert_eq!(
        future_comp.validate_for_read(FormatPolicy::AllowDraft, false),
        Err(ObjectError::UnsupportedCodec {
            stage: CodecStage::Compression,
            id: 0x02,
            reason: UnsupportedCodecReason::Unknown,
        })
    );

    // ADR 0010 reference/codec agreement table (4 cases).
    let cid = cid_for(b"book");
    let pub_ref = ObjectRef::public(cid.clone());
    let key_ref = ObjectRef::keyed(cid, ObjectKey::from_array([0x33; 32]));

    assert_eq!(plain.check_object_ref(&pub_ref), Ok(()));
    assert_eq!(
        plain.validate_for_object_ref(FormatPolicy::AllowDraft, &pub_ref),
        Ok(())
    );
    assert_eq!(encrypted.check_object_ref(&key_ref), Ok(()));
    assert_eq!(
        encrypted.validate_for_object_ref(FormatPolicy::AllowDraft, &key_ref),
        Ok(())
    );
    assert_eq!(
        encrypted.check_object_ref(&pub_ref),
        Err(ObjectError::MissingPermission)
    );
    // Confidentiality downgrade (Keyed ref -> encryption = none) MUST be rejected.
    assert_eq!(
        plain.check_object_ref(&key_ref),
        Err(ObjectError::ReferenceCodecMismatch)
    );
    assert_eq!(
        future_comp.validate_for_object_ref(FormatPolicy::AllowDraft, &pub_ref),
        Err(ObjectError::UnsupportedCodec {
            stage: CodecStage::Compression,
            id: 0x02,
            reason: UnsupportedCodecReason::Unknown,
        })
    );
}

#[test]
fn object_key_redacts_debug_display_and_zeroizes_on_drop() {
    assert_zeroize_on_drop::<ObjectKey>();

    let secret_bytes = *b"TOP_SECRET_OBJECT_KEY_0123456789";
    let key = ObjectKey::from_array(secret_bytes);
    assert_eq!(key.len(), 32);
    assert!(!key.is_empty());
    assert_eq!(key.as_bytes(), secret_bytes.as_slice());

    // Directly exercise the exact zeroization routine invoked by Drop::drop.
    let mut ephemeral = key.clone();
    assert!(ephemeral.as_bytes().iter().any(|&b| b != 0));
    ephemeral.zeroize_in_place();
    assert!(ephemeral.as_bytes().iter().all(|&b| b == 0));

    let debug_str = format!("{key:?}");
    let display_str = format!("{key}");
    assert_eq!(debug_str, "ObjectKey([REDACTED])");
    assert_eq!(display_str, "[REDACTED]");
    assert!(!debug_str.contains("TOP_SECRET"));
    assert!(!display_str.contains("TOP_SECRET"));
    assert!(!debug_str.contains("544f50")); // hex of "TOP"
    assert!(!debug_str.contains("84, 79, 80")); // decimal of "TOP"

    // ObjectRef::Keyed Debug and Display also redact key material.
    let keyed_ref = ObjectRef::keyed(cid_for(b"private-book"), key.clone());
    let ref_debug = format!("{keyed_ref:?}");
    let ref_display = format!("{keyed_ref}");
    assert!(ref_debug.contains("ObjectKey([REDACTED])"));
    assert!(ref_display.contains("[REDACTED]"));
    assert!(!ref_debug.contains("TOP_SECRET"));
    assert!(!ref_display.contains("TOP_SECRET"));

    // Explicit .cid() and .into_cid() preserve bare CID without leaking key.
    let expected_cid = cid_for(b"private-book");
    assert_eq!(keyed_ref.cid(), &expected_cid);
    assert_eq!(keyed_ref.key(), Some(&key));
    assert!(keyed_ref.is_keyed());
    assert!(!keyed_ref.is_public());
    assert_eq!(keyed_ref.into_cid(), expected_cid);

    // Public ref exposes .cid() and no key.
    let pub_ref = ObjectRef::public(cid_for(b"public-book"));
    assert_eq!(pub_ref.cid(), &cid_for(b"public-book"));
    assert_eq!(pub_ref.key(), None);
    assert!(pub_ref.is_public());

    // Constant-time equality & constructors.
    let mut oversized_cap = Vec::with_capacity(128);
    oversized_cap.extend_from_slice(&secret_bytes);
    let key_from_vec = ObjectKey::from_vec(oversized_cap).expect("valid key vec");
    assert_eq!(key, key_from_vec);

    let other_key = ObjectKey::from_slice(&[0xEE; 16]).expect("valid 16-byte key");
    assert_ne!(key, other_key);

    // Empty and >255-byte keys rejected.
    assert!(matches!(
        ObjectKey::from_slice(&[]),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert_eq!(
        ObjectKey::from_vec(vec![0xAA; ObjectKey::MAX_LEN + 1]),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::KeyBytes,
            actual: ObjectKey::MAX_LEN + 1,
            limit: ObjectKey::MAX_LEN,
        })
    );
}

#[test]
fn access_envelope_enforces_canonical_slots_links_and_depth_cap() {
    let target = cid_for(b"edition-r1");
    let group_a = cid_for(b"subgroup-east");
    let group_b = cid_for(b"subgroup-west");
    let subgroups = canonicalize_links([group_b.clone(), group_a.clone()]);

    let slot_high = AccessSlot::from_slice(&[0xFF, 0x01]).expect("non-empty slot");
    let slot_low = AccessSlot::from_slice(&[0x01, 0xFF]).expect("non-empty slot");
    let slot_mid = AccessSlot::new(vec![0x80, 0x00]).expect("non-empty slot");

    // Empty slot rejected.
    assert!(matches!(
        AccessSlot::from_slice(&[]),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Unsorted slots rejected by AccessEnvelope::new and validate_canonical_slots.
    let unsorted_slots = vec![slot_high.clone(), slot_low.clone()];
    assert!(matches!(
        validate_canonical_slots(&unsorted_slots),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        AccessEnvelope::new(target.clone(), unsorted_slots, Vec::new(), None),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Duplicate slots rejected.
    assert!(matches!(
        AccessEnvelope::new(
            target.clone(),
            vec![slot_low.clone(), slot_low.clone()],
            Vec::new(),
            None
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Canonicalization produces sorted unique slots accepted by AccessEnvelope::new.
    let canonical_slots = AccessEnvelope::canonicalize_slots([
        slot_high.clone(),
        slot_low.clone(),
        slot_mid.clone(),
        slot_low.clone(),
    ]);
    assert_eq!(canonical_slots, vec![slot_low, slot_mid, slot_high]);

    // Unsorted subgroup_links rejected.
    let bad_groups = vec![subgroups[1].clone(), subgroups[0].clone()];
    assert_eq!(
        AccessEnvelope::new(target.clone(), canonical_slots.clone(), bad_groups, None),
        Err(ObjectError::UnsortedOrDuplicateLinks {
            index: 1,
            kind: LinkOrderViolation::Unsorted,
        })
    );

    // subgroup_links must not include target_cid.
    assert!(matches!(
        AccessEnvelope::new(
            target.clone(),
            canonical_slots.clone(),
            vec![target.clone()],
            None
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Empty encrypted roster when Some is rejected.
    assert!(matches!(
        AccessEnvelope::new(
            target.clone(),
            canonical_slots.clone(),
            Vec::new(),
            Some(Vec::new())
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Valid edition envelope with subgroups and encrypted roster.
    let edition_env = AccessEnvelope::new(
        target.clone(),
        canonical_slots.clone(),
        subgroups.clone(),
        Some(vec![0xCA, 0xFE]),
    )
    .expect("valid access envelope");
    assert_eq!(edition_env.target_cid(), &target);
    assert_eq!(edition_env.slots(), canonical_slots.as_slice());
    assert_eq!(edition_env.subgroup_links(), subgroups.as_slice());
    assert_eq!(edition_env.roster(), Some(&[0xCA, 0xFE][..]));

    // required_links() equals sorted unique union of target_cid and subgroup_links.
    let req_links = edition_env.required_links();
    assert_eq!(req_links.len(), 3);
    assert_eq!(validate_canonical_links(&req_links), Ok(()));
    assert!(req_links.contains(&target));
    assert!(req_links.contains(&group_a));
    assert!(req_links.contains(&group_b));

    // Depth <= 2 invariant helpers (ADR 0010).
    assert!(matches!(
        AccessEnvelope::check_nesting_depth(0),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert_eq!(AccessEnvelope::check_nesting_depth(1), Ok(()));
    assert_eq!(AccessEnvelope::check_nesting_depth(2), Ok(()));
    assert_eq!(
        AccessEnvelope::check_nesting_depth(3),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::AccessEnvelopeDepth,
            actual: 3,
            limit: 2,
        })
    );

    // Edition envelope (depth 1) with subgroup_links advances to depth 2.
    assert_eq!(edition_env.validate_at_depth(1), Ok(()));
    assert_eq!(edition_env.child_envelope_depth(1), Ok(Some(2)));
    // Placing an envelope with subgroup_links at depth 2 would traverse to depth 3 (> 2).
    assert_eq!(
        edition_env.validate_at_depth(2),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::AccessEnvelopeDepth,
            actual: 3,
            limit: 2,
        })
    );
    assert_eq!(
        edition_env.child_envelope_depth(2),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::AccessEnvelopeDepth,
            actual: 3,
            limit: 2,
        })
    );

    // Leaf subgroup envelope (depth 2, no subgroup_links) is valid and terminal.
    let leaf_subgroup = AccessEnvelope::new(target, canonical_slots, Vec::new(), None)
        .expect("valid leaf subgroup envelope");
    assert_eq!(leaf_subgroup.validate_at_depth(2), Ok(()));
    assert_eq!(leaf_subgroup.child_envelope_depth(2), Ok(None));

    // Outer codec must declare encryption = none.
    let plain_header = PayloadCodecHeader::new(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::NONE,
        EncryptionCodec::NONE,
    )
    .expect("plain header");
    let enc_header = PayloadCodecHeader::new(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::NONE,
        EncryptionCodec::DRAFT_AEAD_V1,
    )
    .expect("enc header");
    assert_eq!(AccessEnvelope::validate_outer_codec(&plain_header), Ok(()));
    assert!(matches!(
        AccessEnvelope::validate_outer_codec(&enc_header),
        Err(ObjectError::MalformedEncoding { .. })
    ));
}

#[test]
fn object_error_separates_peer_unverifiable_and_post_cid_faults() {
    let cid_a = cid_for(b"a");
    let cid_b = cid_for(b"b");

    let cases: &[(ObjectError, FaultAttribution)] = &[
        (
            ObjectError::CidMismatch {
                expected: cid_a.clone(),
                actual: cid_b.clone(),
            },
            FaultAttribution::Peer,
        ),
        (
            ObjectError::RawObjectTooLarge {
                actual: 100,
                limit: 50,
            },
            FaultAttribution::Peer,
        ),
        (
            ObjectError::UnsupportedCidVersion {
                version: CidVersion::from_u8(0x02),
            },
            FaultAttribution::Unverifiable,
        ),
        (
            ObjectError::UnsupportedHashAlgorithm {
                algorithm: HashAlgorithm::from_u8(0x02),
            },
            FaultAttribution::Unverifiable,
        ),
        (
            ObjectError::UnknownEnvelopeVersion {
                version: EnvelopeVersion::from_u8(0x02),
            },
            FaultAttribution::PostCid,
        ),
        (
            ObjectError::UnsortedOrDuplicateLinks {
                index: 1,
                kind: LinkOrderViolation::Unsorted,
            },
            FaultAttribution::PostCid,
        ),
        (
            ObjectError::BoundsExceeded {
                kind: BoundKind::DecompressedBytes,
                actual: 100,
                limit: 50,
            },
            FaultAttribution::PostCid,
        ),
        (
            ObjectError::UnsupportedCodec {
                stage: CodecStage::Compression,
                id: 0x02,
                reason: UnsupportedCodecReason::Unknown,
            },
            FaultAttribution::PostCid,
        ),
        (ObjectError::MissingPermission, FaultAttribution::PostCid),
        (
            ObjectError::ReferenceCodecMismatch,
            FaultAttribution::PostCid,
        ),
        (ObjectError::DecryptionFailed, FaultAttribution::PostCid),
        (ObjectError::DecompressionFailed, FaultAttribution::PostCid),
        (
            ObjectError::MalformedEncoding { detail: "bad byte" },
            FaultAttribution::PostCid,
        ),
        (
            ObjectError::LinkMismatch {
                missing: vec![cid_a],
                extra: vec![cid_b],
            },
            FaultAttribution::PostCid,
        ),
    ];

    for (err, expected) in cases {
        assert_eq!(err.fault_attribution(), *expected, "error: {err:?}");
        assert_eq!(err.is_peer_fault(), *expected == FaultAttribution::Peer);
        assert_eq!(
            err.is_post_cid_fault(),
            *expected == FaultAttribution::PostCid
        );
        let msg = format!("{err}");
        assert!(!msg.is_empty());
        let _: &dyn core::error::Error = err;
    }
}

#[test]
fn uvarint_enforces_minimal_canonical_leb128_and_bounds() {
    use crate::{decode_uvarint, encode_uvarint, uvarint_encoded_len};

    let valid_cases: &[(u64, &[u8])] = &[
        (0, &[0x00]),
        (1, &[0x01]),
        (127, &[0x7F]),
        (128, &[0x80, 0x01]),
        (255, &[0xFF, 0x01]),
        (16_383, &[0xFF, 0x7F]),
        (16_384, &[0x80, 0x80, 0x01]),
        (
            u64::MAX,
            &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01],
        ),
    ];
    for &(value, expected) in valid_cases {
        let mut buf = Vec::new();
        encode_uvarint(value, &mut buf);
        assert_eq!(buf.as_slice(), expected);
        assert_eq!(uvarint_encoded_len(value), expected.len());
        let (decoded, rest) = decode_uvarint(&buf).expect("valid uvarint");
        assert_eq!(decoded, value);
        assert!(rest.is_empty());
    }

    // Trailing slice is preserved for prefix decoding.
    let (v, rest) = decode_uvarint(&[0x80, 0x01, 0xDE, 0xAD]).expect("prefix decode");
    assert_eq!(v, 128);
    assert_eq!(rest, &[0xDE, 0xAD]);

    // Malformed: empty, truncated, overlong non-canonical, u64 overflow, >10 bytes.
    let invalid_cases: &[&[u8]] = &[
        &[],
        &[0x80],
        &[0x80, 0x00],
        &[0x85, 0x00],
        &[0x80, 0x80, 0x00],
        &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00],
        &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02],
        &[
            0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x81, 0x01,
        ],
    ];
    for &bad in invalid_cases {
        assert!(
            matches!(
                decode_uvarint(bad),
                Err(ObjectError::MalformedEncoding { .. })
            ),
            "expected MalformedEncoding for {bad:02x?}"
        );
    }
}

#[test]
fn cid_text_encoding_enforces_strict_lowercase_hex() {
    let cid = Cid::from_draft_sha256(b"hello");
    let text = cid.to_text();
    assert_eq!(text, format!("{cid}"));
    assert_eq!(text.len(), 70);
    assert_eq!(Cid::from_text(&text), Ok(cid.clone()));
    assert_eq!(text.parse::<Cid>(), Ok(cid));

    let upper = text.to_ascii_uppercase();
    for bad in [
        "",
        "818120",
        "818101a", // odd length
        &upper,
        &format!("0x{text}"),
        &format!(" {text}"),
        &format!("{text}\n"),
        &"a".repeat(600), // exceeds max text length
    ] {
        assert!(
            matches!(
                Cid::from_text(bad),
                Err(ObjectError::MalformedEncoding { .. })
            ),
            "expected MalformedEncoding for `{bad}`"
        );
    }
}

#[test]
fn draft_rle_compression_round_trips_edge_boundaries_and_rejects_corrupt_streams() {
    use crate::{compress_draft_v1, decompress_draft_v1};

    // Empty, single byte, 128-byte literal boundary, 129-byte repeat boundary, 300-byte run.
    let alternating_130: Vec<u8> = (0u8..130).collect();
    let run_129 = vec![0x5Au8; 129];
    let run_300 = vec![0xA5u8; 300];
    let mixed = [b"abc".as_slice(), &[0xFF; 200], b"xyz".as_slice()].concat();

    for sample in [
        &[][..],
        b"x",
        b"aa",
        &alternating_130,
        &run_129,
        &run_300,
        &mixed,
    ] {
        let compressed = compress_draft_v1(sample);
        let restored = decompress_draft_v1(&compressed, 1024).expect("valid RLE decode");
        assert_eq!(restored.as_slice(), sample);
    }

    // Corrupt streams: empty, non-canonical length, short output, trailing bytes, truncated repeat.
    for bad in [
        &[][..],
        &[0x80, 0x00],          // non-canonical uvarint len
        &[0x05, 0x00, b'a'],    // declared 5, produced 1
        &[0x00, 0x00, b'a'],    // declared 0, trailing packet
        &[0x01, 0x00, b'a', 0], // trailing byte past declared len
        &[0x03, 0x81],          // repeat packet missing value byte
    ] {
        assert_eq!(
            decompress_draft_v1(bad, 1024),
            Err(ObjectError::DecompressionFailed),
            "expected DecompressionFailed for {bad:02x?}"
        );
    }

    // Pre-allocation decompression bomb check.
    assert_eq!(
        decompress_draft_v1(&[0x81, 0x01], 128),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: 129,
            limit: 128,
        })
    );
}

#[test]
fn draft_aead_v1_detects_key_commit_auth_ad_and_ciphertext_tampering() {
    use crate::{
        DRAFT_AEAD_NONCE_LEN, DRAFT_AEAD_OVERHEAD, decrypt_draft_aead_v1, encrypt_draft_aead_v1,
    };

    let key = ObjectKey::from_array([0x42; 32]);
    let other_key = ObjectKey::from_array([0x43; 32]);
    let nonce = [0x11; DRAFT_AEAD_NONCE_LEN];
    let ad = b"envelope-and-codec-prefix";

    // Empty plaintext and multi-block (> 64 bytes) plaintext round-trip.
    for plaintext in [&[][..], b"short", &[0xAB; 100][..]] {
        let encrypted = encrypt_draft_aead_v1(&key, nonce, ad, plaintext).expect("encrypt");
        assert_eq!(encrypted.len(), DRAFT_AEAD_OVERHEAD + plaintext.len());
        let decrypted = decrypt_draft_aead_v1(&key, ad, &encrypted).expect("decrypt");
        assert_eq!(decrypted.as_slice(), plaintext);

        // Wrong key fails.
        assert_eq!(
            decrypt_draft_aead_v1(&other_key, ad, &encrypted),
            Err(ObjectError::DecryptionFailed)
        );
        // Altered AD fails.
        assert_eq!(
            decrypt_draft_aead_v1(&key, b"envelope-and-codec-prefiy", &encrypted),
            Err(ObjectError::DecryptionFailed)
        );
        // Single bit flip anywhere in nonce, commitment tag, ciphertext, or auth tag fails.
        for bit_pos in [0, DRAFT_AEAD_NONCE_LEN, encrypted.len() - 1] {
            let mut tampered = encrypted.clone();
            tampered[bit_pos] ^= 0x01;
            assert_eq!(
                decrypt_draft_aead_v1(&key, ad, &tampered),
                Err(ObjectError::DecryptionFailed)
            );
        }
    }

    // WriteEncryption Debug formatting must never leak key bytes.
    let write_enc = crate::WriteEncryption::DraftAeadV1 { key: &key, nonce };
    let dbg = format!("{write_enc:?}");
    assert!(dbg.contains("ObjectKey([REDACTED])"));
    assert!(!dbg.contains("66, 66"));
}

#[test]
fn retired_serialization_is_rejected_before_permissions_or_entity_dispatch() {
    use crate::{
        CommitBounds, WriteEncryption, decode_access_envelope_object, decode_commit_object,
        decode_head_target_object, decode_history_index_object, decode_object_for_ref,
        encode_object_with_serialization,
    };

    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let history = CommitBounds::DRAFT_DEFAULT;
    let raw = &[0x81, 0, 0x81, 0x81, 0, 0x81];
    let cid = &Cid::from_draft_sha256(raw);
    let expected = ObjectError::UnsupportedCodec {
        stage: CodecStage::Serialization,
        id: 0x81,
        reason: UnsupportedCodecReason::Unknown,
    };
    assert_eq!(
        encode_object_with_serialization(
            &[],
            &[],
            SerializationCodec::from_u8(0x81),
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy
        )
        .unwrap_err(),
        expected
    );
    assert_eq!(
        decode_object_for_ref(&ObjectRef::public(cid.clone()), raw, &bounds, policy).unwrap_err(),
        expected
    );
    assert_eq!(
        decode_commit_object(cid, raw, None, &bounds, &history, policy).unwrap_err(),
        expected
    );
    assert_eq!(
        decode_access_envelope_object(cid, raw, 1, &bounds, policy).unwrap_err(),
        expected
    );
    assert_eq!(
        decode_history_index_object(cid, raw, &bounds, &history, policy).unwrap_err(),
        expected
    );
    assert!(matches!(
        decode_head_target_object(cid, raw, &bounds, &history, policy),
        Err(error) if error == expected
    ));
}

#[test]
fn decoded_object_debug_redacts_entity_bytes_and_payload_section() {
    use crate::{
        DRAFT_AEAD_NONCE_LEN, WriteEncryption, decode_object_for_ref, encode_object,
        encode_object_ref,
    };

    let parent_key = ObjectKey::from_array(*b"PARENT_SECRET_KEY_0123456789ABCD");
    let child_key_bytes = *b"CHILD_SECRET_KEY_MATERIAL_012345";
    let child_key = ObjectKey::from_array(child_key_bytes);
    let child_cid = cid_for(b"encrypted-child-page");
    let child_ref = ObjectRef::keyed(child_cid.clone(), child_key);

    let entity_bytes = encode_object_ref(&child_ref);
    let links = vec![child_cid];
    let encoded_parent = encode_object(
        &links,
        &entity_bytes,
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 {
            key: &parent_key,
            nonce: [0x24; DRAFT_AEAD_NONCE_LEN],
        },
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode encrypted parent");

    let parent_ref = ObjectRef::keyed(encoded_parent.cid().clone(), parent_key);
    let decoded = decode_object_for_ref(
        &parent_ref,
        encoded_parent.raw_bytes(),
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode encrypted parent");

    let compact = format!("{decoded:?}");
    let pretty = format!("{decoded:#?}");
    let expected_payload_len = decoded.envelope().payload_section().len();
    let expected_entity_len = decoded.entity_bytes().len();

    for rendered in [&compact, &pretty] {
        assert!(rendered.contains("DecodedObject"));
        assert!(rendered.contains("envelope_version"));
        assert!(rendered.contains("EnvelopeVersion::DRAFT_V1"));
        assert!(rendered.contains("links"));
        assert!(rendered.contains("codec_header"));
        assert!(rendered.contains(&format!("payload_section_len: {expected_payload_len}")));
        assert!(rendered.contains(&format!("entity_bytes_len: {expected_entity_len}")));
        assert!(!rendered.contains("entity_bytes:"));
        assert!(!rendered.contains("payload_section:"));
        assert!(!rendered.contains("CHILD_SECRET"));
        assert!(!rendered.contains("67, 72, 73")); // decimal of "CHI"
        assert!(!rendered.contains("434849")); // hex of "CHI"
    }
    // Pretty-printed byte lists put one byte per line; ensure key prefix does not appear.
    assert!(!pretty.contains("67,\n"));
}

#[test]
fn decode_access_envelope_enforces_max_decompressed_bytes_bound() {
    use crate::{decode_access_envelope, encode_access_envelope};

    let target = cid_for(b"edition-root");
    let subgroup = cid_for(b"subgroup-readers");
    let slot = AccessSlot::from_slice(&[0x10, 0x20, 0x30, 0x40]).expect("valid slot");
    let envelope = AccessEnvelope::new(
        target,
        vec![slot],
        vec![subgroup],
        Some(vec![0xDE, 0xAD, 0xBE, 0xEF]),
    )
    .expect("valid AccessEnvelope");
    let encoded = encode_access_envelope(&envelope);
    let cid = cid_for(&encoded);

    // Exact ceiling is accepted.
    let exact_bounds = ObjectBounds {
        max_decompressed_bytes: encoded.len(),
        ..ObjectBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        decode_access_envelope(&cid, &encoded, &exact_bounds, FormatPolicy::AllowDraft),
        Ok(envelope)
    );

    // One byte above the ceiling is rejected before parsing or allocation.
    let under_bounds = ObjectBounds {
        max_decompressed_bytes: encoded.len() - 1,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let err = decode_access_envelope(&cid, &encoded, &under_bounds, FormatPolicy::AllowDraft)
        .expect_err("payload 1 byte above max_decompressed_bytes must fail");
    assert_eq!(
        err,
        ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: encoded.len(),
            limit: encoded.len() - 1,
        }
    );
    assert_eq!(err.fault_attribution(), FaultAttribution::PostCid);

    // Oversized malformed input is still rejected with BoundsExceeded(DecompressedBytes) upfront.
    let malformed_oversized = vec![0xFF; 64];
    let tiny_bounds = ObjectBounds {
        max_decompressed_bytes: 8,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        decode_access_envelope(
            &cid,
            &malformed_oversized,
            &tiny_bounds,
            FormatPolicy::AllowDraft
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: 64,
            limit: 8,
        })
    );
}
