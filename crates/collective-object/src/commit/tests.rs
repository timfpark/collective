use alloc::format;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sha2::{Digest, Sha256};

use crate::{
    AuthorVerificationStatus, BoundKind, COMMIT_V1, Cid, CidVersion, Commit, CommitAuthor,
    CommitBounds, CommitParentRef, CompressionCodec, EncryptionCodec, EnvelopeVersion,
    FaultAttribution, FormatPolicy, HISTORY_INDEX_V1, HistoryIndex,
    NAMESPACED_COMMIT_AUTHOR_SIGNING_DOMAIN, ObjectBounds, ObjectEnvelope, ObjectError, ObjectKey,
    ObjectRef, PayloadCodecHeader, PayloadCodecVersion, Schema, SerializationCodec,
    WriteEncryption, commit_author_signing_transcript, decode_commit, decode_commit_object,
    decode_commit_object_for_parent_ref, decode_commit_object_for_ref, decode_commit_parent_ref,
    decode_history_index, decode_history_index_object, encode_commit, encode_commit_object,
    encode_commit_parent_ref, encode_history_index, encode_history_index_object, encode_object,
    verify_and_decode_envelope, verify_commit_author_signature, verify_commit_codec,
    verify_commit_links, verify_history_index_codec, verify_history_index_links,
};

fn cid_for(label: &[u8]) -> Cid {
    Cid::from_draft_sha256(label)
}

fn test_key(seed: u8) -> ObjectKey {
    let mut bytes = [0u8; 32];
    for (idx, b) in bytes.iter_mut().enumerate() {
        *b = seed.wrapping_add(idx as u8);
    }
    ObjectKey::from_array(bytes)
}

fn test_nonce(seed: u8) -> [u8; 16] {
    let mut nonce = [0u8; 16];
    for (idx, b) in nonce.iter_mut().enumerate() {
        *b = seed.wrapping_add(idx as u8);
    }
    nonce
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[usize::from(b >> 4)] as char);
        out.push(HEX[usize::from(b & 0x0F)] as char);
    }
    out
}

fn fixture_sign(public_key: &[u8], transcript: &[u8]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(public_key);
    hasher.update(transcript);
    hasher.finalize().to_vec()
}

fn fixture_verify(public_key: &[u8], transcript: &[u8], signature: &[u8]) -> bool {
    fixture_sign(public_key, transcript).as_slice() == signature
}

#[test]
fn commit_bounds_enforce_adr_0013_structural_minimums() {
    assert_eq!(CommitBounds::DRAFT_DEFAULT.validate(), Ok(()));
    const {
        assert!(CommitBounds::DRAFT_DEFAULT.max_commit_parents >= 2);
        assert!(CommitBounds::DRAFT_DEFAULT.max_history_index_entries >= 1);
    }

    let too_few_parents = CommitBounds {
        max_commit_parents: 1,
        ..CommitBounds::DRAFT_DEFAULT
    };
    assert!(matches!(
        too_few_parents.validate(),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let zero_history = CommitBounds {
        max_history_index_entries: 0,
        ..CommitBounds::DRAFT_DEFAULT
    };
    assert!(matches!(
        zero_history.validate(),
        Err(ObjectError::MalformedEncoding { .. })
    ));
}

#[test]
fn commit_parent_ref_keyed_redacts_debug_and_display_without_leaking_key_bytes() {
    let cid = cid_for(b"parent-commit-c1");
    let key = test_key(0xA1);
    let key_hex = encode_hex(key.as_bytes());
    let key_dec_prefix = format!(
        "{}, {}, {}, {}",
        key.as_bytes()[0],
        key.as_bytes()[1],
        key.as_bytes()[2],
        key.as_bytes()[3]
    );

    let parent_ref = CommitParentRef::keyed(cid.clone(), key.clone());
    let data_key = test_key(0x31);
    let data_key_hex = encode_hex(data_key.as_bytes());
    let commit = Commit::new(
        ObjectRef::keyed(cid_for(b"data-root-r2"), data_key),
        vec![parent_ref.clone()],
        None,
        "Private commit",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("valid commit");

    for rendered in [
        format!("{parent_ref:?}"),
        format!("{parent_ref:#?}"),
        format!("{parent_ref}"),
        format!("{commit:?}"),
        format!("{commit:#?}"),
    ] {
        assert!(
            rendered.contains("[REDACTED]"),
            "missing [REDACTED]: {rendered}"
        );
        assert!(
            !rendered.contains(&key_hex),
            "leaked parent key hex: {rendered}"
        );
        assert!(
            !rendered.contains(&key_dec_prefix),
            "leaked parent key decimal bytes: {rendered}"
        );
        assert!(
            !rendered.contains(&data_key_hex),
            "leaked data_root key hex: {rendered}"
        );
    }

    assert_eq!(parent_ref.cid(), &cid);
    assert!(parent_ref.is_keyed());
    assert!(!parent_ref.is_bare());
    assert_eq!(parent_ref.key(), Some(&key));
    assert_eq!(
        parent_ref.to_object_ref(),
        ObjectRef::keyed(cid.clone(), key)
    );
    assert_eq!(parent_ref.into_cid(), cid);
}

#[test]
fn commit_metadata_edits_preserve_exact_data_root_cid() {
    let data_root_obj = encode_object(
        &[],
        b"schema-agnostic edition payload R1",
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode data root R1");
    let r1_cid = data_root_obj.cid().clone();

    let c1 = Commit::genesis(
        ObjectRef::public(r1_cid.clone()),
        Some(1_766_534_400),
        "Initial edition",
        Some(CommitAuthor::advisory_label("Ada").expect("valid label")),
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("valid C1");
    let c1_obj = encode_commit_object(
        &c1,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode C1");

    // Edit commit metadata (message, timestamp, author, parent) over the exact same R1.
    let c2 = Commit::new(
        ObjectRef::public(r1_cid.clone()),
        vec![CommitParentRef::bare(c1_obj.cid().clone())],
        Some(1_766_620_800),
        "Amended commit summary without touching R1",
        Some(CommitAuthor::advisory_label("Grace").expect("valid label")),
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("valid C2");
    let c2_obj = encode_commit_object(
        &c2,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode C2");

    assert_ne!(c1_obj.cid(), c2_obj.cid());

    let (dec1, parsed1) = decode_commit_object(
        c1_obj.cid(),
        c1_obj.raw_bytes(),
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode C1");
    let (dec2, parsed2) = decode_commit_object(
        c2_obj.cid(),
        c2_obj.raw_bytes(),
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode C2");

    // Data root CID is completely unchanged across commit metadata edits, and
    // visible links contain strictly [R1] (never parent C1).
    assert_eq!(parsed1.data_root().cid(), &r1_cid);
    assert_eq!(parsed2.data_root().cid(), &r1_cid);
    assert_eq!(dec1.links(), core::slice::from_ref(&r1_cid));
    assert_eq!(dec2.links(), core::slice::from_ref(&r1_cid));
    assert_eq!(
        parsed2.parents(),
        &[CommitParentRef::bare(c1_obj.cid().clone())]
    );
}

#[test]
fn commit_visible_links_exclude_parents_and_reject_extra_or_missing_links() {
    let r2 = cid_for(b"data-root-r2");
    let c1 = cid_for(b"parent-c1");
    let commit = Commit::new(
        ObjectRef::public(r2.clone()),
        vec![CommitParentRef::bare(c1.clone())],
        None,
        "Linear commit",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("valid commit");

    let good_env = ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![r2.clone()], Vec::new())
        .expect("valid envelope");
    assert_eq!(verify_commit_links(&good_env, &commit), Ok(()));

    let empty_env =
        ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, Vec::new(), Vec::new()).expect("env");
    assert_eq!(
        verify_commit_links(&empty_env, &commit),
        Err(ObjectError::LinkMismatch {
            missing: vec![r2.clone()],
            extra: Vec::new(),
        })
    );

    let mut links_with_parent = vec![c1.clone(), r2.clone()];
    links_with_parent.sort();
    let bad_env =
        ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, links_with_parent, Vec::new()).expect("env");
    let err = verify_commit_links(&bad_env, &commit).expect_err("parent in links must fail");
    assert_eq!(
        err,
        ObjectError::LinkMismatch {
            missing: Vec::new(),
            extra: vec![c1],
        }
    );
    assert_eq!(err.fault_attribution(), FaultAttribution::PostCid);
}

#[test]
fn unencrypted_commit_hard_rejects_keyed_data_root_and_keyed_parents_on_write_and_read() {
    let r1 = cid_for(b"encrypted-r1");
    let c1 = cid_for(b"encrypted-c1");

    let keyed_root_commit = Commit::genesis(
        ObjectRef::keyed(r1.clone(), test_key(0x10)),
        None,
        "keyed root",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("structurally valid commit");

    let keyed_parent_commit = Commit::new(
        ObjectRef::public(r1.clone()),
        vec![CommitParentRef::keyed(c1, test_key(0x20))],
        None,
        "keyed parent",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("structurally valid commit");

    let plaintext_header = PayloadCodecHeader::new(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::NONE,
        EncryptionCodec::NONE,
    )
    .expect("valid header");
    let encrypted_header = PayloadCodecHeader::new(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::NONE,
        EncryptionCodec::DRAFT_AEAD_V1,
    )
    .expect("valid header");

    for commit in [&keyed_root_commit, &keyed_parent_commit] {
        assert_eq!(
            verify_commit_codec(&plaintext_header, commit),
            Err(ObjectError::KeyInPlaintext)
        );
        assert_eq!(verify_commit_codec(&encrypted_header, commit), Ok(()));

        // Write-side hard rejection.
        let write_err = encode_commit_object(
            commit,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &ObjectBounds::DRAFT_DEFAULT,
            &CommitBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect_err("unencrypted encode must reject keyed refs");
        assert_eq!(write_err, ObjectError::KeyInPlaintext);
        assert_eq!(write_err.fault_attribution(), FaultAttribution::PostCid);

        // Read-side hard rejection even if a malicious writer bypasses encode_commit_object.
        let malicious_raw = encode_object(
            &commit.required_links(),
            &encode_commit(commit),
            CompressionCodec::NONE,
            WriteEncryption::None,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("raw object encode");
        let read_err = decode_commit_object(
            malicious_raw.cid(),
            malicious_raw.raw_bytes(),
            None,
            &ObjectBounds::DRAFT_DEFAULT,
            &CommitBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect_err("unencrypted decode must reject keyed refs");
        assert_eq!(read_err, ObjectError::KeyInPlaintext);
        assert_eq!(read_err.fault_attribution(), FaultAttribution::PostCid);

        // Encrypted write + read succeeds and host envelope shows only [r1] without keys.
        let commit_key = test_key(0x55);
        let enc_obj = encode_commit_object(
            commit,
            CompressionCodec::NONE,
            WriteEncryption::DraftAeadV1 {
                key: &commit_key,
                nonce: test_nonce(0x70),
            },
            &ObjectBounds::DRAFT_DEFAULT,
            &CommitBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("encrypted commit encode");
        let host_env = verify_and_decode_envelope(
            enc_obj.cid(),
            enc_obj.raw_bytes(),
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("blind host verify");
        assert_eq!(host_env.links(), core::slice::from_ref(&r1));

        let (_, decoded) = decode_commit_object_for_ref(
            &ObjectRef::keyed(enc_obj.cid().clone(), commit_key),
            enc_obj.raw_bytes(),
            &ObjectBounds::DRAFT_DEFAULT,
            &CommitBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("encrypted commit decode");
        assert_eq!(&decoded, commit);
    }
}

#[test]
fn keyed_parent_ref_following_unencrypted_commit_rejects_confidentiality_downgrade() {
    let r1 = cid_for(b"public-r1");
    let plain_parent = Commit::genesis(
        ObjectRef::public(r1),
        None,
        "Public parent",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("valid commit");
    let plain_obj = encode_commit_object(
        &plain_parent,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode public parent");

    let downgraded_parent_ref = CommitParentRef::keyed(plain_obj.cid().clone(), test_key(0x99));
    let err = decode_commit_object_for_parent_ref(
        &downgraded_parent_ref,
        plain_obj.raw_bytes(),
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect_err("Keyed parent ref pointing to plaintext commit must fail");
    assert_eq!(err, ObjectError::ReferenceCodecMismatch);
    assert_eq!(err.fault_attribution(), FaultAttribution::PostCid);
}

#[test]
fn commit_preserves_writer_parent_order_and_rejects_duplicate_parents() {
    let a = cid_for(b"parent-alpha");
    let b = cid_for(b"parent-beta");
    let (lo, hi) = if a < b { (a, b) } else { (b, a) };

    // Reverse lexicographic order [hi, lo] must be preserved verbatim.
    let merge = Commit::new(
        ObjectRef::public(cid_for(b"merged-root")),
        vec![
            CommitParentRef::bare(hi.clone()),
            CommitParentRef::bare(lo.clone()),
        ],
        None,
        "Merge side branch into mainline",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("valid multi-parent commit");
    let bytes = encode_commit(&merge);
    let parsed = decode_commit(
        &cid_for(&bytes),
        &bytes,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode merge");
    assert_eq!(
        parsed.parents(),
        &[CommitParentRef::bare(hi.clone()), CommitParentRef::bare(lo)]
    );

    // Duplicate bare parents rejected.
    assert!(matches!(
        Commit::new(
            ObjectRef::public(cid_for(b"r")),
            vec![
                CommitParentRef::bare(hi.clone()),
                CommitParentRef::bare(hi.clone())
            ],
            None,
            "",
            None,
            &CommitBounds::DRAFT_DEFAULT,
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Duplicate CID across Bare and Keyed variants also rejected.
    assert!(matches!(
        Commit::new(
            ObjectRef::public(cid_for(b"r")),
            vec![
                CommitParentRef::bare(hi.clone()),
                CommitParentRef::keyed(hi, test_key(0x42)),
            ],
            None,
            "",
            None,
            &CommitBounds::DRAFT_DEFAULT,
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));
}

#[test]
fn commit_rejects_parent_cid_aliasing_data_root_across_all_variants() {
    let aliased = cid_for(b"aliased-c1");
    let other_parent = cid_for(b"other-parent-c0");
    let root_key = test_key(0x11);
    let parent_key = test_key(0x22);

    // Reject construction across every (ObjectRef, CommitParentRef) variant combination,
    // including when the aliasing parent is not the first parent.
    let cases = [
        (
            ObjectRef::public(aliased.clone()),
            vec![CommitParentRef::bare(aliased.clone())],
        ),
        (
            ObjectRef::public(aliased.clone()),
            vec![CommitParentRef::keyed(aliased.clone(), parent_key.clone())],
        ),
        (
            ObjectRef::keyed(aliased.clone(), root_key.clone()),
            vec![CommitParentRef::bare(aliased.clone())],
        ),
        (
            ObjectRef::keyed(aliased.clone(), root_key.clone()),
            vec![CommitParentRef::keyed(aliased.clone(), parent_key.clone())],
        ),
        (
            ObjectRef::keyed(aliased.clone(), root_key.clone()),
            vec![CommitParentRef::keyed(aliased.clone(), root_key.clone())],
        ),
        (
            ObjectRef::public(aliased.clone()),
            vec![
                CommitParentRef::bare(other_parent),
                CommitParentRef::bare(aliased.clone()),
            ],
        ),
    ];

    for (data_root, parents) in cases {
        let err = Commit::new(
            data_root,
            parents,
            None,
            "alias",
            None,
            &CommitBounds::DRAFT_DEFAULT,
        )
        .expect_err("parent aliasing data_root must be rejected");
        assert!(matches!(err, ObjectError::MalformedEncoding { .. }));
        assert_eq!(err.fault_attribution(), FaultAttribution::PostCid);
    }

    // Craft raw unencrypted commit payload & object (links = [aliased], data_root = Public(aliased),
    // parents = [Bare(aliased)]) bypassing Commit::new to verify decode_commit and decode_commit_object.
    let mut plain_payload = Vec::new();
    COMMIT_V1.encode_prefix(&mut plain_payload).unwrap();
    crate::encode_object_ref_into(&ObjectRef::public(aliased.clone()), &mut plain_payload);
    plain_payload.push(1); // parent_count = 1
    crate::encode_commit_parent_ref_into(
        &CommitParentRef::bare(aliased.clone()),
        &mut plain_payload,
    );
    plain_payload.push(0); // committed_at = None
    plain_payload.push(0); // empty message
    plain_payload.push(0); // author = None

    let payload_err = decode_commit(
        &cid_for(&plain_payload),
        &plain_payload,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect_err("decode_commit must reject parent aliasing data_root");
    assert!(matches!(payload_err, ObjectError::MalformedEncoding { .. }));
    assert_eq!(payload_err.fault_attribution(), FaultAttribution::PostCid);

    let plain_obj = encode_object(
        core::slice::from_ref(&aliased),
        &plain_payload,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("raw object encode");
    let obj_err = decode_commit_object(
        plain_obj.cid(),
        plain_obj.raw_bytes(),
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect_err("decode_commit_object must reject unencrypted parent aliasing data_root");
    assert!(matches!(obj_err, ObjectError::MalformedEncoding { .. }));
    assert_eq!(obj_err.fault_attribution(), FaultAttribution::PostCid);

    // Craft encrypted commit payload & object (links = [aliased], data_root = Keyed(aliased, root_key),
    // parents = [Keyed(aliased, parent_key)]) to verify Step 6 rejection after AEAD decryption.
    let mut keyed_payload = Vec::new();
    COMMIT_V1.encode_prefix(&mut keyed_payload).unwrap();
    crate::encode_object_ref_into(
        &ObjectRef::keyed(aliased.clone(), root_key),
        &mut keyed_payload,
    );
    keyed_payload.push(1); // parent_count = 1
    crate::encode_commit_parent_ref_into(
        &CommitParentRef::keyed(aliased.clone(), parent_key),
        &mut keyed_payload,
    );
    keyed_payload.push(0); // committed_at = None
    keyed_payload.push(0); // empty message
    keyed_payload.push(0); // author = None

    let keyed_payload_err = decode_commit(
        &cid_for(&keyed_payload),
        &keyed_payload,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect_err("decode_commit must reject keyed parent aliasing keyed data_root");
    assert!(matches!(
        keyed_payload_err,
        ObjectError::MalformedEncoding { .. }
    ));
    assert_eq!(
        keyed_payload_err.fault_attribution(),
        FaultAttribution::PostCid
    );

    let commit_key = test_key(0x66);
    let enc_obj = encode_object(
        core::slice::from_ref(&aliased),
        &keyed_payload,
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 {
            key: &commit_key,
            nonce: test_nonce(0x88),
        },
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("raw encrypted object encode");
    let enc_obj_err = decode_commit_object_for_ref(
        &ObjectRef::keyed(enc_obj.cid().clone(), commit_key),
        enc_obj.raw_bytes(),
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect_err("decode_commit_object_for_ref must reject encrypted parent aliasing data_root");
    assert!(matches!(enc_obj_err, ObjectError::MalformedEncoding { .. }));
    assert_eq!(enc_obj_err.fault_attribution(), FaultAttribution::PostCid);
}

#[test]
fn commit_author_signing_transcript_binds_every_payload_field() {
    let pk = vec![0xAA; 32];
    let r1 = cid_for(b"root-1");
    let p1 = cid_for(b"parent-1");
    let p2 = cid_for(b"parent-2");

    let base = Commit::new(
        ObjectRef::keyed(r1.clone(), test_key(0x01)),
        vec![
            CommitParentRef::bare(p1.clone()),
            CommitParentRef::keyed(p2.clone(), test_key(0x02)),
        ],
        Some(1_766_534_400),
        "Signed merge commit",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("valid base commit")
    .sign_author(
        pk.clone(),
        |transcript| fixture_sign(&pk, transcript),
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("sign commit");

    let transcript = base
        .signed_author_transcript()
        .expect("signed commit has transcript");
    let signed = transcript
        .strip_prefix(NAMESPACED_COMMIT_AUTHOR_SIGNING_DOMAIN)
        .unwrap();
    assert_eq!(Schema::decode_prefix(signed).unwrap().0, COMMIT_V1);
    assert_eq!(
        verify_commit_author_signature(&base, fixture_verify),
        Ok(AuthorVerificationStatus::SignedVerified)
    );

    // Every single field modification produces a distinct transcript and fails the original signature.
    let original_sig = match base.author() {
        Some(CommitAuthor::Signed { signature, .. }) => signature.clone(),
        _ => unreachable!(),
    };
    let variants = [
        // Different data_root key
        Commit::new(
            ObjectRef::keyed(r1.clone(), test_key(0x09)),
            base.parents().to_vec(),
            base.committed_at(),
            base.message(),
            base.author().cloned(),
            &CommitBounds::DRAFT_DEFAULT,
        )
        .expect("v1"),
        // Different data_root variant (Public vs Keyed)
        Commit::new(
            ObjectRef::public(r1),
            base.parents().to_vec(),
            base.committed_at(),
            base.message(),
            base.author().cloned(),
            &CommitBounds::DRAFT_DEFAULT,
        )
        .expect("v2"),
        // Swapped parent order
        Commit::new(
            base.data_root().clone(),
            vec![base.parents()[1].clone(), base.parents()[0].clone()],
            base.committed_at(),
            base.message(),
            base.author().cloned(),
            &CommitBounds::DRAFT_DEFAULT,
        )
        .expect("v3"),
        // Different parent key
        Commit::new(
            base.data_root().clone(),
            vec![
                CommitParentRef::bare(p1),
                CommitParentRef::keyed(p2, test_key(0x77)),
            ],
            base.committed_at(),
            base.message(),
            base.author().cloned(),
            &CommitBounds::DRAFT_DEFAULT,
        )
        .expect("v4"),
        // Different committed_at
        Commit::new(
            base.data_root().clone(),
            base.parents().to_vec(),
            None,
            base.message(),
            base.author().cloned(),
            &CommitBounds::DRAFT_DEFAULT,
        )
        .expect("v5"),
        // Different message
        Commit::new(
            base.data_root().clone(),
            base.parents().to_vec(),
            base.committed_at(),
            "Signed merge commit!",
            base.author().cloned(),
            &CommitBounds::DRAFT_DEFAULT,
        )
        .expect("v6"),
        // Different public key
        Commit::new(
            base.data_root().clone(),
            base.parents().to_vec(),
            base.committed_at(),
            base.message(),
            Some(CommitAuthor::signed(vec![0xBB; 32], original_sig).expect("author")),
            &CommitBounds::DRAFT_DEFAULT,
        )
        .expect("v7"),
    ];

    for (idx, mutated) in variants.iter().enumerate() {
        assert_ne!(
            mutated.signed_author_transcript().as_deref(),
            Some(transcript.as_slice()),
            "variant {idx} must produce a distinct transcript"
        );
        let err = mutated
            .verify_author_signature(fixture_verify)
            .expect_err("mutated commit must fail signature verification");
        assert_eq!(err, ObjectError::InvalidSignature);
        assert_eq!(err.fault_attribution(), FaultAttribution::PostCid);
    }

    // Empty public key rejected for transcript generation.
    assert!(matches!(
        commit_author_signing_transcript(&base, &[]),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Anonymous and AdvisoryLabel never call verifier callback.
    let anon = Commit::genesis(
        ObjectRef::public(cid_for(b"r")),
        None,
        "",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("anon");
    assert_eq!(
        anon.verify_author_signature(|_, _, _| panic!("must not call verifier for anonymous")),
        Ok(AuthorVerificationStatus::Anonymous)
    );
    let advisory = Commit::genesis(
        ObjectRef::public(cid_for(b"r")),
        None,
        "",
        Some(CommitAuthor::advisory_label("Volunteer").expect("label")),
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("advisory");
    assert_eq!(
        advisory.verify_author_signature(|_, _, _| panic!("must not call verifier for advisory")),
        Ok(AuthorVerificationStatus::AdvisoryLabel)
    );
}

#[test]
fn history_index_rolling_window_and_paged_invariants_and_durable_rejection() {
    let e1 = cid_for(b"edition-1");
    let e2 = cid_for(b"edition-2");
    let h0 = cid_for(b"history-page-0");

    // Preserve writer order [e2, e1] while visible links are canonically sorted.
    let rolling =
        HistoryIndex::rolling_window(vec![e2.clone(), e1.clone()], &CommitBounds::DRAFT_DEFAULT)
            .expect("rolling window");
    let rolling_obj = encode_history_index_object(
        &rolling,
        CompressionCodec::NONE,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode rolling");
    let (dec_roll, parsed_roll) = decode_history_index_object(
        rolling_obj.cid(),
        rolling_obj.raw_bytes(),
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode rolling");
    assert_eq!(parsed_roll.entries(), &[e2.clone(), e1.clone()]);
    assert_eq!(parsed_roll.prev_index(), None);
    assert_eq!(dec_roll.links(), parsed_roll.required_links().as_slice());
    assert_eq!(
        verify_history_index_links(dec_roll.envelope(), &parsed_roll),
        Ok(())
    );
    assert_eq!(verify_history_index_codec(&dec_roll.codec_header()), Ok(()));

    // Paged archival chain includes prev_index in sorted visible links.
    let paged = HistoryIndex::paged(
        vec![e2.clone(), e1.clone()],
        h0.clone(),
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("paged");
    let paged_bytes = encode_history_index(&paged);
    assert_eq!(
        Schema::decode_prefix(&paged_bytes).unwrap().0,
        HISTORY_INDEX_V1
    );

    let paged_obj = encode_history_index_object(
        &paged,
        CompressionCodec::NONE,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode paged");
    let (dec_paged, parsed_paged) = decode_history_index_object(
        paged_obj.cid(),
        paged_obj.raw_bytes(),
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode paged");
    assert_eq!(parsed_paged.prev_index(), Some(&h0));
    assert_eq!(dec_paged.links().len(), 3);
    assert_eq!(dec_paged.links(), parsed_paged.required_links().as_slice());

    // DurableOnly rejects both standalone payload and full object.
    assert!(matches!(
        decode_history_index(
            paged_obj.cid(),
            &paged_bytes,
            &ObjectBounds::DRAFT_DEFAULT,
            &CommitBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly,
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert_eq!(
        decode_history_index_object(
            paged_obj.cid(),
            paged_obj.raw_bytes(),
            &ObjectBounds::DRAFT_DEFAULT,
            &CommitBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly,
        ),
        Err(ObjectError::UnsupportedCidVersion {
            version: CidVersion::DRAFT_V1,
        })
    );

    // Outer-encrypted HistoryIndex rejected immediately with MalformedEncoding (not MissingPermission).
    let enc_key = test_key(0x33);
    let enc_hist_obj = encode_object(
        &paged.required_links(),
        &paged_bytes,
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 {
            key: &enc_key,
            nonce: test_nonce(0x44),
        },
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("raw encrypted object");
    let err = decode_history_index_object(
        enc_hist_obj.cid(),
        enc_hist_obj.raw_bytes(),
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect_err("encrypted HistoryIndex must fail");
    assert!(matches!(err, ObjectError::MalformedEncoding { .. }));
    assert_eq!(err.fault_attribution(), FaultAttribution::PostCid);

    // Standalone CommitParentRef round-trip.
    let bare = CommitParentRef::bare(e1);
    assert_eq!(
        decode_commit_parent_ref(&encode_commit_parent_ref(&bare)),
        Ok(bare)
    );
}

#[test]
fn commit_and_history_index_enforce_every_normative_bound_kind() {
    let bounds = CommitBounds {
        max_commit_parents: 2,
        max_commit_message_bytes: 8,
        max_author_label_bytes: 6,
        max_author_public_key_bytes: 4,
        max_author_signature_bytes: 5,
        max_history_index_entries: 2,
    };

    // Too many parents -> BoundKind::CommitParents
    assert_eq!(
        Commit::new(
            ObjectRef::public(cid_for(b"r")),
            vec![
                CommitParentRef::bare(cid_for(b"p1")),
                CommitParentRef::bare(cid_for(b"p2")),
                CommitParentRef::bare(cid_for(b"p3")),
            ],
            None,
            "",
            None,
            &bounds,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::CommitParents,
            actual: 3,
            limit: 2,
        })
    );

    // Message too long -> BoundKind::CommitMessageBytes
    assert_eq!(
        Commit::genesis(
            ObjectRef::public(cid_for(b"r")),
            None,
            "123456789",
            None,
            &bounds,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::CommitMessageBytes,
            actual: 9,
            limit: 8,
        })
    );

    // Advisory label too long -> BoundKind::CommitAuthorLabelBytes
    assert_eq!(
        Commit::genesis(
            ObjectRef::public(cid_for(b"r")),
            None,
            "",
            Some(CommitAuthor::advisory_label("1234567").expect("non-empty")),
            &bounds,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::CommitAuthorLabelBytes,
            actual: 7,
            limit: 6,
        })
    );

    // Signed public key too long -> BoundKind::CommitAuthorPublicKeyBytes
    assert_eq!(
        Commit::genesis(
            ObjectRef::public(cid_for(b"r")),
            None,
            "",
            Some(CommitAuthor::signed(vec![1; 5], vec![2; 5]).expect("non-empty")),
            &bounds,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::CommitAuthorPublicKeyBytes,
            actual: 5,
            limit: 4,
        })
    );

    // Signed signature too long -> BoundKind::CommitAuthorSignatureBytes
    assert_eq!(
        Commit::genesis(
            ObjectRef::public(cid_for(b"r")),
            None,
            "",
            Some(CommitAuthor::signed(vec![1; 4], vec![2; 6]).expect("non-empty")),
            &bounds,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::CommitAuthorSignatureBytes,
            actual: 6,
            limit: 5,
        })
    );

    // HistoryIndex too many entries -> BoundKind::HistoryIndexEntries
    assert_eq!(
        HistoryIndex::rolling_window(
            vec![cid_for(b"e1"), cid_for(b"e2"), cid_for(b"e3")],
            &bounds,
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::HistoryIndexEntries,
            actual: 3,
            limit: 2,
        })
    );

    // HistoryIndex empty entries, duplicate entries, and prev_index in entries rejected.
    assert!(matches!(
        HistoryIndex::rolling_window(Vec::new(), &bounds),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    let dup = cid_for(b"dup");
    assert!(matches!(
        HistoryIndex::rolling_window(vec![dup.clone(), dup.clone()], &bounds),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        HistoryIndex::paged(vec![dup.clone()], dup, &bounds),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Decompressed payload bound checked before parsing standalone payloads.
    let valid_commit = Commit::genesis(ObjectRef::public(cid_for(b"r")), None, "ok", None, &bounds)
        .expect("valid commit");
    let raw_commit = encode_commit(&valid_commit);
    let tight_obj = ObjectBounds {
        max_decompressed_bytes: raw_commit.len() - 1,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        decode_commit(
            &cid_for(&raw_commit),
            &raw_commit,
            &tight_obj,
            &bounds,
            FormatPolicy::AllowDraft
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: raw_commit.len(),
            limit: raw_commit.len() - 1,
        })
    );

    // HistoryIndex prev_index pushing total visible links over ObjectBounds.max_links -> LinkCount.
    let idx = HistoryIndex::paged(
        vec![cid_for(b"a"), cid_for(b"b")],
        cid_for(b"prev"),
        &bounds,
    )
    .expect("valid idx");
    let raw_idx = encode_history_index(&idx);
    let link_capped = ObjectBounds {
        max_links: 2,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        decode_history_index(
            &cid_for(&raw_idx),
            &raw_idx,
            &link_capped,
            &bounds,
            FormatPolicy::AllowDraft
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: 3,
            limit: 2,
        })
    );
}
