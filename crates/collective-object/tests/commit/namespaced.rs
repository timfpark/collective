//! ADR 0016 commit, archive and access envelope conformance fixtures.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use collective_object::{
    ACCESS_ENVELOPE_V1, AccessEnvelope, AccessSlot, AuthorVerificationStatus, BoundKind, COMMIT_V1,
    Cid, CidVersion, Commit, CommitAuthor, CommitBounds, CommitParentRef, CompressionCodec,
    FaultAttribution, FormatPolicy, HISTORY_INDEX_V1, HeadTarget, HistoryIndex, ObjectBounds,
    ObjectError, ObjectKey, ObjectRef, Schema, SerializationCodec, WriteEncryption,
    decode_access_envelope_object, decode_commit_object, decode_head_target_object,
    decode_history_index_object, decode_object, encode_access_envelope,
    encode_access_envelope_object, encode_commit, encode_commit_object, encode_envelope,
    encode_history_index, encode_history_index_object, verify_and_decode_envelope,
    verify_commit_author_signature,
};
use sha2::{Digest, Sha256};

use super::{Json, JsonParser, assert_expected_error, decode_hex, encode_hex};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const DURABLE: FormatPolicy = FormatPolicy::DurableOnly;
const OBJECTS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;
const HISTORY: CommitBounds = CommitBounds::DRAFT_DEFAULT;
const REJECT_DRAFT: ObjectError = ObjectError::UnsupportedCidVersion {
    version: CidVersion::DRAFT_V1,
};

fn fixture_sha256_verify(public_key: &[u8], transcript: &[u8], signature: &[u8]) -> bool {
    let mut hasher = Sha256::new();
    hasher.update(public_key);
    hasher.update(transcript);
    hasher.finalize().as_slice() == signature
}

fn parse_object_ref(obj: &Json) -> ObjectRef {
    let cid = Cid::from_text(obj.field("cid").as_str()).expect("valid cid");
    match obj.field("variant").as_str() {
        "public" => ObjectRef::public(cid),
        "keyed" => {
            let key = ObjectKey::from_slice(&decode_hex(obj.field("key_hex").as_str()))
                .expect("valid key");
            ObjectRef::keyed(cid, key)
        }
        other => panic!("unknown ObjectRef variant `{other}`"),
    }
}

fn parse_parent_ref(obj: &Json) -> CommitParentRef {
    let cid = Cid::from_text(obj.field("cid").as_str()).expect("valid cid");
    match obj.field("variant").as_str() {
        "bare" => CommitParentRef::bare(cid),
        "keyed" => {
            let key = ObjectKey::from_slice(&decode_hex(obj.field("key_hex").as_str()))
                .expect("valid key");
            CommitParentRef::keyed(cid, key)
        }
        other => panic!("unknown CommitParentRef variant `{other}`"),
    }
}

fn build_expected_commit(entry: &Json) -> Commit {
    let data_root = parse_object_ref(entry.field("data_root"));
    let parents: Vec<CommitParentRef> = entry
        .field("parents")
        .as_array()
        .iter()
        .map(parse_parent_ref)
        .collect();
    let committed_at = entry
        .opt_field("committed_at")
        .map(|v| v.as_str().parse::<u64>().expect("valid u64 committed_at"));
    let message = entry.field("message").as_str().to_string();
    let author = entry
        .opt_field("author")
        .map(|a| match a.field("variant").as_str() {
            "advisory_label" => {
                CommitAuthor::advisory_label(a.field("label").as_str()).expect("valid label")
            }
            "signed" => CommitAuthor::signed(
                decode_hex(a.field("public_key_hex").as_str()),
                decode_hex(a.field("signature_hex").as_str()),
            )
            .expect("valid signed author"),
            other => panic!("unknown CommitAuthor variant `{other}`"),
        });
    Commit::new(
        data_root,
        parents,
        committed_at,
        message,
        author,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("valid Commit fixture")
}

fn build_expected_history_index(entry: &Json) -> HistoryIndex {
    let entries: Vec<Cid> = entry
        .field("entries")
        .as_array()
        .iter()
        .map(|c| Cid::from_text(c.as_str()).expect("valid entry cid"))
        .collect();
    let prev_index = entry
        .opt_field("prev_index")
        .map(|c| Cid::from_text(c.as_str()).expect("valid prev_index cid"));
    HistoryIndex::new(entries, prev_index, &CommitBounds::DRAFT_DEFAULT)
        .expect("valid HistoryIndex fixture")
}

fn verify_author_on_commit(id: &str, commit: &Commit, entry: &Json) {
    match entry.opt_field("author") {
        None => {
            assert_eq!(
                commit.signed_author_transcript(),
                None,
                "`{id}` anonymous commit has no signed transcript"
            );
            assert_eq!(
                verify_commit_author_signature(commit, |_, _, _| {
                    panic!("verifier must not be called for anonymous commit `{id}`")
                }),
                Ok(AuthorVerificationStatus::Anonymous),
                "`{id}`"
            );
        }
        Some(a) => match a.field("variant").as_str() {
            "advisory_label" => {
                assert_eq!(
                    commit.signed_author_transcript(),
                    None,
                    "`{id}` advisory commit has no signed transcript"
                );
                assert_eq!(
                    verify_commit_author_signature(commit, |_, _, _| {
                        panic!("verifier must not be called for advisory commit `{id}`")
                    }),
                    Ok(AuthorVerificationStatus::AdvisoryLabel),
                    "`{id}`"
                );
            }
            "signed" => {
                let expected_transcript = decode_hex(a.field("expected_transcript_hex").as_str());
                let actual_transcript = commit
                    .signed_author_transcript()
                    .expect("signed commit must produce transcript");
                assert_eq!(
                    encode_hex(&actual_transcript),
                    encode_hex(&expected_transcript),
                    "vector `{id}` canonical signing transcript drifted from spec"
                );

                match a.opt_field("fixture_sig_convention").map(Json::as_str) {
                    Some("sha256_pk_transcript") => {
                        assert_eq!(
                            verify_commit_author_signature(commit, fixture_sha256_verify),
                            Ok(AuthorVerificationStatus::SignedVerified),
                            "`{id}` fixture signature verify"
                        );
                    }
                    None => {
                        // Boundary vector with opaque non-SHA256-length signature: verify callback receives exact bytes.
                        let exp_pk = decode_hex(a.field("public_key_hex").as_str());
                        let exp_sig = decode_hex(a.field("signature_hex").as_str());
                        assert_eq!(
                            verify_commit_author_signature(commit, |pk, tr, sig| {
                                pk == exp_pk.as_slice()
                                    && tr == expected_transcript.as_slice()
                                    && sig == exp_sig.as_slice()
                            }),
                            Ok(AuthorVerificationStatus::SignedVerified),
                            "`{id}` callback receives exact (pk, transcript, sig)"
                        );
                    }
                    Some(other) => panic!("unknown fixture_sig_convention `{other}` in `{id}`"),
                }

                // Rejecting verifier callback always maps to InvalidSignature (PostCid).
                let err = verify_commit_author_signature(commit, |_, _, _| false)
                    .expect_err("rejecting callback must fail");
                assert_eq!(err, ObjectError::InvalidSignature, "`{id}`");
                assert_eq!(err.fault_attribution(), FaultAttribution::PostCid, "`{id}`");
            }
            other => panic!("unknown CommitAuthor variant `{other}`"),
        },
    }
}

fn build_expected_access_envelope(entry: &Json) -> AccessEnvelope {
    let target_cid = Cid::from_text(entry.field("target_cid").as_str()).expect("valid target_cid");
    let slots: Vec<AccessSlot> = entry
        .field("slots_hex")
        .as_array()
        .iter()
        .map(|s| AccessSlot::new(decode_hex(s.as_str())).expect("valid slot"))
        .collect();
    let subgroup_links: Vec<Cid> = entry
        .field("subgroup_links")
        .as_array()
        .iter()
        .map(|c| Cid::from_text(c.as_str()).expect("valid subgroup cid"))
        .collect();
    let roster = entry
        .opt_field("roster_hex")
        .map(|r| decode_hex(r.as_str()));
    AccessEnvelope::new(target_cid, slots, subgroup_links, roster).expect("valid AccessEnvelope")
}

fn check_vectors(
    schema: Schema<'static>,
    check: impl Fn(&Json, &Cid, &[u8], Option<&ObjectKey>) -> Result<(), ObjectError>,
) {
    let suite = format!("draft-namespaced-{}-v0", schema.entity_type);
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/vectors")
        .join(&suite);
    let manifest = JsonParser::parse(&fs::read_to_string(dir.join("manifest.json")).unwrap());
    assert_eq!(manifest.field("format").as_str(), suite);
    assert_eq!(manifest.field("status").as_str(), "unstable-draft");
    assert_eq!(
        manifest.field("namespace_uuid").as_str(),
        encode_hex(&schema.namespace_uuid)
    );
    assert_eq!(manifest.field("entity_type").as_str(), schema.entity_type);
    assert_eq!(
        manifest.field("schema_version").as_u64(),
        schema.schema_version
    );

    for group in ["valid", "boundary", "malformed"] {
        let rows = manifest.field(group).as_array();
        assert!(!rows.is_empty());
        let mut files: BTreeSet<_> = fs::read_dir(dir.join(group))
            .unwrap()
            .map(|file| file.unwrap().path())
            .collect();
        for row in rows {
            let id = row.field("id").as_str();
            let path = dir.join(row.field("file").as_str());
            assert!(files.remove(&path), "missing or duplicate fixture {id}");
            let raw = fs::read(path).unwrap();
            assert_eq!(encode_hex(&raw), row.field("raw_hex").as_str(), "{id}");
            let cid = Cid::from_text(row.field("cid").as_str()).unwrap();
            assert_eq!(Cid::from_draft_sha256(&raw), cid, "{id}");
            let key = row
                .opt_field("key_hex")
                .map(|k| ObjectKey::from_slice(&decode_hex(k.as_str())).unwrap());
            let layout = SerializationCodec::from_u8(row.field("serialization").as_u8());
            let result = check(row, &cid, &raw, key.as_ref());
            let decoded = decode_object(&cid, &raw, key.as_ref(), &OBJECTS, DRAFT);
            if layout == SerializationCodec::from_u8(0x81) {
                assert_eq!(group, "malformed");
                let err = result.expect_err(id);
                assert_expected_error(id, &err, row.field("expected_error"));
                assert_eq!(decoded.unwrap_err(), err);
                continue;
            }
            let decoded = decoded.expect(id);
            assert_eq!(decoded.codec_header().serialization(), layout);
            assert_eq!(
                encode_hex(decoded.entity_bytes()),
                row.field("entity_hex").as_str(),
                "{id}"
            );
            let links: Vec<_> = row
                .field("links")
                .as_array()
                .iter()
                .map(|v| v.as_str())
                .collect();
            assert_eq!(
                decoded.links().iter().map(Cid::to_text).collect::<Vec<_>>(),
                links,
                "{id}"
            );

            if group != "malformed" {
                result.expect(id);
                assert_eq!(layout, SerializationCodec::DRAFT_NAMESPACED_V1);
                continue;
            }
            let error = result.expect_err(id);
            let expected = row.field("expected_error");
            if expected.field("variant").as_str() == "UnsupportedSchema" {
                assert_eq!(error.fault_attribution(), FaultAttribution::PostCid);
                assert_eq!(expected.field("fault_attribution").as_str(), "PostCid");
                let ObjectError::UnsupportedSchema(actual) = error else {
                    panic!("{id}: expected unsupported schema, got {error}");
                };
                assert_eq!(actual.cid, cid);
                assert_eq!(
                    encode_hex(&actual.namespace_uuid),
                    expected.field("namespace_uuid").as_str()
                );
                assert_eq!(
                    actual.entity_type.as_ref(),
                    expected.field("entity_type").as_str()
                );
                assert_eq!(
                    actual.schema_version,
                    expected.field("schema_version").as_u64()
                );
            } else {
                assert_expected_error(id, &error, expected);
            }
        }
        assert!(files.is_empty(), "unlisted fixtures: {files:?}");
    }
}

#[test]
fn commit_bytes_cids_transcripts_and_errors() {
    check_vectors(COMMIT_V1, |row, cid, raw, key| {
        let (decoded, commit) = decode_commit_object(cid, raw, key, &OBJECTS, &HISTORY, DRAFT)?;
        if row.opt_field("expected_error").is_some() {
            commit.verify_author_signature(fixture_sha256_verify)?;
            return Ok(());
        }
        let id = row.field("id").as_str();
        let expected = build_expected_commit(row);
        assert_eq!(commit, expected, "{id}");
        assert_eq!(decoded.links(), commit.required_links());
        assert_eq!(decoded.entity_bytes(), encode_commit(&commit));
        verify_author_on_commit(id, &commit, row);
        if let Some(CommitAuthor::Signed { public_key, .. }) = commit.author()
            && row
                .field("author")
                .opt_field("fixture_sig_convention")
                .is_some()
        {
            let (root, parents, time, message, _) = expected.into_parts();
            let unsigned = Commit::new(root, parents, time, message, None, &HISTORY)?;
            let signed = unsigned.sign_author(
                public_key.clone(),
                |transcript| {
                    Sha256::new()
                        .chain_update(public_key)
                        .chain_update(transcript)
                        .finalize()
                        .to_vec()
                },
                &HISTORY,
            )?;
            assert_eq!(signed, commit, "{id}: fixed signature");
        }

        let encryption = match key {
            Some(key) => WriteEncryption::DraftAeadV1 {
                key,
                nonce: decode_hex(row.field("nonce_hex").as_str())
                    .try_into()
                    .unwrap(),
            },
            None => WriteEncryption::None,
        };
        let write = |mode, policy| {
            encode_commit_object(
                &commit,
                CompressionCodec::NONE,
                mode,
                &OBJECTS,
                &HISTORY,
                policy,
            )
        };
        let encoded = write(encryption, DRAFT)?;
        assert_eq!(encoded.raw_bytes(), raw, "{id}");
        assert_eq!(encoded.cid(), cid);
        assert_eq!(write(encryption, DURABLE), Err(REJECT_DRAFT));
        assert_eq!(
            decode_commit_object(cid, raw, key, &OBJECTS, &HISTORY, DURABLE),
            Err(REJECT_DRAFT)
        );
        let wrong = ObjectKey::from_array([0xff; 32]);
        let read = |key| decode_commit_object(cid, raw, key, &OBJECTS, &HISTORY, DRAFT);
        if commit.has_keyed_refs() {
            assert_eq!(
                write(WriteEncryption::None, DRAFT),
                Err(ObjectError::KeyInPlaintext)
            );
            assert_eq!(read(None), Err(ObjectError::MissingPermission));
            assert_eq!(read(Some(&wrong)), Err(ObjectError::DecryptionFailed));
        } else {
            assert_eq!(read(Some(&wrong)), Err(ObjectError::ReferenceCodecMismatch));
        }
        Ok(())
    });
}

#[test]
fn history_index_bytes_cids_and_errors() {
    check_vectors(HISTORY_INDEX_V1, |row, cid, raw, _| {
        let (decoded, page) = decode_history_index_object(cid, raw, &OBJECTS, &HISTORY, DRAFT)?;
        if row.opt_field("expected_error").is_some() {
            return Ok(());
        }
        assert_eq!(page, build_expected_history_index(row));
        assert_eq!(decoded.links(), page.required_links());
        assert_eq!(decoded.entity_bytes(), encode_history_index(&page));
        let write = |policy| {
            encode_history_index_object(&page, CompressionCodec::NONE, &OBJECTS, &HISTORY, policy)
        };
        let encoded = write(DRAFT)?;
        assert_eq!(encoded.raw_bytes(), raw);
        assert_eq!(encoded.cid(), cid);
        assert_eq!(write(DURABLE), Err(REJECT_DRAFT));
        assert_eq!(
            decode_history_index_object(cid, raw, &OBJECTS, &HISTORY, DURABLE),
            Err(REJECT_DRAFT)
        );
        Ok(())
    });
}

#[test]
fn access_envelope_bytes_cids_depth_and_errors() {
    check_vectors(ACCESS_ENVELOPE_V1, |row, cid, raw, _| {
        let depth = row.field("depth").as_usize();
        let read = |bounds: &ObjectBounds, policy| {
            decode_access_envelope_object(cid, raw, depth, bounds, policy)
        };
        let (decoded, envelope) = read(&OBJECTS, DRAFT)?;
        if row.opt_field("expected_error").is_some() {
            return Ok(());
        }
        let expected = build_expected_access_envelope(row);
        assert_eq!(envelope, expected);
        assert_eq!(decoded.links(), expected.required_links());
        assert_eq!(decoded.entity_bytes(), encode_access_envelope(&expected));
        let compression = CompressionCodec::from_u8(row.field("compression").as_u8());
        let write = |bounds: &ObjectBounds, policy| {
            encode_access_envelope_object(&expected, compression, bounds, policy)
        };
        let stored = write(&OBJECTS, DRAFT)?;
        assert_eq!(stored.raw_bytes(), raw);
        assert_eq!(stored.cid(), cid);
        assert_eq!(read(&OBJECTS, DURABLE), Err(REJECT_DRAFT));
        assert_eq!(write(&OBJECTS, DURABLE), Err(REJECT_DRAFT));
        let len = decoded.entity_bytes().len();
        let tight = ObjectBounds {
            max_decompressed_bytes: len - 1,
            ..OBJECTS
        };
        let error = ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: len,
            limit: len - 1,
        };
        assert_eq!(read(&tight, DRAFT).unwrap_err(), error);
        assert_eq!(write(&tight, DRAFT).unwrap_err(), error);
        Ok(())
    });
}

#[test]
fn head_targets_require_an_exact_schema_and_all_commit_checks() {
    let read = |raw: &[u8]| {
        decode_head_target_object(&Cid::from_draft_sha256(raw), raw, &OBJECTS, &HISTORY, DRAFT)
    };
    let public =
        include_bytes!("../../../../spec/vectors/draft-namespaced-commit-v0/valid/genesis.bin");
    assert!(matches!(read(public), Ok(HeadTarget::Commit(_))));
    let envelope = include_bytes!(
        "../../../../spec/vectors/draft-namespaced-access-envelope-v0/valid/edition-with-subgroup.bin"
    );
    assert!(matches!(read(envelope), Ok(HeadTarget::AccessEnvelope(_))));
    let page = include_bytes!(
        "../../../../spec/vectors/draft-namespaced-history-index-v0/valid/rolling.bin"
    );
    assert!(matches!(
        read(page),
        Err(ObjectError::UnsupportedSchema(schema)) if schema.entity_type.as_ref() == "history-index"
    ));
    let invalid: &[&[u8]] = &[
        include_bytes!(
            "../../../../spec/vectors/draft-namespaced-commit-v0/malformed/keyed-root-in-plaintext.bin"
        ),
        include_bytes!(
            "../../../../spec/vectors/draft-namespaced-commit-v0/malformed/parent-instead-of-root.bin"
        ),
        include_bytes!(
            "../../../../spec/vectors/draft-namespaced-commit-v0/malformed/too-many-parents.bin"
        ),
        include_bytes!(
            "../../../../spec/vectors/draft-namespaced-commit-v0/valid/encrypted-keyed.bin"
        ),
    ];
    for &raw in invalid {
        let cid = Cid::from_draft_sha256(raw);
        let expected =
            decode_commit_object(&cid, raw, None, &OBJECTS, &HISTORY, DRAFT).unwrap_err();
        assert!(matches!(read(raw), Err(error) if error == expected));
    }
}

#[test]
fn blind_relay_preserves_unknown_schemas_and_corruption_precedes_parsing() {
    let commit = include_bytes!(
        "../../../../spec/vectors/draft-namespaced-commit-v0/malformed/foreign-namespace.bin"
    );
    let page = include_bytes!(
        "../../../../spec/vectors/draft-namespaced-history-index-v0/malformed/unknown-version.bin"
    );
    let access = include_bytes!(
        "../../../../spec/vectors/draft-namespaced-access-envelope-v0/malformed/tag-shaped-uuid.bin"
    );
    for raw in [commit.as_slice(), page.as_slice(), access.as_slice()] {
        let cid = Cid::from_draft_sha256(raw);
        let envelope = verify_and_decode_envelope(&cid, raw, &OBJECTS, DRAFT).unwrap();
        assert_eq!(encode_envelope(&envelope), raw);
        let mut damaged = raw.to_vec();
        damaged[0] = 0;
        let actual = Cid::from_draft_sha256(&damaged);
        let expected = ObjectError::CidMismatch {
            expected: cid.clone(),
            actual,
        };
        assert_eq!(
            decode_commit_object(&cid, &damaged, None, &OBJECTS, &HISTORY, DRAFT).unwrap_err(),
            expected
        );
        assert_eq!(
            decode_history_index_object(&cid, &damaged, &OBJECTS, &HISTORY, DRAFT).unwrap_err(),
            expected
        );
        assert_eq!(
            decode_access_envelope_object(&cid, &damaged, 1, &OBJECTS, DRAFT).unwrap_err(),
            expected
        );
        assert!(matches!(
            decode_head_target_object(&cid, &damaged, &OBJECTS, &HISTORY, DRAFT),
            Err(err) if err == expected
        ));
        assert_eq!(expected.fault_attribution(), FaultAttribution::Peer);
    }
}

#[test]
fn a_full_compressed_page_counts_the_predecessor_and_entire_prefix() {
    let entries = (0..HISTORY.max_history_index_entries)
        .map(|n| Cid::from_draft_sha256(&(n as u64).to_be_bytes()))
        .collect();
    let page =
        HistoryIndex::new(entries, Some(Cid::from_draft_sha256(b"previous")), &HISTORY).unwrap();
    let len = encode_history_index(&page).len();
    let exact = ObjectBounds {
        max_links: page.entries().len() + 1,
        max_decompressed_bytes: len,
        ..OBJECTS
    };
    let stored =
        encode_history_index_object(&page, CompressionCodec::DRAFT_V1, &exact, &HISTORY, DRAFT)
            .unwrap();
    let read = |bounds: &ObjectBounds| {
        decode_history_index_object(stored.cid(), stored.raw_bytes(), bounds, &HISTORY, DRAFT)
    };
    assert_eq!(read(&exact).unwrap().1, page);
    assert_eq!(
        read(&ObjectBounds {
            max_decompressed_bytes: len - 1,
            ..exact
        })
        .unwrap_err(),
        ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: len,
            limit: len - 1
        }
    );
    assert_eq!(
        read(&ObjectBounds {
            max_links: exact.max_links - 1,
            ..exact
        })
        .unwrap_err(),
        ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: exact.max_links,
            limit: exact.max_links - 1
        }
    );
}
