//! Separate ADR 0016 fixtures, sharing only the original suite's test helpers.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use collective_object::{
    ACCESS_ENVELOPE_V1, AccessEnvelope, AccessSlot, BoundKind, COMMIT_V1, Cid, CidVersion,
    CodecStage, Commit, CommitAuthor, CommitBounds, CompressionCodec, CoreFormat, FaultAttribution,
    FormatPolicy, HISTORY_INDEX_V1, HeadTarget, HistoryFormat, HistoryIndex, ObjectBounds,
    ObjectError, ObjectKey, Schema, SerializationCodec, UnsupportedCodecReason, WriteEncryption,
    decode_access_envelope_object, decode_commit_object, decode_head_target_object,
    decode_history_index_object, decode_object_with_serialization, encode_access_envelope,
    encode_access_envelope_object, encode_commit, encode_commit_object, encode_envelope,
    encode_history_index, encode_history_index_object, verify_and_decode_envelope,
};
use sha2::{Digest, Sha256};

use super::{
    Json, JsonParser, assert_expected_error, build_expected_commit, build_expected_history_index,
    decode_hex, encode_hex, fixture_sha256_verify, verify_author_on_commit,
};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const DURABLE: FormatPolicy = FormatPolicy::DurableOnly;
const NEW: CoreFormat = CoreFormat::NamespacedV1;
const OBJECTS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;
const HISTORY: CommitBounds = CommitBounds::DRAFT_DEFAULT;
const REJECT_DRAFT: ObjectError = ObjectError::UnsupportedCidVersion {
    version: CidVersion::DRAFT_V1,
};
const REJECT_NEW: ObjectError = ObjectError::UnsupportedCodec {
    stage: CodecStage::Serialization,
    id: 0x82,
    reason: UnsupportedCodecReason::Unknown,
};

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
            let decoded =
                decode_object_with_serialization(&cid, &raw, key.as_ref(), layout, &OBJECTS, DRAFT)
                    .expect(id);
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

            let result = check(row, &cid, &raw, key.as_ref());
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
        let (decoded, commit) =
            NEW.decode_commit_object(cid, raw, key, &OBJECTS, &HISTORY, DRAFT)?;
        commit.verify_author_signature(fixture_sha256_verify)?;
        if row.opt_field("expected_error").is_some() {
            return Ok(());
        }
        let id = row.field("id").as_str();
        let logical = build_expected_commit(row);
        let (root, parents, time, message, author) = logical.into_parts();
        let expected =
            Commit::new_with_format(NEW, root, parents, time, message, author, &HISTORY)?;
        assert_eq!(commit, expected, "{id}");
        assert_eq!(decoded.links(), commit.required_links());
        assert_eq!(decoded.entity_bytes(), encode_commit(&commit));
        verify_author_on_commit(id, &commit, row);
        if let Some(CommitAuthor::Signed { public_key, .. }) = commit.author() {
            let (root, parents, time, message, _) = expected.into_parts();
            let unsigned =
                Commit::new_with_format(NEW, root, parents, time, message, None, &HISTORY)?;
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
            NEW.decode_commit_object(cid, raw, key, &OBJECTS, &HISTORY, DURABLE),
            Err(REJECT_DRAFT)
        );
        assert_eq!(
            decode_commit_object(cid, raw, None, &OBJECTS, &HISTORY, DRAFT),
            Err(REJECT_NEW)
        );
        let wrong = ObjectKey::from_array([0xff; 32]);
        let read = |key| NEW.decode_commit_object(cid, raw, key, &OBJECTS, &HISTORY, DRAFT);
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
        let (decoded, page) =
            NEW.decode_history_index_object(cid, raw, &OBJECTS, &HISTORY, DRAFT)?;
        if row.opt_field("expected_error").is_some() {
            return Ok(());
        }
        let (entries, previous) = build_expected_history_index(row).into_parts();
        assert_eq!(
            page,
            HistoryIndex::new_with_format(NEW, entries, previous, &HISTORY)?
        );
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
            NEW.decode_history_index_object(cid, raw, &OBJECTS, &HISTORY, DURABLE),
            Err(REJECT_DRAFT)
        );
        assert_eq!(
            decode_history_index_object(cid, raw, &OBJECTS, &HISTORY, DRAFT),
            Err(REJECT_NEW)
        );
        Ok(())
    });
}

#[test]
fn access_envelope_bytes_cids_depth_and_errors() {
    check_vectors(ACCESS_ENVELOPE_V1, |row, cid, raw, _| {
        let depth = row.field("depth").as_usize();
        let read = |bounds: &ObjectBounds, policy| {
            NEW.decode_access_envelope_object(cid, raw, depth, bounds, policy)
        };
        let (decoded, envelope) = read(&OBJECTS, DRAFT)?;
        if row.opt_field("expected_error").is_some() {
            return Ok(());
        }
        let slots = row
            .field("slots_hex")
            .as_array()
            .iter()
            .map(|s| AccessSlot::new(decode_hex(s.as_str())).unwrap())
            .collect();
        let subgroups = row
            .field("subgroup_links")
            .as_array()
            .iter()
            .map(|c| Cid::from_text(c.as_str()).unwrap())
            .collect();
        let expected = AccessEnvelope::new_with_format(
            NEW,
            Cid::from_text(row.field("target_cid").as_str()).unwrap(),
            slots,
            subgroups,
            row.opt_field("roster_hex").map(|r| decode_hex(r.as_str())),
        )?;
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
        assert_eq!(
            decode_access_envelope_object(cid, raw, depth, &OBJECTS, DRAFT),
            Err(REJECT_NEW)
        );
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
fn mixed_envelope_citations_keep_their_layout_and_exact_target_links() {
    let old =
        include_bytes!("../../../../spec/vectors/draft-object-v0/valid/access-envelope-object.bin");
    let new = include_bytes!(
        "../../../../spec/vectors/draft-namespaced-access-envelope-v0/valid/edition-with-subgroup.bin"
    );
    let read = |raw: &[u8], format| {
        let cid = Cid::from_draft_sha256(raw);
        let (_, access) = NEW
            .decode_access_envelope_object(&cid, raw, 1, &OBJECTS, DRAFT)
            .unwrap();
        assert_eq!(access.format(), format);
        assert!(matches!(
            decode_head_target_object(&cid, raw, CoreFormat::Legacy, NEW, &OBJECTS, &HISTORY, DRAFT),
            Ok(HeadTarget::AccessEnvelope(value)) if value == access
        ));
        let encoded =
            encode_access_envelope_object(&access, CompressionCodec::NONE, &OBJECTS, DRAFT)
                .unwrap();
        assert_eq!(encoded.raw_bytes(), raw);
        assert_eq!(encoded.cid(), &cid);
        assert_eq!(
            NEW.decode_access_envelope_object(&cid, raw, 1, &OBJECTS, DURABLE),
            Err(REJECT_DRAFT)
        );
        access.into_parts()
    };
    assert_eq!(read(old, CoreFormat::Legacy), read(new, NEW));
    assert_ne!(Cid::from_draft_sha256(old), Cid::from_draft_sha256(new));
}

#[test]
fn head_targets_require_the_enabled_schema_and_all_commit_checks() {
    let read = |raw: &[u8], history, access| {
        decode_head_target_object(
            &Cid::from_draft_sha256(raw),
            raw,
            history,
            access,
            &OBJECTS,
            &HISTORY,
            DRAFT,
        )
    };
    let public =
        include_bytes!("../../../../spec/vectors/draft-namespaced-commit-v0/valid/genesis.bin");
    assert!(matches!(
        read(public, NEW, CoreFormat::Legacy),
        Ok(HeadTarget::Commit(commit)) if commit.format() == NEW
    ));
    assert!(matches!(
        read(public, CoreFormat::Legacy, NEW),
        Err(ObjectError::UnsupportedSchema(schema)) if schema.entity_type.as_ref() == "commit"
    ));
    assert!(matches!(
        read(public, CoreFormat::Legacy, CoreFormat::Legacy),
        Err(REJECT_NEW)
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
        let expected = NEW
            .decode_commit_object(&cid, raw, None, &OBJECTS, &HISTORY, DRAFT)
            .unwrap_err();
        assert!(matches!(read(raw, NEW, NEW), Err(error) if error == expected));
    }
}

#[test]
fn the_same_logical_merge_has_two_distinct_citations_and_signatures() {
    let old = include_bytes!(
        "../../../../spec/vectors/draft-commit-v0/valid/commit-multiparent-public-object.bin"
    );
    let new = include_bytes!(
        "../../../../spec/vectors/draft-namespaced-commit-v0/valid/signed-merge.bin"
    );
    let read = |raw: &[u8]| {
        let cid = Cid::from_draft_sha256(raw);
        let (_, commit) = NEW
            .decode_commit_object(&cid, raw, None, &OBJECTS, &HISTORY, DRAFT)
            .unwrap();
        commit
            .verify_author_signature(fixture_sha256_verify)
            .unwrap();
        let encoded = encode_commit_object(
            &commit,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &OBJECTS,
            &HISTORY,
            DRAFT,
        )
        .unwrap();
        assert_eq!(encoded.raw_bytes(), raw);
        (cid, commit)
    };
    let (old_id, legacy) = read(old);
    let (new_id, current) = read(new);
    assert_ne!(old_id, new_id);
    assert_eq!(legacy.format(), HistoryFormat::Legacy);
    assert_eq!(current.format(), NEW);
    assert_eq!(legacy.data_root(), current.data_root());
    assert_eq!(legacy.parents(), current.parents());
    assert_eq!(legacy.committed_at(), current.committed_at());
    assert_eq!(legacy.message(), current.message());
    assert_ne!(legacy.author(), current.author());
    let (root, parents, time, message, author) = current.into_parts();
    let replay = Commit::new(root, parents, time, message, author, &HISTORY).unwrap();
    assert_eq!(
        replay.verify_author_signature(fixture_sha256_verify),
        Err(ObjectError::InvalidSignature)
    );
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
            NEW.decode_commit_object(&cid, &damaged, None, &OBJECTS, &HISTORY, DRAFT)
                .unwrap_err(),
            expected
        );
        assert_eq!(
            NEW.decode_history_index_object(&cid, &damaged, &OBJECTS, &HISTORY, DRAFT)
                .unwrap_err(),
            expected
        );
        assert_eq!(
            NEW.decode_access_envelope_object(&cid, &damaged, 1, &OBJECTS, DRAFT)
                .unwrap_err(),
            expected
        );
        assert!(matches!(
            decode_head_target_object(&cid, &damaged, NEW, NEW, &OBJECTS, &HISTORY, DRAFT),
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
    let page = HistoryIndex::new_with_format(
        NEW,
        entries,
        Some(Cid::from_draft_sha256(b"previous")),
        &HISTORY,
    )
    .unwrap();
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
        NEW.decode_history_index_object(stored.cid(), stored.raw_bytes(), bounds, &HISTORY, DRAFT)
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
