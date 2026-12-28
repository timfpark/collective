#[path = "../../src/library_replay/format.rs"]
mod format;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;

use collective_object::{
    BoundKind, Cid, CidVersion, CodecStage, CompressionCodec, FormatPolicy, ObjectBounds,
    ObjectError, ObjectKey, ObjectRef, Schema, SerializationCodec, UnsupportedCodecReason,
    WriteEncryption, decode_object_for_ref, decode_object_with_serialization,
};

use crate::fixture::{Book, Collection, LibraryEntity, Page, decode_library_entity_object};
use crate::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, run_cli,
};
use crate::json::JsonValue as Json;
use format::LibraryFormat;
use format::LibraryFormat::{Legacy, NamespacedV1};

const SUITE: &str = "draft-namespaced-library-v0";
const BOUNDS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;
const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const DURABLE: FormatPolicy = FormatPolicy::DurableOnly;
const REJECT_DRAFT: ObjectError = ObjectError::UnsupportedCidVersion {
    version: CidVersion::DRAFT_V1,
};

type Row = BTreeMap<String, Json>;

fn manifest() -> Json {
    let path = repo_root()
        .join("spec/vectors")
        .join(SUITE)
        .join("manifest.json");
    Json::parse(&fs::read_to_string(path).unwrap()).unwrap()
}

fn rows(value: &Json) -> impl Iterator<Item = &Row> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_object().unwrap())
}

fn byte(value: &Json) -> u8 {
    value.as_u64().unwrap().try_into().unwrap()
}

fn bytes(value: &Json) -> Vec<u8> {
    let s = value.as_str().unwrap();
    assert!(s.len().is_multiple_of(2));
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn cids(value: &Json) -> Vec<Cid> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|v| Cid::from_text(v.as_str().unwrap()).unwrap())
        .collect()
}

fn reference(row: &Row) -> ObjectRef {
    let cid = Cid::from_text(row["cid"].as_str().unwrap()).unwrap();
    match row.get("key_byte") {
        Some(key) => ObjectRef::keyed(cid, ObjectKey::from_array([byte(key); 32])),
        None => ObjectRef::public(cid),
    }
}

fn logical_value(row: &Row) -> LibraryEntity {
    match row["entity_type"].as_str().unwrap() {
        "page" => LibraryEntity::Page(Page::new(bytes(&row["content_hex"]))),
        "book" => {
            let pages = rows(&row["pages"])
                .map(|p| (p["number"].as_u64().unwrap(), reference(p)))
                .collect();
            let book = Book::new(row["title"].as_str().unwrap(), pages);
            LibraryEntity::Book(book.with_mentions(cids(&row["mentions"])))
        }
        "collection" => {
            let books = rows(&row["books"])
                .map(|b| (b["title"].as_str().unwrap().to_owned(), reference(b)))
                .collect();
            LibraryEntity::Collection(Collection::new(books))
        }
        kind => panic!("unexpected library kind {kind}"),
    }
}

fn check_failure(id: &str, cid: &Cid, error: ObjectError, expected: &Row) {
    assert_eq!(expected["fault_attribution"], Json::string("PostCid"));
    assert!(error.is_post_cid_fault(), "{id}: {error}");
    match (expected["variant"].as_str().unwrap(), error) {
        ("MalformedEncoding", ObjectError::MalformedEncoding { .. })
        | ("KeyInPlaintext", ObjectError::KeyInPlaintext) => {}
        ("UnsupportedSchema", ObjectError::UnsupportedSchema(schema)) => {
            assert_eq!(&schema.cid, cid);
            assert_eq!(
                schema.namespace_uuid.as_slice(),
                bytes(&expected["namespace_uuid"])
            );
            assert_eq!(
                schema.entity_type.as_ref(),
                expected["entity_type"].as_str().unwrap()
            );
            assert_eq!(
                schema.schema_version,
                expected["schema_version"].as_u64().unwrap()
            );
        }
        ("LinkMismatch", ObjectError::LinkMismatch { missing, extra }) => {
            assert_eq!(missing, cids(&expected["missing"]), "{id}");
            assert_eq!(extra, cids(&expected["extra"]), "{id}");
        }
        ("UnsortedOrDuplicateLinks", ObjectError::UnsortedOrDuplicateLinks { index, kind }) => {
            assert_eq!(index, expected["index"].as_usize().unwrap());
            assert_eq!(format!("{kind:?}"), expected["kind"].as_str().unwrap());
        }
        (variant, error) => panic!("{id}: expected {variant}, got {error}"),
    }
}

fn check_single_layout_readers(
    layout: SerializationCodec,
    root: &ObjectRef,
    raw: &[u8],
    expanded: &LibraryEntity,
) -> LibraryFormat {
    let original = |reference| decode_object_for_ref(reference, raw, &BOUNDS, DRAFT);
    let fixture = decode_library_entity_object(root, raw, &BOUNDS, DRAFT);
    match layout {
        SerializationCodec::DRAFT_CANONICAL_V1 => {
            original(root).unwrap();
            assert_eq!(
                fixture,
                Err(ObjectError::UnsupportedCodec {
                    stage: CodecStage::Serialization,
                    id: layout.as_u8(),
                    reason: UnsupportedCodecReason::Unknown,
                })
            );
            Legacy
        }
        SerializationCodec::DRAFT_NAMESPACED_V1 => {
            assert_eq!(&fixture.unwrap().1, expanded);
            assert_eq!(
                original(&ObjectRef::public(root.cid().clone())),
                Err(ObjectError::UnsupportedCodec {
                    stage: CodecStage::Serialization,
                    id: 0x82,
                    reason: UnsupportedCodecReason::Unknown,
                }),
                "even encrypted objects must reject the layout before asking for a key"
            );
            NamespacedV1
        }
        _ => panic!("unexpected library serialization"),
    }
}

#[test]
fn exact_library_bytes_citations_and_step_six_failures() {
    let dir = repo_root().join("spec/vectors").join(SUITE);
    let manifest = manifest();
    let suite = manifest.as_object().unwrap();
    assert_eq!(suite["format"], Json::string(SUITE));
    for group in ["valid", "boundary", "malformed"] {
        let mut files: BTreeSet<_> = fs::read_dir(dir.join(group))
            .unwrap()
            .map(|file| file.unwrap().path())
            .collect();
        assert!(!files.is_empty());
        for row in rows(&suite[group]) {
            let id = row["id"].as_str().unwrap();
            let path = dir.join(row["file"].as_str().unwrap());
            assert!(files.remove(&path), "unlisted or duplicate file for {id}");
            let raw = fs::read(path).unwrap();
            let root = reference(row);
            let cid = root.cid();
            assert_eq!(raw, bytes(&row["raw_hex"]), "{id}");
            assert_eq!(&Cid::from_draft_sha256(&raw), cid, "{id}");
            let layout = SerializationCodec::from_u8(byte(&row["serialization"]));
            let decoded =
                decode_object_with_serialization(cid, &raw, root.key(), layout, &BOUNDS, DRAFT)
                    .expect(id);
            assert_eq!(decoded.links(), cids(&row["links"]), "{id}");
            assert_eq!(decoded.entity_bytes(), bytes(&row["entity_hex"]), "{id}");
            assert_eq!(
                decoded.codec_header().compression().as_u8(),
                byte(&row["compression"])
            );
            assert_eq!(
                decoded.codec_header().encryption().as_u8(),
                byte(&row["encryption"])
            );

            let result = LibraryEntity::decode_object(&root, &raw, &BOUNDS, DRAFT);
            if group == "malformed" {
                check_failure(
                    id,
                    cid,
                    result.expect_err(id),
                    row["expected_error"].as_object().unwrap(),
                );
                continue;
            }

            let (verified, entity) = result.expect(id);
            assert_eq!(verified, decoded);
            assert_eq!(entity, logical_value(row), "{id}");
            let format = check_single_layout_readers(layout, &root, &raw, &entity);
            if let NamespacedV1 = format {
                let (schema, _) = Schema::decode_prefix(decoded.entity_bytes()).unwrap();
                assert_eq!(
                    schema.namespace_uuid.as_slice(),
                    bytes(&suite["namespace_uuid"])
                );
                assert_eq!(schema.entity_type, row["entity_type"].as_str().unwrap());
                assert_eq!(
                    schema.schema_version,
                    suite["schema_version"].as_u64().unwrap()
                );
            }
            let encryption = match root.key() {
                Some(key) => WriteEncryption::DraftAeadV1 {
                    key,
                    nonce: [byte(&row["nonce_byte"]); 16],
                },
                None => WriteEncryption::None,
            };
            let write = |mode, policy| {
                format.encode_object(
                    &entity,
                    decoded.codec_header().compression(),
                    mode,
                    &BOUNDS,
                    policy,
                )
            };
            let encoded = write(encryption, DRAFT).expect(id);
            assert_eq!(encoded.raw_bytes(), raw, "{id}");
            assert_eq!(encoded.cid(), cid, "{id}");
            assert_eq!(write(encryption, DURABLE), Err(REJECT_DRAFT));
            assert_eq!(
                LibraryEntity::decode_object(&root, &raw, &BOUNDS, DURABLE),
                Err(REJECT_DRAFT)
            );
            if root.is_keyed() {
                assert_eq!(
                    LibraryEntity::decode_object(&encoded.public_ref(), &raw, &BOUNDS, DRAFT),
                    Err(ObjectError::MissingPermission)
                );
                if !matches!(entity, LibraryEntity::Page(_)) {
                    assert_eq!(
                        write(WriteEncryption::None, DRAFT),
                        Err(ObjectError::KeyInPlaintext)
                    );
                }
            }
            let wrong = ObjectRef::keyed(cid.clone(), ObjectKey::from_array([0xff; 32]));
            let error = if root.is_keyed() {
                ObjectError::DecryptionFailed
            } else {
                ObjectError::ReferenceCodecMismatch
            };
            assert_eq!(
                LibraryEntity::decode_object(&wrong, &raw, &BOUNDS, DRAFT),
                Err(error),
                "{id}"
            );
        }
        assert!(files.is_empty(), "unlisted vectors: {files:?}");
    }
}

#[test]
fn raw_identity_precedes_parsing_and_bounds_include_the_prefix() {
    let object = NamespacedV1
        .encode_object(
            &LibraryEntity::Page(Page::new([0xa5; 128])),
            CompressionCodec::DRAFT_V1,
            WriteEncryption::None,
            &BOUNDS,
            DRAFT,
        )
        .unwrap();
    let root = object.public_ref();
    let mut raw = object.raw_bytes().to_vec();
    raw[0] = 0;
    assert_eq!(
        LibraryEntity::decode_object(&root, &raw, &BOUNDS, DRAFT),
        Err(ObjectError::CidMismatch {
            expected: root.cid().clone(),
            actual: Cid::from_draft_sha256(&raw)
        })
    );
    let bounds = ObjectBounds {
        max_decompressed_bytes: 151,
        ..BOUNDS
    };
    assert_eq!(
        LibraryEntity::decode_object(&root, object.raw_bytes(), &bounds, DRAFT),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: 152,
            limit: 151
        })
    );
}

#[test]
fn replay_reopens_exact_vector_paths_across_processes() {
    let temp = TempTestDir::new("library-replay");
    let run = |name| {
        let output = temp.path(name);
        let result = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["library-replay", "--seeds=1000", "--output"])
            .arg(&output)
            .output()
            .unwrap();
        assert_compare_succeeded("library replay", &result);
        fs::read_to_string(&output).unwrap()
    };
    let first = run("first.json");
    assert_eq!(first, run("second.json"));
    let report = TestJson::parse_and_assert_canonical_key_order(&first);
    let runs = report.obj()["runs"].arr();
    assert_eq!(runs.len(), 2);
    assert_ne!(
        runs[0].obj()["trace_fingerprint"],
        runs[1].obj()["trace_fingerprint"]
    );
    let manifest = manifest();
    let ids: BTreeMap<_, _> = rows(&manifest.as_object().unwrap()["valid"])
        .map(|row| (row["id"].as_str().unwrap(), row["cid"].as_str().unwrap()))
        .collect();
    for (run, profile) in runs.iter().zip(["direct", "tor"]) {
        assert_eq!(run.obj()["profile"].as_str(), profile);
        let paths = run.obj()["paths"].obj();
        for (case, p, q) in [
            ("legacy", "legacy-page-7", "legacy-page-8"),
            ("public", "public-page-7", "public-page-8"),
            ("mixed", "legacy-page-7", "public-page-8"),
            ("keyed", "keyed-page-7", "public-page-8"),
        ] {
            let path: Vec<_> = paths[case].arr().iter().map(TestJson::as_str).collect();
            assert_eq!(
                path,
                [
                    ids[format!("{case}-collection").as_str()],
                    ids[format!("{case}-book").as_str()],
                    ids[p],
                    ids[q],
                    ids[p]
                ]
            );
        }
    }
    assert_eq!(
        run_cli(&["library-replay", "--seeds=90000"]).status.code(),
        Some(2)
    );
}
