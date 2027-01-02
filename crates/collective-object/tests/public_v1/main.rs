//! Both frozen suites exercise the public library, not a test-only wire codec.

mod example;
mod history;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use collective_object::{
    BoundKind, Cid, CidVersion, CodecStage, CompressionCodec, DecodedObject, EncodedObject,
    EnvelopeVersion, FaultAttribution, FormatPolicy, HashAlgorithm, ObjectBounds, ObjectError,
    ObjectKey, ObjectRef, PayloadCodecHeader, Schema, UnsupportedCodecReason, WriteEncryption,
    decode_object_for_ref, decode_payload_codec_header, decode_public_ref_prefix,
    encode_envelope_with_policy, encode_object, encode_object_ref, is_draft_id,
    verify_and_decode_envelope,
};
use serde_json::{Value, json};

const SUITE: &str = "public-object-v1";
const POLICY: FormatPolicy = FormatPolicy::DurableOnly;
const BOUNDS: ObjectBounds = ObjectBounds::PUBLIC_V1;

fn vector_path(suite: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/vectors")
        .join(suite)
}

fn fixture(name: &str) -> Vec<u8> {
    fs::read(vector_path(SUITE).join(name)).expect(name)
}

fn table(suite: &str) -> Value {
    serde_json::from_slice(&fs::read(vector_path(suite).join("bindings.json")).unwrap()).unwrap()
}

fn unhex(hex: &str) -> Vec<u8> {
    assert!(hex.len().is_multiple_of(2));
    assert!(hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

// Large boundaries use the vector guide's lossless hex shorthand.
fn chunks(value: &Value) -> Vec<Vec<u8>> {
    if let Some(s) = value.as_str() {
        return vec![unhex(s)];
    }
    let mut chunks = Vec::new();
    for part in value.as_array().unwrap() {
        if let Some(s) = part.as_str() {
            chunks.push(unhex(s));
            continue;
        }
        let count = part["count"].as_u64().unwrap();
        if let Some(s) = part["repeat"].as_str() {
            chunks.push(unhex(s).repeat(usize::try_from(count).unwrap()));
        } else {
            let prefix = unhex(part["prefix"].as_str().unwrap());
            for i in 0..u16::try_from(count).unwrap() {
                let mut entry = prefix.clone();
                entry.extend_from_slice(&i.to_be_bytes());
                chunks.push(entry);
            }
        }
    }
    chunks
}

fn cids(value: &Value) -> Vec<Cid> {
    chunks(value)
        .iter()
        .map(|v| Cid::from_canonical_bytes(v).unwrap())
        .collect()
}

fn text_cid(value: &Value) -> Cid {
    Cid::from_text(value.as_str().unwrap()).unwrap()
}

fn hash_object(raw: &[u8]) -> Cid {
    Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, raw).unwrap()
}

fn identity(s: Schema<'_>) -> Value {
    json!({"type": s.entity_type, "version": s.schema_version.to_string()})
}

#[derive(Debug)]
struct Failure(u8, ObjectError);

fn check_failure(row: &Value, Failure(step, error): Failure) {
    let fault = match (&error, step) {
        (ObjectError::MalformedEncoding { .. }, 1) => FaultAttribution::Unverifiable,
        _ => error.fault_attribution(),
    };
    let draft = |id: u8| json!({"code":"DraftNotAllowed", "id":format!("{id:02x}")});
    let mut result = match error {
        ObjectError::MalformedEncoding { .. } => json!({"code":"MalformedEncoding"}),
        ObjectError::CidMismatch { expected, actual } => {
            assert_eq!(row["cid"], expected.to_text());
            json!({"code":"CidMismatch", "computed_cid":actual.to_text()})
        }
        ObjectError::RawObjectTooLarge { actual, limit } => {
            json!({"code":"RawObjectTooLarge", "actual":actual, "limit":limit})
        }
        ObjectError::UnsupportedCidVersion { version } if version.is_draft() => {
            draft(version.as_u8())
        }
        ObjectError::UnsupportedHashAlgorithm { algorithm } if algorithm.is_draft() => {
            draft(algorithm.as_u8())
        }
        ObjectError::UnknownEnvelopeVersion { version } if version.is_draft() => {
            draft(version.as_u8())
        }
        ObjectError::DraftNotAllowed { id }
        | ObjectError::UnsupportedCodec {
            id,
            reason: UnsupportedCodecReason::DraftNotAllowed,
            ..
        } => draft(id),
        ObjectError::UnsupportedCidVersion { version } => {
            json!({"code":"UnsupportedCidVersion", "id":format!("{:02x}",version.as_u8())})
        }
        ObjectError::UnsupportedHashAlgorithm { algorithm } => {
            json!({"code":"UnsupportedHashAlgorithm", "id":format!("{:02x}",algorithm.as_u8())})
        }
        ObjectError::UnknownEnvelopeVersion { version } => {
            json!({"code":"UnknownEnvelopeVersion", "id":format!("{:02x}",version.as_u8())})
        }
        ObjectError::UnsortedOrDuplicateLinks { index, kind } => {
            json!({"code":"UnsortedOrDuplicateLinks", "index":index, "kind":format!("{kind:?}")})
        }
        ObjectError::BoundsExceeded {
            kind,
            actual,
            limit,
        } => {
            json!({"code":"BoundsExceeded", "field":format!("{kind:?}"), "actual":actual, "limit":limit})
        }
        ObjectError::ResourceLimit {
            kind: BoundKind::DecompressedBytes,
            actual,
            limit,
        } => {
            json!({"code":"ResourceLimit", "actual":actual, "limit":limit})
        }
        ObjectError::UnsupportedCodec {
            stage,
            id,
            reason: UnsupportedCodecReason::Unknown,
        } => {
            json!({"code":"UnsupportedCodec", "stage":format!("{stage:?}"), "id":format!("{id:02x}")})
        }
        ObjectError::ReferenceCodecMismatch => json!({"code":"ReferenceCodecMismatch"}),
        ObjectError::KeyInPlaintext => json!({"code":"KeyInPlaintext"}),
        ObjectError::WrongEntityType => json!({"code":"WrongEntityType"}),
        ObjectError::UnsupportedSchema(schema) => {
            assert_eq!(row["cid"], schema.cid.to_text());
            json!({
                "code":"UnsupportedSchema",
                "namespace_uuid":format!("{:032x}", u128::from_be_bytes(schema.namespace_uuid)),
                "type":schema.entity_type, "version":schema.schema_version.to_string()
            })
        }
        ObjectError::LinkMismatch { missing, extra } => json!({
            "code":"LinkMismatch",
            "missing":missing.iter().map(Cid::to_text).collect::<Vec<_>>(),
            "extra":extra.iter().map(Cid::to_text).collect::<Vec<_>>()
        }),
        other => panic!("unexpected error {other}"),
    };
    result["step"] = json!(step);
    result["fault"] = json!(format!("{fault:?}"));
    assert_eq!(row["expected_error"], result, "{}", row["id"]);
}

fn check_reader(row: &Value, raw: &[u8], reference: &ObjectRef) -> Result<DecodedObject, Failure> {
    let id = row["id"].as_str().unwrap();
    let cid = reference.cid();
    assert_eq!(row["cid"], cid.to_text(), "{id}");
    let mut bounds = BOUNDS;
    if let Some(n) = row["output_limit"].as_u64() {
        bounds.max_decompressed_bytes = usize::try_from(n).unwrap();
    }
    let reader = decode_object_for_ref(reference, raw, &bounds, POLICY);
    let host = verify_and_decode_envelope(cid, raw, &bounds, POLICY);
    if let Err(error) = cid.verify_raw_bytes_within_bounds(raw, &bounds, POLICY) {
        assert_eq!(host.unwrap_err(), error, "{id}");
        assert_eq!(reader.unwrap_err(), error, "{id}");
        return Err(Failure(1, error));
    }
    assert_eq!(&hash_object(raw), cid, "{id}");
    let envelope = host.map_err(|error| {
        assert_eq!(reader.as_ref().unwrap_err(), &error, "{id}");
        Failure(2, error)
    })?;
    assert_eq!(envelope.links(), cids(&row["links"]), "{id}");
    assert!(
        encode_envelope_with_policy(&envelope, &bounds, POLICY).unwrap() == raw,
        "{id}: relay"
    );
    let header = decode_payload_codec_header(envelope.payload_section())
        .and_then(|(header, _)| {
            header.validate(POLICY)?;
            Ok(header)
        })
        .map_err(|error| {
            assert_eq!(reader.as_ref().unwrap_err(), &error, "{id}");
            Failure(3, error)
        })?;
    header.check_object_ref(reference).map_err(|error| {
        assert_eq!(reader.as_ref().unwrap_err(), &error, "{id}");
        Failure(4, error)
    })?;
    let decoded = reader.map_err(|error| match error {
        ObjectError::ResourceLimit { .. } | ObjectError::BoundsExceeded { .. } => Failure(5, error),
        _ => Failure(6, error),
    })?;
    assert_eq!(decoded.codec_header(), PayloadCodecHeader::PUBLIC_V1);
    if let Some(fields) = row.get("fields_hex") {
        let (_, actual) = Schema::decode_public_prefix(decoded.entity_bytes()).unwrap();
        assert!(actual == chunks(fields).concat(), "{id}: field bytes");
    }
    Ok(decoded)
}

fn check_vector(row: &Value, raw: &[u8]) -> Result<(), Failure> {
    let cid = match row["kind"].as_str().unwrap() {
        "object" | "commit" | "history-index" => {
            let cid = Cid::from_text_with_policy(row["cid"].as_str().unwrap(), POLICY)
                .map_err(|e| Failure(1, e))?;
            let reference = if row["keyed"] == true {
                ObjectRef::keyed(cid, ObjectKey::from_array([0; 32]))
            } else {
                ObjectRef::public(cid)
            };
            let decoded = check_reader(row, raw, &reference);
            return if row["kind"] == "object" {
                example::check(row, raw, reference.cid(), &decoded?).map_err(|e| Failure(6, e))
            } else {
                history::check(row, raw, &reference, decoded)
            };
        }
        "cid" => Cid::from_canonical_bytes_with_policy(raw, POLICY),
        "text_cid" => {
            Cid::from_text_with_policy(str::from_utf8(raw).unwrap(), POLICY).inspect(|cid| {
                assert_eq!(cid.to_text().as_bytes(), raw);
            })
        }
        "reference" => {
            let (reference, rest) = decode_public_ref_prefix(raw).map_err(|e| Failure(6, e))?;
            assert!(rest.is_empty());
            assert_eq!(encode_object_ref(&reference), raw);
            Ok(reference.into_cid())
        }
        other => panic!("unknown vector kind {other}"),
    }
    .map_err(|e| Failure(1, e))?;
    assert_eq!(row["cid"], cid.to_text());
    assert_eq!(
        cid.as_canonical_bytes(),
        unhex(row["cid"].as_str().unwrap())
    );
    Ok(())
}

fn check_suite(suite: &str, bounds: Value) -> Value {
    let dir = vector_path(suite);
    let manifest: Value =
        serde_json::from_slice(&fs::read(dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["format"], suite);
    assert_eq!(manifest["status"], "frozen");
    assert_eq!(manifest["bindings"], "bindings.json");
    assert_eq!(manifest["table_version"], 1);
    assert_eq!(manifest["bounds"], bounds);
    let mut ids = BTreeSet::new();
    for group in ["valid", "boundary", "malformed"] {
        let mut files: BTreeSet<_> = fs::read_dir(dir.join(group))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        let rows = manifest[group].as_array().unwrap();
        assert!(!rows.is_empty());
        for row in rows {
            let id = row["id"].as_str().unwrap();
            assert!(ids.insert(id), "duplicate vector {id}");
            assert_eq!(row["file"], format!("{group}/{id}.bin"));
            assert_eq!(row.get("expected_error").is_some(), group == "malformed");
            let file = dir.join(row["file"].as_str().unwrap());
            assert!(files.remove(&file), "unmatched fixture {id}");
            let raw = fs::read(file).expect(id);
            assert!(
                chunks(&row["raw_hex"]).concat() == raw,
                "{id}: hex mismatch"
            );
            let result = check_vector(row, &raw);
            if group == "malformed" {
                check_failure(row, result.expect_err(id));
            } else {
                result.expect(id);
            }
        }
        assert!(files.is_empty(), "unlisted fixtures {files:?}");
    }
    manifest
}

#[test]
fn public_object_v1_vectors() {
    let header = PayloadCodecHeader::PUBLIC_V1;
    assert_eq!(
        table(SUITE),
        json!({
            "table_version": 1,
            "status": "frozen",
            "identifiers": {
                "CID": format!("{:02x}", CidVersion::V1.as_u8()),
                "SHA256": format!("{:02x}", HashAlgorithm::SHA256.as_u8()),
                "ENVELOPE": format!("{:02x}", EnvelopeVersion::V1.as_u8()),
                "CODEC": format!("{:02x}", header.version().as_u8()),
                "NAMESPACED": format!("{:02x}", header.serialization().as_u8()),
            },
            "namespace_uuid": format!("{:032x}", u128::from_be_bytes(example::LEAF.namespace_uuid)),
            "schemas": {
                "leaf": identity(example::LEAF), "text": identity(example::TEXT),
                "branch": identity(example::BRANCH), "widest": identity(example::WIDEST),
            }
        })
    );
    check_suite(
        SUITE,
        json!({
            "max_raw_bytes": BOUNDS.max_raw_object_bytes,
            "max_links": BOUNDS.max_links,
            "max_leaf_entity_bytes": BOUNDS.max_decompressed_bytes,
        }),
    );
}

#[test]
fn draft_and_public_readers_do_not_enable_each_other() {
    let raw = fixture("valid/leaf.bin");
    let cid = hash_object(&raw);
    let draft = FormatPolicy::AllowDraft;
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    assert_eq!(
        verify_and_decode_envelope(&cid, &raw, &bounds, draft),
        Err(ObjectError::UnsupportedCidVersion {
            version: CidVersion::V1
        })
    );
    assert_eq!(
        verify_and_decode_envelope(&Cid::from_draft_sha256(&raw), &raw, &bounds, draft),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::V1
        })
    );
    let leaf = include_bytes!("../../../../spec/vectors/draft-object-v0/valid/object-p1-leaf.bin");
    let reference = ObjectRef::public(Cid::from_draft_sha256(leaf));
    let decoded = decode_object_for_ref(&reference, leaf, &bounds, draft).unwrap();
    assert_eq!(decoded.entity_bytes(), b"1890");
    assert_eq!(
        encode_envelope_with_policy(decoded.envelope(), &bounds, draft).unwrap(),
        leaf
    );
    assert!(decode_object_for_ref(&reference, leaf, &BOUNDS, POLICY).is_err());
}

#[test]
fn unfamiliar_children_do_not_hide_a_verifiable_sibling() {
    let raw = fixture("valid/unfamiliar-siblings.bin");
    let host = verify_and_decode_envelope(&hash_object(&raw), &raw, &BOUNDS, POLICY).unwrap();
    let known = fixture("valid/label-b.bin");
    let results: Vec<_> = host
        .links()
        .iter()
        .map(|cid| cid.verify_raw_bytes_with_policy(&known, POLICY))
        .collect();
    assert!(matches!(
        results.as_slice(),
        [
            Ok(()),
            Err(ObjectError::UnsupportedHashAlgorithm { .. }),
            Err(ObjectError::UnsupportedCidVersion { .. }),
        ]
    ));
}

#[test]
fn public_registries_reject_every_other_octet_including_retired_stand_ins() {
    let raw = fixture("valid/leaf.bin");
    let cid = hash_object(&raw);
    let stages = [
        CodecStage::PayloadCodecVersion,
        CodecStage::Serialization,
        CodecStage::Compression,
        CodecStage::Encryption,
    ];
    for id in 0..=u8::MAX {
        if id != 1 {
            for offset in [0, 1] {
                let mut bytes = cid.as_canonical_bytes().to_vec();
                bytes[offset] = id;
                let result = Cid::from_canonical_bytes_with_policy(&bytes, POLICY)
                    .and_then(|c| c.verify_raw_bytes_with_policy(&raw, POLICY));
                if matches!(id, 0 | 255) {
                    assert!(matches!(result, Err(ObjectError::MalformedEncoding { .. })));
                    continue;
                }
                let error = if offset == 0 {
                    ObjectError::UnsupportedCidVersion {
                        version: CidVersion::from_u8(id),
                    }
                } else {
                    ObjectError::UnsupportedHashAlgorithm {
                        algorithm: HashAlgorithm::from_u8(id),
                    }
                };
                assert_eq!(result, Err(error.clone()));
                if let Ok(parsed) = Cid::from_canonical_bytes(&bytes) {
                    assert_eq!(
                        parsed.verify_raw_bytes_with_policy(&raw, POLICY),
                        Err(error)
                    );
                }
                if is_draft_id(id) {
                    assert_eq!(
                        Cid::decode_public_prefix(&bytes),
                        Err(ObjectError::DraftNotAllowed { id })
                    );
                }
            }
            let mut changed = raw.clone();
            changed[0] = id;
            let result =
                verify_and_decode_envelope(&hash_object(&changed), &changed, &BOUNDS, POLICY);
            if matches!(id, 0 | 255) {
                assert!(matches!(result, Err(ObjectError::MalformedEncoding { .. })));
            } else {
                assert_eq!(
                    result,
                    Err(ObjectError::UnknownEnvelopeVersion {
                        version: EnvelopeVersion::from_u8(id)
                    })
                );
            }
        }
        for (slot, stage) in stages.into_iter().enumerate() {
            let mut header = PayloadCodecHeader::PUBLIC_V1.to_bytes();
            if header[slot] == id {
                continue;
            }
            header[slot] = id;
            let error = PayloadCodecHeader::from_bytes(header)
                .validate(POLICY)
                .unwrap_err();
            if matches!(id, 0 | 255) {
                assert!(matches!(error, ObjectError::MalformedEncoding { .. }));
            } else {
                let reason = if is_draft_id(id) {
                    UnsupportedCodecReason::DraftNotAllowed
                } else {
                    UnsupportedCodecReason::Unknown
                };
                assert_eq!(error, ObjectError::UnsupportedCodec { stage, id, reason });
            }
        }
    }
}
