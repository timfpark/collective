//! Conformance for the file and data schemas in spec/vectors/draft-file-v0.

mod support;

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::path::Path;

use collective_fs::draft::file::{DATA_V1, Data, FILE_V1, File, FilePart, FileSchema};
use collective_fs::draft::{Decoder, EncodeEntity, decode_entity, encode_entity};
use collective_fs::{EntityError, RequiredRefs};
use collective_object::{
    Cid, CompressionCodec, EncodedObject, FaultAttribution, FormatPolicy, ObjectBounds,
    ObjectError, ObjectKey, ObjectRef, SerializationCodec, WriteEncryption,
    decode_object_with_serialization, verify_and_decode_envelope,
};
use serde_json::Value;
use support::{assert_step_six_error, cids, hex, vectors};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const DURABLE: FormatPolicy = FormatPolicy::DurableOnly;
const BOUNDS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;

fn fixture(file: &str) -> Vec<u8> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/draft-file-v0");
    std::fs::read(dir.join(file)).expect(file)
}

fn check_content(row: &Value, bytes: &[u8]) {
    assert_eq!(row["length"], bytes.len());
    if let Some(fill) = row["fill_byte"].as_u64() {
        assert!(bytes.iter().all(|&byte| u64::from(byte) == fill));
    } else {
        assert_eq!(row["bytes_hex"], hex(bytes));
    }
}

fn check_file(row: &Value, file: &File) {
    assert_eq!(row["length"], file.byte_len());
    if let Some(parts) = row["parts"].as_array() {
        let expected: Vec<_> = parts
            .iter()
            .flat_map(|part| {
                let child =
                    ObjectRef::public(Cid::from_text(part["cid"].as_str().unwrap()).unwrap());
                let length = part["length"].as_u64().unwrap();
                let repeat = part["repeat"].as_u64().unwrap_or(1);
                std::iter::repeat_n(FilePart { length, child }, repeat.try_into().unwrap())
            })
            .collect();
        assert!(file.inline_bytes().is_none());
        assert_eq!(file.parts(), expected);
        assert!(file.required_refs().eq(expected.iter().map(|p| &p.child)));
    } else {
        assert!(file.parts().is_empty());
        check_content(row, file.inline_bytes().unwrap());
    }
}

fn check_vector<T: EncodeEntity + Debug>(
    row: &Value,
    group: &str,
    decoder: Decoder<T>,
    check: impl FnOnce(&Value, &T),
) {
    let id = row["id"].as_str().unwrap();
    let raw = fixture(row["file"].as_str().unwrap());
    let reference = ObjectRef::public(Cid::from_text(row["cid"].as_str().unwrap()).unwrap());
    let compression = match row["compression"].as_str().unwrap() {
        "none" => CompressionCodec::NONE,
        "draft-rle-v1" => CompressionCodec::DRAFT_V1,
        other => panic!("{id}: unexpected compression {other}"),
    };
    let object = decode_object_with_serialization(
        reference.cid(),
        &raw,
        None,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        &BOUNDS,
        DRAFT,
    )
    .expect(id);
    assert_eq!(object.codec_header().compression(), compression, "{id}");
    assert_eq!(object.links(), cids(&row["links"]), "{id}");
    if let Some(expected) = row["entity_hex"].as_str() {
        assert_eq!(hex(object.entity_bytes()), expected, "{id}");
    }

    let readers = &[decoder];
    assert!(matches!(
        decode_entity(&reference, &raw, readers, DURABLE),
        Err(EntityError::Object(
            ObjectError::UnsupportedCidVersion { .. }
        ))
    ));
    let result = decode_entity(&reference, &raw, readers, DRAFT);
    if group == "malformed" {
        assert_step_six_error(row, result.expect_err(id));
        return;
    }
    let value = result.expect(id);
    check(row, &value);
    let encoded = encode_entity(&value, compression, WriteEncryption::None, DRAFT).expect(id);
    assert_eq!(encoded.cid(), reference.cid(), "{id}");
    assert_eq!(encoded.raw_bytes(), raw, "{id}");
    assert!(matches!(
        encode_entity(&value, compression, WriteEncryption::None, DURABLE),
        Err(ObjectError::UnsupportedCidVersion { .. })
    ));
}

#[test]
fn draft_file_v0_bytes_cids_and_step_six_results() {
    let manifest: Value = serde_json::from_slice(&fixture("manifest.json")).unwrap();
    assert_eq!(manifest["format"], "draft-file-v0");
    for schema in [FILE_V1.schema, DATA_V1.schema] {
        assert_eq!(manifest["namespace_uuid"], hex(&schema.namespace_uuid));
        assert_eq!(manifest["schema_version"], schema.schema_version);
    }
    for group in ["valid", "boundary", "malformed"] {
        let rows = manifest[group].as_array().unwrap();
        assert!(!rows.is_empty());
        for row in rows {
            match row["entity_type"].as_str().unwrap() {
                "file" => check_vector(row, group, FILE_V1, check_file),
                "data" => check_vector(row, group, DATA_V1, |row, data| {
                    check_content(row, data.as_bytes())
                }),
                other => panic!("unexpected entity type {other}"),
            }
        }
    }
}

#[test]
fn repeated_parts_recover_x_y_x_from_two_objects_despite_link_order() {
    let raw = fixture("valid/repeated-parts.bin");
    let reference = ObjectRef::public(Cid::from_draft_sha256(&raw));
    let file = decode_entity(&reference, &raw, &[FILE_V1], DRAFT).unwrap();
    let x = fixture("valid/data-x.bin");
    let y = fixture("valid/data-y.bin");
    let x_cid = Cid::from_draft_sha256(&x);
    let y_cid = Cid::from_draft_sha256(&y);
    let envelope = verify_and_decode_envelope(reference.cid(), &raw, &BOUNDS, DRAFT).unwrap();
    assert_eq!(envelope.links(), &[y_cid.clone(), x_cid.clone()]);
    let objects = BTreeMap::from([(x_cid, x), (y_cid, y)]);
    let mut bytes = Vec::new();
    for part in file.parts() {
        let data = part.decode_data(&objects[part.child.cid()], DRAFT).unwrap();
        bytes.extend_from_slice(data.as_bytes());
    }
    assert_eq!(bytes, [[b'X'; 4096], [b'Y'; 4096], [b'X'; 4096]].concat());
}

fn public(entity: &impl EncodeEntity) -> EncodedObject {
    encode_entity(entity, CompressionCodec::NONE, WriteEncryption::None, DRAFT).unwrap()
}

#[test]
fn experimental_cutoffs_require_the_exact_version_and_form() {
    let (dir, manifest) = vectors("draft-file-cutoffs-v0");
    assert_eq!(
        manifest["namespace_uuid"],
        hex(&FILE_V1.schema.namespace_uuid)
    );
    for group in ["valid", "boundary", "malformed"] {
        for row in manifest[group].as_array().unwrap() {
            let id = row["id"].as_str().unwrap();
            let raw = |key: &str| std::fs::read(dir.join(row[key].as_str().unwrap())).expect(id);
            let bytes = raw("file");
            let reference =
                ObjectRef::public(Cid::from_text(row["cid"].as_str().unwrap()).unwrap());
            let envelope =
                verify_and_decode_envelope(reference.cid(), &bytes, &BOUNDS, DRAFT).expect(id);
            assert_eq!(envelope.links(), cids(&row["links"]));
            assert!(matches!(
                File::decode(&reference, &bytes, DRAFT),
                Err(EntityError::UnsupportedSchema { .. })
            ));
            let (schema, other) = match row["schema_version"].as_u64() {
                Some(2) => (FileSchema::Inline1KiB, FileSchema::Inline16KiB),
                Some(3) => (FileSchema::Inline16KiB, FileSchema::Inline1KiB),
                _ => panic!("{id}: unexpected version"),
            };
            assert!(matches!(
                other.decode(&reference, &bytes, DRAFT),
                Err(EntityError::UnsupportedSchema { .. })
            ));
            assert!(matches!(
                schema.decode(&reference, &bytes, DURABLE),
                Err(EntityError::Object(
                    ObjectError::UnsupportedCidVersion { .. }
                ))
            ));
            let decoded = schema.decode(&reference, &bytes, DRAFT);
            if group == "malformed" {
                assert_step_six_error(row, decoded.expect_err(id));
                continue;
            }
            let file = decoded.expect(id);
            assert_eq!(file.byte_len(), row["length"].as_u64().unwrap());
            if let Some(inline) = file.inline_bytes() {
                check_content(row, inline);
                assert!(row["child_file"].is_null());
            } else {
                let [part] = file.parts() else {
                    panic!("{id}: expected one part")
                };
                let data = part.decode_data(&raw("child_file"), DRAFT).expect(id);
                check_content(row, data.as_bytes());
            }
            assert_eq!(public(&file).raw_bytes(), bytes);
        }
    }
}

#[test]
fn writers_refuse_invalid_forms_sizes_and_conflicting_repetitions() {
    let child = ObjectRef::public(Cid::from_draft_sha256(b"part"));
    let part = |length| FilePart {
        length,
        child: child.clone(),
    };
    for error in [
        File::inline(&[0; 4097]).unwrap_err(),
        Data::new(&[]).unwrap_err(),
        Data::new(&vec![0; 1_048_577]).unwrap_err(),
        File::from_parts(vec![]).unwrap_err(),
        File::from_parts(vec![part(4096)]).unwrap_err(),
        File::from_parts(vec![part(4097); 257]).unwrap_err(),
        File::from_parts(vec![part(0)]).unwrap_err(),
        File::from_parts(vec![part(1_048_577)]).unwrap_err(),
        File::from_parts(vec![part(u64::MAX), part(1)]).unwrap_err(),
        File::from_parts(vec![part(4096), part(4095)]).unwrap_err(),
    ] {
        assert!(matches!(error, ObjectError::MalformedEncoding { .. }));
    }
}

#[test]
fn part_reads_verify_the_child_before_checking_its_kind_and_decoded_length() {
    let data = public(&Data::new(&[1; 4097]).unwrap());
    let wrong_kind = public(&File::inline(b"not data").unwrap());
    for child in [&data, &wrong_kind] {
        let file = File::from_parts(vec![FilePart {
            length: 4098,
            child: child.public_ref(),
        }])
        .unwrap();
        let object = public(&file);
        let decoded =
            decode_entity(&object.public_ref(), object.raw_bytes(), &[FILE_V1], DRAFT).unwrap();
        let part = &decoded.parts()[0];
        let damaged = part.decode_data(&[], DRAFT).unwrap_err();
        assert_eq!(damaged.fault_attribution(), FaultAttribution::Peer);
        assert!(matches!(
            damaged,
            EntityError::Object(ObjectError::CidMismatch { .. })
        ));
        let intact = part.decode_data(child.raw_bytes(), DRAFT).unwrap_err();
        assert_eq!(intact.fault_attribution(), FaultAttribution::PostCid);
        assert!(matches!(
            intact,
            EntityError::Object(ObjectError::MalformedEncoding { .. })
        ));
    }
}

#[test]
fn keyed_parts_keep_the_capability_in_the_encrypted_payload() {
    let key = ObjectKey::from_array([0; 32]);
    let encryption = |byte| WriteEncryption::DraftAeadV1 {
        key: &key,
        nonce: [byte; 16],
    };
    let data = Data::new(&[0xff; 2049]).unwrap();
    let child = encode_entity(&data, CompressionCodec::DRAFT_V1, encryption(1), DRAFT).unwrap();
    let part = FilePart {
        length: 2049,
        child: ObjectRef::keyed(child.cid().clone(), key.clone()),
    };
    let file = File::from_parts(vec![part.clone(); 2]).unwrap();
    assert_eq!(
        encode_entity(&file, CompressionCodec::NONE, WriteEncryption::None, DRAFT),
        Err(ObjectError::KeyInPlaintext)
    );
    let encoded = encode_entity(&file, CompressionCodec::NONE, encryption(2), DRAFT).unwrap();
    let reference = ObjectRef::keyed(encoded.cid().clone(), key.clone());
    let decoded = decode_entity(&reference, encoded.raw_bytes(), &[FILE_V1], DRAFT).unwrap();
    assert_eq!(decoded, file);
    assert_eq!(
        decoded.parts()[1]
            .decode_data(child.raw_bytes(), DRAFT)
            .unwrap(),
        data
    );
    for different in [
        child.public_ref(),
        ObjectRef::keyed(child.cid().clone(), ObjectKey::from_array([1; 32])),
    ] {
        assert!(
            File::from_parts(vec![
                part.clone(),
                FilePart {
                    child: different,
                    ..part.clone()
                }
            ])
            .is_err()
        );
    }
    let plain = public(&data);
    let downgrade = FilePart {
        child: ObjectRef::keyed(plain.cid().clone(), key),
        ..part
    };
    assert_eq!(
        downgrade.decode_data(plain.raw_bytes(), DRAFT),
        Err(EntityError::Object(ObjectError::ReferenceCodecMismatch))
    );
}
