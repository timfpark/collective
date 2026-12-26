//! Conformance for the test-only schemas in spec/vectors/draft-entity-v0.

use std::fmt::Write;
use std::path::Path;

use collective_fs::draft::{Decoder, EncodeEntity, decode_entity, encode_entity};
use collective_fs::{EntityError, RequiredRefs, Schema};
use collective_object::{
    Cid, CodecStage, CompressionCodec, EncodedObject, FaultAttribution, FormatPolicy, ObjectBounds,
    ObjectError, ObjectKey, ObjectRef, SerializationCodec, WriteEncryption,
    decode_object_ref_prefix, decode_object_with_serialization, decode_uvarint, encode_envelope,
    encode_object, encode_object_ref_into, encode_object_with_serialization, encode_uvarint,
    verify_and_decode_envelope,
};
use serde_json::Value;

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const BOUNDS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;
const V1: Schema<'static> = Schema {
    namespace_uuid: 0x5e6b60ed_ed0c_434d_bce7_8e81add6932d_u128.to_be_bytes(),
    entity_type: "address",
    schema_version: 1,
};
const V128: Schema<'static> = Schema {
    schema_version: 128,
    ..V1
};
const OTHER: Schema<'static> = Schema {
    namespace_uuid: 0xd830ed34_ae9a_47fd_809e_8a3581d11425_u128.to_be_bytes(),
    ..V1
};
const SHORT: Schema<'static> = Schema {
    entity_type: "a",
    schema_version: 127,
    ..V1
};
const LONG: Schema<'static> = Schema {
    entity_type: "x-012345678901234567890123456789012345678901234567890123456789ab",
    schema_version: u64::MAX,
    ..V1
};

#[derive(Debug, PartialEq, Eq)]
struct Example {
    schema: Schema<'static>,
    children: Vec<ObjectRef>,
}

impl RequiredRefs for Example {
    fn required_refs(&self) -> impl Iterator<Item = &ObjectRef> {
        self.children.iter()
    }
}

impl EncodeEntity for Example {
    fn schema(&self) -> Schema<'_> {
        self.schema
    }

    fn encode_fields(&self, out: &mut Vec<u8>) -> Result<(), ObjectError> {
        if self.children.len() > 3 {
            return Err(ObjectError::MalformedEncoding {
                detail: "too many children",
            });
        }
        if matches!(self.schema, V128 | OTHER) {
            out.push(42);
        }
        encode_uvarint(self.children.len() as u64, out);
        for child in &self.children {
            encode_object_ref_into(child, out);
        }
        Ok(())
    }
}

fn fields<'a>(
    schema: Schema<'static>,
    bytes: &'a [u8],
) -> Result<(Example, &'a [u8]), ObjectError> {
    let bytes = if matches!(schema, V128 | OTHER) {
        bytes
            .strip_prefix(&[42])
            .ok_or(ObjectError::MalformedEncoding {
                detail: "missing marker",
            })?
    } else {
        bytes
    };
    let (count, mut rest) = decode_uvarint(bytes)?;
    if count > 3 {
        return Err(ObjectError::MalformedEncoding {
            detail: "too many children",
        });
    }
    let mut children = Vec::new();
    for _ in 0..count {
        let (child, tail) = decode_object_ref_prefix(rest)?;
        children.push(child);
        rest = tail;
    }
    Ok((Example { schema, children }, rest))
}

const FIRST: Decoder<Example> = Decoder {
    schema: V1,
    decode_fields: |b| fields(V1, b),
};
const READERS: &[Decoder<Example>] = &[
    FIRST,
    Decoder {
        schema: V128,
        decode_fields: |b| fields(V128, b),
    },
    Decoder {
        schema: OTHER,
        decode_fields: |b| fields(OTHER, b),
    },
    Decoder {
        schema: SHORT,
        decode_fields: |b| fields(SHORT, b),
    },
    Decoder {
        schema: LONG,
        decode_fields: |b| fields(LONG, b),
    },
];

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(out, "{byte:02x}").unwrap();
    }
    out
}

fn cids(value: &Value) -> Vec<Cid> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|cid| Cid::from_text(cid.as_str().unwrap()).unwrap())
        .collect()
}

#[test]
fn draft_entity_v0_bytes_cids_and_step_six_results() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/draft-entity-v0");
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["format"], "draft-entity-v0");
    let key = ObjectKey::from_array([0; 32]);
    for group in ["valid", "boundary", "malformed"] {
        let rows = manifest[group].as_array().unwrap();
        assert!(!rows.is_empty());
        for row in rows {
            let id = row["id"].as_str().unwrap();
            let raw = std::fs::read(dir.join(row["file"].as_str().unwrap())).unwrap();
            assert_eq!(row["raw_hex"], hex(&raw), "{id}");
            let cid = Cid::from_text(row["cid"].as_str().unwrap()).unwrap();
            let (reference, encryption) = match row["nonce_byte"].as_u64() {
                Some(byte) => (
                    ObjectRef::keyed(cid.clone(), key.clone()),
                    WriteEncryption::DraftAeadV1 {
                        key: &key,
                        nonce: [byte.try_into().unwrap(); 16],
                    },
                ),
                None => (ObjectRef::public(cid.clone()), WriteEncryption::None),
            };
            let object = decode_object_with_serialization(
                &cid,
                &raw,
                reference.key(),
                SerializationCodec::DRAFT_NAMESPACED_V1,
                &BOUNDS,
                DRAFT,
            )
            .expect(id);
            assert_eq!(object.links(), cids(&row["links"]), "{id}");
            assert_eq!(row["entity_hex"], hex(object.entity_bytes()), "{id}");

            let result = decode_entity(&reference, &raw, READERS, DRAFT);
            if group == "malformed" {
                let error = result.expect_err(id);
                assert_eq!(row["step"], 6);
                assert_eq!(
                    row["fault"],
                    format!("{:?}", error.fault_attribution()),
                    "{id}"
                );
                let kind = match error {
                    EntityError::Object(ObjectError::MalformedEncoding { .. }) => {
                        "MalformedEncoding"
                    }
                    EntityError::Object(ObjectError::KeyInPlaintext) => "KeyInPlaintext",
                    EntityError::Object(ObjectError::LinkMismatch { missing, extra }) => {
                        assert_eq!(missing, cids(&row["missing"]));
                        assert_eq!(extra, cids(&row["extra"]));
                        "LinkMismatch"
                    }
                    other => panic!("{id}: unexpected error {other}"),
                };
                assert_eq!(row["error"], kind, "{id}");
                continue;
            }

            let entity = result.expect(id);
            assert_eq!(row["namespace_uuid"], hex(&entity.schema.namespace_uuid));
            assert_eq!(row["entity_type"], entity.schema.entity_type);
            assert_eq!(row["schema_version"], entity.schema.schema_version);
            let expected = row["required_refs"].as_array().unwrap();
            assert_eq!(entity.children.len(), expected.len());
            for (child, expected) in entity.children.iter().zip(expected) {
                assert_eq!(expected["cid"], child.cid().to_text());
                assert_eq!(expected["keyed"], child.is_keyed());
            }
            let encoded =
                encode_entity(&entity, CompressionCodec::NONE, encryption, DRAFT).expect(id);
            assert_eq!(encoded.cid(), &cid, "{id}");
            assert_eq!(encoded.raw_bytes(), raw, "{id}");
        }
    }
}

fn public(schema: Schema<'static>, children: Vec<ObjectRef>) -> EncodedObject {
    encode_entity(
        &Example { schema, children },
        CompressionCodec::DRAFT_V1,
        WriteEncryption::None,
        DRAFT,
    )
    .unwrap()
}

#[test]
fn mixed_tree_selects_each_schema_independently_and_keeps_old_citations() {
    let original = public(V1, vec![]);
    let newer = public(V128, vec![original.public_ref()]);
    let other = public(OTHER, vec![original.public_ref()]);
    let root = public(
        V1,
        vec![
            original.public_ref(),
            newer.public_ref(),
            other.public_ref(),
        ],
    );
    let old_reader = &[FIRST];
    let parent = decode_entity(&root.public_ref(), root.raw_bytes(), old_reader, DRAFT).unwrap();
    for (reference, (object, schema)) in
        parent
            .children
            .iter()
            .zip([(&original, V1), (&newer, V128), (&other, OTHER)])
    {
        let raw = object.raw_bytes();
        let full = decode_entity(reference, raw, READERS, DRAFT).unwrap();
        assert_eq!(full.schema, schema);
        let old = decode_entity(reference, raw, old_reader, DRAFT);
        if schema == V1 {
            assert_eq!(old, Ok(full));
        } else {
            assert_eq!(
                old,
                Err(EntityError::UnsupportedSchema {
                    cid: object.cid().clone(),
                    namespace_uuid: schema.namespace_uuid,
                    entity_type: "address".to_owned(),
                    schema_version: schema.schema_version,
                })
            );
            let envelope =
                verify_and_decode_envelope(reference.cid(), raw, &BOUNDS, DRAFT).unwrap();
            assert_eq!(envelope.links(), std::slice::from_ref(original.cid()));
            assert_eq!(encode_envelope(&envelope), raw);
        }
    }
    assert_eq!(
        decode_entity(
            &original.public_ref(),
            original.raw_bytes(),
            &[FIRST, FIRST],
            DRAFT
        ),
        Err(EntityError::ConflictingDecoders { schema: V1 })
    );
}

fn with_suffix(suffix: &[u8]) -> EncodedObject {
    let entity = [V1.namespace_uuid.as_slice(), suffix].concat();
    encode_object_with_serialization(
        &[],
        &entity,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &BOUNDS,
        DRAFT,
    )
    .unwrap()
}

#[test]
fn unknown_type_stops_before_fields_but_invalid_prefixes_and_fields_are_malformed() {
    let unknown = with_suffix(b"\x05other\x01");
    let err =
        decode_entity(&unknown.public_ref(), unknown.raw_bytes(), READERS, DRAFT).unwrap_err();
    assert_eq!(err.fault_attribution(), FaultAttribution::PostCid);
    assert_eq!(
        err,
        EntityError::UnsupportedSchema {
            cid: unknown.cid().clone(),
            namespace_uuid: V1.namespace_uuid,
            entity_type: "other".to_owned(),
            schema_version: 1,
        }
    );
    for suffix in [
        b"\0\x01".as_slice(),
        b"\x02a",
        b"\x011\x01",
        b"\x02a_\x01",
        b"\x01\xff\x01",
        b"\x01a\x80",
        b"\x01a\xff\x00",
        b"\x07address\x01\x01\0",
        b"\x07address\x01\x80\0",
        b"\x07address\x80\x01\0",
        &[&[65][..], &[b'a'; 65], &[1]].concat(),
    ] {
        let object = with_suffix(suffix);
        assert!(
            matches!(
                decode_entity(&object.public_ref(), object.raw_bytes(), READERS, DRAFT),
                Err(EntityError::Object(ObjectError::MalformedEncoding { .. }))
            ),
            "{suffix:?}"
        );
    }
    for schema in [
        Schema {
            entity_type: "Address",
            ..V1
        },
        Schema {
            schema_version: 0,
            ..V1
        },
    ] {
        let entity = Example {
            schema,
            children: vec![],
        };
        assert!(matches!(
            encode_entity(
                &entity,
                CompressionCodec::NONE,
                WriteEncryption::None,
                DRAFT
            ),
            Err(ObjectError::MalformedEncoding { .. })
        ));
    }
}

#[test]
fn cid_policy_and_serialization_precede_permissions_and_schema_selection() {
    let object = public(V1, vec![]);
    let raw = object.raw_bytes();
    let reference = object.public_ref();
    let durable = FormatPolicy::DurableOnly;
    assert!(matches!(
        decode_entity(&reference, raw, READERS, durable),
        Err(EntityError::Object(
            ObjectError::UnsupportedCidVersion { .. }
        ))
    ));
    let entity = Example {
        schema: V1,
        children: vec![],
    };
    assert!(matches!(
        encode_entity(
            &entity,
            CompressionCodec::NONE,
            WriteEncryption::None,
            durable
        ),
        Err(ObjectError::UnsupportedCidVersion { .. })
    ));
    let err = decode_entity(&reference, &[0], READERS, DRAFT).unwrap_err();
    assert!(matches!(
        err,
        EntityError::Object(ObjectError::CidMismatch { .. })
    ));
    assert_eq!(err.fault_attribution(), FaultAttribution::Peer);

    let key = ObjectKey::from_array([0; 32]);
    let keyed = ObjectRef::keyed(object.cid().clone(), key.clone());
    assert_eq!(
        decode_entity(&keyed, raw, READERS, DRAFT),
        Err(EntityError::Object(ObjectError::ReferenceCodecMismatch))
    );
    let legacy = encode_object(
        &[],
        &[V1.namespace_uuid.as_slice(), b"\x07address\x01\0"].concat(),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &BOUNDS,
        DRAFT,
    )
    .unwrap();
    let keyed = ObjectRef::keyed(legacy.cid().clone(), key);
    for reference in [legacy.public_ref(), keyed] {
        assert!(matches!(
            decode_entity(&reference, legacy.raw_bytes(), READERS, DRAFT),
            Err(EntityError::Object(ObjectError::UnsupportedCodec {
                stage: CodecStage::Serialization,
                id: 0x81,
                ..
            }))
        ));
    }
}

#[test]
fn keyed_children_need_encryption_and_repeated_capabilities_must_agree() {
    let key = ObjectKey::from_array([0; 32]);
    let child = ObjectRef::keyed(Cid::from_draft_sha256(b"child"), key.clone());
    let mut example = Example {
        schema: V1,
        children: vec![child.clone(), child.clone()],
    };
    assert_eq!(
        encode_entity(
            &example,
            CompressionCodec::NONE,
            WriteEncryption::None,
            DRAFT
        ),
        Err(ObjectError::KeyInPlaintext)
    );
    let encryption = WriteEncryption::DraftAeadV1 {
        key: &key,
        nonce: [3; 16],
    };
    let object = encode_entity(&example, CompressionCodec::NONE, encryption, DRAFT).unwrap();
    let raw = object.raw_bytes();
    assert_eq!(
        decode_entity(&object.public_ref(), raw, READERS, DRAFT),
        Err(EntityError::Object(ObjectError::MissingPermission))
    );
    let reference = ObjectRef::keyed(object.cid().clone(), key.clone());
    assert_eq!(
        decode_entity(&reference, raw, READERS, DRAFT).unwrap(),
        example
    );
    for different in [
        ObjectRef::public(child.cid().clone()),
        ObjectRef::keyed(child.cid().clone(), ObjectKey::from_array([1; 32])),
    ] {
        example.children[1] = different;
        assert!(matches!(
            encode_entity(&example, CompressionCodec::NONE, encryption, DRAFT),
            Err(ObjectError::MalformedEncoding { .. })
        ));
    }
}
