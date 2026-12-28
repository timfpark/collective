//! Conformance with the independent `draft-namespaced-dag-node-v0` fixtures.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use collective_host::{
    DAG_NODE_V1, DagNode, decode_dag_node_for_ref, decode_dag_node_object,
    encode_dag_node_object_with_format,
};
use collective_object::{
    BoundKind, Cid, CidVersion, CodecStage, CoreFormat, DecodedObject, FormatPolicy, ObjectBounds,
    ObjectError, ObjectKey, ObjectRef, UnsupportedCodecReason, WriteEncryption,
};
use serde_json::Value;

use crate::harness::key_from_byte;

const SUITE: &str = "draft-namespaced-dag-node-v0";
const NEW: CoreFormat = CoreFormat::NamespacedV1;
const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const DURABLE: FormatPolicy = FormatPolicy::DurableOnly;
const REJECT_NEW: ObjectError = ObjectError::UnsupportedCodec {
    stage: CodecStage::Serialization,
    id: 0x82,
    reason: UnsupportedCodecReason::Unknown,
};

fn bytes(value: &Value) -> Vec<u8> {
    let hex = value.as_str().unwrap();
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn cid(value: &Value) -> Cid {
    Cid::from_text(value.as_str().unwrap()).unwrap()
}

fn cids(array: &Value) -> Vec<Cid> {
    array.as_array().unwrap().iter().map(cid).collect()
}

fn reference(row: &Value, key_field: &str) -> ObjectRef {
    let cid = cid(&row["cid"]);
    match row.get(key_field) {
        Some(key) => ObjectRef::keyed(cid, ObjectKey::from_slice(&bytes(key)).unwrap()),
        None => ObjectRef::public(cid),
    }
}

fn logical_node(row: &Value) -> DagNode {
    if let Some(data) = row.get("leaf_hex") {
        return DagNode::leaf(bytes(data));
    }
    let entries = row["entries"].as_array().unwrap();
    // Present the writer with reverse key order, including repeated references.
    DagNode::branch(
        entries
            .iter()
            .rev()
            .map(|entry| (bytes(&entry["key_hex"]), reference(entry, "object_key_hex"))),
    )
}

fn check_failure(row: &Value, error: &ObjectError) {
    let id = row["id"].as_str().unwrap();
    let expected = &row["expected_error"];
    assert_eq!(
        expected["fault_attribution"],
        format!("{:?}", error.fault_attribution()),
        "{id}"
    );
    let (step, variant) = match error {
        ObjectError::CidMismatch {
            expected: requested,
            actual,
        } => {
            assert_eq!(requested, &cid(&row["cid"]));
            assert_eq!(actual, &cid(&expected["actual"]));
            (1, "CidMismatch")
        }
        ObjectError::UnsupportedSchema(schema) => {
            assert_eq!(schema.cid, cid(&row["cid"]));
            assert_eq!(
                schema.namespace_uuid,
                bytes(&expected["namespace_uuid"]).as_slice()
            );
            assert_eq!(expected["entity_type"], schema.entity_type.as_ref());
            assert_eq!(expected["schema_version"], schema.schema_version);
            (6, "UnsupportedSchema")
        }
        ObjectError::LinkMismatch { missing, extra } => {
            assert_eq!(*missing, cids(&expected["missing"]));
            assert_eq!(*extra, cids(&expected["extra"]));
            (6, "LinkMismatch")
        }
        ObjectError::BoundsExceeded {
            kind,
            actual,
            limit,
        } => {
            assert_eq!(expected["kind"], format!("{kind:?}"));
            assert_eq!(expected["actual"], *actual);
            assert_eq!(expected["limit"], *limit);
            (6, "BoundsExceeded")
        }
        ObjectError::MalformedEncoding { .. } => (6, "MalformedEncoding"),
        ObjectError::KeyInPlaintext => (6, "KeyInPlaintext"),
        other => panic!("{id}: unexpected error {other}"),
    };
    assert_eq!(expected["step"], step, "{id}");
    assert_eq!(expected["variant"], variant, "{id}");
}

fn check_writer(
    row: &Value,
    node: &DagNode,
    raw: &[u8],
    decoded: &DecodedObject,
    object_ref: &ObjectRef,
    bounds: &ObjectBounds,
) {
    let id = row["id"].as_str().unwrap();
    let format = match row["serialization"].as_u64() {
        Some(0x81) => CoreFormat::Legacy,
        Some(0x82) => NEW,
        _ => panic!("{id}: unknown serialization"),
    };
    let mode = match object_ref.key() {
        Some(key) => WriteEncryption::DraftAeadV1 {
            key,
            nonce: bytes(&row["nonce_hex"]).try_into().unwrap(),
        },
        None => WriteEncryption::None,
    };
    let write = |mode, bounds: &ObjectBounds, policy| {
        encode_dag_node_object_with_format(
            format,
            node,
            decoded.codec_header().compression(),
            mode,
            bounds,
            policy,
        )
    };
    let encoded = write(mode, bounds, DRAFT).expect(id);
    assert_eq!(encoded.raw_bytes(), raw, "{id}");
    assert_eq!(encoded.cid(), object_ref.cid(), "{id}");
    assert_eq!(node.required_links(), decoded.links(), "{id}");
    assert!(write(mode, bounds, DURABLE).is_err(), "{id}");
    if node.has_keyed_children() {
        assert_eq!(
            write(WriteEncryption::None, bounds, DRAFT),
            Err(ObjectError::KeyInPlaintext)
        );
    }

    let len = decoded.entity_bytes().len();
    let tight = ObjectBounds {
        max_decompressed_bytes: len - 1,
        ..*bounds
    };
    let error = ObjectError::BoundsExceeded {
        kind: BoundKind::DecompressedBytes,
        actual: len,
        limit: len - 1,
    };
    assert_eq!(write(mode, &tight, DRAFT).unwrap_err(), error);
    assert_eq!(
        decode_dag_node_for_ref(NEW, object_ref, raw, &tight, DRAFT).unwrap_err(),
        error
    );
}

#[test]
fn dag_node_bytes_cids_fields_and_faults() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/vectors")
        .join(SUITE);
    let manifest: Value =
        serde_json::from_slice(&fs::read(dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["format"], SUITE);
    assert_eq!(
        DAG_NODE_V1.namespace_uuid,
        bytes(&manifest["namespace_uuid"]).as_slice()
    );
    assert_eq!(manifest["entity_type"], DAG_NODE_V1.entity_type);
    assert_eq!(manifest["schema_version"], DAG_NODE_V1.schema_version);

    for group in ["valid", "boundary", "malformed"] {
        let mut files: BTreeSet<_> = fs::read_dir(dir.join(group))
            .unwrap()
            .map(|f| f.unwrap().path())
            .collect();
        let rows = manifest[group].as_array().unwrap();
        assert!(!rows.is_empty());
        for row in rows {
            let id = row["id"].as_str().unwrap();
            let path = dir.join(row["file"].as_str().unwrap());
            assert!(files.remove(&path), "missing or duplicate vector {id}");
            let raw = fs::read(path).unwrap();
            assert_eq!(raw, bytes(&row["raw_hex"]), "{id}");
            let object_ref = reference(row, "key_hex");
            let mut bounds = ObjectBounds::DRAFT_DEFAULT;
            if let Some(limit) = row.get("max_links") {
                bounds.max_links = limit.as_u64().unwrap().try_into().unwrap();
            }
            let read = |format, r: &ObjectRef, policy| {
                decode_dag_node_for_ref(format, r, &raw, &bounds, policy)
            };
            assert_eq!(
                read(NEW, &object_ref, DURABLE),
                Err(ObjectError::UnsupportedCidVersion {
                    version: CidVersion::DRAFT_V1,
                })
            );
            let result = read(NEW, &object_ref, DRAFT);
            let decoded = if group == "malformed" {
                let error = result.expect_err(id);
                check_failure(row, &error);
                if error.is_peer_fault() {
                    continue;
                }
                NEW.decode_data_root(&object_ref, &raw, &bounds, DRAFT)
                    .expect(id)
            } else {
                let (decoded, node) = result.expect(id);
                let expected = logical_node(row);
                assert_eq!(node, expected, "{id}");
                check_writer(row, &expected, &raw, &decoded, &object_ref, &bounds);
                let wrong = ObjectRef::keyed(object_ref.cid().clone(), key_from_byte(0xff));
                let public = ObjectRef::public(object_ref.cid().clone());
                if object_ref.is_keyed() {
                    assert_eq!(
                        read(NEW, &public, DRAFT),
                        Err(ObjectError::MissingPermission)
                    );
                    assert_eq!(read(NEW, &wrong, DRAFT), Err(ObjectError::DecryptionFailed));
                } else {
                    assert_eq!(
                        read(NEW, &wrong, DRAFT),
                        Err(ObjectError::ReferenceCodecMismatch)
                    );
                }
                if row["serialization"] == 0x82 {
                    assert_eq!(read(CoreFormat::Legacy, &public, DRAFT), Err(REJECT_NEW));
                } else {
                    assert_eq!(read(CoreFormat::Legacy, &public, DRAFT).unwrap().1, node);
                }
                decoded
            };
            assert_eq!(Cid::from_draft_sha256(&raw), *object_ref.cid(), "{id}");
            assert_eq!(decoded.entity_bytes(), bytes(&row["entity_hex"]), "{id}");
            assert_eq!(decoded.links(), cids(&row["links"]), "{id}");
            assert_eq!(
                row["serialization"],
                decoded.codec_header().serialization().as_u8()
            );
            assert_eq!(
                row["compression"],
                decoded.codec_header().compression().as_u8()
            );
            if row["serialization"] == 0x82 {
                assert_eq!(
                    decode_dag_node_object(&decoded, &bounds, DRAFT),
                    Err(REJECT_NEW),
                    "{id}"
                );
            }
        }
        assert!(files.is_empty(), "unlisted fixtures: {files:?}");
    }
}
