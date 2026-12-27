//! Shared checks for namespaced entity conformance suites.

use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use collective_fs::EntityError;
use collective_object::{
    Cid, FormatPolicy, ObjectBounds, ObjectError, ObjectKey, ObjectRef, SerializationCodec,
    WriteEncryption, decode_object_with_serialization,
};
use serde_json::Value;

#[allow(dead_code)]
pub const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
#[allow(dead_code)]
pub const BOUNDS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;

#[allow(dead_code)]
pub fn ready<F: Future>(future: F) -> F::Output {
    let Poll::Ready(result) = pin!(future).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("in-memory lookup blocked");
    };
    result
}

pub fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(out, "{byte:02x}").unwrap();
    }
    out
}

pub fn cids(value: &Value) -> Vec<Cid> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|cid| Cid::from_text(cid.as_str().unwrap()).unwrap())
        .collect()
}

#[allow(dead_code)]
pub fn vectors(format: &str) -> (PathBuf, Value) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/vectors")
        .join(format);
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["format"], format);
    (dir, manifest)
}

#[allow(dead_code)]
pub fn read_vector<'a>(
    dir: &Path,
    row: &Value,
    key: &'a ObjectKey,
) -> (ObjectRef, Vec<u8>, WriteEncryption<'a>) {
    let id = row["id"].as_str().unwrap();
    let raw = std::fs::read(dir.join(row["file"].as_str().unwrap())).unwrap();
    assert_eq!(row["raw_hex"], hex(&raw), "{id}");
    let cid = Cid::from_text(row["cid"].as_str().unwrap()).unwrap();
    let (reference, encryption) = match row["nonce_byte"].as_u64() {
        Some(byte) => (
            ObjectRef::keyed(cid, key.clone()),
            WriteEncryption::DraftAeadV1 {
                key,
                nonce: [byte.try_into().unwrap(); 16],
            },
        ),
        None => (ObjectRef::public(cid), WriteEncryption::None),
    };
    let object = decode_object_with_serialization(
        reference.cid(),
        &raw,
        reference.key(),
        SerializationCodec::DRAFT_NAMESPACED_V1,
        &BOUNDS,
        DRAFT,
    )
    .expect(id);
    assert_eq!(object.links(), cids(&row["links"]), "{id}");
    assert_eq!(row["entity_hex"], hex(object.entity_bytes()), "{id}");
    (reference, raw, encryption)
}

pub fn assert_step_six_error(row: &Value, error: EntityError) {
    let id = row["id"].as_str().unwrap();
    assert_eq!(row["step"], 6, "{id}");
    assert_eq!(
        row["fault"],
        format!("{:?}", error.fault_attribution()),
        "{id}"
    );
    let kind = match error {
        EntityError::Object(ObjectError::MalformedEncoding { .. }) => "MalformedEncoding",
        EntityError::Object(ObjectError::KeyInPlaintext) => "KeyInPlaintext",
        EntityError::Object(ObjectError::LinkMismatch { missing, extra }) => {
            assert_eq!(missing, cids(&row["missing"]), "{id}");
            assert_eq!(extra, cids(&row["extra"]), "{id}");
            "LinkMismatch"
        }
        EntityError::UnsupportedSchema {
            cid,
            namespace_uuid,
            entity_type,
            schema_version,
        } => {
            assert_eq!(row["cid"], cid.to_text(), "{id}");
            assert_eq!(row["namespace_uuid"], hex(&namespace_uuid), "{id}");
            assert_eq!(row["entity_type"], entity_type, "{id}");
            assert_eq!(row["schema_version"], schema_version, "{id}");
            "UnsupportedSchema"
        }
        other => panic!("{id}: unexpected error {other}"),
    };
    assert_eq!(row["error"], kind, "{id}");
}
