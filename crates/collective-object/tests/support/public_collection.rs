//! Shared vector loading and diagnostics for the object and parity suites.

use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;
use collective_object::public_collection::{Error, Failure, Step, decode_collection_text};
use collective_object::{Cid, CollectionId, FormatPolicy::DurableOnly, PolicySchema};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};

pub const SUITE: &str = "public-collection-v1";
pub const GROUPS: [&str; 4] = ["valid", "boundary", "contextual", "malformed"];

pub fn directory() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/vectors")
        .join(SUITE)
}

pub fn json_file(file: &str) -> Value {
    serde_json::from_slice(&fs::read(directory().join(file)).expect(file)).expect(file)
}

pub fn file(row: &Value) -> Vec<u8> {
    let file = row["file"].as_str().unwrap();
    fs::read(directory().join(file)).expect(file)
}

pub fn decimal(value: &Value) -> u64 {
    value.as_str().unwrap().parse().unwrap()
}

pub fn unhex(value: &Value) -> Vec<u8> {
    if let Some(parts) = value.as_array() {
        let mut out = Vec::new();
        for part in parts {
            if let Some(count) = part["count"].as_u64() {
                out.extend(unhex(&part["repeat"]).repeat(usize::try_from(count).unwrap()));
            } else {
                out.extend(unhex(part));
            }
        }
        return out;
    }
    let hex = value.as_str().unwrap();
    assert!(hex.len().is_multiple_of(2));
    assert!(hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

pub fn id(row: &Value) -> CollectionId {
    decode_collection_text(row["collection_id"].as_str().unwrap(), DurableOnly).unwrap()
}

fn schema_json(schema: &PolicySchema) -> Value {
    let schema = schema.as_schema();
    json!({
        "namespace_uuid":format!("{:032x}", u128::from_be_bytes(schema.namespace_uuid)),
        "type":schema.entity_type, "version":schema.schema_version.to_string()
    })
}

pub fn failure_json(failure: Failure) -> Value {
    let mut result = match &failure.1 {
        Error::UnsupportedSchema(actual) => {
            json!({"code":"UnsupportedSchema","actual":schema_json(actual)})
        }
        Error::NonCanonicalSchema { expected, actual } => json!({
            "code":"NonCanonicalSchema","expected":schema_json(expected),"actual":schema_json(actual)
        }),
        Error::LinkMismatch { missing, extra } => json!({
            "code":"LinkMismatch","missing":missing.iter().map(Cid::to_text).collect::<Vec<_>>(),
            "extra":extra.iter().map(Cid::to_text).collect::<Vec<_>>()
        }),
        error => json!({"code":format!("{error:?}")}),
    };
    result["step"] = match failure.0 {
        Step::CollectionId => json!("collection_id"),
        Step::CollectionText => json!("collection_text"),
        other => json!(format!("{other:?}").to_ascii_lowercase()),
    };
    result["fault"] = json!(format!("{:?}", failure.fault()));
    result
}
