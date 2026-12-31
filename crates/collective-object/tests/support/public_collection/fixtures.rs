//! The same checked-in files feed the no_std codec and the IO test's real
//! signature callbacks. No test creates, signs or updates fixture files.

use super::verify::Failure;
use super::*;
use alloc::format;
use alloc::string::ToString;
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};

pub const SUITE: &str = "candidate-public-collection-v1";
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
    CollectionId::from_text(row["collection_id"].as_str().unwrap()).unwrap()
}

fn schema_json(schema: &PolicySchema) -> Value {
    let schema = schema.as_schema();
    json!({
        "namespace_uuid":format!("{:032x}", u128::from_be_bytes(schema.namespace_uuid)),
        "type":schema.entity_type, "version":schema.schema_version.to_string()
    })
}

pub fn failure_json(failure: Failure<'_>) -> Value {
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
    result["step"] = json!(failure.0);
    result["fault"] = json!(failure.fault());
    result
}
