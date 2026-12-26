//! Shared assertions for the namespaced entity conformance suites.

use std::fmt::Write;

use collective_fs::EntityError;
use collective_object::{Cid, ObjectError};
use serde_json::Value;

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
        other => panic!("{id}: unexpected error {other}"),
    };
    assert_eq!(row["error"], kind, "{id}");
}
