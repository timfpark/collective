//! Offline byte conformance only. No connection, product adapter or TLS evidence.

mod certificate;
mod contact;
#[path = "../support/ed25519.rs"]
mod ed25519;
mod exchange;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::fs;
use std::path::Path;
use std::sync::OnceLock;

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use contact::Record;
use serde_json::Value;
use sha2::{Digest, Sha256};

const FORMAT: &str = "candidate-loopback-v1";
const ALPN: &str = "collective-loopback/1";
const MANIFEST_SHA256: &str = "8b1cec977c09c8a81f5f88d97eb90b477228b99d4e77e11a5ff25637429eb24c";
type Key = [u8; 32];
type Binaries = BTreeMap<String, Vec<u8>>;

fn hash(parts: &[&[u8]]) -> [u8; 32] {
    let mut digest = Sha256::new();
    for part in parts {
        digest.update(part);
    }
    digest.finalize().into()
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(2 * bytes.len());
    for byte in bytes {
        write!(out, "{byte:02x}").unwrap();
    }
    out
}

fn sample(label: &str) -> [u8; 32] {
    hash(&[b"candidate-loopback-v1/example/", label.as_bytes()])
}

fn example_key(label: &str) -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&sample(label)).unwrap()
}

fn public_key(signer: &Ed25519KeyPair) -> Key {
    signer.public_key().as_ref().try_into().unwrap()
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

fn binaries<'a>(dir: &Path, entries: impl Iterator<Item = (&'a str, &'a Value)>) -> Binaries {
    let mut files = BTreeMap::new();
    for (id, encoded) in entries {
        let raw = fs::read(dir.join(format!("{id}.bin"))).expect(id);
        let expected = if let Some(parts) = encoded.as_array() {
            let [prefix, tail] = parts.as_slice() else {
                panic!("bad hex expansion for {id}")
            };
            let count = usize::try_from(tail["count"].as_u64().unwrap()).unwrap();
            format!("{}{}", text(prefix), text(&tail["repeat"]).repeat(count))
        } else {
            text(encoded).to_owned()
        };
        assert!(hex(&raw) == expected, "{id}: binary differs from hex");
        assert!(files.insert(id.to_owned(), raw).is_none(), "{id}");
    }
    let binary_count = fs::read_dir(dir)
        .unwrap()
        .filter(|item| {
            item.as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "bin")
        })
        .count();
    assert_eq!(binary_count, files.len());
    files
}

struct Examples {
    manifest: Value,
    records: Binaries,
    leaves: Binaries,
    frames: Binaries,
    valid: BTreeMap<String, Record>,
}

fn examples() -> &'static Examples {
    static DATA: OnceLock<Examples> = OnceLock::new();
    DATA.get_or_init(|| {
        let spec = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../spec");
        let dir = spec.join("vectors").join(FORMAT);
        let raw = fs::read(dir.join("manifest.json")).unwrap();
        assert_eq!(hex(&hash(&[&raw])), MANIFEST_SHA256);
        let manifest: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(manifest["format"], FORMAT);
        assert_eq!(manifest["version"], 1);
        assert_eq!(manifest["status"], "unqualified");
        assert_eq!(manifest["alpn"], ALPN);
        let document = fs::read(spec.join(format!("formats/{FORMAT}.md"))).unwrap();
        assert_eq!(manifest["spec_sha256"], hex(&hash(&[&document])));
        let load = |group: &str| {
            let rows = manifest[group].as_array().unwrap();
            binaries(
                &dir.join(group),
                rows.iter().map(|row| (text(&row["id"]), &row["raw_hex"])),
            )
        };
        let records = load("records");
        let leaves = load("leaves");
        let frames = binaries(
            &dir.join("frames"),
            manifest["frames"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(id, hex)| (id.as_str(), hex)),
        );
        let mut valid = BTreeMap::new();
        for row in manifest["records"].as_array().unwrap() {
            let id = text(&row["id"]);
            let result = Record::read(&records[id], row["now"].as_u64().unwrap());
            assert_eq!(
                result.as_ref().err().copied().unwrap_or("Valid"),
                row["expect"],
                "{id}"
            );
            if let Ok(record) = result {
                valid.insert(id.to_owned(), record);
            }
        }
        Examples {
            manifest,
            records,
            leaves,
            frames,
            valid,
        }
    })
}

#[test]
fn records_and_certificates_round_trip_exactly() {
    let data = examples();
    for row in data.manifest["records"].as_array().unwrap() {
        let id = text(&row["id"]);
        if let Some(record) = data.valid.get(id) {
            assert!(record.fields() == row["fields"], "{id}: decoded fields");
            let owner = example_key(&format!("owner/{}", text(&row["owner"])));
            let credential = if id == "reuse" { "one" } else { id };
            let (raw, leaf) = record.encode(&owner, credential);
            assert!(data.records[id] == raw, "{id}: signed record");
            if let Some(leaf) = leaf {
                assert!(data.leaves[id] == leaf, "{id}: issued leaf");
            }
        }
    }
    for row in data.manifest["leaves"].as_array().unwrap() {
        let id = text(&row["id"]);
        let contact = &data.valid[text(&row["record"])];
        let result = contact.check_leaf(&data.leaves[id]);
        assert_eq!(result.err().unwrap_or("Valid"), row["expect"], "{id}");
    }
}

#[test]
fn history_decisions_and_active_routes() {
    let data = examples();
    for trace in data.manifest["histories"].as_array().unwrap() {
        let mut history = contact::History::default();
        for (i, step) in trace["steps"].as_array().unwrap().iter().enumerate() {
            let id = text(&trace["id"]);
            let raw = &data.records[text(&step["record"])];
            let result = history.apply(raw, step["now"].as_u64());
            assert_eq!(result, step["expect"], "{id} step {i}");
            let active = step["active"]
                .as_str()
                .map(|name| data.valid[name].identity());
            assert!(history.active() == active, "{id} step {i}: active route");
        }
    }
}

#[test]
fn reproduce_signing_inputs_and_all_four_frames() {
    let data = examples();
    for (name, exchange) in data.manifest["exchanges"].as_object().unwrap() {
        let record = text(&exchange["record"]);
        let row = data.manifest["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == record)
            .unwrap();
        let signer = example_key(&format!("owner/{}", text(&row["owner"])));
        exchange::rebuild(data, name, exchange, &signer);
    }
}

#[test]
fn session_observations_stop_at_the_first_failed_gate() {
    let data = examples();
    let mut ids = BTreeSet::new();
    for row in data.manifest["sessions"].as_array().unwrap() {
        let id = text(&row["id"]);
        assert!(ids.insert(id), "{id}");
        let outcome = exchange::check(data, row);
        assert_eq!(
            outcome.err().as_deref().unwrap_or("http.ready"),
            row["expect"],
            "{id}"
        );
    }
}
