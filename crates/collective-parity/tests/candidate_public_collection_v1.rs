//! Offline Ed25519 conformance. The candidate codec remains test-only and
//! receives separate governance and publisher callbacks, not a crypto backend.

extern crate alloc;

#[path = "../../collective-object/tests/support/public_collection/mod.rs"]
pub mod candidate;

use std::collections::{BTreeMap, BTreeSet};

use aws_lc_rs::signature::{ED25519 as PURE_ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use candidate::fixtures::*;
use candidate::verify::{Evidence, Outcome, Reader, Request, Verifier};
use candidate::wire::{Authority, Endorsement, Head, Linkage, Policy};
use candidate::{Key, Signature};
use collective_object::{
    HeadPosition, POLICY_ENDORSEMENT_SIGNING_DOMAIN, SIGNED_HEAD_SIGNING_DOMAIN,
};
use curve25519_dalek::edwards::CompressedEdwardsY;
use curve25519_dalek::scalar::Scalar;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

struct StrictEd25519;

fn canonical_point(bytes: &[u8; 32]) -> bool {
    let encoded = CompressedEdwardsY(*bytes);
    encoded
        .decompress()
        .is_some_and(|point| point.compress() == encoded && !point.is_small_order())
}

fn verify(key: &Key, input: &[u8], signature: &Signature) -> bool {
    let (r, s) = signature.split_at(32);
    canonical_point(key)
        && canonical_point(r.try_into().unwrap())
        && bool::from(Scalar::from_canonical_bytes(s.try_into().unwrap()).is_some())
        && UnparsedPublicKey::new(&PURE_ED25519, key)
            .verify(input, signature)
            .is_ok()
}

impl Verifier for StrictEd25519 {
    fn valid_key(&self, key: &Key) -> bool {
        canonical_point(key)
    }

    fn verify_governance(&self, key: &Key, input: &[u8], signature: &Signature) -> bool {
        input.starts_with(POLICY_ENDORSEMENT_SIGNING_DOMAIN) && verify(key, input, signature)
    }

    fn verify_publisher(&self, key: &Key, input: &[u8], signature: &Signature) -> bool {
        input.starts_with(SIGNED_HEAD_SIGNING_DOMAIN) && verify(key, input, signature)
    }
}

#[test]
fn pure_ed25519_inputs_and_strict_point_checks() {
    for point in curve25519_dalek::constants::EIGHT_TORSION {
        assert!(!canonical_point(point.compress().as_bytes()));
    }
    let manifest = json_file("manifest.json");
    for group in ["valid", "boundary"] {
        for row in manifest[group].as_array().unwrap() {
            if let Some(input) = row.get("transcript_hex") {
                let input = unhex(input);
                for entry in row["signatures"].as_array().unwrap() {
                    let key = unhex(&entry["key"]).try_into().unwrap();
                    let sig = unhex(&entry["signature"]).try_into().unwrap();
                    let governance = StrictEd25519.verify_governance(&key, &input, &sig);
                    let publisher = StrictEd25519.verify_publisher(&key, &input, &sig);
                    assert_eq!(governance, row["kind"] == "endorsement", "{}", row["id"]);
                    assert_eq!(publisher, row["kind"] == "head", "{}", row["id"]);
                }
            }
        }
    }
}

fn position(value: &Value) -> Option<HeadPosition> {
    match value {
        Value::Null => None,
        pair => Some(HeadPosition::new(decimal(&pair[0]), decimal(&pair[1]))),
    }
}

#[test]
fn policy_authority_public_continuity_and_conflicts() {
    let manifest = json_file("manifest.json");
    let mut rows = BTreeMap::new();
    for group in GROUPS {
        for row in manifest[group].as_array().unwrap() {
            let name = row["id"].as_str().unwrap();
            assert!(rows.insert(name, (row, file(row))).is_none(), "{name}");
        }
    }
    for (name, row) in manifest["directories"].as_object().unwrap() {
        assert!(rows.insert(name, (row, file(row))).is_none(), "{name}");
    }
    let raw = |name: &Value| match name {
        Value::Null => None,
        value => Some(rows[value.as_str().unwrap()].1.as_slice()),
    };
    let mut seen = BTreeSet::new();
    let mut evidence: BTreeMap<&str, Evidence> = BTreeMap::new();
    let traces = manifest["traces"].as_array().unwrap();
    assert!(!traces.is_empty());
    for trace in traces {
        let name = trace["id"].as_str().unwrap();
        assert!(seen.insert(name), "{name}");
        let (genesis, bytes) = &rows[trace["genesis"].as_str().unwrap()];
        let reader = Reader::start(id(genesis), bytes, &StrictEd25519);
        if let Some(error) = trace.get("expected_error") {
            let Err(actual) = reader else {
                panic!("{name}: accepted invalid genesis")
            };
            assert_eq!(failure_json(actual), *error, "{name}");
            continue;
        }
        let mut reader = reader.expect(name);
        for (i, step) in trace["steps"].as_array().unwrap().iter().enumerate() {
            let result = if let Some(head) = step.get("head") {
                let request = Request {
                    now: step.get("now").map_or(0, decimal),
                    historical: step.get("historical").is_some_and(|v| v.as_bool().unwrap()),
                    minimum: position(&step["minimum"]),
                };
                reader.head(raw(head).unwrap(), raw(&step["commit"]), request)
            } else {
                reader.policy(
                    decimal(&step["epoch"]),
                    raw(&step["policy"]),
                    raw(&step["certificate"]),
                )
            };
            let actual = match result {
                Ok(outcome) => json!(format!("{outcome:?}")),
                Err(error) => failure_json(error),
            };
            assert_eq!(actual, step["expect"], "{name} step {i}");
        }
        let expected = &trace["final"];
        assert_eq!(reader.epoch(), decimal(&expected["epoch"]), "{name}");
        assert_eq!(reader.floor, position(&expected["floor"]), "{name}");
        let proven = raw(&expected["proven"]).map(|b| Head::decode(b).unwrap().body());
        assert_eq!(reader.proven().map(Head::body), proven, "{name}");
        if let Some(role) = trace["same_evidence"].as_str() {
            let group = match role {
                "head" => reader.heads.remove(&HeadPosition::new(0, 1)).unwrap(),
                "policy" => reader.policies.remove(&1).unwrap(),
                _ => panic!("unknown role {role}"),
            };
            assert_eq!(group.overlapping.len(), trace["overlaps"], "{name}");
            if let Some(other) = evidence.get(role) {
                assert_eq!(&group, other, "{name}");
            } else {
                evidence.insert(role, group);
            }
        }
    }
}

#[test]
fn policy_chain_limit_includes_genesis_across_pages() {
    let manifest = json_file("manifest.json");
    let chain = &manifest["chain"];
    let fixture = |name: &Value| {
        let row = ["valid", "boundary"]
            .into_iter()
            .flat_map(|k| manifest[k].as_array().unwrap())
            .find(|r| r["id"] == *name)
            .unwrap();
        file(row)
    };
    let genesis = fixture(&chain["genesis"]);
    let collection = candidate::collection_id(&genesis);
    let (mut previous, mut next) = Policy::genesis(&collection, &genesis).unwrap();
    let mut reader = Reader::start(collection.clone(), &genesis, &StrictEd25519).unwrap();
    let seed = Sha256::digest(b"candidate-public-collection-v1/fixture/daily");
    let key = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
    let public = key.public_key().as_ref().try_into().unwrap();
    let length = chain["length"].as_u64().unwrap();
    for epoch in 1..length {
        next.epoch = epoch;
        next.linkage = Linkage::Successor {
            collection: collection.clone(),
            previous,
        };
        let object = next.encode().unwrap();
        previous = object.cid().clone();
        let mut certificate = Endorsement {
            authority: Authority {
                collection: collection.clone(),
                epoch,
                policy: previous.clone(),
            },
            signatures: Vec::new(),
        };
        let signature = key.sign(&certificate.transcript());
        certificate
            .signatures
            .push((public, signature.as_ref().try_into().unwrap()));
        let bytes = certificate.encode();
        assert_eq!(
            reader.policy(epoch, Some(object.raw_bytes()), Some(&bytes)),
            Ok(Outcome::Advance)
        );
        if epoch == length - 1 {
            assert_eq!(object.raw_bytes(), fixture(&chain["last"]));
            assert_eq!(bytes, fixture(&chain["endorsement"]));
        }
    }
    assert_eq!(
        failure_json(reader.policy(length, None, None).unwrap_err()),
        chain["first_excess"]
    );
    assert_eq!(reader.epoch(), length - 1);
}
