//! Replay the frozen proofs through the no_std library. Independently check
//! the signature inputs with AWS-LC and expand the synthetic long chain.

extern crate alloc;

#[path = "../../collective-object/tests/support/public_collection.rs"]
mod fixtures;

use std::collections::{BTreeMap, BTreeSet};

use aws_lc_rs::signature::{ED25519 as PURE_ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use collective_object::public_collection::{
    Authority, Endorsement, Error, Evidence, Failure, Fault, Head, Key, Linkage, Outcome, Policy,
    Reader, Request, Signature, Step, collection_id,
};
use collective_object::{
    Cid, CidVersion, CommitBounds, FormatPolicy::DurableOnly, HashAlgorithm, HeadPosition,
    ObjectBounds, POLICY_ENDORSEMENT_SIGNING_DOMAIN, SIGNED_HEAD_SIGNING_DOMAIN,
    decode_commit_object,
};
use curve25519_dalek::edwards::CompressedEdwardsY;
use curve25519_dalek::scalar::Scalar;
use fixtures::*;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const PROOF_BYTES: usize = 64 * 1024 * 1024;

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

#[test]
fn pure_ed25519_inputs_and_strict_point_checks() {
    for point in curve25519_dalek::constants::EIGHT_TORSION {
        assert!(!canonical_point(point.compress().as_bytes()));
    }
    let manifest = json_file("manifest.json");
    for group in ["valid", "boundary", "contextual"] {
        for row in manifest[group].as_array().unwrap() {
            if let Some(input) = row.get("transcript_hex") {
                let input = unhex(input);
                let name = row["id"].as_str().unwrap();
                let domain = match row["kind"].as_str().unwrap() {
                    "endorsement" => POLICY_ENDORSEMENT_SIGNING_DOMAIN,
                    "head" => SIGNED_HEAD_SIGNING_DOMAIN,
                    other => panic!("unexpected signed record {other}"),
                };
                assert!(input.starts_with(domain), "{name}");
                for (index, entry) in row["signatures"].as_array().unwrap().iter().enumerate() {
                    let key = unhex(&entry["key"]).try_into().unwrap();
                    let sig = unhex(&entry["signature"]).try_into().unwrap();
                    assert_eq!(
                        verify(&key, &input, &sig),
                        manifest["invalid_signatures"][name] != index,
                        "{name} signature {index}"
                    );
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
        let reader = Reader::start(id(genesis), bytes, PROOF_BYTES, DurableOnly);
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
        assert_eq!(reader.floor(), position(&expected["floor"]), "{name}");
        let proven = expected["proven"]
            .as_str()
            .map(|id| unhex(&rows[id].0["body_hex"]));
        assert_eq!(
            reader.proven().map(|h| h.body(DurableOnly).unwrap()),
            proven,
            "{name}"
        );
        if let Some(role) = trace["same_evidence"].as_str() {
            let group = match role {
                "head" => reader.head_evidence(HeadPosition::new(0, 1)).unwrap(),
                "policy" => reader.policy_evidence(1).unwrap(),
                _ => panic!("unknown role {role}"),
            };
            assert_eq!(group.overlapping.len(), trace["overlaps"], "{name}");
            let mut expected = BTreeMap::<Vec<u8>, BTreeMap<Key, Signature>>::new();
            for step in trace["steps"].as_array().unwrap() {
                let (input, field) = if role == "head" {
                    (&step["head"], "body_hex")
                } else {
                    (&step["certificate"], "policy_cid")
                };
                let row = rows[input.as_str().unwrap()].0;
                let votes = expected.entry(unhex(&row[field])).or_default();
                for signature in row["signatures"].as_array().unwrap() {
                    votes.insert(
                        unhex(&signature["key"]).try_into().unwrap(),
                        unhex(&signature["signature"]).try_into().unwrap(),
                    );
                }
            }
            assert_eq!(group.bodies, expected, "{name}");
            if let Some(other) = evidence.get(role) {
                assert_eq!(group, other, "{name}");
            } else {
                evidence.insert(role, group.clone());
            }
        }
    }
}

#[test]
fn signed_target_needs_a_supported_root_but_history_can_still_frame_it() {
    let manifest = json_file("manifest.json");
    let row = |name: &str| {
        manifest["valid"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["id"] == name)
            .unwrap()
    };
    let p1 = row("p1");
    let root = p1["data_root"].as_str().unwrap();
    let foreign = format!("02{}", &root[2..]);
    let raw = unhex(&json!(
        p1["raw_hex"].as_str().unwrap().replace(root, &foreign)
    ));
    let cid = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, &raw).unwrap();
    let (_, commit) = decode_commit_object(
        &cid,
        &raw,
        None,
        &ObjectBounds::PUBLIC_V1,
        &CommitBounds::PUBLIC_V1,
        DurableOnly,
    )
    .unwrap();
    assert_eq!(commit.data_root().cid().to_text(), foreign);

    let mut head = Head::decode(&file(row("h1")), DurableOnly).unwrap();
    head.target = cid;
    let seed = Sha256::digest(b"public-collection-v1/fixture/publisher");
    let key = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
    let signature = key.sign(&head.transcript(DurableOnly).unwrap());
    head.signatures[0].1 = signature.as_ref().try_into().unwrap();
    let genesis = row("genesis");
    let mut reader = Reader::start(id(genesis), &file(genesis), PROOF_BYTES, DurableOnly).unwrap();
    let request = Request {
        now: 0,
        historical: false,
        minimum: None,
    };
    let error = reader
        .head(&head.encode(DurableOnly).unwrap(), Some(&raw), request)
        .unwrap_err();
    assert_eq!(error, Failure(Step::Target, Error::UnsupportedFormat));
    assert_eq!(error.fault(), Fault::PostCid);
    assert_eq!(reader.floor(), Some(head.position()));
    assert!(reader.proven().is_none());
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
    let collection = collection_id(&genesis, DurableOnly).unwrap();
    let (mut previous, mut next) =
        Policy::decode_genesis(&collection, &genesis, DurableOnly).unwrap();
    let mut reader = Reader::start(collection.clone(), &genesis, PROOF_BYTES, DurableOnly).unwrap();
    let seed = Sha256::digest(b"public-collection-v1/fixture/daily");
    let key = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
    let public = key.public_key().as_ref().try_into().unwrap();
    let length = chain["length"].as_u64().unwrap();
    for epoch in 1..length {
        next.epoch = epoch;
        next.linkage = Linkage::Successor {
            collection: collection.clone(),
            previous,
        };
        let object = next.encode(DurableOnly).unwrap();
        previous = object.cid().clone();
        let mut certificate = Endorsement {
            authority: Authority {
                collection: collection.clone(),
                epoch,
                policy: previous.clone(),
            },
            signatures: Vec::new(),
        };
        let signature = key.sign(&certificate.transcript(DurableOnly).unwrap());
        certificate
            .signatures
            .push((public, signature.as_ref().try_into().unwrap()));
        let bytes = certificate.encode(DurableOnly).unwrap();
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
