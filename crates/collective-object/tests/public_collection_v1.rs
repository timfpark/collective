//! Frozen public-collection-v1 wire conformance and profile isolation.

#![no_std]

extern crate alloc;
extern crate std;

#[path = "support/public_collection.rs"]
mod fixtures;

use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;
use collective_object::public_collection::*;
use collective_object::{
    Cid, CidVersion, CollectionBounds, Commit, CommitBounds, CommitParentRef, CompressionCodec,
    FormatPolicy::{AllowDraft, DurableOnly},
    HashAlgorithm, HeadHash, HeadPosition, HistoryIndex, ObjectBounds, ObjectError, ObjectRef,
    PolicySchema, Schema, WriteEncryption, decode_commit_object, decode_history_index_object,
    decode_object, decode_policy_endorsement, decode_policy_record_payload, decode_signed_head,
    encode_commit_object, encode_envelope_with_policy, encode_history_index_object, is_durable_id,
    verify_and_decode_envelope,
};
use fixtures::*;
use serde_json::{Value, json};
use std::fs;

const OBJECT: ObjectBounds = ObjectBounds::PUBLIC_V1;
const HISTORY: CommitBounds = CommitBounds::PUBLIC_V1;

fn cid(value: &Value) -> Cid {
    Cid::from_text_with_policy(value.as_str().unwrap(), DurableOnly).unwrap()
}

fn cids(value: &Value) -> Vec<Cid> {
    value.as_array().unwrap().iter().map(cid).collect()
}

fn octets<const N: usize>(v: &Value) -> [u8; N] {
    unhex(v).try_into().expect("fixed-length input")
}

fn optional<T>(row: &Value, field: &str, read: impl FnOnce(&Value) -> T) -> Option<T> {
    match row.get(field).expect(field) {
        Value::Null => None,
        value => Some(read(value)),
    }
}

fn quorum(value: &Value) -> Quorum {
    Quorum {
        threshold: value["threshold"].as_u64().unwrap(),
        keys: value["keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(octets)
            .collect(),
    }
}

fn logical_policy(row: &Value) -> Policy {
    let epoch = decimal(&row["policy_seq"]);
    let linkage = if epoch == 0 {
        assert_eq!(row["genesis_cid_format"], "0101");
        Linkage::Genesis(octets(&row["genesis_salt"]))
    } else {
        Linkage::Successor {
            collection: id(row),
            previous: cid(&row["prev_policy_cid"]),
        }
    };
    let pin = &row["next_policy_format"];
    Policy {
        epoch,
        linkage,
        next_format: octets(&pin["ids"]),
        next_schema: PolicySchema::new(Schema {
            namespace_uuid: octets(&pin["namespace_uuid"]),
            entity_type: pin["type"].as_str().unwrap(),
            schema_version: decimal(&pin["version"]),
        })
        .unwrap(),
        governance: quorum(&row["governance"]),
        publishers: quorum(&row["publishers"]),
        minimum: decimal(&row["min_head_seq"]),
    }
}

fn authority(row: &Value) -> Authority {
    Authority {
        collection: id(row),
        epoch: decimal(&row["policy_seq"]),
        policy: cid(&row["policy_cid"]),
    }
}

fn signatures(row: &Value) -> Signatures {
    row["signatures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (octets(&v["key"]), octets(&v["signature"])))
        .collect()
}

fn logical_head(row: &Value) -> Head {
    Head {
        authority: authority(row),
        seq: decimal(&row["seq"]),
        publication_number: decimal(&row["publication_number"]),
        target: cid(&row["target_cid"]),
        previous: optional(row, "prev_head_hash", |v| {
            HeadHash::from_canonical_bytes(&unhex(v)).unwrap()
        }),
        history_index: optional(row, "history_index", cid),
        issued_at: optional(row, "issued_at", decimal),
        valid_until: optional(row, "valid_until", decimal),
        signatures: signatures(row),
    }
}

fn check_wire(row: &Value, raw: &[u8]) -> Result<()> {
    let name = row["id"].as_str().unwrap();
    match row["kind"].as_str().unwrap() {
        "collection_id" | "collection_text" => {
            let parsed = if row["kind"] == "collection_id" {
                decode_collection_id(raw, DurableOnly)?
            } else {
                decode_collection_text(
                    core::str::from_utf8(raw).map_err(|_| Error::MalformedEncoding)?,
                    DurableOnly,
                )?
            };
            assert_eq!(parsed, id(row), "{name}");
            assert_eq!(parsed.to_text(), row["collection_id"], "{name}");
            assert_eq!(parsed, collection_id(&fixture("genesis"), DurableOnly)?);
        }
        "genesis" | "policy" => {
            let expected = cid(&row["cid"]);
            let decoded = if row["kind"] == "genesis" {
                let (derived, policy) = Policy::decode_genesis(&id(row), raw, DurableOnly)?;
                assert_eq!(derived, expected, "{name}");
                policy
            } else {
                Policy::decode_successor(&expected, raw, DurableOnly)?
            };
            let logical = logical_policy(row);
            assert_eq!(logical, decoded, "{name}");
            for value in [logical, decoded] {
                let encoded = value.encode(DurableOnly)?;
                assert_eq!(encoded.cid(), &expected, "{name}");
                assert_eq!(encoded.raw_bytes(), raw, "{name}");
            }
        }
        "endorsement" => {
            let decoded = Endorsement::decode(raw, DurableOnly)?;
            let logical = Endorsement {
                authority: authority(row),
                signatures: signatures(row),
            };
            assert_eq!(logical, decoded, "{name}");
            assert_eq!(
                decoded.transcript(DurableOnly)?,
                unhex(&row["transcript_hex"]),
                "{name}"
            );
            assert_eq!(logical.encode(DurableOnly)?, raw, "{name}");
            assert_eq!(decoded.encode(DurableOnly)?, raw, "{name}");
        }
        "head" => {
            let decoded = Head::decode(raw, DurableOnly)?;
            let logical = logical_head(row);
            assert_eq!(logical, decoded, "{name}");
            assert_eq!(logical.encode(DurableOnly)?, raw, "{name}");
            assert_eq!(decoded.encode(DurableOnly)?, raw, "{name}");
            let body = unhex(&row["body_hex"]);
            assert_eq!(&raw[9..9 + body.len()], body, "{name}");
            assert_eq!(decoded.body(DurableOnly)?, body, "{name}");
            assert_eq!(
                decoded.transcript(DurableOnly)?,
                unhex(&row["transcript_hex"]),
                "{name}"
            );
            assert_eq!(
                decoded.hash(DurableOnly)?.as_canonical_bytes(),
                unhex(&row["head_hash"]),
                "{name}"
            );
        }
        "commit" => {
            let (_, decoded) =
                decode_commit_object(&cid(&row["cid"]), raw, None, &OBJECT, &HISTORY, DurableOnly)?;
            assert_eq!(row.get("committed_at"), Some(&Value::Null));
            assert_eq!(row.get("author"), Some(&Value::Null));
            let logical = Commit::new(
                ObjectRef::public(cid(&row["data_root"])),
                cids(&row["parents"])
                    .into_iter()
                    .map(CommitParentRef::bare)
                    .collect(),
                None,
                row["message"].as_str().unwrap(),
                None,
                &HISTORY,
            )?;
            assert_eq!(logical, decoded, "{name}");
            for commit in [logical, decoded] {
                let encoded = encode_commit_object(
                    &commit,
                    CompressionCodec::NONE,
                    WriteEncryption::None,
                    &OBJECT,
                    &HISTORY,
                    DurableOnly,
                )?;
                assert_eq!(encoded.raw_bytes(), raw, "{name}");
            }
        }
        "history_index" => {
            let (_, decoded) = decode_history_index_object(
                &cid(&row["cid"]),
                raw,
                &OBJECT,
                &HISTORY,
                DurableOnly,
            )?;
            let logical = HistoryIndex::new(
                cids(&row["entries"]),
                optional(row, "prev_index", cid),
                &HISTORY,
            )?;
            assert_eq!(logical, decoded, "{name}");
            for page in [logical, decoded] {
                let encoded = encode_history_index_object(
                    &page,
                    CompressionCodec::NONE,
                    &OBJECT,
                    &HISTORY,
                    DurableOnly,
                )?;
                assert_eq!(encoded.raw_bytes(), raw, "{name}");
            }
        }
        other => panic!("unknown vector operation {other}"),
    }
    Ok(())
}

#[test]
fn exact_bytes_fields_links_transcripts_and_first_failures() {
    let manifest = json_file("manifest.json");
    assert_eq!(manifest["format"], SUITE);
    assert_eq!(manifest["status"], "frozen");
    assert_eq!(manifest["table_version"], 1);
    assert_eq!(manifest["bindings"], "bindings.json");
    assert_eq!(
        manifest["bounds"],
        json!({
            "max_governance_keys":MAX_KEYS,"max_publisher_keys":MAX_KEYS,
            "max_public_key_bytes":MAX_KEY_BYTES,"max_signature_bytes":MAX_SIG_BYTES,
            "max_policy_chain_len":MAX_CHAIN,"max_endorsement_bytes":MAX_RECORD,"max_signed_head_bytes":MAX_RECORD
        })
    );
    for row in manifest["directories"].as_object().unwrap().values() {
        verify_and_decode_envelope(&cid(&row["cid"]), &file(row), &OBJECT, DurableOnly).unwrap();
    }
    let mut ids = BTreeSet::new();
    for group in GROUPS {
        let rows = manifest[group].as_array().unwrap();
        assert!(!rows.is_empty());
        let mut files = BTreeSet::new();
        for row in rows {
            let name = row["id"].as_str().unwrap();
            assert!(ids.insert(name), "{name}");
            assert_eq!(row["file"], format!("{group}/{name}.bin"));
            files.insert(format!("{name}.bin"));
            let raw = file(row);
            assert!(raw == unhex(&row["raw_hex"]), "{name} raw_hex");
            let result = check_wire(row, &raw);
            if let Some(value) = row.get("cid") {
                let computed =
                    Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, &raw).unwrap();
                assert_eq!(
                    computed != cid(value),
                    row["expected_error"]["code"] == "CidMismatch",
                    "{name}"
                );
            }
            if group == "malformed" {
                let step = match row["kind"].as_str().unwrap() {
                    "collection_id" => Step::CollectionId,
                    "collection_text" => Step::CollectionText,
                    "genesis" => Step::Genesis,
                    "policy" => Step::Policy,
                    "endorsement" => Step::Endorsement,
                    "head" => Step::Head,
                    other => panic!("unknown operation {other}"),
                };
                let error = result.expect_err(name);
                assert_eq!(
                    failure_json(Failure(step, error)),
                    row["expected_error"],
                    "{name}"
                );
            } else {
                result.expect(name);
                if let Some(value) = row.get("cid") {
                    let host = verify_and_decode_envelope(&cid(value), &raw, &OBJECT, DurableOnly)
                        .unwrap();
                    assert_eq!(host.links(), cids(&row["links"]), "{name}");
                    assert_eq!(
                        encode_envelope_with_policy(&host, &OBJECT, DurableOnly).unwrap(),
                        raw,
                        "{name}"
                    );
                }
            }
        }
        let actual = fs::read_dir(directory().join(group))
            .unwrap()
            .map(|f| f.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(files, actual, "{group}");
    }
}

fn fixture(name: &str) -> Vec<u8> {
    fs::read(directory().join(format!("valid/{name}.bin"))).unwrap()
}

#[test]
fn frozen_bindings_and_drafts_are_not_interchangeable() {
    let symbols = [
        COLLECTION,
        ENDORSEMENT,
        HEAD,
        ENDORSEMENT_V1,
        HEAD_V1,
        ED25519,
    ];
    assert_eq!(
        symbols.into_iter().collect::<BTreeSet<_>>().len(),
        symbols.len()
    );
    assert!(
        symbols
            .iter()
            .all(|&b| is_durable_id(b) && b != CidVersion::V1.as_u8())
    );
    assert_eq!(
        json_file("bindings.json"),
        json!({
            "table_version":1,"status":"frozen",
            "object_bindings":"../public-object-v1/bindings.json",
            "history_bindings":"../public-history-v1/bindings.json",
            "symbols":{
                "COLLECTION":format!("{COLLECTION:02x}"), "ENDORSEMENT":format!("{ENDORSEMENT:02x}"),
                "HEAD":format!("{HEAD:02x}"), "ENDORSEMENT_V1":format!("{ENDORSEMENT_V1:02x}"),
                "HEAD_V1":format!("{HEAD_V1:02x}"), "ED25519":format!("{ED25519:02x}"),
                "POLICY_NS":format!("{:032x}",u128::from_be_bytes(POLICY.namespace_uuid))
            },
            "schemas":{"policy-record":{"type":POLICY.entity_type,"version":POLICY.schema_version.to_string()}}
        })
    );
    let genesis = fixture("genesis");
    let id = collection_id(&genesis, DurableOnly).unwrap();
    let (cid, policy) = Policy::decode_genesis(&id, &genesis, DurableOnly).unwrap();
    id.check_verifiable(DurableOnly).unwrap();
    id.verify_genesis_policy_bytes(&genesis, OBJECT.max_raw_object_bytes, DurableOnly)
        .unwrap();
    assert!(id.check_verifiable(AllowDraft).is_err());
    assert_ne!(id.digest(), cid.digest());
    assert_eq!(
        decode_collection_id(cid.as_canonical_bytes(), DurableOnly),
        Err(Error::UnsupportedFormat)
    );
    assert!(decode_collection_text(&id.to_text(), AllowDraft).is_err());
    assert!(Reader::start(id.clone(), &genesis, genesis.len(), AllowDraft).is_err());
    assert!(Policy::decode_genesis(&id, &genesis, AllowDraft).is_err());
    assert!(policy.encode(AllowDraft).is_err());
    let head = fixture("h1");
    let certificate = fixture("daily");
    assert!(Head::decode(&head, AllowDraft).is_err());
    assert!(Endorsement::decode(&certificate, AllowDraft).is_err());
    assert!(
        Head::decode(&head, DurableOnly)
            .unwrap()
            .encode(AllowDraft)
            .is_err()
    );
    assert!(
        Endorsement::decode(&certificate, DurableOnly)
            .unwrap()
            .encode(AllowDraft)
            .is_err()
    );
    let decoded = decode_object(&cid, &genesis, None, &OBJECT, DurableOnly).unwrap();
    assert!(matches!(
        decode_commit_object(&cid, &genesis, None, &OBJECT, &HISTORY, DurableOnly),
        Err(ObjectError::UnsupportedSchema(_))
    ));
    for profile in [DurableOnly, AllowDraft] {
        let bounds = CollectionBounds::DRAFT_DEFAULT;
        assert!(
            decode_policy_record_payload(decoded.entity_bytes(), &OBJECT, &bounds, profile)
                .is_err()
        );
        assert!(decode_signed_head(&head, &bounds, profile).is_err());
        assert!(decode_policy_endorsement(&certificate, &bounds, profile).is_err());
    }
}

#[test]
fn draft_octets_fail_even_inside_public_records() {
    let raw = fixture("h1");
    let genesis = fixture("genesis");
    let certificate = fixture("daily");
    for draft in 0x80..=0xfe {
        for offset in [8, 9, 10, 11, 46, 47, 83, 84, 123] {
            let mut bytes = raw.clone();
            bytes[offset] = draft;
            assert_eq!(
                Head::decode(&bytes, DurableOnly),
                Err(Error::DraftNotAllowed)
            );
        }
        for offset in [8, 9, 10, 11, 46, 47, 82] {
            let mut bytes = certificate.clone();
            bytes[offset] = draft;
            assert_eq!(
                Endorsement::decode(&bytes, DurableOnly),
                Err(Error::DraftNotAllowed)
            );
        }
        for offset in [70, 71, 72, 73, 74, 75, 76, 110] {
            let mut bytes = genesis.clone();
            bytes[offset] = draft;
            let id = collection_id(&bytes, DurableOnly).unwrap();
            assert_eq!(
                Policy::decode_genesis(&id, &bytes, DurableOnly),
                Err(Error::DraftNotAllowed)
            );
        }
    }
}

#[test]
fn encoders_reject_noncanonical_fields_instead_of_repairing_them() {
    let genesis = fixture("genesis");
    let id = collection_id(&genesis, DurableOnly).unwrap();
    let (_, mut policy) = Policy::decode_genesis(&id, &genesis, DurableOnly).unwrap();
    policy.governance.keys.reverse();
    assert_eq!(
        policy.encode(DurableOnly).unwrap_err(),
        Error::UnsortedOrDuplicateKeys
    );
    policy.next_format[4] = 0x82;
    assert_eq!(
        policy.encode(DurableOnly).unwrap_err(),
        Error::DraftNotAllowed
    );

    let mut head = Head::decode(&fixture("h1"), DurableOnly).unwrap();
    head.publication_number = 0;
    assert_eq!(head.transcript(DurableOnly), Err(Error::MalformedEncoding));
    head.publication_number = 1;
    head.target =
        Cid::from_raw_bytes(CidVersion::DRAFT_V1, HashAlgorithm::DRAFT_SHA256, b"draft").unwrap();
    assert_eq!(head.encode(DurableOnly), Err(Error::DraftNotAllowed));
    let mut certificate = Endorsement::decode(&fixture("daily"), DurableOnly).unwrap();
    certificate.signatures.push(certificate.signatures[0]);
    assert_eq!(
        certificate.encode(DurableOnly),
        Err(Error::UnsortedOrDuplicateKeys)
    );
    certificate.signatures.clear();
    assert_eq!(
        certificate.encode(DurableOnly),
        Err(Error::MalformedEncoding)
    );
}

#[test]
fn invalid_key_precedes_wrong_epoch_when_binding_genesis() {
    let raw = fixture("rotate");
    let cid = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, &raw).unwrap();
    let mut policy = Policy::decode_successor(&cid, &raw, DurableOnly).unwrap();
    policy.publishers.keys[0] = [0; 32];
    let encoded = policy.encode(DurableOnly).unwrap();
    let bytes = encoded.raw_bytes();
    let id = collection_id(bytes, DurableOnly).unwrap();
    assert!(matches!(
        Reader::start(id, bytes, bytes.len(), DurableOnly),
        Err(Failure(Step::Genesis, Error::InvalidPublicKey))
    ));
}

#[test]
fn local_target_budget_does_not_undo_the_authenticated_floor() {
    let genesis = fixture("genesis");
    let head = fixture("h1");
    let commit = fixture("p1");
    let budget = genesis.len() + head.len() + commit.len() - 1;
    let mut reader = Reader::start(
        collection_id(&genesis, DurableOnly).unwrap(),
        &genesis,
        budget,
        DurableOnly,
    )
    .unwrap();
    let request = Request {
        now: 0,
        historical: false,
        minimum: None,
    };
    let error = reader.head(&head, Some(&commit), request).unwrap_err();
    assert_eq!(error, Failure(Step::Target, Error::ResourceLimit));
    assert_eq!(error.fault(), Fault::Local);
    assert_eq!(reader.floor(), Some(HeadPosition::new(0, 1)));
    assert!(reader.proven().is_none());
}
