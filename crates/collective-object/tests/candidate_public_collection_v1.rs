//! Test-only collection bindings. No change to either runtime format policy.

#![no_std]

extern crate alloc;
extern crate std;

#[path = "support/public_collection/mod.rs"]
pub mod candidate;

use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;
use candidate::fixtures::*;
use candidate::verify::Failure;
use candidate::wire::*;
use candidate::*;
use collective_object::{
    Cid, CidVersion, CollectionBounds, CollectionId, Commit, CommitBounds, CommitParentRef,
    CompressionCodec,
    FormatPolicy::{AllowDraft, DurableOnly},
    HashAlgorithm, HeadHash, HistoryIndex, ObjectBounds, ObjectError, ObjectRef, PolicySchema,
    Schema, WriteEncryption, decode_commit_object, decode_history_index_object, decode_object,
    decode_policy_endorsement, decode_policy_record_payload, decode_signed_head,
    encode_commit_object, encode_envelope_with_policy, encode_history_index_object, is_draft_id,
    verify_and_decode_envelope,
};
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
                CollectionId::from_canonical_bytes(raw)
            } else {
                CollectionId::from_text(
                    core::str::from_utf8(raw).map_err(|_| Error::MalformedEncoding)?,
                )
            }
            .map_err(|_| Error::MalformedEncoding)?;
            check_id(&parsed)?;
            assert_eq!(parsed, id(row), "{name}");
            assert_eq!(parsed.to_text(), row["collection_id"], "{name}");
            assert_eq!(
                parsed,
                collection_id(&fs::read(directory().join("valid/genesis.bin")).unwrap())
            );
        }
        "genesis" | "policy" => {
            let expected = cid(&row["cid"]);
            let decoded = if row["kind"] == "genesis" {
                let (derived, policy) = Policy::genesis(&id(row), raw)?;
                assert_eq!(derived, expected, "{name}");
                policy
            } else {
                Policy::successor(&expected, raw)?
            };
            let logical = logical_policy(row);
            assert_eq!(logical, decoded, "{name}");
            for value in [logical, decoded] {
                let encoded = value.encode()?;
                assert_eq!(encoded.cid(), &expected, "{name}");
                assert_eq!(encoded.raw_bytes(), raw, "{name}");
            }
        }
        "endorsement" => {
            let decoded = Endorsement::decode(raw)?;
            let logical = Endorsement {
                authority: authority(row),
                signatures: signatures(row),
            };
            assert_eq!(logical, decoded, "{name}");
            assert_eq!(
                decoded.transcript(),
                unhex(&row["transcript_hex"]),
                "{name}"
            );
            assert_eq!(logical.encode(), raw, "{name}");
            assert_eq!(decoded.encode(), raw, "{name}");
        }
        "head" => {
            let decoded = Head::decode(raw)?;
            let logical = logical_head(row);
            assert_eq!(logical, decoded, "{name}");
            assert_eq!(logical.encode(), raw, "{name}");
            assert_eq!(decoded.encode(), raw, "{name}");
            let body = unhex(&row["body_hex"]);
            assert_eq!(&raw[9..9 + body.len()], body, "{name}");
            assert_eq!(decoded.body(), body, "{name}");
            assert_eq!(
                decoded.transcript(),
                unhex(&row["transcript_hex"]),
                "{name}"
            );
            assert_eq!(
                head_hash(&body).as_canonical_bytes(),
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
    assert_eq!(manifest["status"], "test-only");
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
                let step = row["kind"].as_str().unwrap();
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

#[test]
fn bindings_are_private_to_the_candidate() {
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
            .all(|&b| is_draft_id(b) && !(0xf1..=0xf5).contains(&b))
    );
    assert_eq!(
        json_file("bindings.json"),
        json!({
            "table_version":1,"status":"test-only",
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
    let fixture = |name| fs::read(directory().join("valid").join(name)).unwrap();
    let genesis = fixture("genesis.bin");
    let id = collection_id(&genesis);
    let (cid, _) = Policy::genesis(&id, &genesis).unwrap();
    let decoded = decode_object(&cid, &genesis, None, &OBJECT, DurableOnly).unwrap();
    assert!(matches!(
        decode_commit_object(&cid, &genesis, None, &OBJECT, &HISTORY, DurableOnly),
        Err(ObjectError::UnsupportedSchema(_))
    ));
    for profile in [DurableOnly, AllowDraft] {
        let bounds = CollectionBounds::DRAFT_DEFAULT;
        assert!(id.check_verifiable(profile).is_err());
        assert!(
            decode_policy_record_payload(decoded.entity_bytes(), &OBJECT, &bounds, profile)
                .is_err()
        );
        assert!(decode_signed_head(&fixture("h1.bin"), &bounds, profile).is_err());
        assert!(decode_policy_endorsement(&fixture("daily.bin"), &bounds, profile).is_err());
    }
}
