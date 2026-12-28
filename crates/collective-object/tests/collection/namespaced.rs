//! Independent ADR 0016 policy vectors, using the original detached signature convention.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use collective_object::{
    Cid, CollectionBounds, CollectionError, CollectionFormatField, CollectionId,
    CollectionIdVersion, ConflictBounds, CoreFormat, FormatPolicy, ObjectBounds, POLICY_RECORD_V1,
    PolicyAnchor, PolicyChainInput, PolicyChainStep, PolicyEndorsement, PolicyFormatSpec,
    PolicyRecord, PolicySchema, PolicyVersion, Schema, VerifiedPolicyChain,
    classify_policy_conflict, decode_object_with_serialization, decode_policy_endorsement,
    decode_policy_format_spec, decode_policy_record_payload, decode_signed_head,
    encode_genesis_policy_object, encode_policy_endorsement, encode_policy_format_spec,
    encode_policy_record_payload, encode_signed_head, encode_successor_policy_object,
    policy_endorsement_signing_transcript, signed_head_signing_transcript, verify_policy_chain,
    verify_signed_head,
};

use super::{
    Json, JsonParser, assert_expected_error, decode_hex, encode_hex, fixture_verify_governance,
    fixture_verify_publisher, load_manifest, load_steps_owned, parse_fault, read_rel_fixture,
};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const DURABLE: FormatPolicy = FormatPolicy::DurableOnly;
const NEW: CoreFormat = CoreFormat::NamespacedV1;
const OBJECTS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;
const BOUNDS: CollectionBounds = CollectionBounds::DRAFT_DEFAULT;

struct Vector {
    row: Json,
    raw: Vec<u8>,
    collection: CollectionId,
    cid: Cid,
    endorsement: Option<PolicyEndorsement>,
}

fn vectors(group: &str) -> Vec<Vector> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/vectors/draft-namespaced-policy-record-v0");
    let manifest = JsonParser::parse(&fs::read_to_string(dir.join("manifest.json")).unwrap());
    assert_eq!(
        manifest.field("namespace_uuid").as_str(),
        encode_hex(&POLICY_RECORD_V1.namespace_uuid)
    );
    assert_eq!(
        manifest.field("entity_type").as_str(),
        POLICY_RECORD_V1.entity_type
    );
    assert_eq!(
        manifest.field("schema_version").as_u64(),
        POLICY_RECORD_V1.schema_version
    );
    let mut files: BTreeSet<_> = fs::read_dir(dir.join(group))
        .unwrap()
        .map(|f| f.unwrap().path())
        .collect();
    let mut cases = Vec::new();
    for row in manifest.field(group).as_array() {
        let id = row.field("id").as_str();
        let path = dir.join(row.field("file").as_str());
        assert!(files.remove(&path), "missing or duplicate vector: {id}");
        let raw = fs::read(path).unwrap();
        assert_eq!(encode_hex(&raw), row.field("raw_hex").as_str(), "{id}");
        let collection = CollectionId::from_text(row.field("collection_id").as_str()).unwrap();
        let cid = Cid::from_text(row.field("policy_cid").as_str()).unwrap();
        cid.verify_raw_bytes_within_bounds(&raw, &OBJECTS, DRAFT)
            .expect(id);
        let seq = row.field("policy_seq").as_u64();
        let endorsement = row.opt_field("endorsement_hex").map(|v| {
            let bytes = decode_hex(v.as_str());
            let cert = decode_policy_endorsement(&bytes, &BOUNDS, DRAFT).expect(id);
            assert_eq!(cert.collection_id(), &collection);
            assert_eq!(cert.policy_seq(), seq);
            assert_eq!(cert.policy_cid(), &cid);
            assert_eq!(
                encode_policy_endorsement(&cert, &BOUNDS, DRAFT).unwrap(),
                bytes
            );
            assert_eq!(
                encode_hex(&policy_endorsement_signing_transcript(
                    &collection,
                    seq,
                    &cid
                )),
                row.field("expected_transcript_hex").as_str(),
                "{id}"
            );
            cert
        });
        assert_eq!(endorsement.is_none(), seq == 0);
        cases.push(Vector {
            row: row.clone(),
            raw,
            collection,
            cid,
            endorsement,
        });
    }
    assert!(
        !cases.is_empty() && files.is_empty(),
        "unlisted files: {files:?}"
    );
    cases
}

impl Vector {
    fn genesis(&self) -> Result<VerifiedPolicyChain, CollectionError> {
        NEW.verify_policy_chain(
            &self.collection,
            PolicyChainInput::genesis_only(&self.raw),
            None,
            &OBJECTS,
            &BOUNDS,
            DRAFT,
            fixture_verify_governance,
        )
    }

    fn step(&self) -> PolicyChainStep<'_> {
        PolicyChainStep {
            raw_policy_bytes: &self.raw,
            endorsement: self.endorsement.as_ref().unwrap(),
        }
    }

    fn check_record(&self, record: &PolicyRecord, parent: Option<&PolicyRecord>) {
        let format = record.format();
        let decoded = decode_object_with_serialization(
            &self.cid,
            &self.raw,
            None,
            format.serialization(),
            &OBJECTS,
            DRAFT,
        )
        .unwrap();
        assert_eq!(decoded.links(), record.required_links());
        let payload = decoded.entity_bytes();
        assert_eq!(encode_policy_record_payload(record), payload);
        assert_eq!(
            &format
                .decode_policy_record_payload(payload, &OBJECTS, &BOUNDS, DRAFT)
                .unwrap(),
            record
        );
        assert!(
            format
                .decode_policy_record_payload(payload, &OBJECTS, &BOUNDS, DURABLE)
                .unwrap_err()
                .is_policy_gap()
        );
        let pin = decode_hex(self.row.field("next_policy_format_hex").as_str());
        let spec = format.decode_policy_format_spec(&pin, DRAFT).unwrap();
        assert_eq!(&spec, record.next_policy_format());
        assert_eq!(encode_policy_format_spec(spec), pin);
        assert!(
            format
                .decode_policy_format_spec(&pin, DURABLE)
                .unwrap_err()
                .is_policy_gap()
        );
        if format == NEW {
            assert!(decode_policy_format_spec(&pin, DRAFT).is_err());
            assert!(decode_policy_record_payload(payload, &OBJECTS, &BOUNDS, DRAFT).is_err());
        }
        if let Some(parent) = parent {
            let write = |policy| {
                encode_successor_policy_object(
                    record,
                    parent.next_policy_format(),
                    &OBJECTS,
                    &BOUNDS,
                    policy,
                )
            };
            let encoded = write(DRAFT).unwrap();
            assert_eq!(encoded.policy_cid, self.cid);
            assert_eq!(encoded.raw_bytes, self.raw);
            assert!(write(DURABLE).unwrap_err().is_policy_gap());
        } else {
            let write = |policy| {
                encode_genesis_policy_object(
                    record,
                    CollectionIdVersion::DRAFT_V1,
                    &OBJECTS,
                    &BOUNDS,
                    policy,
                )
            };
            let encoded = write(DRAFT).unwrap();
            assert_eq!(encoded.collection_id, self.collection);
            assert_eq!(encoded.policy_cid, self.cid);
            assert_eq!(encoded.raw_bytes, self.raw);
            assert!(write(DURABLE).unwrap_err().is_policy_gap());
        }
    }
}

fn check_error(id: &str, err: &CollectionError, expected: &Json) {
    let fault = expected.field("fault_attribution").as_str();
    assert_eq!(err.fault_attribution(), parse_fault(fault), "{id}: {err}");
    let variant = expected.field("variant").as_str();
    assert_eq!(err.is_policy_gap(), fault == "policy_gap", "{id}");
    assert_eq!(
        err.is_non_canonical_format(),
        matches!(variant, "NonCanonicalSchema" | "NonCanonicalFormat"),
        "{id}"
    );
    let check_schema = |value: &PolicySchema, fields: &Json| {
        let schema = value.as_schema();
        assert_eq!(
            encode_hex(&schema.namespace_uuid),
            fields.field("namespace_uuid").as_str(),
            "{id}"
        );
        assert_eq!(
            schema.entity_type,
            fields.field("entity_type").as_str(),
            "{id}"
        );
        assert_eq!(
            schema.schema_version.to_string(),
            fields.field("schema_version").as_str(),
            "{id}"
        );
    };
    match (variant, err) {
        ("UnsupportedSchema", CollectionError::UnsupportedSchema(schema)) => {
            check_schema(schema, expected)
        }
        ("NonCanonicalSchema", CollectionError::NonCanonicalSchema(pair)) => {
            check_schema(&pair.expected, expected.field("expected"));
            check_schema(&pair.actual, expected.field("actual"));
        }
        (
            "PrevPolicyCidMismatch",
            CollectionError::PrevPolicyCidMismatch {
                expected: prev,
                actual,
            },
        ) => {
            assert_eq!(prev.to_text(), expected.field("expected").as_str());
            assert_eq!(actual.to_text(), expected.field("actual").as_str());
        }
        ("LinkMismatch", CollectionError::LinkMismatch { missing, extra }) => {
            for (list, field) in [(missing, "missing"), (extra, "extra")] {
                assert_eq!(
                    list.iter().map(Cid::to_text).collect::<Vec<_>>(),
                    expected
                        .field(field)
                        .as_array()
                        .iter()
                        .map(Json::as_str)
                        .collect::<Vec<_>>()
                );
            }
        }
        _ => assert_expected_error(id, err, expected, fault),
    }
}

fn legacy_chain() -> VerifiedPolicyChain {
    let manifest = load_manifest();
    let row = manifest
        .field("valid")
        .as_array()
        .iter()
        .find(|v| v.field("kind").as_str() == "policy_migration_chain")
        .unwrap();
    let genesis = read_rel_fixture(row.field("genesis_file").as_str());
    let id = CollectionId::from_text(row.field("collection_id").as_str()).unwrap();
    let owned = load_steps_owned(row.field("steps").as_array(), &BOUNDS);
    let steps: Vec<_> = owned
        .iter()
        .map(|(raw, endorsement)| PolicyChainStep {
            raw_policy_bytes: raw,
            endorsement,
        })
        .collect();
    let input = PolicyChainInput::new(&genesis, &steps);
    let original = verify_policy_chain(
        &id,
        input,
        None,
        &OBJECTS,
        &BOUNDS,
        DRAFT,
        fixture_verify_governance,
    )
    .unwrap();
    assert_eq!(
        NEW.verify_policy_chain(
            &id,
            input,
            None,
            &OBJECTS,
            &BOUNDS,
            DRAFT,
            fixture_verify_governance
        )
        .unwrap(),
        original
    );
    assert!(
        NEW.verify_policy_chain(
            &id,
            input,
            None,
            &OBJECTS,
            &BOUNDS,
            DURABLE,
            fixture_verify_governance
        )
        .unwrap_err()
        .is_policy_gap()
    );
    original
}

#[test]
fn rotation_and_hash_migration_preserve_authority_not_identifiers_or_signatures() {
    let valid = vectors("valid");
    let [genesis, rotation, migration] = &valid[..] else {
        panic!("expected three epochs")
    };
    let steps = [rotation.step(), migration.step()];
    let input = PolicyChainInput::new(&genesis.raw, &steps);
    let verify = |anchor, policy| {
        NEW.verify_policy_chain(
            &genesis.collection,
            input,
            anchor,
            &OBJECTS,
            &BOUNDS,
            policy,
            fixture_verify_governance,
        )
    };
    assert!(matches!(
        verify_policy_chain(
            &genesis.collection,
            input,
            None,
            &OBJECTS,
            &BOUNDS,
            DRAFT,
            fixture_verify_governance
        ),
        Err(CollectionError::UnsupportedFormat {
            field: CollectionFormatField::SerializationCodec,
            id: 0x82,
            ..
        })
    ));
    assert!(verify(None, DURABLE).unwrap_err().is_policy_gap());
    let anchor = PolicyAnchor::new(1, rotation.cid.clone());
    let chain = verify(Some(&anchor), DRAFT).unwrap();
    let legacy = legacy_chain();
    assert_ne!(chain.collection_id(), legacy.collection_id());
    assert!(matches!(
        verify(Some(&legacy.as_anchor()), DRAFT),
        Err(CollectionError::PolicyAnchorMismatch { .. })
    ));
    for (index, case) in valid.iter().enumerate() {
        let entry = &chain.entries()[index];
        assert_eq!(entry.policy_cid, case.cid);
        assert_eq!(entry.record.policy_version(), &PolicyVersion::NAMESPACED_V1);
        case.check_record(
            &entry.record,
            index.checked_sub(1).map(|i| &chain.entries()[i].record),
        );
        let old = &legacy.entries()[index];
        assert_ne!(entry.policy_cid, old.policy_cid);
        assert_eq!(entry.epoch_hash_algorithm, old.epoch_hash_algorithm);
        assert_eq!(
            entry.verified_governance_signers,
            old.verified_governance_signers
        );
        assert_eq!(entry.record.governance_keys(), old.record.governance_keys());
        assert_eq!(entry.record.publisher_keys(), old.record.publisher_keys());
        assert_eq!(
            entry.record.governance_threshold(),
            old.record.governance_threshold()
        );
        assert_eq!(
            entry.record.publisher_threshold(),
            old.record.publisher_threshold()
        );
    }
    let signed = migration.row.field("signed_head");
    let bytes = decode_hex(signed.field("raw_hex").as_str());
    let head = decode_signed_head(&bytes, &BOUNDS, DRAFT).unwrap();
    assert_eq!(encode_signed_head(&head, &BOUNDS, DRAFT).unwrap(), bytes);
    assert_eq!(
        encode_hex(&signed_head_signing_transcript(&head)),
        signed.field("expected_transcript_hex").as_str()
    );
    let verified = verify_signed_head(
        &head,
        &chain,
        None,
        &BOUNDS,
        DRAFT,
        fixture_verify_publisher,
    )
    .unwrap();
    assert_eq!(
        encode_hex(verified.head_hash.as_canonical_bytes()),
        signed.field("expected_head_hash_hex").as_str()
    );
    assert!(matches!(
        verify_signed_head(
            &head,
            &legacy,
            None,
            &BOUNDS,
            DRAFT,
            fixture_verify_publisher
        ),
        Err(CollectionError::CollectionIdMismatch { .. })
    ));
    assert!(
        matches!(chain.active_policy().next_policy_format().validate_supported(DRAFT),
        Err(CollectionError::UnsupportedSchema(s)) if s.as_schema().schema_version == 128)
    );
}

#[test]
fn scheduled_pins_round_trip_but_stop_before_the_next_certificate_or_candidate() {
    let valid = vectors("valid");
    let unrelated = valid[1].step();
    for case in vectors("boundary") {
        let id = case.row.field("id").as_str();
        let mut chain = case.genesis().expect(id);
        case.check_record(chain.active_policy(), None);
        let spec = chain.active_policy().next_policy_format();
        spec.validate_scheduled(DRAFT).expect(id);
        let gap = spec.validate_supported(DRAFT).expect_err(id);
        check_error(id, &gap, case.row.field("activation_error"));
        let before = chain.clone();
        let step = PolicyChainStep {
            raw_policy_bytes: &[],
            ..unrelated
        };
        assert_eq!(
            chain.verify_and_append(step, &OBJECTS, &BOUNDS, DRAFT, fixture_verify_governance),
            Err(gap.clone()),
            "{id}"
        );
        assert_eq!(chain, before);
        assert_eq!(
            classify_policy_conflict(
                1,
                &[step],
                &chain,
                &OBJECTS,
                &BOUNDS,
                &ConflictBounds::DRAFT_DEFAULT,
                DRAFT,
                fixture_verify_governance
            ),
            Err(gap),
            "{id}"
        );
    }
}

#[test]
fn invalid_prefixes_and_wrong_pins_fail_before_fork_classification() {
    let valid = vectors("valid");
    let genesis = valid[0].genesis().unwrap();
    for case in vectors("malformed") {
        let id = case.row.field("id").as_str();
        let error = if case.endorsement.is_some() {
            let mut chain = genesis.clone();
            let error = chain
                .verify_and_append(
                    case.step(),
                    &OBJECTS,
                    &BOUNDS,
                    DRAFT,
                    fixture_verify_governance,
                )
                .expect_err(id);
            assert_eq!(chain, genesis, "{id}");
            assert_eq!(
                classify_policy_conflict(
                    1,
                    &[valid[1].step(), case.step()],
                    &chain,
                    &OBJECTS,
                    &BOUNDS,
                    &ConflictBounds::DRAFT_DEFAULT,
                    DRAFT,
                    fixture_verify_governance
                ),
                Err(error.clone()),
                "{id}"
            );
            error
        } else {
            case.genesis().expect_err(id)
        };
        check_error(id, &error, case.row.field("expected_error"));
    }
}

#[test]
fn raw_binding_precedes_parsing_and_writers_cannot_switch_layouts() {
    let mut valid = vectors("valid");
    let mut chain = valid[0].genesis().unwrap();
    valid[0].raw.clear();
    assert!(matches!(
        valid[0].genesis(),
        Err(CollectionError::GenesisBindingMismatch { .. })
    ));
    let broken = PolicyChainStep {
        raw_policy_bytes: &[],
        ..valid[1].step()
    };
    assert!(matches!(
        chain.verify_and_append(broken, &OBJECTS, &BOUNDS, DRAFT, fixture_verify_governance),
        Err(CollectionError::CidMismatch { .. })
    ));
    chain
        .verify_and_append(
            valid[1].step(),
            &OBJECTS,
            &BOUNDS,
            DRAFT,
            fixture_verify_governance,
        )
        .unwrap();
    let legacy = legacy_chain();
    for (record, spec) in [
        (chain.active_policy(), PolicyFormatSpec::DRAFT_V1_SHA256),
        (
            &legacy.entries()[1].record,
            PolicyFormatSpec::NAMESPACED_V1_SHA256,
        ),
    ] {
        assert!(matches!(
            encode_successor_policy_object(record, spec, &OBJECTS, &BOUNDS, DRAFT),
            Err(CollectionError::NonCanonicalFormat {
                field: CollectionFormatField::SerializationCodec,
                ..
            })
        ));
    }
    assert!(matches!(
        PolicySchema::new(Schema {
            schema_version: 0,
            ..POLICY_RECORD_V1
        }),
        Err(CollectionError::MalformedEncoding { .. })
    ));
}
