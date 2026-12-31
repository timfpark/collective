//! Conformance tests locking `collective-object::collection` against the
//! independently generated language-neutral fixtures under
//! `spec/vectors/draft-collection-v0/` (ADR 0004, ADR 0009, ADR 0010, ADR 0013).

#[path = "collection/namespaced.rs"]
mod namespaced;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use collective_object::{
    Cid, CidVersion, CollectionBoundKind, CollectionBounds, CollectionError,
    CollectionFaultAttribution, CollectionFormatField, CollectionId, CollectionIdVersion,
    CollectionKeyListField, CollectionRecordKind, EnvelopeVersion, FormatPolicy,
    GovernancePublicKey, HashAlgorithm, HeadFreshness, HeadOrdering, HeadPosition,
    LinkOrderViolation, ObjectBounds, PayloadCodecVersion, PolicyAnchor, PolicyChainInput,
    PolicyChainStep, PolicyFormatSpec, PolicySchema, PublisherPublicKey, STALE_HEAD_WARNING_BANNER,
    Schema, SerializationCodec, ThresholdRole, UnsupportedFormatReason, compute_signed_head_hash,
    decode_policy_endorsement, decode_policy_format_spec, decode_policy_record_payload,
    decode_signed_head, encode_genesis_policy_object, encode_policy_endorsement,
    encode_policy_format_spec, encode_policy_record_payload, encode_signed_head,
    encode_successor_policy_object, evaluate_head_freshness, policy_endorsement_signing_transcript,
    signed_head_signing_transcript, verify_policy_chain, verify_signed_head,
};
use sha2::{Digest, Sha256};

const FIXTURE_GOV_SIG_DOMAIN: &[u8] = b"fixture-gov-sig-v1\x00";
const FIXTURE_PUB_SIG_DOMAIN: &[u8] = b"fixture-pub-sig-v1\x00";

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/draft-collection-v0")
}

// --- Minimal zero-dependency RFC 8259 JSON parser (BTreeMap for strict Clippy) ---

#[derive(Debug, Clone, PartialEq, Eq)]
enum Json {
    Null,
    Bool(bool),
    Number(u64),
    String(String),
    Array(Vec<Json>),
    Object(BTreeMap<String, Json>),
}

impl Json {
    fn as_object(&self) -> &BTreeMap<String, Json> {
        match self {
            Self::Object(map) => map,
            other => panic!("expected JSON object, got {other:?}"),
        }
    }

    fn as_array(&self) -> &[Json] {
        match self {
            Self::Array(arr) => arr,
            other => panic!("expected JSON array, got {other:?}"),
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Self::String(s) => s,
            other => panic!("expected JSON string, got {other:?}"),
        }
    }

    fn as_u64(&self) -> u64 {
        match self {
            Self::Number(n) => *n,
            other => panic!("expected JSON number, got {other:?}"),
        }
    }

    fn as_u8(&self) -> u8 {
        u8::try_from(self.as_u64()).expect("expected u8 JSON number")
    }

    fn as_usize(&self) -> usize {
        usize::try_from(self.as_u64()).expect("expected usize JSON number")
    }

    fn field(&self, key: &str) -> &Json {
        self.as_object()
            .get(key)
            .unwrap_or_else(|| panic!("missing JSON field `{key}`"))
    }

    fn opt_field(&self, key: &str) -> Option<&Json> {
        self.as_object()
            .get(key)
            .filter(|v| !matches!(v, Self::Null))
    }
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn parse(input: &'a str) -> Json {
        let mut p = Self {
            bytes: input.as_bytes(),
            pos: 0,
        };
        let val = p.parse_value();
        p.skip_ws();
        assert_eq!(p.pos, p.bytes.len(), "trailing JSON tokens at {}", p.pos);
        val
    }

    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() {
            match self.bytes[self.pos] {
                b' ' | b'\n' | b'\r' | b'\t' => self.pos += 1,
                _ => break,
            }
        }
    }

    fn peek(&mut self) -> u8 {
        self.skip_ws();
        assert!(self.pos < self.bytes.len(), "unexpected EOF in JSON");
        self.bytes[self.pos]
    }

    fn expect(&mut self, byte: u8) {
        let actual = self.peek();
        assert_eq!(
            actual, byte,
            "expected `{}` at JSON offset {}, found `{}`",
            byte as char, self.pos, actual as char
        );
        self.pos += 1;
    }

    fn parse_value(&mut self) -> Json {
        match self.peek() {
            b'{' => self.parse_object(),
            b'[' => self.parse_array(),
            b'"' => Json::String(self.parse_string()),
            b't' => {
                self.expect_lit(b"true");
                Json::Bool(true)
            }
            b'f' => {
                self.expect_lit(b"false");
                Json::Bool(false)
            }
            b'n' => {
                self.expect_lit(b"null");
                Json::Null
            }
            b'0'..=b'9' => Json::Number(self.parse_u64()),
            other => panic!("unexpected JSON byte 0x{other:02x} at {}", self.pos),
        }
    }

    fn expect_lit(&mut self, lit: &[u8]) {
        self.skip_ws();
        assert!(
            self.bytes[self.pos..].starts_with(lit),
            "expected literal `{}` at {}",
            String::from_utf8_lossy(lit),
            self.pos
        );
        self.pos += lit.len();
    }

    fn parse_object(&mut self) -> Json {
        self.expect(b'{');
        let mut map = BTreeMap::new();
        if self.peek() == b'}' {
            self.pos += 1;
            return Json::Object(map);
        }
        loop {
            let key = self.parse_string();
            self.expect(b':');
            let val = self.parse_value();
            assert!(map.insert(key, val).is_none(), "duplicate JSON key");
            match self.peek() {
                b',' => self.pos += 1,
                b'}' => {
                    self.pos += 1;
                    break;
                }
                other => panic!("expected `,` or `}}` at {}, got 0x{other:02x}", self.pos),
            }
        }
        Json::Object(map)
    }

    fn parse_array(&mut self) -> Json {
        self.expect(b'[');
        let mut arr = Vec::new();
        if self.peek() == b']' {
            self.pos += 1;
            return Json::Array(arr);
        }
        loop {
            arr.push(self.parse_value());
            match self.peek() {
                b',' => self.pos += 1,
                b']' => {
                    self.pos += 1;
                    break;
                }
                other => panic!("expected `,` or `]` at {}, got 0x{other:02x}", self.pos),
            }
        }
        Json::Array(arr)
    }

    fn parse_string(&mut self) -> String {
        self.expect(b'"');
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return out;
            }
            if b == b'\\' {
                self.pos += 1;
                assert!(self.pos < self.bytes.len(), "truncated JSON escape");
                let esc = self.bytes[self.pos];
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000C}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    other => panic!("unsupported JSON escape `\\{}`", other as char),
                }
            } else {
                let s = std::str::from_utf8(&self.bytes[self.pos..])
                    .expect("manifest.json must be valid UTF-8");
                let ch = s.chars().next().expect("non-empty UTF-8");
                out.push(ch);
                self.pos += ch.len_utf8();
            }
        }
        panic!("unterminated JSON string");
    }

    fn parse_u64(&mut self) -> u64 {
        self.skip_ws();
        let start = self.pos;
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        let s = std::str::from_utf8(&self.bytes[start..self.pos]).expect("digits");
        s.parse::<u64>().expect("valid u64")
    }
}

fn decode_hex(s: &str) -> Vec<u8> {
    assert!(s.len().is_multiple_of(2), "even hex length");
    let raw = s.as_bytes();
    let mut out = Vec::with_capacity(raw.len() / 2);
    let mut i = 0;
    while i < raw.len() {
        let hi = match raw[i] {
            b'0'..=b'9' => raw[i] - b'0',
            b'a'..=b'f' => raw[i] - b'a' + 10,
            other => panic!("non-lowercase hex byte 0x{other:02x}"),
        };
        let lo = match raw[i + 1] {
            b'0'..=b'9' => raw[i + 1] - b'0',
            b'a'..=b'f' => raw[i + 1] - b'a' + 10,
            other => panic!("non-lowercase hex byte 0x{other:02x}"),
        };
        out.push((hi << 4) | lo);
        i += 2;
    }
    out
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[usize::from(b >> 4)] as char);
        out.push(HEX[usize::from(b & 0x0F)] as char);
    }
    out
}

fn fixture_verify_governance(pk: &GovernancePublicKey, transcript: &[u8], sig: &[u8]) -> bool {
    let mut h = Sha256::new();
    h.update(FIXTURE_GOV_SIG_DOMAIN);
    h.update(pk.as_bytes());
    h.update(transcript);
    h.finalize().as_slice() == sig
}

fn fixture_verify_publisher(pk: &PublisherPublicKey, transcript: &[u8], sig: &[u8]) -> bool {
    let mut h = Sha256::new();
    h.update(FIXTURE_PUB_SIG_DOMAIN);
    h.update(pk.as_bytes());
    h.update(transcript);
    h.finalize().as_slice() == sig
}

fn load_manifest() -> Json {
    let manifest_path = vectors_dir().join("manifest.json");
    let raw = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", manifest_path.display()));
    let manifest = JsonParser::parse(&raw);
    assert_eq!(manifest.field("format").as_str(), "draft-collection-v0");
    assert_eq!(manifest.field("status").as_str(), "unstable-draft");
    manifest
}

fn read_rel_fixture(rel_file: &str) -> Vec<u8> {
    let full = vectors_dir().join(rel_file);
    fs::read(&full).unwrap_or_else(|e| panic!("missing fixture {}: {e}", full.display()))
}

fn load_and_verify_fixture_bytes(entry: &Json) -> Vec<u8> {
    let id = entry.field("id").as_str();
    let rel = entry.field("file").as_str();
    let expected_hex = entry.field("raw_hex").as_str();
    let disk = read_rel_fixture(rel);
    let from_manifest = decode_hex(expected_hex);
    assert_eq!(disk, from_manifest, "vector `{id}` disk bytes != raw_hex");
    disk
}

fn parse_policy(entry: &Json) -> FormatPolicy {
    match entry.opt_field("policy").map(Json::as_str) {
        None | Some("allow_draft") => FormatPolicy::AllowDraft,
        Some("durable_only") => FormatPolicy::DurableOnly,
        Some(other) => panic!("unknown policy `{other}`"),
    }
}

fn parse_fault(name: &str) -> CollectionFaultAttribution {
    match name {
        "peer" => CollectionFaultAttribution::Peer,
        "policy_gap" => CollectionFaultAttribution::PolicyGap,
        "protocol" => CollectionFaultAttribution::Protocol,
        other => panic!("unknown fault `{other}`"),
    }
}

fn parse_format_field(name: &str) -> CollectionFormatField {
    match name {
        "CollectionIdVersion" => CollectionFormatField::CollectionIdVersion,
        "CidVersion" => CollectionFormatField::CidVersion,
        "HashAlgorithm" => CollectionFormatField::HashAlgorithm,
        "EnvelopeVersion" => CollectionFormatField::EnvelopeVersion,
        "PayloadCodecVersion" => CollectionFormatField::PayloadCodecVersion,
        "SerializationCodec" => CollectionFormatField::SerializationCodec,
        "CompressionCodec" => CollectionFormatField::CompressionCodec,
        "EncryptionCodec" => CollectionFormatField::EncryptionCodec,
        "EndorsementVersion" => CollectionFormatField::EndorsementVersion,
        "HeadVersion" => CollectionFormatField::HeadVersion,
        "PrevHeadHashAlgorithm" => CollectionFormatField::PrevHeadHashAlgorithm,
        other => panic!("unknown CollectionFormatField `{other}`"),
    }
}

fn parse_reason(name: &str) -> UnsupportedFormatReason {
    match name {
        "Unknown" => UnsupportedFormatReason::Unknown,
        "DraftNotAllowed" => UnsupportedFormatReason::DraftNotAllowed,
        other => panic!("unknown UnsupportedFormatReason `{other}`"),
    }
}

fn parse_key_list_field(name: &str) -> CollectionKeyListField {
    match name {
        "GovernanceKeys" => CollectionKeyListField::GovernanceKeys,
        "PublisherKeys" => CollectionKeyListField::PublisherKeys,
        "GovernanceSignatures" => CollectionKeyListField::GovernanceSignatures,
        "PublisherSignatures" => CollectionKeyListField::PublisherSignatures,
        other => panic!("unknown CollectionKeyListField `{other}`"),
    }
}

fn parse_role(name: &str) -> ThresholdRole {
    match name {
        "Governance" => ThresholdRole::Governance,
        "Publisher" => ThresholdRole::Publisher,
        other => panic!("unknown ThresholdRole `{other}`"),
    }
}

fn parse_record_kind(name: &str) -> CollectionRecordKind {
    match name {
        "PolicyEndorsement" => CollectionRecordKind::PolicyEndorsement,
        "SignedHead" => CollectionRecordKind::SignedHead,
        other => panic!("unknown CollectionRecordKind `{other}`"),
    }
}

fn parse_order_kind(name: &str) -> LinkOrderViolation {
    match name {
        "Unsorted" => LinkOrderViolation::Unsorted,
        "Duplicate" => LinkOrderViolation::Duplicate,
        other => panic!("unknown LinkOrderViolation `{other}`"),
    }
}

fn parse_head_pos(obj: &Json) -> HeadPosition {
    HeadPosition::new(
        obj.field("policy_seq").as_u64(),
        obj.field("seq")
            .as_str()
            .parse::<u64>()
            .expect("valid u64 seq"),
    )
}

fn load_steps_owned(
    steps_json: &[Json],
    col_bounds: &CollectionBounds,
) -> Vec<(Vec<u8>, collective_object::PolicyEndorsement)> {
    steps_json
        .iter()
        .map(|s| {
            let raw = read_rel_fixture(s.field("policy_file").as_str());
            let end_bytes = read_rel_fixture(s.field("endorsement_file").as_str());
            let end = decode_policy_endorsement(&end_bytes, col_bounds, FormatPolicy::AllowDraft)
                .expect("valid step endorsement");
            (raw, end)
        })
        .collect()
}

fn verify_positive_vector(entry: &Json) {
    let id = entry.field("id").as_str();
    let kind = entry.field("kind").as_str();
    let raw_bytes = load_and_verify_fixture_bytes(entry);
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let col_bounds = CollectionBounds::DRAFT_DEFAULT;

    match kind {
        "collection_id" => {
            let col_id = CollectionId::from_canonical_bytes(&raw_bytes)
                .unwrap_or_else(|e| panic!("`{id}` binary decode failed: {e}"));
            assert_eq!(col_id.version().as_u8(), entry.field("version").as_u8());
            assert_eq!(
                col_id.hash_algorithm().as_u8(),
                entry.field("hash_algorithm").as_u8()
            );
            let expected_text = entry.field("text").as_str();
            assert_eq!(col_id.to_text(), expected_text, "`{id}` text mismatch");
            assert_eq!(CollectionId::from_text(expected_text), Ok(col_id.clone()));

            // Verify domain-separated derivation against genesis raw bytes and
            // confirm CollectionId digest differs from Cid(GenesisPolicy) digest.
            let genesis_bytes = read_rel_fixture(entry.field("genesis_file").as_str());
            let derived = CollectionId::from_genesis_policy_bytes(
                col_id.version(),
                col_id.hash_algorithm(),
                &genesis_bytes,
                FormatPolicy::AllowDraft,
            )
            .expect("derive CollectionId");
            assert_eq!(derived, col_id, "`{id}` derived CollectionId mismatch");
            col_id
                .verify_genesis_policy_bytes(
                    &genesis_bytes,
                    obj_bounds.max_raw_object_bytes,
                    FormatPolicy::AllowDraft,
                )
                .expect("verify genesis bytes");

            let genesis_cid =
                Cid::from_text(entry.field("genesis_cid").as_str()).expect("genesis cid");
            assert_ne!(
                col_id.digest(),
                genesis_cid.digest(),
                "`{id}` CollectionId must be domain-separated from Cid(GenesisPolicy)"
            );
            assert!(
                Cid::from_text(expected_text).is_err(),
                "`{id}` CollectionId text must not parse as Cid"
            );
        }
        "policy_format_spec" => {
            let spec = decode_policy_format_spec(&raw_bytes, FormatPolicy::AllowDraft)
                .unwrap_or_else(|e| panic!("`{id}` decode failed: {e}"));
            let expected = PolicyFormatSpec {
                cid_version: CidVersion::from_u8(entry.field("cid_version").as_u8()),
                hash_algorithm: HashAlgorithm::from_u8(entry.field("hash_algorithm").as_u8()),
                envelope_version: EnvelopeVersion::from_u8(entry.field("envelope_version").as_u8()),
                payload_codec_version: PayloadCodecVersion::from_u8(
                    entry.field("payload_codec_version").as_u8(),
                ),
                serialization_codec: SerializationCodec::from_u8(
                    entry.field("serialization_codec").as_u8(),
                ),
                policy_schema: PolicySchema::new(Schema {
                    namespace_uuid: decode_hex(entry.field("namespace_uuid").as_str())
                        .try_into()
                        .unwrap(),
                    entity_type: entry.field("entity_type").as_str(),
                    schema_version: entry.field("schema_version").as_u64(),
                })
                .unwrap(),
            };
            assert_eq!(spec, expected, "`{id}`");
            assert_eq!(
                encode_policy_format_spec(&spec).as_slice(),
                raw_bytes.as_slice()
            );
            spec.validate_supported(FormatPolicy::AllowDraft)
                .expect("supported spec");
        }
        "policy_record_payload" => {
            let record = decode_policy_record_payload(
                &raw_bytes,
                &obj_bounds,
                &col_bounds,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("`{id}` decode failed: {e}"));
            assert_eq!(record.policy_seq(), entry.field("policy_seq").as_u64());
            assert_eq!(
                u64::from(record.governance_threshold()),
                entry.field("governance_threshold").as_u64()
            );
            assert_eq!(
                record.governance_keys().len(),
                entry.field("governance_key_count").as_usize()
            );
            assert_eq!(
                u64::from(record.publisher_threshold()),
                entry.field("publisher_threshold").as_u64()
            );
            assert_eq!(
                record.publisher_keys().len(),
                entry.field("publisher_key_count").as_usize()
            );
            assert_eq!(record.min_head_seq(), entry.field("min_head_seq").as_u64());
            assert_eq!(
                encode_policy_record_payload(&record),
                raw_bytes,
                "`{id}` round-trip bytes drifted"
            );
        }
        "policy_genesis_object" => {
            let col_id =
                CollectionId::from_text(entry.field("collection_id").as_str()).expect("col id");
            let expected_cid =
                Cid::from_text(entry.field("policy_cid").as_str()).expect("policy cid");
            let chain = verify_policy_chain(
                &col_id,
                PolicyChainInput::genesis_only(&raw_bytes),
                None,
                &obj_bounds,
                &col_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_governance,
            )
            .unwrap_or_else(|e| panic!("`{id}` verify failed: {e}"));
            assert_eq!(chain.active_policy_seq(), 0);
            assert_eq!(chain.active_policy_cid(), &expected_cid);
            assert_eq!(
                chain.active_hash_algorithm().as_u8(),
                entry.field("epoch_hash_algorithm").as_u8()
            );

            // Re-encoding from decoded PolicyRecord reproduces exact raw bytes, CID, and CollectionId.
            let reencoded = encode_genesis_policy_object(
                chain.active_policy(),
                CollectionIdVersion::DRAFT_V1,
                &obj_bounds,
                &col_bounds,
                FormatPolicy::AllowDraft,
            )
            .expect("reencode genesis");
            assert_eq!(reencoded.raw_bytes, raw_bytes, "`{id}` reencode drifted");
            assert_eq!(reencoded.policy_cid, expected_cid);
            assert_eq!(reencoded.collection_id, col_id);
        }
        "policy_successor_object" => {
            let col_id =
                CollectionId::from_text(entry.field("collection_id").as_str()).expect("col id");
            let expected_cid =
                Cid::from_text(entry.field("policy_cid").as_str()).expect("policy cid");
            let genesis_bytes = read_rel_fixture(entry.field("genesis_file").as_str());
            let end_bytes = read_rel_fixture(entry.field("endorsement_file").as_str());
            let endorsement =
                decode_policy_endorsement(&end_bytes, &col_bounds, FormatPolicy::AllowDraft)
                    .expect("endorsement");
            let chain = verify_policy_chain(
                &col_id,
                PolicyChainInput::new(
                    &genesis_bytes,
                    &[PolicyChainStep {
                        raw_policy_bytes: &raw_bytes,
                        endorsement: &endorsement,
                    }],
                ),
                None,
                &obj_bounds,
                &col_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_governance,
            )
            .unwrap_or_else(|e| panic!("`{id}` verify failed: {e}"));
            assert_eq!(
                chain.active_policy_seq(),
                entry.field("policy_seq").as_u64()
            );
            assert_eq!(chain.active_policy_cid(), &expected_cid);
            assert_eq!(
                chain.active_hash_algorithm().as_u8(),
                entry.field("epoch_hash_algorithm").as_u8()
            );

            // Re-encoding under P0.next_policy_format reproduces exact bytes and CID.
            let p0 = &chain.entries()[0].record;
            let reencoded = encode_successor_policy_object(
                chain.active_policy(),
                p0.next_policy_format(),
                &obj_bounds,
                &col_bounds,
                FormatPolicy::AllowDraft,
            )
            .expect("reencode successor");
            assert_eq!(reencoded.raw_bytes, raw_bytes, "`{id}` reencode drifted");
            assert_eq!(reencoded.policy_cid, expected_cid);
        }
        "policy_migration_chain" => {
            let col_id =
                CollectionId::from_text(entry.field("collection_id").as_str()).expect("col id");
            let expected_cid =
                Cid::from_text(entry.field("policy_cid").as_str()).expect("policy cid");
            let genesis_bytes = read_rel_fixture(entry.field("genesis_file").as_str());
            let owned = load_steps_owned(entry.field("steps").as_array(), &col_bounds);
            let steps: Vec<PolicyChainStep<'_>> = owned
                .iter()
                .map(|(raw, end)| PolicyChainStep {
                    raw_policy_bytes: raw,
                    endorsement: end,
                })
                .collect();
            let chain = verify_policy_chain(
                &col_id,
                PolicyChainInput::new(&genesis_bytes, &steps),
                None,
                &obj_bounds,
                &col_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_governance,
            )
            .unwrap_or_else(|e| panic!("`{id}` migration chain failed: {e}"));
            assert_eq!(
                chain.active_policy_seq(),
                entry.field("policy_seq").as_u64()
            );
            assert_eq!(chain.active_policy_cid(), &expected_cid);
            assert_eq!(
                chain.active_hash_algorithm().as_u8(),
                entry.field("epoch_hash_algorithm").as_u8()
            );

            // Re-encoding migrated P2 under P1.next_policy_format reproduces exact bytes and SHA-512 CID.
            let prev = &chain.entries()[chain.entries().len() - 2].record;
            let reencoded = encode_successor_policy_object(
                chain.active_policy(),
                prev.next_policy_format(),
                &obj_bounds,
                &col_bounds,
                FormatPolicy::AllowDraft,
            )
            .expect("reencode migrated policy");
            assert_eq!(reencoded.raw_bytes, raw_bytes);
            assert_eq!(reencoded.policy_cid, expected_cid);
        }
        "policy_endorsement" => {
            let end = decode_policy_endorsement(&raw_bytes, &col_bounds, FormatPolicy::AllowDraft)
                .unwrap_or_else(|e| panic!("`{id}` decode failed: {e}"));
            assert_eq!(
                end.collection_id().to_text(),
                entry.field("collection_id").as_str()
            );
            assert_eq!(end.policy_seq(), entry.field("policy_seq").as_u64());
            assert_eq!(
                end.policy_cid().to_text(),
                entry.field("policy_cid").as_str()
            );
            assert_eq!(
                end.governance_signatures().len(),
                entry.field("signer_count").as_usize()
            );
            let transcript = policy_endorsement_signing_transcript(
                end.collection_id(),
                end.policy_seq(),
                end.policy_cid(),
            );
            assert_eq!(
                encode_hex(&transcript),
                entry.field("expected_transcript_hex").as_str(),
                "`{id}` transcript mismatch"
            );
            if entry.field("fixture_sig_convention").as_str() == "sha256_role_pk_transcript" {
                for gs in end.governance_signatures() {
                    assert!(
                        fixture_verify_governance(
                            &gs.public_key,
                            &transcript,
                            gs.signature.as_bytes()
                        ),
                        "`{id}` governance fixture signature failed"
                    );
                }
            }
            let reencoded = encode_policy_endorsement(&end, &col_bounds, FormatPolicy::AllowDraft)
                .expect("reencode endorsement");
            assert_eq!(reencoded, raw_bytes, "`{id}` round-trip drifted");
        }
        "signed_head" => {
            let head = decode_signed_head(&raw_bytes, &col_bounds, FormatPolicy::AllowDraft)
                .unwrap_or_else(|e| panic!("`{id}` decode failed: {e}"));
            assert_eq!(
                head.collection_id().to_text(),
                entry.field("collection_id").as_str()
            );
            assert_eq!(head.policy_seq(), entry.field("policy_seq").as_u64());
            assert_eq!(
                head.policy_cid().to_text(),
                entry.field("policy_cid").as_str()
            );
            assert_eq!(
                head.seq(),
                entry.field("seq").as_str().parse::<u64>().expect("u64 seq")
            );
            assert_eq!(
                head.target_cid().to_text(),
                entry.field("target_cid").as_str()
            );
            let transcript = signed_head_signing_transcript(&head);
            assert_eq!(
                encode_hex(&transcript),
                entry.field("expected_transcript_hex").as_str(),
                "`{id}` transcript mismatch"
            );
            let epoch_alg = HashAlgorithm::from_u8(entry.field("epoch_hash_algorithm").as_u8());
            let head_hash = compute_signed_head_hash(&head, epoch_alg, FormatPolicy::AllowDraft)
                .expect("head_hash");
            assert_eq!(
                head_hash.to_hex(),
                entry.field("expected_head_hash_hex").as_str(),
                "`{id}` head_hash mismatch"
            );

            // Round-trip encode
            let reencoded = encode_signed_head(&head, &col_bounds, FormatPolicy::AllowDraft)
                .expect("reencode head");
            assert_eq!(reencoded, raw_bytes, "`{id}` round-trip drifted");

            // Full chain + clock-free SignedHead verification
            let col_id =
                CollectionId::from_text(entry.field("collection_id").as_str()).expect("col id");
            let genesis_bytes = read_rel_fixture(entry.field("genesis_file").as_str());
            let owned = load_steps_owned(entry.field("steps").as_array(), &col_bounds);
            let steps: Vec<PolicyChainStep<'_>> = owned
                .iter()
                .map(|(raw, end)| PolicyChainStep {
                    raw_policy_bytes: raw,
                    endorsement: end,
                })
                .collect();
            let chain = verify_policy_chain(
                &col_id,
                PolicyChainInput::new(&genesis_bytes, &steps),
                None,
                &obj_bounds,
                &col_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_governance,
            )
            .expect("verify chain for head");

            let local_pos = entry.opt_field("local_head_pos").map(parse_head_pos);
            let verified = verify_signed_head(
                &head,
                &chain,
                local_pos,
                &col_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_publisher,
            )
            .unwrap_or_else(|e| panic!("`{id}` verify_signed_head failed: {e}"));
            assert_eq!(verified.head_hash, head_hash);
            if let Some(exp_ord) = entry.opt_field("expected_ordering").map(Json::as_str) {
                let expected_ordering = match exp_ord {
                    "advances" => HeadOrdering::Advances,
                    "equal" => HeadOrdering::Equal,
                    other => panic!("unknown ordering `{other}`"),
                };
                assert_eq!(verified.ordering, expected_ordering, "`{id}`");
            }

            // Rejecting verifier callback always fails with InvalidSignature (no permissive fallback).
            let rej = verify_signed_head(
                &head,
                &chain,
                local_pos,
                &col_bounds,
                FormatPolicy::AllowDraft,
                |_, _, _| false,
            )
            .expect_err("rejecting callback must fail");
            assert!(
                matches!(
                    rej,
                    CollectionError::InvalidSignature {
                        role: ThresholdRole::Publisher,
                        ..
                    }
                ),
                "`{id}` expected InvalidSignature, got {rej:?}"
            );

            // Soft freshness checks (independent of clock-free verification!)
            for fc in entry.field("freshness_checks").as_array() {
                let now = fc.field("now").as_str().parse::<u64>().expect("now u64");
                let actual = evaluate_head_freshness(&head, now);
                match fc.field("status").as_str() {
                    "unbounded" => assert_eq!(actual, HeadFreshness::Unbounded, "`{id}`"),
                    "fresh" => {
                        let delta = fc.field("delta").as_str().parse::<u64>().unwrap();
                        assert_eq!(
                            actual,
                            HeadFreshness::Fresh {
                                valid_until: head.valid_until().unwrap(),
                                remaining_secs: delta,
                            },
                            "`{id}`"
                        );
                        assert!(!actual.is_stale());
                        assert_eq!(actual.warning_banner(), None);
                    }
                    "stale" => {
                        let delta = fc.field("delta").as_str().parse::<u64>().unwrap();
                        assert_eq!(
                            actual,
                            HeadFreshness::Stale {
                                valid_until: head.valid_until().unwrap(),
                                overdue_secs: delta,
                            },
                            "`{id}`"
                        );
                        assert!(actual.is_stale());
                        assert_eq!(actual.warning_banner(), Some(STALE_HEAD_WARNING_BANNER));
                        assert!(format!("{actual}").contains(STALE_HEAD_WARNING_BANNER));
                    }
                    other => panic!("unknown freshness status `{other}`"),
                }
            }
        }
        other => panic!("unknown positive vector kind `{other}` in `{id}`"),
    }
}

fn assert_expected_error(
    id: &str,
    actual: &CollectionError,
    expected: &Json,
    expected_fault: &str,
) {
    assert_eq!(
        actual.fault_attribution(),
        parse_fault(expected_fault),
        "vector `{id}` fault attribution mismatch for {actual:?}"
    );
    match expected.field("variant").as_str() {
        "MalformedEncoding" => assert!(
            matches!(actual, CollectionError::MalformedEncoding { .. }),
            "`{id}` expected MalformedEncoding, got {actual:?}"
        ),
        "UnsupportedFormat" => assert_eq!(
            actual,
            &CollectionError::UnsupportedFormat {
                field: parse_format_field(expected.field("field").as_str()),
                id: expected.field("id").as_u8(),
                reason: parse_reason(expected.field("reason").as_str()),
            },
            "`{id}`"
        ),
        "NonCanonicalFormat" => assert_eq!(
            actual,
            &CollectionError::NonCanonicalFormat {
                field: parse_format_field(expected.field("field").as_str()),
                expected: expected.field("expected").as_u8(),
                actual: expected.field("actual").as_u8(),
            },
            "`{id}`"
        ),
        "NonCanonicalSchema" => {
            let CollectionError::NonCanonicalSchema(pair) = actual else {
                panic!("{id}: expected a schema pin mismatch, got {actual}");
            };
            let schema = |field| Schema {
                schema_version: expected.field(field).as_u64(),
                ..collective_object::POLICY_RECORD_V1
            };
            assert_eq!(pair.expected.as_schema(), schema("expected_version"));
            assert_eq!(pair.actual.as_schema(), schema("actual_version"));
        }
        "LinkMismatch" => assert!(
            matches!(actual, CollectionError::LinkMismatch { .. }),
            "`{id}` expected LinkMismatch, got {actual:?}"
        ),
        "GenesisBindingMismatch" => assert!(
            matches!(actual, CollectionError::GenesisBindingMismatch { .. }),
            "`{id}` expected GenesisBindingMismatch, got {actual:?}"
        ),
        "CidMismatch" => assert!(
            matches!(actual, CollectionError::CidMismatch { .. }),
            "`{id}` expected CidMismatch, got {actual:?}"
        ),
        "UnsortedOrDuplicateKeys" => assert_eq!(
            actual,
            &CollectionError::UnsortedOrDuplicateKeys {
                field: parse_key_list_field(expected.field("field").as_str()),
                index: expected.field("index").as_usize(),
                kind: parse_order_kind(expected.field("order_kind").as_str()),
            },
            "`{id}`"
        ),
        "InvalidThreshold" => assert!(
            matches!(
                actual,
                CollectionError::InvalidThreshold { role, .. }
                if *role == parse_role(expected.field("role").as_str())
            ),
            "`{id}` expected InvalidThreshold, got {actual:?}"
        ),
        "UnexpectedRecordKind" => assert_eq!(
            actual,
            &CollectionError::UnexpectedRecordKind {
                expected: parse_record_kind(expected.field("expected").as_str()),
                actual: parse_record_kind(expected.field("actual").as_str()),
            },
            "`{id}`"
        ),
        "InvalidSignature" => assert_eq!(
            actual,
            &CollectionError::InvalidSignature {
                role: parse_role(expected.field("role").as_str()),
                index: expected.field("index").as_usize(),
            },
            "`{id}`"
        ),
        "UnauthorizedSigner" => assert_eq!(
            actual,
            &CollectionError::UnauthorizedSigner {
                role: parse_role(expected.field("role").as_str()),
                index: expected.field("index").as_usize(),
            },
            "`{id}`"
        ),
        "InsufficientQuorum" => assert_eq!(
            actual,
            &CollectionError::InsufficientQuorum {
                role: parse_role(expected.field("role").as_str()),
                verified: expected.field("verified").as_usize(),
                required: expected.field("required").as_usize(),
            },
            "`{id}`"
        ),
        "PolicySequenceMismatch" => assert_eq!(
            actual,
            &CollectionError::PolicySequenceMismatch {
                expected: expected.field("expected").as_u64(),
                actual: expected.field("actual").as_u64(),
            },
            "`{id}`"
        ),
        "PolicyRollback" => assert_eq!(
            actual,
            &CollectionError::PolicyRollback {
                incoming_policy_seq: expected.field("incoming_policy_seq").as_u64(),
                accepted_policy_seq: expected.field("accepted_policy_seq").as_u64(),
            },
            "`{id}`"
        ),
        "HeadSeqBelowPolicyMin" => assert_eq!(
            actual,
            &CollectionError::HeadSeqBelowPolicyMin {
                seq: expected.field("seq").as_str().parse::<u64>().unwrap(),
                min_head_seq: expected
                    .field("min_head_seq")
                    .as_str()
                    .parse::<u64>()
                    .unwrap(),
            },
            "`{id}`"
        ),
        "HeadRollback" => assert_eq!(
            actual,
            &CollectionError::HeadRollback {
                incoming: HeadPosition::new(
                    expected.field("incoming_policy_seq").as_u64(),
                    expected
                        .field("incoming_seq")
                        .as_str()
                        .parse::<u64>()
                        .unwrap(),
                ),
                floor: HeadPosition::new(
                    expected.field("floor_policy_seq").as_u64(),
                    expected.field("floor_seq").as_str().parse::<u64>().unwrap(),
                ),
            },
            "`{id}`"
        ),
        other => panic!("unhandled expected error variant `{other}` in `{id}`"),
    }
}

fn verify_malformed_vector(entry: &Json) {
    let id = entry.field("id").as_str();
    let kind = entry.field("kind").as_str();
    let raw_bytes = load_and_verify_fixture_bytes(entry);
    let policy = parse_policy(entry);
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let col_bounds = CollectionBounds::DRAFT_DEFAULT;

    let actual_err = match kind {
        "collection_id" => CollectionId::from_canonical_bytes(&raw_bytes)
            .expect_err(&format!("`{id}` must fail binary CollectionId decode")),
        "collection_id_text" => {
            let text = std::str::from_utf8(&raw_bytes).expect("utf8 text");
            CollectionId::from_text(text)
                .expect_err(&format!("`{id}` must fail CollectionId text decode"))
        }
        "collection_id_verify_policy" => {
            let col_id = CollectionId::from_canonical_bytes(&raw_bytes).expect("parse col id");
            col_id
                .check_verifiable(policy)
                .expect_err(&format!("`{id}` must fail check_verifiable"))
        }
        "policy_format_spec" => decode_policy_format_spec(&raw_bytes, policy)
            .expect_err(&format!("`{id}` must fail PolicyFormatSpec decode")),
        "policy_record_payload" => {
            decode_policy_record_payload(&raw_bytes, &obj_bounds, &col_bounds, policy)
                .expect_err(&format!("`{id}` must fail PolicyRecord payload decode"))
        }
        "policy_endorsement" => decode_policy_endorsement(&raw_bytes, &col_bounds, policy)
            .expect_err(&format!("`{id}` must fail PolicyEndorsement decode")),
        "policy_chain" => {
            let col_id =
                CollectionId::from_text(entry.field("collection_id").as_str()).expect("col id");
            let genesis_bytes = match entry.opt_field("genesis_file") {
                Some(gf) => read_rel_fixture(gf.as_str()),
                None => raw_bytes,
            };
            let owned = load_steps_owned(entry.field("steps").as_array(), &col_bounds);
            let steps: Vec<PolicyChainStep<'_>> = owned
                .iter()
                .map(|(raw, end)| PolicyChainStep {
                    raw_policy_bytes: raw,
                    endorsement: end,
                })
                .collect();
            let anchor = entry.opt_field("anchor").map(|a| {
                PolicyAnchor::new(
                    a.field("policy_seq").as_u64(),
                    Cid::from_text(a.field("policy_cid").as_str()).expect("anchor cid"),
                )
            });
            verify_policy_chain(
                &col_id,
                PolicyChainInput::new(&genesis_bytes, &steps),
                anchor.as_ref(),
                &obj_bounds,
                &col_bounds,
                policy,
                fixture_verify_governance,
            )
            .expect_err(&format!("`{id}` must fail verify_policy_chain"))
        }
        "policy_chain_step" => {
            let col_id =
                CollectionId::from_text(entry.field("collection_id").as_str()).expect("col id");
            let genesis_bytes = read_rel_fixture(entry.field("genesis_file").as_str());
            let step_policy_bytes = read_rel_fixture(entry.field("policy_file").as_str());
            let endorsement = decode_policy_endorsement(&raw_bytes, &col_bounds, policy)
                .expect("decode endorsement");
            verify_policy_chain(
                &col_id,
                PolicyChainInput::new(
                    &genesis_bytes,
                    &[PolicyChainStep {
                        raw_policy_bytes: &step_policy_bytes,
                        endorsement: &endorsement,
                    }],
                ),
                None,
                &obj_bounds,
                &col_bounds,
                policy,
                fixture_verify_governance,
            )
            .expect_err(&format!("`{id}` must fail verify_policy_chain"))
        }
        "signed_head_decode" => decode_signed_head(&raw_bytes, &col_bounds, policy)
            .expect_err(&format!("`{id}` must fail decode_signed_head")),
        "signed_head_verify" => {
            let head = decode_signed_head(&raw_bytes, &col_bounds, FormatPolicy::AllowDraft)
                .expect("decode head for verify");
            let col_id =
                CollectionId::from_text(entry.field("collection_id").as_str()).expect("col id");
            let genesis_bytes = read_rel_fixture(entry.field("genesis_file").as_str());
            let owned = load_steps_owned(entry.field("steps").as_array(), &col_bounds);
            let steps: Vec<PolicyChainStep<'_>> = owned
                .iter()
                .map(|(raw, end)| PolicyChainStep {
                    raw_policy_bytes: raw,
                    endorsement: end,
                })
                .collect();
            let chain = verify_policy_chain(
                &col_id,
                PolicyChainInput::new(&genesis_bytes, &steps),
                None,
                &obj_bounds,
                &col_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_governance,
            )
            .expect("verify chain");
            let local_pos = entry.opt_field("local_head_pos").map(parse_head_pos);
            verify_signed_head(
                &head,
                &chain,
                local_pos,
                &col_bounds,
                policy,
                fixture_verify_publisher,
            )
            .expect_err(&format!("`{id}` must fail verify_signed_head"))
        }
        other => panic!("unknown malformed vector kind `{other}` in `{id}`"),
    };

    assert_expected_error(
        id,
        &actual_err,
        entry.field("expected_error"),
        entry.field("expected_fault").as_str(),
    );
}

#[test]
fn manifest_covers_all_committed_bin_fixtures_without_orphans() {
    let manifest = load_manifest();
    let mut referenced = BTreeSet::new();
    for section in ["valid", "boundary", "malformed"] {
        for entry in manifest.field(section).as_array() {
            let rel = entry.field("file").as_str().to_string();
            assert!(
                referenced.insert(rel.clone()),
                "duplicate manifest reference to `{rel}`"
            );
        }
    }

    let mut on_disk = BTreeSet::new();
    for dir in ["valid", "boundary", "malformed"] {
        let full_dir = vectors_dir().join(dir);
        for item in fs::read_dir(&full_dir).expect("read vector dir") {
            let item = item.expect("dir entry");
            let name = item.file_name().to_string_lossy().into_owned();
            if name.ends_with(".bin") {
                on_disk.insert(format!("{dir}/{name}"));
            }
        }
    }

    assert_eq!(
        referenced, on_disk,
        "manifest.json fixture set must match committed .bin files with zero orphans"
    );
}

#[test]
fn valid_vectors_encode_decode_verify_and_round_trip_to_exact_bytes() {
    let manifest = load_manifest();
    let entries = manifest.field("valid").as_array();
    assert!(!entries.is_empty());
    for entry in entries {
        verify_positive_vector(entry);
    }
}

#[test]
fn boundary_vectors_encode_decode_verify_and_round_trip_to_exact_bytes() {
    let manifest = load_manifest();
    let entries = manifest.field("boundary").as_array();
    assert!(!entries.is_empty());
    for entry in entries {
        verify_positive_vector(entry);
    }
}

#[test]
fn malformed_vectors_reject_with_exact_error_variant_and_fault_attribution() {
    let manifest = load_manifest();
    let entries = manifest.field("malformed").as_array();
    assert!(!entries.is_empty());
    for entry in entries {
        verify_malformed_vector(entry);
    }
}

#[test]
fn end_to_end_subset_independence_key_role_separation_and_two_epoch_migration() {
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let col_bounds = CollectionBounds::DRAFT_DEFAULT;

    let col_id =
        CollectionId::from_canonical_bytes(&read_rel_fixture("valid/collection-id-sha256.bin"))
            .expect("col_id");
    let p0_raw = read_rel_fixture("valid/policy-genesis-v0-object.bin");
    let p1_raw = read_rel_fixture("valid/policy-successor-v1-object.bin");
    let p2_raw = read_rel_fixture("valid/policy-migration-v2-sha512-object.bin");
    let end1_ab = decode_policy_endorsement(
        &read_rel_fixture("valid/policy-endorsement-v1-quorum-ab.bin"),
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("end1_ab");
    let end1_ac = decode_policy_endorsement(
        &read_rel_fixture("valid/policy-endorsement-v1-quorum-ac.bin"),
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("end1_ac");
    let end2 = decode_policy_endorsement(
        &read_rel_fixture("valid/policy-endorsement-v2-sha512.bin"),
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("end2");

    // 1. Both steward subsets (G1+G2 and G1+G3) verify to the exact same P1 CID and support P2.
    let chain_ab = verify_policy_chain(
        &col_id,
        PolicyChainInput::new(
            &p0_raw,
            &[
                PolicyChainStep {
                    raw_policy_bytes: &p1_raw,
                    endorsement: &end1_ab,
                },
                PolicyChainStep {
                    raw_policy_bytes: &p2_raw,
                    endorsement: &end2,
                },
            ],
        ),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("chain via A+B");
    let chain_ac = verify_policy_chain(
        &col_id,
        PolicyChainInput::new(
            &p0_raw,
            &[
                PolicyChainStep {
                    raw_policy_bytes: &p1_raw,
                    endorsement: &end1_ac,
                },
                PolicyChainStep {
                    raw_policy_bytes: &p2_raw,
                    endorsement: &end2,
                },
            ],
        ),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("chain via A+C");
    assert_eq!(
        chain_ab.entries()[1].policy_cid,
        chain_ac.entries()[1].policy_cid
    );
    assert_eq!(chain_ab.active_policy_cid(), chain_ac.active_policy_cid());
    assert_eq!(
        chain_ab.active_hash_algorithm(),
        HashAlgorithm::DRAFT_SHA512
    );

    // 2. Role separation: passing publisher signature fixture verification logic
    // as governance verifier must fail deterministically (no permissive fallback).
    let wrong_role_err = verify_policy_chain(
        &col_id,
        PolicyChainInput::new(
            &p0_raw,
            &[PolicyChainStep {
                raw_policy_bytes: &p1_raw,
                endorsement: &end1_ab,
            }],
        ),
        None,
        &obj_bounds,
        &col_bounds,
        FormatPolicy::AllowDraft,
        |pk, tr, sig| {
            let mut h = Sha256::new();
            h.update(FIXTURE_PUB_SIG_DOMAIN);
            h.update(pk.as_bytes());
            h.update(tr);
            h.finalize().as_slice() == sig
        },
    )
    .expect_err("wrong role domain must fail");
    assert_eq!(
        wrong_role_err,
        CollectionError::InvalidSignature {
            role: ThresholdRole::Governance,
            index: 0,
        }
    );

    // 3. SignedHead at (2, 1) under migrated SHA-512 epoch verifies cleanly and
    // carries zero decryption keys.
    let head2 = decode_signed_head(
        &read_rel_fixture("valid/signed-head-epoch2-sha512.bin"),
        &col_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("head2");
    let verified_head2 = verify_signed_head(
        &head2,
        &chain_ab,
        Some(HeadPosition::new(1, u64::MAX)),
        &col_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_publisher,
    )
    .expect("(2, 1) advances past (1, u64::MAX)");
    assert_eq!(verified_head2.ordering, HeadOrdering::Advances);
    assert_eq!(
        verified_head2.head_hash.hash_algorithm(),
        HashAlgorithm::DRAFT_SHA512
    );
}

#[test]
fn typed_verifiers_enforce_aggregate_wire_size_bounds_before_signature_callbacks() {
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let default_bounds = CollectionBounds::DRAFT_DEFAULT;

    let col_id =
        CollectionId::from_canonical_bytes(&read_rel_fixture("valid/collection-id-sha256.bin"))
            .expect("col_id");
    let p0_raw = read_rel_fixture("valid/policy-genesis-v0-object.bin");
    let p1_raw = read_rel_fixture("valid/policy-successor-v1-object.bin");
    let end1_raw = read_rel_fixture("valid/policy-endorsement-v1-quorum-ab.bin");
    let end1 = decode_policy_endorsement(&end1_raw, &default_bounds, FormatPolicy::AllowDraft)
        .expect("decode end1");

    // PolicyEndorsement: exact wire length verifies; 1 byte below rejects before callback.
    let exact_end_bounds = CollectionBounds {
        max_endorsement_bytes: end1_raw.len(),
        ..default_bounds
    };
    let chain = verify_policy_chain(
        &col_id,
        PolicyChainInput::new(
            &p0_raw,
            &[PolicyChainStep {
                raw_policy_bytes: &p1_raw,
                endorsement: &end1,
            }],
        ),
        None,
        &obj_bounds,
        &exact_end_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("exact max_endorsement_bytes must verify");
    assert_eq!(chain.active_policy_seq(), 1);

    let tight_end_bounds = CollectionBounds {
        max_endorsement_bytes: end1_raw.len() - 1,
        ..default_bounds
    };
    let mut gov_calls = 0usize;
    let end_err = verify_policy_chain(
        &col_id,
        PolicyChainInput::new(
            &p0_raw,
            &[PolicyChainStep {
                raw_policy_bytes: &p1_raw,
                endorsement: &end1,
            }],
        ),
        None,
        &obj_bounds,
        &tight_end_bounds,
        FormatPolicy::AllowDraft,
        |pk, tr, sig| {
            gov_calls += 1;
            fixture_verify_governance(pk, tr, sig)
        },
    )
    .expect_err("endorsement 1 byte over max_endorsement_bytes must fail");
    assert_eq!(
        end_err,
        CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EndorsementBytes,
            actual: end1_raw.len(),
            limit: end1_raw.len() - 1,
        }
    );
    assert_eq!(
        end_err.fault_attribution(),
        CollectionFaultAttribution::Protocol
    );
    assert_eq!(
        gov_calls, 0,
        "governance signature callback must not run when max_endorsement_bytes is exceeded"
    );

    // SignedHead: exact wire length verifies; 1 byte below rejects before callback.
    let chain0 = verify_policy_chain(
        &col_id,
        PolicyChainInput::genesis_only(&p0_raw),
        None,
        &obj_bounds,
        &default_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("chain0");
    let head0_raw = read_rel_fixture("valid/signed-head-epoch0-seq1.bin");
    let head0 = decode_signed_head(&head0_raw, &default_bounds, FormatPolicy::AllowDraft)
        .expect("decode head0");

    let exact_head_bounds = CollectionBounds {
        max_signed_head_bytes: head0_raw.len(),
        ..default_bounds
    };
    let verified = verify_signed_head(
        &head0,
        &chain0,
        None,
        &exact_head_bounds,
        FormatPolicy::AllowDraft,
        fixture_verify_publisher,
    )
    .expect("exact max_signed_head_bytes must verify");
    assert_eq!(verified.position, HeadPosition::new(0, 1));

    let tight_head_bounds = CollectionBounds {
        max_signed_head_bytes: head0_raw.len() - 1,
        ..default_bounds
    };
    let mut pub_calls = 0usize;
    let head_err = verify_signed_head(
        &head0,
        &chain0,
        None,
        &tight_head_bounds,
        FormatPolicy::AllowDraft,
        |pk, tr, sig| {
            pub_calls += 1;
            fixture_verify_publisher(pk, tr, sig)
        },
    )
    .expect_err("head 1 byte over max_signed_head_bytes must fail");
    assert_eq!(
        head_err,
        CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::SignedHeadBytes,
            actual: head0_raw.len(),
            limit: head0_raw.len() - 1,
        }
    );
    assert_eq!(
        head_err.fault_attribution(),
        CollectionFaultAttribution::Protocol
    );
    assert_eq!(
        pub_calls, 0,
        "publisher signature callback must not run when max_signed_head_bytes is exceeded"
    );
}
