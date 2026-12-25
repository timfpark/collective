//! Conformance tests locking `collective-object::collection::conflict` against
//! the independently generated language-neutral fixtures under
//! `spec/vectors/draft-collection-conflict-v0/` (ADR 0004, ADR 0009, ADR 0010,
//! ADR 0013).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use collective_object::{
    Cid, CollectionBoundKind, CollectionBounds, CollectionError, CollectionFaultAttribution,
    CollectionFormatField, CollectionId, CollectionRecordKind, ConflictBounds, FormatPolicy,
    GovernancePublicKey, HeadConflictClassification, HeadPosition, LinkOrderViolation,
    ObjectBounds, PolicyChainInput, PolicyChainStep, PolicyConflictClassification,
    PublisherPublicKey, ThresholdRole, UnsupportedFormatReason, VerifiedPolicyChain,
    classify_head_conflict, classify_policy_conflict, decode_concurrent_head_conflict,
    decode_equivocation_proof, decode_governance_fork_conflict, decode_policy_endorsement,
    decode_policy_equivocation_proof, encode_concurrent_head_conflict, encode_equivocation_proof,
    encode_governance_fork_conflict, encode_policy_equivocation_proof,
    verify_concurrent_head_conflict, verify_equivocation_proof, verify_governance_fork_conflict,
    verify_policy_chain, verify_policy_equivocation_proof,
};
use sha2::{Digest, Sha256};

const FIXTURE_GOV_SIG_DOMAIN: &[u8] = b"fixture-gov-sig-v1\x00";
const FIXTURE_PUB_SIG_DOMAIN: &[u8] = b"fixture-pub-sig-v1\x00";

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/draft-collection-conflict-v0")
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
            Self::String(s) => s.parse::<u64>().expect("valid u64 string"),
            other => panic!("expected JSON number/u64-string, got {other:?}"),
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

fn fixture_verify_publisher_repeat16(
    pk: &PublisherPublicKey,
    transcript: &[u8],
    sig: &[u8],
) -> bool {
    let mut h = Sha256::new();
    h.update(FIXTURE_PUB_SIG_DOMAIN);
    h.update(pk.as_bytes());
    h.update(transcript);
    let base = h.finalize();
    if sig.len() != 512 {
        return false;
    }
    sig.as_chunks::<32>()
        .0
        .iter()
        .all(|chunk| chunk == base.as_slice())
}

fn load_manifest() -> Json {
    let manifest_path = vectors_dir().join("manifest.json");
    let raw = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", manifest_path.display()));
    let manifest = JsonParser::parse(&raw);
    assert_eq!(
        manifest.field("format").as_str(),
        "draft-collection-conflict-v0"
    );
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

fn load_context_chain(entry: &Json) -> VerifiedPolicyChain {
    let gen_raw = read_rel_fixture(entry.field("context_genesis").as_str());
    let col_id = CollectionId::from_genesis_policy_bytes(
        collective_object::CollectionIdVersion::DRAFT_V1,
        collective_object::HashAlgorithm::DRAFT_SHA256,
        &gen_raw,
        FormatPolicy::AllowDraft,
    )
    .expect("derive context CollectionId");

    let mut succ_raws = Vec::new();
    let mut succ_ends = Vec::new();
    if let Some(succs) = entry.opt_field("context_successors") {
        for pair in succs.as_array() {
            let pair_arr = pair.as_array();
            assert_eq!(pair_arr.len(), 2);
            let raw = read_rel_fixture(pair_arr[0].as_str());
            let end_raw = read_rel_fixture(pair_arr[1].as_str());
            let end = decode_policy_endorsement(
                &end_raw,
                &CollectionBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("decode context endorsement");
            succ_raws.push(raw);
            succ_ends.push(end);
        }
    }
    let steps: Vec<PolicyChainStep<'_>> = succ_raws
        .iter()
        .zip(succ_ends.iter())
        .map(|(r, e)| PolicyChainStep {
            raw_policy_bytes: r.as_slice(),
            endorsement: e,
        })
        .collect();

    verify_policy_chain(
        &col_id,
        PolicyChainInput::new(&gen_raw, &steps),
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("verify context policy chain")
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
        "PolicyVersion" => CollectionFormatField::PolicyVersion,
        "EndorsementVersion" => CollectionFormatField::EndorsementVersion,
        "HeadVersion" => CollectionFormatField::HeadVersion,
        "PrevHeadHashAlgorithm" => CollectionFormatField::PrevHeadHashAlgorithm,
        "ConflictVersion" => CollectionFormatField::ConflictVersion,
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
        "EquivocationProof" => CollectionRecordKind::EquivocationProof,
        "ConcurrentHeadConflict" => CollectionRecordKind::ConcurrentHeadConflict,
        "PolicyEquivocationProof" => CollectionRecordKind::PolicyEquivocationProof,
        "GovernanceForkConflict" => CollectionRecordKind::GovernanceForkConflict,
        other => panic!("unknown CollectionRecordKind `{other}`"),
    }
}

fn parse_bound_kind(name: &str) -> CollectionBoundKind {
    match name {
        "HeadConflictCandidates" => CollectionBoundKind::HeadConflictCandidates,
        "PolicyConflictCandidates" => CollectionBoundKind::PolicyConflictCandidates,
        "EquivocationProofBytes" => CollectionBoundKind::EquivocationProofBytes,
        "ConcurrentHeadConflictBytes" => CollectionBoundKind::ConcurrentHeadConflictBytes,
        "PolicyEquivocationProofBytes" => CollectionBoundKind::PolicyEquivocationProofBytes,
        "GovernanceForkConflictBytes" => CollectionBoundKind::GovernanceForkConflictBytes,
        other => panic!("unknown CollectionBoundKind `{other}`"),
    }
}

fn parse_violation(name: &str) -> LinkOrderViolation {
    match name {
        "Duplicate" => LinkOrderViolation::Duplicate,
        "Unsorted" => LinkOrderViolation::Unsorted,
        other => panic!("unknown LinkOrderViolation `{other}`"),
    }
}

fn verify_positive_vector(entry: &Json) {
    let id = entry.field("id").as_str();
    let kind = entry.field("kind").as_str();
    let raw = load_and_verify_fixture_bytes(entry);
    let chain = load_context_chain(entry);
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let coll_bounds = CollectionBounds::DRAFT_DEFAULT;
    let conf_bounds = ConflictBounds::DRAFT_DEFAULT;
    let use_repeat16 = entry
        .opt_field("sig_convention")
        .is_some_and(|v| v.as_str() == "repeat16_sha256");

    let verify_pub = |pk: &PublisherPublicKey, tr: &[u8], sig: &[u8]| -> bool {
        if use_repeat16 {
            fixture_verify_publisher_repeat16(pk, tr, sig)
        } else {
            fixture_verify_publisher(pk, tr, sig)
        }
    };

    match kind {
        "equivocation_proof" => {
            let decoded = decode_equivocation_proof(
                &raw,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode failed: {e}"));
            let reencoded = encode_equivocation_proof(
                &decoded,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` re-encode failed: {e}"));
            assert_eq!(reencoded, raw, "vector `{id}` round-trip mismatch");

            assert_eq!(
                decoded.collection_id().to_text(),
                entry.field("collection_id").as_str(),
                "vector `{id}` collection_id"
            );
            assert_eq!(decoded.policy_seq(), entry.field("policy_seq").as_u64());
            assert_eq!(decoded.seq(), entry.field("seq").as_u64());

            let verified = verify_equivocation_proof(
                &decoded,
                &chain,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
                verify_pub,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` verify failed: {e}"));
            assert_eq!(
                verified.head_a_hash.to_hex(),
                entry.field("head_a_hash").as_str(),
                "vector `{id}` head_a_hash"
            );
            assert_eq!(
                verified.head_b_hash.to_hex(),
                entry.field("head_b_hash").as_str(),
                "vector `{id}` head_b_hash"
            );
            assert_eq!(
                verified.offending_keys.len(),
                entry.field("offending_key_count").as_usize()
            );

            // Re-classifying (head_b, head_a) reversed must reproduce exact wire bytes!
            let classified = classify_head_conflict(
                &[decoded.head_b().clone(), decoded.head_a().clone()],
                &chain,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
                verify_pub,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` classify failed: {e}"));
            let HeadConflictClassification::Equivocation { proof, .. } = classified else {
                panic!("vector `{id}` expected Equivocation classification");
            };
            assert_eq!(proof, decoded, "vector `{id}` order-independent proof");
        }
        "concurrent_head_conflict" => {
            let decoded = decode_concurrent_head_conflict(
                &raw,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode failed: {e}"));
            let reencoded = encode_concurrent_head_conflict(
                &decoded,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` re-encode failed: {e}"));
            assert_eq!(reencoded, raw, "vector `{id}` round-trip mismatch");

            assert_eq!(
                decoded.collection_id().to_text(),
                entry.field("collection_id").as_str()
            );
            assert_eq!(decoded.policy_seq(), entry.field("policy_seq").as_u64());
            assert_eq!(decoded.seq(), entry.field("seq").as_u64());
            assert_eq!(
                decoded.candidates().len(),
                entry.field("candidate_count").as_usize()
            );

            let verified = verify_concurrent_head_conflict(
                &decoded,
                &chain,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
                verify_pub,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` verify failed: {e}"));
            let actual_hashes: Vec<String> = verified
                .candidates
                .iter()
                .map(|c| c.head_hash.to_hex())
                .collect();
            let expected_hashes: Vec<String> = entry
                .field("candidate_hashes")
                .as_array()
                .iter()
                .map(|j| j.as_str().to_owned())
                .collect();
            assert_eq!(actual_hashes, expected_hashes, "vector `{id}` hashes");

            // Reversing candidates through classify_head_conflict reproduces exact conflict!
            let reversed: Vec<_> = decoded.candidates().iter().rev().cloned().collect();
            let classified = classify_head_conflict(
                &reversed,
                &chain,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
                verify_pub,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` classify failed: {e}"));
            let HeadConflictClassification::Concurrent { conflict, .. } = classified else {
                panic!("vector `{id}` expected Concurrent classification");
            };
            assert_eq!(
                conflict, decoded,
                "vector `{id}` order-independent conflict"
            );
        }
        "policy_equivocation_proof" => {
            let decoded = decode_policy_equivocation_proof(
                &raw,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode failed: {e}"));
            let reencoded = encode_policy_equivocation_proof(
                &decoded,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` re-encode failed: {e}"));
            assert_eq!(reencoded, raw, "vector `{id}` round-trip mismatch");

            assert_eq!(
                decoded.collection_id().to_text(),
                entry.field("collection_id").as_str()
            );
            assert_eq!(decoded.policy_seq(), entry.field("policy_seq").as_u64());
            assert_eq!(
                decoded.prev_policy_cid().to_text(),
                entry.field("prev_policy_cid").as_str()
            );

            let raw_a = read_rel_fixture(entry.field("raw_policy_a").as_str());
            let raw_b = read_rel_fixture(entry.field("raw_policy_b").as_str());
            let verified = verify_policy_equivocation_proof(
                &decoded,
                &raw_a,
                &raw_b,
                &chain,
                &obj_bounds,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_governance,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` verify failed: {e}"));
            assert_eq!(
                verified.offending_keys.len(),
                entry.field("offending_key_count").as_usize()
            );

            // Reversing steps through classify_policy_conflict reproduces exact proof!
            let classified = classify_policy_conflict(
                decoded.policy_seq(),
                &[
                    PolicyChainStep {
                        raw_policy_bytes: &raw_b,
                        endorsement: decoded.endorsement_b(),
                    },
                    PolicyChainStep {
                        raw_policy_bytes: &raw_a,
                        endorsement: decoded.endorsement_a(),
                    },
                ],
                &chain,
                &obj_bounds,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_governance,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` classify failed: {e}"));
            let PolicyConflictClassification::Equivocation { proof, .. } = classified else {
                panic!("vector `{id}` expected PolicyEquivocation classification");
            };
            assert_eq!(
                proof, decoded,
                "vector `{id}` order-independent policy proof"
            );
        }
        "governance_fork_conflict" => {
            let decoded = decode_governance_fork_conflict(
                &raw,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode failed: {e}"));
            let reencoded = encode_governance_fork_conflict(
                &decoded,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` re-encode failed: {e}"));
            assert_eq!(reencoded, raw, "vector `{id}` round-trip mismatch");

            assert_eq!(
                decoded.collection_id().to_text(),
                entry.field("collection_id").as_str()
            );
            assert_eq!(decoded.policy_seq(), entry.field("policy_seq").as_u64());
            assert_eq!(
                decoded.prev_policy_cid().to_text(),
                entry.field("prev_policy_cid").as_str()
            );
            assert_eq!(
                decoded.endorsements().len(),
                entry.field("candidate_count").as_usize()
            );

            let raw_bufs: Vec<Vec<u8>> = entry
                .field("raw_policies")
                .as_array()
                .iter()
                .map(|j| read_rel_fixture(j.as_str()))
                .collect();
            let raw_slices: Vec<&[u8]> = raw_bufs.iter().map(Vec::as_slice).collect();
            let verified = verify_governance_fork_conflict(
                &decoded,
                &raw_slices,
                &chain,
                &obj_bounds,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_governance,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` verify failed: {e}"));
            assert_eq!(verified.candidates.len(), decoded.endorsements().len());

            // Reversing steps through classify_policy_conflict reproduces exact fork conflict!
            let reversed_steps: Vec<PolicyChainStep<'_>> = raw_slices
                .iter()
                .zip(decoded.endorsements().iter())
                .rev()
                .map(|(r, e)| PolicyChainStep {
                    raw_policy_bytes: r,
                    endorsement: e,
                })
                .collect();
            let classified = classify_policy_conflict(
                decoded.policy_seq(),
                &reversed_steps,
                &chain,
                &obj_bounds,
                &coll_bounds,
                &conf_bounds,
                FormatPolicy::AllowDraft,
                fixture_verify_governance,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` classify failed: {e}"));
            let PolicyConflictClassification::GovernanceFork { conflict, .. } = classified else {
                panic!("vector `{id}` expected GovernanceFork classification");
            };
            assert_eq!(
                conflict, decoded,
                "vector `{id}` order-independent governance fork"
            );
        }
        other => panic!("unexpected positive vector kind `{other}` in `{id}`"),
    }
}

fn assert_expected_error(id: &str, entry: &Json, err: &CollectionError) {
    let expected_fault = parse_fault(entry.field("expected_fault").as_str());
    assert_eq!(
        err.fault_attribution(),
        expected_fault,
        "vector `{id}` fault attribution mismatch for err={err:?}"
    );

    match entry.field("expected_error").as_str() {
        "MalformedEncoding" => assert!(
            matches!(err, CollectionError::MalformedEncoding { .. }),
            "vector `{id}` expected MalformedEncoding, got {err:?}"
        ),
        "UnexpectedRecordKind" => {
            let expected = parse_record_kind(entry.field("expected_kind").as_str());
            let actual = parse_record_kind(entry.field("actual_kind").as_str());
            assert_eq!(
                *err,
                CollectionError::UnexpectedRecordKind { expected, actual },
                "vector `{id}`"
            );
        }
        "UnsupportedFormat" => {
            let field = parse_format_field(entry.field("expected_field").as_str());
            let expected_id = entry.field("expected_id").as_u8();
            let reason = parse_reason(entry.field("expected_reason").as_str());
            assert_eq!(
                *err,
                CollectionError::UnsupportedFormat {
                    field,
                    id: expected_id,
                    reason,
                },
                "vector `{id}`"
            );
        }
        "NonCanonicalFormat" => {
            let field = parse_format_field(entry.field("expected_field").as_str());
            let expected = entry.field("expected_id").as_u8();
            let actual = entry.field("actual_id").as_u8();
            assert_eq!(
                *err,
                CollectionError::NonCanonicalFormat {
                    field,
                    expected,
                    actual,
                },
                "vector `{id}`"
            );
        }
        "BoundsExceeded" => {
            let kind = parse_bound_kind(entry.field("expected_bound").as_str());
            assert!(
                matches!(err, CollectionError::BoundsExceeded { kind: k, .. } if *k == kind),
                "vector `{id}` expected BoundsExceeded({kind:?}), got {err:?}"
            );
        }
        "UnsortedOrDuplicateCandidates" => {
            let index = entry.field("expected_index").as_usize();
            let kind = parse_violation(entry.field("expected_violation").as_str());
            assert_eq!(
                *err,
                CollectionError::UnsortedOrDuplicateCandidates { index, kind },
                "vector `{id}`"
            );
        }
        "InsufficientConflictCandidates" => assert!(
            matches!(err, CollectionError::InsufficientConflictCandidates { .. }),
            "vector `{id}` expected InsufficientConflictCandidates, got {err:?}"
        ),
        "NoOverlappingSigners" => {
            let role = parse_role(entry.field("expected_role").as_str());
            assert_eq!(
                *err,
                CollectionError::NoOverlappingSigners { role },
                "vector `{id}`"
            );
        }
        "OverlappingSigners" => {
            let role = parse_role(entry.field("expected_role").as_str());
            let candidate_index = entry.field("expected_index").as_usize();
            assert_eq!(
                *err,
                CollectionError::OverlappingSigners {
                    role,
                    candidate_index,
                },
                "vector `{id}`"
            );
        }
        "ConflictPositionMismatch" => assert!(
            matches!(err, CollectionError::ConflictPositionMismatch { .. }),
            "vector `{id}` expected ConflictPositionMismatch, got {err:?}"
        ),
        "PolicyCidMismatch" => assert!(
            matches!(err, CollectionError::PolicyCidMismatch { .. }),
            "vector `{id}` expected PolicyCidMismatch, got {err:?}"
        ),
        "PrevPolicyCidMismatch" => assert!(
            matches!(err, CollectionError::PrevPolicyCidMismatch { .. }),
            "vector `{id}` expected PrevPolicyCidMismatch, got {err:?}"
        ),
        "CollectionIdMismatch" => assert!(
            matches!(err, CollectionError::CollectionIdMismatch { .. }),
            "vector `{id}` expected CollectionIdMismatch, got {err:?}"
        ),
        "PolicySequenceMismatch" => assert!(
            matches!(err, CollectionError::PolicySequenceMismatch { .. }),
            "vector `{id}` expected PolicySequenceMismatch, got {err:?}"
        ),
        "CidMismatch" => assert!(
            matches!(err, CollectionError::CidMismatch { .. }),
            "vector `{id}` expected CidMismatch, got {err:?}"
        ),
        "InvalidSignature" => {
            let role = parse_role(entry.field("expected_role").as_str());
            assert!(
                matches!(err, CollectionError::InvalidSignature { role: r, .. } if *r == role),
                "vector `{id}` expected InvalidSignature({role:?}), got {err:?}"
            );
        }
        "UnauthorizedSigner" => {
            let role = parse_role(entry.field("expected_role").as_str());
            assert!(
                matches!(err, CollectionError::UnauthorizedSigner { role: r, .. } if *r == role),
                "vector `{id}` expected UnauthorizedSigner({role:?}), got {err:?}"
            );
        }
        "InsufficientQuorum" => {
            let role = parse_role(entry.field("expected_role").as_str());
            assert!(
                matches!(err, CollectionError::InsufficientQuorum { role: r, .. } if *r == role),
                "vector `{id}` expected InsufficientQuorum({role:?}), got {err:?}"
            );
        }
        "UnknownPolicyEpoch" => assert!(
            matches!(err, CollectionError::UnknownPolicyEpoch { .. }),
            "vector `{id}` expected UnknownPolicyEpoch, got {err:?}"
        ),
        other => panic!("unhandled expected_error `{other}` in vector `{id}`"),
    }
}

#[test]
fn manifest_covers_all_committed_bin_fixtures_without_orphans() {
    let manifest = load_manifest();
    let mut manifest_files = BTreeSet::new();
    for section in ["fixtures", "valid", "boundary", "malformed"] {
        for entry in manifest.field(section).as_array() {
            let rel = entry.field("file").as_str().to_owned();
            assert!(
                manifest_files.insert(rel.clone()),
                "duplicate manifest file entry `{rel}`"
            );
            load_and_verify_fixture_bytes(entry);
        }
    }

    let mut disk_files = BTreeSet::new();
    for dir in ["fixtures", "valid", "boundary", "malformed"] {
        let path = vectors_dir().join(dir);
        for item in fs::read_dir(&path).expect("read vector dir") {
            let item = item.expect("dir entry");
            let name = item.file_name().into_string().expect("utf8 filename");
            if name.ends_with(".bin") {
                disk_files.insert(format!("{dir}/{name}"));
            }
        }
    }
    assert_eq!(
        disk_files, manifest_files,
        "committed .bin fixtures and manifest.json entries must match 1-to-1"
    );
}

#[test]
fn valid_vectors_encode_decode_verify_and_classify_order_independently() {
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

    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let coll_bounds = CollectionBounds::DRAFT_DEFAULT;

    for entry in entries {
        let id = entry.field("id").as_str();
        let kind = entry.field("kind").as_str();
        let raw = load_and_verify_fixture_bytes(entry);
        let policy = parse_policy(entry);
        let mut conf_bounds = ConflictBounds::DRAFT_DEFAULT;
        if let Some(m) = entry.opt_field("max_head_candidates") {
            conf_bounds.max_head_candidates = m.as_usize();
        }
        if let Some(m) = entry.opt_field("max_policy_candidates") {
            conf_bounds.max_policy_candidates = m.as_usize();
        }

        let err = match kind {
            "equivocation_proof_decode" => {
                decode_equivocation_proof(&raw, &coll_bounds, &conf_bounds, policy)
                    .expect_err(&format!("vector `{id}` should fail decode"))
            }
            "concurrent_head_conflict_decode" => {
                decode_concurrent_head_conflict(&raw, &coll_bounds, &conf_bounds, policy)
                    .expect_err(&format!("vector `{id}` should fail decode"))
            }
            "policy_equivocation_proof_decode" => {
                decode_policy_equivocation_proof(&raw, &coll_bounds, &conf_bounds, policy)
                    .expect_err(&format!("vector `{id}` should fail decode"))
            }
            "governance_fork_conflict_decode" => {
                decode_governance_fork_conflict(&raw, &coll_bounds, &conf_bounds, policy)
                    .expect_err(&format!("vector `{id}` should fail decode"))
            }
            "equivocation_proof_verify" => {
                let decoded = decode_equivocation_proof(&raw, &coll_bounds, &conf_bounds, policy)
                    .unwrap_or_else(|e| panic!("vector `{id}` should decode before verify: {e}"));
                let chain = load_context_chain(entry);
                verify_equivocation_proof(
                    &decoded,
                    &chain,
                    &coll_bounds,
                    &conf_bounds,
                    policy,
                    fixture_verify_publisher,
                )
                .expect_err(&format!("vector `{id}` should fail verify"))
            }
            "policy_equivocation_proof_verify" => {
                let decoded =
                    decode_policy_equivocation_proof(&raw, &coll_bounds, &conf_bounds, policy)
                        .unwrap_or_else(|e| {
                            panic!("vector `{id}` should decode before verify: {e}")
                        });
                let chain = load_context_chain(entry);
                let raw_a = read_rel_fixture(entry.field("raw_policy_a").as_str());
                let raw_b = read_rel_fixture(entry.field("raw_policy_b").as_str());
                let verify_err = verify_policy_equivocation_proof(
                    &decoded,
                    &raw_a,
                    &raw_b,
                    &chain,
                    &obj_bounds,
                    &coll_bounds,
                    &conf_bounds,
                    policy,
                    fixture_verify_governance,
                )
                .expect_err(&format!("vector `{id}` should fail verify"));
                // Also verify classify_policy_conflict rejects identically on format/CID/sig faults!
                if !matches!(verify_err, CollectionError::PrevPolicyCidMismatch { .. }) {
                    let cls_err = classify_policy_conflict(
                        decoded.policy_seq(),
                        &[
                            PolicyChainStep {
                                raw_policy_bytes: &raw_a,
                                endorsement: decoded.endorsement_a(),
                            },
                            PolicyChainStep {
                                raw_policy_bytes: &raw_b,
                                endorsement: decoded.endorsement_b(),
                            },
                        ],
                        &chain,
                        &obj_bounds,
                        &coll_bounds,
                        &conf_bounds,
                        policy,
                        fixture_verify_governance,
                    )
                    .expect_err(&format!("vector `{id}` should also fail classify"));
                    assert_eq!(cls_err, verify_err, "vector `{id}` verify vs classify err");
                }
                verify_err
            }
            "governance_fork_conflict_verify" => {
                let decoded =
                    decode_governance_fork_conflict(&raw, &coll_bounds, &conf_bounds, policy)
                        .unwrap_or_else(|e| {
                            panic!("vector `{id}` should decode before verify: {e}")
                        });
                let chain = load_context_chain(entry);
                let raw_bufs: Vec<Vec<u8>> = entry
                    .field("raw_policies")
                    .as_array()
                    .iter()
                    .map(|j| read_rel_fixture(j.as_str()))
                    .collect();
                let raw_slices: Vec<&[u8]> = raw_bufs.iter().map(Vec::as_slice).collect();
                let verify_err = verify_governance_fork_conflict(
                    &decoded,
                    &raw_slices,
                    &chain,
                    &obj_bounds,
                    &coll_bounds,
                    &conf_bounds,
                    policy,
                    fixture_verify_governance,
                )
                .expect_err(&format!("vector `{id}` should fail verify"));
                let steps: Vec<PolicyChainStep<'_>> = raw_slices
                    .iter()
                    .zip(decoded.endorsements().iter())
                    .map(|(r, e)| PolicyChainStep {
                        raw_policy_bytes: r,
                        endorsement: e,
                    })
                    .collect();
                let cls_err = classify_policy_conflict(
                    decoded.policy_seq(),
                    &steps,
                    &chain,
                    &obj_bounds,
                    &coll_bounds,
                    &conf_bounds,
                    policy,
                    fixture_verify_governance,
                )
                .expect_err(&format!("vector `{id}` should also fail classify"));
                assert_eq!(cls_err, verify_err, "vector `{id}` verify vs classify err");
                verify_err
            }
            other => panic!("unknown malformed vector kind `{other}` in `{id}`"),
        };

        assert_expected_error(id, entry, &err);
    }
}

#[test]
fn direct_verifiers_enforce_exact_wire_byte_bounds_before_signature_callbacks() {
    let manifest = load_manifest();
    let valid_map: BTreeMap<&str, &Json> = manifest
        .field("valid")
        .as_array()
        .iter()
        .map(|e| (e.field("id").as_str(), e))
        .collect();
    let obj_bounds = ObjectBounds::DRAFT_DEFAULT;
    let coll_bounds = CollectionBounds::DRAFT_DEFAULT;
    let default_conf = ConflictBounds::DRAFT_DEFAULT;

    // 1. EquivocationProof exact vs exact - 1
    let eq_entry = valid_map["equivocation-proof-2of3-pub"];
    let eq_raw = load_and_verify_fixture_bytes(eq_entry);
    let eq = decode_equivocation_proof(
        &eq_raw,
        &coll_bounds,
        &default_conf,
        FormatPolicy::AllowDraft,
    )
    .expect("decode eq");
    let eq_chain = load_context_chain(eq_entry);
    let exact_eq = ConflictBounds {
        max_equivocation_proof_bytes: eq_raw.len(),
        ..default_conf
    };
    verify_equivocation_proof(
        &eq,
        &eq_chain,
        &coll_bounds,
        &exact_eq,
        FormatPolicy::AllowDraft,
        fixture_verify_publisher,
    )
    .expect("exact eq bound passes");

    let tight_eq = ConflictBounds {
        max_equivocation_proof_bytes: eq_raw.len() - 1,
        ..default_conf
    };
    let mut calls = 0usize;
    let err = verify_equivocation_proof(
        &eq,
        &eq_chain,
        &coll_bounds,
        &tight_eq,
        FormatPolicy::AllowDraft,
        |pk, tr, sig| {
            calls += 1;
            fixture_verify_publisher(pk, tr, sig)
        },
    )
    .expect_err("tight eq bound must reject");
    assert_eq!(
        err,
        CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EquivocationProofBytes,
            actual: eq_raw.len(),
            limit: eq_raw.len() - 1,
        }
    );
    assert_eq!(calls, 0);

    // 2. ConcurrentHeadConflict exact vs exact - 1
    let conc_entry = valid_map["concurrent-head-conflict-1of3-three-candidates"];
    let conc_raw = load_and_verify_fixture_bytes(conc_entry);
    let conc = decode_concurrent_head_conflict(
        &conc_raw,
        &coll_bounds,
        &default_conf,
        FormatPolicy::AllowDraft,
    )
    .expect("decode conc");
    let conc_chain = load_context_chain(conc_entry);
    let exact_conc = ConflictBounds {
        max_concurrent_head_conflict_bytes: conc_raw.len(),
        ..default_conf
    };
    verify_concurrent_head_conflict(
        &conc,
        &conc_chain,
        &coll_bounds,
        &exact_conc,
        FormatPolicy::AllowDraft,
        fixture_verify_publisher,
    )
    .expect("exact conc bound passes");

    let tight_conc = ConflictBounds {
        max_concurrent_head_conflict_bytes: conc_raw.len() - 1,
        ..default_conf
    };
    let mut calls = 0usize;
    let err = verify_concurrent_head_conflict(
        &conc,
        &conc_chain,
        &coll_bounds,
        &tight_conc,
        FormatPolicy::AllowDraft,
        |pk, tr, sig| {
            calls += 1;
            fixture_verify_publisher(pk, tr, sig)
        },
    )
    .expect_err("tight conc bound must reject");
    assert_eq!(
        err,
        CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::ConcurrentHeadConflictBytes,
            actual: conc_raw.len(),
            limit: conc_raw.len() - 1,
        }
    );
    assert_eq!(calls, 0);

    // 3. PolicyEquivocationProof exact vs exact - 1
    let peq_entry = valid_map["policy-equivocation-proof-2of3-gov"];
    let peq_raw = load_and_verify_fixture_bytes(peq_entry);
    let peq = decode_policy_equivocation_proof(
        &peq_raw,
        &coll_bounds,
        &default_conf,
        FormatPolicy::AllowDraft,
    )
    .expect("decode peq");
    let peq_chain = load_context_chain(peq_entry);
    let peq_a = read_rel_fixture(peq_entry.field("raw_policy_a").as_str());
    let peq_b = read_rel_fixture(peq_entry.field("raw_policy_b").as_str());
    let exact_peq = ConflictBounds {
        max_policy_equivocation_proof_bytes: peq_raw.len(),
        ..default_conf
    };
    verify_policy_equivocation_proof(
        &peq,
        &peq_a,
        &peq_b,
        &peq_chain,
        &obj_bounds,
        &coll_bounds,
        &exact_peq,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("exact peq bound passes");

    let tight_peq = ConflictBounds {
        max_policy_equivocation_proof_bytes: peq_raw.len() - 1,
        ..default_conf
    };
    let mut calls = 0usize;
    let err = verify_policy_equivocation_proof(
        &peq,
        &peq_a,
        &peq_b,
        &peq_chain,
        &obj_bounds,
        &coll_bounds,
        &tight_peq,
        FormatPolicy::AllowDraft,
        |pk, tr, sig| {
            calls += 1;
            fixture_verify_governance(pk, tr, sig)
        },
    )
    .expect_err("tight peq bound must reject");
    assert_eq!(
        err,
        CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PolicyEquivocationProofBytes,
            actual: peq_raw.len(),
            limit: peq_raw.len() - 1,
        }
    );
    assert_eq!(calls, 0);

    // 4. GovernanceForkConflict exact vs exact - 1
    let gfork_entry = valid_map["governance-fork-conflict-1of2-default"];
    let gfork_raw = load_and_verify_fixture_bytes(gfork_entry);
    let gfork = decode_governance_fork_conflict(
        &gfork_raw,
        &coll_bounds,
        &default_conf,
        FormatPolicy::AllowDraft,
    )
    .expect("decode gfork");
    let gfork_chain = load_context_chain(gfork_entry);
    let gfork_raws: Vec<Vec<u8>> = gfork_entry
        .field("raw_policies")
        .as_array()
        .iter()
        .map(|j| read_rel_fixture(j.as_str()))
        .collect();
    let gfork_slices: Vec<&[u8]> = gfork_raws.iter().map(Vec::as_slice).collect();
    let exact_gfork = ConflictBounds {
        max_governance_fork_conflict_bytes: gfork_raw.len(),
        ..default_conf
    };
    verify_governance_fork_conflict(
        &gfork,
        &gfork_slices,
        &gfork_chain,
        &obj_bounds,
        &coll_bounds,
        &exact_gfork,
        FormatPolicy::AllowDraft,
        fixture_verify_governance,
    )
    .expect("exact gfork bound passes");

    let tight_gfork = ConflictBounds {
        max_governance_fork_conflict_bytes: gfork_raw.len() - 1,
        ..default_conf
    };
    let mut calls = 0usize;
    let err = verify_governance_fork_conflict(
        &gfork,
        &gfork_slices,
        &gfork_chain,
        &obj_bounds,
        &coll_bounds,
        &tight_gfork,
        FormatPolicy::AllowDraft,
        |pk, tr, sig| {
            calls += 1;
            fixture_verify_governance(pk, tr, sig)
        },
    )
    .expect_err("tight gfork bound must reject");
    assert_eq!(
        err,
        CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::GovernanceForkConflictBytes,
            actual: gfork_raw.len(),
            limit: gfork_raw.len() - 1,
        }
    );
    assert_eq!(calls, 0);
}

#[test]
fn committed_2of4_fixtures_confirm_exact_wire_equality_after_order_independent_escalation() {
    let manifest = load_manifest();
    let valid_map: BTreeMap<&str, &Json> = manifest
        .field("valid")
        .as_array()
        .iter()
        .map(|e| (e.field("id").as_str(), e))
        .collect();

    let coll_bounds = CollectionBounds::DRAFT_DEFAULT;
    let conf_bounds = ConflictBounds::DRAFT_DEFAULT;

    // Load disjoint 2-of-4 ConcurrentHeadConflict ({P1,P2} vs {P3,P4}) and escalated EquivocationProof ({P1,P2,P3} vs {P3,P4}).
    let conc_entry = valid_map["concurrent-head-conflict-2of4"];
    let esc_entry = valid_map["equivocation-proof-escalated-2of4-pub"];
    let chain = load_context_chain(conc_entry);

    let conc = decode_concurrent_head_conflict(
        &load_and_verify_fixture_bytes(conc_entry),
        &coll_bounds,
        &conf_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("decode conc");
    let expected_esc_raw = load_and_verify_fixture_bytes(esc_entry);
    let expected_esc = decode_equivocation_proof(
        &expected_esc_raw,
        &coll_bounds,
        &conf_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("decode esc");

    // Identify which canonically sorted candidate carries the 3 merged signatures {P1, P2, P3}.
    let (merged_3sig_head, orig_2sig_head, rival_head) =
        if expected_esc.head_a().publisher_signatures().len() == 3 {
            (
                expected_esc.head_a(),
                &conc.candidates()[0],
                &conc.candidates()[1],
            )
        } else {
            (
                expected_esc.head_b(),
                &conc.candidates()[1],
                &conc.candidates()[0],
            )
        };
    assert_eq!(merged_3sig_head.publisher_signatures().len(), 3);
    assert_eq!(orig_2sig_head.publisher_signatures().len(), 2);
    assert_eq!(rival_head.publisher_signatures().len(), 2);

    // Extract a duplicate head carrying {P1, P3} by omitting P2 (orig_2sig_head's second key).
    let sigs_13: Vec<_> = merged_3sig_head
        .publisher_signatures()
        .iter()
        .filter(|s| s.public_key != orig_2sig_head.publisher_signatures()[1].public_key)
        .cloned()
        .collect();
    assert_eq!(sigs_13.len(), 2);
    let dup_head_13 = collective_object::SignedHead::new(
        collective_object::SignedHeadParams {
            head_version: orig_2sig_head.head_version(),
            collection_id: orig_2sig_head.collection_id().clone(),
            policy_seq: orig_2sig_head.policy_seq(),
            policy_cid: orig_2sig_head.policy_cid().clone(),
            seq: orig_2sig_head.seq(),
            target_cid: orig_2sig_head.target_cid().clone(),
            prev_head_hash: orig_2sig_head.prev_head_hash().cloned(),
            history_index: orig_2sig_head.history_index().cloned(),
            issued_at: orig_2sig_head.issued_at(),
            valid_until: orig_2sig_head.valid_until(),
            publisher_signatures: sigs_13,
        },
        &coll_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("dup_head_13");

    // Every delivery order of [orig_2sig_head, dup_head_13, rival_head] must match committed escalated fixture bit-for-bit!
    let inputs = [orig_2sig_head, &dup_head_13, rival_head];
    for perm in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let batch = vec![
            inputs[perm[0]].clone(),
            inputs[perm[1]].clone(),
            inputs[perm[2]].clone(),
        ];
        let classified = classify_head_conflict(
            &batch,
            &chain,
            &coll_bounds,
            &conf_bounds,
            FormatPolicy::AllowDraft,
            fixture_verify_publisher,
        )
        .expect("classify perm");
        let HeadConflictClassification::Equivocation { proof, .. } = classified else {
            panic!("expected Equivocation");
        };
        let wire =
            encode_equivocation_proof(&proof, &coll_bounds, &conf_bounds, FormatPolicy::AllowDraft)
                .expect("encode");
        assert_eq!(
            wire, expected_esc_raw,
            "escalated wire bytes diverged from committed fixture on permutation {perm:?}"
        );
    }

    // Sanity check: Cid and HeadPosition remain strictly bare-CID (zero key bytes).
    let _: &Cid = expected_esc.head_a().target_cid();
    assert_eq!(expected_esc.position(), HeadPosition::new(0, 4));
}
