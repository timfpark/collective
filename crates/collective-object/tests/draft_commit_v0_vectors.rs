//! Conformance tests locking `collective-object` against the committed
//! language-neutral fixtures under `spec/vectors/draft-commit-v0/`
//! (ADR 0004, ADR 0009, ADR 0010, ADR 0012, ADR 0013).

#[path = "commit/namespaced.rs"]
mod namespaced;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use collective_object::{
    AuthorVerificationStatus, BoundKind, Cid, CidVersion, Commit, CommitAuthor, CommitBounds,
    CommitParentRef, CompressionCodec, DRAFT_AEAD_NONCE_LEN, FaultAttribution, FormatPolicy,
    HistoryIndex, ObjectBounds, ObjectError, ObjectKey, ObjectRef, WriteEncryption, decode_commit,
    decode_commit_object, decode_commit_object_for_parent_ref, decode_commit_object_for_ref,
    decode_commit_parent_ref, decode_history_index, decode_history_index_object, encode_commit,
    encode_commit_object, encode_commit_parent_ref, encode_history_index,
    encode_history_index_object, verify_and_decode_envelope, verify_commit_author_signature,
    verify_commit_links, verify_history_index_links,
};
use sha2::{Digest, Sha256};

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/draft-commit-v0")
}

// --- Minimal zero-dependency RFC 8259 JSON parser (uses BTreeMap for strict Clippy) ---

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
                    b'u' => {
                        let code = self.parse_hex_u16();
                        let ch = char::from_u32(u32::from(code))
                            .expect("expected valid BMP Unicode scalar");
                        out.push(ch);
                    }
                    other => panic!("unsupported JSON escape `\\{}`", other as char),
                }
            } else {
                let s = std::str::from_utf8(&self.bytes[self.pos..])
                    .expect("manifest.json must be valid UTF-8");
                let ch = s.chars().next().expect("non-empty UTF-8 slice");
                out.push(ch);
                self.pos += ch.len_utf8();
            }
        }
        panic!("unterminated JSON string");
    }

    fn parse_hex_u16(&mut self) -> u16 {
        assert!(self.pos + 4 <= self.bytes.len(), "truncated \\uXXXX escape");
        let hex_str =
            std::str::from_utf8(&self.bytes[self.pos..self.pos + 4]).expect("valid ASCII hex");
        self.pos += 4;
        u16::from_str_radix(hex_str, 16).expect("valid hex digits")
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
    assert!(
        s.len().is_multiple_of(2),
        "hex string must have even length"
    );
    let raw = s.as_bytes();
    let mut out = Vec::with_capacity(raw.len() / 2);
    let mut i = 0;
    while i < raw.len() {
        let hi = match raw[i] {
            b'0'..=b'9' => raw[i] - b'0',
            b'a'..=b'f' => raw[i] - b'a' + 10,
            other => panic!("non-lowercase-hex byte 0x{other:02x}"),
        };
        let lo = match raw[i + 1] {
            b'0'..=b'9' => raw[i + 1] - b'0',
            b'a'..=b'f' => raw[i + 1] - b'a' + 10,
            other => panic!("non-lowercase-hex byte 0x{other:02x}"),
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

fn fixture_sha256_verify(public_key: &[u8], transcript: &[u8], signature: &[u8]) -> bool {
    let mut hasher = Sha256::new();
    hasher.update(public_key);
    hasher.update(transcript);
    hasher.finalize().as_slice() == signature
}

fn load_manifest() -> Json {
    let manifest_path = vectors_dir().join("manifest.json");
    let raw = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", manifest_path.display()));
    let manifest = JsonParser::parse(&raw);
    assert_eq!(manifest.field("format").as_str(), "draft-commit-v0");
    assert_eq!(manifest.field("status").as_str(), "unstable-draft");
    manifest
}

fn load_and_verify_fixture_bytes(entry: &Json) -> Vec<u8> {
    let id = entry.field("id").as_str();
    let rel_file = entry.field("file").as_str();
    let expected_hex = entry.field("raw_hex").as_str();
    let full_path = vectors_dir().join(rel_file);
    let disk_bytes = fs::read(&full_path)
        .unwrap_or_else(|e| panic!("vector `{id}` missing fixture {}: {e}", full_path.display()));
    let manifest_bytes = decode_hex(expected_hex);
    assert_eq!(
        disk_bytes, manifest_bytes,
        "vector `{id}`: disk bytes in {rel_file} differ from manifest raw_hex"
    );
    disk_bytes
}

fn parse_object_bounds(entry: &Json) -> ObjectBounds {
    match entry.opt_field("object_bounds") {
        None => ObjectBounds::DRAFT_DEFAULT,
        Some(obj) => ObjectBounds {
            max_raw_object_bytes: obj.field("max_raw_object_bytes").as_usize(),
            max_links: obj.field("max_links").as_usize(),
            max_decompressed_bytes: obj.field("max_decompressed_bytes").as_usize(),
        },
    }
}

fn parse_commit_bounds(entry: &Json) -> CommitBounds {
    match entry.opt_field("commit_bounds") {
        None => CommitBounds::DRAFT_DEFAULT,
        Some(obj) => CommitBounds {
            max_commit_parents: obj.field("max_commit_parents").as_usize(),
            max_commit_message_bytes: obj.field("max_commit_message_bytes").as_usize(),
            max_author_label_bytes: obj.field("max_author_label_bytes").as_usize(),
            max_author_public_key_bytes: obj.field("max_author_public_key_bytes").as_usize(),
            max_author_signature_bytes: obj.field("max_author_signature_bytes").as_usize(),
            max_history_index_entries: obj.field("max_history_index_entries").as_usize(),
        },
    }
}

fn parse_policy(entry: &Json) -> FormatPolicy {
    match entry.opt_field("policy").map(Json::as_str) {
        None | Some("allow_draft") => FormatPolicy::AllowDraft,
        Some("durable_only") => FormatPolicy::DurableOnly,
        Some(other) => panic!("unknown format policy `{other}`"),
    }
}

fn parse_object_ref(obj: &Json) -> ObjectRef {
    let cid = Cid::from_text(obj.field("cid").as_str()).expect("valid cid");
    match obj.field("variant").as_str() {
        "public" => ObjectRef::public(cid),
        "keyed" => {
            let key = ObjectKey::from_slice(&decode_hex(obj.field("key_hex").as_str()))
                .expect("valid key");
            ObjectRef::keyed(cid, key)
        }
        other => panic!("unknown ObjectRef variant `{other}`"),
    }
}

fn parse_parent_ref(obj: &Json) -> CommitParentRef {
    let cid = Cid::from_text(obj.field("cid").as_str()).expect("valid cid");
    match obj.field("variant").as_str() {
        "bare" => CommitParentRef::bare(cid),
        "keyed" => {
            let key = ObjectKey::from_slice(&decode_hex(obj.field("key_hex").as_str()))
                .expect("valid key");
            CommitParentRef::keyed(cid, key)
        }
        other => panic!("unknown CommitParentRef variant `{other}`"),
    }
}

fn build_expected_commit(entry: &Json) -> Commit {
    let data_root = parse_object_ref(entry.field("data_root"));
    let parents: Vec<CommitParentRef> = entry
        .field("parents")
        .as_array()
        .iter()
        .map(parse_parent_ref)
        .collect();
    let committed_at = entry
        .opt_field("committed_at")
        .map(|v| v.as_str().parse::<u64>().expect("valid u64 committed_at"));
    let message = entry.field("message").as_str().to_string();
    let author = entry
        .opt_field("author")
        .map(|a| match a.field("variant").as_str() {
            "advisory_label" => {
                CommitAuthor::advisory_label(a.field("label").as_str()).expect("valid label")
            }
            "signed" => CommitAuthor::signed(
                decode_hex(a.field("public_key_hex").as_str()),
                decode_hex(a.field("signature_hex").as_str()),
            )
            .expect("valid signed author"),
            other => panic!("unknown CommitAuthor variant `{other}`"),
        });
    Commit::new(
        data_root,
        parents,
        committed_at,
        message,
        author,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .expect("valid Commit fixture")
}

fn build_expected_history_index(entry: &Json) -> HistoryIndex {
    let entries: Vec<Cid> = entry
        .field("entries")
        .as_array()
        .iter()
        .map(|c| Cid::from_text(c.as_str()).expect("valid entry cid"))
        .collect();
    let prev_index = entry
        .opt_field("prev_index")
        .map(|c| Cid::from_text(c.as_str()).expect("valid prev_index cid"));
    HistoryIndex::new(entries, prev_index, &CommitBounds::DRAFT_DEFAULT)
        .expect("valid HistoryIndex fixture")
}

fn verify_author_on_commit(id: &str, commit: &Commit, entry: &Json) {
    match entry.opt_field("author") {
        None => {
            assert_eq!(
                commit.signed_author_transcript(),
                None,
                "`{id}` anonymous commit has no signed transcript"
            );
            assert_eq!(
                verify_commit_author_signature(commit, |_, _, _| {
                    panic!("verifier must not be called for anonymous commit `{id}`")
                }),
                Ok(AuthorVerificationStatus::Anonymous),
                "`{id}`"
            );
        }
        Some(a) => match a.field("variant").as_str() {
            "advisory_label" => {
                assert_eq!(
                    commit.signed_author_transcript(),
                    None,
                    "`{id}` advisory commit has no signed transcript"
                );
                assert_eq!(
                    verify_commit_author_signature(commit, |_, _, _| {
                        panic!("verifier must not be called for advisory commit `{id}`")
                    }),
                    Ok(AuthorVerificationStatus::AdvisoryLabel),
                    "`{id}`"
                );
            }
            "signed" => {
                let expected_transcript = decode_hex(a.field("expected_transcript_hex").as_str());
                let actual_transcript = commit
                    .signed_author_transcript()
                    .expect("signed commit must produce transcript");
                assert_eq!(
                    encode_hex(&actual_transcript),
                    encode_hex(&expected_transcript),
                    "vector `{id}` canonical signing transcript drifted from spec"
                );

                match a.opt_field("fixture_sig_convention").map(Json::as_str) {
                    Some("sha256_pk_transcript") => {
                        assert_eq!(
                            verify_commit_author_signature(commit, fixture_sha256_verify),
                            Ok(AuthorVerificationStatus::SignedVerified),
                            "`{id}` fixture signature verify"
                        );
                    }
                    None => {
                        // Boundary vector with opaque non-SHA256-length signature: verify callback receives exact bytes.
                        let exp_pk = decode_hex(a.field("public_key_hex").as_str());
                        let exp_sig = decode_hex(a.field("signature_hex").as_str());
                        assert_eq!(
                            verify_commit_author_signature(commit, |pk, tr, sig| {
                                pk == exp_pk.as_slice()
                                    && tr == expected_transcript.as_slice()
                                    && sig == exp_sig.as_slice()
                            }),
                            Ok(AuthorVerificationStatus::SignedVerified),
                            "`{id}` callback receives exact (pk, transcript, sig)"
                        );
                    }
                    Some(other) => panic!("unknown fixture_sig_convention `{other}` in `{id}`"),
                }

                // Rejecting verifier callback always maps to InvalidSignature (PostCid).
                let err = verify_commit_author_signature(commit, |_, _, _| false)
                    .expect_err("rejecting callback must fail");
                assert_eq!(err, ObjectError::InvalidSignature, "`{id}`");
                assert_eq!(err.fault_attribution(), FaultAttribution::PostCid, "`{id}`");
            }
            other => panic!("unknown CommitAuthor variant `{other}`"),
        },
    }
}

fn verify_positive_vector(entry: &Json) {
    let id = entry.field("id").as_str();
    let kind = entry.field("kind").as_str();
    let raw_bytes = load_and_verify_fixture_bytes(entry);

    match kind {
        "commit_parent_ref" => {
            let expected = parse_parent_ref(entry);
            let encoded = encode_commit_parent_ref(&expected);
            assert_eq!(encoded, raw_bytes, "vector `{id}` encode drifted");
            if expected.is_bare() {
                assert_eq!(
                    encoded.len(),
                    1 + expected.cid().as_canonical_bytes().len(),
                    "`{id}` bare parent carries zero key bytes"
                );
            } else if let Some(key) = expected.key() {
                let debug = format!("{expected:?}");
                let display = format!("{expected}");
                let key_hex = encode_hex(key.as_bytes());
                assert!(debug.contains("[REDACTED]"), "`{id}` redacted Debug");
                assert!(display.contains("[REDACTED]"), "`{id}` redacted Display");
                assert!(!debug.contains(&key_hex), "`{id}` Debug leaked key hex");
                assert!(!display.contains(&key_hex), "`{id}` Display leaked key hex");
            }

            let decoded = decode_commit_parent_ref(&raw_bytes)
                .unwrap_or_else(|e| panic!("vector `{id}` decode failed: {e}"));
            assert_eq!(decoded, expected, "`{id}`");
            assert_eq!(
                encode_commit_parent_ref(&decoded),
                raw_bytes,
                "`{id}` round-trip"
            );
        }
        "commit_payload" => {
            let expected = build_expected_commit(entry);
            let encoded = encode_commit(&expected);
            assert_eq!(encoded, raw_bytes, "vector `{id}` encode_commit drifted");

            let decoded = decode_commit(
                &raw_bytes,
                &ObjectBounds::DRAFT_DEFAULT,
                &CommitBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode_commit failed: {e}"));
            assert_eq!(decoded, expected, "`{id}`");
            assert_eq!(encode_commit(&decoded), raw_bytes, "`{id}` round-trip");
            verify_author_on_commit(id, &decoded, entry);

            // Exact max_decompressed_bytes passes, 1 byte tighter fails.
            let exact_obj = ObjectBounds {
                max_decompressed_bytes: raw_bytes.len(),
                ..ObjectBounds::DRAFT_DEFAULT
            };
            assert_eq!(
                decode_commit(
                    &raw_bytes,
                    &exact_obj,
                    &CommitBounds::DRAFT_DEFAULT,
                    FormatPolicy::AllowDraft,
                ),
                Ok(expected),
                "`{id}` exact max_decompressed_bytes"
            );
            let tight_obj = ObjectBounds {
                max_decompressed_bytes: raw_bytes.len() - 1,
                ..ObjectBounds::DRAFT_DEFAULT
            };
            assert_eq!(
                decode_commit(
                    &raw_bytes,
                    &tight_obj,
                    &CommitBounds::DRAFT_DEFAULT,
                    FormatPolicy::AllowDraft,
                ),
                Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::DecompressedBytes,
                    actual: raw_bytes.len(),
                    limit: raw_bytes.len() - 1,
                }),
                "`{id}` over max_decompressed_bytes"
            );

            // DurableOnly rejects draft Commit payload.
            assert!(matches!(
                decode_commit(
                    &raw_bytes,
                    &ObjectBounds::DRAFT_DEFAULT,
                    &CommitBounds::DRAFT_DEFAULT,
                    FormatPolicy::DurableOnly,
                ),
                Err(ObjectError::MalformedEncoding { .. })
            ));
        }
        "commit_object" => {
            let expected_cid = Cid::from_text(entry.field("cid").as_str()).expect("valid cid");
            let expected_links: Vec<Cid> = entry
                .field("links")
                .as_array()
                .iter()
                .map(|c| Cid::from_text(c.as_str()).expect("valid link cid"))
                .collect();
            let expected_commit = build_expected_commit(entry);
            assert_eq!(
                expected_links,
                vec![expected_commit.data_root().cid().clone()],
                "vector `{id}` visible links must equal strictly [data_root.cid()]"
            );

            let key = entry
                .opt_field("key_hex")
                .map(|k| ObjectKey::from_slice(&decode_hex(k.as_str())).expect("valid key"));
            let nonce: Option<[u8; DRAFT_AEAD_NONCE_LEN]> = entry.opt_field("nonce_hex").map(|n| {
                decode_hex(n.as_str())
                    .try_into()
                    .expect("16-byte draft nonce")
            });
            let write_enc = match (&key, nonce) {
                (None, None) => WriteEncryption::None,
                (Some(k), Some(n)) => WriteEncryption::DraftAeadV1 { key: k, nonce: n },
                _ => panic!("vector `{id}` must specify both key_hex and nonce_hex or neither"),
            };

            // Encode to exact bytes and CID.
            let encoded = encode_commit_object(
                &expected_commit,
                CompressionCodec::NONE,
                write_enc,
                &ObjectBounds::DRAFT_DEFAULT,
                &CommitBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` encode_commit_object failed: {e}"));
            assert_eq!(
                encode_hex(encoded.raw_bytes()),
                encode_hex(&raw_bytes),
                "vector `{id}` encoded object bytes drifted"
            );
            assert_eq!(encoded.cid(), &expected_cid, "vector `{id}` CID drifted");

            // Host-side Steps 1-2 succeed WITHOUT decryption keys and expose strictly [data_root.cid()].
            let host_env = verify_and_decode_envelope(
                &expected_cid,
                &raw_bytes,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` host verify failed: {e}"));
            assert_eq!(host_env.links(), expected_links.as_slice(), "`{id}`");
            assert_eq!(
                verify_commit_links(&host_env, &expected_commit),
                Ok(()),
                "`{id}`"
            );

            // Reader-side Steps 1-6 via ObjectRef.
            let commit_ref = match &key {
                None => ObjectRef::public(expected_cid.clone()),
                Some(k) => ObjectRef::keyed(expected_cid.clone(), k.clone()),
            };
            let (decoded_obj, decoded_commit) = decode_commit_object_for_ref(
                &commit_ref,
                &raw_bytes,
                &ObjectBounds::DRAFT_DEFAULT,
                &CommitBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode_commit_object_for_ref failed: {e}"));
            assert_eq!(decoded_obj.links(), expected_links.as_slice(), "`{id}`");
            assert_eq!(decoded_commit, expected_commit, "`{id}`");
            verify_author_on_commit(id, &decoded_commit, entry);

            // Round-trip re-encode reproduces exact bytes & CID.
            let reencoded = encode_commit_object(
                &decoded_commit,
                decoded_obj.codec_header().compression(),
                write_enc,
                &ObjectBounds::DRAFT_DEFAULT,
                &CommitBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("round-trip encode commit object");
            assert_eq!(
                reencoded.raw_bytes(),
                raw_bytes.as_slice(),
                "`{id}` round-trip"
            );
            assert_eq!(reencoded.cid(), &expected_cid, "`{id}` round-trip CID");

            // DurableOnly rejects draft Commit objects.
            assert_eq!(
                decode_commit_object(
                    &expected_cid,
                    &raw_bytes,
                    key.as_ref(),
                    &ObjectBounds::DRAFT_DEFAULT,
                    &CommitBounds::DRAFT_DEFAULT,
                    FormatPolicy::DurableOnly,
                ),
                Err(ObjectError::UnsupportedCidVersion {
                    version: CidVersion::DRAFT_V1,
                })
            );
        }
        "history_index_payload" => {
            let expected = build_expected_history_index(entry);
            let encoded = encode_history_index(&expected);
            assert_eq!(
                encoded, raw_bytes,
                "vector `{id}` encode_history_index drifted"
            );

            let decoded = decode_history_index(
                &raw_bytes,
                &ObjectBounds::DRAFT_DEFAULT,
                &CommitBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode_history_index failed: {e}"));
            assert_eq!(decoded, expected, "`{id}`");
            assert_eq!(
                encode_history_index(&decoded),
                raw_bytes,
                "`{id}` round-trip"
            );

            // DurableOnly rejects draft HistoryIndex payload.
            assert!(matches!(
                decode_history_index(
                    &raw_bytes,
                    &ObjectBounds::DRAFT_DEFAULT,
                    &CommitBounds::DRAFT_DEFAULT,
                    FormatPolicy::DurableOnly,
                ),
                Err(ObjectError::MalformedEncoding { .. })
            ));
        }
        "history_index_object" => {
            let expected_cid = Cid::from_text(entry.field("cid").as_str()).expect("valid cid");
            let expected_links: Vec<Cid> = entry
                .field("links")
                .as_array()
                .iter()
                .map(|c| Cid::from_text(c.as_str()).expect("valid link cid"))
                .collect();
            let expected_index = build_expected_history_index(entry);
            assert_eq!(
                expected_links,
                expected_index.required_links(),
                "`{id}` links must equal canonical_sort(entries U prev_index)"
            );

            let encoded = encode_history_index_object(
                &expected_index,
                CompressionCodec::NONE,
                &ObjectBounds::DRAFT_DEFAULT,
                &CommitBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` encode_history_index_object failed: {e}"));
            assert_eq!(encoded.raw_bytes(), raw_bytes.as_slice(), "`{id}` bytes");
            assert_eq!(encoded.cid(), &expected_cid, "`{id}` CID");

            // Host blind envelope verify.
            let host_env = verify_and_decode_envelope(
                &expected_cid,
                &raw_bytes,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` host verify failed: {e}"));
            assert_eq!(host_env.links(), expected_links.as_slice(), "`{id}`");
            assert_eq!(
                verify_history_index_links(&host_env, &expected_index),
                Ok(()),
                "`{id}`"
            );

            // Full 6-step HistoryIndex decode.
            let (decoded_obj, decoded_index) = decode_history_index_object(
                &expected_cid,
                &raw_bytes,
                &ObjectBounds::DRAFT_DEFAULT,
                &CommitBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode_history_index_object failed: {e}"));
            assert!(!decoded_obj.codec_header().is_encrypted(), "`{id}`");
            assert_eq!(decoded_obj.links(), expected_links.as_slice(), "`{id}`");
            assert_eq!(decoded_index, expected_index, "`{id}`");

            // Round-trip.
            let reencoded = encode_history_index_object(
                &decoded_index,
                decoded_obj.codec_header().compression(),
                &ObjectBounds::DRAFT_DEFAULT,
                &CommitBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("round-trip history index object");
            assert_eq!(
                reencoded.raw_bytes(),
                raw_bytes.as_slice(),
                "`{id}` round-trip"
            );
            assert_eq!(reencoded.cid(), &expected_cid, "`{id}` round-trip CID");

            // DurableOnly rejects draft HistoryIndex object.
            assert_eq!(
                decode_history_index_object(
                    &expected_cid,
                    &raw_bytes,
                    &ObjectBounds::DRAFT_DEFAULT,
                    &CommitBounds::DRAFT_DEFAULT,
                    FormatPolicy::DurableOnly,
                ),
                Err(ObjectError::UnsupportedCidVersion {
                    version: CidVersion::DRAFT_V1,
                })
            );
        }
        other => panic!("unknown positive vector kind `{other}` in `{id}`"),
    }
}

fn assert_expected_error(id: &str, actual_err: &ObjectError, expected: &Json) {
    let expected_fault = match expected.field("fault_attribution").as_str() {
        "Peer" => FaultAttribution::Peer,
        "Unverifiable" => FaultAttribution::Unverifiable,
        "PostCid" => FaultAttribution::PostCid,
        other => panic!("unknown fault_attribution `{other}` in `{id}`"),
    };
    assert_eq!(
        actual_err.fault_attribution(),
        expected_fault,
        "vector `{id}` fault attribution mismatch (err = {actual_err:?})"
    );

    match expected.field("variant").as_str() {
        "UnsupportedCidVersion" => {
            assert_eq!(
                actual_err,
                &ObjectError::UnsupportedCidVersion {
                    version: CidVersion::from_u8(expected.field("version").as_u8()),
                },
                "vector `{id}`"
            );
        }
        "BoundsExceeded" => {
            let kind = match expected.field("bound_kind").as_str() {
                "RawObjectBytes" => BoundKind::RawObjectBytes,
                "LinkCount" => BoundKind::LinkCount,
                "DecompressedBytes" => BoundKind::DecompressedBytes,
                "AccessEnvelopeDepth" => BoundKind::AccessEnvelopeDepth,
                "DigestBytes" => BoundKind::DigestBytes,
                "KeyBytes" => BoundKind::KeyBytes,
                "CommitParents" => BoundKind::CommitParents,
                "CommitMessageBytes" => BoundKind::CommitMessageBytes,
                "CommitAuthorLabelBytes" => BoundKind::CommitAuthorLabelBytes,
                "CommitAuthorPublicKeyBytes" => BoundKind::CommitAuthorPublicKeyBytes,
                "CommitAuthorSignatureBytes" => BoundKind::CommitAuthorSignatureBytes,
                "HistoryIndexEntries" => BoundKind::HistoryIndexEntries,
                other => panic!("unknown BoundKind `{other}` in `{id}`"),
            };
            assert_eq!(
                actual_err,
                &ObjectError::BoundsExceeded {
                    kind,
                    actual: expected.field("actual").as_usize(),
                    limit: expected.field("limit").as_usize(),
                },
                "vector `{id}`"
            );
        }
        "ReferenceCodecMismatch" => {
            assert_eq!(
                actual_err,
                &ObjectError::ReferenceCodecMismatch,
                "vector `{id}`"
            );
        }
        "KeyInPlaintext" => {
            assert_eq!(actual_err, &ObjectError::KeyInPlaintext, "vector `{id}`");
        }
        "InvalidSignature" => {
            assert_eq!(actual_err, &ObjectError::InvalidSignature, "vector `{id}`");
        }
        "MalformedEncoding" => {
            assert!(
                matches!(actual_err, ObjectError::MalformedEncoding { .. }),
                "vector `{id}` expected MalformedEncoding, got {actual_err:?}"
            );
        }
        "LinkMismatch" => {
            let missing: Vec<Cid> = expected
                .field("missing")
                .as_array()
                .iter()
                .map(|c| Cid::from_text(c.as_str()).expect("cid"))
                .collect();
            let extra: Vec<Cid> = expected
                .field("extra")
                .as_array()
                .iter()
                .map(|c| Cid::from_text(c.as_str()).expect("cid"))
                .collect();
            assert_eq!(
                actual_err,
                &ObjectError::LinkMismatch { missing, extra },
                "vector `{id}`"
            );
        }
        other => panic!("unknown expected_error variant `{other}` in `{id}`"),
    }
}

#[test]
fn manifest_covers_all_committed_bin_fixtures_without_orphans() {
    let manifest = load_manifest();
    let mut listed = BTreeSet::new();
    for section in ["valid", "boundary", "malformed"] {
        for entry in manifest.field(section).as_array() {
            let rel = entry.field("file").as_str().to_string();
            assert!(
                listed.insert(rel.clone()),
                "duplicate manifest entry `{rel}`"
            );
        }
    }

    let mut on_disk = BTreeSet::new();
    for sub in ["valid", "boundary", "malformed"] {
        let dir = vectors_dir().join(sub);
        for item in fs::read_dir(&dir).expect("fixture subdir exists") {
            let path = item.expect("dir entry").path();
            if path.extension().and_then(|e| e.to_str()) == Some("bin") {
                let fname = path.file_name().expect("file name").to_string_lossy();
                on_disk.insert(format!("{sub}/{fname}"));
            }
        }
    }

    assert_eq!(
        listed, on_disk,
        "manifest.json fixture list must match committed .bin files exactly"
    );
}

#[test]
fn valid_vectors_encode_decode_and_round_trip_to_exact_bytes() {
    let manifest = load_manifest();
    let entries = manifest.field("valid").as_array();
    assert!(!entries.is_empty());
    for entry in entries {
        verify_positive_vector(entry);
    }
}

#[test]
fn boundary_vectors_encode_decode_and_round_trip_to_exact_bytes() {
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
        let id = entry.field("id").as_str();
        let target = entry.field("target").as_str();
        let raw_bytes = load_and_verify_fixture_bytes(entry);
        let obj_bounds = parse_object_bounds(entry);
        let commit_bounds = parse_commit_bounds(entry);
        let policy = parse_policy(entry);
        let expected_err = entry.field("expected_error");

        let actual_err: ObjectError = match target {
            "commit_parent_ref" => decode_commit_parent_ref(&raw_bytes)
                .expect_err(&format!("vector `{id}` must fail decode_commit_parent_ref")),
            "commit_payload" => decode_commit(&raw_bytes, &obj_bounds, &commit_bounds, policy)
                .expect_err(&format!("vector `{id}` must fail decode_commit")),
            "commit_object" => {
                let cid = Cid::from_text(entry.field("expected_cid").as_str()).expect("cid");
                let key = entry
                    .opt_field("key_hex")
                    .map(|k| ObjectKey::from_slice(&decode_hex(k.as_str())).expect("key"));
                decode_commit_object(
                    &cid,
                    &raw_bytes,
                    key.as_ref(),
                    &obj_bounds,
                    &commit_bounds,
                    policy,
                )
                .expect_err(&format!("vector `{id}` must fail decode_commit_object"))
            }
            "commit_object_for_parent_ref" => {
                let cid = Cid::from_text(entry.field("expected_cid").as_str()).expect("cid");
                let key = ObjectKey::from_slice(&decode_hex(entry.field("key_hex").as_str()))
                    .expect("key");
                let parent_ref = CommitParentRef::keyed(cid, key);
                decode_commit_object_for_parent_ref(
                    &parent_ref,
                    &raw_bytes,
                    &obj_bounds,
                    &commit_bounds,
                    policy,
                )
                .expect_err(&format!(
                    "vector `{id}` must fail decode_commit_object_for_parent_ref"
                ))
            }
            "commit_object_verify_author" => {
                let cid = Cid::from_text(entry.field("expected_cid").as_str()).expect("cid");
                let (_, commit) = decode_commit_object(
                    &cid,
                    &raw_bytes,
                    None,
                    &obj_bounds,
                    &commit_bounds,
                    policy,
                )
                .unwrap_or_else(|e| {
                    panic!("vector `{id}` Steps 1-6 must pass before author verify, got {e:?}")
                });
                assert_eq!(
                    entry.field("fixture_sig_convention").as_str(),
                    "sha256_pk_transcript"
                );
                verify_commit_author_signature(&commit, fixture_sha256_verify).expect_err(&format!(
                    "vector `{id}` must fail verify_commit_author_signature"
                ))
            }
            "history_index_payload" => {
                decode_history_index(&raw_bytes, &obj_bounds, &commit_bounds, policy)
                    .expect_err(&format!("vector `{id}` must fail decode_history_index"))
            }
            "history_index_object" => {
                let cid = Cid::from_text(entry.field("expected_cid").as_str()).expect("cid");
                decode_history_index_object(&cid, &raw_bytes, &obj_bounds, &commit_bounds, policy)
                    .expect_err(&format!(
                        "vector `{id}` must fail decode_history_index_object"
                    ))
            }
            other => panic!("unknown malformed target `{other}` in `{id}`"),
        };

        assert_expected_error(id, &actual_err, expected_err);
    }
}

#[test]
fn end_to_end_commit_lineage_and_paged_history_index_walk_over_committed_fixtures() {
    let manifest = load_manifest();
    let mut store: BTreeMap<Cid, Vec<u8>> = BTreeMap::new();
    let mut ids_to_cids: BTreeMap<String, Cid> = BTreeMap::new();
    let mut ids_to_keys: BTreeMap<String, ObjectKey> = BTreeMap::new();

    for entry in manifest.field("valid").as_array() {
        let id = entry.field("id").as_str().to_string();
        let kind = entry.field("kind").as_str();
        if kind == "commit_object" || kind == "history_index_object" {
            let cid = Cid::from_text(entry.field("cid").as_str()).expect("cid");
            let raw = load_and_verify_fixture_bytes(entry);
            store.insert(cid.clone(), raw);
            ids_to_cids.insert(id.clone(), cid);
            if let Some(k) = entry.opt_field("key_hex") {
                ids_to_keys.insert(
                    id,
                    ObjectKey::from_slice(&decode_hex(k.as_str())).expect("key"),
                );
            }
        }
    }

    // 1. Public commit metadata edit preserves exact data_root CID while changing commit CID.
    let c1_cid = &ids_to_cids["commit-genesis-public-object"];
    let c_meta_cid = &ids_to_cids["commit-metadata-edit-same-root-object"];
    assert_ne!(c1_cid, c_meta_cid);
    let (_, c1) = decode_commit_object(
        c1_cid,
        &store[c1_cid],
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode C1");
    let (_, c_meta) = decode_commit_object(
        c_meta_cid,
        &store[c_meta_cid],
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode C_meta");
    assert_eq!(c1.data_root().cid(), c_meta.data_root().cid());
    assert_eq!(c_meta.parents(), &[CommitParentRef::bare(c1_cid.clone())]);

    // 2. Multi-parent merge preserves reverse-lexicographic writer order [hi, lo] and verifies signature.
    let c_merge_cid = &ids_to_cids["commit-multiparent-public-object"];
    let (dec_merge, c_merge) = decode_commit_object(
        c_merge_cid,
        &store[c_merge_cid],
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode C_merge");
    assert_eq!(dec_merge.links(), &[c_merge.data_root().cid().clone()]);
    assert_eq!(c_merge.parents().len(), 2);
    assert!(c_merge.parents()[0].cid() > c_merge.parents()[1].cid());
    assert_eq!(
        verify_commit_author_signature(&c_merge, fixture_sha256_verify),
        Ok(AuthorVerificationStatus::SignedVerified)
    );

    // 3. Encrypted commit with CommitParentRef::Keyed unlocks parent C1_enc directly;
    //    encrypted commit with CommitParentRef::Bare withholds K_C1 (MissingPermission without key).
    let c2_enc_keyed_cid = &ids_to_cids["commit-encrypted-keyed-parent-object"];
    let (_, c2_enc_keyed) = decode_commit_object(
        c2_enc_keyed_cid,
        &store[c2_enc_keyed_cid],
        Some(&ids_to_keys["commit-encrypted-keyed-parent-object"]),
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode C2_enc_keyed");
    let keyed_parent = &c2_enc_keyed.parents()[0];
    assert!(keyed_parent.is_keyed());
    let (_, c1_enc_from_parent) = decode_commit_object_for_parent_ref(
        keyed_parent,
        &store[keyed_parent.cid()],
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("follow CommitParentRef::Keyed to C1_enc");
    assert_eq!(c1_enc_from_parent.message(), "Private initial edition");

    let c2_enc_bare_cid = &ids_to_cids["commit-encrypted-bare-parent-object"];
    let (_, c2_enc_bare) = decode_commit_object(
        c2_enc_bare_cid,
        &store[c2_enc_bare_cid],
        Some(&ids_to_keys["commit-encrypted-bare-parent-object"]),
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode C2_enc_bare");
    assert_eq!(
        verify_commit_author_signature(&c2_enc_bare, fixture_sha256_verify),
        Ok(AuthorVerificationStatus::SignedVerified)
    );
    let bare_parent = &c2_enc_bare.parents()[0];
    assert!(bare_parent.is_bare());
    assert_eq!(
        decode_commit_object_for_parent_ref(
            bare_parent,
            &store[bare_parent.cid()],
            &ObjectBounds::DRAFT_DEFAULT,
            &CommitBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        ),
        Err(ObjectError::MissingPermission)
    );

    // 4. Blind archival host traverses paged HistoryIndex H2 -> H1 with zero keys.
    let h2_cid = &ids_to_cids["history-index-paged-object"];
    let (h2_dec, h2) = decode_history_index_object(
        h2_cid,
        &store[h2_cid],
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode H2");
    let h1_cid = h2.prev_index().expect("H2 chains to H1");
    assert_eq!(h1_cid, &ids_to_cids["history-index-rolling-window-object"]);
    assert!(h2_dec.links().contains(h1_cid));
    let (_, h1) = decode_history_index_object(
        h1_cid,
        &store[h1_cid],
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decode H1");
    assert_eq!(h1.prev_index(), None);
    assert_eq!(h1.entries().len(), 2);
}
