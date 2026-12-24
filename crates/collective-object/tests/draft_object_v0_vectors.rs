//! Conformance tests locking `collective-object` against the committed
//! language-neutral fixtures under `spec/vectors/draft-object-v0/`
//! (ADR 0004, ADR 0009, ADR 0010).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use collective_object::{
    AccessEnvelope, AccessSlot, BoundKind, Cid, CidVersion, CodecStage, CompressionCodec,
    DRAFT_AEAD_NONCE_LEN, EncryptionCodec, EnvelopeVersion, FaultAttribution, FormatPolicy,
    HashAlgorithm, LinkOrderViolation, ObjectBounds, ObjectError, ObjectKey, ObjectRef,
    PayloadCodecHeader, PayloadCodecVersion, SerializationCodec, UnsupportedCodecReason,
    WriteEncryption, decode_access_envelope, decode_access_envelope_object, decode_object,
    decode_object_for_ref, decode_object_ref, decode_object_ref_prefix, decode_uvarint,
    encode_access_envelope, encode_access_envelope_object, encode_envelope, encode_object,
    encode_object_ref, verify_and_decode_envelope,
};

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/draft-object-v0")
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

    fn as_bool(&self) -> bool {
        match self {
            Self::Bool(b) => *b,
            other => panic!("expected JSON bool, got {other:?}"),
        }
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

fn load_manifest() -> Json {
    let manifest_path = vectors_dir().join("manifest.json");
    let raw = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", manifest_path.display()));
    let manifest = JsonParser::parse(&raw);
    assert_eq!(manifest.field("format").as_str(), "draft-object-v0");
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

fn parse_bounds(entry: &Json) -> ObjectBounds {
    match entry.opt_field("bounds") {
        None => ObjectBounds::DRAFT_DEFAULT,
        Some(obj) => ObjectBounds {
            max_raw_object_bytes: obj.field("max_raw_object_bytes").as_usize(),
            max_links: obj.field("max_links").as_usize(),
            max_decompressed_bytes: obj.field("max_decompressed_bytes").as_usize(),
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

fn parse_ref_list_entity(entity_bytes: &[u8]) -> Vec<ObjectRef> {
    let (count, mut rest) = decode_uvarint(entity_bytes).expect("valid ref-list count");
    let mut refs = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let (r, next) = decode_object_ref_prefix(rest).expect("valid embedded ObjectRef");
        refs.push(r);
        rest = next;
    }
    assert!(rest.is_empty(), "trailing bytes in fixture ref-list entity");
    refs
}

fn verify_positive_vector(entry: &Json) {
    let id = entry.field("id").as_str();
    let kind = entry.field("kind").as_str();
    let raw_bytes = load_and_verify_fixture_bytes(entry);

    match kind {
        "cid" => {
            let input = decode_hex(entry.field("input_hex").as_str());
            let version = CidVersion::from_u8(entry.field("version").as_u8());
            let alg = HashAlgorithm::from_u8(entry.field("hash_algorithm").as_u8());
            let expected_text = entry.field("cid_text").as_str();

            // Encode to exact bytes
            let encoded = Cid::from_raw_bytes(version, alg, &input)
                .unwrap_or_else(|e| panic!("vector `{id}` encode failed: {e}"));
            assert_eq!(encoded.as_canonical_bytes(), raw_bytes.as_slice(), "`{id}`");
            assert_eq!(encoded.to_text(), expected_text, "`{id}`");
            assert_eq!(format!("{encoded}"), expected_text, "`{id}`");

            // Decode binary & text and round-trip
            let decoded_bin = Cid::from_canonical_bytes(&raw_bytes)
                .unwrap_or_else(|e| panic!("vector `{id}` binary decode failed: {e}"));
            let decoded_txt = Cid::from_text(expected_text)
                .unwrap_or_else(|e| panic!("vector `{id}` text decode failed: {e}"));
            let parsed_str: Cid = expected_text
                .parse()
                .unwrap_or_else(|e| panic!("vector `{id}` FromStr failed: {e}"));
            assert_eq!(decoded_bin, encoded, "`{id}`");
            assert_eq!(decoded_txt, encoded, "`{id}`");
            assert_eq!(parsed_str, encoded, "`{id}`");
            assert_eq!(decoded_bin.verify_raw_bytes(&input), Ok(()), "`{id}`");

            // DurableOnly rejects draft CID
            assert_eq!(
                decoded_bin.verify_raw_bytes_with_policy(&input, FormatPolicy::DurableOnly),
                Err(ObjectError::UnsupportedCidVersion { version })
            );
        }
        "object" => {
            let expected_cid = Cid::from_text(entry.field("cid").as_str()).expect("valid cid");
            let links: Vec<Cid> = entry
                .field("links")
                .as_array()
                .iter()
                .map(|c| Cid::from_text(c.as_str()).expect("valid link cid"))
                .collect();
            let codec_json = entry.field("payload_codec");
            let expected_header = PayloadCodecHeader::new(
                PayloadCodecVersion::from_u8(codec_json.field("version").as_u8()),
                SerializationCodec::from_u8(codec_json.field("serialization").as_u8()),
                CompressionCodec::from_u8(codec_json.field("compression").as_u8()),
                EncryptionCodec::from_u8(codec_json.field("encryption").as_u8()),
            )
            .expect("valid codec header");
            let entity_bytes = decode_hex(entry.field("entity_hex").as_str());
            if let Some(expected_utf8) = entry.opt_field("entity_utf8") {
                assert_eq!(
                    std::str::from_utf8(&entity_bytes).expect("valid utf-8"),
                    expected_utf8.as_str(),
                    "`{id}`"
                );
            }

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

            // Encode to exact bytes and CID
            let encoded = encode_object(
                &links,
                &entity_bytes,
                expected_header.compression(),
                write_enc,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` encode_object failed: {e}"));
            assert_eq!(
                encode_hex(encoded.raw_bytes()),
                encode_hex(&raw_bytes),
                "vector `{id}` encoded bytes drifted from fixture"
            );
            assert_eq!(encoded.cid(), &expected_cid, "vector `{id}` CID drifted");

            // Host-side Steps 1–2 work WITHOUT keys (even for encrypted objects & foreign links)
            let host_env = verify_and_decode_envelope(
                &expected_cid,
                &raw_bytes,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` host envelope verify failed: {e}"));
            assert_eq!(
                host_env.version(),
                EnvelopeVersion::from_u8(entry.field("envelope_version").as_u8()),
                "`{id}`"
            );
            assert_eq!(host_env.links(), links.as_slice(), "`{id}`");
            assert_eq!(
                encode_envelope(&host_env),
                raw_bytes,
                "`{id}` env round-trip"
            );

            // Reader-side Steps 1–5 via ObjectRef
            let obj_ref = match &key {
                None => ObjectRef::public(expected_cid.clone()),
                Some(k) => ObjectRef::keyed(expected_cid.clone(), k.clone()),
            };
            let decoded = decode_object_for_ref(
                &obj_ref,
                &raw_bytes,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode_object_for_ref failed: {e}"));
            assert_eq!(decoded.codec_header(), expected_header, "`{id}`");
            assert_eq!(decoded.links(), links.as_slice(), "`{id}`");
            assert_eq!(decoded.entity_bytes(), entity_bytes.as_slice(), "`{id}`");

            // Step 6 link verification when fixture uses ref-list convention
            if entry
                .opt_field("entity_refs_convention")
                .is_some_and(Json::as_bool)
            {
                let embedded_refs = parse_ref_list_entity(decoded.entity_bytes());
                assert_eq!(
                    decoded.verify_required_refs(embedded_refs.iter()),
                    Ok(()),
                    "vector `{id}` Step 6 link check failed"
                );
            }

            // Foreign child CIDs remain unverifiable individually while parent succeeds
            if entry.opt_field("foreign_links").is_some_and(Json::as_bool) {
                let unverifiable_count = decoded
                    .links()
                    .iter()
                    .filter(|c| {
                        matches!(
                            c.verify_raw_bytes(b""),
                            Err(ObjectError::UnsupportedCidVersion { .. }
                                | ObjectError::UnsupportedHashAlgorithm { .. })
                        )
                    })
                    .count();
                assert_eq!(
                    unverifiable_count, 2,
                    "vector `{id}` expected 2 foreign child CIDs"
                );
            }

            // Round-trip re-encoding decoded parts produces exact original bytes
            let reencoded = encode_object(
                decoded.links(),
                decoded.entity_bytes(),
                decoded.codec_header().compression(),
                write_enc,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("round-trip encode");
            assert_eq!(
                reencoded.raw_bytes(),
                raw_bytes.as_slice(),
                "`{id}` round-trip"
            );
            assert_eq!(reencoded.cid(), &expected_cid, "`{id}` round-trip CID");

            // DurableOnly rejects draft objects
            assert_eq!(
                decode_object(
                    &expected_cid,
                    &raw_bytes,
                    key.as_ref(),
                    &ObjectBounds::DRAFT_DEFAULT,
                    FormatPolicy::DurableOnly,
                ),
                Err(ObjectError::UnsupportedCidVersion {
                    version: CidVersion::DRAFT_V1,
                })
            );
        }
        "object_ref" => {
            let cid = Cid::from_text(entry.field("cid").as_str()).expect("valid cid");
            let expected_ref = match entry.field("variant").as_str() {
                "public" => ObjectRef::public(cid),
                "keyed" => {
                    let key_bytes = decode_hex(entry.field("key_hex").as_str());
                    let key = ObjectKey::from_slice(&key_bytes).expect("valid key");
                    ObjectRef::keyed(cid, key)
                }
                other => panic!("unknown ObjectRef variant `{other}`"),
            };

            // Encode to exact bytes
            let encoded = encode_object_ref(&expected_ref);
            assert_eq!(
                encoded, raw_bytes,
                "vector `{id}` encode_object_ref drifted"
            );
            if expected_ref.is_public() {
                // Public ref carries 1 tag byte + CID and 0 key bytes.
                assert_eq!(
                    encoded.len(),
                    1 + expected_ref.cid().as_canonical_bytes().len()
                );
            }

            // Decode & round-trip
            let decoded = decode_object_ref(&raw_bytes)
                .unwrap_or_else(|e| panic!("vector `{id}` decode_object_ref failed: {e}"));
            assert_eq!(decoded, expected_ref, "`{id}`");
            assert_eq!(encode_object_ref(&decoded), raw_bytes, "`{id}` round-trip");
        }
        "access_envelope_payload" => {
            let ae = build_expected_access_envelope(entry);
            let encoded = encode_access_envelope(&ae);
            assert_eq!(
                encoded, raw_bytes,
                "vector `{id}` encode_access_envelope drifted"
            );

            let decoded = decode_access_envelope(
                &raw_bytes,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode_access_envelope failed: {e}"));
            assert_eq!(decoded, ae, "`{id}`");
            assert_eq!(
                decoded.validate_at_depth(entry.field("depth").as_usize()),
                Ok(()),
                "`{id}` depth"
            );
            assert_eq!(
                encode_access_envelope(&decoded),
                raw_bytes,
                "`{id}` round-trip"
            );

            // Standalone decoder accepts exact max_decompressed_bytes limit and rejects 1 byte over.
            let exact_bounds = ObjectBounds {
                max_decompressed_bytes: raw_bytes.len(),
                ..ObjectBounds::DRAFT_DEFAULT
            };
            assert_eq!(
                decode_access_envelope(&raw_bytes, &exact_bounds, FormatPolicy::AllowDraft),
                Ok(ae),
                "`{id}` exact max_decompressed_bytes"
            );
            let tight_bounds = ObjectBounds {
                max_decompressed_bytes: raw_bytes.len() - 1,
                ..ObjectBounds::DRAFT_DEFAULT
            };
            assert_eq!(
                decode_access_envelope(&raw_bytes, &tight_bounds, FormatPolicy::AllowDraft),
                Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::DecompressedBytes,
                    actual: raw_bytes.len(),
                    limit: raw_bytes.len() - 1,
                }),
                "`{id}` over max_decompressed_bytes"
            );

            // DurableOnly rejects draft AccessEnvelope payload
            assert!(matches!(
                decode_access_envelope(
                    &raw_bytes,
                    &ObjectBounds::DRAFT_DEFAULT,
                    FormatPolicy::DurableOnly,
                ),
                Err(ObjectError::MalformedEncoding { .. })
            ));
        }
        "access_envelope_object" => {
            let expected_cid = Cid::from_text(entry.field("cid").as_str()).expect("valid cid");
            let expected_links: Vec<Cid> = entry
                .field("links")
                .as_array()
                .iter()
                .map(|c| Cid::from_text(c.as_str()).expect("valid link cid"))
                .collect();
            let depth = entry.field("depth").as_usize();
            let ae = build_expected_access_envelope(entry);

            // Encode to exact bytes and CID
            let encoded = encode_access_envelope_object(
                &ae,
                CompressionCodec::NONE,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` encode_access_envelope_object failed: {e}"));
            assert_eq!(encoded.raw_bytes(), raw_bytes.as_slice(), "`{id}` bytes");
            assert_eq!(encoded.cid(), &expected_cid, "`{id}` CID");

            // Full 6-step decode + outer codec + depth + Step 6 link verification
            let (decoded_obj, decoded_ae) = decode_access_envelope_object(
                &expected_cid,
                &raw_bytes,
                depth,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap_or_else(|e| panic!("vector `{id}` decode_access_envelope_object failed: {e}"));
            assert_eq!(decoded_obj.links(), expected_links.as_slice(), "`{id}`");
            assert!(!decoded_obj.codec_header().is_encrypted(), "`{id}`");
            assert_eq!(decoded_ae, ae, "`{id}`");

            // Round-trip
            let reencoded = encode_access_envelope_object(
                &decoded_ae,
                decoded_obj.codec_header().compression(),
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("round-trip access envelope object");
            assert_eq!(
                reencoded.raw_bytes(),
                raw_bytes.as_slice(),
                "`{id}` round-trip"
            );
            assert_eq!(reencoded.cid(), &expected_cid, "`{id}` round-trip CID");
        }
        other => panic!("unknown positive vector kind `{other}` in `{id}`"),
    }
}

fn build_expected_access_envelope(entry: &Json) -> AccessEnvelope {
    let target_cid = Cid::from_text(entry.field("target_cid").as_str()).expect("valid target_cid");
    let slots: Vec<AccessSlot> = entry
        .field("slots_hex")
        .as_array()
        .iter()
        .map(|s| AccessSlot::new(decode_hex(s.as_str())).expect("valid slot"))
        .collect();
    let subgroup_links: Vec<Cid> = entry
        .field("subgroup_links")
        .as_array()
        .iter()
        .map(|c| Cid::from_text(c.as_str()).expect("valid subgroup cid"))
        .collect();
    let roster = entry
        .opt_field("roster_hex")
        .map(|r| decode_hex(r.as_str()));
    AccessEnvelope::new(target_cid, slots, subgroup_links, roster).expect("valid AccessEnvelope")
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
        "CidMismatch" => {
            let exp = Cid::from_text(expected.field("expected_cid").as_str()).expect("cid");
            let act = Cid::from_text(expected.field("actual_cid").as_str()).expect("cid");
            assert_eq!(
                actual_err,
                &ObjectError::CidMismatch {
                    expected: exp,
                    actual: act,
                },
                "vector `{id}`"
            );
        }
        "RawObjectTooLarge" => {
            assert_eq!(
                actual_err,
                &ObjectError::RawObjectTooLarge {
                    actual: expected.field("actual").as_usize(),
                    limit: expected.field("limit").as_usize(),
                },
                "vector `{id}`"
            );
        }
        "UnsupportedCidVersion" => {
            assert_eq!(
                actual_err,
                &ObjectError::UnsupportedCidVersion {
                    version: CidVersion::from_u8(expected.field("version").as_u8()),
                },
                "vector `{id}`"
            );
        }
        "UnsupportedHashAlgorithm" => {
            assert_eq!(
                actual_err,
                &ObjectError::UnsupportedHashAlgorithm {
                    algorithm: HashAlgorithm::from_u8(expected.field("algorithm").as_u8()),
                },
                "vector `{id}`"
            );
        }
        "UnknownEnvelopeVersion" => {
            assert_eq!(
                actual_err,
                &ObjectError::UnknownEnvelopeVersion {
                    version: EnvelopeVersion::from_u8(expected.field("version").as_u8()),
                },
                "vector `{id}`"
            );
        }
        "UnsortedOrDuplicateLinks" => {
            let kind = match expected.field("violation").as_str() {
                "Unsorted" => LinkOrderViolation::Unsorted,
                "Duplicate" => LinkOrderViolation::Duplicate,
                other => panic!("unknown LinkOrderViolation `{other}`"),
            };
            assert_eq!(
                actual_err,
                &ObjectError::UnsortedOrDuplicateLinks {
                    index: expected.field("index").as_usize(),
                    kind,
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
                other => panic!("unknown BoundKind `{other}`"),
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
        "UnsupportedCodec" => {
            let stage = match expected.field("stage").as_str() {
                "PayloadCodecVersion" => CodecStage::PayloadCodecVersion,
                "Serialization" => CodecStage::Serialization,
                "Compression" => CodecStage::Compression,
                "Encryption" => CodecStage::Encryption,
                other => panic!("unknown CodecStage `{other}`"),
            };
            let reason = match expected.field("reason").as_str() {
                "Unknown" => UnsupportedCodecReason::Unknown,
                "DraftNotAllowed" => UnsupportedCodecReason::DraftNotAllowed,
                other => panic!("unknown UnsupportedCodecReason `{other}`"),
            };
            assert_eq!(
                actual_err,
                &ObjectError::UnsupportedCodec {
                    stage,
                    id: expected.field("id").as_u8(),
                    reason,
                },
                "vector `{id}`"
            );
        }
        "MissingPermission" => {
            assert_eq!(actual_err, &ObjectError::MissingPermission, "vector `{id}`");
        }
        "ReferenceCodecMismatch" => {
            assert_eq!(
                actual_err,
                &ObjectError::ReferenceCodecMismatch,
                "vector `{id}`"
            );
        }
        "DecryptionFailed" => {
            assert_eq!(actual_err, &ObjectError::DecryptionFailed, "vector `{id}`");
        }
        "DecompressionFailed" => {
            assert_eq!(
                actual_err,
                &ObjectError::DecompressionFailed,
                "vector `{id}`"
            );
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
        let bounds = parse_bounds(entry);
        let policy = parse_policy(entry);
        let expected_err = entry.field("expected_error");

        let actual_err: ObjectError = match target {
            "cid_binary" => Cid::from_canonical_bytes(&raw_bytes).expect_err(&format!(
                "vector `{id}` must fail Cid::from_canonical_bytes"
            )),
            "cid_text" => {
                let text = std::str::from_utf8(&raw_bytes).expect("UTF-8 cid text fixture");
                Cid::from_text(text).expect_err(&format!("vector `{id}` must fail Cid::from_text"))
            }
            "envelope" => {
                let cid = Cid::from_text(entry.field("expected_cid").as_str()).expect("cid");
                verify_and_decode_envelope(&cid, &raw_bytes, &bounds, policy).expect_err(&format!(
                    "vector `{id}` must fail verify_and_decode_envelope"
                ))
            }
            "object" => {
                let cid = Cid::from_text(entry.field("expected_cid").as_str()).expect("cid");
                let key = entry
                    .opt_field("key_hex")
                    .map(|k| ObjectKey::from_slice(&decode_hex(k.as_str())).expect("key"));
                decode_object(&cid, &raw_bytes, key.as_ref(), &bounds, policy)
                    .expect_err(&format!("vector `{id}` must fail decode_object"))
            }
            "object_for_ref" => {
                let cid = Cid::from_text(entry.field("expected_cid").as_str()).expect("cid");
                let key = ObjectKey::from_slice(&decode_hex(entry.field("key_hex").as_str()))
                    .expect("key");
                let reference = ObjectRef::keyed(cid, key);
                decode_object_for_ref(&reference, &raw_bytes, &bounds, policy)
                    .expect_err(&format!("vector `{id}` must fail decode_object_for_ref"))
            }
            "object_step6" => {
                let cid = Cid::from_text(entry.field("expected_cid").as_str()).expect("cid");
                let decoded = decode_object(&cid, &raw_bytes, None, &bounds, policy)
                    .unwrap_or_else(|e| panic!("vector `{id}` Steps 1-5 must pass, got {e:?}"));
                let required: Vec<Cid> = entry
                    .field("required_links")
                    .as_array()
                    .iter()
                    .map(|c| Cid::from_text(c.as_str()).expect("cid"))
                    .collect();
                decoded
                    .verify_required_links(required.iter())
                    .expect_err(&format!("vector `{id}` must fail Step 6 link verification"))
            }
            "object_ref" => decode_object_ref(&raw_bytes)
                .expect_err(&format!("vector `{id}` must fail decode_object_ref")),
            "access_envelope_payload" => decode_access_envelope(&raw_bytes, &bounds, policy)
                .expect_err(&format!("vector `{id}` must fail decode_access_envelope")),
            "access_envelope_object" => {
                let cid = Cid::from_text(entry.field("expected_cid").as_str()).expect("cid");
                let depth = entry.field("depth").as_usize();
                decode_access_envelope_object(&cid, &raw_bytes, depth, &bounds, policy).expect_err(
                    &format!("vector `{id}` must fail decode_access_envelope_object"),
                )
            }
            other => panic!("unknown malformed target `{other}` in `{id}`"),
        };

        assert_expected_error(id, &actual_err, expected_err);
    }
}

#[test]
fn end_to_end_merkle_dag_traversal_over_committed_public_and_encrypted_fixtures() {
    let manifest = load_manifest();

    // Load all valid objects into a bare-Cid host store (proving host sees zero keys).
    let mut store: BTreeMap<Cid, Vec<u8>> = BTreeMap::new();
    let mut ids_to_cids: BTreeMap<String, Cid> = BTreeMap::new();
    let mut b1_enc_key: Option<ObjectKey> = None;

    for entry in manifest.field("valid").as_array() {
        let id = entry.field("id").as_str().to_string();
        let kind = entry.field("kind").as_str();
        if kind == "object" || kind == "access_envelope_object" {
            let cid = Cid::from_text(entry.field("cid").as_str()).expect("cid");
            let raw = load_and_verify_fixture_bytes(entry);
            store.insert(cid.clone(), raw);
            ids_to_cids.insert(id.clone(), cid);
            if id == "object-b1-encrypted" {
                let key_bytes = decode_hex(entry.field("key_hex").as_str());
                b1_enc_key = Some(ObjectKey::from_slice(&key_bytes).expect("key"));
            }
        }
    }

    // 1. Walk public DAG: E1 -> R1 -> [A, B1] -> B1 -> [P1 ("1890"), Q ("page 8 text")].
    let e1_cid = &ids_to_cids["access-envelope-object"];
    let (_, e1) = decode_access_envelope_object(
        e1_cid,
        &store[e1_cid],
        1,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid E1");
    assert_eq!(e1.child_envelope_depth(1), Ok(Some(2)));

    let r1_ref = ObjectRef::public(e1.target_cid().clone());
    assert_eq!(r1_ref.cid(), &ids_to_cids["object-r1-collection"]);
    let r1_dec = decode_object_for_ref(
        &r1_ref,
        &store[r1_ref.cid()],
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid R1");
    let r1_refs = parse_ref_list_entity(r1_dec.entity_bytes());
    r1_dec
        .verify_required_refs(r1_refs.iter())
        .expect("R1 links match");
    assert_eq!(r1_refs.len(), 2);

    let a_dec = decode_object_for_ref(
        &r1_refs[0],
        &store[r1_refs[0].cid()],
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid A");
    assert_eq!(a_dec.entity_bytes(), b"town atlas v1");

    let b1_dec = decode_object_for_ref(
        &r1_refs[1],
        &store[r1_refs[1].cid()],
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid B1");
    let b1_refs = parse_ref_list_entity(b1_dec.entity_bytes());
    b1_dec
        .verify_required_refs(b1_refs.iter())
        .expect("B1 links match");

    let p1_dec = decode_object_for_ref(
        &b1_refs[0],
        &store[b1_refs[0].cid()],
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid P1");
    assert_eq!(p1_dec.entity_bytes(), b"1890");

    let q_dec = decode_object_for_ref(
        &b1_refs[1],
        &store[b1_refs[1].cid()],
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid Q");
    assert_eq!(q_dec.entity_bytes(), b"page 8 text");

    // 2. Walk encrypted capability DAG: B1_enc (keyed) -> [Keyed(P1_enc), Public(Q)].
    let b1_enc_ref = ObjectRef::keyed(
        ids_to_cids["object-b1-encrypted"].clone(),
        b1_enc_key.expect("b1_enc key"),
    );
    let b1_enc_dec = decode_object_for_ref(
        &b1_enc_ref,
        &store[b1_enc_ref.cid()],
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid B1_enc");
    let b1_enc_refs = parse_ref_list_entity(b1_enc_dec.entity_bytes());
    b1_enc_dec
        .verify_required_refs(b1_enc_refs.iter())
        .expect("B1_enc links match");
    assert!(b1_enc_refs[0].is_keyed());
    assert!(b1_enc_refs[1].is_public());

    // Regression (ADR 0010): Debug formatting DecodedObject must redact entity_bytes
    // and payload_section so embedded ObjectRef::Keyed child keys never leak.
    let child_key = b1_enc_refs[0].key().expect("keyed P1_enc child");
    let child_key_hex = encode_hex(child_key.as_bytes());
    let child_key_dec_prefix = format!(
        "{}, {}, {}, {}",
        child_key.as_bytes()[0],
        child_key.as_bytes()[1],
        child_key.as_bytes()[2],
        child_key.as_bytes()[3]
    );
    let b1_debug = format!("{b1_enc_dec:?}");
    let b1_debug_pretty = format!("{b1_enc_dec:#?}");
    for rendered in [&b1_debug, &b1_debug_pretty] {
        assert!(rendered.contains("DecodedObject"));
        assert!(rendered.contains(&format!(
            "entity_bytes_len: {}",
            b1_enc_dec.entity_bytes().len()
        )));
        assert!(rendered.contains(&format!(
            "payload_section_len: {}",
            b1_enc_dec.envelope().payload_section().len()
        )));
        assert!(!rendered.contains("entity_bytes:"));
        assert!(!rendered.contains("payload_section:"));
        assert!(!rendered.contains(&child_key_hex));
        assert!(!rendered.contains(&child_key_dec_prefix));
    }

    let p1_enc_dec = decode_object_for_ref(
        &b1_enc_refs[0],
        &store[b1_enc_refs[0].cid()],
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("decrypt P1_enc via capability embedded in B1_enc");
    assert_eq!(p1_enc_dec.entity_bytes(), b"1890");

    let shared_q_dec = decode_object_for_ref(
        &b1_enc_refs[1],
        &store[b1_enc_refs[1].cid()],
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("read shared public Q from encrypted B1_enc");
    assert_eq!(shared_q_dec.entity_bytes(), b"page 8 text");
}
