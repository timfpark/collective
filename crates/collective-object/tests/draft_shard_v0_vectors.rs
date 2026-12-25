//! Conformance tests locking `collective-object::shard` against the committed
//! language-neutral fixtures under `spec/vectors/draft-shard-v0/`
//! (ADR 0004, ADR 0009, ADR 0014).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use collective_object::{
    Cid, CidVersion, EnvelopeVersion, FnManifestPageLookup, FormatPolicy, HashAlgorithm,
    LinkOrderViolation, ManifestEntry, ManifestVerification, ObjectBounds, ObjectError,
    ShardBoundKind, ShardBounds, ShardCidListField, ShardDescriptorVersion, ShardError,
    ShardFaultAttribution, ShardFormat, ShardId, ShardLayoutViolation, ShardOverflowField,
    ShardRecordKind, UnsupportedVersionReason, build_shard, decode_envelope, decode_manifest_page,
    decode_shard_descriptor, encode_manifest_page, encode_shard_descriptor,
    verify_and_decode_manifest_page, verify_and_decode_shard_descriptor, verify_manifest,
    verify_manifest_entry_bytes,
};

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/draft-shard-v0")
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

fn load_manifest() -> Json {
    let manifest_path = vectors_dir().join("manifest.json");
    let raw = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", manifest_path.display()));
    let manifest = JsonParser::parse(&raw);
    assert_eq!(manifest.field("format").as_str(), "draft-shard-v0");
    assert_eq!(manifest.field("status").as_str(), "unstable-draft");
    manifest
}

fn load_and_verify_file(id: &str, rel_file: &str, expected_hex: &str) -> Vec<u8> {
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

fn parse_bounds(entry: &Json) -> ShardBounds {
    let mut b = ShardBounds::DRAFT_DEFAULT;
    if let Some(obj) = entry.opt_field("bounds") {
        if let Some(v) = obj.opt_field("max_descriptor_bytes") {
            b.max_descriptor_bytes = v.as_usize();
        }
        if let Some(v) = obj.opt_field("max_entry_roots") {
            b.max_entry_roots = v.as_usize();
        }
        if let Some(v) = obj.opt_field("max_stop_boundaries") {
            b.max_stop_boundaries = v.as_usize();
        }
        if let Some(v) = obj.opt_field("max_raw_object_bytes") {
            b.max_raw_object_bytes = v.as_usize();
        }
        if let Some(v) = obj.opt_field("max_manifest_page_bytes") {
            b.max_manifest_page_bytes = v.as_usize();
        }
        if let Some(v) = obj.opt_field("max_manifest_depth") {
            b.max_manifest_depth = v.as_u8();
        }
        if let Some(v) = obj.opt_field("max_manifest_pages") {
            b.max_manifest_pages = v.as_usize();
        }
        if let Some(v) = obj.opt_field("max_manifest_metadata_bytes") {
            b.max_manifest_metadata_bytes = v.as_usize();
        }
    }
    b
}

fn parse_policy(entry: &Json) -> FormatPolicy {
    match entry.opt_field("policy").map(Json::as_str) {
        None | Some("allow_draft") => FormatPolicy::AllowDraft,
        Some("durable_only") => FormatPolicy::DurableOnly,
        Some(other) => panic!("unknown format policy `{other}`"),
    }
}

fn permute_stride<T: Clone>(items: &[T], step: usize) -> Vec<T> {
    if items.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(items.len());
    let mut visited = vec![false; items.len()];
    let mut idx = 0;
    for _ in 0..items.len() {
        while visited[idx] {
            idx = (idx + 1) % items.len();
        }
        visited[idx] = true;
        out.push(items[idx].clone());
        idx = (idx + step) % items.len();
    }
    out
}

fn verify_positive_shard_vector(entry: &Json) {
    let id = entry.field("id").as_str();
    assert_eq!(entry.field("kind").as_str(), "shard", "`{id}`");

    let desc_bytes = load_and_verify_file(
        id,
        entry.field("descriptor_file").as_str(),
        entry.field("descriptor_raw_hex").as_str(),
    );
    let expected_shard_id = ShardId::from_text(entry.field("shard_id").as_str()).expect("shard_id");
    let expected_version =
        ShardDescriptorVersion::from_u8(entry.field("descriptor_version").as_u8());
    let expected_manifest_root =
        Cid::from_text(entry.field("manifest_root").as_str()).expect("manifest_root");
    let expected_entry_roots: Vec<Cid> = entry
        .field("entry_roots")
        .as_array()
        .iter()
        .map(|c| Cid::from_text(c.as_str()).expect("entry_root cid"))
        .collect();
    let expected_stops: Vec<Cid> = entry
        .field("stop_boundaries")
        .as_array()
        .iter()
        .map(|c| Cid::from_text(c.as_str()).expect("stop_boundary cid"))
        .collect();
    let expected_total_objects = entry.field("total_objects").as_u64();
    let expected_total_bytes = entry.field("total_bytes").as_u64();
    let expected_depth = entry.field("depth").as_u8();
    let expected_meta_bytes = entry.field("manifest_metadata_bytes").as_usize();

    let expected_entries: Vec<ManifestEntry> = entry
        .field("entries")
        .as_array()
        .iter()
        .map(|e| {
            ManifestEntry::new(
                Cid::from_text(e.field("object_cid").as_str()).expect("object_cid"),
                e.field("raw_byte_length").as_u64(),
            )
            .expect("valid entry")
        })
        .collect();

    let mut expected_pages = BTreeMap::new();
    for p in entry.field("pages").as_array() {
        let page_raw =
            load_and_verify_file(id, p.field("file").as_str(), p.field("raw_hex").as_str());
        let page_cid = Cid::from_text(p.field("cid").as_str()).expect("page cid");

        // Domain separation: edition ObjectEnvelope parser must reject every manifest page.
        assert_eq!(
            decode_envelope(
                &page_raw,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft
            ),
            Err(ObjectError::UnknownEnvelopeVersion {
                version: EnvelopeVersion::from_u8(0x00),
            }),
            "`{id}` page domain separation"
        );

        // Verify & decode standalone page + round-trip.
        let decoded_page = verify_and_decode_manifest_page(
            &page_cid,
            &page_raw,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap_or_else(|e| panic!("`{id}` page verify failed: {e}"));
        let reencoded_page = encode_manifest_page(
            &decoded_page,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("reencode page");
        assert_eq!(reencoded_page, page_raw, "`{id}` page round-trip");

        // DurableOnly rejects draft manifest page.
        let dur_verify_err = verify_and_decode_manifest_page(
            &page_cid,
            &page_raw,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly,
        )
        .unwrap_err();
        assert_eq!(
            dur_verify_err.fault_attribution(),
            ShardFaultAttribution::PolicyGap
        );
        let dur_decode_err = decode_manifest_page(
            &page_raw,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly,
        )
        .unwrap_err();
        assert_eq!(
            dur_decode_err,
            ShardError::UnsupportedDescriptorVersion {
                version: ShardDescriptorVersion::DRAFT_V1,
                reason: UnsupportedVersionReason::DraftNotAllowed,
            }
        );

        assert!(
            expected_pages.insert(page_cid, page_raw).is_none(),
            "`{id}` duplicate page CID in fixture"
        );
    }

    // Domain separation: edition ObjectEnvelope parser must reject ShardDescriptor.
    assert_eq!(
        decode_envelope(
            &desc_bytes,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft
        ),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(0x00),
        }),
        "`{id}` descriptor domain separation"
    );

    // Build shard under 3 distinct input permutations (forward, reversed, stride + duplicates)
    // and assert bit-for-bit equality against the independently generated fixtures!
    let mut rev_entries = expected_entries.clone();
    rev_entries.reverse();
    let mut rev_roots = expected_entry_roots.clone();
    rev_roots.reverse();
    let mut rev_stops = expected_stops.clone();
    rev_stops.reverse();

    let mut stride_entries = permute_stride(&expected_entries, 5);
    stride_entries.push(expected_entries[0].clone());

    for (label, ents, rts, stps) in [
        (
            "forward",
            expected_entries.clone(),
            expected_entry_roots.clone(),
            expected_stops.clone(),
        ),
        ("reversed", rev_entries, rev_roots, rev_stops),
        (
            "stride+dup",
            stride_entries,
            permute_stride(&expected_entry_roots, 3),
            permute_stride(&expected_stops, 3),
        ),
    ] {
        let built = build_shard(
            ShardFormat::DRAFT_V1,
            ents,
            rts,
            stps,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap_or_else(|e| panic!("`{id}` ({label}) build_shard failed: {e}"));

        assert_eq!(
            encode_hex(built.descriptor_bytes()),
            encode_hex(&desc_bytes),
            "`{id}` ({label}) descriptor bytes drifted from fixture"
        );
        assert_eq!(
            built.shard_id(),
            &expected_shard_id,
            "`{id}` ({label}) ShardId drifted"
        );
        assert_eq!(
            built.manifest().manifest_root(),
            &expected_manifest_root,
            "`{id}` ({label}) manifest_root drifted"
        );
        assert_eq!(
            built.manifest().depth(),
            expected_depth,
            "`{id}` ({label}) depth drifted"
        );
        assert_eq!(
            built.manifest().manifest_metadata_bytes(),
            expected_meta_bytes,
            "`{id}` ({label}) metadata bytes drifted"
        );
        assert_eq!(
            built.manifest().pages(),
            &expected_pages,
            "`{id}` ({label}) manifest pages drifted"
        );
    }

    // Verify & decode descriptor from fixture bytes.
    let decoded_desc = verify_and_decode_shard_descriptor(
        &expected_shard_id,
        &desc_bytes,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_or_else(|e| panic!("`{id}` verify descriptor failed: {e}"));
    assert_eq!(
        decoded_desc.descriptor_version(),
        expected_version,
        "`{id}`"
    );
    assert_eq!(
        decoded_desc.manifest_root(),
        &expected_manifest_root,
        "`{id}`"
    );
    assert_eq!(
        decoded_desc.entry_roots(),
        expected_entry_roots.as_slice(),
        "`{id}`"
    );
    assert_eq!(
        decoded_desc.stop_boundaries(),
        expected_stops.as_slice(),
        "`{id}`"
    );
    assert_eq!(
        decoded_desc.total_objects(),
        expected_total_objects,
        "`{id}`"
    );
    assert_eq!(decoded_desc.total_bytes(), expected_total_bytes, "`{id}`");
    assert_eq!(
        encode_shard_descriptor(
            &decoded_desc,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft
        )
        .expect("reencode descriptor"),
        desc_bytes,
        "`{id}` descriptor round-trip"
    );

    // DurableOnly rejects draft descriptor.
    assert_eq!(
        verify_and_decode_shard_descriptor(
            &expected_shard_id,
            &desc_bytes,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly,
        ),
        Err(ShardError::UnsupportedCidVersion {
            version: CidVersion::DRAFT_V1,
        }),
        "`{id}` DurableOnly verify"
    );
    assert_eq!(
        decode_shard_descriptor(
            &desc_bytes,
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::DurableOnly,
        ),
        Err(ShardError::UnsupportedDescriptorVersion {
            version: ShardDescriptorVersion::DRAFT_V1,
            reason: UnsupportedVersionReason::DraftNotAllowed,
        }),
        "`{id}` DurableOnly decode"
    );

    // Full manifest verification over fixture pages.
    let verified = verify_manifest(
        &decoded_desc,
        &expected_pages,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap_or_else(|e| panic!("`{id}` verify_manifest failed: {e}"));
    let ManifestVerification::Complete(v) = verified else {
        panic!("`{id}` expected complete manifest verification");
    };
    assert_eq!(v.entries(), expected_entries.as_slice(), "`{id}` entries");
    assert_eq!(v.total_objects(), expected_total_objects, "`{id}`");
    assert_eq!(v.total_bytes(), expected_total_bytes, "`{id}`");
    assert_eq!(v.depth(), expected_depth, "`{id}`");
    assert_eq!(v.page_count(), expected_pages.len(), "`{id}`");
    assert_eq!(v.manifest_metadata_bytes(), expected_meta_bytes, "`{id}`");

    // Foreign non-entry object_cid verifies cleanly in manifest, yields PolicyGap on raw-byte check.
    if let Some(foreign_hex) = entry.opt_field("foreign_non_entry_cid") {
        let foreign_cid = Cid::from_text(foreign_hex.as_str()).expect("foreign cid");
        let foreign_entry = v.get_entry(&foreign_cid).expect("foreign entry present");
        let err = verify_manifest_entry_bytes(
            foreign_entry,
            &vec![0u8; foreign_entry.raw_byte_length() as usize],
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap_err();
        assert_eq!(
            err,
            ShardError::UnsupportedHashAlgorithm {
                algorithm: HashAlgorithm::from_u8(0x82),
            },
            "`{id}` foreign non-entry PolicyGap"
        );
        assert!(err.is_policy_gap());
    }
}

fn parse_bound_kind(s: &str) -> ShardBoundKind {
    match s {
        "DescriptorBytes" => ShardBoundKind::DescriptorBytes,
        "EntryRootCount" => ShardBoundKind::EntryRootCount,
        "StopBoundaryCount" => ShardBoundKind::StopBoundaryCount,
        "RawObjectBytes" => ShardBoundKind::RawObjectBytes,
        "ManifestPageBytes" => ShardBoundKind::ManifestPageBytes,
        "ManifestDepth" => ShardBoundKind::ManifestDepth,
        "ManifestPageCount" => ShardBoundKind::ManifestPageCount,
        "ManifestMetadataBytes" => ShardBoundKind::ManifestMetadataBytes,
        other => panic!("unknown ShardBoundKind `{other}`"),
    }
}

fn parse_record_kind(s: &str) -> ShardRecordKind {
    match s {
        "ShardDescriptor" => ShardRecordKind::ShardDescriptor,
        "ManifestLeafPage" => ShardRecordKind::ManifestLeafPage,
        "ManifestInternalPage" => ShardRecordKind::ManifestInternalPage,
        other => panic!("unknown ShardRecordKind `{other}`"),
    }
}

fn assert_expected_error(id: &str, actual_err: &ShardError, expected: &Json) {
    let expected_fault = match expected.field("fault_attribution").as_str() {
        "Peer" => ShardFaultAttribution::Peer,
        "PolicyGap" => ShardFaultAttribution::PolicyGap,
        "Publisher" => ShardFaultAttribution::Publisher,
        other => panic!("unknown fault_attribution `{other}` in `{id}`"),
    };
    assert_eq!(
        actual_err.fault_attribution(),
        expected_fault,
        "vector `{id}` fault attribution mismatch (err = {actual_err:?})"
    );

    match expected.field("variant").as_str() {
        "IntegrityMismatch" => {
            let exp = Cid::from_text(expected.field("expected_cid").as_str()).expect("cid");
            let act = Cid::from_text(expected.field("actual_cid").as_str()).expect("cid");
            assert_eq!(
                actual_err,
                &ShardError::IntegrityMismatch {
                    expected: exp,
                    actual: act,
                },
                "vector `{id}`"
            );
        }
        "RawRecordTooLarge" => {
            assert_eq!(
                actual_err,
                &ShardError::RawRecordTooLarge {
                    kind: parse_bound_kind(expected.field("bound_kind").as_str()),
                    actual: expected.field("actual").as_usize(),
                    limit: expected.field("limit").as_usize(),
                },
                "vector `{id}`"
            );
        }
        "UnsupportedCidVersion" => {
            assert_eq!(
                actual_err,
                &ShardError::UnsupportedCidVersion {
                    version: CidVersion::from_u8(expected.field("version").as_u8()),
                },
                "vector `{id}`"
            );
        }
        "UnsupportedHashAlgorithm" => {
            assert_eq!(
                actual_err,
                &ShardError::UnsupportedHashAlgorithm {
                    algorithm: HashAlgorithm::from_u8(expected.field("algorithm").as_u8()),
                },
                "vector `{id}`"
            );
        }
        "UnsupportedDescriptorVersion" => {
            let reason = match expected.field("reason").as_str() {
                "Unknown" => UnsupportedVersionReason::Unknown,
                "DraftNotAllowed" => UnsupportedVersionReason::DraftNotAllowed,
                other => panic!("unknown reason `{other}`"),
            };
            assert_eq!(
                actual_err,
                &ShardError::UnsupportedDescriptorVersion {
                    version: ShardDescriptorVersion::from_u8(expected.field("version").as_u8()),
                    reason,
                },
                "vector `{id}`"
            );
        }
        "MalformedEncoding" => {
            assert!(
                matches!(actual_err, ShardError::MalformedEncoding { .. }),
                "vector `{id}` expected MalformedEncoding, got {actual_err:?}"
            );
        }
        "UnexpectedRecordKind" => {
            let actual_kind = parse_record_kind(expected.field("actual").as_str());
            assert!(
                matches!(
                    actual_err,
                    ShardError::UnexpectedRecordKind { actual, .. } if *actual == actual_kind
                ),
                "vector `{id}` expected UnexpectedRecordKind({actual_kind:?}), got {actual_err:?}"
            );
        }
        "EmptyEntryRoots" => {
            assert_eq!(actual_err, &ShardError::EmptyEntryRoots, "vector `{id}`");
        }
        "UnsortedOrDuplicateCids" => {
            let field = match expected.field("field").as_str() {
                "EntryRoots" => ShardCidListField::EntryRoots,
                "StopBoundaries" => ShardCidListField::StopBoundaries,
                "ManifestEntries" => ShardCidListField::ManifestEntries,
                other => panic!("unknown ShardCidListField `{other}`"),
            };
            let kind = match expected.field("violation").as_str() {
                "Unsorted" => LinkOrderViolation::Unsorted,
                "Duplicate" => LinkOrderViolation::Duplicate,
                other => panic!("unknown LinkOrderViolation `{other}`"),
            };
            assert_eq!(
                actual_err,
                &ShardError::UnsortedOrDuplicateCids {
                    field,
                    index: expected.field("index").as_usize(),
                    kind,
                },
                "vector `{id}`"
            );
        }
        "BoundaryOverlap" => {
            let cid = Cid::from_text(expected.field("cid").as_str()).expect("cid");
            assert_eq!(
                actual_err,
                &ShardError::BoundaryOverlap { cid },
                "vector `{id}`"
            );
        }
        "MissingEntryRoot" => {
            let cid = Cid::from_text(expected.field("cid").as_str()).expect("cid");
            assert_eq!(
                actual_err,
                &ShardError::MissingEntryRoot { cid },
                "vector `{id}`"
            );
        }
        "ZeroEntryByteLength" => {
            let object_cid = Cid::from_text(expected.field("object_cid").as_str()).expect("cid");
            assert_eq!(
                actual_err,
                &ShardError::ZeroEntryByteLength { object_cid },
                "vector `{id}`"
            );
        }
        "EntryByteLengthMismatch" => {
            let object_cid = Cid::from_text(expected.field("object_cid").as_str()).expect("cid");
            assert_eq!(
                actual_err,
                &ShardError::EntryByteLengthMismatch {
                    object_cid,
                    expected: expected.field("expected").as_u64(),
                    actual: expected.field("actual").as_u64(),
                },
                "vector `{id}`"
            );
        }
        "BoundsExceeded" => {
            assert_eq!(
                actual_err,
                &ShardError::BoundsExceeded {
                    kind: parse_bound_kind(expected.field("bound_kind").as_str()),
                    actual: expected.field("actual").as_u64(),
                    limit: expected.field("limit").as_u64(),
                },
                "vector `{id}`"
            );
        }
        "NonCanonicalLayout" => {
            let violation = match expected.field("violation").as_str() {
                "WrappedSingleLeaf" => ShardLayoutViolation::WrappedSingleLeaf,
                "NonCanonicalFanout" => ShardLayoutViolation::NonCanonicalFanout {
                    level: expected.field("level").as_u8(),
                    expected: expected.field("expected").as_usize(),
                    actual: expected.field("actual").as_usize(),
                },
                "NonCanonicalChildSubtreeCount" => {
                    ShardLayoutViolation::NonCanonicalChildSubtreeCount {
                        level: expected.field("level").as_u8(),
                        child_index: expected.field("child_index").as_usize(),
                        expected: expected.field("expected").as_u64(),
                        actual: expected.field("actual").as_u64(),
                    }
                }
                "UnexpectedPageKind" => ShardLayoutViolation::UnexpectedPageKind {
                    expected_level: expected.field("expected_level").as_u8(),
                    actual_kind: parse_record_kind(expected.field("actual_kind").as_str()),
                },
                "UnexpectedTreeLevel" => ShardLayoutViolation::UnexpectedTreeLevel {
                    expected: expected.field("expected").as_u8(),
                    actual: expected.field("actual").as_u8(),
                },
                "DescriptorVersionMismatch" => ShardLayoutViolation::DescriptorVersionMismatch {
                    expected: ShardDescriptorVersion::from_u8(expected.field("expected").as_u8()),
                    actual: ShardDescriptorVersion::from_u8(expected.field("actual").as_u8()),
                },
                other => panic!("unknown ShardLayoutViolation `{other}`"),
            };
            assert_eq!(
                actual_err,
                &ShardError::NonCanonicalLayout { violation },
                "vector `{id}`"
            );
        }
        "OverlappingOrUnsortedChildRanges" => {
            assert_eq!(
                actual_err,
                &ShardError::OverlappingOrUnsortedChildRanges {
                    child_index: expected.field("child_index").as_usize(),
                },
                "vector `{id}`"
            );
        }
        "SubtotalMismatch" => {
            assert_eq!(
                actual_err,
                &ShardError::SubtotalMismatch {
                    expected_objects: expected.field("expected_objects").as_u64(),
                    actual_objects: expected.field("actual_objects").as_u64(),
                    expected_bytes: expected.field("expected_bytes").as_u64(),
                    actual_bytes: expected.field("actual_bytes").as_u64(),
                },
                "vector `{id}`"
            );
        }
        "InvalidTotals" => {
            assert!(
                matches!(actual_err, ShardError::InvalidTotals { .. }),
                "vector `{id}` expected InvalidTotals, got {actual_err:?}"
            );
        }
        "ArithmeticOverflow" => {
            let field = match expected.field("field").as_str() {
                "SubtreeObjectCount" => ShardOverflowField::SubtreeObjectCount,
                "SubtreeTotalBytes" => ShardOverflowField::SubtreeTotalBytes,
                "LeafTotalBytes" => ShardOverflowField::LeafTotalBytes,
                "ManifestMetadataBytes" => ShardOverflowField::ManifestMetadataBytes,
                other => panic!("unknown ShardOverflowField `{other}`"),
            };
            assert_eq!(
                actual_err,
                &ShardError::ArithmeticOverflow { field },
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

    for section in ["valid", "boundary"] {
        for entry in manifest.field(section).as_array() {
            let desc = entry.field("descriptor_file").as_str().to_string();
            assert!(listed.insert(desc), "duplicate descriptor file in manifest");
            for p in entry.field("pages").as_array() {
                let pf = p.field("file").as_str().to_string();
                assert!(listed.insert(pf), "duplicate page file in manifest");
            }
        }
    }

    for entry in manifest.field("malformed").as_array() {
        if let Some(f) = entry.opt_field("file") {
            assert!(
                listed.insert(f.as_str().to_string()),
                "duplicate malformed file in manifest"
            );
        }
        if let Some(df) = entry.opt_field("descriptor_file") {
            assert!(
                listed.insert(df.as_str().to_string()),
                "duplicate malformed descriptor file in manifest"
            );
        }
        if let Some(pages) = entry.opt_field("pages") {
            for p in pages.as_array() {
                assert!(
                    listed.insert(p.field("file").as_str().to_string()),
                    "duplicate malformed page file in manifest"
                );
            }
        }
    }

    let mut on_disk = BTreeSet::new();
    for subdir in ["valid", "boundary", "malformed"] {
        let dir = vectors_dir().join(subdir);
        for item in fs::read_dir(&dir).expect("read vector dir") {
            let path = item.expect("dir entry").path();
            if path.extension().and_then(|e| e.to_str()) == Some("bin") {
                let name = path.file_name().expect("file name").to_string_lossy();
                on_disk.insert(format!("{subdir}/{name}"));
            }
        }
    }

    assert_eq!(
        listed, on_disk,
        "manifest.json fixture list must exactly match committed .bin files"
    );
}

#[test]
fn valid_vectors_match_bytes_cids_permutations_domain_separation_and_policy() {
    let manifest = load_manifest();
    let entries = manifest.field("valid").as_array();
    assert!(!entries.is_empty());
    for entry in entries {
        verify_positive_shard_vector(entry);
    }
}

#[test]
fn boundary_vectors_match_exact_limits_and_multi_level_layout() {
    let manifest = load_manifest();
    let entries = manifest.field("boundary").as_array();
    assert!(!entries.is_empty());
    for entry in entries {
        verify_positive_shard_vector(entry);
    }
}

#[test]
fn malformed_vectors_reject_with_exact_error_variant_fault_attribution_and_pre_descent_guarantees()
{
    let manifest = load_manifest();
    let entries = manifest.field("malformed").as_array();
    assert!(!entries.is_empty());

    for entry in entries {
        let id = entry.field("id").as_str();
        let kind = entry.field("kind").as_str();
        let bounds = parse_bounds(entry);
        let policy = parse_policy(entry);
        let expected_error = entry.field("expected_error");

        let actual_err = match kind {
            "descriptor_verify" => {
                let raw = load_and_verify_file(
                    id,
                    entry.field("file").as_str(),
                    entry.field("raw_hex").as_str(),
                );
                let sid = ShardId::from_text(entry.field("expected_shard_id").as_str())
                    .expect("expected_shard_id");
                verify_and_decode_shard_descriptor(&sid, &raw, &bounds, policy)
                    .expect_err(&format!("vector `{id}` unexpectedly succeeded"))
            }
            "descriptor_decode" => {
                let raw = load_and_verify_file(
                    id,
                    entry.field("file").as_str(),
                    entry.field("raw_hex").as_str(),
                );
                decode_shard_descriptor(&raw, &bounds, policy)
                    .expect_err(&format!("vector `{id}` unexpectedly succeeded"))
            }
            "manifest_page_verify" => {
                let raw = load_and_verify_file(
                    id,
                    entry.field("file").as_str(),
                    entry.field("raw_hex").as_str(),
                );
                let page_cid = Cid::from_text(entry.field("expected_page_cid").as_str())
                    .expect("expected_page_cid");
                verify_and_decode_manifest_page(&page_cid, &raw, &bounds, policy)
                    .expect_err(&format!("vector `{id}` unexpectedly succeeded"))
            }
            "manifest_page_decode" => {
                let raw = load_and_verify_file(
                    id,
                    entry.field("file").as_str(),
                    entry.field("raw_hex").as_str(),
                );
                decode_manifest_page(&raw, &bounds, policy)
                    .expect_err(&format!("vector `{id}` unexpectedly succeeded"))
            }
            "entry_bytes" => {
                let raw = load_and_verify_file(
                    id,
                    entry.field("file").as_str(),
                    entry.field("raw_hex").as_str(),
                );
                let object_cid =
                    Cid::from_text(entry.field("object_cid").as_str()).expect("object_cid");
                let manifest_entry =
                    ManifestEntry::new(object_cid, entry.field("raw_byte_length").as_u64())
                        .expect("entry");
                verify_manifest_entry_bytes(&manifest_entry, &raw, &bounds, policy)
                    .expect_err(&format!("vector `{id}` unexpectedly succeeded"))
            }
            "manifest_tree" => {
                let desc_raw = load_and_verify_file(
                    id,
                    entry.field("descriptor_file").as_str(),
                    entry.field("descriptor_raw_hex").as_str(),
                );
                let sid = ShardId::from_text(entry.field("shard_id").as_str()).expect("shard_id");
                // Decode descriptor under default bounds first so verify_manifest
                // exercises descriptor + pre-descent bound enforcement under `bounds`.
                let descriptor = verify_and_decode_shard_descriptor(
                    &sid,
                    &desc_raw,
                    &ShardBounds::DRAFT_DEFAULT,
                    FormatPolicy::AllowDraft,
                )
                .unwrap_or_else(|e| panic!("`{id}` fixture descriptor must be valid: {e}"));

                let mut pages = BTreeMap::new();
                for p in entry.field("pages").as_array() {
                    let raw = load_and_verify_file(
                        id,
                        p.field("file").as_str(),
                        p.field("raw_hex").as_str(),
                    );
                    let cid = Cid::from_text(p.field("cid").as_str()).expect("page cid");
                    pages.insert(cid, raw);
                }

                let root_cid = descriptor.manifest_root().clone();
                let total_lookups = RefCell::new(0usize);
                let child_lookups = RefCell::new(0usize);
                let lookup = FnManifestPageLookup(|cid: &Cid| {
                    *total_lookups.borrow_mut() += 1;
                    if cid != &root_cid {
                        *child_lookups.borrow_mut() += 1;
                    }
                    pages.get(cid).cloned()
                });

                let err = verify_manifest(&descriptor, &lookup, &bounds, policy)
                    .expect_err(&format!("vector `{id}` unexpectedly succeeded"));

                if let Some(max_total) = entry.opt_field("max_total_lookups") {
                    assert!(
                        *total_lookups.borrow() <= max_total.as_usize(),
                        "vector `{id}` performed {} total lookups (max {})",
                        *total_lookups.borrow(),
                        max_total.as_usize()
                    );
                }
                if let Some(max_child) = entry.opt_field("max_child_lookups") {
                    assert!(
                        *child_lookups.borrow() <= max_child.as_usize(),
                        "vector `{id}` performed {} child lookups (max {})",
                        *child_lookups.borrow(),
                        max_child.as_usize()
                    );
                }
                err
            }
            other => panic!("unknown malformed vector kind `{other}` in `{id}`"),
        };

        assert_expected_error(id, &actual_err, expected_error);
    }
}
