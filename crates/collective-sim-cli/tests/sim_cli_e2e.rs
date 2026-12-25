//! End-to-end integration tests and separate-process identical-seed
//! determinism verification for `collective-sim-cli` (ADRs 0005, 0007, 0008).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

#[allow(dead_code)]
#[path = "../src/config/mod.rs"]
mod config;
#[allow(dead_code)]
#[path = "../src/dag_workload.rs"]
mod dag_workload;
#[allow(dead_code)]
#[path = "../src/fixture.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "../src/json.rs"]
mod json;

use collective_host::{GetObjectRequest, RetireMode, encode_get_object_request};
use collective_object::{CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption};
use config::{DatasetSpec, EditMutationSpec, HostSelectionSpec, LoadedLinkProfile, LoadedScenario};
use fixture::{
    Book, Collection, Page, encode_book_object, encode_collection_object, encode_page_object,
};
use sha2::{Digest, Sha256};

const BIN_PATH: &str = env!("CARGO_BIN_EXE_collective-sim-cli");

static TEMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempTestDir {
    path: PathBuf,
}

impl TempTestDir {
    fn new(label: &str) -> Self {
        let id = TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("collective-sim-cli-{label}-{pid}-{id}"));
        fs::create_dir_all(&path).expect("create test temp dir");
        Self { path }
    }

    fn write_file(&self, name: &str, content: &str) -> PathBuf {
        let file = self.path.join(name);
        fs::write(&file, content.as_bytes()).expect("write fixture file");
        file
    }

    fn path(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn run_cli(args: &[&str]) -> Output {
    Command::new(BIN_PATH)
        .args(args)
        .output()
        .expect("spawn collective-sim-cli binary")
}

fn format_compare_failure(context: &str, output: &Output) -> String {
    format!(
        "{context} (status: {}):\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn assert_compare_succeeded(context: &str, output: &Output) {
    assert!(
        output.status.success(),
        "{}",
        format_compare_failure(context, output)
    );
}

fn sha256_hex_file(path: &Path) -> String {
    let bytes = fs::read(path).expect("read file for sha256");
    let digest = Sha256::digest(&bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

// Minimal JSON reader for integration test assertions (also verifies that
// every JSON object in the canonical output has strictly sorted keys).
#[derive(Debug, PartialEq)]
enum TestJson {
    Null,
    Bool(bool),
    Uint(u128),
    Float(f64),
    Str(String),
    Arr(Vec<TestJson>),
    Obj(BTreeMap<String, TestJson>),
}

impl TestJson {
    fn parse_and_assert_canonical_key_order(src: &str) -> Self {
        let bytes = src.as_bytes();
        let mut pos = 0usize;
        let val = parse_val(src, bytes, &mut pos);
        skip_ws(bytes, &mut pos);
        assert_eq!(pos, bytes.len(), "trailing bytes in JSON");
        val
    }

    fn obj(&self) -> &BTreeMap<String, TestJson> {
        match self {
            Self::Obj(m) => m,
            other => panic!("expected object, got {other:?}"),
        }
    }

    fn arr(&self) -> &[TestJson] {
        match self {
            Self::Arr(a) => a,
            other => panic!("expected array, got {other:?}"),
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Self::Str(s) => s.as_str(),
            other => panic!("expected string, got {other:?}"),
        }
    }

    fn as_bool(&self) -> bool {
        match *self {
            Self::Bool(b) => b,
            ref other => panic!("expected bool, got {other:?}"),
        }
    }

    fn as_u64(&self) -> u64 {
        match *self {
            Self::Uint(n) => u64::try_from(n).expect("u128 fits u64"),
            ref other => panic!("expected u64, got {other:?}"),
        }
    }

    fn as_u128(&self) -> u128 {
        match *self {
            Self::Uint(n) => n,
            ref other => panic!("expected u128, got {other:?}"),
        }
    }

    fn as_f64(&self) -> f64 {
        match *self {
            Self::Float(f) => f,
            Self::Uint(u) => u as f64,
            ref other => panic!("expected number, got {other:?}"),
        }
    }

    fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}

fn skip_ws(bytes: &[u8], pos: &mut usize) {
    while *pos < bytes.len() && matches!(bytes[*pos], b' ' | b'\t' | b'\r' | b'\n') {
        *pos += 1;
    }
}

fn parse_str(src: &str, bytes: &[u8], pos: &mut usize) -> String {
    assert_eq!(bytes[*pos], b'"');
    *pos += 1;
    let mut out = String::new();
    while *pos < bytes.len() {
        let b = bytes[*pos];
        if b == b'"' {
            *pos += 1;
            return out;
        }
        if b == b'\\' {
            *pos += 1;
            let esc = bytes[*pos];
            *pos += 1;
            match esc {
                b'"' => out.push('"'),
                b'\\' => out.push('\\'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                other => panic!("unexpected escape 0x{other:02x}"),
            }
        } else {
            let ch = src[*pos..].chars().next().unwrap();
            out.push(ch);
            *pos += ch.len_utf8();
        }
    }
    panic!("unterminated string");
}

fn parse_val(src: &str, bytes: &[u8], pos: &mut usize) -> TestJson {
    skip_ws(bytes, pos);
    match bytes[*pos] {
        b'n' => {
            assert!(src[*pos..].starts_with("null"));
            *pos += 4;
            TestJson::Null
        }
        b't' => {
            assert!(src[*pos..].starts_with("true"));
            *pos += 4;
            TestJson::Bool(true)
        }
        b'f' => {
            assert!(src[*pos..].starts_with("false"));
            *pos += 5;
            TestJson::Bool(false)
        }
        b'"' => TestJson::Str(parse_str(src, bytes, pos)),
        b'[' => {
            *pos += 1;
            skip_ws(bytes, pos);
            let mut items = Vec::new();
            if bytes[*pos] == b']' {
                *pos += 1;
                return TestJson::Arr(items);
            }
            loop {
                items.push(parse_val(src, bytes, pos));
                skip_ws(bytes, pos);
                match bytes[*pos] {
                    b',' => *pos += 1,
                    b']' => {
                        *pos += 1;
                        return TestJson::Arr(items);
                    }
                    other => panic!("expected ',' or ']' in array, got 0x{other:02x}"),
                }
            }
        }
        b'{' => {
            *pos += 1;
            skip_ws(bytes, pos);
            let mut map = BTreeMap::new();
            if bytes[*pos] == b'}' {
                *pos += 1;
                return TestJson::Obj(map);
            }
            let mut prev_key: Option<String> = None;
            loop {
                skip_ws(bytes, pos);
                let key = parse_str(src, bytes, pos);
                if let Some(prev) = &prev_key {
                    assert!(
                        prev < &key,
                        "canonical JSON object keys are not strictly sorted: '{prev}' followed by '{key}'"
                    );
                }
                prev_key = Some(key.clone());
                skip_ws(bytes, pos);
                assert_eq!(bytes[*pos], b':');
                *pos += 1;
                let val = parse_val(src, bytes, pos);
                map.insert(key, val);
                skip_ws(bytes, pos);
                match bytes[*pos] {
                    b',' => *pos += 1,
                    b'}' => {
                        *pos += 1;
                        return TestJson::Obj(map);
                    }
                    other => panic!("expected ',' or '}}' in object, got 0x{other:02x}"),
                }
            }
        }
        _ => {
            let start = *pos;
            while *pos < bytes.len()
                && !matches!(
                    bytes[*pos],
                    b',' | b']' | b'}' | b' ' | b'\t' | b'\r' | b'\n'
                )
            {
                *pos += 1;
            }
            let tok = &src[start..*pos];
            if !tok.starts_with('-')
                && !tok.contains('.')
                && !tok.contains('e')
                && !tok.contains('E')
            {
                TestJson::Uint(tok.parse::<u128>().expect("valid u128"))
            } else {
                TestJson::Float(tok.parse::<f64>().expect("valid f64"))
            }
        }
    }
}

fn direct_profile_json() -> &'static str {
    r#"{
  "schema_version": 1,
  "name": "direct",
  "transport_mode": "direct",
  "default_cohort": "broadband",
  "cohorts": {
    "broadband": { "preset": "home_broadband" },
    "fiber": { "preset": "institutional_fiber" },
    "mobile": { "preset": "mobile_cellular" },
    "nat_broadband": { "preset": "home_broadband", "reachability": "nat_restricted" },
    "blackhole": {
      "preset": "home_broadband",
      "drop_rate_bps": 10000
    }
  }
}"#
}

fn tor_profile_json() -> &'static str {
    r#"{
  "schema_version": 1,
  "name": "tor",
  "transport_mode": "tor",
  "default_cohort": "broadband",
  "tor_circuit": {
    "preset": "standard",
    "circuit_setup_delay_ms": 400,
    "circuit_setup_jitter_ms": 50,
    "base_rtt_ms": 250,
    "max_jitter_ms": 30
  },
  "cohorts": {
    "broadband": { "preset": "home_broadband" },
    "fiber": { "preset": "institutional_fiber" },
    "mobile": { "preset": "mobile_cellular" }
  }
}"#
}

const TOWN_HISTORY_PAGE_7: &str = "Page 7: Oak Branch Library was founded in 1890 along the riverfront and archived the regional civic chronicles.";

struct ExpectedOakPineWire {
    root_fetch_bytes: u64,
    root_only_wire_bytes: u64,
    empty_cache_wire_bytes: u64,
    useful_plaintext_bytes: u64,
}

/// Independently compute exact canonical wire-byte totals for the 3-read
/// Oak/Pine fixture (`page 7`, `page 3`, `page 7`) from the Stage 1 library
/// fixture and `GetObject` request encoders.
fn expected_oak_pine_wire_bytes() -> ExpectedOakPineWire {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;

    let mut pages = BTreeMap::new();
    let mut page7_obj_bytes = 0u64;
    let mut page7_req_bytes = 0u64;
    let mut page3_obj_bytes = 0u64;
    let mut page3_req_bytes = 0u64;

    for page_num in 1..=10u64 {
        let content = if page_num == 7 {
            TOWN_HISTORY_PAGE_7.as_bytes().to_vec()
        } else {
            // Distinct 4096-byte pages guarantee 10 distinct CIDs in Book.links;
            // with CompressionCodec::NONE and WriteEncryption::None, encoded
            // object length depends only on content length and link count.
            let mut buf = vec![b'a'; 4096];
            buf[0] = page_num as u8;
            buf
        };
        let encoded = encode_page_object(
            &Page::new(content),
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy,
        )
        .expect("encode page object");
        let req_len =
            encode_get_object_request(&GetObjectRequest::new(encoded.cid().clone())).len() as u64;
        let obj_len = encoded.raw_bytes().len() as u64;
        if page_num == 7 {
            page7_req_bytes = req_len;
            page7_obj_bytes = obj_len;
        } else if page_num == 3 {
            page3_req_bytes = req_len;
            page3_obj_bytes = obj_len;
        }
        pages.insert(page_num, encoded.public_ref());
    }

    let book = Book::new("Town History", pages);
    let encoded_book = encode_book_object(
        &book,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        policy,
    )
    .expect("encode book object");
    let book_req_bytes =
        encode_get_object_request(&GetObjectRequest::new(encoded_book.cid().clone())).len() as u64;
    let book_obj_bytes = encoded_book.raw_bytes().len() as u64;

    let mut catalog = BTreeMap::new();
    catalog.insert("Town History".to_owned(), encoded_book.public_ref());
    let collection = Collection::new(catalog);
    let encoded_root = encode_collection_object(
        &collection,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        policy,
    )
    .expect("encode collection root object");
    let root_req_bytes =
        encode_get_object_request(&GetObjectRequest::new(encoded_root.cid().clone())).len() as u64;
    let root_obj_bytes = encoded_root.raw_bytes().len() as u64;

    let root_fetch_bytes = root_req_bytes + root_obj_bytes;
    let book_fetch_bytes = book_req_bytes + book_obj_bytes;
    let page7_fetch_bytes = page7_req_bytes + page7_obj_bytes;
    let page3_fetch_bytes = page3_req_bytes + page3_obj_bytes;

    // 3 reads: (B + P7), (B + P3), (B + P7) => 6 remote object fetches under `root_only`.
    let root_only_wire_bytes = 3 * book_fetch_bytes + 2 * page7_fetch_bytes + page3_fetch_bytes;
    // Explicit `empty` adds 1 remote root fetch (R) per read => 9 remote object fetches total.
    let empty_cache_wire_bytes = root_only_wire_bytes + 3 * root_fetch_bytes;
    let useful_plaintext_bytes = 2 * (TOWN_HISTORY_PAGE_7.len() as u64) + 4096;

    ExpectedOakPineWire {
        root_fetch_bytes,
        root_only_wire_bytes,
        empty_cache_wire_bytes,
        useful_plaintext_bytes,
    }
}

fn oak_pine_scenario_json(hostile_block: &str) -> String {
    format!(
        r#"{{
  "schema_version": 1,
  "name": "library-oak-pine-town-history",
  "suite": "pr_smoke",
  "description": "Oak publishes Town History; Pine reads page 7 across direct and Tor links.",
  "windows": {{
    "warmup_ms": 500,
    "measurement_ms": 15000,
    "read_timeout_ms": 4000
  }},
  "hosts": {{
    "count": 3,
    "storage_budget_bytes": 10485760,
    "names": ["oak", "pine", "cedar"],
    "cohorts": [
      {{ "cohort": "fiber", "count": 1 }},
      {{ "cohort": "broadband", "count": 2 }}
    ],
    "cache_policy": "disabled",
    "peer_order": "configured",
    "hostile_peer_placement": "first",
    "request_timeout_ms": 2000,
    "max_retries_per_peer": 1
  }},
  "collection": {{
    "books": [
      {{
        "title": "Town History",
        "page_count": 10,
        "page_bytes": 4096,
        "pages": {{
          "7": "{TOWN_HISTORY_PAGE_7}"
        }}
      }}
    ],
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  }},
  {hostile_block}
  "workload": {{
    "requests": [
      {{ "at_ms": 500, "reader_host": 1, "book": "Town History", "page": 7 }},
      {{ "at_ms": 2000, "reader_host": 1, "book": "Town History", "page": 3 }},
      {{ "at_ms": 4000, "reader_host": 2, "book": "Town History", "page": 7 }}
    ]
  }}
}}"#
    )
}

#[test]
fn multi_branch_library_oak_pine_direct_and_tor_profiles() {
    let dir = TempTestDir::new("oak-pine-direct-tor");
    let scenario_path = dir.write_file("scenario.json", &oak_pine_scenario_json(""));
    let direct_path = dir.write_file("direct.json", direct_profile_json());
    let tor_path = dir.write_file("tor.json", tor_profile_json());
    let direct_out = dir.path("direct-out.json");
    let tor_out = dir.path("tor-out.json");

    let out_direct = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "1000",
        "--output",
        direct_out.to_str().unwrap(),
    ]);
    assert!(
        out_direct.status.success(),
        "direct run failed:\nstderr={}",
        String::from_utf8_lossy(&out_direct.stderr)
    );

    let out_tor = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        tor_path.to_str().unwrap(),
        "--seeds",
        "1000",
        "--output",
        tor_out.to_str().unwrap(),
    ]);
    assert!(
        out_tor.status.success(),
        "tor run failed:\nstderr={}",
        String::from_utf8_lossy(&out_tor.stderr)
    );

    let direct_json = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&direct_out).expect("read direct json"),
    );
    let tor_json = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&tor_out).expect("read tor json"),
    );

    let direct_entry =
        direct_json.obj()["scenarios"].obj()["library-oak-pine-town-history"].obj()["direct"].obj();
    let tor_entry =
        tor_json.obj()["scenarios"].obj()["library-oak-pine-town-history"].obj()["tor"].obj();

    let direct_metrics = direct_entry["dimensions"].obj()["opening_speed"].obj()["metrics"].obj();
    let tor_metrics = tor_entry["dimensions"].obj()["opening_speed"].obj()["metrics"].obj();

    // All 3 reads succeed over both direct and Tor.
    assert_eq!(
        direct_metrics["read_success_rate"].obj()["median"].as_f64(),
        1.0
    );
    assert_eq!(
        tor_metrics["read_success_rate"].obj()["median"].as_f64(),
        1.0
    );
    assert_eq!(
        direct_metrics["read_success_rate"].obj()["per_seed_counts"].arr()[0]
            .arr()
            .iter()
            .map(TestJson::as_u64)
            .collect::<Vec<_>>(),
        vec![3, 3]
    );

    // Exact integer TTFP > 0, uncensored, and Tor 6-hop latency strictly exceeds direct.
    let direct_p50_ns = direct_metrics["ttfp_p50_ms"].obj()["median_ns"].as_u64();
    let tor_p50_ns = tor_metrics["ttfp_p50_ms"].obj()["median_ns"].as_u64();
    assert!(direct_p50_ns > 0);
    assert!(
        tor_p50_ns > direct_p50_ns + 400_000_000,
        "expected Tor TTFP ({tor_p50_ns}ns) to exceed direct TTFP ({direct_p50_ns}ns) by >400ms"
    );
    assert!(!direct_metrics["ttfp_p95_ms"].obj()["censored"].as_bool());
    assert!(!tor_metrics["ttfp_p95_ms"].obj()["censored"].as_bool());

    // Bandwidth amplification >= 1.0 on both profiles.
    assert!(direct_metrics["read_bandwidth_amplification"].obj()["median"].as_f64() >= 1.0);
    assert!(tor_metrics["read_bandwidth_amplification"].obj()["median"].as_f64() >= 1.0);

    // Zero-tolerance safety invariants pass on both profiles.
    for entry in [direct_entry, tor_entry] {
        let safety = entry["safety_invariants"].obj();
        assert!(safety["all_passed"].as_bool());
        assert_eq!(safety["corrupt_accepted_count"].obj()["total"].as_u64(), 0);
        assert_eq!(
            safety["storage_budget_violations"].obj()["total"].as_u64(),
            0
        );
        assert_eq!(safety["pinned_eviction_count"].obj()["total"].as_u64(), 0);
    }

    // ADR 0008 cold reader default (`root_only`) holds trusted root R locally
    // and avoids fetching R remotely on every read; explicit `empty` adds one
    // extra remote root fetch (request + R object) on each of the 3 reads.
    let empty_cache_scenario = oak_pine_scenario_json("").replace(
        r#""cache_policy": "disabled","#,
        r#""cache_policy": "disabled", "reader_initial_cache": "empty","#,
    );
    let empty_path = dir.write_file("scenario-empty.json", &empty_cache_scenario);
    let empty_out = dir.path("empty-out.json");
    let out_empty = run_cli(&[
        "run",
        "--scenario",
        empty_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "1000",
        "--output",
        empty_out.to_str().unwrap(),
    ]);
    assert!(out_empty.status.success());
    let empty_json = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&empty_out).expect("read empty-cache json"),
    );
    let empty_metrics = empty_json.obj()["scenarios"].obj()["library-oak-pine-town-history"].obj()
        ["direct"]
        .obj()["dimensions"]
        .obj()["opening_speed"]
        .obj()["metrics"]
        .obj();

    let expected_wire = expected_oak_pine_wire_bytes();
    let root_only_pair =
        direct_metrics["read_bandwidth_amplification"].obj()["per_seed_bytes"].arr()[0].arr();
    let root_only_wire = root_only_pair[0].as_u64();
    let root_only_useful = root_only_pair[1].as_u64();
    let tor_pair =
        tor_metrics["read_bandwidth_amplification"].obj()["per_seed_bytes"].arr()[0].arr();
    let tor_wire = tor_pair[0].as_u64();
    let tor_useful = tor_pair[1].as_u64();
    let empty_pair =
        empty_metrics["read_bandwidth_amplification"].obj()["per_seed_bytes"].arr()[0].arr();
    let empty_wire = empty_pair[0].as_u64();
    let empty_useful = empty_pair[1].as_u64();

    assert_eq!(
        root_only_wire, expected_wire.root_only_wire_bytes,
        "default ADR 0008 root_only must transfer exact wire bytes for 6 remote object fetches (3x Book + 2x Page 7 + 1x Page 3)"
    );
    assert_eq!(
        tor_wire, expected_wire.root_only_wire_bytes,
        "Tor root_only must transfer identical exact wire bytes for 6 remote object fetches"
    );
    assert_eq!(
        empty_wire, expected_wire.empty_cache_wire_bytes,
        "explicit empty cache must transfer exact wire bytes for 9 remote object fetches (3x Root + 3x Book + 2x Page 7 + 1x Page 3)"
    );
    assert_eq!(
        empty_wire - root_only_wire,
        3 * expected_wire.root_fetch_bytes,
        "explicit empty cache must add exactly one remote root fetch (GetObject(R) request + R object) per read"
    );
    assert_eq!(root_only_useful, expected_wire.useful_plaintext_bytes);
    assert_eq!(tor_useful, expected_wire.useful_plaintext_bytes);
    assert_eq!(empty_useful, expected_wire.useful_plaintext_bytes);

    let empty_p50_ns = empty_metrics["ttfp_p50_ms"].obj()["median_ns"].as_u64();
    assert!(
        empty_p50_ns > direct_p50_ns,
        "explicit empty cache TTFP ({empty_p50_ns}ns) must exceed default root_only TTFP ({direct_p50_ns}ns) due to extra root RTT"
    );
}

#[test]
fn hostile_corrupt_peer_triggers_integrity_mismatch_and_zero_corrupt_accepted() {
    let dir = TempTestDir::new("hostile-corrupt-bytes");
    let clean_path = dir.write_file("clean.json", &oak_pine_scenario_json(""));
    let attack_path = dir.write_file(
        "attack.json",
        &oak_pine_scenario_json(
            r#""hostile_peers": {
    "count": 1,
    "behavior": "corrupt_bytes",
    "cohort": "broadband",
    "byte_offset": 0,
    "xor_mask": 255,
    "seed_objects": true
  },"#,
        ),
    );
    let direct_path = dir.write_file("direct.json", direct_profile_json());
    let tor_path = dir.write_file("tor.json", tor_profile_json());

    for (profile_name, profile_path) in [("direct", &direct_path), ("tor", &tor_path)] {
        let clean_out = dir.path(&format!("clean-{profile_name}.json"));
        let attack_out = dir.path(&format!("attack-{profile_name}.json"));

        let res_clean = run_cli(&[
            "run",
            "--scenario",
            clean_path.to_str().unwrap(),
            "--profile",
            profile_path.to_str().unwrap(),
            "--seeds",
            "1000",
            "--output",
            clean_out.to_str().unwrap(),
        ]);
        assert!(res_clean.status.success());

        let res_attack = run_cli(&[
            "run",
            "--scenario",
            attack_path.to_str().unwrap(),
            "--profile",
            profile_path.to_str().unwrap(),
            "--seeds",
            "1000",
            "--output",
            attack_out.to_str().unwrap(),
        ]);
        assert!(
            res_attack.status.success(),
            "attack run ({profile_name}) failed:\nstderr={}",
            String::from_utf8_lossy(&res_attack.stderr)
        );

        let clean_json = TestJson::parse_and_assert_canonical_key_order(
            &fs::read_to_string(&clean_out).unwrap(),
        );
        let attack_json = TestJson::parse_and_assert_canonical_key_order(
            &fs::read_to_string(&attack_out).unwrap(),
        );

        let clean_entry = clean_json.obj()["scenarios"].obj()["library-oak-pine-town-history"]
            .obj()[profile_name]
            .obj();
        let attack_entry = attack_json.obj()["scenarios"].obj()["library-oak-pine-town-history"]
            .obj()[profile_name]
            .obj();

        let attack_os = attack_entry["dimensions"].obj()["opening_speed"].obj();
        let attack_metrics = attack_os["metrics"].obj();
        let attack_diag = attack_os["diagnostics"].obj();

        // Hostile peer was queried first on every read -> 3 IntegrityMismatch rejections.
        let corrupt_rejections = attack_diag["corrupt_rejections_per_seed"].arr()[0].as_u64();
        assert_eq!(
            corrupt_rejections, 3,
            "expected 3 IntegrityMismatch rejections under {profile_name}, got {corrupt_rejections}"
        );

        // Failover to Oak succeeded on all 3 reads with zero corrupt bytes accepted.
        assert_eq!(
            attack_metrics["read_success_rate"].obj()["median"].as_f64(),
            1.0
        );
        let safety = attack_entry["safety_invariants"].obj();
        assert!(safety["all_passed"].as_bool());
        assert_eq!(safety["corrupt_accepted_count"].obj()["total"].as_u64(), 0);

        // Wasted wire bytes from tampered responses increase bandwidth amplification.
        let clean_amp = clean_entry["dimensions"].obj()["opening_speed"].obj()["metrics"].obj()
            ["read_bandwidth_amplification"]
            .obj()["median"]
            .as_f64();
        let attack_amp = attack_metrics["read_bandwidth_amplification"].obj()["median"].as_f64();
        assert!(
            attack_amp > clean_amp,
            "expected attack bandwidth amplification ({attack_amp}) > clean ({clean_amp}) on {profile_name}"
        );
    }
}

#[test]
fn hostile_only_reachable_peer_yields_unmeasurable_and_zero_corrupt_accepted() {
    let dir = TempTestDir::new("hostile-only-unmeasurable");
    // Oak is NAT-restricted (unreachable inbound on direct); only hostile peer
    // responds with tampered bytes -> all reads reject IntegrityMismatch & fail.
    let scenario = r#"{
  "schema_version": 1,
  "name": "hostile-only-failure",
  "windows": {
    "warmup_ms": 0,
    "measurement_ms": 5000,
    "read_timeout_ms": 1000
  },
  "hosts": {
    "count": 2,
    "storage_budget_bytes": 1048576,
    "cohorts": [
      { "cohort": "nat_broadband", "count": 1, "names": ["oak"] },
      { "cohort": "broadband", "count": 1, "names": ["pine"] }
    ],
    "peer_order": "configured",
    "hostile_peer_placement": "first"
  },
  "collection": {
    "books": [
      { "title": "Town History", "page_count": 2, "page_bytes": 1024 }
    ],
    "publisher_hosts": [0]
  },
  "hostile_peers": {
    "count": 1,
    "behavior": "return_tampered",
    "tampered_text": "forged-corrupt-object-payload"
  },
  "workload": {
    "requests": [
      { "at_ms": 100, "reader_host": 1, "book": "Town History", "page": 1 },
      { "at_ms": 1500, "reader_host": 1, "book": "Town History", "page": 2 }
    ]
  }
}"#;
    let scenario_path = dir.write_file("scenario.json", scenario);
    let direct_path = dir.write_file("direct.json", direct_profile_json());
    let out_path = dir.path("out.json");

    let output = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "42",
        "--output",
        out_path.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "run should succeed (all safety invariants hold even with 0 completed reads):\nstderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("UNMEASURABLE"));

    let json =
        TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(&out_path).unwrap());
    let entry = json.obj()["scenarios"].obj()["hostile-only-failure"].obj()["direct"].obj();
    let os = entry["dimensions"].obj()["opening_speed"].obj();
    let metrics = os["metrics"].obj();

    assert_eq!(metrics["read_success_rate"].obj()["median"].as_f64(), 0.0);
    assert!(metrics["ttfp_p50_ms"].obj()["median"].is_null());
    assert!(metrics["ttfp_p50_ms"].obj()["censored"].as_bool());
    assert!(metrics["ttfp_p50_ms"].obj()["unmeasurable"].as_bool());
    assert!(metrics["ttfp_p95_ms"].obj()["median"].is_null());
    assert!(metrics["ttfp_p95_ms"].obj()["censored"].as_bool());
    assert!(metrics["ttfp_p95_ms"].obj()["unmeasurable"].as_bool());
    assert!(metrics["read_bandwidth_amplification"].obj()["median"].is_null());
    assert!(metrics["read_bandwidth_amplification"].obj()["unmeasurable"].as_bool());
    assert!(os["diagnostics"].obj()["corrupt_rejections_per_seed"].arr()[0].as_u64() >= 2);
    assert_eq!(
        entry["safety_invariants"].obj()["corrupt_accepted_count"].obj()["total"].as_u64(),
        0
    );
}

#[test]
fn separate_process_identical_seed_determinism_check() {
    let dir = TempTestDir::new("separate-process-determinism");
    let scenario = r#"{
  "schema_version": 1,
  "name": "library-determinism-reference",
  "suite": "pr_smoke",
  "tie_breaking": "chaos",
  "windows": {
    "warmup_ms": 500,
    "measurement_ms": 12000,
    "read_timeout_ms": 3000
  },
  "hosts": {
    "count": 5,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 1, "names": ["oak"] },
      { "cohort": "broadband", "count": 3, "names": ["pine", "cedar", "maple"] },
      { "cohort": "mobile", "count": 1, "names": ["birch"] }
    ],
    "cache_policy": "opportunistic",
    "peer_order": "seeded_shuffle",
    "request_timeout_ms": 1500
  },
  "collection": {
    "books": [
      { "title": "Town History", "page_count": 8, "page_bytes": 2048 },
      { "title": "County Atlas", "page_count": 4, "page_bytes": 3072 }
    ],
    "publish_mode": "public",
    "publisher_hosts": [0]
  },
  "hostile_peers": [
    { "count": 1, "behavior": "corrupt_bytes", "cohort": "broadband" },
    { "count": 1, "behavior": "silent_drop", "cohort": "broadband" }
  ],
  "workload": {
    "periodic": {
      "interval_ms": 1200,
      "start_ms": 200,
      "end_ms": 12000,
      "target_selection": "seeded_random"
    },
    "random": {
      "count": 6,
      "start_ms": 500,
      "end_ms": 9500
    }
  }
}"#;
    let scenario_path = dir.write_file("scenario.json", scenario);
    let tor_path = dir.write_file("tor.json", tor_profile_json());

    let run1_out = dir.path("seed-1000-proc1.json");
    let run2_out = dir.path("seed-1000-proc2.json");
    let run3_out = dir.path("seed-1001-proc3.json");

    // Process 1: seed 1000
    let proc1 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        tor_path.to_str().unwrap(),
        "--seeds",
        "1000",
        "--output",
        run1_out.to_str().unwrap(),
    ]);
    assert!(
        proc1.status.success(),
        "process 1 failed:\nstderr={}",
        String::from_utf8_lossy(&proc1.stderr)
    );

    // Process 2: separate OS process on identical seed 1000
    let proc2 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        tor_path.to_str().unwrap(),
        "--seeds",
        "1000",
        "--output",
        run2_out.to_str().unwrap(),
    ]);
    assert!(
        proc2.status.success(),
        "process 2 failed:\nstderr={}",
        String::from_utf8_lossy(&proc2.stderr)
    );

    // Process 3: separate OS process on seed + 1 (1001)
    let proc3 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        tor_path.to_str().unwrap(),
        "--seeds",
        "1001",
        "--output",
        run3_out.to_str().unwrap(),
    ]);
    assert!(
        proc3.status.success(),
        "process 3 failed:\nstderr={}",
        String::from_utf8_lossy(&proc3.stderr)
    );

    // Bit-identical stdout and canonical JSON files across separate OS processes!
    assert_eq!(
        proc1.stdout, proc2.stdout,
        "separate OS processes produced different stdout for identical seed"
    );
    let json1_raw = fs::read_to_string(&run1_out).unwrap();
    let json2_raw = fs::read_to_string(&run2_out).unwrap();
    let json3_raw = fs::read_to_string(&run3_out).unwrap();
    assert_eq!(
        json1_raw, json2_raw,
        "separate OS processes produced different canonical JSON for identical seed"
    );

    let parsed1 = TestJson::parse_and_assert_canonical_key_order(&json1_raw);
    let parsed3 = TestJson::parse_and_assert_canonical_key_order(&json3_raw);

    let fp_1000 = parsed1.obj()["scenarios"].obj()["library-determinism-reference"].obj()["tor"]
        .obj()["trace_fingerprints"]
        .obj()["1000"]
        .as_str();
    let fp_1001 = parsed3.obj()["scenarios"].obj()["library-determinism-reference"].obj()["tor"]
        .obj()["trace_fingerprints"]
        .obj()["1001"]
        .as_str();

    assert_eq!(fp_1000.len(), 64);
    assert_eq!(fp_1001.len(), 64);
    assert_ne!(
        fp_1000, fp_1001,
        "expected distinct trace fingerprints for seed 1000 vs seed 1001"
    );
}

#[test]
fn end_of_run_truncation_warmup_exclusion_and_p95_censoring() {
    let dir = TempTestDir::new("truncation-and-censoring");
    // Reader 1 (broadband) completes 3 eligible reads; Reader 2 (blackhole)
    // fails 1 eligible read -> 3/4 = 75% success => p50 NOT censored (>=50%),
    // p95 IS censored (<95%). Warmup read (at 200ms < 1000ms) and tail read
    // (at 5001ms, within T_read_max=1000ms of t_end=6000ms) are excluded.
    let scenario = r#"{
  "schema_version": 1,
  "name": "truncation-censoring-check",
  "windows": {
    "warmup_ms": 1000,
    "measurement_ms": 5000,
    "read_timeout_ms": 1000
  },
  "hosts": {
    "count": 3,
    "storage_budget_bytes": 1048576,
    "cohorts": [
      { "cohort": "fiber", "count": 1, "names": ["oak"] },
      { "cohort": "broadband", "count": 1, "names": ["pine"] },
      { "cohort": "blackhole", "count": 1, "names": ["lost-mobile"] }
    ],
    "peer_order": "configured",
    "request_timeout_ms": 400,
    "max_retries_per_peer": 0
  },
  "collection": {
    "books": [
      { "title": "Town History", "page_count": 5, "page_bytes": 1024 }
    ],
    "publisher_hosts": [0]
  },
  "workload": {
    "requests": [
      { "at_ms": 200, "reader_host": 1, "book": "Town History", "page": 1 },
      { "at_ms": 1000, "reader_host": 1, "book": "Town History", "page": 1 },
      { "at_ms": 2000, "reader_host": 1, "book": "Town History", "page": 2 },
      { "at_ms": 3000, "reader_host": 2, "book": "Town History", "page": 3 },
      { "at_ms": 5000, "reader_host": 1, "book": "Town History", "page": 4 },
      { "at_ms": 5001, "reader_host": 1, "book": "Town History", "page": 5 }
    ]
  }
}"#;
    let scenario_path = dir.write_file("scenario.json", scenario);
    let direct_path = dir.write_file("direct.json", direct_profile_json());
    let out_path = dir.path("out.json");

    let output = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "77",
        "--output",
        out_path.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "run failed:\nstderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let parsed =
        TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(&out_path).unwrap());
    let os = parsed.obj()["scenarios"].obj()["truncation-censoring-check"].obj()["direct"].obj()
        ["dimensions"]
        .obj()["opening_speed"]
        .obj();
    let metrics = os["metrics"].obj();
    let diag = os["diagnostics"].obj();

    assert_eq!(
        diag["excluded_warmup_attempts_per_seed"].arr()[0].as_u64(),
        1
    );
    assert_eq!(diag["excluded_tail_attempts_per_seed"].arr()[0].as_u64(), 1);
    assert_eq!(
        metrics["read_success_rate"].obj()["per_seed_counts"].arr()[0]
            .arr()
            .iter()
            .map(TestJson::as_u64)
            .collect::<Vec<_>>(),
        vec![3, 4]
    );
    assert_eq!(metrics["read_success_rate"].obj()["median"].as_f64(), 0.75);
    assert!(!metrics["ttfp_p50_ms"].obj()["censored"].as_bool());
    assert!(metrics["ttfp_p95_ms"].obj()["censored"].as_bool());

    // Exact wire-byte attribution: removing the excluded warmup (200ms) and
    // overlapping tail (5001ms) reads must leave eligible read wire bytes
    // identical.
    let no_excluded = scenario
        .replace(
            r#"{ "at_ms": 200, "reader_host": 1, "book": "Town History", "page": 1 },"#,
            "",
        )
        .replace(
            r#",
      { "at_ms": 5001, "reader_host": 1, "book": "Town History", "page": 5 }"#,
            "",
        );
    let clean_path = dir.write_file("scenario-no-excluded.json", &no_excluded);
    let clean_out = dir.path("out-no-excluded.json");
    let clean_run = run_cli(&[
        "run",
        "--scenario",
        clean_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "77",
        "--output",
        clean_out.to_str().unwrap(),
    ]);
    assert!(clean_run.status.success());
    let clean_parsed =
        TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(&clean_out).unwrap());
    let clean_bytes = clean_parsed.obj()["scenarios"].obj()["truncation-censoring-check"].obj()
        ["direct"]
        .obj()["dimensions"]
        .obj()["opening_speed"]
        .obj()["metrics"]
        .obj()["read_bandwidth_amplification"]
        .obj()["per_seed_bytes"]
        .arr()[0]
        .arr()
        .iter()
        .map(TestJson::as_u64)
        .collect::<Vec<_>>();
    let with_excluded_bytes = metrics["read_bandwidth_amplification"].obj()["per_seed_bytes"].arr()
        [0]
    .arr()
    .iter()
    .map(TestJson::as_u64)
    .collect::<Vec<_>>();
    assert_eq!(with_excluded_bytes, clean_bytes);
}

#[test]
fn multi_seed_keyed_envelope_and_tight_budget_safety_invariants() {
    let dir = TempTestDir::new("multi-seed-keyed-tight-budget");
    let scenario = r#"{
  "schema_version": 1,
  "name": "private-archive-smoke",
  "suite": "pr_smoke",
  "windows": {
    "warmup_ms": 0,
    "measurement_ms": 8000,
    "read_timeout_ms": 2000
  },
  "hosts": {
    "count": 3,
    "storage_budget_bytes": 1048576,
    "cohorts": [
      { "cohort": "fiber", "count": 1, "names": ["oak"], "storage_budget_bytes": 1048576 },
      {
        "cohort": "broadband",
        "count": 2,
        "names": ["pine", "cedar"],
        "storage_budget_bytes": 1024,
        "cache_policy": "opportunistic_durable"
      }
    ],
    "peer_order": "seeded_shuffle"
  },
  "collection": {
    "books": [
      { "title": "Private Chronicles", "page_count": 4, "page_bytes": 4096 }
    ],
    "publish_mode": "keyed_envelope",
    "page_compression": "draft_v1",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "workload": {
    "periodic": {
      "interval_ms": 1500,
      "start_ms": 0,
      "end_ms": 6000,
      "max_reads": 4
    }
  }
}"#;
    let scenario_path = dir.write_file("scenario.json", scenario);
    let direct_path = dir.write_file("direct.json", direct_profile_json());
    let out_path = dir.path("smoke-5-seeds.json");

    let output = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "1000..=1004",
        "--seed-set-id",
        "pr-smoke-v1",
        "--output",
        out_path.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "multi-seed keyed_envelope run failed:\nstderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let parsed =
        TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(&out_path).unwrap());
    assert_eq!(parsed.obj()["schema_version"].as_u64(), 1);

    let prov = parsed.obj()["provenance"].obj();
    assert_eq!(prov["suite"].as_str(), "pr_smoke");
    assert_eq!(prov["seed_set_id"].as_str(), "pr-smoke-v1");
    assert_eq!(
        prov["scenario_manifest_sha256"].as_str(),
        sha256_hex_file(&scenario_path)
    );
    assert_eq!(
        prov["link_profile_sha256"].as_str(),
        sha256_hex_file(&direct_path)
    );
    assert_eq!(
        prov["seeds"]
            .arr()
            .iter()
            .map(TestJson::as_u64)
            .collect::<Vec<_>>(),
        vec![1000, 1001, 1002, 1003, 1004]
    );

    let entry = parsed.obj()["scenarios"].obj()["private-archive-smoke"].obj()["direct"].obj();
    assert_eq!(entry["trace_fingerprints"].obj().len(), 5);

    let dims = entry["dimensions"].obj();
    assert_eq!(dims["opening_speed"].obj()["status"].as_str(), "active");
    for inactive in [
        "durability",
        "hosting_cost",
        "edit_cost",
        "fairness",
        "attack_survival",
        "privacy",
        "ease_of_use",
    ] {
        assert_eq!(dims[inactive].obj()["status"].as_str(), "not_yet_active");
    }

    let p95 = dims["opening_speed"].obj()["metrics"].obj()["ttfp_p95_ms"].obj();
    let mut per_seed: Vec<u64> = p95["per_seed_ns"]
        .arr()
        .iter()
        .map(TestJson::as_u64)
        .collect();
    assert_eq!(per_seed.len(), 5);
    per_seed.sort_unstable();
    // Exact nearest-rank across 5 seeds: p25=idx 1, p50=idx 2, p75=idx 3, worst=idx 4.
    assert_eq!(p95["p25_ns"].as_u64(), per_seed[1]);
    assert_eq!(p95["median_ns"].as_u64(), per_seed[2]);
    assert_eq!(p95["p75_ns"].as_u64(), per_seed[3]);
    assert_eq!(p95["worst_ns"].as_u64(), per_seed[4]);

    let safety = entry["safety_invariants"].obj();
    assert!(safety["all_passed"].as_bool());
    assert_eq!(safety["corrupt_accepted_count"].obj()["total"].as_u64(), 0);
    assert_eq!(
        safety["storage_budget_violations"].obj()["total"].as_u64(),
        0
    );
    assert_eq!(safety["pinned_eviction_count"].obj()["total"].as_u64(), 0);
}

#[test]
fn cli_rejects_invalid_arguments_and_unknown_cohorts() {
    let dir = TempTestDir::new("cli-error-handling");
    let bad_args = run_cli(&["run", "--scenario", "missing.json"]);
    assert!(!bad_args.status.success());

    let scenario = oak_pine_scenario_json("");
    let scenario_path = dir.write_file("scenario.json", &scenario);
    let minimal_profile = r#"{
  "schema_version": 1,
  "name": "direct",
  "transport_mode": "direct",
  "default_link": { "preset": "ideal" }
}"#;
    let profile_path = dir.write_file("minimal.json", minimal_profile);

    // Scenario references "fiber" and "broadband", which are absent from minimal.json.
    let mismatch = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        profile_path.to_str().unwrap(),
        "--seeds",
        "1",
    ]);
    assert!(!mismatch.status.success());
    let stderr = String::from_utf8_lossy(&mismatch.stderr);
    assert!(
        stderr.contains("cohort"),
        "expected cohort mismatch error, got: {stderr}"
    );
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

#[test]
fn committed_stage2_scorecard_artifacts_are_canonical_and_pass_compare() {
    let root = repo_root();
    let direct_profile = root.join("scenarios/profiles/direct.json");
    let tor_profile = root.join("scenarios/profiles/tor.json");
    let dual_profile = root.join("scenarios/profiles/dual.json");
    let stage1_smoke_scenario = root.join("scenarios/smoke/stage1-opening-speed.json");
    let stage2_smoke_scenario = root.join("scenarios/smoke/stage2-edits-and-departures.json");
    let smoke_baseline_path = root.join("scorecard/baselines/smoke.json");
    let full_baseline_path = root.join("scorecard/baselines/full.json");
    let holdout_baseline_path = root.join("scorecard/baselines/holdout.json");
    let thresholds_path = root.join("scorecard/thresholds.json");

    assert!(
        !root.join("scorecard/baselines/smoke-stage1.json").exists(),
        "superseded Stage 1 smoke baseline should be removed once Stage 2 smoke.json is committed"
    );

    // Verify every committed profile, smoke manifest, baseline, and thresholds
    // file has strictly sorted canonical keys.
    for path in [
        &direct_profile,
        &tor_profile,
        &dual_profile,
        &stage1_smoke_scenario,
        &stage2_smoke_scenario,
        &smoke_baseline_path,
        &full_baseline_path,
        &holdout_baseline_path,
        &thresholds_path,
    ] {
        let raw = fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("failed to read '{}': {e}", path.display()));
        let parsed = TestJson::parse_and_assert_canonical_key_order(&raw);
        if path == &direct_profile
            || path == &tor_profile
            || path == &dual_profile
            || path == &stage1_smoke_scenario
            || path == &stage2_smoke_scenario
        {
            assert!(
                !parsed.obj()["sources"].arr().is_empty(),
                "expected documented parameter sources in '{}'",
                path.display()
            );
        }
        if path == &stage1_smoke_scenario || path == &stage2_smoke_scenario {
            assert_eq!(
                parsed.obj()["seeds"]
                    .arr()
                    .iter()
                    .map(TestJson::as_u64)
                    .collect::<Vec<_>>(),
                vec![1000, 1001, 1002, 1003, 1004]
            );
        }
    }

    // Statically verify provenance SHA-256 hashes and multi-suite `compare`
    // parity across all three committed Stage 2 baselines (smoke, full,
    // holdout) without executing Full ADR or Holdout simulations.
    let profile_shas: BTreeMap<&str, String> = [
        ("direct", sha256_hex_file(&direct_profile)),
        ("tor", sha256_hex_file(&tor_profile)),
        ("dual", sha256_hex_file(&dual_profile)),
    ]
    .into_iter()
    .collect();

    for (suite_name, baseline_path, scenarios_dir, expected_profiles) in [
        (
            "pr_smoke",
            &smoke_baseline_path,
            root.join("scenarios/smoke"),
            &["direct", "tor"][..],
        ),
        (
            "full_adr",
            &full_baseline_path,
            root.join("scenarios/full"),
            &["direct", "tor", "dual"][..],
        ),
        (
            "holdout",
            &holdout_baseline_path,
            root.join("scenarios/holdout"),
            &["direct", "tor", "dual"][..],
        ),
    ] {
        let base_parsed = TestJson::parse_and_assert_canonical_key_order(
            &fs::read_to_string(baseline_path).expect("read committed baseline"),
        );
        let prov = base_parsed.obj()["provenance"].obj();
        assert_eq!(prov["suite"].as_str(), suite_name);

        let prov_profiles = prov["link_profiles_sha256"].obj();
        assert_eq!(prov_profiles.len(), expected_profiles.len());
        for &pname in expected_profiles {
            assert_eq!(
                prov_profiles[pname].as_str(),
                profile_shas[pname].as_str(),
                "{suite_name} baseline profile sha256 mismatch for '{pname}'"
            );
        }

        let prov_scenarios = prov["scenario_manifests_sha256"].obj();
        let disk_scenarios = discover_committed_json_files(&scenarios_dir);
        assert_eq!(
            prov_scenarios.len(),
            disk_scenarios.len(),
            "{suite_name} baseline scenario count mismatch"
        );
        for manifest_path in disk_scenarios {
            let loaded = LoadedScenario::from_path(&manifest_path).expect("parse manifest");
            assert_eq!(
                prov_scenarios[&loaded.manifest.name].as_str(),
                loaded.sha256.as_str(),
                "{suite_name} baseline manifest sha256 mismatch for '{}'",
                loaded.manifest.name
            );
        }

        // Verify pure-JSON self-comparison passes against the single multi-suite thresholds.json.
        let self_cmp_dir = TempTestDir::new(&format!("stage2-{suite_name}-self-cmp"));
        let self_cmp_json_path = self_cmp_dir.path("self-cmp.json");
        let self_cmp = run_cli(&[
            "compare",
            "--baseline",
            baseline_path.to_str().unwrap(),
            "--candidate",
            baseline_path.to_str().unwrap(),
            "--thresholds",
            thresholds_path.to_str().unwrap(),
            "--json-out",
            self_cmp_json_path.to_str().unwrap(),
        ]);
        assert_compare_succeeded(
            &format!("self-compare for {suite_name} baseline failed"),
            &self_cmp,
        );
        let self_cmp_json = TestJson::parse_and_assert_canonical_key_order(
            &fs::read_to_string(&self_cmp_json_path).expect("read self-compare json"),
        );
        assert!(self_cmp_json.obj()["passed"].as_bool());
        assert_eq!(self_cmp_json.obj()["active_stage"].as_u64(), 2);
        assert_eq!(self_cmp_json.obj()["suite"].as_str(), suite_name);
        assert_eq!(self_cmp_json.obj()["inactive_dimensions"].arr().len(), 4);
    }

    let dir = TempTestDir::new("stage2-smoke-committed");
    let candidate_1_path = dir.path("candidate-1.json");
    let candidate_2_path = dir.path("candidate-2.json");
    let markdown_path = dir.path("comparison.md");
    let json_cmp_path = dir.path("comparison.json");
    let jobs = std::thread::available_parallelism()
        .map_or(2, |n| n.get().min(8))
        .to_string();

    let smoke_out_1 = run_cli(&[
        "smoke",
        "--scenarios-dir",
        root.join("scenarios/smoke").to_str().unwrap(),
        "--profiles-dir",
        root.join("scenarios/profiles").to_str().unwrap(),
        "--jobs",
        &jobs,
        "--output",
        candidate_1_path.to_str().unwrap(),
    ]);
    assert!(
        smoke_out_1.status.success(),
        "first collective-sim-cli smoke run failed:\nstderr={}",
        String::from_utf8_lossy(&smoke_out_1.stderr)
    );

    let smoke_out_2 = run_cli(&[
        "smoke",
        "--scenarios-dir",
        root.join("scenarios/smoke").to_str().unwrap(),
        "--profiles-dir",
        root.join("scenarios/profiles").to_str().unwrap(),
        "--jobs",
        &jobs,
        "--output",
        candidate_2_path.to_str().unwrap(),
    ]);
    assert!(
        smoke_out_2.status.success(),
        "second collective-sim-cli smoke run failed:\nstderr={}",
        String::from_utf8_lossy(&smoke_out_2.stderr)
    );

    // Verify determinism by comparing two fresh runs of the candidate (never
    // freezing future protocol PRs to the historical baseline's bytes).
    let candidate_1_raw = fs::read_to_string(&candidate_1_path).expect("read candidate 1");
    let candidate_2_raw = fs::read_to_string(&candidate_2_path).expect("read candidate 2");
    assert_eq!(
        candidate_1_raw, candidate_2_raw,
        "two fresh smoke runs produced different canonical outputs"
    );

    let baseline_parsed = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&smoke_baseline_path).expect("read baseline"),
    );
    let candidate_parsed = TestJson::parse_and_assert_canonical_key_order(&candidate_1_raw);

    // Verify provenance alignment and complete per-seed duplicate-check coverage
    // across all committed smoke scenarios and both direct and tor profiles.
    assert_eq!(
        candidate_parsed.obj()["provenance"].obj()["scenario_manifest_sha256"].as_str(),
        baseline_parsed.obj()["provenance"].obj()["scenario_manifest_sha256"].as_str()
    );
    assert_eq!(
        candidate_parsed.obj()["provenance"].obj()["link_profile_sha256"].as_str(),
        baseline_parsed.obj()["provenance"].obj()["link_profile_sha256"].as_str()
    );
    for scenario_name in ["stage1-opening-speed", "stage2-edits-and-departures"] {
        let scenario_profiles = candidate_parsed.obj()["scenarios"].obj()[scenario_name].obj();
        for profile_name in ["direct", "tor"] {
            let dup_check = scenario_profiles[profile_name].obj()["safety_invariants"].obj()
                ["duplicate_seed_trace_check"]
                .obj();
            assert!(dup_check["all_passed"].as_bool());
            let per_seed = dup_check["per_seed"].obj();
            assert_eq!(per_seed.len(), 5);
            for seed in 1000..=1004u64 {
                assert!(
                    per_seed[&seed.to_string()].as_bool(),
                    "expected duplicate-seed trace check to pass for {scenario_name}/{profile_name} seed {seed}"
                );
            }
        }
    }

    let cmp_out = run_cli(&[
        "compare",
        "--baseline",
        smoke_baseline_path.to_str().unwrap(),
        "--candidate",
        candidate_1_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
        "--markdown-out",
        markdown_path.to_str().unwrap(),
        "--json-out",
        json_cmp_path.to_str().unwrap(),
    ]);
    assert_compare_succeeded(
        "compare against matching Stage 2 smoke baseline failed",
        &cmp_out,
    );

    let md = fs::read_to_string(&markdown_path).expect("read markdown out");
    assert_eq!(md, String::from_utf8_lossy(&cmp_out.stdout));
    assert!(md.contains("## Collective Scorecard Comparison (Stage 2)"));
    assert!(md.contains("### Scenario: `stage1-opening-speed`"));
    assert!(md.contains("### Scenario: `stage2-edits-and-departures`"));
    assert!(md.contains("`direct`"));
    assert!(md.contains("`tor`"));
    assert!(md.contains("`NOT_YET_ACTIVE`"));
    assert!(md.contains("Overall Verdict:** `PASS`"));

    let cmp_json = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&json_cmp_path).expect("read json comparison"),
    );
    assert!(cmp_json.obj()["passed"].as_bool());
    assert_eq!(cmp_json.obj()["active_stage"].as_u64(), 2);
    assert_eq!(cmp_json.obj()["metric_rows"].arr().len(), 38);
    assert_eq!(cmp_json.obj()["inactive_dimensions"].arr().len(), 4);
}

#[test]
fn committed_stage2_compare_failure_diagnostics_preserve_markdown_table() {
    let root = repo_root();
    let smoke_baseline_path = root.join("scorecard/baselines/smoke.json");
    let thresholds_path = root.join("scorecard/thresholds.json");
    let dir = TempTestDir::new("stage2-compare-failure-diagnostics");

    let mut thresholds = json::JsonValue::parse(
        &fs::read_to_string(&thresholds_path).expect("read committed thresholds.json"),
    )
    .expect("parse committed thresholds.json");

    // Tighten a Stage 2 Opening Speed floor (and target to keep target <= floor)
    // below the committed baseline median to force a deterministic floor failure
    // against the committed smoke baseline.
    let metric_obj = match &mut thresholds {
        json::JsonValue::Object(root_obj) => root_obj
            .get_mut("scenarios")
            .and_then(|v| match v {
                json::JsonValue::Object(m) => m.get_mut("stage1-opening-speed"),
                _ => None,
            })
            .and_then(|v| match v {
                json::JsonValue::Object(m) => m.get_mut("direct"),
                _ => None,
            })
            .and_then(|v| match v {
                json::JsonValue::Object(m) => m.get_mut("opening_speed"),
                _ => None,
            })
            .and_then(|v| match v {
                json::JsonValue::Object(m) => m.get_mut("ttfp_p50_ms"),
                _ => None,
            })
            .and_then(|v| match v {
                json::JsonValue::Object(m) => Some(m),
                _ => None,
            })
            .expect("stage1-opening-speed direct opening_speed.ttfp_p50_ms"),
        _ => panic!("expected top-level thresholds JSON object"),
    };
    metric_obj.insert("floor".to_string(), json::JsonValue::uint(10));
    metric_obj.insert("target".to_string(), json::JsonValue::uint(1));

    let tight_thresholds_path = dir.write_file(
        "thresholds-tight.json",
        &thresholds
            .to_canonical_pretty()
            .expect("serialize tightened thresholds"),
    );

    let cmp_fail = run_cli(&[
        "compare",
        "--baseline",
        smoke_baseline_path.to_str().unwrap(),
        "--candidate",
        smoke_baseline_path.to_str().unwrap(),
        "--thresholds",
        tight_thresholds_path.to_str().unwrap(),
    ]);
    assert!(
        !cmp_fail.status.success(),
        "tightened Stage 2 floor must exit non-zero"
    );

    let panic_payload = std::panic::catch_unwind(|| {
        assert_compare_succeeded(
            "compare against matching Stage 2 smoke baseline failed",
            &cmp_fail,
        );
    })
    .expect_err("assert_compare_succeeded must panic on failing comparison");
    let diagnostic = panic_payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic_payload.downcast_ref::<&str>().copied())
        .expect("panic payload should be a string");

    assert!(diagnostic.contains("## Collective Scorecard Comparison (Stage 2)"));
    assert!(diagnostic.contains("### Scenario: `stage1-opening-speed`"));
    assert!(diagnostic.contains("### Scenario: `stage2-edits-and-departures`"));
    assert!(diagnostic.contains("**Opening:**"));
    assert!(diagnostic.contains("**Durability:**"));
    assert!(diagnostic.contains("**Hosting:**"));
    assert!(diagnostic.contains("**Edit:**"));
    assert!(diagnostic.contains("FLOOR_FAIL"));
    assert!(diagnostic.contains("Overall Verdict:** `FAIL`"));
    assert!(diagnostic.contains("ttfp_p50_ms"));
}

#[test]
fn compare_enforces_provenance_floors_worst_seed_and_corrupt_accepted_invariant() {
    let dir = TempTestDir::new("compare-enforcement");
    let scenarios_dir = dir.path("smoke");
    let profiles_dir = dir.path("profiles");
    fs::create_dir_all(&scenarios_dir).unwrap();
    fs::create_dir_all(&profiles_dir).unwrap();

    fs::write(profiles_dir.join("direct.json"), direct_profile_json()).unwrap();
    fs::write(profiles_dir.join("tor.json"), tor_profile_json()).unwrap();

    let scenario = r#"{
  "schema_version": 1,
  "name": "mini-smoke",
  "suite": "pr_smoke",
  "seed_set_id": "pr-smoke-v1",
  "seeds": [1000, 1001, 1002, 1003, 1004],
  "windows": {
    "warmup_ms": 200,
    "measurement_ms": 8000,
    "read_timeout_ms": 3000
  },
  "hosts": {
    "count": 3,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 1, "names": ["oak"] },
      { "cohort": "broadband", "count": 2, "names": ["pine", "cedar"] }
    ],
    "cache_policy": "disabled",
    "peer_order": "configured",
    "request_timeout_ms": 2000
  },
  "collection": {
    "books": [{ "title": "Town History", "page_count": 4, "page_bytes": 1024 }],
    "publisher_hosts": [0]
  },
  "workload": {
    "requests": [
      { "at_ms": 200, "reader_host": 1, "book": "Town History", "page": 1 },
      { "at_ms": 1500, "reader_host": 2, "book": "Town History", "page": 2 }
    ]
  }
}"#;
    fs::write(scenarios_dir.join("mini-smoke.json"), scenario).unwrap();

    let baseline_path = dir.path("baseline.json");
    let smoke_res = run_cli(&[
        "smoke",
        "--scenarios-dir",
        scenarios_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--output",
        baseline_path.to_str().unwrap(),
    ]);
    assert!(
        smoke_res.status.success(),
        "mini smoke failed:\nstderr={}",
        String::from_utf8_lossy(&smoke_res.stderr)
    );

    let baseline_raw = fs::read_to_string(&baseline_path).unwrap();
    let baseline_parsed = TestJson::parse_and_assert_canonical_key_order(&baseline_raw);
    let direct_p95_ms = baseline_parsed.obj()["scenarios"].obj()["mini-smoke"].obj()["direct"]
        .obj()["dimensions"]
        .obj()["opening_speed"]
        .obj()["metrics"]
        .obj()["ttfp_p95_ms"]
        .obj()["median"]
        .as_f64();
    let tor_p95_ms =
        baseline_parsed.obj()["scenarios"].obj()["mini-smoke"].obj()["tor"].obj()["dimensions"]
            .obj()["opening_speed"]
            .obj()["metrics"]
            .obj()["ttfp_p95_ms"]
            .obj()["median"]
            .as_f64();

    let thresholds_json = format!(
        r#"{{
  "active_stage": 1,
  "bootstrap_resamples": 1000,
  "bootstrap_seed": 20261223,
  "dimensions": {{
    "attack_survival": {{ "stage": 3, "status": "not_yet_active" }},
    "durability": {{ "stage": 2, "status": "not_yet_active" }},
    "ease_of_use": {{ "stage": 4, "status": "not_yet_active" }},
    "edit_cost": {{ "stage": 2, "status": "not_yet_active" }},
    "fairness": {{ "stage": 3, "status": "not_yet_active" }},
    "hosting_cost": {{ "stage": 2, "status": "not_yet_active" }},
    "opening_speed": {{ "stage": 1, "status": "active" }},
    "privacy": {{ "stage": 3, "status": "not_yet_active" }}
  }},
  "safety_invariants": {{
    "corrupt_accepted_count_max": 0,
    "pinned_eviction_count_max": 0,
    "require_trace_determinism": true,
    "storage_budget_violations_max": 0
  }},
  "scenarios": {{
    "mini-smoke": {{
      "direct": {{
        "opening_speed": {{
          "read_bandwidth_amplification": {{ "direction": "lower_is_better", "floor": 3.0, "target": 1.2, "unit": "ratio" }},
          "read_success_rate": {{ "direction": "higher_is_better", "floor": 0.98, "target": 1.0, "unit": "rate", "worst_seed_floor": 0.95 }},
          "ttfp_p50_ms": {{ "direction": "lower_is_better", "floor": {:.3}, "target": 10.0, "unit": "ms" }},
          "ttfp_p95_ms": {{ "direction": "lower_is_better", "floor": {:.3}, "target": 10.0, "unit": "ms" }}
        }}
      }},
      "tor": {{
        "opening_speed": {{
          "read_bandwidth_amplification": {{ "direction": "lower_is_better", "floor": 3.0, "target": 1.2, "unit": "ratio" }},
          "read_success_rate": {{ "direction": "higher_is_better", "floor": 0.98, "target": 1.0, "unit": "rate", "worst_seed_floor": 0.95 }},
          "ttfp_p50_ms": {{ "direction": "lower_is_better", "floor": {:.3}, "target": 100.0, "unit": "ms" }},
          "ttfp_p95_ms": {{ "direction": "lower_is_better", "floor": {:.3}, "target": 100.0, "unit": "ms" }}
        }}
      }}
    }}
  }},
  "schema_version": 1
}}"#,
        direct_p95_ms + 50.0,
        direct_p95_ms + 50.0,
        tor_p95_ms + 500.0,
        tor_p95_ms + 500.0,
    );
    let thresholds_path = dir.write_file("thresholds.json", &thresholds_json);

    // 1. Matching baseline passes cleanly.
    let pass = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        baseline_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
    ]);
    assert_compare_succeeded("matching baseline must pass", &pass);

    // 2. Provenance mismatch (drifted scenario_manifest_sha256) fails clearly.
    let orig_sha = baseline_parsed.obj()["provenance"].obj()["scenario_manifest_sha256"].as_str();
    let drifted_sha = if let Some(rest) = orig_sha.strip_prefix('0') {
        format!("f{rest}")
    } else {
        format!("0{}", &orig_sha[1..])
    };
    let drifted_path = dir.write_file(
        "drifted.json",
        &baseline_raw.replace(orig_sha, &drifted_sha),
    );
    let drift_res = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        drifted_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
    ]);
    assert!(!drift_res.status.success());
    assert!(
        String::from_utf8_lossy(&drift_res.stderr).contains("scenario_manifest_sha256"),
        "expected provenance drift message, got: {}",
        String::from_utf8_lossy(&drift_res.stderr)
    );

    // 3. Simulated floor breach (tightened Tor ttfp_p95_ms floor below baseline) exits non-zero.
    let tight_thresholds_path = dir.write_file(
        "thresholds-tight.json",
        &thresholds_json.replace(
            &format!("\"floor\": {:.3}, \"target\": 100.0", tor_p95_ms + 500.0),
            "\"floor\": 100.0, \"target\": 50.0",
        ),
    );
    let floor_fail = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        baseline_path.to_str().unwrap(),
        "--thresholds",
        tight_thresholds_path.to_str().unwrap(),
    ]);
    assert!(!floor_fail.status.success());
    assert!(
        String::from_utf8_lossy(&floor_fail.stdout).contains("FLOOR_FAIL"),
        "expected FLOOR_FAIL in Markdown output:\n{}",
        String::from_utf8_lossy(&floor_fail.stdout)
    );

    // 4. Simulated zero-tolerance corrupt_accepted_count > 0 exits non-zero.
    let corrupt_raw = baseline_raw.replacen(
        "\"corrupt_accepted_count\": {\n            \"max\": 0,\n            \"per_seed\": [0, 0, 0, 0, 0],\n            \"total\": 0\n          }",
        "\"corrupt_accepted_count\": {\n            \"max\": 1,\n            \"per_seed\": [0, 0, 1, 0, 0],\n            \"total\": 1\n          }",
        1,
    );
    assert_ne!(corrupt_raw, baseline_raw, "mutation must apply");
    let corrupt_path = dir.write_file("corrupt.json", &corrupt_raw);
    let corrupt_res = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        corrupt_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
    ]);
    assert!(!corrupt_res.status.success());
    assert!(
        String::from_utf8_lossy(&corrupt_res.stdout).contains("INVARIANT_FAIL"),
        "expected INVARIANT_FAIL in Markdown output:\n{}",
        String::from_utf8_lossy(&corrupt_res.stdout)
    );
    assert!(
        String::from_utf8_lossy(&corrupt_res.stderr).contains("corrupt_accepted_count"),
        "expected corrupt_accepted_count failure on stderr:\n{}",
        String::from_utf8_lossy(&corrupt_res.stderr)
    );

    // 5. Simulated read_success_rate worst-seed floor breach (median stays 100%, 1 seed = 50% < 95%).
    let rsr_breach_raw = baseline_raw.replacen(
        "\"read_success_rate\": {\n                \"median\": 1.0,\n                \"p25\": 1.0,\n                \"p75\": 1.0,\n                \"per_seed_counts\": [\n                  [2, 2],\n                  [2, 2],\n                  [2, 2],\n                  [2, 2],\n                  [2, 2]\n                ],\n                \"unmeasurable\": false,\n                \"worst\": 1.0\n              }",
        "\"read_success_rate\": {\n                \"median\": 1.0,\n                \"p25\": 1.0,\n                \"p75\": 1.0,\n                \"per_seed_counts\": [\n                  [1, 2],\n                  [2, 2],\n                  [2, 2],\n                  [2, 2],\n                  [2, 2]\n                ],\n                \"unmeasurable\": false,\n                \"worst\": 0.5\n              }",
        1,
    );
    assert_ne!(rsr_breach_raw, baseline_raw, "rsr mutation must apply");
    let rsr_breach_path = dir.write_file("rsr-worst-seed.json", &rsr_breach_raw);
    let rsr_res = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        rsr_breach_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
    ]);
    assert!(!rsr_res.status.success());
    assert!(
        String::from_utf8_lossy(&rsr_res.stderr).contains("worst_seed_floor"),
        "expected worst_seed_floor failure on stderr:\n{}",
        String::from_utf8_lossy(&rsr_res.stderr)
    );

    // 6. A legitimately changed candidate within floors (improved p95 latency
    //    and altered trace fingerprint) passes compare and reports a nonzero delta.
    let direct_p95_obj = baseline_parsed.obj()["scenarios"].obj()["mini-smoke"].obj()["direct"]
        .obj()["dimensions"]
        .obj()["opening_speed"]
        .obj()["metrics"]
        .obj()["ttfp_p95_ms"]
        .obj();
    let orig_p95_ns: Vec<u64> = direct_p95_obj["per_seed_ns"]
        .arr()
        .iter()
        .map(TestJson::as_u64)
        .collect();
    let improved_p95_ns: Vec<u64> = orig_p95_ns
        .iter()
        .map(|ns| ns.saturating_sub(5_000_000))
        .collect();
    let mut improved_sorted = improved_p95_ns.clone();
    improved_sorted.sort_unstable();
    let orig_p95_block = format!(
        "\"ttfp_p95_ms\": {{\n                \"censored\": false,\n                \"median\": {},\n                \"median_ns\": {},\n                \"p25\": {},\n                \"p25_ns\": {},\n                \"p75\": {},\n                \"p75_ns\": {},\n                \"per_seed_censored\": [false, false, false, false, false],\n                \"per_seed_ns\": [{}, {}, {}, {}, {}],\n                \"unmeasurable\": false,\n                \"worst\": {},\n                \"worst_ns\": {}\n              }}",
        direct_p95_obj["median"].as_f64(),
        direct_p95_obj["median_ns"].as_u64(),
        direct_p95_obj["p25"].as_f64(),
        direct_p95_obj["p25_ns"].as_u64(),
        direct_p95_obj["p75"].as_f64(),
        direct_p95_obj["p75_ns"].as_u64(),
        orig_p95_ns[0],
        orig_p95_ns[1],
        orig_p95_ns[2],
        orig_p95_ns[3],
        orig_p95_ns[4],
        direct_p95_obj["worst"].as_f64(),
        direct_p95_obj["worst_ns"].as_u64(),
    );
    let improved_p95_block = format!(
        "\"ttfp_p95_ms\": {{\n                \"censored\": false,\n                \"median\": {},\n                \"median_ns\": {},\n                \"p25\": {},\n                \"p25_ns\": {},\n                \"p75\": {},\n                \"p75_ns\": {},\n                \"per_seed_censored\": [false, false, false, false, false],\n                \"per_seed_ns\": [{}, {}, {}, {}, {}],\n                \"unmeasurable\": false,\n                \"worst\": {},\n                \"worst_ns\": {}\n              }}",
        (improved_sorted[2] as f64) / 1_000_000.0,
        improved_sorted[2],
        (improved_sorted[1] as f64) / 1_000_000.0,
        improved_sorted[1],
        (improved_sorted[3] as f64) / 1_000_000.0,
        improved_sorted[3],
        improved_p95_ns[0],
        improved_p95_ns[1],
        improved_p95_ns[2],
        improved_p95_ns[3],
        improved_p95_ns[4],
        (improved_sorted[4] as f64) / 1_000_000.0,
        improved_sorted[4],
    );
    let orig_fp_1000 = baseline_parsed.obj()["scenarios"].obj()["mini-smoke"].obj()["direct"].obj()
        ["trace_fingerprints"]
        .obj()["1000"]
        .as_str();
    let changed_fp_1000 = if let Some(rest) = orig_fp_1000.strip_prefix('0') {
        format!("f{rest}")
    } else {
        format!("0{}", &orig_fp_1000[1..])
    };
    let changed_raw = baseline_raw
        .replacen(&orig_p95_block, &improved_p95_block, 1)
        .replacen(orig_fp_1000, &changed_fp_1000, 1);
    assert_ne!(
        changed_raw, baseline_raw,
        "changed candidate mutation must apply"
    );
    let changed_path = dir.write_file("changed-within-floors.json", &changed_raw);
    let changed_json_out = dir.path("changed-cmp.json");
    let changed_res = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        changed_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
        "--json-out",
        changed_json_out.to_str().unwrap(),
    ]);
    assert_compare_succeeded("changed candidate within floors must pass", &changed_res);
    let changed_cmp = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&changed_json_out).unwrap(),
    );
    assert!(changed_cmp.obj()["passed"].as_bool());
    let direct_p95_row = changed_cmp.obj()["metric_rows"]
        .arr()
        .iter()
        .find(|row| {
            row.obj()["profile"].as_str() == "direct"
                && row.obj()["metric"].as_str() == "ttfp_p95_ms"
        })
        .expect("direct ttfp_p95_ms row");
    assert!(
        direct_p95_row.obj()["paired_delta"].obj()["median"].as_f64() < 0.0,
        "expected nonzero negative paired delta for improved latency"
    );
    assert!(
        String::from_utf8_lossy(&changed_res.stdout).contains("changed (1/5)"),
        "expected changed trace fingerprint note in Markdown:\n{}",
        String::from_utf8_lossy(&changed_res.stdout)
    );

    // 7. Duplicate-seed failure and missing check on non-first seeds fail compare.
    let dup_fail_raw = baseline_raw.replacen("\"1003\": true", "\"1003\": false", 1);
    assert_ne!(dup_fail_raw, baseline_raw, "dup fail mutation must apply");
    let dup_fail_path = dir.write_file("dup-fail-1003.json", &dup_fail_raw);
    let dup_fail_res = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        dup_fail_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
    ]);
    assert!(!dup_fail_res.status.success());
    assert!(
        String::from_utf8_lossy(&dup_fail_res.stderr).contains("seed 1003"),
        "expected seed 1003 failure on stderr:\n{}",
        String::from_utf8_lossy(&dup_fail_res.stderr)
    );

    let dup_missing_raw = baseline_raw.replacen(",\n              \"1004\": true", "", 1);
    assert_ne!(
        dup_missing_raw, baseline_raw,
        "dup missing mutation must apply"
    );
    let dup_missing_path = dir.write_file("dup-missing-1004.json", &dup_missing_raw);
    let dup_missing_res = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        dup_missing_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
    ]);
    assert!(!dup_missing_res.status.success());
    assert!(
        String::from_utf8_lossy(&dup_missing_res.stderr).contains("seed 1004"),
        "expected missing seed 1004 error on stderr:\n{}",
        String::from_utf8_lossy(&dup_missing_res.stderr)
    );

    // 8. Incomplete thresholds (missing Tor profile) fail compare non-zero.
    let tor_idx = thresholds_json
        .find(",\n      \"tor\":")
        .expect("tor block");
    let end_tor_idx = thresholds_json[tor_idx..]
        .find("\n    }\n  },")
        .expect("end of scenario");
    let no_tor_thresholds = format!(
        "{}{}",
        &thresholds_json[..tor_idx],
        &thresholds_json[tor_idx + end_tor_idx..]
    );
    let no_tor_path = dir.write_file("thresholds-no-tor.json", &no_tor_thresholds);
    let no_tor_res = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        baseline_path.to_str().unwrap(),
        "--thresholds",
        no_tor_path.to_str().unwrap(),
    ]);
    assert!(!no_tor_res.status.success());
    assert!(
        String::from_utf8_lossy(&no_tor_res.stderr).contains("tor"),
        "expected missing tor error on stderr:\n{}",
        String::from_utf8_lossy(&no_tor_res.stderr)
    );

    // 9. Explicit require_trace_determinism=false cannot allow missing or failed non-first seeds to pass.
    let disabled_det_thresholds = thresholds_json.replacen(
        "\"require_trace_determinism\": true",
        "\"require_trace_determinism\": false",
        1,
    );
    assert_ne!(
        disabled_det_thresholds, thresholds_json,
        "require_trace_determinism mutation must apply"
    );
    let disabled_det_path = dir.write_file("thresholds-no-det.json", &disabled_det_thresholds);
    for (label, cand_path) in [
        ("missing seed 1004", &dup_missing_path),
        ("failed seed 1003", &dup_fail_path),
    ] {
        let disabled_res = run_cli(&[
            "compare",
            "--baseline",
            baseline_path.to_str().unwrap(),
            "--candidate",
            cand_path.to_str().unwrap(),
            "--thresholds",
            disabled_det_path.to_str().unwrap(),
        ]);
        assert!(
            !disabled_res.status.success(),
            "require_trace_determinism=false must fail for {label}"
        );
        assert!(
            String::from_utf8_lossy(&disabled_res.stderr).contains("require_trace_determinism"),
            "expected require_trace_determinism error on stderr for {label}:\n{}",
            String::from_utf8_lossy(&disabled_res.stderr)
        );
    }
}

#[test]
fn stage2_dag_dual_profile_separate_process_determinism_check() {
    let dir = TempTestDir::new("stage2-dual-determinism");
    let dual_profile_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles/dual.json");

    let scenario = r#"{
  "schema_version": 1,
  "name": "stage2-dag-dual-e2e",
  "windows": {
    "warmup_ms": 6000,
    "measurement_ms": 34000,
    "read_timeout_ms": 5000
  },
  "hosts": {
    "count": 8,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 2 },
      { "cohort": "direct", "count": 2 },
      { "cohort": "nat_broadband", "count": 2 },
      { "cohort": "tor", "count": 2 }
    ],
    "peer_order": "seeded_shuffle",
    "request_timeout_ms": 2500,
    "max_retries_per_peer": 1
  },
  "dag": {
    "depth": 2,
    "fan_out": 3,
    "leaf_bytes": 4096,
    "publish_mode": "keyed_envelope",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "replication": {
    "k_target": 3,
    "reconcile_interval_ms": 2000,
    "initial_jitter_max_ms": 500,
    "wake_jitter_max_ms": 200,
    "warmup_convergence_ms": 6000
  },
  "sleep_outages": [
    {
      "hosts": [5, 7],
      "sleep_at_ms": 8000,
      "duration_ms": 2000
    }
  ],
  "edits": [
    {
      "at_ms": 11000,
      "convergence_deadline_ms": 10000,
      "editor_host": 0,
      "leaf_index": 4,
      "mutation": "in_place"
    }
  ],
  "edition_retirements": [
    {
      "at_ms": 22000,
      "edition": 0,
      "mode": "collect_unreferenced",
      "grace_period_ms": 1000
    }
  ],
  "departures": [
    {
      "at_ms": 25000,
      "repair_horizon_ms": 14000,
      "fraction_bps": 2500,
      "include_original_publisher": true
    }
  ]
}"#;

    let scenario_path = dir.write_file("stage2-dag-dual.json", scenario);
    let out1 = dir.path("proc1.json");
    let out2 = dir.path("proc2.json");

    let proc1 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        dual_profile_path.to_str().unwrap(),
        "--seeds",
        "4242",
        "--output",
        out1.to_str().unwrap(),
    ]);
    let proc2 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        dual_profile_path.to_str().unwrap(),
        "--seeds",
        "4242",
        "--output",
        out2.to_str().unwrap(),
    ]);

    assert!(
        proc1.status.success(),
        "Stage 2 dual E2E proc1 failed:\nstderr={}",
        String::from_utf8_lossy(&proc1.stderr)
    );
    assert!(proc2.status.success());

    let stdout1 = String::from_utf8_lossy(&proc1.stdout);
    assert!(stdout1.contains("Dimension 2 (Durability):"));
    assert!(stdout1.contains("Dimension 3 (Hosting Cost):"));
    assert!(stdout1.contains("Dimension 4 (Edit Cost, converged="));
    assert!(stdout1.contains("Stage 2 Driver Telemetry:"));
    assert!(stdout1.contains("edit[0]: objects_changed=3"));
    assert!(stdout1.contains("departure[0]:"));
    assert_eq!(proc1.stdout, proc2.stdout);
    let json1_raw = fs::read_to_string(&out1).unwrap();
    let json2_raw = fs::read_to_string(&out2).unwrap();
    assert_eq!(json1_raw, json2_raw);

    let parsed = TestJson::parse_and_assert_canonical_key_order(&json1_raw);
    let dims =
        parsed.obj()["scenarios"].obj()["stage2-dag-dual-e2e"].obj()["dual"].obj()["dimensions"]
            .obj();
    assert_eq!(
        dims["opening_speed"].obj()["status"].as_str(),
        "not_yet_active"
    );
    assert_eq!(dims["durability"].obj()["status"].as_str(), "active");
    assert_eq!(dims["hosting_cost"].obj()["status"].as_str(), "active");
    assert_eq!(dims["edit_cost"].obj()["status"].as_str(), "active");
    for stage3_4 in ["fairness", "attack_survival", "privacy", "ease_of_use"] {
        assert_eq!(dims[stage3_4].obj()["status"].as_str(), "not_yet_active");
    }
}

#[test]
fn stage2_durability_and_hosting_cost_canonical_json_and_daily_rate() {
    let dir = TempTestDir::new("stage2-dim2-dim3-e2e");
    let direct_path = dir.write_file("direct.json", direct_profile_json());

    // 1. Multi-seed Stage 2 durability + hosting cost scenario with edits,
    //    edition retirement, and permanent departure (including publisher).
    let multi_seed_scenario = r#"{
  "schema_version": 1,
  "name": "stage2-dim2-dim3-multi-seed",
  "suite": "pr_smoke",
  "windows": {
    "warmup_ms": 5000,
    "measurement_ms": 30000,
    "read_timeout_ms": 4000
  },
  "hosts": {
    "count": 8,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 2 },
      { "cohort": "broadband", "count": 6 }
    ],
    "peer_order": "seeded_shuffle",
    "request_timeout_ms": 2000,
    "max_retries_per_peer": 1
  },
  "dag": {
    "depth": 2,
    "fan_out": 3,
    "leaf_bytes": 4096,
    "publish_mode": "keyed_envelope",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "replication": {
    "k_target": 3,
    "reconcile_interval_ms": 1500,
    "initial_jitter_max_ms": 400,
    "wake_jitter_max_ms": 150,
    "warmup_convergence_ms": 5000
  },
  "edits": [
    {
      "at_ms": 7000,
      "convergence_deadline_ms": 6000,
      "editor_host": 0,
      "leaf_index": 4,
      "mutation": "in_place"
    }
  ],
  "edition_retirements": [
    {
      "at_ms": 14000,
      "edition": 0,
      "mode": "collect_unreferenced",
      "grace_period_ms": 1000
    }
  ],
  "departures": [
    {
      "at_ms": 18000,
      "repair_horizon_ms": 16000,
      "fraction_bps": 2500,
      "include_original_publisher": true
    }
  ]
}"#;
    let multi_path = dir.write_file("multi.json", multi_seed_scenario);
    let multi_out = dir.path("multi-out.json");
    let multi_res = run_cli(&[
        "run",
        "--scenario",
        multi_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "1000..=1002",
        "--output",
        multi_out.to_str().unwrap(),
    ]);
    assert!(
        multi_res.status.success(),
        "multi-seed Stage 2 run failed:\nstderr={}",
        String::from_utf8_lossy(&multi_res.stderr)
    );

    let parsed = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&multi_out).expect("read multi json"),
    );
    let dims = parsed.obj()["scenarios"].obj()["stage2-dim2-dim3-multi-seed"].obj()["direct"].obj()
        ["dimensions"]
        .obj();

    // Dimension 2 (Durability) assertions.
    let dur = dims["durability"].obj();
    assert_eq!(dur["status"].as_str(), "active");
    assert!(dur["recovery_completed"].as_bool());
    assert_eq!(dur["recovery_scope"].as_str(), "full");
    let dur_metrics = dur["metrics"].obj();
    assert_eq!(
        dur_metrics["data_loss_fraction"].obj()["median"].as_f64(),
        0.0
    );
    assert_eq!(
        dur_metrics["data_loss_fraction"].obj()["worst"].as_f64(),
        0.0
    );
    assert_eq!(
        dur_metrics["data_loss_fraction"].obj()["per_seed_bytes"]
            .arr()
            .len(),
        3
    );
    assert!(dur_metrics["recovery_time_s"].obj()["recovery_completed"].as_bool());
    assert_eq!(
        dur_metrics["recovery_time_s"].obj()["per_seed_ns"]
            .arr()
            .len(),
        3
    );
    assert_eq!(
        dur_metrics["time_below_k2_s"].obj()["per_seed_ns"]
            .arr()
            .len(),
        3
    );
    assert_eq!(
        dur["diagnostics"].obj()["unrestored_object_fraction"].obj()["median"].as_f64(),
        0.0
    );

    // Dimension 3 (Hosting Cost) assertions.
    let hc = dims["hosting_cost"].obj();
    assert_eq!(hc["status"].as_str(), "active");
    let hc_metrics = hc["metrics"].obj();
    assert!(hc_metrics["storage_gb_per_useful_gb"].obj()["median"].as_f64() >= 2.0);
    assert_eq!(
        hc_metrics["storage_gb_per_useful_gb"].obj()["per_seed_byte_ns"]
            .arr()
            .len(),
        3
    );
    let traffic = hc_metrics["traffic_gb_per_useful_gb"].obj();
    assert!(traffic["median"].as_f64() > 0.0);
    let egress_bytes = traffic["egress"].obj()["per_seed_bytes"].arr()[0].as_u64();
    let ingress_bytes = traffic["ingress"].obj()["per_seed_bytes"].arr()[0].as_u64();
    let total_bytes = traffic["per_seed_wire_bytes"].arr()[0].as_u64();
    assert_eq!(egress_bytes + ingress_bytes, total_bytes);
    // Short window (30s < 0.25 days) omits daily traffic rate.
    assert!(!hc_metrics.contains_key("traffic_gb_per_useful_gb_per_day"));

    let hc_diag = hc["diagnostics"].obj();
    assert!(!hc_diag["steady_state_daily_rate_applicable"].as_bool());
    assert!(hc_diag["control_traffic_fraction"].obj()["median"].as_f64() > 0.0);
    assert!(hc_diag["state_bytes_per_host"].obj()["median"].as_f64() > 0.0);
    assert!(hc_diag["index_entries_per_host"].obj()["median"].as_f64() > 0.0);

    // Stage 3-4 remain not_yet_active.
    for inactive in ["fairness", "attack_survival", "privacy", "ease_of_use"] {
        assert_eq!(dims[inactive].obj()["status"].as_str(), "not_yet_active");
    }

    // 2. Unrecovered redundancy + steady-state window (exact 0.25 days = 6h = 21_600_000ms)
    //    proving recovery_time_s = null, recovery_completed = false, exact unrestored_object_fraction,
    //    and traffic_gb_per_useful_gb_per_day == 4.0 * traffic_gb_per_useful_gb with u128 byte-ns!
    let steady_unrecovered = r#"{
  "schema_version": 1,
  "name": "stage2-steady-daily-and-unrecovered",
  "windows": {
    "warmup_ms": 1000,
    "measurement_ms": 21600000,
    "read_timeout_ms": 4000
  },
  "hosts": {
    "count": 4,
    "storage_budget_bytes": 10485760,
    "reader_initial_cache": "empty",
    "cohorts": [
      { "cohort": "fiber", "count": 1 },
      { "cohort": "broadband", "count": 3 }
    ],
    "peer_order": "configured",
    "request_timeout_ms": 2000
  },
  "dag": {
    "depth": 1,
    "fan_out": 2,
    "leaf_bytes": 4096,
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0],
    "initial_replica_hosts": [1, 2]
  },
  "replication": {
    "enabled": false,
    "k_target": 3
  },
  "departures": [
    {
      "at_ms": 5000,
      "repair_horizon_ms": 10000,
      "hosts": [2]
    }
  ],
  "workload": {
    "requests": [
      { "at_ms": 2000, "reader_host": 3, "leaf_index": 0 }
    ]
  }
}"#;
    let steady_path = dir.write_file("steady.json", steady_unrecovered);
    let steady_out = dir.path("steady-out.json");
    let steady_res = run_cli(&[
        "run",
        "--scenario",
        steady_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "2000",
        "--output",
        steady_out.to_str().unwrap(),
    ]);
    assert!(
        steady_res.status.success(),
        "steady-state unrecovered run failed:\nstderr={}",
        String::from_utf8_lossy(&steady_res.stderr)
    );

    let steady_parsed = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&steady_out).expect("read steady json"),
    );
    let sdims = steady_parsed.obj()["scenarios"].obj()["stage2-steady-daily-and-unrecovered"].obj()
        ["direct"]
        .obj()["dimensions"]
        .obj();

    // Unrecovered durability checks.
    let sdur = sdims["durability"].obj();
    assert_eq!(sdur["status"].as_str(), "active");
    assert!(!sdur["recovery_completed"].as_bool());
    assert_eq!(sdur["recovery_scope"].as_str(), "full");
    let sdur_m = sdur["metrics"].obj();
    assert!(sdur_m["recovery_time_s"].obj()["median"].is_null());
    assert!(!sdur_m["recovery_time_s"].obj()["recovery_completed"].as_bool());
    assert_eq!(sdur_m["time_below_k2_s"].obj()["median"].as_f64(), 0.0);
    assert_eq!(
        sdur["diagnostics"].obj()["unrestored_object_fraction"].obj()["median"].as_f64(),
        1.0
    );

    // Steady-state daily rate checks (exact 0.25 day window -> daily == 4 * window traffic).
    let shc = sdims["hosting_cost"].obj();
    assert_eq!(shc["status"].as_str(), "active");
    assert!(shc["diagnostics"].obj()["steady_state_daily_rate_applicable"].as_bool());
    let shc_m = shc["metrics"].obj();
    let window_traffic = shc_m["traffic_gb_per_useful_gb"].obj()["median"].as_f64();
    let daily_traffic = shc_m["traffic_gb_per_useful_gb_per_day"].obj()["median"].as_f64();
    assert!(window_traffic > 0.0);
    assert!(
        (daily_traffic - 4.0 * window_traffic).abs() < 1e-9,
        "expected daily traffic ({daily_traffic}) == 4 * window traffic ({window_traffic})"
    );
    // Verify u128 byte-ns integral fits > u64::MAX without precision loss!
    let storage_pair = shc_m["storage_gb_per_useful_gb"].obj()["per_seed_byte_ns"].arr()[0].arr();
    assert!(storage_pair[0].as_u128() > 0);
    assert_eq!(
        storage_pair[1].as_u128(),
        8_192u128 * 21_600_000_000_000u128
    );
}

#[test]
fn stage2_edit_cost_and_dimensions_1_to_4_compare_cli_e2e() {
    let dir = TempTestDir::new("stage2-dim4-and-compare-e2e");
    let scenarios_dir = dir.path("scenarios");
    let profiles_dir = dir.path("profiles");
    fs::create_dir_all(&scenarios_dir).unwrap();
    fs::create_dir_all(&profiles_dir).unwrap();

    fs::write(profiles_dir.join("direct.json"), direct_profile_json()).unwrap();
    fs::write(profiles_dir.join("tor.json"), tor_profile_json()).unwrap();

    // Focused Scenario A: Opening Speed only (leaves Stage 2 dimensions not_yet_active).
    let open_scenario = r#"{
  "schema_version": 1,
  "name": "s2-open",
  "suite": "pr_smoke",
  "seed_set_id": "stage2-e2e-v1",
  "seeds": [2000, 2001, 2002],
  "windows": { "warmup_ms": 200, "measurement_ms": 8000, "read_timeout_ms": 3000 },
  "hosts": {
    "count": 3,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 1 },
      { "cohort": "broadband", "count": 2 }
    ],
    "cache_policy": "disabled",
    "peer_order": "configured",
    "request_timeout_ms": 2500
  },
  "collection": {
    "books": [{ "title": "Archive", "page_count": 3, "page_bytes": 1024 }],
    "publisher_hosts": [0]
  },
  "workload": {
    "requests": [
      { "at_ms": 200, "reader_host": 1, "book": "Archive", "page": 1 },
      { "at_ms": 1500, "reader_host": 2, "book": "Archive", "page": 2 }
    ]
  }
}"#;

    // Focused Scenario B: Durability + Hosting Cost + Edit Cost (no reads -> opening_speed not_yet_active).
    let stage2_scenario = r#"{
  "schema_version": 1,
  "name": "s2-edits-and-departures",
  "suite": "pr_smoke",
  "seed_set_id": "stage2-e2e-v1",
  "seeds": [2000, 2001, 2002],
  "windows": { "warmup_ms": 15000, "measurement_ms": 100000, "read_timeout_ms": 6000 },
  "hosts": {
    "count": 5,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 2 },
      { "cohort": "broadband", "count": 3 }
    ],
    "peer_order": "seeded_shuffle",
    "request_timeout_ms": 5000,
    "max_retries_per_peer": 1
  },
  "dag": {
    "depth": 2,
    "fan_out": 2,
    "leaf_bytes": 2048,
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "replication": {
    "k_target": 3,
    "reconcile_interval_ms": 2000,
    "initial_jitter_max_ms": 300,
    "wake_jitter_max_ms": 150,
    "warmup_convergence_ms": 15000
  },
  "edits": [
    {
      "at_ms": 18000,
      "convergence_deadline_ms": 25000,
      "editor_host": 0,
      "leaf_index": 0,
      "mutation": "in_place"
    },
    {
      "at_ms": 45000,
      "convergence_deadline_ms": 25000,
      "editor_host": 0,
      "subtree_prefix": [0],
      "mutation": "prepend_insert",
      "insert_bytes": 32
    }
  ],
  "departures": [
    {
      "at_ms": 75000,
      "repair_horizon_ms": 35000,
      "hosts": [1]
    }
  ]
}"#;

    fs::write(scenarios_dir.join("s2-open.json"), open_scenario).unwrap();
    fs::write(
        scenarios_dir.join("s2-edits-and-departures.json"),
        stage2_scenario,
    )
    .unwrap();

    let baseline_path = dir.path("stage2-baseline.json");
    let smoke_res = run_cli(&[
        "smoke",
        "--scenarios-dir",
        scenarios_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--output",
        baseline_path.to_str().unwrap(),
    ]);
    assert!(
        smoke_res.status.success(),
        "Stage 2 multi-scenario smoke failed:\nstderr={}",
        String::from_utf8_lossy(&smoke_res.stderr)
    );

    let baseline_raw = fs::read_to_string(&baseline_path).unwrap();
    let baseline_parsed = TestJson::parse_and_assert_canonical_key_order(&baseline_raw);

    // Verify Dimension 4 (Edit Cost) canonical JSON on s2-edits-and-departures.
    let s2_direct_dims = baseline_parsed.obj()["scenarios"].obj()["s2-edits-and-departures"].obj()
        ["direct"]
        .obj()["dimensions"]
        .obj();
    assert_eq!(
        s2_direct_dims["opening_speed"].obj()["status"].as_str(),
        "not_yet_active"
    );
    let ec = s2_direct_dims["edit_cost"].obj();
    assert_eq!(ec["status"].as_str(), "active");
    assert!(ec["edit_converged"].as_bool());
    let ec_m = ec["metrics"].obj();
    assert_eq!(
        ec_m["shards_changed_per_edit_p50"].obj()["unit"].as_str(),
        "objects_pre_sharding"
    );
    // Edit 0 (leaf 0) -> 3 objects; Edit 1 (subtree [0], 2 leaves) -> 4 objects.
    // Nearest-rank across 2 edits: p50 = 3, p95 = 4 (never summed to 7!).
    assert_eq!(
        ec_m["shards_changed_per_edit_p50"].obj()["median"].as_u64(),
        3
    );
    assert_eq!(
        ec_m["shards_changed_per_edit_p95"].obj()["median"].as_u64(),
        4
    );
    assert!(ec_m["bytes_sent_per_edit_p50"].obj()["median"].as_u64() > 0);
    assert!(ec_m["edit_propagation_time_p50_s"].obj()["median"].as_f64() > 0.0);
    assert_eq!(
        ec["diagnostics"].obj()["per_seed_edits"].arr()[0]
            .arr()
            .len(),
        2
    );

    let thresholds_json = r#"{
  "active_stage": 2,
  "bootstrap_resamples": 1000,
  "bootstrap_seed": 20261223,
  "dimensions": {
    "attack_survival": { "stage": 3, "status": "not_yet_active" },
    "durability": { "stage": 2, "status": "active" },
    "ease_of_use": { "stage": 4, "status": "not_yet_active" },
    "edit_cost": { "stage": 2, "status": "active" },
    "fairness": { "stage": 3, "status": "not_yet_active" },
    "hosting_cost": { "stage": 2, "status": "active" },
    "opening_speed": { "stage": 1, "status": "active" },
    "privacy": { "stage": 3, "status": "not_yet_active" }
  },
  "safety_invariants": {
    "corrupt_accepted_count_max": 0,
    "pinned_eviction_count_max": 0,
    "require_trace_determinism": true,
    "storage_budget_violations_max": 0
  },
  "scenarios": {
    "s2-edits-and-departures": {
      "direct": {
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
          "recovery_time_s": { "direction": "lower_is_better", "floor": 15.0, "target": 5.0, "unit": "s" },
          "time_below_k2_s": { "direction": "lower_is_better", "floor": 15.0, "target": 2.0, "unit": "s" }
        },
        "edit_cost": {
          "bytes_sent_per_edit_p50": { "direction": "lower_is_better", "floor": 200000.0, "target": 10000.0, "unit": "bytes" },
          "bytes_sent_per_edit_p95": { "direction": "lower_is_better", "floor": 250000.0, "target": 15000.0, "unit": "bytes" },
          "edit_propagation_time_p50_s": { "direction": "lower_is_better", "floor": 10.0, "target": 2.0, "unit": "s" },
          "edit_propagation_time_p95_s": { "direction": "lower_is_better", "floor": 10.0, "target": 4.0, "unit": "s" },
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "target": 3.0, "unit": "objects_pre_sharding" },
          "shards_changed_per_edit_p95": { "direction": "lower_is_better", "floor": 8.0, "target": 4.0, "unit": "objects_pre_sharding" }
        },
        "hosting_cost": {
          "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 20.0, "target": 3.5, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 100.0, "target": 5.0, "unit": "GB/GB" }
        }
      },
      "tor": {
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
          "recovery_time_s": { "direction": "lower_is_better", "floor": 35.0, "target": 5.0, "unit": "s" },
          "time_below_k2_s": { "direction": "lower_is_better", "floor": 35.0, "target": 2.0, "unit": "s" }
        },
        "edit_cost": {
          "bytes_sent_per_edit_p50": { "direction": "lower_is_better", "floor": 200000.0, "target": 10000.0, "unit": "bytes" },
          "bytes_sent_per_edit_p95": { "direction": "lower_is_better", "floor": 250000.0, "target": 15000.0, "unit": "bytes" },
          "edit_propagation_time_p50_s": { "direction": "lower_is_better", "floor": 25.0, "target": 2.0, "unit": "s" },
          "edit_propagation_time_p95_s": { "direction": "lower_is_better", "floor": 25.0, "target": 4.0, "unit": "s" },
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "target": 3.0, "unit": "objects_pre_sharding" },
          "shards_changed_per_edit_p95": { "direction": "lower_is_better", "floor": 8.0, "target": 4.0, "unit": "objects_pre_sharding" }
        },
        "hosting_cost": {
          "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 20.0, "target": 3.5, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 100.0, "target": 5.0, "unit": "GB/GB" }
        }
      }
    },
    "s2-open": {
      "direct": {
        "opening_speed": {
          "read_bandwidth_amplification": { "direction": "lower_is_better", "floor": 5.0, "target": 1.2, "unit": "ratio" },
          "read_success_rate": { "direction": "higher_is_better", "floor": 0.95, "target": 1.0, "unit": "rate", "worst_seed_floor": 0.9 },
          "ttfp_p50_ms": { "direction": "lower_is_better", "floor": 1000.0, "target": 100.0, "unit": "ms" },
          "ttfp_p95_ms": { "direction": "lower_is_better", "floor": 2000.0, "target": 300.0, "unit": "ms" }
        }
      },
      "tor": {
        "opening_speed": {
          "read_bandwidth_amplification": { "direction": "lower_is_better", "floor": 5.0, "target": 1.2, "unit": "ratio" },
          "read_success_rate": { "direction": "higher_is_better", "floor": 0.95, "target": 1.0, "unit": "rate", "worst_seed_floor": 0.9 },
          "ttfp_p50_ms": { "direction": "lower_is_better", "floor": 10000.0, "target": 1200.0, "unit": "ms" },
          "ttfp_p95_ms": { "direction": "lower_is_better", "floor": 20000.0, "target": 2500.0, "unit": "ms" }
        }
      }
    }
  },
  "schema_version": 1
}"#;
    let thresholds_path = dir.write_file("stage2-thresholds.json", thresholds_json);
    let md_path = dir.path("stage2-compare.md");
    let json_cmp_path = dir.path("stage2-compare.json");

    // 1. Matching Stage 2 suite passes compare cleanly and emits canonical JSON & Markdown.
    let cmp_ok = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        baseline_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
        "--markdown-out",
        md_path.to_str().unwrap(),
        "--json-out",
        json_cmp_path.to_str().unwrap(),
    ]);
    assert_compare_succeeded("Stage 2 compare failed", &cmp_ok);
    let md = fs::read_to_string(&md_path).unwrap();
    assert!(md.contains("## Collective Scorecard Comparison (Stage 2)"));
    assert!(md.contains("**Opening:**"));
    assert!(md.contains("**Durability:**"));
    assert!(md.contains("**Hosting:**"));
    assert!(md.contains("**Edit:**"));
    assert!(md.contains("`fairness` (Stage 3)"));

    let cmp_json = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&json_cmp_path).unwrap(),
    );
    assert!(cmp_json.obj()["passed"].as_bool());
    assert_eq!(cmp_json.obj()["active_stage"].as_u64(), 2);
    // s2-open: 2 profiles * 4 metrics = 8; s2-edits-and-departures: 2 profiles * (3 + 2 + 6) = 22 -> 30 total.
    assert_eq!(cmp_json.obj()["metric_rows"].arr().len(), 30);

    // 2. Incompatible unit (`objects_pre_sharding` -> `shards`) fails compare non-zero.
    let shards_cand_raw = baseline_raw.replacen(
        "\"unit\": \"objects_pre_sharding\"",
        "\"unit\": \"shards\"",
        1,
    );
    assert_ne!(shards_cand_raw, baseline_raw);
    let shards_cand_path = dir.write_file("stage2-shards-cand.json", &shards_cand_raw);
    let unit_fail = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        shards_cand_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
    ]);
    assert!(!unit_fail.status.success());
    assert!(
        String::from_utf8_lossy(&unit_fail.stderr).contains("incompatible metric units"),
        "expected incompatible unit error on stderr, got: {}",
        String::from_utf8_lossy(&unit_fail.stderr)
    );

    // 3. Unconverged edit scenario (`convergence_deadline_ms: 1`, `announce: false`)
    //    produces `edit_converged: false`, null propagation & bytes_sent percentiles,
    //    and causes `compare` to fail all 6 Edit Cost floors non-zero.
    let unconverged_scenario = stage2_scenario
        .replace(
            "\"convergence_deadline_ms\": 25000,\n      \"editor_host\": 0,\n      \"subtree_prefix\": [0],",
            "\"convergence_deadline_ms\": 1,\n      \"editor_host\": 0,\n      \"subtree_prefix\": [0],\n      \"announce\": false,",
        );
    assert_ne!(unconverged_scenario, stage2_scenario);
    let unconverged_dir = dir.path("scenarios-unconverged");
    fs::create_dir_all(&unconverged_dir).unwrap();
    fs::write(unconverged_dir.join("s2-open.json"), open_scenario).unwrap();
    fs::write(
        unconverged_dir.join("s2-edits-and-departures.json"),
        &unconverged_scenario,
    )
    .unwrap();
    let unconv_cand_path = dir.path("stage2-unconverged-cand.json");
    let unconv_smoke = run_cli(&[
        "smoke",
        "--scenarios-dir",
        unconverged_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--output",
        unconv_cand_path.to_str().unwrap(),
    ]);
    assert!(
        unconv_smoke.status.success(),
        "unconverged smoke failed:\nstderr={}",
        String::from_utf8_lossy(&unconv_smoke.stderr)
    );
    let unconv_parsed = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&unconv_cand_path).unwrap(),
    );
    let unconv_ec = unconv_parsed.obj()["scenarios"].obj()["s2-edits-and-departures"].obj()
        ["direct"]
        .obj()["dimensions"]
        .obj()["edit_cost"]
        .obj();
    assert!(!unconv_ec["edit_converged"].as_bool());
    assert!(unconv_ec["metrics"].obj()["edit_propagation_time_p50_s"].obj()["median"].is_null());
    assert!(unconv_ec["metrics"].obj()["edit_propagation_time_p95_s"].obj()["median"].is_null());
    assert!(unconv_ec["metrics"].obj()["bytes_sent_per_edit_p50"].obj()["median"].is_null());
    // Committed objects_changed across both edits stays preserved without inventing zeros.
    assert_eq!(
        unconv_ec["metrics"].obj()["shards_changed_per_edit_p50"].obj()["median"].as_u64(),
        3
    );

    let unconv_cmp = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        unconv_cand_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
        "--allow-rebaseline-audit",
    ]);
    assert!(!unconv_cmp.status.success());
    let unconv_stderr = String::from_utf8_lossy(&unconv_cmp.stderr);
    assert!(
        unconv_stderr.contains("edit_converged is false")
            && unconv_stderr.contains("shards_changed_per_edit_p50"),
        "expected edit_converged failure across all edit_cost floors:\n{unconv_stderr}"
    );
}

#[test]
fn stage2_shared_dag_separate_process_determinism_and_invalid_sharing_rejection() {
    let dir = TempTestDir::new("stage2-shared-dag-e2e");
    let profile_path = dir.write_file("direct.json", direct_profile_json());

    let shared_scenario = r#"{
  "schema_version": 1,
  "name": "stage2-shared-dag-e2e",
  "windows": {
    "warmup_ms": 4000,
    "measurement_ms": 22000,
    "read_timeout_ms": 3000
  },
  "hosts": {
    "count": 5,
    "storage_budget_bytes": 10485760,
    "peer_order": "seeded_shuffle",
    "request_timeout_ms": 1500,
    "max_retries_per_peer": 1
  },
  "dag": {
    "depth": 3,
    "fan_out": 4,
    "leaf_count": 32,
    "min_leaf_bytes": 4096,
    "max_leaf_bytes": 8192,
    "publish_mode": "keyed_envelope",
    "pin_published_roots": true,
    "publisher_hosts": [0],
    "sharing": {
      "shared_subtrees": [
        { "source": [0, 1], "targets": [[1, 0]] }
      ],
      "shared_leaves": [
        { "source": 0, "targets": [28] }
      ],
      "subtree_share_bps": 2500,
      "subtree_depth": 2,
      "leaf_share_bps": 5000,
      "max_fan_in": 4
    }
  },
  "replication": {
    "k_target": 3,
    "reconcile_interval_ms": 1200,
    "initial_jitter_max_ms": 300,
    "wake_jitter_max_ms": 100,
    "warmup_convergence_ms": 4000
  },
  "edits": [
    {
      "at_ms": 6000,
      "convergence_deadline_ms": 6000,
      "editor_host": 0,
      "leaf_index": 0,
      "mutation": "in_place"
    }
  ],
  "edition_retirements": [
    {
      "at_ms": 13000,
      "edition": 0,
      "mode": "collect_unreferenced",
      "grace_period_ms": 0
    }
  ],
  "departures": [
    {
      "at_ms": 15000,
      "repair_horizon_ms": 10000,
      "hosts": [0]
    }
  ]
}"#;
    let scenario_path = dir.write_file("shared-dag.json", shared_scenario);
    let out1 = dir.path("shared-proc1.json");
    let out2 = dir.path("shared-proc2.json");

    let proc1 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        profile_path.to_str().unwrap(),
        "--seeds",
        "8242",
        "--output",
        out1.to_str().unwrap(),
    ]);
    let proc2 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        profile_path.to_str().unwrap(),
        "--seeds",
        "8242",
        "--output",
        out2.to_str().unwrap(),
    ]);
    assert!(
        proc1.status.success(),
        "shared DAG proc1 failed:\nstderr={}",
        String::from_utf8_lossy(&proc1.stderr)
    );
    assert!(proc2.status.success());

    let raw1 = fs::read_to_string(&out1).expect("read out1");
    let raw2 = fs::read_to_string(&out2).expect("read out2");
    assert_eq!(
        raw1, raw2,
        "separate OS processes must produce bit-identical canonical JSON for shared DAGs"
    );

    let parsed = TestJson::parse_and_assert_canonical_key_order(&raw1);
    let dims = parsed.obj()["scenarios"].obj()["stage2-shared-dag-e2e"].obj()["direct"].obj()
        ["dimensions"]
        .obj();
    assert_eq!(
        dims["durability"].obj()["metrics"].obj()["data_loss_fraction"].obj()["median"].as_f64(),
        0.0
    );
    assert!(dims["durability"].obj()["recovery_completed"].as_bool());
    // Physical deduplication keeps time-weighted storage_gb_per_useful_gb well below k_target (3.0).
    let storage_ratio = dims["hosting_cost"].obj()["metrics"].obj()["storage_gb_per_useful_gb"]
        .obj()["median"]
        .as_f64();
    assert!(
        storage_ratio > 0.0 && storage_ratio < 2.2,
        "expected shared DAG deduplication to hold storage_gb_per_useful_gb < 2.2 at k_target=3, got {storage_ratio}"
    );

    // Invalid sharing manifest fails explicitly with non-zero exit code.
    let bad_scenario = r#"{
  "schema_version": 1,
  "name": "bad-sharing-e2e",
  "windows": { "warmup_ms": 1000, "measurement_ms": 5000 },
  "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
  "dag": {
    "depth": 2,
    "fan_out": 2,
    "leaf_bytes": 1024,
    "sharing": {
      "shared_leaves": [{ "source": 0, "targets": [1] }]
    }
  },
  "replication": { "enabled": false, "k_target": 2 }
}"#;
    let bad_path = dir.write_file("bad-sharing.json", bad_scenario);
    let bad_res = run_cli(&[
        "run",
        "--scenario",
        bad_path.to_str().unwrap(),
        "--profile",
        profile_path.to_str().unwrap(),
        "--seeds",
        "8242",
    ]);
    assert!(!bad_res.status.success());
    assert!(
        String::from_utf8_lossy(&bad_res.stderr).contains("distinct parent branches"),
        "expected explicit sharing validation error on stderr, got: {}",
        String::from_utf8_lossy(&bad_res.stderr)
    );
}

#[test]
fn committed_full_adr_scenarios_statically_validate_schema_coverage_and_pairing() {
    let root = repo_root();
    let full_dir = root.join("scenarios/full");
    let profiles_dir = root.join("scenarios/profiles");
    assert!(
        full_dir.join("README.md").is_file(),
        "scenarios/full/README.md must exist"
    );

    let mut profile_cohorts: BTreeMap<&str, BTreeMap<String, ()>> = BTreeMap::new();
    for prof in ["direct", "tor", "dual"] {
        let path = profiles_dir.join(format!("{prof}.json"));
        let raw = fs::read_to_string(&path).expect("read committed profile");
        let parsed = TestJson::parse_and_assert_canonical_key_order(&raw);
        let cohorts = parsed.obj()["cohorts"]
            .obj()
            .keys()
            .map(|k| (k.clone(), ()))
            .collect();
        profile_cohorts.insert(prof, cohorts);
    }

    let mut paths: Vec<PathBuf> = fs::read_dir(&full_dir)
        .expect("read scenarios/full")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|ext| ext == "json"))
        .collect();
    paths.sort();
    assert!(
        (4..=6).contains(&paths.len()),
        "expected lean 4..=6 Full ADR scenarios, found {}",
        paths.len()
    );

    let expected_seeds: Vec<u64> = (10_000..=10_019).collect();
    let mut manifests: BTreeMap<String, TestJson> = BTreeMap::new();
    let (mut d1, mut d2, mut d3, mut d4) = (false, false, false, false);
    let (mut diamonds, mut leaves_4k, mut in_place, mut prepend) = (false, false, false, false);
    let (mut dep_30pct_pub, mut diurnal_daily, mut correlated_waves) = (false, false, false);

    for path in &paths {
        let raw = fs::read_to_string(path).expect("read full scenario manifest");
        let parsed = TestJson::parse_and_assert_canonical_key_order(&raw);
        let obj = parsed.obj();
        let name = obj["name"].as_str().to_owned();
        assert_eq!(obj["schema_version"].as_u64(), 1, "{name}: schema_version");
        assert_eq!(obj["suite"].as_str(), "full_adr", "{name}: suite");
        assert_eq!(
            obj["seed_set_id"].as_str(),
            "full-adr-v1",
            "{name}: seed_set_id"
        );
        let seeds: Vec<u64> = obj["seeds"].arr().iter().map(TestJson::as_u64).collect();
        assert_eq!(seeds, expected_seeds, "{name}: seeds must be 10000..=10019");
        assert!(
            !obj["sources"].arr().is_empty() && !obj["description"].as_str().trim().is_empty(),
            "{name}: requires non-empty sources and description"
        );

        let hosts = obj["hosts"].obj();
        let count = hosts["count"].as_u64();
        assert!(
            (100..=250).contains(&count),
            "{name}: hosts.count={count} outside 100..=250"
        );
        let mut cohort_sum = 0u64;
        for c in hosts["cohorts"].arr() {
            let cname = c.obj()["cohort"].as_str();
            cohort_sum += c.obj()["count"].as_u64();
            for (prof, cmap) in &profile_cohorts {
                assert!(
                    cmap.contains_key(cname),
                    "{name}: cohort '{cname}' incompatible with profile '{prof}'"
                );
            }
        }
        assert_eq!(cohort_sum, count, "{name}: cohort counts must match count");

        if obj.contains_key("workload") {
            d1 = true;
        }
        if let Some(dag) = obj.get("dag").map(TestJson::obj) {
            d3 = true;
            if dag.get("leaf_bytes").map(TestJson::as_u64) == Some(4096) {
                leaves_4k = true;
            }
            if let Some(sh) = dag.get("sharing").map(TestJson::obj)
                && sh.contains_key("shared_subtrees")
                && sh.contains_key("shared_leaves")
                && sh["subtree_share_bps"].as_u64() > 0
                && sh["leaf_share_bps"].as_u64() > 0
            {
                diamonds = true;
            }
        }
        if let Some(edits) = obj.get("edits").map(TestJson::arr) {
            d4 |= !edits.is_empty();
            for e in edits {
                match e.obj().get("mutation").map(TestJson::as_str) {
                    None | Some("in_place") => in_place = true,
                    Some("prepend_insert") => prepend = true,
                    _ => {}
                }
            }
        }
        if let Some(deps) = obj.get("departures").map(TestJson::arr) {
            d2 |= !deps.is_empty();
            let mut explicit_with_pub = false;
            for dep in deps {
                let dobj = dep.obj();
                if dobj.get("fraction_bps").map(TestJson::as_u64) == Some(3000)
                    && dobj
                        .get("include_original_publisher")
                        .is_some_and(TestJson::as_bool)
                {
                    dep_30pct_pub = true;
                }
                if let Some(hl) = dobj.get("hosts").map(TestJson::arr)
                    && hl.iter().any(|h| h.as_u64() == 0)
                {
                    explicit_with_pub = true;
                }
            }
            if explicit_with_pub && deps.len() >= 2 && obj.contains_key("sleep_outages") {
                correlated_waves = true;
            }
        }
        if let Some(sleeps) = obj.get("sleep_outages").map(TestJson::arr)
            && sleeps
                .iter()
                .any(|s| s.obj().contains_key("repeat_interval_ms"))
            && obj["windows"].obj()["measurement_ms"].as_u64() >= 21_600_000
        {
            diurnal_daily = true;
        }
        manifests.insert(name, parsed);
    }

    assert!(
        d1 && d2 && d3 && d4,
        "suite must cover Dimensions 1-4 (d1={d1}, d2={d2}, d3={d3}, d4={d4})"
    );
    assert!(
        diamonds
            && leaves_4k
            && in_place
            && prepend
            && dep_30pct_pub
            && diurnal_daily
            && correlated_waves,
        "missing required Stage 2 workload coverage"
    );

    // Matched tight-budget retirement pair must be identical except name, description, and mode.
    let unpin = manifests["full-retire-unpin-only"].obj();
    let collect = manifests["full-retire-collect-unreferenced"].obj();
    assert_eq!(unpin.len(), collect.len());
    for (k, uv) in unpin {
        if k == "name" || k == "description" || k == "edition_retirements" {
            continue;
        }
        assert_eq!(uv, &collect[k], "matched retirement key '{k}' must match");
    }
    assert!(unpin["replication"].obj()["discover_roots_from_peers"].as_bool());
    let u_rets = unpin["edition_retirements"].arr();
    let c_rets = collect["edition_retirements"].arr();
    assert_eq!(u_rets.len(), c_rets.len());
    assert!(!u_rets.is_empty());
    for (u, c) in u_rets.iter().zip(c_rets.iter()) {
        let (uo, co) = (u.obj(), c.obj());
        assert_eq!(uo.len(), co.len(), "matched retirement fields must match");
        assert_eq!(uo["mode"].as_str(), "unpin_only");
        assert_eq!(co["mode"].as_str(), "collect_unreferenced");
        assert!(uo["grace_period_ms"].as_u64() > 0 && uo["untrack_root"].as_bool());
        for (rk, rv) in uo {
            if rk != "mode" {
                assert_eq!(rv, &co[rk], "matched retirement field '{rk}' must match");
            }
        }
    }
}

#[test]
fn committed_full_adr_matched_retirement_sample_runs_direct_tor_dual_deterministically() {
    let root = repo_root();
    let dir = TempTestDir::new("full-adr-matched-retirement-sample");
    let out_path = dir.path("full-sample.json");

    let jobs = std::thread::available_parallelism()
        .map_or(4, |n| n.get().clamp(2, 8))
        .to_string();
    let res = run_cli(&[
        "full",
        "--scenarios-dir",
        root.join("scenarios/full").to_str().unwrap(),
        "--profiles-dir",
        root.join("scenarios/profiles").to_str().unwrap(),
        "--scenario",
        "full-retire-unpin-only",
        "--scenario",
        "full-retire-collect-unreferenced",
        "--seeds",
        "10000",
        "--jobs",
        &jobs,
        "--output",
        out_path.to_str().unwrap(),
    ]);
    assert!(
        res.status.success(),
        "bounded full sample failed:\nstderr={}",
        String::from_utf8_lossy(&res.stderr)
    );

    let parsed =
        TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(&out_path).unwrap());
    let prov = parsed.obj()["provenance"].obj();
    assert_eq!(prov["suite"].as_str(), "full_adr");
    assert_eq!(prov["seed_set_id"].as_str(), "full-adr-v1");

    let scenarios = parsed.obj()["scenarios"].obj();
    let unpin_profs = scenarios["full-retire-unpin-only"].obj();
    let collect_profs = scenarios["full-retire-collect-unreferenced"].obj();
    assert_eq!(unpin_profs.len(), 3);
    assert_eq!(collect_profs.len(), 3);

    let mut direct_ttfp_p50_ns = 0u64;
    let mut tor_ttfp_p50_ns = 0u64;

    for prof in ["direct", "tor", "dual"] {
        let u_entry = unpin_profs[prof].obj();
        let c_entry = collect_profs[prof].obj();
        for (label, entry) in [("unpin", u_entry), ("collect", c_entry)] {
            let safety = entry["safety_invariants"].obj();
            assert!(safety["all_passed"].as_bool(), "{label}/{prof} safety");
            assert!(
                safety["duplicate_seed_trace_check"].obj()["all_passed"].as_bool(),
                "{label}/{prof} duplicate-seed determinism"
            );
            let dims = entry["dimensions"].obj();
            let os = dims["opening_speed"].obj()["metrics"].obj();
            assert_eq!(
                os["read_success_rate"].obj()["median"].as_f64(),
                1.0,
                "{label}/{prof} post-retirement shared & edited reads must succeed 100%"
            );
            assert!(!os["ttfp_p95_ms"].obj()["censored"].as_bool());
            assert!(dims["edit_cost"].obj()["edit_converged"].as_bool());
            assert!(
                dims["hosting_cost"].obj()["metrics"].obj()["storage_gb_per_useful_gb"].obj()
                    ["median"]
                    .as_f64()
                    > 0.0
            );
        }

        let p50_ns =
            c_entry["dimensions"].obj()["opening_speed"].obj()["metrics"].obj()["ttfp_p50_ms"]
                .obj()["median_ns"]
                .as_u64();
        if prof == "direct" {
            direct_ttfp_p50_ns = p50_ns;
        } else if prof == "tor" {
            tor_ttfp_p50_ns = p50_ns;
        }

        let u_ret = u_entry["dimensions"].obj()["hosting_cost"].obj()["diagnostics"].obj()
            ["edition_retirements"]
            .obj();
        let c_ret = c_entry["dimensions"].obj()["hosting_cost"].obj()["diagnostics"].obj()
            ["edition_retirements"]
            .obj();
        let u_reclaimed = u_ret["total_bytes_reclaimed"].obj()["median"].as_u64();
        let u_orphaned = u_ret["total_remaining_orphaned_bytes"].obj()["median"].as_u64();
        let c_reclaimed = c_ret["total_bytes_reclaimed"].obj()["median"].as_u64();
        let c_orphaned = c_ret["total_remaining_orphaned_bytes"].obj()["median"].as_u64();
        assert_eq!(u_reclaimed, 0);
        assert!(u_orphaned > 0);
        assert_eq!(c_reclaimed, u_orphaned);
        assert_eq!(c_orphaned, 0);
        assert!(c_ret["total_objects_deleted"].obj()["median"].as_u64() > 0);

        let u_pg = u_ret["post_grace_storage_gb_per_useful_gb"].obj();
        let c_pg = c_ret["post_grace_storage_gb_per_useful_gb"].obj();
        assert_eq!(
            u_pg["per_seed_byte_ns"].arr()[0].arr()[1].as_u128(),
            c_pg["per_seed_byte_ns"].arr()[0].arr()[1].as_u128(),
            "{prof}: matched post-grace U_corpus denominator must match"
        );
        assert!(
            c_pg["median"].as_f64() < u_pg["median"].as_f64(),
            "{prof}: collect_unreferenced post-grace storage must be strictly lower than unpin_only"
        );
    }

    assert!(
        tor_ttfp_p50_ns > direct_ttfp_p50_ns,
        "Tor p50 ({tor_ttfp_p50_ns}ns) must exceed direct p50 ({direct_ttfp_p50_ns}ns)"
    );
}

#[test]
fn committed_stage2_smoke_scenario_runs_deterministically_across_direct_and_tor() {
    let root = repo_root();
    let scenario_path = root.join("scenarios/smoke/stage2-edits-and-departures.json");
    let raw_manifest = fs::read_to_string(&scenario_path).expect("read stage2 smoke manifest");
    let manifest = TestJson::parse_and_assert_canonical_key_order(&raw_manifest);
    let mobj = manifest.obj();
    assert_eq!(mobj["schema_version"].as_u64(), 1);
    assert_eq!(mobj["name"].as_str(), "stage2-edits-and-departures");
    assert_eq!(mobj["suite"].as_str(), "pr_smoke");
    assert_eq!(mobj["seed_set_id"].as_str(), "pr-smoke-v1");
    assert!(!mobj["sources"].arr().is_empty());
    let seeds: Vec<u64> = mobj["seeds"].arr().iter().map(TestJson::as_u64).collect();
    assert_eq!(seeds, vec![1000, 1001, 1002, 1003, 1004]);
    assert!((20..=40).contains(&mobj["hosts"].obj()["count"].as_u64()));
    let cohorts: Vec<&str> = mobj["hosts"].obj()["cohorts"]
        .arr()
        .iter()
        .map(|c| c.obj()["cohort"].as_str())
        .collect();
    for req in ["fiber", "broadband", "nat_broadband", "mobile"] {
        assert!(cohorts.contains(&req), "missing cohort {req}");
    }

    let dir = TempTestDir::new("stage2-smoke-committed");
    let scenario_sha = sha256_hex_file(&scenario_path);
    let mut ttfp_p50_by_profile = BTreeMap::new();

    for profile_name in ["direct", "tor"] {
        let profile_path = root.join(format!("scenarios/profiles/{profile_name}.json"));
        let outputs = [
            dir.path(&format!("{profile_name}-1.json")),
            dir.path(&format!("{profile_name}-2.json")),
        ];
        for out_path in &outputs {
            let res = run_cli(&[
                "run",
                "--scenario",
                scenario_path.to_str().unwrap(),
                "--profile",
                profile_path.to_str().unwrap(),
                "--seeds",
                "1000",
                "--output",
                out_path.to_str().unwrap(),
            ]);
            assert!(
                res.status.success(),
                "stage2 {profile_name} failed:\n{}",
                String::from_utf8_lossy(&res.stderr)
            );
        }
        let raw1 = fs::read_to_string(&outputs[0]).expect("read run1");
        assert_eq!(
            raw1,
            fs::read_to_string(&outputs[1]).expect("read run2"),
            "separate-process {profile_name} runs diverged on seed 1000"
        );

        let parsed = TestJson::parse_and_assert_canonical_key_order(&raw1);
        let prov = parsed.obj()["provenance"].obj();
        assert_eq!(prov["scenario_manifest_sha256"].as_str(), scenario_sha);
        assert_eq!(
            prov["link_profile_sha256"].as_str(),
            sha256_hex_file(&profile_path)
        );

        let entry = parsed.obj()["scenarios"].obj()["stage2-edits-and-departures"].obj()
            [profile_name]
            .obj();
        let safety = entry["safety_invariants"].obj();
        assert!(safety["all_passed"].as_bool());
        for inv in [
            "corrupt_accepted_count",
            "storage_budget_violations",
            "pinned_eviction_count",
        ] {
            assert_eq!(safety[inv].obj()["total"].as_u64(), 0, "{inv} violated");
        }

        let dims = entry["dimensions"].obj();
        for active in ["opening_speed", "durability", "hosting_cost", "edit_cost"] {
            assert_eq!(dims[active].obj()["status"].as_str(), "active");
        }
        for inactive in ["fairness", "attack_survival", "privacy", "ease_of_use"] {
            assert_eq!(dims[inactive].obj()["status"].as_str(), "not_yet_active");
        }

        let osm = dims["opening_speed"].obj()["metrics"].obj();
        let (rsr, p50, p95, amp) = (
            osm["read_success_rate"].obj()["median"].as_f64(),
            osm["ttfp_p50_ms"].obj()["median"].as_f64(),
            osm["ttfp_p95_ms"].obj()["median"].as_f64(),
            osm["read_bandwidth_amplification"].obj()["median"].as_f64(),
        );
        assert!(rsr.is_finite() && rsr > 0.9 && rsr <= 1.0 && amp.is_finite() && amp >= 1.0);
        assert!(p50.is_finite() && p50 > 0.0 && p95.is_finite() && p95 >= p50);
        assert!(
            !osm["ttfp_p50_ms"].obj()["censored"].as_bool()
                && !osm["ttfp_p95_ms"].obj()["censored"].as_bool()
        );
        ttfp_p50_by_profile.insert(profile_name, p50);

        let dur = dims["durability"].obj();
        let durm = dur["metrics"].obj();
        assert!(dur["recovery_completed"].as_bool() && dur["recovery_scope"].as_str() == "full");
        assert_eq!(durm["data_loss_fraction"].obj()["median"].as_f64(), 0.0);
        let rec_s = durm["recovery_time_s"].obj()["median"].as_f64();
        let k2_s = durm["time_below_k2_s"].obj()["median"].as_f64();
        assert!(rec_s.is_finite() && rec_s >= 0.0 && k2_s.is_finite() && k2_s >= 0.0);
        assert!(
            dur["diagnostics"].obj()["departed_original_publisher_per_seed"].arr()[0].as_bool()
        );

        let hc = dims["hosting_cost"].obj();
        let hcm = hc["metrics"].obj();
        let storage_gb = hcm["storage_gb_per_useful_gb"].obj()["median"].as_f64();
        let traffic_gb = hcm["traffic_gb_per_useful_gb"].obj()["median"].as_f64();
        let ctrl = hc["diagnostics"].obj()["control_traffic_fraction"].obj()["median"].as_f64();
        assert!(
            storage_gb.is_finite()
                && storage_gb >= 1.0
                && traffic_gb.is_finite()
                && traffic_gb > 0.0
        );
        assert!(ctrl.is_finite() && ctrl > 0.0 && ctrl < 1.0);

        let ec = dims["edit_cost"].obj();
        let ecm = ec["metrics"].obj();
        assert!(ec["edit_converged"].as_bool());
        assert_eq!(
            ecm["shards_changed_per_edit_p50"].obj()["unit"].as_str(),
            "objects_pre_sharding"
        );
        let c50 = ecm["shards_changed_per_edit_p50"].obj()["median"].as_u64();
        let c95 = ecm["shards_changed_per_edit_p95"].obj()["median"].as_u64();
        let b50 = ecm["bytes_sent_per_edit_p50"].obj()["median"].as_u64();
        let b95 = ecm["bytes_sent_per_edit_p95"].obj()["median"].as_u64();
        let t50 = ecm["edit_propagation_time_p50_s"].obj()["median"].as_f64();
        let t95 = ecm["edit_propagation_time_p95_s"].obj()["median"].as_f64();
        assert!(c50 >= 1 && c95 >= c50 && b50 > 0 && b95 >= b50);
        assert!(t50.is_finite() && t50 > 0.0 && t95.is_finite() && t95 >= t50);
    }

    assert!(ttfp_p50_by_profile["tor"] > ttfp_p50_by_profile["direct"]);
}

fn discover_committed_json_files(dir: &Path) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = fs::read_dir(dir)
        .expect("read scenario dir")
        .map(|entry| entry.expect("dir entry").path())
        .filter(|p| p.is_file() && p.extension().and_then(|e| e.to_str()) == Some("json"))
        .collect();
    paths.sort();
    paths
}

#[test]
fn holdout_manifests_static_validation_and_isolation() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let holdout_dir = repo_root.join("scenarios/holdout");
    let profiles_dir = repo_root.join("scenarios/profiles");
    let smoke_dir = repo_root.join("scenarios/smoke");
    let full_dir = repo_root.join("scenarios/full");

    assert!(
        holdout_dir.join("README.md").is_file(),
        "scenarios/holdout/README.md must exist"
    );

    let profiles: Vec<LoadedLinkProfile> = ["direct", "tor", "dual"]
        .iter()
        .map(|name| {
            LoadedLinkProfile::from_path(&profiles_dir.join(format!("{name}.json")))
                .expect("committed link profile must parse")
        })
        .collect();

    let mut other_suite_seeds = BTreeSet::new();
    for dir in [&smoke_dir, &full_dir] {
        if dir.is_dir() {
            for path in discover_committed_json_files(dir) {
                let loaded = LoadedScenario::from_path(&path).expect("committed suite manifest");
                assert_ne!(
                    loaded.manifest.suite,
                    "holdout",
                    "non-holdout directory '{}' must not contain holdout manifests",
                    dir.display()
                );
                if let Some(seeds) = loaded.manifest.seeds {
                    other_suite_seeds.extend(seeds);
                }
            }
        }
    }

    let holdout_paths = discover_committed_json_files(&holdout_dir);
    assert!(
        !holdout_paths.is_empty(),
        "scenarios/holdout/ must contain committed Stage 2 Holdout manifests"
    );

    let expected_seeds: Vec<u64> = (90000..=90019).collect();
    let mut holdout_names = BTreeSet::new();
    let (mut has_open, mut has_dur, mut has_host, mut has_edit) = (false, false, false, false);
    let (mut has_harsh_mobile, mut has_multi_wave, mut has_correlated, mut has_sharing) =
        (false, false, false, false);
    let (mut has_in_place, mut has_prepend, mut has_unpin, mut has_collect) =
        (false, false, false, false);
    let mut has_daily_window_and_sleep = false;
    let mut loaded_by_name: BTreeMap<String, config::ScenarioManifest> = BTreeMap::new();

    for path in &holdout_paths {
        let raw = fs::read_to_string(path).expect("read holdout manifest");
        let _ = TestJson::parse_and_assert_canonical_key_order(&raw);
        let loaded = LoadedScenario::from_path(path).unwrap_or_else(|e| {
            panic!("invalid holdout manifest '{}': {e}", path.display());
        });
        let m = &loaded.manifest;
        assert!(
            holdout_names.insert(m.name.clone()),
            "duplicate holdout name '{}'",
            m.name
        );
        assert_eq!(m.suite, "holdout");
        assert_eq!(m.seed_set_id.as_deref(), Some("holdout-v1"));
        assert!(
            !m.sources.is_empty() && m.sources.iter().all(|s| !s.trim().is_empty()),
            "holdout manifest '{}' must declare non-empty sources",
            m.name
        );
        assert_eq!(
            m.seeds.as_deref(),
            Some(expected_seeds.as_slice()),
            "holdout manifest '{}' must declare seeds 90000..=90019",
            m.name
        );
        for &seed in &expected_seeds {
            assert!(!(1_000..=1_099).contains(&seed));
            assert!(!(10_000..=10_999).contains(&seed));
            assert!(
                !other_suite_seeds.contains(&seed),
                "holdout seed {seed} overlaps committed smoke/full manifest seeds"
            );
        }
        for profile in &profiles {
            m.validate_against_profile(&profile.config)
                .unwrap_or_else(|e| {
                    panic!(
                        "holdout '{}' incompatible with profile '{}': {e}",
                        m.name, profile.config.name
                    )
                });
        }

        has_open |= m.has_opening_speed();
        has_dur |= m.has_stage2_durability();
        has_host |= m.has_stage2_hosting_cost();
        has_edit |= m.has_stage2_edit_cost();
        has_harsh_mobile |= m.hosts.honest_hosts.iter().any(|h| {
            h.cohort.as_deref() == Some("mobile")
                && h.link_overrides.max_jitter.is_some()
                && h.link_overrides.drop_rate.is_some()
                && h.link_overrides.mid_stream_drop_rate.is_some()
        });
        has_multi_wave |= m.departures.len() >= 2;
        has_correlated |= m
            .departures
            .iter()
            .any(|d| matches!(d.selection, HostSelectionSpec::Explicit(ref ids) if ids.len() >= 2));
        has_sharing |= matches!(&m.dataset, DatasetSpec::Dag(dag) if dag.sharing.is_some());
        has_in_place |= m
            .edits
            .iter()
            .any(|e| matches!(e.mutation, EditMutationSpec::InPlace));
        has_prepend |= m
            .edits
            .iter()
            .any(|e| matches!(e.mutation, EditMutationSpec::PrependInsert { .. }));
        has_unpin |= m
            .edition_retirements
            .iter()
            .any(|r| r.mode == RetireMode::UnpinOnly);
        has_collect |= m
            .edition_retirements
            .iter()
            .any(|r| r.mode == RetireMode::CollectUnreferenced);
        has_daily_window_and_sleep |=
            m.windows.measurement.as_nanos() >= 21_600_000_000_000 && !m.sleep_outages.is_empty();
        loaded_by_name.insert(m.name.clone(), loaded.manifest);
    }

    assert!(has_open && has_dur && has_host && has_edit);
    assert!(has_harsh_mobile && has_multi_wave && has_correlated && has_sharing);
    assert!(has_in_place && has_prepend && has_unpin && has_collect && has_daily_window_and_sleep);

    let unpin_m = loaded_by_name
        .get("holdout-retirement-unpin-only")
        .expect("matched unpin_only holdout manifest");
    let collect_m = loaded_by_name
        .get("holdout-retirement-collect-unreferenced")
        .expect("matched collect_unreferenced holdout manifest");
    assert_eq!(unpin_m.windows, collect_m.windows);
    assert_eq!(unpin_m.hosts, collect_m.hosts);
    assert_eq!(unpin_m.dataset, collect_m.dataset);
    assert_eq!(unpin_m.replication, collect_m.replication);
    assert_eq!(unpin_m.edits, collect_m.edits);
    assert_eq!(unpin_m.workload, collect_m.workload);
    assert_eq!(
        unpin_m.edition_retirements.len(),
        collect_m.edition_retirements.len()
    );

    // Holdout isolation: `smoke` and `full` refuse scenarios/holdout before loading,
    // and default `smoke` discovery never discovers committed holdout scenarios.
    for subcmd in ["smoke", "full"] {
        let res = run_cli(&[
            subcmd,
            "--scenarios-dir",
            holdout_dir.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
        ]);
        assert!(!res.status.success(), "{subcmd} must refuse holdout dir");
        assert!(
            String::from_utf8_lossy(&res.stderr).contains("refusing to load holdout directory"),
            "unexpected stderr for {subcmd}: {}",
            String::from_utf8_lossy(&res.stderr)
        );
    }

    let first_holdout = holdout_names
        .iter()
        .next()
        .expect("non-empty holdout names");
    let smoke_default = Command::new(BIN_PATH)
        .current_dir(&repo_root)
        .args(["smoke", "--scenario", first_holdout])
        .output()
        .expect("spawn default smoke discovery");
    assert!(
        !smoke_default.status.success(),
        "default smoke must never discover holdout scenario '{first_holdout}'"
    );
    let smoke_stderr = String::from_utf8_lossy(&smoke_default.stderr);
    assert!(smoke_stderr.contains("not found"));
    let available_part = smoke_stderr
        .split("available scenarios:")
        .nth(1)
        .expect("available scenarios list in stderr");
    for name in &holdout_names {
        assert!(
            !available_part.contains(name),
            "default smoke unexpectedly discovered holdout scenario '{name}': {smoke_stderr}"
        );
    }
}

#[test]
#[ignore = "ADR 0008 Holdout acceptance/milestone gate only; never run in default cargo test"]
fn holdout_acceptance_gate_extra_seeds_over_committed_manifests() {
    let dir = TempTestDir::new("holdout-acceptance-gate");
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let holdout_dir = repo_root.join("scenarios/holdout");
    let profiles_dir = repo_root.join("scenarios/profiles");
    let out_path = dir.path("holdout-gate.json");
    let jobs = std::thread::available_parallelism()
        .map_or(2, |n| n.get().min(8))
        .to_string();

    let res = run_cli(&[
        "holdout",
        "--scenarios-dir",
        holdout_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--seeds",
        "90000",
        "--extra-seeds",
        "95000",
        "--jobs",
        &jobs,
        "--output",
        out_path.to_str().unwrap(),
    ]);
    assert!(
        res.status.success(),
        "holdout acceptance gate failed:\nstderr={}",
        String::from_utf8_lossy(&res.stderr)
    );

    let parsed = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&out_path).expect("read holdout gate json"),
    );
    let prov = parsed.obj()["provenance"].obj();
    assert_eq!(prov["suite"].as_str(), "holdout");
    assert_eq!(prov["seed_set_id"].as_str(), "holdout-v1");
    let seeds: Vec<u64> = prov["seeds"].arr().iter().map(TestJson::as_u64).collect();
    assert_eq!(seeds, vec![90000, 95000]);

    let scenarios_obj = parsed.obj()["scenarios"].obj();
    let expected_count = discover_committed_json_files(&holdout_dir).len();
    assert_eq!(scenarios_obj.len(), expected_count);

    for (scen_name, profiles_val) in scenarios_obj {
        let profiles_obj = profiles_val.obj();
        for prof in ["direct", "tor", "dual"] {
            let entry = profiles_obj
                .get(prof)
                .unwrap_or_else(|| panic!("missing profile '{prof}' for '{scen_name}'"))
                .obj();
            assert!(
                entry["safety_invariants"].obj()["all_passed"].as_bool(),
                "safety invariants failed for {scen_name}/{prof}"
            );
            let dup_check = entry["safety_invariants"].obj()["duplicate_seed_trace_check"].obj();
            assert!(
                dup_check["all_passed"].as_bool(),
                "duplicate-seed trace check failed for {scen_name}/{prof}"
            );
            assert!(dup_check["per_seed"].obj()["90000"].as_bool());
            assert!(dup_check["per_seed"].obj()["95000"].as_bool());
            let dims = entry["dimensions"].obj();
            if dims["opening_speed"].obj()["status"].as_str() == "active" {
                let om = dims["opening_speed"].obj()["metrics"].obj();
                assert!(om["read_success_rate"].obj()["median"].as_f64() > 0.0);
                assert!(!om["ttfp_p50_ms"].obj()["median"].is_null());
            }
            if dims["durability"].obj()["status"].as_str() == "active" {
                assert!(
                    dims["durability"].obj()["recovery_completed"].as_bool(),
                    "durability did not recover for {scen_name}/{prof}"
                );
                assert_eq!(
                    dims["durability"].obj()["metrics"].obj()["data_loss_fraction"].obj()["worst"]
                        .as_f64(),
                    0.0,
                    "data_loss_fraction > 0 for {scen_name}/{prof}"
                );
            }
            if dims["edit_cost"].obj()["status"].as_str() == "active" {
                assert!(
                    dims["edit_cost"].obj()["edit_converged"].as_bool(),
                    "edits did not converge for {scen_name}/{prof}"
                );
            }
        }
    }

    for prof in ["direct", "tor", "dual"] {
        let unpin_ret = scenarios_obj["holdout-retirement-unpin-only"].obj()[prof].obj()
            ["dimensions"]
            .obj()["hosting_cost"]
            .obj()["diagnostics"]
            .obj()["edition_retirements"]
            .obj();
        let collect_ret = scenarios_obj["holdout-retirement-collect-unreferenced"].obj()[prof]
            .obj()["dimensions"]
            .obj()["hosting_cost"]
            .obj()["diagnostics"]
            .obj()["edition_retirements"]
            .obj();
        assert_eq!(
            unpin_ret["total_bytes_reclaimed"].obj()["median"].as_u64(),
            0
        );
        assert!(
            unpin_ret["total_remaining_orphaned_bytes"].obj()["median"].as_u64() > 0,
            "unpin_only must retain uncollected orphan bytes on {prof}"
        );
        assert!(
            collect_ret["total_bytes_reclaimed"].obj()["median"].as_u64() > 0,
            "collect_unreferenced must reclaim physical bytes on {prof}"
        );
        assert_eq!(
            collect_ret["total_remaining_orphaned_bytes"].obj()["median"].as_u64(),
            0,
            "collect_unreferenced must leave zero orphan bytes on {prof}"
        );
        assert!(
            collect_ret["post_grace_storage_gb_per_useful_gb"].obj()["median"].as_f64()
                < unpin_ret["post_grace_storage_gb_per_useful_gb"].obj()["median"].as_f64(),
            "collect_unreferenced must reduce post-grace storage ratio on {prof}"
        );
    }
}
