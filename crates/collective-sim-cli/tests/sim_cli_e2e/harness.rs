//! Shared CLI/JSON test harness, temp-directory management, and link-profile
//! fixtures for `sim_cli_e2e` integration tests.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use sha2::{Digest, Sha256};

pub(crate) const BIN_PATH: &str = env!("CARGO_BIN_EXE_collective-sim-cli");

static TEMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) struct TempTestDir {
    path: PathBuf,
}

impl TempTestDir {
    pub(crate) fn new(label: &str) -> Self {
        let id = TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("collective-sim-cli-{label}-{pid}-{id}"));
        fs::create_dir_all(&path).expect("create test temp dir");
        Self { path }
    }

    pub(crate) fn write_file(&self, name: &str, content: &str) -> PathBuf {
        let file = self.path.join(name);
        fs::write(&file, content.as_bytes()).expect("write fixture file");
        file
    }

    pub(crate) fn path(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub(crate) fn run_cli(args: &[&str]) -> Output {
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

pub(crate) fn assert_compare_succeeded(context: &str, output: &Output) {
    assert!(
        output.status.success(),
        "{}",
        format_compare_failure(context, output)
    );
}

pub(crate) fn sha256_hex_file(path: &Path) -> String {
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
pub(crate) enum TestJson {
    Null,
    Bool(bool),
    Uint(u128),
    Float(f64),
    Str(String),
    Arr(Vec<TestJson>),
    Obj(BTreeMap<String, TestJson>),
}

impl TestJson {
    pub(crate) fn parse_and_assert_canonical_key_order(src: &str) -> Self {
        let bytes = src.as_bytes();
        let mut pos = 0usize;
        let val = parse_val(src, bytes, &mut pos);
        skip_ws(bytes, &mut pos);
        assert_eq!(pos, bytes.len(), "trailing bytes in JSON");
        val
    }

    pub(crate) fn obj(&self) -> &BTreeMap<String, TestJson> {
        match self {
            Self::Obj(m) => m,
            other => panic!("expected object, got {other:?}"),
        }
    }

    pub(crate) fn arr(&self) -> &[TestJson] {
        match self {
            Self::Arr(a) => a,
            other => panic!("expected array, got {other:?}"),
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            Self::Str(s) => s.as_str(),
            other => panic!("expected string, got {other:?}"),
        }
    }

    pub(crate) fn as_bool(&self) -> bool {
        match *self {
            Self::Bool(b) => b,
            ref other => panic!("expected bool, got {other:?}"),
        }
    }

    pub(crate) fn as_u64(&self) -> u64 {
        match *self {
            Self::Uint(n) => u64::try_from(n).expect("u128 fits u64"),
            ref other => panic!("expected u64, got {other:?}"),
        }
    }

    pub(crate) fn as_u128(&self) -> u128 {
        match *self {
            Self::Uint(n) => n,
            ref other => panic!("expected u128, got {other:?}"),
        }
    }

    pub(crate) fn as_f64(&self) -> f64 {
        match *self {
            Self::Float(f) => f,
            Self::Uint(u) => u as f64,
            ref other => panic!("expected number, got {other:?}"),
        }
    }

    pub(crate) fn is_null(&self) -> bool {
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

pub(crate) fn direct_profile_json() -> &'static str {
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

pub(crate) fn tor_profile_json() -> &'static str {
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

pub(crate) fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

pub(crate) fn discover_committed_json_files(dir: &Path) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = fs::read_dir(dir)
        .expect("read scenario dir")
        .map(|entry| entry.expect("dir entry").path())
        .filter(|p| p.is_file() && p.extension().and_then(|e| e.to_str()) == Some("json"))
        .collect();
    paths.sort();
    paths
}
