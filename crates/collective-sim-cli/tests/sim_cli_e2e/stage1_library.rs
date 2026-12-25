//! Stage 1 Oak/Pine wire-byte fixture helpers and core library/CLI end-to-end
//! integration tests.

use std::collections::BTreeMap;
use std::fs;

use collective_host::{GetObjectRequest, encode_get_object_request};
use collective_object::{CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption};

use crate::fixture::{
    Book, Collection, Page, encode_book_object, encode_collection_object, encode_page_object,
};
use crate::harness::{
    TempTestDir, TestJson, direct_profile_json, run_cli, sha256_hex_file, tor_profile_json,
};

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
