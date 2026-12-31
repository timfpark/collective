//! Synthetic end-to-end integration tests for Stage 2 suite CLI subcommands
//! (`smoke --scenario`, `full`, `holdout --extra-seeds`, `--jobs` parallelism),
//! per-cohort link overrides, controlled failure fixtures, and matched
//! tight-budget edition-retirement diagnostics (ADR 0008).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

#[allow(dead_code)]
#[path = "../src/json.rs"]
mod json;

use json::JsonValue;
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
        let path =
            std::env::temp_dir().join(format!("collective-stage2-suites-{label}-{pid}-{id}"));
        fs::create_dir_all(&path).expect("create test temp dir");
        Self { path }
    }

    fn write_file(&self, rel: &str, content: &str) -> PathBuf {
        let file = self.path.join(rel);
        if let Some(parent) = file.parent() {
            fs::create_dir_all(parent).expect("create parent dirs");
        }
        fs::write(&file, content.as_bytes()).expect("write fixture file");
        file
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.path.join(rel)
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

fn fast_direct_profile_json() -> &'static str {
    r#"{
  "schema_version": 1,
  "name": "direct",
  "transport_mode": "direct",
  "default_cohort": "broadband",
  "cohorts": {
    "fiber": {
      "downlink_bps": 1000000000,
      "uplink_bps": 1000000000,
      "base_rtt_ms": 2,
      "max_jitter_ms": 0,
      "drop_rate_bps": 0,
      "mid_stream_drop_rate_bps": 0,
      "reachability": "public_direct"
    },
    "broadband": {
      "downlink_bps": 100000000,
      "uplink_bps": 25000000,
      "base_rtt_ms": 5,
      "max_jitter_ms": 1,
      "drop_rate_bps": 0,
      "mid_stream_drop_rate_bps": 0,
      "reachability": "public_direct"
    },
    "mobile": {
      "downlink_bps": 35000000,
      "uplink_bps": 8000000,
      "base_rtt_ms": 10,
      "max_jitter_ms": 2,
      "drop_rate_bps": 0,
      "mid_stream_drop_rate_bps": 0,
      "reachability": "public_direct"
    }
  }
}"#
}

fn fast_tor_profile_json() -> &'static str {
    r#"{
  "schema_version": 1,
  "name": "tor",
  "transport_mode": "tor",
  "default_cohort": "broadband",
  "tor_circuit": {
    "circuit_setup_delay_ms": 20,
    "circuit_setup_jitter_ms": 2,
    "base_rtt_ms": 15,
    "max_jitter_ms": 2,
    "per_circuit_bps": 16000000,
    "idle_expiry_ms": 60000,
    "max_lifetime_ms": 600000,
    "drop_rate_bps": 0,
    "mid_stream_drop_rate_bps": 0
  },
  "cohorts": {
    "fiber": {
      "downlink_bps": 1000000000,
      "uplink_bps": 1000000000,
      "base_rtt_ms": 2,
      "max_jitter_ms": 0,
      "drop_rate_bps": 0,
      "mid_stream_drop_rate_bps": 0,
      "reachability": "tor_enabled"
    },
    "broadband": {
      "downlink_bps": 100000000,
      "uplink_bps": 25000000,
      "base_rtt_ms": 5,
      "max_jitter_ms": 1,
      "drop_rate_bps": 0,
      "mid_stream_drop_rate_bps": 0,
      "reachability": "tor_enabled"
    },
    "mobile": {
      "downlink_bps": 35000000,
      "uplink_bps": 8000000,
      "base_rtt_ms": 10,
      "max_jitter_ms": 2,
      "drop_rate_bps": 0,
      "mid_stream_drop_rate_bps": 0,
      "reachability": "tor_enabled"
    }
  }
}"#
}

fn fast_dual_profile_json() -> &'static str {
    r#"{
  "schema_version": 1,
  "name": "dual",
  "transport_mode": "dual",
  "prefer_tor": false,
  "default_cohort": "broadband",
  "tor_circuit": {
    "circuit_setup_delay_ms": 20,
    "circuit_setup_jitter_ms": 2,
    "base_rtt_ms": 15,
    "max_jitter_ms": 2,
    "per_circuit_bps": 16000000,
    "idle_expiry_ms": 60000,
    "max_lifetime_ms": 600000,
    "drop_rate_bps": 0,
    "mid_stream_drop_rate_bps": 0
  },
  "cohorts": {
    "fiber": {
      "downlink_bps": 1000000000,
      "uplink_bps": 1000000000,
      "base_rtt_ms": 2,
      "max_jitter_ms": 0,
      "drop_rate_bps": 0,
      "mid_stream_drop_rate_bps": 0,
      "transport_mode": "dual",
      "prefer_tor": false,
      "reachability": "tor_enabled"
    },
    "broadband": {
      "downlink_bps": 100000000,
      "uplink_bps": 25000000,
      "base_rtt_ms": 5,
      "max_jitter_ms": 1,
      "drop_rate_bps": 0,
      "mid_stream_drop_rate_bps": 0,
      "transport_mode": "direct",
      "reachability": "public_direct"
    },
    "mobile": {
      "downlink_bps": 35000000,
      "uplink_bps": 8000000,
      "base_rtt_ms": 10,
      "max_jitter_ms": 2,
      "drop_rate_bps": 0,
      "mid_stream_drop_rate_bps": 0,
      "transport_mode": "tor",
      "reachability": "tor_enabled"
    }
  }
}"#
}

fn write_fast_profiles(dir: &TempTestDir) -> PathBuf {
    dir.write_file("profiles/direct.json", fast_direct_profile_json());
    dir.write_file("profiles/tor.json", fast_tor_profile_json());
    dir.write_file("profiles/dual.json", fast_dual_profile_json());
    dir.path("profiles")
}

fn parse_json(path: &Path) -> JsonValue {
    let raw = fs::read_to_string(path).expect("read json output");
    let val = JsonValue::parse(&raw).expect("valid json");
    // Re-serializing canonically must match verbatim (proves canonical sorted keys).
    assert_eq!(
        val.to_canonical_pretty().expect("canonicalize"),
        raw,
        "output '{}' must be canonical sorted-key JSON",
        path.display()
    );
    val
}

fn stage2_dual_thresholds_json(open_name: &str, stage2_name: &str) -> String {
    let open_block = r#"{
        "opening_speed": {
          "read_bandwidth_amplification": { "direction": "lower_is_better", "unit": "ratio", "floor": 10.0, "target": 3.0 },
          "read_success_rate": { "direction": "higher_is_better", "unit": "rate", "floor": 0.90, "worst_seed_floor": 0.80, "target": 0.99 },
          "ttfp_p50_ms": { "direction": "lower_is_better", "unit": "ms", "floor": 5000.0, "target": 500.0 },
          "ttfp_p95_ms": { "direction": "lower_is_better", "unit": "ms", "floor": 10000.0, "target": 1000.0 }
        }
      }"#;
    let stage2_block = r#"{
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "unit": "rate", "floor": 0.0, "worst_seed_floor": 0.0, "target": 0.0 },
          "recovery_time_s": { "direction": "lower_is_better", "unit": "s", "floor": 30.0, "target": 5.0 },
          "time_below_k2_s": { "direction": "lower_is_better", "unit": "s", "floor": 30.0, "target": 5.0 }
        },
        "hosting_cost": {
          "storage_gb_per_useful_gb": { "direction": "lower_is_better", "unit": "GB/GB", "floor": 10.0, "target": 3.0 },
          "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "unit": "GB/GB", "floor": 20.0, "target": 5.0 }
        },
        "edit_cost": {
          "bytes_sent_per_edit_p50": { "direction": "lower_is_better", "unit": "bytes", "floor": 500000.0, "target": 50000.0 },
          "bytes_sent_per_edit_p95": { "direction": "lower_is_better", "unit": "bytes", "floor": 500000.0, "target": 50000.0 },
          "edit_propagation_time_p50_s": { "direction": "lower_is_better", "unit": "s", "floor": 15.0, "target": 2.0 },
          "edit_propagation_time_p95_s": { "direction": "lower_is_better", "unit": "s", "floor": 15.0, "target": 2.0 },
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "unit": "objects_pre_sharding", "floor": 10.0, "target": 3.0 },
          "shards_changed_per_edit_p95": { "direction": "lower_is_better", "unit": "objects_pre_sharding", "floor": 10.0, "target": 3.0 }
        }
      }"#;

    format!(
        r#"{{
  "schema_version": 1,
  "active_stage": 2,
  "bootstrap_resamples": 10000,
  "bootstrap_seed": 20261223,
  "dimensions": {{
    "opening_speed": {{ "stage": 1, "status": "active" }},
    "durability": {{ "stage": 2, "status": "active" }},
    "hosting_cost": {{ "stage": 2, "status": "active" }},
    "edit_cost": {{ "stage": 2, "status": "active" }},
    "fairness": {{ "stage": 3, "status": "not_yet_active" }},
    "attack_survival": {{ "stage": 3, "status": "not_yet_active" }},
    "privacy": {{ "stage": 3, "status": "not_yet_active" }},
    "ease_of_use": {{ "stage": 4, "status": "not_yet_active" }}
  }},
  "safety_invariants": {{
    "corrupt_accepted_count_max": 0,
    "storage_budget_violations_max": 0,
    "pinned_eviction_count_max": 0,
    "require_trace_determinism": true
  }},
  "scenarios": {{
    "{open_name}": {{
      "direct": {open_block},
      "tor": {open_block},
      "dual": {open_block}
    }},
    "{stage2_name}": {{
      "direct": {stage2_block},
      "tor": {stage2_block},
      "dual": {stage2_block}
    }}
  }}
}}"#
    )
}

#[test]
fn per_cohort_link_overrides_validate_and_take_effect_at_runtime() {
    let dir = TempTestDir::new("cohort-overrides");
    let profiles_dir = write_fast_profiles(&dir);
    let direct_path = profiles_dir.join("direct.json");
    let profile_sha_before = sha256_hex_file(&direct_path);

    let make_manifest = |mobile_overrides: &str| {
        format!(
            r#"{{
  "schema_version": 1,
  "name": "cohort-override-runtime",
  "windows": {{
    "warmup_ms": 500,
    "measurement_ms": 8000,
    "read_timeout_ms": 1500
  }},
  "hosts": {{
    "count": 3,
    "storage_budget_bytes": 1048576,
    "max_retries_per_peer": 0,
    "request_timeout_ms": 1000,
    "reader_initial_cache": "root_only",
    "cohorts": [
      {{ "cohort": "fiber", "count": 1 }},
      {{ "cohort": "mobile", "count": 2{mobile_overrides} }}
    ]
  }},
  "collection": {{
    "books": [
      {{ "title": "Almanac", "page_count": 4, "page_bytes": 1024 }}
    ],
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  }},
  "workload": {{
    "periodic": {{
      "reader_hosts": [1, 2],
      "start_ms": 700,
      "end_ms": 6000,
      "interval_ms": 300,
      "target_selection": "round_robin"
    }}
  }}
}}"#
        )
    };

    let clean_path = dir.write_file("clean.json", &make_manifest(""));
    let harsh_path = dir.write_file(
        "harsh.json",
        &make_manifest(
            r#", "max_jitter_ms": 350, "drop_rate_bps": 6500, "mid_stream_drop_rate_ppm": 250000"#,
        ),
    );
    let clean_out1 = dir.path("clean-j1.json");
    let clean_out2 = dir.path("clean-j2.json");
    let harsh_out = dir.path("harsh.json.out");

    for (manifest, jobs, out) in [
        (&clean_path, "1", &clean_out1),
        (&clean_path, "2", &clean_out2),
        (&harsh_path, "2", &harsh_out),
    ] {
        let res = run_cli(&[
            "run",
            "--scenario",
            manifest.to_str().unwrap(),
            "--profile",
            direct_path.to_str().unwrap(),
            "--seeds",
            "4101,4102",
            "--jobs",
            jobs,
            "--output",
            out.to_str().unwrap(),
        ]);
        assert!(
            res.status.success(),
            "run failed:\nstderr={}",
            String::from_utf8_lossy(&res.stderr)
        );
    }

    // Parallel `run --jobs 2` matches `--jobs 1` byte-for-byte.
    assert_eq!(
        fs::read_to_string(&clean_out1).unwrap(),
        fs::read_to_string(&clean_out2).unwrap(),
        "run --jobs 1 vs --jobs 2 must produce bit-identical canonical JSON"
    );
    assert_eq!(
        sha256_hex_file(&direct_path),
        profile_sha_before,
        "link profile must remain untouched"
    );

    let clean_json = parse_json(&clean_out1);
    let harsh_json = parse_json(&harsh_out);
    let clean_entry = clean_json.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap()["cohort-override-runtime"]
        .as_object()
        .unwrap()["direct"]
        .as_object()
        .unwrap();
    let harsh_entry = harsh_json.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap()["cohort-override-runtime"]
        .as_object()
        .unwrap()["direct"]
        .as_object()
        .unwrap();

    let clean_rsr = clean_entry["dimensions"].as_object().unwrap()["opening_speed"]
        .as_object()
        .unwrap()["metrics"]
        .as_object()
        .unwrap()["read_success_rate"]
        .as_object()
        .unwrap()["median"]
        .as_f64()
        .unwrap();
    let harsh_rsr = harsh_entry["dimensions"].as_object().unwrap()["opening_speed"]
        .as_object()
        .unwrap()["metrics"]
        .as_object()
        .unwrap()["read_success_rate"]
        .as_object()
        .unwrap()["median"]
        .as_f64()
        .unwrap();

    assert_eq!(clean_rsr, 1.0, "clean link should succeed 100%");
    assert!(
        harsh_rsr < clean_rsr,
        "harsh cohort drop_rate override must degrade read_success_rate (clean={clean_rsr}, harsh={harsh_rsr})"
    );
    assert_ne!(
        clean_entry["trace_fingerprints"], harsh_entry["trace_fingerprints"],
        "cohort link overrides must alter simulation trace fingerprints"
    );

    // Invalid cohort link overrides are rejected with non-zero exit code.
    let bad_path = dir.write_file("bad.json", &make_manifest(r#", "drop_rate_bps": 10001"#));
    let bad_res = run_cli(&[
        "run",
        "--scenario",
        bad_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "4101",
    ]);
    assert!(!bad_res.status.success());
    assert!(
        String::from_utf8_lossy(&bad_res.stderr).contains("drop_rate_bps"),
        "expected drop_rate_bps error, got: {}",
        String::from_utf8_lossy(&bad_res.stderr)
    );
}

#[test]
fn smoke_scenario_filter_full_and_holdout_extra_seeds_parallel_jobs_determinism() {
    let dir = TempTestDir::new("suite-subcommands");
    let profiles_dir = write_fast_profiles(&dir);

    let open_manifest = r#"{
  "schema_version": 1,
  "name": "syn-open",
  "suite": "pr_smoke",
  "windows": { "warmup_ms": 500, "measurement_ms": 4000, "read_timeout_ms": 1500 },
  "hosts": {
    "count": 3,
    "storage_budget_bytes": 1048576,
    "cohorts": [
      { "cohort": "fiber", "count": 1 },
      { "cohort": "broadband", "count": 1 },
      { "cohort": "mobile", "count": 1 }
    ]
  },
  "collection": {
    "books": [{ "title": "Civic Notes", "page_count": 3, "page_bytes": 512 }],
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "workload": {
    "requests": [
      { "at_ms": 800, "reader_host": 1, "book": "Civic Notes", "page": 1 },
      { "at_ms": 1400, "reader_host": 2, "book": "Civic Notes", "page": 2 }
    ]
  }
}"#;

    let stage2_manifest = r#"{
  "schema_version": 1,
  "name": "syn-stage2",
  "suite": "full_adr",
  "windows": { "warmup_ms": 2000, "measurement_ms": 10000, "read_timeout_ms": 2000 },
  "hosts": {
    "count": 4,
    "storage_budget_bytes": 2097152,
    "cohorts": [
      { "cohort": "fiber", "count": 2 },
      { "cohort": "broadband", "count": 1 },
      { "cohort": "mobile", "count": 1 }
    ]
  },
  "dag": {
    "depth": 2,
    "fan_out": 2,
    "leaf_count": 4,
    "leaf_bytes": 1024,
    "publish_mode": "keyed",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "replication": {
    "k_target": 3,
    "reconcile_interval_ms": 400,
    "initial_jitter_max_ms": 50,
    "wake_jitter_max_ms": 50,
    "volunteer_all_tracked_roots": true,
    "warmup_convergence_ms": 2000
  },
  "edits": [
    {
      "at_ms": 3000,
      "convergence_deadline_ms": 3000,
      "editor_host": 0,
      "leaf_index": 0,
      "mutation": "in_place"
    }
  ],
  "departures": [
    {
      "at_ms": 7000,
      "repair_horizon_ms": 4000,
      "hosts": [0]
    }
  ]
}"#;

    // 1. `smoke --scenario` filtering, repeatable filter, missing-scenario error,
    //    and holdout isolation.
    let smoke_dir = dir.path("syn-smoke");
    dir.write_file("syn-smoke/syn-open.json", open_manifest);
    dir.write_file("syn-smoke/syn-stage2.json", stage2_manifest);

    let smoke_j1 = dir.path("smoke-filtered-j1.json");
    let smoke_j2 = dir.path("smoke-filtered-j2.json");
    for (jobs, out) in [("1", &smoke_j1), ("2", &smoke_j2)] {
        let res = run_cli(&[
            "smoke",
            "--scenarios-dir",
            smoke_dir.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
            "--scenario",
            "syn-open",
            "--seeds",
            "1000..=1001",
            "--jobs",
            jobs,
            "--output",
            out.to_str().unwrap(),
        ]);
        assert!(
            res.status.success(),
            "smoke --scenario failed:\nstderr={}",
            String::from_utf8_lossy(&res.stderr)
        );
    }
    let smoke_raw1 = fs::read_to_string(&smoke_j1).unwrap();
    let smoke_raw2 = fs::read_to_string(&smoke_j2).unwrap();
    assert_eq!(
        smoke_raw1, smoke_raw2,
        "smoke --jobs 1 vs --jobs 2 must be bit-identical"
    );

    let smoke_json = parse_json(&smoke_j1);
    let smoke_prov = smoke_json.as_object().unwrap()["provenance"]
        .as_object()
        .unwrap();
    assert_eq!(smoke_prov["suite"].as_str(), Some("pr_smoke"));
    assert_eq!(
        smoke_prov["scenario_manifests_sha256"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        vec!["syn-open".to_owned()]
    );
    assert_eq!(
        smoke_prov["link_profiles_sha256"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        vec!["direct".to_owned(), "tor".to_owned()]
    );
    assert_eq!(
        smoke_json.as_object().unwrap()["scenarios"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        vec!["syn-open".to_owned()]
    );

    // Unknown --scenario fails cleanly.
    let bad_filter = run_cli(&[
        "smoke",
        "--scenarios-dir",
        smoke_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--scenario",
        "nonexistent-scenario",
        "--seeds",
        "1000",
    ]);
    assert!(!bad_filter.status.success());
    assert!(
        String::from_utf8_lossy(&bad_filter.stderr).contains("nonexistent-scenario"),
        "expected missing scenario error, got: {}",
        String::from_utf8_lossy(&bad_filter.stderr)
    );

    // 2. `full` subcommand runs direct, tor, AND dual with full duplicate-seed
    //    checks, bit-identical across --jobs 1 vs --jobs 2, and compares cleanly.
    let full_j1 = dir.path("full-j1.json");
    let full_j2 = dir.path("full-j2.json");
    for (jobs, out) in [("1", &full_j1), ("2", &full_j2)] {
        let res = run_cli(&[
            "full",
            "--scenarios-dir",
            smoke_dir.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
            "--scenario",
            "syn-open",
            "--scenario",
            "syn-stage2",
            "--seeds",
            "10000..=10001",
            "--jobs",
            jobs,
            "--output",
            out.to_str().unwrap(),
        ]);
        assert!(
            res.status.success(),
            "full failed:\nstderr={}",
            String::from_utf8_lossy(&res.stderr)
        );
    }
    let full_raw1 = fs::read_to_string(&full_j1).unwrap();
    let full_raw2 = fs::read_to_string(&full_j2).unwrap();
    assert_eq!(
        full_raw1, full_raw2,
        "full --jobs 1 vs --jobs 2 must be bit-identical"
    );

    let full_json = parse_json(&full_j1);
    let full_prov = full_json.as_object().unwrap()["provenance"]
        .as_object()
        .unwrap();
    assert_eq!(full_prov["suite"].as_str(), Some("full_adr"));
    assert_eq!(full_prov["seed_set_id"].as_str(), Some("full-adr-v1"));
    assert_eq!(
        full_prov["link_profiles_sha256"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        vec!["direct".to_owned(), "dual".to_owned(), "tor".to_owned()]
    );
    for scen in ["syn-open", "syn-stage2"] {
        let profs = full_json.as_object().unwrap()["scenarios"]
            .as_object()
            .unwrap()[scen]
            .as_object()
            .unwrap();
        assert_eq!(profs.len(), 3);
        for prof in ["direct", "tor", "dual"] {
            let dup_chk = profs[prof].as_object().unwrap()["safety_invariants"]
                .as_object()
                .unwrap()["duplicate_seed_trace_check"]
                .as_object()
                .unwrap();
            assert_eq!(dup_chk["all_passed"].as_bool(), Some(true));
            assert_eq!(dup_chk["per_seed"].as_object().unwrap().len(), 2);
        }
    }

    let thresholds_path = dir.write_file(
        "thresholds.json",
        &stage2_dual_thresholds_json("syn-open", "syn-stage2"),
    );
    let cmp_full = run_cli(&[
        "compare",
        "--baseline",
        full_j1.to_str().unwrap(),
        "--candidate",
        full_j2.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
    ]);
    assert!(
        cmp_full.status.success(),
        "compare on full suite report failed:\nstderr={}",
        String::from_utf8_lossy(&cmp_full.stderr)
    );

    // 3. `holdout --extra-seeds` appends & deduplicates unseen seeds without
    //    mutating manifest, runs direct/tor/dual, and is bit-identical across --jobs.
    let holdout_manifest = open_manifest
        .replace("\"name\": \"syn-open\"", "\"name\": \"syn-holdout\"")
        .replace(
            "\"suite\": \"pr_smoke\"",
            "\"suite\": \"holdout\",\n  \"seed_set_id\": \"holdout-v1\",\n  \"seeds\": [90000, 90001]",
        );
    let holdout_manifest_path = dir.write_file("holdout/syn-holdout.json", &holdout_manifest);
    let holdout_dir = dir.path("holdout");
    let manifest_sha_before = sha256_hex_file(&holdout_manifest_path);

    // `smoke` refuses to load holdout manifests / directories.
    let smoke_refuses = run_cli(&[
        "smoke",
        "--scenarios-dir",
        holdout_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
    ]);
    assert!(
        !smoke_refuses.status.success(),
        "smoke must refuse holdout scenarios"
    );

    let holdout_j1 = dir.path("holdout-j1.json");
    let holdout_j2 = dir.path("holdout-j2.json");
    for (jobs, out) in [("1", &holdout_j1), ("2", &holdout_j2)] {
        let res = run_cli(&[
            "holdout",
            "--scenarios-dir",
            holdout_dir.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
            "--extra-seeds",
            "90001,95000..=95001",
            "--jobs",
            jobs,
            "--output",
            out.to_str().unwrap(),
        ]);
        assert!(
            res.status.success(),
            "holdout --extra-seeds failed:\nstderr={}",
            String::from_utf8_lossy(&res.stderr)
        );
    }
    assert_eq!(
        fs::read_to_string(&holdout_j1).unwrap(),
        fs::read_to_string(&holdout_j2).unwrap(),
        "holdout --jobs 1 vs --jobs 2 must be bit-identical"
    );
    assert_eq!(
        sha256_hex_file(&holdout_manifest_path),
        manifest_sha_before,
        "holdout --extra-seeds must never mutate manifest"
    );

    let holdout_json = parse_json(&holdout_j1);
    let holdout_prov = holdout_json.as_object().unwrap()["provenance"]
        .as_object()
        .unwrap();
    assert_eq!(holdout_prov["suite"].as_str(), Some("holdout"));
    assert_eq!(holdout_prov["seed_set_id"].as_str(), Some("holdout-v1"));
    let got_seeds: Vec<u64> = holdout_prov["seeds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_u64().unwrap())
        .collect();
    assert_eq!(got_seeds, vec![90000, 90001, 95000, 95001]);
    let holdout_profs = holdout_json.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap()["syn-holdout"]
        .as_object()
        .unwrap();
    assert_eq!(holdout_profs.len(), 3);
    for prof in ["direct", "tor", "dual"] {
        let dup = holdout_profs[prof].as_object().unwrap()["safety_invariants"]
            .as_object()
            .unwrap()["duplicate_seed_trace_check"]
            .as_object()
            .unwrap();
        assert_eq!(dup["all_passed"].as_bool(), Some(true));
        assert_eq!(dup["per_seed"].as_object().unwrap().len(), 4);
    }
}

#[test]
fn controlled_failure_fixture_emits_null_and_false_without_inventing_zeroes_and_fails_compare() {
    let dir = TempTestDir::new("controlled-failure");
    let profiles_dir = write_fast_profiles(&dir);

    let open_manifest = r#"{
  "schema_version": 1,
  "name": "ctl-open",
  "suite": "full_adr",
  "windows": { "warmup_ms": 500, "measurement_ms": 4000, "read_timeout_ms": 1500 },
  "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
  "collection": {
    "books": [{ "title": "Guide", "page_count": 2, "page_bytes": 512 }],
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "workload": {
    "requests": [
      { "at_ms": 800, "reader_host": 1, "book": "Guide", "page": 1 }
    ]
  }
}"#;

    let passing_stage2 = r#"{
  "schema_version": 1,
  "name": "ctl-stage2",
  "suite": "full_adr",
  "windows": { "warmup_ms": 2000, "measurement_ms": 10000, "read_timeout_ms": 2000 },
  "hosts": { "count": 4, "storage_budget_bytes": 2097152 },
  "dag": {
    "depth": 2,
    "fan_out": 2,
    "leaf_count": 4,
    "leaf_bytes": 1024,
    "publish_mode": "keyed",
    "pin_published_roots": true,
    "publisher_hosts": [0],
    "initial_replica_hosts": [1]
  },
  "replication": {
    "k_target": 2,
    "reconcile_interval_ms": 400,
    "initial_jitter_max_ms": 50,
    "wake_jitter_max_ms": 50,
    "volunteer_all_tracked_roots": true,
    "warmup_convergence_ms": 2000
  },
  "edits": [
    {
      "at_ms": 3000,
      "convergence_deadline_ms": 3000,
      "editor_host": 0,
      "leaf_index": 0,
      "mutation": "in_place",
      "announce": true
    }
  ],
  "departures": [
    {
      "at_ms": 7000,
      "repair_horizon_ms": 4000,
      "hosts": [0]
    }
  ]
}"#;

    // Genuine non-recovery + non-convergence fixture:
    // - Edit commits locally on host 0 (`announce: false`, reconcile_interval 25s,
    //   convergence_deadline 1ms) so it genuinely fails to reach k_target=2.
    // - Departure removes host 0 while only host 1 holds Edition 0 (3 surviving
    //   hosts can physically satisfy k_target=2, yet reconcile_interval 25s > 50ms
    //   repair_horizon prevents recovery of both k>=2 and k_target=2).
    let failing_stage2 = r#"{
  "schema_version": 1,
  "name": "ctl-stage2",
  "suite": "full_adr",
  "windows": { "warmup_ms": 2000, "measurement_ms": 10000, "read_timeout_ms": 2000 },
  "hosts": { "count": 4, "storage_budget_bytes": 2097152 },
  "dag": {
    "depth": 2,
    "fan_out": 2,
    "leaf_count": 4,
    "leaf_bytes": 1024,
    "publish_mode": "keyed",
    "pin_published_roots": true,
    "publisher_hosts": [0],
    "initial_replica_hosts": [1]
  },
  "replication": {
    "k_target": 2,
    "reconcile_interval_ms": 25000,
    "initial_jitter_max_ms": 0,
    "wake_jitter_max_ms": 0,
    "announce_initial_roots": false,
    "discover_roots_from_peers": false,
    "accept_announced_roots": false,
    "volunteer_all_tracked_roots": false,
    "warmup_convergence_ms": 2000
  },
  "edits": [
    {
      "at_ms": 3000,
      "convergence_deadline_ms": 1,
      "editor_host": 0,
      "leaf_index": 0,
      "mutation": "in_place",
      "announce": false
    }
  ],
  "departures": [
    {
      "at_ms": 7000,
      "repair_horizon_ms": 50,
      "hosts": [0]
    }
  ]
}"#;

    dir.write_file("pass/ctl-open.json", open_manifest);
    dir.write_file("pass/ctl-stage2.json", passing_stage2);
    dir.write_file("fail/ctl-open.json", open_manifest);
    dir.write_file("fail/ctl-stage2.json", failing_stage2);

    let pass_out = dir.path("pass-report.json");
    let fail_out = dir.path("fail-report.json");

    for (sdir, out) in [(dir.path("pass"), &pass_out), (dir.path("fail"), &fail_out)] {
        let res = run_cli(&[
            "full",
            "--scenarios-dir",
            sdir.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
            "--seeds",
            "10000,10001",
            "--jobs",
            "2",
            "--output",
            out.to_str().unwrap(),
        ]);
        assert!(
            res.status.success(),
            "suite run failed:\nstderr={}",
            String::from_utf8_lossy(&res.stderr)
        );
    }

    let fail_json = parse_json(&fail_out);
    let fail_scenarios = fail_json.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap();

    // Inactive vs. failed distinction:
    // - On ctl-open, Stage 2 dimensions are legitimately `not_yet_active`.
    let open_dims = fail_scenarios["ctl-open"].as_object().unwrap()["direct"]
        .as_object()
        .unwrap()["dimensions"]
        .as_object()
        .unwrap();
    assert_eq!(
        open_dims["durability"].as_object().unwrap()["status"].as_str(),
        Some("not_yet_active")
    );
    assert_eq!(
        open_dims["edit_cost"].as_object().unwrap()["status"].as_str(),
        Some("not_yet_active")
    );

    // - On ctl-stage2, `opening_speed` is legitimately `not_yet_active`, while
    //   `durability` and `edit_cost` stay `active` with `false` completion/convergence
    //   flags and `null` unrecovered/unconverged metrics on every seed (never 0, never skipped).
    for prof in ["direct", "tor", "dual"] {
        let dims = fail_scenarios["ctl-stage2"].as_object().unwrap()[prof]
            .as_object()
            .unwrap()["dimensions"]
            .as_object()
            .unwrap();
        assert_eq!(
            dims["opening_speed"].as_object().unwrap()["status"].as_str(),
            Some("not_yet_active")
        );

        let dur = dims["durability"].as_object().unwrap();
        assert_eq!(dur["status"].as_str(), Some("active"));
        assert_eq!(dur["recovery_completed"].as_bool(), Some(false));
        let rec_time = dur["metrics"].as_object().unwrap()["recovery_time_s"]
            .as_object()
            .unwrap();
        assert!(rec_time["median"].is_null());
        assert_eq!(rec_time["unmeasurable"].as_bool(), Some(true));
        let rec_per_seed = rec_time["per_seed_ns"].as_array().unwrap();
        assert_eq!(rec_per_seed.len(), 2, "failed seeds must never be skipped");
        assert!(rec_per_seed.iter().all(JsonValue::is_null));

        let below_k2 = dur["metrics"].as_object().unwrap()["time_below_k2_s"]
            .as_object()
            .unwrap();
        assert!(below_k2["median"].is_null());
        assert_eq!(below_k2["unmeasurable"].as_bool(), Some(true));
        assert!(
            below_k2["per_seed_ns"]
                .as_array()
                .unwrap()
                .iter()
                .all(JsonValue::is_null)
        );

        let ec = dims["edit_cost"].as_object().unwrap();
        assert_eq!(ec["status"].as_str(), Some("active"));
        assert_eq!(ec["edit_converged"].as_bool(), Some(false));
        let ec_metrics = ec["metrics"].as_object().unwrap();
        for null_metric in [
            "edit_propagation_time_p50_s",
            "edit_propagation_time_p95_s",
            "bytes_sent_per_edit_p50",
            "bytes_sent_per_edit_p95",
        ] {
            let m = ec_metrics[null_metric].as_object().unwrap();
            assert!(
                m["median"].is_null(),
                "{prof}.{null_metric} must be null (never 0)"
            );
            assert_eq!(m["unmeasurable"].as_bool(), Some(true));
        }
        // Committed objects_changed stays preserved (never zeroed or dropped).
        assert!(
            ec_metrics["shards_changed_per_edit_p50"]
                .as_object()
                .unwrap()["median"]
                .as_u64()
                .unwrap()
                > 0
        );
    }

    // Comparing the controlled failure candidate against the passing baseline
    // fails floors non-zero on both durability non-recovery and edit non-convergence.
    let thresholds_path = dir.write_file(
        "thresholds.json",
        &stage2_dual_thresholds_json("ctl-open", "ctl-stage2"),
    );
    let cmp_fail = run_cli(&[
        "compare",
        "--baseline",
        pass_out.to_str().unwrap(),
        "--candidate",
        fail_out.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
        "--allow-rebaseline-audit",
    ]);
    assert!(
        !cmp_fail.status.success(),
        "controlled failure fixture must fail compare floors"
    );
    let stderr = String::from_utf8_lossy(&cmp_fail.stderr);
    assert!(
        stderr.contains("recovery_completed is false"),
        "expected durability non-recovery floor failure on stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("edit_converged is false"),
        "expected edit non-convergence floor failure on stderr:\n{stderr}"
    );
}

#[test]
fn matched_tight_budget_retirement_unpin_vs_collect_reclaims_bytes_and_preserves_shared_children() {
    let dir = TempTestDir::new("tight-budget-retirement");
    let profiles_dir = write_fast_profiles(&dir);
    let direct_path = profiles_dir.join("direct.json");

    // 3 honest hosts, k_target = 3, keyed DAG (depth 2, fan_out 4, 8 leaves x 2048 B).
    // Edition 0 (~18 KB) + subtree [0] edit changing 4 leaves (~9 KB) + metadata (~3 KB)
    // fits cleanly inside the tight 42 KB budget; Edition 0 retirement at 9s with 2s grace
    // drops Edition 0 from U_corpus at 11s while discovery stays enabled (#75) and
    // post-retirement reads verify BOTH shared unchanged leaves (4..7) and edited leaves (0..1).
    let make_manifest = |mode: &str| {
        format!(
            r#"{{
  "schema_version": 1,
  "name": "tight-retire-{mode}",
  "windows": {{
    "warmup_ms": 2500,
    "measurement_ms": 15500,
    "read_timeout_ms": 2000
  }},
  "hosts": {{
    "count": 3,
    "storage_budget_bytes": 43008,
    "reader_initial_cache": "empty"
  }},
  "dag": {{
    "depth": 2,
    "fan_out": 4,
    "leaf_count": 8,
    "leaf_bytes": 2048,
    "publish_mode": "keyed",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  }},
  "replication": {{
    "k_target": 3,
    "reconcile_interval_ms": 600,
    "initial_jitter_max_ms": 100,
    "wake_jitter_max_ms": 50,
    "discover_roots_from_peers": true,
    "accept_announced_roots": true,
    "volunteer_all_tracked_roots": true,
    "warmup_convergence_ms": 2500
  }},
  "edits": [
    {{
      "at_ms": 3500,
      "convergence_deadline_ms": 4000,
      "editor_host": 0,
      "subtree_prefix": [0],
      "mutation": "in_place",
      "pin_new_root": true
    }}
  ],
  "edition_retirements": [
    {{
      "at_ms": 9000,
      "edition": 0,
      "mode": "{mode}",
      "untrack_root": true,
      "grace_period_ms": 2000,
      "remove_from_u_corpus": true
    }}
  ],
  "workload": {{
    "requests": [
      {{ "at_ms": 12500, "reader_host": 1, "leaf_index": 0 }},
      {{ "at_ms": 13000, "reader_host": 2, "leaf_index": 1 }},
      {{ "at_ms": 13500, "reader_host": 1, "leaf_index": 4 }},
      {{ "at_ms": 14000, "reader_host": 2, "leaf_index": 5 }},
      {{ "at_ms": 14500, "reader_host": 1, "leaf_index": 6 }},
      {{ "at_ms": 15000, "reader_host": 2, "leaf_index": 7 }}
    ]
  }}
}}"#
        )
    };

    let unpin_manifest = dir.write_file("unpin.json", &make_manifest("unpin_only"));
    let collect_manifest = dir.write_file("collect.json", &make_manifest("collect_unreferenced"));
    let unpin_out = dir.path("unpin-out.json");
    let collect_out = dir.path("collect-out.json");

    let unpin_res = run_cli(&[
        "run",
        "--scenario",
        unpin_manifest.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "7501,7502",
        "--output",
        unpin_out.to_str().unwrap(),
    ]);
    assert!(
        unpin_res.status.success(),
        "unpin_only run failed:\nstderr={}",
        String::from_utf8_lossy(&unpin_res.stderr)
    );

    let collect_res = run_cli(&[
        "run",
        "--scenario",
        collect_manifest.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "7501,7502",
        "--output",
        collect_out.to_str().unwrap(),
    ]);
    assert!(
        collect_res.status.success(),
        "collect_unreferenced run failed:\nstderr={}",
        String::from_utf8_lossy(&collect_res.stderr)
    );

    // Human-readable text summaries expose retirement diagnostics.
    for (label, out) in [
        ("unpin_only", &unpin_res),
        ("collect_unreferenced", &collect_res),
    ] {
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("retirement_bytes_reclaimed:")
                && stdout.contains("retirement_orphaned_bytes:")
                && stdout.contains("post_grace_storage_gb/useful:")
                && stdout.contains("retirement[0]:"),
            "{label} summary missing retirement diagnostics:\n{stdout}"
        );
    }

    let unpin_json = parse_json(&unpin_out);
    let collect_json = parse_json(&collect_out);

    let unpin_entry = unpin_json.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap()["tight-retire-unpin_only"]
        .as_object()
        .unwrap()["direct"]
        .as_object()
        .unwrap();
    let collect_entry = collect_json.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap()["tight-retire-collect_unreferenced"]
        .as_object()
        .unwrap()["direct"]
        .as_object()
        .unwrap();

    // Zero-tolerance safety invariants pass under tight budget (zero budget violations, zero pin evictions).
    assert_eq!(
        unpin_entry["safety_invariants"].as_object().unwrap()["all_passed"].as_bool(),
        Some(true)
    );
    assert_eq!(
        collect_entry["safety_invariants"].as_object().unwrap()["all_passed"].as_bool(),
        Some(true)
    );

    // Shared unchanged leaves and edited Edition 1 leaves remain 100% readable after retirement.
    for (label, entry) in [("unpin", unpin_entry), ("collect", collect_entry)] {
        let rsr = entry["dimensions"].as_object().unwrap()["opening_speed"]
            .as_object()
            .unwrap()["metrics"]
            .as_object()
            .unwrap()["read_success_rate"]
            .as_object()
            .unwrap()["median"]
            .as_f64()
            .unwrap();
        assert_eq!(
            rsr, 1.0,
            "{label} post-retirement reads of shared & edited Edition 1 leaves must succeed 100%"
        );
    }

    let unpin_ret = unpin_entry["dimensions"].as_object().unwrap()["hosting_cost"]
        .as_object()
        .unwrap()["diagnostics"]
        .as_object()
        .unwrap()["edition_retirements"]
        .as_object()
        .unwrap();
    let collect_ret = collect_entry["dimensions"].as_object().unwrap()["hosting_cost"]
        .as_object()
        .unwrap()["diagnostics"]
        .as_object()
        .unwrap()["edition_retirements"]
        .as_object()
        .unwrap();

    let unpin_reclaimed = unpin_ret["total_bytes_reclaimed"].as_object().unwrap()["median"]
        .as_u64()
        .unwrap();
    let unpin_orphaned = unpin_ret["total_remaining_orphaned_bytes"]
        .as_object()
        .unwrap()["median"]
        .as_u64()
        .unwrap();
    let collect_reclaimed = collect_ret["total_bytes_reclaimed"].as_object().unwrap()["median"]
        .as_u64()
        .unwrap();
    let collect_orphaned = collect_ret["total_remaining_orphaned_bytes"]
        .as_object()
        .unwrap()["median"]
        .as_u64()
        .unwrap();
    let collect_deleted = collect_ret["total_objects_deleted"].as_object().unwrap()["median"]
        .as_u64()
        .unwrap();

    assert_eq!(unpin_reclaimed, 0);
    assert!(unpin_orphaned > 0);
    assert!(collect_reclaimed > 0);
    assert!(collect_deleted > 0);
    assert_eq!(collect_orphaned, 0);
    assert_eq!(
        collect_reclaimed, unpin_orphaned,
        "reclaimed physical bytes in collect_unreferenced must equal uncollected orphan bytes in unpin_only"
    );

    // Post-grace time-weighted storage ratio shares the exact same U_corpus denominator
    // and is strictly lower in collect_unreferenced (proving retired Edition 0 is reclaimed
    // and not re-discovered across subsequent reconcile cycles with discovery enabled).
    let unpin_pg = unpin_ret["post_grace_storage_gb_per_useful_gb"]
        .as_object()
        .unwrap();
    let collect_pg = collect_ret["post_grace_storage_gb_per_useful_gb"]
        .as_object()
        .unwrap();
    let unpin_pg_ratio = unpin_pg["median"].as_f64().unwrap();
    let collect_pg_ratio = collect_pg["median"].as_f64().unwrap();
    assert!(
        collect_pg_ratio < unpin_pg_ratio,
        "collect_unreferenced post-grace storage ratio ({collect_pg_ratio}) must be strictly lower than unpin_only ({unpin_pg_ratio})"
    );
    // Exact post-grace U_corpus byte-ns denominators match across both matched runs.
    let unpin_den = unpin_pg["per_seed_byte_ns"].as_array().unwrap()[0]
        .as_array()
        .unwrap()[1]
        .as_u128()
        .unwrap();
    let collect_den = collect_pg["per_seed_byte_ns"].as_array().unwrap()[0]
        .as_array()
        .unwrap()[1]
        .as_u128()
        .unwrap();
    assert_eq!(unpin_den, collect_den);
    assert_eq!(
        collect_ret["post_grace_start_ns_per_seed"]
            .as_array()
            .unwrap()[0]
            .as_u64(),
        Some(11_000_000_000)
    );
    assert_eq!(
        collect_ret["post_grace_duration_ns_per_seed"]
            .as_array()
            .unwrap()[0]
            .as_u64(),
        Some(7_000_000_000)
    );
}

#[cfg(unix)]
#[test]
fn holdout_isolation_rejects_directory_and_file_symlinks_before_opening_manifests() {
    use std::os::unix::fs::symlink;

    let dir = TempTestDir::new("holdout-symlinks");
    let profiles_dir = write_fast_profiles(&dir);

    // Unlabelled manifest inside a synthetic `holdout/` directory (no `"suite"`
    // field, so if opened it would default to `"custom"` rather than `"holdout"`).
    let unlabelled_manifest = r#"{
  "schema_version": 1,
  "name": "unlabelled-secret",
  "windows": { "warmup_ms": 500, "measurement_ms": 4000, "read_timeout_ms": 1500 },
  "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
  "collection": {
    "books": [{ "title": "Secret", "page_count": 2, "page_bytes": 512 }],
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "workload": {
    "requests": [{ "at_ms": 800, "reader_host": 1, "book": "Secret", "page": 1 }]
  }
}"#;
    let holdout_unlabelled = dir.write_file("holdout/unlabelled.json", unlabelled_manifest);
    // Also place an invalid-JSON file in holdout/ to prove the guard fires
    // BEFORE opening/parsing any file.
    let holdout_invalid = dir.write_file("holdout/not-even-json.json", "{ invalid json");
    let holdout_dir = dir.path("holdout");

    // 1. Directory symlink pointing to holdout/ must be rejected by both `smoke` and `full`.
    let dir_alias = dir.path("innocent-dir-alias");
    symlink(&holdout_dir, &dir_alias).expect("create dir symlink");
    for subcmd in ["smoke", "full"] {
        let res = run_cli(&[
            subcmd,
            "--scenarios-dir",
            dir_alias.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
        ]);
        assert!(
            !res.status.success(),
            "{subcmd} must reject directory symlink to holdout/"
        );
        let stderr = String::from_utf8_lossy(&res.stderr);
        assert!(
            stderr.contains("refusing to load holdout directory"),
            "{subcmd} should reject holdout directory alias before reading files, got:\n{stderr}"
        );
    }

    // 2. File symlink inside a clean smoke directory pointing to an unlabelled
    //    holdout manifest must be rejected by both `smoke` and `full` before opening it.
    let smoke_dir = dir.path("clean-smoke");
    fs::create_dir_all(&smoke_dir).expect("create clean-smoke dir");
    let file_alias = smoke_dir.join("alias.json");
    symlink(&holdout_unlabelled, &file_alias).expect("create file symlink");
    for subcmd in ["smoke", "full"] {
        let res = run_cli(&[
            subcmd,
            "--scenarios-dir",
            smoke_dir.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
        ]);
        assert!(
            !res.status.success(),
            "{subcmd} must reject symlinked unlabelled holdout manifest"
        );
        let stderr = String::from_utf8_lossy(&res.stderr);
        assert!(
            stderr.contains("refusing to load holdout manifest"),
            "{subcmd} should reject holdout manifest symlink before opening it, got:\n{stderr}"
        );
    }

    // 3. Chained symlink (file -> dir_alias -> holdout/not-even-json.json) fails
    //    on holdout isolation rather than JSON parsing, proving the file is never read.
    let chain_dir = dir.path("chain-smoke");
    fs::create_dir_all(&chain_dir).expect("create chain-smoke dir");
    let chain_alias = chain_dir.join("chained.json");
    symlink(dir_alias.join("not-even-json.json"), &chain_alias).expect("create chained symlink");
    assert!(holdout_invalid.exists());
    let chain_res = run_cli(&[
        "smoke",
        "--scenarios-dir",
        chain_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
    ]);
    assert!(!chain_res.status.success());
    let chain_stderr = String::from_utf8_lossy(&chain_res.stderr);
    assert!(
        chain_stderr.contains("refusing to load holdout manifest"),
        "chained symlink must be rejected before parsing JSON, got:\n{chain_stderr}"
    );
}

#[test]
fn holdout_rejects_reserved_smoke_and_full_tuning_seeds_across_all_sources() {
    let dir = TempTestDir::new("holdout-disjoint-seeds");
    let profiles_dir = write_fast_profiles(&dir);

    let make_holdout_manifest = |seeds_field: &str| {
        format!(
            r#"{{
  "schema_version": 1,
  "name": "syn-holdout-seed-check",
  "suite": "holdout",
  "seed_set_id": "holdout-v1",
  {seeds_field}
  "windows": {{ "warmup_ms": 500, "measurement_ms": 4000, "read_timeout_ms": 1500 }},
  "hosts": {{
    "count": 3,
    "storage_budget_bytes": 1048576,
    "cohorts": [
      {{ "cohort": "fiber", "count": 1 }},
      {{ "cohort": "broadband", "count": 1 }},
      {{ "cohort": "mobile", "count": 1 }}
    ]
  }},
  "collection": {{
    "books": [{{ "title": "Civic Notes", "page_count": 2, "page_bytes": 512 }}],
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  }},
  "workload": {{
    "requests": [{{ "at_ms": 800, "reader_host": 1, "book": "Civic Notes", "page": 1 }}]
  }}
}}"#
        )
    };

    // Valid holdout manifest for --extra-seeds and --seeds override tests.
    let valid_dir = dir.path("holdout-valid");
    dir.write_file(
        "holdout-valid/syn.json",
        &make_holdout_manifest(r#""seeds": [90000],"#),
    );

    // 1. `--extra-seeds` overlapping PR smoke (1000) and Full ADR (10000) is rejected.
    let extra_overlap = run_cli(&[
        "holdout",
        "--scenarios-dir",
        valid_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--extra-seeds",
        "1000,10000",
    ]);
    assert!(!extra_overlap.status.success());
    let stderr = String::from_utf8_lossy(&extra_overlap.stderr);
    assert!(
        stderr.contains("PR smoke tuning range") && stderr.contains("Full ADR tuning range"),
        "expected both reserved ranges in error, got:\n{stderr}"
    );

    // 2. `--seeds` override overlapping PR smoke or Full ADR is rejected.
    for bad_seed in ["1004", "1099", "10019", "10999"] {
        let res = run_cli(&[
            "holdout",
            "--scenarios-dir",
            valid_dir.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
            "--seeds",
            bad_seed,
        ]);
        assert!(
            !res.status.success(),
            "holdout --seeds {bad_seed} must be rejected"
        );
        assert!(
            String::from_utf8_lossy(&res.stderr).contains("disjoint from ADR 0008 tuning"),
            "unexpected stderr for --seeds {bad_seed}: {}",
            String::from_utf8_lossy(&res.stderr)
        );
    }

    // 3. Manifest-declared seeds overlapping PR smoke or Full ADR are rejected.
    for (label, seeds_json) in [
        ("manifest-smoke", r#""seeds": [1000, 1001],"#),
        ("manifest-full", r#""seeds": [10000, 10001],"#),
    ] {
        let mdir = dir.path(label);
        dir.write_file(
            &format!("{label}/syn.json"),
            &make_holdout_manifest(seeds_json),
        );
        let res = run_cli(&[
            "holdout",
            "--scenarios-dir",
            mdir.to_str().unwrap(),
            "--profiles-dir",
            profiles_dir.to_str().unwrap(),
        ]);
        assert!(
            !res.status.success(),
            "holdout manifest ({label}) overlapping tuning seeds must be rejected"
        );
        assert!(
            String::from_utf8_lossy(&res.stderr).contains("disjoint from ADR 0008 tuning"),
            "unexpected stderr for {label}: {}",
            String::from_utf8_lossy(&res.stderr)
        );
    }

    // 4. Genuinely unseen CI seeds outside reserved ranges succeed cleanly.
    let ok_out = dir.path("holdout-unseen.json");
    let ok_res = run_cli(&[
        "holdout",
        "--scenarios-dir",
        valid_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--extra-seeds",
        "123456,95000",
        "--output",
        ok_out.to_str().unwrap(),
    ]);
    assert!(
        ok_res.status.success(),
        "genuinely unseen holdout extra seeds must succeed:\nstderr={}",
        String::from_utf8_lossy(&ok_res.stderr)
    );
    let parsed = parse_json(&ok_out);
    let seeds: Vec<u64> = parsed.as_object().unwrap()["provenance"]
        .as_object()
        .unwrap()["seeds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_u64().unwrap())
        .collect();
    assert_eq!(seeds, vec![90000, 123456, 95000]);
}

#[test]
fn multi_event_retirement_tracks_outstanding_orphans_without_double_counting_or_stale_bytes() {
    let dir = TempTestDir::new("multi-event-retirement");
    let profiles_dir = write_fast_profiles(&dir);
    let direct_path = profiles_dir.join("direct.json");

    let make_manifest = |name: &str, retirements_json: &str| {
        format!(
            r#"{{
  "schema_version": 1,
  "name": "{name}",
  "windows": {{
    "warmup_ms": 2500,
    "measurement_ms": 15500,
    "read_timeout_ms": 2000
  }},
  "hosts": {{
    "count": 3,
    "storage_budget_bytes": 65536,
    "reader_initial_cache": "empty"
  }},
  "dag": {{
    "depth": 2,
    "fan_out": 4,
    "leaf_count": 8,
    "leaf_bytes": 2048,
    "publish_mode": "keyed",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  }},
  "replication": {{
    "k_target": 3,
    "reconcile_interval_ms": 600,
    "initial_jitter_max_ms": 100,
    "wake_jitter_max_ms": 50,
    "discover_roots_from_peers": true,
    "accept_announced_roots": true,
    "volunteer_all_tracked_roots": true,
    "warmup_convergence_ms": 2500
  }},
  "edits": [
    {{
      "at_ms": 3500,
      "convergence_deadline_ms": 4000,
      "editor_host": 0,
      "subtree_prefix": [0],
      "mutation": "in_place",
      "pin_new_root": true
    }}
  ],
  "edition_retirements": [
    {retirements_json}
  ]
}}"#
        )
    };

    // Baseline single unpin_only event for reference exact orphan byte total X.
    let single_unpin = dir.write_file(
        "single-unpin.json",
        &make_manifest(
            "single-unpin",
            r#"{ "at_ms": 9000, "edition": 0, "mode": "unpin_only", "grace_period_ms": 1000, "remove_from_u_corpus": true }"#,
        ),
    );
    // Repeated unpin_only for the same edition and hosts must report X (not 2*X).
    let repeated_unpin = dir.write_file(
        "repeated-unpin.json",
        &make_manifest(
            "repeated-unpin",
            r#"{ "at_ms": 9000, "edition": 0, "mode": "unpin_only", "grace_period_ms": 1000, "remove_from_u_corpus": true },
    { "at_ms": 11000, "edition": 0, "mode": "unpin_only", "grace_period_ms": 1000, "remove_from_u_corpus": false }"#,
        ),
    );
    // unpin_only followed by collect_unreferenced on all hosts must report 0 remaining orphans
    // while preserving event 0's raw snapshot X and event 1's reclaimed bytes X.
    let unpin_then_collect = dir.write_file(
        "unpin-then-collect.json",
        &make_manifest(
            "unpin-then-collect",
            r#"{ "at_ms": 9000, "edition": 0, "mode": "unpin_only", "grace_period_ms": 1000, "remove_from_u_corpus": true },
    { "at_ms": 11000, "edition": 0, "mode": "collect_unreferenced", "grace_period_ms": 1000, "remove_from_u_corpus": false }"#,
        ),
    );
    // unpin_only on all 3 hosts followed by collect_unreferenced on hosts [0, 1] only
    // must leave exactly host 2's orphan bytes (X / 3) outstanding.
    let unpin_then_partial_collect = dir.write_file(
        "unpin-then-partial.json",
        &make_manifest(
            "unpin-then-partial",
            r#"{ "at_ms": 9000, "edition": 0, "mode": "unpin_only", "grace_period_ms": 1000, "remove_from_u_corpus": true },
    { "at_ms": 11000, "edition": 0, "hosts": [0, 1], "mode": "collect_unreferenced", "grace_period_ms": 1000, "remove_from_u_corpus": false }"#,
        ),
    );

    let run_one = |manifest: &Path, out_name: &str, scen_name: &str| {
        let out = dir.path(out_name);
        let res = run_cli(&[
            "run",
            "--scenario",
            manifest.to_str().unwrap(),
            "--profile",
            direct_path.to_str().unwrap(),
            "--seeds",
            "7601",
            "--output",
            out.to_str().unwrap(),
        ]);
        assert!(
            res.status.success(),
            "{scen_name} failed:\nstderr={}",
            String::from_utf8_lossy(&res.stderr)
        );
        let val = parse_json(&out);
        val.as_object().unwrap()["scenarios"].as_object().unwrap()[scen_name]
            .as_object()
            .unwrap()["direct"]
            .as_object()
            .unwrap()["dimensions"]
            .as_object()
            .unwrap()["hosting_cost"]
            .as_object()
            .unwrap()["diagnostics"]
            .as_object()
            .unwrap()["edition_retirements"]
            .clone()
    };

    let single = run_one(&single_unpin, "single.json", "single-unpin");
    let repeated = run_one(&repeated_unpin, "repeated.json", "repeated-unpin");
    let collected = run_one(&unpin_then_collect, "collected.json", "unpin-then-collect");
    let partial = run_one(
        &unpin_then_partial_collect,
        "partial.json",
        "unpin-then-partial",
    );

    let expected_orphan_bytes = single.as_object().unwrap()["total_remaining_orphaned_bytes"]
        .as_object()
        .unwrap()["median"]
        .as_u64()
        .unwrap();
    assert!(expected_orphan_bytes > 0);
    assert_eq!(expected_orphan_bytes % 3, 0);

    // Repeated unpin_only: aggregate is 1x (not 2x), while both raw per-event snapshots equal 1x.
    let rep_obj = repeated.as_object().unwrap();
    assert_eq!(
        rep_obj["total_remaining_orphaned_bytes"]
            .as_object()
            .unwrap()["median"]
            .as_u64(),
        Some(expected_orphan_bytes)
    );
    assert_eq!(
        rep_obj["total_bytes_reclaimed"].as_object().unwrap()["median"].as_u64(),
        Some(0)
    );
    let rep_events = rep_obj["per_seed_events"].as_array().unwrap()[0]
        .as_array()
        .unwrap();
    assert_eq!(rep_events.len(), 2);
    assert_eq!(
        rep_events[0].as_object().unwrap()["total_remaining_orphaned_bytes"].as_u64(),
        Some(expected_orphan_bytes)
    );
    assert_eq!(
        rep_events[1].as_object().unwrap()["total_remaining_orphaned_bytes"].as_u64(),
        Some(expected_orphan_bytes)
    );

    // unpin_only followed by collect_unreferenced: aggregate remaining drops to 0, reclaimed == X,
    // while event 0 raw snapshot preserves X and event 1 raw snapshot shows 0 remaining + X reclaimed.
    let col_obj = collected.as_object().unwrap();
    assert_eq!(
        col_obj["total_remaining_orphaned_bytes"]
            .as_object()
            .unwrap()["median"]
            .as_u64(),
        Some(0)
    );
    assert_eq!(
        col_obj["total_bytes_reclaimed"].as_object().unwrap()["median"].as_u64(),
        Some(expected_orphan_bytes)
    );
    let col_events = col_obj["per_seed_events"].as_array().unwrap()[0]
        .as_array()
        .unwrap();
    assert_eq!(col_events.len(), 2);
    assert_eq!(
        col_events[0].as_object().unwrap()["total_remaining_orphaned_bytes"].as_u64(),
        Some(expected_orphan_bytes)
    );
    assert_eq!(
        col_events[1].as_object().unwrap()["total_remaining_orphaned_bytes"].as_u64(),
        Some(0)
    );
    assert_eq!(
        col_events[1].as_object().unwrap()["total_bytes_reclaimed"].as_u64(),
        Some(expected_orphan_bytes)
    );

    // Partial collect on 2 of 3 hosts: 2/3 reclaimed, 1/3 still outstanding.
    let part_obj = partial.as_object().unwrap();
    assert_eq!(
        part_obj["total_bytes_reclaimed"].as_object().unwrap()["median"].as_u64(),
        Some((expected_orphan_bytes / 3) * 2)
    );
    assert_eq!(
        part_obj["total_remaining_orphaned_bytes"]
            .as_object()
            .unwrap()["median"]
            .as_u64(),
        Some(expected_orphan_bytes / 3)
    );
}
