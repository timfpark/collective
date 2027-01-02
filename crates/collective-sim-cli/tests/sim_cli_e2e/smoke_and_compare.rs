//! Committed Stage 2 scorecard artifact verification, compare failure
//! diagnostics, and `compare` CLI enforcement integration tests.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use crate::config::LoadedScenario;
use crate::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, direct_profile_json,
    discover_committed_json_files, repo_root, run_cli, sha256_hex_file, tor_profile_json,
};
use crate::json;

// Pin the v1 readers and renderers on fixed inputs, not the scores of future host builds.
fn assert_stage2_golden(out: &Output, json: &Path, code: i32, markdown_sha: &str, json_sha: &str) {
    assert_eq!(out.status.code(), Some(code));
    assert_eq!(crate::config::sha256_hex(&out.stdout), markdown_sha);
    assert_eq!(sha256_hex_file(json), json_sha);
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn pr_check_requires_the_installed_visits_and_rejects_schedule_overrides() {
    let temp = TempTestDir::new("missing-visits");
    let run = |extra: &[&str]| {
        Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["product-evidence", "check-pr", "--walkthrough-dir"])
            .arg(temp.path("absent"))
            .args(extra)
            .output()
            .unwrap()
    };
    let missing = run(&[]);
    assert_eq!(missing.status.code(), Some(1));
    let summary = String::from_utf8(missing.stdout).unwrap();
    assert!(summary.contains("separate from Stage 2") && summary.contains("Performance: advisory"));
    assert!(summary.contains("public-preview-v1") && summary.contains("missing"));
    assert!(summary.contains("not_scheduled") && !summary.contains("PASS"));
    assert!(String::from_utf8_lossy(&missing.stderr).contains("install_to_first_page_steps"));
    assert_eq!(run(&["--suite", "nightly"]).status.code(), Some(2));
}

#[test]
fn human_trials_emit_only_deterministic_aggregates_and_reject_scripted_or_private_input() {
    let dir = TempTestDir::new("human-trials");
    let run = |input: &str| {
        let path = dir.write_file("private-marker.json", input);
        run_cli(&[
            "product-evidence",
            "trials",
            "--input",
            path.to_str().unwrap(),
        ])
    };
    let fixture = include_str!("synthetic-trials.json");
    let out = run(fixture);
    assert_compare_succeeded("five synthetic attempts", &out);
    assert_eq!(out.stdout, run(fixture).stdout);
    let text = std::str::from_utf8(&out.stdout).unwrap();
    let report = TestJson::parse_and_assert_canonical_key_order(text);
    let summary = report.obj()["summary"].obj();
    assert_eq!(report.obj()["source"].as_str(), "synthetic");
    assert_eq!(
        report.obj()["product_evidence_case"].as_str(),
        "public-preview-v1"
    );
    assert_eq!(summary["cohort_status"].as_str(), "synthetic");
    assert_eq!(summary["unassisted_completions"].as_u64(), 3);
    assert_eq!(summary["incomplete_attempts"].as_u64(), 2);
    assert_eq!(summary["human_completion_rate"].as_f64(), 0.6);
    assert_eq!(summary["human_ttfp_p50_s"].as_u64(), 240);
    assert_eq!(summary["totals"].obj()["actions"].as_u64(), 20);
    let join = summary["by_step"].obj()["join"].obj();
    assert_eq!(join["errors"].as_u64(), 2);
    for key in ["help_requests", "interventions", "recoveries"] {
        assert_eq!(join[key].as_u64(), 1);
    }
    let copy = summary["comprehension"].obj()["copy_status"].obj();
    assert_eq!(copy["correct"].as_u64(), 2);
    assert_eq!(copy["incorrect"].as_u64(), 2);
    assert_eq!(copy["not_asked"].as_u64(), 1);
    for field in [
        "trials",
        "trial_id",
        "elapsed_s",
        "steps",
        "ci_scripted_duration_ms",
    ] {
        assert!(!text.contains(&format!("\"{field}\":")));
    }

    for invalid in [
        r#"{"source":"installed_preview","ci_scripted_duration_ms":12}"#.to_owned(),
        fixture.replacen("\"elapsed_s\": 240", "\"ci_scripted_duration_ms\": 240", 1),
        fixture.replacen(
            "\"trial_id\": 1",
            "\"trial_id\": 1, \"private-marker\": 1",
            1,
        ),
        r#"{"private-marker":1,"private-marker":2}"#.to_owned(),
        " ".repeat(65_537),
    ] {
        let rejected = run(&invalid);
        assert_eq!(rejected.status.code(), Some(1));
        assert!(rejected.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&rejected.stderr).contains("private-marker"));
    }
}

#[test]
fn product_evidence_round_trip_keeps_advisory_regressions_out_of_stage2() {
    let dir = TempTestDir::new("product-evidence");
    let control = dir.path("control.json");
    let candidate = dir.path("candidate.json");
    let comparison = dir.path("comparison.json");
    let run = |mode: &str, flags: &[&str]| {
        Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args([
                "product-evidence",
                mode,
                "--suite",
                "nightly",
                "--case",
                "synthetic-v1",
            ])
            .args(flags)
            .output()
            .unwrap()
    };
    let base = control.to_str().unwrap();
    let next = candidate.to_str().unwrap();
    assert_compare_succeeded("control", &run("collect", &["--control", "--output", base]));
    let collected = run("collect", &["--output", next]);
    assert_compare_succeeded("candidate", &collected);
    let checked = run("validate", &["--candidate", next]);
    assert_compare_succeeded("validate", &checked);
    assert_eq!(checked.stdout, collected.stdout);
    let report = fs::read_to_string(&candidate).unwrap();
    let evidence = TestJson::parse_and_assert_canonical_key_order(&report);
    assert_eq!(evidence.obj()["report_kind"].as_str(), "product_evidence");
    assert_eq!(
        evidence.obj()["build"].obj()["sha256"].as_str(),
        sha256_hex_file(Path::new(BIN_PATH))
    );
    let compared = run(
        "compare",
        &[
            "--baseline",
            base,
            "--candidate",
            next,
            "--json-out",
            comparison.to_str().unwrap(),
        ],
    );
    assert_compare_succeeded("advisory comparison", &compared);
    let markdown = String::from_utf8(compared.stdout).unwrap();
    assert!(markdown.contains("REGRESSED") && markdown.contains("IMPROVED"));
    assert!(!markdown.contains("PASS") && !markdown.contains("TARGET_MET"));
    let json =
        TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(comparison).unwrap());
    assert_eq!(
        json.obj()["candidate"].obj()["report_sha256"].as_str(),
        sha256_hex_file(&candidate)
    );

    let bad = dir.write_file(
        "bad.json",
        &report.replacen("\"rule_violations\": 0", "\"rule_violations\": 1", 1),
    );
    let rejected = run(
        "compare",
        &["--baseline", base, "--candidate", bad.to_str().unwrap()],
    );
    assert_eq!(rejected.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("INVARIANT_FAIL"));

    let root = repo_root();
    let smoke = root.join("scorecard/baselines/smoke.json");
    let thresholds = root.join("scorecard/thresholds.json");
    let v1 = smoke.to_str().unwrap();
    assert_eq!(run("validate", &["--candidate", v1]).status.code(), Some(1));
    let wrong_family = run_cli(&[
        "compare",
        "--baseline",
        v1,
        "--candidate",
        next,
        "--thresholds",
        thresholds.to_str().unwrap(),
    ]);
    assert_eq!(wrong_family.status.code(), Some(1));
    for (suite, case) in [("pr_smoke", "./producer"), ("holdout", "synthetic-v1")] {
        let invalid = run_cli(&[
            "product-evidence",
            "collect",
            "--suite",
            suite,
            "--case",
            case,
            "--output",
            next,
        ]);
        assert_eq!(invalid.status.code(), Some(2));
    }
    assert_eq!(
        run("collect", &["--output", next, "--seeds", "1000"])
            .status
            .code(),
        Some(2)
    );
    let invalid = run_cli(&[
        "product-evidence",
        "collect",
        "--suite",
        "pr_smoke",
        "--case",
        "access-revocation-v1",
        "--control",
        "--output",
        next,
    ]);
    assert_eq!(invalid.status.code(), Some(2));
    assert_eq!(fs::read_to_string(candidate).unwrap(), report);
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
        if suite_name == "pr_smoke" {
            assert_stage2_golden(
                &self_cmp,
                &self_cmp_json_path,
                0,
                "8b00c6bc0c5850852b7838767cdc6e5a73f79b48bbc03285572ef4e6a154f5d2",
                "c2179d5d23756a5f7a9c25feb342b74005f2cb81a0c5a46eabee4dc4800969be",
            );
        }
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

    let json_out = dir.path("floor-failure.json");
    let cmp_fail = run_cli(&[
        "compare",
        "--baseline",
        smoke_baseline_path.to_str().unwrap(),
        "--candidate",
        smoke_baseline_path.to_str().unwrap(),
        "--thresholds",
        tight_thresholds_path.to_str().unwrap(),
        "--json-out",
        json_out.to_str().unwrap(),
    ]);
    assert_stage2_golden(
        &cmp_fail,
        &json_out,
        1,
        "032b63a81a1d0a812720b9c64e58180d217affabd58836e0d418bad8043206c9",
        "a3bc73554e7df61294338ad070bc55f033e590c2b17d8fcb4e57a2382f20dd55",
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

    // A forged all-passed summary must not hide one corrupt acceptance.
    let corrupt = fs::read_to_string(&smoke_baseline_path).unwrap().replacen(
        "\"per_seed\": [0, 0, 0, 0, 0]",
        "\"per_seed\": [0, 0, 0, 1, 0]",
        1,
    );
    let candidate = dir.write_file("corrupt.json", &corrupt);
    let json_out = dir.path("invariant-failure.json");
    let invariant = run_cli(&[
        "compare",
        "--baseline",
        smoke_baseline_path.to_str().unwrap(),
        "--candidate",
        candidate.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
        "--json-out",
        json_out.to_str().unwrap(),
    ]);
    assert!(String::from_utf8_lossy(&invariant.stderr).contains("[INVARIANT_FAIL]"));
    assert_stage2_golden(
        &invariant,
        &json_out,
        1,
        "54abc5783f27f936ab6e7f2827a7a748c262807340934b784804458886b3255f",
        "7b9bc9257ba26320391216b738915172ca142e290a5ad252486cd1012ab61160",
    );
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
