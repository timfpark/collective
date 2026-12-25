//! Stage 1 comparison, provenance drift, zero-tolerance safety invariants,
//! threshold coverage rules, and raw-vs-display floor boundary tests.

use std::collections::BTreeMap;

use crate::compare::engine::evaluate_safety_invariants;
use crate::compare::exact::ExactPairedDelta;
use crate::compare::stats::compute_paired_delta_from_exact;
use crate::compare::*;
use crate::json::JsonValue;

use super::fixtures::{make_report, sample_thresholds_json};

#[test]
fn matching_baseline_passes_and_emits_markdown_without_composite_score() {
    let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
    let sha = "a".repeat(64);
    let p95 = [
        300_000_000,
        310_000_000,
        320_000_000,
        330_000_000,
        340_000_000,
    ];
    let base = make_report(&sha, p95, [[100, 100]; 5], [0; 5]);
    let cand = base.clone();

    let cmp = compare_scorecards(&base, &cand, &thresholds, CompareOptions::default())
        .expect("comparison succeeds");
    assert!(cmp.passed);
    let md = cmp.render_markdown();
    assert!(md.contains("`direct`"));
    assert!(md.contains("`tor`"));
    assert!(md.contains("`NOT_YET_ACTIVE`"));
    assert!(md.contains("Overall Verdict:** `PASS`"));
}

#[test]
fn detects_provenance_drift_unless_audit_mode_enabled() {
    let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
    let p95 = [300_000_000; 5];
    let base = make_report(&"a".repeat(64), p95, [[100, 100]; 5], [0; 5]);
    let cand = make_report(&"c".repeat(64), p95, [[100, 100]; 5], [0; 5]);

    let err = compare_scorecards(&base, &cand, &thresholds, CompareOptions::default())
        .expect_err("provenance mismatch must fail");
    assert!(matches!(err, CompareError::ProvenanceMismatch(_)));
    assert!(err.to_string().contains("scenario_manifest_sha256"));

    let audit = compare_scorecards(
        &base,
        &cand,
        &thresholds,
        CompareOptions {
            allow_rebaseline_audit: true,
        },
    )
    .expect("rebaseline audit mode allows drifted provenance");
    assert!(audit.passed);
    assert!(audit.render_markdown().contains("REBASELINE_AUDIT"));
}

#[test]
fn fails_on_median_floor_worst_seed_floor_and_corrupt_accepted_invariant() {
    let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
    let sha = "a".repeat(64);
    let base = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0; 5]);

    // 1. Latency median floor breach (> 500ms).
    let slow_cand = make_report(&sha, [600_000_000; 5], [[100, 100]; 5], [0; 5]);
    let slow_cmp = compare_scorecards(&base, &slow_cand, &thresholds, CompareOptions::default())
        .expect("comparison executes");
    assert!(!slow_cmp.passed);
    assert!(slow_cmp.metric_rows.iter().any(|r| r.profile == "direct"
        && r.metric == "ttfp_p95_ms"
        && r.status == MetricStatus::FloorFail));

    // 2. read_success_rate worst-seed floor breach (median 99% >= 98%, worst 94% < 95%).
    let worst_seed_cand = make_report(
        &sha,
        [300_000_000; 5],
        [[94, 100], [99, 100], [99, 100], [100, 100], [100, 100]],
        [0; 5],
    );
    let ws_cmp = compare_scorecards(
        &base,
        &worst_seed_cand,
        &thresholds,
        CompareOptions::default(),
    )
    .expect("comparison executes");
    assert!(!ws_cmp.passed);
    assert!(ws_cmp.metric_rows.iter().any(|r| r.profile == "direct"
        && r.metric == "read_success_rate"
        && r.status == MetricStatus::FloorFail));

    // 3. Zero-tolerance corrupt_accepted_count > 0 on one seed.
    let corrupt_cand = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0, 0, 1, 0, 0]);
    let corrupt_cmp =
        compare_scorecards(&base, &corrupt_cand, &thresholds, CompareOptions::default())
            .expect("comparison executes");
    assert!(!corrupt_cmp.passed);
    assert!(
        corrupt_cmp
            .invariant_checks
            .iter()
            .any(|c| c.profile == "direct" && c.status == MetricStatus::InvariantFail)
    );
}

#[test]
fn bootstrap_ci_is_bit_for_bit_deterministic() {
    let base = [
        Some(100.0),
        Some(110.0),
        Some(120.0),
        Some(130.0),
        Some(140.0),
    ];
    let cand = [
        Some(90.0),
        Some(95.0),
        Some(115.0),
        Some(125.0),
        Some(120.0),
    ];
    let exact_deltas: Vec<ExactPairedDelta> = base
        .iter()
        .zip(cand.iter())
        .map(|(b, c)| ExactPairedDelta::Float(c.unwrap() - b.unwrap()))
        .collect();
    let (first, _, _, _) = compute_paired_delta_from_exact(
        &exact_deltas,
        RawMetricKind::DurationNsMs,
        MetricUnit::Milliseconds,
        10_000,
        DEFAULT_BOOTSTRAP_SEED,
        "s",
        "direct",
        "opening_speed",
        "ttfp_p95_ms",
    )
    .expect("paired delta");
    let (second, _, _, _) = compute_paired_delta_from_exact(
        &exact_deltas,
        RawMetricKind::DurationNsMs,
        MetricUnit::Milliseconds,
        10_000,
        DEFAULT_BOOTSTRAP_SEED,
        "s",
        "direct",
        "opening_speed",
        "ttfp_p95_ms",
    )
    .expect("paired delta");
    assert_eq!(first, second);
    assert!(first.ci95_low <= first.median_delta);
    assert!(first.median_delta <= first.ci95_high);
    assert!(first.median_delta < 0.0);
}

#[test]
fn changed_candidate_within_floors_passes_and_reports_nonzero_delta() {
    let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
    let sha = "a".repeat(64);
    let base = make_report(
        &sha,
        [
            320_000_000,
            330_000_000,
            340_000_000,
            350_000_000,
            360_000_000,
        ],
        [[100, 100]; 5],
        [0; 5],
    );
    let mut cand = make_report(
        &sha,
        [
            290_000_000,
            300_000_000,
            310_000_000,
            320_000_000,
            330_000_000,
        ],
        [[100, 100]; 5],
        [0; 5],
    );
    // Simulate changed trace fingerprints from a legitimate protocol edit.
    for fp in cand
        .scenarios
        .get_mut("stage1-opening-speed")
        .unwrap()
        .get_mut("direct")
        .unwrap()
        .trace_fingerprints
        .values_mut()
    {
        *fp = "f".repeat(64);
    }

    let cmp = compare_scorecards(&base, &cand, &thresholds, CompareOptions::default())
        .expect("comparison executes");
    assert!(cmp.passed);

    let p95_row = cmp
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "ttfp_p95_ms")
        .expect("direct ttfp_p95_ms row");
    assert_eq!(p95_row.status, MetricStatus::Pass);
    let delta = p95_row.paired_delta.expect("paired delta");
    assert!((delta.median_delta - (-30.0)).abs() < 1e-9);

    let direct_inv = cmp
        .invariant_checks
        .iter()
        .find(|c| c.profile == "direct")
        .expect("direct invariant row");
    assert_eq!(direct_inv.status, MetricStatus::Pass);
    assert_eq!(direct_inv.trace_fingerprints_changed_from_baseline, 5);
}

#[test]
fn duplicate_seed_check_rejects_failure_and_missing_check_on_non_first_seed() {
    let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
    let sha = "a".repeat(64);
    let base = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0; 5]);

    // 1. Failure on non-first seed (1003) fails comparison even when seed 1000 passed.
    let mut failed_non_first = base.clone();
    let dup_fail = failed_non_first
        .scenarios
        .get_mut("stage1-opening-speed")
        .unwrap()
        .get_mut("tor")
        .unwrap()
        .safety_invariants
        .duplicate_seed_trace_check
        .as_mut()
        .unwrap();
    dup_fail.per_seed.insert(1003, false);
    let fail_cmp = compare_scorecards(
        &base,
        &failed_non_first,
        &thresholds,
        CompareOptions::default(),
    )
    .expect("comparison executes");
    assert!(!fail_cmp.passed);
    let tor_inv = fail_cmp
        .invariant_checks
        .iter()
        .find(|c| c.profile == "tor")
        .unwrap();
    assert_eq!(tor_inv.status, MetricStatus::InvariantFail);
    assert_eq!(tor_inv.duplicate_seed_check_passed, Some(false));
    assert!(
        tor_inv
            .failure_reasons
            .iter()
            .any(|r| r.contains("failed on seed 1003")),
        "expected seed 1003 failure reason, got: {:?}",
        tor_inv.failure_reasons
    );

    // 2. Missing check on non-first seed (1004) fails comparison even when all_passed is true.
    let mut missing_non_first = base.clone();
    let dup_missing = missing_non_first
        .scenarios
        .get_mut("stage1-opening-speed")
        .unwrap()
        .get_mut("direct")
        .unwrap()
        .safety_invariants
        .duplicate_seed_trace_check
        .as_mut()
        .unwrap();
    dup_missing.per_seed.remove(&1004);
    let miss_cmp = compare_scorecards(
        &base,
        &missing_non_first,
        &thresholds,
        CompareOptions::default(),
    )
    .expect("comparison executes");
    assert!(!miss_cmp.passed);
    let direct_inv = miss_cmp
        .invariant_checks
        .iter()
        .find(|c| c.profile == "direct")
        .unwrap();
    assert_eq!(direct_inv.status, MetricStatus::InvariantFail);
    assert_eq!(direct_inv.duplicate_seed_check_passed, Some(false));
    assert!(
        direct_inv
            .failure_reasons
            .iter()
            .any(|r| r.contains("missing duplicate-seed trace determinism check for seed 1004")),
        "expected seed 1004 missing reason, got: {:?}",
        direct_inv.failure_reasons
    );
}

#[test]
fn require_trace_determinism_false_is_rejected_and_cannot_bypass_replay_check() {
    // 1. Thresholds JSON explicitly setting require_trace_determinism=false is rejected.
    let disabled_json = sample_thresholds_json().replacen(
        "\"require_trace_determinism\": true",
        "\"require_trace_determinism\": false",
        1,
    );
    assert_ne!(disabled_json, sample_thresholds_json());
    let err = ThresholdsConfig::parse_str(&disabled_json)
        .expect_err("require_trace_determinism=false must be rejected");
    assert!(
        err.to_string().contains("require_trace_determinism"),
        "expected require_trace_determinism validation error, got: {err}"
    );

    let sha = "a".repeat(64);
    let base = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0; 5]);

    // Candidate missing non-first seed 1004 while aggregate flags remain true.
    let mut missing_1004 = base.clone();
    missing_1004
        .scenarios
        .get_mut("stage1-opening-speed")
        .unwrap()
        .get_mut("direct")
        .unwrap()
        .safety_invariants
        .duplicate_seed_trace_check
        .as_mut()
        .unwrap()
        .per_seed
        .remove(&1004);

    // Candidate with failed non-first seed 1003 while aggregate flags remain true.
    let mut failed_1003 = base.clone();
    failed_1003
        .scenarios
        .get_mut("stage1-opening-speed")
        .unwrap()
        .get_mut("tor")
        .unwrap()
        .safety_invariants
        .duplicate_seed_trace_check
        .as_mut()
        .unwrap()
        .per_seed
        .insert(1003, false);

    // 2. Programmatically mutated ThresholdsConfig with require_trace_determinism=false
    //    is rejected before comparison can pass.
    let mut disabled_thresholds =
        ThresholdsConfig::parse_str(sample_thresholds_json()).expect("valid thresholds");
    disabled_thresholds
        .safety_invariants
        .require_trace_determinism = false;
    for cand in [&missing_1004, &failed_1003] {
        let cmp_err =
            compare_scorecards(&base, cand, &disabled_thresholds, CompareOptions::default())
                .expect_err("compare must reject require_trace_determinism=false");
        assert!(
            cmp_err.to_string().contains("require_trace_determinism"),
            "expected require_trace_determinism error, got: {cmp_err}"
        );
    }

    // 3. Even inside evaluate_safety_invariants directly, replay evidence is
    //    enforced unconditionally regardless of the struct flag.
    let disabled_rules = SafetyInvariantThresholds {
        corrupt_accepted_count_max: 0,
        storage_budget_violations_max: 0,
        pinned_eviction_count_max: 0,
        require_trace_determinism: false,
    };
    let seeds = [1000, 1001, 1002, 1003, 1004];
    let base_direct = &base.scenarios["stage1-opening-speed"]["direct"];
    let miss_direct = &missing_1004.scenarios["stage1-opening-speed"]["direct"];
    let miss_inv = evaluate_safety_invariants(
        "stage1-opening-speed",
        "direct",
        base_direct,
        miss_direct,
        &seeds,
        disabled_rules,
    );
    assert_eq!(miss_inv.status, MetricStatus::InvariantFail);
    assert_eq!(miss_inv.duplicate_seed_check_passed, Some(false));
    assert!(
        miss_inv
            .failure_reasons
            .iter()
            .any(|r| r.contains("missing duplicate-seed trace determinism check for seed 1004")),
        "expected missing seed 1004 failure reason, got: {:?}",
        miss_inv.failure_reasons
    );

    let base_tor = &base.scenarios["stage1-opening-speed"]["tor"];
    let fail_tor = &failed_1003.scenarios["stage1-opening-speed"]["tor"];
    let fail_inv = evaluate_safety_invariants(
        "stage1-opening-speed",
        "tor",
        base_tor,
        fail_tor,
        &seeds,
        disabled_rules,
    );
    assert_eq!(fail_inv.status, MetricStatus::InvariantFail);
    assert_eq!(fail_inv.duplicate_seed_check_passed, Some(false));
    assert!(
        fail_inv
            .failure_reasons
            .iter()
            .any(|r| r.contains("failed on seed 1003")),
        "expected failed seed 1003 failure reason, got: {:?}",
        fail_inv.failure_reasons
    );
}

#[test]
fn thresholds_and_compare_reject_missing_tor_empty_profile_missing_metric_and_uncovered_scenario() {
    // 1. Missing Tor profile.
    let mut parsed_val = JsonValue::parse(sample_thresholds_json()).unwrap();
    if let JsonValue::Object(root) = &mut parsed_val
        && let Some(JsonValue::Object(scenarios)) = root.get_mut("scenarios")
        && let Some(JsonValue::Object(stage1)) = scenarios.get_mut("stage1-opening-speed")
    {
        stage1.remove("tor");
    }
    let no_tor_json = parsed_val.to_canonical_pretty().unwrap();
    let err = ThresholdsConfig::parse_str(&no_tor_json)
        .expect_err("missing tor profile must be rejected");
    assert!(
        err.to_string().contains("tor"),
        "expected missing tor error, got: {err}"
    );

    // 2. Empty profile block.
    let mut empty_prof_val = JsonValue::parse(sample_thresholds_json()).unwrap();
    if let JsonValue::Object(root) = &mut empty_prof_val
        && let Some(JsonValue::Object(scenarios)) = root.get_mut("scenarios")
        && let Some(JsonValue::Object(stage1)) = scenarios.get_mut("stage1-opening-speed")
    {
        stage1.insert("tor".to_owned(), JsonValue::Object(BTreeMap::new()));
    }
    let empty_prof_json = empty_prof_val.to_canonical_pretty().unwrap();
    let err = ThresholdsConfig::parse_str(&empty_prof_json)
        .expect_err("empty profile block must be rejected");
    assert!(
        err.to_string().contains("empty"),
        "expected empty profile error, got: {err}"
    );

    // 3. Missing read_success_rate reliability metric.
    let mut no_rsr_val = JsonValue::parse(sample_thresholds_json()).unwrap();
    if let JsonValue::Object(root) = &mut no_rsr_val
        && let Some(JsonValue::Object(scenarios)) = root.get_mut("scenarios")
        && let Some(JsonValue::Object(stage1)) = scenarios.get_mut("stage1-opening-speed")
        && let Some(JsonValue::Object(direct)) = stage1.get_mut("direct")
        && let Some(JsonValue::Object(os)) = direct.get_mut("opening_speed")
    {
        os.remove("read_success_rate");
    }
    let no_rsr_json = no_rsr_val.to_canonical_pretty().unwrap();
    let err = ThresholdsConfig::parse_str(&no_rsr_json)
        .expect_err("missing read_success_rate must be rejected");
    assert!(
        err.to_string().contains("read_success_rate"),
        "expected missing read_success_rate error, got: {err}"
    );

    // 4. Programmatically constructed ThresholdsConfig missing Tor cannot bypass compare.
    let mut incomplete = ThresholdsConfig::parse_str(sample_thresholds_json()).unwrap();
    incomplete
        .scenarios
        .get_mut("stage1-opening-speed")
        .unwrap()
        .remove("tor");
    let sha = "a".repeat(64);
    let base = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0; 5]);
    let err = compare_scorecards(&base, &base, &incomplete, CompareOptions::default())
        .expect_err("compare must reject incomplete thresholds missing tor");
    assert!(err.to_string().contains("tor"));

    // 5. Extra scenario in candidate omitted from thresholds cannot bypass safety/floor checks.
    let valid_thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).unwrap();
    let mut extra_cand = base.clone();
    let extra_profiles = extra_cand.scenarios["stage1-opening-speed"].clone();
    extra_cand
        .scenarios
        .insert("stage1-uncovered".to_owned(), extra_profiles);
    let err = compare_scorecards(
        &base,
        &extra_cand,
        &valid_thresholds,
        CompareOptions::default(),
    )
    .expect_err("uncovered candidate scenario must be rejected");
    assert!(err.to_string().contains("stage1-uncovered"));
}

#[test]
fn raw_measurements_govern_floor_and_target_boundaries_over_rounded_display_floats() {
    let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
    let sha = "a".repeat(64);

    let build_json_report = |p95_display_median: &str,
                             p95_raw_ns: u64,
                             rsr_display_median: &str,
                             rsr_display_worst: &str,
                             rsr_counts_json: &str| {
        format!(
            r#"{{
  "non_simulated_refs": [],
  "provenance": {{
"link_profile_sha256": "{}",
"scenario_manifest_sha256": "{sha}",
"seed_set_id": "pr-smoke-v1",
"seeds": [1000, 1001, 1002, 1003, 1004],
"simulator_version": "0.1.0",
"suite": "pr_smoke"
  }},
  "scenarios": {{
"stage1-opening-speed": {{
  "direct": {{
    "dimensions": {{
      "attack_survival": {{ "status": "not_yet_active" }},
      "durability": {{ "status": "not_yet_active" }},
      "ease_of_use": {{ "status": "not_yet_active" }},
      "edit_cost": {{ "status": "not_yet_active" }},
      "fairness": {{ "status": "not_yet_active" }},
      "hosting_cost": {{ "status": "not_yet_active" }},
      "opening_speed": {{
        "metrics": {{
          "read_bandwidth_amplification": {{
            "median": 1.5,
            "p25": 1.5,
            "p75": 1.5,
            "per_seed_bytes": [[150, 100], [150, 100], [150, 100], [150, 100], [150, 100]],
            "unmeasurable": false,
            "worst": 1.5
          }},
          "read_success_rate": {{
            "median": {rsr_display_median},
            "per_seed_counts": {rsr_counts_json},
            "unmeasurable": false,
            "worst": {rsr_display_worst}
          }},
          "ttfp_p50_ms": {{
            "censored": false,
            "median": 100.0,
            "median_ns": 100000000,
            "p25": 100.0,
            "p25_ns": 100000000,
            "p75": 100.0,
            "p75_ns": 100000000,
            "per_seed_censored": [false, false, false, false, false],
            "per_seed_ns": [100000000, 100000000, 100000000, 100000000, 100000000],
            "unmeasurable": false,
            "worst": 100.0,
            "worst_ns": 100000000
          }},
          "ttfp_p95_ms": {{
            "censored": false,
            "median": {p95_display_median},
            "median_ns": {p95_raw_ns},
            "p25": {p95_display_median},
            "p25_ns": {p95_raw_ns},
            "p75": {p95_display_median},
            "p75_ns": {p95_raw_ns},
            "per_seed_censored": [false, false, false, false, false],
            "per_seed_ns": [{p95_raw_ns}, {p95_raw_ns}, {p95_raw_ns}, {p95_raw_ns}, {p95_raw_ns}],
            "unmeasurable": false,
            "worst": {p95_display_median},
            "worst_ns": {p95_raw_ns}
          }}
        }},
        "status": "active"
      }},
      "privacy": {{ "status": "not_yet_active" }}
    }},
    "safety_invariants": {{
      "all_passed": true,
      "corrupt_accepted_count": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }},
      "duplicate_seed_trace_check": {{
        "all_passed": true,
        "per_seed": {{ "1000": true, "1001": true, "1002": true, "1003": true, "1004": true }}
      }},
      "pinned_eviction_count": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }},
      "storage_budget_violations": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }}
    }},
    "trace_fingerprints": {{
      "1000": "{fp}", "1001": "{fp}", "1002": "{fp}", "1003": "{fp}", "1004": "{fp}"
    }}
  }},
  "tor": {{
    "dimensions": {{
      "attack_survival": {{ "status": "not_yet_active" }},
      "durability": {{ "status": "not_yet_active" }},
      "ease_of_use": {{ "status": "not_yet_active" }},
      "edit_cost": {{ "status": "not_yet_active" }},
      "fairness": {{ "status": "not_yet_active" }},
      "hosting_cost": {{ "status": "not_yet_active" }},
      "opening_speed": {{
        "metrics": {{
          "read_bandwidth_amplification": {{
            "median": 1.5,
            "p25": 1.5,
            "p75": 1.5,
            "per_seed_bytes": [[150, 100], [150, 100], [150, 100], [150, 100], [150, 100]],
            "unmeasurable": false,
            "worst": 1.5
          }},
          "read_success_rate": {{
            "median": 1.0,
            "per_seed_counts": [[100, 100], [100, 100], [100, 100], [100, 100], [100, 100]],
            "unmeasurable": false,
            "worst": 1.0
          }},
          "ttfp_p50_ms": {{
            "censored": false,
            "median": 1000.0,
            "median_ns": 1000000000,
            "per_seed_censored": [false, false, false, false, false],
            "per_seed_ns": [1000000000, 1000000000, 1000000000, 1000000000, 1000000000],
            "unmeasurable": false,
            "worst": 1000.0,
            "worst_ns": 1000000000
          }},
          "ttfp_p95_ms": {{
            "censored": false,
            "median": 2000.0,
            "median_ns": 2000000000,
            "per_seed_censored": [false, false, false, false, false],
            "per_seed_ns": [2000000000, 2000000000, 2000000000, 2000000000, 2000000000],
            "unmeasurable": false,
            "worst": 2000.0,
            "worst_ns": 2000000000
          }}
        }},
        "status": "active"
      }},
      "privacy": {{ "status": "not_yet_active" }}
    }},
    "safety_invariants": {{
      "all_passed": true,
      "corrupt_accepted_count": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }},
      "duplicate_seed_trace_check": {{
        "all_passed": true,
        "per_seed": {{ "1000": true, "1001": true, "1002": true, "1003": true, "1004": true }}
      }},
      "pinned_eviction_count": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }},
      "storage_budget_violations": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }}
    }},
    "trace_fingerprints": {{
      "1000": "{fp}", "1001": "{fp}", "1002": "{fp}", "1003": "{fp}", "1004": "{fp}"
    }}
  }}
}}
  }},
  "schema_version": 1
}}"#,
            "b".repeat(64),
            fp = "c".repeat(64),
        )
    };

    let base = ParsedScorecardReport::parse_str(&build_json_report(
        "300.0",
        300_000_000,
        "1.0",
        "1.0",
        "[[100, 100], [100, 100], [100, 100], [100, 100], [100, 100]]",
    ))
    .expect("baseline parses");

    // 1. Raw direct p95 median = 500_000_001 ns (> 500 ms floor), recorded display = 500.0 ms.
    let p95_breach_cand = ParsedScorecardReport::parse_str(&build_json_report(
        "500.0",
        500_000_001,
        "1.0",
        "1.0",
        "[[100, 100], [100, 100], [100, 100], [100, 100], [100, 100]]",
    ))
    .expect("rounded display float within consistency tolerance parses");
    let p95_cmp = compare_scorecards(
        &base,
        &p95_breach_cand,
        &thresholds,
        CompareOptions::default(),
    )
    .expect("comparison executes");
    assert!(!p95_cmp.passed);
    let p95_row = p95_cmp
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "ttfp_p95_ms")
        .unwrap();
    assert_eq!(p95_row.status, MetricStatus::FloorFail);
    assert_eq!(p95_row.candidate_median, Some(500.000001));
    assert!(
        p95_row
            .failure_reason
            .as_deref()
            .is_some_and(|m| m.contains("500.000001 ms")),
        "expected precise failure reason, got: {:?}",
        p95_row.failure_reason
    );

    // 2. Raw read_success_rate worst = 9499999/10000000 (< 0.95 worst_seed_floor),
    //    recorded display worst = 0.95.
    let rsr_worst_cand = ParsedScorecardReport::parse_str(&build_json_report(
        "300.0",
        300_000_000,
        "0.99",
        "0.95",
        "[[9499999, 10000000], [99, 100], [99, 100], [100, 100], [100, 100]]",
    ))
    .expect("rounded worst display float parses");
    let rsr_worst_cmp = compare_scorecards(
        &base,
        &rsr_worst_cand,
        &thresholds,
        CompareOptions::default(),
    )
    .expect("comparison executes");
    assert!(!rsr_worst_cmp.passed);
    let rsr_row = rsr_worst_cmp
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "read_success_rate")
        .unwrap();
    assert_eq!(rsr_row.status, MetricStatus::FloorFail);
    assert!(
        rsr_row
            .failure_reason
            .as_deref()
            .is_some_and(|m| m.contains("worst_seed_floor")),
        "expected worst_seed_floor failure reason, got: {:?}",
        rsr_row.failure_reason
    );

    // 3. Raw read_success_rate median = 9799999/10000000 (< 0.98 floor),
    //    recorded display median = 0.98.
    let rsr_med_cand = ParsedScorecardReport::parse_str(&build_json_report(
        "300.0",
        300_000_000,
        "0.98",
        "0.9799999",
        "[[9799999, 10000000], [9799999, 10000000], [9799999, 10000000], [99, 100], [100, 100]]",
    ))
    .expect("rounded median display float parses");
    let rsr_med_cmp =
        compare_scorecards(&base, &rsr_med_cand, &thresholds, CompareOptions::default())
            .expect("comparison executes");
    assert!(!rsr_med_cmp.passed);
    assert!(rsr_med_cmp.metric_rows.iter().any(|r| {
        r.profile == "direct"
            && r.metric == "read_success_rate"
            && r.status == MetricStatus::FloorFail
    }));

    // 4. Target boundary: raw p95 median = 300_000_001 ns (> 300 ms target, <= 500 ms floor),
    //    recorded display = 300.0 ms -> PASS (not TARGET_MET).
    let target_cand = ParsedScorecardReport::parse_str(&build_json_report(
        "300.0",
        300_000_001,
        "1.0",
        "1.0",
        "[[100, 100], [100, 100], [100, 100], [100, 100], [100, 100]]",
    ))
    .expect("rounded target display float parses");
    let target_cmp =
        compare_scorecards(&base, &target_cand, &thresholds, CompareOptions::default())
            .expect("comparison executes");
    assert!(target_cmp.passed);
    let target_row = target_cmp
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "ttfp_p95_ms")
        .unwrap();
    assert_eq!(target_row.status, MetricStatus::Pass);
}
