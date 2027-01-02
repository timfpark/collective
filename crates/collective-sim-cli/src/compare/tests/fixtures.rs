//! Shared synthetic thresholds and scorecard report fixtures for `compare` unit tests.

use std::collections::BTreeMap;

use crate::compare::*;
use crate::json::JsonValue;
use crate::scorecard::{
    MIN_STEADY_STATE_WINDOW_NS, NANOS_PER_DAY, RatioMetricSummary, RatioPair, RatioPairU128,
    WideRatioMetricSummary, nanos_to_ms,
};

pub(super) fn sample_thresholds_json() -> &'static str {
    r#"{
  "active_stage": 1,
  "bootstrap_resamples": 1000,
  "bootstrap_seed": 20261223,
  "dimensions": {
"attack_survival": { "stage": 3, "status": "not_yet_active" },
"durability": { "stage": 2, "status": "not_yet_active" },
"ease_of_use": { "stage": 4, "status": "not_yet_active" },
"edit_cost": { "stage": 2, "status": "not_yet_active" },
"fairness": { "stage": 3, "status": "not_yet_active" },
"hosting_cost": { "stage": 2, "status": "not_yet_active" },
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
"stage1-opening-speed": {
  "direct": {
    "opening_speed": {
      "read_bandwidth_amplification": {
        "direction": "lower_is_better",
        "floor": 2.0,
        "target": 1.25,
        "unit": "ratio"
      },
      "read_success_rate": {
        "direction": "higher_is_better",
        "floor": 0.98,
        "target": 0.995,
        "unit": "rate",
        "worst_seed_floor": 0.95
      },
      "ttfp_p50_ms": {
        "direction": "lower_is_better",
        "floor": 250.0,
        "target": 120.0,
        "unit": "ms"
      },
      "ttfp_p95_ms": {
        "direction": "lower_is_better",
        "floor": 500.0,
        "target": 300.0,
        "unit": "ms"
      }
    }
  },
  "tor": {
    "opening_speed": {
      "read_bandwidth_amplification": {
        "direction": "lower_is_better",
        "floor": 2.0,
        "target": 1.25,
        "unit": "ratio"
      },
      "read_success_rate": {
        "direction": "higher_is_better",
        "floor": 0.98,
        "target": 0.995,
        "unit": "rate",
        "worst_seed_floor": 0.95
      },
      "ttfp_p50_ms": {
        "direction": "lower_is_better",
        "floor": 5000.0,
        "target": 1200.0,
        "unit": "ms"
      },
      "ttfp_p95_ms": {
        "direction": "lower_is_better",
        "floor": 10000.0,
        "target": 2500.0,
        "unit": "ms"
      }
    }
  }
}
  },
  "schema_version": 1
}"#
}

pub(super) fn make_report(
    scenario_sha: &str,
    direct_p95_ns: [u64; 5],
    direct_counts: [[u64; 2]; 5],
    corrupt_per_seed: [u64; 5],
) -> ParsedScorecardReport {
    let mut p95_sorted = direct_p95_ns;
    p95_sorted.sort_unstable();
    let med_ns = p95_sorted[2];
    let p25_ns = p95_sorted[1];
    let p75_ns = p95_sorted[3];
    let worst_ns = p95_sorted[4];

    let rsr = RatioMetricSummary::higher_is_better(
        direct_counts
            .iter()
            .map(|[n, d]| RatioPair::new(*n, *d))
            .collect(),
    );
    let corrupt_total: u64 = corrupt_per_seed.iter().sum();
    let corrupt_max: u64 = corrupt_per_seed.iter().copied().max().unwrap_or(0);
    let all_passed = corrupt_total == 0;

    let make_profile = |p95_med: u64,
                        p95_p25: u64,
                        p95_p75: u64,
                        p95_worst: u64,
                        p95_arr: [u64; 5],
                        counts: [[u64; 2]; 5],
                        rsr_sum: &RatioMetricSummary,
                        corrupt_arr: [u64; 5],
                        c_tot: u64,
                        c_max: u64,
                        ok: bool| {
        let mut fps = BTreeMap::new();
        for s in 1000..=1004u64 {
            fps.insert(s, format!("{:064x}", s));
        }
        let mut metrics = BTreeMap::new();
        metrics.insert(
            "ttfp_p50_ms".to_owned(),
            ParsedMetricData {
                unit: None,
                raw_kind: RawMetricKind::DurationNsMs,
                raw_per_seed: RawPerSeedValues::U64(vec![
                    Some(90_000_000),
                    Some(95_000_000),
                    Some(100_000_000),
                    Some(105_000_000),
                    Some(110_000_000),
                ]),
                median: Some(100.0),
                p25: Some(95.0),
                p75: Some(105.0),
                worst: Some(110.0),
                censored: false,
                unmeasurable: false,
                per_seed: vec![
                    Some(90.0),
                    Some(95.0),
                    Some(100.0),
                    Some(105.0),
                    Some(110.0),
                ],
                recovery_completed: None,
                per_seed_recovery_completed: None,
                edit_converged: None,
                per_seed_edit_converged: None,
                byte_ns_denominators: None,
                traffic_raw_bytes: None,
            },
        );
        metrics.insert(
            "ttfp_p95_ms".to_owned(),
            ParsedMetricData {
                unit: None,
                raw_kind: RawMetricKind::DurationNsMs,
                raw_per_seed: RawPerSeedValues::U64(p95_arr.into_iter().map(Some).collect()),
                median: Some(nanos_to_ms(p95_med)),
                p25: Some(nanos_to_ms(p95_p25)),
                p75: Some(nanos_to_ms(p95_p75)),
                worst: Some(nanos_to_ms(p95_worst)),
                censored: false,
                unmeasurable: false,
                per_seed: p95_arr.into_iter().map(|v| Some(nanos_to_ms(v))).collect(),
                recovery_completed: None,
                per_seed_recovery_completed: None,
                edit_converged: None,
                per_seed_edit_converged: None,
                byte_ns_denominators: None,
                traffic_raw_bytes: None,
            },
        );
        metrics.insert(
            "read_success_rate".to_owned(),
            ParsedMetricData {
                unit: None,
                raw_kind: RawMetricKind::RatioCounts,
                raw_per_seed: RawPerSeedValues::RatioU64(
                    counts
                        .into_iter()
                        .map(|[n, d]| RatioPair::new(n, d))
                        .collect(),
                ),
                median: rsr_sum.median,
                p25: rsr_sum.p25,
                p75: rsr_sum.p75,
                worst: rsr_sum.worst,
                censored: false,
                unmeasurable: false,
                per_seed: counts
                    .into_iter()
                    .map(|[n, d]| RatioPair::new(n, d).as_f64())
                    .collect(),
                recovery_completed: None,
                per_seed_recovery_completed: None,
                edit_converged: None,
                per_seed_edit_converged: None,
                byte_ns_denominators: None,
                traffic_raw_bytes: None,
            },
        );
        metrics.insert(
            "read_bandwidth_amplification".to_owned(),
            ParsedMetricData {
                unit: None,
                raw_kind: RawMetricKind::RatioBytes,
                raw_per_seed: RawPerSeedValues::RatioU64(vec![
                    RatioPair::new(140, 100),
                    RatioPair::new(145, 100),
                    RatioPair::new(150, 100),
                    RatioPair::new(160, 100),
                    RatioPair::new(170, 100),
                ]),
                median: Some(1.5),
                p25: Some(1.4),
                p75: Some(1.6),
                worst: Some(1.7),
                censored: false,
                unmeasurable: false,
                per_seed: vec![Some(1.4), Some(1.45), Some(1.5), Some(1.6), Some(1.7)],
                recovery_completed: None,
                per_seed_recovery_completed: None,
                edit_converged: None,
                per_seed_edit_converged: None,
                byte_ns_denominators: None,
                traffic_raw_bytes: None,
            },
        );

        let mut dimensions = BTreeMap::new();
        for (name, stage) in ALL_DIMENSIONS {
            if stage == 1 {
                dimensions.insert(
                    name.to_owned(),
                    ParsedDimension {
                        status: DimensionStatus::Active,
                        metrics: metrics.clone(),
                        recovery_completed: None,
                        per_seed_recovery_completed: None,
                        edit_converged: None,
                        per_seed_edit_converged: None,
                    },
                );
            } else {
                dimensions.insert(
                    name.to_owned(),
                    ParsedDimension {
                        status: DimensionStatus::NotYetActive,
                        metrics: BTreeMap::new(),
                        recovery_completed: None,
                        per_seed_recovery_completed: None,
                        edit_converged: None,
                        per_seed_edit_converged: None,
                    },
                );
            }
        }

        ParsedProfileEntry {
            trace_fingerprints: fps,
            safety_invariants: ParsedSafetyInvariants {
                all_passed: ok,
                corrupt_accepted_count: ParsedInvariantCounter {
                    total: c_tot,
                    max: c_max,
                    per_seed: corrupt_arr.to_vec(),
                },
                storage_budget_violations: ParsedInvariantCounter {
                    total: 0,
                    max: 0,
                    per_seed: vec![0; 5],
                },
                pinned_eviction_count: ParsedInvariantCounter {
                    total: 0,
                    max: 0,
                    per_seed: vec![0; 5],
                },
                duplicate_seed_trace_check: Some(ParsedDuplicateSeedCheck {
                    all_passed: true,
                    per_seed: (1000..=1004u64).map(|s| (s, true)).collect(),
                }),
            },
            dimensions,
        }
    };

    let ok_counts = [[100, 100]; 5];
    let ok_rsr = RatioMetricSummary::higher_is_better(vec![RatioPair::new(100, 100); 5]);
    let tor_p95 = [
        2_000_000_000,
        2_100_000_000,
        2_200_000_000,
        2_300_000_000,
        2_400_000_000,
    ];

    let mut profiles = BTreeMap::new();
    profiles.insert(
        "direct".to_owned(),
        make_profile(
            med_ns,
            p25_ns,
            p75_ns,
            worst_ns,
            direct_p95_ns,
            direct_counts,
            &rsr,
            corrupt_per_seed,
            corrupt_total,
            corrupt_max,
            all_passed,
        ),
    );
    profiles.insert(
        "tor".to_owned(),
        make_profile(
            tor_p95[2], tor_p95[1], tor_p95[3], tor_p95[4], tor_p95, ok_counts, &ok_rsr, [0; 5], 0,
            0, true,
        ),
    );

    let mut scenarios = BTreeMap::new();
    scenarios.insert("stage1-opening-speed".to_owned(), profiles);

    ParsedScorecardReport {
        provenance: ParsedProvenance {
            simulator_version: "0.1.0".to_owned(),
            suite: "pr_smoke".to_owned(),
            scenario_manifest_sha256: scenario_sha.to_owned(),
            link_profile_sha256: "b".repeat(64),
            scenario_manifests_sha256: None,
            link_profiles_sha256: None,
            seed_set_id: "pr-smoke-v1".to_owned(),
            seeds: vec![1000, 1001, 1002, 1003, 1004],
        },
        scenarios,
    }
}

pub(super) fn stage2_focused_thresholds_json() -> &'static str {
    r#"{
  "active_stage": 2,
  "bootstrap_resamples": 10000,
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
"stage1-opening-speed": {
  "direct": {
    "opening_speed": {
      "read_bandwidth_amplification": { "direction": "lower_is_better", "floor": 2.0, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.25, "unit": "ratio" },
      "read_success_rate": { "direction": "higher_is_better", "floor": 0.96, "min_practical_effect_abs": 0.005, "min_practical_effect_rel": 0.02, "target": 0.995, "unit": "rate", "worst_seed_floor": 0.94 },
      "ttfp_p50_ms": { "direction": "lower_is_better", "floor": 300.0, "min_practical_effect_abs": 5.0, "min_practical_effect_rel": 0.02, "target": 100.0, "unit": "ms" },
      "ttfp_p95_ms": { "direction": "lower_is_better", "floor": 800.0, "min_practical_effect_abs": 5.0, "min_practical_effect_rel": 0.02, "target": 300.0, "unit": "ms" }
    }
  },
  "tor": {
    "opening_speed": {
      "read_bandwidth_amplification": { "direction": "lower_is_better", "floor": 2.0, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.25, "unit": "ratio" },
      "read_success_rate": { "direction": "higher_is_better", "floor": 0.96, "min_practical_effect_abs": 0.005, "min_practical_effect_rel": 0.02, "target": 0.995, "unit": "rate", "worst_seed_floor": 0.94 },
      "ttfp_p50_ms": { "direction": "lower_is_better", "floor": 12000.0, "min_practical_effect_abs": 5.0, "min_practical_effect_rel": 0.02, "target": 1200.0, "unit": "ms" },
      "ttfp_p95_ms": { "direction": "lower_is_better", "floor": 20000.0, "min_practical_effect_abs": 5.0, "min_practical_effect_rel": 0.02, "target": 2500.0, "unit": "ms" }
    }
  }
},
"stage2-departures": {
  "direct": {
    "durability": {
      "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "min_practical_effect_abs": 0.001, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
      "recovery_time_s": { "direction": "lower_is_better", "floor": 30.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 10.0, "unit": "s" },
      "time_below_k2_s": { "direction": "lower_is_better", "floor": 10.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 2.0, "unit": "s" }
    },
    "hosting_cost": {
      "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 4.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 3.2, "unit": "GB/GB" },
      "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 2.0, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.0, "unit": "GB/GB" },
      "traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.0, "unit": "GB/GB/day" }
    }
  },
  "dual": {
    "durability": {
      "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "min_practical_effect_abs": 0.001, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
      "recovery_time_s": { "direction": "lower_is_better", "floor": 45.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 15.0, "unit": "s" },
      "time_below_k2_s": { "direction": "lower_is_better", "floor": 15.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 3.0, "unit": "s" }
    },
    "hosting_cost": {
      "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 4.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 3.2, "unit": "GB/GB" },
      "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 2.5, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.2, "unit": "GB/GB" },
      "traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 10.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.8, "unit": "GB/GB/day" }
    }
  },
  "tor": {
    "durability": {
      "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "min_practical_effect_abs": 0.001, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
      "recovery_time_s": { "direction": "lower_is_better", "floor": 60.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 20.0, "unit": "s" },
      "time_below_k2_s": { "direction": "lower_is_better", "floor": 20.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 5.0, "unit": "s" }
    },
    "hosting_cost": {
      "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 4.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 3.2, "unit": "GB/GB" },
      "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 2.5, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.2, "unit": "GB/GB" },
      "traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 10.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.8, "unit": "GB/GB/day" }
    }
  }
},
"stage2-edits": {
  "direct": {
    "edit_cost": {
      "bytes_sent_per_edit_p50": { "direction": "lower_is_better", "floor": 20000.0, "min_practical_effect_abs": 256.0, "min_practical_effect_rel": 0.02, "target": 10000.0, "unit": "bytes" },
      "bytes_sent_per_edit_p95": { "direction": "lower_is_better", "floor": 30000.0, "min_practical_effect_abs": 256.0, "min_practical_effect_rel": 0.02, "target": 15000.0, "unit": "bytes" },
      "edit_propagation_time_p50_s": { "direction": "lower_is_better", "floor": 10.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 2.0, "unit": "s" },
      "edit_propagation_time_p95_s": { "direction": "lower_is_better", "floor": 15.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 4.0, "unit": "s" },
      "shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "min_practical_effect_abs": 1.0, "target": 3.0, "unit": "objects_pre_sharding" },
      "shards_changed_per_edit_p95": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 1.0, "target": 4.0, "unit": "objects_pre_sharding" }
    }
  },
  "tor": {
    "edit_cost": {
      "bytes_sent_per_edit_p50": { "direction": "lower_is_better", "floor": 25000.0, "min_practical_effect_abs": 256.0, "min_practical_effect_rel": 0.02, "target": 12000.0, "unit": "bytes" },
      "bytes_sent_per_edit_p95": { "direction": "lower_is_better", "floor": 35000.0, "min_practical_effect_abs": 256.0, "min_practical_effect_rel": 0.02, "target": 18000.0, "unit": "bytes" },
      "edit_propagation_time_p50_s": { "direction": "lower_is_better", "floor": 20.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 5.0, "unit": "s" },
      "edit_propagation_time_p95_s": { "direction": "lower_is_better", "floor": 30.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 10.0, "unit": "s" },
      "shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "min_practical_effect_abs": 1.0, "target": 3.0, "unit": "objects_pre_sharding" },
      "shards_changed_per_edit_p95": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 1.0, "target": 4.0, "unit": "objects_pre_sharding" }
    }
  }
}
  },
  "schema_version": 1
}"#
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_stage2_suite_report_json(
    seeds: &[u64],
    open_direct_p50_ns: &[u64],
    open_tor_p50_ns: &[u64],
    open_direct_rsr: &[[u64; 2]],
    dur_loss_bytes: &[[u64; 2]],
    dur_rec_ns: &[Option<u64>],
    dur_k2_ns: &[Option<u64>],
    edit_changed_p50: &[Option<u64>],
    edit_bytes_p50: &[Option<u64>],
    edit_prop_p50_ns: &[Option<u64>],
    edit_unit: &str,
) -> String {
    use crate::scorecard::{
        DurationSecondsMetricSummary, LatencyMetricSummary, ScalarU64MetricSummary,
    };

    let n = seeds.len();
    let make_safety = || {
        let mut per_seed_dup = BTreeMap::new();
        for &s in seeds {
            per_seed_dup.insert(s.to_string(), JsonValue::Bool(true));
        }
        let mut dup = BTreeMap::new();
        dup.insert("all_passed".to_owned(), JsonValue::Bool(true));
        dup.insert("per_seed".to_owned(), JsonValue::Object(per_seed_dup));
        let zero_counter = || {
            let mut m = BTreeMap::new();
            m.insert("max".to_owned(), JsonValue::uint(0));
            m.insert(
                "per_seed".to_owned(),
                JsonValue::Array(vec![JsonValue::uint(0); n]),
            );
            m.insert("total".to_owned(), JsonValue::uint(0));
            JsonValue::Object(m)
        };
        let mut s = BTreeMap::new();
        s.insert("all_passed".to_owned(), JsonValue::Bool(true));
        s.insert("corrupt_accepted_count".to_owned(), zero_counter());
        s.insert(
            "duplicate_seed_trace_check".to_owned(),
            JsonValue::Object(dup),
        );
        s.insert("pinned_eviction_count".to_owned(), zero_counter());
        s.insert("storage_budget_violations".to_owned(), zero_counter());
        JsonValue::Object(s)
    };
    let make_fps = || {
        let mut m = BTreeMap::new();
        for &s in seeds {
            m.insert(s.to_string(), JsonValue::string(format!("{s:064x}")));
        }
        JsonValue::Object(m)
    };
    let nya = || {
        let mut m = BTreeMap::new();
        m.insert("status".to_owned(), JsonValue::string("not_yet_active"));
        JsonValue::Object(m)
    };
    let make_open_dim = |p50_ns: &[u64], rsr_pairs: &[[u64; 2]]| {
        let p50 = LatencyMetricSummary::from_per_seed(
            p50_ns.iter().copied().map(Some).collect(),
            vec![false; n],
        );
        let p95 = LatencyMetricSummary::from_per_seed(
            p50_ns.iter().map(|&v| Some(v + 50_000_000)).collect(),
            vec![false; n],
        );
        let rsr = RatioMetricSummary::higher_is_better(
            rsr_pairs
                .iter()
                .map(|[num, den]| RatioPair::new(*num, *den))
                .collect(),
        );
        let amp = RatioMetricSummary::lower_is_better(vec![RatioPair::new(130, 100); n]);
        let mut metrics = BTreeMap::new();
        metrics.insert(
            "read_bandwidth_amplification".to_owned(),
            amp.to_json("per_seed_bytes"),
        );
        metrics.insert(
            "read_success_rate".to_owned(),
            rsr.to_json("per_seed_counts"),
        );
        metrics.insert("ttfp_p50_ms".to_owned(), p50.to_json());
        metrics.insert("ttfp_p95_ms".to_owned(), p95.to_json());
        let mut dim = BTreeMap::new();
        dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
        dim.insert("status".to_owned(), JsonValue::string("active"));
        JsonValue::Object(dim)
    };
    let make_dur_dim = |loss: &[[u64; 2]], rec: &[Option<u64>], k2: &[Option<u64>]| {
        let dlf = RatioMetricSummary::lower_is_better(
            loss.iter().map(|[l, p]| RatioPair::new(*l, *p)).collect(),
        );
        let rec_sum = DurationSecondsMetricSummary::from_per_seed(rec.to_vec());
        let k2_sum = DurationSecondsMetricSummary::from_per_seed(k2.to_vec());
        let per_seed_rc: Vec<bool> = rec.iter().map(Option::is_some).collect();
        let all_rc = per_seed_rc.iter().all(|&b| b);

        let mut rec_map = rec_sum.to_json_map();
        rec_map.insert(
            "per_seed_recovery_completed".to_owned(),
            JsonValue::Array(per_seed_rc.iter().copied().map(JsonValue::Bool).collect()),
        );
        rec_map.insert("recovery_completed".to_owned(), JsonValue::Bool(all_rc));

        let mut metrics = BTreeMap::new();
        metrics.insert(
            "data_loss_fraction".to_owned(),
            dlf.to_json("per_seed_bytes"),
        );
        metrics.insert("recovery_time_s".to_owned(), JsonValue::Object(rec_map));
        metrics.insert(
            "time_below_k2_s".to_owned(),
            JsonValue::Object(k2_sum.to_json_map()),
        );
        let mut diag = BTreeMap::new();
        diag.insert(
            "pre_depart_bytes_per_seed".to_owned(),
            JsonValue::Array(loss.iter().map(|[_, p]| JsonValue::uint(*p)).collect()),
        );
        diag.insert(
            "verifiable_surviving_bytes_per_seed".to_owned(),
            JsonValue::Array(
                loss.iter()
                    .map(|[l, p]| JsonValue::uint(p.saturating_sub(*l)))
                    .collect(),
            ),
        );
        let mut dim = BTreeMap::new();
        dim.insert("diagnostics".to_owned(), JsonValue::Object(diag));
        dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
        dim.insert("recovery_completed".to_owned(), JsonValue::Bool(all_rc));
        dim.insert("status".to_owned(), JsonValue::string("active"));
        JsonValue::Object(dim)
    };
    let make_hc_dim = || {
        let win_ns = MIN_STEADY_STATE_WINDOW_NS; // 0.25 days (6h) -> u128 > u64::MAX
        let u_corpus: u128 = 1_000_000;
        let u_den: u128 = u_corpus * u128::from(win_ns);
        let st_pairs = vec![RatioPairU128::new(3_300_000u128 * u128::from(win_ns), u_den); n];
        let wire_egress: u64 = 200_000;
        let wire_ingress: u64 = 300_000;
        let wire_total: u64 = wire_egress + wire_ingress;
        let tr_pairs =
            vec![RatioPairU128::new(u128::from(wire_total) * u128::from(win_ns), u_den); n];
        let eg_pairs =
            vec![RatioPairU128::new(u128::from(wire_egress) * u128::from(win_ns), u_den); n];
        let in_pairs =
            vec![RatioPairU128::new(u128::from(wire_ingress) * u128::from(win_ns), u_den); n];

        let day_pairs =
            vec![RatioPairU128::new(u128::from(wire_total) * u128::from(NANOS_PER_DAY), u_den); n];
        let day_eg =
            vec![RatioPairU128::new(u128::from(wire_egress) * u128::from(NANOS_PER_DAY), u_den); n];
        let day_in =
            vec![
                RatioPairU128::new(u128::from(wire_ingress) * u128::from(NANOS_PER_DAY), u_den);
                n
            ];

        let build_traffic =
            |tot: Vec<RatioPairU128>, eg: Vec<RatioPairU128>, ing: Vec<RatioPairU128>| {
                let mut eg_m =
                    WideRatioMetricSummary::lower_is_better(eg).to_json_map("per_seed_byte_ns");
                eg_m.insert(
                    "per_seed_bytes".to_owned(),
                    JsonValue::Array(vec![JsonValue::uint(wire_egress); n]),
                );
                let mut in_m =
                    WideRatioMetricSummary::lower_is_better(ing).to_json_map("per_seed_byte_ns");
                in_m.insert(
                    "per_seed_bytes".to_owned(),
                    JsonValue::Array(vec![JsonValue::uint(wire_ingress); n]),
                );
                let mut m =
                    WideRatioMetricSummary::lower_is_better(tot).to_json_map("per_seed_byte_ns");
                m.insert("egress".to_owned(), JsonValue::Object(eg_m));
                m.insert("ingress".to_owned(), JsonValue::Object(in_m));
                m.insert(
                    "per_seed_wire_bytes".to_owned(),
                    JsonValue::Array(vec![JsonValue::uint(wire_total); n]),
                );
                JsonValue::Object(m)
            };

        let mut metrics = BTreeMap::new();
        metrics.insert(
            "storage_gb_per_useful_gb".to_owned(),
            WideRatioMetricSummary::lower_is_better(st_pairs).to_json("per_seed_byte_ns"),
        );
        metrics.insert(
            "traffic_gb_per_useful_gb".to_owned(),
            build_traffic(tr_pairs, eg_pairs, in_pairs),
        );
        metrics.insert(
            "traffic_gb_per_useful_gb_per_day".to_owned(),
            build_traffic(day_pairs, day_eg, day_in),
        );
        let mut diag = BTreeMap::new();
        diag.insert(
            "steady_state_daily_rate_applicable".to_owned(),
            JsonValue::Bool(true),
        );
        diag.insert("window_duration_ns".to_owned(), JsonValue::uint(win_ns));
        let mut dim = BTreeMap::new();
        dim.insert("diagnostics".to_owned(), JsonValue::Object(diag));
        dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
        dim.insert("status".to_owned(), JsonValue::string("active"));
        JsonValue::Object(dim)
    };
    let make_edit_dim = |ch: &[Option<u64>],
                         by: &[Option<u64>],
                         pr: &[Option<u64>],
                         unit_str: &str| {
        let per_seed_conv: Vec<bool> = pr.iter().map(Option::is_some).collect();
        let all_conv = per_seed_conv.iter().all(|&b| b);
        let ch_p50 = ScalarU64MetricSummary::from_per_seed(ch.to_vec());
        let ch_p95 =
            ScalarU64MetricSummary::from_per_seed(ch.iter().map(|v| v.map(|x| x + 1)).collect());
        let by_p50 = ScalarU64MetricSummary::from_per_seed(by.to_vec());
        let by_p95 =
            ScalarU64MetricSummary::from_per_seed(by.iter().map(|v| v.map(|x| x + 500)).collect());
        let pr_p50 = DurationSecondsMetricSummary::from_per_seed(pr.to_vec());
        let pr_p95 = DurationSecondsMetricSummary::from_per_seed(
            pr.iter().map(|v| v.map(|x| x + 500_000_000)).collect(),
        );
        let conv_arr =
            || JsonValue::Array(per_seed_conv.iter().copied().map(JsonValue::Bool).collect());
        let mut pr50_m = pr_p50.to_json_map();
        pr50_m.insert("edit_converged".to_owned(), JsonValue::Bool(all_conv));
        pr50_m.insert("per_seed_edit_converged".to_owned(), conv_arr());
        pr50_m.insert("unit".to_owned(), JsonValue::string("s"));
        let mut pr95_m = pr_p95.to_json_map();
        pr95_m.insert("edit_converged".to_owned(), JsonValue::Bool(all_conv));
        pr95_m.insert("per_seed_edit_converged".to_owned(), conv_arr());
        pr95_m.insert("unit".to_owned(), JsonValue::string("s"));

        let mut metrics = BTreeMap::new();
        metrics.insert(
            "bytes_sent_per_edit_p50".to_owned(),
            JsonValue::Object(by_p50.to_json_map("per_seed_bytes", "bytes")),
        );
        metrics.insert(
            "bytes_sent_per_edit_p95".to_owned(),
            JsonValue::Object(by_p95.to_json_map("per_seed_bytes", "bytes")),
        );
        metrics.insert(
            "edit_propagation_time_p50_s".to_owned(),
            JsonValue::Object(pr50_m),
        );
        metrics.insert(
            "edit_propagation_time_p95_s".to_owned(),
            JsonValue::Object(pr95_m),
        );
        metrics.insert(
            "shards_changed_per_edit_p50".to_owned(),
            JsonValue::Object(ch_p50.to_json_map("per_seed_counts", unit_str)),
        );
        metrics.insert(
            "shards_changed_per_edit_p95".to_owned(),
            JsonValue::Object(ch_p95.to_json_map("per_seed_counts", unit_str)),
        );
        let mut scheduled_counts = Vec::with_capacity(n);
        let mut committed_counts = Vec::with_capacity(n);
        let mut converged_counts = Vec::with_capacity(n);
        let mut per_seed_edits_json = Vec::with_capacity(n);
        for i in 0..n {
            let is_committed = ch[i].is_some();
            let is_converged = is_committed && by[i].is_some() && pr[i].is_some();
            scheduled_counts.push(JsonValue::uint(2));
            committed_counts.push(JsonValue::uint(if is_committed { 2 } else { 0 }));
            converged_counts.push(JsonValue::uint(if is_converged { 2 } else { 0 }));
            let build_rec = |idx: u64, ch_delta: u64, by_delta: u64, pr_delta: u64| {
                let oc = ch[i].map(|v| v + ch_delta);
                let bs = if is_converged {
                    by[i].map(|v| v + by_delta)
                } else {
                    None
                };
                let pns = if is_converged {
                    pr[i].map(|v| v + pr_delta)
                } else {
                    None
                };
                let obs_tx = bs.unwrap_or(100);
                let obs_ctrl = obs_tx / 10;
                let obs_pay = obs_tx - obs_ctrl;
                let mut e = BTreeMap::new();
                e.insert("bytes_sent_per_edit".to_owned(), JsonValue::opt_uint(bs));
                e.insert("committed".to_owned(), JsonValue::Bool(is_committed));
                e.insert("converged".to_owned(), JsonValue::Bool(is_converged));
                e.insert("edit_index".to_owned(), JsonValue::uint(idx));
                e.insert("k_target".to_owned(), JsonValue::uint(2));
                e.insert(
                    "new_object_bytes".to_owned(),
                    JsonValue::opt_uint(oc.map(|v| v.saturating_mul(1024))),
                );
                e.insert("objects_changed".to_owned(), JsonValue::opt_uint(oc));
                e.insert(
                    "observed_control_tx_bytes".to_owned(),
                    JsonValue::uint(obs_ctrl),
                );
                e.insert(
                    "observed_payload_tx_bytes".to_owned(),
                    JsonValue::uint(obs_pay),
                );
                e.insert("observed_tx_bytes".to_owned(), JsonValue::uint(obs_tx));
                e.insert(
                    "propagation_duration_ns".to_owned(),
                    JsonValue::opt_uint(pns),
                );
                e.insert(
                    "scheduled_at_ns".to_owned(),
                    JsonValue::uint((idx + 1) * 1_000_000_000),
                );
                JsonValue::Object(e)
            };
            per_seed_edits_json.push(JsonValue::Array(vec![
                build_rec(0, 0, 0, 0),
                build_rec(1, 1, 500, 500_000_000),
            ]));
        }
        let mut diag = BTreeMap::new();
        diag.insert(
            "committed_edits_per_seed".to_owned(),
            JsonValue::Array(committed_counts),
        );
        diag.insert(
            "converged_edits_per_seed".to_owned(),
            JsonValue::Array(converged_counts),
        );
        diag.insert(
            "per_seed_edits".to_owned(),
            JsonValue::Array(per_seed_edits_json),
        );
        diag.insert(
            "scheduled_edits_per_seed".to_owned(),
            JsonValue::Array(scheduled_counts),
        );
        let mut dim = BTreeMap::new();
        dim.insert("diagnostics".to_owned(), JsonValue::Object(diag));
        dim.insert("edit_converged".to_owned(), JsonValue::Bool(all_conv));
        dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
        dim.insert("per_seed_edit_converged".to_owned(), conv_arr());
        dim.insert("status".to_owned(), JsonValue::string("active"));
        JsonValue::Object(dim)
    };
    let make_profile = |open: Option<JsonValue>,
                        dur: Option<JsonValue>,
                        hc: Option<JsonValue>,
                        ec: Option<JsonValue>| {
        let mut dims = BTreeMap::new();
        dims.insert("attack_survival".to_owned(), nya());
        dims.insert("durability".to_owned(), dur.unwrap_or_else(&nya));
        dims.insert("ease_of_use".to_owned(), nya());
        dims.insert("edit_cost".to_owned(), ec.unwrap_or_else(&nya));
        dims.insert("fairness".to_owned(), nya());
        dims.insert("hosting_cost".to_owned(), hc.unwrap_or_else(&nya));
        dims.insert("opening_speed".to_owned(), open.unwrap_or_else(&nya));
        dims.insert("privacy".to_owned(), nya());
        let mut entry = BTreeMap::new();
        entry.insert("dimensions".to_owned(), JsonValue::Object(dims));
        entry.insert("safety_invariants".to_owned(), make_safety());
        entry.insert("trace_fingerprints".to_owned(), make_fps());
        JsonValue::Object(entry)
    };

    let ok_rsr = vec![[100, 100]; n];
    let mut s_open = BTreeMap::new();
    s_open.insert(
        "direct".to_owned(),
        make_profile(
            Some(make_open_dim(open_direct_p50_ns, open_direct_rsr)),
            None,
            None,
            None,
        ),
    );
    s_open.insert(
        "tor".to_owned(),
        make_profile(
            Some(make_open_dim(open_tor_p50_ns, &ok_rsr)),
            None,
            None,
            None,
        ),
    );

    let ok_loss = vec![[0, 10_000]; n];
    let ok_rec = vec![Some(5_000_000_000); n];
    let ok_k2 = vec![Some(1_000_000_000); n];
    let mut s_dur = BTreeMap::new();
    s_dur.insert(
        "direct".to_owned(),
        make_profile(
            None,
            Some(make_dur_dim(dur_loss_bytes, dur_rec_ns, dur_k2_ns)),
            Some(make_hc_dim()),
            None,
        ),
    );
    s_dur.insert(
        "tor".to_owned(),
        make_profile(
            None,
            Some(make_dur_dim(&ok_loss, &ok_rec, &ok_k2)),
            Some(make_hc_dim()),
            None,
        ),
    );
    s_dur.insert(
        "dual".to_owned(),
        make_profile(
            None,
            Some(make_dur_dim(&ok_loss, &ok_rec, &ok_k2)),
            Some(make_hc_dim()),
            None,
        ),
    );

    let ok_ch = vec![Some(3); n];
    let ok_by = vec![Some(8_000); n];
    let ok_pr = vec![Some(2_000_000_000); n];
    let mut s_edit = BTreeMap::new();
    s_edit.insert(
        "direct".to_owned(),
        make_profile(
            None,
            None,
            None,
            Some(make_edit_dim(
                edit_changed_p50,
                edit_bytes_p50,
                edit_prop_p50_ns,
                edit_unit,
            )),
        ),
    );
    s_edit.insert(
        "tor".to_owned(),
        make_profile(
            None,
            None,
            None,
            Some(make_edit_dim(
                &ok_ch,
                &ok_by,
                &ok_pr,
                PRE_SHARDING_OBJECTS_UNIT,
            )),
        ),
    );

    let mut scenarios = BTreeMap::new();
    scenarios.insert("stage1-opening-speed".to_owned(), JsonValue::Object(s_open));
    scenarios.insert("stage2-departures".to_owned(), JsonValue::Object(s_dur));
    scenarios.insert("stage2-edits".to_owned(), JsonValue::Object(s_edit));

    let mut prov = BTreeMap::new();
    prov.insert(
        "link_profile_sha256".to_owned(),
        JsonValue::string("b".repeat(64)),
    );
    prov.insert(
        "scenario_manifest_sha256".to_owned(),
        JsonValue::string("a".repeat(64)),
    );
    prov.insert(
        "seed_set_id".to_owned(),
        JsonValue::string("stage2-test-v1"),
    );
    prov.insert(
        "seeds".to_owned(),
        JsonValue::Array(seeds.iter().copied().map(JsonValue::uint).collect()),
    );
    prov.insert("simulator_version".to_owned(), JsonValue::string("0.1.0"));
    prov.insert("suite".to_owned(), JsonValue::string("full_adr"));

    let mut root = BTreeMap::new();
    root.insert(
        "non_simulated_refs".to_owned(),
        JsonValue::Array(Vec::new()),
    );
    root.insert("provenance".to_owned(), JsonValue::Object(prov));
    root.insert("scenarios".to_owned(), JsonValue::Object(scenarios));
    root.insert("schema_version".to_owned(), JsonValue::uint(1));
    JsonValue::Object(root).to_canonical_pretty().expect("json")
}
