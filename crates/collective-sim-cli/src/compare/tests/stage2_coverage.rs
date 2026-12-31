//! Stage 2 Dimensions 1–4 partial-suite coverage, dual-profile and floor edge
//! cases, raw unit compatibility, and contradictory report validation tests.

use std::collections::BTreeMap;

use crate::compare::*;
use crate::json::JsonValue;
use crate::scorecard::{
    MIN_STEADY_STATE_WINDOW_NS, PRE_SHARDING_OBJECTS_UNIT, RatioPairU128, WideRatioMetricSummary,
};

use super::fixtures::{build_stage2_suite_report_json, stage2_focused_thresholds_json};

#[test]
fn dimensions_1_to_4_partial_suite_coverage_dual_profile_and_missing_profile_rules() {
    let thresholds = ThresholdsConfig::parse_str(stage2_focused_thresholds_json())
        .expect("focused Stage 2 suite thresholds must validate");
    let seeds = [1000, 1001, 1002, 1003, 1004];
    let report_json = build_stage2_suite_report_json(
        &seeds,
        &[100_000_000; 5],
        &[10_000_000_000; 5],
        &[[99, 100]; 5],
        &[[0, 10_000]; 5],
        &[Some(5_000_000_000); 5],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(8_000); 5],
        &[Some(2_000_000_000); 5],
        PRE_SHARDING_OBJECTS_UNIT,
    );
    let base = ParsedScorecardReport::parse_str(&report_json).expect("base parses");
    let cmp = compare_scorecards(&base, &base, &thresholds, CompareOptions::default())
        .expect("Stage 2 focused suite compares cleanly");
    assert!(cmp.passed);
    // Separate direct, tor, and dual rows on stage2-departures (never averaged).
    assert!(
        cmp.metric_rows
            .iter()
            .any(|r| r.scenario == "stage2-departures" && r.profile == "dual")
    );
    let md = cmp.render_markdown();
    assert!(md.contains("`direct`"));
    assert!(md.contains("`tor`"));
    assert!(md.contains("`dual`"));
    assert!(md.contains("Unscheduled in this focused scenario"));
    assert!(md.contains("`fairness` (Stage 3)"));

    // 1. Missing active dimension across the entire suite is rejected.
    let mut missing_dim = JsonValue::parse(stage2_focused_thresholds_json()).unwrap();
    if let JsonValue::Object(root) = &mut missing_dim
        && let Some(JsonValue::Object(sc)) = root.get_mut("scenarios")
    {
        sc.remove("stage2-edits");
    }
    let err = ThresholdsConfig::parse_str(&missing_dim.to_canonical_pretty().unwrap())
        .expect_err("suite omitting active edit_cost must be rejected");
    assert!(err.to_string().contains("edit_cost"));

    // 2. Scenario with `dual` alone (missing `tor`) is rejected (`dual` is not a substitute).
    let mut dual_only = JsonValue::parse(stage2_focused_thresholds_json()).unwrap();
    if let JsonValue::Object(root) = &mut dual_only
        && let Some(JsonValue::Object(sc)) = root.get_mut("scenarios")
        && let Some(JsonValue::Object(dep)) = sc.get_mut("stage2-departures")
    {
        dep.remove("tor");
    }
    let err_dual = ThresholdsConfig::parse_str(&dual_only.to_canonical_pretty().unwrap())
        .expect_err("dual cannot substitute for tor");
    assert!(err_dual.to_string().contains("tor"));

    // 3. Candidate flipping a scheduled dimension to `not_yet_active` is rejected.
    let mut hidden_fail = base.clone();
    hidden_fail
        .scenarios
        .get_mut("stage2-edits")
        .unwrap()
        .get_mut("direct")
        .unwrap()
        .dimensions
        .get_mut("edit_cost")
        .unwrap()
        .status = DimensionStatus::NotYetActive;
    let err_hidden =
        compare_scorecards(&base, &hidden_fail, &thresholds, CompareOptions::default())
            .expect_err("scheduled dimension cannot become not_yet_active");
    assert!(err_hidden.to_string().contains("must be 'active'"));
}

#[test]
fn dimensions_2_to_4_floor_edge_cases_worst_seed_null_recovery_edit_converged_and_warnings() {
    let thresholds =
        ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
    let seeds = [1000, 1001, 1002, 1003, 1004];
    let base_json = build_stage2_suite_report_json(
        &seeds,
        &[100_000_000; 5],
        &[10_000_000_000; 5],
        &[[99, 100]; 5],
        &[[0, 10_000]; 5],
        &[Some(5_000_000_000); 5],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(8_000); 5],
        &[Some(2_000_000_000); 5],
        PRE_SHARDING_OBJECTS_UNIT,
    );
    let base = ParsedScorecardReport::parse_str(&base_json).expect("base");

    // 1. data_loss_fraction > 0 on 1/5 seeds (median 0.0%, worst 1.0%) -> FLOOR_FAIL.
    let loss_cand = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds,
        &[100_000_000; 5],
        &[10_000_000_000; 5],
        &[[99, 100]; 5],
        &[
            [100, 10_000],
            [0, 10_000],
            [0, 10_000],
            [0, 10_000],
            [0, 10_000],
        ],
        &[Some(5_000_000_000); 5],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(8_000); 5],
        &[Some(2_000_000_000); 5],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("loss cand");
    let loss_cmp = compare_scorecards(&base, &loss_cand, &thresholds, CompareOptions::default())
        .expect("compare");
    assert!(!loss_cmp.passed);
    let dlf_row = loss_cmp
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "data_loss_fraction")
        .unwrap();
    assert_eq!(dlf_row.status, MetricStatus::FloorFail);
    assert!(
        dlf_row
            .failure_reason
            .as_deref()
            .is_some_and(|s| s.contains("worst_seed_floor"))
    );

    // 2. recovery_time_s = null on 1/5 seeds (median still 5s <= 30s floor,
    //    but recovery_completed = false) -> FLOOR_FAIL!
    let rec_cand = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds,
        &[100_000_000; 5],
        &[10_000_000_000; 5],
        &[[99, 100]; 5],
        &[[0, 10_000]; 5],
        &[
            Some(5_000_000_000),
            Some(5_000_000_000),
            Some(5_000_000_000),
            Some(5_000_000_000),
            None,
        ],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(8_000); 5],
        &[Some(2_000_000_000); 5],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("rec cand");
    let rec_cmp =
        compare_scorecards(&base, &rec_cand, &thresholds, CompareOptions::default()).unwrap();
    assert!(!rec_cmp.passed);
    let rec_row = rec_cmp
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "recovery_time_s")
        .unwrap();
    assert_eq!(rec_row.status, MetricStatus::FloorFail);
    assert!(
        rec_row
            .failure_reason
            .as_deref()
            .is_some_and(|s| s.contains("recovery_completed is false"))
    );

    // 3. edit_converged = false on 1/5 seeds (committed-but-unconverged:
    //    shards_changed stays finite 3 <= 6 floor, yet ALL 6 direct edit_cost
    //    metrics must FLOOR_FAIL!).
    let edit_cand = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds,
        &[100_000_000; 5],
        &[10_000_000_000; 5],
        &[[99, 100]; 5],
        &[[0, 10_000]; 5],
        &[Some(5_000_000_000); 5],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(8_000), Some(8_000), Some(8_000), Some(8_000), None],
        &[
            Some(2_000_000_000),
            Some(2_000_000_000),
            Some(2_000_000_000),
            Some(2_000_000_000),
            None,
        ],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("edit cand");
    let edit_cmp =
        compare_scorecards(&base, &edit_cand, &thresholds, CompareOptions::default()).unwrap();
    assert!(!edit_cmp.passed);
    let direct_edit_rows: Vec<&MetricComparisonRow> = edit_cmp
        .metric_rows
        .iter()
        .filter(|r| r.profile == "direct" && r.dimension == "edit_cost")
        .collect();
    assert_eq!(direct_edit_rows.len(), 6);
    for row in direct_edit_rows {
        assert_eq!(
            row.status,
            MetricStatus::FloorFail,
            "edit_converged=false must fail all edit_cost floors, including {}",
            row.metric
        );
    }

    // 4. >10% individual-seed floor breach warning on 20-seed latency metric:
    //    2/20 = 10% -> no warning; 3/20 = 15% -> seed_breach_warning = true.
    let seeds20: Vec<u64> = (10_000..10_020).collect();
    let base20 = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &[100_000_000; 20],
        &[10_000_000_000; 20],
        &[[99, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &[Some(2_000_000_000); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("base20");

    let mut p50_2_breach = [100_000_000u64; 20];
    p50_2_breach[0] = 350_000_000;
    p50_2_breach[1] = 350_000_000;
    let cand_2 = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &p50_2_breach,
        &[10_000_000_000; 20],
        &[[99, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &[Some(2_000_000_000); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .unwrap();
    let cmp_2 =
        compare_scorecards(&base20, &cand_2, &thresholds, CompareOptions::default()).unwrap();
    let row_2 = cmp_2
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "ttfp_p50_ms")
        .unwrap();
    assert!(cmp_2.passed);
    assert_eq!(row_2.seeds_breaching_floor, 2);
    assert!(!row_2.seed_breach_warning);

    p50_2_breach[2] = 350_000_000;
    let cand_3 = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &p50_2_breach,
        &[10_000_000_000; 20],
        &[[99, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &[Some(2_000_000_000); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .unwrap();
    let cmp_3 =
        compare_scorecards(&base20, &cand_3, &thresholds, CompareOptions::default()).unwrap();
    let row_3 = cmp_3
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "ttfp_p50_ms")
        .unwrap();
    assert!(cmp_3.passed);
    assert_eq!(row_3.seeds_breaching_floor, 3);
    assert!(row_3.seed_breach_warning);
    assert!(
        cmp_3
            .render_markdown()
            .contains("3/20 seeds breached floor")
    );
}

#[test]
fn raw_unit_round_trips_and_incompatible_unit_or_formula_rejection() {
    let thresholds =
        ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
    let seeds = [1000, 1001, 1002, 1003, 1004];
    let base_json = build_stage2_suite_report_json(
        &seeds,
        &[100_000_000; 5],
        &[10_000_000_000; 5],
        &[[99, 100]; 5],
        &[[0, 10_000]; 5],
        &[Some(5_000_000_000); 5],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(8_000); 5],
        &[Some(2_000_000_000); 5],
        PRE_SHARDING_OBJECTS_UNIT,
    );
    let base = ParsedScorecardReport::parse_str(&base_json).expect("base");

    // 1. Incompatible Edit Cost unit: baseline `objects_pre_sharding` vs
    //    candidate `shards` must fail EVEN with --allow-rebaseline-audit.
    let shards_cand_json = build_stage2_suite_report_json(
        &seeds,
        &[100_000_000; 5],
        &[10_000_000_000; 5],
        &[[99, 100]; 5],
        &[[0, 10_000]; 5],
        &[Some(5_000_000_000); 5],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(8_000); 5],
        &[Some(2_000_000_000); 5],
        "shards",
    );
    let shards_cand = ParsedScorecardReport::parse_str(&shards_cand_json).expect("shards cand");
    let unit_err = compare_scorecards(
        &base,
        &shards_cand,
        &thresholds,
        CompareOptions {
            allow_rebaseline_audit: true,
        },
    )
    .expect_err("cannot compare objects_pre_sharding against shards");
    assert!(unit_err.to_string().contains("incompatible metric units"));

    // 2. Thresholds declaring mismatched units (`ms` on `recovery_time_s`,
    //    `GB/GB` on `traffic_gb_per_useful_gb_per_day`, `count` on `shards_changed_per_edit_p50`).
    for (needle, replacement) in [
        (
            r#""recovery_time_s": { "direction": "lower_is_better", "floor": 30.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 10.0, "unit": "s" }"#,
            r#""recovery_time_s": { "direction": "lower_is_better", "floor": 30.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 10.0, "unit": "ms" }"#,
        ),
        (
            r#""traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.0, "unit": "GB/GB/day" }"#,
            r#""traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.0, "unit": "GB/GB" }"#,
        ),
        (
            r#""shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "min_practical_effect_abs": 1.0, "target": 3.0, "unit": "objects_pre_sharding" }"#,
            r#""shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "min_practical_effect_abs": 1.0, "target": 3.0, "unit": "count" }"#,
        ),
    ] {
        let bad = stage2_focused_thresholds_json().replacen(needle, replacement, 1);
        assert_ne!(bad, stage2_focused_thresholds_json());
        let err = ThresholdsConfig::parse_str(&bad).expect_err("incompatible unit must fail");
        assert!(err.to_string().contains("incompatible unit"), "got: {err}");
    }

    // 3. Wrong display scaling (ms recorded for `_s` metric `recovery_time_s`).
    let bad_scale = base_json.replacen(
        "\"median\": 5.0,\n                \"median_ns\": 5000000000,",
        "\"median\": 5000.0,\n                \"median_ns\": 5000000000,",
        1,
    );
    assert_ne!(bad_scale, base_json);
    assert!(ParsedScorecardReport::parse_str(&bad_scale).is_err());

    // 4. Committed no-op `0` inside `shards_changed_per_edit_p50` is rejected.
    let bad_zero = base_json.replacen(
        "\"per_seed_counts\": [3, 3, 3, 3, 3],",
        "\"per_seed_counts\": [0, 3, 3, 3, 3],",
        1,
    );
    assert_ne!(bad_zero, base_json);
    let err_zero = ParsedScorecardReport::parse_str(&bad_zero)
        .expect_err("0 objects_changed must be rejected");
    assert!(err_zero.to_string().contains("no-op"));
}

#[test]
fn rejects_contradictory_edit_cost_hosting_cost_durability_and_read_success_rate_reports() {
    let seeds: Vec<u64> = (1000..=1004).collect();
    let valid_json = build_stage2_suite_report_json(
        &seeds,
        &[110_000_000; 5],
        &[4_000_000_000; 5],
        &[[100, 100]; 5],
        &[[0, 10_000]; 5],
        &[Some(5_000_000_000); 5],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(6_000); 5],
        &[Some(1_000_000_000); 5],
        PRE_SHARDING_OBJECTS_UNIT,
    );
    // Sanity check baseline parses cleanly.
    ParsedScorecardReport::parse_str(&valid_json).expect("valid report");

    let mutate_json = |f: &dyn Fn(&mut BTreeMap<String, JsonValue>)| -> String {
        let JsonValue::Object(mut root) = JsonValue::parse(&valid_json).unwrap() else {
            unreachable!()
        };
        f(&mut root);
        JsonValue::Object(root).to_canonical_pretty().unwrap()
    };

    // 1a. Hidden failed (unconverged) raw edit behind successful summary percentiles/flags.
    let hidden_failed_edit = mutate_json(&|root| {
        let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(s_edit) = scenarios.get_mut("stage2-edits").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(direct) = s_edit.get_mut("direct").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(ec) = dims.get_mut("edit_cost").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(diag) = ec.get_mut("diagnostics").unwrap() else {
            unreachable!()
        };
        let JsonValue::Array(per_seed) = diag.get_mut("per_seed_edits").unwrap() else {
            unreachable!()
        };
        let JsonValue::Array(seed0_edits) = &mut per_seed[0] else {
            unreachable!()
        };
        let JsonValue::Object(edit1) = &mut seed0_edits[1] else {
            unreachable!()
        };
        edit1.insert("converged".to_owned(), JsonValue::Bool(false));
        edit1.insert("bytes_sent_per_edit".to_owned(), JsonValue::Null);
        edit1.insert("propagation_duration_ns".to_owned(), JsonValue::Null);
        let JsonValue::Array(conv_counts) = diag.get_mut("converged_edits_per_seed").unwrap()
        else {
            unreachable!()
        };
        conv_counts[0] = JsonValue::uint(1);
    });
    let err = ParsedScorecardReport::parse_str(&hidden_failed_edit)
        .expect_err("failed raw edit hidden behind successful summaries must be rejected");
    assert!(
        err.to_string().contains("per_seed_edits"),
        "unexpected error: {err}"
    );

    // 1b. Mismatched nearest-rank percentile vs recorded per_seed_edits.
    let mismatched_edit_pct = mutate_json(&|root| {
        let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(s_edit) = scenarios.get_mut("stage2-edits").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(direct) = s_edit.get_mut("direct").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(ec) = dims.get_mut("edit_cost").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(diag) = ec.get_mut("diagnostics").unwrap() else {
            unreachable!()
        };
        let JsonValue::Array(per_seed) = diag.get_mut("per_seed_edits").unwrap() else {
            unreachable!()
        };
        let JsonValue::Array(seed0_edits) = &mut per_seed[0] else {
            unreachable!()
        };
        let JsonValue::Object(edit0) = &mut seed0_edits[0] else {
            unreachable!()
        };
        edit0.insert("objects_changed".to_owned(), JsonValue::uint(99));
    });
    let err = ParsedScorecardReport::parse_str(&mismatched_edit_pct)
        .expect_err("mismatched nearest-rank edit percentile must be rejected");
    assert!(
        err.to_string().contains("nearest-rank recomputation"),
        "unexpected error: {err}"
    );

    // 1c. Duplicate edit_index (two copies of successful edit 0, missing edit 1)
    //     with internally consistent counts, flags, and recomputed percentiles.
    let build_dup_edit = |second_edit_index: u64| {
        mutate_json(&|root| {
            let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(s_edit) = scenarios.get_mut("stage2-edits").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(direct) = s_edit.get_mut("direct").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(ec) = dims.get_mut("edit_cost").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(diag) = ec.get_mut("diagnostics").unwrap() else {
                unreachable!()
            };
            let JsonValue::Array(per_seed) = diag.get_mut("per_seed_edits").unwrap() else {
                unreachable!()
            };
            let JsonValue::Array(seed0_edits) = &mut per_seed[0] else {
                unreachable!()
            };
            let mut dup = seed0_edits[0].clone();
            let JsonValue::Object(dup_obj) = &mut dup else {
                unreachable!()
            };
            dup_obj.insert("edit_index".to_owned(), JsonValue::uint(second_edit_index));
            seed0_edits[1] = dup;

            // Keep all p95 raw arrays internally consistent with the duplicated edit 0
            // values (for 5 seeds [3, 4, 4, 4, 4], p25/median/p75/worst remain 4).
            let JsonValue::Object(metrics) = ec.get_mut("metrics").unwrap() else {
                unreachable!()
            };
            for (m_name, field, val) in [
                ("shards_changed_per_edit_p95", "per_seed_counts", 3u64),
                ("bytes_sent_per_edit_p95", "per_seed_bytes", 6_000u64),
                (
                    "edit_propagation_time_p95_s",
                    "per_seed_ns",
                    1_000_000_000u64,
                ),
            ] {
                let JsonValue::Object(mobj) = metrics.get_mut(m_name).unwrap() else {
                    unreachable!()
                };
                let JsonValue::Array(raw_arr) = mobj.get_mut(field).unwrap() else {
                    unreachable!()
                };
                raw_arr[0] = JsonValue::uint(val);
            }
        })
    };
    // Control: with consecutive edit_index = 1, counts/flags/percentiles are all consistent.
    ParsedScorecardReport::parse_str(&build_dup_edit(1))
        .expect("control report with canonical edit_index 0..2 must parse");
    // Duplicating edit_index = 0 must be rejected despite consistent counts/flags/percentiles.
    let err = ParsedScorecardReport::parse_str(&build_dup_edit(0))
        .expect_err("duplicate edit_index hiding a missing scheduled edit must be rejected");
    assert!(
        err.to_string().contains("edit_index"),
        "unexpected error: {err}"
    );

    // 2a. Contradictory Hosting Cost: nonzero ordinary traffic vs internally
    //     consistent zero daily traffic.
    let zero_daily_traffic = mutate_json(&|root| {
        let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(s_dep) = scenarios.get_mut("stage2-departures").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(direct) = s_dep.get_mut("direct").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(hc) = dims.get_mut("hosting_cost").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(metrics) = hc.get_mut("metrics").unwrap() else {
            unreachable!()
        };
        let u_den: u128 = 1_000_000u128 * u128::from(MIN_STEADY_STATE_WINDOW_NS);
        let zero_pairs = vec![RatioPairU128::new(0, u_den); 5];
        let mut eg_m = WideRatioMetricSummary::lower_is_better(zero_pairs.clone())
            .to_json_map("per_seed_byte_ns");
        eg_m.insert(
            "per_seed_bytes".to_owned(),
            JsonValue::Array(vec![JsonValue::uint(0); 5]),
        );
        let mut in_m = WideRatioMetricSummary::lower_is_better(zero_pairs.clone())
            .to_json_map("per_seed_byte_ns");
        in_m.insert(
            "per_seed_bytes".to_owned(),
            JsonValue::Array(vec![JsonValue::uint(0); 5]),
        );
        let mut tot_m =
            WideRatioMetricSummary::lower_is_better(zero_pairs).to_json_map("per_seed_byte_ns");
        tot_m.insert("egress".to_owned(), JsonValue::Object(eg_m));
        tot_m.insert("ingress".to_owned(), JsonValue::Object(in_m));
        tot_m.insert(
            "per_seed_wire_bytes".to_owned(),
            JsonValue::Array(vec![JsonValue::uint(0); 5]),
        );
        metrics.insert(
            "traffic_gb_per_useful_gb_per_day".to_owned(),
            JsonValue::Object(tot_m),
        );
    });
    let err = ParsedScorecardReport::parse_str(&zero_daily_traffic)
        .expect_err("zero daily traffic contradicting nonzero ordinary traffic must be rejected");
    assert!(
        err.to_string().contains("traffic_gb_per_useful_gb_per_day")
            && err.to_string().contains("disagrees"),
        "unexpected error: {err}"
    );

    // 2b. Omitted daily traffic on a 6-hour window with optional flag omitted.
    let omitted_daily = mutate_json(&|root| {
        let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(s_dep) = scenarios.get_mut("stage2-departures").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(direct) = s_dep.get_mut("direct").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(hc) = dims.get_mut("hosting_cost").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(diag) = hc.get_mut("diagnostics").unwrap() else {
            unreachable!()
        };
        diag.remove("steady_state_daily_rate_applicable");
        let JsonValue::Object(metrics) = hc.get_mut("metrics").unwrap() else {
            unreachable!()
        };
        metrics.remove("traffic_gb_per_useful_gb_per_day");
    });
    let err = ParsedScorecardReport::parse_str(&omitted_daily)
        .expect_err("omitted daily traffic on 6h window must be rejected even without flag");
    assert!(
        err.to_string().contains("window_duration_ns"),
        "unexpected error: {err}"
    );

    // 3a. Contradictory Durability loss pair ([0, 10000] vs surviving=9900).
    let contradictory_loss = mutate_json(&|root| {
        let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(s_dep) = scenarios.get_mut("stage2-departures").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(direct) = s_dep.get_mut("direct").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(dur) = dims.get_mut("durability").unwrap() else {
            unreachable!()
        };
        let JsonValue::Object(diag) = dur.get_mut("diagnostics").unwrap() else {
            unreachable!()
        };
        let JsonValue::Array(surv) = diag.get_mut("verifiable_surviving_bytes_per_seed").unwrap()
        else {
            unreachable!()
        };
        surv[0] = JsonValue::uint(9_900);
    });
    let err = ParsedScorecardReport::parse_str(&contradictory_loss)
        .expect_err("zero loss pair contradicting surviving bytes must be rejected");
    assert!(
        err.to_string().contains("canonical departure bytes"),
        "unexpected error: {err}"
    );

    // 3b. Impossible read_success_rate count [101, 100] (numerator > denominator).
    let impossible_rsr = build_stage2_suite_report_json(
        &seeds,
        &[110_000_000; 5],
        &[4_000_000_000; 5],
        &[[101, 100], [100, 100], [100, 100], [100, 100], [100, 100]],
        &[[0, 10_000]; 5],
        &[Some(5_000_000_000); 5],
        &[Some(1_000_000_000); 5],
        &[Some(3); 5],
        &[Some(6_000); 5],
        &[Some(1_000_000_000); 5],
        PRE_SHARDING_OBJECTS_UNIT,
    );
    let err = ParsedScorecardReport::parse_str(&impossible_rsr)
        .expect_err("read_success_rate [101, 100] must be rejected");
    assert!(
        err.to_string()
            .contains("rate numerator (101) exceeds denominator (100)"),
        "unexpected error: {err}"
    );
}
