//! Full ADR paired statistics, exact Wilcoxon signed-rank and diagnostic sign
//! test checks, lossless exact paired deltas, and `DecimalBound` validation tests.

use crate::compare::exact::build_exact_paired_deltas;
use crate::compare::stats::{
    compute_paired_statistics, compute_wilcoxon_from_exact, exact_two_sided_binomial_tail_f64,
};
use crate::compare::*;
use crate::scorecard::{PRE_SHARDING_OBJECTS_UNIT, RatioPairU128, nanos_to_ms};

use super::fixtures::{build_stage2_suite_report_json, stage2_focused_thresholds_json};

#[test]
fn full_adr_statistics_disagreeing_practical_bounds_ties_zeros_and_diagnostic_sign_test() {
    // 1. Exact Wilcoxon signed-rank p-values (untied, tied, zeros excluded, fallback).
    // Untied n=20 critical boundary: W=52 -> p=0.048457 < 0.05; W=53 -> p=0.053169 > 0.05.
    // Sum of ranks {17, 18, 17}? Make exact subset sum = 52 using ranks {20, 19, 13}:
    let mut d_w52: Vec<f64> = (1..=20).map(|i| -(i as f64)).collect();
    d_w52[12] = 13.0; // rank 13
    d_w52[18] = 19.0; // rank 19
    d_w52[19] = 20.0; // rank 20 -> W+ = 52
    let w52 = compute_wilcoxon_signed_rank(&d_w52);
    assert_eq!(w52.w_stat, 52.0);
    assert!(w52.significant);
    assert!((w52.p_value - 50_794.0 / 1_048_576.0).abs() < 1e-12);
    assert_eq!(w52.method, "exact");

    let mut d_w53: Vec<f64> = (1..=20).map(|i| -(i as f64)).collect();
    d_w53[13] = 14.0; // rank 14
    d_w53[18] = 19.0; // rank 19
    d_w53[19] = 20.0; // rank 20 -> W+ = 53
    let w53 = compute_wilcoxon_signed_rank(&d_w53);
    assert_eq!(w53.w_stat, 53.0);
    assert!(!w53.significant);
    assert!((w53.p_value - 55_752.0 / 1_048_576.0).abs() < 1e-12);

    // Tied deltas: 15 at -10.0 and 5 at +10.0 -> exact mid-rank DP equals exact sign test (0.041389...).
    let mut d_tied = vec![-10.0; 15];
    d_tied.extend(vec![10.0; 5]);
    let w_tied = compute_wilcoxon_signed_rank(&d_tied);
    let s_tied = compute_exact_sign_test(&d_tied);
    assert!(w_tied.has_ties);
    assert_eq!(w_tied.tie_handling, "midrank_exact");
    assert!((w_tied.p_value - 43_400.0 / 1_048_576.0).abs() < 1e-12);
    assert!((s_tied.p_value - 43_400.0 / 1_048_576.0).abs() < 1e-12);

    // Zeros excluded (`exclude_zeros`): 6 negative, 0 positive, 14 zero -> p = 2/64 = 0.03125.
    let mut d_zeros = vec![-5.0; 6];
    d_zeros.extend(vec![0.0; 14]);
    let w_zeros = compute_wilcoxon_signed_rank(&d_zeros);
    assert_eq!(w_zeros.zero_count, 14);
    assert_eq!(w_zeros.nonzero_count, 6);
    assert!((w_zeros.p_value - 0.03125).abs() < 1e-12);

    // Normal-approximation fallback for m > 64.
    let d_large = vec![-1.0; 70];
    let w_large = compute_wilcoxon_signed_rank(&d_large);
    assert_eq!(w_large.method, "normal_approx");
    assert!(w_large.significant);

    // 2. Disagreeing practical-effect bounds (`abs` vs `rel * |baseline_median|`),
    //    diagnostic-only sign test (sign p < 0.05 yet Wilcoxon p >= 0.05 -> NOISE),
    //    and diagnostic REGRESSED classification keeping exit code PASS when within floor.
    let thresholds =
        ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
    let seeds20: Vec<u64> = (10_000..10_020).collect();

    // Baseline: direct p50 = 100 ms (abs=5ms > rel=2ms -> bound=5ms),
    //           tor p50 = 10_000 ms (rel=200ms > abs=5ms -> bound=200ms),
    //           direct read_success_rate = 97% (rel=1.94pp > abs=0.5pp -> bound=1.94pp).
    let base20 = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &[100_000_000; 20],
        &[10_000_000_000; 20],
        &[[97, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &[Some(2_000_000_000); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("base20");

    // Candidate A:
    // - direct ttfp_p50_ms: -3ms (clears rel=2ms, FAILS abs=5ms -> NOISE!)
    // - tor ttfp_p50_ms: -50ms (clears abs=5ms, FAILS rel=200ms -> NOISE!)
    // - direct read_success_rate: +1pp (+0.01 raw; clears abs=0.005, FAILS rel=0.0194 -> NOISE!)
    // - direct edit_propagation_time_p50_s: 15 seeds -0.1s + 5 seeds +1.5s
    //   -> sign test p = 0.0414 < 0.05 (diagnostic!), Wilcoxon p > 0.5 -> NOISE!
    // - direct recovery_time_s: +3.0s across all 20 seeds (8s <= 30s floor!)
    //   -> statistically REGRESSED, yet stays above floor -> passed == true!
    let mut edit_prop_diag = [1_900_000_000u64; 20];
    for slot in &mut edit_prop_diag[15..20] {
        *slot = 3_500_000_000;
    }
    let cand_a = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &[97_000_000; 20],
        &[9_950_000_000; 20],
        &[[98, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(8_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &edit_prop_diag.map(Some),
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("cand_a");

    let cmp_a1 =
        compare_scorecards(&base20, &cand_a, &thresholds, CompareOptions::default()).unwrap();
    let cmp_a2 =
        compare_scorecards(&base20, &cand_a, &thresholds, CompareOptions::default()).unwrap();
    assert_eq!(
        cmp_a1, cmp_a2,
        "20-seed bootstrap CI and stats must be bit-identical"
    );
    assert!(
        cmp_a1.passed,
        "diagnostic REGRESSED within floors must not fail exit code"
    );

    fn find_row<'a>(
        cmp: &'a ComparisonReport,
        profile: &str,
        metric: &str,
    ) -> &'a MetricComparisonRow {
        cmp.metric_rows
            .iter()
            .find(|r| r.profile == profile && r.metric == metric)
            .unwrap()
    }

    let d_p50 = find_row(&cmp_a1, "direct", "ttfp_p50_ms");
    assert_eq!(d_p50.classification, StatisticalClassification::Noise);
    assert_eq!(
        d_p50
            .statistical_checks
            .unwrap()
            .practical_effect_threshold_raw,
        5.0
    );

    let t_p50 = find_row(&cmp_a1, "tor", "ttfp_p50_ms");
    assert_eq!(t_p50.classification, StatisticalClassification::Noise);
    assert_eq!(
        t_p50
            .statistical_checks
            .unwrap()
            .practical_effect_threshold_raw,
        200.0
    );

    let d_rsr = find_row(&cmp_a1, "direct", "read_success_rate");
    assert_eq!(d_rsr.classification, StatisticalClassification::Noise);
    assert!(!d_rsr.statistical_checks.unwrap().clears_practical_effect);

    let e_prop = find_row(&cmp_a1, "direct", "edit_propagation_time_p50_s");
    let e_stats = e_prop.statistical_checks.unwrap();
    assert!(
        e_stats.sign_test.p_value < 0.05,
        "diagnostic sign test p should be < 0.05 (got {})",
        e_stats.sign_test.p_value
    );
    assert!(
        !e_stats.wilcoxon.significant,
        "Wilcoxon p should be >= 0.05 (got {})",
        e_stats.wilcoxon.p_value
    );
    assert_eq!(
        e_prop.classification,
        StatisticalClassification::Noise,
        "sign test is diagnostic only and must not gate improvement"
    );

    let d_rec = find_row(&cmp_a1, "direct", "recovery_time_s");
    assert_eq!(d_rec.classification, StatisticalClassification::Regressed);
    assert_eq!(d_rec.status, MetricStatus::TargetMet);

    let md = cmp_a1.render_markdown();
    assert!(md.contains("Paired Statistical Checks (Full ADR, `n = 20`"));
    assert!(md.contains("`REGRESSED`"));

    // Candidate B clears max(abs, rel * |base|) on all three disagreeing bounds -> IMPROVED!
    let cand_b = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &[94_000_000; 20],
        &[9_750_000_000; 20],
        &[[99, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &[Some(2_000_000_000); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("cand_b");
    let cmp_b =
        compare_scorecards(&base20, &cand_b, &thresholds, CompareOptions::default()).unwrap();
    assert!(cmp_b.passed);
    assert_eq!(
        find_row(&cmp_b, "direct", "ttfp_p50_ms").classification,
        StatisticalClassification::Improved
    );
    assert_eq!(
        find_row(&cmp_b, "tor", "ttfp_p50_ms").classification,
        StatisticalClassification::Improved
    );
    assert_eq!(
        find_row(&cmp_b, "direct", "read_success_rate").classification,
        StatisticalClassification::Improved
    );
}

#[test]
fn exact_raw_wilcoxon_preserves_ties_without_ulp_drift_and_enforces_directionality() {
    let thresholds =
        ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
    let seeds20: Vec<u64> = (10_000..10_020).collect();

    // 1. Exact integer/rational tie preservation against IEEE-754 1-ULP drift:
    //    - edit_propagation_time_p50_s: base = 2.2s, cand = 14x 2.1s + 6x 2.3s
    //      (all 20 exact deltas have |delta| = 100_000_000 ns; true p = 0.115318 -> NOISE,
    //      whereas float subtraction 2.1 - 2.2 vs 2.3 - 2.2 would split the tie to p = 0.00071!).
    //    - read_success_rate: base = 87/89, cand = 14x 88/89 + 6x 86/89
    //      (all 20 exact rational deltas have |delta| = 1/89; true p = 0.115318 -> NOISE!).
    let base_tie = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &[100_000_000; 20],
        &[10_000_000_000; 20],
        &[[87, 89]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &[Some(2_200_000_000); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("base_tie");

    let mut cand_rsr = [[88, 89]; 20];
    for slot in &mut cand_rsr[14..20] {
        *slot = [86, 89];
    }
    let mut cand_prop = [Some(2_100_000_000); 20];
    for slot in &mut cand_prop[14..20] {
        *slot = Some(2_300_000_000);
    }
    let cand_tie = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &[100_000_000; 20],
        &[10_000_000_000; 20],
        &cand_rsr,
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &cand_prop,
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("cand_tie");

    let tie_cmp = compare_scorecards(&base_tie, &cand_tie, &thresholds, CompareOptions::default())
        .expect("tie compare");
    let expected_p_14_6 = 120_920.0 / 1_048_576.0; // 2 * sum_{k=0..=6} C(20,k) / 2^20

    let prop_row = tie_cmp
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "edit_propagation_time_p50_s")
        .unwrap();
    let prop_w = prop_row.statistical_checks.unwrap().wilcoxon;
    assert!(prop_w.has_ties);
    assert_eq!(prop_w.w_plus, 63.0);
    assert_eq!(prop_w.w_minus, 147.0);
    assert!((prop_w.p_value - expected_p_14_6).abs() < 1e-12);
    assert!(!prop_w.significant);
    assert_eq!(prop_row.classification, StatisticalClassification::Noise);

    let rsr_row = tie_cmp
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "read_success_rate")
        .unwrap();
    let rsr_w = rsr_row.statistical_checks.unwrap().wilcoxon;
    assert!(rsr_w.has_ties);
    assert_eq!(rsr_w.w_plus, 147.0);
    assert_eq!(rsr_w.w_minus, 63.0);
    assert!((rsr_w.p_value - expected_p_14_6).abs() < 1e-12);
    assert!(!rsr_w.significant);
    assert_eq!(rsr_row.classification, StatisticalClassification::Noise);

    // 2. Exact u128 (256/512-bit) byte-ns ratio tie preservation.
    let den: u128 = 89_000_000_000_000_000_000_000;
    let base_u128 =
        RawPerSeedValues::RatioU128(vec![
            RatioPairU128::new(87_000_000_000_000_000_000_000, den);
            20
        ]);
    let mut cand_u128_vec = vec![RatioPairU128::new(88_000_000_000_000_000_000_000, den); 14];
    cand_u128_vec.extend(vec![
        RatioPairU128::new(86_000_000_000_000_000_000_000, den);
        6
    ]);
    let exact_u128 =
        build_exact_paired_deltas(&base_u128, &RawPerSeedValues::RatioU128(cand_u128_vec))
            .expect("u128 exact deltas");
    let u128_w = compute_wilcoxon_from_exact(&exact_u128);
    assert!(u128_w.has_ties);
    assert!((u128_w.p_value - expected_p_14_6).abs() < 1e-12);

    // 3. Directional disagreement: skewed n=74 distribution where 45 seeds
    //    improve by -10 ms (so 95% median bootstrap CI is [-10, -10] < 0)
    //    while 29 seeds regress by +1000 ms (so Wilcoxon is statistically
    //    significant in the REGRESSING direction: W+ > W-, p < 0.05).
    //    Must classify as NOISE, never IMPROVED!
    let base_skew = ParsedMetricData {
        unit: Some(MetricUnit::Milliseconds),
        raw_kind: RawMetricKind::DurationNsMs,
        raw_per_seed: RawPerSeedValues::U64(vec![Some(100_000_000); 74]),
        median: Some(100.0),
        p25: Some(100.0),
        p75: Some(100.0),
        worst: Some(100.0),
        censored: false,
        unmeasurable: false,
        per_seed: vec![Some(100.0); 74],
        recovery_completed: None,
        per_seed_recovery_completed: None,
        edit_converged: None,
        per_seed_edit_converged: None,
        byte_ns_denominators: None,
        traffic_raw_bytes: None,
    };
    let mut cand_skew_ns = vec![Some(90_000_000u64); 45];
    cand_skew_ns.extend(vec![Some(1_100_000_000u64); 29]);
    let cand_skew_ms: Vec<Option<f64>> = cand_skew_ns.iter().map(|v| v.map(nanos_to_ms)).collect();
    let cand_skew = ParsedMetricData {
        unit: Some(MetricUnit::Milliseconds),
        raw_kind: RawMetricKind::DurationNsMs,
        raw_per_seed: RawPerSeedValues::U64(cand_skew_ns),
        median: Some(90.0),
        p25: Some(90.0),
        p75: Some(1100.0),
        worst: Some(1100.0),
        censored: false,
        unmeasurable: false,
        per_seed: cand_skew_ms,
        recovery_completed: None,
        per_seed_recovery_completed: None,
        edit_converged: None,
        per_seed_edit_converged: None,
        byte_ns_denominators: None,
        traffic_raw_bytes: None,
    };
    let skew_threshold = MetricThreshold {
        direction: MetricDirection::LowerIsBetter,
        unit: MetricUnit::Milliseconds,
        definition_id: None,
        amendment: None,
        rebaseline_id: None,
        floor: 2000.0,
        worst_seed_floor: None,
        target: 50.0,
        min_practical_effect_abs: Some(DecimalBound::from_f64(5.0).unwrap()),
        min_practical_effect_rel: Some(DecimalBound::from_f64(0.02).unwrap()),
        notes: None,
    };
    let (_delta, stats_opt, cls) = compute_paired_statistics(
        &base_skew,
        &cand_skew,
        &skew_threshold,
        DEFAULT_BOOTSTRAP_RESAMPLES,
        DEFAULT_BOOTSTRAP_SEED,
        "skew",
        "direct",
        "opening_speed",
        "ttfp_p50_ms",
    );
    let st = stats_opt.expect("stats");
    assert!(st.ci_excludes_zero_improving);
    assert!(st.clears_practical_effect);
    assert!(st.wilcoxon.significant);
    assert!(st.wilcoxon.w_plus > st.wilcoxon.w_minus);
    assert_eq!(
        cls,
        StatisticalClassification::Noise,
        "opposite-sign Wilcoxon regression must never classify as IMPROVED"
    );
}

#[test]
fn exact_paired_deltas_govern_practical_bound_equality_and_preserve_large_integer_or_ratio_changes()
{
    // 1. Exact practical-bound equality: 20 identical propagation changes
    //    from 2.3 s to 1.8 s have exact delta -0.5 s. Floating-point
    //    subtraction `1.8 - 2.3` yields `-0.4999999999999998`, which would
    //    incorrectly fail an inclusive 0.5 s bound.
    let base_prop = ParsedMetricData {
        unit: Some(MetricUnit::Seconds),
        raw_kind: RawMetricKind::DurationNsSecs,
        raw_per_seed: RawPerSeedValues::U64(vec![Some(2_300_000_000); 20]),
        median: Some(2.3),
        p25: Some(2.3),
        p75: Some(2.3),
        worst: Some(2.3),
        censored: false,
        unmeasurable: false,
        per_seed: vec![Some(2.3); 20],
        recovery_completed: None,
        per_seed_recovery_completed: None,
        edit_converged: Some(true),
        per_seed_edit_converged: Some(vec![true; 20]),
        byte_ns_denominators: None,
        traffic_raw_bytes: None,
    };
    let cand_prop = ParsedMetricData {
        raw_per_seed: RawPerSeedValues::U64(vec![Some(1_800_000_000); 20]),
        median: Some(1.8),
        p25: Some(1.8),
        p75: Some(1.8),
        worst: Some(1.8),
        per_seed: vec![Some(1.8); 20],
        ..base_prop.clone()
    };
    let prop_threshold = MetricThreshold {
        direction: MetricDirection::LowerIsBetter,
        unit: MetricUnit::Seconds,
        definition_id: None,
        amendment: None,
        rebaseline_id: None,
        floor: 10.0,
        worst_seed_floor: None,
        target: 2.0,
        min_practical_effect_abs: Some(DecimalBound::from_f64(0.5).unwrap()),
        min_practical_effect_rel: Some(DecimalBound::from_f64(0.05).unwrap()),
        notes: None,
    };
    let (delta_prop, stats_prop, cls_prop) = compute_paired_statistics(
        &base_prop,
        &cand_prop,
        &prop_threshold,
        DEFAULT_BOOTSTRAP_RESAMPLES,
        DEFAULT_BOOTSTRAP_SEED,
        "exact-bound",
        "direct",
        "edit_cost",
        "edit_propagation_time_p50_s",
    );
    let d_prop = delta_prop.expect("delta");
    let s_prop = stats_prop.expect("stats");
    assert_eq!(d_prop.median_delta, -0.5);
    assert_eq!(d_prop.ci95_low, -0.5);
    assert_eq!(d_prop.ci95_high, -0.5);
    assert_eq!(s_prop.median_delta_raw, -0.5);
    assert!(s_prop.clears_practical_effect);
    assert!(s_prop.ci_excludes_zero_improving);
    assert_eq!(cls_prop, StatisticalClassification::Improved);

    // 2. Large integer u64 change lost by subtracting rounded f64 operands:
    //    `2^53` and `2^53 + 1` both round to the same f64 (`9007199254740992.0`),
    //    yet their exact paired delta is `+1`.
    let two_53: u64 = 1u64 << 53;
    let base_big = ParsedMetricData {
        unit: Some(MetricUnit::Bytes),
        raw_kind: RawMetricKind::ScalarBytes,
        raw_per_seed: RawPerSeedValues::U64(vec![Some(two_53); 20]),
        median: Some(two_53 as f64),
        p25: Some(two_53 as f64),
        p75: Some(two_53 as f64),
        worst: Some(two_53 as f64),
        censored: false,
        unmeasurable: false,
        per_seed: vec![Some(two_53 as f64); 20],
        recovery_completed: None,
        per_seed_recovery_completed: None,
        edit_converged: Some(true),
        per_seed_edit_converged: Some(vec![true; 20]),
        byte_ns_denominators: None,
        traffic_raw_bytes: None,
    };
    let cand_big = ParsedMetricData {
        raw_per_seed: RawPerSeedValues::U64(vec![Some(two_53 + 1); 20]),
        median: Some((two_53 + 1) as f64),
        p25: Some((two_53 + 1) as f64),
        p75: Some((two_53 + 1) as f64),
        worst: Some((two_53 + 1) as f64),
        per_seed: vec![Some((two_53 + 1) as f64); 20],
        ..base_big.clone()
    };
    assert_eq!(
        cand_big.per_seed[0].unwrap() - base_big.per_seed[0].unwrap(),
        0.0,
        "confirm f64 subtraction loses +1 at 2^53"
    );
    let big_threshold = MetricThreshold {
        direction: MetricDirection::LowerIsBetter,
        unit: MetricUnit::Bytes,
        definition_id: None,
        amendment: None,
        rebaseline_id: None,
        floor: 1e18,
        worst_seed_floor: None,
        target: 1.0,
        min_practical_effect_abs: Some(DecimalBound::from_f64(1.0).unwrap()),
        min_practical_effect_rel: None,
        notes: None,
    };
    let (delta_big, stats_big, cls_big) = compute_paired_statistics(
        &base_big,
        &cand_big,
        &big_threshold,
        DEFAULT_BOOTSTRAP_RESAMPLES,
        DEFAULT_BOOTSTRAP_SEED,
        "big-u64",
        "direct",
        "edit_cost",
        "bytes_sent_per_edit_p50",
    );
    let d_big = delta_big.expect("delta");
    let s_big = stats_big.expect("stats");
    assert_eq!(d_big.median_delta, 1.0);
    assert_eq!(s_big.median_delta_raw, 1.0);
    assert!(s_big.clears_practical_effect);
    assert!(s_big.ci_excludes_zero_regressing);
    assert_eq!(cls_big, StatisticalClassification::Regressed);

    // 3. Large u128 byte-ns ratio change lost by subtracting rounded f64:
    //    `10^20 / 10^20` and `(10^20 + 1000) / 10^20` both round to `1.0`,
    //    yet their exact paired delta is `+1e-17`.
    let den: u128 = 100_000_000_000_000_000_000;
    let base_rat = ParsedMetricData {
        unit: Some(MetricUnit::GbPerUsefulGb),
        raw_kind: RawMetricKind::WideRatioByteNs,
        raw_per_seed: RawPerSeedValues::RatioU128(vec![RatioPairU128::new(den, den); 20]),
        median: Some(1.0),
        p25: Some(1.0),
        p75: Some(1.0),
        worst: Some(1.0),
        censored: false,
        unmeasurable: false,
        per_seed: vec![Some(1.0); 20],
        recovery_completed: None,
        per_seed_recovery_completed: None,
        edit_converged: None,
        per_seed_edit_converged: None,
        byte_ns_denominators: Some(vec![den; 20]),
        traffic_raw_bytes: None,
    };
    let cand_rat = ParsedMetricData {
        raw_per_seed: RawPerSeedValues::RatioU128(vec![RatioPairU128::new(den + 1_000, den); 20]),
        ..base_rat.clone()
    };
    assert_eq!(
        RatioPairU128::new(den + 1_000, den).as_f64().unwrap()
            - RatioPairU128::new(den, den).as_f64().unwrap(),
        0.0,
        "confirm f64 subtraction loses 1e-17 on u128 ratios"
    );
    let rat_threshold = MetricThreshold {
        direction: MetricDirection::LowerIsBetter,
        unit: MetricUnit::GbPerUsefulGb,
        definition_id: None,
        amendment: None,
        rebaseline_id: None,
        floor: 4.0,
        worst_seed_floor: None,
        target: 3.0,
        min_practical_effect_abs: None,
        min_practical_effect_rel: None,
        notes: None,
    };
    let (delta_rat, stats_rat, cls_rat) = compute_paired_statistics(
        &base_rat,
        &cand_rat,
        &rat_threshold,
        DEFAULT_BOOTSTRAP_RESAMPLES,
        DEFAULT_BOOTSTRAP_SEED,
        "big-u128-ratio",
        "direct",
        "hosting_cost",
        "storage_gb_per_useful_gb",
    );
    let d_rat = delta_rat.expect("delta");
    let s_rat = stats_rat.expect("stats");
    assert!(d_rat.median_delta > 0.0);
    assert!((s_rat.median_delta_raw - 1e-17).abs() < 1e-30);
    assert!(s_rat.clears_practical_effect);
    assert!(s_rat.ci_excludes_zero_regressing);
    assert_eq!(cls_rat, StatisticalClassification::Regressed);

    // 4. Relative-bound exact equality vs. 1-ns just-below-bound regression:
    //    20 identical propagation changes from 12.0 s to 11.4 s with
    //    abs = 0.5 s and rel = 0.05 have exact delta -0.6 s == -(0.05 * 12.0 s).
    //    In IEEE-754 f64, `0.05_f64 * 12.0_f64 == 0.6000000000000001 > 0.6`,
    //    which would falsely classify exact equality as NOISE.
    //    Conversely, 12.0 s to 11.400000001 s (-0.599999999 s, 1 ns shy)
    //    must still fail the relative bound (proving no permissive tolerance).
    let thresholds =
        ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
    let seeds20: Vec<u64> = (20_000..20_020).collect();
    let base_rel = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &[100_000_000; 20],
        &[4_000_000_000; 20],
        &[[100, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &[Some(12_000_000_000); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("base_rel");
    let cand_rel_exact = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &[100_000_000; 20],
        &[4_000_000_000; 20],
        &[[100, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &[Some(11_400_000_000); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("cand_rel_exact");
    let cand_rel_below = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
        &seeds20,
        &[100_000_000; 20],
        &[4_000_000_000; 20],
        &[[100, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(8_000); 20],
        &[Some(11_400_000_001); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    ))
    .expect("cand_rel_below");

    let cmp_exact = compare_scorecards(
        &base_rel,
        &cand_rel_exact,
        &thresholds,
        CompareOptions::default(),
    )
    .expect("cmp_exact");
    let exact_row = cmp_exact
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "edit_propagation_time_p50_s")
        .expect("direct edit_propagation_time_p50_s");
    let exact_stats = exact_row.statistical_checks.expect("exact stats");
    assert!(
        exact_stats.min_practical_effect_rel.unwrap() * exact_row.baseline_median.unwrap()
            > exact_stats.median_delta_raw.abs(),
        "confirm naive f64 relative product overshoots exact 0.6"
    );
    assert_eq!(exact_stats.median_delta_raw, -0.6);
    assert_eq!(exact_stats.practical_effect_threshold_raw, 0.6);
    assert!(exact_stats.ci_excludes_zero_improving);
    assert!(exact_stats.wilcoxon.significant);
    assert!(exact_stats.clears_practical_effect);
    assert_eq!(
        exact_row.classification,
        StatisticalClassification::Improved
    );

    let cmp_below = compare_scorecards(
        &base_rel,
        &cand_rel_below,
        &thresholds,
        CompareOptions::default(),
    )
    .expect("cmp_below");
    let below_row = cmp_below
        .metric_rows
        .iter()
        .find(|r| r.profile == "direct" && r.metric == "edit_propagation_time_p50_s")
        .expect("direct edit_propagation_time_p50_s");
    let below_stats = below_row.statistical_checks.expect("below stats");
    assert_eq!(below_stats.practical_effect_threshold_raw, 0.6);
    assert!(below_stats.ci_excludes_zero_improving);
    assert!(below_stats.wilcoxon.significant);
    assert!(!below_stats.clears_practical_effect);
    assert_eq!(below_row.classification, StatisticalClassification::Noise);

    // 5. Exact relative-bound equality & just-below-bound on u128 ratios:
    //    3.0 -> 2.94 with abs = 0.05, rel = 0.02 (0.02 * 3.0 = 0.06 exact).
    let base_rat_rel = ParsedMetricData {
        raw_per_seed: RawPerSeedValues::RatioU128(vec![RatioPairU128::new(3 * den, den); 20]),
        median: Some(3.0),
        p25: Some(3.0),
        p75: Some(3.0),
        worst: Some(3.0),
        per_seed: vec![Some(3.0); 20],
        ..base_rat.clone()
    };
    let cand_rat_exact = ParsedMetricData {
        raw_per_seed: RawPerSeedValues::RatioU128(vec![
            RatioPairU128::new(294 * (den / 100), den);
            20
        ]),
        median: Some(2.94),
        p25: Some(2.94),
        p75: Some(2.94),
        worst: Some(2.94),
        per_seed: vec![Some(2.94); 20],
        ..base_rat.clone()
    };
    let cand_rat_below = ParsedMetricData {
        raw_per_seed: RawPerSeedValues::RatioU128(vec![
            RatioPairU128::new(
                294 * (den / 100) + 1,
                den
            );
            20
        ]),
        ..cand_rat_exact.clone()
    };
    let rat_rel_threshold = MetricThreshold {
        direction: MetricDirection::LowerIsBetter,
        unit: MetricUnit::GbPerUsefulGb,
        definition_id: None,
        amendment: None,
        rebaseline_id: None,
        floor: 4.0,
        worst_seed_floor: None,
        target: 2.5,
        min_practical_effect_abs: Some(DecimalBound::from_f64(0.05).unwrap()),
        min_practical_effect_rel: Some(DecimalBound::from_f64(0.02).unwrap()),
        notes: None,
    };
    let (_, stats_re, cls_re) = compute_paired_statistics(
        &base_rat_rel,
        &cand_rat_exact,
        &rat_rel_threshold,
        DEFAULT_BOOTSTRAP_RESAMPLES,
        DEFAULT_BOOTSTRAP_SEED,
        "rat-rel-exact",
        "direct",
        "hosting_cost",
        "storage_gb_per_useful_gb",
    );
    assert!(stats_re.unwrap().clears_practical_effect);
    assert_eq!(cls_re, StatisticalClassification::Improved);

    let (_, stats_rb, cls_rb) = compute_paired_statistics(
        &base_rat_rel,
        &cand_rat_below,
        &rat_rel_threshold,
        DEFAULT_BOOTSTRAP_RESAMPLES,
        DEFAULT_BOOTSTRAP_SEED,
        "rat-rel-below",
        "direct",
        "hosting_cost",
        "storage_gb_per_useful_gb",
    );
    assert!(!stats_rb.unwrap().clears_practical_effect);
    assert_eq!(cls_rb, StatisticalClassification::Noise);
}

#[test]
fn full_adr_rejects_non_10000_bootstrap_resamples_and_sign_test_stays_exact_above_100() {
    // 1. Full ADR (n = 20) rejects bootstrap_resamples != 10_000 so a
    //    different resample count cannot silently alter classifications.
    let seeds: Vec<u64> = (3000..3020).collect();
    let report_json = build_stage2_suite_report_json(
        &seeds,
        &[110_000_000; 20],
        &[4_000_000_000; 20],
        &[[100, 100]; 20],
        &[[0, 10_000]; 20],
        &[Some(5_000_000_000); 20],
        &[Some(1_000_000_000); 20],
        &[Some(3); 20],
        &[Some(6_000); 20],
        &[Some(1_000_000_000); 20],
        PRE_SHARDING_OBJECTS_UNIT,
    );
    let base = ParsedScorecardReport::parse_str(&report_json).unwrap();
    let cand = ParsedScorecardReport::parse_str(&report_json).unwrap();

    let bad_thresholds_json = stage2_focused_thresholds_json().replace(
        r#""bootstrap_resamples": 10000"#,
        r#""bootstrap_resamples": 1000"#,
    );
    let bad_thresholds =
        ThresholdsConfig::parse_str(&bad_thresholds_json).expect("thresholds parse");
    let err = compare_scorecards(&base, &cand, &bad_thresholds, CompareOptions::default())
        .expect_err("Full ADR n>=20 comparison with bootstrap_resamples != 10000 must fail");
    assert!(
        err.to_string().contains("bootstrap_resamples == 10000"),
        "unexpected error: {err}"
    );

    // 2. Exact two-sided paired sign test above the m = 100 cutoff:
    //    m = 101, k = 0 -> exact 2^-100 (not a normal approximation).
    let sign_101_0 = compute_exact_sign_test(&vec![1.0; 101]);
    assert_eq!(sign_101_0.nonzero_count, 101);
    let expected_2_neg100 = 2.0_f64.powi(-100);
    assert_eq!(
        sign_101_0.p_value, expected_2_neg100,
        "m=101, k=0 must equal exact 2^-100"
    );

    //    m = 101, k = 1 -> exact 2 * (1 + 101) * 2^-101 = 102 * 2^-100.
    let mut d_101_1 = vec![1.0; 100];
    d_101_1.push(-1.0);
    let sign_101_1 = compute_exact_sign_test(&d_101_1);
    let expected_101_1 = 102.0 * 2.0_f64.powi(-100);
    assert!(
        ((sign_101_1.p_value - expected_101_1) / expected_101_1).abs() < 1e-14,
        "m=101, k=1 expected {expected_101_1:e}, got {:e}",
        sign_101_1.p_value
    );

    //    m = 102, k = 2 -> exact 2 * (1 + 102 + 5151) * 2^-102 = 5254 * 2^-101.
    let mut d_102_2 = vec![1.0; 100];
    d_102_2.extend_from_slice(&[-1.0, -1.0]);
    let sign_102_2 = compute_exact_sign_test(&d_102_2);
    let expected_102_2 = 5254.0 * 2.0_f64.powi(-101);
    assert!(
        ((sign_102_2.p_value - expected_102_2) / expected_102_2).abs() < 1e-14,
        "m=102, k=2 expected {expected_102_2:e}, got {:e}",
        sign_102_2.p_value
    );

    //    Verify recurrence matches exact u128 formula at m = 100, k = 30
    //    and stays finite/in-range for m = 1000, k = 450 (C(1000,450) > 10^299).
    let mut d_100_30 = vec![1.0; 70];
    d_100_30.extend(vec![-1.0; 30]);
    let exact_100_30 = compute_exact_sign_test(&d_100_30).p_value;
    let recur_100_30 = exact_two_sided_binomial_tail_f64(100, 30);
    assert!(
        ((recur_100_30 - exact_100_30) / exact_100_30).abs() < 1e-13,
        "recurrence ({recur_100_30:e}) disagreed with exact u128 ({exact_100_30:e})"
    );
    let big_p = exact_two_sided_binomial_tail_f64(1000, 450);
    assert!(big_p.is_finite() && big_p > 0.0 && big_p < 1.0);
}

#[test]
fn rejects_decimal_bound_minimum_signed_exponent_without_overflow() {
    let base = stage2_focused_thresholds_json();

    // Direct i64::MIN exponent (`total_exp == i64::MIN`).
    let min_exp_abs = base.replacen(
        r#""min_practical_effect_abs": 5.0,"#,
        r#""min_practical_effect_abs": 1e-9223372036854775808,"#,
        1,
    );
    assert_ne!(min_exp_abs, base);
    let err = ThresholdsConfig::parse_str(&min_exp_abs)
        .expect_err("i64::MIN decimal exponent must be rejected");
    assert!(
        err.to_string().contains("exceeds supported range"),
        "unexpected error for i64::MIN exponent: {err}"
    );

    // Fractional literal whose adjusted exponent reaches i64::MIN.
    let min_exp_rel = base.replacen(
        r#""min_practical_effect_rel": 0.02,"#,
        r#""min_practical_effect_rel": 0.1e-9223372036854775807,"#,
        1,
    );
    assert_ne!(min_exp_rel, base);
    let err_rel = ThresholdsConfig::parse_str(&min_exp_rel)
        .expect_err("adjusted i64::MIN decimal exponent must be rejected");
    assert!(
        err_rel.to_string().contains("exceeds supported range"),
        "unexpected error for adjusted i64::MIN exponent: {err_rel}"
    );

    // Exact inclusive boundary (-1024 accepted, -1025 rejected).
    let boundary_ok = base.replacen(
        r#""min_practical_effect_abs": 5.0,"#,
        r#""min_practical_effect_abs": 1e-1024,"#,
        1,
    );
    assert_ne!(boundary_ok, base);
    ThresholdsConfig::parse_str(&boundary_ok)
        .expect("exponent -1024 should be accepted at inclusive bound");

    let boundary_bad = base.replacen(
        r#""min_practical_effect_abs": 5.0,"#,
        r#""min_practical_effect_abs": 1e-1025,"#,
        1,
    );
    assert_ne!(boundary_bad, base);
    let err_bad =
        ThresholdsConfig::parse_str(&boundary_bad).expect_err("exponent -1025 must be rejected");
    assert!(
        err_bad.to_string().contains("exceeds supported range"),
        "unexpected error for -1025 exponent: {err_bad}"
    );
}
