//! Unit tests for the `scorecard` module covering exact nearest-rank
//! percentiles, latency censoring, 128-bit ratio ordering, and Dimensions 1–4
//! scoring and canonical JSON round-trips.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::json::JsonValue;
use crate::stage2::{
    DepartureRepairTelemetry, EditWindowTelemetry, EditionRetirementTelemetry, SeedStage2Telemetry,
    WireByteSplit,
};

use super::*;

#[test]
fn nearest_rank_matches_adr_0008_exact_formula() {
    assert_eq!(nearest_rank_u64(&[], 50), None);
    assert_eq!(nearest_rank_u64(&[42], 50), Some(42));
    assert_eq!(nearest_rank_u64(&[42], 95), Some(42));

    let five = [500, 100, 300, 400, 200];
    assert_eq!(nearest_rank_u64(&five, 25), Some(200));
    assert_eq!(nearest_rank_u64(&five, 50), Some(300));
    assert_eq!(nearest_rank_u64(&five, 75), Some(400));
    assert_eq!(nearest_rank_u64(&five, 95), Some(500));

    let twenty: Vec<u64> = (1..=20).map(|x| x * 10).collect();
    assert_eq!(nearest_rank_u64(&twenty, 50), Some(100));
    assert_eq!(nearest_rank_u64(&twenty, 95), Some(190));
    assert_eq!(nearest_rank_u64(&twenty, 100), Some(200));
}

#[test]
fn censoring_uses_exact_integer_boundaries() {
    assert!(!is_percentile_censored(95, 100, 95));
    assert!(is_percentile_censored(94, 100, 95));
    assert!(!is_percentile_censored(19, 20, 95));
    assert!(is_percentile_censored(18, 20, 95));
    assert!(!is_percentile_censored(1, 2, 50));
    assert!(is_percentile_censored(49, 100, 50));
    assert!(is_percentile_censored(0, 0, 50));
}

#[test]
fn zero_completed_reads_emits_null_unmeasurable_and_censored() {
    let seed_os = SeedOpeningSpeed::from_raw(5, 0, 0, 0, 0, 0, 0, Vec::new(), 1200, 0, 0);
    assert_eq!(seed_os.ttfp_p50_ns, None);
    assert_eq!(seed_os.ttfp_p95_ns, None);
    assert!(seed_os.ttfp_p50_censored);
    assert!(seed_os.ttfp_p95_censored);
    assert_eq!(seed_os.read_bandwidth_amplification(), None);
    assert_eq!(seed_os.read_success_rate(), Some(0.0));

    let report = ScorecardReport::from_seed_results(
        ScorecardProvenance {
            simulator_version: "0.1.0".to_owned(),
            suite: "pr_smoke".to_owned(),
            scenario_name: "zero-complete".to_owned(),
            profile_name: "direct".to_owned(),
            scenario_manifest_sha256: "a".repeat(64),
            link_profile_sha256: "b".repeat(64),
            seed_set_id: "test".to_owned(),
            seeds: vec![1],
        },
        vec![SeedRunResult {
            seed: 1,
            trace_fingerprint: "c".repeat(64),
            trace_events: 10,
            opening_speed_scheduled: true,
            opening_speed: seed_os,
            durability: None,
            hosting_cost: None,
            edit_cost: None,
            safety: SeedSafetyInvariants {
                corrupt_accepted_count: 0,
                storage_budget_violations: 0,
                pinned_eviction_count: 0,
                max_honest_durable_bytes: 0,
                honest_host_checks: Vec::new(),
            },
            total_honest_tx_bytes: 1200,
            total_honest_rx_bytes: 0,
            total_honest_requests_sent: 0,
            stage2: SeedStage2Telemetry::default(),
        }],
    );

    assert!(report.ttfp_p50_ms.unmeasurable);
    assert!(report.ttfp_p95_ms.unmeasurable);
    assert!(report.read_bandwidth_amplification.unmeasurable);
    assert!(report.render_summary().contains("UNMEASURABLE"));

    let json_str = report.to_canonical_json().expect("canonical json");
    let parsed = JsonValue::parse(&json_str).expect("valid json");
    let p95 = &parsed.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap()["zero-complete"]
        .as_object()
        .unwrap()["direct"]
        .as_object()
        .unwrap()["dimensions"]
        .as_object()
        .unwrap()["opening_speed"]
        .as_object()
        .unwrap()["metrics"]
        .as_object()
        .unwrap()["ttfp_p95_ms"]
        .as_object()
        .unwrap();
    assert!(p95["median"].is_null());
    assert_eq!(p95["censored"].as_bool(), Some(true));
    assert_eq!(p95["unmeasurable"].as_bool(), Some(true));
}

#[test]
fn mixed_unmeasurable_seed_surfaces_in_worst() {
    let summary = LatencyMetricSummary::from_per_seed(
        vec![Some(10_000_000), None, Some(20_000_000)],
        vec![false, true, false],
    );
    assert_eq!(summary.p25_ns, Some(10_000_000));
    assert_eq!(summary.median_ns, Some(20_000_000));
    assert_eq!(summary.p75_ns, None);
    assert_eq!(summary.worst_ns, None);
    assert!(summary.censored);
    assert!(!summary.unmeasurable);
}

#[test]
fn wide_u128_ratio_comparison_avoids_overflow_at_extremes() {
    let big_num: u128 = 10u128.pow(30);
    let big_den: u128 = 3 * 10u128.pow(29);
    let a = RatioPairU128::new(big_num, big_den);
    let b = RatioPairU128::new(big_num + 1, big_den);
    assert_eq!(a.cmp_valid(b), Ordering::Less);
    assert_eq!(b.cmp_valid(a), Ordering::Greater);
    assert_eq!(a.cmp_valid(a), Ordering::Equal);

    let max_pair = RatioPairU128::new(u128::MAX, u128::MAX);
    let one = RatioPairU128::new(1, 1);
    assert_eq!(max_pair.cmp_valid(one), Ordering::Equal);
}

#[test]
fn durability_rejects_zero_pre_depart_bytes_and_scores_unrecovered_and_partial_loss() {
    let zero_dep = DepartureRepairTelemetry {
        departure_index: 0,
        t_depart_ns: 1_000,
        repair_horizon_ns: 10_000,
        deadline_ns: 11_000,
        configured_k_target: 3,
        k_target: 3,
        departed_hosts: vec![0],
        departed_original_publisher: true,
        pre_depart_bytes: 0,
        verifiable_surviving_bytes: 0,
        pre_depart_occurrences: 0,
        verifiable_surviving_occurrences: 0,
        lost_occurrences: 0,
        lost_occurrence_keys: Vec::new(),
        permanently_lost_objects: 0,
        recoverable_objects: 0,
        unrestored_objects_at_deadline: 0,
        t_safe_k2_ns: None,
        time_below_k2_ns: None,
        t_restored_ns: None,
        recovery_time_ns: None,
        recovery_completed: false,
        repair_window_wire: WireByteSplit::default(),
        replica_timeline: Vec::new(),
    };
    assert!(SeedDurability::from_departures(&[]).is_err());
    assert!(SeedDurability::from_departures(&[zero_dep]).is_err());

    // Partial loss + unrecovered redundancy (2 of 8 surviving objects still < k_target).
    let unrecovered_partial = DepartureRepairTelemetry {
        departure_index: 0,
        t_depart_ns: 10 * NANOS_PER_SEC,
        repair_horizon_ns: 60 * NANOS_PER_SEC,
        deadline_ns: 70 * NANOS_PER_SEC,
        configured_k_target: 3,
        k_target: 3,
        departed_hosts: vec![0, 1],
        departed_original_publisher: true,
        pre_depart_bytes: 16_384,
        verifiable_surviving_bytes: 12_288,
        pre_depart_occurrences: 4,
        verifiable_surviving_occurrences: 3,
        lost_occurrences: 1,
        lost_occurrence_keys: vec![(0, 0)],
        permanently_lost_objects: 2,
        recoverable_objects: 8,
        unrestored_objects_at_deadline: 2,
        t_safe_k2_ns: Some(15 * NANOS_PER_SEC),
        time_below_k2_ns: Some(5 * NANOS_PER_SEC),
        t_restored_ns: None,
        recovery_time_ns: None,
        recovery_completed: false,
        repair_window_wire: WireByteSplit::default(),
        replica_timeline: Vec::new(),
    };
    let scored = SeedDurability::from_departures(&[unrecovered_partial]).expect("valid durability");
    assert_eq!(scored.lost_bytes, 4_096);
    assert_eq!(scored.data_loss_fraction(), 0.25);
    assert_eq!(scored.recovery_scope, RecoveryScope::PartialAfterLoss);
    assert!(!scored.recovery_completed);
    assert_eq!(scored.recovery_time_ns, None);
    assert_eq!(scored.recovery_time_s(), None);
    assert_eq!(scored.time_below_k2_ns, Some(5 * NANOS_PER_SEC));
    assert_eq!(scored.time_below_k2_s(), Some(5.0));
    assert_eq!(scored.unrestored_object_fraction(), Some(0.25));
}

#[test]
fn hosting_cost_rejects_zero_u_corpus_and_handles_daily_rate_threshold_and_compare_parse() {
    use crate::compare::ParsedScorecardReport;
    use crate::stage2::{
        DurableStorageSample, DurableStorageTimeline, ReplicationConvergenceTelemetry,
        WireByteSplit,
    };
    use collective_host::HostProtocolStateDiagnostics;

    // 1. Reject U_corpus == 0.
    let zero_stage2 = SeedStage2Telemetry {
        storage_timeline: DurableStorageTimeline::from_samples(
            1_000,
            10_000,
            vec![DurableStorageSample {
                at_ns: 1_000,
                total_honest_durable_bytes: 5_000,
                total_honest_durable_object_bytes: 5_000,
                total_honest_durable_metadata_bytes: 0,
                surviving_honest_hosts: 2,
                u_corpus_bytes: 0,
            }],
        ),
        ..SeedStage2Telemetry::default()
    };
    assert!(SeedHostingCost::from_stage2(&zero_stage2).is_err());

    // 2. Reject a scenario where U_corpus drops to 0 partway through [t_warm, t_end].
    let partial_zero = SeedStage2Telemetry {
        storage_timeline: DurableStorageTimeline::from_samples(
            1_000,
            10_000,
            vec![
                DurableStorageSample {
                    at_ns: 1_000,
                    total_honest_durable_bytes: 5_000,
                    total_honest_durable_object_bytes: 5_000,
                    total_honest_durable_metadata_bytes: 0,
                    surviving_honest_hosts: 2,
                    u_corpus_bytes: 2_000,
                },
                DurableStorageSample {
                    at_ns: 6_000,
                    total_honest_durable_bytes: 5_000,
                    total_honest_durable_object_bytes: 5_000,
                    total_honest_durable_metadata_bytes: 0,
                    surviving_honest_hosts: 2,
                    u_corpus_bytes: 0,
                },
            ],
        ),
        ..SeedStage2Telemetry::default()
    };
    assert!(SeedHostingCost::from_stage2(&partial_zero).is_err());

    // 3. Steady-state window at exact 0.25 days (6h) computes exact daily rate
    //    and round-trips through canonical JSON and ParsedScorecardReport.
    let t_warm = 60 * NANOS_PER_SEC;
    let t_end = t_warm + MIN_STEADY_STATE_WINDOW_NS; // exact 0.25 days
    let mut state_map = BTreeMap::new();
    for host_id in 0..3u64 {
        state_map.insert(
            host_id,
            HostProtocolStateDiagnostics {
                state_bytes: 200 + host_id * 100,
                index_entries: 4 + host_id * 2,
                known_peers_count: 2,
                tracked_roots_count: 2 + host_id * 2,
                volunteered_roots_count: 0,
                retired_roots_count: 0,
                unflushed_objects_count: 0,
            },
        );
    }
    let steady = SeedStage2Telemetry {
        storage_timeline: DurableStorageTimeline::from_samples(
            t_warm,
            t_end,
            vec![
                DurableStorageSample {
                    at_ns: 0,
                    total_honest_durable_bytes: 3_300_000,
                    total_honest_durable_object_bytes: 3_200_000,
                    total_honest_durable_metadata_bytes: 100_000,
                    surviving_honest_hosts: 3,
                    u_corpus_bytes: 1_000_000,
                },
                DurableStorageSample {
                    at_ns: t_end,
                    total_honest_durable_bytes: 3_300_000,
                    total_honest_durable_object_bytes: 3_200_000,
                    total_honest_durable_metadata_bytes: 100_000,
                    surviving_honest_hosts: 3,
                    u_corpus_bytes: 1_000_000,
                },
            ],
        ),
        community_window_wire: WireByteSplit {
            control_tx_bytes: 50_000,
            control_rx_bytes: 50_000,
            payload_tx_bytes: 200_000,
            payload_rx_bytes: 200_000,
        },
        replication: ReplicationConvergenceTelemetry {
            enabled: true,
            k_target: 3,
            per_host_protocol_state: state_map,
            ..ReplicationConvergenceTelemetry::default()
        },
        ..SeedStage2Telemetry::default()
    };

    let hc = SeedHostingCost::from_stage2(&steady).expect("valid steady-state hosting cost");
    assert!(hc.steady_state_daily_rate_applicable);
    assert!((hc.storage_gb_per_useful_gb() - 3.3).abs() < 1e-12);
    assert!((hc.traffic_gb_per_useful_gb() - 0.5).abs() < 1e-12);
    // 0.5 GB/useful GB over 0.25 days == 2.0 GB/useful GB/day.
    assert!((hc.traffic_gb_per_useful_gb_per_day().unwrap() - 2.0).abs() < 1e-12);
    assert!((hc.mean_durable_gb() - 0.0033).abs() < 1e-12);
    assert!((hc.u_corpus_mean_gb() - 0.001).abs() < 1e-12);

    // Short window (< 0.25 days) omits daily rate.
    let mut short = steady.clone();
    short.storage_timeline = DurableStorageTimeline::from_samples(
        t_warm,
        t_warm + MIN_STEADY_STATE_WINDOW_NS - 1,
        steady.storage_timeline.samples.clone(),
    );
    let hc_short = SeedHostingCost::from_stage2(&short).expect("valid short hosting cost");
    assert!(!hc_short.steady_state_daily_rate_applicable);
    assert_eq!(hc_short.traffic_gb_per_useful_gb_per_day(), None);

    let dep_ok = DepartureRepairTelemetry {
        departure_index: 0,
        t_depart_ns: t_warm + 10 * NANOS_PER_SEC,
        repair_horizon_ns: 60 * NANOS_PER_SEC,
        deadline_ns: t_warm + 70 * NANOS_PER_SEC,
        configured_k_target: 3,
        k_target: 3,
        departed_hosts: vec![2],
        departed_original_publisher: false,
        pre_depart_bytes: 1_000_000,
        verifiable_surviving_bytes: 1_000_000,
        pre_depart_occurrences: 10,
        verifiable_surviving_occurrences: 10,
        lost_occurrences: 0,
        lost_occurrence_keys: Vec::new(),
        permanently_lost_objects: 0,
        recoverable_objects: 10,
        unrestored_objects_at_deadline: 0,
        t_safe_k2_ns: Some(t_warm + 10 * NANOS_PER_SEC),
        time_below_k2_ns: Some(0),
        t_restored_ns: Some(t_warm + 14 * NANOS_PER_SEC),
        recovery_time_ns: Some(4 * NANOS_PER_SEC),
        recovery_completed: true,
        repair_window_wire: WireByteSplit::default(),
        replica_timeline: Vec::new(),
    };
    let dur = SeedDurability::from_departures(&[dep_ok]).expect("valid durability");

    let report = ScorecardReport::from_seed_results(
        ScorecardProvenance {
            simulator_version: "0.1.0".to_owned(),
            suite: "full_adr".to_owned(),
            scenario_name: "steady-stage2".to_owned(),
            profile_name: "direct".to_owned(),
            scenario_manifest_sha256: "a".repeat(64),
            link_profile_sha256: "b".repeat(64),
            seed_set_id: "test-v1".to_owned(),
            seeds: vec![1000],
        },
        vec![SeedRunResult {
            seed: 1000,
            trace_fingerprint: "c".repeat(64),
            trace_events: 100,
            opening_speed_scheduled: true,
            opening_speed: SeedOpeningSpeed::from_raw(
                1,
                1,
                1,
                0,
                0,
                0,
                0,
                vec![10_000_000],
                2000,
                1000,
                1,
            ),
            durability: Some(dur),
            hosting_cost: Some(hc),
            edit_cost: None,
            safety: SeedSafetyInvariants {
                corrupt_accepted_count: 0,
                storage_budget_violations: 0,
                pinned_eviction_count: 0,
                max_honest_durable_bytes: 1_100_000,
                honest_host_checks: Vec::new(),
            },
            total_honest_tx_bytes: 250_000,
            total_honest_rx_bytes: 250_000,
            total_honest_requests_sent: 10,
            stage2: steady,
        }],
    );

    let canonical = report.to_canonical_json().expect("canonical json");
    let parsed_cmp = ParsedScorecardReport::parse_str(&canonical)
        .expect("compare::ParsedScorecardReport must parse active Dimension 2 & 3 metrics");
    let entry = &parsed_cmp.scenarios["steady-stage2"]["direct"];
    assert_eq!(
        entry.dimensions["durability"].metrics["recovery_time_s"].median,
        Some(4.0)
    );
    assert_eq!(
        entry.dimensions["durability"].metrics["time_below_k2_s"].median,
        Some(0.0)
    );
    assert_eq!(
        entry.dimensions["durability"].metrics["data_loss_fraction"].median,
        Some(0.0)
    );
    assert!(
        (entry.dimensions["hosting_cost"].metrics["storage_gb_per_useful_gb"]
            .median
            .unwrap()
            - 3.3)
            .abs()
            < 1e-12
    );
    assert!(
        (entry.dimensions["hosting_cost"].metrics["traffic_gb_per_useful_gb"]
            .median
            .unwrap()
            - 0.5)
            .abs()
            < 1e-12
    );
    assert!(
        (entry.dimensions["hosting_cost"].metrics["traffic_gb_per_useful_gb_per_day"]
            .median
            .unwrap()
            - 2.0)
            .abs()
            < 1e-12
    );
}

#[test]
fn edit_cost_scores_multi_edit_nearest_rank_rejects_noops_and_preserves_mixed_and_uncommitted_diagnostics()
 {
    use crate::compare::{MetricUnit, ParsedScorecardReport};
    use collective_object::Cid;

    let cid_r1 = Cid::from_draft_sha256(b"edition-r1");
    let cid_r2 = Cid::from_draft_sha256(b"edition-r2");
    let cid_r3 = Cid::from_draft_sha256(b"edition-r3");
    let cid_r4 = Cid::from_draft_sha256(b"edition-r4");
    let cid_r5 = Cid::from_draft_sha256(b"edition-r5");

    let make_edit = |idx: usize,
                     committed: bool,
                     converged: bool,
                     prev: Option<Cid>,
                     next: Option<Cid>,
                     objs: u64,
                     ctrl_tx: u64,
                     pay_tx: u64,
                     prop_ns: Option<u64>,
                     k_target: usize| EditWindowTelemetry {
        edit_index: idx,
        scheduled_at_ns: (idx as u64 + 1) * NANOS_PER_SEC,
        committed,
        edition_index: committed.then_some(idx + 1),
        editor_host: 0,
        t_edit_ns: committed.then_some((idx as u64 + 1) * NANOS_PER_SEC),
        deadline_ns: committed.then_some((idx as u64 + 11) * NANOS_PER_SEC),
        k_target,
        previous_root_cid: prev,
        new_root_cid: next,
        new_envelope_cid: None,
        mutated_leaf_indices: vec![idx],
        objects_changed: objs,
        new_object_bytes: objs * 1024,
        propagation_target_objects: objs,
        t_propagated_ns: prop_ns.map(|d| (idx as u64 + 1) * NANOS_PER_SEC + d),
        propagation_duration_ns: prop_ns,
        converged,
        window_wire: WireByteSplit {
            control_tx_bytes: ctrl_tx,
            control_rx_bytes: 50,
            payload_tx_bytes: pay_tx,
            payload_rx_bytes: 500,
        },
        bytes_sent_per_edit: ctrl_tx + pay_tx,
    };

    // 1. Multi-edit converged seed: nearest-rank p50 & p95 across 4 edits
    //    (must NOT sum edits!).
    //    objects_changed: [3, 4, 4, 7] -> p50 = idx 1 = 4, p95 = idx 3 = 7
    //    bytes_sent:      [1100, 2200, 3300, 9900] -> p50 = 2200, p95 = 9900
    //    prop_ns:         [1s, 2s, 4s, 9s] -> p50 = 2s, p95 = 9s
    let multi_ok = [
        make_edit(
            0,
            true,
            true,
            Some(cid_r1.clone()),
            Some(cid_r2.clone()),
            4,
            200,
            2000,
            Some(2 * NANOS_PER_SEC),
            3,
        ),
        make_edit(
            1,
            true,
            true,
            Some(cid_r2.clone()),
            Some(cid_r3.clone()),
            7,
            900,
            9000,
            Some(9 * NANOS_PER_SEC),
            3,
        ),
        make_edit(
            2,
            true,
            true,
            Some(cid_r3.clone()),
            Some(cid_r4.clone()),
            3,
            100,
            1000,
            Some(NANOS_PER_SEC),
            3,
        ),
        make_edit(
            3,
            true,
            true,
            Some(cid_r4.clone()),
            Some(cid_r5.clone()),
            4,
            300,
            3000,
            Some(4 * NANOS_PER_SEC),
            3,
        ),
    ];
    let scored_ok = SeedEditCost::from_edits(&multi_ok).expect("converged multi-edit");
    assert!(scored_ok.edit_converged);
    assert_eq!(scored_ok.scheduled_edit_count, 4);
    assert_eq!(scored_ok.committed_edit_count, 4);
    assert_eq!(scored_ok.converged_edit_count, 4);
    assert_eq!(scored_ok.shards_changed_per_edit_p50, Some(4));
    assert_eq!(scored_ok.shards_changed_per_edit_p95, Some(7));
    assert_eq!(scored_ok.bytes_sent_per_edit_p50, Some(2200));
    assert_eq!(scored_ok.bytes_sent_per_edit_p95, Some(9900));
    assert_eq!(
        scored_ok.edit_propagation_time_p50_ns,
        Some(2 * NANOS_PER_SEC)
    );
    assert_eq!(
        scored_ok.edit_propagation_time_p95_ns,
        Some(9 * NANOS_PER_SEC)
    );
    assert_eq!(scored_ok.per_edit.len(), 4);

    // 2. Mixed successful/failed edit seed (Edit 0 converged, Edit 1 committed
    //    but unconverged within W_edit_max): sets edit_converged=false,
    //    nulls propagation & completed bytes_sent percentiles, preserves
    //    exact committed objects_changed across BOTH edits and preserves
    //    observed partial tx & Edit 0 propagation in per_edit diagnostics.
    let mixed_unconverged = [
        make_edit(
            0,
            true,
            true,
            Some(cid_r1.clone()),
            Some(cid_r2.clone()),
            3,
            150,
            3000,
            Some(1_500_000_000),
            2,
        ),
        make_edit(
            1,
            true,
            false,
            Some(cid_r2.clone()),
            Some(cid_r3.clone()),
            5,
            80,
            400,
            None,
            2,
        ),
    ];
    let scored_mixed =
        SeedEditCost::from_edits(&mixed_unconverged).expect("mixed unconverged seed");
    assert!(!scored_mixed.edit_converged);
    assert_eq!(scored_mixed.scheduled_edit_count, 2);
    assert_eq!(scored_mixed.committed_edit_count, 2);
    assert_eq!(scored_mixed.converged_edit_count, 1);
    assert_eq!(scored_mixed.shards_changed_per_edit_p50, Some(3));
    assert_eq!(scored_mixed.shards_changed_per_edit_p95, Some(5));
    assert_eq!(scored_mixed.bytes_sent_per_edit_p50, None);
    assert_eq!(scored_mixed.bytes_sent_per_edit_p95, None);
    assert_eq!(scored_mixed.edit_propagation_time_p50_ns, None);
    assert_eq!(scored_mixed.edit_propagation_time_p95_ns, None);
    assert_eq!(scored_mixed.per_edit[0].bytes_sent_per_edit, Some(3150));
    assert_eq!(
        scored_mixed.per_edit[0].propagation_duration_ns,
        Some(1_500_000_000)
    );
    assert_eq!(scored_mixed.per_edit[1].objects_changed, Some(5));
    assert_eq!(scored_mixed.per_edit[1].observed_tx_bytes, 480);
    assert_eq!(scored_mixed.per_edit[1].bytes_sent_per_edit, None);
    assert_eq!(scored_mixed.per_edit[1].propagation_duration_ns, None);

    // 3. Uncommitted edit (both mixed and single): preserved as failure,
    //    NOT rejected as a no-op; never drops failed edits or invents zeros.
    let mixed_uncommitted = [
        make_edit(
            0,
            true,
            true,
            Some(cid_r1.clone()),
            Some(cid_r2.clone()),
            3,
            100,
            2500,
            Some(NANOS_PER_SEC),
            2,
        ),
        make_edit(1, false, false, None, None, 0, 0, 0, None, 2),
    ];
    let scored_uncomm =
        SeedEditCost::from_edits(&mixed_uncommitted).expect("uncommitted is failure not no-op");
    assert!(!scored_uncomm.edit_converged);
    assert_eq!(scored_uncomm.committed_edit_count, 1);
    assert_eq!(scored_uncomm.shards_changed_per_edit_p50, None);
    assert_eq!(scored_uncomm.shards_changed_per_edit_p95, None);
    assert_eq!(scored_uncomm.bytes_sent_per_edit_p50, None);
    assert_eq!(scored_uncomm.bytes_sent_per_edit_p95, None);
    assert_eq!(scored_uncomm.edit_propagation_time_p50_ns, None);
    assert_eq!(scored_uncomm.edit_propagation_time_p95_ns, None);
    assert_eq!(scored_uncomm.per_edit[0].objects_changed, Some(3));
    assert!(!scored_uncomm.per_edit[1].committed);
    assert_eq!(scored_uncomm.per_edit[1].objects_changed, None);

    let single_uncomm =
        SeedEditCost::from_edits(&mixed_uncommitted[1..]).expect("single uncommitted valid");
    assert!(!single_uncomm.edit_converged);
    assert_eq!(single_uncomm.shards_changed_per_edit_p50, None);

    // 4. Defensive no-op & precondition rejections.
    assert!(SeedEditCost::from_edits(&[]).is_err());
    let noop_same_root = make_edit(
        0,
        true,
        true,
        Some(cid_r1.clone()),
        Some(cid_r1.clone()),
        1,
        10,
        100,
        Some(1000),
        2,
    );
    let err_same = SeedEditCost::from_edits(&[noop_same_root])
        .expect_err("R2 == R1 committed no-op must fail");
    assert!(err_same.to_string().contains("no-op"));

    let noop_zero_objs = make_edit(
        0,
        true,
        true,
        Some(cid_r1.clone()),
        Some(cid_r2.clone()),
        0,
        10,
        100,
        Some(1000),
        2,
    );
    let err_zero = SeedEditCost::from_edits(&[noop_zero_objs])
        .expect_err("objects_changed == 0 committed no-op must fail");
    assert!(err_zero.to_string().contains("no-op"));

    let bad_k1 = make_edit(
        0,
        true,
        true,
        Some(cid_r1.clone()),
        Some(cid_r2.clone()),
        3,
        10,
        100,
        Some(1000),
        1,
    );
    assert!(SeedEditCost::from_edits(&[bad_k1]).is_err());

    // 5. Across-seed aggregation and canonical JSON round-trip through
    //    ParsedScorecardReport (including mixed converged + unconverged seeds).
    let report = ScorecardReport::from_seed_results(
        ScorecardProvenance {
            simulator_version: "0.1.0".to_owned(),
            suite: "pr_smoke".to_owned(),
            scenario_name: "edit-cost-check".to_owned(),
            profile_name: "direct".to_owned(),
            scenario_manifest_sha256: "a".repeat(64),
            link_profile_sha256: "b".repeat(64),
            seed_set_id: "test-v1".to_owned(),
            seeds: vec![1000, 1001],
        },
        vec![
            SeedRunResult {
                seed: 1000,
                trace_fingerprint: "c".repeat(64),
                trace_events: 10,
                opening_speed_scheduled: false,
                opening_speed: SeedOpeningSpeed::from_raw(0, 0, 0, 0, 0, 0, 0, Vec::new(), 0, 0, 0),
                durability: None,
                hosting_cost: None,
                edit_cost: Some(scored_ok),
                safety: SeedSafetyInvariants {
                    corrupt_accepted_count: 0,
                    storage_budget_violations: 0,
                    pinned_eviction_count: 0,
                    max_honest_durable_bytes: 0,
                    honest_host_checks: Vec::new(),
                },
                total_honest_tx_bytes: 0,
                total_honest_rx_bytes: 0,
                total_honest_requests_sent: 0,
                stage2: SeedStage2Telemetry::default(),
            },
            SeedRunResult {
                seed: 1001,
                trace_fingerprint: "d".repeat(64),
                trace_events: 10,
                opening_speed_scheduled: false,
                opening_speed: SeedOpeningSpeed::from_raw(0, 0, 0, 0, 0, 0, 0, Vec::new(), 0, 0, 0),
                durability: None,
                hosting_cost: None,
                edit_cost: Some(scored_mixed),
                safety: SeedSafetyInvariants {
                    corrupt_accepted_count: 0,
                    storage_budget_violations: 0,
                    pinned_eviction_count: 0,
                    max_honest_durable_bytes: 0,
                    honest_host_checks: Vec::new(),
                },
                total_honest_tx_bytes: 0,
                total_honest_rx_bytes: 0,
                total_honest_requests_sent: 0,
                stage2: SeedStage2Telemetry::default(),
            },
        ],
    );

    let canonical = report.to_canonical_json().expect("canonical json");
    assert_eq!(
        crate::config::sha256_hex(canonical.as_bytes()),
        "b18d48d487f2e642589131ce2344271dc83bb1e0efac8e717e2494b1e3e1c21d",
        "the fixed Stage 2 edit fixture must retain its v1 encoding"
    );
    let parsed = ParsedScorecardReport::parse_str(&canonical)
        .expect("ParsedScorecardReport must parse active Dimension 4 edit_cost");
    let entry = &parsed.scenarios["edit-cost-check"]["direct"];
    assert_eq!(
        entry.dimensions["opening_speed"].status,
        crate::compare::DimensionStatus::NotYetActive
    );
    let ec_dim = &entry.dimensions["edit_cost"];
    assert_eq!(ec_dim.edit_converged, Some(false));
    assert_eq!(ec_dim.per_seed_edit_converged, Some(vec![true, false]));
    assert_eq!(
        ec_dim.metrics["shards_changed_per_edit_p50"].unit,
        Some(MetricUnit::ObjectsPreSharding)
    );
    assert_eq!(
        ec_dim.metrics["shards_changed_per_edit_p50"].median,
        Some(3.0)
    );
    assert_eq!(
        ec_dim.metrics["shards_changed_per_edit_p95"].worst,
        Some(7.0)
    );
    assert_eq!(ec_dim.metrics["bytes_sent_per_edit_p50"].worst, None);
    assert_eq!(ec_dim.metrics["edit_propagation_time_p50_s"].worst, None);
    assert!(report.render_summary().contains("Dimension 4 (Edit Cost"));
}

#[test]
fn hosting_cost_surfaces_edition_retirement_diagnostics_and_omits_when_absent() {
    use crate::compare::ParsedScorecardReport;
    use crate::stage2::{DurableStorageSample, DurableStorageTimeline};
    use collective_host::RetireMode;
    use std::collections::BTreeSet;

    let make_stage2 = |retirements: Vec<EditionRetirementTelemetry>, post_durable: u64| {
        let samples = vec![
            DurableStorageSample {
                at_ns: 0,
                total_honest_durable_bytes: 120_000,
                total_honest_durable_object_bytes: 120_000,
                total_honest_durable_metadata_bytes: 0,
                surviving_honest_hosts: 3,
                u_corpus_bytes: 40_000,
            },
            DurableStorageSample {
                at_ns: 4_000_000_000,
                total_honest_durable_bytes: 150_000,
                total_honest_durable_object_bytes: 150_000,
                total_honest_durable_metadata_bytes: 0,
                surviving_honest_hosts: 3,
                u_corpus_bytes: 50_000,
            },
            DurableStorageSample {
                at_ns: 8_000_000_000,
                total_honest_durable_bytes: post_durable,
                total_honest_durable_object_bytes: post_durable,
                total_honest_durable_metadata_bytes: 0,
                surviving_honest_hosts: 3,
                u_corpus_bytes: 50_000,
            },
            DurableStorageSample {
                at_ns: 12_000_000_000,
                total_honest_durable_bytes: post_durable,
                total_honest_durable_object_bytes: post_durable,
                total_honest_durable_metadata_bytes: 0,
                surviving_honest_hosts: 3,
                u_corpus_bytes: 40_000,
            },
        ];
        SeedStage2Telemetry {
            storage_timeline: DurableStorageTimeline::from_samples(
                2_000_000_000,
                22_000_000_000,
                samples,
            ),
            edition_retirements: retirements,
            ..SeedStage2Telemetry::default()
        }
    };

    // 1. Without retirements, diagnostics.edition_retirements is omitted.
    let s2_none = make_stage2(Vec::new(), 150_000);
    let hc_none = SeedHostingCost::from_stage2(&s2_none).expect("hosting cost");
    assert!(hc_none.edition_retirements.is_none());
    let rep_none = HostingCostReport::from_per_seed(&[&hc_none]);
    assert!(rep_none.edition_retirements.is_none());
    let json_none = rep_none.to_json();
    assert!(
        !json_none.as_object().unwrap()["diagnostics"]
            .as_object()
            .unwrap()
            .contains_key("edition_retirements")
    );

    // 2. Matched collect_unreferenced vs unpin_only expose reclaimed bytes,
    //    remaining orphan bytes, and post-grace storage ratio after 12s grace boundary.
    let cid_a = collective_object::Cid::from_draft_sha256(b"retired-orphan-a");
    let mut unpin_orphans = BTreeMap::new();
    let mut collect_deleted = BTreeSet::new();
    for host_id in 0u64..3 {
        unpin_orphans.insert((host_id, cid_a.clone()), 10_000);
        collect_deleted.insert((host_id, cid_a.clone()));
    }

    let s2_collect = make_stage2(
        vec![EditionRetirementTelemetry {
            retirement_index: 0,
            edition_index: 0,
            t_retire_ns: 8_000_000_000,
            grace_period_ns: 4_000_000_000,
            u_corpus_drop_at_ns: Some(12_000_000_000),
            mode: RetireMode::CollectUnreferenced,
            retired_roots: Vec::new(),
            hosts_retired: 3,
            hosts_skipped_offline: 0,
            hosts_deferred_incomplete: 0,
            total_objects_deleted: 9,
            total_bytes_reclaimed: 30_000,
            total_remaining_orphaned_bytes: 0,
            remaining_orphaned_objects: BTreeMap::new(),
            deleted_objects: collect_deleted.clone(),
            shared_retained_objects: BTreeSet::new(),
        }],
        120_000,
    );
    let s2_unpin = make_stage2(
        vec![EditionRetirementTelemetry {
            retirement_index: 0,
            edition_index: 0,
            t_retire_ns: 8_000_000_000,
            grace_period_ns: 4_000_000_000,
            u_corpus_drop_at_ns: Some(12_000_000_000),
            mode: RetireMode::UnpinOnly,
            retired_roots: Vec::new(),
            hosts_retired: 3,
            hosts_skipped_offline: 0,
            hosts_deferred_incomplete: 0,
            total_objects_deleted: 0,
            total_bytes_reclaimed: 0,
            total_remaining_orphaned_bytes: 30_000,
            remaining_orphaned_objects: unpin_orphans.clone(),
            deleted_objects: BTreeSet::new(),
            shared_retained_objects: BTreeSet::new(),
        }],
        150_000,
    );

    let hc_collect = SeedHostingCost::from_stage2(&s2_collect).expect("collect hc");
    let hc_unpin = SeedHostingCost::from_stage2(&s2_unpin).expect("unpin hc");

    let ret_collect = hc_collect.edition_retirements.as_ref().expect("ret diags");
    let ret_unpin = hc_unpin.edition_retirements.as_ref().expect("ret diags");
    assert_eq!(ret_collect.total_bytes_reclaimed, 30_000);
    assert_eq!(ret_collect.total_remaining_orphaned_bytes, 0);
    assert_eq!(ret_collect.post_grace_start_ns, 12_000_000_000);
    assert_eq!(ret_collect.post_grace_duration_ns, 10_000_000_000);
    assert_eq!(
        ret_collect.post_grace_storage_ratio_pair(),
        RatioPairU128::new(120_000u128 * 10_000_000_000, 40_000u128 * 10_000_000_000)
    );
    assert_eq!(ret_unpin.total_bytes_reclaimed, 0);
    assert_eq!(ret_unpin.total_remaining_orphaned_bytes, 30_000);
    assert_eq!(
        ret_unpin.post_grace_storage_ratio_pair(),
        RatioPairU128::new(150_000u128 * 10_000_000_000, 40_000u128 * 10_000_000_000)
    );

    let make_report = |hc: SeedHostingCost, s2: SeedStage2Telemetry| {
        ScorecardReport::from_seed_results(
            ScorecardProvenance {
                simulator_version: SIMULATOR_VERSION.to_owned(),
                suite: "test".to_owned(),
                scenario_name: "retire-diags".to_owned(),
                profile_name: "direct".to_owned(),
                scenario_manifest_sha256: "a".repeat(64),
                link_profile_sha256: "b".repeat(64),
                seed_set_id: "ret-test".to_owned(),
                seeds: vec![1],
            },
            vec![SeedRunResult {
                seed: 1,
                trace_fingerprint: "c".repeat(64),
                trace_events: 10,
                opening_speed_scheduled: false,
                opening_speed: SeedOpeningSpeed::from_raw(0, 0, 0, 0, 0, 0, 0, vec![], 0, 0, 0),
                durability: None,
                hosting_cost: Some(hc),
                edit_cost: None,
                safety: SeedSafetyInvariants {
                    corrupt_accepted_count: 0,
                    storage_budget_violations: 0,
                    pinned_eviction_count: 0,
                    max_honest_durable_bytes: 0,
                    honest_host_checks: Vec::new(),
                },
                total_honest_tx_bytes: 0,
                total_honest_rx_bytes: 0,
                total_honest_requests_sent: 0,
                stage2: s2,
            }],
        )
    };

    let r_collect = make_report(hc_collect, s2_collect);
    let r_unpin = make_report(hc_unpin, s2_unpin);
    let canonical_collect = r_collect.to_canonical_json().expect("canonical json");
    let canonical_unpin = r_unpin.to_canonical_json().expect("canonical json");

    // Compare parser stays completely compatible with retirement diagnostics.
    assert!(ParsedScorecardReport::parse_str(&canonical_collect).is_ok());
    assert!(ParsedScorecardReport::parse_str(&canonical_unpin).is_ok());

    let parsed_collect = JsonValue::parse(&canonical_collect).unwrap();
    let ret_json = parsed_collect.as_object().unwrap()["scenarios"]
        .as_object()
        .unwrap()["retire-diags"]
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
        .as_object()
        .unwrap();
    assert_eq!(
        ret_json["total_bytes_reclaimed"].as_object().unwrap()["median"].as_u64(),
        Some(30_000)
    );
    assert_eq!(
        ret_json["total_remaining_orphaned_bytes"]
            .as_object()
            .unwrap()["median"]
            .as_u64(),
        Some(0)
    );
    assert_eq!(
        ret_json["post_grace_storage_gb_per_useful_gb"]
            .as_object()
            .unwrap()["median"]
            .as_f64(),
        Some(3.0)
    );
    let summary_collect = r_collect.render_summary();
    assert!(summary_collect.contains("retirement_bytes_reclaimed:"));
    assert!(summary_collect.contains("retirement_orphaned_bytes:"));
    assert!(summary_collect.contains("post_grace_storage_gb/useful:"));
    assert!(summary_collect.contains("retirement[0]:"));

    // 3. Grace boundary at or past t_end leaves post-grace ratio null/unmeasurable.
    let s2_late = make_stage2(
        vec![EditionRetirementTelemetry {
            retirement_index: 0,
            edition_index: 0,
            t_retire_ns: 20_000_000_000,
            grace_period_ns: 5_000_000_000,
            u_corpus_drop_at_ns: Some(25_000_000_000),
            mode: RetireMode::CollectUnreferenced,
            retired_roots: Vec::new(),
            hosts_retired: 3,
            hosts_skipped_offline: 0,
            hosts_deferred_incomplete: 0,
            total_objects_deleted: 1,
            total_bytes_reclaimed: 1000,
            total_remaining_orphaned_bytes: 0,
            remaining_orphaned_objects: BTreeMap::new(),
            deleted_objects: BTreeSet::new(),
            shared_retained_objects: BTreeSet::new(),
        }],
        120_000,
    );
    let hc_late = SeedHostingCost::from_stage2(&s2_late).expect("late hc");
    let rep_late = HostingCostReport::from_per_seed(&[&hc_late]);
    let late_ret = rep_late.edition_retirements.as_ref().unwrap();
    assert_eq!(late_ret.post_grace_duration_ns_per_seed, vec![0]);
    assert!(late_ret.post_grace_storage_gb_per_useful_gb.unmeasurable);
    assert_eq!(late_ret.post_grace_storage_gb_per_useful_gb.median, None);

    // 4. Multi-event orphan folding:
    //    (a) Repeated unpin_only deduplicates (host_id, cid) rather than double-counting.
    let s2_double_unpin = make_stage2(
        vec![
            EditionRetirementTelemetry {
                retirement_index: 0,
                edition_index: 0,
                t_retire_ns: 8_000_000_000,
                grace_period_ns: 2_000_000_000,
                u_corpus_drop_at_ns: Some(10_000_000_000),
                mode: RetireMode::UnpinOnly,
                retired_roots: Vec::new(),
                hosts_retired: 3,
                hosts_skipped_offline: 0,
                hosts_deferred_incomplete: 0,
                total_objects_deleted: 0,
                total_bytes_reclaimed: 0,
                total_remaining_orphaned_bytes: 30_000,
                remaining_orphaned_objects: unpin_orphans.clone(),
                deleted_objects: BTreeSet::new(),
                shared_retained_objects: BTreeSet::new(),
            },
            EditionRetirementTelemetry {
                retirement_index: 1,
                edition_index: 0,
                t_retire_ns: 10_000_000_000,
                grace_period_ns: 2_000_000_000,
                u_corpus_drop_at_ns: Some(12_000_000_000),
                mode: RetireMode::UnpinOnly,
                retired_roots: Vec::new(),
                hosts_retired: 3,
                hosts_skipped_offline: 0,
                hosts_deferred_incomplete: 0,
                total_objects_deleted: 0,
                total_bytes_reclaimed: 0,
                total_remaining_orphaned_bytes: 30_000,
                remaining_orphaned_objects: unpin_orphans.clone(),
                deleted_objects: BTreeSet::new(),
                shared_retained_objects: BTreeSet::new(),
            },
        ],
        150_000,
    );
    let hc_double = SeedHostingCost::from_stage2(&s2_double_unpin).expect("double unpin hc");
    let ret_double = hc_double.edition_retirements.as_ref().unwrap();
    assert_eq!(ret_double.total_remaining_orphaned_bytes, 30_000);
    assert_eq!(ret_double.events.len(), 2);
    assert_eq!(ret_double.events[0].total_remaining_orphaned_bytes, 30_000);
    assert_eq!(ret_double.events[1].total_remaining_orphaned_bytes, 30_000);

    //    (b) unpin_only followed by collect_unreferenced removes reclaimed orphans
    //        while preserving the raw per-event snapshots.
    let s2_unpin_then_collect = make_stage2(
        vec![
            EditionRetirementTelemetry {
                retirement_index: 0,
                edition_index: 0,
                t_retire_ns: 8_000_000_000,
                grace_period_ns: 2_000_000_000,
                u_corpus_drop_at_ns: Some(10_000_000_000),
                mode: RetireMode::UnpinOnly,
                retired_roots: Vec::new(),
                hosts_retired: 3,
                hosts_skipped_offline: 0,
                hosts_deferred_incomplete: 0,
                total_objects_deleted: 0,
                total_bytes_reclaimed: 0,
                total_remaining_orphaned_bytes: 30_000,
                remaining_orphaned_objects: unpin_orphans.clone(),
                deleted_objects: BTreeSet::new(),
                shared_retained_objects: BTreeSet::new(),
            },
            EditionRetirementTelemetry {
                retirement_index: 1,
                edition_index: 0,
                t_retire_ns: 10_000_000_000,
                grace_period_ns: 2_000_000_000,
                u_corpus_drop_at_ns: Some(12_000_000_000),
                mode: RetireMode::CollectUnreferenced,
                retired_roots: Vec::new(),
                hosts_retired: 3,
                hosts_skipped_offline: 0,
                hosts_deferred_incomplete: 0,
                total_objects_deleted: 3,
                total_bytes_reclaimed: 30_000,
                total_remaining_orphaned_bytes: 0,
                remaining_orphaned_objects: BTreeMap::new(),
                deleted_objects: collect_deleted,
                shared_retained_objects: BTreeSet::new(),
            },
        ],
        120_000,
    );
    let hc_utc = SeedHostingCost::from_stage2(&s2_unpin_then_collect).expect("utc hc");
    let ret_utc = hc_utc.edition_retirements.as_ref().unwrap();
    assert_eq!(ret_utc.total_bytes_reclaimed, 30_000);
    assert_eq!(ret_utc.total_remaining_orphaned_bytes, 0);
    assert_eq!(ret_utc.events[0].total_remaining_orphaned_bytes, 30_000);
    assert_eq!(ret_utc.events[1].total_remaining_orphaned_bytes, 0);
    assert_eq!(ret_utc.events[1].total_bytes_reclaimed, 30_000);

    //    (c) Partial collection on hosts [0, 1] leaves only host 2's orphan bytes.
    let mut partial_deleted = BTreeSet::new();
    partial_deleted.insert((0u64, cid_a.clone()));
    partial_deleted.insert((1u64, cid_a));
    let s2_partial_collect = make_stage2(
        vec![
            EditionRetirementTelemetry {
                retirement_index: 0,
                edition_index: 0,
                t_retire_ns: 8_000_000_000,
                grace_period_ns: 2_000_000_000,
                u_corpus_drop_at_ns: Some(10_000_000_000),
                mode: RetireMode::UnpinOnly,
                retired_roots: Vec::new(),
                hosts_retired: 3,
                hosts_skipped_offline: 0,
                hosts_deferred_incomplete: 0,
                total_objects_deleted: 0,
                total_bytes_reclaimed: 0,
                total_remaining_orphaned_bytes: 30_000,
                remaining_orphaned_objects: unpin_orphans,
                deleted_objects: BTreeSet::new(),
                shared_retained_objects: BTreeSet::new(),
            },
            EditionRetirementTelemetry {
                retirement_index: 1,
                edition_index: 0,
                t_retire_ns: 10_000_000_000,
                grace_period_ns: 2_000_000_000,
                u_corpus_drop_at_ns: Some(12_000_000_000),
                mode: RetireMode::CollectUnreferenced,
                retired_roots: Vec::new(),
                hosts_retired: 2,
                hosts_skipped_offline: 0,
                hosts_deferred_incomplete: 0,
                total_objects_deleted: 2,
                total_bytes_reclaimed: 20_000,
                total_remaining_orphaned_bytes: 0,
                remaining_orphaned_objects: BTreeMap::new(),
                deleted_objects: partial_deleted,
                shared_retained_objects: BTreeSet::new(),
            },
        ],
        130_000,
    );
    let hc_part = SeedHostingCost::from_stage2(&s2_partial_collect).expect("partial hc");
    let ret_part = hc_part.edition_retirements.as_ref().unwrap();
    assert_eq!(ret_part.total_bytes_reclaimed, 20_000);
    assert_eq!(ret_part.total_remaining_orphaned_bytes, 10_000);
}
