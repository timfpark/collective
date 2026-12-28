//! Dimension 3 Hosting Cost, continuous storage sampling, repair-window wire
//! conservation, logical U_corpus tracking, and edition retirement tests.

use collective_object::ObjectRef;

use crate::stage2::{ActiveEdition, LogicalLeafEntry};

use crate::runner::*;
#[test]
fn stage2_replication_quiet_edits_subtree_update_and_retirements_unpin_vs_collect() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_cohort": "fiber",
            "cohorts": {
                "fiber": { "preset": "institutional_fiber" },
                "broadband": { "preset": "home_broadband" }
            }
        }"#,
    )
    .expect("valid profile");

    let build_manifest = |retire_mode: &str| {
        ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "stage2-edits-retire-{retire_mode}",
                "windows": {{
                    "warmup_ms": 4000,
                    "measurement_ms": 36000,
                    "read_timeout_ms": 4000
                }},
                "hosts": {{
                    "count": 6,
                    "storage_budget_bytes": 10485760,
                    "cohorts": [
                        {{ "cohort": "fiber", "count": 2 }},
                        {{ "cohort": "broadband", "count": 4 }}
                    ],
                    "peer_order": "seeded_shuffle",
                    "request_timeout_ms": 2000,
                    "max_retries_per_peer": 1
                }},
                "dag": {{
                    "depth": 2,
                    "fan_out": 4,
                    "leaf_bytes": 4096,
                    "publish_mode": "keyed_envelope",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                }},
                "replication": {{
                    "k_target": 3,
                    "reconcile_interval_ms": 1500,
                    "initial_jitter_max_ms": 400,
                    "wake_jitter_max_ms": 150,
                    "warmup_convergence_ms": 4000
                }},
                "edits": [
                    {{
                        "at_ms": 6000,
                        "convergence_deadline_ms": 8000,
                        "editor_host": 0,
                        "leaf_index": 10,
                        "mutation": "in_place",
                        "pin_new_root": true
                    }},
                    {{
                        "at_ms": 16000,
                        "convergence_deadline_ms": 8000,
                        "editor_host": 0,
                        "subtree_prefix": [0],
                        "mutation": "prepend_insert",
                        "insert_bytes": 64,
                        "pin_new_root": true
                    }}
                ],
                "edition_retirements": [
                    {{
                        "at_ms": 26000,
                        "edition": 0,
                        "mode": "{retire_mode}",
                        "grace_period_ms": 2000
                    }}
                ]
            }}"#
        ))
        .expect("valid Stage 2 edit/retire manifest")
    };

    let collect_manifest = build_manifest("collect_unreferenced");
    let unpin_manifest = build_manifest("unpin_only");

    let collected = run_single_seed(&collect_manifest, &profile, 5001).expect("collect run");
    let collected_dup =
        run_single_seed(&collect_manifest, &profile, 5001).expect("collect dup run");
    let unpinned = run_single_seed(&unpin_manifest, &profile, 5001).expect("unpin run");

    // Exact deterministic replay across identical seeds.
    assert_eq!(collected, collected_dup);
    assert!(collected.safety.all_passed());
    assert!(unpinned.safety.all_passed());

    // Initial warmup replication converged to k_target = 3 within [0, t_warm].
    assert!(collected.stage2.replication.initial_converged);
    assert!(collected.stage2.replication.t_initial_converged_ns.unwrap() <= 4_000_000_000);
    // 16 leaves + 4 branches + 1 root + 1 envelope = 22 objects.
    assert_eq!(
        collected.stage2.replication.initial_edition_object_count,
        22
    );
    assert_eq!(
        collected.stage2.replication.per_host_protocol_state.len(),
        6
    );

    // Edit 0: single-leaf in-place edit rewrites exactly depth + 1 = 3 DAG objects.
    assert_eq!(collected.stage2.edits.len(), 2);
    let e0 = &collected.stage2.edits[0];
    assert!(e0.committed);
    assert_eq!(e0.edition_index, Some(1));
    assert_eq!(e0.objects_changed, 3);
    assert!(e0.converged);
    assert!(e0.t_propagated_ns.unwrap() <= e0.deadline_ns.unwrap());
    assert!(e0.bytes_sent_per_edit > 0);
    assert_eq!(e0.mutated_leaf_indices, vec![10]);

    // Edit 1: subtree_prefix [0] updates 4 leaves + 1 branch + 1 root = 6 DAG objects.
    let e1 = &collected.stage2.edits[1];
    assert!(e1.committed);
    assert_eq!(e1.edition_index, Some(2));
    assert_eq!(e1.objects_changed, 6);
    assert!(e1.converged);
    assert_eq!(e1.mutated_leaf_indices, vec![0, 1, 2, 3]);
    assert!(e1.bytes_sent_per_edit > 0);

    // U_corpus accounting:
    // Initial: 16 * 4096 = 65_536
    // After edit 0: +4096 (leaf 10 altered) = 69_632
    // After edit 1: +4 * (4096 + 64) = +16_640 -> 86_272
    // After edition 0 grace period (28_000 ms): leaves unique to R1 are
    // leaf 10 (4096) + leaves 0..4 (4 * 4096) = 20_480 dropped!
    // Remaining active editions R2 & R3 share leaves 4..16 (12*4096, with leaf 10 in R2+R3)
    // plus R2's old leaves 0..4 (4*4096) and R3's new leaves 0..4 (4*4160)!
    // Specifically: R1's leaf 10 (4096) was unique to R1, while R1's leaves 0..4 were still
    // shared with R2 (not retired), so U_corpus drops by exact 4096 -> 82_176!
    assert_eq!(
        collected.stage2.storage_timeline.u_corpus_at_warm_bytes,
        65_536
    );
    assert_eq!(
        collected.stage2.storage_timeline.u_corpus_at_end_bytes,
        65_536 + 4096 + 4 * 4160 - 4096
    );

    // Retirement mode comparison: CollectUnreferenced reclaims R1-unique objects while
    // UnpinOnly retains orphans (exposing higher Hosting Cost storage_gb_per_useful_gb!).
    let ret_collect = &collected.stage2.edition_retirements[0];
    let ret_unpin = &unpinned.stage2.edition_retirements[0];
    assert!(ret_collect.hosts_retired >= 1);
    assert!(ret_collect.total_objects_deleted > 0);
    assert!(ret_collect.total_bytes_reclaimed > 0);
    assert_eq!(ret_unpin.total_objects_deleted, 0);
    assert!(ret_unpin.total_remaining_orphaned_bytes > 0);
    assert!(
        unpinned
            .stage2
            .storage_timeline
            .storage_gb_per_useful_gb()
            .unwrap()
            > collected
                .stage2
                .storage_timeline
                .storage_gb_per_useful_gb()
                .unwrap(),
        "UnpinOnly must exhibit strictly higher time-weighted hosting cost than CollectUnreferenced"
    );

    // Control-plane vs object-payload wire conservation across [0, t_end] and [t_warm, t_end].
    assert!(collected.stage2.community_total_wire.control_total_bytes() > 0);
    assert!(collected.stage2.community_total_wire.payload_total_bytes() > 0);
    assert_eq!(
        collected.stage2.community_total_wire.total_tx_bytes(),
        collected.total_honest_tx_bytes
    );
    assert_eq!(
        collected.stage2.community_total_wire.total_rx_bytes(),
        collected.total_honest_rx_bytes
    );
    let summed_window = collected
        .stage2
        .per_host_window_wire
        .values()
        .fold(crate::stage2::WireByteSplit::default(), |acc, h| {
            acc.saturating_add(h.split)
        });
    assert_eq!(summed_window, collected.stage2.community_window_wire);
}

#[test]
fn continuous_storage_sampling_prevents_last_second_deletion_gaming() {
    use crate::stage2::{DurableStorageSample, DurableStorageTimeline};

    // 100_000 B held for 89s of a 90s [10s, 100s] window, then deleted to 50_000 B for the final 1s.
    let s = |sec: u64, bytes: u64| DurableStorageSample {
        at_ns: sec * 1_000_000_000,
        total_honest_durable_bytes: bytes,
        total_honest_durable_object_bytes: bytes,
        total_honest_durable_metadata_bytes: 0,
        surviving_honest_hosts: 3,
        u_corpus_bytes: 25_000,
    };
    let tl = DurableStorageTimeline::from_samples(
        10 * 1_000_000_000,
        100 * 1_000_000_000,
        vec![s(0, 100_000), s(10, 100_000), s(99, 50_000), s(100, 50_000)],
    );
    let expected_integral: u128 = 100_000u128 * 89_000_000_000u128 + 50_000u128 * 1_000_000_000u128;
    assert_eq!(tl.window_durable_byte_ns, expected_integral);
    let mean = tl.time_weighted_mean_durable_bytes().unwrap();
    assert!(
        mean > 99_400.0 && mean < 99_500.0,
        "time-weighted mean ({mean}) must reflect 89s at 100KB rather than final 50KB"
    );
    let ratio = tl.storage_gb_per_useful_gb().unwrap();
    assert!(ratio > 3.97 && ratio < 3.98);
}

#[test]
fn u_corpus_tracks_logical_leaf_identity_identically_in_public_and_keyed_modes() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    // 257 one-byte leaves guarantee at least one duplicate 1-byte leaf
    // payload (and therefore duplicate stored leaf CID) in public mode,
    // while keyed mode assigns 257 distinct leaf CIDs. Logical U_corpus
    // must be identical in both modes across initial, edited, and retired
    // editions.
    let build = |mode: &str| {
        ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "u-corpus-logical-{mode}",
                "windows": {{ "warmup_ms": 1000, "measurement_ms": 9000 }},
                "hosts": {{ "count": 3, "storage_budget_bytes": 4194304 }},
                "dag": {{
                    "depth": 1,
                    "fan_out": 257,
                    "leaf_bytes": 1,
                    "publish_mode": "{mode}",
                    "publisher_hosts": [0]
                }},
                "replication": {{
                    "k_target": 2,
                    "reconcile_interval_ms": 500,
                    "initial_jitter_max_ms": 100,
                    "warmup_convergence_ms": 1000
                }},
                "edits": [{{
                    "at_ms": 2000,
                    "convergence_deadline_ms": 3000,
                    "editor_host": 0,
                    "leaf_index": 0,
                    "mutation": "replace",
                    "new_leaf_bytes": 3
                }}],
                "edition_retirements": [{{
                    "at_ms": 6000,
                    "edition": 0,
                    "mode": "collect_unreferenced",
                    "grace_period_ms": 1000
                }}]
            }}"#
        ))
        .expect("valid 257-leaf manifest")
    };

    let pub_res = run_single_seed(&build("public"), &profile, 808).expect("public run");
    let keyed_res = run_single_seed(&build("keyed"), &profile, 808).expect("keyed run");

    // Initial logical corpus: 257 * 1 byte = 257 in BOTH modes.
    assert_eq!(pub_res.stage2.storage_timeline.u_corpus_at_warm_bytes, 257);
    assert_eq!(
        keyed_res.stage2.storage_timeline.u_corpus_at_warm_bytes,
        257
    );

    // Peak after edit (leaf 0 replaced with 3 bytes while edition 0 still retained): 257 + 3 = 260.
    let pub_max = pub_res
        .stage2
        .storage_timeline
        .samples
        .iter()
        .map(|s| s.u_corpus_bytes)
        .max()
        .unwrap();
    let keyed_max = keyed_res
        .stage2
        .storage_timeline
        .samples
        .iter()
        .map(|s| s.u_corpus_bytes)
        .max()
        .unwrap();
    assert_eq!(pub_max, 260);
    assert_eq!(keyed_max, 260);

    // After retiring edition 0 (grace period at 7s): edition 0's unique
    // 1-byte leaf 0 drops, leaving 256 shared 1-byte leaves + 3-byte leaf 0 = 259.
    assert_eq!(pub_res.stage2.storage_timeline.u_corpus_at_end_bytes, 259);
    assert_eq!(keyed_res.stage2.storage_timeline.u_corpus_at_end_bytes, 259);
}

#[test]
fn hosting_cost_time_weighted_storage_catches_last_second_deletion_and_deduplicates_u_corpus() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    // Build three matched scenarios over [t_warm = 3s, t_end = 23s] (20s window)
    // with 3 hosts all volunteering to hold full replicas (k_target = 3):
    // - Early collect: retires edition 0 at 8s with collect_unreferenced.
    // - Late delete: unpins edition 0 at 8s (dropping U_corpus at 8s identically
    //   to early) but keeps orphaned durable objects until 22.5s (0.5s before t_end).
    // - Unpin-only: unpins edition 0 at 8s and never reclaims orphans.
    // All three keep edition 0 and edition 1 simultaneously during [4s, 8s],
    // editing 1 of 8 leaves (4096 B each) so U_corpus = 32768 + 4096 = 36864 (not 65536!).
    let build = |label: &str, retirements_json: &str| {
        ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "hosting-cost-{label}",
                "windows": {{ "warmup_ms": 3000, "measurement_ms": 20000 }},
                "hosts": {{ "count": 3, "storage_budget_bytes": 10485760 }},
                "dag": {{
                    "depth": 2,
                    "fan_out": 4,
                    "leaf_count": 8,
                    "leaf_bytes": 4096,
                    "publish_mode": "keyed",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                }},
                "replication": {{
                    "k_target": 3,
                    "reconcile_interval_ms": 1000,
                    "initial_jitter_max_ms": 200,
                    "wake_jitter_max_ms": 100,
                    "volunteer_all_tracked_roots": true,
                    "warmup_convergence_ms": 3000
                }},
                "edits": [{{
                    "at_ms": 4000,
                    "convergence_deadline_ms": 3500,
                    "editor_host": 0,
                    "leaf_index": 2,
                    "mutation": "in_place",
                    "pin_new_root": true
                }}],
                "edition_retirements": [{retirements_json}]
            }}"#
        ))
        .expect("valid hosting-cost manifest")
    };

    let early = run_single_seed(
        &build(
            "early",
            r#"{ "at_ms": 8000, "edition": 0, "mode": "collect_unreferenced", "grace_period_ms": 0 }"#,
        ),
        &profile,
        6109,
    )
    .expect("early run");
    let late = run_single_seed(
        &build(
            "late",
            r#"{ "at_ms": 8000, "edition": 0, "mode": "unpin_only", "grace_period_ms": 0 },
               { "at_ms": 22500, "edition": 0, "mode": "collect_unreferenced", "grace_period_ms": 0, "remove_from_u_corpus": false }"#,
        ),
        &profile,
        6109,
    )
    .expect("late run");
    let orphan = run_single_seed(
        &build(
            "orphan",
            r#"{ "at_ms": 8000, "edition": 0, "mode": "unpin_only", "grace_period_ms": 0 }"#,
        ),
        &profile,
        6109,
    )
    .expect("orphan run");

    let hc_early = early.hosting_cost.as_ref().expect("hosting_cost active");
    let hc_late = late.hosting_cost.as_ref().expect("hosting_cost active");
    let hc_orphan = orphan.hosting_cost.as_ref().expect("hosting_cost active");

    // Verify U_corpus shared-object deduplication across retained editions:
    // Initial edition 0 = 8 * 4096 = 32_768 B.
    // After editing 1 leaf while retaining both editions: 32_768 + 4_096 = 36_864 B (never 65_536 B!).
    // After retiring edition 0: back to 32_768 B, with identical U_corpus integral across all three runs.
    assert_eq!(hc_early.u_corpus_at_warm_bytes, 32_768);
    assert_eq!(hc_early.u_corpus_at_end_bytes, 32_768);
    assert_eq!(
        hc_early.window_u_corpus_byte_ns,
        hc_late.window_u_corpus_byte_ns
    );
    assert_eq!(
        hc_early.window_u_corpus_byte_ns,
        hc_orphan.window_u_corpus_byte_ns
    );
    let peak_u_corpus = early
        .stage2
        .storage_timeline
        .samples
        .iter()
        .map(|s| s.u_corpus_bytes)
        .max()
        .unwrap();
    assert_eq!(peak_u_corpus, 36_864);

    // Both early and late collect_unreferenced end with identical final durable bytes at t_end!
    let early_end_bytes = early
        .stage2
        .storage_timeline
        .samples
        .last()
        .unwrap()
        .total_honest_durable_bytes;
    let late_end_bytes = late
        .stage2
        .storage_timeline
        .samples
        .last()
        .unwrap()
        .total_honest_durable_bytes;
    assert_eq!(
        early_end_bytes, late_end_bytes,
        "early and late deletion must converge to identical t_end durable bytes"
    );

    // Yet time-weighted storage_gb_per_useful_gb over [t_warm, t_end] catches the
    // durable bytes held during [8s, 22.5s] even though deleted right before t_end,
    // and unpin_only stays highest!
    assert!(
        hc_late.window_durable_byte_ns > hc_early.window_durable_byte_ns,
        "late-deletion integral ({}) must exceed early-deletion integral ({})",
        hc_late.window_durable_byte_ns,
        hc_early.window_durable_byte_ns
    );
    assert!(
        hc_late.storage_gb_per_useful_gb() > hc_early.storage_gb_per_useful_gb(),
        "late-deletion storage_gb_per_useful_gb ({}) must exceed early ({})",
        hc_late.storage_gb_per_useful_gb(),
        hc_early.storage_gb_per_useful_gb()
    );
    assert!(
        hc_orphan.storage_gb_per_useful_gb() > hc_late.storage_gb_per_useful_gb(),
        "unpin_only hosting cost ({}) must exceed late-deletion ({})",
        hc_orphan.storage_gb_per_useful_gb(),
        hc_late.storage_gb_per_useful_gb()
    );

    // Traffic accounting, egress/ingress conservation, short-window daily rate omission,
    // and diagnostics (control_traffic_fraction, state_bytes_per_host, index_entries_per_host).
    assert!(!hc_early.steady_state_daily_rate_applicable);
    assert_eq!(hc_early.traffic_gb_per_useful_gb_per_day(), None);
    assert_eq!(
        hc_early.window_egress_bytes + hc_early.window_ingress_bytes,
        hc_early.window_total_wire_bytes
    );
    assert_eq!(
        hc_early.window_control_bytes + hc_early.window_payload_bytes,
        hc_early.window_total_wire_bytes
    );
    assert!(hc_early.window_total_wire_bytes > 0);
    assert!(hc_early.control_traffic_pair().as_f64().unwrap() > 0.0);
    assert!(hc_early.total_state_bytes > 0);
    assert!(hc_early.total_index_entries > 0);
    assert_eq!(hc_early.surviving_honest_hosts, 3);
}

#[test]
fn hosting_cost_isolates_repair_window_wire_bytes_with_overlapping_waves_and_exact_conservation() {
    use crate::json::JsonValue;

    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    // Scenario with steady-state traffic BEFORE departures ([3s, 6s]),
    // TWO OVERLAPPING departure repair waves:
    //   Wave 0: [6s, 11s] (host 0 departs)
    //   Wave 1: [8s, 13s] (host 1 departs -> overlaps Wave 0 on [8s, 11s]!)
    // and steady-state traffic AFTER repair ([13s, 18s]).
    let manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "repair-wire-isolation-overlap",
            "windows": { "warmup_ms": 3000, "measurement_ms": 15000 },
            "hosts": {
                "count": 6,
                "storage_budget_bytes": 10485760,
                "reader_initial_cache": "empty"
            },
            "dag": {
                "depth": 2,
                "fan_out": 2,
                "leaf_count": 4,
                "leaf_bytes": 2048,
                "publish_mode": "public",
                "pin_published_roots": true,
                "publisher_hosts": [0]
            },
            "replication": {
                "k_target": 3,
                "reconcile_interval_ms": 500,
                "initial_jitter_max_ms": 100,
                "wake_jitter_max_ms": 50,
                "volunteer_all_tracked_roots": true,
                "warmup_convergence_ms": 3000
            },
            "departures": [
                { "at_ms": 6000, "repair_horizon_ms": 5000, "hosts": [0] },
                { "at_ms": 8000, "repair_horizon_ms": 5000, "hosts": [1] }
            ],
            "workload": {
                "requests": [
                    { "at_ms": 4000, "reader_host": 5, "leaf_index": 0 },
                    { "at_ms": 7000, "reader_host": 5, "leaf_index": 1 },
                    { "at_ms": 9500, "reader_host": 5, "leaf_index": 2 },
                    { "at_ms": 12000, "reader_host": 5, "leaf_index": 3 },
                    { "at_ms": 15000, "reader_host": 4, "leaf_index": 0 }
                ]
            }
        }"#,
    )
    .expect("valid overlapping-departure manifest");

    let res = run_single_seed(&manifest, &profile, 6240).expect("run succeeds");
    let hc = res.hosting_cost.as_ref().expect("hosting_cost active");

    // Traffic occurred both inside repair windows AND outside repair windows.
    assert!(
        hc.repair_window_total_wire_bytes > 0,
        "repair windows must capture nonzero honest wire traffic"
    );
    assert!(
        hc.steady_state_total_wire_bytes > 0,
        "pre- and post-repair periods must capture nonzero steady-state wire traffic"
    );
    assert_eq!(hc.per_wave_repair_wire.len(), 2);
    let sum_individual_waves = hc.per_wave_repair_wire[0].total_wire_bytes()
        + hc.per_wave_repair_wire[1].total_wire_bytes();
    assert!(
        sum_individual_waves > hc.repair_window_total_wire_bytes,
        "overlapping waves ({sum_individual_waves} raw sum) must be unioned ({}) so overlap bytes are never charged twice",
        hc.repair_window_total_wire_bytes
    );

    // Exact conservation across every byte counter.
    assert_eq!(
        hc.repair_window_total_wire_bytes + hc.steady_state_total_wire_bytes,
        hc.window_total_wire_bytes
    );
    assert_eq!(
        hc.repair_window_egress_bytes + hc.steady_state_egress_bytes,
        hc.window_egress_bytes
    );
    assert_eq!(
        hc.repair_window_ingress_bytes + hc.steady_state_ingress_bytes,
        hc.window_ingress_bytes
    );
    assert_eq!(
        hc.repair_window_control_bytes + hc.steady_state_control_bytes,
        hc.window_control_bytes
    );
    assert_eq!(
        hc.repair_window_payload_bytes + hc.steady_state_payload_bytes,
        hc.window_payload_bytes
    );

    // Verify canonical JSON exposes both repair_window_traffic (with per_seed_waves)
    // and steady_state_traffic with exact conservation.
    let report = ScorecardReport::from_seed_results(
        ScorecardProvenance {
            simulator_version: SIMULATOR_VERSION.to_owned(),
            suite: "test".to_owned(),
            scenario_name: manifest.name.clone(),
            profile_name: profile.name.clone(),
            scenario_manifest_sha256: "a".repeat(64),
            link_profile_sha256: "b".repeat(64),
            seed_set_id: "overlap-test".to_owned(),
            seeds: vec![6240],
        },
        vec![res],
    );
    let canonical = report.to_canonical_json().expect("canonical json");
    let parsed = JsonValue::parse(&canonical).expect("parse canonical json");
    let hc_dim = parsed
        .as_object()
        .unwrap()
        .get("scenarios")
        .unwrap()
        .as_object()
        .unwrap()
        .get(&manifest.name)
        .unwrap()
        .as_object()
        .unwrap()
        .get(&profile.name)
        .unwrap()
        .as_object()
        .unwrap()
        .get("dimensions")
        .unwrap()
        .as_object()
        .unwrap()
        .get("hosting_cost")
        .unwrap()
        .as_object()
        .unwrap();
    let diags = hc_dim.get("diagnostics").unwrap().as_object().unwrap();
    let rw_json = diags
        .get("repair_window_traffic")
        .unwrap()
        .as_object()
        .unwrap();
    let ss_json = diags
        .get("steady_state_traffic")
        .unwrap()
        .as_object()
        .unwrap();
    let total_json = hc_dim
        .get("metrics")
        .unwrap()
        .as_object()
        .unwrap()
        .get("traffic_gb_per_useful_gb")
        .unwrap()
        .as_object()
        .unwrap();

    let rw_wire = rw_json["per_seed_wire_bytes"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    let ss_wire = ss_json["per_seed_wire_bytes"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    let tot_wire = total_json["per_seed_wire_bytes"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    assert_eq!(rw_wire + ss_wire, tot_wire);
    let rw_egress = rw_json["egress"].as_object().unwrap()["per_seed_bytes"]
        .as_array()
        .unwrap()[0]
        .as_u64()
        .unwrap();
    let ss_egress = ss_json["egress"].as_object().unwrap()["per_seed_bytes"]
        .as_array()
        .unwrap()[0]
        .as_u64()
        .unwrap();
    let tot_egress = diags["window_egress_bytes_per_seed"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    assert_eq!(rw_egress + ss_egress, tot_egress);
    let rw_ctrl = rw_json["per_seed_control_bytes"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    let ss_ctrl = ss_json["per_seed_control_bytes"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    let tot_ctrl = diags["window_control_bytes_per_seed"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    assert_eq!(rw_ctrl + ss_ctrl, tot_ctrl);
    let rw_pay = rw_json["per_seed_payload_bytes"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    let ss_pay = ss_json["per_seed_payload_bytes"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    let tot_pay = diags["window_payload_bytes_per_seed"].as_array().unwrap()[0]
        .as_u64()
        .unwrap();
    assert_eq!(rw_pay + ss_pay, tot_pay);
    assert_eq!(
        rw_json["per_seed_waves"].as_array().unwrap()[0]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn two_edition_shared_leaf_durability_vs_u_corpus_and_nonzero_grace_boundary() {
    use crate::scorecard::RecoveryScope;
    use collective_object::{
        CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
    };

    // Part A: Two retained editions R1 (edition 0) and R2 (edition 1) share an
    // unchanged logical leaf L_shared (2048 B) plus a per-edition leaf (1024 B).
    // Losing ONLY R1's interior branch B1 breaks R1's citation while R2 stays
    // intact. Both editions MUST contribute to pre_depart_bytes (6144 B), only
    // R2's citation to L_shared survives (4096 B surviving, 2048 B lost), and
    // L_shared MUST contribute ONLY ONCE to U_corpus (4096 B, not 6144 B)!
    {
        let encode = |links: &[Cid], payload: &[u8]| {
            let mut sorted = links.to_vec();
            sorted.sort();
            let enc = encode_object(
                &sorted,
                payload,
                CompressionCodec::NONE,
                WriteEncryption::None,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("encode");
            (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
        };

        let (l_shared_cid, l_shared_raw) = encode(&[], &vec![b's'; 2048]);
        let (l_v0_cid, l_v0_raw) = encode(&[], &vec![b'0'; 1024]);
        let (l_v1_cid, l_v1_raw) = encode(&[], &vec![b'1'; 1024]);
        let (b1_cid, b1_raw) = encode(std::slice::from_ref(&l_shared_cid), b"r1-branch");
        let (b2_cid, b2_raw) = encode(std::slice::from_ref(&l_shared_cid), b"r2-branch");
        let (r1_cid, r1_raw) = encode(&[b1_cid.clone(), l_v0_cid.clone()], b"root-r1");
        let (r2_cid, r2_raw) = encode(&[b2_cid.clone(), l_v1_cid.clone()], b"root-r2");

        let mut sim = Simulator::new(SimConfig::new(6250));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..3u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }

        // Host 0 holds B1 (sole holder); Hosts 1 & 2 hold all other objects.
        let surviving_objs = vec![
            (r1_cid.clone(), Arc::clone(&r1_raw)),
            (l_v0_cid.clone(), Arc::clone(&l_v0_raw)),
            (r2_cid.clone(), Arc::clone(&r2_raw)),
            (b2_cid.clone(), Arc::clone(&b2_raw)),
            (l_v1_cid.clone(), Arc::clone(&l_v1_raw)),
            (l_shared_cid.clone(), Arc::clone(&l_shared_raw)),
        ];
        let s0 = stores[&HostId::new(0)].clone();
        let b1_pair = (b1_cid.clone(), Arc::clone(&b1_raw));
        let all0 = surviving_objs.clone();
        sim.block_on(async move {
            for (c, r) in all0 {
                s0.put_object(&c, r).await.unwrap();
            }
            s0.put_object(&b1_pair.0, b1_pair.1).await.unwrap();
            s0.flush().await.unwrap();
        })
        .unwrap();
        for idx in [1u64, 2u64] {
            let s = stores[&HostId::new(idx)].clone();
            let objs = surviving_objs.clone();
            sim.block_on(async move {
                for (c, r) in objs {
                    s.put_object(&c, r).await.unwrap();
                }
                s.flush().await.unwrap();
            })
            .unwrap();
        }

        let obs = Stage2Observer::new(stores, transports, false, 2, 1_000);
        obs.register_initial_edition(
            ActiveEdition {
                edition_index: 0,
                root_ref: ObjectRef::public(r1_cid.clone()),
                envelope_cid: None,
                leaf_entries: vec![
                    LogicalLeafEntry {
                        cid: l_shared_cid.clone(),
                        leaf_position: 0,
                        revision: 0,
                        logical_bytes: 2048,
                        path_cids: vec![r1_cid.clone(), b1_cid.clone(), l_shared_cid.clone()],
                    },
                    LogicalLeafEntry {
                        cid: l_v0_cid.clone(),
                        leaf_position: 1,
                        revision: 0,
                        logical_bytes: 1024,
                        path_cids: vec![r1_cid.clone(), l_v0_cid.clone()],
                    },
                ],
                leaf_paths: vec![],
                leaf_payloads: vec![],
                member_cids: BTreeSet::from([
                    r1_cid.clone(),
                    b1_cid.clone(),
                    l_shared_cid.clone(),
                    l_v0_cid.clone(),
                ]),
                retired: false,
                in_u_corpus: true,
            },
            0,
        );

        // Commit R2 as second retained edition sharing L_shared at (pos=0, rev=0).
        obs.register_scheduled_edit(0, 500, true, HostId::new(1), 2, vec![1]);
        obs.commit_edit_edition(
            0,
            500,
            1_000,
            r1_cid.clone(),
            ActiveEdition {
                edition_index: 1,
                root_ref: ObjectRef::public(r2_cid.clone()),
                envelope_cid: None,
                leaf_entries: vec![
                    LogicalLeafEntry {
                        cid: l_shared_cid.clone(),
                        leaf_position: 0,
                        revision: 0,
                        logical_bytes: 2048,
                        path_cids: vec![r2_cid.clone(), b2_cid.clone(), l_shared_cid.clone()],
                    },
                    LogicalLeafEntry {
                        cid: l_v1_cid.clone(),
                        leaf_position: 1,
                        revision: 1,
                        logical_bytes: 1024,
                        path_cids: vec![r2_cid.clone(), l_v1_cid.clone()],
                    },
                ],
                leaf_paths: vec![],
                leaf_payloads: vec![],
                member_cids: BTreeSet::from([
                    r2_cid.clone(),
                    b2_cid.clone(),
                    l_shared_cid.clone(),
                    l_v1_cid.clone(),
                ]),
                retired: false,
                in_u_corpus: true,
            },
            vec![r2_cid, b2_cid, l_v1_cid],
            0,
            crate::stage2::WireByteSplit::default(),
            CancellationToken::new(),
        );
        obs.snapshot_at_warm(1_000);

        sim.depart_host(HostId::new(0)).unwrap();
        obs.begin_departure_wave(0, 2_000, 4_000, 2, &[HostId::new(0)], true)
            .expect("departure begins");
        obs.finalize_departure_wave(0, 6_000).unwrap();
        let tel = obs
            .finish(1_000, 6_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();

        let dur = SeedDurability::from_departures(&tel.departures).expect("durability");
        assert_eq!(
            dur.pre_depart_bytes, 6144,
            "both retained editions R1 (3072) and R2 (3072) must contribute to pre_depart_bytes"
        );
        assert_eq!(
            dur.verifiable_surviving_bytes, 4096,
            "R1's broken citation to L_shared (2048 B) must count as lost even while R2's citation survives"
        );
        assert_eq!(dur.lost_bytes, 2048);
        assert!((dur.data_loss_fraction() - (2048.0 / 6144.0)).abs() < 1e-12);
        assert_eq!(dur.recovery_scope, RecoveryScope::PartialAfterLoss);

        let hc = SeedHostingCost::from_stage2(&tel).expect("hosting cost");
        assert_eq!(
            hc.u_corpus_at_warm_bytes, 4096,
            "shared logical leaf must contribute only once to U_corpus (2048 + 1024 + 1024)"
        );
        assert_eq!(hc.u_corpus_at_end_bytes, 4096);
        assert_eq!(hc.window_u_corpus_byte_ns, 4096u128 * 5_000u128);
    }

    // Part B: Exact nonzero grace boundary + unpin_only vs collect_unreferenced.
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    let build = |mode: &str| {
        ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "grace-boundary-{mode}",
                "windows": {{ "warmup_ms": 3000, "measurement_ms": 20000 }},
                "hosts": {{ "count": 3, "storage_budget_bytes": 10485760 }},
                "dag": {{
                    "depth": 2,
                    "fan_out": 4,
                    "leaf_count": 8,
                    "leaf_bytes": 4096,
                    "publish_mode": "keyed",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                }},
                "replication": {{
                    "k_target": 3,
                    "reconcile_interval_ms": 1000,
                    "initial_jitter_max_ms": 200,
                    "wake_jitter_max_ms": 100,
                    "volunteer_all_tracked_roots": true,
                    "warmup_convergence_ms": 3000
                }},
                "edits": [{{
                    "at_ms": 4000,
                    "convergence_deadline_ms": 3500,
                    "editor_host": 0,
                    "leaf_index": 2,
                    "mutation": "in_place",
                    "pin_new_root": true
                }}],
                "edition_retirements": [{{
                    "at_ms": 8000,
                    "edition": 0,
                    "mode": "{mode}",
                    "grace_period_ms": 4000
                }}]
            }}"#
        ))
        .expect("valid grace-boundary manifest")
    };

    let collected =
        run_single_seed(&build("collect_unreferenced"), &profile, 6251).expect("collect run");
    let unpinned = run_single_seed(&build("unpin_only"), &profile, 6251).expect("unpin run");

    let hc_collect = collected.hosting_cost.as_ref().expect("hosting_cost");
    let hc_unpin = unpinned.hosting_cost.as_ref().expect("hosting_cost");

    // Exact nonzero grace boundary:
    // - [3s, 4s): edition 0 only -> U_corpus = 32_768 B (1s)
    // - [4s, 8s): editions 0 & 1 retained -> U_corpus = 36_864 B (4s)
    // - [8s, 12s): edition 0 retired, STILL inside 4s grace period -> U_corpus = 36_864 B (4s)
    // - [12s, 23s]: grace period elapsed at exact 12_000 ms -> U_corpus = 32_768 B (11s)
    let ns_per_s = 1_000_000_000u128;
    let expected_u_corpus_byte_ns =
        32_768u128 * ns_per_s + 36_864u128 * (8 * ns_per_s) + 32_768u128 * (11 * ns_per_s);
    assert_eq!(
        hc_collect.window_u_corpus_byte_ns,
        expected_u_corpus_byte_ns
    );
    assert_eq!(hc_unpin.window_u_corpus_byte_ns, expected_u_corpus_byte_ns);

    // Verify sample right at retirement (8s) STILL holds 36_864 B and sample at
    // exact grace expiry (12s) drops to 32_768 B.
    let samples = &collected.stage2.storage_timeline.samples;
    let u_at_retire = samples
        .iter()
        .rev()
        .find(|s| s.at_ns <= 8_000_000_000)
        .expect("sample at 8s")
        .u_corpus_bytes;
    assert_eq!(
        u_at_retire, 36_864,
        "retired-only bytes must remain in U_corpus during nonzero grace period"
    );
    let u_before_grace_end = samples
        .iter()
        .rev()
        .find(|s| s.at_ns < 12_000_000_000)
        .expect("sample before 12s")
        .u_corpus_bytes;
    assert_eq!(u_before_grace_end, 36_864);
    let u_at_grace_end = samples
        .iter()
        .find(|s| s.at_ns == 12_000_000_000)
        .expect("exact sample at grace expiry 12s")
        .u_corpus_bytes;
    assert_eq!(
        u_at_grace_end, 32_768,
        "retired-only bytes must drop from U_corpus at exact t_retire + grace_period"
    );

    // Compare unpin_only vs collect_unreferenced.
    let ret_collect = &collected.stage2.edition_retirements[0];
    let ret_unpin = &unpinned.stage2.edition_retirements[0];
    assert_eq!(ret_collect.u_corpus_drop_at_ns, Some(12_000_000_000));
    assert_eq!(ret_unpin.u_corpus_drop_at_ns, Some(12_000_000_000));
    assert!(ret_collect.total_objects_deleted > 0);
    assert!(ret_collect.total_bytes_reclaimed > 0);
    assert_eq!(ret_collect.total_remaining_orphaned_bytes, 0);
    assert_eq!(ret_unpin.total_objects_deleted, 0);
    assert_eq!(ret_unpin.total_bytes_reclaimed, 0);
    assert!(ret_unpin.total_remaining_orphaned_bytes > 0);
    assert!(hc_unpin.window_durable_byte_ns > hc_collect.window_durable_byte_ns);
    assert!(hc_unpin.storage_gb_per_useful_gb() > hc_collect.storage_gb_per_useful_gb());
}

#[test]
fn stage2_partial_retirement_prevents_rediscovery_reuses_slots_and_preserves_runner_options() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_cohort": "fiber",
            "cohorts": {
                "fiber": { "preset": "institutional_fiber" }
            }
        }"#,
    )
    .expect("valid profile");

    let build_manifest = |mode: &str, untrack_root: bool, max_tracked_roots: usize| {
        ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "stage2-partial-retire-{mode}-{untrack_root}-{max_tracked_roots}",
                "windows": {{
                    "warmup_ms": 3000,
                    "measurement_ms": 25000,
                    "read_timeout_ms": 3000
                }},
                "hosts": {{
                    "count": 4,
                    "storage_budget_bytes": 10485760,
                    "peer_order": "seeded_shuffle",
                    "request_timeout_ms": 1500,
                    "max_retries_per_peer": 1
                }},
                "dag": {{
                    "depth": 2,
                    "fan_out": 3,
                    "leaf_bytes": 4096,
                    "publish_mode": "keyed_envelope",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                }},
                "replication": {{
                    "k_target": 3,
                    "reconcile_interval_ms": 1000,
                    "initial_jitter_max_ms": 200,
                    "wake_jitter_max_ms": 100,
                    "warmup_convergence_ms": 3000,
                    "volunteer_hosts": [0, 1, 2, 3],
                    "max_tracked_roots": {max_tracked_roots}
                }},
                "edits": [
                    {{
                        "at_ms": 4000,
                        "convergence_deadline_ms": 6000,
                        "editor_host": 0,
                        "leaf_index": 0,
                        "mutation": "in_place",
                        "pin_new_root": true,
                        "announce": true
                    }},
                    {{
                        "at_ms": 18000,
                        "convergence_deadline_ms": 6000,
                        "editor_host": 0,
                        "leaf_index": 1,
                        "mutation": "in_place",
                        "pin_new_root": true,
                        "announce": true
                    }}
                ],
                "edition_retirements": [
                    {{
                        "at_ms": 12000,
                        "edition": 0,
                        "hosts": [0, 1, 2],
                        "mode": "{mode}",
                        "untrack_root": {untrack_root},
                        "grace_period_ms": 1000
                    }}
                ]
            }}"#
        ))
        .expect("valid partial-retirement manifest")
    };

    // 1. CollectUnreferenced with untrack_root = true and tight max_tracked_roots = 2:
    //    hosts [0, 1, 2] retire edition 0 while host-3 stays online listing it across
    //    multiple reconciliation passes; retired hosts never re-fetch edition 0 and
    //    reuse the freed tracked-root slot for edit[1].
    let collect_manifest = build_manifest("collect_unreferenced", true, 2);
    let collected = run_single_seed(&collect_manifest, &profile, 7501).expect("collect run");
    let collected_dup =
        run_single_seed(&collect_manifest, &profile, 7501).expect("collect dup run");
    assert_eq!(collected, collected_dup);
    assert!(collected.safety.all_passed());
    assert!(collected.stage2.replication.initial_converged);
    assert!(collected.stage2.edits[0].converged);
    assert!(
        collected.stage2.edits[1].converged,
        "edit[1] must reuse the freed tracked-root slot and converge across retired hosts; edit1={:?} ret={:?} diag={:?}",
        collected.stage2.edits[1],
        collected.stage2.edition_retirements[0],
        collected.stage2.replication.per_host_protocol_state,
    );

    let ret_collect = &collected.stage2.edition_retirements[0];
    assert_eq!(ret_collect.hosts_retired, 3);
    assert!(ret_collect.total_objects_deleted > 0);
    assert!(ret_collect.total_bytes_reclaimed > 0);
    assert_eq!(ret_collect.total_remaining_orphaned_bytes, 0);

    for host_idx in 0u64..=2 {
        let diag = collected.stage2.replication.per_host_protocol_state[&host_idx];
        assert_eq!(diag.tracked_roots_count, 2);
        assert_eq!(diag.retired_roots_count, 2); // R0 + E0 suppressed locally
    }
    let host3_diag = collected.stage2.replication.per_host_protocol_state[&3];
    assert_eq!(host3_diag.tracked_roots_count, 2);
    assert_eq!(host3_diag.retired_roots_count, 0);

    // Verify zero resurrection in [12_000ms, 18_000ms): after retirement flushes finish
    // at 12_000ms, honest durable bytes must stay flat (never climb back up).
    let samples = &collected.stage2.storage_timeline.samples;
    let post_retire_at_12s = samples
        .iter()
        .rev()
        .find(|s| s.at_ns <= 12_000_000_000)
        .expect("sample at/before 12s")
        .total_honest_durable_bytes;
    let pre_retire = samples
        .iter()
        .rev()
        .find(|s| s.at_ns < 12_000_000_000)
        .expect("sample before 12s")
        .total_honest_durable_bytes;
    assert!(post_retire_at_12s < pre_retire);
    for sample in samples
        .iter()
        .filter(|s| s.at_ns > 12_000_000_000 && s.at_ns < 18_000_000_000)
    {
        assert_eq!(
            sample.total_honest_durable_bytes, post_retire_at_12s,
            "retired edition must not be resurrected by host-3 at {}ns",
            sample.at_ns
        );
    }

    // 2. UnpinOnly with untrack_root = true also clears tracking, suppresses
    //    re-admission, and frees the slot for edit[1] while retaining orphans.
    let unpin_manifest = build_manifest("unpin_only", true, 2);
    let unpinned = run_single_seed(&unpin_manifest, &profile, 7501).expect("unpin run");
    assert!(unpinned.safety.all_passed());
    assert!(unpinned.stage2.edits[1].converged);
    let ret_unpin = &unpinned.stage2.edition_retirements[0];
    assert_eq!(ret_unpin.hosts_retired, 3);
    assert_eq!(ret_unpin.total_objects_deleted, 0);
    assert!(ret_unpin.total_remaining_orphaned_bytes > 0);
    for host_idx in 0u64..=2 {
        let diag = unpinned.stage2.replication.per_host_protocol_state[&host_idx];
        assert_eq!(diag.tracked_roots_count, 2);
        assert_eq!(diag.retired_roots_count, 2);
    }
    assert!(
        unpinned
            .stage2
            .storage_timeline
            .storage_gb_per_useful_gb()
            .unwrap()
            > collected
                .stage2
                .storage_timeline
                .storage_gb_per_useful_gb()
                .unwrap()
    );

    // 3. Explicit keep-tracking request (untrack_root = false) is NOT silently
    //    overridden: at max_tracked_roots = 2, edit[1] surfaces the full-table error;
    //    at max_tracked_roots = 4, edition 0 stays tracked with retired_roots_count = 0.
    let keep_full = build_manifest("collect_unreferenced", false, 2);
    let keep_err = run_single_seed(&keep_full, &profile, 7501)
        .expect_err("untrack_root=false must keep slot occupied and fail edit[1] tracking");
    assert!(
        keep_err.to_string().contains("tracked root table full"),
        "unexpected error: {keep_err}"
    );

    let keep_room = build_manifest("collect_unreferenced", false, 4);
    let kept = run_single_seed(&keep_room, &profile, 7501).expect("keep-tracking run");
    assert!(kept.safety.all_passed());
    assert!(kept.stage2.edits[1].converged);
    for host_idx in 0u64..=2 {
        let diag = kept.stage2.replication.per_host_protocol_state[&host_idx];
        assert_eq!(diag.tracked_roots_count, 3);
        assert_eq!(diag.retired_roots_count, 0);
    }
}

#[test]
fn host_gc_over_sim_local_store_is_crash_durable_and_preserves_pins_with_zero_peer_io() {
    use collective_host::{
        CommitOptions, CommitParentRef, DagNode, DagNodeEdit, EditOptions, Host, HostCapabilities,
        ObjectEncryption, PublishOptions, RetireOptions,
    };
    use collective_object::{
        COMMIT_V1, CompressionCodec, FormatPolicy, ObjectBounds, Schema, SerializationCodec,
        decode_object_with_serialization,
    };
    use collective_storage::LocalStore;
    use collective_transport::PeerId;

    let mut sim = Simulator::new(SimConfig::new(8510));
    let ctx = sim
        .add_host(SimHostConfig::new(256 * 1024).with_name("gc-sim-host"))
        .expect("add host");
    let host_id = ctx.host_id();
    let store = ctx.store().clone();
    let transport = ctx.transport().clone();

    let build_host = |ctx: &collective_sim::HostContext| {
        Arc::new(Host::new(
            workload_host_config(PeerId::from_static(b"gc-sim-host")),
            HostCapabilities::new(
                ctx.clock_arc(),
                ctx.rng_source_arc(),
                ctx.tasks().child_group(),
                ctx.transport_arc(),
                ctx.store_arc(),
            ),
        ))
    };

    let host = build_host(&ctx);
    let (c1_cid, r1_cid, c2_cid, r2_cid, shared_cid, stray_cid, history_key) = {
        let host_ref = Arc::clone(&host);
        sim.block_on(async move {
            let (enc_l1, l1) = host_ref
                .encode_dag_node(
                    &DagNode::leaf(b"old-leaf"),
                    CompressionCodec::NONE,
                    ObjectEncryption::Public,
                )
                .unwrap();
            let (enc_ls, ls) = host_ref
                .encode_dag_node(
                    &DagNode::leaf(b"shared-leaf"),
                    CompressionCodec::NONE,
                    ObjectEncryption::Public,
                )
                .unwrap();
            let (enc_r1, r1) = host_ref
                .encode_dag_node(
                    &DagNode::branch([("a", l1), ("s", ls.clone())]),
                    CompressionCodec::NONE,
                    ObjectEncryption::Public,
                )
                .unwrap();
            host_ref
                .publish_dag([enc_l1, enc_ls, enc_r1], r1.clone(), &PublishOptions::new())
                .await
                .unwrap();
            let c1 = host_ref
                .commit_edition(Vec::new(), r1.clone(), "v1", &CommitOptions::new())
                .await
                .unwrap();

            let edit = host_ref
                .edit_dag_node(
                    &r1,
                    DagNodeEdit::set_leaf(["a"], b"new-leaf"),
                    &EditOptions::new(),
                )
                .await
                .unwrap();
            let c2 = host_ref
                .commit_edition(
                    vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
                    edit.root_ref.clone(),
                    "v2",
                    &CommitOptions::new(),
                )
                .await
                .unwrap();

            let (stray, stray_ref) = host_ref
                .encode_dag_node(
                    &DagNode::leaf(b"stray-sim-orphan"),
                    CompressionCodec::NONE,
                    ObjectEncryption::Public,
                )
                .unwrap();
            host_ref.write_objects([stray], &[]).await.unwrap();

            // Opt-in history pin prevents reclaiming C1 until released!
            let key = b"sim-history-pin".to_vec();
            host_ref
                .pin_history_root(&key, c1.commit_ref.cid())
                .await
                .unwrap();
            let held = host_ref
                .retire_roots(
                    &[c1.commit_ref.cid().clone(), r1.cid().clone()],
                    &RetireOptions::collect_unreferenced(),
                )
                .await
                .unwrap();
            assert_eq!(held.deleted_cids, vec![stray_ref.cid().clone()]);

            (
                c1.commit_ref.cid().clone(),
                r1.cid().clone(),
                c2.commit_ref.cid().clone(),
                edit.root_ref.cid().clone(),
                ls.cid().clone(),
                stray_ref.cid().clone(),
                key,
            )
        })
        .unwrap()
    };

    for (cid, expected) in [
        (&r1_cid, collective_host::DAG_NODE_V1),
        (&r2_cid, collective_host::DAG_NODE_V1),
        (&shared_cid, collective_host::DAG_NODE_V1),
        (&c1_cid, COMMIT_V1),
        (&c2_cid, COMMIT_V1),
    ] {
        let raw = store.get_durable_object(cid).unwrap();
        let decoded = decode_object_with_serialization(
            cid,
            &raw,
            None,
            SerializationCodec::DRAFT_NAMESPACED_V1,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap();
        assert_eq!(
            Schema::decode_prefix(decoded.entity_bytes()).unwrap().0,
            expected
        );
    }

    // Crash and restart: stray stays deleted, opt-in history pin survives and still protects C1!
    let restarted_ctx = sim.crash_and_restart_host(host_id).unwrap();
    let restarted_host = build_host(&restarted_ctx);
    {
        let store_ref = store.clone();
        let host_ref = Arc::clone(&restarted_host);
        let c1_cid_c = c1_cid.clone();
        let r1_cid_c = r1_cid.clone();
        let c2_cid_c = c2_cid.clone();
        let r2_cid_c = r2_cid.clone();
        let shared_cid_c = shared_cid.clone();
        let stray_cid_c = stray_cid.clone();
        let key_c = history_key.clone();
        sim.block_on(async move {
            assert!(!store_ref.contains_object(&stray_cid_c).await.unwrap());
            assert!(store_ref.contains_object(&c1_cid_c).await.unwrap());
            assert_eq!(
                host_ref.history_pin(&key_c).await.unwrap(),
                Some(c1_cid_c.clone())
            );

            // Release last history pin and sweep durably.
            assert!(host_ref.unpin_history_root(&key_c).await.unwrap());
            let swept = host_ref
                .collect_garbage(&RetireOptions::collect_unreferenced())
                .await
                .unwrap();
            assert!(swept.deleted_cids.contains(&c1_cid_c));
            assert!(swept.deleted_cids.contains(&r1_cid_c));
            assert!(!swept.deleted_cids.contains(&shared_cid_c));
            assert!(store_ref.is_pinned(&c2_cid_c).await.unwrap());
            assert!(store_ref.is_pinned(&r2_cid_c).await.unwrap());
        })
        .unwrap();
    }

    // Second crash confirms GC reclamation is crash-durable with zero peer I/O!
    sim.crash_and_restart_host(host_id).unwrap();
    {
        let store_ref = store.clone();
        sim.block_on(async move {
            let remaining = store_ref.list_object_cids().await.unwrap();
            assert!(!remaining.contains(&c1_cid));
            assert!(!remaining.contains(&r1_cid));
            assert!(remaining.contains(&c2_cid));
            assert!(remaining.contains(&r2_cid));
            assert!(remaining.contains(&shared_cid));
        })
        .unwrap();
    }
    let net_tel = transport.telemetry();
    assert_eq!(net_tel.tx_bytes, 0);
    assert_eq!(net_tel.rx_bytes, 0);
}
