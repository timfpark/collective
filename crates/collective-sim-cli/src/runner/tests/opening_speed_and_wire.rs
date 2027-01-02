//! Opening Speed, per-read wire accounting, sleep/departure read lifecycle, and
//! basic Stage 1 / Stage 2 runner tests.

use std::path::Path;
use std::pin::pin;

use collective_runtime::{BoxFuture, Clock, DurationNs, select_biased};
use collective_sim::{
    LinkProfile, OutboundWireCounter, SimFaultAction, gbps, mbps, serialized_bytes_in,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerContext, PeerHandler, TransportError,
};

use crate::runner::wire::{AttemptScopedTransport, WithWireCounter};
use crate::runner::workload::{
    CompletedReadEvent, OpeningSpeedAccumulator, ReadAttemptOutcome, ReadRootHandle, ReadRootTarget,
};
use crate::runner::*;

fn test_direct_profile() -> LinkProfileConfig {
    LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_cohort": "slow",
            "cohorts": {
                "fiber": { "preset": "institutional_fiber" },
                "slow": {
                    "downlink_bps": 1000000,
                    "uplink_bps": 1000000,
                    "base_rtt_ms": 200,
                    "max_jitter_ms": 0
                }
            }
        }"#,
    )
    .expect("valid test profile")
}
#[test]
fn overlapping_warmup_and_tail_reads_do_not_pollute_eligible_wire_bytes() {
    let profile = test_direct_profile();
    // With 200ms base RTT per object (2 remote fetches = ~400+ ms per read):
    // - Warmup read starts at 900ms (< t_warm = 1000ms) and finishes AFTER
    //   the eligible read starts at 1000ms.
    // - Eligible read starts at 1000ms and finishes around ~1450ms.
    // - Tail read starts at 1100ms (> t_end - T_read_max = 1050ms) and
    //   transfers bytes BEFORE the eligible read finishes.
    let baseline_manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "overlap-baseline",
            "windows": {
                "warmup_ms": 1000,
                "measurement_ms": 1050,
                "read_timeout_ms": 1000
            },
            "hosts": {
                "count": 2,
                "storage_budget_bytes": 1048576,
                "cohorts": [
                    { "cohort": "fiber", "count": 1 },
                    { "cohort": "slow", "count": 1 }
                ],
                "cache_policy": "disabled",
                "peer_order": "configured",
                "request_timeout_ms": 900,
                "max_retries_per_peer": 0
            },
            "collection": {
                "books": [{ "title": "Town History", "page_count": 3, "page_bytes": 4096 }],
                "publisher_hosts": [0]
            },
            "workload": {
                "requests": [
                    { "at_ms": 1000, "reader_host": 1, "book": "Town History", "page": 2 }
                ]
            }
        }"#,
    )
    .expect("valid baseline manifest");

    let overlapping_manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "overlap-with-excluded",
            "windows": {
                "warmup_ms": 1000,
                "measurement_ms": 1050,
                "read_timeout_ms": 1000
            },
            "hosts": {
                "count": 2,
                "storage_budget_bytes": 1048576,
                "cohorts": [
                    { "cohort": "fiber", "count": 1 },
                    { "cohort": "slow", "count": 1 }
                ],
                "cache_policy": "disabled",
                "peer_order": "configured",
                "request_timeout_ms": 900,
                "max_retries_per_peer": 0
            },
            "collection": {
                "books": [{ "title": "Town History", "page_count": 3, "page_bytes": 4096 }],
                "publisher_hosts": [0]
            },
            "workload": {
                "requests": [
                    { "at_ms": 900,  "reader_host": 1, "book": "Town History", "page": 1 },
                    { "at_ms": 1000, "reader_host": 1, "book": "Town History", "page": 2 },
                    { "at_ms": 1100, "reader_host": 1, "book": "Town History", "page": 3 }
                ]
            }
        }"#,
    )
    .expect("valid overlapping manifest");

    let baseline = run_single_seed(&baseline_manifest, &profile, 11).expect("baseline run");
    let overlapping =
        run_single_seed(&overlapping_manifest, &profile, 11).expect("overlapping run");

    assert_eq!(baseline.opening_speed.eligible_read_attempts, 1);
    assert_eq!(baseline.opening_speed.verified_complete_reads, 1);
    assert_eq!(overlapping.opening_speed.eligible_read_attempts, 1);
    assert_eq!(overlapping.opening_speed.verified_complete_reads, 1);
    assert_eq!(overlapping.opening_speed.excluded_warmup_attempts, 1);
    assert_eq!(overlapping.opening_speed.excluded_tail_attempts, 1);

    // Excluded warmup and tail reads genuinely sent wire traffic...
    assert!(
        overlapping.total_honest_tx_bytes + overlapping.total_honest_rx_bytes
            > baseline.total_honest_tx_bytes + baseline.total_honest_rx_bytes
    );
    // ...yet eligible read wire bytes and plaintext bytes remain exact!
    assert_eq!(
        overlapping.opening_speed.total_honest_read_wire_bytes,
        baseline.opening_speed.total_honest_read_wire_bytes,
        "overlapping warmup/tail reads must not inflate eligible wire bytes"
    );
    assert_eq!(
        overlapping.opening_speed.verified_useful_read_bytes,
        baseline.opening_speed.verified_useful_read_bytes
    );
}

struct FixedBytesHandler(Bytes);

impl PeerHandler for FixedBytesHandler {
    fn handle_request<'a>(
        &'a self,
        _ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        let body = self.0.clone();
        Box::pin(async move { Ok(body) })
    }

    fn handle_stream<'a>(
        &'a self,
        _ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move { Err(TransportError::NotFound) })
    }
}

#[test]
fn exact_wire_accounting_with_inbound_serving_oversized_prefail_and_cancellation() {
    let mut sim = Simulator::with_seed(99);
    // 15 Mbps uplink, 1 Gbps downlink, 10 ms RTT (5 ms each leg), zero jitter.
    let link = LinkProfile::new(gbps(1), mbps(15), DurationNs::from_millis(10));
    let server = sim
        .add_host(SimHostConfig::new(8192).with_link_profile(link))
        .unwrap();
    let reader = sim
        .add_host(SimHostConfig::new(8192).with_link_profile(link))
        .unwrap();
    let inbound_peer = sim
        .add_host(SimHostConfig::new(8192).with_link_profile(link))
        .unwrap();

    server.register_handler(Arc::new(FixedBytesHandler(Bytes::from(vec![0x11u8; 512]))));
    reader.register_handler(Arc::new(FixedBytesHandler(Bytes::from(vec![
        0x22u8;
        3_000
    ]))));

    let scoped_transport = AttemptScopedTransport::new(reader.transport().clone());
    let server_peer = server.peer_id().clone();
    let reader_peer = reader.peer_id().clone();
    let reader_id = reader.host_id();
    let server_id = server.host_id();

    // Reader serves an inbound request so requests_received > 0.
    let served = sim
        .block_on({
            let t = inbound_peer.transport().clone();
            let p = reader_peer.clone();
            async move {
                t.request(
                    &p,
                    OP_GET_OBJECT,
                    Bytes::from(vec![0xAAu8; 250]),
                    CallOptions::default(),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(served.len(), 3_000);
    assert_eq!(
        sim.host_network_telemetry(reader_id)
            .unwrap()
            .requests_received,
        1
    );

    // 1. Oversized response while concurrently serving an inbound request on the same reader.
    sim.inject_next_fault(
        Some(reader_id),
        Some(server_id),
        Some(OP_GET_OBJECT),
        SimFaultAction::oversized(512),
    );
    let inbound_done = Arc::new(Mutex::new(None));
    inbound_peer
        .spawn({
            let t_in = inbound_peer.transport().clone();
            let p_in = reader_peer;
            let slot = Arc::clone(&inbound_done);
            async move {
                let res = t_in
                    .request(
                        &p_in,
                        OP_GET_OBJECT,
                        Bytes::from(vec![2u8; 100]),
                        CallOptions::default(),
                    )
                    .await;
                *slot.lock().unwrap() = Some(res);
            }
        })
        .unwrap();
    let c_oversized = OutboundWireCounter::new();
    let out_res = sim
        .block_on({
            let p_out = server_peer.clone();
            let c = c_oversized.clone();
            async move {
                WithWireCounter::new(
                    c,
                    pin!(scoped_transport.request(
                        &p_out,
                        OP_GET_OBJECT,
                        Bytes::from(vec![1u8; 48]),
                        CallOptions::default().with_max_response_bytes(256),
                    )),
                )
                .await
            }
        })
        .unwrap();
    sim.run_until_idle().unwrap();
    assert_eq!(out_res, Err(TransportError::MalformedResponse));
    assert_eq!(
        inbound_done
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap()
            .len(),
        3_000
    );
    assert_eq!(
        sim.host_network_telemetry(reader_id)
            .unwrap()
            .requests_received,
        2
    );
    assert_eq!(c_oversized.tx_bytes(), 48);
    assert_eq!(c_oversized.rx_bytes(), 257);
    assert_eq!(c_oversized.total_wire_bytes(), 48 + 257);

    // 2. Pre-transmission injected Fail(NotFound) charges 0 bytes.
    sim.inject_next_fault(
        Some(reader_id),
        Some(server_id),
        Some(OP_GET_OBJECT),
        SimFaultAction::Fail(TransportError::NotFound),
    );
    let c_prefail = OutboundWireCounter::new();
    let tel_before = sim.host_network_telemetry(reader_id).unwrap();
    let scoped_transport2 = AttemptScopedTransport::new(reader.transport().clone());
    let prefail_res = sim
        .block_on({
            let p = server_peer.clone();
            let c = c_prefail.clone();
            async move {
                WithWireCounter::new(
                    c,
                    pin!(scoped_transport2.request(
                        &p,
                        OP_GET_OBJECT,
                        Bytes::from(vec![3u8; 48]),
                        CallOptions::default(),
                    )),
                )
                .await
            }
        })
        .unwrap();
    assert_eq!(prefail_res, Err(TransportError::NotFound));
    let tel_after = sim.host_network_telemetry(reader_id).unwrap();
    assert_eq!(c_prefail.total_wire_bytes(), 0);
    assert_eq!(
        tel_after.total_wire_bytes() - tel_before.total_wire_bytes(),
        0
    );

    // 3. Cancellation / drop mid-transfer records exact partial bytes.
    let c_cancel = OutboundWireCounter::new();
    let tel_before = sim.host_network_telemetry(reader_id).unwrap();
    let scoped_transport3 = AttemptScopedTransport::new(reader.transport().clone());
    let clock = reader.clock().clone();
    let payload_len = 60_000usize; // 32 ms on 15 Mbps uplink (within 64 KiB cap)
    sim.block_on({
        let p = server_peer;
        let c = c_cancel.clone();
        async move {
            let inner_req = pin!(scoped_transport3.request(
                &p,
                OP_GET_OBJECT,
                Bytes::from(vec![4u8; payload_len]),
                CallOptions::default(),
            ));
            let req = pin!(WithWireCounter::new(c, inner_req));
            let sleep = pin!(clock.sleep(DurationNs::from_millis(16)));
            let _ = select_biased(sleep, req).await;
        }
    })
    .unwrap();
    let tel_after = sim.host_network_telemetry(reader_id).unwrap();
    let expected_partial =
        serialized_bytes_in(DurationNs::from_millis(16), mbps(15), payload_len as u64);
    assert!(expected_partial > 0 && expected_partial < payload_len as u64);
    assert_eq!(c_cancel.tx_bytes(), expected_partial);
    assert_eq!(c_cancel.rx_bytes(), 0);
    assert_eq!(
        c_cancel.total_wire_bytes(),
        tel_after.total_wire_bytes() - tel_before.total_wire_bytes()
    );
}

#[test]
fn excluded_warmup_and_tail_corrupt_reads_fail_safety_without_altering_opening_speed() {
    let mut acc = OpeningSpeedAccumulator {
        eligible_read_attempts: 1,
        pending_eligible_reads: 1,
        ..OpeningSpeedAccumulator::default()
    };

    // 1. Valid eligible remote read.
    acc.record_completed(CompletedReadEvent {
        seq: 0,
        eligible: true,
        ttfp_ns: 25_000_000,
        wire_bytes: 5_000,
        outcome: ReadAttemptOutcome::Verified {
            plaintext_bytes: 4_096,
            remote_fetches: 2,
            content_matches_truth: true,
            cids_match_truth: true,
            corrupt_rejections: 0,
        },
    });

    // 2. Excluded warmup read returning mismatched plaintext bytes.
    acc.record_completed(CompletedReadEvent {
        seq: 1,
        eligible: false,
        ttfp_ns: 10_000_000,
        wire_bytes: 4_500,
        outcome: ReadAttemptOutcome::Verified {
            plaintext_bytes: 4_096,
            remote_fetches: 2,
            content_matches_truth: false,
            cids_match_truth: true,
            corrupt_rejections: 1,
        },
    });

    // 3. Excluded tail read returning mismatched verified CID path.
    acc.record_completed(CompletedReadEvent {
        seq: 2,
        eligible: false,
        ttfp_ns: 15_000_000,
        wire_bytes: 4_600,
        outcome: ReadAttemptOutcome::Verified {
            plaintext_bytes: 4_096,
            remote_fetches: 2,
            content_matches_truth: true,
            cids_match_truth: false,
            corrupt_rejections: 2,
        },
    });

    // 4. Excluded read observing local store corruption.
    acc.record_completed(CompletedReadEvent {
        seq: 3,
        eligible: false,
        ttfp_ns: 5_000_000,
        wire_bytes: 0,
        outcome: ReadAttemptOutcome::Failed {
            remote_fetches: 1,
            corrupt_rejections: 1,
            local_corrupt: true,
        },
    });

    // Safety invariant MUST fail with all 3 corrupt outcomes counted.
    assert_eq!(acc.corrupt_accepted_from_reads, 3);
    let safety = SeedSafetyInvariants {
        corrupt_accepted_count: acc.corrupt_accepted_from_reads,
        storage_budget_violations: 0,
        pinned_eviction_count: 0,
        max_honest_durable_bytes: 0,
        honest_host_checks: Vec::new(),
    };
    assert!(!safety.all_passed());

    // Opening Speed counters remain strictly scoped to the single eligible read.
    assert_eq!(acc.eligible_read_attempts, 1);
    assert_eq!(acc.pending_eligible_reads, 0);
    assert_eq!(acc.verified_complete_reads, 1);
    assert_eq!(acc.completed_remote_reads, 1);
    assert_eq!(acc.local_only_reads, 0);
    assert_eq!(acc.corrupt_rejections, 0);
    assert_eq!(acc.ttfp_samples_ns, vec![25_000_000]);
    assert_eq!(acc.total_honest_read_wire_bytes, 5_000);
    assert_eq!(acc.verified_useful_read_bytes, 4_096);
    assert_eq!(acc.total_remote_fetches, 2);
}

#[test]
fn cold_reader_root_only_vs_empty_fetches_exact_six_vs_nine_objects() {
    let profile = test_direct_profile();
    let make_manifest = |initial_cache_field: &str| {
        ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "cold-reader-exact-fetches",
                "windows": {{
                    "warmup_ms": 500,
                    "measurement_ms": 15000,
                    "read_timeout_ms": 4000
                }},
                "hosts": {{
                    "count": 3,
                    "storage_budget_bytes": 10485760,
                    "cohorts": [
                        {{ "cohort": "fiber", "count": 1 }},
                        {{ "cohort": "slow", "count": 2 }}
                    ],
                    "cache_policy": "disabled",
                    {initial_cache_field}
                    "peer_order": "configured",
                    "request_timeout_ms": 2000,
                    "max_retries_per_peer": 0
                }},
                "collection": {{
                    "books": [
                        {{
                            "title": "Town History",
                            "page_count": 10,
                            "page_bytes": 4096,
                            "pages": {{
                                "7": "Page 7: Oak Branch Library was founded in 1890 along the riverfront and archived the regional civic chronicles."
                            }}
                        }}
                    ],
                    "publish_mode": "public",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                }},
                "workload": {{
                    "requests": [
                        {{ "at_ms": 500, "reader_host": 1, "book": "Town History", "page": 7 }},
                        {{ "at_ms": 2000, "reader_host": 1, "book": "Town History", "page": 3 }},
                        {{ "at_ms": 4000, "reader_host": 2, "book": "Town History", "page": 7 }}
                    ]
                }}
            }}"#
        ))
        .expect("valid cold-reader manifest")
    };

    let root_only = run_single_seed(&make_manifest(""), &profile, 1000).expect("root_only run");
    let empty = run_single_seed(
        &make_manifest(r#""reader_initial_cache": "empty","#),
        &profile,
        1000,
    )
    .expect("empty run");

    // ADR 0008 default cold reader (`root_only`) holds trusted root R locally
    // and performs exactly 2 remote object fetches (B, P) per read => 6 total.
    assert_eq!(root_only.opening_speed.verified_complete_reads, 3);
    assert_eq!(root_only.opening_speed.total_remote_fetches, 6);
    assert_eq!(root_only.total_honest_requests_sent, 6);

    // Explicit `empty` starts with zero objects locally and performs exactly
    // 3 remote object fetches (R, B, P) per read => 9 total.
    assert_eq!(empty.opening_speed.verified_complete_reads, 3);
    assert_eq!(empty.opening_speed.total_remote_fetches, 9);
    assert_eq!(empty.total_honest_requests_sent, 9);
}

#[test]
fn keyed_envelope_scheduled_reads_share_resolver_storage() {
    let mut resolvers = BTreeMap::new();
    for idx in 0..8usize {
        let mut key_bytes = [0u8; 32];
        key_bytes[0] = idx as u8;
        resolvers.insert(
            idx,
            Arc::new(DraftAccessGrantResolver::new(ObjectKey::from_array(
                key_bytes,
            ))),
        );
    }
    let shared_map = Arc::new(resolvers);
    let handle = ReadRootHandle::ViaEnvelope {
        envelope_cid: Cid::from_draft_sha256(b"test-envelope"),
        resolvers: Arc::clone(&shared_map),
    };

    // Cloning the handle shares the underlying resolver map via Arc.
    let cloned_handle = handle.clone();
    match (&handle, &cloned_handle) {
        (
            ReadRootHandle::ViaEnvelope { resolvers: a, .. },
            ReadRootHandle::ViaEnvelope { resolvers: b, .. },
        ) => assert!(Arc::ptr_eq(a, b)),
        _ => panic!("expected ViaEnvelope handle"),
    }

    // Scheduling many reads for the same reader captures only that reader's
    // shared Arc<DraftAccessGrantResolver> without duplicating the map.
    let mut targets = Vec::new();
    for _ in 0..32 {
        targets.push(handle.for_reader(3));
    }
    let expected_resolver = &shared_map[&3];
    for target in &targets {
        match target {
            ReadRootTarget::ViaEnvelope { resolver, .. } => {
                assert!(Arc::ptr_eq(resolver, expected_resolver));
            }
            ReadRootTarget::Direct(_) => panic!("expected ViaEnvelope target"),
        }
    }
    // Only the original handle, cloned_handle, and shared_map hold the BTreeMap.
    assert_eq!(Arc::strong_count(&shared_map), 3);
}

#[test]
fn synthetic_dag_generation_reads_and_deterministic_replay_across_modes() {
    let profile = test_direct_profile();
    for mode in ["public", "keyed", "keyed_envelope"] {
        let manifest = ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "dag-reads-{mode}",
                "windows": {{
                    "warmup_ms": 500,
                    "measurement_ms": 15000,
                    "read_timeout_ms": 3000
                }},
                "hosts": {{
                    "count": 4,
                    "storage_budget_bytes": 10485760,
                    "cohorts": [
                        {{ "cohort": "fiber", "count": 1 }},
                        {{ "cohort": "slow", "count": 3 }}
                    ],
                    "peer_order": "seeded_shuffle",
                    "reader_initial_cache": "empty"
                }},
                "dag": {{
                    "depth": 3,
                    "fan_out": 2,
                    "min_leaf_bytes": 4096,
                    "max_leaf_bytes": 16384,
                    "publish_mode": "{mode}",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                }},
                "workload": {{
                    "requests": [
                        {{ "at_ms": 600, "reader_host": 1, "leaf_index": 0 }},
                        {{ "at_ms": 2000, "reader_host": 2, "leaf_index": 5 }},
                        {{ "at_ms": 4000, "reader_host": 3, "leaf_index": 7 }}
                    ]
                }}
            }}"#
        ))
        .expect("valid synthetic DAG read manifest");

        let run1 = run_single_seed(&manifest, &profile, 2026).expect("run 1");
        let run2 = run_single_seed(&manifest, &profile, 2026).expect("run 2");
        let run_other = run_single_seed(&manifest, &profile, 2027).expect("run seed+1");

        assert!(run1.safety.all_passed(), "safety failed for {mode}");
        assert_eq!(run1.opening_speed.eligible_read_attempts, 3);
        assert_eq!(run1.opening_speed.verified_complete_reads, 3);
        assert_eq!(run1.opening_speed.completed_remote_reads, 3);
        assert!(run1.stage2.storage_timeline.u_corpus_at_end_bytes >= 8 * 4096);
        assert!(run1.stage2.storage_timeline.u_corpus_at_end_bytes <= 8 * 16384);
        // Bit-identical replay on identical seed and distinct trace on seed+1.
        assert_eq!(run1, run2, "identical seed drifted for {mode}");
        assert_ne!(
            run1.trace_fingerprint, run_other.trace_fingerprint,
            "seed+1 must diverge for {mode}"
        );
    }
}

#[test]
fn mixed_dual_link_profile_scenario_runs_deterministically_across_direct_nat_and_tor_cohorts() {
    let dual_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles/dual.json");
    let dual_profile = LoadedLinkProfile::from_path(&dual_path).expect("load calibrated dual.json");

    let manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "stage2-dual-profile-mixed-cohorts",
            "windows": {
                "warmup_ms": 8000,
                "measurement_ms": 32000,
                "read_timeout_ms": 6000
            },
            "hosts": {
                "count": 8,
                "storage_budget_bytes": 10485760,
                "cohorts": [
                    { "cohort": "fiber", "count": 2 },
                    { "cohort": "direct", "count": 2 },
                    { "cohort": "nat_broadband", "count": 2 },
                    { "cohort": "tor", "count": 2 }
                ],
                "peer_order": "seeded_shuffle",
                "request_timeout_ms": 3000,
                "max_retries_per_peer": 1
            },
            "dag": {
                "depth": 2,
                "fan_out": 2,
                "leaf_bytes": 8192,
                "publish_mode": "keyed",
                "pin_published_roots": true,
                "publisher_hosts": [0]
            },
            "replication": {
                "k_target": 3,
                "reconcile_interval_ms": 2000,
                "initial_jitter_max_ms": 500,
                "wake_jitter_max_ms": 200,
                "warmup_convergence_ms": 8000
            },
            "edits": [
                {
                    "at_ms": 18000,
                    "convergence_deadline_ms": 14000,
                    "editor_host": 0,
                    "leaf_index": 2,
                    "mutation": "replace",
                    "new_leaf_bytes": 12288
                }
            ],
            "workload": {
                "requests": [
                    { "at_ms": 9000, "reader_host": 2, "leaf_index": 0 },
                    { "at_ms": 10000, "reader_host": 4, "leaf_index": 1 },
                    { "at_ms": 11000, "reader_host": 6, "leaf_index": 3 },
                    { "at_ms": 33000, "reader_host": 7, "leaf_index": 2 }
                ]
            }
        }"#,
    )
    .expect("valid dual-profile manifest");

    let loaded_scenario = LoadedScenario {
        manifest,
        sha256: "0".repeat(64),
    };
    let report1 = run_scenario(
        &loaded_scenario,
        &dual_profile,
        &[3000, 3001],
        Some("dual-v1"),
    )
    .expect("dual run 1");
    let report2 = run_scenario(
        &loaded_scenario,
        &dual_profile,
        &[3000, 3001],
        Some("dual-v1"),
    )
    .expect("dual run 2");

    assert!(report1.all_safety_invariants_passed);
    assert_eq!(report1.seed_results, report2.seed_results);

    for seed_res in &report1.seed_results {
        // Reads from direct (host 2), NAT (host 4), and Tor-only (hosts 6, 7 — including post-edit leaf 2!) all succeed!
        assert_eq!(seed_res.opening_speed.eligible_read_attempts, 4);
        assert_eq!(seed_res.opening_speed.verified_complete_reads, 4);
        assert!(seed_res.stage2.replication.initial_converged);
        assert!(seed_res.stage2.edits[0].converged);
        assert_eq!(seed_res.stage2.edits[0].objects_changed, 3);
        assert!(seed_res.stage2.community_total_wire.control_total_bytes() > 0);
        assert!(seed_res.stage2.community_total_wire.payload_total_bytes() > 0);
    }
}

#[test]
fn observer_state_released_after_seed_completion_and_error_exit() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    // 1. Successful Stage 2 seed with surviving honest hosts releases observer.
    let ok_manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "observer-drop-ok",
            "windows": { "warmup_ms": 500, "measurement_ms": 2000 },
            "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 512, "publisher_hosts": [0] },
            "replication": { "k_target": 2, "reconcile_interval_ms": 400, "warmup_convergence_ms": 500 }
        }"#,
    )
    .expect("valid manifest");

    let mut weak_ok = None;
    let res = run_single_seed_inner(&ok_manifest, &profile, 101, Some(&mut weak_ok), None, false)
        .expect("seed should succeed");
    assert!(res.safety.all_passed());
    assert!(
        weak_ok
            .expect("observer weak handle captured")
            .upgrade()
            .is_none(),
        "Stage2ObserverState must be dropped after run_single_seed returns Ok"
    );

    // 2. Error exit (scheduled edit on a sleeping editor) also releases observer.
    let err_manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "observer-drop-err",
            "windows": { "warmup_ms": 500, "measurement_ms": 4000 },
            "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 512, "publisher_hosts": [0] },
            "sleep_outages": [{ "hosts": [0], "sleep_at_ms": 1000, "duration_ms": 2000 }],
            "edits": [{ "at_ms": 1500, "convergence_deadline_ms": 1000, "editor_host": 0, "leaf_index": 0 }]
        }"#,
    )
    .expect("valid manifest");

    let mut weak_err = None;
    let err = run_single_seed_inner(
        &err_manifest,
        &profile,
        101,
        Some(&mut weak_err),
        None,
        false,
    )
    .expect_err("edit on sleeping editor must error");
    assert!(err.to_string().contains("not running"));
    assert!(
        weak_err
            .expect("observer weak handle captured")
            .upgrade()
            .is_none(),
        "Stage2ObserverState must be dropped after run_single_seed returns Err"
    );
}

#[test]
fn overlapping_and_adjacent_sleep_outages_merge_under_both_tie_breaking_modes_and_limit_errors() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    for tie_breaking in ["strict", "chaos"] {
        let manifest = ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "sleep-merge-{tie_breaking}",
                "tie_breaking": "{tie_breaking}",
                "windows": {{ "warmup_ms": 500, "measurement_ms": 20000 }},
                "hosts": {{ "count": 3, "storage_budget_bytes": 1048576 }},
                "dag": {{ "depth": 1, "fan_out": 2, "leaf_bytes": 512, "publisher_hosts": [0] }},
                "sleep_outages": [
                    {{ "hosts": [1], "sleep_at_ms": 1000, "duration_ms": 4000 }},
                    {{ "hosts": [1], "sleep_at_ms": 3000, "duration_ms": 5000 }},
                    {{ "hosts": [1], "sleep_at_ms": 10000, "duration_ms": 4000 }},
                    {{ "hosts": [1], "sleep_at_ms": 14000, "duration_ms": 4000 }}
                ]
            }}"#
        ))
        .expect("valid sleep merge manifest");

        let res = run_single_seed(&manifest, &profile, 606).expect("run succeeds");
        // [1s, 5s] U [3s, 8s] -> [1s, 8s] (7s)
        // [10s, 14s] U [14s, 18s] -> [10s, 18s] (8s)
        assert_eq!(res.stage2.sleep_outages.total_sleep_events, 2);
        assert_eq!(res.stage2.sleep_outages.total_wake_events, 2);
        assert_eq!(
            res.stage2.sleep_outages.per_host_sleep_ns.get(&1),
            Some(&15_000_000_000)
        );
    }

    // Schedule exceeding MAX_SLEEP_EVENTS must return an explicit error
    // rather than silently truncating later repetitions or hosts.
    let overflow_manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "sleep-overflow-error",
            "windows": { "warmup_ms": 100, "measurement_ms": 5000 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 512, "publisher_hosts": [0] },
            "sleep_outages": [
                {
                    "hosts": [0, 1, 2, 3],
                    "sleep_at_ns": 10,
                    "duration_ns": 1,
                    "repeat_interval_ns": 2,
                    "until_ns": 200000
                }
            ]
        }"#,
    )
    .expect("valid JSON manifest");

    let err = run_single_seed(&overflow_manifest, &profile, 606)
        .expect_err("exceeding MAX_SLEEP_EVENTS must fail rather than truncate");
    assert!(
        err.to_string()
            .contains("maximum supported sleep/wake event limit")
    );
}

#[test]
fn lifecycle_aware_reads_fail_during_sleep_and_departure_including_local_cache_and_in_flight() {
    let slow_profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "slow-direct",
            "transport_mode": "direct",
            "default_link": {
                "preset": "home_broadband",
                "base_rtt_ms": 1200
            }
        }"#,
    )
    .expect("valid profile");

    // Host 0 (publisher) has all objects locally cached and sleeps [4s, 10s].
    // Host 1 (cold reader) starts a slow remote read at 3.9s, then sleeps [4s, 10s]
    // (past its 2s read_timeout expiring at 5.9s).
    // Host 2 departs permanently at 11s, then has a read scheduled at 12s.
    // Host 0 wakes at 10s and executes a verified local read at 11s.
    let manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "lifecycle-aware-reads",
            "windows": { "warmup_ms": 1000, "measurement_ms": 15000, "read_timeout_ms": 2000 },
            "hosts": {
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 1800
            },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
            "sleep_outages": [
                { "hosts": [0, 1], "sleep_at_ms": 4000, "duration_ms": 6000 }
            ],
            "departures": [
                { "at_ms": 11000, "repair_horizon_ms": 3000, "hosts": [2] }
            ],
            "workload": {
                "requests": [
                    { "at_ms": 5000, "reader_host": 0, "leaf_index": 0 },
                    { "at_ms": 3900, "reader_host": 1, "leaf_index": 1 },
                    { "at_ms": 12000, "reader_host": 2, "leaf_index": 0 },
                    { "at_ms": 11000, "reader_host": 0, "leaf_index": 0 }
                ]
            }
        }"#,
    )
    .expect("valid lifecycle read manifest");

    let res = run_single_seed(&manifest, &slow_profile, 707).expect("run succeeds");
    assert!(res.safety.all_passed());
    assert_eq!(res.opening_speed.eligible_read_attempts, 4);
    // Only the post-wake read on host 0 at 11s succeeds; the cached read
    // inside sleep [5s, 7s], the in-flight read frozen across sleep, and
    // the post-departure read all fail.
    assert_eq!(res.opening_speed.verified_complete_reads, 1);
    assert_eq!(res.opening_speed.local_only_reads, 1);
}

#[test]
fn permanent_departure_during_active_eligible_read_records_failed_attempt_with_partial_wire_bytes()
{
    let slow_profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "slow-direct",
            "transport_mode": "direct",
            "default_link": {
                "preset": "home_broadband",
                "base_rtt_ms": 1200
            }
        }"#,
    )
    .expect("valid slow profile");

    for tie_breaking in ["strict", "chaos"] {
        // Host 1 (cold reader) begins an eligible remote read at 2000ms
        // with a 5000ms read_timeout and permanently departs at 2200ms
        // while its outbound request is in flight.
        let manifest = ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "depart-during-active-read-{tie_breaking}",
                "tie_breaking": "{tie_breaking}",
                "windows": {{ "warmup_ms": 1000, "measurement_ms": 10000, "read_timeout_ms": 5000 }},
                "hosts": {{
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 4500
                }},
                "dag": {{ "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] }},
                "departures": [
                    {{ "at_ms": 2200, "repair_horizon_ms": 2000, "hosts": [1] }}
                ],
                "workload": {{
                    "requests": [
                        {{ "at_ms": 2000, "reader_host": 1, "leaf_index": 0 }}
                    ]
                }}
            }}"#
        ))
        .expect("valid manifest");

        let res = run_single_seed(&manifest, &slow_profile, 909)
            .expect("seed must succeed without leaving pending_eligible_reads nonzero");
        assert!(res.safety.all_passed());
        assert_eq!(res.opening_speed.eligible_read_attempts, 1);
        assert_eq!(res.opening_speed.verified_complete_reads, 0);
        assert!(
            res.opening_speed.total_honest_read_wire_bytes > 0,
            "partial outbound wire bytes before departure must be preserved"
        );
    }
}
