//! Permanent departure waves, effective k_target placement bounds, and
//! inclusive repair deadline tests.

use collective_object::ObjectRef;

use crate::stage2::{ActiveEdition, LogicalLeafEntry};

use crate::runner::*;
#[test]
fn stage2_permanent_departures_including_publisher_and_sleep_wake_cycles_determinism() {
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

    let manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "stage2-departures-and-sleep",
            "windows": {
                "warmup_ms": 5000,
                "measurement_ms": 35000,
                "read_timeout_ms": 4000
            },
            "hosts": {
                "count": 10,
                "storage_budget_bytes": 10485760,
                "cohorts": [
                    { "cohort": "fiber", "count": 2 },
                    { "cohort": "broadband", "count": 8 }
                ],
                "peer_order": "seeded_shuffle",
                "request_timeout_ms": 2000,
                "max_retries_per_peer": 1
            },
            "dag": {
                "depth": 2,
                "fan_out": 3,
                "leaf_bytes": 4096,
                "publish_mode": "keyed",
                "pin_published_roots": true,
                "publisher_hosts": [0]
            },
            "replication": {
                "k_target": 3,
                "reconcile_interval_ms": 1500,
                "initial_jitter_max_ms": 400,
                "wake_jitter_max_ms": 150,
                "warmup_convergence_ms": 5000
            },
            "sleep_outages": [
                {
                    "hosts": [7, 8, 9],
                    "sleep_at_ms": 7000,
                    "duration_ms": 3000,
                    "repeat_interval_ms": 8000,
                    "stagger_max_ms": 200
                }
            ],
            "departures": [
                {
                    "at_ms": 12000,
                    "repair_horizon_ms": 20000,
                    "fraction_bps": 3000,
                    "include_original_publisher": true
                }
            ]
        }"#,
    )
    .expect("valid Stage 2 departure+sleep manifest");

    let r1 = run_single_seed(&manifest, &profile, 7001).expect("run 1");
    let r2 = run_single_seed(&manifest, &profile, 7001).expect("run 2");
    let r_other = run_single_seed(&manifest, &profile, 7002).expect("run seed+1");

    // Exact replay across repeated identical seeds, distinct trace on seed+1.
    assert_eq!(r1, r2);
    assert_ne!(r1.trace_fingerprint, r_other.trace_fingerprint);
    assert!(r1.safety.all_passed());

    // Initial warmup converged before departure.
    assert!(r1.stage2.replication.initial_converged);

    // Sleep/wake cycles fired cleanly and tracked exact sleep durations.
    assert!(r1.stage2.sleep_outages.total_sleep_events >= 3);
    assert!(r1.stage2.sleep_outages.total_wake_events >= 3);
    assert!(!r1.stage2.sleep_outages.per_host_sleep_ns.is_empty());

    // 30% departure (3 of 10 hosts) including original publisher host-0.
    assert_eq!(r1.stage2.departures.len(), 1);
    let dep = &r1.stage2.departures[0];
    assert!(dep.departed_original_publisher);
    assert_eq!(dep.departed_hosts.len(), 3);
    assert!(dep.departed_hosts.contains(&0));
    assert_eq!(dep.pre_depart_bytes, 9 * 4096);
    assert_eq!(dep.verifiable_surviving_bytes, 9 * 4096);
    assert_eq!(dep.data_loss_fraction(), Some(0.0));
    assert!(!dep.replica_timeline.is_empty());
    assert!(dep.recovery_completed);
    assert!(dep.t_safe_k2_ns.is_some());
    assert!(dep.t_restored_ns.is_some());
    assert!(dep.t_safe_k2_ns.unwrap() <= dep.t_restored_ns.unwrap());
    assert!(dep.t_restored_ns.unwrap() <= dep.deadline_ns);

    // Continuous durable storage timeline captured initial, warmup, departure, repair, and t_end samples.
    assert!(r1.stage2.storage_timeline.samples.len() >= 4);
    assert!(r1.stage2.storage_timeline.window_durable_byte_ns > 0);
    assert!(
        r1.stage2
            .storage_timeline
            .storage_gb_per_useful_gb()
            .unwrap()
            >= 2.0
    );
}

#[test]
fn departure_effective_k_target_caps_at_surviving_hosts_and_budgets() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    // 1. Fewer surviving hosts than configured k_target: 3 fully replicated
    // hosts, k_target = 3, 1 departs -> 2 surviving complete copies satisfy
    // effective k_target = 2 immediately.
    let fewer_survivors = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "departure-fewer-survivors",
            "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
            "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
            "dag": {
                "depth": 1,
                "fan_out": 2,
                "leaf_bytes": 2048,
                "publisher_hosts": [0],
                "initial_replica_hosts": [1, 2]
            },
            "replication": { "enabled": false, "k_target": 3 },
            "departures": [{
                "at_ms": 1000,
                "repair_horizon_ms": 2000,
                "hosts": [2]
            }]
        }"#,
    )
    .expect("valid manifest");

    let res_few = run_single_seed(&fewer_survivors, &profile, 404).expect("run succeeds");
    assert_eq!(res_few.stage2.departures.len(), 1);
    let dep_few = &res_few.stage2.departures[0];
    assert_eq!(dep_few.configured_k_target, 3);
    assert_eq!(dep_few.k_target, 2);
    assert!(dep_few.recovery_completed);
    assert_eq!(dep_few.recovery_time_ns, Some(0));
    assert_eq!(dep_few.time_below_k2_ns, Some(0));

    // 2. Enough surviving hosts (4), but two have tiny storage budgets that
    // cannot hold the dataset -> effective k_target caps at 2.
    let budget_capped = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "departure-budget-capped",
            "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
            "hosts": { "count": 5, "storage_budget_bytes": 1048576 },
            "dag": {
                "depth": 1,
                "fan_out": 2,
                "leaf_bytes": 4096,
                "publisher_hosts": [0],
                "initial_replica_hosts": [1, 2]
            },
            "replication": {
                "enabled": false,
                "k_target": 3,
                "host_budgets": { "3": 1024, "4": 1024 }
            },
            "departures": [{
                "at_ms": 1000,
                "repair_horizon_ms": 2000,
                "hosts": [2]
            }]
        }"#,
    )
    .expect("valid manifest");

    let res_cap = run_single_seed(&budget_capped, &profile, 404).expect("run succeeds");
    let dep_cap = &res_cap.stage2.departures[0];
    assert_eq!(dep_cap.configured_k_target, 3);
    assert_eq!(dep_cap.k_target, 2);
    assert!(dep_cap.recovery_completed);
    assert_eq!(dep_cap.recovery_time_ns, Some(0));
}

#[test]
fn overlapping_departure_waves_preserve_earlier_recovery_across_unrelated_flush_but_clear_on_deletion()
 {
    use collective_object::{
        CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
    };
    use collective_storage::MetadataNamespace;

    let mut sim = Simulator::new(SimConfig::new(505));
    let mut stores = BTreeMap::new();
    let mut transports = BTreeMap::new();
    for idx in 0..4u64 {
        let ctx = sim
            .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
            .expect("add host");
        stores.insert(ctx.host_id(), ctx.store().clone());
        transports.insert(ctx.host_id(), ctx.transport().clone());
    }

    let encoded = encode_object(
        &[],
        b"leaf-bytes",
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode test object");
    let cid = encoded.cid().clone();
    let raw: Arc<[u8]> = Arc::from(encoded.raw_bytes());

    // Seed all 4 hosts with durable copy of `cid`.
    for idx in 0..4u64 {
        let store = stores[&HostId::new(idx)].clone();
        let c = cid.clone();
        let r = Arc::clone(&raw);
        sim.block_on(async move {
            store.put_object(&c, r).await.unwrap();
            store.flush().await.unwrap();
        })
        .unwrap();
    }

    let observer = Stage2Observer::new(stores.clone(), transports, false, 3, 1_000);
    observer.register_initial_edition(
        ActiveEdition {
            edition_index: 0,
            root_ref: ObjectRef::public(cid.clone()),
            envelope_cid: None,
            leaf_entries: vec![LogicalLeafEntry {
                cid: cid.clone(),
                leaf_position: 0,
                revision: 0,
                logical_bytes: 10,
                path_cids: vec![cid.clone()],
            }],
            leaf_paths: vec![],
            leaf_payloads: vec![b"leaf-bytes".to_vec()],
            member_cids: BTreeSet::from([cid.clone()]),
            retired: false,
            in_u_corpus: true,
        },
        0,
    );

    // Wave 0: host 3 departs at t = 1_000; 3 survivors still hold `cid`, so
    // Wave 0 immediately reaches k_target = 3 at t = 1_000.
    sim.depart_host(HostId::new(3)).unwrap();
    observer
        .begin_departure_wave(0, 1_000, 10_000, 3, &[HostId::new(3)], false)
        .expect("wave 0 target calculation succeeds");

    // Wave 1: host 2 departs at t = 2_000 while Wave 0 is still open,
    // lowering durable replica count from 3 to 2 (< k_target = 3).
    sim.depart_host(HostId::new(2)).unwrap();
    observer
        .begin_departure_wave(1, 2_000, 10_000, 3, &[HostId::new(2)], false)
        .expect("wave 1 target calculation succeeds");

    // Unrelated metadata flush on surviving host 0 at t = 3_000: no replica
    // was deleted, so Wave 0 must NOT lose its earlier t_restored_ns = 1_000!
    let s0 = stores[&HostId::new(0)].clone();
    sim.block_on(async move {
        let ns = MetadataNamespace::new("test.unrelated");
        s0.put_metadata(&ns, b"k", Arc::from(b"v".as_slice()))
            .await
            .unwrap();
        s0.flush().await.unwrap();
    })
    .unwrap();
    observer.on_host_flushed(HostId::new(0), 3_000);
    observer.finalize_departure_wave(0, 4_000).unwrap();

    // Now perform a genuine non-departure deletion on host 1 at t = 5_000
    // (dropping replica count from 2 -> 1 < 2): Wave 1's k2 and k_target
    // recovery MUST be cleared!
    let s1 = stores[&HostId::new(1)].clone();
    let cid_del = cid.clone();
    sim.block_on(async move {
        s1.delete_object(&cid_del).await.unwrap();
        s1.flush().await.unwrap();
    })
    .unwrap();
    observer.on_host_flushed(HostId::new(1), 5_000);
    observer.finalize_departure_wave(1, 6_000).unwrap();

    let telemetry = observer
        .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
        .unwrap();
    let w0 = &telemetry.departures[0];
    assert!(
        w0.recovery_completed,
        "unrelated flush after second departure wave must not clear Wave 0 recovery"
    );
    assert_eq!(w0.t_restored_ns, Some(1_000));
    assert_eq!(w0.t_safe_k2_ns, Some(1_000));

    let w1 = &telemetry.departures[1];
    assert!(
        !w1.recovery_completed,
        "non-departure object deletion must clear Wave 1 recovery"
    );
    assert_eq!(w1.t_restored_ns, None);
    assert_eq!(w1.t_safe_k2_ns, None);
}

#[test]
fn departure_effective_k_target_accounts_for_fragmented_indivisible_object_placement() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    // Public depth-1 DAG with three distinct 4096-byte leaves, two
    // surviving full holders (hosts 0, 1) and two additional survivors
    // (hosts 3, 4) with 7000-byte budgets each. Aggregate capacity and
    // per-object fit would both allow k=3, yet each 7000-byte host can hold
    // at most one 4096-byte leaf (max 8 leaf replicas < 9 required).
    // Effective k_target must therefore cap at 2 with immediate recovery.
    let fragmented = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "departure-fragmented-budgets",
            "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
            "hosts": { "count": 5, "storage_budget_bytes": 1048576 },
            "dag": {
                "depth": 1,
                "fan_out": 3,
                "leaf_bytes": 4096,
                "publish_mode": "public",
                "publisher_hosts": [0],
                "initial_replica_hosts": [1, 2]
            },
            "replication": {
                "enabled": false,
                "k_target": 3,
                "host_budgets": { "3": 7000, "4": 7000 }
            },
            "departures": [{
                "at_ms": 1000,
                "repair_horizon_ms": 2000,
                "hosts": [2]
            }]
        }"#,
    )
    .expect("valid fragmented-budget manifest");

    let res = run_single_seed(&fragmented, &profile, 404).expect("run succeeds");
    assert!(res.safety.all_passed());
    assert_eq!(res.stage2.departures.len(), 1);
    let dep = &res.stage2.departures[0];
    assert_eq!(dep.configured_k_target, 3);
    assert_eq!(dep.k_target, 2);
    assert!(dep.recovery_completed);
    assert_eq!(dep.recovery_time_ns, Some(0));
    assert_eq!(dep.time_below_k2_ns, Some(0));
}

#[test]
fn departure_effective_k_target_preserves_mandatory_pinned_editions_and_reachability() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    // 1. Depth-0 DAG with pinned original leaf on hosts 0, 1, and 2 where
    // hosts 1 and 2 only fit a single 4096-byte leaf (~4130 B + pin meta).
    // Host 0 edits the leaf and retains both editions; host 3 departs.
    // Because hosts 1 and 2 must keep their pinned original leaf, only
    // host 0 can hold the new leaf -> effective k_target must be 1, not 2.
    let depth0_pinned = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "departure-pinned-depth0-retained-editions",
            "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": {
                "depth": 0,
                "fan_out": 1,
                "leaf_bytes": 4096,
                "publish_mode": "public",
                "pin_published_roots": true,
                "publisher_hosts": [0],
                "initial_replica_hosts": [1, 2]
            },
            "replication": {
                "enabled": false,
                "k_target": 2,
                "host_budgets": { "1": 7000, "2": 7000 }
            },
            "edits": [{
                "at_ms": 1000,
                "convergence_deadline_ms": 500,
                "editor_host": 0,
                "leaf_index": 0,
                "pin_new_root": true,
                "announce": false
            }],
            "departures": [{
                "at_ms": 2000,
                "repair_horizon_ms": 1000,
                "hosts": [3]
            }]
        }"#,
    )
    .expect("valid depth-0 pinned manifest");

    let res0 = run_single_seed(&depth0_pinned, &profile, 505).expect("depth-0 run succeeds");
    assert!(res0.safety.all_passed());
    assert_eq!(res0.stage2.departures.len(), 1);
    let dep0 = &res0.stage2.departures[0];
    assert_eq!(dep0.configured_k_target, 2);
    assert_eq!(dep0.k_target, 1);
    assert!(dep0.recovery_completed);
    assert_eq!(dep0.recovery_time_ns, Some(0));

    // 2. Depth-1 DAG (`R0 -> {L0, L1}`, ~8.5 KiB total) pinned on hosts
    // 0, 1, 2. Host 0 edits L0 -> L0' producing `R1 -> {L0', L1}` sharing
    // L1 (~12.9 KiB deduplicated on host 0). Hosts 1 and 2 have 10 KiB
    // budgets (enough for pinned-reachable `{R0, L0, L1}` only, NOT for
    // `L0'`). Reachable descendants under pinned `R0` cannot be evicted,
    // so effective k_target is 1.
    let depth1_blocked = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "departure-pinned-depth1-reachability-blocked",
            "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": {
                "depth": 1,
                "fan_out": 2,
                "leaf_bytes": 4096,
                "publish_mode": "public",
                "pin_published_roots": true,
                "publisher_hosts": [0],
                "initial_replica_hosts": [1, 2]
            },
            "replication": {
                "enabled": false,
                "k_target": 2,
                "host_budgets": { "0": 14500, "1": 10000, "2": 10000 }
            },
            "edits": [{
                "at_ms": 1000,
                "convergence_deadline_ms": 500,
                "editor_host": 0,
                "leaf_index": 0,
                "pin_new_root": true,
                "announce": false
            }],
            "departures": [{
                "at_ms": 2000,
                "repair_horizon_ms": 1000,
                "hosts": [3]
            }]
        }"#,
    )
    .expect("valid depth-1 blocked manifest");

    let res1 = run_single_seed(&depth1_blocked, &profile, 505).expect("depth-1 blocked run");
    assert!(res1.safety.all_passed());
    let dep1 = &res1.stage2.departures[0];
    assert_eq!(dep1.configured_k_target, 2);
    assert_eq!(dep1.k_target, 1);

    // 3. When host 1's budget is raised to 14,500 B, host 1 can keep its
    // pinned-reachable `{R0, L0, L1}` AND store `{R1, L0'}` (sharing L1),
    // while host 0 deduplicates shared L1 across pinned R0 and R1 -> k=2.
    let depth1_feasible = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "departure-pinned-depth1-shared-dedup-feasible",
            "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
            "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
            "dag": {
                "depth": 1,
                "fan_out": 2,
                "leaf_bytes": 4096,
                "publish_mode": "public",
                "pin_published_roots": true,
                "publisher_hosts": [0],
                "initial_replica_hosts": [1, 2]
            },
            "replication": {
                "enabled": false,
                "k_target": 2,
                "host_budgets": { "0": 14500, "1": 14500, "2": 10000 }
            },
            "edits": [{
                "at_ms": 1000,
                "convergence_deadline_ms": 500,
                "editor_host": 0,
                "leaf_index": 0,
                "pin_new_root": true,
                "announce": false
            }],
            "departures": [{
                "at_ms": 2000,
                "repair_horizon_ms": 1000,
                "hosts": [3]
            }]
        }"#,
    )
    .expect("valid depth-1 feasible manifest");

    let res2 = run_single_seed(&depth1_feasible, &profile, 505).expect("depth-1 feasible run");
    assert!(res2.safety.all_passed());
    let dep2 = &res2.stage2.departures[0];
    assert_eq!(dep2.configured_k_target, 2);
    assert_eq!(dep2.k_target, 2);
}

#[test]
fn departure_wave_fails_explicitly_when_placement_search_exhausts_budget() {
    use collective_object::{
        CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
    };

    // Construct 10 real content-addressed objects whose exact raw envelope
    // lengths are multiples of 100: [700, 500, 500, 400, 400, 400, 300,
    // 300, 200, 200], packing tightly into three 1300-byte bins as
    // [700,400,200], [500,500,300], [400,400,300,200] where all greedy
    // heuristics fail and DFS must search for the feasible witness.
    let target_raw_sizes = [700usize, 500, 500, 400, 400, 400, 300, 300, 200, 200];
    let mut objects: Vec<(Cid, Arc<[u8]>)> = Vec::with_capacity(target_raw_sizes.len());
    let probe = encode_object(
        &[],
        &[0u8; 64],
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("probe encode");
    let overhead = probe.raw_bytes().len() - 64;
    for (i, &target_len) in target_raw_sizes.iter().enumerate() {
        let mut payload_len = target_len - overhead;
        let encoded = loop {
            let mut payload = vec![(i as u8).wrapping_add(1); payload_len];
            payload[0] = i as u8;
            let enc = encode_object(
                &[],
                &payload,
                CompressionCodec::NONE,
                WriteEncryption::None,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("object encode");
            let actual = enc.raw_bytes().len();
            if actual == target_len {
                break enc;
            }
            payload_len = payload_len + target_len - actual;
        };
        objects.push((encoded.cid().clone(), Arc::from(encoded.raw_bytes())));
    }

    // Host 0: full surviving holder (budget 1_000_000) holding all 10 objects.
    // Hosts 1, 2, 3: surviving hosts with exact 1300-byte budgets (residual k=1).
    // Host 4: departing host.
    let mut sim = Simulator::new(SimConfig::new(42));
    let budgets = [1_000_000u64, 1300, 1300, 1300, 1_000_000];
    let mut stores = BTreeMap::new();
    let mut transports = BTreeMap::new();
    for (idx, &budget) in budgets.iter().enumerate() {
        let ctx = sim
            .add_host_with_id(HostId::new(idx as u64), SimHostConfig::new(budget))
            .expect("add host");
        let store = ctx.store().clone();
        if idx == 0 {
            let objs = objects.clone();
            let s = store.clone();
            sim.block_on(async move {
                for (cid, raw) in objs {
                    s.put_object(&cid, raw).await.unwrap();
                }
                s.flush().await.unwrap();
            })
            .unwrap();
        }
        stores.insert(ctx.host_id(), store);
        transports.insert(ctx.host_id(), ctx.transport().clone());
    }

    let edition = ActiveEdition {
        edition_index: 0,
        root_ref: ObjectRef::public(objects[0].0.clone()),
        envelope_cid: None,
        leaf_entries: objects
            .iter()
            .enumerate()
            .map(|(pos, (cid, raw))| LogicalLeafEntry {
                cid: cid.clone(),
                leaf_position: pos,
                revision: 0,
                logical_bytes: raw.len() as u64,
                path_cids: Vec::new(),
            })
            .collect(),
        leaf_paths: vec![],
        leaf_payloads: vec![],
        member_cids: objects.iter().map(|(cid, _)| cid.clone()).collect(),
        retired: false,
        in_u_corpus: true,
    };

    // 1. With a 1-node search budget that exhausts before finding the
    // feasible residual k=1 placement (for configured k_target=2),
    // begin_departure_wave MUST fail explicitly rather than downgrading
    // k_target to 1 and reporting immediate recovery.
    let exhausted_obs = Stage2Observer::new(stores.clone(), transports.clone(), false, 2, 1000);
    exhausted_obs.set_placement_search_node_budget(1);
    exhausted_obs.register_initial_edition(edition.clone(), 0);
    sim.depart_host(HostId::new(4)).unwrap();

    let err = exhausted_obs
        .begin_departure_wave(0, 1_000, 10_000, 2, &[HostId::new(4)], false)
        .expect_err("search exhaustion must error rather than downgrade k_target");
    match err {
        crate::stage2::DepartureWaveError::PlacementSearch(ps) => {
            assert_eq!(ps.configured_k_target, 2);
            assert_eq!(ps.unresolved_k, 2);
            assert_eq!(ps.node_budget, 1);
        }
        other => panic!("expected PlacementSearch error, got {other:?}"),
    }
    let finished_err = exhausted_obs
        .finish(0, 2_000, BTreeMap::new(), BTreeMap::new())
        .unwrap();
    assert!(
        finished_err.departures.is_empty(),
        "exhausted departure wave must not record a downgraded recovery tracker"
    );

    // 2. With the default search budget on the exact same surviving stores,
    // the solver proves k=2 is physically achievable (and not yet restored).
    let exact_obs = Stage2Observer::new(stores, transports, false, 2, 1000);
    exact_obs.register_initial_edition(edition, 0);
    exact_obs
        .begin_departure_wave(0, 1_000, 10_000, 2, &[HostId::new(4)], false)
        .expect("exact search determines k_target=2");
    exact_obs.finalize_departure_wave(0, 2_000).unwrap();
    let finished_ok = exact_obs
        .finish(0, 2_000, BTreeMap::new(), BTreeMap::new())
        .unwrap();
    assert_eq!(finished_ok.departures.len(), 1);
    assert_eq!(finished_ok.departures[0].k_target, 2);
    assert!(!finished_ok.departures[0].recovery_completed);
}

#[test]
fn departure_repair_deadline_is_inclusive_of_same_nanosecond_flush_and_wire_activity() {
    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid ideal direct profile");

    // Three honest hosts: hosts 0 and 1 start with the 2-object DAG (root +
    // single leaf); host 2 starts empty. Host 0 departs at t_depart = 2s,
    // dropping both objects to 1 durable copy (below k_target = 2). Host 2
    // performs a remote read at t = 3s that fetches both objects over the
    // deterministic 1 ms RTT ideal link and flushes them durably at an
    // exact nanosecond timestamp `t_flush_ns`.
    let t_depart_ns: u64 = 2_000_000_000;
    let build_manifest = |warmup_ns: u64, repair_horizon_ns: u64| {
        ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "deadline-inclusive-boundary",
                "windows": {{
                    "warmup_ns": {warmup_ns},
                    "measurement_ns": 10000000000
                }},
                "hosts": {{
                    "count": 3,
                    "storage_budget_bytes": 10485760,
                    "reader_initial_cache": "empty",
                    "cache_policy": "opportunistic_durable"
                }},
                "dag": {{
                    "depth": 1,
                    "fan_out": 1,
                    "leaf_count": 1,
                    "leaf_bytes": 1024,
                    "publish_mode": "public",
                    "pin_published_roots": true,
                    "publisher_hosts": [0, 1]
                }},
                "departures": [
                    {{
                        "at_ns": {t_depart_ns},
                        "repair_horizon_ns": {repair_horizon_ns},
                        "hosts": [0],
                        "k_target": 2
                    }}
                ],
                "workload": {{
                    "requests": [
                        {{ "at_ms": 3000, "reader_host": 2, "leaf_index": 0 }}
                    ]
                }}
            }}"#
        ))
        .expect("valid deadline-boundary manifest")
    };

    // Wide horizon establishes the exact nanosecond `t_flush_ns` at which
    // host 2 completes the remote fetch and flushes its second durable
    // replica to disk.
    let wide = run_single_seed(
        &build_manifest(1_000_000_000, 5_000_000_000),
        &profile,
        6300,
    )
    .expect("wide horizon run");
    let wide_dep = &wide.stage2.departures[0];
    let t_flush_ns = wide_dep
        .t_restored_ns
        .expect("wide horizon must recover when host 2 caches both objects");
    assert!(
        t_flush_ns > 3_000_000_000 && t_flush_ns < 4_000_000_000,
        "expected remote fetch + durable flush strictly after 3s read start, got {t_flush_ns}"
    );
    let exact_horizon_ns = t_flush_ns - t_depart_ns;

    // Case 1: Durable replica flush & response delivery occur at EXACT
    // deadline_ns (`t_depart + repair_horizon == t_flush_ns`). All events
    // at deadline_ns must drain before finalization so recovery succeeds
    // at W_repair and same-deadline wire bytes belong to the repair window.
    let exact = run_single_seed(
        &build_manifest(1_000_000_000, exact_horizon_ns),
        &profile,
        6300,
    )
    .expect("exact deadline run");
    let exact_dur = exact.durability.as_ref().expect("durability active");
    let exact_dep = &exact.stage2.departures[0];
    let exact_hc = exact.hosting_cost.as_ref().expect("hosting_cost active");

    assert_eq!(exact_dep.deadline_ns, t_flush_ns);
    assert!(
        exact_dur.recovery_completed,
        "durable flush completing at exact deadline_ns must satisfy recovery"
    );
    assert_eq!(exact_dur.recovery_time_ns, Some(exact_horizon_ns));
    assert_eq!(exact_dur.time_below_k2_ns, Some(exact_horizon_ns));
    assert_eq!(exact_dep.t_restored_ns, Some(t_flush_ns));
    assert_eq!(exact_dep.t_safe_k2_ns, Some(t_flush_ns));
    assert_eq!(exact_dur.unrestored_objects_at_deadline, 0);
    assert_eq!(exact_dur.lost_bytes, 0);
    assert!(exact_hc.window_total_wire_bytes > 0);
    assert_eq!(
        exact_hc.repair_window_total_wire_bytes, exact_hc.window_total_wire_bytes,
        "same-deadline response wire bytes must be attributed to repair_window_traffic"
    );
    assert_eq!(
        exact_hc.steady_state_total_wire_bytes, 0,
        "no same-deadline wire bytes may leak into steady_state_traffic"
    );
    assert_eq!(
        exact_hc.repair_window_ingress_bytes,
        exact_hc.window_ingress_bytes
    );
    assert_eq!(exact_hc.steady_state_ingress_bytes, 0);

    // Case 2: Repair horizon ends 1 ns BEFORE the final response & durable
    // flush (`deadline_ns == t_flush_ns - 1`). Events at `deadline_ns + 1`
    // must NOT be included: recovery remains incomplete (`None`) and the
    // late response wire bytes are attributed to steady state.
    let just_before = run_single_seed(
        &build_manifest(1_000_000_000, exact_horizon_ns - 1),
        &profile,
        6300,
    )
    .expect("deadline minus 1ns run");
    let before_dur = just_before.durability.as_ref().expect("durability active");
    let before_dep = &just_before.stage2.departures[0];
    let before_hc = just_before
        .hosting_cost
        .as_ref()
        .expect("hosting_cost active");

    assert_eq!(before_dep.deadline_ns, t_flush_ns - 1);
    assert!(
        !before_dur.recovery_completed,
        "durable flush at deadline_ns + 1 must NOT satisfy recovery"
    );
    assert_eq!(before_dur.recovery_time_ns, None);
    assert_eq!(before_dur.time_below_k2_ns, None);
    assert_eq!(before_dep.t_restored_ns, None);
    assert!(before_dur.unrestored_objects_at_deadline > 0);
    assert!(
        before_hc.steady_state_total_wire_bytes > 0 && before_hc.steady_state_ingress_bytes > 0,
        "response wire bytes arriving at deadline_ns + 1 must be attributed to steady_state_traffic"
    );
    assert!(before_hc.repair_window_total_wire_bytes < before_hc.window_total_wire_bytes);
    assert_eq!(
        before_hc.repair_window_total_wire_bytes + before_hc.steady_state_total_wire_bytes,
        before_hc.window_total_wire_bytes
    );
    assert_eq!(
        before_hc.repair_window_egress_bytes + before_hc.steady_state_egress_bytes,
        before_hc.window_egress_bytes
    );
    assert_eq!(
        before_hc.repair_window_ingress_bytes + before_hc.steady_state_ingress_bytes,
        before_hc.window_ingress_bytes
    );
    assert_eq!(
        before_hc.repair_window_control_bytes + before_hc.steady_state_control_bytes,
        before_hc.window_control_bytes
    );
    assert_eq!(
        before_hc.repair_window_payload_bytes + before_hc.steady_state_payload_bytes,
        before_hc.window_payload_bytes
    );

    // Case 3: Stepping to repair deadlines without scheduled callbacks
    // never injects events or perturbs tie-breaking / trace fingerprints.
    assert_eq!(exact.trace_fingerprint, wide.trace_fingerprint);
    assert_eq!(just_before.trace_fingerprint, wide.trace_fingerprint);
    assert_eq!(exact.trace_events, wide.trace_events);
    assert_eq!(just_before.trace_events, wide.trace_events);

    // Case 4: Edge boundary `deadline_ns == t_warm_ns` (departure starts
    // before warmup and its inclusive deadline lands at exact `t_warm_ns`).
    // `snapshot_at_warm` runs strictly before events at `t_warm_ns`, then
    // `run_until(t_warm_ns)` drains events at `t_warm_ns` before finalizing
    // the wave, so the same-nanosecond flush recovers and same-nanosecond
    // wire bytes are conserved inside `[t_warm, t_end]` repair traffic.
    let at_warm = run_single_seed(
        &build_manifest(t_flush_ns, exact_horizon_ns),
        &profile,
        6300,
    )
    .expect("deadline == t_warm run");
    let warm_dur = at_warm.durability.as_ref().expect("durability active");
    let warm_hc = at_warm.hosting_cost.as_ref().expect("hosting_cost active");

    assert!(warm_dur.recovery_completed);
    assert_eq!(warm_dur.recovery_time_ns, Some(exact_horizon_ns));
    assert!(
        warm_hc.window_total_wire_bytes > 0
            && warm_hc.window_total_wire_bytes < exact_hc.window_total_wire_bytes,
        "only events at exact t_warm_ns (not pre-warm traffic) belong to [t_warm, t_end]"
    );
    assert_eq!(
        warm_hc.repair_window_total_wire_bytes, warm_hc.window_total_wire_bytes,
        "events at exact deadline_ns == t_warm_ns must be attributed to repair_window_traffic"
    );
    assert_eq!(warm_hc.steady_state_total_wire_bytes, 0);

    // Case 5: Pre-warm repair horizon (`deadline_ns < t_warm_ns`) drains
    // all events at exact `deadline_ns` before advancing to `t_warm_ns`,
    // completing recovery while keeping pre-warm wire traffic out of the
    // `[t_warm, t_end]` measurement window.
    let pre_warm = run_single_seed(
        &build_manifest(t_flush_ns + 1_000_000, exact_horizon_ns),
        &profile,
        6300,
    )
    .expect("pre-warm deadline run");
    let pre_warm_dur = pre_warm.durability.as_ref().expect("durability active");
    let pre_warm_hc = pre_warm.hosting_cost.as_ref().expect("hosting_cost active");

    assert!(pre_warm_dur.recovery_completed);
    assert_eq!(pre_warm_dur.recovery_time_ns, Some(exact_horizon_ns));
    assert!(
        pre_warm.stage2.departures[0]
            .repair_window_wire
            .total_wire_bytes()
            > 0
    );
    assert_eq!(pre_warm_hc.window_total_wire_bytes, 0);
    assert_eq!(pre_warm_hc.repair_window_total_wire_bytes, 0);
    assert_eq!(pre_warm_hc.steady_state_total_wire_bytes, 0);
}
