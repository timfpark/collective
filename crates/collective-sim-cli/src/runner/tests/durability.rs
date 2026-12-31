//! Dimension 2 Durability verification tests: Merkle-path interior loss,
//! volatile vs. durable flush boundaries, and unrecovered redundancy.

use collective_object::ObjectRef;

use crate::stage2::{ActiveEdition, LogicalLeafEntry};

use crate::runner::*;
#[test]
fn durability_losing_interior_dag_node_marks_descendant_leaves_lost_even_when_leaf_bytes_survive_on_disk()
 {
    use crate::scorecard::RecoveryScope;
    use crate::stage2::compute_verifiable_surviving_bytes;
    use collective_object::{
        CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
    };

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
        .expect("encode DAG node");
        (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
    };

    // Depth-2 Merkle DAG: R -> { B0 -> { L0, L1 }, B1 -> { L2, L3 } }, each leaf 1024 B.
    let (l0_cid, l0_raw) = encode(&[], &vec![b'0'; 1024]);
    let (l1_cid, l1_raw) = encode(&[], &vec![b'1'; 1024]);
    let (l2_cid, l2_raw) = encode(&[], &vec![b'2'; 1024]);
    let (l3_cid, l3_raw) = encode(&[], &vec![b'3'; 1024]);
    let (b0_cid, b0_raw) = encode(&[l0_cid.clone(), l1_cid.clone()], b"branch-0");
    let (b1_cid, b1_raw) = encode(&[l2_cid.clone(), l3_cid.clone()], b"branch-1");
    let (r_cid, r_raw) = encode(&[b0_cid.clone(), b1_cid.clone()], b"root");

    let mut sim = Simulator::new(SimConfig::new(6101));
    let mut stores = BTreeMap::new();
    let mut transports = BTreeMap::new();
    for idx in 0..3u64 {
        let ctx = sim
            .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
            .expect("add host");
        stores.insert(ctx.host_id(), ctx.store().clone());
        transports.insert(ctx.host_id(), ctx.transport().clone());
    }

    // Host 0 (departing): holds the entire DAG including the sole copy of B0.
    // Host 1 (surviving): holds R, B1, L2, L3 AND orphaned leaf bytes L0, L1 (NO B0!).
    // Host 2 (surviving): holds R, B1, L2, L3 (NO B0, NO L0/L1).
    let seed_host = |sim: &mut Simulator, store: SimLocalStore, objs: Vec<(Cid, Arc<[u8]>)>| {
        sim.block_on(async move {
            for (cid, raw) in objs {
                store.put_object(&cid, raw).await.unwrap();
            }
            store.flush().await.unwrap();
        })
        .unwrap();
    };
    seed_host(
        &mut sim,
        stores[&HostId::new(0)].clone(),
        vec![
            (r_cid.clone(), Arc::clone(&r_raw)),
            (b0_cid.clone(), Arc::clone(&b0_raw)),
            (b1_cid.clone(), Arc::clone(&b1_raw)),
            (l0_cid.clone(), Arc::clone(&l0_raw)),
            (l1_cid.clone(), Arc::clone(&l1_raw)),
            (l2_cid.clone(), Arc::clone(&l2_raw)),
            (l3_cid.clone(), Arc::clone(&l3_raw)),
        ],
    );
    seed_host(
        &mut sim,
        stores[&HostId::new(1)].clone(),
        vec![
            (r_cid.clone(), Arc::clone(&r_raw)),
            (b1_cid.clone(), Arc::clone(&b1_raw)),
            (l0_cid.clone(), Arc::clone(&l0_raw)),
            (l1_cid.clone(), Arc::clone(&l1_raw)),
            (l2_cid.clone(), Arc::clone(&l2_raw)),
            (l3_cid.clone(), Arc::clone(&l3_raw)),
        ],
    );
    seed_host(
        &mut sim,
        stores[&HostId::new(2)].clone(),
        vec![
            (r_cid.clone(), Arc::clone(&r_raw)),
            (b1_cid.clone(), Arc::clone(&b1_raw)),
            (l2_cid.clone(), Arc::clone(&l2_raw)),
            (l3_cid.clone(), Arc::clone(&l3_raw)),
        ],
    );

    let edition = ActiveEdition {
        edition_index: 0,
        root_ref: ObjectRef::public(r_cid.clone()),
        envelope_cid: None,
        leaf_entries: vec![
            LogicalLeafEntry {
                cid: l0_cid.clone(),
                leaf_position: 0,
                revision: 0,
                logical_bytes: 1024,
                path_cids: vec![r_cid.clone(), b0_cid.clone(), l0_cid.clone()],
            },
            LogicalLeafEntry {
                cid: l1_cid.clone(),
                leaf_position: 1,
                revision: 0,
                logical_bytes: 1024,
                path_cids: vec![r_cid.clone(), b0_cid.clone(), l1_cid.clone()],
            },
            LogicalLeafEntry {
                cid: l2_cid.clone(),
                leaf_position: 2,
                revision: 0,
                logical_bytes: 1024,
                path_cids: vec![r_cid.clone(), b1_cid.clone(), l2_cid.clone()],
            },
            LogicalLeafEntry {
                cid: l3_cid.clone(),
                leaf_position: 3,
                revision: 0,
                logical_bytes: 1024,
                path_cids: vec![r_cid.clone(), b1_cid.clone(), l3_cid.clone()],
            },
        ],
        leaf_paths: vec![],
        leaf_payloads: vec![],
        member_cids: BTreeSet::from([
            r_cid.clone(),
            b0_cid.clone(),
            b1_cid.clone(),
            l0_cid.clone(),
            l1_cid.clone(),
            l2_cid.clone(),
            l3_cid.clone(),
        ]),
        retired: false,
        in_u_corpus: true,
    };

    let observer = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);
    observer.register_initial_edition(edition, 0);

    // Permanently depart Host 0 (the sole holder of interior node B0).
    sim.depart_host(HostId::new(0)).unwrap();
    observer
        .begin_departure_wave(0, 1_000, 5_000, 2, &[HostId::new(0)], true)
        .expect("departure wave begins");
    observer.finalize_departure_wave(0, 6_000).unwrap();
    let telemetry = observer
        .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
        .unwrap();

    // Confirm L0 and L1 truly survive durably on Host 1's LocalStore while B0 is gone.
    let h1_durable = stores[&HostId::new(1)].durable_object_cids();
    assert!(h1_durable.contains(&l0_cid));
    assert!(h1_durable.contains(&l1_cid));
    assert!(!h1_durable.contains(&b0_cid));
    assert!(!stores[&HostId::new(2)].contains_durable_object(&b0_cid));

    // Yet ADR 0002 / ADR 0008 Merkle-path verifiability MUST count L0 and L1 as LOST!
    let dur = SeedDurability::from_departures(&telemetry.departures).expect("durability");
    assert_eq!(dur.pre_depart_bytes, 4096);
    assert_eq!(dur.verifiable_surviving_bytes, 2048);
    assert_eq!(dur.lost_bytes, 2048);
    assert_eq!(dur.data_loss_fraction(), 0.5);
    assert_eq!(dur.recovery_scope, RecoveryScope::PartialAfterLoss);
    // Recoverable subset is {R, B1, L2, L3}; lost objects are {B0, L0, L1}.
    assert_eq!(dur.recoverable_objects, 4);
    assert_eq!(dur.permanently_lost_objects, 3);
    assert!(dur.recovery_completed);
    assert_eq!(dur.recovery_time_ns, Some(0));
    assert_eq!(dur.time_below_k2_ns, Some(0));

    // Part 2: DAG diamond / shared leaf CID under two distinct interior branches:
    // losing B_left must mark B_left's leaf as LOST even though L_shared is
    // still reachable from R_dup via surviving B_right!
    let (l_shared_cid, l_shared_raw) = encode(&[], &vec![b'x'; 512]);
    let (b_left_cid, _b_left_raw) = encode(std::slice::from_ref(&l_shared_cid), b"left-branch");
    let (b_right_cid, b_right_raw) = encode(std::slice::from_ref(&l_shared_cid), b"right-branch");
    let (r_dup_cid, r_dup_raw) = encode(&[b_left_cid.clone(), b_right_cid.clone()], b"dup-root");
    let dup_edition = ActiveEdition {
        edition_index: 0,
        root_ref: ObjectRef::public(r_dup_cid.clone()),
        envelope_cid: None,
        leaf_entries: vec![
            LogicalLeafEntry {
                cid: l_shared_cid.clone(),
                leaf_position: 0,
                revision: 0,
                logical_bytes: 512,
                path_cids: vec![r_dup_cid.clone(), b_left_cid, l_shared_cid.clone()],
            },
            LogicalLeafEntry {
                cid: l_shared_cid.clone(),
                leaf_position: 1,
                revision: 0,
                logical_bytes: 512,
                path_cids: vec![r_dup_cid.clone(), b_right_cid.clone(), l_shared_cid.clone()],
            },
        ],
        leaf_paths: vec![],
        leaf_payloads: vec![],
        member_cids: BTreeSet::new(),
        retired: false,
        in_u_corpus: true,
    };
    let durable_union = BTreeMap::from([
        (r_dup_cid, r_dup_raw),
        (b_right_cid, b_right_raw),
        (l_shared_cid, l_shared_raw),
    ]);
    assert_eq!(
        compute_verifiable_surviving_bytes(&[dup_edition], &durable_union),
        512,
        "shared leaf under lost interior branch B_left must count as lost even when reachable via B_right"
    );
}

#[test]
fn durability_unflushed_volatile_writes_never_count_toward_survival_or_k_target() {
    use crate::scorecard::RecoveryScope;
    use collective_object::{
        CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
    };

    let encode = |links: &[Cid], payload: &[u8]| {
        let enc = encode_object(
            links,
            payload,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("encode");
        (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
    };
    let (leaf_cid, leaf_raw) = encode(&[], &vec![b'v'; 2048]);
    let (root_cid, root_raw) = encode(std::slice::from_ref(&leaf_cid), b"root");

    let make_edition = || ActiveEdition {
        edition_index: 0,
        root_ref: ObjectRef::public(root_cid.clone()),
        envelope_cid: None,
        leaf_entries: vec![LogicalLeafEntry {
            cid: leaf_cid.clone(),
            leaf_position: 0,
            revision: 0,
            logical_bytes: 2048,
            path_cids: vec![root_cid.clone(), leaf_cid.clone()],
        }],
        leaf_paths: vec![],
        leaf_payloads: vec![],
        member_cids: BTreeSet::from([root_cid.clone(), leaf_cid.clone()]),
        retired: false,
        in_u_corpus: true,
    };

    // Part A: Volatile unflushed copy on sole surviving host MUST NOT count toward survival.
    {
        let mut sim = Simulator::new(SimConfig::new(6102));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..2u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }

        // Host 0: flushed durable copy. Host 1: volatile UNFLUSHED put_object only!
        let s0 = stores[&HostId::new(0)].clone();
        let s1 = stores[&HostId::new(1)].clone();
        let (rc, rr, lc, lr) = (
            root_cid.clone(),
            Arc::clone(&root_raw),
            leaf_cid.clone(),
            Arc::clone(&leaf_raw),
        );
        sim.block_on(async move {
            s0.put_object(&rc, Arc::clone(&rr)).await.unwrap();
            s0.put_object(&lc, Arc::clone(&lr)).await.unwrap();
            s0.flush().await.unwrap();

            s1.put_object(&rc, rr).await.unwrap();
            s1.put_object(&lc, lr).await.unwrap();
            // Deliberately NO flush() on Host 1!
        })
        .unwrap();
        assert_eq!(stores[&HostId::new(1)].live_object_cids().len(), 2);
        assert!(stores[&HostId::new(1)].durable_object_cids().is_empty());

        let obs = Stage2Observer::new(stores, transports, false, 2, 1_000);
        obs.register_initial_edition(make_edition(), 0);
        sim.depart_host(HostId::new(0)).unwrap();
        obs.begin_departure_wave(0, 1_000, 5_000, 2, &[HostId::new(0)], true)
            .expect("departure begins");
        obs.finalize_departure_wave(0, 6_000).unwrap();
        let tel = obs
            .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        let dur = SeedDurability::from_departures(&tel.departures).expect("durability");

        assert_eq!(dur.pre_depart_bytes, 2048);
        assert_eq!(dur.verifiable_surviving_bytes, 0);
        assert_eq!(dur.data_loss_fraction(), 1.0);
        assert_eq!(dur.recovery_scope, RecoveryScope::PartialAfterLoss);
        assert_eq!(dur.recoverable_objects, 0);
        assert!(!dur.recovery_completed);
        assert_eq!(dur.recovery_time_ns, None);
        assert_eq!(dur.time_below_k2_ns, None);
    }

    // Part B: Unflushed volatile copies on surviving hosts MUST NOT satisfy k=2 or k_target=3
    // until LocalStore::flush() commits them to durable storage.
    {
        let mut sim = Simulator::new(SimConfig::new(6103));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..4u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }

        // Hosts 0 and 1 start flushed; Hosts 2 and 3 get ONLY unflushed volatile writes.
        for idx in 0..2u64 {
            let s = stores[&HostId::new(idx)].clone();
            let (rc, rr, lc, lr) = (
                root_cid.clone(),
                Arc::clone(&root_raw),
                leaf_cid.clone(),
                Arc::clone(&leaf_raw),
            );
            sim.block_on(async move {
                s.put_object(&rc, rr).await.unwrap();
                s.put_object(&lc, lr).await.unwrap();
                s.flush().await.unwrap();
            })
            .unwrap();
        }
        for idx in 2..4u64 {
            let s = stores[&HostId::new(idx)].clone();
            let (rc, rr, lc, lr) = (
                root_cid.clone(),
                Arc::clone(&root_raw),
                leaf_cid.clone(),
                Arc::clone(&leaf_raw),
            );
            sim.block_on(async move {
                s.put_object(&rc, rr).await.unwrap();
                s.put_object(&lc, lr).await.unwrap();
                // Deliberately NO flush() yet!
            })
            .unwrap();
        }

        let obs = Stage2Observer::new(stores.clone(), transports, false, 3, 1_000);
        obs.register_initial_edition(make_edition(), 0);
        sim.depart_host(HostId::new(0)).unwrap();
        obs.begin_departure_wave(0, 1_000, 10_000, 3, &[HostId::new(0)], true)
            .expect("departure begins");

        // Unrelated check at t=2_000: Hosts 2 & 3 have volatile copies only -> still 1 durable copy!
        obs.on_host_flushed(HostId::new(1), 2_000);

        // Host 2 flushes at t=3_000 -> clears k=2 (time_below_k2 = 2_000 ns), still below k_target=3!
        let s2 = stores[&HostId::new(2)].clone();
        sim.block_on(async move { s2.flush().await.unwrap() })
            .unwrap();
        obs.on_host_flushed(HostId::new(2), 3_000);

        // Finalize at t=11_000 while Host 3's copy is STILL volatile/unflushed:
        // k=2 recovered at 3_000, k_target=3 remains UNRECOVERED!
        obs.finalize_departure_wave(0, 11_000).unwrap();
        let tel = obs
            .finish(0, 11_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        let dur = SeedDurability::from_departures(&tel.departures).expect("durability");

        assert_eq!(dur.data_loss_fraction(), 0.0);
        assert_eq!(dur.recovery_scope, RecoveryScope::Full);
        assert_eq!(dur.time_below_k2_ns, Some(2_000));
        assert!(!dur.recovery_completed);
        assert_eq!(dur.recovery_time_ns, None);
        assert_eq!(dur.unrestored_objects_at_deadline, 2);
        assert_eq!(dur.recoverable_objects, 2);
        assert_eq!(dur.unrestored_object_fraction(), Some(1.0));
    }
}

#[test]
fn durability_unrecovered_redundancy_and_zero_corpus_or_pre_depart_rejection() {
    use crate::scorecard::RecoveryScope;
    use collective_object::{
        CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
    };

    let profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "ideal" }
        }"#,
    )
    .expect("valid profile");

    // 1. Unrecovered k_target = 3 when replication is disabled (2 copies remain -> time_below_k2_s = 0,
    //    recovery_time_s = null, recovery_completed = false, unrestored_object_fraction = 1.0).
    let unrecovered_k3 = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "durability-unrecovered-k3",
            "windows": { "warmup_ms": 500, "measurement_ms": 4000 },
            "hosts": {
                "count": 5,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty"
            },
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
    let res_k3 = run_single_seed(&unrecovered_k3, &profile, 6104).expect("run succeeds");
    let dur_k3 = res_k3
        .durability
        .as_ref()
        .expect("durability active for departure scenario");
    assert_eq!(dur_k3.data_loss_fraction(), 0.0);
    assert_eq!(dur_k3.recovery_scope, RecoveryScope::Full);
    assert!(!dur_k3.recovery_completed);
    assert_eq!(dur_k3.recovery_time_ns, None);
    assert_eq!(dur_k3.time_below_k2_ns, Some(0));
    assert_eq!(dur_k3.unrestored_objects_at_deadline, 3);
    assert_eq!(dur_k3.recoverable_objects, 3);
    assert_eq!(dur_k3.unrestored_object_fraction(), Some(1.0));

    // 2. Unrecovered below k=2 (only 1 copy survives -> both recovery_time_s and time_below_k2_s are null).
    let unrecovered_k1 = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "durability-unrecovered-k1",
            "windows": { "warmup_ms": 500, "measurement_ms": 4000 },
            "hosts": {
                "count": 4,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty"
            },
            "dag": {
                "depth": 1,
                "fan_out": 2,
                "leaf_bytes": 2048,
                "publisher_hosts": [0],
                "initial_replica_hosts": [1]
            },
            "replication": { "enabled": false, "k_target": 3 },
            "departures": [{
                "at_ms": 1000,
                "repair_horizon_ms": 2000,
                "hosts": [1]
            }]
        }"#,
    )
    .expect("valid manifest");
    let res_k1 = run_single_seed(&unrecovered_k1, &profile, 6105).expect("run succeeds");
    let dur_k1 = res_k1.durability.as_ref().expect("durability active");
    assert!(!dur_k1.recovery_completed);
    assert_eq!(dur_k1.recovery_time_ns, None);
    assert_eq!(dur_k1.time_below_k2_ns, None);
    assert_eq!(dur_k1.unrestored_object_fraction(), Some(1.0));

    // 3. Exact fractional unrestored_object_fraction (1 of 3 recoverable objects below k_target = 3).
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
    let (l0_cid, l0_raw) = encode(&[], &vec![b'a'; 1024]);
    let (l1_cid, l1_raw) = encode(&[], &vec![b'b'; 1024]);
    let (r_cid, r_raw) = encode(&[l0_cid.clone(), l1_cid.clone()], b"root");
    let mut sim = Simulator::new(SimConfig::new(6106));
    let mut stores = BTreeMap::new();
    let mut transports = BTreeMap::new();
    for idx in 0..4u64 {
        let ctx = sim
            .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
            .expect("add host");
        stores.insert(ctx.host_id(), ctx.store().clone());
        transports.insert(ctx.host_id(), ctx.transport().clone());
    }
    // Surviving hosts 0, 1, 2: R and L0 have 3 copies; L1 has only 2 copies (missing on host 2).
    for idx in 0..3u64 {
        let s = stores[&HostId::new(idx)].clone();
        let mut objs = vec![
            (r_cid.clone(), Arc::clone(&r_raw)),
            (l0_cid.clone(), Arc::clone(&l0_raw)),
        ];
        if idx < 2 {
            objs.push((l1_cid.clone(), Arc::clone(&l1_raw)));
        }
        sim.block_on(async move {
            for (c, raw) in objs {
                s.put_object(&c, raw).await.unwrap();
            }
            s.flush().await.unwrap();
        })
        .unwrap();
    }
    let obs = Stage2Observer::new(stores, transports, false, 3, 1_000);
    obs.register_initial_edition(
        ActiveEdition {
            edition_index: 0,
            root_ref: ObjectRef::public(r_cid.clone()),
            envelope_cid: None,
            leaf_entries: vec![
                LogicalLeafEntry {
                    cid: l0_cid.clone(),
                    leaf_position: 0,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), l0_cid.clone()],
                },
                LogicalLeafEntry {
                    cid: l1_cid.clone(),
                    leaf_position: 1,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), l1_cid.clone()],
                },
            ],
            leaf_paths: vec![],
            leaf_payloads: vec![],
            member_cids: BTreeSet::from([r_cid, l0_cid, l1_cid]),
            retired: false,
            in_u_corpus: true,
        },
        0,
    );
    sim.depart_host(HostId::new(3)).unwrap();
    obs.begin_departure_wave(0, 1_000, 5_000, 3, &[HostId::new(3)], false)
        .expect("departure begins");
    obs.finalize_departure_wave(0, 6_000).unwrap();
    let tel = obs
        .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
        .unwrap();
    let dur_frac = SeedDurability::from_departures(&tel.departures).expect("durability");
    assert!(!dur_frac.recovery_completed);
    assert_eq!(dur_frac.recovery_time_ns, None);
    assert_eq!(dur_frac.time_below_k2_ns, Some(0));
    assert_eq!(dur_frac.unrestored_objects_at_deadline, 1);
    assert_eq!(dur_frac.recoverable_objects, 3);
    assert!((dur_frac.unrestored_object_fraction().unwrap() - (1.0 / 3.0)).abs() < 1e-12);

    // 4. Reject pre_depart_bytes == 0 and U_corpus == 0 in end-to-end runs.
    let zero_pre_depart = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "reject-zero-pre-depart",
            "windows": { "warmup_ms": 100, "measurement_ms": 2000 },
            "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
            "collection": {
                "books": [{ "title": "Empty", "pages": { "1": "" } }],
                "publisher_hosts": [0]
            },
            "departures": [{ "at_ms": 500, "repair_horizon_ms": 1000, "hosts": [1] }]
        }"#,
    )
    .expect("parses");
    let err_dep = run_single_seed(&zero_pre_depart, &profile, 6107)
        .expect_err("must reject pre_depart_bytes == 0");
    assert!(
        err_dep.to_string().contains("pre_depart_bytes == 0"),
        "unexpected error: {err_dep}"
    );

    let zero_u_corpus = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "reject-zero-u-corpus",
            "windows": { "warmup_ms": 100, "measurement_ms": 2000 },
            "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
            "collection": {
                "books": [{ "title": "Empty", "pages": { "1": "" } }],
                "publisher_hosts": [0]
            },
            "replication": { "enabled": false, "k_target": 2 }
        }"#,
    )
    .expect("parses");
    let err_u =
        run_single_seed(&zero_u_corpus, &profile, 6108).expect_err("must reject U_corpus == 0");
    assert!(
        err_u.to_string().contains("U_corpus == 0"),
        "unexpected error: {err_u}"
    );
}

#[test]
fn durability_volatile_interior_node_flushed_during_repair_is_tracked_in_horizon_recovery() {
    use crate::scorecard::RecoveryScope;
    use collective_object::{
        CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
    };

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

    let (l0_cid, l0_raw) = encode(&[], &vec![b'0'; 1024]);
    let (l1_cid, l1_raw) = encode(&[], &vec![b'1'; 1024]);
    let (l2_cid, l2_raw) = encode(&[], &vec![b'2'; 1024]);
    let (l3_cid, l3_raw) = encode(&[], &vec![b'3'; 1024]);
    let (b0_cid, b0_raw) = encode(&[l0_cid.clone(), l1_cid.clone()], b"b0");
    let (b1_cid, b1_raw) = encode(&[l2_cid.clone(), l3_cid.clone()], b"b1");
    let (r_cid, r_raw) = encode(&[b0_cid.clone(), b1_cid.clone()], b"root");

    let make_edition = || ActiveEdition {
        edition_index: 0,
        root_ref: ObjectRef::public(r_cid.clone()),
        envelope_cid: None,
        leaf_entries: vec![
            LogicalLeafEntry {
                cid: l0_cid.clone(),
                leaf_position: 0,
                revision: 0,
                logical_bytes: 1024,
                path_cids: vec![r_cid.clone(), b0_cid.clone(), l0_cid.clone()],
            },
            LogicalLeafEntry {
                cid: l1_cid.clone(),
                leaf_position: 1,
                revision: 0,
                logical_bytes: 1024,
                path_cids: vec![r_cid.clone(), b0_cid.clone(), l1_cid.clone()],
            },
            LogicalLeafEntry {
                cid: l2_cid.clone(),
                leaf_position: 2,
                revision: 0,
                logical_bytes: 1024,
                path_cids: vec![r_cid.clone(), b1_cid.clone(), l2_cid.clone()],
            },
            LogicalLeafEntry {
                cid: l3_cid.clone(),
                leaf_position: 3,
                revision: 0,
                logical_bytes: 1024,
                path_cids: vec![r_cid.clone(), b1_cid.clone(), l3_cid.clone()],
            },
        ],
        leaf_paths: vec![],
        leaf_payloads: vec![],
        member_cids: BTreeSet::from([
            r_cid.clone(),
            b0_cid.clone(),
            b1_cid.clone(),
            l0_cid.clone(),
            l1_cid.clone(),
            l2_cid.clone(),
            l3_cid.clone(),
        ]),
        retired: false,
        in_u_corpus: true,
    };

    let all_objs = vec![
        (r_cid.clone(), Arc::clone(&r_raw)),
        (b0_cid.clone(), Arc::clone(&b0_raw)),
        (b1_cid.clone(), Arc::clone(&b1_raw)),
        (l0_cid.clone(), Arc::clone(&l0_raw)),
        (l1_cid.clone(), Arc::clone(&l1_raw)),
        (l2_cid.clone(), Arc::clone(&l2_raw)),
        (l3_cid.clone(), Arc::clone(&l3_raw)),
    ];
    let without_b0: Vec<_> = all_objs
        .iter()
        .filter(|(c, _)| c != &b0_cid)
        .cloned()
        .collect();

    // Case 1: Interior node B0 is volatile on Host 1 at departure, flushed at
    // t = 3_000, and remains at only 1 durable copy at deadline t = 6_000.
    // Horizon union has zero data loss AND MUST track B0 in recoverable_objects
    // as under-replicated (never falsely reporting recovery_completed = true!).
    {
        let mut sim = Simulator::new(SimConfig::new(6230));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..3u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }
        let s0 = stores[&HostId::new(0)].clone();
        let s1 = stores[&HostId::new(1)].clone();
        let s2 = stores[&HostId::new(2)].clone();
        let (all0, wb1, wb2, b0c, b0r) = (
            all_objs.clone(),
            without_b0.clone(),
            without_b0.clone(),
            b0_cid.clone(),
            Arc::clone(&b0_raw),
        );
        sim.block_on(async move {
            for (c, r) in all0 {
                s0.put_object(&c, r).await.unwrap();
            }
            s0.flush().await.unwrap();

            for (c, r) in wb1 {
                s1.put_object(&c, r).await.unwrap();
            }
            s1.flush().await.unwrap();
            // Put B0 VOLATILE (unflushed) on Host 1 before departure!
            s1.put_object(&b0c, b0r).await.unwrap();

            for (c, r) in wb2 {
                s2.put_object(&c, r).await.unwrap();
            }
            s2.flush().await.unwrap();
        })
        .unwrap();

        let obs = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);
        obs.register_initial_edition(make_edition(), 0);
        sim.depart_host(HostId::new(0)).unwrap();
        obs.begin_departure_wave(0, 1_000, 5_000, 2, &[HostId::new(0)], true)
            .expect("departure begins");

        // Host 1 flushes B0 during the repair window at t = 3_000 (1 durable copy only).
        let s1_flush = stores[&HostId::new(1)].clone();
        sim.block_on(async move { s1_flush.flush().await.unwrap() })
            .unwrap();
        obs.on_host_flushed(HostId::new(1), 3_000);

        obs.finalize_departure_wave(0, 6_000).unwrap();
        let tel = obs
            .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        let dur = SeedDurability::from_departures(&tel.departures).expect("durability");

        assert_eq!(dur.pre_depart_bytes, 4096);
        assert_eq!(dur.verifiable_surviving_bytes, 4096);
        assert_eq!(dur.data_loss_fraction(), 0.0);
        assert_eq!(dur.recovery_scope, RecoveryScope::Full);
        assert_eq!(dur.permanently_lost_objects, 0);
        assert_eq!(dur.recoverable_objects, 7);
        assert_eq!(dur.unrestored_objects_at_deadline, 1);
        assert!((dur.unrestored_object_fraction().unwrap() - (1.0 / 7.0)).abs() < 1e-12);
        assert!(!dur.recovery_completed);
        assert_eq!(dur.recovery_time_ns, None);
        assert_eq!(dur.time_below_k2_ns, None);
    }

    // Case 2: Host 1 flushes B0 at t = 3_000 and Host 2 replicates & flushes B0
    // at t = 4_500 -> exact recovery_time_ns = 3_500 and time_below_k2_ns = 3_500.
    {
        let mut sim = Simulator::new(SimConfig::new(6231));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..3u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }
        let s0 = stores[&HostId::new(0)].clone();
        let s1 = stores[&HostId::new(1)].clone();
        let s2 = stores[&HostId::new(2)].clone();
        let (all0, wb1, wb2, b0c, b0r) = (
            all_objs,
            without_b0.clone(),
            without_b0,
            b0_cid.clone(),
            Arc::clone(&b0_raw),
        );
        sim.block_on(async move {
            for (c, r) in all0 {
                s0.put_object(&c, r).await.unwrap();
            }
            s0.flush().await.unwrap();

            for (c, r) in wb1 {
                s1.put_object(&c, r).await.unwrap();
            }
            s1.flush().await.unwrap();
            s1.put_object(&b0c, b0r).await.unwrap();

            for (c, r) in wb2 {
                s2.put_object(&c, r).await.unwrap();
            }
            s2.flush().await.unwrap();
        })
        .unwrap();

        let obs = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);
        obs.register_initial_edition(make_edition(), 0);
        sim.depart_host(HostId::new(0)).unwrap();
        obs.begin_departure_wave(0, 1_000, 5_000, 2, &[HostId::new(0)], true)
            .expect("departure begins");

        let s1_flush = stores[&HostId::new(1)].clone();
        sim.block_on(async move { s1_flush.flush().await.unwrap() })
            .unwrap();
        obs.on_host_flushed(HostId::new(1), 3_000);

        let s2_rep = stores[&HostId::new(2)].clone();
        let (b0c2, b0r2) = (b0_cid.clone(), Arc::clone(&b0_raw));
        sim.block_on(async move {
            s2_rep.put_object(&b0c2, b0r2).await.unwrap();
            s2_rep.flush().await.unwrap();
        })
        .unwrap();
        obs.on_host_flushed(HostId::new(2), 4_500);

        obs.finalize_departure_wave(0, 6_000).unwrap();
        let tel = obs
            .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        let dur = SeedDurability::from_departures(&tel.departures).expect("durability");

        assert_eq!(dur.data_loss_fraction(), 0.0);
        assert_eq!(dur.permanently_lost_objects, 0);
        assert_eq!(dur.recoverable_objects, 7);
        assert!(dur.recovery_completed);
        assert_eq!(dur.recovery_time_ns, Some(3_500));
        assert_eq!(dur.time_below_k2_ns, Some(3_500));
        assert_eq!(dur.unrestored_objects_at_deadline, 0);
    }
}
