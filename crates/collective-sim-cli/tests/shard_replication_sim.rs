//! Multi-host deterministic simulation tests for ADR 0014 bare-`ShardId` peer
//! wire operations, deduplicating cross-host shard pulls, full-copy shard
//! replication, post-departure repair, safe release of overlapping shards,
//! control-vs-payload wire telemetry split, and unchanged Stage 2 whole-DAG
//! defaults (`collective-sim` + `collective-host` composed in
//! `collective-sim-cli`).

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_host::{
    Host, HostCapabilities, HostConfig as CoreHostConfig, OP_ANNOUNCE_SHARD, OP_GET_MANIFEST_PAGE,
    OP_GET_OBJECT, OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS, OP_HAS_SHARD, OP_LIST_SHARDS,
    PeerOrder, PublishOptions, ReplicationConfig, ShardAdmissionOptions, ShardReleaseOptions,
    ShardReplicationConfig, encode_shard_object_stream_frame, is_control_operation,
    is_payload_operation,
};
use collective_object::{
    BuiltShard, Cid, CompressionCodec, EncodedObject, FormatPolicy, ManifestEntry, ObjectBounds,
    ObjectRef, ShardBounds, ShardFormat, ShardId, WriteEncryption, build_shard, canonicalize_links,
    encode_object,
};
use collective_runtime::DurationNs;
use collective_sim::{
    HostConfig as SimHostConfig, HostId, LinkProfile, NetworkProfile, OperationWireTelemetry,
    SimConfig, Simulator, TorCircuitProfile, TraceFingerprint,
};
use collective_storage::{LocalStore, verify_edition_coverage};
use collective_transport::{OperationId, PeerId, ReachabilityMode};

#[path = "shard_replication_sim/recovery.rs"]
mod recovery;

fn encode_obj(links: &[Cid], payload: &[u8]) -> EncodedObject {
    let sorted = canonicalize_links(links.iter().cloned());
    encode_object(
        &sorted,
        payload,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid draft object")
}

fn manifest_entry(obj: &EncodedObject) -> ManifestEntry {
    ManifestEntry::new(obj.cid().clone(), obj.raw_bytes().len() as u64).expect("valid entry")
}

fn build_cut(
    entry_roots: Vec<Cid>,
    stop_boundaries: Vec<Cid>,
    objects: &[&EncodedObject],
) -> BuiltShard {
    let entries: Vec<ManifestEntry> = objects.iter().map(|o| manifest_entry(o)).collect();
    build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        entry_roots,
        stop_boundaries,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid shard cut")
}

fn direct_profile() -> NetworkProfile {
    NetworkProfile::institutional_fiber()
}

fn tor_profile() -> NetworkProfile {
    NetworkProfile::tor(LinkProfile::home_broadband(), TorCircuitProfile::default())
}

#[allow(clippy::too_many_arguments)]
fn wire_host(
    sim: &mut Simulator,
    name: &str,
    budget_bytes: u64,
    profile: NetworkProfile,
    reachability: ReachabilityMode,
    known_peers: Vec<PeerId>,
    shard_replication: Option<ShardReplicationConfig>,
    dag_replication: Option<ReplicationConfig>,
) -> (HostId, Arc<Host>) {
    let sim_cfg = SimHostConfig::new(budget_bytes)
        .with_name(name)
        .with_reachability(reachability)
        .with_network_profile(profile);
    let ctx = sim.add_host(sim_cfg).expect("add_host");
    let host_id = ctx.host_id();

    let mut host_cfg = CoreHostConfig::new(ctx.peer_id().clone())
        .with_known_peers(known_peers)
        .with_peer_order(PeerOrder::SeededShuffle)
        .with_request_timeout(DurationNs::from_secs(10));
    if let Some(srep) = shard_replication {
        host_cfg = host_cfg.with_shard_replication(srep);
    }
    if let Some(rep) = dag_replication {
        host_cfg = host_cfg.with_replication(rep);
    }

    let caps = HostCapabilities::new(
        ctx.clock_arc(),
        ctx.rng_source_arc(),
        ctx.tasks().child_group(),
        ctx.transport_arc(),
        ctx.store_arc(),
    );
    let host = Arc::new(Host::new(host_cfg, caps));
    assert!(ctx.register_handler(host.peer_handler()));
    (host_id, host)
}

fn seed_shard_on_host(
    sim: &mut Simulator,
    host: &Arc<Host>,
    objects: &[&EncodedObject],
    built: &BuiltShard,
) {
    let h = Arc::clone(host);
    let owned: Vec<(Cid, Arc<[u8]>)> = objects
        .iter()
        .map(|o| (o.cid().clone(), Arc::from(o.raw_bytes())))
        .collect();
    let built_clone = built.clone();
    sim.block_on(async move {
        for (cid, raw) in owned {
            h.store().put_object(&cid, raw).await.expect("put_object");
        }
        h.store().flush().await.expect("flush objects");
        h.admit_built_shard(&built_clone, &ShardAdmissionOptions::new())
            .await
            .expect("admit_built_shard")
    })
    .expect("seed_shard_on_host");
}

fn split_control_vs_payload(per_op: &BTreeMap<OperationId, OperationWireTelemetry>) -> (u64, u64) {
    let mut control = 0u64;
    let mut payload = 0u64;
    for (op, tel) in per_op {
        let total = tel.tx_bytes.saturating_add(tel.rx_bytes);
        if is_control_operation(op) || !is_payload_operation(op) {
            control = control.saturating_add(total);
        } else {
            payload = payload.saturating_add(total);
        }
    }
    (control, payload)
}

fn count_durable_shard_replicas(
    sim: &mut Simulator,
    hosts: &[(HostId, Arc<Host>)],
    shard_id: &ShardId,
) -> usize {
    let mut count = 0usize;
    for (id, host) in hosts {
        if !sim.host_state(*id).is_ok_and(|s| s.is_running()) {
            continue;
        }
        let h = Arc::clone(host);
        let sid = shard_id.clone();
        if sim
            .block_on(async move { h.is_shard_durably_retained(&sid).await })
            .expect("block_on")
            .expect("is_shard_durably_retained")
        {
            count += 1;
        }
    }
    count
}

// ===========================================================================
// 1. Cross-host multi-page shard pull, control-vs-payload split & replay
// ===========================================================================

fn run_multipage_pull_sim(
    seed: u64,
    profile: NetworkProfile,
    reachability: ReachabilityMode,
) -> (TraceFingerprint, u64, u64) {
    let mut sim = Simulator::new(SimConfig::new(seed).with_default_network_profile(profile));
    let all_peers = vec![HostId::new(0).to_peer_id(), HostId::new(1).to_peer_id()];

    let (_h0_id, h0) = wire_host(
        &mut sim,
        "seeder",
        16 * 1024 * 1024,
        profile,
        reachability,
        all_peers.clone(),
        None,
        None,
    );
    let (h1_id, h1) = wire_host(
        &mut sim,
        "puller",
        16 * 1024 * 1024,
        profile,
        reachability,
        all_peers,
        Some(
            ShardReplicationConfig::new()
                .with_k_target(2)
                .with_reconcile_interval(DurationNs::from_secs(1))
                .with_initial_jitter_max(DurationNs::from_millis(100))
                .with_wake_jitter_max(DurationNs::from_millis(50))
                .with_discover_shards_from_peers(true),
        ),
        None,
    );

    // Build a 36-object DAG (> DRAFT_V1_LEAF_CAPACITY = 32) so the canonical
    // paged Merkle manifest spans 1 internal page + 2 leaf pages (3 pages).
    let leaves: Vec<EncodedObject> = (0u8..35)
        .map(|i| encode_obj(&[], &[i.wrapping_mul(17).wrapping_add(3); 512]))
        .collect();
    let leaf_cids: Vec<Cid> = leaves.iter().map(|l| l.cid().clone()).collect();
    let root = encode_obj(&leaf_cids, b"multipage-root");
    let mut obj_refs: Vec<&EncodedObject> = Vec::with_capacity(36);
    obj_refs.push(&root);
    obj_refs.extend(leaves.iter());
    let built = build_cut(vec![root.cid().clone()], vec![], &obj_refs);
    assert!(
        built.manifest().pages().len() >= 3,
        "36 objects must produce a multi-page manifest"
    );

    seed_shard_on_host(&mut sim, &h0, &obj_refs, &built);
    h0.start().expect("start h0");
    h1.start().expect("start h1");

    sim.run_for(DurationNs::from_secs(15)).expect("sim run");

    let sid = built.shard_id().clone();
    let h1_check = Arc::clone(&h1);
    assert!(
        sim.block_on(async move { h1_check.is_shard_durably_retained(&sid).await })
            .unwrap()
            .unwrap(),
        "h1 must hold durable complete multi-page shard replica"
    );

    // Verify control vs payload wire telemetry split on puller h1.
    let tel = sim.host_network_telemetry(h1_id).expect("h1 telemetry");
    assert!(tel.per_operation.contains_key(&OP_LIST_SHARDS));
    assert!(tel.per_operation.contains_key(&OP_GET_SHARD_DESCRIPTOR));
    assert!(tel.per_operation.contains_key(&OP_GET_MANIFEST_PAGE));
    assert!(tel.per_operation.contains_key(&OP_GET_SHARD_OBJECTS));

    let (control_bytes, payload_bytes) = split_control_vs_payload(&tel.per_operation);
    assert!(
        control_bytes > 0,
        "discovery/descriptor/manifest are control"
    );
    assert!(payload_bytes > 0, "OP_GET_SHARD_OBJECTS is payload");
    assert!(
        payload_bytes > control_bytes,
        "bulk shard object transfer should dominate control overhead"
    );

    h0.shutdown();
    h1.shutdown();
    (sim.trace_fingerprint(), control_bytes, payload_bytes)
}

#[test]
fn multipage_cross_host_shard_pull_is_deterministic_on_direct_and_tor_profiles() {
    let (fp_direct_1, ctrl_d1, pay_d1) =
        run_multipage_pull_sim(9601, direct_profile(), ReachabilityMode::PublicDirect);
    let (fp_direct_2, ctrl_d2, pay_d2) =
        run_multipage_pull_sim(9601, direct_profile(), ReachabilityMode::PublicDirect);
    assert_eq!(
        fp_direct_1, fp_direct_2,
        "direct replay must be bit-identical"
    );
    assert_eq!((ctrl_d1, pay_d1), (ctrl_d2, pay_d2));

    let (fp_tor_1, ctrl_t1, pay_t1) =
        run_multipage_pull_sim(9602, tor_profile(), ReachabilityMode::TorEnabled);
    let (fp_tor_2, ctrl_t2, pay_t2) =
        run_multipage_pull_sim(9602, tor_profile(), ReachabilityMode::TorEnabled);
    assert_eq!(fp_tor_1, fp_tor_2, "Tor replay must be bit-identical");
    assert_eq!((ctrl_t1, pay_t1), (ctrl_t2, pay_t2));
}

// ===========================================================================
// 2. Zero duplicate wire transfer of shared DAG-diamond objects
// ===========================================================================

#[test]
fn overlapping_shards_transfer_shared_dag_diamond_zero_times_on_second_pull() {
    let profile = direct_profile();
    let mut sim = Simulator::new(SimConfig::new(9610).with_default_network_profile(profile));
    let peers = vec![HostId::new(0).to_peer_id(), HostId::new(1).to_peer_id()];

    let (_h0_id, h0) = wire_host(
        &mut sim,
        "publisher",
        16 * 1024 * 1024,
        profile,
        ReachabilityMode::PublicDirect,
        peers.clone(),
        None,
        None,
    );
    let (h1_id, h1) = wire_host(
        &mut sim,
        "helper",
        16 * 1024 * 1024,
        profile,
        ReachabilityMode::PublicDirect,
        peers,
        None,
        None,
    );

    // Construct a Merkle DAG with a large 16 KiB shared diamond subtree:
    //   R -> {B_left, B_right}
    //   B_left  -> {L_left, D_branch}
    //   B_right -> {L_right, D_branch}
    //   D_branch -> {D_leaf_a (8 KiB), D_leaf_b (8 KiB)}
    let d_leaf_a = encode_obj(&[], &[0xAA; 8192]);
    let d_leaf_b = encode_obj(&[], &[0xBB; 8192]);
    let d_branch = encode_obj(
        &[d_leaf_a.cid().clone(), d_leaf_b.cid().clone()],
        b"shared-diamond-branch",
    );
    let l_left = encode_obj(&[], &[0x11; 1024]);
    let l_right = encode_obj(&[], &[0x22; 1024]);
    let b_left = encode_obj(
        &[l_left.cid().clone(), d_branch.cid().clone()],
        b"left-branch",
    );
    let b_right = encode_obj(
        &[l_right.cid().clone(), d_branch.cid().clone()],
        b"right-branch",
    );
    let root = encode_obj(
        &[b_left.cid().clone(), b_right.cid().clone()],
        b"edition-root",
    );

    let s_top = build_cut(
        vec![root.cid().clone()],
        vec![b_left.cid().clone(), b_right.cid().clone()],
        &[&root],
    );
    let s_left = build_cut(
        vec![b_left.cid().clone()],
        vec![],
        &[&b_left, &l_left, &d_branch, &d_leaf_a, &d_leaf_b],
    );
    let s_right = build_cut(
        vec![b_right.cid().clone()],
        vec![],
        &[&b_right, &l_right, &d_branch, &d_leaf_a, &d_leaf_b],
    );

    // Header-only ADR 0014 edition coverage passes across the 3 cuts!
    let cov = verify_edition_coverage(
        root.cid(),
        [
            s_top.descriptor(),
            s_left.descriptor(),
            s_right.descriptor(),
        ],
    )
    .expect("3-shard cut must cover edition root");
    assert_eq!(cov.shard_count, 3);

    seed_shard_on_host(&mut sim, &h0, &[&root], &s_top);
    seed_shard_on_host(
        &mut sim,
        &h0,
        &[&b_left, &l_left, &d_branch, &d_leaf_a, &d_leaf_b],
        &s_left,
    );
    seed_shard_on_host(
        &mut sim,
        &h0,
        &[&b_right, &l_right, &d_branch, &d_leaf_a, &d_leaf_b],
        &s_right,
    );

    // Step 1: H1 pulls S_left over bare-ShardId wire ops.
    let h1_a = Arc::clone(&h1);
    let s_left_id = s_left.shard_id().clone();
    let out_left = sim
        .block_on(async move {
            h1_a.pull_shard_from_peers(
                &s_left_id,
                vec![HostId::new(0).to_peer_id()],
                &ShardAdmissionOptions::new(),
            )
            .await
        })
        .unwrap()
        .expect("pull S_left");
    assert_eq!(out_left.fetched_missing_objects.len(), 5);
    assert!(out_left.deduplicated_objects.is_empty());

    let rx_before_right = sim
        .host_network_telemetry(h1_id)
        .unwrap()
        .per_operation
        .get(&OP_GET_SHARD_OBJECTS)
        .map_or(0, |t| t.rx_bytes);

    // Step 2: H1 pulls overlapping S_right!
    let h1_b = Arc::clone(&h1);
    let s_right_id = s_right.shard_id().clone();
    let out_right = sim
        .block_on(async move {
            h1_b.pull_shard_from_peers(
                &s_right_id,
                vec![HostId::new(0).to_peer_id()],
                &ShardAdmissionOptions::new(),
            )
            .await
        })
        .unwrap()
        .expect("pull S_right");

    // All 3 shared diamond objects MUST be deduplicated and NEVER fetched!
    assert_eq!(out_right.deduplicated_objects.len(), 3);
    assert!(out_right.deduplicated_objects.contains(d_branch.cid()));
    assert!(out_right.deduplicated_objects.contains(d_leaf_a.cid()));
    assert!(out_right.deduplicated_objects.contains(d_leaf_b.cid()));
    assert_eq!(out_right.fetched_missing_objects.len(), 2);
    assert!(out_right.fetched_missing_objects.contains(b_right.cid()));
    assert!(out_right.fetched_missing_objects.contains(l_right.cid()));

    // Exact simulated wire-byte proof: OP_GET_SHARD_OBJECTS rx_bytes delta
    // equals strictly the exact framed bytes of B_right + L_right — ZERO bytes
    // transferred for the 16 KiB+ shared diamond!
    let rx_after_right = sim
        .host_network_telemetry(h1_id)
        .unwrap()
        .per_operation
        .get(&OP_GET_SHARD_OBJECTS)
        .map_or(0, |t| t.rx_bytes);
    let expected_right_stream_rx =
        (encode_shard_object_stream_frame(b_right.cid(), b_right.raw_bytes()).len()
            + encode_shard_object_stream_frame(l_right.cid(), l_right.raw_bytes()).len())
            as u64;
    assert_eq!(
        rx_after_right - rx_before_right,
        expected_right_stream_rx,
        "shared diamond objects must incur literally zero duplicate wire bytes"
    );
    assert_eq!(
        out_right.accepted_object_delta_bytes,
        (b_right.raw_bytes().len() + l_right.raw_bytes().len()) as u64
    );
}

// ===========================================================================
// 3. Post-departure full-copy shard recovery, crash safety & replay
// ===========================================================================

fn run_post_departure_shard_recovery_sim(seed: u64) -> TraceFingerprint {
    let profile = direct_profile();
    let mut sim = Simulator::new(SimConfig::new(seed).with_default_network_profile(profile));
    let peers: Vec<PeerId> = (0u64..4).map(|i| HostId::new(i).to_peer_id()).collect();

    // Build shared-diamond DAG cut into S_top, S_left, S_right.
    let shared_leaf = encode_obj(&[], &[0xCC; 4096]);
    let l1 = encode_obj(&[], &[0x11; 1024]);
    let l2 = encode_obj(&[], &[0x22; 1024]);
    let b1 = encode_obj(&[l1.cid().clone(), shared_leaf.cid().clone()], b"b1");
    let b2 = encode_obj(&[l2.cid().clone(), shared_leaf.cid().clone()], b"b2");
    let root = encode_obj(&[b1.cid().clone(), b2.cid().clone()], b"root");

    let s_top = build_cut(
        vec![root.cid().clone()],
        vec![b1.cid().clone(), b2.cid().clone()],
        &[&root],
    );
    let s_left = build_cut(vec![b1.cid().clone()], vec![], &[&b1, &l1, &shared_leaf]);
    let s_right = build_cut(vec![b2.cid().clone()], vec![], &[&b2, &l2, &shared_leaf]);
    let cut_ids = vec![
        s_top.shard_id().clone(),
        s_left.shard_id().clone(),
        s_right.shard_id().clone(),
    ];

    let mut hosts = Vec::new();
    for i in 0u64..4 {
        let srep = ShardReplicationConfig::new()
            .with_k_target(3)
            .with_reconcile_interval(DurationNs::from_millis(800))
            .with_initial_jitter_max(DurationNs::from_millis(200))
            .with_wake_jitter_max(DurationNs::from_millis(100))
            .with_tracked_shards(cut_ids.clone())
            .with_discover_shards_from_peers(true)
            .with_accept_announced_shards(true);
        let entry = wire_host(
            &mut sim,
            &format!("host-{i}"),
            16 * 1024 * 1024,
            profile,
            ReachabilityMode::PublicDirect,
            peers.clone(),
            Some(srep),
            None,
        );
        hosts.push(entry);
    }

    // Pin an unrelated object on every host to verify pinned_eviction_count == 0.
    let pinned = encode_obj(&[], b"immutable-pinned-object");
    for (_, host) in &hosts {
        let h = Arc::clone(host);
        let pcid = pinned.cid().clone();
        let praw = Arc::<[u8]>::from(pinned.raw_bytes());
        sim.block_on(async move {
            h.store().put_object(&pcid, praw).await.unwrap();
            h.store().pin_object(&pcid).await.unwrap();
            h.store().flush().await.unwrap();
        })
        .unwrap();
    }

    // Seed all 3 shard cuts on H0 and start all 4 hosts.
    seed_shard_on_host(&mut sim, &hosts[0].1, &[&root], &s_top);
    seed_shard_on_host(&mut sim, &hosts[0].1, &[&b1, &l1, &shared_leaf], &s_left);
    seed_shard_on_host(&mut sim, &hosts[0].1, &[&b2, &l2, &shared_leaf], &s_right);

    for (_, host) in &hosts {
        host.start().expect("start host");
    }

    // Broadcast advisory OP_ANNOUNCE_SHARD from H0 for S_top to kick off wakeup.
    let h0_ann = Arc::clone(&hosts[0].1);
    let top_id = s_top.shard_id().clone();
    let ann_res = sim
        .block_on(async move { h0_ann.announce_shard(&top_id).await })
        .unwrap()
        .expect("announce_shard");
    assert_eq!(ann_res.peers_accepted, 3);

    // Let cluster converge to k_target = 3 durable complete replicas per shard.
    sim.run_for(DurationNs::from_secs(6)).expect("converge");

    for sid in &cut_ids {
        let replicas = count_durable_shard_replicas(&mut sim, &hosts, sid);
        assert!(
            replicas >= 3,
            "shard {sid} must reach k_target=3 before departure (found {replicas})"
        );
    }

    // Pick a non-H0 host that holds at least one shard replica and permanently
    // depart it!
    let departed_idx = (1..4)
        .find(|&idx| {
            let h = Arc::clone(&hosts[idx].1);
            let sid = s_left.shard_id().clone();
            sim.block_on(async move { h.is_shard_durably_retained(&sid).await })
                .unwrap()
                .unwrap()
        })
        .expect("at least one non-H0 holder exists");
    let departed_host_id = hosts[departed_idx].0;
    hosts[departed_idx].1.shutdown();
    sim.depart_host(departed_host_id).expect("depart_host");

    // Advance virtual clock so surviving hosts detect < k_target replicas and
    // repair every shard back to k_target = 3 across the 3 surviving hosts!
    sim.run_for(DurationNs::from_secs(8))
        .expect("post-departure repair");

    for sid in &cut_ids {
        let replicas = count_durable_shard_replicas(&mut sim, &hosts, sid);
        assert_eq!(
            replicas, 3,
            "shard {sid} must recover to k_target=3 across all 3 surviving hosts"
        );
    }

    // Verify safety invariants on every surviving host: budget <= 100% and
    // pinned objects untouched!
    for (idx, (hid, host)) in hosts.iter().enumerate() {
        if idx == departed_idx {
            continue;
        }
        let store = sim.host_store(*hid).unwrap();
        let h = Arc::clone(host);
        let pcid = pinned.cid().clone();
        sim.block_on(async move {
            let usage = store.storage_usage().await.unwrap();
            assert!(usage.durable_bytes() <= usage.budget_bytes);
            assert!(usage.live_bytes() <= usage.budget_bytes);
            assert!(store.contains_object(&pcid).await.unwrap());
            assert!(store.is_pinned(&pcid).await.unwrap());
            assert!(h.shard_replication_stats().passes_completed > 0);
        })
        .unwrap();
        host.shutdown();
    }

    sim.trace_fingerprint()
}

#[test]
fn post_departure_full_copy_shard_recovery_is_deterministic() {
    let fp1 = run_post_departure_shard_recovery_sim(9620);
    let fp2 = run_post_departure_shard_recovery_sim(9620);
    assert_eq!(
        fp1, fp2,
        "post-departure shard recovery must replay bit-identically"
    );
}

// ===========================================================================
// 4. Safe release of one overlapping shard keeps overlapping replica intact
// ===========================================================================

#[test]
fn releasing_one_overlapping_shard_keeps_shared_diamond_and_repairs_cluster() {
    let profile = direct_profile();
    let mut sim = Simulator::new(SimConfig::new(9630).with_default_network_profile(profile));
    let peers: Vec<PeerId> = (0u64..4).map(|i| HostId::new(i).to_peer_id()).collect();

    let diamond = encode_obj(&[], &[0xDD; 8192]);
    let left_only = encode_obj(&[], &[0x11; 2048]);
    let right_only = encode_obj(&[], &[0x22; 2048]);
    let b_left = encode_obj(
        &[left_only.cid().clone(), diamond.cid().clone()],
        b"left-entry",
    );
    let b_right = encode_obj(
        &[right_only.cid().clone(), diamond.cid().clone()],
        b"right-entry",
    );

    let s_left = build_cut(
        vec![b_left.cid().clone()],
        vec![],
        &[&b_left, &left_only, &diamond],
    );
    let s_right = build_cut(
        vec![b_right.cid().clone()],
        vec![],
        &[&b_right, &right_only, &diamond],
    );

    // Cluster of 4 hosts with k_target = 2:
    // H0 seeds S_left & S_right; H1 pulls both S_left & S_right (k = 2 met on {H0, H1}).
    // H2 tracks S_left & S_right (waits while k = 2 is satisfied).
    // H3 is a fresh reader/puller that will pull S_right directly from H1 AFTER H1 releases S_left!
    let make_srep = |tracked: Vec<ShardId>| {
        ShardReplicationConfig::new()
            .with_k_target(2)
            .with_reconcile_interval(DurationNs::from_millis(600))
            .with_initial_jitter_max(DurationNs::from_millis(50))
            .with_wake_jitter_max(DurationNs::from_millis(50))
            .with_tracked_shards(tracked)
            .with_discover_shards_from_peers(true)
            .with_accept_announced_shards(true)
    };

    let (_h0_id, h0) = wire_host(
        &mut sim,
        "h0",
        16 * 1024 * 1024,
        profile,
        ReachabilityMode::PublicDirect,
        peers.clone(),
        Some(make_srep(vec![
            s_left.shard_id().clone(),
            s_right.shard_id().clone(),
        ])),
        None,
    );
    let (h1_id, h1) = wire_host(
        &mut sim,
        "h1",
        16 * 1024 * 1024,
        profile,
        ReachabilityMode::PublicDirect,
        peers.clone(),
        Some(make_srep(vec![
            s_left.shard_id().clone(),
            s_right.shard_id().clone(),
        ])),
        None,
    );
    let (_h2_id, h2) = wire_host(
        &mut sim,
        "h2",
        16 * 1024 * 1024,
        profile,
        ReachabilityMode::PublicDirect,
        peers.clone(),
        Some(make_srep(vec![
            s_left.shard_id().clone(),
            s_right.shard_id().clone(),
        ])),
        None,
    );
    let (_h3_id, h3) = wire_host(
        &mut sim,
        "h3-fresh",
        16 * 1024 * 1024,
        profile,
        ReachabilityMode::PublicDirect,
        peers,
        None,
        None,
    );

    seed_shard_on_host(&mut sim, &h0, &[&b_left, &left_only, &diamond], &s_left);
    seed_shard_on_host(&mut sim, &h0, &[&b_right, &right_only, &diamond], &s_right);

    // Pull both overlapping shards explicitly onto H1 first.
    let h1_init = Arc::clone(&h1);
    let sl_id = s_left.shard_id().clone();
    let sr_id = s_right.shard_id().clone();
    sim.block_on(async move {
        h1_init
            .pull_shard_from_peers(
                &sl_id,
                vec![HostId::new(0).to_peer_id()],
                &ShardAdmissionOptions::new(),
            )
            .await
            .unwrap();
        h1_init
            .pull_shard_from_peers(
                &sr_id,
                vec![HostId::new(0).to_peer_id()],
                &ShardAdmissionOptions::new(),
            )
            .await
            .unwrap();
    })
    .unwrap();

    let h1_bytes_before = sim
        .block_on({
            let store = sim.host_store(h1_id).unwrap();
            async move { store.storage_usage().await.unwrap().durable_bytes() }
        })
        .unwrap();

    // H1 releases S_left while keeping overlapping S_right!
    let rel_outcome = sim
        .block_on({
            let h = Arc::clone(&h1);
            let sl = s_left.shard_id().clone();
            async move {
                h.release_shard_with_options(&sl, &ShardReleaseOptions::new())
                    .await
                    .unwrap()
            }
        })
        .unwrap();
    assert_eq!(rel_outcome.released_shards, vec![s_left.shard_id().clone()]);
    assert!(rel_outcome.deleted_objects.contains(b_left.cid()));
    assert!(rel_outcome.deleted_objects.contains(left_only.cid()));
    assert!(
        rel_outcome.preserved_objects.contains(diamond.cid()),
        "shared diamond must be preserved for surviving S_right"
    );

    let h1_bytes_after = sim
        .block_on({
            let store = sim.host_store(h1_id).unwrap();
            async move { store.storage_usage().await.unwrap().durable_bytes() }
        })
        .unwrap();
    assert!(
        h1_bytes_after < h1_bytes_before,
        "releasing S_left must reclaim S_left-exclusive object & metadata bytes"
    );

    // Fresh H3 queries H1 over peer wire: H1 advertises ONLY S_right (NOT S_left),
    // and H3 pulls S_right + reads shared diamond directly from H1!
    let h3_pull = Arc::clone(&h3);
    let sl = s_left.shard_id().clone();
    let sr = s_right.shard_id().clone();
    let diamond_cid = diamond.cid().clone();
    sim.block_on(async move {
        let h1_peer = HostId::new(1).to_peer_id();
        assert!(
            !h3_pull
                .peer_client()
                .has_shard(&h1_peer, &sl)
                .await
                .unwrap()
                .is_durable_complete_replica()
        );
        assert!(
            h3_pull
                .peer_client()
                .has_shard(&h1_peer, &sr)
                .await
                .unwrap()
                .is_durable_complete_replica()
        );
        assert_eq!(
            h3_pull.peer_client().list_shards(&h1_peer).await.unwrap(),
            vec![sr.clone()]
        );

        let out = h3_pull
            .pull_shard_from_peers(&sr, vec![h1_peer], &ShardAdmissionOptions::new())
            .await
            .expect("H3 pulls intact S_right from H1");
        assert!(out.flushed);
        let read = h3_pull
            .read_object(&ObjectRef::public(diamond_cid))
            .await
            .expect("diamond readable offline on H3");
        assert_eq!(read.entity_bytes(), &[0xDD; 8192]);
    })
    .unwrap();

    // Start background shard replication on H0, H1, H2:
    // - H1 MUST NOT re-admit its deliberately released S_left!
    // - H2 sees S_left now has only 1 replica (on H0) < k_target=2 and repairs S_left!
    h0.start().unwrap();
    h1.start().unwrap();
    h2.start().unwrap();
    sim.run_for(DurationNs::from_secs(4)).unwrap();

    let h1_retained_left = sim
        .block_on({
            let h = Arc::clone(&h1);
            let sl = s_left.shard_id().clone();
            async move { h.is_shard_durably_retained(&sl).await.unwrap() }
        })
        .unwrap();
    let h1_retained_right = sim
        .block_on({
            let h = Arc::clone(&h1);
            let sr = s_right.shard_id().clone();
            async move { h.is_shard_durably_retained(&sr).await.unwrap() }
        })
        .unwrap();
    let h2_retained_left = sim
        .block_on({
            let h = Arc::clone(&h2);
            let sl = s_left.shard_id().clone();
            async move { h.is_shard_durably_retained(&sl).await.unwrap() }
        })
        .unwrap();

    assert!(
        !h1_retained_left,
        "H1 must stay suppressed from re-admitting S_left"
    );
    assert!(h1_retained_right, "H1's overlapping S_right remains intact");
    assert!(h2_retained_left, "H2 must repair S_left back to k_target=2");

    h0.shutdown();
    h1.shutdown();
    h2.shutdown();
    h3.shutdown();
}

// ===========================================================================
// 5. Whole-DAG Stage 2 default remains untouched with zero shard wire ops
// ===========================================================================

#[test]
fn whole_dag_stage2_default_emits_zero_shard_wire_operations_in_sim() {
    let profile = direct_profile();
    let mut sim = Simulator::new(SimConfig::new(9640).with_default_network_profile(profile));
    let peers: Vec<PeerId> = (0u64..3).map(|i| HostId::new(i).to_peer_id()).collect();

    let mut hosts = Vec::new();
    for i in 0u64..3 {
        let rep = ReplicationConfig::new()
            .with_k_target(3)
            .with_reconcile_interval(DurationNs::from_millis(500))
            .with_initial_jitter_max(DurationNs::from_millis(50))
            .with_wake_jitter_max(DurationNs::from_millis(50));
        let entry = wire_host(
            &mut sim,
            &format!("dag-host-{i}"),
            8 * 1024 * 1024,
            profile,
            ReachabilityMode::PublicDirect,
            peers.clone(),
            None, // default: shard_replication = None
            Some(rep),
        );
        assert!(entry.1.config().shard_replication.is_none());
        hosts.push(entry);
    }

    let leaf = encode_obj(&[], b"stage2-default-leaf");
    let root = encode_obj(&[leaf.cid().clone()], b"stage2-default-root");
    let root_cid = root.cid().clone();
    sim.block_on({
        let h0 = Arc::clone(&hosts[0].1);
        let root_ref = ObjectRef::public(root_cid.clone());
        async move {
            h0.publish_dag([leaf, root], root_ref, &PublishOptions::new())
                .await
                .unwrap();
        }
    })
    .unwrap();

    for (_, h) in &hosts {
        h.start().unwrap();
    }
    sim.run_for(DurationNs::from_secs(4)).unwrap();

    for (hid, host) in &hosts {
        let cid = root_cid.clone();
        let h = Arc::clone(host);
        assert!(
            sim.block_on(async move { h.store().is_object_durable(&cid).await.unwrap() })
                .unwrap()
        );
        let tel = sim.host_network_telemetry(*hid).unwrap();
        for op in tel.per_operation.keys() {
            assert!(
                op != &OP_HAS_SHARD
                    && op != &OP_LIST_SHARDS
                    && op != &OP_ANNOUNCE_SHARD
                    && op != &OP_GET_SHARD_DESCRIPTOR
                    && op != &OP_GET_MANIFEST_PAGE
                    && op != &OP_GET_SHARD_OBJECTS,
                "default Stage 2 whole-DAG host must never emit shard op {op}"
            );
        }
        host.shutdown();
    }
    let h1_tel = sim.host_network_telemetry(hosts[1].0).unwrap();
    assert!(h1_tel.per_operation.contains_key(&OP_GET_OBJECT));
}

#[test]
fn abrupt_crash_preserves_flushed_shard_advertisement_and_drops_unflushed_volatile_shard() {
    use collective_host::{
        RetainedShardKind, RetainedShardRecord, SHARD_DESCRIPTORS_NAMESPACE,
        SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_RETENTION_NAMESPACE,
    };

    let profile = direct_profile();
    let mut sim = Simulator::new(SimConfig::new(9650).with_default_network_profile(profile));
    let peers = vec![HostId::new(0).to_peer_id(), HostId::new(1).to_peer_id()];

    let (h0_id, h0) = wire_host(
        &mut sim,
        "crash-host",
        16 * 1024 * 1024,
        profile,
        ReachabilityMode::PublicDirect,
        peers.clone(),
        None,
        None,
    );
    let (_h1_id, h1) = wire_host(
        &mut sim,
        "observer",
        16 * 1024 * 1024,
        profile,
        ReachabilityMode::PublicDirect,
        peers.clone(),
        None,
        None,
    );

    let obj_durable = encode_obj(&[], b"flushed-durable-shard");
    let shard_durable = build_cut(vec![obj_durable.cid().clone()], vec![], &[&obj_durable]);
    let obj_volatile = encode_obj(&[], b"unflushed-volatile-shard");
    let shard_volatile = build_cut(vec![obj_volatile.cid().clone()], vec![], &[&obj_volatile]);

    seed_shard_on_host(&mut sim, &h0, &[&obj_durable], &shard_durable);

    // Stage shard_volatile in volatile SimLocalStore memory WITHOUT flushing.
    let h0_stage = Arc::clone(&h0);
    let ov_cid = obj_volatile.cid().clone();
    let ov_raw = Arc::<[u8]>::from(obj_volatile.raw_bytes());
    let sv = shard_volatile.clone();
    sim.block_on(async move {
        h0_stage.store().put_object(&ov_cid, ov_raw).await.unwrap();
        h0_stage
            .store()
            .put_metadata(
                &SHARD_DESCRIPTORS_NAMESPACE,
                sv.shard_id().as_canonical_bytes(),
                Arc::from(sv.descriptor_bytes()),
            )
            .await
            .unwrap();
        for (page_cid, page_bytes) in sv.manifest().pages() {
            h0_stage
                .store()
                .put_metadata(
                    &SHARD_MANIFEST_PAGES_NAMESPACE,
                    page_cid.as_canonical_bytes(),
                    Arc::from(page_bytes.as_slice()),
                )
                .await
                .unwrap();
        }
        h0_stage
            .store()
            .put_metadata(
                &SHARD_RETENTION_NAMESPACE,
                sv.shard_id().as_canonical_bytes(),
                Arc::from(
                    RetainedShardRecord::new(RetainedShardKind::CompleteCopy)
                        .encode()
                        .as_slice(),
                ),
            )
            .await
            .unwrap();
    })
    .unwrap();

    // Before crash: H0 advertises ONLY shard_durable, NEVER shard_volatile.
    let h1_pre = Arc::clone(&h1);
    let sd_id = shard_durable.shard_id().clone();
    let sv_id = shard_volatile.shard_id().clone();
    sim.block_on(async move {
        let target = HostId::new(0).to_peer_id();
        assert_eq!(
            h1_pre.peer_client().list_shards(&target).await.unwrap(),
            vec![sd_id]
        );
        assert!(
            !h1_pre
                .peer_client()
                .has_shard(&target, &sv_id)
                .await
                .unwrap()
                .is_durable_complete_replica()
        );
    })
    .unwrap();

    // Abrupt crash & restart H0: re-register a fresh Host over the restarted
    // crash-consistent SimLocalStore!
    h0.shutdown();
    let restarted_ctx = sim.crash_and_restart_host(h0_id).expect("crash & restart");
    let h0_restarted = Arc::new(Host::new(
        CoreHostConfig::new(restarted_ctx.peer_id().clone()).with_known_peers(peers),
        HostCapabilities::new(
            restarted_ctx.clock_arc(),
            restarted_ctx.rng_source_arc(),
            restarted_ctx.tasks().child_group(),
            restarted_ctx.transport_arc(),
            restarted_ctx.store_arc(),
        ),
    ));
    assert!(restarted_ctx.register_handler(h0_restarted.peer_handler()));

    // After restart: shard_durable is still durably advertised and pullable,
    // while volatile shard_volatile vanished cleanly!
    let h1_post = Arc::clone(&h1);
    let sd_id = shard_durable.shard_id().clone();
    let sv_id = shard_volatile.shard_id().clone();
    sim.block_on(async move {
        let target = HostId::new(0).to_peer_id();
        assert_eq!(
            h1_post.peer_client().list_shards(&target).await.unwrap(),
            vec![sd_id.clone()]
        );
        assert!(
            !h1_post
                .peer_client()
                .has_shard(&target, &sv_id)
                .await
                .unwrap()
                .is_durable_complete_replica()
        );
        let out = h1_post
            .pull_shard_from_peers(&sd_id, vec![target], &ShardAdmissionOptions::new())
            .await
            .expect("pull durable shard after server crash-restart");
        assert!(out.flushed);
    })
    .unwrap();

    h0_restarted.shutdown();
    h1.shutdown();
}
