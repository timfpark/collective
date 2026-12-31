//! Blind replication, convergence, and recovery under peer and storage faults.

use std::collections::BTreeSet;
use std::sync::Arc;

use collective_host::{
    CachePolicy, DraftAccessGrantResolver, Host, HostCapabilities, HostConfig, OP_ANNOUNCE_ROOT,
    OP_GET_OBJECT, OP_HAS_OBJECT, OP_LIST_ROOTS, ObjectEncryption, PeerOrder, PublishOptions,
    ReplicationConfig, is_control_operation,
};
use collective_object::{
    Cid, CompressionCodec, EncodedObject, FormatPolicy, ObjectBounds, ObjectKey,
    canonical_links_from_refs,
};
use collective_runtime::{
    ChaCha20RngSource, Clock, DurationNs, ManualClock, TaskGroup, TaskSpawner,
};
use collective_storage::{CompletenessStatus, LocalStore, MemoryLocalStore};
use collective_transport::{Bytes, FaultAction, LoopbackPeerTransport, PeerId, PeerTransport};

use crate::harness::{
    TestCluster, TestSpawner, block_on_ready, decode_branch_refs, drive_clock_for,
    drive_clock_steps, encode_branch_payload, publish_test_dag,
};

#[test]
fn blind_replication_of_public_and_encrypted_dags_with_zero_keys_and_durable_flush() {
    let mut cluster = TestCluster::new();
    let pub_id = PeerId::from_static(b"publisher");
    let rep_id = PeerId::from_static(b"blind-replica");
    let reader_id = PeerId::from_static(b"authorized-reader");

    let (_, publisher, pub_store) = cluster.add_host(
        HostConfig::new(pub_id.clone()).with_replication(ReplicationConfig::new().with_k_target(2)),
        10,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Publish both a public DAG and an encrypted (ObjectRef::Keyed + AccessEnvelope) DAG.
    let public_dag = publish_test_dag(&publisher, ObjectEncryption::Public, None);
    let recipient_key = ObjectKey::from_array([0x77; 32]);
    let private_dag = publish_test_dag(
        &publisher,
        ObjectEncryption::Keyed,
        Some(recipient_key.clone()),
    );
    let private_env_cid = private_dag
        .envelope_cid
        .clone()
        .expect("private DAG has AccessEnvelope");

    // Replicating host receives ONLY bare CIDs (discovered via OP_LIST_ROOTS) and ZERO keys.
    let (_, replica, rep_store) = cluster.add_host(
        HostConfig::new(rep_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_reconcile_interval(DurationNs::from_secs(5))
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        20,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let report = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(report.roots_discovered, 2);
    assert_eq!(
        report.total_objects_pulled as usize,
        public_dag.all_cids.len() + private_dag.all_cids.len()
    );
    assert_eq!(report.flushes_completed, 2);
    assert!(!report.budget_exhausted);

    // Verify durable flushed copies survive a simulated abrupt crash on the replica!
    rep_store.simulate_crash();
    for cid in public_dag
        .all_cids
        .iter()
        .chain(private_dag.all_cids.iter())
    {
        assert!(
            rep_store.contains_durable_object(cid),
            "replicated object {cid} must be crash-durable after flush"
        );
    }
    assert_eq!(
        block_on_ready(replica.root_completeness(public_dag.root_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(replica.root_completeness(&private_env_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // Shut down and disconnect the original publisher so ONLY the blind replica serves.
    publisher.shutdown();
    cluster.transport.unregister_peer(&pub_id);
    drop(pub_store);

    // Authorized reader with the recipient key resolves the encrypted DAG strictly
    // from the blind replica (which never possessed any key!).
    let (_, reader, _) = cluster.add_host(
        HostConfig::new(reader_id)
            .with_known_peers([rep_id])
            .with_peer_order(PeerOrder::Configured),
        30,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let resolver = DraftAccessGrantResolver::new(recipient_key);
    let root_outcome =
        block_on_ready(reader.read_object_via_envelope(&private_env_cid, &resolver)).unwrap();
    let root_children = decode_branch_refs(root_outcome.entity_bytes());
    let book_ref = root_children
        .iter()
        .find(|r| r.cid() == private_dag.book_b_ref.cid())
        .expect("book ref in encrypted root");
    let book_outcome = block_on_ready(reader.read_object(book_ref)).unwrap();
    let book_children = decode_branch_refs(book_outcome.entity_bytes());
    let page_ref = book_children
        .iter()
        .find(|r| r.cid() == private_dag.page_p1_ref.cid())
        .expect("page ref in encrypted book");
    let page_outcome = block_on_ready(reader.read_object(page_ref)).unwrap();
    assert_eq!(page_outcome.entity_bytes(), b"Edition 1890 page P1");

    // Verify wire telemetry cleanly separates control-plane ops from OP_GET_OBJECT.
    let calls = cluster.transport.recorded_calls();
    assert!(calls.iter().any(|c| c.op == OP_GET_OBJECT));
    assert!(calls.iter().any(|c| c.op == OP_LIST_ROOTS));
    assert!(calls.iter().any(|c| c.op == OP_HAS_OBJECT));
    assert!(
        calls
            .iter()
            .all(|c| c.op == OP_GET_OBJECT || is_control_operation(&c.op))
    );
}

#[test]
fn periodic_convergence_to_k_target_and_recovery_after_peer_departure() {
    let mut cluster = TestCluster::new();
    let peer_ids: Vec<PeerId> = (0..5)
        .map(|i| PeerId::new(format!("branch-{i}").into_bytes()))
        .collect();

    for (idx, peer_id) in peer_ids.iter().enumerate() {
        let cfg = HostConfig::new(peer_id.clone())
            .with_known_peers(peer_ids.iter().cloned())
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_reconcile_interval(DurationNs::from_secs(10))
                    .with_initial_jitter_max(DurationNs::from_secs(10))
                    .with_wake_jitter_max(DurationNs::from_millis(250)),
            );
        cluster.add_host(
            cfg,
            100 + idx as u64,
            Arc::new(MemoryLocalStore::unlimited()),
        );
    }

    // Start all 5 hosts (spawning periodic background replication tasks).
    for (_, host, _) in &cluster.hosts {
        host.start().unwrap();
        assert_eq!(host.active_background_tasks(), 1);
    }

    // Branch 0 publishes a 6-object DAG; auto-tracked and discoverable.
    let dag = publish_test_dag(&cluster.hosts[0].1, ObjectEncryption::Public, None);
    assert_eq!(cluster.count_complete_durable_hosts(&dag.all_cids), 1);

    // Advance virtual clock across one full reconcile interval so staggered hosts run.
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(12));

    // Converged cleanly to EXACTLY k_target = 3 durable flushed copies (not 5!).
    assert_eq!(cluster.count_complete_durable_hosts(&dag.all_cids), 3);
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Simulate permanent departure of Branch 0 (the original publisher!).
    let departed_id = peer_ids[0].clone();
    cluster.hosts[0].1.shutdown();
    cluster.transport.unregister_peer(&departed_id);
    assert_eq!(cluster.hosts[0].1.active_background_tasks(), 0);

    // Surviving hosts currently hold only 2 durable copies.
    let surviving_complete = cluster.hosts[1..]
        .iter()
        .filter(|(_, _, s)| dag.all_cids.iter().all(|c| s.contains_durable_object(c)))
        .count();
    assert_eq!(surviving_complete, 2);

    // Advance clock through next reconciliation cycle -> surviving hosts repair back to k = 3!
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(15));

    let surviving_complete_after = cluster.hosts[1..]
        .iter()
        .filter(|(_, _, s)| dag.all_cids.iter().all(|c| s.contains_durable_object(c)))
        .count();
    assert_eq!(surviving_complete_after, 3);
    for cid in &dag.all_cids {
        let surviving_copies = cluster.hosts[1..]
            .iter()
            .filter(|(_, _, s)| s.contains_durable_object(cid))
            .count();
        assert_eq!(surviving_copies, 3);
    }

    // Simulate local bit-rot on one surviving replica -> next cycle self-repairs it!
    let victim_idx = cluster.hosts[1..]
        .iter()
        .position(|(_, _, s)| s.contains_durable_object(dag.page_p1_ref.cid()))
        .expect("at least one surviving replica")
        + 1;
    assert!(
        cluster.hosts[victim_idx]
            .2
            .corrupt_stored_object(dag.page_p1_ref.cid())
    );
    assert!(
        !block_on_ready(
            cluster.hosts[victim_idx]
                .1
                .root_completeness(dag.root_ref.cid())
        )
        .unwrap()
        .is_complete_copy()
    );

    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(15));

    assert_eq!(
        block_on_ready(
            cluster.hosts[victim_idx]
                .1
                .root_completeness(dag.root_ref.cid())
        )
        .unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(
            cluster.hosts[victim_idx]
                .2
                .get_object(dag.page_p1_ref.cid())
        )
        .unwrap()
        .len(),
        cluster.hosts[0]
            .2
            .get_durable_object(dag.page_p1_ref.cid())
            .unwrap()
            .len()
    );

    for (_, host, _) in &cluster.hosts {
        host.shutdown();
    }
}

#[test]
fn edit_propagation_pulls_only_missing_delta_objects_on_announce_and_list_roots() {
    let mut cluster = TestCluster::new();
    let peer_ids: Vec<PeerId> = (0..5)
        .map(|i| PeerId::new(format!("lib-{i}").into_bytes()))
        .collect();

    for (idx, peer_id) in peer_ids.iter().enumerate() {
        let cfg = HostConfig::new(peer_id.clone())
            .with_known_peers(peer_ids.iter().cloned())
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_reconcile_interval(DurationNs::from_secs(20))
                    .with_initial_jitter_max(DurationNs::from_secs(10))
                    .with_wake_jitter_max(DurationNs::from_millis(200)),
            );
        cluster.add_host(
            cfg,
            200 + idx as u64,
            Arc::new(MemoryLocalStore::unlimited()),
        );
    }

    for (_, host, _) in &cluster.hosts {
        host.start().unwrap();
    }

    // 1. Publish edition R1 and converge to k_target = 3 durable copies.
    let r1 = publish_test_dag(&cluster.hosts[0].1, ObjectEncryption::Public, None);
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(15));
    for cid in &r1.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Clear recorded wire calls right before publishing edit R2.
    cluster.wire.clear_calls();

    // 2. Edit ONE page (P1 -> P2), producing new B2 and R2 while reusing
    //    unchanged Q, A, and atlas_leaf (exact delta = 3 objects).
    let publisher = &cluster.hosts[0].1;
    let (p2_enc, p2_ref) = publisher
        .encode_object(
            &[],
            b"Edition 1891 page P2 (corrected)",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let b2_links = canonical_links_from_refs([&p2_ref, &r1.page_q_ref]);
    let b2_payload = encode_branch_payload(&[&p2_ref, &r1.page_q_ref]);
    let (b2_enc, b2_ref) = publisher
        .encode_object(
            &b2_links,
            &b2_payload,
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r2_links = canonical_links_from_refs([&r1.atlas_a_ref, &b2_ref]);
    let r2_payload = encode_branch_payload(&[&r1.atlas_a_ref, &b2_ref]);
    let (r2_enc, r2_ref) = publisher
        .encode_object(
            &r2_links,
            &r2_payload,
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    let delta_cids: BTreeSet<Cid> = BTreeSet::from([
        p2_ref.cid().clone(),
        b2_ref.cid().clone(),
        r2_ref.cid().clone(),
    ]);
    let reused_cids: BTreeSet<Cid> = BTreeSet::from([
        r1.page_q_ref.cid().clone(),
        r1.atlas_a_ref.cid().clone(),
        r1.atlas_leaf_ref.cid().clone(),
    ]);

    block_on_ready(publisher.publish_dag(
        [p2_enc, b2_enc, r2_enc],
        r2_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    // Announce R2 to online peers for prompt edit propagation.
    let announce = block_on_ready(publisher.announce_root(r2_ref.cid())).unwrap();
    assert_eq!(announce.peers_contacted, 4);
    assert_eq!(announce.peers_accepted, 4);
    assert_eq!(announce.peers_failed, 0);

    // Advance just 1 second (< 20s periodic interval!) — wakeups propagate R2 immediately!
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(1));

    // Every object of R2 (both delta and reused) now has >= k_target (3) durable copies.
    for cid in delta_cids.iter().chain(reused_cids.iter()) {
        assert_eq!(
            cluster.count_durable_copies(cid),
            3,
            "object {cid} in R2 must have 3 durable copies"
        );
    }

    // Verify ONLY the delta objects were ever fetched with OP_GET_OBJECT — zero
    // reused objects (Q, A, atlas_leaf) were re-transferred!
    let calls = cluster.wire.calls();
    assert!(calls.iter().any(|c| c.op == OP_ANNOUNCE_ROOT));
    let get_cids: Vec<Cid> = calls
        .iter()
        .filter(|c| c.op == OP_GET_OBJECT)
        .map(|c| {
            collective_host::decode_get_object_request(&c.payload)
                .unwrap()
                .into_cid()
        })
        .collect();
    assert!(!get_cids.is_empty());
    for fetched in &get_cids {
        assert!(
            !reused_cids.contains(fetched),
            "reused object {fetched} must not be re-fetched during edit propagation"
        );
        assert!(delta_cids.contains(fetched));
    }

    // Verify total objects pulled across all peers during R2 propagation equals
    // 2 * |Objects(R2) \ Objects(R1)| = 6 (2 new replicas * 3 delta objects).
    let total_r2_gets: usize = cluster.hosts[1..]
        .iter()
        .map(|(_, _, s)| {
            delta_cids
                .iter()
                .filter(|c| s.contains_durable_object(c))
                .count()
        })
        .sum();
    assert_eq!(total_r2_gets, 2 * delta_cids.len());

    // Now test discovery via OP_LIST_ROOTS (without OP_ANNOUNCE_ROOT) when a
    // brand-new edit R3 is published and only tracked locally.
    let (p3_enc, p3_ref) = publisher
        .encode_object(
            &[],
            b"Edition 1892 page P3",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(publisher.publish_dag(
        [p3_enc],
        p3_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(22));
    assert_eq!(cluster.count_durable_copies(p3_ref.cid()), 3);

    for (_, host, _) in &cluster.hosts {
        host.shutdown();
    }
}

#[test]
fn budget_enforcement_stops_gracefully_without_evicting_pinned_data() {
    let mut cluster = TestCluster::new();
    let pub_id = PeerId::from_static(b"pub");
    let tight_id = PeerId::from_static(b"tight-branch");

    let (_, publisher, _) = cluster.add_host(
        HostConfig::new(pub_id.clone()).with_replication(ReplicationConfig::new().with_k_target(2)),
        300,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let dag = publish_test_dag(&publisher, ObjectEncryption::Public, None);

    // Pre-create a pinned local object on tight-branch and set a budget that
    // fits the pinned object + pin metadata + room for only 1 small remote object.
    let tight_store = Arc::new(MemoryLocalStore::unlimited());
    let (_, tight_host, _) = cluster.add_host(
        HostConfig::new(tight_id)
            .with_known_peers([pub_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        301,
        Arc::clone(&tight_store),
    );

    let pinned = block_on_ready(tight_host.write_object(
        &[],
        b"local-history-pinned-archive-data",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ))
    .unwrap();
    let pinned_cid = pinned.object_ref.cid().clone();

    let usage_with_pin = tight_store.usage_snapshot();
    // Allow just enough extra bytes for the root object, NOT the full 6-object DAG.
    let root_bytes_len = cluster.hosts[0]
        .2
        .get_durable_object(dag.root_ref.cid())
        .unwrap()
        .len() as u64;
    let tight_budget = usage_with_pin.durable_bytes() + root_bytes_len + 10;
    tight_store.set_budget(tight_budget).unwrap();

    let report = block_on_ready(tight_host.reconcile_once()).unwrap();
    assert!(report.budget_exhausted);
    assert_eq!(report.total_objects_pulled, 1);
    assert_eq!(report.flushes_completed, 1);

    // Hard invariants: strictly within budget and pinned data untouched!
    let final_usage = tight_store.usage_snapshot();
    assert!(final_usage.is_within_budget());
    assert!(tight_store.contains_durable_object(&pinned_cid));
    assert!(block_on_ready(tight_store.is_pinned(&pinned_cid)).unwrap());
    assert_eq!(
        block_on_ready(tight_store.get_object(&pinned_cid))
            .unwrap()
            .len(),
        pinned.bytes_written as usize
    );

    // A second pass with zero-fitting budget stays graceful without panicking or evicting.
    let report2 = block_on_ready(tight_host.reconcile_once()).unwrap();
    assert!(report2.budget_exhausted);
    assert_eq!(report2.total_objects_pulled, 0);
    assert!(tight_store.contains_durable_object(&pinned_cid));
    assert!(tight_store.usage_snapshot().is_within_budget());
    assert!(tight_host.replication_stats().budget_exhaustions >= 2);
}

#[test]
fn corrupt_byte_rejection_during_repair_quarantines_hostile_peer_and_fails_over() {
    let mut cluster = TestCluster::new();
    let hostile_id = PeerId::from_static(b"hostile");
    let honest_id = PeerId::from_static(b"honest");
    let repair_id = PeerId::from_static(b"repairer");

    let (_, honest, honest_store) = cluster.add_host(
        HostConfig::new(honest_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(3)),
        400,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let dag = publish_test_dag(&honest, ObjectEncryption::Public, None);

    // Seed hostile peer with valid copies so it reports OP_HAS_OBJECT = true,
    // then inject corrupt-byte response on OP_GET_OBJECT.
    let hostile_store = Arc::new(MemoryLocalStore::unlimited());
    for cid in &dag.all_cids {
        let raw = honest_store.get_durable_object(cid).unwrap();
        block_on_ready(hostile_store.put_object(cid, raw)).unwrap();
    }
    block_on_ready(hostile_store.flush()).unwrap();
    let (_, hostile, _) = cluster.add_host(
        HostConfig::new(hostile_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(3)),
        401,
        hostile_store,
    );
    hostile.track_root(dag.root_ref.cid().clone());

    let mut tampered = honest_store
        .get_durable_object(dag.root_ref.cid())
        .unwrap()
        .to_vec();
    tampered[0] ^= 0xFF;
    let tampered_cid = Cid::from_draft_sha256(&tampered);
    cluster.transport.set_persistent_fault(
        Some(hostile_id.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::ReturnBytes(Bytes::from(tampered)),
    );

    // Repairer tries hostile FIRST (Configured order), rejects tampered bytes,
    // quarantines hostile for the rest of the pass, and fails over to honest!
    let (_, repairer, repair_store) = cluster.add_host(
        HostConfig::new(repair_id)
            .with_known_peers([hostile_id.clone(), honest_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        402,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let report = block_on_ready(repairer.reconcile_once()).unwrap();
    assert_eq!(report.total_corrupt_rejections, 1);
    assert_eq!(report.total_objects_pulled as usize, dag.all_cids.len());
    assert_eq!(report.flushes_completed, 1);

    // Tampered bytes NEVER entered LocalStore; all 6 verified objects are durable.
    assert!(!repair_store.contains_durable_object(&tampered_cid));
    assert!(!block_on_ready(repair_store.contains_object(&tampered_cid)).unwrap());
    for cid in &dag.all_cids {
        assert!(repair_store.contains_durable_object(cid));
    }

    // Hostile was quarantined after the first IntegrityMismatch (only 1 GET sent to hostile).
    let hostile_gets = cluster
        .transport
        .recorded_calls()
        .into_iter()
        .filter(|c| c.peer == hostile_id && c.op == OP_GET_OBJECT)
        .count();
    assert_eq!(hostile_gets, 1);
}

#[test]
fn unknown_envelope_version_refuses_to_claim_complete_copy_without_peer_penalty() {
    let mut cluster = TestCluster::new();
    let holder_id = PeerId::from_static(b"holder");
    let rep_id = PeerId::from_static(b"replica");

    let holder_store = Arc::new(MemoryLocalStore::unlimited());
    let (_, holder, _) = cluster.add_host(
        HostConfig::new(holder_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        500,
        Arc::clone(&holder_store),
    );

    // Intact CID-verified object with unfamiliar envelope version 0x82.
    let unknown_raw: Vec<u8> = vec![0x82, 0x00, 0xDE, 0xAD, 0xBE, 0xEF];
    let unknown_cid = Cid::from_draft_sha256(&unknown_raw);
    block_on_ready(holder_store.put_object(&unknown_cid, Arc::from(unknown_raw.as_slice())))
        .unwrap();

    // Valid root linking to both a normal leaf and the unknown-version child.
    let (leaf_enc, leaf_ref) = holder
        .encode_object(
            &[],
            b"normal-sibling-leaf",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let mut root_links = vec![leaf_ref.cid().clone(), unknown_cid.clone()];
    root_links.sort();
    let root_enc: EncodedObject = collective_object::encode_object(
        &root_links,
        b"root-with-unknown-child",
        CompressionCodec::NONE,
        collective_object::WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let root_cid = root_enc.cid().clone();

    block_on_ready(holder_store.put_object(leaf_enc.cid(), Arc::from(leaf_enc.raw_bytes())))
        .unwrap();
    block_on_ready(holder_store.put_object(&root_cid, Arc::from(root_enc.raw_bytes()))).unwrap();
    block_on_ready(holder_store.flush()).unwrap();
    holder.track_root(root_cid.clone());

    // Holder itself MUST refuse to claim CompleteCopy (ADR 0003).
    assert_eq!(
        block_on_ready(holder.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::UnknownChildren {
            at: unknown_cid.clone(),
        }
    );

    let (_, replica, rep_store) = cluster.add_host(
        HostConfig::new(rep_id)
            .with_known_peers([holder_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        501,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let report = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(report.total_corrupt_rejections, 0);
    assert_eq!(report.roots.len(), 1);
    let root_rep = &report.roots[0];
    assert_eq!(root_rep.unknown_envelope_cids, vec![unknown_cid.clone()]);
    assert!(!root_rep.local_status.is_complete_copy());
    // Valid root and valid sibling leaf were still replicated & flushed cleanly!
    assert!(rep_store.contains_durable_object(&root_cid));
    assert!(rep_store.contains_durable_object(leaf_ref.cid()));
    assert!(
        !block_on_ready(replica.root_completeness(&root_cid))
            .unwrap()
            .is_complete_copy()
    );
    assert_eq!(replica.replication_stats().unknown_envelope_encounters, 1);
}

#[test]
fn volunteered_root_replicates_beyond_k_target_and_partial_root_holder_repairs_children() {
    let mut cluster = TestCluster::new();
    let h0_id = PeerId::from_static(b"h0");
    let h1_id = PeerId::from_static(b"h1");
    let root_only_id = PeerId::from_static(b"h2-root-only");
    let repair_id = PeerId::from_static(b"h3-repair");
    let volunteer_id = PeerId::from_static(b"h4-volunteer");

    let (_, h0, h0_store) = cluster.add_host(
        HostConfig::new(h0_id.clone()),
        600,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let dag = publish_test_dag(&h0, ObjectEncryption::Public, None);
    h0.track_root(dag.root_ref.cid().clone());

    // h1 also holds a complete durable copy (2 complete copies).
    let h1_store = Arc::new(MemoryLocalStore::unlimited());
    for cid in &dag.all_cids {
        let raw = h0_store.get_durable_object(cid).unwrap();
        block_on_ready(h1_store.put_object(cid, raw)).unwrap();
    }
    block_on_ready(h1_store.flush()).unwrap();
    let (_, h1, _) = cluster.add_host(HostConfig::new(h1_id.clone()), 601, h1_store);
    h1.track_root(dag.root_ref.cid().clone());

    // h2 holds ONLY the root object (RootOnly partial cache) -> present=true, complete=false!
    let h2_store = Arc::new(MemoryLocalStore::unlimited());
    let root_raw = h0_store.get_durable_object(dag.root_ref.cid()).unwrap();
    block_on_ready(h2_store.put_object(dag.root_ref.cid(), root_raw)).unwrap();
    block_on_ready(h2_store.flush()).unwrap();
    let (_, _, _) = cluster.add_host(HostConfig::new(root_only_id.clone()), 602, h2_store);

    // h3 repairs with k_target = 3: even though 3 peers hold root_cid itself,
    // only 2 hold complete copies, so h3 inspects root links and repairs every
    // under-replicated child (5 children) without over-replicating root_cid!
    let (_, h3, h3_store) = cluster.add_host(
        HostConfig::new(repair_id.clone())
            .with_known_peers([h0_id.clone(), h1_id.clone(), root_only_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_tracked_roots([dag.root_ref.cid().clone()]),
            ),
        603,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let rep_h3 = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3.total_objects_pulled, (dag.all_cids.len() - 1) as u64);
    assert_eq!(rep_h3.flushes_completed, 1);
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Second pass on h3 revalidates local and remote descendants without pulling
    // any objects or over-replicating root_cid.
    let rep_h3_second = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_second.total_objects_pulled, 0);
    assert_eq!(rep_h3_second.flushes_completed, 0);
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));

    // Corrupt one of h3's locally stored children while leaving h0, h1, and h2
    // online and reachable: h3 lacks root_cid locally, yet revalidation catches
    // the corrupted child and repairs it back to k_target = 3 durable copies!
    let corrupted_child = dag.page_p1_ref.cid().clone();
    assert!(h3_store.corrupt_stored_object(&corrupted_child));
    assert_eq!(cluster.count_durable_copies(&corrupted_child), 2);
    let rep_h3_corrupt = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_corrupt.total_objects_pulled, 1);
    assert_eq!(rep_h3_corrupt.flushes_completed, 1);
    assert!(block_on_ready(h3_store.is_object_durable(&corrupted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Exactly-full split-holder repair: pin an unrelated local object on h3,
    // clamp h3's budget to its exact current live byte count (available_bytes() == 0,
    // no volatile objects), and corrupt a stored child while h3 still lacks
    // root_cid. Revalidation must traverse root_cid's links in memory without
    // storing root_cid and repair the corrupted child in-place without
    // increasing usage or evicting pinned data!
    let pinned_local = block_on_ready(h3.write_object(
        &[],
        b"h3-pinned-local-archive",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ))
    .unwrap();
    let pinned_local_cid = pinned_local.object_ref.cid().clone();
    let exact_full_usage = h3_store.usage_snapshot();
    assert!(!exact_full_usage.has_unflushed_changes);
    h3_store.set_budget(exact_full_usage.live_bytes()).unwrap();
    assert_eq!(h3_store.usage_snapshot().available_bytes(), 0);

    let full_corrupted_child = dag.page_q_ref.cid().clone();
    assert!(h3_store.corrupt_stored_object(&full_corrupted_child));
    assert_eq!(h3_store.usage_snapshot().available_bytes(), 0);
    assert!(!h3_store.usage_snapshot().has_unflushed_changes);
    assert_eq!(cluster.count_durable_copies(&full_corrupted_child), 2);

    let rep_h3_full = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_full.total_objects_pulled, 1);
    assert_eq!(rep_h3_full.flushes_completed, 1);
    assert!(!rep_h3_full.budget_exhausted);
    assert!(block_on_ready(h3_store.is_object_durable(&full_corrupted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    let after_full_usage = h3_store.usage_snapshot();
    assert_eq!(after_full_usage.live_bytes(), exact_full_usage.live_bytes());
    assert_eq!(
        after_full_usage.durable_bytes(),
        exact_full_usage.durable_bytes()
    );
    assert!(after_full_usage.is_within_budget());
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());
    assert_eq!(
        block_on_ready(h3_store.get_object(&pinned_local_cid))
            .unwrap()
            .len(),
        pinned_local.bytes_written as usize
    );
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Volunteered exactly-full split-holder repair: volunteering for root_cid
    // must NOT disable in-memory traversal or zero-net-capacity repair of a
    // locally corrupted child when storing an additional volunteered copy of
    // root_cid is impossible (both at 0 bytes headroom and at tight nonzero
    // headroom smaller than root_cid).
    assert!(h3.volunteer_root(dag.root_ref.cid().clone()));
    let vol_corrupted_child = dag.page_p1_ref.cid().clone();
    assert!(h3_store.corrupt_stored_object(&vol_corrupted_child));
    assert_eq!(h3_store.usage_snapshot().available_bytes(), 0);
    assert!(!h3_store.usage_snapshot().has_unflushed_changes);
    assert_eq!(cluster.count_durable_copies(&vol_corrupted_child), 2);

    let rep_h3_vol_full = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_vol_full.total_objects_pulled, 1);
    assert_eq!(rep_h3_vol_full.flushes_completed, 1);
    assert!(rep_h3_vol_full.budget_exhausted);
    assert!(block_on_ready(h3_store.is_object_durable(&vol_corrupted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    let after_vol_full_usage = h3_store.usage_snapshot();
    assert_eq!(
        after_vol_full_usage.live_bytes(),
        exact_full_usage.live_bytes()
    );
    assert_eq!(
        after_vol_full_usage.durable_bytes(),
        exact_full_usage.durable_bytes()
    );
    assert!(after_vol_full_usage.is_within_budget());
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());
    assert_eq!(
        block_on_ready(h3_store.get_object(&pinned_local_cid))
            .unwrap()
            .len(),
        pinned_local.bytes_written as usize
    );
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Tight nonzero headroom (< root_cid size) while volunteered: storing
    // root_cid hits StorePullOutcome::BudgetExhausted, yet the already-fetched
    // root envelope still traverses links in memory to repair a corrupted child.
    h3_store
        .set_budget(exact_full_usage.live_bytes() + 1)
        .unwrap();
    let vol_tight_corrupted_child = dag.page_q_ref.cid().clone();
    assert!(h3_store.corrupt_stored_object(&vol_tight_corrupted_child));
    assert_eq!(cluster.count_durable_copies(&vol_tight_corrupted_child), 2);

    let rep_h3_vol_tight = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_vol_tight.total_objects_pulled, 1);
    assert_eq!(rep_h3_vol_tight.flushes_completed, 1);
    assert!(rep_h3_vol_tight.budget_exhausted);
    assert!(block_on_ready(h3_store.is_object_durable(&vol_tight_corrupted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    let after_vol_tight_usage = h3_store.usage_snapshot();
    assert_eq!(
        after_vol_tight_usage.live_bytes(),
        exact_full_usage.live_bytes()
    );
    assert_eq!(
        after_vol_tight_usage.durable_bytes(),
        exact_full_usage.durable_bytes()
    );
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Tight nonzero headroom while STILL volunteered: delete and flush page Q
    // so freed space accommodates Q but NOT the larger root_cid. Storing the
    // oversized optional volunteered root hits CapacityExceeded and reports
    // budget_exhausted, yet positive remaining headroom must still allow
    // repairing under-replicated page Q back to k_target = 3 without storing
    // root_cid or evicting pinned data.
    let vol_tight_deleted_child = dag.page_q_ref.cid().clone();
    let page_q_size = h0_store
        .get_durable_object(&vol_tight_deleted_child)
        .unwrap()
        .len() as u64;
    let root_size = h0_store
        .get_durable_object(dag.root_ref.cid())
        .unwrap()
        .len() as u64;
    assert!(page_q_size + 1 < root_size);

    block_on_ready(h3_store.delete_object(&vol_tight_deleted_child)).unwrap();
    block_on_ready(h3_store.flush()).unwrap();
    assert_eq!(h3_store.usage_snapshot().available_bytes(), page_q_size + 1);
    assert_eq!(cluster.count_durable_copies(&vol_tight_deleted_child), 2);

    let rep_h3_vol_tight_delete = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_vol_tight_delete.total_objects_pulled, 1);
    assert_eq!(rep_h3_vol_tight_delete.flushes_completed, 1);
    assert!(rep_h3_vol_tight_delete.budget_exhausted);
    assert!(block_on_ready(h3_store.is_object_durable(&vol_tight_deleted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    let after_vol_tight_delete_usage = h3_store.usage_snapshot();
    assert_eq!(
        after_vol_tight_delete_usage.live_bytes(),
        exact_full_usage.live_bytes()
    );
    assert_eq!(
        after_vol_tight_delete_usage.durable_bytes(),
        exact_full_usage.durable_bytes()
    );
    assert!(after_vol_tight_delete_usage.is_within_budget());
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());
    assert_eq!(
        block_on_ready(h3_store.get_object(&pinned_local_cid))
            .unwrap()
            .len(),
        pinned_local.bytes_written as usize
    );
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Subsequent pass under the same tight budget + volunteering remains
    // converged with zero additional pulls and intact pins.
    let rep_h3_vol_tight_follow_up = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_vol_tight_follow_up.total_objects_pulled, 0);
    assert_eq!(rep_h3_vol_tight_follow_up.flushes_completed, 0);
    assert!(rep_h3_vol_tight_follow_up.budget_exhausted);
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());

    assert!(h3.unvolunteer_root(dag.root_ref.cid()));

    // Restore unlimited headroom for the subsequent deletion and departure checks.
    h3_store.set_budget(u64::MAX).unwrap();

    // Delete one of h3's locally stored children (flushed) while all peers stay
    // reachable: h3 detects the missing child and restores k_target = 3!
    let deleted_child = dag.page_q_ref.cid().clone();
    block_on_ready(h3_store.delete_object(&deleted_child)).unwrap();
    block_on_ready(h3_store.flush()).unwrap();
    assert_eq!(cluster.count_durable_copies(&deleted_child), 2);
    let rep_h3_delete = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_delete.total_objects_pulled, 1);
    assert_eq!(rep_h3_delete.flushes_completed, 1);
    assert!(block_on_ready(h3_store.is_object_durable(&deleted_child)).unwrap());
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Corrupt a descendant on a reachable remote holder (h1) while h0, h1, and
    // h2 remain online and still hold root_cid: another peer without that leaf
    // (h5) detects the under-replicated descendant without any peer disconnecting
    // and restores k_target = 3 durable copies!
    let remote_lost_leaf = dag.atlas_leaf_ref.cid().clone();
    assert!(cluster.hosts[1].2.corrupt_stored_object(&remote_lost_leaf));
    assert!(!block_on_ready(cluster.hosts[1].2.is_object_durable(&remote_lost_leaf)).unwrap());
    let watcher_id = PeerId::from_static(b"h5-watcher");
    let (_, h5, h5_store) = cluster.add_host(
        HostConfig::new(watcher_id)
            .with_known_peers([
                h0_id.clone(),
                h1_id.clone(),
                root_only_id.clone(),
                repair_id.clone(),
            ])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_tracked_roots([dag.root_ref.cid().clone()]),
            ),
        605,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    // Pass 1 on h5 with h1 holding corrupted leaf -> repairs ONLY that leaf!
    let rep_h5 = block_on_ready(h5.reconcile_once()).unwrap();
    assert_eq!(rep_h5.total_objects_pulled, 1);
    assert_eq!(rep_h5.flushes_completed, 1);
    assert!(block_on_ready(h5_store.is_object_durable(&remote_lost_leaf)).unwrap());
    // Restore h1's copy so the departure test below starts with clean 3-way copies.
    let good_leaf = h0_store.get_durable_object(&remote_lost_leaf).unwrap();
    block_on_ready(cluster.hosts[1].2.put_object(&remote_lost_leaf, good_leaf)).unwrap();
    block_on_ready(cluster.hosts[1].2.flush()).unwrap();

    // If the RootOnly peer h2 departs, h3 detects the missing holder,
    // and pulls root_cid to reach CompleteCopy (restoring k_target = 3 copies
    // of root_cid!).
    cluster.transport.unregister_peer(&root_only_id);
    let rep_h3_after_depart = block_on_ready(h3.reconcile_once()).unwrap();
    assert!(!rep_h3_after_depart.roots[0].skipped_healthy);
    assert_eq!(rep_h3_after_depart.total_objects_pulled, 1);
    assert_eq!(rep_h3_after_depart.flushes_completed, 1);
    assert!(h3_store.contains_durable_object(dag.root_ref.cid()));
    assert_eq!(
        block_on_ready(h3.root_completeness(dag.root_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // h4 explicitly volunteers spare capacity for the root -> pulls a full durable
    // copy even though every object already has 3 durable copies!
    let (_, h4, h4_store) = cluster.add_host(
        HostConfig::new(volunteer_id)
            .with_known_peers([h0_id, h1_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        604,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert!(h4.volunteer_root(dag.root_ref.cid().clone()));
    let rep_h4 = block_on_ready(h4.reconcile_once()).unwrap();
    assert_eq!(rep_h4.total_objects_pulled as usize, dag.all_cids.len());
    assert_eq!(
        block_on_ready(h4.root_completeness(dag.root_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    for cid in &dag.all_cids {
        assert!(h4_store.contains_durable_object(cid));
    }
}

#[test]
fn shutdown_and_parent_task_group_cancel_background_replication_with_zero_ghost_wakeups() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let peer_a = PeerId::from_static(b"peer-a");
    let peer_b = PeerId::from_static(b"peer-b");

    // Host A (running via child TaskGroup to simulate simulator host sleep/crash).
    let parent_group = TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>);
    let host_a = Host::new(
        HostConfig::new(peer_a)
            .with_known_peers([peer_b.clone()])
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_reconcile_interval(DurationNs::from_secs(5))
                    .with_initial_jitter_max(DurationNs::from_secs(1)),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(700)),
            parent_group.child_group(),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );

    let host_b = Host::new(
        HostConfig::new(peer_b.clone()).with_replication(
            ReplicationConfig::new()
                .with_k_target(3)
                .with_reconcile_interval(DurationNs::from_secs(5))
                .with_initial_jitter_max(DurationNs::ZERO),
        ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(701)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    transport.register_peer(peer_b, host_b.peer_handler());

    host_a.start().unwrap();
    host_b.start().unwrap();
    assert_eq!(host_a.active_background_tasks(), 1);
    assert_eq!(host_b.active_background_tasks(), 1);

    // Let host A execute at least one background pass.
    drive_clock_for(&clock, &spawner, DurationNs::from_secs(6));
    assert!(host_a.replication_stats().passes_completed >= 1);

    // Parent group shutdown (models host sleep/crash in collective-sim).
    parent_group.shutdown();
    host_b.shutdown();
    spawner.run_until_stalled();

    assert_eq!(host_a.active_background_tasks(), 0);
    assert_eq!(host_b.active_background_tasks(), 0);
    assert_eq!(spawner.live_executor_tasks(), 0);
    block_on_ready(host_a.wait_idle());
    block_on_ready(host_b.wait_idle());

    // Advance clock arbitrarily far: ZERO pending timers, ZERO ghost wakeups, ZERO wire calls!
    transport.clear_recorded_calls();
    let passes_before = host_a.replication_stats().passes_completed;
    assert!(clock.next_deadline().is_none());
    drive_clock_steps(&clock, &spawner, 50);
    clock.advance(DurationNs::from_secs(3600));
    spawner.run_until_stalled();

    assert_eq!(host_a.replication_stats().passes_completed, passes_before);
    assert!(transport.recorded_calls().is_empty());
}

#[test]
fn protocol_state_diagnostics_and_unflushed_cache_durability_accounting() {
    let mut cluster = TestCluster::new();
    let pub_id = PeerId::from_static(b"pub");
    let reader_id = PeerId::from_static(b"reader");

    let (_, publisher, _) = cluster.add_host(
        HostConfig::new(pub_id.clone()),
        800,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let leaf = block_on_ready(publisher.write_object(
        &[],
        b"diagnostic-leaf",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ))
    .unwrap();
    let leaf_cid = leaf.object_ref.cid().clone();

    let (_, reader, _) = cluster.add_host(
        HostConfig::new(reader_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_cache_policy(CachePolicy::Opportunistic)
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        801,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Baseline diagnostics: 1 known peer, 0 tracked roots, 0 unflushed objects.
    let d0 = reader.protocol_state_diagnostics();
    assert_eq!(d0.known_peers_count, 1);
    assert_eq!(d0.tracked_roots_count, 0);
    assert_eq!(d0.volunteered_roots_count, 0);
    assert_eq!(d0.unflushed_objects_count, 0);
    assert_eq!(d0.index_entries, 1);
    assert_eq!(d0.state_bytes, pub_id.as_bytes().len() as u64);

    // Remote read under CachePolicy::Opportunistic caches leaf_cid as volatile
    // (unflushed): diagnostics track it AND OP_HAS_OBJECT reports absent!
    let _ = block_on_ready(reader.fetch_object_bytes(&leaf_cid)).unwrap();
    let d1 = reader.protocol_state_diagnostics();
    assert_eq!(d1.unflushed_objects_count, 1);
    assert_eq!(d1.index_entries, 2);
    assert_eq!(
        d1.state_bytes,
        pub_id.as_bytes().len() as u64 + leaf_cid.as_canonical_bytes().len() as u64
    );

    let probe_before_flush =
        block_on_ready(publisher.peer_client().has_object(&reader_id, &leaf_cid)).unwrap();
    assert!(!probe_before_flush.is_present());

    // Tracking & volunteering leaf_cid updates diagnostics and reconciliation
    // flushes the volatile local copy to durable storage without re-fetching!
    assert!(reader.volunteer_root(leaf_cid.clone()));
    let d2 = reader.protocol_state_diagnostics();
    assert_eq!(d2.tracked_roots_count, 1);
    assert_eq!(d2.volunteered_roots_count, 1);
    assert_eq!(
        d2.state_bytes,
        d1.state_bytes + leaf_cid.as_canonical_bytes().len() as u64 + 1 + 8
    );

    cluster.transport.clear_recorded_calls();
    let rep = block_on_ready(reader.reconcile_once()).unwrap();
    assert_eq!(rep.total_objects_pulled, 0);
    assert_eq!(rep.flushes_completed, 1);

    // After flush: unflushed_objects_count drops to 0 and OP_HAS_OBJECT reports durable complete!
    let d3 = reader.protocol_state_diagnostics();
    assert_eq!(d3.unflushed_objects_count, 0);
    let probe_after_flush =
        block_on_ready(publisher.peer_client().has_object(&reader_id, &leaf_cid)).unwrap();
    assert!(probe_after_flush.is_present());
    assert!(probe_after_flush.is_complete_copy());

    // Untracking decreases tracked_roots_count and state_bytes cleanly.
    assert!(reader.untrack_root(&leaf_cid));
    let d4 = reader.protocol_state_diagnostics();
    assert_eq!(d4.tracked_roots_count, 0);
    assert_eq!(d4.volunteered_roots_count, 0);
    assert_eq!(d4, d0);
}

#[test]
fn seeded_replication_is_bit_deterministic_across_independent_runs() {
    #[derive(Debug, PartialEq, Eq)]
    struct DeterminismSnapshot {
        durable_sets: Vec<BTreeSet<Cid>>,
        call_log: Vec<(PeerId, String)>,
        state_bytes: Vec<u64>,
    }

    fn run_once() -> DeterminismSnapshot {
        let mut cluster = TestCluster::new();
        let peer_ids: Vec<PeerId> = (0..5)
            .map(|i| PeerId::new(format!("det-{i}").into_bytes()))
            .collect();

        for (idx, peer_id) in peer_ids.iter().enumerate() {
            let cfg = HostConfig::new(peer_id.clone())
                .with_known_peers(peer_ids.iter().cloned())
                .with_replication(
                    ReplicationConfig::new()
                        .with_k_target(3)
                        .with_reconcile_interval(DurationNs::from_secs(10))
                        .with_initial_jitter_max(DurationNs::from_secs(10)),
                );
            cluster.add_host(
                cfg,
                900 + idx as u64,
                Arc::new(MemoryLocalStore::unlimited()),
            );
        }

        for (_, host, _) in &cluster.hosts {
            host.start().unwrap();
        }
        let _ = publish_test_dag(&cluster.hosts[0].1, ObjectEncryption::Keyed, None);
        drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(12));

        let durable_sets: Vec<BTreeSet<Cid>> = cluster
            .hosts
            .iter()
            .map(|(_, _, store)| store.durable_object_cids())
            .collect();
        let call_log: Vec<(PeerId, String)> = cluster
            .transport
            .recorded_calls()
            .into_iter()
            .map(|c| (c.peer, c.op.as_str().to_owned()))
            .collect();
        let state_bytes: Vec<u64> = cluster
            .hosts
            .iter()
            .map(|(_, host, _)| host.protocol_state_diagnostics().state_bytes)
            .collect();

        for (_, host, _) in &cluster.hosts {
            host.shutdown();
        }
        DeterminismSnapshot {
            durable_sets,
            call_log,
            state_bytes,
        }
    }

    let first = run_once();
    let second = run_once();
    assert_eq!(first, second);
}
