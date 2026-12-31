//! Replica durability, retry accounting, and tracked-root limits.

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_host::{
    HasObjectResponse, Host, HostCapabilities, HostConfig, MAX_TRACKED_ROOTS_LIMIT,
    ObjectEncryption, PeerOrder, PublishError, PublishOptions, ReplicationConfig, ReplicationError,
};
use collective_object::{AccessEnvelope, Cid, CompressionCodec, EncodedObject, ObjectRef};
use collective_runtime::{
    ChaCha20RngSource, Clock, DurationNs, ManualClock, TaskGroup, TaskSpawner,
};
use collective_storage::{CompletenessStatus, LocalStore, LocalStoreError, MemoryLocalStore};
use collective_transport::{LoopbackPeerTransport, PeerId, PeerTransport};

use crate::harness::{
    FaultInjectStore, TestCluster, TestSpawner, block_on_ready, drive_clock_for, publish_test_dag,
};

#[test]
fn mixed_durable_volatile_store_refuses_premature_completeness_and_flushes_untracked_volatile() {
    let mut cluster = TestCluster::new();
    let host_id = PeerId::from_static(b"mixed-host");
    let observer_id = PeerId::from_static(b"observer");

    let store = Arc::new(MemoryLocalStore::unlimited());
    let (_, host, _) = cluster.add_host(
        HostConfig::new(host_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        1000,
        Arc::clone(&store),
    );
    let (_, observer, _) = cluster.add_host(
        HostConfig::new(observer_id).with_known_peers([host_id.clone()]),
        1001,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // 1. Write and flush object A and parent P (linking to child C).
    let (durable_a, _) = host
        .encode_object(
            &[],
            b"durable-leaf-a",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (volatile_b, _) = host
        .encode_object(
            &[],
            b"volatile-leaf-b",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (volatile_child, _) = host
        .encode_object(
            &[],
            b"volatile-child-c",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (flushed_parent, _) = host
        .encode_object(
            std::slice::from_ref(volatile_child.cid()),
            b"flushed-parent-p",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    block_on_ready(store.put_object(durable_a.cid(), Arc::from(durable_a.raw_bytes()))).unwrap();
    block_on_ready(store.put_object(flushed_parent.cid(), Arc::from(flushed_parent.raw_bytes())))
        .unwrap();
    block_on_ready(store.flush()).unwrap();

    // 2. Write volatile_b and volatile_child directly to store (bypassing Host's
    //    unflushed_objects set, matching PeerClient::get_object_into_store) WITHOUT flush.
    block_on_ready(store.put_object(volatile_b.cid(), Arc::from(volatile_b.raw_bytes()))).unwrap();
    block_on_ready(store.put_object(volatile_child.cid(), Arc::from(volatile_child.raw_bytes())))
        .unwrap();

    // Durable total is nonzero, yet Host::root_completeness and OP_HAS_OBJECT MUST
    // refuse to claim volatile_b or flushed_parent is durably complete!
    assert_eq!(
        block_on_ready(host.root_completeness(durable_a.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(host.root_completeness(volatile_b.cid())).unwrap(),
        CompletenessStatus::Incomplete {
            missing: vec![volatile_b.cid().clone()],
        }
    );
    assert_eq!(
        block_on_ready(host.root_completeness(flushed_parent.cid())).unwrap(),
        CompletenessStatus::Incomplete {
            missing: vec![volatile_child.cid().clone()],
        }
    );
    assert_eq!(
        block_on_ready(
            observer
                .peer_client()
                .has_object(&host_id, volatile_b.cid())
        )
        .unwrap(),
        HasObjectResponse::absent()
    );
    assert_eq!(
        block_on_ready(
            observer
                .peer_client()
                .has_object(&host_id, flushed_parent.cid())
        )
        .unwrap(),
        HasObjectResponse::present_partial()
    );

    // 3. Track both roots with ZERO remote peers and run reconcile_once():
    //    reconciliation discovers the untracked volatile objects and flushes them
    //    without pulling any objects over the network.
    assert!(host.track_root(volatile_b.cid().clone()));
    assert!(host.track_root(flushed_parent.cid().clone()));
    let rep = block_on_ready(host.reconcile_once()).unwrap();
    assert_eq!(rep.total_objects_pulled, 0);
    assert!(rep.flushes_completed >= 1);

    assert_eq!(
        block_on_ready(host.root_completeness(volatile_b.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(host.root_completeness(flushed_parent.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(
            observer
                .peer_client()
                .has_object(&host_id, volatile_b.cid())
        )
        .unwrap(),
        HasObjectResponse::present_complete()
    );
    assert_eq!(
        block_on_ready(
            observer
                .peer_client()
                .has_object(&host_id, flushed_parent.cid())
        )
        .unwrap(),
        HasObjectResponse::present_complete()
    );
}

#[test]
fn local_store_put_and_flush_failures_propagate_and_retry_cleanly() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let pub_id = PeerId::from_static(b"pub");
    let pub_store = Arc::new(MemoryLocalStore::unlimited());
    let publisher = Host::new(
        HostConfig::new(pub_id.clone()).with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1100)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&pub_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(pub_id.clone(), publisher.peer_handler());
    let dag = publish_test_dag(&publisher, ObjectEncryption::Public, None);
    let root_cid = dag.root_ref.cid().clone();
    let dag_total_bytes: u64 = dag
        .all_cids
        .iter()
        .map(|cid| pub_store.get_durable_object(cid).unwrap().len() as u64)
        .sum();

    // 1. put_object failure propagates ReplicationError::LocalStore with original error,
    //    preserves already-completed root discovery without incrementing passes_completed,
    //    and succeeds cleanly on retry with exact cumulative counts.
    let put_mem = Arc::new(MemoryLocalStore::unlimited());
    let put_store = Arc::new(FaultInjectStore::new(Arc::clone(&put_mem)));
    let put_peer_id = PeerId::from_static(b"put-fault-replica");
    let put_host = Host::new(
        HostConfig::new(put_peer_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1101)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&put_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(put_peer_id.clone(), put_host.peer_handler());

    put_store.fail_next_put(LocalStoreError::Io("disk write fault".into()));
    let put_err = block_on_ready(put_host.reconcile_once()).unwrap_err();
    assert_eq!(
        put_err,
        ReplicationError::LocalStore(LocalStoreError::Io("disk write fault".into()))
    );
    let s1 = put_host.replication_stats();
    assert_eq!(s1.passes_completed, 0);
    assert_eq!(s1.passes_failed, 1);
    assert_eq!(s1.local_store_errors, 1);
    assert_eq!(s1.roots_discovered, 1);
    assert_eq!(s1.objects_pulled, 0);
    assert_eq!(s1.bytes_pulled, 0);
    assert_eq!(s1.flushes_completed, 0);
    assert_eq!(put_host.last_replication_error(), Some(put_err));
    assert_eq!(
        block_on_ready(publisher.peer_client().has_object(&put_peer_id, &root_cid)).unwrap(),
        HasObjectResponse::absent()
    );

    let rep_retry = block_on_ready(put_host.reconcile_once()).unwrap();
    assert_eq!(rep_retry.roots_discovered, 0);
    assert_eq!(rep_retry.total_objects_pulled as usize, dag.all_cids.len());
    assert_eq!(rep_retry.total_bytes_pulled, dag_total_bytes);
    assert_eq!(rep_retry.flushes_completed, 1);
    let s2 = put_host.replication_stats();
    assert_eq!(s2.passes_completed, 1);
    assert_eq!(s2.passes_failed, 1);
    assert_eq!(s2.local_store_errors, 1);
    assert_eq!(s2.roots_discovered, 1);
    assert_eq!(s2.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(s2.bytes_pulled, dag_total_bytes);
    assert_eq!(s2.flushes_completed, 1);
    assert!(put_host.last_replication_error().is_none());
    assert_eq!(
        block_on_ready(put_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // 2. flush failure propagates ReplicationError::LocalStore, refuses premature
    //    durable-copy claims, preserves completed discovery/pull diagnostics, and
    //    subsequent retry flushes volatile objects cleanly without double-counting.
    let flush_mem = Arc::new(MemoryLocalStore::unlimited());
    let flush_store = Arc::new(FaultInjectStore::new(Arc::clone(&flush_mem)));
    let flush_peer_id = PeerId::from_static(b"flush-fault-replica");
    let flush_host = Host::new(
        HostConfig::new(flush_peer_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1102)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&flush_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(flush_peer_id.clone(), flush_host.peer_handler());

    flush_store.fail_next_flush(LocalStoreError::Io("fsync failed".into()));
    let flush_err = block_on_ready(flush_host.reconcile_once()).unwrap_err();
    assert_eq!(
        flush_err,
        ReplicationError::LocalStore(LocalStoreError::Io("fsync failed".into()))
    );
    let fs1 = flush_host.replication_stats();
    assert_eq!(fs1.passes_completed, 0);
    assert_eq!(fs1.passes_failed, 1);
    assert_eq!(fs1.local_store_errors, 1);
    assert_eq!(fs1.roots_discovered, 1);
    assert_eq!(fs1.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(fs1.bytes_pulled, dag_total_bytes);
    assert_eq!(fs1.flushes_completed, 0);
    assert_eq!(flush_host.last_replication_error(), Some(flush_err));
    // Objects are volatile only -> NO premature durable copy claim!
    assert!(!flush_mem.contains_durable_object(&root_cid));
    assert!(
        !block_on_ready(flush_host.root_completeness(&root_cid))
            .unwrap()
            .is_complete_copy()
    );
    assert_eq!(
        block_on_ready(
            publisher
                .peer_client()
                .has_object(&flush_peer_id, &root_cid)
        )
        .unwrap(),
        HasObjectResponse::absent()
    );

    // Retry commits the already-pulled volatile objects without re-fetching them,
    // and cumulative object, byte, discovery, and flush counts are recorded once.
    let flush_retry = block_on_ready(flush_host.reconcile_once()).unwrap();
    assert_eq!(flush_retry.roots_discovered, 0);
    assert_eq!(flush_retry.total_objects_pulled, 0);
    assert_eq!(flush_retry.total_bytes_pulled, 0);
    assert_eq!(flush_retry.flushes_completed, 1);
    let fs2 = flush_host.replication_stats();
    assert_eq!(fs2.passes_completed, 1);
    assert_eq!(fs2.passes_failed, 1);
    assert_eq!(fs2.local_store_errors, 1);
    assert_eq!(fs2.roots_discovered, 1);
    assert_eq!(fs2.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(fs2.bytes_pulled, dag_total_bytes);
    assert_eq!(fs2.flushes_completed, 1);
    assert!(flush_host.last_replication_error().is_none());
    assert_eq!(
        block_on_ready(flush_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(
            publisher
                .peer_client()
                .has_object(&flush_peer_id, &root_cid)
        )
        .unwrap(),
        HasObjectResponse::present_complete()
    );

    // 3. Background loop records storage failures visibly and retries on next tick.
    let bg_mem = Arc::new(MemoryLocalStore::unlimited());
    let bg_store = Arc::new(FaultInjectStore::new(Arc::clone(&bg_mem)));
    let bg_peer_id = PeerId::from_static(b"bg-fault-replica");
    let bg_host = Host::new(
        HostConfig::new(bg_peer_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_reconcile_interval(DurationNs::from_secs(5))
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1103)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&bg_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(bg_peer_id, bg_host.peer_handler());

    bg_store.fail_next_flush(LocalStoreError::Io("transient bg fsync".into()));
    bg_host.start().unwrap();
    spawner.run_until_stalled();

    // First background pass failed visibly without killing the loop, while
    // retaining completed discovery and pull diagnostics.
    let bg_s1 = bg_host.replication_stats();
    assert_eq!(bg_s1.passes_completed, 0);
    assert_eq!(bg_s1.passes_failed, 1);
    assert_eq!(bg_s1.local_store_errors, 1);
    assert_eq!(bg_s1.roots_discovered, 1);
    assert_eq!(bg_s1.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(bg_s1.bytes_pulled, dag_total_bytes);
    assert_eq!(bg_s1.flushes_completed, 0);
    assert_eq!(
        bg_host.last_replication_error(),
        Some(ReplicationError::LocalStore(LocalStoreError::Io(
            "transient bg fsync".into()
        )))
    );
    assert!(!bg_mem.contains_durable_object(&root_cid));

    // Next periodic tick retries and succeeds cleanly.
    drive_clock_for(&clock, &spawner, DurationNs::from_secs(6));
    let bg_s2 = bg_host.replication_stats();
    assert!(bg_s2.passes_completed >= 1);
    assert_eq!(bg_s2.passes_failed, 1);
    assert_eq!(bg_s2.roots_discovered, 1);
    assert_eq!(bg_s2.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(bg_s2.bytes_pulled, dag_total_bytes);
    assert_eq!(bg_s2.flushes_completed, 1);
    assert!(bg_host.last_replication_error().is_none());
    assert_eq!(
        block_on_ready(bg_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    bg_host.shutdown();

    // 4. Multi-root pass where an earlier root flushes cleanly and a later root
    //    fails flush: completed discovery, pulls, bytes, and the earlier root's
    //    successful flush are all preserved, and retry records the second flush
    //    without double-counting earlier work.
    let (second_enc, second_ref) = publisher
        .encode_object(
            &[],
            b"second-independent-edition-payload",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let second_root_cid = second_ref.cid().clone();
    let second_root_bytes = second_enc.raw_bytes().len() as u64;
    block_on_ready(publisher.publish_dag(
        [second_enc],
        second_ref,
        &PublishOptions::new().with_pin_roots(false),
    ))
    .unwrap();

    let multi_mem = Arc::new(MemoryLocalStore::unlimited());
    let multi_store = Arc::new(FaultInjectStore::new(Arc::clone(&multi_mem)));
    let multi_peer_id = PeerId::from_static(b"multi-root-fault-replica");
    let multi_host = Host::new(
        HostConfig::new(multi_peer_id.clone())
            .with_known_peers([pub_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1104)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&multi_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(multi_peer_id, multi_host.peer_handler());

    // First root's flush succeeds; second root's flush fails.
    multi_store.allow_next_flush();
    multi_store.fail_next_flush(LocalStoreError::Io("second root fsync failed".into()));
    let multi_err = block_on_ready(multi_host.reconcile_once()).unwrap_err();
    assert_eq!(
        multi_err,
        ReplicationError::LocalStore(LocalStoreError::Io("second root fsync failed".into()))
    );

    let total_objects_expected = (dag.all_cids.len() + 1) as u64;
    let total_bytes_expected = dag_total_bytes + second_root_bytes;
    let ms1 = multi_host.replication_stats();
    assert_eq!(ms1.passes_completed, 0);
    assert_eq!(ms1.passes_failed, 1);
    assert_eq!(ms1.local_store_errors, 1);
    assert_eq!(ms1.roots_discovered, 2);
    assert_eq!(ms1.objects_pulled, total_objects_expected);
    assert_eq!(ms1.bytes_pulled, total_bytes_expected);
    assert_eq!(ms1.flushes_completed, 1);

    // Retry commits only the second root's volatile objects; cumulative totals
    // record every discovery, object, byte, and flush exactly once.
    let multi_retry = block_on_ready(multi_host.reconcile_once()).unwrap();
    assert_eq!(multi_retry.roots_discovered, 0);
    assert_eq!(multi_retry.total_objects_pulled, 0);
    assert_eq!(multi_retry.total_bytes_pulled, 0);
    assert_eq!(multi_retry.flushes_completed, 1);
    let ms2 = multi_host.replication_stats();
    assert_eq!(ms2.passes_completed, 1);
    assert_eq!(ms2.passes_failed, 1);
    assert_eq!(ms2.local_store_errors, 1);
    assert_eq!(ms2.roots_discovered, 2);
    assert_eq!(ms2.objects_pulled, total_objects_expected);
    assert_eq!(ms2.bytes_pulled, total_bytes_expected);
    assert_eq!(ms2.flushes_completed, 2);
    assert_eq!(
        block_on_ready(multi_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(multi_host.root_completeness(&second_root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
}

#[test]
fn tracked_roots_wire_limit_enforcement_and_publish_overflow_reporting() {
    // 1. Explicit validation rejects ceilings above OP_LIST_ROOTS wire limit (256).
    assert_eq!(
        ReplicationConfig::new().try_with_max_tracked_roots(MAX_TRACKED_ROOTS_LIMIT + 1),
        Err(ReplicationError::TrackedRootsLimitExceeded {
            requested: MAX_TRACKED_ROOTS_LIMIT + 1,
            max_supported: MAX_TRACKED_ROOTS_LIMIT,
        })
    );
    let clamped_cfg = ReplicationConfig::new().with_max_tracked_roots(MAX_TRACKED_ROOTS_LIMIT + 44);
    assert_eq!(clamped_cfg.max_tracked_roots, MAX_TRACKED_ROOTS_LIMIT);

    // Even direct field mutation above 256 is clamped by Host::new.
    let mut raw_over_cfg = ReplicationConfig::new().with_k_target(2);
    raw_over_cfg.max_tracked_roots = MAX_TRACKED_ROOTS_LIMIT + 10;

    let mut cluster = TestCluster::new();
    let pub_id = PeerId::from_static(b"pub-256");
    let peer_id = PeerId::from_static(b"poller");

    let (_, publisher, pub_store) = cluster.add_host(
        HostConfig::new(pub_id.clone()).with_replication(raw_over_cfg),
        1200,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert_eq!(publisher.max_tracked_roots(), MAX_TRACKED_ROOTS_LIMIT);
    assert_eq!(
        publisher
            .config()
            .replication
            .as_ref()
            .unwrap()
            .max_tracked_roots,
        MAX_TRACKED_ROOTS_LIMIT
    );

    let (_, poller, _) = cluster.add_host(
        HostConfig::new(peer_id)
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        1201,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // 2. Publish exactly 256 distinct roots: every accepted root MUST be
    //    returned verbatim by OP_LIST_ROOTS (including the lexicographically last).
    let mut published_cids = BTreeSet::new();
    let mut first_published: Option<(EncodedObject, ObjectRef)> = None;
    for i in 0..MAX_TRACKED_ROOTS_LIMIT {
        let payload = format!("edition-{i:04}");
        let (enc, obj_ref) = publisher
            .encode_object(
                &[],
                payload.as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        if i == 0 {
            first_published = Some((enc.clone(), obj_ref.clone()));
        }
        block_on_ready(publisher.publish_dag(
            [enc],
            obj_ref.clone(),
            &PublishOptions::new().with_pin_roots(false),
        ))
        .unwrap();
        published_cids.insert(obj_ref.cid().clone());
    }
    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);

    let wire_roots = block_on_ready(poller.peer_client().list_roots(&pub_id)).unwrap();
    let wire_set: BTreeSet<Cid> = wire_roots.into_iter().collect();
    assert_eq!(wire_set, published_cids);

    // Polling peer discovers all 256 roots cleanly via OP_LIST_ROOTS.
    let disc_report = block_on_ready(poller.reconcile_once()).unwrap();
    assert_eq!(disc_report.roots_discovered, MAX_TRACKED_ROOTS_LIMIT);
    assert_eq!(poller.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);

    // 3. Exceeding the 256 limit is reported across publish_dag,
    //    publish_access_envelope, track_root, volunteer_root, announce_root,
    //    and remote OP_ANNOUNCE_ROOT — without mutating LocalStore on publish error!
    let (over_enc, over_ref) = publisher
        .encode_object(
            &[],
            b"edition-257-overflow",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let over_cid = over_ref.cid().clone();

    assert_eq!(
        block_on_ready(publisher.publish_dag(
            [over_enc.clone()],
            over_ref.clone(),
            &PublishOptions::new().with_pin_roots(false),
        )),
        Err(PublishError::TrackedRootsFull {
            root_cid: over_cid.clone(),
            limit: MAX_TRACKED_ROOTS_LIMIT,
        })
    );
    assert!(!block_on_ready(pub_store.contains_object(&over_cid)).unwrap());
    assert!(!publisher.track_root(over_cid.clone()));
    assert!(!publisher.volunteer_root(over_cid.clone()));
    assert_eq!(
        block_on_ready(publisher.announce_root(&over_cid)),
        Err(ReplicationError::TrackedRootsFull {
            root_cid: over_cid.clone(),
            limit: MAX_TRACKED_ROOTS_LIMIT,
        })
    );
    assert!(!block_on_ready(poller.peer_client().announce_root(&pub_id, &over_cid)).unwrap());

    // Standalone publish_access_envelope also surfaces TrackedRootsFull cleanly.
    let dummy_env = AccessEnvelope::new(over_cid.clone(), Vec::new(), Vec::new(), None).unwrap();
    let env_err = block_on_ready(publisher.publish_access_envelope(&dummy_env, false)).unwrap_err();
    match env_err {
        PublishError::TrackedRootsFull { root_cid, limit } => {
            assert_eq!(limit, MAX_TRACKED_ROOTS_LIMIT);
            assert!(!block_on_ready(pub_store.contains_object(&root_cid)).unwrap());
        }
        other => panic!("expected PublishError::TrackedRootsFull, got {other:?}"),
    }

    // 4. Re-publishing an already-tracked root succeeds idempotently even when full.
    let (first_enc, first_ref) = first_published.unwrap();
    block_on_ready(publisher.publish_dag(
        [first_enc],
        first_ref.clone(),
        &PublishOptions::new().with_pin_roots(false),
    ))
    .unwrap();

    // 5. Untracking one root frees a slot so root #257 publishes and becomes discoverable!
    assert!(publisher.untrack_root(first_ref.cid()));
    block_on_ready(publisher.publish_dag(
        [over_enc],
        over_ref,
        &PublishOptions::new().with_pin_roots(false),
    ))
    .unwrap();
    let wire_roots_after = block_on_ready(poller.peer_client().list_roots(&pub_id)).unwrap();
    assert_eq!(wire_roots_after.len(), MAX_TRACKED_ROOTS_LIMIT);
    assert!(wire_roots_after.contains(&over_cid));

    // 6. Publishing with auto_track_published_roots = false succeeds even when full.
    let manual_id = PeerId::from_static(b"manual-pub");
    let (_, manual_pub, _) = cluster.add_host(
        HostConfig::new(manual_id).with_replication(
            ReplicationConfig::new()
                .with_max_tracked_roots(1)
                .with_auto_track_published_roots(false),
        ),
        1202,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert!(manual_pub.track_root(over_cid));
    let (extra_enc, extra_ref) = manual_pub
        .encode_object(
            &[],
            b"manual-untracked",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(manual_pub.publish_dag(
        [extra_enc],
        extra_ref,
        &PublishOptions::new().with_pin_roots(false),
    ))
    .unwrap();
    assert_eq!(manual_pub.tracked_roots().len(), 1);
}

#[test]
fn republish_untrack_interleaving_preserves_tracked_root_cap_and_wire_invariants() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let pub_id = PeerId::from_static(b"pub-gated-256");
    let poller_id = PeerId::from_static(b"poller-gated-256");
    let pub_mem = Arc::new(MemoryLocalStore::unlimited());
    let pub_store = Arc::new(FaultInjectStore::new(Arc::clone(&pub_mem)));

    let publisher = Host::new(
        HostConfig::new(pub_id.clone()).with_replication(
            ReplicationConfig::new()
                .with_k_target(2)
                .with_max_tracked_roots(MAX_TRACKED_ROOTS_LIMIT),
        ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1300)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&pub_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(pub_id.clone(), publisher.peer_handler());

    let poller = Host::new(
        HostConfig::new(poller_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1301)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    transport.register_peer(poller_id, poller.peer_handler());

    // Fill the tracked-root table to the exact 256-entry wire ceiling.
    let mut root_a: Option<(EncodedObject, ObjectRef)> = None;
    for i in 0..MAX_TRACKED_ROOTS_LIMIT {
        let payload = format!("interleave-root-{i:04}");
        let (enc, obj_ref) = publisher
            .encode_object(
                &[],
                payload.as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        if i == 0 {
            root_a = Some((enc.clone(), obj_ref.clone()));
        }
        block_on_ready(publisher.publish_dag(
            [enc],
            obj_ref,
            &PublishOptions::new().with_pin_roots(false),
        ))
        .unwrap();
    }
    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);

    let (enc_a, ref_a) = root_a.unwrap();
    let cid_a = ref_a.cid().clone();
    let (_, ref_b) = publisher
        .encode_object(
            &[],
            b"interleave-root-b-competitor",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let cid_b = ref_b.cid().clone();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // 1. Interleaving commit path: republish already-tracked A, suspend its
    //    flush, untrack A, attempt to accept B into the table (local track,
    //    volunteer, and remote OP_ANNOUNCE_ROOT), then resume A's flush.
    //    A's reservation must prevent B from stealing its slot so commit keeps
    //    tracked_roots <= 256 and OP_LIST_ROOTS stays valid on the wire.
    let gate = pub_store.gate_next_flush();
    let opts = PublishOptions::new().with_pin_roots(false);
    let mut repub_fut = pin!(publisher.publish_dag([enc_a.clone()], ref_a.clone(), &opts));
    assert!(repub_fut.as_mut().poll(&mut cx).is_pending());
    assert!(gate.is_entered());

    assert!(publisher.untrack_root(&cid_a));
    assert!(!publisher.track_root(cid_b.clone()));
    assert!(!publisher.volunteer_root(cid_b.clone()));
    assert!(!block_on_ready(poller.peer_client().announce_root(&pub_id, &cid_b)).unwrap());

    gate.release_ok();
    match repub_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(_)) => {}
        other => panic!("expected republished A to commit cleanly, got {other:?}"),
    }

    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);
    assert!(publisher.tracked_roots().contains(&cid_a));
    assert!(!publisher.tracked_roots().contains(&cid_b));
    let wire_roots = block_on_ready(poller.peer_client().list_roots(&pub_id)).unwrap();
    assert_eq!(wire_roots.len(), MAX_TRACKED_ROOTS_LIMIT);
    assert!(wire_roots.contains(&cid_a));
    assert!(!wire_roots.contains(&cid_b));

    // 2. Interleaving rollback path: republish A, suspend flush, untrack A,
    //    then fail flush. Dropping the reservation releases A's slot so B is
    //    accepted cleanly without exceeding 256 entries.
    let gate_err = pub_store.gate_next_flush();
    let mut repub_err_fut = pin!(publisher.publish_dag([enc_a], ref_a, &opts));
    assert!(repub_err_fut.as_mut().poll(&mut cx).is_pending());
    assert!(gate_err.is_entered());

    assert!(publisher.untrack_root(&cid_a));
    assert!(!publisher.track_root(cid_b.clone()));

    gate_err.release_err(LocalStoreError::Io("republish flush aborted".into()));
    match repub_err_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Err(PublishError::LocalStore(LocalStoreError::Io(msg)))) => {
            assert_eq!(msg, "republish flush aborted");
        }
        other => panic!("expected PublishError::LocalStore on aborted flush, got {other:?}"),
    }

    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT - 1);
    assert!(!publisher.tracked_roots().contains(&cid_a));
    assert!(publisher.track_root(cid_b.clone()));
    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);
    let wire_roots_after = block_on_ready(poller.peer_client().list_roots(&pub_id)).unwrap();
    assert_eq!(wire_roots_after.len(), MAX_TRACKED_ROOTS_LIMIT);
    assert!(wire_roots_after.contains(&cid_b));
    assert!(!wire_roots_after.contains(&cid_a));
}

#[test]
fn dropped_reconciliation_future_preserves_completed_work_accounting() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let pub_id = PeerId::from_static(b"pub-drop-work");
    let pub_store = Arc::new(MemoryLocalStore::unlimited());
    let publisher = Host::new(
        HostConfig::new(pub_id.clone()).with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1400)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&pub_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(pub_id.clone(), publisher.peer_handler());
    let dag = publish_test_dag(&publisher, ObjectEncryption::Public, None);
    let root_cid = dag.root_ref.cid().clone();
    let dag_total_bytes: u64 = dag
        .all_cids
        .iter()
        .map(|cid| pub_store.get_durable_object(cid).unwrap().len() as u64)
        .sum();

    // 1. Background pass suspended inside flush after discovering root and
    //    writing all objects, then synchronously dropped via parent
    //    TaskGroup::shutdown(): completed work is recorded exactly once without
    //    counting a completed flush or completed/failed pass.
    let bg_mem = Arc::new(MemoryLocalStore::unlimited());
    let bg_store = Arc::new(FaultInjectStore::new(Arc::clone(&bg_mem)));
    let parent_group = TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>);
    let bg_peer_id = PeerId::from_static(b"bg-drop-replica");
    let bg_host = Host::new(
        HostConfig::new(bg_peer_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_reconcile_interval(DurationNs::from_secs(5))
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1401)),
            parent_group.child_group(),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&bg_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(bg_peer_id, bg_host.peer_handler());

    let bg_gate = bg_store.gate_next_flush();
    bg_host.start().unwrap();
    spawner.run_until_stalled();
    assert!(bg_gate.is_entered());
    assert!(!bg_mem.contains_durable_object(&root_cid));

    // Synchronously aborts and drops the pending background future before
    // cancellation wakers run.
    parent_group.shutdown();
    spawner.run_until_stalled();
    assert_eq!(bg_host.active_background_tasks(), 0);
    assert_eq!(spawner.live_executor_tasks(), 0);

    let bg_stats = bg_host.replication_stats();
    assert_eq!(bg_stats.passes_completed, 0);
    assert_eq!(bg_stats.passes_failed, 0);
    assert_eq!(bg_stats.local_store_errors, 0);
    assert_eq!(bg_stats.roots_discovered, 1);
    assert_eq!(bg_stats.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(bg_stats.bytes_pulled, dag_total_bytes);
    assert_eq!(bg_stats.flushes_completed, 0);
    assert!(bg_host.last_replication_error().is_none());

    // Releasing the gate after shutdown must not resurrect work or double-count.
    bg_gate.release_ok();
    spawner.run_until_stalled();
    assert_eq!(bg_host.replication_stats(), bg_stats);
    assert!(!bg_mem.contains_durable_object(&root_cid));

    // 2. Manual reconcile_once() future suspended in flush and explicitly
    //    dropped: completed work is recorded immediately on drop, and a
    //    subsequent retry flushes the volatile objects without double-counting.
    let manual_mem = Arc::new(MemoryLocalStore::unlimited());
    let manual_store = Arc::new(FaultInjectStore::new(Arc::clone(&manual_mem)));
    let manual_peer_id = PeerId::from_static(b"manual-drop-replica");
    let manual_host = Host::new(
        HostConfig::new(manual_peer_id.clone())
            .with_known_peers([pub_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1402)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&manual_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(manual_peer_id, manual_host.peer_handler());

    let manual_gate = manual_store.gate_next_flush();
    {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut fut = pin!(manual_host.reconcile_once());
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        assert!(manual_gate.is_entered());
        assert!(!manual_mem.contains_durable_object(&root_cid));
    } // `fut` dropped here while suspended inside flush

    let m1 = manual_host.replication_stats();
    assert_eq!(m1.passes_completed, 0);
    assert_eq!(m1.passes_failed, 0);
    assert_eq!(m1.local_store_errors, 0);
    assert_eq!(m1.roots_discovered, 1);
    assert_eq!(m1.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(m1.bytes_pulled, dag_total_bytes);
    assert_eq!(m1.flushes_completed, 0);

    // Retry commits the volatile objects and records the flush and pass
    // completion cleanly without double-counting discovery or object pulls.
    let retry = block_on_ready(manual_host.reconcile_once()).unwrap();
    assert_eq!(retry.roots_discovered, 0);
    assert_eq!(retry.total_objects_pulled, 0);
    assert_eq!(retry.total_bytes_pulled, 0);
    assert_eq!(retry.flushes_completed, 1);

    let m2 = manual_host.replication_stats();
    assert_eq!(m2.passes_completed, 1);
    assert_eq!(m2.passes_failed, 0);
    assert_eq!(m2.local_store_errors, 0);
    assert_eq!(m2.roots_discovered, 1);
    assert_eq!(m2.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(m2.bytes_pulled, dag_total_bytes);
    assert_eq!(m2.flushes_completed, 1);
    assert_eq!(
        block_on_ready(manual_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
}
