//! Host lifecycle, read cancellation, and serialization of publishes, rollbacks, and cache flushes.

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use collective_host::{
    CachePolicy, DagTraversalError, HostConfig, OP_GET_OBJECT, ObjectEncryption, PublishError,
    PublishOptions, ReadError, ReadTelemetry, RollbackFailure, RollbackOperation,
};
use collective_object::{
    Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectRef, WriteEncryption,
    canonical_links_from_refs, encode_object,
};
use collective_runtime::{CancellationToken, SpawnError, TaskJoinError};
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore};
use collective_transport::{Bytes, FaultAction, PeerId};

use crate::harness::{
    ControllableStore, StallingHandler, TestNet, TestNode, block_on_ready,
    build_sample_dag_objects, encode_leaf_object, encode_test_node_payload,
    encode_three_level_chain, resolve_labels, resolve_labels_with_cancel,
};

struct DropCounter {
    drops: Arc<AtomicUsize>,
}

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn host_startup_and_shutdown_cancels_background_tasks_and_inflight_reads_cleanly() {
    let net = TestNet::new();
    let stalling_peer = PeerId::from_static(b"stalling-peer");
    net.transport
        .register_peer(stalling_peer.clone(), Arc::new(StallingHandler));

    let host = net.host(
        HostConfig::new(PeerId::from_static(b"oak")).with_known_peers([stalling_peer]),
        90,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    assert!(!host.is_running());
    assert!(!host.is_shut_down());
    assert_eq!(host.active_background_tasks(), 0);

    host.start().unwrap();
    host.start().unwrap(); // idempotent
    assert!(host.is_running());
    assert_eq!(host.active_background_tasks(), 1);

    let drops = Arc::new(AtomicUsize::new(0));
    let drops_a = Arc::clone(&drops);
    let drops_b = Arc::clone(&drops);

    let handle_a = host
        .spawn_background_with_token(move |token| async move {
            let _guard = DropCounter { drops: drops_a };
            token.cancelled().await;
        })
        .unwrap();
    let handle_b = host
        .spawn_background(async move {
            let _guard = DropCounter { drops: drops_b };
            std::future::pending::<()>().await;
        })
        .unwrap();

    net.spawner.run_until_stalled();
    assert_eq!(host.active_background_tasks(), 3);
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    let missing_ref = ObjectRef::public(Cid::from_draft_sha256(b"inflight-root"));
    let mut read_fut = pin!(resolve_labels(&host, &missing_ref, &["branch-a", "slot-0"]));
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);
    assert!(matches!(read_fut.as_mut().poll(&mut cx), Poll::Pending));

    host.shutdown();
    host.shutdown(); // idempotent

    assert!(host.is_shut_down());
    assert!(!host.is_running());
    assert!(host.cancellation_token().is_cancelled());
    assert_eq!(host.active_background_tasks(), 0);
    assert_eq!(net.spawner.live_executor_tasks(), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    assert_eq!(block_on_ready(handle_a), Err(TaskJoinError::Cancelled));
    assert_eq!(block_on_ready(handle_b), Err(TaskJoinError::Cancelled));

    let cancelled_read = match read_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap_err(),
        Poll::Pending => panic!("in-flight read should cancel immediately on shutdown"),
    };
    assert!(cancelled_read.is_cancelled());
    assert_eq!(host.start(), Err(SpawnError::Closed));
    assert_eq!(
        host.spawn_background(async {}).unwrap_err(),
        SpawnError::Closed
    );
    assert_eq!(
        block_on_ready(host.write_object(
            &[],
            b"after-shutdown",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
            true,
        )),
        Err(PublishError::ShutDown)
    );
    assert_eq!(
        block_on_ready(host.publish_dag(Vec::new(), missing_ref.clone(), &PublishOptions::new())),
        Err(PublishError::ShutDown)
    );
    assert!(
        block_on_ready(resolve_labels(&host, &missing_ref, &["branch-a", "slot-0"]))
            .unwrap_err()
            .is_cancelled()
    );
}

#[test]
fn caller_cancellation_mid_read_preserves_accumulated_telemetry() {
    let net = TestNet::new();
    let (_oak, oak_store, dag) = net.publish_sample_public(PeerId::from_static(b"oak"), 95, false);
    let r1_ref = dag.published.root_ref;
    let r1_bytes = block_on_ready(oak_store.get_object(r1_ref.cid())).unwrap();

    // First call (root) returns immediately via injected bytes; second call (branch-a) stalls.
    let peer_id = PeerId::from_static(b"half-stalling");
    net.transport
        .register_peer(peer_id.clone(), Arc::new(StallingHandler));
    net.transport.inject_next_fault(
        Some(peer_id.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::ReturnBytes(Bytes::from(r1_bytes.to_vec())),
    );

    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine")).with_known_peers([peer_id]),
        96,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let caller_cancel = CancellationToken::new();
    let mut read_fut = pin!(resolve_labels_with_cancel(
        &pine,
        &r1_ref,
        &["branch-a", "slot-0"],
        caller_cancel.clone()
    ));
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);
    assert!(matches!(read_fut.as_mut().poll(&mut cx), Poll::Pending));

    caller_cancel.cancel();
    let err = match read_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap_err(),
        Poll::Pending => {
            panic!("resolve_dag_path_with_cancel should resolve immediately on cancel")
        }
    };
    assert_eq!(
        err,
        DagTraversalError::Read {
            depth: 1,
            source: ReadError::Cancelled {
                telemetry: ReadTelemetry {
                    local_hits: 0,
                    remote_fetches: 1,
                    corrupt_rejections: 0,
                    bytes_fetched: r1_bytes.len() as u64,
                },
            },
        }
    );
}

#[test]
fn concurrent_publishes_sharing_child_and_cache_flushes_are_serialized() {
    let net = TestNet::new();
    let shared_payload = b"shared-opaque-leaf-node";

    let (objs_a, p1_cid, b_a_cid, r_a_cid) = encode_three_level_chain("dag-a", shared_payload);
    let (objs_b, p1_cid_b, b_b_cid, r_b_cid) = encode_three_level_chain("dag-b", shared_payload);
    assert_eq!(p1_cid, p1_cid_b);
    assert_ne!(b_a_cid, b_b_cid);

    // Case 1: Failing publish A enters first (writes shared leaf, stalls on mid_a)
    // while succeeding publish B starts concurrently. B must serialize behind A
    // so A's rollback cannot delete B's shared leaf.
    let mem_1 = Arc::new(MemoryLocalStore::unlimited());
    let store_1 = Arc::new(ControllableStore::new(Arc::clone(&mem_1)));
    let host_1 = net.host(
        HostConfig::new(PeerId::from_static(b"oak-1")),
        110,
        Arc::clone(&store_1) as Arc<dyn LocalStore>,
    );

    let default_opts = PublishOptions::new();
    let gate_a = store_1.gate_put(b_a_cid.clone());
    let mut pub_a = pin!(host_1.publish_dag(
        objs_a.clone(),
        ObjectRef::public(r_a_cid.clone()),
        &default_opts,
    ));
    let mut pub_b = pin!(host_1.publish_dag(
        objs_b.clone(),
        ObjectRef::public(r_b_cid.clone()),
        &default_opts,
    ));
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);

    assert!(matches!(pub_a.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gate_a.is_entered());
    assert!(block_on_ready(mem_1.contains_object(&p1_cid)).unwrap());

    // B blocks on the write gate instead of interleaving into A's uncommitted writes.
    assert!(matches!(pub_b.as_mut().poll(&mut cx), Poll::Pending));
    assert!(!block_on_ready(mem_1.contains_object(&b_b_cid)).unwrap());

    // Fail A: A rolls back leaf and releases the write gate.
    gate_a.release_err(LocalStoreError::Io("disk full on A".into()));
    let res_a = match pub_a.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res,
        Poll::Pending => panic!("publish A should complete after gate release"),
    };
    assert!(matches!(
        res_a,
        Err(PublishError::LocalStore(LocalStoreError::Io(_)))
    ));
    assert!(!block_on_ready(mem_1.contains_object(&p1_cid)).unwrap());

    // B now acquires the gate, inserts leaf + mid_b + root_b, pins, and flushes.
    let published_b = match pub_b.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("publish B should succeed once A releases write gate"),
    };

    // Another flush and an offline read confirm B remains completely intact.
    block_on_ready(mem_1.flush()).unwrap();
    let outcome_b = block_on_ready(resolve_labels(
        &host_1,
        &published_b.root_ref,
        &["dag-b", "dag-b-slot"],
    ))
    .unwrap();
    assert_eq!(outcome_b.value, shared_payload);
    assert_eq!(outcome_b.telemetry.local_hits, 3);

    // Case 2: Reverse order — succeeding publish B enters first, failing
    // publish A waits behind B, then A sees leaf already present and must not
    // delete leaf during A's rollback.
    let mem_2 = Arc::new(MemoryLocalStore::unlimited());
    let store_2 = Arc::new(ControllableStore::new(Arc::clone(&mem_2)));
    let host_2 = net.host(
        HostConfig::new(PeerId::from_static(b"oak-2")),
        111,
        Arc::clone(&store_2) as Arc<dyn LocalStore>,
    );

    let gate_b = store_2.gate_put(b_b_cid);
    store_2.fail_put(
        b_a_cid.clone(),
        LocalStoreError::Io("injected A failure".into()),
    );
    let mut pub_b2 = pin!(host_2.publish_dag(objs_b, ObjectRef::public(r_b_cid), &default_opts,));
    let mut pub_a2 = pin!(host_2.publish_dag(
        objs_a.clone(),
        ObjectRef::public(r_a_cid.clone()),
        &default_opts,
    ));

    assert!(matches!(pub_b2.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gate_b.is_entered());
    assert!(matches!(pub_a2.as_mut().poll(&mut cx), Poll::Pending));

    gate_b.release_ok();
    let published_b2 = match pub_b2.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("publish B2 should finish after gate release"),
    };
    let res_a2 = match pub_a2.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res,
        Poll::Pending => panic!("publish A2 should fail cleanly after B2 finishes"),
    };
    assert!(matches!(
        res_a2,
        Err(PublishError::LocalStore(LocalStoreError::Io(_)))
    ));

    block_on_ready(mem_2.flush()).unwrap();
    let outcome_b2 = block_on_ready(resolve_labels(
        &host_2,
        &published_b2.root_ref,
        &["dag-b", "dag-b-slot"],
    ))
    .unwrap();
    assert_eq!(outcome_b2.value, shared_payload);
    assert_eq!(outcome_b2.telemetry.local_hits, 3);

    // Case 3: Concurrent OpportunisticDurable read must not cache or flush
    // uncommitted intermediate publish writes while publish A is in flight.
    let remote_id = PeerId::from_static(b"remote-oak");
    let (_remote_host, _remote_store, remote_dag) =
        net.publish_sample_public(remote_id.clone(), 112, true);

    let mem_3 = Arc::new(MemoryLocalStore::unlimited());
    let store_3 = Arc::new(ControllableStore::new(Arc::clone(&mem_3)));
    let host_3 = net.host(
        HostConfig::new(PeerId::from_static(b"pine-3"))
            .with_known_peers([remote_id])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        113,
        Arc::clone(&store_3) as Arc<dyn LocalStore>,
    );

    let gate_a3 = store_3.gate_put(b_a_cid);
    let mut pub_a3 = pin!(host_3.publish_dag(objs_a, ObjectRef::public(r_a_cid), &default_opts,));
    let mut read_r = pin!(resolve_labels(
        &host_3,
        &remote_dag.published.root_ref,
        &["branch-a", "slot-0"]
    ));

    assert!(matches!(pub_a3.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gate_a3.is_entered());
    assert!(block_on_ready(mem_3.contains_object(&p1_cid)).unwrap());
    assert_eq!(mem_3.usage_snapshot().durable_object_bytes, 0);

    // Remote read fetches root and waits on the write gate before caching/flushing.
    assert!(matches!(read_r.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(mem_3.usage_snapshot().durable_object_bytes, 0);

    // Fail A: A rolls back leaf; then R completes its cache writes and durable flush.
    gate_a3.release_err(LocalStoreError::Io("publish A aborted".into()));
    assert!(matches!(
        pub_a3.as_mut().poll(&mut cx),
        Poll::Ready(Err(PublishError::LocalStore(LocalStoreError::Io(_))))
    ));
    let outcome_r = match read_r.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("read should complete once publish releases write gate"),
    };
    assert_eq!(outcome_r.value, b"payload-alpha-zero-1890");
    assert!(!block_on_ready(mem_3.contains_object(&p1_cid)).unwrap());
    assert!(!mem_3.usage_snapshot().has_unflushed_changes);
}

#[test]
fn publish_rolls_back_newly_written_objects_when_capacity_is_exceeded() {
    let net = TestNet::new();
    let existing = encode_leaf_object(b"existing-pinned");
    let budget = (existing.raw_bytes().len() as u64)
        + collective_storage::pin_record_bytes(existing.cid())
        + 80;
    let store = Arc::new(MemoryLocalStore::new(budget));
    block_on_ready(store.put_object(existing.cid(), Arc::from(existing.raw_bytes()))).unwrap();
    block_on_ready(store.pin_object(existing.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();
    let before = block_on_ready(store.storage_usage()).unwrap();

    let host = net.host(
        HostConfig::new(PeerId::from_static(b"oak")),
        71,
        Arc::clone(&store),
    );
    let built = build_sample_dag_objects(&host, ObjectEncryption::Public, CompressionCodec::NONE);
    let err =
        block_on_ready(host.publish_dag(built.objects, built.root_ref, &PublishOptions::new()))
            .unwrap_err();
    assert!(matches!(
        err,
        PublishError::LocalStore(LocalStoreError::CapacityExceeded { .. })
    ));
    assert_eq!(block_on_ready(store.storage_usage()).unwrap(), before);
    assert!(block_on_ready(store.is_pinned(existing.cid())).unwrap());
}

#[test]
fn publish_rollback_preserves_preexisting_pins_and_reports_incomplete_cleanup() {
    let net = TestNet::new();
    let p1_obj = encode_leaf_object(b"leaf-1 pre-pinned before bytes arrive.");
    let p2_obj = encode_leaf_object(b"leaf-2 unpinned and should be cleaned up.");
    let mut branch_children = BTreeMap::new();
    branch_children.insert("slot-0".to_owned(), p1_obj.public_ref());
    branch_children.insert("slot-1".to_owned(), p2_obj.public_ref());
    let branch_links = canonical_links_from_refs(branch_children.values());
    let branch_obj = encode_object(
        &branch_links,
        &encode_test_node_payload(&TestNode::Branch(branch_children)),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let root_ref = branch_obj.public_ref();

    // Case 1: leaf-1 is pre-pinned while absent. Budget fits leaf-1 + leaf-2 + pin record,
    // so parent write fails with CapacityExceeded. Rollback must preserve leaf-1's
    // pre-existing pin, delete unpinned leaf-2, and report IncompleteRollback.
    let budget = collective_storage::pin_record_bytes(p1_obj.cid())
        + (p1_obj.raw_bytes().len() as u64)
        + (p2_obj.raw_bytes().len() as u64)
        + 8;
    let mem_1 = Arc::new(MemoryLocalStore::new(budget));
    block_on_ready(mem_1.pin_object(p1_obj.cid())).unwrap();
    block_on_ready(mem_1.flush()).unwrap();
    assert!(!block_on_ready(mem_1.contains_object(p1_obj.cid())).unwrap());
    assert!(block_on_ready(mem_1.is_pinned(p1_obj.cid())).unwrap());

    let host_1 = net.host(
        HostConfig::new(PeerId::from_static(b"oak-prepin")),
        120,
        Arc::clone(&mem_1) as Arc<dyn LocalStore>,
    );
    let err = block_on_ready(host_1.publish_dag(
        vec![p1_obj.clone(), p2_obj.clone(), branch_obj],
        root_ref,
        &PublishOptions::new(),
    ))
    .unwrap_err();
    assert!(err.is_incomplete_rollback());
    match err {
        PublishError::IncompleteRollback {
            source,
            cleanup_errors,
        } => {
            assert!(matches!(source, LocalStoreError::CapacityExceeded { .. }));
            assert_eq!(
                cleanup_errors,
                vec![RollbackFailure {
                    cid: p1_obj.cid().clone(),
                    operation: RollbackOperation::DeleteObject,
                    error: LocalStoreError::Pinned(p1_obj.cid().clone()),
                }]
            );
        }
        other => panic!("expected PublishError::IncompleteRollback, got {other:?}"),
    }
    // Pre-existing pin is preserved, leaf-1 remains stored, and unpinned leaf-2 was cleaned up.
    assert!(block_on_ready(mem_1.is_pinned(p1_obj.cid())).unwrap());
    assert!(block_on_ready(mem_1.contains_object(p1_obj.cid())).unwrap());
    assert!(!block_on_ready(mem_1.contains_object(p2_obj.cid())).unwrap());

    // Case 2: Injected I/O errors during rollback unpin_object and delete_object
    // are reported explicitly alongside the original flush error while remaining
    // unpinned objects are still cleaned up.
    let (solo_objs, solo_p1_cid, solo_b1_cid, solo_r1_cid) =
        encode_three_level_chain("solo", b"solo-opaque-leaf-bytes");

    let mem_2 = Arc::new(MemoryLocalStore::unlimited());
    let store_2 = Arc::new(ControllableStore::new(Arc::clone(&mem_2)));
    store_2.fail_next_flush(LocalStoreError::Io("flush failed".into()));
    store_2.fail_unpin(
        solo_r1_cid.clone(),
        LocalStoreError::Io("unpin failed".into()),
    );
    store_2.fail_delete(
        solo_p1_cid.clone(),
        LocalStoreError::Io("delete failed".into()),
    );

    let host_2 = net.host(
        HostConfig::new(PeerId::from_static(b"oak-io")),
        121,
        Arc::clone(&store_2) as Arc<dyn LocalStore>,
    );
    let err2 = block_on_ready(host_2.publish_dag(
        solo_objs,
        ObjectRef::public(solo_r1_cid.clone()),
        &PublishOptions::new(),
    ))
    .unwrap_err();
    match err2 {
        PublishError::IncompleteRollback {
            source,
            cleanup_errors,
        } => {
            assert_eq!(source, LocalStoreError::Io("flush failed".into()));
            assert_eq!(
                cleanup_errors,
                vec![
                    RollbackFailure {
                        cid: solo_r1_cid.clone(),
                        operation: RollbackOperation::Unpin,
                        error: LocalStoreError::Io("unpin failed".into()),
                    },
                    RollbackFailure {
                        cid: solo_r1_cid.clone(),
                        operation: RollbackOperation::DeleteObject,
                        error: LocalStoreError::Pinned(solo_r1_cid.clone()),
                    },
                    RollbackFailure {
                        cid: solo_p1_cid.clone(),
                        operation: RollbackOperation::DeleteObject,
                        error: LocalStoreError::Io("delete failed".into()),
                    },
                ]
            );
        }
        other => panic!("expected PublishError::IncompleteRollback, got {other:?}"),
    }
    // Unpinned mid node had no cleanup fault and was deleted cleanly.
    assert!(!block_on_ready(mem_2.contains_object(&solo_b1_cid)).unwrap());
    assert!(block_on_ready(mem_2.contains_object(&solo_p1_cid)).unwrap());
    assert!(block_on_ready(mem_2.is_pinned(&solo_r1_cid)).unwrap());
}

#[test]
fn read_cancellation_and_shutdown_interrupt_stalled_local_store_operations() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak-src");
    let (_oak, oak_store, dag) = net.publish_sample_public(oak_id.clone(), 130, true);
    let r1_ref = dag.published.root_ref;
    let r1_cid = r1_ref.cid().clone();
    let b1_cid = dag.branch_refs["branch-a"].cid().clone();
    let p1_cid = dag.leaf_refs["branch-a"]["slot-0"].cid().clone();

    let r1_bytes = block_on_ready(oak_store.get_object(&r1_cid)).unwrap();
    let b1_bytes = block_on_ready(oak_store.get_object(&b1_cid)).unwrap();
    let p1_bytes = block_on_ready(oak_store.get_object(&p1_cid)).unwrap();
    let all_bytes_len = (r1_bytes.len() + b1_bytes.len() + p1_bytes.len()) as u64;

    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);

    // 1. Stalled LocalStore::get_object on leaf:
    //    (a) caller cancellation + ready-after-cancel race returns Cancelled (never Ok),
    //    (b) host shutdown returns Cancelled immediately.
    let make_populated_store = || {
        let mem = Arc::new(MemoryLocalStore::unlimited());
        block_on_ready(mem.put_object(&r1_cid, Arc::clone(&r1_bytes))).unwrap();
        block_on_ready(mem.put_object(&b1_cid, Arc::clone(&b1_bytes))).unwrap();
        block_on_ready(mem.put_object(&p1_cid, Arc::clone(&p1_bytes))).unwrap();
        block_on_ready(mem.flush()).unwrap();
        Arc::new(ControllableStore::new(mem))
    };

    {
        let store = make_populated_store();
        let host = net.host(
            HostConfig::new(PeerId::from_static(b"local-get-cancel")),
            131,
            Arc::clone(&store) as Arc<dyn LocalStore>,
        );
        let gate = store.gate_get(p1_cid.clone());
        let cancel = CancellationToken::new();
        let mut fut = pin!(resolve_labels_with_cancel(
            &host,
            &r1_ref,
            &["branch-a", "slot-0"],
            cancel.clone()
        ));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(gate.is_entered());

        // Cancel FIRST, then also release the stalled leaf lookup with Ok(()) so
        // both futures are ready — select_biased must still return Cancelled.
        cancel.cancel();
        gate.release_ok();
        let err = match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap_err(),
            Poll::Pending => panic!("cancelled get_object should resolve immediately"),
        };
        assert_eq!(
            err,
            DagTraversalError::Read {
                depth: 2,
                source: ReadError::Cancelled {
                    telemetry: ReadTelemetry {
                        local_hits: 2,
                        remote_fetches: 0,
                        corrupt_rejections: 0,
                        bytes_fetched: 0,
                    },
                },
            }
        );
    }

    {
        let store = make_populated_store();
        let host = net.host(
            HostConfig::new(PeerId::from_static(b"local-get-shutdown")),
            132,
            Arc::clone(&store) as Arc<dyn LocalStore>,
        );
        let gate = store.gate_get(p1_cid.clone());
        let mut fut = pin!(resolve_labels(&host, &r1_ref, &["branch-a", "slot-0"]));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(gate.is_entered());

        host.shutdown();
        let err = match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap_err(),
            Poll::Pending => panic!("shutdown during get_object should resolve immediately"),
        };
        assert_eq!(
            err,
            DagTraversalError::Read {
                depth: 2,
                source: ReadError::Cancelled {
                    telemetry: ReadTelemetry {
                        local_hits: 2,
                        remote_fetches: 0,
                        corrupt_rejections: 0,
                        bytes_fetched: 0,
                    },
                },
            }
        );
    }

    // 2. Stalled LocalStore::put_object (opportunistic cache write) on leaf:
    //    (a) caller cancellation + ready-after-cancel race returns Cancelled (never Ok),
    //    (b) host shutdown returns Cancelled immediately.
    {
        let mem = Arc::new(MemoryLocalStore::unlimited());
        let store = Arc::new(ControllableStore::new(mem));
        let host = net.host(
            HostConfig::new(PeerId::from_static(b"cache-put-cancel"))
                .with_known_peers([oak_id.clone()])
                .with_cache_policy(CachePolicy::Opportunistic),
            133,
            Arc::clone(&store) as Arc<dyn LocalStore>,
        );
        let gate = store.gate_put(p1_cid);
        let cancel = CancellationToken::new();
        let mut fut = pin!(resolve_labels_with_cancel(
            &host,
            &r1_ref,
            &["branch-a", "slot-0"],
            cancel.clone()
        ));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(gate.is_entered());

        cancel.cancel();
        gate.release_ok();
        let err = match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap_err(),
            Poll::Pending => panic!("cancelled cache put_object should resolve immediately"),
        };
        assert_eq!(
            err,
            DagTraversalError::Read {
                depth: 2,
                source: ReadError::Cancelled {
                    telemetry: ReadTelemetry {
                        local_hits: 0,
                        remote_fetches: 3,
                        corrupt_rejections: 0,
                        bytes_fetched: all_bytes_len,
                    },
                },
            }
        );
    }

    {
        let mem = Arc::new(MemoryLocalStore::unlimited());
        let store = Arc::new(ControllableStore::new(mem));
        let host = net.host(
            HostConfig::new(PeerId::from_static(b"cache-put-shutdown"))
                .with_known_peers([oak_id.clone()])
                .with_cache_policy(CachePolicy::Opportunistic),
            134,
            Arc::clone(&store) as Arc<dyn LocalStore>,
        );
        let gate = store.gate_put(r1_cid);
        let mut fut = pin!(resolve_labels(&host, &r1_ref, &["branch-a", "slot-0"]));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(gate.is_entered());

        host.shutdown();
        let err = match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap_err(),
            Poll::Pending => panic!("shutdown during cache put_object should resolve immediately"),
        };
        assert_eq!(
            err,
            DagTraversalError::Read {
                depth: 0,
                source: ReadError::Cancelled {
                    telemetry: ReadTelemetry {
                        local_hits: 0,
                        remote_fetches: 1,
                        corrupt_rejections: 0,
                        bytes_fetched: r1_bytes.len() as u64,
                    },
                },
            }
        );
    }

    // 3. Stalled LocalStore::flush (CachePolicy::OpportunisticDurable):
    //    (a) caller cancellation + ready-after-cancel race returns Cancelled (never Ok),
    //    (b) host shutdown returns Cancelled immediately.
    {
        let mem = Arc::new(MemoryLocalStore::unlimited());
        let store = Arc::new(ControllableStore::new(mem));
        let host = net.host(
            HostConfig::new(PeerId::from_static(b"durable-flush-cancel"))
                .with_known_peers([oak_id.clone()])
                .with_cache_policy(CachePolicy::OpportunisticDurable),
            135,
            Arc::clone(&store) as Arc<dyn LocalStore>,
        );
        let gate = store.gate_next_flush();
        let cancel = CancellationToken::new();
        let mut fut = pin!(resolve_labels_with_cancel(
            &host,
            &r1_ref,
            &["branch-a", "slot-0"],
            cancel.clone()
        ));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(gate.is_entered());

        cancel.cancel();
        gate.release_ok();
        let err = match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap_err(),
            Poll::Pending => panic!("cancelled durable flush should resolve immediately"),
        };
        assert_eq!(
            err,
            DagTraversalError::Read {
                depth: 2,
                source: ReadError::Cancelled {
                    telemetry: ReadTelemetry {
                        local_hits: 0,
                        remote_fetches: 3,
                        corrupt_rejections: 0,
                        bytes_fetched: all_bytes_len,
                    },
                },
            }
        );
    }

    {
        let mem = Arc::new(MemoryLocalStore::unlimited());
        let store = Arc::new(ControllableStore::new(mem));
        let host = net.host(
            HostConfig::new(PeerId::from_static(b"durable-flush-shutdown"))
                .with_known_peers([oak_id])
                .with_cache_policy(CachePolicy::OpportunisticDurable),
            136,
            Arc::clone(&store) as Arc<dyn LocalStore>,
        );
        let gate = store.gate_next_flush();
        let mut fut = pin!(resolve_labels(&host, &r1_ref, &["branch-a", "slot-0"]));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(gate.is_entered());

        host.shutdown();
        let err = match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap_err(),
            Poll::Pending => panic!("shutdown during durable flush should resolve immediately"),
        };
        assert_eq!(
            err,
            DagTraversalError::Read {
                depth: 2,
                source: ReadError::Cancelled {
                    telemetry: ReadTelemetry {
                        local_hits: 0,
                        remote_fetches: 3,
                        corrupt_rejections: 0,
                        bytes_fetched: all_bytes_len,
                    },
                },
            }
        );
    }
}
