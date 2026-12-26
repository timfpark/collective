//! Concurrent storage reservations, cache guards, and rollback during shard operations.

use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_host::{
    CachePolicy, CommitOptions, FetchedShardObject, FetchedShardObjectBatch, Host,
    ObjectEncryption, RetireOptions, SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_QUARANTINE_NAMESPACE,
    SHARD_RETENTION_NAMESPACE, ShardAdmissionError, ShardAdmissionOptions, ShardQuarantineReason,
    ShardRetentionStatus, ShardRollbackOperation,
};
use collective_object::{
    Cid, CompressionCodec, FormatPolicy, ShardBounds, ShardFormat, ShardId, build_shard,
};
use collective_runtime::{CancellationToken, Clock, ManualClock};
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore, ShardVerificationError};
use collective_transport::{Bytes, LoopbackPeerTransport};

use crate::harness::{
    GatedFetchSource, GatedLocalStore, OakCedarFixture, RecordingFetchSource, ScriptedFetchSource,
    ScriptedObjectReply, StoreOpGate, block_on_ready, encode_exact_len_object, entry,
    expected_new_shard_metadata_bytes, make_host, peer,
};

#[test]
fn admission_rollback_preserves_history_commit_and_replication_owners_added_between_batches() {
    let f = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock.clone()));
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = make_host("oak", Vec::new(), transport, clock, store.clone());
    let history = encode_exact_len_object(std::slice::from_ref(f.d.cid()), 128, 0xAB);
    block_on_ready(host.write_objects([history.clone()], &[])).unwrap();

    // Return the four objects below R1, then stall the fetch of R1 itself.
    let source = ScriptedFetchSource::new(f.fetch_source("cedar"));
    let items = [&f.n1, &f.d, &f.l1, &f.l2]
        .into_iter()
        .map(|o| FetchedShardObject::new(o.cid().clone(), Bytes::copy_from_slice(o.raw_bytes())))
        .collect();
    source.object_replies.lock().unwrap().extend([
        ScriptedObjectReply::Batch(FetchedShardObjectBatch::batch(Some(peer("cedar")), items)),
        ScriptedObjectReply::Pending,
    ]);
    let opts = ShardAdmissionOptions::new();
    let cancel = CancellationToken::new();
    let mut admission =
        pin!(host.admit_shard_with_cancel(f.s1.shard_id(), &source, &opts, cancel.clone()));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(admission.as_mut().poll(&mut cx).is_pending());
    assert!(block_on_ready(store.contains_object(f.n1.cid())).unwrap());

    block_on_ready(host.pin_history_root(b"archive", history.cid())).unwrap();
    let commit = block_on_ready(host.commit_edition(
        Vec::new(),
        f.l1.public_ref(),
        "offline",
        &CommitOptions::new().with_pin_roots(false),
    ))
    .unwrap();
    assert!(host.track_root(f.l2.cid().clone()));
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());
    cancel.cancel();
    assert!(matches!(
        admission.as_mut().poll(&mut cx),
        Poll::Ready(Err(ShardAdmissionError::Cancelled { .. }))
    ));
    assert!(!block_on_ready(store.contains_object(f.n1.cid())).unwrap());
    for root in [history.cid(), commit.commit_ref.cid(), f.l2.cid()] {
        assert!(
            block_on_ready(host.root_completeness(root))
                .unwrap()
                .is_complete_copy()
        );
    }
    assert_eq!(host.active_shard_reserved_bytes(), 0);
}

fn gated_replication_pair() -> (Host, Host, Arc<GatedLocalStore>) {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock.clone()));
    let cedar = make_host(
        "cedar",
        Vec::new(),
        transport.clone(),
        clock.clone(),
        Arc::new(MemoryLocalStore::unlimited()),
    );
    transport.register_peer(peer("cedar"), cedar.peer_handler());
    let store = Arc::new(GatedLocalStore::new(
        Arc::new(MemoryLocalStore::unlimited()),
    ));
    let oak = make_host("oak", vec![peer("cedar")], transport, clock, store.clone());
    (cedar, oak, store)
}

#[test]
fn release_preserves_exact_in_flight_writes_until_the_untracked_pass_exits() {
    let f = OakCedarFixture::build();
    let (cedar, host, store) = gated_replication_pair();
    block_on_ready(cedar.write_objects([f.n2.clone()], &[])).unwrap();
    let read = StoreOpGate::new(None);
    store.set_get_object_gate(f.d.cid().min(f.l3.cid()).clone(), read.clone());
    assert!(host.volunteer_root(f.n2.cid().clone()));
    let mut pass = pin!(host.reconcile_once());
    assert!(
        pass.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(read.is_paused());
    assert!(host.untrack_root(f.n2.cid()));

    // The pass wrote only N2. S2 reuses it and adds D and L3 itself.
    block_on_ready(host.admit_shard(
        f.s2.shard_id(),
        &f.fetch_source("cedar"),
        &ShardAdmissionOptions::new(),
    ))
    .unwrap();
    let released = block_on_ready(host.release_shard(f.s2.shard_id())).unwrap();
    assert_eq!(released.preserved_objects, [f.n2.cid().clone()]);
    assert_eq!(released.deleted_objects.len(), 2);
    read.release();
    block_on_ready(pass).unwrap();
    let gc = block_on_ready(host.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(gc.deleted_cids, [f.n2.cid().clone()]);
}

#[test]
fn stale_replication_cleanup_respects_cache_guards_and_deduplicated_admission_objects() {
    let f = OakCedarFixture::build();
    let (cedar, host, store) = gated_replication_pair();
    // BFS reaches D via N1 only after storing all direct children.
    let archived = encode_exact_len_object(&[], 128, 0xAD);
    block_on_ready(host.pin_history_root(b"archive", archived.cid())).unwrap();
    let root = encode_exact_len_object(
        &[
            f.n1.cid().clone(),
            f.l1.cid().clone(),
            f.l2.cid().clone(),
            f.l3.cid().clone(),
            archived.cid().clone(),
        ],
        500,
        0xAC,
    );
    block_on_ready(cedar.write_objects(
        [
            root.clone(),
            f.n1.clone(),
            f.l1.clone(),
            f.l2.clone(),
            f.l3.clone(),
            f.d.clone(),
            archived.clone(),
        ],
        &[],
    ))
    .unwrap();
    assert!(host.volunteer_root(root.cid().clone()));
    let read = StoreOpGate::new(None);
    store.set_get_object_gate(f.d.cid().clone(), read.clone());
    let mut cx = Context::from_waker(Waker::noop());
    let mut pass = pin!(host.reconcile_once());
    assert!(pass.as_mut().poll(&mut cx).is_pending());
    assert!(read.is_paused());
    assert!(!block_on_ready(store.is_object_durable(f.l3.cid())).unwrap());

    let cache = block_on_ready(host.reserve_cache_cids([f.l1.cid().clone()])).unwrap();
    assert_eq!(cache.cids(), std::slice::from_ref(f.l1.cid()));
    let source = GatedFetchSource::new(f.fetch_source("cedar"));
    let opts = ShardAdmissionOptions::new();
    let mut admission = pin!(host.admit_shard(f.s2.shard_id(), &source, &opts));
    assert!(admission.as_mut().poll(&mut cx).is_pending());
    assert!(source.is_paused());

    assert!(host.untrack_root(root.cid()));
    let inspect = StoreOpGate::new(None);
    store.push_pinned_cids_gate(inspect.clone());
    let delete = StoreOpGate::new(None);
    store.set_delete_object_gate(root.cid().clone(), delete.clone());
    read.release();
    assert!(pass.as_mut().poll(&mut cx).is_pending());
    assert!(inspect.is_paused());
    let _guard = host.reserve_cached_object(f.l2.cid().clone()).unwrap();
    inspect.release();
    assert!(pass.as_mut().poll(&mut cx).is_pending());
    assert!(delete.is_paused());
    assert!(host.reserve_cached_object(root.cid().clone()).is_none());
    delete.release();
    assert!(matches!(pass.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    assert!(!block_on_ready(store.contains_object(root.cid())).unwrap());
    assert!(!block_on_ready(store.contains_object(f.n1.cid())).unwrap());
    for leaf in [&f.l1, &f.l2, &f.l3, &archived] {
        assert!(block_on_ready(store.contains_object(leaf.cid())).unwrap());
    }
    source.release();
    let outcome = block_on_ready(admission).unwrap();
    assert!(outcome.deduplicated_objects.contains(f.l3.cid()));
    assert!(block_on_ready(host.is_shard_durably_retained(f.s2.shard_id())).unwrap());
}

#[test]
fn concurrent_reservations_never_breach_budget_or_evict_pins_and_guard_rollback() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);

    // Pin an independent object (800 B) that must NEVER be evicted.
    let pinned_obj = encode_exact_len_object(&[], 800, 0x99);
    let pin_overhead = 800 + collective_storage::pin_record_bytes(pinned_obj.cid());

    // Budget fits pinned_obj + S1 + 1,000 B spare, which is LESS than S1 + S2!
    let budget = pin_overhead + 5_900 + meta_s1 + 1_000;
    let store = Arc::new(MemoryLocalStore::new(budget));
    block_on_ready(store.put_object(pinned_obj.cid(), Arc::from(pinned_obj.raw_bytes()))).unwrap();
    block_on_ready(store.pin_object(pinned_obj.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();

    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host(
        "oak",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store),
    );

    let gated_s1 = GatedFetchSource::new(fixture.fetch_source("cedar"));
    let src_s2 = fixture.fetch_source("cedar");
    let opts = ShardAdmissionOptions::new();

    let mut fut_s1 = pin!(oak.admit_shard(fixture.s1.shard_id(), &gated_s1, &opts));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Poll S1 until Stage 2c commits reservation and pauses on Stage 3 fetch.
    assert!(matches!(fut_s1.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gated_s1.is_paused());
    assert_eq!(oak.active_shard_reserved_bytes(), 5_900 + meta_s1);

    // Duplicate concurrent admission of the exact same S1 is rejected cleanly.
    let dup_err = block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src_s2, &opts))
        .expect_err("duplicate concurrent admission of same ShardId must fail");
    assert!(matches!(
        dup_err,
        ShardAdmissionError::AdmissionInProgress { .. }
    ));

    // Concurrent admission of S2 sees only 1,000 B unreserved headroom ->
    // declines immediately with CapacityExceeded without touching S1 or pins!
    let s2_err = block_on_ready(oak.admit_shard(fixture.s2.shard_id(), &src_s2, &opts))
        .expect_err("concurrent S2 exceeding unreserved headroom must decline");
    match s2_err {
        ShardAdmissionError::LocalStore {
            source:
                LocalStoreError::CapacityExceeded {
                    requested_bytes,
                    available_bytes,
                    budget_bytes,
                },
            ..
        } => {
            assert_eq!(requested_bytes, 4_400 + meta_s2);
            assert_eq!(available_bytes, 1_000);
            assert_eq!(budget_bytes, budget);
        }
        other => panic!("expected CapacityExceeded, got {other:?}"),
    }
    assert!(!block_on_ready(oak.is_shard_quarantined(fixture.s2.shard_id())).unwrap());
    assert!(block_on_ready(store.is_pinned(pinned_obj.cid())).unwrap());
    assert!(store.contains_durable_object(pinned_obj.cid()));

    // Opportunistic read caching of a 1,500 B object (> 1,000 B unreserved
    // headroom) must NOT steal S1's reserved bytes!
    let remote_leaf = encode_exact_len_object(&[], 1_500, 0x77);
    let remote_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(remote_store.put_object(remote_leaf.cid(), Arc::from(remote_leaf.raw_bytes())))
        .unwrap();
    block_on_ready(remote_store.flush()).unwrap();
    let cedar = make_host(
        "cedar",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&remote_store),
    );
    transport.register_peer(peer("cedar"), cedar.peer_handler());
    oak.set_known_peers([peer("cedar")]);
    assert_eq!(oak.config().cache_policy, CachePolicy::Opportunistic);
    let fetched = block_on_ready(oak.fetch_object_bytes(remote_leaf.cid())).unwrap();
    assert_eq!(fetched.raw_bytes.len(), 1_500);
    // Remote leaf was NOT cached because it would have stolen S1's reservation!
    assert!(!block_on_ready(store.contains_object(remote_leaf.cid())).unwrap());

    // Now unblock S1 — S1 finishes cleanly within budget with pin untouched!
    gated_s1.release();
    let s1_out = match fut_s1.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.expect("S1 finishes after gate opens"),
        Poll::Pending => panic!("S1 should complete once gate opens"),
    };
    assert_eq!(s1_out.accepted_storage_delta_bytes, 5_900 + meta_s1);
    assert_eq!(oak.active_shard_reserved_bytes(), 0);
    assert!(store.usage_snapshot().is_within_budget());
    assert!(block_on_ready(store.is_pinned(pinned_obj.cid())).unwrap());
    assert!(block_on_ready(store.get_object(pinned_obj.cid())).is_ok());

    // Case B: Concurrent S1_bad (which writes shared D + N1, then fails Stage 4
    // with OmittedChild!) and S2 (paused mid-Stage 3 with an active reservation
    // covering D). S1_bad's rollback must delete N1 while PRESERVING shared D
    // for S2, and S2 must then finish cleanly with D intact!
    let store2 = Arc::new(MemoryLocalStore::new(20_000));
    let oak2 = make_host(
        "oak2",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store2),
    );

    // S1_bad owns {D, N1} with entry_roots=[N1] and stop_boundaries=[] (omits L1, L2!).
    let s1_bad = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(fixture.d.cid(), 1_000), entry(fixture.n1.cid(), 400)],
        [fixture.n1.cid().clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let mut bad_src = fixture.fetch_source("cedar");
    bad_src.add_built_shard(&s1_bad);

    let gated_s2_b = GatedFetchSource::new(fixture.fetch_source("cedar"));
    let mut fut_s2_b = pin!(oak2.admit_shard(fixture.s2.shard_id(), &gated_s2_b, &opts));

    // Poll S2 until Stage 2c commits reservation (registering M(S2)={D, N2, L3})
    // and pauses mid-Stage 3.
    assert!(matches!(fut_s2_b.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(oak2.active_shard_reserved_bytes(), 4_400 + meta_s2);

    // Run S1_bad concurrently: S1_bad fetches & writes D + N1, fails Stage 4
    // with OmittedChild, rolls back N1, quarantines S1_bad, and MUST preserve D!
    let s1_bad_err = block_on_ready(oak2.admit_shard(s1_bad.shard_id(), &bad_src, &opts))
        .expect_err("S1_bad must fail Stage 4 structural audit");
    assert!(s1_bad_err.is_quarantined());
    assert!(block_on_ready(store2.get_object(fixture.d.cid())).is_ok());
    assert!(!block_on_ready(store2.contains_object(fixture.n1.cid())).unwrap());
    assert_eq!(oak2.active_shard_reserved_bytes(), 4_400 + meta_s2);

    // Unblock S2 — completes cleanly and durably retains S2 including D!
    gated_s2_b.release();
    let s2_done = match fut_s2_b.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.expect("S2 completes cleanly"),
        Poll::Pending => panic!("S2 should finish once gate opens"),
    };
    assert!(s2_done.flushed);
    assert_eq!(oak2.active_shard_reserved_bytes(), 0);
    assert!(block_on_ready(oak2.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
    assert!(!block_on_ready(oak2.is_shard_durably_retained(s1_bad.shard_id())).unwrap());

    // Case C: Cancelled mid-fetch admission releases its reservation cleanly.
    let store3 = Arc::new(MemoryLocalStore::new(20_000));
    let oak3 = make_host("oak3", Vec::new(), transport, clock, store3);
    let cancel_s1 = CancellationToken::new();
    let gated_s1_c = GatedFetchSource::new(fixture.fetch_source("cedar"));
    let mut fut_s1_c = pin!(oak3.admit_shard_with_cancel(
        fixture.s1.shard_id(),
        &gated_s1_c,
        &opts,
        cancel_s1.clone(),
    ));
    assert!(matches!(fut_s1_c.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(oak3.active_shard_reserved_bytes(), 5_900 + meta_s1);
    cancel_s1.cancel();
    let s1_cancelled = match fut_s1_c.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.expect_err("S1 cancelled"),
        Poll::Pending => panic!("cancelled S1 must resolve"),
    };
    assert!(matches!(
        s1_cancelled,
        ShardAdmissionError::Cancelled { .. }
    ));
    assert_eq!(oak3.active_shard_reserved_bytes(), 0);
}

#[test]
fn failed_admission_flush_keeps_write_permit_through_rollback_against_queued_flush() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    let gated_store = Arc::new(GatedLocalStore::new(Arc::clone(&raw_store)));
    let failing_flush_gate = StoreOpGate::new(Some(LocalStoreError::Io(
        "injected admission flush failure".into(),
    )));
    gated_store.push_flush_gate(failing_flush_gate.clone());

    let oak = make_host(
        "oak",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&gated_store),
    );
    let src = fixture.fetch_source("cedar");
    let opts = ShardAdmissionOptions::new();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // 1. Poll admission until paused inside Stage 4 flush() (retention record
    //    is live in MemoryLocalStore and storage_write_gate is held).
    let mut admit_fut = pin!(oak.admit_shard(fixture.s1.shard_id(), &src, &opts));
    assert!(admit_fut.as_mut().poll(&mut cx).is_pending());
    assert!(failing_flush_gate.is_paused());
    assert!(
        block_on_ready(raw_store.get_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
        ))
        .unwrap()
        .is_some()
    );

    // 2. Queue an independent writer on the FIFO storage_write_gate that will
    //    succeed in calling flush() as soon as it obtains the write permit.
    let mut queued_writer = pin!(oak.write_object(
        &[],
        b"independent-durable-write",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ));
    assert!(queued_writer.as_mut().poll(&mut cx).is_pending());

    // 3. Fail admission's flush(). Rollback MUST run BEFORE write_permit is
    //    released to `queued_writer`!
    failing_flush_gate.release();
    match admit_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Err(ShardAdmissionError::LocalStore {
            source: LocalStoreError::Io(_),
            ..
        })) => {}
        other => panic!("expected LocalStore Io error from failed flush, got {other:?}"),
    }

    // 4. Now the queued writer acquires the gate and flushes cleanly.
    let published = match queued_writer.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(obj)) => obj,
        other => panic!("expected queued writer flush to succeed, got {other:?}"),
    };

    // 5. Simulate an abrupt crash: the independent write MUST survive, while
    //    the failed shard admission MUST NOT be resurrected!
    raw_store.simulate_crash();
    let restarted = make_host(
        "oak-restarted",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&raw_store),
    );
    assert!(block_on_ready(raw_store.is_object_durable(published.object_ref.cid())).unwrap());
    assert!(
        !block_on_ready(restarted.is_shard_durably_retained(fixture.s1.shard_id())).unwrap(),
        "crash must never resurrect a shard whose admission returned an error"
    );
    assert_eq!(
        block_on_ready(
            restarted.verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new())
        )
        .unwrap(),
        ShardRetentionStatus::NotRetained
    );
    assert!(
        block_on_ready(raw_store.get_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
        ))
        .unwrap()
        .is_none()
    );
}

#[test]
fn quarantine_persistence_respects_active_shard_reservation_and_persists_when_capacity_frees() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let exact_s1_budget = 5_900 + meta_s1;
    let store = Arc::new(MemoryLocalStore::new(exact_s1_budget));
    let oak = make_host(
        "oak",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store),
    );

    // 1. Start admission A (S1) reserving 100% of available budget, paused in
    //    Stage 3 fetch_objects.
    let gated_src_a = GatedFetchSource::new(fixture.fetch_source("cedar"));
    let opts = ShardAdmissionOptions::new();
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    let mut admit_a = pin!(oak.admit_shard(fixture.s1.shard_id(), &gated_src_a, &opts));
    assert!(admit_a.as_mut().poll(&mut cx).is_pending());
    assert!(gated_src_a.is_paused());
    assert_eq!(oak.active_shard_reserved_bytes(), exact_s1_budget);

    // 2. While A is paused holding its exact reservation, admission B fails
    //    Stage 1 descriptor verification (publisher fault).
    let leaf_raw = fixture
        .s2
        .manifest()
        .pages()
        .get(fixture.s2.descriptor().manifest_root())
        .unwrap()
        .clone();
    let bogus_shard_id = ShardId::from_draft_sha256(&leaf_raw);
    let mut bogus_src = RecordingFetchSource::new(peer("honest-cedar"));
    bogus_src
        .descriptors
        .insert(bogus_shard_id.clone(), Bytes::from(leaf_raw));

    let err_b = block_on_ready(oak.admit_shard(&bogus_shard_id, &bogus_src, &opts))
        .expect_err("malformed descriptor must fail as publisher fault");
    assert!(matches!(
        err_b,
        ShardAdmissionError::Verification {
            quarantined: true,
            quarantine_persisted: false,
            quarantine_persist_error: Some(ref err),
            ..
        } if matches!(err.as_ref(), LocalStoreError::CapacityExceeded { available_bytes: 0, .. })
    ));

    // Immediate in-memory quarantine is active, while A's reserved headroom is
    // untouched in LocalStore!
    assert!(block_on_ready(oak.is_shard_quarantined(&bogus_shard_id)).unwrap());
    assert_eq!(store.usage_snapshot().live_bytes(), 0);
    assert!(
        block_on_ready(store.get_metadata(
            &SHARD_QUARANTINE_NAMESPACE,
            bogus_shard_id.as_canonical_bytes(),
        ))
        .unwrap()
        .is_none()
    );

    // 3. Resume A: succeeds cleanly at 100% capacity with zero CapacityExceeded!
    gated_src_a.release();
    let outcome_a = match admit_a.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(out)) => out,
        other => panic!("expected reserved admission A to succeed, got {other:?}"),
    };
    assert_eq!(outcome_a.accepted_storage_delta_bytes, exact_s1_budget);
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );

    // Still at 100% capacity: flush_pending_quarantines defers cleanly.
    assert!(
        block_on_ready(oak.flush_pending_quarantines())
            .unwrap()
            .is_empty()
    );

    // 4. Release S1 to free capacity, then flush_pending_quarantines persists B
    //    durably so quarantine survives a simulated crash and host restart!
    block_on_ready(oak.release_shard(fixture.s1.shard_id())).unwrap();
    let persisted = block_on_ready(oak.flush_pending_quarantines()).unwrap();
    assert_eq!(persisted, vec![bogus_shard_id.clone()]);
    assert!(
        block_on_ready(store.is_metadata_durable(
            &SHARD_QUARANTINE_NAMESPACE,
            bogus_shard_id.as_canonical_bytes(),
        ))
        .unwrap()
    );

    store.simulate_crash();
    let restarted = make_host(
        "oak-restarted",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&store),
    );
    assert!(block_on_ready(restarted.is_shard_quarantined(&bogus_shard_id)).unwrap());
    assert!(matches!(
        block_on_ready(restarted.admit_shard(&bogus_shard_id, &bogus_src, &opts)),
        Err(ShardAdmissionError::Quarantined { .. })
    ));
}

#[test]
fn cache_reservation_guards_coordinate_with_release_retirement_and_rollback() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let src = fixture.fetch_source("cedar");
    let opts = ShardAdmissionOptions::new();

    // --- (a) release_shard ---
    let raw_rel = Arc::new(MemoryLocalStore::unlimited());
    let gated_rel = Arc::new(GatedLocalStore::new(Arc::clone(&raw_rel)));
    let oak_rel = make_host(
        "oak-rel",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&gated_rel),
    );
    block_on_ready(oak_rel.admit_shard(fixture.s1.shard_id(), &src, &opts)).unwrap();

    // (a1) Pause release_shard after its initial reference snapshot (at
    //      pinned_cids), acquire a cache guard on L1 -> L1 MUST be preserved!
    let pin_gate = StoreOpGate::new(None);
    gated_rel.push_pinned_cids_gate(pin_gate.clone());
    let mut rel_fut = pin!(oak_rel.release_shard(fixture.s1.shard_id()));
    assert!(rel_fut.as_mut().poll(&mut cx).is_pending());
    assert!(pin_gate.is_paused());

    let guard_l1 = oak_rel
        .reserve_cached_object(fixture.l1.cid().clone())
        .expect("guard acquired before deletion commit must succeed");
    pin_gate.release();
    let rel_out = match rel_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(out)) => out,
        other => panic!("expected release_shard to succeed, got {other:?}"),
    };
    assert!(rel_out.preserved_objects.contains(fixture.l1.cid()));
    assert!(!rel_out.deleted_objects.contains(fixture.l1.cid()));
    assert!(block_on_ready(raw_rel.get_object(fixture.l1.cid())).is_ok());

    // (a2) Drop guard, re-admit S1, pause release_shard inside delete_object(L1)
    //      (after deletion commit) -> reserve_cached_object(L1) MUST return None!
    drop(guard_l1);
    block_on_ready(oak_rel.admit_shard(fixture.s1.shard_id(), &src, &opts)).unwrap();
    let del_gate = StoreOpGate::new(None);
    gated_rel.set_delete_object_gate(fixture.l1.cid().clone(), del_gate.clone());
    let mut rel_fut2 = pin!(oak_rel.release_shard(fixture.s1.shard_id()));
    assert!(rel_fut2.as_mut().poll(&mut cx).is_pending());
    assert!(del_gate.is_paused());

    assert!(
        oak_rel
            .reserve_cached_object(fixture.l1.cid().clone())
            .is_none(),
        "guard must not be granted for a CID concurrently committed to deletion"
    );
    assert!(
        oak_rel
            .reserve_cached_objects([fixture.l1.cid().clone(), fixture.l2.cid().clone()])
            .is_none(),
        "multi-CID guard must fail atomically if any CID is committed to deletion"
    );
    del_gate.release();
    assert!(matches!(
        rel_fut2.as_mut().poll(&mut cx),
        Poll::Ready(Ok(_))
    ));
    assert!(matches!(
        block_on_ready(raw_rel.get_object(fixture.l1.cid())),
        Err(LocalStoreError::UnavailableLocally)
    ));

    // --- (b) retire_root ---
    let raw_ret = Arc::new(MemoryLocalStore::unlimited());
    let gated_ret = Arc::new(GatedLocalStore::new(Arc::clone(&raw_ret)));
    let oak_ret = make_host(
        "oak-ret",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&gated_ret),
    );
    for o in [
        &fixture.r1,
        &fixture.n1,
        &fixture.d,
        &fixture.l1,
        &fixture.l2,
    ] {
        block_on_ready(raw_ret.put_object(o.cid(), Arc::from(o.raw_bytes()))).unwrap();
    }
    block_on_ready(raw_ret.pin_object(fixture.r1.cid())).unwrap();
    block_on_ready(raw_ret.flush()).unwrap();

    // (b1) Pause retire_root after initial protected snapshot (during get_object(L1)),
    //      acquire guard on L1 -> L1 MUST be preserved!
    let get_gate = StoreOpGate::new(None);
    gated_ret.set_get_object_gate(fixture.l1.cid().clone(), get_gate.clone());
    let retire_opts = RetireOptions::collect_unreferenced();
    let mut ret_fut = pin!(oak_ret.retire_root(fixture.r1.cid(), &retire_opts));
    assert!(ret_fut.as_mut().poll(&mut cx).is_pending());
    assert!(get_gate.is_paused());

    let ret_guard = oak_ret
        .reserve_cached_object(fixture.l1.cid().clone())
        .expect("guard acquired before retire deletion commit must succeed");
    get_gate.release();
    let ret_out = match ret_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(out)) => out,
        other => panic!("expected retire_root to succeed, got {other:?}"),
    };
    assert!(ret_out.shared_retained_cids.contains(fixture.l1.cid()));
    assert!(!ret_out.deleted_cids.contains(fixture.l1.cid()));
    assert!(block_on_ready(raw_ret.get_object(fixture.l1.cid())).is_ok());

    // (b2) Pause retire_root during delete_object(L1) -> guard MUST return None!
    drop(ret_guard);
    block_on_ready(raw_ret.pin_object(fixture.l1.cid())).unwrap();
    block_on_ready(raw_ret.flush()).unwrap();
    let ret_del_gate = StoreOpGate::new(None);
    gated_ret.set_delete_object_gate(fixture.l1.cid().clone(), ret_del_gate.clone());
    let mut ret_fut2 = pin!(oak_ret.retire_root(fixture.l1.cid(), &retire_opts));
    assert!(ret_fut2.as_mut().poll(&mut cx).is_pending());
    assert!(ret_del_gate.is_paused());
    assert!(
        oak_ret
            .reserve_cached_object(fixture.l1.cid().clone())
            .is_none()
    );
    ret_del_gate.release();
    assert!(matches!(
        ret_fut2.as_mut().poll(&mut cx),
        Poll::Ready(Ok(_))
    ));

    // --- (c) admission rollback ---
    let raw_rb = Arc::new(MemoryLocalStore::unlimited());
    let gated_rb = Arc::new(GatedLocalStore::new(Arc::clone(&raw_rb)));
    let oak_rb = make_host(
        "oak-rb",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&gated_rb),
    );

    // (c1) Pause rollback at pinned_cids (after initial snapshot, before
    //      delete_object) and acquire guard on L3 -> L3 MUST survive rollback!
    let fail_flush = StoreOpGate::new(Some(LocalStoreError::Io("flush fail".into())));
    fail_flush.release();
    gated_rb.push_flush_gate(fail_flush);
    let rb_pin_gate = StoreOpGate::new(None);
    gated_rb.push_pinned_cids_gate(rb_pin_gate.clone());
    let mut rb_fut = pin!(oak_rb.admit_shard(fixture.s2.shard_id(), &src, &opts));
    assert!(rb_fut.as_mut().poll(&mut cx).is_pending());
    assert!(rb_pin_gate.is_paused());

    let rb_guard = oak_rb
        .reserve_cached_object(fixture.l3.cid().clone())
        .expect("guard acquired before rollback deletion commit must succeed");
    rb_pin_gate.release();
    assert!(matches!(rb_fut.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
    assert!(block_on_ready(raw_rb.get_object(fixture.l3.cid())).is_ok());

    // (c2) Drop guard, remove L3, and pause rollback inside delete_object(L3)
    //      -> reserve_cached_object(L3) MUST return None!
    drop(rb_guard);
    block_on_ready(raw_rb.delete_object(fixture.l3.cid())).unwrap();
    let fail_flush2 = StoreOpGate::new(Some(LocalStoreError::Io("flush fail 2".into())));
    fail_flush2.release();
    gated_rb.push_flush_gate(fail_flush2);
    let rb_del_gate = StoreOpGate::new(None);
    gated_rb.set_delete_object_gate(fixture.l3.cid().clone(), rb_del_gate.clone());
    let mut rb_fut2 = pin!(oak_rb.admit_shard(fixture.s2.shard_id(), &src, &opts));
    assert!(rb_fut2.as_mut().poll(&mut cx).is_pending());
    assert!(rb_del_gate.is_paused());
    assert!(
        oak_rb
            .reserve_cached_object(fixture.l3.cid().clone())
            .is_none(),
        "guard must not be granted for a CID committed to rollback deletion"
    );
    rb_del_gate.release();
    assert!(matches!(
        rb_fut2.as_mut().poll(&mut cx),
        Poll::Ready(Err(_))
    ));
    assert!(matches!(
        block_on_ready(raw_rb.get_object(fixture.l3.cid())),
        Err(LocalStoreError::UnavailableLocally)
    ));
}

#[test]
fn rollback_fails_closed_on_pinned_cids_error_preserving_fetched_pinned_descendant() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // Pre-store and pin ancestor N1 (which links to [D, L1, L2]), while D is
    // absent locally.
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(raw_store.put_object(fixture.n1.cid(), Arc::from(fixture.n1.raw_bytes())))
        .unwrap();
    block_on_ready(raw_store.pin_object(fixture.n1.cid())).unwrap();
    block_on_ready(raw_store.flush()).unwrap();

    let gated_store = Arc::new(GatedLocalStore::new(Arc::clone(&raw_store)));
    // Fail S2's Stage 4 flush so rollback executes, and fail rollback's
    // pinned_cids() enumeration!
    let fail_flush = StoreOpGate::new(Some(LocalStoreError::Io("flush failure".into())));
    fail_flush.release();
    gated_store.push_flush_gate(fail_flush);
    gated_store.push_pinned_cids_error(LocalStoreError::Io("pinned_cids read error".into()));

    let oak = make_host(
        "oak",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&gated_store),
    );
    let src = fixture.fetch_source("cedar");
    let err =
        block_on_ready(oak.admit_shard(fixture.s2.shard_id(), &src, &ShardAdmissionOptions::new()))
            .expect_err("failed flush + failed pinned_cids must return IncompleteRollback");

    match err {
        ShardAdmissionError::IncompleteRollback {
            source,
            cleanup_errors,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardAdmissionError::LocalStore {
                    source: LocalStoreError::Io(_),
                    ..
                }
            ));
            assert!(cleanup_errors.iter().any(|f| {
                f.operation == ShardRollbackOperation::InspectProtectedReferences
                    && matches!(f.error, LocalStoreError::Io(_))
            }));
        }
        other => panic!("expected IncompleteRollback, got {other:?}"),
    }

    // D (the newly fetched descendant of independently pinned N1) MUST be
    // preserved intact, while S2's retention record was rolled back!
    assert!(
        block_on_ready(raw_store.get_object(fixture.d.cid())).is_ok(),
        "rollback must fail closed and preserve fetched descendant D of pinned N1"
    );
    assert!(
        block_on_ready(raw_store.get_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s2.shard_id().as_canonical_bytes(),
        ))
        .unwrap()
        .is_none()
    );
}

#[test]
fn shared_manifest_rollback_never_restores_stale_bytes_over_concurrent_repair() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // Build invalid descriptor A sharing the EXACT same manifest page(s) as
    // valid shard B (fixture.s2), differing only by a dead stop boundary so A
    // passes Stages 1-3a and fails Stage 4 structural audit with a publisher
    // fault (DeadStopBoundaries -> rollback + permanent quarantine flush).
    let valid_b = &fixture.s2;
    let bad_a = build_shard(
        ShardFormat::DRAFT_V1,
        [&fixture.n2, &fixture.d, &fixture.l3]
            .into_iter()
            .map(|o| entry(o.cid(), o.raw_bytes().len() as u64)),
        [fixture.n2.cid().clone()],
        [Cid::from_draft_sha256(
            b"dead-stop-boundary-shared-manifest",
        )],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("bad_a with dead stop boundary encodes");
    assert_ne!(bad_a.shard_id(), valid_b.shard_id());
    assert_eq!(
        bad_a.descriptor().manifest_root(),
        valid_b.descriptor().manifest_root()
    );
    assert_eq!(bad_a.manifest().pages(), valid_b.manifest().pages());

    let (shared_page_cid, valid_page_bytes) = valid_b
        .manifest()
        .pages()
        .iter()
        .next()
        .expect("manifest has at least one page");
    let stale_invalid_bytes: Arc<[u8]> =
        Arc::from(b"readable-but-cid-invalid-manifest-page".as_slice());

    let build_source = || {
        let mut src = fixture.fetch_source("cedar");
        src.add_built_shard(&bad_a);
        src
    };

    // Case A: Admission A pauses after Stage 2 (with readable CID-invalid
    // manifest page in store), valid shard B concurrently repairs and flushes
    // that page, then A resumes, fails Stage 4 structural audit, rolls back,
    // and flushes quarantine. B must stay durably complete after restart.
    {
        let store = Arc::new(MemoryLocalStore::unlimited());
        block_on_ready(store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            shared_page_cid.as_canonical_bytes(),
            Arc::clone(&stale_invalid_bytes),
        ))
        .unwrap();
        block_on_ready(store.flush()).unwrap();

        let oak = make_host(
            "oak-shared-manifest-a",
            Vec::new(),
            Arc::clone(&transport),
            Arc::clone(&clock),
            Arc::clone(&store),
        );
        let gated_a = GatedFetchSource::new(build_source());
        let src_b = build_source();
        let opts = ShardAdmissionOptions::new();

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let mut fut_a = pin!(oak.admit_shard(bad_a.shard_id(), &gated_a, &opts));
        assert!(fut_a.as_mut().poll(&mut cx).is_pending());
        assert!(gated_a.is_paused());

        // Admit valid shard B while A is paused after Stage 2: repairs and
        // durably flushes the shared manifest page.
        let outcome_b = block_on_ready(oak.admit_shard(valid_b.shard_id(), &src_b, &opts))
            .expect("valid shard B must repair shared manifest page and succeed");
        assert!(outcome_b.flushed);
        assert_eq!(
            block_on_ready(store.get_metadata(
                &SHARD_MANIFEST_PAGES_NAMESPACE,
                shared_page_cid.as_canonical_bytes(),
            ))
            .unwrap()
            .as_deref(),
            Some(valid_page_bytes.as_slice())
        );

        // Resume A: Stage 3b revalidates under write_permit, skips overwriting
        // the already-repaired page, Stage 4 fails with DeadStopBoundaries,
        // rollback preserves B's repaired page, and quarantine flush runs.
        gated_a.release();
        match fut_a.as_mut().poll(&mut cx) {
            Poll::Ready(Err(ShardAdmissionError::Verification {
                source,
                quarantined,
                quarantine_persisted,
                ..
            })) => {
                assert!(matches!(
                    source.as_ref(),
                    ShardVerificationError::DeadStopBoundaries { .. }
                ));
                assert!(quarantined);
                assert!(quarantine_persisted);
            }
            other => panic!("expected quarantined DeadStopBoundaries for bad_a, got {other:?}"),
        }

        // Verify shared manifest page was NOT reverted to stale invalid bytes
        // and B remains durably complete before AND after simulated restart.
        assert_eq!(
            block_on_ready(store.get_metadata(
                &SHARD_MANIFEST_PAGES_NAMESPACE,
                shared_page_cid.as_canonical_bytes(),
            ))
            .unwrap()
            .as_deref(),
            Some(valid_page_bytes.as_slice()),
            "rollback must not restore stale bytes over B's repaired manifest page"
        );
        assert!(
            block_on_ready(oak.verify_retained_shard(valid_b.shard_id(), &opts))
                .unwrap()
                .is_durable_complete_replica()
        );

        store.simulate_crash();
        let restarted = make_host(
            "oak-shared-manifest-a-restarted",
            Vec::new(),
            Arc::clone(&transport),
            Arc::clone(&clock),
            Arc::clone(&store),
        );
        assert!(
            block_on_ready(restarted.verify_retained_shard(valid_b.shard_id(), &opts))
                .unwrap()
                .is_durable_complete_replica(),
            "valid shard B must remain durably complete after A's quarantine flush and restart"
        );
        assert_eq!(
            block_on_ready(restarted.shard_quarantine_record(bad_a.shard_id()))
                .unwrap()
                .map(|r| r.reason),
            Some(ShardQuarantineReason::DeadStopBoundaries)
        );
        assert_eq!(
            block_on_ready(restarted.verify_retained_shard(bad_a.shard_id(), &opts)).unwrap(),
            ShardRetentionStatus::Quarantined(
                block_on_ready(restarted.shard_quarantine_record(bad_a.shard_id()))
                    .unwrap()
                    .expect("quarantine record persisted")
            )
        );
        assert!(!block_on_ready(restarted.is_shard_durably_retained(bad_a.shard_id())).unwrap());
    }

    // Case B: Valid shard B is paused in Stage 3a (protecting the shared
    // manifest page in active admissions) while invalid shard A reaches Stage
    // 3b first, repairs the readable CID-invalid page (capturing Some(stale)),
    // fails Stage 4, and rolls back. Rollback must not restore invalid bytes
    // over a page protected by concurrent active admission B.
    {
        let store = Arc::new(MemoryLocalStore::unlimited());
        block_on_ready(store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            shared_page_cid.as_canonical_bytes(),
            Arc::clone(&stale_invalid_bytes),
        ))
        .unwrap();
        block_on_ready(store.flush()).unwrap();

        let oak = make_host(
            "oak-shared-manifest-b",
            Vec::new(),
            Arc::clone(&transport),
            Arc::clone(&clock),
            Arc::clone(&store),
        );
        let gated_b = GatedFetchSource::new(build_source());
        let src_a = build_source();
        let opts = ShardAdmissionOptions::new();

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let mut fut_b = pin!(oak.admit_shard(valid_b.shard_id(), &gated_b, &opts));
        assert!(fut_b.as_mut().poll(&mut cx).is_pending());
        assert!(gated_b.is_paused());

        // Run bad_a to completion while B holds active protection on the page.
        let err_a = block_on_ready(oak.admit_shard(bad_a.shard_id(), &src_a, &opts))
            .expect_err("bad_a must fail structural audit");
        assert!(matches!(
            err_a,
            ShardAdmissionError::Verification {
                quarantined: true,
                quarantine_persisted: true,
                ..
            }
        ));
        assert_eq!(
            block_on_ready(store.get_metadata(
                &SHARD_MANIFEST_PAGES_NAMESPACE,
                shared_page_cid.as_canonical_bytes(),
            ))
            .unwrap()
            .as_deref(),
            Some(valid_page_bytes.as_slice()),
            "rollback must not restore stale invalid bytes over page protected by active admission B"
        );

        // Resume B and confirm B succeeds and survives simulated restart.
        gated_b.release();
        match fut_b.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(outcome)) => assert!(outcome.flushed),
            other => panic!("expected valid shard B to succeed after A rolled back, got {other:?}"),
        }

        store.simulate_crash();
        let restarted = make_host(
            "oak-shared-manifest-b-restarted",
            Vec::new(),
            transport,
            clock,
            Arc::clone(&store),
        );
        assert!(
            block_on_ready(restarted.verify_retained_shard(valid_b.shard_id(), &opts))
                .unwrap()
                .is_durable_complete_replica()
        );
        assert_eq!(
            block_on_ready(restarted.shard_quarantine_record(bad_a.shard_id()))
                .unwrap()
                .map(|r| r.reason),
            Some(ShardQuarantineReason::DeadStopBoundaries)
        );
    }
}
