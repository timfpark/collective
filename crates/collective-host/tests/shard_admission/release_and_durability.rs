//! Durable retention across flushes and crashes, and safe release of shared objects.

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_host::{
    Host, HostCapabilities, HostConfig, ReplicationConfig, RetainedShardKind, RetainedShardRecord,
    RetireOptions, SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE,
    SHARD_RETENTION_NAMESPACE, ShardAdmissionError, ShardAdmissionOptions, ShardReleaseError,
    ShardReleaseOptions, ShardRetentionStatus,
};
use collective_runtime::{ChaCha20RngSource, Clock, ManualClock, TaskGroup};
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore, MetadataNamespace};
use collective_transport::LoopbackPeerTransport;

use crate::harness::{
    FlushHookStore, GatedLocalStore, OakCedarFixture, StoreOpGate, TestSpawner, block_on_ready,
    encode_exact_len_object, encode_unknown_envelope_object, expected_new_shard_metadata_bytes,
    make_host, peer,
};

#[test]
fn release_preserves_unpinned_volunteer_and_restarted_partial_replica_descendants() {
    let f = OakCedarFixture::build();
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
    let detached = encode_exact_len_object(std::slice::from_ref(f.l1.cid()), 128, 0xCA);
    let owner = encode_exact_len_object(std::slice::from_ref(detached.cid()), 128, 0xCB);
    block_on_ready(cedar.write_objects([owner.clone()], &[])).unwrap();

    // Cedar holds only the owner, so at k=1 Oak inspects its links without storing it.
    let store = Arc::new(MemoryLocalStore::unlimited());
    let oak = Host::new(
        HostConfig::new(peer("oak"))
            .with_known_peers([peer("cedar")])
            .with_replication(ReplicationConfig::new().with_k_target(1)),
        HostCapabilities::new(
            clock.clone(),
            Arc::new(ChaCha20RngSource::new(42)),
            TaskGroup::new(Arc::new(TestSpawner)),
            transport.clone(),
            store.clone(),
        ),
    );
    block_on_ready(oak.admit_shard(
        f.s1.shard_id(),
        &f.fetch_source("cedar"),
        &ShardAdmissionOptions::new(),
    ))
    .unwrap();
    block_on_ready(oak.write_objects([detached, f.n2.clone(), f.l3.clone()], &[])).unwrap();
    assert!(oak.track_root(owner.cid().clone()));
    block_on_ready(oak.reconcile_once()).unwrap();
    assert!(!block_on_ready(store.contains_object(owner.cid())).unwrap());
    drop(oak);
    store.simulate_crash();

    let oak = make_host("oak", Vec::new(), transport, clock, store.clone());
    assert!(oak.track_root(owner.cid().clone()));
    assert!(oak.volunteer_root(f.n2.cid().clone()));
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());
    let ns = MetadataNamespace::from_static("replication.partial_holdings");
    let key = owner.cid().as_canonical_bytes();
    let holdings = block_on_ready(store.get_metadata(&ns, key))
        .unwrap()
        .unwrap();
    store.corrupt_metadata(&ns, key);
    assert!(matches!(
        block_on_ready(oak.release_shard(f.s1.shard_id())),
        Err(ShardReleaseError::LocalStore(
            LocalStoreError::CorruptLocalData(_)
        ))
    ));
    assert!(block_on_ready(oak.is_shard_durably_retained(f.s1.shard_id())).unwrap());
    block_on_ready(store.put_metadata(&ns, key, holdings.clone())).unwrap();

    let outcome = block_on_ready(oak.release_shard(f.s1.shard_id())).unwrap();
    assert_eq!(
        outcome
            .preserved_objects
            .into_iter()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([f.d.cid().clone(), f.l1.cid().clone()])
    );
    assert_eq!(outcome.reclaimed_object_bytes, 2_900);
    store.simulate_crash();
    assert_eq!(
        block_on_ready(store.get_metadata(&ns, key)).unwrap(),
        Some(holdings)
    );
    assert!(store.contains_durable_object(f.l1.cid()));
    assert!(
        block_on_ready(oak.root_completeness(f.n2.cid()))
            .unwrap()
            .is_complete_copy()
    );
}

#[test]
fn crash_and_flush_failure_leave_zero_false_durable_retention_claims() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // A. Injected flush() I/O failure rolls back cleanly and leaves zero
    //    durable retention claims.
    let raw_store_a = Arc::new(MemoryLocalStore::unlimited());
    let hooked_a = Arc::new(FlushHookStore::new(Arc::clone(&raw_store_a)));
    hooked_a.set_flush_hook(|s| {
        // Confirm volatile writes actually existed before flush failed.
        assert!(s.usage_snapshot().has_unflushed_changes);
        Err(LocalStoreError::Io("simulated disk flush failure".into()))
    });
    let oak_a = make_host(
        "oak-a",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&hooked_a),
    );
    let src_a = fixture.fetch_source("cedar");
    let flush_err = block_on_ready(oak_a.admit_shard(
        fixture.s1.shard_id(),
        &src_a,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("flush failure must abort admission");
    assert!(matches!(
        flush_err,
        ShardAdmissionError::LocalStore {
            source: LocalStoreError::Io(_),
            ..
        }
    ));
    assert!(!block_on_ready(oak_a.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(block_on_ready(oak_a.retained_shards()).unwrap().is_empty());
    assert_eq!(raw_store_a.usage_snapshot().live_bytes(), 0);
    assert_eq!(raw_store_a.usage_snapshot().durable_bytes(), 0);

    // B. Abrupt crash right before flush() (discarding all volatile writes
    //    without even running rollback) -> restarted Host sees ZERO durable
    //    retention claims!
    let raw_store_b = Arc::new(MemoryLocalStore::unlimited());
    let hooked_b = Arc::new(FlushHookStore::new(Arc::clone(&raw_store_b)));
    hooked_b.set_flush_hook(|s| {
        // Abrupt power loss right before flush commits!
        s.simulate_crash();
        Err(LocalStoreError::Io("power lost before fsync".into()))
    });
    let oak_b = make_host(
        "oak-b",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&hooked_b),
    );
    let src_b = fixture.fetch_source("cedar");
    let _ = block_on_ready(oak_b.admit_shard(
        fixture.s1.shard_id(),
        &src_b,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("crash before flush must fail admission");

    let restarted_b = make_host(
        "oak-b-restarted",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&raw_store_b),
    );
    assert!(!block_on_ready(restarted_b.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert_eq!(
        block_on_ready(
            restarted_b
                .verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new(),)
        )
        .unwrap(),
        ShardRetentionStatus::NotRetained
    );
    assert!(
        block_on_ready(restarted_b.retained_shards())
            .unwrap()
            .is_empty()
    );
    assert_eq!(raw_store_b.usage_snapshot().durable_bytes(), 0);

    // C. Unflushed volatile retention state on disk (before flush()) must
    //    NEVER be reported as durably retained!
    let raw_store_c = Arc::new(MemoryLocalStore::unlimited());
    let oak_c = make_host(
        "oak-c",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&raw_store_c),
    );
    for o in [
        &fixture.r1,
        &fixture.n1,
        &fixture.l1,
        &fixture.l2,
        &fixture.d,
    ] {
        block_on_ready(raw_store_c.put_object(o.cid(), Arc::from(o.raw_bytes()))).unwrap();
    }
    block_on_ready(raw_store_c.put_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
        Arc::from(fixture.s1.descriptor_bytes()),
    ))
    .unwrap();
    for (page_cid, raw) in fixture.s1.manifest().pages() {
        block_on_ready(raw_store_c.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
            Arc::from(raw.as_slice()),
        ))
        .unwrap();
    }
    block_on_ready(
        raw_store_c.put_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
            Arc::from(
                RetainedShardRecord::new(RetainedShardKind::WholeShard)
                    .encode()
                    .as_slice(),
            ),
        ),
    )
    .unwrap();

    // Still unflushed! Must report NOT durably retained!
    assert!(!block_on_ready(oak_c.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    let status_pre_flush = block_on_ready(
        oak_c.verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new()),
    )
    .unwrap();
    assert!(!status_pre_flush.is_durable_complete_replica());

    // After flush(), becomes durably retained!
    block_on_ready(raw_store_c.flush()).unwrap();
    assert!(block_on_ready(oak_c.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
}

#[test]
fn unflushed_metadata_over_flushed_objects_is_not_durable_and_inspection_serializes() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // A. Flush ALL owned objects of S1 first, then write ONLY S1's shard
    //    metadata without flushing, and inspect via a brand-new Host instance.
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    for obj in [
        &fixture.r1,
        &fixture.n1,
        &fixture.d,
        &fixture.l1,
        &fixture.l2,
    ] {
        block_on_ready(raw_store.put_object(obj.cid(), Arc::from(obj.raw_bytes()))).unwrap();
    }
    block_on_ready(raw_store.flush()).unwrap();

    // Write descriptor, manifest page(s), and retention record WITHOUT flush.
    block_on_ready(raw_store.put_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
        Arc::from(fixture.s1.descriptor_bytes()),
    ))
    .unwrap();
    for (page_cid, raw) in fixture.s1.manifest().pages() {
        block_on_ready(raw_store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
            Arc::from(raw.as_slice()),
        ))
        .unwrap();
    }
    block_on_ready(
        raw_store.put_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
            Arc::from(
                RetainedShardRecord::new(RetainedShardKind::WholeShard)
                    .encode()
                    .as_slice(),
            ),
        ),
    )
    .unwrap();

    let fresh_host = make_host(
        "oak-fresh",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&raw_store),
    );
    assert!(
        !block_on_ready(fresh_host.is_shard_durably_retained(fixture.s1.shard_id())).unwrap(),
        "flushed objects with unflushed metadata must NEVER report durable retention"
    );
    assert_eq!(
        block_on_ready(
            fresh_host.verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new())
        )
        .unwrap(),
        ShardRetentionStatus::Unflushed
    );
    assert!(
        block_on_ready(fresh_host.retained_shards())
            .unwrap()
            .is_empty()
    );

    // Pre-flush crash loses the metadata claim completely.
    raw_store.simulate_crash();
    let crashed_host = make_host(
        "oak-crashed",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&raw_store),
    );
    assert_eq!(
        block_on_ready(
            crashed_host
                .verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new())
        )
        .unwrap(),
        ShardRetentionStatus::NotRetained
    );
    assert!(
        !block_on_ready(crashed_host.is_shard_durably_retained(fixture.s1.shard_id())).unwrap()
    );

    // Re-writing metadata and flushing makes the shard durably retained.
    block_on_ready(raw_store.put_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
        Arc::from(fixture.s1.descriptor_bytes()),
    ))
    .unwrap();
    for (page_cid, raw) in fixture.s1.manifest().pages() {
        block_on_ready(raw_store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
            Arc::from(raw.as_slice()),
        ))
        .unwrap();
    }
    block_on_ready(
        raw_store.put_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
            Arc::from(
                RetainedShardRecord::new(RetainedShardKind::WholeShard)
                    .encode()
                    .as_slice(),
            ),
        ),
    )
    .unwrap();
    block_on_ready(raw_store.flush()).unwrap();
    assert!(block_on_ready(crashed_host.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert_eq!(
        block_on_ready(crashed_host.retained_shards()).unwrap(),
        BTreeSet::from([fixture.s1.shard_id().clone()])
    );

    // B. Inspection must serialize against locked admission writes/flush.
    let raw_store_b = Arc::new(MemoryLocalStore::unlimited());
    let gated_b = Arc::new(GatedLocalStore::new(Arc::clone(&raw_store_b)));
    let flush_gate = StoreOpGate::new(None);
    gated_b.push_flush_gate(flush_gate.clone());
    let oak_b = make_host(
        "oak-serial",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&gated_b),
    );
    let src_b = fixture.fetch_source("cedar");
    let opts = ShardAdmissionOptions::new();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut admit_fut = pin!(oak_b.admit_shard(fixture.s1.shard_id(), &src_b, &opts));
    assert!(admit_fut.as_mut().poll(&mut cx).is_pending());
    assert!(flush_gate.is_paused());

    let mut inspect_fut = pin!(oak_b.verify_retained_shard(fixture.s1.shard_id(), &opts));
    assert!(
        inspect_fut.as_mut().poll(&mut cx).is_pending(),
        "verify_retained_shard must wait on storage_write_gate instead of racing admission flush"
    );

    flush_gate.release();
    assert!(matches!(
        admit_fut.as_mut().poll(&mut cx),
        Poll::Ready(Ok(_))
    ));
    match inspect_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(status)) => assert!(status.is_durable_complete_replica()),
        other => panic!("expected durable Retained status after flush, got {other:?}"),
    }
}

#[test]
fn shared_object_safe_release_preserves_overlap_pins_cache_reservations_and_boundaries() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);

    let store = Arc::new(MemoryLocalStore::unlimited());
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    let src = fixture.fetch_source("cedar");
    block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();
    block_on_ready(oak.admit_shard(fixture.s2.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();

    // Pin L1 independently AND hold a CacheReservationGuard on L2.
    block_on_ready(store.pin_object(fixture.l1.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();
    let cache_guard = oak
        .reserve_cached_object(fixture.l2.cid().clone())
        .expect("cache reservation succeeds");

    // Release S1 while S2 is retained, L1 is pinned, and L2 has a cache guard:
    // - D preserved (owned by surviving S2)
    // - L1 preserved (independent pin)
    // - L2 preserved (active CacheReservationGuard)
    // - R1 (500 B) and N1 (400 B) reclaimed (900 B total)!
    // - S1's descriptor, M1 manifest page, and retention metadata reclaimed!
    let rel_s1 = block_on_ready(oak.release_shard(fixture.s1.shard_id())).unwrap();
    assert_eq!(rel_s1.released_shards, vec![fixture.s1.shard_id().clone()]);
    assert_eq!(
        rel_s1
            .deleted_objects
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([fixture.r1.cid().clone(), fixture.n1.cid().clone()])
    );
    assert_eq!(
        rel_s1
            .preserved_objects
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            fixture.d.cid().clone(),
            fixture.l1.cid().clone(),
            fixture.l2.cid().clone(),
        ])
    );
    assert_eq!(rel_s1.reclaimed_object_bytes, 900);
    assert_eq!(rel_s1.reclaimed_metadata_bytes, meta_s1);
    assert!(rel_s1.flushed);
    assert!(!block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
    assert!(block_on_ready(store.get_object(fixture.d.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l1.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l2.cid())).is_ok());

    // Drop cache guard, re-admit S1, unpin L1, and pin N1 (ancestor of D, L1, L2).
    drop(cache_guard);
    block_on_ready(store.unpin_object(fixture.l1.cid())).unwrap();
    block_on_ready(store.pin_object(fixture.n1.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();

    block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();

    // Release BOTH S1 and S2 together while N1 is independently pinned:
    // Visible-link walk from pinned N1 protects {N1, D, L1, L2}, while
    // {R1, N2, L3} (3,900 B) and both shards' metadata are reclaimed!
    let rel_both = block_on_ready(oak.release_shards(
        &[fixture.s1.shard_id().clone(), fixture.s2.shard_id().clone()],
        &ShardReleaseOptions::new(),
    ))
    .unwrap();
    assert_eq!(
        rel_both
            .deleted_objects
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            fixture.r1.cid().clone(),
            fixture.n2.cid().clone(),
            fixture.l3.cid().clone(),
        ])
    );
    assert_eq!(rel_both.reclaimed_object_bytes, 3_900);
    assert_eq!(rel_both.reclaimed_metadata_bytes, meta_s1 + meta_s2);
    assert!(block_on_ready(store.get_object(fixture.n1.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.d.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l1.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l2.cid())).is_ok());

    // Stop-boundary safety: retain ONLY S1 while unpinned boundary object N2
    // and its child L3 sit in LocalStore — releasing S1 must NEVER touch N2 or L3!
    block_on_ready(store.unpin_object(fixture.n1.cid())).unwrap();
    block_on_ready(store.put_object(fixture.n2.cid(), Arc::from(fixture.n2.raw_bytes()))).unwrap();
    block_on_ready(store.put_object(fixture.l3.cid(), Arc::from(fixture.l3.raw_bytes()))).unwrap();
    block_on_ready(store.flush()).unwrap();

    block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();
    let rel_boundary = block_on_ready(oak.release_shard(fixture.s1.shard_id())).unwrap();
    assert_eq!(rel_boundary.reclaimed_object_bytes, 5_900);
    assert!(block_on_ready(store.get_object(fixture.n2.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l3.cid())).is_ok());

    // Bidirectional GC contract with Host::retire_root:
    // Retain S2 AND pin R1 (plus store all S1 objects), then retire_root(R1) ->
    // MUST preserve {N2, D, L3} owned by retained S2 while deleting {R1, N1, L1, L2}!
    block_on_ready(oak.admit_shard(fixture.s2.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();
    for o in [&fixture.r1, &fixture.n1, &fixture.l1, &fixture.l2] {
        block_on_ready(store.put_object(o.cid(), Arc::from(o.raw_bytes()))).unwrap();
    }
    block_on_ready(store.pin_object(fixture.r1.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();

    let retired =
        block_on_ready(oak.retire_root(fixture.r1.cid(), &RetireOptions::collect_unreferenced()))
            .unwrap();
    assert_eq!(
        retired
            .deleted_cids
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            fixture.r1.cid().clone(),
            fixture.n1.cid().clone(),
            fixture.l1.cid().clone(),
            fixture.l2.cid().clone(),
        ])
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
    assert!(block_on_ready(store.get_object(fixture.d.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.n2.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l3.cid())).is_ok());

    // Fail-closed release when a surviving pin has an unfamiliar envelope
    // version (UnknownRetainedChildren): must refuse deletion without
    // corrupting S2!
    let (unk_cid, unk_raw) = encode_unknown_envelope_object(b"opaque-future-pin");
    block_on_ready(store.put_object(&unk_cid, Arc::from(unk_raw))).unwrap();
    block_on_ready(store.pin_object(&unk_cid)).unwrap();
    block_on_ready(store.flush()).unwrap();

    let fail_closed = block_on_ready(oak.release_shard(fixture.s2.shard_id()))
        .expect_err("unknown-envelope surviving pin must fail release closed");
    assert!(matches!(
        fail_closed,
        ShardReleaseError::UnknownRetainedChildren { at, .. } if at == unk_cid
    ));
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());

    // Unpin unknown object, then clean final release of S2 reclaims all bytes!
    block_on_ready(store.unpin_object(&unk_cid)).unwrap();
    block_on_ready(store.delete_object(&unk_cid)).unwrap();
    block_on_ready(store.flush()).unwrap();
    let final_rel = block_on_ready(oak.release_shard(fixture.s2.shard_id())).unwrap();
    assert_eq!(final_rel.reclaimed_object_bytes, 4_400);
    assert_eq!(final_rel.reclaimed_metadata_bytes, meta_s2);
    assert_eq!(store.usage_snapshot().durable_bytes(), 0);
}
