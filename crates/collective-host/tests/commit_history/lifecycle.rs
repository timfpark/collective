//! Offline commits, pending local tips, and rollback on storage failure.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_host::{
    AuthorVerificationStatus, CachePolicy, Commit, CommitAuthor, CommitBounds, CommitOptions,
    CommitParentRef, DagNodeEdit, EditOptions, EnrollmentOptions, FnCommitLoader,
    HistoryIndexOptions, HistoryIndexWalkOptions, HistoryWalkOptions, HostConfig,
    LOCAL_COMMITS_NAMESPACE, LoadedCommit, ObjectEncryption, PendingLocalCommitTip,
    PublishAccessEnvelope, PublishError, ReadError, ReplicationConfig,
    walk_commit_history_with_loader,
};
use collective_object::{
    Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectError, ObjectRef, decode_envelope,
};
use collective_runtime::DurationNs;
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{
    FaultInjectStore, SuspendedFlushStore, TestNet, block_on_ready, key_from_byte, test_sign,
    test_verify, write_sample_tree,
};

#[test]
fn offline_commit_lifecycle_pins_records_tips_zero_clock_zero_network_and_rolls_back() {
    let net = TestNet::new();
    let remote_id = PeerId::new("remote-peer");
    let _remote = net.register_host(
        HostConfig::new(remote_id.clone()),
        10,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let mem_store = Arc::new(MemoryLocalStore::unlimited());
    let fault_store = Arc::new(FaultInjectStore::new(Arc::clone(&mem_store)));
    // Enable auto_track_published_roots with max_tracked_roots = 1 and pre-fill
    // it with an unrelated root to verify offline commits NEVER touch or block
    // on tracked_roots / OP_LIST_ROOTS.
    let unrelated_root = Cid::from_draft_sha256(b"unrelated-tracked-root");
    let host = net.register_host(
        HostConfig::new(PeerId::new("offline-editor"))
            .with_known_peers([remote_id.clone()])
            .with_replication(
                ReplicationConfig::new()
                    .with_auto_track_published_roots(true)
                    .with_max_tracked_roots(1)
                    .with_tracked_roots([unrelated_root.clone()]),
            ),
        11,
        Arc::clone(&fault_store),
    );

    let tree1 = write_sample_tree(&host, ObjectEncryption::Public, b"edition-1");
    net.clear_peer_calls();

    // Verify zero wall-clock reads: identical public commits at different
    // virtual clock times produce the exact same CID.
    let c1_commit = Commit::genesis(
        tree1.root_ref.clone(),
        None,
        "Initial public edition",
        Some(CommitAuthor::advisory_label("Branch 1").unwrap()),
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let c1_a = block_on_ready(host.write_commit(
        c1_commit.clone(),
        &CommitOptions::new().with_local_tip_key(b"county-archive"),
    ))
    .unwrap();

    net.clock.advance(DurationNs::from_secs(86_400));
    let c1_b = block_on_ready(host.write_commit(
        c1_commit,
        &CommitOptions::new().with_local_tip_key(b"county-archive"),
    ))
    .unwrap();
    assert_eq!(c1_a.commit_ref.cid(), c1_b.commit_ref.cid());
    assert_eq!(c1_a.commit.committed_at(), None);

    // Pinned, durably flushed, visible links == [R1], zero peer traffic,
    // and NOT advertised in tracked_roots / OP_LIST_ROOTS.
    assert!(block_on_ready(mem_store.is_object_durable(c1_a.commit_ref.cid())).unwrap());
    assert!(block_on_ready(mem_store.is_pinned(c1_a.commit_ref.cid())).unwrap());
    let c1_raw = mem_store.get_durable_object(c1_a.commit_ref.cid()).unwrap();
    let c1_env = decode_envelope(
        &c1_raw,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(c1_env.links(), &[tree1.root_ref.cid().clone()]);
    assert_eq!(host.tracked_roots(), vec![unrelated_root.clone()]);
    assert_eq!(net.total_peer_calls(), 0);

    // Pending local tip recorded durably under collection.local_commits.
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"county-archive")).unwrap(),
        Some(PendingLocalCommitTip::new(
            c1_a.commit_ref.cid().clone(),
            None
        ))
    );

    // Stack a second signed commit C2 with explicit advisory committed_at and
    // CommitAuthor::Signed under the same local_tip_key -> updates in place.
    let edit2 = block_on_ready(host.edit_dag_node(
        &tree1.root_ref,
        DagNodeEdit::set_leaf(["a"], b"edition-2"),
        &EditOptions::new(),
    ))
    .unwrap();
    let author_pk = b"branch-1-author-pk".to_vec();
    let c2_signed = Commit::new(
        edit2.root_ref.clone(),
        vec![CommitParentRef::bare(c1_a.commit_ref.cid().clone())],
        Some(1_735_000_000),
        "Signed correction",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap()
    .sign_author(
        author_pk.clone(),
        |transcript| test_sign(&author_pk, transcript),
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();

    // Inject a flush failure first: verify atomic rollback restores C1's
    // pending tip, unpins C2, and deletes C2!
    fault_store.fail_next_flush(LocalStoreError::Io("injected commit flush error".into()));
    assert!(matches!(
        block_on_ready(host.write_commit(
            c2_signed.clone(),
            &CommitOptions::new().with_local_tip_key(b"county-archive"),
        )),
        Err(PublishError::LocalStore(LocalStoreError::Io(_)))
    ));
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"county-archive")).unwrap(),
        Some(PendingLocalCommitTip::new(
            c1_a.commit_ref.cid().clone(),
            None
        ))
    );

    // Now succeed cleanly.
    let c2 = block_on_ready(host.write_commit(
        c2_signed,
        &CommitOptions::new().with_local_tip_key(b"county-archive"),
    ))
    .unwrap();
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"county-archive")).unwrap(),
        Some(PendingLocalCommitTip::new(
            c2.commit_ref.cid().clone(),
            None
        ))
    );
    let read_c2 = block_on_ready(host.read_commit(&c2.commit_ref)).unwrap();
    assert!(!read_c2.encrypted);
    assert_eq!(read_c2.commit.committed_at(), Some(1_735_000_000));
    assert_eq!(read_c2.commit.message(), "Signed correction");
    assert_eq!(
        read_c2.verify_author_signature(test_verify).unwrap(),
        AuthorVerificationStatus::SignedVerified
    );
    assert_eq!(
        read_c2.verify_author_signature(|_, _, _| false),
        Err(ObjectError::InvalidSignature)
    );

    // Unscoped commits supersede direct parent pending tips automatically and
    // never leak ObjectKey bytes into collection.local_commits metadata.
    let priv_tree = write_sample_tree(&host, ObjectEncryption::Keyed, b"priv-v1");
    let alice_key = key_from_byte(0xA1);
    let pc1 = block_on_ready(host.commit_edition(
        Vec::new(),
        priv_tree.root_ref.clone(),
        "private genesis",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
        ])),
    ))
    .unwrap();
    let pc1_key_bytes = pc1.commit_ref.key().unwrap().as_bytes().to_vec();
    let pc2 = block_on_ready(
        host.commit_edition(
            vec![CommitParentRef::bare(pc1.commit_ref.cid().clone())],
            priv_tree.root_ref.clone(),
            "private second",
            &CommitOptions::new()
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    let pc2_key_bytes = pc2.commit_ref.key().unwrap().as_bytes().to_vec();

    // Unscoped pc1 tip was superseded by pc2; raw metadata contains zero key bytes.
    assert_eq!(
        block_on_ready(host.pending_local_commit(pc1.commit_ref.cid().as_canonical_bytes()))
            .unwrap(),
        None
    );
    let pc2_tip =
        block_on_ready(host.pending_local_commit(pc2.commit_ref.cid().as_canonical_bytes()))
            .unwrap()
            .unwrap();
    assert_eq!(pc2_tip.commit_cid, *pc2.commit_ref.cid());
    assert_eq!(
        pc2_tip.envelope_cid,
        Some(pc2.access_envelope.as_ref().unwrap().cid.clone())
    );
    let raw_meta = block_on_ready(mem_store.get_metadata(
        &LOCAL_COMMITS_NAMESPACE,
        pc2.commit_ref.cid().as_canonical_bytes(),
    ))
    .unwrap()
    .unwrap();
    assert!(
        !raw_meta
            .windows(pc1_key_bytes.len())
            .any(|w| w == pc1_key_bytes.as_slice())
    );
    assert!(
        !raw_meta
            .windows(pc2_key_bytes.len())
            .any(|w| w == pc2_key_bytes.as_slice())
    );

    // Listing and clearing pending tips.
    let all_tips = block_on_ready(host.pending_local_commits()).unwrap();
    assert_eq!(all_tips.len(), 2);
    assert!(block_on_ready(host.clear_pending_local_commit(b"county-archive")).unwrap());
    assert!(!block_on_ready(host.clear_pending_local_commit(b"county-archive")).unwrap());
    assert_eq!(
        block_on_ready(host.pending_local_commits()).unwrap().len(),
        1
    );

    // Still ZERO peer requests and ZERO auto-advertisement!
    assert_eq!(net.total_peer_calls(), 0);
    assert_eq!(host.tracked_roots(), vec![unrelated_root]);
}

#[test]
fn tight_budget_rollback_send_futures_diamond_key_conflicts_and_chain_extension() {
    fn assert_send<F: Future + Send>(_: &F) {}

    let net = TestNet::new();
    let remote_id = PeerId::new("remote-edge");
    let remote_store = Arc::new(MemoryLocalStore::unlimited());
    let _remote = net.register_host(
        HostConfig::new(remote_id.clone()),
        90,
        Arc::clone(&remote_store),
    );

    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.register_host(
        HostConfig::new(PeerId::new("edge-host"))
            .with_known_peers([remote_id])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        91,
        Arc::clone(&store),
    );

    assert_eq!(LOCAL_COMMITS_NAMESPACE.as_str(), "collection.local_commits");

    let r1 = write_sample_tree(&host, ObjectEncryption::Public, b"edge-v1").root_ref;
    let c1 =
        block_on_ready(host.commit_edition(Vec::new(), r1.clone(), "c1", &CommitOptions::new()))
            .unwrap();

    // Tight-budget CapacityExceeded during unscoped successor commit C2 must
    // cleanly restore C1's pending local tip and leave no partial writes/pins!
    let usage_before = store.usage_snapshot();
    // Allow enough space for C2's object bytes, but fail on pin or metadata!
    let c2_preview = Commit::new(
        r1.clone(),
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        None,
        "c2 tight budget",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let (c2_encoded, _) = host
        .encode_commit(
            &c2_preview,
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let tight_budget = usage_before.durable_bytes() + c2_encoded.raw_bytes().len() as u64;
    store.set_budget(tight_budget).unwrap();

    assert!(matches!(
        block_on_ready(host.write_commit(c2_preview, &CommitOptions::new())),
        Err(PublishError::LocalStore(
            LocalStoreError::CapacityExceeded { .. }
        ))
    ));
    // C1's pending tip is intact, C2 was rolled back completely, usage unchanged!
    assert_eq!(
        block_on_ready(host.pending_local_commit(c1.commit_ref.cid().as_canonical_bytes()))
            .unwrap(),
        Some(PendingLocalCommitTip::new(
            c1.commit_ref.cid().clone(),
            None
        ))
    );
    assert!(!block_on_ready(store.contains_object(c2_encoded.cid())).unwrap());
    assert_eq!(
        store.usage_snapshot().live_bytes(),
        usage_before.live_bytes()
    );
    store.set_budget(u64::MAX).unwrap();

    // Verify all primary async Host commit/history/enrollment futures are Send.
    {
        let f_read = host.read_commit(&c1.commit_ref);
        assert_send(&f_read);
        let walk_opts = HistoryWalkOptions::new();
        let f_walk = host.walk_commit_history(&c1.commit_ref, &walk_opts);
        assert_send(&f_walk);
        let idx_walk_opts = HistoryIndexWalkOptions::new();
        let f_idx_walk = host.walk_history_index(c1.commit_ref.cid(), &idx_walk_opts);
        assert_send(&f_idx_walk);
        let enroll_opts = EnrollmentOptions::default();
        let f_enroll = host.enroll_commit_readers(
            &c1.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x01)]),
            &enroll_opts,
        );
        assert_send(&f_enroll);
    }

    // Conflicting keys for the same encrypted ancestor across two merge branches
    // MUST fail with ObjectError::DecryptionFailed.
    let bounds = CommitBounds::DRAFT_DEFAULT;
    let cid_base = Cid::from_draft_sha256(b"enc-base");
    let cid_left = Cid::from_draft_sha256(b"enc-left");
    let cid_right = Cid::from_draft_sha256(b"enc-right");
    let cid_merge = Cid::from_draft_sha256(b"enc-merge");
    let k1 = key_from_byte(0x01);
    let k2 = key_from_byte(0x02);
    let dummy_root = ObjectRef::keyed(Cid::from_draft_sha256(b"enc-r"), key_from_byte(0x03));

    let mut conflict_graph: BTreeMap<Cid, Commit> = BTreeMap::new();
    conflict_graph.insert(
        cid_base.clone(),
        Commit::genesis(dummy_root.clone(), None, "base", None, &bounds).unwrap(),
    );
    conflict_graph.insert(
        cid_left.clone(),
        Commit::new(
            dummy_root.clone(),
            vec![CommitParentRef::keyed(cid_base.clone(), k1.clone())],
            None,
            "left",
            None,
            &bounds,
        )
        .unwrap(),
    );
    conflict_graph.insert(
        cid_right.clone(),
        Commit::new(
            dummy_root.clone(),
            vec![CommitParentRef::keyed(cid_base.clone(), k2)],
            None,
            "right",
            None,
            &bounds,
        )
        .unwrap(),
    );
    conflict_graph.insert(
        cid_merge.clone(),
        Commit::new(
            dummy_root,
            vec![
                CommitParentRef::keyed(cid_left.clone(), k1.clone()),
                CommitParentRef::keyed(cid_right.clone(), k1.clone()),
            ],
            None,
            "merge",
            None,
            &bounds,
        )
        .unwrap(),
    );
    let mut conflict_loader = FnCommitLoader::new(|_depth, obj_ref: &ObjectRef| {
        Ok(LoadedCommit {
            encrypted: true,
            commit: conflict_graph.get(obj_ref.cid()).unwrap().clone(),
        })
    });
    let conflict_err = block_on_ready(walk_commit_history_with_loader(
        &ObjectRef::keyed(cid_merge, k1),
        &HistoryWalkOptions::new(),
        &mut conflict_loader,
    ))
    .unwrap_err();
    assert!(matches!(
        conflict_err,
        ReadError::Object {
            cid,
            source: ObjectError::DecryptionFailed,
            ..
        } if cid == cid_base
    ));

    // Remote walk_commit_history following a Keyed parent to a remote plaintext
    // commit MUST fail with ReferenceCodecMismatch without caching the remote commit!
    let remote_plain_commit = Commit::genesis(
        ObjectRef::public(Cid::from_draft_sha256(b"remote-plain-r")),
        None,
        "remote plaintext",
        None,
        &bounds,
    )
    .unwrap();
    let (remote_plain_obj, _) = host
        .encode_commit(
            &remote_plain_commit,
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(remote_store.put_object(
        remote_plain_obj.cid(),
        Arc::from(remote_plain_obj.raw_bytes()),
    ))
    .unwrap();
    block_on_ready(remote_store.flush()).unwrap();

    let key_tree = write_sample_tree(&host, ObjectEncryption::Keyed, b"k-data");
    let local_child = Commit::new(
        key_tree.root_ref,
        vec![CommitParentRef::keyed(
            remote_plain_obj.cid().clone(),
            key_from_byte(0xF1),
        )],
        None,
        "child with downgraded remote parent",
        None,
        &bounds,
    )
    .unwrap();
    // Write succeeds offline because remote_plain_obj is absent locally.
    let local_child_pub =
        block_on_ready(host.write_commit(local_child, &CommitOptions::new())).unwrap();
    // Remote walk fetches remote_plain_obj and rejects downgrade BEFORE caching!
    let remote_walk_err = block_on_ready(host.walk_commit_history(
        &local_child_pub.commit_ref,
        &HistoryWalkOptions::new().with_allow_remote_fetch(true),
    ))
    .unwrap_err();
    assert!(matches!(
        remote_walk_err,
        ReadError::Object {
            cid,
            source: ObjectError::ReferenceCodecMismatch,
            ..
        } if cid == *remote_plain_obj.cid()
    ));
    assert!(!block_on_ready(store.contains_object(remote_plain_obj.cid())).unwrap());

    // Extending an existing paged HistoryIndex chain via prev_index = Some(old_head).
    let older_entries = vec![
        Cid::from_draft_sha256(b"ed-2"),
        Cid::from_draft_sha256(b"ed-1"),
    ];
    let newer_entries = vec![
        Cid::from_draft_sha256(b"ed-5"),
        Cid::from_draft_sha256(b"ed-4"),
        Cid::from_draft_sha256(b"ed-3"),
    ];
    let base_chain = block_on_ready(host.write_paged_history_index_chain(
        older_entries.clone(),
        2,
        None,
        &HistoryIndexOptions::new(),
    ))
    .unwrap();
    let extended_chain = block_on_ready(host.write_paged_history_index_chain(
        newer_entries.clone(),
        2,
        Some(base_chain.head_cid.clone()),
        &HistoryIndexOptions::new(),
    ))
    .unwrap();
    let full_walk = block_on_ready(
        host.walk_history_index(&extended_chain.head_cid, &HistoryIndexWalkOptions::new()),
    )
    .unwrap();
    assert_eq!(full_walk.pages.len(), 3);
    let mut expected_all = newer_entries;
    expected_all.extend(older_entries);
    assert_eq!(full_walk.entries, expected_all);
    assert!(!full_walk.truncated);
    assert_eq!(full_walk.stopped_prev_index, None);
}

#[test]
fn pending_local_commit_reads_serialize_with_in_flight_flush_and_rollback() {
    let net = TestNet::new();
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    let store = Arc::new(SuspendedFlushStore::new(Arc::clone(&raw_store)));
    let host = net.host(
        HostConfig::new(PeerId::new("atomic-tip-host")),
        96,
        Arc::clone(&store),
    );

    let r1 = write_sample_tree(&host, ObjectEncryption::Public, b"tip-v1").root_ref;
    let r2 = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["a"], b"tip-v2"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // 10e. Default bare-CID tip keys: C2 deletes C1's metadata key and inserts
    //      C2's metadata key before flush(). Concurrent readers MUST block
    //      across the suspended flush and observe only C1 after rollback.
    let c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "c1 default key",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c1_key = c1.commit_ref.cid().as_canonical_bytes().to_vec();
    let expected_c1_tip = PendingLocalCommitTip {
        commit_cid: c1.commit_ref.cid().clone(),
        envelope_cid: None,
    };

    store.suspend_next_flush();
    let default_opts = CommitOptions::new();
    let mut c2_fut = pin!(host.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r2.clone(),
        "c2 fails on flush",
        &default_opts,
    ));
    assert!(matches!(c2_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(store.is_flush_suspended());

    // Confirm the raw backing store genuinely deleted C1's key and wrote an
    // uncommitted replacement key during the flush window.
    assert!(
        block_on_ready(raw_store.get_metadata(&LOCAL_COMMITS_NAMESPACE, &c1_key))
            .unwrap()
            .is_none()
    );
    let raw_keys_mid_tx =
        block_on_ready(raw_store.list_metadata_keys(&LOCAL_COMMITS_NAMESPACE)).unwrap();
    assert_eq!(raw_keys_mid_tx.len(), 1);
    let uncommitted_c2_key = raw_keys_mid_tx[0].to_vec();
    assert_ne!(uncommitted_c2_key, c1_key);

    // Concurrent pending-tip readers MUST NOT observe the missing C1, the
    // uncommitted C2, or an inconsistent listing while flush is suspended.
    let mut read_c1_fut = pin!(host.pending_local_commit(&c1_key));
    let mut read_c2_fut = pin!(host.pending_local_commit(&uncommitted_c2_key));
    let mut read_all_fut = pin!(host.pending_local_commits());
    assert!(matches!(read_c1_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(matches!(read_c2_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(matches!(read_all_fut.as_mut().poll(&mut cx), Poll::Pending));

    // Fail the suspended flush -> commit rolls back cleanly and releases gate.
    store.complete_suspended_flush(Err(LocalStoreError::Io("simulated flush error".to_owned())));
    let c2_err = match c2_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Err(err)) => err,
        other => panic!("expected failed commit after flush error, got {other:?}"),
    };
    assert!(matches!(
        c2_err,
        PublishError::LocalStore(LocalStoreError::Io(_))
    ));

    // Now every queued concurrent reader completes and observes ONLY durable C1!
    assert_eq!(
        read_c1_fut.as_mut().poll(&mut cx),
        Poll::Ready(Ok(Some(expected_c1_tip.clone())))
    );
    assert_eq!(read_c2_fut.as_mut().poll(&mut cx), Poll::Ready(Ok(None)));
    assert_eq!(
        read_all_fut.as_mut().poll(&mut cx),
        Poll::Ready(Ok(vec![(c1_key.clone(), expected_c1_tip)]))
    );

    // 10f. Explicit scope key: verify overwrite rollback AND successful flush
    //      visibility after release.
    let scope = b"county-archive";
    let scoped_opts = CommitOptions::new().with_local_tip_key(scope.as_slice());
    let sc1 =
        block_on_ready(host.commit_edition(Vec::new(), r1, "scoped c1", &scoped_opts)).unwrap();
    let expected_sc1 = PendingLocalCommitTip {
        commit_cid: sc1.commit_ref.cid().clone(),
        envelope_cid: None,
    };

    // Suspend & fail overwrite -> concurrent reader observes sc1.
    store.suspend_next_flush();
    let mut sc2_fail_fut = pin!(host.commit_edition(
        vec![CommitParentRef::bare(sc1.commit_ref.cid().clone())],
        r2.clone(),
        "scoped c2 rolled back",
        &scoped_opts,
    ));
    assert!(matches!(sc2_fail_fut.as_mut().poll(&mut cx), Poll::Pending));
    let mut read_scope_fail = pin!(host.pending_local_commit(scope));
    assert!(matches!(
        read_scope_fail.as_mut().poll(&mut cx),
        Poll::Pending
    ));
    store.complete_suspended_flush(Err(LocalStoreError::Io("scoped flush failed".to_owned())));
    assert!(matches!(
        sc2_fail_fut.as_mut().poll(&mut cx),
        Poll::Ready(Err(PublishError::LocalStore(LocalStoreError::Io(_))))
    ));
    assert_eq!(
        read_scope_fail.as_mut().poll(&mut cx),
        Poll::Ready(Ok(Some(expected_sc1)))
    );

    // Suspend & succeed overwrite -> concurrent reader waits until flush
    // succeeds and then observes committed sc2.
    store.suspend_next_flush();
    let mut sc2_ok_fut = pin!(host.commit_edition(
        vec![CommitParentRef::bare(sc1.commit_ref.cid().clone())],
        r2,
        "scoped c2 committed",
        &scoped_opts,
    ));
    assert!(matches!(sc2_ok_fut.as_mut().poll(&mut cx), Poll::Pending));
    let mut read_scope_ok = pin!(host.pending_local_commit(scope));
    assert!(matches!(
        read_scope_ok.as_mut().poll(&mut cx),
        Poll::Pending
    ));
    store.complete_suspended_flush(Ok(()));
    let sc2 = match sc2_ok_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(pub_commit)) => pub_commit,
        other => panic!("expected committed sc2, got {other:?}"),
    };
    assert_eq!(
        read_scope_ok.as_mut().poll(&mut cx),
        Poll::Ready(Ok(Some(PendingLocalCommitTip {
            commit_cid: sc2.commit_ref.cid().clone(),
            envelope_cid: None,
        })))
    );
}
