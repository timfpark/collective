//! Offline commit chaining, retention via visible links, and rollback on
//! storage failure (ADRs 0003 and 0013).

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use collective_host::{
    Commit, CommitBounds, CommitOptions, CommitParentRef, DagNode, DagNodeEdit,
    DraftAccessGrantResolver, EditError, EditOptions, HostConfig, ObjectEncryption,
    PublishAccessEnvelope, PublishError, PublishOptions, ReadError, RetireError, RetireMode,
    RetireOptions, RetireRollbackOperation,
};
use collective_object::{
    Cid, CidVersion, CompressionCodec, EnvelopeVersion, FormatPolicy, HashAlgorithm, ObjectBounds,
    ObjectError, ObjectRef, WriteEncryption, encode_commit, encode_object,
};
use collective_runtime::BoxFuture;
use collective_storage::{CompletenessStatus, LocalStore, LocalStoreError, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{
    TestNet, block_on_ready, check_completeness, key_from_byte, publish_sample_dag_node_tree,
};

#[test]
fn offline_commit_chaining_excludes_parent_from_visible_links_and_survives_history_retirement() {
    let net = TestNet::new();
    let remote_peer = PeerId::new("unused-peer");
    let remote_store = Arc::new(MemoryLocalStore::unlimited());
    let _remote = net.register_host(
        HostConfig::new(remote_peer.clone()),
        50,
        Arc::clone(&remote_store),
    );

    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("committer")).with_known_peers([remote_peer.clone()]),
        51,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0xC1);
    let bob_key = key_from_byte(0xC2);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());
    let bob_resolver = DraftAccessGrantResolver::new(bob_key);

    // Private keyed DAG R1 -> C1, then edit R1 -> R2 -> C2 (with E_C2 for Alice only).
    let tree = publish_sample_dag_node_tree(&host, ObjectEncryption::Keyed, &PublishOptions::new());
    let r1 = tree.published.root_ref.clone();

    // Public commit wrapping a Keyed root MUST be rejected with KeyInPlaintext (ADR 0010, ADR 0013).
    assert_eq!(
        block_on_ready(host.commit_edition(
            Vec::new(),
            r1.clone(),
            "forbidden plaintext key",
            &CommitOptions::new().with_encryption(ObjectEncryption::Public),
        )),
        Err(PublishError::Object(ObjectError::KeyInPlaintext))
    );

    // Initial commit C1 (100% offline, 0 peer calls).
    let c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "initial edition",
        &CommitOptions::new(),
    ))
    .unwrap();
    assert!(c1.commit_ref.is_keyed());
    assert!(c1.commit.parents().is_empty());
    assert_eq!(c1.commit.data_root(), &r1);
    assert_eq!(c1.objects_written, 1);

    let c1_env = block_on_ready(host.fetch_object_bytes(c1.commit_ref.cid())).unwrap();
    assert_eq!(c1_env.links(), &[r1.cid().clone()]);

    // Edit R1 -> R2 offline.
    let edit = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
        &EditOptions::new(),
    ))
    .unwrap();
    let r2 = edit.root_ref.clone();

    // Successor commit C2 mentioning C1 as historical parent + AccessEnvelope for Alice.
    let c2 = block_on_ready(
        host.commit_edition(
            vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
            r2.clone(),
            "correct slot-0",
            &CommitOptions::new()
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    assert!(c2.commit_ref.is_keyed());
    assert_eq!(
        c2.commit.parents(),
        &[CommitParentRef::bare(c1.commit_ref.cid().clone())]
    );
    assert_eq!(c2.commit.data_root(), &r2);
    assert_eq!(c2.objects_written, 2);
    let e_c2 = c2.access_envelope.as_ref().unwrap().cid.clone();

    // ADR 0003: C2 visible links MUST contain ONLY [R2.cid()], NEVER C1.cid()!
    let c2_env = block_on_ready(host.fetch_object_bytes(c2.commit_ref.cid())).unwrap();
    assert_eq!(c2_env.links(), &[r2.cid().clone()]);
    assert!(!c2_env.links().contains(c1.commit_ref.cid()));

    // Alice opens C2 via envelope; Bob gets MissingPermission.
    let read_c2 = block_on_ready(host.read_commit_via_envelope(&e_c2, &alice_resolver)).unwrap();
    assert_eq!(
        read_c2.commit.parents(),
        &[CommitParentRef::bare(c1.commit_ref.cid().clone())]
    );
    assert_eq!(read_c2.commit.data_root(), &r2);
    assert_eq!(read_c2.envelope_cid, Some(e_c2.clone()));
    assert!(matches!(
        block_on_ready(host.read_commit_via_envelope(&e_c2, &bob_resolver)),
        Err(ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        })
    ));

    // Committing an unretained root fails offline with UnavailableLocally (0 peer calls).
    let absent_ref = ObjectRef::public(Cid::from_draft_sha256(b"never-stored"));
    assert!(matches!(
        block_on_ready(host.commit_edition(Vec::new(), absent_ref, "", &CommitOptions::new())),
        Err(PublishError::LocalStore(
            LocalStoreError::UnavailableLocally
        ))
    ));

    // Retire obsolete C1 and R1 completely; C2 must remain a CompleteCopy!
    let retired = block_on_ready(host.retire_roots(
        &[c1.commit_ref.cid().clone(), r1.cid().clone()],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert!(retired.deleted_cids.contains(c1.commit_ref.cid()));
    assert!(retired.deleted_cids.contains(r1.cid()));
    assert!(retired.deleted_cids.contains(tree.branch_a.cid()));
    assert!(retired.deleted_cids.contains(tree.a_slot_0.cid()));
    assert!(!retired.deleted_cids.contains(tree.branch_b.cid()));
    assert!(!retired.deleted_cids.contains(tree.a_slot_1.cid()));
    assert!(!retired.deleted_cids.contains(tree.b_slot_0.cid()));

    // C2 and E_C2 are still 100% CompleteCopy even after C1 and R1 are deleted!
    assert_eq!(
        check_completeness(&store, c2.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&store, &e_c2),
        CompletenessStatus::CompleteCopy
    );

    // Committing a new edition C3 mentioning an already-deleted parent CID works offline.
    let c3 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r2,
        "after retirement",
        &CommitOptions::new(),
    ))
    .unwrap();
    assert_eq!(
        c3.commit.parents(),
        &[CommitParentRef::bare(c1.commit_ref.cid().clone())]
    );

    // Zero network activity across the entire offline commit & retirement workflow.
    assert_eq!(net.total_peer_calls(), 0);

    // Remote read_commit rejects a faulty Commit whose visible links leak
    // `parent` with LinkMismatch BEFORE caching into LocalStore.
    let mut bad_links = vec![c1.commit_ref.cid().clone(), r1.cid().clone()];
    bad_links.sort();
    let bad_commit = Commit::new(
        ObjectRef::public(r1.cid().clone()),
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        None,
        "leaked parent link",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let bad_obj = encode_object(
        &bad_links,
        &encode_commit(&bad_commit),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    block_on_ready(remote_store.put_object(bad_obj.cid(), Arc::from(bad_obj.raw_bytes()))).unwrap();
    block_on_ready(remote_store.flush()).unwrap();

    let bad_read = block_on_ready(host.read_commit(&bad_obj.public_ref())).unwrap_err();
    assert!(matches!(
        bad_read,
        ReadError::Object {
            source: ObjectError::LinkMismatch { .. },
            ..
        }
    ));
    // Writer-fault Commit was NOT cached into LocalStore!
    assert!(!block_on_ready(store.contains_object(bad_obj.cid())).unwrap());
    let _ = remote_peer;
}

#[test]
fn edition_retirement_unpin_only_and_gc_preserve_shared_objects_and_enforce_safety() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("retirer")),
        60,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0xD1);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());

    let tree = publish_sample_dag_node_tree(
        &host,
        ObjectEncryption::Keyed,
        &PublishOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
        ])),
    );
    let r1 = tree.published.root_ref.clone();
    let e1 = tree.published.access_envelope.as_ref().unwrap().cid.clone();

    let edit = block_on_ready(
        host.edit_dag_node(
            &r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
            &EditOptions::new()
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    let r2 = edit.root_ref.clone();
    let e2 = edit.access_envelope.as_ref().unwrap().cid.clone();

    // A. Retiring ONLY R1 while E1 (which links to R1) is still pinned must
    //    NOT delete any object reachable from E1.
    let keep_via_e1 =
        block_on_ready(host.retire_root(r1.cid(), &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(keep_via_e1.unpinned_roots, vec![r1.cid().clone()]);
    assert!(keep_via_e1.deleted_cids.is_empty());
    assert_eq!(keep_via_e1.reclaimed_bytes, 0);
    assert_eq!(
        check_completeness(&store, &e1),
        CompletenessStatus::CompleteCopy
    );

    // B. ADR 0008 Stage 2 Hosting Cost: UnpinOnly removes E1's pin and leaves
    //    all newly orphaned objects measurable in LocalStore.
    let usage_before_unpin = store.usage_snapshot();
    let unpinned = block_on_ready(host.unpin_root(&e1)).unwrap();
    assert_eq!(unpinned.unpinned_roots, vec![e1.clone()]);
    assert!(unpinned.deleted_cids.is_empty());
    assert_eq!(unpinned.reclaimed_bytes, 0);

    let mut expected_orphans = vec![
        e1.clone(),
        r1.cid().clone(),
        tree.branch_a.cid().clone(),
        tree.a_slot_0.cid().clone(),
    ];
    expected_orphans.sort();
    assert_eq!(unpinned.remaining_orphaned_cids, expected_orphans);
    let expected_orphan_bytes: u64 = expected_orphans
        .iter()
        .map(|cid| block_on_ready(store.object_size(cid)).unwrap())
        .sum();
    assert_eq!(unpinned.remaining_orphaned_bytes, expected_orphan_bytes);

    let mut expected_shared = vec![
        tree.branch_b.cid().clone(),
        tree.a_slot_1.cid().clone(),
        tree.b_slot_0.cid().clone(),
    ];
    expected_shared.sort();
    assert_eq!(unpinned.shared_retained_cids, expected_shared);

    // Durable object bytes did NOT decrease under UnpinOnly (orphans stay visible!).
    let usage_after_unpin = store.usage_snapshot();
    assert_eq!(
        usage_after_unpin.durable_object_bytes,
        usage_before_unpin.durable_object_bytes
    );
    assert_eq!(usage_after_unpin.volatile_bytes(), 0);

    // C. Subsequent CollectUnreferenced on already-unpinned E1 reclaims exact
    //    orphaned bytes while leaving R2 / E2 and all shared objects intact.
    let collected =
        block_on_ready(host.retire_root(&e1, &RetireOptions::collect_unreferenced())).unwrap();
    assert!(collected.unpinned_roots.is_empty()); // already unpinned in step B
    assert_eq!(collected.deleted_cids, expected_orphans);
    assert_eq!(collected.reclaimed_bytes, expected_orphan_bytes);
    assert_eq!(collected.shared_retained_cids, expected_shared);
    assert!(collected.remaining_orphaned_cids.is_empty());
    assert_eq!(collected.remaining_orphaned_bytes, 0);

    let usage_after_gc = store.usage_snapshot();
    assert_eq!(
        usage_after_gc.durable_object_bytes,
        usage_after_unpin.durable_object_bytes - expected_orphan_bytes
    );
    assert_eq!(usage_after_gc.volatile_bytes(), 0);

    // Every deleted object is gone; every R2/shared object is intact and readable.
    for cid in &expected_orphans {
        assert!(!block_on_ready(store.contains_object(cid)).unwrap());
    }
    assert_eq!(
        check_completeness(&store, &e2),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&store, r2.cid()),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path_via_envelope(
            &e2,
            &alice_resolver,
            &["branch-a", "slot-0"],
        ))
        .unwrap()
        .value,
        DagNode::leaf(b"1891")
    );
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path_via_envelope(
            &e2,
            &alice_resolver,
            &["branch-a", "slot-1"],
        ))
        .unwrap()
        .value,
        DagNode::leaf(b"1894")
    );
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path_via_envelope(
            &e2,
            &alice_resolver,
            &["branch-b", "slot-0"],
        ))
        .unwrap()
        .value,
        DagNode::leaf(b"watershed")
    );

    // Idempotent second call after GC does nothing.
    let second =
        block_on_ready(host.retire_root(&e1, &RetireOptions::collect_unreferenced())).unwrap();
    assert!(second.deleted_cids.is_empty());
    assert_eq!(second.reclaimed_bytes, 0);

    // D. Individually pinned child object (`pinned_eviction_count == 0`).
    let pin_store = Arc::new(MemoryLocalStore::unlimited());
    let pin_host = net.host(
        HostConfig::new(PeerId::new("pin-guard")),
        61,
        Arc::clone(&pin_store),
    );
    let pin_tree =
        publish_sample_dag_node_tree(&pin_host, ObjectEncryption::Public, &PublishOptions::new());
    block_on_ready(pin_store.pin_object(pin_tree.a_slot_0.cid())).unwrap();
    block_on_ready(pin_store.flush()).unwrap();

    let pin_retired = block_on_ready(pin_host.retire_root(
        pin_tree.published.root_ref.cid(),
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert_eq!(
        pin_retired.shared_retained_cids,
        vec![pin_tree.a_slot_0.cid().clone()]
    );
    assert!(!pin_retired.deleted_cids.contains(pin_tree.a_slot_0.cid()));
    assert!(block_on_ready(pin_store.is_pinned(pin_tree.a_slot_0.cid())).unwrap());
    assert!(block_on_ready(pin_store.contains_object(pin_tree.a_slot_0.cid())).unwrap());

    // E. Unpinned host protecting R2 via RetireOptions::with_retained_roots.
    let unpinned_store = Arc::new(MemoryLocalStore::unlimited());
    let unpinned_host = net.host(
        HostConfig::new(PeerId::new("unpinned-host")).with_pin_published_roots(false),
        62,
        Arc::clone(&unpinned_store),
    );
    let u_tree = publish_sample_dag_node_tree(
        &unpinned_host,
        ObjectEncryption::Public,
        &PublishOptions::new(),
    );
    let u_r1 = u_tree.published.root_ref.clone();
    let u_edit = block_on_ready(unpinned_host.edit_dag_node(
        &u_r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
        &EditOptions::new(),
    ))
    .unwrap();
    let u_retired = block_on_ready(unpinned_host.retire_root(
        u_r1.cid(),
        &RetireOptions::collect_unreferenced().with_retained_roots([u_edit.root_ref.cid().clone()]),
    ))
    .unwrap();
    assert_eq!(u_retired.deleted_cids.len(), 3); // R1, branch-a, slot-0
    assert_eq!(
        check_completeness(&unpinned_store, u_edit.root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );

    // F. ADR 0003 safety: UnknownEnvelopeVersion on a surviving pinned root
    //    blocks CollectUnreferenced cleanly without mutating store, while
    //    UnpinOnly still succeeds without deleting anything.
    let unk_store = Arc::new(MemoryLocalStore::unlimited());
    let unk_host = net.host(
        HostConfig::new(PeerId::new("unknown-env-guard")),
        63,
        Arc::clone(&unk_store),
    );
    let unk_tree =
        publish_sample_dag_node_tree(&unk_host, ObjectEncryption::Public, &PublishOptions::new());
    let mut future_raw = vec![0x82, 0x00];
    future_raw.extend_from_slice(b"future-payload");
    let future_cid = Cid::from_draft_sha256(&future_raw);
    block_on_ready(unk_store.put_object(&future_cid, Arc::from(future_raw))).unwrap();
    block_on_ready(unk_store.pin_object(&future_cid)).unwrap();
    block_on_ready(unk_store.flush()).unwrap();

    let gc_err = block_on_ready(unk_host.retire_root(
        unk_tree.published.root_ref.cid(),
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap_err();
    assert_eq!(
        gc_err,
        RetireError::UnknownRetainedChildren {
            at: future_cid,
            version: EnvelopeVersion::from_u8(0x82),
        }
    );
    // R1 is still pinned and untouched after rejected GC.
    assert!(block_on_ready(unk_store.is_pinned(unk_tree.published.root_ref.cid())).unwrap());
    // UnpinOnly still succeeds safely without deleting anything, and does NOT
    // falsely classify uncertain objects as definitively orphaned.
    let safe_unpin = block_on_ready(unk_host.retire_root(
        unk_tree.published.root_ref.cid(),
        &RetireOptions::new().with_mode(RetireMode::UnpinOnly),
    ))
    .unwrap();
    assert_eq!(
        safe_unpin.unpinned_roots,
        vec![unk_tree.published.root_ref.cid().clone()]
    );
    assert!(safe_unpin.deleted_cids.is_empty());
    assert!(safe_unpin.remaining_orphaned_cids.is_empty());
    assert_eq!(safe_unpin.remaining_orphaned_bytes, 0);
    assert_eq!(safe_unpin.uncertain_cids.len(), 6);
    assert!(safe_unpin.uncertain_bytes > 0);
    assert!(block_on_ready(unk_store.contains_object(unk_tree.published.root_ref.cid())).unwrap());
}

#[test]
fn edit_and_retire_roll_back_cleanly_on_storage_failure() {
    let net = TestNet::new();

    // A. Edit hitting CapacityExceeded rolls back all volatile writes & pins.
    let edit_store = Arc::new(MemoryLocalStore::unlimited());
    let edit_host = net.host(
        HostConfig::new(PeerId::new("budget-editor")),
        70,
        Arc::clone(&edit_store),
    );
    let tree =
        publish_sample_dag_node_tree(&edit_host, ObjectEncryption::Public, &PublishOptions::new());
    let r1 = tree.published.root_ref.clone();
    let baseline = edit_store.usage_snapshot();
    // Allow room for only 1 new leaf object, forcing CapacityExceeded mid-batch.
    edit_store
        .set_budget(baseline.durable_bytes() + 90)
        .unwrap();

    let edit_err = block_on_ready(edit_host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-over-budget"),
        &EditOptions::new(),
    ))
    .unwrap_err();
    assert!(matches!(
        edit_err,
        EditError::LocalStore(LocalStoreError::CapacityExceeded { .. })
    ));
    let after_failed_edit = edit_store.usage_snapshot();
    assert_eq!(
        after_failed_edit.live_object_bytes,
        baseline.durable_object_bytes
    );
    assert_eq!(
        after_failed_edit.live_metadata_bytes,
        baseline.durable_metadata_bytes
    );
    assert!(!after_failed_edit.has_unflushed_changes);
    assert_eq!(
        check_completeness(&edit_store, r1.cid()),
        CompletenessStatus::CompleteCopy
    );

    // B. Retire hitting Io on flush rolls back deleted objects and re-pins R1.
    let retire_store = Arc::new(MemoryLocalStore::unlimited());
    let retire_host = net.host(
        HostConfig::new(PeerId::new("io-retirer")),
        71,
        Arc::clone(&retire_store),
    );
    let r_tree = publish_sample_dag_node_tree(
        &retire_host,
        ObjectEncryption::Public,
        &PublishOptions::new(),
    );
    let r_root = r_tree.published.root_ref.cid().clone();
    let all_cids: BTreeSet<Cid> = r_tree.objects_by_cid.keys().cloned().collect();
    let retire_baseline = retire_store.usage_snapshot();

    // Inject Io errors so unpin + 6 deletes succeed, then flush fails!
    // Before flush, retire_roots executes:
    //   1 pinned_cids + 6 get_object (retired walk; no surviving pins!)
    //   + 1 unpin_object + 6 delete_object = 14 store calls before flush.
    // Let's inject the Io error right on delete_object or flush via a tiny wrapper!
    struct FailOnFlushStore {
        inner: Arc<MemoryLocalStore>,
        fail_flush: Arc<Mutex<bool>>,
        fail_put_count: Arc<Mutex<usize>>,
    }

    impl LocalStore for FailOnFlushStore {
        fn get_object<'a>(
            &'a self,
            cid: &'a Cid,
        ) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
            self.inner.get_object(cid)
        }
        fn contains_object<'a>(
            &'a self,
            cid: &'a Cid,
        ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
            self.inner.contains_object(cid)
        }
        fn is_object_durable<'a>(
            &'a self,
            cid: &'a Cid,
        ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
            self.inner.is_object_durable(cid)
        }
        fn put_object<'a>(
            &'a self,
            cid: &'a Cid,
            bytes: Arc<[u8]>,
        ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            let mut rem = self.fail_put_count.lock().unwrap();
            if *rem > 0 {
                *rem -= 1;
                return Box::pin(async {
                    Err(LocalStoreError::Io("injected rollback put failure".into()))
                });
            }
            drop(rem);
            self.inner.put_object(cid, bytes)
        }
        fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.delete_object(cid)
        }
        fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
            self.inner.object_size(cid)
        }
        fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
            self.inner.list_object_cids()
        }
        fn get_metadata<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
            key: &'a [u8],
        ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
            self.inner.get_metadata(namespace, key)
        }
        fn put_metadata<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
            key: &'a [u8],
            value: Arc<[u8]>,
        ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.put_metadata(namespace, key, value)
        }
        fn delete_metadata<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
            key: &'a [u8],
        ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.delete_metadata(namespace, key)
        }
        fn list_metadata_keys<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
        ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
            self.inner.list_metadata_keys(namespace)
        }
        fn is_metadata_durable<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
            key: &'a [u8],
        ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
            self.inner.is_metadata_durable(namespace, key)
        }
        fn metadata_size<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
            key: &'a [u8],
        ) -> BoxFuture<'a, Result<Option<u64>, LocalStoreError>> {
            self.inner.metadata_size(namespace, key)
        }
        fn pin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.pin_object(cid)
        }
        fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.unpin_object(cid)
        }
        fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
            self.inner.is_pinned(cid)
        }
        fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>> {
            self.inner.pinned_cids()
        }
        fn storage_usage<'a>(
            &'a self,
        ) -> BoxFuture<'a, Result<collective_storage::StorageUsage, LocalStoreError>> {
            self.inner.storage_usage()
        }
        fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            if *self.fail_flush.lock().unwrap() {
                return Box::pin(async {
                    Err(LocalStoreError::Io("injected flush failure".into()))
                });
            }
            self.inner.flush()
        }
    }

    let fail_flush = Arc::new(Mutex::new(true));
    let fail_put_count = Arc::new(Mutex::new(0usize));
    let wrapped_store = Arc::new(FailOnFlushStore {
        inner: Arc::clone(&retire_store),
        fail_flush: Arc::clone(&fail_flush),
        fail_put_count: Arc::clone(&fail_put_count),
    });
    let wrapped_host = net.host(
        HostConfig::new(PeerId::new("wrapped-retirer")),
        72,
        wrapped_store,
    );

    // Clean rollback when flush fails.
    let err =
        block_on_ready(wrapped_host.retire_root(&r_root, &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert!(matches!(
        err,
        RetireError::LocalStore(LocalStoreError::Io(_))
    ));
    assert!(!err.is_incomplete_rollback());
    assert!(block_on_ready(retire_store.is_pinned(&r_root)).unwrap());
    for cid in &all_cids {
        assert!(block_on_ready(retire_store.contains_object(cid)).unwrap());
    }
    assert_eq!(retire_store.usage_snapshot(), retire_baseline);

    // Incomplete rollback when a restore put_object also fails during rollback.
    *fail_put_count.lock().unwrap() = 1;
    let incomplete =
        block_on_ready(wrapped_host.retire_root(&r_root, &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert!(incomplete.is_incomplete_rollback());
    match incomplete {
        RetireError::IncompleteRollback { cleanup_errors, .. } => {
            assert_eq!(cleanup_errors.len(), 1);
            assert_eq!(
                cleanup_errors[0].operation,
                RetireRollbackOperation::RestoreObject
            );
        }
        other => panic!("expected IncompleteRollback, got {other:?}"),
    }
}

// Regression (PRRT_kwDOWeBLuM7IsTW1): Retire fails closed on incomplete
// retained reachability and does not classify uncertain objects as orphaned.
#[test]
fn retire_fails_closed_on_incomplete_retained_reachability_and_marks_unpin_uncertain() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("safe-retirer")),
        120,
        Arc::clone(&store),
    );

    // Construct shared leaf X, intermediate B -> X, R1 -> X, and R2 -> B.
    // Locally store R1, X, and R2 (pinning R1 and R2), leaving B absent.
    let (enc_x, ref_x) = host
        .encode_dag_node(
            &DagNode::leaf(b"shared-descendant-X"),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_b, ref_b) = host
        .encode_dag_node(
            &DagNode::branch([("b-child", ref_x.clone())]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_r1, ref_r1) = host
        .encode_dag_node(
            &DagNode::branch([("x", ref_x.clone())]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_r2, ref_r2) = host
        .encode_dag_node(
            &DagNode::branch([("b", ref_b.clone())]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let _ = enc_b; // Intentionally unretained locally!

    block_on_ready(host.publish_dag(
        [enc_x.clone(), enc_r1.clone()],
        ref_r1.clone(),
        &PublishOptions::new(),
    ))
    .unwrap();
    block_on_ready(host.publish_dag([enc_r2], ref_r2.clone(), &PublishOptions::new())).unwrap();
    let usage_before = store.usage_snapshot();

    // A. CollectUnreferenced MUST fail closed at missing retained intermediate B
    //    without unpinning R1 or deleting X.
    let gc_err =
        block_on_ready(host.retire_root(ref_r1.cid(), &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert_eq!(
        gc_err,
        RetireError::UnavailableRetainedObject {
            at: ref_b.cid().clone(),
        }
    );
    assert!(block_on_ready(store.is_pinned(ref_r1.cid())).unwrap());
    assert!(block_on_ready(store.contains_object(ref_r1.cid())).unwrap());
    assert!(block_on_ready(store.contains_object(ref_x.cid())).unwrap());
    assert_eq!(store.usage_snapshot(), usage_before);

    // B. UnpinOnly unpins R1 without deleting anything and reports [R1, X] as
    //    uncertain rather than definitively orphaned.
    let unpin = block_on_ready(host.unpin_root(ref_r1.cid())).unwrap();
    assert_eq!(unpin.unpinned_roots, vec![ref_r1.cid().clone()]);
    assert!(unpin.deleted_cids.is_empty());
    assert!(unpin.remaining_orphaned_cids.is_empty());
    assert_eq!(unpin.remaining_orphaned_bytes, 0);
    let mut expected_uncertain = vec![ref_r1.cid().clone(), ref_x.cid().clone()];
    expected_uncertain.sort();
    assert_eq!(unpin.uncertain_cids, expected_uncertain);
    assert_eq!(
        unpin.uncertain_bytes,
        (enc_r1.raw_bytes().len() + enc_x.raw_bytes().len()) as u64
    );
    assert!(block_on_ready(store.contains_object(ref_x.cid())).unwrap());

    // C. Unverifiable CID on a surviving pinned root also fails closed under
    //    CollectUnreferenced and reports uncertain under UnpinOnly.
    let unv_store = Arc::new(MemoryLocalStore::unlimited());
    let unv_host = net.host(
        HostConfig::new(PeerId::new("unverifiable-retirer")),
        121,
        Arc::clone(&unv_store),
    );
    block_on_ready(unv_host.publish_dag([enc_x, enc_r1], ref_r1.clone(), &PublishOptions::new()))
        .unwrap();
    let unverifiable_cid = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x7F),
        &[0xAA; 32],
    )
    .unwrap();
    block_on_ready(unv_store.pin_object(&unverifiable_cid)).unwrap();
    block_on_ready(unv_store.flush()).unwrap();

    let unv_err =
        block_on_ready(unv_host.retire_root(ref_r1.cid(), &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert!(matches!(
        unv_err,
        RetireError::UnverifiableRetainedCid {
            at,
            source: ObjectError::UnsupportedHashAlgorithm { .. }
        } if at == unverifiable_cid
    ));
    assert!(block_on_ready(unv_store.is_pinned(ref_r1.cid())).unwrap());
    assert!(block_on_ready(unv_store.contains_object(ref_x.cid())).unwrap());

    let unv_unpin = block_on_ready(unv_host.unpin_root(ref_r1.cid())).unwrap();
    assert!(unv_unpin.remaining_orphaned_cids.is_empty());
    assert_eq!(unv_unpin.remaining_orphaned_bytes, 0);
    assert_eq!(unv_unpin.uncertain_cids, expected_uncertain);
    let _ = ref_r2;
}
