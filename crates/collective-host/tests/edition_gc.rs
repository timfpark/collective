use std::collections::{BTreeSet, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::{
    CachePolicy, CommitOptions, CommitParentRef, DagNode, DagNodeEdit, DraftAccessGrantResolver,
    EditOptions, GcRetention, HISTORY_PINS_NAMESPACE, HistoryIndexOptions, HistoryWalkOptions,
    Host, HostCapabilities, HostConfig, ObjectEncryption, PublishAccessEnvelope, PublishOptions,
    RetireError, RetireOptions, RetireRollbackOperation, SweepScope,
};
use collective_object::{
    Cid, CollectionBounds, CollectionIdVersion, CompressionCodec, EnvelopeVersion, FormatPolicy,
    GenesisCidFormat, GovernancePublicKey, ManifestEntry, ObjectBounds, ObjectRef,
    PolicyFormatSpec, PolicyLinkage, PolicyRecord, PolicyRecordParams, PolicyVersion,
    PublisherPublicKey, ShardBounds, ShardFormat, build_shard, canonicalize_links,
    encode_genesis_policy_object, encode_successor_policy_object, verify_and_decode_envelope,
};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, Clock, ManualClock, RngSource, SpawnError, TaskAbortHandle,
    TaskGroup, TaskSpawner,
};
use collective_storage::{
    CompletenessStatus, FnEnvelopeLookup, LocalStore, LocalStoreError, MemoryLocalStore,
    MetadataNamespace, StorageUsage, evaluate_completeness, verify_shard_structural_in_store,
};
use collective_transport::{LoopbackPeerTransport, PeerId, PeerTransport};

struct NoopAbortHandle;

impl TaskAbortHandle for NoopAbortHandle {
    fn abort(&self) {}
}

struct TestSpawner;

impl TaskSpawner for TestSpawner {
    fn spawn_boxed(
        &self,
        _future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        Ok(Box::new(NoopAbortHandle))
    }
}

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("future unexpectedly returned Poll::Pending"),
    }
}

struct TestNet {
    clock: Arc<ManualClock>,
    spawner: Arc<TestSpawner>,
    transport: Arc<LoopbackPeerTransport>,
}

impl TestNet {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new());
        let transport = Arc::new(LoopbackPeerTransport::new(
            Arc::clone(&clock) as Arc<dyn Clock>
        ));
        Self {
            clock,
            spawner: Arc::new(TestSpawner),
            transport,
        }
    }

    fn host<S: LocalStore + ?Sized + 'static>(
        &self,
        config: HostConfig,
        seed: u64,
        store: Arc<S>,
    ) -> Host {
        let rng: Arc<dyn RngSource> = Arc::new(ChaCha20RngSource::for_host_bytes(
            seed,
            config.local_peer_id.as_bytes(),
        ));
        let tasks = TaskGroup::new(Arc::clone(&self.spawner) as Arc<dyn TaskSpawner>);
        Host::new(
            config,
            HostCapabilities::new(
                Arc::clone(&self.clock) as Arc<dyn Clock>,
                rng,
                tasks,
                Arc::clone(&self.transport) as Arc<dyn PeerTransport>,
                Arc::new(store),
            ),
        )
    }

    fn total_peer_calls(&self) -> usize {
        self.transport.recorded_calls().len()
    }
}

fn key_from_byte(b: u8) -> collective_object::ObjectKey {
    collective_object::ObjectKey::from_array([b; 32])
}

fn check_completeness(store: &MemoryLocalStore, root: &Cid) -> CompletenessStatus {
    let lookup = FnEnvelopeLookup(|cid: &Cid| match block_on_ready(store.get_object(cid)) {
        Ok(raw) => verify_and_decode_envelope(
            cid,
            &raw,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .map(Some),
        Err(LocalStoreError::UnavailableLocally) => Ok(None),
        Err(err) => panic!("unexpected local store error for {cid}: {err}"),
    });
    evaluate_completeness(root, None, &lookup).expect("completeness check should not hard-fail")
}

struct SampleTree {
    root_ref: ObjectRef,
    branch_a: ObjectRef,
    branch_b: ObjectRef,
    a_slot_0: ObjectRef,
    a_slot_1: ObjectRef,
    b_slot_0: ObjectRef,
}

fn publish_sample_tree(
    host: &Host,
    encryption: ObjectEncryption,
    options: &PublishOptions,
) -> SampleTree {
    let (enc_a0, a_slot_0) = host
        .encode_dag_node(&DagNode::leaf(b"1890"), CompressionCodec::NONE, encryption)
        .unwrap();
    let (enc_a1, a_slot_1) = host
        .encode_dag_node(&DagNode::leaf(b"1894"), CompressionCodec::NONE, encryption)
        .unwrap();
    let (enc_b0, b_slot_0) = host
        .encode_dag_node(
            &DagNode::leaf(b"watershed"),
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();
    let (enc_ba, branch_a) = host
        .encode_dag_node(
            &DagNode::branch([("slot-0", a_slot_0.clone()), ("slot-1", a_slot_1.clone())]),
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();
    let (enc_bb, branch_b) = host
        .encode_dag_node(
            &DagNode::branch([("slot-0", b_slot_0.clone())]),
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();
    let (enc_root, root_ref) = host
        .encode_dag_node(
            &DagNode::branch([
                ("branch-a", branch_a.clone()),
                ("branch-b", branch_b.clone()),
            ]),
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();
    block_on_ready(host.publish_dag(
        [enc_a0, enc_a1, enc_b0, enc_ba, enc_bb, enc_root],
        root_ref.clone(),
        options,
    ))
    .unwrap();
    SampleTree {
        root_ref,
        branch_a,
        branch_b,
        a_slot_0,
        a_slot_1,
        b_slot_0,
    }
}

#[derive(Default)]
struct GcFaultHooks {
    list_object_cids_errors: VecDeque<LocalStoreError>,
    delete_errors: VecDeque<LocalStoreError>,
    flush_errors: VecDeque<LocalStoreError>,
    put_errors: VecDeque<LocalStoreError>,
    pin_errors: VecDeque<LocalStoreError>,
}

struct GcFaultStore {
    inner: Arc<MemoryLocalStore>,
    hooks: Mutex<GcFaultHooks>,
}

impl GcFaultStore {
    fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            hooks: Mutex::new(GcFaultHooks::default()),
        }
    }

    fn fail_next_list_object_cids(&self, err: LocalStoreError) {
        self.hooks
            .lock()
            .unwrap()
            .list_object_cids_errors
            .push_back(err);
    }

    fn fail_next_delete(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().delete_errors.push_back(err);
    }

    fn fail_next_flush(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().flush_errors.push_back(err);
    }

    fn fail_next_put(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().put_errors.push_back(err);
    }

    fn fail_next_pin(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().pin_errors.push_back(err);
    }
}

impl LocalStore for GcFaultStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        self.inner.get_object(cid)
    }
    fn contains_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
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
        if let Some(err) = self.hooks.lock().unwrap().put_errors.pop_front() {
            return Box::pin(async move { Err(err) });
        }
        self.inner.put_object(cid, bytes)
    }
    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        if let Some(err) = self.hooks.lock().unwrap().delete_errors.pop_front() {
            return Box::pin(async move { Err(err) });
        }
        self.inner.delete_object(cid)
    }
    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
        self.inner.object_size(cid)
    }
    fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
        if let Some(err) = self
            .hooks
            .lock()
            .unwrap()
            .list_object_cids_errors
            .pop_front()
        {
            return Box::pin(async move { Err(err) });
        }
        self.inner.list_object_cids()
    }
    fn get_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
        self.inner.get_metadata(namespace, key)
    }
    fn put_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
        value: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        self.inner.put_metadata(namespace, key, value)
    }
    fn delete_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        self.inner.delete_metadata(namespace, key)
    }
    fn list_metadata_keys<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
    ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
        self.inner.list_metadata_keys(namespace)
    }
    fn pin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        if let Some(err) = self.hooks.lock().unwrap().pin_errors.pop_front() {
            return Box::pin(async move { Err(err) });
        }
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
    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
        self.inner.storage_usage()
    }
    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        if let Some(err) = self.hooks.lock().unwrap().flush_errors.pop_front() {
            return Box::pin(async move { Err(err) });
        }
        self.inner.flush()
    }
}

#[test]
fn full_sweep_finds_stray_orphans_and_preserves_pins_tips_policy_chains_subtrees_and_reservations()
{
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("full-sweeper")),
        8501,
        Arc::clone(&store),
    );

    // 1. Publish edition R1 and edit to R2 (both pinned).
    let tree = publish_sample_tree(&host, ObjectEncryption::Public, &PublishOptions::new());
    let edit = block_on_ready(host.edit_dag_node(
        &tree.root_ref,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
        &EditOptions::new(),
    ))
    .unwrap();

    // 2. Write stray unreferenced objects completely outside R1's and R2's graphs.
    let (stray_leaf, stray_leaf_ref) = host
        .encode_object(
            &[],
            b"stray-orphan-leaf",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (stray_parent, stray_parent_ref) = host
        .encode_object(
            std::slice::from_ref(stray_leaf_ref.cid()),
            b"stray-orphan-parent",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (solo_stray, solo_stray_ref) = host
        .encode_object(
            &[],
            b"solo-forgotten-orphan",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects([stray_leaf, stray_parent, solo_stray], &[])).unwrap();

    // 3. Record an UNPINNED pending local commit tip (`collection.local_commits`).
    let (pending_leaf, pending_leaf_ref) = host
        .encode_object(
            &[],
            b"pending-offline-commit-data",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects([pending_leaf], &[])).unwrap();
    let pending_commit = block_on_ready(
        host.commit_edition(
            Vec::new(),
            pending_leaf_ref.clone(),
            "offline pending tip",
            &CommitOptions::new()
                .with_pin_roots(false)
                .with_record_local_tip(true)
                .with_local_tip_key(b"pending-col"),
        ),
    )
    .unwrap();
    assert!(!block_on_ready(store.is_pinned(pending_commit.commit_ref.cid())).unwrap());

    // 4. Write an ADR 0013 governance PolicyRecord chain (P0 <- P1 <- P2); retain ONLY P2!
    let gov_key =
        GovernancePublicKey::from_slice(&[0x11; 32], &CollectionBounds::DRAFT_DEFAULT).unwrap();
    let pub_key =
        PublisherPublicKey::from_slice(&[0x22; 32], &CollectionBounds::DRAFT_DEFAULT).unwrap();
    let p0 = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 0,
            linkage: PolicyLinkage::Genesis {
                genesis_salt: [0xAA; 32],
                genesis_cid_format: GenesisCidFormat::DRAFT_V1_SHA256,
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
            governance_threshold: 1,
            governance_keys: vec![gov_key.clone()],
            publisher_threshold: 1,
            publisher_keys: vec![pub_key.clone()],
            min_head_seq: 1,
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let p0_enc = encode_genesis_policy_object(
        &p0,
        CollectionIdVersion::DRAFT_V1,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let p1 = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 1,
            linkage: PolicyLinkage::Successor {
                collection_id: p0_enc.collection_id.clone(),
                prev_policy_cid: p0_enc.policy_cid.clone(),
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
            governance_threshold: 1,
            governance_keys: vec![gov_key.clone()],
            publisher_threshold: 1,
            publisher_keys: vec![pub_key.clone()],
            min_head_seq: 1,
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let p1_enc = encode_successor_policy_object(
        &p1,
        PolicyFormatSpec::DRAFT_V1_SHA256,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let p2 = PolicyRecord::new(
        PolicyRecordParams {
            policy_version: PolicyVersion::DRAFT_V1,
            policy_seq: 2,
            linkage: PolicyLinkage::Successor {
                collection_id: p0_enc.collection_id.clone(),
                prev_policy_cid: p1_enc.policy_cid.clone(),
            },
            next_policy_format: PolicyFormatSpec::DRAFT_V1_SHA256,
            governance_threshold: 1,
            governance_keys: vec![gov_key],
            publisher_threshold: 1,
            publisher_keys: vec![pub_key],
            min_head_seq: 1,
        },
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let p2_enc = encode_successor_policy_object(
        &p2,
        PolicyFormatSpec::DRAFT_V1_SHA256,
        &ObjectBounds::DRAFT_DEFAULT,
        &CollectionBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    for (cid, bytes) in [
        (&p0_enc.policy_cid, &p0_enc.raw_bytes),
        (&p1_enc.policy_cid, &p1_enc.raw_bytes),
        (&p2_enc.policy_cid, &p2_enc.raw_bytes),
    ] {
        block_on_ready(store.put_object(cid, Arc::from(bytes.as_slice()))).unwrap();
    }
    block_on_ready(store.flush()).unwrap();

    // 5. Write an unpinned retained subtree (sub_root -> sub_leaf).
    let (sub_leaf, sub_leaf_ref) = host
        .encode_object(
            &[],
            b"retained-subtree-leaf",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (sub_root, sub_root_ref) = host
        .encode_object(
            std::slice::from_ref(sub_leaf_ref.cid()),
            b"retained-subtree-root",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects([sub_leaf, sub_root], &[])).unwrap();

    // 6. Write an unpinned cached branch referencing an ABSENT child, protected by CacheReservation.
    let absent_uncached_child = Cid::from_draft_sha256(b"never-cached-child");
    let (reserved_branch, reserved_branch_ref) = host
        .encode_object(
            std::slice::from_ref(&absent_uncached_child),
            b"active-read-cache-branch",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects([reserved_branch], &[])).unwrap();
    let cache_guard = host.reserve_cache_cids([reserved_branch_ref.cid().clone()]);
    assert!(
        host.reserved_cache_cids()
            .contains(reserved_branch_ref.cid())
    );

    // 7. Dry-run full-store inspection via collect_garbage(UnpinOnly) finds all 3 stray orphans
    //    without deleting a single byte!
    let dry_run = block_on_ready(
        host.collect_garbage(
            &RetireOptions::unpin_only()
                .with_sweep_scope(SweepScope::FullStore)
                .with_retained_roots([p2_enc.policy_cid.clone(), sub_root_ref.cid().clone()]),
        ),
    )
    .unwrap();
    assert!(dry_run.deleted_cids.is_empty());
    let mut expected_strays = vec![
        stray_leaf_ref.cid().clone(),
        stray_parent_ref.cid().clone(),
        solo_stray_ref.cid().clone(),
    ];
    expected_strays.sort();
    assert_eq!(dry_run.remaining_orphaned_cids, expected_strays);
    assert!(dry_run.remaining_orphaned_bytes > 0);

    // 8. Retire R1 with default CollectUnreferenced (full-store sweep):
    //    reclaims BOTH R1's unshared objects AND all 3 unrelated stray orphans!
    let retired = block_on_ready(
        host.retire_root(
            tree.root_ref.cid(),
            &RetireOptions::collect_unreferenced()
                .with_retained_roots([p2_enc.policy_cid.clone(), sub_root_ref.cid().clone()]),
        ),
    )
    .unwrap();

    let mut expected_deleted = vec![
        tree.root_ref.cid().clone(),
        tree.branch_a.cid().clone(),
        tree.a_slot_0.cid().clone(),
        stray_leaf_ref.cid().clone(),
        stray_parent_ref.cid().clone(),
        solo_stray_ref.cid().clone(),
    ];
    expected_deleted.sort();
    assert_eq!(retired.deleted_cids, expected_deleted);
    for cid in &expected_deleted {
        assert!(!block_on_ready(store.contains_object(cid)).unwrap());
    }

    // Surviving pinned R2, shared descendants, pending local tip, ENTIRE policy chain (P0..=P2),
    // retained subtree, and active cache reservation MUST all survive untouched!
    assert_eq!(
        check_completeness(&store, edit.root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&store, pending_commit.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&store, &p2_enc.policy_cid),
        CompletenessStatus::CompleteCopy
    );
    assert!(block_on_ready(store.contains_object(&p0_enc.policy_cid)).unwrap());
    assert!(block_on_ready(store.contains_object(&p1_enc.policy_cid)).unwrap());
    assert_eq!(
        check_completeness(&store, sub_root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
    assert!(block_on_ready(store.contains_object(reserved_branch_ref.cid())).unwrap());

    // 9. Drop active CacheReservation and clear pending local tip -> full-store collect_garbage
    //    now cleanly reclaims reserved_branch, pending_commit, and pending_leaf!
    drop(cache_guard);
    assert!(host.reserved_cache_cids().is_empty());
    assert!(block_on_ready(host.clear_pending_local_commit(b"pending-col")).unwrap());

    let sweep2 = block_on_ready(
        host.collect_garbage(
            &RetireOptions::collect_unreferenced()
                .with_retained_roots([p2_enc.policy_cid.clone(), sub_root_ref.cid().clone()]),
        ),
    )
    .unwrap();
    let mut expected_sweep2 = vec![
        reserved_branch_ref.cid().clone(),
        pending_commit.commit_ref.cid().clone(),
        pending_leaf_ref.cid().clone(),
    ];
    expected_sweep2.sort();
    assert_eq!(sweep2.deleted_cids, expected_sweep2);
    assert!(sweep2.reclaimed_bytes > 0);
    assert_eq!(net.total_peer_calls(), 0);
}

#[test]
fn retire_public_commit_and_wrapped_private_edition_with_opt_in_history_pins_and_last_release() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("history-retirer")),
        8502,
        Arc::clone(&store),
    );

    // --- Part A: Public commit chain C1 -> C2 with opt-in history pin in collection.history_pins ---
    let pub_tree1 = publish_sample_tree(&host, ObjectEncryption::Public, &PublishOptions::new());
    let pub_c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        pub_tree1.root_ref.clone(),
        "public v1",
        &CommitOptions::new(),
    ))
    .unwrap();
    let pub_edit = block_on_ready(host.edit_dag_node(
        &pub_tree1.root_ref,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-pub"),
        &EditOptions::new(),
    ))
    .unwrap();
    let pub_c2 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::bare(pub_c1.commit_ref.cid().clone())],
        pub_edit.root_ref.clone(),
        "public v2",
        &CommitOptions::new(),
    ))
    .unwrap();

    // Opt-in history pin protects C1 even after C1 and R1 are retired!
    assert_eq!(HISTORY_PINS_NAMESPACE.as_str(), "collection.history_pins");
    block_on_ready(host.pin_history_root(b"pub-archive-v1", pub_c1.commit_ref.cid())).unwrap();
    assert_eq!(
        block_on_ready(host.history_pin(b"pub-archive-v1")).unwrap(),
        Some(pub_c1.commit_ref.cid().clone())
    );
    assert_eq!(
        block_on_ready(host.history_pins()).unwrap(),
        vec![(b"pub-archive-v1".to_vec(), pub_c1.commit_ref.cid().clone())]
    );

    let ret_pub_held = block_on_ready(host.retire_roots(
        &[
            pub_c1.commit_ref.cid().clone(),
            pub_tree1.root_ref.cid().clone(),
        ],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert!(ret_pub_held.deleted_cids.is_empty());
    assert_eq!(ret_pub_held.reclaimed_bytes, 0);
    assert_eq!(
        check_completeness(&store, pub_c1.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );

    // Release the last opt-in history pin -> full sweep reclaims C1, R1, and unshared R1 nodes!
    assert!(block_on_ready(host.unpin_history_root(b"pub-archive-v1")).unwrap());
    assert!(!block_on_ready(host.unpin_history_root(b"pub-archive-v1")).unwrap());
    let pub_gc =
        block_on_ready(host.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap();
    let mut expected_pub_deleted = vec![
        pub_c1.commit_ref.cid().clone(),
        pub_tree1.root_ref.cid().clone(),
        pub_tree1.branch_a.cid().clone(),
        pub_tree1.a_slot_0.cid().clone(),
    ];
    expected_pub_deleted.sort();
    assert_eq!(pub_gc.deleted_cids, expected_pub_deleted);
    assert_eq!(
        check_completeness(&store, pub_c2.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
    for shared in [
        pub_tree1.branch_b.cid(),
        pub_tree1.a_slot_1.cid(),
        pub_tree1.b_slot_0.cid(),
    ] {
        assert!(block_on_ready(store.contains_object(shared)).unwrap());
    }
    let pub_walk =
        block_on_ready(host.walk_commit_history(&pub_c2.commit_ref, &HistoryWalkOptions::new()))
            .unwrap();
    assert_eq!(
        pub_walk.unavailable_parents(),
        vec![pub_c1.commit_ref.cid()]
    );

    // --- Part B: Wrapped private edition E1 -> C1 -> R1 -> E2 -> C2 -> R2 with keyed parent
    //             and pinned opt-in archival HistoryIndex H2 ---
    let alice_key = key_from_byte(0xA1);
    let bob_key = key_from_byte(0xB2);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());

    let priv_tree1 = publish_sample_tree(&host, ObjectEncryption::Keyed, &PublishOptions::new());
    let priv_c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        priv_tree1.root_ref.clone(),
        "private v1",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
            bob_key,
        ])),
    ))
    .unwrap();
    let priv_e1 = priv_c1.access_envelope.as_ref().unwrap().cid.clone();

    let priv_edit = block_on_ready(host.edit_dag_node(
        &priv_tree1.root_ref,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-priv"),
        &EditOptions::new(),
    ))
    .unwrap();
    // Payload carries CommitParentRef::Keyed(C1, K_C1) — blind GC must STILL never follow it!
    let priv_c2 = block_on_ready(
        host.commit_edition(
            vec![CommitParentRef::keyed(
                priv_c1.commit_ref.cid().clone(),
                priv_c1.commit_ref.key().unwrap().clone(),
            )],
            priv_edit.root_ref.clone(),
            "private v2 (keyed payload parent)",
            &CommitOptions::new()
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    let priv_e2 = priv_c2.access_envelope.as_ref().unwrap().cid.clone();

    // Opt-in HistoryIndex pin covering [E1, E2] prevents reclaiming E1 -> C1 -> R1.
    let h2 = block_on_ready(host.write_rolling_history_index(
        vec![priv_e1.clone(), priv_e2.clone()],
        2,
        &HistoryIndexOptions::new().with_pin_root(true),
    ))
    .unwrap();

    let ret_priv_held = block_on_ready(host.retire_roots(
        &[
            priv_e1.clone(),
            priv_c1.commit_ref.cid().clone(),
            priv_tree1.root_ref.cid().clone(),
        ],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert!(ret_priv_held.deleted_cids.is_empty());
    assert_eq!(
        check_completeness(&store, &priv_e1),
        CompletenessStatus::CompleteCopy
    );

    // Releasing the last archival pin (H2) reclaims H2, E1, C1, R1, and R1's unshared nodes!
    let ret_h2 =
        block_on_ready(host.retire_root(&h2.cid, &RetireOptions::collect_unreferenced())).unwrap();
    let mut expected_priv_deleted = vec![
        h2.cid.clone(),
        priv_e1.clone(),
        priv_c1.commit_ref.cid().clone(),
        priv_tree1.root_ref.cid().clone(),
        priv_tree1.branch_a.cid().clone(),
        priv_tree1.a_slot_0.cid().clone(),
    ];
    expected_priv_deleted.sort();
    assert_eq!(ret_h2.deleted_cids, expected_priv_deleted);

    // Crash recovery confirms durable reclamation and intact E2 -> C2 -> R2 + shared descendants!
    store.simulate_crash();
    for cid in &expected_priv_deleted {
        assert!(!block_on_ready(store.contains_object(cid)).unwrap());
    }
    assert_eq!(
        check_completeness(&store, &priv_e2),
        CompletenessStatus::CompleteCopy
    );
    let read_c2 = block_on_ready(host.read_commit_via_envelope(&priv_e2, &alice_resolver)).unwrap();
    assert_eq!(read_c2.commit.data_root(), &priv_edit.root_ref);
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path(&priv_edit.root_ref, &["branch-b", "slot-0"]))
            .unwrap()
            .value,
        DagNode::leaf(b"watershed")
    );
    assert_eq!(net.total_peer_calls(), 0);
}

#[test]
fn overlapping_partial_replicas_absent_stop_missing_child_and_unknown_envelope() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("shard-gc-host")).with_pin_published_roots(false),
        8503,
        Arc::clone(&store),
    );

    // Build ADR 0014 7-object diamond DAG:
    //   R1 -> {N1, N2}, N1 -> {L1, L2, D}, N2 -> {D, L3}
    let (l1_enc, l1_ref) = host
        .encode_object(&[], b"L1", CompressionCodec::NONE, ObjectEncryption::Public)
        .unwrap();
    let (l2_enc, l2_ref) = host
        .encode_object(&[], b"L2", CompressionCodec::NONE, ObjectEncryption::Public)
        .unwrap();
    let (d_enc, d_ref) = host
        .encode_object(&[], b"D", CompressionCodec::NONE, ObjectEncryption::Public)
        .unwrap();
    let (l3_enc, l3_ref) = host
        .encode_object(&[], b"L3", CompressionCodec::NONE, ObjectEncryption::Public)
        .unwrap();
    let (n1_enc, n1_ref) = host
        .encode_object(
            &canonicalize_links([
                l1_ref.cid().clone(),
                l2_ref.cid().clone(),
                d_ref.cid().clone(),
            ]),
            b"N1",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (n2_enc, n2_ref) = host
        .encode_object(
            &canonicalize_links([d_ref.cid().clone(), l3_ref.cid().clone()]),
            b"N2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (r1_enc, r1_ref) = host
        .encode_object(
            &canonicalize_links([n1_ref.cid().clone(), n2_ref.cid().clone()]),
            b"R1",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (orphan_enc, orphan_ref) = host
        .encode_object(
            &[],
            b"shard-stray-orphan",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    // Case A: Partial replica holds only S1 = {R1, N1, L1, L2, D} + orphan (N2 & L3 ABSENT!).
    block_on_ready(host.write_objects(
        [
            l1_enc.clone(),
            l2_enc.clone(),
            d_enc.clone(),
            n1_enc.clone(),
            r1_enc.clone(),
            orphan_enc.clone(),
        ],
        &[],
    ))
    .unwrap();

    let s1_built = build_shard(
        ShardFormat::DRAFT_V1,
        [&l1_enc, &l2_enc, &d_enc, &n1_enc, &r1_enc]
            .into_iter()
            .map(|e| ManifestEntry::new(e.cid().clone(), e.raw_bytes().len() as u64).unwrap()),
        vec![r1_ref.cid().clone()],
        vec![n2_ref.cid().clone()],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let s1_structural = block_on_ready(verify_shard_structural_in_store(
        s1_built.descriptor(),
        s1_built.manifest().pages(),
        store.as_ref(),
    ))
    .unwrap();
    assert!(s1_structural.is_structurally_complete());

    // Allowed absent stop N2 succeeds with zero peer I/O and reclaims orphan!
    let sweep_a = block_on_ready(
        host.collect_garbage(
            &RetireOptions::collect_unreferenced()
                .with_retained_shard_descriptor(s1_built.descriptor()),
        ),
    )
    .unwrap();
    assert_eq!(sweep_a.deleted_cids, vec![orphan_ref.cid().clone()]);
    assert!(block_on_ready(store.contains_object(r1_ref.cid())).unwrap());
    assert!(block_on_ready(store.contains_object(d_ref.cid())).unwrap());

    // Verified exact ShardStructuralReport retention also works cleanly with absent N2!
    block_on_ready(host.write_objects([orphan_enc.clone()], &[])).unwrap();
    let sweep_struct = block_on_ready(host.collect_garbage(
        &RetireOptions::collect_unreferenced().with_retained_shard_structural(&s1_structural),
    ))
    .unwrap();
    assert_eq!(sweep_struct.deleted_cids, vec![orphan_ref.cid().clone()]);

    // Case B: Overlapping retentions — S1 stops at N2, S2 retains N2 -> {D, L3}, plus shared
    //         interior N1 where a third retention stops at L2 while S1 does NOT stop at L2!
    block_on_ready(host.write_objects([l3_enc, n2_enc, orphan_enc.clone()], &[])).unwrap();
    let (r_alt_enc, r_alt_ref) = host
        .encode_object(
            std::slice::from_ref(n1_ref.cid()),
            b"R-alt-stops-at-L2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects([r_alt_enc], &[])).unwrap();

    let sweep_overlap = block_on_ready(host.collect_garbage(
        &RetireOptions::collect_unreferenced().with_retentions([
            GcRetention::bounded_root(r_alt_ref.cid().clone(), [l2_ref.cid().clone()]),
            GcRetention::bounded_root(r1_ref.cid().clone(), [n2_ref.cid().clone()]),
            GcRetention::root(n2_ref.cid().clone()),
        ]),
    ))
    .unwrap();
    assert_eq!(sweep_overlap.deleted_cids, vec![orphan_ref.cid().clone()]);
    for survived in [
        r1_ref.cid(),
        r_alt_ref.cid(),
        n1_ref.cid(),
        n2_ref.cid(),
        l1_ref.cid(),
        l2_ref.cid(),
        d_ref.cid(),
        l3_ref.cid(),
    ] {
        assert!(block_on_ready(store.contains_object(survived)).unwrap());
    }

    // Case C: Missing non-stopped required child (delete L1, keep S1 stopping only at N2) -> fail closed!
    block_on_ready(host.write_objects([orphan_enc.clone()], &[])).unwrap();
    block_on_ready(store.delete_object(l1_ref.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();
    let missing_err = block_on_ready(
        host.collect_garbage(
            &RetireOptions::collect_unreferenced()
                .with_bounded_retained_root(r1_ref.cid().clone(), [n2_ref.cid().clone()]),
        ),
    )
    .unwrap_err();
    assert_eq!(
        missing_err,
        RetireError::UnavailableRetainedObject {
            at: l1_ref.cid().clone(),
        }
    );
    assert!(block_on_ready(store.contains_object(orphan_ref.cid())).unwrap());

    // Restore L1, then Case D: UnknownEnvelopeVersion on retained descendant fails closed!
    block_on_ready(host.write_objects([l1_enc], &[])).unwrap();
    let mut future_raw = vec![0x82, 0x00];
    future_raw.extend_from_slice(b"future-retained-child");
    let future_cid = Cid::from_draft_sha256(&future_raw);
    block_on_ready(store.put_object(&future_cid, Arc::from(future_raw))).unwrap();
    let (parent_unk_enc, parent_unk_ref) = host
        .encode_object(
            std::slice::from_ref(&future_cid),
            b"parent-of-unknown",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects([parent_unk_enc], &[])).unwrap();

    let unk_err = block_on_ready(
        host.collect_garbage(
            &RetireOptions::collect_unreferenced()
                .with_bounded_retained_root(r1_ref.cid().clone(), [n2_ref.cid().clone()])
                .with_retained_roots([parent_unk_ref.cid().clone()]),
        ),
    )
    .unwrap_err();
    assert_eq!(
        unk_err,
        RetireError::UnknownRetainedChildren {
            at: future_cid,
            version: EnvelopeVersion::from_u8(0x82),
        }
    );
    assert!(block_on_ready(store.contains_object(orphan_ref.cid())).unwrap());

    // UnpinOnly dry-run with UnknownChildren classifies orphan as uncertain (never deleted).
    let dry_unk = block_on_ready(
        host.collect_garbage(
            &RetireOptions::unpin_only()
                .with_bounded_retained_root(r1_ref.cid().clone(), [n2_ref.cid().clone()])
                .with_retained_roots([parent_unk_ref.cid().clone()]),
        ),
    )
    .unwrap();
    assert!(dry_unk.deleted_cids.is_empty());
    assert!(dry_unk.remaining_orphaned_cids.is_empty());
    assert!(dry_unk.uncertain_cids.contains(orphan_ref.cid()));
    assert_eq!(net.total_peer_calls(), 0);
}

#[test]
fn budget_reclamation_injected_faults_rollback_corrupt_orphan_and_crash_durability() {
    let net = TestNet::new();
    let mem = Arc::new(MemoryLocalStore::unlimited());
    let fault_store = Arc::new(GcFaultStore::new(Arc::clone(&mem)));
    let host = net.host(
        HostConfig::new(PeerId::new("fault-gc-host")).with_cache_policy(CachePolicy::Opportunistic),
        8504,
        Arc::clone(&fault_store),
    );

    let tree = publish_sample_tree(&host, ObjectEncryption::Public, &PublishOptions::new());
    let edit = block_on_ready(host.edit_dag_node(
        &tree.root_ref,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-tight"),
        &EditOptions::new(),
    ))
    .unwrap();
    let (stray_enc, stray_ref) = host
        .encode_object(
            &[],
            b"stray-for-tight-budget-and-corruption",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects([stray_enc], &[])).unwrap();

    // Lock capacity budget to EXACT current durable bytes (100% full, 0 headroom!).
    let pre_budget_durable = mem.usage_snapshot().durable_bytes();
    mem.set_budget(pre_budget_durable).unwrap();
    let baseline = mem.usage_snapshot();
    assert_eq!(baseline.available_bytes(), 0);

    // Writing a new object hits CapacityExceeded before GC!
    let (new_obj, new_obj_ref) = host
        .encode_object(
            &[],
            b"needs-reclaimed-space",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    assert!(matches!(
        block_on_ready(host.write_objects([new_obj.clone()], &[])),
        Err(collective_host::PublishError::LocalStore(
            LocalStoreError::CapacityExceeded { .. }
        ))
    ));

    // 1. Injected list_object_cids failure leaves pins, storage, and usage 100% untouched.
    fault_store.fail_next_list_object_cids(LocalStoreError::Io("enum fault".into()));
    let list_err = block_on_ready(
        host.retire_root(tree.root_ref.cid(), &RetireOptions::collect_unreferenced()),
    )
    .unwrap_err();
    assert_eq!(
        list_err,
        RetireError::LocalStore(LocalStoreError::Io("enum fault".into()))
    );
    assert!(block_on_ready(mem.is_pinned(tree.root_ref.cid())).unwrap());
    assert_eq!(mem.usage_snapshot(), baseline);

    // 2. Injected delete_object failure rolls back cleanly even at 100% tight capacity budget!
    fault_store.fail_next_delete(LocalStoreError::Io("delete fault".into()));
    let del_err = block_on_ready(
        host.retire_root(tree.root_ref.cid(), &RetireOptions::collect_unreferenced()),
    )
    .unwrap_err();
    assert_eq!(
        del_err,
        RetireError::LocalStore(LocalStoreError::Io("delete fault".into()))
    );
    assert!(block_on_ready(mem.is_pinned(tree.root_ref.cid())).unwrap());
    assert_eq!(mem.usage_snapshot(), baseline);

    // 3. Injected flush failure rolls back all deleted objects + unpin cleanly at 100% budget!
    fault_store.fail_next_flush(LocalStoreError::Io("flush fault".into()));
    let flush_err = block_on_ready(
        host.retire_root(tree.root_ref.cid(), &RetireOptions::collect_unreferenced()),
    )
    .unwrap_err();
    assert_eq!(
        flush_err,
        RetireError::LocalStore(LocalStoreError::Io("flush fault".into()))
    );
    assert!(block_on_ready(mem.is_pinned(tree.root_ref.cid())).unwrap());
    assert_eq!(mem.usage_snapshot(), baseline);

    // 4. Injected flush + rollback put/pin failure reports IncompleteRollback, and crash recovery
    //    restores exact pre-retirement durable state with zero pinned evictions!
    fault_store.fail_next_flush(LocalStoreError::Io("flush fault 2".into()));
    fault_store.fail_next_put(LocalStoreError::Io("rollback put fault".into()));
    fault_store.fail_next_pin(LocalStoreError::Io("rollback pin fault".into()));
    let inc_err = block_on_ready(
        host.retire_root(tree.root_ref.cid(), &RetireOptions::collect_unreferenced()),
    )
    .unwrap_err();
    assert!(inc_err.is_incomplete_rollback());
    match inc_err {
        RetireError::IncompleteRollback { cleanup_errors, .. } => {
            assert_eq!(cleanup_errors.len(), 2);
            assert!(
                cleanup_errors
                    .iter()
                    .any(|e| e.operation == RetireRollbackOperation::RestoreObject)
            );
            assert!(
                cleanup_errors
                    .iter()
                    .any(|e| e.operation == RetireRollbackOperation::Pin)
            );
        }
        other => panic!("expected IncompleteRollback, got {other:?}"),
    }
    mem.simulate_crash();
    assert_eq!(mem.usage_snapshot(), baseline);
    assert!(block_on_ready(mem.is_pinned(tree.root_ref.cid())).unwrap());
    assert!(block_on_ready(mem.is_pinned(edit.root_ref.cid())).unwrap());

    // 5. Corrupt the unreferenced stray orphan (simulating local bit-rot): full-store GC
    //    reclaims it cleanly alongside R1's unshared objects and frees budget headroom!
    assert!(mem.corrupt_stored_object(stray_ref.cid()));
    let retired = block_on_ready(
        host.retire_root(tree.root_ref.cid(), &RetireOptions::collect_unreferenced()),
    )
    .unwrap();
    assert!(retired.deleted_cids.contains(stray_ref.cid()));
    assert!(retired.deleted_cids.contains(tree.root_ref.cid()));
    assert!(retired.reclaimed_bytes > 0);

    let after_gc = mem.usage_snapshot();
    assert!(after_gc.is_within_budget());
    assert!(after_gc.available_bytes() >= retired.reclaimed_bytes);
    assert_eq!(after_gc.volatile_bytes(), 0);

    // Crash recovery confirms durable reclamation and intact pinned R2!
    mem.simulate_crash();
    assert!(!block_on_ready(mem.contains_object(stray_ref.cid())).unwrap());
    assert!(!block_on_ready(mem.contains_object(tree.root_ref.cid())).unwrap());
    assert!(block_on_ready(mem.is_pinned(edit.root_ref.cid())).unwrap());
    assert_eq!(
        check_completeness(&mem, edit.root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );

    // Previously CapacityExceeded write now fits comfortably within the reclaimed budget!
    block_on_ready(host.write_objects([new_obj], &[])).unwrap();
    assert!(block_on_ready(mem.contains_object(new_obj_ref.cid())).unwrap());

    // 6. Local bit-rot on a RETAINED object fails closed with CorruptLocalData without deleting
    //    anything!
    assert!(mem.corrupt_stored_object(tree.branch_b.cid()));
    let corrupt_ret_err =
        block_on_ready(host.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap_err();
    assert!(matches!(
        corrupt_ret_err,
        RetireError::LocalStore(LocalStoreError::CorruptLocalData(_))
    ));
    assert!(block_on_ready(mem.contains_object(new_obj_ref.cid())).unwrap());
    assert_eq!(net.total_peer_calls(), 0);
}

#[test]
fn in_flight_read_cache_reservation_protects_cached_hops_from_concurrent_gc() {
    use collective_transport::{
        BoxChunkStream, Bytes, CallOptions, OperationId, StreamOptions, TransportError,
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct GateSecondRequestTransport {
        inner: Arc<LoopbackPeerTransport>,
        calls: AtomicUsize,
        gate_open: Arc<AtomicBool>,
    }

    impl PeerTransport for GateSecondRequestTransport {
        fn request<'a>(
            &'a self,
            peer: &'a PeerId,
            op: OperationId,
            payload: Bytes,
            options: CallOptions,
        ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
            let call_num = self.calls.fetch_add(1, Ordering::SeqCst);
            let inner = Arc::clone(&self.inner);
            let gate_open = Arc::clone(&self.gate_open);
            let peer = peer.clone();
            Box::pin(async move {
                if call_num == 1 {
                    struct WaitFlag(Arc<AtomicBool>);
                    impl Future for WaitFlag {
                        type Output = ();
                        fn poll(self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
                            if self.0.load(Ordering::SeqCst) {
                                Poll::Ready(())
                            } else {
                                Poll::Pending
                            }
                        }
                    }
                    WaitFlag(gate_open).await;
                }
                inner.request(&peer, op, payload, options).await
            })
        }

        fn open_stream<'a>(
            &'a self,
            peer: &'a PeerId,
            op: OperationId,
            header: Bytes,
            options: StreamOptions,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            self.inner.open_stream(peer, op, header, options)
        }
    }

    let net = TestNet::new();
    let origin_id = PeerId::new("cache-origin");
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let origin = net.host(
        HostConfig::new(origin_id.clone()),
        8505,
        Arc::clone(&origin_store),
    );
    net.transport
        .register_peer(origin_id.clone(), origin.peer_handler());

    let tree = publish_sample_tree(&origin, ObjectEncryption::Public, &PublishOptions::new());

    let gate_open = Arc::new(AtomicBool::new(false));
    let gated_transport: Arc<dyn PeerTransport> = Arc::new(GateSecondRequestTransport {
        inner: Arc::clone(&net.transport),
        calls: AtomicUsize::new(0),
        gate_open: Arc::clone(&gate_open),
    });

    let reader_store = Arc::new(MemoryLocalStore::unlimited());
    let reader_id = PeerId::new("cache-reader");
    let reader_rng: Arc<dyn RngSource> = Arc::new(ChaCha20RngSource::for_host_bytes(
        8506,
        reader_id.as_bytes(),
    ));
    let reader = Host::new(
        HostConfig::new(reader_id)
            .with_known_peers([origin_id])
            .with_cache_policy(CachePolicy::Opportunistic),
        HostCapabilities::new(
            Arc::clone(&net.clock) as Arc<dyn Clock>,
            reader_rng,
            TaskGroup::new(Arc::clone(&net.spawner) as Arc<dyn TaskSpawner>),
            gated_transport,
            Arc::clone(&reader_store) as Arc<dyn LocalStore>,
        ),
    );

    // Plant an unrelated stray orphan in reader_store so GC has something to sweep!
    let (stray, stray_ref) = reader
        .encode_object(
            &[],
            b"reader-stray-orphan",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(reader.write_objects([stray], &[])).unwrap();

    // Start a 3-hop path read; hop 0 (root) fetches & caches, then hop 1 suspends on gate!
    let mut read_fut = pin!(reader.resolve_dag_node_path(&tree.root_ref, &["branch-a", "slot-0"]));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(read_fut.as_mut().poll(&mut cx).is_pending());
    assert!(block_on_ready(reader_store.contains_object(tree.root_ref.cid())).unwrap());
    assert!(reader.reserved_cache_cids().contains(tree.root_ref.cid()));

    // Concurrent full-store GC sweeps stray orphan while preserving the active read's cached hop 0!
    let mid_gc =
        block_on_ready(reader.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(mid_gc.deleted_cids, vec![stray_ref.cid().clone()]);
    assert!(block_on_ready(reader_store.contains_object(tree.root_ref.cid())).unwrap());

    // Finish the read; ReadState drops and releases its active cache reservations!
    gate_open.store(true, Ordering::SeqCst);
    let outcome = match read_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("read future should complete once gate opens"),
    };
    assert_eq!(outcome.value, DagNode::leaf(b"1890"));
    assert!(reader.reserved_cache_cids().is_empty());

    // Subsequent full-store GC now reclaims all unpinned cached objects cleanly!
    let post_gc =
        block_on_ready(reader.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(post_gc.deleted_cids.len(), 3);
    assert!(
        block_on_ready(reader_store.list_object_cids())
            .unwrap()
            .is_empty()
    );
}
