use std::collections::{BTreeSet, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::{
    CachePolicy, CommitOptions, CommitParentRef, DagNode, DagNodeEdit, DraftAccessGrantResolver,
    EditOptions, GcRetention, HISTORY_PINS_NAMESPACE, HistoryIndexOptions, HistoryWalkOptions,
    Host, HostCapabilities, HostConfig, ObjectEncryption, PeerOrder, PublishAccessEnvelope,
    PublishOptions, ReplicationConfig, RetireError, RetireOptions, RetireRollbackOperation,
    SweepScope,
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
    is_object_durable_errors: VecDeque<(Cid, LocalStoreError)>,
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

    fn fail_next_is_object_durable_for(&self, cid: Cid, err: LocalStoreError) {
        self.hooks
            .lock()
            .unwrap()
            .is_object_durable_errors
            .push_back((cid, err));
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
        let matched = {
            let mut hooks = self.hooks.lock().unwrap();
            if hooks
                .is_object_durable_errors
                .front()
                .is_some_and(|(target, _)| target == cid)
            {
                hooks.is_object_durable_errors.pop_front().map(|(_, e)| e)
            } else {
                None
            }
        };
        if let Some(err) = matched {
            return Box::pin(async move { Err(err) });
        }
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
    fn is_metadata_durable<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        self.inner.is_metadata_durable(namespace, key)
    }
    fn metadata_size<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<u64>, LocalStoreError>> {
        self.inner.metadata_size(namespace, key)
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
    let cache_guard =
        block_on_ready(host.reserve_cache_cids([reserved_branch_ref.cid().clone()])).unwrap();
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

    // 5. Full-store GC reclaims the intact unreferenced stray orphan alongside R1's unshared
    //    objects and frees budget headroom!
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
fn corrupt_entry_plus_flush_failure_fails_before_mutation_and_preserves_atomic_state() {
    let net = TestNet::new();
    let mem = Arc::new(MemoryLocalStore::unlimited());
    let fault_store = Arc::new(GcFaultStore::new(Arc::clone(&mem)));
    let host = net.host(
        HostConfig::new(PeerId::new("corrupt-rollback-host")),
        8507,
        Arc::clone(&fault_store),
    );

    // Publish pinned live edition R2, pinned retirement target R1, and an unpinned stray orphan.
    let tree = publish_sample_tree(&host, ObjectEncryption::Public, &PublishOptions::new());
    let edit = block_on_ready(host.edit_dag_node(
        &tree.root_ref,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-keep"),
        &EditOptions::new(),
    ))
    .unwrap();
    let (stray_enc, stray_ref) = host
        .encode_object(
            &[],
            b"corrupt-unreferenced-stray",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (corrupt_pinned_enc, corrupt_pinned_ref) = host
        .encode_object(
            &[],
            b"corrupt-pinned-root-target",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects(
        [stray_enc, corrupt_pinned_enc],
        std::slice::from_ref(corrupt_pinned_ref.cid()),
    ))
    .unwrap();

    // Case A: Corrupt unreferenced stray orphan + pending flush failure.
    // Must fail safely with CorruptLocalData BEFORE unpinning or deleting anything, leaving
    // live enumeration, pins, budget accounting, and durable crash state intact even after a
    // subsequent unrelated write + flush!
    assert!(mem.corrupt_stored_object(stray_ref.cid()));
    let cids_before_a = block_on_ready(mem.list_object_cids()).unwrap();
    let pins_before_a = block_on_ready(mem.pinned_cids()).unwrap();
    let usage_before_a = mem.usage_snapshot();

    fault_store.fail_next_flush(LocalStoreError::Io("armed flush fault A".into()));
    let err_a = block_on_ready(
        host.retire_root(tree.root_ref.cid(), &RetireOptions::collect_unreferenced()),
    )
    .unwrap_err();
    assert!(
        matches!(
            err_a,
            RetireError::LocalStore(LocalStoreError::CorruptLocalData(_))
        ),
        "expected CorruptLocalData before destructive mutation, got {err_a:?}"
    );
    assert!(!err_a.is_incomplete_rollback());
    assert_eq!(
        block_on_ready(mem.list_object_cids()).unwrap(),
        cids_before_a
    );
    assert_eq!(block_on_ready(mem.pinned_cids()).unwrap(), pins_before_a);
    assert_eq!(mem.usage_snapshot(), usage_before_a);

    // Clear the unused armed flush fault, perform an unrelated write + flush, and simulate crash:
    // the failed retirement must NOT have left any volatile unpins or deletions behind.
    let _ = block_on_ready(fault_store.flush());
    let (unrelated_a, unrelated_a_ref) = host
        .encode_object(
            &[],
            b"unrelated-flush-a",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects([unrelated_a], &[])).unwrap();
    mem.simulate_crash();

    let cids_after_crash_a = block_on_ready(mem.list_object_cids()).unwrap();
    for cid in &cids_before_a {
        assert!(cids_after_crash_a.contains(cid));
    }
    assert!(cids_after_crash_a.contains(unrelated_a_ref.cid()));
    assert_eq!(block_on_ready(mem.pinned_cids()).unwrap(), pins_before_a);
    assert_eq!(
        mem.usage_snapshot().durable_bytes(),
        usage_before_a.durable_bytes()
            + block_on_ready(mem.object_size(unrelated_a_ref.cid())).unwrap()
    );
    assert_eq!(mem.usage_snapshot().volatile_bytes(), 0);

    // Case B: Previously pinned corrupt root being retired + pending flush failure.
    // Must fail safely before unpinning or deleting the corrupt root so it can never be
    // re-pinned without its stored entry or silently dropped on a later unrelated flush.
    assert!(mem.corrupt_stored_object(corrupt_pinned_ref.cid()));
    let cids_before_b = block_on_ready(mem.list_object_cids()).unwrap();
    let pins_before_b = block_on_ready(mem.pinned_cids()).unwrap();
    let usage_before_b = mem.usage_snapshot();

    fault_store.fail_next_flush(LocalStoreError::Io("armed flush fault B".into()));
    let err_b = block_on_ready(host.retire_root(
        corrupt_pinned_ref.cid(),
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap_err();
    assert!(
        matches!(
            err_b,
            RetireError::LocalStore(LocalStoreError::CorruptLocalData(_))
        ),
        "expected CorruptLocalData before destructive mutation, got {err_b:?}"
    );
    assert!(!err_b.is_incomplete_rollback());
    assert_eq!(
        block_on_ready(mem.list_object_cids()).unwrap(),
        cids_before_b
    );
    assert_eq!(block_on_ready(mem.pinned_cids()).unwrap(), pins_before_b);
    assert!(block_on_ready(mem.is_pinned(corrupt_pinned_ref.cid())).unwrap());
    assert_eq!(mem.usage_snapshot(), usage_before_b);

    let _ = block_on_ready(fault_store.flush());
    let (unrelated_b, unrelated_b_ref) = host
        .encode_object(
            &[],
            b"unrelated-flush-b",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects([unrelated_b], &[])).unwrap();
    mem.simulate_crash();

    let cids_after_crash_b = block_on_ready(mem.list_object_cids()).unwrap();
    assert!(cids_after_crash_b.contains(corrupt_pinned_ref.cid()));
    assert!(cids_after_crash_b.contains(stray_ref.cid()));
    assert!(cids_after_crash_b.contains(unrelated_b_ref.cid()));
    assert!(block_on_ready(mem.is_pinned(corrupt_pinned_ref.cid())).unwrap());
    assert!(block_on_ready(mem.is_pinned(edit.root_ref.cid())).unwrap());
    assert_eq!(
        mem.usage_snapshot().durable_bytes(),
        usage_before_b.durable_bytes()
            + block_on_ready(mem.object_size(unrelated_b_ref.cid())).unwrap()
    );
    assert_eq!(mem.usage_snapshot().volatile_bytes(), 0);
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

#[test]
fn cache_reservation_is_atomically_ordered_with_gc_flush_and_rollback() {
    use std::sync::atomic::{AtomicBool, Ordering};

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

    struct SuspendGcStore {
        inner: Arc<MemoryLocalStore>,
        list_gate: Mutex<Option<Arc<AtomicBool>>>,
        delete_gate: Mutex<Option<(Cid, Arc<AtomicBool>)>>,
        flush_gate: Mutex<Option<Arc<AtomicBool>>>,
        fail_next_flush: AtomicBool,
        fail_next_delete: Mutex<Option<Cid>>,
        fail_next_put: Mutex<Option<Cid>>,
    }

    impl SuspendGcStore {
        fn new(inner: Arc<MemoryLocalStore>) -> Self {
            Self {
                inner,
                list_gate: Mutex::new(None),
                delete_gate: Mutex::new(None),
                flush_gate: Mutex::new(None),
                fail_next_flush: AtomicBool::new(false),
                fail_next_delete: Mutex::new(None),
                fail_next_put: Mutex::new(None),
            }
        }

        fn suspend_next_list_object_cids(&self) -> Arc<AtomicBool> {
            let gate = Arc::new(AtomicBool::new(false));
            *self.list_gate.lock().unwrap() = Some(Arc::clone(&gate));
            gate
        }

        fn suspend_next_delete_of(&self, target: Cid) -> Arc<AtomicBool> {
            let gate = Arc::new(AtomicBool::new(false));
            *self.delete_gate.lock().unwrap() = Some((target, Arc::clone(&gate)));
            gate
        }

        fn suspend_next_flush(&self) -> Arc<AtomicBool> {
            let gate = Arc::new(AtomicBool::new(false));
            *self.flush_gate.lock().unwrap() = Some(Arc::clone(&gate));
            gate
        }

        fn arm_flush_failure(&self) {
            self.fail_next_flush.store(true, Ordering::SeqCst);
        }

        fn arm_delete_failure(&self, target: Cid) {
            *self.fail_next_delete.lock().unwrap() = Some(target);
        }

        fn arm_put_failure(&self, target: Cid) {
            *self.fail_next_put.lock().unwrap() = Some(target);
        }
    }

    impl LocalStore for SuspendGcStore {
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
            let fail = {
                let mut guard = self.fail_next_put.lock().unwrap();
                if guard.as_ref() == Some(cid) {
                    guard.take();
                    true
                } else {
                    false
                }
            };
            if fail {
                return Box::pin(async {
                    Err(LocalStoreError::Io("injected one-shot put failure".into()))
                });
            }
            self.inner.put_object(cid, bytes)
        }
        fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            let gate = {
                let mut guard = self.delete_gate.lock().unwrap();
                if guard.as_ref().is_some_and(|(target, _)| target == cid) {
                    guard.take().map(|(_, g)| g)
                } else {
                    None
                }
            };
            let fail = {
                let mut guard = self.fail_next_delete.lock().unwrap();
                if guard.as_ref() == Some(cid) {
                    guard.take();
                    true
                } else {
                    false
                }
            };
            let inner = Arc::clone(&self.inner);
            let cid = cid.clone();
            Box::pin(async move {
                if let Some(gate) = gate {
                    WaitFlag(gate).await;
                }
                if fail {
                    return Err(LocalStoreError::Io(
                        "injected one-shot delete failure".into(),
                    ));
                }
                inner.delete_object(&cid).await
            })
        }
        fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
            self.inner.object_size(cid)
        }
        fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
            let gate = self.list_gate.lock().unwrap().take();
            let inner = Arc::clone(&self.inner);
            Box::pin(async move {
                if let Some(gate) = gate {
                    WaitFlag(gate).await;
                }
                inner.list_object_cids().await
            })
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
        fn is_metadata_durable<'a>(
            &'a self,
            namespace: &'a MetadataNamespace,
            key: &'a [u8],
        ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
            self.inner.is_metadata_durable(namespace, key)
        }
        fn metadata_size<'a>(
            &'a self,
            namespace: &'a MetadataNamespace,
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
        fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
            self.inner.storage_usage()
        }
        fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            let gate = self.flush_gate.lock().unwrap().take();
            let fail = self.fail_next_flush.swap(false, Ordering::SeqCst);
            let inner = Arc::clone(&self.inner);
            Box::pin(async move {
                if let Some(gate) = gate {
                    WaitFlag(gate).await;
                }
                if fail {
                    return Err(LocalStoreError::Io(
                        "injected one-shot flush failure".into(),
                    ));
                }
                inner.flush().await
            })
        }
    }

    let net = TestNet::new();
    let mem = Arc::new(MemoryLocalStore::unlimited());
    let suspend_store = Arc::new(SuspendGcStore::new(Arc::clone(&mem)));
    let host = net.host(
        HostConfig::new(PeerId::new("suspend-reserve-host")),
        8508,
        Arc::clone(&suspend_store),
    );

    let pinned_tree = publish_sample_tree(&host, ObjectEncryption::Public, &PublishOptions::new());
    let (target_a_enc, target_a_ref) = host
        .encode_object(
            &[],
            b"reserved-before-sweep-object",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (target_b_enc, target_b_ref) = host
        .encode_object(
            &[],
            b"contested-during-suspended-flush",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (target_c_enc, target_c_ref) = host
        .encode_object(
            &[],
            b"contested-during-failed-flush-rollback",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (retire_pinned_enc, retire_pinned_ref) = host
        .encode_object(
            &[],
            b"pinned-root-for-rollback-check",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.write_objects(
        [target_a_enc, target_b_enc, target_c_enc, retire_pinned_enc],
        std::slice::from_ref(retire_pinned_ref.cid()),
    ))
    .unwrap();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let gc_opts = RetireOptions::collect_unreferenced();

    // 1. Acquire reservations for target_a and target_c before GC starts:
    //    both remain protected across a sweep suspended at list_object_cids and
    //    then inside flush! Attempting to reserve target_b while GC is suspended
    //    inside flush MUST stay Pending until flush commits, after which the
    //    returned guard is empty — agreeing with durable deletion of target_b.
    let guard_a = block_on_ready(host.reserve_cache_cids([target_a_ref.cid().clone()])).unwrap();
    let guard_c = block_on_ready(host.reserve_cache_cids([target_c_ref.cid().clone()])).unwrap();
    assert_eq!(guard_a.cids(), std::slice::from_ref(target_a_ref.cid()));
    assert_eq!(guard_c.cids(), std::slice::from_ref(target_c_ref.cid()));

    let list_gate = suspend_store.suspend_next_list_object_cids();
    let flush_gate_commit = suspend_store.suspend_next_flush();
    let mut gc_fut_commit = pin!(host.collect_garbage(&gc_opts));
    assert!(gc_fut_commit.as_mut().poll(&mut cx).is_pending());

    // Reservation attempt during suspended enumeration is serialized behind GC.
    let mut reserve_b_fut = pin!(host.reserve_cache_cids([target_b_ref.cid().clone()]));
    assert!(reserve_b_fut.as_mut().poll(&mut cx).is_pending());

    // Advance GC past enumeration + delete_object(target_b) into suspended flush!
    list_gate.store(true, Ordering::SeqCst);
    assert!(gc_fut_commit.as_mut().poll(&mut cx).is_pending());
    // While flush is suspended, target_b is pending deletion and reservation
    // acquisition MUST NOT return an active guard for it!
    assert!(reserve_b_fut.as_mut().poll(&mut cx).is_pending());
    assert!(!host.reserved_cache_cids().contains(target_b_ref.cid()));

    // Resume flush -> GC commits durable deletion of target_b, then reserve_b_fut
    // completes with an empty guard agreeing with durable absence!
    flush_gate_commit.store(true, Ordering::SeqCst);
    let out_commit = match gc_fut_commit.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("commit GC sweep should complete once flush resumes"),
    };
    assert_eq!(out_commit.deleted_cids, vec![target_b_ref.cid().clone()]);

    let guard_b = match reserve_b_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("reservation future should complete after GC releases write gate"),
    };
    assert!(guard_b.is_empty());
    assert!(!host.reserved_cache_cids().contains(target_b_ref.cid()));
    assert!(!block_on_ready(mem.contains_object(target_b_ref.cid())).unwrap());
    assert!(block_on_ready(mem.is_object_durable(target_a_ref.cid())).unwrap());
    assert!(block_on_ready(mem.is_object_durable(target_c_ref.cid())).unwrap());
    mem.simulate_crash();
    assert!(!block_on_ready(mem.contains_object(target_b_ref.cid())).unwrap());
    assert!(block_on_ready(mem.contains_object(target_a_ref.cid())).unwrap());
    assert!(block_on_ready(mem.contains_object(target_c_ref.cid())).unwrap());
    drop(guard_b);

    // 2. Suspended flush WITH one-shot flush failure while retiring retire_pinned
    //    and sweeping unreserved target_c: reserve_cache_cids([target_c]) waits
    //    through flush failure + atomic rollback, then returns an active guard
    //    for target_c agreeing with restored durable state! Verify live objects,
    //    pins, usage, unrelated flush, and crash recovery.
    drop(guard_c);
    let usage_before_rollback = mem.usage_snapshot();
    let pins_before_rollback = block_on_ready(mem.pinned_cids()).unwrap();
    let cids_before_rollback = block_on_ready(mem.list_object_cids()).unwrap();

    let flush_gate_fail = suspend_store.suspend_next_flush();
    suspend_store.arm_flush_failure();
    let mut gc_fut_fail = pin!(host.retire_root(retire_pinned_ref.cid(), &gc_opts));
    assert!(gc_fut_fail.as_mut().poll(&mut cx).is_pending());

    let mut reserve_c_fut = pin!(host.reserve_cache_cids([target_c_ref.cid().clone()]));
    assert!(reserve_c_fut.as_mut().poll(&mut cx).is_pending());

    flush_gate_fail.store(true, Ordering::SeqCst);
    let err_flush = match gc_fut_fail.as_mut().poll(&mut cx) {
        Poll::Ready(Err(err)) => err,
        other => panic!("expected clean LocalStore rollback error, got {other:?}"),
    };
    assert!(
        matches!(err_flush, RetireError::LocalStore(LocalStoreError::Io(_))),
        "single flush failure must roll back cleanly, not report IncompleteRollback: {err_flush:?}"
    );

    let guard_c_restored = match reserve_c_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("reservation future should complete after rollback releases gate"),
    };
    assert_eq!(
        guard_c_restored.cids(),
        std::slice::from_ref(target_c_ref.cid())
    );
    assert!(host.reserved_cache_cids().contains(target_c_ref.cid()));
    assert_eq!(
        block_on_ready(mem.list_object_cids()).unwrap(),
        cids_before_rollback
    );
    assert_eq!(
        block_on_ready(mem.pinned_cids()).unwrap(),
        pins_before_rollback
    );
    assert_eq!(
        mem.usage_snapshot().live_bytes(),
        usage_before_rollback.live_bytes()
    );

    // Subsequent unrelated flush + crash recovery confirms rollback is permanent
    // and target_c + retire_pinned survived completely intact!
    block_on_ready(mem.flush()).unwrap();
    assert_eq!(mem.usage_snapshot(), usage_before_rollback);
    mem.simulate_crash();
    assert_eq!(
        block_on_ready(mem.list_object_cids()).unwrap(),
        cids_before_rollback
    );
    assert_eq!(
        block_on_ready(mem.pinned_cids()).unwrap(),
        pins_before_rollback
    );

    // Next sweep while guard_c_restored is held STILL protects target_c!
    let protected_sweep =
        block_on_ready(host.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap();
    assert!(protected_sweep.deleted_cids.is_empty());
    assert!(block_on_ready(mem.is_object_durable(target_c_ref.cid())).unwrap());

    // 3. Suspended mid-delete failure after deleting first object: every
    //    deleted object remains in deleted_backups and rolls back cleanly;
    //    a subsequent rollback restore failure reports IncompleteRollback.
    drop(guard_c_restored);
    let mut two_cids = [retire_pinned_ref.cid().clone(), target_c_ref.cid().clone()];
    two_cids.sort();
    let first_del = two_cids[0].clone();
    let second_del = two_cids[1].clone();

    let del_gate = suspend_store.suspend_next_delete_of(second_del.clone());
    suspend_store.arm_delete_failure(second_del.clone());
    let mut gc_fut_mid_del = pin!(host.retire_root(retire_pinned_ref.cid(), &gc_opts));
    assert!(gc_fut_mid_del.as_mut().poll(&mut cx).is_pending());
    // Reservation attempted during suspended delete waits for rollback!
    let mut reserve_mid_fut = pin!(host.reserve_cache_cids([first_del.clone()]));
    assert!(reserve_mid_fut.as_mut().poll(&mut cx).is_pending());

    del_gate.store(true, Ordering::SeqCst);
    let err_mid = match gc_fut_mid_del.as_mut().poll(&mut cx) {
        Poll::Ready(Err(err)) => err,
        other => panic!("expected clean mid-delete rollback error, got {other:?}"),
    };
    assert!(matches!(
        err_mid,
        RetireError::LocalStore(LocalStoreError::Io(_))
    ));
    let guard_mid = match reserve_mid_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("mid-delete reservation should resolve after rollback"),
    };
    assert_eq!(guard_mid.cids(), std::slice::from_ref(&first_del));
    drop(guard_mid);
    block_on_ready(mem.flush()).unwrap();
    assert_eq!(mem.usage_snapshot(), usage_before_rollback);
    mem.simulate_crash();
    assert_eq!(
        block_on_ready(mem.list_object_cids()).unwrap(),
        cids_before_rollback
    );
    assert_eq!(
        block_on_ready(mem.pinned_cids()).unwrap(),
        pins_before_rollback
    );

    // When rollback's own put_object fails, IncompleteRollback is reported explicitly.
    suspend_store.arm_delete_failure(second_del.clone());
    suspend_store.arm_put_failure(first_del.clone());
    let err_incomplete =
        block_on_ready(host.retire_root(retire_pinned_ref.cid(), &gc_opts)).unwrap_err();
    match err_incomplete {
        RetireError::IncompleteRollback { cleanup_errors, .. } => {
            assert!(cleanup_errors.iter().any(|e| {
                e.cid == first_del && e.operation == RetireRollbackOperation::RestoreObject
            }));
        }
        other => panic!("expected IncompleteRollback when restore put fails, got {other:?}"),
    }
    // Restore via crash simulation (unflushed partial rollback never became durable),
    // then release guard_a and confirm clean full-store reclamation.
    mem.simulate_crash();
    drop(guard_a);
    let out_final = block_on_ready(host.retire_root(retire_pinned_ref.cid(), &gc_opts)).unwrap();
    let mut expected_final = vec![
        target_a_ref.cid().clone(),
        target_c_ref.cid().clone(),
        retire_pinned_ref.cid().clone(),
    ];
    expected_final.sort();
    assert_eq!(out_final.deleted_cids, expected_final);
    assert_eq!(
        check_completeness(&mem, pinned_tree.root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(net.total_peer_calls(), 0);
}

#[test]
fn partial_replication_inspect_links_only_durable_descendant_survives_unrelated_full_sweep_until_released()
 {
    let net = TestNet::new();

    // Two remote peers: peer1 holds full DAG (R -> leaf_d), peer2 holds ONLY root R.
    // With k_target = 2:
    //   - R has present_count = 2 >= k_target, complete_copy_count = 1 < k_target -> InspectLinksOnly!
    //   - leaf_d has present_count = 1 < k_target -> StoreUnderReplicated!
    // So replica reconciles R WITHOUT storing R locally, stores and flushes durable leaf_d, and
    // clears in_flight_pass_writes on flush.
    let peer1_id = PeerId::new("inspect-origin-full");
    let peer1_store = Arc::new(MemoryLocalStore::unlimited());
    let peer1 = net.host(
        HostConfig::new(peer1_id.clone()),
        8510,
        Arc::clone(&peer1_store),
    );
    net.transport
        .register_peer(peer1_id.clone(), peer1.peer_handler());

    let (leaf_d_enc, leaf_d_ref) = peer1
        .encode_object(
            &[],
            b"under-replicated-durable-descendant",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (root_r_enc, root_r_ref) = peer1
        .encode_object(
            std::slice::from_ref(leaf_d_ref.cid()),
            b"absent-ancestor-root-R",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(peer1.publish_dag(
        [leaf_d_enc, root_r_enc.clone()],
        root_r_ref.clone(),
        &PublishOptions::new(),
    ))
    .unwrap();

    // Also build a second DAG (R_big -> small_leaf) where R_big is oversized for a volunteered
    // tight-budget replica while small_leaf fits.
    let (small_leaf_enc, small_leaf_ref) = peer1
        .encode_object(
            &[],
            b"small-child",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let big_payload = vec![0x5Au8; 4096];
    let (big_root_enc, big_root_ref) = peer1
        .encode_object(
            std::slice::from_ref(small_leaf_ref.cid()),
            &big_payload,
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(peer1.publish_dag(
        [small_leaf_enc, big_root_enc.clone()],
        big_root_ref.clone(),
        &PublishOptions::new(),
    ))
    .unwrap();

    let peer2_id = PeerId::new("inspect-origin-root-only");
    let peer2_store = Arc::new(MemoryLocalStore::unlimited());
    let peer2 = net.host(
        HostConfig::new(peer2_id.clone()),
        8511,
        Arc::clone(&peer2_store),
    );
    net.transport
        .register_peer(peer2_id.clone(), peer2.peer_handler());
    block_on_ready(peer2.write_objects([root_r_enc, big_root_enc], &[])).unwrap();

    let replica_store = Arc::new(MemoryLocalStore::unlimited());
    let replica_id = PeerId::new("partial-replica-host");
    let replica = net.host(
        HostConfig::new(replica_id)
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_tracked_roots([root_r_ref.cid().clone()])
                    .with_volunteered_roots([big_root_ref.cid().clone()]),
            ),
        8512,
        Arc::clone(&replica_store),
    );

    // Plant an unrelated pinned root + stray orphan, and set budget so small_leaf + leaf_d fit
    // while big_root (4 KiB) exceeds budget when volunteered!
    let (unrelated_enc, unrelated_ref) = replica
        .encode_object(
            &[],
            b"unrelated-pinned-root",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (stray_enc, stray_ref) = replica
        .encode_object(
            &[],
            b"unrelated-stray-orphan",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(replica.write_objects(
        [unrelated_enc, stray_enc],
        std::slice::from_ref(unrelated_ref.cid()),
    ))
    .unwrap();

    let pre_usage = replica_store.usage_snapshot().durable_bytes();
    let leaf_d_len = block_on_ready(peer1_store.object_size(leaf_d_ref.cid())).unwrap();
    let small_leaf_len = block_on_ready(peer1_store.object_size(small_leaf_ref.cid())).unwrap();
    let big_root_len = block_on_ready(peer1_store.object_size(big_root_ref.cid())).unwrap();
    // Budget fits leaf_d + small_leaf + durable partial-holdings metadata (~210 B) while
    // remaining far below big_root (~4.1 KiB) so big_root stays absent locally.
    let tight_budget = pre_usage + leaf_d_len + small_leaf_len + 512;
    assert!(tight_budget < pre_usage + big_root_len);
    replica_store.set_budget(tight_budget).unwrap();

    // Complete reconciliation: both ancestors R and R_big stay ABSENT locally while durable
    // descendants leaf_d and small_leaf are stored and flushed (clearing in_flight_pass_writes)!
    let rec = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(rec.total_objects_pulled, 2);
    assert!(rec.flushes_completed >= 2);
    assert!(!block_on_ready(replica_store.contains_object(root_r_ref.cid())).unwrap());
    assert!(!block_on_ready(replica_store.contains_object(big_root_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(small_leaf_ref.cid())).unwrap());

    // Run an unrelated full-store sweep and an unrelated retirement: ZERO peer I/O, stray and
    // unrelated root are reclaimed, while BOTH durable partial-replica descendants survive!
    let peer_calls_before_gc = net.total_peer_calls();
    let gc_out =
        block_on_ready(replica.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_before_gc);
    assert_eq!(gc_out.deleted_cids, vec![stray_ref.cid().clone()]);
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(small_leaf_ref.cid())).unwrap());

    let retire_unrelated = block_on_ready(
        replica.retire_root(unrelated_ref.cid(), &RetireOptions::collect_unreferenced()),
    )
    .unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_before_gc);
    assert_eq!(
        retire_unrelated.deleted_cids,
        vec![unrelated_ref.cid().clone()]
    );
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(small_leaf_ref.cid())).unwrap());

    // Plant a post-restart stray orphan, simulate a host crash, and reconstruct a brand-new Host
    // over the same crash-recovered store with the SAME ReplicationConfig — WITHOUT running
    // reconcile_once()!
    let (post_restart_stray_enc, post_restart_stray_ref) = replica
        .encode_object(
            &[],
            b"post-restart-stray-orphan",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(replica.write_objects([post_restart_stray_enc], &[])).unwrap();
    drop(replica);
    replica_store.simulate_crash();

    let fault_rebuilt_store = Arc::new(GcFaultStore::new(Arc::clone(&replica_store)));
    let rebuilt_replica = net.host(
        HostConfig::new(PeerId::new("partial-replica-host-rebuilt"))
            .with_known_peers([peer1_id, peer2_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_tracked_roots([root_r_ref.cid().clone()])
                    .with_volunteered_roots([big_root_ref.cid().clone()]),
            ),
        8513,
        Arc::clone(&fault_rebuilt_store),
    );

    // Offline full-store sweep on the reconstructed host BEFORE reconciliation:
    // zero peer I/O, post_restart_stray is reclaimed, and BOTH durable partial-replica
    // descendants survive intact (and survive another crash)!
    let gc_rebuilt =
        block_on_ready(rebuilt_replica.collect_garbage(&RetireOptions::collect_unreferenced()))
            .unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_before_gc);
    assert_eq!(
        gc_rebuilt.deleted_cids,
        vec![post_restart_stray_ref.cid().clone()]
    );
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(small_leaf_ref.cid())).unwrap());
    replica_store.simulate_crash();
    assert!(block_on_ready(replica_store.contains_object(leaf_d_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.contains_object(small_leaf_ref.cid())).unwrap());

    // Corrupt partial-holdings metadata for a surviving tracked root fails closed before
    // deleting anything!
    let ph_ns = MetadataNamespace::from_static("replication.partial_holdings");
    let orig_meta_r =
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes()))
            .unwrap()
            .expect("partial holdings metadata for R must be persisted");
    replica_store.corrupt_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes());
    let corrupt_err =
        block_on_ready(rebuilt_replica.collect_garbage(&RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert!(matches!(
        corrupt_err,
        RetireError::LocalStore(LocalStoreError::CorruptLocalData(_))
    ));
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(small_leaf_ref.cid())).unwrap());
    // Restore valid metadata before testing explicit release and rollback.
    block_on_ready(replica_store.put_metadata(
        &ph_ns,
        root_r_ref.cid().as_canonical_bytes(),
        orig_meta_r,
    ))
    .unwrap();
    block_on_ready(replica_store.flush()).unwrap();

    // Release R via untrack_root -> if flush fails during offline GC, both leaf_d AND its
    // partial-holdings metadata are rolled back cleanly!
    assert!(rebuilt_replica.untrack_root(root_r_ref.cid()));
    let usage_before_meta_rollback = replica_store.usage_snapshot();
    fault_rebuilt_store.fail_next_flush(LocalStoreError::Io(
        "injected flush failure for partial-holdings rollback".into(),
    ));
    let meta_rollback_err =
        block_on_ready(rebuilt_replica.collect_garbage(&RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert!(matches!(
        meta_rollback_err,
        RetireError::LocalStore(LocalStoreError::Io(_))
    ));
    block_on_ready(replica_store.flush()).unwrap();
    assert_eq!(replica_store.usage_snapshot(), usage_before_meta_rollback);
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_some()
    );

    // Retry offline full-store GC -> reclaims leaf_d (and its persisted partial-holdings
    // metadata) while keeping small_leaf!
    let gc_after_untrack =
        block_on_ready(rebuilt_replica.collect_garbage(&RetireOptions::collect_unreferenced()))
            .unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_before_gc);
    assert_eq!(
        gc_after_untrack.deleted_cids,
        vec![leaf_d_ref.cid().clone()]
    );
    assert!(!block_on_ready(replica_store.contains_object(leaf_d_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(small_leaf_ref.cid())).unwrap());

    // Release R_big via deliberate retire_root -> reclaims small_leaf and its metadata
    // directly with zero peer I/O, leaving an empty store and zero durable metadata bytes!
    let retire_big = block_on_ready(
        rebuilt_replica.retire_root(big_root_ref.cid(), &RetireOptions::collect_unreferenced()),
    )
    .unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_before_gc);
    assert_eq!(retire_big.deleted_cids, vec![small_leaf_ref.cid().clone()]);
    assert!(!block_on_ready(replica_store.contains_object(small_leaf_ref.cid())).unwrap());
    assert!(
        block_on_ready(replica_store.list_object_cids())
            .unwrap()
            .is_empty()
    );
    assert_eq!(replica_store.usage_snapshot().durable_metadata_bytes, 0);
}

#[test]
fn partial_holdings_survive_two_pass_reconciliation_with_unavailable_intermediate_ancestor() {
    let net = TestNet::new();
    let ph_ns = MetadataNamespace::from_static("replication.partial_holdings");

    // Build a 3-level DAG: R -> M -> D.
    // Pass 1 (k_target = 2):
    //   - peer1 holds {R, M, D} (complete copy = 1)
    //   - peer2 holds {R, M} (present_count = 2 for R and M -> InspectLinksOnly)
    //   - D has present_count = 1 < 2 -> StoreUnderReplicated
    // So Pass 1 inspects R and M without storing them and persists D under partial_holdings[R].
    let peer1_id = PeerId::new("two-pass-peer-1");
    let peer1_store = Arc::new(MemoryLocalStore::unlimited());
    let peer1 = net.host(
        HostConfig::new(peer1_id.clone()),
        8520,
        Arc::clone(&peer1_store),
    );
    net.transport
        .register_peer(peer1_id.clone(), peer1.peer_handler());

    let (leaf_d_enc, leaf_d_ref) = peer1
        .encode_object(
            &[],
            b"deep-durable-descendant-D",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (mid_m_enc, mid_m_ref) = peer1
        .encode_object(
            std::slice::from_ref(leaf_d_ref.cid()),
            b"intermediate-ancestor-M",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (root_r_enc, root_r_ref) = peer1
        .encode_object(
            std::slice::from_ref(mid_m_ref.cid()),
            b"tracked-root-R",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(peer1.publish_dag(
        [leaf_d_enc, mid_m_enc.clone(), root_r_enc.clone()],
        root_r_ref.clone(),
        &PublishOptions::new(),
    ))
    .unwrap();

    let peer2_id = PeerId::new("two-pass-peer-2");
    let peer2_store = Arc::new(MemoryLocalStore::unlimited());
    let peer2 = net.host(
        HostConfig::new(peer2_id.clone()),
        8521,
        Arc::clone(&peer2_store),
    );
    net.transport
        .register_peer(peer2_id.clone(), peer2.peer_handler());
    block_on_ready(peer2.write_objects([mid_m_enc.clone(), root_r_enc], &[])).unwrap();

    let replica_store = Arc::new(MemoryLocalStore::unlimited());
    let replica = net.host(
        HostConfig::new(PeerId::new("two-pass-replica"))
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_tracked_roots([root_r_ref.cid().clone()]),
            ),
        8522,
        Arc::clone(&replica_store),
    );

    // Pass 1: inspect R and M without storing them; persist D + partial_holdings[R].
    let pass1 = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(pass1.total_objects_pulled, 1);
    assert!(pass1.flushes_completed >= 1);
    assert!(!block_on_ready(replica_store.contains_object(root_r_ref.cid())).unwrap());
    assert!(!block_on_ready(replica_store.contains_object(mid_m_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_some()
    );

    // Pass 2: R drops to present_count = 1 (stored locally!) while intermediate ancestor M is
    // unavailable on all peers (PulledObject::Unavailable). The flush for R must NOT discard
    // partial_holdings[R] because D is still not locally reachable from R.
    block_on_ready(peer2_store.delete_object(root_r_ref.cid())).unwrap();
    block_on_ready(peer2_store.delete_object(mid_m_ref.cid())).unwrap();
    block_on_ready(peer2_store.flush()).unwrap();
    block_on_ready(peer1_store.delete_object(mid_m_ref.cid())).unwrap();
    block_on_ready(peer1_store.flush()).unwrap();

    let pass2 = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(pass2.total_objects_pulled, 1);
    assert!(pass2.flushes_completed >= 1);
    assert!(block_on_ready(replica_store.is_object_durable(root_r_ref.cid())).unwrap());
    assert!(!block_on_ready(replica_store.contains_object(mid_m_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_some()
    );

    // Plant a stray orphan, simulate crash, reconstruct a fresh Host with the same tracked root,
    // and run an offline full-store sweep BEFORE any reconciliation: stray is reclaimed while
    // BOTH durable R and durable D survive intact!
    let (stray_enc, stray_ref) = replica
        .encode_object(
            &[],
            b"two-pass-stray-orphan",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(replica.write_objects([stray_enc], &[])).unwrap();
    drop(replica);
    replica_store.simulate_crash();

    let fault_store = Arc::new(GcFaultStore::new(Arc::clone(&replica_store)));
    let rebuilt = net.host(
        HostConfig::new(PeerId::new("two-pass-replica-rebuilt"))
            .with_known_peers([peer1_id, peer2_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_tracked_roots([root_r_ref.cid().clone()]),
            ),
        8523,
        Arc::clone(&fault_store),
    );

    let peer_calls_before_gc = net.total_peer_calls();
    let gc_out =
        block_on_ready(rebuilt.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_before_gc);
    assert_eq!(gc_out.deleted_cids, vec![stray_ref.cid().clone()]);
    assert!(block_on_ready(replica_store.is_object_durable(root_r_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    replica_store.simulate_crash();
    assert!(block_on_ready(replica_store.contains_object(root_r_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.contains_object(leaf_d_ref.cid())).unwrap());

    // Pass 3: once M becomes available again, if flush fails during metadata pruning,
    // partial_holdings[R] is restored in live state; once flush succeeds and R -> M -> D is
    // proven locally reachable, partial_holdings[R] is cleanly removed and all 3 objects survive
    // offline GC after reconstruction!
    block_on_ready(peer1.write_objects([mid_m_enc], &[])).unwrap();
    fault_store.fail_next_flush(LocalStoreError::Io(
        "injected flush failure during partial-holdings pruning".into(),
    ));
    let pass3_err = block_on_ready(rebuilt.reconcile_once()).unwrap_err();
    assert!(matches!(
        pass3_err,
        collective_host::ReplicationError::LocalStore(LocalStoreError::Io(_))
    ));
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_some()
    );

    let pass3 = block_on_ready(rebuilt.reconcile_once()).unwrap();
    assert!(pass3.flushes_completed >= 1);
    assert!(block_on_ready(replica_store.is_object_durable(mid_m_ref.cid())).unwrap());
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_none()
    );
    assert_eq!(replica_store.usage_snapshot().durable_metadata_bytes, 0);

    let peer_calls_after_pass3 = net.total_peer_calls();
    let gc_complete =
        block_on_ready(rebuilt.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_after_pass3);
    assert!(gc_complete.deleted_cids.is_empty());
    assert!(block_on_ready(replica_store.is_object_durable(root_r_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(mid_m_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
}

#[test]
fn partial_holdings_metadata_budget_exhaustion_fails_closed_before_admitting_dependent_writes() {
    let net = TestNet::new();
    let ph_ns = MetadataNamespace::from_static("replication.partial_holdings");

    // Build DAG R -> B -> D where D is tiny (fits in remaining budget) while R's partial-holdings
    // metadata entry for detached branch B requires more bytes than remaining capacity.
    let peer1_id = PeerId::new("budget-meta-peer-1");
    let peer1_store = Arc::new(MemoryLocalStore::unlimited());
    let peer1 = net.host(
        HostConfig::new(peer1_id.clone()),
        8530,
        Arc::clone(&peer1_store),
    );
    net.transport
        .register_peer(peer1_id.clone(), peer1.peer_handler());

    let (leaf_d_enc, leaf_d_ref) = peer1
        .encode_object(&[], b"d", CompressionCodec::NONE, ObjectEncryption::Public)
        .unwrap();
    let (branch_b_enc, branch_b_ref) = peer1
        .encode_object(
            std::slice::from_ref(leaf_d_ref.cid()),
            b"cached-detached-branch-B",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (root_r_enc, root_r_ref) = peer1
        .encode_object(
            std::slice::from_ref(branch_b_ref.cid()),
            b"absent-inspected-root-R",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(peer1.publish_dag(
        [leaf_d_enc, branch_b_enc.clone(), root_r_enc.clone()],
        root_r_ref.clone(),
        &PublishOptions::new(),
    ))
    .unwrap();

    // peer2 holds only R so R has present_count = 2 >= k_target, complete_copy_count = 1 < 2
    // (InspectLinksOnly), while D has present_count = 1 < 2 (StoreUnderReplicated).
    let peer2_id = PeerId::new("budget-meta-peer-2");
    let peer2_store = Arc::new(MemoryLocalStore::unlimited());
    let peer2 = net.host(
        HostConfig::new(peer2_id.clone()),
        8531,
        Arc::clone(&peer2_store),
    );
    net.transport
        .register_peer(peer2_id.clone(), peer2.peer_handler());
    block_on_ready(peer2.write_objects([root_r_enc], &[])).unwrap();

    let replica_store = Arc::new(MemoryLocalStore::unlimited());
    let replica = net.host(
        HostConfig::new(PeerId::new("budget-meta-replica"))
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_tracked_roots([root_r_ref.cid().clone()]),
            ),
        8532,
        Arc::clone(&replica_store),
    );

    // Pre-cache B locally (unpinned, durable, no partial_holdings metadata yet).
    block_on_ready(replica.write_objects([branch_b_enc.clone()], &[])).unwrap();
    let pre_usage = replica_store.usage_snapshot().durable_bytes();
    let d_len = block_on_ready(peer1_store.object_size(leaf_d_ref.cid())).unwrap();
    // Exact byte cost of `replication.partial_holdings` entry for R -> {B}:
    // namespace bytes + key (R CID) + value (1B version + 4B count + B CID).
    let meta_len = (ph_ns.as_str().len()
        + root_r_ref.cid().as_canonical_bytes().len()
        + 1
        + 4
        + branch_b_ref.cid().as_canonical_bytes().len()) as u64;
    assert!(
        d_len < meta_len,
        "test requires D ({d_len} B) to fit while ownership metadata ({meta_len} B) does not"
    );

    // Budget fits D with headroom, but CANNOT fit the partial-holdings ownership entry for B.
    let budget_for_d_only = pre_usage + d_len + 16;
    assert!(budget_for_d_only < pre_usage + meta_len);
    replica_store.set_budget(budget_for_d_only).unwrap();

    // Reconciliation must fail closed on B's ownership metadata BEFORE admitting dependent write D!
    let rec_exhausted = block_on_ready(replica.reconcile_once()).unwrap();
    assert!(rec_exhausted.budget_exhausted);
    assert_eq!(rec_exhausted.total_objects_pulled, 0);
    assert_eq!(rec_exhausted.flushes_completed, 0);
    assert!(!block_on_ready(replica_store.contains_object(leaf_d_ref.cid())).unwrap());
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_none()
    );

    // Also verify zero-headroom in-place corrupt repair behind absent R fails closed when B is
    // not yet recorded in partial_holdings[R].
    replica_store.set_budget(pre_usage).unwrap();
    replica_store.corrupt_stored_object(branch_b_ref.cid());
    let rec_corrupt = block_on_ready(replica.reconcile_once()).unwrap();
    assert!(rec_corrupt.budget_exhausted);
    assert_eq!(rec_corrupt.total_objects_pulled, 0);
    assert_eq!(rec_corrupt.flushes_completed, 0);
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_none()
    );
    // Restore clean B before crash/reconstruction check.
    replica_store.set_budget(u64::MAX).unwrap();
    block_on_ready(replica.write_objects([branch_b_enc.clone()], &[])).unwrap();
    replica_store.set_budget(budget_for_d_only).unwrap();

    // Reconstruct the host over the crash-recovered store and sweep offline: D was never admitted
    // unprotected, and unowned cached B is cleanly reclaimable with zero peer I/O.
    drop(replica);
    replica_store.simulate_crash();
    let rebuilt_exhausted = net.host(
        HostConfig::new(PeerId::new("budget-meta-replica-rebuilt-1"))
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_tracked_roots([root_r_ref.cid().clone()]),
            ),
        8533,
        Arc::clone(&replica_store),
    );
    let peer_calls_before_gc = net.total_peer_calls();
    let gc_exhausted =
        block_on_ready(rebuilt_exhausted.collect_garbage(&RetireOptions::collect_unreferenced()))
            .unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_before_gc);
    assert!(!block_on_ready(replica_store.contains_object(leaf_d_ref.cid())).unwrap());
    assert_eq!(gc_exhausted.deleted_cids, vec![branch_b_ref.cid().clone()]);

    // Companion control: re-cache B and grant exact budget for partial_holdings[R] = {B} + D.
    // Ownership is established BEFORE D is admitted, both flush atomically, and BOTH B and D
    // survive host reconstruction and offline GC!
    replica_store
        .set_budget(pre_usage + meta_len + d_len)
        .unwrap();
    block_on_ready(rebuilt_exhausted.write_objects([branch_b_enc], &[])).unwrap();
    let rec_exact = block_on_ready(rebuilt_exhausted.reconcile_once()).unwrap();
    assert!(!rec_exact.budget_exhausted);
    assert_eq!(rec_exact.total_objects_pulled, 1);
    assert!(rec_exact.flushes_completed >= 1);
    assert!(block_on_ready(replica_store.is_object_durable(branch_b_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_some()
    );

    drop(rebuilt_exhausted);
    replica_store.simulate_crash();
    let rebuilt_protected = net.host(
        HostConfig::new(PeerId::new("budget-meta-replica-rebuilt-2"))
            .with_known_peers([peer1_id, peer2_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_tracked_roots([root_r_ref.cid().clone()]),
            ),
        8534,
        Arc::clone(&replica_store),
    );
    let peer_calls_before_protected_gc = net.total_peer_calls();
    let gc_protected =
        block_on_ready(rebuilt_protected.collect_garbage(&RetireOptions::collect_unreferenced()))
            .unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_before_protected_gc);
    assert!(gc_protected.deleted_cids.is_empty());
    assert!(block_on_ready(replica_store.is_object_durable(branch_b_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(leaf_d_ref.cid())).unwrap());
}

#[test]
fn partial_holdings_unflushed_ownership_flushes_on_retry_without_object_writes() {
    let net = TestNet::new();
    let ph_ns = MetadataNamespace::from_static("replication.partial_holdings");

    // Two independent DAGs (R1 -> B1 and R2 -> B2) where peers hold R1/R2 with
    // present_count = 2 >= k_target and complete_copy_count = 1 < 2 (InspectLinksOnly),
    // while B1 and B2 are pre-cached durably on the replica without ownership metadata.
    let peer1_id = PeerId::new("retry-durability-peer-1");
    let peer1_store = Arc::new(MemoryLocalStore::unlimited());
    let peer1 = net.host(
        HostConfig::new(peer1_id.clone()),
        8540,
        Arc::clone(&peer1_store),
    );
    net.transport
        .register_peer(peer1_id.clone(), peer1.peer_handler());

    let (child_b1_enc, child_b1_ref) = peer1
        .encode_object(
            &[],
            b"pre-cached-durable-child-B1",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (root_r1_enc, root_r1_ref) = peer1
        .encode_object(
            std::slice::from_ref(child_b1_ref.cid()),
            b"inspected-absent-root-R1",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(peer1.publish_dag(
        [child_b1_enc.clone(), root_r1_enc.clone()],
        root_r1_ref.clone(),
        &PublishOptions::new(),
    ))
    .unwrap();

    let (child_b2_enc, child_b2_ref) = peer1
        .encode_object(
            &[],
            b"pre-cached-durable-child-B2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (root_r2_enc, root_r2_ref) = peer1
        .encode_object(
            std::slice::from_ref(child_b2_ref.cid()),
            b"inspected-absent-root-R2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(peer1.publish_dag(
        [child_b2_enc.clone(), root_r2_enc.clone()],
        root_r2_ref.clone(),
        &PublishOptions::new(),
    ))
    .unwrap();

    let peer2_id = PeerId::new("retry-durability-peer-2");
    let peer2_store = Arc::new(MemoryLocalStore::unlimited());
    let peer2 = net.host(
        HostConfig::new(peer2_id.clone()),
        8541,
        Arc::clone(&peer2_store),
    );
    net.transport
        .register_peer(peer2_id.clone(), peer2.peer_handler());
    block_on_ready(peer2.write_objects([root_r1_enc, root_r2_enc], &[])).unwrap();

    let replica_store = Arc::new(MemoryLocalStore::unlimited());
    let fault_store = Arc::new(GcFaultStore::new(Arc::clone(&replica_store)));
    let replica = net.host(
        HostConfig::new(PeerId::new("retry-durability-replica"))
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_tracked_roots([root_r1_ref.cid().clone()]),
            ),
        8542,
        Arc::clone(&fault_store),
    );

    // Pre-cache both B1 and B2 durably (unpinned, no partial_holdings metadata yet).
    block_on_ready(replica.write_objects([child_b1_enc, child_b2_enc], &[])).unwrap();
    assert!(block_on_ready(replica_store.is_object_durable(child_b1_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(child_b2_ref.cid())).unwrap());

    // Case 1: inject a transient is_object_durable I/O failure immediately after
    // ensure_detached_partial_holding_for_root writes partial_holdings[R1] = {B1}.
    // The pass exits with volatile ownership metadata.
    fault_store.fail_next_is_object_durable_for(
        child_b1_ref.cid().clone(),
        LocalStoreError::Io(
            "injected transient durability-check failure after ownership write".into(),
        ),
    );
    let pass1_err = block_on_ready(replica.reconcile_once()).unwrap_err();
    assert!(matches!(
        pass1_err,
        collective_host::ReplicationError::LocalStore(LocalStoreError::Io(_))
    ));
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r1_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_some()
    );
    assert!(
        !block_on_ready(
            replica_store.is_metadata_durable(&ph_ns, root_r1_ref.cid().as_canonical_bytes())
        )
        .unwrap()
    );

    // Retry reconciliation without any new object writes: AlreadyRecorded must detect
    // that partial_holdings[R1] is not yet durable and schedule a flush.
    let retry1 = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(retry1.total_objects_pulled, 0);
    assert_eq!(retry1.flushes_completed, 1);
    assert!(
        block_on_ready(
            replica_store.is_metadata_durable(&ph_ns, root_r1_ref.cid().as_canonical_bytes())
        )
        .unwrap()
    );

    // Steady-state control: once partial_holdings[R1] is durable, a subsequent pass
    // does not trigger redundant flushes.
    let steady1 = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(steady1.total_objects_pulled, 0);
    assert_eq!(steady1.flushes_completed, 0);

    // Case 2: failed metadata-only flush for R2 leaves partial_holdings[R2] = {B2}
    // volatile; the retry pass must flush it without additional object writes.
    replica.track_root(root_r2_ref.cid().clone());
    fault_store.fail_next_flush(LocalStoreError::Io(
        "injected metadata-only flush failure".into(),
    ));
    let pass2_err = block_on_ready(replica.reconcile_once()).unwrap_err();
    assert!(matches!(
        pass2_err,
        collective_host::ReplicationError::LocalStore(LocalStoreError::Io(_))
    ));
    assert!(
        block_on_ready(replica_store.get_metadata(&ph_ns, root_r2_ref.cid().as_canonical_bytes()))
            .unwrap()
            .is_some()
    );
    assert!(
        !block_on_ready(
            replica_store.is_metadata_durable(&ph_ns, root_r2_ref.cid().as_canonical_bytes())
        )
        .unwrap()
    );

    let retry2 = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(retry2.total_objects_pulled, 0);
    assert_eq!(retry2.flushes_completed, 1);
    assert!(
        block_on_ready(
            replica_store.is_metadata_durable(&ph_ns, root_r2_ref.cid().as_canonical_bytes())
        )
        .unwrap()
    );

    // Plant a stray orphan, simulate crash, reconstruct with tracked roots [R1, R2],
    // and run an offline full-store GC sweep: only the stray is deleted while both
    // pre-cached durable children B1 and B2 survive!
    let (stray_enc, stray_ref) = replica
        .encode_object(
            &[],
            b"retry-durability-stray-orphan",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(replica.write_objects([stray_enc], &[])).unwrap();

    drop(replica);
    replica_store.simulate_crash();

    let rebuilt = net.host(
        HostConfig::new(PeerId::new("retry-durability-replica-rebuilt"))
            .with_known_peers([peer1_id, peer2_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_tracked_roots([root_r1_ref.cid().clone(), root_r2_ref.cid().clone()]),
            ),
        8543,
        Arc::clone(&replica_store),
    );

    let peer_calls_before_gc = net.total_peer_calls();
    let gc_out =
        block_on_ready(rebuilt.collect_garbage(&RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(net.total_peer_calls(), peer_calls_before_gc);
    assert_eq!(gc_out.deleted_cids, vec![stray_ref.cid().clone()]);
    assert!(block_on_ready(replica_store.is_object_durable(child_b1_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.is_object_durable(child_b2_ref.cid())).unwrap());
    replica_store.simulate_crash();
    assert!(block_on_ready(replica_store.contains_object(child_b1_ref.cid())).unwrap());
    assert!(block_on_ready(replica_store.contains_object(child_b2_ref.cid())).unwrap());
    assert!(
        block_on_ready(
            replica_store.is_metadata_durable(&ph_ns, root_r1_ref.cid().as_canonical_bytes())
        )
        .unwrap()
    );
    assert!(
        block_on_ready(
            replica_store.is_metadata_durable(&ph_ns, root_r2_ref.cid().as_canonical_bytes())
        )
        .unwrap()
    );
}
