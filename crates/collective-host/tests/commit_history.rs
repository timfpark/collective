use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::{
    AuthorVerificationStatus, CachePolicy, Commit, CommitAuthor, CommitBounds, CommitOptions,
    CommitParentRef, DagNode, DagNodeEdit, DraftAccessGrantResolver, EditOptions, EnrollmentError,
    EnrollmentHistoryPolicy, EnrollmentOptions, EnrollmentOutcome, FnCommitLoader, HistoryIndex,
    HistoryIndexOptions, HistoryIndexWalkOptions, HistoryParentStopReason, HistoryWalkOptions,
    Host, HostCapabilities, HostConfig, LOCAL_COMMITS_NAMESPACE, LoadedCommit, ObjectEncryption,
    PendingLocalCommitTip, PublishAccessEnvelope, PublishError, ReadError, ReplicationConfig,
    RetireOptions, UnauthorizedHistoryAction, walk_commit_history_with_loader,
};
use collective_object::{
    BoundKind, Cid, CompressionCodec, EncryptionCodec, FormatPolicy, ObjectBounds, ObjectError,
    ObjectKey, ObjectRef, WriteEncryption, decode_envelope, decode_payload_codec_header,
    encode_commit, encode_history_index, encode_object,
};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, Clock, DurationNs, ManualClock, SpawnError, TaskAbortHandle,
    TaskGroup, TaskSpawner,
};
use collective_storage::{
    CompletenessStatus, FnEnvelopeLookup, LocalStore, LocalStoreError, MemoryLocalStore,
    MetadataNamespace, StorageUsage, evaluate_completeness,
};
use collective_transport::{LoopbackPeerTransport, PeerId, PeerTransport};

// ---------------------------------------------------------------------------
// Deterministic contract-double test harness (zero collective-sim)
// ---------------------------------------------------------------------------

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
        Poll::Pending => panic!("expected synchronous contract-double future to be ready"),
    }
}

fn key_from_byte(byte: u8) -> ObjectKey {
    ObjectKey::from_array([byte; 32])
}

fn check_completeness(store: &MemoryLocalStore, root: &Cid) -> CompletenessStatus {
    let lookup = FnEnvelopeLookup(|cid: &Cid| {
        let Some(raw) = store.get_durable_object(cid) else {
            return Ok(None);
        };
        let env = collective_object::verify_and_decode_envelope(
            cid,
            &raw,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )?;
        Ok(Some(env))
    });
    evaluate_completeness(root, None, &lookup).expect("completeness evaluation should succeed")
}

struct TestNet {
    clock: Arc<ManualClock>,
    spawner: Arc<TestSpawner>,
    transport: Arc<LoopbackPeerTransport>,
}

impl TestNet {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new());
        let spawner = Arc::new(TestSpawner);
        let transport = Arc::new(LoopbackPeerTransport::new(
            Arc::clone(&clock) as Arc<dyn Clock>
        ));
        Self {
            clock,
            spawner,
            transport,
        }
    }

    fn host<S: LocalStore + 'static>(&self, config: HostConfig, seed: u64, store: Arc<S>) -> Host {
        Host::new(
            config,
            HostCapabilities::new(
                Arc::clone(&self.clock) as Arc<dyn Clock>,
                Arc::new(ChaCha20RngSource::new(seed)),
                TaskGroup::new(Arc::clone(&self.spawner) as Arc<dyn TaskSpawner>),
                Arc::clone(&self.transport) as Arc<dyn PeerTransport>,
                store as Arc<dyn LocalStore>,
            ),
        )
    }

    fn register_host<S: LocalStore + 'static>(
        &self,
        config: HostConfig,
        seed: u64,
        store: Arc<S>,
    ) -> Host {
        let peer_id = config.local_peer_id.clone();
        let host = self.host(config, seed, store);
        self.transport.register_peer(peer_id, host.peer_handler());
        host
    }

    fn total_peer_calls(&self) -> usize {
        self.transport.recorded_calls().len()
    }

    fn clear_peer_calls(&self) {
        self.transport.clear_recorded_calls();
    }
}

struct FaultInjectStore {
    inner: Arc<MemoryLocalStore>,
    fail_next_flush: Mutex<Option<LocalStoreError>>,
}

impl FaultInjectStore {
    fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            fail_next_flush: Mutex::new(None),
        }
    }

    fn fail_next_flush(&self, err: LocalStoreError) {
        *self.fail_next_flush.lock().unwrap() = Some(err);
    }
}

impl LocalStore for FaultInjectStore {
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
        if let Some(err) = self.fail_next_flush.lock().unwrap().take() {
            return Box::pin(async move { Err(err) });
        }
        self.inner.flush()
    }
}

struct SampleTree {
    root_ref: ObjectRef,
    leaf_a: ObjectRef,
    leaf_shared: ObjectRef,
}

fn write_sample_tree(host: &Host, enc: ObjectEncryption, leaf_a_bytes: &[u8]) -> SampleTree {
    let (a_obj, a_ref) = host
        .encode_dag_node(&DagNode::leaf(leaf_a_bytes), CompressionCodec::NONE, enc)
        .unwrap();
    let (q_obj, q_ref) = host
        .encode_dag_node(
            &DagNode::leaf(b"shared-leaf-q"),
            CompressionCodec::NONE,
            enc,
        )
        .unwrap();
    let (root_obj, root_ref) = host
        .encode_dag_node(
            &DagNode::branch([
                (b"a".as_slice(), a_ref.clone()),
                (b"q".as_slice(), q_ref.clone()),
            ]),
            CompressionCodec::NONE,
            enc,
        )
        .unwrap();
    block_on_ready(host.write_objects([a_obj, q_obj, root_obj], &[root_ref.cid().clone()]))
        .unwrap();
    SampleTree {
        root_ref,
        leaf_a: a_ref,
        leaf_shared: q_ref,
    }
}

fn test_sign(public_key: &[u8], transcript: &[u8]) -> Vec<u8> {
    let mut input = Vec::with_capacity(public_key.len() + transcript.len());
    input.extend_from_slice(public_key);
    input.extend_from_slice(transcript);
    Cid::from_draft_sha256(&input).digest().to_vec()
}

fn test_verify(public_key: &[u8], transcript: &[u8], signature: &[u8]) -> bool {
    test_sign(public_key, transcript) == signature
}

// ---------------------------------------------------------------------------
// 1. Offline commit lifecycle: pin, pending-local-tip metadata, zero network,
//    zero wall-clock reads, no auto OP_LIST_ROOTS, author sig, & rollback
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// 2. walk_commit_history: genesis, linear, multi-parent merge diamond,
//    bounds, locally retired parents (CompleteCopy intact), & remote fetch
// ---------------------------------------------------------------------------

#[test]
fn walk_commit_history_handles_genesis_merges_bounds_retired_parents_and_remote_fetch() {
    let net = TestNet::new();
    let archive_id = PeerId::new("archive-peer");
    let archive_store = Arc::new(MemoryLocalStore::unlimited());
    let archive = net.register_host(
        HostConfig::new(archive_id.clone()),
        20,
        Arc::clone(&archive_store),
    );

    let local_store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.register_host(
        HostConfig::new(PeerId::new("local-branch")).with_known_peers([archive_id]),
        21,
        Arc::clone(&local_store),
    );

    // Build a 4-commit diamond merge graph locally:
    //        C4 (merge: [C2a, C2b])
    //        /  \
    //      C2a  C2b
    //        \  /
    //         C1 (genesis)
    let r1 = write_sample_tree(&host, ObjectEncryption::Public, b"v1").root_ref;
    let c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "genesis",
        &CommitOptions::new(),
    ))
    .unwrap();

    // Genesis walk.
    let w_genesis =
        block_on_ready(host.walk_commit_history(&c1.commit_ref, &HistoryWalkOptions::new()))
            .unwrap();
    assert_eq!(w_genesis.visited_cids(), vec![c1.commit_ref.cid().clone()]);
    assert_eq!(w_genesis.entries[0].depth, 0);
    assert!(w_genesis.stopped_parents.is_empty());
    assert!(!w_genesis.truncated);

    let r2a = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["a"], b"branch-a"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;
    let r2b = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["a"], b"branch-b"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;
    let r4 = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["a"], b"merged"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;

    let c2a = block_on_ready(host.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r2a.clone(),
        "branch a",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c2b = block_on_ready(host.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r2b.clone(),
        "branch b",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c4 = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::bare(c2a.commit_ref.cid().clone()),
            CommitParentRef::bare(c2b.commit_ref.cid().clone()),
        ],
        r4.clone(),
        "merge a and b",
        &CommitOptions::new(),
    ))
    .unwrap();

    // Copy C1 to archive peer so we can later test remote recovery after local retirement.
    let c1_raw = local_store.get_durable_object(c1.commit_ref.cid()).unwrap();
    block_on_ready(archive_store.put_object(c1.commit_ref.cid(), c1_raw)).unwrap();
    block_on_ready(archive_store.flush()).unwrap();

    net.clear_peer_calls();

    // Full merge-diamond walk: deterministic BFS order preserving writer parent
    // order [C4, C2a, C2b, C1], visiting shared ancestor C1 strictly once!
    let w_merge =
        block_on_ready(host.walk_commit_history(&c4.commit_ref, &HistoryWalkOptions::new()))
            .unwrap();
    assert_eq!(
        w_merge.visited_cids(),
        vec![
            c4.commit_ref.cid().clone(),
            c2a.commit_ref.cid().clone(),
            c2b.commit_ref.cid().clone(),
            c1.commit_ref.cid().clone(),
        ]
    );
    assert_eq!(
        w_merge.entries.iter().map(|e| e.depth).collect::<Vec<_>>(),
        vec![0, 1, 1, 2]
    );
    assert_eq!(w_merge.telemetry.local_hits, 4);
    assert_eq!(w_merge.telemetry.remote_fetches, 0);
    assert!(w_merge.stopped_parents.is_empty());
    assert!(!w_merge.truncated);
    assert_eq!(net.total_peer_calls(), 0);

    // Bounded walk: max_commits = 0, max_commits = 2, and max_depth = 1.
    let w_zero = block_on_ready(host.walk_commit_history(
        &c4.commit_ref,
        &HistoryWalkOptions::new().with_max_commits(0),
    ))
    .unwrap();
    assert!(w_zero.entries.is_empty());
    assert!(w_zero.truncated);

    let w_cap2 = block_on_ready(host.walk_commit_history(
        &c4.commit_ref,
        &HistoryWalkOptions::new().with_max_commits(2),
    ))
    .unwrap();
    assert_eq!(
        w_cap2.visited_cids(),
        vec![c4.commit_ref.cid().clone(), c2a.commit_ref.cid().clone()]
    );
    assert!(w_cap2.truncated);

    let w_depth1 = block_on_ready(
        host.walk_commit_history(&c4.commit_ref, &HistoryWalkOptions::new().with_max_depth(1)),
    )
    .unwrap();
    assert_eq!(
        w_depth1.visited_cids(),
        vec![
            c4.commit_ref.cid().clone(),
            c2a.commit_ref.cid().clone(),
            c2b.commit_ref.cid().clone(),
        ]
    );
    assert!(w_depth1.truncated);

    // Retire & GC C1, R1, C2a, and R2a locally; C4 and C2b remain pinned.
    let retired = block_on_ready(host.retire_roots(
        &[
            c1.commit_ref.cid().clone(),
            r1.cid().clone(),
            c2a.commit_ref.cid().clone(),
            r2a.cid().clone(),
        ],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert!(retired.deleted_cids.contains(c1.commit_ref.cid()));
    assert!(retired.deleted_cids.contains(c2a.commit_ref.cid()));

    // C4 and C2b BOTH remain CompleteCopy even with C1 and C2a deleted!
    assert_eq!(
        check_completeness(&local_store, c4.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(host.root_completeness(c4.commit_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&local_store, c2b.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );

    // Offline walk from C4: visits C4 and C2b, cleanly reports retired C2a and
    // C1 as UnavailableLocally (0 peer traffic) without marking C4 incomplete!
    net.clear_peer_calls();
    let w_retired =
        block_on_ready(host.walk_commit_history(&c4.commit_ref, &HistoryWalkOptions::new()))
            .unwrap();
    assert_eq!(
        w_retired.visited_cids(),
        vec![c4.commit_ref.cid().clone(), c2b.commit_ref.cid().clone()]
    );
    assert!(!w_retired.truncated);
    assert_eq!(
        w_retired.unavailable_parents(),
        vec![c2a.commit_ref.cid(), c1.commit_ref.cid()]
    );
    assert_eq!(net.total_peer_calls(), 0);

    // Remote-assisted walk from C2b recovers C1 from archive_peer!
    let w_remote = block_on_ready(host.walk_commit_history(
        &c2b.commit_ref,
        &HistoryWalkOptions::new().with_allow_remote_fetch(true),
    ))
    .unwrap();
    assert_eq!(
        w_remote.visited_cids(),
        vec![c2b.commit_ref.cid().clone(), c1.commit_ref.cid().clone()]
    );
    assert_eq!(w_remote.telemetry.local_hits, 1);
    assert_eq!(w_remote.telemetry.remote_fetches, 1);
    assert!(w_remote.stopped_parents.is_empty());
    let _ = archive;
}

// ---------------------------------------------------------------------------
// 3. Synthetic parent cycles, parent key upgrades, & extra_commit_keys
// ---------------------------------------------------------------------------

#[test]
fn walk_commit_history_terminates_on_synthetic_cycles_and_handles_diamond_key_upgrades() {
    let bounds = CommitBounds::DRAFT_DEFAULT;
    let r = ObjectRef::public(Cid::from_draft_sha256(b"data-root"));
    let cid_a = Cid::from_draft_sha256(b"synthetic-commit-a");
    let cid_b = Cid::from_draft_sha256(b"synthetic-commit-b");
    let cid_c = Cid::from_draft_sha256(b"synthetic-commit-c");

    // 3a. Self-loop A -> A terminates in exactly 1 load without truncation.
    let self_loop = Commit::new(
        r.clone(),
        vec![CommitParentRef::bare(cid_a.clone())],
        None,
        "self-loop",
        None,
        &bounds,
    )
    .unwrap();
    let mut loads = 0usize;
    let mut self_loader = FnCommitLoader::new(|_depth, obj_ref: &ObjectRef| {
        loads += 1;
        assert_eq!(obj_ref.cid(), &cid_a);
        Ok(LoadedCommit {
            encrypted: false,
            commit: self_loop.clone(),
        })
    });
    let w_self = block_on_ready(walk_commit_history_with_loader(
        &ObjectRef::public(cid_a.clone()),
        &HistoryWalkOptions::new().with_max_commits(1),
        &mut self_loader,
    ))
    .unwrap();
    assert_eq!(loads, 1);
    assert_eq!(w_self.visited_cids(), vec![cid_a.clone()]);
    assert!(!w_self.truncated);

    // 3b. 3-node synthetic cycle A -> B -> C -> A terminates in exactly 3 loads.
    let commit_a = Commit::new(
        r.clone(),
        vec![CommitParentRef::bare(cid_b.clone())],
        None,
        "A",
        None,
        &bounds,
    )
    .unwrap();
    let commit_b = Commit::new(
        r.clone(),
        vec![CommitParentRef::bare(cid_c.clone())],
        None,
        "B",
        None,
        &bounds,
    )
    .unwrap();
    let commit_c = Commit::new(
        r.clone(),
        vec![CommitParentRef::bare(cid_a.clone())],
        None,
        "C",
        None,
        &bounds,
    )
    .unwrap();
    let mut graph: BTreeMap<Cid, Commit> = BTreeMap::new();
    graph.insert(cid_a.clone(), commit_a);
    graph.insert(cid_b.clone(), commit_b);
    graph.insert(cid_c.clone(), commit_c);

    let mut cycle_loads = 0usize;
    let mut cycle_loader = FnCommitLoader::new(|_depth, obj_ref: &ObjectRef| {
        cycle_loads += 1;
        Ok(LoadedCommit {
            encrypted: false,
            commit: graph.get(obj_ref.cid()).unwrap().clone(),
        })
    });
    let w_cycle = block_on_ready(walk_commit_history_with_loader(
        &ObjectRef::public(cid_a.clone()),
        &HistoryWalkOptions::new(),
        &mut cycle_loader,
    ))
    .unwrap();
    assert_eq!(cycle_loads, 3);
    assert_eq!(w_cycle.visited_cids(), vec![cid_a, cid_b, cid_c]);
    assert!(!w_cycle.truncated);
    assert!(w_cycle.stopped_parents.is_empty());

    // 3c. Real Host encrypted diamond where parent 0 is Bare(C1) (initially
    //     MissingPermission) and parent 1 leads to Keyed(C1, K_C1) -> upgrades
    //     C1 at its minimum discovered depth (1), regardless of parent order,
    //     so max_depth = 1 visits C1 and max_depth = 2 reaches C1's parent C0!
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(HostConfig::new(PeerId::new("diamond-keys")), 30, store);
    let r_priv = write_sample_tree(&host, ObjectEncryption::Keyed, b"priv").root_ref;

    let c0 = block_on_ready(host.commit_edition(
        Vec::new(),
        r_priv.clone(),
        "enc c0 genesis",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c1 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            c0.commit_ref.cid().clone(),
            c0.commit_ref.key().unwrap().clone(),
        )],
        r_priv.clone(),
        "enc c1 with keyed c0",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c2 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            c1.commit_ref.cid().clone(),
            c1.commit_ref.key().unwrap().clone(),
        )],
        r_priv.clone(),
        "enc c2 with keyed c1",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c3_bare_first = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::bare(c1.commit_ref.cid().clone()),
            CommitParentRef::keyed(
                c2.commit_ref.cid().clone(),
                c2.commit_ref.key().unwrap().clone(),
            ),
        ],
        r_priv.clone(),
        "merge bare c1 + keyed c2",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c3_keyed_first = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::keyed(
                c2.commit_ref.cid().clone(),
                c2.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::bare(c1.commit_ref.cid().clone()),
        ],
        r_priv.clone(),
        "merge keyed c2 + bare c1",
        &CommitOptions::new(),
    ))
    .unwrap();

    for c3 in [&c3_bare_first, &c3_keyed_first] {
        // Unlimited depth: C1 is reported at depth 1 (not 2) and C0 at depth 2.
        let w_full =
            block_on_ready(host.walk_commit_history(&c3.commit_ref, &HistoryWalkOptions::new()))
                .unwrap();
        assert_eq!(
            w_full
                .entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect::<Vec<_>>(),
            vec![
                (c3.commit_ref.cid().clone(), 0),
                (c2.commit_ref.cid().clone(), 1),
                (c1.commit_ref.cid().clone(), 1),
                (c0.commit_ref.cid().clone(), 2),
            ]
        );
        assert!(w_full.stopped_parents.is_empty());
        assert!(!w_full.truncated);

        // max_depth = 1: C1 is upgraded at depth 1 and visited (not MissingPermission);
        // C0 (depth 2) is truncated.
        let w_d1 = block_on_ready(
            host.walk_commit_history(&c3.commit_ref, &HistoryWalkOptions::new().with_max_depth(1)),
        )
        .unwrap();
        assert_eq!(
            w_d1.entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect::<Vec<_>>(),
            vec![
                (c3.commit_ref.cid().clone(), 0),
                (c2.commit_ref.cid().clone(), 1),
                (c1.commit_ref.cid().clone(), 1),
            ]
        );
        assert!(w_d1.stopped_parents.is_empty());
        assert!(w_d1.truncated);

        // max_depth = 2: C1's own parent C0 is reachable at depth 2!
        let w_d2 = block_on_ready(
            host.walk_commit_history(&c3.commit_ref, &HistoryWalkOptions::new().with_max_depth(2)),
        )
        .unwrap();
        assert_eq!(
            w_d2.entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect::<Vec<_>>(),
            vec![
                (c3.commit_ref.cid().clone(), 0),
                (c2.commit_ref.cid().clone(), 1),
                (c1.commit_ref.cid().clone(), 1),
                (c0.commit_ref.cid().clone(), 2),
            ]
        );
        assert!(w_d2.stopped_parents.is_empty());
        assert!(!w_d2.truncated);
    }

    // 3d. Bare-only encrypted parent stops with MissingPermission unless
    //     caller supplies extra_commit_keys.
    let c_bare_only = block_on_ready(host.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r_priv,
        "bare link to enc c1",
        &CommitOptions::new(),
    ))
    .unwrap();
    let w_no_key = block_on_ready(
        host.walk_commit_history(&c_bare_only.commit_ref, &HistoryWalkOptions::new()),
    )
    .unwrap();
    assert_eq!(
        w_no_key.visited_cids(),
        vec![c_bare_only.commit_ref.cid().clone()]
    );
    assert_eq!(
        w_no_key.missing_permission_parents(),
        vec![c1.commit_ref.cid()]
    );

    let w_with_extra = block_on_ready(host.walk_commit_history(
        &c_bare_only.commit_ref,
        &HistoryWalkOptions::new().with_extra_commit_key(
            c1.commit_ref.cid().clone(),
            c1.commit_ref.key().unwrap().clone(),
        ),
    ))
    .unwrap();
    assert_eq!(
        w_with_extra.visited_cids(),
        vec![
            c_bare_only.commit_ref.cid().clone(),
            c1.commit_ref.cid().clone(),
            c0.commit_ref.cid().clone(),
        ]
    );
    assert!(w_with_extra.stopped_parents.is_empty());
}

// ---------------------------------------------------------------------------
// 4. Opt-in blind archival HistoryIndex: rolling window, paged chain,
//    blind archival completeness, separation from R/C/E links, & bad remote
// ---------------------------------------------------------------------------

#[test]
fn history_index_rolling_window_and_paged_chain_round_trips_and_blind_archival() {
    let net = TestNet::new();
    let pub_store = Arc::new(MemoryLocalStore::unlimited());
    let pub_id = PeerId::new("publisher");
    let publisher = net.register_host(HostConfig::new(pub_id.clone()), 40, Arc::clone(&pub_store));

    let blind_store = Arc::new(MemoryLocalStore::unlimited());
    let blind_archivist = net.register_host(
        HostConfig::new(PeerId::new("blind-archivist")).with_known_peers([pub_id]),
        41,
        Arc::clone(&blind_store),
    );

    // Create 5 encrypted committed editions E1..E5 (with Alice's key).
    let alice_key = key_from_byte(0xAA);
    let mut envelope_cids = Vec::new();
    let mut commit_cids = Vec::new();
    let mut data_roots = Vec::new();
    let mut prev_commit_cid: Option<Cid> = None;

    for i in 1u8..=5 {
        let tree = write_sample_tree(
            &publisher,
            ObjectEncryption::Keyed,
            format!("edition-payload-{i}").as_bytes(),
        );
        let parents = prev_commit_cid
            .iter()
            .cloned()
            .map(CommitParentRef::bare)
            .collect();
        let published = block_on_ready(publisher.commit_edition(
            parents,
            tree.root_ref.clone(),
            format!("Edition {i}"),
            &CommitOptions::new().with_access_envelope(
                PublishAccessEnvelope::for_draft_recipients([alice_key.clone()]),
            ),
        ))
        .unwrap();
        let env_cid = published.access_envelope.as_ref().unwrap().cid.clone();
        prev_commit_cid = Some(published.commit_ref.cid().clone());
        data_roots.push(tree.root_ref.cid().clone());
        commit_cids.push(published.commit_ref.cid().clone());
        envelope_cids.push(env_cid);
    }

    // Newest-to-oldest order [E5, E4, E3, E2, E1].
    let newest_first: Vec<Cid> = envelope_cids.iter().rev().cloned().collect();

    // 4a. Rolling 3-edition window (prev_index = None).
    net.clear_peer_calls();
    let rolling = block_on_ready(publisher.write_rolling_history_index(
        newest_first.clone(),
        3,
        &HistoryIndexOptions::new().with_verify_entries_local(true),
    ))
    .unwrap();
    assert_eq!(rolling.index.entries(), &newest_first[..3]);
    assert_eq!(rolling.index.prev_index(), None);
    assert_eq!(net.total_peer_calls(), 0);
    assert!(publisher.tracked_roots().is_empty());

    // Verify rolling index is strictly outside R5, C5, E5 visible links!
    for cid in [&data_roots[4], &commit_cids[4], &envelope_cids[4]] {
        let raw = pub_store.get_durable_object(cid).unwrap();
        let env =
            decode_envelope(&raw, &ObjectBounds::DRAFT_DEFAULT, FormatPolicy::AllowDraft).unwrap();
        assert!(!env.links().contains(&rolling.cid));
    }

    // Round-trip rolling index via read_history_index (blind, zero keys).
    let read_rolling = block_on_ready(blind_archivist.read_history_index(&rolling.cid)).unwrap();
    assert_eq!(read_rolling.index, rolling.index);
    assert_eq!(read_rolling.telemetry.remote_fetches, 1);

    // 4b. Bounded paged chain (page_size = 2 over 5 entries -> 3 pages: [E5,E4] -> [E3,E2] -> [E1]).
    let chain = block_on_ready(publisher.write_paged_history_index_chain(
        newest_first.clone(),
        2,
        None,
        &HistoryIndexOptions::new().with_verify_entries_local(true),
    ))
    .unwrap();
    assert_eq!(chain.objects_written, 3);
    assert_eq!(chain.pages.len(), 3);
    assert_eq!(chain.pages[0].cid, chain.head_cid);
    assert_eq!(chain.pages[0].index.entries(), &newest_first[0..2]);
    assert_eq!(chain.pages[0].index.prev_index(), Some(&chain.pages[1].cid));
    assert_eq!(chain.pages[1].index.entries(), &newest_first[2..4]);
    assert_eq!(chain.pages[1].index.prev_index(), Some(&chain.pages[2].cid));
    assert_eq!(chain.pages[2].index.entries(), &newest_first[4..5]);
    assert_eq!(chain.pages[2].index.prev_index(), None);

    // Walk full paged chain locally on publisher -> exact newest-to-oldest round-trip.
    let local_walk = block_on_ready(
        publisher.walk_history_index(&chain.head_cid, &HistoryIndexWalkOptions::new()),
    )
    .unwrap();
    assert_eq!(local_walk.pages.len(), 3);
    assert_eq!(local_walk.entries, newest_first);
    assert_eq!(local_walk.stopped_prev_index, None);
    assert!(!local_walk.truncated);

    // Bounded max_pages = 2 stops cleanly with truncated = true.
    let bounded_walk = block_on_ready(publisher.walk_history_index(
        &chain.head_cid,
        &HistoryIndexWalkOptions::new().with_max_pages(2),
    ))
    .unwrap();
    assert_eq!(bounded_walk.pages.len(), 2);
    assert_eq!(bounded_walk.entries, newest_first[0..4]);
    assert!(bounded_walk.truncated);

    // Blind archival host fetches the entire subtree rooted at chain.head_cid
    // using ONLY bare CIDs and visible links (ZERO decryption keys!).
    let subtree =
        block_on_ready(blind_archivist.fetch_dag_subtree_bytes(&chain.head_cid, None)).unwrap();
    assert!(subtree.complete);
    block_on_ready(blind_store.flush()).unwrap();
    assert_eq!(
        check_completeness(&blind_store, &chain.head_cid),
        CompletenessStatus::CompleteCopy
    );
    // Every single archived edition envelope, commit, and data root is now
    // durably complete on the blind archivist without holding Alice's key!
    for env_cid in &envelope_cids {
        assert_eq!(
            check_completeness(&blind_store, env_cid),
            CompletenessStatus::CompleteCopy
        );
    }

    // Retiring the oldest page H_0 locally cleanly reports stopped_prev_index
    // on offline walk_history_index without invalidating H_2 and H_1.
    block_on_ready(blind_store.delete_object(&chain.pages[2].cid)).unwrap();
    block_on_ready(blind_store.flush()).unwrap();
    let partial_walk = block_on_ready(
        blind_archivist.walk_history_index(&chain.head_cid, &HistoryIndexWalkOptions::new()),
    )
    .unwrap();
    assert_eq!(partial_walk.pages.len(), 2);
    assert_eq!(
        partial_walk.stopped_prev_index,
        Some((
            chain.pages[2].cid.clone(),
            HistoryParentStopReason::UnavailableLocally
        ))
    );
    assert!(!partial_walk.truncated);

    // 4c. Remote writer-fault HistoryIndex (outer-encrypted or link-mismatched)
    //     MUST be rejected BEFORE caching into LocalStore!
    let idx =
        HistoryIndex::rolling_window(vec![envelope_cids[4].clone()], &CommitBounds::DRAFT_DEFAULT)
            .unwrap();
    let bad_enc_key = key_from_byte(0x77);
    let outer_enc_idx = encode_object(
        &idx.required_links(),
        &encode_history_index(&idx),
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 {
            key: &bad_enc_key,
            nonce: [7u8; 16],
        },
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    block_on_ready(pub_store.put_object(outer_enc_idx.cid(), Arc::from(outer_enc_idx.raw_bytes())))
        .unwrap();
    block_on_ready(pub_store.flush()).unwrap();

    let err_enc =
        block_on_ready(blind_archivist.read_history_index(outer_enc_idx.cid())).unwrap_err();
    assert!(matches!(
        err_enc,
        ReadError::Object {
            source: ObjectError::MalformedEncoding { .. },
            ..
        }
    ));
    assert!(!block_on_ready(blind_store.contains_object(outer_enc_idx.cid())).unwrap());

    let bad_links_idx = encode_object(
        &[], // missing required entry link!
        &encode_history_index(&idx),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    block_on_ready(pub_store.put_object(bad_links_idx.cid(), Arc::from(bad_links_idx.raw_bytes())))
        .unwrap();
    block_on_ready(pub_store.flush()).unwrap();

    let err_links =
        block_on_ready(blind_archivist.read_history_index(bad_links_idx.cid())).unwrap_err();
    assert!(matches!(
        err_links,
        ReadError::Object {
            source: ObjectError::LinkMismatch { .. },
            ..
        }
    ));
    assert!(!block_on_ready(blind_store.contains_object(bad_links_idx.cid())).unwrap());

    // Invalid inputs rejected before mutating LocalStore.
    assert!(matches!(
        block_on_ready(publisher.write_rolling_history_index(
            newest_first.clone(),
            0,
            &HistoryIndexOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::MalformedEncoding { .. }))
    ));
    assert!(matches!(
        block_on_ready(publisher.write_paged_history_index_chain(
            newest_first,
            CommitBounds::DRAFT_DEFAULT.max_history_index_entries + 1,
            None,
            &HistoryIndexOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::BoundsExceeded {
            kind: BoundKind::HistoryIndexEntries,
            ..
        }))
    ));
}

// ---------------------------------------------------------------------------
// 5. E_i -> C_i -> R_i composition: fresh random K_Ci, default compression =
//    none, Private Community & Capability-Encrypted Public postures
// ---------------------------------------------------------------------------

#[test]
fn private_and_capability_encrypted_e_c_r_composition_uses_fresh_keys_and_no_compression() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("composer")),
        50,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0x11);
    let bob_key = key_from_byte(0x22);
    let carol_key = key_from_byte(0x33);
    let open_bundle_key = key_from_byte(0x44);

    let r1 = write_sample_tree(&host, ObjectEncryption::Keyed, b"secret-content").root_ref;

    // Two identical encrypted commits over the same R1 MUST mint distinct
    // random K_Ci keys and distinct CIDs, both with compression = none!
    let c1_first = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "same message",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
            bob_key.clone(),
        ])),
    ))
    .unwrap();
    let c1_second = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "same message",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            open_bundle_key.clone(),
        ])),
    ))
    .unwrap();

    assert_ne!(c1_first.commit_ref.key(), c1_second.commit_ref.key());
    assert_ne!(c1_first.commit_ref.cid(), c1_second.commit_ref.cid());

    // Inspect raw wire header of C1: encryption = DRAFT_AEAD_V1, compression = NONE,
    // visible links == [R1], and E1 visible links == [C1].
    let raw_c1 = store.get_durable_object(c1_first.commit_ref.cid()).unwrap();
    let env_c1 = decode_envelope(
        &raw_c1,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(env_c1.links(), &[r1.cid().clone()]);
    let (codec_c1, _) = decode_payload_codec_header(env_c1.payload_section()).unwrap();
    assert_eq!(codec_c1.compression(), CompressionCodec::NONE);
    assert_eq!(codec_c1.encryption(), EncryptionCodec::DRAFT_AEAD_V1);

    let e1_priv_cid = c1_first.access_envelope.as_ref().unwrap().cid.clone();
    let raw_e1 = store.get_durable_object(&e1_priv_cid).unwrap();
    let env_e1 = decode_envelope(
        &raw_e1,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(env_e1.links(), &[c1_first.commit_ref.cid().clone()]);

    // Private Community readers: Alice & Bob succeed, Carol fails with MissingPermission.
    let alice_read = block_on_ready(
        host.read_commit_via_envelope(&e1_priv_cid, &DraftAccessGrantResolver::new(alice_key)),
    )
    .unwrap();
    assert!(alice_read.encrypted);
    assert_eq!(alice_read.commit.data_root(), &r1);
    let alice_root_node =
        block_on_ready(host.read_dag_node(alice_read.commit.data_root())).unwrap();
    assert!(alice_root_node.node.is_branch());

    let bob_read = block_on_ready(
        host.read_commit_via_envelope(&e1_priv_cid, &DraftAccessGrantResolver::new(bob_key)),
    )
    .unwrap();
    assert_eq!(bob_read.commit, alice_read.commit);

    assert!(matches!(
        block_on_ready(
            host.read_commit_via_envelope(&e1_priv_cid, &DraftAccessGrantResolver::new(carol_key))
        ),
        Err(ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        })
    ));

    // Capability-encrypted public living collection: any bundle holder with
    // open_bundle_key unwraps E_bundle -> C1_second -> R1 cleanly.
    let e1_bundle_cid = c1_second.access_envelope.as_ref().unwrap().cid.clone();
    let bundle_read = block_on_ready(host.read_commit_via_envelope(
        &e1_bundle_cid,
        &DraftAccessGrantResolver::new(open_bundle_key),
    ))
    .unwrap();
    assert!(bundle_read.encrypted);
    assert_eq!(bundle_read.commit.data_root(), &r1);
}

// ---------------------------------------------------------------------------
// 6. ADR 0013 History-Withholding Enrollment Guard: safe rewrap, transitive
//    inspection, fail-closed checks, fresh Bare-parent commit, & rejection
// ---------------------------------------------------------------------------

#[test]
fn enrollment_guard_enforces_safe_rewrap_transitive_withholding_rejection_and_fresh_commit() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("steward"))
            .with_replication(ReplicationConfig::new().with_auto_track_published_roots(true)),
        60,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0xA0);
    let bob_key = key_from_byte(0xB0);
    let carol_key = key_from_byte(0xC0);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());
    let carol_resolver = DraftAccessGrantResolver::new(carol_key.clone());

    // Build 3-commit encrypted history:
    //   C1 (genesis, R1)
    //   C2 (parents = [Keyed(C1, K_C1)], R2)
    //   C3 (parents = [Keyed(C2, K_C2)], R3) wrapped in E3 for [Alice]
    let r1 = write_sample_tree(&host, ObjectEncryption::Keyed, b"r1").root_ref;
    let c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "c1 genesis",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
        ])),
    ))
    .unwrap();
    let e1_cid = c1.access_envelope.as_ref().unwrap().cid.clone();

    let r2 = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["a"], b"r2"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;
    let c2 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            c1.commit_ref.cid().clone(),
            c1.commit_ref.key().unwrap().clone(),
        )],
        r2.clone(),
        "c2 keyed parent c1",
        &CommitOptions::new(),
    ))
    .unwrap();

    let r3 = block_on_ready(host.edit_dag_node(
        &r2,
        DagNodeEdit::set_leaf(["a"], b"r3"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;
    let c3 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            c2.commit_ref.cid().clone(),
            c2.commit_ref.key().unwrap().clone(),
        )],
        r3.clone(),
        "c3 keyed parent c2",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
        ])),
    ))
    .unwrap();
    let e3_cid = c3.access_envelope.as_ref().unwrap().cid.clone();

    // 6a. Safe membership-only rewrap on genesis commit C1 (zero keyed parents)
    //     succeeds under strict default withhold_all_reject!
    let rewrap_c1 = block_on_ready(host.enroll_commit_readers_via_envelope(
        &e1_cid,
        &alice_resolver,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), bob_key.clone()]),
        &EnrollmentOptions::default(),
    ))
    .unwrap();
    assert!(rewrap_c1.is_rewrapped());
    assert_eq!(rewrap_c1.objects_written(), 1);
    assert_eq!(rewrap_c1.commit_ref().cid(), c1.commit_ref.cid());
    assert_eq!(rewrap_c1.commit().data_root(), &r1);
    let bob_reads_c1 = block_on_ready(host.read_commit_via_envelope(
        rewrap_c1.target_cid(),
        &DraftAccessGrantResolver::new(bob_key),
    ))
    .unwrap();
    assert_eq!(bob_reads_c1.cid, *c1.commit_ref.cid());

    // 6b. Strict withhold_all_reject on C3 (which carries Keyed(C2)) MUST
    //     reject without touching LocalStore!
    let usage_before = store.usage_snapshot();
    let err_reject = block_on_ready(host.enroll_commit_readers_via_envelope(
        &e3_cid,
        &alice_resolver,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::default(),
    ))
    .unwrap_err();
    assert_eq!(
        err_reject,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: c3.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: vec![c2.commit_ref.cid().clone()],
            unverified_keyed_ancestors: Vec::new(),
        }
    );
    assert_eq!(store.usage_snapshot(), usage_before);

    // 6c. Transitive leak detection: authorizing ONLY C2 (omitting C1!) MUST
    //     still reject because C2 embeds Keyed(C1, K_C1)!
    let err_transitive = block_on_ready(host.enroll_commit_readers(
        &c3.commit_ref,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
            [c2.commit_ref.cid().clone()],
            UnauthorizedHistoryAction::Reject,
        )),
    ))
    .unwrap_err();
    assert_eq!(
        err_transitive,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: c3.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: vec![c1.commit_ref.cid().clone()],
            unverified_keyed_ancestors: Vec::new(),
        }
    );
    assert_eq!(store.usage_snapshot(), usage_before);

    // 6d. Authorizing BOTH C2 and C1 allows safe membership-only rewrap E3 -> E3'!
    let rewrap_c3_authorized = block_on_ready(host.enroll_commit_readers(
        &c3.commit_ref,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
            [c2.commit_ref.cid().clone(), c1.commit_ref.cid().clone()],
            UnauthorizedHistoryAction::Reject,
        )),
    ))
    .unwrap();
    assert!(rewrap_c3_authorized.is_rewrapped());
    assert_eq!(rewrap_c3_authorized.objects_written(), 1);
    assert_eq!(rewrap_c3_authorized.commit_ref().cid(), c3.commit_ref.cid());
    // Carol can now walk C3 -> C2 -> C1 via E3'!
    let carol_full_walk = block_on_ready(host.walk_commit_history_via_envelope(
        rewrap_c3_authorized.target_cid(),
        &carol_resolver,
        &HistoryWalkOptions::new(),
    ))
    .unwrap();
    assert_eq!(
        carol_full_walk.visited_cids(),
        vec![
            c3.commit_ref.cid().clone(),
            c2.commit_ref.cid().clone(),
            c1.commit_ref.cid().clone(),
        ]
    );

    // 6e. Fail-closed on max_ancestors_checked ceiling!
    let err_cap = block_on_ready(
        host.enroll_commit_readers(
            &c3.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                [c2.commit_ref.cid().clone(), c1.commit_ref.cid().clone()],
                UnauthorizedHistoryAction::Reject,
            ))
            .with_max_ancestors_checked(1),
        ),
    )
    .unwrap_err();
    assert_eq!(
        err_cap,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: c3.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: Vec::new(),
            unverified_keyed_ancestors: vec![c1.commit_ref.cid().clone()],
        }
    );

    // 6f. History-withholding fresh Bare-parent commit (AuthorBareParentCommit):
    //     authors C4 over UNCHANGED R3 with parents = [Bare(C3)] and fresh K_C4,
    //     wrapped in E4 for [Alice, Carol]!
    let fresh = block_on_ready(
        host.enroll_commit_readers_via_envelope(
            &e3_cid,
            &alice_resolver,
            PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_all_author_bare_parent(
                Some(1_735_001_000),
                "Enroll Carol without pre-join history",
                Some(CommitAuthor::advisory_label("Steward Alice").unwrap()),
            ))
            .with_local_tip_key(b"private-col"),
        ),
    )
    .unwrap();
    assert!(fresh.is_fresh_commit());
    assert_eq!(fresh.objects_written(), 2); // Only C4 + E4; ZERO data objects!
    let EnrollmentOutcome::FreshBareParentCommit {
        previous_commit_cid,
        published: c4,
    } = fresh
    else {
        unreachable!();
    };
    assert_eq!(previous_commit_cid, *c3.commit_ref.cid());
    assert_eq!(c4.commit.data_root(), &r3); // R3 CID unchanged!
    assert_eq!(
        c4.commit.parents(),
        &[CommitParentRef::bare(c3.commit_ref.cid().clone())]
    );
    assert_ne!(c4.commit_ref.key(), c3.commit_ref.key()); // Fresh random K_C4!
    let e4_cid = c4.access_envelope.as_ref().unwrap().cid.clone();

    // Carol reads C4 and R3 via E4, but walking history stops at C3 with
    // MissingPermission (cannot access C3, C2, or C1)!
    let carol_walk_c4 = block_on_ready(host.walk_commit_history_via_envelope(
        &e4_cid,
        &carol_resolver,
        &HistoryWalkOptions::new(),
    ))
    .unwrap();
    assert_eq!(
        carol_walk_c4.visited_cids(),
        vec![c4.commit_ref.cid().clone()]
    );
    assert_eq!(
        carol_walk_c4.missing_permission_parents(),
        vec![c3.commit_ref.cid()]
    );
    assert!(
        block_on_ready(host.read_dag_node(carol_walk_c4.entries[0].commit.data_root())).is_ok()
    );

    // Alice (holding K_C3 from E3) walks C4 -> C3 -> C2 -> C1 seamlessly!
    let alice_walk_c4 = block_on_ready(host.walk_commit_history_via_envelope(
        &e4_cid,
        &alice_resolver,
        &HistoryWalkOptions::new().with_extra_commit_key(
            c3.commit_ref.cid().clone(),
            c3.commit_ref.key().unwrap().clone(),
        ),
    ))
    .unwrap();
    assert_eq!(
        alice_walk_c4.visited_cids(),
        vec![
            c4.commit_ref.cid().clone(),
            c3.commit_ref.cid().clone(),
            c2.commit_ref.cid().clone(),
            c1.commit_ref.cid().clone(),
        ]
    );

    // Subsequent enrollment on C4 (whose parent is Bare(C3)) now allows a
    // safe 1-object membership-only rewrap E4 -> E4'!
    let rewrap_c4 = block_on_ready(host.enroll_commit_readers_via_envelope(
        &e4_cid,
        &alice_resolver,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::default(),
    ))
    .unwrap();
    assert!(rewrap_c4.is_rewrapped());
    assert_eq!(rewrap_c4.objects_written(), 1);
    assert_eq!(rewrap_c4.commit_ref().cid(), c4.commit_ref.cid());

    // 6g. Retire C2 locally: authorized_ancestors = {C2} MUST fail closed
    //     (unverified_keyed_ancestors = [C2]), whereas GrantAllReachableKeyedHistory
    //     still succeeds on a shard host!
    block_on_ready(host.retire_roots(
        &[c2.commit_ref.cid().clone()],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    let err_unverified = block_on_ready(host.enroll_commit_readers(
        &c3.commit_ref,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
            [c2.commit_ref.cid().clone(), c1.commit_ref.cid().clone()],
            UnauthorizedHistoryAction::Reject,
        )),
    ))
    .unwrap_err();
    assert_eq!(
        err_unverified,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: c3.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: Vec::new(),
            unverified_keyed_ancestors: vec![c2.commit_ref.cid().clone()],
        }
    );

    let rewrap_grant_all = block_on_ready(host.enroll_commit_readers(
        &c3.commit_ref,
        PublishAccessEnvelope::for_draft_recipients([alice_key, carol_key]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history()),
    ))
    .unwrap();
    assert!(rewrap_grant_all.is_rewrapped());

    // Zero peer traffic and zero automatic OP_LIST_ROOTS advertisements!
    assert_eq!(net.total_peer_calls(), 0);
    assert!(host.tracked_roots().is_empty());
}

// ---------------------------------------------------------------------------
// 7. Eager revocation: Bare parents only, zero retired keys, & clean GC
// ---------------------------------------------------------------------------

#[test]
fn eager_revocation_enforces_bare_parents_and_retires_old_editions_cleanly() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("oak-steward")),
        70,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0xE1);
    let bob_key = key_from_byte(0xE2);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());
    let bob_resolver = DraftAccessGrantResolver::new(bob_key.clone());

    let tree1 = write_sample_tree(&host, ObjectEncryption::Keyed, b"sensitive-doc");
    let c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        tree1.root_ref.clone(),
        "initial with Alice & Bob",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
            bob_key,
        ])),
    ))
    .unwrap();
    let e1_cid = c1.access_envelope.as_ref().unwrap().cid.clone();

    // Eagerly re-encrypt both leaves into a fresh R2 under fresh random keys.
    let reenc_edit = block_on_ready(host.edit_dag_nodes(
        &tree1.root_ref,
        vec![
            DagNodeEdit::set_leaf(["a"], b"sensitive-doc"),
            DagNodeEdit::set_leaf(["q"], b"shared-leaf-q"),
        ],
        &EditOptions::new().with_reencrypt_unchanged(true),
    ))
    .unwrap();
    let r2 = reenc_edit.root_ref.clone();
    assert_ne!(r2.cid(), tree1.root_ref.cid());

    // Attempting write_commit with a Keyed parent under eager_revocation = true
    // MUST be rejected before touching LocalStore!
    let bad_eager = Commit::new(
        r2.clone(),
        vec![CommitParentRef::keyed(
            c1.commit_ref.cid().clone(),
            c1.commit_ref.key().unwrap().clone(),
        )],
        None,
        "accidentally leaked retired key",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    assert!(matches!(
        block_on_ready(
            host.write_commit(
                bad_eager,
                &CommitOptions::new()
                    .with_eager_revocation(true)
                    .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                        alice_key.clone()
                    ])),
            )
        ),
        Err(PublishError::Object(ObjectError::MalformedEncoding { .. }))
    ));

    // Proper eager revocation via commit_eager_revocation writes Bare(C1) only!
    let c2 = block_on_ready(
        host.commit_eager_revocation(
            [c1.commit_ref.cid().clone()],
            r2.clone(),
            None,
            "Eagerly revoke Bob",
            None,
            &CommitOptions::new()
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    let e2_cid = c2.access_envelope.as_ref().unwrap().cid.clone();
    assert_eq!(
        c2.commit.parents(),
        &[CommitParentRef::bare(c1.commit_ref.cid().clone())]
    );
    assert!(!c2.commit.has_keyed_parents());
    assert_ne!(c2.commit_ref.key(), c1.commit_ref.key());

    // Unpin and GC retired E1, C1, and R1!
    let retired = block_on_ready(host.retire_roots(
        &[
            e1_cid.clone(),
            c1.commit_ref.cid().clone(),
            tree1.root_ref.cid().clone(),
        ],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert!(retired.deleted_cids.contains(&e1_cid));
    assert!(retired.deleted_cids.contains(c1.commit_ref.cid()));
    assert!(retired.deleted_cids.contains(tree1.root_ref.cid()));
    assert!(retired.deleted_cids.contains(tree1.leaf_a.cid()));
    assert!(retired.deleted_cids.contains(tree1.leaf_shared.cid()));

    // E2 and C2 remain 100% CompleteCopy!
    assert_eq!(
        check_completeness(&store, &e2_cid),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&store, c2.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );

    // Alice opens E2 -> C2 -> R2 and walks history reporting C1 UnavailableLocally.
    let alice_walk = block_on_ready(host.walk_commit_history_via_envelope(
        &e2_cid,
        &alice_resolver,
        &HistoryWalkOptions::new(),
    ))
    .unwrap();
    assert_eq!(alice_walk.visited_cids(), vec![c2.commit_ref.cid().clone()]);
    assert_eq!(alice_walk.unavailable_parents(), vec![c1.commit_ref.cid()]);
    assert!(block_on_ready(host.read_dag_node(&r2)).is_ok());

    // Revoked Bob gets MissingPermission on E2 and UnavailableLocally on retired E1!
    assert!(matches!(
        block_on_ready(host.read_commit_via_envelope(&e2_cid, &bob_resolver)),
        Err(ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        })
    ));
    assert!(matches!(
        block_on_ready(host.read_commit_via_envelope(&e1_cid, &bob_resolver)),
        Err(ReadError::UnavailableLocally { .. })
    ));
    assert_eq!(net.total_peer_calls(), 0);
}

// ---------------------------------------------------------------------------
// 8. Hard rejections: KeyInPlaintext and keyed-to-plaintext downgrades on
//    data_root, CommitParentRef::Keyed parents, remote reads, & enrollment
// ---------------------------------------------------------------------------

#[test]
fn rejects_keys_in_plaintext_and_confidentiality_downgrades_on_data_root_and_parents() {
    let net = TestNet::new();
    let origin_id = PeerId::new("malicious-origin");
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let _origin = net.register_host(
        HostConfig::new(origin_id.clone()),
        80,
        Arc::clone(&origin_store),
    );

    let reader_store = Arc::new(MemoryLocalStore::unlimited());
    let reader = net.register_host(
        HostConfig::new(PeerId::new("reader"))
            .with_known_peers([origin_id])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        81,
        Arc::clone(&reader_store),
    );

    // Store a plaintext data root and a plaintext commit locally on reader.
    let plain_tree = write_sample_tree(&reader, ObjectEncryption::Public, b"plain-data");
    let plain_c1 = block_on_ready(reader.commit_edition(
        Vec::new(),
        plain_tree.root_ref.clone(),
        "plaintext parent commit",
        &CommitOptions::new(),
    ))
    .unwrap();

    // 8a. KeyInPlaintext: unencrypted Commit carrying a CommitParentRef::Keyed
    //     parent (even with Public data_root!) MUST be rejected on encode,
    //     write, and remote read (without caching)!
    let fake_key = key_from_byte(0x99);
    let commit_with_keyed_parent = Commit::new(
        plain_tree.root_ref.clone(),
        vec![CommitParentRef::keyed(
            Cid::from_draft_sha256(b"some-encrypted-parent"),
            fake_key.clone(),
        )],
        None,
        "keyed parent in plaintext",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    assert_eq!(
        reader.encode_commit(
            &commit_with_keyed_parent,
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        ),
        Err(ObjectError::KeyInPlaintext)
    );
    assert_eq!(
        block_on_ready(reader.write_commit(
            commit_with_keyed_parent.clone(),
            &CommitOptions::new().with_encryption(ObjectEncryption::Public),
        )),
        Err(PublishError::Object(ObjectError::KeyInPlaintext))
    );

    // Craft the raw plaintext object bypassing encode_commit_object and serve from origin.
    let bad_plaintext_commit_obj = encode_object(
        &commit_with_keyed_parent.required_links(),
        &encode_commit(&commit_with_keyed_parent),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    block_on_ready(origin_store.put_object(
        bad_plaintext_commit_obj.cid(),
        Arc::from(bad_plaintext_commit_obj.raw_bytes()),
    ))
    .unwrap();
    block_on_ready(origin_store.flush()).unwrap();

    let remote_kp_err =
        block_on_ready(reader.read_commit(&bad_plaintext_commit_obj.public_ref())).unwrap_err();
    assert!(matches!(
        remote_kp_err,
        ReadError::Object {
            source: ObjectError::KeyInPlaintext,
            ..
        }
    ));
    assert!(!block_on_ready(reader_store.contains_object(bad_plaintext_commit_obj.cid())).unwrap());

    // 8b. Confidentiality downgrade on data_root: ObjectRef::Keyed pointing to
    //     plaintext R1 MUST fail write_commit with ReferenceCodecMismatch!
    let downgraded_data_root =
        ObjectRef::keyed(plain_tree.root_ref.cid().clone(), fake_key.clone());
    assert_eq!(
        block_on_ready(reader.commit_edition(
            Vec::new(),
            downgraded_data_root,
            "downgraded data_root",
            &CommitOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::ReferenceCodecMismatch))
    );

    // 8c. Confidentiality downgrade on CommitParentRef::Keyed pointing to a
    //     locally present plaintext parent commit MUST fail write_commit with
    //     ReferenceCodecMismatch!
    let key_tree = write_sample_tree(&reader, ObjectEncryption::Keyed, b"real-keyed-data");
    let downgraded_parent_commit = Commit::new(
        key_tree.root_ref.clone(),
        vec![CommitParentRef::keyed(
            plain_c1.commit_ref.cid().clone(),
            fake_key.clone(),
        )],
        None,
        "downgraded keyed parent",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    assert_eq!(
        block_on_ready(
            reader.write_commit(downgraded_parent_commit.clone(), &CommitOptions::new(),)
        ),
        Err(PublishError::Object(ObjectError::ReferenceCodecMismatch))
    );

    // 8d. If an encrypted commit carrying a Keyed ref to plaintext plain_c1 is
    //     stored (e.g. received from a hostile writer), BOTH walk_commit_history
    //     and enroll_commit_readers MUST hard-fail with ReferenceCodecMismatch!
    let (downgraded_commit_obj, downgraded_commit_ref) = reader
        .encode_commit(
            &downgraded_parent_commit,
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    block_on_ready(reader.write_objects([downgraded_commit_obj], &[])).unwrap();

    let walk_downgrade_err = block_on_ready(
        reader.walk_commit_history(&downgraded_commit_ref, &HistoryWalkOptions::new()),
    )
    .unwrap_err();
    assert!(matches!(
        walk_downgrade_err,
        ReadError::Object {
            cid,
            source: ObjectError::ReferenceCodecMismatch,
            ..
        } if cid == *plain_c1.commit_ref.cid()
    ));

    let enroll_downgrade_err = block_on_ready(reader.enroll_commit_readers(
        &downgraded_commit_ref,
        PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
        &EnrollmentOptions::default(),
    ))
    .unwrap_err();
    assert_eq!(
        enroll_downgrade_err,
        EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        }
    );

    // GrantAllReachableKeyedHistory MUST NOT bypass confidentiality-downgrade
    // validation on either direct or transitive locally retained keyed parents,
    // and must leave LocalStore (envelopes and pending tips) untouched.
    let usage_before_grant_all = reader_store.usage_snapshot();
    let tips_before_grant_all = block_on_ready(reader.pending_local_commits()).unwrap();
    let grant_all_direct_err = block_on_ready(
        reader.enroll_commit_readers(
            &downgraded_commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_local_tip_key(b"grant-all-direct-downgrade"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        grant_all_direct_err,
        EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        }
    );
    assert_eq!(reader_store.usage_snapshot(), usage_before_grant_all);
    assert_eq!(
        block_on_ready(reader.pending_local_commit(b"grant-all-direct-downgrade")).unwrap(),
        None
    );
    assert_eq!(
        block_on_ready(reader.pending_local_commits()).unwrap(),
        tips_before_grant_all
    );

    // Also test a transitive downgrade: valid outer commit -> Keyed(downgraded_commit) -> Keyed(plain_c1).
    let transitive_outer_commit = Commit::new(
        key_tree.root_ref,
        vec![CommitParentRef::keyed(
            downgraded_commit_ref.cid().clone(),
            downgraded_commit_ref.key().unwrap().clone(),
        )],
        None,
        "outer commit referencing downgraded ancestor",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let (transitive_outer_obj, transitive_outer_ref) = reader
        .encode_commit(
            &transitive_outer_commit,
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    block_on_ready(reader.write_objects([transitive_outer_obj], &[])).unwrap();

    let usage_before_transitive = reader_store.usage_snapshot();
    let grant_all_transitive_err = block_on_ready(
        reader.enroll_commit_readers(
            &transitive_outer_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_local_tip_key(b"grant-all-transitive-downgrade"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        grant_all_transitive_err,
        EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        }
    );
    assert_eq!(reader_store.usage_snapshot(), usage_before_transitive);
    assert_eq!(
        block_on_ready(reader.pending_local_commit(b"grant-all-transitive-downgrade")).unwrap(),
        None
    );
    assert_eq!(
        block_on_ready(reader.pending_local_commits()).unwrap(),
        tips_before_grant_all
    );

    // 8e. Confidentiality downgrade on AccessEnvelope wrapping a Keyed ref to
    //     a plaintext Commit MUST fail read_commit_via_envelope and
    //     enroll_commit_readers_via_envelope with ReferenceCodecMismatch!
    let reader_wrap_key = key_from_byte(0x66);
    let downgraded_commit_cap = ObjectRef::keyed(plain_c1.commit_ref.cid().clone(), fake_key);
    let (bad_env_obj, bad_env) = reader
        .encode_access_envelope(
            &downgraded_commit_cap,
            &PublishAccessEnvelope::for_draft_recipients([reader_wrap_key.clone()]),
        )
        .unwrap();
    block_on_ready(reader.write_objects([bad_env_obj], &[])).unwrap();

    let resolver = DraftAccessGrantResolver::new(reader_wrap_key);
    assert!(matches!(
        block_on_ready(reader.read_commit_via_envelope(&bad_env.cid, &resolver)),
        Err(ReadError::Object {
            source: ObjectError::ReferenceCodecMismatch,
            ..
        })
    ));
    assert_eq!(
        block_on_ready(reader.enroll_commit_readers_via_envelope(
            &bad_env.cid,
            &resolver,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x77)]),
            &EnrollmentOptions::default(),
        )),
        Err(EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        })
    );
}

// ---------------------------------------------------------------------------
// 9. Edge cases: tight-budget metadata rollback, Send futures, conflicting
//    diamond keys, remote downgrade non-caching, and paged chain extension
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// 10. Counting-store enrollment budget regression & suspended-flush concurrent
//     pending-tip reader isolation
// ---------------------------------------------------------------------------

struct CountingGetStore {
    inner: Arc<MemoryLocalStore>,
    get_object_calls: Mutex<Vec<Cid>>,
}

impl CountingGetStore {
    fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            get_object_calls: Mutex::new(Vec::new()),
        }
    }

    fn clear_reads(&self) {
        self.get_object_calls.lock().unwrap().clear();
    }

    fn reads(&self) -> Vec<Cid> {
        self.get_object_calls.lock().unwrap().clone()
    }
}

impl LocalStore for CountingGetStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        self.get_object_calls.lock().unwrap().push(cid.clone());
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
        self.inner.flush()
    }
}

#[test]
fn enrollment_inspection_budget_bounds_mixed_authorized_and_unauthorized_reads() {
    let net = TestNet::new();
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    let counting_store = Arc::new(CountingGetStore::new(Arc::clone(&raw_store)));
    let host = net.host(
        HostConfig::new(PeerId::new("budget-steward")),
        95,
        Arc::clone(&counting_store),
    );

    let r_keyed = write_sample_tree(&host, ObjectEncryption::Keyed, b"budget-data").root_ref;
    let g_auth = block_on_ready(host.commit_edition(
        Vec::new(),
        r_keyed.clone(),
        "g_auth",
        &CommitOptions::new(),
    ))
    .unwrap();
    let g_unauth = block_on_ready(host.commit_edition(
        Vec::new(),
        r_keyed.clone(),
        "g_unauth",
        &CommitOptions::new(),
    ))
    .unwrap();
    let p_unauth_1 = block_on_ready(host.commit_edition(
        Vec::new(),
        r_keyed.clone(),
        "p_unauth_1",
        &CommitOptions::new(),
    ))
    .unwrap();
    let p_unauth_2 = block_on_ready(host.commit_edition(
        Vec::new(),
        r_keyed.clone(),
        "p_unauth_2",
        &CommitOptions::new(),
    ))
    .unwrap();
    let p_auth = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::keyed(
                g_auth.commit_ref.cid().clone(),
                g_auth.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::keyed(
                g_unauth.commit_ref.cid().clone(),
                g_unauth.commit_ref.key().unwrap().clone(),
            ),
        ],
        r_keyed.clone(),
        "p_auth",
        &CommitOptions::new(),
    ))
    .unwrap();
    let tip = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::keyed(
                p_unauth_1.commit_ref.cid().clone(),
                p_unauth_1.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::keyed(
                p_auth.commit_ref.cid().clone(),
                p_auth.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::keyed(
                p_unauth_2.commit_ref.cid().clone(),
                p_unauth_2.commit_ref.key().unwrap().clone(),
            ),
        ],
        r_keyed.clone(),
        "mixed tip",
        &CommitOptions::new(),
    ))
    .unwrap();

    let allowed = [
        p_auth.commit_ref.cid().clone(),
        g_auth.commit_ref.cid().clone(),
    ];
    let ancestor_reads = |reads: &[Cid]| -> Vec<Cid> {
        reads
            .iter()
            .filter(|cid| *cid != tip.commit_ref.cid() && *cid != r_keyed.cid())
            .cloned()
            .collect()
    };

    // 10a. max_ancestors_checked = 0: zero ancestor reads, even for unauthorized
    //      direct parents; all direct parents classified without storage lookups.
    counting_store.clear_reads();
    let err_zero = block_on_ready(
        host.enroll_commit_readers(
            &tip.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0xAA)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                allowed.clone(),
                UnauthorizedHistoryAction::Reject,
            ))
            .with_max_ancestors_checked(0),
        ),
    )
    .unwrap_err();
    let mut expected_unauth_direct = vec![
        p_unauth_1.commit_ref.cid().clone(),
        p_unauth_2.commit_ref.cid().clone(),
    ];
    expected_unauth_direct.sort();
    assert_eq!(
        err_zero,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: tip.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: expected_unauth_direct.clone(),
            unverified_keyed_ancestors: vec![p_auth.commit_ref.cid().clone()],
        }
    );
    assert!(ancestor_reads(&counting_store.reads()).is_empty());

    // 10b. max_ancestors_checked = 0 with AuthorBareParentCommit: fails closed
    //      into authoring a fresh Bare-parent commit with zero ancestor reads.
    counting_store.clear_reads();
    let fresh_zero = block_on_ready(
        host.enroll_commit_readers(
            &tip.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0xAA)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                allowed.clone(),
                UnauthorizedHistoryAction::AuthorBareParentCommit {
                    committed_at: None,
                    message: "budget-zero bare-parent enroll".to_owned(),
                    author: None,
                },
            ))
            .with_max_ancestors_checked(0)
            .with_record_local_tip(false),
        ),
    )
    .unwrap();
    assert!(fresh_zero.is_fresh_commit());
    assert!(ancestor_reads(&counting_store.reads()).is_empty());

    // 10c. max_ancestors_checked = 1: inspects strictly 1 ancestor (p_unauth_1)
    //      and classifies p_auth + p_unauth_2 without further storage reads.
    counting_store.clear_reads();
    let err_one = block_on_ready(
        host.enroll_commit_readers(
            &tip.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0xAA)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                allowed.clone(),
                UnauthorizedHistoryAction::Reject,
            ))
            .with_max_ancestors_checked(1),
        ),
    )
    .unwrap_err();
    assert_eq!(
        err_one,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: tip.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: expected_unauth_direct,
            unverified_keyed_ancestors: vec![p_auth.commit_ref.cid().clone()],
        }
    );
    assert_eq!(
        ancestor_reads(&counting_store.reads()),
        vec![p_unauth_1.commit_ref.cid().clone()]
    );

    // 10d. max_ancestors_checked = 2: inspects strictly 2 ancestors (p_unauth_1
    //      and p_auth), enqueues p_auth's grandparents, then stops before
    //      reading p_unauth_2, g_auth, or g_unauth.
    counting_store.clear_reads();
    let err_two = block_on_ready(
        host.enroll_commit_readers(
            &tip.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0xAA)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                allowed,
                UnauthorizedHistoryAction::Reject,
            ))
            .with_max_ancestors_checked(2),
        ),
    )
    .unwrap_err();
    let mut expected_unauth_two = vec![
        p_unauth_1.commit_ref.cid().clone(),
        p_unauth_2.commit_ref.cid().clone(),
        g_unauth.commit_ref.cid().clone(),
    ];
    expected_unauth_two.sort();
    assert_eq!(
        err_two,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: tip.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: expected_unauth_two,
            unverified_keyed_ancestors: vec![g_auth.commit_ref.cid().clone()],
        }
    );
    assert_eq!(
        ancestor_reads(&counting_store.reads()),
        vec![
            p_unauth_1.commit_ref.cid().clone(),
            p_auth.commit_ref.cid().clone(),
        ]
    );
}

struct SuspendedFlushState {
    suspend_next: bool,
    in_flight: bool,
    outcome: Option<Result<(), LocalStoreError>>,
    waker: Option<Waker>,
}

struct SuspendedFlushStore {
    inner: Arc<MemoryLocalStore>,
    flush_state: Arc<Mutex<SuspendedFlushState>>,
}

impl SuspendedFlushStore {
    fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            flush_state: Arc::new(Mutex::new(SuspendedFlushState {
                suspend_next: false,
                in_flight: false,
                outcome: None,
                waker: None,
            })),
        }
    }

    fn suspend_next_flush(&self) {
        let mut st = self.flush_state.lock().unwrap();
        st.suspend_next = true;
        st.in_flight = false;
        st.outcome = None;
        st.waker = None;
    }

    fn is_flush_suspended(&self) -> bool {
        self.flush_state.lock().unwrap().in_flight
    }

    fn complete_suspended_flush(&self, outcome: Result<(), LocalStoreError>) {
        let waker = {
            let mut st = self.flush_state.lock().unwrap();
            assert!(st.in_flight, "expected a suspended flush to complete");
            st.outcome = Some(outcome);
            st.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

struct SuspendedFlushFuture {
    inner: Arc<MemoryLocalStore>,
    state: Arc<Mutex<SuspendedFlushState>>,
}

impl Future for SuspendedFlushFuture {
    type Output = Result<(), LocalStoreError>;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let outcome = {
            let mut st = self.state.lock().unwrap();
            if let Some(outcome) = st.outcome.take() {
                st.in_flight = false;
                Some(outcome)
            } else {
                st.waker = Some(cx.waker().clone());
                None
            }
        };
        match outcome {
            None => Poll::Pending,
            Some(Err(err)) => Poll::Ready(Err(err)),
            Some(Ok(())) => {
                let mut flush_fut = pin!(self.inner.flush());
                flush_fut.as_mut().poll(cx)
            }
        }
    }
}

impl LocalStore for SuspendedFlushStore {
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
        let should_suspend = {
            let mut st = self.flush_state.lock().unwrap();
            if st.suspend_next {
                st.suspend_next = false;
                st.in_flight = true;
                true
            } else {
                false
            }
        };
        if should_suspend {
            Box::pin(SuspendedFlushFuture {
                inner: Arc::clone(&self.inner),
                state: Arc::clone(&self.flush_state),
            })
        } else {
            self.inner.flush()
        }
    }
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

#[test]
fn grant_all_enrollment_fails_closed_on_budget_exhaustion_for_direct_and_transitive_downgrades() {
    let net = TestNet::new();
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    let counting_store = Arc::new(CountingGetStore::new(Arc::clone(&raw_store)));
    let host = net.host(
        HostConfig::new(PeerId::new("grant-all-budget")),
        96,
        Arc::clone(&counting_store),
    );

    let pub_tree = write_sample_tree(&host, ObjectEncryption::Public, b"pub-budget");
    let key_tree = write_sample_tree(&host, ObjectEncryption::Keyed, b"key-budget");
    let plain_c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        pub_tree.root_ref,
        "plaintext parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();

    // Direct downgrade: encrypted commit referencing plaintext plain_c1 as Keyed.
    let direct_downgrade_commit = Commit::new(
        key_tree.root_ref.clone(),
        vec![CommitParentRef::keyed(
            plain_c1.commit_ref.cid().clone(),
            key_from_byte(0x44),
        )],
        None,
        "direct downgrade",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let (direct_obj, direct_ref) = host
        .encode_commit(
            &direct_downgrade_commit,
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    block_on_ready(host.write_objects([direct_obj], &[])).unwrap();

    // Transitive downgrade: valid encrypted outer commit -> Keyed(direct_ref) -> Keyed(plain_c1).
    let transitive_commit = Commit::new(
        key_tree.root_ref.clone(),
        vec![CommitParentRef::keyed(
            direct_ref.cid().clone(),
            direct_ref.key().unwrap().clone(),
        )],
        None,
        "transitive downgrade",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let (transitive_obj, transitive_ref) = host
        .encode_commit(
            &transitive_commit,
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    block_on_ready(host.write_objects([transitive_obj], &[])).unwrap();

    let ancestor_reads = |reads: &[Cid], tip: &Cid| -> Vec<Cid> {
        reads
            .iter()
            .filter(|cid| *cid != tip && *cid != key_tree.root_ref.cid())
            .cloned()
            .collect()
    };

    let usage_before = raw_store.usage_snapshot();
    let tips_before = block_on_ready(host.pending_local_commits()).unwrap();

    // Direct downgrade with max_ancestors_checked = 0: must fail closed with
    // zero ancestor lookups and write no envelope or pending tip.
    counting_store.clear_reads();
    let direct_zero_err = block_on_ready(
        host.enroll_commit_readers(
            &direct_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(0)
                .with_local_tip_key(b"grant-all-direct-zero"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        direct_zero_err,
        EnrollmentError::InspectionLimitExceeded {
            commit_cid: direct_ref.cid().clone(),
            max_ancestors_checked: 0,
            unchecked_keyed_ancestors: vec![plain_c1.commit_ref.cid().clone()],
        }
    );
    assert!(ancestor_reads(&counting_store.reads(), direct_ref.cid()).is_empty());
    assert_eq!(raw_store.usage_snapshot(), usage_before);
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"grant-all-direct-zero")).unwrap(),
        None
    );
    assert_eq!(
        block_on_ready(host.pending_local_commits()).unwrap(),
        tips_before
    );

    // Transitive downgrade with max_ancestors_checked = 0: zero ancestor reads,
    // fails closed before rewrapping.
    counting_store.clear_reads();
    let trans_zero_err = block_on_ready(
        host.enroll_commit_readers(
            &transitive_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(0)
                .with_local_tip_key(b"grant-all-trans-zero"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        trans_zero_err,
        EnrollmentError::InspectionLimitExceeded {
            commit_cid: transitive_ref.cid().clone(),
            max_ancestors_checked: 0,
            unchecked_keyed_ancestors: vec![direct_ref.cid().clone()],
        }
    );
    assert!(ancestor_reads(&counting_store.reads(), transitive_ref.cid()).is_empty());
    assert_eq!(raw_store.usage_snapshot(), usage_before);
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"grant-all-trans-zero")).unwrap(),
        None
    );

    // Transitive downgrade with insufficient budget max_ancestors_checked = 1:
    // reads strictly direct_ref (1 lookup), skips plain_c1, and fails closed.
    counting_store.clear_reads();
    let trans_one_err = block_on_ready(
        host.enroll_commit_readers(
            &transitive_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(1)
                .with_local_tip_key(b"grant-all-trans-one"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        trans_one_err,
        EnrollmentError::InspectionLimitExceeded {
            commit_cid: transitive_ref.cid().clone(),
            max_ancestors_checked: 1,
            unchecked_keyed_ancestors: vec![plain_c1.commit_ref.cid().clone()],
        }
    );
    assert_eq!(
        ancestor_reads(&counting_store.reads(), transitive_ref.cid()),
        vec![direct_ref.cid().clone()]
    );
    assert_eq!(raw_store.usage_snapshot(), usage_before);
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"grant-all-trans-one")).unwrap(),
        None
    );

    // Sufficient budget (2): inspects both ancestors and catches the downgrade.
    counting_store.clear_reads();
    let trans_two_err = block_on_ready(
        host.enroll_commit_readers(
            &transitive_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(2)
                .with_local_tip_key(b"grant-all-trans-two"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        trans_two_err,
        EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        }
    );
    assert_eq!(
        ancestor_reads(&counting_store.reads(), transitive_ref.cid()),
        vec![direct_ref.cid().clone(), plain_c1.commit_ref.cid().clone()]
    );
    assert_eq!(raw_store.usage_snapshot(), usage_before);
    assert_eq!(
        block_on_ready(host.pending_local_commits()).unwrap(),
        tips_before
    );

    // Distinguish genuinely unavailable retired history from budget exhaustion:
    // grant-all still allows rewrap once the retired parent is confirmed
    // UnavailableLocally, but fails closed if budget prevents checking it or a
    // sibling parent.
    let retired_parent = block_on_ready(host.commit_edition(
        Vec::new(),
        key_tree.root_ref.clone(),
        "retired parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();
    let valid_parent = block_on_ready(host.commit_edition(
        Vec::new(),
        key_tree.root_ref.clone(),
        "valid parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();
    let tip_retired_only = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            retired_parent.commit_ref.cid().clone(),
            retired_parent.commit_ref.key().unwrap().clone(),
        )],
        key_tree.root_ref.clone(),
        "tip with retired parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();
    let tip_retired_and_valid = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::keyed(
                retired_parent.commit_ref.cid().clone(),
                retired_parent.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::keyed(
                valid_parent.commit_ref.cid().clone(),
                valid_parent.commit_ref.key().unwrap().clone(),
            ),
        ],
        key_tree.root_ref.clone(),
        "tip with retired + valid parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();
    block_on_ready(host.retire_roots(
        &[retired_parent.commit_ref.cid().clone()],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();

    let usage_after_retire = raw_store.usage_snapshot();
    counting_store.clear_reads();
    let mixed_budget_err = block_on_ready(
        host.enroll_commit_readers(
            &tip_retired_and_valid.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x56)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(1)
                .with_local_tip_key(b"grant-all-mixed-budget"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        mixed_budget_err,
        EnrollmentError::InspectionLimitExceeded {
            commit_cid: tip_retired_and_valid.commit_ref.cid().clone(),
            max_ancestors_checked: 1,
            unchecked_keyed_ancestors: vec![valid_parent.commit_ref.cid().clone()],
        }
    );
    assert_eq!(
        ancestor_reads(
            &counting_store.reads(),
            tip_retired_and_valid.commit_ref.cid()
        ),
        vec![retired_parent.commit_ref.cid().clone()]
    );
    assert_eq!(raw_store.usage_snapshot(), usage_after_retire);
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"grant-all-mixed-budget")).unwrap(),
        None
    );

    // Budget = 1 on tip_retired_only confirms retired_parent is UnavailableLocally
    // and permits membership-only rewrap!
    counting_store.clear_reads();
    let rewrapped = block_on_ready(
        host.enroll_commit_readers(
            &tip_retired_only.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x56)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(1)
                .with_record_local_tip(false),
        ),
    )
    .unwrap();
    assert!(rewrapped.is_rewrapped());
    assert_eq!(
        ancestor_reads(&counting_store.reads(), tip_retired_only.commit_ref.cid()),
        vec![retired_parent.commit_ref.cid().clone()]
    );
}

#[test]
fn walk_commit_history_propagates_delayed_key_minimum_depth_through_verified_ancestors() {
    let net = TestNet::new();
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    let counting_store = Arc::new(CountingGetStore::new(Arc::clone(&raw_store)));
    let host = net.host(
        HostConfig::new(PeerId::new("delayed-key-prop")),
        97,
        Arc::clone(&counting_store),
    );
    let r_priv = write_sample_tree(&host, ObjectEncryption::Keyed, b"delayed-prop").root_ref;
    let commit_opts = CommitOptions::new().with_record_local_tip(false);

    let keyed_parent = |published: &collective_host::PublishedCommit| {
        CommitParentRef::keyed(
            published.commit_ref.cid().clone(),
            published.commit_ref.key().unwrap().clone(),
        )
    };

    // Build both variants of the delayed-key graph:
    //   T -> [Bare(A), Keyed(B)], B -> C, C -> [X, Y] or [Y, X],
    //   Y -> A, A -> X, X -> Z (and optionally Z -> W for depth-4 truncation).
    for with_depth_four_parent in [false, true] {
        let w = if with_depth_four_parent {
            Some(
                block_on_ready(host.commit_edition(
                    Vec::new(),
                    r_priv.clone(),
                    "W genesis",
                    &commit_opts,
                ))
                .unwrap(),
            )
        } else {
            None
        };
        let z_parents = w.iter().map(keyed_parent).collect::<Vec<_>>();
        let z = block_on_ready(host.commit_edition(
            z_parents,
            r_priv.clone(),
            if with_depth_four_parent {
                "Z with parent W"
            } else {
                "Z genesis"
            },
            &commit_opts,
        ))
        .unwrap();
        let x = block_on_ready(host.commit_edition(
            vec![keyed_parent(&z)],
            r_priv.clone(),
            "X -> Z",
            &commit_opts,
        ))
        .unwrap();
        let a = block_on_ready(host.commit_edition(
            vec![keyed_parent(&x)],
            r_priv.clone(),
            "A -> X",
            &commit_opts,
        ))
        .unwrap();
        let y = block_on_ready(host.commit_edition(
            vec![keyed_parent(&a)],
            r_priv.clone(),
            "Y -> A",
            &commit_opts,
        ))
        .unwrap();
        let c_xy = block_on_ready(host.commit_edition(
            vec![keyed_parent(&x), keyed_parent(&y)],
            r_priv.clone(),
            "C -> [X, Y]",
            &commit_opts,
        ))
        .unwrap();
        let c_yx = block_on_ready(host.commit_edition(
            vec![keyed_parent(&y), keyed_parent(&x)],
            r_priv.clone(),
            "C -> [Y, X]",
            &commit_opts,
        ))
        .unwrap();

        for c in [&c_xy, &c_yx] {
            let b = block_on_ready(host.commit_edition(
                vec![keyed_parent(c)],
                r_priv.clone(),
                "B -> C",
                &commit_opts,
            ))
            .unwrap();
            let t = block_on_ready(host.commit_edition(
                vec![
                    CommitParentRef::bare(a.commit_ref.cid().clone()),
                    keyed_parent(&b),
                ],
                r_priv.clone(),
                "T -> [Bare(A), Keyed(B)]",
                &commit_opts,
            ))
            .unwrap();

            let expected_depths = BTreeMap::from([
                (t.commit_ref.cid().clone(), 0),
                (a.commit_ref.cid().clone(), 1),
                (b.commit_ref.cid().clone(), 1),
                (c.commit_ref.cid().clone(), 2),
                (x.commit_ref.cid().clone(), 2),
                (y.commit_ref.cid().clone(), 3),
                (z.commit_ref.cid().clone(), 3),
            ]);

            // max_depth = 3: X MUST be lowered to depth 2 and Z MUST be visited
            // at depth 3 in both parent orders, without loading X twice!
            counting_store.clear_reads();
            let walk_d3 =
                block_on_ready(host.walk_commit_history(
                    &t.commit_ref,
                    &HistoryWalkOptions::new().with_max_depth(3),
                ))
                .unwrap();
            let actual_depths: BTreeMap<Cid, usize> = walk_d3
                .entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect();
            assert_eq!(walk_d3.entries.len(), 7);
            assert_eq!(actual_depths, expected_depths);
            assert!(walk_d3.stopped_parents.is_empty());
            assert_eq!(walk_d3.truncated, with_depth_four_parent);

            let x_loads = counting_store
                .reads()
                .into_iter()
                .filter(|cid| cid == x.commit_ref.cid())
                .count();
            assert_eq!(x_loads, 1, "verified commit X must never be loaded twice");

            // max_commits = 7 with max_depth = 3: X is not counted twice
            // against max_commits, so all 7 commits including Z are visited.
            let walk_cap7 = block_on_ready(
                host.walk_commit_history(
                    &t.commit_ref,
                    &HistoryWalkOptions::new()
                        .with_max_depth(3)
                        .with_max_commits(7),
                ),
            )
            .unwrap();
            let cap7_depths: BTreeMap<Cid, usize> = walk_cap7
                .entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect();
            assert_eq!(cap7_depths, expected_depths);
            assert_eq!(walk_cap7.truncated, with_depth_four_parent);

            // When Z -> W exists, max_depth = 4 reaches W at depth 4 cleanly.
            if let Some(w_commit) = &w {
                let walk_d4 = block_on_ready(host.walk_commit_history(
                    &t.commit_ref,
                    &HistoryWalkOptions::new().with_max_depth(4),
                ))
                .unwrap();
                let mut expected_d4 = expected_depths.clone();
                expected_d4.insert(w_commit.commit_ref.cid().clone(), 4);
                let actual_d4: BTreeMap<Cid, usize> = walk_d4
                    .entries
                    .iter()
                    .map(|e| (e.cid.clone(), e.depth))
                    .collect();
                assert_eq!(actual_d4, expected_d4);
                assert!(walk_d4.stopped_parents.is_empty());
                assert!(!walk_d4.truncated);
            }
        }

        // With max_commits = 6 on C -> [X, Y], X is still corrected to depth 2
        // while Z stays unvisited and truncated = true.
        if !with_depth_four_parent {
            let b = block_on_ready(host.commit_edition(
                vec![keyed_parent(&c_xy)],
                r_priv.clone(),
                "B -> C_xy cap6",
                &commit_opts,
            ))
            .unwrap();
            let t = block_on_ready(host.commit_edition(
                vec![
                    CommitParentRef::bare(a.commit_ref.cid().clone()),
                    keyed_parent(&b),
                ],
                r_priv.clone(),
                "T cap6",
                &commit_opts,
            ))
            .unwrap();
            let walk_cap6 = block_on_ready(
                host.walk_commit_history(
                    &t.commit_ref,
                    &HistoryWalkOptions::new()
                        .with_max_depth(3)
                        .with_max_commits(6),
                ),
            )
            .unwrap();
            assert_eq!(walk_cap6.entries.len(), 6);
            assert!(
                walk_cap6
                    .entries
                    .iter()
                    .any(|e| e.cid == *x.commit_ref.cid() && e.depth == 2)
            );
            assert!(!walk_cap6.contains_commit(z.commit_ref.cid()));
            assert!(walk_cap6.truncated);
        }
    }
}
