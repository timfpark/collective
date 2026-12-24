use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_host::{
    AccessGrantResolver, Book, BookDraft, CachePolicy, CollectionDraft, DraftAccessGrantResolver,
    Host, HostCapabilities, HostConfig, OP_GET_OBJECT, Page, PeerClientError, PeerOrder,
    PublishAccessEnvelope, PublishError, PublishOptions, ReadPageError, ReadStage, ReadTelemetry,
    RollbackFailure, RollbackOperation,
};
use collective_object::{
    AccessEnvelope, AccessSlot, Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectError,
    ObjectKey, ObjectRef, WriteEncryption, decode_access_envelope_object, encode_object,
};
use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20RngSource, Clock, DurationNs, ManualClock, RngSource,
    SpawnError, TaskAbortHandle, TaskGroup, TaskJoinError, TaskSpawner,
};
use collective_storage::{
    LocalStore, LocalStoreError, MemoryLocalStore, MetadataNamespace, StorageUsage,
};
use collective_transport::{
    BoxChunkStream, Bytes, FaultAction, LoopbackPeerTransport, OperationId, PeerContext,
    PeerHandler, PeerId, PeerTransport, TransportError,
};

// ---------------------------------------------------------------------------
// Deterministic single-threaded contract-double executor (no collective-sim)
// ---------------------------------------------------------------------------

struct ExecTask {
    future: Option<BoxFuture<'static, ()>>,
    queued: bool,
}

struct ExecState {
    next_id: u64,
    tasks: BTreeMap<u64, ExecTask>,
    ready: VecDeque<u64>,
}

#[derive(Clone)]
struct TestSpawner {
    state: Arc<Mutex<ExecState>>,
}

struct ExecTaskWake {
    id: u64,
    state: Arc<Mutex<ExecState>>,
}

impl Wake for ExecTaskWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut state = self.state.lock().unwrap();
        if let Some(task) = state.tasks.get_mut(&self.id)
            && !task.queued
        {
            task.queued = true;
            state.ready.push_back(self.id);
        }
    }
}

struct ExecAbortHandle {
    id: u64,
    state: Arc<Mutex<ExecState>>,
}

impl TaskAbortHandle for ExecAbortHandle {
    fn abort(&self) {
        let dropped = {
            let mut state = self.state.lock().unwrap();
            state.tasks.remove(&self.id)
        };
        drop(dropped);
    }
}

impl TestSpawner {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(ExecState {
                next_id: 0,
                tasks: BTreeMap::new(),
                ready: VecDeque::new(),
            })),
        }
    }

    fn run_until_stalled(&self) {
        loop {
            let next = {
                let mut state = self.state.lock().unwrap();
                let Some(id) = state.ready.pop_front() else {
                    break;
                };
                let Some(task) = state.tasks.get_mut(&id) else {
                    continue;
                };
                task.queued = false;
                let Some(fut) = task.future.take() else {
                    continue;
                };
                (id, fut)
            };

            let (id, mut fut) = next;
            let waker = Waker::from(Arc::new(ExecTaskWake {
                id,
                state: Arc::clone(&self.state),
            }));
            let mut cx = Context::from_waker(&waker);
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(()) => {
                    let mut state = self.state.lock().unwrap();
                    state.tasks.remove(&id);
                }
                Poll::Pending => {
                    let mut state = self.state.lock().unwrap();
                    if let Some(task) = state.tasks.get_mut(&id) {
                        task.future = Some(fut);
                    }
                }
            }
        }
    }

    fn live_executor_tasks(&self) -> usize {
        self.state.lock().unwrap().tasks.len()
    }
}

impl TaskSpawner for TestSpawner {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        let mut state = self.state.lock().unwrap();
        let id = state.next_id;
        state.next_id += 1;
        state.tasks.insert(
            id,
            ExecTask {
                future: Some(future),
                queued: true,
            },
        );
        state.ready.push_back(id);
        Ok(Box::new(ExecAbortHandle {
            id,
            state: Arc::clone(&self.state),
        }))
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

fn block_on_driving_clock<F: Future>(
    clock: &ManualClock,
    spawner: &TestSpawner,
    fut: F,
) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..1_000 {
        spawner.run_until_stalled();
        if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            spawner.run_until_stalled();
            return out;
        }
        if clock.advance_to_next_deadline().is_none() {
            panic!("future stalled with no pending timers on ManualClock");
        }
    }
    panic!("future did not complete within 1000 virtual-time steps");
}

struct StallingHandler;

impl PeerHandler for StallingHandler {
    fn handle_request<'a>(
        &'a self,
        _ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(std::future::pending())
    }

    fn handle_stream<'a>(
        &'a self,
        _ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(std::future::pending())
    }
}

struct DropCounter {
    drops: Arc<AtomicUsize>,
}

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn assert_send_sync<T: Send + Sync>() {}

fn sample_library_draft() -> CollectionDraft {
    let mention = Cid::from_draft_sha256(b"non-required-historical-citation");
    let town_history = BookDraft::new("Town History")
        .with_page_text(7, "Founded in 1890 beside the cedar river.")
        .with_page_text(8, "The public library opened its oak reading room in 1894.")
        .with_mention(mention);
    let atlas =
        BookDraft::new("Atlas of Streams").with_page_text(1, "Plate I: Cedar and Pine watershed.");
    CollectionDraft::new()
        .with_book(town_history)
        .with_book(atlas)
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
            spawner: Arc::new(TestSpawner::new()),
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

    fn register_host<S: LocalStore + ?Sized + 'static>(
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

    fn publish_sample_public(
        &self,
        peer_id: PeerId,
        seed: u64,
        register: bool,
    ) -> (
        Host,
        Arc<MemoryLocalStore>,
        collective_host::PublishedCollection,
    ) {
        let store = Arc::new(MemoryLocalStore::unlimited());
        let host = if register {
            self.register_host(HostConfig::new(peer_id), seed, Arc::clone(&store))
        } else {
            self.host(HostConfig::new(peer_id), seed, Arc::clone(&store))
        };
        let published =
            block_on_ready(host.publish_public_collection(&sample_library_draft())).unwrap();
        (host, store, published)
    }

    fn calls_for(&self, peer: &PeerId) -> usize {
        self.transport
            .recorded_calls()
            .iter()
            .filter(|c| &c.peer == peer)
            .count()
    }
}

#[test]
fn host_is_send_sync_normalizes_peers_and_exposes_peer_handler() {
    assert_send_sync::<Host>();
    assert_send_sync::<HostConfig>();

    let net = TestNet::new();
    let oak = PeerId::from_static(b"oak");
    let cedar = PeerId::from_static(b"cedar");
    let pine = PeerId::from_static(b"pine");

    let config = HostConfig::new(oak.clone()).with_known_peers([
        oak.clone(),
        cedar.clone(),
        cedar.clone(),
        pine.clone(),
        oak.clone(),
    ]);
    let host = net.host(config, 1, Arc::new(MemoryLocalStore::unlimited()));

    assert_eq!(host.peer_id(), &oak);
    assert_eq!(host.known_peers(), vec![cedar, pine.clone()]);

    host.set_known_peers([pine.clone(), oak, pine.clone()]);
    assert_eq!(host.known_peers(), vec![pine]);

    let _handler: Arc<dyn PeerHandler> = host.peer_handler();
}

#[test]
fn offline_retained_read_issues_zero_peer_requests_and_offline_unretained_returns_unavailable_locally()
 {
    let net = TestNet::new();
    let (oak, oak_store, published) =
        net.publish_sample_public(PeerId::from_static(b"oak"), 7, false);

    // Publish wrote 3 pages + 2 books + 1 root = 6 distinct objects, pinned R1, and flushed durably.
    assert_eq!(published.objects_written, 6);
    assert!(published.root_ref.is_public());
    assert!(published.access_envelope.is_none());
    let usage = block_on_ready(oak_store.storage_usage()).unwrap();
    assert!(!usage.has_unflushed_changes);
    assert_eq!(usage.durable_object_bytes, published.bytes_written);
    assert!(block_on_ready(oak_store.is_pinned(published.root_ref.cid())).unwrap());

    // Retained local read succeeds completely offline (and even when peers are configured) with 0 peer requests.
    for peers in [vec![], vec![PeerId::from_static(b"remote-peer")]] {
        oak.set_known_peers(peers);
        let outcome =
            block_on_ready(oak.read_public_page(published.root_ref.cid(), "Town History", 7))
                .unwrap();
        assert_eq!(
            outcome.as_utf8().unwrap(),
            "Founded in 1890 beside the cedar river."
        );
        assert_eq!(outcome.root_cid, *published.root_ref.cid());
        assert_eq!(outcome.book_cid, *published.book_refs["Town History"].cid());
        assert_eq!(
            outcome.page_cid,
            *published.page_refs["Town History"][&7].cid()
        );
        assert_eq!(
            outcome.telemetry,
            ReadTelemetry {
                local_hits: 3,
                remote_fetches: 0,
                corrupt_rejections: 0,
                bytes_fetched: 0,
            }
        );
        assert!(net.transport.recorded_calls().is_empty());
    }

    // Unretained offline host returns UnavailableLocally with 0 peer requests.
    let pine_store = Arc::new(MemoryLocalStore::unlimited());
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine")),
        9,
        Arc::clone(&pine_store),
    );
    let err = block_on_ready(pine.read_public_page(published.root_ref.cid(), "Town History", 7))
        .unwrap_err();
    assert!(err.is_unavailable_locally());
    assert_eq!(
        err,
        ReadPageError::UnavailableLocally {
            stage: ReadStage::CollectionRoot,
            cid: published.root_ref.cid().clone(),
            telemetry: ReadTelemetry::default(),
        }
    );
    assert!(net.transport.recorded_calls().is_empty());

    // Partial local retention offline (R1 + B1 held locally, P1 absent): still UnavailableLocally.
    let r1_raw = block_on_ready(oak_store.get_object(published.root_ref.cid())).unwrap();
    let b1_cid = published.book_refs["Town History"].cid();
    let b1_raw = block_on_ready(oak_store.get_object(b1_cid)).unwrap();
    let p1_cid = published.page_refs["Town History"][&7].cid();
    block_on_ready(pine_store.put_object(published.root_ref.cid(), r1_raw)).unwrap();
    block_on_ready(pine_store.put_object(b1_cid, b1_raw)).unwrap();

    let expected_partial = ReadPageError::UnavailableLocally {
        stage: ReadStage::Page,
        cid: p1_cid.clone(),
        telemetry: ReadTelemetry {
            local_hits: 2,
            remote_fetches: 0,
            corrupt_rejections: 0,
            bytes_fetched: 0,
        },
    };
    assert_eq!(
        block_on_ready(pine.read_public_page(published.root_ref.cid(), "Town History", 7))
            .unwrap_err(),
        expected_partial
    );
    assert!(net.transport.recorded_calls().is_empty());

    // Configured peers that are all Unreachable also return UnavailableLocally.
    pine.set_known_peers([
        PeerId::from_static(b"offline-peer-1"),
        PeerId::from_static(b"offline-peer-2"),
    ]);
    assert_eq!(
        block_on_ready(pine.read_public_page(published.root_ref.cid(), "Town History", 7))
            .unwrap_err(),
        expected_partial
    );
}

#[test]
fn remote_read_resolves_across_multiple_peers_failing_over_past_not_found_unreachable_and_corrupt_peer()
 {
    let net = TestNet::new();
    let peer_empty = PeerId::from_static(b"peer-not-found");
    let peer_down = PeerId::from_static(b"peer-unreachable");
    let peer_hostile = PeerId::from_static(b"peer-hostile");
    let peer_shard_meta = PeerId::from_static(b"peer-shard-r1-b1");
    let peer_shard_leaf = PeerId::from_static(b"peer-shard-p1");

    let (_oak, oak_store, published) =
        net.publish_sample_public(PeerId::from_static(b"oak-publisher"), 11, false);
    let r1_cid = published.root_ref.cid().clone();
    let b1_cid = published.book_refs["Town History"].cid().clone();
    let p1_cid = published.page_refs["Town History"][&7].cid().clone();

    let r1_bytes = block_on_ready(oak_store.get_object(&r1_cid)).unwrap();
    let b1_bytes = block_on_ready(oak_store.get_object(&b1_cid)).unwrap();
    let p1_bytes = block_on_ready(oak_store.get_object(&p1_cid)).unwrap();

    // Empty peer (NotFound); peer_down stays unregistered (Unreachable).
    let _empty = net.register_host(
        HostConfig::new(peer_empty.clone()),
        12,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Hostile peer returns corrupt bytes on every GetObject request.
    let mut tampered_r1 = r1_bytes.to_vec();
    *tampered_r1.last_mut().unwrap() ^= 0xFF;
    let tampered_cid = Cid::from_draft_sha256(&tampered_r1);
    net.transport.set_persistent_fault(
        Some(peer_hostile.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::ReturnBytes(Bytes::from(tampered_r1)),
    );

    // Split honest objects across two separate shard peers: R1 + B1 on meta, P1 on leaf.
    let meta_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(meta_store.put_object(&r1_cid, Arc::clone(&r1_bytes))).unwrap();
    block_on_ready(meta_store.put_object(&b1_cid, Arc::clone(&b1_bytes))).unwrap();
    block_on_ready(meta_store.flush()).unwrap();
    let _meta = net.register_host(HostConfig::new(peer_shard_meta.clone()), 13, meta_store);

    let leaf_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(leaf_store.put_object(&p1_cid, Arc::clone(&p1_bytes))).unwrap();
    block_on_ready(leaf_store.flush()).unwrap();
    let _leaf = net.register_host(HostConfig::new(peer_shard_leaf.clone()), 14, leaf_store);

    let pine_store = Arc::new(MemoryLocalStore::unlimited());
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine-reader"))
            .with_known_peers([
                peer_empty,
                peer_down,
                peer_hostile.clone(),
                peer_shard_meta,
                peer_shard_leaf,
            ])
            .with_peer_order(PeerOrder::Configured),
        15,
        Arc::clone(&pine_store),
    );

    let outcome = block_on_ready(pine.read_public_page(&r1_cid, "Town History", 7)).unwrap();
    assert_eq!(
        outcome.as_utf8().unwrap(),
        "Founded in 1890 beside the cedar river."
    );
    assert_eq!(
        outcome.telemetry,
        ReadTelemetry {
            local_hits: 0,
            remote_fetches: 3,
            corrupt_rejections: 1,
            bytes_fetched: (r1_bytes.len() + b1_bytes.len() + p1_bytes.len()) as u64,
        }
    );

    // Hostile peer sent corrupt bytes on R1 and was NEVER retried for R1, B1, or P1.
    assert_eq!(net.calls_for(&peer_hostile), 1);

    // Corrupt bytes were never stored; verified R1, B1, P1 were cached.
    assert!(!block_on_ready(pine_store.contains_object(&tampered_cid)).unwrap());
    assert!(block_on_ready(pine_store.contains_object(&r1_cid)).unwrap());
    assert!(block_on_ready(pine_store.contains_object(&b1_cid)).unwrap());
    assert!(block_on_ready(pine_store.contains_object(&p1_cid)).unwrap());

    // Subsequent read succeeds completely offline from cache with 0 new peer requests.
    net.transport.clear_recorded_calls();
    pine.set_known_peers([]);
    let cached = block_on_ready(pine.read_public_page(&r1_cid, "Town History", 7)).unwrap();
    assert_eq!(cached.bytes(), outcome.bytes());
    assert_eq!(
        cached.telemetry,
        ReadTelemetry {
            local_hits: 3,
            remote_fetches: 0,
            corrupt_rejections: 0,
            bytes_fetched: 0,
        }
    );
    assert!(net.transport.recorded_calls().is_empty());
}

#[test]
fn partial_path_failure_on_missing_or_corrupt_leaf_returns_error_without_storing_corrupt_bytes() {
    let net = TestNet::new();
    let (_oak, oak_store, published) =
        net.publish_sample_public(PeerId::from_static(b"oak"), 21, false);
    let r1_cid = published.root_ref.cid().clone();
    let b1_cid = published.book_refs["Town History"].cid().clone();
    let p1_cid = published.page_refs["Town History"][&7].cid().clone();

    let r1_bytes = block_on_ready(oak_store.get_object(&r1_cid)).unwrap();
    let b1_bytes = block_on_ready(oak_store.get_object(&b1_cid)).unwrap();

    // Peer holds R1 and B1, but NOT leaf page P1.
    let partial_peer_id = PeerId::from_static(b"partial-peer");
    let partial_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(partial_store.put_object(&r1_cid, Arc::clone(&r1_bytes))).unwrap();
    block_on_ready(partial_store.put_object(&b1_cid, Arc::clone(&b1_bytes))).unwrap();
    block_on_ready(partial_store.flush()).unwrap();
    let _partial = net.register_host(HostConfig::new(partial_peer_id.clone()), 22, partial_store);

    let pine_store = Arc::new(MemoryLocalStore::unlimited());
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([partial_peer_id.clone()])
            .with_peer_order(PeerOrder::Configured),
        23,
        Arc::clone(&pine_store),
    );

    let err = block_on_ready(pine.read_public_page(&r1_cid, "Town History", 7)).unwrap_err();
    assert_eq!(
        err,
        ReadPageError::FetchFailed {
            stage: ReadStage::Page,
            cid: p1_cid.clone(),
            last_error: PeerClientError::Transport(TransportError::NotFound),
            telemetry: ReadTelemetry {
                local_hits: 0,
                remote_fetches: 2,
                corrupt_rejections: 0,
                bytes_fetched: (r1_bytes.len() + b1_bytes.len()) as u64,
            },
        }
    );
    assert!(!block_on_ready(pine_store.contains_object(&p1_cid)).unwrap());

    // Hostile peer returning corrupt P1 still fails cleanly and never stores corrupt bytes.
    let hostile_id = PeerId::from_static(b"hostile-leaf");
    let corrupt_p1 = b"corrupt-leaf-bytes-failing-cid-check";
    let corrupt_p1_cid = Cid::from_draft_sha256(corrupt_p1);
    net.transport.set_persistent_fault(
        Some(hostile_id.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::ReturnBytes(Bytes::from_static(corrupt_p1)),
    );
    pine.set_known_peers([partial_peer_id, hostile_id]);

    let corrupt_err =
        block_on_ready(pine.read_public_page(&r1_cid, "Town History", 7)).unwrap_err();
    match &corrupt_err {
        ReadPageError::FetchFailed {
            stage,
            cid,
            last_error,
            telemetry,
        } => {
            assert_eq!(*stage, ReadStage::Page);
            assert_eq!(*cid, p1_cid);
            assert!(last_error.is_integrity_mismatch());
            assert_eq!(telemetry.local_hits, 2);
            assert_eq!(telemetry.remote_fetches, 0);
            assert_eq!(telemetry.corrupt_rejections, 1);
            assert_eq!(telemetry.bytes_fetched, 0);
        }
        other => panic!("expected FetchFailed with IntegrityMismatch, got {other:?}"),
    }
    assert!(!block_on_ready(pine_store.contains_object(&p1_cid)).unwrap());
    assert!(!block_on_ready(pine_store.contains_object(&corrupt_p1_cid)).unwrap());

    // Missing book title and missing page number return exact structural errors.
    let no_book = block_on_ready(pine.read_public_page(&r1_cid, "No Such Book", 1)).unwrap_err();
    assert!(matches!(
        no_book,
        ReadPageError::BookNotInCollection { ref title, .. } if title == "No Such Book"
    ));
    let no_page = block_on_ready(pine.read_public_page(&r1_cid, "Town History", 99)).unwrap_err();
    assert!(matches!(
        no_page,
        ReadPageError::PageNotInBook {
            page_number: 99,
            ..
        }
    ));
}

#[test]
fn keyed_publish_with_access_envelope_and_blind_remote_read() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let oak_store = Arc::new(MemoryLocalStore::unlimited());
    let oak = net.register_host(HostConfig::new(oak_id.clone()), 42, Arc::clone(&oak_store));

    let reader_a_key = ObjectKey::from_array([0x11; 32]);
    let reader_b_key = ObjectKey::from_array([0x22; 32]);
    let outsider_key = ObjectKey::from_array([0x99; 32]);
    let subgroup_cid = Cid::from_draft_sha256(b"subgroup-envelope-placeholder");

    let env_spec =
        PublishAccessEnvelope::for_draft_recipients([reader_a_key.clone(), reader_b_key.clone()])
            .with_subgroup_links([subgroup_cid.clone()])
            .with_roster(b"encrypted-roster-blob".to_vec());

    let options = PublishOptions::keyed_with_envelope(env_spec)
        .with_page_compression(CompressionCodec::DRAFT_V1);

    let published =
        block_on_ready(oak.publish_collection(&sample_library_draft(), &options)).unwrap();
    assert!(published.root_ref.is_keyed());
    assert_eq!(published.objects_written, 7);

    let published_env = published
        .access_envelope
        .as_ref()
        .expect("expected AccessEnvelope to be published");
    assert_eq!(
        published_env.envelope.target_cid(),
        published.root_ref.cid()
    );
    assert_eq!(published_env.envelope.slots().len(), 2);
    assert_eq!(published_env.envelope.subgroup_links(), &[subgroup_cid]);
    assert!(block_on_ready(oak_store.is_pinned(published.root_ref.cid())).unwrap());
    assert!(block_on_ready(oak_store.is_pinned(&published_env.cid)).unwrap());
    assert!(
        !block_on_ready(oak_store.storage_usage())
            .unwrap()
            .has_unflushed_changes
    );

    let raw_e1 = block_on_ready(oak_store.get_object(&published_env.cid)).unwrap();
    let (decoded_e1, parsed_e1) = decode_access_envelope_object(
        &published_env.cid,
        &raw_e1,
        1,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert!(!decoded_e1.codec_header().is_encrypted());
    assert_eq!(parsed_e1, published_env.envelope);

    // Authorized recipient Pine knows ONLY the envelope CID (E1) and its own
    // recipient key — never the publisher's returned `published.root_ref`.
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine")).with_known_peers([oak_id.clone()]),
        43,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let resolver_a = DraftAccessGrantResolver::new(reader_a_key);
    let recovered_root_ref =
        block_on_ready(pine.resolve_access_envelope(&published_env.cid, &resolver_a)).unwrap();
    assert_eq!(recovered_root_ref, published.root_ref);

    let outcome = block_on_ready(pine.read_page(&recovered_root_ref, "Town History", 8)).unwrap();
    assert_eq!(
        outcome.as_utf8().unwrap(),
        "The public library opened its oak reading room in 1894."
    );
    assert_eq!(outcome.telemetry.remote_fetches, 3);
    assert_eq!(outcome.telemetry.corrupt_rejections, 0);

    // Second authorized recipient reads end-to-end starting directly from E1.
    let cedar = net.host(
        HostConfig::new(PeerId::from_static(b"cedar")).with_known_peers([oak_id]),
        44,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let resolver_b = DraftAccessGrantResolver::new(reader_b_key);
    let via_env = block_on_ready(cedar.read_page_via_envelope(
        &published_env.cid,
        &resolver_b,
        "Town History",
        7,
    ))
    .unwrap();
    assert_eq!(
        via_env.as_utf8().unwrap(),
        "Founded in 1890 beside the cedar river."
    );
    assert_eq!(via_env.telemetry.remote_fetches, 4);
    assert_eq!(via_env.telemetry.corrupt_rejections, 0);

    // Unauthorized recipient fails envelope resolution with MissingPermission.
    let outsider_resolver = DraftAccessGrantResolver::new(outsider_key);
    assert!(matches!(
        block_on_ready(pine.resolve_access_envelope(&published_env.cid, &outsider_resolver))
            .unwrap_err(),
        ReadPageError::Object {
            stage: ReadStage::AccessEnvelope,
            source: ObjectError::MissingPermission,
            ..
        }
    ));

    // Transplanting a slot into an envelope for a different target CID fails
    // AEAD associated-data verification.
    let transplanted = AccessEnvelope::new(
        Cid::from_draft_sha256(b"other-target-root"),
        parsed_e1.slots().to_vec(),
        Vec::new(),
        None,
    )
    .unwrap();
    assert_eq!(resolver_a.resolve_envelope(&transplanted).unwrap(), None);

    // Bare public reference fails with MissingPermission; wrong key fails AEAD decryption.
    assert!(matches!(
        block_on_ready(pine.read_public_page(published.root_ref.cid(), "Town History", 8))
            .unwrap_err(),
        ReadPageError::Object {
            stage: ReadStage::CollectionRoot,
            source: ObjectError::MissingPermission,
            ..
        }
    ));
    let wrong_ref = ObjectRef::keyed(
        published.root_ref.cid().clone(),
        ObjectKey::from_array([0xAA; 32]),
    );
    assert!(matches!(
        block_on_ready(pine.read_page(&wrong_ref, "Town History", 8)).unwrap_err(),
        ReadPageError::Object {
            stage: ReadStage::CollectionRoot,
            source: ObjectError::DecryptionFailed,
            ..
        }
    ));
}

#[test]
fn bounded_retries_with_clock_backoff_on_timed_out_and_overloaded_then_failover() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let (_oak, _oak_store, published) = net.publish_sample_public(oak_id.clone(), 50, true);

    let slow_id = PeerId::from_static(b"slow-peer");
    net.transport
        .register_peer(slow_id.clone(), Arc::new(StallingHandler));
    net.transport.inject_next_fault(
        Some(oak_id.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::Fail(TransportError::Overloaded),
    );

    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([slow_id.clone(), oak_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_request_timeout(DurationNs::from_millis(100))
            .with_max_retries_per_peer(2)
            .with_retry_backoff(DurationNs::from_millis(20), DurationNs::from_millis(100)),
        51,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let start = net.clock.now();
    let outcome = block_on_driving_clock(
        &net.clock,
        &net.spawner,
        pine.read_public_page(published.root_ref.cid(), "Atlas of Streams", 1),
    )
    .unwrap();
    assert_eq!(
        outcome.as_utf8().unwrap(),
        "Plate I: Cedar and Pine watershed."
    );
    assert_eq!(outcome.telemetry.remote_fetches, 3);

    // slow_id: (1 + 2 retries) * 3 objects = 9 calls; oak_id: 1 Overloaded + 1 retry for R1 + B1 + P1 = 4 calls.
    assert_eq!(net.calls_for(&slow_id), 9);
    assert_eq!(net.calls_for(&oak_id), 4);
    assert!(net.clock.now().saturating_duration_since(start) >= DurationNs::from_millis(900));
}

#[test]
fn seeded_peer_ordering_is_deterministic_and_independent_of_input_order() {
    let make_calls = |seed: u64, peer_list: Vec<PeerId>| {
        let net = TestNet::new();
        let host = net.host(
            HostConfig::new(PeerId::from_static(b"reader"))
                .with_known_peers(peer_list)
                .with_peer_order(PeerOrder::SeededShuffle),
            seed,
            Arc::new(MemoryLocalStore::unlimited()),
        );
        let missing = Cid::from_draft_sha256(b"missing-root");
        let _ = block_on_ready(host.read_public_page(&missing, "Any", 1));
        net.transport
            .recorded_calls()
            .into_iter()
            .map(|c| c.peer)
            .collect::<Vec<_>>()
    };

    let peers_fwd = vec![
        PeerId::from_static(b"p1"),
        PeerId::from_static(b"p2"),
        PeerId::from_static(b"p3"),
        PeerId::from_static(b"p4"),
        PeerId::from_static(b"p5"),
    ];
    let mut peers_rev = peers_fwd.clone();
    peers_rev.reverse();

    let run_a = make_calls(12345, peers_fwd.clone());
    let run_b = make_calls(12345, peers_rev);
    assert_eq!(run_a, run_b);
    assert_ne!(run_a, make_calls(99999, peers_fwd));
}

#[test]
fn opportunistic_cache_ignores_capacity_exceeded_without_evicting_pinned_data() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let (_oak, _oak_store, published) = net.publish_sample_public(oak_id.clone(), 61, true);

    let pinned_obj = Page::from_text("local-history-pinned-artifact")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    let tight_budget = (pinned_obj.raw_bytes().len() as u64)
        + collective_storage::pin_record_bytes(pinned_obj.cid())
        + 4;
    let pine_store = Arc::new(MemoryLocalStore::new(tight_budget));
    block_on_ready(pine_store.put_object(pinned_obj.cid(), Arc::from(pinned_obj.raw_bytes())))
        .unwrap();
    block_on_ready(pine_store.pin_object(pinned_obj.cid())).unwrap();
    block_on_ready(pine_store.flush()).unwrap();

    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([oak_id.clone()])
            .with_cache_policy(CachePolicy::Opportunistic),
        62,
        Arc::clone(&pine_store),
    );
    let outcome =
        block_on_ready(pine.read_public_page(published.root_ref.cid(), "Town History", 7)).unwrap();
    assert_eq!(
        outcome.as_utf8().unwrap(),
        "Founded in 1890 beside the cedar river."
    );
    assert_eq!(outcome.telemetry.remote_fetches, 3);
    assert!(block_on_ready(pine_store.is_pinned(pinned_obj.cid())).unwrap());
    assert_eq!(
        block_on_ready(pine_store.get_object(pinned_obj.cid()))
            .unwrap()
            .as_ref(),
        pinned_obj.raw_bytes()
    );
    assert!(!block_on_ready(pine_store.contains_object(published.root_ref.cid())).unwrap());

    // CachePolicy::Disabled skips caching; OpportunisticDurable flushes cached reads durably.
    let nocache_store = Arc::new(MemoryLocalStore::unlimited());
    let nocache = net.host(
        HostConfig::new(PeerId::from_static(b"nocache"))
            .with_known_peers([oak_id.clone()])
            .with_cache_policy(CachePolicy::Disabled),
        63,
        Arc::clone(&nocache_store),
    );
    block_on_ready(nocache.read_public_page(published.root_ref.cid(), "Town History", 7)).unwrap();
    assert!(!block_on_ready(nocache_store.contains_object(published.root_ref.cid())).unwrap());

    let durable_store = Arc::new(MemoryLocalStore::unlimited());
    let durable = net.host(
        HostConfig::new(PeerId::from_static(b"durable"))
            .with_known_peers([oak_id])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        64,
        Arc::clone(&durable_store),
    );
    block_on_ready(durable.read_public_page(published.root_ref.cid(), "Town History", 7)).unwrap();
    let usage = block_on_ready(durable_store.storage_usage()).unwrap();
    assert!(!usage.has_unflushed_changes);
    assert!(usage.durable_object_bytes > 0);
}

#[test]
fn publish_rolls_back_newly_written_objects_when_capacity_is_exceeded() {
    let net = TestNet::new();
    let existing = Page::from_text("existing-pinned")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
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
    let err = block_on_ready(host.publish_public_collection(&sample_library_draft())).unwrap_err();
    assert!(matches!(
        err,
        PublishError::LocalStore(LocalStoreError::CapacityExceeded { .. })
    ));
    assert_eq!(block_on_ready(store.storage_usage()).unwrap(), before);
    assert!(block_on_ready(store.is_pinned(existing.cid())).unwrap());
}

#[test]
fn writer_fault_link_mismatch_is_not_cached_and_does_not_penalize_serving_peer() {
    let net = TestNet::new();
    let p1 = Page::from_text("page-1")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    let mut book_pages = BTreeMap::new();
    book_pages.insert(1, ObjectRef::public(p1.cid().clone()));
    let bad_book_obj = encode_object(
        &[], // omitted required link -> Step 6 LinkMismatch
        &Book::new("Broken Book", book_pages).encode_payload(),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let root_obj = collective_host::Collection::empty()
        .with_book("Broken Book", ObjectRef::public(bad_book_obj.cid().clone()))
        .encode_draft_object(WriteEncryption::None)
        .unwrap();

    let server_id = PeerId::from_static(b"honest-server");
    let backup_id = PeerId::from_static(b"backup-server");
    let server_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(server_store.put_object(root_obj.cid(), Arc::from(root_obj.raw_bytes())))
        .unwrap();
    block_on_ready(
        server_store.put_object(bad_book_obj.cid(), Arc::from(bad_book_obj.raw_bytes())),
    )
    .unwrap();
    block_on_ready(server_store.flush()).unwrap();
    let _server = net.register_host(HostConfig::new(server_id.clone()), 80, server_store);

    let pine_store = Arc::new(MemoryLocalStore::unlimited());
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([server_id.clone(), backup_id])
            .with_peer_order(PeerOrder::Configured),
        81,
        Arc::clone(&pine_store),
    );

    let err = block_on_ready(pine.read_public_page(root_obj.cid(), "Broken Book", 1)).unwrap_err();
    match &err {
        ReadPageError::Object {
            stage,
            cid,
            source,
            telemetry,
        } => {
            assert_eq!(*stage, ReadStage::Book);
            assert_eq!(cid, bad_book_obj.cid());
            assert!(matches!(source, ObjectError::LinkMismatch { .. }));
            assert_eq!(telemetry.corrupt_rejections, 0);
            assert_eq!(telemetry.remote_fetches, 2);
        }
        other => panic!("expected ReadPageError::Object(LinkMismatch), got {other:?}"),
    }
    assert!(
        net.transport
            .recorded_calls()
            .iter()
            .all(|c| c.peer == server_id)
    );
    assert!(!block_on_ready(pine_store.contains_object(bad_book_obj.cid())).unwrap());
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

    let missing_cid = Cid::from_draft_sha256(b"inflight-root");
    let mut read_fut = pin!(host.read_public_page(&missing_cid, "Town History", 7));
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
        block_on_ready(host.publish_public_collection(&sample_library_draft())),
        Err(PublishError::ShutDown)
    );
    assert!(
        block_on_ready(host.read_public_page(&missing_cid, "Town History", 7))
            .unwrap_err()
            .is_cancelled()
    );
}

#[test]
fn caller_cancellation_mid_read_preserves_accumulated_telemetry() {
    let net = TestNet::new();
    let (_oak, oak_store, published) =
        net.publish_sample_public(PeerId::from_static(b"oak"), 95, false);
    let r1_cid = published.root_ref.cid().clone();
    let r1_bytes = block_on_ready(oak_store.get_object(&r1_cid)).unwrap();

    // First call (R1) returns immediately via injected bytes; second call (B1) stalls.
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
    let mut read_fut =
        pin!(pine.read_public_page_with_cancel(&r1_cid, "Town History", 7, caller_cancel.clone()));
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);
    assert!(matches!(read_fut.as_mut().poll(&mut cx), Poll::Pending));

    caller_cancel.cancel();
    let err = match read_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap_err(),
        Poll::Pending => panic!("read_page_with_cancel should resolve immediately on cancel"),
    };
    assert_eq!(
        err,
        ReadPageError::Cancelled {
            telemetry: ReadTelemetry {
                local_hits: 0,
                remote_fetches: 1,
                corrupt_rejections: 0,
                bytes_fetched: r1_bytes.len() as u64,
            },
        }
    );
}

#[test]
fn malformed_response_fails_over_immediately_and_taints_peer_while_unverifiable_cid_skips_network()
{
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let oak_store = Arc::new(MemoryLocalStore::unlimited());
    let oak = net.register_host(HostConfig::new(oak_id.clone()), 101, Arc::clone(&oak_store));
    let published = block_on_ready(oak.publish_collection(
        &sample_library_draft(),
        &PublishOptions::public().with_pin_roots(false),
    ))
    .unwrap();
    assert!(!block_on_ready(oak_store.is_pinned(published.root_ref.cid())).unwrap());

    // Standalone AccessEnvelope publish helper stores, pins, and flushes durably.
    let standalone_env = collective_object::AccessEnvelope::new(
        published.root_ref.cid().clone(),
        vec![AccessSlot::from_slice(b"delegation-slot").unwrap()],
        Vec::new(),
        None,
    )
    .unwrap();
    let published_env = block_on_ready(oak.publish_access_envelope(&standalone_env, true)).unwrap();
    assert!(block_on_ready(oak_store.is_pinned(&published_env.cid)).unwrap());
    assert!(
        !block_on_ready(oak_store.storage_usage())
            .unwrap()
            .has_unflushed_changes
    );

    let bad_framing_peer = PeerId::from_static(b"malformed-peer");
    net.transport.set_persistent_fault(
        Some(bad_framing_peer.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::Fail(TransportError::MalformedResponse),
    );

    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([bad_framing_peer.clone(), oak_id])
            .with_peer_order(PeerOrder::Configured)
            .with_max_retries_per_peer(3),
        102,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Unverifiable CID with unknown hash algorithm fails locally before dialing any peer.
    let unknown_cid = Cid::from_parts(
        collective_object::CidVersion::DRAFT_V1,
        collective_object::HashAlgorithm::from_u8(0x99),
        &[0xAB; 32],
    )
    .unwrap();
    assert!(matches!(
        block_on_ready(pine.read_public_page(&unknown_cid, "Town History", 7)).unwrap_err(),
        ReadPageError::Object {
            stage: ReadStage::CollectionRoot,
            source: ObjectError::UnsupportedHashAlgorithm { .. },
            ..
        }
    ));
    assert!(net.transport.recorded_calls().is_empty());

    // MalformedResponse triggers immediate failover (0 retries) and taints the peer for B1 and P1.
    let outcome =
        block_on_ready(pine.read_public_page(published.root_ref.cid(), "Town History", 7)).unwrap();
    assert_eq!(
        outcome.as_utf8().unwrap(),
        "Founded in 1890 beside the cedar river."
    );
    assert_eq!(outcome.telemetry.corrupt_rejections, 0);
    assert_eq!(outcome.telemetry.remote_fetches, 3);
    assert_eq!(net.calls_for(&bad_framing_peer), 1);
}

// ---------------------------------------------------------------------------
// Controllable async LocalStore contract double for concurrency, rollback,
// and storage-wait cancellation regression tests
// ---------------------------------------------------------------------------

struct GateState {
    outcome: Option<Result<(), LocalStoreError>>,
    waker: Option<Waker>,
    entered: bool,
}

#[derive(Clone)]
struct ManualGate {
    state: Arc<Mutex<GateState>>,
}

impl ManualGate {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(GateState {
                outcome: None,
                waker: None,
                entered: false,
            })),
        }
    }

    fn is_entered(&self) -> bool {
        self.state.lock().unwrap().entered
    }

    fn release_ok(&self) {
        self.release(Ok(()));
    }

    fn release_err(&self, err: LocalStoreError) {
        self.release(Err(err));
    }

    fn release(&self, result: Result<(), LocalStoreError>) {
        let waker = {
            let mut state = self.state.lock().unwrap();
            state.outcome = Some(result);
            state.waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }

    fn wait(&self) -> ManualGateFuture {
        ManualGateFuture {
            state: Arc::clone(&self.state),
        }
    }
}

struct ManualGateFuture {
    state: Arc<Mutex<GateState>>,
}

impl Future for ManualGateFuture {
    type Output = Result<(), LocalStoreError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.state.lock().unwrap();
        state.entered = true;
        if let Some(res) = state.outcome.clone() {
            Poll::Ready(res)
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

#[derive(Default)]
struct ControllableStoreHooks {
    get_gates: BTreeMap<Cid, ManualGate>,
    put_gates: BTreeMap<Cid, ManualGate>,
    flush_gates: VecDeque<ManualGate>,
    put_errors: BTreeMap<Cid, LocalStoreError>,
    delete_errors: BTreeMap<Cid, LocalStoreError>,
    unpin_errors: BTreeMap<Cid, LocalStoreError>,
    flush_errors: VecDeque<LocalStoreError>,
}

struct ControllableStore {
    inner: Arc<MemoryLocalStore>,
    hooks: Mutex<ControllableStoreHooks>,
}

impl ControllableStore {
    fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            hooks: Mutex::new(ControllableStoreHooks::default()),
        }
    }

    fn gate_get(&self, cid: Cid) -> ManualGate {
        let gate = ManualGate::new();
        self.hooks
            .lock()
            .unwrap()
            .get_gates
            .insert(cid, gate.clone());
        gate
    }

    fn gate_put(&self, cid: Cid) -> ManualGate {
        let gate = ManualGate::new();
        self.hooks
            .lock()
            .unwrap()
            .put_gates
            .insert(cid, gate.clone());
        gate
    }

    fn gate_next_flush(&self) -> ManualGate {
        let gate = ManualGate::new();
        self.hooks
            .lock()
            .unwrap()
            .flush_gates
            .push_back(gate.clone());
        gate
    }

    fn fail_put(&self, cid: Cid, err: LocalStoreError) {
        self.hooks.lock().unwrap().put_errors.insert(cid, err);
    }

    fn fail_delete(&self, cid: Cid, err: LocalStoreError) {
        self.hooks.lock().unwrap().delete_errors.insert(cid, err);
    }

    fn fail_unpin(&self, cid: Cid, err: LocalStoreError) {
        self.hooks.lock().unwrap().unpin_errors.insert(cid, err);
    }

    fn fail_next_flush(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().flush_errors.push_back(err);
    }
}

impl LocalStore for ControllableStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        Box::pin(async move {
            let gate = self.hooks.lock().unwrap().get_gates.remove(cid);
            if let Some(gate) = gate {
                gate.wait().await?;
            }
            self.inner.get_object(cid).await
        })
    }

    fn contains_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        self.inner.contains_object(cid)
    }

    fn put_object<'a>(
        &'a self,
        cid: &'a Cid,
        bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let gate = self.hooks.lock().unwrap().put_gates.remove(cid);
            if let Some(gate) = gate {
                gate.wait().await?;
            }
            if let Some(err) = self.hooks.lock().unwrap().put_errors.remove(cid) {
                return Err(err);
            }
            self.inner.put_object(cid, bytes).await
        })
    }

    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            if let Some(err) = self.hooks.lock().unwrap().delete_errors.remove(cid) {
                return Err(err);
            }
            self.inner.delete_object(cid).await
        })
    }

    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
        self.inner.object_size(cid)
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
        self.inner.pin_object(cid)
    }

    fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            if let Some(err) = self.hooks.lock().unwrap().unpin_errors.remove(cid) {
                return Err(err);
            }
            self.inner.unpin_object(cid).await
        })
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
        Box::pin(async move {
            let gate = self.hooks.lock().unwrap().flush_gates.pop_front();
            if let Some(gate) = gate {
                gate.wait().await?;
            }
            if let Some(err) = self.hooks.lock().unwrap().flush_errors.pop_front() {
                return Err(err);
            }
            self.inner.flush().await
        })
    }
}

fn encode_single_book_cids(title: &str, page_num: u64, text: &str) -> (Cid, Cid, Cid) {
    let page_obj = Page::from_text(text)
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    let mut pages = BTreeMap::new();
    pages.insert(page_num, ObjectRef::public(page_obj.cid().clone()));
    let book_obj = Book::new(title, pages)
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    let root_obj = collective_host::Collection::empty()
        .with_book(title, ObjectRef::public(book_obj.cid().clone()))
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    (
        page_obj.cid().clone(),
        book_obj.cid().clone(),
        root_obj.cid().clone(),
    )
}

#[test]
fn concurrent_publishes_sharing_child_and_cache_flushes_are_serialized() {
    let net = TestNet::new();
    let shared_text = "Shared civic charter page 1.";

    let draft_a = CollectionDraft::new()
        .with_book(BookDraft::new("Edition A").with_page_text(1, shared_text));
    let draft_b = CollectionDraft::new()
        .with_book(BookDraft::new("Edition B").with_page_text(1, shared_text));
    let (p1_cid, b_a_cid, _r_a_cid) = encode_single_book_cids("Edition A", 1, shared_text);
    let (p1_cid_b, b_b_cid, _r_b_cid) = encode_single_book_cids("Edition B", 1, shared_text);
    assert_eq!(p1_cid, p1_cid_b);

    // Case 1: Failing publish A enters first (writes shared P1, stalls on B_A)
    // while succeeding publish B starts concurrently. B must serialize behind A
    // so A's rollback cannot delete B's shared P1.
    let mem_1 = Arc::new(MemoryLocalStore::unlimited());
    let store_1 = Arc::new(ControllableStore::new(Arc::clone(&mem_1)));
    let host_1 = net.host(
        HostConfig::new(PeerId::from_static(b"oak-1")),
        110,
        Arc::clone(&store_1) as Arc<dyn LocalStore>,
    );

    let gate_a = store_1.gate_put(b_a_cid.clone());
    let mut pub_a = pin!(host_1.publish_public_collection(&draft_a));
    let mut pub_b = pin!(host_1.publish_public_collection(&draft_b));
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);

    assert!(matches!(pub_a.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gate_a.is_entered());
    assert!(block_on_ready(mem_1.contains_object(&p1_cid)).unwrap());

    // B blocks on the write gate instead of interleaving into A's uncommitted writes.
    assert!(matches!(pub_b.as_mut().poll(&mut cx), Poll::Pending));
    assert!(!block_on_ready(mem_1.contains_object(&b_b_cid)).unwrap());

    // Fail A: A rolls back P1 and releases the write gate.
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

    // B now acquires the gate, inserts P1 + B_B + R_B, pins, and flushes.
    let published_b = match pub_b.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("publish B should succeed once A releases write gate"),
    };

    // Another flush and an offline read confirm B remains completely intact.
    block_on_ready(mem_1.flush()).unwrap();
    let outcome_b =
        block_on_ready(host_1.read_public_page(published_b.root_ref.cid(), "Edition B", 1))
            .unwrap();
    assert_eq!(outcome_b.as_utf8().unwrap(), shared_text);
    assert_eq!(outcome_b.telemetry.local_hits, 3);

    // Case 2: Reverse order — succeeding publish B enters first, failing
    // publish A waits behind B, then A sees P1 already present and must not
    // delete P1 during A's rollback.
    let mem_2 = Arc::new(MemoryLocalStore::unlimited());
    let store_2 = Arc::new(ControllableStore::new(Arc::clone(&mem_2)));
    let host_2 = net.host(
        HostConfig::new(PeerId::from_static(b"oak-2")),
        111,
        Arc::clone(&store_2) as Arc<dyn LocalStore>,
    );

    let gate_b = store_2.gate_put(b_b_cid.clone());
    store_2.fail_put(
        b_a_cid.clone(),
        LocalStoreError::Io("injected A failure".into()),
    );
    let mut pub_b2 = pin!(host_2.publish_public_collection(&draft_b));
    let mut pub_a2 = pin!(host_2.publish_public_collection(&draft_a));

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
    let outcome_b2 =
        block_on_ready(host_2.read_public_page(published_b2.root_ref.cid(), "Edition B", 1))
            .unwrap();
    assert_eq!(outcome_b2.as_utf8().unwrap(), shared_text);
    assert_eq!(outcome_b2.telemetry.local_hits, 3);

    // Case 3: Concurrent OpportunisticDurable read must not cache or flush
    // uncommitted intermediate publish writes while publish A is in flight.
    let remote_id = PeerId::from_static(b"remote-oak");
    let (_remote_host, _remote_store, remote_pub) =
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
    let mut pub_a3 = pin!(host_3.publish_public_collection(&draft_a));
    let mut read_r = pin!(host_3.read_public_page(remote_pub.root_ref.cid(), "Town History", 7));

    assert!(matches!(pub_a3.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gate_a3.is_entered());
    assert!(block_on_ready(mem_3.contains_object(&p1_cid)).unwrap());
    assert_eq!(mem_3.usage_snapshot().durable_object_bytes, 0);

    // Remote read fetches R1 and waits on the write gate before caching/flushing.
    assert!(matches!(read_r.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(mem_3.usage_snapshot().durable_object_bytes, 0);

    // Fail A: A rolls back P1; then R completes its cache writes and durable flush.
    gate_a3.release_err(LocalStoreError::Io("publish A aborted".into()));
    assert!(matches!(
        pub_a3.as_mut().poll(&mut cx),
        Poll::Ready(Err(PublishError::LocalStore(LocalStoreError::Io(_))))
    ));
    let outcome_r = match read_r.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("read should complete once publish releases write gate"),
    };
    assert_eq!(
        outcome_r.as_utf8().unwrap(),
        "Founded in 1890 beside the cedar river."
    );
    assert!(!block_on_ready(mem_3.contains_object(&p1_cid)).unwrap());
    assert!(!mem_3.usage_snapshot().has_unflushed_changes);
}

#[test]
fn publish_rollback_preserves_preexisting_pins_and_reports_incomplete_cleanup() {
    let net = TestNet::new();
    let draft = CollectionDraft::new().with_book(
        BookDraft::new("Civic Ledger")
            .with_page_text(1, "Page 1 pre-pinned before bytes arrive.")
            .with_page_text(2, "Page 2 unpinned and should be cleaned up."),
    );

    let p1_obj = Page::from_text("Page 1 pre-pinned before bytes arrive.")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    let p2_obj = Page::from_text("Page 2 unpinned and should be cleaned up.")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();

    // Case 1: P1 is pre-pinned while absent. Budget fits P1 + P2 + pin record,
    // so Book write fails with CapacityExceeded. Rollback must preserve P1's
    // pre-existing pin, delete unpinned P2, and report IncompleteRollback.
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
    let err = block_on_ready(host_1.publish_public_collection(&draft)).unwrap_err();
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
    // Pre-existing pin is preserved, P1 remains stored, and unpinned P2 was cleaned up.
    assert!(block_on_ready(mem_1.is_pinned(p1_obj.cid())).unwrap());
    assert!(block_on_ready(mem_1.contains_object(p1_obj.cid())).unwrap());
    assert!(!block_on_ready(mem_1.contains_object(p2_obj.cid())).unwrap());

    // Case 2: Injected I/O errors during rollback unpin_object and delete_object
    // are reported explicitly alongside the original flush error while remaining
    // unpinned objects are still cleaned up.
    let single_draft = CollectionDraft::new()
        .with_book(BookDraft::new("Ledger").with_page_text(1, "Solo page bytes."));
    let (solo_p1_cid, solo_b1_cid, solo_r1_cid) =
        encode_single_book_cids("Ledger", 1, "Solo page bytes.");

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
    let err2 = block_on_ready(host_2.publish_public_collection(&single_draft)).unwrap_err();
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
    // Unpinned B1 had no cleanup fault and was deleted cleanly.
    assert!(!block_on_ready(mem_2.contains_object(&solo_b1_cid)).unwrap());
    assert!(block_on_ready(mem_2.contains_object(&solo_p1_cid)).unwrap());
    assert!(block_on_ready(mem_2.is_pinned(&solo_r1_cid)).unwrap());
}

#[test]
fn read_cancellation_and_shutdown_interrupt_stalled_local_store_operations() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak-src");
    let (_oak, oak_store, published) = net.publish_sample_public(oak_id.clone(), 130, true);
    let r1_cid = published.root_ref.cid().clone();
    let b1_cid = published.book_refs["Town History"].cid().clone();
    let p1_cid = published.page_refs["Town History"][&7].cid().clone();

    let r1_bytes = block_on_ready(oak_store.get_object(&r1_cid)).unwrap();
    let b1_bytes = block_on_ready(oak_store.get_object(&b1_cid)).unwrap();
    let p1_bytes = block_on_ready(oak_store.get_object(&p1_cid)).unwrap();
    let all_bytes_len = (r1_bytes.len() + b1_bytes.len() + p1_bytes.len()) as u64;

    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);

    // 1. Stalled LocalStore::get_object on leaf P1:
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
        let mut fut =
            pin!(host.read_public_page_with_cancel(&r1_cid, "Town History", 7, cancel.clone()));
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
            ReadPageError::Cancelled {
                telemetry: ReadTelemetry {
                    local_hits: 2,
                    remote_fetches: 0,
                    corrupt_rejections: 0,
                    bytes_fetched: 0,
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
        let mut fut = pin!(host.read_public_page(&r1_cid, "Town History", 7));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(gate.is_entered());

        host.shutdown();
        let err = match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap_err(),
            Poll::Pending => panic!("shutdown during get_object should resolve immediately"),
        };
        assert_eq!(
            err,
            ReadPageError::Cancelled {
                telemetry: ReadTelemetry {
                    local_hits: 2,
                    remote_fetches: 0,
                    corrupt_rejections: 0,
                    bytes_fetched: 0,
                },
            }
        );
    }

    // 2. Stalled LocalStore::put_object (opportunistic cache write) on leaf P1:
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
        let gate = store.gate_put(p1_cid.clone());
        let cancel = CancellationToken::new();
        let mut fut =
            pin!(host.read_public_page_with_cancel(&r1_cid, "Town History", 7, cancel.clone()));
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
            ReadPageError::Cancelled {
                telemetry: ReadTelemetry {
                    local_hits: 0,
                    remote_fetches: 3,
                    corrupt_rejections: 0,
                    bytes_fetched: all_bytes_len,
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
        let gate = store.gate_put(r1_cid.clone());
        let mut fut = pin!(host.read_public_page(&r1_cid, "Town History", 7));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(gate.is_entered());

        host.shutdown();
        let err = match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap_err(),
            Poll::Pending => panic!("shutdown during cache put_object should resolve immediately"),
        };
        assert_eq!(
            err,
            ReadPageError::Cancelled {
                telemetry: ReadTelemetry {
                    local_hits: 0,
                    remote_fetches: 1,
                    corrupt_rejections: 0,
                    bytes_fetched: r1_bytes.len() as u64,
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
        let mut fut =
            pin!(host.read_public_page_with_cancel(&r1_cid, "Town History", 7, cancel.clone()));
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
            ReadPageError::Cancelled {
                telemetry: ReadTelemetry {
                    local_hits: 0,
                    remote_fetches: 3,
                    corrupt_rejections: 0,
                    bytes_fetched: all_bytes_len,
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
        let mut fut = pin!(host.read_public_page(&r1_cid, "Town History", 7));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(gate.is_entered());

        host.shutdown();
        let err = match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap_err(),
            Poll::Pending => panic!("shutdown during durable flush should resolve immediately"),
        };
        assert_eq!(
            err,
            ReadPageError::Cancelled {
                telemetry: ReadTelemetry {
                    local_hits: 0,
                    remote_fetches: 3,
                    corrupt_rejections: 0,
                    bytes_fetched: all_bytes_len,
                },
            }
        );
    }
}
