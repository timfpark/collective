use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_host::{
    AccessGrantBuilder, AccessGrantResolver, CachePolicy, DagPathOutcome, DagPathStep,
    DagTraversalError, DraftAccessGrantBuilder, DraftAccessGrantResolver, Host, HostCapabilities,
    HostConfig, OP_GET_OBJECT, ObjectEncryption, PeerClientError, PeerOrder, PublishAccessEnvelope,
    PublishError, PublishOptions, PublishedDag, ReadError, ReadTelemetry, RollbackFailure,
    RollbackOperation, StepError,
};
use collective_object::{
    AccessEnvelope, AccessSlot, Cid, CompressionCodec, DecodedObject, EncodedObject, FormatPolicy,
    ObjectBounds, ObjectError, ObjectKey, ObjectRef, WriteEncryption, canonical_links_from_refs,
    decode_access_envelope_object, decode_object_ref_prefix, decode_uvarint, encode_object,
    encode_object_ref_into, encode_uvarint,
};
use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20RngSource, Clock, CryptoRng, DurationNs, ManualClock,
    RngSource, SpawnError, TaskAbortHandle, TaskGroup, TaskJoinError, TaskSpawner,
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

// ---------------------------------------------------------------------------
// Generic schema-agnostic test DAG fixture (opaque leaves + labeled branches)
// ---------------------------------------------------------------------------

const TEST_NODE_LEAF: u8 = 0x01;
const TEST_NODE_BRANCH: u8 = 0x02;

#[derive(Clone, Debug, PartialEq, Eq)]
enum TestNode {
    Leaf(Vec<u8>),
    Branch(BTreeMap<String, ObjectRef>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum TestNavError {
    MissingChild(String),
    UnexpectedLeaf,
    UnexpectedBranch,
}

fn encode_test_node_payload(node: &TestNode) -> Vec<u8> {
    let mut out = Vec::new();
    match node {
        TestNode::Leaf(data) => {
            out.push(TEST_NODE_LEAF);
            encode_uvarint(data.len() as u64, &mut out);
            out.extend_from_slice(data);
        }
        TestNode::Branch(children) => {
            out.push(TEST_NODE_BRANCH);
            encode_uvarint(children.len() as u64, &mut out);
            for (label, child_ref) in children {
                encode_uvarint(label.len() as u64, &mut out);
                out.extend_from_slice(label.as_bytes());
                encode_object_ref_into(child_ref, &mut out);
            }
        }
    }
    out
}

fn decode_test_node(decoded: &DecodedObject) -> Result<TestNode, ObjectError> {
    let bytes = decoded.entity_bytes();
    let (&tag, rest) = bytes.split_first().ok_or(ObjectError::MalformedEncoding {
        detail: "empty test node payload",
    })?;
    match tag {
        TEST_NODE_LEAF => {
            let (len, tail) = decode_uvarint(rest)?;
            if len as usize != tail.len() {
                return Err(ObjectError::MalformedEncoding {
                    detail: "leaf payload length mismatch",
                });
            }
            decoded.verify_required_links(std::iter::empty::<&Cid>())?;
            Ok(TestNode::Leaf(tail.to_vec()))
        }
        TEST_NODE_BRANCH => {
            let (count, mut rem) = decode_uvarint(rest)?;
            let mut children = BTreeMap::new();
            for _ in 0..count {
                let (label_len, after_len) = decode_uvarint(rem)?;
                let label_len = label_len as usize;
                if after_len.len() < label_len {
                    return Err(ObjectError::MalformedEncoding {
                        detail: "truncated branch label",
                    });
                }
                let label = std::str::from_utf8(&after_len[..label_len])
                    .map_err(|_| ObjectError::MalformedEncoding {
                        detail: "invalid UTF-8 branch label",
                    })?
                    .to_owned();
                let (child_ref, after_ref) = decode_object_ref_prefix(&after_len[label_len..])?;
                children.insert(label, child_ref);
                rem = after_ref;
            }
            if !rem.is_empty() {
                return Err(ObjectError::MalformedEncoding {
                    detail: "trailing bytes in test branch payload",
                });
            }
            decoded.verify_required_refs(children.values())?;
            Ok(TestNode::Branch(children))
        }
        _ => Err(ObjectError::MalformedEncoding {
            detail: "unknown test node tag",
        }),
    }
}

fn encode_leaf_object(payload: &[u8]) -> EncodedObject {
    encode_object(
        &[],
        &encode_test_node_payload(&TestNode::Leaf(payload.to_vec())),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode test leaf")
}

struct SampleDag {
    published: PublishedDag,
    branch_refs: BTreeMap<String, ObjectRef>,
    leaf_refs: BTreeMap<String, BTreeMap<String, ObjectRef>>,
}

struct BuiltSampleDag {
    objects: Vec<EncodedObject>,
    root_ref: ObjectRef,
    branch_refs: BTreeMap<String, ObjectRef>,
    leaf_refs: BTreeMap<String, BTreeMap<String, ObjectRef>>,
}

type BranchSpec<'a> = (&'a str, &'a [(&'a str, &'a [u8])]);

fn build_sample_dag_objects(
    host: &Host,
    encryption: ObjectEncryption,
    leaf_compression: CompressionCodec,
) -> BuiltSampleDag {
    let mut objects = Vec::new();
    let mut branch_refs = BTreeMap::new();
    let mut leaf_refs = BTreeMap::new();

    let spec: [BranchSpec<'_>; 2] = [
        (
            "branch-a",
            &[
                ("slot-0", b"payload-alpha-zero-1890"),
                ("slot-1", b"payload-alpha-one-1894"),
            ],
        ),
        ("branch-b", &[("slot-0", b"payload-beta-zero-watershed")]),
    ];

    for (branch_name, leaves) in spec {
        let mut this_leaves = BTreeMap::new();
        for &(leaf_name, data) in leaves {
            let payload = encode_test_node_payload(&TestNode::Leaf(data.to_vec()));
            let (enc, obj_ref) = host
                .encode_object(&[], &payload, leaf_compression, encryption)
                .unwrap();
            objects.push(enc);
            this_leaves.insert(leaf_name.to_owned(), obj_ref);
        }
        let branch_links = canonical_links_from_refs(this_leaves.values());
        let branch_payload = encode_test_node_payload(&TestNode::Branch(this_leaves.clone()));
        let (enc_branch, branch_ref) = host
            .encode_object(
                &branch_links,
                &branch_payload,
                CompressionCodec::NONE,
                encryption,
            )
            .unwrap();
        objects.push(enc_branch);
        branch_refs.insert(branch_name.to_owned(), branch_ref);
        leaf_refs.insert(branch_name.to_owned(), this_leaves);
    }

    let root_links = canonical_links_from_refs(branch_refs.values());
    let root_payload = encode_test_node_payload(&TestNode::Branch(branch_refs.clone()));
    let (enc_root, root_ref) = host
        .encode_object(
            &root_links,
            &root_payload,
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();
    objects.push(enc_root);

    BuiltSampleDag {
        objects,
        root_ref,
        branch_refs,
        leaf_refs,
    }
}

fn path_step<'a>(
    labels: &'a [&'a str],
) -> impl FnMut(
    usize,
    &ObjectRef,
    DecodedObject,
) -> Result<DagPathStep<Vec<u8>>, StepError<TestNavError>>
+ 'a {
    move |depth, _obj_ref, decoded| {
        let node = decode_test_node(&decoded).map_err(StepError::InvalidObject)?;
        if depth < labels.len() {
            match node {
                TestNode::Branch(children) => {
                    let wanted = labels[depth];
                    let child = children
                        .get(wanted)
                        .ok_or_else(|| {
                            StepError::Application(TestNavError::MissingChild(wanted.to_owned()))
                        })?
                        .clone();
                    Ok(DagPathStep::Next(child))
                }
                TestNode::Leaf(_) => Err(StepError::Application(TestNavError::UnexpectedLeaf)),
            }
        } else {
            match node {
                TestNode::Leaf(data) => Ok(DagPathStep::Done(data)),
                TestNode::Branch(_) => Err(StepError::Application(TestNavError::UnexpectedBranch)),
            }
        }
    }
}

async fn resolve_labels(
    host: &Host,
    root: &ObjectRef,
    labels: &[&str],
) -> Result<DagPathOutcome<Vec<u8>>, DagTraversalError<TestNavError>> {
    host.resolve_dag_path(root, path_step(labels)).await
}

async fn resolve_labels_with_cancel(
    host: &Host,
    root: &ObjectRef,
    labels: &[&str],
    cancel: CancellationToken,
) -> Result<DagPathOutcome<Vec<u8>>, DagTraversalError<TestNavError>> {
    host.resolve_dag_path_with_cancel(root, cancel, path_step(labels))
        .await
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
    ) -> (Host, Arc<MemoryLocalStore>, SampleDag) {
        let store = Arc::new(MemoryLocalStore::unlimited());
        let host = if register {
            self.register_host(HostConfig::new(peer_id), seed, Arc::clone(&store))
        } else {
            self.host(HostConfig::new(peer_id), seed, Arc::clone(&store))
        };
        let built =
            build_sample_dag_objects(&host, ObjectEncryption::Public, CompressionCodec::NONE);
        let published =
            block_on_ready(host.publish_dag(built.objects, built.root_ref, &PublishOptions::new()))
                .unwrap();
        (
            host,
            store,
            SampleDag {
                published,
                branch_refs: built.branch_refs,
                leaf_refs: built.leaf_refs,
            },
        )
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
    let (oak, oak_store, dag) = net.publish_sample_public(PeerId::from_static(b"oak"), 7, false);
    let published = &dag.published;

    // Publish wrote 3 leaves + 2 branches + 1 root = 6 distinct objects, pinned root, and flushed durably.
    assert_eq!(published.objects_written, 6);
    assert!(published.root_ref.is_public());
    assert!(published.access_envelope.is_none());
    let usage = block_on_ready(oak_store.storage_usage()).unwrap();
    assert!(!usage.has_unflushed_changes);
    assert_eq!(usage.durable_object_bytes, published.bytes_written);
    assert!(block_on_ready(oak_store.is_pinned(published.root_ref.cid())).unwrap());

    // Direct local fetch_object_bytes and read_object succeed offline with 0 peer requests.
    let fetched_root = block_on_ready(oak.fetch_object_bytes(published.root_ref.cid())).unwrap();
    assert_eq!(fetched_root.cid, *published.root_ref.cid());
    assert_eq!(fetched_root.links().len(), 2);
    assert_eq!(fetched_root.telemetry.local_hits, 1);
    assert_eq!(fetched_root.telemetry.remote_fetches, 0);

    let read_root = block_on_ready(oak.read_object(&published.root_ref)).unwrap();
    assert_eq!(read_root.cid, *published.root_ref.cid());
    assert_eq!(read_root.links().len(), 2);
    assert_eq!(read_root.telemetry.local_hits, 1);
    assert_eq!(read_root.telemetry.remote_fetches, 0);

    // Retained local DAG path read succeeds completely offline (and even when peers are configured) with 0 peer requests.
    for peers in [vec![], vec![PeerId::from_static(b"remote-peer")]] {
        oak.set_known_peers(peers);
        let outcome = block_on_ready(resolve_labels(
            &oak,
            &published.root_ref,
            &["branch-a", "slot-0"],
        ))
        .unwrap();
        assert_eq!(outcome.value, b"payload-alpha-zero-1890");
        assert_eq!(
            outcome.path_cids,
            vec![
                published.root_ref.cid().clone(),
                dag.branch_refs["branch-a"].cid().clone(),
                dag.leaf_refs["branch-a"]["slot-0"].cid().clone(),
            ]
        );
        assert_eq!(outcome.envelope_cid, None);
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
    let err = block_on_ready(resolve_labels(
        &pine,
        &published.root_ref,
        &["branch-a", "slot-0"],
    ))
    .unwrap_err();
    assert!(err.is_unavailable_locally());
    assert_eq!(
        err,
        DagTraversalError::Read {
            depth: 0,
            source: ReadError::UnavailableLocally {
                cid: published.root_ref.cid().clone(),
                telemetry: ReadTelemetry::default(),
            },
        }
    );
    assert_eq!(
        block_on_ready(pine.fetch_object_bytes(published.root_ref.cid())).unwrap_err(),
        ReadError::UnavailableLocally {
            cid: published.root_ref.cid().clone(),
            telemetry: ReadTelemetry::default(),
        }
    );
    assert_eq!(
        block_on_ready(pine.read_object(&published.root_ref)).unwrap_err(),
        ReadError::UnavailableLocally {
            cid: published.root_ref.cid().clone(),
            telemetry: ReadTelemetry::default(),
        }
    );
    assert!(net.transport.recorded_calls().is_empty());

    // Partial local retention offline (root + branch-a held locally, leaf absent): still UnavailableLocally.
    let r1_raw = block_on_ready(oak_store.get_object(published.root_ref.cid())).unwrap();
    let b1_cid = dag.branch_refs["branch-a"].cid();
    let b1_raw = block_on_ready(oak_store.get_object(b1_cid)).unwrap();
    let p1_cid = dag.leaf_refs["branch-a"]["slot-0"].cid();
    block_on_ready(pine_store.put_object(published.root_ref.cid(), r1_raw)).unwrap();
    block_on_ready(pine_store.put_object(b1_cid, b1_raw)).unwrap();

    let expected_partial = DagTraversalError::Read {
        depth: 2,
        source: ReadError::UnavailableLocally {
            cid: p1_cid.clone(),
            telemetry: ReadTelemetry {
                local_hits: 2,
                remote_fetches: 0,
                corrupt_rejections: 0,
                bytes_fetched: 0,
            },
        },
    };
    assert_eq!(
        block_on_ready(resolve_labels(
            &pine,
            &published.root_ref,
            &["branch-a", "slot-0"]
        ))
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
        block_on_ready(resolve_labels(
            &pine,
            &published.root_ref,
            &["branch-a", "slot-0"]
        ))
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

    let (_oak, oak_store, dag) =
        net.publish_sample_public(PeerId::from_static(b"oak-publisher"), 11, false);
    let r1_ref = dag.published.root_ref.clone();
    let r1_cid = r1_ref.cid().clone();
    let b1_cid = dag.branch_refs["branch-a"].cid().clone();
    let p1_cid = dag.leaf_refs["branch-a"]["slot-0"].cid().clone();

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

    let outcome = block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-0"])).unwrap();
    assert_eq!(outcome.value, b"payload-alpha-zero-1890");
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
    let cached = block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-0"])).unwrap();
    assert_eq!(cached.value, outcome.value);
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
    let (_oak, oak_store, dag) = net.publish_sample_public(PeerId::from_static(b"oak"), 21, false);
    let r1_ref = dag.published.root_ref.clone();
    let r1_cid = r1_ref.cid().clone();
    let b1_cid = dag.branch_refs["branch-a"].cid().clone();
    let p1_cid = dag.leaf_refs["branch-a"]["slot-0"].cid().clone();

    let r1_bytes = block_on_ready(oak_store.get_object(&r1_cid)).unwrap();
    let b1_bytes = block_on_ready(oak_store.get_object(&b1_cid)).unwrap();

    // Peer holds root and branch-a, but NOT leaf slot-0.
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

    let err = block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-0"])).unwrap_err();
    assert_eq!(
        err,
        DagTraversalError::Read {
            depth: 2,
            source: ReadError::FetchFailed {
                cid: p1_cid.clone(),
                last_error: PeerClientError::Transport(TransportError::NotFound),
                telemetry: ReadTelemetry {
                    local_hits: 0,
                    remote_fetches: 2,
                    corrupt_rejections: 0,
                    bytes_fetched: (r1_bytes.len() + b1_bytes.len()) as u64,
                },
            },
        }
    );
    assert!(!block_on_ready(pine_store.contains_object(&p1_cid)).unwrap());

    // Hostile peer returning corrupt leaf still fails cleanly and never stores corrupt bytes.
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
        block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-0"])).unwrap_err();
    match &corrupt_err {
        DagTraversalError::Read {
            depth: 2,
            source:
                ReadError::FetchFailed {
                    cid,
                    last_error,
                    telemetry,
                },
        } => {
            assert_eq!(*cid, p1_cid);
            assert!(last_error.is_integrity_mismatch());
            assert_eq!(telemetry.local_hits, 2);
            assert_eq!(telemetry.remote_fetches, 0);
            assert_eq!(telemetry.corrupt_rejections, 1);
            assert_eq!(telemetry.bytes_fetched, 0);
        }
        other => panic!("expected Read(FetchFailed with IntegrityMismatch), got {other:?}"),
    }
    assert!(!block_on_ready(pine_store.contains_object(&p1_cid)).unwrap());
    assert!(!block_on_ready(pine_store.contains_object(&corrupt_p1_cid)).unwrap());

    // Missing child labels return caller Callback errors with exact depth and CID.
    let no_branch = block_on_ready(resolve_labels(
        &pine,
        &r1_ref,
        &["no-such-branch", "slot-0"],
    ))
    .unwrap_err();
    assert!(matches!(
        no_branch,
        DagTraversalError::Callback {
            depth: 0,
            ref cid,
            error: TestNavError::MissingChild(ref label),
            ..
        } if cid == &r1_cid && label == "no-such-branch"
    ));
    let no_leaf =
        block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-99"])).unwrap_err();
    assert!(matches!(
        no_leaf,
        DagTraversalError::Callback {
            depth: 1,
            ref cid,
            error: TestNavError::MissingChild(ref label),
            ..
        } if cid == &b1_cid && label == "slot-99"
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

    let built = build_sample_dag_objects(&oak, ObjectEncryption::Keyed, CompressionCodec::DRAFT_V1);
    let options = PublishOptions::new().with_access_envelope(env_spec);
    let published =
        block_on_ready(oak.publish_dag(built.objects, built.root_ref, &options)).unwrap();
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

    // Blind host without any decryption key can still fetch_object_bytes for
    // encrypted root and read its visible links.
    let blind = net.host(
        HostConfig::new(PeerId::from_static(b"blind-host")).with_known_peers([oak_id.clone()]),
        41,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let blind_root = block_on_ready(blind.fetch_object_bytes(published.root_ref.cid())).unwrap();
    assert_eq!(blind_root.links().len(), 2);
    assert_eq!(blind_root.telemetry.remote_fetches, 1);

    // Authorized recipient Pine knows ONLY the envelope CID (E1) and its own
    // recipient key — never the publisher's returned `published.root_ref`.
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine")).with_known_peers([oak_id.clone()]),
        43,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let resolver_a = DraftAccessGrantResolver::new(reader_a_key);
    let resolved =
        block_on_ready(pine.resolve_access_envelope(&published_env.cid, &resolver_a)).unwrap();
    assert_eq!(resolved.root_ref, published.root_ref);
    assert_eq!(resolved.envelope_cid, published_env.cid);
    assert_eq!(resolved.telemetry.remote_fetches, 1);

    let root_obj = block_on_ready(pine.read_object(&resolved.root_ref)).unwrap();
    assert_eq!(root_obj.cid, *published.root_ref.cid());
    assert_eq!(root_obj.telemetry.remote_fetches, 1);

    let outcome = block_on_ready(resolve_labels(
        &pine,
        &resolved.root_ref,
        &["branch-a", "slot-1"],
    ))
    .unwrap();
    assert_eq!(outcome.value, b"payload-alpha-one-1894");
    assert_eq!(outcome.telemetry.local_hits, 1);
    assert_eq!(outcome.telemetry.remote_fetches, 2);
    assert_eq!(outcome.telemetry.corrupt_rejections, 0);

    // Second authorized recipient reads root via read_object_via_envelope and
    // traverses end-to-end via resolve_dag_path_via_envelope starting from E1.
    let cedar = net.host(
        HostConfig::new(PeerId::from_static(b"cedar")).with_known_peers([oak_id.clone()]),
        44,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let resolver_b = DraftAccessGrantResolver::new(reader_b_key.clone());
    let via_env = block_on_ready(cedar.resolve_dag_path_via_envelope(
        &published_env.cid,
        &resolver_b,
        path_step(&["branch-a", "slot-0"]),
    ))
    .unwrap();
    assert_eq!(via_env.value, b"payload-alpha-zero-1890");
    assert_eq!(via_env.envelope_cid, Some(published_env.cid.clone()));
    assert_eq!(via_env.telemetry.remote_fetches, 4);
    assert_eq!(via_env.telemetry.corrupt_rejections, 0);

    let maple = net.host(
        HostConfig::new(PeerId::from_static(b"maple")).with_known_peers([oak_id]),
        45,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let root_via_env = block_on_ready(maple.read_object_via_envelope(
        &published_env.cid,
        &DraftAccessGrantResolver::new(reader_b_key),
    ))
    .unwrap();
    assert_eq!(root_via_env.cid, *published.root_ref.cid());
    assert_eq!(root_via_env.telemetry.remote_fetches, 2);

    // Unauthorized recipient fails envelope resolution with MissingPermission.
    let outsider_resolver = DraftAccessGrantResolver::new(outsider_key);
    assert!(matches!(
        block_on_ready(pine.resolve_access_envelope(&published_env.cid, &outsider_resolver))
            .unwrap_err(),
        ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        }
    ));
    assert!(matches!(
        block_on_ready(pine.resolve_dag_path_via_envelope(
            &published_env.cid,
            &outsider_resolver,
            path_step(&["branch-a", "slot-0"]),
        ))
        .unwrap_err(),
        DagTraversalError::AccessEnvelope(ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        })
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
    let public_root = ObjectRef::public(published.root_ref.cid().clone());
    assert!(matches!(
        block_on_ready(pine.read_object(&public_root)).unwrap_err(),
        ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        }
    ));
    let wrong_ref = ObjectRef::keyed(
        published.root_ref.cid().clone(),
        ObjectKey::from_array([0xAA; 32]),
    );
    assert!(matches!(
        block_on_ready(pine.read_object(&wrong_ref)).unwrap_err(),
        ReadError::Object {
            source: ObjectError::DecryptionFailed,
            ..
        }
    ));
}

#[test]
fn bounded_retries_with_clock_backoff_on_timed_out_and_overloaded_then_failover() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let (_oak, _oak_store, dag) = net.publish_sample_public(oak_id.clone(), 50, true);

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
        resolve_labels(&pine, &dag.published.root_ref, &["branch-b", "slot-0"]),
    )
    .unwrap();
    assert_eq!(outcome.value, b"payload-beta-zero-watershed");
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
        let _ = block_on_ready(host.fetch_object_bytes(&missing));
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
    let (_oak, _oak_store, dag) = net.publish_sample_public(oak_id.clone(), 61, true);
    let root_ref = &dag.published.root_ref;

    let pinned_obj = encode_leaf_object(b"local-pinned-artifact");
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
    let outcome = block_on_ready(resolve_labels(&pine, root_ref, &["branch-a", "slot-0"])).unwrap();
    assert_eq!(outcome.value, b"payload-alpha-zero-1890");
    assert_eq!(outcome.telemetry.remote_fetches, 3);
    assert!(block_on_ready(pine_store.is_pinned(pinned_obj.cid())).unwrap());
    assert_eq!(
        block_on_ready(pine_store.get_object(pinned_obj.cid()))
            .unwrap()
            .as_ref(),
        pinned_obj.raw_bytes()
    );
    assert!(!block_on_ready(pine_store.contains_object(root_ref.cid())).unwrap());

    // CachePolicy::Disabled skips caching; OpportunisticDurable flushes cached reads durably.
    let nocache_store = Arc::new(MemoryLocalStore::unlimited());
    let nocache = net.host(
        HostConfig::new(PeerId::from_static(b"nocache"))
            .with_known_peers([oak_id.clone()])
            .with_cache_policy(CachePolicy::Disabled),
        63,
        Arc::clone(&nocache_store),
    );
    block_on_ready(resolve_labels(&nocache, root_ref, &["branch-a", "slot-0"])).unwrap();
    assert!(!block_on_ready(nocache_store.contains_object(root_ref.cid())).unwrap());

    let durable_store = Arc::new(MemoryLocalStore::unlimited());
    let durable = net.host(
        HostConfig::new(PeerId::from_static(b"durable"))
            .with_known_peers([oak_id])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        64,
        Arc::clone(&durable_store),
    );
    block_on_ready(resolve_labels(&durable, root_ref, &["branch-a", "slot-0"])).unwrap();
    let usage = block_on_ready(durable_store.storage_usage()).unwrap();
    assert!(!usage.has_unflushed_changes);
    assert!(usage.durable_object_bytes > 0);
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
fn writer_fault_link_mismatch_is_not_cached_and_does_not_penalize_serving_peer() {
    let net = TestNet::new();
    let leaf = encode_leaf_object(b"leaf-1");
    let mut bad_branch_children = BTreeMap::new();
    bad_branch_children.insert("slot-0".to_owned(), ObjectRef::public(leaf.cid().clone()));
    let bad_branch_obj = encode_object(
        &[], // omitted required link -> Step 6 LinkMismatch
        &encode_test_node_payload(&TestNode::Branch(bad_branch_children)),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let mut root_children = BTreeMap::new();
    root_children.insert(
        "broken".to_owned(),
        ObjectRef::public(bad_branch_obj.cid().clone()),
    );
    let root_links = canonical_links_from_refs(root_children.values());
    let root_obj = encode_object(
        &root_links,
        &encode_test_node_payload(&TestNode::Branch(root_children)),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    let server_id = PeerId::from_static(b"honest-server");
    let backup_id = PeerId::from_static(b"backup-server");
    let server_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(server_store.put_object(root_obj.cid(), Arc::from(root_obj.raw_bytes())))
        .unwrap();
    block_on_ready(
        server_store.put_object(bad_branch_obj.cid(), Arc::from(bad_branch_obj.raw_bytes())),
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

    let err = block_on_ready(resolve_labels(
        &pine,
        &root_obj.public_ref(),
        &["broken", "slot-0"],
    ))
    .unwrap_err();
    match &err {
        DagTraversalError::Read {
            depth: 1,
            source:
                ReadError::Object {
                    cid,
                    source,
                    telemetry,
                },
        } => {
            assert_eq!(cid, bad_branch_obj.cid());
            assert!(matches!(source, ObjectError::LinkMismatch { .. }));
            assert_eq!(telemetry.corrupt_rejections, 0);
            assert_eq!(telemetry.remote_fetches, 2);
        }
        other => panic!("expected Read(depth=1, Object(LinkMismatch)), got {other:?}"),
    }
    assert!(
        net.transport
            .recorded_calls()
            .iter()
            .all(|c| c.peer == server_id)
    );
    assert!(!block_on_ready(pine_store.contains_object(bad_branch_obj.cid())).unwrap());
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
fn malformed_response_fails_over_immediately_and_taints_peer_while_unverifiable_cid_skips_network()
{
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let oak_store = Arc::new(MemoryLocalStore::unlimited());
    let oak = net.register_host(HostConfig::new(oak_id.clone()), 101, Arc::clone(&oak_store));
    let built = build_sample_dag_objects(&oak, ObjectEncryption::Public, CompressionCodec::NONE);
    let published = block_on_ready(oak.publish_dag(
        built.objects,
        built.root_ref,
        &PublishOptions::new().with_pin_roots(false),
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
        block_on_ready(pine.fetch_object_bytes(&unknown_cid)).unwrap_err(),
        ReadError::Object {
            source: ObjectError::UnsupportedHashAlgorithm { .. },
            ..
        }
    ));
    assert!(net.transport.recorded_calls().is_empty());

    // MalformedResponse triggers immediate failover (0 retries) and taints the peer for subsequent hops.
    let outcome = block_on_ready(resolve_labels(
        &pine,
        &published.root_ref,
        &["branch-a", "slot-0"],
    ))
    .unwrap();
    assert_eq!(outcome.value, b"payload-alpha-zero-1890");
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

fn encode_three_level_chain(label: &str, leaf_bytes: &[u8]) -> (Vec<EncodedObject>, Cid, Cid, Cid) {
    let leaf_obj = encode_leaf_object(leaf_bytes);
    let mut mid_children = BTreeMap::new();
    mid_children.insert(format!("{label}-slot"), leaf_obj.public_ref());
    let mid_links = canonical_links_from_refs(mid_children.values());
    let mid_obj = encode_object(
        &mid_links,
        &encode_test_node_payload(&TestNode::Branch(mid_children)),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let mut root_children = BTreeMap::new();
    root_children.insert(label.to_owned(), mid_obj.public_ref());
    let root_links = canonical_links_from_refs(root_children.values());
    let root_obj = encode_object(
        &root_links,
        &encode_test_node_payload(&TestNode::Branch(root_children)),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let leaf_cid = leaf_obj.cid().clone();
    let mid_cid = mid_obj.cid().clone();
    let root_cid = root_obj.cid().clone();
    (
        vec![leaf_obj, mid_obj, root_obj],
        leaf_cid,
        mid_cid,
        root_cid,
    )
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

#[test]
fn write_object_write_objects_and_publish_dag_enforce_bounds_policy_and_envelope_rules() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::from_static(b"writer")),
        140,
        Arc::clone(&store),
    );

    // 1. write_object stores, optionally pins, and flushes public and keyed objects.
    let pub_written = block_on_ready(host.write_object(
        &[],
        b"generic-public-payload",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ))
    .unwrap();
    assert!(pub_written.object_ref.is_public());
    assert!(block_on_ready(store.is_pinned(pub_written.object_ref.cid())).unwrap());
    assert!(
        !block_on_ready(store.storage_usage())
            .unwrap()
            .has_unflushed_changes
    );

    let keyed_written = block_on_ready(host.write_object(
        &[],
        b"generic-keyed-payload",
        CompressionCodec::DRAFT_V1,
        ObjectEncryption::Keyed,
        false,
    ))
    .unwrap();
    assert!(keyed_written.object_ref.is_keyed());
    assert!(!block_on_ready(store.is_pinned(keyed_written.object_ref.cid())).unwrap());
    let decoded_keyed = block_on_ready(host.read_object(&keyed_written.object_ref)).unwrap();
    assert_eq!(decoded_keyed.entity_bytes(), b"generic-keyed-payload");

    // 2. write_objects deduplicates objects and pins and validates host bounds/policy.
    let leaf_a = encode_leaf_object(b"batch-a");
    let leaf_b = encode_leaf_object(b"batch-b");
    let batch = block_on_ready(host.write_objects(
        vec![leaf_a.clone(), leaf_a.clone(), leaf_b.clone()],
        &[leaf_b.cid().clone(), leaf_b.cid().clone()],
    ))
    .unwrap();
    assert_eq!(batch.objects_written, 2);
    assert_eq!(
        batch.bytes_written,
        (leaf_a.raw_bytes().len() + leaf_b.raw_bytes().len()) as u64
    );
    assert!(block_on_ready(store.is_pinned(leaf_b.cid())).unwrap());
    assert!(!block_on_ready(store.is_pinned(leaf_a.cid())).unwrap());

    // 3. Tight-bounds host rejects oversized pre-encoded objects before touching LocalStore.
    let tight_store = Arc::new(MemoryLocalStore::unlimited());
    let tight_host = net.host(
        HostConfig::new(PeerId::from_static(b"tight-writer")).with_bounds(ObjectBounds {
            max_raw_object_bytes: 64,
            ..ObjectBounds::DRAFT_DEFAULT
        }),
        141,
        Arc::clone(&tight_store),
    );
    let oversized = encode_leaf_object(&[0xAB; 128]);
    assert!(matches!(
        block_on_ready(tight_host.write_objects(vec![oversized], &[])).unwrap_err(),
        PublishError::Object(ObjectError::RawObjectTooLarge { .. })
    ));
    assert_eq!(
        block_on_ready(tight_store.storage_usage())
            .unwrap()
            .live_bytes(),
        0
    );

    // 4. publish_dag rejects AccessEnvelope for a non-keyed root_ref without touching LocalStore.
    let env_spec = PublishAccessEnvelope::for_draft_recipients([ObjectKey::from_array([0x55; 32])]);
    let pub_leaf = encode_leaf_object(b"public-root");
    let err = block_on_ready(tight_host.publish_dag(
        vec![pub_leaf.clone()],
        pub_leaf.public_ref(),
        &PublishOptions::new().with_access_envelope(env_spec),
    ))
    .unwrap_err();
    assert!(matches!(
        err,
        PublishError::Object(ObjectError::MalformedEncoding { .. })
    ));
    assert_eq!(
        block_on_ready(tight_store.storage_usage())
            .unwrap()
            .live_bytes(),
        0
    );

    // 5. publish_dag rejects an unverifiable root_ref even with an empty batch.
    let unknown_root_cid = Cid::from_parts(
        collective_object::CidVersion::DRAFT_V1,
        collective_object::HashAlgorithm::from_u8(0x99),
        &[0xCD; 32],
    )
    .unwrap();
    assert!(matches!(
        block_on_ready(host.publish_dag(
            Vec::new(),
            ObjectRef::public(unknown_root_cid),
            &PublishOptions::new(),
        ))
        .unwrap_err(),
        PublishError::Object(ObjectError::UnsupportedHashAlgorithm { .. })
    ));
}

#[test]
fn traverse_dag_subtree_and_blind_fetch_dag_subtree_bytes_handle_diamonds_shards_and_cycles() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak-diamond");
    let oak_store = Arc::new(MemoryLocalStore::unlimited());
    let oak = net.register_host(HostConfig::new(oak_id.clone()), 150, Arc::clone(&oak_store));

    // Build an encrypted diamond DAG:
    //   root -> [left, right]
    //   left -> [shared]
    //   right -> [shared]
    let (enc_shared, shared_ref) = oak
        .encode_object(
            &[],
            &encode_test_node_payload(&TestNode::Leaf(b"diamond-shared-leaf".to_vec())),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();

    let mut left_children = BTreeMap::new();
    left_children.insert("only".to_owned(), shared_ref.clone());
    let (enc_left, left_ref) = oak
        .encode_object(
            &canonical_links_from_refs(left_children.values()),
            &encode_test_node_payload(&TestNode::Branch(left_children)),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();

    let mut right_children = BTreeMap::new();
    right_children.insert("alias".to_owned(), shared_ref.clone());
    let (enc_right, right_ref) = oak
        .encode_object(
            &canonical_links_from_refs(right_children.values()),
            &encode_test_node_payload(&TestNode::Branch(right_children)),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();

    let mut root_children = BTreeMap::new();
    root_children.insert("left".to_owned(), left_ref.clone());
    root_children.insert("right".to_owned(), right_ref.clone());
    let (enc_root, root_ref) = oak
        .encode_object(
            &canonical_links_from_refs(root_children.values()),
            &encode_test_node_payload(&TestNode::Branch(root_children)),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();

    let reader_key = ObjectKey::from_array([0x33; 32]);
    let published = block_on_ready(oak.publish_dag(
        vec![enc_shared, enc_left, enc_right, enc_root],
        root_ref.clone(),
        &PublishOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            reader_key.clone(),
        ])),
    ))
    .unwrap();
    let env_cid = published.access_envelope.as_ref().unwrap().cid.clone();

    // 1. Reader subtree traversal via AccessEnvelope deduplicates the shared diamond leaf.
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine-reader")).with_known_peers([oak_id.clone()]),
        151,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let mut collected_leaves: Vec<Vec<u8>> = Vec::new();
    let subtree = block_on_ready(pine.traverse_dag_subtree_via_envelope(
        &env_cid,
        &DraftAccessGrantResolver::new(reader_key),
        |_depth, _obj_ref, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(bytes) => {
                    collected_leaves.push(bytes);
                    Ok(Vec::new())
                }
                TestNode::Branch(children) => Ok(children.into_values().collect()),
            }
        },
    ))
    .unwrap();
    assert_eq!(subtree.envelope_cid, Some(env_cid));
    assert_eq!(subtree.visited_cids.len(), 4);
    assert_eq!(collected_leaves, vec![b"diamond-shared-leaf".to_vec()]);
    // 1 envelope + 4 distinct DAG objects = 5 remote fetches (shared leaf fetched only once).
    assert_eq!(subtree.telemetry.remote_fetches, 5);

    // 2. Blind host fetch_dag_subtree_bytes follows visible links of encrypted DAG with ZERO keys.
    let blind_store = Arc::new(MemoryLocalStore::unlimited());
    let blind = net.host(
        HostConfig::new(PeerId::from_static(b"blind-replica"))
            .with_known_peers([oak_id.clone()])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        152,
        Arc::clone(&blind_store),
    );
    let full_blind = block_on_ready(blind.fetch_dag_subtree_bytes(root_ref.cid(), None)).unwrap();
    assert!(full_blind.complete);
    assert_eq!(full_blind.visited_cids.len(), 4);
    assert_eq!(full_blind.telemetry.remote_fetches, 4);
    assert_eq!(blind_store.durable_object_cids().len(), 4);

    // Bounded shard fetch stops at max_objects and reports complete = false.
    let shard_host = net.host(
        HostConfig::new(PeerId::from_static(b"shard-replica")).with_known_peers([oak_id.clone()]),
        153,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let shard =
        block_on_ready(shard_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(2))).unwrap();
    assert!(!shard.complete);
    assert_eq!(shard.visited_cids.len(), 2);
    assert_eq!(shard.telemetry.remote_fetches, 2);

    // Exact-count bound on a 4-object diamond DAG still reports complete = true
    // because duplicate links to the already-visited shared leaf are skipped.
    let exact_shard_host = net.host(
        HostConfig::new(PeerId::from_static(b"exact-shard-replica")).with_known_peers([oak_id]),
        154,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let exact_shard =
        block_on_ready(exact_shard_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(4))).unwrap();
    assert!(exact_shard.complete);
    assert_eq!(exact_shard.visited_cids.len(), 4);
    assert_eq!(exact_shard.telemetry.remote_fetches, 4);

    // 3. Conflicting ObjectRef for an already-visited diamond child fails with DecryptionFailed.
    let bad_key = ObjectKey::from_array([0xEE; 32]);
    let conflicting_ref = ObjectRef::keyed(shared_ref.cid().clone(), bad_key);
    let conflict_err =
        block_on_ready(pine.traverse_dag_subtree(&root_ref, |depth, _r, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => Ok(Vec::new()),
                TestNode::Branch(children) => {
                    let mut next: Vec<ObjectRef> = children.into_values().collect();
                    if depth == 1 && next[0].cid() == shared_ref.cid() {
                        // Inject a conflicting key for the already-visited diamond leaf on the second branch.
                        next.push(conflicting_ref.clone());
                    }
                    Ok(next)
                }
            }
        }))
        .unwrap_err();
    assert!(matches!(
        conflict_err,
        DagTraversalError::Read {
            depth: 2,
            source: ReadError::Object {
                source: ObjectError::DecryptionFailed,
                ..
            },
        }
    ));

    // 4. Cycle in resolve_dag_path callback is rejected cleanly without infinite recursion.
    let cycle_err = block_on_ready(pine.resolve_dag_path(
        &root_ref,
        |_depth, obj_ref, _decoded| {
            Ok::<DagPathStep<()>, StepError<()>>(DagPathStep::Next(obj_ref.clone()))
        },
    ))
    .unwrap_err();
    assert!(matches!(
        cycle_err,
        DagTraversalError::Read {
            depth: 1,
            source: ReadError::Object {
                source: ObjectError::MalformedEncoding { .. },
                ..
            },
        }
    ));
}

#[derive(Debug)]
struct CountingGrantBuilder {
    calls: Arc<AtomicUsize>,
    inner: DraftAccessGrantBuilder,
}

impl AccessGrantBuilder for CountingGrantBuilder {
    fn build_slots(
        &self,
        root_ref: &ObjectRef,
        rng: &mut dyn CryptoRng,
    ) -> Result<Vec<AccessSlot>, ObjectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.build_slots(root_ref, rng)
    }
}

#[test]
fn publish_dag_validates_root_presence_reference_match_reuse_and_concurrent_rollback() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::from_static(b"root-validator")),
        160,
        Arc::clone(&store),
    );

    let grant_calls = Arc::new(AtomicUsize::new(0));
    let reader_key = ObjectKey::from_array([0x44; 32]);
    let counting_envelope = || {
        PublishAccessEnvelope::new(Arc::new(CountingGrantBuilder {
            calls: Arc::clone(&grant_calls),
            inner: DraftAccessGrantBuilder::new([reader_key.clone()]),
        }))
    };

    // 1. Missing root on empty store (both empty batch and non-empty unrelated batch)
    //    fails with UnavailableLocally without invoking grant builder or adding objects/pins.
    let missing_cid = Cid::from_draft_sha256(b"absent-root-bytes");
    let missing_public = ObjectRef::public(missing_cid.clone());
    assert_eq!(
        block_on_ready(host.publish_dag(Vec::new(), missing_public, &PublishOptions::new())),
        Err(PublishError::LocalStore(
            LocalStoreError::UnavailableLocally
        ))
    );
    let unrelated_leaf = encode_leaf_object(b"unrelated-leaf");
    let missing_keyed = ObjectRef::keyed(missing_cid.clone(), ObjectKey::from_array([0x11; 32]));
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![unrelated_leaf.clone()],
            missing_keyed,
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::LocalStore(
            LocalStoreError::UnavailableLocally
        ))
    );
    assert_eq!(grant_calls.load(Ordering::SeqCst), 0);
    assert!(store.live_object_cids().is_empty());
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());

    // 2. Mismatched references against in-batch roots leave LocalStore untouched
    //    and never build grants.
    let (plain_root, plain_ref) = host
        .encode_object(
            &[],
            b"plaintext-root-payload",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let bogus_key = ObjectKey::from_array([0x22; 32]);
    let keyed_ref_for_plain = ObjectRef::keyed(plain_ref.cid().clone(), bogus_key.clone());
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![plain_root.clone()],
            keyed_ref_for_plain.clone(),
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::Object(ObjectError::ReferenceCodecMismatch))
    );

    let (enc_root, enc_ref) = host
        .encode_object(
            &[],
            b"encrypted-root-payload",
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    let public_ref_for_enc = ObjectRef::public(enc_ref.cid().clone());
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![enc_root.clone()],
            public_ref_for_enc.clone(),
            &PublishOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::MissingPermission))
    );

    let wrong_key_ref = ObjectRef::keyed(enc_ref.cid().clone(), ObjectKey::from_array([0x99; 32]));
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![enc_root.clone()],
            wrong_key_ref.clone(),
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::Object(ObjectError::DecryptionFailed))
    );
    assert_eq!(grant_calls.load(Ordering::SeqCst), 0);
    assert!(store.live_object_cids().is_empty());
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());

    // 3. Reusing already-stored roots: mismatched references are rejected cleanly
    //    without writing new objects or pins, while valid references succeed.
    block_on_ready(host.write_objects(vec![plain_root.clone(), enc_root.clone()], &[])).unwrap();
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());

    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![unrelated_leaf.clone()],
            keyed_ref_for_plain,
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::Object(ObjectError::ReferenceCodecMismatch))
    );
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![unrelated_leaf.clone()],
            public_ref_for_enc,
            &PublishOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::MissingPermission))
    );
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![unrelated_leaf.clone()],
            wrong_key_ref,
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::Object(ObjectError::DecryptionFailed))
    );
    assert_eq!(grant_calls.load(Ordering::SeqCst), 0);
    assert!(!block_on_ready(store.contains_object(unrelated_leaf.cid())).unwrap());
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());

    // Valid reuse of existing plaintext root pins and flushes it cleanly.
    let reused_plain = block_on_ready(host.publish_dag(
        Vec::new(),
        plain_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert_eq!(reused_plain.root_ref, plain_ref);
    assert_eq!(reused_plain.objects_written, 0);
    assert!(block_on_ready(store.is_pinned(plain_ref.cid())).unwrap());
    assert_eq!(
        block_on_ready(host.read_object(&reused_plain.root_ref))
            .unwrap()
            .entity_bytes(),
        b"plaintext-root-payload"
    );

    // Valid reuse of existing encrypted root wraps it in a new AccessEnvelope and reads back.
    let reused_enc = block_on_ready(host.publish_dag(
        Vec::new(),
        enc_ref.clone(),
        &PublishOptions::new().with_access_envelope(counting_envelope()),
    ))
    .unwrap();
    assert_eq!(grant_calls.load(Ordering::SeqCst), 1);
    assert_eq!(reused_enc.objects_written, 1);
    let env_cid = reused_enc.access_envelope.as_ref().unwrap().cid.clone();
    assert!(block_on_ready(store.is_pinned(enc_ref.cid())).unwrap());
    assert!(block_on_ready(store.is_pinned(&env_cid)).unwrap());
    let read_via_env = block_on_ready(
        host.read_object_via_envelope(&env_cid, &DraftAccessGrantResolver::new(reader_key.clone())),
    )
    .unwrap();
    assert_eq!(read_via_env.entity_bytes(), b"encrypted-root-payload");

    // 4. Existing-root lookup coordinates with the write gate so a concurrent
    //    failing publish rollback cannot let a reuse publish observe an uncommitted root.
    let mem_race = Arc::new(MemoryLocalStore::unlimited());
    let ctrl_race = Arc::new(ControllableStore::new(Arc::clone(&mem_race)));
    let race_host = net.host(
        HostConfig::new(PeerId::from_static(b"race-validator")),
        161,
        Arc::clone(&ctrl_race) as Arc<dyn LocalStore>,
    );

    let (race_root, race_root_ref) = race_host
        .encode_object(
            &[],
            b"race-encrypted-root",
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    let extra_obj = encode_leaf_object(b"race-extra-sibling");

    // Publish A writes race_root first, then stalls on extra_obj and fails/rolls back.
    let gate_extra = ctrl_race.gate_put(extra_obj.cid().clone());
    let opts_a = PublishOptions::new();
    let opts_b = PublishOptions::new().with_access_envelope(counting_envelope());
    let mut pub_a = pin!(race_host.publish_dag(
        vec![race_root.clone(), extra_obj],
        race_root_ref.clone(),
        &opts_a,
    ));
    let mut pub_b = pin!(race_host.publish_dag(Vec::new(), race_root_ref.clone(), &opts_b));

    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);
    assert!(matches!(pub_a.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gate_extra.is_entered());
    assert!(block_on_ready(mem_race.contains_object(race_root.cid())).unwrap());

    // Publish B must wait on storage_write_gate rather than reading A's uncommitted root.
    assert!(matches!(pub_b.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(grant_calls.load(Ordering::SeqCst), 1);

    // Fail A: A rolls back race_root and releases the write gate; B then sees UnavailableLocally.
    gate_extra.release_err(LocalStoreError::Io("injected failure on A".into()));
    assert!(matches!(
        pub_a.as_mut().poll(&mut cx),
        Poll::Ready(Err(PublishError::LocalStore(LocalStoreError::Io(_))))
    ));
    assert_eq!(
        pub_b.as_mut().poll(&mut cx),
        Poll::Ready(Err(PublishError::LocalStore(
            LocalStoreError::UnavailableLocally
        )))
    );
    assert_eq!(grant_calls.load(Ordering::SeqCst), 1);
    assert!(mem_race.live_object_cids().is_empty());
    assert!(block_on_ready(mem_race.pinned_cids()).unwrap().is_empty());
}

#[test]
fn wide_shared_child_dag_deduplicates_pending_work_and_detects_conflicting_keyed_refs() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak-wide");
    let oak_store = Arc::new(MemoryLocalStore::unlimited());
    let oak = net.register_host(HostConfig::new(oak_id.clone()), 170, Arc::clone(&oak_store));

    // Build a wide shared-child encrypted DAG:
    //   1 root -> 64 distinct parents, each referencing the same 64 distinct leaves
    //   (129 distinct objects total, 4,096 shared-child edges).
    const WIDTH: usize = 64;
    let mut all_objects = Vec::with_capacity(1 + 2 * WIDTH);
    let mut leaf_refs = Vec::with_capacity(WIDTH);
    for idx in 0..WIDTH {
        let payload = encode_test_node_payload(&TestNode::Leaf(
            format!("wide-shared-leaf-{idx:03}").into_bytes(),
        ));
        let (enc, obj_ref) = oak
            .encode_object(
                &[],
                &payload,
                CompressionCodec::NONE,
                ObjectEncryption::Keyed,
            )
            .unwrap();
        all_objects.push(enc);
        leaf_refs.push(obj_ref);
    }

    let mut parent_refs = Vec::with_capacity(WIDTH);
    for p_idx in 0..WIDTH {
        let mut children = BTreeMap::new();
        for (l_idx, leaf_ref) in leaf_refs.iter().enumerate() {
            children.insert(format!("p{p_idx:03}-l{l_idx:03}"), leaf_ref.clone());
        }
        let links = canonical_links_from_refs(children.values());
        let (enc, obj_ref) = oak
            .encode_object(
                &links,
                &encode_test_node_payload(&TestNode::Branch(children)),
                CompressionCodec::NONE,
                ObjectEncryption::Keyed,
            )
            .unwrap();
        all_objects.push(enc);
        parent_refs.push(obj_ref);
    }

    let mut root_children = BTreeMap::new();
    for (p_idx, parent_ref) in parent_refs.iter().enumerate() {
        root_children.insert(format!("parent-{p_idx:03}"), parent_ref.clone());
    }
    let root_links = canonical_links_from_refs(root_children.values());
    let (enc_root, root_ref) = oak
        .encode_object(
            &root_links,
            &encode_test_node_payload(&TestNode::Branch(root_children)),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    all_objects.push(enc_root);

    let total_objects = 1 + 2 * WIDTH;
    assert_eq!(all_objects.len(), total_objects);
    block_on_ready(oak.publish_dag(all_objects, root_ref.clone(), &PublishOptions::new())).unwrap();

    // 1. Unbounded blind fetch visits every distinct object exactly once.
    let full_host = net.host(
        HostConfig::new(PeerId::from_static(b"blind-wide-full")).with_known_peers([oak_id.clone()]),
        171,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let full_blind =
        block_on_ready(full_host.fetch_dag_subtree_bytes(root_ref.cid(), None)).unwrap();
    assert!(full_blind.complete);
    assert_eq!(full_blind.visited_cids.len(), total_objects);
    assert_eq!(full_blind.telemetry.remote_fetches, total_objects as u64);

    // 2. Exact-limit blind fetch reports complete = true; limit - 1, parent-boundary
    //    (1 + WIDTH), and limit = 0 report complete = false with exact visited counts.
    let exact_host = net.host(
        HostConfig::new(PeerId::from_static(b"blind-wide-exact"))
            .with_known_peers([oak_id.clone()]),
        172,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let exact_blind =
        block_on_ready(exact_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(total_objects)))
            .unwrap();
    assert!(exact_blind.complete);
    assert_eq!(exact_blind.visited_cids.len(), total_objects);
    assert_eq!(exact_blind.telemetry.remote_fetches, total_objects as u64);

    let one_short_host = net.host(
        HostConfig::new(PeerId::from_static(b"blind-wide-short"))
            .with_known_peers([oak_id.clone()]),
        173,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let one_short = block_on_ready(
        one_short_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(total_objects - 1)),
    )
    .unwrap();
    assert!(!one_short.complete);
    assert_eq!(one_short.visited_cids.len(), total_objects - 1);
    assert_eq!(
        one_short.telemetry.remote_fetches,
        (total_objects - 1) as u64
    );

    let boundary_limit = 1 + WIDTH;
    let boundary_host = net.host(
        HostConfig::new(PeerId::from_static(b"blind-wide-boundary"))
            .with_known_peers([oak_id.clone()]),
        174,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let boundary =
        block_on_ready(boundary_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(boundary_limit)))
            .unwrap();
    assert!(!boundary.complete);
    assert_eq!(boundary.visited_cids.len(), boundary_limit);
    assert_eq!(boundary.telemetry.remote_fetches, boundary_limit as u64);

    let zero_limit =
        block_on_ready(boundary_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(0))).unwrap();
    assert!(!zero_limit.complete);
    assert!(zero_limit.visited_cids.is_empty());
    assert_eq!(zero_limit.telemetry.remote_fetches, 0);

    // 3. Reader subtree traversal visits each distinct node once across all 4,096 edges.
    let reader = net.host(
        HostConfig::new(PeerId::from_static(b"wide-reader")).with_known_peers([oak_id]),
        175,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let mut visited_leaves = 0usize;
    let reader_outcome = block_on_ready(reader.traverse_dag_subtree(
        &root_ref,
        |_depth, _r, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => {
                    visited_leaves += 1;
                    Ok(Vec::new())
                }
                TestNode::Branch(children) => Ok(children.into_values().collect()),
            }
        },
    ))
    .unwrap();
    assert_eq!(reader_outcome.visited_cids.len(), total_objects);
    assert_eq!(
        reader_outcome.telemetry.remote_fetches,
        total_objects as u64
    );
    assert_eq!(visited_leaves, WIDTH);

    // 4. Conflicting keyed reference supplied by a sibling parent while the shared leaf
    //    is still pending is still detected with DecryptionFailed.
    let target_leaf_cid = leaf_refs[0].cid().clone();
    let bad_leaf_ref = ObjectRef::keyed(target_leaf_cid.clone(), ObjectKey::from_array([0xDD; 32]));
    let mut seen_parents = 0usize;
    let conflict_pending = block_on_ready(reader.traverse_dag_subtree(
        &root_ref,
        |depth, _r, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => Ok(Vec::new()),
                TestNode::Branch(children) => {
                    let mut next: Vec<ObjectRef> = children.into_values().collect();
                    if depth == 1 {
                        seen_parents += 1;
                        if seen_parents == 2 {
                            for child in &mut next {
                                if child.cid() == &target_leaf_cid {
                                    *child = bad_leaf_ref.clone();
                                }
                            }
                        }
                    }
                    Ok(next)
                }
            }
        },
    ))
    .unwrap_err();
    assert!(matches!(
        conflict_pending,
        DagTraversalError::Read {
            depth: 2,
            source: ReadError::Object {
                ref cid,
                source: ObjectError::DecryptionFailed,
                ..
            },
        } if cid == &target_leaf_cid
    ));

    // 5. Conflicting Public reference supplied FIRST while a second parent supplies the
    //    valid Keyed reference still reports true ground-truth MissingPermission.
    let public_leaf_ref = ObjectRef::public(target_leaf_cid.clone());
    let mut seen_parents_pub = 0usize;
    let conflict_pub_first = block_on_ready(reader.traverse_dag_subtree(
        &root_ref,
        |depth, _r, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => Ok(Vec::new()),
                TestNode::Branch(children) => {
                    let mut next: Vec<ObjectRef> = children.into_values().collect();
                    if depth == 1 {
                        seen_parents_pub += 1;
                        if seen_parents_pub == 1 {
                            for child in &mut next {
                                if child.cid() == &target_leaf_cid {
                                    *child = public_leaf_ref.clone();
                                }
                            }
                        }
                    }
                    Ok(next)
                }
            }
        },
    ))
    .unwrap_err();
    assert!(matches!(
        conflict_pub_first,
        DagTraversalError::Read {
            depth: 2,
            source: ReadError::Object {
                ref cid,
                source: ObjectError::MissingPermission,
                ..
            },
        } if cid == &target_leaf_cid
    ));

    // 6. Conflicting keyed reference encountered AFTER the target leaf was already verified
    //    (e.g., from a deeper node at depth 2 referencing the verified leaf at depth 3)
    //    is rejected immediately with DecryptionFailed at depth 3.
    let mut injected_after_verified = false;
    let conflict_after_verified = block_on_ready(reader.traverse_dag_subtree(
        &root_ref,
        |depth, obj_ref, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => {
                    if depth == 2 && obj_ref.cid() == &target_leaf_cid && !injected_after_verified {
                        injected_after_verified = true;
                        Ok(vec![bad_leaf_ref.clone()])
                    } else {
                        Ok(Vec::new())
                    }
                }
                TestNode::Branch(children) => Ok(children.into_values().collect()),
            }
        },
    ))
    .unwrap_err();
    assert!(matches!(
        conflict_after_verified,
        DagTraversalError::Read {
            depth: 3,
            source: ReadError::Object {
                ref cid,
                source: ObjectError::DecryptionFailed,
                ..
            },
        } if cid == &target_leaf_cid
    ));
}
