//! Deterministic executor, sample DAGs, and peer and storage doubles.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::future::Future;
use std::path::Path;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_host::{
    DagPathOutcome, DagPathStep, DagTraversalError, Host, HostCapabilities, HostConfig,
    ObjectEncryption, PublishOptions, PublishedDag, StepError,
};
use collective_object::{
    Cid, CompressionCodec, DecodedObject, EncodedObject, FormatPolicy, ObjectBounds, ObjectError,
    ObjectRef, WriteEncryption, canonical_links_from_refs, decode_object_ref_prefix,
    decode_uvarint, encode_object, encode_object_ref_into, encode_uvarint,
};
use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20RngSource, Clock, ManualClock, RngSource, SpawnError,
    TaskAbortHandle, TaskGroup, TaskSpawner,
};
use collective_storage::protection::scripted::{ScriptedEntropy, ScriptedKeyProvider};
use collective_storage::{
    LocalStore, LocalStoreError, MemoryLocalStore, MetadataNamespace, ProtectedMemoryStore,
    StorageUsage,
};
use collective_transport::{
    BoxChunkStream, Bytes, LoopbackPeerTransport, OperationId, PeerContext, PeerHandler, PeerId,
    PeerTransport, TransportError,
};

pub(crate) fn fixture(suite: &str, file: &str) -> Bytes {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/vectors")
        .join(suite)
        .join(file);
    fs::read(path).expect(file).into()
}

pub(crate) fn public_store(seed: u64) -> ProtectedMemoryStore {
    let keys = Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(seed)));
    let owner = ProtectedMemoryStore::with_policy(8 << 20, keys, FormatPolicy::DurableOnly);
    owner.create().unwrap();
    owner
}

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
pub(crate) struct TestSpawner {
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

    pub(crate) fn run_until_stalled(&self) {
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

    pub(crate) fn live_executor_tasks(&self) -> usize {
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

pub(crate) fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("future unexpectedly returned Poll::Pending"),
    }
}

pub(crate) fn block_on_driving_clock<F: Future>(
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

pub(crate) struct StallingHandler;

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

// ---------------------------------------------------------------------------
// Generic schema-agnostic test DAG fixture (opaque leaves + labeled branches)
// ---------------------------------------------------------------------------

const TEST_NODE_LEAF: u8 = 0x01;
const TEST_NODE_BRANCH: u8 = 0x02;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TestNode {
    Leaf(Vec<u8>),
    Branch(BTreeMap<String, ObjectRef>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TestNavError {
    MissingChild(String),
    UnexpectedLeaf,
    UnexpectedBranch,
}

pub(crate) fn encode_test_node_payload(node: &TestNode) -> Vec<u8> {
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

pub(crate) fn decode_test_node(decoded: &DecodedObject) -> Result<TestNode, ObjectError> {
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

pub(crate) fn encode_leaf_object(payload: &[u8]) -> EncodedObject {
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

pub(crate) fn encode_three_level_chain(
    label: &str,
    leaf_bytes: &[u8],
) -> (Vec<EncodedObject>, Cid, Cid, Cid) {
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

pub(crate) struct SampleDag {
    pub(crate) published: PublishedDag,
    pub(crate) branch_refs: BTreeMap<String, ObjectRef>,
    pub(crate) leaf_refs: BTreeMap<String, BTreeMap<String, ObjectRef>>,
}

pub(crate) struct BuiltSampleDag {
    pub(crate) objects: Vec<EncodedObject>,
    pub(crate) root_ref: ObjectRef,
    branch_refs: BTreeMap<String, ObjectRef>,
    leaf_refs: BTreeMap<String, BTreeMap<String, ObjectRef>>,
}

type BranchSpec<'a> = (&'a str, &'a [(&'a str, &'a [u8])]);

pub(crate) fn build_sample_dag_objects(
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

pub(crate) fn path_step<'a>(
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

pub(crate) async fn resolve_labels(
    host: &Host,
    root: &ObjectRef,
    labels: &[&str],
) -> Result<DagPathOutcome<Vec<u8>>, DagTraversalError<TestNavError>> {
    host.resolve_dag_path(root, path_step(labels)).await
}

pub(crate) async fn resolve_labels_with_cancel(
    host: &Host,
    root: &ObjectRef,
    labels: &[&str],
    cancel: CancellationToken,
) -> Result<DagPathOutcome<Vec<u8>>, DagTraversalError<TestNavError>> {
    host.resolve_dag_path_with_cancel(root, cancel, path_step(labels))
        .await
}

pub(crate) struct TestNet {
    pub(crate) clock: Arc<ManualClock>,
    pub(crate) spawner: Arc<TestSpawner>,
    pub(crate) transport: Arc<LoopbackPeerTransport>,
}

impl TestNet {
    pub(crate) fn new() -> Self {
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

    pub(crate) fn host<S: LocalStore + ?Sized + 'static>(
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

    pub(crate) fn register_host<S: LocalStore + ?Sized + 'static>(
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

    pub(crate) fn publish_sample_public(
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

    pub(crate) fn calls_for(&self, peer: &PeerId) -> usize {
        self.transport
            .recorded_calls()
            .iter()
            .filter(|c| &c.peer == peer)
            .count()
    }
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
pub(crate) struct ManualGate {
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

    pub(crate) fn is_entered(&self) -> bool {
        self.state.lock().unwrap().entered
    }

    pub(crate) fn release_ok(&self) {
        self.release(Ok(()));
    }

    pub(crate) fn release_err(&self, err: LocalStoreError) {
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
    get_overrides: BTreeMap<Cid, Arc<[u8]>>,
    put_gates: BTreeMap<Cid, ManualGate>,
    flush_gates: VecDeque<ManualGate>,
    put_errors: BTreeMap<Cid, LocalStoreError>,
    delete_errors: BTreeMap<Cid, LocalStoreError>,
    unpin_errors: BTreeMap<Cid, LocalStoreError>,
    flush_errors: VecDeque<LocalStoreError>,
}

pub(crate) struct ControllableStore {
    inner: Arc<MemoryLocalStore>,
    hooks: Mutex<ControllableStoreHooks>,
}

impl ControllableStore {
    pub(crate) fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            hooks: Mutex::new(ControllableStoreHooks::default()),
        }
    }

    pub(crate) fn gate_get(&self, cid: Cid) -> ManualGate {
        let gate = ManualGate::new();
        self.hooks
            .lock()
            .unwrap()
            .get_gates
            .insert(cid, gate.clone());
        gate
    }

    /// Bypass the memory store's own CID check for the next lookup.
    pub(crate) fn override_get(&self, cid: Cid, bytes: Arc<[u8]>) {
        self.hooks.lock().unwrap().get_overrides.insert(cid, bytes);
    }

    pub(crate) fn gate_put(&self, cid: Cid) -> ManualGate {
        let gate = ManualGate::new();
        self.hooks
            .lock()
            .unwrap()
            .put_gates
            .insert(cid, gate.clone());
        gate
    }

    pub(crate) fn gate_next_flush(&self) -> ManualGate {
        let gate = ManualGate::new();
        self.hooks
            .lock()
            .unwrap()
            .flush_gates
            .push_back(gate.clone());
        gate
    }

    pub(crate) fn fail_put(&self, cid: Cid, err: LocalStoreError) {
        self.hooks.lock().unwrap().put_errors.insert(cid, err);
    }

    pub(crate) fn fail_delete(&self, cid: Cid, err: LocalStoreError) {
        self.hooks.lock().unwrap().delete_errors.insert(cid, err);
    }

    pub(crate) fn fail_unpin(&self, cid: Cid, err: LocalStoreError) {
        self.hooks.lock().unwrap().unpin_errors.insert(cid, err);
    }

    pub(crate) fn fail_next_flush(&self, err: LocalStoreError) {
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
            if let Some(bytes) = self.hooks.lock().unwrap().get_overrides.remove(cid) {
                return Ok(bytes);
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
