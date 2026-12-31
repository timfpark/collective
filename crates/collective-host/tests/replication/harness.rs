//! Deterministic executor, test hosts, DAG fixtures, and fault-injection doubles.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_host::{
    DagNode, Host, HostCapabilities, HostConfig, ObjectEncryption, PublishAccessEnvelope,
    PublishOptions,
};
use collective_object::{
    Cid, CompressionCodec, ObjectKey, ObjectRef, canonical_links_from_refs,
    decode_object_ref_prefix, encode_object_ref_into,
};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, Clock, DurationNs, ManualClock, RngSource, SpawnError,
    TaskAbortHandle, TaskGroup, TaskSpawner,
};
use collective_storage::{
    LocalStore, LocalStoreError, MemoryLocalStore, MetadataNamespace, StorageUsage,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, LoopbackPeerTransport, OperationId, PeerId, PeerTransport,
    StreamOptions, TransportError,
};

// ---------------------------------------------------------------------------
// Deterministic single-threaded contract-double executor (zero collective-sim)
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
    pub(crate) fn new() -> Self {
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

pub(crate) fn drive_clock_steps(clock: &ManualClock, spawner: &TestSpawner, max_steps: usize) {
    spawner.run_until_stalled();
    for _ in 0..max_steps {
        if clock.advance_to_next_deadline().is_none() {
            break;
        }
        spawner.run_until_stalled();
    }
}

pub(crate) fn drive_clock_for(clock: &ManualClock, spawner: &TestSpawner, total: DurationNs) {
    let target = clock.now().saturating_add(total);
    spawner.run_until_stalled();
    for _ in 0..10_000 {
        let Some(next) = clock.next_deadline() else {
            break;
        };
        if next > target {
            break;
        }
        clock.advance_to_next_deadline();
        spawner.run_until_stalled();
    }
    if clock.now() < target {
        let delta =
            DurationNs::from_nanos(target.as_nanos().saturating_sub(clock.now().as_nanos()));
        clock.advance(delta);
        spawner.run_until_stalled();
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ObservedWireCall {
    pub(crate) op: OperationId,
    pub(crate) payload: Bytes,
}

pub(crate) struct RecordingTransport {
    inner: Arc<LoopbackPeerTransport>,
    calls: Mutex<Vec<ObservedWireCall>>,
}

impl RecordingTransport {
    pub(crate) fn new(inner: Arc<LoopbackPeerTransport>) -> Self {
        Self {
            inner,
            calls: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn clear_calls(&self) {
        self.calls.lock().unwrap().clear();
        self.inner.clear_recorded_calls();
    }

    pub(crate) fn calls(&self) -> Vec<ObservedWireCall> {
        self.calls.lock().unwrap().clone()
    }
}

impl PeerTransport for RecordingTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.calls.lock().unwrap().push(ObservedWireCall {
            op: op.clone(),
            payload: payload.clone(),
        });
        self.inner.request(peer, op, payload, opts)
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.inner.open_stream(peer, op, payload, opts)
    }
}

// ---------------------------------------------------------------------------
// Generic opaque test DAG builder (public or encrypted with ObjectRef::Keyed)
// ---------------------------------------------------------------------------

pub(crate) struct TestDag {
    pub(crate) root_ref: ObjectRef,
    pub(crate) envelope_cid: Option<Cid>,
    pub(crate) all_cids: BTreeSet<Cid>,
    pub(crate) book_b_ref: ObjectRef,
    pub(crate) atlas_a_ref: ObjectRef,
    pub(crate) page_p1_ref: ObjectRef,
    pub(crate) page_q_ref: ObjectRef,
    pub(crate) atlas_leaf_ref: ObjectRef,
}

pub(crate) fn encode_branch_payload(children: &[&ObjectRef]) -> Vec<u8> {
    let mut buf = Vec::new();
    for child in children {
        encode_object_ref_into(child, &mut buf);
    }
    buf
}

pub(crate) fn decode_branch_refs(bytes: &[u8]) -> Vec<ObjectRef> {
    let mut out = Vec::new();
    let mut rest = bytes;
    while !rest.is_empty() {
        let (r, next) = decode_object_ref_prefix(rest).expect("valid ObjectRef prefix");
        out.push(r);
        rest = next;
    }
    out
}

/// Build and publish a 6-object generic Merkle DAG on `publisher`:
///   root -> [atlas_a, book_b]
///   atlas_a -> [atlas_leaf]
///   book_b -> [page_p1, page_q]
/// Optionally wraps a keyed root in an `AccessEnvelope`.
pub(crate) fn publish_test_dag(
    publisher: &Host,
    encryption: ObjectEncryption,
    envelope_recipient: Option<ObjectKey>,
) -> TestDag {
    let (p1_enc, page_p1_ref) = publisher
        .encode_object(
            &[],
            b"Edition 1890 page P1",
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();
    let (q_enc, page_q_ref) = publisher
        .encode_object(&[], b"Unchanged page Q", CompressionCodec::NONE, encryption)
        .unwrap();
    let (atlas_leaf_enc, atlas_leaf_ref) = publisher
        .encode_object(
            &[],
            b"Unchanged Atlas plate",
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();

    let b_links = canonical_links_from_refs([&page_p1_ref, &page_q_ref]);
    let b_payload = encode_branch_payload(&[&page_p1_ref, &page_q_ref]);
    let (b_enc, book_b_ref) = publisher
        .encode_object(&b_links, &b_payload, CompressionCodec::NONE, encryption)
        .unwrap();

    let a_links = canonical_links_from_refs([&atlas_leaf_ref]);
    let a_payload = encode_branch_payload(&[&atlas_leaf_ref]);
    let (a_enc, atlas_a_ref) = publisher
        .encode_object(&a_links, &a_payload, CompressionCodec::NONE, encryption)
        .unwrap();

    let r_links = canonical_links_from_refs([&atlas_a_ref, &book_b_ref]);
    let r_payload = encode_branch_payload(&[&atlas_a_ref, &book_b_ref]);
    let (r_enc, root_ref) = publisher
        .encode_object(&r_links, &r_payload, CompressionCodec::NONE, encryption)
        .unwrap();

    let mut all_cids = BTreeSet::from([
        page_p1_ref.cid().clone(),
        page_q_ref.cid().clone(),
        atlas_leaf_ref.cid().clone(),
        book_b_ref.cid().clone(),
        atlas_a_ref.cid().clone(),
        root_ref.cid().clone(),
    ]);

    let mut opts = PublishOptions::new().with_pin_roots(true);
    if let Some(key) = envelope_recipient {
        opts = opts.with_access_envelope(PublishAccessEnvelope::for_draft_recipients([key]));
    }

    let published = block_on_ready(publisher.publish_dag(
        [p1_enc, q_enc, atlas_leaf_enc, b_enc, a_enc, r_enc],
        root_ref.clone(),
        &opts,
    ))
    .unwrap();

    let envelope_cid = published.access_envelope.map(|env| {
        all_cids.insert(env.cid.clone());
        env.cid
    });

    TestDag {
        root_ref,
        envelope_cid,
        all_cids,
        book_b_ref,
        atlas_a_ref,
        page_p1_ref,
        page_q_ref,
        atlas_leaf_ref,
    }
}

pub(crate) struct TestCluster {
    pub(crate) clock: Arc<ManualClock>,
    pub(crate) spawner: Arc<TestSpawner>,
    pub(crate) transport: Arc<LoopbackPeerTransport>,
    pub(crate) wire: Arc<RecordingTransport>,
    pub(crate) hosts: Vec<(PeerId, Arc<Host>, Arc<MemoryLocalStore>)>,
}

impl TestCluster {
    pub(crate) fn new() -> Self {
        let clock = Arc::new(ManualClock::new());
        let spawner = Arc::new(TestSpawner::new());
        let transport = Arc::new(LoopbackPeerTransport::new(
            Arc::clone(&clock) as Arc<dyn Clock>
        ));
        let wire = Arc::new(RecordingTransport::new(Arc::clone(&transport)));
        Self {
            clock,
            spawner,
            transport,
            wire,
            hosts: Vec::new(),
        }
    }

    pub(crate) fn add_host(
        &mut self,
        config: HostConfig,
        seed: u64,
        store: Arc<MemoryLocalStore>,
    ) -> (PeerId, Arc<Host>, Arc<MemoryLocalStore>) {
        let peer_id = config.local_peer_id.clone();
        let rng: Arc<dyn RngSource> = Arc::new(ChaCha20RngSource::new(seed));
        let tasks = TaskGroup::new(Arc::clone(&self.spawner) as Arc<dyn TaskSpawner>);
        let caps = HostCapabilities::new(
            Arc::clone(&self.clock) as Arc<dyn Clock>,
            rng,
            tasks,
            Arc::clone(&self.wire) as Arc<dyn PeerTransport>,
            Arc::clone(&store) as Arc<dyn LocalStore>,
        );
        let host = Arc::new(Host::new(config, caps));
        self.transport
            .register_peer(peer_id.clone(), host.peer_handler());
        self.hosts
            .push((peer_id.clone(), Arc::clone(&host), Arc::clone(&store)));
        (peer_id, host, store)
    }

    pub(crate) fn count_durable_copies(&self, cid: &Cid) -> usize {
        self.hosts
            .iter()
            .filter(|(_, _, store)| block_on_ready(store.is_object_durable(cid)).unwrap())
            .count()
    }

    pub(crate) fn count_complete_durable_hosts(&self, all_cids: &BTreeSet<Cid>) -> usize {
        self.hosts
            .iter()
            .filter(|(_, _, store)| {
                all_cids
                    .iter()
                    .all(|c| block_on_ready(store.is_object_durable(c)).unwrap())
            })
            .count()
    }
}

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
struct FaultStoreHooks {
    put_errors: VecDeque<LocalStoreError>,
    is_durable_errors: VecDeque<LocalStoreError>,
    is_pinned_errors: VecDeque<LocalStoreError>,
    delete_errors: VecDeque<LocalStoreError>,
    flush_outcomes: VecDeque<Result<(), LocalStoreError>>,
    flush_gates: VecDeque<ManualGate>,
}

pub(crate) struct FaultInjectStore {
    inner: Arc<MemoryLocalStore>,
    hooks: Mutex<FaultStoreHooks>,
}

impl FaultInjectStore {
    pub(crate) fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            hooks: Mutex::new(FaultStoreHooks::default()),
        }
    }

    pub(crate) fn fail_next_put(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().put_errors.push_back(err);
    }

    pub(crate) fn fail_next_is_object_durable(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().is_durable_errors.push_back(err);
    }

    pub(crate) fn fail_next_is_pinned(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().is_pinned_errors.push_back(err);
    }

    pub(crate) fn fail_next_delete(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().delete_errors.push_back(err);
    }

    pub(crate) fn allow_next_flush(&self) {
        self.hooks.lock().unwrap().flush_outcomes.push_back(Ok(()));
    }

    pub(crate) fn fail_next_flush(&self, err: LocalStoreError) {
        self.hooks
            .lock()
            .unwrap()
            .flush_outcomes
            .push_back(Err(err));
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
        Box::pin(async move {
            if let Some(err) = self.hooks.lock().unwrap().is_durable_errors.pop_front() {
                return Err(err);
            }
            self.inner.is_object_durable(cid).await
        })
    }

    fn put_object<'a>(
        &'a self,
        cid: &'a Cid,
        bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            if let Some(err) = self.hooks.lock().unwrap().put_errors.pop_front() {
                return Err(err);
            }
            self.inner.put_object(cid, bytes).await
        })
    }

    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            if let Some(err) = self.hooks.lock().unwrap().delete_errors.pop_front() {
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
        self.inner.unpin_object(cid)
    }

    fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async move {
            if let Some(err) = self.hooks.lock().unwrap().is_pinned_errors.pop_front() {
                return Err(err);
            }
            self.inner.is_pinned(cid).await
        })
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
            if let Some(outcome) = self.hooks.lock().unwrap().flush_outcomes.pop_front() {
                outcome?;
            }
            self.inner.flush().await
        })
    }
}

enum GateMode {
    AfterDispatch,
    BeforeDispatch,
    Fail(TransportError),
}

pub(crate) struct GatedOpTransport {
    inner: Arc<dyn PeerTransport>,
    gates: Mutex<VecDeque<(OperationId, ManualGate, GateMode)>>,
    calls: Mutex<Vec<(PeerId, OperationId, Bytes)>>,
}

impl GatedOpTransport {
    pub(crate) fn new(inner: Arc<dyn PeerTransport>) -> Self {
        Self {
            inner,
            gates: Mutex::new(VecDeque::new()),
            calls: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn gate_next_op(&self, op: OperationId) -> ManualGate {
        let gate = ManualGate::new();
        self.gates
            .lock()
            .unwrap()
            .push_back((op, gate.clone(), GateMode::AfterDispatch));
        gate
    }

    pub(crate) fn gate_next_op_before_dispatch(&self, op: OperationId) -> ManualGate {
        let gate = ManualGate::new();
        self.gates
            .lock()
            .unwrap()
            .push_back((op, gate.clone(), GateMode::BeforeDispatch));
        gate
    }

    pub(crate) fn gate_next_op_failing(&self, op: OperationId, err: TransportError) -> ManualGate {
        let gate = ManualGate::new();
        self.gates
            .lock()
            .unwrap()
            .push_back((op, gate.clone(), GateMode::Fail(err)));
        gate
    }

    pub(crate) fn recorded_calls(&self) -> Vec<(PeerId, OperationId, Bytes)> {
        self.calls.lock().unwrap().clone()
    }

    pub(crate) fn clear_recorded_calls(&self) {
        self.calls.lock().unwrap().clear();
    }
}

impl PeerTransport for GatedOpTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.calls
            .lock()
            .unwrap()
            .push((peer.clone(), op.clone(), payload.clone()));
        let maybe_gate = {
            let mut gates = self.gates.lock().unwrap();
            gates
                .iter()
                .position(|(g_op, _, _)| *g_op == op)
                .map(|pos| {
                    let (_, gate, mode) = gates.remove(pos).unwrap();
                    (gate, mode)
                })
        };
        Box::pin(async move {
            match maybe_gate {
                Some((gate, GateMode::Fail(forced_err))) => {
                    let _ = gate.wait().await;
                    Err(forced_err)
                }
                Some((gate, GateMode::BeforeDispatch)) => {
                    let _ = gate.wait().await;
                    self.inner.request(peer, op, payload, opts).await
                }
                Some((gate, GateMode::AfterDispatch)) => {
                    let resp = self.inner.request(peer, op, payload, opts).await;
                    let _ = gate.wait().await;
                    resp
                }
                None => self.inner.request(peer, op, payload, opts).await,
            }
        })
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.inner.open_stream(peer, op, payload, opts)
    }
}

pub(crate) struct SampleDagNodeTree {
    pub(crate) root_ref: ObjectRef,
    pub(crate) envelope_cid: Option<Cid>,
    pub(crate) branch_a: ObjectRef,
    pub(crate) branch_b: ObjectRef,
    pub(crate) a_slot_0: ObjectRef,
    pub(crate) a_slot_1: ObjectRef,
    pub(crate) b_slot_0: ObjectRef,
}

pub(crate) fn build_and_publish_dag_node_tree(
    host: &Host,
    encryption: ObjectEncryption,
    publish_opts: &PublishOptions,
) -> SampleDagNodeTree {
    let (a0_enc, a_slot_0) = host
        .encode_dag_node(
            &DagNode::leaf(b"leaf-a0-v1".to_vec()),
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();
    let (a1_enc, a_slot_1) = host
        .encode_dag_node(
            &DagNode::leaf(b"leaf-a1-v1".to_vec()),
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();
    let (b0_enc, b_slot_0) = host
        .encode_dag_node(
            &DagNode::leaf(b"leaf-b0-v1".to_vec()),
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();

    let mut map_a = BTreeMap::new();
    map_a.insert(b"slot-0".to_vec(), a_slot_0.clone());
    map_a.insert(b"slot-1".to_vec(), a_slot_1.clone());
    let (ba_enc, branch_a) = host
        .encode_dag_node(&DagNode::Branch(map_a), CompressionCodec::NONE, encryption)
        .unwrap();

    let mut map_b = BTreeMap::new();
    map_b.insert(b"slot-0".to_vec(), b_slot_0.clone());
    let (bb_enc, branch_b) = host
        .encode_dag_node(&DagNode::Branch(map_b), CompressionCodec::NONE, encryption)
        .unwrap();

    let mut map_root = BTreeMap::new();
    map_root.insert(b"branch-a".to_vec(), branch_a.clone());
    map_root.insert(b"branch-b".to_vec(), branch_b.clone());
    let (root_enc, root_ref) = host
        .encode_dag_node(
            &DagNode::Branch(map_root),
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();

    let published = block_on_ready(host.publish_dag(
        [a0_enc, a1_enc, b0_enc, ba_enc, bb_enc, root_enc],
        root_ref.clone(),
        publish_opts,
    ))
    .unwrap();

    SampleDagNodeTree {
        root_ref,
        envelope_cid: published.access_envelope.map(|e| e.cid),
        branch_a,
        branch_b,
        a_slot_0,
        a_slot_1,
        b_slot_0,
    }
}
