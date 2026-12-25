use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_host::{
    CachePolicy, CommitOptions, CommitParentRef, DagNode, DagNodeEdit, DraftAccessGrantResolver,
    EditOptions, GetObjectRequest, HasObjectResponse, Host, HostCapabilities, HostConfig,
    MAX_TRACKED_ROOTS_LIMIT, OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_HAS_OBJECT, OP_LIST_ROOTS,
    ObjectEncryption, PeerOrder, PublishAccessEnvelope, PublishError, PublishOptions,
    ReplicationConfig, ReplicationError, RetireError, RetireMode, RetireOptions,
    encode_get_object_request, is_control_operation,
};
use collective_object::{
    AccessEnvelope, Cid, CompressionCodec, EncodedObject, EnvelopeVersion, FormatPolicy,
    ObjectBounds, ObjectKey, ObjectRef, canonical_links_from_refs, decode_object_ref_prefix,
    encode_object_ref_into,
};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, Clock, DurationNs, ManualClock, RngSource, SpawnError,
    TaskAbortHandle, TaskGroup, TaskSpawner,
};
use collective_storage::{
    CompletenessStatus, LocalStore, LocalStoreError, MemoryLocalStore, MetadataNamespace,
    StorageUsage,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, EndpointDescriptor, FaultAction, LoopbackPeerTransport,
    OperationId, PeerId, PeerTransport, PeerTransportBackend, ReachabilityMode, RoutingPolicy,
    StreamOptions, TransportError, TransportKind, TransportRouter,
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

fn drive_clock_steps(clock: &ManualClock, spawner: &TestSpawner, max_steps: usize) {
    spawner.run_until_stalled();
    for _ in 0..max_steps {
        if clock.advance_to_next_deadline().is_none() {
            break;
        }
        spawner.run_until_stalled();
    }
}

fn drive_clock_for(clock: &ManualClock, spawner: &TestSpawner, total: DurationNs) {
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
struct ObservedWireCall {
    op: OperationId,
    payload: Bytes,
}

struct RecordingTransport {
    inner: Arc<LoopbackPeerTransport>,
    calls: Mutex<Vec<ObservedWireCall>>,
}

impl RecordingTransport {
    fn new(inner: Arc<LoopbackPeerTransport>) -> Self {
        Self {
            inner,
            calls: Mutex::new(Vec::new()),
        }
    }

    fn clear_calls(&self) {
        self.calls.lock().unwrap().clear();
        self.inner.clear_recorded_calls();
    }

    fn calls(&self) -> Vec<ObservedWireCall> {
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

struct TestDag {
    root_ref: ObjectRef,
    envelope_cid: Option<Cid>,
    all_cids: BTreeSet<Cid>,
    book_b_ref: ObjectRef,
    atlas_a_ref: ObjectRef,
    page_p1_ref: ObjectRef,
    page_q_ref: ObjectRef,
    atlas_leaf_ref: ObjectRef,
}

fn encode_branch_payload(children: &[&ObjectRef]) -> Vec<u8> {
    let mut buf = Vec::new();
    for child in children {
        encode_object_ref_into(child, &mut buf);
    }
    buf
}

fn decode_branch_refs(bytes: &[u8]) -> Vec<ObjectRef> {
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
fn publish_test_dag(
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

struct TestCluster {
    clock: Arc<ManualClock>,
    spawner: Arc<TestSpawner>,
    transport: Arc<LoopbackPeerTransport>,
    wire: Arc<RecordingTransport>,
    hosts: Vec<(PeerId, Arc<Host>, Arc<MemoryLocalStore>)>,
}

impl TestCluster {
    fn new() -> Self {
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

    fn add_host(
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

    fn count_durable_copies(&self, cid: &Cid) -> usize {
        self.hosts
            .iter()
            .filter(|(_, _, store)| block_on_ready(store.is_object_durable(cid)).unwrap())
            .count()
    }

    fn count_complete_durable_hosts(&self, all_cids: &BTreeSet<Cid>) -> usize {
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

#[test]
fn blind_replication_of_public_and_encrypted_dags_with_zero_keys_and_durable_flush() {
    let mut cluster = TestCluster::new();
    let pub_id = PeerId::from_static(b"publisher");
    let rep_id = PeerId::from_static(b"blind-replica");
    let reader_id = PeerId::from_static(b"authorized-reader");

    let (_, publisher, pub_store) = cluster.add_host(
        HostConfig::new(pub_id.clone()).with_replication(ReplicationConfig::new().with_k_target(2)),
        10,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Publish both a public DAG and an encrypted (ObjectRef::Keyed + AccessEnvelope) DAG.
    let public_dag = publish_test_dag(&publisher, ObjectEncryption::Public, None);
    let recipient_key = ObjectKey::from_array([0x77; 32]);
    let private_dag = publish_test_dag(
        &publisher,
        ObjectEncryption::Keyed,
        Some(recipient_key.clone()),
    );
    let private_env_cid = private_dag
        .envelope_cid
        .clone()
        .expect("private DAG has AccessEnvelope");

    // Replicating host receives ONLY bare CIDs (discovered via OP_LIST_ROOTS) and ZERO keys.
    let (_, replica, rep_store) = cluster.add_host(
        HostConfig::new(rep_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_reconcile_interval(DurationNs::from_secs(5))
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        20,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let report = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(report.roots_discovered, 2);
    assert_eq!(
        report.total_objects_pulled as usize,
        public_dag.all_cids.len() + private_dag.all_cids.len()
    );
    assert_eq!(report.flushes_completed, 2);
    assert!(!report.budget_exhausted);

    // Verify durable flushed copies survive a simulated abrupt crash on the replica!
    rep_store.simulate_crash();
    for cid in public_dag
        .all_cids
        .iter()
        .chain(private_dag.all_cids.iter())
    {
        assert!(
            rep_store.contains_durable_object(cid),
            "replicated object {cid} must be crash-durable after flush"
        );
    }
    assert_eq!(
        block_on_ready(replica.root_completeness(public_dag.root_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(replica.root_completeness(&private_env_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // Shut down and disconnect the original publisher so ONLY the blind replica serves.
    publisher.shutdown();
    cluster.transport.unregister_peer(&pub_id);
    drop(pub_store);

    // Authorized reader with the recipient key resolves the encrypted DAG strictly
    // from the blind replica (which never possessed any key!).
    let (_, reader, _) = cluster.add_host(
        HostConfig::new(reader_id)
            .with_known_peers([rep_id])
            .with_peer_order(PeerOrder::Configured),
        30,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let resolver = DraftAccessGrantResolver::new(recipient_key);
    let root_outcome =
        block_on_ready(reader.read_object_via_envelope(&private_env_cid, &resolver)).unwrap();
    let root_children = decode_branch_refs(root_outcome.entity_bytes());
    let book_ref = root_children
        .iter()
        .find(|r| r.cid() == private_dag.book_b_ref.cid())
        .expect("book ref in encrypted root");
    let book_outcome = block_on_ready(reader.read_object(book_ref)).unwrap();
    let book_children = decode_branch_refs(book_outcome.entity_bytes());
    let page_ref = book_children
        .iter()
        .find(|r| r.cid() == private_dag.page_p1_ref.cid())
        .expect("page ref in encrypted book");
    let page_outcome = block_on_ready(reader.read_object(page_ref)).unwrap();
    assert_eq!(page_outcome.entity_bytes(), b"Edition 1890 page P1");

    // Verify wire telemetry cleanly separates control-plane ops from OP_GET_OBJECT.
    let calls = cluster.transport.recorded_calls();
    assert!(calls.iter().any(|c| c.op == OP_GET_OBJECT));
    assert!(calls.iter().any(|c| c.op == OP_LIST_ROOTS));
    assert!(calls.iter().any(|c| c.op == OP_HAS_OBJECT));
    assert!(
        calls
            .iter()
            .all(|c| c.op == OP_GET_OBJECT || is_control_operation(&c.op))
    );
}

#[test]
fn periodic_convergence_to_k_target_and_recovery_after_peer_departure() {
    let mut cluster = TestCluster::new();
    let peer_ids: Vec<PeerId> = (0..5)
        .map(|i| PeerId::new(format!("branch-{i}").into_bytes()))
        .collect();

    for (idx, peer_id) in peer_ids.iter().enumerate() {
        let cfg = HostConfig::new(peer_id.clone())
            .with_known_peers(peer_ids.iter().cloned())
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_reconcile_interval(DurationNs::from_secs(10))
                    .with_initial_jitter_max(DurationNs::from_secs(10))
                    .with_wake_jitter_max(DurationNs::from_millis(250)),
            );
        cluster.add_host(
            cfg,
            100 + idx as u64,
            Arc::new(MemoryLocalStore::unlimited()),
        );
    }

    // Start all 5 hosts (spawning periodic background replication tasks).
    for (_, host, _) in &cluster.hosts {
        host.start().unwrap();
        assert_eq!(host.active_background_tasks(), 1);
    }

    // Branch 0 publishes a 6-object DAG; auto-tracked and discoverable.
    let dag = publish_test_dag(&cluster.hosts[0].1, ObjectEncryption::Public, None);
    assert_eq!(cluster.count_complete_durable_hosts(&dag.all_cids), 1);

    // Advance virtual clock across one full reconcile interval so staggered hosts run.
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(12));

    // Converged cleanly to EXACTLY k_target = 3 durable flushed copies (not 5!).
    assert_eq!(cluster.count_complete_durable_hosts(&dag.all_cids), 3);
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Simulate permanent departure of Branch 0 (the original publisher!).
    let departed_id = peer_ids[0].clone();
    cluster.hosts[0].1.shutdown();
    cluster.transport.unregister_peer(&departed_id);
    assert_eq!(cluster.hosts[0].1.active_background_tasks(), 0);

    // Surviving hosts currently hold only 2 durable copies.
    let surviving_complete = cluster.hosts[1..]
        .iter()
        .filter(|(_, _, s)| dag.all_cids.iter().all(|c| s.contains_durable_object(c)))
        .count();
    assert_eq!(surviving_complete, 2);

    // Advance clock through next reconciliation cycle -> surviving hosts repair back to k = 3!
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(15));

    let surviving_complete_after = cluster.hosts[1..]
        .iter()
        .filter(|(_, _, s)| dag.all_cids.iter().all(|c| s.contains_durable_object(c)))
        .count();
    assert_eq!(surviving_complete_after, 3);
    for cid in &dag.all_cids {
        let surviving_copies = cluster.hosts[1..]
            .iter()
            .filter(|(_, _, s)| s.contains_durable_object(cid))
            .count();
        assert_eq!(surviving_copies, 3);
    }

    // Simulate local bit-rot on one surviving replica -> next cycle self-repairs it!
    let victim_idx = cluster.hosts[1..]
        .iter()
        .position(|(_, _, s)| s.contains_durable_object(dag.page_p1_ref.cid()))
        .expect("at least one surviving replica")
        + 1;
    assert!(
        cluster.hosts[victim_idx]
            .2
            .corrupt_stored_object(dag.page_p1_ref.cid())
    );
    assert!(
        !block_on_ready(
            cluster.hosts[victim_idx]
                .1
                .root_completeness(dag.root_ref.cid())
        )
        .unwrap()
        .is_complete_copy()
    );

    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(15));

    assert_eq!(
        block_on_ready(
            cluster.hosts[victim_idx]
                .1
                .root_completeness(dag.root_ref.cid())
        )
        .unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(
            cluster.hosts[victim_idx]
                .2
                .get_object(dag.page_p1_ref.cid())
        )
        .unwrap()
        .len(),
        cluster.hosts[0]
            .2
            .get_durable_object(dag.page_p1_ref.cid())
            .unwrap()
            .len()
    );

    for (_, host, _) in &cluster.hosts {
        host.shutdown();
    }
}

#[test]
fn edit_propagation_pulls_only_missing_delta_objects_on_announce_and_list_roots() {
    let mut cluster = TestCluster::new();
    let peer_ids: Vec<PeerId> = (0..5)
        .map(|i| PeerId::new(format!("lib-{i}").into_bytes()))
        .collect();

    for (idx, peer_id) in peer_ids.iter().enumerate() {
        let cfg = HostConfig::new(peer_id.clone())
            .with_known_peers(peer_ids.iter().cloned())
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_reconcile_interval(DurationNs::from_secs(20))
                    .with_initial_jitter_max(DurationNs::from_secs(10))
                    .with_wake_jitter_max(DurationNs::from_millis(200)),
            );
        cluster.add_host(
            cfg,
            200 + idx as u64,
            Arc::new(MemoryLocalStore::unlimited()),
        );
    }

    for (_, host, _) in &cluster.hosts {
        host.start().unwrap();
    }

    // 1. Publish edition R1 and converge to k_target = 3 durable copies.
    let r1 = publish_test_dag(&cluster.hosts[0].1, ObjectEncryption::Public, None);
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(15));
    for cid in &r1.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Clear recorded wire calls right before publishing edit R2.
    cluster.wire.clear_calls();

    // 2. Edit ONE page (P1 -> P2), producing new B2 and R2 while reusing
    //    unchanged Q, A, and atlas_leaf (exact delta = 3 objects).
    let publisher = &cluster.hosts[0].1;
    let (p2_enc, p2_ref) = publisher
        .encode_object(
            &[],
            b"Edition 1891 page P2 (corrected)",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let b2_links = canonical_links_from_refs([&p2_ref, &r1.page_q_ref]);
    let b2_payload = encode_branch_payload(&[&p2_ref, &r1.page_q_ref]);
    let (b2_enc, b2_ref) = publisher
        .encode_object(
            &b2_links,
            &b2_payload,
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r2_links = canonical_links_from_refs([&r1.atlas_a_ref, &b2_ref]);
    let r2_payload = encode_branch_payload(&[&r1.atlas_a_ref, &b2_ref]);
    let (r2_enc, r2_ref) = publisher
        .encode_object(
            &r2_links,
            &r2_payload,
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    let delta_cids: BTreeSet<Cid> = BTreeSet::from([
        p2_ref.cid().clone(),
        b2_ref.cid().clone(),
        r2_ref.cid().clone(),
    ]);
    let reused_cids: BTreeSet<Cid> = BTreeSet::from([
        r1.page_q_ref.cid().clone(),
        r1.atlas_a_ref.cid().clone(),
        r1.atlas_leaf_ref.cid().clone(),
    ]);

    block_on_ready(publisher.publish_dag(
        [p2_enc, b2_enc, r2_enc],
        r2_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    // Announce R2 to online peers for prompt edit propagation.
    let announce = block_on_ready(publisher.announce_root(r2_ref.cid())).unwrap();
    assert_eq!(announce.peers_contacted, 4);
    assert_eq!(announce.peers_accepted, 4);
    assert_eq!(announce.peers_failed, 0);

    // Advance just 1 second (< 20s periodic interval!) — wakeups propagate R2 immediately!
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(1));

    // Every object of R2 (both delta and reused) now has >= k_target (3) durable copies.
    for cid in delta_cids.iter().chain(reused_cids.iter()) {
        assert_eq!(
            cluster.count_durable_copies(cid),
            3,
            "object {cid} in R2 must have 3 durable copies"
        );
    }

    // Verify ONLY the delta objects were ever fetched with OP_GET_OBJECT — zero
    // reused objects (Q, A, atlas_leaf) were re-transferred!
    let calls = cluster.wire.calls();
    assert!(calls.iter().any(|c| c.op == OP_ANNOUNCE_ROOT));
    let get_cids: Vec<Cid> = calls
        .iter()
        .filter(|c| c.op == OP_GET_OBJECT)
        .map(|c| {
            collective_host::decode_get_object_request(&c.payload)
                .unwrap()
                .into_cid()
        })
        .collect();
    assert!(!get_cids.is_empty());
    for fetched in &get_cids {
        assert!(
            !reused_cids.contains(fetched),
            "reused object {fetched} must not be re-fetched during edit propagation"
        );
        assert!(delta_cids.contains(fetched));
    }

    // Verify total objects pulled across all peers during R2 propagation equals
    // 2 * |Objects(R2) \ Objects(R1)| = 6 (2 new replicas * 3 delta objects).
    let total_r2_gets: usize = cluster.hosts[1..]
        .iter()
        .map(|(_, _, s)| {
            delta_cids
                .iter()
                .filter(|c| s.contains_durable_object(c))
                .count()
        })
        .sum();
    assert_eq!(total_r2_gets, 2 * delta_cids.len());

    // Now test discovery via OP_LIST_ROOTS (without OP_ANNOUNCE_ROOT) when a
    // brand-new edit R3 is published and only tracked locally.
    let (p3_enc, p3_ref) = publisher
        .encode_object(
            &[],
            b"Edition 1892 page P3",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(publisher.publish_dag(
        [p3_enc],
        p3_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(22));
    assert_eq!(cluster.count_durable_copies(p3_ref.cid()), 3);

    for (_, host, _) in &cluster.hosts {
        host.shutdown();
    }
}

#[test]
fn budget_enforcement_stops_gracefully_without_evicting_pinned_data() {
    let mut cluster = TestCluster::new();
    let pub_id = PeerId::from_static(b"pub");
    let tight_id = PeerId::from_static(b"tight-branch");

    let (_, publisher, _) = cluster.add_host(
        HostConfig::new(pub_id.clone()).with_replication(ReplicationConfig::new().with_k_target(2)),
        300,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let dag = publish_test_dag(&publisher, ObjectEncryption::Public, None);

    // Pre-create a pinned local object on tight-branch and set a budget that
    // fits the pinned object + pin metadata + room for only 1 small remote object.
    let tight_store = Arc::new(MemoryLocalStore::unlimited());
    let (_, tight_host, _) = cluster.add_host(
        HostConfig::new(tight_id)
            .with_known_peers([pub_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        301,
        Arc::clone(&tight_store),
    );

    let pinned = block_on_ready(tight_host.write_object(
        &[],
        b"local-history-pinned-archive-data",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ))
    .unwrap();
    let pinned_cid = pinned.object_ref.cid().clone();

    let usage_with_pin = tight_store.usage_snapshot();
    // Allow just enough extra bytes for the root object, NOT the full 6-object DAG.
    let root_bytes_len = cluster.hosts[0]
        .2
        .get_durable_object(dag.root_ref.cid())
        .unwrap()
        .len() as u64;
    let tight_budget = usage_with_pin.durable_bytes() + root_bytes_len + 10;
    tight_store.set_budget(tight_budget).unwrap();

    let report = block_on_ready(tight_host.reconcile_once()).unwrap();
    assert!(report.budget_exhausted);
    assert_eq!(report.total_objects_pulled, 1);
    assert_eq!(report.flushes_completed, 1);

    // Hard invariants: strictly within budget and pinned data untouched!
    let final_usage = tight_store.usage_snapshot();
    assert!(final_usage.is_within_budget());
    assert!(tight_store.contains_durable_object(&pinned_cid));
    assert!(block_on_ready(tight_store.is_pinned(&pinned_cid)).unwrap());
    assert_eq!(
        block_on_ready(tight_store.get_object(&pinned_cid))
            .unwrap()
            .len(),
        pinned.bytes_written as usize
    );

    // A second pass with zero-fitting budget stays graceful without panicking or evicting.
    let report2 = block_on_ready(tight_host.reconcile_once()).unwrap();
    assert!(report2.budget_exhausted);
    assert_eq!(report2.total_objects_pulled, 0);
    assert!(tight_store.contains_durable_object(&pinned_cid));
    assert!(tight_store.usage_snapshot().is_within_budget());
    assert!(tight_host.replication_stats().budget_exhaustions >= 2);
}

#[test]
fn corrupt_byte_rejection_during_repair_quarantines_hostile_peer_and_fails_over() {
    let mut cluster = TestCluster::new();
    let hostile_id = PeerId::from_static(b"hostile");
    let honest_id = PeerId::from_static(b"honest");
    let repair_id = PeerId::from_static(b"repairer");

    let (_, honest, honest_store) = cluster.add_host(
        HostConfig::new(honest_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(3)),
        400,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let dag = publish_test_dag(&honest, ObjectEncryption::Public, None);

    // Seed hostile peer with valid copies so it reports OP_HAS_OBJECT = true,
    // then inject corrupt-byte response on OP_GET_OBJECT.
    let hostile_store = Arc::new(MemoryLocalStore::unlimited());
    for cid in &dag.all_cids {
        let raw = honest_store.get_durable_object(cid).unwrap();
        block_on_ready(hostile_store.put_object(cid, raw)).unwrap();
    }
    block_on_ready(hostile_store.flush()).unwrap();
    let (_, hostile, _) = cluster.add_host(
        HostConfig::new(hostile_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(3)),
        401,
        hostile_store,
    );
    hostile.track_root(dag.root_ref.cid().clone());

    let mut tampered = honest_store
        .get_durable_object(dag.root_ref.cid())
        .unwrap()
        .to_vec();
    tampered[0] ^= 0xFF;
    let tampered_cid = Cid::from_draft_sha256(&tampered);
    cluster.transport.set_persistent_fault(
        Some(hostile_id.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::ReturnBytes(Bytes::from(tampered)),
    );

    // Repairer tries hostile FIRST (Configured order), rejects tampered bytes,
    // quarantines hostile for the rest of the pass, and fails over to honest!
    let (_, repairer, repair_store) = cluster.add_host(
        HostConfig::new(repair_id)
            .with_known_peers([hostile_id.clone(), honest_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        402,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let report = block_on_ready(repairer.reconcile_once()).unwrap();
    assert_eq!(report.total_corrupt_rejections, 1);
    assert_eq!(report.total_objects_pulled as usize, dag.all_cids.len());
    assert_eq!(report.flushes_completed, 1);

    // Tampered bytes NEVER entered LocalStore; all 6 verified objects are durable.
    assert!(!repair_store.contains_durable_object(&tampered_cid));
    assert!(!block_on_ready(repair_store.contains_object(&tampered_cid)).unwrap());
    for cid in &dag.all_cids {
        assert!(repair_store.contains_durable_object(cid));
    }

    // Hostile was quarantined after the first IntegrityMismatch (only 1 GET sent to hostile).
    let hostile_gets = cluster
        .transport
        .recorded_calls()
        .into_iter()
        .filter(|c| c.peer == hostile_id && c.op == OP_GET_OBJECT)
        .count();
    assert_eq!(hostile_gets, 1);
}

#[test]
fn unknown_envelope_version_refuses_to_claim_complete_copy_without_peer_penalty() {
    let mut cluster = TestCluster::new();
    let holder_id = PeerId::from_static(b"holder");
    let rep_id = PeerId::from_static(b"replica");

    let holder_store = Arc::new(MemoryLocalStore::unlimited());
    let (_, holder, _) = cluster.add_host(
        HostConfig::new(holder_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        500,
        Arc::clone(&holder_store),
    );

    // Intact CID-verified object with unfamiliar envelope version 0x82.
    let unknown_raw: Vec<u8> = vec![0x82, 0x00, 0xDE, 0xAD, 0xBE, 0xEF];
    let unknown_cid = Cid::from_draft_sha256(&unknown_raw);
    block_on_ready(holder_store.put_object(&unknown_cid, Arc::from(unknown_raw.as_slice())))
        .unwrap();

    // Valid root linking to both a normal leaf and the unknown-version child.
    let (leaf_enc, leaf_ref) = holder
        .encode_object(
            &[],
            b"normal-sibling-leaf",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let mut root_links = vec![leaf_ref.cid().clone(), unknown_cid.clone()];
    root_links.sort();
    let root_enc: EncodedObject = collective_object::encode_object(
        &root_links,
        b"root-with-unknown-child",
        CompressionCodec::NONE,
        collective_object::WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let root_cid = root_enc.cid().clone();

    block_on_ready(holder_store.put_object(leaf_enc.cid(), Arc::from(leaf_enc.raw_bytes())))
        .unwrap();
    block_on_ready(holder_store.put_object(&root_cid, Arc::from(root_enc.raw_bytes()))).unwrap();
    block_on_ready(holder_store.flush()).unwrap();
    holder.track_root(root_cid.clone());

    // Holder itself MUST refuse to claim CompleteCopy (ADR 0003).
    assert_eq!(
        block_on_ready(holder.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::UnknownChildren {
            at: unknown_cid.clone(),
        }
    );

    let (_, replica, rep_store) = cluster.add_host(
        HostConfig::new(rep_id)
            .with_known_peers([holder_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        501,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let report = block_on_ready(replica.reconcile_once()).unwrap();
    assert_eq!(report.total_corrupt_rejections, 0);
    assert_eq!(report.roots.len(), 1);
    let root_rep = &report.roots[0];
    assert_eq!(root_rep.unknown_envelope_cids, vec![unknown_cid.clone()]);
    assert!(!root_rep.local_status.is_complete_copy());
    // Valid root and valid sibling leaf were still replicated & flushed cleanly!
    assert!(rep_store.contains_durable_object(&root_cid));
    assert!(rep_store.contains_durable_object(leaf_ref.cid()));
    assert!(
        !block_on_ready(replica.root_completeness(&root_cid))
            .unwrap()
            .is_complete_copy()
    );
    assert_eq!(replica.replication_stats().unknown_envelope_encounters, 1);
}

#[test]
fn volunteered_root_replicates_beyond_k_target_and_partial_root_holder_repairs_children() {
    let mut cluster = TestCluster::new();
    let h0_id = PeerId::from_static(b"h0");
    let h1_id = PeerId::from_static(b"h1");
    let root_only_id = PeerId::from_static(b"h2-root-only");
    let repair_id = PeerId::from_static(b"h3-repair");
    let volunteer_id = PeerId::from_static(b"h4-volunteer");

    let (_, h0, h0_store) = cluster.add_host(
        HostConfig::new(h0_id.clone()),
        600,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let dag = publish_test_dag(&h0, ObjectEncryption::Public, None);
    h0.track_root(dag.root_ref.cid().clone());

    // h1 also holds a complete durable copy (2 complete copies).
    let h1_store = Arc::new(MemoryLocalStore::unlimited());
    for cid in &dag.all_cids {
        let raw = h0_store.get_durable_object(cid).unwrap();
        block_on_ready(h1_store.put_object(cid, raw)).unwrap();
    }
    block_on_ready(h1_store.flush()).unwrap();
    let (_, h1, _) = cluster.add_host(HostConfig::new(h1_id.clone()), 601, h1_store);
    h1.track_root(dag.root_ref.cid().clone());

    // h2 holds ONLY the root object (RootOnly partial cache) -> present=true, complete=false!
    let h2_store = Arc::new(MemoryLocalStore::unlimited());
    let root_raw = h0_store.get_durable_object(dag.root_ref.cid()).unwrap();
    block_on_ready(h2_store.put_object(dag.root_ref.cid(), root_raw)).unwrap();
    block_on_ready(h2_store.flush()).unwrap();
    let (_, _, _) = cluster.add_host(HostConfig::new(root_only_id.clone()), 602, h2_store);

    // h3 repairs with k_target = 3: even though 3 peers hold root_cid itself,
    // only 2 hold complete copies, so h3 inspects root links and repairs every
    // under-replicated child (5 children) without over-replicating root_cid!
    let (_, h3, h3_store) = cluster.add_host(
        HostConfig::new(repair_id.clone())
            .with_known_peers([h0_id.clone(), h1_id.clone(), root_only_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_tracked_roots([dag.root_ref.cid().clone()]),
            ),
        603,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let rep_h3 = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3.total_objects_pulled, (dag.all_cids.len() - 1) as u64);
    assert_eq!(rep_h3.flushes_completed, 1);
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Second pass on h3 revalidates local and remote descendants without pulling
    // any objects or over-replicating root_cid.
    let rep_h3_second = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_second.total_objects_pulled, 0);
    assert_eq!(rep_h3_second.flushes_completed, 0);
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));

    // Corrupt one of h3's locally stored children while leaving h0, h1, and h2
    // online and reachable: h3 lacks root_cid locally, yet revalidation catches
    // the corrupted child and repairs it back to k_target = 3 durable copies!
    let corrupted_child = dag.page_p1_ref.cid().clone();
    assert!(h3_store.corrupt_stored_object(&corrupted_child));
    assert_eq!(cluster.count_durable_copies(&corrupted_child), 2);
    let rep_h3_corrupt = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_corrupt.total_objects_pulled, 1);
    assert_eq!(rep_h3_corrupt.flushes_completed, 1);
    assert!(block_on_ready(h3_store.is_object_durable(&corrupted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Exactly-full split-holder repair: pin an unrelated local object on h3,
    // clamp h3's budget to its exact current live byte count (available_bytes() == 0,
    // no volatile objects), and corrupt a stored child while h3 still lacks
    // root_cid. Revalidation must traverse root_cid's links in memory without
    // storing root_cid and repair the corrupted child in-place without
    // increasing usage or evicting pinned data!
    let pinned_local = block_on_ready(h3.write_object(
        &[],
        b"h3-pinned-local-archive",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ))
    .unwrap();
    let pinned_local_cid = pinned_local.object_ref.cid().clone();
    let exact_full_usage = h3_store.usage_snapshot();
    assert!(!exact_full_usage.has_unflushed_changes);
    h3_store.set_budget(exact_full_usage.live_bytes()).unwrap();
    assert_eq!(h3_store.usage_snapshot().available_bytes(), 0);

    let full_corrupted_child = dag.page_q_ref.cid().clone();
    assert!(h3_store.corrupt_stored_object(&full_corrupted_child));
    assert_eq!(h3_store.usage_snapshot().available_bytes(), 0);
    assert!(!h3_store.usage_snapshot().has_unflushed_changes);
    assert_eq!(cluster.count_durable_copies(&full_corrupted_child), 2);

    let rep_h3_full = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_full.total_objects_pulled, 1);
    assert_eq!(rep_h3_full.flushes_completed, 1);
    assert!(!rep_h3_full.budget_exhausted);
    assert!(block_on_ready(h3_store.is_object_durable(&full_corrupted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    let after_full_usage = h3_store.usage_snapshot();
    assert_eq!(after_full_usage.live_bytes(), exact_full_usage.live_bytes());
    assert_eq!(
        after_full_usage.durable_bytes(),
        exact_full_usage.durable_bytes()
    );
    assert!(after_full_usage.is_within_budget());
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());
    assert_eq!(
        block_on_ready(h3_store.get_object(&pinned_local_cid))
            .unwrap()
            .len(),
        pinned_local.bytes_written as usize
    );
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Volunteered exactly-full split-holder repair: volunteering for root_cid
    // must NOT disable in-memory traversal or zero-net-capacity repair of a
    // locally corrupted child when storing an additional volunteered copy of
    // root_cid is impossible (both at 0 bytes headroom and at tight nonzero
    // headroom smaller than root_cid).
    assert!(h3.volunteer_root(dag.root_ref.cid().clone()));
    let vol_corrupted_child = dag.page_p1_ref.cid().clone();
    assert!(h3_store.corrupt_stored_object(&vol_corrupted_child));
    assert_eq!(h3_store.usage_snapshot().available_bytes(), 0);
    assert!(!h3_store.usage_snapshot().has_unflushed_changes);
    assert_eq!(cluster.count_durable_copies(&vol_corrupted_child), 2);

    let rep_h3_vol_full = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_vol_full.total_objects_pulled, 1);
    assert_eq!(rep_h3_vol_full.flushes_completed, 1);
    assert!(rep_h3_vol_full.budget_exhausted);
    assert!(block_on_ready(h3_store.is_object_durable(&vol_corrupted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    let after_vol_full_usage = h3_store.usage_snapshot();
    assert_eq!(
        after_vol_full_usage.live_bytes(),
        exact_full_usage.live_bytes()
    );
    assert_eq!(
        after_vol_full_usage.durable_bytes(),
        exact_full_usage.durable_bytes()
    );
    assert!(after_vol_full_usage.is_within_budget());
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());
    assert_eq!(
        block_on_ready(h3_store.get_object(&pinned_local_cid))
            .unwrap()
            .len(),
        pinned_local.bytes_written as usize
    );
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Tight nonzero headroom (< root_cid size) while volunteered: storing
    // root_cid hits StorePullOutcome::BudgetExhausted, yet the already-fetched
    // root envelope still traverses links in memory to repair a corrupted child.
    h3_store
        .set_budget(exact_full_usage.live_bytes() + 1)
        .unwrap();
    let vol_tight_corrupted_child = dag.page_q_ref.cid().clone();
    assert!(h3_store.corrupt_stored_object(&vol_tight_corrupted_child));
    assert_eq!(cluster.count_durable_copies(&vol_tight_corrupted_child), 2);

    let rep_h3_vol_tight = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_vol_tight.total_objects_pulled, 1);
    assert_eq!(rep_h3_vol_tight.flushes_completed, 1);
    assert!(rep_h3_vol_tight.budget_exhausted);
    assert!(block_on_ready(h3_store.is_object_durable(&vol_tight_corrupted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    let after_vol_tight_usage = h3_store.usage_snapshot();
    assert_eq!(
        after_vol_tight_usage.live_bytes(),
        exact_full_usage.live_bytes()
    );
    assert_eq!(
        after_vol_tight_usage.durable_bytes(),
        exact_full_usage.durable_bytes()
    );
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Tight nonzero headroom while STILL volunteered: delete and flush page Q
    // so freed space accommodates Q but NOT the larger root_cid. Storing the
    // oversized optional volunteered root hits CapacityExceeded and reports
    // budget_exhausted, yet positive remaining headroom must still allow
    // repairing under-replicated page Q back to k_target = 3 without storing
    // root_cid or evicting pinned data.
    let vol_tight_deleted_child = dag.page_q_ref.cid().clone();
    let page_q_size = h0_store
        .get_durable_object(&vol_tight_deleted_child)
        .unwrap()
        .len() as u64;
    let root_size = h0_store
        .get_durable_object(dag.root_ref.cid())
        .unwrap()
        .len() as u64;
    assert!(page_q_size + 1 < root_size);

    block_on_ready(h3_store.delete_object(&vol_tight_deleted_child)).unwrap();
    block_on_ready(h3_store.flush()).unwrap();
    assert_eq!(h3_store.usage_snapshot().available_bytes(), page_q_size + 1);
    assert_eq!(cluster.count_durable_copies(&vol_tight_deleted_child), 2);

    let rep_h3_vol_tight_delete = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_vol_tight_delete.total_objects_pulled, 1);
    assert_eq!(rep_h3_vol_tight_delete.flushes_completed, 1);
    assert!(rep_h3_vol_tight_delete.budget_exhausted);
    assert!(block_on_ready(h3_store.is_object_durable(&vol_tight_deleted_child)).unwrap());
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    let after_vol_tight_delete_usage = h3_store.usage_snapshot();
    assert_eq!(
        after_vol_tight_delete_usage.live_bytes(),
        exact_full_usage.live_bytes()
    );
    assert_eq!(
        after_vol_tight_delete_usage.durable_bytes(),
        exact_full_usage.durable_bytes()
    );
    assert!(after_vol_tight_delete_usage.is_within_budget());
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());
    assert_eq!(
        block_on_ready(h3_store.get_object(&pinned_local_cid))
            .unwrap()
            .len(),
        pinned_local.bytes_written as usize
    );
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Subsequent pass under the same tight budget + volunteering remains
    // converged with zero additional pulls and intact pins.
    let rep_h3_vol_tight_follow_up = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_vol_tight_follow_up.total_objects_pulled, 0);
    assert_eq!(rep_h3_vol_tight_follow_up.flushes_completed, 0);
    assert!(rep_h3_vol_tight_follow_up.budget_exhausted);
    assert!(!h3_store.contains_durable_object(dag.root_ref.cid()));
    assert!(h3_store.contains_durable_object(&pinned_local_cid));
    assert!(block_on_ready(h3_store.is_pinned(&pinned_local_cid)).unwrap());

    assert!(h3.unvolunteer_root(dag.root_ref.cid()));

    // Restore unlimited headroom for the subsequent deletion and departure checks.
    h3_store.set_budget(u64::MAX).unwrap();

    // Delete one of h3's locally stored children (flushed) while all peers stay
    // reachable: h3 detects the missing child and restores k_target = 3!
    let deleted_child = dag.page_q_ref.cid().clone();
    block_on_ready(h3_store.delete_object(&deleted_child)).unwrap();
    block_on_ready(h3_store.flush()).unwrap();
    assert_eq!(cluster.count_durable_copies(&deleted_child), 2);
    let rep_h3_delete = block_on_ready(h3.reconcile_once()).unwrap();
    assert_eq!(rep_h3_delete.total_objects_pulled, 1);
    assert_eq!(rep_h3_delete.flushes_completed, 1);
    assert!(block_on_ready(h3_store.is_object_durable(&deleted_child)).unwrap());
    for cid in &dag.all_cids {
        assert_eq!(cluster.count_durable_copies(cid), 3);
    }

    // Corrupt a descendant on a reachable remote holder (h1) while h0, h1, and
    // h2 remain online and still hold root_cid: another peer without that leaf
    // (h5) detects the under-replicated descendant without any peer disconnecting
    // and restores k_target = 3 durable copies!
    let remote_lost_leaf = dag.atlas_leaf_ref.cid().clone();
    assert!(cluster.hosts[1].2.corrupt_stored_object(&remote_lost_leaf));
    assert!(!block_on_ready(cluster.hosts[1].2.is_object_durable(&remote_lost_leaf)).unwrap());
    let watcher_id = PeerId::from_static(b"h5-watcher");
    let (_, h5, h5_store) = cluster.add_host(
        HostConfig::new(watcher_id)
            .with_known_peers([
                h0_id.clone(),
                h1_id.clone(),
                root_only_id.clone(),
                repair_id.clone(),
            ])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_tracked_roots([dag.root_ref.cid().clone()]),
            ),
        605,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    // Pass 1 on h5 with h1 holding corrupted leaf -> repairs ONLY that leaf!
    let rep_h5 = block_on_ready(h5.reconcile_once()).unwrap();
    assert_eq!(rep_h5.total_objects_pulled, 1);
    assert_eq!(rep_h5.flushes_completed, 1);
    assert!(block_on_ready(h5_store.is_object_durable(&remote_lost_leaf)).unwrap());
    // Restore h1's copy so the departure test below starts with clean 3-way copies.
    let good_leaf = h0_store.get_durable_object(&remote_lost_leaf).unwrap();
    block_on_ready(cluster.hosts[1].2.put_object(&remote_lost_leaf, good_leaf)).unwrap();
    block_on_ready(cluster.hosts[1].2.flush()).unwrap();

    // If the RootOnly peer h2 departs, h3 detects the missing holder,
    // and pulls root_cid to reach CompleteCopy (restoring k_target = 3 copies
    // of root_cid!).
    cluster.transport.unregister_peer(&root_only_id);
    let rep_h3_after_depart = block_on_ready(h3.reconcile_once()).unwrap();
    assert!(!rep_h3_after_depart.roots[0].skipped_healthy);
    assert_eq!(rep_h3_after_depart.total_objects_pulled, 1);
    assert_eq!(rep_h3_after_depart.flushes_completed, 1);
    assert!(h3_store.contains_durable_object(dag.root_ref.cid()));
    assert_eq!(
        block_on_ready(h3.root_completeness(dag.root_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // h4 explicitly volunteers spare capacity for the root -> pulls a full durable
    // copy even though every object already has 3 durable copies!
    let (_, h4, h4_store) = cluster.add_host(
        HostConfig::new(volunteer_id)
            .with_known_peers([h0_id, h1_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        604,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert!(h4.volunteer_root(dag.root_ref.cid().clone()));
    let rep_h4 = block_on_ready(h4.reconcile_once()).unwrap();
    assert_eq!(rep_h4.total_objects_pulled as usize, dag.all_cids.len());
    assert_eq!(
        block_on_ready(h4.root_completeness(dag.root_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    for cid in &dag.all_cids {
        assert!(h4_store.contains_durable_object(cid));
    }
}

#[test]
fn shutdown_and_parent_task_group_cancel_background_replication_with_zero_ghost_wakeups() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let peer_a = PeerId::from_static(b"peer-a");
    let peer_b = PeerId::from_static(b"peer-b");

    // Host A (running via child TaskGroup to simulate simulator host sleep/crash).
    let parent_group = TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>);
    let host_a = Host::new(
        HostConfig::new(peer_a)
            .with_known_peers([peer_b.clone()])
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(3)
                    .with_reconcile_interval(DurationNs::from_secs(5))
                    .with_initial_jitter_max(DurationNs::from_secs(1)),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(700)),
            parent_group.child_group(),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );

    let host_b = Host::new(
        HostConfig::new(peer_b.clone()).with_replication(
            ReplicationConfig::new()
                .with_k_target(3)
                .with_reconcile_interval(DurationNs::from_secs(5))
                .with_initial_jitter_max(DurationNs::ZERO),
        ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(701)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    transport.register_peer(peer_b, host_b.peer_handler());

    host_a.start().unwrap();
    host_b.start().unwrap();
    assert_eq!(host_a.active_background_tasks(), 1);
    assert_eq!(host_b.active_background_tasks(), 1);

    // Let host A execute at least one background pass.
    drive_clock_for(&clock, &spawner, DurationNs::from_secs(6));
    assert!(host_a.replication_stats().passes_completed >= 1);

    // Parent group shutdown (models host sleep/crash in collective-sim).
    parent_group.shutdown();
    host_b.shutdown();
    spawner.run_until_stalled();

    assert_eq!(host_a.active_background_tasks(), 0);
    assert_eq!(host_b.active_background_tasks(), 0);
    assert_eq!(spawner.live_executor_tasks(), 0);
    block_on_ready(host_a.wait_idle());
    block_on_ready(host_b.wait_idle());

    // Advance clock arbitrarily far: ZERO pending timers, ZERO ghost wakeups, ZERO wire calls!
    transport.clear_recorded_calls();
    let passes_before = host_a.replication_stats().passes_completed;
    assert!(clock.next_deadline().is_none());
    drive_clock_steps(&clock, &spawner, 50);
    clock.advance(DurationNs::from_secs(3600));
    spawner.run_until_stalled();

    assert_eq!(host_a.replication_stats().passes_completed, passes_before);
    assert!(transport.recorded_calls().is_empty());
}

#[test]
fn protocol_state_diagnostics_and_unflushed_cache_durability_accounting() {
    let mut cluster = TestCluster::new();
    let pub_id = PeerId::from_static(b"pub");
    let reader_id = PeerId::from_static(b"reader");

    let (_, publisher, _) = cluster.add_host(
        HostConfig::new(pub_id.clone()),
        800,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let leaf = block_on_ready(publisher.write_object(
        &[],
        b"diagnostic-leaf",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ))
    .unwrap();
    let leaf_cid = leaf.object_ref.cid().clone();

    let (_, reader, _) = cluster.add_host(
        HostConfig::new(reader_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_cache_policy(CachePolicy::Opportunistic)
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        801,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Baseline diagnostics: 1 known peer, 0 tracked roots, 0 unflushed objects.
    let d0 = reader.protocol_state_diagnostics();
    assert_eq!(d0.known_peers_count, 1);
    assert_eq!(d0.tracked_roots_count, 0);
    assert_eq!(d0.volunteered_roots_count, 0);
    assert_eq!(d0.unflushed_objects_count, 0);
    assert_eq!(d0.index_entries, 1);
    assert_eq!(d0.state_bytes, pub_id.as_bytes().len() as u64);

    // Remote read under CachePolicy::Opportunistic caches leaf_cid as volatile
    // (unflushed): diagnostics track it AND OP_HAS_OBJECT reports absent!
    let _ = block_on_ready(reader.fetch_object_bytes(&leaf_cid)).unwrap();
    let d1 = reader.protocol_state_diagnostics();
    assert_eq!(d1.unflushed_objects_count, 1);
    assert_eq!(d1.index_entries, 2);
    assert_eq!(
        d1.state_bytes,
        pub_id.as_bytes().len() as u64 + leaf_cid.as_canonical_bytes().len() as u64
    );

    let probe_before_flush =
        block_on_ready(publisher.peer_client().has_object(&reader_id, &leaf_cid)).unwrap();
    assert!(!probe_before_flush.is_present());

    // Tracking & volunteering leaf_cid updates diagnostics and reconciliation
    // flushes the volatile local copy to durable storage without re-fetching!
    assert!(reader.volunteer_root(leaf_cid.clone()));
    let d2 = reader.protocol_state_diagnostics();
    assert_eq!(d2.tracked_roots_count, 1);
    assert_eq!(d2.volunteered_roots_count, 1);
    assert_eq!(
        d2.state_bytes,
        d1.state_bytes + leaf_cid.as_canonical_bytes().len() as u64 + 1 + 8
    );

    cluster.transport.clear_recorded_calls();
    let rep = block_on_ready(reader.reconcile_once()).unwrap();
    assert_eq!(rep.total_objects_pulled, 0);
    assert_eq!(rep.flushes_completed, 1);

    // After flush: unflushed_objects_count drops to 0 and OP_HAS_OBJECT reports durable complete!
    let d3 = reader.protocol_state_diagnostics();
    assert_eq!(d3.unflushed_objects_count, 0);
    let probe_after_flush =
        block_on_ready(publisher.peer_client().has_object(&reader_id, &leaf_cid)).unwrap();
    assert!(probe_after_flush.is_present());
    assert!(probe_after_flush.is_complete_copy());

    // Untracking decreases tracked_roots_count and state_bytes cleanly.
    assert!(reader.untrack_root(&leaf_cid));
    let d4 = reader.protocol_state_diagnostics();
    assert_eq!(d4.tracked_roots_count, 0);
    assert_eq!(d4.volunteered_roots_count, 0);
    assert_eq!(d4, d0);
}

#[test]
fn seeded_replication_is_bit_deterministic_across_independent_runs() {
    #[derive(Debug, PartialEq, Eq)]
    struct DeterminismSnapshot {
        durable_sets: Vec<BTreeSet<Cid>>,
        call_log: Vec<(PeerId, String)>,
        state_bytes: Vec<u64>,
    }

    fn run_once() -> DeterminismSnapshot {
        let mut cluster = TestCluster::new();
        let peer_ids: Vec<PeerId> = (0..5)
            .map(|i| PeerId::new(format!("det-{i}").into_bytes()))
            .collect();

        for (idx, peer_id) in peer_ids.iter().enumerate() {
            let cfg = HostConfig::new(peer_id.clone())
                .with_known_peers(peer_ids.iter().cloned())
                .with_replication(
                    ReplicationConfig::new()
                        .with_k_target(3)
                        .with_reconcile_interval(DurationNs::from_secs(10))
                        .with_initial_jitter_max(DurationNs::from_secs(10)),
                );
            cluster.add_host(
                cfg,
                900 + idx as u64,
                Arc::new(MemoryLocalStore::unlimited()),
            );
        }

        for (_, host, _) in &cluster.hosts {
            host.start().unwrap();
        }
        let _ = publish_test_dag(&cluster.hosts[0].1, ObjectEncryption::Keyed, None);
        drive_clock_for(&cluster.clock, &cluster.spawner, DurationNs::from_secs(12));

        let durable_sets: Vec<BTreeSet<Cid>> = cluster
            .hosts
            .iter()
            .map(|(_, _, store)| store.durable_object_cids())
            .collect();
        let call_log: Vec<(PeerId, String)> = cluster
            .transport
            .recorded_calls()
            .into_iter()
            .map(|c| (c.peer, c.op.as_str().to_owned()))
            .collect();
        let state_bytes: Vec<u64> = cluster
            .hosts
            .iter()
            .map(|(_, host, _)| host.protocol_state_diagnostics().state_bytes)
            .collect();

        for (_, host, _) in &cluster.hosts {
            host.shutdown();
        }
        DeterminismSnapshot {
            durable_sets,
            call_log,
            state_bytes,
        }
    }

    let first = run_once();
    let second = run_once();
    assert_eq!(first, second);
}

#[test]
fn mixed_durable_volatile_store_refuses_premature_completeness_and_flushes_untracked_volatile() {
    let mut cluster = TestCluster::new();
    let host_id = PeerId::from_static(b"mixed-host");
    let observer_id = PeerId::from_static(b"observer");

    let store = Arc::new(MemoryLocalStore::unlimited());
    let (_, host, _) = cluster.add_host(
        HostConfig::new(host_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        1000,
        Arc::clone(&store),
    );
    let (_, observer, _) = cluster.add_host(
        HostConfig::new(observer_id).with_known_peers([host_id.clone()]),
        1001,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // 1. Write and flush object A and parent P (linking to child C).
    let (durable_a, _) = host
        .encode_object(
            &[],
            b"durable-leaf-a",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (volatile_b, _) = host
        .encode_object(
            &[],
            b"volatile-leaf-b",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (volatile_child, _) = host
        .encode_object(
            &[],
            b"volatile-child-c",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (flushed_parent, _) = host
        .encode_object(
            std::slice::from_ref(volatile_child.cid()),
            b"flushed-parent-p",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    block_on_ready(store.put_object(durable_a.cid(), Arc::from(durable_a.raw_bytes()))).unwrap();
    block_on_ready(store.put_object(flushed_parent.cid(), Arc::from(flushed_parent.raw_bytes())))
        .unwrap();
    block_on_ready(store.flush()).unwrap();

    // 2. Write volatile_b and volatile_child directly to store (bypassing Host's
    //    unflushed_objects set, matching PeerClient::get_object_into_store) WITHOUT flush.
    block_on_ready(store.put_object(volatile_b.cid(), Arc::from(volatile_b.raw_bytes()))).unwrap();
    block_on_ready(store.put_object(volatile_child.cid(), Arc::from(volatile_child.raw_bytes())))
        .unwrap();

    // Durable total is nonzero, yet Host::root_completeness and OP_HAS_OBJECT MUST
    // refuse to claim volatile_b or flushed_parent is durably complete!
    assert_eq!(
        block_on_ready(host.root_completeness(durable_a.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(host.root_completeness(volatile_b.cid())).unwrap(),
        CompletenessStatus::Incomplete {
            missing: vec![volatile_b.cid().clone()],
        }
    );
    assert_eq!(
        block_on_ready(host.root_completeness(flushed_parent.cid())).unwrap(),
        CompletenessStatus::Incomplete {
            missing: vec![volatile_child.cid().clone()],
        }
    );
    assert_eq!(
        block_on_ready(
            observer
                .peer_client()
                .has_object(&host_id, volatile_b.cid())
        )
        .unwrap(),
        HasObjectResponse::absent()
    );
    assert_eq!(
        block_on_ready(
            observer
                .peer_client()
                .has_object(&host_id, flushed_parent.cid())
        )
        .unwrap(),
        HasObjectResponse::present_partial()
    );

    // 3. Track both roots with ZERO remote peers and run reconcile_once():
    //    reconciliation discovers the untracked volatile objects and flushes them
    //    without pulling any objects over the network.
    assert!(host.track_root(volatile_b.cid().clone()));
    assert!(host.track_root(flushed_parent.cid().clone()));
    let rep = block_on_ready(host.reconcile_once()).unwrap();
    assert_eq!(rep.total_objects_pulled, 0);
    assert!(rep.flushes_completed >= 1);

    assert_eq!(
        block_on_ready(host.root_completeness(volatile_b.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(host.root_completeness(flushed_parent.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(
            observer
                .peer_client()
                .has_object(&host_id, volatile_b.cid())
        )
        .unwrap(),
        HasObjectResponse::present_complete()
    );
    assert_eq!(
        block_on_ready(
            observer
                .peer_client()
                .has_object(&host_id, flushed_parent.cid())
        )
        .unwrap(),
        HasObjectResponse::present_complete()
    );
}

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
struct FaultStoreHooks {
    put_errors: VecDeque<LocalStoreError>,
    is_durable_errors: VecDeque<LocalStoreError>,
    is_pinned_errors: VecDeque<LocalStoreError>,
    delete_errors: VecDeque<LocalStoreError>,
    flush_outcomes: VecDeque<Result<(), LocalStoreError>>,
    flush_gates: VecDeque<ManualGate>,
}

struct FaultInjectStore {
    inner: Arc<MemoryLocalStore>,
    hooks: Mutex<FaultStoreHooks>,
}

impl FaultInjectStore {
    fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            hooks: Mutex::new(FaultStoreHooks::default()),
        }
    }

    fn fail_next_put(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().put_errors.push_back(err);
    }

    fn fail_next_is_object_durable(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().is_durable_errors.push_back(err);
    }

    fn fail_next_is_pinned(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().is_pinned_errors.push_back(err);
    }

    fn fail_next_delete(&self, err: LocalStoreError) {
        self.hooks.lock().unwrap().delete_errors.push_back(err);
    }

    fn allow_next_flush(&self) {
        self.hooks.lock().unwrap().flush_outcomes.push_back(Ok(()));
    }

    fn fail_next_flush(&self, err: LocalStoreError) {
        self.hooks
            .lock()
            .unwrap()
            .flush_outcomes
            .push_back(Err(err));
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

#[test]
fn local_store_put_and_flush_failures_propagate_and_retry_cleanly() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let pub_id = PeerId::from_static(b"pub");
    let pub_store = Arc::new(MemoryLocalStore::unlimited());
    let publisher = Host::new(
        HostConfig::new(pub_id.clone()).with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1100)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&pub_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(pub_id.clone(), publisher.peer_handler());
    let dag = publish_test_dag(&publisher, ObjectEncryption::Public, None);
    let root_cid = dag.root_ref.cid().clone();
    let dag_total_bytes: u64 = dag
        .all_cids
        .iter()
        .map(|cid| pub_store.get_durable_object(cid).unwrap().len() as u64)
        .sum();

    // 1. put_object failure propagates ReplicationError::LocalStore with original error,
    //    preserves already-completed root discovery without incrementing passes_completed,
    //    and succeeds cleanly on retry with exact cumulative counts.
    let put_mem = Arc::new(MemoryLocalStore::unlimited());
    let put_store = Arc::new(FaultInjectStore::new(Arc::clone(&put_mem)));
    let put_peer_id = PeerId::from_static(b"put-fault-replica");
    let put_host = Host::new(
        HostConfig::new(put_peer_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1101)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&put_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(put_peer_id.clone(), put_host.peer_handler());

    put_store.fail_next_put(LocalStoreError::Io("disk write fault".into()));
    let put_err = block_on_ready(put_host.reconcile_once()).unwrap_err();
    assert_eq!(
        put_err,
        ReplicationError::LocalStore(LocalStoreError::Io("disk write fault".into()))
    );
    let s1 = put_host.replication_stats();
    assert_eq!(s1.passes_completed, 0);
    assert_eq!(s1.passes_failed, 1);
    assert_eq!(s1.local_store_errors, 1);
    assert_eq!(s1.roots_discovered, 1);
    assert_eq!(s1.objects_pulled, 0);
    assert_eq!(s1.bytes_pulled, 0);
    assert_eq!(s1.flushes_completed, 0);
    assert_eq!(put_host.last_replication_error(), Some(put_err));
    assert_eq!(
        block_on_ready(publisher.peer_client().has_object(&put_peer_id, &root_cid)).unwrap(),
        HasObjectResponse::absent()
    );

    let rep_retry = block_on_ready(put_host.reconcile_once()).unwrap();
    assert_eq!(rep_retry.roots_discovered, 0);
    assert_eq!(rep_retry.total_objects_pulled as usize, dag.all_cids.len());
    assert_eq!(rep_retry.total_bytes_pulled, dag_total_bytes);
    assert_eq!(rep_retry.flushes_completed, 1);
    let s2 = put_host.replication_stats();
    assert_eq!(s2.passes_completed, 1);
    assert_eq!(s2.passes_failed, 1);
    assert_eq!(s2.local_store_errors, 1);
    assert_eq!(s2.roots_discovered, 1);
    assert_eq!(s2.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(s2.bytes_pulled, dag_total_bytes);
    assert_eq!(s2.flushes_completed, 1);
    assert!(put_host.last_replication_error().is_none());
    assert_eq!(
        block_on_ready(put_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // 2. flush failure propagates ReplicationError::LocalStore, refuses premature
    //    durable-copy claims, preserves completed discovery/pull diagnostics, and
    //    subsequent retry flushes volatile objects cleanly without double-counting.
    let flush_mem = Arc::new(MemoryLocalStore::unlimited());
    let flush_store = Arc::new(FaultInjectStore::new(Arc::clone(&flush_mem)));
    let flush_peer_id = PeerId::from_static(b"flush-fault-replica");
    let flush_host = Host::new(
        HostConfig::new(flush_peer_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1102)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&flush_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(flush_peer_id.clone(), flush_host.peer_handler());

    flush_store.fail_next_flush(LocalStoreError::Io("fsync failed".into()));
    let flush_err = block_on_ready(flush_host.reconcile_once()).unwrap_err();
    assert_eq!(
        flush_err,
        ReplicationError::LocalStore(LocalStoreError::Io("fsync failed".into()))
    );
    let fs1 = flush_host.replication_stats();
    assert_eq!(fs1.passes_completed, 0);
    assert_eq!(fs1.passes_failed, 1);
    assert_eq!(fs1.local_store_errors, 1);
    assert_eq!(fs1.roots_discovered, 1);
    assert_eq!(fs1.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(fs1.bytes_pulled, dag_total_bytes);
    assert_eq!(fs1.flushes_completed, 0);
    assert_eq!(flush_host.last_replication_error(), Some(flush_err));
    // Objects are volatile only -> NO premature durable copy claim!
    assert!(!flush_mem.contains_durable_object(&root_cid));
    assert!(
        !block_on_ready(flush_host.root_completeness(&root_cid))
            .unwrap()
            .is_complete_copy()
    );
    assert_eq!(
        block_on_ready(
            publisher
                .peer_client()
                .has_object(&flush_peer_id, &root_cid)
        )
        .unwrap(),
        HasObjectResponse::absent()
    );

    // Retry commits the already-pulled volatile objects without re-fetching them,
    // and cumulative object, byte, discovery, and flush counts are recorded once.
    let flush_retry = block_on_ready(flush_host.reconcile_once()).unwrap();
    assert_eq!(flush_retry.roots_discovered, 0);
    assert_eq!(flush_retry.total_objects_pulled, 0);
    assert_eq!(flush_retry.total_bytes_pulled, 0);
    assert_eq!(flush_retry.flushes_completed, 1);
    let fs2 = flush_host.replication_stats();
    assert_eq!(fs2.passes_completed, 1);
    assert_eq!(fs2.passes_failed, 1);
    assert_eq!(fs2.local_store_errors, 1);
    assert_eq!(fs2.roots_discovered, 1);
    assert_eq!(fs2.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(fs2.bytes_pulled, dag_total_bytes);
    assert_eq!(fs2.flushes_completed, 1);
    assert!(flush_host.last_replication_error().is_none());
    assert_eq!(
        block_on_ready(flush_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(
            publisher
                .peer_client()
                .has_object(&flush_peer_id, &root_cid)
        )
        .unwrap(),
        HasObjectResponse::present_complete()
    );

    // 3. Background loop records storage failures visibly and retries on next tick.
    let bg_mem = Arc::new(MemoryLocalStore::unlimited());
    let bg_store = Arc::new(FaultInjectStore::new(Arc::clone(&bg_mem)));
    let bg_peer_id = PeerId::from_static(b"bg-fault-replica");
    let bg_host = Host::new(
        HostConfig::new(bg_peer_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_reconcile_interval(DurationNs::from_secs(5))
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1103)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&bg_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(bg_peer_id, bg_host.peer_handler());

    bg_store.fail_next_flush(LocalStoreError::Io("transient bg fsync".into()));
    bg_host.start().unwrap();
    spawner.run_until_stalled();

    // First background pass failed visibly without killing the loop, while
    // retaining completed discovery and pull diagnostics.
    let bg_s1 = bg_host.replication_stats();
    assert_eq!(bg_s1.passes_completed, 0);
    assert_eq!(bg_s1.passes_failed, 1);
    assert_eq!(bg_s1.local_store_errors, 1);
    assert_eq!(bg_s1.roots_discovered, 1);
    assert_eq!(bg_s1.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(bg_s1.bytes_pulled, dag_total_bytes);
    assert_eq!(bg_s1.flushes_completed, 0);
    assert_eq!(
        bg_host.last_replication_error(),
        Some(ReplicationError::LocalStore(LocalStoreError::Io(
            "transient bg fsync".into()
        )))
    );
    assert!(!bg_mem.contains_durable_object(&root_cid));

    // Next periodic tick retries and succeeds cleanly.
    drive_clock_for(&clock, &spawner, DurationNs::from_secs(6));
    let bg_s2 = bg_host.replication_stats();
    assert!(bg_s2.passes_completed >= 1);
    assert_eq!(bg_s2.passes_failed, 1);
    assert_eq!(bg_s2.roots_discovered, 1);
    assert_eq!(bg_s2.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(bg_s2.bytes_pulled, dag_total_bytes);
    assert_eq!(bg_s2.flushes_completed, 1);
    assert!(bg_host.last_replication_error().is_none());
    assert_eq!(
        block_on_ready(bg_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    bg_host.shutdown();

    // 4. Multi-root pass where an earlier root flushes cleanly and a later root
    //    fails flush: completed discovery, pulls, bytes, and the earlier root's
    //    successful flush are all preserved, and retry records the second flush
    //    without double-counting earlier work.
    let (second_enc, second_ref) = publisher
        .encode_object(
            &[],
            b"second-independent-edition-payload",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let second_root_cid = second_ref.cid().clone();
    let second_root_bytes = second_enc.raw_bytes().len() as u64;
    block_on_ready(publisher.publish_dag(
        [second_enc],
        second_ref,
        &PublishOptions::new().with_pin_roots(false),
    ))
    .unwrap();

    let multi_mem = Arc::new(MemoryLocalStore::unlimited());
    let multi_store = Arc::new(FaultInjectStore::new(Arc::clone(&multi_mem)));
    let multi_peer_id = PeerId::from_static(b"multi-root-fault-replica");
    let multi_host = Host::new(
        HostConfig::new(multi_peer_id.clone())
            .with_known_peers([pub_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1104)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&multi_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(multi_peer_id, multi_host.peer_handler());

    // First root's flush succeeds; second root's flush fails.
    multi_store.allow_next_flush();
    multi_store.fail_next_flush(LocalStoreError::Io("second root fsync failed".into()));
    let multi_err = block_on_ready(multi_host.reconcile_once()).unwrap_err();
    assert_eq!(
        multi_err,
        ReplicationError::LocalStore(LocalStoreError::Io("second root fsync failed".into()))
    );

    let total_objects_expected = (dag.all_cids.len() + 1) as u64;
    let total_bytes_expected = dag_total_bytes + second_root_bytes;
    let ms1 = multi_host.replication_stats();
    assert_eq!(ms1.passes_completed, 0);
    assert_eq!(ms1.passes_failed, 1);
    assert_eq!(ms1.local_store_errors, 1);
    assert_eq!(ms1.roots_discovered, 2);
    assert_eq!(ms1.objects_pulled, total_objects_expected);
    assert_eq!(ms1.bytes_pulled, total_bytes_expected);
    assert_eq!(ms1.flushes_completed, 1);

    // Retry commits only the second root's volatile objects; cumulative totals
    // record every discovery, object, byte, and flush exactly once.
    let multi_retry = block_on_ready(multi_host.reconcile_once()).unwrap();
    assert_eq!(multi_retry.roots_discovered, 0);
    assert_eq!(multi_retry.total_objects_pulled, 0);
    assert_eq!(multi_retry.total_bytes_pulled, 0);
    assert_eq!(multi_retry.flushes_completed, 1);
    let ms2 = multi_host.replication_stats();
    assert_eq!(ms2.passes_completed, 1);
    assert_eq!(ms2.passes_failed, 1);
    assert_eq!(ms2.local_store_errors, 1);
    assert_eq!(ms2.roots_discovered, 2);
    assert_eq!(ms2.objects_pulled, total_objects_expected);
    assert_eq!(ms2.bytes_pulled, total_bytes_expected);
    assert_eq!(ms2.flushes_completed, 2);
    assert_eq!(
        block_on_ready(multi_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(multi_host.root_completeness(&second_root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
}

#[test]
fn tracked_roots_wire_limit_enforcement_and_publish_overflow_reporting() {
    // 1. Explicit validation rejects ceilings above OP_LIST_ROOTS wire limit (256).
    assert_eq!(
        ReplicationConfig::new().try_with_max_tracked_roots(MAX_TRACKED_ROOTS_LIMIT + 1),
        Err(ReplicationError::TrackedRootsLimitExceeded {
            requested: MAX_TRACKED_ROOTS_LIMIT + 1,
            max_supported: MAX_TRACKED_ROOTS_LIMIT,
        })
    );
    let clamped_cfg = ReplicationConfig::new().with_max_tracked_roots(MAX_TRACKED_ROOTS_LIMIT + 44);
    assert_eq!(clamped_cfg.max_tracked_roots, MAX_TRACKED_ROOTS_LIMIT);

    // Even direct field mutation above 256 is clamped by Host::new.
    let mut raw_over_cfg = ReplicationConfig::new().with_k_target(2);
    raw_over_cfg.max_tracked_roots = MAX_TRACKED_ROOTS_LIMIT + 10;

    let mut cluster = TestCluster::new();
    let pub_id = PeerId::from_static(b"pub-256");
    let peer_id = PeerId::from_static(b"poller");

    let (_, publisher, pub_store) = cluster.add_host(
        HostConfig::new(pub_id.clone()).with_replication(raw_over_cfg),
        1200,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert_eq!(publisher.max_tracked_roots(), MAX_TRACKED_ROOTS_LIMIT);
    assert_eq!(
        publisher
            .config()
            .replication
            .as_ref()
            .unwrap()
            .max_tracked_roots,
        MAX_TRACKED_ROOTS_LIMIT
    );

    let (_, poller, _) = cluster.add_host(
        HostConfig::new(peer_id)
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        1201,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // 2. Publish exactly 256 distinct roots: every accepted root MUST be
    //    returned verbatim by OP_LIST_ROOTS (including the lexicographically last).
    let mut published_cids = BTreeSet::new();
    let mut first_published: Option<(EncodedObject, ObjectRef)> = None;
    for i in 0..MAX_TRACKED_ROOTS_LIMIT {
        let payload = format!("edition-{i:04}");
        let (enc, obj_ref) = publisher
            .encode_object(
                &[],
                payload.as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        if i == 0 {
            first_published = Some((enc.clone(), obj_ref.clone()));
        }
        block_on_ready(publisher.publish_dag(
            [enc],
            obj_ref.clone(),
            &PublishOptions::new().with_pin_roots(false),
        ))
        .unwrap();
        published_cids.insert(obj_ref.cid().clone());
    }
    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);

    let wire_roots = block_on_ready(poller.peer_client().list_roots(&pub_id)).unwrap();
    let wire_set: BTreeSet<Cid> = wire_roots.into_iter().collect();
    assert_eq!(wire_set, published_cids);

    // Polling peer discovers all 256 roots cleanly via OP_LIST_ROOTS.
    let disc_report = block_on_ready(poller.reconcile_once()).unwrap();
    assert_eq!(disc_report.roots_discovered, MAX_TRACKED_ROOTS_LIMIT);
    assert_eq!(poller.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);

    // 3. Exceeding the 256 limit is reported across publish_dag,
    //    publish_access_envelope, track_root, volunteer_root, announce_root,
    //    and remote OP_ANNOUNCE_ROOT — without mutating LocalStore on publish error!
    let (over_enc, over_ref) = publisher
        .encode_object(
            &[],
            b"edition-257-overflow",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let over_cid = over_ref.cid().clone();

    assert_eq!(
        block_on_ready(publisher.publish_dag(
            [over_enc.clone()],
            over_ref.clone(),
            &PublishOptions::new().with_pin_roots(false),
        )),
        Err(PublishError::TrackedRootsFull {
            root_cid: over_cid.clone(),
            limit: MAX_TRACKED_ROOTS_LIMIT,
        })
    );
    assert!(!block_on_ready(pub_store.contains_object(&over_cid)).unwrap());
    assert!(!publisher.track_root(over_cid.clone()));
    assert!(!publisher.volunteer_root(over_cid.clone()));
    assert_eq!(
        block_on_ready(publisher.announce_root(&over_cid)),
        Err(ReplicationError::TrackedRootsFull {
            root_cid: over_cid.clone(),
            limit: MAX_TRACKED_ROOTS_LIMIT,
        })
    );
    assert!(!block_on_ready(poller.peer_client().announce_root(&pub_id, &over_cid)).unwrap());

    // Standalone publish_access_envelope also surfaces TrackedRootsFull cleanly.
    let dummy_env = AccessEnvelope::new(over_cid.clone(), Vec::new(), Vec::new(), None).unwrap();
    let env_err = block_on_ready(publisher.publish_access_envelope(&dummy_env, false)).unwrap_err();
    match env_err {
        PublishError::TrackedRootsFull { root_cid, limit } => {
            assert_eq!(limit, MAX_TRACKED_ROOTS_LIMIT);
            assert!(!block_on_ready(pub_store.contains_object(&root_cid)).unwrap());
        }
        other => panic!("expected PublishError::TrackedRootsFull, got {other:?}"),
    }

    // 4. Re-publishing an already-tracked root succeeds idempotently even when full.
    let (first_enc, first_ref) = first_published.unwrap();
    block_on_ready(publisher.publish_dag(
        [first_enc],
        first_ref.clone(),
        &PublishOptions::new().with_pin_roots(false),
    ))
    .unwrap();

    // 5. Untracking one root frees a slot so root #257 publishes and becomes discoverable!
    assert!(publisher.untrack_root(first_ref.cid()));
    block_on_ready(publisher.publish_dag(
        [over_enc],
        over_ref,
        &PublishOptions::new().with_pin_roots(false),
    ))
    .unwrap();
    let wire_roots_after = block_on_ready(poller.peer_client().list_roots(&pub_id)).unwrap();
    assert_eq!(wire_roots_after.len(), MAX_TRACKED_ROOTS_LIMIT);
    assert!(wire_roots_after.contains(&over_cid));

    // 6. Publishing with auto_track_published_roots = false succeeds even when full.
    let manual_id = PeerId::from_static(b"manual-pub");
    let (_, manual_pub, _) = cluster.add_host(
        HostConfig::new(manual_id).with_replication(
            ReplicationConfig::new()
                .with_max_tracked_roots(1)
                .with_auto_track_published_roots(false),
        ),
        1202,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert!(manual_pub.track_root(over_cid));
    let (extra_enc, extra_ref) = manual_pub
        .encode_object(
            &[],
            b"manual-untracked",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(manual_pub.publish_dag(
        [extra_enc],
        extra_ref,
        &PublishOptions::new().with_pin_roots(false),
    ))
    .unwrap();
    assert_eq!(manual_pub.tracked_roots().len(), 1);
}

#[test]
fn republish_untrack_interleaving_preserves_tracked_root_cap_and_wire_invariants() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let pub_id = PeerId::from_static(b"pub-gated-256");
    let poller_id = PeerId::from_static(b"poller-gated-256");
    let pub_mem = Arc::new(MemoryLocalStore::unlimited());
    let pub_store = Arc::new(FaultInjectStore::new(Arc::clone(&pub_mem)));

    let publisher = Host::new(
        HostConfig::new(pub_id.clone()).with_replication(
            ReplicationConfig::new()
                .with_k_target(2)
                .with_max_tracked_roots(MAX_TRACKED_ROOTS_LIMIT),
        ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1300)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&pub_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(pub_id.clone(), publisher.peer_handler());

    let poller = Host::new(
        HostConfig::new(poller_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1301)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    transport.register_peer(poller_id, poller.peer_handler());

    // Fill the tracked-root table to the exact 256-entry wire ceiling.
    let mut root_a: Option<(EncodedObject, ObjectRef)> = None;
    for i in 0..MAX_TRACKED_ROOTS_LIMIT {
        let payload = format!("interleave-root-{i:04}");
        let (enc, obj_ref) = publisher
            .encode_object(
                &[],
                payload.as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        if i == 0 {
            root_a = Some((enc.clone(), obj_ref.clone()));
        }
        block_on_ready(publisher.publish_dag(
            [enc],
            obj_ref,
            &PublishOptions::new().with_pin_roots(false),
        ))
        .unwrap();
    }
    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);

    let (enc_a, ref_a) = root_a.unwrap();
    let cid_a = ref_a.cid().clone();
    let (_, ref_b) = publisher
        .encode_object(
            &[],
            b"interleave-root-b-competitor",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let cid_b = ref_b.cid().clone();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // 1. Interleaving commit path: republish already-tracked A, suspend its
    //    flush, untrack A, attempt to accept B into the table (local track,
    //    volunteer, and remote OP_ANNOUNCE_ROOT), then resume A's flush.
    //    A's reservation must prevent B from stealing its slot so commit keeps
    //    tracked_roots <= 256 and OP_LIST_ROOTS stays valid on the wire.
    let gate = pub_store.gate_next_flush();
    let opts = PublishOptions::new().with_pin_roots(false);
    let mut repub_fut = pin!(publisher.publish_dag([enc_a.clone()], ref_a.clone(), &opts));
    assert!(repub_fut.as_mut().poll(&mut cx).is_pending());
    assert!(gate.is_entered());

    assert!(publisher.untrack_root(&cid_a));
    assert!(!publisher.track_root(cid_b.clone()));
    assert!(!publisher.volunteer_root(cid_b.clone()));
    assert!(!block_on_ready(poller.peer_client().announce_root(&pub_id, &cid_b)).unwrap());

    gate.release_ok();
    match repub_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(_)) => {}
        other => panic!("expected republished A to commit cleanly, got {other:?}"),
    }

    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);
    assert!(publisher.tracked_roots().contains(&cid_a));
    assert!(!publisher.tracked_roots().contains(&cid_b));
    let wire_roots = block_on_ready(poller.peer_client().list_roots(&pub_id)).unwrap();
    assert_eq!(wire_roots.len(), MAX_TRACKED_ROOTS_LIMIT);
    assert!(wire_roots.contains(&cid_a));
    assert!(!wire_roots.contains(&cid_b));

    // 2. Interleaving rollback path: republish A, suspend flush, untrack A,
    //    then fail flush. Dropping the reservation releases A's slot so B is
    //    accepted cleanly without exceeding 256 entries.
    let gate_err = pub_store.gate_next_flush();
    let mut repub_err_fut = pin!(publisher.publish_dag([enc_a], ref_a, &opts));
    assert!(repub_err_fut.as_mut().poll(&mut cx).is_pending());
    assert!(gate_err.is_entered());

    assert!(publisher.untrack_root(&cid_a));
    assert!(!publisher.track_root(cid_b.clone()));

    gate_err.release_err(LocalStoreError::Io("republish flush aborted".into()));
    match repub_err_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Err(PublishError::LocalStore(LocalStoreError::Io(msg)))) => {
            assert_eq!(msg, "republish flush aborted");
        }
        other => panic!("expected PublishError::LocalStore on aborted flush, got {other:?}"),
    }

    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT - 1);
    assert!(!publisher.tracked_roots().contains(&cid_a));
    assert!(publisher.track_root(cid_b.clone()));
    assert_eq!(publisher.tracked_roots().len(), MAX_TRACKED_ROOTS_LIMIT);
    let wire_roots_after = block_on_ready(poller.peer_client().list_roots(&pub_id)).unwrap();
    assert_eq!(wire_roots_after.len(), MAX_TRACKED_ROOTS_LIMIT);
    assert!(wire_roots_after.contains(&cid_b));
    assert!(!wire_roots_after.contains(&cid_a));
}

#[test]
fn dropped_reconciliation_future_preserves_completed_work_accounting() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let pub_id = PeerId::from_static(b"pub-drop-work");
    let pub_store = Arc::new(MemoryLocalStore::unlimited());
    let publisher = Host::new(
        HostConfig::new(pub_id.clone()).with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1400)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&pub_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(pub_id.clone(), publisher.peer_handler());
    let dag = publish_test_dag(&publisher, ObjectEncryption::Public, None);
    let root_cid = dag.root_ref.cid().clone();
    let dag_total_bytes: u64 = dag
        .all_cids
        .iter()
        .map(|cid| pub_store.get_durable_object(cid).unwrap().len() as u64)
        .sum();

    // 1. Background pass suspended inside flush after discovering root and
    //    writing all objects, then synchronously dropped via parent
    //    TaskGroup::shutdown(): completed work is recorded exactly once without
    //    counting a completed flush or completed/failed pass.
    let bg_mem = Arc::new(MemoryLocalStore::unlimited());
    let bg_store = Arc::new(FaultInjectStore::new(Arc::clone(&bg_mem)));
    let parent_group = TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>);
    let bg_peer_id = PeerId::from_static(b"bg-drop-replica");
    let bg_host = Host::new(
        HostConfig::new(bg_peer_id.clone())
            .with_known_peers([pub_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_reconcile_interval(DurationNs::from_secs(5))
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1401)),
            parent_group.child_group(),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&bg_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(bg_peer_id, bg_host.peer_handler());

    let bg_gate = bg_store.gate_next_flush();
    bg_host.start().unwrap();
    spawner.run_until_stalled();
    assert!(bg_gate.is_entered());
    assert!(!bg_mem.contains_durable_object(&root_cid));

    // Synchronously aborts and drops the pending background future before
    // cancellation wakers run.
    parent_group.shutdown();
    spawner.run_until_stalled();
    assert_eq!(bg_host.active_background_tasks(), 0);
    assert_eq!(spawner.live_executor_tasks(), 0);

    let bg_stats = bg_host.replication_stats();
    assert_eq!(bg_stats.passes_completed, 0);
    assert_eq!(bg_stats.passes_failed, 0);
    assert_eq!(bg_stats.local_store_errors, 0);
    assert_eq!(bg_stats.roots_discovered, 1);
    assert_eq!(bg_stats.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(bg_stats.bytes_pulled, dag_total_bytes);
    assert_eq!(bg_stats.flushes_completed, 0);
    assert!(bg_host.last_replication_error().is_none());

    // Releasing the gate after shutdown must not resurrect work or double-count.
    bg_gate.release_ok();
    spawner.run_until_stalled();
    assert_eq!(bg_host.replication_stats(), bg_stats);
    assert!(!bg_mem.contains_durable_object(&root_cid));

    // 2. Manual reconcile_once() future suspended in flush and explicitly
    //    dropped: completed work is recorded immediately on drop, and a
    //    subsequent retry flushes the volatile objects without double-counting.
    let manual_mem = Arc::new(MemoryLocalStore::unlimited());
    let manual_store = Arc::new(FaultInjectStore::new(Arc::clone(&manual_mem)));
    let manual_peer_id = PeerId::from_static(b"manual-drop-replica");
    let manual_host = Host::new(
        HostConfig::new(manual_peer_id.clone())
            .with_known_peers([pub_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_initial_jitter_max(DurationNs::ZERO),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(1402)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&transport) as Arc<dyn PeerTransport>,
            Arc::clone(&manual_store) as Arc<dyn LocalStore>,
        ),
    );
    transport.register_peer(manual_peer_id, manual_host.peer_handler());

    let manual_gate = manual_store.gate_next_flush();
    {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut fut = pin!(manual_host.reconcile_once());
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        assert!(manual_gate.is_entered());
        assert!(!manual_mem.contains_durable_object(&root_cid));
    } // `fut` dropped here while suspended inside flush

    let m1 = manual_host.replication_stats();
    assert_eq!(m1.passes_completed, 0);
    assert_eq!(m1.passes_failed, 0);
    assert_eq!(m1.local_store_errors, 0);
    assert_eq!(m1.roots_discovered, 1);
    assert_eq!(m1.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(m1.bytes_pulled, dag_total_bytes);
    assert_eq!(m1.flushes_completed, 0);

    // Retry commits the volatile objects and records the flush and pass
    // completion cleanly without double-counting discovery or object pulls.
    let retry = block_on_ready(manual_host.reconcile_once()).unwrap();
    assert_eq!(retry.roots_discovered, 0);
    assert_eq!(retry.total_objects_pulled, 0);
    assert_eq!(retry.total_bytes_pulled, 0);
    assert_eq!(retry.flushes_completed, 1);

    let m2 = manual_host.replication_stats();
    assert_eq!(m2.passes_completed, 1);
    assert_eq!(m2.passes_failed, 0);
    assert_eq!(m2.local_store_errors, 0);
    assert_eq!(m2.roots_discovered, 1);
    assert_eq!(m2.objects_pulled as usize, dag.all_cids.len());
    assert_eq!(m2.bytes_pulled, dag_total_bytes);
    assert_eq!(m2.flushes_completed, 1);
    assert_eq!(
        block_on_ready(manual_host.root_completeness(&root_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
}

// ---------------------------------------------------------------------------
// Issue #75: Offline edits/commits vs explicit publication, and deliberate
// local retirement suppression (ADR 0013)
// ---------------------------------------------------------------------------

enum GateMode {
    AfterDispatch,
    BeforeDispatch,
    Fail(TransportError),
}

struct GatedOpTransport {
    inner: Arc<dyn PeerTransport>,
    gates: Mutex<VecDeque<(OperationId, ManualGate, GateMode)>>,
    calls: Mutex<Vec<(PeerId, OperationId, Bytes)>>,
}

impl GatedOpTransport {
    fn new(inner: Arc<dyn PeerTransport>) -> Self {
        Self {
            inner,
            gates: Mutex::new(VecDeque::new()),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn gate_next_op(&self, op: OperationId) -> ManualGate {
        let gate = ManualGate::new();
        self.gates
            .lock()
            .unwrap()
            .push_back((op, gate.clone(), GateMode::AfterDispatch));
        gate
    }

    fn gate_next_op_before_dispatch(&self, op: OperationId) -> ManualGate {
        let gate = ManualGate::new();
        self.gates
            .lock()
            .unwrap()
            .push_back((op, gate.clone(), GateMode::BeforeDispatch));
        gate
    }

    fn gate_next_op_failing(&self, op: OperationId, err: TransportError) -> ManualGate {
        let gate = ManualGate::new();
        self.gates
            .lock()
            .unwrap()
            .push_back((op, gate.clone(), GateMode::Fail(err)));
        gate
    }

    fn recorded_calls(&self) -> Vec<(PeerId, OperationId, Bytes)> {
        self.calls.lock().unwrap().clone()
    }

    fn clear_recorded_calls(&self) {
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

struct SampleDagNodeTree {
    root_ref: ObjectRef,
    envelope_cid: Option<Cid>,
    branch_a: ObjectRef,
    branch_b: ObjectRef,
    a_slot_0: ObjectRef,
    a_slot_1: ObjectRef,
    b_slot_0: ObjectRef,
}

fn build_and_publish_dag_node_tree(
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

#[test]
fn offline_edits_and_commits_stay_undiscoverable_until_explicit_publication_wrapped_and_unwrapped()
{
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let wire = Arc::new(RecordingTransport::new(Arc::clone(&loopback)));

    // -----------------------------------------------------------------------
    // Part A: Unwrapped data-root edits & public commits with full table (1/1)
    // -----------------------------------------------------------------------
    let editor_id = PeerId::from_static(b"pub-editor-unwrapped");
    let peer_id = PeerId::from_static(b"peer-unwrapped");

    let editor_mem = Arc::new(MemoryLocalStore::unlimited());
    let editor_store = Arc::new(FaultInjectStore::new(Arc::clone(&editor_mem)));
    let editor = Host::new(
        HostConfig::new(editor_id.clone())
            .with_known_peers([peer_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true)
                    .with_auto_track_published_roots(true)
                    .with_max_tracked_roots(1),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2100)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&editor_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(editor_id.clone(), editor.peer_handler());

    let peer_store = Arc::new(MemoryLocalStore::unlimited());
    let peer = Host::new(
        HostConfig::new(peer_id.clone())
            .with_known_peers([editor_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2101)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&peer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(peer_id.clone(), peer.peer_handler());

    // Build initial tree R1 locally (untracked via write_objects? Use publish_dag
    // with auto_track disabled? Here max_tracked_roots = 1, so we write R1 then
    // commit C1 and explicitly publish ONLY C1 to fill the 1/1 tracked table).
    let r1_tree = build_and_publish_dag_node_tree(
        &editor,
        ObjectEncryption::Public,
        &PublishOptions::new().with_pin_roots(true),
    );
    // Switch tracking from R1 to public commit C1 so C1 occupies the 1/1 slot.
    let c1 = block_on_ready(editor.commit_edition(
        Vec::new(),
        r1_tree.root_ref.clone(),
        "initial",
        &CommitOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    // Before untrack + publish_dag, C1 is NOT tracked even though it is pinned & flushed.
    assert_eq!(editor.tracked_roots(), vec![r1_tree.root_ref.cid().clone()]);
    assert!(editor.untrack_root(r1_tree.root_ref.cid()));
    block_on_ready(editor.publish_dag(
        [],
        c1.commit_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert_eq!(editor.tracked_roots(), vec![c1.commit_ref.cid().clone()]);

    // Peer replicates C1 -> R1 completely.
    let init_rep = block_on_ready(peer.reconcile_once()).unwrap();
    assert_eq!(init_rep.roots_discovered, 1);
    assert_eq!(
        block_on_ready(peer.root_completeness(c1.commit_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // Save local edit R2 and local commit C2 while editor's tracking table is FULL (1/1).
    wire.clear_calls();
    let r2_edit = block_on_ready(editor.edit_dag_node(
        &r1_tree.root_ref,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"leaf-a0-v2"),
        &EditOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    let c2 = block_on_ready(editor.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r2_edit.root_ref.clone(),
        "v2",
        &CommitOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    // Local edit + local commit issued ZERO peer calls, succeeded despite full
    // tracking table, pinned & flushed locally, and remain undiscoverable.
    assert!(wire.calls().is_empty());
    assert!(editor_mem.contains_durable_object(r2_edit.root_ref.cid()));
    assert!(editor_mem.contains_durable_object(c2.commit_ref.cid()));
    assert!(block_on_ready(editor_mem.is_pinned(r2_edit.root_ref.cid())).unwrap());
    assert!(block_on_ready(editor_mem.is_pinned(c2.commit_ref.cid())).unwrap());
    assert_eq!(editor.tracked_roots(), vec![c1.commit_ref.cid().clone()]);

    assert_eq!(
        block_on_ready(peer.peer_client().list_roots(&editor_id)).unwrap(),
        vec![c1.commit_ref.cid().clone()]
    );
    let pre_pub_editor_rep = block_on_ready(editor.reconcile_once()).unwrap();
    assert_eq!(pre_pub_editor_rep.roots_discovered, 0);
    let pre_pub_peer_rep = block_on_ready(peer.reconcile_once()).unwrap();
    assert_eq!(pre_pub_peer_rep.roots_discovered, 0);
    assert!(!peer_store.contains_durable_object(r2_edit.root_ref.cid()));
    assert!(!peer_store.contains_durable_object(c2.commit_ref.cid()));

    // Explicit publication while tracking table is full surfaces TrackedRootsFull
    // without advertising C2.
    assert_eq!(
        block_on_ready(editor.publish_dag(
            [],
            c2.commit_ref.clone(),
            &PublishOptions::new().with_pin_roots(true),
        )),
        Err(PublishError::TrackedRootsFull {
            root_cid: c2.commit_ref.cid().clone(),
            limit: 1,
        })
    );
    assert_eq!(
        block_on_ready(editor.announce_root(c2.commit_ref.cid())),
        Err(ReplicationError::TrackedRootsFull {
            root_cid: c2.commit_ref.cid().clone(),
            limit: 1,
        })
    );
    assert_eq!(
        block_on_ready(peer.peer_client().list_roots(&editor_id)).unwrap(),
        vec![c1.commit_ref.cid().clone()]
    );

    // Free the slot, then verify flush failure surfaces cleanly WITHOUT advertising C2.
    assert!(editor.untrack_root(c1.commit_ref.cid()));
    editor_store.fail_next_flush(LocalStoreError::Io("injected publish flush failure".into()));
    assert!(matches!(
        block_on_ready(editor.publish_dag(
            [],
            c2.commit_ref.clone(),
            &PublishOptions::new().with_pin_roots(true),
        )),
        Err(PublishError::LocalStore(LocalStoreError::Io(_)))
    ));
    assert!(editor.tracked_roots().is_empty());
    assert!(
        block_on_ready(peer.peer_client().list_roots(&editor_id))
            .unwrap()
            .is_empty()
    );

    // Explicit publication after flush advertises ONLY C2 (not R2 separately),
    // and peer pulls ONLY the missing delta (C2 + 3 changed DAG objects).
    block_on_ready(editor.publish_dag(
        [],
        c2.commit_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert_eq!(
        block_on_ready(peer.peer_client().list_roots(&editor_id)).unwrap(),
        vec![c2.commit_ref.cid().clone()]
    );

    wire.clear_calls();
    let pub_rep = block_on_ready(peer.reconcile_once()).unwrap();
    assert_eq!(pub_rep.roots_discovered, 1);
    assert_eq!(pub_rep.total_objects_pulled, 4); // C2 + R2 + branch-a' + slot-0'
    assert_eq!(
        block_on_ready(peer.root_completeness(c2.commit_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    let fetched_cids: BTreeSet<Cid> = wire
        .calls()
        .into_iter()
        .filter(|c| c.op == OP_GET_OBJECT)
        .map(|c| {
            collective_host::decode_get_object_request(&c.payload)
                .unwrap()
                .into_cid()
        })
        .collect();
    let mut expected_delta: BTreeSet<Cid> = r2_edit
        .diff
        .exact_new_cids()
        .unwrap()
        .iter()
        .cloned()
        .collect();
    expected_delta.insert(c2.commit_ref.cid().clone());
    assert_eq!(fetched_cids, expected_delta);
    assert!(!fetched_cids.contains(r1_tree.branch_b.cid()));
    assert!(!fetched_cids.contains(r1_tree.a_slot_1.cid()));
    assert!(!fetched_cids.contains(r1_tree.b_slot_0.cid()));

    // Remote-assisted edit preparation (allow_remote_fetch = true) still fetches
    // missing ancestors from peers, yet keeps the newly saved edit undiscoverable.
    let shard_id = PeerId::from_static(b"shard-remote-editor");
    let shard_store = Arc::new(MemoryLocalStore::unlimited());
    let shard_host = Host::new(
        HostConfig::new(shard_id.clone())
            .with_known_peers([editor_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_auto_track_published_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2102)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&shard_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(shard_id.clone(), shard_host.peer_handler());

    wire.clear_calls();
    let remote_edit = block_on_ready(
        shard_host.edit_dag_node(
            &r2_edit.root_ref,
            DagNodeEdit::set_leaf(["branch-b", "slot-0"], b"leaf-b0-remote-v3"),
            &EditOptions::new()
                .with_allow_remote_fetch(true)
                .with_pin_roots(true),
        ),
    )
    .unwrap();
    assert!(remote_edit.read_telemetry.remote_fetches > 0);
    assert!(shard_store.contains_durable_object(remote_edit.root_ref.cid()));
    assert!(shard_host.tracked_roots().is_empty());
    assert!(
        block_on_ready(peer.peer_client().list_roots(&shard_id))
            .unwrap()
            .is_empty()
    );
    // Explicitly publishing the commitless bare data root makes only R3 discoverable.
    block_on_ready(shard_host.publish_dag(
        [],
        remote_edit.root_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert_eq!(
        block_on_ready(peer.peer_client().list_roots(&shard_id)).unwrap(),
        vec![remote_edit.root_ref.cid().clone()]
    );

    // -----------------------------------------------------------------------
    // Part B: Wrapped (keyed + AccessEnvelope) edit & commit + capacity/flush failures
    // -----------------------------------------------------------------------
    let alice_key = ObjectKey::from_array([0x51; 32]);
    let w_editor_id = PeerId::from_static(b"pub-editor-wrapped");
    let w_peer_id = PeerId::from_static(b"peer-wrapped");

    let w_editor_mem = Arc::new(MemoryLocalStore::unlimited());
    let w_editor_store = Arc::new(FaultInjectStore::new(Arc::clone(&w_editor_mem)));
    let w_editor = Host::new(
        HostConfig::new(w_editor_id.clone())
            .with_known_peers([w_peer_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true)
                    .with_auto_track_published_roots(true)
                    .with_max_tracked_roots(1),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2110)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&w_editor_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(w_editor_id.clone(), w_editor.peer_handler());

    let w_peer_store = Arc::new(MemoryLocalStore::unlimited());
    let w_peer = Host::new(
        HostConfig::new(w_peer_id.clone())
            .with_known_peers([w_editor_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2111)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&w_peer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(w_peer_id, w_peer.peer_handler());

    // Initial keyed tree wrapped in E1 (fills 1/1 tracked_roots slot).
    let w_r1 = build_and_publish_dag_node_tree(
        &w_editor,
        ObjectEncryption::Keyed,
        &PublishOptions::new()
            .with_pin_roots(true)
            .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                alice_key.clone()
            ])),
    );
    let e1_cid = w_r1.envelope_cid.clone().unwrap();
    assert_eq!(w_editor.tracked_roots(), vec![e1_cid.clone()]);
    let w_init = block_on_ready(w_peer.reconcile_once()).unwrap();
    assert_eq!(w_init.roots_discovered, 1);
    assert_eq!(
        block_on_ready(w_peer.root_completeness(&e1_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // Save local keyed edit R2 (with local E2_edit) and local keyed commit C2
    // (and local wrapped commit C2_w) while tracking table is FULL (1/1).
    wire.clear_calls();
    let w_r2 = block_on_ready(
        w_editor.edit_dag_node(
            &w_r1.root_ref,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"keyed-a0-v2"),
            &EditOptions::new()
                .with_pin_roots(true)
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                    alice_key.clone()
                ])),
        ),
    )
    .unwrap();
    let w_c2 = block_on_ready(w_editor.commit_edition(
        Vec::new(),
        w_r2.root_ref.clone(),
        "keyed v2",
        &CommitOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    let w_c2_wrapped = block_on_ready(
        w_editor.commit_edition(
            Vec::new(),
            w_r2.root_ref.clone(),
            "keyed v2 wrapped",
            &CommitOptions::new()
                .with_pin_roots(true)
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                    alice_key.clone()
                ])),
        ),
    )
    .unwrap();
    assert!(wire.calls().is_empty());
    assert_eq!(w_editor.tracked_roots(), vec![e1_cid.clone()]);
    assert_eq!(
        block_on_ready(w_peer.peer_client().list_roots(&w_editor_id)).unwrap(),
        vec![e1_cid.clone()]
    );
    assert_eq!(
        block_on_ready(w_peer.reconcile_once())
            .unwrap()
            .roots_discovered,
        0
    );

    // Wrapped publication failures: TrackedRootsFull, CapacityExceeded, and flush Io.
    let e2_edit_env = w_r2.access_envelope.as_ref().unwrap();
    let e2_commit_env = w_c2_wrapped.access_envelope.as_ref().unwrap();
    assert!(matches!(
        block_on_ready(w_editor.publish_access_envelope(&e2_edit_env.envelope, true)),
        Err(PublishError::TrackedRootsFull { limit: 1, .. })
    ));
    assert!(matches!(
        block_on_ready(
            w_editor.publish_dag(
                [],
                w_c2.commit_ref.clone(),
                &PublishOptions::new()
                    .with_pin_roots(true)
                    .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                        alice_key.clone()
                    ])),
            )
        ),
        Err(PublishError::TrackedRootsFull { limit: 1, .. })
    ));

    // Free E1's slot; test LocalStore CapacityExceeded on writing a new wrapped envelope.
    assert!(w_editor.untrack_root(&e1_cid));
    let usage_before = w_editor_mem.usage_snapshot();
    w_editor_mem
        .set_budget(usage_before.durable_bytes())
        .unwrap();
    assert!(matches!(
        block_on_ready(
            w_editor.publish_dag(
                [],
                w_c2.commit_ref.clone(),
                &PublishOptions::new()
                    .with_pin_roots(true)
                    .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                        alice_key.clone()
                    ])),
            )
        ),
        Err(PublishError::LocalStore(
            LocalStoreError::CapacityExceeded { .. }
        ))
    ));
    assert!(w_editor.tracked_roots().is_empty());
    assert!(
        block_on_ready(w_peer.peer_client().list_roots(&w_editor_id))
            .unwrap()
            .is_empty()
    );

    // Restore budget; test flush failure on publish_access_envelope and wrapped publish_dag.
    w_editor_mem
        .set_budget(usage_before.durable_bytes() + 1024 * 1024)
        .unwrap();
    w_editor_store.fail_next_flush(LocalStoreError::Io("wrapped env flush failed".into()));
    assert!(matches!(
        block_on_ready(w_editor.publish_access_envelope(&e2_commit_env.envelope, true)),
        Err(PublishError::LocalStore(LocalStoreError::Io(_)))
    ));
    assert!(w_editor.tracked_roots().is_empty());

    // Explicit wrapped publication after flush advertises ONLY the outer AccessEnvelope E2,
    // never the inner commit or data root, and peer pulls only the missing delta.
    let published_wrapped = block_on_ready(
        w_editor.publish_dag(
            [],
            w_c2.commit_ref.clone(),
            &PublishOptions::new()
                .with_pin_roots(true)
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    let e2_cid = published_wrapped.access_envelope.unwrap().cid;
    assert_eq!(w_editor.tracked_roots(), vec![e2_cid.clone()]);
    assert_eq!(
        block_on_ready(w_peer.peer_client().list_roots(&w_editor_id)).unwrap(),
        vec![e2_cid.clone()]
    );

    wire.clear_calls();
    let w_rep = block_on_ready(w_peer.reconcile_once()).unwrap();
    assert_eq!(w_rep.roots_discovered, 1);
    assert_eq!(w_rep.total_objects_pulled, 5); // E2 + C2 + R2 + branch-a' + slot-0'
    assert_eq!(
        block_on_ready(w_peer.root_completeness(&e2_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    let w_fetched: BTreeSet<Cid> = wire
        .calls()
        .into_iter()
        .filter(|c| c.op == OP_GET_OBJECT)
        .map(|c| {
            collective_host::decode_get_object_request(&c.payload)
                .unwrap()
                .into_cid()
        })
        .collect();
    assert!(w_fetched.contains(&e2_cid));
    assert!(w_fetched.contains(w_c2.commit_ref.cid()));
    assert!(!w_fetched.contains(w_r1.branch_b.cid()));
    assert!(!w_fetched.contains(w_r1.a_slot_1.cid()));
    assert!(!w_fetched.contains(w_r1.b_slot_0.cid()));
}

#[test]
fn deliberate_retirement_suppresses_peer_lists_and_announcements_frees_slots_and_supports_opt_in() {
    let mut cluster = TestCluster::new();
    let keeper_id = PeerId::from_static(b"keeper-peer");
    let retirer_id = PeerId::from_static(b"retirer-peer");

    let (_, keeper, _keeper_store) = cluster.add_host(
        HostConfig::new(keeper_id.clone())
            .with_known_peers([retirer_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true),
            ),
        2200,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let (_, retirer, retirer_store) = cluster.add_host(
        HostConfig::new(retirer_id.clone())
            .with_known_peers([keeper_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true)
                    .with_max_tracked_roots(2),
            ),
        2201,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Publish R1 and R2 on keeper; replicate both onto retirer (filling 2/2 slots).
    let r1 = publish_test_dag(&keeper, ObjectEncryption::Public, None);
    let r1_cid = r1.root_ref.cid().clone();
    let (r2_enc, r2_ref) = keeper
        .encode_object(
            &[],
            b"independent-edition-r2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r2_cid = r2_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [r2_enc],
        r2_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    assert_eq!(
        block_on_ready(retirer.reconcile_once())
            .unwrap()
            .roots_discovered,
        2
    );
    // Pin R1 and R2 on retirer and volunteer R1 so we also test unvolunteering.
    block_on_ready(retirer_store.pin_object(&r1_cid)).unwrap();
    block_on_ready(retirer_store.pin_object(&r2_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    assert!(retirer.volunteer_root(r1_cid.clone()));
    assert_eq!(retirer.tracked_roots().len(), 2);
    assert_eq!(retirer.volunteered_roots(), vec![r1_cid.clone()]);

    // 1. Mere unpinning (Host::unpin_root) is distinct from deliberate retirement:
    //    removes pin while keeping tracking, volunteering, and empty retired_roots.
    let mere_unpin = block_on_ready(retirer.unpin_root(&r1_cid)).unwrap();
    assert_eq!(mere_unpin.unpinned_roots, vec![r1_cid.clone()]);
    assert!(mere_unpin.untracked_roots.is_empty());
    assert!(retirer.tracked_roots().contains(&r1_cid));
    assert!(retirer.volunteered_roots().contains(&r1_cid));
    assert!(retirer.retired_roots().is_empty());

    // 2. Explicit keep-tracking request (with_untrack_roots(false)) is preserved.
    block_on_ready(retirer_store.pin_object(&r1_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    let keep_track = block_on_ready(retirer.retire_root(
        &r1_cid,
        &RetireOptions::unpin_only().with_untrack_roots(false),
    ))
    .unwrap();
    assert_eq!(keep_track.unpinned_roots, vec![r1_cid.clone()]);
    assert!(keep_track.untracked_roots.is_empty());
    assert!(retirer.tracked_roots().contains(&r1_cid));
    assert!(retirer.volunteered_roots().contains(&r1_cid));
    assert!(retirer.retired_roots().is_empty());

    // 3. Deliberate local retirement clears tracking & volunteering, releases slot,
    //    reclaims unreferenced objects, and suppresses re-admission.
    block_on_ready(retirer_store.pin_object(&r1_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    let retired =
        block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced()))
            .unwrap();
    assert_eq!(retired.unpinned_roots, vec![r1_cid.clone()]);
    assert_eq!(retired.untracked_roots, vec![r1_cid.clone()]);
    assert_eq!(retired.deleted_cids.len(), r1.all_cids.len());
    assert_eq!(retirer.tracked_roots(), vec![r2_cid.clone()]);
    assert!(retirer.volunteered_roots().is_empty());
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);
    assert_eq!(
        block_on_ready(keeper.peer_client().list_roots(&retirer_id)).unwrap(),
        vec![r2_cid.clone()]
    );

    // Keeper publishes R3 while continuing to list & announce R1 across 3 passes.
    let (r3_enc, r3_ref) = keeper
        .encode_object(
            &[],
            b"new-edition-r3-uses-freed-slot",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r3_cid = r3_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [r3_enc],
        r3_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert!(keeper.tracked_roots().contains(&r1_cid));
    assert!(keeper.tracked_roots().contains(&r3_cid));

    for pass in 0..3 {
        // Inbound announcement for retired R1 is rejected (accepted = false).
        assert!(
            !block_on_ready(keeper.peer_client().announce_root(&retirer_id, &r1_cid)).unwrap(),
            "pass {pass}: retired R1 announcement must be rejected"
        );
        let rep = block_on_ready(retirer.reconcile_once()).unwrap();
        if pass == 0 {
            // Freed slot is reused to discover and replicate R3!
            assert_eq!(rep.roots_discovered, 1);
            assert_eq!(rep.total_objects_pulled, 1);
        } else {
            assert_eq!(rep.roots_discovered, 0);
            assert_eq!(rep.total_objects_pulled, 0);
        }
        assert!(!retirer.tracked_roots().contains(&r1_cid));
        assert!(retirer.tracked_roots().contains(&r2_cid));
        assert!(retirer.tracked_roots().contains(&r3_cid));
        assert!(
            !block_on_ready(keeper.peer_client().list_roots(&retirer_id))
                .unwrap()
                .contains(&r1_cid)
        );
        for cid in &r1.all_cids {
            assert!(!retirer_store.contains_durable_object(cid));
        }
        assert_eq!(
            block_on_ready(retirer.root_completeness(&r3_cid)).unwrap(),
            CompletenessStatus::CompleteCopy
        );
    }

    // 4. Failed opt-in while table is full (2/2) does NOT clear suppression!
    assert!(!retirer.track_root(r1_cid.clone()));
    assert!(!retirer.volunteer_root(r1_cid.clone()));
    assert_eq!(
        block_on_ready(retirer.announce_root(&r1_cid)),
        Err(ReplicationError::TrackedRootsFull {
            root_cid: r1_cid.clone(),
            limit: 2,
        })
    );
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);

    // Untracking R3 frees a slot: R1 STILL stays suppressed from peer lists,
    // while plain-untracked R3 is re-discovered normally.
    assert!(retirer.untrack_root(&r3_cid));
    let rediscover = block_on_ready(retirer.reconcile_once()).unwrap();
    assert_eq!(rediscover.roots_discovered, 1);
    assert!(retirer.tracked_roots().contains(&r3_cid));
    assert!(!retirer.tracked_roots().contains(&r1_cid));
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);

    // 5. Explicit local opt-in via track_root lifts suppression and replicates R1 again!
    assert!(retirer.untrack_root(&r3_cid));
    assert!(retirer.track_root(r1_cid.clone()));
    assert!(retirer.retired_roots().is_empty());
    assert!(retirer.tracked_roots().contains(&r1_cid));
    let opt_in_rep = block_on_ready(retirer.reconcile_once()).unwrap();
    assert_eq!(opt_in_rep.total_objects_pulled as usize, r1.all_cids.len());
    assert_eq!(
        block_on_ready(retirer.root_completeness(&r1_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // 6. Explicit opt-in also works via volunteer_root, announce_root, and publish_dag.
    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);
    assert!(retirer.volunteer_root(r1_cid.clone()));
    assert!(retirer.retired_roots().is_empty());
    assert!(retirer.volunteered_roots().contains(&r1_cid));

    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);
    block_on_ready(retirer.announce_root(&r1_cid)).unwrap();
    assert!(retirer.retired_roots().is_empty());
    assert!(retirer.tracked_roots().contains(&r1_cid));

    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);
    let (r1_repub_enc, r1_repub_ref) = retirer
        .encode_object(
            &[],
            b"independent-repub",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let repub_cid = r1_repub_ref.cid().clone();
    block_on_ready(retirer.publish_dag(
        [r1_repub_enc.clone()],
        r1_repub_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    block_on_ready(retirer.retire_root(&repub_cid, &RetireOptions::collect_unreferenced()))
        .unwrap();
    assert!(retirer.retired_roots().contains(&repub_cid));
    block_on_ready(retirer.publish_dag(
        [r1_repub_enc],
        r1_repub_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert!(!retirer.retired_roots().contains(&repub_cid));
    assert!(retirer.tracked_roots().contains(&repub_cid));
}

#[test]
fn stale_reconciliation_work_aborts_cleanly_on_concurrent_retirement() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let keeper_id = PeerId::from_static(b"keeper-stale");
    let keeper2_id = PeerId::from_static(b"keeper2-stale");
    let retirer_id = PeerId::from_static(b"retirer-stale");

    let keeper_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper = Host::new(
        HostConfig::new(keeper_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2300)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper_id.clone(), keeper.peer_handler());

    let keeper2_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper2 = Host::new(
        HostConfig::new(keeper2_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2301)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper2_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper2_id.clone(), keeper2.peer_handler());

    let retirer_store = Arc::new(MemoryLocalStore::unlimited());
    let retirer = Host::new(
        HostConfig::new(retirer_id.clone())
            .with_known_peers([keeper_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2302)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&retirer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(retirer_id, retirer.peer_handler());

    // Build two roots on keeper: R1 (2 children: leaf_a, leaf_b) and R2 (1 leaf).
    let (la_enc, la_ref) = keeper
        .encode_object(
            &[],
            b"stale-leaf-a",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (lb_enc, lb_ref) = keeper
        .encode_object(
            &[],
            b"stale-leaf-b",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_links = canonical_links_from_refs([&la_ref, &lb_ref]);
    let (r1_enc, r1_ref) = keeper
        .encode_object(
            &r1_links,
            b"stale-root-r1",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_cid = r1_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [la_enc.clone(), lb_enc.clone(), r1_enc.clone()],
        r1_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    let (r2_enc, r2_ref) = keeper
        .encode_object(
            &[],
            b"surviving-root-r2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r2_cid = r2_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [r2_enc],
        r2_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // 1. Stale OP_LIST_ROOTS response race: retire R1 while OP_LIST_ROOTS is in flight.
    let list_gate = gated_transport.gate_next_op(OP_LIST_ROOTS);
    let mut pass1 = pin!(retirer.reconcile_once());
    assert!(pass1.as_mut().poll(&mut cx).is_pending());
    assert!(list_gate.is_entered());

    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);

    list_gate.release_ok();
    let rep1 = match pass1.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass1 Ok, got {other:?}"),
    };
    assert_eq!(rep1.roots_discovered, 1); // only R2, NOT retired R1
    assert_eq!(retirer.tracked_roots(), vec![r2_cid.clone()]);
    assert!(!retirer_store.contains_durable_object(&r1_cid));
    assert!(retirer_store.contains_durable_object(&r2_cid));

    // 2. Stale OP_GET_OBJECT race mid-BFS after a volatile write to R1:
    //    Opt back into R1, start reconcile_once (pulls R1 volatile, then suspends on
    //    OP_GET_OBJECT for first child), retire R1 mid-flight, then release gate.
    assert!(retirer.track_root(r1_cid.clone()));
    // Let the first OP_GET_OBJECT (for R1 itself) succeed and gate the second (first leaf).
    let gate_r1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let gate_leaf = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass2 = pin!(retirer.reconcile_once());
    assert!(pass2.as_mut().poll(&mut cx).is_pending());
    assert!(gate_r1.is_entered());
    gate_r1.release_ok();
    assert!(pass2.as_mut().poll(&mut cx).is_pending());
    assert!(gate_leaf.is_entered());
    // R1 is currently volatile in retirer_store (not yet flushed).
    assert!(block_on_ready(retirer_store.contains_object(&r1_cid)).unwrap());
    assert!(!retirer_store.contains_durable_object(&r1_cid));

    // Deliberately retire R1 while OP_GET_OBJECT(leaf) is still in flight!
    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert!(!block_on_ready(retirer_store.contains_object(&r1_cid)).unwrap());
    assert!(!retirer.tracked_roots().contains(&r1_cid));

    gate_leaf.release_ok();
    let rep2 = match pass2.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass2 Ok, got {other:?}"),
    };
    assert_eq!(rep2.flushes_completed, 0);
    assert!(!block_on_ready(retirer_store.contains_object(&r1_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(la_ref.cid())).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(lb_ref.cid())).unwrap());
    assert!(retirer_store.contains_durable_object(&r2_cid));

    // 3. Stale InspectLinksOnly BFS where R1_three itself is NOT in LocalStore
    //    (present_count == 2 >= k_target, complete_copy_count == 1 < k_target)
    //    and the pass already wrote volatile child_a BEFORE suspending on child_b:
    //    retire_root(&R1_three) cannot walk R1_three -> child_a, so the stale pass
    //    must clean up its own uncommitted volatile child_a without flushing and
    //    without touching durable pinned shared_leaf!
    let (lc_enc, lc_ref) = keeper
        .encode_object(
            &[],
            b"stale-leaf-c-second-under-replicated",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_three_links = canonical_links_from_refs([&la_ref, &lb_ref, &lc_ref]);
    let (r1_three_enc, r1_three_ref) = keeper
        .encode_object(
            &r1_three_links,
            b"stale-root-r1-three",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_three_cid = r1_three_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [la_enc, lb_enc.clone(), lc_enc, r1_three_enc.clone()],
        r1_three_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    block_on_ready(keeper2_store.put_object(&r1_three_cid, Arc::from(r1_three_enc.raw_bytes())))
        .unwrap();
    block_on_ready(keeper2_store.put_object(lb_ref.cid(), Arc::from(lb_enc.raw_bytes()))).unwrap();
    block_on_ready(keeper2_store.flush()).unwrap();
    // Pin and flush lb_ref on retirer as a durable shared descendant of another root.
    block_on_ready(retirer_store.put_object(lb_ref.cid(), Arc::from(lb_enc.raw_bytes()))).unwrap();
    block_on_ready(retirer_store.pin_object(lb_ref.cid())).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();

    retirer.set_known_peers([keeper_id, keeper2_id]);
    assert!(retirer.track_root(r1_three_cid.clone()));

    // First OP_GET_OBJECT is R1_three (InspectLinksOnly in memory); second pulls
    // the first missing child into volatile storage; third pulls the second missing
    // child and suspends so we can retire R1_three mid-flight!
    let gate_inspect_r1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let gate_first_child = gated_transport.gate_next_op(OP_GET_OBJECT);
    let gate_second_child = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass3 = pin!(retirer.reconcile_once());
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    assert!(gate_inspect_r1.is_entered());
    gate_inspect_r1.release_ok();
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    assert!(gate_first_child.is_entered());
    gate_first_child.release_ok();
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    assert!(gate_second_child.is_entered());

    // Confirm R1_three is NOT in retirer_store while one child IS volatile!
    assert!(!block_on_ready(retirer_store.contains_object(&r1_three_cid)).unwrap());
    let la_volatile = block_on_ready(retirer_store.contains_object(la_ref.cid())).unwrap();
    let lc_volatile = block_on_ready(retirer_store.contains_object(lc_ref.cid())).unwrap();
    assert!(la_volatile ^ lc_volatile);

    // Retire R1_three while OP_GET_OBJECT for the second child is in flight.
    block_on_ready(retirer.retire_root(&r1_three_cid, &RetireOptions::collect_unreferenced()))
        .unwrap();

    gate_second_child.release_ok();
    let rep3 = match pass3.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass3 Ok, got {other:?}"),
    };
    assert_eq!(rep3.flushes_completed, 0);
    assert!(!block_on_ready(retirer_store.contains_object(&r1_three_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(la_ref.cid())).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(lc_ref.cid())).unwrap());
    assert_eq!(
        retirer.protocol_state_diagnostics().unflushed_objects_count,
        0
    );
    // Durable pinned shared descendant lb_ref and surviving root R2 remain untouched.
    assert!(retirer_store.contains_durable_object(lb_ref.cid()));
    assert!(block_on_ready(retirer_store.is_pinned(lb_ref.cid())).unwrap());
    assert!(retirer_store.contains_durable_object(&r2_cid));
}

#[test]
fn retirement_suppression_is_bounded_and_accounted_in_protocol_state_diagnostics() {
    let mut cluster = TestCluster::new();
    let host_id = PeerId::from_static(b"bounded-retirer");
    let keeper_id = PeerId::from_static(b"bounded-keeper");

    let (_, keeper, keeper_store) = cluster.add_host(
        HostConfig::new(keeper_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        2399,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let (_, host, host_store) = cluster.add_host(
        HostConfig::new(host_id.clone())
            .with_known_peers([keeper_id.clone()])
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true)
                    .with_max_tracked_roots(4)
                    .with_max_retired_roots(2),
            ),
        2400,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert_eq!(host.max_retired_roots(), 2);

    let d0 = host.protocol_state_diagnostics();
    assert_eq!(d0.retired_roots_count, 0);
    assert_eq!(d0.tracked_roots_count, 0);
    assert_eq!(d0.state_bytes, keeper_id.as_bytes().len() as u64);

    let mut roots = Vec::new();
    for i in 0..3 {
        let (enc, obj_ref) = host
            .encode_object(
                &[],
                format!("bounded-retire-root-{i}").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let cid = obj_ref.cid().clone();
        // Publish on both host and keeper so keeper continues advertising/announcing them.
        block_on_ready(host.publish_dag(
            [enc.clone()],
            obj_ref.clone(),
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        block_on_ready(keeper.publish_dag(
            [enc],
            obj_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        roots.push(cid);
    }
    assert!(keeper_store.contains_durable_object(&roots[0]));

    // Retire R0 and R1: fills the 2-entry local suppression budget.
    block_on_ready(host.retire_root(&roots[0], &RetireOptions::collect_unreferenced())).unwrap();
    block_on_ready(host.retire_root(&roots[1], &RetireOptions::collect_unreferenced())).unwrap();
    let mut expected_01 = vec![roots[0].clone(), roots[1].clone()];
    expected_01.sort();
    assert_eq!(host.retired_roots(), expected_01);

    let d_two = host.protocol_state_diagnostics();
    assert_eq!(d_two.tracked_roots_count, 1); // only roots[2]
    assert_eq!(d_two.retired_roots_count, 2);
    assert_eq!(
        d_two.index_entries,
        d_two.known_peers_count
            + d_two.tracked_roots_count
            + d_two.retired_roots_count
            + d_two.unflushed_objects_count
    );
    // Exact canonical protocol-state bytes:
    // - known peers: PeerId bytes
    // - tracked root: Cid bytes + 1-byte volunteer flag + 8-byte u64 generation
    // - retired roots: Cid bytes each (no silent eviction order key)
    let expected_peer_bytes = keeper_id.as_bytes().len() as u64;
    let expected_retired_bytes: u64 = expected_01
        .iter()
        .map(|cid| cid.as_canonical_bytes().len() as u64)
        .sum();
    let expected_tracked_bytes: u64 = roots[2].as_canonical_bytes().len() as u64 + 1 + 8;
    assert_eq!(
        d_two.state_bytes,
        expected_peer_bytes + expected_retired_bytes + expected_tracked_bytes
    );

    // Idempotent re-retire of already-suppressed roots[0] succeeds even when full.
    let re_ret =
        block_on_ready(host.retire_root(&roots[0], &RetireOptions::collect_unreferenced()))
            .unwrap();
    assert!(re_ret.untracked_roots.is_empty());
    assert_eq!(host.retired_roots(), expected_01);

    // Retiring a third distinct root when suppression budget is full fails atomically
    // with RetireError::RetiredRootsFull without modifying storage, pins, tracking,
    // volunteering, or evicting existing suppression entries!
    assert!(host.volunteer_root(roots[2].clone()));
    let usage_before = host_store.usage_snapshot();
    let full_err =
        block_on_ready(host.retire_root(&roots[2], &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert_eq!(
        full_err,
        RetireError::RetiredRootsFull {
            required_additional: 1,
            current: 2,
            limit: 2,
        }
    );
    assert_eq!(host.retired_roots(), expected_01);
    assert_eq!(host.tracked_roots(), vec![roots[2].clone()]);
    assert_eq!(host.volunteered_roots(), vec![roots[2].clone()]);
    assert!(host_store.contains_durable_object(&roots[2]));
    assert!(block_on_ready(host_store.is_pinned(&roots[2])).unwrap());
    assert_eq!(host_store.usage_snapshot(), usage_before);

    // Existing suppressed roots[0] and roots[1] STILL reject peer OP_LIST_ROOTS
    // discovery and inbound OP_ANNOUNCE_ROOT until explicit local opt-in!
    for suppressed in &expected_01 {
        assert!(!block_on_ready(keeper.peer_client().announce_root(&host_id, suppressed)).unwrap());
    }
    let rep = block_on_ready(host.reconcile_once()).unwrap();
    assert_eq!(rep.roots_discovered, 0);
    assert_eq!(host.tracked_roots(), vec![roots[2].clone()]);
    assert!(!host_store.contains_durable_object(&roots[0]));
    assert!(!host_store.contains_durable_object(&roots[1]));

    // Explicit opt-in on roots[0] removes it from retired_roots, updates exact diagnostics,
    // and frees one suppression slot so retiring roots[2] now succeeds!
    assert!(host.track_root(roots[0].clone()));
    assert_eq!(host.retired_roots(), vec![roots[1].clone()]);
    let d_after_opt_in = host.protocol_state_diagnostics();
    assert_eq!(d_after_opt_in.tracked_roots_count, 2);
    assert_eq!(d_after_opt_in.retired_roots_count, 1);
    assert_eq!(
        d_after_opt_in.state_bytes,
        expected_peer_bytes
            + (roots[0].as_canonical_bytes().len() as u64 + 1 + 8)
            + (roots[2].as_canonical_bytes().len() as u64 + 1 + 8)
            + (roots[1].as_canonical_bytes().len() as u64)
    );
    block_on_ready(host.retire_root(&roots[2], &RetireOptions::collect_unreferenced())).unwrap();
    let mut expected_12 = vec![roots[1].clone(), roots[2].clone()];
    expected_12.sort();
    assert_eq!(host.retired_roots(), expected_12);

    // Oversized deduplicated batch fails preflight atomically before mutating storage.
    let (_, batch_host, batch_store) = cluster.add_host(
        HostConfig::new(PeerId::from_static(b"batch-cap-retirer")).with_replication(
            ReplicationConfig::new()
                .with_max_tracked_roots(4)
                .with_max_retired_roots(2),
        ),
        2401,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let mut batch_roots = Vec::new();
    for i in 0..3 {
        let (enc, obj_ref) = batch_host
            .encode_object(
                &[],
                format!("oversized-batch-root-{i}").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let cid = obj_ref.cid().clone();
        block_on_ready(batch_host.publish_dag(
            [enc],
            obj_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        batch_roots.push(cid);
    }
    let batch_usage_before = batch_store.usage_snapshot();
    let batch_err = block_on_ready(batch_host.retire_roots(
        &[
            batch_roots[0].clone(),
            batch_roots[1].clone(),
            batch_roots[2].clone(),
            batch_roots[0].clone(), // duplicate should be deduplicated before counting
        ],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap_err();
    assert_eq!(
        batch_err,
        RetireError::RetiredRootsFull {
            required_additional: 3,
            current: 0,
            limit: 2,
        }
    );
    assert!(batch_host.retired_roots().is_empty());
    assert_eq!(batch_host.tracked_roots().len(), 3);
    assert_eq!(batch_store.usage_snapshot(), batch_usage_before);
    for cid in &batch_roots {
        assert!(block_on_ready(batch_store.is_pinned(cid)).unwrap());
    }

    // Zero suppression budget (max_retired_roots = 0) rejects deliberate retirement
    // without modifying storage or tracking, while mere unpinning (untrack_roots = false)
    // still succeeds cleanly.
    let (_, zero_host, zero_store) = cluster.add_host(
        HostConfig::new(PeerId::from_static(b"zero-budget-retirer"))
            .with_replication(ReplicationConfig::new().with_max_retired_roots(0)),
        2402,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert_eq!(zero_host.max_retired_roots(), 0);
    let (z_enc, z_ref) = zero_host
        .encode_object(
            &[],
            b"zero-cap",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let z_cid = z_ref.cid().clone();
    block_on_ready(zero_host.publish_dag(
        [z_enc],
        z_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    let zero_err =
        block_on_ready(zero_host.retire_root(&z_cid, &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert_eq!(
        zero_err,
        RetireError::RetiredRootsFull {
            required_additional: 1,
            current: 0,
            limit: 0,
        }
    );
    assert_eq!(zero_host.tracked_roots(), vec![z_cid.clone()]);
    assert!(zero_host.retired_roots().is_empty());
    assert!(block_on_ready(zero_store.is_pinned(&z_cid)).unwrap());
    assert!(zero_store.contains_durable_object(&z_cid));

    let unpin_ok = block_on_ready(zero_host.unpin_root(&z_cid)).unwrap();
    assert_eq!(unpin_ok.unpinned_roots, vec![z_cid.clone()]);
    assert!(unpin_ok.untracked_roots.is_empty());
    assert_eq!(zero_host.tracked_roots(), vec![z_cid]);
    assert!(zero_host.retired_roots().is_empty());
}

#[test]
fn retirement_modes_preserve_shared_and_pinned_state_and_roll_back_tracking_on_failure() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let run_mode_and_rollback_check = |mode: RetireMode, seed: u64, peer_name: &'static [u8]| {
        let host_id = PeerId::from_static(peer_name);
        let mem = Arc::new(MemoryLocalStore::unlimited());
        let fault_store = Arc::new(FaultInjectStore::new(Arc::clone(&mem)));
        let host = Host::new(
            HostConfig::new(host_id.clone()).with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_auto_track_published_roots(true),
            ),
            HostCapabilities::new(
                Arc::clone(&clock) as Arc<dyn Clock>,
                Arc::new(ChaCha20RngSource::new(seed)),
                TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
                Arc::clone(&loopback) as Arc<dyn PeerTransport>,
                Arc::clone(&fault_store) as Arc<dyn LocalStore>,
            ),
        );
        loopback.register_peer(host_id.clone(), host.peer_handler());

        // Publish R1, edit to R2 (sharing branch-b, a/slot-1, b/slot-0), publish R2,
        // and separately pin a/slot-0-like leaf? Pin R1's a_slot_0 separately so we
        // verify explicit pin preservation in addition to R2's shared descendants!
        let r1 = build_and_publish_dag_node_tree(
            &host,
            ObjectEncryption::Public,
            &PublishOptions::new().with_pin_roots(true),
        );
        let r1_cid = r1.root_ref.cid().clone();
        assert!(host.volunteer_root(r1_cid.clone()));

        let r2 = block_on_ready(host.edit_dag_node(
            &r1.root_ref,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"leaf-a0-v2-mode-test"),
            &EditOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        let r2_cid = r2.root_ref.cid().clone();
        block_on_ready(host.publish_dag(
            [],
            r2.root_ref.clone(),
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();

        // Also pin R1's old a_slot_0 explicitly so only R1 and branch_a are orphans!
        block_on_ready(mem.pin_object(r1.a_slot_0.cid())).unwrap();
        block_on_ready(mem.flush()).unwrap();

        let pre_tracked = host.tracked_roots();
        let pre_volunteered = host.volunteered_roots();
        let pre_usage = mem.usage_snapshot();
        assert!(pre_tracked.contains(&r1_cid));
        assert!(pre_tracked.contains(&r2_cid));
        assert_eq!(pre_volunteered, vec![r1_cid.clone()]);

        // 1. Flush failure rolls back storage AND preserves tracking, volunteering,
        //    suppression, and wire advertisement untouched!
        fault_store.fail_next_flush(LocalStoreError::Io("injected retire flush failure".into()));
        let flush_err =
            block_on_ready(host.retire_root(&r1_cid, &RetireOptions::new().with_mode(mode)))
                .unwrap_err();
        assert!(matches!(
            flush_err,
            RetireError::LocalStore(LocalStoreError::Io(_))
        ));
        assert_eq!(host.tracked_roots(), pre_tracked);
        assert_eq!(host.volunteered_roots(), pre_volunteered);
        assert!(host.retired_roots().is_empty());
        assert!(block_on_ready(mem.is_pinned(&r1_cid)).unwrap());
        assert_eq!(mem.usage_snapshot(), pre_usage);

        // 2. Under CollectUnreferenced, incomplete retained reachability (unavailable
        //    retained root or unknown envelope version) also fails closed without
        //    altering tracking, volunteering, pins, or suppression.
        if mode == RetireMode::CollectUnreferenced {
            let missing_retained = Cid::from_draft_sha256(b"unavailable-retained-root");
            let missing_err = block_on_ready(
                host.retire_root(
                    &r1_cid,
                    &RetireOptions::collect_unreferenced()
                        .with_retained_roots([missing_retained.clone()]),
                ),
            )
            .unwrap_err();
            assert_eq!(
                missing_err,
                RetireError::UnavailableRetainedObject {
                    at: missing_retained,
                }
            );
            assert_eq!(host.tracked_roots(), pre_tracked);
            assert_eq!(host.volunteered_roots(), pre_volunteered);
            assert!(host.retired_roots().is_empty());
            assert!(block_on_ready(mem.is_pinned(&r1_cid)).unwrap());

            let mut future_raw = vec![0x82, 0x00];
            future_raw.extend_from_slice(b"future-retained");
            let future_cid = Cid::from_draft_sha256(&future_raw);
            block_on_ready(mem.put_object(&future_cid, Arc::from(future_raw))).unwrap();
            block_on_ready(mem.pin_object(&future_cid)).unwrap();
            block_on_ready(mem.flush()).unwrap();

            let unk_err =
                block_on_ready(host.retire_root(&r1_cid, &RetireOptions::collect_unreferenced()))
                    .unwrap_err();
            assert_eq!(
                unk_err,
                RetireError::UnknownRetainedChildren {
                    at: future_cid.clone(),
                    version: EnvelopeVersion::from_u8(0x82),
                }
            );
            assert_eq!(host.tracked_roots(), pre_tracked);
            assert_eq!(host.volunteered_roots(), pre_volunteered);
            assert!(host.retired_roots().is_empty());
            assert!(block_on_ready(mem.is_pinned(&r1_cid)).unwrap());

            // Clean up future_cid pin before testing successful retirement.
            block_on_ready(mem.unpin_object(&future_cid)).unwrap();
            block_on_ready(mem.delete_object(&future_cid)).unwrap();
            block_on_ready(mem.flush()).unwrap();
        }

        // 3. Successful deliberate retirement clears tracking/volunteering, suppresses R1,
        //    preserves R2, shared descendants, and separately pinned a_slot_0, and
        //    differs strictly on orphan reclamation between modes.
        let outcome =
            block_on_ready(host.retire_root(&r1_cid, &RetireOptions::new().with_mode(mode)))
                .unwrap();
        assert_eq!(outcome.unpinned_roots, vec![r1_cid.clone()]);
        assert_eq!(outcome.untracked_roots, vec![r1_cid.clone()]);
        assert_eq!(host.tracked_roots(), vec![r2_cid.clone()]);
        assert!(host.volunteered_roots().is_empty());
        assert_eq!(host.retired_roots(), vec![r1_cid.clone()]);

        let mut expected_orphans = vec![r1_cid.clone(), r1.branch_a.cid().clone()];
        expected_orphans.sort();
        let mut expected_shared = vec![
            r1.a_slot_0.cid().clone(), // separately pinned
            r1.a_slot_1.cid().clone(),
            r1.branch_b.cid().clone(),
            r1.b_slot_0.cid().clone(),
        ];
        expected_shared.sort();
        assert_eq!(outcome.shared_retained_cids, expected_shared);

        // Shared descendants, R2, and separately pinned leaf are preserved in BOTH modes.
        assert_eq!(
            block_on_ready(host.root_completeness(&r2_cid)).unwrap(),
            CompletenessStatus::CompleteCopy
        );
        assert!(block_on_ready(mem.is_pinned(r1.a_slot_0.cid())).unwrap());
        for shared_cid in &expected_shared {
            assert!(mem.contains_durable_object(shared_cid));
        }

        match mode {
            RetireMode::UnpinOnly => {
                assert!(outcome.deleted_cids.is_empty());
                assert_eq!(outcome.reclaimed_bytes, 0);
                assert_eq!(outcome.remaining_orphaned_cids, expected_orphans);
                assert!(outcome.remaining_orphaned_bytes > 0);
                for orphan in &expected_orphans {
                    assert!(mem.contains_durable_object(orphan));
                }
            }
            RetireMode::CollectUnreferenced => {
                assert_eq!(outcome.deleted_cids, expected_orphans);
                assert!(outcome.reclaimed_bytes > 0);
                assert!(outcome.remaining_orphaned_cids.is_empty());
                assert_eq!(outcome.remaining_orphaned_bytes, 0);
                for orphan in &expected_orphans {
                    assert!(!mem.contains_durable_object(orphan));
                }
            }
        }
    };

    run_mode_and_rollback_check(RetireMode::UnpinOnly, 2500, b"mode-unpin-only");
    run_mode_and_rollback_check(RetireMode::CollectUnreferenced, 2501, b"mode-collect-gc");
}

#[test]
fn stale_pass_coordination_preserves_retained_reachable_volatile_children_and_unpin_only_orphans() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let keeper1_id = PeerId::from_static(b"coord-keeper-1");
    let keeper2_id = PeerId::from_static(b"coord-keeper-2");
    let retirer_id = PeerId::from_static(b"coord-retirer");

    let keeper1_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper1 = Host::new(
        HostConfig::new(keeper1_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2600)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper1_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper1_id.clone(), keeper1.peer_handler());

    let keeper2_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper2 = Host::new(
        HostConfig::new(keeper2_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2601)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper2_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper2_id.clone(), keeper2.peer_handler());

    let retirer_store = Arc::new(MemoryLocalStore::unlimited());
    let retirer = Host::new(
        HostConfig::new(retirer_id.clone())
            .with_known_peers([keeper1_id.clone(), keeper2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_accept_announced_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2602)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&retirer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(retirer_id, retirer.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Helper: construct two leaves sorted so child_first < child_second in canonical CID order
    // (guaranteeing InspectLinksOnly BFS fetches child_first before suspending on child_second).
    let make_ordered_pair = |tag_a: &[u8], tag_b: &[u8]| {
        let (e1, r1) = keeper1
            .encode_object(&[], tag_a, CompressionCodec::NONE, ObjectEncryption::Public)
            .unwrap();
        let (e2, r2) = keeper1
            .encode_object(&[], tag_b, CompressionCodec::NONE, ObjectEncryption::Public)
            .unwrap();
        if r1.cid() < r2.cid() {
            (e1, r1, e2, r2)
        } else {
            (e2, r2, e1, r1)
        }
    };

    // 1. InspectLinksOnly race where the volatile first child is NOT directly pinned,
    //    but IS reachable through a surviving pinned root P!
    let (shared_enc, shared_ref, other_enc, other_ref) =
        make_ordered_pair(b"pinned-reach-child-a", b"pinned-reach-child-b");
    let shared_cid = shared_ref.cid().clone();
    let other_cid = other_ref.cid().clone();

    let (r_pinned_case_enc, r_pinned_case_ref) = keeper1
        .encode_object(
            &canonical_links_from_refs([&shared_ref, &other_ref]),
            b"retired-root-pinned-shared",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r_pinned_case_cid = r_pinned_case_ref.cid().clone();
    block_on_ready(keeper1.publish_dag(
        [
            shared_enc.clone(),
            other_enc.clone(),
            r_pinned_case_enc.clone(),
        ],
        r_pinned_case_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    // Place only the root on keeper2 so present_count == 2 >= k_target while
    // complete_copy_count == 1 < k_target -> InspectLinksOnly!
    block_on_ready(
        keeper2_store.put_object(&r_pinned_case_cid, Arc::from(r_pinned_case_enc.raw_bytes())),
    )
    .unwrap();
    block_on_ready(keeper2_store.flush()).unwrap();

    // Surviving pinned root P on retirer points to shared_cid (shared_cid itself is
    // NOT directly pinned and NOT yet in retirer_store before the pass!).
    let (p_enc, p_ref) = retirer
        .encode_object(
            std::slice::from_ref(&shared_cid),
            b"surviving-pinned-root-p",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let p_cid = p_ref.cid().clone();
    block_on_ready(retirer_store.put_object(&p_cid, Arc::from(p_enc.raw_bytes()))).unwrap();
    block_on_ready(retirer_store.pin_object(&p_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    assert!(!block_on_ready(retirer_store.contains_object(&shared_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.is_pinned(&shared_cid)).unwrap());

    assert!(retirer.track_root(r_pinned_case_cid.clone()));
    let g_root = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_first = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_second = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass_pinned = pin!(retirer.reconcile_once());
    assert!(pass_pinned.as_mut().poll(&mut cx).is_pending());
    assert!(g_root.is_entered());
    g_root.release_ok();
    assert!(pass_pinned.as_mut().poll(&mut cx).is_pending());
    assert!(g_first.is_entered());
    g_first.release_ok();
    assert!(pass_pinned.as_mut().poll(&mut cx).is_pending());
    assert!(g_second.is_entered());

    // shared_cid is now volatile (unpinned) in retirer_store while r_pinned_case_cid is absent.
    assert!(!block_on_ready(retirer_store.contains_object(&r_pinned_case_cid)).unwrap());
    assert!(block_on_ready(retirer_store.contains_object(&shared_cid)).unwrap());
    assert!(!retirer_store.contains_durable_object(&shared_cid));

    // Retire r_pinned_case_cid under CollectUnreferenced: verifies surviving pinned root P
    // reaches shared_cid, skips flushing because nothing was unpinned or deleted, and
    // coordinates stale-write disposition so the resuming pass preserves shared_cid!
    let ret_pinned = block_on_ready(
        retirer.retire_root(&r_pinned_case_cid, &RetireOptions::collect_unreferenced()),
    )
    .unwrap();
    assert_eq!(ret_pinned.shared_retained_cids, vec![shared_cid.clone()]);
    assert!(ret_pinned.deleted_cids.is_empty());

    g_second.release_ok();
    let rep_pinned = match pass_pinned.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass_pinned Ok, got {other:?}"),
    };
    assert_eq!(rep_pinned.flushes_completed, 0);
    assert!(block_on_ready(retirer_store.contains_object(&shared_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(&other_cid)).unwrap());

    // Clean up P pin and flush before next subcase so it doesn't interfere.
    block_on_ready(retirer_store.unpin_object(&p_cid)).unwrap();
    block_on_ready(retirer_store.delete_object(&p_cid)).unwrap();
    block_on_ready(retirer_store.delete_object(&shared_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();

    // 2. InspectLinksOnly race where the volatile first child is reachable ONLY via an
    //    explicit unpinned options.retained_roots entry U!
    let (exp_shared_enc, exp_shared_ref, exp_other_enc, exp_other_ref) =
        make_ordered_pair(b"explicit-retained-child-a", b"explicit-retained-child-b");
    let exp_shared_cid = exp_shared_ref.cid().clone();
    let exp_other_cid = exp_other_ref.cid().clone();
    let (r_explicit_enc, r_explicit_ref) = keeper1
        .encode_object(
            &canonical_links_from_refs([&exp_shared_ref, &exp_other_ref]),
            b"retired-root-explicit-retained",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r_explicit_cid = r_explicit_ref.cid().clone();
    block_on_ready(keeper1.publish_dag(
        [exp_shared_enc, exp_other_enc, r_explicit_enc.clone()],
        r_explicit_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    block_on_ready(
        keeper2_store.put_object(&r_explicit_cid, Arc::from(r_explicit_enc.raw_bytes())),
    )
    .unwrap();
    block_on_ready(keeper2_store.flush()).unwrap();

    // Unpinned retained root U on retirer pointing to exp_shared_cid.
    let (u_enc, u_ref) = retirer
        .encode_object(
            std::slice::from_ref(&exp_shared_cid),
            b"explicit-unpinned-retained-u",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let u_cid = u_ref.cid().clone();
    block_on_ready(retirer_store.put_object(&u_cid, Arc::from(u_enc.raw_bytes()))).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    assert!(!block_on_ready(retirer_store.is_pinned(&u_cid)).unwrap());

    assert!(retirer.track_root(r_explicit_cid.clone()));
    let g_root = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_first = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_second = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass_explicit = pin!(retirer.reconcile_once());
    assert!(pass_explicit.as_mut().poll(&mut cx).is_pending());
    g_root.release_ok();
    assert!(pass_explicit.as_mut().poll(&mut cx).is_pending());
    g_first.release_ok();
    assert!(pass_explicit.as_mut().poll(&mut cx).is_pending());
    assert!(g_second.is_entered());
    assert!(block_on_ready(retirer_store.contains_object(&exp_shared_cid)).unwrap());

    let ret_explicit = block_on_ready(retirer.retire_root(
        &r_explicit_cid,
        &RetireOptions::collect_unreferenced().with_retained_roots([u_cid.clone()]),
    ))
    .unwrap();
    assert_eq!(
        ret_explicit.shared_retained_cids,
        vec![exp_shared_cid.clone()]
    );
    assert!(ret_explicit.deleted_cids.is_empty());

    g_second.release_ok();
    let rep_explicit = match pass_explicit.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass_explicit Ok, got {other:?}"),
    };
    assert_eq!(rep_explicit.flushes_completed, 0);
    assert!(block_on_ready(retirer_store.contains_object(&exp_shared_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(&exp_other_cid)).unwrap());

    // 3. RetireMode::UnpinOnly during a gated reconciliation pass: objects reported
    //    as remaining_orphaned_cids must NOT be deleted when the stale pass resumes!
    let (uo_a_enc, uo_a_ref, uo_b_enc, uo_b_ref) =
        make_ordered_pair(b"unpin-only-child-a", b"unpin-only-child-b");
    let uo_a_cid = uo_a_ref.cid().clone();
    let uo_b_cid = uo_b_ref.cid().clone();
    let (r_uo_enc, r_uo_ref) = keeper1
        .encode_object(
            &canonical_links_from_refs([&uo_a_ref, &uo_b_ref]),
            b"retired-root-unpin-only",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r_uo_cid = r_uo_ref.cid().clone();
    block_on_ready(keeper1.publish_dag(
        [uo_a_enc, uo_b_enc, r_uo_enc.clone()],
        r_uo_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    block_on_ready(keeper2_store.put_object(&r_uo_cid, Arc::from(r_uo_enc.raw_bytes()))).unwrap();
    block_on_ready(keeper2_store.flush()).unwrap();

    assert!(retirer.track_root(r_uo_cid.clone()));
    let g_root = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_first = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_second = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass_uo = pin!(retirer.reconcile_once());
    assert!(pass_uo.as_mut().poll(&mut cx).is_pending());
    g_root.release_ok();
    assert!(pass_uo.as_mut().poll(&mut cx).is_pending());
    g_first.release_ok();
    assert!(pass_uo.as_mut().poll(&mut cx).is_pending());
    assert!(g_second.is_entered());
    assert!(block_on_ready(retirer_store.contains_object(&uo_a_cid)).unwrap());

    let ret_uo =
        block_on_ready(retirer.retire_root(&r_uo_cid, &RetireOptions::unpin_only())).unwrap();
    assert!(ret_uo.deleted_cids.is_empty());
    assert_eq!(ret_uo.remaining_orphaned_cids, vec![uo_a_cid.clone()]);
    assert!(ret_uo.remaining_orphaned_bytes > 0);

    g_second.release_ok();
    let rep_uo = match pass_uo.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass_uo Ok, got {other:?}"),
    };
    assert_eq!(rep_uo.flushes_completed, 0);
    // Volatile orphan reported by UnpinOnly MUST remain intact after stale pass finishes!
    assert!(block_on_ready(retirer_store.contains_object(&uo_a_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(&uo_b_cid)).unwrap());
}

#[test]
fn stale_cleanup_fails_closed_and_propagates_storage_errors() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let keeper_id = PeerId::from_static(b"fault-cleanup-keeper");
    let worker_id = PeerId::from_static(b"fault-cleanup-worker");

    let keeper_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper = Host::new(
        HostConfig::new(keeper_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2700)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper_id.clone(), keeper.peer_handler());

    let mem_store = Arc::new(MemoryLocalStore::unlimited());
    let fault_store = Arc::new(FaultInjectStore::new(Arc::clone(&mem_store)));
    let worker = Host::new(
        HostConfig::new(worker_id.clone())
            .with_known_peers([keeper_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2701)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&fault_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(worker_id, worker.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    let make_root_with_two_leaves = |label: &str| {
        let (la_enc, la_ref) = keeper
            .encode_object(
                &[],
                format!("{label}-leaf-a").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let (lb_enc, lb_ref) = keeper
            .encode_object(
                &[],
                format!("{label}-leaf-b").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let (r_enc, r_ref) = keeper
            .encode_object(
                &canonical_links_from_refs([&la_ref, &lb_ref]),
                format!("{label}-root").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let r_cid = r_ref.cid().clone();
        block_on_ready(keeper.publish_dag(
            [la_enc, lb_enc, r_enc],
            r_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        r_cid
    };

    // 1. Durability lookup failure on a previously volatile object made durable by a
    //    concurrent publication BEFORE stale cleanup resumes: must fail closed (never
    //    delete the now-durable unpinned object!) and propagate ReplicationError::LocalStore.
    let r1_cid = make_root_with_two_leaves("durable-io");
    assert!(worker.track_root(r1_cid.clone()));
    let g1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g2 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass1 = pin!(worker.reconcile_once());
    assert!(pass1.as_mut().poll(&mut cx).is_pending());
    g1.release_ok();
    assert!(pass1.as_mut().poll(&mut cx).is_pending());
    assert!(g2.is_entered());
    assert!(block_on_ready(mem_store.contains_object(&r1_cid)).unwrap());
    assert!(!mem_store.contains_durable_object(&r1_cid));

    // Concurrent publication flushes LocalStore, making r1_cid durable (not directly pinned).
    let (q_enc, q_ref) = worker
        .encode_object(
            &[],
            b"concurrent-publish-flushing-store",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(worker.publish_dag([q_enc], q_ref, &PublishOptions::new().with_pin_roots(true)))
        .unwrap();
    assert!(mem_store.contains_durable_object(&r1_cid));
    assert!(!block_on_ready(mem_store.is_pinned(&r1_cid)).unwrap());

    // Invalidate r1_cid and inject is_object_durable I/O error before releasing gate.
    assert!(worker.untrack_root(&r1_cid));
    fault_store
        .fail_next_is_object_durable(LocalStoreError::Io("injected durable check io".into()));
    g2.release_ok();
    let err1 = match pass1.as_mut().poll(&mut cx) {
        Poll::Ready(Err(e)) => e,
        other => panic!("expected LocalStore error on durability lookup, got {other:?}"),
    };
    assert!(matches!(
        err1,
        ReplicationError::LocalStore(LocalStoreError::Io(_))
    ));
    // Now-durable unpinned r1_cid MUST still exist (failed closed)!
    assert!(mem_store.contains_durable_object(&r1_cid));
    assert_eq!(worker.replication_stats().passes_failed, 1);
    assert_eq!(worker.replication_stats().local_store_errors, 1);
    assert_eq!(worker.last_replication_error(), Some(err1));

    // 2. Pin-check I/O failure during stale volatile cleanup: fails closed and propagates error.
    let r2_cid = make_root_with_two_leaves("pin-io");
    assert!(worker.track_root(r2_cid.clone()));
    let g1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g2 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass2 = pin!(worker.reconcile_once());
    assert!(pass2.as_mut().poll(&mut cx).is_pending());
    g1.release_ok();
    assert!(pass2.as_mut().poll(&mut cx).is_pending());
    assert!(g2.is_entered());
    assert!(block_on_ready(mem_store.contains_object(&r2_cid)).unwrap());
    assert!(!mem_store.contains_durable_object(&r2_cid));

    assert!(worker.untrack_root(&r2_cid));
    fault_store.fail_next_is_pinned(LocalStoreError::Io("injected pin check io".into()));
    g2.release_ok();
    let err2 = match pass2.as_mut().poll(&mut cx) {
        Poll::Ready(Err(e)) => e,
        other => panic!("expected LocalStore error on pin lookup, got {other:?}"),
    };
    assert!(matches!(
        err2,
        ReplicationError::LocalStore(LocalStoreError::Io(_))
    ));
    assert!(block_on_ready(mem_store.contains_object(&r2_cid)).unwrap());
    assert_eq!(worker.replication_stats().passes_failed, 2);
    assert_eq!(worker.replication_stats().local_store_errors, 2);
    assert_eq!(worker.last_replication_error(), Some(err2));

    // 3. Deletion I/O failure during stale volatile cleanup: propagates error & updates stats.
    let r3_cid = make_root_with_two_leaves("delete-io");
    assert!(worker.track_root(r3_cid.clone()));
    let g1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g2 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass3 = pin!(worker.reconcile_once());
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    g1.release_ok();
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    assert!(g2.is_entered());
    assert!(block_on_ready(mem_store.contains_object(&r3_cid)).unwrap());

    assert!(worker.untrack_root(&r3_cid));
    fault_store.fail_next_delete(LocalStoreError::Io("injected delete io".into()));
    g2.release_ok();
    let err3 = match pass3.as_mut().poll(&mut cx) {
        Poll::Ready(Err(e)) => e,
        other => panic!("expected LocalStore error on delete, got {other:?}"),
    };
    assert!(matches!(
        err3,
        ReplicationError::LocalStore(LocalStoreError::Io(_))
    ));
    assert_eq!(worker.replication_stats().passes_failed, 3);
    assert_eq!(worker.replication_stats().local_store_errors, 3);
    assert_eq!(worker.last_replication_error(), Some(err3));
}

#[test]
fn outbound_announce_root_stops_immediately_when_root_is_retired_mid_broadcast() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let pub_id = PeerId::from_static(b"ann-publisher");
    let peer1_id = PeerId::from_static(b"ann-peer-1");
    let peer2_id = PeerId::from_static(b"ann-peer-2");

    let peer1 = Host::new(
        HostConfig::new(peer1_id.clone())
            .with_replication(ReplicationConfig::new().with_accept_announced_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2800)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(peer1_id.clone(), peer1.peer_handler());

    let peer2 = Host::new(
        HostConfig::new(peer2_id.clone())
            .with_replication(ReplicationConfig::new().with_accept_announced_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2801)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(peer2_id.clone(), peer2.peer_handler());

    let publisher = Host::new(
        HostConfig::new(pub_id.clone())
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(ReplicationConfig::new().with_auto_track_published_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2802)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(pub_id, publisher.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Case 1: Retire R1 while OP_ANNOUNCE_ROOT to peer1 is pending, then release gate.
    let (r1_enc, r1_ref) = publisher
        .encode_object(
            &[],
            b"announce-race-root-1",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_cid = r1_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [r1_enc],
        r1_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    gated_transport.clear_recorded_calls();
    let ann_gate = gated_transport.gate_next_op(OP_ANNOUNCE_ROOT);
    let mut ann_fut = pin!(publisher.announce_root(&r1_cid));
    assert!(ann_fut.as_mut().poll(&mut cx).is_pending());
    assert!(ann_gate.is_entered());

    // Deliberately retire R1 while peer1's announcement is still pending.
    block_on_ready(publisher.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert!(!publisher.tracked_roots().contains(&r1_cid));

    ann_gate.release_ok();
    let outcome = match ann_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected announce_root Ok after mid-broadcast retire, got {other:?}"),
    };
    assert_eq!(outcome.peers_contacted, 1);
    assert_eq!(outcome.peers_accepted + outcome.peers_failed, 1);
    let calls = gated_transport.recorded_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, peer1_id);
    assert_eq!(calls[0].1, OP_ANNOUNCE_ROOT);
    // Peer 2 must NEVER receive an announcement for the retired root!
    assert!(!peer2.tracked_roots().contains(&r1_cid));

    // Case 2: Retire R2 while OP_ANNOUNCE_ROOT to peer1 is pending and poll BEFORE
    //         gate release — broadcast aborts promptly without contacting peer2!
    let (r2_enc, r2_ref) = publisher
        .encode_object(
            &[],
            b"announce-race-root-2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r2_cid = r2_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [r2_enc],
        r2_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    gated_transport.clear_recorded_calls();
    let ann_gate2 = gated_transport.gate_next_op(OP_ANNOUNCE_ROOT);
    let mut ann_fut2 = pin!(publisher.announce_root(&r2_cid));
    assert!(ann_fut2.as_mut().poll(&mut cx).is_pending());
    assert!(ann_gate2.is_entered());

    block_on_ready(publisher.retire_root(&r2_cid, &RetireOptions::collect_unreferenced())).unwrap();
    let outcome2 = match ann_fut2.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected prompt announce_root stop on retirement, got {other:?}"),
    };
    assert_eq!(outcome2.peers_contacted, 1);
    assert_eq!(outcome2.peers_failed, 1);
    assert_eq!(gated_transport.recorded_calls().len(), 1);
    assert!(!peer2.tracked_roots().contains(&r2_cid));

    // Case 3: Gate delivery BEFORE dispatch to peer1, retire R3 while pending,
    //         then release the gate — root cancellation wins the biased select
    //         so neither peer1 nor peer2 receives the retired announcement.
    let (r3_enc, r3_ref) = publisher
        .encode_object(
            &[],
            b"announce-race-root-3",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r3_cid = r3_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [r3_enc],
        r3_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    gated_transport.clear_recorded_calls();
    let ann_gate3 = gated_transport.gate_next_op_before_dispatch(OP_ANNOUNCE_ROOT);
    let mut ann_fut3 = pin!(publisher.announce_root(&r3_cid));
    assert!(ann_fut3.as_mut().poll(&mut cx).is_pending());
    assert!(ann_gate3.is_entered());
    assert!(!peer1.tracked_roots().contains(&r3_cid));

    block_on_ready(publisher.retire_root(&r3_cid, &RetireOptions::collect_unreferenced())).unwrap();
    ann_gate3.release_ok();
    let outcome3 = match ann_fut3.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected root-cancelled announce_root Ok, got {other:?}"),
    };
    assert_eq!(outcome3.peers_contacted, 1);
    assert_eq!(outcome3.peers_accepted, 0);
    assert_eq!(outcome3.peers_failed, 1);
    assert_eq!(gated_transport.recorded_calls().len(), 1);
    assert!(!peer1.tracked_roots().contains(&r3_cid));
    assert!(!peer2.tracked_roots().contains(&r3_cid));
}

#[test]
fn outbound_announce_root_does_not_fallback_to_second_router_endpoint_after_retire() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let direct_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));
    let tor_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let router = Arc::new(TransportRouter::new(
        RoutingPolicy::dual_prefer_direct(),
        ReachabilityMode::TorEnabled,
        Arc::clone(&clock) as Arc<dyn Clock>,
    ));
    router
        .register_backend(Arc::new(PeerTransportBackend::new(
            TransportKind::DirectTcp,
            Arc::clone(&direct_transport) as Arc<dyn PeerTransport>,
        )))
        .unwrap();
    router
        .register_backend(Arc::new(PeerTransportBackend::new(
            TransportKind::Tor,
            Arc::clone(&tor_transport) as Arc<dyn PeerTransport>,
        )))
        .unwrap();

    let pub_id = PeerId::from_static(b"ann-router-publisher");
    let peer1_id = PeerId::from_static(b"ann-router-peer-1");
    let peer2_id = PeerId::from_static(b"ann-router-peer-2");

    for peer_id in [&peer1_id, &peer2_id] {
        router.set_peer_endpoints(
            peer_id.clone(),
            vec![
                EndpointDescriptor::new(TransportKind::DirectTcp, peer_id.as_bytes().to_vec()),
                EndpointDescriptor::new(TransportKind::Tor, peer_id.as_bytes().to_vec()),
            ],
        );
    }

    let peer1 = Host::new(
        HostConfig::new(peer1_id.clone())
            .with_replication(ReplicationConfig::new().with_accept_announced_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2810)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(peer1_id.clone(), peer1.peer_handler());

    let peer2 = Host::new(
        HostConfig::new(peer2_id.clone())
            .with_replication(ReplicationConfig::new().with_accept_announced_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2811)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(peer2_id.clone(), peer2.peer_handler());

    let publisher = Host::new(
        HostConfig::new(pub_id.clone())
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(ReplicationConfig::new().with_auto_track_published_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2812)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&router) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(pub_id, publisher.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Control: when not retired, an Unreachable first endpoint falls back to
    // the second endpoint via TransportRouter and delivers the announcement.
    let (ctrl_enc, ctrl_ref) = publisher
        .encode_object(
            &[],
            b"announce-router-control-root",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let ctrl_cid = ctrl_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [ctrl_enc],
        ctrl_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    direct_transport.clear_recorded_calls();
    tor_transport.clear_recorded_calls();
    let ctrl_gate =
        direct_transport.gate_next_op_failing(OP_ANNOUNCE_ROOT, TransportError::Unreachable);
    let mut ctrl_fut = pin!(publisher.announce_root(&ctrl_cid));
    assert!(ctrl_fut.as_mut().poll(&mut cx).is_pending());
    assert!(ctrl_gate.is_entered());
    assert!(tor_transport.recorded_calls().is_empty());

    ctrl_gate.release_ok();
    let ctrl_outcome = match ctrl_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected control announce_root Ok, got {other:?}"),
    };
    assert_eq!(ctrl_outcome.peers_contacted, 2);
    assert_eq!(ctrl_outcome.peers_accepted, 2);
    assert_eq!(ctrl_outcome.peers_failed, 0);
    assert_eq!(tor_transport.recorded_calls().len(), 1);
    assert_eq!(tor_transport.recorded_calls()[0].0, peer1_id);
    assert!(peer1.tracked_roots().contains(&ctrl_cid));
    assert!(peer2.tracked_roots().contains(&ctrl_cid));

    // Regression: gate the first endpoint to return Unreachable, retire the
    // root while pending, then release the gate before polling again.
    // root_cancel must win the biased select so TransportRouter never polls
    // the Unreachable result or dispatches to the Tor fallback endpoint.
    let (ret_enc, ret_ref) = publisher
        .encode_object(
            &[],
            b"announce-router-retired-root",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let ret_cid = ret_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [ret_enc],
        ret_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    direct_transport.clear_recorded_calls();
    tor_transport.clear_recorded_calls();
    let ret_gate =
        direct_transport.gate_next_op_failing(OP_ANNOUNCE_ROOT, TransportError::Unreachable);
    let mut ret_fut = pin!(publisher.announce_root(&ret_cid));
    assert!(ret_fut.as_mut().poll(&mut cx).is_pending());
    assert!(ret_gate.is_entered());
    assert_eq!(direct_transport.recorded_calls().len(), 1);
    assert!(tor_transport.recorded_calls().is_empty());

    block_on_ready(publisher.retire_root(&ret_cid, &RetireOptions::collect_unreferenced()))
        .unwrap();
    assert!(!publisher.tracked_roots().contains(&ret_cid));

    ret_gate.release_ok();
    let ret_outcome = match ret_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected retired announce_root Ok without fallback, got {other:?}"),
    };
    assert_eq!(ret_outcome.peers_contacted, 1);
    assert_eq!(ret_outcome.peers_accepted, 0);
    assert_eq!(ret_outcome.peers_failed, 1);
    assert_eq!(direct_transport.recorded_calls().len(), 1);
    assert!(
        tor_transport.recorded_calls().is_empty(),
        "TransportRouter must not fall back to second endpoint after root retirement"
    );
    assert!(!peer1.tracked_roots().contains(&ret_cid));
    assert!(!peer2.tracked_roots().contains(&ret_cid));
}

#[test]
fn retired_root_emits_no_retry_or_fallback_get_while_unrelated_roots_reconcile() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let peer1_id = PeerId::from_static(b"fetch-peer-1");
    let peer2_id = PeerId::from_static(b"fetch-peer-2");
    let retirer_id = PeerId::from_static(b"fetch-retirer");

    let peer1_store = Arc::new(MemoryLocalStore::unlimited());
    let peer1 = Host::new(
        HostConfig::new(peer1_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2900)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&peer1_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(peer1_id.clone(), peer1.peer_handler());

    let peer2_store = Arc::new(MemoryLocalStore::unlimited());
    let peer2 = Host::new(
        HostConfig::new(peer2_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2901)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&peer2_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(peer2_id.clone(), peer2.peer_handler());

    let retirer_store = Arc::new(MemoryLocalStore::unlimited());
    let retirer = Host::new(
        HostConfig::new(retirer_id.clone())
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_max_retries_per_peer(2)
            .with_retry_backoff(DurationNs::ZERO, DurationNs::ZERO)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2902)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&retirer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(retirer_id, retirer.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    let mut run_failure_case = |label: &str, err: TransportError| {
        // Produce two roots where retired_cid < unrelated_cid in canonical CID order so
        // reconcile_once visits retired_cid first and unrelated_cid second!
        let (e1, r1) = peer1
            .encode_object(
                &[],
                format!("{label}-cand-1").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let (e2, r2) = peer1
            .encode_object(
                &[],
                format!("{label}-cand-2").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let (ret_enc, ret_ref, unrel_enc, unrel_ref) = if r1.cid() < r2.cid() {
            (e1, r1, e2, r2)
        } else {
            (e2, r2, e1, r1)
        };
        let ret_cid = ret_ref.cid().clone();
        let unrel_cid = unrel_ref.cid().clone();

        // Publish ret_cid on peer1 (so present_count == 1 < k_target) and unrel_cid on peer2.
        block_on_ready(peer1.publish_dag(
            [ret_enc],
            ret_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        block_on_ready(peer2.publish_dag(
            [unrel_enc],
            unrel_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();

        assert!(retirer.track_root(ret_cid.clone()));
        assert!(retirer.track_root(unrel_cid.clone()));
        gated_transport.clear_recorded_calls();

        // Gate the first OP_GET_OBJECT (for ret_cid on peer1) so it fails with `err` on release.
        let get_gate = gated_transport.gate_next_op_failing(OP_GET_OBJECT, err);
        let mut pass = pin!(retirer.reconcile_once());
        assert!(pass.as_mut().poll(&mut cx).is_pending());
        assert!(get_gate.is_entered());

        // Retire ret_cid while the first GET is pending.
        block_on_ready(retirer.retire_root(&ret_cid, &RetireOptions::collect_unreferenced()))
            .unwrap();

        // Release the failed GET and complete the pass.
        get_gate.release_ok();
        let rep = match pass.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(r)) => r,
            other => panic!("expected reconcile_once Ok for {label}, got {other:?}"),
        };

        // Count OP_GET_OBJECT calls targeting ret_cid vs unrel_cid.
        let ret_req_payload = encode_get_object_request(&GetObjectRequest::new(ret_cid.clone()));
        let unrel_req_payload =
            encode_get_object_request(&GetObjectRequest::new(unrel_cid.clone()));
        let get_calls_for_ret: Vec<_> = gated_transport
            .recorded_calls()
            .into_iter()
            .filter(|(_, op, payload)| *op == OP_GET_OBJECT && *payload == ret_req_payload)
            .collect();
        let get_calls_for_unrel: Vec<_> = gated_transport
            .recorded_calls()
            .into_iter()
            .filter(|(_, op, payload)| *op == OP_GET_OBJECT && *payload == unrel_req_payload)
            .collect();

        // Exactly ONE GET for ret_cid (the in-flight one before retirement): ZERO retries on
        // peer1 and ZERO fallback GETs to peer2!
        assert_eq!(get_calls_for_ret.len(), 1);
        assert_eq!(get_calls_for_ret[0].0, peer1_id);
        assert!(!block_on_ready(retirer_store.contains_object(&ret_cid)).unwrap());
        assert!(!retirer.tracked_roots().contains(&ret_cid));

        // Meanwhile, unrelated root unrel_cid STILL reconciled and flushed cleanly!
        assert_eq!(get_calls_for_unrel.len(), 1);
        assert!(retirer_store.contains_durable_object(&unrel_cid));
        assert!(
            rep.roots
                .iter()
                .any(|r| r.root_cid == unrel_cid && r.flushed)
        );
    };

    run_failure_case("timed-out-no-retry", TransportError::TimedOut);
    run_failure_case("not-found-no-fallback", TransportError::NotFound);
}
