use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_host::{
    CachePolicy, DraftAccessGrantResolver, HasObjectResponse, Host, HostCapabilities, HostConfig,
    MAX_TRACKED_ROOTS_LIMIT, OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_HAS_OBJECT, OP_LIST_ROOTS,
    ObjectEncryption, PeerOrder, PublishAccessEnvelope, PublishError, PublishOptions,
    ReplicationConfig, ReplicationError, is_control_operation,
};
use collective_object::{
    AccessEnvelope, Cid, CompressionCodec, EncodedObject, FormatPolicy, ObjectBounds, ObjectKey,
    ObjectRef, canonical_links_from_refs, decode_object_ref_prefix, encode_object_ref_into,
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
    BoxChunkStream, Bytes, CallOptions, FaultAction, LoopbackPeerTransport, OperationId, PeerId,
    PeerTransport, StreamOptions, TransportError,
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
    assert!(d2.state_bytes > d1.state_bytes);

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
        self.inner.is_object_durable(cid)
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
        self.inner.delete_object(cid)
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
