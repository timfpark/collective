//! Deterministic host fixtures using storage and transport contract doubles.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::{
    DagEditCodec, DagNode, EncodedNodeSpec, Host, HostCapabilities, HostConfig, ObjectEncryption,
    PublishOptions, PublishedDag, StepError,
};
use collective_object::{
    Cid, CompressionCodec, DecodedObject, EncodedObject, FormatPolicy, ObjectBounds, ObjectError,
    ObjectKey, ObjectRef, canonical_links_from_refs, decode_object_ref_prefix, decode_uvarint,
    encode_object_ref_into, encode_uvarint, verify_and_decode_envelope,
};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, Clock, ManualClock, RngSource, SpawnError, TaskAbortHandle,
    TaskGroup, TaskSpawner,
};
use collective_storage::{
    CompletenessStatus, FnEnvelopeLookup, LocalStore, LocalStoreError, MemoryLocalStore,
    evaluate_completeness,
};
use collective_transport::{LoopbackPeerTransport, PeerTransport};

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

pub(crate) fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("future unexpectedly returned Poll::Pending"),
    }
}

pub(crate) struct TestNet {
    clock: Arc<ManualClock>,
    spawner: Arc<TestSpawner>,
    transport: Arc<LoopbackPeerTransport>,
}

impl TestNet {
    pub(crate) fn new() -> Self {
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

    pub(crate) fn total_peer_calls(&self) -> usize {
        self.transport.recorded_calls().len()
    }
}

pub(crate) struct BuiltDagNodeTree {
    pub(crate) published: PublishedDag,
    pub(crate) branch_a: ObjectRef,
    pub(crate) branch_b: ObjectRef,
    pub(crate) a_slot_0: ObjectRef,
    pub(crate) a_slot_1: ObjectRef,
    pub(crate) b_slot_0: ObjectRef,
    pub(crate) objects_by_cid: BTreeMap<Cid, EncodedObject>,
}

pub(crate) fn publish_sample_dag_node_tree(
    host: &Host,
    encryption: ObjectEncryption,
    options: &PublishOptions,
) -> BuiltDagNodeTree {
    let mut objects = Vec::new();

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

    let branch_a_node =
        DagNode::branch([("slot-0", a_slot_0.clone()), ("slot-1", a_slot_1.clone())]);
    let (enc_ba, branch_a) = host
        .encode_dag_node(&branch_a_node, CompressionCodec::NONE, encryption)
        .unwrap();

    let branch_b_node = DagNode::branch([("slot-0", b_slot_0.clone())]);
    let (enc_bb, branch_b) = host
        .encode_dag_node(&branch_b_node, CompressionCodec::NONE, encryption)
        .unwrap();

    let root_node = DagNode::branch([
        ("branch-a", branch_a.clone()),
        ("branch-b", branch_b.clone()),
    ]);
    let (enc_root, root_ref) = host
        .encode_dag_node(&root_node, CompressionCodec::NONE, encryption)
        .unwrap();

    for obj in [enc_a0, enc_a1, enc_b0, enc_ba, enc_bb, enc_root] {
        objects.push(obj);
    }

    let objects_by_cid: BTreeMap<Cid, EncodedObject> = objects
        .iter()
        .map(|obj| (obj.cid().clone(), obj.clone()))
        .collect();

    let published = block_on_ready(host.publish_dag(objects, root_ref, options)).unwrap();

    BuiltDagNodeTree {
        published,
        branch_a,
        branch_b,
        a_slot_0,
        a_slot_1,
        b_slot_0,
        objects_by_cid,
    }
}

pub(crate) fn check_completeness(store: &MemoryLocalStore, root_cid: &Cid) -> CompletenessStatus {
    let lookup = FnEnvelopeLookup(|cid: &Cid| match block_on_ready(store.get_object(cid)) {
        Ok(raw) => verify_and_decode_envelope(
            cid,
            &raw,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .map(Some),
        Err(LocalStoreError::UnavailableLocally) => Ok(None),
        Err(err) => panic!("unexpected local store error during completeness check: {err}"),
    });
    evaluate_completeness(root_cid, None, &lookup).unwrap()
}

pub(crate) fn key_from_byte(b: u8) -> ObjectKey {
    ObjectKey::from_array([b; ObjectKey::RECOMMENDED_LEN])
}

pub(crate) struct IndexedVecCodec;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexedNodeError(&'static str);

impl std::fmt::Display for IndexedNodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for IndexedNodeError {}

pub(crate) fn encode_indexed_vec(children: &[ObjectRef]) -> Vec<u8> {
    let mut out = vec![0x90, 0x81];
    encode_uvarint(children.len() as u64, &mut out);
    for child in children {
        encode_object_ref_into(child, &mut out);
    }
    out
}

pub(crate) fn decode_indexed_vec(decoded: &DecodedObject) -> Result<Vec<ObjectRef>, ObjectError> {
    let bytes = decoded.entity_bytes();
    if bytes.len() < 2 || bytes[0] != 0x90 || bytes[1] != 0x81 {
        return Err(ObjectError::MalformedEncoding {
            detail: "bad indexed node header",
        });
    }
    let (count, mut rest) = decode_uvarint(&bytes[2..])?;
    let mut out = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let (r, tail) = decode_object_ref_prefix(rest)?;
        out.push(r);
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes in indexed node",
        });
    }
    decoded.verify_required_refs(out.iter())?;
    Ok(out)
}

impl DagEditCodec<usize> for IndexedVecCodec {
    type Node = Vec<ObjectRef>;
    type Error = IndexedNodeError;

    fn decode_node(
        &mut self,
        _depth: usize,
        _node_ref: &ObjectRef,
        decoded: DecodedObject,
    ) -> Result<Self::Node, StepError<Self::Error>> {
        decode_indexed_vec(&decoded).map_err(StepError::InvalidObject)
    }

    fn child_ref<'a>(&self, node: &'a Self::Node, key: &usize) -> Option<&'a ObjectRef> {
        node.get(*key)
    }

    fn set_child(
        &mut self,
        _depth: usize,
        node: &mut Self::Node,
        key: usize,
        new_ref: Option<ObjectRef>,
    ) -> Result<(), Self::Error> {
        match new_ref {
            Some(r) if key < node.len() => {
                node[key] = r;
                Ok(())
            }
            Some(r) if key == node.len() => {
                node.push(r);
                Ok(())
            }
            _ => Err(IndexedNodeError("index out of range")),
        }
    }

    fn encode_node(
        &mut self,
        _depth: usize,
        node: &Self::Node,
    ) -> Result<EncodedNodeSpec, StepError<Self::Error>> {
        Ok(EncodedNodeSpec::new(
            canonical_links_from_refs(node.iter()),
            encode_indexed_vec(node),
        ))
    }
}

pub(crate) struct RecordingLocalStore {
    inner: Arc<MemoryLocalStore>,
    get_object_calls: Arc<Mutex<Vec<Cid>>>,
    fail_on_read: Arc<Mutex<BTreeSet<Cid>>>,
}

impl RecordingLocalStore {
    pub(crate) fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            get_object_calls: Arc::new(Mutex::new(Vec::new())),
            fail_on_read: Arc::new(Mutex::new(BTreeSet::new())),
        }
    }

    pub(crate) fn clear_reads(&self) {
        self.get_object_calls.lock().unwrap().clear();
    }

    pub(crate) fn recorded_reads(&self) -> Vec<Cid> {
        self.get_object_calls.lock().unwrap().clone()
    }

    pub(crate) fn fail_reads_for(&self, cids: impl IntoIterator<Item = Cid>) {
        self.fail_on_read.lock().unwrap().extend(cids);
    }
}

impl LocalStore for RecordingLocalStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        self.get_object_calls.lock().unwrap().push(cid.clone());
        if self.fail_on_read.lock().unwrap().contains(cid) {
            return Box::pin(std::future::ready(Err(LocalStoreError::Io(
                "injected unrelated sibling read failure".into(),
            ))));
        }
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
        self.inner.flush()
    }
}
