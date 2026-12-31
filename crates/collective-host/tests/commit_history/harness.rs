//! Deterministic test hosts, sample trees, and storage contract doubles.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::{DagNode, Host, HostCapabilities, HostConfig, ObjectEncryption};
use collective_object::{Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectKey, ObjectRef};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, Clock, ManualClock, SpawnError, TaskAbortHandle, TaskGroup,
    TaskSpawner,
};
use collective_storage::{
    CompletenessStatus, FnEnvelopeLookup, LocalStore, LocalStoreError, MemoryLocalStore,
    MetadataNamespace, StorageUsage, evaluate_completeness,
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
        Poll::Pending => panic!("expected synchronous contract-double future to be ready"),
    }
}

pub(crate) fn key_from_byte(byte: u8) -> ObjectKey {
    ObjectKey::from_array([byte; 32])
}

pub(crate) fn check_completeness(store: &MemoryLocalStore, root: &Cid) -> CompletenessStatus {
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

pub(crate) struct TestNet {
    pub(crate) clock: Arc<ManualClock>,
    spawner: Arc<TestSpawner>,
    transport: Arc<LoopbackPeerTransport>,
}

impl TestNet {
    pub(crate) fn new() -> Self {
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

    pub(crate) fn host<S: LocalStore + 'static>(
        &self,
        config: HostConfig,
        seed: u64,
        store: Arc<S>,
    ) -> Host {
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

    pub(crate) fn register_host<S: LocalStore + 'static>(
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

    pub(crate) fn clear_peer_calls(&self) {
        self.transport.clear_recorded_calls();
    }
}

pub(crate) struct FaultInjectStore {
    inner: Arc<MemoryLocalStore>,
    fail_next_flush: Mutex<Option<LocalStoreError>>,
}

impl FaultInjectStore {
    pub(crate) fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            fail_next_flush: Mutex::new(None),
        }
    }

    pub(crate) fn fail_next_flush(&self, err: LocalStoreError) {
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

pub(crate) struct SampleTree {
    pub(crate) root_ref: ObjectRef,
    pub(crate) leaf_a: ObjectRef,
    pub(crate) leaf_shared: ObjectRef,
}

pub(crate) fn write_sample_tree(
    host: &Host,
    enc: ObjectEncryption,
    leaf_a_bytes: &[u8],
) -> SampleTree {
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

pub(crate) fn test_sign(public_key: &[u8], transcript: &[u8]) -> Vec<u8> {
    let mut input = Vec::with_capacity(public_key.len() + transcript.len());
    input.extend_from_slice(public_key);
    input.extend_from_slice(transcript);
    Cid::from_draft_sha256(&input).digest().to_vec()
}

pub(crate) fn test_verify(public_key: &[u8], transcript: &[u8], signature: &[u8]) -> bool {
    test_sign(public_key, transcript) == signature
}

pub(crate) struct CountingGetStore {
    inner: Arc<MemoryLocalStore>,
    get_object_calls: Mutex<Vec<Cid>>,
}

impl CountingGetStore {
    pub(crate) fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            get_object_calls: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn clear_reads(&self) {
        self.get_object_calls.lock().unwrap().clear();
    }

    pub(crate) fn reads(&self) -> Vec<Cid> {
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

struct SuspendedFlushState {
    suspend_next: bool,
    in_flight: bool,
    outcome: Option<Result<(), LocalStoreError>>,
    waker: Option<Waker>,
}

pub(crate) struct SuspendedFlushStore {
    inner: Arc<MemoryLocalStore>,
    flush_state: Arc<Mutex<SuspendedFlushState>>,
}

impl SuspendedFlushStore {
    pub(crate) fn new(inner: Arc<MemoryLocalStore>) -> Self {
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

    pub(crate) fn suspend_next_flush(&self) {
        let mut st = self.flush_state.lock().unwrap();
        st.suspend_next = true;
        st.in_flight = false;
        st.outcome = None;
        st.waker = None;
    }

    pub(crate) fn is_flush_suspended(&self) -> bool {
        self.flush_state.lock().unwrap().in_flight
    }

    pub(crate) fn complete_suspended_flush(&self, outcome: Result<(), LocalStoreError>) {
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
