//! Deterministic executor, Oak/Cedar fixtures, and fetch and storage doubles.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::{
    FetchedShardObject, FetchedShardObjectBatch, FetchedShardRecord, Host, HostCapabilities,
    HostConfig, RETAINED_SHARD_RECORD_LEN, RetainedShardKind, RetainedShardRecord,
    SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_RETENTION_NAMESPACE,
    ShardFetchError, ShardFetchRequest, ShardFetchSource,
};
use collective_object::{
    BuiltShard, Cid, CompressionCodec, EncodedObject, EncryptionCodec, EnvelopeVersion,
    FormatPolicy, ManifestEntry, ObjectBounds, PayloadCodecHeader, PayloadCodecVersion,
    SerializationCodec, ShardBounds, ShardFormat, ShardId, WriteEncryption, build_shard,
    canonicalize_links, encode_object, encode_uvarint,
};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, Clock, ManualClock, RngSource, SpawnError, TaskAbortHandle,
    TaskGroup, TaskSpawner,
};
use collective_storage::{
    LocalStore, LocalStoreError, MemoryLocalStore, MetadataNamespace, StorageUsage,
    metadata_entry_bytes,
};
use collective_transport::{Bytes, LoopbackPeerTransport, PeerId, PeerTransport, TransportError};

struct NoopAbortHandle;

impl TaskAbortHandle for NoopAbortHandle {
    fn abort(&self) {}
}

pub(crate) struct TestSpawner;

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

pub(crate) fn peer(name: &str) -> PeerId {
    PeerId::new(name.as_bytes().to_vec())
}

pub(crate) fn entry(cid: &Cid, len: u64) -> ManifestEntry {
    ManifestEntry::new(cid.clone(), len).expect("valid manifest entry")
}

pub(crate) fn make_host<S: LocalStore + ?Sized + 'static>(
    peer_id: &str,
    known_peers: Vec<PeerId>,
    transport: Arc<LoopbackPeerTransport>,
    clock: Arc<ManualClock>,
    store: Arc<S>,
) -> Host {
    let config = HostConfig::new(peer(peer_id)).with_known_peers(known_peers);
    let rng: Arc<dyn RngSource> =
        Arc::new(ChaCha20RngSource::for_host_bytes(42, peer_id.as_bytes()));
    let tasks = TaskGroup::new(Arc::new(TestSpawner) as Arc<dyn TaskSpawner>);
    Host::new(
        config,
        HostCapabilities::new(
            clock as Arc<dyn Clock>,
            rng,
            tasks,
            transport as Arc<dyn PeerTransport>,
            Arc::new(store),
        ),
    )
}

/// Encode a valid draft edition object whose exact raw stored byte length
/// equals `target_raw_len` (ADR 0014 Oak/Cedar walkthrough exact byte sizes).
pub(crate) fn encode_exact_len_object(
    links: &[Cid],
    target_raw_len: usize,
    seed_byte: u8,
) -> EncodedObject {
    let sorted_links = canonicalize_links(links.iter().cloned());
    let probe = encode_object(
        &sorted_links,
        &[],
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("probe object encodes");
    let overhead = probe.raw_bytes().len();
    assert!(
        target_raw_len >= overhead,
        "target_raw_len {target_raw_len} smaller than envelope+header overhead {overhead}"
    );
    let mut payload = vec![seed_byte; target_raw_len - overhead];
    if !payload.is_empty() {
        payload[0] = seed_byte;
    }
    let encoded = encode_object(
        &sorted_links,
        &payload,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("exact-length object encodes");
    assert_eq!(encoded.raw_bytes().len(), target_raw_len);
    encoded
}

/// Build an intact CID-valid edition object carrying an unfamiliar
/// `envelope_version` byte (`0x7E`) so it passes inventory verification yet
/// triggers `ShardStructuralStatus::UnknownChildren` in Stage 4.
pub(crate) fn encode_unknown_envelope_object(payload: &[u8]) -> (Cid, Vec<u8>) {
    let mut raw = Vec::with_capacity(1 + payload.len());
    raw.push(0x7E); // unfamiliar durable envelope version
    raw.extend_from_slice(payload);
    let cid = Cid::from_draft_sha256(&raw);
    (cid, raw)
}

/// Build a CID-valid raw object carrying a known `DRAFT_V1` envelope version
/// with intentionally malformed framing (unsorted duplicate links) so Stage 4
/// rejects it as `MalformedObjectEnvelope` (publisher fault).
pub(crate) fn encode_malformed_envelope_object(link: &Cid) -> (Cid, Vec<u8>) {
    let mut raw = Vec::new();
    raw.push(EnvelopeVersion::DRAFT_V1.as_u8());
    encode_uvarint(2, &mut raw); // duplicate link -> canonicality violation
    raw.extend_from_slice(link.as_canonical_bytes());
    raw.extend_from_slice(link.as_canonical_bytes());
    let header = PayloadCodecHeader::new(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::NONE,
        EncryptionCodec::NONE,
    )
    .expect("valid codec header");
    raw.extend_from_slice(&header.to_bytes());
    raw.extend_from_slice(b"bad-envelope");
    let cid = Cid::from_draft_sha256(&raw);
    (cid, raw)
}

/// Exact metadata byte overhead charged by `LocalStore::put_metadata` for a
/// brand-new shard (`SHARD_DESCRIPTORS_NAMESPACE`, all manifest pages in
/// `SHARD_MANIFEST_PAGES_NAMESPACE`, and `SHARD_RETENTION_NAMESPACE`).
pub(crate) fn expected_new_shard_metadata_bytes(built: &BuiltShard) -> u64 {
    let desc_bytes = metadata_entry_bytes(
        &SHARD_DESCRIPTORS_NAMESPACE,
        built.shard_id().as_canonical_bytes(),
        built.descriptor_bytes(),
    )
    .unwrap();
    let mut page_bytes: u64 = 0;
    for (page_cid, raw) in built.manifest().pages() {
        page_bytes += metadata_entry_bytes(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
            raw,
        )
        .unwrap();
    }
    let kind = if built.descriptor().stop_boundaries().is_empty() {
        RetainedShardKind::CompleteCopy
    } else {
        RetainedShardKind::WholeShard
    };
    let ret_val = RetainedShardRecord::new(kind).encode();
    assert_eq!(ret_val.len(), RETAINED_SHARD_RECORD_LEN);
    let ret_bytes = metadata_entry_bytes(
        &SHARD_RETENTION_NAMESPACE,
        built.shard_id().as_canonical_bytes(),
        &ret_val,
    )
    .unwrap();
    desc_bytes + page_bytes + ret_bytes
}

/// Exact ADR 0014 Oak/Cedar 7-object Merkle DAG with shared diamond leaf `D`.
pub(crate) struct OakCedarFixture {
    pub(crate) r1: EncodedObject,
    pub(crate) n1: EncodedObject,
    pub(crate) n2: EncodedObject,
    pub(crate) l1: EncodedObject,
    pub(crate) l2: EncodedObject,
    pub(crate) d: EncodedObject,
    pub(crate) l3: EncodedObject,
    pub(crate) s1: BuiltShard,
    pub(crate) s2: BuiltShard,
    pub(crate) objects: BTreeMap<Cid, Bytes>,
}

impl OakCedarFixture {
    pub(crate) fn build() -> Self {
        let l1 = encode_exact_len_object(&[], 2_000, 0x11);
        let l2 = encode_exact_len_object(&[], 2_000, 0x22);
        let d = encode_exact_len_object(&[], 1_000, 0xDD);
        let l3 = encode_exact_len_object(&[], 3_000, 0x33);

        let n1 = encode_exact_len_object(
            &[d.cid().clone(), l1.cid().clone(), l2.cid().clone()],
            400,
            0xA1,
        );
        let n2 = encode_exact_len_object(&[d.cid().clone(), l3.cid().clone()], 400, 0xA2);
        let r1 = encode_exact_len_object(&[n1.cid().clone(), n2.cid().clone()], 500, 0xF1);

        let bounds = ShardBounds::DRAFT_DEFAULT;
        let policy = FormatPolicy::AllowDraft;

        let s1 = build_shard(
            ShardFormat::DRAFT_V1,
            [&r1, &n1, &l1, &l2, &d]
                .into_iter()
                .map(|o| entry(o.cid(), o.raw_bytes().len() as u64)),
            [r1.cid().clone()],
            [n2.cid().clone()],
            &bounds,
            policy,
        )
        .expect("S1 builds");
        assert_eq!(s1.descriptor().total_objects(), 5);
        assert_eq!(s1.descriptor().total_bytes(), 5_900);

        let s2 = build_shard(
            ShardFormat::DRAFT_V1,
            [&n2, &d, &l3]
                .into_iter()
                .map(|o| entry(o.cid(), o.raw_bytes().len() as u64)),
            [n2.cid().clone()],
            [],
            &bounds,
            policy,
        )
        .expect("S2 builds");
        assert_eq!(s2.descriptor().total_objects(), 3);
        assert_eq!(s2.descriptor().total_bytes(), 4_400);

        let mut objects = BTreeMap::new();
        for o in [&r1, &n1, &n2, &l1, &l2, &d, &l3] {
            objects.insert(o.cid().clone(), Bytes::copy_from_slice(o.raw_bytes()));
        }

        Self {
            r1,
            n1,
            n2,
            l1,
            l2,
            d,
            l3,
            s1,
            s2,
            objects,
        }
    }

    pub(crate) fn fetch_source(&self, peer_name: &str) -> RecordingFetchSource {
        let mut src = RecordingFetchSource::new(peer(peer_name));
        src.add_built_shard(&self.s1);
        src.add_built_shard(&self.s2);
        for (cid, raw) in &self.objects {
            src.objects.insert(cid.clone(), raw.clone());
        }
        src
    }
}

/// Deterministic in-memory [`ShardFetchSource`] recording every requested CID
/// and `max_item_bytes` cap for strict verification in tests.
pub(crate) struct RecordingFetchSource {
    peer: PeerId,
    pub(crate) descriptors: BTreeMap<ShardId, Bytes>,
    pub(crate) manifest_pages: BTreeMap<Cid, Bytes>,
    pub(crate) objects: BTreeMap<Cid, Bytes>,
    fetched_object_cids: Mutex<Vec<Cid>>,
    observed_object_max_bytes: Mutex<Vec<usize>>,
}

impl RecordingFetchSource {
    pub(crate) fn new(peer: PeerId) -> Self {
        Self {
            peer,
            descriptors: BTreeMap::new(),
            manifest_pages: BTreeMap::new(),
            objects: BTreeMap::new(),
            fetched_object_cids: Mutex::new(Vec::new()),
            observed_object_max_bytes: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn add_built_shard(&mut self, built: &BuiltShard) {
        self.descriptors.insert(
            built.shard_id().clone(),
            Bytes::copy_from_slice(built.descriptor_bytes()),
        );
        for (cid, raw) in built.manifest().pages() {
            self.manifest_pages
                .insert(cid.clone(), Bytes::copy_from_slice(raw));
        }
    }

    pub(crate) fn fetched_objects(&self) -> Vec<Cid> {
        self.fetched_object_cids.lock().unwrap().clone()
    }

    pub(crate) fn observed_max_bytes(&self) -> Vec<usize> {
        self.observed_object_max_bytes.lock().unwrap().clone()
    }
}

impl ShardFetchSource for RecordingFetchSource {
    fn fetch_descriptor<'a>(
        &'a self,
        shard_id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            match self.descriptors.get(shard_id) {
                Some(raw) => Ok(FetchedShardRecord::new(
                    Some(self.peer.clone()),
                    raw.clone(),
                )),
                None => Err(ShardFetchError::from_peer(
                    self.peer.clone(),
                    TransportError::NotFound,
                )),
            }
        })
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        page_cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            match self.manifest_pages.get(page_cid) {
                Some(raw) => Ok(FetchedShardRecord::new(
                    Some(self.peer.clone()),
                    raw.clone(),
                )),
                None => Err(ShardFetchError::from_peer(
                    self.peer.clone(),
                    TransportError::NotFound,
                )),
            }
        })
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            self.observed_object_max_bytes
                .lock()
                .unwrap()
                .push(request.max_item_bytes);
            let mut items = Vec::with_capacity(cids.len());
            for cid in cids {
                self.fetched_object_cids.lock().unwrap().push(cid.clone());
                let Some(raw) = self.objects.get(cid) else {
                    return Err(ShardFetchError::from_peer(
                        self.peer.clone(),
                        TransportError::NotFound,
                    ));
                };
                items.push(FetchedShardObject::new(cid.clone(), raw.clone()));
            }
            Ok(FetchedShardObjectBatch::batch(
                Some(self.peer.clone()),
                items,
            ))
        })
    }
}

/// Gated [`ShardFetchSource`] that returns `Poll::Pending` during
/// `fetch_objects` until `released` is flipped to `true`, letting deterministic
/// single-threaded tests interleave two concurrent `admit_shard` futures right
/// after Stage 2c commits `delta_bytes`.
pub(crate) struct GatedFetchSource {
    inner: RecordingFetchSource,
    gate_released: Arc<Mutex<bool>>,
    paused_on_objects: Arc<Mutex<bool>>,
}

impl GatedFetchSource {
    pub(crate) fn new(inner: RecordingFetchSource) -> Self {
        Self {
            inner,
            gate_released: Arc::new(Mutex::new(false)),
            paused_on_objects: Arc::new(Mutex::new(false)),
        }
    }

    pub(crate) fn release(&self) {
        *self.gate_released.lock().unwrap() = true;
    }

    pub(crate) fn is_paused(&self) -> bool {
        *self.paused_on_objects.lock().unwrap()
    }
}

struct GateFuture {
    gate: Arc<Mutex<bool>>,
    paused: Arc<Mutex<bool>>,
}

impl Future for GateFuture {
    type Output = ();
    fn poll(self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        if *self.gate.lock().unwrap() {
            Poll::Ready(())
        } else {
            *self.paused.lock().unwrap() = true;
            Poll::Pending
        }
    }
}

impl ShardFetchSource for GatedFetchSource {
    fn fetch_descriptor<'a>(
        &'a self,
        shard_id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        self.inner.fetch_descriptor(shard_id, request)
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        page_cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        self.inner.fetch_manifest_page(page_cid, request)
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        let gate = Arc::clone(&self.gate_released);
        let paused = Arc::clone(&self.paused_on_objects);
        Box::pin(async move {
            GateFuture { gate, paused }.await;
            self.inner.fetch_objects(cids, request).await
        })
    }
}

pub(crate) enum ScriptedObjectReply {
    Batch(FetchedShardObjectBatch),
    Err(ShardFetchError),
    Pending,
}

pub(crate) struct ScriptedFetchSource {
    pub(crate) descriptor_replies: Mutex<VecDeque<Result<FetchedShardRecord, ShardFetchError>>>,
    pub(crate) manifest_replies: Mutex<VecDeque<Result<FetchedShardRecord, ShardFetchError>>>,
    pub(crate) object_replies: Mutex<VecDeque<ScriptedObjectReply>>,
    fallback: RecordingFetchSource,
}

impl ScriptedFetchSource {
    pub(crate) fn new(fallback: RecordingFetchSource) -> Self {
        Self {
            descriptor_replies: Mutex::new(VecDeque::new()),
            manifest_replies: Mutex::new(VecDeque::new()),
            object_replies: Mutex::new(VecDeque::new()),
            fallback,
        }
    }
}

impl ShardFetchSource for ScriptedFetchSource {
    fn fetch_descriptor<'a>(
        &'a self,
        shard_id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        if let Some(reply) = self.descriptor_replies.lock().unwrap().pop_front() {
            return Box::pin(async move { reply });
        }
        self.fallback.fetch_descriptor(shard_id, request)
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        page_cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        if let Some(reply) = self.manifest_replies.lock().unwrap().pop_front() {
            return Box::pin(async move { reply });
        }
        self.fallback.fetch_manifest_page(page_cid, request)
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        if let Some(reply) = self.object_replies.lock().unwrap().pop_front() {
            return Box::pin(async move {
                match reply {
                    ScriptedObjectReply::Batch(b) => Ok(b),
                    ScriptedObjectReply::Err(e) => Err(e),
                    ScriptedObjectReply::Pending => std::future::pending().await,
                }
            });
        }
        self.fallback.fetch_objects(cids, request)
    }
}

type FlushHook = Box<dyn FnMut(&MemoryLocalStore) -> Result<(), LocalStoreError> + Send>;

pub(crate) struct FlushHookStore {
    inner: Arc<MemoryLocalStore>,
    on_flush: Mutex<Option<FlushHook>>,
}

impl FlushHookStore {
    pub(crate) fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            on_flush: Mutex::new(None),
        }
    }

    pub(crate) fn set_flush_hook<F>(&self, hook: F)
    where
        F: FnMut(&MemoryLocalStore) -> Result<(), LocalStoreError> + Send + 'static,
    {
        *self.on_flush.lock().unwrap() = Some(Box::new(hook));
    }
}

impl LocalStore for FlushHookStore {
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
        Box::pin(async move {
            let hook_res = {
                let mut guard = self.on_flush.lock().unwrap();
                match guard.as_mut() {
                    Some(hook) => hook(&self.inner),
                    None => Ok(()),
                }
            };
            hook_res?;
            self.inner.flush().await
        })
    }
}

#[derive(Clone)]
pub(crate) struct StoreOpGate {
    released: Arc<Mutex<bool>>,
    paused: Arc<Mutex<bool>>,
    result_err: Arc<Mutex<Option<LocalStoreError>>>,
}

impl StoreOpGate {
    pub(crate) fn new(err: Option<LocalStoreError>) -> Self {
        Self {
            released: Arc::new(Mutex::new(false)),
            paused: Arc::new(Mutex::new(false)),
            result_err: Arc::new(Mutex::new(err)),
        }
    }

    pub(crate) fn is_paused(&self) -> bool {
        *self.paused.lock().unwrap()
    }

    pub(crate) fn release(&self) {
        *self.released.lock().unwrap() = true;
    }

    async fn wait(&self) -> Result<(), LocalStoreError> {
        GateFuture {
            gate: Arc::clone(&self.released),
            paused: Arc::clone(&self.paused),
        }
        .await;
        if let Some(err) = self.result_err.lock().unwrap().take() {
            Err(err)
        } else {
            Ok(())
        }
    }
}

pub(crate) struct GatedLocalStore {
    inner: Arc<MemoryLocalStore>,
    flush_gates: Mutex<VecDeque<StoreOpGate>>,
    pinned_cids_gates: Mutex<VecDeque<StoreOpGate>>,
    get_object_gates: Mutex<BTreeMap<Cid, StoreOpGate>>,
    delete_object_gates: Mutex<BTreeMap<Cid, StoreOpGate>>,
    pinned_cids_errors: Mutex<VecDeque<LocalStoreError>>,
}

impl GatedLocalStore {
    pub(crate) fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            flush_gates: Mutex::new(VecDeque::new()),
            pinned_cids_gates: Mutex::new(VecDeque::new()),
            get_object_gates: Mutex::new(BTreeMap::new()),
            delete_object_gates: Mutex::new(BTreeMap::new()),
            pinned_cids_errors: Mutex::new(VecDeque::new()),
        }
    }

    pub(crate) fn push_flush_gate(&self, gate: StoreOpGate) {
        self.flush_gates.lock().unwrap().push_back(gate);
    }

    pub(crate) fn push_pinned_cids_gate(&self, gate: StoreOpGate) {
        self.pinned_cids_gates.lock().unwrap().push_back(gate);
    }

    pub(crate) fn set_get_object_gate(&self, cid: Cid, gate: StoreOpGate) {
        self.get_object_gates.lock().unwrap().insert(cid, gate);
    }

    pub(crate) fn set_delete_object_gate(&self, cid: Cid, gate: StoreOpGate) {
        self.delete_object_gates.lock().unwrap().insert(cid, gate);
    }

    pub(crate) fn push_pinned_cids_error(&self, err: LocalStoreError) {
        self.pinned_cids_errors.lock().unwrap().push_back(err);
    }
}

impl LocalStore for GatedLocalStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        let gate = self.get_object_gates.lock().unwrap().remove(cid);
        Box::pin(async move {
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
        self.inner.put_object(cid, bytes)
    }
    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        let gate = self.delete_object_gates.lock().unwrap().remove(cid);
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.wait().await?;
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
        let gate = self.pinned_cids_gates.lock().unwrap().pop_front();
        let err = self.pinned_cids_errors.lock().unwrap().pop_front();
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.wait().await?;
            }
            if let Some(err) = err {
                return Err(err);
            }
            self.inner.pinned_cids().await
        })
    }
    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
        self.inner.storage_usage()
    }
    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        let gate = self.flush_gates.lock().unwrap().pop_front();
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.wait().await?;
            }
            self.inner.flush().await
        })
    }
}
