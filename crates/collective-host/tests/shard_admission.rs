//! Contract-double integration tests for ADR 0014 local deduplicating shard
//! admission, in-place repair, concurrent reservations, bounded intake vs
//! incremental storage accounting, durable `ShardId` quarantine, crash
//! consistency, and shared-object-safe release in `collective-host`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::{
    CachePolicy, FetchedShardObject, FetchedShardObjectBatch, FetchedShardRecord, Host,
    HostCapabilities, HostConfig, ObjectEncryption, RETAINED_SHARD_RECORD_LEN, RetainedShardKind,
    RetainedShardRecord, RetireOptions, SHARD_DESCRIPTORS_NAMESPACE,
    SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_QUARANTINE_NAMESPACE, SHARD_RETENTION_NAMESPACE,
    ShardAcceptanceCapKind, ShardAcceptanceCaps, ShardAdmissionError, ShardAdmissionOptions,
    ShardFetchError, ShardFetchRequest, ShardFetchSource, ShardIntakeCaps, ShardQuarantineReason,
    ShardReleaseError, ShardReleaseOptions, ShardRetentionStatus, ShardRollbackOperation,
};
use collective_object::{
    BuiltShard, Cid, CidVersion, CompressionCodec, EncodedObject, EncryptionCodec, EnvelopeVersion,
    FormatPolicy, HashAlgorithm, ManifestEntry, ObjectBounds, PayloadCodecHeader,
    PayloadCodecVersion, SerializationCodec, ShardBounds, ShardDescriptor, ShardDescriptorVersion,
    ShardError, ShardFormat, ShardId, ShardRecordKind, ShardTotals, WriteEncryption, build_shard,
    canonicalize_links, encode_object, encode_shard_descriptor, encode_uvarint,
};
use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20RngSource, Clock, ManualClock, RngSource, SpawnError,
    TaskAbortHandle, TaskGroup, TaskSpawner,
};
use collective_storage::{
    LocalStore, LocalStoreError, MemoryLocalStore, MetadataNamespace, ShardStructuralStatus,
    ShardVerificationError, ShardVerificationFault, StorageUsage, metadata_entry_bytes,
};
use collective_transport::{Bytes, LoopbackPeerTransport, PeerId, PeerTransport, TransportError};

// ---------------------------------------------------------------------------
// Minimal deterministic contract-double spawner & executor (no collective-sim)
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
        Poll::Pending => panic!("future unexpectedly returned Poll::Pending"),
    }
}

fn peer(name: &str) -> PeerId {
    PeerId::new(name.as_bytes().to_vec())
}

fn entry(cid: &Cid, len: u64) -> ManifestEntry {
    ManifestEntry::new(cid.clone(), len).expect("valid manifest entry")
}

fn make_host<S: LocalStore + ?Sized + 'static>(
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
fn encode_exact_len_object(links: &[Cid], target_raw_len: usize, seed_byte: u8) -> EncodedObject {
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
fn encode_unknown_envelope_object(payload: &[u8]) -> (Cid, Vec<u8>) {
    let mut raw = Vec::with_capacity(1 + payload.len());
    raw.push(0x7E); // unfamiliar durable envelope version
    raw.extend_from_slice(payload);
    let cid = Cid::from_draft_sha256(&raw);
    (cid, raw)
}

/// Build a CID-valid raw object carrying a known `DRAFT_V1` envelope version
/// with intentionally malformed framing (unsorted duplicate links) so Stage 4
/// rejects it as `MalformedObjectEnvelope` (publisher fault).
fn encode_malformed_envelope_object(link: &Cid) -> (Cid, Vec<u8>) {
    let mut raw = Vec::new();
    raw.push(EnvelopeVersion::DRAFT_V1.as_u8());
    encode_uvarint(2, &mut raw); // duplicate link -> canonicality violation
    raw.extend_from_slice(link.as_canonical_bytes());
    raw.extend_from_slice(link.as_canonical_bytes());
    let header = PayloadCodecHeader::new(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_CANONICAL_V1,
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
fn expected_new_shard_metadata_bytes(built: &BuiltShard) -> u64 {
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
struct OakCedarFixture {
    r1: EncodedObject,
    n1: EncodedObject,
    n2: EncodedObject,
    l1: EncodedObject,
    l2: EncodedObject,
    d: EncodedObject,
    l3: EncodedObject,
    s1: BuiltShard,
    s2: BuiltShard,
    objects: BTreeMap<Cid, Bytes>,
}

impl OakCedarFixture {
    fn build() -> Self {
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

    fn fetch_source(&self, peer_name: &str) -> RecordingFetchSource {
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
struct RecordingFetchSource {
    peer: PeerId,
    descriptors: BTreeMap<ShardId, Bytes>,
    manifest_pages: BTreeMap<Cid, Bytes>,
    objects: BTreeMap<Cid, Bytes>,
    fetched_object_cids: Mutex<Vec<Cid>>,
    observed_object_max_bytes: Mutex<Vec<usize>>,
}

impl RecordingFetchSource {
    fn new(peer: PeerId) -> Self {
        Self {
            peer,
            descriptors: BTreeMap::new(),
            manifest_pages: BTreeMap::new(),
            objects: BTreeMap::new(),
            fetched_object_cids: Mutex::new(Vec::new()),
            observed_object_max_bytes: Mutex::new(Vec::new()),
        }
    }

    fn add_built_shard(&mut self, built: &BuiltShard) {
        self.descriptors.insert(
            built.shard_id().clone(),
            Bytes::copy_from_slice(built.descriptor_bytes()),
        );
        for (cid, raw) in built.manifest().pages() {
            self.manifest_pages
                .insert(cid.clone(), Bytes::copy_from_slice(raw));
        }
    }

    fn fetched_objects(&self) -> Vec<Cid> {
        self.fetched_object_cids.lock().unwrap().clone()
    }

    fn observed_max_bytes(&self) -> Vec<usize> {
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

// ---------------------------------------------------------------------------
// 1. ADR 0014 Oak/Cedar overlapping diamond admission & R1 -> R2 reuse
// ---------------------------------------------------------------------------

#[test]
fn oak_cedar_overlapping_diamond_incremental_admission_and_cross_edition_reuse() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);

    // Budget equals EXACT deduplicated S1 + S2 footprint (9,300 object bytes +
    // exact net metadata bytes) — 1,000 B LESS than naive 5,900 + 4,400!
    let exact_budget = 9_300 + meta_s1 + meta_s2;
    let store = Arc::new(MemoryLocalStore::new(exact_budget));
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    // Step 1: Oak acquires S1 from empty storage.
    let src_s1 = fixture.fetch_source("cedar");
    let out_s1 = block_on_ready(oak.admit_shard(
        fixture.s1.shard_id(),
        &src_s1,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S1 admission succeeds");

    assert_eq!(out_s1.reserved_missing_object_bytes, 5_900);
    assert_eq!(out_s1.reserved_repair_object_bytes, 0);
    assert_eq!(out_s1.reserved_metadata_bytes, meta_s1);
    assert_eq!(out_s1.reserved_delta_bytes, 5_900 + meta_s1);
    assert_eq!(out_s1.accepted_object_delta_bytes, 5_900);
    assert_eq!(out_s1.accepted_metadata_delta_bytes, meta_s1);
    assert_eq!(out_s1.accepted_storage_delta_bytes, 5_900 + meta_s1);
    assert!(out_s1.deduplicated_objects.is_empty());
    assert_eq!(out_s1.fetched_missing_objects.len(), 5);
    assert!(out_s1.flushed);
    assert_eq!(
        out_s1.structural_report.status,
        ShardStructuralStatus::WholeShard {
            boundaries: vec![fixture.n2.cid().clone()],
        }
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());

    // Step 2: Oak acquires overlapping S2 — must reserve & store ONLY 3,400
    // object bytes (N2 + L3), NOT 4,400, plus exact net metadata bytes!
    let src_s2 = fixture.fetch_source("cedar");
    let out_s2 = block_on_ready(oak.admit_shard(
        fixture.s2.shard_id(),
        &src_s2,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S2 incremental admission fits exact deduplicated budget");

    assert_eq!(out_s2.reserved_missing_object_bytes, 3_400);
    assert_eq!(out_s2.reserved_repair_object_bytes, 0);
    assert_eq!(out_s2.reserved_metadata_bytes, meta_s2);
    assert_eq!(out_s2.reserved_delta_bytes, 3_400 + meta_s2);
    assert_eq!(out_s2.accepted_object_delta_bytes, 3_400);
    assert_eq!(out_s2.accepted_metadata_delta_bytes, meta_s2);
    assert_eq!(out_s2.accepted_storage_delta_bytes, 3_400 + meta_s2);
    assert_eq!(
        out_s2.deduplicated_objects,
        BTreeSet::from([fixture.d.cid().clone()])
    );
    assert_eq!(
        out_s2.fetched_missing_objects,
        BTreeSet::from([fixture.n2.cid().clone(), fixture.l3.cid().clone()])
    );
    assert!(!src_s2.fetched_objects().contains(fixture.d.cid()));
    assert_eq!(
        out_s2.structural_report.status,
        ShardStructuralStatus::CompleteCopy
    );

    let usage = store.usage_snapshot();
    assert_eq!(usage.durable_object_bytes, 9_300);
    assert_eq!(usage.durable_metadata_bytes, meta_s1 + meta_s2);
    assert_eq!(usage.durable_utilization_bps(), Some(10_000));
    assert!(usage.is_within_budget());
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());

    // Step 3: Edit R1 -> R2 touching only L1 -> L1' (2100 B), N1' (400 B),
    // R2 (500 B). S2 keeps the identical ShardId; S1' reuses D and L2 and
    // reserves only 3,000 incremental object bytes!
    let l1_prime = encode_exact_len_object(&[], 2_100, 0x19);
    let n1_prime = encode_exact_len_object(
        &[
            fixture.d.cid().clone(),
            l1_prime.cid().clone(),
            fixture.l2.cid().clone(),
        ],
        400,
        0xB1,
    );
    let r2 = encode_exact_len_object(
        &[n1_prime.cid().clone(), fixture.n2.cid().clone()],
        500,
        0xF2,
    );
    let s1_prime = build_shard(
        ShardFormat::DRAFT_V1,
        [&r2, &n1_prime, &l1_prime, &fixture.l2, &fixture.d]
            .into_iter()
            .map(|o| entry(o.cid(), o.raw_bytes().len() as u64)),
        [r2.cid().clone()],
        [fixture.n2.cid().clone()],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("S1' builds");
    let meta_s1_prime = expected_new_shard_metadata_bytes(&s1_prime);

    // Raise budget by exact S1' incremental delta (3,000 + meta_s1_prime).
    store
        .set_budget(exact_budget + 3_000 + meta_s1_prime)
        .unwrap();

    let mut src_r2 = RecordingFetchSource::new(peer("cedar"));
    src_r2.add_built_shard(&s1_prime);
    src_r2.objects.insert(
        l1_prime.cid().clone(),
        Bytes::copy_from_slice(l1_prime.raw_bytes()),
    );
    src_r2.objects.insert(
        n1_prime.cid().clone(),
        Bytes::copy_from_slice(n1_prime.raw_bytes()),
    );
    src_r2
        .objects
        .insert(r2.cid().clone(), Bytes::copy_from_slice(r2.raw_bytes()));

    let out_s1_prime = block_on_ready(oak.admit_shard(
        s1_prime.shard_id(),
        &src_r2,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S1' incremental admission succeeds");

    assert_eq!(out_s1_prime.reserved_missing_object_bytes, 3_000);
    assert_eq!(out_s1_prime.accepted_object_delta_bytes, 3_000);
    assert_eq!(
        out_s1_prime.deduplicated_objects,
        BTreeSet::from([fixture.d.cid().clone(), fixture.l2.cid().clone()])
    );
    assert_eq!(
        out_s1_prime.fetched_missing_objects,
        BTreeSet::from([
            r2.cid().clone(),
            n1_prime.cid().clone(),
            l1_prime.cid().clone(),
        ])
    );

    // Releasing obsolete S1 reclaims R1, N1, L1 (2,900 B) and S1's metadata
    // while preserving shared L2, D, S1', and S2.
    let rel = block_on_ready(oak.release_shard(fixture.s1.shard_id())).unwrap();
    assert_eq!(
        rel.deleted_objects.iter().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([
            fixture.r1.cid().clone(),
            fixture.n1.cid().clone(),
            fixture.l1.cid().clone(),
        ])
    );
    assert_eq!(rel.reclaimed_object_bytes, 2_900);
    assert_eq!(rel.reclaimed_metadata_bytes, meta_s1);
    assert!(block_on_ready(oak.is_shard_durably_retained(s1_prime.shard_id())).unwrap());
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
}

// ---------------------------------------------------------------------------
// 2. Same-length CorruptLocalData in-place repair at 0 net growth at capacity
// ---------------------------------------------------------------------------

#[test]
fn corrupt_local_data_repairs_in_place_at_zero_net_growth_even_at_capacity() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);
    let pin_bytes = collective_storage::pin_record_bytes(fixture.r1.cid());

    // Exact 100% capacity for S1 + independent pin on R1 (0 bytes free!).
    let budget_s1_full = 5_900 + meta_s1 + pin_bytes;
    let store = Arc::new(MemoryLocalStore::new(budget_s1_full));
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    block_on_ready(store.pin_object(fixture.r1.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();

    let src_init = fixture.fetch_source("cedar");
    block_on_ready(oak.admit_shard(
        fixture.s1.shard_id(),
        &src_init,
        &ShardAdmissionOptions::new(),
    ))
    .expect("initial S1 admission fills exact budget");

    assert_eq!(store.usage_snapshot().available_bytes(), 0);
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );

    // Flip a bit in locally stored D (1,000 B -> still 1,000 B, CorruptLocalData).
    assert!(store.corrupt_stored_object(fixture.d.cid()));
    assert!(!block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(!block_on_ready(oak.is_shard_quarantined(fixture.s1.shard_id())).unwrap());

    // In-place repair of S1 at 100.00% capacity (0 bytes free!) must reserve 0
    // bytes, fetch ONLY D, never quarantine S1, and never evict pin R1.
    let src_repair = fixture.fetch_source("cedar");
    let repaired = block_on_ready(oak.repair_shard(
        fixture.s1.shard_id(),
        &src_repair,
        &ShardAdmissionOptions::new(),
    ))
    .expect("same-length in-place repair succeeds at 100% capacity");

    assert_eq!(repaired.reserved_delta_bytes, 0);
    assert_eq!(repaired.reserved_missing_object_bytes, 0);
    assert_eq!(repaired.reserved_repair_object_bytes, 0);
    assert_eq!(repaired.reserved_metadata_bytes, 0);
    assert_eq!(repaired.accepted_storage_delta_bytes, 0);
    assert_eq!(repaired.accepted_object_delta_bytes, 0);
    assert_eq!(
        repaired.repaired_corrupt_objects,
        BTreeSet::from([fixture.d.cid().clone()])
    );
    assert!(repaired.fetched_missing_objects.is_empty());
    assert_eq!(src_repair.fetched_objects(), vec![fixture.d.cid().clone()]);
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(block_on_ready(store.is_pinned(fixture.r1.cid())).unwrap());
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );

    // Now corrupt shared diamond D again and admit overlapping S2 with budget
    // sized for ONLY N2 + L3 (3,400 B) + meta(S2) (zero extra bytes for D!).
    assert!(store.corrupt_stored_object(fixture.d.cid()));
    store.set_budget(budget_s1_full + 3_400 + meta_s2).unwrap();

    let src_s2 = fixture.fetch_source("cedar");
    let out_s2 = block_on_ready(oak.admit_shard(
        fixture.s2.shard_id(),
        &src_s2,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S2 admission repairs shared diamond D in place at 0 net growth");

    assert_eq!(out_s2.reserved_missing_object_bytes, 3_400);
    assert_eq!(out_s2.reserved_repair_object_bytes, 0);
    assert_eq!(out_s2.accepted_object_delta_bytes, 3_400);
    assert_eq!(
        out_s2.repaired_corrupt_objects,
        BTreeSet::from([fixture.d.cid().clone()])
    );
    assert_eq!(
        out_s2.fetched_missing_objects,
        BTreeSet::from([fixture.n2.cid().clone(), fixture.l3.cid().clone()])
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );
    assert!(block_on_ready(store.is_pinned(fixture.r1.cid())).unwrap());
}

// ---------------------------------------------------------------------------
// 3. Concurrent reservations never breach budget, evict pins, or clobber peers
// ---------------------------------------------------------------------------

/// Gated [`ShardFetchSource`] that returns `Poll::Pending` during
/// `fetch_objects` until `released` is flipped to `true`, letting deterministic
/// single-threaded tests interleave two concurrent `admit_shard` futures right
/// after Stage 2c commits `delta_bytes`.
struct GatedFetchSource {
    inner: RecordingFetchSource,
    gate_released: Arc<Mutex<bool>>,
    paused_on_objects: Arc<Mutex<bool>>,
}

impl GatedFetchSource {
    fn new(inner: RecordingFetchSource) -> Self {
        Self {
            inner,
            gate_released: Arc::new(Mutex::new(false)),
            paused_on_objects: Arc::new(Mutex::new(false)),
        }
    }

    fn release(&self) {
        *self.gate_released.lock().unwrap() = true;
    }

    fn is_paused(&self) -> bool {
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

#[test]
fn concurrent_reservations_never_breach_budget_or_evict_pins_and_guard_rollback() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);

    // Pin an independent object (800 B) that must NEVER be evicted.
    let pinned_obj = encode_exact_len_object(&[], 800, 0x99);
    let pin_overhead = 800 + collective_storage::pin_record_bytes(pinned_obj.cid());

    // Budget fits pinned_obj + S1 + 1,000 B spare, which is LESS than S1 + S2!
    let budget = pin_overhead + 5_900 + meta_s1 + 1_000;
    let store = Arc::new(MemoryLocalStore::new(budget));
    block_on_ready(store.put_object(pinned_obj.cid(), Arc::from(pinned_obj.raw_bytes()))).unwrap();
    block_on_ready(store.pin_object(pinned_obj.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();

    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host(
        "oak",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store),
    );

    let gated_s1 = GatedFetchSource::new(fixture.fetch_source("cedar"));
    let src_s2 = fixture.fetch_source("cedar");
    let opts = ShardAdmissionOptions::new();

    let mut fut_s1 = pin!(oak.admit_shard(fixture.s1.shard_id(), &gated_s1, &opts));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Poll S1 until Stage 2c commits reservation and pauses on Stage 3 fetch.
    assert!(matches!(fut_s1.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gated_s1.is_paused());
    assert_eq!(oak.active_shard_reserved_bytes(), 5_900 + meta_s1);

    // Duplicate concurrent admission of the exact same S1 is rejected cleanly.
    let dup_err = block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src_s2, &opts))
        .expect_err("duplicate concurrent admission of same ShardId must fail");
    assert!(matches!(
        dup_err,
        ShardAdmissionError::AdmissionInProgress { .. }
    ));

    // Concurrent admission of S2 sees only 1,000 B unreserved headroom ->
    // declines immediately with CapacityExceeded without touching S1 or pins!
    let s2_err = block_on_ready(oak.admit_shard(fixture.s2.shard_id(), &src_s2, &opts))
        .expect_err("concurrent S2 exceeding unreserved headroom must decline");
    match s2_err {
        ShardAdmissionError::LocalStore {
            source:
                LocalStoreError::CapacityExceeded {
                    requested_bytes,
                    available_bytes,
                    budget_bytes,
                },
            ..
        } => {
            assert_eq!(requested_bytes, 4_400 + meta_s2);
            assert_eq!(available_bytes, 1_000);
            assert_eq!(budget_bytes, budget);
        }
        other => panic!("expected CapacityExceeded, got {other:?}"),
    }
    assert!(!block_on_ready(oak.is_shard_quarantined(fixture.s2.shard_id())).unwrap());
    assert!(block_on_ready(store.is_pinned(pinned_obj.cid())).unwrap());
    assert!(store.contains_durable_object(pinned_obj.cid()));

    // Opportunistic read caching of a 1,500 B object (> 1,000 B unreserved
    // headroom) must NOT steal S1's reserved bytes!
    let remote_leaf = encode_exact_len_object(&[], 1_500, 0x77);
    let remote_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(remote_store.put_object(remote_leaf.cid(), Arc::from(remote_leaf.raw_bytes())))
        .unwrap();
    block_on_ready(remote_store.flush()).unwrap();
    let cedar = make_host(
        "cedar",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&remote_store),
    );
    transport.register_peer(peer("cedar"), cedar.peer_handler());
    oak.set_known_peers([peer("cedar")]);
    assert_eq!(oak.config().cache_policy, CachePolicy::Opportunistic);
    let fetched = block_on_ready(oak.fetch_object_bytes(remote_leaf.cid())).unwrap();
    assert_eq!(fetched.raw_bytes.len(), 1_500);
    // Remote leaf was NOT cached because it would have stolen S1's reservation!
    assert!(!block_on_ready(store.contains_object(remote_leaf.cid())).unwrap());

    // Now unblock S1 — S1 finishes cleanly within budget with pin untouched!
    gated_s1.release();
    let s1_out = match fut_s1.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.expect("S1 finishes after gate opens"),
        Poll::Pending => panic!("S1 should complete once gate opens"),
    };
    assert_eq!(s1_out.accepted_storage_delta_bytes, 5_900 + meta_s1);
    assert_eq!(oak.active_shard_reserved_bytes(), 0);
    assert!(store.usage_snapshot().is_within_budget());
    assert!(block_on_ready(store.is_pinned(pinned_obj.cid())).unwrap());
    assert!(block_on_ready(store.get_object(pinned_obj.cid())).is_ok());

    // Case B: Concurrent S1_bad (which writes shared D + N1, then fails Stage 4
    // with OmittedChild!) and S2 (paused mid-Stage 3 with an active reservation
    // covering D). S1_bad's rollback must delete N1 while PRESERVING shared D
    // for S2, and S2 must then finish cleanly with D intact!
    let store2 = Arc::new(MemoryLocalStore::new(20_000));
    let oak2 = make_host(
        "oak2",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store2),
    );

    // S1_bad owns {D, N1} with entry_roots=[N1] and stop_boundaries=[] (omits L1, L2!).
    let s1_bad = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(fixture.d.cid(), 1_000), entry(fixture.n1.cid(), 400)],
        [fixture.n1.cid().clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let mut bad_src = fixture.fetch_source("cedar");
    bad_src.add_built_shard(&s1_bad);

    let gated_s2_b = GatedFetchSource::new(fixture.fetch_source("cedar"));
    let mut fut_s2_b = pin!(oak2.admit_shard(fixture.s2.shard_id(), &gated_s2_b, &opts));

    // Poll S2 until Stage 2c commits reservation (registering M(S2)={D, N2, L3})
    // and pauses mid-Stage 3.
    assert!(matches!(fut_s2_b.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(oak2.active_shard_reserved_bytes(), 4_400 + meta_s2);

    // Run S1_bad concurrently: S1_bad fetches & writes D + N1, fails Stage 4
    // with OmittedChild, rolls back N1, quarantines S1_bad, and MUST preserve D!
    let s1_bad_err = block_on_ready(oak2.admit_shard(s1_bad.shard_id(), &bad_src, &opts))
        .expect_err("S1_bad must fail Stage 4 structural audit");
    assert!(s1_bad_err.is_quarantined());
    assert!(block_on_ready(store2.get_object(fixture.d.cid())).is_ok());
    assert!(!block_on_ready(store2.contains_object(fixture.n1.cid())).unwrap());
    assert_eq!(oak2.active_shard_reserved_bytes(), 4_400 + meta_s2);

    // Unblock S2 — completes cleanly and durably retains S2 including D!
    gated_s2_b.release();
    let s2_done = match fut_s2_b.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.expect("S2 completes cleanly"),
        Poll::Pending => panic!("S2 should finish once gate opens"),
    };
    assert!(s2_done.flushed);
    assert_eq!(oak2.active_shard_reserved_bytes(), 0);
    assert!(block_on_ready(oak2.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
    assert!(!block_on_ready(oak2.is_shard_durably_retained(s1_bad.shard_id())).unwrap());

    // Case C: Cancelled mid-fetch admission releases its reservation cleanly.
    let store3 = Arc::new(MemoryLocalStore::new(20_000));
    let oak3 = make_host("oak3", Vec::new(), transport, clock, store3);
    let cancel_s1 = CancellationToken::new();
    let gated_s1_c = GatedFetchSource::new(fixture.fetch_source("cedar"));
    let mut fut_s1_c = pin!(oak3.admit_shard_with_cancel(
        fixture.s1.shard_id(),
        &gated_s1_c,
        &opts,
        cancel_s1.clone(),
    ));
    assert!(matches!(fut_s1_c.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(oak3.active_shard_reserved_bytes(), 5_900 + meta_s1);
    cancel_s1.cancel();
    let s1_cancelled = match fut_s1_c.as_mut().poll(&mut cx) {
        Poll::Ready(res) => res.expect_err("S1 cancelled"),
        Poll::Pending => panic!("cancelled S1 must resolve"),
    };
    assert!(matches!(
        s1_cancelled,
        ShardAdmissionError::Cancelled { .. }
    ));
    assert_eq!(oak3.active_shard_reserved_bytes(), 0);
}

// ---------------------------------------------------------------------------
// 4. Peer CID failures, bounded retries, wire caps, unsolicited & duplicates
// ---------------------------------------------------------------------------

enum ScriptedObjectReply {
    Batch(FetchedShardObjectBatch),
    Err(ShardFetchError),
}

struct ScriptedFetchSource {
    descriptor_replies: Mutex<VecDeque<Result<FetchedShardRecord, ShardFetchError>>>,
    manifest_replies: Mutex<VecDeque<Result<FetchedShardRecord, ShardFetchError>>>,
    object_replies: Mutex<VecDeque<ScriptedObjectReply>>,
    fallback: RecordingFetchSource,
}

impl ScriptedFetchSource {
    fn new(fallback: RecordingFetchSource) -> Self {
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
                }
            });
        }
        self.fallback.fetch_objects(cids, request)
    }
}

#[test]
fn peer_cid_failures_unsolicited_duplicate_rejection_and_bounded_caps() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);

    // Exact budget for S1 + S2 — failed corrupt wire bytes MUST NOT consume
    // incremental storage reservation delta_bytes!
    let store = Arc::new(MemoryLocalStore::new(9_300 + meta_s1 + meta_s2));
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    // Script hostile peers for S1:
    // - bad-desc serves bit-flipped descriptor (IntegrityMismatch)
    // - bad-page serves bit-flipped manifest page (IntegrityMismatch)
    // - bad-unsolicited serves N2 (stop_boundary, NOT in M(S1)!)
    // - bad-corrupt serves bit-flipped L1 (IntegrityMismatch)
    // - honest cedar serves valid remaining records/objects!
    let scripted = ScriptedFetchSource::new(fixture.fetch_source("cedar"));
    let mut bad_desc = fixture.s1.descriptor_bytes().to_vec();
    bad_desc[0] ^= 0xFF;
    scripted
        .descriptor_replies
        .lock()
        .unwrap()
        .push_back(Ok(FetchedShardRecord::new(
            Some(peer("bad-desc")),
            bad_desc,
        )));

    let m1_raw = fixture
        .s1
        .manifest()
        .pages()
        .get(fixture.s1.descriptor().manifest_root())
        .unwrap();
    let mut bad_page = m1_raw.clone();
    bad_page[0] ^= 0xFF;
    scripted
        .manifest_replies
        .lock()
        .unwrap()
        .push_back(Ok(FetchedShardRecord::new(
            Some(peer("bad-page")),
            bad_page,
        )));

    // Unsolicited object N2 (outside M(S1))
    scripted
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("bad-unsolicited")),
            fixture.n2.cid().clone(),
            fixture.n2.raw_bytes().to_vec(),
        )));

    // Honest NotFound failover (peer must NOT be penalized!)
    scripted
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Err(ShardFetchError::from_peer(
            peer("honest-missing"),
            TransportError::NotFound,
        )));

    // Oversized raw object exceeding normative max_raw_object_bytes (RawRecordTooLarge)
    let custom_bounds = ShardBounds {
        max_raw_object_bytes: 4_096,
        ..ShardBounds::DRAFT_DEFAULT
    };
    scripted
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("bad-oversize")),
            fixture.l1.cid().clone(),
            vec![0xBB; 4_097],
        )));

    // Bit-flipped L1
    let mut bad_l1 = fixture.l1.raw_bytes().to_vec();
    let last_idx = bad_l1.len() - 1;
    bad_l1[last_idx] ^= 0x01;
    scripted
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("bad-corrupt")),
            fixture.l1.cid().clone(),
            bad_l1,
        )));

    let out_s1 = block_on_ready(
        oak.admit_shard(
            fixture.s1.shard_id(),
            &scripted,
            &ShardAdmissionOptions::new()
                .with_shard_bounds(custom_bounds)
                .with_intake_caps(
                    ShardIntakeCaps::new()
                        .with_max_retries_per_item(5)
                        .with_max_total_retries(10),
                ),
        ),
    )
    .expect("S1 recovers from corrupt/oversized/unsolicited peers within bounded retries");

    assert_eq!(out_s1.telemetry.cid_integrity_failures, 3);
    assert_eq!(out_s1.telemetry.raw_record_too_large_failures, 1);
    assert_eq!(out_s1.telemetry.unsolicited_objects_rejected, 1);
    assert_eq!(out_s1.telemetry.total_retries, 6);
    assert_eq!(
        out_s1.telemetry.penalized_peers,
        BTreeSet::from([
            peer("bad-desc"),
            peer("bad-page"),
            peer("bad-unsolicited"),
            peer("bad-oversize"),
            peer("bad-corrupt"),
        ])
    );
    assert!(
        !out_s1
            .telemetry
            .penalized_peers
            .contains(&peer("honest-missing"))
    );
    assert!(!out_s1.telemetry.penalized_peers.contains(&peer("cedar")));
    assert_eq!(out_s1.accepted_object_delta_bytes, 5_900);
    assert!(out_s1.telemetry.wire_bytes_received > 5_900);

    // Now admit S2 with duplicate object rejection:
    // - bad-dup-local pushes already-intact local D (deduplicated in Stage 2!)
    // - bad-dup-batch pushes N2 twice in the same batch!
    // - honest cedar finishes L3 cleanly!
    let scripted_s2 = ScriptedFetchSource::new(fixture.fetch_source("cedar"));
    scripted_s2
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("bad-dup-local")),
            fixture.d.cid().clone(),
            fixture.d.raw_bytes().to_vec(),
        )));
    scripted_s2
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::batch(
            Some(peer("bad-dup-batch")),
            vec![
                FetchedShardObject::new(fixture.n2.cid().clone(), fixture.n2.raw_bytes().to_vec()),
                FetchedShardObject::new(fixture.n2.cid().clone(), fixture.n2.raw_bytes().to_vec()),
            ],
        )));

    let out_s2 = block_on_ready(oak.admit_shard(
        fixture.s2.shard_id(),
        &scripted_s2,
        &ShardAdmissionOptions::new(),
    ))
    .expect("S2 rejects duplicate objects and completes from honest peer");

    assert_eq!(out_s2.telemetry.duplicate_objects_rejected, 2);
    assert_eq!(
        out_s2.telemetry.penalized_peers,
        BTreeSet::from([peer("bad-dup-local"), peer("bad-dup-batch")])
    );
    assert_eq!(out_s2.accepted_object_delta_bytes, 3_400);

    // Retry exhaustion must roll back uncommitted writes and NEVER quarantine.
    let store_exhaust = Arc::new(MemoryLocalStore::unlimited());
    let clock2 = Arc::new(ManualClock::new());
    let transport2 = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock2) as Arc<dyn Clock>
    ));
    let host_exhaust = make_host(
        "exhaust",
        Vec::new(),
        transport2,
        clock2,
        Arc::clone(&store_exhaust),
    );
    let exhaust_src = ScriptedFetchSource::new(fixture.fetch_source("cedar"));
    let mut corrupt_n2 = fixture.n2.raw_bytes().to_vec();
    corrupt_n2[0] ^= 0x42;
    for p in ["p1", "p2", "p3"] {
        exhaust_src
            .object_replies
            .lock()
            .unwrap()
            .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
                Some(peer(p)),
                fixture.n2.cid().clone(),
                corrupt_n2.clone(),
            )));
    }
    let exhaust_err = block_on_ready(
        host_exhaust.admit_shard(
            fixture.s2.shard_id(),
            &exhaust_src,
            &ShardAdmissionOptions::new().with_intake_caps(
                ShardIntakeCaps::new()
                    .with_max_retries_per_item(2)
                    .with_max_total_retries(2),
            ),
        ),
    )
    .expect_err("exhausted retries must fail");
    assert!(matches!(
        exhaust_err,
        ShardAdmissionError::PeerFetchExhausted { .. }
    ));
    assert!(!exhaust_err.is_quarantined());
    assert!(!block_on_ready(host_exhaust.is_shard_quarantined(fixture.s2.shard_id())).unwrap());
    assert_eq!(store_exhaust.usage_snapshot().live_bytes(), 0);

    // Wire intake budget exhaustion (separate from delta_bytes) must abort
    // cleanly without quarantining ShardId.
    let wire_src = ScriptedFetchSource::new(fixture.fetch_source("cedar"));
    wire_src
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch::single(
            Some(peer("junk-peer")),
            fixture.l3.cid().clone(),
            vec![0xAA; 5_000],
        )));
    let wire_err = block_on_ready(
        host_exhaust.admit_shard(
            fixture.s2.shard_id(),
            &wire_src,
            &ShardAdmissionOptions::new()
                .with_intake_caps(ShardIntakeCaps::new().with_max_total_wire_bytes(3_000)),
        ),
    )
    .expect_err("exceeding max_total_wire_bytes must abort");
    assert!(matches!(
        wire_err,
        ShardAdmissionError::WireIntakeBudgetExceeded { .. }
    ));
    assert!(!wire_err.is_quarantined());
    assert!(!block_on_ready(host_exhaust.is_shard_quarantined(fixture.s2.shard_id())).unwrap());
    assert_eq!(store_exhaust.usage_snapshot().live_bytes(), 0);
}

// ---------------------------------------------------------------------------
// 5. CID-valid length lies: discarded pre-storage, quarantined, peer unpenalized
// ---------------------------------------------------------------------------

#[test]
fn cid_valid_length_lies_discarded_pre_storage_quarantined_and_peer_unpenalized() {
    let fixture = OakCedarFixture::build();
    let bounds = ShardBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;

    // Dishonest publisher under-reports L3 as 500 B when real L3 is 3,000 B!
    let s2_under_lie = build_shard(
        ShardFormat::DRAFT_V1,
        [
            entry(fixture.d.cid(), 1_000),
            entry(fixture.n2.cid(), 400),
            entry(fixture.l3.cid(), 500), // LIE: actual is 3,000!
        ],
        [fixture.n2.cid().clone()],
        [],
        &bounds,
        policy,
    )
    .expect("dishonest descriptor builds");

    // Store headroom is ONLY 2,500 B (smaller than real L3's 3,000 B, larger
    // than the lied delta_bytes = 1,900 + meta + quarantine record!).
    // Verifies: (1) wire cap stays normative max_raw_object_bytes (NOT 500 or
    // delta_bytes), (2) honest peer's 3,000 B pass CID check and are discarded
    // BEFORE LocalStore::put_object, (3) uncommitted N2/D are rolled back,
    // (4) ShardId is durably quarantined, (5) honest peer is NOT penalized!
    let store = Arc::new(MemoryLocalStore::new(2_600));
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host(
        "oak",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store),
    );

    let mut src = RecordingFetchSource::new(peer("honest-cedar"));
    src.add_built_shard(&s2_under_lie);
    for (cid, raw) in &fixture.objects {
        src.objects.insert(cid.clone(), raw.clone());
    }

    let err = block_on_ready(oak.admit_shard(
        s2_under_lie.shard_id(),
        &src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("under-reported length lie must be rejected");

    // Per-object wire intake cap MUST have been normative max_raw_object_bytes.
    assert!(!src.observed_max_bytes().is_empty());
    assert!(
        src.observed_max_bytes()
            .iter()
            .all(|&cap| cap == bounds.max_raw_object_bytes)
    );

    match &err {
        ShardAdmissionError::Verification {
            source,
            quarantined,
            quarantine_persisted,
            telemetry,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardVerificationError::Shard(ShardError::EntryByteLengthMismatch {
                    expected: 500,
                    actual: 3_000,
                    ..
                })
            ));
            assert_eq!(err.fault_attribution(), ShardVerificationFault::Publisher);
            assert!(*quarantined);
            assert!(*quarantine_persisted);
            // Honest serving peer MUST NOT be penalized!
            assert!(telemetry.penalized_peers.is_empty());
            assert_eq!(telemetry.peer_faults, 0);
        }
        other => panic!("expected publisher EntryByteLengthMismatch, got {other:?}"),
    }

    // L3 was discarded pre-storage, uncommitted D/N2 were rolled back, and
    // zero edition objects remain in LocalStore!
    assert_eq!(store.usage_snapshot().live_object_bytes, 0);
    assert_eq!(store.usage_snapshot().durable_object_bytes, 0);
    assert!(!block_on_ready(oak.is_shard_durably_retained(s2_under_lie.shard_id())).unwrap());

    // Durable quarantine persists across Host restart on the same LocalStore
    // and rejects re-admission with ZERO peer fetches!
    let restarted_oak = make_host(
        "oak-restarted",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store),
    );
    let q_rec = block_on_ready(restarted_oak.shard_quarantine_record(s2_under_lie.shard_id()))
        .unwrap()
        .expect("quarantine record persisted durably");
    assert_eq!(q_rec.reason, ShardQuarantineReason::EntryByteLengthMismatch);

    let probe_src = RecordingFetchSource::new(peer("honest-cedar"));
    let re_err = block_on_ready(restarted_oak.admit_shard(
        s2_under_lie.shard_id(),
        &probe_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("quarantined ShardId must be rejected immediately");
    assert!(matches!(
        re_err,
        ShardAdmissionError::Quarantined { record, .. }
            if record.reason == ShardQuarantineReason::EntryByteLengthMismatch
    ));
    assert!(probe_src.fetched_objects().is_empty());

    // Over-reported remote length lie (manifest claims 4,000 B, actual L3 is 3,000 B)
    let store_over = Arc::new(MemoryLocalStore::unlimited());
    let over_host = make_host(
        "over-lie",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store_over),
    );
    let s2_over_lie = build_shard(
        ShardFormat::DRAFT_V1,
        [
            entry(fixture.d.cid(), 1_000),
            entry(fixture.n2.cid(), 400),
            entry(fixture.l3.cid(), 4_000), // LIE: actual is 3,000!
        ],
        [fixture.n2.cid().clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut over_src = RecordingFetchSource::new(peer("honest-cedar"));
    over_src.add_built_shard(&s2_over_lie);
    for (cid, raw) in &fixture.objects {
        over_src.objects.insert(cid.clone(), raw.clone());
    }
    let over_err = block_on_ready(over_host.admit_shard(
        s2_over_lie.shard_id(),
        &over_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("over-reported length lie must quarantine");
    assert!(over_err.is_quarantined());
    assert!(over_err.telemetry().unwrap().penalized_peers.is_empty());
    assert_eq!(store_over.usage_snapshot().live_object_bytes, 0);

    // Also verify local-dedup Stage 2c length contradiction: pre-store intact
    // D (1,000 B), then present a manifest claiming D is 999 B -> quarantined
    // immediately in Stage 2c with ZERO object fetches!
    let store_local = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(store_local.put_object(fixture.d.cid(), Arc::from(fixture.d.raw_bytes())))
        .unwrap();
    block_on_ready(store_local.flush()).unwrap();
    let local_host = make_host("local-lie", Vec::new(), transport, clock, store_local);

    let s2_local_lie = build_shard(
        ShardFormat::DRAFT_V1,
        [
            entry(fixture.d.cid(), 999), // contradicts intact local D!
            entry(fixture.n2.cid(), 400),
            entry(fixture.l3.cid(), 3_000),
        ],
        [fixture.n2.cid().clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut local_src = RecordingFetchSource::new(peer("honest-cedar"));
    local_src.add_built_shard(&s2_local_lie);
    let local_err = block_on_ready(local_host.admit_shard(
        s2_local_lie.shard_id(),
        &local_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("local intact object length contradiction must quarantine");
    assert!(local_err.is_quarantined());
    assert!(local_src.fetched_objects().is_empty());
    assert!(local_err.telemetry().unwrap().penalized_peers.is_empty());
}

// ---------------------------------------------------------------------------
// 6. Omitted children, UnknownChildren (no quarantine), & host acceptance caps
// ---------------------------------------------------------------------------

#[test]
fn omitted_children_quarantines_while_unknown_children_and_acceptance_caps_never_quarantine() {
    let fixture = OakCedarFixture::build();
    let bounds = ShardBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;

    let store = Arc::new(MemoryLocalStore::unlimited());
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    // A. ADR 0014 walkthrough S2_bad: manifest omits required child L3 of N2!
    let s2_bad = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(fixture.d.cid(), 1_000), entry(fixture.n2.cid(), 400)],
        [fixture.n2.cid().clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut bad_src = RecordingFetchSource::new(peer("honest-cedar"));
    bad_src.add_built_shard(&s2_bad);
    for (cid, raw) in &fixture.objects {
        bad_src.objects.insert(cid.clone(), raw.clone());
    }

    let bad_err =
        block_on_ready(oak.admit_shard(s2_bad.shard_id(), &bad_src, &ShardAdmissionOptions::new()))
            .expect_err("S2_bad omitting L3 must fail structural audit");
    match &bad_err {
        ShardAdmissionError::Verification {
            source,
            quarantined,
            quarantine_persisted,
            telemetry,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardVerificationError::OmittedChild { parent, child }
                    if parent == fixture.n2.cid() && child == fixture.l3.cid()
            ));
            assert!(*quarantined);
            assert!(*quarantine_persisted);
            assert!(telemetry.penalized_peers.is_empty());
        }
        other => panic!("expected OmittedChild publisher fault, got {other:?}"),
    }
    assert!(block_on_ready(oak.is_shard_quarantined(s2_bad.shard_id())).unwrap());
    assert!(!block_on_ready(oak.is_shard_durably_retained(s2_bad.shard_id())).unwrap());
    assert_eq!(store.usage_snapshot().live_object_bytes, 0);

    // B. Malformed ObjectEnvelope (post-CID writer fault) -> quarantined, peer unpenalized.
    let (mal_cid, mal_raw) = encode_malformed_envelope_object(fixture.d.cid());
    let mal_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(&mal_cid, mal_raw.len() as u64)],
        [mal_cid.clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut mal_src = RecordingFetchSource::new(peer("honest-cedar"));
    mal_src.add_built_shard(&mal_shard);
    mal_src.objects.insert(mal_cid, Bytes::from(mal_raw));

    let mal_err = block_on_ready(oak.admit_shard(
        mal_shard.shard_id(),
        &mal_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("malformed object envelope must quarantine");
    assert!(mal_err.is_quarantined());
    assert!(mal_err.telemetry().unwrap().penalized_peers.is_empty());
    assert_eq!(store.usage_snapshot().live_object_bytes, 0);

    // C. UnknownChildren (unfamiliar envelope_version 0x7E) -> NEVER
    //    quarantined, NEVER claimed structurally complete or durably retained,
    //    honest peer unpenalized, uncommitted writes cleaned up!
    let (unk_cid, unk_raw) = encode_unknown_envelope_object(b"future-v2-envelope-bytes");
    let unk_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(&unk_cid, unk_raw.len() as u64)],
        [unk_cid.clone()],
        [],
        &bounds,
        policy,
    )
    .unwrap();
    let mut unk_src = RecordingFetchSource::new(peer("honest-cedar"));
    unk_src.add_built_shard(&unk_shard);
    unk_src
        .objects
        .insert(unk_cid.clone(), Bytes::from(unk_raw));

    let unk_err = block_on_ready(oak.admit_shard(
        unk_shard.shard_id(),
        &unk_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("UnknownChildren must not claim structural completeness");
    match &unk_err {
        ShardAdmissionError::UnknownChildren {
            at,
            report,
            telemetry,
            ..
        } => {
            assert_eq!(at, &unk_cid);
            assert!(report.inventory.is_complete());
            assert!(!report.is_structurally_complete());
            assert_eq!(
                unk_err.fault_attribution(),
                ShardVerificationFault::PolicyGap
            );
            assert!(telemetry.penalized_peers.is_empty());
        }
        other => panic!("expected UnknownChildren, got {other:?}"),
    }
    assert!(!unk_err.is_quarantined());
    assert!(!block_on_ready(oak.is_shard_quarantined(unk_shard.shard_id())).unwrap());
    assert!(!block_on_ready(oak.is_shard_durably_retained(unk_shard.shard_id())).unwrap());
    assert_eq!(store.usage_snapshot().live_object_bytes, 0);

    // D. Host-local per-shard acceptance cap decline -> NEVER quarantined,
    //    honest peer unpenalized.
    let cap_src = fixture.fetch_source("honest-cedar");
    let cap_err = block_on_ready(
        oak.admit_shard(
            fixture.s1.shard_id(),
            &cap_src,
            &ShardAdmissionOptions::new()
                .with_acceptance_caps(ShardAcceptanceCaps::unlimited().with_max_total_bytes(4_000)),
        ),
    )
    .expect_err("local acceptance cap must decline S1");
    assert!(matches!(
        cap_err,
        ShardAdmissionError::AcceptanceCapExceeded {
            kind: ShardAcceptanceCapKind::TotalBytes,
            actual: 5_900,
            limit: 4_000,
            ..
        }
    ));
    assert!(!cap_err.is_quarantined());
    assert!(!block_on_ready(oak.is_shard_quarantined(fixture.s1.shard_id())).unwrap());
    assert!(cap_src.fetched_objects().is_empty());

    // E. Post-CID manifest page DescriptorVersionMismatch -> Publisher fault,
    //    permanently quarantined, honest peer unpenalized!
    let mut bad_ver_page = fixture
        .s2
        .manifest()
        .pages()
        .get(fixture.s2.descriptor().manifest_root())
        .unwrap()
        .clone();
    // Header is SHARD_DOMAIN_MAGIC (9) || descriptor_version (1) || record_kind (1)
    bad_ver_page[9] = 0x42; // unfamiliar version != descriptor's 0x81
    let bad_page_cid = Cid::from_draft_sha256(&bad_ver_page);
    let bad_ver_desc = ShardDescriptor::new_with_policy(
        ShardDescriptorVersion::DRAFT_V1,
        bad_page_cid.clone(),
        vec![fixture.n2.cid().clone()],
        vec![],
        ShardTotals {
            total_objects: 3,
            total_bytes: 4_400,
        },
        &bounds,
        policy,
    )
    .unwrap();
    let bad_ver_desc_bytes = encode_shard_descriptor(&bad_ver_desc, &bounds, policy).unwrap();
    let bad_ver_shard_id = ShardId::from_draft_sha256(&bad_ver_desc_bytes);

    let mut bad_ver_src = RecordingFetchSource::new(peer("honest-cedar"));
    bad_ver_src
        .descriptors
        .insert(bad_ver_shard_id.clone(), Bytes::from(bad_ver_desc_bytes));
    bad_ver_src
        .manifest_pages
        .insert(bad_page_cid, Bytes::from(bad_ver_page));

    let bad_ver_err = block_on_ready(oak.admit_shard(
        &bad_ver_shard_id,
        &bad_ver_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("manifest page version mismatch must quarantine as publisher fault");
    assert!(bad_ver_err.is_quarantined());
    assert_eq!(
        bad_ver_err.fault_attribution(),
        ShardVerificationFault::Publisher
    );
    assert!(bad_ver_err.telemetry().unwrap().penalized_peers.is_empty());
}

// ---------------------------------------------------------------------------
// 7. Crash / failure before flush() leaves zero false durable retention claims
// ---------------------------------------------------------------------------

type FlushHook = Box<dyn FnMut(&MemoryLocalStore) -> Result<(), LocalStoreError> + Send>;

struct FlushHookStore {
    inner: Arc<MemoryLocalStore>,
    on_flush: Mutex<Option<FlushHook>>,
}

impl FlushHookStore {
    fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            on_flush: Mutex::new(None),
        }
    }

    fn set_flush_hook<F>(&self, hook: F)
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

#[test]
fn crash_and_flush_failure_leave_zero_false_durable_retention_claims() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // A. Injected flush() I/O failure rolls back cleanly and leaves zero
    //    durable retention claims.
    let raw_store_a = Arc::new(MemoryLocalStore::unlimited());
    let hooked_a = Arc::new(FlushHookStore::new(Arc::clone(&raw_store_a)));
    hooked_a.set_flush_hook(|s| {
        // Confirm volatile writes actually existed before flush failed.
        assert!(s.usage_snapshot().has_unflushed_changes);
        Err(LocalStoreError::Io("simulated disk flush failure".into()))
    });
    let oak_a = make_host(
        "oak-a",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&hooked_a),
    );
    let src_a = fixture.fetch_source("cedar");
    let flush_err = block_on_ready(oak_a.admit_shard(
        fixture.s1.shard_id(),
        &src_a,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("flush failure must abort admission");
    assert!(matches!(
        flush_err,
        ShardAdmissionError::LocalStore {
            source: LocalStoreError::Io(_),
            ..
        }
    ));
    assert!(!block_on_ready(oak_a.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(block_on_ready(oak_a.retained_shards()).unwrap().is_empty());
    assert_eq!(raw_store_a.usage_snapshot().live_bytes(), 0);
    assert_eq!(raw_store_a.usage_snapshot().durable_bytes(), 0);

    // B. Abrupt crash right before flush() (discarding all volatile writes
    //    without even running rollback) -> restarted Host sees ZERO durable
    //    retention claims!
    let raw_store_b = Arc::new(MemoryLocalStore::unlimited());
    let hooked_b = Arc::new(FlushHookStore::new(Arc::clone(&raw_store_b)));
    hooked_b.set_flush_hook(|s| {
        // Abrupt power loss right before flush commits!
        s.simulate_crash();
        Err(LocalStoreError::Io("power lost before fsync".into()))
    });
    let oak_b = make_host(
        "oak-b",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&hooked_b),
    );
    let src_b = fixture.fetch_source("cedar");
    let _ = block_on_ready(oak_b.admit_shard(
        fixture.s1.shard_id(),
        &src_b,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("crash before flush must fail admission");

    let restarted_b = make_host(
        "oak-b-restarted",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&raw_store_b),
    );
    assert!(!block_on_ready(restarted_b.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert_eq!(
        block_on_ready(
            restarted_b
                .verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new(),)
        )
        .unwrap(),
        ShardRetentionStatus::NotRetained
    );
    assert!(
        block_on_ready(restarted_b.retained_shards())
            .unwrap()
            .is_empty()
    );
    assert_eq!(raw_store_b.usage_snapshot().durable_bytes(), 0);

    // C. Unflushed volatile retention state on disk (before flush()) must
    //    NEVER be reported as durably retained!
    let raw_store_c = Arc::new(MemoryLocalStore::unlimited());
    let oak_c = make_host(
        "oak-c",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&raw_store_c),
    );
    for o in [
        &fixture.r1,
        &fixture.n1,
        &fixture.l1,
        &fixture.l2,
        &fixture.d,
    ] {
        block_on_ready(raw_store_c.put_object(o.cid(), Arc::from(o.raw_bytes()))).unwrap();
    }
    block_on_ready(raw_store_c.put_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
        Arc::from(fixture.s1.descriptor_bytes()),
    ))
    .unwrap();
    for (page_cid, raw) in fixture.s1.manifest().pages() {
        block_on_ready(raw_store_c.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
            Arc::from(raw.as_slice()),
        ))
        .unwrap();
    }
    block_on_ready(
        raw_store_c.put_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
            Arc::from(
                RetainedShardRecord::new(RetainedShardKind::WholeShard)
                    .encode()
                    .as_slice(),
            ),
        ),
    )
    .unwrap();

    // Still unflushed! Must report NOT durably retained!
    assert!(!block_on_ready(oak_c.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    let status_pre_flush = block_on_ready(
        oak_c.verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new()),
    )
    .unwrap();
    assert!(!status_pre_flush.is_durable_complete_replica());

    // After flush(), becomes durably retained!
    block_on_ready(raw_store_c.flush()).unwrap();
    assert!(block_on_ready(oak_c.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
}

// ---------------------------------------------------------------------------
// 8. Shared-object-safe release: overlap, pins, cache reservations, boundaries
// ---------------------------------------------------------------------------

#[test]
fn shared_object_safe_release_preserves_overlap_pins_cache_reservations_and_boundaries() {
    let fixture = OakCedarFixture::build();
    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let meta_s2 = expected_new_shard_metadata_bytes(&fixture.s2);

    let store = Arc::new(MemoryLocalStore::unlimited());
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));

    let src = fixture.fetch_source("cedar");
    block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();
    block_on_ready(oak.admit_shard(fixture.s2.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();

    // Pin L1 independently AND hold a CacheReservationGuard on L2.
    block_on_ready(store.pin_object(fixture.l1.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();
    let cache_guard = oak
        .reserve_cached_object(fixture.l2.cid().clone())
        .expect("cache reservation succeeds");

    // Release S1 while S2 is retained, L1 is pinned, and L2 has a cache guard:
    // - D preserved (owned by surviving S2)
    // - L1 preserved (independent pin)
    // - L2 preserved (active CacheReservationGuard)
    // - R1 (500 B) and N1 (400 B) reclaimed (900 B total)!
    // - S1's descriptor, M1 manifest page, and retention metadata reclaimed!
    let rel_s1 = block_on_ready(oak.release_shard(fixture.s1.shard_id())).unwrap();
    assert_eq!(rel_s1.released_shards, vec![fixture.s1.shard_id().clone()]);
    assert_eq!(
        rel_s1
            .deleted_objects
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([fixture.r1.cid().clone(), fixture.n1.cid().clone()])
    );
    assert_eq!(
        rel_s1
            .preserved_objects
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            fixture.d.cid().clone(),
            fixture.l1.cid().clone(),
            fixture.l2.cid().clone(),
        ])
    );
    assert_eq!(rel_s1.reclaimed_object_bytes, 900);
    assert_eq!(rel_s1.reclaimed_metadata_bytes, meta_s1);
    assert!(rel_s1.flushed);
    assert!(!block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
    assert!(block_on_ready(store.get_object(fixture.d.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l1.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l2.cid())).is_ok());

    // Drop cache guard, re-admit S1, unpin L1, and pin N1 (ancestor of D, L1, L2).
    drop(cache_guard);
    block_on_ready(store.unpin_object(fixture.l1.cid())).unwrap();
    block_on_ready(store.pin_object(fixture.n1.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();

    block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();

    // Release BOTH S1 and S2 together while N1 is independently pinned:
    // Visible-link walk from pinned N1 protects {N1, D, L1, L2}, while
    // {R1, N2, L3} (3,900 B) and both shards' metadata are reclaimed!
    let rel_both = block_on_ready(oak.release_shards(
        &[fixture.s1.shard_id().clone(), fixture.s2.shard_id().clone()],
        &ShardReleaseOptions::new(),
    ))
    .unwrap();
    assert_eq!(
        rel_both
            .deleted_objects
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            fixture.r1.cid().clone(),
            fixture.n2.cid().clone(),
            fixture.l3.cid().clone(),
        ])
    );
    assert_eq!(rel_both.reclaimed_object_bytes, 3_900);
    assert_eq!(rel_both.reclaimed_metadata_bytes, meta_s1 + meta_s2);
    assert!(block_on_ready(store.get_object(fixture.n1.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.d.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l1.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l2.cid())).is_ok());

    // Stop-boundary safety: retain ONLY S1 while unpinned boundary object N2
    // and its child L3 sit in LocalStore — releasing S1 must NEVER touch N2 or L3!
    block_on_ready(store.unpin_object(fixture.n1.cid())).unwrap();
    block_on_ready(store.put_object(fixture.n2.cid(), Arc::from(fixture.n2.raw_bytes()))).unwrap();
    block_on_ready(store.put_object(fixture.l3.cid(), Arc::from(fixture.l3.raw_bytes()))).unwrap();
    block_on_ready(store.flush()).unwrap();

    block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();
    let rel_boundary = block_on_ready(oak.release_shard(fixture.s1.shard_id())).unwrap();
    assert_eq!(rel_boundary.reclaimed_object_bytes, 5_900);
    assert!(block_on_ready(store.get_object(fixture.n2.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l3.cid())).is_ok());

    // Bidirectional GC contract with Host::retire_root:
    // Retain S2 AND pin R1 (plus store all S1 objects), then retire_root(R1) ->
    // MUST preserve {N2, D, L3} owned by retained S2 while deleting {R1, N1, L1, L2}!
    block_on_ready(oak.admit_shard(fixture.s2.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();
    for o in [&fixture.r1, &fixture.n1, &fixture.l1, &fixture.l2] {
        block_on_ready(store.put_object(o.cid(), Arc::from(o.raw_bytes()))).unwrap();
    }
    block_on_ready(store.pin_object(fixture.r1.cid())).unwrap();
    block_on_ready(store.flush()).unwrap();

    let retired =
        block_on_ready(oak.retire_root(fixture.r1.cid(), &RetireOptions::collect_unreferenced()))
            .unwrap();
    assert_eq!(
        retired
            .deleted_cids
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            fixture.r1.cid().clone(),
            fixture.n1.cid().clone(),
            fixture.l1.cid().clone(),
            fixture.l2.cid().clone(),
        ])
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());
    assert!(block_on_ready(store.get_object(fixture.d.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.n2.cid())).is_ok());
    assert!(block_on_ready(store.get_object(fixture.l3.cid())).is_ok());

    // Fail-closed release when a surviving pin has an unfamiliar envelope
    // version (UnknownRetainedChildren): must refuse deletion without
    // corrupting S2!
    let (unk_cid, unk_raw) = encode_unknown_envelope_object(b"opaque-future-pin");
    block_on_ready(store.put_object(&unk_cid, Arc::from(unk_raw))).unwrap();
    block_on_ready(store.pin_object(&unk_cid)).unwrap();
    block_on_ready(store.flush()).unwrap();

    let fail_closed = block_on_ready(oak.release_shard(fixture.s2.shard_id()))
        .expect_err("unknown-envelope surviving pin must fail release closed");
    assert!(matches!(
        fail_closed,
        ShardReleaseError::UnknownRetainedChildren { at, .. } if at == unk_cid
    ));
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s2.shard_id())).unwrap());

    // Unpin unknown object, then clean final release of S2 reclaims all bytes!
    block_on_ready(store.unpin_object(&unk_cid)).unwrap();
    block_on_ready(store.delete_object(&unk_cid)).unwrap();
    block_on_ready(store.flush()).unwrap();
    let final_rel = block_on_ready(oak.release_shard(fixture.s2.shard_id())).unwrap();
    assert_eq!(final_rel.reclaimed_object_bytes, 4_400);
    assert_eq!(final_rel.reclaimed_metadata_bytes, meta_s2);
    assert_eq!(store.usage_snapshot().durable_bytes(), 0);
}

// ---------------------------------------------------------------------------
// 9. Multi-page Merkle manifest (> 32 objects) over live OP_GET_OBJECT peer
// ---------------------------------------------------------------------------

#[test]
fn multipage_manifest_admission_and_release_over_peer_transport() {
    // 34 leaf objects + 1 root object = 35 objects (> DRAFT_V1_LEAF_CAPACITY = 32),
    // forcing a depth-1 canonical Merkle manifest (1 internal root + 2 leaves = 3 pages).
    let mut leaves = Vec::with_capacity(34);
    for i in 0u8..34 {
        leaves.push(encode_exact_len_object(&[], 200, i.wrapping_add(1)));
    }
    let leaf_cids: Vec<Cid> = leaves.iter().map(|o| o.cid().clone()).collect();
    let root = encode_exact_len_object(&leaf_cids, 1_500, 0xFE);

    let mut all_objs = leaves;
    all_objs.push(root.clone());

    let built = build_shard(
        ShardFormat::DRAFT_V1,
        all_objs
            .iter()
            .map(|o| entry(o.cid(), o.raw_bytes().len() as u64)),
        [root.cid().clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("35-object multi-page shard builds");
    assert_eq!(built.manifest().depth(), 1);
    assert_eq!(built.manifest().pages().len(), 3);

    let expected_obj_bytes = 34 * 200 + 1_500;
    let expected_meta_bytes = expected_new_shard_metadata_bytes(&built);

    // Host Cedar stores all 35 objects durably and serves OP_GET_OBJECT over
    // LoopbackPeerTransport.
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let cedar_store = Arc::new(MemoryLocalStore::unlimited());
    for o in &all_objs {
        block_on_ready(cedar_store.put_object(o.cid(), Arc::from(o.raw_bytes()))).unwrap();
    }
    block_on_ready(cedar_store.flush()).unwrap();
    let cedar = make_host(
        "cedar",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        cedar_store,
    );
    transport.register_peer(peer("cedar"), cedar.peer_handler());

    // Host Oak has exact budget for the 35 objects + descriptor + 3 manifest
    // pages + retention metadata.
    let oak_store = Arc::new(MemoryLocalStore::new(
        expected_obj_bytes + expected_meta_bytes,
    ));
    let oak = make_host(
        "oak",
        vec![peer("cedar")],
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&oak_store),
    );

    let descriptors = BTreeMap::from([(
        built.shard_id().clone(),
        Bytes::copy_from_slice(built.descriptor_bytes()),
    )]);
    let manifest_pages = built
        .manifest()
        .pages()
        .iter()
        .map(|(cid, raw)| (cid.clone(), Bytes::copy_from_slice(raw)))
        .collect();
    let peer_source = oak.peer_object_fetch_source(descriptors, manifest_pages);

    let outcome = block_on_ready(oak.admit_shard(
        built.shard_id(),
        &peer_source,
        &ShardAdmissionOptions::new(),
    ))
    .expect("multi-page shard admits cleanly over live OP_GET_OBJECT peer transport");

    assert_eq!(outcome.reserved_missing_object_bytes, expected_obj_bytes);
    assert_eq!(outcome.reserved_metadata_bytes, expected_meta_bytes);
    assert_eq!(outcome.accepted_object_delta_bytes, expected_obj_bytes);
    assert_eq!(outcome.accepted_metadata_delta_bytes, expected_meta_bytes);
    assert_eq!(outcome.fetched_missing_objects.len(), 35);
    assert_eq!(
        oak_store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(built.shard_id())).unwrap());

    // Release reclaims all 35 objects, all 3 manifest pages, descriptor, and
    // retention record cleanly!
    let released = block_on_ready(oak.release_shard(built.shard_id())).unwrap();
    assert_eq!(released.deleted_objects.len(), 35);
    assert_eq!(released.deleted_manifest_pages.len(), 3);
    assert_eq!(released.reclaimed_object_bytes, expected_obj_bytes);
    assert_eq!(released.reclaimed_metadata_bytes, expected_meta_bytes);
    assert_eq!(oak_store.usage_snapshot().durable_bytes(), 0);
}

// ---------------------------------------------------------------------------
// 10. Quarantine persistence at 100% capacity never breaches budget/pins,
//     and DurableOnly policy rejects draft shards without quarantine
// ---------------------------------------------------------------------------

#[test]
fn quarantine_at_full_capacity_preserves_budget_and_policy_gap_never_quarantines() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // A. Host at 0 bytes free budget (100% pinned!) still enforces in-memory
    //    quarantine on a publisher fault without breaching budget or evicting pins.
    let pinned_leaf = encode_exact_len_object(&[], 500, 0x55);
    let exact_full = 500 + collective_storage::pin_record_bytes(pinned_leaf.cid());
    let full_store = Arc::new(MemoryLocalStore::new(exact_full));
    block_on_ready(full_store.put_object(pinned_leaf.cid(), Arc::from(pinned_leaf.raw_bytes())))
        .unwrap();
    block_on_ready(full_store.pin_object(pinned_leaf.cid())).unwrap();
    block_on_ready(full_store.flush()).unwrap();

    let full_host = make_host(
        "full",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&full_store),
    );

    // Malformed post-CID descriptor bytes (wrong record kind: leaf page as descriptor).
    let leaf_raw = fixture
        .s2
        .manifest()
        .pages()
        .get(fixture.s2.descriptor().manifest_root())
        .unwrap()
        .clone();
    let bogus_shard_id = ShardId::from_draft_sha256(&leaf_raw);
    let mut bogus_src = RecordingFetchSource::new(peer("honest-cedar"));
    bogus_src
        .descriptors
        .insert(bogus_shard_id.clone(), Bytes::from(leaf_raw));

    let err = block_on_ready(full_host.admit_shard(
        &bogus_shard_id,
        &bogus_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("wrong record kind descriptor must fail as publisher fault");

    match &err {
        ShardAdmissionError::Verification {
            source,
            quarantined,
            quarantine_persisted,
            quarantine_persist_error,
            telemetry,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardVerificationError::Shard(ShardError::UnexpectedRecordKind {
                    actual: ShardRecordKind::ManifestLeafPage,
                    ..
                })
            ));
            assert!(*quarantined);
            assert!(!*quarantine_persisted);
            assert!(matches!(
                quarantine_persist_error.as_deref(),
                Some(LocalStoreError::CapacityExceeded { .. })
            ));
            assert!(telemetry.penalized_peers.is_empty());
        }
        other => panic!("expected quarantined Verification error, got {other:?}"),
    }
    // Budget was NEVER breached and pinned object was NEVER evicted, yet
    // in-memory quarantine still blocks immediate re-admission!
    assert!(full_store.usage_snapshot().is_within_budget());
    assert!(block_on_ready(full_store.is_pinned(pinned_leaf.cid())).unwrap());
    assert!(block_on_ready(full_host.is_shard_quarantined(&bogus_shard_id)).unwrap());
    assert!(
        block_on_ready(full_store.get_metadata(
            &SHARD_QUARANTINE_NAMESPACE,
            bogus_shard_id.as_canonical_bytes(),
        ))
        .unwrap()
        .is_none()
    );

    // B. Non-entry unverifiable CID (foreign hash algorithm) -> PolicyGap,
    //    never quarantined, never claimed durably retained!
    let foreign_cid = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x44),
        &[7u8; 32],
    )
    .unwrap();
    let foreign_shard = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(fixture.d.cid(), 1_000), entry(&foreign_cid, 256)],
        [fixture.d.cid().clone()],
        [],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let store_pol = Arc::new(MemoryLocalStore::unlimited());
    let host_pol = make_host(
        "pol",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store_pol),
    );
    let mut pol_src = RecordingFetchSource::new(peer("honest-cedar"));
    pol_src.add_built_shard(&foreign_shard);
    let pol_err = block_on_ready(host_pol.admit_shard(
        foreign_shard.shard_id(),
        &pol_src,
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("unverifiable non-entry owned CID must stop admission");
    assert!(matches!(
        pol_err,
        ShardAdmissionError::UnverifiableOwnedObjects { ref cids, .. }
            if cids == &vec![foreign_cid]
    ));
    assert_eq!(
        pol_err.fault_attribution(),
        ShardVerificationFault::PolicyGap
    );
    assert!(!pol_err.is_quarantined());
    assert!(!block_on_ready(host_pol.is_shard_quarantined(foreign_shard.shard_id())).unwrap());

    // C. DurableOnly host rejects draft ShardId immediately as PolicyGap without
    //    dialing peers or quarantining.
    let durable_cfg = HostConfig::new(peer("durable-host")).with_policy(FormatPolicy::DurableOnly);
    let durable_rng: Arc<dyn RngSource> = Arc::new(ChaCha20RngSource::for_host_bytes(7, b"dur"));
    let durable_host = Host::new(
        durable_cfg,
        HostCapabilities::new(
            clock as Arc<dyn Clock>,
            durable_rng,
            TaskGroup::new(Arc::new(TestSpawner) as Arc<dyn TaskSpawner>),
            transport as Arc<dyn PeerTransport>,
            Arc::new(store_pol),
        ),
    );
    let dur_err = block_on_ready(durable_host.admit_shard(
        fixture.s1.shard_id(),
        &fixture.fetch_source("cedar"),
        &ShardAdmissionOptions::new(),
    ))
    .expect_err("DurableOnly must reject draft ShardId");
    assert_eq!(
        dur_err.fault_attribution(),
        ShardVerificationFault::PolicyGap
    );
    assert!(!dur_err.is_quarantined());
}

// ---------------------------------------------------------------------------
// 11. Peer-review regressions: durability, write-permit rollback, whole-batch
//     wire caps, reservation-safe quarantine, cache-guard races, pin errors,
//     oversized local length contradictions, and exact-capacity metadata repair
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct StoreOpGate {
    released: Arc<Mutex<bool>>,
    paused: Arc<Mutex<bool>>,
    result_err: Arc<Mutex<Option<LocalStoreError>>>,
}

impl StoreOpGate {
    fn new(err: Option<LocalStoreError>) -> Self {
        Self {
            released: Arc::new(Mutex::new(false)),
            paused: Arc::new(Mutex::new(false)),
            result_err: Arc::new(Mutex::new(err)),
        }
    }

    fn is_paused(&self) -> bool {
        *self.paused.lock().unwrap()
    }

    fn release(&self) {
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

struct GatedLocalStore {
    inner: Arc<MemoryLocalStore>,
    flush_gates: Mutex<VecDeque<StoreOpGate>>,
    pinned_cids_gates: Mutex<VecDeque<StoreOpGate>>,
    get_object_gates: Mutex<BTreeMap<Cid, StoreOpGate>>,
    delete_object_gates: Mutex<BTreeMap<Cid, StoreOpGate>>,
    pinned_cids_errors: Mutex<VecDeque<LocalStoreError>>,
}

impl GatedLocalStore {
    fn new(inner: Arc<MemoryLocalStore>) -> Self {
        Self {
            inner,
            flush_gates: Mutex::new(VecDeque::new()),
            pinned_cids_gates: Mutex::new(VecDeque::new()),
            get_object_gates: Mutex::new(BTreeMap::new()),
            delete_object_gates: Mutex::new(BTreeMap::new()),
            pinned_cids_errors: Mutex::new(VecDeque::new()),
        }
    }

    fn push_flush_gate(&self, gate: StoreOpGate) {
        self.flush_gates.lock().unwrap().push_back(gate);
    }

    fn push_pinned_cids_gate(&self, gate: StoreOpGate) {
        self.pinned_cids_gates.lock().unwrap().push_back(gate);
    }

    fn set_get_object_gate(&self, cid: Cid, gate: StoreOpGate) {
        self.get_object_gates.lock().unwrap().insert(cid, gate);
    }

    fn set_delete_object_gate(&self, cid: Cid, gate: StoreOpGate) {
        self.delete_object_gates.lock().unwrap().insert(cid, gate);
    }

    fn push_pinned_cids_error(&self, err: LocalStoreError) {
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

#[test]
fn unflushed_metadata_over_flushed_objects_is_not_durable_and_inspection_serializes() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // A. Flush ALL owned objects of S1 first, then write ONLY S1's shard
    //    metadata without flushing, and inspect via a brand-new Host instance.
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    for obj in [
        &fixture.r1,
        &fixture.n1,
        &fixture.d,
        &fixture.l1,
        &fixture.l2,
    ] {
        block_on_ready(raw_store.put_object(obj.cid(), Arc::from(obj.raw_bytes()))).unwrap();
    }
    block_on_ready(raw_store.flush()).unwrap();

    // Write descriptor, manifest page(s), and retention record WITHOUT flush.
    block_on_ready(raw_store.put_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
        Arc::from(fixture.s1.descriptor_bytes()),
    ))
    .unwrap();
    for (page_cid, raw) in fixture.s1.manifest().pages() {
        block_on_ready(raw_store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
            Arc::from(raw.as_slice()),
        ))
        .unwrap();
    }
    block_on_ready(
        raw_store.put_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
            Arc::from(
                RetainedShardRecord::new(RetainedShardKind::WholeShard)
                    .encode()
                    .as_slice(),
            ),
        ),
    )
    .unwrap();

    let fresh_host = make_host(
        "oak-fresh",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&raw_store),
    );
    assert!(
        !block_on_ready(fresh_host.is_shard_durably_retained(fixture.s1.shard_id())).unwrap(),
        "flushed objects with unflushed metadata must NEVER report durable retention"
    );
    assert_eq!(
        block_on_ready(
            fresh_host.verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new())
        )
        .unwrap(),
        ShardRetentionStatus::Unflushed
    );
    assert!(
        block_on_ready(fresh_host.retained_shards())
            .unwrap()
            .is_empty()
    );

    // Pre-flush crash loses the metadata claim completely.
    raw_store.simulate_crash();
    let crashed_host = make_host(
        "oak-crashed",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&raw_store),
    );
    assert_eq!(
        block_on_ready(
            crashed_host
                .verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new())
        )
        .unwrap(),
        ShardRetentionStatus::NotRetained
    );
    assert!(
        !block_on_ready(crashed_host.is_shard_durably_retained(fixture.s1.shard_id())).unwrap()
    );

    // Re-writing metadata and flushing makes the shard durably retained.
    block_on_ready(raw_store.put_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
        Arc::from(fixture.s1.descriptor_bytes()),
    ))
    .unwrap();
    for (page_cid, raw) in fixture.s1.manifest().pages() {
        block_on_ready(raw_store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
            Arc::from(raw.as_slice()),
        ))
        .unwrap();
    }
    block_on_ready(
        raw_store.put_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
            Arc::from(
                RetainedShardRecord::new(RetainedShardKind::WholeShard)
                    .encode()
                    .as_slice(),
            ),
        ),
    )
    .unwrap();
    block_on_ready(raw_store.flush()).unwrap();
    assert!(block_on_ready(crashed_host.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
    assert_eq!(
        block_on_ready(crashed_host.retained_shards()).unwrap(),
        BTreeSet::from([fixture.s1.shard_id().clone()])
    );

    // B. Inspection must serialize against locked admission writes/flush.
    let raw_store_b = Arc::new(MemoryLocalStore::unlimited());
    let gated_b = Arc::new(GatedLocalStore::new(Arc::clone(&raw_store_b)));
    let flush_gate = StoreOpGate::new(None);
    gated_b.push_flush_gate(flush_gate.clone());
    let oak_b = make_host(
        "oak-serial",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&gated_b),
    );
    let src_b = fixture.fetch_source("cedar");
    let opts = ShardAdmissionOptions::new();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut admit_fut = pin!(oak_b.admit_shard(fixture.s1.shard_id(), &src_b, &opts));
    assert!(admit_fut.as_mut().poll(&mut cx).is_pending());
    assert!(flush_gate.is_paused());

    let mut inspect_fut = pin!(oak_b.verify_retained_shard(fixture.s1.shard_id(), &opts));
    assert!(
        inspect_fut.as_mut().poll(&mut cx).is_pending(),
        "verify_retained_shard must wait on storage_write_gate instead of racing admission flush"
    );

    flush_gate.release();
    assert!(matches!(
        admit_fut.as_mut().poll(&mut cx),
        Poll::Ready(Ok(_))
    ));
    match inspect_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(status)) => assert!(status.is_durable_complete_replica()),
        other => panic!("expected durable Retained status after flush, got {other:?}"),
    }
}

#[test]
fn failed_admission_flush_keeps_write_permit_through_rollback_against_queued_flush() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    let gated_store = Arc::new(GatedLocalStore::new(Arc::clone(&raw_store)));
    let failing_flush_gate = StoreOpGate::new(Some(LocalStoreError::Io(
        "injected admission flush failure".into(),
    )));
    gated_store.push_flush_gate(failing_flush_gate.clone());

    let oak = make_host(
        "oak",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&gated_store),
    );
    let src = fixture.fetch_source("cedar");
    let opts = ShardAdmissionOptions::new();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // 1. Poll admission until paused inside Stage 4 flush() (retention record
    //    is live in MemoryLocalStore and storage_write_gate is held).
    let mut admit_fut = pin!(oak.admit_shard(fixture.s1.shard_id(), &src, &opts));
    assert!(admit_fut.as_mut().poll(&mut cx).is_pending());
    assert!(failing_flush_gate.is_paused());
    assert!(
        block_on_ready(raw_store.get_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
        ))
        .unwrap()
        .is_some()
    );

    // 2. Queue an independent writer on the FIFO storage_write_gate that will
    //    succeed in calling flush() as soon as it obtains the write permit.
    let mut queued_writer = pin!(oak.write_object(
        &[],
        b"independent-durable-write",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ));
    assert!(queued_writer.as_mut().poll(&mut cx).is_pending());

    // 3. Fail admission's flush(). Rollback MUST run BEFORE write_permit is
    //    released to `queued_writer`!
    failing_flush_gate.release();
    match admit_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Err(ShardAdmissionError::LocalStore {
            source: LocalStoreError::Io(_),
            ..
        })) => {}
        other => panic!("expected LocalStore Io error from failed flush, got {other:?}"),
    }

    // 4. Now the queued writer acquires the gate and flushes cleanly.
    let published = match queued_writer.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(obj)) => obj,
        other => panic!("expected queued writer flush to succeed, got {other:?}"),
    };

    // 5. Simulate an abrupt crash: the independent write MUST survive, while
    //    the failed shard admission MUST NOT be resurrected!
    raw_store.simulate_crash();
    let restarted = make_host(
        "oak-restarted",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&raw_store),
    );
    assert!(block_on_ready(raw_store.is_object_durable(published.object_ref.cid())).unwrap());
    assert!(
        !block_on_ready(restarted.is_shard_durably_retained(fixture.s1.shard_id())).unwrap(),
        "crash must never resurrect a shard whose admission returned an error"
    );
    assert_eq!(
        block_on_ready(
            restarted.verify_retained_shard(fixture.s1.shard_id(), &ShardAdmissionOptions::new())
        )
        .unwrap(),
        ShardRetentionStatus::NotRetained
    );
    assert!(
        block_on_ready(raw_store.get_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s1.shard_id().as_canonical_bytes(),
        ))
        .unwrap()
        .is_none()
    );
}

#[test]
fn rejected_batch_accounts_entire_received_batch_wire_bytes_before_breaking() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let s2_desc_len = fixture.s2.descriptor_bytes().len() as u64;
    let s2_manifest_len: u64 = fixture
        .s2
        .manifest()
        .pages()
        .values()
        .map(|p| p.len() as u64)
        .sum();

    // Small invalid first item (16 B) + large trailing payload (4,000 B) = 4,016 B.
    // Ceiling allows descriptor + manifest + 500 B: first item alone would fit,
    // but the full received batch pushes cumulative intake over max_total_wire_bytes.
    let wire_limit = s2_desc_len + s2_manifest_len + 500;
    let trailing_bytes = Bytes::from(vec![0xABu8; 4_000]);

    // Case A: small unsolicited first item + large trailing item.
    let store_a = Arc::new(MemoryLocalStore::unlimited());
    let oak_a = make_host(
        "oak-wire-a",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store_a),
    );
    let scripted_a = ScriptedFetchSource::new(fixture.fetch_source("honest-cedar"));
    scripted_a
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch {
            peer: Some(peer("flood-peer")),
            items: vec![
                FetchedShardObject {
                    cid: Cid::from_draft_sha256(b"unsolicited-small-item"),
                    raw_bytes: Bytes::from(vec![0x01u8; 16]),
                },
                FetchedShardObject {
                    cid: fixture.l3.cid().clone(),
                    raw_bytes: trailing_bytes.clone(),
                },
            ],
        }));
    // Even if a valid retry batch is queued behind it, admission MUST stop on
    // WireIntakeBudgetExceeded instead of retrying!
    scripted_a
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch {
            peer: Some(peer("honest-cedar")),
            items: vec![
                FetchedShardObject {
                    cid: fixture.d.cid().clone(),
                    raw_bytes: Bytes::copy_from_slice(fixture.d.raw_bytes()),
                },
                FetchedShardObject {
                    cid: fixture.l3.cid().clone(),
                    raw_bytes: Bytes::copy_from_slice(fixture.l3.raw_bytes()),
                },
                FetchedShardObject {
                    cid: fixture.n2.cid().clone(),
                    raw_bytes: Bytes::copy_from_slice(fixture.n2.raw_bytes()),
                },
            ],
        }));

    let opts = ShardAdmissionOptions::new()
        .with_intake_caps(ShardIntakeCaps::new().with_max_total_wire_bytes(wire_limit));
    let err_a = block_on_ready(oak_a.admit_shard(fixture.s2.shard_id(), &scripted_a, &opts))
        .expect_err("oversized rejected batch must trigger WireIntakeBudgetExceeded");
    match err_a {
        ShardAdmissionError::WireIntakeBudgetExceeded {
            received_bytes,
            limit_bytes,
            telemetry,
            ..
        } => {
            assert_eq!(limit_bytes, wire_limit);
            assert_eq!(received_bytes, s2_desc_len + s2_manifest_len + 4_016);
            assert_eq!(telemetry.object_wire_bytes, 4_016);
            assert_eq!(telemetry.total_retries, 0);
        }
        other => panic!("expected WireIntakeBudgetExceeded, got {other:?}"),
    }
    assert_eq!(store_a.usage_snapshot().live_bytes(), 0);

    // Case B: small corrupt first item + large trailing item.
    let store_b = Arc::new(MemoryLocalStore::unlimited());
    let oak_b = make_host(
        "oak-wire-b",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&store_b),
    );
    let scripted_b = ScriptedFetchSource::new(fixture.fetch_source("honest-cedar"));
    scripted_b
        .object_replies
        .lock()
        .unwrap()
        .push_back(ScriptedObjectReply::Batch(FetchedShardObjectBatch {
            peer: Some(peer("corrupt-peer")),
            items: vec![
                FetchedShardObject {
                    cid: fixture.d.cid().clone(),
                    raw_bytes: Bytes::from(vec![0xFFu8; 16]),
                },
                FetchedShardObject {
                    cid: fixture.l3.cid().clone(),
                    raw_bytes: trailing_bytes,
                },
            ],
        }));
    let err_b = block_on_ready(oak_b.admit_shard(fixture.s2.shard_id(), &scripted_b, &opts))
        .expect_err("corrupt first item with large trailing payload must exceed wire cap");
    assert!(matches!(
        err_b,
        ShardAdmissionError::WireIntakeBudgetExceeded {
            received_bytes,
            limit_bytes,
            ..
        } if received_bytes == s2_desc_len + s2_manifest_len + 4_016 && limit_bytes == wire_limit
    ));
}

#[test]
fn quarantine_persistence_respects_active_shard_reservation_and_persists_when_capacity_frees() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let exact_s1_budget = 5_900 + meta_s1;
    let store = Arc::new(MemoryLocalStore::new(exact_s1_budget));
    let oak = make_host(
        "oak",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store),
    );

    // 1. Start admission A (S1) reserving 100% of available budget, paused in
    //    Stage 3 fetch_objects.
    let gated_src_a = GatedFetchSource::new(fixture.fetch_source("cedar"));
    let opts = ShardAdmissionOptions::new();
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    let mut admit_a = pin!(oak.admit_shard(fixture.s1.shard_id(), &gated_src_a, &opts));
    assert!(admit_a.as_mut().poll(&mut cx).is_pending());
    assert!(gated_src_a.is_paused());
    assert_eq!(oak.active_shard_reserved_bytes(), exact_s1_budget);

    // 2. While A is paused holding its exact reservation, admission B fails
    //    Stage 1 descriptor verification (publisher fault).
    let leaf_raw = fixture
        .s2
        .manifest()
        .pages()
        .get(fixture.s2.descriptor().manifest_root())
        .unwrap()
        .clone();
    let bogus_shard_id = ShardId::from_draft_sha256(&leaf_raw);
    let mut bogus_src = RecordingFetchSource::new(peer("honest-cedar"));
    bogus_src
        .descriptors
        .insert(bogus_shard_id.clone(), Bytes::from(leaf_raw));

    let err_b = block_on_ready(oak.admit_shard(&bogus_shard_id, &bogus_src, &opts))
        .expect_err("malformed descriptor must fail as publisher fault");
    assert!(matches!(
        err_b,
        ShardAdmissionError::Verification {
            quarantined: true,
            quarantine_persisted: false,
            quarantine_persist_error: Some(ref err),
            ..
        } if matches!(err.as_ref(), LocalStoreError::CapacityExceeded { available_bytes: 0, .. })
    ));

    // Immediate in-memory quarantine is active, while A's reserved headroom is
    // untouched in LocalStore!
    assert!(block_on_ready(oak.is_shard_quarantined(&bogus_shard_id)).unwrap());
    assert_eq!(store.usage_snapshot().live_bytes(), 0);
    assert!(
        block_on_ready(store.get_metadata(
            &SHARD_QUARANTINE_NAMESPACE,
            bogus_shard_id.as_canonical_bytes(),
        ))
        .unwrap()
        .is_none()
    );

    // 3. Resume A: succeeds cleanly at 100% capacity with zero CapacityExceeded!
    gated_src_a.release();
    let outcome_a = match admit_a.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(out)) => out,
        other => panic!("expected reserved admission A to succeed, got {other:?}"),
    };
    assert_eq!(outcome_a.accepted_storage_delta_bytes, exact_s1_budget);
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );

    // Still at 100% capacity: flush_pending_quarantines defers cleanly.
    assert!(
        block_on_ready(oak.flush_pending_quarantines())
            .unwrap()
            .is_empty()
    );

    // 4. Release S1 to free capacity, then flush_pending_quarantines persists B
    //    durably so quarantine survives a simulated crash and host restart!
    block_on_ready(oak.release_shard(fixture.s1.shard_id())).unwrap();
    let persisted = block_on_ready(oak.flush_pending_quarantines()).unwrap();
    assert_eq!(persisted, vec![bogus_shard_id.clone()]);
    assert!(
        block_on_ready(store.is_metadata_durable(
            &SHARD_QUARANTINE_NAMESPACE,
            bogus_shard_id.as_canonical_bytes(),
        ))
        .unwrap()
    );

    store.simulate_crash();
    let restarted = make_host(
        "oak-restarted",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&store),
    );
    assert!(block_on_ready(restarted.is_shard_quarantined(&bogus_shard_id)).unwrap());
    assert!(matches!(
        block_on_ready(restarted.admit_shard(&bogus_shard_id, &bogus_src, &opts)),
        Err(ShardAdmissionError::Quarantined { .. })
    ));
}

#[test]
fn cache_reservation_guards_coordinate_with_release_retirement_and_rollback() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let src = fixture.fetch_source("cedar");
    let opts = ShardAdmissionOptions::new();

    // --- (a) release_shard ---
    let raw_rel = Arc::new(MemoryLocalStore::unlimited());
    let gated_rel = Arc::new(GatedLocalStore::new(Arc::clone(&raw_rel)));
    let oak_rel = make_host(
        "oak-rel",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&gated_rel),
    );
    block_on_ready(oak_rel.admit_shard(fixture.s1.shard_id(), &src, &opts)).unwrap();

    // (a1) Pause release_shard after its initial reference snapshot (at
    //      pinned_cids), acquire a cache guard on L1 -> L1 MUST be preserved!
    let pin_gate = StoreOpGate::new(None);
    gated_rel.push_pinned_cids_gate(pin_gate.clone());
    let mut rel_fut = pin!(oak_rel.release_shard(fixture.s1.shard_id()));
    assert!(rel_fut.as_mut().poll(&mut cx).is_pending());
    assert!(pin_gate.is_paused());

    let guard_l1 = oak_rel
        .reserve_cached_object(fixture.l1.cid().clone())
        .expect("guard acquired before deletion commit must succeed");
    pin_gate.release();
    let rel_out = match rel_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(out)) => out,
        other => panic!("expected release_shard to succeed, got {other:?}"),
    };
    assert!(rel_out.preserved_objects.contains(fixture.l1.cid()));
    assert!(!rel_out.deleted_objects.contains(fixture.l1.cid()));
    assert!(block_on_ready(raw_rel.get_object(fixture.l1.cid())).is_ok());

    // (a2) Drop guard, re-admit S1, pause release_shard inside delete_object(L1)
    //      (after deletion commit) -> reserve_cached_object(L1) MUST return None!
    drop(guard_l1);
    block_on_ready(oak_rel.admit_shard(fixture.s1.shard_id(), &src, &opts)).unwrap();
    let del_gate = StoreOpGate::new(None);
    gated_rel.set_delete_object_gate(fixture.l1.cid().clone(), del_gate.clone());
    let mut rel_fut2 = pin!(oak_rel.release_shard(fixture.s1.shard_id()));
    assert!(rel_fut2.as_mut().poll(&mut cx).is_pending());
    assert!(del_gate.is_paused());

    assert!(
        oak_rel
            .reserve_cached_object(fixture.l1.cid().clone())
            .is_none(),
        "guard must not be granted for a CID concurrently committed to deletion"
    );
    assert!(
        oak_rel
            .reserve_cached_objects([fixture.l1.cid().clone(), fixture.l2.cid().clone()])
            .is_none(),
        "multi-CID guard must fail atomically if any CID is committed to deletion"
    );
    del_gate.release();
    assert!(matches!(
        rel_fut2.as_mut().poll(&mut cx),
        Poll::Ready(Ok(_))
    ));
    assert!(matches!(
        block_on_ready(raw_rel.get_object(fixture.l1.cid())),
        Err(LocalStoreError::UnavailableLocally)
    ));

    // --- (b) retire_root ---
    let raw_ret = Arc::new(MemoryLocalStore::unlimited());
    let gated_ret = Arc::new(GatedLocalStore::new(Arc::clone(&raw_ret)));
    let oak_ret = make_host(
        "oak-ret",
        Vec::new(),
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&gated_ret),
    );
    for o in [
        &fixture.r1,
        &fixture.n1,
        &fixture.d,
        &fixture.l1,
        &fixture.l2,
    ] {
        block_on_ready(raw_ret.put_object(o.cid(), Arc::from(o.raw_bytes()))).unwrap();
    }
    block_on_ready(raw_ret.pin_object(fixture.r1.cid())).unwrap();
    block_on_ready(raw_ret.flush()).unwrap();

    // (b1) Pause retire_root after initial protected snapshot (during get_object(L1)),
    //      acquire guard on L1 -> L1 MUST be preserved!
    let get_gate = StoreOpGate::new(None);
    gated_ret.set_get_object_gate(fixture.l1.cid().clone(), get_gate.clone());
    let retire_opts = RetireOptions::collect_unreferenced();
    let mut ret_fut = pin!(oak_ret.retire_root(fixture.r1.cid(), &retire_opts));
    assert!(ret_fut.as_mut().poll(&mut cx).is_pending());
    assert!(get_gate.is_paused());

    let ret_guard = oak_ret
        .reserve_cached_object(fixture.l1.cid().clone())
        .expect("guard acquired before retire deletion commit must succeed");
    get_gate.release();
    let ret_out = match ret_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(out)) => out,
        other => panic!("expected retire_root to succeed, got {other:?}"),
    };
    assert!(ret_out.shared_retained_cids.contains(fixture.l1.cid()));
    assert!(!ret_out.deleted_cids.contains(fixture.l1.cid()));
    assert!(block_on_ready(raw_ret.get_object(fixture.l1.cid())).is_ok());

    // (b2) Pause retire_root during delete_object(L1) -> guard MUST return None!
    drop(ret_guard);
    block_on_ready(raw_ret.pin_object(fixture.l1.cid())).unwrap();
    block_on_ready(raw_ret.flush()).unwrap();
    let ret_del_gate = StoreOpGate::new(None);
    gated_ret.set_delete_object_gate(fixture.l1.cid().clone(), ret_del_gate.clone());
    let mut ret_fut2 = pin!(oak_ret.retire_root(fixture.l1.cid(), &retire_opts));
    assert!(ret_fut2.as_mut().poll(&mut cx).is_pending());
    assert!(ret_del_gate.is_paused());
    assert!(
        oak_ret
            .reserve_cached_object(fixture.l1.cid().clone())
            .is_none()
    );
    ret_del_gate.release();
    assert!(matches!(
        ret_fut2.as_mut().poll(&mut cx),
        Poll::Ready(Ok(_))
    ));

    // --- (c) admission rollback ---
    let raw_rb = Arc::new(MemoryLocalStore::unlimited());
    let gated_rb = Arc::new(GatedLocalStore::new(Arc::clone(&raw_rb)));
    let oak_rb = make_host(
        "oak-rb",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&gated_rb),
    );

    // (c1) Pause rollback at pinned_cids (after initial snapshot, before
    //      delete_object) and acquire guard on L3 -> L3 MUST survive rollback!
    let fail_flush = StoreOpGate::new(Some(LocalStoreError::Io("flush fail".into())));
    fail_flush.release();
    gated_rb.push_flush_gate(fail_flush);
    let rb_pin_gate = StoreOpGate::new(None);
    gated_rb.push_pinned_cids_gate(rb_pin_gate.clone());
    let mut rb_fut = pin!(oak_rb.admit_shard(fixture.s2.shard_id(), &src, &opts));
    assert!(rb_fut.as_mut().poll(&mut cx).is_pending());
    assert!(rb_pin_gate.is_paused());

    let rb_guard = oak_rb
        .reserve_cached_object(fixture.l3.cid().clone())
        .expect("guard acquired before rollback deletion commit must succeed");
    rb_pin_gate.release();
    assert!(matches!(rb_fut.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
    assert!(block_on_ready(raw_rb.get_object(fixture.l3.cid())).is_ok());

    // (c2) Drop guard, remove L3, and pause rollback inside delete_object(L3)
    //      -> reserve_cached_object(L3) MUST return None!
    drop(rb_guard);
    block_on_ready(raw_rb.delete_object(fixture.l3.cid())).unwrap();
    let fail_flush2 = StoreOpGate::new(Some(LocalStoreError::Io("flush fail 2".into())));
    fail_flush2.release();
    gated_rb.push_flush_gate(fail_flush2);
    let rb_del_gate = StoreOpGate::new(None);
    gated_rb.set_delete_object_gate(fixture.l3.cid().clone(), rb_del_gate.clone());
    let mut rb_fut2 = pin!(oak_rb.admit_shard(fixture.s2.shard_id(), &src, &opts));
    assert!(rb_fut2.as_mut().poll(&mut cx).is_pending());
    assert!(rb_del_gate.is_paused());
    assert!(
        oak_rb
            .reserve_cached_object(fixture.l3.cid().clone())
            .is_none(),
        "guard must not be granted for a CID committed to rollback deletion"
    );
    rb_del_gate.release();
    assert!(matches!(
        rb_fut2.as_mut().poll(&mut cx),
        Poll::Ready(Err(_))
    ));
    assert!(matches!(
        block_on_ready(raw_rb.get_object(fixture.l3.cid())),
        Err(LocalStoreError::UnavailableLocally)
    ));
}

#[test]
fn rollback_fails_closed_on_pinned_cids_error_preserving_fetched_pinned_descendant() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // Pre-store and pin ancestor N1 (which links to [D, L1, L2]), while D is
    // absent locally.
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(raw_store.put_object(fixture.n1.cid(), Arc::from(fixture.n1.raw_bytes())))
        .unwrap();
    block_on_ready(raw_store.pin_object(fixture.n1.cid())).unwrap();
    block_on_ready(raw_store.flush()).unwrap();

    let gated_store = Arc::new(GatedLocalStore::new(Arc::clone(&raw_store)));
    // Fail S2's Stage 4 flush so rollback executes, and fail rollback's
    // pinned_cids() enumeration!
    let fail_flush = StoreOpGate::new(Some(LocalStoreError::Io("flush failure".into())));
    fail_flush.release();
    gated_store.push_flush_gate(fail_flush);
    gated_store.push_pinned_cids_error(LocalStoreError::Io("pinned_cids read error".into()));

    let oak = make_host(
        "oak",
        Vec::new(),
        transport,
        clock,
        Arc::clone(&gated_store),
    );
    let src = fixture.fetch_source("cedar");
    let err =
        block_on_ready(oak.admit_shard(fixture.s2.shard_id(), &src, &ShardAdmissionOptions::new()))
            .expect_err("failed flush + failed pinned_cids must return IncompleteRollback");

    match err {
        ShardAdmissionError::IncompleteRollback {
            source,
            cleanup_errors,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardAdmissionError::LocalStore {
                    source: LocalStoreError::Io(_),
                    ..
                }
            ));
            assert!(cleanup_errors.iter().any(|f| {
                f.operation == ShardRollbackOperation::InspectProtectedReferences
                    && matches!(f.error, LocalStoreError::Io(_))
            }));
        }
        other => panic!("expected IncompleteRollback, got {other:?}"),
    }

    // D (the newly fetched descendant of independently pinned N1) MUST be
    // preserved intact, while S2's retention record was rolled back!
    assert!(
        block_on_ready(raw_store.get_object(fixture.d.cid())).is_ok(),
        "rollback must fail closed and preserve fetched descendant D of pinned N1"
    );
    assert!(
        block_on_ready(raw_store.get_metadata(
            &SHARD_RETENTION_NAMESPACE,
            fixture.s2.shard_id().as_canonical_bytes(),
        ))
        .unwrap()
        .is_none()
    );
}

#[test]
fn local_intact_object_exceeding_max_raw_object_bytes_quarantines_publisher_without_fetch() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // Pre-store an intact 2,000 B object locally, then configure shard admission
    // with a tighter 1,024 B max_raw_object_bytes bound and a dishonest manifest
    // claiming the object is 512 B (in-bounds).
    let big_obj = encode_exact_len_object(&[], 2_000, 0x77);
    let store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(store.put_object(big_obj.cid(), Arc::from(big_obj.raw_bytes()))).unwrap();
    block_on_ready(store.flush()).unwrap();

    let tight_bounds = ShardBounds {
        max_raw_object_bytes: 1_024,
        ..ShardBounds::DRAFT_DEFAULT
    };
    let dishonest = build_shard(
        ShardFormat::DRAFT_V1,
        [entry(big_obj.cid(), 512)],
        [big_obj.cid().clone()],
        [],
        &tight_bounds,
        FormatPolicy::AllowDraft,
    )
    .expect("dishonest in-bounds manifest encodes");

    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));
    let mut src = RecordingFetchSource::new(peer("honest-cedar"));
    src.add_built_shard(&dishonest);

    let opts = ShardAdmissionOptions::new().with_shard_bounds(tight_bounds);
    let err = block_on_ready(oak.admit_shard(dishonest.shard_id(), &src, &opts))
        .expect_err("CID-verified local length contradiction must quarantine publisher");

    match err {
        ShardAdmissionError::Verification {
            source,
            quarantined,
            quarantine_persisted,
            telemetry,
            ..
        } => {
            assert!(matches!(
                source.as_ref(),
                ShardVerificationError::Shard(ShardError::EntryByteLengthMismatch {
                    expected: 512,
                    actual: 2_000,
                    ..
                })
            ));
            assert!(quarantined);
            assert!(quarantine_persisted);
            assert!(telemetry.penalized_peers.is_empty());
            assert_eq!(telemetry.object_wire_bytes, 0);
        }
        other => panic!("expected quarantined EntryByteLengthMismatch, got {other:?}"),
    }

    assert!(
        src.fetched_objects().is_empty(),
        "must perform ZERO object fetches when local intact object proves length lie"
    );
    let record = block_on_ready(oak.shard_quarantine_record(dishonest.shard_id()))
        .unwrap()
        .expect("quarantine record persisted");
    assert_eq!(
        record.reason,
        ShardQuarantineReason::EntryByteLengthMismatch
    );
}

#[test]
fn exact_capacity_metadata_corruption_repairs_in_place_at_zero_net_metadata_growth() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let meta_s1 = expected_new_shard_metadata_bytes(&fixture.s1);
    let exact_budget = 5_900 + meta_s1;
    let store = Arc::new(MemoryLocalStore::new(exact_budget));
    let oak = make_host("oak", Vec::new(), transport, clock, Arc::clone(&store));
    let src = fixture.fetch_source("cedar");

    // 1. Admit S1 to exact 100% capacity (0 available bytes).
    block_on_ready(oak.admit_shard(fixture.s1.shard_id(), &src, &ShardAdmissionOptions::new()))
        .unwrap();
    assert_eq!(store.usage_snapshot().available_bytes(), 0);
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );

    // 2. Corrupt S1's descriptor, manifest page, AND retention record via
    //    MemoryLocalStore::corrupt_metadata while keeping exact 100% capacity.
    assert!(store.corrupt_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
    ));
    for page_cid in fixture.s1.manifest().pages().keys() {
        assert!(store.corrupt_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
        ));
    }
    assert!(store.corrupt_metadata(
        &SHARD_RETENTION_NAMESPACE,
        fixture.s1.shard_id().as_canonical_bytes(),
    ));
    assert_eq!(store.usage_snapshot().available_bytes(), 0);
    assert!(
        block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).is_err(),
        "corrupt retention metadata surfaces CorruptLocalData until repaired"
    );

    // 3. Repair S1 in place at 0 available bytes: exact net metadata delta is 0!
    let repaired = block_on_ready(oak.repair_shard(
        fixture.s1.shard_id(),
        &src,
        &ShardAdmissionOptions::new(),
    ))
    .expect("in-place metadata corruption repair must succeed at exact capacity");

    assert_eq!(repaired.reserved_metadata_bytes, 0);
    assert_eq!(repaired.reserved_delta_bytes, 0);
    assert_eq!(repaired.accepted_metadata_delta_bytes, 0);
    assert_eq!(repaired.accepted_storage_delta_bytes, 0);
    assert_eq!(repaired.deduplicated_objects.len(), 5);
    assert!(repaired.fetched_missing_objects.is_empty());
    assert!(repaired.repaired_corrupt_objects.is_empty());
    assert!(repaired.flushed);
    assert!(store.usage_snapshot().is_within_budget());
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(10_000)
    );
    assert!(block_on_ready(oak.is_shard_durably_retained(fixture.s1.shard_id())).unwrap());
}

#[test]
fn shared_manifest_rollback_never_restores_stale_bytes_over_concurrent_repair() {
    let fixture = OakCedarFixture::build();
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // Build invalid descriptor A sharing the EXACT same manifest page(s) as
    // valid shard B (fixture.s2), differing only by a dead stop boundary so A
    // passes Stages 1-3a and fails Stage 4 structural audit with a publisher
    // fault (DeadStopBoundaries -> rollback + permanent quarantine flush).
    let valid_b = &fixture.s2;
    let bad_a = build_shard(
        ShardFormat::DRAFT_V1,
        [&fixture.n2, &fixture.d, &fixture.l3]
            .into_iter()
            .map(|o| entry(o.cid(), o.raw_bytes().len() as u64)),
        [fixture.n2.cid().clone()],
        [Cid::from_draft_sha256(
            b"dead-stop-boundary-shared-manifest",
        )],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("bad_a with dead stop boundary encodes");
    assert_ne!(bad_a.shard_id(), valid_b.shard_id());
    assert_eq!(
        bad_a.descriptor().manifest_root(),
        valid_b.descriptor().manifest_root()
    );
    assert_eq!(bad_a.manifest().pages(), valid_b.manifest().pages());

    let (shared_page_cid, valid_page_bytes) = valid_b
        .manifest()
        .pages()
        .iter()
        .next()
        .expect("manifest has at least one page");
    let stale_invalid_bytes: Arc<[u8]> =
        Arc::from(b"readable-but-cid-invalid-manifest-page".as_slice());

    let build_source = || {
        let mut src = fixture.fetch_source("cedar");
        src.add_built_shard(&bad_a);
        src
    };

    // Case A: Admission A pauses after Stage 2 (with readable CID-invalid
    // manifest page in store), valid shard B concurrently repairs and flushes
    // that page, then A resumes, fails Stage 4 structural audit, rolls back,
    // and flushes quarantine. B must stay durably complete after restart.
    {
        let store = Arc::new(MemoryLocalStore::unlimited());
        block_on_ready(store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            shared_page_cid.as_canonical_bytes(),
            Arc::clone(&stale_invalid_bytes),
        ))
        .unwrap();
        block_on_ready(store.flush()).unwrap();

        let oak = make_host(
            "oak-shared-manifest-a",
            Vec::new(),
            Arc::clone(&transport),
            Arc::clone(&clock),
            Arc::clone(&store),
        );
        let gated_a = GatedFetchSource::new(build_source());
        let src_b = build_source();
        let opts = ShardAdmissionOptions::new();

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let mut fut_a = pin!(oak.admit_shard(bad_a.shard_id(), &gated_a, &opts));
        assert!(fut_a.as_mut().poll(&mut cx).is_pending());
        assert!(gated_a.is_paused());

        // Admit valid shard B while A is paused after Stage 2: repairs and
        // durably flushes the shared manifest page.
        let outcome_b = block_on_ready(oak.admit_shard(valid_b.shard_id(), &src_b, &opts))
            .expect("valid shard B must repair shared manifest page and succeed");
        assert!(outcome_b.flushed);
        assert_eq!(
            block_on_ready(store.get_metadata(
                &SHARD_MANIFEST_PAGES_NAMESPACE,
                shared_page_cid.as_canonical_bytes(),
            ))
            .unwrap()
            .as_deref(),
            Some(valid_page_bytes.as_slice())
        );

        // Resume A: Stage 3b revalidates under write_permit, skips overwriting
        // the already-repaired page, Stage 4 fails with DeadStopBoundaries,
        // rollback preserves B's repaired page, and quarantine flush runs.
        gated_a.release();
        match fut_a.as_mut().poll(&mut cx) {
            Poll::Ready(Err(ShardAdmissionError::Verification {
                source,
                quarantined,
                quarantine_persisted,
                ..
            })) => {
                assert!(matches!(
                    source.as_ref(),
                    ShardVerificationError::DeadStopBoundaries { .. }
                ));
                assert!(quarantined);
                assert!(quarantine_persisted);
            }
            other => panic!("expected quarantined DeadStopBoundaries for bad_a, got {other:?}"),
        }

        // Verify shared manifest page was NOT reverted to stale invalid bytes
        // and B remains durably complete before AND after simulated restart.
        assert_eq!(
            block_on_ready(store.get_metadata(
                &SHARD_MANIFEST_PAGES_NAMESPACE,
                shared_page_cid.as_canonical_bytes(),
            ))
            .unwrap()
            .as_deref(),
            Some(valid_page_bytes.as_slice()),
            "rollback must not restore stale bytes over B's repaired manifest page"
        );
        assert!(
            block_on_ready(oak.verify_retained_shard(valid_b.shard_id(), &opts))
                .unwrap()
                .is_durable_complete_replica()
        );

        store.simulate_crash();
        let restarted = make_host(
            "oak-shared-manifest-a-restarted",
            Vec::new(),
            Arc::clone(&transport),
            Arc::clone(&clock),
            Arc::clone(&store),
        );
        assert!(
            block_on_ready(restarted.verify_retained_shard(valid_b.shard_id(), &opts))
                .unwrap()
                .is_durable_complete_replica(),
            "valid shard B must remain durably complete after A's quarantine flush and restart"
        );
        assert_eq!(
            block_on_ready(restarted.shard_quarantine_record(bad_a.shard_id()))
                .unwrap()
                .map(|r| r.reason),
            Some(ShardQuarantineReason::DeadStopBoundaries)
        );
        assert_eq!(
            block_on_ready(restarted.verify_retained_shard(bad_a.shard_id(), &opts)).unwrap(),
            ShardRetentionStatus::Quarantined(
                block_on_ready(restarted.shard_quarantine_record(bad_a.shard_id()))
                    .unwrap()
                    .expect("quarantine record persisted")
            )
        );
        assert!(!block_on_ready(restarted.is_shard_durably_retained(bad_a.shard_id())).unwrap());
    }

    // Case B: Valid shard B is paused in Stage 3a (protecting the shared
    // manifest page in active admissions) while invalid shard A reaches Stage
    // 3b first, repairs the readable CID-invalid page (capturing Some(stale)),
    // fails Stage 4, and rolls back. Rollback must not restore invalid bytes
    // over a page protected by concurrent active admission B.
    {
        let store = Arc::new(MemoryLocalStore::unlimited());
        block_on_ready(store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            shared_page_cid.as_canonical_bytes(),
            Arc::clone(&stale_invalid_bytes),
        ))
        .unwrap();
        block_on_ready(store.flush()).unwrap();

        let oak = make_host(
            "oak-shared-manifest-b",
            Vec::new(),
            Arc::clone(&transport),
            Arc::clone(&clock),
            Arc::clone(&store),
        );
        let gated_b = GatedFetchSource::new(build_source());
        let src_a = build_source();
        let opts = ShardAdmissionOptions::new();

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let mut fut_b = pin!(oak.admit_shard(valid_b.shard_id(), &gated_b, &opts));
        assert!(fut_b.as_mut().poll(&mut cx).is_pending());
        assert!(gated_b.is_paused());

        // Run bad_a to completion while B holds active protection on the page.
        let err_a = block_on_ready(oak.admit_shard(bad_a.shard_id(), &src_a, &opts))
            .expect_err("bad_a must fail structural audit");
        assert!(matches!(
            err_a,
            ShardAdmissionError::Verification {
                quarantined: true,
                quarantine_persisted: true,
                ..
            }
        ));
        assert_eq!(
            block_on_ready(store.get_metadata(
                &SHARD_MANIFEST_PAGES_NAMESPACE,
                shared_page_cid.as_canonical_bytes(),
            ))
            .unwrap()
            .as_deref(),
            Some(valid_page_bytes.as_slice()),
            "rollback must not restore stale invalid bytes over page protected by active admission B"
        );

        // Resume B and confirm B succeeds and survives simulated restart.
        gated_b.release();
        match fut_b.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(outcome)) => assert!(outcome.flushed),
            other => panic!("expected valid shard B to succeed after A rolled back, got {other:?}"),
        }

        store.simulate_crash();
        let restarted = make_host(
            "oak-shared-manifest-b-restarted",
            Vec::new(),
            transport,
            clock,
            Arc::clone(&store),
        );
        assert!(
            block_on_ready(restarted.verify_retained_shard(valid_b.shard_id(), &opts))
                .unwrap()
                .is_durable_complete_replica()
        );
        assert_eq!(
            block_on_ready(restarted.shard_quarantine_record(bad_a.shard_id()))
                .unwrap()
                .map(|r| r.reason),
            Some(ShardQuarantineReason::DeadStopBoundaries)
        );
    }
}
