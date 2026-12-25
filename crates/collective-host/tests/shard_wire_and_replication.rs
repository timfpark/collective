//! Contract-double tests for ADR 0014 bare-`ShardId` peer wire codecs,
//! control-vs-payload `OperationId` classification, typed `PeerClient` shard
//! operations, read-only `HostPeerHandler` durable advertisement enforcement,
//! unsolicited/duplicate rejection (`MalformedResponse`), peer integrity retry
//! failover, publisher quarantine without penalizing honest serving peers, and
//! full-copy shard replication/repair over supplied cuts.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::{
    ANNOUNCE_SHARD_RESPONSE_BYTES, AnnounceShardRequest, AnnounceShardResponse,
    GetManifestPageRequest, GetShardDescriptorRequest, GetShardObjectsRequest,
    HAS_SHARD_RESPONSE_BYTES, HasShardRequest, HasShardResponse, Host, HostCapabilities,
    HostConfig, HostPeerHandler, LIST_SHARDS_REQUEST_BYTES, ListShardsRequest, ListShardsResponse,
    MAX_GET_SHARD_OBJECTS_REQUEST_BYTES, MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES,
    MAX_LIST_SHARDS_ENTRIES, OP_ANNOUNCE_ROOT, OP_ANNOUNCE_SHARD, OP_GET_MANIFEST_PAGE,
    OP_GET_OBJECT, OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS, OP_HAS_OBJECT, OP_HAS_SHARD,
    OP_LIST_ROOTS, OP_LIST_SHARDS, PEER_WIRE_VERSION_DRAFT_V1, PeerClient, PeerClientError,
    PeerOrder, PeerWireError, ReplicationConfig, RetainedShardKind, RetainedShardRecord,
    SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_RETENTION_NAMESPACE,
    ShardAdmissionOptions, ShardIntakeCaps, ShardObjectStreamFrame, ShardPeerClientError,
    ShardQuarantineReason, ShardReconciliationAction, ShardReleaseOptions, ShardReplicationConfig,
    decode_announce_shard_response_with_policy, decode_get_manifest_page_request_with_policy,
    decode_get_shard_descriptor_request_with_policy, decode_get_shard_objects_request_with_policy,
    decode_has_shard_request_with_policy, decode_has_shard_response_with_policy,
    decode_list_shards_request_with_policy, decode_list_shards_response_with_policy,
    decode_shard_object_stream_frame_with_policy, encode_announce_shard_request_with_policy,
    encode_announce_shard_response_with_policy, encode_get_manifest_page_request_with_policy,
    encode_get_shard_descriptor_request_with_policy, encode_get_shard_objects_request_with_policy,
    encode_has_shard_request_with_policy, encode_has_shard_response_with_policy,
    encode_list_shards_request_with_policy, encode_list_shards_response_with_policy,
    encode_shard_object_stream_frame, encode_shard_object_stream_frame_with_policy,
    is_control_operation, is_payload_operation, is_shard_control_operation,
    is_shard_payload_operation, shard_object_stream_frame_max_bytes,
};
use collective_object::{
    BuiltShard, Cid, CidVersion, CompressionCodec, EncodedObject, FormatPolicy, HashAlgorithm,
    ManifestEntry, ObjectBounds, ShardBounds, ShardDescriptor, ShardDescriptorVersion, ShardFormat,
    ShardId, WriteEncryption, build_shard, canonicalize_links, encode_object,
    encode_shard_descriptor, encode_uvarint,
};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, Clock, DurationNs, ManualClock, RngSource, SpawnError,
    TaskAbortHandle, TaskGroup, TaskSpawner,
};
use collective_storage::{LocalStore, MemoryLocalStore};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, FaultAction, LoopbackPeerTransport, OperationId,
    PeerContext, PeerHandler, PeerId, PeerTransport, StreamOptions, TransportError,
};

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

fn encode_obj(links: &[Cid], payload: &[u8]) -> EncodedObject {
    let sorted = canonicalize_links(links.iter().cloned());
    encode_object(
        &sorted,
        payload,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid draft object")
}

fn encode_unknown_envelope_obj(payload: &[u8]) -> (Cid, Vec<u8>) {
    let mut raw = Vec::with_capacity(1 + payload.len());
    raw.push(0x7E); // unfamiliar durable envelope version
    raw.extend_from_slice(payload);
    let cid = Cid::from_draft_sha256(&raw);
    (cid, raw)
}

fn manifest_entry(obj: &EncodedObject) -> ManifestEntry {
    ManifestEntry::new(obj.cid().clone(), obj.raw_bytes().len() as u64).expect("valid entry")
}

fn build_valid_shard(
    entry_roots: Vec<Cid>,
    stop_boundaries: Vec<Cid>,
    objects: &[&EncodedObject],
) -> BuiltShard {
    let entries: Vec<ManifestEntry> = objects.iter().map(|o| manifest_entry(o)).collect();
    build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        entry_roots,
        stop_boundaries,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("valid built shard")
}

fn seed_objects_and_shard(host: &Host, objects: &[&EncodedObject], built: &BuiltShard) {
    for obj in objects {
        block_on_ready(
            host.store()
                .put_object(obj.cid(), Arc::from(obj.raw_bytes())),
        )
        .expect("put_object");
    }
    block_on_ready(host.store().flush()).expect("flush objects");
    block_on_ready(host.admit_built_shard(built, &ShardAdmissionOptions::new()))
        .expect("admit_built_shard");
}

fn make_host(
    peer_id: &str,
    known_peers: Vec<PeerId>,
    transport: Arc<LoopbackPeerTransport>,
    clock: Arc<ManualClock>,
    store: Arc<MemoryLocalStore>,
    shard_replication: Option<ShardReplicationConfig>,
) -> Host {
    let mut config = HostConfig::new(peer(peer_id))
        .with_known_peers(known_peers)
        .with_peer_order(PeerOrder::Configured);
    if let Some(cfg) = shard_replication {
        config = config.with_shard_replication(cfg);
    }
    let rng: Arc<dyn RngSource> =
        Arc::new(ChaCha20RngSource::for_host_bytes(96, peer_id.as_bytes()));
    let tasks = TaskGroup::new(Arc::new(TestSpawner) as Arc<dyn TaskSpawner>);
    Host::new(
        config,
        HostCapabilities::new(
            clock as Arc<dyn Clock>,
            rng,
            tasks,
            transport as Arc<dyn PeerTransport>,
            store as Arc<dyn LocalStore>,
        ),
    )
}

/// Custom test `PeerHandler` serving arbitrary pre-baked raw descriptor,
/// manifest page, advertisement, and stream chunks for adversarial peer-fault
/// and publisher-fault tests.
struct ScriptedShardPeer {
    has_shards: BTreeSet<ShardId>,
    descriptors: BTreeMap<ShardId, Bytes>,
    manifest_pages: BTreeMap<Cid, Bytes>,
    stream_chunks: Mutex<Vec<Result<Bytes, TransportError>>>,
    seen_object_requests: Mutex<Vec<GetShardObjectsRequest>>,
}

impl ScriptedShardPeer {
    fn new(built: &BuiltShard, objects: &[&EncodedObject]) -> Self {
        let mut descriptors = BTreeMap::new();
        descriptors.insert(
            built.shard_id().clone(),
            Bytes::copy_from_slice(built.descriptor_bytes()),
        );
        let mut manifest_pages = BTreeMap::new();
        for (cid, raw) in built.manifest().pages() {
            manifest_pages.insert(cid.clone(), Bytes::copy_from_slice(raw));
        }
        let chunks = objects
            .iter()
            .map(|o| Ok(encode_shard_object_stream_frame(o.cid(), o.raw_bytes())))
            .collect();
        let mut has_shards = BTreeSet::new();
        has_shards.insert(built.shard_id().clone());
        Self {
            has_shards,
            descriptors,
            manifest_pages,
            stream_chunks: Mutex::new(chunks),
            seen_object_requests: Mutex::new(Vec::new()),
        }
    }

    fn set_stream_chunks(&self, chunks: Vec<Result<Bytes, TransportError>>) {
        *self.stream_chunks.lock().unwrap() = chunks;
    }

    fn seen_requests(&self) -> Vec<GetShardObjectsRequest> {
        self.seen_object_requests.lock().unwrap().clone()
    }
}

impl PeerHandler for ScriptedShardPeer {
    fn handle_request<'a>(
        &'a self,
        _ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if op == OP_HAS_SHARD {
                let req = decode_has_shard_request_with_policy(&payload, FormatPolicy::AllowDraft)
                    .map_err(|_| TransportError::Rejected)?;
                let present = self.has_shards.contains(req.shard_id());
                return Ok(HasShardResponse::new(present).encode());
            }
            if op == OP_LIST_SHARDS {
                let _ = decode_list_shards_request_with_policy(&payload, FormatPolicy::AllowDraft)
                    .map_err(|_| TransportError::Rejected)?;
                let resp =
                    ListShardsResponse::canonicalize(self.has_shards.iter().cloned()).unwrap();
                return Ok(resp.encode());
            }
            if op == OP_GET_SHARD_DESCRIPTOR {
                let req = decode_get_shard_descriptor_request_with_policy(
                    &payload,
                    FormatPolicy::AllowDraft,
                )
                .map_err(|_| TransportError::Rejected)?;
                return self
                    .descriptors
                    .get(req.shard_id())
                    .cloned()
                    .ok_or(TransportError::NotFound);
            }
            if op == OP_GET_MANIFEST_PAGE {
                let req = decode_get_manifest_page_request_with_policy(
                    &payload,
                    FormatPolicy::AllowDraft,
                )
                .map_err(|_| TransportError::Rejected)?;
                return self
                    .manifest_pages
                    .get(req.page_cid())
                    .cloned()
                    .ok_or(TransportError::NotFound);
            }
            Err(TransportError::Rejected)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            if op != OP_GET_SHARD_OBJECTS {
                return Err(TransportError::Rejected);
            }
            let req =
                decode_get_shard_objects_request_with_policy(&payload, FormatPolicy::AllowDraft)
                    .map_err(|_| TransportError::Rejected)?;
            self.seen_object_requests.lock().unwrap().push(req);
            let chunks = self.stream_chunks.lock().unwrap().clone();
            Ok(BoxChunkStream::from_chunks(chunks))
        })
    }
}

// ===========================================================================
// 1. Canonical codecs, bounds, policy, and control-vs-payload classification
// ===========================================================================

#[test]
fn shard_wire_codecs_enforce_bounds_canonicality_policy_and_op_classification() {
    // Control vs payload classification for ADR 0008 control_traffic_fraction.
    let all_ops = [
        OP_GET_OBJECT,
        OP_HAS_OBJECT,
        OP_LIST_ROOTS,
        OP_ANNOUNCE_ROOT,
        OP_HAS_SHARD,
        OP_LIST_SHARDS,
        OP_ANNOUNCE_SHARD,
        OP_GET_SHARD_DESCRIPTOR,
        OP_GET_MANIFEST_PAGE,
        OP_GET_SHARD_OBJECTS,
    ];
    let unique_ops: BTreeSet<OperationId> = all_ops.iter().cloned().collect();
    assert_eq!(unique_ops.len(), all_ops.len(), "all OperationIds distinct");

    assert!(!is_control_operation(&OP_GET_OBJECT));
    assert!(is_payload_operation(&OP_GET_OBJECT));
    assert!(!is_control_operation(&OP_GET_SHARD_OBJECTS));
    assert!(is_payload_operation(&OP_GET_SHARD_OBJECTS));
    assert!(!is_shard_control_operation(&OP_GET_SHARD_OBJECTS));
    assert!(is_shard_payload_operation(&OP_GET_SHARD_OBJECTS));

    for ctrl_op in [
        &OP_HAS_SHARD,
        &OP_LIST_SHARDS,
        &OP_ANNOUNCE_SHARD,
        &OP_GET_SHARD_DESCRIPTOR,
        &OP_GET_MANIFEST_PAGE,
    ] {
        assert!(is_control_operation(ctrl_op), "{ctrl_op} must be control");
        assert!(
            is_shard_control_operation(ctrl_op),
            "{ctrl_op} must be shard control"
        );
        assert!(
            !is_payload_operation(ctrl_op),
            "{ctrl_op} must not be payload"
        );
        assert!(!is_shard_payload_operation(ctrl_op));
    }

    let c1 = Cid::from_draft_sha256(b"alpha");
    let c2 = Cid::from_draft_sha256(b"beta");
    let s1 = ShardId::from_draft_sha256(b"shard-1");
    let s2 = ShardId::from_draft_sha256(b"shard-2");

    // Round-trip + DurableOnly rejection for every request/response codec.
    let desc_req = GetShardDescriptorRequest::new(s1.clone());
    let desc_bytes = desc_req.encode();
    assert_eq!(
        GetShardDescriptorRequest::decode(&desc_bytes),
        Ok(desc_req.clone())
    );
    assert_eq!(
        encode_get_shard_descriptor_request_with_policy(&desc_req, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );
    assert_eq!(
        decode_get_shard_descriptor_request_with_policy(&desc_bytes, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );

    let page_req = GetManifestPageRequest::new(c1.clone());
    let page_bytes = page_req.encode();
    assert_eq!(
        GetManifestPageRequest::decode(&page_bytes),
        Ok(page_req.clone())
    );
    assert_eq!(
        encode_get_manifest_page_request_with_policy(&page_req, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );

    let has_req = HasShardRequest::new(s1.clone());
    assert_eq!(
        HasShardRequest::decode(&has_req.encode()),
        Ok(has_req.clone())
    );
    assert_eq!(
        encode_has_shard_request_with_policy(&has_req, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );

    let has_abs = HasShardResponse::absent();
    let has_rep = HasShardResponse::complete_replica();
    assert_eq!(has_abs.encode().len(), HAS_SHARD_RESPONSE_BYTES);
    assert_eq!(HasShardResponse::decode(&has_abs.encode()), Ok(has_abs));
    assert_eq!(HasShardResponse::decode(&has_rep.encode()), Ok(has_rep));
    assert_eq!(
        encode_has_shard_response_with_policy(has_rep, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );
    // Reject any unknown status byte (e.g. 0x02 or 0x03).
    assert!(matches!(
        decode_has_shard_response_with_policy(
            &[PEER_WIRE_VERSION_DRAFT_V1, 0x02],
            FormatPolicy::AllowDraft
        ),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
    // Reject reserved 0x00 and unknown version bytes.
    assert!(matches!(
        decode_has_shard_response_with_policy(&[0x00, 0x01], FormatPolicy::AllowDraft),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
    assert_eq!(
        decode_has_shard_response_with_policy(&[0x7F, 0x01], FormatPolicy::AllowDraft),
        Err(PeerWireError::UnsupportedVersion { version: 0x7F })
    );

    let list_req = ListShardsRequest::new();
    assert_eq!(list_req.encode().len(), LIST_SHARDS_REQUEST_BYTES);
    assert_eq!(ListShardsRequest::decode(&list_req.encode()), Ok(list_req));
    assert_eq!(
        encode_list_shards_request_with_policy(FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );

    let list_resp = ListShardsResponse::canonicalize([s2.clone(), s1.clone(), s1.clone()]).unwrap();
    assert_eq!(list_resp.shards().len(), 2);
    assert_eq!(
        ListShardsResponse::decode(&list_resp.encode()),
        Ok(list_resp.clone())
    );
    assert_eq!(
        encode_list_shards_response_with_policy(&list_resp, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );
    // Unsorted ListShardsResponse rejected.
    let mut bad_list = vec![PEER_WIRE_VERSION_DRAFT_V1];
    encode_uvarint(2, &mut bad_list);
    bad_list.extend_from_slice(list_resp.shards()[1].as_canonical_bytes());
    bad_list.extend_from_slice(list_resp.shards()[0].as_canonical_bytes());
    assert!(matches!(
        decode_list_shards_response_with_policy(&bad_list, FormatPolicy::AllowDraft),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
    // Over MAX_LIST_SHARDS_ENTRIES rejected.
    let too_many_shards: Vec<ShardId> = (0..=MAX_LIST_SHARDS_ENTRIES)
        .map(|i| ShardId::from_draft_sha256(&(i as u64).to_be_bytes()))
        .collect();
    assert!(ListShardsResponse::canonicalize(too_many_shards).is_err());

    let ann_req = AnnounceShardRequest::new(s1.clone());
    assert_eq!(
        AnnounceShardRequest::decode(&ann_req.encode()),
        Ok(ann_req.clone())
    );
    assert_eq!(
        encode_announce_shard_request_with_policy(&ann_req, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );
    let ann_resp = AnnounceShardResponse::new(true);
    assert_eq!(ann_resp.encode().len(), ANNOUNCE_SHARD_RESPONSE_BYTES);
    assert_eq!(
        AnnounceShardResponse::decode(&ann_resp.encode()),
        Ok(ann_resp)
    );
    assert_eq!(
        encode_announce_shard_response_with_policy(ann_resp, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );
    assert!(matches!(
        decode_announce_shard_response_with_policy(
            &[PEER_WIRE_VERSION_DRAFT_V1, 0x02],
            FormatPolicy::AllowDraft
        ),
        Err(PeerWireError::MalformedEncoding { .. })
    ));

    // GetShardObjectsRequest canonicality, empty rejection, over-limit, and pack_prefix.
    assert!(GetShardObjectsRequest::canonicalize(s1.clone(), Vec::<Cid>::new()).is_err());
    let obj_req =
        GetShardObjectsRequest::canonicalize(s1.clone(), [c2.clone(), c1.clone(), c1.clone()])
            .unwrap();
    assert_eq!(obj_req.cids().len(), 2);
    let obj_req_bytes = obj_req.encode();
    assert_eq!(
        GetShardObjectsRequest::decode(&obj_req_bytes),
        Ok(obj_req.clone())
    );
    assert_eq!(
        encode_get_shard_objects_request_with_policy(&obj_req, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1
        })
    );
    // Trailing bytes rejected.
    let mut trailing = obj_req_bytes.to_vec();
    trailing.push(0x00);
    assert!(matches!(
        decode_get_shard_objects_request_with_policy(&trailing, FormatPolicy::AllowDraft),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
    // Over MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES rejected by canonicalize, packed cleanly by pack_prefix.
    let many_cids: Vec<Cid> = (0..(MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES + 10))
        .map(|i| Cid::from_draft_sha256(&(i as u64).to_be_bytes()))
        .collect();
    assert!(GetShardObjectsRequest::canonicalize(s1.clone(), many_cids.clone()).is_err());
    let packed = GetShardObjectsRequest::pack_prefix(s1.clone(), many_cids).unwrap();
    assert_eq!(packed.cids().len(), MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES);
    assert!(packed.encode().len() <= MAX_GET_SHARD_OBJECTS_REQUEST_BYTES);

    // ShardObjectStreamFrame canonicality, empty rejection, and normative cap enforcement.
    let frame = ShardObjectStreamFrame::try_new(c1.clone(), Bytes::from_static(b"hello")).unwrap();
    let encoded_frame = frame.encode();
    assert_eq!(
        decode_shard_object_stream_frame_with_policy(
            &encoded_frame,
            1024,
            FormatPolicy::AllowDraft
        ),
        Ok(frame)
    );
    assert!(ShardObjectStreamFrame::try_new(c1.clone(), Bytes::new()).is_err());
    assert!(matches!(
        encode_shard_object_stream_frame_with_policy(&c1, b"abcdef", 4, FormatPolicy::AllowDraft),
        Err(PeerWireError::TooLarge {
            actual: 6,
            limit: 4
        })
    ));
    assert!(matches!(
        decode_shard_object_stream_frame_with_policy(&encoded_frame, 4, FormatPolicy::AllowDraft),
        Err(PeerWireError::TooLarge {
            actual: 5,
            limit: 4
        })
    ));
    // Mismatched payload length / trailing byte rejected.
    let mut bad_frame = encoded_frame.to_vec();
    bad_frame.push(0xAA);
    assert!(matches!(
        decode_shard_object_stream_frame_with_policy(&bad_frame, 1024, FormatPolicy::AllowDraft),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
}

// ===========================================================================
// 2. HostPeerHandler zero-advertisement of incomplete/unflushed/quarantined
// ===========================================================================

#[test]
fn handler_advertises_only_structurally_complete_and_durably_flushed_shards() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let store = Arc::new(MemoryLocalStore::new(10 * 1024 * 1024));
    let host = make_host(
        "server",
        vec![],
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&store),
        None,
    );
    transport.register_peer(peer("server"), host.peer_handler());
    let client = PeerClient::new(Arc::clone(&transport) as Arc<dyn PeerTransport>);

    // Build two valid shards: one CompleteCopy and one WholeShard with a stop boundary.
    let ext_leaf = encode_obj(&[], b"external-boundary-leaf");
    let leaf_a = encode_obj(&[], b"leaf-a");
    let root_complete = encode_obj(&[leaf_a.cid().clone()], b"root-complete");
    let shard_complete = build_valid_shard(
        vec![root_complete.cid().clone()],
        vec![],
        &[&root_complete, &leaf_a],
    );

    let root_whole = encode_obj(&[ext_leaf.cid().clone()], b"root-whole-shard");
    let shard_whole = build_valid_shard(
        vec![root_whole.cid().clone()],
        vec![ext_leaf.cid().clone()],
        &[&root_whole],
    );

    // 1. Unflushed shard metadata (even with flushed objects!) MUST NOT be advertised or served.
    block_on_ready(store.put_object(leaf_a.cid(), Arc::from(leaf_a.raw_bytes()))).unwrap();
    block_on_ready(store.put_object(root_complete.cid(), Arc::from(root_complete.raw_bytes())))
        .unwrap();
    block_on_ready(store.flush()).unwrap();
    // Write descriptor, manifest page, and retention metadata WITHOUT calling flush()!
    block_on_ready(store.put_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        shard_complete.shard_id().as_canonical_bytes(),
        Arc::from(shard_complete.descriptor_bytes()),
    ))
    .unwrap();
    for (page_cid, page_bytes) in shard_complete.manifest().pages() {
        block_on_ready(store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
            Arc::from(page_bytes.as_slice()),
        ))
        .unwrap();
    }
    block_on_ready(
        store.put_metadata(
            &SHARD_RETENTION_NAMESPACE,
            shard_complete.shard_id().as_canonical_bytes(),
            Arc::from(
                RetainedShardRecord::new(RetainedShardKind::CompleteCopy)
                    .encode()
                    .as_slice(),
            ),
        ),
    )
    .unwrap();

    assert_eq!(
        block_on_ready(client.has_shard(&peer("server"), shard_complete.shard_id())),
        Ok(HasShardResponse::absent())
    );
    assert_eq!(
        block_on_ready(client.list_shards(&peer("server"))),
        Ok(vec![])
    );
    assert_eq!(
        block_on_ready(client.get_shard_descriptor(&peer("server"), shard_complete.shard_id())),
        Err(ShardPeerClientError::Transport(TransportError::NotFound))
    );
    assert_eq!(
        block_on_ready(client.stream_shard_objects(
            &peer("server"),
            shard_complete.shard_id(),
            vec![leaf_a.cid().clone()],
        ))
        .unwrap_err(),
        PeerClientError::Transport(TransportError::NotFound)
    );

    // 2. Once flushed, BOTH CompleteCopy and WholeShard advertise cleanly.
    block_on_ready(store.flush()).unwrap();
    seed_objects_and_shard(&host, &[&root_whole], &shard_whole);

    assert_eq!(
        block_on_ready(client.has_shard(&peer("server"), shard_complete.shard_id())),
        Ok(HasShardResponse::complete_replica())
    );
    assert_eq!(
        block_on_ready(client.has_shard(&peer("server"), shard_whole.shard_id())),
        Ok(HasShardResponse::complete_replica())
    );
    let advertised = block_on_ready(client.list_shards(&peer("server"))).unwrap();
    let expected = canonicalize_links([
        shard_complete.shard_id().as_cid().clone(),
        shard_whole.shard_id().as_cid().clone(),
    ]);
    assert_eq!(
        advertised
            .iter()
            .map(|id| id.as_cid().clone())
            .collect::<Vec<_>>(),
        expected
    );

    // 3. Requesting a CID outside M(S) on OP_GET_SHARD_OBJECTS is rejected.
    assert_eq!(
        block_on_ready(client.stream_shard_objects(
            &peer("server"),
            shard_complete.shard_id(),
            vec![root_whole.cid().clone()],
        ))
        .unwrap_err(),
        PeerClientError::Transport(TransportError::Rejected)
    );

    // 4. Local bit-rot (CorruptLocalData) on an owned object immediately stops
    //    advertising shard_complete on BOTH OP_HAS_SHARD and OP_LIST_SHARDS!
    assert!(store.corrupt_stored_object(leaf_a.cid()));
    assert_eq!(
        block_on_ready(client.has_shard(&peer("server"), shard_complete.shard_id())),
        Ok(HasShardResponse::absent())
    );
    assert_eq!(
        block_on_ready(client.list_shards(&peer("server"))),
        Ok(vec![shard_whole.shard_id().clone()])
    );

    // 5. UnknownChildren shard (intact object with unfamiliar envelope version 0x7E)
    //    MUST NOT be advertised even if manually written & flushed to LocalStore!
    let (unk_cid, unk_raw) = encode_unknown_envelope_obj(b"future-envelope-object");
    let unk_built = build_shard(
        ShardFormat::DRAFT_V1,
        vec![ManifestEntry::new(unk_cid.clone(), unk_raw.len() as u64).unwrap()],
        vec![unk_cid.clone()],
        vec![],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    block_on_ready(store.put_object(&unk_cid, Arc::from(unk_raw.as_slice()))).unwrap();
    block_on_ready(store.put_metadata(
        &SHARD_DESCRIPTORS_NAMESPACE,
        unk_built.shard_id().as_canonical_bytes(),
        Arc::from(unk_built.descriptor_bytes()),
    ))
    .unwrap();
    for (page_cid, page_bytes) in unk_built.manifest().pages() {
        block_on_ready(store.put_metadata(
            &SHARD_MANIFEST_PAGES_NAMESPACE,
            page_cid.as_canonical_bytes(),
            Arc::from(page_bytes.as_slice()),
        ))
        .unwrap();
    }
    block_on_ready(
        store.put_metadata(
            &SHARD_RETENTION_NAMESPACE,
            unk_built.shard_id().as_canonical_bytes(),
            Arc::from(
                RetainedShardRecord::new(RetainedShardKind::CompleteCopy)
                    .encode()
                    .as_slice(),
            ),
        ),
    )
    .unwrap();
    block_on_ready(store.flush()).unwrap();

    assert_eq!(
        block_on_ready(client.has_shard(&peer("server"), unk_built.shard_id())),
        Ok(HasShardResponse::absent())
    );
    assert_eq!(
        block_on_ready(client.list_shards(&peer("server"))),
        Ok(vec![shard_whole.shard_id().clone()])
    );

    // 6. Standalone HostPeerHandler rejects OP_ANNOUNCE_SHARD and enforces read-only store.
    let standalone_handler = Arc::new(HostPeerHandler::new(Arc::clone(&store)));
    transport.register_peer(peer("standalone"), standalone_handler);
    assert_eq!(
        block_on_ready(client.announce_shard(&peer("standalone"), shard_whole.shard_id())),
        Err(PeerClientError::Transport(TransportError::Rejected))
    );
    assert_eq!(
        block_on_ready(client.has_shard(&peer("standalone"), shard_whole.shard_id())),
        Ok(HasShardResponse::complete_replica())
    );

    // 7. Pre-flight sub-normative caps rejected locally with ZERO dials.
    transport.clear_recorded_calls();
    assert!(matches!(
        block_on_ready(client.get_shard_descriptor_with_options(
            &peer("server"),
            shard_whole.shard_id(),
            CallOptions::new(DurationNs::from_secs(5), 16),
        )),
        Err(ShardPeerClientError::IncompatibleResponseCap { .. })
    ));
    let sub_chunk_cap =
        shard_object_stream_frame_max_bytes(ObjectBounds::DRAFT_DEFAULT.max_raw_object_bytes) - 1;
    assert!(matches!(
        block_on_ready(client.stream_shard_objects_with_options(
            &peer("server"),
            shard_whole.shard_id(),
            vec![root_whole.cid().clone()],
            StreamOptions::new(
                DurationNs::from_secs(5),
                DurationNs::from_secs(5),
                sub_chunk_cap,
            ),
        )),
        Err(PeerClientError::IncompatibleResponseCap { .. })
    ));
    let foreign_cid = Cid::from_parts(
        CidVersion::from_u8(0x70),
        HashAlgorithm::DRAFT_SHA256,
        &[0x11; 32],
    )
    .unwrap();
    assert!(matches!(
        block_on_ready(client.has_shard(&peer("server"), &ShardId::from_cid(foreign_cid))),
        Err(PeerClientError::UnverifiableCid(_))
    ));
    assert!(
        transport.recorded_calls().is_empty(),
        "pre-flight rejections must never dial the transport"
    );
}

// ===========================================================================
// 3. PeerClient::stream_shard_objects unsolicited / duplicate / integrity
// ===========================================================================

#[test]
fn shard_object_stream_rejects_unsolicited_duplicate_and_corrupt_chunks() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let client = PeerClient::new(Arc::clone(&transport) as Arc<dyn PeerTransport>);

    let leaf1 = encode_obj(&[], b"leaf-1");
    let leaf2 = encode_obj(&[], b"leaf-2");
    let outside = encode_obj(&[], b"not-in-manifest");
    let root = encode_obj(&[leaf1.cid().clone(), leaf2.cid().clone()], b"root");
    let built = build_valid_shard(vec![root.cid().clone()], vec![], &[&root, &leaf1, &leaf2]);

    // Case A: Unsolicited out-of-manifest CID -> MalformedResponse.
    let bad_unsolicited = Arc::new(ScriptedShardPeer::new(&built, &[&outside]));
    transport.register_peer(peer("p-unsol"), bad_unsolicited);
    let mut stream = block_on_ready(client.stream_shard_objects(
        &peer("p-unsol"),
        built.shard_id(),
        vec![leaf1.cid().clone(), leaf2.cid().clone()],
    ))
    .unwrap();
    assert_eq!(
        block_on_ready(stream.next_object()),
        Err(PeerClientError::Transport(
            TransportError::MalformedResponse
        ))
    );

    // Case B: Duplicate CID on same stream -> MalformedResponse.
    let bad_dup = Arc::new(ScriptedShardPeer::new(&built, &[&leaf1, &leaf1]));
    transport.register_peer(peer("p-dup"), bad_dup);
    let mut stream = block_on_ready(client.stream_shard_objects(
        &peer("p-dup"),
        built.shard_id(),
        vec![leaf1.cid().clone(), leaf2.cid().clone()],
    ))
    .unwrap();
    let first = block_on_ready(stream.next_object()).unwrap().unwrap();
    assert_eq!(first.cid, *leaf1.cid());
    assert_eq!(
        block_on_ready(stream.next_object()),
        Err(PeerClientError::Transport(
            TransportError::MalformedResponse
        ))
    );

    // Case C: Bit-flipped object bytes -> IntegrityMismatch.
    let mut flipped = leaf1.raw_bytes().to_vec();
    flipped[0] ^= 0xFF;
    let bad_hash = Arc::new(ScriptedShardPeer::new(&built, &[]));
    bad_hash.set_stream_chunks(vec![Ok(encode_shard_object_stream_frame(
        leaf1.cid(),
        &flipped,
    ))]);
    transport.register_peer(peer("p-corrupt"), bad_hash);
    let mut stream = block_on_ready(client.stream_shard_objects(
        &peer("p-corrupt"),
        built.shard_id(),
        vec![leaf1.cid().clone()],
    ))
    .unwrap();
    assert!(matches!(
        block_on_ready(stream.next_object()),
        Err(PeerClientError::IntegrityMismatch { .. })
    ));
}

// ===========================================================================
// 4. Peer integrity / unsolicited / duplicate failover during shard admission
// ===========================================================================

#[test]
fn peer_integrity_unsolicited_and_duplicate_faults_fail_over_and_resume_missing_only() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let l1 = encode_obj(&[], b"object-one-payload");
    let l2 = encode_obj(&[], b"object-two-payload");
    let l3 = encode_obj(&[], b"object-three-payload");
    let outsider = encode_obj(&[], b"outsider-not-in-shard");
    let root = encode_obj(
        &[l1.cid().clone(), l2.cid().clone(), l3.cid().clone()],
        b"root-payload",
    );
    let built = build_valid_shard(vec![root.cid().clone()], vec![], &[&root, &l1, &l2, &l3]);

    // Honest peer holds the full durable shard.
    let honest_store = Arc::new(MemoryLocalStore::new(10 * 1024 * 1024));
    let honest_host = make_host(
        "honest",
        vec![],
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&honest_store),
        None,
    );
    seed_objects_and_shard(&honest_host, &[&root, &l1, &l2, &l3], &built);
    transport.register_peer(peer("honest"), honest_host.peer_handler());

    // Malicious Peer 1: corrupts descriptor bytes (CID mismatch).
    let mut bad_desc_bytes = built.descriptor_bytes().to_vec();
    bad_desc_bytes[0] ^= 0xFF;
    let mut bad_desc_mut = ScriptedShardPeer::new(&built, &[&root, &l1, &l2, &l3]);
    bad_desc_mut
        .descriptors
        .insert(built.shard_id().clone(), Bytes::from(bad_desc_bytes));
    transport.register_peer(peer("bad-desc"), Arc::new(bad_desc_mut));

    // Malicious Peer 1b: valid descriptor, corrupts manifest page bytes (CID mismatch).
    let mut bad_page_mut = ScriptedShardPeer::new(&built, &[&root, &l1, &l2, &l3]);
    let root_page_cid = built.descriptor().manifest_root().clone();
    let mut bad_page_bytes = bad_page_mut
        .manifest_pages
        .get(&root_page_cid)
        .unwrap()
        .to_vec();
    bad_page_bytes[0] ^= 0xFF;
    bad_page_mut
        .manifest_pages
        .insert(root_page_cid, Bytes::from(bad_page_bytes));
    transport.register_peer(peer("bad-page"), Arc::new(bad_page_mut));

    // Malicious Peer 2: valid descriptor & manifest, streams valid l1, then corrupt l2!
    let mut flipped_l2 = l2.raw_bytes().to_vec();
    *flipped_l2.last_mut().unwrap() ^= 0x01;
    let bad_obj_peer = Arc::new(ScriptedShardPeer::new(&built, &[]));
    bad_obj_peer.set_stream_chunks(vec![
        Ok(encode_shard_object_stream_frame(l1.cid(), l1.raw_bytes())),
        Ok(encode_shard_object_stream_frame(l2.cid(), &flipped_l2)),
    ]);
    transport.register_peer(
        peer("bad-obj"),
        Arc::clone(&bad_obj_peer) as Arc<dyn PeerHandler>,
    );

    // Malicious Peer 3: serves an unsolicited object absent from M(S)!
    let bad_unsol_peer = Arc::new(ScriptedShardPeer::new(&built, &[&outsider]));
    transport.register_peer(
        peer("bad-unsol"),
        Arc::clone(&bad_unsol_peer) as Arc<dyn PeerHandler>,
    );

    // Malicious Peer 4: serves already-accepted duplicate l1!
    let bad_dup_peer = Arc::new(ScriptedShardPeer::new(&built, &[&l1]));
    transport.register_peer(
        peer("bad-dup"),
        Arc::clone(&bad_dup_peer) as Arc<dyn PeerHandler>,
    );

    // Receiver tries bad peers in order before failing over to honest!
    let receiver_store = Arc::new(MemoryLocalStore::new(10 * 1024 * 1024));
    let receiver = make_host(
        "receiver",
        vec![
            peer("bad-desc"),
            peer("bad-page"),
            peer("bad-obj"),
            peer("bad-unsol"),
            peer("bad-dup"),
            peer("honest"),
        ],
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&receiver_store),
        None,
    );

    let opts = ShardAdmissionOptions::new().with_intake_caps(
        ShardIntakeCaps::new()
            .with_max_retries_per_item(6)
            .with_max_total_retries(16),
    );
    let outcome = block_on_ready(receiver.pull_shard_from_peers(built.shard_id(), vec![], &opts))
        .expect("admission must succeed after failing over past all bad peers");

    assert!(outcome.flushed);
    assert!(block_on_ready(receiver.is_shard_durably_retained(built.shard_id())).unwrap());
    assert_eq!(outcome.fetched_missing_objects.len(), 4);
    assert!(outcome.telemetry.cid_integrity_failures >= 3);
    assert_eq!(outcome.telemetry.unsolicited_objects_rejected, 1);
    assert_eq!(outcome.telemetry.duplicate_objects_rejected, 1);

    // All 5 bad peers penalized; honest peer MUST NOT be penalized!
    for bad in ["bad-desc", "bad-page", "bad-obj", "bad-unsol", "bad-dup"] {
        assert!(
            outcome.telemetry.penalized_peers.contains(&peer(bad)),
            "{bad} must be penalized"
        );
    }
    assert!(!outcome.telemetry.penalized_peers.contains(&peer("honest")));

    // Verify resumable transfer: bad-unsol and bad-dup were NOT asked for l1
    // again once l1 was verified and stored from bad-obj's first chunk!
    let unsol_reqs = bad_unsol_peer.seen_requests();
    assert_eq!(unsol_reqs.len(), 1);
    assert!(
        !unsol_reqs[0].cids().contains(l1.cid()),
        "already-verified l1 must not be re-requested on failover"
    );
}

// ===========================================================================
// 5. Publisher quarantine without penalizing honest serving peers
// ===========================================================================

#[test]
fn publisher_fault_quarantines_shard_without_penalizing_honest_serving_peer() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // 1. Build a CID-valid shard with a publisher raw_byte_length lie (+1 byte).
    let leaf = encode_obj(&[], b"honest-object-bytes");
    let lying_entry =
        ManifestEntry::new(leaf.cid().clone(), (leaf.raw_bytes().len() + 1) as u64).unwrap();
    let lying_shard = build_shard(
        ShardFormat::DRAFT_V1,
        vec![lying_entry],
        vec![leaf.cid().clone()],
        vec![],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    // 2. Build a second valid shard on the SAME honest peer to prove the honest
    //    peer stays unpenalized and continues serving other shards cleanly!
    let good_leaf = encode_obj(&[], b"valid-shard-leaf");
    let good_shard = build_valid_shard(vec![good_leaf.cid().clone()], vec![], &[&good_leaf]);

    // 3. Build a third shard with an omitted child (publisher structural fault).
    let omitted_child = encode_obj(&[], b"omitted-child");
    let bad_parent = encode_obj(&[omitted_child.cid().clone()], b"parent-omitting-child");
    let omitted_shard = build_shard(
        ShardFormat::DRAFT_V1,
        vec![manifest_entry(&bad_parent)],
        vec![bad_parent.cid().clone()],
        vec![],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    // Honest serving peer serves CID-valid bytes for all three shards!
    let mut honest_script = ScriptedShardPeer::new(&lying_shard, &[&leaf]);
    honest_script
        .has_shards
        .insert(good_shard.shard_id().clone());
    honest_script.descriptors.insert(
        good_shard.shard_id().clone(),
        Bytes::copy_from_slice(good_shard.descriptor_bytes()),
    );
    for (cid, raw) in good_shard.manifest().pages() {
        honest_script
            .manifest_pages
            .insert(cid.clone(), Bytes::copy_from_slice(raw));
    }
    honest_script
        .has_shards
        .insert(omitted_shard.shard_id().clone());
    honest_script.descriptors.insert(
        omitted_shard.shard_id().clone(),
        Bytes::copy_from_slice(omitted_shard.descriptor_bytes()),
    );
    for (cid, raw) in omitted_shard.manifest().pages() {
        honest_script
            .manifest_pages
            .insert(cid.clone(), Bytes::copy_from_slice(raw));
    }
    let honest_peer = Arc::new(honest_script);
    transport.register_peer(
        peer("honest-server"),
        Arc::clone(&honest_peer) as Arc<dyn PeerHandler>,
    );

    let receiver_store = Arc::new(MemoryLocalStore::new(10 * 1024 * 1024));
    let receiver = make_host(
        "receiver",
        vec![peer("honest-server")],
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&receiver_store),
        Some(
            ShardReplicationConfig::new()
                .with_k_target(2)
                .with_discover_shards_from_peers(false)
                .with_tracked_shards([lying_shard.shard_id().clone()]),
        ),
    );

    // Reconciling lying_shard quarantines it with ZERO peer penalties!
    let report = block_on_ready(receiver.reconcile_shards_once()).unwrap();
    assert_eq!(report.shards_quarantined, 1);
    assert!(
        report.penalized_peers.is_empty(),
        "honest peer serving CID-valid length-mismatch bytes MUST NOT be penalized"
    );
    assert_eq!(
        block_on_ready(receiver.shard_quarantine_record(lying_shard.shard_id()))
            .unwrap()
            .map(|r| r.reason),
        Some(ShardQuarantineReason::EntryByteLengthMismatch)
    );
    // Lying object bytes were discarded pre-storage.
    assert!(!block_on_ready(receiver_store.contains_object(leaf.cid())).unwrap());

    // Subsequent reconciliation issues ZERO wire calls for the quarantined shard!
    transport.clear_recorded_calls();
    let report2 = block_on_ready(receiver.reconcile_shards_once()).unwrap();
    assert_eq!(
        report2.shards[0].action,
        ShardReconciliationAction::Quarantined
    );
    assert!(
        transport.recorded_calls().is_empty(),
        "quarantined shard must emit zero peer traffic"
    );

    // Same honest peer serves omitted-child shard -> quarantined as OmittedChild,
    // still ZERO peer penalties!
    honest_peer.set_stream_chunks(vec![Ok(encode_shard_object_stream_frame(
        bad_parent.cid(),
        bad_parent.raw_bytes(),
    ))]);
    let omitted_err = block_on_ready(receiver.pull_shard_from_peers(
        omitted_shard.shard_id(),
        vec![peer("honest-server")],
        &ShardAdmissionOptions::new(),
    ))
    .unwrap_err();
    assert!(omitted_err.is_quarantined());
    assert!(omitted_err.telemetry().unwrap().penalized_peers.is_empty());
    assert_eq!(
        block_on_ready(receiver.shard_quarantine_record(omitted_shard.shard_id()))
            .unwrap()
            .map(|r| r.reason),
        Some(ShardQuarantineReason::OmittedChild)
    );

    // Same honest peer immediately serves good_shard cleanly during reconciliation!
    honest_peer.set_stream_chunks(vec![Ok(encode_shard_object_stream_frame(
        good_leaf.cid(),
        good_leaf.raw_bytes(),
    ))]);
    receiver.track_shard(good_shard.shard_id().clone()).unwrap();
    let report3 = block_on_ready(receiver.reconcile_shards_once()).unwrap();
    let good_entry = report3
        .shards
        .iter()
        .find(|s| &s.shard_id == good_shard.shard_id())
        .unwrap();
    assert_eq!(good_entry.action, ShardReconciliationAction::Admitted);
    assert!(good_entry.local_complete_after);
    assert!(report3.penalized_peers.is_empty());

    // Direct PeerClient::get_shard_descriptor also classifies post-CID publisher
    // fault cleanly without penalizing the honest peer.
    let mut bad_desc_raw = ShardDescriptor::new(
        ShardDescriptorVersion::DRAFT_V1,
        Cid::from_draft_sha256(b"fake-manifest"),
        vec![leaf.cid().clone()],
        vec![],
        1,
        10,
    )
    .and_then(|d| {
        encode_shard_descriptor(&d, &ShardBounds::DRAFT_DEFAULT, FormatPolicy::AllowDraft)
    })
    .unwrap();
    // Append a trailing garbage byte and compute matching ShardId -> CID matches,
    // post-CID descriptor framing is malformed (Publisher fault!).
    bad_desc_raw.push(0x99);
    let bad_shard_id = ShardId::from_draft_sha256(&bad_desc_raw);
    transport.set_persistent_fault(
        Some(peer("pub-fault")),
        Some(OP_GET_SHARD_DESCRIPTOR),
        FaultAction::ReturnBytes(Bytes::from(bad_desc_raw)),
    );
    let client = PeerClient::new(Arc::clone(&transport) as Arc<dyn PeerTransport>);
    let desc_err =
        block_on_ready(client.get_shard_descriptor(&peer("pub-fault"), &bad_shard_id)).unwrap_err();
    assert!(desc_err.should_quarantine_shard());
    assert!(!desc_err.should_penalize_peer());
    assert!(!desc_err.should_try_another_peer());
}

// ===========================================================================
// 6. Full-copy shard replication, in-place repair, departure repair, release
// ===========================================================================

#[test]
fn full_copy_shard_replication_repair_release_and_whole_dag_default_isolation() {
    let clock = Arc::new(ManualClock::new());
    let shared_transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    // Shared DAG diamond cut into two overlapping shards S1 and S2.
    let diamond = encode_obj(&[], &[0xAB; 2048]);
    let left_leaf = encode_obj(&[], b"left-unique");
    let right_leaf = encode_obj(&[], b"right-unique");
    let left_root = encode_obj(
        &[diamond.cid().clone(), left_leaf.cid().clone()],
        b"left-root",
    );
    let right_root = encode_obj(
        &[diamond.cid().clone(), right_leaf.cid().clone()],
        b"right-root",
    );

    let s1 = build_valid_shard(
        vec![left_root.cid().clone()],
        vec![],
        &[&left_root, &left_leaf, &diamond],
    );
    let s2 = build_valid_shard(
        vec![right_root.cid().clone()],
        vec![],
        &[&right_root, &right_leaf, &diamond],
    );

    let all_peers = vec![peer("h0"), peer("h1"), peer("h2"), peer("h3")];
    let make_cluster_host = |name: &str, k: usize| {
        let store = Arc::new(MemoryLocalStore::new(10 * 1024 * 1024));
        let cfg = ShardReplicationConfig::new()
            .with_k_target(k)
            .with_reconcile_interval(DurationNs::ZERO)
            .with_initial_jitter_max(DurationNs::ZERO)
            .with_wake_jitter_max(DurationNs::ZERO)
            .with_discover_shards_from_peers(true)
            .with_accept_announced_shards(true);
        let host = make_host(
            name,
            all_peers.clone(),
            Arc::clone(&shared_transport),
            Arc::clone(&clock),
            Arc::clone(&store),
            Some(cfg),
        );
        shared_transport.register_peer(peer(name), host.peer_handler());
        (host, store)
    };

    let (h0, _s0) = make_cluster_host("h0", 3);
    let (h1, s1_store) = make_cluster_host("h1", 3);
    let (h2, _s2_store) = make_cluster_host("h2", 3);
    let (h3, _s3_store) = make_cluster_host("h3", 3);

    // Seed both overlapping shards on H0 and announce S1 & S2.
    seed_objects_and_shard(&h0, &[&left_root, &left_leaf, &diamond], &s1);
    seed_objects_and_shard(&h0, &[&right_root, &right_leaf, &diamond], &s2);
    let ann = block_on_ready(h0.announce_shard(s1.shard_id())).unwrap();
    assert_eq!(ann.peers_contacted, 3);
    assert_eq!(ann.peers_accepted, 3);

    // H1 reconciles: discovers S2 via OP_LIST_SHARDS, pulls S1 (3 objects)
    // and then S2 (only 2 objects — shared diamond deduplicated!).
    let r1 = block_on_ready(h1.reconcile_shards_once()).unwrap();
    assert_eq!(r1.shards_admitted, 2);
    assert_eq!(r1.objects_pulled, 5, "3 + 2 (diamond pulled strictly once)");
    assert_eq!(r1.objects_deduplicated, 1, "shared diamond deduplicated");

    // H2 reconciles: pulls both S1 and S2 -> now k = 3 replicas exist on {H0, H1, H2}!
    let r2 = block_on_ready(h2.reconcile_shards_once()).unwrap();
    assert_eq!(r2.shards_admitted, 2);

    // H3 reconciles: observes 3 >= k_target=3 replicas -> pulls ZERO shards!
    let r3 = block_on_ready(h3.reconcile_shards_once()).unwrap();
    assert_eq!(r3.shards_admitted, 0);
    assert!(
        r3.shards
            .iter()
            .all(|s| s.action == ShardReconciliationAction::SufficientReplicas)
    );
    assert!(!block_on_ready(h3.is_shard_durably_retained(s1.shard_id())).unwrap());

    // Local bit-rot on H1's diamond -> H1 repairs S1 in place cleanly!
    assert!(s1_store.corrupt_stored_object(diamond.cid()));
    assert!(!block_on_ready(h1.is_shard_durably_retained(s1.shard_id())).unwrap());
    let repair_rep = block_on_ready(h1.reconcile_shards_once()).unwrap();
    assert!(repair_rep.shards_repaired >= 1);
    assert!(block_on_ready(h1.is_shard_durably_retained(s1.shard_id())).unwrap());
    assert!(block_on_ready(h1.is_shard_durably_retained(s2.shard_id())).unwrap());

    // Simulate H2 permanent departure by unregistering its handler!
    shared_transport.unregister_peer(&peer("h2"));

    // H3 reconciles after H2 departed -> observes 2 < 3 replicas and repairs
    // BOTH S1 and S2 onto H3 (with diamond deduplicated on the second shard)!
    let r3_repair = block_on_ready(h3.reconcile_shards_once()).unwrap();
    assert_eq!(r3_repair.shards_admitted, 2);
    assert_eq!(r3_repair.objects_pulled, 5);
    assert_eq!(r3_repair.objects_deduplicated, 1);
    assert!(block_on_ready(h3.is_shard_durably_retained(s1.shard_id())).unwrap());
    assert!(block_on_ready(h3.is_shard_durably_retained(s2.shard_id())).unwrap());

    // H1 deliberately releases S1 while keeping overlapping S2 -> S1 untracked
    // & suppressed locally, S2 + shared diamond remain intact!
    let rel =
        block_on_ready(h1.release_shard_with_options(s1.shard_id(), &ShardReleaseOptions::new()))
            .unwrap();
    assert_eq!(rel.released_shards, vec![s1.shard_id().clone()]);
    assert_eq!(rel.untracked_shards, vec![s1.shard_id().clone()]);
    assert!(rel.preserved_objects.contains(diamond.cid()));
    assert!(h1.released_shards().contains(s1.shard_id()));
    assert!(!block_on_ready(h1.is_shard_durably_retained(s1.shard_id())).unwrap());
    assert!(block_on_ready(h1.is_shard_durably_retained(s2.shard_id())).unwrap());

    // Reconciling H1 again MUST NOT re-admit released S1, and OP_ANNOUNCE_SHARD
    // for S1 is rejected while suppressed!
    let r1_after = block_on_ready(h1.reconcile_shards_once()).unwrap();
    assert_eq!(r1_after.shards_admitted, 0);
    assert!(!block_on_ready(h1.is_shard_durably_retained(s1.shard_id())).unwrap());
    let ann_client = PeerClient::new(Arc::clone(&shared_transport) as Arc<dyn PeerTransport>);
    assert_eq!(
        block_on_ready(ann_client.announce_shard(&peer("h1"), s1.shard_id())),
        Ok(false)
    );

    // Whole-DAG Stage 2 default isolation check: HostConfig with only
    // ReplicationConfig (shard_replication: None) emits ZERO shard wire ops!
    let dag_transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let dag_store0 = Arc::new(MemoryLocalStore::new(1024 * 1024));
    let dag_store1 = Arc::new(MemoryLocalStore::new(1024 * 1024));
    let dag_cfg0 =
        HostConfig::new(peer("dag-h0")).with_replication(ReplicationConfig::new().with_k_target(2));
    assert!(dag_cfg0.shard_replication.is_none());
    let dag_h0 = Host::new(
        dag_cfg0,
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::for_host_bytes(7, b"dag-h0")),
            TaskGroup::new(Arc::new(TestSpawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&dag_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&dag_store0) as Arc<dyn LocalStore>,
        ),
    );
    let dag_cfg1 = HostConfig::new(peer("dag-h1"))
        .with_known_peers([peer("dag-h0")])
        .with_replication(ReplicationConfig::new().with_k_target(2));
    let dag_h1 = Host::new(
        dag_cfg1,
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::for_host_bytes(7, b"dag-h1")),
            TaskGroup::new(Arc::new(TestSpawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&dag_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&dag_store1) as Arc<dyn LocalStore>,
        ),
    );
    dag_transport.register_peer(peer("dag-h0"), dag_h0.peer_handler());
    block_on_ready(dag_store0.put_object(left_leaf.cid(), Arc::from(left_leaf.raw_bytes())))
        .unwrap();
    block_on_ready(dag_store0.flush()).unwrap();
    assert!(dag_h0.track_root(left_leaf.cid().clone()));

    dag_transport.clear_recorded_calls();
    block_on_ready(dag_h1.reconcile_once()).unwrap();
    assert!(block_on_ready(dag_store1.contains_object(left_leaf.cid())).unwrap());
    for call in dag_transport.recorded_calls() {
        assert!(
            !is_shard_control_operation(&call.op) && !is_shard_payload_operation(&call.op),
            "whole-DAG Stage 2 default must never emit shard wire op {}",
            call.op
        );
    }
}

#[test]
fn shard_reconciliation_respects_budget_preserves_pins_and_blocks_deferred_quarantine_announce() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let pinned_obj = encode_obj(&[], &[0x11; 2048]);
    let big_obj = encode_obj(&[], &[0x22; 4096]);
    let small_obj = encode_obj(&[], &[0x33; 128]);
    let big_shard = build_valid_shard(vec![big_obj.cid().clone()], vec![], &[&big_obj]);
    let small_shard = build_valid_shard(vec![small_obj.cid().clone()], vec![], &[&small_obj]);

    // Publisher-fault shard whose length lies (quarantined in memory when store is full).
    let lying_entry = ManifestEntry::new(
        small_obj.cid().clone(),
        (small_obj.raw_bytes().len() + 2) as u64,
    )
    .unwrap();
    let lying_shard = build_shard(
        ShardFormat::DRAFT_V1,
        vec![lying_entry],
        vec![small_obj.cid().clone()],
        vec![],
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    let server_store = Arc::new(MemoryLocalStore::new(10 * 1024 * 1024));
    let server = make_host(
        "server",
        vec![],
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&server_store),
        None,
    );
    seed_objects_and_shard(&server, &[&big_obj], &big_shard);
    seed_objects_and_shard(&server, &[&small_obj], &small_shard);
    transport.register_peer(peer("server"), server.peer_handler());

    // Receiver has enough room for pinned_obj + small_shard, NOT big_shard!
    let pinned_usage_probe = MemoryLocalStore::new(10 * 1024 * 1024);
    block_on_ready(
        pinned_usage_probe.put_object(pinned_obj.cid(), Arc::from(pinned_obj.raw_bytes())),
    )
    .unwrap();
    block_on_ready(pinned_usage_probe.pin_object(pinned_obj.cid())).unwrap();
    block_on_ready(pinned_usage_probe.flush()).unwrap();
    let pinned_base = block_on_ready(pinned_usage_probe.storage_usage())
        .unwrap()
        .durable_bytes();

    // Give 2048 bytes of free headroom: fits small_shard (~500B), rejects big_shard (>4KiB).
    let receiver_store = Arc::new(MemoryLocalStore::new(pinned_base + 2048));
    block_on_ready(receiver_store.put_object(pinned_obj.cid(), Arc::from(pinned_obj.raw_bytes())))
        .unwrap();
    block_on_ready(receiver_store.pin_object(pinned_obj.cid())).unwrap();
    block_on_ready(receiver_store.flush()).unwrap();

    let receiver = make_host(
        "receiver",
        vec![peer("server")],
        Arc::clone(&transport),
        Arc::clone(&clock),
        Arc::clone(&receiver_store),
        Some(
            ShardReplicationConfig::new()
                .with_k_target(2)
                .with_discover_shards_from_peers(true)
                .with_accept_announced_shards(true),
        ),
    );
    transport.register_peer(peer("receiver"), receiver.peer_handler());

    let report = block_on_ready(receiver.reconcile_shards_once()).unwrap();
    assert!(report.budget_exhausted);
    assert_eq!(
        report.shards_admitted, 1,
        "small shard admits despite big shard overflow"
    );
    assert!(block_on_ready(receiver.is_shard_durably_retained(small_shard.shard_id())).unwrap());
    assert!(!block_on_ready(receiver.is_shard_durably_retained(big_shard.shard_id())).unwrap());
    assert!(block_on_ready(receiver_store.contains_object(pinned_obj.cid())).unwrap());
    assert!(block_on_ready(receiver_store.is_pinned(pinned_obj.cid())).unwrap());
    let usage = block_on_ready(receiver_store.storage_usage()).unwrap();
    assert!(usage.durable_bytes() <= usage.budget_bytes);

    // Fill receiver to exact 100% capacity, trigger deferred in-memory-only
    // quarantine of lying_shard, and confirm OP_ANNOUNCE_SHARD / OP_HAS_SHARD /
    // OP_LIST_SHARDS all reject/exclude it!
    let rem = usage.available_bytes();
    if rem > 0 {
        let filler = vec![0x99u8; rem as usize];
        let filler_cid = Cid::from_draft_sha256(&filler);
        block_on_ready(receiver_store.put_object(&filler_cid, Arc::from(filler))).unwrap();
        block_on_ready(receiver_store.flush()).unwrap();
    }
    let lying_peer = Arc::new(ScriptedShardPeer::new(&lying_shard, &[&small_obj]));
    transport.register_peer(
        peer("lying-peer"),
        Arc::clone(&lying_peer) as Arc<dyn PeerHandler>,
    );
    let q_err = block_on_ready(receiver.pull_shard_from_peers(
        lying_shard.shard_id(),
        vec![peer("lying-peer")],
        &ShardAdmissionOptions::new(),
    ))
    .unwrap_err();
    assert!(q_err.is_quarantined());

    let client = PeerClient::new(Arc::clone(&transport) as Arc<dyn PeerTransport>);
    assert_eq!(
        block_on_ready(client.announce_shard(&peer("receiver"), lying_shard.shard_id())),
        Ok(false),
        "quarantined shard (even deferred in-memory) must be rejected by OP_ANNOUNCE_SHARD"
    );
    assert_eq!(
        block_on_ready(client.has_shard(&peer("receiver"), lying_shard.shard_id())),
        Ok(HasShardResponse::absent())
    );
    assert!(
        !block_on_ready(client.list_shards(&peer("receiver")))
            .unwrap()
            .contains(lying_shard.shard_id())
    );
}
