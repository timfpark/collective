use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_host::{
    ANNOUNCE_ROOT_RESPONSE_BYTES, AnnounceRootRequest, AnnounceRootResponse, FetchAndStoreError,
    GetObjectRequest, HAS_OBJECT_RESPONSE_BYTES, HasObjectRequest, HasObjectResponse,
    HostPeerHandler, LIST_ROOTS_REQUEST_BYTES, ListRootsRequest, ListRootsResponse,
    MAX_GET_OBJECT_REQUEST_BYTES, MAX_HAS_OBJECT_REQUEST_BYTES, MAX_LIST_ROOTS_ENTRIES,
    MIN_GET_OBJECT_REQUEST_BYTES, OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_HAS_OBJECT, OP_LIST_ROOTS,
    PEER_WIRE_VERSION_DRAFT_V1, PeerClient, PeerClientError, PeerWireError,
    decode_announce_root_request, decode_announce_root_response, decode_get_object_request,
    decode_get_object_request_with_policy, decode_has_object_request, decode_has_object_response,
    decode_has_object_response_with_policy, decode_list_roots_request, decode_list_roots_response,
    encode_announce_root_request, encode_announce_root_response, encode_get_object_request,
    encode_get_object_request_with_policy, encode_get_object_response, encode_has_object_request,
    encode_has_object_response, encode_list_roots_request, encode_list_roots_response,
    is_control_operation,
};
use collective_object::{
    BoundKind, Cid, CidVersion, CompressionCodec, EncodedObject, EnvelopeVersion, FormatPolicy,
    HashAlgorithm, LinkOrderViolation, ObjectBounds, ObjectError, ObjectKey, WriteEncryption,
    canonicalize_links, encode_object, encode_uvarint,
};
use collective_runtime::{BoxFuture, CancellationToken, Clock, DurationNs, ManualClock};
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, DEFAULT_MAX_REQUEST_BYTES, FaultAction,
    LoopbackPeerTransport, OperationId, PeerContext, PeerHandler, PeerId, PeerTransport,
    StreamOptions, TransportError, TransportKind,
};

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("future unexpectedly returned Poll::Pending"),
    }
}

fn flag_waker(flag: &Arc<AtomicBool>) -> Waker {
    struct FlagWake(Arc<AtomicBool>);
    impl Wake for FlagWake {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    Waker::from(Arc::new(FlagWake(Arc::clone(flag))))
}

fn assert_send_sync<T: Send + Sync>() {}

fn store_raw(store: &MemoryLocalStore, cid: &Cid, raw: &[u8]) {
    block_on_ready(store.put_object(cid, Arc::from(raw))).expect("put_object must succeed");
    block_on_ready(store.flush()).expect("flush must succeed");
}

fn encode_leaf_object(payload: &[u8], encryption: WriteEncryption<'_>) -> EncodedObject {
    encode_object(
        &[],
        payload,
        CompressionCodec::NONE,
        encryption,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .expect("encode opaque leaf object")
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

struct RecordingNonEnforcingTransport {
    response: Bytes,
    observed_opts: Mutex<Vec<CallOptions>>,
    observed_ops: Mutex<Vec<OperationId>>,
}

impl RecordingNonEnforcingTransport {
    fn new(response: Bytes) -> Self {
        Self {
            response,
            observed_opts: Mutex::new(Vec::new()),
            observed_ops: Mutex::new(Vec::new()),
        }
    }

    fn last_opts(&self) -> CallOptions {
        self.observed_opts
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("expected at least one recorded request")
    }

    fn observed_ops(&self) -> Vec<OperationId> {
        self.observed_ops.lock().unwrap().clone()
    }
}

impl PeerTransport for RecordingNonEnforcingTransport {
    fn request<'a>(
        &'a self,
        _peer: &'a PeerId,
        op: OperationId,
        _payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.observed_ops.lock().unwrap().push(op);
        self.observed_opts.lock().unwrap().push(opts);
        let resp = self.response.clone();
        Box::pin(async move { Ok(resp) })
    }

    fn open_stream<'a>(
        &'a self,
        _peer: &'a PeerId,
        _op: OperationId,
        _payload: Bytes,
        _opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}

#[test]
fn send_sync_and_get_object_wire_codec_canonicality() {
    assert_send_sync::<PeerClient<Arc<LoopbackPeerTransport>>>();
    assert_send_sync::<PeerClient>();
    assert_send_sync::<HostPeerHandler<Arc<MemoryLocalStore>>>();
    assert_send_sync::<HostPeerHandler>();

    let cid = Cid::from_draft_sha256(b"opaque-node-1890");
    let req = GetObjectRequest::new(cid.clone());
    let encoded = encode_get_object_request(&req);
    assert_eq!(encoded[0], PEER_WIRE_VERSION_DRAFT_V1);
    assert_eq!(&encoded[1..], cid.as_canonical_bytes());
    assert!(encoded.len() >= MIN_GET_OBJECT_REQUEST_BYTES);
    assert!(encoded.len() <= MAX_GET_OBJECT_REQUEST_BYTES);
    assert_eq!(decode_get_object_request(&encoded).unwrap(), req);
    assert_eq!(GetObjectRequest::decode(&encoded).unwrap(), req);

    // Durable policy rejects draft peer wire framing on both encode and decode.
    assert_eq!(
        encode_get_object_request_with_policy(&req, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1,
        })
    );
    assert_eq!(
        decode_get_object_request_with_policy(&encoded, FormatPolicy::DurableOnly),
        Err(PeerWireError::DraftNotAllowed {
            version: PEER_WIRE_VERSION_DRAFT_V1,
        })
    );

    // Response pass-through adds zero outer framing.
    let raw = Bytes::from_static(b"exact-raw-object-bytes");
    assert_eq!(encode_get_object_response(raw.clone()), raw);

    // Reject empty, reserved version 0x00, unsupported version, truncated CID,
    // trailing bytes, and oversized requests.
    assert!(matches!(
        decode_get_object_request(&[]),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        decode_get_object_request(&[0x00, 0x81, 0x81, 0x01, 0xAA]),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
    assert_eq!(
        decode_get_object_request(&[0x82, 0x81, 0x81, 0x01, 0xAA]),
        Err(PeerWireError::UnsupportedVersion { version: 0x82 })
    );
    assert!(matches!(
        decode_get_object_request(&encoded[..encoded.len() - 1]),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
    let mut with_trailing = encoded.to_vec();
    with_trailing.push(0x00);
    assert!(matches!(
        decode_get_object_request(&with_trailing),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
    let oversized = vec![PEER_WIRE_VERSION_DRAFT_V1; MAX_GET_OBJECT_REQUEST_BYTES + 1];
    assert_eq!(
        decode_get_object_request(&oversized),
        Err(PeerWireError::TooLarge {
            actual: MAX_GET_OBJECT_REQUEST_BYTES + 1,
            limit: MAX_GET_OBJECT_REQUEST_BYTES,
        })
    );
}

#[test]
fn valid_get_object_round_trip_public_and_encrypted_without_outer_framing() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let cedar = PeerId::from_static(b"cedar");
    let cedar_store = Arc::new(MemoryLocalStore::unlimited());
    let pine_store = MemoryLocalStore::unlimited();

    let public_obj = encode_leaf_object(b"opaque-public-bytes", WriteEncryption::None);
    let key = ObjectKey::from_array([0x42; 32]);
    let encrypted_obj = encode_leaf_object(
        b"opaque-private-bytes",
        WriteEncryption::DraftAeadV1 {
            key: &key,
            nonce: [0x11; 16],
        },
    );

    store_raw(&cedar_store, public_obj.cid(), public_obj.raw_bytes());
    store_raw(&cedar_store, encrypted_obj.cid(), encrypted_obj.raw_bytes());

    transport.register_peer(
        cedar.clone(),
        Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store))),
    );

    let client = PeerClient::new(Arc::clone(&transport));

    // Fetch public object: exact raw stored bytes returned with no outer framing.
    let fetched_pub = block_on_ready(client.get_object(&cedar, public_obj.cid())).unwrap();
    assert_eq!(fetched_pub.as_ref(), public_obj.raw_bytes());

    // Fetch encrypted object directly into Pine's LocalStore (Cedar never had the key).
    let stored_enc =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, encrypted_obj.cid()))
            .unwrap();
    assert_eq!(stored_enc.as_ref(), encrypted_obj.raw_bytes());
    assert!(block_on_ready(pine_store.contains_object(encrypted_obj.cid())).unwrap());
    assert_eq!(
        block_on_ready(pine_store.get_object(encrypted_obj.cid())).unwrap(),
        stored_enc
    );

    // Verified object exceeding local storage budget surfaces FetchAndStoreError::LocalStore.
    let tiny_store = MemoryLocalStore::new(1);
    let cap_err =
        block_on_ready(client.get_object_into_store(&tiny_store, &cedar, public_obj.cid()))
            .unwrap_err();
    assert!(matches!(
        cap_err,
        FetchAndStoreError::LocalStore(LocalStoreError::CapacityExceeded { .. })
    ));

    let calls = transport.recorded_calls();
    assert_eq!(calls.len(), 3);
    assert!(calls.iter().all(|c| c.op == OP_GET_OBJECT));
}

#[test]
fn not_found_on_unretained_local_object_and_foreign_cid() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let cedar = PeerId::from_static(b"cedar");
    let cedar_store = Arc::new(MemoryLocalStore::unlimited());
    let pine_store = MemoryLocalStore::unlimited();

    let handler = Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store)));
    transport.register_peer(cedar.clone(), Arc::clone(&handler) as Arc<dyn PeerHandler>);

    let client = PeerClient::new(Arc::clone(&transport));
    let missing_cid = Cid::from_draft_sha256(b"not-on-cedar");

    let err = block_on_ready(client.get_object_into_store(&pine_store, &cedar, &missing_cid))
        .unwrap_err();
    assert_eq!(
        err,
        FetchAndStoreError::Peer(PeerClientError::Transport(TransportError::NotFound))
    );
    if let FetchAndStoreError::Peer(peer_err) = err {
        assert!(peer_err.is_not_found());
        assert!(peer_err.should_try_another_peer());
        assert!(!peer_err.should_penalize_peer());
        assert!(!peer_err.should_retry_same_peer(true));
    }
    assert!(!block_on_ready(pine_store.contains_object(&missing_cid)).unwrap());

    // A syntactically valid CID with an unfamiliar hash algorithm that the host
    // does not hold yields NotFound (not Rejected) so callers can fail over.
    let foreign_cid = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x82),
        &[0xAB; 48],
    )
    .unwrap();
    let req_bytes = GetObjectRequest::new(foreign_cid).encode();
    let ctx = PeerContext::new(TransportKind::Sim, CancellationToken::new());
    let res = block_on_ready(handler.handle_request(&ctx, OP_GET_OBJECT, req_bytes));
    assert_eq!(res, Err(TransportError::NotFound));
}

#[test]
fn integrity_mismatch_on_single_bit_flip_never_writes_local_store_and_fails_over() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let hostile = PeerId::from_static(b"hostile");
    let cedar = PeerId::from_static(b"cedar");

    let cedar_store = Arc::new(MemoryLocalStore::unlimited());
    let pine_store = MemoryLocalStore::unlimited();

    let leaf = encode_leaf_object(b"opaque-verified-leaf", WriteEncryption::None);
    store_raw(&cedar_store, leaf.cid(), leaf.raw_bytes());
    transport.register_peer(
        cedar.clone(),
        Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store))),
    );

    let client = PeerClient::new(Arc::clone(&transport));

    // Flip 1 bit in the envelope, codec header, and payload bytes respectively.
    let raw = leaf.raw_bytes();
    for &flip_idx in &[0usize, 2, raw.len() - 1] {
        let mut tampered = raw.to_vec();
        tampered[flip_idx] ^= 0x01;
        let expected_actual = Cid::from_draft_sha256(&tampered);

        transport.inject_next_fault(
            Some(hostile.clone()),
            Some(OP_GET_OBJECT),
            FaultAction::ReturnBytes(Bytes::from(tampered)),
        );

        let err = block_on_ready(client.get_object_into_store(&pine_store, &hostile, leaf.cid()))
            .unwrap_err();
        assert_eq!(
            err,
            FetchAndStoreError::Peer(PeerClientError::IntegrityMismatch {
                expected: leaf.cid().clone(),
                actual: expected_actual.clone(),
            })
        );
        if let FetchAndStoreError::Peer(peer_err) = err {
            assert!(peer_err.is_integrity_mismatch());
            assert!(peer_err.should_penalize_peer());
            assert!(peer_err.should_try_another_peer());
            assert!(!peer_err.should_retry_same_peer(true));
        }

        // Corrupt bytes MUST never enter LocalStore under either expected or actual CID.
        assert!(!block_on_ready(pine_store.contains_object(leaf.cid())).unwrap());
        assert!(!block_on_ready(pine_store.contains_object(&expected_actual)).unwrap());
        assert_eq!(
            block_on_ready(pine_store.storage_usage())
                .unwrap()
                .live_bytes(),
            0
        );
    }

    // Fail over to honest peer Cedar -> succeeds and stores verified object.
    let verified =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, leaf.cid())).unwrap();
    assert_eq!(verified.as_ref(), leaf.raw_bytes());
    assert!(block_on_ready(pine_store.contains_object(leaf.cid())).unwrap());
}

#[test]
fn malformed_response_and_oversized_response_rejected_without_storing() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let hostile = PeerId::from_static(b"hostile");
    let pine_store = MemoryLocalStore::unlimited();

    let small_bounds = ObjectBounds {
        max_raw_object_bytes: 64,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let client = PeerClient::new(Arc::clone(&transport)).with_bounds(small_bounds);
    let target_cid = Cid::from_draft_sha256(b"small-object");

    // 1. Transport-level MalformedResponse fault.
    transport.inject_next_fault(
        Some(hostile.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::Fail(TransportError::MalformedResponse),
    );
    let err = block_on_ready(client.get_object_into_store(&pine_store, &hostile, &target_cid))
        .unwrap_err();
    assert_eq!(
        err,
        FetchAndStoreError::Peer(PeerClientError::Transport(
            TransportError::MalformedResponse
        ))
    );
    if let FetchAndStoreError::Peer(peer_err) = err {
        assert!(peer_err.should_penalize_peer());
        assert!(peer_err.should_try_another_peer());
        assert!(!peer_err.should_retry_same_peer(true));
    }

    // 2. Peer returns bytes exceeding normative max_raw_object_bytes (caught by LoopbackPeerTransport).
    let oversized = vec![0x55u8; small_bounds.max_raw_object_bytes + 1];
    let oversized_cid = Cid::from_draft_sha256(&oversized);
    transport.inject_next_fault(
        Some(hostile.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::ReturnBytes(Bytes::from(oversized.clone())),
    );
    let err = block_on_ready(client.get_object_into_store(&pine_store, &hostile, &oversized_cid))
        .unwrap_err();
    assert_eq!(
        err,
        FetchAndStoreError::Peer(PeerClientError::Transport(
            TransportError::MalformedResponse
        ))
    );
    assert!(!block_on_ready(pine_store.contains_object(&oversized_cid)).unwrap());

    // 3. Defense-in-depth: even if a buggy transport ignores opts.max_response_bytes
    // and returns Ok(oversized), PeerClient rejects it as MalformedResponse.
    let buggy_transport = Arc::new(RecordingNonEnforcingTransport::new(Bytes::from(oversized)));
    let defense_client = PeerClient::new(Arc::clone(&buggy_transport)).with_bounds(small_bounds);
    let err =
        block_on_ready(defense_client.get_object_into_store(&pine_store, &hostile, &oversized_cid))
            .unwrap_err();
    assert_eq!(
        err,
        FetchAndStoreError::Peer(PeerClientError::Transport(
            TransportError::MalformedResponse
        ))
    );
    assert!(!block_on_ready(pine_store.contains_object(&oversized_cid)).unwrap());
}

#[test]
fn call_options_enforces_bounds_idempotent_timeout_and_cancellation() {
    let leaf = encode_leaf_object(b"options-check", WriteEncryption::None);
    let peer = PeerId::from_static(b"oak");

    // Verify idempotent = true and normative max_response_bytes clamping.
    let recorder = Arc::new(RecordingNonEnforcingTransport::new(Bytes::copy_from_slice(
        leaf.raw_bytes(),
    )));
    let custom_bounds = ObjectBounds {
        max_raw_object_bytes: 1024,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let custom_timeout = DurationNs::from_secs(7);
    let client = PeerClient::new(Arc::clone(&recorder))
        .with_bounds(custom_bounds)
        .with_default_timeout(custom_timeout);

    let fetched = block_on_ready(client.get_object(&peer, leaf.cid())).unwrap();
    assert_eq!(fetched.as_ref(), leaf.raw_bytes());
    let opts = recorder.last_opts();
    assert!(opts.idempotent);
    assert_eq!(opts.timeout, custom_timeout);
    assert_eq!(opts.max_response_bytes, 1024);
    assert_eq!(recorder.observed_ops(), vec![OP_GET_OBJECT]);

    // Caller requesting larger max_response_bytes is clamped to normative bound;
    // caller requesting a cap below the normative bound is rejected locally before
    // dialing so honest peers serving valid objects are never penalized.
    let loose = CallOptions::new(DurationNs::from_secs(3), usize::MAX).with_idempotent(false);
    block_on_ready(client.get_object_with_options(&peer, leaf.cid(), loose)).unwrap();
    let loose_seen = recorder.last_opts();
    assert!(loose_seen.idempotent);
    assert_eq!(loose_seen.timeout, DurationNs::from_secs(3));
    assert_eq!(loose_seen.max_response_bytes, 1024);

    let calls_before_tight = recorder.observed_ops().len();
    let tight = CallOptions::new(DurationNs::from_secs(2), 256);
    let tight_err =
        block_on_ready(client.get_object_with_options(&peer, leaf.cid(), tight)).unwrap_err();
    assert_eq!(
        tight_err,
        PeerClientError::IncompatibleResponseCap {
            requested: 256,
            normative_limit: 1024,
        }
    );
    assert!(tight_err.is_incompatible_response_cap());
    assert!(!tight_err.should_penalize_peer());
    assert!(!tight_err.should_try_another_peer());
    assert!(!tight_err.should_retry_same_peer(true));
    assert_eq!(recorder.observed_ops().len(), calls_before_tight);

    // Timeout enforcement via ManualClock on a stalling peer.
    let clock = Arc::new(ManualClock::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let maple = PeerId::from_static(b"maple");
    loopback.register_peer(maple.clone(), Arc::new(StallingHandler));
    let timed_client =
        PeerClient::new(Arc::clone(&loopback)).with_default_timeout(DurationNs::from_millis(500));

    let woken = Arc::new(AtomicBool::new(false));
    let waker = flag_waker(&woken);
    let mut cx = Context::from_waker(&waker);
    let mut fut = pin!(timed_client.get_object(&maple, leaf.cid()));
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));

    clock.advance(DurationNs::from_millis(499));
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));

    clock.advance(DurationNs::from_millis(1));
    assert_eq!(
        fut.as_mut().poll(&mut cx),
        Poll::Ready(Err(PeerClientError::Transport(TransportError::TimedOut)))
    );

    // Pre-cancelled token returns Cancelled before issuing any network call.
    loopback.clear_recorded_calls();
    let pre_cancel = CancellationToken::new();
    pre_cancel.cancel();
    let cancel_opts = timed_client.default_call_options().with_cancel(pre_cancel);
    assert_eq!(
        block_on_ready(timed_client.get_object_with_options(&maple, leaf.cid(), cancel_opts)),
        Err(PeerClientError::Transport(TransportError::Cancelled))
    );
    assert!(loopback.recorded_calls().is_empty());

    // In-flight cancellation aborts a stalled request immediately.
    let inflight_cancel = CancellationToken::new();
    let inflight_opts = timed_client
        .default_call_options()
        .with_cancel(inflight_cancel.clone());
    let mut inflight_fut =
        pin!(timed_client.get_object_with_options(&maple, leaf.cid(), inflight_opts));
    assert!(matches!(inflight_fut.as_mut().poll(&mut cx), Poll::Pending));
    inflight_cancel.cancel();
    assert_eq!(
        inflight_fut.as_mut().poll(&mut cx),
        Poll::Ready(Err(PeerClientError::Transport(TransportError::Cancelled)))
    );
}

#[test]
fn public_reads_keep_the_frozen_wire_limit_and_never_dial_for_draft_operations() {
    let peer = PeerId::new("archive");
    let raw = Bytes::from_static(include_bytes!(
        "../../../spec/vectors/public-object-v1/valid/leaf.bin"
    ));
    let cid = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, &raw).unwrap();
    let transport = Arc::new(RecordingNonEnforcingTransport::new(raw.clone()));
    let preview = PeerClient::new(transport.clone());
    let client = preview.clone().with_policy(FormatPolicy::DurableOnly);
    let limit = ObjectBounds::PUBLIC_V1.max_raw_object_bytes;
    block_on_ready(async {
        assert!(matches!(
            preview.get_object(&peer, &cid).await,
            Err(PeerClientError::UnverifiableCid(_))
        ));
        let rejected = PeerClientError::Transport(TransportError::Rejected);
        assert_eq!(client.has_object(&peer, &cid).await, Err(rejected.clone()));
        assert_eq!(client.list_roots(&peer).await, Err(rejected.clone()));
        assert_eq!(client.announce_root(&peer, &cid).await, Err(rejected));
        let cancelled = client.default_call_options();
        cancelled.cancel.cancel();
        assert_eq!(
            client.get_object_with_options(&peer, &cid, cancelled).await,
            Err(PeerClientError::Transport(TransportError::Cancelled))
        );
        let tight = client
            .default_call_options()
            .with_max_response_bytes(limit - 1);
        assert!(
            client
                .get_object_with_options(&peer, &cid, tight)
                .await
                .unwrap_err()
                .is_incompatible_response_cap()
        );
        let bounds = |max_raw_object_bytes| ObjectBounds {
            max_raw_object_bytes,
            ..ObjectBounds::PUBLIC_V1
        };
        assert!(
            client
                .clone()
                .with_bounds(bounds(limit - 1))
                .get_object(&peer, &cid)
                .await
                .unwrap_err()
                .is_incompatible_response_cap()
        );
        assert!(transport.observed_ops().is_empty());
        let loose = client.with_bounds(bounds(usize::MAX));
        let opts = CallOptions::default().with_max_response_bytes(usize::MAX);
        assert_eq!(
            loose
                .get_object_with_options(&peer, &cid, opts)
                .await
                .unwrap(),
            raw
        );
        assert_eq!(transport.observed_ops(), [OP_GET_OBJECT]);
        assert_eq!(transport.last_opts().max_response_bytes, limit);
        assert!(transport.last_opts().idempotent);
    });
}

#[test]
fn unverifiable_cid_rejected_before_network_call() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let cedar = PeerId::from_static(b"cedar");
    let client = PeerClient::new(Arc::clone(&transport));

    let unknown_hash = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x82),
        &[0x11; 32],
    )
    .unwrap();
    let err = block_on_ready(client.get_object(&cedar, &unknown_hash)).unwrap_err();
    assert_eq!(
        err,
        PeerClientError::UnverifiableCid(ObjectError::UnsupportedHashAlgorithm {
            algorithm: HashAlgorithm::from_u8(0x82),
        })
    );
    assert!(!err.should_try_another_peer());
    assert!(!err.should_penalize_peer());
    assert!(!err.should_retry_same_peer(true));

    let unknown_ver = Cid::from_parts(
        CidVersion::from_u8(0x82),
        HashAlgorithm::DRAFT_SHA256,
        &[0x22; 32],
    )
    .unwrap();
    let err = block_on_ready(client.get_object(&cedar, &unknown_ver)).unwrap_err();
    assert_eq!(
        err,
        PeerClientError::UnverifiableCid(ObjectError::UnsupportedCidVersion {
            version: CidVersion::from_u8(0x82),
        })
    );

    let durable_client =
        PeerClient::new(Arc::clone(&transport)).with_policy(FormatPolicy::DurableOnly);
    let draft_cid = Cid::from_draft_sha256(b"draft-bytes");
    let err = block_on_ready(durable_client.get_object(&cedar, &draft_cid)).unwrap_err();
    assert_eq!(
        err,
        PeerClientError::UnverifiableCid(ObjectError::UnsupportedCidVersion {
            version: CidVersion::DRAFT_V1,
        })
    );

    assert!(transport.recorded_calls().is_empty());
}

#[test]
fn inbound_handler_rejects_bad_requests_mutations_streams_and_maps_local_faults() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let cedar = PeerId::from_static(b"cedar");
    let cedar_store = Arc::new(MemoryLocalStore::unlimited());

    let leaf = encode_leaf_object(b"immutable-local-copy", WriteEncryption::None);
    store_raw(&cedar_store, leaf.cid(), leaf.raw_bytes());

    let handler = Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store)));
    transport.register_peer(cedar.clone(), Arc::clone(&handler) as Arc<dyn PeerHandler>);

    let opts = CallOptions::default();

    // 1. Oversized GetObject request (> MAX_GET_OBJECT_REQUEST_BYTES and > DEFAULT_MAX_REQUEST_BYTES).
    let over_op_cap = Bytes::from(vec![
        PEER_WIRE_VERSION_DRAFT_V1;
        MAX_GET_OBJECT_REQUEST_BYTES + 1
    ]);
    assert_eq!(
        block_on_ready(transport.request(&cedar, OP_GET_OBJECT, over_op_cap, opts.clone())),
        Err(TransportError::Rejected)
    );
    let over_edge_cap = Bytes::from(vec![
        PEER_WIRE_VERSION_DRAFT_V1;
        DEFAULT_MAX_REQUEST_BYTES + 1
    ]);
    assert_eq!(
        block_on_ready(transport.request(&cedar, OP_GET_OBJECT, over_edge_cap, opts.clone())),
        Err(TransportError::Rejected)
    );

    // 2. Malformed GetObject payloads.
    let valid_req = GetObjectRequest::new(leaf.cid().clone()).encode();
    let mut trailing = valid_req.to_vec();
    trailing.push(0xFF);
    for malformed in [
        Bytes::new(),
        Bytes::from_static(&[0x00, 0x81, 0x81, 0x01, 0x01]),
        Bytes::from_static(&[0x82, 0x81, 0x81, 0x01, 0x01]),
        valid_req.slice(..valid_req.len() - 1),
        Bytes::from(trailing),
    ] {
        assert_eq!(
            block_on_ready(transport.request(&cedar, OP_GET_OBJECT, malformed, opts.clone())),
            Err(TransportError::Rejected)
        );
    }

    // DurableOnly inbound handler rejects draft wire requests.
    let durable_handler =
        HostPeerHandler::new(Arc::clone(&cedar_store)).with_policy(FormatPolicy::DurableOnly);
    let ctx = PeerContext::new(TransportKind::Sim, CancellationToken::new());
    assert_eq!(
        block_on_ready(durable_handler.handle_request(&ctx, OP_GET_OBJECT, valid_req.clone())),
        Err(TransportError::Rejected)
    );

    // 3. Unknown or mutating operations are rejected and never mutate LocalStore.
    for op_name in [
        "v1.object.put",
        "v1.object.delete",
        "v1.object.pin",
        "v1.admin.flush",
    ] {
        let op = OperationId::try_new(op_name).unwrap();
        assert_eq!(
            block_on_ready(transport.request(&cedar, op, valid_req.clone(), opts.clone())),
            Err(TransportError::Rejected)
        );
    }
    assert!(block_on_ready(cedar_store.contains_object(leaf.cid())).unwrap());
    assert_eq!(
        block_on_ready(cedar_store.storage_usage())
            .unwrap()
            .live_bytes(),
        leaf.raw_bytes().len() as u64
    );

    // 4. Stage 1 inbound streams are rejected.
    assert_eq!(
        block_on_ready(transport.open_stream(
            &cedar,
            OP_GET_OBJECT,
            valid_req.clone(),
            StreamOptions::default()
        ))
        .unwrap_err(),
        TransportError::Rejected
    );

    // 5. Cancelled inbound context yields TransportError::Cancelled.
    let cancelled_token = CancellationToken::new();
    cancelled_token.cancel();
    let cancelled_ctx = PeerContext::new(TransportKind::Sim, cancelled_token);
    assert_eq!(
        block_on_ready(handler.handle_request(&cancelled_ctx, OP_GET_OBJECT, valid_req.clone())),
        Err(TransportError::Cancelled)
    );
    assert_eq!(
        block_on_ready(handler.handle_stream(&cancelled_ctx, OP_GET_OBJECT, valid_req.clone()))
            .unwrap_err(),
        TransportError::Cancelled
    );

    // 6. Transient local I/O error maps to Overloaded (not Rejected).
    cedar_store.inject_next_io_error("simulated disk busy");
    assert_eq!(
        block_on_ready(transport.request(&cedar, OP_GET_OBJECT, valid_req.clone(), opts.clone())),
        Err(TransportError::Overloaded)
    );

    // 7. Local bit-rot (CorruptLocalData) never serves corrupt bytes and maps to NotFound.
    assert!(cedar_store.corrupt_stored_object(leaf.cid()));
    assert_eq!(
        block_on_ready(transport.request(&cedar, OP_GET_OBJECT, valid_req, opts)),
        Err(TransportError::NotFound)
    );
}

#[test]
fn peer_reads_do_not_disclose_protection_or_recovery_failures_as_missing_objects() {
    use collective_storage::protection::scripted::{
        KeyAccess, ScriptedEntropy, ScriptedKeyProvider,
    };
    use collective_storage::{ProtectedMemoryStore, ProtectionCut};

    let keys = Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(7)));
    let owner = ProtectedMemoryStore::new(512, keys.clone());
    owner.create().unwrap();
    let store = owner.store();
    let handler = HostPeerHandler::new(store.clone());
    let ctx = PeerContext::new(TransportKind::Sim, CancellationToken::new());
    let cid = Cid::from_draft_sha256(b"absent");
    for access in [KeyAccess::Busy, KeyAccess::Locked] {
        keys.set_access(access);
        let request = GetObjectRequest::new(cid.clone()).encode();
        assert_eq!(
            block_on_ready(handler.handle_request(&ctx, OP_GET_OBJECT, request)),
            Err(TransportError::Overloaded)
        );
        keys.set_access(KeyAccess::Unlocked);
        owner.recover().unwrap();
    }
    owner.inject_cut(ProtectionCut::AfterFlush);
    assert_eq!(
        block_on_ready(store.flush()),
        Err(LocalStoreError::OutcomeUnknown)
    );
    let request = encode_has_object_request(&HasObjectRequest::new(cid));
    assert_eq!(
        block_on_ready(handler.handle_request(&ctx, OP_HAS_OBJECT, request)),
        Err(TransportError::Overloaded)
    );
}

#[test]
fn sub_normative_response_cap_never_penalizes_honest_peer() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let cedar = PeerId::from_static(b"cedar");
    let cedar_store = Arc::new(MemoryLocalStore::unlimited());
    let pine_store = MemoryLocalStore::unlimited();

    // Valid ~1 KiB object well within the 2 KiB normative raw-object bound.
    let normative_bounds = ObjectBounds {
        max_raw_object_bytes: 2048,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let leaf = encode_object(
        &[],
        &vec![b'x'; 1024],
        CompressionCodec::NONE,
        WriteEncryption::None,
        &normative_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert!(leaf.raw_bytes().len() > 256);
    assert!(leaf.raw_bytes().len() <= normative_bounds.max_raw_object_bytes);

    store_raw(&cedar_store, leaf.cid(), leaf.raw_bytes());
    transport.register_peer(
        cedar.clone(),
        Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store))),
    );

    let client = PeerClient::new(Arc::clone(&transport)).with_bounds(normative_bounds);

    // Requesting the valid 1 KiB object with a 256-byte cap MUST fail locally
    // before dialing with a non-penalizing error (never classifying honest
    // Cedar as MalformedResponse).
    let tight_opts = CallOptions::new(DurationNs::from_secs(5), 256);
    let err = block_on_ready(client.get_object_into_store_with_options(
        &pine_store,
        &cedar,
        leaf.cid(),
        tight_opts,
    ))
    .unwrap_err();
    assert_eq!(
        err,
        FetchAndStoreError::Peer(PeerClientError::IncompatibleResponseCap {
            requested: 256,
            normative_limit: normative_bounds.max_raw_object_bytes,
        })
    );
    assert!(!err.should_penalize_peer());
    assert!(!err.should_try_another_peer());
    assert!(!err.should_retry_same_peer(true));
    assert!(transport.recorded_calls().is_empty());
    assert!(!block_on_ready(pine_store.contains_object(leaf.cid())).unwrap());

    // Fetching the exact same object with normative options succeeds cleanly.
    let stored =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, leaf.cid())).unwrap();
    assert_eq!(stored.as_ref(), leaf.raw_bytes());
    assert!(block_on_ready(pine_store.contains_object(leaf.cid())).unwrap());

    // Genuine protocol violations (exceeding the normative bound or transport
    // framing failure) retain peer penalization.
    let hostile = PeerId::from_static(b"hostile");
    let over_normative = vec![0xABu8; normative_bounds.max_raw_object_bytes + 1];
    let over_cid = Cid::from_draft_sha256(&over_normative);
    transport.inject_next_fault(
        Some(hostile.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::ReturnBytes(Bytes::from(over_normative)),
    );
    let violation = block_on_ready(client.get_object(&hostile, &over_cid)).unwrap_err();
    assert_eq!(
        violation,
        PeerClientError::Transport(TransportError::MalformedResponse)
    );
    assert!(violation.should_penalize_peer());
}

#[test]
fn post_cid_envelope_validation_rejects_malformed_and_over_limit_without_peer_penalty() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let cedar = PeerId::from_static(b"cedar");
    let cedar_store = Arc::new(MemoryLocalStore::unlimited());
    let pine_store = MemoryLocalStore::unlimited();

    let bounds = ObjectBounds {
        max_links: 2,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let client = PeerClient::new(Arc::clone(&transport)).with_bounds(bounds);

    let cid_a = Cid::from_draft_sha256(b"child-a");
    let cid_b = Cid::from_draft_sha256(b"child-b");
    let cid_c = Cid::from_draft_sha256(b"child-c");
    let sorted_three = canonicalize_links([cid_a, cid_b, cid_c]);

    // 1. CID-matching known-version envelope with duplicate links.
    let mut dup_raw = vec![EnvelopeVersion::DRAFT_V1.as_u8()];
    encode_uvarint(2, &mut dup_raw);
    dup_raw.extend_from_slice(sorted_three[0].as_canonical_bytes());
    dup_raw.extend_from_slice(sorted_three[0].as_canonical_bytes());
    dup_raw.extend_from_slice(&[0x81, 0x82, 0x00, 0x00]);
    let dup_cid = Cid::from_draft_sha256(&dup_raw);

    // 2. CID-matching known-version envelope with unsorted links.
    let mut unsorted_raw = vec![EnvelopeVersion::DRAFT_V1.as_u8()];
    encode_uvarint(2, &mut unsorted_raw);
    unsorted_raw.extend_from_slice(sorted_three[1].as_canonical_bytes());
    unsorted_raw.extend_from_slice(sorted_three[0].as_canonical_bytes());
    unsorted_raw.extend_from_slice(&[0x81, 0x82, 0x00, 0x00]);
    let unsorted_cid = Cid::from_draft_sha256(&unsorted_raw);

    // 3. CID-matching known-version envelope exceeding max_links (3 > 2).
    let mut over_links_raw = vec![EnvelopeVersion::DRAFT_V1.as_u8()];
    encode_uvarint(3, &mut over_links_raw);
    for link in &sorted_three {
        over_links_raw.extend_from_slice(link.as_canonical_bytes());
    }
    over_links_raw.extend_from_slice(&[0x81, 0x82, 0x00, 0x00]);
    let over_links_cid = Cid::from_draft_sha256(&over_links_raw);

    // 4. CID-matching known-version envelope with truncated link list / empty object.
    let truncated_raw = vec![EnvelopeVersion::DRAFT_V1.as_u8(), 0x01, 0x81, 0x81];
    let truncated_cid = Cid::from_draft_sha256(&truncated_raw);
    let empty_raw: Vec<u8> = Vec::new();
    let empty_cid = Cid::from_draft_sha256(&empty_raw);

    // 5. CID-matching object with unfamiliar envelope version (0x82).
    let future_ver = EnvelopeVersion::from_u8(0x82);
    let future_raw = vec![future_ver.as_u8(), 0x00, 0x81, 0x82, 0x00, 0x00];
    let future_cid = Cid::from_draft_sha256(&future_raw);

    // 6. CID-matching valid DRAFT_V1 envelope with unfamiliar / malformed opaque
    //    payload_codec header (host MUST keep payload_section opaque and store it).
    let mut opaque_codec_raw = vec![EnvelopeVersion::DRAFT_V1.as_u8(), 0x00];
    opaque_codec_raw.extend_from_slice(&[0x99, 0x98, 0x97, 0x96, 0xDE, 0xAD]);
    let opaque_codec_cid = Cid::from_draft_sha256(&opaque_codec_raw);

    // Seed Cedar's store with all CID-matching objects (MemoryLocalStore only
    // checks raw-byte CID integrity, simulating a peer serving writer-authored bytes).
    for (cid, raw) in [
        (&dup_cid, &dup_raw),
        (&unsorted_cid, &unsorted_raw),
        (&over_links_cid, &over_links_raw),
        (&truncated_cid, &truncated_raw),
        (&empty_cid, &empty_raw),
        (&future_cid, &future_raw),
        (&opaque_codec_cid, &opaque_codec_raw),
    ] {
        store_raw(&cedar_store, cid, raw);
    }
    transport.register_peer(
        cedar.clone(),
        Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store))),
    );

    // Duplicate links -> post-CID InvalidEnvelope, not stored, no peer penalty or retry.
    let err =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, &dup_cid)).unwrap_err();
    assert_eq!(
        err,
        FetchAndStoreError::Peer(PeerClientError::InvalidEnvelope(
            ObjectError::UnsortedOrDuplicateLinks {
                index: 1,
                kind: LinkOrderViolation::Duplicate,
            }
        ))
    );
    assert!(!err.should_penalize_peer());
    assert!(!err.should_try_another_peer());
    assert!(!err.should_retry_same_peer(true));
    if let FetchAndStoreError::Peer(peer_err) = err {
        assert!(peer_err.is_invalid_envelope());
        assert!(peer_err.is_post_cid_error());
        assert!(!peer_err.is_unknown_envelope_version());
    }
    assert!(!block_on_ready(pine_store.contains_object(&dup_cid)).unwrap());

    // Unsorted links -> post-CID InvalidEnvelope, not stored, no peer penalty.
    let err = block_on_ready(client.get_object_into_store(&pine_store, &cedar, &unsorted_cid))
        .unwrap_err();
    assert_eq!(
        err,
        FetchAndStoreError::Peer(PeerClientError::InvalidEnvelope(
            ObjectError::UnsortedOrDuplicateLinks {
                index: 1,
                kind: LinkOrderViolation::Unsorted,
            }
        ))
    );
    assert!(!err.should_penalize_peer());
    assert!(!err.should_try_another_peer());
    assert!(!block_on_ready(pine_store.contains_object(&unsorted_cid)).unwrap());

    // Over-limit link count -> post-CID InvalidEnvelope, not stored, no peer penalty.
    let err = block_on_ready(client.get_object_into_store(&pine_store, &cedar, &over_links_cid))
        .unwrap_err();
    assert_eq!(
        err,
        FetchAndStoreError::Peer(PeerClientError::InvalidEnvelope(
            ObjectError::BoundsExceeded {
                kind: BoundKind::LinkCount,
                actual: 3,
                limit: 2,
            }
        ))
    );
    assert!(!err.should_penalize_peer());
    assert!(!err.should_try_another_peer());
    assert!(!err.should_retry_same_peer(true));
    assert!(!block_on_ready(pine_store.contains_object(&over_links_cid)).unwrap());

    // Truncated known-version envelope & empty object -> InvalidEnvelope, not stored.
    for cid in [&truncated_cid, &empty_cid] {
        let err =
            block_on_ready(client.get_object_into_store(&pine_store, &cedar, cid)).unwrap_err();
        assert!(matches!(
            err,
            FetchAndStoreError::Peer(PeerClientError::InvalidEnvelope(
                ObjectError::MalformedEncoding { .. }
            ))
        ));
        assert!(!err.should_penalize_peer());
        assert!(!err.should_try_another_peer());
        assert!(!block_on_ready(pine_store.contains_object(cid)).unwrap());
    }

    // Unfamiliar envelope version -> distinct UnknownEnvelopeVersion, not stored, no peer penalty.
    let err =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, &future_cid)).unwrap_err();
    assert_eq!(
        err,
        FetchAndStoreError::Peer(PeerClientError::UnknownEnvelopeVersion {
            version: future_ver,
        })
    );
    assert!(!err.should_penalize_peer());
    assert!(!err.should_try_another_peer());
    assert!(!err.should_retry_same_peer(true));
    if let FetchAndStoreError::Peer(peer_err) = err {
        assert!(peer_err.is_unknown_envelope_version());
        assert!(peer_err.is_post_cid_error());
        assert!(!peer_err.is_invalid_envelope());
    }
    assert!(!block_on_ready(pine_store.contains_object(&future_cid)).unwrap());

    // Nothing invalid was written to Pine's store.
    assert_eq!(
        block_on_ready(pine_store.storage_usage())
            .unwrap()
            .live_bytes(),
        0
    );

    // Valid DRAFT_V1 envelope with unfamiliar/opaque payload codec IS accepted
    // and stored verbatim (hosts never inspect payload_codec per ADR 0009).
    let stored =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, &opaque_codec_cid))
            .unwrap();
    assert_eq!(stored.as_ref(), opaque_codec_raw.as_slice());
    assert!(block_on_ready(pine_store.contains_object(&opaque_codec_cid)).unwrap());
}

#[test]
fn stage2_control_wire_codecs_canonicality_bounds_and_op_distinctness() {
    // Control-plane OperationIds are cleanly distinct from OP_GET_OBJECT for
    // ADR 0008 control_traffic_fraction telemetry.
    assert!(!is_control_operation(&OP_GET_OBJECT));
    assert!(is_control_operation(&OP_HAS_OBJECT));
    assert!(is_control_operation(&OP_LIST_ROOTS));
    assert!(is_control_operation(&OP_ANNOUNCE_ROOT));
    assert_ne!(OP_GET_OBJECT, OP_HAS_OBJECT);
    assert_ne!(OP_GET_OBJECT, OP_LIST_ROOTS);
    assert_ne!(OP_GET_OBJECT, OP_ANNOUNCE_ROOT);
    assert_ne!(OP_HAS_OBJECT, OP_LIST_ROOTS);
    assert_ne!(OP_HAS_OBJECT, OP_ANNOUNCE_ROOT);
    assert_ne!(OP_LIST_ROOTS, OP_ANNOUNCE_ROOT);

    let cid_a = Cid::from_draft_sha256(b"root-alpha");
    let cid_b = Cid::from_draft_sha256(b"root-beta");

    // HasObject request & response canonical round-trip.
    let has_req = HasObjectRequest::new(cid_a.clone());
    let has_req_bytes = encode_has_object_request(&has_req);
    assert_eq!(decode_has_object_request(&has_req_bytes).unwrap(), has_req);
    assert_eq!(
        decode_has_object_request(&vec![
            PEER_WIRE_VERSION_DRAFT_V1;
            MAX_HAS_OBJECT_REQUEST_BYTES + 1
        ]),
        Err(PeerWireError::TooLarge {
            actual: MAX_HAS_OBJECT_REQUEST_BYTES + 1,
            limit: MAX_HAS_OBJECT_REQUEST_BYTES,
        })
    );

    for resp in [
        HasObjectResponse::absent(),
        HasObjectResponse::present_partial(),
        HasObjectResponse::present_complete(),
    ] {
        let enc = encode_has_object_response(resp);
        assert_eq!(enc.len(), HAS_OBJECT_RESPONSE_BYTES);
        assert_eq!(decode_has_object_response(&enc).unwrap(), resp);
        assert_eq!(
            decode_has_object_response_with_policy(&enc, FormatPolicy::DurableOnly),
            Err(PeerWireError::DraftNotAllowed {
                version: PEER_WIRE_VERSION_DRAFT_V1,
            })
        );
    }
    // Invalid status flags (complete without present 0x02, or reserved bits) rejected.
    assert!(HasObjectResponse::try_new(false, true).is_err());
    for bad_status in [0x02u8, 0x04, 0xFF] {
        assert!(matches!(
            decode_has_object_response(&[PEER_WIRE_VERSION_DRAFT_V1, bad_status]),
            Err(PeerWireError::MalformedEncoding { .. })
        ));
    }

    // ListRoots request & response canonical round-trip and sort/dup checks.
    let list_req_bytes = encode_list_roots_request();
    assert_eq!(list_req_bytes.len(), LIST_ROOTS_REQUEST_BYTES);
    assert_eq!(
        decode_list_roots_request(&list_req_bytes).unwrap(),
        ListRootsRequest::new()
    );
    assert!(matches!(
        decode_list_roots_request(&[PEER_WIRE_VERSION_DRAFT_V1, 0x00]),
        Err(PeerWireError::TooLarge { .. })
    ));

    let canonical_resp =
        ListRootsResponse::canonicalize([cid_b.clone(), cid_a.clone(), cid_a.clone()])
            .expect("canonicalize roots");
    assert_eq!(canonical_resp.roots().len(), 2);
    let enc_list = encode_list_roots_response(&canonical_resp);
    assert_eq!(
        decode_list_roots_response(&enc_list).unwrap(),
        canonical_resp
    );

    // Unsorted and duplicate ListRootsResponse wire frames must be rejected.
    let sorted = canonical_resp.roots();
    let mut unsorted_wire = vec![PEER_WIRE_VERSION_DRAFT_V1];
    encode_uvarint(2, &mut unsorted_wire);
    unsorted_wire.extend_from_slice(sorted[1].as_canonical_bytes());
    unsorted_wire.extend_from_slice(sorted[0].as_canonical_bytes());
    assert!(matches!(
        decode_list_roots_response(&unsorted_wire),
        Err(PeerWireError::MalformedEncoding { .. })
    ));

    let mut dup_wire = vec![PEER_WIRE_VERSION_DRAFT_V1];
    encode_uvarint(2, &mut dup_wire);
    dup_wire.extend_from_slice(sorted[0].as_canonical_bytes());
    dup_wire.extend_from_slice(sorted[0].as_canonical_bytes());
    assert!(matches!(
        decode_list_roots_response(&dup_wire),
        Err(PeerWireError::MalformedEncoding { .. })
    ));

    let mut over_count_wire = vec![PEER_WIRE_VERSION_DRAFT_V1];
    encode_uvarint((MAX_LIST_ROOTS_ENTRIES + 1) as u64, &mut over_count_wire);
    assert!(matches!(
        decode_list_roots_response(&over_count_wire),
        Err(PeerWireError::MalformedEncoding { .. })
    ));

    // AnnounceRoot request & response canonical round-trip.
    let ann_req = AnnounceRootRequest::new(cid_b);
    let ann_req_bytes = encode_announce_root_request(&ann_req);
    assert_eq!(
        decode_announce_root_request(&ann_req_bytes).unwrap(),
        ann_req
    );
    for accepted in [false, true] {
        let ann_resp = AnnounceRootResponse::new(accepted);
        let enc = encode_announce_root_response(ann_resp);
        assert_eq!(enc.len(), ANNOUNCE_ROOT_RESPONSE_BYTES);
        assert_eq!(decode_announce_root_response(&enc).unwrap(), ann_resp);
    }
    assert!(matches!(
        decode_announce_root_response(&[PEER_WIRE_VERSION_DRAFT_V1, 0x02]),
        Err(PeerWireError::MalformedEncoding { .. })
    ));
}

#[test]
fn stage2_has_object_list_roots_and_announce_root_handler_semantics() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let cedar = PeerId::from_static(b"cedar");
    let cedar_store = Arc::new(MemoryLocalStore::unlimited());

    let handler = Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store)));
    transport.register_peer(cedar.clone(), Arc::clone(&handler) as Arc<dyn PeerHandler>);

    let client = PeerClient::new(Arc::clone(&transport));

    let leaf = encode_leaf_object(b"leaf-bytes", WriteEncryption::None);
    let parent = encode_object(
        &[leaf.cid().clone()],
        b"parent-bytes",
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    // 1. Absent object -> absent.
    assert_eq!(
        block_on_ready(client.has_object(&cedar, leaf.cid())).unwrap(),
        HasObjectResponse::absent()
    );

    // 2. Unflushed (volatile) object -> absent (ADR 0005: only flushed copies count as durable).
    block_on_ready(cedar_store.put_object(leaf.cid(), Arc::from(leaf.raw_bytes()))).unwrap();
    assert_eq!(
        block_on_ready(client.has_object(&cedar, leaf.cid())).unwrap(),
        HasObjectResponse::absent()
    );

    // 3. Flushed parent without child -> present_partial; flushed leaf -> present_complete.
    block_on_ready(cedar_store.delete_object(leaf.cid())).unwrap();
    store_raw(&cedar_store, parent.cid(), parent.raw_bytes());
    assert_eq!(
        block_on_ready(client.has_object(&cedar, parent.cid())).unwrap(),
        HasObjectResponse::present_partial()
    );

    store_raw(&cedar_store, leaf.cid(), leaf.raw_bytes());
    assert_eq!(
        block_on_ready(client.has_object(&cedar, leaf.cid())).unwrap(),
        HasObjectResponse::present_complete()
    );
    assert_eq!(
        block_on_ready(client.has_object(&cedar, parent.cid())).unwrap(),
        HasObjectResponse::present_complete()
    );

    // 4. Intact object with UnknownEnvelopeVersion refuses to claim complete_copy (ADR 0003).
    let future_raw = vec![0x82, 0x00, 0xAA, 0xBB];
    let future_cid = Cid::from_draft_sha256(&future_raw);
    let parent_to_future = encode_object(
        std::slice::from_ref(&future_cid),
        b"links-to-unknown-ver",
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    store_raw(&cedar_store, &future_cid, &future_raw);
    store_raw(
        &cedar_store,
        parent_to_future.cid(),
        parent_to_future.raw_bytes(),
    );
    assert_eq!(
        block_on_ready(client.has_object(&cedar, &future_cid)).unwrap(),
        HasObjectResponse::present_partial()
    );
    assert_eq!(
        block_on_ready(client.has_object(&cedar, parent_to_future.cid())).unwrap(),
        HasObjectResponse::present_partial()
    );

    // 5. Local bit-rot reports absent (never claims a corrupt copy is a valid replica).
    assert!(cedar_store.corrupt_stored_object(leaf.cid()));
    assert_eq!(
        block_on_ready(client.has_object(&cedar, leaf.cid())).unwrap(),
        HasObjectResponse::absent()
    );
    assert_eq!(
        block_on_ready(client.has_object(&cedar, parent.cid())).unwrap(),
        HasObjectResponse::present_partial()
    );

    // 6. Standalone HostPeerHandler returns empty ListRoots and rejects AnnounceRoot
    //    without ever mutating LocalStore.
    let usage_before = block_on_ready(cedar_store.storage_usage()).unwrap();
    assert_eq!(block_on_ready(client.list_roots(&cedar)).unwrap(), vec![]);
    assert_eq!(
        block_on_ready(client.announce_root(&cedar, parent.cid())),
        Err(PeerClientError::Transport(TransportError::Rejected))
    );
    assert_eq!(
        block_on_ready(cedar_store.storage_usage()).unwrap(),
        usage_before
    );
}

#[test]
fn stage2_standalone_handler_mixed_durable_and_volatile_per_cid_checks() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let source = PeerId::from_static(b"source");
    let cedar = PeerId::from_static(b"cedar");
    let source_store = Arc::new(MemoryLocalStore::unlimited());
    let cedar_store = Arc::new(MemoryLocalStore::unlimited());

    transport.register_peer(
        source.clone(),
        Arc::new(HostPeerHandler::new(Arc::clone(&source_store))),
    );
    transport.register_peer(
        cedar.clone(),
        Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store))),
    );
    let client = PeerClient::new(Arc::clone(&transport));

    let durable_a = encode_leaf_object(b"durable-object-a", WriteEncryption::None);
    let volatile_b = encode_leaf_object(b"volatile-object-b", WriteEncryption::None);
    let volatile_child = encode_leaf_object(b"volatile-child-c", WriteEncryption::None);
    let flushed_parent = encode_object(
        &[volatile_child.cid().clone()],
        b"flushed-parent-p",
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    // Seed source so we can also write into cedar_store via PeerClient::get_object_into_store.
    store_raw(&source_store, volatile_b.cid(), volatile_b.raw_bytes());

    // Flush durable_a and flushed_parent on cedar (so durable_object_bytes > 0).
    store_raw(&cedar_store, durable_a.cid(), durable_a.raw_bytes());
    store_raw(
        &cedar_store,
        flushed_parent.cid(),
        flushed_parent.raw_bytes(),
    );

    // Put volatile_b via PeerClient::get_object_into_store (NO flush) and put
    // volatile_child directly into cedar_store (NO flush).
    block_on_ready(client.get_object_into_store(&*cedar_store, &source, volatile_b.cid())).unwrap();
    block_on_ready(
        cedar_store.put_object(volatile_child.cid(), Arc::from(volatile_child.raw_bytes())),
    )
    .unwrap();

    // Even though cedar_store.durable_object_bytes > 0, OP_HAS_OBJECT MUST NOT
    // report volatile_b as present or flushed_parent as complete_copy!
    assert_eq!(
        block_on_ready(client.has_object(&cedar, durable_a.cid())).unwrap(),
        HasObjectResponse::present_complete()
    );
    assert_eq!(
        block_on_ready(client.has_object(&cedar, volatile_b.cid())).unwrap(),
        HasObjectResponse::absent()
    );
    assert_eq!(
        block_on_ready(client.has_object(&cedar, volatile_child.cid())).unwrap(),
        HasObjectResponse::absent()
    );
    assert_eq!(
        block_on_ready(client.has_object(&cedar, flushed_parent.cid())).unwrap(),
        HasObjectResponse::present_partial()
    );

    // Corrupting durable_a and repairing via live put without flush still reports absent.
    assert!(cedar_store.corrupt_stored_object(durable_a.cid()));
    block_on_ready(cedar_store.put_object(durable_a.cid(), Arc::from(durable_a.raw_bytes())))
        .unwrap();
    assert_eq!(
        block_on_ready(client.has_object(&cedar, durable_a.cid())).unwrap(),
        HasObjectResponse::absent()
    );

    // After flush(), all objects become crash-durable and complete.
    block_on_ready(cedar_store.flush()).unwrap();
    assert_eq!(
        block_on_ready(client.has_object(&cedar, durable_a.cid())).unwrap(),
        HasObjectResponse::present_complete()
    );
    assert_eq!(
        block_on_ready(client.has_object(&cedar, volatile_b.cid())).unwrap(),
        HasObjectResponse::present_complete()
    );
    assert_eq!(
        block_on_ready(client.has_object(&cedar, flushed_parent.cid())).unwrap(),
        HasObjectResponse::present_complete()
    );
}
