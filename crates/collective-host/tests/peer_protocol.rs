use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_host::{
    FetchAndStoreError, GetObjectRequest, HostPeerHandler, MAX_GET_OBJECT_REQUEST_BYTES,
    MIN_GET_OBJECT_REQUEST_BYTES, OP_GET_OBJECT, PEER_WIRE_VERSION_DRAFT_V1, Page, PeerClient,
    PeerClientError, PeerWireError, decode_get_object_request,
    decode_get_object_request_with_policy, encode_get_object_request,
    encode_get_object_request_with_policy, encode_get_object_response,
};
use collective_object::{
    Cid, CidVersion, FormatPolicy, HashAlgorithm, ObjectBounds, ObjectError, ObjectKey,
    WriteEncryption,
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

    let cid = Cid::from_draft_sha256(b"page-7-1890");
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

    let public_page = Page::from_text("1890")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    let key = ObjectKey::from_array([0x42; 32]);
    let encrypted_page = Page::from_text("restricted manuscript")
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &key,
            nonce: [0x11; 16],
        })
        .unwrap();

    store_raw(&cedar_store, public_page.cid(), public_page.raw_bytes());
    store_raw(
        &cedar_store,
        encrypted_page.cid(),
        encrypted_page.raw_bytes(),
    );

    transport.register_peer(
        cedar.clone(),
        Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store))),
    );

    let client = PeerClient::new(Arc::clone(&transport));

    // Fetch public object: exact raw stored bytes returned with no outer framing.
    let fetched_pub = block_on_ready(client.get_object(&cedar, public_page.cid())).unwrap();
    assert_eq!(fetched_pub.as_ref(), public_page.raw_bytes());

    // Fetch encrypted object directly into Pine's LocalStore (Cedar never had the key).
    let stored_enc =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, encrypted_page.cid()))
            .unwrap();
    assert_eq!(stored_enc.as_ref(), encrypted_page.raw_bytes());
    assert!(block_on_ready(pine_store.contains_object(encrypted_page.cid())).unwrap());
    assert_eq!(
        block_on_ready(pine_store.get_object(encrypted_page.cid())).unwrap(),
        stored_enc
    );

    // Verified object exceeding local storage budget surfaces FetchAndStoreError::LocalStore.
    let tiny_store = MemoryLocalStore::new(1);
    let cap_err =
        block_on_ready(client.get_object_into_store(&tiny_store, &cedar, public_page.cid()))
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

    let page = Page::from_text("1890")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    store_raw(&cedar_store, page.cid(), page.raw_bytes());
    transport.register_peer(
        cedar.clone(),
        Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store))),
    );

    let client = PeerClient::new(Arc::clone(&transport));

    // Flip 1 bit in the envelope, codec header, and payload bytes respectively.
    let raw = page.raw_bytes();
    for &flip_idx in &[0usize, 2, raw.len() - 1] {
        let mut tampered = raw.to_vec();
        tampered[flip_idx] ^= 0x01;
        let expected_actual = Cid::from_draft_sha256(&tampered);

        transport.inject_next_fault(
            Some(hostile.clone()),
            Some(OP_GET_OBJECT),
            FaultAction::ReturnBytes(Bytes::from(tampered)),
        );

        let err = block_on_ready(client.get_object_into_store(&pine_store, &hostile, page.cid()))
            .unwrap_err();
        assert_eq!(
            err,
            FetchAndStoreError::Peer(PeerClientError::IntegrityMismatch {
                expected: page.cid().clone(),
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
        assert!(!block_on_ready(pine_store.contains_object(page.cid())).unwrap());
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
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, page.cid())).unwrap();
    assert_eq!(verified.as_ref(), page.raw_bytes());
    assert!(block_on_ready(pine_store.contains_object(page.cid())).unwrap());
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
    let page = Page::from_text("options-check")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    let peer = PeerId::from_static(b"oak");

    // Verify idempotent = true and normative max_response_bytes clamping.
    let recorder = Arc::new(RecordingNonEnforcingTransport::new(Bytes::copy_from_slice(
        page.raw_bytes(),
    )));
    let custom_bounds = ObjectBounds {
        max_raw_object_bytes: 1024,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let custom_timeout = DurationNs::from_secs(7);
    let client = PeerClient::new(Arc::clone(&recorder))
        .with_bounds(custom_bounds)
        .with_default_timeout(custom_timeout);

    let fetched = block_on_ready(client.get_object(&peer, page.cid())).unwrap();
    assert_eq!(fetched.as_ref(), page.raw_bytes());
    let opts = recorder.last_opts();
    assert!(opts.idempotent);
    assert_eq!(opts.timeout, custom_timeout);
    assert_eq!(opts.max_response_bytes, 1024);
    assert_eq!(recorder.observed_ops(), vec![OP_GET_OBJECT]);

    // Caller requesting larger max_response_bytes is clamped to normative bound;
    // caller requesting tighter max_response_bytes keeps the tighter cap.
    let loose = CallOptions::new(DurationNs::from_secs(3), usize::MAX).with_idempotent(false);
    block_on_ready(client.get_object_with_options(&peer, page.cid(), loose)).unwrap();
    let loose_seen = recorder.last_opts();
    assert!(loose_seen.idempotent);
    assert_eq!(loose_seen.timeout, DurationNs::from_secs(3));
    assert_eq!(loose_seen.max_response_bytes, 1024);

    let tight = CallOptions::new(DurationNs::from_secs(2), 256);
    block_on_ready(client.get_object_with_options(&peer, page.cid(), tight)).unwrap();
    assert_eq!(recorder.last_opts().max_response_bytes, 256);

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
    let mut fut = pin!(timed_client.get_object(&maple, page.cid()));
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
        block_on_ready(timed_client.get_object_with_options(&maple, page.cid(), cancel_opts)),
        Err(PeerClientError::Transport(TransportError::Cancelled))
    );
    assert!(loopback.recorded_calls().is_empty());

    // In-flight cancellation aborts a stalled request immediately.
    let inflight_cancel = CancellationToken::new();
    let inflight_opts = timed_client
        .default_call_options()
        .with_cancel(inflight_cancel.clone());
    let mut inflight_fut =
        pin!(timed_client.get_object_with_options(&maple, page.cid(), inflight_opts));
    assert!(matches!(inflight_fut.as_mut().poll(&mut cx), Poll::Pending));
    inflight_cancel.cancel();
    assert_eq!(
        inflight_fut.as_mut().poll(&mut cx),
        Poll::Ready(Err(PeerClientError::Transport(TransportError::Cancelled)))
    );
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

    let page = Page::from_text("immutable-local-copy")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    store_raw(&cedar_store, page.cid(), page.raw_bytes());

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
    let valid_req = GetObjectRequest::new(page.cid().clone()).encode();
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
    assert!(block_on_ready(cedar_store.contains_object(page.cid())).unwrap());
    assert_eq!(
        block_on_ready(cedar_store.storage_usage())
            .unwrap()
            .live_bytes(),
        page.raw_bytes().len() as u64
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
    assert!(cedar_store.corrupt_stored_object(page.cid()));
    assert_eq!(
        block_on_ready(transport.request(&cedar, OP_GET_OBJECT, valid_req, opts)),
        Err(TransportError::NotFound)
    );
}
