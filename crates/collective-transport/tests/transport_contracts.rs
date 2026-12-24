use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::io;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_runtime::{
    BoxFuture, CancellationToken, Clock, DurationNs, InstantNs, ManualClock, TaskAbortHandle,
    TaskSpawner, TimeoutError, bounded_channel,
};
use collective_transport::{
    AcceptedStream, AsyncRead, AsyncWrite, BoxAsyncStream, BoxChunkStream, CallKind, CallOptions,
    DEFAULT_MAX_REQUEST_BYTES, EndpointDescriptor, EndpointTransport, FaultAction,
    InvalidOperationId, InvalidPeerId, LoopbackPeerTransport, MAX_OPERATION_ID_BYTES,
    MAX_PEER_ID_BYTES, OperationId, PeerContext, PeerHandler, PeerId, PeerTransport,
    PeerTransportBackend, ReachabilityMode, RecordedCall, RouterConfigError, RoutingPolicy,
    StreamDialer, StreamListener, StreamOptions, TransportError, TransportKind, TransportRouter,
    box_async_stream,
};
use futures_core::Stream;

// ---------------------------------------------------------------------------
// Minimal deterministic single-threaded test executor (zero Tokio, zero HashMap)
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
struct TestExecutor {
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

impl TestExecutor {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(ExecState {
                next_id: 0,
                tasks: BTreeMap::new(),
                ready: VecDeque::new(),
            })),
        }
    }

    fn spawn(&self, fut: impl Future<Output = ()> + Send + 'static) {
        let _ = self.spawn_boxed(Box::pin(fut)).unwrap();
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
                    self.state.lock().unwrap().tasks.remove(&id);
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

    fn block_on<F: Future>(&self, fut: F) -> F::Output {
        struct FlagWake(AtomicBool);
        impl Wake for FlagWake {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let mut fut = pin!(fut);
        let woken = Arc::new(FlagWake(AtomicBool::new(true)));
        let root_waker = Waker::from(Arc::clone(&woken));
        loop {
            self.run_until_stalled();
            woken.0.store(false, Ordering::SeqCst);
            let mut cx = Context::from_waker(&root_waker);
            if let Poll::Ready(output) = fut.as_mut().poll(&mut cx) {
                return output;
            }
            self.run_until_stalled();
            if !woken.0.load(Ordering::SeqCst) {
                panic!("test future stalled with no runnable tasks");
            }
        }
    }
}

impl TaskSpawner for TestExecutor {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, collective_runtime::SpawnError> {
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

fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
    let waker = Waker::noop().clone();
    let mut cx = Context::from_waker(&waker);
    Pin::new(fut).poll(&mut cx)
}

// ---------------------------------------------------------------------------
// Reusable test handlers
// ---------------------------------------------------------------------------

const OP_GET_OBJECT: OperationId = OperationId::from_static("v1.object.get");
const OP_STREAM_SHARD: OperationId = OperationId::from_static("v1.shard.stream");
const OP_ANNOUNCE: OperationId = OperationId::from_static("v1.peer.announce");

struct ObservedContext {
    peer_id: Option<PeerId>,
    transport: TransportKind,
    cancel: CancellationToken,
}

struct EchoHandler {
    prefix: &'static [u8],
    chunks: Vec<collective_transport::Bytes>,
    seen_contexts: Arc<Mutex<Vec<ObservedContext>>>,
}

impl EchoHandler {
    fn new(prefix: &'static [u8], chunks: Vec<collective_transport::Bytes>) -> Self {
        Self {
            prefix,
            chunks,
            seen_contexts: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl PeerHandler for EchoHandler {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        payload: collective_transport::Bytes,
    ) -> BoxFuture<'a, Result<collective_transport::Bytes, TransportError>> {
        self.seen_contexts.lock().unwrap().push(ObservedContext {
            peer_id: ctx.peer_id().cloned(),
            transport: ctx.transport(),
            cancel: ctx.cancel().clone(),
        });
        let mut out = Vec::with_capacity(self.prefix.len() + payload.len());
        out.extend_from_slice(self.prefix);
        out.extend_from_slice(&payload);
        Box::pin(async move { Ok(collective_transport::Bytes::from(out)) })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        _payload: collective_transport::Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.seen_contexts.lock().unwrap().push(ObservedContext {
            peer_id: ctx.peer_id().cloned(),
            transport: ctx.transport(),
            cancel: ctx.cancel().clone(),
        });
        let items: Vec<Result<collective_transport::Bytes, TransportError>> =
            self.chunks.iter().cloned().map(Ok).collect();
        Box::pin(async move { Ok(BoxChunkStream::from_chunks(items)) })
    }
}

struct PendingHandler {
    observed_cancel: Arc<Mutex<Option<CancellationToken>>>,
}

impl PendingHandler {
    fn new() -> Self {
        Self {
            observed_cancel: Arc::new(Mutex::new(None)),
        }
    }
}

impl PeerHandler for PendingHandler {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        _payload: collective_transport::Bytes,
    ) -> BoxFuture<'a, Result<collective_transport::Bytes, TransportError>> {
        *self.observed_cancel.lock().unwrap() = Some(ctx.cancel().clone());
        Box::pin(core::future::pending())
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        _payload: collective_transport::Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        *self.observed_cancel.lock().unwrap() = Some(ctx.cancel().clone());
        Box::pin(core::future::pending())
    }
}

// ---------------------------------------------------------------------------
// 1. Addressing, identifiers, options, and context
// ---------------------------------------------------------------------------

#[test]
fn addressing_identifiers_and_reachability_contracts() {
    assert_eq!(PeerId::try_new(Vec::new()), Err(InvalidPeerId::Empty));
    assert_eq!(
        PeerId::try_new(vec![0xab; MAX_PEER_ID_BYTES + 1]),
        Err(InvalidPeerId::TooLong {
            len: MAX_PEER_ID_BYTES + 1,
            max: MAX_PEER_ID_BYTES,
        })
    );

    let p1 = PeerId::from_u64(1);
    let p2 = PeerId::from_u64(2);
    let p256 = PeerId::from_u64(256);
    assert!(p1 < p2 && p2 < p256);
    assert_eq!(p1.to_string(), "0000000000000001");
    assert_eq!(
        PeerId::from_static(b"\xde\xad\xbe\xef").to_string(),
        "deadbeef"
    );
    assert_eq!(PeerId::try_from(&b"pine"[..]).unwrap().len(), 4);
    assert!(!p1.is_empty());

    let mut peers = BTreeSet::new();
    peers.insert(p256.clone());
    peers.insert(p1.clone());
    peers.insert(p2.clone());
    let ordered: Vec<PeerId> = peers.into_iter().collect();
    assert_eq!(ordered, vec![p1, p2, p256]);

    // OperationId canonical validation and static/dynamic equality.
    let dynamic_get = OperationId::try_new("v1.object.get").unwrap();
    assert_eq!(OP_GET_OBJECT, dynamic_get);
    assert_eq!(OP_GET_OBJECT.to_string(), "v1.object.get");
    assert_eq!(OperationId::try_new(""), Err(InvalidOperationId::Empty));
    assert_eq!(
        OperationId::try_new("a".repeat(MAX_OPERATION_ID_BYTES + 1)),
        Err(InvalidOperationId::TooLong {
            len: MAX_OPERATION_ID_BYTES + 1,
            max: MAX_OPERATION_ID_BYTES,
        })
    );
    for invalid in [
        "UPPER",
        "v1/object",
        "v1..get",
        ".leading",
        "-leading",
        "has space",
        "obj?",
    ] {
        assert_eq!(
            OperationId::try_new(invalid),
            Err(InvalidOperationId::InvalidFormat),
            "expected `{invalid}` to be rejected"
        );
    }

    // Opaque EndpointDescriptor preserves arbitrary bytes untouched.
    let ep_direct = EndpointDescriptor::from_static(TransportKind::DirectTcp, b"127.0.0.1:8080");
    let ep_tor = EndpointDescriptor::from_static(TransportKind::Tor, b"example.onion:443");
    let ep_custom = EndpointDescriptor::from_static(TransportKind::Custom(42), b"\x00\xffquic");
    assert_eq!(ep_direct.kind(), TransportKind::DirectTcp);
    assert_eq!(ep_tor.as_bytes(), b"example.onion:443");
    assert_eq!(ep_custom.kind().to_string(), "custom(42)");
    assert_ne!(ep_direct, ep_tor);

    // Coarse host reachability capability.
    assert!(ReachabilityMode::PublicDirect.accepts_inbound());
    assert!(!ReachabilityMode::NatRestricted.accepts_inbound());
    assert!(ReachabilityMode::TorEnabled.accepts_inbound());

    // Transport-neutral PeerContext.
    let root_cancel = CancellationToken::new();
    let ctx = PeerContext::authenticated(
        PeerId::from_static(b"pine"),
        TransportKind::Tor,
        root_cancel.child_token(),
    );
    assert_eq!(ctx.peer_id(), Some(&PeerId::from_static(b"pine")));
    assert_eq!(ctx.transport(), TransportKind::Tor);
    assert!(!ctx.is_cancelled());
    root_cancel.cancel();
    assert!(ctx.is_cancelled());
}

// ---------------------------------------------------------------------------
// 2. Unified seven-variant TransportError semantics (ADR 0006)
// ---------------------------------------------------------------------------

#[test]
fn transport_error_seven_variant_retry_failover_and_penalty_semantics() {
    assert_eq!(TransportError::ALL.len(), 7);
    assert_eq!(
        TransportError::from(TimeoutError::new(InstantNs::from_nanos(10))),
        TransportError::TimedOut
    );

    let expected = [
        // (variant, retry_same_if_idempotent, try_another_peer, penalize_peer, is_cancelled)
        (TransportError::NotFound, false, true, false, false),
        (TransportError::Unreachable, true, true, false, false),
        (TransportError::TimedOut, true, true, false, false),
        (TransportError::Cancelled, false, false, false, true),
        (TransportError::Overloaded, true, true, false, false),
        (TransportError::Rejected, false, false, false, false),
        (TransportError::MalformedResponse, false, true, true, false),
    ];

    for (err, retryable, failover, penalize, cancelled) in expected {
        assert!(!err.to_string().is_empty());
        assert_eq!(err.is_retryable_same_peer(), retryable, "{err:?}");
        assert_eq!(err.should_retry_same_peer(true), retryable, "{err:?}");
        // Non-idempotent requests are never retried automatically.
        assert!(!err.should_retry_same_peer(false), "{err:?}");
        assert_eq!(err.should_try_another_peer(), failover, "{err:?}");
        assert_eq!(err.should_penalize_peer(), penalize, "{err:?}");
        assert_eq!(err.is_cancelled(), cancelled, "{err:?}");
    }
}

// ---------------------------------------------------------------------------
// 3. TransportRouter policy enforcement, Tor-only isolation, and fallback
// ---------------------------------------------------------------------------

#[test]
fn router_tor_only_structurally_blocks_direct_backends_and_endpoints() {
    let exec = TestExecutor::new();
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new());
    let cedar = PeerId::from_static(b"cedar");
    let direct_only_peer = PeerId::from_static(b"oak");
    let unknown_peer = PeerId::from_static(b"ghost");

    let tor_loopback = Arc::new(
        LoopbackPeerTransport::new(Arc::clone(&clock)).with_transport_kind(TransportKind::Tor),
    );
    tor_loopback.register_peer(
        cedar.clone(),
        Arc::new(EchoHandler::new(
            b"tor:",
            vec![collective_transport::Bytes::from_static(b"tor-chunk")],
        )),
    );
    let direct_loopback = Arc::new(
        LoopbackPeerTransport::new(Arc::clone(&clock))
            .with_transport_kind(TransportKind::DirectTcp),
    );

    let router = TransportRouter::tor_only(Arc::clone(&clock));
    assert_eq!(router.reachability(), ReachabilityMode::TorEnabled);
    assert!(router.accepts_inbound());

    // Registering a DirectTcp backend on a Tor-only router is structurally refused.
    assert_eq!(
        router.register_backend(Arc::new(PeerTransportBackend::new(
            TransportKind::DirectTcp,
            Arc::clone(&direct_loopback),
        ))),
        Err(RouterConfigError::DisallowedTransport(
            TransportKind::DirectTcp
        ))
    );

    // Registering the Tor backend succeeds once and rejects duplicates.
    let tor_backend: Arc<dyn EndpointTransport> = Arc::new(PeerTransportBackend::new(
        TransportKind::Tor,
        Arc::clone(&tor_loopback),
    ));
    router.register_backend(Arc::clone(&tor_backend)).unwrap();
    assert_eq!(
        router.register_backend(tor_backend),
        Err(RouterConfigError::DuplicateBackend(TransportKind::Tor))
    );
    assert_eq!(router.registered_kinds(), vec![TransportKind::Tor]);

    // Cedar advertises both DirectTcp and Tor; Tor-only resolves ONLY Tor.
    router.set_peer_endpoints(
        cedar.clone(),
        vec![
            EndpointDescriptor::from_static(TransportKind::DirectTcp, b"198.51.100.10:9000"),
            EndpointDescriptor::from_static(TransportKind::Tor, b"cedar.onion:9000"),
        ],
    );
    // Oak advertises only DirectTcp; Tor-only resolves ZERO endpoints.
    router.set_peer_endpoints(
        direct_only_peer.clone(),
        vec![EndpointDescriptor::from_static(
            TransportKind::DirectTcp,
            b"198.51.100.20:9000",
        )],
    );

    assert_eq!(
        router.resolve_endpoints(&cedar),
        vec![EndpointDescriptor::from_static(
            TransportKind::Tor,
            b"cedar.onion:9000"
        )]
    );
    assert!(router.resolve_endpoints(&direct_only_peer).is_empty());
    assert!(router.resolve_endpoints(&unknown_peer).is_empty());

    let transport: Arc<dyn PeerTransport> = Arc::new(router);

    exec.block_on(async {
        // Direct-only peer is Unreachable (never leaks clearnet dial).
        assert_eq!(
            transport
                .request(
                    &direct_only_peer,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::from_static(b"p1"),
                    CallOptions::default().with_idempotent(true),
                )
                .await,
            Err(TransportError::Unreachable)
        );
        assert_eq!(
            transport
                .open_stream(
                    &direct_only_peer,
                    OP_STREAM_SHARD,
                    collective_transport::Bytes::from_static(b"s1"),
                    StreamOptions::default(),
                )
                .await
                .unwrap_err(),
            TransportError::Unreachable
        );

        // Unknown peer is Unreachable.
        assert_eq!(
            transport
                .request(
                    &unknown_peer,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::from_static(b"p1"),
                    CallOptions::default().with_idempotent(true),
                )
                .await,
            Err(TransportError::Unreachable)
        );

        // Dual-endpoint Cedar routes strictly over Tor.
        let resp = transport
            .request(
                &cedar,
                OP_GET_OBJECT,
                collective_transport::Bytes::from_static(b"p1"),
                CallOptions::default().with_idempotent(true),
            )
            .await
            .unwrap();
        assert_eq!(resp, collective_transport::Bytes::from_static(b"tor:p1"));

        let stream = transport
            .open_stream(
                &cedar,
                OP_STREAM_SHARD,
                collective_transport::Bytes::from_static(b"s1"),
                StreamOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            stream.collect_bounded(64).await.unwrap(),
            collective_transport::Bytes::from_static(b"tor-chunk")
        );
    });

    assert!(direct_loopback.recorded_calls().is_empty());
    assert_eq!(tor_loopback.recorded_calls().len(), 2);
}

#[test]
fn router_dual_transport_preference_and_idempotency_gated_fallback() {
    let exec = TestExecutor::new();
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new());
    let cedar = PeerId::from_static(b"cedar");

    let direct_loopback = Arc::new(
        LoopbackPeerTransport::new(Arc::clone(&clock))
            .with_transport_kind(TransportKind::DirectTcp),
    );
    let tor_loopback = Arc::new(
        LoopbackPeerTransport::new(Arc::clone(&clock)).with_transport_kind(TransportKind::Tor),
    );
    direct_loopback.register_peer(
        cedar.clone(),
        Arc::new(EchoHandler::new(
            b"direct:",
            vec![collective_transport::Bytes::from_static(b"direct-stream")],
        )),
    );
    tor_loopback.register_peer(
        cedar.clone(),
        Arc::new(EchoHandler::new(
            b"tor:",
            vec![collective_transport::Bytes::from_static(b"tor-stream")],
        )),
    );

    let router = TransportRouter::new(
        RoutingPolicy::dual_prefer_direct(),
        ReachabilityMode::NatRestricted,
        clock,
    );
    assert!(!router.accepts_inbound());
    router
        .register_backend(Arc::new(PeerTransportBackend::new(
            TransportKind::DirectTcp,
            Arc::clone(&direct_loopback),
        )))
        .unwrap();
    router
        .register_backend(Arc::new(PeerTransportBackend::new(
            TransportKind::Tor,
            Arc::clone(&tor_loopback),
        )))
        .unwrap();

    // Add Tor first, DirectTcp second; policy order still prefers DirectTcp.
    router.add_peer_endpoint(
        cedar.clone(),
        EndpointDescriptor::from_static(TransportKind::Tor, b"cedar.onion:9000"),
    );
    router.add_peer_endpoint(
        cedar.clone(),
        EndpointDescriptor::from_static(TransportKind::DirectTcp, b"198.51.100.10:9000"),
    );
    assert_eq!(
        router.resolve_endpoints(&cedar),
        vec![
            EndpointDescriptor::from_static(TransportKind::DirectTcp, b"198.51.100.10:9000"),
            EndpointDescriptor::from_static(TransportKind::Tor, b"cedar.onion:9000"),
        ]
    );

    exec.block_on(async {
        // 1. DirectTcp succeeds when reachable.
        let resp = router
            .request(
                &cedar,
                OP_GET_OBJECT,
                collective_transport::Bytes::from_static(b"p1"),
                CallOptions::default().with_idempotent(true),
            )
            .await
            .unwrap();
        assert_eq!(resp, collective_transport::Bytes::from_static(b"direct:p1"));
        assert!(tor_loopback.recorded_calls().is_empty());

        // 2. DirectTcp returns Unreachable on idempotent call -> falls back to Tor.
        direct_loopback.inject_next_fault(
            Some(cedar.clone()),
            Some(OP_GET_OBJECT),
            FaultAction::Fail(TransportError::Unreachable),
        );
        let resp = router
            .request(
                &cedar,
                OP_GET_OBJECT,
                collective_transport::Bytes::from_static(b"p2"),
                CallOptions::default().with_idempotent(true),
            )
            .await
            .unwrap();
        assert_eq!(resp, collective_transport::Bytes::from_static(b"tor:p2"));
        assert_eq!(tor_loopback.recorded_calls().len(), 1);

        // 3. DirectTcp returns Unreachable on NON-idempotent call -> does NOT fall back.
        direct_loopback.inject_next_fault(
            Some(cedar.clone()),
            Some(OP_ANNOUNCE),
            FaultAction::Fail(TransportError::Unreachable),
        );
        assert_eq!(
            router
                .request(
                    &cedar,
                    OP_ANNOUNCE,
                    collective_transport::Bytes::from_static(b"new-root"),
                    CallOptions::default().with_idempotent(false),
                )
                .await,
            Err(TransportError::Unreachable)
        );
        assert_eq!(tor_loopback.recorded_calls().len(), 1);

        // 4. Non-Unreachable errors (NotFound, MalformedResponse, Rejected) do NOT fall back.
        for err in [
            TransportError::NotFound,
            TransportError::MalformedResponse,
            TransportError::Rejected,
        ] {
            direct_loopback.inject_next_fault(
                Some(cedar.clone()),
                Some(OP_GET_OBJECT),
                FaultAction::Fail(err),
            );
            assert_eq!(
                router
                    .request(
                        &cedar,
                        OP_GET_OBJECT,
                        collective_transport::Bytes::from_static(b"p3"),
                        CallOptions::default().with_idempotent(true),
                    )
                    .await,
                Err(err)
            );
        }
        assert_eq!(tor_loopback.recorded_calls().len(), 1);

        // 5. Stream open falls back to Tor when DirectTcp is Unreachable.
        direct_loopback.inject_next_fault(
            Some(cedar.clone()),
            Some(OP_STREAM_SHARD),
            FaultAction::Fail(TransportError::Unreachable),
        );
        let stream = router
            .open_stream(
                &cedar,
                OP_STREAM_SHARD,
                collective_transport::Bytes::from_static(b"shard"),
                StreamOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            stream.collect_bounded(64).await.unwrap(),
            collective_transport::Bytes::from_static(b"tor-stream")
        );
        assert_eq!(tor_loopback.recorded_calls().len(), 2);

        // 6. Pre-cancelled call fails immediately with Cancelled without invoking backends.
        let calls_before = direct_loopback.recorded_calls().len();
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert_eq!(
            router
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::from_static(b"p4"),
                    CallOptions::default().with_cancel(cancel),
                )
                .await,
            Err(TransportError::Cancelled)
        );
        assert_eq!(direct_loopback.recorded_calls().len(), calls_before);
    });
}

// ---------------------------------------------------------------------------
// 4. LoopbackPeerTransport round trips, byte caps, and fault injection
// ---------------------------------------------------------------------------

#[test]
fn loopback_round_trips_byte_caps_and_fault_injection() {
    let exec = TestExecutor::new();
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new());
    let pine = PeerId::from_static(b"pine");
    let cedar = PeerId::from_static(b"cedar");
    let hostile = PeerId::from_static(b"hostile");

    let loopback = LoopbackPeerTransport::new(clock)
        .with_local_peer(pine.clone())
        .with_transport_kind(TransportKind::Sim);

    let cedar_handler = Arc::new(EchoHandler::new(
        b"ok:",
        vec![
            collective_transport::Bytes::from_static(b"1234"),
            collective_transport::Bytes::from_static(b"5678"),
            collective_transport::Bytes::from_static(b"90"),
        ],
    ));
    loopback.register_peer(
        cedar.clone(),
        Arc::clone(&cedar_handler) as Arc<dyn PeerHandler>,
    );

    exec.block_on(async {
        // Exact boundary max_response_bytes succeeds ("ok:abcd" == 7 bytes).
        let exact = loopback
            .request(
                &cedar,
                OP_GET_OBJECT,
                collective_transport::Bytes::from_static(b"abcd"),
                CallOptions::default().with_max_response_bytes(7),
            )
            .await
            .unwrap();
        assert_eq!(exact, collective_transport::Bytes::from_static(b"ok:abcd"));

        // Handler saw authenticated local peer and uncancelled context after Ok.
        {
            let seen = cedar_handler.seen_contexts.lock().unwrap();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].peer_id.as_ref(), Some(&pine));
            assert_eq!(seen[0].transport, TransportKind::Sim);
            assert!(!seen[0].cancel.is_cancelled());
        }

        // 1 byte over max_response_bytes fails with MalformedResponse.
        assert_eq!(
            loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::from_static(b"abcd"),
                    CallOptions::default().with_max_response_bytes(6),
                )
                .await,
            Err(TransportError::MalformedResponse)
        );

        // Zero-byte cap allows empty response and rejects 1-byte response.
        loopback.inject_next_fault(
            Some(cedar.clone()),
            Some(OP_GET_OBJECT),
            FaultAction::ReturnBytes(collective_transport::Bytes::new()),
        );
        assert_eq!(
            loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::new(),
                    CallOptions::default().with_max_response_bytes(0),
                )
                .await,
            Ok(collective_transport::Bytes::new())
        );
        loopback.inject_next_fault(
            Some(cedar.clone()),
            Some(OP_GET_OBJECT),
            FaultAction::ReturnBytes(collective_transport::Bytes::from_static(b"x")),
        );
        assert_eq!(
            loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::new(),
                    CallOptions::default().with_max_response_bytes(0),
                )
                .await,
            Err(TransportError::MalformedResponse)
        );

        // Queued one-shot faults execute FIFO (TimedOut -> tampered bytes -> normal handler).
        loopback.inject_next_fault(
            Some(cedar.clone()),
            Some(OP_GET_OBJECT),
            FaultAction::Fail(TransportError::TimedOut),
        );
        loopback.inject_next_fault(
            Some(cedar.clone()),
            Some(OP_GET_OBJECT),
            FaultAction::ReturnBytes(collective_transport::Bytes::from_static(b"tampered")),
        );
        assert_eq!(
            loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::from_static(b"p1"),
                    CallOptions::default(),
                )
                .await,
            Err(TransportError::TimedOut)
        );
        assert_eq!(
            loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::from_static(b"p1"),
                    CallOptions::default(),
                )
                .await,
            Ok(collective_transport::Bytes::from_static(b"tampered"))
        );
        assert_eq!(
            loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::from_static(b"p1"),
                    CallOptions::default(),
                )
                .await,
            Ok(collective_transport::Bytes::from_static(b"ok:p1"))
        );

        // Stream round trip succeeds at exact chunk/total caps (4-byte chunks, 10-byte total).
        let stream = loopback
            .open_stream(
                &cedar,
                OP_STREAM_SHARD,
                collective_transport::Bytes::new(),
                StreamOptions::default()
                    .with_max_chunk_bytes(4)
                    .with_max_total_bytes(Some(10)),
            )
            .await
            .unwrap();
        assert_eq!(
            stream.collect_bounded(10).await.unwrap(),
            collective_transport::Bytes::from_static(b"1234567890")
        );

        // Chunk exceeding max_chunk_bytes aborts with MalformedResponse and fuses stream.
        let mut chunk_capped = loopback
            .open_stream(
                &cedar,
                OP_STREAM_SHARD,
                collective_transport::Bytes::new(),
                StreamOptions::default().with_max_chunk_bytes(3),
            )
            .await
            .unwrap();
        assert_eq!(
            chunk_capped.next_chunk().await,
            Some(Err(TransportError::MalformedResponse))
        );
        assert_eq!(chunk_capped.next_chunk().await, None);

        // Cumulative bytes exceeding max_total_bytes yields valid prefix then MalformedResponse.
        let mut total_capped = loopback
            .open_stream(
                &cedar,
                OP_STREAM_SHARD,
                collective_transport::Bytes::new(),
                StreamOptions::default()
                    .with_max_chunk_bytes(4)
                    .with_max_total_bytes(Some(9)),
            )
            .await
            .unwrap();
        assert_eq!(
            total_capped.next_chunk().await,
            Some(Ok(collective_transport::Bytes::from_static(b"1234")))
        );
        assert_eq!(
            total_capped.next_chunk().await,
            Some(Ok(collective_transport::Bytes::from_static(b"5678")))
        );
        assert_eq!(
            total_capped.next_chunk().await,
            Some(Err(TransportError::MalformedResponse))
        );
        assert_eq!(total_capped.next_chunk().await, None);

        // Mid-stream connection collapse maps to Unreachable (never MalformedResponse) and fuses.
        loopback.set_persistent_fault(
            Some(hostile.clone()),
            Some(OP_STREAM_SHARD),
            FaultAction::ReturnStream(vec![
                Ok(collective_transport::Bytes::from_static(b"verified-prefix")),
                Err(TransportError::Unreachable),
                Ok(collective_transport::Bytes::from_static(b"must-not-yield")),
            ]),
        );
        let mut collapsing = loopback
            .open_stream(
                &hostile,
                OP_STREAM_SHARD,
                collective_transport::Bytes::new(),
                StreamOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            collapsing.next_chunk().await,
            Some(Ok(collective_transport::Bytes::from_static(
                b"verified-prefix"
            )))
        );
        let err = collapsing.next_chunk().await.unwrap().unwrap_err();
        assert_eq!(err, TransportError::Unreachable);
        assert!(!err.should_penalize_peer());
        assert_eq!(collapsing.next_chunk().await, None);
    });

    // Recorded calls capture exact peer, operation, kind, and payload length.
    let calls = loopback.recorded_calls();
    assert_eq!(
        calls[0],
        RecordedCall {
            peer: cedar.clone(),
            op: OP_GET_OBJECT,
            kind: CallKind::Request,
            payload_len: 4,
        }
    );
    assert_eq!(calls.last().unwrap().kind, CallKind::OpenStream);

    // Persistent fault specificity: (peer, op) > (peer, None) > (None, op) > (None, None).
    loopback.clear_faults();
    loopback.set_persistent_fault(None, None, FaultAction::Fail(TransportError::Overloaded));
    loopback.set_persistent_fault(
        None,
        Some(OP_GET_OBJECT),
        FaultAction::Fail(TransportError::TimedOut),
    );
    loopback.set_persistent_fault(
        Some(cedar.clone()),
        None,
        FaultAction::Fail(TransportError::Rejected),
    );
    loopback.set_persistent_fault(
        Some(cedar.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::Fail(TransportError::NotFound),
    );
    exec.block_on(async {
        assert_eq!(
            loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::new(),
                    CallOptions::default(),
                )
                .await,
            Err(TransportError::NotFound)
        );
        assert_eq!(
            loopback
                .request(
                    &cedar,
                    OP_ANNOUNCE,
                    collective_transport::Bytes::new(),
                    CallOptions::default(),
                )
                .await,
            Err(TransportError::Rejected)
        );
        assert_eq!(
            loopback
                .request(
                    &hostile,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::new(),
                    CallOptions::default(),
                )
                .await,
            Err(TransportError::TimedOut)
        );
        assert_eq!(
            loopback
                .request(
                    &hostile,
                    OP_ANNOUNCE,
                    collective_transport::Bytes::new(),
                    CallOptions::default(),
                )
                .await,
            Err(TransportError::Overloaded)
        );
    });
}

// ---------------------------------------------------------------------------
// 5. Pull-based backpressure, drop cancellation, and clean-EOF disarm
// ---------------------------------------------------------------------------

#[test]
fn stream_pull_based_backpressure_drop_cancellation_and_clean_eof() {
    let exec = TestExecutor::new();
    let parent_cancel = CancellationToken::new();

    // Case A: Early consumer drop stops producer synchronously without cancelling parent token.
    let stream_cancel = parent_cancel.child_token();
    let (tx, rx) = bounded_channel::<Result<collective_transport::Bytes, TransportError>>(1);
    let produced = Arc::new(AtomicUsize::new(0));
    let producer_saw_closed = Arc::new(AtomicUsize::new(0));
    let producer_saw_cancel_before_close = Arc::new(AtomicUsize::new(0));

    {
        let produced = Arc::clone(&produced);
        let producer_saw_closed = Arc::clone(&producer_saw_closed);
        let producer_saw_cancel_before_close = Arc::clone(&producer_saw_cancel_before_close);
        let producer_cancel = stream_cancel.clone();
        exec.spawn(async move {
            for idx in 0..4u8 {
                let payload = collective_transport::Bytes::from(vec![idx; 8]);
                if tx.send(Ok(payload)).await.is_err() {
                    producer_saw_closed.fetch_add(1, Ordering::SeqCst);
                    if producer_cancel.is_cancelled() {
                        producer_saw_cancel_before_close.fetch_add(1, Ordering::SeqCst);
                    }
                    return;
                }
                produced.fetch_add(1, Ordering::SeqCst);
            }
        });
    }

    let mut stream = BoxChunkStream::from_channel(rx, stream_cancel.clone());

    // Capacity is 1: producer sends chunk 0 and blocks waiting for consumer to pull.
    exec.run_until_stalled();
    assert_eq!(produced.load(Ordering::SeqCst), 1);

    // Consumer pulls chunk 0 -> producer unblocks to send chunk 1 and blocks again on chunk 2.
    let chunk0 = exec.block_on(stream.next_chunk()).unwrap().unwrap();
    assert_eq!(chunk0.as_ref(), &[0u8; 8]);
    exec.run_until_stalled();
    assert_eq!(produced.load(Ordering::SeqCst), 2);

    // Consumer drops stream early (e.g. CID verification failed on chunk 1).
    drop(stream);
    // Stream child token cancelled synchronously on drop; parent token unaffected.
    assert!(stream_cancel.is_cancelled());
    assert!(!parent_cancel.is_cancelled());

    exec.run_until_stalled();
    assert_eq!(produced.load(Ordering::SeqCst), 2);
    assert_eq!(producer_saw_closed.load(Ordering::SeqCst), 1);
    assert_eq!(producer_saw_cancel_before_close.load(Ordering::SeqCst), 1);

    // Case B: Clean EOF disarms the drop guard without cancelling stream_cancel.
    let clean_cancel = parent_cancel.child_token();
    let (tx2, rx2) = bounded_channel::<Result<collective_transport::Bytes, TransportError>>(2);
    exec.spawn(async move {
        tx2.send(Ok(collective_transport::Bytes::from_static(b"a")))
            .await
            .unwrap();
        tx2.send(Ok(collective_transport::Bytes::from_static(b"b")))
            .await
            .unwrap();
    });
    let mut clean_stream = BoxChunkStream::from_channel(rx2, clean_cancel.clone());
    assert_eq!(
        exec.block_on(clean_stream.next_chunk()),
        Some(Ok(collective_transport::Bytes::from_static(b"a")))
    );
    assert_eq!(
        exec.block_on(clean_stream.next_chunk()),
        Some(Ok(collective_transport::Bytes::from_static(b"b")))
    );
    assert_eq!(exec.block_on(clean_stream.next_chunk()), None);
    drop(clean_stream);
    assert!(!clean_cancel.is_cancelled());

    // Case C: `futures_core::Stream` impl works directly on `BoxChunkStream`.
    let mut s = BoxChunkStream::from_chunks([Ok(collective_transport::Bytes::from_static(b"ok"))]);
    let waker = Waker::noop().clone();
    let mut cx = Context::from_waker(&waker);
    assert_eq!(
        Pin::new(&mut s).poll_next(&mut cx),
        Poll::Ready(Some(Ok(collective_transport::Bytes::from_static(b"ok"))))
    );
    assert_eq!(Pin::new(&mut s).poll_next(&mut cx), Poll::Ready(None));
}

// ---------------------------------------------------------------------------
// 6. Deterministic clock timeouts, idle-chunk tarpit defense, and cancellation
// ---------------------------------------------------------------------------

#[test]
fn loopback_deterministic_timeouts_idle_chunk_tarpit_and_cancellation() {
    let clock = Arc::new(ManualClock::new());
    let loopback = LoopbackPeerTransport::new(Arc::clone(&clock) as Arc<dyn Clock>);
    let maple = PeerId::from_static(b"maple");
    let tarpit = PeerId::from_static(b"tarpit");

    let pending = Arc::new(PendingHandler::new());
    loopback.register_peer(maple.clone(), Arc::clone(&pending) as Arc<dyn PeerHandler>);

    // 1. Request timeout fires deterministically on ManualClock and cancels handler context.
    let mut req_fut = loopback.request(
        &maple,
        OP_GET_OBJECT,
        collective_transport::Bytes::from_static(b"p1"),
        CallOptions::default().with_timeout(DurationNs::from_millis(50)),
    );
    assert_eq!(poll_once(&mut req_fut), Poll::Pending);
    let handler_cancel = pending.observed_cancel.lock().unwrap().clone().unwrap();
    assert!(!handler_cancel.is_cancelled());

    clock.advance(DurationNs::from_millis(49));
    assert_eq!(poll_once(&mut req_fut), Poll::Pending);

    clock.advance(DurationNs::from_millis(1));
    assert_eq!(
        poll_once(&mut req_fut),
        Poll::Ready(Err(TransportError::TimedOut))
    );
    drop(req_fut);
    assert!(handler_cancel.is_cancelled());

    // 2. Dropping a pending request future cancels handler context immediately.
    let mut dropped_fut = loopback.request(
        &maple,
        OP_GET_OBJECT,
        collective_transport::Bytes::from_static(b"p2"),
        CallOptions::default().with_timeout(DurationNs::from_secs(10)),
    );
    assert_eq!(poll_once(&mut dropped_fut), Poll::Pending);
    let drop_cancel = pending.observed_cancel.lock().unwrap().clone().unwrap();
    assert!(!drop_cancel.is_cancelled());
    drop(dropped_fut);
    assert!(drop_cancel.is_cancelled());

    // 3. Stream open timeout fires deterministically.
    let mut open_fut = loopback.open_stream(
        &maple,
        OP_STREAM_SHARD,
        collective_transport::Bytes::new(),
        StreamOptions::default().with_open_timeout(DurationNs::from_millis(25)),
    );
    assert!(poll_once(&mut open_fut).is_pending());
    clock.advance(DurationNs::from_millis(25));
    assert_eq!(
        poll_once(&mut open_fut).map(|r| r.unwrap_err()),
        Poll::Ready(TransportError::TimedOut)
    );

    // 4. Per-chunk idle stall timeout defends against slow tarpit peers and cancels handler.
    let (tx, rx) = bounded_channel::<Result<collective_transport::Bytes, TransportError>>(2);
    tx.try_send(Ok(collective_transport::Bytes::from_static(b"chunk-1")))
        .unwrap();

    struct ChannelHandler {
        rx: Mutex<
            Option<
                collective_runtime::Receiver<Result<collective_transport::Bytes, TransportError>>,
            >,
        >,
        handler_cancel: Mutex<Option<CancellationToken>>,
    }
    impl PeerHandler for ChannelHandler {
        fn handle_request<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            _payload: collective_transport::Bytes,
        ) -> BoxFuture<'a, Result<collective_transport::Bytes, TransportError>> {
            Box::pin(async { Err(TransportError::Rejected) })
        }
        fn handle_stream<'a>(
            &'a self,
            ctx: &'a PeerContext,
            _op: OperationId,
            _payload: collective_transport::Bytes,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            *self.handler_cancel.lock().unwrap() = Some(ctx.cancel().clone());
            let rx = self.rx.lock().unwrap().take().unwrap();
            let cancel = ctx.cancel().child_token();
            Box::pin(async move { Ok(BoxChunkStream::from_channel(rx, cancel)) })
        }
    }

    let tarpit_handler = Arc::new(ChannelHandler {
        rx: Mutex::new(Some(rx)),
        handler_cancel: Mutex::new(None),
    });
    loopback.register_peer(
        tarpit.clone(),
        Arc::clone(&tarpit_handler) as Arc<dyn PeerHandler>,
    );

    let mut open_tarpit = loopback.open_stream(
        &tarpit,
        OP_STREAM_SHARD,
        collective_transport::Bytes::new(),
        StreamOptions::default().with_idle_chunk_timeout(DurationNs::from_millis(40)),
    );
    let Poll::Ready(Ok(mut stream)) = poll_once(&mut open_tarpit) else {
        panic!("tarpit stream open should succeed immediately");
    };
    let tarpit_cancel = tarpit_handler
        .handler_cancel
        .lock()
        .unwrap()
        .clone()
        .unwrap();

    // Chunk 1 is immediately ready.
    {
        let mut next = stream.next_chunk();
        assert_eq!(
            poll_once(&mut next),
            Poll::Ready(Some(Ok(collective_transport::Bytes::from_static(
                b"chunk-1"
            ))))
        );
    }

    // Consumer pauses for 100ms (simulating local hash + store backpressure).
    clock.advance(DurationNs::from_millis(100));

    // Polling for chunk 2 arms a fresh 40ms idle timer (does NOT spuriously time out).
    {
        let mut next = stream.next_chunk();
        assert_eq!(poll_once(&mut next), Poll::Pending);
        clock.advance(DurationNs::from_millis(39));
        assert_eq!(poll_once(&mut next), Poll::Pending);

        // At +40ms of stall, tarpit defense fires TimedOut and cancels handler context.
        clock.advance(DurationNs::from_millis(1));
        assert_eq!(
            poll_once(&mut next),
            Poll::Ready(Some(Err(TransportError::TimedOut)))
        );
    }
    assert!(tarpit_cancel.is_cancelled());
    // Stream is fused after timeout.
    {
        let mut next = stream.next_chunk();
        assert_eq!(poll_once(&mut next), Poll::Ready(None));
    }
    drop(tx);

    // 5. Caller cancellation token cancels pending request immediately.
    let caller_cancel = CancellationToken::new();
    let mut cancelled_req = loopback.request(
        &maple,
        OP_GET_OBJECT,
        collective_transport::Bytes::from_static(b"p3"),
        CallOptions::default().with_cancel(caller_cancel.clone()),
    );
    assert_eq!(poll_once(&mut cancelled_req), Poll::Pending);
    caller_cancel.cancel();
    assert_eq!(
        poll_once(&mut cancelled_req),
        Poll::Ready(Err(TransportError::Cancelled))
    );

    // 6. Caller StreamOptions.cancel wakes and cancels a pending stream chunk read.
    let (tx_cancel, rx_cancel) =
        bounded_channel::<Result<collective_transport::Bytes, TransportError>>(1);
    let cancel_handler = Arc::new(ChannelHandler {
        rx: Mutex::new(Some(rx_cancel)),
        handler_cancel: Mutex::new(None),
    });
    let slow_peer = PeerId::from_static(b"slow-peer");
    loopback.register_peer(
        slow_peer.clone(),
        Arc::clone(&cancel_handler) as Arc<dyn PeerHandler>,
    );
    let stream_opts_cancel = CancellationToken::new();
    let mut open_slow = loopback.open_stream(
        &slow_peer,
        OP_STREAM_SHARD,
        collective_transport::Bytes::new(),
        StreamOptions::default()
            .with_idle_chunk_timeout(DurationNs::from_secs(60))
            .with_cancel(stream_opts_cancel.clone()),
    );
    let Poll::Ready(Ok(mut slow_stream)) = poll_once(&mut open_slow) else {
        panic!("slow stream open should succeed immediately");
    };
    let slow_handler_cancel = cancel_handler
        .handler_cancel
        .lock()
        .unwrap()
        .clone()
        .unwrap();
    {
        let mut next = slow_stream.next_chunk();
        assert_eq!(poll_once(&mut next), Poll::Pending);
        stream_opts_cancel.cancel();
        assert_eq!(
            poll_once(&mut next),
            Poll::Ready(Some(Err(TransportError::Cancelled)))
        );
    }
    assert!(slow_handler_cancel.is_cancelled());
    drop(tx_cancel);
}

// ---------------------------------------------------------------------------
// 7. Runtime-neutral StreamDialer & StreamListener over futures_io streams
// ---------------------------------------------------------------------------

struct DuplexHalf {
    buf: VecDeque<u8>,
    closed: bool,
    read_waker: Option<Waker>,
}

struct InMemoryDuplex {
    rx: Arc<Mutex<DuplexHalf>>,
    tx: Arc<Mutex<DuplexHalf>>,
}

fn memory_duplex_pair() -> (BoxAsyncStream, BoxAsyncStream) {
    let a_to_b = Arc::new(Mutex::new(DuplexHalf {
        buf: VecDeque::new(),
        closed: false,
        read_waker: None,
    }));
    let b_to_a = Arc::new(Mutex::new(DuplexHalf {
        buf: VecDeque::new(),
        closed: false,
        read_waker: None,
    }));
    let client = box_async_stream(InMemoryDuplex {
        rx: Arc::clone(&b_to_a),
        tx: Arc::clone(&a_to_b),
    });
    let server = box_async_stream(InMemoryDuplex {
        rx: a_to_b,
        tx: b_to_a,
    });
    (client, server)
}

impl AsyncRead for InMemoryDuplex {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut rx = self.rx.lock().unwrap();
        if !rx.buf.is_empty() {
            let mut n = 0;
            while n < buf.len() {
                if let Some(byte) = rx.buf.pop_front() {
                    buf[n] = byte;
                    n += 1;
                } else {
                    break;
                }
            }
            return Poll::Ready(Ok(n));
        }
        if rx.closed {
            return Poll::Ready(Ok(0));
        }
        rx.read_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl AsyncWrite for InMemoryDuplex {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let waker = {
            let mut tx = self.tx.lock().unwrap();
            if tx.closed {
                return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed")));
            }
            tx.buf.extend(buf);
            tx.read_waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let waker = {
            let mut tx = self.tx.lock().unwrap();
            tx.closed = true;
            tx.read_waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
        Poll::Ready(Ok(()))
    }
}

struct MemoryStreamEndpoint {
    kind: TransportKind,
    local: EndpointDescriptor,
    accepted_tx: collective_runtime::Sender<AcceptedStream>,
    accepted_rx: Mutex<Option<collective_runtime::Receiver<AcceptedStream>>>,
}

impl StreamDialer for MemoryStreamEndpoint {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn dial<'a>(
        &'a self,
        endpoint: &'a EndpointDescriptor,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            if endpoint.kind != self.kind {
                return Err(TransportError::Rejected);
            }
            if endpoint != &self.local {
                return Err(TransportError::Unreachable);
            }
            let (client, server) = memory_duplex_pair();
            let accepted = AcceptedStream::new(server, self.kind)
                .with_peer_id(Some(PeerId::from_static(b"client")));
            self.accepted_tx
                .send(accepted)
                .await
                .map_err(|_| TransportError::Unreachable)?;
            Ok(client)
        })
    }
}

impl StreamListener for MemoryStreamEndpoint {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn local_endpoints(&self) -> Vec<EndpointDescriptor> {
        vec![self.local.clone()]
    }

    fn accept<'a>(
        &'a self,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Option<AcceptedStream>, TransportError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            let mut rx = self
                .accepted_rx
                .lock()
                .unwrap()
                .take()
                .expect("single accept loop");
            let out = {
                let cancelled = cancel.cancelled();
                let recv = pin!(rx.recv());
                match collective_runtime::select_biased(cancelled, recv).await {
                    collective_runtime::Either::First(()) => Err(TransportError::Cancelled),
                    collective_runtime::Either::Second(item) => Ok(item),
                }
            };
            *self.accepted_rx.lock().unwrap() = Some(rx);
            out
        })
    }
}

#[test]
fn stream_dialer_and_listener_object_safe_round_trip() {
    let exec = TestExecutor::new();
    let local = EndpointDescriptor::from_static(TransportKind::Tor, b"cedar.onion:9000");
    let (tx, rx) = bounded_channel(4);
    let endpoint = Arc::new(MemoryStreamEndpoint {
        kind: TransportKind::Tor,
        local: local.clone(),
        accepted_tx: tx,
        accepted_rx: Mutex::new(Some(rx)),
    });

    let dialer: Arc<dyn StreamDialer> = Arc::clone(&endpoint) as Arc<dyn StreamDialer>;
    let listener: Arc<dyn StreamListener> = endpoint;

    assert_eq!(dialer.kind(), TransportKind::Tor);
    assert_eq!(listener.kind(), TransportKind::Tor);
    assert_eq!(listener.local_endpoints(), vec![local.clone()]);

    exec.block_on(async {
        // Mismatched transport kind is rejected.
        let wrong_kind = EndpointDescriptor::from_static(TransportKind::DirectTcp, b"127.0.0.1:80");
        assert_eq!(
            dialer
                .dial(&wrong_kind, CancellationToken::new())
                .await
                .unwrap_err(),
            TransportError::Rejected
        );

        // Dial and accept over futures_io::AsyncRead + AsyncWrite.
        let mut client_stream = dialer.dial(&local, CancellationToken::new()).await.unwrap();
        let accepted = listener
            .accept(CancellationToken::new())
            .await
            .unwrap()
            .unwrap();
        let ctx = accepted.peer_context(CancellationToken::new());
        assert_eq!(ctx.transport(), TransportKind::Tor);
        assert_eq!(ctx.peer_id(), Some(&PeerId::from_static(b"client")));
        let mut server_stream = accepted.stream;

        // Write from client, read on server via futures_io traits.
        core::future::poll_fn(|cx| Pin::new(&mut client_stream).poll_write(cx, b"hello-tor"))
            .await
            .unwrap();
        let mut buf = [0u8; 16];
        let n = core::future::poll_fn(|cx| Pin::new(&mut server_stream).poll_read(cx, &mut buf))
            .await
            .unwrap();
        assert_eq!(&buf[..n], b"hello-tor");

        // Listener accept respects cancellation token.
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert_eq!(
            listener.accept(cancel).await.unwrap_err(),
            TransportError::Cancelled
        );
    });
}

// ---------------------------------------------------------------------------
// 8. Router end-to-end deadline accounting across fallback attempts
// ---------------------------------------------------------------------------

struct DelayedOutcomeBackend {
    kind: TransportKind,
    clock: Arc<ManualClock>,
    delay: DurationNs,
    request_result: Mutex<Result<collective_transport::Bytes, TransportError>>,
    stream_result: Mutex<Result<Vec<collective_transport::Bytes>, TransportError>>,
    observed_request_timeouts: Mutex<Vec<DurationNs>>,
    observed_stream_open_timeouts: Mutex<Vec<DurationNs>>,
    observed_stream_idle_timeouts: Mutex<Vec<DurationNs>>,
}

impl DelayedOutcomeBackend {
    fn new(
        kind: TransportKind,
        clock: Arc<ManualClock>,
        delay: DurationNs,
        request_result: Result<collective_transport::Bytes, TransportError>,
        stream_result: Result<Vec<collective_transport::Bytes>, TransportError>,
    ) -> Self {
        Self {
            kind,
            clock,
            delay,
            request_result: Mutex::new(request_result),
            stream_result: Mutex::new(stream_result),
            observed_request_timeouts: Mutex::new(Vec::new()),
            observed_stream_open_timeouts: Mutex::new(Vec::new()),
            observed_stream_idle_timeouts: Mutex::new(Vec::new()),
        }
    }
}

impl EndpointTransport for DelayedOutcomeBackend {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn request_endpoint<'a>(
        &'a self,
        _peer: &'a PeerId,
        _endpoint: &'a EndpointDescriptor,
        _op: OperationId,
        _payload: collective_transport::Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<collective_transport::Bytes, TransportError>> {
        self.observed_request_timeouts
            .lock()
            .unwrap()
            .push(opts.timeout);
        let clock = Arc::clone(&self.clock);
        let delay = self.delay;
        let outcome = self.request_result.lock().unwrap().clone();
        Box::pin(async move {
            clock.sleep(delay).await;
            outcome
        })
    }

    fn open_stream_endpoint<'a>(
        &'a self,
        _peer: &'a PeerId,
        _endpoint: &'a EndpointDescriptor,
        _op: OperationId,
        _payload: collective_transport::Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.observed_stream_open_timeouts
            .lock()
            .unwrap()
            .push(opts.open_timeout);
        self.observed_stream_idle_timeouts
            .lock()
            .unwrap()
            .push(opts.idle_chunk_timeout);
        let clock = Arc::clone(&self.clock);
        let delay = self.delay;
        let outcome = self.stream_result.lock().unwrap().clone();
        Box::pin(async move {
            clock.sleep(delay).await;
            outcome.map(|chunks| BoxChunkStream::from_chunks(chunks.into_iter().map(Ok)))
        })
    }
}

#[test]
fn router_fallback_enforces_single_end_to_end_deadline_for_requests_and_streams() {
    let clock = Arc::new(ManualClock::new());
    let cedar = PeerId::from_static(b"cedar");

    // Case A: Direct consumes 29s of a 30s budget before returning Unreachable;
    // Tor receives only the remaining 1s budget and succeeds in 500ms.
    let direct_slow_fail = Arc::new(DelayedOutcomeBackend::new(
        TransportKind::DirectTcp,
        Arc::clone(&clock),
        DurationNs::from_secs(29),
        Err(TransportError::Unreachable),
        Err(TransportError::Unreachable),
    ));
    let tor_fast = Arc::new(DelayedOutcomeBackend::new(
        TransportKind::Tor,
        Arc::clone(&clock),
        DurationNs::from_millis(500),
        Ok(collective_transport::Bytes::from_static(b"tor-ok")),
        Ok(vec![collective_transport::Bytes::from_static(
            b"tor-stream-ok",
        )]),
    ));

    let router = TransportRouter::new(
        RoutingPolicy::dual_prefer_direct(),
        ReachabilityMode::TorEnabled,
        Arc::clone(&clock) as Arc<dyn Clock>,
    );
    router
        .register_backend(Arc::clone(&direct_slow_fail) as Arc<dyn EndpointTransport>)
        .unwrap();
    router
        .register_backend(Arc::clone(&tor_fast) as Arc<dyn EndpointTransport>)
        .unwrap();
    router.set_peer_endpoints(
        cedar.clone(),
        vec![
            EndpointDescriptor::from_static(TransportKind::DirectTcp, b"198.51.100.10:9000"),
            EndpointDescriptor::from_static(TransportKind::Tor, b"cedar.onion:9000"),
        ],
    );

    // 1. Request succeeds within remaining 1s budget and passes exact remaining timeout.
    let mut req = router.request(
        &cedar,
        OP_GET_OBJECT,
        collective_transport::Bytes::from_static(b"p1"),
        CallOptions::default()
            .with_timeout(DurationNs::from_secs(30))
            .with_idempotent(true),
    );
    assert_eq!(poll_once(&mut req), Poll::Pending);
    clock.advance(DurationNs::from_secs(29));
    // Direct completes as Unreachable and router immediately starts Tor with 1s remaining.
    assert_eq!(poll_once(&mut req), Poll::Pending);
    assert_eq!(
        *direct_slow_fail.observed_request_timeouts.lock().unwrap(),
        vec![DurationNs::from_secs(30)]
    );
    assert_eq!(
        *tor_fast.observed_request_timeouts.lock().unwrap(),
        vec![DurationNs::from_secs(1)]
    );
    clock.advance(DurationNs::from_millis(500));
    assert_eq!(
        poll_once(&mut req),
        Poll::Ready(Ok(collective_transport::Bytes::from_static(b"tor-ok")))
    );

    // 2. Stream open passes remaining 1s open_timeout while preserving idle_chunk_timeout.
    let mut open = router.open_stream(
        &cedar,
        OP_STREAM_SHARD,
        collective_transport::Bytes::from_static(b"s1"),
        StreamOptions::default()
            .with_open_timeout(DurationNs::from_secs(30))
            .with_idle_chunk_timeout(DurationNs::from_secs(15)),
    );
    assert!(poll_once(&mut open).is_pending());
    clock.advance(DurationNs::from_secs(29));
    assert!(poll_once(&mut open).is_pending());
    assert_eq!(
        *direct_slow_fail
            .observed_stream_open_timeouts
            .lock()
            .unwrap(),
        vec![DurationNs::from_secs(30)]
    );
    assert_eq!(
        *tor_fast.observed_stream_open_timeouts.lock().unwrap(),
        vec![DurationNs::from_secs(1)]
    );
    assert_eq!(
        *tor_fast.observed_stream_idle_timeouts.lock().unwrap(),
        vec![DurationNs::from_secs(15)]
    );
    clock.advance(DurationNs::from_millis(500));
    let Poll::Ready(Ok(mut stream)) = poll_once(&mut open) else {
        panic!("expected fallback stream open to succeed within remaining budget");
    };
    let mut next = stream.next_chunk();
    assert_eq!(
        poll_once(&mut next),
        Poll::Ready(Some(Ok(collective_transport::Bytes::from_static(
            b"tor-stream-ok"
        ))))
    );

    // Case B: Direct consumes 29s and Tor needs 5s (exceeding the remaining 1s budget) ->
    // router stops at the original 30s deadline with TimedOut for both request and open_stream.
    let tor_slow = Arc::new(DelayedOutcomeBackend::new(
        TransportKind::Tor,
        Arc::clone(&clock),
        DurationNs::from_secs(5),
        Ok(collective_transport::Bytes::from_static(b"too-late")),
        Ok(vec![collective_transport::Bytes::from_static(b"too-late")]),
    ));
    router.unregister_backend(TransportKind::Tor);
    router
        .register_backend(Arc::clone(&tor_slow) as Arc<dyn EndpointTransport>)
        .unwrap();

    let mut req_timeout = router.request(
        &cedar,
        OP_GET_OBJECT,
        collective_transport::Bytes::from_static(b"p2"),
        CallOptions::default()
            .with_timeout(DurationNs::from_secs(30))
            .with_idempotent(true),
    );
    assert_eq!(poll_once(&mut req_timeout), Poll::Pending);
    clock.advance(DurationNs::from_secs(29));
    assert_eq!(poll_once(&mut req_timeout), Poll::Pending);
    clock.advance(DurationNs::from_millis(999));
    assert_eq!(poll_once(&mut req_timeout), Poll::Pending);
    clock.advance(DurationNs::from_millis(1));
    assert_eq!(
        poll_once(&mut req_timeout),
        Poll::Ready(Err(TransportError::TimedOut))
    );

    let mut open_timeout = router.open_stream(
        &cedar,
        OP_STREAM_SHARD,
        collective_transport::Bytes::from_static(b"s2"),
        StreamOptions::default().with_open_timeout(DurationNs::from_secs(30)),
    );
    assert!(poll_once(&mut open_timeout).is_pending());
    clock.advance(DurationNs::from_secs(29));
    assert!(poll_once(&mut open_timeout).is_pending());
    clock.advance(DurationNs::from_secs(1));
    assert_eq!(
        poll_once(&mut open_timeout).map(|r| r.unwrap_err()),
        Poll::Ready(TransportError::TimedOut)
    );

    // Case C: First attempt consumes the entire 30s budget before returning Unreachable ->
    // router stops immediately with TimedOut without invoking the fallback backend at all.
    let direct_full_budget = Arc::new(DelayedOutcomeBackend::new(
        TransportKind::DirectTcp,
        Arc::clone(&clock),
        DurationNs::from_secs(30),
        Err(TransportError::Unreachable),
        Err(TransportError::Unreachable),
    ));
    let tor_uninvoked = Arc::new(DelayedOutcomeBackend::new(
        TransportKind::Tor,
        Arc::clone(&clock),
        DurationNs::ZERO,
        Ok(collective_transport::Bytes::from_static(b"must-not-run")),
        Ok(vec![collective_transport::Bytes::from_static(
            b"must-not-run",
        )]),
    ));
    router.unregister_backend(TransportKind::DirectTcp);
    router.unregister_backend(TransportKind::Tor);
    router
        .register_backend(Arc::clone(&direct_full_budget) as Arc<dyn EndpointTransport>)
        .unwrap();
    router
        .register_backend(Arc::clone(&tor_uninvoked) as Arc<dyn EndpointTransport>)
        .unwrap();

    let mut req_exhausted = router.request(
        &cedar,
        OP_GET_OBJECT,
        collective_transport::Bytes::from_static(b"p3"),
        CallOptions::default()
            .with_timeout(DurationNs::from_secs(30))
            .with_idempotent(true),
    );
    assert_eq!(poll_once(&mut req_exhausted), Poll::Pending);
    clock.advance(DurationNs::from_secs(30));
    assert_eq!(
        poll_once(&mut req_exhausted),
        Poll::Ready(Err(TransportError::TimedOut))
    );
    assert!(
        tor_uninvoked
            .observed_request_timeouts
            .lock()
            .unwrap()
            .is_empty()
    );

    let mut open_exhausted = router.open_stream(
        &cedar,
        OP_STREAM_SHARD,
        collective_transport::Bytes::from_static(b"s3"),
        StreamOptions::default().with_open_timeout(DurationNs::from_secs(30)),
    );
    assert!(poll_once(&mut open_exhausted).is_pending());
    clock.advance(DurationNs::from_secs(30));
    assert_eq!(
        poll_once(&mut open_exhausted).map(|r| r.unwrap_err()),
        Poll::Ready(TransportError::TimedOut)
    );
    assert!(
        tor_uninvoked
            .observed_stream_open_timeouts
            .lock()
            .unwrap()
            .is_empty()
    );
}

// ---------------------------------------------------------------------------
// 9. Router local endpoint advertisement reachability & policy enforcement
// ---------------------------------------------------------------------------

#[test]
fn router_local_endpoints_enforces_reachability_and_routing_policy() {
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new());
    let ep_direct = EndpointDescriptor::from_static(TransportKind::DirectTcp, b"198.51.100.1:9000");
    let ep_tor = EndpointDescriptor::from_static(TransportKind::Tor, b"local.onion:9000");
    let ep_sim = EndpointDescriptor::from_static(TransportKind::Sim, b"sim-slot-1");

    // 1. NAT-restricted router advertises NO inbound endpoints regardless of outbound policy.
    let nat_router = TransportRouter::new(
        RoutingPolicy::dual_prefer_direct(),
        ReachabilityMode::NatRestricted,
        Arc::clone(&clock),
    );
    assert!(!nat_router.accepts_inbound());
    assert!(!nat_router.allows_local_endpoint(TransportKind::DirectTcp));
    assert!(!nat_router.allows_local_endpoint(TransportKind::Tor));
    assert_eq!(nat_router.set_local_endpoints(Vec::new()), Ok(()));
    assert_eq!(
        nat_router.set_local_endpoints(vec![ep_direct.clone()]),
        Err(RouterConfigError::IncompatibleLocalEndpoint {
            reachability: ReachabilityMode::NatRestricted,
            kind: TransportKind::DirectTcp,
        })
    );
    assert_eq!(
        nat_router.set_local_endpoints(vec![ep_tor.clone()]),
        Err(RouterConfigError::IncompatibleLocalEndpoint {
            reachability: ReachabilityMode::NatRestricted,
            kind: TransportKind::Tor,
        })
    );
    assert!(nat_router.local_endpoints().is_empty());

    // 2. Tor-only router advertises Tor endpoints and rejects any direct descriptor atomically.
    let tor_router = TransportRouter::tor_only(Arc::clone(&clock));
    assert!(tor_router.allows_local_endpoint(TransportKind::Tor));
    assert!(!tor_router.allows_local_endpoint(TransportKind::DirectTcp));
    assert_eq!(
        tor_router.set_local_endpoints(vec![ep_tor.clone(), ep_tor.clone()]),
        Ok(())
    );
    assert_eq!(tor_router.local_endpoints(), vec![ep_tor.clone()]);
    assert_eq!(
        tor_router.set_local_endpoints(vec![ep_direct.clone()]),
        Err(RouterConfigError::DisallowedTransport(
            TransportKind::DirectTcp
        ))
    );
    // Mixed batch containing a disallowed direct endpoint is rejected without mutating state.
    assert_eq!(
        tor_router.set_local_endpoints(vec![ep_tor.clone(), ep_direct.clone()]),
        Err(RouterConfigError::DisallowedTransport(
            TransportKind::DirectTcp
        ))
    );
    assert_eq!(tor_router.local_endpoints(), vec![ep_tor.clone()]);

    // 3. PublicDirect router advertises direct endpoints and rejects Tor endpoints.
    let public_router = TransportRouter::new(
        RoutingPolicy::dual_prefer_direct(),
        ReachabilityMode::PublicDirect,
        Arc::clone(&clock),
    );
    assert!(public_router.allows_local_endpoint(TransportKind::DirectTcp));
    assert!(!public_router.allows_local_endpoint(TransportKind::Tor));
    assert!(!public_router.allows_local_endpoint(TransportKind::Sim));
    assert_eq!(
        public_router.set_local_endpoints(vec![ep_direct.clone(), ep_direct.clone()]),
        Ok(())
    );
    assert_eq!(public_router.local_endpoints(), vec![ep_direct.clone()]);
    assert_eq!(
        public_router.set_local_endpoints(vec![ep_tor.clone()]),
        Err(RouterConfigError::IncompatibleLocalEndpoint {
            reachability: ReachabilityMode::PublicDirect,
            kind: TransportKind::Tor,
        })
    );
    assert_eq!(
        public_router.set_local_endpoints(vec![ep_sim.clone()]),
        Err(RouterConfigError::DisallowedTransport(TransportKind::Sim))
    );
    assert_eq!(public_router.local_endpoints(), vec![ep_direct.clone()]);

    // 4. Dual-transport TorEnabled router advertises both direct and Tor descriptors.
    let dual_tor_router = TransportRouter::new(
        RoutingPolicy::dual_prefer_direct(),
        ReachabilityMode::TorEnabled,
        clock,
    );
    assert!(dual_tor_router.allows_local_endpoint(TransportKind::DirectTcp));
    assert!(dual_tor_router.allows_local_endpoint(TransportKind::Tor));
    assert!(!dual_tor_router.allows_local_endpoint(TransportKind::Sim));
    assert_eq!(
        dual_tor_router.set_local_endpoints(vec![
            ep_direct.clone(),
            ep_tor.clone(),
            ep_direct.clone()
        ]),
        Ok(())
    );
    assert_eq!(dual_tor_router.local_endpoints(), vec![ep_direct, ep_tor]);
    assert_eq!(
        dual_tor_router.set_local_endpoints(vec![ep_sim]),
        Err(RouterConfigError::DisallowedTransport(TransportKind::Sim))
    );
}

// ---------------------------------------------------------------------------
// 10. Loopback zero-timeout enforcement and receiver-side request payload cap
// ---------------------------------------------------------------------------

#[test]
fn loopback_zero_timeout_fires_immediately_for_pending_request_open_and_chunk() {
    let clock = Arc::new(ManualClock::new());
    let loopback = LoopbackPeerTransport::new(Arc::clone(&clock) as Arc<dyn Clock>);
    let stalled = PeerId::from_static(b"stalled");
    let pending = Arc::new(PendingHandler::new());
    loopback.register_peer(
        stalled.clone(),
        Arc::clone(&pending) as Arc<dyn PeerHandler>,
    );

    // Zero timeout on pending request fails immediately with TimedOut.
    let mut req = loopback.request(
        &stalled,
        OP_GET_OBJECT,
        collective_transport::Bytes::from_static(b"p1"),
        CallOptions::default().with_timeout(DurationNs::ZERO),
    );
    assert_eq!(
        poll_once(&mut req),
        Poll::Ready(Err(TransportError::TimedOut))
    );
    drop(req);
    assert!(
        pending
            .observed_cancel
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .is_cancelled()
    );

    // Zero open_timeout on pending stream open fails immediately with TimedOut.
    let mut open = loopback.open_stream(
        &stalled,
        OP_STREAM_SHARD,
        collective_transport::Bytes::new(),
        StreamOptions::default().with_open_timeout(DurationNs::ZERO),
    );
    assert_eq!(
        poll_once(&mut open).map(|r| r.unwrap_err()),
        Poll::Ready(TransportError::TimedOut)
    );
    drop(open);
    assert!(
        pending
            .observed_cancel
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .is_cancelled()
    );

    // Zero idle_chunk_timeout on pending chunk read fails immediately with TimedOut.
    struct PendingStreamHandler;
    impl PeerHandler for PendingStreamHandler {
        fn handle_request<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            _payload: collective_transport::Bytes,
        ) -> BoxFuture<'a, Result<collective_transport::Bytes, TransportError>> {
            Box::pin(async { Err(TransportError::Rejected) })
        }

        fn handle_stream<'a>(
            &'a self,
            ctx: &'a PeerContext,
            _op: OperationId,
            _payload: collective_transport::Bytes,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            struct NeverChunkStream;
            impl collective_transport::ChunkStream for NeverChunkStream {
                fn poll_next_chunk(
                    self: Pin<&mut Self>,
                    _cx: &mut Context<'_>,
                ) -> Poll<Option<Result<collective_transport::Bytes, TransportError>>>
                {
                    Poll::Pending
                }
            }
            Box::pin(async move {
                Ok(BoxChunkStream::with_cancel_token(
                    NeverChunkStream,
                    ctx.cancel().child_token(),
                ))
            })
        }
    }

    let silent = PeerId::from_static(b"silent");
    loopback.register_peer(silent.clone(), Arc::new(PendingStreamHandler));
    let mut open_silent = loopback.open_stream(
        &silent,
        OP_STREAM_SHARD,
        collective_transport::Bytes::new(),
        StreamOptions::default().with_idle_chunk_timeout(DurationNs::ZERO),
    );
    let Poll::Ready(Ok(mut stream)) = poll_once(&mut open_silent) else {
        panic!("expected silent stream open to succeed immediately");
    };
    let mut next = stream.next_chunk();
    assert_eq!(
        poll_once(&mut next),
        Poll::Ready(Some(Err(TransportError::TimedOut)))
    );
}

#[test]
fn loopback_enforces_receiver_side_request_payload_limits_before_handler() {
    struct CountingHandler {
        request_calls: AtomicUsize,
        stream_calls: AtomicUsize,
    }

    impl PeerHandler for CountingHandler {
        fn handle_request<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            payload: collective_transport::Bytes,
        ) -> BoxFuture<'a, Result<collective_transport::Bytes, TransportError>> {
            self.request_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(payload) })
        }

        fn handle_stream<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            payload: collective_transport::Bytes,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            self.stream_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(BoxChunkStream::from_chunks([Ok(payload)])) })
        }
    }

    let exec = TestExecutor::new();
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new());
    let cedar = PeerId::from_static(b"cedar");

    // 1. Default limit (`DEFAULT_MAX_REQUEST_BYTES`): exact boundary succeeds, +1 byte is Rejected
    //    without invoking the handler.
    let default_loopback = LoopbackPeerTransport::new(Arc::clone(&clock));
    assert_eq!(
        default_loopback.max_request_bytes(),
        DEFAULT_MAX_REQUEST_BYTES
    );
    let default_handler = Arc::new(CountingHandler {
        request_calls: AtomicUsize::new(0),
        stream_calls: AtomicUsize::new(0),
    });
    default_loopback.register_peer(
        cedar.clone(),
        Arc::clone(&default_handler) as Arc<dyn PeerHandler>,
    );

    exec.block_on(async {
        let oversized =
            collective_transport::Bytes::from(vec![0xaa; DEFAULT_MAX_REQUEST_BYTES + 1]);
        assert_eq!(
            default_loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    oversized.clone(),
                    CallOptions::default(),
                )
                .await,
            Err(TransportError::Rejected)
        );
        assert_eq!(
            default_loopback
                .open_stream(&cedar, OP_STREAM_SHARD, oversized, StreamOptions::default())
                .await
                .unwrap_err(),
            TransportError::Rejected
        );
        assert_eq!(default_handler.request_calls.load(Ordering::SeqCst), 0);
        assert_eq!(default_handler.stream_calls.load(Ordering::SeqCst), 0);

        let exact = collective_transport::Bytes::from(vec![0xbb; DEFAULT_MAX_REQUEST_BYTES]);
        let resp = default_loopback
            .request(&cedar, OP_GET_OBJECT, exact.clone(), CallOptions::default())
            .await
            .unwrap();
        assert_eq!(resp.len(), DEFAULT_MAX_REQUEST_BYTES);

        let stream = default_loopback
            .open_stream(
                &cedar,
                OP_STREAM_SHARD,
                exact,
                StreamOptions::default().with_max_chunk_bytes(DEFAULT_MAX_REQUEST_BYTES),
            )
            .await
            .unwrap();
        assert_eq!(
            stream
                .collect_bounded(DEFAULT_MAX_REQUEST_BYTES)
                .await
                .unwrap()
                .len(),
            DEFAULT_MAX_REQUEST_BYTES
        );
        assert_eq!(default_handler.request_calls.load(Ordering::SeqCst), 1);
        assert_eq!(default_handler.stream_calls.load(Ordering::SeqCst), 1);
    });

    // 2. Custom zero-byte request limit allows empty payloads and rejects 1-byte payloads
    //    before handler dispatch.
    let zero_cap_loopback = LoopbackPeerTransport::new(clock).with_max_request_bytes(0);
    assert_eq!(zero_cap_loopback.max_request_bytes(), 0);
    let zero_handler = Arc::new(CountingHandler {
        request_calls: AtomicUsize::new(0),
        stream_calls: AtomicUsize::new(0),
    });
    zero_cap_loopback.register_peer(
        cedar.clone(),
        Arc::clone(&zero_handler) as Arc<dyn PeerHandler>,
    );

    exec.block_on(async {
        assert_eq!(
            zero_cap_loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::from_static(b"x"),
                    CallOptions::default(),
                )
                .await,
            Err(TransportError::Rejected)
        );
        assert_eq!(
            zero_cap_loopback
                .open_stream(
                    &cedar,
                    OP_STREAM_SHARD,
                    collective_transport::Bytes::from_static(b"x"),
                    StreamOptions::default(),
                )
                .await
                .unwrap_err(),
            TransportError::Rejected
        );
        assert_eq!(zero_handler.request_calls.load(Ordering::SeqCst), 0);
        assert_eq!(zero_handler.stream_calls.load(Ordering::SeqCst), 0);

        assert_eq!(
            zero_cap_loopback
                .request(
                    &cedar,
                    OP_GET_OBJECT,
                    collective_transport::Bytes::new(),
                    CallOptions::default(),
                )
                .await,
            Ok(collective_transport::Bytes::new())
        );
        let stream = zero_cap_loopback
            .open_stream(
                &cedar,
                OP_STREAM_SHARD,
                collective_transport::Bytes::new(),
                StreamOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            stream.collect_bounded(0).await.unwrap(),
            collective_transport::Bytes::new()
        );
        assert_eq!(zero_handler.request_calls.load(Ordering::SeqCst), 1);
        assert_eq!(zero_handler.stream_calls.load(Ordering::SeqCst), 1);
    });
}
