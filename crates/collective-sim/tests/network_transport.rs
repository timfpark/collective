use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use collective_object::Cid;
use collective_runtime::{
    BoxFuture, CancellationToken, Clock, DurationNs, InstantNs, bounded_channel,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallKind, CallOptions, EndpointDescriptor, OperationId, PeerContext,
    PeerHandler, PeerId, PeerTransport, PeerTransportBackend, ReachabilityMode, RoutingPolicy,
    StreamOptions, TransportError, TransportKind, TransportRouter,
};

use collective_sim::{
    DropRate, FaultCallContext, FaultDecision, HostConfig, HostId, LinkProfile, NetworkFaultHook,
    NetworkProfile, NetworkTelemetrySnapshot, OutboundWireCounter, SimConfig, SimFaultAction,
    Simulator, TieBreakingMode, TorCircuitProfile, TraceFingerprint, TraceMode, bytes_per_sec,
    gbps, mbps, serialization_delay_ns, serialized_bytes_in,
};

const OP_GET_OBJ: OperationId = OperationId::from_static("obj.get");
const OP_STREAM_SHARD: OperationId = OperationId::from_static("shard.stream");
const OP_ECHO: OperationId = OperationId::from_static("test.echo");
const OP_SLOW: OperationId = OperationId::from_static("test.slow");
const OP_MISSING: OperationId = OperationId::from_static("test.missing");

struct StaticResponseHandler {
    response: Bytes,
    chunks: Vec<Bytes>,
    calls: AtomicUsize,
    last_caller: Mutex<Option<(Option<PeerId>, TransportKind)>>,
}

impl StaticResponseHandler {
    fn new(response: Bytes, chunks: Vec<Bytes>) -> Arc<Self> {
        Arc::new(Self {
            response,
            chunks,
            calls: AtomicUsize::new(0),
            last_caller: Mutex::new(None),
        })
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn last_caller(&self) -> Option<(Option<PeerId>, TransportKind)> {
        self.last_caller.lock().unwrap().clone()
    }
}

impl PeerHandler for StaticResponseHandler {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(ctx.peer_id(), None);
        *self.last_caller.lock().unwrap() = Some((ctx.source().cloned(), ctx.transport()));
        Box::pin(async move {
            if op == OP_MISSING {
                return Err(TransportError::NotFound);
            }
            if op == OP_ECHO {
                return Ok(payload);
            }
            Ok(self.response.clone())
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(ctx.peer_id(), None);
        *self.last_caller.lock().unwrap() = Some((ctx.source().cloned(), ctx.transport()));
        let chunks = self.chunks.clone();
        Box::pin(async move {
            if op == OP_MISSING {
                return Err(TransportError::NotFound);
            }
            Ok(BoxChunkStream::from_chunks(chunks.into_iter().map(Ok)))
        })
    }
}

struct DelayedHandler {
    clock: Arc<dyn Clock>,
    delay: DurationNs,
    response: Bytes,
    observed_cancel: Arc<AtomicBool>,
}

impl PeerHandler for DelayedHandler {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        let clock = Arc::clone(&self.clock);
        let delay = self.delay;
        let response = self.response.clone();
        let observed_cancel = Arc::clone(&self.observed_cancel);
        let cancel = ctx.cancel().clone();
        Box::pin(async move {
            struct CancelWatch {
                cancel: CancellationToken,
                flag: Arc<AtomicBool>,
            }
            impl Drop for CancelWatch {
                fn drop(&mut self) {
                    if self.cancel.is_cancelled() {
                        self.flag.store(true, Ordering::SeqCst);
                    }
                }
            }
            let _watch = CancelWatch {
                cancel,
                flag: observed_cancel,
            };
            clock.sleep(delay).await;
            Ok(response)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        let clock = Arc::clone(&self.clock);
        let delay = self.delay;
        let observed_cancel = Arc::clone(&self.observed_cancel);
        let cancel = ctx.cancel().clone();
        Box::pin(async move {
            struct CancelWatch {
                cancel: CancellationToken,
                flag: Arc<AtomicBool>,
            }
            impl Drop for CancelWatch {
                fn drop(&mut self) {
                    if self.cancel.is_cancelled() {
                        self.flag.store(true, Ordering::SeqCst);
                    }
                }
            }
            let _watch = CancelWatch {
                cancel,
                flag: observed_cancel,
            };
            clock.sleep(delay).await;
            Ok(BoxChunkStream::empty())
        })
    }
}

#[test]
fn request_and_stream_round_trip_cid_verification_and_exact_wire_telemetry() {
    let mut sim = Simulator::with_seed(1);
    let oak = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("oak")
                .with_link_profile(LinkProfile::ideal()),
        )
        .unwrap();
    let cedar = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("cedar")
                .with_link_profile(LinkProfile::ideal()),
        )
        .unwrap();

    let raw_obj = Bytes::from_static(b"town-history-edition-1890-page-7");
    let expected_cid = Cid::from_draft_sha256(&raw_obj);
    let chunk_a = Bytes::from_static(b"shard-chunk-alpha");
    let chunk_b = Bytes::from_static(b"shard-chunk-beta-12345");

    let oak_handler =
        StaticResponseHandler::new(raw_obj.clone(), vec![chunk_a.clone(), chunk_b.clone()]);
    assert!(oak.register_handler(Arc::clone(&oak_handler) as Arc<dyn PeerHandler>));

    let oak_peer = oak.peer_id().clone();
    let cedar_peer = cedar.peer_id().clone();
    let cedar_transport = cedar.transport().clone();

    // 1. Bounded request + real raw-byte CID verification.
    let req_payload = Bytes::copy_from_slice(expected_cid.as_canonical_bytes());
    let req_len = req_payload.len() as u64;
    let resp = sim
        .block_on({
            let transport = cedar_transport.clone();
            let peer = oak_peer.clone();
            let payload = req_payload.clone();
            async move {
                transport
                    .request(&peer, OP_GET_OBJ, payload, CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();

    assert_eq!(resp, raw_obj);
    assert!(expected_cid.verify_raw_bytes(&resp).is_ok());
    assert_eq!(
        oak_handler.last_caller(),
        Some((Some(cedar_peer.clone()), TransportKind::Sim))
    );

    // 2. Pull-based chunked stream.
    let open_payload = Bytes::from_static(b"cursor=0");
    let open_len = open_payload.len() as u64;
    let received_chunks = sim
        .block_on({
            let transport = cedar_transport.clone();
            let peer = oak_peer.clone();
            let payload = open_payload.clone();
            async move {
                let mut stream = transport
                    .open_stream(&peer, OP_STREAM_SHARD, payload, StreamOptions::default())
                    .await?;
                let mut out = Vec::new();
                while let Some(item) = stream.next_chunk().await {
                    out.push(item?);
                }
                Ok::<_, TransportError>(out)
            }
        })
        .unwrap()
        .unwrap();

    assert_eq!(received_chunks, vec![chunk_a.clone(), chunk_b.clone()]);
    assert_eq!(sim.active_transfer_count(), 0);

    // 3. Exact per-host integer tx_bytes and rx_bytes verification.
    let cedar_tel = sim.host_network_telemetry(cedar.host_id()).unwrap();
    let oak_tel = sim.host_network_telemetry(oak.host_id()).unwrap();

    let expected_cedar_tx = req_len + open_len;
    let expected_oak_tx = (raw_obj.len() + chunk_a.len() + chunk_b.len()) as u64;
    assert_eq!(cedar_tel.tx_bytes, expected_cedar_tx);
    assert_eq!(oak_tel.rx_bytes, expected_cedar_tx);
    assert_eq!(oak_tel.tx_bytes, expected_oak_tx);
    assert_eq!(cedar_tel.rx_bytes, expected_oak_tx);
    assert_eq!(cedar_tel.requests_sent, 1);
    assert_eq!(cedar_tel.requests_succeeded, 1);
    assert_eq!(cedar_tel.streams_opened, 1);
    assert_eq!(cedar_tel.stream_chunks_received, 2);
    assert_eq!(oak_tel.requests_received, 1);
    assert_eq!(oak_tel.streams_received, 1);
    assert_eq!(oak_tel.stream_chunks_sent, 2);

    let snap = sim.network_telemetry();
    assert_eq!(snap.total_tx_bytes(), expected_cedar_tx + expected_oak_tx);
    assert_eq!(snap.total_rx_bytes(), expected_cedar_tx + expected_oak_tx);

    // 4. Verify composition with collective-transport's TransportRouter.
    let router = TransportRouter::new(
        RoutingPolicy::sim_only(),
        ReachabilityMode::PublicDirect,
        cedar.clock_arc(),
    );
    router
        .register_backend(Arc::new(PeerTransportBackend::new(
            TransportKind::Sim,
            cedar.transport_arc(),
        )))
        .unwrap();
    router.set_peer_endpoints(
        oak_peer.clone(),
        vec![EndpointDescriptor::from_static(
            TransportKind::Sim,
            b"oak-slot",
        )],
    );
    let routed = sim
        .block_on({
            let peer = oak_peer.clone();
            async move {
                router
                    .request(
                        &peer,
                        OP_ECHO,
                        Bytes::from_static(b"via-router"),
                        CallOptions::default(),
                    )
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(routed, Bytes::from_static(b"via-router"));
}

#[test]
fn all_seven_transport_error_variants_and_byte_caps() {
    let mut sim = Simulator::with_seed(2);
    let server = sim
        .add_host(
            HostConfig::new(8192)
                .with_link_profile(LinkProfile::ideal())
                .with_max_request_bytes(32)
                .with_max_concurrent_inbound(1),
        )
        .unwrap();
    let client = sim
        .add_host(
            HostConfig::new(8192)
                .with_link_profile(LinkProfile::ideal())
                .with_max_concurrent_outbound(2),
        )
        .unwrap();

    let server_handler = StaticResponseHandler::new(
        Bytes::from(vec![b'x'; 128]),
        vec![Bytes::from(vec![b'a'; 64]), Bytes::from(vec![b'b'; 64])],
    );
    sim.register_handler(
        server.host_id(),
        Arc::clone(&server_handler) as Arc<dyn PeerHandler>,
    )
    .unwrap();

    let server_peer = server.peer_id().clone();
    let unknown_peer = PeerId::from_u64(9999);
    let transport = client.transport().clone();

    // 1. NotFound
    let err = sim
        .block_on({
            let t = transport.clone();
            let p = server_peer.clone();
            async move {
                t.request(&p, OP_MISSING, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(err, TransportError::NotFound);

    // 2. Unreachable (unknown PeerId)
    let err = sim
        .block_on({
            let t = transport.clone();
            let p = unknown_peer.clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(err, TransportError::Unreachable);

    // 3. Rejected (receiver-side max_request_bytes = 32 enforced WITHOUT invoking handler)
    let calls_before = server_handler.call_count();
    let err = sim
        .block_on({
            let t = transport.clone();
            let p = server_peer.clone();
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from(vec![0u8; 33]),
                    CallOptions::default(),
                )
                .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(err, TransportError::Rejected);
    assert_eq!(
        server_handler.call_count(),
        calls_before,
        "oversized request must be rejected before invoking PeerHandler"
    );

    // 4. MalformedResponse (response exceeds CallOptions::max_response_bytes)
    let err = sim
        .block_on({
            let t = transport.clone();
            let p = server_peer.clone();
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::new(),
                    CallOptions::default().with_max_response_bytes(64),
                )
                .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(err, TransportError::MalformedResponse);

    // MalformedResponse on stream: max_chunk_bytes and max_total_bytes
    let err_chunk = sim
        .block_on({
            let t = transport.clone();
            let p = server_peer.clone();
            async move {
                let mut stream = t
                    .open_stream(
                        &p,
                        OP_STREAM_SHARD,
                        Bytes::new(),
                        StreamOptions::default().with_max_chunk_bytes(32),
                    )
                    .await?;
                stream.next_chunk().await.unwrap().map(|_| ())
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(err_chunk, TransportError::MalformedResponse);

    let err_total = sim
        .block_on({
            let t = transport.clone();
            let p = server_peer.clone();
            async move {
                let mut stream = t
                    .open_stream(
                        &p,
                        OP_STREAM_SHARD,
                        Bytes::new(),
                        StreamOptions::default()
                            .with_max_chunk_bytes(64)
                            .with_max_total_bytes(Some(100)),
                    )
                    .await?;
                let first = stream.next_chunk().await.unwrap()?;
                assert_eq!(first.len(), 64);
                stream.next_chunk().await.unwrap().map(|_| ())
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(err_total, TransportError::MalformedResponse);

    // 5. Cancelled (pre-cancelled token)
    let token = CancellationToken::new();
    token.cancel();
    let err = sim
        .block_on({
            let t = transport.clone();
            let p = server_peer.clone();
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::new(),
                    CallOptions::default().with_cancel(token),
                )
                .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(err, TransportError::Cancelled);

    // 6. TimedOut + 7. Overloaded (slow handler holds server's 1 inbound permit)
    let cancel_flag = Arc::new(AtomicBool::new(false));
    server.register_handler(Arc::new(DelayedHandler {
        clock: server.clock_arc(),
        delay: DurationNs::from_millis(500),
        response: Bytes::from_static(b"slow-ok"),
        observed_cancel: Arc::clone(&cancel_flag),
    }));

    let r1 = Arc::new(Mutex::new(None));
    let r2 = Arc::new(Mutex::new(None));
    client
        .spawn({
            let t = transport.clone();
            let p = server_peer.clone();
            let slot = Arc::clone(&r1);
            async move {
                let res = t
                    .request(
                        &p,
                        OP_SLOW,
                        Bytes::new(),
                        CallOptions::default().with_timeout(DurationNs::from_millis(50)),
                    )
                    .await;
                *slot.lock().unwrap() = Some(res);
            }
        })
        .unwrap();
    client
        .spawn({
            let t = transport.clone();
            let p = server_peer.clone();
            let clock = client.clock().clone();
            let slot = Arc::clone(&r2);
            async move {
                // Arrive after request 1 acquired the single inbound permit on server.
                clock.sleep(DurationNs::from_millis(10)).await;
                let res = t
                    .request(&p, OP_SLOW, Bytes::new(), CallOptions::default())
                    .await;
                *slot.lock().unwrap() = Some(res);
            }
        })
        .unwrap();

    sim.run_until_idle().unwrap();
    assert_eq!(
        r1.lock().unwrap().clone(),
        Some(Err(TransportError::TimedOut))
    );
    assert_eq!(
        r2.lock().unwrap().clone(),
        Some(Err(TransportError::Overloaded))
    );
    assert!(
        cancel_flag.load(Ordering::SeqCst),
        "timed-out request must synchronously cancel remote PeerContext"
    );
    assert_eq!(
        sim.host_outbound_available_permits(client.host_id())
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        sim.host_inbound_available_permits(server.host_id())
            .unwrap(),
        Some(1)
    );
    assert_eq!(sim.active_transfer_count(), 0);

    // Every single one of ADR 0006's seven TransportError variants recorded.
    let tel = sim.host_network_telemetry(client.host_id()).unwrap();
    for variant in TransportError::ALL {
        assert!(
            tel.error_count(variant) >= 1,
            "expected telemetry error count >= 1 for {variant:?}"
        );
    }
}

#[test]
fn asymmetric_uplink_queue_serialization_and_directional_independence() {
    // Exact integer serialization math sanity checks (zero floats).
    assert_eq!(
        serialization_delay_ns(1_875_000, mbps(15)),
        DurationNs::from_secs(1)
    );
    assert_eq!(
        serialization_delay_ns(1_000_000, mbps(100)),
        DurationNs::from_millis(80)
    );
    assert_eq!(
        serialization_delay_ns(2_000_000, bytes_per_sec(2_000_000)),
        DurationNs::from_secs(1)
    );
    assert_eq!(serialization_delay_ns(0, mbps(15)), DurationNs::ZERO);

    let mut sim = Simulator::with_seed(10);

    // Oak: home broadband 100 Mbps down / 15 Mbps up, 20 ms RTT, zero jitter.
    let oak_link = LinkProfile::home_broadband().with_max_jitter(DurationNs::ZERO);
    // Cedar & Maple: institutional fiber 1 Gbps symmetric, 10 ms RTT, zero jitter.
    // Effective RTT between Oak (20 ms) and Cedar/Maple (10 ms) = 15 ms (7.5 ms each leg).
    let fiber_link = LinkProfile::institutional_fiber().with_max_jitter(DurationNs::ZERO);

    let oak = sim
        .add_host(HostConfig::new(16_384).with_link_profile(oak_link))
        .unwrap();
    let cedar = sim
        .add_host(HostConfig::new(16_384).with_link_profile(fiber_link))
        .unwrap();
    let maple = sim
        .add_host(HostConfig::new(16_384).with_link_profile(fiber_link))
        .unwrap();

    // 1_875_000 bytes = 15_000_000 bits = EXACTLY 1_000 ms on Oak's 15 Mbps uplink!
    let big_obj = Bytes::from(vec![0x42u8; 1_875_000]);
    oak.register_handler(StaticResponseHandler::new(big_obj.clone(), Vec::new()));

    // Cedar also serves a 1_000_000-byte object (80 ms on Oak's 100 Mbps downlink).
    let down_obj = Bytes::from(vec![0x99u8; 1_000_000]);
    cedar.register_handler(StaticResponseHandler::new(down_obj.clone(), Vec::new()));

    let oak_peer = oak.peer_id().clone();
    let cedar_peer = cedar.peer_id().clone();

    let t_cedar_done = Arc::new(Mutex::new(None));
    let t_maple_done = Arc::new(Mutex::new(None));
    let t_oak_down_done = Arc::new(Mutex::new(None));

    // Cedar and Maple both fetch 1.875 MB concurrently from Oak at t = 0.
    cedar
        .spawn({
            let transport = cedar.transport().clone();
            let clock = cedar.clock().clone();
            let peer = oak_peer.clone();
            let slot = Arc::clone(&t_cedar_done);
            async move {
                let bytes = transport
                    .request(&peer, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
                    .unwrap();
                assert_eq!(bytes.len(), 1_875_000);
                *slot.lock().unwrap() = Some(clock.now());
            }
        })
        .unwrap();

    maple
        .spawn({
            let transport = maple.transport().clone();
            let clock = maple.clock().clone();
            let peer = oak_peer.clone();
            let slot = Arc::clone(&t_maple_done);
            async move {
                let bytes = transport
                    .request(&peer, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
                    .unwrap();
                assert_eq!(bytes.len(), 1_875_000);
                *slot.lock().unwrap() = Some(clock.now());
            }
        })
        .unwrap();

    // Simultaneously at t = 0 (before Cedar's and Maple's requests arrive at
    // Oak at t = 7.5 ms and saturate Oak's 15 Mbps uplink until t = 2_007.5 ms),
    // Oak sends its fetch to Cedar; Cedar's 1 MB response arrives over Oak's
    // independent 100 Mbps downlink [15 ms, 95 ms] while Oak's uplink is 100%
    // saturated!
    oak.spawn({
        let transport = oak.transport().clone();
        let clock = oak.clock().clone();
        let peer = cedar_peer.clone();
        let slot = Arc::clone(&t_oak_down_done);
        async move {
            let bytes = transport
                .request(&peer, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                .await
                .unwrap();
            assert_eq!(bytes.len(), 1_000_000);
            *slot.lock().unwrap() = Some(clock.now());
        }
    })
    .unwrap();

    sim.run_until_idle().unwrap();

    let cedar_ns = t_cedar_done.lock().unwrap().unwrap().as_nanos();
    let maple_ns = t_maple_done.lock().unwrap().unwrap().as_nanos();
    let oak_down_ns = t_oak_down_done.lock().unwrap().unwrap().as_nanos();

    // Effective RTT = (20ms + 10ms) / 2 = 15ms (7.5ms fwd + 7.5ms return).
    // Cedar gets Oak's uplink [7.5ms, 1007.5ms] + 7.5ms return prop = 1015ms exact!
    assert_eq!(cedar_ns, DurationNs::from_millis(1_015).as_nanos());
    // Maple queues behind Cedar on Oak's 15 Mbps uplink: [1007.5ms, 2007.5ms] + 7.5ms = 2015ms exact!
    assert_eq!(maple_ns, DurationNs::from_millis(2_015).as_nanos());

    // Oak's 100 Mbps downlink completed independently while its 15 Mbps uplink
    // was completely saturated: 15ms RTT + 80ms downlink = 95ms exact!
    assert_eq!(oak_down_ns, DurationNs::from_millis(95).as_nanos());
}

#[test]
fn cancelling_in_flight_request_and_dropping_stream_releases_permits_and_queue_slots() {
    let mut sim = Simulator::with_seed(11);

    let oak_link = LinkProfile::home_broadband().with_max_jitter(DurationNs::ZERO);
    let fiber_link = LinkProfile::institutional_fiber().with_max_jitter(DurationNs::ZERO);

    let oak = sim
        .add_host(
            HostConfig::new(16_384)
                .with_link_profile(oak_link)
                .with_max_concurrent_inbound(3),
        )
        .unwrap();
    let c1 = sim
        .add_host(
            HostConfig::new(16_384)
                .with_link_profile(fiber_link)
                .with_max_concurrent_outbound(1),
        )
        .unwrap();
    let c2 = sim
        .add_host(
            HostConfig::new(16_384)
                .with_link_profile(fiber_link)
                .with_max_concurrent_outbound(1),
        )
        .unwrap();
    let c3 = sim
        .add_host(
            HostConfig::new(16_384)
                .with_link_profile(fiber_link)
                .with_max_concurrent_outbound(1),
        )
        .unwrap();

    // 1.875 MB takes 1_000 ms on Oak's 15 Mbps uplink.
    let big = Bytes::from(vec![7u8; 1_875_000]);
    oak.register_handler(StaticResponseHandler::new(big, Vec::new()));

    let oak_peer = oak.peer_id().clone();
    let cancel_c1 = CancellationToken::new();
    let cancel_c3 = CancellationToken::new();
    let c1_res = Arc::new(Mutex::new(None));
    let c2_done_at = Arc::new(Mutex::new(None));
    let c3_res = Arc::new(Mutex::new(None));
    let mid_flight_snap = Arc::new(Mutex::new(None));

    c1.spawn({
        let transport = c1.transport().clone();
        let peer = oak_peer.clone();
        let token = cancel_c1.clone();
        let slot = Arc::clone(&c1_res);
        async move {
            let res = transport
                .request(
                    &peer,
                    OP_GET_OBJ,
                    Bytes::new(),
                    CallOptions::default().with_cancel(token),
                )
                .await;
            *slot.lock().unwrap() = Some(res);
        }
    })
    .unwrap();

    c2.spawn({
        let transport = c2.transport().clone();
        let clock = c2.clock().clone();
        let peer = oak_peer.clone();
        let slot = Arc::clone(&c2_done_at);
        async move {
            let bytes = transport
                .request(&peer, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                .await
                .unwrap();
            assert_eq!(bytes.len(), 1_875_000);
            *slot.lock().unwrap() = Some(clock.now());
        }
    })
    .unwrap();

    // c3 queues behind c1 and c2 on Oak's uplink, then cancels before starting.
    c3.spawn({
        let transport = c3.transport().clone();
        let peer = oak_peer.clone();
        let token = cancel_c3.clone();
        let slot = Arc::clone(&c3_res);
        async move {
            let res = transport
                .request(
                    &peer,
                    OP_GET_OBJ,
                    Bytes::new(),
                    CallOptions::default().with_cancel(token),
                )
                .await;
            *slot.lock().unwrap() = Some(res);
        }
    })
    .unwrap();

    // Cancel queued c3 at t = 100 ms before it ever reaches Oak's uplink head.
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_millis(100).as_nanos()),
        move |_| {
            cancel_c3.cancel();
        },
    )
    .unwrap();

    // Snapshot live telemetry mid-transfer at t = 107.5 ms (100 ms into c1's
    // response on Oak's 15 Mbps uplink, 92.5 ms received by c1 after 7.5 ms prop).
    let oak_id = oak.host_id();
    let c1_id = c1.host_id();
    let c2_id = c2.host_id();
    let c3_id = c3.host_id();
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_micros(107_500).as_nanos()),
        {
            let snap_slot = Arc::clone(&mid_flight_snap);
            move |s| {
                *snap_slot.lock().unwrap() = Some(s.network_telemetry());
            }
        },
    )
    .unwrap();

    // Cancel c1 at t = 200 ms while c1 is occupying Oak's uplink and c2 is queued!
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_millis(200).as_nanos()),
        move |_| {
            cancel_c1.cancel();
        },
    )
    .unwrap();

    sim.run_until_idle().unwrap();

    assert_eq!(
        c1_res.lock().unwrap().clone(),
        Some(Err(TransportError::Cancelled))
    );
    assert_eq!(
        c3_res.lock().unwrap().clone(),
        Some(Err(TransportError::Cancelled))
    );
    // Without cancellation, c2 would have finished at 2_015 ms.
    // Because cancelling c1 cancelled its queued uplink event at t = 200 ms,
    // c2 immediately took the uplink [200 ms, 1_200 ms] + 7.5 ms return prop = 1_207.5 ms!
    assert_eq!(
        c2_done_at.lock().unwrap().unwrap().as_nanos(),
        DurationNs::from_micros(1_207_500).as_nanos()
    );

    // Verify live mid-flight snapshot at t = 107.5 ms (100 ms tx, 92.5 ms rx).
    let snap = mid_flight_snap.lock().unwrap().clone().unwrap();
    assert_eq!(
        snap.host(oak_id).unwrap().tx_bytes,
        serialized_bytes_in(DurationNs::from_millis(100), mbps(15), 1_875_000)
    );
    assert_eq!(
        snap.host(c1_id).unwrap().rx_bytes,
        serialized_bytes_in(DurationNs::from_micros(92_500), mbps(15), 1_875_000)
    );
    assert_eq!(snap.host(c2_id).unwrap().rx_bytes, 0);
    assert_eq!(snap.host(c3_id).unwrap().rx_bytes, 0);

    // Verify exact final partial byte accounting:
    // - c1 transmitted on Oak's uplink for 192.5 ms -> 360_937 bytes (not 1_875_000!)
    // - c1 received for 185.0 ms after 7.5 ms propagation -> 346_875 bytes
    // - c2 received full 1_875_000 bytes
    // - c3 was cancelled while queued -> contributed 0 bytes to Oak and c3!
    let expected_c1_tx = serialized_bytes_in(DurationNs::from_micros(192_500), mbps(15), 1_875_000);
    let expected_c1_rx = serialized_bytes_in(DurationNs::from_micros(185_000), mbps(15), 1_875_000);
    assert_eq!(expected_c1_tx, 360_937);
    assert_eq!(expected_c1_rx, 346_875);
    assert_eq!(
        sim.host_network_telemetry(oak_id).unwrap().tx_bytes,
        expected_c1_tx + 1_875_000
    );
    assert_eq!(
        sim.host_network_telemetry(c1_id).unwrap().rx_bytes,
        expected_c1_rx
    );
    assert_eq!(
        sim.host_network_telemetry(c2_id).unwrap().rx_bytes,
        1_875_000
    );
    assert_eq!(sim.host_network_telemetry(c3_id).unwrap().rx_bytes, 0);

    // Verify partial tx/rx accounting on forward-leg cancellation and silent drop.
    let big_req = Bytes::from(vec![0x5Au8; 1_875_000]);
    let fiber_server = sim
        .add_host(
            HostConfig::new(16_384)
                .with_link_profile(fiber_link)
                .with_max_request_bytes(2_000_000),
        )
        .unwrap();
    fiber_server.register_handler(StaticResponseHandler::new(Bytes::new(), Vec::new()));
    let fs_peer = fiber_server.peer_id().clone();
    let oak_tx_before = sim.host_network_telemetry(oak_id).unwrap().tx_bytes;

    let fwd_err = sim
        .block_on({
            let t = oak.transport().clone();
            let p = fs_peer.clone();
            let payload = big_req.clone();
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    payload,
                    CallOptions::default().with_timeout(DurationNs::from_millis(200)),
                )
                .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(fwd_err, TransportError::TimedOut);
    let expected_fwd_tx = serialized_bytes_in(DurationNs::from_millis(200), mbps(15), 1_875_000);
    let expected_fwd_rx =
        serialized_bytes_in(DurationNs::from_micros(192_500), mbps(15), 1_875_000);
    assert_eq!(
        sim.host_network_telemetry(oak_id).unwrap().tx_bytes - oak_tx_before,
        expected_fwd_tx
    );
    assert_eq!(
        sim.host_network_telemetry(fiber_server.host_id())
            .unwrap()
            .rx_bytes,
        expected_fwd_rx
    );

    // SilentDrop interrupted mid-uplink serialization charges only partial tx_bytes and 0 rx_bytes.
    let oak_tx_before_sd = sim.host_network_telemetry(oak_id).unwrap().tx_bytes;
    let fs_rx_before_sd = sim
        .host_network_telemetry(fiber_server.host_id())
        .unwrap()
        .rx_bytes;
    sim.inject_next_fault(
        Some(oak_id),
        Some(fiber_server.host_id()),
        Some(OP_GET_OBJ),
        SimFaultAction::SilentDrop,
    );
    let sd_err = sim
        .block_on({
            let t = oak.transport().clone();
            let p = fs_peer;
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    big_req,
                    CallOptions::default().with_timeout(DurationNs::from_millis(100)),
                )
                .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(sd_err, TransportError::TimedOut);
    assert_eq!(
        sim.host_network_telemetry(oak_id).unwrap().tx_bytes - oak_tx_before_sd,
        serialized_bytes_in(DurationNs::from_millis(100), mbps(15), 1_875_000)
    );
    assert_eq!(
        sim.host_network_telemetry(fiber_server.host_id())
            .unwrap()
            .rx_bytes,
        fs_rx_before_sd
    );

    assert_eq!(c1.outbound_available_permits(), Some(1));
    assert_eq!(c2.outbound_available_permits(), Some(1));
    assert_eq!(c3.outbound_available_permits(), Some(1));
    assert_eq!(oak.inbound_available_permits(), Some(3));
    assert_eq!(sim.active_transfer_count(), 0);

    // Part 2: Pull-based backpressure & early drop of BoxChunkStream.
    let produced = Arc::new(AtomicUsize::new(0));
    let remote_cancelled = Arc::new(AtomicBool::new(false));
    let oak_tasks = oak.tasks().clone();

    struct BackpressuredStreamHandler {
        tasks: collective_runtime::TaskGroupHandle,
        produced: Arc<AtomicUsize>,
        remote_cancelled: Arc<AtomicBool>,
    }

    impl PeerHandler for BackpressuredStreamHandler {
        fn handle_request<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
            Box::pin(async { Err(TransportError::Rejected) })
        }

        fn handle_stream<'a>(
            &'a self,
            ctx: &'a PeerContext,
            _op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            let (tx, rx) = bounded_channel::<Result<Bytes, TransportError>>(1);
            let stream_cancel = ctx.cancel().clone();
            let produced = Arc::clone(&self.produced);
            let remote_cancelled = Arc::clone(&self.remote_cancelled);
            let _ = self.tasks.spawn(async move {
                for i in 0..10u8 {
                    if stream_cancel.is_cancelled() {
                        remote_cancelled.store(true, Ordering::SeqCst);
                        return;
                    }
                    let sent = tx.send(Ok(Bytes::from(vec![i; 1024]))).await;
                    if sent.is_err() {
                        remote_cancelled.store(stream_cancel.is_cancelled(), Ordering::SeqCst);
                        return;
                    }
                    produced.fetch_add(1, Ordering::SeqCst);
                }
            });
            Box::pin(async move { Ok(BoxChunkStream::from_channel(rx, ctx.cancel().clone())) })
        }
    }

    oak.register_handler(Arc::new(BackpressuredStreamHandler {
        tasks: oak_tasks,
        produced: Arc::clone(&produced),
        remote_cancelled: Arc::clone(&remote_cancelled),
    }));

    let c1_transport = c1.transport().clone();
    let mut stream = sim
        .block_on({
            let t = c1_transport.clone();
            let p = oak_peer.clone();
            async move {
                t.open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();

    // While the stream is open, both outbound and inbound permits are held!
    assert_eq!(c1.outbound_available_permits(), Some(0));
    assert_eq!(oak.inbound_available_permits(), Some(2));
    assert_eq!(sim.active_transfer_count(), 1);

    // Backpressure: bounded channel(1) lets producer enqueue at most 1-2 items
    // before blocking until the consumer pulls!
    sim.run_for(DurationNs::from_millis(50)).unwrap();
    let produced_before_pull = produced.load(Ordering::SeqCst);
    assert!(
        produced_before_pull <= 2,
        "producer must pause under backpressure (produced {produced_before_pull})"
    );

    // Pull 1 chunk, then drop the stream early.
    let first = sim
        .block_on(async move {
            let chunk = stream.next_chunk().await.unwrap().unwrap();
            drop(stream);
            chunk
        })
        .unwrap();
    assert_eq!(first.len(), 1024);

    // Immediately after drop: permits on BOTH sides are freed and remote
    // PeerContext was cancelled synchronously!
    assert_eq!(c1.outbound_available_permits(), Some(1));
    assert_eq!(oak.inbound_available_permits(), Some(3));
    assert_eq!(sim.active_transfer_count(), 0);
    sim.run_until_idle().unwrap();
    assert!(remote_cancelled.load(Ordering::SeqCst));
}

#[test]
fn nat_restricted_allows_outbound_and_blocks_inbound_direct_dials() {
    let mut sim = Simulator::with_seed(12);
    let oak = sim
        .add_host(
            HostConfig::new(8192)
                .with_name("oak-public")
                .with_reachability(ReachabilityMode::PublicDirect)
                .with_link_profile(LinkProfile::home_broadband().with_max_jitter(DurationNs::ZERO)),
        )
        .unwrap();
    let pine = sim
        .add_host(
            HostConfig::new(8192)
                .with_name("pine-nat")
                .with_reachability(ReachabilityMode::NatRestricted)
                .with_link_profile(LinkProfile::home_broadband().with_max_jitter(DurationNs::ZERO)),
        )
        .unwrap();

    let oak_handler = StaticResponseHandler::new(Bytes::from_static(b"from-oak"), Vec::new());
    let pine_handler = StaticResponseHandler::new(Bytes::from_static(b"from-pine"), Vec::new());
    oak.register_handler(Arc::clone(&oak_handler) as Arc<dyn PeerHandler>);
    pine.register_handler(Arc::clone(&pine_handler) as Arc<dyn PeerHandler>);

    // Outbound from NAT-restricted Pine -> PublicDirect Oak SUCCEEDS!
    let outbound_res = sim
        .block_on({
            let t = pine.transport().clone();
            let p = oak.peer_id().clone();
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from_static(b"hi"),
                    CallOptions::default(),
                )
                .await
            }
        })
        .unwrap();
    assert_eq!(outbound_res, Ok(Bytes::from_static(b"from-oak")));
    assert_eq!(oak_handler.call_count(), 1);

    // Inbound direct dial from PublicDirect Oak -> NAT-restricted Pine FAILS with Unreachable!
    let oak_tx_before = sim.host_network_telemetry(oak.host_id()).unwrap().tx_bytes;
    let pine_rx_before = sim.host_network_telemetry(pine.host_id()).unwrap().rx_bytes;
    let inbound_res = sim
        .block_on({
            let t = oak.transport().clone();
            let p = pine.peer_id().clone();
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from_static(b"hi"),
                    CallOptions::default(),
                )
                .await
            }
        })
        .unwrap();
    assert_eq!(inbound_res, Err(TransportError::Unreachable));
    assert_eq!(
        pine_handler.call_count(),
        0,
        "NAT-blocked inbound dial must never reach handler"
    );
    assert_eq!(
        sim.host_network_telemetry(oak.host_id()).unwrap().tx_bytes,
        oak_tx_before
    );
    assert_eq!(
        sim.host_network_telemetry(pine.host_id()).unwrap().rx_bytes,
        pine_rx_before
    );
}

#[test]
fn tor_circuit_setup_amortization_idle_expiry_rotation_throughput_and_nat_onion_reachability() {
    let mut sim = Simulator::with_seed(13);

    // Zero-jitter Tor profile matching ADR 0005 walkthrough:
    // 400 ms 6-hop setup, 250 ms RTT, 2 MB/s (16 Mbps) per-circuit cap,
    // 60 s idle expiry, 180 s max lifetime rotation.
    let tor_profile = TorCircuitProfile::standard()
        .with_circuit_setup_delay(DurationNs::from_millis(400))
        .with_circuit_setup_jitter(DurationNs::ZERO)
        .with_base_rtt(DurationNs::from_millis(250))
        .with_max_jitter(DurationNs::ZERO)
        .with_per_circuit_bps(bytes_per_sec(2_000_000))
        .with_idle_expiry(DurationNs::from_secs(60))
        .with_max_lifetime(Some(DurationNs::from_secs(180)));

    let fast_fiber = LinkProfile::institutional_fiber().with_max_jitter(DurationNs::ZERO);

    // Hidden onion host: accepts inbound across NAT via simulated onion service,
    // blocks direct-only callers!
    let hidden_onion = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("hidden-onion")
                .with_tor_profile(fast_fiber, tor_profile),
        )
        .unwrap();

    // Pine: behind NAT (`NatRestricted`), outbound-only over Tor!
    let pine = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("pine-nat-tor")
                .with_reachability(ReachabilityMode::NatRestricted)
                .with_tor_profile(fast_fiber, tor_profile),
        )
        .unwrap();

    // Clearnet-only Oak: cannot dial onion-only host!
    let oak_direct = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("oak-direct")
                .with_link_profile(fast_fiber),
        )
        .unwrap();

    let onion_handler = StaticResponseHandler::new(Bytes::from_static(b"onion-ok"), Vec::new());
    hidden_onion.register_handler(Arc::clone(&onion_handler) as Arc<dyn PeerHandler>);
    pine.register_handler(StaticResponseHandler::new(
        Bytes::from_static(b"pine-unreach"),
        Vec::new(),
    ));

    // Clearnet Oak dialing hidden_onion -> Unreachable.
    let clearnet_dial = sim
        .block_on({
            let t = oak_direct.transport().clone();
            let p = hidden_onion.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(clearnet_dial, Err(TransportError::Unreachable));

    // hidden_onion dialing NatRestricted Pine -> Unreachable (Pine has no onion service).
    let rev_dial = sim
        .block_on({
            let t = hidden_onion.transport().clone();
            let p = pine.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(rev_dial, Err(TransportError::Unreachable));

    // 1. Cold Call 1 (t = 0): pays 400 ms 6-hop setup + 250 ms RTT (+ 64 ns for 8-byte response on 1 Gbps/16 Mbps).
    let t0 = sim.now();
    let res1 = sim
        .block_on({
            let t = pine.transport().clone();
            let p = hidden_onion.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(res1, Bytes::from_static(b"onion-ok"));
    assert_eq!(
        onion_handler.last_caller(),
        Some((Some(pine.peer_id().clone()), TransportKind::Tor))
    );
    let cold_elapsed = sim.now().saturating_duration_since(t0);
    // 400 ms setup + 250 ms RTT + 4 us serialization of 8 bytes at 16 Mbps = 650_004_000 ns!
    let ser_8_bytes = serialization_delay_ns(8, bytes_per_sec(2_000_000));
    assert_eq!(
        cold_elapsed,
        DurationNs::from_millis(400 + 250).saturating_add(ser_8_bytes)
    );
    assert!(sim.has_active_tor_circuit(pine.host_id(), hidden_onion.host_id()));

    // 2. Warm Call 2 (after 10 s idle < 60 s idle_expiry): REUSES circuit, 0 ms setup!
    sim.run_for(DurationNs::from_secs(10)).unwrap();
    let t1 = sim.now();
    let res2 = sim
        .block_on({
            let t = pine.transport().clone();
            let p = hidden_onion.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(res2, Bytes::from_static(b"onion-ok"));
    let warm_elapsed = sim.now().saturating_duration_since(t1);
    assert_eq!(
        warm_elapsed,
        DurationNs::from_millis(250).saturating_add(ser_8_bytes)
    );

    let tel_after_reuse = sim.host_network_telemetry(pine.host_id()).unwrap();
    assert_eq!(tel_after_reuse.tor_circuits_opened, 1);
    assert_eq!(tel_after_reuse.tor_circuits_reused, 1);
    assert_eq!(tel_after_reuse.tor_circuits_closed, 0);

    // 3. Cold Call 3 (after 65 s idle >= 60 s idle_expiry): circuit EXPIRES and rebuilds!
    sim.run_for(DurationNs::from_secs(65)).unwrap();
    assert!(!sim.has_active_tor_circuit(pine.host_id(), hidden_onion.host_id()));
    let t2 = sim.now();
    let res3 = sim
        .block_on({
            let t = pine.transport().clone();
            let p = hidden_onion.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(res3, Bytes::from_static(b"onion-ok"));
    let rebuilt_elapsed = sim.now().saturating_duration_since(t2);
    assert_eq!(
        rebuilt_elapsed,
        DurationNs::from_millis(400 + 250).saturating_add(ser_8_bytes)
    );

    let tel_after_expiry = sim.host_network_telemetry(pine.host_id()).unwrap();
    assert_eq!(tel_after_expiry.tor_circuits_opened, 2);
    assert_eq!(tel_after_expiry.tor_circuits_reused, 1);
    assert_eq!(tel_after_expiry.tor_circuits_closed, 1);

    // 4. Max-lifetime forced rotation: keep circuit warm every 40 s until past 180 s lifetime.
    for _ in 0..4 {
        sim.run_for(DurationNs::from_secs(40)).unwrap();
        let _ = sim
            .block_on({
                let t = pine.transport().clone();
                let p = hidden_onion.peer_id().clone();
                async move {
                    t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                        .await
                }
            })
            .unwrap()
            .unwrap();
    }
    // Now >160 s elapsed since Circuit #2 opened; advance another 30 s (> 180 s max_lifetime, < 60 s idle).
    sim.run_for(DurationNs::from_secs(30)).unwrap();
    assert!(!sim.has_active_tor_circuit(pine.host_id(), hidden_onion.host_id()));
    let t_rot = sim.now();
    let _ = sim
        .block_on({
            let t = pine.transport().clone();
            let p = hidden_onion.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        sim.now().saturating_duration_since(t_rot),
        DurationNs::from_millis(400 + 250).saturating_add(ser_8_bytes)
    );
    let tel_after_rot = sim.host_network_telemetry(pine.host_id()).unwrap();
    assert_eq!(tel_after_rot.tor_circuits_opened, 3);
    assert_eq!(tel_after_rot.tor_circuits_closed, 2);

    // 5. Lower per-circuit throughput (2 MB/s) throttles a 2_000_000-byte response
    // to 1_000 ms serialization + 250 ms RTT = 1_250 ms even over 1 Gbps fiber!
    hidden_onion.register_handler(StaticResponseHandler::new(
        Bytes::from(vec![0x55u8; 2_000_000]),
        Vec::new(),
    ));
    let t_bulk = sim.now();
    let bulk = sim
        .block_on({
            let t = pine.transport().clone();
            let p = hidden_onion.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(bulk.len(), 2_000_000);
    // Warm circuit reused: 250 ms RTT + 1_000 ms at 2 MB/s = 1_250 ms exact!
    assert_eq!(
        sim.now().saturating_duration_since(t_bulk),
        DurationNs::from_millis(1_250)
    );
}

#[test]
fn tor_circuit_build_coalesces_concurrent_callers_and_cancels_cleanly_when_abandoned() {
    let mut sim = Simulator::with_seed(17);
    let tor = TorCircuitProfile::standard()
        .with_circuit_setup_delay(DurationNs::from_millis(400))
        .with_circuit_setup_jitter(DurationNs::ZERO)
        .with_base_rtt(DurationNs::from_millis(100))
        .with_max_jitter(DurationNs::ZERO);

    let a = sim
        .add_host(HostConfig::new(8192).with_tor_profile(LinkProfile::ideal(), tor))
        .unwrap();
    let b = sim
        .add_host(HostConfig::new(8192).with_tor_profile(LinkProfile::ideal(), tor))
        .unwrap();
    b.register_handler(StaticResponseHandler::new(
        Bytes::from_static(b"ok"),
        Vec::new(),
    ));
    let b_peer = b.peer_id().clone();

    // 1. Sole caller cancels mid-build at t = 100 ms -> circuit build event is
    //    cancelled cleanly with zero leaked circuits or pending events!
    let cancel_sole = CancellationToken::new();
    let sole_res = Arc::new(Mutex::new(None));
    a.spawn({
        let t = a.transport().clone();
        let p = b_peer.clone();
        let token = cancel_sole.clone();
        let slot = Arc::clone(&sole_res);
        async move {
            let res = t
                .request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::new(),
                    CallOptions::default().with_cancel(token),
                )
                .await;
            *slot.lock().unwrap() = Some(res);
        }
    })
    .unwrap();
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_millis(100).as_nanos()),
        move |_| cancel_sole.cancel(),
    )
    .unwrap();
    sim.run_until_idle().unwrap();

    assert_eq!(
        sole_res.lock().unwrap().clone(),
        Some(Err(TransportError::Cancelled))
    );
    assert_eq!(sim.active_tor_circuit_count(), 0);
    assert_eq!(sim.active_transfer_count(), 0);
    assert_eq!(
        sim.host_network_telemetry(a.host_id())
            .unwrap()
            .tor_circuits_opened,
        0
    );

    // 2. Two concurrent callers coalesce onto one 400 ms build; cancelling
    //    caller 1 mid-build still lets caller 2 finish on that same circuit!
    let cancel_first = CancellationToken::new();
    let r1 = Arc::new(Mutex::new(None));
    let r2 = Arc::new(Mutex::new(None));
    let t_start = sim.now();
    a.spawn({
        let t = a.transport().clone();
        let p = b_peer.clone();
        let token = cancel_first.clone();
        let slot = Arc::clone(&r1);
        async move {
            let res = t
                .request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::new(),
                    CallOptions::default().with_cancel(token),
                )
                .await;
            *slot.lock().unwrap() = Some(res);
        }
    })
    .unwrap();
    a.spawn({
        let t = a.transport().clone();
        let p = b_peer.clone();
        let clock = a.clock().clone();
        let slot = Arc::clone(&r2);
        async move {
            let res = t
                .request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                .await;
            *slot.lock().unwrap() = Some((res, clock.now()));
        }
    })
    .unwrap();
    sim.schedule_action_after(DurationNs::from_millis(150), move |_| {
        cancel_first.cancel();
    });
    sim.run_until_idle().unwrap();

    assert_eq!(
        r1.lock().unwrap().clone(),
        Some(Err(TransportError::Cancelled))
    );
    let (res2, done_at) = r2.lock().unwrap().clone().unwrap();
    assert_eq!(res2, Ok(Bytes::from_static(b"ok")));
    let ser_2 = serialization_delay_ns(2, bytes_per_sec(2_000_000));
    assert_eq!(
        done_at.saturating_duration_since(t_start),
        DurationNs::from_millis(400 + 100).saturating_add(ser_2)
    );
    let tel = sim.host_network_telemetry(a.host_id()).unwrap();
    assert_eq!(tel.tor_circuits_opened, 1);
    assert_eq!(tel.tor_circuits_reused, 1);
    assert_eq!(sim.active_transfer_count(), 0);
}

#[test]
fn partitions_symmetric_and_one_way_plus_host_lifecycle_integration() {
    let mut sim = Simulator::with_seed(14);
    let a = sim
        .add_host(HostConfig::new(8192).with_link_profile(LinkProfile::ideal()))
        .unwrap();
    let b = sim
        .add_host(HostConfig::new(8192).with_link_profile(LinkProfile::ideal()))
        .unwrap();

    let a_handler = StaticResponseHandler::new(Bytes::from_static(b"from-a"), Vec::new());
    let b_handler = StaticResponseHandler::new(
        Bytes::from_static(b"from-b"),
        vec![Bytes::from_static(b"c0"), Bytes::from_static(b"c1")],
    );
    a.register_handler(Arc::clone(&a_handler) as Arc<dyn PeerHandler>);
    b.register_handler(Arc::clone(&b_handler) as Arc<dyn PeerHandler>);

    // 1. Symmetric partition blocks both directions, heals cleanly.
    sim.partition_hosts(a.host_id(), b.host_id()).unwrap();
    assert!(sim.is_partitioned(a.host_id(), b.host_id()));
    assert!(sim.is_partitioned(b.host_id(), a.host_id()));

    let res_ab = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(res_ab, Err(TransportError::Unreachable));
    assert_eq!(b_handler.call_count(), 0);

    sim.heal_partition(a.host_id(), b.host_id()).unwrap();
    let res_ab = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(res_ab, Ok(Bytes::from_static(b"from-b")));

    // 2. One-way partition (a -> b blocked; b -> a open).
    let b_calls_before = b_handler.call_count();
    let a_calls_before = a_handler.call_count();
    sim.partition_one_way(a.host_id(), b.host_id()).unwrap();
    assert!(sim.is_partitioned(a.host_id(), b.host_id()));
    assert!(!sim.is_partitioned(b.host_id(), a.host_id()));

    // a -> b fails immediately on forward check without touching b's handler.
    let res_ab = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(res_ab, Err(TransportError::Unreachable));
    assert_eq!(b_handler.call_count(), b_calls_before);

    // b -> a reaches a's handler (forward open), then fails on return leg (a -> b blocked)!
    let res_ba = sim
        .block_on({
            let t = b.transport().clone();
            let p = a.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(res_ba, Err(TransportError::Unreachable));
    assert_eq!(a_handler.call_count(), a_calls_before + 1);

    sim.heal_one_way_partition(a.host_id(), b.host_id())
        .unwrap();

    // 3. Laptop sleep immediately fails dials with Unreachable, collapses
    //    active streams, and preserves handler across wake_host!
    let mut stream = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();

    sim.sleep_host(b.host_id()).unwrap();

    let chunk_after_sleep = sim
        .block_on(async move { stream.next_chunk().await })
        .unwrap();
    assert_eq!(chunk_after_sleep, Some(Err(TransportError::Unreachable)));

    let dial_sleeping = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(dial_sleeping, Err(TransportError::Unreachable));

    // Wake B: preserved handler immediately resumes serving!
    sim.wake_host(b.host_id()).unwrap();
    let dial_awake = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(dial_awake, Ok(Bytes::from_static(b"from-b")));

    // 4. Abrupt crash clears handler, fails dials with Unreachable, and
    //    invalidates stale HostContext transports with Cancelled!
    let stale_b_transport = b.transport().clone();
    sim.crash_host(b.host_id()).unwrap();

    let dial_crashed = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(dial_crashed, Err(TransportError::Unreachable));

    let stale_call = sim
        .block_on({
            let t = stale_b_transport;
            let p = a.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(stale_call, Err(TransportError::Cancelled));

    // Restart B: needs fresh handler registration on boot_generation 1.
    let b_restarted = sim.restart_host(b.host_id()).unwrap();
    assert_eq!(b_restarted.boot_generation(), 1);
    let dial_before_rereg = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(dial_before_rereg, Err(TransportError::Unreachable));
    assert!(b_restarted.register_handler(Arc::clone(&b_handler) as Arc<dyn PeerHandler>));
    let dial_after_rereg = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(dial_after_rereg, Ok(Bytes::from_static(b"from-b")));

    // 5. Permanent departure fails all dials forever with Unreachable.
    sim.depart_host(b.host_id()).unwrap();
    let dial_departed = sim
        .block_on({
            let t = a.transport().clone();
            let p = b.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(dial_departed, Err(TransportError::Unreachable));
    assert_eq!(sim.active_transfer_count(), 0);
}

#[test]
fn fault_hooks_corrupt_bytes_malformed_oversized_tarpit_silent_drop_and_mid_stream_drop() {
    let mut sim = Simulator::with_seed(15);

    let tor = TorCircuitProfile::standard()
        .with_circuit_setup_delay(DurationNs::from_millis(100))
        .with_circuit_setup_jitter(DurationNs::ZERO)
        .with_base_rtt(DurationNs::from_millis(20))
        .with_max_jitter(DurationNs::ZERO);

    let client = sim
        .add_host(
            HostConfig::new(8192)
                .with_tor_profile(LinkProfile::ideal(), tor)
                .with_max_concurrent_outbound(1),
        )
        .unwrap();
    let adversary = sim
        .add_host(
            HostConfig::new(8192)
                .with_tor_profile(LinkProfile::ideal(), tor)
                .with_max_concurrent_inbound(1),
        )
        .unwrap();

    let genuine = Bytes::from_static(b"genuine-page-1890");
    let expected_cid = Cid::from_draft_sha256(&genuine);
    adversary.register_handler(StaticResponseHandler::new(
        genuine.clone(),
        vec![
            Bytes::from_static(b"chunk-0"),
            Bytes::from_static(b"chunk-1"),
            Bytes::from_static(b"chunk-2"),
            Bytes::from_static(b"chunk-3"),
        ],
    ));

    let adv_peer = adversary.peer_id().clone();
    let transport = client.transport().clone();

    // 1. Bit-flip / corrupt bytes: transport returns Ok(corrupted), CID check catches it!
    sim.inject_next_fault(
        Some(client.host_id()),
        Some(adversary.host_id()),
        Some(OP_GET_OBJ),
        SimFaultAction::bit_flip(0, 0x01),
    );
    let corrupted = sim
        .block_on({
            let t = transport.clone();
            let p = adv_peer.clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_ne!(corrupted, genuine);
    assert!(
        expected_cid.verify_raw_bytes(&corrupted).is_err(),
        "corrupted bytes must fail CID verification above PeerTransport"
    );

    // 2. MalformedResponse & OversizedResponse faults.
    sim.inject_next_fault(
        None,
        Some(adversary.host_id()),
        None,
        SimFaultAction::MalformedResponse,
    );
    let err = sim
        .block_on({
            let t = transport.clone();
            let p = adv_peer.clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(err, TransportError::MalformedResponse);

    sim.inject_next_fault(
        None,
        Some(adversary.host_id()),
        None,
        SimFaultAction::oversized(16),
    );
    let err = sim
        .block_on({
            let t = transport.clone();
            let p = adv_peer.clone();
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::new(),
                    CallOptions::default().with_max_response_bytes(128),
                )
                .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(err, TransportError::MalformedResponse);

    // 3. Tarpit slow-chunk trickle triggers StreamOptions::idle_chunk_timeout -> TimedOut
    //    AND immediately releases BOTH outbound and inbound concurrency permits!
    sim.inject_next_fault(
        Some(client.host_id()),
        Some(adversary.host_id()),
        Some(OP_STREAM_SHARD),
        SimFaultAction::tarpit(DurationNs::from_millis(10), DurationNs::from_secs(20)),
    );
    let tarpit_err = sim
        .block_on({
            let t = transport.clone();
            let p = adv_peer.clone();
            async move {
                let mut stream = t
                    .open_stream(
                        &p,
                        OP_STREAM_SHARD,
                        Bytes::new(),
                        StreamOptions::default()
                            .with_open_timeout(DurationNs::from_secs(5))
                            .with_idle_chunk_timeout(DurationNs::from_secs(2)),
                    )
                    .await?;
                stream.next_chunk().await.unwrap().map(|_| ())
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(tarpit_err, TransportError::TimedOut);
    assert_eq!(client.outbound_available_permits(), Some(1));
    assert_eq!(adversary.inbound_available_permits(), Some(1));
    assert_eq!(sim.active_transfer_count(), 0);

    // 4. SilentDrop charges caller tx_bytes, never delivers to adversary, and hits TimedOut.
    let adv_rx_before = sim
        .host_network_telemetry(adversary.host_id())
        .unwrap()
        .rx_bytes;
    let client_tx_before = sim
        .host_network_telemetry(client.host_id())
        .unwrap()
        .tx_bytes;
    sim.inject_next_fault(
        None,
        Some(adversary.host_id()),
        None,
        SimFaultAction::SilentDrop,
    );
    let silent_err = sim
        .block_on({
            let t = transport.clone();
            let p = adv_peer.clone();
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from_static(b"hello-into-void"),
                    CallOptions::default().with_timeout(DurationNs::from_millis(200)),
                )
                .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(silent_err, TransportError::TimedOut);
    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .tx_bytes,
        client_tx_before + 15
    );
    assert_eq!(
        sim.host_network_telemetry(adversary.host_id())
            .unwrap()
            .rx_bytes,
        adv_rx_before
    );

    // 5. MidStreamDrop delivers first 2 chunks cleanly then collapses with Unreachable
    //    (NEVER MalformedResponse) and tears down the Tor circuit!
    assert!(sim.has_active_tor_circuit(client.host_id(), adversary.host_id()));
    sim.inject_next_fault(
        Some(client.host_id()),
        Some(adversary.host_id()),
        Some(OP_STREAM_SHARD),
        SimFaultAction::mid_stream_drop(2),
    );
    let (delivered, collapse_err) = sim
        .block_on({
            let t = transport.clone();
            let p = adv_peer.clone();
            async move {
                let mut stream = t
                    .open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                    .await
                    .unwrap();
                let mut got = Vec::new();
                let mut err = None;
                while let Some(item) = stream.next_chunk().await {
                    match item {
                        Ok(c) => got.push(c),
                        Err(e) => {
                            err = Some(e);
                            break;
                        }
                    }
                }
                (got, err)
            }
        })
        .unwrap();
    assert_eq!(
        delivered,
        vec![
            Bytes::from_static(b"chunk-0"),
            Bytes::from_static(b"chunk-1")
        ]
    );
    assert_eq!(collapse_err, Some(TransportError::Unreachable));
    assert!(
        !sim.has_active_tor_circuit(client.host_id(), adversary.host_id()),
        "mid-stream Tor collapse must tear down the circuit"
    );

    // 6. Custom pluggable NetworkFaultHook trait implementation.
    struct EchoHook {
        seen: AtomicUsize,
    }
    impl NetworkFaultHook for EchoHook {
        fn on_call(&self, ctx: &FaultCallContext) -> FaultDecision {
            self.seen.fetch_add(1, Ordering::SeqCst);
            if ctx.op == OP_ECHO && ctx.kind == CallKind::Request {
                FaultDecision::Inject(SimFaultAction::ReturnBytes(Bytes::from_static(
                    b"hook-intercepted",
                )))
            } else {
                FaultDecision::PassThrough
            }
        }
    }
    let hook = Arc::new(EchoHook {
        seen: AtomicUsize::new(0),
    });
    let hook_id = sim.add_fault_hook(Arc::clone(&hook) as Arc<dyn NetworkFaultHook>);
    let hooked = sim
        .block_on({
            let t = transport.clone();
            let p = adv_peer.clone();
            async move {
                t.request(
                    &p,
                    OP_ECHO,
                    Bytes::from_static(b"original"),
                    CallOptions::default(),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(hooked, Bytes::from_static(b"hook-intercepted"));
    assert_eq!(hook.seen.load(Ordering::SeqCst), 1);
    assert!(sim.remove_fault_hook(hook_id));
}

#[test]
fn mobile_profile_quantized_jitter_and_seeded_mid_stream_drop_map_to_unreachable() {
    let mut sim = Simulator::with_seed(16);

    let quantum = DurationNs::from_micros(500);
    let mobile = LinkProfile::mobile_cellular()
        .with_jitter_quantum(quantum)
        .with_drop_rate(DropRate::ZERO)
        .with_mid_stream_drop_rate(DropRate::from_basis_points(2500)); // 25% per chunk

    let server = sim
        .add_host(
            HostConfig::new(8192)
                .with_link_profile(LinkProfile::institutional_fiber().with_jitter_quantum(quantum)),
        )
        .unwrap();
    let phone = sim
        .add_host(HostConfig::new(8192).with_link_profile(mobile))
        .unwrap();

    server.register_handler(StaticResponseHandler::new(
        Bytes::new(),
        (0..20u8).map(|i| Bytes::from(vec![i; 64])).collect(),
    ));

    // Verify request RTT jitter stays strictly quantized to integer `quantum`.
    // Base RTT = (60ms + 10ms) / 2 = 35ms (exact multiple of 500 us).
    let start = sim.now();
    sim.block_on({
        let t = phone.transport().clone();
        let p = server.peer_id().clone();
        async move {
            t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                .await
        }
    })
    .unwrap()
    .unwrap();
    let elapsed_ns = sim.now().saturating_duration_since(start).as_nanos();
    assert_eq!(
        elapsed_ns % quantum.as_nanos(),
        0,
        "quantized jitter must remain an exact integer multiple of jitter_quantum"
    );

    // Run streams until seeded mid_stream_drop_rate triggers; every drop MUST
    // map strictly to TransportError::Unreachable (never MalformedResponse).
    let mut saw_mid_stream_drop = false;
    for _ in 0..10 {
        let res = sim
            .block_on({
                let t = phone.transport().clone();
                let p = server.peer_id().clone();
                async move {
                    let mut stream = t
                        .open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                        .await?;
                    while let Some(item) = stream.next_chunk().await {
                        let _ = item?;
                    }
                    Ok::<_, TransportError>(())
                }
            })
            .unwrap();
        match res {
            Ok(()) => {}
            Err(TransportError::Unreachable) => {
                saw_mid_stream_drop = true;
            }
            Err(other) => panic!("expected Unreachable on mid-stream drop, got {other:?}"),
        }
    }
    assert!(
        saw_mid_stream_drop,
        "expected seeded 25% per-chunk drop rate to trigger at least one mid-stream Unreachable"
    );
    let tel = sim.host_network_telemetry(phone.host_id()).unwrap();
    assert!(tel.network_drops >= 1);
    assert_eq!(tel.errors_malformed_response, 0);
}

fn run_full_network_walkthrough(
    seed: u64,
    tie_breaking: TieBreakingMode,
    trace_mode: TraceMode,
) -> (TraceFingerprint, u64, NetworkTelemetrySnapshot) {
    let mut sim = Simulator::new(
        SimConfig::new(seed)
            .with_tie_breaking(tie_breaking)
            .with_trace_mode(trace_mode),
    );

    let tor = TorCircuitProfile::standard()
        .with_idle_expiry(DurationNs::from_secs(30))
        .with_max_lifetime(Some(DurationNs::from_secs(120)));

    let oak = sim
        .add_host(
            HostConfig::new(32_768)
                .with_name("oak-broadband")
                .with_reachability(ReachabilityMode::PublicDirect)
                .with_link_profile(LinkProfile::home_broadband()),
        )
        .unwrap();
    let cedar = sim
        .add_host(
            HostConfig::new(32_768)
                .with_name("cedar-dual-fiber")
                .with_dual_profile(LinkProfile::institutional_fiber(), tor, false),
        )
        .unwrap();
    let pine = sim
        .add_host(
            HostConfig::new(32_768)
                .with_name("pine-nat-tor")
                .with_reachability(ReachabilityMode::NatRestricted)
                .with_tor_profile(LinkProfile::home_broadband(), tor),
        )
        .unwrap();
    let hostile = sim
        .add_host(
            HostConfig::new(32_768)
                .with_name("hostile-m")
                .with_tor_profile(LinkProfile::mobile_cellular(), tor)
                .with_max_concurrent_inbound(2),
        )
        .unwrap();

    let page_7 = Bytes::from_static(b"town-history-1890-page-7-verified-body");
    let page_7_cid = Cid::from_draft_sha256(&page_7);
    let shard_chunks = vec![
        Bytes::from_static(b"shard-obj-001"),
        Bytes::from_static(b"shard-obj-002"),
        Bytes::from_static(b"shard-obj-003"),
    ];

    oak.register_handler(StaticResponseHandler::new(
        page_7.clone(),
        shard_chunks.clone(),
    ));
    cedar.register_handler(StaticResponseHandler::new(
        page_7.clone(),
        shard_chunks.clone(),
    ));
    hostile.register_handler(StaticResponseHandler::new(page_7.clone(), shard_chunks));

    // Hostile peer flips a bit on first request and tarpits on streams.
    sim.inject_next_fault(
        Some(pine.host_id()),
        Some(hostile.host_id()),
        Some(OP_GET_OBJ),
        SimFaultAction::bit_flip(5, 0x04),
    );
    sim.set_persistent_fault(
        None,
        Some(hostile.host_id()),
        Some(OP_STREAM_SHARD),
        SimFaultAction::tarpit(DurationNs::from_millis(50), DurationNs::from_secs(10)),
    );

    let oak_id = oak.host_id();
    let cedar_id = cedar.host_id();
    let oak_peer = oak.peer_id().clone();
    let cedar_peer = cedar.peer_id().clone();
    let hostile_peer = hostile.peer_id().clone();

    // Cedar fetches shard stream from Oak over direct link.
    cedar
        .spawn({
            let t = cedar.transport().clone();
            let p = oak_peer.clone();
            async move {
                let mut s = t
                    .open_stream(
                        &p,
                        OP_STREAM_SHARD,
                        Bytes::from_static(b"shard-b1"),
                        StreamOptions::default(),
                    )
                    .await
                    .unwrap();
                let mut count = 0usize;
                while let Some(chunk) = s.next_chunk().await {
                    let _ = chunk.unwrap();
                    count += 1;
                }
                assert_eq!(count, 3);
            }
        })
        .unwrap();

    // Pine (NAT + Tor) tries hostile peer (catches CID mismatch), falls back to Cedar,
    // reuses Tor circuit, then triggers hostile tarpit timeout, then waits past idle_expiry.
    pine.spawn({
        let t = pine.transport().clone();
        let clock = pine.clock().clone();
        let cid = page_7_cid.clone();
        async move {
            let tampered = t
                .request(
                    &hostile_peer,
                    OP_GET_OBJ,
                    Bytes::copy_from_slice(cid.as_canonical_bytes()),
                    CallOptions::default(),
                )
                .await
                .unwrap();
            assert!(cid.verify_raw_bytes(&tampered).is_err());

            // Fallback to Cedar over Tor (cold circuit build).
            let verified = t
                .request(
                    &cedar_peer,
                    OP_GET_OBJ,
                    Bytes::copy_from_slice(cid.as_canonical_bytes()),
                    CallOptions::default(),
                )
                .await
                .unwrap();
            assert!(cid.verify_raw_bytes(&verified).is_ok());

            // Immediate second call reuses Cedar's Tor circuit.
            let reused = t
                .request(
                    &cedar_peer,
                    OP_ECHO,
                    Bytes::from_static(b"ping-reuse"),
                    CallOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(reused, Bytes::from_static(b"ping-reuse"));

            // Hit hostile tarpit stream -> TimedOut via idle_chunk_timeout.
            let tarpit_stream = t
                .open_stream(
                    &hostile_peer,
                    OP_STREAM_SHARD,
                    Bytes::new(),
                    StreamOptions::default().with_idle_chunk_timeout(DurationNs::from_secs(1)),
                )
                .await;
            if let Ok(mut s) = tarpit_stream {
                assert_eq!(s.next_chunk().await, Some(Err(TransportError::TimedOut)));
            }

            // Wait past 30 s idle expiry and fetch again (circuit rebuild).
            clock.sleep(DurationNs::from_secs(35)).await;
            let after_expiry = t
                .request(
                    &cedar_peer,
                    OP_GET_OBJ,
                    Bytes::copy_from_slice(cid.as_canonical_bytes()),
                    CallOptions::default(),
                )
                .await
                .unwrap();
            assert!(cid.verify_raw_bytes(&after_expiry).is_ok());
        }
    })
    .unwrap();

    // Schedule partition/heal and Oak departure.
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_secs(5).as_nanos()),
        move |s| {
            s.partition_hosts(oak_id, cedar_id).unwrap();
        },
    )
    .unwrap();
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_secs(8).as_nanos()),
        move |s| {
            s.heal_partition(oak_id, cedar_id).unwrap();
        },
    )
    .unwrap();
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_secs(12).as_nanos()),
        move |s| {
            s.depart_host(oak_id).unwrap();
        },
    )
    .unwrap();

    sim.run_until_idle().unwrap();
    assert_eq!(sim.active_transfer_count(), 0);
    assert!(
        sim.host_network_telemetry(pine.host_id())
            .unwrap()
            .tor_circuits_opened
            >= 3
    );
    assert!(
        sim.host_network_telemetry(pine.host_id())
            .unwrap()
            .tor_circuits_reused
            >= 1
    );

    (
        sim.trace_fingerprint(),
        sim.trace_len(),
        sim.network_telemetry(),
    )
}

#[test]
fn identical_seed_produces_bit_identical_network_trace_fingerprints_and_telemetry() {
    for mode in [TieBreakingMode::Strict, TieBreakingMode::Chaos] {
        let (baseline_fp, baseline_len, baseline_tel) =
            run_full_network_walkthrough(42, mode, TraceMode::Full);

        for run in 0..10 {
            let (fp, len, tel) = run_full_network_walkthrough(42, mode, TraceMode::Full);
            assert_eq!(
                fp, baseline_fp,
                "run {run} ({mode}) trace fingerprint drifted for identical seed"
            );
            assert_eq!(len, baseline_len);
            assert_eq!(tel, baseline_tel);
        }

        // FingerprintOnly mode must match Full mode bit-for-bit.
        let (fp_only, len_only, tel_only) =
            run_full_network_walkthrough(42, mode, TraceMode::FingerprintOnly);
        assert_eq!(fp_only, baseline_fp);
        assert_eq!(len_only, baseline_len);
        assert_eq!(tel_only, baseline_tel);

        // Seed sensitivity: seed + 1 must diverge.
        let (other_fp, _, _) = run_full_network_walkthrough(43, mode, TraceMode::Full);
        assert_ne!(
            other_fp, baseline_fp,
            "seed + 1 must produce a distinct trace fingerprint ({mode})"
        );
    }

    // Also verify scenario-wide SimConfig::with_default_network_profile switches
    // default hosts cleanly to Tor for ADR 0008 direct-vs-Tor paired runs.
    let mut sim_tor = Simulator::new(
        SimConfig::new(77).with_default_network_profile(NetworkProfile::tor_default()),
    );
    let h1 = sim_tor.add_host(HostConfig::new(4096)).unwrap();
    let h2 = sim_tor.add_host(HostConfig::new(4096)).unwrap();
    let h2_handler = StaticResponseHandler::new(Bytes::from_static(b"global-tor"), Vec::new());
    h2.register_handler(Arc::clone(&h2_handler) as Arc<dyn PeerHandler>);

    let got = sim_tor
        .block_on({
            let t = h1.transport().clone();
            let p = h2.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(got, Bytes::from_static(b"global-tor"));
    assert_eq!(
        h2_handler.last_caller(),
        Some((Some(h1.peer_id().clone()), TransportKind::Tor))
    );
    assert_eq!(
        sim_tor
            .host_network_telemetry(h1.host_id())
            .unwrap()
            .tor_circuits_opened,
        1
    );
    assert_eq!(
        sim_tor.host_network_profile(HostId::new(0)).unwrap(),
        NetworkProfile::tor_default()
    );
    assert_eq!(gbps(1), 1_000_000_000);
}

#[test]
fn unpolled_stream_releases_permits_and_transfer_registration_across_crash_restart_and_caller_sleep()
 {
    let mut sim = Simulator::with_seed(20);
    let server = sim
        .add_host(
            HostConfig::new(8192)
                .with_name("server")
                .with_link_profile(LinkProfile::ideal())
                .with_max_concurrent_inbound(1),
        )
        .unwrap();
    let caller_a = sim
        .add_host(
            HostConfig::new(8192)
                .with_name("caller-a")
                .with_link_profile(LinkProfile::ideal())
                .with_max_concurrent_outbound(1),
        )
        .unwrap();
    let caller_b = sim
        .add_host(
            HostConfig::new(8192)
                .with_name("caller-b")
                .with_link_profile(LinkProfile::ideal())
                .with_max_concurrent_outbound(1),
        )
        .unwrap();

    let handler = StaticResponseHandler::new(
        Bytes::from_static(b"ok"),
        vec![Bytes::from_static(b"c0"), Bytes::from_static(b"c1")],
    );
    server.register_handler(Arc::clone(&handler) as Arc<dyn PeerHandler>);
    let server_peer = server.peer_id().clone();

    // 1. Retain an unpolled stream across server crash + restart.
    let mut retained_after_crash = sim
        .block_on({
            let t = caller_a.transport().clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();

    assert_eq!(caller_a.outbound_available_permits(), Some(0));
    assert_eq!(server.inbound_available_permits(), Some(0));
    assert_eq!(sim.active_transfer_count(), 1);

    // Crash and restart server WITHOUT polling or dropping `retained_after_crash`.
    sim.crash_host(server.host_id()).unwrap();
    assert_eq!(caller_a.outbound_available_permits(), Some(1));
    assert_eq!(sim.active_transfer_count(), 0);

    let server_boot1 = sim.restart_host(server.host_id()).unwrap();
    assert!(server_boot1.register_handler(Arc::clone(&handler) as Arc<dyn PeerHandler>));
    assert_eq!(server_boot1.inbound_available_permits(), Some(1));

    // New-generation request from the SAME caller (1 outbound permit) to the
    // restarted server (1 inbound permit) must succeed immediately, not Overloaded.
    let new_gen_res = sim
        .block_on({
            let t = caller_a.transport().clone();
            let p = server_peer.clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(new_gen_res, Ok(Bytes::from_static(b"ok")));

    // Subsequent poll of the old retained stream still reports Unreachable, then EOF.
    let old_poll = sim
        .block_on(async move {
            let first = retained_after_crash.next_chunk().await;
            let second = retained_after_crash.next_chunk().await;
            (first, second)
        })
        .unwrap();
    assert_eq!(old_poll, (Some(Err(TransportError::Unreachable)), None));

    // 2. Retain an unpolled stream across caller laptop sleep.
    let mut retained_across_sleep = sim
        .block_on({
            let t = caller_a.transport().clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();

    assert_eq!(caller_a.outbound_available_permits(), Some(0));
    assert_eq!(server_boot1.inbound_available_permits(), Some(0));
    assert_eq!(sim.active_transfer_count(), 1);

    // Caller A goes to sleep: remote server's single inbound permit and active
    // transfer registration must release immediately while Caller A is frozen!
    sim.sleep_host(caller_a.host_id()).unwrap();
    assert_eq!(server_boot1.inbound_available_permits(), Some(1));
    assert_eq!(caller_a.outbound_available_permits(), Some(1));
    assert_eq!(sim.active_transfer_count(), 0);

    // Unrelated Caller B immediately succeeds against server while Caller A sleeps.
    let b_res = sim
        .block_on({
            let t = caller_b.transport().clone();
            let p = server_peer.clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(b_res, Ok(Bytes::from_static(b"ok")));

    // Wake Caller A: next poll on its retained stream observes Unreachable cleanly.
    sim.wake_host(caller_a.host_id()).unwrap();
    let sleep_poll = sim
        .block_on(async move { retained_across_sleep.next_chunk().await })
        .unwrap();
    assert_eq!(sleep_poll, Some(Err(TransportError::Unreachable)));
    assert_eq!(caller_a.outbound_available_permits(), Some(1));
    assert_eq!(server_boot1.inbound_available_permits(), Some(1));
    assert_eq!(sim.active_transfer_count(), 0);
}

#[test]
fn tor_circuit_collapse_terminates_all_concurrent_users_distinct_from_graceful_rotation() {
    let mut sim = Simulator::with_seed(21);
    let tor = TorCircuitProfile::standard()
        .with_circuit_setup_delay(DurationNs::from_millis(400))
        .with_circuit_setup_jitter(DurationNs::ZERO)
        .with_base_rtt(DurationNs::from_millis(100))
        .with_max_jitter(DurationNs::ZERO)
        .with_idle_expiry(DurationNs::from_secs(60))
        .with_max_lifetime(Some(DurationNs::from_secs(120)));

    let client = sim
        .add_host(
            HostConfig::new(8192)
                .with_tor_profile(LinkProfile::ideal(), tor)
                .with_max_concurrent_outbound(3),
        )
        .unwrap();
    let server = sim
        .add_host(
            HostConfig::new(8192)
                .with_tor_profile(LinkProfile::ideal(), tor)
                .with_max_concurrent_inbound(3),
        )
        .unwrap();

    server.register_handler(StaticResponseHandler::new(
        Bytes::from_static(b"ok"),
        vec![
            Bytes::from_static(b"chunk-0"),
            Bytes::from_static(b"chunk-1"),
            Bytes::from_static(b"chunk-2"),
        ],
    ));
    let server_peer = server.peer_id().clone();
    let t = client.transport().clone();

    // 1. Two concurrent streams share Circuit #0. Stream 1 triggers a mid-stream
    //    collapse after 1 chunk; Stream 2 MUST ALSO terminate with Unreachable,
    //    both permits MUST release immediately, and the next call must rebuild!
    sim.inject_next_fault(
        Some(client.host_id()),
        Some(server.host_id()),
        Some(OP_STREAM_SHARD),
        SimFaultAction::mid_stream_drop(1),
    );
    let mut s1 = sim
        .block_on({
            let t = t.clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    let mut s2 = sim
        .block_on({
            let t = t.clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();

    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .tor_circuits_opened,
        1
    );
    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .tor_circuits_reused,
        1
    );
    assert_eq!(client.outbound_available_permits(), Some(1));
    assert_eq!(server.inbound_available_permits(), Some(1));

    // Both streams deliver chunk-0 cleanly on Circuit #0.
    let c0_s1 = sim
        .block_on(async move {
            let c0 = s1.next_chunk().await;
            let err = s1.next_chunk().await;
            (c0, err)
        })
        .unwrap();
    assert_eq!(c0_s1.0, Some(Ok(Bytes::from_static(b"chunk-0"))));
    assert_eq!(c0_s1.1, Some(Err(TransportError::Unreachable)));

    // Immediately upon collapse (before polling s2), circuit is gone, permits
    // for BOTH streams are released, and active transfers == 0!
    assert!(!sim.has_active_tor_circuit(client.host_id(), server.host_id()));
    assert_eq!(client.outbound_available_permits(), Some(3));
    assert_eq!(server.inbound_available_permits(), Some(3));
    assert_eq!(sim.active_transfer_count(), 0);

    // Polling s2 MUST fail with Unreachable, NEVER deliver chunk-0 over the collapsed circuit!
    let s2_poll = sim.block_on(async move { s2.next_chunk().await }).unwrap();
    assert_eq!(s2_poll, Some(Err(TransportError::Unreachable)));

    // Next call requires a fresh 400 ms Tor circuit setup!
    let t_rebuild = sim.now();
    let res = sim
        .block_on({
            let t = t.clone();
            let p = server_peer.clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(res, Bytes::from_static(b"ok"));
    let ser_2 = serialization_delay_ns(2, bytes_per_sec(2_000_000));
    assert_eq!(
        sim.now().saturating_duration_since(t_rebuild),
        DurationNs::from_millis(400 + 100).saturating_add(ser_2)
    );
    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .tor_circuits_opened,
        2
    );

    // 2. Graceful lifetime rotation is DISTINCT from collapse: an active stream
    //    on Circuit #1 continues delivering all chunks cleanly after Circuit #1
    //    rotates out of the pool for new calls!
    let mut draining_stream = sim
        .block_on({
            let t = t.clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::new(),
                    StreamOptions::default().with_idle_chunk_timeout(DurationNs::from_secs(300)),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();

    // Advance past 120 s max_lifetime while draining_stream stays open.
    sim.run_for(DurationNs::from_secs(125)).unwrap();

    // A new call triggers graceful rotation and builds Circuit #2 (400 ms setup).
    let t_rot = sim.now();
    let rot_res = sim
        .block_on({
            let t = t.clone();
            let p = server_peer.clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(rot_res, Bytes::from_static(b"ok"));
    assert_eq!(
        sim.now().saturating_duration_since(t_rot),
        DurationNs::from_millis(400 + 100).saturating_add(ser_2)
    );
    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .tor_circuits_opened,
        3
    );

    // Draining stream on retired Circuit #1 still finishes all 3 chunks cleanly!
    let drained = sim
        .block_on(async move {
            let mut out = Vec::new();
            while let Some(item) = draining_stream.next_chunk().await {
                out.push(item?);
            }
            Ok::<_, TransportError>(out)
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        drained,
        vec![
            Bytes::from_static(b"chunk-0"),
            Bytes::from_static(b"chunk-1"),
            Bytes::from_static(b"chunk-2"),
        ]
    );
    assert_eq!(sim.active_transfer_count(), 0);
}

#[test]
fn one_way_partition_interrupts_only_blocked_direction_during_forward_and_return_delivery() {
    let mut sim = Simulator::with_seed(22);

    // Symmetric 15 Mbps up / 1 Gbps down, 10 ms base RTT (5 ms each leg), zero jitter.
    // 187_500 bytes = exact 100 ms serialization on 15 Mbps uplink.
    let link = LinkProfile::new(gbps(1), mbps(15), DurationNs::from_millis(10));
    let a = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("host-a")
                .with_link_profile(link)
                .with_max_request_bytes(500_000),
        )
        .unwrap();
    let b = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("host-b")
                .with_link_profile(link)
                .with_max_request_bytes(500_000),
        )
        .unwrap();

    let a_handler = StaticResponseHandler::new(Bytes::from(vec![0xAAu8; 187_500]), Vec::new());
    let b_handler = StaticResponseHandler::new(Bytes::from(vec![0xBBu8; 187_500]), Vec::new());
    a.register_handler(Arc::clone(&a_handler) as Arc<dyn PeerHandler>);
    b.register_handler(Arc::clone(&b_handler) as Arc<dyn PeerHandler>);

    let a_id = a.host_id();
    let b_id = b.host_id();
    let a_peer = a.peer_id().clone();
    let b_peer = b.peer_id().clone();

    // Case 1: B -> A request is in Forward phase (100 ms on B's 15 Mbps uplink).
    // Cut A -> B (the RETURN direction!) at t = 50 ms.
    // Forward delivery on B -> A MUST complete, A's handler MUST run, and the
    // call MUST fail only on the blocked A -> B return leg with 0 return bytes!
    let res_ba = Arc::new(Mutex::new(None));
    b.spawn({
        let t = b.transport().clone();
        let p = a_peer.clone();
        let slot = Arc::clone(&res_ba);
        async move {
            let r = t
                .request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from(vec![1u8; 187_500]),
                    CallOptions::default(),
                )
                .await;
            *slot.lock().unwrap() = Some(r);
        }
    })
    .unwrap();
    sim.schedule_action_after(DurationNs::from_millis(50), move |s| {
        s.partition_one_way(a_id, b_id).unwrap();
    });
    sim.run_until_idle().unwrap();

    assert_eq!(
        res_ba.lock().unwrap().clone(),
        Some(Err(TransportError::Unreachable))
    );
    assert_eq!(
        a_handler.call_count(),
        1,
        "opposite-direction one-way cut must NOT abort B -> A forward delivery before A's handler runs"
    );
    assert_eq!(sim.host_network_telemetry(b_id).unwrap().tx_bytes, 187_500);
    assert_eq!(sim.host_network_telemetry(a_id).unwrap().rx_bytes, 187_500);
    assert_eq!(sim.host_network_telemetry(a_id).unwrap().tx_bytes, 0);
    assert_eq!(sim.host_network_telemetry(b_id).unwrap().rx_bytes, 0);

    sim.heal_one_way_partition(a_id, b_id).unwrap();

    // Case 2: A -> B request is in Forward phase (100 ms on A's 15 Mbps uplink).
    // Cut A -> B (the ACTIVE forward direction!) at +50 ms.
    // Delivery MUST abort immediately at +50 ms, B's handler MUST NOT run, and
    // partial tx/rx bytes MUST be recorded!
    let a_tx_before = sim.host_network_telemetry(a_id).unwrap().tx_bytes;
    let b_rx_before = sim.host_network_telemetry(b_id).unwrap().rx_bytes;
    let res_ab = Arc::new(Mutex::new(None));
    a.spawn({
        let t = a.transport().clone();
        let p = b_peer.clone();
        let slot = Arc::clone(&res_ab);
        async move {
            let r = t
                .request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from(vec![2u8; 187_500]),
                    CallOptions::default(),
                )
                .await;
            *slot.lock().unwrap() = Some(r);
        }
    })
    .unwrap();
    sim.schedule_action_after(DurationNs::from_millis(50), move |s| {
        s.partition_one_way(a_id, b_id).unwrap();
    });
    sim.run_until_idle().unwrap();

    assert_eq!(
        res_ab.lock().unwrap().clone(),
        Some(Err(TransportError::Unreachable))
    );
    assert_eq!(
        b_handler.call_count(),
        0,
        "forward-direction one-way cut must abort delivery before B's handler runs"
    );
    assert_eq!(
        sim.host_network_telemetry(a_id).unwrap().tx_bytes - a_tx_before,
        serialized_bytes_in(DurationNs::from_millis(50), mbps(15), 187_500)
    );
    assert_eq!(
        sim.host_network_telemetry(b_id).unwrap().rx_bytes - b_rx_before,
        serialized_bytes_in(DurationNs::from_millis(45), mbps(15), 187_500)
    );

    sim.heal_one_way_partition(a_id, b_id).unwrap();

    // Case 3: B -> A request is in Return phase (A sending 187_500 bytes along A -> B).
    // Cut A -> B at +55 ms (50 ms into A's return serialization).
    // Return delivery MUST abort with partial tx/rx bytes!
    let a_tx_before_ret = sim.host_network_telemetry(a_id).unwrap().tx_bytes;
    let b_rx_before_ret = sim.host_network_telemetry(b_id).unwrap().rx_bytes;
    let a_calls_before = a_handler.call_count();
    let res_ret_cut = Arc::new(Mutex::new(None));
    b.spawn({
        let t = b.transport().clone();
        let p = a_peer.clone();
        let slot = Arc::clone(&res_ret_cut);
        async move {
            let r = t
                .request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                .await;
            *slot.lock().unwrap() = Some(r);
        }
    })
    .unwrap();
    // Forward leg (0 bytes) takes 5 ms prop; A starts return tx at +5 ms.
    // Cutting A -> B at +55 ms gives exact 50 ms tx on A and 45 ms rx on B!
    sim.schedule_action_after(DurationNs::from_millis(55), move |s| {
        s.partition_one_way(a_id, b_id).unwrap();
    });
    sim.run_until_idle().unwrap();

    assert_eq!(
        res_ret_cut.lock().unwrap().clone(),
        Some(Err(TransportError::Unreachable))
    );
    assert_eq!(a_handler.call_count(), a_calls_before + 1);
    assert_eq!(
        sim.host_network_telemetry(a_id).unwrap().tx_bytes - a_tx_before_ret,
        serialized_bytes_in(DurationNs::from_millis(50), mbps(15), 187_500)
    );
    assert_eq!(
        sim.host_network_telemetry(b_id).unwrap().rx_bytes - b_rx_before_ret,
        serialized_bytes_in(DurationNs::from_millis(45), mbps(15), 187_500)
    );

    sim.heal_one_way_partition(a_id, b_id).unwrap();

    // Case 4: B -> A request is in Return phase (A sending 187_500 bytes along A -> B).
    // Cut B -> A (the ALREADY-FINISHED forward direction!) at +55 ms.
    // Return delivery along open A -> B MUST succeed cleanly with all 187_500 bytes!
    let res_ret_open = Arc::new(Mutex::new(None));
    b.spawn({
        let t = b.transport().clone();
        let p = a_peer;
        let slot = Arc::clone(&res_ret_open);
        async move {
            let r = t
                .request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                .await;
            *slot.lock().unwrap() = Some(r);
        }
    })
    .unwrap();
    sim.schedule_action_after(DurationNs::from_millis(55), move |s| {
        s.partition_one_way(b_id, a_id).unwrap();
    });
    sim.run_until_idle().unwrap();

    assert_eq!(
        res_ret_open
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap()
            .len(),
        187_500
    );
    assert_eq!(sim.active_transfer_count(), 0);
}

#[test]
fn oversized_inbound_requests_and_stream_opens_pace_and_account_wire_bytes_before_rejection() {
    let mut sim = Simulator::with_seed(23);

    // 15 Mbps uplink / 1 Gbps downlink, 10 ms RTT (5 ms each leg), zero jitter.
    // max_request_bytes = 18_749 -> incremental cap abort reads 18_750 bytes = exact 10 ms!
    let link = LinkProfile::new(gbps(1), mbps(15), DurationNs::from_millis(10));
    let server = sim
        .add_host(
            HostConfig::new(8192)
                .with_link_profile(link)
                .with_max_request_bytes(18_749),
        )
        .unwrap();
    let client = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();

    let handler = StaticResponseHandler::new(Bytes::from_static(b"never"), Vec::new());
    server.register_handler(Arc::clone(&handler) as Arc<dyn PeerHandler>);

    let server_peer = server.peer_id().clone();
    let oversized_payload = Bytes::from(vec![0xFFu8; 100_000]);

    // 1. Oversized bounded request.
    let t0 = sim.now();
    let req_err = sim
        .block_on({
            let t = client.transport().clone();
            let p = server_peer.clone();
            let payload = oversized_payload.clone();
            async move {
                t.request(&p, OP_GET_OBJ, payload, CallOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap_err();
    assert_eq!(req_err, TransportError::Rejected);
    assert_eq!(handler.call_count(), 0);
    // 10 ms serialization of 18_750 bytes + 10 ms RTT = 20 ms exact!
    assert_eq!(
        sim.now().saturating_duration_since(t0),
        DurationNs::from_millis(20)
    );
    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .tx_bytes,
        18_750
    );
    assert_eq!(
        sim.host_network_telemetry(server.host_id())
            .unwrap()
            .rx_bytes,
        18_750
    );

    // 2. Oversized stream open.
    let t1 = sim.now();
    let stream_err = sim
        .block_on({
            let t = client.transport().clone();
            let p = server_peer;
            async move {
                t.open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    oversized_payload,
                    StreamOptions::default(),
                )
                .await
            }
        })
        .unwrap()
        .map(|_| ())
        .unwrap_err();
    assert_eq!(stream_err, TransportError::Rejected);
    assert_eq!(handler.call_count(), 0);
    assert_eq!(
        sim.now().saturating_duration_since(t1),
        DurationNs::from_millis(20)
    );
    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .tx_bytes,
        37_500
    );
    assert_eq!(
        sim.host_network_telemetry(server.host_id())
            .unwrap()
            .rx_bytes,
        37_500
    );
}

#[test]
fn synthetic_oversized_stream_chunk_paces_consistently_across_allocation_sizes() {
    let mut sim = Simulator::with_seed(24);

    // Server has 15 Mbps uplink, 10 ms RTT (5 ms each leg), zero jitter.
    let link = LinkProfile::new(gbps(1), mbps(15), DurationNs::from_millis(10));
    let server = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();
    let client = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();
    server.register_handler(StaticResponseHandler::new(Bytes::new(), Vec::new()));

    let server_peer = server.peer_id().clone();
    let t = client.transport().clone();

    // 1. Below 1 MiB (max_chunk_bytes = 187_499 -> 187_500 wire bytes = 100 ms):
    //    succeeds in reaching MalformedResponse when idle timeout > 105 ms.
    sim.inject_next_fault(
        Some(client.host_id()),
        Some(server.host_id()),
        Some(OP_STREAM_SHARD),
        SimFaultAction::oversized(64),
    );
    let mut stream_small = sim
        .block_on({
            let t = t.clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::new(),
                    StreamOptions::default()
                        .with_max_chunk_bytes(187_499)
                        .with_idle_chunk_timeout(DurationNs::from_millis(500)),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();
    let t_small = sim.now();
    let err_small = sim
        .block_on(async move { stream_small.next_chunk().await.unwrap().unwrap_err() })
        .unwrap();
    assert_eq!(err_small, TransportError::MalformedResponse);
    assert_eq!(
        sim.now().saturating_duration_since(t_small),
        DurationNs::from_millis(105)
    );
    assert_eq!(
        sim.host_network_telemetry(server.host_id())
            .unwrap()
            .tx_bytes,
        187_500
    );
    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .rx_bytes,
        187_500
    );

    // 2. Above 1 MiB (max_chunk_bytes = 1_874_999 -> 1_875_000 wire bytes = 1_000 ms):
    //    identical pacing & telemetry with zero large allocation!
    let srv_tx_before = sim
        .host_network_telemetry(server.host_id())
        .unwrap()
        .tx_bytes;
    let cli_rx_before = sim
        .host_network_telemetry(client.host_id())
        .unwrap()
        .rx_bytes;
    sim.inject_next_fault(
        Some(client.host_id()),
        Some(server.host_id()),
        Some(OP_STREAM_SHARD),
        SimFaultAction::oversized(1024),
    );
    let mut stream_large = sim
        .block_on({
            let t = t.clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::new(),
                    StreamOptions::default()
                        .with_max_chunk_bytes(1_874_999)
                        .with_idle_chunk_timeout(DurationNs::from_secs(2)),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();
    let t_large = sim.now();
    let err_large = sim
        .block_on(async move { stream_large.next_chunk().await.unwrap().unwrap_err() })
        .unwrap();
    assert_eq!(err_large, TransportError::MalformedResponse);
    assert_eq!(
        sim.now().saturating_duration_since(t_large),
        DurationNs::from_millis(1_005)
    );
    assert_eq!(
        sim.host_network_telemetry(server.host_id())
            .unwrap()
            .tx_bytes
            - srv_tx_before,
        1_875_000
    );
    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .rx_bytes
            - cli_rx_before,
        1_875_000
    );

    // 3. Above 1 MiB with short idle_chunk_timeout (200 ms < 1_005 ms):
    //    MUST trigger TimedOut (not instant MalformedResponse!) with partial bytes!
    let srv_tx_before_to = sim
        .host_network_telemetry(server.host_id())
        .unwrap()
        .tx_bytes;
    let cli_rx_before_to = sim
        .host_network_telemetry(client.host_id())
        .unwrap()
        .rx_bytes;
    sim.inject_next_fault(
        Some(client.host_id()),
        Some(server.host_id()),
        Some(OP_STREAM_SHARD),
        SimFaultAction::oversized(1024),
    );
    let mut stream_timeout = sim
        .block_on({
            let t = t.clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::new(),
                    StreamOptions::default()
                        .with_max_chunk_bytes(1_874_999)
                        .with_idle_chunk_timeout(DurationNs::from_millis(200)),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();
    let t_to = sim.now();
    let err_to = sim
        .block_on(async move { stream_timeout.next_chunk().await.unwrap().unwrap_err() })
        .unwrap();
    assert_eq!(err_to, TransportError::TimedOut);
    assert_eq!(
        sim.now().saturating_duration_since(t_to),
        DurationNs::from_millis(200)
    );
    assert_eq!(
        sim.host_network_telemetry(server.host_id())
            .unwrap()
            .tx_bytes
            - srv_tx_before_to,
        serialized_bytes_in(DurationNs::from_millis(200), mbps(15), 1_875_000)
    );
    assert_eq!(
        sim.host_network_telemetry(client.host_id())
            .unwrap()
            .rx_bytes
            - cli_rx_before_to,
        serialized_bytes_in(DurationNs::from_millis(195), mbps(15), 1_875_000)
    );

    // 4. Above 1 MiB chunk cap bounded by a tighter max_total_bytes (18_749 -> 18_750 wire bytes = 10 ms):
    let srv_tx_before_cap = sim
        .host_network_telemetry(server.host_id())
        .unwrap()
        .tx_bytes;
    sim.inject_next_fault(
        Some(client.host_id()),
        Some(server.host_id()),
        Some(OP_STREAM_SHARD),
        SimFaultAction::oversized(1024),
    );
    let mut stream_total_cap = sim
        .block_on({
            let t = t.clone();
            let p = server_peer;
            async move {
                t.open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::new(),
                    StreamOptions::default()
                        .with_max_chunk_bytes(2 * 1024 * 1024)
                        .with_max_total_bytes(Some(18_749))
                        .with_idle_chunk_timeout(DurationNs::from_millis(500)),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();
    let t_cap = sim.now();
    let err_cap = sim
        .block_on(async move { stream_total_cap.next_chunk().await.unwrap().unwrap_err() })
        .unwrap();
    assert_eq!(err_cap, TransportError::MalformedResponse);
    assert_eq!(
        sim.now().saturating_duration_since(t_cap),
        DurationNs::from_millis(15)
    );
    assert_eq!(
        sim.host_network_telemetry(server.host_id())
            .unwrap()
            .tx_bytes
            - srv_tx_before_cap,
        18_750
    );
}

#[test]
fn tor_reachability_mode_and_endpoint_policy_agree_for_explicit_profiles_and_scenario_defaults() {
    // 1. Scenario-wide Tor default promotes default PublicDirect -> TorEnabled
    //    while preserving explicit NatRestricted outbound-only behavior.
    let mut sim_tor = Simulator::new(
        SimConfig::new(25).with_default_network_profile(NetworkProfile::tor_default()),
    );
    let default_host = sim_tor.add_host(HostConfig::new(4096)).unwrap();
    let nat_host = sim_tor
        .add_host(HostConfig::new(4096).with_reachability(ReachabilityMode::NatRestricted))
        .unwrap();
    // Explicit Tor profile paired with explicit PublicDirect MUST NOT accept
    // inbound Tor because ReachabilityMode::PublicDirect forbids Tor endpoints!
    let explicit_public_tor = sim_tor
        .add_host(
            HostConfig::new(4096)
                .with_reachability(ReachabilityMode::PublicDirect)
                .with_network_profile(NetworkProfile::tor_default()),
        )
        .unwrap();

    let ok_handler = StaticResponseHandler::new(Bytes::from_static(b"tor-ok"), Vec::new());
    default_host.register_handler(Arc::clone(&ok_handler) as Arc<dyn PeerHandler>);
    nat_host.register_handler(Arc::clone(&ok_handler) as Arc<dyn PeerHandler>);
    explicit_public_tor.register_handler(Arc::clone(&ok_handler) as Arc<dyn PeerHandler>);

    // Reported reachability & inbound flags match TransportKind::Tor endpoint policy.
    assert_eq!(
        sim_tor
            .host_reachability_mode(default_host.host_id())
            .unwrap(),
        ReachabilityMode::TorEnabled
    );
    assert!(
        sim_tor
            .host_reachability_mode(default_host.host_id())
            .unwrap()
            .allows_local_endpoint(TransportKind::Tor)
    );
    assert!(
        sim_tor
            .host_accepts_inbound(default_host.host_id())
            .unwrap()
    );

    assert_eq!(
        sim_tor.host_reachability_mode(nat_host.host_id()).unwrap(),
        ReachabilityMode::NatRestricted
    );
    assert!(!sim_tor.host_accepts_inbound(nat_host.host_id()).unwrap());

    assert_eq!(
        sim_tor
            .host_reachability_mode(explicit_public_tor.host_id())
            .unwrap(),
        ReachabilityMode::PublicDirect
    );
    assert!(
        !sim_tor
            .host_reachability_mode(explicit_public_tor.host_id())
            .unwrap()
            .allows_local_endpoint(TransportKind::Tor)
    );
    assert!(
        !sim_tor
            .host_accepts_inbound(explicit_public_tor.host_id())
            .unwrap()
    );

    // Outbound Tor dials from both nat_host and explicit_public_tor to default_host SUCCEED.
    let nat_to_default = sim_tor
        .block_on({
            let t = nat_host.transport().clone();
            let p = default_host.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(nat_to_default, Ok(Bytes::from_static(b"tor-ok")));

    let pub_tor_to_default = sim_tor
        .block_on({
            let t = explicit_public_tor.transport().clone();
            let p = default_host.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(pub_tor_to_default, Ok(Bytes::from_static(b"tor-ok")));

    // Inbound Tor dials to nat_host and explicit_public_tor FAIL with Unreachable!
    let to_nat = sim_tor
        .block_on({
            let t = default_host.transport().clone();
            let p = nat_host.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(to_nat, Err(TransportError::Unreachable));

    let to_explicit_pub_tor = sim_tor
        .block_on({
            let t = default_host.transport().clone();
            let p = explicit_public_tor.peer_id().clone();
            async move {
                t.request(&p, OP_GET_OBJ, Bytes::new(), CallOptions::default())
                    .await
            }
        })
        .unwrap();
    assert_eq!(to_explicit_pub_tor, Err(TransportError::Unreachable));

    // 2. Scenario-wide Dual default resolves PublicDirect -> TorEnabled and preserves NatRestricted.
    let mut sim_dual = Simulator::new(
        SimConfig::new(26).with_default_network_profile(NetworkProfile::dual_fiber_tor()),
    );
    let dual_default = sim_dual.add_host(HostConfig::new(4096)).unwrap();
    let dual_nat = sim_dual
        .add_host(HostConfig::new(4096).with_reachability(ReachabilityMode::NatRestricted))
        .unwrap();
    assert_eq!(
        sim_dual
            .host_reachability_mode(dual_default.host_id())
            .unwrap(),
        ReachabilityMode::TorEnabled
    );
    assert!(
        sim_dual
            .host_accepts_inbound(dual_default.host_id())
            .unwrap()
    );
    assert_eq!(
        sim_dual.host_reachability_mode(dual_nat.host_id()).unwrap(),
        ReachabilityMode::NatRestricted
    );
    assert!(!sim_dual.host_accepts_inbound(dual_nat.host_id()).unwrap());
}

#[test]
fn shared_tor_circuit_rx_accounting_waits_for_circuit_admission_and_commits_zero_on_queued_cancel()
{
    let mut sim = Simulator::with_seed(27);

    // Ideal access links (0 bps = unlimited) and zero propagation delay,
    // sharing a 1,000 byte/s Tor circuit (8,000 bps) so 1,000 bytes takes
    // exactly 1,000 ms on the circuit.
    let zero_delay_ideal = LinkProfile::new(0, 0, DurationNs::ZERO);
    let tor = TorCircuitProfile::standard()
        .with_circuit_setup_delay(DurationNs::ZERO)
        .with_circuit_setup_jitter(DurationNs::ZERO)
        .with_base_rtt(DurationNs::ZERO)
        .with_max_jitter(DurationNs::ZERO)
        .with_per_circuit_bps(bytes_per_sec(1_000))
        .with_idle_expiry(DurationNs::from_secs(60));

    let client = sim
        .add_host(HostConfig::new(8192).with_tor_profile(zero_delay_ideal, tor))
        .unwrap();
    let server = sim
        .add_host(HostConfig::new(8192).with_tor_profile(zero_delay_ideal, tor))
        .unwrap();

    let chunk = Bytes::from(vec![0x5Au8; 1_000]);
    server.register_handler(StaticResponseHandler::new(
        Bytes::new(),
        vec![chunk.clone()],
    ));

    let client_id = client.host_id();
    let server_peer = server.peer_id().clone();
    let transport = client.transport().clone();

    // 1. Open two concurrent streams sharing the single 1,000 B/s Tor circuit.
    let mut s1 = sim
        .block_on({
            let t = transport.clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    let cancel_s2 = CancellationToken::new();
    let mut s2 = sim
        .block_on({
            let t = transport.clone();
            let p = server_peer.clone();
            let cancel = cancel_s2.clone();
            async move {
                t.open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::new(),
                    StreamOptions::default().with_cancel(cancel),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();

    assert_eq!(
        sim.host_network_telemetry(client_id)
            .unwrap()
            .tor_circuits_opened,
        1
    );
    assert_eq!(
        sim.host_network_telemetry(client_id)
            .unwrap()
            .tor_circuits_reused,
        1
    );
    assert_eq!(sim.host_network_telemetry(client_id).unwrap().rx_bytes, 0);

    // Pull 1,000-byte chunks concurrently on both streams over the shared circuit.
    let s1_out = Arc::new(Mutex::new(None));
    let s2_out = Arc::new(Mutex::new(None));
    client
        .spawn({
            let slot = Arc::clone(&s1_out);
            async move {
                let first = s1.next_chunk().await;
                let eof = s1.next_chunk().await;
                *slot.lock().unwrap() = Some((first, eof));
            }
        })
        .unwrap();
    client
        .spawn({
            let slot = Arc::clone(&s2_out);
            async move {
                let first = s2.next_chunk().await;
                *slot.lock().unwrap() = Some(first);
            }
        })
        .unwrap();

    // At t = 500 ms: s1 has serialized 500 bytes on the circuit while s2 has
    // not even reached the head of the circuit queue. Receiver rx_bytes MUST
    // be 500 (not 1,000), and cancelling s2 MUST commit 0 received bytes for s2.
    let mid_rx = Arc::new(Mutex::new(None));
    let post_cancel_rx = Arc::new(Mutex::new(None));
    sim.schedule_action_after(DurationNs::from_millis(500), {
        let mid_rx = Arc::clone(&mid_rx);
        let post_cancel_rx = Arc::clone(&post_cancel_rx);
        let cancel_s2 = cancel_s2.clone();
        move |s| {
            *mid_rx.lock().unwrap() = Some(s.host_network_telemetry(client_id).unwrap().rx_bytes);
            cancel_s2.cancel();
            *post_cancel_rx.lock().unwrap() =
                Some(s.host_network_telemetry(client_id).unwrap().rx_bytes);
        }
    });

    sim.run_until_idle().unwrap();

    assert_eq!(
        *mid_rx.lock().unwrap(),
        Some(500),
        "only the admitted head-of-circuit chunk may report rx progress at 500 ms"
    );
    assert_eq!(
        *post_cancel_rx.lock().unwrap(),
        Some(500),
        "cancelling a still-queued chunk must not alter rx_bytes"
    );
    assert_eq!(
        s1_out.lock().unwrap().clone(),
        Some((Some(Ok(chunk.clone())), None))
    );
    assert_eq!(
        s2_out.lock().unwrap().clone(),
        Some(Some(Err(TransportError::Cancelled)))
    );
    assert_eq!(
        sim.host_network_telemetry(client_id).unwrap().rx_bytes,
        1_000,
        "cancelled queued chunk must permanently record 0 received bytes"
    );
    assert_eq!(sim.active_transfer_count(), 0);

    // 2. Verify a queued second chunk DOES begin accumulating exact rx_bytes
    //    once it reaches the head of the circuit after the first finishes, and
    //    commits only its exact partial bytes if cancelled mid-circuit.
    let rx_before = sim.host_network_telemetry(client_id).unwrap().rx_bytes;
    let mut s3 = sim
        .block_on({
            let t = transport.clone();
            let p = server_peer.clone();
            async move {
                t.open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                    .await
            }
        })
        .unwrap()
        .unwrap();
    let cancel_s4 = CancellationToken::new();
    let mut s4 = sim
        .block_on({
            let t = transport;
            let p = server_peer;
            let cancel = cancel_s4.clone();
            async move {
                t.open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::new(),
                    StreamOptions::default().with_cancel(cancel),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();

    let s3_out = Arc::new(Mutex::new(None));
    let s4_out = Arc::new(Mutex::new(None));
    client
        .spawn({
            let slot = Arc::clone(&s3_out);
            async move {
                let first = s3.next_chunk().await;
                let eof = s3.next_chunk().await;
                *slot.lock().unwrap() = Some((first, eof));
            }
        })
        .unwrap();
    client
        .spawn({
            let slot = Arc::clone(&s4_out);
            async move {
                let first = s4.next_chunk().await;
                *slot.lock().unwrap() = Some(first);
            }
        })
        .unwrap();

    // s3 finishes at +1,000 ms; s4 is admitted at +1,000 ms and serializes
    // 250 bytes by +1,250 ms before cancellation.
    let mid_rx_second = Arc::new(Mutex::new(None));
    sim.schedule_action_after(DurationNs::from_millis(1_250), {
        let mid_rx_second = Arc::clone(&mid_rx_second);
        let cancel_s4 = cancel_s4.clone();
        move |s| {
            *mid_rx_second.lock().unwrap() =
                Some(s.host_network_telemetry(client_id).unwrap().rx_bytes - rx_before);
            cancel_s4.cancel();
        }
    });

    sim.run_until_idle().unwrap();

    assert_eq!(*mid_rx_second.lock().unwrap(), Some(1_250));
    assert_eq!(
        s3_out.lock().unwrap().clone(),
        Some((Some(Ok(chunk)), None))
    );
    assert_eq!(
        s4_out.lock().unwrap().clone(),
        Some(Some(Err(TransportError::Cancelled)))
    );
    assert_eq!(
        sim.host_network_telemetry(client_id).unwrap().rx_bytes - rx_before,
        1_250
    );
    assert_eq!(sim.active_transfer_count(), 0);
}

#[test]
fn one_way_partition_enforces_return_path_for_delayed_stream_eof_and_remote_errors() {
    struct DelayedTerminalHandler {
        clock: collective_sim::SimClock,
        delay: DurationNs,
        terminal: Mutex<Option<TransportError>>,
        producer_tasks: Mutex<Vec<BoxFuture<'static, ()>>>,
    }

    impl PeerHandler for DelayedTerminalHandler {
        fn handle_request<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
            Box::pin(async { Err(TransportError::Rejected) })
        }

        fn handle_stream<'a>(
            &'a self,
            ctx: &'a PeerContext,
            _op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            let clock = self.clock.clone();
            let delay = self.delay;
            let terminal = *self.terminal.lock().unwrap();
            let cancel = ctx.cancel().clone();
            let (tx, rx) = bounded_channel::<Result<Bytes, TransportError>>(2);
            let producer = Box::pin(async move {
                if tx.send(Ok(Bytes::from_static(b"initial"))).await.is_err() {
                    return;
                }
                clock.sleep(delay).await;
                if let Some(err) = terminal {
                    let _ = tx.send(Err(err)).await;
                }
                drop(tx);
            });
            self.producer_tasks.lock().unwrap().push(producer);
            Box::pin(async move { Ok(BoxChunkStream::from_channel(rx, cancel)) })
        }
    }

    let mut sim = Simulator::with_seed(28);
    let a = sim
        .add_host(
            HostConfig::new(8192)
                .with_name("caller-a")
                .with_link_profile(LinkProfile::ideal())
                .with_max_concurrent_outbound(1),
        )
        .unwrap();
    let b = sim
        .add_host(
            HostConfig::new(8192)
                .with_name("producer-b")
                .with_link_profile(LinkProfile::ideal())
                .with_max_concurrent_inbound(1),
        )
        .unwrap();

    let handler = Arc::new(DelayedTerminalHandler {
        clock: b.clock().clone(),
        delay: DurationNs::from_millis(100),
        terminal: Mutex::new(None),
        producer_tasks: Mutex::new(Vec::new()),
    });
    b.register_handler(Arc::clone(&handler) as Arc<dyn PeerHandler>);

    let a_id = a.host_id();
    let b_id = b.host_id();
    let b_peer = b.peer_id().clone();

    struct Case {
        label: &'static str,
        terminal_err: Option<TransportError>,
        cut: (HostId, HostId),
        expected: Option<Result<Bytes, TransportError>>,
    }

    let cases = [
        Case {
            label: "blocked return direction hides delayed remote error behind Unreachable",
            terminal_err: Some(TransportError::Rejected),
            cut: (b_id, a_id),
            expected: Some(Err(TransportError::Unreachable)),
        },
        Case {
            label: "blocked return direction hides delayed clean EOF behind Unreachable",
            terminal_err: None,
            cut: (b_id, a_id),
            expected: Some(Err(TransportError::Unreachable)),
        },
        Case {
            label: "opposite-direction cut leaves delayed remote error delivery unaffected",
            terminal_err: Some(TransportError::Rejected),
            cut: (a_id, b_id),
            expected: Some(Err(TransportError::Rejected)),
        },
        Case {
            label: "opposite-direction cut leaves delayed clean EOF delivery unaffected",
            terminal_err: None,
            cut: (a_id, b_id),
            expected: None,
        },
    ];

    for Case {
        label,
        terminal_err,
        cut: (cut_from, cut_to),
        expected,
    } in cases
    {
        *handler.terminal.lock().unwrap() = terminal_err;

        let mut stream = sim
            .block_on({
                let t = a.transport().clone();
                let p = b_peer.clone();
                async move {
                    t.open_stream(&p, OP_STREAM_SHARD, Bytes::new(), StreamOptions::default())
                        .await
                }
            })
            .unwrap()
            .unwrap();

        let producer = handler
            .producer_tasks
            .lock()
            .unwrap()
            .pop()
            .expect("handler must stage producer task");
        b.spawn(producer).unwrap();

        // Receive initial chunk so the stream transitions into Idle between chunks
        // while B's producer sleeps for 100 ms before emitting its terminal result.
        let (first, mut stream) = sim
            .block_on(async move {
                let first = stream.next_chunk().await;
                (first, stream)
            })
            .unwrap();
        assert_eq!(first, Some(Ok(Bytes::from_static(b"initial"))), "{label}");

        // Poll for the delayed terminal result on A while installing the one-way
        // partition at +50 ms (halfway through B's 100 ms producer delay).
        let terminal_out = Arc::new(Mutex::new(None));
        a.spawn({
            let slot = Arc::clone(&terminal_out);
            async move {
                let res = stream.next_chunk().await;
                *slot.lock().unwrap() = Some(res);
            }
        })
        .unwrap();
        sim.schedule_action_after(DurationNs::from_millis(50), move |s| {
            s.partition_one_way(cut_from, cut_to).unwrap();
        });

        sim.run_until_idle().unwrap();

        assert_eq!(
            *terminal_out.lock().unwrap(),
            Some(expected),
            "case failed: {label}"
        );
        assert_eq!(a.outbound_available_permits(), Some(1), "{label}");
        assert_eq!(b.inbound_available_permits(), Some(1), "{label}");
        assert_eq!(sim.active_transfer_count(), 0, "{label}");

        sim.heal_one_way_partition(cut_from, cut_to).unwrap();
    }
}

#[test]
fn outbound_wire_counter_tracks_exact_bytes_across_oversized_prefail_cancel_and_inbound_serving() {
    let mut sim = Simulator::with_seed(29);
    // 10 ms RTT (5 ms each leg), 15 Mbps uplink, 1 Gbps downlink, zero jitter.
    let link = LinkProfile::new(gbps(1), mbps(15), DurationNs::from_millis(10));
    let server = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();
    let reader_server = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();
    let peer_caller = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();

    server.register_handler(StaticResponseHandler::new(
        Bytes::from(vec![0xAAu8; 4_000]),
        vec![Bytes::from(vec![0xBBu8; 1_200])],
    ));
    reader_server.register_handler(StaticResponseHandler::new(
        Bytes::from(vec![0xCCu8; 2_500]),
        Vec::new(),
    ));

    let server_peer = server.peer_id().clone();
    let reader_peer = reader_server.peer_id().clone();
    let reader_id = reader_server.host_id();

    // First make reader_server serve an inbound request from peer_caller so
    // reader_server has non-zero requests_received and inbound tx/rx bytes.
    let inbound_resp = sim
        .block_on({
            let t = peer_caller.transport().clone();
            let p = reader_peer;
            async move {
                t.request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from(vec![1u8; 300]),
                    CallOptions::default(),
                )
                .await
            }
        })
        .unwrap()
        .unwrap();
    assert_eq!(inbound_resp.len(), 2_500);
    let tel_after_inbound = sim.host_network_telemetry(reader_id).unwrap();
    assert_eq!(tel_after_inbound.requests_received, 1);
    assert_eq!(tel_after_inbound.rx_bytes, 300);
    assert_eq!(tel_after_inbound.tx_bytes, 2_500);

    // 1. Oversized response: delivers max_response_bytes + 1 (257) return bytes.
    sim.inject_next_fault(
        Some(reader_id),
        Some(server.host_id()),
        Some(OP_GET_OBJ),
        SimFaultAction::oversized(500),
    );
    let c_oversized = OutboundWireCounter::new();
    let tel_before = sim.host_network_telemetry(reader_id).unwrap();
    let oversized_res = sim
        .block_on({
            let t = reader_server.transport().clone();
            let p = server_peer.clone();
            let c = c_oversized.clone();
            async move {
                t.request_with_wire_counter(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from(vec![2u8; 40]),
                    CallOptions::default().with_max_response_bytes(256),
                    c,
                )
                .await
            }
        })
        .unwrap();
    assert_eq!(oversized_res, Err(TransportError::MalformedResponse));
    let tel_after = sim.host_network_telemetry(reader_id).unwrap();
    assert_eq!(c_oversized.tx_bytes(), 40);
    assert_eq!(c_oversized.rx_bytes(), 257);
    assert_eq!(
        c_oversized.tx_bytes(),
        tel_after.tx_bytes - tel_before.tx_bytes
    );
    assert_eq!(
        c_oversized.rx_bytes(),
        tel_after.rx_bytes - tel_before.rx_bytes
    );

    // 2. Pre-transmission Fail(NotFound): returns before transmitting -> 0 bytes.
    sim.inject_next_fault(
        Some(reader_id),
        Some(server.host_id()),
        Some(OP_GET_OBJ),
        SimFaultAction::Fail(TransportError::NotFound),
    );
    let c_prefail = OutboundWireCounter::new();
    let tel_before = sim.host_network_telemetry(reader_id).unwrap();
    let prefail_res = sim
        .block_on({
            let t = reader_server.transport().clone();
            let p = server_peer.clone();
            let c = c_prefail.clone();
            async move {
                t.request_with_wire_counter(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from(vec![3u8; 40]),
                    CallOptions::default(),
                    c,
                )
                .await
            }
        })
        .unwrap();
    assert_eq!(prefail_res, Err(TransportError::NotFound));
    let tel_after = sim.host_network_telemetry(reader_id).unwrap();
    assert_eq!(c_prefail.total_wire_bytes(), 0);
    assert_eq!(
        tel_after.total_wire_bytes() - tel_before.total_wire_bytes(),
        0
    );

    // 3. Dropped request future mid-transfer commits exact partial tx bytes.
    let c_dropped = OutboundWireCounter::new();
    let tel_before = sim.host_network_telemetry(reader_id).unwrap();
    let req_bytes = 60_000usize; // 32 ms on 15 Mbps uplink (within 64 KiB default request cap)
    let clock = reader_server.clock().clone();
    sim.block_on({
        let t = reader_server.transport().clone();
        let p = server_peer.clone();
        let c = c_dropped.clone();
        async move {
            let req = std::pin::pin!(t.request_with_wire_counter(
                &p,
                OP_GET_OBJ,
                Bytes::from(vec![4u8; req_bytes]),
                CallOptions::default(),
                c,
            ));
            let sleep = std::pin::pin!(clock.sleep(DurationNs::from_millis(16)));
            let _ = collective_runtime::select_biased(sleep, req).await;
            // `req` is dropped here at +16 ms mid-serialization!
        }
    })
    .unwrap();
    let tel_after = sim.host_network_telemetry(reader_id).unwrap();
    let expected_partial =
        serialized_bytes_in(DurationNs::from_millis(16), mbps(15), req_bytes as u64);
    assert_eq!(c_dropped.tx_bytes(), expected_partial);
    assert_eq!(c_dropped.rx_bytes(), 0);
    assert_eq!(
        c_dropped.tx_bytes(),
        tel_after.tx_bytes - tel_before.tx_bytes
    );

    // 4. Stream counter tracks open payload + delivered chunk bytes accurately.
    let c_stream = OutboundWireCounter::new();
    let tel_before = sim.host_network_telemetry(reader_id).unwrap();
    sim.block_on({
        let t = reader_server.transport().clone();
        let p = server_peer;
        let c = c_stream.clone();
        async move {
            let mut stream = t
                .open_stream_with_wire_counter(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::from(vec![5u8; 60]),
                    StreamOptions::default(),
                    c,
                )
                .await
                .unwrap();
            let first = stream.next_chunk().await.unwrap().unwrap();
            assert_eq!(first.len(), 1_200);
            assert!(stream.next_chunk().await.is_none());
        }
    })
    .unwrap();
    let tel_after = sim.host_network_telemetry(reader_id).unwrap();
    assert_eq!(c_stream.tx_bytes(), 60);
    assert_eq!(c_stream.rx_bytes(), 1_200);
    assert_eq!(
        c_stream.total_wire_bytes(),
        tel_after.total_wire_bytes() - tel_before.total_wire_bytes()
    );
}

#[test]
fn per_operation_wire_telemetry_tracks_caller_and_responder_across_streams_drops_and_cancels() {
    const OP_CTRL_HAS: OperationId = OperationId::from_static("v1.object.has");
    const OP_CTRL_LIST: OperationId = OperationId::from_static("v1.roots.list");

    let mut sim = Simulator::with_seed(91);
    let link = LinkProfile::new(gbps(1), mbps(15), DurationNs::from_millis(10));
    let server = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();
    let client = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();

    struct OpAwareHandler;
    impl PeerHandler for OpAwareHandler {
        fn handle_request<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
            Box::pin(async move {
                if op == OP_GET_OBJ {
                    Ok(Bytes::from(vec![0xABu8; 4_096]))
                } else if op == OP_CTRL_HAS {
                    Ok(Bytes::from(vec![0x01u8; 2]))
                } else if op == OP_CTRL_LIST {
                    Ok(Bytes::from(vec![0x02u8; 70]))
                } else {
                    Err(TransportError::Rejected)
                }
            })
        }

        fn handle_stream<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            Box::pin(async move {
                Ok(BoxChunkStream::from_chunks([
                    Ok(Bytes::from(vec![0x33u8; 500])),
                    Ok(Bytes::from(vec![0x44u8; 700])),
                ]))
            })
        }
    }

    server.register_handler(Arc::new(OpAwareHandler));
    let server_id = server.host_id();
    let client_id = client.host_id();
    let server_peer = server.peer_id().clone();
    let client_transport = client.transport().clone();

    // 1. Mixed object-payload (OP_GET_OBJ) and control-plane (OP_CTRL_HAS, OP_CTRL_LIST) requests.
    sim.block_on({
        let t = client_transport.clone();
        let p = server_peer.clone();
        async move {
            let _ = t
                .request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from(vec![1u8; 38]),
                    CallOptions::default(),
                )
                .await
                .unwrap();
            let _ = t
                .request(
                    &p,
                    OP_CTRL_HAS,
                    Bytes::from(vec![2u8; 38]),
                    CallOptions::default(),
                )
                .await
                .unwrap();
            let _ = t
                .request(
                    &p,
                    OP_CTRL_LIST,
                    Bytes::from(vec![3u8; 1]),
                    CallOptions::default(),
                )
                .await
                .unwrap();
        }
    })
    .unwrap();

    // 2. Stream transfer on OP_STREAM_SHARD.
    sim.block_on({
        let t = client_transport.clone();
        let p = server_peer.clone();
        async move {
            let mut s = t
                .open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::from(vec![4u8; 25]),
                    StreamOptions::default(),
                )
                .await
                .unwrap();
            while let Some(item) = s.next_chunk().await {
                let _ = item.unwrap();
            }
        }
    })
    .unwrap();

    // 3. Silent drop on OP_CTRL_HAS (caller commits tx, responder commits 0 rx).
    sim.inject_next_fault(
        Some(client_id),
        Some(server_id),
        Some(OP_CTRL_HAS),
        SimFaultAction::SilentDrop,
    );
    let drop_res = sim
        .block_on({
            let t = client_transport.clone();
            let p = server_peer.clone();
            async move {
                t.request(
                    &p,
                    OP_CTRL_HAS,
                    Bytes::from(vec![5u8; 19]),
                    CallOptions::default().with_timeout(DurationNs::from_millis(100)),
                )
                .await
            }
        })
        .unwrap();
    assert_eq!(drop_res, Err(TransportError::TimedOut));

    // 4. Mid-serialization partial cancellation on OP_GET_OBJ (16 ms of 187_500 B at 15 Mbps).
    let partial_req_bytes = 187_500usize;
    let expected_partial = serialized_bytes_in(
        DurationNs::from_millis(16),
        mbps(15),
        partial_req_bytes as u64,
    );
    sim.block_on({
        let t = client_transport.clone();
        let p = server_peer.clone();
        let clock = client.clock().clone();
        async move {
            let req = std::pin::pin!(t.request(
                &p,
                OP_GET_OBJ,
                Bytes::from(vec![6u8; partial_req_bytes]),
                CallOptions::default(),
            ));
            let sleep = std::pin::pin!(clock.sleep(DurationNs::from_millis(16)));
            let _ = collective_runtime::select_biased(sleep, req).await;
        }
    })
    .unwrap();

    // Verify exact caller-side AND responder-side per-OperationId bytes and conservation invariant.
    let client_tel = sim.host_network_telemetry(client_id).unwrap();
    let server_tel = sim.host_network_telemetry(server_id).unwrap();
    assert_eq!(client_tel, client_transport.telemetry());
    assert_eq!(server_tel, server.transport().telemetry());

    // Caller breakdown:
    assert_eq!(
        client_tel.operation_telemetry(&OP_GET_OBJ).tx_bytes,
        38 + expected_partial
    );
    assert_eq!(client_tel.operation_telemetry(&OP_GET_OBJ).rx_bytes, 4_096);
    assert_eq!(
        client_tel.operation_telemetry(&OP_CTRL_HAS).tx_bytes,
        38 + 19
    );
    assert_eq!(client_tel.operation_telemetry(&OP_CTRL_HAS).rx_bytes, 2);
    assert_eq!(client_tel.operation_telemetry(&OP_CTRL_LIST).tx_bytes, 1);
    assert_eq!(client_tel.operation_telemetry(&OP_CTRL_LIST).rx_bytes, 70);
    assert_eq!(
        client_tel.operation_telemetry(&OP_STREAM_SHARD).tx_bytes,
        25
    );
    assert_eq!(
        client_tel.operation_telemetry(&OP_STREAM_SHARD).rx_bytes,
        1_200
    );

    // Responder breakdown (server received inbound requests and transmitted responses/chunks,
    // including the exact 11 ms = 16 ms - 5 ms one-way delay of pipelined request bytes
    // that reached the server's downlink before cancellation!):
    let expected_server_partial_rx = serialized_bytes_in(
        DurationNs::from_millis(11),
        mbps(15),
        partial_req_bytes as u64,
    );
    assert_eq!(server_tel.operation_telemetry(&OP_GET_OBJ).tx_bytes, 4_096);
    assert_eq!(
        server_tel.operation_telemetry(&OP_GET_OBJ).rx_bytes,
        38 + expected_server_partial_rx
    );
    assert_eq!(server_tel.operation_telemetry(&OP_CTRL_HAS).tx_bytes, 2);
    assert_eq!(server_tel.operation_telemetry(&OP_CTRL_HAS).rx_bytes, 38);
    assert_eq!(server_tel.operation_telemetry(&OP_CTRL_LIST).tx_bytes, 70);
    assert_eq!(server_tel.operation_telemetry(&OP_CTRL_LIST).rx_bytes, 1);
    assert_eq!(
        server_tel.operation_telemetry(&OP_STREAM_SHARD).tx_bytes,
        1_200
    );
    assert_eq!(
        server_tel.operation_telemetry(&OP_STREAM_SHARD).rx_bytes,
        25
    );

    // Conservation: sum over per_operation MUST match host totals byte-for-byte.
    for tel in [&client_tel, &server_tel] {
        let summed_tx: u64 = tel.per_operation.values().map(|v| v.tx_bytes).sum();
        let summed_rx: u64 = tel.per_operation.values().map(|v| v.rx_bytes).sum();
        assert_eq!(summed_tx, tel.tx_bytes);
        assert_eq!(summed_rx, tel.rx_bytes);
    }

    // Partition helper (control vs payload) & snapshot aggregate:
    let client_ctrl =
        client_tel.wire_bytes_matching(|op| op == &OP_CTRL_HAS || op == &OP_CTRL_LIST);
    assert_eq!(client_ctrl.tx_bytes, 38 + 19 + 1);
    assert_eq!(client_ctrl.rx_bytes, 2 + 70);

    let snap = sim.network_telemetry();
    let agg = snap.per_operation_totals();
    assert_eq!(
        agg.values().map(|v| v.tx_bytes).sum::<u64>(),
        snap.total_tx_bytes()
    );
    assert_eq!(
        agg.values().map(|v| v.rx_bytes).sum::<u64>(),
        snap.total_rx_bytes()
    );
}

#[test]
fn unscoped_per_operation_telemetry_excludes_wire_counter_calls_on_both_caller_and_responder() {
    let mut sim = Simulator::with_seed(92);
    let link = LinkProfile::new(gbps(1), mbps(15), DurationNs::from_millis(10));
    let server = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();
    let client = sim
        .add_host(HostConfig::new(8192).with_link_profile(link))
        .unwrap();

    struct FixedHandler;
    impl PeerHandler for FixedHandler {
        fn handle_request<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
            Box::pin(async { Ok(Bytes::from(vec![0xCDu8; 4_096])) })
        }

        fn handle_stream<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            Box::pin(async {
                Ok(BoxChunkStream::from_chunks([Ok(Bytes::from(vec![
                    0xEFu8;
                    1_500
                ]))]))
            })
        }
    }

    server.register_handler(Arc::new(FixedHandler));
    let server_peer = server.peer_id().clone();
    let client_transport = client.transport().clone();
    let server_transport = server.transport().clone();

    // 1. Unscoped request + stream (counted in both total and unscoped telemetry).
    sim.block_on({
        let t = client_transport.clone();
        let p = server_peer.clone();
        async move {
            let resp = t
                .request(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from(vec![1u8; 40]),
                    CallOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(resp.len(), 4_096);
            let mut s = t
                .open_stream(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::from(vec![2u8; 30]),
                    StreamOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(s.next_chunk().await.unwrap().unwrap().len(), 1_500);
            assert!(s.next_chunk().await.is_none());
        }
    })
    .unwrap();

    let client_unscoped_before = client_transport.unscoped_per_operation_telemetry();
    let server_unscoped_before = server_transport.unscoped_per_operation_telemetry();
    assert_eq!(client_unscoped_before[&OP_GET_OBJ].tx_bytes, 40);
    assert_eq!(client_unscoped_before[&OP_GET_OBJ].rx_bytes, 4_096);
    assert_eq!(server_unscoped_before[&OP_GET_OBJ].tx_bytes, 4_096);
    assert_eq!(server_unscoped_before[&OP_GET_OBJ].rx_bytes, 40);
    assert_eq!(client_unscoped_before[&OP_STREAM_SHARD].tx_bytes, 30);
    assert_eq!(server_unscoped_before[&OP_STREAM_SHARD].tx_bytes, 1_500);

    // 2. Wire-counter-scoped request + stream (must increment total telemetry
    //    while leaving unscoped telemetry unchanged on BOTH caller and responder).
    let req_counter = OutboundWireCounter::new();
    let stream_counter = OutboundWireCounter::new();
    sim.block_on({
        let t = client_transport.clone();
        let p = server_peer;
        let rc = req_counter.clone();
        let sc = stream_counter.clone();
        async move {
            let resp = t
                .request_with_wire_counter(
                    &p,
                    OP_GET_OBJ,
                    Bytes::from(vec![3u8; 64]),
                    CallOptions::default(),
                    rc,
                )
                .await
                .unwrap();
            assert_eq!(resp.len(), 4_096);
            let mut s = t
                .open_stream_with_wire_counter(
                    &p,
                    OP_STREAM_SHARD,
                    Bytes::from(vec![4u8; 50]),
                    StreamOptions::default(),
                    sc,
                )
                .await
                .unwrap();
            assert_eq!(s.next_chunk().await.unwrap().unwrap().len(), 1_500);
            assert!(s.next_chunk().await.is_none());
        }
    })
    .unwrap();

    assert_eq!(req_counter.tx_bytes(), 64);
    assert_eq!(req_counter.rx_bytes(), 4_096);
    assert_eq!(stream_counter.tx_bytes(), 50);
    assert_eq!(stream_counter.rx_bytes(), 1_500);

    // Total telemetry includes both unscoped and scoped traffic.
    let client_total = client_transport.telemetry();
    let server_total = server_transport.telemetry();
    assert_eq!(
        client_total.operation_telemetry(&OP_GET_OBJ).tx_bytes,
        40 + 64
    );
    assert_eq!(
        server_total.operation_telemetry(&OP_GET_OBJ).tx_bytes,
        4_096 + 4_096
    );
    assert_eq!(
        server_total.operation_telemetry(&OP_STREAM_SHARD).tx_bytes,
        1_500 + 1_500
    );

    // Unscoped telemetry excludes scoped traffic on both caller AND responder.
    assert_eq!(
        client_transport.unscoped_per_operation_telemetry(),
        client_unscoped_before
    );
    assert_eq!(
        server_transport.unscoped_per_operation_telemetry(),
        server_unscoped_before
    );
}

#[test]
fn run_before_stops_strictly_before_boundary_without_perturbing_trace_fingerprint() {
    for mode in [TieBreakingMode::Strict, TieBreakingMode::Chaos] {
        let run_test = |split_at: Option<u64>| {
            let mut sim = Simulator::new(
                SimConfig::new(777)
                    .with_tie_breaking(mode)
                    .with_trace_mode(TraceMode::Full),
            );
            let fired = Arc::new(Mutex::new(Vec::<(u64, &'static str)>::new()));
            for (at_ms, label) in [(100, "a"), (500, "b1"), (500, "b2"), (900, "c")] {
                let f = Arc::clone(&fired);
                sim.schedule_action_at(InstantNs::from_nanos(at_ms * 1_000_000), move |s| {
                    f.lock().unwrap().push((s.now().as_nanos(), label));
                })
                .unwrap();
            }
            if let Some(boundary_ms) = split_at {
                let boundary = InstantNs::from_nanos(boundary_ms * 1_000_000);
                sim.run_before(boundary).unwrap();
                assert_eq!(sim.now(), boundary);
                // Only events strictly < 500 ms have executed!
                assert_eq!(
                    *fired.lock().unwrap(),
                    vec![(100 * 1_000_000, "a")],
                    "run_before must not execute events at boundary ({mode})"
                );
            }
            sim.run_until(InstantNs::from_nanos(1_000 * 1_000_000))
                .unwrap();
            let log = fired.lock().unwrap().clone();
            (sim.trace_fingerprint(), log)
        };

        let (unsplit_fp, unsplit_log) = run_test(None);
        let (split_fp, split_log) = run_test(Some(500));
        assert_eq!(split_fp, unsplit_fp);
        assert_eq!(split_log, unsplit_log);
    }
}
