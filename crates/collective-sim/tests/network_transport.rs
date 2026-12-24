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
    NetworkProfile, NetworkTelemetrySnapshot, SimConfig, SimFaultAction, Simulator,
    TieBreakingMode, TorCircuitProfile, TraceFingerprint, TraceMode, bytes_per_sec, gbps, mbps,
    serialization_delay_ns,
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
        *self.last_caller.lock().unwrap() = Some((ctx.peer_id().cloned(), ctx.transport()));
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
        *self.last_caller.lock().unwrap() = Some((ctx.peer_id().cloned(), ctx.transport()));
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
                .with_max_concurrent_inbound(2),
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

    // 1.875 MB takes 1_000 ms on Oak's 15 Mbps uplink.
    let big = Bytes::from(vec![7u8; 1_875_000]);
    oak.register_handler(StaticResponseHandler::new(big, Vec::new()));

    let oak_peer = oak.peer_id().clone();
    let cancel_c1 = CancellationToken::new();
    let c1_res = Arc::new(Mutex::new(None));
    let c2_done_at = Arc::new(Mutex::new(None));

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
    // Without cancellation, c2 would have finished at 2_015 ms.
    // Because cancelling c1 cancelled its queued uplink event at t = 200 ms,
    // c2 immediately took the uplink [200 ms, 1_200 ms] + 7.5 ms return prop = 1_207.5 ms!
    assert_eq!(
        c2_done_at.lock().unwrap().unwrap().as_nanos(),
        DurationNs::from_micros(1_207_500).as_nanos()
    );
    assert_eq!(c1.outbound_available_permits(), Some(1));
    assert_eq!(c2.outbound_available_permits(), Some(1));
    assert_eq!(oak.inbound_available_permits(), Some(2));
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
    assert_eq!(oak.inbound_available_permits(), Some(1));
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
    assert_eq!(oak.inbound_available_permits(), Some(2));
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
