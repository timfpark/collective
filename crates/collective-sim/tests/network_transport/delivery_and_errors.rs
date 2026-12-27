use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use collective_object::Cid;
use collective_runtime::{CancellationToken, Clock, DurationNs};
use collective_sim::{
    HostConfig, LinkProfile, SimFaultAction, Simulator, bytes_per_sec, gbps, mbps,
    serialization_delay_ns, serialized_bytes_in,
};
use collective_transport::{
    Bytes, CallOptions, EndpointDescriptor, PeerHandler, PeerId, PeerTransport,
    PeerTransportBackend, ReachabilityMode, RoutingPolicy, StreamOptions, TransportError,
    TransportKind, TransportRouter,
};

use crate::harness::{
    DelayedHandler, OP_ECHO, OP_GET_OBJ, OP_MISSING, OP_SLOW, OP_STREAM_SHARD,
    StaticResponseHandler,
};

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
