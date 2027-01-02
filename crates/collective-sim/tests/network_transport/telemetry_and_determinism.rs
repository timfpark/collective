use std::sync::{Arc, Mutex};

use collective_object::Cid;
use collective_runtime::{BoxFuture, Clock, DurationNs, InstantNs};
use collective_sim::{
    HostConfig, HostId, LinkProfile, NetworkProfile, NetworkTelemetrySnapshot, OutboundWireCounter,
    SimConfig, SimFaultAction, Simulator, TieBreakingMode, TorCircuitProfile, TraceFingerprint,
    TraceMode, UploadSpan, gbps, mbps, serialized_bytes_in,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerContext, PeerHandler, PeerTransport,
    ReachabilityMode, StreamOptions, TransportError, TransportKind,
};

use crate::harness::{OP_ECHO, OP_GET_OBJ, OP_STREAM_SHARD, StaticResponseHandler};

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
fn host_activity_keeps_the_start_of_a_reply_in_flight_across_both_cuts() {
    let run = |observe| {
        let mut sim = Simulator::with_seed(471);
        let link = LinkProfile::new(0, 0, DurationNs::ZERO);
        let client = sim
            .add_host(HostConfig::new(0).with_link_profile(link))
            .unwrap();
        let server = sim
            .add_host(HostConfig::new(0).with_link_profile(link.with_uplink_bps(12)))
            .unwrap();
        let id = server.host_id();
        server.register_handler(StaticResponseHandler::new(
            Bytes::from_static(b"abcdef"),
            vec![],
        ));
        let call = sim
            .spawn_scenario(async move {
                client
                    .transport()
                    .request(
                        server.peer_id(),
                        OP_GET_OBJ,
                        Bytes::new(),
                        CallOptions::default().with_timeout(DurationNs::from_secs(10)),
                    )
                    .await
            })
            .unwrap();
        sim.run_before(InstantNs::from_nanos(1_000_000_000))
            .unwrap();
        assert_eq!(sim.host_network_telemetry(id).unwrap().tx_bytes, 1);
        if observe {
            sim.begin_host_activity(id, 2).unwrap();
        }
        sim.run_until(InstantNs::from_nanos(2_000_000_000)).unwrap();
        assert_eq!(sim.host_network_telemetry(id).unwrap().tx_bytes, 3);
        if observe {
            let capture = sim.take_host_activity(id).unwrap();
            assert!(!capture.truncated);
            assert_eq!(
                capture.uploads,
                [UploadSpan {
                    start: InstantNs::from_nanos(0),
                    bytes: 3
                }]
            );
        }
        assert!(sim.take_host_activity(id).is_none());
        let reply = sim.block_on(call).unwrap().unwrap().unwrap();
        assert_eq!(sim.host_network_telemetry(id).unwrap().tx_bytes, 6);
        (
            reply,
            sim.trace_events(),
            sim.trace_fingerprint(),
            sim.network_telemetry(),
        )
    };
    assert_eq!(run(false), run(true));
}

#[test]
fn traffic_meter_reports_partial_reply_without_changing_the_run() {
    use collective_runtime::{DeterministicRng, DeterministicRngExt, Either, select_biased};

    let run = |observe| {
        let mut sim = Simulator::new(
            SimConfig::new(92)
                .with_trace_mode(TraceMode::Full)
                .with_tie_breaking(TieBreakingMode::Chaos),
        );
        let link = LinkProfile::new(0, 8_000, DurationNs::from_millis(10));
        let client = sim
            .add_host(HostConfig::new(8192).with_link_profile(link))
            .unwrap();
        let server = sim
            .add_host(HostConfig::new(8192).with_link_profile(link))
            .unwrap();
        server.register_handler(StaticResponseHandler::new(
            Bytes::from(vec![7; 200]),
            vec![],
        ));
        let mut rng = client.substream("request-fixture");
        let clock = sim.clock();
        let outcome = sim
            .block_on(async move {
                let t = client.transport();
                let peer = server.peer_id();
                let counter = OutboundWireCounter::new();
                let body = Bytes::from(rng.fill_array::<10>().to_vec());
                let opts = CallOptions::default();
                let (meter, mut request) = if observe {
                    let (meter, request) =
                        t.measured_request(peer, OP_GET_OBJ, body, opts, Some(counter.clone()));
                    (Some(meter), request)
                } else {
                    (
                        None,
                        t.request_with_wire_counter(peer, OP_GET_OBJ, body, opts, counter.clone()),
                    )
                };
                let wait = clock.sleep(DurationNs::from_millis(35));
                assert!(matches!(
                    select_biased(wait, request.as_mut()).await,
                    Either::First(())
                ));
                // One byte/ms: request delivered at 15ms, 20 reply bytes sent,
                // 15 received. Sampling must not commit the pending reply.
                let partial = meter.as_ref().map(|m| m.snapshot().unwrap());
                assert_eq!((counter.tx_bytes(), counter.rx_bytes()), (10, 0));
                drop(request);
                if let Some(meter) = meter {
                    let bill = meter.snapshot().unwrap();
                    assert_eq!(Some(bill), partial);
                    assert_eq!(
                        (bill.caller_wire.tx_bytes, bill.caller_wire.rx_bytes),
                        (10, 15)
                    );
                    assert_eq!(
                        (bill.responder_wire.tx_bytes, bill.responder_wire.rx_bytes),
                        (20, 10)
                    );
                }
                assert_eq!((counter.tx_bytes(), counter.rx_bytes()), (10, 15));
                assert!(t.unscoped_per_operation_telemetry().is_empty());
                assert!(
                    server
                        .transport()
                        .unscoped_per_operation_telemetry()
                        .is_empty()
                );

                let payload = Bytes::from(rng.fill_array::<37>().to_vec());
                let reply = if observe {
                    let (meter, call) = t.measured_request(
                        peer,
                        OP_ECHO,
                        payload.clone(),
                        CallOptions::default(),
                        None,
                    );
                    let bytes = call.await.unwrap();
                    assert_eq!(meter.snapshot().unwrap().caller_wire.total_wire_bytes(), 74);
                    bytes
                } else {
                    t.request(peer, OP_ECHO, payload.clone(), CallOptions::default())
                        .await
                        .unwrap()
                };
                assert_eq!(payload, reply);
                assert_eq!(
                    t.unscoped_per_operation_telemetry()[&OP_ECHO].total_wire_bytes(),
                    74
                );
                (reply, rng.next_u64(), clock.now())
            })
            .unwrap();
        (
            outcome,
            sim.trace_events(),
            sim.trace_fingerprint(),
            sim.network_telemetry(),
        )
    };
    assert_eq!(run(true), run(false));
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
