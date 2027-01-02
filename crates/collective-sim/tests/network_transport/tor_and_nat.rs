use std::sync::{Arc, Mutex};

use collective_runtime::{CancellationToken, Clock, DurationNs, InstantNs};
use collective_sim::{
    HostConfig, LinkProfile, NetworkProfile, SimConfig, SimFaultAction, Simulator,
    TorCircuitProfile, bytes_per_sec, serialization_delay_ns,
};
use collective_transport::{
    Bytes, CallOptions, PeerHandler, PeerTransport, ReachabilityMode, StreamOptions,
    TransportError, TransportKind,
};

use crate::harness::{OP_GET_OBJ, OP_STREAM_SHARD, StaticResponseHandler};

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
