use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use collective_object::Cid;
use collective_runtime::{BoxFuture, Clock, DurationNs, bounded_channel};
use collective_sim::{
    DropRate, FaultCallContext, FaultDecision, HostConfig, HostId, LinkProfile, NetworkFaultHook,
    SimFaultAction, Simulator, TorCircuitProfile, gbps, mbps, serialized_bytes_in,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallKind, CallOptions, OperationId, PeerContext, PeerHandler,
    PeerTransport, StreamOptions, TransportError,
};

use crate::harness::{OP_ECHO, OP_GET_OBJ, OP_STREAM_SHARD, StaticResponseHandler};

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
