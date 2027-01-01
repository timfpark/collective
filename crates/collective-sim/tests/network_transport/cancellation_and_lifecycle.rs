use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use collective_runtime::{
    BoxFuture, CancellationToken, Clock, DurationNs, InstantNs, bounded_channel,
};
use collective_sim::{
    HostConfig, LinkProfile, SimFaultAction, Simulator, mbps, serialized_bytes_in,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerContext, PeerHandler, PeerTransport,
    StreamOptions, TransportError,
};

use crate::harness::{OP_GET_OBJ, OP_STREAM_SHARD, StaticResponseHandler};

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
    // c2 and c3 queued at 7.5 ms. Only c2 is still waiting at the snapshot.
    assert_eq!(snap.host(oak_id).unwrap().uplink_queue_wait_ns, 192_500_000);
    assert_eq!(
        sim.host_network_telemetry(oak_id)
            .unwrap()
            .uplink_queue_wait_ns,
        285_000_000
    );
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
