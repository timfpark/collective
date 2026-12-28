use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_object::Cid;
use collective_runtime::{
    Clock, ClockExt, DeterministicRng, DurationNs, InstantNs, RngSource, Semaphore, SpawnError,
    TimeoutError, WallClockEpoch, bounded_channel,
};
use collective_storage::{
    EvictionCandidate, LocalStore, LocalStoreError, MetadataNamespace, metadata_entry_bytes,
    pin_record_bytes,
};
use collective_transport::{PeerId, ReachabilityMode};

use collective_sim::{
    DEFAULT_SCENARIO_EPOCH, HostConfig, HostId, HostState, SimConfig, SimError, Simulator,
    TieBreakingMode, TraceEvent, TraceEventKind, TraceFingerprint, TraceLog, TraceMode,
};

fn make_object(data: &[u8]) -> (Cid, Arc<[u8]>) {
    let bytes: Arc<[u8]> = Arc::from(data);
    let cid = Cid::from_draft_sha256(&bytes);
    (cid, bytes)
}

fn run_multi_host_reference_scenario(
    seed: u64,
    tie_breaking: TieBreakingMode,
    trace_mode: TraceMode,
) -> (TraceFingerprint, u64, Vec<TraceEvent>) {
    let mut sim = Simulator::new(
        SimConfig::new(seed)
            .with_tie_breaking(tie_breaking)
            .with_trace_mode(trace_mode),
    );

    let ns = MetadataNamespace::from_static("edition.state");

    let oak = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("oak-branch")
                .with_reachability(ReachabilityMode::PublicDirect),
        )
        .unwrap();
    let cedar = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("cedar-branch")
                .with_reachability(ReachabilityMode::TorEnabled),
        )
        .unwrap();
    let pine = sim
        .add_host(
            HostConfig::new(16_384)
                .with_name("pine-branch")
                .with_reachability(ReachabilityMode::NatRestricted),
        )
        .unwrap();

    let (tx, mut rx) = bounded_channel::<Cid>(4);
    let gate = Arc::new(Semaphore::new(1));

    // Oak publishes two objects, flushes one, leaves one volatile, then notifies Cedar.
    let oak_id = oak.host_id();
    let oak_ctx = oak.clone();
    let oak_gate = Arc::clone(&gate);
    let ns_oak = ns.clone();
    let oak_scheduler = sim.scheduler();
    oak.spawn(async move {
        let mut rng = oak_ctx.substream("publish");
        let jitter = rng.gen_duration_ns(DurationNs::from_millis(5), DurationNs::from_millis(25));
        oak_ctx.clock().sleep(jitter).await;

        let _permit = oak_gate.acquire().await.unwrap();
        let (cid_durable, bytes_durable) = make_object(b"town-history-1890-page-7");
        let (cid_volatile, bytes_volatile) = make_object(b"unflushed-draft-note");

        oak_ctx
            .store()
            .put_object(&cid_durable, bytes_durable)
            .await
            .unwrap();
        oak_ctx.store().pin_object(&cid_durable).await.unwrap();
        oak_ctx
            .store()
            .put_metadata(
                &ns_oak,
                b"head",
                Arc::from(cid_durable.as_canonical_bytes()),
            )
            .await
            .unwrap();
        oak_ctx.store().flush().await.unwrap();

        oak_ctx
            .store()
            .put_object(&cid_volatile, bytes_volatile)
            .await
            .unwrap();

        oak_scheduler.record_trace(
            Some(oak_id),
            TraceEventKind::Custom("published".into()),
            format!("cid={cid_durable} jitter_ns={}", jitter.as_nanos()),
        );
        tx.send(cid_durable).await.unwrap();
    })
    .unwrap();

    // Cedar receives Oak's announced CID, sleeps a seeded delay, stores a shard copy.
    let cedar_id = cedar.host_id();
    let cedar_ctx = cedar.clone();
    let cedar_gate = Arc::clone(&gate);
    let cedar_scheduler = sim.scheduler();
    cedar
        .spawn(async move {
            let mut rng = cedar_ctx.substream("replicate");
            if let Some(cid) = rx.recv().await {
                let _permit = cedar_gate.acquire().await.unwrap();
                let delay =
                    rng.gen_duration_ns(DurationNs::from_millis(10), DurationNs::from_millis(40));
                cedar_ctx.clock().sleep(delay).await;
                let (expected_cid, bytes) = make_object(b"town-history-1890-page-7");
                assert_eq!(cid, expected_cid);
                cedar_ctx.store().put_object(&cid, bytes).await.unwrap();
                cedar_ctx.store().flush().await.unwrap();
                cedar_scheduler.record_trace(
                    Some(cedar_id),
                    TraceEventKind::Custom("replicated".into()),
                    format!("cid={cid} delay_ns={}", delay.as_nanos()),
                );
            }
        })
        .unwrap();

    // Pine performs periodic ticks across a laptop sleep window.
    let pine_id = pine.host_id();
    let pine_ctx = pine.clone();
    let pine_scheduler = sim.scheduler();
    pine.spawn(async move {
        let mut rng = pine_ctx.substream("reader");
        for round in 0..3u64 {
            let wait = rng.gen_duration_ns(DurationNs::from_secs(10), DurationNs::from_secs(30));
            pine_ctx.clock().sleep(wait).await;
            pine_scheduler.record_trace(
                Some(pine_id),
                TraceEventKind::Custom("reader_tick".into()),
                format!("round={round}"),
            );
        }
    })
    .unwrap();

    // Scheduled lifecycle choreography:
    // - t=20s: Pine laptop sleep
    // - t=120s: Oak abrupt crash (discards volatile object)
    // - t=150s: Pine wakes from sleep
    // - t=180s: Oak restarts on durable store
    // - t=240s: Cedar graceful restart
    // - t=600s: Oak permanently departs
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_secs(20).as_nanos()),
        move |s| {
            s.sleep_host(pine_id).unwrap();
        },
    )
    .unwrap();
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_secs(120).as_nanos()),
        move |s| {
            s.crash_host(oak_id).unwrap();
        },
    )
    .unwrap();
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_secs(150).as_nanos()),
        move |s| {
            s.wake_host(pine_id).unwrap();
        },
    )
    .unwrap();
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_secs(180).as_nanos()),
        move |s| {
            let restarted = s.restart_host(oak_id).unwrap();
            assert_eq!(restarted.boot_generation(), 1);
        },
    )
    .unwrap();
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_secs(240).as_nanos()),
        move |s| {
            let restarted = s.graceful_restart_host(cedar_id).unwrap();
            assert_eq!(restarted.boot_generation(), 1);
        },
    )
    .unwrap();
    sim.schedule_action_at(
        InstantNs::from_nanos(DurationNs::from_secs(600).as_nanos()),
        move |s| {
            s.depart_host(oak_id).unwrap();
        },
    )
    .unwrap();

    sim.run_until_idle().unwrap();
    (sim.trace_fingerprint(), sim.trace_len(), sim.trace_events())
}

// ---------------------------------------------------------------------------
// 1. Trace repeatability across 20 runs & seed + 1 sensitivity
// ---------------------------------------------------------------------------

#[test]
fn identical_seed_produces_exact_same_trace_hash_across_20_runs_and_differs_for_seed_plus_1() {
    let (baseline_fp, baseline_len, baseline_events) =
        run_multi_host_reference_scenario(42, TieBreakingMode::Strict, TraceMode::Full);

    assert!(baseline_len > 15);
    assert_eq!(baseline_events.len() as u64, baseline_len);
    assert_eq!(baseline_fp.to_hex().len(), 64);

    // Streaming hash must match canonical batch hashing over retained events.
    assert_eq!(TraceFingerprint::from_events(&baseline_events), baseline_fp);

    // 20 independent runs with the same seed produce bit-identical fingerprints
    // and identical ordered event sequences.
    for _ in 0..20 {
        let (fp, len, events) =
            run_multi_host_reference_scenario(42, TieBreakingMode::Strict, TraceMode::Full);
        assert_eq!(fp, baseline_fp);
        assert_eq!(fp.to_hex(), baseline_fp.to_hex());
        assert_eq!(len, baseline_len);
        assert_eq!(events, baseline_events);
    }

    // Low-memory FingerprintOnly mode produces the exact same canonical hash.
    let (fp_only, len_only, events_only) =
        run_multi_host_reference_scenario(42, TieBreakingMode::Strict, TraceMode::FingerprintOnly);
    assert_eq!(fp_only, baseline_fp);
    assert_eq!(len_only, baseline_len);
    assert!(events_only.is_empty());

    // Sensitivity check: seed + 1 must produce a distinct fingerprint.
    let (next_seed_fp, _, _) =
        run_multi_host_reference_scenario(43, TieBreakingMode::Strict, TraceMode::Full);
    assert_ne!(next_seed_fp, baseline_fp);

    // Canonical encoding injectivity: built-in kind vs Custom with same tag name
    // and shifted field boundaries must never collide.
    let e_builtin = TraceEvent::new(100, Some(HostId::new(1)), TraceEventKind::HostAdded, "ab");
    let e_custom = TraceEvent::new(
        100,
        Some(HostId::new(1)),
        TraceEventKind::Custom("host_added".into()),
        "ab",
    );
    assert_ne!(
        TraceFingerprint::from_events(&[e_builtin]),
        TraceFingerprint::from_events(&[e_custom])
    );

    let mut enc_a = Vec::new();
    let mut enc_b = Vec::new();
    TraceLog::encode_event_canonical(
        &TraceEvent::new(10, None, TraceEventKind::Custom("ab".into()), "c"),
        &mut enc_a,
    );
    TraceLog::encode_event_canonical(
        &TraceEvent::new(10, None, TraceEventKind::Custom("a".into()), "bc"),
        &mut enc_b,
    );
    assert_ne!(enc_a, enc_b);
    assert_ne!(
        TraceFingerprint::from_events(&[TraceEvent::new(
            10,
            None,
            TraceEventKind::Custom("ab".into()),
            "c"
        )]),
        TraceFingerprint::from_events(&[TraceEvent::new(
            10,
            None,
            TraceEventKind::Custom("a".into()),
            "bc"
        )])
    );
}

// ---------------------------------------------------------------------------
// 2. Strict vs. seeded Chaos tie-breaking determinism
// ---------------------------------------------------------------------------

fn run_same_instant_tie_break_scenario(
    seed: u64,
    mode: TieBreakingMode,
) -> (Vec<usize>, TraceFingerprint) {
    let mut sim = Simulator::new(SimConfig::new(seed).with_tie_breaking(mode));
    let host = sim.add_host(HostConfig::new(4096)).unwrap();
    let order = Arc::new(Mutex::new(Vec::new()));

    // Register 12 tasks that all sleep until the exact same nanosecond (50ms).
    for idx in 0..12usize {
        let ctx = host.clone();
        let order_ref = Arc::clone(&order);
        let scheduler = sim.scheduler();
        host.spawn(async move {
            ctx.clock()
                .sleep_until(InstantNs::from_nanos(
                    DurationNs::from_millis(50).as_nanos(),
                ))
                .await;
            order_ref.lock().unwrap().push(idx);
            scheduler.record_trace(
                Some(ctx.host_id()),
                TraceEventKind::Custom("tie_winner".into()),
                format!("idx={idx}"),
            );
        })
        .unwrap();
    }

    sim.run_until_idle().unwrap();
    let recorded = order.lock().unwrap().clone();
    (recorded, sim.trace_fingerprint())
}

#[test]
fn strict_and_chaos_tie_breaking_are_deterministic_and_seed_sensitive() {
    let expected_strict: Vec<usize> = (0..12).collect();
    let (strict_order, strict_fp) = run_same_instant_tie_break_scenario(7, TieBreakingMode::Strict);
    assert_eq!(strict_order, expected_strict);

    // Chaos mode permutes same-nanosecond ready events reproducibly from the seed.
    let (chaos_order_a, chaos_fp_a) =
        run_same_instant_tie_break_scenario(7, TieBreakingMode::Chaos);
    assert_eq!(chaos_order_a.len(), 12);
    assert_ne!(
        chaos_order_a, expected_strict,
        "chaos mode should permute 12 same-instant events away from strict order"
    );
    assert_ne!(chaos_fp_a, strict_fp);

    for _ in 0..20 {
        let (order, fp) = run_same_instant_tie_break_scenario(7, TieBreakingMode::Chaos);
        assert_eq!(order, chaos_order_a);
        assert_eq!(fp, chaos_fp_a);
    }

    let (chaos_order_b, chaos_fp_b) =
        run_same_instant_tie_break_scenario(8, TieBreakingMode::Chaos);
    assert_ne!(chaos_order_b, chaos_order_a);
    assert_ne!(chaos_fp_b, chaos_fp_a);
}

// ---------------------------------------------------------------------------
// 3. Instant idle jump across simulated hours, fixed epoch wall clock & timeouts
// ---------------------------------------------------------------------------

#[test]
fn instant_idle_jump_across_simulated_hours_display_epoch_and_timeouts() {
    let mut sim = Simulator::with_seed(101);
    assert_eq!(sim.now(), InstantNs::ZERO);
    assert_eq!(
        sim.display_wall_time().unwrap().to_string(),
        "2026-01-01T00:00:00.000000000Z"
    );
    assert_eq!(
        DEFAULT_SCENARIO_EPOCH
            .wall_time_at(InstantNs::ZERO)
            .to_string(),
        "2026-01-01T00:00:00.000000000Z"
    );

    let host = sim.add_host(HostConfig::new(1024)).unwrap();
    let milestones = Arc::new(Mutex::new(Vec::<(u64, InstantNs)>::new()));

    // Schedule wakeups across 48 simulated hours (172,800 seconds).
    for hours in [12u64, 24, 48] {
        let ctx = host.clone();
        let log = Arc::clone(&milestones);
        host.spawn(async move {
            ctx.clock().sleep(DurationNs::from_hours(hours)).await;
            log.lock().unwrap().push((hours, ctx.clock().now()));
        })
        .unwrap();
    }

    // Exercise timeout expiration (at 36h) and timeout success (at 6h).
    let timeout_results = Arc::new(Mutex::new(Vec::new()));
    {
        let ctx = host.clone();
        let out = Arc::clone(&timeout_results);
        host.spawn(async move {
            let ok_res = ctx
                .clock()
                .timeout(DurationNs::from_hours(10), async {
                    ctx.clock().sleep(DurationNs::from_hours(6)).await;
                    "fast"
                })
                .await;
            assert_eq!(ok_res, Ok("fast"));
            out.lock().unwrap().push(("fast", ctx.clock().now()));

            let err_res = ctx
                .clock()
                .timeout(DurationNs::from_hours(30), async {
                    ctx.clock().sleep(DurationNs::from_hours(100)).await;
                    "slow"
                })
                .await;
            assert_eq!(
                err_res,
                Err(TimeoutError::new(InstantNs::from_nanos(
                    DurationNs::from_hours(36).as_nanos()
                )))
            );
            out.lock().unwrap().push(("timed_out", ctx.clock().now()));
        })
        .unwrap();
    }

    let steps = sim.run_until_idle().unwrap();
    assert!(
        steps < 50,
        "jumping across 48 simulated hours should execute only real events, ran {steps} steps"
    );
    assert_eq!(
        sim.now(),
        InstantNs::from_nanos(DurationNs::from_hours(48).as_nanos())
    );
    assert_eq!(
        sim.display_wall_time().unwrap().to_string(),
        "2026-01-03T00:00:00.000000000Z"
    );

    assert_eq!(
        *milestones.lock().unwrap(),
        vec![
            (
                12,
                InstantNs::from_nanos(DurationNs::from_hours(12).as_nanos())
            ),
            (
                24,
                InstantNs::from_nanos(DurationNs::from_hours(24).as_nanos())
            ),
            (
                48,
                InstantNs::from_nanos(DurationNs::from_hours(48).as_nanos())
            ),
        ]
    );
    assert_eq!(
        *timeout_results.lock().unwrap(),
        vec![
            (
                "fast",
                InstantNs::from_nanos(DurationNs::from_hours(6).as_nanos())
            ),
            (
                "timed_out",
                InstantNs::from_nanos(DurationNs::from_hours(36).as_nanos())
            ),
        ]
    );

    // Backwards time advance is rejected cleanly.
    let err = sim
        .run_until(InstantNs::from_nanos(1))
        .expect_err("backwards run_until must fail");
    assert!(matches!(err, SimError::TimeMovedBackwards { .. }));

    // Custom epoch and disabled epoch configurations.
    let custom_epoch = WallClockEpoch::from_unix_secs(InstantNs::ZERO, 1_797_984_000);
    let sim_custom = Simulator::new(SimConfig::new(1).with_wall_clock_epoch(custom_epoch));
    assert_eq!(
        sim_custom.display_wall_time().unwrap().to_string(),
        "2026-12-23T00:00:00.000000000Z"
    );
    let sim_none = Simulator::new(SimConfig::new(1).without_wall_clock_epoch());
    assert_eq!(sim_none.display_wall_time(), None);
}

#[test]
fn max_steps_guard_catches_zero_delay_busy_loop() {
    struct YieldLoop;
    impl Future for YieldLoop {
        type Output = ();
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }

    let mut sim = Simulator::new(SimConfig::new(5).with_max_steps(25));
    sim.spawn_scenario(YieldLoop).unwrap();
    let err = sim.run_until_idle().unwrap_err();
    assert_eq!(err, SimError::StepLimitExceeded { limit: 25 });
    assert_eq!(sim.total_steps(), 25);
}

// ---------------------------------------------------------------------------
// 4. Per-host ChaCha20 RNG isolation across hosts, subsystems, and driver
// ---------------------------------------------------------------------------

#[test]
fn chacha20_rng_streams_are_isolated_across_hosts_subsystems_and_scenario_driver() {
    let mut sim1 = Simulator::with_seed(99);
    let a1 = sim1.add_host(HostConfig::new(1024)).unwrap();
    let b1 = sim1.add_host(HostConfig::new(1024)).unwrap();
    let _c1 = sim1.add_host(HostConfig::new(1024)).unwrap();

    let mut b1_disc = b1.substream("discovery");
    let mut b1_crypto = b1.crypto_stream("identity");
    let mut a1_retry = a1.substream("retry");
    let mut a1_via_sim = sim1.host_rng(a1.host_id(), "retry").unwrap();

    let expected_b_disc: Vec<u64> = (0..16).map(|_| b1_disc.next_u64()).collect();
    let expected_b_crypto: Vec<u64> = (0..16).map(|_| b1_crypto.next_u64()).collect();
    let expected_a_retry: Vec<u64> = (0..16).map(|_| a1_retry.next_u64()).collect();
    let expected_a_via_sim: Vec<u64> = (0..16).map(|_| a1_via_sim.next_u64()).collect();
    assert_eq!(expected_a_retry, expected_a_via_sim);

    // Same tag on protocol vs crypto streams must be domain-separated.
    assert_ne!(
        b1.substream("same-tag").next_u64(),
        b1.crypto_stream("same-tag").next_u64()
    );

    // Second run with the same seed performs heavy extra draws in the scenario
    // driver, in Host A's sibling subsystem, and in Host C.
    let mut sim2 = Simulator::with_seed(99);
    let a2 = sim2.add_host(HostConfig::new(1024)).unwrap();
    let b2 = sim2.add_host(HostConfig::new(1024)).unwrap();
    let c2 = sim2.add_host(HostConfig::new(1024)).unwrap();

    let mut driver_stream = sim2.scenario_rng().substream("fault-injector");
    let mut a2_other = a2.substream("placement");
    let mut c2_stream = c2.substream("discovery");
    for _ in 0..10_000 {
        let _ = driver_stream.next_u64();
        let _ = a2_other.next_u64();
        let _ = c2_stream.next_u64();
    }

    let mut b2_disc = b2.substream("discovery");
    let mut b2_crypto = b2.crypto_stream("identity");
    let mut a2_retry = a2.substream("retry");
    let actual_b_disc: Vec<u64> = (0..16).map(|_| b2_disc.next_u64()).collect();
    let actual_b_crypto: Vec<u64> = (0..16).map(|_| b2_crypto.next_u64()).collect();
    let actual_a_retry: Vec<u64> = (0..16).map(|_| a2_retry.next_u64()).collect();

    assert_eq!(actual_b_disc, expected_b_disc);
    assert_eq!(actual_b_crypto, expected_b_crypto);
    assert_eq!(actual_a_retry, expected_a_retry);

    // Restart keeps stable host RNG identical while boot_rng advances per boot.
    let boot0_word = a2.boot_rng_source().substream("ephemeral").next_u64();
    let a2_rebooted = sim2.graceful_restart_host(a2.host_id()).unwrap();
    assert_eq!(
        a2_rebooted.substream("retry").next_u64(),
        expected_a_retry[0]
    );
    assert_ne!(
        a2_rebooted
            .boot_rng_source()
            .substream("ephemeral")
            .next_u64(),
        boot0_word
    );
}

// ---------------------------------------------------------------------------
// 5. Synchronous task-group cancellation on crash (zero ghost wakeups)
// ---------------------------------------------------------------------------

struct TrackedPendingFuture {
    polls: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
    captured_waker: Arc<Mutex<Option<Waker>>>,
}

impl Future for TrackedPendingFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        *self.captured_waker.lock().unwrap() = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for TrackedPendingFuture {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

#[test]
fn abrupt_crash_synchronously_cancels_task_group_and_prevents_ghost_wakeups() {
    let mut sim = Simulator::with_seed(17);
    let host_a = sim.add_host(HostConfig::new(4096)).unwrap();
    let host_b = sim.add_host(HostConfig::new(4096)).unwrap();
    let id_a = host_a.host_id();

    let shared_sem = Arc::new(Semaphore::new(1));
    let a_polls = Arc::new(AtomicUsize::new(0));
    let a_dropped = Arc::new(AtomicBool::new(false));
    let leaked_waker = Arc::new(Mutex::new(None::<Waker>));
    let a_timer_woke = Arc::new(AtomicUsize::new(0));
    let b_acquired = Arc::new(AtomicBool::new(false));

    // Task 1 on Host A: acquires the sole semaphore permit and blocks forever
    // on a tracked future that leaks its Waker externally.
    {
        let sem = Arc::clone(&shared_sem);
        let polls = Arc::clone(&a_polls);
        let dropped = Arc::clone(&a_dropped);
        let waker_slot = Arc::clone(&leaked_waker);
        host_a
            .spawn(async move {
                let _permit = sem.acquire().await.unwrap();
                TrackedPendingFuture {
                    polls,
                    dropped,
                    captured_waker: waker_slot,
                }
                .await;
            })
            .unwrap();
    }

    // Tasks 2..4 on Host A: register pending timers at 10ms, 1s, and 1h.
    for delay in [
        DurationNs::from_millis(10),
        DurationNs::from_secs(1),
        DurationNs::from_hours(1),
    ] {
        let ctx = host_a.clone();
        let woke = Arc::clone(&a_timer_woke);
        host_a
            .spawn(async move {
                ctx.clock().sleep(delay).await;
                woke.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
    }

    // Task on Host B: waits to acquire the semaphore permit held by Host A.
    {
        let sem = Arc::clone(&shared_sem);
        let acquired = Arc::clone(&b_acquired);
        host_b
            .spawn(async move {
                let _permit = sem.acquire().await.unwrap();
                acquired.store(true, Ordering::SeqCst);
            })
            .unwrap();
    }

    // Run at t = 0 until all tasks are parked.
    sim.run_until_stalled().unwrap();
    assert_eq!(sim.host_active_tasks(id_a).unwrap(), 4);
    assert_eq!(sim.host_pending_timers(id_a).unwrap(), 3);
    assert_eq!(a_polls.load(Ordering::SeqCst), 1);
    assert!(!a_dropped.load(Ordering::SeqCst));
    assert!(!b_acquired.load(Ordering::SeqCst));
    assert!(leaked_waker.lock().unwrap().is_some());

    // Keep an out-of-band SimSleep handle from Host A's pre-crash clock.
    let old_clock = host_a.clock().clone();
    let mut stray_sleep = old_clock.sleep(DurationNs::from_millis(5));
    {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert_eq!(stray_sleep.as_mut().poll(&mut cx), Poll::Pending);
    }
    assert_eq!(sim.host_pending_timers(id_a).unwrap(), 4);

    // Crash Host A synchronously at t = 0.
    sim.crash_host(id_a).unwrap();

    // Synchronous cleanup guarantees before ANY subsequent executor step:
    assert_eq!(sim.host_state(id_a).unwrap(), HostState::Stopped);
    assert!(!sim.host_is_reachable(id_a).unwrap());
    assert!(a_dropped.load(Ordering::SeqCst));
    assert!(host_a.cancellation_token().is_cancelled());
    assert_eq!(sim.host_active_tasks(id_a).unwrap(), 0);
    assert_eq!(sim.host_pending_timers(id_a).unwrap(), 0);
    assert_eq!(host_a.spawn(async {}).unwrap_err(), SpawnError::Closed);

    // Host B was handed the released semaphore permit synchronously during
    // Host A's TaskGroup drop; polling Host B completes it immediately.
    sim.run_until_stalled().unwrap();
    assert!(b_acquired.load(Ordering::SeqCst));

    let events_after_crash_idx = sim.trace_events().len();

    // Firing the leaked pre-crash Waker must produce ZERO queued events and ZERO polls.
    let pending_before = sim.pending_events();
    leaked_waker.lock().unwrap().take().unwrap().wake();
    assert_eq!(sim.pending_events(), pending_before);

    // Advance well past every previously registered timer (2 simulated hours).
    sim.run_for(DurationNs::from_hours(2)).unwrap();

    assert_eq!(a_polls.load(Ordering::SeqCst), 1);
    assert_eq!(a_timer_woke.load(Ordering::SeqCst), 0);

    // Polling the stray pre-crash sleep even after its deadline passed must NOT
    // resolve or schedule any timer.
    {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert_eq!(stray_sleep.as_mut().poll(&mut cx), Poll::Pending);
    }
    assert_eq!(sim.host_pending_timers(id_a).unwrap(), 0);

    // Zero post-crash trace events for Host A.
    let post_crash_events = &sim.trace_events()[events_after_crash_idx..];
    assert!(
        post_crash_events.iter().all(|ev| ev.host_id != Some(id_a)),
        "expected zero ghost trace events for crashed host {id_a}, saw: {post_crash_events:?}"
    );
}

// ---------------------------------------------------------------------------
// 6. Durable vs. volatile crash semantics: abrupt crash vs. graceful restart
// ---------------------------------------------------------------------------

#[test]
fn abrupt_crash_discards_volatile_state_while_graceful_restart_flushes_it() {
    let mut sim = Simulator::with_seed(24);
    let host = sim.add_host(HostConfig::new(8192)).unwrap();
    let host_id = host.host_id();
    let ns = MetadataNamespace::from_static("host.records");

    let (cid_a, bytes_a) = make_object(b"durable-pinned-edition-root");
    let (cid_d, bytes_d) = make_object(b"durable-unpinned-shard-leaf");
    let (cid_b, bytes_b) = make_object(b"volatile-unflushed-object");

    // Step 1: Write A (pinned) and D (unpinned) + metadata k1="v1", then flush.
    {
        let store = host.store().clone();
        let ns = ns.clone();
        let cid_a = cid_a.clone();
        let bytes_a = Arc::clone(&bytes_a);
        let cid_d = cid_d.clone();
        let bytes_d = Arc::clone(&bytes_d);
        sim.block_on(async move {
            store.put_object(&cid_a, bytes_a).await.unwrap();
            store.put_object(&cid_d, bytes_d).await.unwrap();
            store.pin_object(&cid_a).await.unwrap();
            store
                .put_metadata(&ns, b"k1", Arc::from(b"v1".as_slice()))
                .await
                .unwrap();
            store.flush().await.unwrap();
        })
        .unwrap();
    }

    let flushed_usage = host.store().usage_snapshot();
    assert!(!flushed_usage.has_unflushed_changes);
    assert_eq!(flushed_usage.volatile_bytes(), 0);
    assert_eq!(
        flushed_usage.durable_object_bytes,
        (bytes_a.len() + bytes_d.len()) as u64
    );
    assert_eq!(
        flushed_usage.durable_metadata_bytes,
        metadata_entry_bytes(&ns, b"k1", b"v1").unwrap() + pin_record_bytes(&cid_a)
    );

    // Step 2: Mutate WITHOUT flushing: put B, pin B, unpin A, delete D,
    // overwrite k1="v2", insert k2="volatile".
    {
        let store = host.store().clone();
        let ns = ns.clone();
        let cid_a = cid_a.clone();
        let cid_b = cid_b.clone();
        let bytes_b = Arc::clone(&bytes_b);
        let cid_d = cid_d.clone();
        sim.block_on(async move {
            store.put_object(&cid_b, bytes_b).await.unwrap();
            store.pin_object(&cid_b).await.unwrap();
            store.unpin_object(&cid_a).await.unwrap();
            store.delete_object(&cid_d).await.unwrap();
            store
                .put_metadata(&ns, b"k1", Arc::from(b"v2".as_slice()))
                .await
                .unwrap();
            store
                .put_metadata(&ns, b"k2", Arc::from(b"volatile".as_slice()))
                .await
                .unwrap();
            assert!(store.is_object_durable(&cid_a).await.unwrap());
            assert!(!store.is_object_durable(&cid_b).await.unwrap());
            assert!(!store.is_object_durable(&cid_d).await.unwrap());
        })
        .unwrap();
    }

    let dirty_usage = host.store().usage_snapshot();
    assert!(dirty_usage.has_unflushed_changes);
    assert_eq!(dirty_usage.volatile_object_bytes, bytes_b.len() as u64);
    assert!(dirty_usage.volatile_metadata_bytes > 0);
    assert_eq!(dirty_usage.durable_bytes(), flushed_usage.durable_bytes());

    // Step 3: Abrupt crash + downtime + restart -> ALL volatile mutations lost!
    sim.crash_host(host_id).unwrap();
    sim.run_for(DurationNs::from_secs(60)).unwrap();
    let recovered = sim.restart_host(host_id).unwrap();
    assert_eq!(recovered.boot_generation(), 1);

    {
        let store = recovered.store().clone();
        let ns = ns.clone();
        let cid_a = cid_a.clone();
        let bytes_a = Arc::clone(&bytes_a);
        let cid_d = cid_d.clone();
        let bytes_d = Arc::clone(&bytes_d);
        let cid_b = cid_b.clone();
        sim.block_on(async move {
            assert_eq!(store.get_object(&cid_a).await.unwrap(), bytes_a);
            assert!(store.is_pinned(&cid_a).await.unwrap());
            assert_eq!(store.get_object(&cid_d).await.unwrap(), bytes_d);
            assert_eq!(
                store.get_object(&cid_b).await.unwrap_err(),
                LocalStoreError::UnavailableLocally
            );
            assert!(!store.is_pinned(&cid_b).await.unwrap());
            assert_eq!(
                store.get_metadata(&ns, b"k1").await.unwrap().as_deref(),
                Some(b"v1".as_slice())
            );
            assert_eq!(store.get_metadata(&ns, b"k2").await.unwrap(), None);
        })
        .unwrap();
    }
    assert_eq!(recovered.store().usage_snapshot(), flushed_usage);

    // Step 4: Apply volatile mutations again and perform a GRACEFUL RESTART ->
    // all mutations are flushed and survive!
    {
        let store = recovered.store().clone();
        let ns = ns.clone();
        let cid_b = cid_b.clone();
        let bytes_b = Arc::clone(&bytes_b);
        let cid_d = cid_d.clone();
        sim.block_on(async move {
            store.put_object(&cid_b, bytes_b).await.unwrap();
            store.pin_object(&cid_b).await.unwrap();
            store.delete_object(&cid_d).await.unwrap();
            store
                .put_metadata(&ns, b"k1", Arc::from(b"v3-graceful".as_slice()))
                .await
                .unwrap();
        })
        .unwrap();
    }
    assert!(recovered.store().usage_snapshot().has_unflushed_changes);

    let after_graceful = sim.graceful_restart_host(host_id).unwrap();
    assert_eq!(after_graceful.boot_generation(), 2);
    assert!(
        !after_graceful
            .store()
            .usage_snapshot()
            .has_unflushed_changes
    );
    assert_eq!(after_graceful.store().usage_snapshot().volatile_bytes(), 0);

    {
        let store = after_graceful.store().clone();
        let ns = ns.clone();
        let cid_a = cid_a.clone();
        let cid_b = cid_b.clone();
        let bytes_b = Arc::clone(&bytes_b);
        let cid_d = cid_d.clone();
        sim.block_on(async move {
            assert!(store.contains_object(&cid_a).await.unwrap());
            assert_eq!(store.get_object(&cid_b).await.unwrap(), bytes_b);
            assert!(store.is_pinned(&cid_b).await.unwrap());
            assert_eq!(
                store.get_object(&cid_d).await.unwrap_err(),
                LocalStoreError::UnavailableLocally
            );
            assert_eq!(
                store.get_metadata(&ns, b"k1").await.unwrap().as_deref(),
                Some(b"v3-graceful".as_slice())
            );
        })
        .unwrap();
    }

    // Step 5: Graceful stop surfaces injected flush I/O fault while still
    // stopping tasks cleanly.
    after_graceful
        .store()
        .inject_next_io_error("simulated disk full during fsync");
    let flush_err = sim.graceful_stop_host(host_id).unwrap_err();
    assert!(matches!(flush_err, SimError::Store(LocalStoreError::Io(_))));
    assert_eq!(sim.host_state(host_id).unwrap(), HostState::Stopped);
}

// ---------------------------------------------------------------------------
// 7. Budget accounting, pin protection, CID verification & corruption hooks
// ---------------------------------------------------------------------------

#[test]
fn sim_local_store_enforces_exact_budgets_pin_protection_and_cid_verification() {
    let (cid_1, bytes_1) = make_object(b"0123456789"); // 10 bytes
    let (cid_2, bytes_2) = make_object(b"abcdefghij"); // 10 bytes
    let ns = MetadataNamespace::from_static("pins.meta");
    let meta_bytes = metadata_entry_bytes(&ns, b"m", b"val").unwrap();
    let pin_bytes = pin_record_bytes(&cid_1);
    let exact_budget = 10 + meta_bytes + pin_bytes;

    let mut sim = Simulator::with_seed(33);
    let host = sim.add_host(HostConfig::new(exact_budget)).unwrap();
    let store = host.store().clone();

    // Unpolled put_object future is lazy and does not mutate the store.
    let lazy_fut = store.put_object(&cid_1, Arc::clone(&bytes_1));
    drop(lazy_fut);
    assert_eq!(store.usage_snapshot().live_bytes(), 0);

    // Mismatched bytes are rejected before mutating state.
    {
        let store = store.clone();
        let cid_1 = cid_1.clone();
        let bytes_2 = Arc::clone(&bytes_2);
        sim.block_on(async move {
            let err = store.put_object(&cid_1, bytes_2).await.unwrap_err();
            assert!(err.is_corrupt_local_data());
        })
        .unwrap();
    }

    // Fill store to the exact byte ceiling across object + metadata + pin.
    {
        let store = store.clone();
        let ns = ns.clone();
        let cid_1 = cid_1.clone();
        let bytes_1 = Arc::clone(&bytes_1);
        let cid_2 = cid_2.clone();
        let bytes_2 = Arc::clone(&bytes_2);
        sim.block_on(async move {
            store.put_object(&cid_1, bytes_1).await.unwrap();
            store.pin_object(&cid_1).await.unwrap();
            store
                .put_metadata(&ns, b"m", Arc::from(b"val".as_slice()))
                .await
                .unwrap();

            // Even 1 extra byte over budget fails cleanly without mutating state.
            let cap_err = store.put_object(&cid_2, bytes_2).await.unwrap_err();
            assert!(cap_err.is_capacity_exceeded());
            assert!(!store.contains_object(&cid_2).await.unwrap());

            // Deleting a pinned object is forbidden (pinned_eviction_count == 0).
            let pin_err = store.delete_object(&cid_1).await.unwrap_err();
            assert_eq!(pin_err, LocalStoreError::Pinned(cid_1.clone()));

            store.flush().await.unwrap();
        })
        .unwrap();
    }

    let usage = store.usage_snapshot();
    assert_eq!(usage.durable_bytes(), exact_budget);
    assert_eq!(usage.available_bytes(), 0);
    assert!(usage.is_within_budget());

    // Eviction planner refuses to evict pinned cid_1.
    let evict_err = store
        .plan_eviction([EvictionCandidate::new(cid_1.clone(), 10)], 1)
        .unwrap_err();
    assert!(evict_err.is_capacity_exceeded());

    // Shrinking budget below durable usage fails cleanly.
    assert!(
        store
            .set_budget(exact_budget - 1)
            .unwrap_err()
            .is_capacity_exceeded()
    );
    store.set_budget(exact_budget + 100).unwrap();

    // Corruption persists across crash until repaired and flushed.
    assert!(store.corrupt_stored_object(&cid_1));
    sim.crash_and_restart_host(host.host_id()).unwrap();
    {
        let store = store.clone();
        let cid_1 = cid_1.clone();
        let bytes_1 = Arc::clone(&bytes_1);
        sim.block_on(async move {
            assert!(
                store
                    .get_object(&cid_1)
                    .await
                    .unwrap_err()
                    .is_corrupt_local_data()
            );
            // Repair pinned corrupt object via verified put_object + flush.
            store
                .put_object(&cid_1, Arc::clone(&bytes_1))
                .await
                .unwrap();
            store.flush().await.unwrap();
            assert_eq!(store.get_object(&cid_1).await.unwrap(), bytes_1);
        })
        .unwrap();
    }
}

// ---------------------------------------------------------------------------
// 8. Laptop sleep/wake freezes tasks & timers while keeping memory & storage
// ---------------------------------------------------------------------------

#[test]
fn laptop_sleep_freezes_tasks_and_timers_and_preserves_volatile_storage_across_wake() {
    let mut sim = Simulator::with_seed(55);
    let laptop = sim
        .add_host(HostConfig::new(4096).with_name("laptop"))
        .unwrap();
    let peer = sim
        .add_host(HostConfig::new(4096).with_name("peer"))
        .unwrap();
    let laptop_id = laptop.host_id();

    let (tx, mut rx) = bounded_channel::<u64>(4);
    let events = Arc::new(Mutex::new(Vec::<(&'static str, InstantNs)>::new()));
    let (volatile_cid, volatile_bytes) = make_object(b"unsaved-laptop-draft");

    // Store an UNFLUSHED object on the laptop before sleep.
    {
        let store = laptop.store().clone();
        let cid = volatile_cid.clone();
        let bytes = Arc::clone(&volatile_bytes);
        sim.block_on(async move {
            store.put_object(&cid, bytes).await.unwrap();
        })
        .unwrap();
    }
    assert!(laptop.store().usage_snapshot().has_unflushed_changes);

    // Task 1: timer expiring at t = 5s (during sleep 2s..100s).
    {
        let ctx = laptop.clone();
        let log = Arc::clone(&events);
        laptop
            .spawn(async move {
                ctx.clock().sleep(DurationNs::from_secs(5)).await;
                log.lock()
                    .unwrap()
                    .push(("expired_timer", ctx.clock().now()));
            })
            .unwrap();
    }
    // Task 2: timer expiring at t = 200s (after wake).
    {
        let ctx = laptop.clone();
        let log = Arc::clone(&events);
        laptop
            .spawn(async move {
                ctx.clock().sleep(DurationNs::from_secs(200)).await;
                log.lock()
                    .unwrap()
                    .push(("future_timer", ctx.clock().now()));
            })
            .unwrap();
    }
    // Task 3: awaits channel message sent by peer at t = 10s (during sleep).
    {
        let ctx = laptop.clone();
        let log = Arc::clone(&events);
        laptop
            .spawn(async move {
                let val = rx.recv().await.unwrap();
                assert_eq!(val, 777);
                log.lock().unwrap().push(("channel_msg", ctx.clock().now()));
            })
            .unwrap();
    }

    // Peer sends message at t = 10s.
    {
        let ctx = peer.clone();
        peer.spawn(async move {
            ctx.clock().sleep(DurationNs::from_secs(10)).await;
            tx.send(777).await.unwrap();
        })
        .unwrap();
    }

    // Run to t = 2s, then put laptop to sleep.
    sim.run_until(InstantNs::from_nanos(DurationNs::from_secs(2).as_nanos()))
        .unwrap();
    sim.sleep_host(laptop_id).unwrap();
    assert_eq!(sim.host_state(laptop_id).unwrap(), HostState::Sleeping);
    assert!(!sim.host_is_reachable(laptop_id).unwrap());
    assert!(!sim.host_accepts_inbound(laptop_id).unwrap());
    assert_eq!(sim.host_active_tasks(laptop_id).unwrap(), 3);
    assert_eq!(sim.host_pending_timers(laptop_id).unwrap(), 2);

    let trace_at_sleep = sim.trace_events().len();

    // Advance to t = 100s while laptop sleeps: peer sends at 10s, 5s timer passes,
    // yet ZERO laptop tasks execute and ZERO laptop trace events occur!
    sim.run_until(InstantNs::from_nanos(DurationNs::from_secs(100).as_nanos()))
        .unwrap();
    assert!(events.lock().unwrap().is_empty());
    assert!(
        sim.trace_events()[trace_at_sleep..]
            .iter()
            .all(|ev| ev.host_id != Some(laptop_id))
    );

    // If no other events remain while laptop is still sleeping, run_until_idle
    // must NOT spuriously jump virtual time for the sleeping host's parked timers.
    sim.run_until_idle().unwrap();
    assert_eq!(
        sim.now(),
        InstantNs::from_nanos(DurationNs::from_secs(100).as_nanos())
    );

    // Wake laptop at t = 100s.
    sim.wake_host(laptop_id).unwrap();
    assert_eq!(sim.host_state(laptop_id).unwrap(), HostState::Running);
    assert!(sim.host_is_reachable(laptop_id).unwrap());

    // Run only at t = 100s: expired 5s timer and 10s channel message both run now,
    // while the 200s timer remains pending!
    sim.run_until_stalled().unwrap();
    let t100 = InstantNs::from_nanos(DurationNs::from_secs(100).as_nanos());
    assert_eq!(
        *events.lock().unwrap(),
        vec![("expired_timer", t100), ("channel_msg", t100)]
    );

    // Unflushed volatile storage survived laptop sleep/wake intact!
    {
        let store = laptop.store().clone();
        let cid = volatile_cid.clone();
        let expected = Arc::clone(&volatile_bytes);
        sim.block_on(async move {
            assert_eq!(store.get_object(&cid).await.unwrap(), expected);
        })
        .unwrap();
    }

    // Run remaining future timer to t = 200s.
    sim.run_until_idle().unwrap();
    let t200 = InstantNs::from_nanos(DurationNs::from_secs(200).as_nanos());
    assert_eq!(sim.now(), t200);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            ("expired_timer", t100),
            ("channel_msg", t100),
            ("future_timer", t200)
        ]
    );

    // Crashing a sleeping host cancels parked timers and discards volatile data.
    {
        let ctx = laptop.clone();
        laptop
            .spawn(async move {
                ctx.clock().sleep(DurationNs::from_secs(50)).await;
            })
            .unwrap();
    }
    sim.run_until_stalled().unwrap();
    sim.sleep_host(laptop_id).unwrap();
    sim.crash_host(laptop_id).unwrap();
    assert_eq!(sim.host_active_tasks(laptop_id).unwrap(), 0);
    assert_eq!(sim.host_pending_timers(laptop_id).unwrap(), 0);
    assert_eq!(laptop.store().usage_snapshot().live_bytes(), 0);
}

// ---------------------------------------------------------------------------
// 9. Permanent departure destroys host, tasks, and storage forever
// ---------------------------------------------------------------------------

#[test]
fn permanent_departure_destroys_host_tasks_and_storage_forever() {
    let mut sim = Simulator::with_seed(88);
    let oak = sim.add_host(HostConfig::new(4096)).unwrap();
    let oak_id = oak.host_id();
    let lingering_store = oak.store().clone();

    let (cid, bytes) = make_object(b"archived-edition");
    let ns = MetadataNamespace::from_static("catalog");

    {
        let store = oak.store().clone();
        let cid = cid.clone();
        let bytes = Arc::clone(&bytes);
        let ns = ns.clone();
        sim.block_on(async move {
            store.put_object(&cid, bytes).await.unwrap();
            store.pin_object(&cid).await.unwrap();
            store
                .put_metadata(&ns, b"root", Arc::from(b"r1".as_slice()))
                .await
                .unwrap();
            store.flush().await.unwrap();
        })
        .unwrap();
    }

    let timer_fired = Arc::new(AtomicBool::new(false));
    {
        let ctx = oak.clone();
        let flag = Arc::clone(&timer_fired);
        oak.spawn(async move {
            ctx.clock().sleep(DurationNs::from_secs(30)).await;
            flag.store(true, Ordering::SeqCst);
        })
        .unwrap();
    }
    sim.run_until_stalled().unwrap();
    assert_eq!(sim.host_active_tasks(oak_id).unwrap(), 1);
    assert_eq!(sim.host_pending_timers(oak_id).unwrap(), 1);

    sim.depart_host(oak_id).unwrap();

    assert_eq!(sim.host_state(oak_id).unwrap(), HostState::Departed);
    assert!(!sim.host_is_reachable(oak_id).unwrap());
    assert!(!sim.host_accepts_inbound(oak_id).unwrap());
    assert_eq!(sim.host_active_tasks(oak_id).unwrap(), 0);
    assert_eq!(sim.host_pending_timers(oak_id).unwrap(), 0);

    // Storage is permanently erased and lingering handles fail cleanly.
    assert!(lingering_store.is_destroyed());
    assert_eq!(lingering_store.usage_snapshot().durable_bytes(), 0);
    assert_eq!(lingering_store.usage_snapshot().live_bytes(), 0);
    assert_eq!(
        sim.host_store(oak_id).unwrap_err(),
        SimError::HostDeparted(oak_id)
    );
    assert_eq!(
        sim.host_context(oak_id).unwrap_err(),
        SimError::HostDeparted(oak_id)
    );
    {
        let store = lingering_store.clone();
        let cid = cid.clone();
        sim.block_on(async move {
            assert!(store.get_object(&cid).await.unwrap_err().is_io());
            assert!(store.flush().await.unwrap_err().is_io());
        })
        .unwrap();
    }

    // All lifecycle transitions on a departed host are rejected.
    assert_eq!(
        sim.restart_host(oak_id).unwrap_err(),
        SimError::HostDeparted(oak_id)
    );
    assert_eq!(
        sim.sleep_host(oak_id).unwrap_err(),
        SimError::HostDeparted(oak_id)
    );
    assert_eq!(
        sim.wake_host(oak_id).unwrap_err(),
        SimError::HostDeparted(oak_id)
    );
    assert_eq!(
        sim.crash_host(oak_id).unwrap_err(),
        SimError::HostDeparted(oak_id)
    );
    assert_eq!(
        sim.graceful_stop_host(oak_id).unwrap_err(),
        SimError::HostDeparted(oak_id)
    );
    assert_eq!(
        sim.graceful_restart_host(oak_id).unwrap_err(),
        SimError::HostDeparted(oak_id)
    );
    assert_eq!(
        sim.depart_host(oak_id).unwrap_err(),
        SimError::HostDeparted(oak_id)
    );

    sim.run_for(DurationNs::from_mins(10)).unwrap();
    assert!(!timer_fired.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------------------
// 10. Scheduler cancellation, host registration validation & 500-host scale check
// ---------------------------------------------------------------------------

#[test]
fn scheduler_callbacks_actions_validation_and_500_host_repeatability() {
    let mut sim = Simulator::with_seed(123);

    // Registration validation: explicit IDs, custom PeerIds, duplicate rejection.
    let custom_peer = PeerId::from_static(b"oak-peer-id");
    let h0 = sim
        .add_host_with_id(
            HostId::new(10),
            HostConfig::new(1024)
                .with_name("oak")
                .with_peer_id(custom_peer.clone())
                .with_reachability(ReachabilityMode::NatRestricted),
        )
        .unwrap();
    assert_eq!(sim.host_id_for_peer(&custom_peer), Some(HostId::new(10)));
    assert_eq!(sim.host_name(HostId::new(10)).unwrap(), Some("oak"));
    assert!(sim.host_is_reachable(HostId::new(10)).unwrap());
    assert!(!sim.host_accepts_inbound(HostId::new(10)).unwrap());
    assert_eq!(
        sim.host_reachability_mode(HostId::new(10)).unwrap(),
        ReachabilityMode::NatRestricted
    );
    assert_eq!(
        sim.add_host_with_id(HostId::new(10), HostConfig::new(1024))
            .unwrap_err(),
        SimError::DuplicateHostId(HostId::new(10))
    );
    assert_eq!(
        sim.add_host(HostConfig::new(1024).with_peer_id(custom_peer.clone()))
            .unwrap_err(),
        SimError::DuplicatePeerId(custom_peer)
    );
    // Rejected add_host must not consume the next sequential HostId (0).
    let next_auto = sim.add_host(HostConfig::new(1024)).unwrap();
    assert_eq!(next_auto.host_id(), HostId::new(0));
    assert_eq!(
        sim.wake_host(h0.host_id()).unwrap_err(),
        SimError::InvalidHostTransition {
            host_id: h0.host_id(),
            from: HostState::Running,
            action: "wake_host",
        }
    );

    // Cancellable callbacks and scenario actions.
    let fired = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let sched = sim.scheduler();
    let f1 = Arc::clone(&fired);
    let cb_cancel = sched.schedule_after(DurationNs::from_millis(10), move || {
        f1.lock().unwrap().push("cancelled_cb");
    });
    let f2 = Arc::clone(&fired);
    let _cb_keep = sched.schedule_after(DurationNs::from_millis(20), move || {
        f2.lock().unwrap().push("kept_cb");
    });
    assert!(sched.cancel_event(cb_cancel));
    assert!(!sched.cancel_event(cb_cancel));

    let f3 = Arc::clone(&fired);
    let act_cancel = sim.schedule_action_after(DurationNs::from_millis(15), move |_| {
        f3.lock().unwrap().push("cancelled_act");
    });
    let f4 = Arc::clone(&fired);
    sim.schedule_action_after(DurationNs::from_millis(25), move |_| {
        f4.lock().unwrap().push("kept_act");
    });
    assert!(sim.cancel_action(act_cancel));

    sim.run_until_idle().unwrap();
    assert_eq!(*fired.lock().unwrap(), vec!["kept_cb", "kept_act"]);

    // block_on reports Stalled when a future never wakes and cleans up the task.
    let tasks_before_stall = sim.active_tasks();
    let stall_err = sim.block_on(core::future::pending::<()>()).unwrap_err();
    assert_eq!(stall_err, SimError::Stalled);
    assert_eq!(sim.active_tasks(), tasks_before_stall);

    // 500-host scale & repeatability check in FingerprintOnly mode.
    fn run_500_hosts(seed: u64) -> (TraceFingerprint, InstantNs) {
        let mut s =
            Simulator::new(SimConfig::new(seed).with_trace_mode(TraceMode::FingerprintOnly));
        for i in 0..500u64 {
            let ctx = s.add_host(HostConfig::new(4096)).unwrap();
            let payload = format!("host-{i}-object").into_bytes();
            let task_ctx = ctx.clone();
            ctx.spawn(async move {
                let mut rng = task_ctx.substream("schedule");
                let delay =
                    rng.gen_duration_ns(DurationNs::from_secs(1), DurationNs::from_hours(6));
                task_ctx.clock().sleep(delay).await;
                let (cid, bytes) = make_object(&payload);
                task_ctx.store().put_object(&cid, bytes).await.unwrap();
                task_ctx.store().flush().await.unwrap();
            })
            .unwrap();
        }
        s.run_until_idle().unwrap();
        (s.trace_fingerprint(), s.now())
    }

    let (fp_a, end_a) = run_500_hosts(2026);
    let (fp_b, end_b) = run_500_hosts(2026);
    let (fp_c, _) = run_500_hosts(2027);
    assert_eq!(fp_a, fp_b);
    assert_eq!(end_a, end_b);
    assert_ne!(fp_a, fp_c);
}

// ---------------------------------------------------------------------------
// 11. Failed graceful shutdown discards dirty state before restart
// ---------------------------------------------------------------------------

#[test]
fn failed_graceful_shutdown_discards_dirty_state_before_restart() {
    let mut sim = Simulator::with_seed(61);
    let host = sim.add_host(HostConfig::new(8192)).unwrap();
    let host_id = host.host_id();
    let ns = MetadataNamespace::from_static("shutdown.records");

    let (cid_durable_pinned, bytes_durable_pinned) = make_object(b"durable-pinned-root");
    let (cid_durable_unpinned, bytes_durable_unpinned) = make_object(b"durable-unpinned-leaf");
    let (cid_dirty, bytes_dirty) = make_object(b"unflushed-dirty-object");

    // Establish a flushed durable baseline with objects, metadata, and pins.
    {
        let store = host.store().clone();
        let ns = ns.clone();
        let cid_a = cid_durable_pinned.clone();
        let bytes_a = Arc::clone(&bytes_durable_pinned);
        let cid_d = cid_durable_unpinned.clone();
        let bytes_d = Arc::clone(&bytes_durable_unpinned);
        sim.block_on(async move {
            store.put_object(&cid_a, bytes_a).await.unwrap();
            store.put_object(&cid_d, bytes_d).await.unwrap();
            store.pin_object(&cid_a).await.unwrap();
            store
                .put_metadata(&ns, b"k1", Arc::from(b"durable-v1".as_slice()))
                .await
                .unwrap();
            store.flush().await.unwrap();
        })
        .unwrap();
    }
    let baseline_usage = host.store().usage_snapshot();
    assert!(!baseline_usage.has_unflushed_changes);

    let apply_dirty_mutations = |sim: &mut Simulator, store: collective_sim::SimLocalStore| {
        let ns = ns.clone();
        let cid_a = cid_durable_pinned.clone();
        let cid_d = cid_durable_unpinned.clone();
        let cid_b = cid_dirty.clone();
        let bytes_b = Arc::clone(&bytes_dirty);
        sim.block_on(async move {
            store.put_object(&cid_b, bytes_b).await.unwrap();
            store.pin_object(&cid_b).await.unwrap();
            store.unpin_object(&cid_a).await.unwrap();
            store.delete_object(&cid_d).await.unwrap();
            store
                .put_metadata(&ns, b"k1", Arc::from(b"dirty-overwrite".as_slice()))
                .await
                .unwrap();
            store
                .put_metadata(&ns, b"k2", Arc::from(b"dirty-insert".as_slice()))
                .await
                .unwrap();
        })
        .unwrap();
    };

    let assert_only_durable_survived =
        |sim: &mut Simulator, store: collective_sim::SimLocalStore| {
            assert_eq!(store.usage_snapshot(), baseline_usage);
            let ns = ns.clone();
            let cid_a = cid_durable_pinned.clone();
            let bytes_a = Arc::clone(&bytes_durable_pinned);
            let cid_d = cid_durable_unpinned.clone();
            let bytes_d = Arc::clone(&bytes_durable_unpinned);
            let cid_b = cid_dirty.clone();
            sim.block_on(async move {
                assert_eq!(store.get_object(&cid_a).await.unwrap(), bytes_a);
                assert!(store.is_pinned(&cid_a).await.unwrap());
                assert_eq!(store.get_object(&cid_d).await.unwrap(), bytes_d);
                assert_eq!(
                    store.get_object(&cid_b).await.unwrap_err(),
                    LocalStoreError::UnavailableLocally
                );
                assert!(!store.is_pinned(&cid_b).await.unwrap());
                assert_eq!(
                    store.get_metadata(&ns, b"k1").await.unwrap().as_deref(),
                    Some(b"durable-v1".as_slice())
                );
                assert_eq!(store.get_metadata(&ns, b"k2").await.unwrap(), None);
            })
            .unwrap();
        };

    // Case 1: graceful_stop_host flush failure followed by restart_host.
    apply_dirty_mutations(&mut sim, host.store().clone());
    assert!(host.store().usage_snapshot().has_unflushed_changes);
    host.store()
        .inject_next_io_error("disk full during graceful_stop_host");
    let stop_err = sim.graceful_stop_host(host_id).unwrap_err();
    assert!(matches!(stop_err, SimError::Store(LocalStoreError::Io(_))));
    assert_eq!(sim.host_state(host_id).unwrap(), HostState::Stopped);
    assert_eq!(host.store().usage_snapshot(), baseline_usage);

    let after_stop_restart = sim.restart_host(host_id).unwrap();
    assert_eq!(after_stop_restart.boot_generation(), 1);
    assert_only_durable_survived(&mut sim, after_stop_restart.store().clone());

    // Case 2: graceful_restart_host flush failure followed by restart_host.
    apply_dirty_mutations(&mut sim, after_stop_restart.store().clone());
    assert!(
        after_stop_restart
            .store()
            .usage_snapshot()
            .has_unflushed_changes
    );
    after_stop_restart
        .store()
        .inject_next_io_error("disk full during graceful_restart_host");
    let restart_err = sim.graceful_restart_host(host_id).unwrap_err();
    assert!(matches!(
        restart_err,
        SimError::Store(LocalStoreError::Io(_))
    ));
    assert_eq!(sim.host_state(host_id).unwrap(), HostState::Stopped);
    assert_eq!(after_stop_restart.store().usage_snapshot(), baseline_usage);

    let after_failed_graceful_restart = sim.restart_host(host_id).unwrap();
    assert_eq!(after_failed_graceful_restart.boot_generation(), 2);
    assert_only_durable_survived(&mut sim, after_failed_graceful_restart.store().clone());
}

// ---------------------------------------------------------------------------
// 12. block_on aborts unfinished tasks on Stalled and StepLimitExceeded
// ---------------------------------------------------------------------------

#[test]
fn block_on_synchronously_aborts_task_on_stalled_and_step_limit_errors() {
    // Part A: Stalled on a tracked pending future with a leaked Waker.
    let mut sim = Simulator::with_seed(71);
    let tasks_before = sim.active_tasks();
    let timers_before = sim.pending_timers();
    let events_before = sim.pending_events();

    let polls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let leaked_waker = Arc::new(Mutex::new(None::<Waker>));
    let err = sim
        .block_on(TrackedPendingFuture {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            captured_waker: Arc::clone(&leaked_waker),
        })
        .unwrap_err();
    assert_eq!(err, SimError::Stalled);
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(sim.active_tasks(), tasks_before);
    assert_eq!(sim.pending_timers(), timers_before);
    assert_eq!(sim.pending_events(), events_before);

    // Waking the leaked Waker after block_on failed must not re-schedule or poll.
    leaked_waker.lock().unwrap().take().unwrap().wake();
    assert_eq!(sim.pending_events(), events_before);
    assert_eq!(sim.run_until_idle().unwrap(), 0);
    assert_eq!(polls.load(Ordering::SeqCst), 1);

    // Part B: Stalled on a channel receiver, a full channel sender, and a Semaphore.
    let (rx_tx, mut rx_only) = bounded_channel::<u64>(1);
    let receiver_resumed = Arc::new(AtomicBool::new(false));
    let receiver_resumed_task = Arc::clone(&receiver_resumed);
    let err = sim
        .block_on(async move {
            if rx_only.recv().await.is_some() {
                receiver_resumed_task.store(true, Ordering::SeqCst);
            }
        })
        .unwrap_err();
    assert_eq!(err, SimError::Stalled);
    assert_eq!(sim.active_tasks(), tasks_before);
    // Dropping the aborted task's receiver closes the channel synchronously so
    // a subsequent send cannot wake or deliver a message to the abandoned task.
    assert!(rx_tx.is_closed());
    assert!(rx_tx.try_send(99).is_err());
    assert_eq!(sim.run_until_idle().unwrap(), 0);
    assert!(!receiver_resumed.load(Ordering::SeqCst));

    let (tx, mut rx) = bounded_channel::<u64>(1);
    tx.try_send(1).unwrap();
    let tx_abandoned = tx.clone();
    let sender_resumed = Arc::new(AtomicBool::new(false));
    let sender_resumed_task = Arc::clone(&sender_resumed);
    let err = sim
        .block_on(async move {
            let _ = tx_abandoned.send(2).await;
            sender_resumed_task.store(true, Ordering::SeqCst);
        })
        .unwrap_err();
    assert_eq!(err, SimError::Stalled);
    assert_eq!(sim.active_tasks(), tasks_before);

    // Draining the channel frees capacity; the abandoned sender must NOT wake or send.
    assert_eq!(rx.try_recv().unwrap(), 1);
    assert_eq!(sim.run_until_idle().unwrap(), 0);
    assert!(rx.try_recv().is_err());
    assert!(!sender_resumed.load(Ordering::SeqCst));

    let sem = Arc::new(Semaphore::new(0));
    let sem_task = Arc::clone(&sem);
    let sem_resumed = Arc::new(AtomicBool::new(false));
    let sem_resumed_task = Arc::clone(&sem_resumed);
    let err = sim
        .block_on(async move {
            let _permit = sem_task.acquire().await.unwrap();
            sem_resumed_task.store(true, Ordering::SeqCst);
        })
        .unwrap_err();
    assert_eq!(err, SimError::Stalled);
    assert_eq!(sim.active_tasks(), tasks_before);

    // Adding a permit must remain available because the waiter was deregistered.
    sem.add_permits(1);
    assert_eq!(sem.available_permits(), 1);
    assert_eq!(sim.run_until_idle().unwrap(), 0);
    assert!(!sem_resumed.load(Ordering::SeqCst));

    // Part C: StepLimitExceeded aborts a busy-looping block_on future synchronously.
    struct TrackedYieldLoop {
        dropped: Arc<AtomicBool>,
    }
    impl Future for TrackedYieldLoop {
        type Output = ();
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
    impl Drop for TrackedYieldLoop {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    let mut sim_loop = Simulator::new(SimConfig::new(72).with_max_steps(20));
    let loop_dropped = Arc::new(AtomicBool::new(false));
    let err = sim_loop
        .block_on(TrackedYieldLoop {
            dropped: Arc::clone(&loop_dropped),
        })
        .unwrap_err();
    assert_eq!(err, SimError::StepLimitExceeded { limit: 20 });
    assert!(loop_dropped.load(Ordering::SeqCst));
    assert_eq!(sim_loop.active_tasks(), 0);
    assert_eq!(sim_loop.pending_timers(), 0);
    assert_eq!(sim_loop.pending_events(), 0);

    // Part D: StepLimitExceeded triggered by another task still aborts block_on's
    // parked future (clearing its pending timer and semaphore waiter).
    let mut sim_bg = Simulator::new(SimConfig::new(73).with_max_steps(15));
    let host = sim_bg.add_host(HostConfig::new(1024)).unwrap();
    let bg_dropped = Arc::new(AtomicBool::new(false));
    host.spawn(TrackedYieldLoop {
        dropped: Arc::clone(&bg_dropped),
    })
    .unwrap();

    let tasks_before_bg = sim_bg.active_tasks();
    let timers_before_bg = sim_bg.pending_timers();
    let bg_sem = Arc::new(Semaphore::new(0));
    let bg_sem_task = Arc::clone(&bg_sem);
    let bg_clock = sim_bg.clock();
    let bg_resumed = Arc::new(AtomicBool::new(false));
    let bg_resumed_task = Arc::clone(&bg_resumed);

    let err = sim_bg
        .block_on(async move {
            let _ = bg_clock
                .timeout(DurationNs::from_secs(60), bg_sem_task.acquire())
                .await;
            bg_resumed_task.store(true, Ordering::SeqCst);
        })
        .unwrap_err();
    assert_eq!(err, SimError::StepLimitExceeded { limit: 15 });
    assert_eq!(sim_bg.active_tasks(), tasks_before_bg);
    assert_eq!(sim_bg.pending_timers(), timers_before_bg);
    bg_sem.add_permits(1);
    assert_eq!(bg_sem.available_permits(), 1);
    assert!(!bg_resumed.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------------------
// 13. plan_eviction releases store lock before consuming candidate iterator
// ---------------------------------------------------------------------------

#[test]
fn plan_eviction_allows_reentrant_lazy_candidate_iterator_over_same_store() {
    let mut sim = Simulator::with_seed(81);
    let host = sim.add_host(HostConfig::new(4096)).unwrap();
    let store = host.store().clone();

    let (cid_pinned, bytes_pinned) = make_object(b"pinned-20-byte-entry"); // 20 bytes
    let (cid_unpinned_1, bytes_unpinned_1) = make_object(b"unpinned-12b"); // 12 bytes
    let (cid_unpinned_2, bytes_unpinned_2) = make_object(b"unpinned-24-byte-payload"); // 24 bytes

    {
        let store = store.clone();
        let cid_pinned = cid_pinned.clone();
        let bytes_pinned = Arc::clone(&bytes_pinned);
        let cid_unpinned_1 = cid_unpinned_1.clone();
        let bytes_unpinned_1 = Arc::clone(&bytes_unpinned_1);
        let cid_unpinned_2 = cid_unpinned_2.clone();
        let bytes_unpinned_2 = Arc::clone(&bytes_unpinned_2);
        sim.block_on(async move {
            store.put_object(&cid_pinned, bytes_pinned).await.unwrap();
            store.pin_object(&cid_pinned).await.unwrap();
            store
                .put_object(&cid_unpinned_1, bytes_unpinned_1)
                .await
                .unwrap();
            store
                .put_object(&cid_unpinned_2, bytes_unpinned_2)
                .await
                .unwrap();
            store.flush().await.unwrap();
        })
        .unwrap();
    }

    // Lazily query object sizes from the same store while plan_eviction
    // consumes the iterator (would deadlock if the store mutex were held).
    let expected_unpinned_order: Vec<(Cid, u64)> = store
        .durable_object_cids()
        .into_iter()
        .filter(|cid| cid != &cid_pinned)
        .map(|cid| {
            let size = store.get_durable_object(&cid).unwrap().len() as u64;
            (cid, size)
        })
        .collect();
    assert_eq!(expected_unpinned_order.len(), 2);

    let lazy_candidates = store.durable_object_cids().into_iter().map(|cid| {
        let size = store
            .get_durable_object(&cid)
            .expect("durable object must exist")
            .len() as u64;
        EvictionCandidate::new(cid, size)
    });
    let plan = store.plan_eviction(lazy_candidates, 1).unwrap();
    assert_eq!(plan.victims, vec![expected_unpinned_order[0].0.clone()]);
    assert_eq!(plan.reclaimed_bytes, expected_unpinned_order[0].1);
    assert!(!plan.victims.contains(&cid_pinned));

    // Requesting all unpinned bytes (36) selects both unpinned victims and skips pinned.
    let lazy_all = store.durable_object_cids().into_iter().map(|cid| {
        let size = store.get_durable_object(&cid).unwrap().len() as u64;
        EvictionCandidate::new(cid, size)
    });
    let full_plan = store.plan_eviction(lazy_all, 36).unwrap();
    assert_eq!(
        full_plan.victims,
        vec![
            expected_unpinned_order[0].0.clone(),
            expected_unpinned_order[1].0.clone()
        ]
    );
    assert_eq!(full_plan.reclaimed_bytes, 36);
    assert!(!full_plan.victims.contains(&cid_pinned));

    // Requesting more than total unpinned bytes fails cleanly without evicting pinned.
    let lazy_too_much = store.durable_object_cids().into_iter().map(|cid| {
        let size = store.get_durable_object(&cid).unwrap().len() as u64;
        EvictionCandidate::new(cid, size)
    });
    assert!(
        store
            .plan_eviction(lazy_too_much, 37)
            .unwrap_err()
            .is_capacity_exceeded()
    );
}

// ---------------------------------------------------------------------------
// 14. SimLocalStore::list_object_cids determinism, crash recovery & parity
// ---------------------------------------------------------------------------

#[test]
fn protected_memory_and_sim_reopen_the_same_canonical_snapshot_at_capacity() {
    use collective_object::{
        CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
    };
    use collective_storage::protection::scripted::{ScriptedEntropy, ScriptedKeyProvider};
    use collective_storage::{MemoryLocalStore, ProtectedMemoryStore};

    let encode = |links: &[Cid], payload: &[u8]| {
        encode_object(
            links,
            payload,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap()
    };
    let leaf = encode(&[], b"\0opaque\xff");
    let root = encode(std::slice::from_ref(leaf.cid()), b"root");
    let ns = MetadataNamespace::from_static("editions");
    let budget = (leaf.raw_bytes().len() + root.raw_bytes().len()) as u64
        + pin_record_bytes(root.cid())
        + metadata_entry_bytes(&ns, b"\xff", b"last").unwrap()
        + metadata_entry_bytes(&ns, b"\0", b"first").unwrap();
    let mut sim = Simulator::with_seed(91);
    let host = sim.add_host(HostConfig::new(budget)).unwrap();
    let plain = Arc::new(MemoryLocalStore::new(budget));
    let provider = Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(91)));
    let protected = ProtectedMemoryStore::new(budget, provider);
    protected.create().unwrap();
    let stores = [host.store_arc(), plain.clone(), protected.store()];

    let (stores, root, leaf, ns, usage) = sim
        .block_on(async move {
            for store in &stores {
                store.pin_object(root.cid()).await.unwrap();
                for object in [&leaf, &root] {
                    store
                        .put_object(object.cid(), Arc::from(object.raw_bytes()))
                        .await
                        .unwrap();
                }
                store
                    .put_metadata(&ns, b"\xff", Arc::from(b"last".as_slice()))
                    .await
                    .unwrap();
                store
                    .put_metadata(&ns, b"\0", Arc::from(b"first".as_slice()))
                    .await
                    .unwrap();
                store.pin_object(root.cid()).await.unwrap();
                store
                    .put_object(root.cid(), Arc::from(root.raw_bytes()))
                    .await
                    .unwrap();
                assert!(
                    store
                        .put_metadata(&ns, b"\xff", Arc::from(b"extra".as_slice()))
                        .await
                        .unwrap_err()
                        .is_capacity_exceeded()
                );
                assert_eq!(
                    store.delete_object(root.cid()).await,
                    Err(LocalStoreError::Pinned(root.cid().clone()))
                );
                store.flush().await.unwrap();
            }
            let usage = stores[0].storage_usage().await.unwrap();
            assert_eq!(usage.durable_bytes(), budget);
            for store in &stores {
                assert_eq!(store.storage_usage().await.unwrap(), usage);
                store.unpin_object(root.cid()).await.unwrap();
                store.delete_object(root.cid()).await.unwrap();
                store.delete_metadata(&ns, b"\0").await.unwrap();
            }
            (stores, root, leaf, ns, usage)
        })
        .unwrap();

    sim.crash_and_restart_host(host.host_id()).unwrap();
    plain.simulate_crash();
    protected.simulate_crash();
    protected.recover().unwrap();
    protected.rotate().unwrap();
    sim.block_on(async move {
        let mut ordered = vec![root.cid().clone(), leaf.cid().clone()];
        ordered.sort();
        for store in stores {
            assert_eq!(store.storage_usage().await.unwrap(), usage);
            assert_eq!(store.list_object_cids().await.unwrap(), ordered);
            assert_eq!(
                store.pinned_cids().await.unwrap(),
                [root.cid().clone()].into()
            );
            for object in [&root, &leaf] {
                assert!(store.is_object_durable(object.cid()).await.unwrap());
                assert_eq!(
                    store.get_object(object.cid()).await.unwrap().as_ref(),
                    object.raw_bytes()
                );
            }
            assert_eq!(
                store.list_metadata_keys(&ns).await.unwrap(),
                vec![Arc::from(b"\0".as_slice()), Arc::from(b"\xff".as_slice())]
            );
            assert_eq!(
                store.get_metadata(&ns, b"\xff").await.unwrap(),
                Some(Arc::from(b"last".as_slice()))
            );
            assert_eq!(
                store.get_metadata(&ns, b"\0").await.unwrap(),
                Some(Arc::from(b"first".as_slice()))
            );
        }
    })
    .unwrap();
}

#[test]
fn sim_local_store_list_object_cids_is_deterministic_crash_consistent_and_matches_memory_store() {
    use collective_storage::MemoryLocalStore;

    let objects: Vec<(Cid, Arc<[u8]>)> = (0u8..10)
        .map(|i| make_object(&[b's', b'i', b'm', b'-', i]))
        .collect();

    let mem = MemoryLocalStore::unlimited();
    let mut sim_fwd = Simulator::with_seed(91);
    let mut sim_rev = Simulator::with_seed(91);
    let host_fwd = sim_fwd.add_host(HostConfig::new(65_536)).unwrap();
    let host_rev = sim_rev.add_host(HostConfig::new(65_536)).unwrap();
    let store_fwd = host_fwd.store().clone();
    let store_rev = host_rev.store().clone();

    {
        let s = store_fwd.clone();
        let objs = objects.clone();
        sim_fwd
            .block_on(async move {
                for (cid, raw) in &objs {
                    s.put_object(cid, Arc::clone(raw)).await.unwrap();
                    mem.put_object(cid, Arc::clone(raw)).await.unwrap();
                }
                s.flush().await.unwrap();
                mem.flush().await.unwrap();
                let sim_cids = s.list_object_cids().await.unwrap();
                let mem_cids = mem.list_object_cids().await.unwrap();
                assert_eq!(sim_cids, mem_cids);
                assert_eq!(sim_cids.len(), 10);
                assert!(sim_cids.windows(2).all(|w| w[0] < w[1]));
            })
            .unwrap();
    }

    let fp_before_list = sim_fwd.trace_fingerprint();
    let listed_fwd = {
        let mut fut = std::pin::pin!(store_fwd.list_object_cids());
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res.unwrap(),
            Poll::Pending => {
                panic!("SimLocalStore::list_object_cids unexpectedly returned Pending")
            }
        }
    };
    // Read-only enumeration must emit zero trace events (preserving Stage 2 fingerprints).
    assert_eq!(sim_fwd.trace_fingerprint(), fp_before_list);

    let listed_rev = {
        let s = store_rev.clone();
        let objs: Vec<_> = objects.iter().rev().cloned().collect();
        sim_rev
            .block_on(async move {
                for (cid, raw) in objs {
                    s.put_object(&cid, raw).await.unwrap();
                }
                s.flush().await.unwrap();
                s.list_object_cids().await.unwrap()
            })
            .unwrap()
    };
    assert_eq!(listed_fwd, listed_rev);

    // Volatile puts/deletes appear in live enumeration and revert cleanly on abrupt crash.
    let (volatile_cid, volatile_raw) = make_object(b"volatile-sim-obj");
    let del_cid = listed_fwd[0].clone();
    {
        let s = store_fwd.clone();
        let vc = volatile_cid.clone();
        let vr = Arc::clone(&volatile_raw);
        let dc = del_cid.clone();
        sim_fwd
            .block_on(async move {
                s.put_object(&vc, vr).await.unwrap();
                s.delete_object(&dc).await.unwrap();
                let live = s.list_object_cids().await.unwrap();
                assert!(live.contains(&vc));
                assert!(!live.contains(&dc));
            })
            .unwrap();
    }
    sim_fwd.crash_and_restart_host(host_fwd.host_id()).unwrap();
    {
        let s = store_fwd.clone();
        let expected = listed_fwd.clone();
        sim_fwd
            .block_on(async move {
                assert_eq!(s.list_object_cids().await.unwrap(), expected);
            })
            .unwrap();
    }

    // Corrupt objects stay enumerable; injected I/O errors and permanent departure fail cleanly.
    let corrupt_cid = listed_fwd[2].clone();
    assert!(store_fwd.corrupt_stored_object(&corrupt_cid));
    {
        let s = store_fwd.clone();
        let cc = corrupt_cid.clone();
        sim_fwd
            .block_on(async move {
                assert!(s.list_object_cids().await.unwrap().contains(&cc));
                s.inject_next_io_error("sim list fault");
                assert_eq!(
                    s.list_object_cids().await.unwrap_err(),
                    LocalStoreError::Io("sim list fault".into())
                );
            })
            .unwrap();
    }
    sim_fwd.depart_host(host_fwd.host_id()).unwrap();
    {
        let s = store_fwd.clone();
        sim_fwd
            .block_on(async move {
                assert!(s.list_object_cids().await.unwrap_err().is_io());
            })
            .unwrap();
    }
}
