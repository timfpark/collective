use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use collective_runtime::{
    AcquireError, BoxFuture, CancellationToken, ChaCha20Rng, ChaCha20RngSource, Clock, ClockExt,
    DeterministicRng, DeterministicRngExt, DurationNs, Either, Either3, Either4, InstantNs,
    ManualClock, NoopAbortHandle, RngSource, Semaphore, SendError, Sender, SpawnError,
    TaskAbortHandle, TaskGroup, TaskJoinError, TaskSpawner, TimeoutError, TryAcquireError,
    TryRecvError, TrySendError, WallClockEpoch, WallTimeNs, bounded_channel, select_biased,
    select_biased_3, select_biased_4, select_biased_all, timeout, timeout_at,
};

// ---------------------------------------------------------------------------
// Minimal deterministic single-threaded test executor & waker helpers
// ---------------------------------------------------------------------------

struct RecordingWake {
    id: usize,
    log: Arc<Mutex<Vec<usize>>>,
}

impl Wake for RecordingWake {
    fn wake(self: Arc<Self>) {
        self.log.lock().unwrap().push(self.id);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.log.lock().unwrap().push(self.id);
    }
}

fn recording_waker(id: usize, log: &Arc<Mutex<Vec<usize>>>) -> Waker {
    Waker::from(Arc::new(RecordingWake {
        id,
        log: Arc::clone(log),
    }))
}

fn noop_waker() -> Waker {
    Waker::noop().clone()
}

fn poll_once<F: Future + Unpin>(fut: &mut F, waker: &Waker) -> Poll<F::Output> {
    let mut cx = Context::from_waker(waker);
    Pin::new(fut).poll(&mut cx)
}

struct ExecTask {
    future: Option<BoxFuture<'static, ()>>,
    queued: bool,
}

struct ExecState {
    next_id: u64,
    tasks: BTreeMap<u64, ExecTask>,
    ready: VecDeque<u64>,
    aborted_ids: Vec<u64>,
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
        if let Some(task) = state.tasks.get_mut(&self.id) {
            if !task.queued {
                task.queued = true;
                state.ready.push_back(self.id);
            }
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
            state.aborted_ids.push(self.id);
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
                aborted_ids: Vec::new(),
            })),
        }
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
                    let mut state = self.state.lock().unwrap();
                    state.tasks.remove(&id);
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

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        let mut future = pin!(future);
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        loop {
            self.run_until_stalled();
            if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
                return out;
            }
            let has_ready = !self.state.lock().unwrap().ready.is_empty();
            assert!(
                has_ready,
                "block_on stalled with no runnable tasks remaining"
            );
        }
    }

    fn aborted_count(&self) -> usize {
        self.state.lock().unwrap().aborted_ids.len()
    }
}

impl TaskSpawner for TestExecutor {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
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

// ---------------------------------------------------------------------------
// 1. Clock, exact integer-nanosecond arithmetic, wall-clock display & timeouts
// ---------------------------------------------------------------------------

#[test]
fn duration_and_instant_exact_arithmetic_and_display() {
    assert_eq!(DurationNs::ZERO.to_string(), "0ns");
    assert_eq!(DurationNs::from_nanos(999).to_string(), "999ns");
    assert_eq!(DurationNs::from_micros(1).to_string(), "1us");
    assert_eq!(DurationNs::from_nanos(1_500).to_string(), "1.5us");
    assert_eq!(DurationNs::from_nanos(1_005).to_string(), "1.005us");
    assert_eq!(DurationNs::from_millis(250).to_string(), "250ms");
    assert_eq!(DurationNs::from_nanos(2_250_000).to_string(), "2.25ms");
    assert_eq!(DurationNs::from_secs(3).to_string(), "3s");
    assert_eq!(
        DurationNs::from_nanos(1_000_000_001).to_string(),
        "1.000000001s"
    );

    assert_eq!(DurationNs::MAX.checked_add(DurationNs::from_nanos(1)), None);
    assert_eq!(
        DurationNs::MAX.saturating_add(DurationNs::from_nanos(1)),
        DurationNs::MAX
    );
    assert_eq!(
        DurationNs::ZERO.checked_sub(DurationNs::from_nanos(1)),
        None
    );
    assert_eq!(
        DurationNs::ZERO.saturating_sub(DurationNs::from_nanos(1)),
        DurationNs::ZERO
    );
    assert_eq!(DurationNs::checked_from_secs(u64::MAX), None);
    assert_eq!(DurationNs::from_secs(u64::MAX), DurationNs::MAX);
    assert_eq!(DurationNs::from_secs(10).checked_div(0), None);
    assert_eq!(
        DurationNs::from_secs(10).checked_div(4),
        Some(DurationNs::from_millis(2_500))
    );

    let std_dur = Duration::from_nanos(123_456_789);
    let dur_ns = DurationNs::try_from(std_dur).unwrap();
    assert_eq!(dur_ns.to_std(), std_dur);
    assert_eq!(DurationNs::try_from_std(Duration::new(u64::MAX, 0)), None);
    assert_eq!(
        DurationNs::saturating_from_std(Duration::new(u64::MAX, 0)),
        DurationNs::MAX
    );

    let t0 = InstantNs::ZERO;
    let t1 = t0.checked_add(DurationNs::from_millis(12_345)).unwrap();
    assert_eq!(t1.to_string(), "T+12.345000000s");
    assert_eq!(
        t1.checked_duration_since(t0),
        Some(DurationNs::from_millis(12_345))
    );
    assert_eq!(t0.checked_duration_since(t1), None);
    assert_eq!(t0.saturating_duration_since(t1), DurationNs::ZERO);
    assert_eq!(InstantNs::MAX.checked_add(DurationNs::from_nanos(1)), None);
    assert_eq!(
        InstantNs::MAX.saturating_add(DurationNs::from_nanos(1)),
        InstantNs::MAX
    );
}

#[test]
fn wall_clock_epoch_display_timestamps() {
    assert_eq!(
        WallTimeNs::UNIX_EPOCH.to_string(),
        "1970-01-01T00:00:00.000000000Z"
    );
    // 2000-02-29T23:59:59.999999999Z (leap day in century divisible by 400)
    let leap_day_secs: u64 = 11_016 * 86_400 + 86_399;
    let leap_wall =
        WallTimeNs::from_unix_nanos((leap_day_secs as u128) * 1_000_000_000 + 999_999_999);
    assert_eq!(leap_wall.to_string(), "2000-02-29T23:59:59.999999999Z");

    // 2026-12-23T00:00:00Z = 1_797_984_000 Unix seconds
    let epoch = WallClockEpoch::from_unix_secs(InstantNs::from_nanos(5_000), 1_797_984_000);
    let clock = ManualClock::with_wall_clock_epoch(epoch);
    let dyn_clock: &dyn Clock = &clock;
    assert_eq!(
        dyn_clock.display_wall_time().unwrap().to_string(),
        "2026-12-23T00:00:00.000000000Z"
    );
    clock.advance(DurationNs::from_secs(90));
    assert_eq!(
        dyn_clock.display_wall_time().unwrap().to_string(),
        "2026-12-23T00:01:30.000000000Z"
    );
    // Backward projection relative to origin_monotonic works cleanly.
    assert_eq!(
        epoch.wall_time_at(InstantNs::from_nanos(4_000)),
        WallTimeNs::from_unix_secs(1_797_984_000).saturating_sub(DurationNs::from_nanos(1_000))
    );
}

#[test]
fn clock_sleep_tie_breaking_timeout_and_drop_cleanup() {
    let clock = ManualClock::new();
    let dyn_clock: Arc<dyn Clock> = Arc::new(clock.clone());
    assert_eq!(dyn_clock.display_wall_time(), None);

    // Same-nanosecond timers wake in strict registration order.
    let wake_log = Arc::new(Mutex::new(Vec::new()));
    let mut s1 = dyn_clock.sleep(DurationNs::from_millis(50));
    let mut s2 = dyn_clock.sleep(DurationNs::from_millis(50));
    let mut s3 = dyn_clock.sleep(DurationNs::from_millis(50));

    assert_eq!(
        poll_once(&mut s1, &recording_waker(1, &wake_log)),
        Poll::Pending
    );
    assert_eq!(
        poll_once(&mut s2, &recording_waker(2, &wake_log)),
        Poll::Pending
    );
    assert_eq!(
        poll_once(&mut s3, &recording_waker(3, &wake_log)),
        Poll::Pending
    );
    assert_eq!(clock.pending_timers(), 3);

    // Dropping a sleep future clears its timer registration immediately.
    drop(s2);
    assert_eq!(clock.pending_timers(), 2);

    assert_eq!(
        clock.advance_to_next_deadline(),
        Some(InstantNs::from_nanos(50_000_000))
    );
    assert_eq!(*wake_log.lock().unwrap(), vec![1, 3]);
    assert_eq!(poll_once(&mut s1, &noop_waker()), Poll::Ready(()));
    assert_eq!(poll_once(&mut s3, &noop_waker()), Poll::Ready(()));

    // Timeout succeeds when inner future finishes before deadline, and returns
    // typed TimeoutError when deadline elapses.
    let (tx, mut rx) = bounded_channel::<u32>(1);
    let mut ok_fut = dyn_clock.timeout(DurationNs::from_millis(10), async move {
        rx.recv().await.unwrap()
    });
    assert_eq!(poll_once(&mut ok_fut, &noop_waker()), Poll::Pending);
    tx.try_send(7).unwrap();
    assert_eq!(poll_once(&mut ok_fut, &noop_waker()), Poll::Ready(Ok(7)));

    // Free function `timeout` anchors its deadline at creation time.
    let start = clock.now();
    let pending_fut = std::future::pending::<u32>();
    let mut exp_fut = pin!(timeout(
        &*dyn_clock,
        DurationNs::from_millis(25),
        pending_fut
    ));
    clock.advance(DurationNs::from_millis(24));
    assert_eq!(
        exp_fut
            .as_mut()
            .poll(&mut Context::from_waker(&noop_waker())),
        Poll::Pending
    );
    clock.advance(DurationNs::from_millis(1));
    assert_eq!(
        exp_fut
            .as_mut()
            .poll(&mut Context::from_waker(&noop_waker())),
        Poll::Ready(Err(TimeoutError::new(
            start.saturating_add(DurationNs::from_millis(25))
        )))
    );

    // When both future and deadline are ready on the same poll, future wins
    // deterministically (biased priority).
    let mut tie_fut = pin!(timeout_at(
        &*dyn_clock,
        clock.now(),
        std::future::ready(99u32),
    ));
    assert_eq!(
        tie_fut
            .as_mut()
            .poll(&mut Context::from_waker(&noop_waker())),
        Poll::Ready(Ok(99))
    );

    // ClockExt also works through a concrete generic C: Clock.
    fn generic_timeout<C: Clock>(c: &C) -> BoxFuture<'_, Result<u32, TimeoutError>> {
        c.timeout(DurationNs::from_millis(5), std::future::ready(12))
    }
    let mut gen_fut = generic_timeout(&clock);
    assert_eq!(poll_once(&mut gen_fut, &noop_waker()), Poll::Ready(Ok(12)));
}

// ---------------------------------------------------------------------------
// 2. Seeded randomness, ChaCha20 sub-stream isolation & CryptoRng interface
// ---------------------------------------------------------------------------

fn draw_with_rand_core_crypto<R: rand_core::RngCore + rand_core::CryptoRng>(
    rng: &mut R,
) -> [u8; 32] {
    let mut key = [0u8; 32];
    rng.fill_bytes(&mut key);
    key
}

#[test]
fn chacha20_substream_isolation_and_repeatability() {
    let source_a = ChaCha20RngSource::new(42);
    let source_b = ChaCha20RngSource::new(42);
    let source_other_seed = ChaCha20RngSource::new(43);

    // Extra draws in subsystem "net" never perturb subsystem "storage", and
    // derivation order does not matter.
    let mut net_a = source_a.substream("net");
    for _ in 0..1_000 {
        let _ = net_a.next_u64();
    }
    let mut storage_a = source_a.substream("storage");

    // Derive in reverse order on source_b without touching "net".
    let mut storage_b = source_b.substream("storage");
    let mut net_b = source_b.substream("net");

    let seq_a: Vec<u64> = (0..16).map(|_| storage_a.next_u64()).collect();
    let seq_b: Vec<u64> = (0..16).map(|_| storage_b.next_u64()).collect();
    assert_eq!(seq_a, seq_b);

    let mut storage_other = source_other_seed.substream("storage");
    let seq_other: Vec<u64> = (0..16).map(|_| storage_other.next_u64()).collect();
    assert_ne!(seq_a, seq_other);

    // Different subsystem tags yield distinct streams.
    let net_seq: Vec<u64> = (0..16).map(|_| net_b.next_u64()).collect();
    assert_ne!(seq_a, net_seq);

    // Direct ChaCha20Rng::derive_substream does not depend on parent draws.
    let mut parent1 = ChaCha20Rng::from_seed_u64(42);
    let parent2 = ChaCha20Rng::from_seed_u64(42);
    for _ in 0..250 {
        let _ = parent1.next_u64();
    }
    let mut child1 = parent1.derive_substream("repair");
    let mut child2 = parent2.derive_substream("repair");
    assert_eq!(child1.fill_array::<64>(), child2.fill_array::<64>());

    // Per-host scoping isolates hosts and prevents concatenation ambiguity.
    let host1 = ChaCha20RngSource::for_host(42, 1);
    let host2 = ChaCha20RngSource::for_host(42, 2);
    assert_ne!(
        host1.substream("gossip").fill_array::<32>(),
        host2.substream("gossip").fill_array::<32>()
    );
    let ambig1 = ChaCha20Rng::for_host_subsystem(42, b"ab", "c").fill_array::<32>();
    let ambig2 = ChaCha20Rng::for_host_subsystem(42, b"a", "bc").fill_array::<32>();
    assert_ne!(ambig1, ambig2);

    // Domain separation between substream() and crypto_stream() with same tag.
    let proto_bytes = source_a.substream("keys").fill_array::<32>();
    let mut crypto_stream = source_a.crypto_stream("keys");
    let crypto_bytes = draw_with_rand_core_crypto(&mut crypto_stream);
    assert_ne!(proto_bytes, crypto_bytes);

    // Concrete ChaCha20Rng also satisfies rand_core::CryptoRng directly.
    let mut direct_crypto = source_b.derive_crypto_chacha("keys");
    assert_eq!(draw_with_rand_core_crypto(&mut direct_crypto), crypto_bytes);

    // Object-safe Arc<dyn RngSource> scoping works across host boundaries.
    let dyn_source: Arc<dyn RngSource> = Arc::new(ChaCha20RngSource::new(99));
    let scoped_a = dyn_source.scope("host-7");
    let scoped_b = dyn_source.scope("host-7");
    assert_eq!(
        scoped_a.substream("backoff").next_u64(),
        scoped_b.substream("backoff").next_u64()
    );
}

#[test]
fn rng_exact_integer_ranges_ratios_and_shuffle() {
    let mut rng1 = ChaCha20Rng::from_seed_u64(777);
    let mut rng2 = ChaCha20Rng::from_seed_u64(777);

    // Range boundaries, including single-element and full u64 range.
    assert_eq!(rng1.next_u64_below(1), 0);
    assert_eq!(rng1.gen_range_u64(5, 6), 5);
    assert_eq!(rng1.gen_range_inclusive_u64(9, 9), 9);
    let _ = rng1.gen_range_inclusive_u64(0, u64::MAX);

    for _ in 0..500 {
        let v = rng1.gen_range_u64(10, 23);
        assert!((10..23).contains(&v));
        let u = rng1.gen_range_usize(3, 11);
        assert!((3..11).contains(&u));
        let d = rng1.gen_duration_ns(DurationNs::from_millis(5), DurationNs::from_millis(15));
        assert!(d >= DurationNs::from_millis(5) && d <= DurationNs::from_millis(15));
    }

    assert!(!rng1.gen_bool_ratio(0, 100));
    assert!(rng1.gen_bool_ratio(100, 100));

    let mut items1 = [0u32, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let mut items2 = items1;
    let mut s1 = ChaCha20Rng::from_seed_u64(1234);
    let mut s2 = ChaCha20Rng::from_seed_u64(1234);
    s1.shuffle(&mut items1);
    s2.shuffle(&mut items2);
    assert_eq!(items1, items2);
    assert_ne!(items1, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

    // Sanity check byte/u32/u64 alignment consistency across repeated runs.
    let mut buf1 = [0u8; 131];
    let mut buf2 = [0u8; 131];
    rng2.fill_bytes(&mut buf1[..17]);
    rng2.fill_bytes(&mut buf1[17..]);
    let mut rng3 = ChaCha20Rng::from_seed_u64(777);
    rng3.fill_bytes(&mut buf2);
    assert_eq!(buf1, buf2);
    assert_eq!(rng2.block_counter(), 3);
    assert_eq!(rng3.block_counter(), 3);
}

// ---------------------------------------------------------------------------
// 3. CancellationToken propagation, FIFO wake order & cleanup
// ---------------------------------------------------------------------------

#[test]
fn cancellation_token_propagation_fifo_wakes_and_drop_guard() {
    let root = CancellationToken::new();
    let root_clone = root.clone();
    let child_a = root.child_token();
    let child_b = root.child_token();
    let grandchild = child_a.child_token();

    // Cancelling child_b does not cancel root or sibling child_a.
    child_b.cancel();
    assert!(child_b.is_cancelled());
    assert!(!root.is_cancelled());
    assert!(!child_a.is_cancelled());
    assert!(!grandchild.is_cancelled());

    // Register multiple waiters on root and verify strict FIFO wake order.
    let wake_log = Arc::new(Mutex::new(Vec::new()));
    let mut w1 = root.cancelled();
    let mut w2 = root.cancelled();
    let mut w3 = root.cancelled();
    let mut w_child = grandchild.cancelled();

    assert_eq!(
        poll_once(&mut w1, &recording_waker(1, &wake_log)),
        Poll::Pending
    );
    assert_eq!(
        poll_once(&mut w2, &recording_waker(2, &wake_log)),
        Poll::Pending
    );
    assert_eq!(
        poll_once(&mut w3, &recording_waker(3, &wake_log)),
        Poll::Pending
    );
    assert_eq!(
        poll_once(&mut w_child, &recording_waker(4, &wake_log)),
        Poll::Pending
    );

    // Dropping w2 before cancel deregisters cleanly.
    drop(w2);

    root_clone.cancel();
    // Idempotent second cancel does not duplicate wakeups.
    root.cancel();

    assert!(root.is_cancelled());
    assert!(child_a.is_cancelled());
    assert!(grandchild.is_cancelled());
    assert_eq!(*wake_log.lock().unwrap(), vec![1, 3, 4]);
    assert_eq!(poll_once(&mut w1, &noop_waker()), Poll::Ready(()));
    assert_eq!(poll_once(&mut w3, &noop_waker()), Poll::Ready(()));
    assert_eq!(poll_once(&mut w_child, &noop_waker()), Poll::Ready(()));

    // Child created from already-cancelled parent is immediately cancelled.
    let late_child = root.child_token();
    assert!(late_child.is_cancelled());
    let mut late_fut = late_child.cancelled();
    assert_eq!(poll_once(&mut late_fut, &noop_waker()), Poll::Ready(()));

    // DropGuard cancels on drop unless disarmed.
    let guarded = CancellationToken::new();
    let guard = guarded.drop_guard();
    let disarmed = guard.disarm();
    assert!(!disarmed.is_cancelled());
    {
        let _active_guard = guarded.drop_guard();
    }
    assert!(guarded.is_cancelled());

    // Deep token chain cancels iteratively without stack overflow.
    let chain_root = CancellationToken::new();
    let mut cur = chain_root.clone();
    let mut keep = Vec::with_capacity(2_000);
    for _ in 0..2_000 {
        let next = cur.child_token();
        keep.push(cur);
        cur = next;
    }
    chain_root.cancel();
    assert!(cur.is_cancelled());
}

// ---------------------------------------------------------------------------
// 4. Structured TaskGroup & synchronous cancellation on shutdown / drop
// ---------------------------------------------------------------------------

#[test]
fn task_group_shutdown_and_drop_synchronously_release_permits_and_waiters() {
    let exec = TestExecutor::new();
    let spawner: Arc<dyn TaskSpawner> = Arc::new(exec.clone());
    let sem = Arc::new(Semaphore::new(1));
    let clock = ManualClock::new();

    // Task holds the sole semaphore permit and sleeps on the clock; a second
    // task queues on the semaphore.
    let group = TaskGroup::new(Arc::clone(&spawner));
    let child_group = group.child_group();
    let group_handle = group.handle();

    let holder_sem = Arc::clone(&sem);
    let holder_clock = clock.clone();
    let holder = group
        .spawn(async move {
            let _permit = holder_sem.acquire().await.unwrap();
            holder_clock.sleep(DurationNs::from_secs(60)).await;
        })
        .unwrap();

    let waiter_sem = Arc::clone(&sem);
    let child_task = child_group
        .spawn(async move {
            let _permit = waiter_sem.acquire().await.unwrap();
        })
        .unwrap();

    exec.run_until_stalled();
    assert_eq!(sem.available_permits(), 0);
    assert_eq!(clock.pending_timers(), 1);
    assert_eq!(group.active_tasks(), 1);
    assert_eq!(child_group.active_tasks(), 1);

    // Dropping the group synchronously cancels all tasks (including child
    // groups) and immediately drops pending futures BEFORE any executor poll.
    drop(group);
    assert!(group_handle.is_closed());
    assert!(child_group.is_closed());
    assert_eq!(group_handle.active_tasks(), 0);
    assert_eq!(child_group.active_tasks(), 0);
    assert_eq!(sem.available_permits(), 1);
    assert_eq!(clock.pending_timers(), 0);
    assert_eq!(exec.aborted_count(), 2);

    // Both TaskHandles immediately resolve to Cancelled.
    assert_eq!(exec.block_on(holder), Err(TaskJoinError::Cancelled));
    assert_eq!(exec.block_on(child_task), Err(TaskJoinError::Cancelled));

    // Spawning after shutdown returns SpawnError::Closed.
    assert_eq!(
        group_handle.spawn(async {}).unwrap_err(),
        SpawnError::Closed
    );
}

#[test]
fn task_group_handle_spawner_wait_idle_and_reentrant_shutdown() {
    let exec = TestExecutor::new();
    let spawner: Arc<dyn TaskSpawner> = Arc::new(exec.clone());
    let group = TaskGroup::new(Arc::clone(&spawner));

    // Dropping a cloneable TaskGroupHandle does NOT shut down the group.
    {
        let temp_handle = group.handle();
        let dyn_handle: Arc<dyn TaskSpawner> = Arc::new(temp_handle);
        let _ = dyn_handle.spawn_boxed(Box::pin(async {})).unwrap();
    }
    assert!(!group.is_closed());

    let done_task = group
        .spawn_with_token(|token| async move {
            token.cancelled().await;
            42u32
        })
        .unwrap();

    // Child group shutdown leaves parent running.
    let child = group.child_group();
    let child_handle = child.spawn(std::future::pending::<()>()).unwrap();
    exec.run_until_stalled();
    child.shutdown();
    assert_eq!(exec.block_on(child_handle), Err(TaskJoinError::Cancelled));
    assert!(!group.is_closed());

    // Cooperative shutdown via cancellation token lets task finish cleanly and
    // resolves wait_idle().
    let mut idle = group.wait_idle();
    assert_eq!(poll_once(&mut idle, &noop_waker()), Poll::Pending);
    group.cancellation_token().cancel();
    let mut done_task = done_task;
    assert_eq!(exec.block_on(&mut done_task), Ok(42));
    assert!(done_task.is_finished());
    assert_eq!(poll_once(&mut idle, &noop_waker()), Poll::Ready(()));

    // Individual TaskHandle::abort cancels only that task.
    let keep_running = group.spawn(std::future::ready(7u32)).unwrap();
    let to_abort = group.spawn(std::future::pending::<u32>()).unwrap();
    to_abort.abort();
    assert_eq!(exec.block_on(to_abort), Err(TaskJoinError::Cancelled));
    assert_eq!(exec.block_on(keep_running), Ok(7));

    // Re-entrant shutdown from inside a running task must not deadlock.
    let reentrant_group = Arc::new(TaskGroup::new(spawner));
    let g_clone = Arc::clone(&reentrant_group);
    let dropped_flag = Arc::new(AtomicUsize::new(0));
    struct DropCounter(Arc<AtomicUsize>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let flag_clone = Arc::clone(&dropped_flag);
    let handle = reentrant_group
        .spawn(async move {
            let _guard = DropCounter(flag_clone);
            g_clone.shutdown();
            std::future::pending::<()>().await;
        })
        .unwrap();
    exec.run_until_stalled();
    assert_eq!(dropped_flag.load(Ordering::SeqCst), 1);
    assert_eq!(exec.block_on(handle), Err(TaskJoinError::Cancelled));
}

// ---------------------------------------------------------------------------
// 5. FIFO bounded MPSC channel: backpressure, FIFO order & cancellation safety
// ---------------------------------------------------------------------------

#[test]
fn bounded_channel_enforces_strict_fifo_and_blocks_barging() {
    let (tx, mut rx) = bounded_channel::<u32>(1);
    tx.try_send(0).unwrap();
    assert_eq!(tx.try_send(99), Err(TrySendError::Full(99)));

    // Queue 4 blocked senders in order 1, 2, 3, 4.
    let wake_log = Arc::new(Mutex::new(Vec::new()));
    let mut r1 = tx.reserve();
    let mut r2 = tx.reserve();
    let mut r3 = tx.reserve();
    let mut r4 = tx.reserve();

    assert!(poll_once(&mut r1, &recording_waker(1, &wake_log)).is_pending());
    assert!(poll_once(&mut r2, &recording_waker(2, &wake_log)).is_pending());
    assert!(poll_once(&mut r3, &recording_waker(3, &wake_log)).is_pending());
    assert!(poll_once(&mut r4, &recording_waker(4, &wake_log)).is_pending());

    // Popping 0 wakes ONLY waiter 1; a newly arriving try_send cannot barge!
    assert_eq!(rx.try_recv(), Ok(0));
    assert_eq!(*wake_log.lock().unwrap(), vec![1]);
    assert_eq!(tx.try_send(999), Err(TrySendError::Full(999)));
    assert!(poll_once(&mut r2, &recording_waker(2, &wake_log)).is_pending());

    // Waiter 1 completes and pushes 1.
    let p1 = match poll_once(&mut r1, &noop_waker()) {
        Poll::Ready(Ok(permit)) => permit,
        _ => panic!("waiter 1 should have received reserved slot"),
    };
    p1.send(1).unwrap();

    // Pop 1 -> wakes waiter 2; drop waiter 2 BEFORE polling -> must immediately
    // hand the slot to waiter 3 (cancellation safety)!
    assert_eq!(rx.try_recv(), Ok(1));
    assert_eq!(*wake_log.lock().unwrap(), vec![1, 2]);
    drop(r2);
    assert_eq!(*wake_log.lock().unwrap(), vec![1, 2, 3]);

    // Waiter 3 acquires a SendPermit and drops it unused -> must immediately
    // wake waiter 4!
    let p3 = match poll_once(&mut r3, &noop_waker()) {
        Poll::Ready(Ok(permit)) => permit,
        _ => panic!("waiter 3 should have inherited waiter 2's slot"),
    };
    drop(p3);
    assert_eq!(*wake_log.lock().unwrap(), vec![1, 2, 3, 4]);

    let p4 = match poll_once(&mut r4, &noop_waker()) {
        Poll::Ready(Ok(permit)) => permit,
        _ => panic!("waiter 4 should have received waiter 3's dropped permit"),
    };
    p4.send(4).unwrap();
    assert_eq!(rx.try_recv(), Ok(4));
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));

    // Multi-task end-to-end FIFO ordering under backpressure on capacity = 1.
    let exec = TestExecutor::new();
    let spawner: Arc<dyn TaskSpawner> = Arc::new(exec.clone());
    let group = TaskGroup::new(spawner);
    let (mtx, mut mrx) = bounded_channel::<usize>(1);
    mtx.try_send(999).unwrap();

    let mut handles = Vec::new();
    for i in 0..5 {
        let sender = mtx.clone();
        handles.push(
            group
                .spawn(async move {
                    sender.send(i).await.unwrap();
                })
                .unwrap(),
        );
    }
    drop(mtx);
    exec.run_until_stalled();

    let mut received = Vec::new();
    while let Some(item) = exec.block_on(mrx.recv()) {
        received.push(item);
    }
    assert_eq!(received, vec![999, 0, 1, 2, 3, 4]);
    for handle in handles {
        assert_eq!(exec.block_on(handle), Ok(()));
    }
}

#[test]
fn bounded_channel_close_drains_buffered_and_fails_senders_cleanly() {
    let exec = TestExecutor::new();
    let (tx, mut rx) = bounded_channel::<String>(2);
    tx.try_send("first".to_owned()).unwrap();
    tx.try_send("second".to_owned()).unwrap();

    let wake_log = Arc::new(Mutex::new(Vec::new()));
    let mut blocked_send = pin!(tx.send("third".to_owned()));
    assert_eq!(
        blocked_send
            .as_mut()
            .poll(&mut Context::from_waker(&recording_waker(10, &wake_log))),
        Poll::Pending
    );

    rx.close();
    assert!(tx.is_closed());
    assert_eq!(*wake_log.lock().unwrap(), vec![10]);
    assert_eq!(
        blocked_send
            .as_mut()
            .poll(&mut Context::from_waker(&noop_waker())),
        Poll::Ready(Err(SendError("third".to_owned())))
    );
    assert_eq!(
        tx.try_send("fourth".to_owned()),
        Err(TrySendError::Closed("fourth".to_owned()))
    );

    // Buffered items remain drainable in FIFO order after close().
    assert_eq!(exec.block_on(rx.recv()), Some("first".to_owned()));
    assert_eq!(exec.block_on(rx.recv()), Some("second".to_owned()));
    assert_eq!(exec.block_on(rx.recv()), None);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Closed));

    // Dropping all senders wakes an awaiting receiver with None.
    let (tx2, mut rx2) = bounded_channel::<u8>(1);
    let recv_log = Arc::new(Mutex::new(Vec::new()));
    let mut recv_fut = rx2.recv();
    assert_eq!(
        poll_once(&mut recv_fut, &recording_waker(7, &recv_log)),
        Poll::Pending
    );
    drop(tx2);
    assert_eq!(*recv_log.lock().unwrap(), vec![7]);
    assert_eq!(poll_once(&mut recv_fut, &noop_waker()), Poll::Ready(None));
}

// ---------------------------------------------------------------------------
// 6. FIFO counting Semaphore: FIFO ordering, head-of-line & cancellation safety
// ---------------------------------------------------------------------------

#[test]
fn semaphore_strict_fifo_and_permit_handoff_on_drop() {
    let sem = Arc::new(Semaphore::new(1));
    let initial = sem.try_acquire().unwrap();
    assert_eq!(sem.available_permits(), 0);
    assert_eq!(sem.try_acquire().unwrap_err(), TryAcquireError::NoPermits);

    let wake_log = Arc::new(Mutex::new(Vec::new()));
    let mut a1 = sem.acquire();
    let mut a2 = Arc::clone(&sem).acquire_owned();
    let mut a3 = sem.acquire();
    let mut a4 = sem.acquire();

    assert!(poll_once(&mut a1, &recording_waker(1, &wake_log)).is_pending());
    assert!(poll_once(&mut a2, &recording_waker(2, &wake_log)).is_pending());
    assert!(poll_once(&mut a3, &recording_waker(3, &wake_log)).is_pending());
    assert!(poll_once(&mut a4, &recording_waker(4, &wake_log)).is_pending());

    // Dropping initial permit wakes ONLY waiter 1.
    drop(initial);
    assert_eq!(*wake_log.lock().unwrap(), vec![1]);
    assert_eq!(sem.try_acquire().unwrap_err(), TryAcquireError::NoPermits);

    // Drop granted borrowed AcquireFuture (a1) BEFORE polling -> hands permit
    // immediately to waiter 2 (OwnedAcquireFuture)!
    drop(a1);
    assert_eq!(*wake_log.lock().unwrap(), vec![1, 2]);

    // Drop granted OwnedAcquireFuture (a2) BEFORE polling -> hands permit
    // immediately to waiter 3!
    drop(a2);
    assert_eq!(*wake_log.lock().unwrap(), vec![1, 2, 3]);

    // Waiter 3 claims its permit; waiter 4 stays pending until p3 drops.
    let p3 = match poll_once(&mut a3, &noop_waker()) {
        Poll::Ready(Ok(p)) => p,
        _ => panic!("waiter 3 should receive handed-off permit"),
    };
    assert_eq!(p3.num_permits(), 1);
    assert!(poll_once(&mut a4, &recording_waker(4, &wake_log)).is_pending());

    drop(p3);
    assert_eq!(*wake_log.lock().unwrap(), vec![1, 2, 3, 4]);
    let p4 = match poll_once(&mut a4, &noop_waker()) {
        Poll::Ready(Ok(p)) => p,
        _ => panic!("waiter 4 should receive permit after p3 drops"),
    };
    drop(p4);
    assert_eq!(sem.available_permits(), 1);
}

#[test]
fn semaphore_head_of_line_fairness_and_close() {
    let sem = Semaphore::new(1);
    let wake_log = Arc::new(Mutex::new(Vec::new()));

    // Waiter 1 needs 2 permits (blocks with 1 permit sitting idle).
    // Waiter 2 needs 1 permit -> must NOT barge ahead of waiter 1!
    let mut big = sem.acquire_many(2);
    let mut small = sem.acquire_many(1);
    assert!(poll_once(&mut big, &recording_waker(1, &wake_log)).is_pending());
    assert!(poll_once(&mut small, &recording_waker(2, &wake_log)).is_pending());
    assert_eq!(sem.try_acquire().unwrap_err(), TryAcquireError::NoPermits);

    // Dropping the head-of-line big waiter immediately unblocks small!
    drop(big);
    assert_eq!(*wake_log.lock().unwrap(), vec![2]);
    let small_permit = match poll_once(&mut small, &noop_waker()) {
        Poll::Ready(Ok(p)) => p,
        _ => panic!("small waiter should be unblocked once big waiter dropped"),
    };
    // forget() permanently consumes the permit.
    small_permit.forget();
    assert_eq!(sem.available_permits(), 0);

    // Closing the semaphore wakes pending waiters with AcquireError.
    let mut w_close = sem.acquire();
    assert!(poll_once(&mut w_close, &recording_waker(9, &wake_log)).is_pending());
    sem.close();
    assert!(sem.is_closed());
    assert_eq!(*wake_log.lock().unwrap(), vec![2, 9]);
    assert!(matches!(
        poll_once(&mut w_close, &noop_waker()),
        Poll::Ready(Err(AcquireError))
    ));
    assert_eq!(sem.try_acquire().unwrap_err(), TryAcquireError::Closed);
}

// ---------------------------------------------------------------------------
// 7. Deterministic select_biased functions & macro priority ordering
// ---------------------------------------------------------------------------

struct CountingReady<T> {
    value: Option<T>,
    polls: Arc<AtomicUsize>,
}

impl<T: Unpin> Future for CountingReady<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        Poll::Ready(self.value.take().expect("polled after ready"))
    }
}

#[test]
fn select_biased_functions_enforce_strict_priority_order() {
    let exec = TestExecutor::new();

    // Even across 100 iterations where all branches are simultaneously ready,
    // priority order is 100% deterministic and lower-priority branches are
    // never polled when a higher-priority branch completes.
    for _ in 0..100 {
        let p1 = Arc::new(AtomicUsize::new(0));
        let p2 = Arc::new(AtomicUsize::new(0));
        let out = exec.block_on(select_biased(
            CountingReady {
                value: Some("first"),
                polls: Arc::clone(&p1),
            },
            CountingReady {
                value: Some("second"),
                polls: Arc::clone(&p2),
            },
        ));
        assert_eq!(out, Either::First("first"));
        assert_eq!(p1.load(Ordering::SeqCst), 1);
        assert_eq!(p2.load(Ordering::SeqCst), 0);
    }

    assert_eq!(
        exec.block_on(select_biased(
            std::future::pending::<u32>(),
            std::future::ready(2u32),
        )),
        Either::Second(2)
    );

    assert_eq!(
        exec.block_on(select_biased_3(
            std::future::pending::<u32>(),
            std::future::ready(20u32),
            std::future::ready(30u32),
        )),
        Either3::Second(20)
    );
    assert_eq!(
        exec.block_on(select_biased_3(
            std::future::pending::<u32>(),
            std::future::pending::<u32>(),
            std::future::ready(30u32),
        )),
        Either3::Third(30)
    );

    assert_eq!(
        exec.block_on(select_biased_4(
            std::future::pending::<u32>(),
            std::future::pending::<u32>(),
            std::future::ready(3u32),
            std::future::ready(4u32),
        )),
        Either4::Third(3)
    );
    assert_eq!(
        exec.block_on(select_biased_4(
            std::future::pending::<u32>(),
            std::future::pending::<u32>(),
            std::future::pending::<u32>(),
            std::future::ready(4u32),
        )),
        Either4::Fourth(4)
    );

    let (idx, val, remaining) = exec.block_on(select_biased_all(vec![
        Box::pin(std::future::pending::<u32>()) as BoxFuture<'static, u32>,
        Box::pin(std::future::ready(10u32)),
        Box::pin(std::future::ready(20u32)),
    ]));
    assert_eq!(idx, 1);
    assert_eq!(val, 10);
    assert_eq!(remaining.len(), 2);
}

#[test]
fn select_biased_macro_supports_non_unpin_priority_and_cancel_safe_drops() {
    let exec = TestExecutor::new();

    // Verify macro priority ordering with !Unpin async blocks and borrow
    // release on losing branches before running the winning arm.
    let result = exec.block_on(async {
        let token = CancellationToken::new();
        token.cancel();
        let (tx, mut rx) = bounded_channel::<u32>(1);
        tx.try_send(55).unwrap();

        // Both branches are ready; branch 1 (cancelled) must win AND drop
        // `rx.recv()` before the arm executes so `rx.try_recv()` compiles and
        // succeeds inside the branch 1 handler!
        select_biased! {
            () = token.cancelled() => ("cancelled", rx.try_recv().unwrap()),
            msg = async { rx.recv().await } => ("received", msg.unwrap()),
            () = async { std::future::ready(()).await } => ("third", 0),
        }
    });
    assert_eq!(result, ("cancelled", 55));

    // Verify cancelling a select_biased! arm awaiting a semaphore releases any
    // permit granted on the same tick to the next FIFO waiter.
    let sem = Arc::new(Semaphore::new(1));
    let held = sem.try_acquire().unwrap();
    let token = CancellationToken::new();

    let s1 = Arc::clone(&sem);
    let t1 = token.clone();
    let mut racer = pin!(async move {
        select_biased! {
            () = t1.cancelled() => "cancelled",
            permit = s1.acquire() => {
                let _p = permit.unwrap();
                "acquired"
            },
        }
    });

    let wake_log = Arc::new(Mutex::new(Vec::new()));
    assert_eq!(
        racer
            .as_mut()
            .poll(&mut Context::from_waker(&recording_waker(1, &wake_log))),
        Poll::Pending
    );

    let mut next_waiter = sem.acquire();
    assert!(poll_once(&mut next_waiter, &recording_waker(2, &wake_log)).is_pending());

    // Release permit (grants racer's acquire arm) AND cancel token before next
    // poll; branch 1 (cancelled) wins, drops the granted AcquireFuture, and
    // hands the permit immediately to next_waiter!
    drop(held);
    token.cancel();
    assert_eq!(
        racer.as_mut().poll(&mut Context::from_waker(&noop_waker())),
        Poll::Ready("cancelled")
    );
    let handed_off = match poll_once(&mut next_waiter, &noop_waker()) {
        Poll::Ready(Ok(p)) => p,
        _ => panic!("next_waiter must receive permit dropped by losing select_biased! arm"),
    };
    drop(handed_off);
    assert_eq!(sem.available_permits(), 1);
}

// ---------------------------------------------------------------------------
// 8. Lifecycle & cancellation regression tests
// ---------------------------------------------------------------------------

#[test]
fn cancellation_token_propagates_through_dropped_intermediate_handles() {
    let root = CancellationToken::new();
    // Intermediate child token is dropped immediately while leaf remains alive.
    let leaf = root.child_token().child_token();

    let wake_log = Arc::new(Mutex::new(Vec::new()));
    let mut leaf_waiter = leaf.cancelled();
    assert_eq!(
        poll_once(&mut leaf_waiter, &recording_waker(1, &wake_log)),
        Poll::Pending
    );

    root.cancel();
    assert!(leaf.is_cancelled());
    assert_eq!(*wake_log.lock().unwrap(), vec![1]);
    assert_eq!(poll_once(&mut leaf_waiter, &noop_waker()), Poll::Ready(()));

    // Deep chain without retaining any intermediate handles propagates
    // cancellation cleanly and drops iteratively without stack overflow.
    let deep_root = CancellationToken::new();
    let mut deep_leaf = deep_root.child_token();
    for _ in 0..2_000 {
        deep_leaf = deep_leaf.child_token();
    }
    let mut deep_waiter = deep_leaf.cancelled();
    assert_eq!(
        poll_once(&mut deep_waiter, &recording_waker(2, &wake_log)),
        Poll::Pending
    );
    deep_root.cancel();
    assert!(deep_leaf.is_cancelled());
    assert_eq!(*wake_log.lock().unwrap(), vec![1, 2]);
    assert_eq!(poll_once(&mut deep_waiter, &noop_waker()), Poll::Ready(()));
    drop(deep_waiter);
    drop(deep_leaf);
    drop(deep_root);
}

#[test]
fn bounded_channel_drop_receiver_releases_buffered_values_immediately() {
    struct DropCounter(Arc<AtomicUsize>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let sem = Arc::new(Semaphore::new(1));
    let permit = Arc::clone(&sem).try_acquire_owned().unwrap();
    let drops = Arc::new(AtomicUsize::new(0));

    let (tx, rx) = bounded_channel(2);
    tx.try_send((permit, DropCounter(Arc::clone(&drops))))
        .unwrap();
    assert_eq!(sem.available_permits(), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert_eq!(tx.len(), 1);

    // Dropping the receiver while a sender still exists must drop all buffered
    // messages immediately rather than retaining permits indefinitely.
    drop(rx);
    assert!(tx.is_closed());
    assert!(tx.is_empty());
    assert_eq!(sem.available_permits(), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 1);

    // Sender remains safely usable (returns Closed) after receiver destruction.
    let new_permit = Arc::clone(&sem).try_acquire_owned().unwrap();
    let err = tx
        .try_send((new_permit, DropCounter(Arc::clone(&drops))))
        .unwrap_err();
    assert!(matches!(err, TrySendError::Closed(_)));
    drop(err);
    assert_eq!(sem.available_permits(), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
}

#[test]
fn bounded_channel_waker_drop_reentering_channel_does_not_deadlock() {
    struct SenderHoldingWake<T> {
        _tx: Sender<T>,
        wakes: AtomicUsize,
    }

    impl<T: Send + 'static> Wake for SenderHoldingWake<T> {
        fn wake(self: Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }
    }

    // Cancelling a RecvFuture whose registered waker owns the last Sender must
    // drop the waker after releasing the channel mutex (no self-deadlock).
    let (tx, mut rx) = bounded_channel::<u32>(1);
    let reentrant_waker = Waker::from(Arc::new(SenderHoldingWake {
        _tx: tx,
        wakes: AtomicUsize::new(0),
    }));
    {
        let mut recv_fut = rx.recv();
        assert_eq!(poll_once(&mut recv_fut, &reentrant_waker), Poll::Pending);
        drop(reentrant_waker);
        // Dropping `recv_fut` here destroys the last Sender via waker drop.
    }
    assert_eq!(rx.try_recv(), Err(TryRecvError::Closed));

    // Replacing a registered recv_waker on a subsequent poll must also drop
    // the displaced waker outside the channel mutex.
    let (tx2, mut rx2) = bounded_channel::<u32>(1);
    let reentrant_waker2 = Waker::from(Arc::new(SenderHoldingWake {
        _tx: tx2,
        wakes: AtomicUsize::new(0),
    }));
    let mut recv_fut2 = rx2.recv();
    assert_eq!(poll_once(&mut recv_fut2, &reentrant_waker2), Poll::Pending);
    drop(reentrant_waker2);
    assert_eq!(poll_once(&mut recv_fut2, &noop_waker()), Poll::Pending);
    drop(recv_fut2);
    assert_eq!(rx2.try_recv(), Err(TryRecvError::Closed));

    // Replacing and dropping a ReserveFuture waker that owns a Sender must not
    // deadlock either.
    let (tx3, _rx3) = bounded_channel::<u32>(1);
    tx3.try_send(1).unwrap();
    let reentrant_waker3 = Waker::from(Arc::new(SenderHoldingWake {
        _tx: tx3.clone(),
        wakes: AtomicUsize::new(0),
    }));
    {
        let mut reserve_fut = tx3.reserve();
        assert!(poll_once(&mut reserve_fut, &reentrant_waker3).is_pending());
        drop(reentrant_waker3);
        let reentrant_waker4 = Waker::from(Arc::new(SenderHoldingWake {
            _tx: tx3.clone(),
            wakes: AtomicUsize::new(0),
        }));
        assert!(poll_once(&mut reserve_fut, &reentrant_waker4).is_pending());
        drop(reentrant_waker4);
    }
}

#[test]
fn task_group_shutdown_aborts_slots_before_invoking_cancellation_wakers() {
    struct ReentrantExec {
        task: Mutex<Option<BoxFuture<'static, ()>>>,
    }

    struct ReentrantWake {
        exec: Arc<ReentrantExec>,
    }

    impl ReentrantExec {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                task: Mutex::new(None),
            })
        }

        fn poll_now(self: &Arc<Self>) {
            let fut = { self.task.lock().unwrap().take() };
            let Some(mut fut) = fut else {
                return;
            };
            let waker = Waker::from(Arc::new(ReentrantWake {
                exec: Arc::clone(self),
            }));
            let mut cx = Context::from_waker(&waker);
            if fut.as_mut().poll(&mut cx).is_pending() {
                *self.task.lock().unwrap() = Some(fut);
            }
        }
    }

    impl Wake for ReentrantWake {
        fn wake(self: Arc<Self>) {
            self.exec.poll_now();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.exec.poll_now();
        }
    }

    impl TaskSpawner for ReentrantExec {
        fn spawn_boxed(
            &self,
            future: BoxFuture<'static, ()>,
        ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
            *self.task.lock().unwrap() = Some(future);
            Ok(Box::new(NoopAbortHandle))
        }
    }

    let exec = ReentrantExec::new();
    let spawner: Arc<dyn TaskSpawner> = Arc::clone(&exec) as Arc<dyn TaskSpawner>;
    let group = TaskGroup::new(spawner);

    let post_wait_runs = Arc::new(AtomicUsize::new(0));
    let runs_clone = Arc::clone(&post_wait_runs);
    let mut handle = group
        .spawn_with_token(move |token| async move {
            token.cancelled().await;
            runs_clone.fetch_add(1, Ordering::SeqCst);
            42u32
        })
        .unwrap();

    // Park the task on `token.cancelled().await` with the re-entrant waker.
    exec.poll_now();
    assert_eq!(post_wait_runs.load(Ordering::SeqCst), 0);

    // Shutdown must abort the task slot and drop its pending future BEFORE
    // invoking cancellation wakers so the re-entrant waker cannot resume it.
    group.shutdown();
    assert_eq!(post_wait_runs.load(Ordering::SeqCst), 0);
    assert_eq!(
        poll_once(&mut handle, &noop_waker()),
        Poll::Ready(Err(TaskJoinError::Cancelled))
    );
    assert!(exec.task.lock().unwrap().is_none());
}

#[test]
fn task_group_noop_abort_handle_retires_stalled_tasks_without_cycle() {
    struct NoopExecState {
        next_id: u64,
        tasks: BTreeMap<u64, ExecTask>,
        ready: VecDeque<u64>,
    }

    struct NoopAbortExecutor {
        state: Arc<Mutex<NoopExecState>>,
    }

    struct NoopExecWake {
        id: u64,
        state: Arc<Mutex<NoopExecState>>,
    }

    impl Wake for NoopExecWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let mut state = self.state.lock().unwrap();
            if let Some(task) = state.tasks.get_mut(&self.id) {
                if !task.queued {
                    task.queued = true;
                    state.ready.push_back(self.id);
                }
            }
        }
    }

    impl NoopAbortExecutor {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Arc::new(Mutex::new(NoopExecState {
                    next_id: 0,
                    tasks: BTreeMap::new(),
                    ready: VecDeque::new(),
                })),
            })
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
                let waker = Waker::from(Arc::new(NoopExecWake {
                    id,
                    state: Arc::clone(&self.state),
                }));
                let mut cx = Context::from_waker(&waker);
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(()) => {
                        let mut state = self.state.lock().unwrap();
                        state.tasks.remove(&id);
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

        fn retained_tasks(&self) -> usize {
            self.state.lock().unwrap().tasks.len()
        }
    }

    impl TaskSpawner for NoopAbortExecutor {
        fn spawn_boxed(
            &self,
            future: BoxFuture<'static, ()>,
        ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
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
            Ok(Box::new(NoopAbortHandle))
        }
    }

    let exec = NoopAbortExecutor::new();
    let exec_weak = Arc::downgrade(&exec);

    // 1. Individual TaskHandle::abort retires a stalled task even with NoopAbortHandle.
    {
        let group = TaskGroup::new(Arc::clone(&exec) as Arc<dyn TaskSpawner>);
        let mut handle = group.spawn(std::future::pending::<()>()).unwrap();
        exec.run_until_stalled();
        assert_eq!(exec.retained_tasks(), 1);

        handle.abort();
        assert_eq!(
            poll_once(&mut handle, &noop_waker()),
            Poll::Ready(Err(TaskJoinError::Cancelled))
        );
        exec.run_until_stalled();
        assert_eq!(exec.retained_tasks(), 0);
    }

    // 2. Dropping a TaskGroup breaks any group->spawner reference immediately
    //    and wakes the parked ManagedTask so the executor retires it cleanly.
    {
        let group = TaskGroup::new(Arc::clone(&exec) as Arc<dyn TaskSpawner>);
        let mut handle = group.spawn(std::future::pending::<()>()).unwrap();
        exec.run_until_stalled();
        assert_eq!(exec.retained_tasks(), 1);

        drop(group);
        // No `Executor -> ManagedTask -> TaskGroupInner -> Executor` cycle exists.
        assert_eq!(Arc::strong_count(&exec), 1);
        assert_eq!(
            poll_once(&mut handle, &noop_waker()),
            Poll::Ready(Err(TaskJoinError::Cancelled))
        );

        exec.run_until_stalled();
        assert_eq!(exec.retained_tasks(), 0);
    }

    drop(exec);
    assert!(exec_weak.upgrade().is_none());
}

#[test]
fn managed_task_old_waker_drop_shutting_down_group_prevents_subsequent_poll() {
    struct SingleTaskSpawner {
        task: Mutex<Option<BoxFuture<'static, ()>>>,
    }

    impl SingleTaskSpawner {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                task: Mutex::new(None),
            })
        }

        fn take_task(&self) -> BoxFuture<'static, ()> {
            self.task
                .lock()
                .unwrap()
                .take()
                .expect("expected spawned managed task")
        }
    }

    impl TaskSpawner for SingleTaskSpawner {
        fn spawn_boxed(
            &self,
            future: BoxFuture<'static, ()>,
        ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
            *self.task.lock().unwrap() = Some(future);
            Ok(Box::new(NoopAbortHandle))
        }
    }

    struct SelfWakingFuture {
        polls: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }

    impl Future for SelfWakingFuture {
        type Output = u32;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let count = self.polls.fetch_add(1, Ordering::SeqCst) + 1;
            if count == 1 {
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(99)
            }
        }
    }

    impl Drop for SelfWakingFuture {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct GroupOwningWake {
        group: Mutex<Option<Arc<TaskGroup>>>,
        wakes: Arc<AtomicUsize>,
        future_drops: Arc<AtomicUsize>,
        drops_after_shutdown: Arc<AtomicUsize>,
    }

    impl Wake for GroupOwningWake {
        fn wake(self: Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl Drop for GroupOwningWake {
        fn drop(&mut self) {
            if let Some(group) = self.group.lock().unwrap().take() {
                drop(group);
                self.drops_after_shutdown
                    .store(self.future_drops.load(Ordering::SeqCst), Ordering::SeqCst);
            }
        }
    }

    let spawner = SingleTaskSpawner::new();
    let group = Arc::new(TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>));
    let group_handle = group.handle();

    let polls = Arc::new(AtomicUsize::new(0));
    let wakes = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let drops_after_shutdown = Arc::new(AtomicUsize::new(0));

    let mut join_handle = group
        .spawn(SelfWakingFuture {
            polls: Arc::clone(&polls),
            drops: Arc::clone(&drops),
        })
        .unwrap();

    let mut managed_task = spawner.take_task();

    // First poll stores `first_waker`, which owns the sole remaining
    // `Arc<TaskGroup>`, inside `ManagedTask`'s slot.
    let first_waker = Waker::from(Arc::new(GroupOwningWake {
        group: Mutex::new(Some(group)),
        wakes: Arc::clone(&wakes),
        future_drops: Arc::clone(&drops),
        drops_after_shutdown: Arc::clone(&drops_after_shutdown),
    }));
    let mut cx1 = Context::from_waker(&first_waker);
    assert_eq!(managed_task.as_mut().poll(&mut cx1), Poll::Pending);
    drop(first_waker);

    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert_eq!(wakes.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert!(!group_handle.is_closed());

    // Second poll with a replacement waker destroys `first_waker`, shutting
    // down the group synchronously before the inner future can be extracted or
    // polled again.
    let replacement_waker = noop_waker();
    let mut cx2 = Context::from_waker(&replacement_waker);
    assert_eq!(managed_task.as_mut().poll(&mut cx2), Poll::Ready(()));

    assert!(group_handle.is_closed());
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(drops_after_shutdown.load(Ordering::SeqCst), 1);
    assert_eq!(
        poll_once(&mut join_handle, &noop_waker()),
        Poll::Ready(Err(TaskJoinError::Cancelled))
    );
}
