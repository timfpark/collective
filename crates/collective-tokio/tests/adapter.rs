use std::future::{pending, ready};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_runtime::{
    Clock, DeterministicRngExt, DurationNs, InstantNs, RngSource, Semaphore, SpawnError, TaskGroup,
    TaskJoinError, TaskSpawner, TimeoutError, bounded_channel,
};
use collective_tokio::{TokioClock, TokioTaskSpawner, os_rng_source};
use tokio::runtime::{Builder, Runtime};
use tokio::time::advance;

fn paused_runtime() -> Runtime {
    Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}

#[test]
fn sleeps_and_timeouts_share_an_absolute_monotonic_deadline() {
    paused_runtime().block_on(async {
        let clock = TokioClock::new();
        let delay = DurationNs::from_secs(2);
        let start = clock.now();
        let deadline = start.saturating_add(delay);
        let mut sleep = clock.sleep(delay);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(sleep.as_mut().poll(&mut cx).is_pending());

        let elapsed = delay.saturating_sub(DurationNs::from_nanos(1));
        advance(elapsed.to_std()).await;
        let clone = clock.clone();
        let shared: &dyn Clock = &clone;
        assert_eq!(shared.now(), start.saturating_add(elapsed));
        assert!(sleep.as_mut().poll(&mut cx).is_pending());
        let mut timeout = shared.timeout_at(deadline, pending::<()>());
        assert!(timeout.as_mut().poll(&mut cx).is_pending());
        assert_eq!(timeout.await, Err(TimeoutError::new(deadline)));
        assert!(clock.now() >= deadline);
        sleep.await;

        let mut expired = shared.sleep_until(deadline);
        assert_eq!(expired.as_mut().poll(&mut cx), Poll::Ready(()));
        assert_eq!(shared.timeout_at(deadline, ready(7)).await, Ok(7));
        let mut distant = shared.sleep_until(InstantNs::MAX);
        assert!(distant.as_mut().poll(&mut cx).is_pending());
    });
}

#[test]
fn os_seeded_streams_are_isolated_by_host_scope_tag_and_purpose() {
    let source: Arc<dyn RngSource> = Arc::new(os_rng_source().unwrap());
    let host = source.scope("host");
    let next_boot = os_rng_source().unwrap().scope("host");
    let sample = host.substream("peers").fill_array::<32>();
    assert_ne!(sample, host.crypto_stream("peers").fill_array::<32>());
    assert_ne!(sample, host.substream("retry").fill_array::<32>());
    assert_ne!(sample, source.substream("peers").fill_array::<32>());
    assert_ne!(sample, next_boot.substream("peers").fill_array::<32>());
    assert_eq!(sample, host.substream("peers").fill_array::<32>());
}

#[test]
fn token_cancellation_allows_cleanup_before_forced_shutdown() {
    let runtime = paused_runtime();
    let group = TaskGroup::new(Arc::new(TokioTaskSpawner::new(runtime.handle().clone())));
    let (started, mut ready) = bounded_channel(1);
    let cooperative = group
        .spawn_with_token(|token| async move {
            started.try_send(()).unwrap();
            token.cancelled().await;
            7
        })
        .unwrap();
    let stalled = group.spawn(pending::<()>()).unwrap();
    assert_eq!(runtime.block_on(ready.recv()), Some(()));
    group.cancellation_token().cancel();
    assert_eq!(runtime.block_on(cooperative), Ok(7));
    assert!(!stalled.is_finished());

    group.shutdown();
    assert!(stalled.is_finished());
    assert_eq!(group.spawn(async {}).unwrap_err(), SpawnError::Closed);
    assert_eq!(runtime.block_on(stalled), Err(TaskJoinError::Cancelled));
}

#[test]
fn dropping_the_owner_releases_nested_tasks_before_another_executor_turn() {
    let runtime = paused_runtime();
    let group = TaskGroup::new(Arc::new(TokioTaskSpawner::new(runtime.handle().clone())));
    let handle = group.handle();
    let child = group.child_group();
    let child_tasks = child.handle();
    let permits = Arc::new(Semaphore::new(2));
    let parent_permits = Arc::clone(&permits);
    let (started, mut ready) = bounded_channel(1);
    let parent = group
        .spawn(async move {
            let _permit = parent_permits.acquire().await.unwrap();
            let child_permits = Arc::clone(&parent_permits);
            let nested = child_tasks
                .spawn(async move {
                    let _permit = child_permits.acquire().await.unwrap();
                    started.try_send(()).unwrap();
                    TokioClock::new().sleep(DurationNs::from_hours(1)).await;
                })
                .unwrap();
            nested.await
        })
        .unwrap();
    assert_eq!(runtime.block_on(ready.recv()), Some(()));
    assert_eq!(permits.available_permits(), 0);

    drop(group);
    assert_eq!(permits.available_permits(), 2);
    assert!(parent.is_finished());
    assert!(child.cancellation_token().is_cancelled());
    assert_eq!(child.active_tasks(), 0);
    assert_eq!(handle.spawn(async {}).unwrap_err(), SpawnError::Closed);
    assert_eq!(child.spawn(async {}).unwrap_err(), SpawnError::Closed);
    assert_eq!(runtime.block_on(parent), Err(TaskJoinError::Cancelled));
}

#[test]
fn spawner_abort_prevents_a_queued_task_from_running() {
    let runtime = paused_runtime();
    let spawner = TokioTaskSpawner::new(runtime.handle().clone());
    let (tx, mut rx) = bounded_channel(1);
    let task = spawner
        .spawn_boxed(Box::pin(async move { tx.try_send(()).unwrap() }))
        .unwrap();
    task.abort();
    assert_eq!(runtime.block_on(rx.recv()), None);
}
