//! Single-threaded deterministic `Future` executor, integer-nanosecond
//! discrete-event queue, virtual [`SimClock`], and cancellable
//! [`SimScheduler`] (ADR 0005).
//!
//! Every scheduled task poll, timer expiry, callback, and scenario action is
//! keyed in a single `BTreeMap` by exact integer `(virtual_time_ns: u64, seq: u64)`
//! with zero `HashMap`s and zero floating-point event arithmetic.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use collective_runtime::{
    BoxFuture, ChaCha20Rng, ChaCha20RngSource, Clock, DeterministicRng, DurationNs, InstantNs,
    SpawnError, TaskAbortHandle, TaskSpawner, WallClockEpoch, WallTimeNs,
};

use crate::error::SimError;
use crate::host::HostId;
use crate::trace::{TraceEvent, TraceEventKind, TraceFingerprint, TraceLog, TraceMode};

/// Tie-breaking policy for multiple ready events scheduled at the exact same
/// virtual nanosecond (ADR 0005).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TieBreakingMode {
    /// Execute same-nanosecond events strictly in ascending creation/sequence
    /// order.
    #[default]
    Strict,
    /// Permute same-nanosecond ready events reproducibly using a dedicated
    /// ChaCha20 stream derived from the master seed.
    Chaos,
}

impl fmt::Display for TieBreakingMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Strict => f.write_str("strict"),
            Self::Chaos => f.write_str("chaos"),
        }
    }
}

/// Unique identifier for a scheduled discrete callback or scenario action.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventId(pub u64);

impl EventId {
    /// Return the underlying numeric event identifier.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for EventId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "event-{}", self.0)
    }
}

pub(crate) type HostExecKey = (HostId, u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HostExecStatus {
    Running,
    Sleeping,
    Stopped,
}

struct HostExecState {
    boot_generation: u64,
    status: HostExecStatus,
    // Timers parked while the host is in laptop sleep, keyed by original
    // `(deadline_ns, seq)` so expired timers resume in exact order on wake.
    frozen_timers: BTreeMap<(u64, u64), u64>,
    // Tasks woken while the host is in laptop sleep, keyed by
    // `(woken_at_ns, wake_seq)` for chronological restoration on wake.
    deferred_ready_by_time: BTreeMap<(u64, u64), u64>,
    deferred_ready_set: BTreeSet<u64>,
}

impl HostExecState {
    fn new(boot_generation: u64) -> Self {
        Self {
            boot_generation,
            status: HostExecStatus::Running,
            frozen_timers: BTreeMap::new(),
            deferred_ready_by_time: BTreeMap::new(),
            deferred_ready_set: BTreeSet::new(),
        }
    }

    fn defer_task(&mut self, woken_at_ns: u64, seq: u64, task_id: u64) {
        if self.deferred_ready_set.insert(task_id) {
            self.deferred_ready_by_time
                .insert((woken_at_ns, seq), task_id);
        }
    }
}

struct ExecTask {
    future: Option<BoxFuture<'static, ()>>,
    scheduled_key: Option<(u64, u64)>,
    owner: Option<HostExecKey>,
}

struct TimerEntry {
    deadline: InstantNs,
    event_key: (u64, u64),
    waker: Waker,
    owner: Option<HostExecKey>,
}

struct CallbackEntry {
    event_key: (u64, u64),
    callback: Box<dyn FnOnce() + Send + 'static>,
}

#[derive(Debug)]
enum ScheduledEvent {
    PollTask { task_id: u64 },
    Timer { timer_id: u64 },
    Callback { event_id: u64 },
    Action { event_id: u64 },
}

pub(crate) enum PoppedWork {
    Empty,
    BeyondLimit,
    Skipped,
    PollTask {
        task_id: u64,
        future: BoxFuture<'static, ()>,
    },
    Wake(Waker),
    Callback(Box<dyn FnOnce() + Send + 'static>),
    Action(EventId),
}

struct ExecutorState {
    now: InstantNs,
    wall_epoch: Option<WallClockEpoch>,
    tie_breaking: TieBreakingMode,
    chaos_rng: ChaCha20Rng,
    next_seq: u64,
    next_task_id: u64,
    next_timer_id: u64,
    next_event_id: u64,
    total_steps: u64,
    max_steps: Option<u64>,
    shutdown: bool,
    events: BTreeMap<(u64, u64), ScheduledEvent>,
    tasks: BTreeMap<u64, ExecTask>,
    timers: BTreeMap<u64, TimerEntry>,
    callbacks: BTreeMap<u64, CallbackEntry>,
    action_keys: BTreeMap<u64, (u64, u64)>,
    hosts: BTreeMap<HostId, HostExecState>,
    trace: TraceLog,
}

impl ExecutorState {
    fn alloc_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .expect("simulation event sequence counter exhausted");
        seq
    }

    fn alloc_task_id(&mut self) -> u64 {
        let id = self.next_task_id;
        self.next_task_id = self
            .next_task_id
            .checked_add(1)
            .expect("simulation task id counter exhausted");
        id
    }

    fn alloc_timer_id(&mut self) -> u64 {
        let id = self.next_timer_id;
        self.next_timer_id = self
            .next_timer_id
            .checked_add(1)
            .expect("simulation timer id counter exhausted");
        id
    }

    fn alloc_event_id(&mut self) -> u64 {
        let id = self.next_event_id;
        self.next_event_id = self
            .next_event_id
            .checked_add(1)
            .expect("simulation event id counter exhausted");
        id
    }

    fn host_status_for(&self, owner: Option<HostExecKey>) -> Option<HostExecStatus> {
        let (host_id, boot_gen) = owner?;
        let host = self.hosts.get(&host_id)?;
        if host.boot_generation != boot_gen {
            return Some(HostExecStatus::Stopped);
        }
        Some(host.status)
    }

    fn owner_is_stopped(&self, owner: Option<HostExecKey>) -> bool {
        match owner {
            None => self.shutdown,
            Some((host_id, boot_gen)) => match self.hosts.get(&host_id) {
                None => true,
                Some(host) => {
                    host.boot_generation != boot_gen || host.status == HostExecStatus::Stopped
                }
            },
        }
    }

    fn record_trace(
        &mut self,
        host_id: Option<HostId>,
        kind: TraceEventKind,
        detail: impl Into<String>,
    ) {
        let now_ns = self.now.as_nanos();
        self.trace.record(now_ns, host_id, kind, detail);
    }

    fn pick_next_event_key(&mut self, first_time_ns: u64, first_seq: u64) -> (u64, u64) {
        match self.tie_breaking {
            TieBreakingMode::Strict => (first_time_ns, first_seq),
            TieBreakingMode::Chaos => {
                let mut range = self
                    .events
                    .range((first_time_ns, 0)..=(first_time_ns, u64::MAX));
                let _first = range.next();
                if range.next().is_none() {
                    return (first_time_ns, first_seq);
                }
                let count = 2 + range.count();
                let chosen_idx = self.chaos_rng.gen_range_usize(0, count);
                *self
                    .events
                    .range((first_time_ns, 0)..=(first_time_ns, u64::MAX))
                    .nth(chosen_idx)
                    .expect("chosen chaos event index must exist")
                    .0
            }
        }
    }
}

pub(crate) struct SimCore {
    state: Mutex<ExecutorState>,
}

impl SimCore {
    pub(crate) fn new(
        seed: u64,
        tie_breaking: TieBreakingMode,
        wall_epoch: Option<WallClockEpoch>,
        trace_mode: TraceMode,
        max_steps: Option<u64>,
    ) -> Arc<Self> {
        let root_rng = ChaCha20RngSource::new(seed);
        let chaos_rng = root_rng
            .derive_scope("sim-internal")
            .derive_chacha("chaos-tie-break");

        let mut trace = TraceLog::new(trace_mode);
        trace.record(
            0,
            None,
            TraceEventKind::SimStarted,
            format!("seed={seed} tie_breaking={tie_breaking}"),
        );

        Arc::new(Self {
            state: Mutex::new(ExecutorState {
                now: InstantNs::ZERO,
                wall_epoch,
                tie_breaking,
                chaos_rng,
                next_seq: 0,
                next_task_id: 0,
                next_timer_id: 0,
                next_event_id: 0,
                total_steps: 0,
                max_steps,
                shutdown: false,
                events: BTreeMap::new(),
                tasks: BTreeMap::new(),
                timers: BTreeMap::new(),
                callbacks: BTreeMap::new(),
                action_keys: BTreeMap::new(),
                hosts: BTreeMap::new(),
                trace,
            }),
        })
    }

    pub(crate) fn now(&self) -> InstantNs {
        self.state.lock().expect("sim core lock poisoned").now
    }

    pub(crate) fn display_wall_time(&self) -> Option<WallTimeNs> {
        let state = self.state.lock().expect("sim core lock poisoned");
        state.wall_epoch.map(|epoch| epoch.wall_time_at(state.now))
    }

    pub(crate) fn tie_breaking(&self) -> TieBreakingMode {
        self.state
            .lock()
            .expect("sim core lock poisoned")
            .tie_breaking
    }

    pub(crate) fn total_steps(&self) -> u64 {
        self.state
            .lock()
            .expect("sim core lock poisoned")
            .total_steps
    }

    pub(crate) fn next_event_time(&self) -> Option<InstantNs> {
        let state = self.state.lock().expect("sim core lock poisoned");
        state
            .events
            .first_key_value()
            .map(|(&(time_ns, _), _)| InstantNs::from_nanos(time_ns))
    }

    pub(crate) fn pending_events(&self) -> usize {
        self.state
            .lock()
            .expect("sim core lock poisoned")
            .events
            .len()
    }

    pub(crate) fn pending_timers(&self) -> usize {
        self.state
            .lock()
            .expect("sim core lock poisoned")
            .timers
            .len()
    }

    pub(crate) fn active_tasks(&self) -> usize {
        self.state
            .lock()
            .expect("sim core lock poisoned")
            .tasks
            .len()
    }

    pub(crate) fn host_active_tasks(&self, host_id: HostId) -> usize {
        let state = self.state.lock().expect("sim core lock poisoned");
        state
            .tasks
            .values()
            .filter(|task| matches!(task.owner, Some((id, _)) if id == host_id))
            .count()
    }

    pub(crate) fn host_pending_timers(&self, host_id: HostId) -> usize {
        let state = self.state.lock().expect("sim core lock poisoned");
        state
            .timers
            .values()
            .filter(|timer| matches!(timer.owner, Some((id, _)) if id == host_id))
            .count()
    }

    pub(crate) fn record_trace(
        &self,
        host_id: Option<HostId>,
        kind: TraceEventKind,
        detail: impl Into<String>,
    ) {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        state.record_trace(host_id, kind, detail);
    }

    pub(crate) fn trace_len(&self) -> u64 {
        self.state
            .lock()
            .expect("sim core lock poisoned")
            .trace
            .len()
    }

    pub(crate) fn trace_events(&self) -> Vec<TraceEvent> {
        self.state
            .lock()
            .expect("sim core lock poisoned")
            .trace
            .events()
            .to_vec()
    }

    pub(crate) fn trace_fingerprint(&self) -> TraceFingerprint {
        self.state
            .lock()
            .expect("sim core lock poisoned")
            .trace
            .fingerprint()
    }

    pub(crate) fn register_host(&self, host_id: HostId, boot_generation: u64) {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        state
            .hosts
            .insert(host_id, HostExecState::new(boot_generation));
    }

    pub(crate) fn mark_host_stopped(&self, host_id: HostId) {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        if let Some(host) = state.hosts.get_mut(&host_id) {
            host.status = HostExecStatus::Stopped;
        }
    }

    /// Synchronously purge any leftover executor tasks, pending/frozen timers,
    /// and deferred ready wakeups belonging to `host_id` after its `TaskGroup`
    /// has been shut down.
    pub(crate) fn purge_host_state(&self, host_id: HostId) {
        let (dropped_futures, dropped_wakers) = {
            let mut state = self.state.lock().expect("sim core lock poisoned");

            if let Some(host) = state.hosts.get_mut(&host_id) {
                host.status = HostExecStatus::Stopped;
                host.frozen_timers.clear();
                host.deferred_ready_by_time.clear();
                host.deferred_ready_set.clear();
            }

            let task_ids: Vec<u64> = state
                .tasks
                .iter()
                .filter_map(|(&id, task)| match task.owner {
                    Some((owner_id, _)) if owner_id == host_id => Some(id),
                    _ => None,
                })
                .collect();

            let mut dropped_futures = Vec::with_capacity(task_ids.len());
            for task_id in task_ids {
                if let Some(task) = state.tasks.remove(&task_id) {
                    if let Some(key) = task.scheduled_key {
                        state.events.remove(&key);
                    }
                    state.record_trace(
                        Some(host_id),
                        TraceEventKind::TaskCancelled,
                        format!("task={task_id}"),
                    );
                    if let Some(fut) = task.future {
                        dropped_futures.push(fut);
                    }
                }
            }

            let timer_ids: Vec<u64> = state
                .timers
                .iter()
                .filter_map(|(&id, timer)| match timer.owner {
                    Some((owner_id, _)) if owner_id == host_id => Some(id),
                    _ => None,
                })
                .collect();

            let mut dropped_wakers = Vec::with_capacity(timer_ids.len());
            for timer_id in timer_ids {
                if let Some(entry) = state.timers.remove(&timer_id) {
                    state.events.remove(&entry.event_key);
                    state.record_trace(
                        Some(host_id),
                        TraceEventKind::TimerCancelled,
                        format!("timer={timer_id}"),
                    );
                    dropped_wakers.push(entry.waker);
                }
            }

            (dropped_futures, dropped_wakers)
        };

        drop(dropped_futures);
        drop(dropped_wakers);
    }

    pub(crate) fn sleep_host(&self, host_id: HostId) {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        let Some(boot_gen) = state.hosts.get(&host_id).map(|h| h.boot_generation) else {
            return;
        };

        // Collect currently queued ready tasks for this host in deterministic
        // `(time_ns, seq)` order and move them into `deferred_ready`.
        let mut queued_tasks: Vec<((u64, u64), u64)> = state
            .tasks
            .iter()
            .filter_map(|(&task_id, task)| {
                if task.owner == Some((host_id, boot_gen)) {
                    task.scheduled_key.map(|key| (key, task_id))
                } else {
                    None
                }
            })
            .collect();
        queued_tasks.sort_unstable();

        for (key, task_id) in &queued_tasks {
            state.events.remove(key);
            if let Some(task) = state.tasks.get_mut(task_id) {
                task.scheduled_key = None;
            }
        }

        // Collect currently active timers for this host and park them in
        // `frozen_timers` so sleeping hosts generate zero events until wake.
        let mut active_timers: Vec<((u64, u64), u64)> = state
            .timers
            .iter()
            .filter_map(|(&timer_id, entry)| {
                if entry.owner == Some((host_id, boot_gen)) {
                    Some((entry.event_key, timer_id))
                } else {
                    None
                }
            })
            .collect();
        active_timers.sort_unstable();

        for (key, _) in &active_timers {
            state.events.remove(key);
        }

        if let Some(host) = state.hosts.get_mut(&host_id) {
            host.status = HostExecStatus::Sleeping;
            for ((time_ns, seq), task_id) in queued_tasks {
                host.defer_task(time_ns, seq, task_id);
            }
            for (key, timer_id) in active_timers {
                host.frozen_timers.insert(key, timer_id);
            }
        }
    }

    pub(crate) fn wake_host(&self, host_id: HostId) {
        enum WakeItem {
            Timer(Waker),
            Task(u64),
        }

        let wake_items = {
            let mut state = self.state.lock().expect("sim core lock poisoned");
            let now = state.now;

            let (frozen_timers, deferred_tasks) = {
                let Some(host) = state.hosts.get_mut(&host_id) else {
                    return;
                };
                host.status = HostExecStatus::Running;
                let timers = core::mem::take(&mut host.frozen_timers);
                let deferred_by_time = core::mem::take(&mut host.deferred_ready_by_time);
                let deferred_set = core::mem::take(&mut host.deferred_ready_set);
                let live_deferred: Vec<((u64, u64), u64)> = deferred_by_time
                    .into_iter()
                    .filter(|(_, id)| deferred_set.contains(id))
                    .collect();
                (timers, live_deferred)
            };

            let mut ordered: BTreeMap<(u64, u64, u8), WakeItem> = BTreeMap::new();

            // Restore parked timers: future timers return to their original
            // `(deadline, seq)`; expired timers fire in exact chronological
            // order interleaved with any deferred task wakeups.
            for (orig_key, timer_id) in frozen_timers {
                let Some(deadline) = state.timers.get(&timer_id).map(|t| t.deadline) else {
                    continue;
                };
                if deadline <= now {
                    if let Some(entry) = state.timers.remove(&timer_id) {
                        state.record_trace(
                            entry.owner.map(|(id, _)| id),
                            TraceEventKind::TimerFired,
                            format!("timer={timer_id}"),
                        );
                        ordered.insert((orig_key.0, orig_key.1, 0), WakeItem::Timer(entry.waker));
                    }
                } else {
                    state
                        .events
                        .insert(orig_key, ScheduledEvent::Timer { timer_id });
                }
            }

            for (wake_key, task_id) in deferred_tasks {
                ordered.insert((wake_key.0, wake_key.1, 1), WakeItem::Task(task_id));
            }

            ordered.into_values().collect::<Vec<_>>()
        };

        // Invoke timer wakers and reschedule deferred tasks outside the lock so
        // every ready task enters `events` at `now` in exact chronological order
        // (and remains eligible for seeded Chaos tie-breaking).
        for item in wake_items {
            match item {
                WakeItem::Timer(waker) => waker.wake(),
                WakeItem::Task(task_id) => self.wake_task(task_id),
            }
        }
    }

    pub(crate) fn schedule_action_at(&self, at: InstantNs) -> Result<EventId, SimError> {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        if at < state.now {
            return Err(SimError::TimeMovedBackwards {
                current: state.now,
                requested: at,
            });
        }
        let event_id = state.alloc_event_id();
        let seq = state.alloc_seq();
        let key = (at.as_nanos(), seq);
        state.action_keys.insert(event_id, key);
        state
            .events
            .insert(key, ScheduledEvent::Action { event_id });
        Ok(EventId(event_id))
    }

    pub(crate) fn cancel_action(&self, event_id: EventId) -> bool {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        if let Some(key) = state.action_keys.remove(&event_id.0) {
            state.events.remove(&key);
            true
        } else {
            false
        }
    }

    pub(crate) fn schedule_callback_at(
        &self,
        at: InstantNs,
        callback: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<EventId, SimError> {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        if at < state.now {
            return Err(SimError::TimeMovedBackwards {
                current: state.now,
                requested: at,
            });
        }
        let event_id = state.alloc_event_id();
        let seq = state.alloc_seq();
        let key = (at.as_nanos(), seq);
        state.callbacks.insert(
            event_id,
            CallbackEntry {
                event_key: key,
                callback,
            },
        );
        state
            .events
            .insert(key, ScheduledEvent::Callback { event_id });
        Ok(EventId(event_id))
    }

    pub(crate) fn cancel_callback(&self, event_id: EventId) -> bool {
        let dropped = {
            let mut state = self.state.lock().expect("sim core lock poisoned");
            if let Some(entry) = state.callbacks.remove(&event_id.0) {
                state.events.remove(&entry.event_key);
                Some(entry.callback)
            } else {
                None
            }
        };
        let existed = dropped.is_some();
        drop(dropped);
        existed
    }

    pub(crate) fn advance_clock_to(&self, target: InstantNs) -> Result<(), SimError> {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        if target < state.now {
            return Err(SimError::TimeMovedBackwards {
                current: state.now,
                requested: target,
            });
        }
        state.now = target;
        Ok(())
    }

    pub(crate) fn pop_next_work(&self, limit: Option<InstantNs>) -> Result<PoppedWork, SimError> {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        let Some((&(first_time_ns, first_seq), _)) = state.events.first_key_value() else {
            return Ok(PoppedWork::Empty);
        };
        if let Some(max_time) = limit
            && first_time_ns > max_time.as_nanos()
        {
            return Ok(PoppedWork::BeyondLimit);
        }
        if let Some(step_limit) = state.max_steps
            && state.total_steps >= step_limit
        {
            return Err(SimError::StepLimitExceeded { limit: step_limit });
        }

        state.now = InstantNs::from_nanos(first_time_ns);
        let chosen_key = state.pick_next_event_key(first_time_ns, first_seq);
        let event = state
            .events
            .remove(&chosen_key)
            .expect("chosen event key must exist in queue");
        state.total_steps = state
            .total_steps
            .checked_add(1)
            .expect("simulation total step counter exhausted");

        match event {
            ScheduledEvent::PollTask { task_id } => {
                let Some(task) = state.tasks.get_mut(&task_id) else {
                    return Ok(PoppedWork::Skipped);
                };
                task.scheduled_key = None;
                let Some(future) = task.future.take() else {
                    return Ok(PoppedWork::Skipped);
                };
                Ok(PoppedWork::PollTask { task_id, future })
            }
            ScheduledEvent::Timer { timer_id } => {
                let Some(entry) = state.timers.remove(&timer_id) else {
                    return Ok(PoppedWork::Skipped);
                };
                state.record_trace(
                    entry.owner.map(|(id, _)| id),
                    TraceEventKind::TimerFired,
                    format!("timer={timer_id}"),
                );
                Ok(PoppedWork::Wake(entry.waker))
            }
            ScheduledEvent::Callback { event_id } => {
                let Some(entry) = state.callbacks.remove(&event_id) else {
                    return Ok(PoppedWork::Skipped);
                };
                Ok(PoppedWork::Callback(entry.callback))
            }
            ScheduledEvent::Action { event_id } => {
                state.action_keys.remove(&event_id);
                Ok(PoppedWork::Action(EventId(event_id)))
            }
        }
    }

    pub(crate) fn poll_task(self: &Arc<Self>, task_id: u64, mut future: BoxFuture<'static, ()>) {
        let waker = Waker::from(Arc::new(SimTaskWaker {
            task_id,
            core: Arc::clone(self),
        }));
        let mut cx = Context::from_waker(&waker);

        let mut panic_guard = TaskPanicGuard {
            core: self,
            task_id,
            armed: true,
        };
        let poll_res = future.as_mut().poll(&mut cx);
        panic_guard.armed = false;
        drop(panic_guard);

        match poll_res {
            Poll::Ready(()) => {
                // Drop future outside the mutex so any Drop impls (timers,
                // permits, wakers) execute re-entrantly without deadlocking.
                drop(future);
                let mut state = self.state.lock().expect("sim core lock poisoned");
                if let Some(task) = state.tasks.remove(&task_id) {
                    if let Some(key) = task.scheduled_key {
                        state.events.remove(&key);
                    }
                    if let Some((host_id, _)) = task.owner
                        && let Some(host) = state.hosts.get_mut(&host_id)
                    {
                        host.deferred_ready_set.remove(&task_id);
                    }
                    state.record_trace(
                        task.owner.map(|(id, _)| id),
                        TraceEventKind::TaskCompleted,
                        format!("task={task_id}"),
                    );
                }
            }
            Poll::Pending => {
                let dropped_future = {
                    let mut state = self.state.lock().expect("sim core lock poisoned");
                    let Some(owner) = state.tasks.get(&task_id).map(|t| t.owner) else {
                        // Task was aborted re-entrantly while polling.
                        drop(state);
                        drop(future);
                        return;
                    };

                    if state.owner_is_stopped(owner) {
                        if let Some(task) = state.tasks.remove(&task_id)
                            && let Some(key) = task.scheduled_key
                        {
                            state.events.remove(&key);
                        }
                        Some(future)
                    } else {
                        let is_sleeping =
                            state.host_status_for(owner) == Some(HostExecStatus::Sleeping);
                        let mut defer_for_host = None;
                        if let Some(task) = state.tasks.get_mut(&task_id) {
                            task.future = Some(future);
                            if is_sleeping
                                && let Some(key) = task.scheduled_key.take()
                                && let Some((host_id, _)) = owner
                            {
                                state.events.remove(&key);
                                defer_for_host = Some((host_id, key));
                            }
                        }
                        if let Some((host_id, (time_ns, seq))) = defer_for_host
                            && let Some(host) = state.hosts.get_mut(&host_id)
                        {
                            host.defer_task(time_ns, seq, task_id);
                        }
                        None
                    }
                };
                drop(dropped_future);
            }
        }
    }

    pub(crate) fn shutdown_all(&self) {
        let (dropped_futures, dropped_wakers, dropped_callbacks) = {
            let mut state = self.state.lock().expect("sim core lock poisoned");
            state.shutdown = true;
            state.events.clear();
            state.action_keys.clear();
            for host in state.hosts.values_mut() {
                host.status = HostExecStatus::Stopped;
                host.frozen_timers.clear();
                host.deferred_ready_by_time.clear();
                host.deferred_ready_set.clear();
            }
            let tasks = core::mem::take(&mut state.tasks);
            let timers = core::mem::take(&mut state.timers);
            let callbacks = core::mem::take(&mut state.callbacks);
            (
                tasks
                    .into_values()
                    .filter_map(|t| t.future)
                    .collect::<Vec<_>>(),
                timers.into_values().map(|t| t.waker).collect::<Vec<_>>(),
                callbacks
                    .into_values()
                    .map(|c| c.callback)
                    .collect::<Vec<_>>(),
            )
        };
        drop(dropped_futures);
        drop(dropped_wakers);
        drop(dropped_callbacks);
    }

    fn spawn_for_owner(
        self: &Arc<Self>,
        owner: Option<HostExecKey>,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        let result = {
            let mut state = self.state.lock().expect("sim core lock poisoned");
            if state.owner_is_stopped(owner) {
                Err(future)
            } else {
                let task_id = state.alloc_task_id();
                let is_sleeping = state.host_status_for(owner) == Some(HostExecStatus::Sleeping);
                let seq = state.alloc_seq();
                let now_ns = state.now.as_nanos();
                let scheduled_key = if is_sleeping {
                    if let Some((host_id, _)) = owner
                        && let Some(host) = state.hosts.get_mut(&host_id)
                    {
                        host.defer_task(now_ns, seq, task_id);
                    }
                    None
                } else {
                    let key = (now_ns, seq);
                    state
                        .events
                        .insert(key, ScheduledEvent::PollTask { task_id });
                    Some(key)
                };

                state.tasks.insert(
                    task_id,
                    ExecTask {
                        future: Some(future),
                        scheduled_key,
                        owner,
                    },
                );
                state.record_trace(
                    owner.map(|(id, _)| id),
                    TraceEventKind::TaskSpawned,
                    format!("task={task_id}"),
                );
                Ok(task_id)
            }
        };

        match result {
            Ok(task_id) => Ok(Box::new(SimAbortHandle {
                task_id,
                core: Arc::clone(self),
            })),
            Err(rejected_future) => {
                drop(rejected_future);
                Err(SpawnError::Closed)
            }
        }
    }

    fn wake_task(&self, task_id: u64) {
        let mut state = self.state.lock().expect("sim core lock poisoned");
        let Some((already_scheduled, owner)) = state
            .tasks
            .get(&task_id)
            .map(|t| (t.scheduled_key.is_some(), t.owner))
        else {
            // Task was already aborted or completed: zero ghost wakeups.
            return;
        };
        if already_scheduled || state.owner_is_stopped(owner) {
            return;
        }
        if state.host_status_for(owner) == Some(HostExecStatus::Sleeping) {
            if let Some((host_id, _)) = owner {
                let already_deferred = state
                    .hosts
                    .get(&host_id)
                    .is_some_and(|h| h.deferred_ready_set.contains(&task_id));
                if !already_deferred {
                    let now_ns = state.now.as_nanos();
                    let seq = state.alloc_seq();
                    if let Some(host) = state.hosts.get_mut(&host_id) {
                        host.defer_task(now_ns, seq, task_id);
                    }
                }
            }
            return;
        }

        let seq = state.alloc_seq();
        let key = (state.now.as_nanos(), seq);
        if let Some(task) = state.tasks.get_mut(&task_id) {
            task.scheduled_key = Some(key);
        }
        state
            .events
            .insert(key, ScheduledEvent::PollTask { task_id });
    }

    fn abort_task(&self, task_id: u64) {
        let dropped_future = {
            let mut state = self.state.lock().expect("sim core lock poisoned");
            if let Some(task) = state.tasks.remove(&task_id) {
                if let Some(key) = task.scheduled_key {
                    state.events.remove(&key);
                }
                if let Some((host_id, _)) = task.owner
                    && let Some(host) = state.hosts.get_mut(&host_id)
                {
                    host.deferred_ready_set.remove(&task_id);
                }
                state.record_trace(
                    task.owner.map(|(id, _)| id),
                    TraceEventKind::TaskCancelled,
                    format!("task={task_id}"),
                );
                task.future
            } else {
                None
            }
        };
        drop(dropped_future);
    }
}

struct TaskPanicGuard<'a> {
    core: &'a Arc<SimCore>,
    task_id: u64,
    armed: bool,
}

impl Drop for TaskPanicGuard<'_> {
    fn drop(&mut self) {
        if self.armed
            && let Ok(mut state) = self.core.state.lock()
            && let Some(task) = state.tasks.remove(&self.task_id)
        {
            if let Some(key) = task.scheduled_key {
                state.events.remove(&key);
            }
            if let Some((host_id, _)) = task.owner
                && let Some(host) = state.hosts.get_mut(&host_id)
            {
                host.deferred_ready_set.remove(&self.task_id);
            }
        }
    }
}

struct SimTaskWaker {
    task_id: u64,
    core: Arc<SimCore>,
}

impl Wake for SimTaskWaker {
    fn wake(self: Arc<Self>) {
        self.core.wake_task(self.task_id);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.core.wake_task(self.task_id);
    }
}

struct SimAbortHandle {
    task_id: u64,
    core: Arc<SimCore>,
}

impl TaskAbortHandle for SimAbortHandle {
    fn abort(&self) {
        self.core.abort_task(self.task_id);
    }
}

/// Low-level [`TaskSpawner`] wired into each host's [`collective_runtime::TaskGroup`]
/// (or the scenario task group).
#[derive(Clone)]
pub(crate) struct SimTaskSpawner {
    core: Arc<SimCore>,
    owner: Option<HostExecKey>,
}

impl SimTaskSpawner {
    pub(crate) fn new(core: Arc<SimCore>, owner: Option<HostExecKey>) -> Self {
        Self { core, owner }
    }
}

impl TaskSpawner for SimTaskSpawner {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        self.core.spawn_for_owner(self.owner, future)
    }
}

/// Simulated monotonic [`Clock`] backed by the deterministic discrete-event
/// queue and anchored to an optional fixed scenario [`WallClockEpoch`]
/// (ADR 0005).
#[derive(Clone)]
pub struct SimClock {
    core: Arc<SimCore>,
    owner: Option<HostExecKey>,
}

impl fmt::Debug for SimClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimClock")
            .field("now", &self.now())
            .field("owner_host", &self.owner.map(|(id, _)| id))
            .finish()
    }
}

impl SimClock {
    pub(crate) fn new(core: Arc<SimCore>, owner: Option<HostExecKey>) -> Self {
        Self { core, owner }
    }
}

impl Clock for SimClock {
    fn now(&self) -> InstantNs {
        self.core.now()
    }

    fn sleep_until(&self, deadline: InstantNs) -> BoxFuture<'_, ()> {
        Box::pin(SimSleep {
            core: Arc::clone(&self.core),
            owner: self.owner,
            deadline,
            timer_id: None,
        })
    }

    fn display_wall_time(&self) -> Option<WallTimeNs> {
        self.core.display_wall_time()
    }
}

struct SimSleep {
    core: Arc<SimCore>,
    owner: Option<HostExecKey>,
    deadline: InstantNs,
    timer_id: Option<u64>,
}

impl Future for SimSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let (poll_res, displaced_waker) = {
            let mut state = this.core.state.lock().expect("sim core lock poisoned");

            // Never fire a ghost completion if the owning host boot generation
            // was stopped, crashed, or departed.
            if state.owner_is_stopped(this.owner) {
                let old_waker = if let Some(timer_id) = this.timer_id.take() {
                    if let Some(entry) = state.timers.remove(&timer_id) {
                        state.events.remove(&entry.event_key);
                        if let Some((host_id, _)) = entry.owner
                            && let Some(host) = state.hosts.get_mut(&host_id)
                        {
                            host.frozen_timers.remove(&entry.event_key);
                        }
                        Some(entry.waker)
                    } else {
                        None
                    }
                } else {
                    None
                };
                (Poll::Pending, old_waker)
            } else if this.deadline <= state.now {
                let old_waker = if let Some(timer_id) = this.timer_id.take() {
                    if let Some(entry) = state.timers.remove(&timer_id) {
                        state.events.remove(&entry.event_key);
                        if let Some((host_id, _)) = entry.owner
                            && let Some(host) = state.hosts.get_mut(&host_id)
                        {
                            host.frozen_timers.remove(&entry.event_key);
                        }
                        Some(entry.waker)
                    } else {
                        None
                    }
                } else {
                    None
                };
                (Poll::Ready(()), old_waker)
            } else if let Some(timer_id) = this.timer_id {
                let old_waker = if let Some(entry) = state.timers.get_mut(&timer_id) {
                    Some(core::mem::replace(&mut entry.waker, cx.waker().clone()))
                } else {
                    None
                };
                (Poll::Pending, old_waker)
            } else {
                let timer_id = state.alloc_timer_id();
                let seq = state.alloc_seq();
                let event_key = (this.deadline.as_nanos(), seq);
                let is_sleeping =
                    state.host_status_for(this.owner) == Some(HostExecStatus::Sleeping);

                state.timers.insert(
                    timer_id,
                    TimerEntry {
                        deadline: this.deadline,
                        event_key,
                        waker: cx.waker().clone(),
                        owner: this.owner,
                    },
                );

                if is_sleeping {
                    if let Some((host_id, _)) = this.owner
                        && let Some(host) = state.hosts.get_mut(&host_id)
                    {
                        host.frozen_timers.insert(event_key, timer_id);
                    }
                } else {
                    state
                        .events
                        .insert(event_key, ScheduledEvent::Timer { timer_id });
                }

                state.record_trace(
                    this.owner.map(|(id, _)| id),
                    TraceEventKind::TimerScheduled,
                    format!("timer={timer_id} deadline_ns={}", this.deadline.as_nanos()),
                );
                this.timer_id = Some(timer_id);
                (Poll::Pending, None)
            }
        };

        drop(displaced_waker);
        poll_res
    }
}

impl Drop for SimSleep {
    fn drop(&mut self) {
        let Some(timer_id) = self.timer_id.take() else {
            return;
        };
        let removed_waker = {
            let Ok(mut state) = self.core.state.lock() else {
                return;
            };
            if let Some(entry) = state.timers.remove(&timer_id) {
                state.events.remove(&entry.event_key);
                if let Some((host_id, _)) = entry.owner
                    && let Some(host) = state.hosts.get_mut(&host_id)
                {
                    host.frozen_timers.remove(&entry.event_key);
                }
                state.record_trace(
                    entry.owner.map(|(id, _)| id),
                    TraceEventKind::TimerCancelled,
                    format!("timer={timer_id}"),
                );
                Some(entry.waker)
            } else {
                None
            }
        };
        drop(removed_waker);
    }
}

/// Cloneable, `Send + Sync` discrete-event scheduler handle sharing the
/// simulator's `(virtual_time_ns, seq)` event queue and ordered trace log.
///
/// Used by scenario helpers and future simulated network transports to schedule
/// exact-nanosecond deliveries, cancel in-flight events, and emit structured
/// trace entries without holding `&mut Simulator`.
#[derive(Clone)]
pub struct SimScheduler {
    core: Arc<SimCore>,
}

impl fmt::Debug for SimScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimScheduler")
            .field("now", &self.now())
            .field("pending_events", &self.core.pending_events())
            .finish()
    }
}

impl SimScheduler {
    pub(crate) fn new(core: Arc<SimCore>) -> Self {
        Self { core }
    }

    /// Return the current monotonic simulation timestamp.
    #[must_use]
    pub fn now(&self) -> InstantNs {
        self.core.now()
    }

    /// Schedule a one-shot callback at exact monotonic timestamp `at`.
    ///
    /// # Errors
    ///
    /// Returns [`SimError::TimeMovedBackwards`] if `at < self.now()`.
    pub fn schedule_at<F>(&self, at: InstantNs, callback: F) -> Result<EventId, SimError>
    where
        F: FnOnce() + Send + 'static,
    {
        self.core.schedule_callback_at(at, Box::new(callback))
    }

    /// Schedule a one-shot callback after `delay` from [`Self::now`].
    #[must_use]
    pub fn schedule_after<F>(&self, delay: DurationNs, callback: F) -> EventId
    where
        F: FnOnce() + Send + 'static,
    {
        let at = self.now().saturating_add(delay);
        self.core
            .schedule_callback_at(at, Box::new(callback))
            .expect("saturating_add(delay) is never earlier than now")
    }

    /// Cancel a previously scheduled callback by [`EventId`].
    ///
    /// Returns `true` if the callback was pending and removed before firing.
    pub fn cancel_event(&self, event_id: EventId) -> bool {
        self.core.cancel_callback(event_id)
    }

    /// Record a structured event into the simulator's ordered trace log at the
    /// current monotonic simulation timestamp.
    pub fn record_trace(
        &self,
        host_id: Option<HostId>,
        kind: TraceEventKind,
        detail: impl Into<String>,
    ) {
        self.core.record_trace(host_id, kind, detail);
    }
}
