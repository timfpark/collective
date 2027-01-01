//! Cancellable FIFO directional access-link queues and pipelined wire-frame
//! delivery in exact integer nanoseconds (ADR 0005).
//!
//! Every simulated host owns separate uplink and downlink queues, and every
//! active Tor circuit owns separate forward and reverse queues.
//! Dropping or cancelling an in-flight transmission immediately cancels its
//! scheduled [`EventId`] and advances the next queued transfer with zero ghost
//! reservations.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_runtime::{CancellationToken, DurationNs, Either, InstantNs, select_biased};
use collective_transport::{OperationId, TransportError};

use crate::activity::UplinkCapture;
use crate::executor::{EventId, SimScheduler};
use crate::network::profile::{serialization_delay_ns, serialized_bytes_in};
use crate::network::telemetry::OutboundWireCounter;

/// Handle that cancels one [`LinkQueue`] transmission reservation on demand,
/// committing exact partial serialized bytes and promoting the next queued
/// transfer immediately.
pub(crate) struct LinkTxCancelHandle {
    queue: Arc<LinkQueue>,
    tx_id: u64,
}

impl LinkTxCancelHandle {
    pub(crate) fn cancel(self) {
        self.queue.cancel_tx(self.tx_id);
    }
}

/// Handle that cancels one scheduled [`NetworkDelay`] event on demand.
pub(crate) struct DelayCancelHandle {
    scheduler: SimScheduler,
    shared: Arc<Mutex<NetworkDelayState>>,
}

impl DelayCancelHandle {
    pub(crate) fn cancel(self) {
        let (event_id, waker) = {
            let Ok(mut state) = self.shared.lock() else {
                return;
            };
            state.cancelled = true;
            (state.event_id.take(), state.waker.take())
        };
        if let Some(id) = event_id {
            let _ = self.scheduler.cancel_event(id);
        }
        drop(waker);
    }
}

#[derive(Default)]
struct CancelTrackerInner {
    cancelled: bool,
    next_id: u64,
    tx_handles: BTreeMap<u64, LinkTxCancelHandle>,
    delay_handles: BTreeMap<u64, DelayCancelHandle>,
}

/// Network-owned cancellation group for in-flight link queue reservations and
/// propagation delays belonging to one active transfer.
///
/// Calling [`Self::cancel_all`] immediately releases queued/active link
/// reservations (committing partial serialized bytes at the disconnect instant)
/// and cancels scheduled propagation events even if the owning task is frozen
/// in laptop sleep or unpolled.
#[derive(Clone, Default)]
pub(crate) struct CancelTracker {
    inner: Arc<Mutex<CancelTrackerInner>>,
}

impl CancelTracker {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn register_tx(&self, handle: LinkTxCancelHandle) -> Option<u64> {
        let id = {
            let mut inner = self.inner.lock().expect("cancel tracker lock poisoned");
            if inner.cancelled {
                None
            } else {
                let id = inner.next_id;
                inner.next_id = inner
                    .next_id
                    .checked_add(1)
                    .expect("cancel tracker handle id exhausted");
                inner.tx_handles.insert(id, handle);
                return Some(id);
            }
        };
        handle.cancel();
        id
    }

    pub(crate) fn unregister_tx(&self, id: u64) {
        if let Ok(mut inner) = self.inner.lock() {
            let _ = inner.tx_handles.remove(&id);
        }
    }

    pub(crate) fn register_delay(&self, handle: DelayCancelHandle) -> Option<u64> {
        let id = {
            let mut inner = self.inner.lock().expect("cancel tracker lock poisoned");
            if inner.cancelled {
                None
            } else {
                let id = inner.next_id;
                inner.next_id = inner
                    .next_id
                    .checked_add(1)
                    .expect("cancel tracker handle id exhausted");
                inner.delay_handles.insert(id, handle);
                return Some(id);
            }
        };
        handle.cancel();
        id
    }

    pub(crate) fn unregister_delay(&self, id: u64) {
        if let Ok(mut inner) = self.inner.lock() {
            let _ = inner.delay_handles.remove(&id);
        }
    }

    pub(crate) fn cancel_all(&self) {
        let (tx_handles, delay_handles) = {
            let Ok(mut inner) = self.inner.lock() else {
                return;
            };
            inner.cancelled = true;
            let tx = core::mem::take(&mut inner.tx_handles);
            let delays = core::mem::take(&mut inner.delay_handles);
            (tx, delays)
        };
        for handle in tx_handles.into_values() {
            handle.cancel();
        }
        for handle in delay_handles.into_values() {
            handle.cancel();
        }
    }
}

struct ActiveTx {
    id: u64,
    bytes: u64,
    bits_per_sec: u64,
    started_at: InstantNs,
    event_id: EventId,
    finish_waker: Option<Waker>,
    tx_counter: Option<OutboundWireCounter>,
    op: Option<OperationId>,
    counter_scoped: bool,
}

impl ActiveTx {
    fn bytes_at(&self, now: InstantNs) -> u64 {
        serialized_bytes_in(
            now.saturating_duration_since(self.started_at),
            self.bits_per_sec,
            self.bytes,
        )
    }
}

struct WaitingTx {
    id: u64,
    queued_at: InstantNs,
    bytes: u64,
    bits_per_sec: u64,
    delay: DurationNs,
    start_waker: Waker,
    tx_counter: Option<OutboundWireCounter>,
    op: Option<OperationId>,
    counter_scoped: bool,
}

type ZeroDelayReadyEntry = (
    InstantNs,
    Option<OutboundWireCounter>,
    Option<OperationId>,
    bool,
);

struct LinkQueueState {
    next_tx_id: u64,
    completed_bytes: u64,
    settled_wait_ns: u128,
    capture: Option<Box<UplinkCapture>>,
    completed_bytes_by_op: BTreeMap<OperationId, u64>,
    completed_unscoped_bytes_by_op: BTreeMap<OperationId, u64>,
    active: Option<ActiveTx>,
    waiting: VecDeque<WaitingTx>,
    finished: BTreeMap<u64, InstantNs>,
    zero_delay_ready: BTreeMap<u64, ZeroDelayReadyEntry>,
}

impl LinkQueueState {
    fn record_completed_bytes(
        &mut self,
        started_at: InstantNs,
        bytes: u64,
        op: Option<&OperationId>,
        counter_scoped: bool,
    ) {
        self.completed_bytes = self.completed_bytes.saturating_add(bytes);
        if let Some(capture) = &mut self.capture {
            capture.sent(started_at, bytes);
        }
        if bytes > 0
            && let Some(op_id) = op
        {
            let entry = self.completed_bytes_by_op.entry(op_id.clone()).or_insert(0);
            *entry = entry.saturating_add(bytes);
            if !counter_scoped {
                let unscoped = self
                    .completed_unscoped_bytes_by_op
                    .entry(op_id.clone())
                    .or_insert(0);
                *unscoped = unscoped.saturating_add(bytes);
            }
        }
    }
}

/// Deterministic, strictly FIFO directional serialization queue backed by
/// [`SimScheduler`] (exact integer nanosecond math, zero floats).
pub(crate) struct LinkQueue {
    scheduler: SimScheduler,
    state: Mutex<LinkQueueState>,
}

impl LinkQueue {
    pub(crate) fn new(scheduler: SimScheduler) -> Arc<Self> {
        Arc::new(Self {
            scheduler,
            state: Mutex::new(LinkQueueState {
                next_tx_id: 0,
                completed_bytes: 0,
                settled_wait_ns: 0,
                capture: None,
                completed_bytes_by_op: BTreeMap::new(),
                completed_unscoped_bytes_by_op: BTreeMap::new(),
                active: None,
                waiting: VecDeque::new(),
                finished: BTreeMap::new(),
                zero_delay_ready: BTreeMap::new(),
            }),
        })
    }

    pub(crate) fn begin_capture(&self, capture: UplinkCapture) {
        self.state.lock().expect("link queue lock poisoned").capture = Some(Box::new(capture));
    }

    pub(super) fn set_online(&self, running: bool) {
        let mut state = self.state.lock().expect("link queue lock poisoned");
        if let Some(capture) = &mut state.capture {
            capture.set_online(self.scheduler.now(), running);
        }
    }

    pub(crate) fn take_capture(&self, now: InstantNs) -> Option<UplinkCapture> {
        let mut state = self.state.lock().expect("link queue lock poisoned");
        let mut capture = state.capture.take()?;
        if let Some(active) = &state.active {
            capture.sent(active.started_at, active.bytes_at(now));
        }
        Some(*capture)
    }

    pub(super) fn active_bytes_for(&self, counter: &OutboundWireCounter, now: InstantNs) -> u64 {
        let state = self.state.lock().expect("link queue lock poisoned");
        state
            .active
            .as_ref()
            .filter(|a| {
                a.tx_counter
                    .as_ref()
                    .is_some_and(|c| c.same_counter(counter))
            })
            .map_or(0, |a| a.bytes_at(now))
    }

    /// Include partial serialization and still-queued frames at the same cut.
    pub(crate) fn snapshot(&self, now: InstantNs) -> (u64, BTreeMap<OperationId, u64>, u128) {
        let state = self.state.lock().expect("link queue lock poisoned");
        let mut by_op = state.completed_bytes_by_op.clone();
        let active_bytes = state.active.as_ref().map_or(0, |a| {
            let partial = a.bytes_at(now);
            if partial > 0
                && let Some(op_id) = &a.op
            {
                let entry = by_op.entry(op_id.clone()).or_insert(0);
                *entry = entry.saturating_add(partial);
            }
            partial
        });
        let wait_ns = state.waiting.iter().fold(state.settled_wait_ns, |sum, tx| {
            sum + u128::from(now.saturating_duration_since(tx.queued_at).as_nanos())
        });
        (
            state.completed_bytes.saturating_add(active_bytes),
            by_op,
            wait_ns,
        )
    }

    /// Return exact per-[`OperationId`] bytes serialized onto this link up
    /// through the current monotonic simulation timestamp excluding calls
    /// initiated with an attached [`OutboundWireCounter`] (such as isolated
    /// reader-attempt traffic).
    pub(crate) fn serialized_unscoped_bytes_now_by_op(&self) -> BTreeMap<OperationId, u64> {
        let now = self.scheduler.now();
        let state = self.state.lock().expect("link queue lock poisoned");
        let mut by_op = state.completed_unscoped_bytes_by_op.clone();
        if let Some(a) = state.active.as_ref()
            && !a.counter_scoped
        {
            let partial = a.bytes_at(now);
            if partial > 0
                && let Some(op_id) = &a.op
            {
                let entry = by_op.entry(op_id.clone()).or_insert(0);
                *entry = entry.saturating_add(partial);
            }
        }
        by_op
    }

    /// Begin transmitting `bytes` at `bits_per_sec` once this transmission
    /// reaches the head of the FIFO queue, registering its cancellation handle
    /// with `tracker` when provided.
    ///
    /// Resolves to a [`StartedTx`] as soon as byte 0 enters the wire (which
    /// itself can be `.await`ed until the final byte finishes serializing).
    pub(crate) fn start_tracked(
        self: &Arc<Self>,
        bytes: u64,
        bits_per_sec: u64,
        tracker: Option<CancelTracker>,
        tx_counter: Option<OutboundWireCounter>,
        op: Option<OperationId>,
        counter_scoped: bool,
    ) -> StartTxFuture {
        let delay = serialization_delay_ns(bytes, bits_per_sec);
        StartTxFuture {
            queue: Arc::clone(self),
            bytes,
            bits_per_sec,
            delay,
            tx_id: None,
            tracker,
            tracker_id: None,
            tx_counter,
            op,
            counter_scoped,
        }
    }

    fn schedule_completion(self: &Arc<Self>, tx_id: u64, delay: DurationNs) -> EventId {
        let queue = Arc::clone(self);
        self.scheduler.schedule_after(delay, move || {
            queue.complete_active(tx_id);
        })
    }

    fn promote_next_locked(self: &Arc<Self>, state: &mut LinkQueueState, wakers: &mut Vec<Waker>) {
        let now = self.scheduler.now();
        while state.active.is_none() {
            let Some(next) = state.waiting.pop_front() else {
                break;
            };
            state.settled_wait_ns +=
                u128::from(now.saturating_duration_since(next.queued_at).as_nanos());
            if next.delay.is_zero() {
                // Defer committing `next.bytes` until `StartTxFuture::poll`
                // observes readiness so a simultaneous cancellation before poll
                // contributes zero bytes.
                state.zero_delay_ready.insert(
                    next.id,
                    (now, next.tx_counter, next.op, next.counter_scoped),
                );
                wakers.push(next.start_waker);
            } else {
                let event_id = self.schedule_completion(next.id, next.delay);
                state.active = Some(ActiveTx {
                    id: next.id,
                    bytes: next.bytes,
                    bits_per_sec: next.bits_per_sec,
                    started_at: now,
                    event_id,
                    finish_waker: None,
                    tx_counter: next.tx_counter,
                    op: next.op,
                    counter_scoped: next.counter_scoped,
                });
                wakers.push(next.start_waker);
                break;
            }
        }
    }

    fn complete_active(self: &Arc<Self>, tx_id: u64) {
        let wakers = {
            let mut state = self.state.lock().expect("link queue lock poisoned");
            if !state.active.as_ref().is_some_and(|a| a.id == tx_id) {
                return;
            }
            let active = state.active.take().expect("checked active tx must exist");
            state.record_completed_bytes(
                active.started_at,
                active.bytes,
                active.op.as_ref(),
                active.counter_scoped,
            );
            if let Some(counter) = &active.tx_counter {
                counter.add_tx(active.bytes);
            }
            state.finished.insert(tx_id, active.started_at);
            let mut wakers = Vec::new();
            if let Some(waker) = active.finish_waker {
                wakers.push(waker);
            }
            self.promote_next_locked(&mut state, &mut wakers);
            wakers
        };

        for waker in wakers {
            waker.wake();
        }
    }

    pub(crate) fn cancel_tx(self: &Arc<Self>, tx_id: u64) {
        let now = self.scheduler.now();
        let (cancelled_event, dropped_waker, wakers_to_wake) = {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            if state.finished.remove(&tx_id).is_some()
                || state.zero_delay_ready.remove(&tx_id).is_some()
            {
                (None, None, Vec::new())
            } else if state.active.as_ref().is_some_and(|a| a.id == tx_id) {
                let active = state.active.take().expect("checked active tx must exist");
                let partial = active.bytes_at(now);
                state.record_completed_bytes(
                    active.started_at,
                    partial,
                    active.op.as_ref(),
                    active.counter_scoped,
                );
                if let Some(counter) = &active.tx_counter {
                    counter.add_tx(partial);
                }
                let mut wake_list = Vec::new();
                self.promote_next_locked(&mut state, &mut wake_list);
                (Some(active.event_id), active.finish_waker, wake_list)
            } else if let Some(pos) = state.waiting.iter().position(|w| w.id == tx_id) {
                let removed = state.waiting.remove(pos).expect("position must exist");
                state.settled_wait_ns +=
                    u128::from(now.saturating_duration_since(removed.queued_at).as_nanos());
                (None, Some(removed.start_waker), Vec::new())
            } else {
                (None, None, Vec::new())
            }
        };

        if let Some(event_id) = cancelled_event {
            let _ = self.scheduler.cancel_event(event_id);
        }
        drop(dropped_waker);
        for waker in wakers_to_wake {
            waker.wake();
        }
    }
}

/// Future waiting for a transmission to reach the head of its [`LinkQueue`]
/// and begin serializing onto the wire.
pub(crate) struct StartTxFuture {
    queue: Arc<LinkQueue>,
    bytes: u64,
    bits_per_sec: u64,
    delay: DurationNs,
    tx_id: Option<u64>,
    tracker: Option<CancelTracker>,
    tracker_id: Option<u64>,
    tx_counter: Option<OutboundWireCounter>,
    op: Option<OperationId>,
    counter_scoped: bool,
}

impl StartTxFuture {
    fn unregister_tracker(&mut self) {
        if let (Some(tracker), Some(id)) = (self.tracker.as_ref(), self.tracker_id.take()) {
            tracker.unregister_tx(id);
        }
    }
}

impl Future for StartTxFuture {
    type Output = StartedTx;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let now = this.queue.scheduler.now();
        let (result, displaced_waker, register_tx_id) = {
            let mut state = this.queue.state.lock().expect("link queue lock poisoned");
            if let Some(id) = this.tx_id {
                if let Some((started_at, tx_counter, op, counter_scoped)) =
                    state.zero_delay_ready.remove(&id)
                {
                    state.record_completed_bytes(now, this.bytes, op.as_ref(), counter_scoped);
                    if let Some(counter) = &tx_counter {
                        counter.add_tx(this.bytes);
                    }
                    this.tx_id = None;
                    (
                        Poll::Ready(StartedTx::already_done(Arc::clone(&this.queue), started_at)),
                        None,
                        None,
                    )
                } else if let Some(started_at) = state.finished.remove(&id) {
                    this.tx_id = None;
                    (
                        Poll::Ready(StartedTx::already_done(Arc::clone(&this.queue), started_at)),
                        None,
                        None,
                    )
                } else if let Some(active) = state.active.as_ref().filter(|a| a.id == id) {
                    let started_at = active.started_at;
                    this.tx_id = None;
                    (
                        Poll::Ready(StartedTx::active(
                            Arc::clone(&this.queue),
                            id,
                            started_at,
                            this.tracker.clone(),
                            this.tracker_id.take(),
                        )),
                        None,
                        None,
                    )
                } else if let Some(entry) = state.waiting.iter_mut().find(|w| w.id == id) {
                    let old = core::mem::replace(&mut entry.start_waker, cx.waker().clone());
                    (Poll::Pending, Some(old), None)
                } else {
                    this.tx_id = None;
                    (
                        Poll::Ready(StartedTx::cancelled(Arc::clone(&this.queue), now)),
                        None,
                        None,
                    )
                }
            } else {
                let id = state.next_tx_id;
                state.next_tx_id = state
                    .next_tx_id
                    .checked_add(1)
                    .expect("link queue transmission counter exhausted");

                let tx_counter = this.tx_counter.take();
                let op = this.op.take();
                let counter_scoped = this.counter_scoped;
                if state.active.is_none() && state.waiting.is_empty() {
                    if this.delay.is_zero() {
                        state.record_completed_bytes(now, this.bytes, op.as_ref(), counter_scoped);
                        if let Some(counter) = &tx_counter {
                            counter.add_tx(this.bytes);
                        }
                        (
                            Poll::Ready(StartedTx::already_done(Arc::clone(&this.queue), now)),
                            None,
                            None,
                        )
                    } else {
                        let event_id = this.queue.schedule_completion(id, this.delay);
                        state.active = Some(ActiveTx {
                            id,
                            bytes: this.bytes,
                            bits_per_sec: this.bits_per_sec,
                            started_at: now,
                            event_id,
                            finish_waker: None,
                            tx_counter,
                            op,
                            counter_scoped,
                        });
                        (
                            Poll::Ready(StartedTx::active(
                                Arc::clone(&this.queue),
                                id,
                                now,
                                this.tracker.clone(),
                                None,
                            )),
                            None,
                            Some(id),
                        )
                    }
                } else {
                    state.waiting.push_back(WaitingTx {
                        id,
                        queued_at: now,
                        bytes: this.bytes,
                        bits_per_sec: this.bits_per_sec,
                        delay: this.delay,
                        start_waker: cx.waker().clone(),
                        tx_counter,
                        op,
                        counter_scoped,
                    });
                    this.tx_id = Some(id);
                    (Poll::Pending, None, Some(id))
                }
            }
        };

        drop(displaced_waker);

        if let Some(new_tx_id) = register_tx_id
            && let Some(tracker) = &this.tracker
        {
            let handle = LinkTxCancelHandle {
                queue: Arc::clone(&this.queue),
                tx_id: new_tx_id,
            };
            let registered = tracker.register_tx(handle);
            match result {
                Poll::Ready(mut started) => {
                    if registered.is_none() {
                        started.done = true;
                        started.cancelled = true;
                    } else {
                        started.tracker_id = registered;
                    }
                    return Poll::Ready(started);
                }
                Poll::Pending => {
                    this.tracker_id = registered;
                    return Poll::Pending;
                }
            }
        }

        if let Poll::Ready(ref started) = result
            && started.done
        {
            this.unregister_tracker();
        }

        result
    }
}

impl Drop for StartTxFuture {
    fn drop(&mut self) {
        self.unregister_tracker();
        if let Some(id) = self.tx_id.take() {
            self.queue.cancel_tx(id);
        }
    }
}

/// Active serialization reservation on a [`LinkQueue`].
///
/// Dropping before completion immediately cancels the scheduled [`EventId`],
/// commits partial serialized bytes, and starts the next queued waiter.
pub(crate) struct StartedTx {
    queue: Arc<LinkQueue>,
    tx_id: u64,
    started_at: InstantNs,
    done: bool,
    cancelled: bool,
    tracker: Option<CancelTracker>,
    tracker_id: Option<u64>,
}

impl StartedTx {
    fn already_done(queue: Arc<LinkQueue>, started_at: InstantNs) -> Self {
        Self {
            queue,
            tx_id: 0,
            started_at,
            done: true,
            cancelled: false,
            tracker: None,
            tracker_id: None,
        }
    }

    fn cancelled(queue: Arc<LinkQueue>, now: InstantNs) -> Self {
        Self {
            queue,
            tx_id: 0,
            started_at: now,
            done: true,
            cancelled: true,
            tracker: None,
            tracker_id: None,
        }
    }

    fn active(
        queue: Arc<LinkQueue>,
        tx_id: u64,
        started_at: InstantNs,
        tracker: Option<CancelTracker>,
        tracker_id: Option<u64>,
    ) -> Self {
        Self {
            queue,
            tx_id,
            started_at,
            done: false,
            cancelled: false,
            tracker,
            tracker_id,
        }
    }

    pub(crate) fn started_at(&self) -> InstantNs {
        self.started_at
    }

    pub(crate) fn was_cancelled(&self) -> bool {
        self.cancelled
    }

    fn unregister_tracker(&mut self) {
        if let (Some(tracker), Some(id)) = (self.tracker.as_ref(), self.tracker_id.take()) {
            tracker.unregister_tx(id);
        }
    }
}

impl Future for StartedTx {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if this.done {
            this.unregister_tracker();
            return Poll::Ready(());
        }
        let (result, displaced_waker) = {
            let mut state = this.queue.state.lock().expect("link queue lock poisoned");
            if state.finished.remove(&this.tx_id).is_some() {
                this.done = true;
                (Poll::Ready(()), None)
            } else if let Some(active) = state.active.as_mut()
                && active.id == this.tx_id
            {
                let old = active.finish_waker.replace(cx.waker().clone());
                (Poll::Pending, old)
            } else {
                this.done = true;
                (Poll::Ready(()), None)
            }
        };
        drop(displaced_waker);
        if this.done {
            this.unregister_tracker();
        }
        result
    }
}

impl Drop for StartedTx {
    fn drop(&mut self) {
        self.unregister_tracker();
        if !self.done {
            self.done = true;
            self.queue.cancel_tx(self.tx_id);
        }
    }
}

/// Separate per-host directional access-link queues (uplink and downlink).
#[derive(Clone)]
pub(crate) struct HostLinkQueues {
    pub(crate) uplink: Arc<LinkQueue>,
    pub(crate) downlink: Arc<LinkQueue>,
}

impl HostLinkQueues {
    pub(crate) fn new(scheduler: SimScheduler) -> Self {
        Self {
            uplink: LinkQueue::new(scheduler.clone()),
            downlink: LinkQueue::new(scheduler),
        }
    }
}

/// Cancellable network-owned delay backed by [`SimScheduler`] (independent of
/// host sleep-frozen clocks and excluded from host timer counts).
pub(crate) struct NetworkDelay {
    scheduler: SimScheduler,
    delay: DurationNs,
    scheduled: bool,
    shared: Arc<Mutex<NetworkDelayState>>,
    tracker: Option<CancelTracker>,
    tracker_id: Option<u64>,
}

struct NetworkDelayState {
    fired: bool,
    cancelled: bool,
    event_id: Option<EventId>,
    waker: Option<Waker>,
}

impl NetworkDelay {
    pub(crate) fn new_tracked(
        scheduler: SimScheduler,
        delay: DurationNs,
        tracker: Option<CancelTracker>,
    ) -> Self {
        Self {
            scheduler,
            delay,
            scheduled: false,
            shared: Arc::new(Mutex::new(NetworkDelayState {
                fired: delay.is_zero(),
                cancelled: false,
                event_id: None,
                waker: None,
            })),
            tracker,
            tracker_id: None,
        }
    }

    fn unregister_tracker(&mut self) {
        if let (Some(tracker), Some(id)) = (self.tracker.as_ref(), self.tracker_id.take()) {
            tracker.unregister_delay(id);
        }
    }
}

impl Future for NetworkDelay {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let (done, displaced_waker) = {
            let mut state = this.shared.lock().expect("network delay lock poisoned");
            if state.fired || state.cancelled {
                (true, state.waker.take())
            } else {
                let old = state.waker.replace(cx.waker().clone());
                (false, old)
            }
        };
        drop(displaced_waker);

        if done {
            this.unregister_tracker();
            return Poll::Ready(());
        }

        if !this.scheduled {
            this.scheduled = true;
            let shared = Arc::clone(&this.shared);
            let event_id = this.scheduler.schedule_after(this.delay, move || {
                let waker = {
                    let mut state = shared.lock().expect("network delay lock poisoned");
                    state.event_id = None;
                    state.fired = true;
                    state.waker.take()
                };
                if let Some(w) = waker {
                    w.wake();
                }
            });
            let already_done = {
                let mut state = this.shared.lock().expect("network delay lock poisoned");
                if state.fired || state.cancelled {
                    true
                } else {
                    state.event_id = Some(event_id);
                    false
                }
            };
            if already_done {
                let _ = this.scheduler.cancel_event(event_id);
                return Poll::Ready(());
            }
            if let Some(tracker) = &this.tracker {
                this.tracker_id = tracker.register_delay(DelayCancelHandle {
                    scheduler: this.scheduler.clone(),
                    shared: Arc::clone(&this.shared),
                });
            }
        }

        Poll::Pending
    }
}

impl Drop for NetworkDelay {
    fn drop(&mut self) {
        self.unregister_tracker();
        let (event_id, waker) = {
            let Ok(mut state) = self.shared.lock() else {
                return;
            };
            state.cancelled = true;
            (state.event_id.take(), state.waker.take())
        };
        if let Some(event_id) = event_id {
            let _ = self.scheduler.cancel_event(event_id);
        }
        drop(waker);
    }
}

/// Deterministic ordered join of two `()` futures.
struct Join2<A, B> {
    a: Option<A>,
    b: Option<B>,
}

impl<A, B> Future for Join2<A, B>
where
    A: Future<Output = ()> + Unpin,
    B: Future<Output = ()> + Unpin,
{
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if let Some(a) = this.a.as_mut()
            && Pin::new(a).poll(cx).is_ready()
        {
            this.a = None;
        }
        if let Some(b) = this.b.as_mut()
            && Pin::new(b).poll(cx).is_ready()
        {
            this.b = None;
        }
        if this.a.is_none() && this.b.is_none() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// Exact integer-nanosecond pipeline parameters for a frame's live receive
/// byte accounting once it has been admitted to every upstream queue
/// (sender uplink, optional Tor circuit, and receiver downlink).
#[derive(Clone, Copy, Debug)]
pub(crate) struct RxProgress {
    pub(crate) total_bytes: u64,
    pub(crate) one_way_delay: DurationNs,
    pub(crate) uplink_started_at: InstantNs,
    pub(crate) uplink_bps: u64,
    pub(crate) tor_stage: Option<(InstantNs, u64)>,
    pub(crate) downlink_started_at: InstantNs,
    pub(crate) downlink_bps: u64,
}

impl RxProgress {
    pub(crate) fn bytes_at(&self, now: InstantNs) -> u64 {
        if self.total_bytes == 0 {
            return 0;
        }
        let Some(down_elapsed) = now.checked_duration_since(self.downlink_started_at) else {
            return 0;
        };
        let down_bytes = serialized_bytes_in(down_elapsed, self.downlink_bps, self.total_bytes);

        let Some(arrival_cutoff) = now.checked_sub(self.one_way_delay) else {
            return 0;
        };
        let Some(up_elapsed) = arrival_cutoff.checked_duration_since(self.uplink_started_at) else {
            return 0;
        };
        let mut bytes = down_bytes.min(serialized_bytes_in(
            up_elapsed,
            self.uplink_bps,
            self.total_bytes,
        ));

        if let Some((tor_started_at, tor_bps)) = self.tor_stage {
            let Some(tor_elapsed) = arrival_cutoff.checked_duration_since(tor_started_at) else {
                return 0;
            };
            bytes = bytes.min(serialized_bytes_in(tor_elapsed, tor_bps, self.total_bytes));
        }

        bytes
    }
}

/// Parameters for one directional wire-frame transfer from sender to receiver.
pub(crate) struct WireDelivery<'a> {
    pub(crate) scheduler: SimScheduler,
    pub(crate) bytes: u64,
    pub(crate) sender_uplink: Arc<LinkQueue>,
    pub(crate) sender_uplink_bps: u64,
    pub(crate) sender_tx_counter: Option<OutboundWireCounter>,
    pub(crate) sender_op: Option<OperationId>,
    pub(crate) sender_counter_scoped: bool,
    pub(crate) receiver_downlink: Arc<LinkQueue>,
    pub(crate) receiver_downlink_bps: u64,
    pub(crate) tor_circuit_queue: Option<(Arc<LinkQueue>, u64)>,
    pub(crate) one_way_delay: DurationNs,
    pub(crate) disconnect: &'a CancellationToken,
    pub(crate) cancel_tracker: CancelTracker,
    pub(crate) on_rx_started: Option<Box<dyn FnOnce(RxProgress) + Send + 'static>>,
}

/// Pace `bytes` across the sender's uplink queue, optional Tor circuit queue,
/// one-way propagation delay, and receiver's downlink queue using exact integer
/// nanoseconds, aborting immediately with [`TransportError::Unreachable`] if
/// `disconnect` fires mid-flight.
///
/// The transfer pipelines sender uplink, Tor circuit, and receiver downlink
/// once byte 0 acquires each upstream queue head in order, avoiding artificial
/// double-counting of serialization while ensuring downstream queues and
/// receive accounting never advance ahead of upstream queue admission.
pub(crate) async fn deliver_wire_frame(delivery: WireDelivery<'_>) -> Result<(), TransportError> {
    let WireDelivery {
        scheduler,
        bytes,
        sender_uplink,
        sender_uplink_bps,
        sender_tx_counter,
        sender_op,
        sender_counter_scoped,
        receiver_downlink,
        receiver_downlink_bps,
        tor_circuit_queue,
        one_way_delay,
        disconnect,
        cancel_tracker,
        on_rx_started,
    } = delivery;

    if disconnect.is_cancelled() {
        return Err(TransportError::Unreachable);
    }

    // Step 1: Acquire the head of the sender's uplink queue (byte 0 enters the
    // wire at this exact nanosecond).
    let start_fut = pin!(sender_uplink.start_tracked(
        bytes,
        sender_uplink_bps,
        Some(cancel_tracker.clone()),
        sender_tx_counter,
        sender_op,
        sender_counter_scoped,
    ));
    let started_up = match select_biased(disconnect.cancelled(), start_fut).await {
        Either::First(()) => return Err(TransportError::Unreachable),
        Either::Second(started) => started,
    };
    if started_up.was_cancelled() || disconnect.is_cancelled() {
        return Err(TransportError::Unreachable);
    }
    let uplink_started_at = started_up.started_at();

    // Step 2: Pipeline uplink serialization + propagation with either direct
    // propagation + receiver downlink, or Tor circuit admission followed by
    // pipelined circuit serialization + propagation + receiver downlink.
    // Dropping this future or triggering `cancel_tracker` immediately cancels
    // all active queues and scheduled propagation events.
    let sched_up = scheduler.clone();
    let tracker_up = cancel_tracker.clone();
    let branch_up = Box::pin(async move {
        started_up.await;
        NetworkDelay::new_tracked(sched_up, one_way_delay, Some(tracker_up)).await;
    });

    let wire_fut: Pin<Box<dyn Future<Output = ()> + Send>> =
        if let Some((circuit_queue, circuit_bps)) = tor_circuit_queue {
            let sched_tor = scheduler.clone();
            let sched_down = scheduler;
            let tracker_tor = cancel_tracker.clone();
            let tracker_down = cancel_tracker;
            let branch_tor_and_down = Box::pin(async move {
                let started_tor = circuit_queue
                    .start_tracked(
                        bytes,
                        circuit_bps,
                        Some(tracker_tor.clone()),
                        None,
                        None,
                        false,
                    )
                    .await;
                if started_tor.was_cancelled() {
                    return;
                }
                let tor_started_at = started_tor.started_at();

                let branch_tor_finish = Box::pin(async move {
                    started_tor.await;
                    NetworkDelay::new_tracked(sched_tor, one_way_delay, Some(tracker_tor)).await;
                });

                let branch_down = Box::pin(async move {
                    NetworkDelay::new_tracked(
                        sched_down,
                        one_way_delay,
                        Some(tracker_down.clone()),
                    )
                    .await;
                    let started_down = receiver_downlink
                        .start_tracked(
                            bytes,
                            receiver_downlink_bps,
                            Some(tracker_down),
                            None,
                            None,
                            false,
                        )
                        .await;
                    if started_down.was_cancelled() {
                        return;
                    }
                    let downlink_started_at = started_down.started_at();
                    if let Some(callback) = on_rx_started {
                        callback(RxProgress {
                            total_bytes: bytes,
                            one_way_delay,
                            uplink_started_at,
                            uplink_bps: sender_uplink_bps,
                            tor_stage: Some((tor_started_at, circuit_bps)),
                            downlink_started_at,
                            downlink_bps: receiver_downlink_bps,
                        });
                    }
                    started_down.await;
                });

                Join2 {
                    a: Some(branch_tor_finish),
                    b: Some(branch_down),
                }
                .await;
            });
            Box::pin(Join2 {
                a: Some(branch_up),
                b: Some(branch_tor_and_down),
            })
        } else {
            let sched_down = scheduler;
            let tracker_down = cancel_tracker;
            let branch_down = Box::pin(async move {
                NetworkDelay::new_tracked(sched_down, one_way_delay, Some(tracker_down.clone()))
                    .await;
                let started_down = receiver_downlink
                    .start_tracked(
                        bytes,
                        receiver_downlink_bps,
                        Some(tracker_down),
                        None,
                        None,
                        false,
                    )
                    .await;
                if started_down.was_cancelled() {
                    return;
                }
                let downlink_started_at = started_down.started_at();
                if let Some(callback) = on_rx_started {
                    callback(RxProgress {
                        total_bytes: bytes,
                        one_way_delay,
                        uplink_started_at,
                        uplink_bps: sender_uplink_bps,
                        tor_stage: None,
                        downlink_started_at,
                        downlink_bps: receiver_downlink_bps,
                    });
                }
                started_down.await;
            });
            Box::pin(Join2 {
                a: Some(branch_up),
                b: Some(branch_down),
            })
        };

    match select_biased(disconnect.cancelled(), wire_fut).await {
        Either::First(()) => Err(TransportError::Unreachable),
        Either::Second(()) => Ok(()),
    }
}
