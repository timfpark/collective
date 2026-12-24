//! Cancellable FIFO directional access-link queues and pipelined wire-frame
//! delivery in exact integer nanoseconds (ADR 0005).
//!
//! Every simulated host owns separate uplink and downlink [`LinkQueue`]s, and
//! every active Tor circuit owns separate forward and reverse [`LinkQueue`]s.
//! Dropping or cancelling an in-flight transmission immediately cancels its
//! scheduled [`EventId`] and advances the next queued transfer with zero ghost
//! reservations.

use std::collections::{BTreeSet, VecDeque};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_runtime::{CancellationToken, DurationNs, Either, select_biased};
use collective_transport::TransportError;

use crate::executor::{EventId, SimScheduler};
use crate::network::profile::serialization_delay_ns;

struct ActiveTx {
    id: u64,
    event_id: EventId,
    finish_waker: Option<Waker>,
}

struct WaitingTx {
    id: u64,
    delay: DurationNs,
    start_waker: Waker,
}

struct LinkQueueState {
    next_tx_id: u64,
    active: Option<ActiveTx>,
    waiting: VecDeque<WaitingTx>,
    finished: BTreeSet<u64>,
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
                active: None,
                waiting: VecDeque::new(),
                finished: BTreeSet::new(),
            }),
        })
    }

    /// Begin transmitting `bytes` at `bits_per_sec` once this transmission
    /// reaches the head of the FIFO queue.
    ///
    /// Resolves to a [`StartedTx`] as soon as byte 0 enters the wire (which
    /// itself can be `.await`ed until the final byte finishes serializing).
    pub(crate) fn start(self: &Arc<Self>, bytes: u64, bits_per_sec: u64) -> StartTxFuture {
        let delay = serialization_delay_ns(bytes, bits_per_sec);
        StartTxFuture {
            queue: Arc::clone(self),
            delay,
            tx_id: None,
        }
    }

    /// Wait in FIFO order and complete serialization of `bytes` at
    /// `bits_per_sec`.
    pub(crate) async fn transmit(self: &Arc<Self>, bytes: u64, bits_per_sec: u64) {
        let started = self.start(bytes, bits_per_sec).await;
        started.await;
    }

    fn schedule_completion(self: &Arc<Self>, tx_id: u64, delay: DurationNs) -> EventId {
        let queue = Arc::clone(self);
        self.scheduler.schedule_after(delay, move || {
            queue.complete_active(tx_id);
        })
    }

    fn promote_next_locked(self: &Arc<Self>, state: &mut LinkQueueState, wakers: &mut Vec<Waker>) {
        while state.active.is_none() {
            let Some(next) = state.waiting.pop_front() else {
                break;
            };
            if next.delay.is_zero() {
                state.finished.insert(next.id);
                wakers.push(next.start_waker);
            } else {
                let event_id = self.schedule_completion(next.id, next.delay);
                state.active = Some(ActiveTx {
                    id: next.id,
                    event_id,
                    finish_waker: None,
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
            state.finished.insert(tx_id);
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

    fn cancel_tx(self: &Arc<Self>, tx_id: u64) {
        let (cancelled_event, dropped_waker, wakers_to_wake) = {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            if state.finished.remove(&tx_id) {
                (None, None, Vec::new())
            } else if state.active.as_ref().is_some_and(|a| a.id == tx_id) {
                let active = state.active.take().expect("checked active tx must exist");
                let mut wake_list = Vec::new();
                self.promote_next_locked(&mut state, &mut wake_list);
                (Some(active.event_id), active.finish_waker, wake_list)
            } else if let Some(pos) = state.waiting.iter().position(|w| w.id == tx_id) {
                let removed = state.waiting.remove(pos).expect("position must exist");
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
    delay: DurationNs,
    tx_id: Option<u64>,
}

impl Future for StartTxFuture {
    type Output = StartedTx;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let (result, displaced_waker) = {
            let mut state = this.queue.state.lock().expect("link queue lock poisoned");
            if let Some(id) = this.tx_id {
                if state.finished.remove(&id) {
                    this.tx_id = None;
                    (
                        Poll::Ready(StartedTx::already_done(Arc::clone(&this.queue))),
                        None,
                    )
                } else if state.active.as_ref().is_some_and(|a| a.id == id) {
                    this.tx_id = None;
                    (
                        Poll::Ready(StartedTx::active(Arc::clone(&this.queue), id)),
                        None,
                    )
                } else if let Some(entry) = state.waiting.iter_mut().find(|w| w.id == id) {
                    let old = core::mem::replace(&mut entry.start_waker, cx.waker().clone());
                    (Poll::Pending, Some(old))
                } else {
                    this.tx_id = None;
                    (
                        Poll::Ready(StartedTx::already_done(Arc::clone(&this.queue))),
                        None,
                    )
                }
            } else {
                let id = state.next_tx_id;
                state.next_tx_id = state
                    .next_tx_id
                    .checked_add(1)
                    .expect("link queue transmission counter exhausted");

                if state.active.is_none() && state.waiting.is_empty() {
                    if this.delay.is_zero() {
                        (
                            Poll::Ready(StartedTx::already_done(Arc::clone(&this.queue))),
                            None,
                        )
                    } else {
                        let event_id = this.queue.schedule_completion(id, this.delay);
                        state.active = Some(ActiveTx {
                            id,
                            event_id,
                            finish_waker: None,
                        });
                        (
                            Poll::Ready(StartedTx::active(Arc::clone(&this.queue), id)),
                            None,
                        )
                    }
                } else {
                    state.waiting.push_back(WaitingTx {
                        id,
                        delay: this.delay,
                        start_waker: cx.waker().clone(),
                    });
                    this.tx_id = Some(id);
                    (Poll::Pending, None)
                }
            }
        };

        drop(displaced_waker);
        result
    }
}

impl Drop for StartTxFuture {
    fn drop(&mut self) {
        if let Some(id) = self.tx_id.take() {
            self.queue.cancel_tx(id);
        }
    }
}

/// Active serialization reservation on a [`LinkQueue`].
///
/// Dropping before completion immediately cancels the scheduled [`EventId`]
/// and starts the next queued waiter.
pub(crate) struct StartedTx {
    queue: Arc<LinkQueue>,
    tx_id: u64,
    done: bool,
}

impl StartedTx {
    fn already_done(queue: Arc<LinkQueue>) -> Self {
        Self {
            queue,
            tx_id: 0,
            done: true,
        }
    }

    fn active(queue: Arc<LinkQueue>, tx_id: u64) -> Self {
        Self {
            queue,
            tx_id,
            done: false,
        }
    }
}

impl Future for StartedTx {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if this.done {
            return Poll::Ready(());
        }
        let (result, displaced_waker) = {
            let mut state = this.queue.state.lock().expect("link queue lock poisoned");
            if state.finished.remove(&this.tx_id) {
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
        result
    }
}

impl Drop for StartedTx {
    fn drop(&mut self) {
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
    event_id: Option<EventId>,
    shared: Arc<Mutex<NetworkDelayState>>,
}

struct NetworkDelayState {
    fired: bool,
    waker: Option<Waker>,
}

impl NetworkDelay {
    pub(crate) fn new(scheduler: SimScheduler, delay: DurationNs) -> Self {
        Self {
            scheduler,
            delay,
            event_id: None,
            shared: Arc::new(Mutex::new(NetworkDelayState {
                fired: delay.is_zero(),
                waker: None,
            })),
        }
    }
}

impl Future for NetworkDelay {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let (done, displaced_waker) = {
            let mut state = this.shared.lock().expect("network delay lock poisoned");
            if state.fired {
                (true, state.waker.take())
            } else {
                let old = state.waker.replace(cx.waker().clone());
                (false, old)
            }
        };
        drop(displaced_waker);

        if done {
            this.event_id = None;
            return Poll::Ready(());
        }

        if this.event_id.is_none() {
            let shared = Arc::clone(&this.shared);
            let event_id = this.scheduler.schedule_after(this.delay, move || {
                let waker = {
                    let mut state = shared.lock().expect("network delay lock poisoned");
                    state.fired = true;
                    state.waker.take()
                };
                if let Some(w) = waker {
                    w.wake();
                }
            });
            this.event_id = Some(event_id);
        }

        Poll::Pending
    }
}

impl Drop for NetworkDelay {
    fn drop(&mut self) {
        if let Some(event_id) = self.event_id.take() {
            let _ = self.scheduler.cancel_event(event_id);
        }
        if let Ok(mut state) = self.shared.lock() {
            let _ = state.waker.take();
        }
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

/// Deterministic ordered join of three `()` futures.
struct Join3<A, B, C> {
    a: Option<A>,
    b: Option<B>,
    c: Option<C>,
}

impl<A, B, C> Future for Join3<A, B, C>
where
    A: Future<Output = ()> + Unpin,
    B: Future<Output = ()> + Unpin,
    C: Future<Output = ()> + Unpin,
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
        if let Some(c) = this.c.as_mut()
            && Pin::new(c).poll(cx).is_ready()
        {
            this.c = None;
        }
        if this.a.is_none() && this.b.is_none() && this.c.is_none() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// Parameters for one directional wire-frame transfer from sender to receiver.
pub(crate) struct WireDelivery<'a> {
    pub(crate) scheduler: SimScheduler,
    pub(crate) bytes: u64,
    pub(crate) sender_uplink: Arc<LinkQueue>,
    pub(crate) sender_uplink_bps: u64,
    pub(crate) receiver_downlink: Arc<LinkQueue>,
    pub(crate) receiver_downlink_bps: u64,
    pub(crate) tor_circuit_queue: Option<(Arc<LinkQueue>, u64)>,
    pub(crate) one_way_delay: DurationNs,
    pub(crate) disconnect: &'a CancellationToken,
    pub(crate) on_tx_started: Option<Box<dyn FnOnce() + Send + 'a>>,
}

/// Pace `bytes` across the sender's uplink queue, optional Tor circuit queue,
/// one-way propagation delay, and receiver's downlink queue using exact integer
/// nanoseconds, aborting immediately with [`TransportError::Unreachable`] if
/// `disconnect` fires mid-flight.
///
/// The transfer pipelines sender uplink, Tor circuit, and receiver downlink
/// once byte 0 acquires the head of the sender's uplink queue, avoiding
/// artificial double-counting of serialization while saturating whichever
/// directional queue is the true bottleneck.
pub(crate) async fn deliver_wire_frame(delivery: WireDelivery<'_>) -> Result<(), TransportError> {
    let WireDelivery {
        scheduler,
        bytes,
        sender_uplink,
        sender_uplink_bps,
        receiver_downlink,
        receiver_downlink_bps,
        tor_circuit_queue,
        one_way_delay,
        disconnect,
        on_tx_started,
    } = delivery;

    if disconnect.is_cancelled() {
        return Err(TransportError::Unreachable);
    }

    // Step 1: Acquire the head of the sender's uplink queue (byte 0 enters the
    // wire at this exact nanosecond).
    let start_fut = pin!(sender_uplink.start(bytes, sender_uplink_bps));
    let started_up = match select_biased(disconnect.cancelled(), start_fut).await {
        Either::First(()) => return Err(TransportError::Unreachable),
        Either::Second(started) => started,
    };

    if let Some(callback) = on_tx_started {
        callback();
    }

    // Step 2: Pipeline uplink serialization + propagation, receiver propagation
    // + downlink serialization, and optional Tor circuit serialization +
    // propagation. Dropping this future immediately cancels all active queues
    // and scheduled propagation events.
    let sched_up = scheduler.clone();
    let branch_up = Box::pin(async move {
        started_up.await;
        NetworkDelay::new(sched_up, one_way_delay).await;
    });

    let sched_down = scheduler.clone();
    let branch_down = Box::pin(async move {
        NetworkDelay::new(sched_down, one_way_delay).await;
        receiver_downlink
            .transmit(bytes, receiver_downlink_bps)
            .await;
    });

    let wire_fut: Pin<Box<dyn Future<Output = ()> + Send>> =
        if let Some((circuit_queue, circuit_bps)) = tor_circuit_queue {
            let sched_tor = scheduler;
            let branch_tor = Box::pin(async move {
                circuit_queue.transmit(bytes, circuit_bps).await;
                NetworkDelay::new(sched_tor, one_way_delay).await;
            });
            Box::pin(Join3 {
                a: Some(branch_up),
                b: Some(branch_down),
                c: Some(branch_tor),
            })
        } else {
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
