//! Runtime-neutral, strict-FIFO bounded multi-producer, single-consumer (MPSC)
//! channel with explicit backpressure and cancellation safety.
//!
//! Blocked senders wait in a [`BTreeMap`] ordered strictly by registration ID.
//! When capacity frees, the oldest queued sender receives a reserved slot; no
//! newly arriving sender can barge ahead of waiting senders, and dropping a
//! pending or newly granted send/reserve future immediately releases its slot
//! to the next waiter in FIFO order.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

/// Error returned when sending on a channel whose [`Receiver`] has been closed
/// or dropped.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SendError").field(&"..").finish()
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "channel closed")
    }
}

impl<T> std::error::Error for SendError<T> {}

/// Error returned by [`Sender::try_send`] or [`Sender::try_reserve`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// The channel has reached its configured capacity (or has earlier senders
    /// waiting in FIFO order).
    Full(T),
    /// The [`Receiver`] has been closed or dropped.
    Closed(T),
}

impl<T> TrySendError<T> {
    /// Recover the unsent payload.
    #[must_use]
    pub fn into_inner(self) -> T {
        match self {
            Self::Full(value) | Self::Closed(value) => value,
        }
    }
}

impl<T> fmt::Debug for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.debug_tuple("Full").field(&"..").finish(),
            Self::Closed(_) => f.debug_tuple("Closed").field(&"..").finish(),
        }
    }
}

impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => write!(f, "channel is full"),
            Self::Closed(_) => write!(f, "channel closed"),
        }
    }
}

impl<T> std::error::Error for TrySendError<T> {}

/// Error returned by [`Receiver::try_recv`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TryRecvError {
    /// No messages are buffered, but at least one [`Sender`] is still alive.
    Empty,
    /// No messages remain and either all [`Sender`]s were dropped or the
    /// channel was closed.
    Closed,
}

impl fmt::Display for TryRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "channel is empty"),
            Self::Closed => write!(f, "channel closed"),
        }
    }
}

impl std::error::Error for TryRecvError {}

struct ChannelState<T> {
    capacity: usize,
    buffer: VecDeque<T>,
    reserved_slots: usize,
    closed: bool,
    sender_count: usize,
    recv_waker: Option<Waker>,
    next_waiter_id: u64,
    pending_waiters: BTreeMap<u64, Waker>,
    granted_waiters: BTreeMap<u64, Waker>,
}

impl<T> ChannelState<T> {
    fn used_slots(&self) -> usize {
        self.buffer.len() + self.reserved_slots + self.granted_waiters.len()
    }

    fn grant_next_waiters(&mut self) -> Vec<Waker> {
        let mut wakers = Vec::new();
        if self.closed {
            return wakers;
        }
        while self.used_slots() < self.capacity {
            let Some((id, waker)) = self.pending_waiters.pop_first() else {
                break;
            };
            self.granted_waiters.insert(id, waker.clone());
            wakers.push(waker);
        }
        wakers
    }

    fn close_and_drain_waiters(&mut self) -> Vec<Waker> {
        self.closed = true;
        let mut wakers = Vec::new();
        let granted = core::mem::take(&mut self.granted_waiters);
        let pending = core::mem::take(&mut self.pending_waiters);
        // Merge in strict ascending waiter ID order for deterministic wakeups.
        let mut all = BTreeMap::new();
        all.extend(granted);
        all.extend(pending);
        wakers.extend(all.into_values());
        wakers
    }
}

struct ChannelInner<T> {
    state: Mutex<ChannelState<T>>,
}

/// Create a bounded, strict-FIFO MPSC channel with buffer `capacity`.
///
/// # Panics
///
/// Panics if `capacity == 0`.
#[must_use]
pub fn bounded_channel<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    assert!(
        capacity > 0,
        "bounded_channel capacity must be greater than zero"
    );
    let inner = Arc::new(ChannelInner {
        state: Mutex::new(ChannelState {
            capacity,
            buffer: VecDeque::with_capacity(capacity.min(64)),
            reserved_slots: 0,
            closed: false,
            sender_count: 1,
            recv_waker: None,
            next_waiter_id: 0,
            pending_waiters: BTreeMap::new(),
            granted_waiters: BTreeMap::new(),
        }),
    });
    (
        Sender {
            inner: Arc::clone(&inner),
        },
        Receiver { inner },
    )
}

/// Sending half of a [`bounded_channel`].
pub struct Sender<T> {
    inner: Arc<ChannelInner<T>>,
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender")
            .field("capacity", &self.capacity())
            .field("len", &self.len())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        {
            let mut state = self.inner.state.lock().expect("channel lock poisoned");
            state.sender_count = state
                .sender_count
                .checked_add(1)
                .expect("sender count overflow");
        }
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let wake_recv = {
            let Ok(mut state) = self.inner.state.lock() else {
                return;
            };
            state.sender_count = state.sender_count.saturating_sub(1);
            if state.sender_count == 0 {
                state.recv_waker.take()
            } else {
                None
            }
        };
        if let Some(waker) = wake_recv {
            waker.wake();
        }
    }
}

impl<T> Sender<T> {
    /// Return the configured maximum buffered capacity.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.inner
            .state
            .lock()
            .expect("channel lock poisoned")
            .capacity
    }

    /// Return the number of messages currently buffered.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner
            .state
            .lock()
            .expect("channel lock poisoned")
            .buffer
            .len()
    }

    /// Return `true` if no messages are currently buffered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return `true` if the [`Receiver`] has been closed or dropped.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner
            .state
            .lock()
            .expect("channel lock poisoned")
            .closed
    }

    /// Attempt to send `value` immediately without blocking.
    ///
    /// Fails with [`TrySendError::Full`] if the buffer is full or if earlier
    /// senders are waiting in the FIFO queue (no barging).
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let wake_recv = {
            let mut state = self.inner.state.lock().expect("channel lock poisoned");
            if state.closed {
                return Err(TrySendError::Closed(value));
            }
            if !state.pending_waiters.is_empty() || state.used_slots() >= state.capacity {
                return Err(TrySendError::Full(value));
            }
            state.buffer.push_back(value);
            state.recv_waker.take()
        };
        if let Some(waker) = wake_recv {
            waker.wake();
        }
        Ok(())
    }

    /// Attempt to reserve a channel capacity slot immediately without blocking.
    pub fn try_reserve(&self) -> Result<SendPermit<'_, T>, TrySendError<()>> {
        let mut state = self.inner.state.lock().expect("channel lock poisoned");
        if state.closed {
            return Err(TrySendError::Closed(()));
        }
        if !state.pending_waiters.is_empty() || state.used_slots() >= state.capacity {
            return Err(TrySendError::Full(()));
        }
        state.reserved_slots += 1;
        Ok(SendPermit {
            inner: &self.inner,
            active: true,
        })
    }

    /// Wait in strict FIFO order until a capacity slot is available, returning
    /// a [`SendPermit`] that can send a message without awaiting again.
    ///
    /// Cancel-safe: dropping the returned [`ReserveFuture`] (or the acquired
    /// [`SendPermit`]) releases the slot to the next queued sender immediately.
    #[must_use]
    pub fn reserve(&self) -> ReserveFuture<'_, T> {
        ReserveFuture {
            inner: &self.inner,
            waiter_id: None,
        }
    }

    /// Send `value`, waiting in strict FIFO order if the channel is at
    /// capacity.
    ///
    /// If the future is dropped while waiting, its slot reservation is
    /// released immediately so subsequent senders are never starved.
    pub async fn send(&self, value: T) -> Result<(), SendError<T>> {
        match self.reserve().await {
            Ok(permit) => permit.send(value),
            Err(SendError(())) => Err(SendError(value)),
        }
    }
}

/// RAII reservation of one capacity slot in a [`bounded_channel`].
///
/// Dropping a `SendPermit` without calling [`SendPermit::send`] immediately
/// returns the slot and wakes the next queued sender in FIFO order.
pub struct SendPermit<'a, T> {
    inner: &'a Arc<ChannelInner<T>>,
    active: bool,
}

impl<T> fmt::Debug for SendPermit<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendPermit")
            .field("active", &self.active)
            .finish()
    }
}

impl<T> SendPermit<'_, T> {
    /// Consume this reservation and enqueue `value` into the channel buffer.
    pub fn send(mut self, value: T) -> Result<(), SendError<T>> {
        self.active = false;
        let wake_recv = {
            let mut state = self.inner.state.lock().expect("channel lock poisoned");
            state.reserved_slots = state
                .reserved_slots
                .checked_sub(1)
                .expect("reserved slot accounting underflow");
            if state.closed {
                return Err(SendError(value));
            }
            state.buffer.push_back(value);
            state.recv_waker.take()
        };
        if let Some(waker) = wake_recv {
            waker.wake();
        }
        Ok(())
    }
}

impl<T> Drop for SendPermit<'_, T> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let wakers = {
            let Ok(mut state) = self.inner.state.lock() else {
                return;
            };
            state.reserved_slots = state.reserved_slots.saturating_sub(1);
            state.grant_next_waiters()
        };
        for waker in wakers {
            waker.wake();
        }
    }
}

/// Future returned by [`Sender::reserve`].
pub struct ReserveFuture<'a, T> {
    inner: &'a Arc<ChannelInner<T>>,
    waiter_id: Option<u64>,
}

impl<'a, T> Future for ReserveFuture<'a, T> {
    type Output = Result<SendPermit<'a, T>, SendError<()>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (poll_res, displaced_waker) = {
            let mut state = self.inner.state.lock().expect("channel lock poisoned");

            if let Some(id) = self.waiter_id {
                if let Some(old) = state.granted_waiters.remove(&id) {
                    self.waiter_id = None;
                    if state.closed {
                        (Poll::Ready(Err(SendError(()))), Some(old))
                    } else {
                        state.reserved_slots += 1;
                        (
                            Poll::Ready(Ok(SendPermit {
                                inner: self.inner,
                                active: true,
                            })),
                            Some(old),
                        )
                    }
                } else if state.closed {
                    let old = state.pending_waiters.remove(&id);
                    self.waiter_id = None;
                    (Poll::Ready(Err(SendError(()))), old)
                } else {
                    let old = state.pending_waiters.insert(id, cx.waker().clone());
                    (Poll::Pending, old)
                }
            } else if state.closed {
                (Poll::Ready(Err(SendError(()))), None)
            } else if state.pending_waiters.is_empty() && state.used_slots() < state.capacity {
                state.reserved_slots += 1;
                (
                    Poll::Ready(Ok(SendPermit {
                        inner: self.inner,
                        active: true,
                    })),
                    None,
                )
            } else {
                let id = state.next_waiter_id;
                state.next_waiter_id = state
                    .next_waiter_id
                    .checked_add(1)
                    .expect("channel waiter id counter exhausted");
                let old = state.pending_waiters.insert(id, cx.waker().clone());
                self.waiter_id = Some(id);
                (Poll::Pending, old)
            }
        };
        drop(displaced_waker);
        poll_res
    }
}

impl<T> Drop for ReserveFuture<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter_id.take() else {
            return;
        };
        let (removed_waker, wakers) = {
            let Ok(mut state) = self.inner.state.lock() else {
                return;
            };
            if let Some(removed) = state.pending_waiters.remove(&id) {
                (Some(removed), Vec::new())
            } else if let Some(removed) = state.granted_waiters.remove(&id) {
                // Slot was already granted to this future before it was
                // dropped; hand it immediately to the next FIFO waiter.
                (Some(removed), state.grant_next_waiters())
            } else {
                (None, Vec::new())
            }
        };
        drop(removed_waker);
        for waker in wakers {
            waker.wake();
        }
    }
}

/// Receiving half of a [`bounded_channel`].
pub struct Receiver<T> {
    inner: Arc<ChannelInner<T>>,
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver")
            .field("capacity", &self.capacity())
            .field("len", &self.len())
            .finish()
    }
}

impl<T> Receiver<T> {
    /// Return the configured maximum buffered capacity.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.inner
            .state
            .lock()
            .expect("channel lock poisoned")
            .capacity
    }

    /// Return the number of messages currently buffered.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner
            .state
            .lock()
            .expect("channel lock poisoned")
            .buffer
            .len()
    }

    /// Return `true` if no messages are currently buffered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Prevent any further messages from being sent while still allowing
    /// already-buffered messages to be drained.
    pub fn close(&mut self) {
        let wakers = {
            let mut state = self.inner.state.lock().expect("channel lock poisoned");
            state.close_and_drain_waiters()
        };
        for waker in wakers {
            waker.wake();
        }
    }

    /// Attempt to receive the next buffered message without blocking.
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let (result, wakers) = {
            let mut state = self.inner.state.lock().expect("channel lock poisoned");
            if let Some(value) = state.buffer.pop_front() {
                let wakers = state.grant_next_waiters();
                (Ok(value), wakers)
            } else if state.sender_count == 0 || state.closed {
                (Err(TryRecvError::Closed), Vec::new())
            } else {
                (Err(TryRecvError::Empty), Vec::new())
            }
        };
        for waker in wakers {
            waker.wake();
        }
        result
    }

    /// Receive the next message, returning `None` once all senders are dropped
    /// (or the channel is closed) and all buffered messages have been drained.
    #[must_use]
    pub fn recv(&mut self) -> RecvFuture<'_, T> {
        RecvFuture {
            inner: &self.inner,
            registered: false,
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let (buffered, recv_waker, wakers) = {
            let Ok(mut state) = self.inner.state.lock() else {
                return;
            };
            let buffered = core::mem::take(&mut state.buffer);
            let recv_waker = state.recv_waker.take();
            let wakers = state.close_and_drain_waiters();
            (buffered, recv_waker, wakers)
        };
        drop(buffered);
        drop(recv_waker);
        for waker in wakers {
            waker.wake();
        }
    }
}

/// Future returned by [`Receiver::recv`].
pub struct RecvFuture<'a, T> {
    inner: &'a Arc<ChannelInner<T>>,
    registered: bool,
}

impl<T> Future for RecvFuture<'_, T> {
    type Output = Option<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (result, wakers, displaced_waker) = {
            let mut state = self.inner.state.lock().expect("channel lock poisoned");
            if let Some(value) = state.buffer.pop_front() {
                self.registered = false;
                let old = state.recv_waker.take();
                let wakers = state.grant_next_waiters();
                (Poll::Ready(Some(value)), wakers, old)
            } else if state.sender_count == 0 || state.closed {
                self.registered = false;
                let old = state.recv_waker.take();
                (Poll::Ready(None), Vec::new(), old)
            } else {
                let old = state.recv_waker.replace(cx.waker().clone());
                self.registered = true;
                (Poll::Pending, Vec::new(), old)
            }
        };
        drop(displaced_waker);
        for waker in wakers {
            waker.wake();
        }
        result
    }
}

impl<T> Drop for RecvFuture<'_, T> {
    fn drop(&mut self) {
        if self.registered {
            let removed_waker = {
                let Ok(mut state) = self.inner.state.lock() else {
                    return;
                };
                state.recv_waker.take()
            };
            drop(removed_waker);
        }
    }
}
