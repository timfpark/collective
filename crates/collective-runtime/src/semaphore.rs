//! Runtime-neutral, strict-FIFO counting [`Semaphore`] with RAII permits and
//! cancellation-safe waiter queues.
//!
//! Waiters are stored in a [`BTreeMap`] keyed by monotonic registration ID and
//! granted strictly from the head of the queue (preventing barging and
//! starvation). Dropping an awaiting [`AcquireFuture`] or
//! [`OwnedAcquireFuture`] immediately removes the waiter and — if permits were
//! already granted to it — returns them and wakes subsequent FIFO waiters.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

/// Error returned when acquiring permits from a closed [`Semaphore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AcquireError;

impl fmt::Display for AcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "semaphore closed")
    }
}

impl std::error::Error for AcquireError {}

/// Error returned by [`Semaphore::try_acquire`] and related non-blocking
/// methods.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TryAcquireError {
    /// The semaphore has been closed.
    Closed,
    /// Not enough permits are immediately available (or earlier waiters are
    /// queued ahead in FIFO order).
    NoPermits,
}

impl fmt::Display for TryAcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => write!(f, "semaphore closed"),
            Self::NoPermits => write!(f, "no permits available"),
        }
    }
}

impl std::error::Error for TryAcquireError {}

struct PendingWaiter {
    requested: usize,
    waker: Waker,
}

struct GrantedWaiter {
    permits: usize,
    waker: Waker,
}

struct SemaphoreState {
    permits: usize,
    closed: bool,
    next_waiter_id: u64,
    pending: BTreeMap<u64, PendingWaiter>,
    granted: BTreeMap<u64, GrantedWaiter>,
}

impl SemaphoreState {
    fn assign_permits(&mut self) -> Vec<Waker> {
        let mut wakers = Vec::new();
        if self.closed {
            return wakers;
        }
        while let Some((&id, waiter)) = self.pending.first_key_value() {
            if self.permits < waiter.requested {
                break;
            }
            let Some((_, waiter)) = self.pending.pop_first() else {
                break;
            };
            self.permits -= waiter.requested;
            let waker = waiter.waker;
            self.granted.insert(
                id,
                GrantedWaiter {
                    permits: waiter.requested,
                    waker: waker.clone(),
                },
            );
            wakers.push(waker);
        }
        wakers
    }

    fn try_acquire_many(&mut self, n: usize) -> Result<usize, TryAcquireError> {
        if self.closed {
            return Err(TryAcquireError::Closed);
        }
        if n == 0 {
            return Ok(0);
        }
        if !self.pending.is_empty() || self.permits < n {
            return Err(TryAcquireError::NoPermits);
        }
        self.permits -= n;
        Ok(n)
    }

    fn poll_acquire(
        &mut self,
        waiter_id: &mut Option<u64>,
        requested: usize,
        cx: &Context<'_>,
    ) -> (Poll<Result<usize, AcquireError>>, Option<Waker>) {
        if let Some(id) = *waiter_id {
            if let Some(granted) = self.granted.remove(&id) {
                *waiter_id = None;
                let displaced = Some(granted.waker);
                if self.closed {
                    self.permits = self.permits.saturating_add(granted.permits);
                    return (Poll::Ready(Err(AcquireError)), displaced);
                }
                return (Poll::Ready(Ok(granted.permits)), displaced);
            }
            if self.closed {
                let displaced = self.pending.remove(&id).map(|w| w.waker);
                *waiter_id = None;
                return (Poll::Ready(Err(AcquireError)), displaced);
            }
            if let Some(pending) = self.pending.get_mut(&id) {
                let old = core::mem::replace(&mut pending.waker, cx.waker().clone());
                return (Poll::Pending, Some(old));
            }
            // Waiter was drained during close.
            *waiter_id = None;
            return (Poll::Ready(Err(AcquireError)), None);
        }

        if self.closed {
            return (Poll::Ready(Err(AcquireError)), None);
        }
        if requested == 0 {
            return (Poll::Ready(Ok(0)), None);
        }
        if self.pending.is_empty() && self.permits >= requested {
            self.permits -= requested;
            return (Poll::Ready(Ok(requested)), None);
        }

        let id = self.next_waiter_id;
        self.next_waiter_id = self
            .next_waiter_id
            .checked_add(1)
            .expect("semaphore waiter id counter exhausted");
        self.pending.insert(
            id,
            PendingWaiter {
                requested,
                waker: cx.waker().clone(),
            },
        );
        *waiter_id = Some(id);
        (Poll::Pending, None)
    }

    fn cancel_waiter(&mut self, waiter_id: u64) -> (Vec<Waker>, Option<Waker>) {
        if let Some(removed) = self.pending.remove(&waiter_id) {
            // Removing a head-of-line waiter requesting more permits than
            // currently available may unblock smaller waiters behind it.
            return (self.assign_permits(), Some(removed.waker));
        }
        if let Some(granted) = self.granted.remove(&waiter_id) {
            self.permits = self
                .permits
                .checked_add(granted.permits)
                .expect("semaphore permit count overflow");
            return (self.assign_permits(), Some(granted.waker));
        }
        (Vec::new(), None)
    }
}

/// Deterministic, strict-FIFO counting semaphore for bounded concurrency and
/// backpressure (ADR 0005).
pub struct Semaphore {
    state: Mutex<SemaphoreState>,
}

impl fmt::Debug for Semaphore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock().expect("semaphore lock poisoned");
        f.debug_struct("Semaphore")
            .field("available_permits", &state.permits)
            .field("closed", &state.closed)
            .field("pending_waiters", &state.pending.len())
            .finish()
    }
}

impl Semaphore {
    /// Create a new counting semaphore with `permits` initial permits.
    #[must_use]
    pub fn new(permits: usize) -> Self {
        Self {
            state: Mutex::new(SemaphoreState {
                permits,
                closed: false,
                next_waiter_id: 0,
                pending: BTreeMap::new(),
                granted: BTreeMap::new(),
            }),
        }
    }

    /// Return the number of unallocated permits currently available.
    #[must_use]
    pub fn available_permits(&self) -> usize {
        self.state.lock().expect("semaphore lock poisoned").permits
    }

    /// Return `true` if [`Semaphore::close`] has been called.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.state.lock().expect("semaphore lock poisoned").closed
    }

    /// Add `n` permits to the semaphore, waking queued waiters in strict FIFO
    /// order.
    ///
    /// # Panics
    ///
    /// Panics if the total permit count would overflow `usize`.
    pub fn add_permits(&self, n: usize) {
        if n == 0 {
            return;
        }
        let wakers = {
            let mut state = self.state.lock().expect("semaphore lock poisoned");
            state.permits = state
                .permits
                .checked_add(n)
                .expect("semaphore permit count overflow");
            state.assign_permits()
        };
        for waker in wakers {
            waker.wake();
        }
    }

    /// Close the semaphore, failing all pending and future acquisitions with
    /// [`AcquireError`] and waking waiters in strict FIFO order.
    pub fn close(&self) {
        let wakers = {
            let mut state = self.state.lock().expect("semaphore lock poisoned");
            state.closed = true;
            let granted = core::mem::take(&mut state.granted);
            let pending = core::mem::take(&mut state.pending);
            let mut all = BTreeMap::new();
            for (id, item) in granted {
                state.permits = state.permits.saturating_add(item.permits);
                all.insert(id, item.waker);
            }
            for (id, item) in pending {
                all.insert(id, item.waker);
            }
            all.into_values().collect::<Vec<_>>()
        };
        for waker in wakers {
            waker.wake();
        }
    }

    /// Attempt to acquire one permit immediately without waiting.
    pub fn try_acquire(&self) -> Result<SemaphorePermit<'_>, TryAcquireError> {
        self.try_acquire_many(1)
    }

    /// Attempt to acquire `n` permits immediately without waiting.
    ///
    /// Fails with [`TryAcquireError::NoPermits`] if earlier waiters are queued
    /// ahead in FIFO order.
    pub fn try_acquire_many(&self, n: usize) -> Result<SemaphorePermit<'_>, TryAcquireError> {
        let mut state = self.state.lock().expect("semaphore lock poisoned");
        let permits = state.try_acquire_many(n)?;
        Ok(SemaphorePermit {
            semaphore: self,
            permits,
        })
    }

    /// Acquire one permit, waiting in strict FIFO order if none are available.
    #[must_use]
    pub fn acquire(&self) -> AcquireFuture<'_> {
        self.acquire_many(1)
    }

    /// Acquire `n` permits, waiting in strict FIFO order until available.
    #[must_use]
    pub fn acquire_many(&self, n: usize) -> AcquireFuture<'_> {
        AcquireFuture {
            semaphore: self,
            requested: n,
            waiter_id: None,
        }
    }

    /// Attempt to acquire one owned permit immediately without waiting.
    pub fn try_acquire_owned(self: Arc<Self>) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        self.try_acquire_many_owned(1)
    }

    /// Attempt to acquire `n` owned permits immediately without waiting.
    pub fn try_acquire_many_owned(
        self: Arc<Self>,
        n: usize,
    ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        let permits = {
            let mut state = self.state.lock().expect("semaphore lock poisoned");
            state.try_acquire_many(n)?
        };
        Ok(OwnedSemaphorePermit {
            semaphore: self,
            permits,
        })
    }

    /// Acquire one owned permit, waiting in strict FIFO order if none are
    /// available.
    #[must_use]
    pub fn acquire_owned(self: Arc<Self>) -> OwnedAcquireFuture {
        self.acquire_many_owned(1)
    }

    /// Acquire `n` owned permits, waiting in strict FIFO order until available.
    #[must_use]
    pub fn acquire_many_owned(self: Arc<Self>, n: usize) -> OwnedAcquireFuture {
        OwnedAcquireFuture {
            semaphore: Some(self),
            requested: n,
            waiter_id: None,
        }
    }

    fn cancel_waiter(&self, waiter_id: u64) {
        let (wakers, removed_waker) = {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            state.cancel_waiter(waiter_id)
        };
        drop(removed_waker);
        for waker in wakers {
            waker.wake();
        }
    }
}

/// RAII guard for borrowed permits acquired from a [`Semaphore`].
///
/// Permits are returned automatically when dropped unless [`Self::forget`] is
/// called.
#[derive(Debug)]
pub struct SemaphorePermit<'a> {
    semaphore: &'a Semaphore,
    permits: usize,
}

impl SemaphorePermit<'_> {
    /// Return the number of permits held by this guard.
    #[must_use]
    pub const fn num_permits(&self) -> usize {
        self.permits
    }

    /// Consume this guard without returning its permits to the semaphore.
    pub fn forget(mut self) {
        self.permits = 0;
    }
}

impl Drop for SemaphorePermit<'_> {
    fn drop(&mut self) {
        let permits = core::mem::take(&mut self.permits);
        if permits > 0 {
            self.semaphore.add_permits(permits);
        }
    }
}

/// RAII guard for owned permits acquired from an `Arc<Semaphore>`.
///
/// Permits are returned automatically when dropped unless [`Self::forget`] is
/// called.
#[derive(Debug)]
pub struct OwnedSemaphorePermit {
    semaphore: Arc<Semaphore>,
    permits: usize,
}

impl OwnedSemaphorePermit {
    /// Return the number of permits held by this guard.
    #[must_use]
    pub const fn num_permits(&self) -> usize {
        self.permits
    }

    /// Consume this guard without returning its permits to the semaphore.
    pub fn forget(mut self) {
        self.permits = 0;
    }
}

impl Drop for OwnedSemaphorePermit {
    fn drop(&mut self) {
        let permits = core::mem::take(&mut self.permits);
        if permits > 0 {
            self.semaphore.add_permits(permits);
        }
    }
}

/// Future returned by [`Semaphore::acquire`] and [`Semaphore::acquire_many`].
pub struct AcquireFuture<'a> {
    semaphore: &'a Semaphore,
    requested: usize,
    waiter_id: Option<u64>,
}

impl<'a> Future for AcquireFuture<'a> {
    type Output = Result<SemaphorePermit<'a>, AcquireError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let requested = self.requested;
        let semaphore = self.semaphore;
        let (poll_res, displaced_waker) = {
            let mut state = semaphore.state.lock().expect("semaphore lock poisoned");
            state.poll_acquire(&mut self.waiter_id, requested, cx)
        };
        drop(displaced_waker);
        match poll_res {
            Poll::Ready(Ok(permits)) => Poll::Ready(Ok(SemaphorePermit { semaphore, permits })),
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for AcquireFuture<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            self.semaphore.cancel_waiter(id);
        }
    }
}

/// Future returned by [`Semaphore::acquire_owned`] and
/// [`Semaphore::acquire_many_owned`].
pub struct OwnedAcquireFuture {
    semaphore: Option<Arc<Semaphore>>,
    requested: usize,
    waiter_id: Option<u64>,
}

impl Future for OwnedAcquireFuture {
    type Output = Result<OwnedSemaphorePermit, AcquireError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let requested = this.requested;
        let (poll_res, displaced_waker) = {
            let semaphore = this
                .semaphore
                .as_ref()
                .expect("OwnedAcquireFuture polled after completion");
            let mut state = semaphore.state.lock().expect("semaphore lock poisoned");
            state.poll_acquire(&mut this.waiter_id, requested, cx)
        };
        drop(displaced_waker);
        match poll_res {
            Poll::Ready(Ok(permits)) => {
                let semaphore = this
                    .semaphore
                    .take()
                    .expect("OwnedAcquireFuture semaphore missing on completion");
                Poll::Ready(Ok(OwnedSemaphorePermit { semaphore, permits }))
            }
            Poll::Ready(Err(err)) => {
                this.semaphore = None;
                Poll::Ready(Err(err))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for OwnedAcquireFuture {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            if let Some(semaphore) = &self.semaphore {
                semaphore.cancel_waiter(id);
            }
        }
    }
}
