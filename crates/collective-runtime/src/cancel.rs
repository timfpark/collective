//! Cloneable, hierarchical [`CancellationToken`] for structured cancellation.
//!
//! Waiters and child tokens are stored in [`BTreeMap`]s keyed by monotonic
//! registration IDs so cancellation wakes listeners in strict deterministic
//! FIFO order and automatically prunes dropped futures and child tokens.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};

#[derive(Debug)]
struct TokenState {
    cancelled: bool,
    next_waiter_id: u64,
    waiters: BTreeMap<u64, Waker>,
    next_child_id: u64,
    children: BTreeMap<u64, Weak<TokenInner>>,
}

#[derive(Debug)]
struct TokenInner {
    // Strong parent link keeps intermediate nodes alive while any descendant
    // survives. Cleared iteratively in `Drop` to avoid recursive stack
    // overflow on deep chains.
    parent: Option<(Arc<TokenInner>, u64)>,
    state: Mutex<TokenState>,
}

impl TokenInner {
    fn new(cancelled: bool, parent: Option<(Arc<TokenInner>, u64)>) -> Self {
        Self {
            parent,
            state: Mutex::new(TokenState {
                cancelled,
                next_waiter_id: 0,
                waiters: BTreeMap::new(),
                next_child_id: 0,
                children: BTreeMap::new(),
            }),
        }
    }
}

impl Drop for TokenInner {
    fn drop(&mut self) {
        let mut current_parent = self.parent.take();
        while let Some((parent, child_id)) = current_parent {
            if let Ok(mut state) = parent.state.lock() {
                state.children.remove(&child_id);
            }
            match Arc::try_unwrap(parent) {
                Ok(mut inner) => {
                    current_parent = inner.parent.take();
                }
                Err(_) => break,
            }
        }
    }
}

/// Cloneable, runtime-neutral cancellation signal with hierarchical child
/// propagation.
///
/// Cloning a token creates a handle to the same underlying signal. Calling
/// [`CancellationToken::cancel`] is idempotent and synchronously cancels the
/// token and all descendant tokens created via
/// [`CancellationToken::child_token`].
#[derive(Clone, Debug)]
pub struct CancellationToken {
    inner: Arc<TokenInner>,
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

impl CancellationToken {
    /// Create a new uncancelled root token.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(TokenInner::new(false, None)),
        }
    }

    /// Return `true` if this token (or any ancestor) has been cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        let state = self
            .inner
            .state
            .lock()
            .expect("cancellation token lock poisoned");
        state.cancelled
    }

    /// Cancel this token and all live descendant tokens synchronously.
    ///
    /// Calling `cancel` more than once is a no-op. Registered
    /// [`CancelledFuture`] waiters are woken in deterministic FIFO order after
    /// all internal locks are released.
    pub fn cancel(&self) {
        for waker in self.cancel_collect_wakers() {
            waker.wake();
        }
    }

    pub(crate) fn cancel_collect_wakers(&self) -> Vec<Waker> {
        let mut queue = VecDeque::new();
        queue.push_back(Arc::clone(&self.inner));
        let mut wakers_to_wake = Vec::new();

        while let Some(node) = queue.pop_front() {
            let mut state = node.state.lock().expect("cancellation token lock poisoned");
            if state.cancelled {
                continue;
            }
            state.cancelled = true;

            let waiters = core::mem::take(&mut state.waiters);
            wakers_to_wake.extend(waiters.into_values());

            let children = core::mem::take(&mut state.children);
            for child_weak in children.into_values() {
                if let Some(child) = child_weak.upgrade() {
                    queue.push_back(child);
                }
            }
        }

        wakers_to_wake
    }

    /// Create a child token that is cancelled whenever `self` is cancelled.
    ///
    /// Cancelling the child token does not cancel `self`. If `self` is already
    /// cancelled, the returned child token is immediately cancelled.
    #[must_use]
    pub fn child_token(&self) -> Self {
        let mut state = self
            .inner
            .state
            .lock()
            .expect("cancellation token lock poisoned");
        if state.cancelled {
            return Self {
                inner: Arc::new(TokenInner::new(true, None)),
            };
        }

        let child_id = state.next_child_id;
        state.next_child_id = state
            .next_child_id
            .checked_add(1)
            .expect("cancellation child id counter exhausted");
        let child = Arc::new(TokenInner::new(
            false,
            Some((Arc::clone(&self.inner), child_id)),
        ));
        state.children.insert(child_id, Arc::downgrade(&child));
        Self { inner: child }
    }

    /// Return a `'static` future that resolves when this token is cancelled.
    ///
    /// Dropping the future before completion deregisters its waiter immediately.
    #[must_use]
    pub fn cancelled(&self) -> CancelledFuture {
        CancelledFuture {
            inner: Arc::clone(&self.inner),
            waiter_id: None,
        }
    }

    /// Return an RAII guard that cancels this token when dropped unless
    /// disarmed via [`DropGuard::disarm`].
    #[must_use]
    pub fn drop_guard(&self) -> DropGuard {
        DropGuard {
            token: Some(self.clone()),
        }
    }
}

/// Future returned by [`CancellationToken::cancelled`].
pub struct CancelledFuture {
    inner: Arc<TokenInner>,
    waiter_id: Option<u64>,
}

impl Future for CancelledFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let (poll_res, displaced_waker) = {
            let mut state = this
                .inner
                .state
                .lock()
                .expect("cancellation token lock poisoned");
            if state.cancelled {
                let removed = this
                    .waiter_id
                    .take()
                    .and_then(|id| state.waiters.remove(&id));
                (Poll::Ready(()), removed)
            } else {
                let id = match this.waiter_id {
                    Some(existing) => existing,
                    None => {
                        let id = state.next_waiter_id;
                        state.next_waiter_id = state
                            .next_waiter_id
                            .checked_add(1)
                            .expect("cancellation waiter id counter exhausted");
                        this.waiter_id = Some(id);
                        id
                    }
                };
                let old = state.waiters.insert(id, cx.waker().clone());
                (Poll::Pending, old)
            }
        };
        drop(displaced_waker);
        poll_res
    }
}

impl Drop for CancelledFuture {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            let removed = {
                let Ok(mut state) = self.inner.state.lock() else {
                    return;
                };
                state.waiters.remove(&id)
            };
            drop(removed);
        }
    }
}

/// RAII guard that cancels its [`CancellationToken`] on drop unless disarmed.
#[derive(Debug)]
pub struct DropGuard {
    token: Option<CancellationToken>,
}

impl DropGuard {
    /// Disarm the guard without cancelling the token and return the token.
    #[must_use]
    pub fn disarm(mut self) -> CancellationToken {
        self.token
            .take()
            .expect("drop guard token is always present until disarmed or dropped")
    }
}

impl Drop for DropGuard {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            token.cancel();
        }
    }
}
