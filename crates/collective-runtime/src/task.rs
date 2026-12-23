//! Structured per-host [`TaskGroup`] and runtime-neutral [`TaskSpawner`] seam.
//!
//! Stopping, crashing, or dropping a [`TaskGroup`] synchronously cancels its
//! [`CancellationToken`] and immediately drops all pending task futures (and
//! any child groups), releasing permits, channel waiters, and timers without
//! waiting for another executor tick (ADR 0005).

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};

use crate::BoxFuture;
use crate::cancel::CancellationToken;

/// Error returned when spawning into a closed or shut-down [`TaskSpawner`] or
/// [`TaskGroup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpawnError {
    /// The target task group or spawner has been shut down and no longer
    /// accepts new tasks.
    Closed,
}

impl fmt::Display for SpawnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => write!(f, "cannot spawn task: task group or spawner is closed"),
        }
    }
}

impl std::error::Error for SpawnError {}

/// Error returned when awaiting a [`TaskHandle`] whose task was cancelled or
/// aborted before producing a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskJoinError {
    /// The task was cancelled before completion.
    Cancelled,
}

impl fmt::Display for TaskJoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => write!(f, "spawned task was cancelled before completion"),
        }
    }
}

impl std::error::Error for TaskJoinError {}

/// Handle returned by a [`TaskSpawner`] allowing a single spawned task to be
/// aborted immediately.
pub trait TaskAbortHandle: Send + Sync {
    /// Request immediate cancellation/removal of the spawned task from the
    /// underlying executor.
    fn abort(&self);
}

/// No-op [`TaskAbortHandle`] for lightweight spawners that rely on
/// [`TaskGroup`]'s synchronous future-slot cancellation.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopAbortHandle;

impl TaskAbortHandle for NoopAbortHandle {
    fn abort(&self) {}
}

/// Object-safe, runtime-neutral low-level task spawning contract implemented
/// by `collective-sim` and `collective-tokio`.
pub trait TaskSpawner: Send + Sync {
    /// Schedule a `'static + Send` future and return an abort handle for it.
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError>;
}

impl<S: TaskSpawner + ?Sized> TaskSpawner for &S {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        (**self).spawn_boxed(future)
    }
}

impl<S: TaskSpawner + ?Sized> TaskSpawner for Box<S> {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        (**self).spawn_boxed(future)
    }
}

impl<S: TaskSpawner + ?Sized> TaskSpawner for Arc<S> {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        (**self).spawn_boxed(future)
    }
}

struct TaskSlotState {
    future: Option<BoxFuture<'static, ()>>,
    aborted: bool,
    finished: bool,
}

struct TaskSlot {
    state: Mutex<TaskSlotState>,
    cancel_join: Box<dyn Fn() -> Option<Waker> + Send + Sync>,
}

impl TaskSlot {
    fn abort_and_take_future(&self) -> (Option<BoxFuture<'static, ()>>, Option<Waker>) {
        let taken = {
            let mut state = self.state.lock().expect("task slot lock poisoned");
            state.aborted = true;
            state.finished = true;
            state.future.take()
        };
        let join_waker = (self.cancel_join)();
        (taken, join_waker)
    }
}

struct TaskEntry {
    slot: Arc<TaskSlot>,
    abort_handle: Option<Box<dyn TaskAbortHandle>>,
}

struct TaskGroupState {
    closed: bool,
    next_task_id: u64,
    tasks: BTreeMap<u64, TaskEntry>,
    next_child_id: u64,
    children: BTreeMap<u64, Weak<TaskGroupInner>>,
    next_idle_waiter_id: u64,
    idle_waiters: BTreeMap<u64, Waker>,
}

struct TaskGroupInner {
    spawner: Arc<dyn TaskSpawner>,
    token: CancellationToken,
    parent: Option<(Weak<TaskGroupInner>, u64)>,
    state: Mutex<TaskGroupState>,
}

impl Drop for TaskGroupInner {
    fn drop(&mut self) {
        if let Some((parent_weak, child_id)) = &self.parent {
            if let Some(parent) = parent_weak.upgrade() {
                if let Ok(mut state) = parent.state.lock() {
                    state.children.remove(child_id);
                }
            }
        }
    }
}

impl TaskGroupInner {
    fn new(
        spawner: Arc<dyn TaskSpawner>,
        token: CancellationToken,
        parent: Option<(Weak<TaskGroupInner>, u64)>,
    ) -> Arc<Self> {
        Arc::new(Self {
            spawner,
            token,
            parent,
            state: Mutex::new(TaskGroupState {
                closed: false,
                next_task_id: 0,
                tasks: BTreeMap::new(),
                next_child_id: 0,
                children: BTreeMap::new(),
                next_idle_waiter_id: 0,
                idle_waiters: BTreeMap::new(),
            }),
        })
    }

    fn is_closed(&self) -> bool {
        let state = self.state.lock().expect("task group lock poisoned");
        state.closed
    }

    fn active_tasks(&self) -> usize {
        let state = self.state.lock().expect("task group lock poisoned");
        state.tasks.len()
    }

    fn deregister_task(&self, task_id: u64) {
        let idle_wakers = {
            let mut state = self.state.lock().expect("task group lock poisoned");
            state.tasks.remove(&task_id);
            if state.tasks.is_empty() {
                core::mem::take(&mut state.idle_waiters)
                    .into_values()
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            }
        };
        for waker in idle_wakers {
            waker.wake();
        }
    }

    fn abort_single_task(&self, task_id: u64) {
        let (entry, idle_wakers) = {
            let mut state = self.state.lock().expect("task group lock poisoned");
            let entry = state.tasks.remove(&task_id);
            let idle_wakers = if state.tasks.is_empty() {
                core::mem::take(&mut state.idle_waiters)
                    .into_values()
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            (entry, idle_wakers)
        };

        if let Some(entry) = entry {
            let (future_to_drop, join_waker) = entry.slot.abort_and_take_future();
            if let Some(handle) = entry.abort_handle {
                handle.abort();
            }
            drop(future_to_drop);
            if let Some(waker) = join_waker {
                waker.wake();
            }
        }

        for waker in idle_wakers {
            waker.wake();
        }
    }

    fn shutdown(self: &Arc<Self>) {
        let mut queue = VecDeque::new();
        queue.push_back(Arc::clone(self));

        let mut tokens_to_cancel = Vec::new();
        let mut entries_to_abort = Vec::new();
        let mut wakers_to_wake = Vec::new();

        while let Some(group) = queue.pop_front() {
            let mut state = group.state.lock().expect("task group lock poisoned");
            if state.closed && state.tasks.is_empty() && state.children.is_empty() {
                continue;
            }
            state.closed = true;
            tokens_to_cancel.push(group.token.clone());

            let tasks = core::mem::take(&mut state.tasks);
            entries_to_abort.extend(tasks.into_values());

            let idle = core::mem::take(&mut state.idle_waiters);
            wakers_to_wake.extend(idle.into_values());

            let children = core::mem::take(&mut state.children);
            for child_weak in children.into_values() {
                if let Some(child) = child_weak.upgrade() {
                    queue.push_back(child);
                }
            }
        }

        for token in tokens_to_cancel {
            token.cancel();
        }

        let mut futures_to_drop = Vec::with_capacity(entries_to_abort.len());
        let mut abort_handles = Vec::with_capacity(entries_to_abort.len());
        for entry in entries_to_abort {
            let (future, join_waker) = entry.slot.abort_and_take_future();
            if let Some(future) = future {
                futures_to_drop.push(future);
            }
            if let Some(waker) = join_waker {
                wakers_to_wake.push(waker);
            }
            if let Some(handle) = entry.abort_handle {
                abort_handles.push(handle);
            }
        }

        // Notify underlying spawner and drop every pending task future
        // synchronously right now so permits, waiters, and timers clear
        // immediately before any further executor poll.
        for handle in abort_handles {
            handle.abort();
        }
        drop(futures_to_drop);

        for waker in wakers_to_wake {
            waker.wake();
        }
    }

    fn child_group(self: &Arc<Self>) -> TaskGroup {
        let mut state = self.state.lock().expect("task group lock poisoned");
        let child_token = self.token.child_token();
        if state.closed {
            let child = Self::new(Arc::clone(&self.spawner), child_token, None);
            child.state.lock().expect("task group lock poisoned").closed = true;
            return TaskGroup { inner: child };
        }

        let child_id = state.next_child_id;
        state.next_child_id = state
            .next_child_id
            .checked_add(1)
            .expect("task group child id counter exhausted");
        let child = Self::new(
            Arc::clone(&self.spawner),
            child_token,
            Some((Arc::downgrade(self), child_id)),
        );
        state.children.insert(child_id, Arc::downgrade(&child));
        TaskGroup { inner: child }
    }

    fn spawn<F>(self: &Arc<Self>, future: F) -> Result<TaskHandle<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let join_slot = Arc::new(Mutex::new(JoinState::<F::Output> {
            completed: false,
            outcome: None,
            waker: None,
        }));
        let join_slot_for_task = Arc::clone(&join_slot);
        let join_slot_for_cancel = Arc::clone(&join_slot);

        let wrapped: BoxFuture<'static, ()> = Box::pin(async move {
            let output = future.await;
            let waker = {
                let mut state = join_slot_for_task.lock().expect("join slot lock poisoned");
                if !state.completed {
                    state.completed = true;
                    state.outcome = Some(Ok(output));
                    state.waker.take()
                } else {
                    None
                }
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        });

        let cancel_join: Box<dyn Fn() -> Option<Waker> + Send + Sync> = Box::new(move || {
            let mut state = join_slot_for_cancel
                .lock()
                .expect("join slot lock poisoned");
            if !state.completed {
                state.completed = true;
                state.outcome = Some(Err(TaskJoinError::Cancelled));
                state.waker.take()
            } else {
                None
            }
        });

        let slot = Arc::new(TaskSlot {
            state: Mutex::new(TaskSlotState {
                future: Some(wrapped),
                aborted: false,
                finished: false,
            }),
            cancel_join,
        });

        let task_id = {
            let mut state = self.state.lock().expect("task group lock poisoned");
            if state.closed {
                return Err(SpawnError::Closed);
            }
            let id = state.next_task_id;
            state.next_task_id = state
                .next_task_id
                .checked_add(1)
                .expect("task id counter exhausted");
            state.tasks.insert(
                id,
                TaskEntry {
                    slot: Arc::clone(&slot),
                    abort_handle: None,
                },
            );
            id
        };

        let managed = Box::pin(ManagedTask {
            group: Arc::clone(self),
            task_id,
            slot: Arc::clone(&slot),
            deregistered: false,
        });

        match self.spawner.spawn_boxed(managed) {
            Ok(abort_handle) => {
                let abort_now = {
                    let mut state = self.state.lock().expect("task group lock poisoned");
                    if let Some(entry) = state.tasks.get_mut(&task_id) {
                        entry.abort_handle = Some(abort_handle);
                        None
                    } else {
                        Some(abort_handle)
                    }
                };
                if let Some(handle) = abort_now {
                    handle.abort();
                }

                Ok(TaskHandle {
                    group: Arc::downgrade(self),
                    task_id,
                    join_slot,
                })
            }
            Err(err) => {
                self.deregister_task(task_id);
                let (future_to_drop, _) = slot.abort_and_take_future();
                drop(future_to_drop);
                Err(err)
            }
        }
    }
}

struct ManagedTask {
    group: Arc<TaskGroupInner>,
    task_id: u64,
    slot: Arc<TaskSlot>,
    deregistered: bool,
}

impl ManagedTask {
    fn finish_and_deregister(&mut self) {
        if !self.deregistered {
            self.deregistered = true;
            self.group.deregister_task(self.task_id);
        }
    }
}

struct PanicDeregisterGuard<'a> {
    task: &'a mut ManagedTask,
    armed: bool,
}

impl Drop for PanicDeregisterGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let (future_to_drop, join_waker) = self.task.slot.abort_and_take_future();
            drop(future_to_drop);
            self.task.finish_and_deregister();
            if let Some(waker) = join_waker {
                waker.wake();
            }
        }
    }
}

impl Future for ManagedTask {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let taken = {
            let mut state = this.slot.state.lock().expect("task slot lock poisoned");
            if state.aborted || state.finished {
                let pending = state.future.take();
                drop(state);
                drop(pending);
                None
            } else {
                state.future.take()
            }
        };

        let Some(mut future) = taken else {
            this.finish_and_deregister();
            return Poll::Ready(());
        };

        let mut panic_guard = PanicDeregisterGuard {
            task: this,
            armed: true,
        };
        let poll_result = future.as_mut().poll(cx);
        panic_guard.armed = false;
        drop(panic_guard);

        match poll_result {
            Poll::Ready(()) => {
                drop(future);
                {
                    let mut state = this.slot.state.lock().expect("task slot lock poisoned");
                    state.finished = true;
                }
                this.finish_and_deregister();
                Poll::Ready(())
            }
            Poll::Pending => {
                let drop_future = {
                    let mut state = this.slot.state.lock().expect("task slot lock poisoned");
                    if state.aborted {
                        state.finished = true;
                        Some(future)
                    } else {
                        state.future = Some(future);
                        None
                    }
                };
                if let Some(aborted_future) = drop_future {
                    // Task was aborted re-entrantly while polling; drop its
                    // future immediately and clear the group entry.
                    drop(aborted_future);
                    let join_waker = (this.slot.cancel_join)();
                    this.finish_and_deregister();
                    if let Some(waker) = join_waker {
                        waker.wake();
                    }
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

impl Drop for ManagedTask {
    fn drop(&mut self) {
        let (future_to_drop, join_waker) = self.slot.abort_and_take_future();
        drop(future_to_drop);
        self.finish_and_deregister();
        if let Some(waker) = join_waker {
            waker.wake();
        }
    }
}

/// Owning per-host structured task group.
///
/// Calling [`TaskGroup::shutdown`] or dropping the [`TaskGroup`] synchronously
/// cancels the group's [`CancellationToken`], shuts down any child groups, and
/// immediately drops all pending task futures so timers, permits, and waiters
/// are released without waiting for the executor.
pub struct TaskGroup {
    inner: Arc<TaskGroupInner>,
}

impl fmt::Debug for TaskGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskGroup")
            .field("closed", &self.is_closed())
            .field("active_tasks", &self.active_tasks())
            .finish()
    }
}

impl TaskGroup {
    /// Create a new root task group backed by `spawner`.
    #[must_use]
    pub fn new(spawner: Arc<dyn TaskSpawner>) -> Self {
        Self::with_cancellation_token(spawner, CancellationToken::new())
    }

    /// Create a new task group backed by `spawner` and linked to `token`.
    #[must_use]
    pub fn with_cancellation_token(
        spawner: Arc<dyn TaskSpawner>,
        token: CancellationToken,
    ) -> Self {
        Self {
            inner: TaskGroupInner::new(spawner, token, None),
        }
    }

    /// Return a cloneable handle that can spawn tasks into this group without
    /// owning its shutdown lifecycle.
    #[must_use]
    pub fn handle(&self) -> TaskGroupHandle {
        TaskGroupHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Create a child [`TaskGroup`] whose lifetime is bounded by `self`.
    ///
    /// Dropping or shutting down the child affects only the child; shutting
    /// down `self` synchronously shuts down the child as well.
    #[must_use]
    pub fn child_group(&self) -> Self {
        self.inner.child_group()
    }

    /// Return the group's [`CancellationToken`].
    #[must_use]
    pub fn cancellation_token(&self) -> CancellationToken {
        self.inner.token.clone()
    }

    /// Return `true` if [`TaskGroup::shutdown`] has been called.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Return the number of currently active (unfinished) tasks in this group.
    #[must_use]
    pub fn active_tasks(&self) -> usize {
        self.inner.active_tasks()
    }

    /// Spawn a future into this task group.
    pub fn spawn<F>(&self, future: F) -> Result<TaskHandle<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.inner.spawn(future)
    }

    /// Spawn a future receiving a child [`CancellationToken`] scoped to this
    /// task group.
    pub fn spawn_with_token<F, Fut>(
        &self,
        make_future: F,
    ) -> Result<TaskHandle<Fut::Output>, SpawnError>
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
    {
        let token = self.inner.token.child_token();
        self.spawn(make_future(token))
    }

    /// Return a future that resolves once [`TaskGroup::active_tasks`] reaches
    /// zero.
    #[must_use]
    pub fn wait_idle(&self) -> WaitIdleFuture {
        WaitIdleFuture {
            inner: Arc::clone(&self.inner),
            waiter_id: None,
        }
    }

    /// Synchronously close this group, cancel its [`CancellationToken`], shut
    /// down child groups, and drop every pending task future immediately.
    ///
    /// Calling `shutdown` more than once is idempotent.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }
}

impl Drop for TaskGroup {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

/// Cloneable handle for spawning tasks into a [`TaskGroup`] without owning its
/// shutdown lifecycle.
///
/// Implements [`TaskSpawner`] so subsystems expecting `&dyn TaskSpawner` or
/// `Arc<dyn TaskSpawner>` automatically inherit per-host structured cancellation.
#[derive(Clone)]
pub struct TaskGroupHandle {
    inner: Arc<TaskGroupInner>,
}

impl fmt::Debug for TaskGroupHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskGroupHandle")
            .field("closed", &self.is_closed())
            .field("active_tasks", &self.active_tasks())
            .finish()
    }
}

impl TaskGroupHandle {
    /// Return the underlying group's [`CancellationToken`].
    #[must_use]
    pub fn cancellation_token(&self) -> CancellationToken {
        self.inner.token.clone()
    }

    /// Return `true` if the owning [`TaskGroup`] has been shut down.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Return the number of active tasks in the owning [`TaskGroup`].
    #[must_use]
    pub fn active_tasks(&self) -> usize {
        self.inner.active_tasks()
    }

    /// Spawn a future into the owning [`TaskGroup`].
    pub fn spawn<F>(&self, future: F) -> Result<TaskHandle<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.inner.spawn(future)
    }

    /// Spawn a future receiving a child [`CancellationToken`] from the owning
    /// [`TaskGroup`].
    pub fn spawn_with_token<F, Fut>(
        &self,
        make_future: F,
    ) -> Result<TaskHandle<Fut::Output>, SpawnError>
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
    {
        let token = self.inner.token.child_token();
        self.spawn(make_future(token))
    }

    /// Create a child [`TaskGroup`] parented to the owning group.
    #[must_use]
    pub fn child_group(&self) -> TaskGroup {
        self.inner.child_group()
    }
}

struct GroupTaskAbortHandle {
    group: Weak<TaskGroupInner>,
    task_id: u64,
}

impl TaskAbortHandle for GroupTaskAbortHandle {
    fn abort(&self) {
        if let Some(group) = self.group.upgrade() {
            group.abort_single_task(self.task_id);
        }
    }
}

impl TaskSpawner for TaskGroupHandle {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        let handle = self.spawn(future)?;
        Ok(Box::new(GroupTaskAbortHandle {
            group: handle.group.clone(),
            task_id: handle.task_id,
        }))
    }
}

struct JoinState<T> {
    completed: bool,
    outcome: Option<Result<T, TaskJoinError>>,
    waker: Option<Waker>,
}

/// Handle to a single task spawned in a [`TaskGroup`].
///
/// Dropping a `TaskHandle` detaches the handle without cancelling the task;
/// the task remains owned by its [`TaskGroup`]. Call [`TaskHandle::abort`] to
/// cancel the individual task synchronously.
pub struct TaskHandle<T> {
    group: Weak<TaskGroupInner>,
    task_id: u64,
    join_slot: Arc<Mutex<JoinState<T>>>,
}

impl<T> fmt::Debug for TaskHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskHandle")
            .field("task_id", &self.task_id)
            .field("finished", &self.is_finished())
            .finish()
    }
}

impl<T> TaskHandle<T> {
    /// Return `true` if the task has completed or been cancelled.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        let state = self.join_slot.lock().expect("join slot lock poisoned");
        state.completed
    }

    /// Synchronously cancel this task and drop its pending future immediately.
    pub fn abort(&self) {
        if let Some(group) = self.group.upgrade() {
            group.abort_single_task(self.task_id);
        }
    }
}

impl<T> Future for TaskHandle<T> {
    type Output = Result<T, TaskJoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.join_slot.lock().expect("join slot lock poisoned");
        if let Some(outcome) = state.outcome.take() {
            Poll::Ready(outcome)
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

impl<T> Drop for TaskHandle<T> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.join_slot.lock() {
            state.waker = None;
        }
    }
}

/// Future returned by [`TaskGroup::wait_idle`].
pub struct WaitIdleFuture {
    inner: Arc<TaskGroupInner>,
    waiter_id: Option<u64>,
}

impl Future for WaitIdleFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut state = this.inner.state.lock().expect("task group lock poisoned");
        if state.tasks.is_empty() {
            if let Some(id) = this.waiter_id.take() {
                state.idle_waiters.remove(&id);
            }
            return Poll::Ready(());
        }

        let id = match this.waiter_id {
            Some(existing) => existing,
            None => {
                let id = state.next_idle_waiter_id;
                state.next_idle_waiter_id = state
                    .next_idle_waiter_id
                    .checked_add(1)
                    .expect("idle waiter id counter exhausted");
                this.waiter_id = Some(id);
                id
            }
        };
        state.idle_waiters.insert(id, cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for WaitIdleFuture {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            if let Ok(mut state) = self.inner.state.lock() {
                state.idle_waiters.remove(&id);
            }
        }
    }
}
