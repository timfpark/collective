use collective_runtime::{BoxFuture, SpawnError, TaskAbortHandle, TaskSpawner};
use tokio::runtime::Handle;
use tokio::task::AbortHandle;

/// Schedule managed tasks on a caller-owned Tokio runtime.
///
/// Wrap this spawner in a [`collective_runtime::TaskGroup`] per host. The
/// group owns synchronous cancellation of pending futures and child groups;
/// Tokio aborts the corresponding executor tasks on its next turn. Shut down
/// the group before dropping the runtime.
#[derive(Clone, Debug)]
pub struct TokioTaskSpawner {
    handle: Handle,
}

impl TokioTaskSpawner {
    /// Use the supplied runtime even when spawning from outside its context.
    #[must_use]
    pub fn new(handle: Handle) -> Self {
        Self { handle }
    }
}

struct TokioAbortHandle(AbortHandle);

impl TaskAbortHandle for TokioAbortHandle {
    fn abort(&self) {
        self.0.abort();
    }
}

impl TaskSpawner for TokioTaskSpawner {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        let task = self.handle.spawn(future);
        Ok(Box::new(TokioAbortHandle(task.abort_handle())))
    }
}
