//! One blocking owner, independent of the preview and the registry gate.
//! Only put a handle back after the caller and the worker both finish.

use std::io;
use std::path::Path;
use std::sync::Arc;

use collective_runtime::CancellationToken;
use collective_storage_fs::PrivateLocation;
use tokio::sync::{Mutex, mpsc, oneshot};

use super::{Action, Failure, Job, Outcome, Report, Target, Terminal, disk::Disk};
use crate::control::{Confirmation, Rejection, Reply};

pub(super) trait AccountStoreBackend: Send + Sync {
    fn inspect(&self, path: &Path) -> io::Result<PrivateLocation>;

    /// `None` requires verified absence, never a failed open.
    fn open(&self, job: &Job, work: &Work) -> Result<Option<Box<dyn Handle>>, Failure>;
}

pub(super) trait Handle: Send {
    fn verify(&self, target: &Target) -> Result<Report, Failure>;
}

// Only a vault confirmation (no caller-supplied prompt) can cross IPC.
type Question = (Option<String>, oneshot::Sender<bool>);

pub(super) struct Work {
    pub cancel: CancellationToken,
    question: mpsc::Sender<Question>,
}

impl Work {
    pub fn check(&self) -> Result<(), Failure> {
        if self.cancel.is_cancelled() || self.question.is_closed() {
            return Err(Failure::Cancelled);
        }
        Ok(())
    }

    pub fn review(&self, text: String) -> Result<(), Failure> {
        self.check()?;
        let (reply, answer) = oneshot::channel();
        self.question
            .blocking_send((Some(text), reply))
            .map_err(|_| Failure::Cancelled)?;
        let approved = answer.blocking_recv().map_err(|_| Failure::Cancelled)?;
        self.check()?;
        approved.then_some(()).ok_or(Failure::RecoveryDeclined)
    }

    #[cfg(any(target_os = "linux", test))]
    pub fn confirmation(&self) -> impl Fn() -> bool + Send + Sync + 'static {
        let question = self.question.clone();
        move || {
            let (reply, answer) = oneshot::channel();
            question.blocking_send((None, reply)).is_ok()
                && matches!(answer.blocking_recv(), Ok(true))
        }
    }
}

pub(super) trait Dialog {
    async fn wait<T>(&mut self, work: impl Future<Output = T>) -> io::Result<T>;
    async fn confirm(&mut self) -> io::Result<bool>;
}

impl<T: Terminal> Dialog for T {
    async fn wait<U>(&mut self, work: impl Future<Output = U>) -> io::Result<U> {
        Ok(work.await)
    }

    async fn confirm(&mut self) -> io::Result<bool> {
        self.saved().await
    }
}

impl Dialog for Confirmation<'_> {
    async fn wait<T>(&mut self, work: impl Future<Output = T>) -> io::Result<T> {
        self.while_connected(work).await
    }

    async fn confirm(&mut self) -> io::Result<bool> {
        self.vault_reopened().await
    }
}

struct Active {
    target: Target,
    handle: Box<dyn Handle>,
    cancel: CancellationToken,
}

pub(crate) struct Account {
    pub(super) backend: Arc<dyn AccountStoreBackend>,
    slot: Arc<Mutex<Option<Active>>>,
}

impl Default for Account {
    fn default() -> Self {
        Self::new(Arc::new(Disk))
    }
}

impl Account {
    pub(super) fn new(backend: Arc<dyn AccountStoreBackend>) -> Self {
        Self {
            backend,
            slot: Arc::default(),
        }
    }

    pub(crate) fn active(&self) -> bool {
        match self.slot.try_lock() {
            Ok(slot) => slot.is_some(),
            Err(_) => true,
        }
    }

    pub(crate) async fn handle(
        &self,
        root: &Path,
        mut connection: Confirmation<'_>,
    ) -> io::Result<Reply> {
        let Some(body) = connection.storage_request().await? else {
            return Ok(Ok(Vec::new()));
        };
        let Ok(job) = serde_json::from_slice::<Job>(&body) else {
            return Ok(Err(Rejection::Malformed));
        };
        let result = match job.target.validate(root) {
            Ok(()) => self.execute(job, &mut connection).await?,
            Err(error) => Err(error),
        };
        Ok(serde_json::to_vec(&result).map_err(|_| Rejection::Failed))
    }

    pub(super) async fn execute(&self, job: Job, caller: &mut impl Dialog) -> io::Result<Outcome> {
        let Ok(mut slot) = self.slot.clone().try_lock_owned() else {
            return Ok(Err(Failure::Busy));
        };
        if slot
            .as_ref()
            .is_some_and(|active| active.target != job.target)
        {
            return Ok(Err(Failure::Busy));
        }
        let preparing = matches!(job.action, Action::Prepare(_));
        if let Action::Prepare(approval) = &job.action
            && !approval.limits.valid()
        {
            return Ok(Err(Failure::Changed));
        }
        let current = slot.take();
        let already = current.is_some();
        let cancel = current
            .as_ref()
            .map(|a| a.cancel.clone())
            .unwrap_or_default();
        let guard = cancel.drop_guard();
        let (question, mut questions) = mpsc::channel(1);
        let backend = self.backend.clone();
        let worker = tokio::task::spawn_blocking(move || {
            let work = Work { cancel, question };
            let result = access(current, backend.as_ref(), job, &work);
            // Drop the handle before releasing the gate on a cancelled task.
            (result, slot)
        });
        if let Some((question, reply)) = caller.wait(questions.recv()).await? {
            if !preparing || already || question.is_some() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let answer = caller.confirm().await?;
            reply
                .send(answer)
                .map_err(|_| io::ErrorKind::ConnectionAborted)?;
        }
        let (result, mut slot) = caller
            .wait(worker)
            .await?
            .map_err(|_| io::ErrorKind::Other)?;
        let _ = guard.disarm();
        Ok(match result {
            Ok(Some((active, report))) => {
                *slot = Some(active);
                match (preparing, already) {
                    (true, true) => Err(Failure::Already),
                    (true, false) => Ok(Report::Prepared),
                    (false, _) => Ok(report),
                }
            }
            Ok(None) if preparing => Err(Failure::Missing),
            Ok(None) => Ok(Report::Absent),
            Err(error) => Err(error),
        })
    }

    /// Local-only work never enters the host protocol. Keep the slot in
    /// the blocking task so shutdown also drains an interrupted key read.
    pub(super) async fn offline(
        &self,
        tty: &mut impl Terminal,
        run: impl FnOnce(&Work) -> Result<String, Failure> + Send + 'static,
    ) -> io::Result<Result<String, Failure>> {
        let slot = self.slot.clone().lock_owned().await;
        let cancel = CancellationToken::new();
        let guard = cancel.drop_guard();
        let (question, mut questions) = mpsc::channel(1);
        let worker = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            run(&Work { cancel, question })
        });
        while let Some((question, reply)) = questions.recv().await {
            let approved = match question {
                None => tty.saved().await?,
                Some(text) => {
                    let answer = tty
                        .ask(&text)
                        .await
                        .map_err(|_| io::ErrorKind::Interrupted)?;
                    super::prompt::yes(&answer)
                }
            };
            reply
                .send(approved)
                .map_err(|_| io::ErrorKind::ConnectionAborted)?;
        }
        let result = worker.await.map_err(|_| io::ErrorKind::Other)?;
        let _ = guard.disarm();
        Ok(result)
    }

    pub(crate) async fn shutdown(&self) {
        // A dropped exchange cancels its token and closes the vault answer
        // channel. Its blocking task still holds the gate until it drains.
        self.slot.lock().await.take();
    }
}

fn access(
    current: Option<Active>,
    backend: &dyn AccountStoreBackend,
    job: Job,
    work: &Work,
) -> Result<Option<(Active, Report)>, Failure> {
    work.check()?;
    let active = match current {
        Some(active) => active,
        None => {
            let Some(handle) = backend.open(&job, work)? else {
                return Ok(None);
            };
            Active {
                target: job.target,
                handle,
                cancel: work.cancel.clone(),
            }
        }
    };
    work.check()?;
    let report = active.handle.verify(&active.target)?;
    work.check()?;
    Ok(Some((active, report)))
}
