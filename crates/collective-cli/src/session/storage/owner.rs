//! One blocking owner, independent of the preview and the registry gate.
//! Only put a handle back after the caller and the worker both finish.

use std::io;
use std::path::Path;
use std::sync::Arc;

use collective_runtime::CancellationToken;
use collective_storage_fs::PrivateLocation;
use tokio::sync::{Mutex, mpsc, oneshot};

use super::{Action, Change, Failure, Job, Outcome, Report, Target, Terminal, disk::Disk};
use crate::control::{Confirmation, Rejection, Reply, VaultQuestion};

pub(super) enum Opened {
    Absent,
    Ready(Box<dyn Handle>),
    RetirementFinished,
}

pub(super) trait AccountStoreBackend: Send + Sync {
    fn inspect(&self, path: &Path) -> io::Result<PrivateLocation>;

    /// `Absent` requires verified absence, never a failed open.
    fn open(&self, job: &Job, work: &Work) -> Result<Opened, Failure>;
}

pub(super) trait Handle: Send {
    fn verify(&self, target: &Target) -> Outcome;
    fn rotate(&self, job: &Job, work: &Work) -> Outcome;
    fn retire(self: Box<Self>, job: &Job, work: &Work) -> Result<(), Failure>;
}

pub(super) struct Work {
    pub cancel: CancellationToken,
    question: mpsc::Sender<(VaultQuestion, oneshot::Sender<bool>)>,
}

impl Work {
    pub fn check(&self) -> Result<(), Failure> {
        if self.cancel.is_cancelled() || self.question.is_closed() {
            return Err(Failure::Cancelled);
        }
        Ok(())
    }

    #[cfg(any(target_os = "linux", test))]
    pub fn confirmation(&self) -> impl Fn(VaultQuestion) -> bool + Send + Sync + 'static {
        let question = self.question.clone();
        move |change| {
            let (reply, answer) = oneshot::channel();
            question.blocking_send((change, reply)).is_ok()
                && matches!(answer.blocking_recv(), Ok(true))
        }
    }
}

pub(super) trait Dialog {
    async fn wait<T>(&mut self, work: impl Future<Output = T>) -> io::Result<T>;
    async fn confirm(&mut self, change: VaultQuestion) -> io::Result<bool>;
}

impl<T: Terminal> Dialog for T {
    async fn wait<U>(&mut self, work: impl Future<Output = U>) -> io::Result<U> {
        Ok(work.await)
    }

    async fn confirm(&mut self, change: VaultQuestion) -> io::Result<bool> {
        self.saved(change).await
    }
}

impl Dialog for Confirmation<'_> {
    async fn wait<T>(&mut self, work: impl Future<Output = T>) -> io::Result<T> {
        self.while_connected(work).await
    }

    async fn confirm(&mut self, change: VaultQuestion) -> io::Result<bool> {
        self.vault_reopened(change).await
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
        let mut review = job.action.questions();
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
        while let Some((change, reply)) = caller.wait(questions.recv()).await? {
            if preparing && already {
                return Err(io::ErrorKind::InvalidData.into());
            }
            review.check(change)?;
            review.declined = !caller.confirm(change).await?;
            reply
                .send(!review.declined)
                .map_err(|_| io::ErrorKind::ConnectionAborted)?;
        }
        let (result, mut slot) = caller
            .wait(worker)
            .await?
            .map_err(|_| io::ErrorKind::Other)?;
        let _ = guard.disarm();
        Ok(match result {
            Ok((report, active)) if !review.declined => {
                *slot = active;
                if preparing && already {
                    Err(Failure::Already)
                } else {
                    Ok(report)
                }
            }
            Ok(_) => Err(Failure::Cancelled),
            Err(error) => Err(error),
        })
    }

    pub(crate) async fn shutdown(self) {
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
) -> Result<(Report, Option<Active>), Failure> {
    work.check()?;
    let active = match current {
        Some(active) => active,
        None => {
            let handle = match backend.open(&job, work)? {
                Opened::Ready(handle) => handle,
                Opened::Absent if matches!(job.action, Action::Verify { .. }) => {
                    return Ok((Report::Absent, None));
                }
                Opened::Absent => return Err(Failure::Missing),
                Opened::RetirementFinished => return Ok((Report::Retired, None)),
            };
            Active {
                target: job.target.clone(),
                handle,
                cancel: work.cancel.clone(),
            }
        }
    };
    work.check()?;
    let verified = active.handle.verify(&active.target)?;
    job.check_review(backend)?;
    work.check()?;
    let report = match job.action {
        Action::Prepare(_) => Report::Prepared,
        Action::Verify { .. } => verified,
        Action::Change(Change::Rotate, _) => active.handle.rotate(&job, work)?,
        Action::Change(Change::Retire, _) => {
            active.handle.retire(&job, work)?;
            return Ok((Report::Retired, None));
        }
    };
    work.check()?;
    Ok((report, Some(active)))
}
