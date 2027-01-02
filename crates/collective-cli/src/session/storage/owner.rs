//! One blocking owner, independent of the preview and the registry gate.
//! Only put a handle back after the caller and the worker both finish.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::mpsc::{SyncSender, sync_channel};

use collective_runtime::CancellationToken;
use collective_storage::{LocalStore, StoreRecord};
use collective_storage_fs::PrivateLocation;
use tokio::sync::{Mutex, mpsc};

use super::{
    Action, Change, Failure, Job, Outcome, Report, Target, Terminal, create, disk::Disk, publisher,
    save,
};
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
    fn store_id(&self) -> Result<[u8; 16], Failure>;
    fn local(&self) -> &dyn LocalStore;
    fn preflight(&self, puts: &[StoreRecord]) -> Result<(), Failure>;
    #[cfg(test)]
    fn staged(&self, _key: &collective_storage::RecordKey) -> Result<(), Failure> {
        Ok(())
    }
    fn rotate(&self, job: &Job, work: &Work) -> Outcome;
    fn retire(self: Box<Self>, job: &Job, work: &Work) -> Result<(), Failure>;
    fn publisher(
        &self,
        job: &Job,
        request: &publisher::Request,
        work: &Work,
    ) -> Result<publisher::Status, Failure>;
}

pub(super) enum Question {
    #[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
    Vault(VaultQuestion),
    Publisher(Box<publisher::Review>),
    Save(Box<save::Review>),
    Register(Box<create::Review>),
    // Local-only recovery prompts never cross IPC.
    Recovery(String),
}

pub(super) struct Work {
    pub cancel: CancellationToken,
    question: mpsc::Sender<(Question, SyncSender<bool>)>,
}

// Only the dedicated blocking owner asks, one question at a time. A
// provider can call back while polling a store future: don't nest block_on.
fn ask(
    channel: &mpsc::Sender<(Question, SyncSender<bool>)>,
    question: Question,
) -> Result<bool, Failure> {
    let (reply, answer) = sync_channel(1);
    channel
        .try_send((question, reply))
        .map_err(|_| Failure::Cancelled)?;
    answer.recv().map_err(|_| Failure::Cancelled)
}

impl Work {
    pub fn check(&self) -> Result<(), Failure> {
        if self.cancel.is_cancelled() || self.question.is_closed() {
            return Err(Failure::Cancelled);
        }
        Ok(())
    }

    pub fn review_recovery(&self, text: String) -> Result<(), Failure> {
        self.check()?;
        if !ask(&self.question, Question::Recovery(text))? {
            return Err(Failure::RecoveryDeclined);
        }
        self.check()
    }

    #[cfg(any(target_os = "linux", test))]
    pub fn confirmation(&self) -> impl Fn(VaultQuestion) -> bool + Send + Sync + 'static {
        let question = self.question.clone();
        move |change| matches!(ask(&question, Question::Vault(change)), Ok(true))
    }

    pub fn review(&self, review: publisher::Review) -> Result<(), Failure> {
        self.check()?;
        if !ask(&self.question, Question::Publisher(Box::new(review)))? {
            return Err(Failure::BindingDeclined);
        }
        self.check()
    }
}

pub(super) trait Dialog {
    async fn wait<T>(&mut self, work: impl Future<Output = T>) -> io::Result<T>;
    async fn confirm(&mut self, question: Question) -> io::Result<bool>;
}

impl<T: Terminal> Dialog for T {
    async fn wait<U>(&mut self, work: impl Future<Output = U>) -> io::Result<U> {
        Ok(work.await)
    }

    async fn confirm(&mut self, question: Question) -> io::Result<bool> {
        match question {
            Question::Vault(change) => self.saved(change).await,
            Question::Publisher(review) => review.ask(self).await,
            Question::Save(review) => review.ask(self).await,
            Question::Register(review) => review.ask(self).await,
            Question::Recovery(_) => Err(io::ErrorKind::InvalidData.into()),
        }
    }
}

impl Dialog for Confirmation<'_> {
    async fn wait<T>(&mut self, work: impl Future<Output = T>) -> io::Result<T> {
        self.while_connected(work).await
    }

    async fn confirm(&mut self, question: Question) -> io::Result<bool> {
        match question {
            Question::Vault(change) => self.vault_reopened(change).await,
            Question::Publisher(review) => {
                let body = serde_json::to_vec(&review).map_err(|_| io::ErrorKind::InvalidData)?;
                self.publisher_review(&body).await
            }
            Question::Save(review) => {
                let body = serde_json::to_vec(&review).map_err(|_| io::ErrorKind::InvalidData)?;
                self.folder_review(&body).await
            }
            Question::Register(review) => {
                let body = serde_json::to_vec(&review).map_err(|_| io::ErrorKind::InvalidData)?;
                self.folder_review(&body).await
            }
            Question::Recovery(_) => Err(io::ErrorKind::InvalidData.into()),
        }
    }
}

struct Active {
    target: Target,
    handle: Box<dyn Handle>,
    cancel: CancellationToken,
}

pub(super) enum Step {
    Done(Report),
    Review(Box<save::Review>, Box<save::Pending>),
    Register(Box<create::Review>, Box<create::Pending>),
}

enum Approved {
    Save(Box<save::Pending>),
    Register(Box<create::Pending>),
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
        let mut checked = None;
        loop {
            let Some(body) = connection.storage_request().await? else {
                return Ok(Ok(Vec::new()));
            };
            let Ok(job) = serde_json::from_slice::<Job>(&body) else {
                return Ok(Err(Rejection::Malformed));
            };
            if body.len() > crate::control::MAX_BODY
                && !matches!(job.action, Action::Register { .. } | Action::CheckSetup(_))
            {
                return Ok(Err(Rejection::TooLarge));
            }
            // The only continuation is the exact proposal the owner
            // checked on this stream, now approved at the caller.
            match (&job.action, checked.take()) {
                (Action::CheckSetup(proposal), None) => {
                    checked = Some((job.target.clone(), proposal.clone()));
                }
                (
                    Action::Register {
                        setup: Some(approval),
                        ..
                    },
                    Some((target, proposal)),
                ) if job.target == target && *approval == proposal => {}
                (Action::Register { setup: Some(_), .. }, _) | (_, Some(_)) => {
                    return Ok(Err(Rejection::Malformed));
                }
                _ => {}
            }
            let result = match job.validate(root) {
                Ok(()) => self.execute(job, &mut connection).await?,
                Err(error) => Err(error),
            };
            if checked.is_none() || result != Ok(Report::Absent) {
                return Ok(serde_json::to_vec(&result).map_err(|_| Rejection::Failed));
            }
        }
    }

    pub(super) async fn execute(&self, job: Job, caller: &mut impl Dialog) -> io::Result<Outcome> {
        let job = Arc::new(job);
        let mut approved = None;
        loop {
            match self.phase(job.clone(), caller, approved.take()).await? {
                Err(error) => return Ok(Err(error)),
                Ok(Step::Done(report)) => return Ok(Ok(report)),
                Ok(Step::Review(review, pending)) => {
                    // The handle is back in the slot. Neither the write gate
                    // nor its cancellation guard can span the caller's prompt.
                    if !caller.confirm(Question::Save(review)).await? {
                        return Ok(Err(Failure::SaveDeclined));
                    }
                    approved = Some(Approved::Save(pending));
                }
                Ok(Step::Register(review, pending)) => {
                    if !caller.confirm(Question::Register(review)).await? {
                        return Ok(Err(Failure::RegistrationDeclined));
                    }
                    approved = Some(Approved::Register(pending));
                }
            }
        }
    }

    async fn phase(
        &self,
        job: Arc<Job>,
        caller: &mut impl Dialog,
        approved: Option<Approved>,
    ) -> io::Result<Result<Step, Failure>> {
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
        let publishing = matches!(job.action, Action::Publisher(_));
        let mut review = job.action.questions();
        if let Action::Prepare(approval)
        | Action::CheckSetup(approval)
        | Action::Register {
            setup: Some(approval),
            ..
        } = &job.action
            && !approval.limits.valid()
        {
            return Ok(Err(Failure::Changed));
        }
        match (&job.action, &approved) {
            (Action::CheckSetup(_) | Action::Register { setup: Some(_), .. }, None)
                if slot.is_some() =>
            {
                return Ok(Err(Failure::Changed));
            }
            (_, Some(Approved::Register(_))) if slot.is_none() => {
                return Ok(Err(Failure::Changed));
            }
            _ => {}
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
            let result = access(current, backend.as_ref(), &job, approved, &work);
            // Drop the handle before releasing the gate on a cancelled task.
            (result, slot)
        });
        let mut reviewed = false;
        while let Some((question, reply)) = caller.wait(questions.recv()).await? {
            match &question {
                Question::Publisher(_)
                    if publishing && !reviewed && review.asked.is_empty() && !review.declined =>
                {
                    reviewed = true;
                }
                Question::Vault(change) if !(preparing && already) && (!publishing || reviewed) => {
                    review.check(*change)?;
                }
                _ => return Err(io::ErrorKind::InvalidData.into()),
            }
            review.declined = !caller.confirm(question).await?;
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
                Question::Vault(change) => tty.saved(change).await?,
                Question::Recovery(text) => {
                    let answer = tty
                        .ask(&text)
                        .await
                        .map_err(|_| io::ErrorKind::Interrupted)?;
                    super::prompt::yes(&answer)
                }
                Question::Publisher(_) | Question::Save(_) | Question::Register(_) => {
                    return Err(io::ErrorKind::InvalidData.into());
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
    job: &Job,
    approved: Option<Approved>,
    work: &Work,
) -> Result<(Step, Option<Active>), Failure> {
    work.check()?;
    let active = match current {
        Some(active) => active,
        None => {
            // Setup is a one-time, explicit operation. The registration
            // itself (including revalidation) can never initialize a store.
            let preparation;
            let opening = if let Action::Register {
                request,
                setup: Some(approval),
            } = &job.action
            {
                request.before_setup(&job.target)?;
                preparation = Job {
                    target: job.target.clone(),
                    action: Action::Prepare(approval.clone()),
                };
                &preparation
            } else {
                job
            };
            let handle = match backend.open(opening, work)? {
                Opened::Ready(handle) => handle,
                Opened::Absent
                    if matches!(job.action, Action::Verify { .. } | Action::CheckSetup(_)) =>
                {
                    return Ok((Step::Done(Report::Absent), None));
                }
                Opened::Absent => return Err(Failure::Missing),
                Opened::RetirementFinished
                    if matches!(job.action, Action::Change(Change::Retire, _)) =>
                {
                    return Ok((Step::Done(Report::Retired), None));
                }
                Opened::RetirementFinished => return Err(Failure::Retiring),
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
    let report = match &job.action {
        Action::CheckSetup(_) => return Err(Failure::Changed),
        Action::Prepare(_) => Report::Prepared,
        Action::Verify { .. } => verified,
        Action::Change(Change::Rotate, _) => active.handle.rotate(job, work)?,
        Action::Change(Change::Retire, _) => {
            active.handle.retire(job, work)?;
            return Ok((Step::Done(Report::Retired), None));
        }
        Action::Publisher(request) => {
            let status = active.handle.publisher(job, request, work)?;
            work.check()?;
            active.handle.verify(&active.target)?;
            Report::Publisher(status)
        }
        Action::Save(request) => {
            if matches!(verified, Report::ReadOnly { .. }) {
                return Err(Failure::Pending);
            }
            let approved = match approved {
                Some(Approved::Save(pending)) => Some(pending),
                None => None,
                _ => return Err(Failure::Changed),
            };
            let step = tokio::runtime::Handle::current().block_on(save::execute(
                &job.target,
                active.handle.as_ref(),
                request,
                approved,
                work,
            ))?;
            return Ok((step, Some(active)));
        }
        Action::Register { request, setup } => {
            match verified {
                Report::Verified | Report::Pending(_) => {}
                Report::ReadOnly { .. } => return Err(Failure::Pending),
                _ => return Err(Failure::Changed),
            }
            let approved = match approved {
                Some(Approved::Register(pending)) => Some(pending),
                None => None,
                _ => return Err(Failure::Changed),
            };
            let step = tokio::runtime::Handle::current().block_on(create::execute(
                &job.target,
                active.handle.as_ref(),
                request,
                setup.is_some(),
                approved,
                work,
            ))?;
            return Ok((step, Some(active)));
        }
    };
    work.check()?;
    Ok((Step::Done(report), Some(active)))
}
