//! One owner, one expected-base transition (ADRs 0023 and 0025). Only a
//! live in-process proposal can enter the write phase. A receipt query
//! after a lost reply can never turn into a new save.

mod review;

use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};

use collective_fs::public_v1::build::Batch;
use collective_fs::public_v1::reader::ReadError;
use collective_object::{
    CommitBounds, EncodedObject, FormatPolicy::DurableOnly, ObjectBounds,
    verify_and_decode_envelope,
};
use collective_runtime::{DeterministicRng, RngSource};
use collective_storage::{LocalStore, LocalStoreError, RecordKey, StoreRecord};
use collective_tokio::os_rng_source;
use collective_working_folder::{
    Catalog, Directory, Edition, Error as FolderError, FolderKey, History, SaveMutations,
    SaveRequest,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::owner::{Handle, Step, Work};
use super::{
    Account, Action, Command, Console, Error, Failure, Intent, Interrupt, Job, Report, Target,
    Terminal, args::valid_path, owner_request, terminal,
};
use crate::working_folder::encode_edition;
use crate::working_folder::review::{Base, BaseError, Change, Frozen, ReviewFolder};
pub(super) use review::Review;

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    caller: PathBuf,
    identity: (u64, u64),
    intent: Save,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Save {
    Review { operation: [u8; 16], note: String },
    Resolve(Ticket),
}

/// A caller can identify an approval across a lost reply without receiving
/// the protected folder key or a permit to write anything.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::session) struct Ticket {
    operation: [u8; 16],
    base: [u8; 32],
    pub number: u64,
    commit: [u8; 32],
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(in crate::session) enum Status {
    Saved(Ticket),
    NotSaved(Ticket),
}

pub(super) struct Pending {
    original: Catalog,
    caller: Directory,
    frozen: Frozen,
    expected: SaveRequest,
    commit: EncodedObject,
    ticket: Ticket,
}

impl Request {
    fn check(&self) -> Result<(), Failure> {
        if !valid_path(&self.caller) {
            return Err(Failure::SaveInput);
        }
        if let Save::Review { note, .. } = &self.intent
            && note.len() > CommitBounds::PUBLIC_V1.max_commit_message_bytes
        {
            return Err(Failure::SaveNote);
        }
        Ok(())
    }

    fn reopen(&self) -> Result<Directory, Failure> {
        self.check()?;
        let caller = Directory::open(&self.caller).map_err(folder_error)?;
        if caller.location().1 != self.identity {
            return Err(Failure::SaveChanged);
        }
        Ok(caller)
    }

    pub(super) fn accepts(&self, status: Status, review: Option<Report>) -> bool {
        match self.intent {
            Save::Review { .. } => review == Some(Report::Save(status)),
            Save::Resolve(ticket) => {
                review.is_none()
                    && matches!(status, Status::Saved(t) | Status::NotSaved(t) if t == ticket)
            }
        }
    }
}

/// Internal entrypoint for #354. Retain the ticket on lost acknowledgement.
/// With a ticket this is strictly a lookup, including after an owner restart.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "save command wiring belongs to #354")
)]
pub(in crate::session) async fn run(
    root: &Path,
    command: &Command,
    note: String,
    ticket: &mut Option<Ticket>,
    interrupt: &mut Interrupt,
) -> Result<Status, Error> {
    if !matches!(command.intent, Intent::Status) || command.non_interactive || !terminal() {
        return Err(Failure::SaveTerminal.into());
    }
    let caller = Directory::current().map_err(folder_error)?;
    let intent = match *ticket {
        Some(old) => Save::Resolve(old),
        None => {
            let mut operation = [0; 16];
            os_rng_source()
                .map_err(|_| Failure::Unavailable)?
                .crypto_stream("working-folder-save")
                .fill_bytes(&mut operation);
            Save::Review { operation, note }
        }
    };
    let result = request(
        root,
        command.target()?,
        &caller,
        intent,
        &mut review::Caller(ticket),
        Account::default(),
        interrupt,
    )
    .await;
    match result {
        Err(Error::Interrupted) if ticket.is_some() => Err(Failure::UnknownOutcome.into()),
        other => other,
    }
}

pub(super) async fn request(
    root: &Path,
    target: Target,
    caller: &Directory,
    intent: Save,
    tty: &mut impl Terminal,
    account: Account,
    interrupt: &mut Interrupt,
) -> Result<Status, Error> {
    let (path, identity) = caller.location();
    let request = Request {
        caller: path.to_owned(),
        identity,
        intent,
    };
    request.check()?;
    let job = Job {
        target,
        action: Action::Save(Box::new(request)),
    };
    if serde_json::to_vec(&job)
        .map_err(|_| Failure::SaveInput)?
        .len()
        > crate::control::MAX_BODY
    {
        return Err(Failure::SaveInput.into());
    }
    match owner_request(root, job, tty, account, interrupt).await {
        Ok(Report::Save(status)) => Ok(status),
        Ok(_) | Err(Error::Unknown) => Err(Failure::UnknownOutcome.into()),
        Err(error) => Err(error),
    }
}

fn folder_error(error: FolderError) -> Failure {
    match error {
        FolderError::Storage(error) => error.into(),
        FolderError::Cancelled => Failure::Cancelled,
        FolderError::OperationConflict => Failure::SaveConflict,
        FolderError::BaseChanged(_) | FolderError::Changed(_) => Failure::SaveChanged,
        FolderError::Inaccessible { source, .. }
            if source.kind() == io::ErrorKind::FileTooLarge =>
        {
            Failure::SaveLimit
        }
        FolderError::InvalidCommit
        | FolderError::InvalidEditionNumber
        | FolderError::ExcludedInBase(_) => Failure::Corrupt,
        _ => Failure::SaveInput,
    }
}

async fn base(store: &dyn LocalStore, edition: Option<&Edition>) -> Result<Base, Failure> {
    let Some(edition) = edition else {
        return Ok(Base::empty());
    };
    Base::read_store(store, &edition.commit)
        .await
        .map_err(|error| {
            let source = match error {
                BaseError::ReadCommit(source) => source,
                BaseError::InvalidCommit(_) => return Failure::Corrupt,
                BaseError::Tree(error) => match error.source {
                    ReadError::ResourceLimit => return Failure::SaveLimit,
                    ReadError::Fetch { source, .. } => source,
                    _ => return Failure::Corrupt,
                },
            };
            match source {
                LocalStoreError::UnavailableLocally => Failure::Corrupt,
                error => error.into(),
            }
        })
}

// The account and folder IDs, numbers and public v1 CIDs have fixed widths.
fn basis(store: [u8; 16], key: FolderKey, revision: u64, previous: Option<&Edition>) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(store);
    hash.update(key.as_bytes());
    hash.update(revision.to_be_bytes());
    if let Some(previous) = previous {
        hash.update(previous.number.to_be_bytes());
        hash.update(previous.commit.as_canonical_bytes());
    }
    hash.finalize().into()
}

fn current_basis(store: [u8; 16], history: &History) -> [u8; 32] {
    basis(
        store,
        history.key(),
        history.revision(),
        history.saved_base(),
    )
}

impl Ticket {
    /// Catalog::open has checked all pins, receipts, tips and graphs after
    /// engine recovery. Also check the selected filesystem in its own schema.
    async fn resolve(&self, handle: &dyn Handle, history: &History) -> Result<Status, Failure> {
        let store = handle.store_id()?;
        if let Some(row) = history
            .receipts()
            .find(|row| row.operation == self.operation)
        {
            if self.number != row.edition.number
                || self.commit != row.edition.commit.digest()
                || self.base
                    != basis(
                        store,
                        history.key(),
                        row.expected_revision,
                        row.previous.as_ref(),
                    )
            {
                return Err(Failure::SaveConflict);
            }
            base(handle.local(), Some(&row.edition)).await?;
            return Ok(Status::Saved(*self));
        }
        if self.base != current_basis(store, history)
            || self.number != history.next_number().map_err(folder_error)?
        {
            return Err(Failure::SaveChanged);
        }
        base(handle.local(), history.saved_base()).await?;
        Ok(Status::NotSaved(*self))
    }
}

pub(super) async fn execute(
    target: &Target,
    handle: &dyn Handle,
    request: &Request,
    approved: Option<Box<Pending>>,
    work: &Work,
) -> Result<Step, Failure> {
    let caller = request.reopen()?;
    let store = handle.local();
    let catalog = Catalog::open(&target.account, store)
        .await
        .map_err(folder_error)?;
    let history = catalog.history(&caller).map_err(folder_error)?;
    work.check()?;
    let (operation, note) = match &request.intent {
        Save::Resolve(ticket) => {
            return Ok(Step::Done(Report::Save(
                ticket.resolve(handle, history).await?,
            )));
        }
        Save::Review { operation, note } => (*operation, note),
    };
    if let Some(approved) = approved {
        let status = approved.commit(target, handle, history, work).await?;
        return Ok(Step::Done(Report::Save(status)));
    }
    if history.receipts().any(|row| row.operation == operation) {
        return Err(Failure::SaveConflict);
    }

    let previous = history.saved_base();
    let current = base(store, previous).await?;
    let review = catalog
        .registry()
        .review(&caller, current, work.cancel.clone())
        .map_err(folder_error)?;
    if review
        .changes()
        .values()
        .all(|change| matches!(change, Change::Unchanged(_)))
    {
        return Err(Failure::NothingChanged);
    }
    let text = review.to_string();
    let folder = review.folder().root().to_owned();
    let frozen = review.freeze();
    let commit = encode_edition(frozen.root(), previous.map(|e| &e.commit), note)
        .map_err(|_| Failure::SaveInput)?;
    let number = history.next_number().map_err(folder_error)?;
    let expected = history
        .propose(operation, number, &commit)
        .map_err(folder_error)?;
    let ticket = Ticket {
        operation,
        base: current_basis(handle.store_id()?, history),
        number,
        commit: commit
            .cid()
            .digest()
            .try_into()
            .map_err(|_| Failure::Corrupt)?,
    };
    let question = Review {
        target: target.clone(),
        request: request.clone(),
        ticket,
        previous: previous.map(|e| e.number),
        folder,
        text,
    };
    question
        .validate(target, request)
        .map_err(|_| Failure::SaveInput)?;
    work.check()?;
    Ok(Step::Review(
        Box::new(question),
        Box::new(Pending {
            original: catalog,
            caller,
            frozen,
            expected,
            commit,
            ticket,
        }),
    ))
}

impl Pending {
    async fn commit(
        self,
        target: &Target,
        handle: &dyn Handle,
        history: &History,
        work: &Work,
    ) -> Result<Status, Failure> {
        if history
            .outcome(&self.expected)
            .map_err(folder_error)?
            .is_some()
        {
            return self.ticket.resolve(handle, history).await;
        }
        let previous = history.saved_base();
        if self.ticket.base != current_basis(handle.store_id()?, history) {
            return Err(Failure::SaveChanged);
        }
        let store = handle.local();
        let current = base(store, previous).await?;
        let tree = self
            .frozen
            .revalidate(
                self.original.registry(),
                &self.caller,
                current,
                work.cancel.clone(),
            )
            .map_err(folder_error)?;
        let changes = Catalog::prepare_save(&target.account, store, &self.caller, &self.expected)
            .await
            .map_err(folder_error)?;
        let puts = records(tree, self.commit, changes)?;
        work.check()?;
        handle.preflight(&puts)?;
        for put in puts {
            work.check()?;
            match &put.key {
                RecordKey::Object(cid) => store.put_object(cid, put.value).await?,
                RecordKey::Pin(cid) => store.pin_object(cid).await?,
                RecordKey::Metadata(ns, key) => store.put_metadata(ns, key, put.value).await?,
                RecordKey::Control(_) => return Err(Failure::Corrupt),
            }
            #[cfg(test)]
            handle.staged(&put.key)?;
        }
        work.check()?;
        store.flush().await?;
        Ok(Status::Saved(self.ticket))
    }
}

fn records(
    tree: Batch,
    commit: EncodedObject,
    changes: SaveMutations,
) -> Result<Vec<StoreRecord>, Failure> {
    let mut seen = BTreeSet::new();
    let mut puts = Vec::with_capacity(tree.objects().len() + 5);
    for (cid, raw) in tree.objects().chain([(commit.cid(), commit.raw_bytes())]) {
        let envelope = verify_and_decode_envelope(cid, raw, &ObjectBounds::PUBLIC_V1, DurableOnly)
            .map_err(|_| Failure::Corrupt)?;
        if !envelope.links().iter().all(|child| seen.contains(child)) || !seen.insert(cid) {
            return Err(Failure::Corrupt);
        }
        puts.push(StoreRecord {
            key: RecordKey::Object(cid.clone()),
            value: raw.into(),
        });
    }
    puts.push(StoreRecord {
        key: RecordKey::Pin(changes.pin),
        value: [].into(),
    });
    puts.extend(changes.puts.map(|put| StoreRecord {
        key: RecordKey::Metadata(put.namespace, put.key.into_boxed_slice()),
        value: put.value,
    }));
    Ok(puts)
}
