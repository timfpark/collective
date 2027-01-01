//! Standalone recovery commands have no wire representation. Only this
//! process owns the recovery pipe and asks for terminal confirmation.

mod audit;
#[cfg(test)]
mod tests;

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use collective_storage::{LocalStoreError, MetadataNamespace};
use collective_storage_fs::{ArchiveLocation, BackupPipe, PrivateLocation, VerifiedBackup};
use collective_working_folder::catalog::{BindingRecord, FOLDERS};
use tokio::runtime::Handle;

use super::args::{Offline, RestoreOptions};
use super::disk::Open;
use super::owner::{Handle as _, Work};
use super::{
    Account, Approval, Command, Error, Failure, Interrupt, Target, Terminal, display_size, overlap,
    registry, standalone,
};

struct Restore {
    options: RestoreOptions,
    notice: String,
    #[cfg(target_os = "linux")]
    settings: super::enrollment::Proposal,
}

enum Task {
    Export(PathBuf, BackupPipe, bool),
    Restore(PathBuf, BackupPipe, Box<Restore>),
    Reconcile(Target),
}

pub(super) async fn run(
    root: &Path,
    command: Command,
    operation: Offline,
    tty: &mut impl Terminal,
    interrupt: &mut Interrupt,
) -> Result<(), Error> {
    let target = command.target()?;
    target.validate(root)?;
    let account = Account::default();
    let prepare = async {
        registry::require_stopped_host(root).await?;
        let task = match operation {
            Offline::Backup(path) => Task::Export(
                path,
                command.pipe.ok_or(Failure::KeyPipe)?,
                command.non_interactive,
            ),
            Offline::Restore(path, options) => {
                let notice = format!(
                    "Standalone | Restore to a new protected account\nStore: {}\n",
                    target.account.join("store").display()
                );
                #[cfg(target_os = "linux")]
                let (settings, options, notice) = {
                    let mut options = options;
                    let mut notice = notice;
                    let settings = super::enrollment::review(
                        account.backend.as_ref(),
                        &target.enrollment,
                        std::mem::take(&mut options.fields),
                        tty,
                        &mut notice,
                    )
                    .await?;
                    (settings, options, notice)
                };
                Task::Restore(
                    path,
                    command.pipe.ok_or(Failure::KeyPipe)?,
                    Box::new(Restore {
                        options,
                        notice,
                        #[cfg(target_os = "linux")]
                        settings,
                    }),
                )
            }
            Offline::Reconcile { known } => {
                let mut source = target.clone();
                source.account = known.map_or_else(Command::default_account, Ok)?;
                source.validate(root)?;
                if overlap(&source.account, &target.account) {
                    return Err(Failure::Evidence.into());
                }
                Task::Reconcile(source)
            }
        };
        if let Task::Export(path, ..) | Task::Restore(path, ..) = &task {
            if overlap(path, root) || overlap(path, &target.account) {
                return Err(Failure::Archive.into());
            }
            #[cfg(target_os = "linux")]
            if overlap(path, &target.enrollment) {
                return Err(Failure::Archive.into());
            }
        }
        Ok::<_, Error>((registry::reserve_storage(root).await?, task))
    };
    let (server, task) = tokio::select! {
        biased;
        () = interrupt.received() => return Err(Error::Interrupted),
        result = prepare => result?,
    };
    let execute = account.offline(tty, move |work| {
        work.check()?;
        match task {
            Task::Export(path, pipe, unattended) => export(&target, &path, pipe, unattended, work),
            Task::Restore(path, pipe, review) => restore(&target, &path, pipe, *review, work),
            Task::Reconcile(source) => reconcile(&target, &source, work),
        }
    });
    let report = standalone(server, &account, execute, interrupt.received()).await?;
    writeln!(io::stderr().lock(), "{report}").map_err(|_| Error::Output)
}

fn export(
    target: &Target,
    path: &Path,
    pipe: BackupPipe,
    unattended: bool,
    work: &Work,
) -> Result<String, Failure> {
    let location = ArchiveLocation::inspect(path).map_err(|_| Failure::Archive)?;
    let owner = Open::required(target, unattended, work)?;
    Handle::current().block_on(audit::check_destination(&owner.store, path))?;
    work.check()?;
    let snapshot = owner
        .store
        .backup(location, pipe)
        .map_err(archive_failure)?;
    Ok(format!(
        "Encrypted snapshot {snapshot} flushed. Keep the key in a separate vault.\n\
         Recovery is not proven. Verify a test restore in a new directory before relying on this backup."
    ))
}

fn archive_failure(error: LocalStoreError) -> Failure {
    if error.is_io() {
        Failure::Archive
    } else {
        error.into()
    }
}

fn check_binding(
    target: &Target,
    ns: &MetadataNamespace,
    key: &[u8],
    value: &[u8],
) -> Result<(), LocalStoreError> {
    if *ns == FOLDERS {
        let binding = BindingRecord::decode(key, value)?;
        if overlap(binding.path(), &target.account) {
            return Err(LocalStoreError::Io(
                "restore would enter a working folder".into(),
            ));
        }
        #[cfg(target_os = "linux")]
        if overlap(binding.path(), &target.enrollment) {
            return Err(LocalStoreError::Io(
                "enrollment would enter a working folder".into(),
            ));
        }
    }
    Ok(())
}

fn restore(
    target: &Target,
    path: &Path,
    pipe: BackupPipe,
    mut review: Restore,
    work: &Work,
) -> Result<String, Failure> {
    let location = PrivateLocation::inspect(&target.account).map_err(|_| Failure::Location)?;
    if let Some(existing) = location.existing().map_err(|_| Failure::Location)?
        && !existing.is_empty().map_err(|_| Failure::Location)?
    {
        return Err(Failure::NewTarget);
    }
    let archive = ArchiveLocation::inspect(path).map_err(|_| Failure::Archive)?;
    let backup = VerifiedBackup::open(archive, pipe, &work.cancel, |ns, key, value| {
        check_binding(target, ns, key, value)
    })
    .map_err(archive_failure)?;
    let limits = review.options.limits(backup.limits())?;
    if backup.logical_bytes() > limits.logical {
        return Err(Failure::Limits);
    }
    let snapshot = backup.snapshot();
    #[cfg(target_os = "linux")]
    let provider = "local KeePassXC vault. Choose Allow, not Allow Once.";
    #[cfg(target_os = "macos")]
    let provider = "macOS Data Protection Keychain on this Mac. Signed app required.";
    review.notice.push_str(&format!(
        "Verified snapshot: {snapshot} ({} of data and records)\n\
         Limits: {} logical; {} on disk including recovery.\n\
         Fresh key: {provider}\n\
         Losing this key loses any work without an independent backup.\n\
         Working files and other stores stay unchanged. No sharing, publication or donation.\n\
         Writes stay blocked until reconciliation. Restore this snapshot? [y/N] ",
        display_size(backup.logical_bytes()),
        display_size(limits.logical),
        display_size(limits.disk)
    ));
    work.review_recovery(review.notice)?;
    let approval = Approval {
        location: location.identity().map_err(|_| Failure::Changed)?,
        limits,
        #[cfg(target_os = "linux")]
        settings: review.settings,
    };
    let owner = Open::restore(target, location, approval, backup, work)?;
    let review = Handle::current().block_on(audit::inspect(&owner.store, &target.account))?;
    Ok(format!(
        "Recovered snapshot {snapshot}. Verified and reopened under a new local key.\n{}\
         Read-only. Run collective storage reconcile with the restored --store-dir and the original --known-store-dir. Nothing shared.",
        review.text
    ))
}

fn reconcile(target: &Target, known: &Target, work: &Work) -> Result<String, Failure> {
    let mut restored = Open::required(target, false, work)?;
    let snapshot = restored
        .store
        .pending_restore()?
        .ok_or(Failure::NotRestored)?;
    let runtime = Handle::current();
    let review = runtime.block_on(audit::inspect(&restored.store, &target.account))?;
    let mut err = io::stderr().lock();
    write!(err, "Recovered snapshot {snapshot}\n{}", review.text).map_err(|_| Failure::Output)?;
    drop(err);
    if !review.ready {
        return Err(Failure::Pending);
    }
    let mut source = Open::required(known, false, work).map_err(|e| match e {
        Failure::Missing | Failure::Location => Failure::Evidence,
        other => other,
    })?;
    let current = source.store.checkpoint()?;
    if current.identity != snapshot.checkpoint.identity {
        return Err(Failure::Evidence);
    }
    writeln!(
        io::stderr().lock(),
        "Known original: {} (revision {})",
        known.account.display(),
        current.revision
    )
    .map_err(|_| Failure::Output)?;
    if current.revision != snapshot.checkpoint.revision {
        let known = runtime.block_on(audit::inspect(&source.store, &known.account))?;
        write!(
            io::stderr().lock(),
            "Known original history:\n{}",
            known.text
        )
        .map_err(|_| Failure::Output)?;
        return Err(Failure::Evidence);
    }
    restored
        .store
        .verify_restore_source(&source.store)
        .map_err(evidence)?;
    work.review_recovery(format!(
        "Current original and recovered inventory match. No folder will be rebound or shared.\n\
         Enable writes to {}? [y/N] ",
        target.account.display()
    ))?;
    restored.verify(target)?;
    source.verify(known)?;
    restored
        .store
        .reconcile(&mut source.store, |store| {
            let again = runtime.block_on(audit::inspect(store, &target.account))?;
            if !again.ready {
                return Err(collective_storage::ProtectionError::ReconciliationRequired.into());
            }
            Ok(())
        })
        .map_err(evidence)?;
    Ok(format!(
        "Reconciled snapshot {snapshot}. Local writes enabled. Nothing shared."
    ))
}

fn evidence(error: LocalStoreError) -> Failure {
    match Failure::from(error) {
        Failure::Pending => Failure::Evidence,
        other => other,
    }
}
