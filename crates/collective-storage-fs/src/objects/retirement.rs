//! The synced rename commits the loss decision before the first deletion.
//! `retiring` is never opened for normal work. Keep an authenticated header
//! until only the final provider item remains, then a single-use receipt.

use std::io::{self, ErrorKind};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::sync::Arc;

use collective_storage::{LocalStoreError, ProtectionError, RecordKey, StoreIdentity, StoreRecord};
use rustix::fs::{AtFlags, Dir, RenameFlags, renameat_with, unlinkat};
use sha2::{Digest, Sha256};

use super::decision::{Head, Layout, SWITCH, context};
use super::generation::remove_key;
use super::{
    AccountLock, GenerationProvider, HEAD, SELECTORS, STORE, Session, io_error, optional, remove,
    sync_dir, take,
};
use crate::{PrivateDirectory, Result, keys, record};

pub(super) const RETIRING: &str = "retiring";
const LAST: &[u8] = b"retire-key-2";
const RECEIPT_LEN: usize = SELECTORS + record::FRAME_OVERHEAD + LAST.len() + 32;

fn directory(account: &PrivateDirectory, name: &str) -> Result<Option<PrivateDirectory>> {
    match account.open_dir(name) {
        Ok(dir) => Ok(Some(dir)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_error(e)),
    }
}

pub(super) fn pending(account: &PrivateDirectory) -> Result<bool> {
    if directory(account, RETIRING)?.is_none() {
        return Ok(false);
    }
    if directory(account, STORE)?.is_some() {
        return Err(LocalStoreError::OutcomeUnknown);
    }
    Ok(true)
}

impl super::FsLocalStore {
    /// Return the directory's device and inode and whether retirement has
    /// begun. Recheck both under the owner lock after terminal review.
    /// This neither inspects the header nor proves a usable store exists.
    pub fn review_target(account: &PrivateDirectory) -> Result<((u64, u64), bool)> {
        let retiring = pending(account)?;
        let name = if retiring { RETIRING } else { STORE };
        let dir = directory(account, name)?.ok_or(ProtectionError::IncompleteCreation)?;
        let metadata = dir
            .reopen()
            .map_err(io_error)?
            .metadata()
            .map_err(io_error)?;
        Ok(((metadata.dev(), metadata.ino()), retiring))
    }
}

// Enumerate only to veto unexpected entries. No discovered name can ever
// select a generation, authorize a provider operation or become a delete.
fn check_files(dir: &PrivateDirectory, layout: Option<Layout>) -> Result<()> {
    let mut allowed = vec![HEAD.to_owned()];
    if let Some(layout) = layout {
        allowed.push(SWITCH.to_owned());
        allowed.extend(layout.active.files());
        if let Some((_, spare)) = layout.spare {
            allowed.extend(spare.files());
        }
    }
    let entries = Dir::read_from(&dir.reopen().map_err(io_error)?)
        .map_err(io::Error::from)
        .map_err(io_error)?;
    for entry in entries {
        let entry = entry.map_err(io::Error::from).map_err(io_error)?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }
        let name = allowed
            .iter()
            .find(|s| s.as_bytes() == name)
            .ok_or(LocalStoreError::OutcomeUnknown)?;
        dir.open_file(name).map_err(io_error)?;
    }
    Ok(())
}

pub(super) fn begin(session: Session, provider: &impl GenerationProvider) -> Result<()> {
    let dir = &session.db.files.dir;
    session.check()?;
    check_files(dir, Some(session.head.layout))?;
    drop(session.head.unlock_again(dir, provider)?);
    session.head.barrier(dir)?;
    let Session {
        owner,
        db,
        head,
        lease,
        ..
    } = session;
    let dir = db.files.dir.clone();
    db.close()?;
    owner.check()?;
    lease.recheck()?;
    head.check(&dir)?;
    drop(lease);
    let account = owner.account.reopen().map_err(io_error)?;
    renameat_with(&account, STORE, &account, RETIRING, RenameFlags::NOREPLACE)
        .map_err(io::Error::from)
        .map_err(io_error)?;
    sync_dir(&owner.account)?;
    head.check(&owner.account.open_dir(RETIRING).map_err(io_error)?)?;
    #[cfg(test)]
    cut!(RetirementStarted);
    finish(owner, provider)
}

pub(super) fn finish(owner: AccountLock, provider: &impl GenerationProvider) -> Result<()> {
    owner.check()?;
    provider.authorize_change()?;
    if !pending(&owner.account)? {
        return Err(LocalStoreError::OutcomeUnknown);
    }
    sync_dir(&owner.account)?;
    let dir = owner.account.open_dir(RETIRING).map_err(io_error)?;
    if !dir.is_empty().map_err(io_error)? {
        let file = dir.open_file(HEAD).map_err(io_error)?;
        if file.metadata().map_err(io_error)?.len() != RECEIPT_LEN as u64 {
            remove_copies(&dir, &owner, provider)?;
        }
        drop(file);
        finish_key(&dir, &owner, provider)?;
    }
    owner.check()?;
    sync_dir(&dir)?;
    let account = owner.account.reopen().map_err(io_error)?;
    if !dir.is_empty().map_err(io_error)? {
        return Err(LocalStoreError::OutcomeUnknown);
    }
    unlinkat(&account, RETIRING, AtFlags::REMOVEDIR)
        .map_err(io::Error::from)
        .map_err(io_error)?;
    sync_dir(&owner.account)?;
    if pending(&owner.account)? || directory(&owner.account, STORE)?.is_some() {
        return Err(LocalStoreError::OutcomeUnknown);
    }
    Ok(())
}

fn remove_copies(
    dir: &PrivateDirectory,
    owner: &AccountLock,
    provider: &impl GenerationProvider,
) -> Result<()> {
    let (head, mut lease) = Head::open(dir, provider)?;
    if head.decision.pending() {
        return Err(LocalStoreError::OutcomeUnknown);
    }
    check_files(dir, Some(head.layout))?;
    head.barrier(dir)?;
    if let Some(file) = optional(dir, SWITCH)? {
        remove(dir, SWITCH, &file)?;
    }
    if let Some((_, spare)) = head.layout.spare {
        spare.remove_files(dir, owner, lease.as_ref(), &head)?;
        owner.check()?;
        head.check(dir)?;
        drop(lease);
        remove_key(provider, spare.id)?;
        owner.check()?;
        lease = head.unlock_again(dir, provider)?;
    }
    let active = head.layout.active;
    active.remove_files(dir, owner, lease.as_ref(), &head)?;
    check_files(dir, None)?;

    let key = RecordKey::Control(LAST.into());
    let sealed = lease.seal(
        context(lease.as_ref(), LAST)?,
        &StoreRecord {
            key,
            value: Arc::from([]),
        },
    )?;
    let mut bytes = Vec::with_capacity(RECEIPT_LEN);
    bytes.extend(active.id.format_version.to_be_bytes());
    bytes.extend(active.id.store);
    bytes.extend(active.id.generation);
    bytes.extend_from_slice(&sealed);
    bytes.extend(checksum(provider, &bytes));
    owner.check()?;
    Head::replace(dir, lease.as_ref(), owner, Some(&head), &bytes)?;
    #[cfg(test)]
    cut!(FinalKeyOnly);
    Ok(())
}

// Once the key is gone only an absence check is possible. Detect damage
// and a different enrollment even then. This checksum grants NO authority.
fn checksum(provider: &impl GenerationProvider, bytes: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(LAST);
    provider.bind_receipt(&mut digest);
    digest.update(bytes);
    digest.finalize().into()
}

fn finish_key(
    dir: &PrivateDirectory,
    owner: &AccountLock,
    provider: &impl GenerationProvider,
) -> Result<()> {
    check_files(dir, None)?;
    let file = dir.open_file(HEAD).map_err(io_error)?;
    let mut bytes = [0; RECEIPT_LEN];
    file.read_exact_at(&mut bytes, 0).map_err(io_error)?;
    let (mut fields, digest) = bytes.split_at(RECEIPT_LEN - 32);
    if file.metadata().map_err(io_error)?.len() != RECEIPT_LEN as u64
        || digest != checksum(provider, fields)
    {
        return Err(ProtectionError::CannotVerifyStore.into());
    }
    let id = StoreIdentity {
        format_version: u32::from_be_bytes(take(&mut fields)?),
        store: take(&mut fields)?,
        generation: take(&mut fields)?,
    };
    if id.format_version != keys::VERSION {
        return Err(ProtectionError::CannotVerifyStore.into());
    }
    dir.sync_file(HEAD, &file)?;
    owner.check()?;
    match provider.unlock(id) {
        Ok(lease) => {
            let record = lease.open(context(lease.as_ref(), LAST)?, fields)?;
            if lease.identity() != id
                || record.key != RecordKey::Control(LAST.into())
                || !record.value.is_empty()
            {
                return Err(ProtectionError::CannotVerifyStore.into());
            }
            owner.check()?;
            dir.recheck_file(HEAD, &file).map_err(io_error)?;
            drop(lease);
            remove_key(provider, id)?;
        }
        Err(LocalStoreError::Protection(ProtectionError::MissingKey)) => {
            // Never issue a deletion based on an unverifiable selector.
            provider.confirm_absent(id)?;
        }
        Err(error) => return Err(error),
    }
    owner.check()?;
    remove(dir, HEAD, &file)
}
