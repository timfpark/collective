//! One account lock, one protected SQLite transaction per dirty flush.
//! The header bounds recovery; only SQLite decides whether the batch won.

macro_rules! cut {
    ($point:ident) => {
        #[cfg(any(test, feature = "parity-harness"))]
        crate::objects::cuts::hit(crate::objects::cuts::Point::$point)?;
    };
}

mod adapter;
mod backup;
mod batch;
mod capacity;
#[cfg(any(test, feature = "parity-harness"))]
mod cuts;
mod database;
mod decision;
#[cfg(test)]
mod fault;
mod gc;
mod generation;
mod index;
#[cfg(feature = "parity-harness")]
pub mod parity_harness;
mod recovery;
mod retirement;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs::{File, TryLockError};
use std::io::{self, ErrorKind};
use std::sync::Arc;

use collective_object::{Cid, FormatPolicy, ObjectBounds, verify_and_decode_envelope};
use collective_runtime::CancellationToken;
use collective_storage::{
    LocalStoreError, MetadataNamespace, ProtectionError, RecordKey, SealedInventory, StorageUsage,
    StoreIdentity, StoreKeyProvider, StoreProtection, VerifiedGeneration, validate_delete_allowed,
};
use rustix::fs::{AtFlags, unlinkat};
use zeroize::Zeroize;

use crate::{PrivateDirectory, Result};
pub use adapter::{FsLocalStore, LockedAccount};
pub use backup::{ArchiveLocation, BackupPipe, BackupSnapshot, VerifiedBackup};
pub use capacity::Limits;
use capacity::PendingPages;
use database::{Database, read};
use decision::{Decision, Head};
pub use gc::RetentionSource;
pub use generation::{PendingRotation, Rotation};
use index::{Index, Value};

const STORE: &str = "store";
const HEAD: &str = "head";
const SELECTORS: usize = 4 + 16 + 16;

// Preparing even an empty child inside another engine's file set would
// invalidate its disk accounting on the next open.
pub(crate) fn check_outside_engine(name: &OsStr, dir: &File) -> io::Result<()> {
    if name.eq_ignore_ascii_case(STORE) || name.eq_ignore_ascii_case(retirement::RETIRING) {
        let present = |file: &str| match rustix::fs::statat(dir, file, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => Ok(true),
            Err(rustix::io::Errno::NOENT) => Ok(false),
            Err(e) => Err(io::Error::from(e)),
        };
        if present(HEAD)? || (present(database::DATA)? && present("data-wal")?) {
            return Err(ErrorKind::InvalidInput.into());
        }
    }
    Ok(())
}

// The contract's scripted protection is for memory stores only.
pub(crate) trait Custody: StoreKeyProvider {}
#[cfg(any(target_os = "macos", test))]
impl Custody for crate::keychain::MacKeychain {}
#[cfg(any(target_os = "linux", test))]
impl Custody for crate::secret_service::LinuxSecretService {}

/// Additional owner-only operations for the two OS providers. In
/// particular, checking absence never authorizes deleting a found item.
pub(crate) trait GenerationProvider: Custody {
    fn authorize_change(&self) -> Result<()> {
        Ok(())
    }
    fn require_absent(&self, id: StoreIdentity) -> Result<()>;
    fn create_item(&self, id: StoreIdentity) -> Result<Box<dyn StoreProtection>>;
    fn confirm_absent(&self, id: StoreIdentity) -> Result<()> {
        self.require_absent(id)
    }
    fn bind_receipt(&self, _digest: &mut sha2::Sha256) {}
}

fn corrupt() -> LocalStoreError {
    LocalStoreError::CorruptLocalData("invalid account inventory".into())
}

pub(crate) fn io_error(error: io::Error) -> LocalStoreError {
    match error.kind() {
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded => capacity::full(1),
        _ => LocalStoreError::Io("cannot access private account storage".into()),
    }
}

pub(crate) fn sync(file: &File) -> Result<()> {
    #[cfg(target_os = "macos")]
    let result = rustix::fs::fcntl_fullfsync(file);
    #[cfg(target_os = "linux")]
    let result = rustix::fs::fsync(file);
    result.map_err(|_| LocalStoreError::OutcomeUnknown)
}

fn sync_dir(dir: &PrivateDirectory) -> Result<()> {
    let parent = dir.reopen().map_err(io_error)?;
    cut!(BeforeDirectorySync);
    sync(&parent)?;
    cut!(AfterDirectorySync);
    Ok(())
}

fn remove(dir: &PrivateDirectory, name: &str, file: &File) -> Result<()> {
    let parent = dir.reopen().map_err(io_error)?;
    dir.recheck_file(name, file).map_err(io_error)?;
    cut!(BeforeUnlink);
    unlinkat(&parent, name, AtFlags::empty())
        .map_err(io::Error::from)
        .map_err(io_error)?;
    cut!(AfterUnlink);
    sync(&parent)
}

fn optional(dir: &PrivateDirectory, name: &str) -> Result<Option<File>> {
    match dir.open_file(name) {
        Ok(file) => Ok(Some(file)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_error(e)),
    }
}

fn verify_object(cid: &Cid, raw: &[u8]) -> Result<()> {
    let envelope = verify_and_decode_envelope(
        cid,
        raw,
        &ObjectBounds::PUBLIC_V1,
        FormatPolicy::DurableOnly,
    )
    .map_err(|_| LocalStoreError::CorruptLocalData("invalid durable object".into()))?;
    envelope.into_parts().2.zeroize();
    Ok(())
}

fn check_cid(cid: &Cid) -> Result<()> {
    cid.check_verifiable(FormatPolicy::DurableOnly)
        .map_err(|_| LocalStoreError::CorruptLocalData("unsupported durable CID".into()))
}

struct AccountLock {
    file: File,
    account: PrivateDirectory,
    cancel: CancellationToken,
}

impl AccountLock {
    fn check(&self) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(ProtectionError::Cancelled.into());
        }
        Ok(())
    }
}

impl Drop for AccountLock {
    fn drop(&mut self) {
        // A concurrent fork may still hold a duplicate until exec. Close
        // alone would leave an already closed account spuriously busy.
        if let Err(error) = self.file.unlock() {
            eprintln!("Cannot unlock local account directory ({})", error.kind());
        }
    }
}

fn lock(account: &PrivateDirectory) -> Result<AccountLock> {
    let file = account.reopen().map_err(io_error)?;
    file.try_lock().map_err(|e| match e {
        TryLockError::WouldBlock => LocalStoreError::Busy,
        TryLockError::Error(e) => io_error(e),
    })?;
    let owner = AccountLock {
        file,
        account: account.clone(),
        cancel: CancellationToken::new(),
    };
    account.recheck().map_err(io_error)?;
    // Refuse a volume without a working directory barrier before provisioning.
    sync(&owner.file)?;
    Ok(owner)
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (field, rest) = input.split_first_chunk().ok_or_else(corrupt)?;
    *input = rest;
    Ok(*field)
}

pub(crate) struct ObjectStore(Option<Session>);

struct Session {
    db: Database,
    head: Head,
    lease: Box<dyn StoreProtection>,
    flushed: Index,
    generation: VerifiedGeneration,
    root: Arc<[u8]>,
    live: Index,
    staged: SealedInventory,
    reserved: PendingPages,
    // Release ownership after the connection and provider lease.
    owner: AccountLock,
}

impl ObjectStore {
    pub(crate) fn insert_signer(
        &mut self,
        provider: &(impl Custody + crate::signing::SigningProvider),
        key: crate::signing::DailyKey,
    ) -> Result<()> {
        let mut session = self.0.take().ok_or(ProtectionError::Locked)?;
        session.check()?;
        if session.dirty() {
            return Err(LocalStoreError::Busy);
        }
        // Save/close/reopen of KeePassXC invalidates every outstanding
        // lease. Keep the lock, not the old key, across that transition.
        let identity = session.lease.identity();
        drop(session.lease);
        provider.insert(key)?;
        session.owner.check()?;
        session.lease = provider.unlock(identity)?;
        session.check()?;
        Index::open(
            &session.db.conn,
            session.lease.as_ref(),
            &session.root,
            &session.owner,
        )?;
        session.generation = VerifiedGeneration::fresh();
        self.0 = Some(session);
        Ok(())
    }

    /// Only for explicitly confirmed first use. Never delete one-sided state.
    pub(crate) fn create_confirmed(
        account: &PrivateDirectory,
        provider: &impl Custody,
        limits: Limits,
    ) -> Result<Self> {
        Self::create_locked(account, lock(account)?, provider, limits)
    }

    fn create_locked(
        account: &PrivateDirectory,
        owner: AccountLock,
        provider: &impl Custody,
        limits: Limits,
    ) -> Result<Self> {
        owner.check()?;
        if !account.is_empty().map_err(io_error)? {
            return Err(ProtectionError::IncompleteCreation.into());
        }
        provider.verify_uninitialized()?;
        // Schema, incremental-vacuum pointer map and the empty kv tree.
        capacity::reserve(account, limits.disk, 3, None)?;
        owner.check()?;
        let lease = provider.provision(None)?;
        owner.check()?;
        let identity = lease.identity();
        let root = Index::empty(limits).seal(lease.as_ref())?;
        cut!(BeforeCreateDirectory);
        let dir = account.create_dir(STORE).map_err(io_error)?;
        cut!(AfterCreateDirectory);
        sync_dir(&dir)?;
        sync(&owner.file)?;
        let (db, root) = Database::create(dir.clone(), database::DATA.into(), 3, |_| Ok(root))?;
        let pages = database::page_count(&db.conn)?;
        db.barrier(pages)?;
        db.close()?;
        drop(lease);

        // Reacquire the persisted key and reopen the actual empty generation
        // before publishing its selector.
        owner.check()?;
        let lease = provider.unlock(identity)?;
        let db = Database::open(database::Files::existing(dir, database::DATA.into())?)?;
        if read(&db.conn, &[])?.as_ref() != Some(&root) || lease.identity() != identity {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        let index = Index::open(&db.conn, lease.as_ref(), &root, &owner)?;
        let decision = Decision::stable(limits.disk, index.revision, &root, pages);
        db.check()?;
        owner.check()?;
        let head = Head::install(&db.files.dir, lease.as_ref(), &owner, None, decision)?;
        Self::start(owner, db, head, lease, root, index)
    }

    pub(crate) fn open(account: &PrivateDirectory, provider: &impl Custody) -> Result<Self> {
        Self::open_locked(account, lock(account)?, provider)
    }

    fn open_locked(
        account: &PrivateDirectory,
        owner: AccountLock,
        provider: &impl Custody,
    ) -> Result<Self> {
        owner.check()?;
        if retirement::pending(account)? {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        let dir = account.open_dir(STORE).map_err(io_error)?;
        let (head, lease) = Head::open(&dir, provider)?;
        let (db, head, root, index) = recovery::recover(dir, head, lease.as_ref(), &owner)?;
        Self::start(owner, db, head, lease, root, index)
    }

    fn start(
        owner: AccountLock,
        db: Database,
        head: Head,
        lease: Box<dyn StoreProtection>,
        root: Arc<[u8]>,
        index: Index,
    ) -> Result<Self> {
        index
            .limits
            .disk
            .check_total(capacity::allocated(&db.files.dir)?)?;
        let session = Session {
            db,
            head,
            lease,
            live: index.clone(),
            staged: SealedInventory::new(),
            reserved: PendingPages::default(),
            flushed: index,
            generation: VerifiedGeneration::fresh(),
            root,
            owner,
        };
        session.check()?;
        Ok(Self(Some(session)))
    }

    // Any failed access check, damaged row or uncertain write consumes the
    // session. Never let later work publish a failed operation's staged index.
    fn access<T>(&mut self, action: impl FnOnce(&mut Session) -> Result<T>) -> Result<T> {
        let mut session = self.0.take().ok_or(ProtectionError::Locked)?;
        session.check()?;
        let revision = session.flushed.revision;
        let result = action(&mut session);
        if let Err(error) = &result
            && !error.is_capacity_exceeded()
            && !error.is_pinned()
            && !matches!(
                error,
                LocalStoreError::Busy
                    | LocalStoreError::UnavailableLocally
                    | LocalStoreError::Protection(ProtectionError::ReconciliationRequired)
            )
        {
            return result;
        }
        if let Err(error) = session.lease.recheck() {
            return Err(if revision != session.flushed.revision {
                LocalStoreError::OutcomeUnknown
            } else {
                error
            });
        }
        self.0 = Some(session);
        result
    }

    fn write<T>(&mut self, action: impl FnOnce(&mut Session) -> Result<T>) -> Result<T> {
        self.access(|session| {
            if session.flushed.pending_restore.is_some() {
                return Err(ProtectionError::ReconciliationRequired.into());
            }
            action(session)
        })
    }

    pub(crate) fn get_object(&mut self, cid: &Cid) -> Result<Arc<[u8]>> {
        check_cid(cid)?;
        let bytes = self
            .access(|s| s.get(&RecordKey::Object(cid.clone())))?
            .map(Value::into_bytes)
            .ok_or(LocalStoreError::UnavailableLocally)?;
        #[cfg(feature = "parity-harness")]
        cuts::report(|| cuts::Event::ObjectRead(bytes.len()));
        Ok(bytes)
    }

    pub(crate) fn contains_object(&mut self, cid: &Cid) -> Result<bool> {
        check_cid(cid)?;
        self.access(|s| Ok(s.get(&RecordKey::Object(cid.clone()))?.is_some()))
    }

    pub(crate) fn is_object_durable(&mut self, cid: &Cid) -> Result<bool> {
        check_cid(cid)?;
        self.access(|s| s.durable(&RecordKey::Object(cid.clone())))
    }

    pub(crate) fn object_size(&mut self, cid: &Cid) -> Result<u64> {
        check_cid(cid)?;
        self.access(|s| s.size(&RecordKey::Object(cid.clone())))?
            .ok_or(LocalStoreError::UnavailableLocally)
    }

    pub(crate) fn put_object(&mut self, cid: &Cid, bytes: Arc<[u8]>) -> Result<()> {
        verify_object(cid, &bytes)?;
        self.write(|s| s.stage(RecordKey::Object(cid.clone()), Some(bytes)))
    }

    pub(crate) fn delete_object(&mut self, cid: &Cid) -> Result<()> {
        check_cid(cid)?;
        self.write(|s| {
            validate_delete_allowed(cid, &s.pins()?)?;
            s.stage(RecordKey::Object(cid.clone()), None)
        })
    }

    pub(crate) fn list_object_cids(&mut self) -> Result<Vec<Cid>> {
        self.access(|s| {
            s.verify_rows()?;
            let mut cids: Vec<_> = s
                .live
                .pages
                .values()
                .filter_map(|page| match &page.key {
                    RecordKey::Object(cid) => Some(cid.clone()),
                    _ => None,
                })
                .collect();
            cids.sort_unstable();
            Ok(cids)
        })
    }

    pub(crate) fn get_metadata(
        &mut self,
        ns: &MetadataNamespace,
        key: &[u8],
    ) -> Result<Option<Arc<[u8]>>> {
        Ok(self
            .access(|s| s.get(&RecordKey::Metadata(ns.clone(), key.into())))?
            .map(Value::into_bytes))
    }

    pub(crate) fn is_metadata_durable(
        &mut self,
        ns: &MetadataNamespace,
        key: &[u8],
    ) -> Result<bool> {
        self.access(|s| s.durable(&RecordKey::Metadata(ns.clone(), key.into())))
    }

    pub(crate) fn metadata_size(
        &mut self,
        ns: &MetadataNamespace,
        key: &[u8],
    ) -> Result<Option<u64>> {
        self.access(|s| s.size(&RecordKey::Metadata(ns.clone(), key.into())))
    }

    pub(crate) fn put_metadata(
        &mut self,
        ns: &MetadataNamespace,
        key: &[u8],
        value: Arc<[u8]>,
    ) -> Result<()> {
        self.write(|s| s.stage(RecordKey::Metadata(ns.clone(), key.into()), Some(value)))
    }

    pub(crate) fn delete_metadata(&mut self, ns: &MetadataNamespace, key: &[u8]) -> Result<()> {
        self.write(|s| s.stage(RecordKey::Metadata(ns.clone(), key.into()), None))
    }

    pub(crate) fn list_metadata_keys(&mut self, ns: &MetadataNamespace) -> Result<Vec<Arc<[u8]>>> {
        self.access(|s| {
            s.verify_rows()?;
            let mut keys: Vec<Arc<[u8]>> = s
                .live
                .pages
                .values()
                .filter_map(|page| match &page.key {
                    RecordKey::Metadata(namespace, key) if namespace == ns => {
                        Some(Arc::from(key.as_ref()))
                    }
                    _ => None,
                })
                .collect();
            keys.sort_unstable();
            Ok(keys)
        })
    }

    pub(crate) fn pin_object(&mut self, cid: &Cid) -> Result<()> {
        check_cid(cid)?;
        self.write(|s| s.stage(RecordKey::Pin(cid.clone()), Some(Arc::from([]))))
    }

    pub(crate) fn unpin_object(&mut self, cid: &Cid) -> Result<()> {
        check_cid(cid)?;
        self.write(|s| s.stage(RecordKey::Pin(cid.clone()), None))
    }

    pub(crate) fn is_pinned(&mut self, cid: &Cid) -> Result<bool> {
        check_cid(cid)?;
        self.access(|s| Ok(s.get(&RecordKey::Pin(cid.clone()))?.is_some()))
    }

    pub(crate) fn pinned_cids(&mut self) -> Result<BTreeSet<Cid>> {
        self.access(Session::pins)
    }

    pub(crate) fn storage_usage(&mut self) -> Result<StorageUsage> {
        self.access(Session::usage)
    }

    pub(crate) fn flush(&mut self) -> Result<()> {
        self.write(Session::flush)
    }
}

impl Session {
    fn check(&self) -> Result<()> {
        self.owner.check()?;
        self.lease.recheck()?;
        self.db.check()?;
        self.head.check(&self.db.files.dir)?;
        if self.head.decision.pending()
            || self.head.layout.active.id != self.lease.identity()
            || self.head.layout.active.name() != self.db.files.name
            || self.db.files.lengths()?
                != (self.head.decision.base_pages() * capacity::PAGE_SIZE, 0)
            || read(&self.db.conn, &[])?.as_ref() != Some(&self.root)
        {
            return Err(corrupt());
        }
        self.flushed.check_count(&self.db.conn)
    }
}
