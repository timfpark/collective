//! Private, single-owner account store. Stage changes in memory until one
//! SQLite transaction selects the next inventory. This is not yet a public
//! LocalStore or an interrupted-save recovery barrier.

mod batch;
mod capacity;
mod database;
mod index;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::BTreeSet;
use std::fs::{File, TryLockError};
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use collective_object::{Cid, FormatPolicy, ObjectBounds, verify_and_decode_envelope};
use collective_storage::{
    CheckpointId, LocalStoreError, MetadataNamespace, ProtectionError, RecordKey, SealedInventory,
    StorageUsage, StoreIdentity, StoreKeyProvider, StoreProtection, validate_delete_allowed,
};
use zeroize::Zeroize;

use crate::keys::VERSION;
use crate::protection::PROOF_LEN;
use crate::{PrivateDirectory, Result};
pub(crate) use capacity::Limits;
use capacity::PendingPages;
use database::{Database, read};
use index::{Index, Value};

const STORE: &str = "store";
const HEAD: &str = "head";
const SELECTORS: usize = 4 + 16 + 16;
type Header = [u8; SELECTORS + PROOF_LEN];

// The contract's scripted protection is for memory stores only.
pub(crate) trait Custody: StoreKeyProvider {}
#[cfg(any(target_os = "macos", test))]
impl Custody for crate::keychain::MacKeychain {}
#[cfg(any(target_os = "linux", test))]
impl Custody for crate::secret_service::LinuxSecretService {}

fn corrupt() -> LocalStoreError {
    LocalStoreError::CorruptLocalData("invalid account inventory".into())
}

fn io_error(error: io::Error) -> LocalStoreError {
    match error.kind() {
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded => capacity::full(1),
        _ => LocalStoreError::Io("cannot access private account storage".into()),
    }
}

fn sync(file: &File) -> Result<()> {
    #[cfg(target_os = "macos")]
    let result = rustix::fs::fcntl_fullfsync(file);
    #[cfg(target_os = "linux")]
    let result = rustix::fs::fsync(file);
    result.map_err(|_| LocalStoreError::OutcomeUnknown)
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

fn lock(account: &PrivateDirectory) -> Result<File> {
    let owner = account.reopen().map_err(io_error)?;
    owner.try_lock().map_err(|e| match e {
        TryLockError::WouldBlock => LocalStoreError::Busy,
        TryLockError::Error(e) => io_error(e),
    })?;
    account.recheck().map_err(io_error)?;
    Ok(owner)
}

fn read_header(file: &File) -> Result<Header> {
    let mut bytes = [0; SELECTORS + PROOF_LEN];
    if file.metadata().map_err(io_error)?.len() != bytes.len() as u64 {
        return Err(ProtectionError::CannotVerifyStore.into());
    }
    file.read_exact_at(&mut bytes, 0).map_err(io_error)?;
    Ok(bytes)
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (field, rest) = input.split_first_chunk().ok_or_else(corrupt)?;
    *input = rest;
    Ok(*field)
}

// The selection proof binds the version and both selectors as associated
// data. Unlike the changing database root, its inventory is always empty.
fn unlock(provider: &impl Custody, header: &Header) -> Result<Box<dyn StoreProtection>> {
    let mut fields = header.as_slice();
    let identity = StoreIdentity {
        format_version: u32::from_be_bytes(take(&mut fields)?),
        store: take(&mut fields)?,
        generation: take(&mut fields)?,
    };
    if identity.format_version != VERSION {
        return Err(ProtectionError::CannotVerifyStore.into());
    }
    let lease = provider.unlock(identity)?;
    lease.verify_checkpoint(
        CheckpointId {
            identity,
            revision: 0,
        },
        &SealedInventory::new(),
        fields,
    )?;
    Ok(lease)
}

pub(crate) struct ObjectStore(Option<Session>);

struct Session {
    db: Database,
    head: File,
    header: Header,
    lease: Box<dyn StoreProtection>,
    flushed: Index,
    root: Arc<[u8]>,
    live: Index,
    staged: SealedInventory,
    reserved: PendingPages,
    // Release ownership after the connection and provider lease.
    _owner: File,
}

impl ObjectStore {
    /// Only for explicitly confirmed first use. Never delete one-sided state.
    pub(crate) fn create_confirmed(
        account: &PrivateDirectory,
        provider: &impl Custody,
        limits: Limits,
    ) -> Result<Self> {
        let owner = lock(account)?;
        match account.open_dir(STORE) {
            Ok(_) => return Err(ProtectionError::IncompleteCreation.into()),
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(io_error(e)),
        }
        provider.verify_uninitialized()?;
        // Schema, incremental-vacuum pointer map and the empty kv tree.
        capacity::reserve(account, limits.disk, 3, true)?;
        let lease = provider.provision(None)?;
        let identity = lease.identity();
        let proof = lease.seal_checkpoint(
            CheckpointId {
                identity,
                revision: 0,
            },
            &SealedInventory::new(),
        )?;
        let mut header = [0; SELECTORS + PROOF_LEN];
        header[..4].copy_from_slice(&identity.format_version.to_be_bytes());
        header[4..20].copy_from_slice(&identity.store);
        header[20..SELECTORS].copy_from_slice(&identity.generation);
        header[SELECTORS..].copy_from_slice(&proof);
        let root = Index::empty(limits).seal(lease.as_ref())?;
        let dir = account.create_dir(STORE).map_err(io_error)?;
        let db = Database::open(dir.clone(), Some(&root))?;
        db.conn
            .close()
            .map_err(|_| LocalStoreError::OutcomeUnknown)?;
        sync(&dir.reopen().map_err(io_error)?)?;
        sync(&owner)?;
        drop(lease);

        // Reacquire the persisted key and reopen the actual empty generation
        // before publishing its selector, not just the in-memory proof.
        Self::load(owner, dir, provider, header, Selection::New(root))
    }

    pub(crate) fn open(account: &PrivateDirectory, provider: &impl Custody) -> Result<Self> {
        let owner = lock(account)?;
        let dir = account.open_dir(STORE).map_err(io_error)?;
        let head = dir.open_file(HEAD).map_err(|e| match e.kind() {
            ErrorKind::NotFound => ProtectionError::IncompleteCreation.into(),
            _ => io_error(e),
        })?;
        let header = read_header(&head)?;
        Self::load(owner, dir, provider, header, Selection::Existing(head))
    }

    fn load(
        owner: File,
        dir: PrivateDirectory,
        provider: &impl Custody,
        header: Header,
        selection: Selection,
    ) -> Result<Self> {
        let lease = unlock(provider, &header)?;
        let db = Database::open(dir, None)?;
        let root = read(&db.conn, &[])?.ok_or_else(corrupt)?;
        let index = Index::open(&db.conn, lease.as_ref(), &root)?;
        index
            .limits
            .disk
            .check_total(capacity::allocated(&db.files.dir)?)?;
        let head = match selection {
            Selection::Existing(head) => head,
            Selection::New(expected) => {
                if expected != root {
                    return Err(corrupt());
                }
                lease.recheck()?;
                db.check()?;
                let mut head = db.files.dir.create_file(HEAD).map_err(io_error)?;
                head.write_all(&header).map_err(io_error)?;
                sync(&head)?;
                sync(&db.files.dir.reopen().map_err(io_error)?)?;
                head
            }
        };
        let session = Session {
            db,
            head,
            header,
            lease,
            live: index.clone(),
            staged: SealedInventory::new(),
            reserved: PendingPages::default(),
            flushed: index,
            root,
            _owner: owner,
        };
        session.check()?;
        Ok(Self(Some(session)))
    }

    // Any failed access check, damaged row or uncertain write consumes the
    // session. Never let later work publish a failed operation's staged index.
    fn access<T>(&mut self, action: impl FnOnce(&mut Session) -> Result<T>) -> Result<T> {
        let mut session = self.0.take().ok_or(ProtectionError::Locked)?;
        session.check()?;
        let result = action(&mut session);
        if let Err(error) = &result
            && !error.is_capacity_exceeded()
            && !error.is_pinned()
        {
            return result;
        }
        session.lease.recheck()?;
        self.0 = Some(session);
        result
    }

    pub(crate) fn get_object(&mut self, cid: &Cid) -> Result<Arc<[u8]>> {
        check_cid(cid)?;
        self.access(|s| s.get(&RecordKey::Object(cid.clone())))?
            .map(Value::into_bytes)
            .ok_or(LocalStoreError::UnavailableLocally)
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
        self.access(|s| s.stage(RecordKey::Object(cid.clone()), Some(bytes)))
    }

    pub(crate) fn delete_object(&mut self, cid: &Cid) -> Result<()> {
        check_cid(cid)?;
        self.access(|s| {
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
        self.access(|s| s.stage(RecordKey::Metadata(ns.clone(), key.into()), Some(value)))
    }

    pub(crate) fn delete_metadata(&mut self, ns: &MetadataNamespace, key: &[u8]) -> Result<()> {
        self.access(|s| s.stage(RecordKey::Metadata(ns.clone(), key.into()), None))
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
        self.access(|s| s.stage(RecordKey::Pin(cid.clone()), Some(Arc::from([]))))
    }

    pub(crate) fn unpin_object(&mut self, cid: &Cid) -> Result<()> {
        check_cid(cid)?;
        self.access(|s| s.stage(RecordKey::Pin(cid.clone()), None))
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
        self.access(Session::flush)
    }
}

enum Selection {
    Existing(File),
    New(Arc<[u8]>),
}

impl Session {
    fn check(&self) -> Result<()> {
        self.lease.recheck()?;
        self.db.check()?;
        self.check_head()?;
        if read(&self.db.conn, &[])?.as_ref() != Some(&self.root) {
            return Err(corrupt());
        }
        self.flushed.check_count(&self.db.conn)
    }

    fn check_head(&self) -> Result<()> {
        self.db
            .files
            .dir
            .recheck_file(HEAD, &self.head)
            .map_err(io_error)?;
        if read_header(&self.head)? != self.header {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        Ok(())
    }
}
