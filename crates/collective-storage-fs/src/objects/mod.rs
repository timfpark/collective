//! Private, single-owner SQLite object operations, not a LocalStore. A put
//! commits one immutable page and its checkpoint together, never a pin,
//! edition, history entry or acknowledgement of a durable save.

mod database;
mod index;
#[cfg(test)]
pub(crate) mod tests;

use std::fs::{File, TryLockError};
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use collective_object::{Cid, FormatPolicy, ObjectBounds, verify_and_decode_envelope};
use collective_storage::{
    CheckpointId, LocalStoreError, ProtectionError, RecordKey, SealedInventory, StoreIdentity,
    StoreKeyProvider, StoreProtection, StoreRecord,
};
use rusqlite::TransactionBehavior;
use zeroize::Zeroize;

use crate::keys::VERSION;
use crate::protection::PROOF_LEN;
use crate::{PrivateDirectory, Result};
use database::{Database, read, sql_error};
use index::Index;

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

fn io_error(_: io::Error) -> LocalStoreError {
    LocalStoreError::Io("cannot access private account storage".into())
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
    index: Index,
    root: Arc<[u8]>,
    // Release ownership after the connection and provider lease.
    _owner: File,
}

impl ObjectStore {
    /// Only for explicitly confirmed first use. Never delete one-sided state.
    pub(crate) fn create_confirmed(
        account: &PrivateDirectory,
        provider: &impl Custody,
    ) -> Result<Self> {
        let owner = lock(account)?;
        match account.open_dir(STORE) {
            Ok(_) => return Err(ProtectionError::IncompleteCreation.into()),
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(io_error(e)),
        }
        provider.verify_uninitialized()?;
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
        let root = Index::default().seal(lease.as_ref())?;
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
        let index = Index::open(lease.as_ref(), &root)?;
        index.check_membership(&db.conn, lease.as_ref())?;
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
            index,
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
        let result = action(&mut session)?;
        session.lease.recheck()?;
        self.0 = Some(session);
        Ok(result)
    }

    pub(crate) fn get(&mut self, cid: &Cid) -> Result<Arc<[u8]>> {
        cid.check_verifiable(FormatPolicy::DurableOnly)
            .map_err(|_| LocalStoreError::CorruptLocalData("unsupported durable CID".into()))?;
        self.access(|s| s.index.get(&s.db.conn, s.lease.as_ref(), cid))?
            .ok_or(LocalStoreError::UnavailableLocally)
    }

    pub(crate) fn put(&mut self, cid: &Cid, bytes: Arc<[u8]>) -> Result<()> {
        verify_object(cid, &bytes)?;
        self.access(|s| s.insert(cid, bytes))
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
        Ok(())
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

    fn insert(&mut self, cid: &Cid, value: Arc<[u8]>) -> Result<()> {
        let lease = self.lease.as_ref();
        if let Some(mut prior) = self.index.get(&self.db.conn, lease, cid)? {
            let same = prior == value;
            if let Some(scratch) = Arc::get_mut(&mut prior) {
                scratch.zeroize();
            }
            if !same {
                return Err(corrupt());
            }
            return Ok(());
        }
        self.index.check_membership(&self.db.conn, lease)?;
        let record = StoreRecord {
            key: RecordKey::Object(cid.clone()),
            value,
        };
        let (token, row) = self.index.insert(lease, record)?;
        let next = self.index.seal(lease)?;
        self.check_head()?;
        self.db.check()?;
        let tx = self
            .db
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        if tx
            .execute("INSERT INTO kv VALUES(?1,?2)", [&token.0[..], row.as_ref()])
            .map_err(sql_error)?
            != 1
            || tx
                .execute(
                    "UPDATE kv SET v=?1 WHERE k=x'' AND v=?2",
                    [next.as_ref(), self.root.as_ref()],
                )
                .map_err(sql_error)?
                != 1
        {
            return Err(corrupt());
        }
        lease.recheck()?;
        self.db.files.check(&tx)?;
        tx.commit().map_err(|_| LocalStoreError::OutcomeUnknown)?;
        self.root = next;
        Ok(())
    }
}
