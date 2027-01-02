//! Secretstream header, one encrypted manifest, N encrypted logical
//! records in canonical order, then a FINAL inventory digest and EOF.
//! Only the sodium header and bounded big-endian ciphertext lengths are
//! outside encryption. No database rows, provider items or control records.

use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::path::Path;

use alkali::symmetric::cipher_stream::{
    DecryptionStream, EncryptionStream, HEADER_LENGTH, Header, MessageType, OVERHEAD_LENGTH,
};
use collective_object::ObjectBounds;
use collective_runtime::CancellationToken;
use collective_storage::{
    CheckpointId, LocalStoreError, MetadataNamespace, ProtectionError, RecordKey, StoreIdentity,
};
use sha2_11::{Digest, Sha256};
use zeroize::{Zeroize, Zeroizing};

use super::{BackupPipe, BackupSnapshot};
use crate::objects::index::{self, Charges};
use crate::objects::{
    Limits, PendingPages, Session, check_cid, corrupt, io_error, take, verify_object,
};
use crate::{PrivateDirectory, Result, keys, record};

pub(super) const DOMAIN: &[u8] = b"collective/account-backup/1";
const MAX_FRAME: usize = ObjectBounds::PUBLIC_V1.max_raw_object_bytes + 1024;
const CHECKPOINT_LEN: usize = 4 + 16 + 16 + 8;
const MANIFEST_LEN: usize = CHECKPOINT_LEN + 5 * 8;

fn invalid() -> LocalStoreError {
    ProtectionError::CannotVerifyBackup.into()
}

fn encode_checkpoint(id: CheckpointId, out: &mut Vec<u8>) {
    out.extend(id.identity.format_version.to_be_bytes());
    out.extend(id.identity.store);
    out.extend(id.identity.generation);
    out.extend(id.revision.to_be_bytes());
}

fn decode_checkpoint(bytes: &mut &[u8]) -> Result<CheckpointId> {
    let format_version = u32::from_be_bytes(take(bytes)?);
    if format_version != keys::VERSION {
        return Err(corrupt());
    }
    Ok(CheckpointId {
        identity: StoreIdentity {
            format_version,
            store: take(bytes)?,
            generation: take(bytes)?,
        },
        revision: u64::from_be_bytes(take(bytes)?),
    })
}

impl BackupSnapshot {
    const MARKER: &[u8] = b"restore\x01";
    pub(in crate::objects) const MARKER_LEN: usize = Self::MARKER.len() + CHECKPOINT_LEN + 32;

    pub(in crate::objects) fn encode_marker(self, out: &mut Vec<u8>) {
        out.extend_from_slice(Self::MARKER);
        encode_checkpoint(self.checkpoint, out);
        out.extend(self.digest);
    }

    pub(in crate::objects) fn decode_marker(input: &mut &[u8]) -> Result<Self> {
        *input = input.strip_prefix(Self::MARKER).ok_or_else(corrupt)?;
        Ok(Self {
            checkpoint: decode_checkpoint(input)?,
            digest: take(input)?,
        })
    }
}

/// One archive name under a retained, independently checked directory.
/// Neither a missing volume nor a missing directory is created.
#[derive(Clone)]
pub struct ArchiveLocation {
    dir: PrivateDirectory,
    name: String,
}

impl ArchiveLocation {
    pub fn inspect(path: &Path) -> io::Result<Self> {
        let name = path
            .file_name()
            .and_then(|v| v.to_str())
            .ok_or(io::ErrorKind::InvalidInput)?;
        let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        if !path.is_absolute()
            || path
                .components()
                .collect::<std::path::PathBuf>()
                .as_os_str()
                != path.as_os_str()
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Self::at(PrivateDirectory::archive_parent(parent)?, name)
    }

    pub(super) fn at(dir: PrivateDirectory, name: &str) -> io::Result<Self> {
        dir.recheck()?;
        Ok(Self {
            dir,
            name: name.into(),
        })
    }

    fn access(self, create: bool) -> io::Result<Archive> {
        let file = if create {
            self.dir.create_file(&self.name)?
        } else {
            self.dir.open_file(&self.name)?
        };
        Ok(Archive {
            location: self,
            file,
        })
    }
}

struct Archive {
    location: ArchiveLocation,
    file: File,
}

impl Archive {
    fn check(&self) -> Result<()> {
        self.location
            .dir
            .recheck_file(&self.location.name, &self.file)
            .map_err(io_error)
    }

    fn read(&mut self, buf: &mut [u8]) -> Result<()> {
        self.file.read_exact(buf).map_err(|_| invalid())
    }

    fn message(
        &mut self,
        stream: &mut DecryptionStream,
        expected: MessageType,
        max: usize,
    ) -> Result<Zeroizing<Vec<u8>>> {
        let mut size = [0; 4];
        self.read(&mut size)?;
        let len = u32::from_be_bytes(size) as usize;
        if !(OVERHEAD_LENGTH..=max + OVERHEAD_LENGTH).contains(&len) {
            return Err(invalid());
        }
        let mut ciphertext = vec![0; len];
        self.read(&mut ciphertext)?;
        let mut plain = Zeroizing::new(vec![0; len - OVERHEAD_LENGTH]);
        let (tag, written) = stream
            .decrypt(&ciphertext, Some(DOMAIN), &mut plain)
            .map_err(|_| invalid())?;
        if tag != expected || written != plain.len() {
            return Err(invalid());
        }
        Ok(plain)
    }
}

fn write_message(
    file: &mut File,
    plain: &[u8],
    encrypt: impl FnOnce(&mut [u8]) -> Result<usize, alkali::AlkaliError>,
) -> Result<()> {
    if plain.len() > MAX_FRAME {
        return Err(corrupt());
    }
    let mut ciphertext = vec![0; plain.len() + OVERHEAD_LENGTH];
    let written = encrypt(&mut ciphertext).map_err(|_| ProtectionError::Unavailable)?;
    if written != ciphertext.len() {
        return Err(ProtectionError::Unavailable.into());
    }
    file.write_all(&(written as u32).to_be_bytes())
        .map_err(io_error)?;
    file.write_all(&ciphertext).map_err(io_error)
}

fn include(hash: &mut Sha256, frame: &[u8]) {
    hash.update((frame.len() as u64).to_be_bytes());
    hash.update(frame);
}

impl Session {
    pub(super) fn snapshot(
        &self,
        mut emit: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<BackupSnapshot> {
        if self.dirty() {
            return Err(LocalStoreError::Busy);
        }
        let mut hash = Sha256::new();
        let mut pages: Vec<_> = self.flushed.pages.values().collect();
        pages.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        for page in pages {
            self.owner.check()?;
            let value = self.get(&page.key)?.ok_or_else(corrupt)?;
            let frame = record::frame(&page.key, &value.0);
            drop(value);
            include(&mut hash, &frame);
            emit(&frame)?;
        }
        self.check()?;
        Ok(BackupSnapshot {
            checkpoint: CheckpointId {
                identity: self.lease.identity(),
                revision: self.flushed.revision,
            },
            digest: hash.finalize().into(),
        })
    }

    pub(super) fn export(
        &mut self,
        location: ArchiveLocation,
        pipe: BackupPipe,
    ) -> Result<BackupSnapshot> {
        if self.dirty() {
            return Err(LocalStoreError::Busy);
        }
        self.flush()?;
        let key = pipe.read_checked(&self.owner.cancel, || self.lease.recheck())?;
        let mut stream =
            EncryptionStream::new(&key.key).map_err(|_| ProtectionError::Unavailable)?;
        drop(key);
        self.check()?;
        let mut archive = location.access(true).map_err(io_error)?;
        archive
            .file
            .write_all(&stream.get_header())
            .map_err(io_error)?;
        let mut manifest = Zeroizing::new(Vec::with_capacity(MANIFEST_LEN));
        let index = &self.flushed;
        encode_checkpoint(
            CheckpointId {
                identity: self.lease.identity(),
                revision: index.revision,
            },
            &mut manifest,
        );
        for n in [
            index.limits.logical.budget_bytes(),
            index.limits.disk.budget_bytes(),
            index.charges.objects,
            index.charges.metadata,
            index.pages.len() as u64,
        ] {
            manifest.extend(n.to_be_bytes());
        }
        let mut send = |plain: &[u8]| {
            archive.check()?;
            write_message(&mut archive.file, plain, |out| {
                stream.encrypt(plain, Some(DOMAIN), out)
            })
        };
        send(&manifest)?;
        drop(manifest);
        let snapshot = self.snapshot(send)?;
        cut!(AfterRows);
        self.owner.check()?;
        archive.check()?;
        write_message(&mut archive.file, &snapshot.digest, |out| {
            stream.finalise(&snapshot.digest, Some(DOMAIN), out)
        })?;
        archive
            .location
            .dir
            .sync_file(&archive.location.name, &archive.file)?;
        self.owner.check()?;
        Ok(snapshot)
    }
}

#[derive(PartialEq, Eq)]
pub(super) struct Inventory {
    pub snapshot: BackupSnapshot,
    pub limits: Limits,
    pub charges: Charges,
    pub pages: u64,
}

struct Name(RecordKey);

impl Drop for Name {
    fn drop(&mut self) {
        if let RecordKey::Metadata(_, key) | RecordKey::Control(key) = &mut self.0 {
            key.zeroize();
        }
    }
}

fn scan(
    archive: &mut Archive,
    mut stream: DecryptionStream,
    cancel: &CancellationToken,
    mut visit: impl FnMut(&RecordKey, &[u8], u64) -> Result<()>,
) -> Result<Inventory> {
    let manifest = archive.message(&mut stream, MessageType::Message, MANIFEST_LEN)?;
    if manifest.len() != MANIFEST_LEN {
        return Err(invalid());
    }
    let mut fields = manifest.as_slice();
    let checkpoint = decode_checkpoint(&mut fields).map_err(|_| invalid())?;
    let mut number = || take(&mut fields).map(u64::from_be_bytes);
    let limits = Limits::new(number()?, number()?);
    let expected = Charges {
        objects: number()?,
        metadata: number()?,
    };
    let count = usize::try_from(number()?).map_err(|_| invalid())?;
    let root_len = index::root_len(count).map_err(|_| invalid())? + BackupSnapshot::MARKER_LEN;
    drop(manifest);

    let mut charges = Charges::default();
    let mut pending = PendingPages::default();
    let mut previous: Option<Name> = None;
    let mut hash = Sha256::new();
    for _ in 0..count {
        if cancel.is_cancelled() {
            return Err(ProtectionError::Cancelled.into());
        }
        let frame = archive.message(&mut stream, MessageType::Message, MAX_FRAME)?;
        include(&mut hash, &frame);
        pending = pending.replace(None, Some(frame.len() + record::FRAME_OVERHEAD))?;
        let opened = record::Opened::from_frame(frame).map_err(|_| invalid())?;
        let name = Name(opened.key().map_err(|_| invalid())?);
        if previous.take().is_some_and(|last| last.0 >= name.0) {
            return Err(invalid());
        }
        let value = opened.value();
        match &name.0 {
            RecordKey::Object(cid) => verify_object(cid, value).map_err(|_| invalid())?,
            RecordKey::Pin(cid) => check_cid(cid).map_err(|_| invalid())?,
            RecordKey::Metadata(..) => {}
            RecordKey::Control(_) => return Err(invalid()),
        }
        let bytes = index::charge(&name.0, value).map_err(|_| invalid())?;
        charges = charges
            .replace(limits.logical, &name.0, 0, bytes)
            .map_err(|_| invalid())?;
        visit(&name.0, value, bytes)?;
        previous = Some(name);
    }
    let digest: [u8; 32] = hash.finalize().into();
    let trailer = archive.message(&mut stream, MessageType::Final, digest.len())?;
    if charges != expected
        || trailer.as_slice() != digest
        || archive.file.read(&mut [0]).map_err(io_error)? != 0
        || archive.file.stream_position().map_err(io_error)?
            != archive.file.metadata().map_err(io_error)?.len()
    {
        return Err(invalid());
    }
    archive.check()?;
    if cancel.is_cancelled() {
        return Err(ProtectionError::Cancelled.into());
    }
    Ok(Inventory {
        snapshot: BackupSnapshot { checkpoint, digest },
        limits,
        charges,
        pages: pending.projected(3, root_len)?,
    })
}

/// An authenticated archive bound to its open descriptor. Verify once
/// before asking to provision anything, then authenticate again while
/// resealing. Only sodium's second stream state survives the first pass.
pub struct VerifiedBackup {
    archive: Archive,
    header: Header,
    stream: DecryptionStream,
    pub(super) inventory: Inventory,
}

impl VerifiedBackup {
    /// `inspect` may reject unsafe destinations based on application-owned
    /// metadata. Do not act on a record before the full scan succeeds.
    pub fn open(
        location: ArchiveLocation,
        pipe: BackupPipe,
        cancel: &CancellationToken,
        mut inspect: impl FnMut(&MetadataNamespace, &[u8], &[u8]) -> Result<()>,
    ) -> Result<Self> {
        let mut archive = location.access(false).map_err(io_error)?;
        let mut header = [0; HEADER_LENGTH];
        archive.read(&mut header)?;
        let key = pipe.read_key(cancel)?;
        let first = DecryptionStream::new(&key.key, &header).map_err(|_| invalid())?;
        let stream = DecryptionStream::new(&key.key, &header).map_err(|_| invalid())?;
        drop(key);
        let inventory = scan(&mut archive, first, cancel, |key, value, _| {
            if let RecordKey::Metadata(ns, name) = key {
                inspect(ns, name, value)?;
            }
            Ok(())
        })?;
        Ok(Self {
            archive,
            header,
            stream,
            inventory,
        })
    }

    pub fn limits(&self) -> Limits {
        self.inventory.limits
    }

    pub fn logical_bytes(&self) -> u64 {
        // The authenticated scan checked the sum against the original budget.
        self.inventory.charges.objects + self.inventory.charges.metadata
    }

    pub fn snapshot(&self) -> BackupSnapshot {
        self.inventory.snapshot
    }

    pub(super) fn recheck(&self) -> Result<()> {
        self.archive.check()
    }

    pub(super) fn replay(
        mut self,
        cancel: &CancellationToken,
        visit: impl FnMut(&RecordKey, &[u8], u64) -> Result<()>,
    ) -> Result<()> {
        self.archive.check()?;
        self.archive.file.rewind().map_err(io_error)?;
        let mut header = [0; HEADER_LENGTH];
        self.archive.read(&mut header)?;
        if header != self.header
            || scan(&mut self.archive, self.stream, cancel, visit)? != self.inventory
        {
            return Err(invalid());
        }
        Ok(())
    }
}
