//! One freshly allocated private directory per arm. Hold the independent lock
//! across connection closes, checkpoints, compaction and reopens.

use std::collections::BTreeSet;
use std::fs::{self, File, TryLockError};
use std::io::{self, ErrorKind, Read};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};

use collective_storage::LookupToken;
use collective_storage_fs::PrivateDirectory;
use rustix::fs::{AtFlags, unlinkat};

use super::probe::Probe;
use crate::report::safety::Event;
use crate::telemetry::disk::Syncs;
use crate::telemetry::{DiskBlocks, Failure, Result};
use crate::workload::Buffer;

const DB: &str = "data";
const LOCK: &str = "lock";
const SIDECARS: [&str; 3] = ["data-wal", "data-shm", "data-journal"];

struct Lock(File);

impl Drop for Lock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub(super) struct Directory {
    path: PathBuf,
    root: File,
    private: PrivateDirectory,
    pub db: File,
    pub probe: Probe,
    objects: u64,
    staging: u64,
    // Explicitly unlock on drop after db/root handles close so a concurrent
    // fork that briefly inherited this descriptor cannot keep the lock held.
    lock: Lock,
}

pub(super) fn filename(token: LookupToken) -> String {
    use std::fmt::Write;
    let mut name = String::with_capacity(64);
    for byte in token.0 {
        write!(name, "{byte:02x}").unwrap();
    }
    name
}

impl Directory {
    pub fn open(path: &Path, create: bool) -> Result<Self> {
        let root = File::open(path)?;
        let private = PrivateDirectory::anchor(path, &root).map_err(|_| Failure::Protection)?;
        let open = |name| {
            if create {
                private.create_file(name)
            } else {
                private.open_file(name)
            }
        };
        let file = open(LOCK)?;
        file.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Failure::Busy,
            TryLockError::Error(_) => Failure::Io,
        })?;
        let lock = Lock(file);
        private.recheck_file(LOCK, &lock.0)?;
        let db = open(DB)?;
        let directory = Self {
            path: path.to_owned(),
            root,
            private,
            db,
            probe: Probe::default(),
            objects: 0,
            staging: 0,
            lock,
        };
        directory.check()?;
        Ok(directory)
    }

    #[cfg(test)]
    pub(super) fn duplicate_lock(&self) -> File {
        self.lock.0.try_clone().unwrap()
    }

    pub fn check(&self) -> Result<()> {
        self.private
            .recheck_file(LOCK, &self.lock.0)
            .map_err(|_| Failure::Protection)?;
        self.private
            .recheck_file(DB, &self.db)
            .map_err(|_| Failure::Protection)?;
        for name in SIDECARS {
            match self.private.open_file(name) {
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(_) => return Err(Failure::Protection),
            }
        }
        Ok(())
    }

    pub fn db_path(&self) -> PathBuf {
        self.path.join(DB)
    }

    pub fn sync(&self, syncs: &Syncs) -> Result<()> {
        self.probe
            .around(Event::DirectorySync, || sync_handle(&self.root, syncs))
            .map_err(|_| Failure::Durability)
    }

    pub fn recovery_sync(&self, syncs: &Syncs) -> Result<()> {
        match self.private.open_file("data-wal") {
            Ok(wal) => self.probe.around(Event::RecoverySync, || {
                sync_handle(&wal, syncs).map_err(|_| Failure::Durability)
            })?,
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(_) => return Err(Failure::Protection),
        }
        self.probe.around(Event::RecoverySync, || {
            sync_handle(&self.db, syncs).map_err(|_| Failure::Durability)
        })?;
        self.sync(syncs)
    }

    pub fn fixed_blocks(&self) -> Result<u64> {
        let mut blocks = self.root.metadata()?.blocks();
        add(&mut blocks, self.lock.0.metadata()?.blocks())?;
        Ok(blocks)
    }

    pub fn blocks(&self) -> Result<DiskBlocks> {
        let mut blocks = DiskBlocks {
            data: self.fixed_blocks()?,
            staging: self.staging,
            ..DiskBlocks::default()
        };
        add(&mut blocks.data, self.db.metadata()?.blocks())?;
        add(&mut blocks.data, self.objects)?;
        for name in SIDECARS {
            let count = match fs::symlink_metadata(self.path.join(name)) {
                Ok(meta) if meta.is_file() => meta.blocks(),
                Ok(_) => return Err(Failure::Protection),
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            if name == "data-wal" {
                blocks.wal = count;
            } else {
                add(&mut blocks.temporary, count)?;
            }
        }
        Ok(blocks)
    }

    /// Reconcile file names with the authenticated selection. Recount on
    /// enumeration; otherwise maintain deltas, not a directory walk per save.
    pub fn inventory(&mut self, mut expected: BTreeSet<String>) -> Result<()> {
        self.check()?;
        let mut blocks = 0;
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().ok_or(Failure::IncorrectInventory)?;
            if matches!(name, LOCK | DB) || SIDECARS.contains(&name) {
                continue;
            }
            if !expected.remove(name) || !entry.file_type()?.is_file() {
                return Err(Failure::IncorrectInventory);
            }
            add(&mut blocks, entry.metadata()?.blocks())?;
        }
        if !expected.is_empty() {
            return Err(Failure::IncorrectInventory);
        }
        self.objects = blocks;
        Ok(())
    }

    pub fn read(&self, token: LookupToken) -> Result<Option<Buffer>> {
        let mut file = match self.private.open_file(&filename(token)) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                self.private.recheck()?;
                return Ok(None);
            }
            Err(_) => return Err(Failure::Protection),
        };
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok(Some(bytes.into()))
    }

    /// New names are exclusive and invisible to the committed index until
    /// the metadata transaction. No rename or replacement of shared bytes.
    pub fn stage(&mut self, token: LookupToken, row: &[u8], syncs: &Syncs) -> Result<()> {
        self.probe.ciphertext(row);
        let file = self
            .probe
            .around(Event::Create, || self.private.create_file(&filename(token)))?;
        let write = |offset, bytes: &[u8]| file.write_all_at(bytes, offset);
        self.probe.write_all(Event::FileWrite, 0, row, write)?;
        self.probe
            .sync(Event::FileSync, write, || sync_handle(&file, syncs))
            .map_err(|_| Failure::Durability)?;
        add(&mut self.staging, file.metadata()?.blocks())
    }

    pub fn published(&mut self) -> Result<()> {
        add(&mut self.objects, std::mem::take(&mut self.staging))
    }

    pub fn remove(&mut self, token: LookupToken) -> Result<()> {
        let blocks = self.unlink(token)?;
        self.objects = self
            .objects
            .checked_sub(blocks)
            .ok_or(Failure::IncorrectCharge)?;
        Ok(())
    }

    pub fn unlink(&self, token: LookupToken) -> Result<u64> {
        let name = filename(token);
        let file = self.private.open_file(&name)?;
        let blocks = file.metadata()?.blocks();
        self.probe.around(Event::Unlink, || {
            unlinkat(&self.root, name.as_str(), AtFlags::empty()).map_err(|_| Failure::Io)
        })?;
        Ok(blocks)
    }
}

fn sync_handle(file: &File, syncs: &Syncs) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    let result = syncs.time(|| rustix::fs::fcntl_fullfsync(file));
    #[cfg(target_os = "linux")]
    let result = syncs.time(|| rustix::fs::fsync(file));
    result.map_err(io::Error::from)
}

fn add(total: &mut u64, blocks: u64) -> Result<()> {
    *total = total
        .checked_add(blocks)
        .ok_or(Failure::AccountingOverflow)?;
    Ok(())
}
