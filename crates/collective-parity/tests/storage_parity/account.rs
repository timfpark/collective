//! Only the parent owns temporary directories. Hand workers an already
//! selected working directory, never a pathname to inspect or clean up.

use std::collections::BTreeMap;
use std::fs::{self, File, Permissions};
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use collective_storage_fs::parity_harness::DisposableProvider;
use collective_storage_fs::{FsLocalStore, Limits, PrivateDirectory};

use super::trace::{Claims, Trace, Version};
use super::{Failure, Result, require};

pub const DISK: u64 = 16 << 20;
const PREFIX: &str = "collective-storage-parity-";
pub static INTERRUPTED: AtomicBool = AtomicBool::new(false);

pub fn check_interrupt() -> Result {
    if INTERRUPTED.load(Ordering::Relaxed) {
        return Err(Failure::Interrupted);
    }
    Ok(())
}

pub async fn disposable<T>(work: impl AsyncFnOnce(&Account) -> Result<T>) -> Result<T> {
    check_interrupt()?;
    let temp = tempfile::Builder::new()
        .prefix(PREFIX)
        .permissions(Permissions::from_mode(0o700))
        .tempdir_in(std::env::temp_dir().canonicalize()?)?;
    let account = Account::bind(temp.path(), &File::open(temp.path())?)?;
    let result = work(&account).await;
    drop(account);
    temp.close()?;
    check_interrupt()?;
    result
}

#[derive(Clone)]
pub struct Account {
    pub dir: PrivateDirectory,
    pub path: PathBuf,
}

impl Account {
    fn bind(path: &Path, trusted: &File) -> Result<Self> {
        require(
            path.file_name()
                .is_some_and(|s| s.as_encoded_bytes().starts_with(PREFIX.as_bytes())),
            "not a disposable directory",
        )?;
        Ok(Self {
            dir: PrivateDirectory::anchor(path, trusted)?,
            path: path.into(),
        })
    }

    pub fn worker(device: u64, inode: u64, relative: &str) -> Result<Self> {
        let here = std::env::current_dir()?;
        let path = here
            .ancestors()
            .nth(Path::new(relative).components().count())
            .filter(|root| root.join(relative) == here)
            .ok_or(Failure::Check("unexpected worker location"))?;
        let trusted = File::open(if relative.is_empty() {
            Path::new(".")
        } else {
            path
        })?;
        let meta = trusted.metadata()?;
        require(
            path.parent() == Some(&std::env::temp_dir().canonicalize()?)
                && (meta.dev(), meta.ino()) == (device, inode),
            "worker directory changed",
        )?;
        Self::bind(path, &trusted)
    }

    pub fn filesystem(&self) -> Result<&'static str> {
        use nix::sys::statfs;
        let info = statfs::fstatfs(&File::open(&self.path)?).map_err(std::io::Error::from)?;
        #[cfg(target_os = "linux")]
        match info.filesystem_type() {
            statfs::EXT4_SUPER_MAGIC => Ok("ext-family"),
            statfs::BTRFS_SUPER_MAGIC => Ok("btrfs"),
            _ => Err(Failure::Check("unsupported filesystem")),
        }
        #[cfg(target_os = "macos")]
        {
            require(
                info.filesystem_type_name() == "apfs",
                "unsupported filesystem",
            )?;
            Ok("apfs")
        }
    }

    pub fn create(
        &self,
        keys: &DisposableProvider,
        trace: &Trace,
    ) -> Result<FsLocalStore, collective_storage::LocalStoreError> {
        keys.create_confirmed(&self.dir, Limits::new(trace.budget, DISK))
            .map(|store| store.with_retention_source(Claims))
    }

    pub fn open(
        &self,
        keys: &DisposableProvider,
    ) -> Result<FsLocalStore, collective_storage::LocalStoreError> {
        keys.open(&self.dir)
            .map(|store| store.with_retention_source(Claims))
    }

    pub async fn verify(
        &self,
        keys: &DisposableProvider,
        trace: &Trace,
        version: Version,
    ) -> Result {
        let store = self.open(keys)?;
        require(
            store.checkpoint()?.revision == version as u64,
            "wrong recovered revision",
        )?;
        trace.verify(&store, version, version).await?;
        let image = self.capture()?;
        require(
            image.files.len() == 3 && image.files["store/data-wal"].is_empty(),
            "unfinished recovery",
        )
    }

    pub fn capture(&self) -> Result<Image> {
        let mut image = Image::default();
        self.dir.recheck()?;
        image.read(&self.path, &self.dir, "")?;
        Ok(image)
    }
}

#[derive(Default, PartialEq, Eq)]
pub struct Image {
    pub files: BTreeMap<String, Vec<u8>>,
    pub allocated: u64,
}

impl Image {
    // Read full files, including free pages and slack, without querying a
    // live database. Never follow links or skip unknown temporary files.
    fn read(&mut self, path: &Path, dir: &PrivateDirectory, prefix: &str) -> Result {
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| Failure::Check("non-generic filename"))?;
            let metadata = fs::symlink_metadata(entry.path())?;
            self.allocated += metadata.blocks() * 512;
            require(
                self.allocated <= DISK && metadata.len() <= DISK,
                "physical budget exceeded",
            )?;
            if prefix.is_empty() && name == "store" {
                self.read(&entry.path(), &dir.open_dir("store")?, "store/")?;
            } else {
                let mut bytes = Vec::new();
                let mut file = dir.open_file(&name)?;
                file.read_to_end(&mut bytes)?;
                dir.recheck_file(&name, &file)?;
                require(bytes.len() as u64 == metadata.len(), "short image")?;
                self.files.insert(format!("{prefix}{name}"), bytes);
            }
        }
        Ok(())
    }

    /// Only restore closed or captured pre-recovery test images, and only
    /// into an empty directory. Recreate every name with private permissions.
    pub fn restore(&self, account: &Account) -> Result {
        let dir = account.dir.create_dir("store")?;
        for (path, bytes) in &self.files {
            let name = path
                .strip_prefix("store/")
                .ok_or(Failure::Check("invalid image"))?;
            let mut file = dir.create_file(name)?;
            file.write_all(bytes)?;
            file.sync_all()?;
        }
        Ok(())
    }
}
