//! Establish the volume from the login account, independently of the
//! proposed name. Keep the last existing directory open across review.

use std::os::unix::fs::MetadataExt;

use nix::unistd::{Uid, User};

use super::*;
use crate::objects::{check_outside_engine, io_error, sync};

const REMOVABLE: [&str; 4] = ["/Volumes", "/mnt", "/media", "/run/media"];

/// The effective user's system account record, never a shell override.
pub fn account_home() -> io::Result<PathBuf> {
    let uid = Uid::effective();
    User::from_uid(uid)?
        .filter(|user| user.uid == uid && user.dir.is_absolute())
        .map(|user| user.dir)
        .ok_or_else(|| ErrorKind::NotFound.into())
}

fn same_volume(a: &File, b: &File) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    if mount_id(a, "")? != mount_id(b, "")? {
        return Ok(false);
    }
    Ok(fstat(a)?.st_dev == fstat(b)?.st_dev)
}

fn check_parent(file: &File) -> io::Result<()> {
    let stat = fstat(file)?;
    if (stat.st_uid != 0 && stat.st_uid != geteuid().as_raw())
        || (stat.st_mode & 0o022 != 0 && stat.st_mode & 0o1000 == 0)
    {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

fn archive_crossing(dir: &File, _mount: &Path, _destination: &Path) -> io::Result<()> {
    // Linux desktop mounts can be below /run's volatile filesystem.
    // Only traverse it: the archive itself still needs a real local mount.
    #[cfg(target_os = "linux")]
    if _mount == Path::new("/run")
        && _destination.starts_with("/run/media")
        && statfs::fstatfs(dir)?.filesystem_type() == statfs::TMPFS_MAGIC
    {
        return Ok(());
    }
    check_mount(dir)
}

/// A checked, possibly absent account or settings directory. Allow a
/// separate home volume, but never follow a further mount (including a
/// same-device Linux bind mount). Overrides must use the account volume.
pub struct PrivateLocation {
    path: PathBuf,
    prefix: PathBuf,
    parent: File,
}

impl PrivateLocation {
    /// Check a proposed absolute name against the system login volume.
    pub fn inspect(path: &Path) -> io::Result<Self> {
        if !path.is_absolute() || path.parent().is_none() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let home_path = account_home()?;
        let home = open_anchor(&home_path)?;
        if fstat(&home)?.st_uid != geteuid().as_raw() {
            return Err(ErrorKind::PermissionDenied.into());
        }
        // Never prepare a shadow directory where a removable volume
        // should have been. Removable stores are not supported.
        if !path.starts_with(&home_path) && REMOVABLE.iter().any(|root| path.starts_with(root)) {
            return Err(ErrorKind::CrossesDevices.into());
        }
        let root = PathBuf::from("/");
        Self::walk(path, open_anchor(&root)?, root, Some(&home))
    }

    fn walk(
        path: &Path,
        mut parent: File,
        mut prefix: PathBuf,
        volume: Option<&File>,
    ) -> io::Result<Self> {
        let relative = path
            .strip_prefix(&prefix)
            .map_err(|_| ErrorKind::InvalidInput)?;
        if relative.as_os_str().is_empty() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut missing = false;
        let mut archive_mount = None;
        for component in relative.components() {
            let Component::Normal(name) = component else {
                return Err(ErrorKind::InvalidInput.into());
            };
            if missing {
                continue;
            }
            check_parent(&parent)?;
            let before = match statat(&parent, name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::Directory => stat,
                Ok(_) => return Err(ErrorKind::PermissionDenied.into()),
                Err(rustix::io::Errno::NOENT) => {
                    missing = true;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let child: File = fs::openat(&parent, name, flags, Mode::empty())?.into();
            let after = fstat(&child)?;
            if before.st_dev != after.st_dev || before.st_ino != after.st_ino {
                return Err(ErrorKind::PermissionDenied.into());
            }
            prefix.push(name);
            if !same_volume(&parent, &child)? {
                if let Some(volume) = volume {
                    if !same_volume(&child, volume)? {
                        return Err(ErrorKind::CrossesDevices.into());
                    }
                } else {
                    // A bind of another directory on the same device is
                    // not evidence of a separately mounted archive volume.
                    if fstat(&parent)?.st_dev == after.st_dev {
                        return Err(ErrorKind::CrossesDevices.into());
                    }
                    archive_crossing(&child, &prefix, path)?;
                    archive_mount = Some(prefix.clone());
                }
            }
            check_outside_engine(name, &child)?;
            parent = child;
        }
        if let Some(volume) = volume {
            if !same_volume(&parent, volume)? {
                return Err(ErrorKind::CrossesDevices.into());
            }
        } else if missing
            || REMOVABLE.iter().any(|base| {
                path.starts_with(base)
                    && archive_mount
                        .as_ref()
                        .is_none_or(|mount| !mount.starts_with(base) || mount == Path::new(base))
            })
        {
            return Err(ErrorKind::CrossesDevices.into());
        }
        check_mount(&parent)?;
        same_directory(&parent, &open_anchor(&prefix)?)?;
        if prefix.canonicalize()? != prefix {
            return Err(ErrorKind::InvalidInput.into());
        }
        if !missing {
            validate(&parent, FileType::Directory)?;
        }

        Ok(Self {
            path: path.into(),
            prefix,
            parent,
        })
    }

    /// Bind consent to the same existing prefix, even across local IPC.
    pub fn identity(&self) -> io::Result<(u64, u64, usize)> {
        let stat = self.parent.metadata()?;
        Ok((stat.dev(), stat.ino(), self.prefix.components().count()))
    }

    /// No directory creation. A substitution or a failed lookup other
    /// than a missing component is never reported as absence.
    pub fn existing(&self) -> io::Result<Option<PrivateDirectory>> {
        if self.path == self.prefix {
            return PrivateDirectory::anchor(&self.path, &self.parent).map(Some);
        }
        same_directory(&self.parent, &open_anchor(&self.prefix)?)?;
        let next = self
            .path
            .components()
            .nth(self.prefix.components().count())
            .ok_or(ErrorKind::InvalidInput)?;
        match statat(&self.parent, next.as_os_str(), AtFlags::SYMLINK_NOFOLLOW) {
            Err(rustix::io::Errno::NOENT) => Ok(None),
            Err(e) => Err(e.into()),
            Ok(_) => Err(ErrorKind::AlreadyExists.into()),
        }
    }

    /// Only after consent. Race losers stop instead of adopting a directory
    /// that appeared after review. Sync each new entry in its own parent.
    pub fn prepare(self) -> crate::Result<PrivateDirectory> {
        let mut parent = self.parent;
        let mut prefix = self.prefix;
        for name in self.path.components().skip(prefix.components().count()) {
            let name = name
                .as_os_str()
                .to_str()
                .ok_or_else(|| io_error(ErrorKind::InvalidInput.into()))?;
            let child = (|| -> io::Result<File> {
                check_name(name)?;
                same_directory(&parent, &open_anchor(&prefix)?)?;
                check_parent(&parent)?;
                check_acl(&parent, FileType::Directory)?;
                fs::mkdirat(&parent, name, Mode::RWXU)?;
                let child = open_at(&parent, name, FileType::Directory, false)?;
                validate(&child, FileType::Directory)?;
                if !same_volume(&child, &parent)? {
                    return Err(ErrorKind::CrossesDevices.into());
                }
                Ok(child)
            })()
            .map_err(io_error)?;
            sync(&parent)?;
            prefix.push(name);
            parent = child;
        }
        PrivateDirectory::anchor(&self.path, &parent).map_err(io_error)
    }
}

impl PrivateDirectory {
    /// Unlike the account, an archive may live on a different checked
    /// local volume. Never create its parent or use a bare mount stub.
    pub(crate) fn archive_parent(path: &Path) -> io::Result<Self> {
        let root = PathBuf::from("/");
        PrivateLocation::walk(path, open_anchor(&root)?, root, None)?
            .existing()?
            .ok_or_else(|| ErrorKind::NotFound.into())
    }

    /// For an independently anchored private tree, confine the entire walk
    /// (including missing components) to this directory and its volume.
    pub fn inspect_descendant(&self, path: &Path) -> io::Result<PrivateLocation> {
        PrivateLocation::walk(path, self.reopen()?, self.original(), Some(&self.0.file))
    }
}

#[test]
fn neither_archive_nor_account_walk_can_stage_inside_another_store() {
    crate::objects::tests::with_account(|root, store| {
        let engine = root.create_dir("store").unwrap();
        engine.create_file("head").unwrap();
        engine.create_file("data").unwrap();
        assert!(root.inspect_descendant(&store.join("new")).is_err());
        assert!(!store.join("new").exists());
        let inspect = |path: &Path| {
            PrivateLocation::walk(path, root.reopen().unwrap(), root.original(), None)
        };
        assert!(inspect(store).is_err());
        let private = store.with_file_name("private");
        assert!(inspect(&private).is_err());
        root.create_dir("private").unwrap();
        let held = inspect(&private).unwrap();
        std::fs::rename(&private, store.with_file_name("moved")).unwrap();
        root.create_dir("private").unwrap();
        assert!(held.existing().is_err());
    });
}
