//! Charge the whole pending transaction, not just its last edit. Only the
//! owner can stage work. No credit for deletes, free-list pages or a future
//! WAL checkpoint: recount allocations from the private directory each time.

use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;

use collective_storage::{CapacityBudget, LocalStoreError, len_to_u64};
use rustix::fs::{self, AtFlags, Dir, FallocateFlags, FileType};

use super::database::{DATA, Files, sql_error};
use super::{Session, corrupt, io_error, remove, sync_dir};
use crate::{PrivateDirectory, Result};

pub(super) const PAGE_SIZE: u64 = 4096;
const WAL_FRAME: u64 = PAGE_SIZE + 24;
// SQLite can pad the final commit to the end of a sector with whole frames.
const WAL_PADDING: u64 = 65_536 + WAL_FRAME;

/// Independent ceilings for logical inventory bytes and peak account-store
/// allocation, including the WAL and space to recover on the same volume.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub logical: CapacityBudget,
    pub disk: CapacityBudget,
}

impl Limits {
    pub const fn new(logical: u64, disk: u64) -> Self {
        Self {
            logical: CapacityBudget::new(logical),
            disk: CapacityBudget::new(disk),
        }
    }
}

// A failed allocation establishes no usable headroom, even if statvfs
// previously reported space on the volume.
pub(super) fn full(requested_bytes: u64) -> LocalStoreError {
    LocalStoreError::CapacityExceeded {
        requested_bytes,
        available_bytes: 0,
        budget_bytes: 0,
    }
}

fn overflow() -> LocalStoreError {
    full(u64::MAX)
}

fn add(a: u64, b: u64) -> Result<u64> {
    a.checked_add(b).ok_or_else(overflow)
}

fn mul(a: u64, b: u64) -> Result<u64> {
    a.checked_mul(b).ok_or_else(overflow)
}

pub(super) fn wal_limit(pages: u64) -> Result<u64> {
    add(32 + WAL_PADDING, mul(pages, WAL_FRAME)?)
}

fn row_pages(sealed_len: usize) -> Result<u64> {
    // Token, record header and cell framing; four bytes per overflow page
    // point to the next. Allow a tree split and a pointer-map page as well.
    add(2, add(len_to_u64(sealed_len)?, 64)?.div_ceil(PAGE_SIZE - 4))
}

/// Outstanding reservations for sealed inserts and replacements. A staged
/// value can be superseded in memory; its on-disk predecessor stays charged.
#[derive(Clone, Copy, Default)]
pub(super) struct PendingPages(u64);

impl PendingPages {
    pub(super) fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub(super) fn replace(self, old: Option<usize>, new: Option<usize>) -> Result<Self> {
        let old = old.map(row_pages).transpose()?.unwrap_or(0);
        let new = new.map(row_pages).transpose()?.unwrap_or(0);
        Ok(Self(add(
            self.0.checked_sub(old).ok_or_else(corrupt)?,
            new,
        )?))
    }

    pub(super) fn projected(self, existing: u64, root_len: usize) -> Result<u64> {
        add(add(existing, self.0)?, row_pages(root_len)?)
    }
}

#[derive(Default)]
struct Space {
    block: u64,
    available: u64,
    allocated: u64,
    data: u64,
    wal: u64,
}

impl Space {
    fn measure(dir: &File, active: Option<&str>) -> Result<Self> {
        let fs = fs::fstatvfs(dir)
            .map_err(io::Error::from)
            .map_err(io_error)?;
        if fs.f_frsize == 0 {
            return Err(io_error(io::ErrorKind::Unsupported.into()));
        }
        let mut space = Self {
            block: fs.f_frsize,
            available: mul(fs.f_bavail, fs.f_frsize)?,
            ..Self::default()
        };
        let Some(active) = active else {
            return Ok(space);
        };
        let wal = format!("{active}-wal");
        space.allocated = mul(dir.metadata().map_err(io_error)?.blocks(), 512)?;
        let entries = Dir::read_from(dir)
            .map_err(io::Error::from)
            .map_err(io_error)?;
        for entry in entries {
            let entry = entry.map_err(io::Error::from).map_err(io_error)?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            let stat = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)
                .map_err(io::Error::from)
                .map_err(io_error)?;
            if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
                return Err(corrupt());
            }
            let allocated = mul(u64::try_from(stat.st_blocks).map_err(|_| overflow())?, 512)?;
            space.allocated = add(space.allocated, allocated)?;
            if name.to_bytes() == active.as_bytes() {
                space.data = allocated;
            } else if name.to_bytes() == wal.as_bytes() {
                space.wal = allocated.max(u64::try_from(stat.st_size).map_err(|_| overflow())?);
            }
        }
        Ok(space)
    }

    fn round(&self, bytes: u64) -> Result<u64> {
        mul(bytes.div_ceil(self.block), self.block)
    }

    fn additional(&self, pages: u64, creating: bool) -> Result<u64> {
        let image = self.round(mul(pages, PAGE_SIZE)?)?;
        // EXCLUSIVE, temp_store=MEMORY and cache_spill=OFF: no disk WAL
        // index, sorter or dirty-page spill. Budget even a full-image WAL.
        let log = self.round(wal_limit(pages)?)?;
        let growth = add(
            if creating {
                image
            } else {
                image.saturating_sub(self.data)
            },
            log,
        )?;
        // One isolated copy of the protected database and log for recovery
        // or compaction. Neither can run concurrently with another writer.
        let scratch = add(
            add(image.max(self.data), add(self.round(self.wal)?, log)?)?,
            mul(2, self.block)?,
        )?;
        let mut additional = add(growth, scratch)?;
        if creating {
            // New directory, selector and the journal for the WAL transition.
            additional = add(
                additional,
                add(mul(2, self.block)?, self.round(65_536 + PAGE_SIZE)?)?,
            )?;
        }
        Ok(additional)
    }

    fn check(&self, budget: CapacityBudget, additional: u64) -> Result<()> {
        budget.check_total(self.allocated)?;
        let available_bytes = (budget.budget_bytes() - self.allocated).min(self.available);
        if additional > available_bytes {
            return Err(LocalStoreError::CapacityExceeded {
                requested_bytes: additional,
                available_bytes,
                budget_bytes: budget.budget_bytes(),
            });
        }
        Ok(())
    }
}

/// A volume-wide free count need not reflect user, group or project quotas.
/// Ask the kernel to allocate on this very directory's filesystem. Release
/// the anonymous extent before writing; later ENOSPC is still possible.
fn check_quota(dir: &PrivateDirectory, bytes: u64, budget: CapacityBudget) -> Result<()> {
    let probe = dir.create_file("reserve").map_err(io_error)?;
    sync_dir(dir)?;
    remove(dir, "reserve", &probe)?;
    if probe.metadata().map_err(io_error)?.nlink() != 0 {
        return Err(corrupt());
    }
    fs::fallocate(&probe, FallocateFlags::empty(), 0, bytes).map_err(|error| {
        let error = io::Error::from(error);
        match error.kind() {
            io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => {
                LocalStoreError::CapacityExceeded {
                    requested_bytes: bytes,
                    available_bytes: 0,
                    budget_bytes: budget.budget_bytes(),
                }
            }
            _ => io_error(error),
        }
    })?;
    #[cfg(feature = "parity-harness")]
    {
        // The unlinked extent is invisible to a directory walk.
        let allocated = mul(probe.metadata().map_err(io_error)?.blocks(), 512)?;
        super::cuts::report(|| super::cuts::Event::Reservation {
            requested: bytes,
            allocated,
            limit: budget.budget_bytes(),
        });
    }
    Ok(())
}

pub(super) fn reserve(
    dir: &PrivateDirectory,
    budget: CapacityBudget,
    pages: u64,
    active: Option<&str>,
) -> Result<()> {
    let parent = dir.reopen().map_err(io_error)?;
    let space = Space::measure(&parent, active)?;
    let additional = space.additional(pages, active.is_none())?;
    space.check(budget, additional)?;
    check_quota(dir, additional, budget)
}

/// The same logical records have exactly the same sealed lengths. Charge
/// every row (including the index) to a new tree, giving no credit for the
/// current image. Either image may still need an isolated recovery copy.
pub(super) fn reserve_rotation(session: &Session) -> Result<u64> {
    let index = &session.flushed;
    index
        .limits
        .logical
        .check_addition(index.charges.objects, index.charges.metadata)?;
    let db = &session.db;
    let mut lengths = db
        .conn
        .prepare("SELECT length(v) FROM kv")
        .map_err(sql_error)?;
    let mut pages = 3;
    for length in lengths
        .query_map([], |r| r.get::<_, u32>(0))
        .map_err(sql_error)?
    {
        session.owner.check()?;
        pages = add(pages, row_pages(length.map_err(sql_error)? as usize)?)?;
    }
    let dir = &db.files.dir;
    let mut space = Space::measure(&dir.reopen().map_err(io_error)?, Some(&db.files.name))?;
    space.data = space.data.max(db.files.lengths()?.0);
    let additional = space.additional(pages, true)?;
    space.check(index.limits.disk, additional)?;
    check_quota(dir, additional, index.limits.disk)?;
    Ok(pages)
}

/// Never use an untrusted file length as permission to allocate a copy.
/// The copy is gone before checkpointing can extend the original.
pub(super) fn reserve_replay(
    files: &Files,
    budget: CapacityBudget,
    pages: u64,
    data: u64,
    wal: u64,
) -> Result<()> {
    let image = mul(pages, PAGE_SIZE)?;
    if data == 0 || data > image || wal > wal_limit(pages)? {
        return Err(LocalStoreError::OutcomeUnknown);
    }
    let dir = &files.dir;
    let space = Space::measure(&dir.reopen().map_err(io_error)?, Some(&files.name))?;
    let copy = add(space.round(data)?, space.round(wal)?)?;
    let growth = space.round(image)?.saturating_sub(space.data);
    let needed = add(copy.max(growth), mul(2, space.block)?)?;
    space.check(budget, needed)?;
    check_quota(dir, needed, budget)
}

pub(super) fn allocated(dir: &PrivateDirectory) -> Result<u64> {
    Ok(Space::measure(&dir.reopen().map_err(io_error)?, Some(DATA))?.allocated)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::objects::index::{Charges, root_len};
    use collective_storage::{MetadataNamespace, RecordKey};

    #[test]
    fn both_the_allocated_ceiling_and_free_space_must_fit_the_whole_rounded_peak() {
        let mut space = Space {
            block: 16_384,
            available: u64::MAX,
            allocated: 10 * 16_384,
            data: 4 * 16_384,
            wal: 3 * 16_384,
        };
        let first = PendingPages::default().replace(None, Some(10_000)).unwrap();
        let both = first.replace(None, Some(128_000)).unwrap();
        let pages = both.projected(16, root_len(2).unwrap()).unwrap();
        let needed = space.additional(pages, false).unwrap();
        assert!(needed.is_multiple_of(space.block));
        assert!(needed >= 128_000 * 4 + space.wal);
        let exact = space.allocated + needed;
        space.available = needed;
        space.check(CapacityBudget::new(exact), needed).unwrap();
        assert!(
            space
                .check(CapacityBudget::new(exact - 1), needed)
                .unwrap_err()
                .is_capacity_exceeded()
        );
        space.available -= 1;
        assert!(
            space
                .check(CapacityBudget::new(exact), needed)
                .unwrap_err()
                .is_capacity_exceeded()
        );
    }

    #[test]
    fn overflow_is_a_refusal_even_with_the_largest_ceiling() {
        let charges = Charges {
            objects: u64::MAX - 1,
            metadata: 1,
        };
        let key = RecordKey::Metadata(MetadataNamespace::from_static("a"), Box::new([]));
        let space = Space {
            block: 4096,
            ..Space::default()
        };
        for error in [
            charges
                .replace(CapacityBudget::new(u64::MAX), &key, 1, 2)
                .err(),
            PendingPages(u64::MAX).projected(1, 32).err(),
            space.round(u64::MAX).err(),
            space.additional(u64::MAX / PAGE_SIZE, false).err(),
        ] {
            assert!(error.unwrap().is_capacity_exceeded());
        }
    }
}
