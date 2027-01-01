//! Never open a suspect live image with SQLite. Replay the exact protected
//! database and WAL under disposable names first. Neither a copy nor a
//! partly installed header is ever a candidate for selection.

use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use collective_storage::{LocalStoreError, StoreProtection};

use super::capacity::{self, PAGE_SIZE};
use super::database::{COPY, COPY_WAL, Database, Files, page_count, read};
use super::decision::{Decision, Head, SWITCH};
use super::{AccountLock, Index, corrupt, io_error, optional, remove, sync, sync_dir};
use crate::{PrivateDirectory, Result};

fn discard(dir: &PrivateDirectory, name: &str) -> Result<()> {
    if let Some(file) = optional(dir, name)? {
        remove(dir, name, &file)?;
    }
    Ok(())
}

fn copy(
    dir: &PrivateDirectory,
    name: &str,
    source: &File,
    len: u64,
    lease: &dyn StoreProtection,
    owner: &AccountLock,
) -> Result<File> {
    let mut file = dir.create_file(name).map_err(io_error)?;
    let mut buf = vec![0; 1024 * 1024];
    let mut offset = 0;
    while offset < len {
        owner.check()?;
        lease.recheck()?;
        let n = (len - offset).min(buf.len() as u64) as usize;
        source
            .read_exact_at(&mut buf[..n], offset)
            .map_err(io_error)?;
        cut!(BeforeCopyWrite);
        file.write_all(&buf[..n]).map_err(io_error)?;
        cut!(AfterCopyWrite);
        offset += n as u64;
    }
    sync(&file)?;
    sync_dir(dir)?;
    dir.recheck_file(name, &file).map_err(io_error)?;
    Ok(file)
}

struct Verified {
    root: Arc<[u8]>,
    index: Index,
    decision: Decision,
    pages: u64,
}

fn verify(
    source: &Files,
    lengths: (u64, u64),
    decision: Decision,
    lease: &dyn StoreProtection,
    owner: &AccountLock,
) -> Result<Verified> {
    let dir = &source.dir;
    let (data_len, wal_len) = lengths;
    let data = copy(dir, COPY, &source.data, data_len, lease, owner)?;
    let wal = copy(dir, COPY_WAL, &source.wal, wal_len, lease, owner)?;
    cut!(BeforeReplay);
    let db = Database::open(Files::isolated(dir.clone(), data, wal))?;
    cut!(AfterReplay);
    let root = read(&db.conn, &[])?.ok_or_else(corrupt)?;
    let index = Index::open(&db.conn, lease, &root, owner)?;
    let pages = page_count(&db.conn)?;
    // During checkpointing the main file can be between the two image
    // sizes. An uncommitted WAL cannot have extended the base at all.
    let before = decision.base_pages() * PAGE_SIZE;
    let after = pages * PAGE_SIZE;
    if index.limits.disk != decision.disk
        || (!decision.pending() && wal_len != 0)
        || (wal_len == 0 && data_len != after)
        || !(before.min(after)..=before.max(after)).contains(&data_len)
    {
        return Err(LocalStoreError::OutcomeUnknown);
    }
    let decision = decision.select(index.revision, &root, pages)?;
    db.check()?;
    db.close()?;
    cut!(AfterVerify);
    Ok(Verified {
        root,
        index,
        decision,
        pages,
    })
}

pub(super) fn recover(
    dir: PrivateDirectory,
    mut head: Head,
    lease: &dyn StoreProtection,
    owner: &AccountLock,
) -> Result<(Database, Head, Arc<[u8]>, Index)> {
    owner.check()?;
    let source = Files::existing(dir.clone(), head.layout.active.name())?;
    let lengths @ (data_len, wal_len) = source.lengths()?;
    if wal_len >= 32 {
        // SQLite validates salts, frame checksums and the commit boundary.
        // Do not let an unfamiliar log format look like an empty log.
        let mut header = [0; 12];
        source.wal.read_exact_at(&mut header, 0).map_err(io_error)?;
        if !matches!(&header[..4], b"\x37\x7f\x06\x82" | b"\x37\x7f\x06\x83")
            || header[4..8] != 3_007_000_u32.to_be_bytes()
            || header[8..] != (PAGE_SIZE as u32).to_be_bytes()
        {
            return Err(LocalStoreError::OutcomeUnknown);
        }
    } else if wal_len != 0 && !head.decision.pending() {
        return Err(LocalStoreError::OutcomeUnknown);
    }

    // Replace only the scratch files needed for replay. Leave even a
    // half-written header in place until the inventory has authenticated.
    for name in [COPY_WAL, COPY, "reserve"] {
        discard(&dir, name)?;
    }
    capacity::reserve_replay(
        &source,
        head.decision.disk,
        head.decision.max_pages(),
        data_len,
        wal_len,
    )?;
    let verified = verify(&source, lengths, head.decision, lease, owner);
    discard(&dir, COPY_WAL)?;
    discard(&dir, COPY)?;
    let Verified {
        root,
        index,
        decision,
        pages,
    } = verified?;

    owner.check()?;
    lease.recheck()?;
    source.check()?;
    if source.lengths()? != lengths {
        return Err(LocalStoreError::OutcomeUnknown);
    }
    head.barrier(&dir)?;
    discard(&dir, SWITCH)?;
    cut!(BeforeLiveReplay);
    let db = Database::open(source)?;
    if read(&db.conn, &[])?.as_ref() != Some(&root) || page_count(&db.conn)? != pages {
        return Err(LocalStoreError::OutcomeUnknown);
    }
    index.check_count(&db.conn)?;
    index.verify_rows(&db.conn, lease, owner)?;
    cut!(AfterLiveReplay);
    db.barrier(pages)
        .map_err(|_| LocalStoreError::OutcomeUnknown)?;
    if head.decision.pending() {
        cut!(BeforeRecoveryMarker);
        head = Head::install(&dir, lease, owner, Some(&head), decision)
            .map_err(|_| LocalStoreError::OutcomeUnknown)?;
        cut!(AfterRecoveryMarker);
    }
    Ok((db, head, root, index))
}
