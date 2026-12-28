//! The SQLite-only and split layouts use the same verified connection.
//! Transactions here are the only path for publishing trial rows.

use std::collections::BTreeSet;
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;

use redb::{
    Database, DatabaseError, Durability, ReadableTable, StorageBackend, StorageError,
    TableDefinition, TableError, TransactionError, WriteTransaction, backends::FileBackend,
};
use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior};

use super::directory::Directory;
use super::probe::{Fault, Probe};
use crate::report::safety::Event;
use crate::schedule::Candidate;
use crate::telemetry::disk::{CACHE_BYTES, Syncs};
use crate::telemetry::{Failure, LIMITS, Result};
use crate::workload::Buffer;

const ROWS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");
const CACHE_KIB: i64 = -(CACHE_BYTES as i64 / 1024);

pub(super) enum Backend {
    Sqlite(Connection),
    Redb(Database),
}

pub(super) enum Batch<'a> {
    Sqlite(&'a Connection, &'a Probe),
    Redb(redb::Table<'a, &'static [u8], &'static [u8]>, &'a Probe),
}

fn sqlite_error(error: rusqlite::Error) -> Failure {
    match error.sqlite_error_code() {
        Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase) => Failure::CorruptLocalData,
        _ => Failure::Io,
    }
}

fn redb_storage_error(error: StorageError) -> Failure {
    match error {
        StorageError::Corrupted(_) => Failure::CorruptLocalData,
        StorageError::Io(io) if io.kind() == io::ErrorKind::InvalidData => {
            Failure::CorruptLocalData
        }
        _ => Failure::Io,
    }
}

fn redb_database_error(error: DatabaseError) -> Failure {
    match error {
        DatabaseError::Storage(storage) => redb_storage_error(storage),
        DatabaseError::UpgradeRequired(_) | DatabaseError::RepairAborted => {
            Failure::CorruptLocalData
        }
        _ => Failure::Io,
    }
}

fn redb_transaction_error(error: TransactionError) -> Failure {
    match error {
        TransactionError::Storage(storage) => redb_storage_error(storage),
        _ => Failure::Io,
    }
}

fn redb_table_error(error: TableError) -> Failure {
    match error {
        TableError::Storage(storage) => redb_storage_error(storage),
        _ => Failure::Io,
    }
}

fn sqlite(dir: &Directory, create: bool) -> Result<Connection> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW;
    let conn = Connection::open_with_flags(dir.db_path(), flags).map_err(sqlite_error)?;
    dir.check()?;
    #[cfg(target_os = "macos")]
    conn.execute_batch("PRAGMA fullfsync=ON;")
        .map_err(sqlite_error)?;
    if create {
        // Incremental vacuum avoids an unobservable temporary copy of the
        // database. Drain the free list explicitly during the GC phase.
        conn.execute_batch("PRAGMA auto_vacuum=INCREMENTAL;")
            .map_err(sqlite_error)?;
    }
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=FULL;
         PRAGMA wal_autocheckpoint=1000;
         PRAGMA temp_store=MEMORY;
         PRAGMA mmap_size=0;",
    )
    .map_err(sqlite_error)?;
    conn.pragma_update(None, "cache_size", CACHE_KIB)
        .map_err(sqlite_error)?;
    verify_sqlite(&conn)?;
    if create {
        conn.execute_batch("CREATE TABLE kv(k BLOB PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;")
            .map_err(sqlite_error)?;
    }
    dir.check()?;
    Ok(conn)
}

pub(super) fn verify_sqlite(conn: &Connection) -> Result<()> {
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .map_err(|_| Failure::Durability)?;
    if mode != "wal" {
        return Err(Failure::Durability);
    }
    for (name, expected) in [
        ("synchronous", 2),
        ("wal_autocheckpoint", 1000),
        ("cache_size", CACHE_KIB),
        ("auto_vacuum", 2),
        ("temp_store", 2),
        ("mmap_size", 0),
        #[cfg(target_os = "macos")]
        ("fullfsync", 1),
    ] {
        let value: i64 = conn
            .pragma_query_value(None, name, |row| row.get(0))
            .map_err(|_| Failure::Durability)?;
        if value != expected {
            return Err(if name == "cache_size" {
                Failure::CacheLimit
            } else {
                Failure::Durability
            });
        }
    }
    Ok(())
}

// redb 2.x has setters, not transaction getters. Observe the two synchronous
// storage barriers of each commit, including failures otherwise lost on drop.
#[derive(Debug)]
struct CheckedFile {
    file: FileBackend,
    handle: File,
    other_blocks: u64,
    syncs: Syncs,
    probe: Probe,
}

impl StorageBackend for CheckedFile {
    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }
    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.file.read(offset, len)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.probe.around(Event::Resize, || self.file.set_len(len))
    }
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.probe
            .write_all(Event::RedbWrite, offset, data, |at, bytes| {
                self.file.write(at, bytes)
            })
    }
    fn sync_data(&self, eventual: bool) -> io::Result<()> {
        self.probe.sync(
            Event::RedbSync,
            |offset, bytes| self.file.write(offset, bytes),
            || {
                self.syncs.time(|| {
                    if eventual {
                        return Err(io::Error::other("redb requested a deferred barrier"));
                    }
                    #[cfg(target_os = "macos")]
                    {
                        rustix::fs::fcntl_fullfsync(&self.handle).map_err(io::Error::from)
                    }
                    #[cfg(target_os = "linux")]
                    {
                        self.file.sync_data(false)
                    }
                })
            },
        )?;
        // Compaction can grow and shrink within one call to Database::compact.
        let blocks = self
            .handle
            .metadata()?
            .blocks()
            .checked_add(self.other_blocks)
            .ok_or_else(|| io::Error::other("allocation overflow"))?;
        self.syncs.redb_allocation(blocks);
        Ok(())
    }
}

pub(super) fn commit_redb(tx: WriteTransaction, syncs: &Syncs) -> Result<()> {
    let before = syncs.checked_count()?;
    tx.commit().map_err(|_| Failure::Durability)?;
    if syncs.checked_count()? < before + 2 {
        return Err(Failure::Durability);
    }
    Ok(())
}

impl Backend {
    pub fn open(
        candidate: Candidate,
        dir: &Directory,
        create: bool,
        syncs: &Syncs,
    ) -> Result<Self> {
        dir.check()?;
        if !create && dir.db.metadata()?.len() == 0 {
            return Err(Failure::LostAcknowledgedData);
        }
        if CACHE_BYTES as u64 > LIMITS.cache_bytes {
            return Err(Failure::CacheLimit);
        }
        match candidate {
            Candidate::Sqlite | Candidate::Files => Ok(Self::Sqlite(sqlite(dir, create)?)),
            Candidate::Redb => {
                let backend = CheckedFile {
                    file: FileBackend::new(dir.db.try_clone()?).map_err(redb_database_error)?,
                    handle: dir.db.try_clone()?,
                    other_blocks: dir.fixed_blocks()?,
                    syncs: syncs.clone(),
                    probe: dir.probe.clone(),
                };
                // Use redb's v3 file format so allocator state lives in a
                // two-phase-committed system table instead of region headers.
                // In redb 2.6.4's default v2 format, end_repair() flushes
                // header.recovery_required = false in the same unsynced write
                // buffer as region-header allocator pages, so an interrupted
                // repair can skip recovery on reopen and overwrite live pages.
                let db = Database::builder()
                    .set_cache_size(CACHE_BYTES)
                    .create_with_file_format_v3(true)
                    .create_with_backend(backend)
                    .map_err(redb_database_error)?;
                Ok(Self::Redb(db))
            }
        }
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Buffer>> {
        match self {
            Self::Sqlite(conn) => conn
                .query_row("SELECT v FROM kv WHERE k=?1", [key], |row| {
                    Ok(Buffer::from(row.get_ref(0)?.as_blob()?))
                })
                .optional()
                .map_err(sqlite_error),
            Self::Redb(db) => {
                let tx = db.begin_read().map_err(redb_transaction_error)?;
                let table = tx.open_table(ROWS).map_err(redb_table_error)?;
                Ok(table
                    .get(key)
                    .map_err(redb_storage_error)?
                    .map(|v| Buffer::from(v.value())))
            }
        }
    }

    pub fn keys(&self) -> Result<BTreeSet<Vec<u8>>> {
        match self {
            Self::Sqlite(conn) => conn
                .prepare("SELECT k FROM kv")
                .map_err(sqlite_error)?
                .query_map([], |r| r.get(0))
                .map_err(sqlite_error)?
                .collect::<rusqlite::Result<_>>()
                .map_err(sqlite_error),
            Self::Redb(db) => {
                let tx = db.begin_read().map_err(redb_transaction_error)?;
                let table = tx.open_table(ROWS).map_err(redb_table_error)?;
                table
                    .iter()
                    .map_err(redb_storage_error)?
                    .map(|pair| Ok(pair.map_err(redb_storage_error)?.0.value().to_vec()))
                    .collect()
            }
        }
    }

    pub fn write(
        &mut self,
        syncs: &Syncs,
        probe: &Probe,
        update: impl FnOnce(&mut Batch<'_>) -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::Sqlite(conn) => {
                verify_sqlite(conn)?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(sqlite_error)?;
                update(&mut Batch::Sqlite(&tx, probe))?;
                if probe.inject(Fault::Rollback) {
                    probe.around(Event::Rollback, || tx.rollback().map_err(sqlite_error))?;
                    return Err(Failure::Interrupted);
                }
                probe.around(Event::Commit, || {
                    probe.around(Event::SqliteSyncProxy, || {
                        syncs.time(|| tx.commit()).map_err(|_| Failure::Durability)
                    })
                })
            }
            Self::Redb(db) => {
                let mut tx = db.begin_write().map_err(redb_transaction_error)?;
                tx.set_durability(Durability::Immediate);
                tx.set_two_phase_commit(true);
                update(&mut Batch::Redb(
                    tx.open_table(ROWS).map_err(redb_table_error)?,
                    probe,
                ))?;
                if probe.inject(Fault::Rollback) {
                    probe.around(Event::Rollback, || tx.abort().map_err(redb_storage_error))?;
                    return Err(Failure::Interrupted);
                }
                probe.around(Event::Commit, || commit_redb(tx, syncs))
            }
        }
    }

    pub fn checkpoint(&self, syncs: &Syncs) -> Result<()> {
        if let Self::Sqlite(conn) = self {
            verify_sqlite(conn)?;
            let busy: i64 = syncs
                .time(
                    || // Keep the WAL allocated until it can be sampled alongside
                // the checkpointed database. Last close removes it.
                conn.query_row("PRAGMA wal_checkpoint(FULL)", [], |row| row.get(0)),
                )
                .map_err(|_| Failure::Durability)?;
            if busy != 0 {
                return Err(Failure::Durability);
            }
        }
        // redb has no separate WAL; its selected commit slot is already synced.
        syncs.checked_count()?;
        Ok(())
    }

    pub fn compact(&mut self, syncs: &Syncs, probe: &Probe) -> Result<()> {
        match self {
            Self::Sqlite(conn) => {
                syncs.time(|| {
                    // SQLite yields once per reclaimed page. A single step
                    // would leave most of the free list in the database.
                    let mut stmt = conn
                        .prepare("PRAGMA incremental_vacuum")
                        .map_err(sqlite_error)?;
                    let mut pages = stmt.query([]).map_err(sqlite_error)?;
                    while probe.around(Event::VacuumPage, || {
                        pages.next().map(|r| r.is_some()).map_err(sqlite_error)
                    })? {}
                    Ok::<_, Failure>(())
                })?;
                let unused: i64 = conn
                    .pragma_query_value(None, "freelist_count", |r| r.get(0))
                    .map_err(sqlite_error)?;
                if unused != 0 {
                    return Err(Failure::Durability);
                }
            }
            Self::Redb(db) => {
                db.compact().map_err(|_| Failure::Durability)?;
            }
        }
        Ok(())
    }

    pub fn close(self, syncs: &Syncs) -> Result<()> {
        match self {
            Self::Sqlite(conn) => conn.close().map_err(|_| Failure::Durability)?,
            Self::Redb(db) => drop(db),
        }
        syncs.checked_count()?;
        Ok(())
    }
}

impl Batch<'_> {
    fn sqlite_write(conn: &Connection, probe: &Probe, sql: &str, args: &[&[u8]]) -> Result<usize> {
        probe.around(Event::SqliteWrite, || {
            let count = conn
                .execute(sql, rusqlite::params_from_iter(args))
                .map_err(sqlite_error)?;
            // Materialize uncommitted frames for rollback and crash images.
            if probe.active() {
                conn.cache_flush().map_err(sqlite_error)?;
            }
            Ok(count)
        })
    }

    pub fn put(&mut self, key: &[u8], bytes: &[u8], replace: bool) -> Result<()> {
        match self {
            Self::Sqlite(conn, probe) => {
                probe.ciphertext(bytes);
                let statement = if replace {
                    "INSERT OR REPLACE INTO kv VALUES(?1,?2)"
                } else {
                    "INSERT INTO kv VALUES(?1,?2)"
                };
                Self::sqlite_write(conn, probe, statement, &[key, bytes])?;
            }
            Self::Redb(table, probe) => {
                probe.ciphertext(bytes);
                if table
                    .insert(key, bytes)
                    .map_err(redb_storage_error)?
                    .is_some()
                    && !replace
                {
                    return Err(Failure::IncorrectInventory);
                }
            }
        }
        Ok(())
    }

    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        let removed = match self {
            Self::Sqlite(conn, probe) => {
                Self::sqlite_write(conn, probe, "DELETE FROM kv WHERE k=?1", &[key])? == 1
            }
            Self::Redb(table, _) => table.remove(key).map_err(redb_storage_error)?.is_some(),
        };
        if !removed {
            return Err(Failure::IncorrectInventory);
        }
        Ok(())
    }
}
