//! One native SQLite connection under the account lock. Only opaque tokens,
//! sealed rows and the checkpoint (empty key) cross this boundary.

use std::fs::File;
use std::sync::Arc;

use collective_object::ObjectBounds;
use collective_storage::LocalStoreError;
use rusqlite::config::DbConfig;
use rusqlite::limits::Limit;
use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior};

use super::capacity::{PAGE_SIZE, full};
use super::{corrupt, io_error, optional, sync, sync_dir};
use crate::{PrivateDirectory, Result};

pub(super) const DATA: &str = "data";
pub(super) const COPY: &str = "replay";
pub(super) const COPY_WAL: &str = "replay-wal";
const SCHEMA: &str = "CREATE TABLE kv(k BLOB PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID, STRICT";
// Includes room for the encrypted name, locator, tags and SQLite row framing.
const ROW_LIMIT: i32 = ObjectBounds::PUBLIC_V1.max_raw_object_bytes as i32 + 1024;

pub(super) fn sql_error(error: rusqlite::Error) -> LocalStoreError {
    match error.sqlite_error_code() {
        Some(ErrorCode::DiskFull) => full(PAGE_SIZE),
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => LocalStoreError::Busy,
        Some(
            ErrorCode::DatabaseCorrupt
            | ErrorCode::NotADatabase
            | ErrorCode::TooBig
            | ErrorCode::TypeMismatch
            | ErrorCode::ConstraintViolation,
        ) => corrupt(),
        None if matches!(error, rusqlite::Error::InvalidColumnType(..)) => corrupt(),
        _ => LocalStoreError::Io("account database operation failed".into()),
    }
}

fn configure(conn: &Connection, create: bool) -> Result<()> {
    // Never let close mutate a suspect image, remove a substituted WAL
    // by name, or finish work whose barrier the caller never observed.
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .map_err(sql_error)?;
    conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, ROW_LIMIT)
        .map_err(sql_error)?;
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)
        .map_err(sql_error)?;
    // Set EXCLUSIVE before first access so the WAL index stays in memory.
    conn.execute_batch(
        "PRAGMA locking_mode=EXCLUSIVE;
         PRAGMA trusted_schema=OFF;
         PRAGMA temp_store=MEMORY;
         PRAGMA mmap_size=0;
         PRAGMA cache_size=-8192;
         PRAGMA cache_spill=OFF;
         PRAGMA synchronous=FULL;
         PRAGMA wal_autocheckpoint=1000;",
    )
    .map_err(sql_error)?;
    #[cfg(target_os = "macos")]
    conn.execute_batch("PRAGMA fullfsync=ON;")
        .map_err(sql_error)?;
    if create {
        conn.pragma_update(None, "page_size", PAGE_SIZE as i64)
            .map_err(sql_error)?;
        conn.execute_batch("PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=WAL;")
            .map_err(sql_error)?;
    }
    // WAL is persistent. Never convert or repair an existing file on open.
    verify_settings(conn)
}

fn verify_settings(conn: &Connection) -> Result<()> {
    let invalid = || LocalStoreError::Io("required SQLite settings unavailable".into());
    if !conn
        .db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE)
        .map_err(sql_error)?
    {
        return Err(invalid());
    }
    for (name, expected) in [("locking_mode", "exclusive"), ("journal_mode", "wal")] {
        let actual: String = conn
            .pragma_query_value(None, name, |row| row.get(0))
            .map_err(sql_error)?;
        if actual != expected {
            return Err(invalid());
        }
    }
    for (name, expected) in [
        ("page_size", PAGE_SIZE as i64),
        ("synchronous", 2),
        ("wal_autocheckpoint", 1000),
        ("auto_vacuum", 2),
        ("temp_store", 2),
        ("mmap_size", 0),
        ("cache_size", -8192),
        ("cache_spill", 0),
        ("trusted_schema", 0),
        #[cfg(target_os = "macos")]
        ("fullfsync", 1),
    ] {
        let actual: i64 = conn
            .pragma_query_value(None, name, |row| row.get(0))
            .map_err(sql_error)?;
        if actual != expected {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(super) fn page_count(conn: &Connection) -> Result<u64> {
    conn.pragma_query_value(None, "page_count", |row| row.get::<_, u32>(0))
        .map(u64::from)
        .map_err(sql_error)
}

pub(super) struct Database {
    pub(super) conn: Connection,
    pub(super) files: Files,
}

pub(super) struct Files {
    pub(super) dir: PrivateDirectory,
    pub(super) data: File,
    pub(super) wal: File,
    pub(super) name: String,
}

impl Files {
    pub(super) fn existing(dir: PrivateDirectory, name: String) -> Result<Self> {
        let data = optional(&dir, &name)?.ok_or(LocalStoreError::OutcomeUnknown)?;
        let wal = optional(&dir, &format!("{name}-wal"))?.ok_or(LocalStoreError::OutcomeUnknown)?;
        let files = Self {
            dir,
            data,
            wal,
            name,
        };
        files.check()?;
        Ok(files)
    }

    pub(super) fn isolated(dir: PrivateDirectory, data: File, wal: File) -> Self {
        Self {
            dir,
            data,
            wal,
            name: COPY.to_owned(),
        }
    }

    pub(super) fn check(&self) -> Result<()> {
        self.dir
            .recheck_file(&self.name, &self.data)
            .map_err(io_error)?;
        self.dir
            .recheck_file(&format!("{}-wal", self.name), &self.wal)
            .map_err(io_error)?;
        Self::check_sidecars(&self.dir, &self.name)
    }

    fn check_sidecars(dir: &PrivateDirectory, name: &str) -> Result<()> {
        // The only rollback journal is the initial WAL transition, before
        // selection. EXCLUSIVE mode never uses a shared WAL index.
        for suffix in ["-journal", "-shm"] {
            if optional(dir, &format!("{name}{suffix}"))?.is_some() {
                return Err(LocalStoreError::OutcomeUnknown);
            }
        }
        Ok(())
    }

    pub(super) fn lengths(&self) -> Result<(u64, u64)> {
        Ok((
            self.data.metadata().map_err(io_error)?.len(),
            self.wal.metadata().map_err(io_error)?.len(),
        ))
    }
}

impl Database {
    fn connect(
        dir: &PrivateDirectory,
        name: &str,
        data: &File,
        create: bool,
    ) -> Result<Connection> {
        let path = dir.sqlite_path(name, data).map_err(io_error)?;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let conn = Connection::open_with_flags(path, flags).map_err(sql_error)?;
        dir.recheck_file(name, data).map_err(io_error)?;
        configure(&conn, create)?;
        Ok(conn)
    }

    pub(super) fn create(
        dir: PrivateDirectory,
        name: String,
        reserved: u64,
        populate: impl FnOnce(&Connection) -> Result<Arc<[u8]>>,
    ) -> Result<(Self, Arc<[u8]>)> {
        Files::check_sidecars(&dir, &name)?;
        let wal_name = format!("{name}-wal");
        if optional(&dir, &wal_name)?.is_some() {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        let data = dir.create_file(&name).map_err(io_error)?;
        sync(&data)?;
        sync_dir(&dir)?;
        let mut conn = Self::connect(&dir, &name, &data, true)?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        tx.execute(SCHEMA, []).map_err(sql_error)?;
        let root = populate(&tx)?;
        tx.execute("INSERT INTO kv VALUES(x'',?1)", [root.as_ref()])
            .map_err(sql_error)?;
        // Dirty pages cannot spill before commit.
        if page_count(&tx)? > reserved {
            return Err(full(PAGE_SIZE));
        }
        // The native Unix VFS inherits the checked 0600 mode for the
        // initial journal and WAL. Persist the transition and both names.
        let wal = dir.open_file(&wal_name).map_err(io_error)?;
        let files = Files {
            dir,
            data,
            wal,
            name,
        };
        files.check()?;
        sync(&files.data)?;
        sync_dir(&files.dir)?;
        tx.commit().map_err(|_| LocalStoreError::OutcomeUnknown)?;
        Ok((Self { conn, files }, root))
    }

    pub(super) fn open(files: Files) -> Result<Self> {
        files.check()?;
        let conn = Self::connect(&files.dir, &files.name, &files.data, false)?;
        files.check()?;
        let valid: bool = conn
            .query_row(
                "SELECT count(*) = 1 AND count(*) FILTER (WHERE sql = ?1) = 1 FROM sqlite_schema",
                [SCHEMA],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        if !valid
            || conn
                .query_row("PRAGMA quick_check(1)", [], |row| row.get::<_, String>(0))
                .map_err(sql_error)?
                != "ok"
        {
            return Err(corrupt());
        }
        Ok(Self { conn, files })
    }

    pub(super) fn check(&self) -> Result<()> {
        self.files.check()?;
        verify_settings(&self.conn)
    }

    pub(super) fn close(self) -> Result<()> {
        self.conn
            .close()
            .map_err(|_| LocalStoreError::OutcomeUnknown)
    }

    fn checkpoint(&self, sql: &str) -> Result<()> {
        let (busy, log, done): (i64, i64, i64) = self
            .conn
            .query_row(sql, [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .map_err(|_| LocalStoreError::OutcomeUnknown)?;
        if busy != 0 || log < 0 || log != done {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Ok(())
    }

    /// Require a stable main image before recycling even a fully backfilled
    /// WAL. The explicit device barriers must succeed, including on recovery.
    pub(super) fn barrier(&self, pages: u64) -> Result<()> {
        self.check()?;
        cut!(BeforeWalSync);
        sync(&self.files.wal)?;
        cut!(AfterWalSync);
        sync_dir(&self.files.dir)?;
        cut!(BeforeCheckpoint);
        self.checkpoint("PRAGMA wal_checkpoint(FULL)")?;
        cut!(AfterCheckpoint);
        sync(&self.files.data)?;
        cut!(AfterDataSync);
        self.checkpoint("PRAGMA wal_checkpoint(TRUNCATE)")?;
        cut!(AfterTruncate);
        sync(&self.files.wal)?;
        sync_dir(&self.files.dir)?;
        self.check()?;
        if self.files.lengths()? != (pages * PAGE_SIZE, 0) {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Ok(())
    }
}

pub(super) fn read(conn: &Connection, key: &[u8]) -> Result<Option<Arc<[u8]>>> {
    conn.query_row("SELECT v FROM kv WHERE k=?1", [key], |row| {
        let bytes = row.get_ref(0)?.as_blob()?;
        #[cfg(feature = "parity-harness")]
        super::cuts::report(|| super::cuts::Event::SqlRead(bytes.len()));
        Ok(Arc::from(bytes))
    })
    .optional()
    .map_err(sql_error)
}
