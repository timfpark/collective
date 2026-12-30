//! One native SQLite connection under the account lock. Only opaque tokens,
//! sealed rows and the checkpoint (empty key) cross this boundary.

use std::fs::File;
use std::io::ErrorKind;
use std::sync::Arc;

use collective_object::ObjectBounds;
use collective_storage::LocalStoreError;
use rusqlite::config::DbConfig;
use rusqlite::limits::Limit;
use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior};

use super::capacity::{PAGE_SIZE, full};
use super::{corrupt, io_error};
use crate::{PrivateDirectory, Result};

pub(super) const DATA: &str = "data";
pub(super) const WAL: &str = "data-wal";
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
    data: File,
    wal: File,
}

fn require_absent(dir: &PrivateDirectory, name: &str) -> Result<()> {
    match dir.open_file(name) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io_error(e)),
        Ok(_) => Err(LocalStoreError::OutcomeUnknown),
    }
}

impl Files {
    pub(super) fn check(&self, conn: &Connection) -> Result<()> {
        if let Err(error) = self.check_paths() {
            // Closing the last connection normally checkpoints and unlinks
            // the WAL by name. Never do that through a substituted path.
            conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
                .map_err(sql_error)?;
            return Err(error);
        }
        Ok(())
    }

    fn check_paths(&self) -> Result<()> {
        self.dir.recheck_file(DATA, &self.data).map_err(io_error)?;
        self.dir.recheck_file(WAL, &self.wal).map_err(io_error)?;
        require_absent(&self.dir, "data-journal")?;
        require_absent(&self.dir, "data-shm")
    }
}

impl Database {
    pub(super) fn open(dir: PrivateDirectory, initial: Option<&[u8]>) -> Result<Self> {
        // Until interrupted-write recovery exists, never let SQLite replay
        // or discard a sidecar in the original store.
        for name in [WAL, "data-journal", "data-shm"] {
            require_absent(&dir, name)?;
        }
        let data = if initial.is_some() {
            dir.create_file(DATA)
        } else {
            dir.open_file(DATA)
        }
        .map_err(io_error)?;
        let path = dir.sqlite_path(DATA, &data).map_err(io_error)?;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let mut conn = Connection::open_with_flags(path, flags).map_err(sql_error)?;
        dir.recheck_file(DATA, &data).map_err(io_error)?;
        configure(&conn, initial.is_some())?;
        if let Some(root) = initial {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error)?;
            tx.execute(SCHEMA, []).map_err(sql_error)?;
            tx.execute("INSERT INTO kv VALUES(x'',?1)", [root])
                .map_err(sql_error)?;
            tx.commit().map_err(|_| LocalStoreError::OutcomeUnknown)?;
        }
        let valid: bool = conn
            .query_row(
                "SELECT count(*) = 1 AND count(*) FILTER (WHERE sql = ?1) = 1 FROM sqlite_schema",
                [SCHEMA],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        if !valid {
            return Err(corrupt());
        }
        // The Unix VFS inherits the checked 0600 mode of data for the
        // initial rollback journal and WAL, in the ACL-free 0700 directory.
        let wal = dir.open_file(WAL).map_err(io_error)?;
        let files = Files { dir, data, wal };
        files.check(&conn)?;
        Ok(Self { conn, files })
    }

    pub(super) fn check(&self) -> Result<()> {
        self.files.check(&self.conn)?;
        verify_settings(&self.conn)
    }
}

pub(super) fn read(conn: &Connection, key: &[u8]) -> Result<Option<Arc<[u8]>>> {
    conn.query_row("SELECT v FROM kv WHERE k=?1", [key], |row| {
        Ok(Arc::from(row.get_ref(0)?.as_blob()?))
    })
    .optional()
    .map_err(sql_error)
}
