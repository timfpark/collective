//! Post-close evidence only. Take the account lock and authenticate the
//! selector with a disposable item before touching an engine file. Do not
//! expose a connection, arbitrary SQL or a writer for caller-supplied bytes.

use std::collections::BTreeMap;

use collective_storage::{RecordKey, StoreIdentity, StoreProtection};
use sha2::{Digest, Sha256};

use super::DisposableProvider;
use crate::objects::database::{Database, Files, page_count, read, sql_error};
use crate::objects::{Head, Index, STORE, corrupt, io_error, lock};
use crate::{PrivateDirectory, Result};

pub fn engine_version() -> &'static str {
    rusqlite::version()
}

pub enum Row {
    Index,
    Named(RecordKey),
}

pub enum Damage<'a> {
    Flip,
    Truncate,
    Omit,
    Swap(&'a RecordKey),
    Replay(&'a Snapshot),
}

/// An authentic previous sealing is needed to test replay, not just a
/// second copy of a still-current immutable row.
pub struct Snapshot {
    identity: StoreIdentity,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl Snapshot {
    pub fn tokens(&self) -> impl Iterator<Item = &[u8]> {
        self.rows
            .keys()
            .filter(|k| !k.is_empty())
            .map(Vec::as_slice)
    }

    pub fn ciphertext_hashes(&self) -> impl Iterator<Item = [u8; 32]> {
        self.rows.values().map(|v| Sha256::digest(v).into())
    }
}

impl DisposableProvider {
    fn offline<T>(
        &self,
        account: &PrivateDirectory,
        work: impl FnOnce(Database, &dyn StoreProtection) -> Result<T>,
    ) -> Result<T> {
        let owner = lock(account)?;
        let dir = account.open_dir(STORE).map_err(io_error)?;
        let (head, lease) = Head::open(&dir, self)?;
        let files = Files::existing(dir, head.layout.active.name())?;
        if head.decision.pending() || files.lengths()?.1 != 0 {
            return Err(corrupt());
        }
        let db = Database::open(files)?;
        let root = read(&db.conn, &[])?.ok_or_else(corrupt)?;
        let index = Index::open(&db.conn, lease.as_ref(), &root, &owner)?;
        head.decision
            .select(index.revision, &root, page_count(&db.conn)?)?;
        work(db, lease.as_ref())
    }

    pub fn snapshot(&self, account: &PrivateDirectory) -> Result<Snapshot> {
        self.offline(account, |db, lease| {
            let mut query = db.conn.prepare("SELECT k, v FROM kv").map_err(sql_error)?;
            let rows = query
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .map_err(sql_error)?
                .collect::<Result<_, _>>()
                .map_err(sql_error)?;
            Ok(Snapshot {
                identity: lease.identity(),
                rows,
            })
        })
    }

    /// Alter exactly the selected row(s), bypassing the normal writer. Do
    /// not repair the authenticated bindings or leave a WAL that would
    /// independently cause even an intact image to be rejected.
    pub fn damage(&self, account: &PrivateDirectory, row: &Row, damage: Damage<'_>) -> Result<()> {
        self.offline(account, |mut db, lease| {
            let key = match row {
                Row::Index => Vec::new(),
                Row::Named(key) => lease.lookup_token(key)?.0.to_vec(),
            };
            let tx = db.conn.transaction().map_err(sql_error)?;
            let current = read(&tx, &key)?.ok_or_else(corrupt)?;
            let replace = |token: &[u8], value: &[u8]| {
                if tx
                    .execute("UPDATE kv SET v=?2 WHERE k=?1", (token, value))
                    .map_err(sql_error)?
                    != 1
                {
                    return Err(corrupt());
                }
                Ok(())
            };
            match damage {
                Damage::Flip => {
                    let mut bytes = current.to_vec();
                    *bytes.last_mut().ok_or_else(corrupt)? ^= 1;
                    replace(&key, &bytes)?;
                }
                Damage::Truncate => replace(&key, current.split_last().ok_or_else(corrupt)?.1)?,
                Damage::Omit => {
                    if tx
                        .execute("DELETE FROM kv WHERE k=?1", [&key])
                        .map_err(sql_error)?
                        != 1
                    {
                        return Err(corrupt());
                    }
                }
                Damage::Swap(other) => {
                    let peer = lease.lookup_token(other)?;
                    let second = read(&tx, &peer.0)?.ok_or_else(corrupt)?;
                    if second == current {
                        return Err(corrupt());
                    }
                    replace(&key, &second)?;
                    replace(&peer.0, &current)?;
                }
                Damage::Replay(prior) => {
                    let previous = prior.rows.get(&key).ok_or_else(corrupt)?;
                    if prior.identity != lease.identity() || previous.as_slice() == current.as_ref()
                    {
                        return Err(corrupt());
                    }
                    replace(&key, previous)?;
                }
            }
            tx.commit().map_err(sql_error)?;
            db.barrier(page_count(&db.conn)?)?;
            db.close()
        })
    }
}
