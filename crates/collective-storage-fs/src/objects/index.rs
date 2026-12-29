//! Each immutable row is one checkpoint page. The root authenticates a
//! sealed directory of (token, sealing revision, page proof) in token order.
//! Retain the checked directory, not a second copy of every object.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_object::Cid;
use collective_storage::{
    CapacityBudget, CheckpointId, LookupToken, ProtectionError, RecordContext, RecordKey,
    SealedInventory, StoreProtection, StoreRecord,
};
use rusqlite::Connection;
use rusqlite::types::ValueRef;

use super::database::{read, sql_error};
use super::{corrupt, take, verify_object};
use crate::Result;
use crate::protection::PROOF_LEN;

const ENTRY_LEN: usize = 32 + 8 + PROOF_LEN;
// Bound the flat directory independently of the future account space budget.
const INDEX_LIMIT: usize = 4 * 1024 * 1024;

struct Page {
    revision: u64,
    proof: [u8; PROOF_LEN],
}

#[derive(Default)]
pub(super) struct Index(BTreeMap<LookupToken, Page>);

fn context(lease: &dyn StoreProtection, revision: u64, key: &RecordKey) -> Result<RecordContext> {
    Ok(RecordContext {
        checkpoint: CheckpointId {
            identity: lease.identity(),
            revision,
        },
        token: lease.lookup_token(key)?,
        purpose: key.purpose(),
    })
}

fn control() -> RecordKey {
    RecordKey::Control(b"inventory".as_slice().into())
}

impl Index {
    // In this append-only layer, each insertion advances the revision once.
    pub(super) fn seal(&self, lease: &dyn StoreProtection) -> Result<Arc<[u8]>> {
        let key = control();
        let ctx = context(lease, self.0.len() as u64, &key)?;
        let mut entries = Vec::with_capacity(self.0.len() * ENTRY_LEN);
        for (token, page) in &self.0 {
            entries.extend(token.0);
            entries.extend(page.revision.to_be_bytes());
            entries.extend(page.proof);
        }
        let sealed = lease.seal(
            ctx,
            &StoreRecord {
                key,
                value: entries.into(),
            },
        )?;
        let inventory = SealedInventory::from([(ctx.token, sealed.clone())]);
        let proof = lease.seal_checkpoint(ctx.checkpoint, &inventory)?;
        let mut root = Vec::with_capacity(8 + PROOF_LEN + sealed.len());
        root.extend(ctx.checkpoint.revision.to_be_bytes());
        root.extend_from_slice(&proof);
        root.extend_from_slice(&sealed);
        Ok(root.into())
    }

    pub(super) fn open(lease: &dyn StoreProtection, mut root: &[u8]) -> Result<Self> {
        let revision = u64::from_be_bytes(take(&mut root)?);
        let proof: [u8; PROOF_LEN] = take(&mut root)?;
        let key = control();
        let ctx = context(lease, revision, &key)?;
        let inventory = SealedInventory::from([(ctx.token, Arc::from(root))]);
        lease.verify_checkpoint(ctx.checkpoint, &inventory, &proof)?;
        let record = lease.open(ctx, root)?;
        if record.key != key
            || record.value.len() > INDEX_LIMIT
            || !record.value.len().is_multiple_of(ENTRY_LEN)
            || (record.value.len() / ENTRY_LEN) as u64 != revision
        {
            return Err(corrupt());
        }
        let mut entries = record.value.as_ref();
        let mut pages = BTreeMap::new();
        while !entries.is_empty() {
            let token = LookupToken(take(&mut entries)?);
            let page = Page {
                revision: u64::from_be_bytes(take(&mut entries)?),
                proof: take(&mut entries)?,
            };
            if token == ctx.token
                || pages
                    .last_key_value()
                    .is_some_and(|(&prev, _)| prev >= token)
                || !(1..=revision).contains(&page.revision)
            {
                return Err(corrupt());
            }
            pages.insert(token, page);
        }
        Ok(Self(pages))
    }

    pub(super) fn check_membership(
        &self,
        conn: &Connection,
        lease: &dyn StoreProtection,
    ) -> Result<()> {
        let mut stmt = conn
            .prepare("SELECT k FROM kv ORDER BY k")
            .map_err(sql_error)?;
        let mut rows = stmt.query([]).map_err(sql_error)?;
        let keys =
            std::iter::once([].as_slice()).chain(self.0.keys().map(|token| token.0.as_slice()));
        for (n, key) in keys.enumerate() {
            if n.is_multiple_of(256) {
                lease.recheck()?;
            }
            let row = rows.next().map_err(sql_error)?.ok_or_else(corrupt)?;
            if row.get_ref(0).map_err(sql_error)? != ValueRef::Blob(key) {
                return Err(corrupt());
            }
        }
        if rows.next().map_err(sql_error)?.is_some() {
            return Err(corrupt());
        }
        Ok(())
    }

    pub(super) fn get(
        &self,
        conn: &Connection,
        lease: &dyn StoreProtection,
        cid: &Cid,
    ) -> Result<Option<Arc<[u8]>>> {
        let key = RecordKey::Object(cid.clone());
        let token = lease.lookup_token(&key)?;
        let (page, sealed) = match (self.0.get(&token), read(conn, &token.0)?) {
            (None, None) => return Ok(None),
            (Some(page), Some(row)) => (page, row),
            _ => return Err(corrupt()),
        };
        let ctx = RecordContext {
            checkpoint: CheckpointId {
                identity: lease.identity(),
                revision: page.revision,
            },
            token,
            purpose: key.purpose(),
        };
        let inventory = SealedInventory::from([(token, sealed.clone())]);
        lease.verify_checkpoint(ctx.checkpoint, &inventory, &page.proof)?;
        let record = lease.open(ctx, &sealed)?;
        if record.key != key {
            return Err(ProtectionError::LookupCollision.into());
        }
        verify_object(cid, &record.value)?;
        Ok(Some(record.value))
    }

    pub(super) fn insert(
        &mut self,
        lease: &dyn StoreProtection,
        record: StoreRecord,
    ) -> Result<(LookupToken, Arc<[u8]>)> {
        CapacityBudget::new(INDEX_LIMIT as u64)
            .check_addition((self.0.len() * ENTRY_LEN) as u64, ENTRY_LEN as u64)?;
        let revision = self.0.len() as u64 + 1;
        let ctx = context(lease, revision, &record.key)?;
        if self.0.contains_key(&ctx.token) || ctx.token == lease.lookup_token(&control())? {
            return Err(ProtectionError::LookupCollision.into());
        }
        let row = lease.seal(ctx, &record)?;
        let inventory = SealedInventory::from([(ctx.token, row.clone())]);
        let proof = lease.seal_checkpoint(ctx.checkpoint, &inventory)?;
        let proof = proof.as_ref().try_into().map_err(|_| corrupt())?;
        self.0.insert(ctx.token, Page { revision, proof });
        Ok((ctx.token, row))
    }
}
