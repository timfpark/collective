//! A sealed directory authenticates the limits, usage and one proof per
//! blinded row. A revision identifies a flush, not a row count. Unchanged
//! pages retain their original revision and ciphertext.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::{Cid, ObjectBounds};
pub(super) use collective_storage::protection::TemporaryValue as Value;
use collective_storage::{
    CapacityBudget, CheckpointId, LookupToken, ProtectionError, RecordContext, RecordKey,
    RecordPurpose, SealedInventory, StoreProtection, StoreRecord, len_to_u64, metadata_entry_bytes,
    pin_record_bytes,
};
use rusqlite::Connection;
use zeroize::{Zeroize, Zeroizing};

use super::capacity::{Limits, full};
use super::database::{read, sql_error};
use super::{AccountLock, BackupSnapshot, check_cid, corrupt, take, verify_object};
use crate::Result;
use crate::protection::PROOF_LEN;
use crate::record::{FRAME_OVERHEAD, kind, purpose};

const CONTROL: &[u8] = b"inventory-2";
const HEADER_LEN: usize = 4 * 8;
const ENTRY_LEN: usize = 32 + 1 + 8 + PROOF_LEN;
const INDEX_LIMIT: usize = 4 * 1024 * 1024;

fn control() -> RecordKey {
    RecordKey::Control(CONTROL.into())
}

fn directory_len(count: usize) -> Result<usize> {
    let bytes = count
        .checked_mul(ENTRY_LEN)
        .and_then(|n| n.checked_add(HEADER_LEN))
        .ok_or_else(|| full(u64::MAX))?;
    CapacityBudget::new(INDEX_LIMIT as u64).check_total(len_to_u64(bytes)?)?;
    Ok(bytes)
}

pub(super) fn root_len(count: usize) -> Result<usize> {
    Ok(8 + PROOF_LEN + FRAME_OVERHEAD + CONTROL.len() + directory_len(count)?)
}

pub(super) fn charge(key: &RecordKey, value: &[u8]) -> Result<u64> {
    match key {
        RecordKey::Object(_) => len_to_u64(value.len()),
        RecordKey::Metadata(ns, name) => {
            let bytes = metadata_entry_bytes(ns, name, value)?;
            CapacityBudget::new(ObjectBounds::PUBLIC_V1.max_raw_object_bytes as u64)
                .check_total(bytes)?;
            Ok(bytes)
        }
        RecordKey::Pin(cid) if value.is_empty() => Ok(pin_record_bytes(cid)),
        _ => Err(corrupt()),
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Charges {
    pub objects: u64,
    pub metadata: u64,
}

impl Charges {
    pub(super) fn replace(
        self,
        budget: CapacityBudget,
        key: &RecordKey,
        old: u64,
        new: u64,
    ) -> Result<Self> {
        let total = budget.check_addition(self.objects, self.metadata)?;
        let next = budget.check_replacement(total, old, new)?;
        if matches!(key, RecordKey::Object(_)) {
            Ok(Self {
                objects: next.checked_sub(self.metadata).ok_or_else(corrupt)?,
                ..self
            })
        } else {
            Ok(Self {
                metadata: next.checked_sub(self.objects).ok_or_else(corrupt)?,
                ..self
            })
        }
    }
}

pub(super) struct Page {
    pub key: RecordKey,
    pub bytes: u64,
    revision: u64,
    proof: [u8; PROOF_LEN],
}

impl Drop for Page {
    fn drop(&mut self) {
        if let RecordKey::Metadata(_, name) = &mut self.key {
            name.zeroize();
        }
    }
}

impl Page {
    pub(super) fn seal(
        lease: &dyn StoreProtection,
        token: LookupToken,
        revision: u64,
        record: StoreRecord,
        bytes: u64,
    ) -> Result<(Arc<Self>, Arc<[u8]>)> {
        let ctx = context(lease, token, revision, record.key.purpose());
        let row = lease.seal(ctx, &record);
        drop(Value(record.value));
        let mut page = Self {
            bytes,
            key: record.key,
            revision,
            proof: [0; PROOF_LEN],
        };
        let row = row?;
        let inventory = SealedInventory::from([(token, row.clone())]);
        let proof = lease.seal_checkpoint(ctx.checkpoint, &inventory)?;
        page.proof = proof.as_ref().try_into().map_err(|_| corrupt())?;
        Ok((Arc::new(page), row))
    }

    fn open(
        lease: &dyn StoreProtection,
        ctx: RecordContext,
        proof: [u8; PROOF_LEN],
        row: Arc<[u8]>,
    ) -> Result<(Self, Value)> {
        let inventory = SealedInventory::from([(ctx.token, row.clone())]);
        lease.verify_checkpoint(ctx.checkpoint, &inventory, &proof)?;
        let record = lease.open(ctx, &row)?;
        let value = Value(record.value);
        match &record.key {
            RecordKey::Object(cid) => verify_object(cid, &value.0)?,
            RecordKey::Pin(cid) => check_cid(cid)?,
            RecordKey::Metadata(..) => {}
            RecordKey::Control(_) => return Err(corrupt()),
        }
        let page = Self {
            bytes: charge(&record.key, &value.0).map_err(|_| corrupt())?,
            key: record.key,
            revision: ctx.checkpoint.revision,
            proof,
        };
        Ok((page, value))
    }

    pub(super) fn verify(
        &self,
        lease: &dyn StoreProtection,
        token: LookupToken,
        row: Arc<[u8]>,
    ) -> Result<()> {
        let id = CheckpointId {
            identity: lease.identity(),
            revision: self.revision,
        };
        lease.verify_checkpoint(id, &SealedInventory::from([(token, row)]), &self.proof)
    }
}

fn context(
    lease: &dyn StoreProtection,
    token: LookupToken,
    revision: u64,
    purpose: RecordPurpose,
) -> RecordContext {
    RecordContext {
        checkpoint: CheckpointId {
            identity: lease.identity(),
            revision,
        },
        token,
        purpose,
    }
}

#[derive(Clone)]
pub(super) struct Index {
    pub limits: Limits,
    pub revision: u64,
    pub pending_restore: Option<BackupSnapshot>,
    pub charges: Charges,
    pub pages: BTreeMap<LookupToken, Arc<Page>>,
}

impl Index {
    pub(super) fn empty(limits: Limits) -> Self {
        Self {
            limits,
            revision: 0,
            pending_restore: None,
            charges: Charges::default(),
            pages: BTreeMap::new(),
        }
    }

    pub(super) fn seal(&self, lease: &dyn StoreProtection) -> Result<Arc<[u8]>> {
        let key = control();
        let token = lease.lookup_token(&key)?;
        let ctx = context(lease, token, self.revision, key.purpose());
        let extra = self
            .pending_restore
            .map_or(0, |_| BackupSnapshot::MARKER_LEN);
        let mut entries =
            Zeroizing::new(Vec::with_capacity(directory_len(self.pages.len())? + extra));
        for n in [
            self.limits.logical.budget_bytes(),
            self.limits.disk.budget_bytes(),
            self.charges.objects,
            self.charges.metadata,
        ] {
            entries.extend(n.to_be_bytes());
        }
        if let Some(snapshot) = self.pending_restore {
            snapshot.encode_marker(&mut entries);
        }
        for (token, page) in &self.pages {
            entries.extend(token.0);
            entries.push(kind(page.key.purpose()));
            entries.extend(page.revision.to_be_bytes());
            entries.extend(page.proof);
        }
        let directory = Value(entries.as_slice().into());
        let sealed = lease.seal(
            ctx,
            &StoreRecord {
                key,
                value: directory.0.clone(),
            },
        )?;
        let inventory = SealedInventory::from([(ctx.token, sealed.clone())]);
        let proof = lease.seal_checkpoint(ctx.checkpoint, &inventory)?;
        let mut root = Vec::with_capacity(root_len(self.pages.len())? + extra);
        root.extend(self.revision.to_be_bytes());
        root.extend_from_slice(&proof);
        root.extend_from_slice(&sealed);
        #[cfg(feature = "parity-harness")]
        {
            super::cuts::sealed(&sealed);
            super::cuts::sealed(&root);
        }
        Ok(root.into())
    }

    pub(super) fn open(
        conn: &Connection,
        lease: &dyn StoreProtection,
        mut root: &[u8],
        owner: &AccountLock,
    ) -> Result<Self> {
        #[cfg(feature = "parity-harness")]
        let mut reads = super::cuts::InventoryReads::start();
        let revision = u64::from_be_bytes(take(&mut root)?);
        let proof: [u8; PROOF_LEN] = take(&mut root)?;
        let key = control();
        let ctx = context(lease, lease.lookup_token(&key)?, revision, key.purpose());
        let inventory = SealedInventory::from([(ctx.token, Arc::from(root))]);
        lease.verify_checkpoint(ctx.checkpoint, &inventory, &proof)?;
        let record = lease.open(ctx, root)?;
        let directory = Value(record.value);
        if record.key != key || directory.0.len() > INDEX_LIMIT + BackupSnapshot::MARKER_LEN {
            return Err(corrupt());
        }
        let mut entries = directory.0.as_ref();
        let mut number = || take(&mut entries).map(u64::from_be_bytes);
        let limits = Limits::new(number()?, number()?);
        let expected = Charges {
            objects: number()?,
            metadata: number()?,
        };
        let mut index = Self::empty(limits);
        index.revision = revision;
        // Previously written directories have exactly N fixed-size entries.
        // A restore adds a distinct authenticated prefix, never a metadata
        // name that ordinary puts or deletes could change.
        const { assert!(BackupSnapshot::MARKER_LEN < ENTRY_LEN) };
        match entries.len() % ENTRY_LEN {
            0 => {}
            BackupSnapshot::MARKER_LEN => {
                index.pending_restore = Some(BackupSnapshot::decode_marker(&mut entries)?);
            }
            _ => return Err(corrupt()),
        }
        directory_len(entries.len() / ENTRY_LEN).map_err(|_| corrupt())?;
        while !entries.is_empty() {
            owner.check()?;
            let token = LookupToken(take(&mut entries)?);
            let purpose = purpose(take::<1>(&mut entries)?[0])?;
            let sealed_at = u64::from_be_bytes(take(&mut entries)?);
            let proof = take(&mut entries)?;
            if token == ctx.token
                || index
                    .pages
                    .last_key_value()
                    .is_some_and(|(&prev, _)| prev >= token)
                || !(1..=revision).contains(&sealed_at)
            {
                return Err(corrupt());
            }
            let row = read(conn, &token.0)?.ok_or_else(corrupt)?;
            #[cfg(feature = "parity-harness")]
            reads.record(purpose, row.len());
            let ctx = context(lease, token, sealed_at, purpose);
            let (page, _) = Page::open(lease, ctx, proof, row)?;
            index.charges = index
                .charges
                .replace(limits.logical, &page.key, 0, page.bytes)
                .map_err(|_| corrupt())?;
            index.pages.insert(token, Arc::new(page));
        }
        if index.charges != expected {
            return Err(corrupt());
        }
        index.check_count(conn)?;
        #[cfg(feature = "parity-harness")]
        reads.finish();
        Ok(index)
    }

    pub(super) fn check_count(&self, conn: &Connection) -> Result<()> {
        let count: i64 = conn
            .query_row("SELECT count(*) FROM kv", [], |row| row.get(0))
            .map_err(sql_error)?;
        if usize::try_from(count).ok() != Some(self.pages.len() + 1) {
            return Err(corrupt());
        }
        Ok(())
    }

    /// Check all bindings for inventory-wide decisions, without opening
    /// unchanged plaintext again. The owner checks the root separately.
    pub(super) fn verify_rows(
        &self,
        conn: &Connection,
        lease: &dyn StoreProtection,
        owner: &AccountLock,
    ) -> Result<()> {
        #[cfg(feature = "parity-harness")]
        let mut reads = super::cuts::InventoryReads::start();
        for (&token, page) in &self.pages {
            owner.check()?;
            let sealed = read(conn, &token.0)?.ok_or_else(corrupt)?;
            #[cfg(feature = "parity-harness")]
            reads.record(page.key.purpose(), sealed.len());
            page.verify(lease, token, sealed)?;
        }
        #[cfg(feature = "parity-harness")]
        reads.finish();
        Ok(())
    }

    pub(super) fn value(
        &self,
        lease: &dyn StoreProtection,
        token: LookupToken,
        key: &RecordKey,
        sealed: Option<Arc<[u8]>>,
    ) -> Result<Option<Value>> {
        let (page, sealed) = match (self.pages.get(&token), sealed) {
            (None, None) => return Ok(None),
            (Some(page), Some(row)) => (page, row),
            _ => return Err(corrupt()),
        };
        if page.key != *key {
            return Err(ProtectionError::LookupCollision.into());
        }
        let ctx = context(lease, token, page.revision, key.purpose());
        let (opened, value) = Page::open(lease, ctx, page.proof, sealed)?;
        if opened.key != *key {
            return Err(ProtectionError::LookupCollision.into());
        }
        Ok(Some(value))
    }

    pub(super) fn pins(&self) -> BTreeSet<Cid> {
        self.pages
            .values()
            .filter_map(|page| match &page.key {
                RecordKey::Pin(cid) => Some(cid.clone()),
                _ => None,
            })
            .collect()
    }

    pub(super) fn pinned_bytes(&self, pins: &BTreeSet<Cid>) -> Result<u64> {
        let mut total = 0_u64;
        for page in self.pages.values() {
            if let RecordKey::Object(cid) = &page.key
                && pins.contains(cid)
            {
                total = total.checked_add(page.bytes).ok_or_else(corrupt)?;
            }
        }
        Ok(total)
    }
}

pub(super) fn token(lease: &dyn StoreProtection, key: &RecordKey) -> Result<LookupToken> {
    let token = lease.lookup_token(key)?;
    if token == lease.lookup_token(&control())? {
        return Err(ProtectionError::LookupCollision.into());
    }
    Ok(token)
}
