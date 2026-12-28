//! Checkpoints authenticate a streaming digest of the complete sealed
//! inventory. No object digest, token list or account metadata in the clear.

use std::collections::btree_map::Entry;
use std::sync::Arc;

use collective_storage::{
    CheckpointId, LocalStoreError, LookupToken, ProtectionError, RecordContext, RecordKey,
    RecordPurpose, SealedInventory, StoreIdentity, StoreProtection, StoreRecord,
};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use crate::keys::{Keys, OVERHEAD, corrupt};
use crate::record::{self, Opened};
use crate::{Result, SodiumProtection};

// Bound work between provider reads, including scans of tiny or empty rows.
struct ScanBudget {
    bytes_left: usize,
    rows_left: usize,
}

impl ScanBudget {
    const FULL: Self = Self {
        bytes_left: 1024 * 1024,
        rows_left: 256,
    };

    fn charge(&mut self, protection: &SodiumProtection, keys: &Keys, bytes: usize) -> Result<()> {
        // Hashing can stop at the byte boundary; opening a row is indivisible.
        self.bytes_left = self.bytes_left.saturating_sub(bytes);
        self.rows_left -= 1;
        if self.bytes_left == 0 || self.rows_left == 0 {
            protection.check_access(keys)?;
            *self = Self::FULL;
        }
        Ok(())
    }
}

impl SodiumProtection {
    fn checkpoint_ad(&self, id: CheckpointId) -> Result<Vec<u8>> {
        if self.identity != id.identity {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        let mut ad = record::associated_data(id.identity, record::CHECKPOINT);
        ad.extend(id.revision.to_be_bytes());
        Ok(ad)
    }

    fn digest(&self, keys: &Keys, rows: &SealedInventory) -> Result<Zeroizing<[u8; 32]>> {
        let mut hash = Sha256::new();
        let mut budget = ScanBudget::FULL;
        hash.update((rows.len() as u64).to_be_bytes());
        for (token, sealed) in rows {
            hash.update(token.0);
            hash.update((sealed.len() as u64).to_be_bytes());
            let mut bytes = sealed.as_ref();
            loop {
                let (chunk, rest) = bytes.split_at(bytes.len().min(budget.bytes_left));
                hash.update(chunk);
                budget.charge(self, keys, chunk.len())?;
                if rest.is_empty() {
                    break;
                }
                bytes = rest;
            }
        }
        let mut digest = Zeroizing::new([0; 32]);
        hash.finalize_into((&mut *digest).into());
        Ok(digest)
    }

    /// Insert into a new staging inventory. Reject even repeated names rather
    /// than let a map insertion silently discard a prior binding.
    pub fn insert_new(
        &self,
        checkpoint: CheckpointId,
        rows: &mut SealedInventory,
        record: &StoreRecord,
    ) -> Result<LookupToken> {
        let token = self.lookup_token(&record.key)?;
        let Entry::Vacant(slot) = rows.entry(token) else {
            return Err(ProtectionError::LookupCollision.into());
        };
        let context = RecordContext {
            checkpoint,
            purpose: record.key.purpose(),
            token,
        };
        slot.insert(self.seal(context, record)?);
        Ok(token)
    }

    /// Authenticate once, then pin the exact checked bytes by borrowing the
    /// inventory immutably. Check for duplicate tokens when loading engine
    /// rows, before converting them to a map.
    pub fn verify_inventory<'a>(
        &'a self,
        id: CheckpointId,
        rows: &'a SealedInventory,
        proof: &[u8],
    ) -> Result<VerifiedInventory<'a>> {
        self.verify_checkpoint(id, rows, proof)?;
        Ok(VerifiedInventory {
            protection: self,
            id,
            rows,
        })
    }
}

impl StoreProtection for SodiumProtection {
    fn identity(&self) -> StoreIdentity {
        self.identity
    }

    fn recheck(&self) -> Result<()> {
        self.with_keys(|_| Ok(()))
    }

    fn lookup_token(&self, key: &RecordKey) -> Result<LookupToken> {
        self.with_keys(|keys| record::token(keys, key))
    }

    fn seal(&self, context: RecordContext, record: &StoreRecord) -> Result<Arc<[u8]>> {
        self.with_keys(|keys| {
            if context.checkpoint.identity != self.identity {
                return Err(ProtectionError::CannotVerifyStore.into());
            }
            record::seal(keys, context, record)
        })
    }

    fn open(&self, expected: RecordContext, sealed: &[u8]) -> Result<StoreRecord> {
        self.with_keys(|keys| {
            if expected.checkpoint.identity != self.identity {
                return Err(corrupt());
            }
            Opened::open(keys, expected, sealed)
        })?
        .into_record()
    }

    fn seal_checkpoint(&self, id: CheckpointId, inventory: &SealedInventory) -> Result<Arc<[u8]>> {
        self.with_keys(|keys| {
            let ad = self.checkpoint_ad(id)?;
            let digest = self.digest(keys, inventory)?;
            let mut proof = [0; OVERHEAD + 32];
            keys.encrypt(RecordPurpose::Control, &ad, &*digest, &mut proof)?;
            Ok(proof.into())
        })
    }

    fn verify_checkpoint(
        &self,
        expected: CheckpointId,
        inventory: &SealedInventory,
        proof: &[u8],
    ) -> Result<()> {
        self.with_keys(|keys| {
            let ad = self.checkpoint_ad(expected)?;
            if proof.len() != OVERHEAD + 32 {
                return Err(ProtectionError::CannotVerifyStore.into());
            }
            let committed = keys
                .decrypt(RecordPurpose::Control, &ad, proof)
                .map_err(|error| {
                    if error.is_corrupt_local_data() {
                        ProtectionError::CannotVerifyStore.into()
                    } else {
                        error
                    }
                })?;
            if !bool::from(committed.ct_eq(&*self.digest(keys, inventory)?)) {
                return Err(LocalStoreError::CorruptLocalData(
                    "checkpoint inventory mismatch".into(),
                ));
            }
            Ok(())
        })
    }
}

/// An authenticated, immutable snapshot. This is not an independent freshness
/// witness: the owner must supply the committed checkpoint ID.
pub struct VerifiedInventory<'a> {
    protection: &'a SodiumProtection,
    id: CheckpointId,
    rows: &'a SealedInventory,
}

impl VerifiedInventory<'_> {
    /// A miss is meaningful only in this checked inventory. Never treat a
    /// matching token alone as proof of the requested logical name.
    pub fn get(&self, key: &RecordKey) -> Result<Option<StoreRecord>> {
        let opened = self.protection.with_keys(|keys| {
            let token = record::token(keys, key)?;
            let Some(row) = self.rows.get(&token) else {
                return Ok(None);
            };
            let context = record::locate(keys, self.id, token, row)?;
            let opened = Opened::open(keys, context, row)?;
            opened.check_name(key)?;
            Ok(Some(opened))
        })?;
        opened.map(Opened::into_record).transpose()
    }

    /// Sort by kind, namespace, then canonical CID or exact key bytes.
    /// Retain only names between rows, not the opened object values.
    pub fn keys(&self) -> Result<Vec<RecordKey>> {
        let names = self.protection.with_keys(|keys| {
            let mut names = Vec::with_capacity(self.rows.len());
            let mut budget = ScanBudget::FULL;
            for (&token, row) in self.rows {
                let context = record::locate(keys, self.id, token, row)?;
                names.push(Opened::open(keys, context, row)?.name_only());
                budget.charge(self.protection, keys, row.len())?;
            }
            names.sort_unstable_by(|a, b| a.parts().cmp(&b.parts()));
            Ok(names)
        })?;
        names.iter().map(Opened::key).collect()
    }
}
