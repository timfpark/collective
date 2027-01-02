//! A checkpoint page per immutable buffer, with its proof inside the sealed
//! index. The root checkpoint covers that index and the exact catalog bytes.
//! This binds all rows without retaining a second media corpus or rereading
//! hundreds of MiB to acknowledge a one-leaf edit.

use std::collections::{BTreeMap, BTreeSet};

use collective_storage::{
    CheckpointId, LookupToken, MetadataNamespace, RecordContext, RecordKey, SealedInventory,
    StoreProtection, StoreRecord,
};
use collective_storage_fs::SodiumProtection;

use super::database::{Backend, Batch};
use crate::engine::{CATALOG_CHARGE, PIN_CHARGE, Records, TIP_CHARGE};
use crate::telemetry::{Failure, Result};
use crate::workload::{Buffer, Entry, Key, digest};

pub enum Protection {
    Protected(SodiumProtection),
    Diagnostic,
}

#[derive(Eq, PartialEq)]
pub(super) struct Page {
    pub token: LookupToken,
    revision: u64,
    length: u64,
    proof: Buffer,
}

pub(super) type Index = BTreeMap<Key, Page>;

// These digests are not CIDs. Keep synthetic buffers in their own metadata
// namespace and the catalog/index under the separate control key. Never
// construct (even inside ciphertext) a draft Collective object or identifier.
fn object(key: &Key) -> RecordKey {
    RecordKey::Metadata(
        MetadataNamespace::from_static("trial.buffers"),
        key.as_slice().into(),
    )
}

fn controls() -> [RecordKey; 2] {
    [b"index".as_slice(), b"catalog"].map(|name| RecordKey::Control(name.into()))
}

fn checkpoint(protection: &SodiumProtection, revision: u64) -> CheckpointId {
    CheckpointId {
        identity: protection.identity(),
        revision,
    }
}

impl Protection {
    fn token(&self, name: &RecordKey) -> Result<LookupToken> {
        match self {
            Self::Protected(p) => p.lookup_token(name).map_err(|_| Failure::Protection),
            Self::Diagnostic => match name {
                RecordKey::Metadata(_, key) => Ok(LookupToken(array(key)?)),
                RecordKey::Control(key) => Ok(LookupToken(digest(key))),
                _ => Err(Failure::Protection),
            },
        }
    }

    pub(super) fn lookup(&self, key: &Key) -> Result<LookupToken> {
        self.token(&object(key))
    }

    fn seal(&self, revision: u64, key: RecordKey, value: Buffer) -> Result<(LookupToken, Buffer)> {
        let token = self.token(&key)?;
        let sealed = match self {
            Self::Protected(p) => {
                let context = RecordContext {
                    checkpoint: checkpoint(p, revision),
                    purpose: key.purpose(),
                    token,
                };
                p.seal(context, &StoreRecord { key, value })
                    .map_err(|_| Failure::Protection)?
            }
            Self::Diagnostic => value,
        };
        Ok((token, sealed))
    }

    fn open(
        &self,
        revision: u64,
        name: RecordKey,
        token: LookupToken,
        bytes: Buffer,
    ) -> Result<Buffer> {
        match self {
            Self::Protected(p) => {
                let context = RecordContext {
                    checkpoint: checkpoint(p, revision),
                    purpose: name.purpose(),
                    token,
                };
                let record = p.open(context, &bytes).map_err(|_| Failure::Protection)?;
                if record.key != name {
                    return Err(Failure::Protection);
                }
                Ok(record.value)
            }
            Self::Diagnostic => Ok(bytes),
        }
    }

    fn proof(&self, revision: u64, rows: &SealedInventory) -> Result<Buffer> {
        match self {
            Self::Protected(p) => p
                .seal_checkpoint(checkpoint(p, revision), rows)
                .map_err(|_| Failure::Protection),
            Self::Diagnostic => Ok(Buffer::from([])),
        }
    }

    fn verify(&self, revision: u64, rows: &SealedInventory, proof: &[u8]) -> Result<()> {
        match self {
            Self::Protected(p) => p
                .verify_checkpoint(checkpoint(p, revision), rows, proof)
                .map_err(|_| Failure::Protection),
            Self::Diagnostic if proof.is_empty() => Ok(()),
            Self::Diagnostic => Err(Failure::IncorrectInventory),
        }
    }

    pub(super) fn page(&self, revision: u64, key: &Key, raw: &Buffer) -> Result<(Page, Buffer)> {
        let (token, row) = self.seal(revision, object(key), raw.clone())?;
        let proof = self.proof(revision, &SealedInventory::from([(token, row.clone())]))?;
        Ok((
            Page {
                token,
                revision,
                length: raw.len() as u64,
                proof,
            },
            row,
        ))
    }

    pub(super) fn read_page(&self, key: &Key, page: &Page, row: Buffer) -> Result<Buffer> {
        self.verify(
            page.revision,
            &SealedInventory::from([(page.token, row.clone())]),
            &page.proof,
        )?;
        let bytes = self.open(page.revision, object(key), page.token, row)?;
        if bytes.len() as u64 != page.length || digest(&bytes) != *key {
            return Err(Failure::IncorrectBytes);
        }
        Ok(bytes)
    }

    pub(super) fn selectors(&self) -> Result<[LookupToken; 2]> {
        let [index, catalog] = controls();
        Ok([self.token(&index)?, self.token(&catalog)?])
    }

    pub(super) fn publish(
        &self,
        tx: &mut Batch<'_>,
        revision: u64,
        index: &Index,
        records: &Records,
    ) -> Result<()> {
        let mut rows = SealedInventory::new();
        let values = [encode_index(index)?, encode_records(records)?];
        for (name, value) in controls().into_iter().zip(values) {
            let (token, row) = self.seal(revision, name, value)?;
            if rows.insert(token, row).is_some() {
                return Err(Failure::Protection);
            }
        }
        let proof = self.proof(revision, &rows)?;
        for (token, row) in rows {
            tx.put(&token.0, &row, true)?;
        }
        // The empty database key is reserved for the root proof only.
        tx.put(&[], &proof, true)
    }

    pub(super) fn load(&self, db: &Backend, revision: u64) -> Result<(Index, Records)> {
        let [index_token, catalog_token] = self.selectors()?;
        let mut rows = SealedInventory::new();
        for token in [index_token, catalog_token] {
            if let Some(row) = db.get(&token.0)?
                && rows.insert(token, row).is_some()
            {
                return Err(Failure::Protection);
            }
        }
        // Wrong keys select absent tokens. Authenticate even a partial set;
        // a failed unlock must never look like two ordinary misses.
        let proof = db.get(&[])?.ok_or(Failure::IncorrectInventory)?;
        self.verify(revision, &rows, &proof)?;
        if rows.len() != 2 {
            return Err(Failure::IncorrectInventory);
        }
        let [index, catalog] = controls();
        let index = self.open(revision, index, index_token, rows[&index_token].clone())?;
        let catalog = self.open(
            revision,
            catalog,
            catalog_token,
            rows[&catalog_token].clone(),
        )?;
        let records = decode_records(&catalog)?;
        let index = decode_index(&index, revision, &records)?;
        Ok((index, records))
    }

    pub(super) fn read_catalog(&self, db: &Backend, revision: u64) -> Result<Records> {
        let [_, name] = controls();
        let token = self.token(&name)?;
        let row = db.get(&token.0)?.ok_or(Failure::IncorrectMetadata)?;
        decode_records(&self.open(revision, name, token, row)?)
    }
}

fn array<const N: usize>(bytes: &[u8]) -> Result<[u8; N]> {
    bytes.try_into().map_err(|_| Failure::IncorrectMetadata)
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = input
        .split_first_chunk()
        .ok_or(Failure::IncorrectMetadata)?;
    *input = rest;
    Ok(*value)
}

fn encode_index(index: &Index) -> Result<Buffer> {
    let mut bytes = Vec::new();
    for (key, page) in index {
        bytes.extend(key);
        bytes.extend(page.token.0);
        bytes.extend(page.revision.to_be_bytes());
        bytes.extend(page.length.to_be_bytes());
        let len = u32::try_from(page.proof.len()).map_err(|_| Failure::AccountingOverflow)?;
        bytes.extend(len.to_be_bytes());
        bytes.extend_from_slice(&page.proof);
    }
    Ok(bytes.into())
}

fn decode_index(mut bytes: &[u8], expected: u64, records: &Records) -> Result<Index> {
    let mut index = Index::new();
    let mut total = 0u64;
    while !bytes.is_empty() {
        let key = take(&mut bytes)?;
        let token = LookupToken(take(&mut bytes)?);
        let revision = u64::from_be_bytes(take(&mut bytes)?);
        let length = u64::from_be_bytes(take(&mut bytes)?);
        let len = u32::from_be_bytes(take(&mut bytes)?) as usize;
        let (proof, rest) = bytes
            .split_at_checked(len)
            .ok_or(Failure::IncorrectInventory)?;
        bytes = rest;
        let page = Page {
            token,
            revision,
            length,
            proof: proof.into(),
        };
        if revision > expected || index.insert(key, page).is_some() {
            return Err(Failure::IncorrectInventory);
        }
        total = total
            .checked_add(length)
            .ok_or(Failure::AccountingOverflow)?;
    }
    if total != records.object_bytes || records.pins.iter().any(|k| !index.contains_key(k)) {
        return Err(Failure::IncorrectInventory);
    }
    Ok(index)
}

fn encode_records(records: &Records) -> Result<Buffer> {
    if records.catalog.len() != records.pins.len()
        || records.tip.is_none() != records.catalog.is_empty()
    {
        return Err(Failure::IncorrectMetadata);
    }
    let mut bytes = records.object_bytes.to_be_bytes().to_vec();
    bytes.extend(records.metadata_bytes.to_be_bytes());
    if let Some(tip) = records.tip {
        bytes.extend(tip);
    }
    for ((label, entry), pin) in records.catalog.iter().zip(&records.pins) {
        bytes.extend(label.to_be_bytes());
        bytes.extend(entry);
        bytes.extend(pin);
    }
    Ok(bytes.into())
}

fn decode_records(mut bytes: &[u8]) -> Result<Records> {
    let mut records = Records {
        object_bytes: u64::from_be_bytes(take(&mut bytes)?),
        metadata_bytes: u64::from_be_bytes(take(&mut bytes)?),
        ..Records::default()
    };
    if !bytes.is_empty() {
        records.tip = Some(take(&mut bytes)?);
    }
    let mut commits = BTreeSet::new();
    while !bytes.is_empty() {
        let label = u32::from_be_bytes(take(&mut bytes)?);
        let entry: Entry = take(&mut bytes)?;
        let pin = take(&mut bytes)?;
        if entry[32..36] != label.to_be_bytes()
            || !commits.insert(entry.as_chunks::<32>().0[0])
            || records.catalog.insert(label, entry).is_some()
            || !records.pins.insert(pin)
        {
            return Err(Failure::IncorrectMetadata);
        }
    }
    let tip = records
        .catalog
        .last_key_value()
        .map(|(_, e)| e.as_chunks::<32>().0[0]);
    if records.tip != tip || records.pins != commits {
        return Err(Failure::IncorrectMetadata);
    }
    let charge = commits.len() as u64 * (CATALOG_CHARGE + PIN_CHARGE)
        + if tip.is_some() { TIP_CHARGE } else { 0 };
    if charge != records.metadata_bytes {
        return Err(Failure::IncorrectCharge);
    }
    Ok(records)
}
