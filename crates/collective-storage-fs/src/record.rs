//! A record has a fixed-size encrypted locator (purpose and sealing
//! revision), then an encrypted name and value. This lets an authenticated
//! inventory reuse unchanged rows without a cleartext purpose index.

use std::sync::Arc;

use collective_object::{Cid, FormatPolicy};
use collective_storage::{
    CheckpointId, LookupToken, MetadataNamespace, ProtectionError, RecordContext, RecordKey,
    RecordPurpose, StoreIdentity, StoreRecord,
};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use crate::Result;
use crate::keys::{Keys, OVERHEAD, corrupt};

const LOCATOR_LEN: usize = OVERHEAD + 1 + 8;
const NAME_HEADER: usize = 1 + 1 + 8;
pub(crate) const FRAME_OVERHEAD: usize = LOCATOR_LEN + OVERHEAD + NAME_HEADER;

// Distinct domains even for records encrypted under the same control key.
pub(crate) const CHECKPOINT: u8 = 0;
const LOCATOR: u8 = 5;

pub(crate) fn kind(purpose: RecordPurpose) -> u8 {
    match purpose {
        RecordPurpose::Object => 1,
        RecordPurpose::Metadata => 2,
        RecordPurpose::Pin => 3,
        RecordPurpose::Control => 4,
    }
}

pub(crate) fn purpose(kind: u8) -> Result<RecordPurpose> {
    match kind {
        1 => Ok(RecordPurpose::Object),
        2 => Ok(RecordPurpose::Metadata),
        3 => Ok(RecordPurpose::Pin),
        4 => Ok(RecordPurpose::Control),
        _ => Err(corrupt()),
    }
}

pub(crate) fn associated_data(identity: StoreIdentity, domain: u8) -> Vec<u8> {
    let mut ad = identity.format_version.to_be_bytes().to_vec();
    ad.extend(identity.store);
    ad.extend(identity.generation);
    ad.push(domain);
    ad
}

fn locator_ad(identity: StoreIdentity, token: LookupToken) -> Vec<u8> {
    let mut ad = associated_data(identity, LOCATOR);
    ad.extend(token.0);
    ad
}

fn record_ad(context: RecordContext, locator: &[u8]) -> Vec<u8> {
    let mut ad = associated_data(context.checkpoint.identity, kind(context.purpose));
    ad.extend(context.token.0);
    ad.extend(context.checkpoint.revision.to_be_bytes());
    ad.extend_from_slice(locator);
    ad
}

fn parts(key: &RecordKey) -> (u8, &[u8], &[u8]) {
    let purpose = kind(key.purpose());
    match key {
        RecordKey::Object(cid) | RecordKey::Pin(cid) => (purpose, &[], cid.as_canonical_bytes()),
        RecordKey::Metadata(ns, bytes) => (purpose, ns.as_str().as_bytes(), bytes),
        RecordKey::Control(bytes) => (purpose, &[], bytes),
    }
}

/// The HMAC input is exactly the name prefix of the encrypted plaintext.
/// Reserve once so growing the frame cannot leave an unwiped old allocation.
pub(crate) fn frame(key: &RecordKey, value: &[u8]) -> Zeroizing<Vec<u8>> {
    let (purpose, ns, name) = parts(key);
    let mut plain = Zeroizing::new(Vec::with_capacity(
        NAME_HEADER + ns.len() + name.len() + value.len(),
    ));
    plain.push(purpose);
    plain.push(ns.len() as u8); // MetadataNamespace is bounded to 64 bytes.
    plain.extend((name.len() as u64).to_be_bytes());
    plain.extend_from_slice(ns);
    plain.extend_from_slice(name);
    plain.extend_from_slice(value);
    plain
}

pub(crate) fn token(keys: &Keys, key: &RecordKey) -> Result<LookupToken> {
    keys.token(&frame(key, &[]))
}

pub(crate) fn sealed_len(record: &StoreRecord) -> Result<usize> {
    let (_, ns, name) = parts(&record.key);
    FRAME_OVERHEAD
        .checked_add(ns.len())
        .and_then(|n| n.checked_add(name.len()))
        .and_then(|n| n.checked_add(record.value.len()))
        .ok_or_else(corrupt)
}

pub(crate) fn seal(keys: &Keys, context: RecordContext, record: &StoreRecord) -> Result<Arc<[u8]>> {
    if let RecordKey::Object(cid) = &record.key {
        cid.verify_raw_bytes_with_policy(&record.value, FormatPolicy::DurableOnly)
            .map_err(|_| corrupt())?;
    }
    let plain = frame(&record.key, &record.value);
    let token = keys.token(&plain[..plain.len() - record.value.len()])?;
    if record.key.purpose() != context.purpose || !bool::from(token.0.ct_eq(&context.token.0)) {
        return Err(ProtectionError::CannotVerifyStore.into());
    }

    let mut location = Zeroizing::new([0; 9]);
    location[0] = kind(context.purpose);
    location[1..].copy_from_slice(&context.checkpoint.revision.to_be_bytes());
    let mut sealed = vec![0; sealed_len(record)?];
    let (locator, body) = sealed.split_at_mut(LOCATOR_LEN);
    keys.encrypt(
        RecordPurpose::Control,
        &locator_ad(context.checkpoint.identity, token),
        &*location,
        locator,
    )?;
    keys.encrypt(context.purpose, &record_ad(context, locator), &plain, body)?;
    Ok(sealed.into())
}

/// Only use the locator *after* authenticating the entire inventory. A
/// record may predate the checkpoint but must not be from its future.
pub(crate) fn locate(
    keys: &Keys,
    checkpoint: CheckpointId,
    token: LookupToken,
    row: &[u8],
) -> Result<RecordContext> {
    let location = keys.decrypt(
        RecordPurpose::Control,
        &locator_ad(checkpoint.identity, token),
        row.get(..LOCATOR_LEN).ok_or_else(corrupt)?,
    )?;
    let purpose = purpose(location[0])?;
    let revision = u64::from_be_bytes(location[1..].try_into().map_err(|_| corrupt())?);
    if revision > checkpoint.revision {
        return Err(corrupt());
    }
    Ok(RecordContext {
        checkpoint: CheckpointId {
            revision,
            ..checkpoint
        },
        purpose,
        token,
    })
}

/// Keep decrypted bytes in wiping storage until the final lease check.
pub(crate) struct Opened {
    bytes: Zeroizing<Vec<u8>>,
    namespace_end: usize,
    name_end: usize,
    purpose: RecordPurpose,
}

impl Opened {
    pub(crate) fn open(keys: &Keys, expected: RecordContext, row: &[u8]) -> Result<Self> {
        let (locator, body) = row.split_at_checked(LOCATOR_LEN).ok_or_else(corrupt)?;
        let bytes = keys.decrypt(expected.purpose, &record_ad(expected, locator), body)?;
        let opened = Self::from_frame(bytes)?;
        let token = keys.token(&opened.bytes[..opened.name_end])?;
        if !bool::from(token.0.ct_eq(&expected.token.0)) || opened.purpose != expected.purpose {
            return Err(corrupt());
        }
        if expected.purpose == RecordPurpose::Object {
            Cid::from_canonical_bytes_with_policy(opened.parts().2, FormatPolicy::DurableOnly)
                .and_then(|cid| {
                    cid.verify_raw_bytes_with_policy(opened.value(), FormatPolicy::DurableOnly)
                })
                .map_err(|_| corrupt())?;
        }
        Ok(opened)
    }

    /// Parse only after the enclosing record or archive message authenticates.
    pub(crate) fn from_frame(bytes: Zeroizing<Vec<u8>>) -> Result<Self> {
        let header = bytes.first_chunk::<NAME_HEADER>().ok_or_else(corrupt)?;
        let purpose = purpose(header[0])?;
        let namespace_end = NAME_HEADER + usize::from(header[1]);
        let length = u64::from_be_bytes(header[2..].try_into().map_err(|_| corrupt())?);
        let name_end = namespace_end
            .checked_add(usize::try_from(length).map_err(|_| corrupt())?)
            .ok_or_else(corrupt)?;
        if name_end > bytes.len() || (header[1] != 0) != (purpose == RecordPurpose::Metadata) {
            return Err(corrupt());
        }
        Ok(Self {
            bytes,
            namespace_end,
            name_end,
            purpose,
        })
    }

    pub(crate) fn value(&self) -> &[u8] {
        &self.bytes[self.name_end..]
    }

    pub(crate) fn check_name(&self, expected: &RecordKey) -> Result<()> {
        if self.parts() != parts(expected) {
            return Err(ProtectionError::LookupCollision.into());
        }
        Ok(())
    }

    pub(crate) fn name_only(mut self) -> Self {
        self.bytes = Zeroizing::new(self.bytes[..self.name_end].to_vec());
        self
    }

    pub(crate) fn parts(&self) -> (u8, &[u8], &[u8]) {
        (
            kind(self.purpose),
            &self.bytes[NAME_HEADER..self.namespace_end],
            &self.bytes[self.namespace_end..self.name_end],
        )
    }

    pub(crate) fn key(&self) -> Result<RecordKey> {
        let (_, namespace, name) = self.parts();
        let cid = || Cid::from_canonical_bytes(name).map_err(|_| corrupt());
        Ok(match self.purpose {
            RecordPurpose::Object => RecordKey::Object(cid()?),
            RecordPurpose::Metadata => {
                let namespace = std::str::from_utf8(namespace).map_err(|_| corrupt())?;
                RecordKey::Metadata(
                    MetadataNamespace::try_new(namespace).map_err(|_| corrupt())?,
                    name.into(),
                )
            }
            RecordPurpose::Pin => RecordKey::Pin(cid()?),
            RecordPurpose::Control => RecordKey::Control(name.into()),
        })
    }

    pub(crate) fn into_record(self) -> Result<StoreRecord> {
        Ok(StoreRecord {
            key: self.key()?,
            value: Arc::from(self.value()),
        })
    }
}
