//! Durable ADR 0013 evidence. Rebuild proofs and quarantine sets from signed
//! records, never from an unauthenticated list of alleged offenders.

mod governance;
mod inputs;
mod publisher;
mod resolution;

pub use inputs::{ConflictAccess, ReaderRoster, RosterResolver};
pub(super) use inputs::{ConflictTarget, TipGraph};
pub(super) use publisher::conflict_key;
pub use resolution::{HeadResolution, ResolutionOptions};

use collective_object::{
    CollectionError, SignedHead, VerifiedHeadCandidate, decode_uvarint, encode_uvarint,
};

use crate::Host;

use super::{CONFLICTS, CollectionState, CollectionStateError, CollectionVerifier, corrupt};

/// A disjoint conflict and the first verified head that superseded it.
/// Older stores that did not record the first successor are reviewed against
/// the available floor with an explicit warning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SupersededConflict {
    pub candidates: Vec<VerifiedHeadCandidate>,
    pub superseded_by: SignedHead,
    pub(super) known_successor: bool,
    pub(super) key: Vec<u8>,
    pub(super) equivocated: bool,
}

impl Host {
    pub(super) async fn load_conflicts_locked(
        &self,
        state: &mut CollectionState,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        let id = state.policy_chain.collection_id().clone();
        for key in self.store.list_metadata_keys(&CONFLICTS).await? {
            let Some(suffix) = key.strip_prefix(id.as_canonical_bytes()) else {
                continue;
            };
            let bytes = self
                .store
                .get_metadata(&CONFLICTS, &key)
                .await?
                .ok_or_else(|| corrupt("missing conflict evidence"))?;
            match suffix.len() {
                // Original stores had a single rival certificate keyed by id.
                0 | 8 => {
                    self.restore_fork_locked(state, suffix, &bytes, verifier)
                        .await?
                }
                16.. => {
                    self.restore_head_evidence_locked(state, &key, &bytes, verifier)
                        .await?
                }
                _ => return Err(corrupt("invalid conflict record key")),
            }
        }
        Ok(())
    }
}

// Local framing only. With the host's fixed draft bounds even 64 maximal
// key/signature pairs fit in each signed record. Persist *all* candidates,
// not just the two sides of a selected equivocation proof.
fn encode_records(
    records: impl Iterator<Item = Result<Vec<u8>, CollectionError>>,
) -> Result<Vec<u8>, CollectionError> {
    let mut bytes = Vec::new();
    for record in records {
        let record = record?;
        encode_uvarint(record.len() as u64, &mut bytes);
        bytes.extend_from_slice(&record);
    }
    Ok(bytes)
}

fn decode_records<T>(
    mut rest: &[u8],
    limit: usize,
    decode: impl Fn(&[u8]) -> Result<T, CollectionError>,
) -> Result<Vec<T>, CollectionStateError> {
    let mut records = Vec::new();
    while !rest.is_empty() {
        if records.len() >= limit {
            return Err(corrupt("too many retained candidates"));
        }
        let (len, tail) = decode_uvarint(rest).map_err(|_| corrupt("invalid candidate length"))?;
        let (record, tail) = usize::try_from(len)
            .ok()
            .and_then(|len| tail.split_at_checked(len))
            .ok_or_else(|| corrupt("truncated conflict candidate"))?;
        records.push(decode(record)?);
        rest = tail;
    }
    Ok(records)
}
