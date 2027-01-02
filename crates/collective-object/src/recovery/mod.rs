//! Opt-in, non-durable shard recovery for simulation (ADR 0014).
//!
//! [`RecoveryInventory::verify`] binds canonical manifest order to the exact
//! descriptor bytes. A [`RecoveryRecord`] names that shard, never the reverse.
//! Erasure coding provides redundancy, **not encryption or confidentiality**:
//! source symbols expose the original framed bytes. Hosts need no read keys.
//! Neither encoding nor recovery proves structural completeness or retention.

mod error;
mod frame;
mod record;
mod reed_solomon;

use alloc::collections::BTreeMap;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;

use crate::{
    Cid, FormatPolicy, ManifestPageLookup, ManifestVerification, ObjectError, ShardBounds, ShardId,
    VerifiedManifest, verify_and_decode_shard_descriptor, verify_manifest,
};
use record::Layout;

pub use error::{RecoveryError, RecoveryFaultAttribution};
pub use record::{
    DRAFT_MANIFEST_FRAMING, DRAFT_RECOVERY_VERSION, DRAFT_RS_GF256, MAX_RECOVERY_CODED_BYTES,
    MAX_RECOVERY_FRAME_BYTES, MAX_RECOVERY_RECORD_BYTES, RECOVERY_DOMAIN_MAGIC, RecoveryRecord,
    encode_recovery_record, verify_and_decode_recovery_record,
};

fn require_draft(policy: FormatPolicy) -> Result<(), RecoveryError> {
    if !policy.allows_draft() {
        return Err(RecoveryError::DraftNotAllowed);
    }
    Ok(())
}

/// A complete, CID-verified inventory for one specific shard. A caller cannot
/// substitute an unrelated list of entries when checking recovered bytes.
#[derive(Debug)]
pub struct RecoveryInventory {
    shard_id: ShardId,
    manifest: VerifiedManifest,
    frame_len: u64,
}

impl RecoveryInventory {
    /// Check the descriptor against `shard_id`, then verify all pages with
    /// the canonical draft layout and bounds. No object payloads are parsed.
    pub fn verify<L: ManifestPageLookup + ?Sized>(
        shard_id: &ShardId,
        descriptor_bytes: &[u8],
        pages: &L,
        policy: FormatPolicy,
    ) -> Result<Self, RecoveryError> {
        require_draft(policy)?;
        let bounds = &ShardBounds::DRAFT_DEFAULT;
        let descriptor =
            verify_and_decode_shard_descriptor(shard_id, descriptor_bytes, bounds, policy)?;
        let manifest = match verify_manifest(&descriptor, pages, bounds, policy)? {
            ManifestVerification::Complete(manifest) => manifest,
            ManifestVerification::Incomplete { missing_pages } => {
                return Err(RecoveryError::MissingPages(missing_pages));
            }
        };
        Ok(Self {
            shard_id: shard_id.clone(),
            frame_len: frame::encoded_len(&manifest)?,
            manifest,
        })
    }

    /// Verify and frame each owned object in manifest order. Select `k` source
    /// and `m` parity symbols explicitly; both must be positive and sum to at
    /// most 255. Bounds are checked before looking up any object bytes.
    pub fn encode<'a>(
        &self,
        k: usize,
        m: usize,
        lookup: impl FnMut(&Cid) -> Option<&'a [u8]>,
        policy: FormatPolicy,
    ) -> Result<EncodedRecovery, RecoveryError> {
        require_draft(policy)?;
        let layout = Layout::new(k as u64, m as u64, self.frame_len)?;
        let mut coded = frame::encode(&self.manifest, layout, lookup, policy)?;
        let (sources, parity) = coded.split_at_mut(k * layout.width);
        let known: Vec<_> = sources.chunks_exact(layout.width).enumerate().collect();
        for (i, symbol) in parity.chunks_exact_mut(layout.width).enumerate() {
            reed_solomon::interpolate(&known, k + i, symbol);
        }
        let record = RecoveryRecord {
            shard_id: self.shard_id.clone(),
            layout,
            fragment_cids: coded
                .chunks_exact(layout.width)
                .map(Cid::from_draft_sha256)
                .collect(),
        };
        let record_bytes = encode_recovery_record(&record, policy)?;
        Ok(EncodedRecovery {
            record,
            record_cid: Cid::from_draft_sha256(&record_bytes),
            record_bytes,
            coded,
        })
    }

    /// Reject an unrelated record or impossible frame before fetching symbols.
    pub fn check_record(&self, record: &RecoveryRecord) -> Result<(), RecoveryError> {
        if record.shard_id() != &self.shard_id {
            return Err(RecoveryError::WrongShard);
        }
        if record.frame_len() as u64 != self.frame_len {
            return Err(RecoveryError::malformed(
                "frame length disagrees with manifest",
            ));
        }
        Ok(())
    }

    /// Accept distinct `(index, raw symbol)` pairs in any order. Verify every
    /// supplied commitment (including surplus symbols) before interpolation.
    /// Only missing sources are reconstructed. Return no objects unless *all*
    /// match their original bare CIDs and manifest byte lengths.
    pub fn reconstruct(
        &self,
        record: &RecoveryRecord,
        fragments: &[(usize, &[u8])],
        policy: FormatPolicy,
    ) -> Result<BTreeMap<Cid, Vec<u8>>, RecoveryError> {
        require_draft(policy)?;
        self.check_record(record)?;
        let mut received = vec![None; record.fragment_cids().len()];
        for &(index, raw) in fragments {
            let slot = received
                .get_mut(index)
                .ok_or(RecoveryError::InvalidFragmentIndex(index))?;
            if slot.replace(raw).is_some() {
                return Err(RecoveryError::DuplicateFragment(index));
            }
            record.verify_fragment(index, raw, policy)?;
        }
        let k = record.k();
        if fragments.len() < k {
            return Err(RecoveryError::InsufficientFragments {
                required: k,
                actual: fragments.len(),
            });
        }

        let known: Vec<_> = received
            .iter()
            .enumerate()
            .filter_map(|(i, raw)| raw.map(|bytes| (i, bytes)))
            .take(k)
            .collect();
        let mut sources = vec![0; k * record.symbol_len()];
        for (i, symbol) in sources.chunks_exact_mut(record.symbol_len()).enumerate() {
            if let Some(raw) = received[i] {
                symbol.copy_from_slice(raw);
            } else {
                reed_solomon::interpolate(&known, i, symbol);
                record
                    .verify_fragment(i, symbol, policy)
                    .map_err(|error| match error {
                        RecoveryError::Wire(ObjectError::CidMismatch { .. }) => {
                            RecoveryError::InconsistentSource(i)
                        }
                        other => other,
                    })?;
            }
        }
        frame::decode(&self.manifest, &sources[..record.frame_len()], policy)
    }
}

/// The independent record and its systematic codeword in commitment order.
#[derive(PartialEq, Eq)]
pub struct EncodedRecovery {
    record: RecoveryRecord,
    record_cid: Cid,
    record_bytes: Vec<u8>,
    coded: Vec<u8>,
}

impl EncodedRecovery {
    #[must_use]
    pub fn record(&self) -> &RecoveryRecord {
        &self.record
    }

    #[must_use]
    pub fn record_cid(&self) -> &Cid {
        &self.record_cid
    }

    #[must_use]
    pub fn record_bytes(&self) -> &[u8] {
        &self.record_bytes
    }

    /// The first `k` slices are the unchanged, zero-padded source symbols.
    pub fn fragments(&self) -> core::slice::ChunksExact<'_, u8> {
        self.coded.chunks_exact(self.record.symbol_len())
    }
}

impl fmt::Debug for EncodedRecovery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncodedRecovery")
            .field("record_cid", &self.record_cid)
            .field("coded_bytes", &self.coded.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
