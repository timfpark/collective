//! Length-delimited opaque objects in verified manifest order. The independent
//! length prefix lets us hash intact bytes even when the manifest length lies.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use super::{Layout, RecoveryError};
use crate::{
    Cid, FormatPolicy, ShardBounds, VerifiedManifest, decode_uvarint, encode_uvarint,
    uvarint_encoded_len, verify_manifest_entry_bytes,
};

pub(super) fn encoded_len(manifest: &VerifiedManifest) -> Result<u64, RecoveryError> {
    manifest
        .entries()
        .iter()
        .try_fold(manifest.total_bytes(), |len, entry| {
            len.checked_add(uvarint_encoded_len(entry.raw_byte_length()) as u64)
                .ok_or(RecoveryError::BoundsExceeded("frame length"))
        })
}

pub(super) fn encode<'a>(
    manifest: &VerifiedManifest,
    layout: Layout,
    mut lookup: impl FnMut(&Cid) -> Option<&'a [u8]>,
    policy: FormatPolicy,
) -> Result<Vec<u8>, RecoveryError> {
    let coded_len = layout.width * (layout.k + layout.m);
    let mut coded = Vec::with_capacity(coded_len);
    for entry in manifest.entries() {
        let cid = entry.object_cid();
        let raw = lookup(cid).ok_or_else(|| RecoveryError::MissingObject(cid.clone()))?;
        verify_manifest_entry_bytes(entry, raw, &ShardBounds::DRAFT_DEFAULT, policy)?;
        encode_uvarint(entry.raw_byte_length(), &mut coded);
        coded.extend_from_slice(raw);
    }
    debug_assert_eq!(coded.len(), layout.frame_len);
    coded.resize(coded_len, 0);
    Ok(coded)
}

pub(super) fn decode(
    manifest: &VerifiedManifest,
    mut frame: &[u8],
    policy: FormatPolicy,
) -> Result<BTreeMap<Cid, Vec<u8>>, RecoveryError> {
    let mut objects = BTreeMap::new();
    let bounds = &ShardBounds::DRAFT_DEFAULT;
    for entry in manifest.entries() {
        let (len, rest) = decode_uvarint(frame)?;
        if len == 0 || len > bounds.max_raw_object_bytes as u64 {
            return Err(RecoveryError::BoundsExceeded("framed object length"));
        }
        let (raw, remaining) = rest
            .split_at_checked(len as usize)
            .ok_or_else(|| RecoveryError::malformed("truncated framed object"))?;
        verify_manifest_entry_bytes(entry, raw, bounds, policy)
            .map_err(RecoveryError::ReconstructedObject)?;
        objects.insert(entry.object_cid().clone(), raw.to_vec());
        frame = remaining;
    }
    if !frame.is_empty() {
        return Err(RecoveryError::malformed("trailing frame bytes"));
    }
    Ok(objects)
}
