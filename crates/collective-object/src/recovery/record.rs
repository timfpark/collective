//! Canonical external `draft-recovery-v0` record. Only the encoder and the
//! CID-first decoder can construct a record.

use alloc::vec::Vec;

use super::{RecoveryError, require_draft};
use crate::{
    Cid, CidVersion, FormatPolicy, HashAlgorithm, ObjectBounds, RESERVED_MAX, RESERVED_ZERO,
    ShardId, decode_uvarint, encode_uvarint,
};

pub const RECOVERY_DOMAIN_MAGIC: &[u8; 9] = b"\x00COLRECOV";
pub const DRAFT_RECOVERY_VERSION: u8 = 0x81;
pub const DRAFT_RS_GF256: u8 = 0x81;
pub const DRAFT_MANIFEST_FRAMING: u8 = 0x81;
pub const MAX_RECOVERY_RECORD_BYTES: usize = 16 * 1024;
pub const MAX_RECOVERY_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_RECOVERY_CODED_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Layout {
    pub k: usize,
    pub m: usize,
    pub frame_len: usize,
    pub width: usize,
}

impl Layout {
    pub fn new(k: u64, m: u64, frame_len: u64) -> Result<Self, RecoveryError> {
        if k == 0 || m == 0 || k.checked_add(m).is_none_or(|n| n > 255) {
            return Err(RecoveryError::InvalidParameters { k, m });
        }
        if !(2..=MAX_RECOVERY_FRAME_BYTES as u64).contains(&frame_len) {
            return Err(RecoveryError::BoundsExceeded("frame length"));
        }
        let width = frame_len.div_ceil(k);
        if width * (k + m) > MAX_RECOVERY_CODED_BYTES as u64 {
            return Err(RecoveryError::BoundsExceeded("total coded bytes"));
        }
        Ok(Self {
            k: k as usize,
            m: m as usize,
            frame_len: frame_len as usize,
            width: width as usize,
        })
    }
}

/// Immutable commitments to one coding of a bare [`ShardId`]. The draft fixes
/// the scheme and framing; neither these fields nor the CIDs enter the shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryRecord {
    pub(super) shard_id: ShardId,
    pub(super) layout: Layout,
    pub(super) fragment_cids: Vec<Cid>,
}

impl RecoveryRecord {
    #[must_use]
    pub fn shard_id(&self) -> &ShardId {
        &self.shard_id
    }

    /// Number of systematic source symbols.
    #[must_use]
    pub fn k(&self) -> usize {
        self.layout.k
    }

    /// Number of parity symbols.
    #[must_use]
    pub fn m(&self) -> usize {
        self.layout.m
    }

    /// Unpadded length, including each object's canonical length prefix.
    #[must_use]
    pub fn frame_len(&self) -> usize {
        self.layout.frame_len
    }

    /// Exact byte length of each committed fragment, including any padding.
    #[must_use]
    pub fn symbol_len(&self) -> usize {
        self.layout.width
    }

    /// Ordered by symbol index, not by CID. Equal symbols have equal CIDs.
    #[must_use]
    pub fn fragment_cids(&self) -> &[Cid] {
        &self.fragment_cids
    }

    /// Verify and borrow a single systematic symbol without parity, other
    /// sources or interpolation. This is not yet a verified edition object.
    pub fn read_source_symbol<'a>(
        &self,
        index: usize,
        raw: &'a [u8],
        policy: FormatPolicy,
    ) -> Result<&'a [u8], RecoveryError> {
        require_draft(policy)?;
        if index >= self.k() {
            return Err(RecoveryError::InvalidFragmentIndex(index));
        }
        self.verify_fragment(index, raw, policy)?;
        Ok(raw)
    }

    /// Check a source or parity symbol before retaining it or counting its
    /// position toward recovery. A commitment alone says nothing about links.
    pub fn verify_fragment(
        &self,
        index: usize,
        raw: &[u8],
        policy: FormatPolicy,
    ) -> Result<(), RecoveryError> {
        require_draft(policy)?;
        let cid = self
            .fragment_cids
            .get(index)
            .ok_or(RecoveryError::InvalidFragmentIndex(index))?;
        verify_bytes(cid, raw, MAX_RECOVERY_FRAME_BYTES, policy)?;
        if raw.len() != self.symbol_len() {
            return Err(RecoveryError::malformed("wrong fragment length"));
        }
        if index < self.k() {
            let used = self.frame_len().saturating_sub(index * self.symbol_len());
            if used < raw.len() && raw[used..].iter().any(|&b| b != 0) {
                return Err(RecoveryError::malformed("nonzero source padding"));
            }
        }
        Ok(())
    }
}

/// Encode a validated recovery record. Its independent ID is the draft SHA-256
/// [`Cid`] of these exact bytes.
pub fn encode_recovery_record(
    record: &RecoveryRecord,
    policy: FormatPolicy,
) -> Result<Vec<u8>, RecoveryError> {
    require_draft(policy)?;
    let mut raw = Vec::from(RECOVERY_DOMAIN_MAGIC.as_slice());
    raw.extend_from_slice(&[
        DRAFT_RECOVERY_VERSION,
        DRAFT_RS_GF256,
        DRAFT_MANIFEST_FRAMING,
    ]);
    raw.extend_from_slice(record.shard_id.as_canonical_bytes());
    encode_uvarint(record.k() as u64, &mut raw);
    encode_uvarint(record.m() as u64, &mut raw);
    encode_uvarint(record.frame_len() as u64, &mut raw);
    for cid in &record.fragment_cids {
        raw.extend_from_slice(cid.as_canonical_bytes());
    }
    Ok(raw)
}

/// Verify the expected recovery CID before interpreting any record fields.
/// Matching the named shard and its frame length is a separate inventory check.
pub fn verify_and_decode_recovery_record(
    expected: &Cid,
    raw: &[u8],
    policy: FormatPolicy,
) -> Result<RecoveryRecord, RecoveryError> {
    require_draft(policy)?;
    check_cid(expected)?;
    verify_bytes(expected, raw, MAX_RECOVERY_RECORD_BYTES, policy)?;
    let Some((&[version, scheme, framing], rest)) = raw
        .strip_prefix(RECOVERY_DOMAIN_MAGIC)
        .and_then(|rest| rest.split_first_chunk::<3>())
    else {
        return Err(RecoveryError::malformed("invalid recovery header"));
    };
    check_id("record version", version, DRAFT_RECOVERY_VERSION)?;
    check_id("coding scheme", scheme, DRAFT_RS_GF256)?;
    check_id("framing version", framing, DRAFT_MANIFEST_FRAMING)?;
    let (shard_cid, rest) = Cid::decode_prefix(rest)?;
    check_cid(&shard_cid)?;
    let (k, rest) = decode_uvarint(rest)?;
    let (m, rest) = decode_uvarint(rest)?;
    let (frame_len, mut rest) = decode_uvarint(rest)?;
    let layout = Layout::new(k, m, frame_len)?;
    let mut fragment_cids = Vec::with_capacity(layout.k + layout.m);
    for _ in 0..layout.k + layout.m {
        let (cid, next) = Cid::decode_prefix(rest)?;
        check_cid(&cid)?;
        fragment_cids.push(cid);
        rest = next;
    }
    if !rest.is_empty() {
        return Err(RecoveryError::malformed("trailing recovery record bytes"));
    }
    Ok(RecoveryRecord {
        shard_id: ShardId::from_cid(shard_cid),
        layout,
        fragment_cids,
    })
}

fn check_id(field: &'static str, id: u8, supported: u8) -> Result<(), RecoveryError> {
    if matches!(id, RESERVED_ZERO | RESERVED_MAX) {
        return Err(RecoveryError::malformed("reserved recovery identifier"));
    }
    if id != supported {
        return Err(RecoveryError::UnsupportedFormat { field, id });
    }
    Ok(())
}

fn check_cid(cid: &Cid) -> Result<(), RecoveryError> {
    check_id(
        "CID version",
        cid.version().as_u8(),
        CidVersion::DRAFT_V1.as_u8(),
    )?;
    check_id(
        "hash algorithm",
        cid.hash_algorithm().as_u8(),
        HashAlgorithm::DRAFT_SHA256.as_u8(),
    )
}

fn verify_bytes(
    cid: &Cid,
    raw: &[u8],
    limit: usize,
    policy: FormatPolicy,
) -> Result<(), RecoveryError> {
    let bounds = ObjectBounds {
        max_raw_object_bytes: limit,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    cid.verify_raw_bytes_within_bounds(raw, &bounds, policy)?;
    Ok(())
}
