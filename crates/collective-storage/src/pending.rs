//! Shared v1 local metadata for an offline commit, not a published head (ADR 0013).

use collective_object::Cid;

use crate::{LocalStoreError, MetadataNamespace};

pub const LOCAL_COMMITS_NAMESPACE: MetadataNamespace = MetadataNamespace::COLLECTION_LOCAL_COMMITS;

const PENDING_TIP_WIRE_VERSION_V1: u8 = 0x01;
const PENDING_TIP_ENVELOPE_ABSENT: u8 = 0x00;
const PENDING_TIP_ENVELOPE_PRESENT: u8 = 0x01;

/// Pending offline tip in [`LOCAL_COMMITS_NAMESPACE`]. Store only bare
/// identifiers, never read keys or capabilities.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingLocalCommitTip {
    /// The locally committed immutable edition.
    pub commit_cid: Cid,
    /// The optional wrapping access envelope.
    pub envelope_cid: Option<Cid>,
}

impl PendingLocalCommitTip {
    #[must_use]
    pub const fn new(commit_cid: Cid, envelope_cid: Option<Cid>) -> Self {
        Self {
            commit_cid,
            envelope_cid,
        }
    }

    /// Return the outer bare target (`E_i` if wrapped, otherwise `C_i`).
    #[must_use]
    pub const fn target_cid(&self) -> &Cid {
        match &self.envelope_cid {
            Some(env_cid) => env_cid,
            None => &self.commit_cid,
        }
    }
}

/// Version, self-delimiting commit CID, presence flag and optional envelope CID.
#[must_use]
pub fn encode_pending_local_commit_tip(tip: &PendingLocalCommitTip) -> Vec<u8> {
    let env_cap = tip
        .envelope_cid
        .as_ref()
        .map_or(0, |cid| cid.as_canonical_bytes().len());
    let mut out = Vec::with_capacity(2 + tip.commit_cid.as_canonical_bytes().len() + env_cap);
    out.push(PENDING_TIP_WIRE_VERSION_V1);
    out.extend_from_slice(tip.commit_cid.as_canonical_bytes());
    match &tip.envelope_cid {
        None => out.push(PENDING_TIP_ENVELOPE_ABSENT),
        Some(env_cid) => {
            out.push(PENDING_TIP_ENVELOPE_PRESENT);
            out.extend_from_slice(env_cid.as_canonical_bytes());
        }
    }
    out
}

/// Decode exactly one v1 tip. As with other local metadata, callers must
/// check the CID policy of their store before using the references.
pub fn decode_pending_local_commit_tip(
    bytes: &[u8],
) -> Result<PendingLocalCommitTip, LocalStoreError> {
    let (&version, rest) = bytes.split_first().ok_or_else(|| {
        LocalStoreError::CorruptLocalData("empty pending local commit tip metadata".into())
    })?;
    if version != PENDING_TIP_WIRE_VERSION_V1 {
        return Err(LocalStoreError::CorruptLocalData(format!(
            "unsupported pending local commit tip version 0x{version:02x}"
        )));
    }
    let (commit_cid, rest) = Cid::decode_prefix(rest).map_err(|err| {
        LocalStoreError::CorruptLocalData(format!(
            "invalid commit CID in pending local commit tip metadata: {err}"
        ))
    })?;
    let (&env_flag, rest) = rest.split_first().ok_or_else(|| {
        LocalStoreError::CorruptLocalData(
            "truncated envelope presence flag in pending local commit tip metadata".into(),
        )
    })?;
    let (envelope_cid, remaining) = match env_flag {
        PENDING_TIP_ENVELOPE_ABSENT => (None, rest),
        PENDING_TIP_ENVELOPE_PRESENT => {
            let (env_cid, tail) = Cid::decode_prefix(rest).map_err(|err| {
                LocalStoreError::CorruptLocalData(format!(
                    "invalid envelope CID in pending local commit tip metadata: {err}"
                ))
            })?;
            (Some(env_cid), tail)
        }
        other => {
            return Err(LocalStoreError::CorruptLocalData(format!(
                "invalid envelope presence flag 0x{other:02x} in pending local commit tip metadata"
            )));
        }
    };
    if !remaining.is_empty() {
        return Err(LocalStoreError::CorruptLocalData(
            "trailing bytes in pending local commit tip metadata".into(),
        ));
    }
    Ok(PendingLocalCommitTip {
        commit_cid,
        envelope_cid,
    })
}
