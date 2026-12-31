//! Draft control requests. The operation selects the suffix after
//! `wire_version || collection_id`; no peer-supplied scope or identity.

use collective_object::{
    CID_HEADER_LEN, COLLECTION_ID_HEADER_LEN, Cid, CollectionId, FormatPolicy, HeadPosition,
    MAX_DIGEST_LEN, MAX_UVARINT_LEN, PolicyAnchor, decode_uvarint, encode_uvarint,
};
use collective_transport::{Bytes, OperationId};

use crate::collection::{BOUNDS, CONFLICT_BOUNDS};
use crate::wire::{
    PEER_WIRE_VERSION_DRAFT_V1, PeerWireError, check_wire_version_for_encode,
    split_and_validate_wire_version,
};

pub const OP_GET_POLICY_CHAIN: OperationId = OperationId::from_static("v1.collection.policies.get");
pub const OP_GET_SIGNED_HEAD: OperationId = OperationId::from_static("v1.collection.head.get");
pub const OP_GET_EQUIVOCATION_PROOF: OperationId =
    OperationId::from_static("v1.collection.equivocation.get");
pub const OP_GET_GOVERNANCE_CONFLICT: OperationId =
    OperationId::from_static("v1.collection.governance_conflict.get");

#[must_use]
pub fn is_collection_control_operation(op: &OperationId) -> bool {
    op == &super::OP_GET_PUBLIC_RELEASE
        || op == &OP_GET_POLICY_CHAIN
        || op == &OP_GET_SIGNED_HEAD
        || op == &OP_GET_EQUIVOCATION_PROOF
        || op == &OP_GET_GOVERNANCE_CONFLICT
}

pub const MAX_COLLECTION_REQUEST_BYTES: usize = 1
    + COLLECTION_ID_HEADER_LEN
    + MAX_DIGEST_LEN
    + 2 * MAX_UVARINT_LEN
    + CID_HEADER_LEN
    + MAX_DIGEST_LEN;

/// Even two full draft key lists (128 keys of 256 bytes), predecessor
/// links, identifiers and all framing fit in 40 KiB. Keep both the largest
/// fork and a full policy page below the transport's 4 MiB response cap.
pub const MAX_POLICY_RECORD_BYTES: usize = 40 * 1024;
pub const POLICIES_PER_PAGE: usize = 32;
pub const MAX_POLICY_PAGE_BYTES: usize = 1
    + MAX_UVARINT_LEN
    + POLICIES_PER_PAGE
        * (2 * MAX_UVARINT_LEN + MAX_POLICY_RECORD_BYTES + BOUNDS.max_endorsement_bytes);
pub const MAX_SIGNED_HEAD_RESPONSE_BYTES: usize = 1 + BOUNDS.max_signed_head_bytes;
pub const MAX_EQUIVOCATION_RESPONSE_BYTES: usize = 1 + CONFLICT_BOUNDS.max_equivocation_proof_bytes;
pub const MAX_GOVERNANCE_CONFLICT_RESPONSE_BYTES: usize = 1
    + MAX_UVARINT_LEN
    + CONFLICT_BOUNDS.max_governance_fork_conflict_bytes
    + CONFLICT_BOUNDS.max_policy_candidates * (MAX_UVARINT_LEN + MAX_POLICY_RECORD_BYTES);

/// A read-only query for one explicitly named collection. Pin every follow-up
/// to a verified CID so a concurrent rotation or branch switch can return
/// `NotFound` instead of splicing two branches into one response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectionRequest {
    /// `None` starts at genesis. Otherwise request the next full page boundary.
    Policies {
        after: Option<PolicyAnchor>,
    },
    SignedHead {
        policy_cid: Cid,
    },
    EquivocationProof {
        position: HeadPosition,
        policy_cid: Cid,
    },
    /// Both disjoint and overlapping governance quorums use the same query.
    GovernanceConflict {
        policy_seq: u64,
        prev_policy_cid: Cid,
    },
}

impl CollectionRequest {
    #[must_use]
    pub const fn operation(&self) -> OperationId {
        match self {
            Self::Policies { .. } => OP_GET_POLICY_CHAIN,
            Self::SignedHead { .. } => OP_GET_SIGNED_HEAD,
            Self::EquivocationProof { .. } => OP_GET_EQUIVOCATION_PROOF,
            Self::GovernanceConflict { .. } => OP_GET_GOVERNANCE_CONFLICT,
        }
    }

    #[must_use]
    pub const fn response_limit(&self) -> usize {
        match self {
            Self::Policies { .. } => MAX_POLICY_PAGE_BYTES,
            Self::SignedHead { .. } => MAX_SIGNED_HEAD_RESPONSE_BYTES,
            Self::EquivocationProof { .. } => MAX_EQUIVOCATION_RESPONSE_BYTES,
            Self::GovernanceConflict { .. } => MAX_GOVERNANCE_CONFLICT_RESPONSE_BYTES,
        }
    }

    fn validate(&self) -> Result<(), PeerWireError> {
        let limit = BOUNDS.max_policy_chain_len as u64;
        let valid = match self {
            Self::Policies {
                after: Some(anchor),
            } => {
                anchor.accepted_policy_seq < limit - 1
                    && (anchor.accepted_policy_seq + 1).is_multiple_of(POLICIES_PER_PAGE as u64)
            }
            Self::Policies { after: None } | Self::SignedHead { .. } => true,
            Self::EquivocationProof { position, .. } => {
                position.policy_seq < limit && position.seq != 0
            }
            Self::GovernanceConflict { policy_seq, .. } => (1..limit).contains(policy_seq),
        };
        if !valid {
            return Err(malformed("invalid policy page, epoch or head sequence"));
        }
        Ok(())
    }

    pub fn encode(&self, id: &CollectionId, policy: FormatPolicy) -> Result<Bytes, PeerWireError> {
        check_wire_version_for_encode(policy)?;
        self.validate()?;
        let mut out = vec![PEER_WIRE_VERSION_DRAFT_V1];
        out.extend_from_slice(id.as_canonical_bytes());
        match self {
            Self::Policies { after: None } => encode_uvarint(0, &mut out),
            Self::Policies {
                after: Some(anchor),
            } => {
                encode_uvarint(anchor.accepted_policy_seq + 1, &mut out);
                out.extend_from_slice(anchor.accepted_policy_cid.as_canonical_bytes());
            }
            Self::SignedHead { policy_cid } => {
                out.extend_from_slice(policy_cid.as_canonical_bytes())
            }
            Self::EquivocationProof {
                position,
                policy_cid,
            } => {
                encode_uvarint(position.policy_seq, &mut out);
                encode_uvarint(position.seq, &mut out);
                out.extend_from_slice(policy_cid.as_canonical_bytes());
            }
            Self::GovernanceConflict {
                policy_seq,
                prev_policy_cid,
            } => {
                encode_uvarint(*policy_seq, &mut out);
                out.extend_from_slice(prev_policy_cid.as_canonical_bytes());
            }
        }
        Ok(out.into())
    }

    pub fn decode(
        op: &OperationId,
        frame: &[u8],
        policy: FormatPolicy,
    ) -> Result<(CollectionId, Self), PeerWireError> {
        let payload = split_and_validate_wire_version(
            frame,
            MAX_COLLECTION_REQUEST_BYTES,
            "empty collection request",
            policy,
        )?;
        let (id, mut rest) =
            CollectionId::decode_prefix(payload).map_err(|_| malformed("invalid collection ID"))?;
        let cid = |bytes: &[u8]| {
            Cid::from_canonical_bytes(bytes).map_err(|_| malformed("invalid collection policy CID"))
        };
        let request = if op == &OP_GET_POLICY_CHAIN {
            let start = take_number(&mut rest)?;
            let after = if start == 0 {
                finish(rest)?;
                None
            } else {
                Some(PolicyAnchor::new(start - 1, cid(rest)?))
            };
            Self::Policies { after }
        } else if op == &OP_GET_SIGNED_HEAD {
            Self::SignedHead {
                policy_cid: cid(rest)?,
            }
        } else if op == &OP_GET_EQUIVOCATION_PROOF {
            let position = HeadPosition::new(take_number(&mut rest)?, take_number(&mut rest)?);
            Self::EquivocationProof {
                position,
                policy_cid: cid(rest)?,
            }
        } else if op == &OP_GET_GOVERNANCE_CONFLICT {
            Self::GovernanceConflict {
                policy_seq: take_number(&mut rest)?,
                prev_policy_cid: cid(rest)?,
            }
        } else {
            return Err(malformed("unknown collection operation"));
        };
        request.validate()?;
        Ok((id, request))
    }
}

fn malformed(detail: &'static str) -> PeerWireError {
    PeerWireError::MalformedEncoding { detail }
}

pub(super) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    encode_uvarint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}

pub(super) fn take_number(input: &mut &[u8]) -> Result<u64, PeerWireError> {
    let (number, rest) =
        decode_uvarint(input).map_err(|_| malformed("invalid collection uvarint"))?;
    *input = rest;
    Ok(number)
}

pub(super) fn take_bytes<'a>(
    input: &mut &'a [u8],
    limit: usize,
) -> Result<&'a [u8], PeerWireError> {
    let len = usize::try_from(take_number(input)?)
        .map_err(|_| malformed("invalid collection record length"))?;
    if len > limit {
        return Err(PeerWireError::TooLarge { actual: len, limit });
    }
    let (record, rest) = input
        .split_at_checked(len)
        .ok_or_else(|| malformed("truncated collection record"))?;
    *input = rest;
    Ok(record)
}

pub(super) fn finish(rest: &[u8]) -> Result<(), PeerWireError> {
    if !rest.is_empty() {
        return Err(malformed("trailing bytes in collection frame"));
    }
    Ok(())
}
