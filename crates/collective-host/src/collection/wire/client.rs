//! Authenticate each reply before exposing it to the local state machine.

use std::fmt;

use collective_object::{
    COLLECTION_RECORD_DOMAIN_MAGIC, CollectionError, CollectionRecordKind, EquivocationProof,
    GovernanceForkConflict, HeadPosition, PolicyAnchor, PolicyChainInput, PolicyChainStep,
    PolicyEndorsement, PolicyEquivocationProof, SignedHead, VerifiedPolicyChain,
    decode_equivocation_proof, decode_governance_fork_conflict, decode_policy_endorsement,
    decode_policy_equivocation_proof, decode_signed_head, verify_equivocation_proof,
    verify_governance_fork_conflict, verify_policy_chain, verify_policy_equivocation_proof,
    verify_signed_head,
};
use collective_transport::{Bytes, CallOptions, PeerId, PeerTransport, TransportError};

use super::codec::{
    CollectionRequest, MAX_POLICY_RECORD_BYTES, POLICIES_PER_PAGE, finish, take_bytes, take_number,
};
use super::scope::CollectionAccess;
use crate::collection::{BOUNDS, CONFLICT_BOUNDS};
use crate::wire::{PeerWireError, split_and_validate_wire_version};
use crate::{CollectionStateError, CollectionVerifier, Host, PeerClient};

/// A policy gap is not evidence of bad behavior. A wire or authentication
/// violation, including a noncanonical but correctly signed policy, is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectionPeerError {
    Transport(TransportError),
    UnsupportedFormat(CollectionError),
    Rollback(CollectionError),
}

impl CollectionPeerError {
    #[must_use]
    pub const fn should_penalize_peer(&self) -> bool {
        matches!(self, Self::Transport(TransportError::MalformedResponse))
    }

    #[must_use]
    pub const fn should_try_another_peer(&self) -> bool {
        match self {
            Self::Transport(err) => err.should_try_another_peer(),
            Self::UnsupportedFormat(_) => false,
            Self::Rollback(_) => true,
        }
    }
}

impl From<TransportError> for CollectionPeerError {
    fn from(err: TransportError) -> Self {
        Self::Transport(err)
    }
}

impl From<PeerWireError> for CollectionPeerError {
    fn from(_: PeerWireError) -> Self {
        Self::Transport(TransportError::MalformedResponse)
    }
}

impl From<CollectionError> for CollectionPeerError {
    fn from(err: CollectionError) -> Self {
        match err {
            CollectionError::UnsupportedFormat { .. } => Self::UnsupportedFormat(err),
            CollectionError::HeadSeqBelowPolicyMin { .. }
            | CollectionError::HeadRollback { .. }
            | CollectionError::PolicyRollback { .. } => Self::Rollback(err),
            _ => Self::Transport(TransportError::MalformedResponse),
        }
    }
}

impl fmt::Display for CollectionPeerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(err) => err.fmt(f),
            Self::UnsupportedFormat(err) | Self::Rollback(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for CollectionPeerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(err) => Some(err),
            Self::UnsupportedFormat(err) | Self::Rollback(err) => Some(err),
        }
    }
}

/// Fully authenticated policy chain, including exact raw objects and their
/// detached certificates. No prefix is installed on a failed exchange.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedPolicyChain {
    pub verified: VerifiedPolicyChain,
    pub genesis_raw_bytes: Bytes,
    pub successors: Vec<(Bytes, PolicyEndorsement)>,
}

impl FetchedPolicyChain {
    /// Recheck against the host's current durable branch and rollback floor.
    pub async fn accept(
        &self,
        host: &Host,
        verifier: &dyn CollectionVerifier,
    ) -> Result<PolicyAnchor, CollectionStateError> {
        let steps: Vec<_> = self
            .successors
            .iter()
            .map(|(raw, endorsement)| PolicyChainStep {
                raw_policy_bytes: raw,
                endorsement,
            })
            .collect();
        host.accept_policy_chain(
            self.verified.collection_id(),
            PolicyChainInput::new(&self.genesis_raw_bytes, &steps),
            verifier,
        )
        .await
    }
}

/// The kind is determined by the verified signer sets, not a remote verdict.
/// Exact policy objects accompany the proof in canonical endorsement order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FetchedGovernanceConflict {
    Equivocation {
        proof: PolicyEquivocationProof,
        records: [Bytes; 2],
    },
    Fork {
        conflict: GovernanceForkConflict,
        records: Vec<Bytes>,
    },
}

impl FetchedGovernanceConflict {
    /// Retain evidence without trusting either successor.
    pub async fn accept(
        &self,
        host: &Host,
        verifier: &dyn CollectionVerifier,
    ) -> Result<(), CollectionStateError> {
        match self {
            Self::Equivocation { proof, records } => {
                host.accept_policy_equivocation_proof(
                    proof.collection_id(),
                    proof,
                    &records[0],
                    &records[1],
                    verifier,
                )
                .await
            }
            Self::Fork { conflict, records } => {
                let raw: Vec<_> = records.iter().map(Bytes::as_ref).collect();
                host.accept_governance_fork_conflict(
                    conflict.collection_id(),
                    conflict,
                    &raw,
                    verifier,
                )
                .await
            }
        }
    }
}

impl<T: PeerTransport> PeerClient<T> {
    fn collection_access(
        &self,
        peer: &PeerId,
        chain: Option<&VerifiedPolicyChain>,
    ) -> Result<&CollectionAccess, CollectionPeerError> {
        let access = self.collection.as_ref().ok_or(TransportError::Rejected)?;
        access.scope.admit(Some(peer))?;
        if access.cancel.is_cancelled() {
            return Err(TransportError::Cancelled.into());
        }
        let id = access.scope.collection_id();
        if chain.is_some_and(|chain| chain.collection_id() != id) {
            return Err(TransportError::Rejected.into());
        }
        id.check_verifiable(self.policy)?;
        Ok(access)
    }

    async fn collection_call(
        &self,
        peer: &PeerId,
        access: &CollectionAccess,
        request: CollectionRequest,
    ) -> Result<Bytes, CollectionPeerError> {
        let payload = request
            .encode(access.scope.collection_id(), self.policy)
            .map_err(|_| TransportError::Rejected)?;
        let limit = request.response_limit();
        let opts = CallOptions::new(self.default_timeout, limit)
            .with_idempotent(true)
            .with_cancel(access.cancel.child_token());
        let frame = self
            .transport
            .request(peer, request.operation(), payload, opts)
            .await?;
        split_and_validate_wire_version(&frame, limit, "empty collection response", self.policy)?;
        Ok(frame.slice(1..))
    }

    /// Fetch the named peer's chain from genesis. Check the authenticated
    /// schedule before inspecting each successor or dialing for the next page.
    pub async fn get_policy_chain(
        &self,
        peer: &PeerId,
    ) -> Result<FetchedPolicyChain, CollectionPeerError> {
        let access = self.collection_access(peer, None)?;
        let mut frame = self
            .collection_call(peer, access, CollectionRequest::Policies { after: None })
            .await?;
        let mut rest = frame.as_ref();
        let mut count = policy_count(&mut rest, 0)?;
        let genesis = take_bytes(&mut rest, MAX_POLICY_RECORD_BYTES)?;
        let mut verified = verify_policy_chain(
            access.scope.collection_id(),
            PolicyChainInput::genesis_only(genesis),
            None,
            &self.bounds,
            &BOUNDS,
            self.policy,
            |key, body, sig| access.verifier.verify_governance(key, body, sig),
        )?;
        let genesis_raw_bytes = frame.slice_ref(genesis);
        let mut successors = Vec::new();
        while verified.entries().len() < count {
            verified
                .active_policy()
                .next_policy_format()
                .validate_supported(self.policy)?;
            let start = verified.entries().len();
            if start.is_multiple_of(POLICIES_PER_PAGE) {
                finish(rest)?;
                let request = CollectionRequest::Policies {
                    after: Some(verified.as_anchor()),
                };
                frame = self.collection_call(peer, access, request).await?;
                rest = frame.as_ref();
                count = policy_count(&mut rest, start)?;
            }
            let raw = take_bytes(&mut rest, MAX_POLICY_RECORD_BYTES)?;
            let cert = decode_policy_endorsement(
                take_bytes(&mut rest, BOUNDS.max_endorsement_bytes)?,
                &BOUNDS,
                self.policy,
            )?;
            verified.verify_and_append(
                PolicyChainStep {
                    raw_policy_bytes: raw,
                    endorsement: &cert,
                },
                &self.bounds,
                &BOUNDS,
                self.policy,
                |key, body, sig| access.verifier.verify_governance(key, body, sig),
            )?;
            successors.push((frame.slice_ref(raw), cert));
        }
        finish(rest)?;
        Ok(FetchedPolicyChain {
            verified,
            genesis_raw_bytes,
            successors,
        })
    }

    /// Authenticate a head under the supplied active policy. Only
    /// [`Host::accept_head`] compares and updates the local rollback floor.
    pub async fn get_signed_head(
        &self,
        peer: &PeerId,
        chain: &VerifiedPolicyChain,
    ) -> Result<SignedHead, CollectionPeerError> {
        let access = self.collection_access(peer, Some(chain))?;
        let request = CollectionRequest::SignedHead {
            policy_cid: chain.active_policy_cid().clone(),
        };
        let frame = self.collection_call(peer, access, request).await?;
        let head = decode_signed_head(&frame, &BOUNDS, self.policy)?;
        if head.policy_seq() != chain.active_policy_seq() {
            return Err(TransportError::MalformedResponse.into());
        }
        verify_signed_head(
            &head,
            chain,
            None,
            &BOUNDS,
            self.policy,
            |key, body, sig| access.verifier.verify_publisher(key, body, sig),
        )?;
        Ok(head)
    }

    /// Pull a publisher proof at an exact position, even after supersession.
    pub async fn get_equivocation_proof(
        &self,
        peer: &PeerId,
        chain: &VerifiedPolicyChain,
        position: HeadPosition,
    ) -> Result<EquivocationProof, CollectionPeerError> {
        let access = self.collection_access(peer, Some(chain))?;
        let entry = chain
            .entry_at(position.policy_seq)
            .ok_or(TransportError::Rejected)?;
        let request = CollectionRequest::EquivocationProof {
            position,
            policy_cid: entry.policy_cid.clone(),
        };
        let frame = self.collection_call(peer, access, request).await?;
        let proof = decode_equivocation_proof(&frame, &BOUNDS, &CONFLICT_BOUNDS, self.policy)?;
        if proof.position() != position {
            return Err(TransportError::MalformedResponse.into());
        }
        verify_equivocation_proof(
            &proof,
            chain,
            &BOUNDS,
            &CONFLICT_BOUNDS,
            self.policy,
            |key, body, sig| access.verifier.verify_publisher(key, body, sig),
        )?;
        Ok(proof)
    }

    /// Pull a governance fork or proof under the verified shared parent.
    /// No out-of-scope `GetObject` follow-ups are needed for competing records.
    pub async fn get_governance_conflict(
        &self,
        peer: &PeerId,
        chain: &VerifiedPolicyChain,
        policy_seq: u64,
    ) -> Result<FetchedGovernanceConflict, CollectionPeerError> {
        let access = self.collection_access(peer, Some(chain))?;
        let parent = policy_seq
            .checked_sub(1)
            .and_then(|seq| chain.entry_at(seq))
            .ok_or(TransportError::Rejected)?;
        parent
            .record
            .next_policy_format()
            .validate_supported(self.policy)?;
        let request = CollectionRequest::GovernanceConflict {
            policy_seq,
            prev_policy_cid: parent.policy_cid.clone(),
        };
        let frame = self.collection_call(peer, access, request).await?;
        let mut rest = frame.as_ref();
        let record = take_bytes(
            &mut rest,
            CONFLICT_BOUNDS.max_governance_fork_conflict_bytes,
        )?;
        let kind = record.get(COLLECTION_RECORD_DOMAIN_MAGIC.len()).copied();
        match kind {
            Some(CollectionRecordKind::DRAFT_POLICY_EQUIVOCATION_PROOF) => {
                let proof = decode_policy_equivocation_proof(
                    record,
                    &BOUNDS,
                    &CONFLICT_BOUNDS,
                    self.policy,
                )?;
                if proof.policy_seq() != policy_seq {
                    return Err(TransportError::MalformedResponse.into());
                }
                let a = take_bytes(&mut rest, MAX_POLICY_RECORD_BYTES)?;
                let b = take_bytes(&mut rest, MAX_POLICY_RECORD_BYTES)?;
                finish(rest)?;
                verify_policy_equivocation_proof(
                    &proof,
                    a,
                    b,
                    chain,
                    &self.bounds,
                    &BOUNDS,
                    &CONFLICT_BOUNDS,
                    self.policy,
                    |key, body, sig| access.verifier.verify_governance(key, body, sig),
                )?;
                Ok(FetchedGovernanceConflict::Equivocation {
                    proof,
                    records: [frame.slice_ref(a), frame.slice_ref(b)],
                })
            }
            Some(CollectionRecordKind::DRAFT_GOVERNANCE_FORK_CONFLICT) => {
                let conflict = decode_governance_fork_conflict(
                    record,
                    &BOUNDS,
                    &CONFLICT_BOUNDS,
                    self.policy,
                )?;
                if conflict.policy_seq() != policy_seq {
                    return Err(TransportError::MalformedResponse.into());
                }
                let raw: Vec<_> = conflict
                    .endorsements()
                    .iter()
                    .map(|_| take_bytes(&mut rest, MAX_POLICY_RECORD_BYTES))
                    .collect::<Result<_, _>>()?;
                finish(rest)?;
                verify_governance_fork_conflict(
                    &conflict,
                    &raw,
                    chain,
                    &self.bounds,
                    &BOUNDS,
                    &CONFLICT_BOUNDS,
                    self.policy,
                    |key, body, sig| access.verifier.verify_governance(key, body, sig),
                )?;
                Ok(FetchedGovernanceConflict::Fork {
                    conflict,
                    records: raw
                        .into_iter()
                        .map(|bytes| frame.slice_ref(bytes))
                        .collect(),
                })
            }
            _ => Err(TransportError::MalformedResponse.into()),
        }
    }
}

fn policy_count(rest: &mut &[u8], start: usize) -> Result<usize, CollectionPeerError> {
    let count = take_number(rest)?;
    if count <= start as u64 || count > BOUNDS.max_policy_chain_len as u64 {
        return Err(TransportError::MalformedResponse.into());
    }
    Ok(count as usize)
}
