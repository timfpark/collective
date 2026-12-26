//! Read one consistent, reverified snapshot. Never hold the storage permit
//! during network I/O or forward a peer-selected arbitrary object as a policy.

use std::pin::pin;

use collective_object::{
    Cid, HeadConflictClassification, PolicyConflictClassification, encode_equivocation_proof,
    encode_governance_fork_conflict, encode_policy_endorsement, encode_policy_equivocation_proof,
    encode_signed_head, encode_uvarint,
};
use collective_runtime::{Either, select_biased};
use collective_transport::{Bytes, OperationId, PeerContext, TransportError};

use super::codec::{CollectionRequest, MAX_POLICY_RECORD_BYTES, POLICIES_PER_PAGE, put_bytes};
use super::scope::CollectionService;
use crate::collection::{BOUNDS, CONFLICT_BOUNDS, CollectionStateError, HeadRejection, corrupt};
use crate::peer::map_local_store_read_error;
use crate::{Host, PEER_WIRE_VERSION_DRAFT_V1, PublishError};

impl CollectionService {
    pub(crate) async fn handle_request(
        &self,
        ctx: &PeerContext,
        op: &OperationId,
        payload: &[u8],
    ) -> Result<Bytes, TransportError> {
        let host = self.host.upgrade().ok_or(TransportError::Cancelled)?;
        let (id, request) = CollectionRequest::decode(op, payload, host.config.policy)
            .map_err(|_| TransportError::Rejected)?;
        if &id != self.access.scope.collection_id() {
            return Err(TransportError::Rejected);
        }
        match select_biased(
            pin!(ctx.cancel().cancelled()),
            pin!(self.response(&host, request)),
        )
        .await
        {
            Either::First(()) => Err(TransportError::Cancelled),
            Either::Second(result) => result.map_err(local_error),
        }
    }

    async fn response(
        &self,
        host: &Host,
        request: CollectionRequest,
    ) -> Result<Bytes, CollectionStateError> {
        let _permit = host.acquire_storage_write_permit().await?;
        let verifier = self.access.verifier.as_ref();
        let id = self.access.scope.collection_id();
        let policy = host.config.policy;
        let mut state = host.load_policies_locked(id, verifier).await?;
        let chain = &state.policy_chain;
        let mut out = vec![PEER_WIRE_VERSION_DRAFT_V1];
        match request {
            CollectionRequest::Policies { after } => {
                let start = if let Some(anchor) = after {
                    let epoch = anchor.accepted_policy_seq;
                    if chain.entry_at(epoch).map(|e| &e.policy_cid)
                        != Some(&anchor.accepted_policy_cid)
                    {
                        return Err(CollectionStateError::UnknownCollection);
                    }
                    epoch as usize + 1
                } else {
                    0
                };
                let entries = chain.entries();
                if start >= entries.len() {
                    return Err(CollectionStateError::UnknownCollection);
                }
                encode_uvarint(entries.len() as u64, &mut out);
                for (epoch, entry) in entries
                    .iter()
                    .enumerate()
                    .skip(start)
                    .take(POLICIES_PER_PAGE)
                {
                    append_policy(host, &entry.policy_cid, &mut out).await?;
                    if epoch != 0 {
                        put_bytes(
                            &mut out,
                            &encode_policy_endorsement(
                                &state.endorsements[epoch - 1],
                                &BOUNDS,
                                policy,
                            )?,
                        );
                    }
                }
            }
            CollectionRequest::SignedHead { policy_cid } => {
                host.load_heads_locked(&mut state, verifier).await?;
                let head = state
                    .latest_verified_head
                    .filter(|h| h.policy_cid() == &policy_cid)
                    .ok_or(HeadRejection::NoVerifiedHead)?;
                out.extend_from_slice(&encode_signed_head(&head, &BOUNDS, policy)?);
            }
            CollectionRequest::EquivocationProof {
                position,
                policy_cid,
            } => {
                if chain.entry_at(position.policy_seq).map(|e| &e.policy_cid) != Some(&policy_cid) {
                    return Err(CollectionStateError::NoConflict);
                }
                let (_, heads) = host
                    .retained_heads_locked(id, position, &policy_cid)
                    .await?;
                if heads
                    .first()
                    .is_none_or(|h| h.position() != position || h.policy_cid() != &policy_cid)
                {
                    return Err(CollectionStateError::NoConflict);
                }
                let HeadConflictClassification::Equivocation { proof, .. } =
                    host.classify_heads(chain, &heads, verifier)?
                else {
                    return Err(CollectionStateError::NoConflict);
                };
                out.extend_from_slice(&encode_equivocation_proof(
                    &proof,
                    &BOUNDS,
                    &CONFLICT_BOUNDS,
                    policy,
                )?);
            }
            CollectionRequest::GovernanceConflict {
                policy_seq,
                prev_policy_cid,
            } => {
                if chain.entry_at(policy_seq - 1).map(|e| &e.policy_cid) != Some(&prev_policy_cid) {
                    return Err(CollectionStateError::NoConflict);
                }
                host.load_fork_at_locked(&mut state, policy_seq, verifier)
                    .await?;
                match state.governance_conflict {
                    Some(PolicyConflictClassification::Equivocation { proof, .. })
                        if proof.policy_seq() == policy_seq =>
                    {
                        put_bytes(
                            &mut out,
                            &encode_policy_equivocation_proof(
                                &proof,
                                &BOUNDS,
                                &CONFLICT_BOUNDS,
                                policy,
                            )?,
                        );
                        for cert in [proof.endorsement_a(), proof.endorsement_b()] {
                            append_policy(host, cert.policy_cid(), &mut out).await?;
                        }
                    }
                    Some(PolicyConflictClassification::GovernanceFork { conflict, .. })
                        if conflict.policy_seq() == policy_seq =>
                    {
                        put_bytes(
                            &mut out,
                            &encode_governance_fork_conflict(
                                &conflict,
                                &BOUNDS,
                                &CONFLICT_BOUNDS,
                                policy,
                            )?,
                        );
                        for cert in conflict.endorsements() {
                            append_policy(host, cert.policy_cid(), &mut out).await?;
                        }
                    }
                    _ => return Err(CollectionStateError::NoConflict),
                }
            }
        }
        Ok(out.into())
    }
}

async fn append_policy(
    host: &Host,
    cid: &Cid,
    out: &mut Vec<u8>,
) -> Result<(), CollectionStateError> {
    let raw = host.store.get_object(cid).await?;
    if raw.len() > MAX_POLICY_RECORD_BYTES {
        return Err(corrupt("oversized local policy record"));
    }
    cid.verify_raw_bytes_within_bounds(&raw, &host.config.bounds, host.config.policy)
        .map_err(PublishError::Object)?;
    put_bytes(out, &raw);
    Ok(())
}

fn local_error(err: CollectionStateError) -> TransportError {
    match err {
        CollectionStateError::Storage(PublishError::ShutDown) => TransportError::Cancelled,
        CollectionStateError::Storage(PublishError::LocalStore(err)) => {
            map_local_store_read_error(err)
        }
        CollectionStateError::UnknownCollection
        | CollectionStateError::NoConflict
        | CollectionStateError::Head(_)
        | CollectionStateError::Verification(_)
        | CollectionStateError::Storage(PublishError::Object(_)) => TransportError::NotFound,
        _ => TransportError::Overloaded,
    }
}
