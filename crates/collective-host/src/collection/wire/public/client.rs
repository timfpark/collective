//! Follow only authenticated links. A live head raises the rollback floor
//! before a missing predecessor or commit can interrupt the exchange.

use collective_object::public_collection::{
    Error, Failure, MAX_CHAIN, Outcome, Reader, Request, Step, collection_id, decode_collection_id,
};
use collective_object::{Cid, CollectionId, FormatPolicy::DurableOnly, HeadPosition};
use collective_runtime::CancellationToken;
use collective_transport::{
    Bytes, CallOptions, ClientRole, ContactScope, PeerId, PeerTransport, RoutedSession,
    ServingRole, SessionQuery, TransportError,
};

use super::codec::Reply;
use super::{
    MAX_PROOF_BYTES, MAX_PUBLIC_RELEASE_HEADS, OP_GET_PUBLIC_RELEASE, PublicReleaseError,
    PublicReleasePage as Page, check_outcome, decode_head, head_hash,
};
use crate::{PeerClient, PeerClientError, PeerWireError};

/// Keep one verifier per independently chosen collection across calls,
/// including failed calls. This is proof progress, not a readable pointer.
pub struct PublicReleaseReader {
    id: CollectionId,
    budget: usize,
    proof: Option<Reader>,
}

impl PublicReleaseReader {
    /// `budget` bounds cumulative verification input using the frozen
    /// [`Reader`]'s accounting. Include rechecks of a signed body when its
    /// predecessor or commit arrives, as well as replays and retries.
    pub fn new(id: CollectionId, budget: usize) -> Result<Self, PublicReleaseError> {
        decode_collection_id(id.as_canonical_bytes(), DurableOnly)
            .map_err(|error| Failure(Step::CollectionId, error))?;
        Ok(Self {
            id,
            budget,
            proof: None,
        })
    }

    /// Inspect the accepted policy, floor, candidate evidence and contiguous
    /// public proof. `None` means genesis has not yet verified.
    #[must_use]
    pub fn proof(&self) -> Option<&Reader> {
        self.proof.as_ref()
    }
}

impl<T: PeerTransport> PeerClient<T> {
    /// Check one approved public release over an already established anonymous
    /// public-direct reader channel. The collection's canonical binary ID is
    /// the local session window tag. No discovery, fallback or automatic retry.
    ///
    /// Only signed public steps and separately permitted commit objects are
    /// requested. On success inspect [`Reader::proven_root`]; never switch
    /// readers on a stale outcome, an error, or before verifying the directory.
    /// `now` is supplied UTC seconds. `minimum` applies to the live head only.
    pub async fn get_public_release(
        &self,
        peer: &PeerId,
        reader: &mut PublicReleaseReader,
        now: u64,
        minimum: Option<HeadPosition>,
        cancel: &CancellationToken,
    ) -> Result<Outcome, PublicReleaseError> {
        if cancel.is_cancelled() {
            return Err(TransportError::Cancelled.into());
        }
        if self.policy != DurableOnly || self.collection.is_some() {
            return Err(TransportError::Rejected.into());
        }
        let query = SessionQuery {
            scope: ContactScope::PublicDirect,
            peer,
            collection: reader.id.as_canonical_bytes(),
            role: ClientRole::Reader,
        };
        let session = self
            .transport
            .scoped_session(query)
            .filter(|channel| {
                channel.matches(query)
                    && channel.verified().server().role == ServingRole::Server
                    && channel.verified().caller().is_none()
            })
            .ok_or(TransportError::Rejected)?;
        session.verified().check()?;
        let mut exchange = Exchange {
            client: PeerClient::new(session)
                .with_policy(DurableOnly)
                .with_bounds(self.bounds)
                .with_default_timeout(self.default_timeout),
            peer,
            id: &reader.id,
            cancel,
            remaining: MAX_PROOF_BYTES,
        };
        let first = exchange.page(Page::Genesis).await?;
        let proof = match &mut reader.proof {
            Some(proof) => {
                let id = collection_id(&first.raw, DurableOnly)
                    .map_err(|e| Failure(Step::Genesis, e))?;
                if id != reader.id {
                    return Err(Failure(Step::Genesis, Error::GenesisBindingMismatch).into());
                }
                proof
            }
            None => reader.proof.insert(Reader::start(
                reader.id.clone(),
                &first.raw,
                reader.budget,
                DurableOnly,
            )?),
        };
        exchange.policies(proof, first.more).await?;
        exchange.heads(proof, now, minimum).await
    }
}

struct Exchange<'a> {
    client: PeerClient<RoutedSession>,
    peer: &'a PeerId,
    id: &'a CollectionId,
    cancel: &'a CancellationToken,
    remaining: usize,
}

impl Exchange<'_> {
    fn charge(&mut self, bytes: &Bytes) -> Result<(), Failure> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or(Failure(Step::Chain, Error::ResourceLimit))?;
        Ok(())
    }

    async fn page(&mut self, page: Page) -> Result<Reply, PublicReleaseError> {
        let payload = page.encode(self.id).map_err(|_| TransportError::Rejected)?;
        let opts = CallOptions::new(self.client.default_timeout(), page.response_limit())
            .with_idempotent(true)
            .with_cancel(self.cancel.child_token());
        let frame = match self
            .client
            .transport
            .request(self.peer, OP_GET_PUBLIC_RELEASE, payload, opts)
            .await
        {
            Err(TransportError::NotFound) => {
                return Err(match page {
                    Page::Successor { .. } => Failure(Step::Chain, Error::MissingPolicy).into(),
                    Page::Predecessor { .. } => {
                        Failure(Step::Continuity, Error::MissingHead).into()
                    }
                    _ => TransportError::NotFound.into(),
                });
            }
            other => other?,
        };
        self.charge(&frame)?;
        page.read_reply(frame).map_err(|error| match error {
            PeerWireError::UnsupportedVersion { version }
            | PeerWireError::DraftNotAllowed { version } => {
                PublicReleaseError::UnsupportedVersion(version)
            }
            _ => TransportError::MalformedResponse.into(),
        })
    }

    async fn policies(
        &mut self,
        proof: &mut Reader,
        mut more: bool,
    ) -> Result<(), PublicReleaseError> {
        let mut epoch = 0;
        while more {
            if epoch + 1 >= MAX_CHAIN as u64 {
                return Err(Failure(Step::Chain, Error::BoundsExceeded).into());
            }
            let (cid, policy) = proof.policy_at(epoch).expect("verified predecessor");
            policy.check_schedule().map_err(|e| Failure(Step::Pin, e))?;
            epoch += 1;
            let reply = self
                .page(Page::Successor {
                    epoch,
                    previous: cid.clone(),
                })
                .await?;
            more = reply.more;
            match proof.policy(epoch, Some(&reply.raw), reply.certificate.as_deref()) {
                // The verifier merged matching evidence for an interior epoch.
                // Only a complete chain reaching our exact anchor can proceed.
                Err(Failure(Step::Order, Error::PolicyRollback)) if more => {}
                result => {
                    check_outcome(result?)?;
                }
            }
        }
        if epoch < proof.epoch() {
            return Err(Failure(Step::Order, Error::PolicyRollback).into());
        }
        Ok(())
    }

    async fn target(&mut self, cid: &Cid) -> Result<Bytes, PublicReleaseError> {
        let opts = self
            .client
            .default_call_options()
            .with_cancel(self.cancel.child_token());
        let bytes = self
            .client
            .get_object_with_options(self.peer, cid, opts)
            .await
            .map_err(|error| match error {
                PeerClientError::Transport(TransportError::NotFound) => {
                    Failure(Step::Target, Error::MissingTarget).into()
                }
                PeerClientError::Transport(error) => error.into(),
                other => PublicReleaseError::Target(other),
            })?;
        self.charge(&bytes)?;
        Ok(bytes)
    }

    async fn heads(
        &mut self,
        proof: &mut Reader,
        now: u64,
        minimum: Option<HeadPosition>,
    ) -> Result<Outcome, PublicReleaseError> {
        let (policy, _) = proof.policy_at(proof.epoch()).expect("verified policy");
        let mut raw = self
            .page(Page::Current {
                policy: policy.clone(),
            })
            .await?
            .raw;
        let floor = proof.floor();
        let mut pending = Vec::new();
        let mut descending = true;
        loop {
            let request = Request {
                now,
                historical: !pending.is_empty(),
                minimum,
            };
            let prior = proof.proven().map(|head| head.target.clone());
            // Only the authenticated verifier can ask for an earlier step
            // or an exact commit. Never follow a merely decoded target.
            let result = match proof.head(&raw, None, request) {
                Err(gap @ Failure(Step::Continuity, Error::MissingHead)) if descending => {
                    if pending.len() + 1 >= MAX_PUBLIC_RELEASE_HEADS {
                        return Err(Failure(Step::Continuity, Error::ResourceLimit).into());
                    }
                    let child = decode_head(&raw)?;
                    let hash = child.previous.as_ref().ok_or(gap)?;
                    let past = self
                        .page(Page::Predecessor { hash: hash.clone() })
                        .await?
                        .raw;
                    let parent = decode_head(&past)?;
                    if &head_hash(&parent)? != hash {
                        return Err(TransportError::MalformedResponse.into());
                    }
                    if parent.position() >= child.position() {
                        return Err(Failure(Step::Continuity, Error::PredecessorMismatch).into());
                    }
                    pending.push(raw);
                    raw = past;
                    continue;
                }
                Err(Failure(Step::Target, Error::MissingTarget)) => {
                    let commit = self.target(&decode_head(&raw)?.target).await?;
                    proof.head(&raw, Some(&commit), request)?
                }
                other => other?,
            };
            let outcome = check_outcome(result)?;
            if let Some(next) = pending.pop() {
                descending = false;
                raw = next;
                continue;
            }
            // Retrying a just-authenticated body with its missing proof is a
            // replay internally, but the caller saw a single live exchange.
            return Ok(if outcome == Outcome::Replay && proof.floor() > floor {
                if proof
                    .proven()
                    .is_some_and(|head| Some(&head.target) == prior.as_ref())
                {
                    Outcome::Refresh
                } else {
                    Outcome::Advance
                }
            } else {
                outcome
            });
        }
    }
}
