//! Public collection control is a projection of one explicitly supplied,
//! verified release. It never reads a draft head, enumerates a store or
//! grants access to a commit by virtue of its appearance in a signed body.

mod client;
mod codec;

use std::collections::BTreeMap;
use std::fmt;

use collective_object::public_collection::{
    Error, Failure, Fault, Head, MAX_CHAIN, MAX_RECORD, Outcome, Reader, Request, Step,
};
use collective_object::{CollectionId, FormatPolicy::DurableOnly, HeadHash};
use collective_transport::{Bytes, TransportError};

use crate::PeerClientError;

pub use client::PublicReleaseReader;
pub use codec::{MAX_PUBLIC_RELEASE_REQUEST_BYTES, OP_GET_PUBLIC_RELEASE, PublicReleasePage};

/// Includes the current head. This is a peer work limit, not a stored counter.
pub const MAX_PUBLIC_RELEASE_HEADS: usize = 1024;
const MAX_PROOF_BYTES: usize = 64 * 1024 * 1024;

/// Absence and denial remain distinct transport results. Missing required
/// continuations and targets are proof gaps, not an empty collection.
#[derive(Debug, PartialEq, Eq)]
pub enum PublicReleaseError {
    Transport(TransportError),
    UnsupportedVersion(u8),
    Proof(Failure),
    Target(PeerClientError),
    Conflict(Outcome),
}

impl PublicReleaseError {
    #[must_use]
    pub fn should_penalize_peer(&self) -> bool {
        match self {
            Self::Transport(error) => error.should_penalize_peer(),
            Self::Proof(failure) => failure.fault() == Fault::Peer,
            Self::Target(error) => error.should_penalize_peer(),
            Self::UnsupportedVersion(_) | Self::Conflict(_) => false,
        }
    }
}

impl From<Failure> for PublicReleaseError {
    fn from(error: Failure) -> Self {
        Self::Proof(error)
    }
}

impl From<TransportError> for PublicReleaseError {
    fn from(error: TransportError) -> Self {
        Self::Transport(error)
    }
}

impl fmt::Display for PublicReleaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(error) => error.fmt(f),
            Self::UnsupportedVersion(version) => {
                write!(f, "unsupported release wire version {version:#x}")
            }
            Self::Proof(error) => error.fmt(f),
            Self::Target(error) => error.fmt(f),
            Self::Conflict(outcome) => write!(f, "public release conflict: {outcome:?}"),
        }
    }
}

impl std::error::Error for PublicReleaseError {}

fn check_outcome(outcome: Outcome) -> Result<Outcome, PublicReleaseError> {
    match outcome {
        Outcome::GovernanceForkConflict
        | Outcome::PolicyEquivocationProof
        | Outcome::ConcurrentHeadConflict
        | Outcome::EquivocationProof => Err(PublicReleaseError::Conflict(outcome)),
        Outcome::Advance
        | Outcome::Refresh
        | Outcome::Replay
        | Outcome::Historical
        | Outcome::Stale => Ok(outcome),
    }
}

fn decode_head(raw: &[u8]) -> Result<Head, Failure> {
    Head::decode(raw, DurableOnly).map_err(|error| Failure(Step::Head, error))
}

fn head_hash(head: &Head) -> Result<HeadHash, Failure> {
    head.hash(DurableOnly)
        .map_err(|error| Failure(Step::Head, error))
}

/// Immutable control pages for one release, not permission to serve them.
/// The last head is fixed when this proof is built. A later publication
/// requires a new review and grant.
pub struct PublicRelease {
    id: CollectionId,
    tip: HeadHash,
    pages: BTreeMap<PublicReleasePage, Bytes>,
}

impl PublicRelease {
    /// Check the exact approved public proof from genesis. `successors` are
    /// (policy object, endorsement) pairs in epoch order. `steps` are (signed
    /// head, public commit) pairs in public order; a refresh needs no commit.
    /// Commit bytes are verified but **not** added to the control grant.
    /// Supply them separately through exact, authorized object reads.
    pub fn verify(
        id: CollectionId,
        genesis: &[u8],
        successors: &[(Bytes, Bytes)],
        steps: &[(Bytes, Option<Bytes>)],
    ) -> Result<Self, PublicReleaseError> {
        if successors.len() >= MAX_CHAIN || steps.len() > MAX_PUBLIC_RELEASE_HEADS {
            return Err(Failure(Step::Chain, Error::ResourceLimit).into());
        }
        if genesis.len() > MAX_RECORD {
            return Err(Failure(Step::Genesis, Error::BoundsExceeded).into());
        }
        let mut reader = Reader::start(id.clone(), genesis, MAX_PROOF_BYTES, DurableOnly)?;
        let mut pages = BTreeMap::new();
        let first = PublicReleasePage::Genesis;
        let reply = first.reply(genesis, None, !successors.is_empty());
        pages.insert(first, reply);
        for (index, (raw, commit)) in steps.iter().enumerate() {
            let head = decode_head(raw)?;
            while reader.epoch() < head.authority.epoch {
                let epoch = reader.epoch();
                let (previous, policy) = reader.policy_at(epoch).expect("accepted epoch");
                policy.check_schedule().map_err(|e| Failure(Step::Pin, e))?;
                let page = PublicReleasePage::Successor {
                    epoch: epoch + 1,
                    previous: previous.clone(),
                };
                let (object, cert) = successors
                    .get(epoch as usize)
                    .ok_or(Failure(Step::Chain, Error::MissingPolicy))?;
                if object.len() > MAX_RECORD {
                    return Err(Failure(Step::Policy, Error::BoundsExceeded).into());
                }
                check_outcome(reader.policy(epoch + 1, Some(object), Some(cert))?)?;
                let more = epoch as usize + 1 < successors.len();
                let reply = page.reply(object, Some(cert), more);
                pages.insert(page, reply);
            }
            // Deadlines are soft reader warnings, not expiry of the signature.
            let request = Request {
                now: 0,
                historical: false,
                minimum: None,
            };
            if check_outcome(reader.head(raw, commit.as_deref(), request)?)? == Outcome::Replay {
                return Err(Failure(Step::Order, Error::HeadRollback).into());
            }
            let page = if index + 1 == steps.len() {
                PublicReleasePage::Current {
                    policy: head.authority.policy,
                }
            } else {
                PublicReleasePage::Predecessor {
                    hash: head_hash(&head)?,
                }
            };
            let reply = page.reply(raw, None, false);
            pages.insert(page, reply);
        }
        if reader.epoch() as usize != successors.len() {
            return Err(Failure(Step::Chain, Error::MissingHead).into());
        }
        let tip = head_hash(
            reader
                .proven()
                .ok_or(Failure(Step::Continuity, Error::MissingHead))?,
        )?;
        Ok(Self { id, tip, pages })
    }

    #[must_use]
    pub fn collection_id(&self) -> &CollectionId {
        &self.id
    }

    #[must_use]
    pub fn head_hash(&self) -> &HeadHash {
        &self.tip
    }

    pub(super) fn selection(&self, frame: &[u8]) -> Result<PublicReleasePage, TransportError> {
        let (id, page) = PublicReleasePage::decode(frame).map_err(|_| TransportError::Rejected)?;
        if id != self.id {
            return Err(TransportError::Rejected);
        }
        Ok(page)
    }

    pub(crate) fn response(&self, frame: &[u8]) -> Result<Bytes, TransportError> {
        let page = self.selection(frame)?;
        self.pages
            .get(&page)
            .cloned()
            .ok_or(TransportError::Rejected)
    }
}
