//! A bounded offline proof walk, not a host or a readable selection. The
//! authenticated position can be ahead of the contiguous public history.

use super::*;
use crate::{
    CommitBounds, FormatPolicy::DurableOnly, HeadPosition, ObjectBounds, decode_commit_object,
};
use Step::{Chain, Continuity, Genesis, Governance, Order, Pin, Publisher, Target};
use alloc::collections::{BTreeMap, BTreeSet};

/// Where verification stopped, in the vocabulary of the public traces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    CollectionId,
    CollectionText,
    Genesis,
    Chain,
    Pin,
    Endorsement,
    Policy,
    Governance,
    Head,
    Publisher,
    Order,
    Continuity,
    Target,
}

/// Only a mismatch or an oversized raw object is evidence against a relay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Peer,
    Local,
    Gap,
    PostCid,
    PolicyGap,
    Protocol,
}

/// First failing verification step and its cause.
#[derive(Debug, PartialEq, Eq)]
pub struct Failure(pub Step, pub Error);

impl Failure {
    #[must_use]
    pub fn fault(&self) -> Fault {
        use Error::*;
        match self.1 {
            RawObjectTooLarge | CidMismatch | GenesisBindingMismatch => Fault::Peer,
            ResourceLimit => Fault::Local,
            MissingHead | MissingTarget => Fault::Gap,
            _ if self.0 == Target => Fault::PostCid,
            UnsupportedFormat | UnsupportedSchema(_) | DraftNotAllowed | MissingPolicy => {
                Fault::PolicyGap
            }
            _ => Fault::Protocol,
        }
    }
}

impl core::fmt::Display for Failure {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{:?} ({:?}): {}", self.0, self.fault(), self.1)
    }
}

impl core::error::Error for Failure {}

type Check<T> = core::result::Result<T, Failure>;

/// Result of one authenticated step. Conflicts and staleness are not
/// decoding failures, and no outcome establishes a readable directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Advance,
    Replay,
    Refresh,
    Stale,
    Historical,
    GovernanceForkConflict,
    PolicyEquivocationProof,
    ConcurrentHeadConflict,
    EquivocationProof,
}

fn check_quorum(quorum: &Quorum, signatures: &Signatures, input: &[u8]) -> Result<()> {
    for (key, sig) in signatures {
        if quorum.keys.binary_search(key).is_err() {
            return Err(Error::UnauthorizedSigner);
        }
        if !ed25519::verify(key, input, sig) {
            return Err(Error::InvalidSignature);
        }
    }
    if (signatures.len() as u64) < quorum.threshold {
        return Err(Error::InsufficientQuorum);
    }
    Ok(())
}

fn check_roles(policy: &Policy, prior: &[(Cid, Policy)]) -> Result<()> {
    let governance = &policy.governance.keys;
    let publishers = &policy.publishers.keys;
    if !governance.iter().chain(publishers).all(ed25519::valid_key) {
        return Err(Error::InvalidPublicKey);
    }
    let overlap =
        |keys: &[Key], others: &[Key]| keys.iter().any(|k| others.binary_search(k).is_ok());
    if overlap(governance, publishers)
        || prior.iter().any(|(_, old)| {
            overlap(governance, &old.publishers.keys) || overlap(publishers, &old.governance.keys)
        })
    {
        return Err(Error::RoleReuse);
    }
    Ok(())
}

/// Keyed by full policy CID or head body, never by the signatures.
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct Evidence {
    pub bodies: BTreeMap<Vec<u8>, BTreeMap<Key, Signature>>,
    pub overlapping: BTreeSet<Key>,
}

impl Evidence {
    fn merge(&mut self, body: &[u8], signatures: &Signatures, quorum: &Quorum) -> Result<()> {
        // Keep one slot beyond the disjoint limit for the first overlapping proof.
        let disjoint = quorum.keys.len() / quorum.threshold as usize;
        if self.bodies.len() > disjoint && !self.bodies.contains_key(body) {
            return Err(Error::ResourceLimit);
        }
        let signers = self.bodies.entry(body.to_vec()).or_default();
        for &(key, sig) in signatures {
            signers
                .entry(key)
                .and_modify(|old| *old = sig.min(*old))
                .or_insert(sig);
        }
        let mut seen = BTreeSet::new();
        for key in self.bodies.values().flat_map(BTreeMap::keys) {
            if !seen.insert(key) {
                self.overlapping.insert(*key);
            }
        }
        Ok(())
    }

    fn conflicted(&self) -> bool {
        self.bodies.len() > 1
    }
}

/// Inputs to a single head check. `now` is UTC seconds since the Unix epoch.
/// Historical evidence can fill gaps up to the floor, never move it. The
/// optional minimum applies only to live updates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request {
    pub now: u64,
    pub historical: bool,
    pub minimum: Option<HeadPosition>,
}

/// Verified evidence for one explicitly chosen collection. Only the verifier
/// can mutate this state. Retain it across pages, retries and rotations.
pub struct Reader {
    collection: CollectionId,
    branch: Vec<(Cid, Policy)>,
    policies: BTreeMap<u64, Evidence>,
    heads: BTreeMap<HeadPosition, Evidence>,
    frozen_epochs: BTreeSet<u64>,
    pending_audits: BTreeSet<HeadPosition>,
    floor: Option<HeadPosition>,
    proven: Vec<Proven>,
    remaining: usize,
}

struct Proven {
    head: Head,
    hash: HeadHash,
    root: Cid,
}

fn charge(remaining: &mut usize, step: Step, raw: &[u8]) -> Check<()> {
    *remaining = remaining
        .checked_sub(raw.len())
        .ok_or(Failure(step, Error::ResourceLimit))?;
    Ok(())
}

impl Reader {
    /// Bind the expected ID, check the entire genesis policy including unused
    /// keys, and set a cumulative input byte budget for this proof walk. Inputs
    /// are charged as reached, including failed attempts and replays.
    pub fn start(
        collection: CollectionId,
        raw: &[u8],
        mut byte_budget: usize,
        format: FormatPolicy,
    ) -> Check<Self> {
        durable(format).map_err(|e| Failure(Genesis, e))?;
        charge(&mut byte_budget, Genesis, raw)?;
        let entry = Policy::bound_genesis(&collection, raw).map_err(|e| Failure(Genesis, e))?;
        check_roles(&entry.1, &[]).map_err(|e| Failure(Genesis, e))?;
        if entry.1.epoch != 0 {
            return Err(Failure(Genesis, Error::PolicySequenceMismatch));
        }
        Ok(Self {
            collection,
            branch: alloc::vec![entry],
            policies: BTreeMap::new(),
            heads: BTreeMap::new(),
            frozen_epochs: BTreeSet::new(),
            pending_audits: BTreeSet::new(),
            floor: None,
            proven: Vec::new(),
            remaining: byte_budget,
        })
    }

    /// Highest accepted policy epoch, including genesis at zero.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        (self.branch.len() - 1) as u64
    }

    /// Accepted policy and its exact CID, not just the epoch number.
    #[must_use]
    pub fn policy_at(&self, epoch: u64) -> Option<(&Cid, &Policy)> {
        self.branch
            .get(usize::try_from(epoch).ok()?)
            .map(|(cid, policy)| (cid, policy))
    }

    /// Highest authenticated live position, even when the target is missing.
    #[must_use]
    pub fn floor(&self) -> Option<HeadPosition> {
        self.floor
    }

    /// Last contiguous public commit proof, not a freshness or readability claim.
    #[must_use]
    pub fn proven(&self) -> Option<&Head> {
        self.proven.last().map(|step| &step.head)
    }

    /// Bare data root from the last proven public commit. Its application
    /// schema and availability must still be checked before selection.
    #[must_use]
    pub fn proven_root(&self) -> Option<&Cid> {
        self.proven.last().map(|step| &step.root)
    }

    #[must_use]
    pub fn policy_evidence(&self, epoch: u64) -> Option<&Evidence> {
        self.policies.get(&epoch)
    }

    #[must_use]
    pub fn head_evidence(&self, position: HeadPosition) -> Option<&Evidence> {
        self.heads.get(&position)
    }

    /// `epoch` is the requested step, never taken from an unverified
    /// certificate. Check its predecessor's entire pin before either input.
    pub fn policy(
        &mut self,
        epoch: u64,
        raw: Option<&[u8]>,
        certificate: Option<&[u8]>,
    ) -> Check<Outcome> {
        if epoch >= MAX_CHAIN as u64 {
            return Err(Failure(Chain, Error::BoundsExceeded));
        }
        if epoch == 0 || epoch > self.epoch() + 1 {
            return Err(Failure(Chain, Error::MissingPolicy));
        }
        let (previous, parent) = &self.branch[epoch as usize - 1];
        parent.check_schedule().map_err(|e| Failure(Pin, e))?;
        let certificate = certificate.ok_or(Failure(Chain, Error::MissingPolicy))?;
        charge(&mut self.remaining, Step::Endorsement, certificate)?;
        let endorsement = Endorsement::decode(certificate, DurableOnly)
            .map_err(|e| Failure(Step::Endorsement, e))?;
        let a = &endorsement.authority;
        if a.collection != self.collection {
            return Err(Failure(Step::Endorsement, Error::CollectionIdMismatch));
        }
        if a.epoch != epoch {
            return Err(Failure(Step::Endorsement, Error::PolicySequenceMismatch));
        }
        a.check_format()
            .map_err(|e| Failure(Step::Endorsement, e))?;
        let raw = raw.ok_or(Failure(Chain, Error::MissingPolicy))?;
        charge(&mut self.remaining, Step::Policy, raw)?;
        let policy = Policy::decode(&a.policy, raw, true).map_err(|e| Failure(Step::Policy, e))?;
        check_roles(&policy, &self.branch[..epoch as usize])
            .map_err(|e| Failure(Step::Policy, e))?;
        if policy.epoch != epoch {
            return Err(Failure(Step::Policy, Error::PolicySequenceMismatch));
        }
        let Linkage::Successor {
            collection,
            previous: link,
        } = &policy.linkage
        else {
            return Err(Failure(Step::Policy, Error::PolicySequenceMismatch));
        };
        if *collection != self.collection {
            return Err(Failure(Step::Policy, Error::CollectionIdMismatch));
        }
        if link != previous {
            return Err(Failure(Step::Policy, Error::PrevPolicyCidMismatch));
        }
        check_quorum(
            &parent.governance,
            &endorsement.signatures,
            &endorsement
                .transcript(DurableOnly)
                .map_err(|e| Failure(Step::Endorsement, e))?,
        )
        .map_err(|e| Failure(Governance, e))?;

        if epoch > self.epoch() && self.policies.values().any(Evidence::conflicted) {
            return Err(Failure(Order, Error::GovernanceFrozen));
        }
        let group = self.policies.entry(epoch).or_default();
        group
            .merge(
                a.policy.as_canonical_bytes(),
                &endorsement.signatures,
                &parent.governance,
            )
            .map_err(|e| Failure(Order, e))?;
        if !group.overlapping.is_empty() {
            return Ok(Outcome::PolicyEquivocationProof);
        }
        if group.conflicted() {
            return Ok(Outcome::GovernanceForkConflict);
        }
        match epoch.cmp(&self.epoch()) {
            core::cmp::Ordering::Less => Err(Failure(Order, Error::PolicyRollback)),
            core::cmp::Ordering::Equal => Ok(Outcome::Replay),
            core::cmp::Ordering::Greater => {
                self.branch.push((a.policy.clone(), policy));
                Ok(Outcome::Advance)
            }
        }
    }

    fn authenticate<'a>(&mut self, raw: &'a [u8], historical: bool) -> Check<(Head, &'a [u8])> {
        if self.policies.values().any(Evidence::conflicted) {
            return Err(Failure(Order, Error::GovernanceFrozen));
        }
        charge(&mut self.remaining, Step::Head, raw)?;
        let (head, body) = Head::parse(raw).map_err(|e| Failure(Step::Head, e))?;
        let a = &head.authority;
        if a.collection != self.collection {
            return Err(Failure(Step::Head, Error::CollectionIdMismatch));
        }
        if !historical && a.epoch < self.epoch() {
            return Err(Failure(Step::Head, Error::HeadRollback));
        }
        if a.epoch > self.epoch() {
            return Err(Failure(Step::Head, Error::MissingPolicy));
        }
        let (cid, policy) = &self.branch[a.epoch as usize];
        a.check_format().map_err(|e| Failure(Step::Head, e))?;
        if a.policy != *cid {
            return Err(Failure(Step::Head, Error::PolicyCidMismatch));
        }
        head.check_previous_hash()
            .map_err(|e| Failure(Step::Head, e))?;
        if head.seq < policy.minimum {
            return Err(Failure(Step::Head, Error::HeadSeqBelowPolicyMin));
        }
        check_quorum(
            &policy.publishers,
            &head.signatures,
            &wire::publisher_input(body),
        )
        .map_err(|e| Failure(Publisher, e))?;
        Ok((head, body))
    }

    /// Check one live or historical head and any required public commit.
    /// An authenticated advance raises [`Self::floor`] *before* checking the
    /// target. Retry gaps on the same reader; never discard the higher floor.
    pub fn head(&mut self, raw: &[u8], commit: Option<&[u8]>, request: Request) -> Check<Outcome> {
        let (head, body) = self.authenticate(raw, request.historical)?;
        let position = head.position();
        if request.historical {
            if Some(position) > self.floor {
                return Err(Failure(Order, Error::MissingHead));
            }
        } else if Some(position) < self.floor.max(request.minimum) {
            return Err(Failure(Order, Error::HeadRollback));
        }
        let advances = Some(position) > self.floor;
        if advances && self.frozen_epochs.contains(&position.policy_seq) {
            return Err(Failure(Order, Error::EpochFrozen));
        }
        let policy = &self.branch[position.policy_seq as usize].1;
        let group = self.heads.entry(position).or_default();
        group
            .merge(body, &head.signatures, &policy.publishers)
            .map_err(|e| Failure(Order, e))?;
        if group.conflicted() {
            if group.overlapping.is_empty()
                || self
                    .proven
                    .iter()
                    .any(|prior| prior.head.position() == position)
            {
                self.proven.retain(|prior| prior.head.position() < position);
            }
            return Ok(if group.overlapping.is_empty() {
                self.pending_audits.insert(position);
                Outcome::ConcurrentHeadConflict
            } else {
                self.pending_audits.remove(&position);
                self.frozen_epochs.insert(position.policy_seq);
                Outcome::EquivocationProof
            });
        }
        if advances {
            self.floor = Some(position);
        }
        if self.pending_audits.first().is_some_and(|p| *p < position) {
            return Err(Failure(Order, Error::AuditRequired));
        }

        let stale = head
            .valid_until
            .is_some_and(|deadline| request.now > deadline);
        let mut outcome = Outcome::Replay;
        if self.proven().is_none_or(|prev| prev.position() < position) {
            let direct = self
                .proven()
                .is_some_and(|prev| self.direct_predecessor(prev, &head));
            let refresh = continuity(self.proven.last(), &head, policy.minimum, direct)
                .map_err(|e| Failure(Continuity, e))?;
            let root = if refresh {
                self.proven_root()
                    .expect("refresh of a proven commit")
                    .clone()
            } else {
                let raw = commit.ok_or(Failure(Target, Error::MissingTarget))?;
                charge(&mut self.remaining, Target, raw)?;
                check_commit(self.proven(), &head, raw)?
            };
            if advances {
                outcome = if refresh {
                    Outcome::Refresh
                } else {
                    Outcome::Advance
                };
            }
            self.proven.push(Proven {
                head,
                hash: head_hash(body),
                root,
            });
        }
        if request.historical {
            return Ok(Outcome::Historical);
        }
        if stale {
            return Ok(Outcome::Stale);
        }
        Ok(outcome)
    }

    fn direct_predecessor(&self, previous: &Head, head: &Head) -> bool {
        let prev = previous.position();
        if prev.policy_seq == head.authority.epoch {
            return prev.seq.checked_add(1) == Some(head.seq);
        }
        let prev_epoch_closed = prev.seq.checked_add(1).is_none_or(|next| {
            self.heads
                .get(&HeadPosition::new(prev.policy_seq, next))
                .is_some_and(Evidence::conflicted)
        });
        let intermediates_closed = (prev.policy_seq + 1..head.authority.epoch).all(|epoch| {
            let min = self.branch[epoch as usize].1.minimum;
            self.heads
                .get(&HeadPosition::new(epoch, min))
                .is_some_and(Evidence::conflicted)
        });
        prev_epoch_closed && intermediates_closed
    }
}

fn continuity(
    proof: Option<&Proven>,
    head: &Head,
    minimum: u64,
    direct_predecessor: bool,
) -> Result<bool> {
    let previous = proof.map(|step| &step.head);
    let expected_seq = match previous {
        Some(prev) if prev.authority.epoch == head.authority.epoch => prev.seq.checked_add(1),
        _ => Some(minimum),
    };
    if Some(head.seq) != expected_seq {
        return Err(Error::MissingHead);
    }
    match (proof, &head.previous) {
        (None, None) => {}
        (None, Some(_)) => return Err(Error::MissingHead),
        (Some(_), None) => return Err(Error::PredecessorMismatch),
        (Some(step), Some(hash)) if hash == &step.hash => {}
        (Some(_), Some(_)) => {
            return Err(if direct_predecessor {
                Error::PredecessorMismatch
            } else {
                Error::MissingHead
            });
        }
    }
    let refresh = previous.is_some_and(|prev| prev.target == head.target);
    let expected_number = match previous {
        None => Some(1),
        Some(prev) if refresh => Some(prev.publication_number),
        Some(prev) => prev.publication_number.checked_add(1),
    };
    if Some(head.publication_number) != expected_number {
        return Err(Error::PublicationMismatch);
    }
    Ok(refresh)
}

fn check_commit(previous: Option<&Head>, head: &Head, raw: &[u8]) -> Check<Cid> {
    let (_, commit) = decode_commit_object(
        &head.target,
        raw,
        None,
        &ObjectBounds::PUBLIC_V1,
        &CommitBounds::PUBLIC_V1,
        DurableOnly,
    )
    .map_err(|e| Failure(Target, e.into()))?;
    commit
        .data_root()
        .cid()
        .check_verifiable(DurableOnly)
        .map_err(|e| Failure(Target, e.into()))?;
    if !commit
        .parents()
        .iter()
        .map(|p| p.cid())
        .eq(previous.map(|p| &p.target))
    {
        return Err(Failure(Continuity, Error::ParentMismatch));
    }
    Ok(commit.data_root().cid().clone())
}
