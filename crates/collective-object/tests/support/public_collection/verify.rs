//! A bounded offline proof walk, not a host or a readable selection. The
//! authenticated position can be ahead of the contiguous public history.

use super::wire::{Endorsement, Head, Linkage, Policy, Quorum};
use super::*;
use alloc::collections::{BTreeMap, BTreeSet};
use collective_object::{
    CommitBounds, FormatPolicy::DurableOnly, HeadPosition, ObjectBounds, decode_commit_object,
};

pub trait Verifier {
    fn valid_key(&self, key: &Key) -> bool;
    fn verify_governance(&self, key: &Key, input: &[u8], signature: &Signature) -> bool;
    fn verify_publisher(&self, key: &Key, input: &[u8], signature: &Signature) -> bool;
}

#[derive(Debug, PartialEq, Eq)]
pub struct Failure<'a>(pub &'a str, pub Error);

impl Failure<'_> {
    pub fn fault(&self) -> &'static str {
        use Error::*;
        match self.1 {
            RawObjectTooLarge | CidMismatch | GenesisBindingMismatch => "Peer",
            ResourceLimit => "Local",
            MissingHead | MissingTarget => "Gap",
            _ if self.0 == "target" => "PostCid",
            UnsupportedFormat | UnsupportedSchema(_) | DraftNotAllowed | MissingPolicy => {
                "PolicyGap"
            }
            _ => "Protocol",
        }
    }
}

type Check<T> = core::result::Result<T, Failure<'static>>;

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

fn check_quorum(
    quorum: &Quorum,
    signatures: &Signatures,
    input: &[u8],
    verify: impl Fn(&Key, &[u8], &Signature) -> bool,
) -> Result<()> {
    for (key, sig) in signatures {
        if quorum.keys.binary_search(key).is_err() {
            return Err(Error::UnauthorizedSigner);
        }
        if !verify(key, input, sig) {
            return Err(Error::InvalidSignature);
        }
    }
    if (signatures.len() as u64) < quorum.threshold {
        return Err(Error::InsufficientQuorum);
    }
    Ok(())
}

fn check_roles(policy: &Policy, prior: &[(Cid, Policy)], verifier: &impl Verifier) -> Result<()> {
    let governance = &policy.governance.keys;
    let publishers = &policy.publishers.keys;
    if !governance
        .iter()
        .chain(publishers)
        .all(|key| verifier.valid_key(key))
    {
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
#[derive(Default, Debug, PartialEq, Eq)]
pub struct Evidence {
    pub bodies: BTreeMap<Vec<u8>, BTreeMap<Key, Signature>>,
    pub overlapping: BTreeSet<Key>,
}

impl Evidence {
    fn merge(&mut self, body: Vec<u8>, signatures: &Signatures) -> Result<()> {
        // At most 64 disjoint quorums. Still admit the next distinct
        // body: it may be the first proof of an overlapping signer.
        if self.bodies.len() > MAX_KEYS && !self.bodies.contains_key(&body) {
            return Err(Error::ResourceLimit);
        }
        let signers = self.bodies.entry(body).or_default();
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

#[derive(Default)]
pub struct Request {
    pub now: u64,
    pub historical: bool,
    pub minimum: Option<HeadPosition>,
}

pub struct Reader<'a, V> {
    verifier: &'a V,
    collection: CollectionId,
    branch: Vec<(Cid, Policy)>,
    pub policies: BTreeMap<u64, Evidence>,
    pub heads: BTreeMap<HeadPosition, Evidence>,
    pub floor: Option<HeadPosition>,
    proven: Vec<Head>,
}

impl<'a, V: Verifier> Reader<'a, V> {
    pub fn start(collection: CollectionId, raw: &[u8], verifier: &'a V) -> Check<Self> {
        let entry = Policy::genesis(&collection, raw).map_err(|e| Failure("genesis", e))?;
        check_roles(&entry.1, &[], verifier).map_err(|e| Failure("genesis", e))?;
        Ok(Self {
            verifier,
            collection,
            branch: alloc::vec![entry],
            policies: BTreeMap::new(),
            heads: BTreeMap::new(),
            floor: None,
            proven: Vec::new(),
        })
    }

    pub fn epoch(&self) -> u64 {
        (self.branch.len() - 1) as u64
    }

    pub fn proven(&self) -> Option<&Head> {
        self.proven.last()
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
            return Err(Failure("chain", Error::BoundsExceeded));
        }
        if epoch == 0 || epoch > self.epoch() + 1 {
            return Err(Failure("chain", Error::MissingPolicy));
        }
        let (previous, parent) = &self.branch[epoch as usize - 1];
        parent.check_schedule().map_err(|e| Failure("pin", e))?;
        let certificate = certificate.ok_or(Failure("chain", Error::MissingPolicy))?;
        let endorsement =
            Endorsement::decode(certificate).map_err(|e| Failure("endorsement", e))?;
        let a = &endorsement.authority;
        if a.collection != self.collection {
            return Err(Failure("endorsement", Error::CollectionIdMismatch));
        }
        if a.epoch != epoch {
            return Err(Failure("endorsement", Error::PolicySequenceMismatch));
        }
        a.check_format().map_err(|e| Failure("endorsement", e))?;
        let raw = raw.ok_or(Failure("chain", Error::MissingPolicy))?;
        let policy = Policy::successor(&a.policy, raw).map_err(|e| Failure("policy", e))?;
        check_roles(&policy, &self.branch[..epoch as usize], self.verifier)
            .map_err(|e| Failure("policy", e))?;
        if policy.epoch != epoch {
            return Err(Failure("policy", Error::PolicySequenceMismatch));
        }
        let Linkage::Successor {
            collection,
            previous: link,
        } = &policy.linkage
        else {
            return Err(Failure("policy", Error::PolicySequenceMismatch));
        };
        if *collection != self.collection {
            return Err(Failure("policy", Error::CollectionIdMismatch));
        }
        if link != previous {
            return Err(Failure("policy", Error::PrevPolicyCidMismatch));
        }
        check_quorum(
            &parent.governance,
            &endorsement.signatures,
            &endorsement.transcript(),
            |key, input, sig| self.verifier.verify_governance(key, input, sig),
        )
        .map_err(|e| Failure("governance", e))?;

        if epoch > self.epoch() && self.policies.values().any(Evidence::conflicted) {
            return Err(Failure("order", Error::GovernanceFrozen));
        }
        let group = self.policies.entry(epoch).or_default();
        group
            .merge(
                a.policy.as_canonical_bytes().to_vec(),
                &endorsement.signatures,
            )
            .map_err(|e| Failure("order", e))?;
        if !group.overlapping.is_empty() {
            return Ok(Outcome::PolicyEquivocationProof);
        }
        if group.conflicted() {
            return Ok(Outcome::GovernanceForkConflict);
        }
        match epoch.cmp(&self.epoch()) {
            core::cmp::Ordering::Less => Err(Failure("order", Error::PolicyRollback)),
            core::cmp::Ordering::Equal => Ok(Outcome::Replay),
            core::cmp::Ordering::Greater => {
                self.branch.push((a.policy.clone(), policy));
                Ok(Outcome::Advance)
            }
        }
    }

    fn authenticate(&self, raw: &[u8], historical: bool) -> Check<Head> {
        if self.policies.values().any(Evidence::conflicted) {
            return Err(Failure("order", Error::GovernanceFrozen));
        }
        let head = Head::decode(raw).map_err(|e| Failure("head", e))?;
        let a = &head.authority;
        if a.collection != self.collection {
            return Err(Failure("head", Error::CollectionIdMismatch));
        }
        if !historical && a.epoch < self.epoch() {
            return Err(Failure("head", Error::HeadRollback));
        }
        if a.epoch > self.epoch() {
            return Err(Failure("head", Error::MissingPolicy));
        }
        let (cid, policy) = &self.branch[a.epoch as usize];
        a.check_format().map_err(|e| Failure("head", e))?;
        if a.policy != *cid {
            return Err(Failure("head", Error::PolicyCidMismatch));
        }
        if head.seq < policy.minimum {
            return Err(Failure("head", Error::HeadSeqBelowPolicyMin));
        }
        check_quorum(
            &policy.publishers,
            &head.signatures,
            &head.transcript(),
            |key, input, sig| self.verifier.verify_publisher(key, input, sig),
        )
        .map_err(|e| Failure("publisher", e))?;
        Ok(head)
    }

    pub fn head(&mut self, raw: &[u8], commit: Option<&[u8]>, request: Request) -> Check<Outcome> {
        let head = self.authenticate(raw, request.historical)?;
        let position = head.position();
        if request.historical {
            if Some(position) > self.floor {
                return Err(Failure("order", Error::MissingHead));
            }
        } else if Some(position) < self.floor.max(request.minimum) {
            return Err(Failure("order", Error::HeadRollback));
        }
        let advances = Some(position) > self.floor;
        if advances
            && self
                .heads
                .iter()
                .any(|(p, e)| p.policy_seq == position.policy_seq && !e.overlapping.is_empty())
        {
            return Err(Failure("order", Error::EpochFrozen));
        }
        let group = self.heads.entry(position).or_default();
        group
            .merge(head.body(), &head.signatures)
            .map_err(|e| Failure("order", e))?;
        if group.conflicted() {
            if group.overlapping.is_empty()
                || self.proven.iter().any(|prior| prior.position() == position)
            {
                self.proven.retain(|prior| prior.position() < position);
            }
            return Ok(if group.overlapping.is_empty() {
                Outcome::ConcurrentHeadConflict
            } else {
                Outcome::EquivocationProof
            });
        }
        if advances {
            self.floor = Some(position);
        }
        if self
            .heads
            .range(..position)
            .any(|(_, e)| e.conflicted() && e.overlapping.is_empty())
        {
            return Err(Failure("order", Error::AuditRequired));
        }

        let mut outcome = Outcome::Replay;
        if self.proven().is_none_or(|prev| prev.position() < position) {
            let minimum = self.branch[position.policy_seq as usize].1.minimum;
            let direct = self
                .proven()
                .is_some_and(|prev| self.direct_predecessor(prev, &head));
            let refresh = continuity(self.proven(), &head, minimum, direct)
                .map_err(|e| Failure("continuity", e))?;
            if !refresh {
                let raw = commit.ok_or(Failure("target", Error::MissingTarget))?;
                check_commit(self.proven(), &head, raw)?;
            }
            if advances {
                outcome = if refresh {
                    Outcome::Refresh
                } else {
                    Outcome::Advance
                };
            }
            self.proven.push(head.clone());
        }
        if request.historical {
            return Ok(Outcome::Historical);
        }
        if head
            .valid_until
            .is_some_and(|deadline| request.now > deadline)
        {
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
    previous: Option<&Head>,
    head: &Head,
    minimum: u64,
    direct_predecessor: bool,
) -> Result<bool> {
    let expected_seq = match previous {
        Some(prev) if prev.authority.epoch == head.authority.epoch => prev.seq.checked_add(1),
        _ => Some(minimum),
    };
    if Some(head.seq) != expected_seq {
        return Err(Error::MissingHead);
    }
    match (previous, &head.previous) {
        (None, None) => {}
        (None, Some(_)) => return Err(Error::MissingHead),
        (Some(_), None) => return Err(Error::PredecessorMismatch),
        (Some(prev), Some(hash)) if *hash == head_hash(&prev.body()) => {}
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

fn check_commit(previous: Option<&Head>, head: &Head, raw: &[u8]) -> Check<()> {
    let (_, commit) = decode_commit_object(
        &head.target,
        raw,
        None,
        &ObjectBounds::PUBLIC_V1,
        &CommitBounds::PUBLIC_V1,
        DurableOnly,
    )
    .map_err(|e| Failure("target", e.into()))?;
    commit
        .data_root()
        .cid()
        .check_verifiable(DurableOnly)
        .map_err(|e| Failure("target", e.into()))?;
    if !commit
        .parents()
        .iter()
        .map(|p| p.cid())
        .eq(previous.map(|p| &p.target))
    {
        return Err(Failure("continuity", Error::ParentMismatch));
    }
    Ok(())
}
