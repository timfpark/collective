//! Offline authority evidence, separate from a folder binding. Walk both
//! chains from genesis in lockstep so a rival at an older epoch cannot be
//! hidden by a longer branch or a different set of valid signatures.

use collective_object::public_collection::{
    self as v1, Authority, Endorsement, Head, Key, Linkage, Outcome, Policy, Quorum, Reader,
};
use collective_object::{CollectionId, FormatPolicy::DurableOnly, PolicySchema};
use collective_runtime::{DeterministicRng, RngSource};
use collective_tokio::os_rng_source;
use serde::{Deserialize, Serialize};

use super::{Failure, Result};

const BUDGET: usize = 2 * 1024 * 1024;

/// Each nonempty group contains the evidence for the next consecutive
/// epoch, including any rival candidates. Never infer a missing step.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Proof {
    pub genesis: Vec<u8>,
    pub epochs: Vec<Vec<Successor>>,
}

#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Successor {
    pub policy: Vec<u8>,
    pub endorsement: Vec<u8>,
}

#[derive(PartialEq, Eq)]
pub(super) struct Verified {
    pub proof: Proof,
    pub authority: Authority,
    pub policy: Policy,
    pub floor: Option<Head>,
    writer_profile: bool,
}

impl Proof {
    pub(super) fn genesis(publisher: Key, governor: Key, offline: Key) -> Result<Verified> {
        let mut salt = [0; 32];
        os_rng_source()
            .map_err(|_| Failure::Unavailable)?
            .crypto_stream("publisher-genesis")
            .fill_bytes(&mut salt);
        let mut governors = vec![governor, offline];
        governors.sort_unstable();
        let policy = Policy {
            epoch: 0,
            linkage: Linkage::Genesis(salt),
            next_format: v1::PUBLIC_FORMAT,
            next_schema: PolicySchema::new(v1::POLICY).map_err(|_| Failure::Policy)?,
            governance: Quorum {
                threshold: 1,
                keys: governors,
            },
            publishers: Quorum {
                threshold: 1,
                keys: vec![publisher],
            },
            minimum: 1,
        };
        let object = policy.encode(DurableOnly).map_err(|_| Failure::Policy)?;
        let genesis = object.raw_bytes().to_vec();
        let id = v1::collection_id(&genesis, DurableOnly).map_err(|_| Failure::Policy)?;
        Self {
            genesis,
            epochs: Vec::new(),
        }
        .verify(&id, None, None)
    }

    pub(super) fn verify(
        &self,
        id: &CollectionId,
        retained: Option<&Proof>,
        head: Option<&[u8]>,
    ) -> Result<Verified> {
        let mut reader = Reader::start(id.clone(), &self.genesis, BUDGET, DurableOnly)
            .map_err(|_| Failure::Policy)?;
        if retained.is_some_and(|old| old.genesis != self.genesis) {
            return Err(Failure::Policy);
        }
        let prior = retained.map_or(&[][..], |old| old.epochs.as_slice());
        let count = prior.len().max(self.epochs.len());
        if count >= v1::MAX_CHAIN {
            return Err(Failure::Policy);
        }
        let floor = head
            .map(|raw| Head::decode(raw, DurableOnly))
            .transpose()
            .map_err(|_| Failure::Corrupt)?;
        let mut epochs = Vec::new();
        let mut writer_profile = true;
        for index in 0..=count {
            let epoch = index as u64;
            if index != 0 {
                let mut raw = None;
                for group in [prior.get(index - 1), self.epochs.get(index - 1)]
                    .into_iter()
                    .flatten()
                {
                    if group.is_empty() || group.len() > v1::MAX_KEYS + 1 {
                        return Err(Failure::Policy);
                    }
                    for next in group {
                        match reader
                            .policy(epoch, Some(&next.policy), Some(&next.endorsement))
                            .map_err(|_| Failure::Policy)?
                        {
                            Outcome::Advance | Outcome::Replay => raw = Some(&next.policy),
                            Outcome::GovernanceForkConflict | Outcome::PolicyEquivocationProof => {
                                return Err(Failure::Disputed);
                            }
                            _ => return Err(Failure::Policy),
                        }
                    }
                }
                let (cid, _) = reader.policy_at(epoch).ok_or(Failure::Policy)?;
                let signers = reader
                    .policy_evidence(epoch)
                    .and_then(|e| e.bodies.get(cid.as_canonical_bytes()))
                    .ok_or(Failure::Policy)?;
                let certificate = Endorsement {
                    authority: Authority {
                        collection: id.clone(),
                        epoch,
                        policy: cid.clone(),
                    },
                    signatures: signers.iter().map(|(&k, &s)| (k, s)).collect(),
                };
                epochs.push(vec![Successor {
                    policy: raw.ok_or(Failure::Policy)?.clone(),
                    endorsement: certificate
                        .encode(DurableOnly)
                        .map_err(|_| Failure::Policy)?,
                }]);
            }
            let (_, policy) = reader.policy_at(epoch).ok_or(Failure::Policy)?;
            writer_profile &= policy.publishers.threshold == 1
                && policy.publishers.keys.len() == 1
                && policy.governance.threshold == 1
                && policy.governance.keys.len() == 2;
            if let (Some(raw), Some(known)) = (head, &floor)
                && known.authority.epoch == epoch
            {
                // Reader raises the authenticated rollback floor before
                // checking continuity. No claim of a readable release here.
                let request = v1::Request {
                    now: 0,
                    historical: false,
                    minimum: None,
                };
                if !matches!(
                    reader.head(raw, None, request),
                    Err(v1::Failure(
                        _,
                        v1::Error::MissingHead | v1::Error::MissingTarget
                    ))
                ) || reader.floor() != Some(known.position())
                {
                    return Err(Failure::Policy);
                }
            }
        }
        if floor
            .as_ref()
            .is_some_and(|head| head.authority.epoch > reader.epoch())
        {
            return Err(Failure::Rollback);
        }
        let epoch = reader.epoch();
        let (cid, policy) = reader.policy_at(epoch).ok_or(Failure::Policy)?;
        Ok(Verified {
            proof: Proof {
                genesis: self.genesis.clone(),
                epochs,
            },
            authority: Authority {
                collection: id.clone(),
                epoch,
                policy: cid.clone(),
            },
            policy: policy.clone(),
            floor,
            writer_profile,
        })
    }
}

impl Verified {
    pub(super) fn writer(&self) -> Result<(Key, [Key; 2])> {
        let p = &self.policy;
        if !self.writer_profile {
            return Err(Failure::Authority);
        }
        let ([publisher], [first, second]) =
            (p.publishers.keys.as_slice(), p.governance.keys.as_slice())
        else {
            return Err(Failure::Authority);
        };
        Ok((*publisher, [*first, *second]))
    }

    pub(super) fn replacement(&self, publisher: Key) -> Result<(Authority, Vec<u8>)> {
        self.policy.check_schedule().map_err(|_| Failure::Policy)?;
        let mut next = self.policy.clone();
        next.epoch = next
            .epoch
            .checked_add(1)
            .filter(|n| *n < v1::MAX_CHAIN as u64)
            .ok_or(Failure::Recovery)?;
        next.linkage = Linkage::Successor {
            collection: self.authority.collection.clone(),
            previous: self.authority.policy.clone(),
        };
        next.minimum = 1;
        next.publishers.keys = vec![publisher];
        let encoded = next.encode(DurableOnly).map_err(|_| Failure::Recovery)?;
        let authority = Authority {
            collection: self.authority.collection.clone(),
            epoch: next.epoch,
            policy: encoded.cid().clone(),
        };
        Ok((authority, encoded.raw_bytes().to_vec()))
    }
}
