//! One committed symbol position per participating disk. Sleeping disks stay
//! assigned; permanent losses can trigger a k-input repair. Keep only locations
//! and commitments here: a replacement must actually pull the bytes.

use std::collections::{BTreeMap, BTreeSet};

use collective_host::ShardIntakeCaps;
use collective_host::recovery::{RecoveryFailure, RecoverySources};
use collective_object::{Cid, RecoveryError, RecoveryRecord};
use collective_storage::LocalStoreError;

use crate::experiment::{Node, PullError, peer};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Target {
    Full,
    Record,
    Symbol(usize),
}

pub(crate) struct Stripe {
    pub cid: Cid,
    pub record: RecoveryRecord,
    pub metadata: BTreeSet<usize>,
    pub fragments: BTreeMap<usize, usize>,
    pending: BTreeMap<usize, Target>,
    lost: BTreeSet<usize>,
}

impl Stripe {
    pub fn new(cid: Cid, record: RecoveryRecord) -> Self {
        Self {
            cid,
            record,
            metadata: BTreeSet::new(),
            fragments: BTreeMap::new(),
            pending: BTreeMap::new(),
            lost: BTreeSet::new(),
        }
    }

    pub fn remove_host(&mut self, i: usize) {
        self.metadata.remove(&i);
        self.pending.remove(&i);
        self.fragments.retain(|&position, holder| {
            if *holder == i {
                self.lost.insert(position);
                return false;
            }
            true
        });
    }

    pub fn assigned(&self, i: usize) -> bool {
        self.pending.contains_key(&i) || self.fragments.values().any(|&h| h == i)
    }

    /// Keep archival positions on distinct hosts outside the pinned/hot
    /// set. If there are too few disks, leave the deficit visible.
    pub fn plan(
        &mut self,
        participants: &[usize],
        full: &BTreeSet<usize>,
        metadata_target: usize,
    ) -> Vec<(usize, Target)> {
        let mut jobs = Vec::new();
        for pos in 0..self.record.fragment_cids().len() {
            if self.fragments.contains_key(&pos)
                || self.pending.values().any(|&p| p == Target::Symbol(pos))
            {
                continue;
            }
            let Some(&i) = participants
                .iter()
                .find(|&&i| !full.contains(&i) && !self.assigned(i))
            else {
                break;
            };
            self.pending.insert(i, Target::Symbol(pos));
            jobs.push((i, Target::Symbol(pos)));
        }
        // Give new hot copies a complete record as well, so they can serve
        // individual symbols when fewer than k fragment providers survive.
        for &i in participants {
            if full.contains(&i) && !self.metadata.contains(&i) && !self.pending.contains_key(&i) {
                self.pending.insert(i, Target::Record);
                jobs.push((i, Target::Record));
            }
        }
        let mut copies = self.metadata.len()
            + self
                .pending
                .keys()
                .filter(|i| !self.metadata.contains(i))
                .count();
        for &i in participants {
            if copies >= metadata_target {
                break;
            }
            if !self.metadata.contains(&i) && !self.pending.contains_key(&i) {
                self.pending.insert(i, Target::Record);
                jobs.push((i, Target::Record));
                copies += 1;
            }
        }
        jobs
    }

    pub fn finish(&mut self, i: usize, target: Target, success: bool) {
        self.pending.remove(&i);
        if success {
            self.metadata.insert(i);
            if let Target::Symbol(position) = target {
                self.fragments.insert(position, i);
                self.lost.remove(&position);
            }
        }
    }

    pub fn sources(&self, sleeping: &BTreeSet<usize>) -> RecoverySources {
        RecoverySources {
            shard_id: self.record.shard_id().clone(),
            record_cid: self.cid.clone(),
            metadata_peers: self
                .metadata
                .difference(sleeping)
                .copied()
                .map(peer)
                .collect(),
            fragment_peers: self
                .fragments
                .iter()
                .filter(|(_, i)| !sleeping.contains(i))
                .map(|(&p, &i)| (p, vec![peer(i)]))
                .collect(),
        }
    }

    pub fn transfer(
        &self,
        target: Target,
        full: &BTreeSet<usize>,
        sleeping: &BTreeSet<usize>,
    ) -> Transfer {
        let mut route = self.sources(sleeping);
        let mut rebuild = false;
        if let Target::Symbol(pos) = target {
            let generators: Vec<_> = self
                .metadata
                .intersection(full)
                .filter(|i| !sleeping.contains(i))
                .copied()
                .map(peer)
                .collect();
            rebuild = generators.is_empty()
                || (self.lost.contains(&pos) && route.fragment_peers.len() >= self.record.k());
            if !rebuild {
                route.fragment_peers.insert(pos, generators);
            }
        }
        Transfer {
            route,
            target,
            rebuild,
        }
    }
}

pub(crate) struct Transfer {
    route: RecoverySources,
    target: Target,
    rebuild: bool,
}

#[derive(Default)]
pub(crate) struct Delivered {
    pub object_bytes: u64,
    pub symbol_bytes: u64,
    pub rebuilt_symbols: u64,
    pub recovered_copies: u64,
    pub interpolated_sources: u64,
}

impl Transfer {
    pub async fn execute(&self, node: &Node, root: &Cid) -> Result<Delivered, PullError> {
        let mut session = node.host.recovery(&self.route, ShardIntakeCaps::new());
        let mut delivered = Delivered::default();
        match self.target {
            Target::Full => {
                let outcome = session.recover_shard().await?;
                delivered.object_bytes = outcome.accepted_object_delta_bytes;
                delivered.recovered_copies = 1;
            }
            Target::Record => {
                session.retain(root, None).await?;
            }
            Target::Symbol(position) => {
                let write = if self.rebuild {
                    let result = session.repair_fragment(root, position).await?;
                    delivered.rebuilt_symbols = 1;
                    result
                } else {
                    session.retain(root, Some(position)).await?
                };
                delivered.symbol_bytes = write.new_fragment_bytes + write.repaired_fragment_bytes;
            }
        }
        delivered.interpolated_sources = session.interpolated_sources() as u64;
        Ok(delivered)
    }
}

impl From<RecoveryFailure> for PullError {
    fn from(err: RecoveryFailure) -> Self {
        match err {
            RecoveryFailure::Admission(error) => (*error).into(),
            RecoveryFailure::Store(LocalStoreError::UnavailableLocally)
            | RecoveryFailure::Codec(RecoveryError::InsufficientFragments { .. }) => {
                Self::Unavailable
            }
            RecoveryFailure::Store(error) => error.into(),
            RecoveryFailure::Transport(error) => error.into(),
            _ => Self::invalid(err),
        }
    }
}
