//! Redundancy is the only experimental variable. The paired runner supplies
//! the same verified cuts, indexes, participant order and lifecycle to both
//! arms. This catalog is a provider directory, never a source of object bytes.

mod boundary;
mod measure;
mod storage;
mod stripe;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::recovery::{RecoveryPolicy, ShardRole};
use collective_object::ShardId;
use collective_storage::PartitionCut;

use crate::cli::CliError;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::runner::RunError;

pub(crate) use boundary::Boundary;
pub(crate) use measure::{Audit, Snapshot};
pub(crate) use storage::{Layout, Storage};
pub(crate) use stripe::{Delivered, Stripe, Target};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Config {
    pub policy: RecoveryPolicy,
    pub boundaries: bool,
}

pub(crate) struct Options {
    k: usize,
    m: usize,
    hot: usize,
    boundaries: Option<bool>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            k: 3,
            m: 2,
            hot: 1,
            boundaries: None,
        }
    }
}

impl Options {
    pub fn set(&mut self, flag: &str, value: &str) -> Result<(), CliError> {
        let count = || {
            value
                .parse()
                .map_err(|_| CliError::new(format!("invalid {flag} count")))
        };
        match flag {
            "--k" => self.k = count()?,
            "--m" => self.m = count()?,
            "--hot-replicas" => self.hot = count()?,
            "--boundary-tier" => {
                self.boundaries = match value {
                    "off" => None,
                    "coded" => Some(false),
                    "full" => Some(true),
                    _ => return Err(CliError::new("--boundary-tier requires off, coded or full")),
                };
            }
            _ => {
                return Err(CliError::new(format!(
                    "unknown recovery-experiment option '{flag}'"
                )));
            }
        }
        Ok(())
    }

    pub fn pair(self) -> Result<(Config, Config), CliError> {
        if self.k == 0 || self.m == 0 || self.k.checked_add(self.m).is_none_or(|n| n > 255) {
            return Err(CliError::new("recovery requires k,m >= 1 and k + m <= 255"));
        }
        let control = Config {
            policy: RecoveryPolicy::FullCopy,
            boundaries: self.boundaries.is_some(),
        };
        let candidate = Config {
            policy: RecoveryPolicy::Hybrid {
                k: self.k,
                m: self.m,
                hot_replicas: self.hot,
                full_copy_boundaries: self.boundaries == Some(true),
            },
            ..control
        };
        Ok((control, candidate))
    }
}

impl Config {
    pub fn report(self) -> Json {
        match self.policy {
            RecoveryPolicy::FullCopy => object([
                ("policy", Json::string("full_copy")),
                (
                    "boundary_tier",
                    Json::string(if self.boundaries { "full" } else { "off" }),
                ),
            ]),
            RecoveryPolicy::Hybrid {
                k,
                m,
                hot_replicas,
                full_copy_boundaries,
            } => object([
                ("policy", Json::string("hybrid")),
                ("k", Json::uint(k as u64)),
                ("m", Json::uint(m as u64)),
                ("hot_replicas", Json::uint(hot_replicas as u64)),
                (
                    "boundary_tier",
                    Json::string(if !self.boundaries {
                        "off"
                    } else if full_copy_boundaries {
                        "full"
                    } else {
                        "coded"
                    }),
                ),
            ]),
        }
    }
}

#[derive(Default)]
pub(crate) struct State {
    pub boundaries: BTreeMap<usize, Vec<Arc<PartitionCut>>>,
    pub stripes: BTreeMap<ShardId, Stripe>,
    pub sleeping: BTreeSet<usize>,
    pub audit: Audit,
}

impl State {
    pub fn extras(&self, edition: usize) -> impl Iterator<Item = &Arc<PartitionCut>> {
        self.boundaries.get(&edition).into_iter().flatten()
    }

    pub fn full_target(&self, id: &ShardId, policy: RecoveryPolicy, target: usize) -> usize {
        if self.stripes.contains_key(id) {
            policy.tier(ShardRole::Archive, target).full_copies
        } else {
            target
        }
    }

    pub fn departed(&mut self, i: usize) {
        self.sleeping.remove(&i);
        for stripe in self.stripes.values_mut() {
            stripe.remove_host(i);
        }
    }
}

/// The entire edition history (including all index and manifest hashes) must
/// be identical, not just the last edition or number of partitions.
pub(crate) fn verify_pair(control: &Json, candidate: &Json) -> Result<(), RunError> {
    fn editions(v: &Json) -> Result<&Json, RunError> {
        v.as_object()
            .and_then(|o| o.get("editions"))
            .ok_or_else(|| RunError::new("missing edition history"))
    }
    if editions(control)? != editions(candidate)? {
        return Err(RunError::new(
            "redundancy changed edition or shard identity",
        ));
    }
    Ok(())
}
