//! Read-only accounting for the whole-DAG control. Only the driver knows
//! which bytes are leaf content. Never pass this classification to a host.

mod report;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};

use collective_host::Host;
use collective_object::{Cid, CompressionCodec};
use collective_sim::{HostId, SimLocalStore};

use crate::config::ScenarioManifest;
use crate::runner::RunError;
use crate::stage2::survival::collect_local_reachable_cids;

use super::{ActiveEdition, Stage2Observer, Stage2ObserverState};

pub(crate) use report::execute;

pub(crate) const MAX_HOSTS: usize = 32;

pub(crate) enum Role {
    Leaf { current: bool, bytes: u64 },
    Framing,
    Retired,
}

/// Later active editions win. Retirement ends a physical requirement now,
/// even when its logical contribution survives until the grace boundary.
fn roles(editions: &[ActiveEdition]) -> BTreeMap<&Cid, Role> {
    let current = editions.iter().rposition(|ed| !ed.retired);
    let mut roles = BTreeMap::new();
    for (index, ed) in editions.iter().enumerate() {
        // A surviving leaf's path can extend past a lost ancestor where
        // the visible crawl used for member_cids stopped.
        let paths = ed.leaf_entries.iter().flat_map(|leaf| &leaf.path_cids);
        for cid in ed.member_cids.iter().chain(&ed.envelope_cid).chain(paths) {
            if ed.retired {
                roles.entry(cid).or_insert(Role::Retired);
            } else {
                roles.insert(cid, Role::Framing);
            }
        }
        if !ed.retired {
            for leaf in &ed.leaf_entries {
                roles.insert(
                    &leaf.cid,
                    Role::Leaf {
                        current: Some(index) == current,
                        bytes: leaf.logical_bytes,
                    },
                );
            }
        }
    }
    roles
}

/// Bytes in an instantaneous snapshot; byte-nanoseconds after weighting.
#[derive(Clone, Default)]
pub(crate) struct Charges {
    pub(crate) current: u128,
    pub(crate) history: u128,
    pub(crate) framing: u128,
    pub(crate) metadata: u128,
    pub(crate) unreclaimed: u128,
    pub(crate) unknown: u128,
    // Retention annotations include the whole object, never a second charge.
    pub(crate) pinned: u128,
    pub(crate) volunteered: u128,
    pub(crate) both: u128,
}

impl Charges {
    pub(crate) fn durable(&self) -> u128 {
        self.current + self.history + self.framing + self.metadata + self.unreclaimed + self.unknown
    }

    pub(crate) fn accrue(&mut self, bytes: &Self, ns: u128) {
        self.current += bytes.current * ns;
        self.history += bytes.history * ns;
        self.framing += bytes.framing * ns;
        self.metadata += bytes.metadata * ns;
        self.unreclaimed += bytes.unreclaimed * ns;
        self.unknown += bytes.unknown * ns;
        self.pinned += bytes.pinned * ns;
        self.volunteered += bytes.volunteered * ns;
        self.both += bytes.both * ns;
    }

    pub(crate) fn snapshot(
        store: &SimLocalStore,
        roles: &BTreeMap<&Cid, Role>,
        participant: Option<&Weak<Host>>,
    ) -> Result<Self, RunError> {
        let pinned = collect_local_reachable_cids(store, &store.durable_pinned_cids());
        let volunteered = if let Some(host) = participant {
            let host = host
                .upgrade()
                .ok_or_else(|| RunError::new("lost storage observation participant"))?;
            // Tracking alone is not an offer. The driver can opt a host in
            // for all tracked roots; otherwise use only explicit commitments.
            let roots = if host
                .config()
                .replication
                .as_ref()
                .is_some_and(|r| r.volunteer_all_tracked_roots)
            {
                host.tracked_roots()
            } else {
                host.volunteered_roots()
            };
            collect_local_reachable_cids(store, &roots.into_iter().collect())
        } else {
            BTreeSet::new()
        };
        let usage = store.usage_snapshot();
        let mut bill = Self {
            metadata: usage.durable_metadata_bytes.into(),
            ..Self::default()
        };
        for cid in store.durable_object_cids() {
            let raw = store.get_durable_object(&cid).ok_or_else(|| {
                RunError::new("durable inventory changed during storage observation")
            })?;
            let len = raw.len() as u128;
            let pin = pinned.contains(&cid);
            let offer = volunteered.contains(&cid);
            if pin {
                bill.pinned += len;
            }
            if offer {
                bill.volunteered += len;
            }
            if pin && offer {
                bill.both += len;
            }

            match roles
                .get(&cid)
                .filter(|_| cid.verify_raw_bytes(&raw).is_ok())
            {
                Some(Role::Leaf { current, bytes }) if u128::from(*bytes) <= len => {
                    let content = u128::from(*bytes);
                    if *current {
                        bill.current += content;
                    } else {
                        bill.history += content;
                    }
                    bill.framing += len - content;
                }
                Some(Role::Framing) => bill.framing += len,
                Some(Role::Retired) => bill.unreclaimed += len,
                _ => bill.unknown += len,
            }
        }
        if bill.durable() != u128::from(usage.durable_bytes()) {
            return Err(RunError::new(format!(
                "storage attribution disagrees with durable usage on {}",
                store.host_id()
            )));
        }
        Ok(bill)
    }
}

#[derive(Default)]
struct Window {
    hosts: BTreeMap<HostId, Charges>,
    aggregate: Charges,
    u_corpus_byte_ns: u128,
}

impl Window {
    fn integrals(&self) -> (u128, u128) {
        (self.aggregate.durable(), self.u_corpus_byte_ns)
    }

    fn accrue(&mut self, previous: &BTreeMap<HostId, Charges>, useful: u64, elapsed_ns: u64) {
        let ns = u128::from(elapsed_ns);
        self.u_corpus_byte_ns += u128::from(useful) * ns;
        for (&id, bytes) in previous {
            self.hosts.entry(id).or_default().accrue(bytes, ns);
            self.aggregate.accrue(bytes, ns);
        }
    }
}

#[derive(Default)]
pub(crate) struct Report {
    warmup: Window,
    measurement: Window,
}

impl Report {
    pub(crate) fn measured_by_host(&self) -> impl Iterator<Item = (HostId, u128)> {
        self.measurement
            .hosts
            .iter()
            .map(|(&id, c)| (id, c.durable()))
    }

    pub(crate) fn checked_aggregates(
        &self,
        result: &crate::scorecard::SeedRunResult,
    ) -> Result<[&Charges; 2], RunError> {
        self.checked_windows(result)?;
        Ok([&self.warmup.aggregate, &self.measurement.aggregate])
    }

    pub(crate) fn measured_charges(&self) -> &Charges {
        &self.measurement.aggregate
    }

    /// Return (active object, all durable) byte-ns for each checked window.
    pub(crate) fn checked_windows(
        &self,
        result: &crate::scorecard::SeedRunResult,
    ) -> Result<[(u128, u128); 2], RunError> {
        let score = result
            .hosting_cost
            .as_ref()
            .ok_or_else(|| RunError::new("missing hosting cost"))?;
        score
            .reconcile_storage_windows(
                &result.stage2.storage_timeline,
                self.warmup.integrals(),
                self.measurement.integrals(),
            )
            .map_err(|err| RunError::new(err.to_string()))?;
        Ok([&self.warmup, &self.measurement].map(|w| {
            let c = &w.aggregate;
            (c.current + c.history + c.framing, c.durable())
        }))
    }
}

/// Keep one row per honest host, not a history of inventories or payloads.
#[derive(Default)]
pub(super) struct Meter {
    participants: BTreeMap<HostId, Weak<Host>>,
    warm_ns: u64,
    last_ns: u64,
    previous: BTreeMap<HostId, Charges>,
    useful: u64,
    report: Report,
}

impl Meter {
    fn sample(
        &mut self,
        at_ns: u64,
        useful: u64,
        editions: &[ActiveEdition],
        stores: &BTreeMap<HostId, SimLocalStore>,
        departed: &BTreeSet<HostId>,
    ) -> Result<(), RunError> {
        let elapsed = at_ns
            .checked_sub(self.last_ns)
            .ok_or_else(|| RunError::new("storage observation timestamps moved backwards"))?;
        let warmup = at_ns.min(self.warm_ns) - self.last_ns.min(self.warm_ns);
        self.report
            .warmup
            .accrue(&self.previous, self.useful, warmup);
        self.report
            .measurement
            .accrue(&self.previous, self.useful, elapsed - warmup);

        let roles = roles(editions);
        for (&id, store) in stores {
            let charges = if departed.contains(&id) {
                Charges::default()
            } else {
                Charges::snapshot(store, &roles, self.participants.get(&id))?
            };
            self.previous.insert(id, charges);
        }
        self.last_ns = at_ns;
        self.useful = useful;
        Ok(())
    }
}

/// Observer errors fail the experiment, not the operation being observed.
pub(super) type Capture = Result<Box<Meter>, RunError>;

impl Stage2ObserverState {
    pub(super) fn record_storage_breakdown(&mut self, at_ns: u64) {
        if let Some(Ok(meter)) = &mut self.storage_breakdown
            && let Some(sample) = self.storage_samples.last()
            && let Err(err) = meter.sample(
                at_ns,
                sample.u_corpus_bytes,
                &self.editions,
                &self.honest_stores,
                &self.departed_hosts,
            )
        {
            self.storage_breakdown = Some(Err(err));
        }
    }
}

impl Stage2Observer {
    pub(crate) fn observe_storage(
        &self,
        manifest: &ScenarioManifest,
        hosts: &[Arc<Host>],
    ) -> Result<(), RunError> {
        if manifest
            .dag()
            .is_none_or(|d| d.leaf_compression != CompressionCodec::NONE)
        {
            return Err(RunError::new(
                "storage attribution requires uncompressed DAG leaves",
            ));
        }
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        if state.honest_stores.len() > MAX_HOSTS {
            return Err(RunError::new("storage observation exceeded its host limit"));
        }
        let participants = hosts
            .iter()
            .enumerate()
            .filter(|(_, host)| host.config().replication.is_some())
            .map(|(index, host)| (HostId::new(index as u64), Arc::downgrade(host)))
            .collect();
        state.storage_breakdown = Some(Ok(Box::new(Meter {
            participants,
            warm_ns: manifest.windows.t_warm_ns(),
            ..Meter::default()
        })));
        Ok(())
    }

    /// The editor tracks its new root after the commit flush, without a
    /// second write. Replace the same-instant volunteer annotation.
    pub(crate) fn on_root_tracked(&self, at_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.record_storage_breakdown(at_ns);
    }

    pub(crate) fn take_storage_report(&self) -> Result<Report, RunError> {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        Ok(state
            .storage_breakdown
            .take()
            .expect("storage observation enabled")?
            .report)
    }
}
