//! Dimension 5 inputs, not scores. Keep the scenario roster, eligibility
//! and pin expectations here; the simulator observes only physical slots.

mod report;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use collective_object::Cid;
use collective_runtime::InstantNs;
use collective_sim::{
    HostActivity, HostId, HostState, NetworkTelemetrySnapshot, Simulator, serialized_bytes_in,
};

use super::{SeedStage2Telemetry, Stage2Observer, Stage2ObserverState, pinned_evictions};
use crate::config::{LinkProfileConfig, ScenarioManifest};
use crate::runner::RunError;

pub(crate) use report::{execute, observed_seed};

pub(crate) const MAX_SPANS_PER_HOST: usize = 4096;

pub(crate) struct Slot {
    pub(crate) cohort: String,
    pub(crate) honest: bool,
    pub(crate) participating: bool,
    pub(crate) inbound: bool,
    pub(crate) uplink_bps: u64,
    pub(crate) budget_bytes: u64,
}

#[derive(Default)]
pub(super) struct Capture {
    slots: BTreeMap<HostId, Slot>,
    warm: Option<NetworkTelemetrySnapshot>,
    pub(super) departed_pins: BTreeMap<HostId, (u64, u64)>,
    seeded_pins: BTreeMap<HostId, BTreeSet<Cid>>,
}

impl Capture {
    fn pins(
        &self,
        state: &Stage2ObserverState,
        sim: &Simulator,
        id: HostId,
        end_state: HostState,
    ) -> Result<(u64, u64), RunError> {
        let missing = || RunError::new(format!("missing pin observation for {id}"));
        if end_state.is_departed() {
            return self.departed_pins.get(&id).copied().ok_or_else(missing);
        }
        let store = sim.host_store(id)?;
        let (expected, present) = match self.seeded_pins.get(&id) {
            Some(seeded) => (seeded, seeded),
            None => (
                state.expected_pinned_cids.get(&id).ok_or_else(missing)?,
                state.expected_pinned_objects.get(&id).ok_or_else(missing)?,
            ),
        };
        Ok((
            store.usage_snapshot().pinned_count,
            pinned_evictions(&store, &store.live_object_cids(), expected, Some(present)),
        ))
    }
}

pub(crate) struct Report {
    warm: InstantNs,
    end: InstantNs,
    hosts: BTreeMap<HostId, Load>,
    sender_bytes: u64,
    received_bytes: u64,
    honest_tx: u64,
    honest_rx: u64,
}

impl Report {
    pub(crate) fn into_loads(self) -> Vec<Load> {
        self.hosts.into_values().collect()
    }
}

pub(crate) struct Load {
    pub(crate) slot: Slot,
    pub(crate) activity: HostActivity,
    pub(crate) end_state: HostState,
    pub(crate) measured: Window,
    pub(crate) ingress_bytes: u64,
    pub(crate) pinned_count: u64,
    pub(crate) pinned_evictions: u64,
}

impl Load {
    /// Serving eligibility is independent of observed demand. A zero rate
    /// is the simulator's unlimited link, not measurable upload capacity.
    pub(crate) fn exclusion(&self) -> Option<&'static str> {
        let slot = &self.slot;
        if !slot.honest {
            Some("not_honest")
        } else if !slot.participating || slot.budget_bytes == 0 {
            Some("read_only")
        } else if self.measured.online_ns == 0 {
            Some("offline")
        } else if slot.uplink_bps == 0 {
            Some("zero_capacity")
        } else if !slot.inbound {
            Some("unreachable")
        } else {
            None
        }
    }

    fn eligible_online_ns(&self) -> u64 {
        if self.exclusion().is_some() {
            0
        } else {
            self.measured.online_ns
        }
    }

    pub(crate) fn check_storage(&self, id: HostId) -> Result<(), RunError> {
        if self.slot.honest
            && (self.activity.peak_live_bytes > self.slot.budget_bytes
                || self.activity.peak_durable_bytes > self.slot.budget_bytes
                || self.pinned_evictions != 0)
        {
            return Err(RunError::new(format!(
                "[INVARIANT_FAIL] storage or pin invariant failed for {id}"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Window {
    pub(crate) online_ns: u64,
    pub(crate) egress_bytes: u64,
    /// Divide by 8,000,000,000 for available bytes. Zero bps means unlimited.
    pub(crate) capacity_bps_ns: Option<u128>,
}

impl Window {
    pub(crate) fn online_ns(activity: &HostActivity, start: InstantNs, end: InstantNs) -> u64 {
        activity
            .online
            .iter()
            .map(|period| {
                period
                    .end
                    .min(end)
                    .saturating_duration_since(period.start.max(start))
                    .as_nanos()
            })
            .sum()
    }

    /// The same projection works for the whole measurement and any interior
    /// rolling window. Cut *cumulative* integer progress at both ends so a
    /// partially serialized byte is not lost when crossing a boundary.
    pub(crate) fn measure(
        activity: &HostActivity,
        bps: u64,
        start: InstantNs,
        end: InstantNs,
    ) -> Result<Self, RunError> {
        if activity.truncated || start < activity.start || end > activity.end || start >= end {
            return Err(RunError::new(
                "incomplete host activity for requested window",
            ));
        }
        let online_ns = Self::online_ns(activity, start, end);
        let mut egress_bytes = 0u64;
        for span in &activity.uploads {
            let bytes = if bps == 0 {
                // Stage 2 drains events at t_end, but not at the warm snapshot.
                if span.start >= start
                    && (span.start < end || (span.start == end && end == activity.end))
                {
                    span.bytes
                } else {
                    0
                }
            } else {
                let at = |t: InstantNs| {
                    serialized_bytes_in(t.saturating_duration_since(span.start), bps, span.bytes)
                };
                at(end) - at(start)
            };
            add(&mut egress_bytes, bytes)?;
        }
        Ok(Self {
            online_ns,
            egress_bytes,
            capacity_bps_ns: (bps != 0).then(|| u128::from(bps) * u128::from(online_ns)),
        })
    }
}

impl Stage2Observer {
    /// Register every slot after seeding but before any outage. A sleeping
    /// or departed host's final reachability is not its inbound capability.
    pub(crate) fn observe_fairness(
        &self,
        sim: &Simulator,
        manifest: &ScenarioManifest,
        profile: &LinkProfileConfig,
        participating: &BTreeSet<usize>,
    ) -> Result<(), RunError> {
        let mut capture = Capture::default();
        let honest = manifest
            .hosts
            .honest_hosts
            .iter()
            .map(|h| (true, &h.cohort));
        let others = manifest
            .hostile_peers
            .iter()
            .flat_map(|group| std::iter::repeat_n((false, &group.cohort), group.count));
        for (index, (honest, cohort)) in honest.chain(others).enumerate() {
            let id = HostId::new(index as u64);
            let store = sim.host_store(id)?;
            if !honest {
                // These static fault fixtures never edit or retire their seeded pins.
                capture.seeded_pins.insert(id, store.durable_pinned_cids());
            }
            capture.slots.insert(
                id,
                Slot {
                    cohort: cohort.as_ref().unwrap_or(&profile.default_cohort).clone(),
                    honest,
                    participating: honest && participating.contains(&index),
                    inbound: sim.host_accepts_inbound(id)?,
                    uplink_bps: sim.host_network_profile(id)?.access_link().uplink_bps,
                    budget_bytes: store.budget_bytes(),
                },
            );
        }
        self.inner
            .lock()
            .expect("stage2 observer lock poisoned")
            .fairness = Some(capture);
        Ok(())
    }

    pub(crate) fn begin_fairness_window(&self, sim: &mut Simulator) -> Result<(), RunError> {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let capture = state
            .fairness
            .as_mut()
            .ok_or_else(|| RunError::new("missing fairness roster"))?;
        capture.warm = Some(sim.network_telemetry());
        for &id in capture.slots.keys() {
            sim.begin_host_activity(id, MAX_SPANS_PER_HOST)?;
        }
        Ok(())
    }

    pub(crate) fn take_fairness_report(
        &self,
        sim: &mut Simulator,
        stage: &SeedStage2Telemetry,
    ) -> Result<Report, RunError> {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let mut capture = state
            .fairness
            .take()
            .ok_or_else(|| RunError::new("missing fairness capture"))?;
        // Detach every meter before validation, including on a failed run.
        let slots = std::mem::take(&mut capture.slots);
        let activities: Vec<_> = slots.keys().map(|&id| sim.take_host_activity(id)).collect();
        let warm = capture
            .warm
            .as_ref()
            .ok_or_else(|| RunError::new("missing warm transport snapshot"))?;
        let end = sim.network_telemetry();
        let honest_ids = slots
            .iter()
            .filter(|(_, slot)| slot.honest)
            .map(|(id, _)| id.as_u64());
        if !warm.per_host.keys().eq(slots.keys())
            || !end.per_host.keys().eq(slots.keys())
            || !stage.per_host_window_wire.keys().copied().eq(honest_ids)
        {
            return Err(RunError::new("fairness and transport rosters differ"));
        }
        let mut report = Report {
            warm: InstantNs::from_nanos(stage.storage_timeline.t_warm_ns),
            end: InstantNs::from_nanos(stage.storage_timeline.t_end_ns),
            hosts: BTreeMap::new(),
            sender_bytes: 0,
            received_bytes: 0,
            honest_tx: 0,
            honest_rx: 0,
        };
        for ((id, slot), activity) in slots.into_iter().zip(activities) {
            let activity =
                activity.ok_or_else(|| RunError::new(format!("missing activity for {id}")))?;
            if activity.start != report.warm || activity.end != report.end || activity.truncated {
                return Err(RunError::new(format!(
                    "incomplete or truncated activity for {id}"
                )));
            }
            let measured = Window::measure(&activity, slot.uplink_bps, report.warm, report.end)?;
            let before = &warm.per_host[&id];
            let after = &end.per_host[&id];
            let tx = measured.egress_bytes;
            let rx = after
                .rx_bytes
                .checked_sub(before.rx_bytes)
                .ok_or_else(|| RunError::new(format!("ingress regressed for {id}")))?;
            if after.tx_bytes.checked_sub(before.tx_bytes) != Some(tx) {
                return Err(RunError::new(format!("sender timeline mismatch for {id}")));
            }
            if slot.honest {
                let wire = stage.per_host_window_wire[&id.as_u64()].split;
                if (tx, rx) != (wire.total_tx_bytes(), wire.total_rx_bytes()) {
                    return Err(RunError::new(format!("Stage 2 wire mismatch for {id}")));
                }
                add(&mut report.honest_tx, tx)?;
                add(&mut report.honest_rx, rx)?;
            }
            add(&mut report.sender_bytes, tx)?;
            add(&mut report.received_bytes, rx)?;

            let end_state = sim.host_state(id)?;
            let (pinned_count, evictions) = capture.pins(&state, sim, id, end_state)?;
            let load = Load {
                slot,
                activity,
                end_state,
                measured,
                ingress_bytes: rx,
                pinned_count,
                pinned_evictions: evictions,
            };
            load.check_storage(id)?;
            report.hosts.insert(id, load);
        }
        let community = stage.community_window_wire;
        if end.total_tx_bytes().checked_sub(warm.total_tx_bytes()) != Some(report.sender_bytes)
            || end.total_rx_bytes().checked_sub(warm.total_rx_bytes())
                != Some(report.received_bytes)
            || report.honest_tx != community.total_tx_bytes()
            || report.honest_rx != community.total_rx_bytes()
        {
            return Err(RunError::new("fairness transport totals do not reconcile"));
        }
        Ok(report)
    }
}

fn add(total: &mut u64, bytes: u64) -> Result<(), RunError> {
    *total = total
        .checked_add(bytes)
        .ok_or_else(|| RunError::new("fairness byte total overflow"))?;
    Ok(())
}
