//! Integrate the last state at each boundary, not a sample-based estimate
//! of uptime. A possible round trip does not guarantee a verified reply.

use std::collections::{BTreeMap, BTreeSet};

use collective_sim::{HostId, Simulator};

use crate::experiment::object;
use crate::json::JsonValue as Json;

use super::super::{DAY, INTERVAL, Observation, Outcome, READER, Samples};
use super::Error;
use super::fixture::{MEMBERS, TARGET, disk};

const N: usize = MEMBERS.len();

#[derive(Clone, Copy, Default)]
struct State {
    held: bool,
    awake: bool,
    reachable: bool,
    spare: u64,
    uplink_bps: u64,
}

fn snapshot(sim: &Simulator, listed: &BTreeSet<HostId>, at: u64) -> Result<[State; N], Error> {
    let mut states = [State::default(); N];
    let caller = sim.host_network_profile(READER)?;
    for (i, state) in states.iter_mut().enumerate() {
        let id = disk(i);
        let power = sim.host_state(id)?;
        if at < MEMBERS[i].arrival || power.is_departed() {
            continue;
        }
        // The only mutation after seeding and verifying every pin is disk loss.
        state.held = true;
        state.awake = power.is_running();
        let link = sim.host_network_profile(id)?;
        let mode = sim.host_reachability_mode(id)?;
        state.reachable = state.awake
            && listed.contains(&id)
            && !sim.is_partitioned(READER, id)
            && !sim.is_partitioned(id, READER)
            && ((caller.can_dial_direct() && link.accepts_direct_inbound(mode))
                || (caller.can_dial_tor() && link.accepts_tor_inbound(mode)));
        if state.reachable {
            state.spare = sim.host_store(id)?.usage_snapshot().available_bytes();
            state.uplink_bps = link.access_link().uplink_bps;
            if state.uplink_bps == 0 {
                return Err("population requires finite access uplinks".into());
            }
        }
    }
    Ok(states)
}

#[derive(Default)]
struct Cohort {
    held: u64,
    awake: u64,
    reachable: u64,
    power_transitions: u64,
    route_transitions: u64,
    spare_byte_minutes: u64,
    upload_bits: u128,
    overlap: [u64; N],
    reachable_overlap: [u64; N],
    offered: u64,
    unlisted: u64,
    unsampled: u64,
    observed: u64,
    verified: u64,
    predictions: u64,
    correct: u64,
}

impl Cohort {
    fn report(&self, i: usize, minutes: u64) -> Result<Json, Error> {
        let member = MEMBERS[i];
        if self.offered != minutes / INTERVAL * member.contacts
            || self.offered != self.observed + self.unlisted + self.unsampled
        {
            return Err(format!("unmatched demand for {}", member.name).into());
        }
        let overlaps = |values: &[u64; N]| {
            Json::Object(
                MEMBERS
                    .iter()
                    .enumerate()
                    .filter(|(j, _)| *j != i)
                    .map(|(j, other)| (other.name.into(), Json::uint(values[j])))
                    .collect(),
            )
        };
        Ok(object([
            ("held_minutes", Json::uint(self.held)),
            ("awake_minutes", Json::uint(self.awake)),
            ("reachable_minutes", Json::uint(self.reachable)),
            ("power_transitions", Json::uint(self.power_transitions)),
            ("route_transitions", Json::uint(self.route_transitions)),
            ("spare_byte_minutes", Json::uint(self.spare_byte_minutes)),
            (
                "available_upload_bytes",
                Json::uint128(self.upload_bits / 8),
            ),
            ("awake_overlap_minutes", overlaps(&self.overlap)),
            (
                "reachable_overlap_minutes",
                overlaps(&self.reachable_overlap),
            ),
            ("offered", Json::uint(self.offered)),
            ("unlisted", Json::uint(self.unlisted)),
            ("unsampled", Json::uint(self.unsampled)),
            ("observed", Json::uint(self.observed)),
            ("verified", Json::uint(self.verified)),
            ("no_history", Json::uint(self.observed - self.predictions)),
            ("predictions", Json::uint(self.predictions)),
            ("correct_predictions", Json::uint(self.correct)),
        ]))
    }
}

#[derive(Default)]
pub(super) struct Window {
    previous: Option<[State; N]>,
    cohorts: [Cohort; N],
    reachable_contacts: u64,
    reachable_disks: u64,
    reachable_domains: u64,
    target_met: u64,
    samples: Samples,
}

impl Window {
    pub fn next(&self) -> Self {
        Self {
            previous: self.previous,
            ..Self::default()
        }
    }

    pub fn integrate(
        &mut self,
        sim: &Simulator,
        listed: &BTreeSet<HostId>,
        at: u64,
        minutes: u64,
    ) -> Result<(), Error> {
        let states = snapshot(sim, listed, at)?;
        let mut domains = BTreeSet::new();
        for (i, c) in self.cohorts.iter_mut().enumerate() {
            let state = states[i];
            if let Some(prev) = &self.previous {
                c.power_transitions += u64::from(prev[i].awake != state.awake);
                c.route_transitions += u64::from(prev[i].reachable != state.reachable);
            }
            c.held += u64::from(state.held) * minutes;
            c.awake += u64::from(state.awake) * minutes;
            if state.reachable {
                c.reachable += minutes;
                c.spare_byte_minutes += state.spare * minutes;
                c.upload_bits += u128::from(state.uplink_bps) * 60 * u128::from(minutes);
                self.reachable_contacts += MEMBERS[i].contacts * minutes;
                self.reachable_disks += minutes;
                domains.insert(MEMBERS[i].domain);
            }
            for (j, other) in states.iter().enumerate() {
                c.overlap[j] += u64::from(state.awake && other.awake) * minutes;
                c.reachable_overlap[j] += u64::from(state.reachable && other.reachable) * minutes;
            }
        }
        self.reachable_domains += domains.len() as u64 * minutes;
        if domains.len() >= TARGET {
            self.target_met += minutes;
        }
        self.previous = Some(states);
        Ok(())
    }

    pub fn offer(&mut self, slot: usize, listed: bool, sampled: bool) {
        let c = &mut self.cohorts[slot];
        c.offered += 1;
        c.unlisted += u64::from(!listed);
        c.unsampled += u64::from(listed && !sampled);
    }

    pub fn observe(
        &mut self,
        slot: usize,
        prediction: Option<bool>,
        obs: Observation,
    ) -> Result<(), Error> {
        let c = &mut self.cohorts[slot];
        let verified = obs.outcome == Outcome::Verified;
        if verified
            && !self
                .previous
                .as_ref()
                .is_some_and(|states| states[slot].reachable)
        {
            return Err("verified population reply without a reachable disk".into());
        }
        c.observed += 1;
        c.verified += u64::from(verified);
        if let Some(expected) = prediction {
            c.predictions += 1;
            c.correct += u64::from(expected == verified);
        }
        self.samples.observe(obs);
        Ok(())
    }

    pub fn report(&self, start: u64, end: u64, tx: u64, rx: u64) -> Result<Json, Error> {
        let mut cohorts = BTreeMap::new();
        for (i, c) in self.cohorts.iter().enumerate() {
            cohorts.insert(MEMBERS[i].name.into(), c.report(i, end - start)?);
        }
        Ok(object([
            ("start_day", Json::uint(start / DAY)),
            ("days", Json::uint((end - start) / DAY)),
            (
                "reachable_contact_minutes",
                Json::uint(self.reachable_contacts),
            ),
            ("reachable_disk_minutes", Json::uint(self.reachable_disks)),
            (
                "reachable_domain_minutes",
                Json::uint(self.reachable_domains),
            ),
            ("target_met_minutes", Json::uint(self.target_met)),
            ("observations", self.samples.clone().report(tx, rx)),
            ("cohorts", Json::Object(cohorts)),
        ]))
    }
}
