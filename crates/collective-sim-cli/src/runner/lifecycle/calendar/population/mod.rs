//! Opt-in population experiment. Only the driver sees the future calendar;
//! the reader gets opaque contacts and history gets actual observations.

mod fixture;
mod history;
mod score;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use collective_host::{CachePolicy, Host};
use collective_object::{Cid, EncodedObject};
use collective_runtime::{BoxFuture, DeterministicRng, DeterministicRngExt};
use collective_sim::{HostId, SimPeerTransport, Simulator};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerId, PeerTransport, StreamOptions,
    TransportError,
};
use sha2::{Digest, Sha256};

use crate::config::sha256_hex;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::read_sim::{self, Links, PROFILES};
use crate::scorecard::SIMULATOR_VERSION;
use crate::stage2::verified_durable_object;

use super::schedule::{self, Action, DAY, END, READER, WEEK};
use super::{
    BUDGET, Error, INTERVAL, MAX_STEPS, fixture_leaf, instant, read, seed_disk, simulator,
};
pub(crate) use fixture::Routine;
use fixture::{CASES, Case, LEARN_END, MEMBERS, TARGET, disk};
use history::History;
use score::Window;

/// Driver-only projection for a short repair trial. Keep the campus loss
/// fixed when substituting the shifted office calendar.
pub(crate) struct LossWindow {
    pub schedule_sha256: String,
    pub desktops_awake: [bool; 2],
    pub contributors: [(&'static str, u64); 4],
}

pub(crate) fn loss_window(seed: u64, shifted: bool) -> Result<LossWindow, Error> {
    let sim = Simulator::with_seed(seed);
    let mut events = fixture::events(Case::SilentLoss, sim.scenario_rng());
    let loss = events
        .iter()
        .find(|(_, action)| *action == Action::Lose(disk(5)))
        .ok_or("missing campus loss")?
        .0;
    if shifted {
        events = fixture::events(Case::ChangedRoutine, sim.scenario_rng());
        events.push((loss, Action::Lose(disk(5))));
        events.sort_unstable();
    }
    let mut desktops_awake = [true; 2];
    for &(minute, action) in &events {
        for (i, awake) in desktops_awake.iter_mut().enumerate() {
            let id = disk(i + 1);
            if action == Action::Sleep(id) || action == Action::Wake(id) {
                if minute <= loss - 2 {
                    *awake = action == Action::Wake(id);
                } else if minute < loss + 7 {
                    return Err("office transition inside repair window".into());
                }
            }
        }
    }
    Ok(LossWindow {
        schedule_sha256: schedule::fingerprint(&events),
        desktops_awake,
        contributors: [1, 2, 5, 0].map(|i| (MEMBERS[i].link, MEMBERS[i].budget)),
    })
}

/// Resolve both names of a disk below the reader, not by copying its
/// contents into a second simulated host with its own queues and budget.
struct Routes {
    transport: SimPeerTransport,
    contacts: Vec<(PeerId, usize)>,
}

impl PeerTransport for Routes {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let (_, slot) = self
                .contacts
                .iter()
                .find(|(name, _)| name == peer)
                .ok_or(TransportError::Unreachable)?;
            self.transport
                .request(&disk(*slot).to_peer_id(), op, payload, opts)
                .await
        })
    }

    fn open_stream<'a>(
        &'a self,
        _: &'a PeerId,
        _: OperationId,
        _: Bytes,
        _: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}

struct Trial {
    sim: Simulator,
    reader: Arc<Host>,
    cid: Cid,
    routes: Arc<Routes>,
    listed: BTreeSet<HostId>,
    history: History,
    demand: Sha256,
}

#[derive(PartialEq)]
struct Pass {
    schedule: String,
    demand: String,
    result: Json,
}

impl Trial {
    fn new(seed: u64, links: &Links, profile: &str, leaf: &EncodedObject) -> Result<Self, Error> {
        let mut sim = simulator(seed);
        let (_, config) = links.broadband(profile, BUDGET)?;
        let reader = sim.add_host_with_id(READER, config)?;
        let mut names = sim
            .scenario_rng()
            .derive_chacha(&format!("population-v1/{profile}/names"));
        let profile = &links.profile(profile)?.config;
        let mut contacts = Vec::new();
        for (i, member) in MEMBERS.iter().enumerate() {
            let config = member.config(profile)?;
            let ctx = sim.add_host_with_id(disk(i), config)?;
            seed_disk(&mut sim, &ctx, leaf)?;
            if verified_durable_object(ctx.store(), leaf.cid()).is_none()
                || !ctx.store().durable_pinned_cids().contains(leaf.cid())
            {
                return Err("missing verified population pin".into());
            }
            for _ in 0..member.contacts {
                let peer = PeerId::from_u64(names.next_u64());
                if &peer == reader.peer_id() || contacts.iter().any(|(name, _)| name == &peer) {
                    return Err("duplicate population contact".into());
                }
                contacts.push((peer, i));
            }
        }
        // Vary the names by profile, never the order of the offered reads.
        sim.scenario_rng()
            .derive_chacha("population-v1/order")
            .shuffle(&mut contacts);
        let routes = Arc::new(Routes {
            transport: reader.transport().clone(),
            contacts,
        });
        let reader =
            read_sim::host_with_transport(&reader, 0, CachePolicy::Disabled, routes.clone())?;
        Ok(Self {
            sim,
            reader: Arc::new(reader),
            cid: leaf.cid().clone(),
            routes,
            listed: BTreeSet::new(),
            history: History::default(),
            demand: Sha256::new(),
        })
    }

    fn apply(&mut self, action: Action) -> Result<(), Error> {
        action.apply(&mut self.sim)?;
        match action {
            Action::Offer(id) => {
                self.listed.insert(id);
            }
            Action::Withdraw(id) => {
                self.listed.remove(&id);
            }
            // A silent departure leaves the old introduction in circulation.
            _ => {}
        }
        Ok(())
    }

    fn probe(&mut self, at: u64, window: &mut Window) -> Result<(), Error> {
        let mut expected = Vec::new();
        for (peer, slot) in &self.routes.contacts {
            let i = *slot;
            let listed = self.listed.contains(&disk(i));
            let sampled = (at / INTERVAL).is_multiple_of(MEMBERS[i].sample_every);
            self.demand.update(at.to_le_bytes());
            self.demand.update(disk(i).as_u64().to_le_bytes());
            self.demand.update([u8::from(sampled)]);
            window.offer(i, listed, sampled);
            if listed && sampled {
                expected.push((peer, i, self.history.predict(peer, at % WEEK)));
            }
        }
        self.reader
            .set_known_peers(expected.iter().map(|(peer, ..)| (*peer).clone()));
        let (reader, cid) = (self.reader.clone(), self.cid.clone());
        let replies = self
            .sim
            .block_on(async move { read(&reader, &cid).await })??;
        if self.sim.now() >= instant(at + 1) || replies.len() != expected.len() {
            return Err("population probe crossed a calendar minute or missed a contact".into());
        }
        for (obs, (peer, slot, prediction)) in replies.into_iter().zip(expected) {
            if &obs.peer != peer {
                return Err("unexpected population reply".into());
            }
            if at < LEARN_END {
                self.history.learn(&obs);
            }
            window.observe(slot, prediction, obs)?;
        }
        Ok(())
    }

    fn measure(mut self, case: Case) -> Result<Pass, Error> {
        let events = fixture::events(case, self.sim.scenario_rng());
        let schedule = schedule::fingerprint(&events);
        let mut cuts = BTreeMap::<u64, Vec<Action>>::new();
        for (at, action) in events {
            cuts.entry(at).or_default().push(action);
        }
        for at in (0..=END).step_by(INTERVAL as usize) {
            cuts.entry(at).or_default();
        }

        let mut periods = BTreeMap::new();
        let mut window = Window::default();
        let (mut start, mut tx, mut rx) = (0, 0, 0);
        while let Some((at, actions)) = cuts.pop_first() {
            self.sim.run_until(instant(at))?;
            let period = match at {
                DAY => Some("cold_start"),
                LEARN_END => Some("learning"),
                END => Some("scoring"),
                _ => None,
            };
            if let Some(name) = period {
                let wire = self.sim.network_telemetry();
                let (sent, received) = (wire.total_tx_bytes(), wire.total_rx_bytes());
                periods.insert(
                    name.into(),
                    window.report(start, at, sent - tx, received - rx)?,
                );
                // Cold start is a prefix of learning, not an extra day.
                if at == LEARN_END {
                    (start, tx, rx) = (at, sent, received);
                    window = window.next();
                }
            }
            if at == END {
                break;
            }
            for action in actions {
                self.apply(action)?;
            }
            let (&next, _) = cuts.first_key_value().ok_or("missing population end")?;
            window.integrate(&self.sim, &self.listed, at, next - at)?;
            if at.is_multiple_of(INTERVAL) {
                self.probe(at, &mut window)?;
            }
        }
        let wire = self.sim.network_telemetry();
        Ok(Pass {
            schedule,
            demand: format!("{:x}", self.demand.finalize()),
            result: object([
                ("periods", Json::Object(periods)),
                ("total_tx_bytes", Json::uint(wire.total_tx_bytes())),
                ("total_rx_bytes", Json::uint(wire.total_rx_bytes())),
                (
                    "trace_sha256",
                    Json::string(self.sim.trace_fingerprint().to_hex()),
                ),
                ("trace_events", Json::uint(self.sim.trace_len())),
                ("steps", Json::uint(self.sim.total_steps())),
            ]),
        })
    }
}

fn controls(leaf: &EncodedObject) -> Json {
    let cohorts = MEMBERS.map(|m| {
        (
            m.name.into(),
            object([
                ("domain", Json::string(m.domain)),
                ("normal_routine", Json::string(m.routine.name())),
                ("link", Json::string(m.link)),
                (
                    "inbound_override",
                    m.inbound
                        .map_or(Json::Null, |mode| Json::string(mode.to_string())),
                ),
                ("budget_bytes", Json::uint(m.budget)),
                ("uplink_override_bps", Json::opt_uint(m.uplink_bps)),
                ("contacts", Json::uint(m.contacts)),
                ("arrival_day", Json::uint(m.arrival / DAY)),
                ("sample_every", Json::uint(m.sample_every)),
            ]),
        )
    });
    object([
        ("cohorts", Json::Object(cohorts.into())),
        ("k_target", Json::uint(TARGET as u64)),
        ("object_cid", Json::string(leaf.cid().to_text())),
        ("object_bytes", Json::uint(leaf.raw_bytes().len() as u64)),
        ("reader_link", Json::string(read_sim::COHORT)),
        ("reader_budget_bytes", Json::uint(BUDGET)),
        ("offer_interval_minutes", Json::uint(INTERVAL)),
        ("learning_days", Json::uint(LEARN_END / DAY)),
        ("scoring_days", Json::uint((END - LEARN_END) / DAY)),
    ])
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let links = Links::load()?;
    let leaf = fixture_leaf()?;
    let mut runs = Vec::new();
    for &seed in seeds {
        let mut matched_demand = None;
        for (name, case) in CASES {
            let mut paired_schedule = None;
            for (profile, _) in PROFILES {
                let run = || Trial::new(seed, &links, profile, &leaf)?.measure(case);
                let first = run()?;
                if first != run()? {
                    return Err(format!(
                        "population replay mismatch: {name} {profile} seed {seed}"
                    )
                    .into());
                }
                let Pass {
                    schedule,
                    demand,
                    result,
                } = first;
                if matched_demand.get_or_insert_with(|| demand.clone()) != &demand {
                    return Err("population demand differs across matched runs".into());
                }
                if paired_schedule.get_or_insert_with(|| schedule.clone()) != &schedule {
                    return Err("population schedules differ across profiles".into());
                }
                let hash = sha256_hex(result.to_canonical_compact()?.as_bytes());
                println!("{name} {profile} seed {seed}: replayed {hash}");
                runs.push(object([
                    ("seed", Json::uint(seed)),
                    ("case", Json::string(name)),
                    ("profile", Json::string(profile)),
                    ("schedule_sha256", Json::string(schedule)),
                    ("demand_sha256", Json::string(demand)),
                    ("replay_sha256", Json::string(hash)),
                    ("result", result),
                ]));
            }
        }
    }
    if let Some(path) = output {
        let controls = controls(&leaf);
        let report = object([
            ("kind", Json::string("population_experiment")),
            ("schema_version", Json::uint(1)),
            ("fixture", Json::string("synthetic-population-90d-v1")),
            ("max_steps_per_pass", Json::uint(MAX_STEPS)),
            (
                "recipe_sha256",
                Json::string(sha256_hex(include_bytes!("fixture.rs"))),
            ),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("link_profiles_sha256", links.hashes()),
            (
                "controls_sha256",
                Json::string(sha256_hex(controls.to_canonical_compact()?.as_bytes())),
            ),
            ("controls", controls),
            ("runs", Json::Array(runs)),
        ]);
        std::fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    Ok(())
}
