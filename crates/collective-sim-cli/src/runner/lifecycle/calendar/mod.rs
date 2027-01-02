//! Opt-in calendar workload, separate from the locked Stage 2 schedules.
//! The driver owns the clock boundaries and the answer key. The reader
//! samples the same peers at the same phases even after permanent loss.

mod evidence;
pub(crate) mod population;
mod schedule;
#[cfg(test)]
mod tests;

use std::sync::{Arc, Mutex};

use collective_host::{CachePolicy, DagNode, Host, HostPeerHandler, PeerClientError};
use collective_object::{Cid, EncodedObject, WriteEncryption};
use collective_runtime::InstantNs;
use collective_sim::{HostConfig, HostContext, HostId, SimConfig, Simulator, TraceMode};
use collective_transport::{PeerId, TransportError};
use sha2::{Digest, Sha256};

use crate::dag_workload::encode_fixture_node;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::read_sim;
use crate::runner::{RunError, record_fatal, seed_store_objects};
pub(crate) use evidence::Args;
use schedule::{Action, DAY, END, HOUR, PROVIDERS, READER, WEEK};

type Error = Box<dyn std::error::Error + Send + Sync>;

const MINUTE_NS: u64 = 60_000_000_000;
const BUDGET: u64 = 64 * 1024;
const MAX_STEPS: u64 = 100_000;
const INTERVAL: u64 = 6 * HOUR;
const PERIODS: [(&str, u64, u64); 3] = [
    ("warmup", 0, DAY),
    ("training", DAY, 4 * WEEK),
    ("scoring", 4 * WEEK, END),
];

fn instant(minute: u64) -> InstantNs {
    InstantNs::from_nanos(minute * MINUTE_NS)
}

fn simulator(seed: u64) -> Simulator {
    Simulator::new(
        SimConfig::new(seed)
            .without_wall_clock_epoch()
            .with_trace_mode(TraceMode::FingerprintOnly)
            .with_max_steps(MAX_STEPS),
    )
}

fn fixture_leaf() -> Result<EncodedObject, Error> {
    Ok(encode_fixture_node(
        &DagNode::leaf(vec![7; 1024]),
        WriteEncryption::None,
    )?)
}

fn seed_disk(sim: &mut Simulator, ctx: &HostContext, leaf: &EncodedObject) -> Result<(), Error> {
    let store = ctx.store().clone();
    let pin = leaf.cid().clone();
    let object = (pin.clone(), Arc::from(leaf.raw_bytes()));
    sim.block_on(async move { seed_store_objects(&store, &[object], &[pin]).await })??;
    Ok(())
}

fn serve(ctx: &HostContext) -> Result<(), RunError> {
    let handler = HostPeerHandler::new(ctx.store().clone());
    if !ctx.register_handler(Arc::new(handler)) {
        return Err(RunError::new(format!("cannot serve on {}", ctx.host_id())));
    }
    Ok(())
}

impl Action {
    fn apply(self, sim: &mut Simulator) -> Result<(), RunError> {
        match self {
            Self::Lose(id) => sim.depart_host(id)?,
            Self::Crash(id) => sim.crash_host(id)?,
            Self::Restart(id) => serve(&sim.restart_host(id)?)?,
            Self::Graceful(id) => serve(&sim.graceful_restart_host(id)?)?,
            Self::Sleep(id) => sim.sleep_host(id)?,
            Self::Wake(id) => sim.wake_host(id)?,
            Self::Cut(a, b) => sim.partition_hosts(a, b)?,
            Self::Heal(a, b) => sim.heal_partition(a, b)?,
            Self::CutOneWay(a, b) => sim.partition_one_way(a, b)?,
            Self::HealOneWay(a, b) => sim.heal_one_way_partition(a, b)?,
            Self::Offer(id) => serve(&sim.host_context(id)?)?,
            Self::Withdraw(id) => {
                if !sim.clear_handler(id)? {
                    return Err(RunError::new(format!("no offer to withdraw on {id}")));
                }
            }
        }
        Ok(())
    }
}

/// Replay one foreground reader's absence, including the return boundary
/// even when it falls exactly at the end of the 90-day calendar.
pub(crate) fn during_absence(
    sim: &mut Simulator,
    reader: HostId,
    days: u64,
    offline: impl FnOnce(&mut Simulator) -> Result<(), Error>,
) -> Result<String, Error> {
    if !(1..=END / DAY).contains(&days) {
        return Err("reader absence outside the calendar".into());
    }
    let back = days * DAY;
    let mut device = schedule::Device {
        awake: vec![(0, back + 1)],
        away: vec![(0, back)],
        ..Default::default()
    };
    let mut events = Vec::new();
    device.power(reader, back + 1, &mut events);
    if events != [(0, Action::Sleep(reader)), (back, Action::Wake(reader))] {
        return Err("incomplete absence schedule".into());
    }
    events[0].1.apply(sim)?;
    offline(sim)?;
    sim.run_until(instant(back))?;
    events[1].1.apply(sim)?;
    Ok(schedule::fingerprint(&events))
}

/// The entire policy-visible input. In particular, an unreachable peer has
/// no "asleep", "lost", site, scheduled return, or training-set annotation.
#[derive(Debug, PartialEq, Eq)]
struct Observation {
    minute_of_week: u64,
    peer: PeerId,
    outcome: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Verified = 0,
    Unreachable = 1,
    TimedOut = 2,
}

async fn read(reader: &Host, cid: &Cid) -> Result<Vec<Observation>, PeerClientError> {
    let mut observations = Vec::new();
    for peer in reader.known_peers() {
        let outcome = match reader.peer_client().get_object(&peer, cid).await {
            Ok(_) => Outcome::Verified,
            Err(PeerClientError::Transport(TransportError::Unreachable)) => Outcome::Unreachable,
            Err(PeerClientError::Transport(TransportError::TimedOut)) => Outcome::TimedOut,
            Err(error) => return Err(error),
        };
        observations.push(Observation {
            minute_of_week: reader.clock().now().as_nanos() / MINUTE_NS % WEEK,
            peer,
            outcome,
        });
    }
    Ok(observations)
}

#[derive(Clone, Default)]
struct Samples {
    verified: u64,
    unreachable: u64,
    timed_out: u64,
    visible: Sha256,
}

impl Samples {
    fn observe(&mut self, obs: Observation) {
        self.visible.update(obs.minute_of_week.to_le_bytes());
        self.visible.update(obs.peer.as_bytes());
        self.visible.update([obs.outcome as u8]);
        match obs.outcome {
            Outcome::Verified => self.verified += 1,
            Outcome::Unreachable => self.unreachable += 1,
            Outcome::TimedOut => self.timed_out += 1,
        }
    }

    fn report(self, tx: u64, rx: u64) -> Json {
        object([
            ("verified", Json::uint(self.verified)),
            ("unreachable", Json::uint(self.unreachable)),
            ("timed_out", Json::uint(self.timed_out)),
            (
                "observations_sha256",
                Json::string(format!("{:x}", self.visible.finalize())),
            ),
            ("tx_bytes", Json::uint(tx)),
            ("rx_bytes", Json::uint(rx)),
        ])
    }
}

struct Driver {
    sim: Simulator,
    reader: Arc<Host>,
    cid: Cid,
    schedule_sha256: String,
    fatal: Arc<Mutex<Option<RunError>>>,
}

impl Driver {
    fn new(
        mut sim: Simulator,
        config: &HostConfig,
        calendar: schedule::Calendar,
    ) -> Result<Self, Error> {
        let ctx = sim.add_host_with_id(READER, config.clone())?;
        let reader = read_sim::host(&ctx, 0, CachePolicy::Disabled)?;
        reader.set_known_peers(PROVIDERS.map(|id| id.to_peer_id()));
        let leaf = fixture_leaf()?;
        let cid = leaf.cid().clone();
        for id in PROVIDERS {
            let ctx = sim.add_host_with_id(id, config.clone())?;
            seed_disk(&mut sim, &ctx, &leaf)?;
            serve(&ctx)?;
        }

        let events = calendar.expand();
        let schedule_sha256 = schedule::fingerprint(&events);
        let fatal = Arc::new(Mutex::new(None));
        for (minute, action) in events {
            let error = fatal.clone();
            sim.schedule_action_at(instant(minute), move |sim| {
                if let Err(err) = action.apply(sim) {
                    record_fatal(&error, err);
                }
            })?;
        }
        Ok(Self {
            sim,
            reader: Arc::new(reader),
            cid,
            schedule_sha256,
            fatal,
        })
    }

    fn sample(&mut self, at: u64) -> Result<Vec<Observation>, Error> {
        self.sim.run_until(instant(at))?;
        let reader = self.reader.clone();
        let cid = self.cid.clone();
        Ok(self
            .sim
            .block_on(async move { read(&reader, &cid).await })??)
    }

    fn measure(mut self) -> Result<Json, Error> {
        let mut periods = std::collections::BTreeMap::new();
        let (mut tx, mut rx) = (0, 0);
        for (name, start, end) in PERIODS {
            let mut samples = Samples::default();
            for at in (start..end).step_by(INTERVAL as usize) {
                for obs in self.sample(at)? {
                    samples.observe(obs);
                }
            }
            if end == END {
                self.sim.run_until(instant(end))?;
            } else {
                self.sim.run_before(instant(end))?;
            }
            if let Some(err) = self
                .fatal
                .lock()
                .expect("calendar error lock poisoned")
                .take()
            {
                return Err(err.into());
            }
            let wire = self.sim.network_telemetry();
            let (sent, received) = (wire.total_tx_bytes(), wire.total_rx_bytes());
            periods.insert(name.into(), samples.report(sent - tx, received - rx));
            (tx, rx) = (sent, received);
        }
        Ok(object([
            ("periods", Json::Object(periods)),
            ("schedule_sha256", Json::string(self.schedule_sha256)),
            ("total_tx_bytes", Json::uint(tx)),
            ("total_rx_bytes", Json::uint(rx)),
            (
                "trace_sha256",
                Json::string(self.sim.trace_fingerprint().to_hex()),
            ),
            ("trace_events", Json::uint(self.sim.trace_len())),
            ("steps", Json::uint(self.sim.total_steps())),
        ]))
    }
}

fn run(seed: u64, config: &HostConfig) -> Result<Json, Error> {
    let sim = simulator(seed);
    let calendar = schedule::fixture(sim.scenario_rng());
    Driver::new(sim, config, calendar)?.measure()
}
