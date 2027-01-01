//! Wall clocks, process sampling, fixture directories and TCP stay at this
//! edge. Only the explicitly supplied, instrumented preview can own a trial.

mod observe;
mod peer;
mod process;

use std::collections::BTreeMap;
use std::fs;
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, Instant};

use collective_fs::draft::link::PublicLink;

use super::report::{Decision, Measurements};
use super::workload::{NAMES, NOTES, PAGE};
use super::*;
use crate::config::sha256_hex;
use crate::filesystem::corpus::gate::observations::number;
use observe::Sample;
use process::Host;

const WAIT: Duration = Duration::from_secs(6);

fn ns(start: Instant) -> u64 {
    start
        .elapsed()
        .as_nanos()
        .try_into()
        .expect("bounded trial duration")
}

fn pause() -> Result<()> {
    cancel::check()?;
    std::thread::sleep(Duration::from_millis(1));
    Ok(())
}

impl Local {
    pub(super) fn identify(&self) -> Result<Json> {
        Ok(object([
            ("profile", Json::string("synthetic_numeric_loopback")),
            (
                "cli_sha256",
                Json::string(sha256_hex(&fs::read(&self.binary)?)),
            ),
            ("feature", Json::string("share-trial")),
            ("hardware", Json::string(&self.hardware)),
            ("rustc", Json::string(&self.rustc)),
        ]))
    }
}

struct Machine<'a> {
    arm: Arm,
    home: PathBuf,
    hosts: Vec<Host>,
    links: BTreeMap<usize, PublicLink>,
    old: Option<TcpStream>,
    blocked: Vec<peer::Blocked>,
    music: peer::Music,
    window: Duration,
    observed_idle: u64,
    cancellation: Vec<Json>,
    samples: BTreeMap<&'static str, Vec<Sample>>,
    metrics: Measurements,
    decision: &'a mut Decision,
}

impl Driver for Machine<'_> {
    fn sample(&mut self, phase: &'static str, state: &State<'_>) -> Result<Vec<Charges>> {
        self.music.check_idle()?;
        let mut samples = Vec::new();
        for (i, host) in self.hosts.iter().enumerate() {
            let live = state.on(self.arm, i).collect::<Vec<_>>();
            let reader = if i == 0 { state.reader } else { None };
            let sample = Sample::take(
                host,
                &live,
                reader,
                phase == "stalled" && i == 0,
                self.decision,
            )
            .map_err(|e| format!("{phase} owner {i}: {e}"))?;
            if phase == "before_stop" {
                sample.check_activity(i == 0)?;
            }
            samples.push(sample);
        }
        let bytes = samples
            .iter()
            .map(|s| Charges {
                stored: s.stored,
                catalog: s.metadata,
            })
            .collect();
        self.samples.insert(phase, samples);
        Ok(bytes)
    }

    fn offer(&mut self, slot: usize, tree: &Tree, decision: Review) -> Result<Option<Cid>> {
        let name = NAMES[slot];
        let dir = self.home.join(name);
        fs::create_dir_all(dir.join("archive"))?;
        fs::write(dir.join(PAGE), &tree.page)?;
        fs::write(dir.join(NOTES), &tree.notes)?;
        let args = if self.arm == Arm::Shared {
            vec!["share", "--as", name, name]
        } else {
            vec!["serve", name]
        };
        let host = &self.hosts[self.arm.owner(slot)];
        let start = Instant::now();
        let mut client = host.client(&args)?;
        if decision != Review::Full {
            let review = client.review()?;
            check(
                review.contains(&format!("Root: {}\n", tree.root))
                    && review.contains(&format!("Link name: {name} | Attached to host"))
                    && review.contains("Files: 2 | Size: 1048576 B")
                    && review.contains("Direct (loopback only; not anonymous)"),
                "wrong review",
            )?;
            client.confirm(decision == Review::Approve)?;
        }
        let out = client.wait(i32::from(decision != Review::Approve))?;
        let elapsed = ns(start);
        if decision == Review::Full {
            check(
                out.stdout.is_empty()
                    && out.stderr.contains("Share limit reached.")
                    && !out.stderr.contains("[y/N]"),
                "fifth offer did not fail before review",
            )?;
            self.metrics.refusal.push(elapsed);
            return Ok(None);
        }
        if decision == Review::Decline {
            check(
                out.stdout.is_empty() && out.stderr.contains("Sharing declined."),
                "failed confirmation produced a link",
            )?;
            return Ok(None);
        }
        let link: PublicLink = out
            .stdout
            .strip_suffix('\n')
            .ok_or("missing link")?
            .parse()
            .map_err(|_| "malformed trial link")?;
        check(
            link.name() == name
                && link.root() == &tree.root
                && !self.links.values().any(|old| old.peer() == link.peer()),
            "changed link or shared listener",
        )?;
        let reservation_ns = out
            .stderr
            .lines()
            .find_map(|l| l.strip_prefix("share-reservation-ns "))
            .ok_or("missing reservation timing")?
            .parse()?;
        check(reservation_ns <= elapsed, "reservation clock drift")?;
        self.metrics.start.push(reservation_ns);
        self.metrics.start_wall.push(elapsed);
        let root = link.root().clone();
        check(
            self.links.insert(slot, link).is_none(),
            "replaced active link",
        )?;
        Ok(Some(root))
    }

    fn idle(&mut self) -> Result<()> {
        let start = Instant::now();
        while let Some(left) = self.window.checked_sub(start.elapsed()) {
            cancel::check()?;
            std::thread::sleep(left.min(Duration::from_millis(250)));
        }
        self.observed_idle = ns(start);
        Ok(())
    }

    fn transfer(&mut self, offers: &[Tree]) -> Result<Wave> {
        let start = Instant::now();
        let progress = std::thread::scope(|scope| {
            let mut jobs = Vec::new();
            for (i, tree) in offers.iter().enumerate() {
                let link = &self.links[&i];
                jobs.push(scope.spawn(move || {
                    let mut stream = peer::connect(link)?;
                    let mut bytes = 0;
                    for cid in tree.ordered() {
                        bytes += peer::read_object(&mut stream, tree, cid)?;
                    }
                    Ok::<_, Error>(Progress {
                        bytes,
                        elapsed_ns: ns(start),
                    })
                }));
            }
            jobs.into_iter()
                .map(|job| job.join().map_err(|_| "visitor thread failed")?)
                .collect::<Result<Vec<_>>>()
        })?;
        Ok(Wave {
            elapsed_ns: ns(start),
            offers: progress,
        })
    }

    fn reader(&mut self, op: Read, music: &Tree) -> Result<()> {
        self.music.perform(op, &self.hosts[0], music)
    }

    fn get(&mut self, slot: usize, cid: &Cid, expect: Expect) -> Result<Option<Vec<u8>>> {
        if expect == Expect::Closed {
            peer::stale(self.old.take().ok_or("missing old socket")?, cid)?;
            return Ok(None);
        }
        peer::probe(&self.links[&slot], cid, expect)
    }

    fn stall(&mut self, first: &Tree) -> Result<()> {
        let link = &self.links[&0];
        let mut old = peer::connect(link)?;
        peer::read_object(&mut old, first, &first.root)?;
        self.old = Some(old);
        for held in 0..READS_PER_OFFER {
            self.blocked
                .push(peer::Blocked::start(link, first, &self.hosts[0], held)?);
        }
        Ok(())
    }

    fn withdraw(&mut self, slot: usize, stalled: bool) -> Result<()> {
        let name = NAMES[slot];
        let host = &self.hosts[self.arm.owner(slot)];
        let (args, message) = if self.arm == Arm::Shared {
            (vec!["unshare", name], format!("Stopped sharing {name}."))
        } else {
            (vec!["unserve"], String::from("Sharing withdrawn."))
        };
        let start = Instant::now();
        let out = host.run(&args)?;
        let elapsed = ns(start);
        check(
            out.stdout.starts_with(&message) && out.stderr.is_empty(),
            "unconfirmed withdrawal",
        )?;
        let link = self.links.remove(&slot).ok_or("wrong grant withdrawn")?;
        peer::closed(link.peer())?;
        if stalled {
            self.metrics.stalled.push(elapsed);
            check(
                self.blocked.len() == READS_PER_OFFER,
                "missing stalled readers",
            )?;
            for blocked in self.blocked.drain(..) {
                let dispatched = blocked.dispatched;
                let received = blocked.drain()?;
                self.metrics.dispatched.push(dispatched);
                self.cancellation.push(object([
                    ("dispatched", Json::uint(dispatched as u64)),
                    ("received_prefix_bytes", Json::uint(received)),
                    ("drained_ack_ns", Json::uint(elapsed)),
                    ("observed_close_ns", Json::uint(ns(start))),
                ]));
            }
        } else {
            self.metrics.ordinary.push(elapsed);
        }
        Ok(())
    }

    fn stop(&mut self, active: Option<&Tree>) -> Result<()> {
        let live = if let Some(tree) = active {
            let mut stream = peer::connect(&self.links[&0])?;
            peer::read_object(&mut stream, tree, &tree.root)?;
            Some((stream, &tree.root))
        } else {
            None
        };
        for host in &mut self.hosts {
            host.stop()?;
        }
        if let Some((stream, cid)) = live {
            peer::stale(stream, cid)?;
        }
        for link in self.links.values() {
            peer::closed(link.peer())?;
        }
        self.music.check_idle()?;
        check(
            self.old.is_none() && self.blocked.is_empty(),
            "connections survived stop",
        )
    }
}

impl Machine<'_> {
    fn finish(mut self, findings: Findings, count: usize) -> Result<(Json, Measurements, String)> {
        let mut costs = Vec::new();
        let idle = &self.samples["idle"];
        self.metrics.idle_rss = idle.iter().map(Sample::rss).sum();
        for (i, current) in idle.iter().enumerate() {
            let empty = &self.samples["empty"][i];
            let guard = current.idle(&self.samples["before_idle"][i], empty, self.decision)?;
            let mut previous = empty;
            let mut additions = Vec::new();
            for (slot, &name) in NAMES.iter().take(count).enumerate() {
                if self.arm.owner(slot) != i {
                    continue;
                }
                let sample = &self.samples[name][i];
                additions.push(object([
                    ("offer", Json::string(name)),
                    ("growth", previous.change(sample)?),
                    (
                        "allocation",
                        sample.allocation_since(previous, self.decision)?,
                    ),
                ]));
                previous = sample;
            }
            let drained = self.samples.get("drained").map(|row| &row[i]);
            costs.push(object([
                ("idle_window", guard),
                ("incremental_idle", empty.change(current)?),
                (
                    "incremental_peak_rss_bytes",
                    self.samples
                        .get("before_stop")
                        .map_or(current, |s| &s[i])
                        .peak_growth(empty)?,
                ),
                ("attach_costs", Json::Array(additions)),
                (
                    "reclaimed_idle_minus_drained",
                    drained.map_or(Ok(Json::Null), |d| d.change(current))?,
                ),
            ]));
        }
        let answers = hash(&findings.answers)?;
        let report = object([
            ("answers_sha256", Json::string(&answers)),
            ("observed_idle_ns", Json::uint(self.observed_idle)),
            (
                "checkpoints",
                Json::Object(
                    self.samples
                        .into_iter()
                        .map(|(phase, values)| {
                            (
                                phase.into(),
                                Json::Array(values.iter().map(Sample::json).collect()),
                            )
                        })
                        .collect(),
                ),
            ),
            ("by_owner", Json::Array(costs)),
            ("commands", self.metrics.raw()),
            ("transfer", findings.transfer),
            ("cancellation", Json::Array(self.cancellation)),
        ]);
        Ok((report, self.metrics, answers))
    }
}

pub(super) fn run(
    local: &Local,
    work: &Workload,
    arm: Arm,
    full: bool,
    decision: &mut Decision,
) -> Result<(Json, Measurements, String)> {
    let temp = tempfile::Builder::new()
        .prefix("pw")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let home = temp.path().canonicalize()?;
    let binary = local.binary.canonicalize()?;
    let mut hosts = Vec::new();
    for i in 0..arm.owners(work.offers.len()) {
        hosts.push(Host::start(&binary, home.join(i.to_string()))?);
    }
    let mut machine = Machine {
        arm,
        home,
        hosts,
        decision,
        links: BTreeMap::new(),
        old: None,
        blocked: Vec::new(),
        music: peer::Music::bind()?,
        window: if full {
            Duration::from_secs(IDLE_SECONDS)
        } else {
            Duration::from_millis(report::SHORT_IDLE_MS)
        },
        observed_idle: 0,
        cancellation: Vec::new(),
        samples: BTreeMap::new(),
        metrics: Measurements::default(),
    };
    let findings = exercise(&mut machine, work, arm)?;
    let observation = machine.finish(findings, work.offers.len())?;
    temp.close()?;
    Ok(observation)
}
