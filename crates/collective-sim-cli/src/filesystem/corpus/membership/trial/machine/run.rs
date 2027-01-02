//! One sample per fresh trial ID, never one per request. Independent fault
//! initial states and the two populated shutdown cases use fresh owners too.

use std::collections::BTreeMap;
use std::thread;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use super::driver::Driver;
use super::process::Account;
use super::resources::{self, Growth, RSS_LIMIT, Snapshot, TIME_LIMIT, number, reader};
use super::wire::Traffic;
use super::{Args, Arm, Case, Error, Json, Limits, cancel, check, elapsed};

pub(super) struct Sample {
    pub arm: Arm,
    pub seed: u64,
    pub limits: Limits,
    pub verified: u32,
    pub stop: Option<&'static str>,
    pub failure: Option<String>,
    pub times: BTreeMap<String, u64>,
    pub comparisons: BTreeMap<String, u64>,
    pub unsupported: BTreeMap<&'static str, &'static str>,
    pub progress: Vec<Json>,
    pub traffic: BTreeMap<&'static str, Traffic>,
    pub outcomes: BTreeMap<String, u64>,
    pub trace: Sha256,
    pub snapshots: BTreeMap<&'static str, Snapshot>,
    pub fault_counters: BTreeMap<String, Json>,
    pub pre_idle: Option<Json>,
    pub growth: Option<Growth>,
    pub peak_waiting: usize,
    pub cold_evictions: u64,
    pub refetches: u64,
    pub guarded_peak: u64,
    pub wall_ns: u64,
}

impl Sample {
    pub fn new(arm: Arm, seed: u64, limits: Limits) -> Self {
        let mut unsupported = BTreeMap::new();
        if arm == Arm::Eight {
            unsupported.insert("detail", "no_control_reader_detail");
            unsupported.insert("first_128", "no_control_paged_listing");
            unsupported.insert("root_lookup", "no_control_root_lookup_without_admission");
            unsupported.insert("index_comparisons", "no_control_comparison_counters");
        }
        let mut traffic = BTreeMap::new();
        for key in [
            "population",
            "admissions",
            "reads",
            "local_control",
            "idle",
            "independent_share",
        ] {
            traffic.insert(key, Traffic::default());
        }
        Self {
            arm,
            seed,
            limits,
            verified: 0,
            stop: None,
            failure: None,
            times: BTreeMap::new(),
            comparisons: BTreeMap::new(),
            unsupported,
            progress: Vec::new(),
            traffic,
            outcomes: BTreeMap::new(),
            trace: Sha256::new(),
            snapshots: BTreeMap::new(),
            fault_counters: BTreeMap::new(),
            pre_idle: None,
            growth: None,
            peak_waiting: 0,
            cold_evictions: 0,
            refetches: 0,
            guarded_peak: 0,
            wall_ns: 0,
        }
    }

    pub fn time(&mut self, key: &str, ns: u64) -> Result<(), Error> {
        let std::collections::btree_map::Entry::Vacant(entry) = self.times.entry(key.into()) else {
            return Err("duplicate machine checkpoint".into());
        };
        entry.insert(ns);
        Ok(())
    }

    pub fn capture(
        &mut self,
        key: &'static str,
        account: &Account,
        args: &Args,
    ) -> Result<(), Error> {
        let snapshot = Snapshot::capture(&account.reader, args.probe.as_deref())?;
        if key == "empty"
            && let Some(share) = &account.share
        {
            self.snapshots.insert(
                "standalone_share",
                Snapshot::capture(share, args.probe.as_deref())?,
            );
        }
        self.snapshots.insert(key, snapshot);
        Ok(())
    }
}

pub(super) fn idle(duration: Duration) -> Result<(), Error> {
    let until = Instant::now() + duration;
    while Instant::now() < until {
        cancel::check()?;
        thread::sleep(
            until
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(100)),
        );
    }
    Ok(())
}

pub(super) fn bound(elapsed: Duration, peak: u64) -> Option<&'static str> {
    if peak >= RSS_LIMIT {
        Some("rss_limit")
    } else if elapsed >= TIME_LIMIT {
        Some("time_limit")
    } else {
        None
    }
}

fn populate(d: &mut Driver<'_>, count: u32, primary: bool, start: Instant) -> Result<(), Error> {
    let begin = Instant::now();
    for i in 0..count {
        if d.case.stress() {
            d.sample.guarded_peak = d.sample.guarded_peak.max(resources::peak(&d.account)?);
            if let Some(stop) = bound(start.elapsed(), d.sample.guarded_peak) {
                d.sample.stop = Some(stop);
                break;
            }
        }
        let member = d.case.work.population.member(i)?;
        let Some(ns) = d.admit(&member, primary)? else {
            d.sample.stop = Some("catalog_budget");
            break;
        };
        if primary {
            d.sample.verified = d.joined;
            if i + 1 == count && !d.case.stress() {
                d.sample.time("join", ns)?;
            }
        }
    }
    if primary {
        d.sample.time("population", elapsed(begin))?;
        d.sample.guarded_peak = d.sample.guarded_peak.max(resources::peak(&d.account)?);
        if d.case.stress()
            && let Some(stop) = bound(start.elapsed(), d.sample.guarded_peak)
        {
            d.sample.stop = Some(stop);
        }
        check(
            d.sample.traffic["population"].requests == d.joined as u64,
            "wrong root-only request count",
        )?;
    }
    check(
        d.joined == count || d.case.stress() && d.sample.stop.is_some(),
        "incomplete required population",
    )?;
    d.audit()
}

fn check_resources(d: &mut Driver<'_>, key: &'static str) -> Result<(), Error> {
    d.sample.capture(key, &d.account, d.case.args)?;
    let snapshot = &d.sample.snapshots[key];
    snapshot.check_idle(&d.sample.snapshots["empty"], d.joined)?;
    let r = reader(&snapshot.stats)?;
    let limits = d.sample.limits;
    check(
        number(r, "raw_bytes")? <= limits.cache_bytes as u64,
        "raw cache budget exceeded",
    )?;
    if d.case.arm == Arm::Catalog {
        check(
            number(r, "peak_catalog_bytes")? <= limits.catalog_bytes as u64
                && number(r, "peak_bookkeeping_bytes")? <= limits.bookkeeping_bytes as u64
                && number(r, "peak_work_bytes")? <= limits.work_bytes as u64,
            "catalog, index or work budget exceeded",
        )?;
    }
    d.peers.quiet()
}

fn primary(case: Case<'_>, sample: &mut Sample, start: Instant) -> Result<(), Error> {
    let mut d = Driver::new(case, sample.limits, sample, true)?;
    let count = case.count();
    populate(&mut d, count, true, start)?;
    if case.stress() {
        if !matches!(d.sample.stop, Some("time_limit" | "rss_limit")) {
            check_resources(&mut d, "reached")?;
            if d.joined > 0 {
                for i in [0, d.joined - 1] {
                    let m = case.work.population.member(i)?;
                    d.lookup("alias", &m.alias, Some(&m.root), None)?;
                }
                d.peers.quiet()?;
            }
        }
        d.account.stop()?;
        return Ok(());
    }
    let before = d.account.reader.stats()?;
    check(
        number(reader(&before)?, "objects")? == u64::from(count),
        "root-only cache mismatch",
    )?;
    let idle_start = Instant::now();
    idle(case.args.idle())?;
    d.sample.time("idle", elapsed(idle_start))?;
    d.peers.quiet()?;
    check_resources(&mut d, "idle")?;
    let snapshots = &d.sample.snapshots;
    check(
        reader(&before)? == reader(&snapshots["idle"].stats)?,
        "idle activity",
    )?;
    d.sample.pre_idle = Some(before);
    d.sample.growth = Some(Growth::new(
        case.arm,
        count,
        &snapshots["bare"],
        &snapshots["empty"],
        &snapshots["idle"],
    )?);
    for phase in &case.work.phases {
        match phase.initial {
            "populated" => {
                d.phase(phase)?;
                if count == 0 {
                    d.points("empty", None)?;
                } else {
                    let town = case.work.population.member(0)?;
                    d.detail(&town, false)?;
                    d.first_read(&town)?;
                }
            }
            "first_eight" if (phase.name == "control") == (case.arm == Arm::Eight) => {
                d.phase(phase)?;
                if case.arm == Arm::Catalog {
                    check(d.joined == 9, "catalog did not admit ninth")?;
                    let ninth = case.work.population.make(super::Archive::at(8))?;
                    d.leave(&ninth.alias)?;
                    d.forget(&ninth.root);
                }
                check(d.joined == 8, "failed ninth changed membership")?;
            }
            "populated_cache_empty" => {
                d.cold()?;
                d.phase(phase)?;
            }
            "empty" | "town_music_roots_only" | "first_eight" => {}
            _ => return Err("unknown machine initial state".into()),
        }
    }
    if count > 0 {
        let town = case.work.population.member(0)?;
        d.churn(&town)?;
        check_resources(&mut d, "after_churn")?;
        for i in (0..count).rev() {
            let m = case.work.population.member(i)?;
            let ns = d.leave(&m.alias)?;
            if i + 1 == count {
                d.sample.time("leave", ns)?;
            }
        }
        d.audit()?;
        check_resources(&mut d, "after_leave")?;
    }
    let ns = d.account.stop()?;
    d.sample.time(
        if count == 0 {
            "shutdown_idle"
        } else {
            "shutdown_drained"
        },
        ns,
    )
}

fn auxiliary(case: Case<'_>, sample: &mut Sample) -> Result<(), Error> {
    for phase in &case.work.phases {
        if !matches!(phase.initial, "empty" | "town_music_roots_only") {
            continue;
        }
        let mut limits = Limits::default();
        if phase.name == "pressure" {
            let town = case.work.population.member(0)?;
            limits.cache_bytes = town.inline[&town.root].len();
        }
        let mut d = Driver::new(case, limits, sample, false)?;
        if phase.initial == "town_music_roots_only" {
            populate(&mut d, 2, false, Instant::now())?;
        }
        d.phase(phase)?;
        let stats = d.account.reader.stats()?;
        check(
            number(reader(&stats)?, "raw_bytes")? <= limits.cache_bytes as u64,
            "fault run exceeded cache budget",
        )?;
        d.sample.fault_counters.insert(phase.name.into(), stats);
        d.account.stop()?;
    }
    for active in [false, true] {
        let mut d = Driver::new(case, Limits::default(), sample, false)?;
        populate(&mut d, case.count(), false, Instant::now())?;
        if active {
            d.stall(&case.work.population.member(0)?, false)?;
            d.stop_active()?;
        } else {
            let ns = d.account.stop()?;
            d.sample.time("shutdown_idle", ns)?;
        }
    }
    Ok(())
}

pub(super) fn trial(case: Case<'_>, limits: Limits) -> Result<Sample, Error> {
    let start = Instant::now();
    let mut sample = Sample::new(case.arm, case.seed, limits);
    let result = primary(case, &mut sample, start).and_then(|()| {
        if !case.stress() && case.count() > 0 {
            auxiliary(case, &mut sample)?;
        }
        Ok::<_, Error>(())
    });
    cancel::check()?;
    sample.wall_ns = elapsed(start);
    if let Err(error) = result {
        eprintln!(
            "{} {} {} seed {}: {error}",
            case.mode.label(),
            case.arm.label(),
            case.count(),
            case.seed
        );
        sample.failure = Some(error.to_string());
    }
    Ok(sample)
}
