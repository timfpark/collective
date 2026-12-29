//! ADR 0025: screen every run first. Never pool machines, compare a control
//! as a candidate, or compute a percentile over just the surviving seeds.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::report::{Evidence, Machine, Pair, Platform, Series};
use crate::schedule::{CacheState, Candidate, Case, Condition, Phase, REPETITIONS};
use crate::stats::{self, Change, Primary, Samples, Spread};
use crate::telemetry::{Failure, Measurement, Observation};
use crate::workload::{EDITS, PATHS};

#[cfg(test)]
mod tests;

const PRIMARY: Condition = Condition {
    case: Case::Blog,
    cache_state: CacheState::Warm,
    phase: Phase::Edit,
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum Metric {
    ReadMedianNs,
    ReadP95Ns,
    SaveMedianNs,
    SaveP95Ns,
    FirstOpenNs,
    ElapsedNs,
    CpuNs,
    PeakRssBytes,
    PeakDiskBytes,
    PeakLogicalBytes,
    PeakCacheBytes,
    TemporaryBytes,
    WalBytes,
    StagingBytes,
    DeviceReadBytes,
    DeviceWriteBytes,
    SyncCount,
    SyncNs,
    RestartNs,
    ReclaimedBytes,
}

impl Metric {
    fn guarded(self, cache: CacheState) -> bool {
        matches!(
            self,
            Self::ReadP95Ns
                | Self::SaveP95Ns
                | Self::ElapsedNs
                | Self::CpuNs
                | Self::PeakRssBytes
                | Self::PeakDiskBytes
                | Self::DeviceWriteBytes
        ) || (self == Self::FirstOpenNs && cache == CacheState::Cold)
    }
}

type Metrics<T> = BTreeMap<Metric, T>;
type Columns = Metrics<Samples>;
type Protected = BTreeMap<(Condition, Candidate), Columns>;

/// First compute within-run percentiles. Across repetitions, one seed gets
/// one vote regardless of path count or engine speed.
fn metrics(phase: Phase, m: &Measurement) -> Option<Metrics<u64>> {
    use Metric::*;
    let engine = m.engine;
    let blocks = engine.peak_disk_blocks;
    let auxiliary = engine.peak_auxiliary_bytes.unwrap_or_default();
    let mut values = BTreeMap::from([
        (ElapsedNs, m.elapsed_ns),
        (CpuNs, m.cpu_ns),
        (PeakRssBytes, m.peak_rss_bytes),
        (PeakDiskBytes, blocks.allocated_bytes().ok()?),
        (PeakLogicalBytes, engine.peak_logical_bytes),
        (PeakCacheBytes, engine.peak_cache_bytes),
        (
            TemporaryBytes,
            auxiliary.temporary.max(blocks.temporary * 512),
        ),
        (WalBytes, auxiliary.wal.max(blocks.wal * 512)),
        (StagingBytes, auxiliary.staging.max(blocks.staging * 512)),
        (SyncCount, engine.sync_count),
        (SyncNs, engine.sync_ns),
        (ReclaimedBytes, engine.reclaimed_bytes),
    ]);
    if let Some(bytes) = engine.device_read_bytes {
        values.insert(DeviceReadBytes, bytes);
    }
    if let Some(bytes) = engine.device_write_bytes {
        values.insert(DeviceWriteBytes, bytes);
    }
    let t = &m.timings;
    let total = t
        .operations_ns
        .iter()
        .chain(&t.first_open_ns)
        .chain(&t.restart_ns)
        .try_fold(0u64, |total, &ns| total.checked_add(ns))?;
    if total > m.elapsed_ns
        || m.elapsed_ns == 0
        || m.peak_rss_bytes == 0
        || engine.peak_logical_bytes == 0
        || values[&PeakDiskBytes] == 0
    {
        return None;
    }
    match (phase, t.first_open_ns, t.restart_ns, t.operations_ns.len()) {
        (Phase::Import | Phase::ReleaseGc, None, Some(restart), 0) => {
            values.insert(RestartNs, restart);
        }
        (Phase::Read, Some(first), None, PATHS) => {
            values.insert(FirstOpenNs, first);
            let (median, p95) = stats::percentiles(&t.operations_ns);
            values.insert(ReadMedianNs, median);
            values.insert(ReadP95Ns, p95);
        }
        (Phase::Edit, None, None, EDITS) => {
            let (median, p95) = stats::percentiles(&t.operations_ns);
            values.insert(SaveMedianNs, median);
            values.insert(SaveP95Ns, p95);
        }
        _ => return None,
    }
    Some(values)
}

fn columns(series: &Series, arm: fn(&Pair) -> &Observation) -> Option<Columns> {
    if !series.pairs.iter().map(|p| p.seed).eq(1..=REPETITIONS) {
        return None;
    }
    let rows = series
        .pairs
        .iter()
        .map(|pair| {
            let observation = arm(pair);
            if !observation.failures.is_empty() {
                return None;
            }
            metrics(series.condition.phase, observation.measurement.as_ref()?)
        })
        .collect::<Option<Vec<_>>>()?;
    let mut result = Columns::new();
    for &metric in rows[0].keys() {
        if rows.iter().all(|r| r.contains_key(&metric)) {
            result.insert(metric, std::array::from_fn(|i| rows[i][&metric]));
        }
    }
    Some(result)
}

fn spread(columns: &Columns) -> Metrics<Spread<u64>> {
    columns
        .iter()
        .map(|(&k, v)| (k, Spread::new(v, k == Metric::ReclaimedBytes)))
        .collect()
}

fn changes(candidate: &Columns, baseline: &Columns) -> Metrics<Change> {
    candidate
        .iter()
        .filter_map(|(&k, v)| {
            Some((
                k,
                stats::change(v, baseline.get(&k)?, k == Metric::ReclaimedBytes),
            ))
        })
        .collect()
}

#[derive(Serialize)]
struct Summary {
    machine: u32,
    candidate: Candidate,
    condition: Condition,
    pairs: usize,
    failed_protected: usize,
    failed_controls: usize,
    protected: Option<Metrics<Spread<u64>>>,
    diagnostic_control: Option<Metrics<Spread<u64>>>,
    protection_overhead: Option<Metrics<Change>>,
}

#[derive(Serialize)]
struct Tradeoffs {
    condition: Condition,
    changes: Metrics<Change>,
    regressions: Vec<Metric>,
}

#[derive(Serialize)]
struct Comparison {
    candidate: Candidate,
    rival: Candidate,
    warm_blog_p95_save: Primary,
    tradeoffs: Vec<Tradeoffs>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    MissingEvidence,
    NoEligibleCandidate,
    Tie,
    ConflictingWinners,
    InconclusiveGain,
    Regression,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Verdict {
    Speed { candidate: Candidate },
    Feasibility { candidate: Candidate },
    NoWinner { reason: Reason },
}

#[derive(Serialize)]
struct MachineDecision {
    machine: u32,
    comparisons: Vec<Comparison>,
    verdict: Verdict,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    #[default]
    Full,
    ProvisionalMacosApfs,
}

impl Scope {
    fn is_full(&self) -> bool {
        *self == Self::Full
    }
}

#[derive(Serialize)]
pub struct Analysis {
    #[serde(skip_serializing_if = "Scope::is_full")]
    pub scope: Scope,
    pub verdict: Verdict,
    not_vetoed: BTreeSet<Candidate>,
    failure_count: usize,
    summaries: Vec<Summary>,
    decisions: Vec<MachineDecision>,
}

fn compare(data: &Protected, candidate: Candidate, rival: Candidate) -> Comparison {
    let primary = |c| &data[&(PRIMARY, c)][&Metric::SaveP95Ns];
    let warm_blog_p95_save = stats::primary(primary(candidate), primary(rival));
    let tradeoffs = Condition::all()
        .map(|condition| {
            let changes = changes(&data[&(condition, candidate)], &data[&(condition, rival)]);
            let regressions = changes
                .iter()
                .filter_map(|(&metric, change)| {
                    (metric.guarded(condition.cache_state) && change.over_ten_percent)
                        .then_some(metric)
                })
                .collect();
            Tradeoffs {
                condition,
                changes,
                regressions,
            }
        })
        .collect();
    Comparison {
        candidate,
        rival,
        warm_blog_p95_save,
        tradeoffs,
    }
}

fn decide(machine: u32, eligible: &BTreeSet<Candidate>, data: &Protected) -> MachineDecision {
    let mut comparisons = Vec::new();
    let mut winner = None;
    let mut tie = false;
    let mut regression = false;
    for &candidate in eligible {
        let rivals: Vec<_> = eligible
            .iter()
            .copied()
            .filter(|&r| r != candidate)
            .map(|r| compare(data, candidate, r))
            .collect();
        if rivals.iter().all(|c| c.warm_blog_p95_save.qualifies) {
            if rivals
                .iter()
                .any(|c| c.tradeoffs.iter().any(|t| !t.regressions.is_empty()))
            {
                regression = true;
            } else {
                winner = Some(candidate);
            }
        } else if rivals
            .iter()
            .all(|c| c.warm_blog_p95_save.median_reduction_ns >= 0)
            && rivals
                .iter()
                .any(|c| c.warm_blog_p95_save.median_reduction_ns == 0)
        {
            tie = true;
        }
        comparisons.extend(rivals);
    }
    let verdict = match winner {
        Some(candidate) => Verdict::Speed { candidate },
        None if regression => Verdict::NoWinner {
            reason: Reason::Regression,
        },
        None if tie => Verdict::NoWinner {
            reason: Reason::Tie,
        },
        None => Verdict::NoWinner {
            reason: Reason::InconclusiveGain,
        },
    };
    MachineDecision {
        machine,
        comparisons,
        verdict,
    }
}

fn screening(machines: &mut [Machine]) -> (BTreeSet<Candidate>, usize) {
    let mut eligible = BTreeSet::from(Candidate::ALL);
    let mut count = 0;
    machines.sort_by_key(|m| m.host.machine);
    for machine in machines {
        machine.safety.sort_by_key(|s| s.candidate);
        for s in &mut machine.safety {
            s.screen();
            count += s.failures.len();
            if s.failures.iter().any(Failure::vetoes) {
                eligible.remove(&s.candidate);
            }
        }
        machine.series.sort_by_key(|s| (s.condition, s.candidate));
        for series in &mut machine.series {
            series.pairs.sort_by_key(|pair| pair.seed);
            for p in &mut series.pairs {
                for observation in [&mut p.protected, &mut p.diagnostic_control] {
                    observation.enforce_limits();
                    count += observation.failures.len();
                    if observation.failures.iter().any(Failure::vetoes) {
                        eligible.remove(&series.candidate);
                    }
                }
            }
        }
    }
    (eligible, count)
}

#[cfg(test)]
pub fn analyze(evidence: &mut Evidence) -> Analysis {
    analyze_with_scope(evidence, Scope::Full)
}

pub fn analyze_with_scope(evidence: &mut Evidence, scope: Scope) -> Analysis {
    let (eligible, failure_count) = screening(&mut evidence.machines);
    let mut complete = evidence.build.release && !evidence.build.commands.is_empty();
    let require_hardware_power_loss = scope == Scope::Full;
    let mut platforms = BTreeSet::new();
    let mut machines = BTreeMap::new();
    let mut inputs = BTreeMap::new();
    let mut summaries = Vec::new();
    for machine in &evidence.machines {
        let id = machine.host.machine;
        platforms.insert(machine.host.platform);
        complete &= machine
            .safety
            .iter()
            .map(|s| s.candidate)
            .eq(Candidate::ALL)
            && machine.safety.iter().all(|s| {
                // The synthetic suite can disqualify a candidate on its own,
                // and satisfies provisional macOS/APFS selection (ADR 0029),
                // but full acceptance still requires hardware power-loss evidence.
                (s.complete
                    && s.failures.is_empty()
                    && (!require_hardware_power_loss
                        || s.trials
                            .as_ref()
                            .is_none_or(|t| t.hardware_power_loss_tested)))
                    || s.failures.iter().any(Failure::vetoes)
            });
        let expected = Condition::all().flat_map(|c| Candidate::ALL.map(|a| (c, a)));
        complete &= machine
            .series
            .iter()
            .map(|s| (s.condition, s.candidate))
            .eq(expected);
        let mut data = Protected::new();
        for s in &machine.series {
            complete &= s.pairs.iter().map(|p| p.seed).eq(1..=REPETITIONS);
            for pair in &s.pairs {
                let hash = inputs
                    .entry((s.condition.case, pair.seed))
                    .or_insert(pair.input_sha256);
                complete &= *hash == pair.input_sha256;
            }
            let protected = columns(s, |p| &p.protected);
            let control = columns(s, |p| &p.diagnostic_control);
            summaries.push(Summary {
                machine: id,
                condition: s.condition,
                candidate: s.candidate,
                pairs: s.pairs.len(),
                failed_protected: s
                    .pairs
                    .iter()
                    .filter(|p| !p.protected.failures.is_empty())
                    .count(),
                failed_controls: s
                    .pairs
                    .iter()
                    .filter(|p| !p.diagnostic_control.failures.is_empty())
                    .count(),
                protected: protected.as_ref().map(spread),
                diagnostic_control: control.as_ref().map(spread),
                protection_overhead: protected
                    .as_ref()
                    .zip(control.as_ref())
                    .map(|(p, c)| changes(p, c)),
            });
            if eligible.contains(&s.candidate) {
                if let Some(values) = protected {
                    // A null write counter is honest, but cannot clear a
                    // competitive device-write regression check.
                    complete &= control.is_some()
                        && (eligible.len() == 1 || values.contains_key(&Metric::DeviceWriteBytes));
                    data.insert((s.condition, s.candidate), values);
                } else {
                    complete = false;
                }
            }
        }
        complete &= machines.insert(id, data).is_none();
    }
    let required_platforms = match scope {
        Scope::Full => BTreeSet::from([Platform::LinuxExt4, Platform::MacosApfs]),
        Scope::ProvisionalMacosApfs => BTreeSet::from([Platform::MacosApfs]),
    };
    complete &= platforms == required_platforms;
    let mut decisions = Vec::new();
    let verdict = if eligible.is_empty() {
        Verdict::NoWinner {
            reason: Reason::NoEligibleCandidate,
        }
    } else if !complete {
        Verdict::NoWinner {
            reason: Reason::MissingEvidence,
        }
    } else if eligible.len() == 1 {
        Verdict::Feasibility {
            candidate: *eligible.first().unwrap(),
        }
    } else {
        decisions = machines
            .iter()
            .map(|(&id, data)| decide(id, &eligible, data))
            .collect();
        if let Some(abstention) = decisions
            .iter()
            .find(|m| matches!(m.verdict, Verdict::NoWinner { .. }))
        {
            abstention.verdict
        } else if decisions.iter().all(|m| m.verdict == decisions[0].verdict) {
            decisions[0].verdict
        } else {
            Verdict::NoWinner {
                reason: Reason::ConflictingWinners,
            }
        }
    };
    Analysis {
        scope,
        verdict,
        not_vetoed: eligible,
        failure_count,
        summaries,
        decisions,
    }
}
