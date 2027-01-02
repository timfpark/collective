//! All views are projections of one disjoint set of interface charges.
//! Never reconstruct ingress from the sender or sum overlapping wave totals.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use collective_host::{OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_HAS_OBJECT, OP_LIST_ROOTS};
use collective_sim::{HostId, NetworkTelemetrySnapshot, OperationWireTelemetry as Wire};
use collective_transport::{OperationId, TransportError};

use super::{Attempt, Ledger, MAX_ATTEMPTS, Origin, Outcome, Probe, Window};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::runner::{Experiment, RunError, run_single_seed, run_single_seed_inner};
use crate::scorecard::{SIMULATOR_VERSION, SeedRunResult};
use crate::stage2::{WireByteSplit, is_control_plane_op};
use crate::suite::{SuiteRunOptions, SuiteTier, load_suite_inputs};

const SCENARIO: &str = "stage2-edits-and-departures";
const CATEGORIES: [&str; 7] = [
    "user_read",
    "initial_placement",
    "incremental_edit",
    "maintenance_repair",
    "discovery_announcement",
    "inventory",
    "unattributed",
];

fn categories<T: Copy + Default>(totals: &BTreeMap<&str, T>, render: impl Fn(T) -> Json) -> Json {
    Json::Object(
        CATEGORIES
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    render(totals.get(name).copied().unwrap_or_default()),
                )
            })
            .collect(),
    )
}

impl Origin {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Read { .. } => "user_read",
            Self::Initial => "initial_placement",
            Self::Edit(_) => "incremental_edit",
            Self::Maintenance => "maintenance_repair",
            Self::Coordination => "coordination",
            Self::Unattributed => "unattributed",
        }
    }
}

impl Outcome {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::InFlight => "in_flight",
            Self::Ok => "ok",
            Self::Absent => "absent",
            Self::IntegrityMismatch => "integrity_mismatch",
            Self::Error(TransportError::NotFound) => "not_found",
            Self::Error(TransportError::Unreachable) => "unreachable",
            Self::Error(TransportError::TimedOut) => "timed_out",
            Self::Error(TransportError::Cancelled) => "cancelled",
            Self::Error(TransportError::Overloaded) => "overloaded",
            Self::Error(TransportError::Rejected) => "rejected",
            Self::Error(TransportError::MalformedResponse) => "malformed_response",
        }
    }
}

impl Attempt {
    fn category(&self) -> &'static str {
        if self.origin == Origin::Coordination {
            "maintenance_repair"
        } else if self.op == OP_LIST_ROOTS || self.op == OP_ANNOUNCE_ROOT {
            "discovery_announcement"
        } else if self.op == OP_HAS_OBJECT {
            "inventory"
        } else if self.op == OP_GET_OBJECT {
            self.origin.label()
        } else {
            "unattributed"
        }
    }

    pub(super) fn counts(attempts: &[Self]) -> Json {
        let mut outcomes = BTreeMap::<&str, u64>::new();
        let mut zero = 0;
        let mut retries = 0;
        let mut duplicates = 0;
        for call in attempts {
            *outcomes.entry(call.outcome.label()).or_default() += 1;
            if call
                .last
                .is_none_or(|s| s.caller_wire.tx_bytes == 0 && s.responder_wire.tx_bytes == 0)
            {
                zero += 1;
            }
            retries += u64::from(call.retry_of.is_some());
            duplicates += u64::from(call.duplicate_of.is_some());
        }
        let outcomes = outcomes
            .into_iter()
            .map(|(name, n)| (name.into(), Json::uint(n)))
            .collect();
        object([
            ("total", Json::uint(attempts.len() as u64)),
            ("zero_bytes", Json::uint(zero)),
            ("retry", Json::uint(retries)),
            ("duplicate", Json::uint(duplicates)),
            ("by_outcome", Json::Object(outcomes)),
        ])
    }

    fn json(&self, id: usize) -> Json {
        let (read, eligible, edit) = match self.origin {
            Origin::Read { seq, eligible } => (Json::uint(seq), Json::Bool(eligible), Json::Null),
            Origin::Edit(index) => (Json::Null, Json::Null, Json::uint(index as u64)),
            _ => (Json::Null, Json::Null, Json::Null),
        };
        Json::Array(vec![
            Json::uint(id as u64),
            Json::opt_uint(self.last.map(|s| s.call_id)),
            Json::uint(self.caller.as_u64()),
            Json::opt_uint(self.last.map(|s| s.responder.as_u64())),
            Json::string(self.op.as_str()),
            Json::string(self.origin.label()),
            Json::string(self.category()),
            Json::string(if is_control_plane_op(&self.op) {
                "control"
            } else {
                "payload"
            }),
            read,
            eligible,
            edit,
            Json::opt_uint(self.retry_of.map(|n| n as u64)),
            Json::opt_uint(self.duplicate_of.map(|n| n as u64)),
            Json::string(self.outcome.label()),
            Json::uint(self.start_ns),
            Json::opt_uint(self.end_ns),
        ])
    }
}

#[derive(Clone, Copy, Default)]
struct Cost {
    all: Wire,
    honest: Wire,
}

impl Cost {
    fn add(&mut self, bytes: Wire, honest: bool) {
        self.all = self.all.saturating_add(bytes);
        if honest {
            self.honest = self.honest.saturating_add(bytes);
        }
    }

    fn json(self) -> Json {
        object([
            ("sender_only_bytes", Json::uint(self.all.tx_bytes)),
            ("network_rx_bytes", Json::uint(self.all.rx_bytes)),
            ("honest_egress_bytes", Json::uint(self.honest.tx_bytes)),
            ("honest_ingress_bytes", Json::uint(self.honest.rx_bytes)),
            (
                "honest_interface_bytes",
                Json::uint(self.honest.total_wire_bytes()),
            ),
        ])
    }
}

type Operations = BTreeMap<OperationId, Wire>;

#[derive(Default)]
struct HostCost {
    operations: Operations,
    categories: BTreeMap<&'static str, Wire>,
}

impl HostCost {
    fn total(&self) -> Wire {
        self.categories
            .values()
            .copied()
            .fold(Wire::default(), Wire::saturating_add)
    }

    fn json(&self) -> Json {
        let bytes = |v: Wire| {
            object([
                ("tx_bytes", Json::uint(v.tx_bytes)),
                ("rx_bytes", Json::uint(v.rx_bytes)),
                ("interface_bytes", Json::uint(v.total_wire_bytes())),
            ])
        };
        object([
            ("total", bytes(self.total())),
            ("by_category", categories(&self.categories, bytes)),
        ])
    }
}

#[derive(Default)]
struct Summary {
    total: Cost,
    hosts: BTreeMap<HostId, HostCost>,
    categories: BTreeMap<&'static str, Cost>,
    causes: BTreeMap<&'static str, Cost>,
    outcomes: BTreeMap<&'static str, Cost>,
    operations: BTreeMap<OperationId, Cost>,
    control: Cost,
    payload: Cost,
    retry: Cost,
    duplicate: Cost,
    failed: Cost,
}

impl Summary {
    fn add(&mut self, host: HostId, honest: bool, attempt: &Attempt, bytes: Wire) {
        if bytes.total_wire_bytes() == 0 {
            return;
        }
        let local = self.hosts.entry(host).or_default();
        let op = local.operations.entry(attempt.op.clone()).or_default();
        *op = op.saturating_add(bytes);
        let category = local.categories.entry(attempt.category()).or_default();
        *category = category.saturating_add(bytes);
        self.total.add(bytes, honest);
        self.categories
            .entry(attempt.category())
            .or_default()
            .add(bytes, honest);
        self.causes
            .entry(attempt.origin.label())
            .or_default()
            .add(bytes, honest);
        self.operations
            .entry(attempt.op.clone())
            .or_default()
            .add(bytes, honest);
        self.outcomes
            .entry(attempt.outcome.label())
            .or_default()
            .add(bytes, honest);
        if is_control_plane_op(&attempt.op) {
            self.control.add(bytes, honest);
        } else {
            self.payload.add(bytes, honest);
        }
        if attempt.retry_of.is_some() {
            self.retry.add(bytes, honest);
        }
        if attempt.duplicate_of.is_some() {
            self.duplicate.add(bytes, honest);
        }
        if attempt.outcome.failed() {
            self.failed.add(bytes, honest);
        }
    }

    fn split(&self) -> WireByteSplit {
        WireByteSplit {
            control_tx_bytes: self.control.honest.tx_bytes,
            control_rx_bytes: self.control.honest.rx_bytes,
            payload_tx_bytes: self.payload.honest.tx_bytes,
            payload_rx_bytes: self.payload.honest.rx_bytes,
        }
    }

    fn cause_bytes(&self, cause: &str) -> u64 {
        self.causes
            .get(cause)
            .map_or(0, |cost| cost.honest.total_wire_bytes())
    }

    fn compact(&self) -> Json {
        let wire = self.total.honest;
        object([
            ("tx_bytes", Json::uint(wire.tx_bytes)),
            ("rx_bytes", Json::uint(wire.rx_bytes)),
            (
                "control_bytes",
                Json::uint(self.control.honest.total_wire_bytes()),
            ),
            (
                "retry_bytes",
                Json::uint(self.retry.honest.total_wire_bytes()),
            ),
            (
                "failed_bytes",
                Json::uint(self.failed.honest.total_wire_bytes()),
            ),
            (
                "by_cause_bytes",
                Json::Object(
                    self.causes
                        .iter()
                        .map(|(&cause, cost)| {
                            (cause.into(), Json::uint(cost.honest.total_wire_bytes()))
                        })
                        .collect(),
                ),
            ),
        ])
    }

    fn json(&self) -> Json {
        let groups = |map: &BTreeMap<&str, Cost>| {
            Json::Object(
                map.iter()
                    .map(|(&name, cost)| (name.into(), cost.json()))
                    .collect(),
            )
        };
        object([
            ("total", self.total.json()),
            ("by_category", categories(&self.categories, Cost::json)),
            ("by_cause", groups(&self.causes)),
            (
                "by_plane",
                object([
                    ("control", self.control.json()),
                    ("payload", self.payload.json()),
                ]),
            ),
            (
                "by_operation",
                Json::Object(
                    self.operations
                        .iter()
                        .map(|(op, cost)| (op.as_str().into(), cost.json()))
                        .collect(),
                ),
            ),
            ("by_outcome", groups(&self.outcomes)),
            ("retry", self.retry.json()),
            ("duplicate", self.duplicate.json()),
            ("failed", self.failed.json()),
        ])
    }
}

/// One isolated series of completed calls, including any retries. Unlike the
/// Stage 2 runner, the caller supplies the work boundary and all peers are honest.
#[derive(Debug, PartialEq)]
pub(crate) struct Batch {
    pub requests: u64,
    pub wire: Wire,
    pub failed: usize,
    pub retries: usize,
    pub not_found: usize,
    pub not_found_wire: Wire,
    pub details: Json,
    #[cfg(feature = "dpc-trial")]
    pub category_tx: Json,
}

/// Honest TX + RX. Initial publication and reads include their control
/// operations; retry and failure counters are subsets, not extra charges.
pub(crate) struct HostingTraffic {
    pub initial: u64,
    pub background: u64,
    pub reads: u64,
    pub details: Json,
}

impl Probe {
    pub(crate) fn hosting_traffic(
        &self,
        result: &SeedRunResult,
    ) -> Result<HostingTraffic, RunError> {
        let ledger = self.ledger();
        let report = Report::checked(&ledger, result)?;
        let initial = report.warmup.cause_bytes("initial_placement");
        let background = report.measurement.cause_bytes("maintenance_repair");
        let reads = report.measurement.cause_bytes("user_read");
        let edits = report.measurement.cause_bytes("incremental_edit");
        if initial + report.warmup.cause_bytes("maintenance_repair")
            != report.warmup.total.honest.total_wire_bytes()
            || background + reads + edits != report.measurement.total.honest.total_wire_bytes()
        {
            return Err(RunError::new(
                "unattributed or out-of-window hosting traffic",
            ));
        }
        Ok(HostingTraffic {
            initial,
            background,
            reads,
            details: object([
                ("attempt_counts", Attempt::counts(&ledger.attempts)),
                ("warmup", report.warmup.compact()),
                ("measurement", report.measurement.compact()),
            ]),
        })
    }

    pub(crate) fn finish_batch(
        &self,
        before: &NetworkTelemetrySnapshot,
        after: &NetworkTelemetrySnapshot,
    ) -> Result<Batch, RunError> {
        let mut ledger = std::mem::take(&mut *self.ledger());
        ledger.cut();
        if ledger.overflow || !ledger.meters.is_empty() {
            return Err(RunError::new("incomplete traffic batch"));
        }
        let mut summary = Summary::default();
        let mut calls = BTreeSet::new();
        let mut counts = BTreeMap::<HostId, u64>::new();
        for attempt in &ledger.attempts {
            *counts.entry(attempt.caller).or_default() += 1;
            if let Some(s) = attempt.last {
                if s.caller != attempt.caller || !calls.insert(s.call_id) {
                    return Err(RunError::new("inconsistent traffic batch call identity"));
                }
                summary.add(s.caller, true, attempt, s.caller_wire);
                summary.add(s.responder, true, attempt, s.responder_wire);
            }
        }
        for (&id, end) in &after.per_host {
            let start = before.host(id).cloned().unwrap_or_default();
            let billed = summary.hosts.entry(id).or_default().total();
            if start.tx_bytes + billed.tx_bytes != end.tx_bytes
                || start.rx_bytes + billed.rx_bytes != end.rx_bytes
                || start.requests_sent + counts.remove(&id).unwrap_or_default() != end.requests_sent
            {
                return Err(RunError::new(format!(
                    "unreconciled batch traffic for {id}"
                )));
            }
        }
        if !counts.is_empty()
            || before.total_tx_bytes() + summary.total.all.tx_bytes != after.total_tx_bytes()
            || before.total_rx_bytes() + summary.total.all.rx_bytes != after.total_rx_bytes()
        {
            return Err(RunError::new("unreconciled traffic batch"));
        }
        let attempts = &ledger.attempts;
        let missing = Outcome::Error(TransportError::NotFound);
        Ok(Batch {
            requests: attempts.len() as u64,
            wire: summary.total.all,
            failed: attempts.iter().filter(|a| a.outcome.failed()).count(),
            retries: attempts.iter().filter(|a| a.retry_of.is_some()).count(),
            not_found: attempts.iter().filter(|a| a.outcome == missing).count(),
            not_found_wire: summary
                .outcomes
                .get(missing.label())
                .copied()
                .unwrap_or_default()
                .all,
            #[cfg(feature = "dpc-trial")]
            category_tx: categories(&summary.categories, |cost| Json::uint(cost.all.tx_bytes)),
            details: object([
                ("attempts", Attempt::counts(attempts)),
                ("total", summary.total.json()),
                ("control", summary.control.json()),
                ("payload", summary.payload.json()),
                ("failed", summary.failed.json()),
                ("retry", summary.retry.json()),
            ]),
        })
    }
}

#[derive(Default)]
pub(super) struct Report {
    whole: Summary,
    warmup: Summary,
    measurement: Summary,
    repair: Summary,
    steady: Summary,
    waves: BTreeMap<usize, Operations>,
    edits: BTreeMap<usize, Operations>,
    reader: Wire,
}

impl Report {
    fn charge(
        &mut self,
        window: &Window,
        attempt: &Attempt,
        id: HostId,
        honest: bool,
        bytes: Wire,
    ) {
        self.whole.add(id, honest, attempt, bytes);
        if window.measured {
            self.measurement.add(id, honest, attempt, bytes);
            let subset = if window.waves.is_empty() {
                &mut self.steady
            } else {
                &mut self.repair
            };
            subset.add(id, honest, attempt, bytes);
        } else {
            self.warmup.add(id, honest, attempt, bytes);
        }
        if honest {
            let add = |ops: &mut Operations| {
                let value = ops.entry(attempt.op.clone()).or_default();
                *value = value.saturating_add(bytes);
            };
            for wave in &window.waves {
                add(self.waves.entry(*wave).or_default());
            }
            if let Some(edit) = window.edit
                && !matches!(attempt.origin, Origin::Read { .. })
            {
                add(self.edits.entry(edit).or_default());
            }
        }
    }

    pub(super) fn checked(ledger: &Ledger, result: &SeedRunResult) -> Result<Self, RunError> {
        if ledger.overflow {
            return Err(RunError::new(format!(
                "traffic experiment exceeded {MAX_ATTEMPTS} attempts"
            )));
        }
        let network = ledger
            .network
            .as_ref()
            .ok_or_else(|| RunError::new("missing network snapshot"))?;
        let honest = &result.stage2.per_host_window_wire;
        let mut report = Self::default();
        let mut ids = BTreeSet::new();
        let mut counts = BTreeMap::<HostId, u64>::new();
        for attempt in &ledger.attempts {
            *counts.entry(attempt.caller).or_default() += 1;
            if let Some(s) = attempt.last
                && (s.caller != attempt.caller || !ids.insert(s.call_id))
            {
                return Err(RunError::new("inconsistent traffic call identity"));
            }
        }
        for (window, charges) in &ledger.intervals {
            for charge in charges {
                let attempt = &ledger.attempts[charge.attempt];
                let route = attempt
                    .last
                    .expect("only prepared calls can accrue charges");
                if matches!(attempt.origin, Origin::Read { eligible: true, .. }) {
                    report.reader = report.reader.saturating_add(charge.caller);
                }
                for (id, bytes) in [
                    (route.caller, charge.caller),
                    (route.responder, charge.responder),
                ] {
                    report.charge(
                        window,
                        attempt,
                        id,
                        honest.contains_key(&id.as_u64()),
                        bytes,
                    );
                }
            }
        }
        for (&id, tel) in &network.per_host {
            let whole = report.whole.hosts.entry(id).or_default();
            let warmup = report.warmup.hosts.entry(id).or_default();
            let measured = report.measurement.hosts.entry(id).or_default();
            let total = whole.total();
            if whole.operations != tel.per_operation
                || total.tx_bytes != tel.tx_bytes
                || total.rx_bytes != tel.rx_bytes
                || total != warmup.total().saturating_add(measured.total())
                || counts.get(&id).copied().unwrap_or_default() != tel.requests_sent
                || honest
                    .get(&id.as_u64())
                    .is_some_and(|host| host.per_operation != measured.operations)
            {
                return Err(RunError::new(format!(
                    "traffic does not reconcile for {id}"
                )));
            }
        }
        report.check_windows(network, result)?;
        Ok(report)
    }

    fn check_windows(
        &self,
        network: &NetworkTelemetrySnapshot,
        result: &SeedRunResult,
    ) -> Result<(), RunError> {
        let stage = &result.stage2;
        let total = self.whole.total;
        if total.all.tx_bytes != network.total_tx_bytes()
            || total.all.rx_bytes != network.total_rx_bytes()
            || total.honest.tx_bytes != result.total_honest_tx_bytes
            || total.honest.rx_bytes != result.total_honest_rx_bytes
            || self.reader.total_wire_bytes() != result.opening_speed.total_honest_read_wire_bytes
            || self.whole.split() != stage.community_total_wire
            || self.measurement.split() != stage.community_window_wire
            || self.repair.split() != stage.repair_window_wire
            || self.steady.split() != stage.steady_state_window_wire
        {
            return Err(RunError::new(
                "community traffic does not reconcile with the scorecard",
            ));
        }
        for wave in &stage.departures {
            let bytes = self
                .waves
                .get(&wave.departure_index)
                .map(WireByteSplit::from_per_operation)
                .unwrap_or_default();
            if bytes != wave.repair_window_wire {
                return Err(RunError::new(format!(
                    "traffic mismatch in departure {}",
                    wave.departure_index
                )));
            }
        }
        for edit in &stage.edits {
            let bytes = self
                .edits
                .get(&edit.edit_index)
                .map(WireByteSplit::from_per_operation)
                .unwrap_or_default();
            if bytes != edit.window_wire || bytes.total_tx_bytes() != edit.bytes_sent_per_edit {
                return Err(RunError::new(format!(
                    "traffic mismatch in edit {}",
                    edit.edit_index
                )));
            }
        }
        Ok(())
    }

    pub(super) fn json(&self, ledger: &Ledger, result: &SeedRunResult) -> Json {
        let stage = &result.stage2;
        let hosts = self
            .whole
            .hosts
            .iter()
            .map(|(&id, cost)| {
                let honest = stage.per_host_window_wire.contains_key(&id.as_u64());
                object([
                    ("host", Json::uint(id.as_u64())),
                    ("honest", Json::Bool(honest)),
                    ("whole", cost.json()),
                    ("warmup", self.warmup.hosts[&id].json()),
                    ("measurement", self.measurement.hosts[&id].json()),
                ])
            })
            .collect();
        let attempts = ledger
            .attempts
            .iter()
            .enumerate()
            .map(|(id, a)| a.json(id))
            .collect();
        let intervals = ledger
            .intervals
            .iter()
            .map(|(window, charges)| {
                object([
                    ("warmup", Json::Bool(!window.measured)),
                    (
                        "repair_waves",
                        Json::Array(window.waves.iter().map(|&n| Json::uint(n as u64)).collect()),
                    ),
                    ("edit_window", Json::opt_uint(window.edit.map(|n| n as u64))),
                    (
                        "charges",
                        Json::Array(
                            charges
                                .iter()
                                .map(|c| {
                                    Json::Array(vec![
                                        Json::uint(c.attempt as u64),
                                        Json::uint(c.caller.tx_bytes),
                                        Json::uint(c.caller.rx_bytes),
                                        Json::uint(c.responder.tx_bytes),
                                        Json::uint(c.responder.rx_bytes),
                                    ])
                                })
                                .collect(),
                        ),
                    ),
                ])
            })
            .collect();
        object([
            ("whole", self.whole.json()),
            ("t_warm_ns", Json::uint(stage.storage_timeline.t_warm_ns)),
            ("t_end_ns", Json::uint(stage.storage_timeline.t_end_ns)),
            ("warmup", self.warmup.json()),
            ("measurement", self.measurement.json()),
            ("repair_window", self.repair.json()),
            ("steady_state", self.steady.json()),
            ("per_host", Json::Array(hosts)),
            (
                "eligible_reader_bytes",
                Json::uint(self.reader.total_wire_bytes()),
            ),
            (
                "bytes_sent_per_edit",
                Json::Array(
                    stage
                        .edits
                        .iter()
                        .map(|e| Json::uint(e.bytes_sent_per_edit))
                        .collect(),
                ),
            ),
            ("attempt_counts", Attempt::counts(&ledger.attempts)),
            ("attempts", Json::Array(attempts)),
            ("intervals", Json::Array(intervals)),
        ])
    }
}

pub(crate) fn execute(
    seeds: &[u64],
    output: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    let inputs = load_suite_inputs(
        SuiteTier::Smoke,
        &SuiteRunOptions {
            scenarios_dir: Path::new("scenarios/smoke"),
            profiles_dir: Path::new("scenarios/profiles"),
            scenario_filter: &[SCENARIO.to_owned()],
            seeds_override: Some(seeds),
            extra_seeds: None,
            seed_set_id_override: None,
            jobs: 1,
        },
        &["direct", "tor"],
    )?;
    let scenario = &inputs.scenarios[SCENARIO];
    let mut runs = Vec::new();
    println!("Stage 2 simulated traffic (bytes; categories count senders only)");
    println!(
        "profile seed period sent honest_tx honest_rx {}",
        CATEGORIES.join(" ")
    );
    for profile in &inputs.profiles {
        let name = &profile.config.name;
        for &seed in &inputs.seeds {
            let probe = Probe::default();
            let result = run_single_seed_inner(
                &scenario.manifest,
                &profile.config,
                seed,
                None,
                Some(Experiment::Traffic(&probe)),
                #[cfg(test)]
                false,
            )?;
            if !result.safety.all_passed()
                || result != run_single_seed(&scenario.manifest, &profile.config, seed)?
            {
                return Err(format!(
                    "{name} seed {seed}: unsafe run or traffic observer changed replay"
                )
                .into());
            }
            let ledger = probe.ledger();
            let report = Report::checked(&ledger, &result)
                .map_err(|err| format!("{name} seed {seed}: {err}"))?;
            for (period, summary) in [
                ("warmup", &report.warmup),
                ("measurement", &report.measurement),
            ] {
                let cost = summary.total;
                let sent = CATEGORIES.map(|key| {
                    summary
                        .categories
                        .get(key)
                        .map_or(0, |c| c.all.tx_bytes)
                        .to_string()
                });
                println!(
                    "{name} {seed} {period} {} {} {} {}",
                    cost.all.tx_bytes,
                    cost.honest.tx_bytes,
                    cost.honest.rx_bytes,
                    sent.join(" ")
                );
            }
            if output.is_some() {
                runs.push(object([
                    ("profile", Json::string(name)),
                    ("link_profile_sha256", Json::string(&profile.sha256)),
                    ("seed", Json::uint(seed)),
                    ("trace_fingerprint", Json::string(&result.trace_fingerprint)),
                    ("trace_events", Json::uint(result.trace_events)),
                    ("traffic", report.json(&ledger, &result)),
                ]));
            }
        }
    }
    if let Some(path) = output {
        let columns =
            |names: &[&str]| Json::Array(names.iter().map(|&s| Json::string(s)).collect());
        let report = object([
            ("kind", Json::string("traffic_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("scenario", Json::string(SCENARIO)),
            ("scenario_manifest_sha256", Json::string(&scenario.sha256)),
            ("max_attempts_per_run", Json::uint(MAX_ATTEMPTS as u64)),
            (
                "attempt_columns",
                columns(&[
                    "attempt_id",
                    "call_id",
                    "caller",
                    "responder",
                    "operation",
                    "cause",
                    "category",
                    "plane",
                    "read_id",
                    "eligible",
                    "edit_id",
                    "retry_of",
                    "duplicate_of",
                    "outcome",
                    "start_ns",
                    "end_ns",
                ]),
            ),
            (
                "charge_columns",
                columns(&[
                    "attempt_id",
                    "caller_tx",
                    "caller_rx",
                    "responder_tx",
                    "responder_rx",
                ]),
            ),
            ("runs", Json::Array(runs)),
        ]);
        fs::write(path, report.to_canonical_pretty()?)
            .map_err(|err| format!("failed to write '{}': {err}", path.display()))?;
    }
    Ok(())
}
