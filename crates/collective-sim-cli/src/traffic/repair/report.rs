//! One experiment, one set of charges. The class partition is additive;
//! tags are overlapping views of those same pulls, never another bill.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use super::score::{Assessment, Opportunity, Score};
use super::*;
use crate::experiment::{locked_dag_inputs, object};
use crate::json::JsonValue as Json;
use crate::runner::{Experiment, run_single_seed, run_single_seed_inner};
use crate::scorecard::SIMULATOR_VERSION;
use crate::stage2::{replicas, storage};
use crate::suite::SuiteTier;

const SCENARIO: &str = "stage2-edits-and-departures";

fn count(n: usize) -> Json {
    Json::uint(n as u64)
}

fn wire(split: WireByteSplit) -> Json {
    object([
        ("control_bytes", Json::uint(split.control_total_bytes())),
        ("payload_bytes", Json::uint(split.payload_total_bytes())),
        ("control_tx_bytes", Json::uint(split.control_tx_bytes)),
        ("payload_tx_bytes", Json::uint(split.payload_tx_bytes)),
    ])
}

#[derive(Default)]
struct Group {
    objects: BTreeSet<Cid>,
    pulls: usize,
    transfers: usize,
    wasted_calls: usize,
    cost: Bill,
    wasted: Bill,
    surplus: u128,
}

impl Group {
    fn add(&mut self, p: &Pull, row: &Assessment) {
        self.objects.insert(p.cid.clone());
        self.pulls += 1;
        self.transfers += p.transfers.len();
        self.wasted_calls += row.wasted_calls;
        self.cost.add(row.cost);
        self.wasted.add(row.wasted);
        self.surplus += row.surplus.iter().sum::<u128>();
    }

    fn json(&self) -> Json {
        object([
            ("objects", count(self.objects.len())),
            ("pulls", count(self.pulls)),
            ("transfers", count(self.transfers)),
            ("wire", wire(self.cost.whole())),
            ("wasted_calls", count(self.wasted_calls)),
            ("wasted_wire", wire(self.wasted.whole())),
            ("surplus_byte_ns", Json::uint128(self.surplus)),
            (
                "surplus_byte_hours",
                Json::float(replicas::hours(self.surplus)),
            ),
        ])
    }
}

impl Opportunity {
    fn json(&self, slot: usize) -> Json {
        object([
            ("object", count(slot)),
            ("trigger", Json::string(self.trigger)),
            ("start_ns", Json::uint(self.start.0)),
            ("deadline_ns", Json::opt_uint(self.deadline)),
            ("missing_copies", count(self.missing)),
            ("in_flight_at_start", count(self.in_flight)),
            ("first_possible_ns", Json::opt_uint(self.possible_ns)),
            ("first_decision_ns", Json::opt_uint(self.first_start_ns)),
            ("delay_ns", Json::opt_uint(self.delay_ns())),
            ("first_flush_ns", Json::opt_uint(self.first_flush_ns)),
            ("restored_ns", Json::opt_uint(self.restored.map(|t| t.0))),
            ("status", Json::string(self.status())),
            (
                "missed_before_start",
                Json::Bool(
                    self.missed()
                        && self.in_flight == 0
                        && self
                            .deadline
                            .is_some_and(|d| self.first_start_ns.is_none_or(|t| t > d)),
                ),
            ),
        ])
    }
}

fn outcome(p: &Pull, row: &Assessment) -> &'static str {
    if row.flush.is_some() {
        "flushed"
    } else if row.cancelled_ns.is_some() {
        "cancelled"
    } else if p.intent == Intent::InspectLinksOnly && p.verified.is_some() {
        "inspected"
    } else {
        match p.stopped.map(|s| s.1) {
            Some(Signal::AlreadyDurable) => "already_durable",
            Some(Signal::BudgetExhausted) => "budget_exhausted",
            Some(Signal::Unavailable) => "unavailable",
            _ => "unresolved_at_cutoff",
        }
    }
}

fn pull_json(
    p: &Pull,
    row: &Assessment,
    gap: Option<&Opportunity>,
    slots: &BTreeMap<&Cid, usize>,
    ledger: &Ledger,
) -> Json {
    let intent = match p.intent {
        Intent::InspectLinksOnly => "inspect_links",
        Intent::RepairCorruptInPlace => "repair_in_place",
        Intent::StoreUnderReplicated => "store_under_replicated",
        Intent::StoreVolunteered => "store_volunteered",
    };
    let calls = |calls: &[Call]| {
        Json::Array(
            calls
                .iter()
                .map(|c| {
                    let a = &ledger.attempts[c.id];
                    Json::Array(vec![
                        count(c.id),
                        Json::uint(c.peer.as_u64()),
                        Json::uint(a.start_ns),
                        Json::opt_uint(a.end_ns),
                        Json::string(a.outcome.label()),
                        Json::string(a.origin.label()),
                    ])
                })
                .collect(),
        )
    };
    let observation = p.observed.as_ref().map_or(Json::Null, |o| {
        object([
            ("start_ns", Json::uint(o.start_ns)),
            ("observed_ns", Json::uint(o.at_ns)),
            ("present", count(o.present)),
            ("complete", count(o.complete)),
            ("probes", calls(&o.probes)),
        ])
    });
    let later = row.returns.iter().map(|(id, at)| {
        object([
            ("host", Json::uint(id.as_u64())),
            ("at_ns", Json::uint(*at)),
        ])
    });
    object([
        ("host", Json::uint(p.host.as_u64())),
        ("object", count(slots[&p.cid])),
        ("root", count(slots[&p.root])),
        ("observation", observation),
        ("decision_ns", Json::uint(p.decision.0)),
        ("intent", Json::string(intent)),
        ("transfers", calls(&p.transfers)),
        ("verified_ns", Json::opt_uint(p.verified.map(|t| t.0))),
        ("staged_ns", Json::opt_uint(p.staged.map(|t| t.0))),
        ("flushed_ns", Json::opt_uint(row.flush.map(|t| t.0))),
        ("cancelled_ns", Json::opt_uint(row.cancelled_ns)),
        ("outcome", Json::string(outcome(p, row))),
        ("corrupt_replies", count(row.corrupt)),
        ("unresolved", Json::Bool(row.unresolved)),
        (
            "opportunity",
            Json::opt_uint(row.opportunity.map(|n| n as u64)),
        ),
        ("deadline_ns", Json::opt_uint(gap.and_then(|g| g.deadline))),
        (
            "at_decision",
            object([
                ("durable", count(row.copies)),
                ("independent_domains", count(row.independent)),
                ("accessible", count(row.accessible)),
                ("sleeping", count(row.sleeping)),
                (
                    "unseen_holders",
                    Json::Object(
                        row.unseen
                            .iter()
                            .map(|(&reason, &n)| (reason.to_owned(), count(n)))
                            .collect(),
                    ),
                ),
            ]),
        ),
        ("later_returns", Json::Array(later.collect())),
        ("class", Json::string(row.class)),
        ("overlap", Json::Bool(row.overlap)),
        (
            "overlap_with",
            Json::opt_uint(row.overlap_with.map(|n| n as u64)),
        ),
        ("excess_completion", Json::Bool(row.excess)),
        ("fills_accessible_slot", Json::Bool(row.adds_availability)),
        ("pinned", Json::Bool(row.pinned)),
        ("last_path_risk", Json::Bool(row.last_path)),
        ("redundant_transfer", Json::Bool(row.redundant)),
        ("wire", wire(row.cost.whole())),
        ("wasted_calls", count(row.wasted_calls)),
        ("wasted_wire", wire(row.wasted.whole())),
        ("surplus_byte_ns", Json::uint128(row.surplus.iter().sum())),
    ])
}

impl Score {
    fn report(&self, ledger: &Ledger, work: &Work, replicas: &replicas::Report) -> Json {
        let slots: BTreeMap<_, _> = replicas
            .sizes
            .keys()
            .enumerate()
            .map(|(i, c)| (c, i))
            .collect();
        let mut classes = BTreeMap::<_, Group>::new();
        let mut causes = BTreeMap::<_, Group>::new();
        let mut tags = BTreeMap::<_, Group>::new();
        let mut all = Group::default();
        let mut decisions = Vec::new();
        for (p, row) in work.pulls.iter().zip(&self.rows) {
            let gap = row.opportunity.map(|n| &self.opportunities[n]);
            all.add(p, row);
            classes.entry(row.class).or_default().add(p, row);
            let cause = p
                .transfers
                .first()
                .map_or("no_transfer", |c| ledger.attempts[c.id].origin.label());
            causes.entry(cause).or_default().add(p, row);
            for (name, applies) in [
                ("overlap", row.overlap),
                ("extra_launch", row.overlap_with.is_some()),
                ("excess_completion", row.excess),
                ("redundant_transfer", row.redundant),
                ("last_path_risk", row.last_path),
                ("pinned", row.pinned),
                ("later_return", !row.returns.is_empty()),
                ("corrupt_reply", row.corrupt > 0),
                ("cancelled", row.cancelled_ns.is_some()),
                ("delayed", gap.is_some_and(|g| g.status() == "delayed")),
                ("missed", gap.is_some_and(Opportunity::missed)),
                ("no_source", gap.is_some_and(|g| g.no_source)),
                (
                    "after_deadline",
                    gap.and_then(|g| g.deadline)
                        .is_some_and(|d| p.decision.0 > d),
                ),
                ("unresolved", row.unresolved),
            ] {
                let group = tags.entry(name).or_default();
                if applies {
                    group.add(p, row);
                }
            }
            decisions.push(pull_json(p, row, gap, &slots, ledger));
        }
        let groups = |groups: BTreeMap<&str, Group>| {
            Json::Object(
                groups
                    .into_iter()
                    .map(|(s, g)| (s.to_owned(), g.json()))
                    .collect(),
            )
        };
        let mut counts = BTreeMap::<_, usize>::new();
        let gaps = self
            .opportunities
            .iter()
            .map(|g| {
                *counts.entry(g.status()).or_default() += 1;
                g.json(slots[&g.cid])
            })
            .collect();
        let window = |w: usize, select: fn(Bill) -> WireByteSplit| {
            let e = &self.exposure[w];
            let pulls = select(work.attributed);
            let other = select(work.other);
            object([
                ("wire", wire(pulls.saturating_add(other))),
                ("pull_wire", wire(pulls)),
                ("other_wire", wire(other)),
                ("wasted_wire", wire(select(all.wasted))),
                ("durable_byte_ns", Json::uint128(e.durable)),
                ("active_object_byte_ns", Json::uint128(e.objects)),
                ("deficit_byte_ns", Json::uint128(e.deficit)),
                ("surplus_byte_ns", Json::uint128(e.surplus)),
                (
                    "surplus_byte_hours",
                    Json::float(replicas::hours(e.surplus)),
                ),
                ("other_surplus_byte_ns", Json::uint128(e.other_surplus)),
            ])
        };
        object([
            ("warmup", window(0, |b| b.warmup)),
            ("measurement", window(1, |b| b.measurement)),
            ("all_pulls", all.json()),
            ("by_class", groups(classes)),
            ("by_first_transfer_cause", groups(causes)),
            ("overlapping_tags", groups(tags)),
            (
                "opportunity_counts",
                Json::Object(
                    counts
                        .into_iter()
                        .map(|(s, n)| (s.to_owned(), count(n)))
                        .collect(),
                ),
            ),
            ("opportunities", Json::Array(gaps)),
            (
                "object_raw_bytes",
                Json::Array(replicas.sizes.values().copied().map(Json::uint).collect()),
            ),
            ("pulls", Json::Array(decisions)),
        ])
    }
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>) -> Result<(), RunError> {
    let inputs = locked_dag_inputs(SuiteTier::Smoke, &[SCENARIO.to_owned()], Some(seeds), 1)?;
    let scenario = &inputs.scenarios[SCENARIO];
    let manifest = &scenario.manifest;
    let mut runs = Vec::new();
    for profile in &inputs.profiles {
        for &seed in &inputs.seeds {
            let id = format!("{SCENARIO}/{}/{seed}", profile.config.name);
            let probe = Probe::for_repairs();
            let mut replicas = replicas::Report::default();
            let mut storage = storage::Report::default();
            let result = run_single_seed_inner(
                manifest,
                &profile.config,
                seed,
                None,
                Some(Experiment::Repairs {
                    traffic: &probe,
                    replicas: &mut replicas,
                    storage: &mut storage,
                }),
                #[cfg(test)]
                false,
            )?;
            if !result.safety.all_passed()
                || result != run_single_seed(manifest, &profile.config, seed)?
            {
                return Err(RunError::new(format!(
                    "{id}: unsafe run or repair observation changed replay"
                )));
            }
            let ledger = probe.ledger();
            let work = Work::checked(&ledger, &result)?;
            let score = Score::checked(&result, &ledger, &work, &replicas, &storage)?;
            let apparent = score
                .rows
                .iter()
                .filter(|r| r.class == "apparent_deficit")
                .count();
            let missed = score.opportunities.iter().filter(|g| g.missed()).count();
            let mut wasted = Bill::default();
            for row in &score.rows {
                wasted.add(row.wasted);
            }
            println!(
                "{id}: {} pulls, {apparent} apparent deficits, {missed} missed opportunities; \
                 {} payload + {} control bytes, {} wasted bytes; {:.3} measured surplus byte-hours",
                work.pulls.len(),
                work.attributed.whole().payload_total_bytes(),
                work.attributed.whole().control_total_bytes(),
                wasted.whole().total_wire_bytes(),
                replicas::hours(score.exposure[1].surplus)
            );
            if output.is_some() {
                runs.push(object([
                    ("profile", Json::string(&profile.config.name)),
                    ("link_profile_sha256", Json::string(&profile.sha256)),
                    ("seed", Json::uint(seed)),
                    ("trace_fingerprint", Json::string(&result.trace_fingerprint)),
                    ("trace_events", Json::uint(result.trace_events)),
                    ("repair", score.report(&ledger, &work, &replicas)),
                ]));
            }
        }
    }
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("repair_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("scenario", Json::string(SCENARIO)),
            ("scenario_manifest_sha256", Json::string(&scenario.sha256)),
            ("configured_k", count(manifest.effective_k_target())),
            ("t_warm_ns", Json::uint(manifest.windows.t_warm_ns())),
            ("t_end_ns", Json::uint(manifest.windows.t_end_ns())),
            ("observation_parity", Json::Bool(true)),
            (
                "call_columns",
                Json::Array(
                    [
                        "attempt_id",
                        "peer",
                        "start_ns",
                        "end_ns",
                        "outcome",
                        "cause",
                    ]
                    .into_iter()
                    .map(Json::string)
                    .collect(),
                ),
            ),
            ("runs", Json::Array(runs)),
        ]);
        let json = report
            .to_canonical_pretty()
            .map_err(|e| RunError::new(e.to_string()))?;
        fs::write(path, json)
            .map_err(|e| RunError::new(format!("failed to write '{}': {e}", path.display())))?;
    }
    Ok(())
}
