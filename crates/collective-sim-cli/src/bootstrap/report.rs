//! Replay-checked observations and paired cold starts, separate from the
//! scorecard. The acceptance gate keeps only summaries and hashes of raw runs.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use collective_host::contact::{Pool, SearchReport};
use collective_sim::Simulator;
use collective_transport::PeerId;

use super::audit::Event;
use super::reader::Outcome;
use super::scoring::{self, Arm};
use super::{
    BOOK, CASES, Case, Error, GOAL, LIMITS, Network, REQUEST_TIMEOUT, RETRIES, Run, STORAGE_BYTES,
    Sample, VISIT_TIMEOUT, run,
};
use crate::compare::StatisticalClassification;
use crate::config::{LoadedLinkProfile, sha256_hex};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::SuiteTier;

pub(super) fn conditions() -> Json {
    object([
        ("book", Json::string(BOOK)),
        (
            "provider_query",
            Json::string("has_first_missing_then_get_path"),
        ),
        ("storage_budget_bytes", Json::uint(STORAGE_BYTES)),
        ("visit_timeout_ns", Json::uint(VISIT_TIMEOUT.as_nanos())),
        ("request_timeout_ns", Json::uint(REQUEST_TIMEOUT.as_nanos())),
        ("max_retries_per_peer", Json::uint(RETRIES.into())),
        ("neighbor_goal", Json::uint(GOAL as u64)),
        ("search_timeout_ns", Json::uint(LIMITS.timeout.as_nanos())),
        (
            "attempt_charge_bytes",
            Json::uint(LIMITS.attempt_bytes as u64),
        ),
        (
            "max_control_bytes",
            Json::uint(LIMITS.max_control_bytes as u64),
        ),
        ("max_attempts", Json::uint(LIMITS.max_attempts as u64)),
        ("max_contacts", Json::uint(LIMITS.max_contacts as u64)),
        (
            "max_contact_bytes",
            Json::uint(LIMITS.bounds.max_contact_bytes as u64),
        ),
        (
            "contact_lifetime_ns",
            Json::uint(LIMITS.bounds.lifetime.as_nanos()),
        ),
        (
            "max_referrals",
            Json::uint(LIMITS.bounds.max_referrals as u64),
        ),
        ("max_per_source", Json::uint(LIMITS.max_per_source as u64)),
        ("max_pending", Json::uint(LIMITS.max_pending as u64)),
        ("max_concurrent", Json::uint(LIMITS.max_concurrent as u64)),
        ("hints_only_depth", Json::uint(0)),
        ("exchange_depth", Json::uint(LIMITS.max_depth as u64)),
    ])
}

pub(super) fn workload() -> Json {
    object([
        ("name", Json::string("adr-0020-b2-publisher-loss")),
        (
            "cases",
            Json::Array(CASES.iter().map(|(name, _)| Json::string(*name)).collect()),
        ),
        (
            "driver_sha256",
            Json::string(sha256_hex(include_bytes!("mod.rs"))),
        ),
        (
            "fixture_sha256",
            Json::string(sha256_hex(include_bytes!("../fixture.rs"))),
        ),
        (
            "reader_sha256",
            Json::string(sha256_hex(include_bytes!("reader.rs"))),
        ),
        (
            "sessions_sha256",
            Json::string(sha256_hex(include_bytes!("session.rs"))),
        ),
        (
            "audit_sha256",
            Json::string(sha256_hex(include_bytes!("audit.rs"))),
        ),
        (
            "scoring_sha256",
            Json::string(sha256_hex(include_bytes!("scoring.rs"))),
        ),
    ])
}

fn id(peer: &PeerId) -> Json {
    Json::string(peer.to_string())
}

fn search(report: &SearchReport) -> Json {
    let sources = report.by_source.iter().map(|(&source, usage)| {
        object([
            ("source", Json::uint(source)),
            ("contacts", Json::uint(usage.contacts as u64)),
            ("accepted", Json::uint(usage.accepted as u64)),
            ("attempts", Json::uint(usage.attempts as u64)),
            ("charged_bytes", Json::uint(usage.control_bytes as u64)),
        ])
    });
    let neighbors = report.neighbors.iter().map(|n| {
        object([
            ("peer", id(&n.peer)),
            ("source", Json::uint(n.source)),
            ("verified_at_ns", Json::uint(n.verified_at.as_nanos())),
        ])
    });
    object([
        ("sources", Json::Array(sources.collect())),
        ("neighbors", Json::Array(neighbors.collect())),
        ("elapsed_ns", Json::uint(report.elapsed.as_nanos())),
        ("attempts", Json::uint(report.attempts as u64)),
        ("retries", Json::uint(report.retries as u64)),
        ("denied", Json::uint(report.denied as u64)),
        ("timeouts", Json::uint(report.timeouts as u64)),
        ("contacts", Json::uint(report.contacts as u64)),
        ("charged_bytes", Json::uint(report.control_bytes as u64)),
        ("deepest_attempt", Json::uint(report.deepest_attempt as u64)),
        ("deadline_reached", Json::Bool(report.deadline_reached)),
    ])
}

fn event(e: &Event) -> Json {
    object([
        ("at_ns", Json::uint(e.at.as_nanos())),
        ("end_ns", Json::uint(e.end.as_nanos())),
        ("peer", id(&e.peer)),
        ("op", Json::string(e.op.as_str())),
        ("route", Json::string(e.route.to_string())),
        (
            "selected_path",
            e.selected
                .map_or(Json::Null, |p| Json::string(p.to_string())),
        ),
        ("request_bytes", Json::uint(e.tx)),
        ("reply_bytes", Json::uint(e.rx)),
        ("result", Json::string(e.result)),
        (
            "cid",
            e.cid
                .as_ref()
                .map_or(Json::Null, |c| Json::string(c.to_text())),
        ),
        (
            "referrals",
            Json::Array(e.referrals.iter().map(id).collect()),
        ),
    ])
}

impl Sample {
    fn to_json(&self) -> Json {
        let r = &self.read;
        let t = &self.traffic;
        let latency = |time: Option<collective_runtime::InstantNs>| {
            Json::opt_uint(time.map(|at| at.saturating_duration_since(self.visit.at).as_nanos()))
        };
        let path = r.checked.iter().map(|(c, _)| Json::string(c.to_text()));
        let digest = match &r.outcome {
            Outcome::Verified(bytes) => Json::string(sha256_hex(bytes)),
            _ => Json::Null,
        };
        let hints = self.visit.hints.iter().flat_map(|(source, hints)| {
            hints.iter().map(|h| {
                object([
                    ("source", Json::uint(*source)),
                    ("peer", id(&h.peer)),
                    ("route", Json::string(h.endpoint.kind().to_string())),
                ])
            })
        });
        object([
            ("visit", Json::string(self.visit.phase.name())),
            ("start_ns", Json::uint(self.visit.at.as_nanos())),
            ("page", Json::uint(self.visit.page)),
            ("supplied", Json::Array(hints.collect())),
            ("outcome", Json::string(r.label())),
            ("elapsed_ns", Json::uint(self.elapsed_ns)),
            ("eligible_neighbor_ns", latency(self.reached())),
            (
                "verified_root_ns",
                latency(r.checked.first().map(|(_, at)| *at)),
            ),
            ("verified_page_ns", Json::opt_uint(self.page_ns())),
            ("verified_path", Json::Array(path.collect())),
            ("page_sha256", digest),
            ("local_hits", Json::uint(r.telemetry.local_hits)),
            (
                "corrupt_rejections",
                Json::uint(r.telemetry.corrupt_rejections),
            ),
            ("search", r.search.as_ref().map_or(Json::Null, search)),
            ("sources", self.sources()),
            ("peers_tried", Json::uint(self.peers_tried())),
            ("wire_bytes", Json::uint(t.wire_bytes)),
            ("control_bytes", Json::uint(t.control_bytes)),
            ("control_messages", Json::uint(t.control_messages)),
            ("events", Json::Array(t.events.iter().map(event).collect())),
        ])
    }
}

impl Run {
    fn to_json(&self) -> Json {
        object([
            ("trace_fingerprint", Json::string(self.trace.to_hex())),
            (
                "visits",
                Json::Array(self.samples.iter().map(Sample::to_json).collect()),
            ),
        ])
    }
}

fn pair(
    name: &str,
    label: &str,
    seed: u64,
    network: &Network,
    case: Case,
) -> Result<(Run, Run), Error> {
    let checked = |depth| -> Result<Run, Error> {
        let context = format!("{name} / {label} / seed {seed} / depth {depth}");
        let trial = || {
            run(Simulator::with_seed(seed), network, case, depth)
                .map_err(|e| format!("{context}: {e}"))
        };
        let first = trial()?;
        if first != trial()? {
            return Err(format!("{context}: bootstrap replay mismatch").into());
        }
        Ok(first)
    };
    let control = checked(0)?;
    let exchange = checked(LIMITS.max_depth)?;
    if control.root != exchange.root
        || control
            .samples
            .iter()
            .map(|s| &s.visit)
            .ne(exchange.samples.iter().map(|s| &s.visit))
    {
        return Err("unpaired bootstrap inputs".into());
    }
    Ok((control, exchange))
}

pub(super) struct Report {
    pub raw: String,
    pub snapshot: Json,
    pub classes: BTreeMap<&'static str, StatisticalClassification>,
    pub summary: String,
}

pub(super) fn measure(
    tier: SuiteTier,
    seed_set_id: &str,
    seeds: &[u64],
    revision: Option<&str>,
) -> Result<Report, Error> {
    let mut profiles = BTreeMap::new();
    let mut snapshots = BTreeMap::new();
    let mut classes = BTreeMap::new();
    let mut summary =
        format!("Bootstrap {seed_set_id} (simulated, replay checked; not a scorecard)\n");
    let mut visits = String::new();
    for (name, cohort, pool) in [
        ("direct", "broadband", Pool::Public),
        ("tor", "broadband", Pool::TorOnly),
        ("dual", "tor", Pool::Private(7)),
    ] {
        let path = Path::new("scenarios/profiles").join(format!("{name}.json"));
        let profile = LoadedLinkProfile::from_path(&path)?;
        if profile.config.name != name {
            return Err(format!("expected {name} profile in '{}'", path.display()).into());
        }
        let network = Network::new(&profile, pool, cohort)?;
        let mut cases = BTreeMap::new();
        let mut hints = Arm::new(seeds.len());
        let mut bounded = Arm::new(seeds.len());
        for &(label, case) in CASES {
            if case == Case::Denied && !matches!(pool, Pool::Private(_)) {
                continue;
            }
            let mut pairs = Vec::new();
            for (index, &seed) in seeds.iter().enumerate() {
                let (control, exchange) = pair(name, label, seed, &network, case)?;
                for (a, b) in control.samples.iter().zip(&exchange.samples) {
                    hints.record(label, index, a);
                    bounded.record(label, index, b);
                    if tier == SuiteTier::Smoke {
                        writeln!(
                            visits,
                            "{name} {label} {seed} {} {} {} {} {}",
                            a.visit.phase.name(),
                            a.read.label(),
                            a.traffic.wire_bytes,
                            b.read.label(),
                            b.traffic.wire_bytes
                        )?;
                    }
                }
                pairs.push(object([
                    ("seed", Json::uint(seed)),
                    ("root_cid", Json::string(control.root.to_text())),
                    ("hints_only", control.to_json()),
                    ("bounded_exchange", exchange.to_json()),
                ]));
            }
            cases.insert(label.to_owned(), Json::Array(pairs));
        }
        let (cold_start, class) = scoring::compare(name, &hints, &bounded, &mut summary)?;
        classes.insert(name, class);
        let mut entry = BTreeMap::from([
            (
                "link_profile_sha256".to_owned(),
                Json::string(profile.sha256),
            ),
            ("cohort".to_owned(), Json::string(cohort)),
            (
                "private".to_owned(),
                Json::Bool(matches!(pool, Pool::Private(_))),
            ),
            ("cold_start".to_owned(), cold_start),
        ]);
        snapshots.insert(name.to_owned(), Json::Object(entry.clone()));
        entry.insert("cases".into(), Json::Object(cases));
        entry.insert(
            "across_seeds".into(),
            object([
                ("hints_only", hints.across_seeds()),
                ("bounded_exchange", bounded.across_seeds()),
            ]),
        );
        profiles.insert(name.to_owned(), Json::Object(entry));
    }
    if !visits.is_empty() {
        writeln!(
            summary,
            "\nprofile case seed visit hints_only bytes bounded_exchange bytes"
        )?;
        summary.push_str(&visits);
    }
    let seeds = Json::Array(seeds.iter().copied().map(Json::uint).collect());
    let raw = object([
        ("schema_version", Json::uint(1)),
        ("kind", Json::string("bootstrap_experiment")),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
        ("git_commit", revision.map_or(Json::Null, Json::string)),
        ("suite", Json::string(tier.suite_name())),
        ("seed_set_id", Json::string(seed_set_id)),
        ("seeds", seeds.clone()),
        ("workload", workload()),
        ("conditions", conditions()),
        ("analysis", scoring::analysis()),
        ("duplicate_seed_trace_check", Json::Bool(true)),
        ("profiles", Json::Object(profiles)),
    ])
    .to_canonical_pretty()?;
    let snapshot = object([
        ("seed_set_id", Json::string(seed_set_id)),
        ("seeds", seeds),
        ("source_sha256", Json::string(sha256_hex(raw.as_bytes()))),
        ("profiles", Json::Object(snapshots)),
    ]);
    Ok(Report {
        raw,
        snapshot,
        classes,
        summary,
    })
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let tier = SuiteTier::Smoke;
    let report = measure(tier, tier.default_seed_set_id(), seeds, None)?;
    if let Some(path) = output {
        fs::write(path, &report.raw)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    print!("{}", report.summary);
    Ok(())
}
