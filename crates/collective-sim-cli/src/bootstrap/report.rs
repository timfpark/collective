//! Raw paired observations for B3, not a scorecard or an adoption decision.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use collective_host::contact::{Pool, SearchReport};
use collective_sim::Simulator;
use collective_transport::PeerId;

use super::audit::Event;
use super::reader::Outcome;
use super::{
    BOOK, CASES, Case, Error, GOAL, LIMITS, Network, REQUEST_TIMEOUT, RETRIES, Run, STORAGE_BYTES,
    Sample, VISIT_TIMEOUT, run,
};
use crate::config::{LoadedLinkProfile, sha256_hex};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::SIMULATOR_VERSION;

fn conditions() -> Json {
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
        ("exchange_depth", Json::uint(LIMITS.max_depth as u64)),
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
        let peers: BTreeSet<_> = t.events.iter().map(|e| &e.peer).collect();
        let reached = r
            .search
            .as_ref()
            .and_then(|s| s.neighbors.iter().map(|n| n.verified_at).min());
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
            ("eligible_neighbor_ns", latency(reached)),
            (
                "verified_root_ns",
                latency(r.checked.first().map(|(_, at)| *at)),
            ),
            (
                "verified_page_ns",
                latency(r.checked.get(2).map(|(_, at)| *at)),
            ),
            ("verified_path", Json::Array(path.collect())),
            ("page_sha256", digest),
            ("local_hits", Json::uint(r.telemetry.local_hits)),
            (
                "corrupt_rejections",
                Json::uint(r.telemetry.corrupt_rejections),
            ),
            ("search", r.search.as_ref().map_or(Json::Null, search)),
            ("peers_tried", Json::uint(peers.len() as u64)),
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

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let mut profiles = BTreeMap::new();
    let mut summary = String::from(
        "Bootstrap (simulated, replay checked; not a scorecard)\n\
         profile case seed visit hints_only bytes bounded_exchange bytes\n",
    );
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
        for &(label, case) in CASES {
            if case == Case::Denied && !matches!(pool, Pool::Private(_)) {
                continue;
            }
            let mut pairs = Vec::new();
            for &seed in seeds {
                let checked = |depth| -> Result<Run, Error> {
                    let context = format!("{name} / {label} / seed {seed} / depth {depth}");
                    let trial = || {
                        run(Simulator::with_seed(seed), &network, case, depth)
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
                for (a, b) in control.samples.iter().zip(&exchange.samples) {
                    writeln!(
                        summary,
                        "{name} {label} {seed} {} {} {} {} {}",
                        a.visit.phase.name(),
                        a.read.label(),
                        a.traffic.wire_bytes,
                        b.read.label(),
                        b.traffic.wire_bytes
                    )?;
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
        profiles.insert(
            name.to_owned(),
            object([
                ("link_profile_sha256", Json::string(profile.sha256)),
                ("cohort", Json::string(cohort)),
                ("private", Json::Bool(matches!(pool, Pool::Private(_)))),
                ("cases", Json::Object(cases)),
            ]),
        );
    }
    if let Some(path) = output {
        let report = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("bootstrap_experiment")),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            (
                "seeds",
                Json::Array(seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("conditions", conditions()),
            ("duplicate_seed_trace_check", Json::Bool(true)),
            ("profiles", Json::Object(profiles)),
        ]);
        fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    print!("{summary}");
    Ok(())
}
