//! Report each profile and case separately. A refusal has no latency sample
//! and is not an eligible failure. Replays check observations, never add votes.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use collective_transport::PeerId;

use crate::config::{LoadedLinkProfile, sha256_hex};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::{
    RatioPair, SIMULATOR_VERSION, is_percentile_censored, nanos_to_ms, nearest_rank_u64,
};

use super::reader::{
    BACKOFF, MAX_REPLY, MAX_RETRIES, MAX_UPDATE_BYTES, MAX_UPDATES, Outcome, REQUEST_TIMEOUT,
};
use super::{
    Arm, CASES, CHANGE, Case, Error, LIMITS, Network, Plan, RETURN, Run, SLEEP, STORAGE_BYTES,
    WINDOW, privacy, run,
};

const ARMS: [(&str, Arm); 2] = [
    ("fixed_contacts", Arm::Fixed),
    ("scoped_updates", Arm::Scoped),
];

fn workload(audit: bool) -> Json {
    let digest = |bytes| Json::string(sha256_hex(bytes));
    let mut workload = object([
        ("name", Json::string("adr-0021-i4-verified-return")),
        ("driver_sha256", digest(include_bytes!("mod.rs"))),
        ("reader_sha256", digest(include_bytes!("reader.rs"))),
        ("evidence_sha256", digest(include_bytes!("evidence.rs"))),
        ("network_sha256", digest(include_bytes!("network.rs"))),
        ("audit_sha256", digest(include_bytes!("audit.rs"))),
        ("report_sha256", digest(include_bytes!("report.rs"))),
    ]);
    if audit && let Json::Object(fields) = &mut workload {
        fields.insert(
            "scoped_audit".into(),
            object([
                ("driver_sha256", digest(include_bytes!("privacy/mod.rs"))),
                ("events_sha256", digest(include_bytes!("privacy/events.rs"))),
                (
                    "hygiene_sha256",
                    digest(include_bytes!("privacy/hygiene.rs")),
                ),
                ("wire_sha256", digest(include_bytes!("privacy/wire.rs"))),
                ("roles_sha256", digest(include_bytes!("privacy/roles.rs"))),
            ]),
        );
    }
    workload
}

fn conditions() -> Json {
    object([
        ("sleep_at_ns", Json::uint(SLEEP.0)),
        ("change_at_ns", Json::uint(CHANGE.0)),
        ("return_at_ns", Json::uint(RETURN.0)),
        ("deadline_from_return_ns", Json::uint(WINDOW.0)),
        ("request_timeout_ns", Json::uint(REQUEST_TIMEOUT.0)),
        ("retry_backoff_ns", Json::uint(BACKOFF.0)),
        ("max_update_retries", Json::uint(MAX_RETRIES.into())),
        ("max_updates", Json::uint(MAX_UPDATES.into())),
        ("max_update_bytes", Json::uint(MAX_UPDATE_BYTES)),
        ("max_reply_bytes", Json::uint(MAX_REPLY as u64)),
        (
            "contact_lifetime_ns",
            Json::uint(LIMITS.contact.max_lifetime.0),
        ),
        ("storage_budget_bytes", Json::uint(STORAGE_BYTES)),
    ])
}

impl Plan {
    // Only the original service and its replacement can pass check_identity.
    // Preserve the within-case comparisons without exporting serving identities.
    fn peer_label(&self, id: &PeerId) -> Json {
        Json::string(if id == &self.inputs.initial.body().subject.peer_id {
            "original"
        } else {
            "replacement"
        })
    }
}

impl Run {
    fn latency(&self) -> Option<u64> {
        match &self.observation.outcome {
            Outcome::Verified(v) => Some(v.at.0 - RETURN.0),
            Outcome::Failed(_) => None,
        }
    }

    fn json(&self, plan: &Plan) -> Json {
        let o = &self.observation;
        let verified = match &o.outcome {
            Outcome::Verified(v) => object([
                ("peer", plan.peer_label(&v.server.peer_id)),
                ("revision", Json::uint(v.revision.revision)),
                ("lineage", plan.peer_label(&v.lineage)),
                (
                    "previous_service_ns",
                    Json::opt_uint(v.previous_service.map(|t| t.0)),
                ),
            ]),
            Outcome::Failed(_) => Json::Null,
        };
        let attempts = o.pulls.iter().map(|p| {
            object([
                ("cursor", Json::uint(p.cursor.into())),
                ("start_ns", Json::uint(p.start.0)),
                ("end_ns", Json::uint(p.end.0)),
                ("result", Json::string(p.result)),
                ("request_bytes", Json::uint(p.request_bytes)),
                ("reply_bytes", Json::uint(p.reply_bytes)),
            ])
        });
        let mut row = object([
            ("trace_fingerprint", Json::string(self.trace.to_hex())),
            ("original_service_ns", Json::uint(o.original_service.0)),
            ("remembered_route", Json::string(o.remembered)),
            ("outcome", Json::string(o.outcome.label())),
            ("elapsed_ns", Json::uint(o.end.0 - RETURN.0)),
            ("verified_ns", Json::opt_uint(self.latency())),
            ("verified", verified),
            (
                "other_live_sessions",
                Json::uint(self.other_live_sessions as u64),
            ),
            ("dials", Json::uint(self.traffic.dials)),
            ("wire_bytes", Json::uint(self.traffic.wire_bytes)),
            ("update_retries", Json::uint(self.traffic.retries)),
            ("update_messages", Json::uint(self.traffic.update_messages)),
            ("update_bytes", Json::uint(self.traffic.update_bytes)),
            ("update_attempts", Json::Array(attempts.collect())),
        ]);
        if let (Some(coverage), Json::Object(fields)) = (&self.privacy, &mut row) {
            fields.insert("audit".into(), coverage.json());
        }
        row
    }
}

#[derive(Default)]
struct Counts {
    eligible: u64,
    latencies: Vec<u64>,
    reintroduced: u64,
    failures: BTreeMap<&'static str, u64>,
    refusals: BTreeMap<&'static str, u64>,
    messages: u64,
    bytes: u64,
    retries: u64,
}

impl Counts {
    fn record(&mut self, case: Case, sample: &Run) {
        let reason = sample.observation.outcome.label();
        if case.eligible() {
            self.eligible += 1;
            if let Some(ns) = sample.latency() {
                self.latencies.push(ns);
                self.reintroduced += u64::from(case == Case::Reintroduced);
            } else {
                *self.failures.entry(reason).or_default() += 1;
            }
        } else {
            *self.refusals.entry(reason).or_default() += 1;
        }
        self.messages += sample.traffic.update_messages;
        self.bytes += sample.traffic.update_bytes;
        self.retries += sample.traffic.retries;
    }

    fn completed(&self) -> u64 {
        self.latencies.len() as u64
    }

    fn percentile(&self, p: u8) -> (Option<u64>, bool) {
        (
            nearest_rank_u64(&self.latencies, p),
            is_percentile_censored(self.completed(), self.eligible, p),
        )
    }

    fn json(&self) -> Json {
        let histogram = |counts: &BTreeMap<&str, u64>| {
            Json::Object(
                counts
                    .iter()
                    .map(|(&k, &n)| (k.into(), Json::uint(n)))
                    .collect(),
            )
        };
        let (p50, c50) = self.percentile(50);
        let (p95, c95) = self.percentile(95);
        let rate = RatioPair::new(self.completed(), self.eligible);
        object([
            ("eligible_returns", Json::uint(self.eligible)),
            ("verified_reconnects", Json::uint(self.completed())),
            ("verified_reconnect_rate", Json::opt_float(rate.as_f64())),
            ("new_identity_returns", Json::uint(self.reintroduced)),
            (
                "failed_returns",
                Json::uint(self.eligible - self.completed()),
            ),
            ("failures", histogram(&self.failures)),
            (
                "expected_refusals",
                Json::uint(self.refusals.values().sum()),
            ),
            ("refusals", histogram(&self.refusals)),
            ("p50_ns", Json::opt_uint(p50)),
            ("p95_ns", Json::opt_uint(p95)),
            ("p50_censored", Json::Bool(c50)),
            ("p95_censored", Json::Bool(c95)),
            (
                "latency_unmeasurable",
                Json::Bool(self.latencies.is_empty()),
            ),
            ("update_messages", Json::uint(self.messages)),
            ("update_bytes", Json::uint(self.bytes)),
            ("update_retries", Json::uint(self.retries)),
        ])
    }

    fn render(&self, text: &mut String, label: &str) -> std::fmt::Result {
        let latency = |p| match self.percentile(p) {
            (Some(ns), c) => format!(
                "{:.3} ms{}",
                nanos_to_ms(ns),
                if c { " (censored)" } else { "" }
            ),
            (None, _) => "unmeasurable (censored)".into(),
        };
        writeln!(
            text,
            "{label}: verified {}/{} ({} newly introduced), expected refusals {}; p50 {}, p95 {}\n  \
             failures: {:?}; updates: {} messages / {} B including {} retries",
            self.completed(),
            self.eligible,
            self.reintroduced,
            self.refusals.values().sum::<u64>(),
            latency(50),
            latency(95),
            self.failures,
            self.messages,
            self.bytes,
            self.retries
        )
    }
}

fn summary(counts: &[Counts; 2]) -> Json {
    object([(ARMS[0].0, counts[0].json()), (ARMS[1].0, counts[1].json())])
}

fn case_json(plan: &Plan, pairs: Vec<Json>, counts: &[Counts; 2]) -> Json {
    let initial = plan.inputs.initial.body();
    let expected = plan.service.as_ref().filter(|_| plan.case.eligible());
    object([
        ("eligible", Json::Bool(plan.case.eligible())),
        ("initial_peer", plan.peer_label(&initial.subject.peer_id)),
        ("initial_expiry_ns", Json::uint(initial.expires_at.0)),
        ("loss_notice", Json::Bool(plan.inputs.loss_notice)),
        (
            "new_introduction",
            Json::Bool(plan.inputs.new_introduction.is_some()),
        ),
        (
            "updates_available_at_ns",
            Json::opt_uint((!plan.updates.is_empty()).then_some(plan.available.0)),
        ),
        (
            "drop_first_update_request",
            Json::Bool(plan.case == Case::Move),
        ),
        (
            "expected_peer",
            expected.map_or(Json::Null, |n| plan.peer_label(&n.body().subject.peer_id)),
        ),
        (
            "expected_revision",
            Json::opt_uint(expected.map(|n| n.body().revision)),
        ),
        ("pairs", Json::Array(pairs)),
        ("summary", summary(counts)),
    ])
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>, audit: bool) -> Result<(), Error> {
    let mut text = String::from(
        "Verified reconnects (simulated, replay checked; not a scorecard or privacy assessment)\n",
    );
    let mut profiles = BTreeMap::new();
    for name in ["direct", "tor", "dual"] {
        let path = Path::new("scenarios/profiles").join(format!("{name}.json"));
        let profile = LoadedLinkProfile::from_path(&path)?;
        if profile.config.name != name {
            return Err(format!("expected {name} profile in '{}'", path.display()).into());
        }
        let network = Network::new(&profile, name)?;
        let mut totals = [Counts::default(), Counts::default()];
        let mut cases = BTreeMap::new();
        let mut moves = BTreeMap::new();
        for (label, case) in CASES {
            let plan = Plan::new(network.scope, case);
            let mut counts = [Counts::default(), Counts::default()];
            let mut pairs = Vec::new();
            for &seed in seeds {
                let mut pair = BTreeMap::from([("seed".into(), Json::uint(seed))]);
                let mut start = None;
                for (i, (policy, arm)) in ARMS.into_iter().enumerate() {
                    let context = format!("{name} / {label} / seed {seed} / {policy}");
                    let trial = || {
                        run(&network, &plan, seed, arm, audit)
                            .map_err(|e| format!("{context}: {e}"))
                    };
                    let sample = trial()?;
                    if sample != trial()? {
                        return Err(format!("{context}: reconnect replay mismatch").into());
                    }
                    let o = &sample.observation;
                    let setup = (o.original_service, o.pin.clone(), o.remembered);
                    if start.as_ref().is_some_and(|s| *s != setup) {
                        return Err(format!("{context}: unpaired initial conditions").into());
                    }
                    start = Some(setup);
                    counts[i].record(case, &sample);
                    totals[i].record(case, &sample);
                    pair.insert(policy.into(), sample.json(&plan));
                    if audit && name == "dual" && case == Case::Move && arm == Arm::Scoped {
                        moves.insert(seed, sample.privacy.ok_or("missing move audit")?);
                    }
                }
                pairs.push(Json::Object(pair));
            }
            cases.insert(label.into(), case_json(&plan, pairs, &counts));
        }
        for ((arm, _), counts) in ARMS.iter().zip(&totals) {
            counts.render(&mut text, &format!("{name} {arm}"))?;
        }
        let mut profile = object([
            ("link_profile_sha256", Json::string(profile.sha256)),
            ("cohort", Json::string(network.cohort)),
            (
                "scope",
                Json::string(match network.scope {
                    collective_transport::ContactScope::PublicDirect => "public_direct",
                    collective_transport::ContactScope::PublicTorOnly => "public_tor_only",
                    collective_transport::ContactScope::Private(_) => "private",
                }),
            ),
            (
                "transport",
                Json::string(super::evidence::transport(network.scope).to_string()),
            ),
            ("cases", Json::Object(cases)),
            ("summary", summary(&totals)),
        ]);
        if audit
            && name == "dual"
            && let Json::Object(fields) = &mut profile
        {
            let mut roles = Vec::new();
            for &seed in seeds {
                roles.push(
                    privacy::shared_roles(
                        &network,
                        seed,
                        moves.get(&seed).ok_or("missing move audit")?,
                    )
                    .map_err(|e| format!("dual / shared roles / seed {seed}: {e}"))?,
                );
            }
            fields.insert("shared_roles".into(), Json::Array(roles));
        }
        profiles.insert(name.into(), profile);
    }
    if audit {
        writeln!(
            text,
            "Scoped emission audit: complete coverage, zero violations (including shared roles)."
        )?;
    }
    if let Some(path) = output {
        let report = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("reconnect_experiment")),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("workload", workload(audit)),
            ("conditions", conditions()),
            (
                "seeds",
                Json::Array(seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("duplicate_seed_trace_check", Json::Bool(true)),
            ("duplicate_seed_measurement_check", Json::Bool(true)),
            ("false_continuity_count", Json::uint(0)),
            ("profiles", Json::Object(profiles)),
        ]);
        fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    print!("{text}");
    Ok(())
}
