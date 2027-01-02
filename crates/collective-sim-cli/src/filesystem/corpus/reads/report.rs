//! Keep each profile, operation and cache state separate. Replays check all
//! the evidence but contribute no samples. Only verified file bytes count
//! toward throughput; only remote completions can offset traffic (ADR 0008).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;

use collective_host::OP_GET_OBJECT;
use collective_sim::Simulator;
use collective_transport::{DEFAULT_CALL_TIMEOUT, TransportError};

use super::audit::ColdChecks;
use super::pages::{IN_FLIGHT_BYTES, MAX_WIDTH, Metrics, Schedule, WORKING_BYTES, wire};
use super::{Answer, CACHE_NAME, Error, Fault, PHASES, Plan, RETRIES, Run, Sample, run};
use crate::experiment::object;
use crate::filesystem::corpus::{
    Case, Corpus, PUBLISHER_BUDGET, Report, Workload, combined, sizes,
};
use crate::filesystem::{COHORT, Links};
use crate::json::JsonValue as Json;
use crate::scorecard::{
    RatioPair, SIMULATOR_VERSION, is_percentile_censored, nanos_to_ms, nearest_rank_u64,
};

// The personal-web fixture has no model for the time spent reading local bytes.
fn measured_ns(case: Case, ns: u64) -> Option<u64> {
    (ns != 0 || !matches!(case, Case::PersonalWeb { .. })).then_some(ns)
}

fn costs(samples: &[&Sample]) -> Json {
    if samples.is_empty() {
        return Json::Null;
    }
    let sum = |f: fn(&Sample) -> u64| samples.iter().map(|s| f(s)).sum::<u64>();
    let elapsed = sum(|s| s.elapsed_ns);
    let useful = sum(|s| s.useful_bytes);
    let remote = sum(|s| {
        if s.requests.is_empty() {
            0
        } else {
            s.useful_bytes
        }
    });
    let tx = sum(|s| s.request_bytes);
    let rx = sum(|s| s.reply_bytes);
    let per_byte = |n| Json::opt_float(RatioPair::new(n, remote).as_f64());
    let throughput = RatioPair::new(useful, elapsed)
        .as_f64()
        .filter(|_| useful > 0)
        .map(|n| n * 1e9);
    let requests = sum(Sample::network_calls);
    let metadata_rx = sum(|s| s.metadata_reply_bytes);
    let mut result = object([
        (
            "elapsed_ns",
            Json::opt_uint(measured_ns(samples[0].case, elapsed)),
        ),
        ("useful_bytes", Json::uint(useful)),
        ("remote_useful_bytes", Json::uint(remote)),
        ("useful_bytes_per_second", Json::opt_float(throughput)),
        ("local_hits", Json::uint(sum(|s| s.local_hits))),
        ("object_requests", Json::uint(requests)),
        ("round_trips", Json::uint(sum(|s| s.round_trips))),
        ("retries", Json::uint(sum(|s| s.retries))),
        (
            "corrupt_rejections",
            Json::uint(sum(|s| s.corrupt_rejections)),
        ),
        ("metadata_objects", Json::uint(sum(|s| s.metadata_objects))),
        ("metadata_bytes", Json::uint(sum(|s| s.metadata_bytes))),
        ("metadata_reply_bytes", Json::uint(metadata_rx)),
        ("request_bytes", Json::uint(tx)),
        ("reply_bytes", Json::uint(rx)),
        ("wire_bytes", Json::uint(tx + rx)),
        ("request_bytes_per_useful_byte", per_byte(tx)),
        ("reply_bytes_per_useful_byte", per_byte(rx)),
        ("wire_bytes_per_useful_byte", per_byte(tx + rx)),
    ]);
    if matches!(
        samples[0].case,
        Case::Sizes
            | Case::Combined
            | Case::Catalogs
            | Case::Manifests
            | Case::Parallel
            | Case::Batch
            | Case::PersonalWeb { .. }
    ) && let Json::Object(fields) = &mut result
    {
        let metadata_requests = sum(|s| s.metadata_requests);
        let metadata_tx = sum(|s| s.metadata_request_bytes);
        let leaves = sum(|s| s.leaf_payload_bytes);
        let body = sum(|s| s.remote_body_bytes);
        if matches!(
            samples[0].case,
            Case::Combined
                | Case::Catalogs
                | Case::Manifests
                | Case::Parallel
                | Case::Batch
                | Case::PersonalWeb { .. }
        ) {
            let directory = sum(|s| s.directory_requests);
            fields.insert("directory_requests".into(), Json::uint(directory));
            fields.insert(
                "file_metadata_requests".into(),
                Json::uint(metadata_requests - directory),
            );
        }
        if samples[0].pages.is_some() || matches!(samples[0].case, Case::Catalogs | Case::Manifests)
        {
            fields.extend([
                (
                    "logical_lookups".into(),
                    Json::uint(sum(|s| s.lookups.len() as u64)),
                ),
                (
                    "peak_cache_bytes".into(),
                    Json::opt_uint(samples.iter().map(|s| s.cache_bytes).max()),
                ),
            ]);
            if samples[0].pages.is_some() {
                page_costs(samples, fields);
            } else {
                fields.insert(
                    "serial_fetches".into(),
                    Json::uint(requests - sum(|s| s.retries)),
                );
            }
        }
        if matches!(samples[0].case, Case::PersonalWeb { .. }) {
            #[cfg(feature = "compression-trial")]
            if samples[0].compression {
                let decoded = leaves + sum(|s| s.inline_payload_bytes);
                fields.extend([
                    ("decoded_content_bytes".into(), Json::uint(decoded)),
                    (
                        "read_amplification".into(),
                        Json::opt_float(RatioPair::new(decoded, useful).as_f64()),
                    ),
                ]);
            }
            // A corrupt payload completed a round trip, not a successful fetch.
            fields.extend([
                (
                    "failed_object_requests".into(),
                    Json::uint(requests - sum(|s| s.round_trips) + sum(|s| s.corrupt_rejections)),
                ),
                (
                    "incomplete_verifications".into(),
                    Json::uint(sum(|s| u64::from(s.failure.is_some()))),
                ),
                (
                    "timed_successes".into(),
                    Json::uint(sum(|s| u64::from(s.failure.is_none() && s.elapsed_ns != 0))),
                ),
            ]);
        }
        fields.extend([
            ("metadata_requests".into(), Json::uint(metadata_requests)),
            ("metadata_request_bytes".into(), Json::uint(metadata_tx)),
            (
                "data_requests".into(),
                Json::uint(requests - metadata_requests),
            ),
            ("data_request_bytes".into(), Json::uint(tx - metadata_tx)),
            ("data_reply_bytes".into(), Json::uint(rx - metadata_rx)),
            (
                "inline_payload_bytes".into(),
                Json::uint(sum(|s| s.inline_payload_bytes)),
            ),
            ("leaf_payload_bytes".into(), Json::uint(leaves)),
            (
                "leaf_payload_bytes_per_useful_byte".into(),
                Json::opt_float(RatioPair::new(leaves, useful).as_f64()),
            ),
            ("remote_body_bytes".into(), Json::uint(body)),
            ("wire_overhead_bytes".into(), Json::uint(tx + rx - body)),
        ]);
    }
    result
}

/// Count both senders even if the reader cancels before a reply arrives.
/// A repeated file part can produce more useful file bytes than were sent;
/// only distinct verified inputs can offset the wire bill.
fn page_costs(samples: &[&Sample], fields: &mut BTreeMap<String, Json>) {
    let pages = || {
        samples
            .iter()
            .map(|s| s.pages.as_ref().expect("page trial"))
    };
    let calls = || pages().flat_map(|m| &m.calls);
    let peak = |f: fn(&Metrics) -> u64| Json::opt_uint(pages().map(f).max());
    let publisher_tx = pages().map(Metrics::publisher_tx).sum::<u64>();
    let sent = publisher_tx + calls().map(|c| c.request_bytes).sum::<u64>();
    let useful = samples
        .iter()
        .zip(pages())
        .filter(|(s, _)| s.failure.is_none())
        .map(|(_, m)| m.verified_remote_bytes)
        .sum::<u64>();
    let extra_payload = samples
        .iter()
        .map(|s| s.remote_body_bytes.saturating_sub(s.useful_bytes))
        .sum();
    let cancelled = pages().map(|m| m.cancelled.len() as u64).sum();
    let late = calls().filter(|c| c.late).count() as u64;
    if matches!(samples[0].case, Case::Batch | Case::Combined) {
        let framing = calls()
            .filter(|c| c.receipt.is_some())
            .map(|c| c.reply_bytes - c.raw_reply_bytes())
            .sum();
        let missing = calls()
            .filter_map(|c| c.receipt.as_ref())
            .flat_map(|r| &r.items)
            .filter(|(_, item)| *item == wire::Item::Missing)
            .count()
            + calls()
                .filter(|c| c.outcome == Err(TransportError::NotFound))
                .count();
        fields.extend([
            (
                "object_attempts".into(),
                Json::uint(calls().map(|c| c.cids.len() as u64).sum()),
            ),
            (
                "batch_calls".into(),
                Json::uint(calls().filter(|c| c.cids.len() > 1).count() as u64),
            ),
            (
                "transport_failures".into(),
                Json::uint(calls().filter(|c| c.outcome.is_err()).count() as u64),
            ),
            ("missing_items".into(), Json::uint(missing as u64)),
            (
                "deferred_items".into(),
                Json::uint(pages().map(Metrics::deferred_items).sum()),
            ),
            (
                "retry_sent_bytes".into(),
                Json::uint(
                    calls()
                        .filter(|c| c.attempt > 1)
                        .map(|c| c.request_bytes + c.publisher_tx)
                        .sum(),
                ),
            ),
            (
                "raw_reply_bytes".into(),
                Json::uint(calls().map(|c| c.raw_reply_bytes()).sum()),
            ),
            ("reply_framing_bytes".into(), Json::uint(framing)),
            (
                "peak_objects_in_flight".into(),
                peak(|m| m.peak_objects as u64),
            ),
            (
                "peak_staged_bytes".into(),
                peak(|m| m.peak_staged_bytes as u64),
            ),
        ]);
    }
    fields.extend([
        ("network_calls".into(), Json::uint(calls().count() as u64)),
        (
            "dependency_waves".into(),
            Json::uint(pages().map(|m| m.waves).sum()),
        ),
        (
            "peak_requests_in_flight".into(),
            peak(|m| m.peak_requests as u64),
        ),
        ("peak_bytes_in_flight".into(), peak(|m| m.peak_bytes)),
        (
            "peak_working_bytes".into(),
            peak(|m| m.peak_working_bytes as u64),
        ),
        ("publisher_tx_bytes".into(), Json::uint(publisher_tx)),
        ("sent_wire_bytes".into(), Json::uint(sent)),
        ("useful_reply_bytes".into(), Json::uint(useful)),
        ("extra_bytes".into(), Json::uint(sent - useful)),
        ("extra_payload_bytes".into(), Json::uint(extra_payload)),
        ("cancelled_lookups".into(), Json::uint(cancelled)),
        ("late_replies".into(), Json::uint(late)),
        (
            "late_bytes".into(),
            Json::uint(pages().map(|m| m.late_bytes).sum()),
        ),
    ]);
}

#[derive(Default)]
struct Group<'a> {
    scheduled: u64,
    samples: Vec<&'a Sample>,
    verified: u64,
    latencies: Vec<u64>,
}

impl<'a> Group<'a> {
    fn record(&mut self, sample: Option<&'a Sample>) {
        self.scheduled += 1;
        if let Some(s) = sample {
            self.samples.push(s);
            if s.failure.is_none() {
                self.verified += 1;
                self.latencies.extend(measured_ns(s.case, s.elapsed_ns));
            }
        }
    }

    fn percentile(&self, p: u8) -> (Option<u64>, bool) {
        (
            nearest_rank_u64(&self.latencies, p),
            is_percentile_censored(self.verified, self.samples.len() as u64, p),
        )
    }

    fn json(&self, phase: &str, operation: &str) -> Json {
        let eligible = self.samples.len() as u64;
        let verified = self.verified;
        let (p50, c50) = self.percentile(50);
        let (p95, c95) = self.percentile(95);
        object([
            ("phase", Json::string(phase)),
            ("operation", Json::string(operation)),
            ("scheduled", Json::uint(self.scheduled)),
            ("eligible_attempts", Json::uint(eligible)),
            ("verified_successes", Json::uint(verified)),
            (
                "success_rate",
                Json::opt_float(RatioPair::new(verified, eligible).as_f64()),
            ),
            ("p50_ns", Json::opt_uint(p50)),
            ("p50_censored", Json::Bool(c50)),
            ("p95_ns", Json::opt_uint(p95)),
            ("p95_censored", Json::Bool(c95)),
            ("costs", costs(&self.samples)),
        ])
    }
}

type Groups<'a> = BTreeMap<(&'static str, &'static str), Group<'a>>;

fn summary(groups: &Groups<'_>) -> Json {
    Json::Array(
        groups
            .iter()
            .map(|(&(phase, kind), g)| g.json(phase, kind))
            .collect(),
    )
}

fn observation(sample: &Sample) -> Json {
    let cids = |ids: &[collective_object::Cid]| {
        Json::Array(ids.iter().map(|id| Json::string(id.to_text())).collect())
    };
    let latency = |ns| measured_ns(sample.case, ns).filter(|_| sample.failure.is_none());
    let mut result = object([
        ("start_ns", Json::uint(sample.start_ns)),
        ("latency_ns", Json::opt_uint(latency(sample.elapsed_ns))),
        (
            "failure",
            sample.failure.as_ref().map_or(Json::Null, Json::string),
        ),
        ("lookup_cids", cids(&sample.lookups)),
        ("requested_cids", cids(&sample.requests)),
        ("costs", costs(&[sample])),
    ]);
    if matches!(sample.case, Case::PersonalWeb { .. })
        && let Json::Object(fields) = &mut result
    {
        fields.insert(
            "first_window_ns".into(),
            Json::opt_uint(sample.first_window_ns.and_then(latency)),
        );
        #[cfg(feature = "compression-trial")]
        if sample.compression {
            let first = sample.first_window_ns.unwrap_or(sample.elapsed_ns);
            fields.insert(
                "first_verified_bytes_ns".into(),
                Json::opt_uint(latency(first).filter(|_| sample.useful_bytes != 0)),
            );
        }
    }
    if !sample.directory_calls.is_empty()
        && let Json::Object(fields) = &mut result
    {
        fields.insert(
            "directory_calls_by_depth".into(),
            Json::Array(
                sample
                    .directory_calls
                    .iter()
                    .copied()
                    .map(Json::uint)
                    .collect(),
            ),
        );
    }
    if let Some(pages) = &sample.pages
        && let Json::Object(fields) = &mut result
    {
        let calls = pages.calls.iter().map(|call| {
            let mut fields = BTreeMap::from([
                ("call_id", Json::uint(call.id)),
                ("start_ns", Json::uint(call.start_ns)),
                ("end_ns", Json::uint(call.end_ns)),
                ("issued_at_end", Json::uint(call.issued_at_end as u64)),
                ("wave", Json::uint(call.wave)),
                ("request_bytes", Json::uint(call.request_bytes)),
                ("reply_bytes", Json::uint(call.reply_bytes)),
                ("publisher_tx_bytes", Json::uint(call.publisher_tx)),
                ("late", Json::Bool(call.late)),
                (
                    "transport_error",
                    call.outcome
                        .err()
                        .map_or(Json::Null, |e| Json::string(e.to_string())),
                ),
            ]);
            if let [cid] = &call.cids[..] {
                fields.insert("cid", Json::string(cid.to_text()));
            }
            if matches!(sample.case, Case::Batch | Case::Combined) {
                let op = if call.cids.len() > 1 {
                    wire::GET_MANY
                } else {
                    OP_GET_OBJECT
                };
                fields.extend([
                    ("operation", Json::string(op.as_str())),
                    ("cids", cids(&call.cids)),
                    ("attempt", Json::uint(call.attempt)),
                    ("raw_reply_bytes", Json::uint(call.raw_reply_bytes())),
                ]);
                if let Some(hash) = &call.request_sha256 {
                    fields.insert("request_sha256", Json::string(hash));
                }
                if let Some(reply) = &call.receipt {
                    fields.insert("reply_sha256", Json::string(&reply.sha256));
                    let items = reply.items.iter().map(|(cid, item)| {
                        let (status, bytes) = match item {
                            wire::Item::Raw(n) => ("raw", *n),
                            wire::Item::Missing => ("not_found", 0),
                            wire::Item::Deferred => ("deferred", 0),
                        };
                        object([
                            ("cid", Json::string(cid.to_text())),
                            ("status", Json::string(status)),
                            ("raw_bytes", Json::uint(bytes as u64)),
                        ])
                    });
                    fields.insert("reply_items", Json::Array(items.collect()));
                }
            }
            Json::Object(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
        });
        fields.extend([
            ("reader_cids".into(), cids(&pages.consumed)),
            ("completion_cids".into(), cids(&pages.completed)),
            ("cancelled_cids".into(), cids(&pages.cancelled)),
            ("calls".into(), Json::Array(calls.collect())),
        ]);
    }
    result
}

fn run_json<'a>(plan: &Plan, seed: u64, run: &'a Run, totals: &mut Groups<'a>) -> Json {
    let mut groups = Groups::new();
    let mut operations = Vec::new();
    for (index, visit) in run.visits.iter().enumerate() {
        let listing = plan.targets[index].parent_listing;
        for ((phase, cache), (input, sample)) in PHASES.into_iter().zip([
            (index, &visit.one_shot),
            (listing, &visit.cold_list),
            (index, &visit.after_listing),
            (index, &visit.repeat),
        ]) {
            let target = &plan.targets[input];
            let kind = target.kind();
            let outcome = match sample {
                None if target.access.is_none() => "unsupported",
                None => "prerequisite_failed",
                Some(s) if s.corrupt_rejections > 0 => "corrupt_rejected",
                Some(s)
                    if s.failure.is_some() && target.request.fault == Some(Fault::Interrupt) =>
                {
                    "cancelled"
                }
                Some(s) if s.failure.is_some() => "unavailable",
                Some(_) if target.request.expected == Answer::Absent => "proven_miss",
                Some(_) => "verified",
            };
            for map in [&mut groups, &mut *totals] {
                map.entry((phase, kind))
                    .or_default()
                    .record(sample.as_ref());
            }
            operations.push(object([
                ("target_index", Json::uint(index as u64)),
                ("request_index", Json::uint(input as u64)),
                ("operation", Json::string(kind)),
                ("phase", Json::string(phase)),
                ("cache_state", Json::string(cache)),
                ("outcome", Json::string(outcome)),
                ("eligible", Json::Bool(sample.is_some())),
                (
                    "verified",
                    Json::Bool(sample.as_ref().is_some_and(|s| s.failure.is_none())),
                ),
                (
                    "observation",
                    sample.as_ref().map_or(Json::Null, observation),
                ),
            ]));
        }
    }
    object([
        ("seed", Json::uint(seed)),
        ("trace_fingerprint", Json::string(run.trace.to_hex())),
        ("operations", Json::Array(operations)),
        ("summary", summary(&groups)),
    ])
}

pub(super) fn profile(
    name: &str,
    hash: &str,
    plan: &Plan,
    runs: &[(u64, Run)],
    text: &mut String,
) -> Result<Json, Error> {
    let mut groups = Groups::new();
    let observations = runs
        .iter()
        .map(|(seed, run)| run_json(plan, *seed, run, &mut groups))
        .collect();
    for ((phase, kind), group) in &groups {
        let latency = |p| match group.percentile(p) {
            (Some(ns), c) => format!("{:.3}{}", nanos_to_ms(ns), if c { "*" } else { "" }),
            (None, true) => "n/a*".into(),
            (None, false) => "unmeasured".into(),
        };
        writeln!(
            text,
            "{name} {phase} {kind} {}/{} {} {}",
            group.verified,
            group.samples.len(),
            latency(50),
            latency(95)
        )?;
        if (*phase, *kind) == ("one_shot", "listing_257") && plan.targets[0].case == Case::Batch {
            for ((seed, _), sample) in runs.iter().zip(&group.samples) {
                let pages = sample
                    .pages
                    .as_ref()
                    .ok_or("missing primary page measurements")?;
                let sent = sample.request_bytes + pages.publisher_tx();
                writeln!(
                    text,
                    "  {name} seed {seed}: {} lookups, {} calls, {} dependent waves, {sent} B sent",
                    sample.lookups.len(),
                    sample.network_calls(),
                    pages.waves
                )?;
            }
        }
    }
    Ok(object([
        ("link_profile_sha256", Json::string(hash)),
        ("runs", Json::Array(observations)),
        ("summary", summary(&groups)),
    ]))
}

fn paired(
    plan: &Arc<Plan>,
    seeds: &[u64],
    links: &Links,
    text: &mut String,
    mut cold: Option<&mut ColdChecks>,
    schedule: Option<Schedule>,
) -> Result<Json, Error> {
    let mut profiles = BTreeMap::new();
    writeln!(
        text,
        "profile phase operation verified/eligible p50_ms p95_ms (* censored)"
    )?;
    for (name, transport) in links.profiles() {
        let (profile_hash, config) = links.broadband(name, PUBLISHER_BUDGET)?;
        let mut runs = Vec::new();
        let mut checks = Vec::new();
        for &seed in seeds {
            let replay = || {
                run(
                    &mut Simulator::with_seed(seed),
                    &config,
                    transport,
                    plan,
                    schedule,
                )
                .map_err(|e| format!("{name} / seed {seed}: {e}"))
            };
            let first = replay()?;
            if first != replay()? {
                return Err(format!("{name} / seed {seed}: archive replay mismatch").into());
            }
            if let Some(audit) = &mut cold {
                checks.push(audit.record(name, seed, plan, &first)?);
            }
            runs.push((seed, first));
        }
        let mut result = profile(name, profile_hash, plan, &runs, text)?;
        if !checks.is_empty()
            && let Json::Object(fields) = &mut result
        {
            let key = if plan.targets[0].case == Case::Catalogs {
                "cold_directory_metadata"
            } else {
                "cold_file_metadata"
            };
            fields.insert(key.into(), Json::Array(checks));
        }
        profiles.insert(name.to_owned(), result);
    }
    Ok(Json::Object(profiles))
}

pub(crate) fn execute(case: Case, seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let corpus = Corpus::checked(case, Workload::generate(case)?)?;
    measure(case, seeds, corpus, &Links::load()?)?.finish(output)
}

#[cfg(feature = "compression-trial")]
pub(in crate::filesystem::corpus) fn compression(
    case: Case,
    seeds: &[u64],
    links: &Links,
    workload: &Workload,
    graphs: Vec<Option<super::Graph>>,
) -> Result<Json, Error> {
    let plan = Arc::new(Plan::new(case, workload.requests.clone(), graphs)?);
    paired(&plan, seeds, links, &mut String::new(), None, None)
}

pub(in crate::filesystem::corpus) fn measure(
    case: Case,
    seeds: &[u64],
    corpus: Corpus,
    links: &Links,
) -> Result<Report, Error> {
    measure_with(case, seeds, corpus, links, false)
}

pub(in crate::filesystem::corpus) fn adaptive(
    case: Case,
    seed: u64,
    corpus: Corpus,
    links: &Links,
) -> Result<Report, Error> {
    measure_with(case, &[seed], corpus, links, true)
}

pub(in crate::filesystem::corpus) fn retrieval_policy() -> Json {
    object([
        ("width", Json::uint(MAX_WIDTH as u64)),
        ("working_set_bytes", Json::uint(WORKING_BYTES as u64)),
        ("in_flight_bytes", Json::uint(IN_FLIGHT_BYTES as u64)),
        ("request_bytes", Json::uint(wire::REQUEST_LIMIT as u64)),
        ("response_bytes", Json::uint(wire::RESPONSE_LIMIT as u64)),
        ("request_timeout_ns", Json::uint(DEFAULT_CALL_TIMEOUT.0)),
        ("max_retries_per_peer", Json::uint(RETRIES.into())),
        ("cache_policy", Json::string(CACHE_NAME)),
    ])
}

fn measure_with(
    case: Case,
    seeds: &[u64],
    corpus: Corpus,
    links: &Links,
    adaptive: bool,
) -> Result<Report, Error> {
    let Corpus {
        inputs,
        fingerprint,
        requests,
        mut controls,
    } = corpus;
    let label = match case {
        Case::Combined => "composition only, not single-factor evidence",
        Case::Catalogs => "directory layouts over matched public files",
        Case::Manifests => "file manifests over matched Gear leaves",
        Case::Parallel | Case::Batch => "bounded page requests on one ordered/anchored archive",
        Case::Trees => "file trees",
        Case::Sizes => "inline cutoffs and chunk targets",
        _ => "flat control",
    };
    let mut text = format!(
        "Public archive {} {fingerprint} ({label}, replay checked; not scored)\n",
        case.name()
    );
    let passed = controls.iter().all(|c| c.report.passed);
    let mut results = Vec::new();
    if matches!(case, Case::Sizes | Case::Catalogs | Case::Manifests) {
        results.push(("combined_inputs", sizes::combined_inputs(&controls)?));
    }
    if !adaptive && matches!(case, Case::Parallel | Case::Batch) {
        let [control] = controls
            .try_into()
            .map_err(|_| "expected one page trial layout")?;
        if !passed || control.graphs.iter().any(Option::is_none) {
            return Err("page trial requires complete history-gated graphs".into());
        }
        text.push_str(&control.report.summary);
        let plan = Arc::new(Plan::new(case, requests, control.graphs)?);
        let primary = plan
            .targets
            .iter()
            .position(|target| target.kind() == "listing_257")
            .ok_or("missing 257-name listing")?;
        let mut primary = object([
            ("phase", Json::string("one_shot")),
            ("operation", Json::string("listing_257")),
            ("target_index", Json::uint(primary as u64)),
            (
                "metric",
                Json::string(if case == Case::Batch {
                    "network_calls"
                } else {
                    "latency_ns"
                }),
            ),
        ]);
        if case == Case::Batch
            && let Json::Object(fields) = &mut primary
        {
            fields.extend([
                ("control".into(), Json::string("parallel")),
                ("candidate".into(), Json::string("batch")),
            ]);
            results.extend([
                ("max_objects_in_flight", Json::uint(MAX_WIDTH as u64)),
                ("max_objects_per_request", Json::uint(MAX_WIDTH as u64)),
                ("max_request_bytes", Json::uint(wire::REQUEST_LIMIT as u64)),
                (
                    "max_response_bytes",
                    Json::uint(wire::RESPONSE_LIMIT as u64),
                ),
                ("in_flight_limit_bytes", Json::uint(IN_FLIGHT_BYTES as u64)),
            ]);
        }
        let mut arms = Vec::new();
        for (schedule, name) in [
            (Schedule::Serial, "serial"),
            (Schedule::Parallel, "parallel"),
            (Schedule::Batch, "batch"),
        ] {
            if schedule == Schedule::Batch && case != Case::Batch {
                continue;
            }
            if case == Case::Batch {
                writeln!(
                    text,
                    "{name}, width {} (primary: cold listing_257 network calls)",
                    schedule.width()
                )?;
            } else {
                writeln!(text, "Single-CID requests, width {}", schedule.width())?;
            }
            let mut arm = object([
                ("width", Json::uint(schedule.width() as u64)),
                (
                    "profiles",
                    paired(&plan, seeds, links, &mut text, None, Some(schedule))?,
                ),
            ]);
            if case == Case::Batch
                && let Json::Object(fields) = &mut arm
            {
                fields.insert("schedule".into(), Json::string(name));
            }
            arms.push(arm);
        }
        results.extend([
            ("control", control.report.json),
            ("max_concurrent_requests", Json::uint(MAX_WIDTH as u64)),
            ("working_set_limit_bytes", Json::uint(WORKING_BYTES as u64)),
            ("primary", primary),
            ("arms", Json::Array(arms)),
        ]);
    } else if adaptive
        || matches!(
            case,
            Case::Trees | Case::Sizes | Case::Combined | Case::Catalogs | Case::Manifests
        )
    {
        let mut layouts = Vec::new();
        let mut cold = (matches!(case, Case::Catalogs | Case::Manifests) && (!adaptive || passed))
            .then(ColdChecks::default);
        let metered = adaptive && matches!(case, Case::Combined | Case::Batch);
        for control in controls {
            text.push_str(&control.report.summary);
            let mut layout = BTreeMap::from([
                ("control".into(), control.report.json),
                ("profiles".into(), Json::Null),
            ]);
            if control.report.passed && (cold.is_none() || passed) {
                let compare_schedules = metered
                    && control
                        .graphs
                        .iter()
                        .flatten()
                        .next()
                        .is_some_and(|graph| graph.profile == combined::ADAPTIVE);
                let plan = Arc::new(Plan::new(case, requests.clone(), control.graphs)?);
                let serial = paired(
                    &plan,
                    seeds,
                    links,
                    &mut text,
                    cold.as_mut(),
                    metered.then_some(Schedule::Serial),
                )?;
                layout.insert("profiles".into(), serial);
                if compare_schedules {
                    for (name, schedule) in
                        [("parallel", Schedule::Parallel), ("batch", Schedule::Batch)]
                    {
                        layout.insert(
                            name.into(),
                            paired(&plan, seeds, links, &mut text, None, Some(schedule))?,
                        );
                    }
                }
            }
            layouts.push(Json::Object(layout));
        }
        results.push(("layouts", Json::Array(layouts)));
    } else {
        let control = controls.pop().ok_or("missing flat control")?;
        if matches!(case, Case::PersonalWeb { .. }) {
            text.push_str(&control.report.summary);
            writeln!(
                text,
                "Virtual network time only; local costs are unmeasured."
            )?;
            results.push((
                "unmeasured",
                Json::Array(
                    [
                        "cpu",
                        "disk_io",
                        "media_decoding",
                        "edit_time",
                        "edit_transfer",
                    ]
                    .map(Json::string)
                    .into(),
                ),
            ));
        }
        let profiles = if passed {
            paired(
                &Arc::new(Plan::new(case, requests, control.graphs)?),
                seeds,
                links,
                &mut text,
                None,
                None,
            )?
        } else {
            Json::Null
        };
        results.extend([("control", control.report.json), ("profiles", profiles)]);
    }
    let common = [
        ("schema_version", Json::uint(1)),
        ("kind", Json::string("filesystem_experiment")),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
        ("fixture_sha256", Json::string(fingerprint)),
        ("workload", inputs),
        ("cohort", Json::string(COHORT)),
        ("providers", Json::uint(1)),
        ("cache_policy", Json::string(CACHE_NAME)),
        ("max_retries_per_peer", Json::uint(RETRIES.into())),
        ("request_timeout_ns", Json::uint(DEFAULT_CALL_TIMEOUT.0)),
        (
            "seeds",
            Json::Array(seeds.iter().copied().map(Json::uint).collect()),
        ),
        ("duplicate_seed_trace_check", Json::Bool(true)),
    ];
    Ok(Report {
        summary: text,
        passed,
        json: Json::Object(
            common
                .into_iter()
                .chain(results)
                .map(|(k, v)| (k.into(), v))
                .collect(),
        ),
    })
}
