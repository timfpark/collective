//! Canonical paired observations, not a scorecard. Each fresh replay checks
//! the trace and the measured result, but contributes no second sample.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use collective_host::shard_object_stream_frame_max_bytes;
use collective_object::ObjectBounds;
use collective_sim::Simulator;

use super::{
    ARMS, Arm, CASES, COHORT, Error, Fixture, Link, MAX_OUTBOUND, OPTIONS, PROVIDERS, READER, Run,
    STORAGE_BYTES, TIMEOUT, UPLINK_BPS, run,
};
use crate::config::LoadedLinkProfile;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::{
    SIMULATOR_VERSION, is_percentile_censored, nanos_to_secs, nearest_rank_u64,
};

fn conditions() -> Json {
    let caps = OPTIONS.intake_caps;
    object([
        ("cohort", Json::string(COHORT)),
        ("uplink_bps", Json::uint(UPLINK_BPS)),
        (
            "providers",
            Json::Array(PROVIDERS.map(|id| Json::uint(id.as_u64())).into()),
        ),
        ("reader", Json::uint(READER.as_u64())),
        ("max_concurrent_outbound", Json::uint(MAX_OUTBOUND as u64)),
        ("storage_budget_bytes", Json::uint(STORAGE_BYTES)),
        (
            "max_total_wire_bytes",
            Json::uint(caps.max_total_wire_bytes),
        ),
        (
            "max_retries_per_item",
            Json::uint(caps.max_retries_per_item.into()),
        ),
        (
            "max_total_retries",
            Json::uint(caps.max_total_retries.into()),
        ),
        ("max_batch_items", Json::uint(caps.max_batch_items as u64)),
        (
            "request_and_idle_timeout_ns",
            Json::uint(TIMEOUT.as_nanos()),
        ),
    ])
}

fn rate(bytes: u64, elapsed_ns: u64) -> Option<f64> {
    (elapsed_ns != 0).then(|| bytes as f64 / nanos_to_secs(elapsed_ns))
}

impl Run {
    fn useful_bytes(&self) -> u64 {
        if self.completion.is_some() {
            self.traffic.verified_bytes
        } else {
            0
        }
    }

    fn to_json(&self, arm: Arm) -> Json {
        let done = self.completion.as_ref();
        let traffic = &self.traffic;
        let mut sample = object([
            ("trace_fingerprint", Json::string(self.trace.to_hex())),
            (
                "outcome",
                Json::string(if done.is_some() {
                    "complete"
                } else {
                    "exhausted"
                }),
            ),
            ("elapsed_ns", Json::uint(self.elapsed_ns)),
            (
                "verified_completion_ns",
                Json::opt_uint(done.map(|c| c.verified_ns)),
            ),
            (
                "flush_completed_ns",
                Json::opt_uint(done.map(|c| c.flushed_ns)),
            ),
            (
                "flush_duration_ns",
                Json::opt_uint(done.map(|c| c.flushed_ns - c.verified_ns)),
            ),
            ("durable", Json::Bool(done.is_some())),
            (
                "verified_sha256",
                done.map_or(Json::Null, |c| Json::string(&c.sha256)),
            ),
            ("reader_stored_bytes", Json::uint(self.stored_bytes)),
            (
                "verified_objects_by_provider",
                Json::Array(traffic.objects_by_provider.map(Json::uint).into()),
            ),
            ("unique_verified_bytes", Json::uint(traffic.verified_bytes)),
            ("useful_verified_bytes", Json::uint(self.useful_bytes())),
            (
                "useful_verified_bytes_per_second",
                Json::opt_float(rate(self.useful_bytes(), self.elapsed_ns)),
            ),
            ("payload_calls", Json::uint(traffic.payload_calls)),
            ("retries", Json::uint(traffic.retries.into())),
            ("wire_bytes", Json::uint(traffic.wire_bytes)),
            (
                "duplicate_retry_bytes",
                Json::uint(traffic.duplicate_retry_bytes),
            ),
            (
                "duplicate_body_bytes",
                Json::uint(traffic.duplicate_body_bytes),
            ),
            ("partial_sent_bytes", Json::uint(traffic.partial_sent_bytes)),
            (
                "partial_received_bytes",
                Json::uint(traffic.partial_received_bytes),
            ),
        ]);
        if arm == Arm::Pipeline
            && let Json::Object(fields) = &mut sample
        {
            fields.insert(
                "concurrent_verified_pull_ns".into(),
                Json::uint(traffic.concurrent_verified_ns),
            );
            fields.insert(
                "interrupted_streams".into(),
                Json::uint(traffic.interruptions as u64),
            );
            fields.insert(
                "retry_slots_charged".into(),
                Json::uint(traffic.retry_slots_charged.into()),
            );
        }
        sample
    }
}

#[derive(Default)]
struct Summary {
    attempts: u64,
    completions: Vec<u64>,
    elapsed_ns: u64,
    useful_bytes: u64,
    duplicate_retry_bytes: u64,
    wire_bytes: u64,
}

impl Summary {
    fn record(&mut self, sample: &Run) {
        self.attempts += 1;
        if let Some(done) = &sample.completion {
            self.completions.push(done.verified_ns);
        }
        self.elapsed_ns += sample.elapsed_ns;
        self.useful_bytes += sample.useful_bytes();
        self.duplicate_retry_bytes += sample.traffic.duplicate_retry_bytes;
        self.wire_bytes += sample.traffic.wire_bytes;
    }

    fn render(&self, label: &str, text: &mut String) -> Result<Json, Error> {
        let completed = self.completions.len() as u64;
        let p95 = nearest_rank_u64(&self.completions, 95);
        let censored = is_percentile_censored(completed, self.attempts, 95);
        let speed = rate(self.useful_bytes, self.elapsed_ns);
        let latency = match p95 {
            None => "empty".to_string(),
            Some(n) => format!(
                "{:.3}{}",
                nanos_to_secs(n),
                if censored { "(censored)" } else { "" }
            ),
        };
        writeln!(
            text,
            "{label} {completed}/{} {} {latency} {}",
            self.attempts,
            speed.map_or_else(|| "empty".to_string(), |v| format!("{v:.1}")),
            self.duplicate_retry_bytes
        )?;
        Ok(object([
            ("attempts", Json::uint(self.attempts)),
            ("completed", Json::uint(completed)),
            (
                "completion_fraction",
                Json::opt_float(
                    (self.attempts > 0).then(|| completed as f64 / self.attempts as f64),
                ),
            ),
            ("p95_verified_completion_ns", Json::opt_uint(p95)),
            ("p95_censored", Json::Bool(censored)),
            ("p95_empty", Json::Bool(self.completions.is_empty())),
            ("elapsed_ns", Json::uint(self.elapsed_ns)),
            ("useful_verified_bytes", Json::uint(self.useful_bytes)),
            ("useful_verified_bytes_per_second", Json::opt_float(speed)),
            (
                "duplicate_retry_bytes",
                Json::uint(self.duplicate_retry_bytes),
            ),
            ("wire_bytes", Json::uint(self.wire_bytes)),
        ]))
    }
}

fn summaries(rows: &[Summary], label: &str, text: &mut String) -> Result<Json, Error> {
    let mut output = BTreeMap::new();
    for (arm, row) in ARMS.into_iter().zip(rows) {
        let name = arm.name();
        output.insert(name.into(), row.render(&format!("{label} {name}"), text)?);
    }
    Ok(Json::Object(output))
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>, pipeline: bool) -> Result<(), Error> {
    let fixture = Arc::new(Fixture::build()?);
    let arms = if pipeline { &ARMS[..] } else { &ARMS[..2] };
    let empty_rows = || arms.iter().map(|_| Summary::default()).collect::<Vec<_>>();
    let mut text = String::from(
        "Shard transfer (public draft, virtual time, replay checked; not a scorecard)\n\
         profile schedule arm completed/attempts useful_B/s p95_verified_s duplicate_retry_B\n",
    );
    let mut profiles = BTreeMap::new();
    for name in ["direct", "tor"] {
        let path = Path::new("scenarios/profiles").join(format!("{name}.json"));
        let profile = LoadedLinkProfile::from_path(&path)?;
        if profile.config.name != name {
            return Err(format!("expected profile {name} in '{}'", path.display()).into());
        }
        let link = Link::new(&profile)?;
        let mut cases = BTreeMap::new();
        let mut loss = empty_rows();
        for (case, losses_ms) in CASES {
            let mut rows = empty_rows();
            let mut pairs = Vec::new();
            for &seed in seeds {
                let mut pair = BTreeMap::from([("seed".to_string(), Json::uint(seed))]);
                for (i, &arm) in arms.iter().enumerate() {
                    let label = format!("{name} / {case} / seed {seed} / {}", arm.name());
                    let trial = || {
                        run(
                            &mut Simulator::with_seed(seed),
                            &link,
                            &fixture,
                            arm,
                            losses_ms,
                        )
                        .map_err(|e| format!("{label}: {e}"))
                    };
                    let sample = trial()?;
                    if sample != trial()? {
                        return Err(format!("{label}: transfer replay mismatch").into());
                    }
                    rows[i].record(&sample);
                    if !losses_ms.is_empty() {
                        loss[i].record(&sample);
                    }
                    pair.insert(arm.name().to_owned(), sample.to_json(arm));
                }
                pairs.push(Json::Object(pair));
            }
            cases.insert(
                case.to_owned(),
                object([
                    (
                        "departures_ms",
                        Json::Array(losses_ms.iter().copied().map(Json::uint).collect()),
                    ),
                    ("pairs", Json::Array(pairs)),
                    (
                        "summary",
                        summaries(&rows, &format!("{name} {case}"), &mut text)?,
                    ),
                ]),
            );
        }
        profiles.insert(
            name.to_owned(),
            object([
                ("link_profile_sha256", Json::string(profile.sha256)),
                ("cases", Json::Object(cases)),
                (
                    "source_loss_summary",
                    summaries(&loss, &format!("{name} all_loss"), &mut text)?,
                ),
            ]),
        );
    }
    if let Some(path) = output {
        let mut report = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("shard_transfer")),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("fixture", fixture.to_json()),
            ("conditions", conditions()),
            (
                "seeds",
                Json::Array(seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("duplicate_seed_trace_check", Json::Bool(true)),
            ("profiles", Json::Object(profiles)),
        ]);
        if pipeline && let Json::Object(fields) = &mut report {
            let width = Arm::Pipeline.outbound_limit();
            let frame = shard_object_stream_frame_max_bytes(
                ObjectBounds::DRAFT_DEFAULT.max_raw_object_bytes,
            );
            fields.insert(
                "pipeline_limits".into(),
                object([
                    ("reader_max_concurrent_outbound", Json::uint(width as u64)),
                    (
                        "max_in_flight_frame_bytes",
                        Json::uint((width * frame) as u64),
                    ),
                ]),
            );
        }
        fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    print!("{text}");
    Ok(())
}
