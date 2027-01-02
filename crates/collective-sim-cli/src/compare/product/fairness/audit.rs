//! Retain only slot-level accounting, not calls, peer names or payloads.
//! Reconstruct the same windows on read, without starting a simulator.

use std::collections::BTreeMap;

use collective_runtime::InstantNs;
use collective_sim::{HostActivity, HostState, UploadSpan, serialization_delay_ns};

use super::score::Scores;
use super::{Error, Json, Metric, Source, fixture, object};
use crate::compare::json_helpers::{
    reject_unknown_keys, require_array, require_field, require_object, require_sha256_hex,
    require_u64,
};
use crate::config::{HostSelectionSpec, LinkProfileConfig, ScenarioManifest};
use crate::scorecard::{is_percentile_censored, nearest_rank_u64};
use crate::stage2::fairness::{Load, MAX_SPANS_PER_HOST, Slot, Window, observed_seed};

const GAP: &str = "[INVARIANT_FAIL] incomplete or inconsistent fairness observations";

fn inputs(metric: &Metric) -> Result<(ScenarioManifest, String, LinkProfileConfig), Error> {
    let Source::Simulated(name) = metric.source else {
        return Err("fairness requires simulated links".into());
    };
    let (manifest, hash) = fixture::manifest(metric.arm.ok_or("missing fairness arm")?)?;
    let links = fixture::links(name)?;
    manifest.validate_against_profile(&links)?;
    Ok((manifest, hash, links))
}

pub(super) fn observe(metric: &Metric, seed: u64, control: bool) -> Result<Json, Error> {
    if control {
        return Err("no synthetic control for fairness".into());
    }
    let (manifest, hash, links) = inputs(metric)?;
    let (run, capture) = observed_seed(&manifest, &links, seed)?;
    let wire = run.stage2.per_host_window_wire.iter().map(|(&id, host)| {
        let w = host.split;
        object([
            ("host", Json::uint(id)),
            ("control_tx_bytes", Json::uint(w.control_tx_bytes)),
            ("payload_tx_bytes", Json::uint(w.payload_tx_bytes)),
            ("control_rx_bytes", Json::uint(w.control_rx_bytes)),
            ("payload_rx_bytes", Json::uint(w.payload_rx_bytes)),
        ])
    });
    let reads = run.opening_speed;
    let safety = run.safety;
    Ok(object([
        ("profile", Json::string(links.name)),
        ("seed", Json::uint(seed)),
        ("manifest_sha256", Json::string(hash)),
        ("trace_fingerprint", Json::string(run.trace_fingerprint)),
        ("trace_events", Json::uint(run.trace_events)),
        ("measurement", capture.json()),
        ("stage2_wire", Json::Array(wire.collect())),
        (
            "reads",
            object([
                ("eligible", Json::uint(reads.eligible_read_attempts)),
                ("verified", Json::uint(reads.verified_complete_reads)),
                (
                    "excluded_warmup",
                    Json::uint(reads.excluded_warmup_attempts),
                ),
                ("excluded_tail", Json::uint(reads.excluded_tail_attempts)),
                (
                    "ttfp_ns",
                    Json::Array(reads.ttfp_samples_ns.into_iter().map(Json::uint).collect()),
                ),
            ]),
        ),
        (
            "safety",
            object([
                (
                    "corrupt_accepted_count",
                    Json::uint(safety.corrupt_accepted_count),
                ),
                (
                    "storage_budget_violations",
                    Json::uint(safety.storage_budget_violations),
                ),
                (
                    "pinned_eviction_count",
                    Json::uint(safety.pinned_eviction_count),
                ),
                ("rule_violations", Json::uint(0)),
            ]),
        ),
    ]))
}

fn reads(input: &Json, manifest: &ScenarioManifest) -> Result<Json, Error> {
    let data = require_object(input, "reads")?;
    let count = |key| require_u64(data, key, "reads");
    let attempts = count("eligible")?;
    let verified = count("verified")?;
    let requests = &manifest.workload.as_ref().ok_or(GAP)?.requests;
    let times = require_array(require_field(data, "ttfp_ns", "reads")?, "ttfp_ns")?
        .iter()
        .map(|t| t.as_u64().ok_or(GAP))
        .collect::<Result<Vec<_>, _>>()?;
    if data.len() != 5
        || attempts != requests.len() as u64
        || verified > attempts
        || times.len() as u64 != verified
        || !times.is_sorted()
        || times
            .last()
            .is_some_and(|&t| t > manifest.windows.read_timeout.as_nanos())
        || count("excluded_warmup")? != 0
        || count("excluded_tail")? != 0
    {
        return Err(GAP.into());
    }
    let censored = is_percentile_censored(verified, attempts, 95);
    Ok(object([
        ("failed", Json::uint(attempts - verified)),
        ("ttfp_p95_censored", Json::Bool(censored)),
        (
            "ttfp_p95_ns",
            if censored {
                Json::Null
            } else {
                Json::opt_uint(nearest_rank_u64(&times, 95))
            },
        ),
        (
            "reason",
            if censored {
                Json::string("insufficient_completions")
            } else {
                Json::Null
            },
        ),
    ]))
}

fn activity(
    row: &BTreeMap<String, Json>,
    manifest: &ScenarioManifest,
    id: usize,
    bps: u64,
    departure: Option<u64>,
) -> Result<HostActivity, Error> {
    let start = manifest.windows.t_warm_ns();
    let end = manifest.windows.t_end_ns();
    let until = departure.unwrap_or(end);
    let at = InstantNs::from_nanos;
    let mut online = Vec::new();
    let mut cursor = start;
    for outage in &manifest.sleep_outages {
        let HostSelectionSpec::Explicit(hosts) = &outage.selection else {
            return Err(GAP.into());
        };
        if hosts.contains(&id) {
            if cursor < outage.sleep_at_ns.min(until) {
                online.push(at(cursor)..at(outage.sleep_at_ns.min(until)));
            }
            cursor = cursor.max(outage.sleep_at_ns + outage.duration_ns);
        }
    }
    if cursor < until {
        online.push(at(cursor)..at(until));
    }
    checked_activity(row, start, end, bps, online)
}

pub(in crate::compare::product) fn checked_activity(
    row: &BTreeMap<String, Json>,
    start: u64,
    end: u64,
    bps: u64,
    online: Vec<std::ops::Range<InstantNs>>,
) -> Result<HostActivity, Error> {
    let at = InstantNs::from_nanos;
    let spans = require_array(require_field(row, "upload_spans", "host")?, "upload_spans")?;
    if online.len() + spans.len() > MAX_SPANS_PER_HOST {
        return Err(GAP.into());
    }
    let mut uploads = Vec::new();
    let mut previous = 0;
    for span in spans {
        let [time, bytes] = require_array(span, "upload span")? else {
            return Err(GAP.into());
        };
        let time = time.as_u64().ok_or(GAP)?;
        let bytes = bytes.as_u64().ok_or(GAP)?;
        let finish = time
            .checked_add(serialization_delay_ns(bytes, bps).as_nanos())
            .ok_or(GAP)?;
        if bytes == 0
            || time < previous
            || finish < start
            || !online
                .iter()
                .any(|p| p.start <= at(time.max(start)) && at(finish) <= p.end)
        {
            return Err("[INVARIANT_FAIL] invalid sender timeline".into());
        }
        previous = finish;
        uploads.push(UploadSpan {
            start: at(time),
            bytes,
        });
    }
    Ok(HostActivity {
        start: at(start),
        end: at(end),
        online,
        uploads,
        peak_live_bytes: require_u64(row, "peak_live_bytes", "host")?,
        peak_durable_bytes: require_u64(row, "peak_durable_bytes", "host")?,
        truncated: false,
    })
}

pub(in crate::compare::product) fn checked_load(
    manifest: &ScenarioManifest,
    links: &LinkProfileConfig,
    id: usize,
    load: &Json,
    ingress_bytes: u64,
    pinned_count: u64,
) -> Result<Load, Error> {
    let spec = &manifest.hosts.honest_hosts[id];
    let cohort = spec.cohort.as_deref().ok_or(GAP)?;
    let (link, reach) = links.resolve_cohort(Some(cohort), None)?;
    let inbound = link.accepts_direct_inbound(reach) || link.accepts_tor_inbound(reach);
    let bps = link.access_link().uplink_bps;
    let participating = manifest
        .replication
        .as_ref()
        .ok_or(GAP)?
        .participating_hosts
        .contains(&id);
    let row = require_object(load, "host")?;
    let mut departure = None;
    for wave in &manifest.departures {
        let HostSelectionSpec::Explicit(hosts) = &wave.selection else {
            return Err(GAP.into());
        };
        if hosts.contains(&id) {
            departure = Some(wave.at_ns);
        }
    }
    let activity = activity(row, manifest, id, bps, departure)?;
    let window = Window::measure(&activity, bps, activity.start, activity.end)?;
    // Rebuild every F1 field, including eligibility, from the fixed roster,
    // power schedule, initial pins and independently metered wire charges.
    let host = Load {
        slot: Slot {
            cohort: cohort.into(),
            honest: true,
            participating,
            inbound,
            uplink_bps: bps,
            budget_bytes: spec.storage_budget_bytes,
        },
        activity,
        end_state: if departure.is_some() {
            HostState::Departed
        } else {
            HostState::Running
        },
        measured: window,
        ingress_bytes,
        pinned_count,
        pinned_evictions: require_u64(row, "pinned_evictions", "host")?,
    };
    if host.json(id as u64) != *load {
        return Err(format!("{GAP}: host {id}").into());
    }
    Ok(host)
}

fn host(
    manifest: &ScenarioManifest,
    links: &LinkProfileConfig,
    id: usize,
    load: &Json,
    wire: &Json,
) -> Result<Load, Error> {
    let split = require_object(wire, "stage2_wire")?;
    let w = |key| require_u64(split, key, "stage2_wire");
    let host = checked_load(
        manifest,
        links,
        id,
        load,
        w("control_rx_bytes")?
            .checked_add(w("payload_rx_bytes")?)
            .ok_or(GAP)?,
        u64::from(manifest.dataset.initial_holder_hosts().contains(&id)),
    )?;
    if split.len() != 5
        || w("host")? != id as u64
        || w("control_tx_bytes")?.checked_add(w("payload_tx_bytes")?)
            != Some(host.measured.egress_bytes)
    {
        return Err(format!("{GAP}: Stage 2 wire for host {id}").into());
    }
    Ok(host)
}

pub(super) struct Run {
    pub scores: Scores,
    pub trace: String,
    pub safety: Json,
    pub hash: String,
}

impl Run {
    pub fn check(metric: &Metric, seed: u64, input: Json) -> Result<(Self, Json), Error> {
        let (manifest, hash, links) = inputs(metric)?;
        let data = require_object(&input, "fairness")?;
        reject_unknown_keys(
            data,
            "fairness",
            &[
                "profile",
                "seed",
                "manifest_sha256",
                "trace_fingerprint",
                "trace_events",
                "measurement",
                "stage2_wire",
                "reads",
                "safety",
            ],
        )?;
        let field = |key| require_field(data, key, "fairness");
        let measurement = require_object(field("measurement")?, "measurement")?;
        let n = |key| require_u64(measurement, key, "measurement");
        let hosts = require_array(
            require_field(measurement, "per_host", "measurement")?,
            "per_host",
        )?;
        let wire = require_array(field("stage2_wire")?, "stage2_wire")?;
        if field("profile")?.as_str() != Some(&links.name)
            || field("seed")?.as_u64() != Some(seed)
            || field("manifest_sha256")?.as_str() != Some(&hash)
            || require_u64(data, "trace_events", "fairness")? == 0
            || measurement.len() != 7
            || hosts.len() != manifest.hosts.honest_hosts.len()
            || hosts.len() != wire.len()
            || n("t_warm_ns")? != manifest.windows.t_warm_ns()
            || n("t_end_ns")? != manifest.windows.t_end_ns()
        {
            return Err(GAP.into());
        }
        let hosts = hosts
            .iter()
            .zip(wire)
            .enumerate()
            .map(|(id, (load, wire))| host(&manifest, &links, id, load, wire))
            .collect::<Result<Vec<_>, _>>()?;
        let tx: u128 = hosts
            .iter()
            .map(|h| u128::from(h.measured.egress_bytes))
            .sum();
        let rx: u128 = hosts.iter().map(|h| u128::from(h.ingress_bytes)).sum();
        if tx != u128::from(n("honest_egress_bytes")?)
            || tx != u128::from(n("sender_only_bytes")?)
            || rx != u128::from(n("honest_ingress_bytes")?)
            || rx != u128::from(n("network_rx_bytes")?)
        {
            return Err(format!("{GAP}: community totals").into());
        }
        let (scores, diagnostics) = Scores::compute(&hosts)?;
        let results = reads(field("reads")?, &manifest)?;
        let run = Self {
            scores,
            trace: require_sha256_hex(data, "trace_fingerprint", "fairness")?,
            safety: field("safety")?.clone(),
            hash: super::digest(&input)?,
        };
        Ok((
            run,
            object([
                ("run", input),
                ("diagnostics", diagnostics),
                ("read_results", results),
            ]),
        ))
    }
}
