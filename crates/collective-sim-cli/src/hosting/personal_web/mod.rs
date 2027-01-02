//! HE-11. Keep three different denominators: scheduled payload over a month,
//! verified paths through small complete graphs, and sampled leaf requests.
//! None validates a projection from one workload to another.

pub(crate) mod accounting;
pub(crate) mod bounded;
pub(crate) mod coverage;
pub(crate) mod month;
#[cfg(test)]
mod tests;
pub(crate) mod workload;

use std::collections::BTreeMap;
use std::path::Path;

use collective_sim::OperationWireTelemetry as Wire;

use crate::config::{LinkProfileConfig, LoadedLinkProfile};
use crate::suite::SuiteTier;

use super::plan::MAX_STEPS;
use super::scale::reads;
use super::{Error, Json, SIMULATOR_VERSION, object, sha256_hex};
use accounting::{PHASES, REJECTION, wire_json};
use workload::*;

const MAX_REPORT_BYTES: usize = 16 << 20;

fn digest(value: &Json) -> Result<String, Error> {
    Ok(sha256_hex(value.to_canonical_compact()?.as_bytes()))
}

fn samples(seed: u64, profile: &LinkProfileConfig, paired: &mut Vec<Json>) -> Result<Json, Error> {
    let mut rows = BTreeMap::new();
    let mut devices = [Wire::default(); N];
    let (mut attempts, mut verified, mut useful, mut stored, mut logical) = (0, 0, 0, 0, 0);
    for (c, item) in COLLECTIONS.iter().enumerate() {
        let source = partner(c);
        let sample = reads::sample_archive(
            item.initial_bytes,
            item.sample_leaf_bytes,
            DEVICES[source].config(profile, reads::BUDGET)?,
            DEVICES[LAPTOP].config(profile, 0)?,
            seed,
        )?;
        paired.push(Json::string(sample.schedule_sha256));
        devices[source] = devices[source].saturating_add(sample.source);
        devices[LAPTOP] = devices[LAPTOP].saturating_add(sample.readers);
        attempts += sample.requests;
        verified += sample.verified;
        useful += sample.verified * item.sample_leaf_bytes;
        stored += sample.stored;
        logical += item.initial_bytes;
        rows.insert(
            item.name.into(),
            object([
                ("logical_bytes", Json::uint(item.initial_bytes)),
                ("leaf_bytes", Json::uint(item.sample_leaf_bytes)),
                ("read_attempts", Json::uint(sample.requests)),
                (
                    "devices",
                    object([
                        (DEVICES[source].name, wire_json(sample.source)),
                        (DEVICES[LAPTOP].name, wire_json(sample.readers)),
                    ]),
                ),
                ("sample", sample.row),
            ]),
        );
    }
    let partner = devices[PARTNER_A].saturating_add(devices[PARTNER_B]);
    let wire = partner.saturating_add(devices[LAPTOP]);
    if wire.tx_bytes != wire.rx_bytes || verified != 4 * C as u64 {
        return Err("unreconciled personal web samples".into());
    }
    Ok(object([
        ("status", Json::string("exact")),
        (
            "scope",
            Json::string("four_known_leaf_cids_per_initial_collection"),
        ),
        ("whole_graph_projection", Json::Null),
        ("collections", Json::Object(rows)),
        (
            "aggregate",
            object([
                ("logical_bytes", Json::uint(logical)),
                ("sample_storage_bytes", Json::uint(stored)),
                ("read_attempts", Json::uint(attempts)),
                ("verified_requests", Json::uint(verified)),
                ("verified_payload_bytes", Json::uint(useful)),
                ("reads", wire_json(wire)),
                (
                    "devices",
                    object(std::array::from_fn::<_, N, _>(|i| {
                        (DEVICES[i].name, wire_json(devices[i]))
                    })),
                ),
                (
                    "households",
                    object([
                        ("sam", wire_json(devices[LAPTOP])),
                        ("maya", wire_json(partner)),
                    ]),
                ),
            ]),
        ),
    ]))
}

fn pass(work: &Workload, profile: &LinkProfileConfig, seed: u64) -> Result<(String, Json), Error> {
    let mut paired = Vec::new();
    let sampled = samples(seed, profile, &mut paired)?;
    let mut policies = BTreeMap::new();
    for k in TARGETS {
        let mut months = BTreeMap::new();
        for window in WINDOWS {
            let month = work.month(seed, profile, k, window)?;
            if let Some(inventory) = &month.inventory {
                paired.push(Json::string(&inventory.schedule_sha256));
            }
            months.insert(window.name.into(), month.json());
        }
        let small = bounded::run(seed, profile, k)?;
        paired.push(small.payload.clone());
        policies.insert(
            format!("copies_{k}"),
            object([
                ("desired_copies", Json::uint(k.into())),
                ("desired_domains", Json::uint(HOMES.len() as u64)),
                ("months", Json::Object(months)),
                ("bounded_device_loss", small.json()),
            ]),
        );
    }
    Ok((
        digest(&Json::Array(paired))?,
        object([
            ("sampled_reads", sampled),
            ("policies", Json::Object(policies)),
        ]),
    ))
}

fn unsupported() -> Json {
    object([
        ("status", Json::string("unsupported")),
        ("reason", Json::string(REJECTION)),
        (
            "phases",
            object(PHASES.map(|name| {
                (
                    name,
                    object([("tx_bytes", Json::Null), ("rx_bytes", Json::Null)]),
                )
            })),
        ),
        ("physical_durable_byte_ns", Json::Null),
        ("uplink_queue_wait_ns", Json::Null),
        ("verified_availability", Json::Null),
        ("recovery_ns", Json::Null),
    ])
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let work = Workload::new()?;
    let mut profiles = BTreeMap::new();
    let mut matched = BTreeMap::new();
    for &name in SuiteTier::Full.required_profiles() {
        let profile = LoadedLinkProfile::from_path(
            &Path::new("scenarios/profiles").join(format!("{name}.json")),
        )?;
        if profile.config.name != name {
            return Err(format!("expected personal web profile {name}").into());
        }
        let mut runs = Vec::new();
        for &seed in seeds {
            let run =
                || pass(&work, &profile.config, seed).map_err(|e| format!("{name}/{seed}: {e}"));
            let first = run()?;
            if first != run()? {
                return Err(format!("personal web replay mismatch: {name}/{seed}").into());
            }
            let (paired, result) = first;
            if matched
                .insert(seed, paired.clone())
                .is_some_and(|old| old != paired)
            {
                return Err(format!("unmatched personal web inputs: {name}/{seed}").into());
            }
            let replay = digest(&result)?;
            println!("{name} seed {seed}: replayed {replay}");
            runs.push(object([
                ("seed", Json::uint(seed)),
                ("paired_schedule_sha256", Json::string(paired)),
                ("replay_sha256", Json::string(replay)),
                ("result", result),
            ]));
        }
        profiles.insert(
            name.into(),
            object([
                ("link_profile_sha256", Json::string(profile.sha256)),
                (
                    "cohorts",
                    object(DEVICES.map(|d| (d.name, Json::string(d.cohort(name))))),
                ),
                ("whole_graph_projection", Json::Null),
                ("monthly_whole_graph", unsupported()),
                ("runs", Json::Array(runs)),
            ]),
        );
    }
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("personal_web_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("input_sha256", Json::string(work.input_sha256)),
            ("inputs", work.inputs),
            ("calibrated_estimates", Json::Array(Vec::new())),
            (
                "limits",
                object([
                    ("max_steps_per_pass", Json::uint(MAX_STEPS)),
                    ("small_disk_bytes", Json::uint(bounded::BUDGET)),
                    ("sample_source_bytes", Json::uint(reads::BUDGET)),
                    ("max_report_bytes", Json::uint(MAX_REPORT_BYTES as u64)),
                ]),
            ),
            ("profiles", Json::Object(profiles)),
        ]);
        let mut bytes = report.to_canonical_compact()?;
        bytes.push('\n');
        if bytes.len() > MAX_REPORT_BYTES {
            return Err("oversized personal web report".into());
        }
        std::fs::write(path, bytes)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    Ok(())
}
