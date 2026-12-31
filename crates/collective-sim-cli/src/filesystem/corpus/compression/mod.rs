//! DPC-2: vary only content encoding. Keep the original personal-web
//! checkpoints, oracle, failures and request sequence as an exact prefix.

mod codec;
mod comparison;
pub(super) mod local;
pub(super) mod media;
pub(super) mod storage;
#[cfg(test)]
mod tests;

use std::fs;
use std::path::Path;

use super::gate::observations::{field, number};
use super::graph::{Objects, Profile};
use super::{Case, Error, Json, MIB, Workload, combined, hash, object, reads, ready};
use crate::filesystem::{COHORT, Links};
use crate::scorecard::SIMULATOR_VERSION;
pub(crate) use codec::Codec;
#[cfg(feature = "dpc-trial")]
pub(super) use codec::SIZE;
pub(super) use codec::{BOUNDS, Leaf};

pub(super) fn inputs(case: Case) -> Result<(Workload, String), Error> {
    inputs_with(case, super::Draw::default())
}

pub(super) fn inputs_with(case: Case, draw: super::Draw) -> Result<(Workload, String), Error> {
    let Case::PersonalWeb { tiny } = case else {
        return Err("DPC-2 requires a personal-web case".into());
    };
    let mut w = Workload::generate_with(case, draw)?;
    let original = hash(&w.json(case))?;
    media::append(&mut w, tiny)?;
    Ok((w, original))
}

pub(super) fn limits() -> Json {
    object([
        ("minimum_content_bytes", Json::uint(codec::MIN_INPUT as u64)),
        ("minimum_saved_bytes", Json::uint(codec::MIN_BYTES as u64)),
        (
            "minimum_saved_percent",
            Json::uint(codec::MIN_PERCENT as u64),
        ),
        ("middle_sample_bytes", Json::uint(codec::SAMPLE as u64)),
        (
            "dense_distinct_bytes",
            Json::uint(codec::DENSE_SYMBOLS as u64),
        ),
        (
            "max_raw_bytes",
            Json::uint(codec::BOUNDS.max_raw_object_bytes as u64),
        ),
        (
            "max_decoded_entity_bytes",
            Json::uint(codec::MAX_ENTITY as u64),
        ),
        ("max_trial_frame_bytes", Json::uint(codec::MAX_FRAME as u64)),
        ("max_window_bytes", Json::uint(MIB as u64)),
        ("max_links", Json::uint(codec::BOUNDS.max_links as u64)),
        (
            "compressed_length_prefix_bytes",
            Json::uint(codec::SIZE as u64),
        ),
        ("max_stored_expansion_bytes", Json::uint(0)),
        ("max_extra_requests", Json::uint(0)),
        ("max_wire_expansion_bytes", Json::uint(0)),
        ("p95_allowance_percent", Json::uint(comparison::P95_PERCENT)),
        ("p95_allowance_ns", Json::uint(comparison::P95_NS)),
    ])
}

fn arm(
    case: Case,
    w: &Workload,
    codec: Codec,
    seeds: &[u64],
    links: &Links,
) -> Result<Json, Error> {
    let policy = Profile::Compression(codec);
    let control = ready(combined::replayed(case, policy, w))?;
    if !control.report.passed {
        return Err(control.report.summary.into());
    }
    let storage = storage::measure(w, codec, &control.graphs)?;
    let profiles = reads::compression(case, seeds, links, w, control.graphs)?;
    Ok(object([
        ("codec", Json::string(codec.name())),
        ("settings", Json::string(codec.settings())),
        ("status", Json::string("verified")),
        ("control_sha256", Json::string(hash(&control.report.json)?)),
        ("control", control.report.json),
        ("storage", storage),
        ("profiles", profiles),
    ]))
}

pub(crate) fn execute(case: Case, seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let (w, original) = inputs(case)?;
    let workload = w.json(case);
    let fingerprint = hash(&workload)?;
    let links = Links::load()?;
    let pairing = object([
        ("fixture_sha256", Json::string(&fingerprint)),
        (
            "seeds",
            Json::Array(seeds.iter().copied().map(Json::uint).collect()),
        ),
        ("link_profiles", links.hashes()),
        ("cohort", Json::string(COHORT)),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
    ]);
    println!(
        "DPC-2 {} {fingerprint} (development evidence only)",
        case.name()
    );
    let mut arms = Vec::new();
    let mut failed = false;
    for codec in Codec::ALL {
        let (mut result, check) = match arm(case, &w, codec, seeds, &links) {
            Ok(result) => {
                let check = match arms.first() {
                    Some(base) => comparison::check(base, &result, seeds),
                    None => Ok(Json::Null),
                };
                (result, check)
            }
            Err(error) => (
                object([
                    ("codec", Json::string(codec.name())),
                    ("settings", Json::string(codec.settings())),
                ]),
                Err(error),
            ),
        };
        let Json::Object(ref mut fields) = result else {
            unreachable!()
        };
        match check {
            Ok(evidence) => {
                fields.insert("against_none".into(), evidence);
                let stored = number(field(&result, "storage")?, "retained_history_bytes")?;
                println!(
                    "{}: {stored} B retained; verified on direct and simulated Tor",
                    codec.name()
                );
            }
            Err(error) => {
                failed = true;
                eprintln!("{} disqualified: {error}", codec.name());
                fields.insert("status".into(), Json::string("disqualified"));
                fields.insert("reason".into(), Json::string(error.to_string()));
            }
        }
        arms.push(result);
    }
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("compression_experiment")),
            ("schema_version", Json::uint(1)),
            ("personal_web_sha256", Json::string(original)),
            ("fixture_sha256", Json::string(fingerprint)),
            ("workload", workload),
            ("personal_web_media", Json::string("seeded size controls")),
            (
                "mixed_media",
                Json::string("generated JPEG, FLAC and Motion JPEG"),
            ),
            ("pairing_sha256", Json::string(hash(&pairing)?)),
            ("pairing", pairing),
            ("encryption", Json::string("none")),
            ("metadata_compression", Json::string("none")),
            ("limits", limits()),
            ("duplicate_seed_trace_check", Json::Bool(true)),
            ("arms", Json::Array(arms)),
            ("simulation_checks_passed", Json::Bool(!failed)),
            ("scored", Json::Bool(false)),
            (
                "unmeasured",
                Json::Array(
                    [
                        "cpu",
                        "rss",
                        "disk_io",
                        "media_decode",
                        "repair_traffic",
                        "edit_transfer",
                    ]
                    .map(Json::string)
                    .into(),
                ),
            ),
        ]);
        fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to save '{}': {e}", path.display()))?;
    }
    if failed {
        return Err("one or more compression arms disqualified".into());
    }
    Ok(())
}
