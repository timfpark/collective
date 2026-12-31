//! One arm per process: peak RSS is a lifetime high-water mark. Keep machine
//! counters out of network slots and draft objects out of temporary files.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use chacha20::ChaCha20Rng;
use collective_object::{Cid, EncodedObject, ObjectRef};
use collective_storage::LocalStoreError;
use hpke::{Kem, rand_core::SeedableRng};

use super::super::benchmark::{disk, measure};
use super::super::compression::local::{CALL_US, DECODE_US_MIB, ENCODE_US_MIB, PEAK_BYTES};
use super::super::compression::storage;
use super::super::gate::observations::{field, number};
use super::super::graph::Graph;
use super::super::{Answer, Draw, build_fingerprint, ready};
use super::{Arm, Files, Inputs, Json, MIB, Policy, Result, Trial, count, object};
use crate::evidence::save;
use crate::recipient::benchmark::{CPU_LIMIT_US, WALL_LIMIT_NS};
use crate::recipient::envelope;

const REPEATS: usize = 3;

pub(super) fn limits() -> Json {
    object([
        ("warmups", Json::uint(1)),
        ("samples", count(REPEATS)),
        ("process_rss_bytes", Json::uint(PEAK_BYTES)),
        ("content_base_cpu_us", Json::uint(CALL_US)),
        ("encode_cpu_us_mib", Json::uint(ENCODE_US_MIB)),
        ("decode_cpu_us_mib", Json::uint(DECODE_US_MIB)),
        ("envelope_cpu_us", Json::uint(CPU_LIMIT_US)),
        ("envelope_wall_ns", Json::uint(WALL_LIMIT_NS)),
    ])
}

fn peak(timing: &Json, counter: &str) -> Result<u64> {
    // Nearest-rank p95 is the maximum of the three post-warmup samples.
    number(field(timing, counter)?, "max")
}

pub(super) fn grant<K: Kem>(
    action: &str,
    target: &ObjectRef,
    cards: &[K::PublicKey],
    reader: &K::PrivateKey,
    seed: u64,
    expected: &EncodedObject,
) -> Result<Json> {
    let n = cards.len() as u64;
    let (_, create) = measure::repeat(
        REPEATS,
        "slots",
        n,
        || {
            let slots = envelope::wrap::<K>(target, cards, &mut ChaCha20Rng::seed_from_u64(seed))?;
            envelope::encode(target.cid(), slots)
        },
        |object| {
            if object != expected {
                return Err("measured grant differs from simulation".into());
            }
            Ok(())
        },
    )?;
    let (_, open) = measure::repeat(
        REPEATS,
        "slots",
        n,
        || envelope::scan::<K>(expected.cid(), expected.raw_bytes(), reader),
        |(result, attempts)| {
            if result.as_ref() != Some(target) || *attempts != cards.len() {
                return Err("incorrect measured grant opening".into());
            }
            Ok(())
        },
    )?;
    let mut passed = true;
    for timing in [&create, &open] {
        passed &=
            peak(timing, "cpu_us")? <= CPU_LIMIT_US && peak(timing, "wall_ns")? <= WALL_LIMIT_NS;
    }
    Ok(object([
        ("action", Json::string(action)),
        ("slots", Json::uint(n)),
        ("create", create),
        ("open", open),
        ("within_budget", Json::Bool(passed)),
    ]))
}

fn content(
    input: &Inputs,
    graphs: &[Option<Graph>],
    files: &Files,
    policy: Policy,
) -> Result<(Json, bool)> {
    let mut rng = collective_runtime::ChaCha20Rng::from_seed_u64(544)
        .derive_crypto_stream(&format!("dpc-5/local/{}", policy.codec.name()));
    let mut seen = BTreeSet::new();
    let mut samples = Vec::new();
    let mut passed = true;
    for (i, (c, graph)) in input.w.checkpoints.iter().zip(graphs).enumerate() {
        let Some(graph) = graph else { continue };
        let frame = files.frames[i].as_ref().ok_or("missing local frame")?;
        for item in storage::items(c, graph)? {
            let reference = &frame.refs[&item.cid];
            if !seen.insert(reference.cid()) {
                continue;
            }
            let raw = &files.objects[reference.cid()];
            let bytes = item.leaf.bytes();
            let n = bytes.len() as u64;
            let (encoded, encode) = measure::repeat(
                REPEATS,
                "content_bytes",
                n,
                || policy.encode(item.leaf, &mut rng),
                |obj| {
                    if obj.raw.len() != raw.len()
                        || (!policy.private && obj.raw != **raw)
                        || policy.content(&obj.reference, &obj.raw, item.leaf)? != bytes
                    {
                        return Err("measured content differs from trial".into());
                    }
                    Ok(())
                },
            )?;
            let (_, decode) = measure::repeat(
                REPEATS,
                "content_bytes",
                n,
                || policy.content(reference, raw, item.leaf),
                |out| {
                    if out != bytes {
                        return Err("incorrect measured decode".into());
                    }
                    Ok(())
                },
            )?;
            let limit = |rate: u64| CALL_US + (n * rate).div_ceil(MIB as u64);
            let within = peak(&encode, "cpu_us")? <= limit(ENCODE_US_MIB)
                && peak(&decode, "cpu_us")? <= limit(DECODE_US_MIB);
            passed &= within;
            samples.push(object([
                ("checkpoint", Json::string(c.id)),
                ("decision", Json::string(encoded.decision)),
                ("bytes", Json::uint(n)),
                ("encode", encode),
                ("decode", decode),
                ("within_budget", Json::Bool(within)),
            ]));
        }
    }
    if samples.len() != files.body.len() {
        return Err("missing measured content".into());
    }
    Ok((Json::Array(samples), passed))
}

/// Time a complete application open, including credential import and a
/// fresh slot scan. Keep the oracle comparison outside the timed interval.
fn opens(trial: &Trial) -> Result<Json> {
    let mut reads = Vec::new();
    let input = &trial.input;
    for (id, op) in [
        ("correction", "blog_post"),
        ("album", "album_listing"),
        ("music", "music_playback"),
        ("video", "video_boundary"),
        ("mixed", "large_document"),
        (super::fixture::REVOKED, "photo_read"),
    ] {
        let request = input
            .w
            .requests
            .iter()
            .find(|r| {
                input.w.checkpoints[r.target].id == id
                    && input.case.operation(r) == op
                    && r.fault.is_none()
            })
            .ok_or("missing local read probe")?;
        let pin = trial.citation(request)?;
        let (unit, useful) = match &request.expected {
            Answer::Bytes(b) => ("bytes", b.len()),
            Answer::Listing(n, _) => ("names", *n),
            _ => return Err("unexpected local probe".into()),
        };
        let (_, timing) = measure::repeat(
            REPEATS,
            unit,
            useful as u64,
            || {
                let root = if trial.arm.policy().private {
                    trial
                        .grants
                        .open(trial.arm.recipients, pin, &trial.objects[pin])?
                } else {
                    ObjectRef::public(pin.clone())
                };
                ready(trial.arm.policy().answer(
                    root,
                    &request.path,
                    &request.op,
                    async |cid: &Cid| {
                        trial
                            .objects
                            .get(cid)
                            .cloned()
                            .ok_or(LocalStoreError::UnavailableLocally)
                    },
                    || {},
                ))
            },
            |answer| {
                if answer != &request.expected {
                    return Err("incorrect local application read".into());
                }
                Ok(())
            },
        )?;
        reads.push(object([
            ("checkpoint", Json::string(id)),
            ("operation", Json::string(op)),
            ("measurement", timing),
        ]));
    }
    Ok(Json::Array(reads))
}

struct ResidentMeasurements {
    fixture: Json,
    policy: Json,
    arm: Json,
    cpu_and_wall_passed: bool,
    disk: disk::Proxies,
}

/// Return only observations and ordered lengths so neither the inputs nor
/// the archive overlaps the proxy's independent write and readback buffers.
fn measure_arm(arm: Arm) -> Result<ResidentMeasurements> {
    let input = Arc::new(Inputs::new(false, Draw::default())?);
    let policy = arm.policy();
    let graphs = input.public(arm.codec)?;
    let files = Files::build(&input, &graphs, policy)?;
    let (leaves, content_ok) = content(&input, &graphs, &files, policy)?;
    drop(graphs);
    let trial = Trial::build(arm, &input, &files, true)?;
    let reads = opens(&trial)?;
    let sizes = trial
        .steps
        .iter()
        .flat_map(|s| &s.new)
        .map(|cid| trial.objects[cid].len())
        .collect();
    let grants = trial.grants.benchmark;
    let mut cpu_and_wall_passed = content_ok;
    for grant in &grants {
        cpu_and_wall_passed &= field(grant, "within_budget")?
            .as_bool()
            .ok_or("invalid grant budget result")?;
    }
    let mut disk = disk::Proxies::default();
    Ok(ResidentMeasurements {
        fixture: input.fingerprint.clone(),
        policy: object([
            ("codec", Json::string(arm.codec.name())),
            ("private", Json::Bool(policy.private)),
            ("leaves", leaves),
            ("within_budget", Json::Bool(content_ok)),
        ]),
        arm: object([
            ("arm", arm.json()),
            ("storage_sha256", Json::string(super::hash(&trial.storage)?)),
            ("content_index", count(0)),
            ("disk_index", disk.register(sizes)?),
            ("grants", Json::Array(grants)),
            ("application_opens", reads),
            ("cpu_and_wall_passed", Json::Bool(cpu_and_wall_passed)),
        ]),
        cpu_and_wall_passed,
        disk,
    })
}

fn peak_rss() -> Result<u64> {
    measure::peak_rss_bytes()?.ok_or_else(|| "missing process CPU/RSS counters".into())
}

fn resource_gate_passed(cpu_and_wall_passed: bool, peak: u64) -> bool {
    cpu_and_wall_passed && (1..=PEAK_BYTES).contains(&peak)
}

pub(super) fn run(arm: Arm, hardware: &str, output: &Path) -> Result<()> {
    if output.try_exists()? {
        return Err("use a new local evidence path".into());
    }
    let resident = measure_arm(arm)?;
    let before_io = peak_rss()?;
    let disk = resident.disk.run(REPEATS)?;
    let peak = peak_rss()?;
    let passed = resource_gate_passed(resident.cpu_and_wall_passed, peak);
    let report = object([
        ("kind", Json::string("dpc_benchmark")),
        ("schema_version", Json::uint(1)),
        ("build", build_fingerprint()?),
        ("hardware", Json::string(hardware)),
        ("fixture", resident.fixture),
        ("limits", limits()),
        ("policies", Json::Array(vec![resident.policy])),
        ("arms", Json::Array(vec![resident.arm])),
        ("temporary_io", disk),
        ("process_peak_before_io_bytes", Json::uint(before_io)),
        ("process_peak_rss_bytes", Json::uint(peak)),
        ("resource_gate_passed", Json::Bool(passed)),
        ("security_review", super::review()),
        ("recommendation", Json::string("blocked")),
    ]);
    save(output, &report.to_canonical_pretty()?)?;
    println!(
        "DPC-5 local {}: peak {peak} B; resource gate {passed}; recommendation blocked",
        arm.id()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dpc_local_requires_valid_peak_and_passing_timings() {
        assert!(resource_gate_passed(true, PEAK_BYTES));
        assert!(!resource_gate_passed(true, PEAK_BYTES + 1));
        assert!(!resource_gate_passed(true, 0));
        assert!(!resource_gate_passed(false, PEAK_BYTES / 2));
    }
}
