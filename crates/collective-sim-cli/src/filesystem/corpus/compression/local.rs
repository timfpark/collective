//! Process CPU and memory for one arm per invocation. Never mix these
//! observations into the logical fixture, simulated traces or control hash.

use std::collections::BTreeSet;

use collective_object::ObjectRef;

use super::super::Origin;
use super::super::benchmark::{measure, require_match};
use super::super::gate::observations::{field, number};
use super::{
    Case, Codec, Error, Json, Leaf, MIB, Profile, Workload, combined, hash, object, ready, storage,
};

pub(in crate::filesystem::corpus) const PEAK_BYTES: u64 = 768 * MIB as u64;
pub(in crate::filesystem::corpus) const CALL_US: u64 = 1_000;
pub(in crate::filesystem::corpus) const ENCODE_US_MIB: u64 = 50_000;
pub(in crate::filesystem::corpus) const DECODE_US_MIB: u64 = 20_000;
const SAVE_US: u64 = 20_000;
const SAVE_US_MIB: u64 = 150_000;

fn budget(failures: &mut Vec<String>, label: &str, timing: &Json, limit: u64) -> Result<(), Error> {
    // Nearest-rank p95 is the maximum for every supported repetition count.
    let cpu = field(timing, "cpu_us")?;
    if cpu.is_null() {
        return Ok(()); // No getrusage: disqualify once at the process gate.
    }
    let max = number(cpu, "max")?;
    if max > limit {
        failures.push(format!("{label}: {max} us CPU exceeds {limit} us"));
    }
    Ok(())
}

pub(in crate::filesystem::corpus) fn run(
    w: &Workload,
    case: Case,
    codec: Codec,
    repeats: usize,
) -> Result<(Json, Vec<String>), Error> {
    let profile = Profile::Compression(codec);
    let control = ready(combined::replayed(case, profile, w))?;
    if !control.report.passed {
        return Err(control.report.summary.into());
    }
    let mut failures = Vec::new();
    let mut editions: Vec<Option<combined::Edition>> = Vec::new();
    let mut seen = BTreeSet::new();
    let mut saves = Vec::new();
    let mut content = Vec::new();
    for (c, graph) in w.checkpoints.iter().zip(&control.graphs) {
        let Some(graph) = graph else {
            saves.push(object([
                ("id", Json::string(c.id)),
                ("status", Json::string("unsupported")),
            ]));
            editions.push(None);
            continue;
        };
        let bytes = c.inventory.bytes;
        let (edition, save) = measure::repeat(
            repeats,
            "logical_bytes",
            bytes,
            || match c.origin {
                Origin::Change(parent, edit) => ready(
                    editions[parent]
                        .as_ref()
                        .ok_or("missing compression benchmark parent")?
                        .edit(edit, w.draw.data),
                ),
                _ => combined::Edition::import(profile, &c.image, true),
            },
            |edition| require_match(graph, &edition.graph),
        )?;
        let limit = SAVE_US + (bytes * SAVE_US_MIB).div_ceil(MIB as u64);
        budget(&mut failures, c.id, &save, limit)?;
        saves.push(object([
            ("id", Json::string(c.id)),
            ("status", Json::string("verified")),
            (
                "incremental",
                Json::Bool(matches!(c.origin, Origin::Change(..))),
            ),
            ("cpu_limit_us", Json::uint(limit)),
            ("measurement", save),
        ]));
        editions.push(Some(edition));

        for item in storage::items(c, graph)? {
            if !seen.insert(item.cid.clone()) {
                continue;
            }
            let bytes = item.leaf.bytes();
            let count = bytes.len() as u64;
            let raw = &graph.objects[&item.cid];
            let reference = ObjectRef::public(item.cid.clone());
            let (encoded, encode) = measure::repeat(
                repeats,
                "content_bytes",
                count,
                || codec.encode(item.leaf),
                |attempt| {
                    if attempt.raw != **raw {
                        return Err("measured encoding differs from published leaf".into());
                    }
                    Ok(())
                },
            )?;
            let (_, decode) = measure::repeat(
                repeats,
                "content_bytes",
                count,
                || {
                    Ok(match item.leaf {
                        Leaf::Inline(_) => codec
                            .file(&reference, raw)?
                            .inline_bytes()
                            .ok_or("expected inline file")?
                            .to_vec(),
                        Leaf::Data(_) => codec.data(&reference, raw)?.as_bytes().to_vec(),
                    })
                },
                |actual| {
                    if actual != bytes {
                        return Err("benchmark content mismatch".into());
                    }
                    Ok(())
                },
            )?;
            let limit = |rate: u64| CALL_US + (count * rate).div_ceil(MIB as u64);
            budget(
                &mut failures,
                &format!("{} encode", item.path),
                &encode,
                limit(ENCODE_US_MIB),
            )?;
            budget(
                &mut failures,
                &format!("{} decode", item.path),
                &decode,
                limit(DECODE_US_MIB),
            )?;
            content.push(object([
                ("id", Json::string(c.id)),
                ("path", Json::string(item.path)),
                ("cid", Json::string(item.cid.to_text())),
                ("decision", Json::string(encoded.decision)),
                ("encode_cpu_limit_us", Json::uint(limit(ENCODE_US_MIB))),
                ("decode_cpu_limit_us", Json::uint(limit(DECODE_US_MIB))),
                ("encode", encode),
                ("verified_decode", decode),
            ]));
        }
    }
    match measure::peak_rss_bytes()? {
        None => failures.push("unsupported process CPU and RSS counters".into()),
        Some(peak) if peak > PEAK_BYTES => {
            failures.push(format!("process RSS {peak} > {PEAK_BYTES}"))
        }
        _ => {}
    }
    let report = object([
        ("settings", Json::string(codec.settings())),
        ("control_sha256", Json::string(hash(&control.report.json)?)),
        ("rss_limit_bytes", Json::uint(PEAK_BYTES)),
        ("saves", Json::Array(saves)),
        ("unique_content", Json::Array(content)),
        (
            "resource_failures",
            Json::Array(failures.iter().map(Json::string).collect()),
        ),
        ("resource_gate_passed", Json::Bool(failures.is_empty())),
    ]);
    Ok((report, failures))
}
