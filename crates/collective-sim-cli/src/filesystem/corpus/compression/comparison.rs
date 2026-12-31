//! Development vetoes, not scorecard significance tests. Pair costs without
//! consulting any identifiers from the other encoding.

use super::super::gate::observations::{field, list, number, text};
use super::{Error, Json, codec::MIN_PERCENT, object};
use crate::filesystem::PROFILES;

pub(super) const P95_PERCENT: u64 = 5;
pub(super) const P95_NS: u64 = 1_000_000;

fn pairs<'a>(
    base: &'a Json,
    trial: &'a Json,
    key: &str,
) -> Result<impl Iterator<Item = (&'a Json, &'a Json)>, Error> {
    let (a, b) = (list(base, key)?, list(trial, key)?);
    if a.is_empty() || a.len() != b.len() {
        return Err(format!("incomplete paired {key}").into());
    }
    Ok(a.iter().zip(b))
}

fn savings(base: &Json, trial: &Json, key: &str) -> Result<bool, Error> {
    let (a, b) = (number(base, key)?, number(trial, key)?);
    if b > a {
        return Err(format!("{key} expanded: {a} -> {b}").into());
    }
    Ok(a != 0 && (a - b) * 100 >= a * MIN_PERCENT as u64)
}

fn network(base: &Json, trial: &Json) -> Result<Json, Error> {
    for (a, b) in pairs(base, trial, "operations")? {
        for key in [
            "target_index",
            "request_index",
            "phase",
            "operation",
            "outcome",
        ] {
            if field(a, key)? != field(b, key)? {
                return Err(format!("unpaired read {key}").into());
            }
        }
        if text(a, "outcome")? == "unsupported" {
            continue;
        }
        let costs = |row| field(field(row, "observation")?, "costs");
        let (before, after) = (costs(a)?, costs(b)?);
        if number(before, "useful_bytes")? != number(after, "useful_bytes")? {
            return Err("useful byte coverage changed".into());
        }
        savings(before, after, "object_requests")?;
        savings(before, after, "wire_bytes")?;
    }
    let mut cold = Vec::new();
    for (a, b) in pairs(base, trial, "summary")? {
        let (phase, op) = (text(a, "phase")?, text(a, "operation")?);
        if text(b, "phase")? != phase || text(b, "operation")? != op {
            return Err("unpaired compression timing".into());
        }
        match (field(a, "p95_ns")?, field(b, "p95_ns")?) {
            (Json::Null, Json::Null) => continue,
            (before, after) => {
                let limit = before.as_u64().ok_or("missing control p95")?;
                let limit = limit + (limit * P95_PERCENT).div_ceil(100) + P95_NS;
                if after.as_u64().is_none_or(|n| n > limit) {
                    return Err(format!("{phase} {op} exceeds {limit} ns p95 budget").into());
                }
            }
        }
        if phase == "one_shot"
            && field(b, "p95_censored")? == &Json::Bool(false)
            && savings(field(a, "costs")?, field(b, "costs")?, "wire_bytes")?
        {
            cold.push(Json::string(op));
        }
    }
    Ok(Json::Array(cold))
}

pub(super) fn check(base: &Json, trial: &Json, seeds: &[u64]) -> Result<Json, Error> {
    if text(base, "codec")? != "none" || text(base, "status")? != "verified" {
        return Err("missing verified identity control".into());
    }
    let mut smaller = Vec::new();
    for (a, b) in pairs(
        field(base, "storage")?,
        field(trial, "storage")?,
        "checkpoints",
    )? {
        if field(a, "id")? != field(b, "id")? || field(a, "status")? != field(b, "status")? {
            return Err("unpaired compression checkpoint".into());
        }
        if text(a, "status")? == "verified" {
            savings(a, b, "retained_history_bytes")?;
            if savings(a, b, "stored_bytes")? {
                smaller.push(field(a, "id")?.clone());
            }
        }
    }
    for (a, b) in pairs(
        field(base, "control")?,
        field(trial, "control")?,
        "checkpoints",
    )? {
        if field(a, "id")? != field(b, "id")? || field(a, "status")? != field(b, "status")? {
            return Err("unpaired compression history".into());
        }
        if text(a, "status")? == "unsupported" {
            continue;
        }
        if text(a, "build")? != text(b, "build")? {
            return Err("unpaired compression edit".into());
        }
        if text(a, "build")? == "incremental" {
            savings(field(a, "delta")?, field(b, "delta")?, "new_object_bytes")?;
            for key in ["data_bytes_encoded", "metadata_bytes_encoded"] {
                savings(field(a, "work")?, field(b, "work")?, key)?;
            }
        }
    }
    let mut observations = Vec::new();
    for (name, _) in PROFILES {
        let a = field(field(base, "profiles")?, name)?;
        let b = field(field(trial, "profiles")?, name)?;
        if field(a, "link_profile_sha256")? != field(b, "link_profile_sha256")?
            || list(a, "runs")?.len() != seeds.len()
        {
            return Err("unmatched link profile or seed count".into());
        }
        for ((a, b), &seed) in pairs(a, b, "runs")?.zip(seeds) {
            if number(a, "seed")? != seed || number(b, "seed")? != seed {
                return Err("unpaired compression seed".into());
            }
            let cold = network(a, b).map_err(|e| format!("{name} seed {seed}: {e}"))?;
            observations.push(object([
                ("profile", Json::string(name)),
                ("seed", Json::uint(seed)),
                ("cold_wire_margin_met", cold),
            ]));
        }
    }
    Ok(object([
        ("stored_margin_met", Json::Array(smaller)),
        ("network", Json::Array(observations)),
    ]))
}
