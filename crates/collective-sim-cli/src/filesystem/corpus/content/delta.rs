//! Private minus public, within one workload. Never pool profiles or use
//! simulator time to estimate processor cost.

use std::collections::BTreeMap;

use super::super::gate::observations::{field, list, number};
use super::{Error, Json, object};
use crate::json::JsonNumber;
use crate::read_sim::PROFILES;
use crate::suite::DEFAULT_PR_SMOKE_SEEDS;

fn difference(base: &Json, trial: &Json, key: &str) -> Result<Json, Error> {
    let (a, b) = (field(base, key)?, field(trial, key)?);
    if let (Some(before), Some(after)) = (a.as_u64(), b.as_u64()) {
        let change = i128::from(after) - i128::from(before);
        return Ok(Json::Number(JsonNumber::Int(change.try_into()?)));
    }
    match (a.as_f64(), b.as_f64()) {
        (Some(before), Some(after)) => Ok(Json::float(after - before)),
        _ if a.is_null() && b.is_null() => Ok(Json::Null),
        _ => Err(format!("unpaired content metric {key}").into()),
    }
}

fn rows(
    base: &Json,
    trial: &Json,
    compare: impl Fn(&Json, &Json) -> Result<Json, Error>,
) -> Result<Json, Error> {
    let a = base.as_object().ok_or("missing control rows")?;
    let b = trial.as_object().ok_or("missing private rows")?;
    if a.is_empty() || a.keys().ne(b.keys()) {
        return Err("unpaired content operations".into());
    }
    let mut result = BTreeMap::new();
    for (key, before) in a {
        result.insert(key.clone(), compare(before, &b[key])?);
    }
    Ok(Json::Object(result))
}

fn counters(base: &Json, trial: &Json) -> Result<Json, Error> {
    let mut result = BTreeMap::new();
    for key in base.as_object().ok_or("missing content counters")?.keys() {
        result.insert(key.clone(), difference(base, trial, key)?);
    }
    Ok(Json::Object(result))
}

pub(super) fn storage(base: &Json, trial: &Json) -> Result<Json, Error> {
    rows(base, trial, |a, b| {
        for key in [
            "objects",
            "visible_links",
            "reference_occurrences",
            "envelope_bytes",
            "codec_bytes",
        ] {
            if number(a, key)? != number(b, key)? {
                return Err(format!("content layout changed: {key}").into());
            }
        }
        let references = number(b, "reference_key_bytes")? + number(b, "key_length_bytes")?;
        let framing = number(b, "nonce_bytes")?
            + number(b, "authentication_tag_bytes")?
            + number(b, "commitment_tag_bytes")?;
        if number(b, "entity_bytes")? != number(a, "entity_bytes")? + references
            || number(b, "raw_bytes")? != number(a, "raw_bytes")? + references + framing
        {
            return Err("private framing does not reconcile with stored bytes".into());
        }
        counters(a, b)
    })
}

pub(super) fn local(base: &Json, trial: &Json) -> Result<Json, Error> {
    rows(base, trial, |a, b| {
        let (before, after) = (field(a, "timing")?, field(b, "timing")?);
        if number(before, "units_per_operation")? != number(after, "units_per_operation")?
            || list(before, "samples")?.len() != list(after, "samples")?.len()
        {
            return Err("unpaired local content samples".into());
        }
        // Lifetime peak RSS includes earlier operations. Keep the original
        // readings in each arm, not a misleading incremental allocation.
        Ok(object([
            (
                "cpu_ns_per_useful_byte",
                difference(a, b, "cpu_ns_per_useful_byte")?,
            ),
            ("wall_ns_p95", difference(a, b, "wall_ns_p95")?),
            (
                "useful_bytes_per_second",
                difference(before, after, "units_per_second")?,
            ),
        ]))
    })
}

pub(super) fn simulated(base: &Json, trial: &Json) -> Result<Json, Error> {
    let mut profiles = BTreeMap::new();
    for (name, _) in PROFILES {
        let (before, after) = (list(base, name)?, list(trial, name)?);
        if before.len() != DEFAULT_PR_SMOKE_SEEDS.len() || before.len() != after.len() {
            return Err("incomplete content seed set".into());
        }
        let mut deltas = Vec::new();
        for ((a, b), seed) in before.iter().zip(after).zip(DEFAULT_PR_SMOKE_SEEDS) {
            if number(a, "seed")? != seed || number(b, "seed")? != seed {
                return Err("unpaired content seed".into());
            }
            let observations = rows(
                field(field(a, "run")?, "observations")?,
                field(field(b, "run")?, "observations")?,
                |a, b| {
                    for key in ["useful_bytes", "verified_objects", "requests"] {
                        if number(a, key)? != number(b, key)? {
                            return Err(format!("unpaired content traffic: {key}").into());
                        }
                    }
                    counters(a, b)
                },
            )?;
            deltas.push(object([
                ("seed", Json::uint(seed)),
                ("observations", observations),
            ]));
        }
        profiles.insert(name.to_owned(), Json::Array(deltas));
    }
    Ok(Json::Object(profiles))
}
