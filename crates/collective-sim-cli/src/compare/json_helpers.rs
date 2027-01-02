//! Strict JSON extraction, schema-key validation, and per-seed array parsing
//! helpers shared across threshold and scorecard report parsers.

use std::collections::BTreeMap;

use crate::json::JsonValue;
use crate::scorecard::{RatioPair, RatioPairU128};

use super::CompareError;
use super::exact::DecimalBound;

pub(super) fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(super) fn require_object<'a>(
    val: &'a JsonValue,
    ctx: &str,
) -> Result<&'a BTreeMap<String, JsonValue>, CompareError> {
    val.as_object().ok_or_else(|| {
        CompareError::invalid(format!("{ctx}: expected object, found {}", val.type_name()))
    })
}

pub(super) fn require_array<'a>(
    val: &'a JsonValue,
    ctx: &str,
) -> Result<&'a [JsonValue], CompareError> {
    val.as_array().ok_or_else(|| {
        CompareError::invalid(format!("{ctx}: expected array, found {}", val.type_name()))
    })
}

pub(super) fn require_field<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a JsonValue, CompareError> {
    obj.get(key)
        .ok_or_else(|| CompareError::invalid(format!("{ctx}: missing required field '{key}'")))
}

pub(super) fn reject_unknown_keys(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
    allowed: &[&str],
) -> Result<(), CompareError> {
    for key in obj.keys() {
        if !allowed.iter().any(|a| a == key) {
            return Err(CompareError::invalid(format!(
                "{ctx}: unknown field '{key}'"
            )));
        }
    }
    Ok(())
}

pub(super) fn require_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a str, CompareError> {
    let val = require_field(obj, key, ctx)?;
    val.as_str().ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}.{key}: expected string, found {}",
            val.type_name()
        ))
    })
}

pub(super) fn require_non_empty_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a str, CompareError> {
    let s = require_str(obj, key, ctx)?;
    if s.trim().is_empty() {
        return Err(CompareError::invalid(format!(
            "{ctx}.{key}: must not be empty"
        )));
    }
    Ok(s)
}

pub(super) fn optional_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<&'a str>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_str().map(Some).ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}.{key}: expected string, found {}",
                val.type_name()
            ))
        }),
    }
}

pub(super) fn optional_non_empty_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<&'a str>, CompareError> {
    match optional_str(obj, key, ctx)? {
        None => Ok(None),
        Some(s) if s.trim().is_empty() => Err(CompareError::invalid(format!(
            "{ctx}.{key}: must not be empty when present"
        ))),
        Some(s) => Ok(Some(s)),
    }
}

pub(super) fn require_sha256_hex(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<String, CompareError> {
    let s = require_str(obj, key, ctx)?;
    if !is_sha256_hex(s) {
        return Err(CompareError::invalid(format!(
            "{ctx}.{key}: expected 64-character lowercase hex SHA-256 digest"
        )));
    }
    Ok(s.to_owned())
}

pub(super) fn optional_sha256_map(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<BTreeMap<String, String>>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let mctx = format!("{ctx}.{key}");
            let mobj = require_object(val, &mctx)?;
            let mut out = BTreeMap::new();
            for (k, v) in mobj {
                let s = v.as_str().ok_or_else(|| {
                    CompareError::invalid(format!("{mctx}.{k}: expected hex string"))
                })?;
                if !is_sha256_hex(s) {
                    return Err(CompareError::invalid(format!(
                        "{mctx}.{k}: expected 64-character lowercase hex SHA-256 digest"
                    )));
                }
                out.insert(k.clone(), s.to_owned());
            }
            Ok(Some(out))
        }
    }
}

pub(super) fn require_u64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<u64, CompareError> {
    let val = require_field(obj, key, ctx)?;
    val.as_u64().ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}.{key}: expected non-negative integer, found {}",
            val.type_name()
        ))
    })
}

pub(super) fn optional_u64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<u64>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_u64().map(Some).ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}.{key}: expected non-negative integer, found {}",
                val.type_name()
            ))
        }),
    }
}

pub(super) fn require_bool(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<bool, CompareError> {
    let val = require_field(obj, key, ctx)?;
    val.as_bool().ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}.{key}: expected boolean, found {}",
            val.type_name()
        ))
    })
}

pub(super) fn optional_bool(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<bool>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_bool().map(Some).ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}.{key}: expected boolean, found {}",
                val.type_name()
            ))
        }),
    }
}

pub(super) fn require_finite_f64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<f64, CompareError> {
    let val = require_field(obj, key, ctx)?;
    let num = val.as_f64().ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}.{key}: expected finite number, found {}",
            val.type_name()
        ))
    })?;
    if !num.is_finite() {
        return Err(CompareError::invalid(format!(
            "{ctx}.{key}: number must be finite"
        )));
    }
    Ok(num)
}

pub(super) fn optional_finite_f64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<f64>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let num = val.as_f64().ok_or_else(|| {
                CompareError::invalid(format!(
                    "{ctx}.{key}: expected finite number, found {}",
                    val.type_name()
                ))
            })?;
            if !num.is_finite() {
                return Err(CompareError::invalid(format!(
                    "{ctx}.{key}: number must be finite"
                )));
            }
            Ok(Some(num))
        }
    }
}

pub(super) fn optional_non_negative_decimal_bound(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<DecimalBound>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let num = val.as_f64().ok_or_else(|| {
                CompareError::invalid(format!(
                    "{ctx}.{key}: expected finite number, found {}",
                    val.type_name()
                ))
            })?;
            if !num.is_finite() {
                return Err(CompareError::invalid(format!(
                    "{ctx}.{key}: number must be finite"
                )));
            }
            if num < 0.0 {
                return Err(CompareError::invalid(format!("{ctx}.{key} must be >= 0")));
            }
            let raw = val.as_decimal_str().ok_or_else(|| {
                CompareError::invalid(format!(
                    "{ctx}.{key}: expected finite number, found {}",
                    val.type_name()
                ))
            })?;
            let bound = DecimalBound::from_decimal_str(&raw, num, &format!("{ctx}.{key}"))?;
            Ok(Some(bound))
        }
    }
}

pub(super) fn parse_u64_pairs(
    val: &JsonValue,
    seed_count: usize,
    ctx: &str,
) -> Result<Vec<RatioPair>, CompareError> {
    let arr = require_array(val, ctx)?;
    if arr.len() != seed_count {
        return Err(CompareError::invalid(format!(
            "{ctx}: length {} does not match provenance seed count {seed_count}",
            arr.len()
        )));
    }
    let mut pairs = Vec::with_capacity(seed_count);
    for (idx, item) in arr.iter().enumerate() {
        let pair = require_array(item, &format!("{ctx}[{idx}]"))?;
        if pair.len() != 2 {
            return Err(CompareError::invalid(format!(
                "{ctx}[{idx}]: expected [numerator, denominator] pair"
            )));
        }
        let num = pair[0]
            .as_u64()
            .ok_or_else(|| CompareError::invalid(format!("{ctx}[{idx}][0]: expected u64")))?;
        let den = pair[1]
            .as_u64()
            .ok_or_else(|| CompareError::invalid(format!("{ctx}[{idx}][1]: expected u64")))?;
        pairs.push(RatioPair::new(num, den));
    }
    Ok(pairs)
}

pub(super) fn parse_u128_pairs(
    val: &JsonValue,
    seed_count: usize,
    ctx: &str,
) -> Result<Vec<RatioPairU128>, CompareError> {
    let arr = require_array(val, ctx)?;
    if arr.len() != seed_count {
        return Err(CompareError::invalid(format!(
            "{ctx}: length {} does not match provenance seed count {seed_count}",
            arr.len()
        )));
    }
    let mut pairs = Vec::with_capacity(seed_count);
    for (idx, item) in arr.iter().enumerate() {
        let pair = require_array(item, &format!("{ctx}[{idx}]"))?;
        if pair.len() != 2 {
            return Err(CompareError::invalid(format!(
                "{ctx}[{idx}]: expected [numerator, denominator] pair"
            )));
        }
        let num = pair[0]
            .as_u128()
            .ok_or_else(|| CompareError::invalid(format!("{ctx}[{idx}][0]: expected u128")))?;
        let den = pair[1]
            .as_u128()
            .ok_or_else(|| CompareError::invalid(format!("{ctx}[{idx}][1]: expected u128")))?;
        pairs.push(RatioPairU128::new(num, den));
    }
    Ok(pairs)
}

pub(super) fn parse_u64_array(
    val: &JsonValue,
    seed_count: usize,
    ctx: &str,
) -> Result<Vec<u64>, CompareError> {
    let arr = require_array(val, ctx)?;
    if arr.len() != seed_count {
        return Err(CompareError::invalid(format!(
            "{ctx}: length {} does not match provenance seed count {seed_count}",
            arr.len()
        )));
    }
    let mut out = Vec::with_capacity(seed_count);
    for (idx, item) in arr.iter().enumerate() {
        let v = item.as_u64().ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}[{idx}]: expected u64, found {}",
                item.type_name()
            ))
        })?;
        out.push(v);
    }
    Ok(out)
}

pub(super) fn optional_bool_array(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    seed_count: usize,
    ctx: &str,
) -> Result<Option<Vec<bool>>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let actx = format!("{ctx}.{key}");
            let arr = require_array(val, &actx)?;
            if arr.len() != seed_count {
                return Err(CompareError::invalid(format!(
                    "{actx}: length {} does not match provenance seed count {seed_count}",
                    arr.len()
                )));
            }
            let mut out = Vec::with_capacity(seed_count);
            for (idx, item) in arr.iter().enumerate() {
                let b = item.as_bool().ok_or_else(|| {
                    CompareError::invalid(format!(
                        "{actx}[{idx}]: expected boolean, found {}",
                        item.type_name()
                    ))
                })?;
                out.push(b);
            }
            Ok(Some(out))
        }
    }
}

pub(super) fn assert_optional_float_close(
    recorded: Option<f64>,
    expected: Option<f64>,
    ctx: &str,
) -> Result<(), CompareError> {
    match (recorded, expected) {
        (None, None) => Ok(()),
        (Some(a), Some(b)) if (a - b).abs() <= 1e-6 * (1.0 + b.abs()) => Ok(()),
        (rec, exp) => Err(CompareError::invalid(format!(
            "{ctx}: recorded value ({rec:?}) disagrees with per-seed raw values ({exp:?})"
        ))),
    }
}
