//! Versioned JSON scenario manifest and network link profile loader
//! (ADRs 0005, 0007, and 0008).
//!
//! Submodules:
//! - `profile`: `LinkProfileConfig`, `LoadedLinkProfile`, Tor circuit parsing,
//!   and per-cohort access-link overrides and resolution.
//! - `hosts`: honest host cluster configuration (`HostsSpec`,
//!   `HonestHostSpec`, cache/retry/peer-order policies) and adversarial
//!   `HostilePeerGroupSpec` parsing.
//! - `workload`: reader workload schedules (`WorkloadSpec`, explicit requests,
//!   periodic, and seeded-random generators).
//! - `scenario`: `ScenarioManifest`, `LoadedScenario`, `ScenarioWindows`,
//!   Stage 1 `CollectionSpec`, `DatasetSpec`, and cross-profile validation.
//! - `dag`: Stage 2 synthetic `DagSpec`, opt-in bounded `DagSharingSpec`,
//!   prefix/range helpers, and `public`-mode sharing invariant checks.
//! - `stage2`: Stage 2 replication, host selection, departures, sleep outages,
//!   edits, edition retirements, and quiet edit window validation.

mod dag;
mod hosts;
mod profile;
mod scenario;
mod stage2;
#[cfg(test)]
mod tests;
mod workload;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};

use collective_runtime::DurationNs;
use collective_sim::DropRate;
use collective_transport::ReachabilityMode;
use sha2::{Digest, Sha256};

use crate::json::JsonValue;

// Re-export the full public config facade from submodules; in a binary crate
// some public types/constants are only referenced via struct fields or
// `#[cfg(test)]` suites.
#[allow(unused_imports)]
pub use self::dag::{
    DEFAULT_MAX_SHARING_FAN_IN, DagSharingSpec, DagSpec, MAX_DAG_LEAF_BYTES, MAX_SHARING_FAN_IN,
    SharedLeafRule, SharedSubtreeRule,
};
#[allow(unused_imports)]
pub use self::hosts::{
    HonestHostSpec, HostileBehavior, HostilePeerGroupSpec, HostilePeerPlacement, HostsSpec,
    ReaderInitialCache,
};
#[allow(unused_imports)]
pub use self::profile::{
    CohortLinkOverrides, CohortLinkSpec, LinkProfileConfig, LoadedLinkProfile, ProfileTransportMode,
};
#[allow(unused_imports)]
pub use self::scenario::{
    BookSpec, CollectionSpec, DatasetSpec, FixturePublishMode, LoadedScenario, ScenarioManifest,
    ScenarioWindows,
};
#[allow(unused_imports)]
pub use self::stage2::{
    DepartureEventSpec, EditEventSpec, EditMutationSpec, EditTargetSpec, EditionRetirementSpec,
    HostSelectionSpec, ReplicationScheduleSpec, SleepOutageSpec,
};
#[allow(unused_imports)]
pub use self::workload::{
    ExplicitReadRequest, PeriodicWorkloadSpec, RandomWorkloadSpec, ReadTarget, TargetSelection,
    WorkloadSpec,
};

/// Supported JSON schema version for scenario manifests and link profiles.
pub const SUPPORTED_SCHEMA_VERSION: u64 = 1;

/// Error returned while loading or validating scenario/profile JSON configs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    pub message: String,
}

impl ConfigError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Compute the lowercase 64-character SHA-256 hex digest of `bytes`.
#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

// ---------------------------------------------------------------------------
// Internal JSON field parsing helpers shared across config submodules
// ---------------------------------------------------------------------------

fn require_object<'a>(
    val: &'a JsonValue,
    ctx: &str,
) -> Result<&'a BTreeMap<String, JsonValue>, ConfigError> {
    val.as_object().ok_or_else(|| {
        ConfigError::new(format!("{ctx}: expected object, found {}", val.type_name()))
    })
}

fn require_array<'a>(val: &'a JsonValue, ctx: &str) -> Result<&'a [JsonValue], ConfigError> {
    val.as_array().ok_or_else(|| {
        ConfigError::new(format!("{ctx}: expected array, found {}", val.type_name()))
    })
}

fn require_field<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a JsonValue, ConfigError> {
    obj.get(key)
        .ok_or_else(|| ConfigError::new(format!("{ctx}: missing required field '{key}'")))
}

fn reject_unknown_keys(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
    allowed: &[&str],
) -> Result<(), ConfigError> {
    for key in obj.keys() {
        if !allowed.iter().any(|a| a == key) {
            return Err(ConfigError::new(format!("{ctx}: unknown field '{key}'")));
        }
    }
    Ok(())
}

fn require_non_empty_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a str, ConfigError> {
    let val = require_field(obj, key, ctx)?;
    let s = val.as_str().ok_or_else(|| {
        ConfigError::new(format!(
            "{ctx}.{key}: expected string, found {}",
            val.type_name()
        ))
    })?;
    if s.trim().is_empty() {
        return Err(ConfigError::new(format!("{ctx}.{key}: must not be empty")));
    }
    Ok(s)
}

fn optional_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<&'a str>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_str().map(Some).ok_or_else(|| {
            ConfigError::new(format!(
                "{ctx}.{key}: expected string, found {}",
                val.type_name()
            ))
        }),
    }
}

fn require_u64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<u64, ConfigError> {
    let val = require_field(obj, key, ctx)?;
    val.as_u64().ok_or_else(|| {
        ConfigError::new(format!(
            "{ctx}.{key}: expected non-negative integer, found {}",
            val.type_name()
        ))
    })
}

fn optional_u64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<u64>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_u64().map(Some).ok_or_else(|| {
            ConfigError::new(format!(
                "{ctx}.{key}: expected non-negative integer, found {}",
                val.type_name()
            ))
        }),
    }
}

fn require_usize(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<usize, ConfigError> {
    let v = require_u64(obj, key, ctx)?;
    usize::try_from(v)
        .map_err(|_| ConfigError::new(format!("{ctx}.{key}: value {v} exceeds usize")))
}

fn optional_usize(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<usize>, ConfigError> {
    match optional_u64(obj, key, ctx)? {
        None => Ok(None),
        Some(v) => usize::try_from(v)
            .map(Some)
            .map_err(|_| ConfigError::new(format!("{ctx}.{key}: value {v} exceeds usize"))),
    }
}

fn optional_bool(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<bool>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_bool().map(Some).ok_or_else(|| {
            ConfigError::new(format!(
                "{ctx}.{key}: expected boolean, found {}",
                val.type_name()
            ))
        }),
    }
}

fn optional_f64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<f64>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => match val.as_f64() {
            Some(v) if v.is_finite() => Ok(Some(v)),
            Some(_) => Err(ConfigError::new(format!(
                "{ctx}.{key}: expected finite number"
            ))),
            None => Err(ConfigError::new(format!(
                "{ctx}.{key}: expected number, found {}",
                val.type_name()
            ))),
        },
    }
}

fn optional_string_list(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Vec<String>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(Vec::new()),
        Some(val) => {
            let arr = require_array(val, &format!("{ctx}.{key}"))?;
            let mut out = Vec::with_capacity(arr.len());
            for (idx, item) in arr.iter().enumerate() {
                let s = item.as_str().ok_or_else(|| {
                    ConfigError::new(format!(
                        "{ctx}.{key}[{idx}]: expected string, found {}",
                        item.type_name()
                    ))
                })?;
                if s.trim().is_empty() {
                    return Err(ConfigError::new(format!(
                        "{ctx}.{key}[{idx}]: must not be empty"
                    )));
                }
                out.push(s.to_owned());
            }
            Ok(out)
        }
    }
}

fn optional_unique_u64_list(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<Vec<u64>>, ConfigError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let arr = require_array(val, &format!("{ctx}.{key}"))?;
            if arr.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.{key}: must specify at least one seed"
                )));
            }
            let mut out = Vec::with_capacity(arr.len());
            let mut seen = BTreeSet::new();
            for (idx, item) in arr.iter().enumerate() {
                let seed = item.as_u64().ok_or_else(|| {
                    ConfigError::new(format!(
                        "{ctx}.{key}[{idx}]: expected non-negative integer, found {}",
                        item.type_name()
                    ))
                })?;
                if !seen.insert(seed) {
                    return Err(ConfigError::new(format!(
                        "{ctx}.{key}[{idx}]: duplicate seed {seed}"
                    )));
                }
                out.push(seed);
            }
            Ok(Some(out))
        }
    }
}

fn parse_optional_duration(
    obj: &BTreeMap<String, JsonValue>,
    ms_key: &str,
    ns_key: &str,
    ctx: &str,
) -> Result<Option<DurationNs>, ConfigError> {
    let ms = optional_u64(obj, ms_key, ctx)?;
    let ns = optional_u64(obj, ns_key, ctx)?;
    match (ms, ns) {
        (Some(_), Some(_)) => Err(ConfigError::new(format!(
            "{ctx}: specify either '{ms_key}' or '{ns_key}', not both"
        ))),
        (Some(ms_val), None) => DurationNs::checked_from_millis(ms_val)
            .map(Some)
            .ok_or_else(|| ConfigError::new(format!("{ctx}.{ms_key}: duration overflows u64 ns"))),
        (None, Some(ns_val)) => Ok(Some(DurationNs::from_nanos(ns_val))),
        (None, None) => Ok(None),
    }
}

fn parse_required_duration(
    obj: &BTreeMap<String, JsonValue>,
    ms_key: &str,
    ns_key: &str,
    ctx: &str,
) -> Result<DurationNs, ConfigError> {
    parse_optional_duration(obj, ms_key, ns_key, ctx)?.ok_or_else(|| {
        ConfigError::new(format!(
            "{ctx}: missing required duration '{ms_key}' or '{ns_key}'"
        ))
    })
}

fn parse_optional_drop_rate(
    obj: &BTreeMap<String, JsonValue>,
    bps_key: &str,
    ppm_key: &str,
    ctx: &str,
) -> Result<Option<DropRate>, ConfigError> {
    let bps = optional_u64(obj, bps_key, ctx)?;
    let ppm = optional_u64(obj, ppm_key, ctx)?;
    match (bps, ppm) {
        (Some(_), Some(_)) => Err(ConfigError::new(format!(
            "{ctx}: specify either '{bps_key}' or '{ppm_key}', not both"
        ))),
        (Some(val), None) => {
            if val > 10_000 {
                return Err(ConfigError::new(format!(
                    "{ctx}.{bps_key}: basis points {val} exceeds 10000"
                )));
            }
            Ok(Some(DropRate::from_basis_points(val)))
        }
        (None, Some(val)) => {
            if val > 1_000_000 {
                return Err(ConfigError::new(format!(
                    "{ctx}.{ppm_key}: ppm {val} exceeds 1000000"
                )));
            }
            Ok(Some(DropRate::from_ppm(val)))
        }
        (None, None) => Ok(None),
    }
}

fn parse_reachability(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
) -> Result<Option<ReachabilityMode>, ConfigError> {
    match optional_str(obj, "reachability", ctx)? {
        None => Ok(None),
        Some("public_direct") => Ok(Some(ReachabilityMode::PublicDirect)),
        Some("nat_restricted") => Ok(Some(ReachabilityMode::NatRestricted)),
        Some("tor_enabled") => Ok(Some(ReachabilityMode::TorEnabled)),
        Some(other) => Err(ConfigError::new(format!(
            "{ctx}.reachability: invalid value '{other}' (expected 'public_direct', 'nat_restricted', or 'tor_enabled')"
        ))),
    }
}

fn parse_host_index_list(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
) -> Result<Vec<usize>, ConfigError> {
    let arr = require_array(val, ctx)?;
    let mut out = Vec::with_capacity(arr.len());
    let mut seen = BTreeSet::new();
    for (i, item) in arr.iter().enumerate() {
        let idx = item.as_usize().ok_or_else(|| {
            ConfigError::new(format!("{ctx}[{i}]: expected non-negative host index"))
        })?;
        if idx >= honest_count {
            return Err(ConfigError::new(format!(
                "{ctx}[{i}]: host index {idx} out of range (honest hosts: 0..{honest_count})"
            )));
        }
        if !seen.insert(idx) {
            return Err(ConfigError::new(format!(
                "{ctx}[{i}]: duplicate host index {idx}"
            )));
        }
        out.push(idx);
    }
    Ok(out)
}
