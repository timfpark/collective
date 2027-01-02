//! Network link profile configuration (`direct`, `tor`, `dual`), Tor circuit
//! parsing, and per-cohort access-link overrides and resolution.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use collective_runtime::DurationNs;
use collective_sim::{DropRate, LinkProfile, NetworkProfile, TorCircuitProfile};
use collective_transport::ReachabilityMode;

use crate::json::JsonValue;

use super::{
    ConfigError, SUPPORTED_SCHEMA_VERSION, optional_bool, optional_str, optional_string_list,
    optional_u64, parse_optional_drop_rate, parse_optional_duration, parse_reachability,
    parse_required_duration, reject_unknown_keys, require_non_empty_str, require_object,
    require_u64, sha256_hex,
};

/// Transport mode declared by a link profile or per-cohort override.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProfileTransportMode {
    Direct,
    Tor,
    Dual { prefer_tor: bool },
}

/// Resolved cohort entry inside a [`LinkProfileConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CohortLinkSpec {
    pub link: LinkProfile,
    pub transport_mode: Option<ProfileTransportMode>,
    pub tor_circuit: Option<TorCircuitProfile>,
    pub reachability: Option<ReachabilityMode>,
}

/// Optional per-cohort access-link overrides declared on a `hosts.cohorts[]`
/// entry in a [`ScenarioManifest`](super::ScenarioManifest), applied on top of
/// the resolved [`LinkProfileConfig`] cohort at runtime without mutating locked
/// profile files. Specify `max_jitter` in `_ms` or `_ns` and `drop_rate` and
/// `mid_stream_drop_rate` in `_bps` or `_ppm`. These override only the access
/// link, not the Tor circuit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CohortLinkOverrides {
    pub max_jitter: Option<DurationNs>,
    pub drop_rate: Option<DropRate>,
    pub mid_stream_drop_rate: Option<DropRate>,
}

impl CohortLinkOverrides {
    /// Apply any configured overrides onto `link` while preserving all
    /// unspecified parameters verbatim.
    #[must_use]
    pub const fn apply_to_link(&self, mut link: LinkProfile) -> LinkProfile {
        if let Some(max_jitter) = self.max_jitter {
            link = link.with_max_jitter(max_jitter);
        }
        if let Some(drop_rate) = self.drop_rate {
            link = link.with_drop_rate(drop_rate);
        }
        if let Some(mid_stream_drop_rate) = self.mid_stream_drop_rate {
            link = link.with_mid_stream_drop_rate(mid_stream_drop_rate);
        }
        link
    }
}

/// Versioned (`schema_version: 1`) network link profile configuration
/// (`direct`, `tor`, or mixed `dual`).
///
/// Provide `name`, `transport_mode`, and at least one link via `cohorts` or
/// `default_link` (named `default`). Set `default_cohort` if multiple cohorts
/// exist without a `default`. Cohorts can override the transport mode and
/// six-hop `tor_circuit` settings. `prefer_tor` applies only to `dual`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkProfileConfig {
    pub name: String,
    pub description: Option<String>,
    pub sources: Vec<String>,
    pub transport_mode: ProfileTransportMode,
    pub tor_circuit: TorCircuitProfile,
    pub default_cohort: String,
    pub cohorts: BTreeMap<String, CohortLinkSpec>,
}

/// Loaded link profile paired with its exact file-bytes SHA-256 provenance hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedLinkProfile {
    pub config: LinkProfileConfig,
    pub sha256: String,
}

impl LoadedLinkProfile {
    /// Load, parse, and validate a link profile JSON file from `path`.
    pub fn from_path(path: &Path) -> Result<Self, ConfigError> {
        let raw_bytes = fs::read(path).map_err(|err| {
            ConfigError::new(format!(
                "failed to read link profile '{}': {err}",
                path.display()
            ))
        })?;
        let text = String::from_utf8(raw_bytes.clone()).map_err(|err| {
            ConfigError::new(format!(
                "link profile '{}' is not valid UTF-8: {err}",
                path.display()
            ))
        })?;
        let config = LinkProfileConfig::parse_str(&text).map_err(|err| {
            ConfigError::new(format!("invalid link profile '{}': {err}", path.display()))
        })?;
        Ok(Self {
            config,
            sha256: sha256_hex(&raw_bytes),
        })
    }
}

impl LinkProfileConfig {
    /// Parse and validate a link profile JSON document.
    pub fn parse_str(input: &str) -> Result<Self, ConfigError> {
        let root = JsonValue::parse(input)
            .map_err(|err| ConfigError::new(format!("JSON error: {err}")))?;
        let obj = require_object(&root, "link profile root")?;
        reject_unknown_keys(
            obj,
            "link profile root",
            &[
                "schema_version",
                "name",
                "description",
                "sources",
                "transport_mode",
                "prefer_tor",
                "tor_circuit",
                "default_cohort",
                "default_link",
                "cohorts",
            ],
        )?;

        let version = require_u64(obj, "schema_version", "link profile root")?;
        if version != SUPPORTED_SCHEMA_VERSION {
            return Err(ConfigError::new(format!(
                "unsupported link profile schema_version {version} (expected {SUPPORTED_SCHEMA_VERSION})"
            )));
        }

        let name = require_non_empty_str(obj, "name", "link profile root")?;
        let description = optional_str(obj, "description", "link profile root")?.map(str::to_owned);
        let sources = optional_string_list(obj, "sources", "link profile root")?;
        let transport_mode = parse_transport_mode(obj, "link profile root")?;

        let tor_circuit = match obj.get("tor_circuit") {
            Some(val) if !val.is_null() => {
                parse_tor_circuit(val, "tor_circuit", TorCircuitProfile::standard())?
            }
            _ => TorCircuitProfile::standard(),
        };

        let mut cohorts = BTreeMap::new();
        if let Some(default_link_val) = obj.get("default_link")
            && !default_link_val.is_null()
        {
            let spec = parse_cohort_link_spec(default_link_val, "default_link", tor_circuit)?;
            cohorts.insert("default".to_owned(), spec);
        }

        if let Some(cohorts_val) = obj.get("cohorts")
            && !cohorts_val.is_null()
        {
            let cohorts_obj = require_object(cohorts_val, "cohorts")?;
            for (cohort_name, spec_val) in cohorts_obj {
                if cohort_name.trim().is_empty() {
                    return Err(ConfigError::new("cohorts contains an empty cohort name"));
                }
                let spec = parse_cohort_link_spec(
                    spec_val,
                    &format!("cohorts.{cohort_name}"),
                    tor_circuit,
                )?;
                cohorts.insert(cohort_name.clone(), spec);
            }
        }

        if cohorts.is_empty() {
            return Err(ConfigError::new(
                "link profile must define at least one cohort via 'cohorts' or 'default_link'",
            ));
        }

        let default_cohort = match optional_str(obj, "default_cohort", "link profile root")? {
            Some(explicit) => {
                if !cohorts.contains_key(explicit) {
                    return Err(ConfigError::new(format!(
                        "default_cohort '{explicit}' is not defined in cohorts"
                    )));
                }
                explicit.to_owned()
            }
            None => {
                if cohorts.contains_key("default") {
                    "default".to_owned()
                } else if cohorts.len() == 1 {
                    cohorts.keys().next().expect("single cohort exists").clone()
                } else {
                    return Err(ConfigError::new(
                        "link profile with multiple cohorts must declare 'default_cohort'",
                    ));
                }
            }
        };

        Ok(Self {
            name: name.to_owned(),
            description,
            sources,
            transport_mode,
            tor_circuit,
            default_cohort,
            cohorts,
        })
    }

    /// Resolve a cohort's effective `(NetworkProfile, ReachabilityMode)`.
    pub fn resolve_cohort(
        &self,
        cohort_name: Option<&str>,
        reachability_override: Option<ReachabilityMode>,
    ) -> Result<(NetworkProfile, ReachabilityMode), ConfigError> {
        self.resolve_cohort_with_overrides(
            cohort_name,
            reachability_override,
            &CohortLinkOverrides::default(),
        )
    }

    /// Resolve a cohort's effective `(NetworkProfile, ReachabilityMode)` with
    /// optional per-cohort access-link overrides from `hosts.cohorts[]`.
    pub fn resolve_cohort_with_overrides(
        &self,
        cohort_name: Option<&str>,
        reachability_override: Option<ReachabilityMode>,
        link_overrides: &CohortLinkOverrides,
    ) -> Result<(NetworkProfile, ReachabilityMode), ConfigError> {
        let key = cohort_name.unwrap_or(&self.default_cohort);
        let spec = self.cohorts.get(key).ok_or_else(|| {
            ConfigError::new(format!(
                "cohort '{key}' is not defined in link profile '{}'",
                self.name
            ))
        })?;

        let link = link_overrides.apply_to_link(spec.link);
        let mode = spec.transport_mode.unwrap_or(self.transport_mode);
        let circuit = spec.tor_circuit.unwrap_or(self.tor_circuit);
        let network_profile = match mode {
            ProfileTransportMode::Direct => NetworkProfile::Direct(link),
            ProfileTransportMode::Tor => NetworkProfile::Tor {
                access_link: link,
                circuit,
            },
            ProfileTransportMode::Dual { prefer_tor } => NetworkProfile::Dual {
                access_link: link,
                circuit,
                prefer_tor,
            },
        };

        let reachability = match reachability_override.or(spec.reachability) {
            Some(explicit) => explicit,
            None => network_profile.resolve_default_reachability(ReachabilityMode::PublicDirect),
        };

        Ok((network_profile, reachability))
    }
}

fn parse_transport_mode(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
) -> Result<ProfileTransportMode, ConfigError> {
    let mode_str = require_non_empty_str(obj, "transport_mode", ctx)?;
    let prefer_tor = optional_bool(obj, "prefer_tor", ctx)?;
    match mode_str {
        "direct" => {
            if prefer_tor.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}.prefer_tor is only valid when transport_mode is 'dual'"
                )));
            }
            Ok(ProfileTransportMode::Direct)
        }
        "tor" => {
            if prefer_tor.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}.prefer_tor is only valid when transport_mode is 'dual'"
                )));
            }
            Ok(ProfileTransportMode::Tor)
        }
        "dual" => Ok(ProfileTransportMode::Dual {
            prefer_tor: prefer_tor.unwrap_or(false),
        }),
        other => Err(ConfigError::new(format!(
            "{ctx}.transport_mode: invalid value '{other}' (expected 'direct', 'tor', or 'dual')"
        ))),
    }
}

fn parse_optional_transport_mode(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
) -> Result<Option<ProfileTransportMode>, ConfigError> {
    if obj.get("transport_mode").is_none_or(JsonValue::is_null) {
        if optional_bool(obj, "prefer_tor", ctx)?.is_some() {
            return Err(ConfigError::new(format!(
                "{ctx}.prefer_tor requires transport_mode = 'dual'"
            )));
        }
        return Ok(None);
    }
    parse_transport_mode(obj, ctx).map(Some)
}

fn parse_tor_circuit(
    val: &JsonValue,
    ctx: &str,
    default_base: TorCircuitProfile,
) -> Result<TorCircuitProfile, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "description",
            "sources",
            "preset",
            "circuit_setup_delay_ms",
            "circuit_setup_delay_ns",
            "circuit_setup_jitter_ms",
            "circuit_setup_jitter_ns",
            "base_rtt_ms",
            "base_rtt_ns",
            "max_jitter_ms",
            "max_jitter_ns",
            "jitter_quantum_ns",
            "per_circuit_bps",
            "idle_expiry_ms",
            "idle_expiry_ns",
            "max_lifetime_ms",
            "max_lifetime_ns",
            "drop_rate_bps",
            "drop_rate_ppm",
            "mid_stream_drop_rate_bps",
            "mid_stream_drop_rate_ppm",
        ],
    )?;
    let _ = optional_str(obj, "description", ctx)?;
    let _ = optional_string_list(obj, "sources", ctx)?;

    let mut circuit = match optional_str(obj, "preset", ctx)? {
        None => default_base,
        Some("standard") => TorCircuitProfile::standard(),
        Some(other) => {
            return Err(ConfigError::new(format!(
                "{ctx}.preset: unknown Tor preset '{other}' (expected 'standard')"
            )));
        }
    };

    if let Some(d) =
        parse_optional_duration(obj, "circuit_setup_delay_ms", "circuit_setup_delay_ns", ctx)?
    {
        circuit = circuit.with_circuit_setup_delay(d);
    }
    if let Some(d) = parse_optional_duration(
        obj,
        "circuit_setup_jitter_ms",
        "circuit_setup_jitter_ns",
        ctx,
    )? {
        circuit = circuit.with_circuit_setup_jitter(d);
    }
    if let Some(d) = parse_optional_duration(obj, "base_rtt_ms", "base_rtt_ns", ctx)? {
        circuit = circuit.with_base_rtt(d);
    }
    if let Some(d) = parse_optional_duration(obj, "max_jitter_ms", "max_jitter_ns", ctx)? {
        circuit = circuit.with_max_jitter(d);
    }
    if let Some(q) = optional_u64(obj, "jitter_quantum_ns", ctx)? {
        circuit = circuit.with_jitter_quantum(DurationNs::from_nanos(q));
    }
    if let Some(bps) = optional_u64(obj, "per_circuit_bps", ctx)? {
        circuit = circuit.with_per_circuit_bps(bps);
    }
    if let Some(d) = parse_optional_duration(obj, "idle_expiry_ms", "idle_expiry_ns", ctx)? {
        circuit = circuit.with_idle_expiry(d);
    }

    let has_max_lt_ms = obj.contains_key("max_lifetime_ms");
    let has_max_lt_ns = obj.contains_key("max_lifetime_ns");
    if has_max_lt_ms && has_max_lt_ns {
        return Err(ConfigError::new(format!(
            "{ctx}: specify either 'max_lifetime_ms' or 'max_lifetime_ns', not both"
        )));
    }
    if has_max_lt_ms || has_max_lt_ns {
        let max_lt = parse_optional_duration(obj, "max_lifetime_ms", "max_lifetime_ns", ctx)?;
        circuit = circuit.with_max_lifetime(max_lt);
    }

    if let Some(rate) = parse_optional_drop_rate(obj, "drop_rate_bps", "drop_rate_ppm", ctx)? {
        circuit = circuit.with_drop_rate(rate);
    }
    if let Some(rate) = parse_optional_drop_rate(
        obj,
        "mid_stream_drop_rate_bps",
        "mid_stream_drop_rate_ppm",
        ctx,
    )? {
        circuit = circuit.with_mid_stream_drop_rate(rate);
    }

    Ok(circuit)
}

fn parse_cohort_link_spec(
    val: &JsonValue,
    ctx: &str,
    default_tor: TorCircuitProfile,
) -> Result<CohortLinkSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "description",
            "sources",
            "preset",
            "downlink_bps",
            "uplink_bps",
            "base_rtt_ms",
            "base_rtt_ns",
            "max_jitter_ms",
            "max_jitter_ns",
            "jitter_quantum_ns",
            "drop_rate_bps",
            "drop_rate_ppm",
            "mid_stream_drop_rate_bps",
            "mid_stream_drop_rate_ppm",
            "reachability",
            "transport_mode",
            "prefer_tor",
            "tor_circuit",
        ],
    )?;
    let _ = optional_str(obj, "description", ctx)?;
    let _ = optional_string_list(obj, "sources", ctx)?;

    let mut link = match optional_str(obj, "preset", ctx)? {
        Some("home_broadband") => LinkProfile::home_broadband(),
        Some("institutional_fiber") => LinkProfile::institutional_fiber(),
        Some("mobile_cellular") => LinkProfile::mobile_cellular(),
        Some("ideal") => LinkProfile::ideal(),
        Some(other) => {
            return Err(ConfigError::new(format!(
                "{ctx}.preset: unknown link preset '{other}' (expected 'home_broadband', 'institutional_fiber', 'mobile_cellular', or 'ideal')"
            )));
        }
        None => {
            let downlink = require_u64(obj, "downlink_bps", ctx)?;
            let uplink = require_u64(obj, "uplink_bps", ctx)?;
            let rtt = parse_required_duration(obj, "base_rtt_ms", "base_rtt_ns", ctx)?;
            LinkProfile::new(downlink, uplink, rtt)
        }
    };

    if let Some(down) = optional_u64(obj, "downlink_bps", ctx)? {
        link = link.with_downlink_bps(down);
    }
    if let Some(up) = optional_u64(obj, "uplink_bps", ctx)? {
        link = link.with_uplink_bps(up);
    }
    if let Some(rtt) = parse_optional_duration(obj, "base_rtt_ms", "base_rtt_ns", ctx)? {
        link = link.with_base_rtt(rtt);
    }
    if let Some(jitter) = parse_optional_duration(obj, "max_jitter_ms", "max_jitter_ns", ctx)? {
        link = link.with_max_jitter(jitter);
    }
    if let Some(q) = optional_u64(obj, "jitter_quantum_ns", ctx)? {
        link = link.with_jitter_quantum(DurationNs::from_nanos(q));
    }
    if let Some(rate) = parse_optional_drop_rate(obj, "drop_rate_bps", "drop_rate_ppm", ctx)? {
        link = link.with_drop_rate(rate);
    }
    if let Some(rate) = parse_optional_drop_rate(
        obj,
        "mid_stream_drop_rate_bps",
        "mid_stream_drop_rate_ppm",
        ctx,
    )? {
        link = link.with_mid_stream_drop_rate(rate);
    }

    let reachability = parse_reachability(obj, ctx)?;
    let transport_mode = parse_optional_transport_mode(obj, ctx)?;
    let tor_circuit = match obj.get("tor_circuit") {
        Some(v) if !v.is_null() => Some(parse_tor_circuit(
            v,
            &format!("{ctx}.tor_circuit"),
            default_tor,
        )?),
        _ => None,
    };

    Ok(CohortLinkSpec {
        link,
        transport_mode,
        tor_circuit,
        reachability,
    })
}
