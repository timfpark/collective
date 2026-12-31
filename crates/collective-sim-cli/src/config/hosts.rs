//! Honest host cluster configuration (`HostsSpec`, `HonestHostSpec`) and
//! adversarial peer group configuration (`HostilePeerGroupSpec`,
//! `HostileBehavior`).

use std::collections::BTreeMap;

use collective_host::{
    CachePolicy, DEFAULT_MAX_RETRIES_PER_PEER, DEFAULT_RETRY_BACKOFF_BASE,
    DEFAULT_RETRY_BACKOFF_MAX, PeerOrder,
};
use collective_runtime::DurationNs;
use collective_sim::SimFaultAction;
use collective_transport::{Bytes, DEFAULT_CALL_TIMEOUT, ReachabilityMode, TransportError};

use crate::json::JsonValue;

use super::profile::CohortLinkOverrides;
use super::scenario::ScenarioWindows;
use super::{
    ConfigError, optional_bool, optional_str, optional_u64, optional_usize,
    parse_optional_drop_rate, parse_optional_duration, parse_reachability, reject_unknown_keys,
    require_array, require_non_empty_str, require_object, require_u64, require_usize,
};

/// Initial local-store cache population for non-publisher honest readers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReaderInitialCache {
    /// ADR 0008 Stage 1 cold reader holding only the trusted collection root
    /// `R1` (and access envelope `E1`, if published) locally before fetching
    /// `B1 -> P1` remotely.
    #[default]
    RootOnly,
    /// Explicit empty-store reader starting with zero objects locally
    /// (fetches `R1` / `E1` remotely in addition to `B1 -> P1`).
    Empty,
}

/// Placement of hostile peers relative to honest peers in `known_peers` when
/// `PeerOrder::Configured` is selected.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HostilePeerPlacement {
    First,
    #[default]
    Last,
}

/// Concrete resolved configuration for one honest host slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HonestHostSpec {
    pub index: usize,
    pub name: Option<String>,
    pub cohort: Option<String>,
    pub storage_budget_bytes: u64,
    pub reachability_override: Option<ReachabilityMode>,
    pub link_overrides: CohortLinkOverrides,
    pub cache_policy: CachePolicy,
    pub max_concurrent_outbound: Option<usize>,
    pub max_concurrent_inbound: Option<usize>,
}

/// Global honest-host cluster configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostsSpec {
    pub honest_hosts: Vec<HonestHostSpec>,
    pub default_storage_budget_bytes: u64,
    pub peer_order: PeerOrder,
    pub hostile_peer_placement: HostilePeerPlacement,
    pub request_timeout: DurationNs,
    pub max_retries_per_peer: u32,
    pub retry_backoff_base: DurationNs,
    pub retry_backoff_max: DurationNs,
    pub reader_initial_cache: ReaderInitialCache,
}

/// Adversarial behavior injected for a hostile peer group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostileBehavior {
    CorruptBytes {
        byte_offset: usize,
        xor_mask: u8,
        seed_objects: bool,
    },
    ReturnTampered {
        payload: Vec<u8>,
    },
    SilentDrop,
    Tarpit {
        initial_delay: DurationNs,
        per_chunk_delay: DurationNs,
        chunk_bytes: usize,
        total_chunks: usize,
    },
    MalformedResponse,
    OversizedResponse {
        extra_bytes: usize,
    },
    Fail(TransportError),
}

impl HostileBehavior {
    /// Return `true` if the hostile peer's local store should be seeded with
    /// valid published objects so its `PeerHandler` returns real bytes for
    /// in-transit corruption.
    #[must_use]
    pub const fn needs_seeded_objects(&self) -> bool {
        matches!(
            self,
            Self::CorruptBytes {
                seed_objects: true,
                ..
            }
        )
    }

    /// Convert this behavior into a [`SimFaultAction`].
    #[must_use]
    pub fn to_fault_action(&self) -> SimFaultAction {
        match self {
            Self::CorruptBytes {
                byte_offset,
                xor_mask,
                ..
            } => SimFaultAction::bit_flip(*byte_offset, *xor_mask),
            Self::ReturnTampered { payload } => {
                SimFaultAction::ReturnBytes(Bytes::copy_from_slice(payload))
            }
            Self::SilentDrop => SimFaultAction::SilentDrop,
            Self::Tarpit {
                initial_delay,
                per_chunk_delay,
                chunk_bytes,
                total_chunks,
            } => SimFaultAction::Tarpit {
                initial_delay: *initial_delay,
                per_chunk_delay: *per_chunk_delay,
                chunk_bytes: *chunk_bytes,
                total_chunks: *total_chunks,
            },
            Self::MalformedResponse => SimFaultAction::MalformedResponse,
            Self::OversizedResponse { extra_bytes } => SimFaultAction::oversized(*extra_bytes),
            Self::Fail(err) => SimFaultAction::Fail(*err),
        }
    }
}

/// Configuration for a group of hostile peers added alongside honest hosts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostilePeerGroupSpec {
    pub count: usize,
    pub behavior: HostileBehavior,
    pub cohort: Option<String>,
    pub reachability_override: Option<ReachabilityMode>,
    pub storage_budget_bytes: u64,
    pub include_in_honest_known_peers: bool,
}

fn parse_cache_policy(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
) -> Result<Option<CachePolicy>, ConfigError> {
    match optional_str(obj, "cache_policy", ctx)? {
        None => Ok(None),
        Some("disabled") => Ok(Some(CachePolicy::Disabled)),
        Some("opportunistic") => Ok(Some(CachePolicy::Opportunistic)),
        Some("opportunistic_durable") => Ok(Some(CachePolicy::OpportunisticDurable)),
        Some(other) => Err(ConfigError::new(format!(
            "{ctx}.cache_policy: invalid value '{other}' (expected 'disabled', 'opportunistic', or 'opportunistic_durable')"
        ))),
    }
}

pub(super) fn parse_hosts(
    val: &JsonValue,
    windows: &ScenarioWindows,
) -> Result<(HostsSpec, bool), ConfigError> {
    let ctx = "hosts";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "count",
            "storage_budget_bytes",
            "cohorts",
            "names",
            "cache_policy",
            "peer_order",
            "hostile_peer_placement",
            "request_timeout_ms",
            "request_timeout_ns",
            "max_retries_per_peer",
            "retry_backoff_base_ms",
            "retry_backoff_base_ns",
            "retry_backoff_max_ms",
            "retry_backoff_max_ns",
            "max_concurrent_outbound",
            "max_concurrent_inbound",
            "reader_initial_cache",
        ],
    )?;

    let count = require_usize(obj, "count", ctx)?;
    if count == 0 {
        return Err(ConfigError::new("hosts.count must be >= 1"));
    }
    let default_budget = require_u64(obj, "storage_budget_bytes", ctx)?;
    let default_cache_policy = parse_cache_policy(obj, ctx)?.unwrap_or(CachePolicy::Disabled);

    let peer_order = match optional_str(obj, "peer_order", ctx)? {
        None | Some("seeded_shuffle") => PeerOrder::SeededShuffle,
        Some("configured") => PeerOrder::Configured,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "hosts.peer_order: invalid value '{other}' (expected 'seeded_shuffle' or 'configured')"
            )));
        }
    };

    let hostile_peer_placement = match optional_str(obj, "hostile_peer_placement", ctx)? {
        None | Some("last") => HostilePeerPlacement::Last,
        Some("first") => HostilePeerPlacement::First,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "hosts.hostile_peer_placement: invalid value '{other}' (expected 'first' or 'last')"
            )));
        }
    };

    let request_timeout =
        parse_optional_duration(obj, "request_timeout_ms", "request_timeout_ns", ctx)?
            .unwrap_or_else(|| DEFAULT_CALL_TIMEOUT.min(windows.read_timeout));
    if request_timeout.is_zero() {
        return Err(ConfigError::new("hosts.request_timeout must be > 0"));
    }

    let max_retries_per_peer = match optional_u64(obj, "max_retries_per_peer", ctx)? {
        None => DEFAULT_MAX_RETRIES_PER_PEER,
        Some(v) => u32::try_from(v)
            .map_err(|_| ConfigError::new("hosts.max_retries_per_peer exceeds u32"))?,
    };

    let retry_backoff_base =
        parse_optional_duration(obj, "retry_backoff_base_ms", "retry_backoff_base_ns", ctx)?
            .unwrap_or(DEFAULT_RETRY_BACKOFF_BASE);
    let retry_backoff_max =
        parse_optional_duration(obj, "retry_backoff_max_ms", "retry_backoff_max_ns", ctx)?
            .unwrap_or_else(|| DEFAULT_RETRY_BACKOFF_MAX.max(retry_backoff_base));

    let default_max_out = optional_usize(obj, "max_concurrent_outbound", ctx)?;
    if default_max_out == Some(0) {
        return Err(ConfigError::new(
            "hosts.max_concurrent_outbound must be > 0 when specified",
        ));
    }
    let default_max_in = optional_usize(obj, "max_concurrent_inbound", ctx)?;
    if default_max_in == Some(0) {
        return Err(ConfigError::new(
            "hosts.max_concurrent_inbound must be > 0 when specified",
        ));
    }

    let (reader_initial_cache, explicit_reader_initial_cache) = match optional_str(
        obj,
        "reader_initial_cache",
        ctx,
    )? {
        None => (ReaderInitialCache::RootOnly, false),
        Some("root_only") => (ReaderInitialCache::RootOnly, true),
        Some("empty") => (ReaderInitialCache::Empty, true),
        Some(other) => {
            return Err(ConfigError::new(format!(
                "hosts.reader_initial_cache: invalid value '{other}' (expected 'root_only' or 'empty')"
            )));
        }
    };

    let top_names = match obj.get("names") {
        None | Some(JsonValue::Null) => Vec::new(),
        Some(v) => {
            let arr = require_array(v, "hosts.names")?;
            if arr.len() > count {
                return Err(ConfigError::new(format!(
                    "hosts.names has {} entries, exceeding hosts.count ({count})",
                    arr.len()
                )));
            }
            let mut names = Vec::with_capacity(arr.len());
            for (i, item) in arr.iter().enumerate() {
                let s = item.as_str().ok_or_else(|| {
                    ConfigError::new(format!("hosts.names[{i}]: expected string"))
                })?;
                if s.trim().is_empty() {
                    return Err(ConfigError::new(format!(
                        "hosts.names[{i}]: must not be empty"
                    )));
                }
                names.push(s.to_owned());
            }
            names
        }
    };

    let mut honest_hosts = Vec::with_capacity(count);
    if let Some(cohorts_val) = obj.get("cohorts")
        && !cohorts_val.is_null()
    {
        let arr = require_array(cohorts_val, "hosts.cohorts")?;
        let mut next_index = 0usize;
        for (group_idx, item) in arr.iter().enumerate() {
            let gctx = format!("hosts.cohorts[{group_idx}]");
            let gobj = require_object(item, &gctx)?;
            reject_unknown_keys(
                gobj,
                &gctx,
                &[
                    "cohort",
                    "count",
                    "storage_budget_bytes",
                    "reachability",
                    "cache_policy",
                    "max_concurrent_outbound",
                    "max_concurrent_inbound",
                    "names",
                    "max_jitter_ms",
                    "max_jitter_ns",
                    "drop_rate_bps",
                    "drop_rate_ppm",
                    "mid_stream_drop_rate_bps",
                    "mid_stream_drop_rate_ppm",
                ],
            )?;
            let cohort_name = require_non_empty_str(gobj, "cohort", &gctx)?.to_owned();
            let gcount = require_usize(gobj, "count", &gctx)?;
            let budget =
                optional_u64(gobj, "storage_budget_bytes", &gctx)?.unwrap_or(default_budget);
            let reach = parse_reachability(gobj, &gctx)?;
            let link_overrides = CohortLinkOverrides {
                max_jitter: parse_optional_duration(gobj, "max_jitter_ms", "max_jitter_ns", &gctx)?,
                drop_rate: parse_optional_drop_rate(gobj, "drop_rate_bps", "drop_rate_ppm", &gctx)?,
                mid_stream_drop_rate: parse_optional_drop_rate(
                    gobj,
                    "mid_stream_drop_rate_bps",
                    "mid_stream_drop_rate_ppm",
                    &gctx,
                )?,
            };
            let cache = parse_cache_policy(gobj, &gctx)?.unwrap_or(default_cache_policy);
            let max_out =
                optional_usize(gobj, "max_concurrent_outbound", &gctx)?.or(default_max_out);
            let max_in = optional_usize(gobj, "max_concurrent_inbound", &gctx)?.or(default_max_in);
            if max_out == Some(0) || max_in == Some(0) {
                return Err(ConfigError::new(format!(
                    "{gctx}: concurrency caps must be > 0 when specified"
                )));
            }
            let gnames = match gobj.get("names") {
                None | Some(JsonValue::Null) => Vec::new(),
                Some(nv) => {
                    let narr = require_array(nv, &format!("{gctx}.names"))?;
                    if narr.len() > gcount {
                        return Err(ConfigError::new(format!(
                            "{gctx}.names has {} entries, exceeding cohort count {gcount}",
                            narr.len()
                        )));
                    }
                    narr.iter()
                        .enumerate()
                        .map(|(i, x)| {
                            x.as_str()
                                .filter(|s| !s.trim().is_empty())
                                .map(str::to_owned)
                                .ok_or_else(|| {
                                    ConfigError::new(format!(
                                        "{gctx}.names[{i}]: expected non-empty string"
                                    ))
                                })
                        })
                        .collect::<Result<Vec<_>, _>>()?
                }
            };

            for local_i in 0..gcount {
                let idx = next_index;
                next_index += 1;
                let explicit_name = gnames
                    .get(local_i)
                    .cloned()
                    .or_else(|| top_names.get(idx).cloned());
                honest_hosts.push(HonestHostSpec {
                    index: idx,
                    name: explicit_name,
                    cohort: Some(cohort_name.clone()),
                    storage_budget_bytes: budget,
                    reachability_override: reach,
                    link_overrides,
                    cache_policy: cache,
                    max_concurrent_outbound: max_out,
                    max_concurrent_inbound: max_in,
                });
            }
        }
        if honest_hosts.len() != count {
            return Err(ConfigError::new(format!(
                "hosts.cohorts sum ({}) does not match hosts.count ({count})",
                honest_hosts.len()
            )));
        }
    } else {
        for idx in 0..count {
            honest_hosts.push(HonestHostSpec {
                index: idx,
                name: top_names.get(idx).cloned(),
                cohort: None,
                storage_budget_bytes: default_budget,
                reachability_override: None,
                link_overrides: CohortLinkOverrides::default(),
                cache_policy: default_cache_policy,
                max_concurrent_outbound: default_max_out,
                max_concurrent_inbound: default_max_in,
            });
        }
    }

    Ok((
        HostsSpec {
            honest_hosts,
            default_storage_budget_bytes: default_budget,
            peer_order,
            hostile_peer_placement,
            request_timeout,
            max_retries_per_peer,
            retry_backoff_base,
            retry_backoff_max,
            reader_initial_cache,
        },
        explicit_reader_initial_cache,
    ))
}

pub(super) fn parse_hostile_peers(
    val: &JsonValue,
    default_budget: u64,
) -> Result<Vec<HostilePeerGroupSpec>, ConfigError> {
    match val {
        JsonValue::Object(_) => Ok(vec![parse_single_hostile_group(
            val,
            "hostile_peers",
            default_budget,
        )?]),
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_hostile_group(item, &format!("hostile_peers[{i}]"), default_budget)
            })
            .collect(),
        other => Err(ConfigError::new(format!(
            "hostile_peers: expected object or array, found {}",
            other.type_name()
        ))),
    }
}

fn parse_single_hostile_group(
    val: &JsonValue,
    ctx: &str,
    default_budget: u64,
) -> Result<HostilePeerGroupSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "count",
            "behavior",
            "cohort",
            "reachability",
            "storage_budget_bytes",
            "include_in_honest_known_peers",
            "byte_offset",
            "xor_mask",
            "seed_objects",
            "tampered_text",
            "initial_delay_ms",
            "initial_delay_ns",
            "per_chunk_delay_ms",
            "per_chunk_delay_ns",
            "chunk_bytes",
            "total_chunks",
            "oversized_extra_bytes",
        ],
    )?;

    let count = require_usize(obj, "count", ctx)?;
    let behavior_name = match optional_str(obj, "behavior", ctx)? {
        Some(b) => b,
        None if count == 0 => "silent_drop",
        None => {
            return Err(ConfigError::new(format!(
                "{ctx}: missing required field 'behavior'"
            )));
        }
    };

    let behavior = match behavior_name {
        "corrupt_bytes" => {
            let byte_offset = optional_usize(obj, "byte_offset", ctx)?.unwrap_or(0);
            let xor_mask_u64 = optional_u64(obj, "xor_mask", ctx)?.unwrap_or(1);
            let xor_mask = u8::try_from(xor_mask_u64).map_err(|_| {
                ConfigError::new(format!("{ctx}.xor_mask: {xor_mask_u64} exceeds u8"))
            })?;
            let seed_objects = optional_bool(obj, "seed_objects", ctx)?.unwrap_or(true);
            HostileBehavior::CorruptBytes {
                byte_offset,
                xor_mask,
                seed_objects,
            }
        }
        "return_tampered" => {
            let text = optional_str(obj, "tampered_text", ctx)?
                .unwrap_or("collective-hostile-tampered-object-bytes");
            if text.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.tampered_text: must not be empty"
                )));
            }
            HostileBehavior::ReturnTampered {
                payload: text.as_bytes().to_vec(),
            }
        }
        "silent_drop" => HostileBehavior::SilentDrop,
        "tarpit" => {
            let initial_delay =
                parse_optional_duration(obj, "initial_delay_ms", "initial_delay_ns", ctx)?
                    .unwrap_or_else(|| DurationNs::from_millis(200));
            let per_chunk_delay =
                parse_optional_duration(obj, "per_chunk_delay_ms", "per_chunk_delay_ns", ctx)?
                    .unwrap_or_else(|| DurationNs::from_secs(1));
            let chunk_bytes = optional_usize(obj, "chunk_bytes", ctx)?.unwrap_or(1).max(1);
            let total_chunks = optional_usize(obj, "total_chunks", ctx)?.unwrap_or(0);
            HostileBehavior::Tarpit {
                initial_delay,
                per_chunk_delay,
                chunk_bytes,
                total_chunks,
            }
        }
        "malformed_response" => HostileBehavior::MalformedResponse,
        "oversized_response" => {
            let extra_bytes = optional_usize(obj, "oversized_extra_bytes", ctx)?.unwrap_or(64);
            HostileBehavior::OversizedResponse { extra_bytes }
        }
        "unreachable" => HostileBehavior::Fail(TransportError::Unreachable),
        "overloaded" => HostileBehavior::Fail(TransportError::Overloaded),
        "rejected" => HostileBehavior::Fail(TransportError::Rejected),
        "not_found" => HostileBehavior::Fail(TransportError::NotFound),
        other => {
            return Err(ConfigError::new(format!(
                "{ctx}.behavior: unsupported behavior '{other}'"
            )));
        }
    };

    let cohort = optional_str(obj, "cohort", ctx)?.map(str::to_owned);
    let reachability_override = parse_reachability(obj, ctx)?;
    let storage_budget_bytes =
        optional_u64(obj, "storage_budget_bytes", ctx)?.unwrap_or(default_budget);
    let include_in_honest_known_peers =
        optional_bool(obj, "include_in_honest_known_peers", ctx)?.unwrap_or(true);

    Ok(HostilePeerGroupSpec {
        count,
        behavior,
        cohort,
        reachability_override,
        storage_budget_bytes,
        include_in_honest_known_peers,
    })
}
