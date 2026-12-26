//! Stage 2 lifecycle schedule specifications and parsers: replication,
//! host selection, departures, sleep outages, Merkle DAG edits, edition
//! retirements, and quiet edit window validation.

use std::collections::{BTreeMap, BTreeSet};

use collective_host::{
    DEFAULT_RECONCILE_INTERVAL, DEFAULT_REPLICATION_K_TARGET, DEFAULT_REPLICATION_WAKE_JITTER_MAX,
    MAX_TRACKED_ROOTS_LIMIT, RetireMode,
};
use collective_runtime::DurationNs;

use crate::json::JsonValue;

use super::dag::{DagSpec, MAX_DAG_LEAF_BYTES};
use super::scenario::{DatasetSpec, ScenarioWindows};
use super::workload::WorkloadSpec;
use super::{
    ConfigError, optional_bool, optional_f64, optional_str, optional_u64, optional_usize,
    parse_host_index_list, parse_optional_duration, parse_required_duration, reject_unknown_keys,
    require_array, require_object,
};

const DEFAULT_PREPEND_INSERT_BYTES: usize = 64;

/// Deterministic honest-host subset selector shared by `departures` and
/// `sleep_outages`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostSelectionSpec {
    /// Explicit deduplicated honest host indices.
    Explicit(Vec<usize>),
    /// Seeded deterministic fraction of honest hosts in basis points
    /// (`1..=10_000`), optionally forcing inclusion of the original publisher.
    Fraction {
        fraction_bps: u64,
        include_original_publisher: bool,
    },
}

/// Stage 2 background Merkle DAG replication schedule block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicationScheduleSpec {
    pub enabled: bool,
    pub k_target: usize,
    pub reconcile_interval: DurationNs,
    pub initial_jitter_max: DurationNs,
    pub wake_jitter_max: DurationNs,
    pub participating_hosts: Vec<usize>,
    pub host_budgets: BTreeMap<usize, u64>,
    pub volunteer_all_tracked_roots: bool,
    pub volunteer_hosts: BTreeSet<usize>,
    pub discover_roots_from_peers: bool,
    pub accept_announced_roots: bool,
    pub auto_track_published_roots: bool,
    pub announce_initial_roots: bool,
    pub max_tracked_roots: usize,
    pub warmup_convergence_window: DurationNs,
}

/// Scheduled permanent host departure wave and repair horizon `W_repair`
/// (ADR 0008 Dimension 2 Durability).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DepartureEventSpec {
    pub at_ns: u64,
    pub repair_horizon_ns: u64,
    pub selection: HostSelectionSpec,
    pub k_target_override: Option<usize>,
}

/// Scheduled temporary laptop sleep / wake outage interval (with optional
/// repeating diurnal period and per-host seeded stagger).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SleepOutageSpec {
    pub selection: HostSelectionSpec,
    pub sleep_at_ns: u64,
    pub duration_ns: u64,
    pub repeat_interval_ns: Option<u64>,
    pub until_ns: u64,
    pub stagger_max_ns: u64,
}

/// Target leaf or subtree selected by a scheduled Stage 2 DAG edit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EditTargetSpec {
    LeafIndex(usize),
    SeededRandomLeaf,
    SubtreePrefix(Vec<usize>),
}

/// Deterministic payload mutation applied to each target leaf during an edit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EditMutationSpec {
    /// Modify bytes in place without changing leaf byte length.
    #[default]
    InPlace,
    /// Generate a fresh deterministic replacement payload of optional target
    /// byte length (defaults to current leaf length).
    Replace { new_leaf_bytes: Option<usize> },
    /// Prepend `insert_bytes` deterministic bytes at the start of the leaf
    /// (byte-shifting insertion per ADR 0008).
    PrependInsert { insert_bytes: usize },
}

/// Scheduled quiet-background Merkle DAG edit event (`R1 -> R2`) with
/// convergence deadline `W_edit_max` (ADR 0008 Dimension 4 Edit Cost).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditEventSpec {
    pub at_ns: u64,
    pub convergence_deadline_ns: u64,
    pub editor_host: usize,
    pub target: EditTargetSpec,
    pub mutation: EditMutationSpec,
    pub pin_new_root: Option<bool>,
    pub announce: bool,
    pub allow_remote_fetch: bool,
    pub allow_concurrent_reads: bool,
}

/// Scheduled edition unpinning / garbage-collection retirement event
/// (ADR 0008 Dimension 3 Hosting Cost).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditionRetirementSpec {
    pub at_ns: u64,
    pub edition: usize,
    pub hosts: Option<Vec<usize>>,
    pub mode: RetireMode,
    pub untrack_root: bool,
    pub grace_period_ns: u64,
    pub remove_from_u_corpus: bool,
}

pub(super) fn parse_replication(
    val: &JsonValue,
    honest_count: usize,
    windows: &ScenarioWindows,
) -> Result<ReplicationScheduleSpec, ConfigError> {
    let ctx = "replication";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "enabled",
            "k_target",
            "reconcile_interval_ms",
            "reconcile_interval_ns",
            "initial_jitter_max_ms",
            "initial_jitter_max_ns",
            "wake_jitter_max_ms",
            "wake_jitter_max_ns",
            "participating_hosts",
            "host_budgets",
            "volunteer_all_tracked_roots",
            "volunteer_hosts",
            "discover_roots_from_peers",
            "accept_announced_roots",
            "auto_track_published_roots",
            "announce_initial_roots",
            "max_tracked_roots",
            "warmup_convergence_ms",
            "warmup_convergence_ns",
        ],
    )?;

    let enabled = optional_bool(obj, "enabled", ctx)?.unwrap_or(true);
    let k_target = optional_usize(obj, "k_target", ctx)?.unwrap_or(DEFAULT_REPLICATION_K_TARGET);
    if k_target == 0 {
        return Err(ConfigError::new("replication.k_target must be >= 1"));
    }

    let reconcile_interval =
        parse_optional_duration(obj, "reconcile_interval_ms", "reconcile_interval_ns", ctx)?
            .unwrap_or(DEFAULT_RECONCILE_INTERVAL);
    let initial_jitter_max =
        parse_optional_duration(obj, "initial_jitter_max_ms", "initial_jitter_max_ns", ctx)?
            .unwrap_or_else(|| reconcile_interval.min(DEFAULT_RECONCILE_INTERVAL));
    let wake_jitter_max =
        parse_optional_duration(obj, "wake_jitter_max_ms", "wake_jitter_max_ns", ctx)?
            .unwrap_or(DEFAULT_REPLICATION_WAKE_JITTER_MAX);

    let participating_hosts = match obj.get("participating_hosts") {
        None | Some(JsonValue::Null) => (0..honest_count).collect(),
        Some(v) => {
            let list = parse_host_index_list(v, "replication.participating_hosts", honest_count)?;
            if enabled && list.is_empty() {
                return Err(ConfigError::new(
                    "replication.participating_hosts must not be empty when replication is enabled",
                ));
            }
            list
        }
    };

    let mut host_budgets = BTreeMap::new();
    if let Some(bval) = obj.get("host_budgets")
        && !bval.is_null()
    {
        let bobj = require_object(bval, "replication.host_budgets")?;
        for (k, v) in bobj {
            let idx = k.parse::<usize>().map_err(|_| {
                ConfigError::new(format!(
                    "replication.host_budgets: invalid host index key '{k}'"
                ))
            })?;
            if idx >= honest_count {
                return Err(ConfigError::new(format!(
                    "replication.host_budgets.{k}: host index {idx} out of range (honest hosts: 0..{honest_count})"
                )));
            }
            let budget = v.as_u64().ok_or_else(|| {
                ConfigError::new(format!(
                    "replication.host_budgets.{k}: expected non-negative integer bytes"
                ))
            })?;
            host_budgets.insert(idx, budget);
        }
    }

    let volunteer_all_tracked_roots =
        optional_bool(obj, "volunteer_all_tracked_roots", ctx)?.unwrap_or(false);
    let volunteer_hosts: BTreeSet<usize> = match obj.get("volunteer_hosts") {
        None | Some(JsonValue::Null) => BTreeSet::new(),
        Some(v) => parse_host_index_list(v, "replication.volunteer_hosts", honest_count)?
            .into_iter()
            .collect(),
    };
    let discover_roots_from_peers =
        optional_bool(obj, "discover_roots_from_peers", ctx)?.unwrap_or(true);
    let accept_announced_roots = optional_bool(obj, "accept_announced_roots", ctx)?.unwrap_or(true);
    let auto_track_published_roots =
        optional_bool(obj, "auto_track_published_roots", ctx)?.unwrap_or(true);
    let announce_initial_roots = optional_bool(obj, "announce_initial_roots", ctx)?.unwrap_or(true);

    let max_tracked_roots =
        optional_usize(obj, "max_tracked_roots", ctx)?.unwrap_or(MAX_TRACKED_ROOTS_LIMIT);
    if max_tracked_roots == 0 || max_tracked_roots > MAX_TRACKED_ROOTS_LIMIT {
        return Err(ConfigError::new(format!(
            "replication.max_tracked_roots ({max_tracked_roots}) must be in 1..={MAX_TRACKED_ROOTS_LIMIT}"
        )));
    }

    let warmup_convergence_window =
        parse_optional_duration(obj, "warmup_convergence_ms", "warmup_convergence_ns", ctx)?
            .unwrap_or(windows.warmup);
    if warmup_convergence_window.as_nanos() > windows.t_end_ns() {
        return Err(ConfigError::new(format!(
            "replication.warmup_convergence ({}ns) exceeds scenario window end ({}ns)",
            warmup_convergence_window.as_nanos(),
            windows.t_end_ns()
        )));
    }

    Ok(ReplicationScheduleSpec {
        enabled,
        k_target,
        reconcile_interval,
        initial_jitter_max,
        wake_jitter_max,
        participating_hosts,
        host_budgets,
        volunteer_all_tracked_roots,
        volunteer_hosts,
        discover_roots_from_peers,
        accept_announced_roots,
        auto_track_published_roots,
        announce_initial_roots,
        max_tracked_roots,
        warmup_convergence_window,
    })
}

fn parse_host_selection(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
    honest_count: usize,
    primary_pub_idx: usize,
) -> Result<HostSelectionSpec, ConfigError> {
    let explicit_hosts = match obj.get("hosts") {
        None | Some(JsonValue::Null) => None,
        Some(v) => Some(parse_host_index_list(
            v,
            &format!("{ctx}.hosts"),
            honest_count,
        )?),
    };
    let fraction_bps = optional_u64(obj, "fraction_bps", ctx)?;
    let fraction = optional_f64(obj, "fraction", ctx)?;
    let include_original_publisher =
        optional_bool(obj, "include_original_publisher", ctx)?.unwrap_or(false);

    if fraction_bps.is_some() && fraction.is_some() {
        return Err(ConfigError::new(format!(
            "{ctx}: specify either 'fraction_bps' or 'fraction', not both"
        )));
    }
    let resolved_bps = match (fraction_bps, fraction) {
        (Some(bps), None) => {
            if bps == 0 || bps > 10_000 {
                return Err(ConfigError::new(format!(
                    "{ctx}.fraction_bps ({bps}) must be in 1..=10000"
                )));
            }
            Some(bps)
        }
        (None, Some(f)) => {
            if !(f > 0.0 && f <= 1.0) {
                return Err(ConfigError::new(format!(
                    "{ctx}.fraction ({f}) must be in (0.0, 1.0]"
                )));
            }
            let bps = ((f * 10_000.0).round() as u64).clamp(1, 10_000);
            Some(bps)
        }
        (None, None) => None,
        (Some(_), Some(_)) => unreachable!(),
    };

    match (explicit_hosts, resolved_bps) {
        (Some(_), Some(_)) => Err(ConfigError::new(format!(
            "{ctx}: specify either explicit 'hosts' or 'fraction'/'fraction_bps', not both"
        ))),
        (Some(mut list), None) => {
            if include_original_publisher && !list.contains(&primary_pub_idx) {
                list.push(primary_pub_idx);
            }
            if list.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.hosts must specify at least one host"
                )));
            }
            Ok(HostSelectionSpec::Explicit(list))
        }
        (None, Some(bps)) => Ok(HostSelectionSpec::Fraction {
            fraction_bps: bps,
            include_original_publisher,
        }),
        (None, None) => {
            if include_original_publisher {
                Ok(HostSelectionSpec::Explicit(vec![primary_pub_idx]))
            } else {
                Err(ConfigError::new(format!(
                    "{ctx}: must specify 'hosts', 'fraction'/'fraction_bps', or 'include_original_publisher: true'"
                )))
            }
        }
    }
}

pub(super) fn parse_departures(
    val: &JsonValue,
    honest_count: usize,
    primary_pub_idx: usize,
    windows: &ScenarioWindows,
) -> Result<Vec<DepartureEventSpec>, ConfigError> {
    match val {
        JsonValue::Object(_) => Ok(vec![parse_single_departure(
            val,
            "departures",
            honest_count,
            primary_pub_idx,
            windows,
        )?]),
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_departure(
                    item,
                    &format!("departures[{i}]"),
                    honest_count,
                    primary_pub_idx,
                    windows,
                )
            })
            .collect(),
        other => Err(ConfigError::new(format!(
            "departures: expected object or array, found {}",
            other.type_name()
        ))),
    }
}

fn parse_single_departure(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
    primary_pub_idx: usize,
    windows: &ScenarioWindows,
) -> Result<DepartureEventSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "at_ms",
            "at_ns",
            "repair_horizon_ms",
            "repair_horizon_ns",
            "hosts",
            "fraction_bps",
            "fraction",
            "include_original_publisher",
            "k_target",
        ],
    )?;

    let t_end = windows.t_end_ns();
    let at = parse_required_duration(obj, "at_ms", "at_ns", ctx)?;
    if at.as_nanos() >= t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: departure time {}ns must be strictly less than window end {t_end}ns",
            at.as_nanos()
        )));
    }

    let repair_horizon =
        parse_optional_duration(obj, "repair_horizon_ms", "repair_horizon_ns", ctx)?
            .unwrap_or_else(|| DurationNs::from_nanos(t_end - at.as_nanos()));
    if repair_horizon.is_zero() {
        return Err(ConfigError::new(format!(
            "{ctx}: repair_horizon (W_repair) must be > 0"
        )));
    }
    let deadline = at.as_nanos().checked_add(repair_horizon.as_nanos());
    if deadline.is_none_or(|d| d > t_end) {
        return Err(ConfigError::new(format!(
            "{ctx}: at + repair_horizon exceeds scenario window end {t_end}ns"
        )));
    }

    let selection = parse_host_selection(obj, ctx, honest_count, primary_pub_idx)?;
    let k_target_override = optional_usize(obj, "k_target", ctx)?;
    if k_target_override == Some(0) {
        return Err(ConfigError::new(format!("{ctx}.k_target must be >= 1")));
    }

    Ok(DepartureEventSpec {
        at_ns: at.as_nanos(),
        repair_horizon_ns: repair_horizon.as_nanos(),
        selection,
        k_target_override,
    })
}

pub(super) fn parse_sleep_outages(
    val: &JsonValue,
    honest_count: usize,
    primary_pub_idx: usize,
    windows: &ScenarioWindows,
) -> Result<Vec<SleepOutageSpec>, ConfigError> {
    match val {
        JsonValue::Object(_) => Ok(vec![parse_single_sleep_outage(
            val,
            "sleep_outages",
            honest_count,
            primary_pub_idx,
            windows,
        )?]),
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_sleep_outage(
                    item,
                    &format!("sleep_outages[{i}]"),
                    honest_count,
                    primary_pub_idx,
                    windows,
                )
            })
            .collect(),
        other => Err(ConfigError::new(format!(
            "sleep_outages: expected object or array, found {}",
            other.type_name()
        ))),
    }
}

fn parse_single_sleep_outage(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
    primary_pub_idx: usize,
    windows: &ScenarioWindows,
) -> Result<SleepOutageSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "hosts",
            "fraction_bps",
            "fraction",
            "include_original_publisher",
            "sleep_at_ms",
            "sleep_at_ns",
            "duration_ms",
            "duration_ns",
            "wake_at_ms",
            "wake_at_ns",
            "repeat_interval_ms",
            "repeat_interval_ns",
            "until_ms",
            "until_ns",
            "stagger_max_ms",
            "stagger_max_ns",
        ],
    )?;

    let t_end = windows.t_end_ns();
    let selection = parse_host_selection(obj, ctx, honest_count, primary_pub_idx)?;
    let sleep_at = parse_required_duration(obj, "sleep_at_ms", "sleep_at_ns", ctx)?;
    if sleep_at.as_nanos() >= t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: sleep_at {}ns must be strictly less than window end {t_end}ns",
            sleep_at.as_nanos()
        )));
    }

    let duration_opt = parse_optional_duration(obj, "duration_ms", "duration_ns", ctx)?;
    let wake_at_opt = parse_optional_duration(obj, "wake_at_ms", "wake_at_ns", ctx)?;
    let duration = match (duration_opt, wake_at_opt) {
        (Some(_), Some(_)) => {
            return Err(ConfigError::new(format!(
                "{ctx}: specify either 'duration_*' or 'wake_at_*', not both"
            )));
        }
        (Some(d), None) => d,
        (None, Some(w)) => {
            if w <= sleep_at {
                return Err(ConfigError::new(format!(
                    "{ctx}: wake_at must be strictly greater than sleep_at"
                )));
            }
            DurationNs::from_nanos(w.as_nanos() - sleep_at.as_nanos())
        }
        (None, None) => {
            return Err(ConfigError::new(format!(
                "{ctx}: must specify 'duration_ms'/'duration_ns' or 'wake_at_ms'/'wake_at_ns'"
            )));
        }
    };
    if duration.is_zero() {
        return Err(ConfigError::new(format!("{ctx}: duration must be > 0")));
    }

    let repeat_interval =
        parse_optional_duration(obj, "repeat_interval_ms", "repeat_interval_ns", ctx)?;
    if let Some(rep) = repeat_interval
        && rep <= duration
    {
        return Err(ConfigError::new(format!(
            "{ctx}: repeat_interval must be strictly greater than sleep duration"
        )));
    }

    let until = parse_optional_duration(obj, "until_ms", "until_ns", ctx)?
        .unwrap_or_else(|| DurationNs::from_nanos(t_end));
    if until < sleep_at || until.as_nanos() > t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: until must lie within [sleep_at, t_end]"
        )));
    }

    let stagger_max = parse_optional_duration(obj, "stagger_max_ms", "stagger_max_ns", ctx)?
        .unwrap_or(DurationNs::ZERO);

    if repeat_interval.is_none()
        && sleep_at
            .as_nanos()
            .checked_add(duration.as_nanos())
            .is_none_or(|w| w > t_end)
    {
        return Err(ConfigError::new(format!(
            "{ctx}: non-repeating sleep_at + duration exceeds scenario window end {t_end}ns"
        )));
    }

    Ok(SleepOutageSpec {
        selection,
        sleep_at_ns: sleep_at.as_nanos(),
        duration_ns: duration.as_nanos(),
        repeat_interval_ns: repeat_interval.map(DurationNs::as_nanos),
        until_ns: until.as_nanos(),
        stagger_max_ns: stagger_max.as_nanos(),
    })
}

pub(super) fn parse_edits(
    val: &JsonValue,
    honest_count: usize,
    dataset: &DatasetSpec,
    windows: &ScenarioWindows,
) -> Result<Vec<EditEventSpec>, ConfigError> {
    let DatasetSpec::Dag(dag) = dataset else {
        return Err(ConfigError::new(
            "edits schedule block requires a 'dag' dataset specification",
        ));
    };

    let edits = match val {
        JsonValue::Object(_) => vec![parse_single_edit(val, "edits", honest_count, dag, windows)?],
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_edit(item, &format!("edits[{i}]"), honest_count, dag, windows)
            })
            .collect::<Result<Vec<_>, _>>()?,
        other => {
            return Err(ConfigError::new(format!(
                "edits: expected object or array, found {}",
                other.type_name()
            )));
        }
    };

    for i in 1..edits.len() {
        if edits[i].at_ns < edits[i - 1].at_ns {
            return Err(ConfigError::new(format!(
                "edits[{i}].at ({}ns) must be >= edits[{}].at ({}ns) so edition indices remain chronological",
                edits[i].at_ns,
                i - 1,
                edits[i - 1].at_ns
            )));
        }
        let prev_end = edits[i - 1]
            .at_ns
            .saturating_add(edits[i - 1].convergence_deadline_ns);
        if edits[i].at_ns < prev_end {
            return Err(ConfigError::new(format!(
                "edits[{i}].at ({}ns) overlaps preceding edit window edits[{}] [{}ns, {prev_end}ns]; sequential edits must have non-overlapping windows",
                edits[i].at_ns,
                i - 1,
                edits[i - 1].at_ns
            )));
        }
    }

    Ok(edits)
}

fn parse_single_edit(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
    dag: &DagSpec,
    windows: &ScenarioWindows,
) -> Result<EditEventSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "at_ms",
            "at_ns",
            "convergence_deadline_ms",
            "convergence_deadline_ns",
            "editor_host",
            "leaf_index",
            "leaf_selection",
            "subtree_prefix",
            "mutation",
            "new_leaf_bytes",
            "insert_bytes",
            "pin_new_root",
            "announce",
            "allow_remote_fetch",
            "allow_concurrent_reads",
        ],
    )?;

    let t_end = windows.t_end_ns();
    let at = parse_required_duration(obj, "at_ms", "at_ns", ctx)?;
    if at.as_nanos() >= t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: edit time {}ns must be strictly less than window end {t_end}ns",
            at.as_nanos()
        )));
    }

    let deadline_dur = parse_optional_duration(
        obj,
        "convergence_deadline_ms",
        "convergence_deadline_ns",
        ctx,
    )?
    .unwrap_or_else(|| DurationNs::from_nanos(t_end - at.as_nanos()));
    if deadline_dur.is_zero() {
        return Err(ConfigError::new(format!(
            "{ctx}: convergence_deadline (W_edit_max) must be > 0"
        )));
    }
    if at
        .as_nanos()
        .checked_add(deadline_dur.as_nanos())
        .is_none_or(|d| d > t_end)
    {
        return Err(ConfigError::new(format!(
            "{ctx}: at + convergence_deadline exceeds scenario window end {t_end}ns"
        )));
    }

    let editor_host = optional_usize(obj, "editor_host", ctx)?.unwrap_or(dag.publisher_hosts[0]);
    if editor_host >= honest_count {
        return Err(ConfigError::new(format!(
            "{ctx}.editor_host: {editor_host} out of range (honest hosts: 0..{honest_count})"
        )));
    }

    let leaf_index = optional_usize(obj, "leaf_index", ctx)?;
    let leaf_selection = optional_str(obj, "leaf_selection", ctx)?;
    let subtree_prefix = match obj.get("subtree_prefix") {
        None | Some(JsonValue::Null) => None,
        Some(v) => {
            let arr = require_array(v, &format!("{ctx}.subtree_prefix"))?;
            if arr.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.subtree_prefix must not be empty"
                )));
            }
            if dag.depth == 0 {
                return Err(ConfigError::new(format!(
                    "{ctx}.subtree_prefix is invalid when dag.depth == 0"
                )));
            }
            if arr.len() > dag.depth {
                return Err(ConfigError::new(format!(
                    "{ctx}.subtree_prefix length {} exceeds dag.depth ({})",
                    arr.len(),
                    dag.depth
                )));
            }
            let mut prefix = Vec::with_capacity(arr.len());
            for (idx, item) in arr.iter().enumerate() {
                let d = item.as_usize().ok_or_else(|| {
                    ConfigError::new(format!(
                        "{ctx}.subtree_prefix[{idx}]: expected non-negative branch digit"
                    ))
                })?;
                if d >= dag.fan_out {
                    return Err(ConfigError::new(format!(
                        "{ctx}.subtree_prefix[{idx}]: digit {d} >= dag.fan_out ({})",
                        dag.fan_out
                    )));
                }
                prefix.push(d);
            }
            // Verify at least one leaf in `0..dag.leaf_count` falls under this prefix.
            let mut min_leaf_under_prefix: u128 = 0;
            for &digit in &prefix {
                min_leaf_under_prefix = min_leaf_under_prefix
                    .saturating_mul(dag.fan_out as u128)
                    .saturating_add(digit as u128);
            }
            for _ in prefix.len()..dag.depth {
                min_leaf_under_prefix = min_leaf_under_prefix.saturating_mul(dag.fan_out as u128);
            }
            if min_leaf_under_prefix >= dag.leaf_count as u128 {
                return Err(ConfigError::new(format!(
                    "{ctx}.subtree_prefix {prefix:?} matches zero leaves in dag (leaf_count={})",
                    dag.leaf_count
                )));
            }
            Some(prefix)
        }
    };

    let specified_targets = usize::from(leaf_index.is_some())
        + usize::from(leaf_selection.is_some())
        + usize::from(subtree_prefix.is_some());
    if specified_targets > 1 {
        return Err(ConfigError::new(format!(
            "{ctx}: specify at most one of 'leaf_index', 'leaf_selection', or 'subtree_prefix'"
        )));
    }

    let target = if let Some(idx) = leaf_index {
        if idx >= dag.leaf_count {
            return Err(ConfigError::new(format!(
                "{ctx}.leaf_index: {idx} out of range (dag leaf_count: {})",
                dag.leaf_count
            )));
        }
        EditTargetSpec::LeafIndex(idx)
    } else if let Some(prefix) = subtree_prefix {
        EditTargetSpec::SubtreePrefix(prefix)
    } else if let Some(sel) = leaf_selection {
        match sel {
            "seeded_random" => EditTargetSpec::SeededRandomLeaf,
            other => {
                return Err(ConfigError::new(format!(
                    "{ctx}.leaf_selection: invalid value '{other}' (expected 'seeded_random')"
                )));
            }
        }
    } else {
        EditTargetSpec::SeededRandomLeaf
    };

    let new_leaf_bytes = optional_usize(obj, "new_leaf_bytes", ctx)?;
    let insert_bytes = optional_usize(obj, "insert_bytes", ctx)?;
    let mutation = match optional_str(obj, "mutation", ctx)? {
        None | Some("in_place") => {
            if new_leaf_bytes.is_some() || insert_bytes.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}: 'new_leaf_bytes'/'insert_bytes' are not valid for 'in_place' mutation"
                )));
            }
            EditMutationSpec::InPlace
        }
        Some("replace") => {
            if insert_bytes.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}: 'insert_bytes' is only valid for 'prepend_insert' mutation"
                )));
            }
            if let Some(bytes) = new_leaf_bytes
                && (bytes == 0 || bytes > MAX_DAG_LEAF_BYTES)
            {
                return Err(ConfigError::new(format!(
                    "{ctx}.new_leaf_bytes ({bytes}) must be in 1..={MAX_DAG_LEAF_BYTES}"
                )));
            }
            EditMutationSpec::Replace { new_leaf_bytes }
        }
        Some("prepend_insert") => {
            if new_leaf_bytes.is_some() {
                return Err(ConfigError::new(format!(
                    "{ctx}: 'new_leaf_bytes' is only valid for 'replace' mutation"
                )));
            }
            let n = insert_bytes.unwrap_or(DEFAULT_PREPEND_INSERT_BYTES);
            if n == 0 || dag.max_leaf_bytes.saturating_add(n) > MAX_DAG_LEAF_BYTES {
                return Err(ConfigError::new(format!(
                    "{ctx}.insert_bytes ({n}) must be >= 1 and keep leaf bytes <= {MAX_DAG_LEAF_BYTES}"
                )));
            }
            EditMutationSpec::PrependInsert { insert_bytes: n }
        }
        Some(other) => {
            return Err(ConfigError::new(format!(
                "{ctx}.mutation: invalid value '{other}' (expected 'in_place', 'replace', or 'prepend_insert')"
            )));
        }
    };

    let pin_new_root = optional_bool(obj, "pin_new_root", ctx)?;
    let announce = optional_bool(obj, "announce", ctx)?.unwrap_or(true);
    let allow_remote_fetch = optional_bool(obj, "allow_remote_fetch", ctx)?.unwrap_or(false);
    let allow_concurrent_reads =
        optional_bool(obj, "allow_concurrent_reads", ctx)?.unwrap_or(false);

    Ok(EditEventSpec {
        at_ns: at.as_nanos(),
        convergence_deadline_ns: deadline_dur.as_nanos(),
        editor_host,
        target,
        mutation,
        pin_new_root,
        announce,
        allow_remote_fetch,
        allow_concurrent_reads,
    })
}

pub(super) fn parse_edition_retirements(
    val: &JsonValue,
    honest_count: usize,
    edits: &[EditEventSpec],
    windows: &ScenarioWindows,
) -> Result<Vec<EditionRetirementSpec>, ConfigError> {
    match val {
        JsonValue::Object(_) => Ok(vec![parse_single_retirement(
            val,
            "edition_retirements",
            honest_count,
            edits,
            windows,
        )?]),
        JsonValue::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                parse_single_retirement(
                    item,
                    &format!("edition_retirements[{i}]"),
                    honest_count,
                    edits,
                    windows,
                )
            })
            .collect(),
        other => Err(ConfigError::new(format!(
            "edition_retirements: expected object or array, found {}",
            other.type_name()
        ))),
    }
}

fn parse_single_retirement(
    val: &JsonValue,
    ctx: &str,
    honest_count: usize,
    edits: &[EditEventSpec],
    windows: &ScenarioWindows,
) -> Result<EditionRetirementSpec, ConfigError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "at_ms",
            "at_ns",
            "edition",
            "hosts",
            "mode",
            "untrack_root",
            "grace_period_ms",
            "grace_period_ns",
            "remove_from_u_corpus",
        ],
    )?;

    let t_end = windows.t_end_ns();
    let at = parse_required_duration(obj, "at_ms", "at_ns", ctx)?;
    if at.as_nanos() > t_end {
        return Err(ConfigError::new(format!(
            "{ctx}: retirement time {}ns exceeds window end {t_end}ns",
            at.as_nanos()
        )));
    }

    let edition = optional_usize(obj, "edition", ctx)?.unwrap_or(0);
    let total_editions = 1 + edits.len();
    if edition >= total_editions {
        return Err(ConfigError::new(format!(
            "{ctx}.edition ({edition}) out of range (scenario defines {total_editions} edition(s): 0..{total_editions})"
        )));
    }
    if edition > 0 && at.as_nanos() < edits[edition - 1].at_ns {
        return Err(ConfigError::new(format!(
            "{ctx}: cannot retire edition {edition} at {}ns before it is created at {}ns",
            at.as_nanos(),
            edits[edition - 1].at_ns
        )));
    }

    let hosts = match obj.get("hosts") {
        None | Some(JsonValue::Null) => None,
        Some(v) => {
            let list = parse_host_index_list(v, &format!("{ctx}.hosts"), honest_count)?;
            if list.is_empty() {
                return Err(ConfigError::new(format!(
                    "{ctx}.hosts must not be empty when specified"
                )));
            }
            Some(list)
        }
    };

    let mode = match optional_str(obj, "mode", ctx)? {
        None | Some("collect_unreferenced") => RetireMode::CollectUnreferenced,
        Some("unpin_only") => RetireMode::UnpinOnly,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "{ctx}.mode: invalid value '{other}' (expected 'collect_unreferenced' or 'unpin_only')"
            )));
        }
    };

    let untrack_root = optional_bool(obj, "untrack_root", ctx)?.unwrap_or(true);
    let grace_period = parse_optional_duration(obj, "grace_period_ms", "grace_period_ns", ctx)?
        .unwrap_or(DurationNs::ZERO);
    if at.as_nanos().checked_add(grace_period.as_nanos()).is_none() {
        return Err(ConfigError::new(format!(
            "{ctx}: at + grace_period overflows u64 nanoseconds"
        )));
    }
    let remove_from_u_corpus = optional_bool(obj, "remove_from_u_corpus", ctx)?.unwrap_or(true);

    Ok(EditionRetirementSpec {
        at_ns: at.as_nanos(),
        edition,
        hosts,
        mode,
        untrack_root,
        grace_period_ns: grace_period.as_nanos(),
        remove_from_u_corpus,
    })
}

pub(super) fn validate_quiet_edit_windows(
    workload: &WorkloadSpec,
    edits: &[EditEventSpec],
    windows: &ScenarioWindows,
) -> Result<(), ConfigError> {
    let read_timeout_ns = windows.read_timeout.as_nanos();
    for (edit_idx, edit) in edits.iter().enumerate() {
        if edit.allow_concurrent_reads {
            continue;
        }
        let win_start = edit.at_ns;
        let win_end = edit.at_ns.saturating_add(edit.convergence_deadline_ns);

        for (req_idx, req) in workload.requests.iter().enumerate() {
            let req_active_end = req.at_ns.saturating_add(read_timeout_ns);
            if req.at_ns <= win_end && req_active_end >= win_start {
                return Err(ConfigError::new(format!(
                    "workload.requests[{req_idx}] active window [{}ns, {req_active_end}ns] (including read_timeout={read_timeout_ns}ns) overlaps quiet edit window edits[{edit_idx}] [{win_start}ns, {win_end}ns] (ADR 0008 forbids unrelated concurrent reader traffic during edit windows; set edits[{edit_idx}].allow_concurrent_reads = true to override)",
                    req.at_ns
                )));
            }
        }
        if let Some(periodic) = &workload.periodic {
            let periodic_active_end = periodic.end_ns.saturating_add(read_timeout_ns);
            if periodic.start_ns <= win_end && periodic_active_end >= win_start {
                return Err(ConfigError::new(format!(
                    "workload.periodic active window [{}ns, {periodic_active_end}ns] (including read_timeout={read_timeout_ns}ns) overlaps quiet edit window edits[{edit_idx}] [{win_start}ns, {win_end}ns] (ADR 0008; set allow_concurrent_reads = true to override)",
                    periodic.start_ns
                )));
            }
        }
        if let Some(random) = &workload.random
            && random.count > 0
        {
            let random_active_end = random.end_ns.saturating_add(read_timeout_ns);
            if random.start_ns <= win_end && random_active_end >= win_start {
                return Err(ConfigError::new(format!(
                    "workload.random active window [{}ns, {random_active_end}ns] (including read_timeout={read_timeout_ns}ns) overlaps quiet edit window edits[{edit_idx}] [{win_start}ns, {win_end}ns] (ADR 0008; set allow_concurrent_reads = true to override)",
                    random.start_ns
                )));
            }
        }
    }
    Ok(())
}
