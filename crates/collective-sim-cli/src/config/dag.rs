//! Stage 2 synthetic Merkle DAG dataset specification (`DagSpec`), bounded
//! intra-edition DAG sharing (`DagSharingSpec`), prefix/range helpers, and
//! `public`-mode sharing invariant validation.

use std::collections::{BTreeMap, BTreeSet};

use collective_object::{CompressionCodec, ObjectBounds};

use crate::json::JsonValue;

use super::scenario::FixturePublishMode;
use super::{
    ConfigError, optional_bool, optional_str, optional_u64, optional_usize, parse_host_index_list,
    reject_unknown_keys, require_array, require_field, require_object, require_usize,
};

const DEFAULT_DAG_LEAF_BYTES: usize = 4096;
const MAX_DAG_DEPTH: usize = 8;
const MAX_DAG_LEAVES: usize = 65_536;

/// Default bounded fan-in ceiling for intra-edition DAG sharing (`1` canonical
/// source + up to `15` cross-branch target references).
pub const DEFAULT_MAX_SHARING_FAN_IN: usize = 16;

/// Maximum allowed fan-in ceiling for intra-edition DAG sharing.
pub const MAX_SHARING_FAN_IN: usize = 64;

/// Maximum logical leaf payload bytes (2 MiB, safely under the 4 MiB draft raw
/// object ceiling after envelope, codec, and AEAD framing).
pub const MAX_DAG_LEAF_BYTES: usize = 2 * 1024 * 1024;

/// Explicit cross-branch shared-leaf rule mapping one canonical leaf index to
/// one or more target leaf indices under distinct parent branches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedLeafRule {
    pub source: usize,
    pub targets: Vec<usize>,
}

/// Explicit cross-branch shared-interior-subtree rule mapping one canonical
/// interior branch prefix (`2 <= depth < dag.depth`) to one or more target
/// prefixes at the exact same depth with equal leaf span and distinct parent
/// branches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedSubtreeRule {
    pub source: Vec<usize>,
    pub targets: Vec<Vec<usize>>,
}

/// Bounded opt-in intra-edition DAG sharing configuration for [`DagSpec`]
/// (ADR 0008, ADR 0014).
///
/// Omit `dag.sharing` or set it to `null` for the original tree generator.
/// Otherwise specify at least one explicit rule or positive sharing rate:
///
/// - `shared_leaves` uses leaf indices for `source` and `targets` (depth >= 2).
///   `shared_subtrees` uses branch-digit arrays of equal length and full leaf
///   span (`2 <= length < dag.depth`). A rule must span distinct parents.
///   Do not chain aliases, nest targets, or put a source inside a target.
/// - `subtree_share_bps` and `leaf_share_bps` range from 0 to 10,000. Seeded
///   sharing resolves subtrees before leaves. `subtree_depth` defaults to
///   `dag.depth - 1` and is valid only for a positive subtree rate.
///
/// `max_fan_in` (2 to 64, default 16) includes the source. In `public` mode
/// short payloads can yield identical CIDs even without an explicit alias.
/// Validation checks for branch collisions and excess fan-in using known
/// payload equivalences; construction checks the actual encoded CIDs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagSharingSpec {
    pub shared_leaves: Vec<SharedLeafRule>,
    pub shared_subtrees: Vec<SharedSubtreeRule>,
    pub leaf_share_bps: u64,
    pub subtree_share_bps: u64,
    pub subtree_depth: Option<usize>,
    pub max_fan_in: usize,
}

impl DagSharingSpec {
    /// Return `true` if this sharing configuration uses seeded parameterized
    /// sharing (`leaf_share_bps > 0` or `subtree_share_bps > 0`).
    #[must_use]
    pub const fn uses_rng(&self) -> bool {
        self.leaf_share_bps > 0 || self.subtree_share_bps > 0
    }
}

/// Generic synthetic Merkle DAG workload specification (ADR 0008 Stage 2).
///
/// Models representative file/directory tree and shared-DAG shapes
/// parameterized by depth, fan-out, leaf payload sizes, encryption mode, and
/// optional bounded intra-edition sharing using schema-agnostic
/// `collective_host::DagNode` (`Leaf` / key-sorted `Branch`, entity `0x85`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagSpec {
    pub depth: usize,
    pub fan_out: usize,
    pub leaf_count: usize,
    pub min_leaf_bytes: usize,
    pub max_leaf_bytes: usize,
    pub publish_mode: FixturePublishMode,
    pub leaf_compression: CompressionCodec,
    pub pin_published_roots: bool,
    pub publisher_hosts: Vec<usize>,
    pub initial_replica_hosts: Vec<usize>,
    pub sharing: Option<DagSharingSpec>,
}

impl DagSpec {
    /// Return all honest host indices holding the initial durable DAG copy at
    /// `t = 0`.
    #[must_use]
    pub fn initial_holder_hosts(&self) -> BTreeSet<usize> {
        let mut holders = BTreeSet::new();
        holders.extend(self.publisher_hosts.iter().copied());
        holders.extend(self.initial_replica_hosts.iter().copied());
        holders
    }
}

fn parse_publish_mode_str(val: &str, ctx: &str) -> Result<FixturePublishMode, ConfigError> {
    match val {
        "public" => Ok(FixturePublishMode::Public),
        "keyed" => Ok(FixturePublishMode::Keyed),
        "keyed_envelope" => Ok(FixturePublishMode::KeyedEnvelope),
        other => Err(ConfigError::new(format!(
            "{ctx}: invalid value '{other}' (expected 'public', 'keyed', or 'keyed_envelope')"
        ))),
    }
}

pub(super) fn parse_dag(val: &JsonValue, honest_count: usize) -> Result<DagSpec, ConfigError> {
    let ctx = "dag";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "depth",
            "fan_out",
            "leaf_count",
            "leaf_bytes",
            "min_leaf_bytes",
            "max_leaf_bytes",
            "publish_mode",
            "encryption_mode",
            "leaf_compression",
            "pin_published_roots",
            "publisher_hosts",
            "initial_replica_hosts",
            "sharing",
        ],
    )?;

    let depth = require_usize(obj, "depth", ctx)?;
    if depth > MAX_DAG_DEPTH {
        return Err(ConfigError::new(format!(
            "dag.depth ({depth}) exceeds maximum {MAX_DAG_DEPTH}"
        )));
    }

    let max_links = ObjectBounds::DRAFT_DEFAULT.max_links;
    let fan_out = if depth == 0 {
        let f = optional_usize(obj, "fan_out", ctx)?.unwrap_or(1);
        if f != 1 {
            return Err(ConfigError::new(
                "dag.fan_out must be 1 (or omitted) when dag.depth == 0",
            ));
        }
        1
    } else {
        let f = require_usize(obj, "fan_out", ctx)?;
        if f == 0 {
            return Err(ConfigError::new(
                "dag.fan_out must be >= 1 when dag.depth >= 1",
            ));
        }
        if f > max_links {
            return Err(ConfigError::new(format!(
                "dag.fan_out ({f}) exceeds normative max_links ({max_links})"
            )));
        }
        f
    };

    let max_leaves_for_shape: u128 = if depth == 0 {
        1
    } else {
        let mut prod: u128 = 1;
        for _ in 0..depth {
            prod = prod.saturating_mul(fan_out as u128);
            if prod > MAX_DAG_LEAVES as u128 {
                break;
            }
        }
        prod
    };

    let leaf_count = match optional_usize(obj, "leaf_count", ctx)? {
        Some(explicit) => {
            if explicit == 0 {
                return Err(ConfigError::new("dag.leaf_count must be >= 1"));
            }
            if explicit > MAX_DAG_LEAVES {
                return Err(ConfigError::new(format!(
                    "dag.leaf_count ({explicit}) exceeds maximum {MAX_DAG_LEAVES}"
                )));
            }
            if (explicit as u128) > max_leaves_for_shape {
                return Err(ConfigError::new(format!(
                    "dag.leaf_count ({explicit}) exceeds fan_out^depth ({max_leaves_for_shape})"
                )));
            }
            explicit
        }
        None => {
            if max_leaves_for_shape > MAX_DAG_LEAVES as u128 {
                return Err(ConfigError::new(format!(
                    "dag fan_out^depth ({fan_out}^{depth}) exceeds maximum {MAX_DAG_LEAVES} leaves; specify an explicit 'leaf_count' or smaller depth/fan_out"
                )));
            }
            max_leaves_for_shape as usize
        }
    };

    let fixed_leaf = optional_usize(obj, "leaf_bytes", ctx)?;
    let min_leaf = optional_usize(obj, "min_leaf_bytes", ctx)?;
    let max_leaf = optional_usize(obj, "max_leaf_bytes", ctx)?;
    let (min_leaf_bytes, max_leaf_bytes) = match (fixed_leaf, min_leaf, max_leaf) {
        (Some(_), Some(_), _) | (Some(_), _, Some(_)) => {
            return Err(ConfigError::new(
                "dag: specify either 'leaf_bytes' or 'min_leaf_bytes'/'max_leaf_bytes', not both",
            ));
        }
        (Some(bytes), None, None) => (bytes, bytes),
        (None, Some(min_b), Some(max_b)) => (min_b, max_b),
        (None, Some(_), None) | (None, None, Some(_)) => {
            return Err(ConfigError::new(
                "dag: 'min_leaf_bytes' and 'max_leaf_bytes' must be specified together",
            ));
        }
        (None, None, None) => (DEFAULT_DAG_LEAF_BYTES, DEFAULT_DAG_LEAF_BYTES),
    };
    if min_leaf_bytes == 0 {
        return Err(ConfigError::new("dag leaf byte size must be >= 1"));
    }
    if max_leaf_bytes < min_leaf_bytes {
        return Err(ConfigError::new(format!(
            "dag.max_leaf_bytes ({max_leaf_bytes}) must be >= dag.min_leaf_bytes ({min_leaf_bytes})"
        )));
    }
    if max_leaf_bytes > MAX_DAG_LEAF_BYTES {
        return Err(ConfigError::new(format!(
            "dag leaf byte size ({max_leaf_bytes}) exceeds maximum {MAX_DAG_LEAF_BYTES}"
        )));
    }

    let publish_mode_str = optional_str(obj, "publish_mode", ctx)?;
    let encryption_mode_str = optional_str(obj, "encryption_mode", ctx)?;
    let publish_mode = match (publish_mode_str, encryption_mode_str) {
        (Some(_), Some(_)) => {
            return Err(ConfigError::new(
                "dag: specify either 'publish_mode' or 'encryption_mode', not both",
            ));
        }
        (Some(s), None) => parse_publish_mode_str(s, "dag.publish_mode")?,
        (None, Some(s)) => parse_publish_mode_str(s, "dag.encryption_mode")?,
        (None, None) => FixturePublishMode::Public,
    };

    let leaf_compression = match optional_str(obj, "leaf_compression", ctx)? {
        None | Some("none") => CompressionCodec::NONE,
        Some("draft_v1") => CompressionCodec::DRAFT_V1,
        Some(other) => {
            return Err(ConfigError::new(format!(
                "dag.leaf_compression: invalid value '{other}' (expected 'none' or 'draft_v1')"
            )));
        }
    };

    let pin_published_roots = optional_bool(obj, "pin_published_roots", ctx)?.unwrap_or(true);

    let publisher_hosts = match obj.get("publisher_hosts") {
        None | Some(JsonValue::Null) => vec![0],
        Some(v) => {
            let list = parse_host_index_list(v, "dag.publisher_hosts", honest_count)?;
            if list.is_empty() {
                return Err(ConfigError::new(
                    "dag.publisher_hosts must specify at least one honest host",
                ));
            }
            list
        }
    };

    let initial_replica_hosts = match obj.get("initial_replica_hosts") {
        None | Some(JsonValue::Null) => Vec::new(),
        Some(v) => parse_host_index_list(v, "dag.initial_replica_hosts", honest_count)?,
    };

    let sharing = match obj.get("sharing") {
        None | Some(JsonValue::Null) => None,
        Some(v) => Some(parse_dag_sharing(
            v,
            depth,
            fan_out,
            leaf_count,
            min_leaf_bytes,
            max_leaf_bytes,
            publish_mode,
        )?),
    };

    Ok(DagSpec {
        depth,
        fan_out,
        leaf_count,
        min_leaf_bytes,
        max_leaf_bytes,
        publish_mode,
        leaf_compression,
        pin_published_roots,
        publisher_hosts,
        initial_replica_hosts,
        sharing,
    })
}

fn prefix_leaf_range(
    prefix: &[usize],
    depth: usize,
    fan_out: usize,
    leaf_count: usize,
) -> (usize, usize) {
    let mut start: u128 = 0;
    for &digit in prefix {
        start = start
            .saturating_mul(fan_out as u128)
            .saturating_add(digit as u128);
    }
    let mut span: u128 = 1;
    for _ in prefix.len()..depth {
        start = start.saturating_mul(fan_out as u128);
        span = span.saturating_mul(fan_out as u128);
    }
    let end = start.saturating_add(span).min(leaf_count as u128);
    if start >= end {
        (0, 0)
    } else {
        (start as usize, end as usize)
    }
}

fn full_subtree_leaf_span(depth: usize, level: usize, fan_out: usize) -> Option<usize> {
    let mut span: u128 = 1;
    for _ in level..depth {
        span = span.checked_mul(fan_out as u128)?;
        if span > MAX_DAG_LEAVES as u128 {
            return None;
        }
    }
    usize::try_from(span).ok()
}

fn prefix_is_ancestor(ancestor: &[usize], descendant: &[usize]) -> bool {
    ancestor.len() <= descendant.len() && descendant[..ancestor.len()] == *ancestor
}

fn ranges_overlap(a: (usize, usize), b: (usize, usize)) -> bool {
    a.0 < b.1 && b.0 < a.1
}

fn parse_dag_prefix(
    val: &JsonValue,
    ctx: &str,
    depth: usize,
    fan_out: usize,
) -> Result<Vec<usize>, ConfigError> {
    let arr = require_array(val, ctx)?;
    if arr.len() < 2 || arr.len() >= depth {
        return Err(ConfigError::new(format!(
            "{ctx}: subtree prefix length {} must satisfy 2 <= len < dag.depth ({depth}) so shared interior subtrees span distinct parent branches",
            arr.len()
        )));
    }
    let mut out = Vec::with_capacity(arr.len());
    for (i, item) in arr.iter().enumerate() {
        let d = item.as_usize().ok_or_else(|| {
            ConfigError::new(format!("{ctx}[{i}]: expected non-negative branch digit"))
        })?;
        if d >= fan_out {
            return Err(ConfigError::new(format!(
                "{ctx}[{i}]: branch digit {d} >= dag.fan_out ({fan_out})"
            )));
        }
        out.push(d);
    }
    Ok(out)
}

fn parse_dag_sharing(
    val: &JsonValue,
    depth: usize,
    fan_out: usize,
    leaf_count: usize,
    min_leaf_bytes: usize,
    max_leaf_bytes: usize,
    publish_mode: FixturePublishMode,
) -> Result<DagSharingSpec, ConfigError> {
    let ctx = "dag.sharing";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "shared_leaves",
            "shared_subtrees",
            "leaf_share_bps",
            "subtree_share_bps",
            "subtree_depth",
            "max_fan_in",
        ],
    )?;

    if depth < 2 {
        return Err(ConfigError::new(format!(
            "{ctx}: cross-branch DAG sharing requires dag.depth >= 2 (got {depth})"
        )));
    }

    let max_fan_in = optional_usize(obj, "max_fan_in", ctx)?.unwrap_or(DEFAULT_MAX_SHARING_FAN_IN);
    if !(2..=MAX_SHARING_FAN_IN).contains(&max_fan_in) {
        return Err(ConfigError::new(format!(
            "{ctx}.max_fan_in ({max_fan_in}) must be in 2..={MAX_SHARING_FAN_IN}"
        )));
    }

    // 1. Parse and validate explicit shared interior subtree rules.
    let mut shared_subtrees = Vec::new();
    let mut all_subtree_sources: BTreeSet<Vec<usize>> = BTreeSet::new();
    let mut all_subtree_targets: BTreeSet<Vec<usize>> = BTreeSet::new();
    let mut explicit_subtree_source_ranges: Vec<(usize, usize)> = Vec::new();
    let mut explicit_subtree_target_ranges: Vec<(usize, usize)> = Vec::new();

    if let Some(sub_val) = obj.get("shared_subtrees")
        && !sub_val.is_null()
    {
        let arr = require_array(sub_val, "dag.sharing.shared_subtrees")?;
        if arr.len() > MAX_DAG_LEAVES {
            return Err(ConfigError::new(format!(
                "dag.sharing.shared_subtrees has {} rules (max {MAX_DAG_LEAVES})",
                arr.len()
            )));
        }
        if !arr.is_empty() && depth < 3 {
            return Err(ConfigError::new(format!(
                "dag.sharing.shared_subtrees requires dag.depth >= 3 so interior subtrees have distinct parent branches (got dag.depth = {depth})"
            )));
        }

        for (rule_idx, item) in arr.iter().enumerate() {
            let rctx = format!("dag.sharing.shared_subtrees[{rule_idx}]");
            let robj = require_object(item, &rctx)?;
            reject_unknown_keys(robj, &rctx, &["source", "targets"])?;

            let source = parse_dag_prefix(
                require_field(robj, "source", &rctx)?,
                &format!("{rctx}.source"),
                depth,
                fan_out,
            )?;
            let level = source.len();
            let full_span = full_subtree_leaf_span(depth, level, fan_out).ok_or_else(|| {
                ConfigError::new(format!("{rctx}.source: subtree span overflows maximum"))
            })?;
            let src_range = prefix_leaf_range(&source, depth, fan_out, leaf_count);
            if src_range.1 <= src_range.0 {
                return Err(ConfigError::new(format!(
                    "{rctx}.source {source:?} matches zero leaves in dag (leaf_count={leaf_count})"
                )));
            }
            let src_span = src_range.1 - src_range.0;
            if src_span != full_span {
                return Err(ConfigError::new(format!(
                    "{rctx}.source {source:?} is a partial subtree ({src_span} leaves < full span {full_span}) and cannot be shared"
                )));
            }
            if !all_subtree_sources.insert(source.clone()) {
                return Err(ConfigError::new(format!(
                    "{rctx}.source {source:?}: duplicate source subtree (combine targets into one rule)"
                )));
            }
            explicit_subtree_source_ranges.push(src_range);

            let targets_arr = require_array(
                require_field(robj, "targets", &rctx)?,
                &format!("{rctx}.targets"),
            )?;
            if targets_arr.is_empty() {
                return Err(ConfigError::new(format!(
                    "{rctx}.targets must contain at least one target subtree"
                )));
            }
            if 1 + targets_arr.len() > max_fan_in {
                return Err(ConfigError::new(format!(
                    "{rctx}: fan-in {} (1 source + {} targets) exceeds max_fan_in ({max_fan_in})",
                    1 + targets_arr.len(),
                    targets_arr.len()
                )));
            }

            let mut rule_parents: BTreeSet<Vec<usize>> = BTreeSet::new();
            rule_parents.insert(source[..level - 1].to_vec());
            let mut targets = Vec::with_capacity(targets_arr.len());

            for (t_idx, tval) in targets_arr.iter().enumerate() {
                let tctx = format!("{rctx}.targets[{t_idx}]");
                let target = parse_dag_prefix(tval, &tctx, depth, fan_out)?;
                if target.len() != level {
                    return Err(ConfigError::new(format!(
                        "{tctx}: target depth {} must match source depth {level} to preserve acyclic fixed-depth path addressing",
                        target.len()
                    )));
                }
                let tgt_range = prefix_leaf_range(&target, depth, fan_out, leaf_count);
                if tgt_range.1 <= tgt_range.0 {
                    return Err(ConfigError::new(format!(
                        "{tctx} {target:?} matches zero leaves in dag (leaf_count={leaf_count})"
                    )));
                }
                let tgt_span = tgt_range.1 - tgt_range.0;
                if tgt_span != src_span {
                    return Err(ConfigError::new(format!(
                        "{tctx} {target:?} has leaf span {tgt_span}, differing from source span {src_span}"
                    )));
                }
                let parent = target[..level - 1].to_vec();
                if !rule_parents.insert(parent.clone()) {
                    return Err(ConfigError::new(format!(
                        "{tctx} {target:?} shares parent branch {parent:?} with source or another target in this rule; shared subtrees must span distinct parent branches"
                    )));
                }
                if !all_subtree_targets.insert(target.clone()) {
                    return Err(ConfigError::new(format!(
                        "{tctx} {target:?}: duplicate target subtree across shared_subtrees rules"
                    )));
                }
                explicit_subtree_target_ranges.push(tgt_range);
                targets.push(target);
            }

            shared_subtrees.push(SharedSubtreeRule { source, targets });
        }

        // Cross-rule invariants: no alias chains, no nested targets, no source inside a target.
        for target in &all_subtree_targets {
            if all_subtree_sources.contains(target) {
                return Err(ConfigError::new(format!(
                    "dag.sharing.shared_subtrees: prefix {target:?} cannot be both a target and a source (chained aliases are forbidden)"
                )));
            }
            for other in &all_subtree_targets {
                if target != other && prefix_is_ancestor(target, other) {
                    return Err(ConfigError::new(format!(
                        "dag.sharing.shared_subtrees: target {other:?} is nested inside target {target:?}"
                    )));
                }
            }
            for source in &all_subtree_sources {
                if prefix_is_ancestor(target, source) {
                    return Err(ConfigError::new(format!(
                        "dag.sharing.shared_subtrees: source {source:?} lies inside target {target:?}"
                    )));
                }
            }
        }
    }

    // 2. Parse and validate explicit shared leaf rules.
    let mut shared_leaves = Vec::new();
    let mut all_leaf_sources: BTreeSet<usize> = BTreeSet::new();
    let mut all_leaf_targets: BTreeSet<usize> = BTreeSet::new();

    if let Some(leaf_val) = obj.get("shared_leaves")
        && !leaf_val.is_null()
    {
        let arr = require_array(leaf_val, "dag.sharing.shared_leaves")?;
        if arr.len() > MAX_DAG_LEAVES {
            return Err(ConfigError::new(format!(
                "dag.sharing.shared_leaves has {} rules (max {MAX_DAG_LEAVES})",
                arr.len()
            )));
        }

        for (rule_idx, item) in arr.iter().enumerate() {
            let rctx = format!("dag.sharing.shared_leaves[{rule_idx}]");
            let robj = require_object(item, &rctx)?;
            reject_unknown_keys(robj, &rctx, &["source", "targets"])?;

            let source = require_usize(robj, "source", &rctx)?;
            if source >= leaf_count {
                return Err(ConfigError::new(format!(
                    "{rctx}.source: leaf index {source} out of range (dag leaf_count: {leaf_count})"
                )));
            }
            if explicit_subtree_target_ranges
                .iter()
                .any(|&(s, e)| source >= s && source < e)
            {
                return Err(ConfigError::new(format!(
                    "{rctx}.source: leaf {source} falls inside a shared_subtrees target; reference the canonical source leaf instead"
                )));
            }
            if !all_leaf_sources.insert(source) {
                return Err(ConfigError::new(format!(
                    "{rctx}.source: duplicate source leaf {source} (combine targets into one rule)"
                )));
            }

            let targets_arr = require_array(
                require_field(robj, "targets", &rctx)?,
                &format!("{rctx}.targets"),
            )?;
            if targets_arr.is_empty() {
                return Err(ConfigError::new(format!(
                    "{rctx}.targets must contain at least one target leaf"
                )));
            }
            if 1 + targets_arr.len() > max_fan_in {
                return Err(ConfigError::new(format!(
                    "{rctx}: fan-in {} (1 source + {} targets) exceeds max_fan_in ({max_fan_in})",
                    1 + targets_arr.len(),
                    targets_arr.len()
                )));
            }

            let mut rule_parents: BTreeSet<usize> = BTreeSet::new();
            rule_parents.insert(source / fan_out);
            let mut targets = Vec::with_capacity(targets_arr.len());

            for (t_idx, tval) in targets_arr.iter().enumerate() {
                let tctx = format!("{rctx}.targets[{t_idx}]");
                let target = tval.as_usize().ok_or_else(|| {
                    ConfigError::new(format!("{tctx}: expected non-negative leaf index"))
                })?;
                if target >= leaf_count {
                    return Err(ConfigError::new(format!(
                        "{tctx}: leaf index {target} out of range (dag leaf_count: {leaf_count})"
                    )));
                }
                if explicit_subtree_target_ranges
                    .iter()
                    .any(|&(s, e)| target >= s && target < e)
                {
                    return Err(ConfigError::new(format!(
                        "{tctx}: leaf {target} falls inside a shared_subtrees target and cannot be independently aliased"
                    )));
                }
                let parent = target / fan_out;
                if !rule_parents.insert(parent) {
                    return Err(ConfigError::new(format!(
                        "{tctx}: leaf {target} shares parent branch {parent} with source or another target in this rule; shared leaves must span distinct parent branches"
                    )));
                }
                if !all_leaf_targets.insert(target) {
                    return Err(ConfigError::new(format!(
                        "{tctx}: duplicate target leaf {target} across shared_leaves rules"
                    )));
                }
                targets.push(target);
            }

            shared_leaves.push(SharedLeafRule { source, targets });
        }

        for &target in &all_leaf_targets {
            if all_leaf_sources.contains(&target) {
                return Err(ConfigError::new(format!(
                    "dag.sharing.shared_leaves: leaf {target} cannot be both a target and a source (chained aliases are forbidden)"
                )));
            }
        }
    }

    // 3. Parse and validate seeded parameterized subtree & leaf sharing.
    let subtree_share_bps = optional_u64(obj, "subtree_share_bps", ctx)?.unwrap_or(0);
    if subtree_share_bps > 10_000 {
        return Err(ConfigError::new(format!(
            "{ctx}.subtree_share_bps ({subtree_share_bps}) exceeds 10000"
        )));
    }
    let subtree_depth_raw = optional_usize(obj, "subtree_depth", ctx)?;
    if subtree_share_bps == 0 && subtree_depth_raw.is_some() {
        return Err(ConfigError::new(format!(
            "{ctx}.subtree_depth is only valid when subtree_share_bps > 0"
        )));
    }

    let mut eligible_param_subtrees: Vec<usize> = Vec::new();
    let subtree_depth = if subtree_share_bps > 0 {
        if depth < 3 {
            return Err(ConfigError::new(format!(
                "{ctx}.subtree_share_bps > 0 requires dag.depth >= 3 (got {depth})"
            )));
        }
        let d = subtree_depth_raw.unwrap_or(depth - 1);
        if d < 2 || d >= depth {
            return Err(ConfigError::new(format!(
                "{ctx}.subtree_depth ({d}) must satisfy 2 <= subtree_depth < dag.depth ({depth})"
            )));
        }
        let full_span = full_subtree_leaf_span(depth, d, fan_out).ok_or_else(|| {
            ConfigError::new(format!("{ctx}.subtree_depth: subtree span overflows"))
        })?;
        let total_full_nodes = leaf_count / full_span;
        let mut parent_counts: BTreeMap<usize, usize> = BTreeMap::new();
        for node_idx in 0..total_full_nodes {
            let range = (node_idx * full_span, (node_idx + 1) * full_span);
            let overlaps_explicit_subtree = explicit_subtree_source_ranges
                .iter()
                .chain(explicit_subtree_target_ranges.iter())
                .any(|&r| ranges_overlap(range, r));
            let overlaps_explicit_leaf = all_leaf_sources
                .iter()
                .chain(all_leaf_targets.iter())
                .any(|&l| l >= range.0 && l < range.1);
            if !overlaps_explicit_subtree && !overlaps_explicit_leaf {
                eligible_param_subtrees.push(node_idx);
                *parent_counts.entry(node_idx / fan_out).or_insert(0) += 1;
            }
        }
        if parent_counts.len() < 2 {
            return Err(ConfigError::new(format!(
                "{ctx}.subtree_share_bps > 0 requires at least 2 distinct parent branches with eligible full subtrees at depth {d} (found {})",
                parent_counts.len()
            )));
        }
        Some(d)
    } else {
        None
    };

    let leaf_share_bps = optional_u64(obj, "leaf_share_bps", ctx)?.unwrap_or(0);
    if leaf_share_bps > 10_000 {
        return Err(ConfigError::new(format!(
            "{ctx}.leaf_share_bps ({leaf_share_bps}) exceeds 10000"
        )));
    }
    if leaf_share_bps > 0 {
        if leaf_count <= fan_out {
            return Err(ConfigError::new(format!(
                "{ctx}.leaf_share_bps > 0 requires at least 2 parent branches (leaf_count={leaf_count} must exceed fan_out={fan_out})"
            )));
        }
        let mut eligible_leaf_parents: BTreeSet<usize> = BTreeSet::new();
        for leaf_idx in 0..leaf_count {
            if all_leaf_sources.contains(&leaf_idx) || all_leaf_targets.contains(&leaf_idx) {
                continue;
            }
            if explicit_subtree_target_ranges
                .iter()
                .any(|&(s, e)| leaf_idx >= s && leaf_idx < e)
            {
                continue;
            }
            eligible_leaf_parents.insert(leaf_idx / fan_out);
        }
        if eligible_leaf_parents.len() < 2 {
            return Err(ConfigError::new(format!(
                "{ctx}.leaf_share_bps > 0 requires at least 2 distinct parent branches with eligible leaves (found {})",
                eligible_leaf_parents.len()
            )));
        }
        // When parameterized subtree sharing operates at depth - 1 (leaf-parent
        // level), verify at least 2 canonical leaf parent branches are
        // guaranteed to remain after subtree aliasing under every seed.
        if subtree_share_bps > 0
            && subtree_depth == Some(depth - 1)
            && !eligible_param_subtrees.is_empty()
        {
            let eligible_sub_set: BTreeSet<usize> =
                eligible_param_subtrees.iter().copied().collect();
            let outside_parents = eligible_leaf_parents
                .iter()
                .filter(|p| !eligible_sub_set.contains(p))
                .count();
            let desired_sub =
                ((((eligible_param_subtrees.len() as u128) * u128::from(subtree_share_bps) + 5_000)
                    / 10_000) as usize)
                    .clamp(1, eligible_param_subtrees.len().saturating_sub(1));
            let mut sub_parent_counts: BTreeMap<usize, usize> = BTreeMap::new();
            for &node_idx in &eligible_param_subtrees {
                *sub_parent_counts.entry(node_idx / fan_out).or_insert(0) += 1;
            }
            let max_in_one_parent = sub_parent_counts.values().copied().max().unwrap_or(0);
            let min_canonical_subtrees = eligible_param_subtrees
                .len()
                .saturating_sub(desired_sub)
                .max(max_in_one_parent)
                .max(eligible_param_subtrees.len().div_ceil(max_fan_in));
            if outside_parents.saturating_add(min_canonical_subtrees) < 2 {
                return Err(ConfigError::new(format!(
                    "{ctx}: combined subtree_share_bps and leaf_share_bps cannot guarantee at least 2 surviving leaf parent branches"
                )));
            }
        }
    }

    if shared_leaves.is_empty()
        && shared_subtrees.is_empty()
        && leaf_share_bps == 0
        && subtree_share_bps == 0
    {
        return Err(ConfigError::new(format!(
            "{ctx}: must specify at least one of 'shared_leaves', 'shared_subtrees', 'leaf_share_bps' > 0, or 'subtree_share_bps' > 0"
        )));
    }

    if publish_mode == FixturePublishMode::Public {
        validate_public_sharing_invariants(
            depth,
            fan_out,
            leaf_count,
            min_leaf_bytes,
            max_leaf_bytes,
            max_fan_in,
            &shared_leaves,
            &shared_subtrees,
            subtree_share_bps,
            subtree_depth,
            &eligible_param_subtrees,
            leaf_share_bps,
        )?;
    }

    Ok(DagSharingSpec {
        shared_leaves,
        shared_subtrees,
        leaf_share_bps,
        subtree_share_bps,
        subtree_depth,
        max_fan_in,
    })
}

fn node_idx_to_prefix(mut node_idx: usize, level: usize, fan_out: usize) -> Vec<usize> {
    let mut digits = vec![0usize; level];
    for slot in digits.iter_mut().rev() {
        *slot = node_idx % fan_out;
        node_idx /= fan_out;
    }
    digits
}

fn prefix_to_node_idx(prefix: &[usize], fan_out: usize) -> usize {
    let mut idx = 0usize;
    for &d in prefix {
        idx = idx.saturating_mul(fan_out).saturating_add(d);
    }
    idx
}

fn level_node_count_cfg(level: usize, depth: usize, fan_out: usize, leaf_count: usize) -> usize {
    if level == 0 {
        return 1;
    }
    if level >= depth {
        return leaf_count;
    }
    let mut span: u128 = 1;
    for _ in level..depth {
        span = span.saturating_mul(fan_out as u128);
    }
    (leaf_count as u128).div_ceil(span) as usize
}

/// In unencrypted `public` mode, both `DagNode::Leaf` and `DagNode::Branch`
/// encodings are deterministic content addressing (`WriteEncryption::None`).
///
/// Enforce canonical branch uniqueness and physical visible-link `max_fan_in`
/// against the actual deterministic leaf payload equivalence classes (for fixed
/// leaf sizes, where every leaf's `Cid` equivalence class is fixed at parse
/// time; variable-size public manifests are additionally checked against actual
/// encoded `Cid`s in `dag_workload::build_shared_synthetic_dag`), and verify at
/// least one non-collapsing, fan-in-safe cross-branch pair exists for
/// parameterized sharing.
#[allow(clippy::too_many_arguments)]
fn validate_public_sharing_invariants(
    depth: usize,
    fan_out: usize,
    leaf_count: usize,
    min_leaf_bytes: usize,
    max_leaf_bytes: usize,
    max_fan_in: usize,
    shared_leaves: &[SharedLeafRule],
    shared_subtrees: &[SharedSubtreeRule],
    subtree_share_bps: u64,
    subtree_depth: Option<usize>,
    eligible_param_subtrees: &[usize],
    leaf_share_bps: u64,
) -> Result<(), ConfigError> {
    let mut subtree_aliases_by_level: BTreeMap<usize, BTreeMap<usize, usize>> = BTreeMap::new();
    for rule in shared_subtrees {
        let level = rule.source.len();
        let src_idx = prefix_to_node_idx(&rule.source, fan_out);
        let level_map = subtree_aliases_by_level.entry(level).or_default();
        for tgt in &rule.targets {
            level_map.insert(prefix_to_node_idx(tgt, fan_out), src_idx);
        }
    }

    let is_under_target = |level: usize, node_idx: usize| -> bool {
        let mut anc = node_idx;
        for anc_level in (1..level).rev() {
            anc /= fan_out;
            if subtree_aliases_by_level
                .get(&anc_level)
                .is_some_and(|m| m.contains_key(&anc))
            {
                return true;
            }
        }
        false
    };

    let mut leaf_aliases: BTreeMap<usize, usize> = BTreeMap::new();
    let mut explicit_leaves: BTreeSet<usize> = BTreeSet::new();
    for rule in shared_leaves {
        explicit_leaves.insert(rule.source);
        for &tgt in &rule.targets {
            explicit_leaves.insert(tgt);
            leaf_aliases.insert(tgt, rule.source);
        }
    }

    let fixed_leaf_classes = (min_leaf_bytes == max_leaf_bytes).then(|| {
        crate::dag_workload::public_fixed_leaf_equivalence_classes(leaf_count, min_leaf_bytes)
    });

    if let Some(classes) = &fixed_leaf_classes {
        let leaf_parent_count = level_node_count_cfg(depth - 1, depth, fan_out, leaf_count);
        let base_canonical_leaf_parents = (0..leaf_parent_count)
            .filter(|&p| {
                !is_under_target(depth - 1, p)
                    && !subtree_aliases_by_level
                        .get(&(depth - 1))
                        .is_some_and(|m| m.contains_key(&p))
            })
            .count();

        let min_canonical_leaf_parents = if subtree_share_bps > 0
            && let Some(sub_d) = subtree_depth
            && !eligible_param_subtrees.is_empty()
        {
            let desired_sub =
                ((((eligible_param_subtrees.len() as u128) * u128::from(subtree_share_bps) + 5_000)
                    / 10_000) as usize)
                    .clamp(1, eligible_param_subtrees.len().saturating_sub(1));
            let mut sub_parent_counts: BTreeMap<usize, usize> = BTreeMap::new();
            for &node_idx in eligible_param_subtrees {
                *sub_parent_counts.entry(node_idx / fan_out).or_insert(0) += 1;
            }
            let max_in_one_parent = sub_parent_counts.values().copied().max().unwrap_or(0);
            let min_canonical_subtrees = eligible_param_subtrees
                .len()
                .saturating_sub(desired_sub)
                .max(max_in_one_parent)
                .max(eligible_param_subtrees.len().div_ceil(max_fan_in));
            let max_aliased_subtrees = eligible_param_subtrees
                .len()
                .saturating_sub(min_canonical_subtrees);
            let mut leaf_parents_per_sub = 1usize;
            for _ in sub_d..(depth - 1) {
                leaf_parents_per_sub = leaf_parents_per_sub.saturating_mul(fan_out);
            }
            base_canonical_leaf_parents
                .saturating_sub(max_aliased_subtrees.saturating_mul(leaf_parents_per_sub))
        } else {
            base_canonical_leaf_parents
        };

        let distinct_leaf_classes: BTreeSet<usize> = (0..leaf_count)
            .filter(|&i| !is_under_target(depth, i) && !leaf_aliases.contains_key(&i))
            .map(|i| classes[i])
            .collect();
        let max_supported_leaf_parents = distinct_leaf_classes.len().saturating_mul(max_fan_in);
        if min_canonical_leaf_parents > max_supported_leaf_parents {
            return Err(ConfigError::new(format!(
                "dag.sharing: in 'public' mode with leaf_bytes={min_leaf_bytes}, at least {min_canonical_leaf_parents} canonical leaf parent branches cannot be satisfied by only {} distinct generated leaf CIDs under max_fan_in={max_fan_in} (at most {max_supported_leaf_parents} parent-leaf links without collapsing canonical branches or exceeding max_fan_in; increase leaf_bytes or switch to 'keyed'/'keyed_envelope' mode)",
                distinct_leaf_classes.len(),
            )));
        }
    }

    // Bottom-up equivalence-class simulation across levels depth -> 1.
    let mut child_ids: Vec<Option<usize>> = (0..leaf_count)
        .map(|i| {
            if is_under_target(depth, i) {
                None
            } else {
                let canon = leaf_aliases.get(&i).copied().unwrap_or(i);
                Some(fixed_leaf_classes.as_ref().map_or(canon, |c| c[canon]))
            }
        })
        .collect();

    let mut parent_tuples_by_child_level: BTreeMap<usize, BTreeMap<usize, Vec<usize>>> =
        BTreeMap::new();
    let mut child_classes_by_level: BTreeMap<usize, Vec<usize>> = BTreeMap::new();

    for level in (1..depth).rev() {
        child_classes_by_level.insert(
            level + 1,
            child_ids.iter().map(|id| id.unwrap_or(0)).collect(),
        );
        let level_count = level_node_count_cfg(level, depth, fan_out, leaf_count);
        let child_count = child_ids.len();
        let mut seen_tuples: BTreeMap<Vec<usize>, usize> = BTreeMap::new();
        let mut tuples_at_level: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        let mut child_parent_counts: BTreeMap<usize, usize> = BTreeMap::new();
        let mut next_ids: Vec<Option<usize>> = vec![None; level_count];

        for (node_idx, slot) in next_ids.iter_mut().enumerate() {
            let is_target = subtree_aliases_by_level
                .get(&level)
                .is_some_and(|m| m.contains_key(&node_idx));
            if is_under_target(level, node_idx) || is_target {
                continue;
            }
            let start = node_idx * fan_out;
            let end = (start + fan_out).min(child_count);
            let tuple: Vec<usize> = child_ids[start..end]
                .iter()
                .map(|id| id.expect("canonical parent child id exists"))
                .collect();
            if let Some(&prev_idx) = seen_tuples.get(&tuple) {
                let prev_prefix = node_idx_to_prefix(prev_idx, level, fan_out);
                let cur_prefix = node_idx_to_prefix(node_idx, level, fan_out);
                return Err(ConfigError::new(format!(
                    "dag.sharing: in 'public' mode, canonical branches {prev_prefix:?} and {cur_prefix:?} at depth {level} encode identical child CID tuples and collapse to the same CID (keep at least one child distinct, increase leaf_bytes, use 'shared_subtrees', or switch to 'keyed'/'keyed_envelope' mode)"
                )));
            }
            let unique_children: BTreeSet<usize> = tuple.iter().copied().collect();
            for child_cls in unique_children {
                let count = child_parent_counts.entry(child_cls).or_insert(0);
                *count += 1;
                if *count > max_fan_in {
                    let child_kind = if level + 1 == depth { "leaf" } else { "branch" };
                    return Err(ConfigError::new(format!(
                        "dag.sharing: in 'public' mode, generated physical {child_kind} CID (canonical index {child_cls}) at depth {} has {count} distinct parent branches, exceeding max_fan_in ({max_fan_in}); increase leaf_bytes, raise max_fan_in, or switch to 'keyed'/'keyed_envelope' mode",
                        level + 1,
                    )));
                }
            }
            seen_tuples.insert(tuple.clone(), node_idx);
            tuples_at_level.insert(node_idx, tuple);
            *slot = Some(node_idx);
        }

        parent_tuples_by_child_level.insert(level + 1, tuples_at_level);

        if let Some(level_map) = subtree_aliases_by_level.get(&level) {
            for (&tgt, &src) in level_map {
                if !is_under_target(level, tgt) {
                    next_ids[tgt] = next_ids[src];
                }
            }
        }
        child_ids = next_ids;
    }

    // Verify parameterized subtree_share_bps has at least one non-collapsing,
    // fan-in-safe cross-branch pair in `public` mode.
    if subtree_share_bps > 0
        && let Some(sub_d) = subtree_depth
        && let Some(parent_tuples) = parent_tuples_by_child_level.get(&sub_d)
        && let Some(sub_classes) = child_classes_by_level.get(&sub_d)
        && !has_valid_public_sharing_pair(
            eligible_param_subtrees,
            fan_out,
            max_fan_in,
            sub_classes,
            parent_tuples,
        )
    {
        return Err(ConfigError::new(format!(
            "dag.sharing.subtree_share_bps > 0 in 'public' mode has no cross-branch subtree pair at depth {sub_d} that satisfies max_fan_in ({max_fan_in}) without collapsing two canonical parent branches to the same CID"
        )));
    }

    // Verify parameterized leaf_share_bps has at least one non-collapsing,
    // fan-in-safe cross-branch pair in `public` mode.
    if leaf_share_bps > 0 {
        let eligible_leaves: Vec<usize> = (0..leaf_count)
            .filter(|&i| !explicit_leaves.contains(&i) && !is_under_target(depth, i))
            .collect();
        if let Some(parent_tuples) = parent_tuples_by_child_level.get(&depth)
            && let Some(leaf_classes) = child_classes_by_level.get(&depth)
            && !has_valid_public_sharing_pair(
                &eligible_leaves,
                fan_out,
                max_fan_in,
                leaf_classes,
                parent_tuples,
            )
        {
            return Err(ConfigError::new(format!(
                "dag.sharing.leaf_share_bps > 0 in 'public' mode has no cross-branch leaf pair that satisfies max_fan_in ({max_fan_in}) without collapsing two canonical parent branches to the same CID"
            )));
        }
    }

    Ok(())
}

fn has_valid_public_sharing_pair(
    eligible: &[usize],
    fan_out: usize,
    max_fan_in: usize,
    child_classes: &[usize],
    parent_tuples: &BTreeMap<usize, Vec<usize>>,
) -> bool {
    let used: BTreeSet<&Vec<usize>> = parent_tuples.values().collect();
    let mut class_parents: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    for (&parent_idx, tuple) in parent_tuples {
        for &cls in tuple {
            class_parents.entry(cls).or_default().insert(parent_idx);
        }
    }
    for &cand in eligible {
        let cand_parent = cand / fan_out;
        let cand_slot = cand % fan_out;
        let Some(base_tuple) = parent_tuples.get(&cand_parent) else {
            continue;
        };
        let cand_cls = base_tuple[cand_slot];
        for &src in eligible {
            if src / fan_out == cand_parent {
                continue;
            }
            let src_cls = child_classes[src];
            if src_cls == cand_cls {
                continue;
            }
            let Some(src_parents) = class_parents.get(&src_cls) else {
                continue;
            };
            if src_parents.contains(&cand_parent) || src_parents.len() >= max_fan_in {
                continue;
            }
            let mut updated = base_tuple.clone();
            updated[cand_slot] = src_cls;
            if !used.contains(&updated) {
                return true;
            }
        }
    }
    false
}
