//! Reader workload schedule types and JSON parsing (explicit requests,
//! periodic schedules, and seeded-random generators).

use std::collections::BTreeMap;

use collective_runtime::DurationNs;

use crate::json::JsonValue;

use super::scenario::{BookSpec, DatasetSpec, ScenarioWindows};
use super::{
    ConfigError, optional_str, optional_u64, parse_host_index_list, parse_optional_duration,
    parse_required_duration, reject_unknown_keys, require_array, require_non_empty_str,
    require_object, require_u64, require_usize,
};

const MAX_GENERATED_READS: u64 = 100_000;

/// Target item addressed by a reader workload attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadTarget {
    BookPage { book: String, page: u64 },
    DagLeaf { leaf_index: usize },
}

/// Explicit scheduled read attempt (book/page on `collection` or `leaf_index`
/// on `dag`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExplicitReadRequest {
    pub at_ns: u64,
    pub reader_host: usize,
    pub target: ReadTarget,
}

/// Target selection strategy for periodic workload generation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TargetSelection {
    #[default]
    RoundRobin,
    SeededRandom,
}

/// Periodic workload generator across `[start_ns, end_ns]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeriodicWorkloadSpec {
    pub reader_hosts: Vec<usize>,
    pub interval_ns: u64,
    pub start_ns: u64,
    pub end_ns: u64,
    pub max_reads: Option<u64>,
    pub target_selection: TargetSelection,
}

/// Seeded uniform-random workload generator across `[start_ns, end_ns]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RandomWorkloadSpec {
    pub reader_hosts: Vec<usize>,
    pub count: u64,
    pub start_ns: u64,
    pub end_ns: u64,
}

/// Reader workload schedule combining explicit and/or generated read attempts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkloadSpec {
    pub requests: Vec<ExplicitReadRequest>,
    pub periodic: Option<PeriodicWorkloadSpec>,
    pub random: Option<RandomWorkloadSpec>,
}

fn default_reader_hosts(honest_count: usize, dataset: &DatasetSpec) -> Vec<usize> {
    let holders = dataset.initial_holder_hosts();
    let non_holders: Vec<usize> = (0..honest_count).filter(|i| !holders.contains(i)).collect();
    if non_holders.is_empty() {
        (0..honest_count).collect()
    } else {
        non_holders
    }
}

pub(super) fn parse_workload(
    val: &JsonValue,
    honest_count: usize,
    dataset: &DatasetSpec,
    windows: &ScenarioWindows,
) -> Result<WorkloadSpec, ConfigError> {
    let ctx = "workload";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(obj, ctx, &["requests", "periodic", "random"])?;

    let book_map: BTreeMap<&str, &BookSpec> = match dataset {
        DatasetSpec::Collection(c) => c.books.iter().map(|b| (b.title.as_str(), b)).collect(),
        DatasetSpec::Dag(_) => BTreeMap::new(),
    };
    let t_end = windows.t_end_ns();

    let mut requests = Vec::new();
    if let Some(rval) = obj.get("requests")
        && !rval.is_null()
    {
        let arr = require_array(rval, "workload.requests")?;
        for (i, item) in arr.iter().enumerate() {
            let rctx = format!("workload.requests[{i}]");
            let robj = require_object(item, &rctx)?;
            reject_unknown_keys(
                robj,
                &rctx,
                &[
                    "at_ms",
                    "at_ns",
                    "reader_host",
                    "book",
                    "page",
                    "leaf_index",
                ],
            )?;
            let at = parse_required_duration(robj, "at_ms", "at_ns", &rctx)?;
            if at.as_nanos() > t_end {
                return Err(ConfigError::new(format!(
                    "{rctx}: scheduled time {}ns exceeds window end {t_end}ns",
                    at.as_nanos()
                )));
            }
            let reader_host = require_usize(robj, "reader_host", &rctx)?;
            if reader_host >= honest_count {
                return Err(ConfigError::new(format!(
                    "{rctx}.reader_host: {reader_host} out of range (honest hosts: 0..{honest_count})"
                )));
            }
            let target = match dataset {
                DatasetSpec::Collection(_) => {
                    if robj.get("leaf_index").is_some_and(|v| !v.is_null()) {
                        return Err(ConfigError::new(format!(
                            "{rctx}.leaf_index is only valid for 'dag' scenarios"
                        )));
                    }
                    let book = require_non_empty_str(robj, "book", &rctx)?;
                    let Some(book_spec) = book_map.get(book) else {
                        return Err(ConfigError::new(format!(
                            "{rctx}.book: unknown book '{book}'"
                        )));
                    };
                    let page = require_u64(robj, "page", &rctx)?;
                    if !book_spec.has_page(page) {
                        return Err(ConfigError::new(format!(
                            "{rctx}.page: page {page} does not exist in book '{book}'"
                        )));
                    }
                    ReadTarget::BookPage {
                        book: book.to_owned(),
                        page,
                    }
                }
                DatasetSpec::Dag(dag) => {
                    if robj.get("book").is_some_and(|v| !v.is_null())
                        || robj.get("page").is_some_and(|v| !v.is_null())
                    {
                        return Err(ConfigError::new(format!(
                            "{rctx}: 'book'/'page' fields are only valid for 'collection' scenarios; use 'leaf_index' for 'dag'"
                        )));
                    }
                    let leaf_index = require_usize(robj, "leaf_index", &rctx)?;
                    if leaf_index >= dag.leaf_count {
                        return Err(ConfigError::new(format!(
                            "{rctx}.leaf_index: {leaf_index} out of range (dag leaf_count: {})",
                            dag.leaf_count
                        )));
                    }
                    ReadTarget::DagLeaf { leaf_index }
                }
            };
            requests.push(ExplicitReadRequest {
                at_ns: at.as_nanos(),
                reader_host,
                target,
            });
        }
    }

    let periodic = match obj.get("periodic") {
        None | Some(JsonValue::Null) => None,
        Some(pval) => {
            let pctx = "workload.periodic";
            let pobj = require_object(pval, pctx)?;
            reject_unknown_keys(
                pobj,
                pctx,
                &[
                    "reader_hosts",
                    "interval_ms",
                    "interval_ns",
                    "start_ms",
                    "start_ns",
                    "end_ms",
                    "end_ns",
                    "max_reads",
                    "target_selection",
                ],
            )?;
            let reader_hosts = match pobj.get("reader_hosts") {
                None | Some(JsonValue::Null) => default_reader_hosts(honest_count, dataset),
                Some(rv) => {
                    let list =
                        parse_host_index_list(rv, "workload.periodic.reader_hosts", honest_count)?;
                    if list.is_empty() {
                        return Err(ConfigError::new(
                            "workload.periodic.reader_hosts must not be empty",
                        ));
                    }
                    list
                }
            };
            let interval = parse_required_duration(pobj, "interval_ms", "interval_ns", pctx)?;
            if interval.is_zero() {
                return Err(ConfigError::new("workload.periodic.interval must be > 0"));
            }
            let start = parse_optional_duration(pobj, "start_ms", "start_ns", pctx)?
                .unwrap_or(windows.warmup);
            let end = parse_optional_duration(pobj, "end_ms", "end_ns", pctx)?
                .unwrap_or(DurationNs::from_nanos(t_end));
            if end < start {
                return Err(ConfigError::new("workload.periodic: end must be >= start"));
            }
            if end.as_nanos() > t_end {
                return Err(ConfigError::new(
                    "workload.periodic: end exceeds scenario window end",
                ));
            }
            let max_reads = optional_u64(pobj, "max_reads", pctx)?;
            let span_ns = u128::from(end.as_nanos() - start.as_nanos());
            let unbounded_count = span_ns / u128::from(interval.as_nanos()) + 1;
            let effective_count =
                max_reads.map_or(unbounded_count, |m| unbounded_count.min(u128::from(m)));
            if effective_count > u128::from(MAX_GENERATED_READS) {
                return Err(ConfigError::new(format!(
                    "workload.periodic would generate {effective_count} reads (max {MAX_GENERATED_READS})"
                )));
            }
            let target_selection = match optional_str(pobj, "target_selection", pctx)? {
                None | Some("round_robin") => TargetSelection::RoundRobin,
                Some("seeded_random") => TargetSelection::SeededRandom,
                Some(other) => {
                    return Err(ConfigError::new(format!(
                        "workload.periodic.target_selection: invalid value '{other}'"
                    )));
                }
            };
            Some(PeriodicWorkloadSpec {
                reader_hosts,
                interval_ns: interval.as_nanos(),
                start_ns: start.as_nanos(),
                end_ns: end.as_nanos(),
                max_reads,
                target_selection,
            })
        }
    };

    let random = match obj.get("random") {
        None | Some(JsonValue::Null) => None,
        Some(rval) => {
            let rctx = "workload.random";
            let robj = require_object(rval, rctx)?;
            reject_unknown_keys(
                robj,
                rctx,
                &[
                    "reader_hosts",
                    "count",
                    "start_ms",
                    "start_ns",
                    "end_ms",
                    "end_ns",
                ],
            )?;
            let reader_hosts = match robj.get("reader_hosts") {
                None | Some(JsonValue::Null) => default_reader_hosts(honest_count, dataset),
                Some(rv) => {
                    let list =
                        parse_host_index_list(rv, "workload.random.reader_hosts", honest_count)?;
                    if list.is_empty() {
                        return Err(ConfigError::new(
                            "workload.random.reader_hosts must not be empty",
                        ));
                    }
                    list
                }
            };
            let count = require_u64(robj, "count", rctx)?;
            if count > MAX_GENERATED_READS {
                return Err(ConfigError::new(format!(
                    "workload.random.count ({count}) exceeds maximum {MAX_GENERATED_READS}"
                )));
            }
            let start = parse_optional_duration(robj, "start_ms", "start_ns", rctx)?
                .unwrap_or(windows.warmup);
            let end = parse_optional_duration(robj, "end_ms", "end_ns", rctx)?
                .unwrap_or(DurationNs::from_nanos(t_end));
            if end < start {
                return Err(ConfigError::new("workload.random: end must be >= start"));
            }
            if end.as_nanos() > t_end {
                return Err(ConfigError::new(
                    "workload.random: end exceeds scenario window end",
                ));
            }
            Some(RandomWorkloadSpec {
                reader_hosts,
                count,
                start_ns: start.as_nanos(),
                end_ns: end.as_nanos(),
            })
        }
    };

    if requests.is_empty() && periodic.is_none() && random.is_none() {
        return Err(ConfigError::new(
            "workload must specify at least one of 'requests', 'periodic', or 'random'",
        ));
    }

    Ok(WorkloadSpec {
        requests,
        periodic,
        random,
    })
}
