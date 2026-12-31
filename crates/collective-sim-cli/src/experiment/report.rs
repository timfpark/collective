//! Raw paired observations, not a candidate scorecard or a new baseline.
//! Count actual namespaced metadata and transport bytes, not estimates
//! obtained by multiplying the logical size of a cut by the target k.

use std::collections::{BTreeMap, BTreeSet};

use collective_host::recovery::{OP_GET_RECOVERY_FRAGMENT, OP_GET_RECOVERY_RECORD};
use collective_host::{
    OP_GET_MANIFEST_PAGE, OP_GET_SHARD_DESCRIPTOR, SHARD_DESCRIPTORS_NAMESPACE,
    SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_RETENTION_NAMESPACE,
};
use collective_object::Cid;
use collective_sim::{HostId, OperationWireTelemetry, Simulator};
use collective_storage::shard_index::{HintKind, IndexLayout, ShardIndex};
use collective_storage::{CutHeuristic, RootPolicy, metadata_entry_bytes};
use collective_transport::OperationId;

use crate::config::{EditMutationSpec, ScenarioManifest, sha256_hex};
use crate::json::JsonValue as Json;
use crate::recovery;
use crate::runner::RunError;
use crate::scorecard::{
    HonestHostStorageCheck, SIMULATOR_VERSION, SeedRunResult, nanos_to_ms, nanos_to_secs,
};
use crate::stage2::WireByteSplit;
use crate::suite::SuiteInputs;

use super::args::Shape;
use super::wire::{CUT, GET_CUT, GET_HINT, GET_INDEX, HINT, INDEX, records};
use super::{Arm, ExperimentArgs, Trial};

pub(crate) fn object<const N: usize>(fields: [(&str, Json); N]) -> Json {
    Json::Object(fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

#[derive(Default)]
pub(super) struct Totals {
    descriptors: u64,
    manifests: u64,
    retention: u64,
    indexes: u64,
    hints: u64,
    recovery: recovery::Storage,
    wire: BTreeMap<OperationId, OperationWireTelemetry>,
}

impl Trial {
    pub(crate) fn capture(&self, sim: &Simulator, honest: &[HostId]) -> Result<(), RunError> {
        let mut catalog = self.catalog.lock().expect("catalog poisoned");
        // A page can appear in many shards/editions but costs space only
        // once per surviving host. Include uncollected retired metadata.
        let mut keys = BTreeSet::new();
        for (n, idx) in catalog.editions.iter().enumerate() {
            for record in records(idx) {
                keys.insert((record.namespace, record.key));
            }
            for cut in idx
                .partition()
                .cuts()
                .iter()
                .chain(catalog.recovery.extras(n))
            {
                let key = cut.shard.shard_id().as_cid();
                if self.arm.implicit {
                    keys.insert((CUT, key));
                } else {
                    keys.insert((SHARD_DESCRIPTORS_NAMESPACE, key));
                    keys.insert((SHARD_RETENTION_NAMESPACE, key));
                    for cid in cut.shard.manifest().pages().keys() {
                        keys.insert((SHARD_MANIFEST_PAGES_NAMESPACE, cid));
                    }
                }
            }
        }
        let mut totals = Totals::default();
        let layout = recovery::Layout::new(&catalog.recovery, &catalog.editions)?;
        for &id in honest {
            for (op, sample) in sim.host_network_telemetry(id)?.per_operation {
                let entry = totals.wire.entry(op).or_default();
                *entry = entry.saturating_add(sample);
            }
            if sim.host_state(id)?.is_departed() {
                continue;
            }
            let store = sim.host_store(id)?;
            totals
                .recovery
                .capture(id.as_u64() as usize, &store, &layout)?;
            for (ns, cid) in &keys {
                let key = cid.as_canonical_bytes();
                if let Some(bytes) = store.get_durable_metadata(ns, key) {
                    let n = metadata_entry_bytes(ns, key, &bytes)
                        .map_err(|e| RunError::new(e.to_string()))?;
                    if ns == &INDEX {
                        totals.indexes += n;
                    } else if ns == &HINT {
                        totals.hints += n;
                    } else if ns == &SHARD_MANIFEST_PAGES_NAMESPACE {
                        totals.manifests += n;
                    } else if ns == &SHARD_RETENTION_NAMESPACE {
                        totals.retention += n;
                    } else {
                        totals.descriptors += n;
                    }
                }
            }
        }
        catalog.totals = totals;
        Ok(())
    }
}

pub(super) fn arm(config: Arm) -> Json {
    let mut output = object([
        (
            "representation",
            Json::string(if config.implicit {
                "implicit"
            } else {
                "manifest"
            }),
        ),
        (
            "root_policy",
            Json::string(match config.cuts.root_policy {
                RootPolicy::Single => "single",
                RootPolicy::PackSiblings => "multi",
            }),
        ),
        (
            "heuristic",
            Json::string(match config.cuts.heuristic {
                CutHeuristic::SubtreeWeight => "subtree_weight",
                CutHeuristic::ContentDefined => "content_defined",
            }),
        ),
        ("min_bytes", Json::uint(config.cuts.min_bytes)),
        ("target_bytes", Json::uint(config.cuts.target_bytes)),
        ("max_bytes", Json::uint(config.cuts.max_bytes)),
        (
            "max_overlap_bytes",
            Json::uint(config.cuts.max_overlap_bytes),
        ),
        (
            "index",
            Json::string(match config.index {
                IndexLayout::Flat => "flat",
                IndexLayout::Paged => "paged",
            }),
        ),
        (
            "hint",
            Json::string(match config.hint {
                HintKind::None => "none",
                HintKind::Bloom => "bloom",
                HintKind::MerklePrefix => "prefix",
            }),
        ),
    ]);
    if let (Json::Object(fields), Some(recovery)) = (&mut output, config.recovery) {
        fields.insert("redundancy".to_owned(), recovery.report());
    }
    output
}

pub(super) fn experiment(args: &ExperimentArgs, inputs: &SuiteInputs, pairs: Vec<Json>) -> Json {
    let paired = args.control.recovery.is_some();
    object([
        ("schema_version", Json::uint(1)),
        (
            "kind",
            Json::string(if paired {
                "recovery_experiment"
            } else {
                "shard_experiment"
            }),
        ),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
        ("suite", Json::string(args.tier.suite_name())),
        (
            "workload_shape",
            Json::string(match args.shape {
                Shape::Locked => "locked",
                Shape::Deep => "deep",
                Shape::Wide => "wide",
            }),
        ),
        ("seed_set_id", Json::string(&inputs.seed_set_id)),
        (
            "seeds",
            Json::Array(inputs.seeds.iter().copied().map(Json::uint).collect()),
        ),
        (
            "scenario_manifests_sha256",
            Json::Object(
                inputs
                    .scenarios
                    .iter()
                    .map(|(name, s)| (name.clone(), Json::string(&s.sha256)))
                    .collect(),
            ),
        ),
        (
            "link_profiles_sha256",
            Json::Object(
                inputs
                    .profiles
                    .iter()
                    .map(|p| (p.config.name.clone(), Json::string(&p.sha256)))
                    .collect(),
            ),
        ),
        (
            "redundancy",
            Json::string(if paired {
                "full_copy_vs_hybrid"
            } else {
                "full_copy"
            }),
        ),
        ("shards_changed_unit", Json::string("shards")),
        ("factor", Json::string(&args.factor)),
        ("duplicate_seed_trace_check", Json::Bool(true)),
        ("control", arm(args.control)),
        ("candidate", arm(args.candidate)),
        ("pairs", Json::Array(pairs)),
    ])
}

fn wire(split: WireByteSplit) -> Json {
    object([
        ("control_bytes", Json::uint(split.control_total_bytes())),
        ("payload_bytes", Json::uint(split.payload_total_bytes())),
        ("total_bytes", Json::uint(split.total_wire_bytes())),
    ])
}

fn metadata_wire(bytes: impl Fn(&OperationId) -> u64) -> Json {
    object([
        (
            "descriptor_bytes",
            Json::uint(bytes(&OP_GET_SHARD_DESCRIPTOR) + bytes(&GET_CUT)),
        ),
        ("manifest_bytes", Json::uint(bytes(&OP_GET_MANIFEST_PAGE))),
        ("index_bytes", Json::uint(bytes(&GET_INDEX))),
        ("hint_bytes", Json::uint(bytes(&GET_HINT))),
    ])
}

pub(super) struct Covering {
    pub row: Json,
    pub added: u64,
    pub new_pages: u64,
    pub new_page_bytes: u64,
}

pub(super) fn covering(
    root: &Cid,
    index: &ShardIndex,
    prior: Option<&ShardIndex>,
    implicit: bool,
) -> Covering {
    let previous: BTreeSet<_> = prior.into_iter().flat_map(ShardIndex::shard_ids).collect();
    let previous_pages: BTreeSet<_> = prior
        .into_iter()
        .filter(|_| !implicit)
        .flat_map(|idx| idx.partition().cuts())
        .flat_map(|cut| cut.shard.manifest().pages().keys())
        .collect();
    let previous_blocks: BTreeSet<_> = prior.into_iter().flat_map(records).map(|b| b.key).collect();
    let cuts = index.partition().cuts();
    let objects: BTreeSet<&Cid> = cuts.iter().flat_map(|c| &c.owned).collect();
    let ids: BTreeSet<_> = index.shard_ids().collect();
    let added = ids.difference(&previous).count() as u64;
    let pages = if implicit {
        BTreeMap::new()
    } else {
        cuts.iter()
            .flat_map(|cut| cut.shard.manifest().pages())
            .collect::<BTreeMap<_, _>>()
    };
    let (new_pages, new_page_bytes) = pages
        .iter()
        .filter(|(cid, _)| !previous_pages.contains(*cid))
        .fold((0, 0), |(n, bytes), (_, page)| {
            (n + 1, bytes + page.len() as u64)
        });
    let new_blocks = records(index)
        .filter(|block| !previous_blocks.contains(block.key))
        .map(|block| block.bytes.len() as u64)
        .sum();
    let labels: Vec<_> = ids
        .iter()
        .flat_map(|id| id.as_canonical_bytes())
        .copied()
        .collect();
    let row = object([
        ("root_cid", Json::string(root.to_string())),
        (
            "advertised_root",
            Json::string(index.edition_root().to_string()),
        ),
        ("shard_set_sha256", Json::string(sha256_hex(&labels))),
        ("raw_object_count", Json::uint(objects.len() as u64)),
        ("shard_count", Json::uint(ids.len() as u64)),
        (
            "owned_occurrences",
            Json::uint(cuts.iter().map(|c| c.owned.len() as u64).sum()),
        ),
        ("reused_shards", Json::uint(ids.len() as u64 - added)),
        (
            "max_shard_bytes",
            Json::opt_uint(
                cuts.iter()
                    .map(|c| c.shard.descriptor().total_bytes())
                    .max(),
            ),
        ),
        (
            "max_shard_objects",
            Json::opt_uint(
                cuts.iter()
                    .map(|c| c.shard.descriptor().total_objects())
                    .max(),
            ),
        ),
        ("manifest_page_count", Json::uint(pages.len() as u64)),
        (
            "reused_manifest_pages",
            Json::uint(pages.len() as u64 - new_pages),
        ),
        (
            "max_manifest_page_bytes",
            Json::opt_uint(pages.values().map(|b| b.len() as u64).max()),
        ),
        (
            "manifest_bytes",
            Json::uint(pages.values().map(|b| b.len() as u64).sum()),
        ),
        ("new_index_and_hint_bytes", Json::uint(new_blocks)),
        (
            "index_root",
            Json::string(
                index
                    .index_blocks()
                    .next()
                    .expect("index root")
                    .cid()
                    .to_text(),
            ),
        ),
        (
            "index_bytes",
            Json::uint(index.index_blocks().map(|b| b.bytes().len() as u64).sum()),
        ),
        (
            "hint_bytes",
            Json::uint(index.hint_blocks().map(|b| b.bytes().len() as u64).sum()),
        ),
    ]);
    Covering {
        row,
        added,
        new_pages,
        new_page_bytes,
    }
}

pub(super) fn storage(totals: &Totals, hosts: &[HonestHostStorageCheck]) -> Json {
    let stored = hosts.iter().map(|h| h.durable_bytes).sum::<u64>();
    let budget = hosts.iter().map(|h| h.budget_bytes).sum::<u64>();
    let busiest = hosts
        .iter()
        .filter(|h| h.budget_bytes != 0)
        .map(|h| h.durable_bytes as f64 / h.budget_bytes as f64)
        .reduce(f64::max);
    object([
        ("budget_bytes", Json::uint(budget)),
        ("durable_bytes", Json::uint(stored)),
        (
            "object_bytes",
            Json::uint(hosts.iter().map(|h| h.durable_object_bytes).sum()),
        ),
        (
            "metadata_bytes",
            Json::uint(hosts.iter().map(|h| h.durable_metadata_bytes).sum()),
        ),
        ("descriptor_bytes", Json::uint(totals.descriptors)),
        ("manifest_bytes", Json::uint(totals.manifests)),
        ("retention_bytes", Json::uint(totals.retention)),
        ("index_bytes", Json::uint(totals.indexes)),
        ("hint_bytes", Json::uint(totals.hints)),
        (
            "post_dedup_storage_utilization",
            Json::opt_float((budget > 0).then(|| stored as f64 / budget as f64)),
        ),
        ("busiest_storage_utilization", Json::opt_float(busiest)),
    ])
}

pub(super) fn measurements(
    trial: &Trial,
    manifest: &ScenarioManifest,
    result: &SeedRunResult,
) -> Result<Json, RunError> {
    let catalog = trial.catalog.lock().expect("catalog poisoned");
    let totals = &catalog.totals;
    let stage = &result.stage2;
    let reads = &result.opening_speed;
    if stage.editions.len() != catalog.editions.len() {
        return Err(RunError::new("missing edition directory"));
    }
    let mut prior = None;
    let mut editions = Vec::new();
    let mut changed = Vec::new();
    for (edition, index) in stage.editions.iter().zip(&catalog.editions) {
        if index.edition_root() != edition.envelope_cid.as_ref().unwrap_or(&edition.root_cid) {
            return Err(RunError::new("directory does not cover advertised root"));
        }
        let Covering { mut row, added, .. } =
            covering(&edition.root_cid, index, prior, trial.arm.implicit);
        changed.push(added);
        prior = Some(index);
        if let Json::Object(fields) = &mut row
            && trial.arm.recovery.is_some()
        {
            let labels: Vec<_> = catalog
                .recovery
                .extras(edition.edition_index)
                .flat_map(|cut| cut.shard.shard_id().as_canonical_bytes())
                .copied()
                .collect();
            fields.insert(
                "boundary_set_sha256".into(),
                Json::string(sha256_hex(&labels)),
            );
        }
        editions.push(row);
    }
    let edits = stage
        .edits
        .iter()
        .map(|e| {
            object([
                (
                    "mutation",
                    Json::string(match manifest.edits[e.edit_index].mutation {
                        EditMutationSpec::InPlace => "in_place",
                        EditMutationSpec::PrependInsert { .. } => "prepend_insert",
                        EditMutationSpec::Replace { .. } => "replace",
                    }),
                ),
                (
                    "objects_changed_per_edit",
                    Json::opt_uint(e.committed.then_some(e.objects_changed)),
                ),
                (
                    "shards_changed_per_edit",
                    Json::opt_uint(e.edition_index.map(|i| changed[i])),
                ),
                ("new_object_bytes", Json::uint(e.new_object_bytes)),
                ("bytes_sent_per_edit", Json::uint(e.bytes_sent_per_edit)),
                (
                    "control_tx_bytes",
                    Json::uint(e.window_wire.control_tx_bytes),
                ),
                (
                    "edit_propagation_time_s",
                    Json::opt_float(e.propagation_duration_ns.map(nanos_to_secs)),
                ),
                ("converged", Json::Bool(e.converged)),
            ])
        })
        .collect();
    let departures = stage
        .departures
        .iter()
        .map(|d| {
            let mut row = object([
                ("departed_hosts", Json::uint(d.departed_hosts.len() as u64)),
                ("lost_objects", Json::uint(d.permanently_lost_objects)),
                (
                    "unrestored_objects",
                    Json::uint(d.unrestored_objects_at_deadline),
                ),
                (
                    "recovery_time_s",
                    Json::opt_float(d.recovery_time_ns.map(nanos_to_secs)),
                ),
                ("repair_window_wire", wire(d.repair_window_wire)),
            ]);
            if let Json::Object(fields) = &mut row
                && trial.arm.recovery.is_some()
            {
                fields.insert(
                    "departure_index".into(),
                    Json::uint(d.departure_index as u64),
                );
                fields.insert(
                    "departed_original_publisher".into(),
                    Json::Bool(d.departed_original_publisher),
                );
                fields.insert(
                    "departed_host_ids".into(),
                    Json::Array(d.departed_hosts.iter().copied().map(Json::uint).collect()),
                );
                fields.insert(
                    "time_below_k2_s".into(),
                    Json::opt_float(d.time_below_k2_ns.map(nanos_to_secs)),
                );
                fields.insert(
                    "data_loss_fraction".into(),
                    Json::opt_float(d.data_loss_fraction()),
                );
                fields.insert("k_target".into(), Json::uint(d.k_target as u64));
                fields.insert(
                    "recovery_completed".into(),
                    Json::Bool(d.recovery_completed),
                );
            }
            row
        })
        .collect();
    let timeline = &stage.storage_timeline;
    let mut output = object([
        ("trace_fingerprint", Json::string(&result.trace_fingerprint)),
        ("eligible_reads", Json::uint(reads.eligible_read_attempts)),
        ("verified_reads", Json::uint(reads.verified_complete_reads)),
        (
            "read_object_fetches",
            Json::uint(reads.total_remote_fetches),
        ),
        (
            "read_metadata_round_trips",
            Json::uint(catalog.read_metadata_round_trips),
        ),
        (
            "ttfp_p50_ms",
            Json::opt_float(reads.ttfp_p50_ns.map(nanos_to_ms)),
        ),
        (
            "ttfp_p95_ms",
            Json::opt_float(reads.ttfp_p95_ns.map(nanos_to_ms)),
        ),
        ("ttfp_p50_censored", Json::Bool(reads.ttfp_p50_censored)),
        ("ttfp_p95_censored", Json::Bool(reads.ttfp_p95_censored)),
        (
            "read_bandwidth_amplification",
            Json::opt_float(reads.read_bandwidth_amplification()),
        ),
        (
            "read_wire_bytes",
            Json::uint(reads.total_honest_read_wire_bytes),
        ),
        (
            "verified_useful_read_bytes",
            Json::uint(reads.verified_useful_read_bytes),
        ),
        (
            "storage_gb_per_useful_gb",
            Json::opt_float(timeline.storage_gb_per_useful_gb()),
        ),
        (
            "durable_byte_ns",
            Json::uint128(timeline.window_durable_byte_ns),
        ),
        (
            "useful_byte_ns",
            Json::uint128(timeline.window_u_corpus_byte_ns),
        ),
        (
            "final_storage",
            storage(totals, &result.safety.honest_host_checks),
        ),
        (
            "control_traffic_fraction",
            Json::opt_float(stage.community_window_wire.control_traffic_fraction()),
        ),
        ("window_wire", wire(stage.community_window_wire)),
        ("total_wire", wire(stage.community_total_wire)),
        (
            "total_metadata_wire",
            metadata_wire(|op| {
                totals
                    .wire
                    .get(op)
                    .map_or(0, OperationWireTelemetry::total_wire_bytes)
            }),
        ),
        (
            "window_metadata_wire",
            metadata_wire(|op| {
                stage
                    .per_host_window_wire
                    .values()
                    .filter_map(|h| h.per_operation.get(op))
                    .map(OperationWireTelemetry::total_wire_bytes)
                    .sum()
            }),
        ),
        ("repair_window_wire", wire(stage.repair_window_wire)),
        (
            "steady_state_window_wire",
            wire(stage.steady_state_window_wire),
        ),
        (
            "sleep_events",
            Json::uint(stage.sleep_outages.total_sleep_events),
        ),
        ("failed_pulls", Json::uint(catalog.failed_pulls)),
        ("lookup_failures", Json::uint(catalog.lookup_failures)),
        ("editions", Json::Array(editions)),
        ("edits", Json::Array(edits)),
        ("departures", Json::Array(departures)),
    ]);
    if let Json::Object(fields) = &mut output
        && trial.arm.recovery.is_some()
    {
        let wire = |op: &OperationId| {
            totals
                .wire
                .get(op)
                .map_or(0, OperationWireTelemetry::total_wire_bytes)
        };
        fields.insert("recovery".into(), catalog.recovery.audit.report());
        fields.insert("recovery_storage".into(), totals.recovery.report());
        fields.insert(
            "total_fragment_wire_bytes".into(),
            Json::uint(wire(&OP_GET_RECOVERY_FRAGMENT)),
        );
        fields.insert(
            "total_record_wire_bytes".into(),
            Json::uint(wire(&OP_GET_RECOVERY_RECORD)),
        );
        fields.insert(
            "sleep_host_ns".into(),
            Json::uint(stage.sleep_outages.per_host_sleep_ns.values().sum()),
        );
    }
    Ok(output)
}
