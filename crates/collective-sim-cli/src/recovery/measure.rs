//! Observer-only checks on flushed snapshots. These neither feed providers
//! back to the protocol nor change the Stage 2 durable-object union.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::recovery::{FRAGMENTS, OP_GET_RECOVERY_FRAGMENT, RECORDS};
use collective_host::{
    RetainedShardRecord, SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE,
    SHARD_RETENTION_NAMESPACE,
};
use collective_object::{
    FormatPolicy, RecoveryInventory, ShardId, verify_and_decode_recovery_record,
};
use collective_sim::SimLocalStore;
use collective_storage::PartitionCut;

use super::{Delivered, State, Stripe};
use crate::experiment::{Node, object};
use crate::json::JsonValue as Json;
use crate::runner::RunError;
use crate::stage2::{WireByteSplit, verified_durable_object};

#[cfg(test)]
mod tests;

#[derive(Default)]
pub(crate) struct Snapshot {
    shards: u64,
    full: u64,
    online: u64,
    no_full: u64,
    one_full: u64,
    archive: u64,
    available_positions: u64,
    missing_positions: u64,
    reconstructable: u64,
    failure_margins: BTreeMap<usize, u64>,
    archive_only: u64,
    boundary_shards: u64,
    boundary_full: u64,
    boundary_coded: u64,
    boundary_no_full: u64,
    boundary_archive_only: u64,
}

fn inventory_present(store: &SimLocalStore, cut: &PartitionCut) -> bool {
    let shard = &cut.shard;
    store
        .get_durable_metadata(
            &SHARD_DESCRIPTORS_NAMESPACE,
            shard.shard_id().as_canonical_bytes(),
        )
        .as_deref()
        == Some(shard.descriptor_bytes())
        && shard.manifest().pages().iter().all(|(cid, bytes)| {
            store
                .get_durable_metadata(&SHARD_MANIFEST_PAGES_NAMESPACE, cid.as_canonical_bytes())
                .as_deref()
                == Some(bytes.as_slice())
        })
}

fn complete(store: &SimLocalStore, cut: &PartitionCut) -> bool {
    store
        .get_durable_metadata(
            &SHARD_RETENTION_NAMESPACE,
            cut.shard.shard_id().as_canonical_bytes(),
        )
        .is_some_and(|raw| RetainedShardRecord::decode(&raw).is_ok())
        && inventory_present(store, cut)
        && cut
            .owned
            .iter()
            .all(|cid| verified_durable_object(store, cid).is_some())
}

impl Snapshot {
    pub fn take<'a>(
        nodes: &[Node],
        cuts: impl Iterator<Item = &'a Arc<PartitionCut>>,
        holders: &BTreeMap<ShardId, BTreeSet<usize>>,
        state: &State,
    ) -> Result<Self, RunError> {
        let mut out = Self::default();
        let mut seen = BTreeSet::new();
        let boundaries: BTreeSet<_> = state
            .boundaries
            .values()
            .flatten()
            .map(|cut| cut.shard.shard_id())
            .collect();
        let draft = FormatPolicy::AllowDraft;
        for cut in cuts {
            let id = cut.shard.shard_id();
            if !seen.insert(id) {
                continue;
            }
            out.shards += 1;
            let mut online = 0;
            for &i in &holders[id] {
                if complete(&nodes[i].store, cut) {
                    out.full += 1;
                    online += u64::from(!state.sleeping.contains(&i));
                }
            }
            out.online += online;
            out.no_full += u64::from(online == 0);
            out.one_full += u64::from(online == 1);
            let boundary = boundaries.contains(id);
            if boundary {
                out.boundary_shards += 1;
                out.boundary_full += online;
                out.boundary_coded += u64::from(state.stripes.contains_key(id));
                out.boundary_no_full += u64::from(online == 0);
            }
            let Some(stripe) = state.stripes.get(id) else {
                continue;
            };
            out.archive += 1;
            let record = &stripe.record;
            let metadata_disks = stripe
                .metadata
                .difference(&state.sleeping)
                .filter(|&&i| {
                    let store = &nodes[i].store;
                    inventory_present(store, cut)
                        && store
                            .get_durable_metadata(&RECORDS, stripe.cid.as_canonical_bytes())
                            .is_some_and(|raw| {
                                verify_and_decode_recovery_record(&stripe.cid, &raw, draft).as_ref()
                                    == Ok(record)
                            })
                })
                .count();
            let mut symbols = Vec::new();
            let mut disks = BTreeSet::new();
            for (&pos, &i) in &stripe.fragments {
                if state.sleeping.contains(&i) {
                    continue;
                }
                let key = record.fragment_cids()[pos].as_canonical_bytes();
                if let Some(raw) = nodes[i].store.get_durable_metadata(&FRAGMENTS, key)
                    && record.verify_fragment(pos, &raw, draft).is_ok()
                    && disks.insert(i)
                {
                    symbols.push((pos, raw));
                }
            }
            out.available_positions += symbols.len() as u64;
            out.missing_positions += (record.fragment_cids().len() - stripe.fragments.len()) as u64;
            if metadata_disks > 0 && symbols.len() >= record.k() {
                // A raw position count is not evidence of reconstructability.
                let slices: Vec<_> = symbols.iter().map(|(p, b)| (*p, b.as_ref())).collect();
                RecoveryInventory::verify(
                    id,
                    cut.shard.descriptor_bytes(),
                    cut.shard.manifest().pages(),
                    draft,
                )
                .and_then(|inv| inv.reconstruct(record, &slices, draft))
                .map_err(|e| RunError::new(format!("archive audit for {id}: {e}")))?;
                // Losing the last inventory and record also breaks recovery,
                // even if enough independent symbol positions would survive.
                let margin = (symbols.len() - record.k()).min(metadata_disks - 1);
                *out.failure_margins.entry(margin).or_default() += 1;
                out.reconstructable += 1;
                out.archive_only += u64::from(online == 0);
                out.boundary_archive_only += u64::from(boundary && online == 0);
            }
        }
        Ok(out)
    }

    fn report(&self) -> Json {
        object([
            ("shards", Json::uint(self.shards)),
            ("complete_flushed_copies", Json::uint(self.full)),
            ("available_complete_copies", Json::uint(self.online)),
            ("shards_without_available_copy", Json::uint(self.no_full)),
            ("shards_with_one_available_copy", Json::uint(self.one_full)),
            ("coded_shards", Json::uint(self.archive)),
            (
                "available_fragment_positions",
                Json::uint(self.available_positions),
            ),
            (
                "unplaced_fragment_positions",
                Json::uint(self.missing_positions),
            ),
            ("reconstructable_shards", Json::uint(self.reconstructable)),
            (
                "reconstructable_by_failure_margin",
                Json::Object(
                    self.failure_margins
                        .iter()
                        .map(|(margin, count)| (margin.to_string(), Json::uint(*count)))
                        .collect(),
                ),
            ),
            (
                "reconstructable_without_available_copy",
                Json::uint(self.archive_only),
            ),
            ("boundary_shards", Json::uint(self.boundary_shards)),
            ("available_boundary_copies", Json::uint(self.boundary_full)),
            ("coded_boundary_shards", Json::uint(self.boundary_coded)),
            (
                "boundary_shards_without_available_copy",
                Json::uint(self.boundary_no_full),
            ),
            (
                "reconstructable_boundaries_without_available_copy",
                Json::uint(self.boundary_archive_only),
            ),
        ])
    }
}

#[derive(Default, Clone, Copy)]
struct Counters {
    tx: u64,
    fragment_tx: u64,
    object_bytes: u64,
    symbol_bytes: u64,
    rebuilt_symbols: u64,
    recovered_copies: u64,
    interpolated: u64,
}

impl Counters {
    fn sample(mut self, nodes: &[Node]) -> Self {
        for node in nodes {
            let traffic = node.transport.unscoped_per_operation_telemetry();
            self.tx += WireByteSplit::from_per_operation(&traffic).total_tx_bytes();
            self.fragment_tx += traffic
                .get(&OP_GET_RECOVERY_FRAGMENT)
                .map_or(0, |t| t.tx_bytes);
        }
        self
    }

    fn add_interval(&mut self, start: Self, end: Self) {
        self.tx += end.tx - start.tx;
        self.fragment_tx += end.fragment_tx - start.fragment_tx;
        self.object_bytes += end.object_bytes - start.object_bytes;
        self.symbol_bytes += end.symbol_bytes - start.symbol_bytes;
        self.rebuilt_symbols += end.rebuilt_symbols - start.rebuilt_symbols;
        self.recovered_copies += end.recovered_copies - start.recovered_copies;
        self.interpolated += end.interpolated - start.interpolated;
    }

    fn report(self) -> Json {
        let delivered = self.object_bytes + self.symbol_bytes;
        object([
            ("background_tx_bytes", Json::uint(self.tx)),
            ("fragment_tx_bytes", Json::uint(self.fragment_tx)),
            ("restored_object_bytes", Json::uint(self.object_bytes)),
            ("restored_fragment_bytes", Json::uint(self.symbol_bytes)),
            ("rebuilt_fragments", Json::uint(self.rebuilt_symbols)),
            ("copies_from_fragments", Json::uint(self.recovered_copies)),
            ("interpolated_sources", Json::uint(self.interpolated)),
            (
                "repair_byte_amplification",
                Json::opt_float((delivered != 0).then(|| self.tx as f64 / delivered as f64)),
            ),
        ])
    }
}

#[derive(Default)]
pub(crate) struct Audit {
    open: BTreeMap<usize, (Snapshot, Counters)>,
    waves: BTreeMap<usize, Json>,
    union_start: Option<Counters>,
    union: Counters,
    work: Counters,
    final_state: Snapshot,
    peak_sleeping: usize,
    sleeping_full: usize,
    sleeping_fragments: usize,
}

impl Audit {
    pub fn delivered(&mut self, delivered: Delivered) {
        self.work.object_bytes += delivered.object_bytes;
        self.work.symbol_bytes += delivered.symbol_bytes;
        self.work.rebuilt_symbols += delivered.rebuilt_symbols;
        self.work.recovered_copies += delivered.recovered_copies;
        self.work.interpolated += delivered.interpolated_sources;
    }

    pub fn begin(&mut self, wave: usize, snapshot: Snapshot, nodes: &[Node]) {
        let start = self.work.sample(nodes);
        self.union_start.get_or_insert(start);
        self.open.insert(wave, (snapshot, start));
    }

    pub fn finish(
        &mut self,
        wave: Option<usize>,
        snapshot: Snapshot,
        nodes: &[Node],
    ) -> Result<(), RunError> {
        let end = self.work.sample(nodes);
        let Some(wave) = wave else {
            for wave in self.open.keys().copied().collect::<Vec<_>>() {
                self.close(wave, &snapshot, end)?;
            }
            self.final_state = snapshot;
            return Ok(());
        };
        self.close(wave, &snapshot, end)
    }

    fn close(&mut self, wave: usize, snapshot: &Snapshot, end: Counters) -> Result<(), RunError> {
        let (before, start) = self
            .open
            .remove(&wave)
            .ok_or_else(|| RunError::new("missing recovery window"))?;
        let mut interval = Counters::default();
        interval.add_interval(start, end);
        self.waves.insert(
            wave,
            object([
                ("departure_index", Json::uint(wave as u64)),
                ("after_departure", before.report()),
                ("at_deadline", snapshot.report()),
                ("repair", interval.report()),
            ]),
        );
        if self.open.is_empty() {
            self.union
                .add_interval(self.union_start.take().expect("open repair interval"), end);
        }
        Ok(())
    }

    pub fn sleep_sample(
        &mut self,
        sleeping: &BTreeSet<usize>,
        holders: &BTreeMap<ShardId, BTreeSet<usize>>,
        stripes: &BTreeMap<ShardId, Stripe>,
    ) {
        self.peak_sleeping = self.peak_sleeping.max(sleeping.len());
        self.sleeping_full = self.sleeping_full.max(
            holders
                .values()
                .map(|set| set.intersection(sleeping).count())
                .sum(),
        );
        self.sleeping_fragments = self.sleeping_fragments.max(
            stripes
                .values()
                .map(|s| {
                    s.fragments
                        .values()
                        .filter(|i| sleeping.contains(i))
                        .count()
                })
                .sum(),
        );
    }

    pub fn report(&self) -> Json {
        object([
            ("final", self.final_state.report()),
            ("waves", Json::Array(self.waves.values().cloned().collect())),
            ("repair_window", self.union.report()),
            (
                "total_rebuilt_fragments",
                Json::uint(self.work.rebuilt_symbols),
            ),
            (
                "total_copies_from_fragments",
                Json::uint(self.work.recovered_copies),
            ),
            ("peak_sleeping_hosts", Json::uint(self.peak_sleeping as u64)),
            (
                "peak_sleeping_complete_copies",
                Json::uint(self.sleeping_full as u64),
            ),
            (
                "peak_sleeping_fragment_positions",
                Json::uint(self.sleeping_fragments as u64),
            ),
        ])
    }
}
