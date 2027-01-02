//! Per-host byte accounting. A prefix can cross a symbol boundary and an
//! entire symbol can be padding. Count only positions actually on disk.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::recovery::{FRAGMENTS, RECORDS, REFERENCES};
use collective_object::{Cid, FormatPolicy, ShardBounds, uvarint_encoded_len, verify_manifest};
use collective_sim::SimLocalStore;
use collective_storage::shard_index::ShardIndex;
use collective_storage::{MetadataNamespace, metadata_entry_bytes};

use super::State;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::runner::RunError;

#[derive(Clone, Copy)]
struct Symbol {
    framing: usize,
    padding: usize,
    parity: bool,
}

#[derive(Default)]
pub(crate) struct Layout {
    records: BTreeSet<Cid>,
    references: BTreeSet<Vec<u8>>,
    symbols: BTreeMap<Cid, BTreeMap<usize, Symbol>>,
}

impl Layout {
    pub fn new(state: &State, editions: &[Arc<ShardIndex>]) -> Result<Self, RunError> {
        let mut layout = Self::default();
        for (n, index) in editions.iter().enumerate() {
            for cut in index.partition().cuts().iter().chain(state.extras(n)) {
                let id = cut.shard.shard_id();
                let Some(stripe) = state.stripes.get(id) else {
                    continue;
                };
                layout.references.insert(
                    [
                        id.as_canonical_bytes(),
                        index.edition_root().as_canonical_bytes(),
                    ]
                    .concat(),
                );
                if !layout.records.insert(stripe.cid.clone()) {
                    continue;
                }
                let record = &stripe.record;
                let width = record.symbol_len();
                let mut framing = vec![0; record.k()];
                let mut offset = 0;
                let pages = verify_manifest(
                    cut.shard.descriptor(),
                    cut.shard.manifest().pages(),
                    &ShardBounds::DRAFT_DEFAULT,
                    FormatPolicy::AllowDraft,
                )
                .map_err(|e| RunError::new(e.to_string()))?;
                for entry in pages
                    .as_complete()
                    .ok_or_else(|| RunError::new("incomplete recovery inventory"))?
                    .entries()
                {
                    let bytes = entry.raw_byte_length();
                    for _ in 0..uvarint_encoded_len(bytes) {
                        framing[offset / width] += 1;
                        offset += 1;
                    }
                    offset += bytes as usize;
                }
                if offset != record.frame_len() {
                    return Err(RunError::new(
                        "recovery frame disagrees with stored inventory",
                    ));
                }
                for (pos, cid) in record.fragment_cids().iter().enumerate() {
                    let Some(&holder) = stripe.fragments.get(&pos) else {
                        continue;
                    };
                    // Positions can have identical CIDs (always for 1+1).
                    // Deduplicate per disk, not across source and parity hosts.
                    let parity = pos >= record.k();
                    layout
                        .symbols
                        .entry(cid.clone())
                        .or_default()
                        .entry(holder)
                        .or_insert_with(|| Symbol {
                            framing: framing.get(pos).copied().unwrap_or(0),
                            padding: if parity {
                                0
                            } else {
                                ((pos + 1) * width).saturating_sub(offset).min(width)
                            },
                            parity,
                        });
                }
            }
        }
        Ok(layout)
    }
}

#[derive(Default)]
pub(crate) struct Storage {
    records: u64,
    references: u64,
    fragments: u64,
    source: u64,
    parity: u64,
    padding: u64,
    framing: u64,
}

impl Storage {
    pub fn capture(
        &mut self,
        host: usize,
        store: &SimLocalStore,
        layout: &Layout,
    ) -> Result<(), RunError> {
        let charge = |ns: &MetadataNamespace, key: &[u8], raw: &[u8]| {
            metadata_entry_bytes(ns, key, raw).map_err(|e| RunError::new(e.to_string()))
        };
        for cid in &layout.records {
            let key = cid.as_canonical_bytes();
            if let Some(bytes) = store.get_durable_metadata(&RECORDS, key) {
                cid.verify_raw_bytes(&bytes)
                    .map_err(|e| RunError::new(e.to_string()))?;
                self.records += charge(&RECORDS, key, &bytes)?;
            }
        }
        for key in &layout.references {
            if let Some(bytes) = store.get_durable_metadata(&REFERENCES, key) {
                self.references += charge(&REFERENCES, key, &bytes)?;
            }
        }
        for (cid, positions) in &layout.symbols {
            let Some(symbol) = positions.get(&host) else {
                continue;
            };
            let key = cid.as_canonical_bytes();
            let bytes = store
                .get_durable_metadata(&FRAGMENTS, key)
                .ok_or_else(|| RunError::new("assigned symbol not flushed"))?;
            cid.verify_raw_bytes(&bytes)
                .map_err(|e| RunError::new(e.to_string()))?;
            self.fragments += charge(&FRAGMENTS, key, &bytes)?;
            if symbol.parity {
                self.parity += bytes.len() as u64;
            } else {
                self.source += bytes.len() as u64;
                self.padding += symbol.padding as u64;
                self.framing += symbol.framing as u64;
            }
        }
        Ok(())
    }

    pub fn report(&self) -> Json {
        object([
            ("record_bytes", Json::uint(self.records)),
            ("edition_reference_bytes", Json::uint(self.references)),
            ("fragment_storage_bytes", Json::uint(self.fragments)),
            ("source_bytes", Json::uint(self.source)),
            ("parity_bytes", Json::uint(self.parity)),
            ("source_padding_bytes", Json::uint(self.padding)),
            ("source_framing_bytes", Json::uint(self.framing)),
        ])
    }
}
