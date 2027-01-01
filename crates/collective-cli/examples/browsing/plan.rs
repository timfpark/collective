//! Accept only the two reviewed recipes. In particular, a report producer
//! cannot supply an arbitrary OS path, object, amount of work or budget.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::time::{Duration, Instant};

use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_mount::benchmark::{
    BOOKKEEPING, DEADLINE, Fault, HANDLES, NODES, Query, TEMPORARY_BYTES,
};
use collective_mount::{CACHE_BYTES, Limits, MAX_READ, MAX_READAHEAD, Snapshot};
use collective_object::{Cid, FormatPolicy};
use collective_runtime::{ChaCha20Rng, DeterministicRng};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Result, digest};

const MAX_PLAN: u64 = 2 << 20;
const TINY: &str = "6c1f3c3dc739b5862a74e9a4f35dceda5700fa63b1b36ecad70749bbb790e9d3";
const FULL: &str = "60dca3d8837b2d35ab2d6d781b1fae319aa19469da8aa96d8e3e63a77d944d0e";

#[derive(Deserialize)]
pub struct Plan {
    pub workload: Workload,
    pub snapshots: Vec<Recipe>,
    pub visits: Vec<Visit>,
    pub policy: Value,
}

#[derive(Deserialize)]
pub struct Workload {
    data_seed: u64,
    pub requests: Vec<Request>,
}

#[derive(Deserialize)]
pub struct Recipe {
    pub id: String,
    root_cid: Option<String>,
    reachable_sha256: Option<String>,
    source_bytes: Option<usize>,
    entries: Option<BTreeMap<String, Option<Content>>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Content {
    Text(String),
    Stream {
        chacha20_bytes: usize,
        substream: String,
    },
}

#[derive(Deserialize)]
pub struct Visit {
    pub snapshot: usize,
    pub read_ahead: bool,
    pub offline: bool,
    pub steps: Vec<Step>,
    fault: Option<Injection>,
}

#[derive(Deserialize)]
struct Injection {
    cid: String,
    kind: String,
}

#[derive(Deserialize)]
pub struct Step {
    pub phase: String,
    pub request_index: usize,
}

#[derive(Deserialize)]
pub struct Request {
    pub checkpoint: String,
    pub path: String,
    pub operation: String,
    op: Operation,
    pub expected: Value,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Operation {
    Named(String),
    Range { start: u64, end: u64 },
    List { list: Option<usize> },
}

impl Request {
    pub fn query(&self) -> Result<Query> {
        Ok(match &self.op {
            Operation::Named(name) if name == "lookup" => Query::Lookup,
            Operation::Named(name) if name == "read" && self.operation == "music_playback" => {
                Query::Playback
            }
            Operation::Named(name) if name == "read" => Query::Read,
            Operation::Range { start, end } => Query::Range(*start..*end),
            Operation::List { list } => Query::List(*list),
            _ => return Err("unsupported trial operation".into()),
        })
    }

    pub fn expected(&self, visit: &Visit, step: &Step) -> Value {
        match visit.fault.as_ref().map(|f| f.kind.as_str()) {
            Some("missing") => json!("unavailable"),
            Some("corrupt") => json!("corrupt"),
            _ if step.phase == "offline_miss" => json!("unavailable"),
            _ => self.expected.clone(),
        }
    }
}

pub fn budgets() -> Value {
    let limits = Limits::default();
    json!({
        "cache_bytes": CACHE_BYTES, "max_read": MAX_READ, "max_read_ahead": MAX_READAHEAD,
        "requests_per_second": limits.requests_per_second,
        "source_requests_per_second": limits.source_requests_per_second,
        "wire_bytes_per_second": limits.wire_bytes_per_second,
        "prefetch_bytes_per_second": limits.prefetch_bytes_per_second,
        "concurrency": limits.concurrency, "deadline_seconds": DEADLINE.as_secs(),
        "bookkeeping_bytes": BOOKKEEPING, "temporary_bytes": TEMPORARY_BYTES,
        "handles": HANDLES, "nodes": NODES,
    })
}

impl Visit {
    pub fn limits(&self) -> Limits {
        Limits {
            cold: !self.offline,
            offline: self.offline,
            read_ahead: self.read_ahead,
            ..Limits::default()
        }
    }

    pub fn injection(&self) -> Result<Option<Fault>> {
        let Some(fault) = &self.fault else {
            return Ok(None);
        };
        let cid = Cid::from_text(&fault.cid)?;
        Ok(Some(match fault.kind.as_str() {
            "missing" => Fault::Missing(cid),
            "corrupt" => Fault::Corrupt(cid),
            "drop_once" => Fault::DropOnce(cid),
            _ => return Err("unsupported trial fault".into()),
        }))
    }
}

pub struct Source {
    pub snapshot: Snapshot,
    pub identity: Value,
    pub setup: Duration,
    pub join: Duration,
}

impl Plan {
    pub fn load(path: &Path) -> Result<(Value, Self)> {
        let mut raw = Vec::new();
        File::open(path)?.take(MAX_PLAN + 1).read_to_end(&mut raw)?;
        if raw.len() as u64 > MAX_PLAN {
            return Err("oversized mount plan".into());
        }
        let document: Value = serde_json::from_slice(&raw)?;
        let trial = &document["trial"];
        let fingerprint = digest(&serde_json::to_vec(trial)?);
        if !matches!(fingerprint.as_str(), TINY | FULL)
            || document["kind"] != "mount_benchmark_plan"
            || document["schema_version"] != 1
            || document["trial_sha256"] != fingerprint
            || document["generator"]["cargo_lock_sha256"]
                != digest(include_bytes!("../../../../Cargo.lock"))
            || document["generator"]["toolchain_sha256"]
                != digest(include_bytes!("../../../../rust-toolchain.toml"))
            || trial["fixture_sha256"] != digest(&serde_json::to_vec(&trial["workload"])?)
            || trial["policy_sha256"] != digest(&serde_json::to_vec(&trial["policy"])?)
            || serde_json::to_vec(&document)? != raw
        {
            return Err("unrecognized or changed mount plan; no trial".into());
        }
        let plan: Self = serde_json::from_value(trial.clone())?;
        if plan.policy["budgets"] != budgets() {
            return Err("trial limits differ from the approved policy".into());
        }
        Ok((document, plan))
    }

    pub fn source(&self, index: usize) -> Result<Source> {
        let start = Instant::now();
        let recipe = self.snapshots.get(index).ok_or("unknown trial snapshot")?;
        let inputs = recipe.entries.as_ref().ok_or("unsupported checkpoint")?;
        let mut data = Vec::new();
        for (path, entry) in inputs {
            let bytes = match entry {
                None => None,
                Some(Content::Text(text)) => Some(text.as_bytes().to_vec()),
                Some(Content::Stream {
                    chacha20_bytes,
                    substream,
                }) => {
                    let mut bytes = vec![0; *chacha20_bytes];
                    ChaCha20Rng::from_seed_u64(self.workload.data_seed)
                        .derive_substream(substream)
                        .fill_bytes(&mut bytes);
                    Some(bytes)
                }
            };
            data.push((path, bytes));
        }
        let entries = data
            .iter()
            .map(|(path, data)| match data {
                Some(bytes) => SnapshotEntry::File { path, bytes },
                None => SnapshotEntry::Directory { path },
            })
            .collect::<Vec<_>>();
        let limits = SnapshotLimits {
            max_entries: entries.len(),
            max_content_bytes: 25 << 20,
        };
        let batch = build_snapshot(&entries, limits, FormatPolicy::AllowDraft)?;
        let mut reachable = Sha256::new();
        let mut objects = batch.objects().iter().collect::<Vec<_>>();
        objects.sort_by_key(|o| o.cid());
        for object in objects {
            let raw = object.raw_bytes();
            reachable.update(object.cid().as_canonical_bytes());
            reachable.update((raw.len() as u64).to_be_bytes());
            reachable.update(raw);
        }
        let digest = format!("{:x}", reachable.finalize());
        let setup = start.elapsed();
        let joining = Instant::now();
        let snapshot = Snapshot::verify(batch)?;
        let join = joining.elapsed();
        let root = snapshot.root().to_text();
        let bytes = snapshot.encoded_bytes();
        if recipe.root_cid.as_ref() != Some(&root)
            || recipe.reachable_sha256.as_ref() != Some(&digest)
            || recipe.source_bytes != Some(bytes)
        {
            return Err("trial source does not reproduce the gated snapshot".into());
        }
        Ok(Source {
            snapshot,
            setup,
            join,
            identity: json!({"id": recipe.id, "root_cid": root, "reachable_sha256": digest, "source_bytes": bytes}),
        })
    }
}
