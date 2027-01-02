//! Validate one raw, single-network slot before accepting any of its values.
//! A missing completion keeps its place. A replay is never another pair.

mod files;

use super::{
    BTreeMap, BTreeSet, Batch, Case, Error, Factor, Json, LAYOUTS, Links, Profile, Slot, Trial,
    copies, directories, field, fixed, hash, list, number, object, seed_list, text,
};
use crate::filesystem::corpus::{PUBLISHER_BUDGET, READER_BUDGET};
use crate::scorecard::{SIMULATOR_VERSION, nearest_rank_u64};

#[derive(Default)]
pub(super) struct Samples {
    pub pairs: BTreeMap<&'static str, Vec<[Option<u64>; 2]>>,
    pub layouts: [Limits; LAYOUTS.len()],
    pub disqualified: BTreeSet<String>,
    coverage: BTreeMap<String, BTreeMap<&'static str, u64>>,
    costs: BTreeMap<String, Costs>,
    repairs: BTreeMap<String, Repair>,
}

#[derive(Default)]
pub(super) struct Limits {
    pub seeds: usize,
    pub capacity: usize,
    pub matched: u64,
    pub directory: u64,
    pub file: u64,
    pub directory_violations: u64,
    pub file_violations: u64,
    worst: BTreeMap<&'static str, (u64, Json)>,
}

#[derive(Default)]
struct Costs {
    times: Vec<u64>,
    sums: BTreeMap<&'static str, u64>,
    peaks: BTreeMap<&'static str, u64>,
}

#[derive(Default)]
struct Repair {
    reached: u64,
    misses: Vec<Json>,
    deadline_tx: u64,
    late_tx: u64,
    later_reads: u64,
    edit_tx: Vec<u64>,
    edit_failures: Vec<Json>,
}

fn counts(totals: &BTreeMap<&'static str, u64>) -> Json {
    Json::Object(
        totals
            .iter()
            .map(|(&k, &v)| (k.into(), Json::uint(v)))
            .collect(),
    )
}

fn flag(row: &Json, key: &str) -> Result<bool, Error> {
    field(row, key)?
        .as_bool()
        .ok_or_else(|| format!("expected boolean '{key}'").into())
}

fn single<'a>(slot: Slot, profiles: &'a Json, links: &Links) -> Result<&'a Json, Error> {
    let network = field(profiles, slot.profile)?;
    let [run] = list(network, "runs")? else {
        return Err("expected one archive seed".into());
    };
    if profiles.as_object().is_none_or(|map| map.len() != 1)
        || field(network, "link_profile_sha256")? != field(&links.hashes(), slot.profile)?
        || number(run, "seed")? != slot.seed
        || text(run, "trace_fingerprint")?.is_empty()
    {
        return Err("mismatched network, seed or replay trace".into());
    }
    Ok(run)
}

impl Samples {
    pub fn record(
        &mut self,
        batch: Batch<'_>,
        slot: Slot,
        links: &Links,
        raw: &Json,
    ) -> Result<String, Error> {
        let workload = field(raw, "workload")?;
        let kind = match slot.trial {
            Trial::Files(_) => "filesystem_experiment",
            Trial::Directory(_) => "directory_experiment",
            Trial::Shards(_) => "filesystem_shard_experiment",
        };
        if number(raw, "schema_version")? != 1
            || text(raw, "kind")? != kind
            || text(raw, "simulator_version")? != SIMULATOR_VERSION
            || field(raw, "seeds")? != &seed_list(&[slot.seed])
            || !flag(raw, "duplicate_seed_trace_check")?
            || text(raw, "fixture_sha256")? != hash(workload)?
        {
            return Err("wrong filesystem fixture, schema, seed or replay".into());
        }
        let mut inputs = vec![field(raw, "fixture_sha256")?.clone()];
        let policies = slot.trial.policies()?;
        match slot.trial {
            Trial::Files(case) | Trial::Directory(case) => {
                let draw = batch.draw(slot.trial, slot.seed)?;
                let budgets = field(workload, "host_budgets_bytes")?;
                if text(workload, "case")? != case.name()
                    || number(workload, "data_seed")? != draw.data
                    || number(workload, "request_seed")? != draw.request
                    || field(workload, "paired_seeds")? != &seed_list(&draw.paired)
                    || number(budgets, "publisher")? != PUBLISHER_BUDGET
                    || number(budgets, "reader")? != READER_BUDGET
                    || number(raw, "providers")? != 1
                {
                    return Err("unmatched logical inputs or budgets".into());
                }
                if matches!(slot.trial, Trial::Directory(_)) {
                    self.catalogs(slot, raw, links, &policies, &mut inputs)?;
                } else {
                    self.files(slot, raw, links, &policies, &mut inputs)?;
                }
            }
            Trial::Shards(factor) => {
                let [pair] = list(raw, "pairs")? else {
                    return Err("expected one shard pair".into());
                };
                if text(raw, "factor")? != factor.name()
                    || field(workload, "network")? != &copies::parameters(3)
                    || field(raw, "link_profiles_sha256")? != &links.only(slot.profile)?.hashes()
                    || text(pair, "profile")? != slot.profile
                    || number(pair, "seed")? != slot.seed
                {
                    return Err("unmatched shard factor, placement, profile or seed".into());
                }
                let mut tx = [None; 2];
                for (i, arm) in ["control", "candidate"].into_iter().enumerate() {
                    let publication = field(raw, arm)?;
                    if text(publication, "policy")? != policies[i].id()
                        || !flag(publication, "history_independent")?
                    {
                        return Err("wrong or history-dependent shard control".into());
                    }
                    inputs.push(Json::string(hash(publication)?));
                    tx[i] = self
                        .repairs
                        .entry(format!("{}/{arm}", factor.name()))
                        .or_default()
                        .record(factor, slot.seed, field(pair, arm)?)?;
                }
                if factor == Factor::Chunker {
                    self.pairs.entry("chunker").or_default().push(tx);
                }
            }
        }
        hash(&Json::Array(inputs))
    }

    fn catalogs(
        &mut self,
        slot: Slot,
        raw: &Json,
        links: &Links,
        policies: &[Profile],
        inputs: &mut Vec<Json>,
    ) -> Result<(), Error> {
        let catalogs = list(raw, "catalogs")?;
        if catalogs.len() != if slot.trial.diagnostic() { 1 } else { 6 } {
            return Err("incomplete directory control".into());
        }
        for catalog in catalogs {
            let layouts = field(catalog, "layouts")?;
            inputs.push(field(catalog, "logical_sha256")?.clone());
            inputs.push(Json::string(hash(field(catalog, "probes")?)?));
            for &policy in policies {
                let name = directories::layout_name(
                    policy.catalog_layout().ok_or("missing catalog policy")?,
                );
                let layout = field(layouts, name)?;
                if text(layout, "status")? == "unsupported" {
                    if name != "flat" || number(layout, "required")? <= number(layout, "maximum")? {
                        return Err("unexpected unsupported directory".into());
                    }
                    continue;
                }
                let control = field(layout, "history")?;
                if text(control, "policy")? != policy.id() || !flag(control, "history_independent")?
                {
                    return Err("wrong or history-dependent directory control".into());
                }
                inputs.push(Json::string(hash(control)?));
                let run = single(slot, field(layout, "profiles")?, links)?;
                let ops = list(run, "operations")?;
                if ops.is_empty() || !ops.len().is_multiple_of(2) {
                    return Err("incomplete directory probes".into());
                }
                for op in ops {
                    if !flag(op, "verified")? {
                        return Err("unverified directory operation".into());
                    }
                    if text(op, "phase")? == "cold" && text(op, "operation")? == "complete_listing"
                    {
                        let key = format!("directory/{}/{name}", text(catalog, "id")?);
                        let cost = self.costs.entry(key).or_default();
                        cost.times.push(number(op, "latency_ns")?);
                        cost.add("network_calls", number(op, "round_trips")?)?;
                        cost.add("wire_bytes", number(op, "wire_bytes")?)?;
                    }
                }
            }
        }
        Ok(())
    }

    pub fn diagnostics(&self) -> Json {
        object([
            (
                "history_failures",
                Json::Array(self.disqualified.iter().map(Json::string).collect()),
            ),
            (
                "one_shot_outcomes",
                Json::Object(
                    self.coverage
                        .iter()
                        .map(|(k, v)| (k.clone(), counts(v)))
                        .collect(),
                ),
            ),
            (
                "serial_limits",
                Json::Object(
                    LAYOUTS
                        .iter()
                        .zip(&self.layouts)
                        .map(|(&name, stats)| (name.into(), stats.json()))
                        .collect(),
                ),
            ),
            (
                "cold_costs",
                Json::Object(
                    self.costs
                        .iter()
                        .map(|(k, v)| (k.clone(), v.json()))
                        .collect(),
                ),
            ),
            (
                "shards",
                Json::Object(
                    self.repairs
                        .iter()
                        .map(|(k, v)| (k.clone(), v.json()))
                        .collect(),
                ),
            ),
        ])
    }
}

impl Limits {
    fn json(&self) -> Json {
        object([
            ("matched_targets", Json::uint(self.matched)),
            ("capacity_seeds", Json::uint(self.capacity as u64)),
            ("max_extra_directory_calls", Json::uint(self.directory)),
            ("max_extra_file_metadata_calls", Json::uint(self.file)),
            (
                "over_directory_limit",
                Json::uint(self.directory_violations),
            ),
            ("over_file_limit", Json::uint(self.file_violations)),
            (
                "worst",
                Json::Object(
                    self.worst
                        .iter()
                        .map(|(&k, (_, v))| (k.into(), v.clone()))
                        .collect(),
                ),
            ),
        ])
    }
}

impl Costs {
    fn add(&mut self, name: &'static str, value: u64) -> Result<(), Error> {
        let count = self.sums.entry(name).or_default();
        *count = count.checked_add(value).ok_or("overflow in read totals")?;
        Ok(())
    }

    fn json(&self) -> Json {
        object([
            ("timed", Json::uint(self.times.len() as u64)),
            ("p50_ns", Json::opt_uint(nearest_rank_u64(&self.times, 50))),
            ("p95_ns", Json::opt_uint(nearest_rank_u64(&self.times, 95))),
            ("totals", counts(&self.sums)),
            ("peaks", counts(&self.peaks)),
        ])
    }
}

impl Repair {
    fn record(&mut self, factor: Factor, seed: u64, arm: &Json) -> Result<Option<u64>, Error> {
        let edits = list(arm, "edits")?;
        let expected = if factor == Factor::Directory {
            ["add", "rename", "delete"]
        } else {
            ["overwrite", "early-insert", "repeat"]
        };
        if edits.len() != expected.len() {
            return Err("missing shard edit".into());
        }
        for (edit, id) in edits.iter().zip(expected) {
            if text(edit, "edition")? != id {
                return Err("wrong shard edit order".into());
            }
        }
        let after = field(arm, "after_edits")?;
        let pinned = field(after, "publisher_offline")?;
        if number(field(pinned, "wire")?, "tx_bytes")? != 0
            || number(pinned, "verified")? != number(pinned, "attempts")?
        {
            return Err("publisher lost a retained citation".into());
        }
        if text(&edits[2], "status")? != "converged" {
            self.edit_failures.push(object([
                ("seed", Json::uint(seed)),
                ("at", field(arm, "failed_at")?.clone()),
            ]));
            return Ok(None);
        }
        // Edit three is the second insertion, including the dropped call.
        let window = field(&edits[2], "window")?;
        let tx = number(&edits[2], "bytes_sent_per_edit")?;
        if !flag(window, "converged")?
            || tx != number(field(window, "observed")?, "tx_bytes")?
            || tx != number(window, "bytes_to_target")?
        {
            return Err("edit TX does not match the converged sender window".into());
        }
        self.edit_tx.push(tx);
        let repair = field(after, "repair")?;
        let remote = field(after, "reader")?;
        let offline = field(after, "reader_offline")?;
        let reads = number(pinned, "attempts")?;
        for visit in [remote, offline] {
            if reads == 0
                || number(visit, "attempts")? != reads
                || number(visit, "verified")? != reads
            {
                return Err("lost or incomplete shard read after publisher loss".into());
            }
        }
        let reached = flag(repair, "converged")?;
        if number(field(offline, "wire")?, "tx_bytes")? != 0
            || number(repair, "deadline_ns")?.checked_sub(number(repair, "start_ns")?)
                != Some(165_000_000_000)
            || number(repair, "min_shard_copies")? == 0
            || number(repair, "min_index_copies")? == 0
            || reached == field(repair, "time_to_target_ns")?.is_null()
            || reached != flag(arm, "completed")?
            || !reached && text(arm, "failed_at")? != "repair"
        {
            return Err("invalid repair, loss or retained-read traffic".into());
        }
        let late = number(field(after, "late_repair")?, "tx_bytes")?;
        self.deadline_tx = self
            .deadline_tx
            .checked_add(number(field(repair, "observed")?, "tx_bytes")?)
            .ok_or("overflow in repair TX")?;
        self.late_tx = self
            .late_tx
            .checked_add(late)
            .ok_or("overflow in late repair TX")?;
        self.later_reads = self
            .later_reads
            .checked_add(reads)
            .ok_or("overflow in repair reads")?;
        if reached {
            self.reached += 1;
        } else {
            self.misses.push(object([
                ("seed", Json::uint(seed)),
                (
                    "shards_short",
                    field(repair, "shards_below_target")?.clone(),
                ),
                (
                    "indexes_short",
                    field(repair, "indexes_below_target")?.clone(),
                ),
                ("late_tx_bytes", Json::uint(late)),
            ]));
        }
        Ok(Some(tx))
    }

    fn json(&self) -> Json {
        object([
            (
                "third_edit_tx_p50_bytes",
                if self.edit_failures.is_empty() {
                    Json::opt_uint(nearest_rank_u64(&self.edit_tx, 50))
                } else {
                    Json::Null
                },
            ),
            ("edit_failures", Json::Array(self.edit_failures.clone())),
            ("reached_by_165s", Json::uint(self.reached)),
            ("misses", Json::Array(self.misses.clone())),
            ("deadline_tx_bytes", Json::uint(self.deadline_tx)),
            ("late_tx_bytes", Json::uint(self.late_tx)),
            ("verified_reads_after_drain", Json::uint(self.later_reads)),
        ])
    }
}
