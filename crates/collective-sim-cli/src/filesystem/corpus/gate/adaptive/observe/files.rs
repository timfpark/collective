//! Keep request order and unsupported slots until after matching. In
//! particular, neither a replay nor another seek is a new network seed.

use collective_fs::draft::file::{FileSchema, MAX_FILE_BYTES};

use super::super::{DIRECTORY_LIMIT, FILE_LIMIT, MIB, combined, faults as schedule, reads};
use super::{
    BTreeMap, BTreeSet, Case, Costs, Error, Json, LAYOUTS, Limits, Links, Profile, Samples, Slot,
    Trial, field, fixed, flag, hash, list, nearest_rank_u64, number, object, single, text,
};

struct Questions<'a> {
    case: Case,
    requests: &'a [Json],
    checkpoints: &'a [Json],
    faults: BTreeMap<usize, &'a str>,
}

struct Cold<'a> {
    kind: &'a str,
    observation: &'a Json,
    costs: &'a Json,
}

impl<'a> Questions<'a> {
    fn new(case: Case, workload: &'a Json) -> Result<Self, Error> {
        let requests = list(workload, "requests")?;
        let checkpoints = list(workload, "checkpoints")?;
        let mut faults = BTreeMap::new();
        for row in list(workload, "failure_schedule")? {
            let i = usize::try_from(number(row, "target_index")?)?;
            if i >= requests.len()
                || text(row, "phase")? != "one_shot"
                || faults.insert(i, text(row, "fault")?).is_some()
            {
                return Err("invalid fault schedule".into());
            }
        }
        if requests.is_empty()
            || checkpoints.is_empty()
            || faults.values().copied().ne(schedule(case).iter().copied())
        {
            return Err("missing questions or changed filesystem fault schedule".into());
        }
        Ok(Self {
            case,
            requests,
            checkpoints,
            faults,
        })
    }

    /// Check coverage of the writer's exact comparisons. The root and map
    /// comparisons themselves happen in memory, not via the report digests.
    fn history(&self, control: &'a Json) -> Result<(bool, BTreeSet<&'a str>), Error> {
        let states = list(control, "checkpoints")?;
        if states.len() != self.checkpoints.len() {
            return Err("incomplete checkpoint set".into());
        }
        let mut comparisons = list(control, "comparisons")?.iter();
        let mut unsupported = BTreeSet::new();
        let mut independent = true;
        for (logical, state) in self.checkpoints.iter().zip(states) {
            let id = text(logical, "id")?;
            if text(state, "id")? != id {
                return Err("checkpoint order drift".into());
            }
            if text(state, "status")? == "unsupported" {
                if number(state, "required")? <= number(state, "maximum")? {
                    return Err("invalid capacity exclusion".into());
                }
                unsupported.insert(id);
                continue;
            }
            let fresh = format!("fresh:{id}");
            let same = field(logical, "same_as")?.as_str();
            for left in std::iter::once(fresh.as_str()).chain(same) {
                let proof = comparisons.next().ok_or("missing history comparison")?;
                if text(state, "status")? != "verified"
                    || text(proof, "left_history")? != left
                    || text(proof, "right_history")? != id
                    || text(proof, "right_root")? != text(state, "root_cid")?
                {
                    return Err("unmatched history evidence".into());
                }
                independent &= flag(proof, "root_equal")?
                    && flag(proof, "reachable_bytes_equal")?
                    && text(proof, "left_root")? == text(proof, "right_root")?
                    && field(proof, "first_difference")?.is_null();
            }
        }
        if comparisons.next().is_some()
            || unsupported.len() == states.len()
            || independent != flag(control, "history_independent")?
            || independent != flag(control, "eligible")?
        {
            return Err("inconsistent filesystem history gate".into());
        }
        Ok((independent, unsupported))
    }

    fn check_run(
        &self,
        run: &'a Json,
        unsupported: &BTreeSet<&str>,
        serial: bool,
        counts: &mut BTreeMap<&'static str, u64>,
    ) -> Result<Vec<Option<Cold<'a>>>, Error> {
        let operations = list(run, "operations")?;
        if operations.len() != self.requests.len() * reads::PHASES.len() {
            return Err("incomplete filesystem request schedule".into());
        }
        let mut cold = Vec::new();
        let (visits, _) = operations.as_chunks::<{ reads::PHASES.len() }>();
        for (i, phases) in visits.iter().enumerate() {
            let question = &self.requests[i];
            let id = text(question, "checkpoint")?;
            for (op, (phase, cache)) in phases.iter().zip(reads::PHASES) {
                let input = usize::try_from(number(op, "request_index")?)?;
                let request = self.requests.get(input).ok_or("unknown request index")?;
                let listing = phase == "cold_list";
                if text(op, "phase")? != phase
                    || text(op, "cache_state")? != cache
                    || number(op, "target_index")? != i as u64
                    || (!listing && input != i)
                    || (listing
                        && (text(request, "checkpoint")? != id
                            || text(request, "path")?
                                != text(question, "path")?
                                    .rsplit_once('/')
                                    .map_or("", |(p, _)| p)
                            || !field(field(request, "op")?, "list")?.is_null()))
                {
                    return Err("unpaired request or cache phase".into());
                }
                let obs = field(op, "observation")?;
                if unsupported.contains(id) {
                    if !obs.is_null()
                        || text(op, "outcome")? != "unsupported"
                        || flag(op, "eligible")?
                        || flag(op, "verified")?
                    {
                        return Err("unsupported archive read was scored".into());
                    }
                    if phase == "one_shot" {
                        *counts.entry("unsupported").or_default() += 1;
                        cold.push(None);
                    }
                    continue;
                }
                let fault = self.faults.get(&i).copied().filter(|_| phase == "one_shot");
                let outcome = match fault {
                    Some("not_found") => "unavailable",
                    Some("corrupt_bytes") => "corrupt_rejected",
                    Some("cancel_after_1ms") => "cancelled",
                    None | Some("drop_first_attempt") => {
                        if field(request, "expected")?.as_str() == Some("absent") {
                            "proven_miss"
                        } else {
                            "verified"
                        }
                    }
                    _ => return Err("unknown filesystem fault".into()),
                };
                let success = matches!(outcome, "verified" | "proven_miss");
                let costs = field(obs, "costs")?;
                let useful = match field(request, "expected")?
                    .as_object()
                    .and_then(|v| v.get("bytes"))
                {
                    Some(bytes) if success => bytes.as_u64().ok_or("invalid expected length")?,
                    _ => 0,
                };
                if text(op, "outcome")? != outcome
                    || flag(op, "verified")? != success
                    || !flag(op, "eligible")?
                    || field(obs, "failure")?.is_null() != success
                    || number(costs, "corrupt_rejections")?
                        != u64::from(outcome == "corrupt_rejected")
                    || number(costs, "useful_bytes")? != useful
                    || !success && !field(obs, "latency_ns")?.is_null()
                    || success && field(obs, "latency_ns")? != field(costs, "elapsed_ns")?
                    || fault == Some("drop_first_attempt") && number(costs, "retries")? == 0
                    || phase == "repeat"
                        && (number(costs, "object_requests")? != 0
                            || number(costs, "wire_bytes")? != 0)
                {
                    return Err(format!(
                        "unsafe {:?} read at {i}/{phase}: expected {outcome}",
                        self.case
                    )
                    .into());
                }
                if matches!(self.case, Case::Combined | Case::Batch) {
                    check_ledger(obs, costs, serial)?;
                }
                if phase == "one_shot" {
                    *counts.entry(outcome).or_default() += 1;
                    cold.push(Some(Cold {
                        kind: text(op, "operation")?,
                        observation: obs,
                        costs,
                    }));
                } else if listing && self.case == Case::Combined && serial {
                    let standalone = field(&visits[input][0], "observation")?;
                    if field(obs, "directory_calls_by_depth")?
                        != field(standalone, "directory_calls_by_depth")?
                    {
                        return Err("cold parent listing and standalone calls disagree".into());
                    }
                }
            }
        }
        Ok(cold)
    }

    fn listing(&self) -> Result<usize, Error> {
        let mut target = None;
        for (i, request) in self.requests.iter().enumerate() {
            if text(request, "checkpoint")? != "names-257"
                || !text(request, "path")?.is_empty()
                || field(request, "op")?
                    .as_object()
                    .and_then(|v| v.get("list"))
                    != Some(&Json::Null)
            {
                continue;
            }
            if number(field(request, "expected")?, "names")? != 257
                || self.faults.contains_key(&i)
                || target.replace(i).is_some()
            {
                return Err("ambiguous full listing primary".into());
            }
        }
        target.ok_or_else(|| "missing 257-name listing".into())
    }
}

fn check_ledger(obs: &Json, costs: &Json, serial: bool) -> Result<(), Error> {
    let calls = number(costs, "network_calls")?;
    if calls != list(obs, "calls")?.len() as u64
        || calls != number(costs, "object_requests")?
        || number(costs, "object_attempts")? != list(obs, "requested_cids")?.len() as u64
        || number(costs, "peak_cache_bytes")? > super::READER_BUDGET
        || number(costs, "dependency_waves")? > calls
        || serial
            && (number(costs, "dependency_waves")? != calls
                || number(costs, "object_attempts")? != calls)
    {
        return Err("inconsistent retrieval ledger or cache limit".into());
    }
    Ok(())
}

fn p95(rows: &[Option<Cold<'_>>], kind: &str, expected: usize) -> Result<Option<u64>, Error> {
    let mut times = Vec::new();
    for row in rows.iter().flatten().filter(|r| r.kind == kind) {
        if let Some(ns) = field(row.observation, "latency_ns")?.as_u64() {
            times.push(ns);
        }
    }
    if times.len() != expected {
        return Ok(None);
    }
    Ok(nearest_rank_u64(&times, 95))
}

impl Samples {
    pub(super) fn files(
        &mut self,
        slot: Slot,
        raw: &Json,
        links: &Links,
        policies: &[Profile],
        inputs: &mut Vec<Json>,
    ) -> Result<(), Error> {
        let Trial::Files(case) = slot.trial else {
            return Err("not a file trial".into());
        };
        let questions = Questions::new(case, field(raw, "workload")?)?;
        let layouts = list(raw, "layouts")?;
        if layouts.len() != policies.len()
            || text(raw, "cache_policy")? != reads::CACHE_NAME
            || number(raw, "max_retries_per_peer")? != u64::from(reads::RETRIES)
        {
            return Err("unmatched file policy or cache".into());
        }
        let mut flat = None;
        let mut prefix = [None; 2];
        let mut page = [None; 2];
        for (index, (&policy, layout)) in policies.iter().zip(layouts).enumerate() {
            let control = field(layout, "control")?;
            let key = if case == Case::Sizes {
                "profile"
            } else {
                "policy"
            };
            if text(control, key)? != policy.id() {
                return Err("wrong versioned file policy".into());
            }
            inputs.push(Json::string(hash(control)?));
            let (independent, unsupported) = questions.history(control)?;
            if !independent {
                self.disqualified.insert(policy.id());
                if !field(layout, "profiles")?.is_null() {
                    return Err("history-dependent graph released for timing".into());
                }
                continue;
            }
            if case == Case::Combined {
                for checkpoint in questions.checkpoints {
                    let id = text(checkpoint, "id")?;
                    let excluded =
                        policy == Profile::Flat && matches!(id, "names-257" | "parts-257");
                    if unsupported.contains(id) != excluded {
                        return Err("wrong combined flat support boundary".into());
                    }
                }
            }
            let metered = matches!(case, Case::Batch | Case::Combined);
            let retrieval = metered && policy == combined::ADAPTIVE;
            let policy_id = policy.id();
            let arm = match case {
                Case::Combined => LAYOUTS[index],
                Case::Batch if retrieval => "adaptive-adaptive",
                Case::Batch => "ordered-indexed",
                Case::PersonalWeb { .. } if index == 0 => "flat",
                Case::PersonalWeb { .. } => "adaptive-adaptive",
                _ => &policy_id,
            };
            let mut latency = [None; 2];
            let mut calls = [None; 2];
            for (schedule, field_name) in [
                ("serial", "profiles"),
                ("parallel", "parallel"),
                ("batch", "batch"),
            ] {
                if schedule != "serial" && !retrieval {
                    if layout
                        .as_object()
                        .is_some_and(|m| m.contains_key(field_name))
                    {
                        return Err("retrieval changed the pinned layout".into());
                    }
                    continue;
                }
                let label = format!("{}/{arm}/{schedule}", case.name());
                let run = single(slot, field(layout, field_name)?, links)?;
                let cold = questions.check_run(
                    run,
                    &unsupported,
                    schedule == "serial",
                    self.coverage.entry(label.clone()).or_default(),
                )?;
                if case == Case::Sizes {
                    if policy == fixed(MIB, FileSchema::V1) {
                        prefix[0] = p95(&cold, "first_64_kib", 5)?;
                        page[0] = p95(&cold, "page_4097", 1)?;
                    } else if policy == fixed(MIB / 4, FileSchema::V1) {
                        prefix[1] = p95(&cold, "first_64_kib", 5)?;
                    } else if policy == fixed(MIB, FileSchema::Inline16KiB) {
                        page[1] = p95(&cold, "page_4097", 1)?;
                    }
                }
                if metered || matches!(case, Case::PersonalWeb { .. }) {
                    for (i, row) in cold.iter().enumerate() {
                        let Some(row) = row else { continue };
                        let request = &questions.requests[i];
                        let checkpoint = text(request, "checkpoint")?;
                        let probe = match row.kind {
                            "listing_257" => "listing_257",
                            "complete_listing"
                                if text(request, "path")?.is_empty()
                                    && checkpoint == "names-257" =>
                            {
                                "listing_257"
                            }
                            "complete_listing"
                                if text(request, "path")?.is_empty()
                                    && checkpoint == "names-256" =>
                            {
                                "listing_256"
                            }
                            "lookup_miss"
                                if checkpoint == "names-256"
                                    && text(request, "path")? == combined::GAP =>
                            {
                                "gap"
                            }
                            "album_listing" if checkpoint == "album-257" => "album_257",
                            "sequential_read" | "random_range" | "first_64_kib"
                            | "sibling_seek" | "music_playback" | "blog_post" | "album_listing"
                            | "video_scattered" => row.kind,
                            _ => continue,
                        };
                        self.costs
                            .entry(format!("{label}/{probe}"))
                            .or_default()
                            .record(row, metered)?;
                    }
                }
                if case == Case::Batch && retrieval {
                    let row = cold[questions.listing()?]
                        .as_ref()
                        .ok_or("unsupported retrieval primary")?;
                    let time = field(row.observation, "latency_ns")?.as_u64();
                    let count = number(row.costs, "network_calls")?;
                    match schedule {
                        "serial" => latency[0] = time,
                        "parallel" => {
                            latency[1] = time;
                            calls[0] = Some(count);
                        }
                        _ => calls[1] = Some(count),
                    }
                    let seek = cold
                        .iter()
                        .flatten()
                        .find(|r| r.kind == "sibling_seek")
                        .ok_or("missing index seek")?;
                    if number(seek.costs, "file_metadata_requests")? < 2
                        || schedule == "parallel"
                            && number(seek.costs, "peak_requests_in_flight")? < 2
                        || schedule == "batch" && number(seek.costs, "batch_calls")? == 0
                    {
                        return Err("sibling seek did not exercise the file index".into());
                    }
                }
                if case == Case::Combined && schedule == "serial" {
                    if index == 0 {
                        self.layouts[index].record(slot.seed, &questions, control, &cold, &cold)?;
                        flat = Some(cold);
                    } else if let Some(base) = &flat {
                        self.layouts[index].record(slot.seed, &questions, control, base, &cold)?;
                    }
                }
            }
            if case == Case::Batch && retrieval {
                self.pairs.entry("parallel").or_default().push(latency);
                self.pairs.entry("batch").or_default().push(calls);
            }
        }
        if case == Case::Sizes {
            self.pairs.entry("chunk-target").or_default().push(prefix);
            self.pairs.entry("inline-cutoff").or_default().push(page);
        }
        Ok(())
    }
}

impl Costs {
    fn record(&mut self, row: &Cold<'_>, metered: bool) -> Result<(), Error> {
        self.times
            .extend(field(row.observation, "latency_ns")?.as_u64());
        for key in [
            "wire_bytes",
            "useful_bytes",
            "directory_requests",
            "file_metadata_requests",
            "data_requests",
        ] {
            self.add(key, number(row.costs, key)?)?;
        }
        if metered {
            for key in [
                "network_calls",
                "object_attempts",
                "logical_lookups",
                "dependency_waves",
                "sent_wire_bytes",
            ] {
                self.add(key, number(row.costs, key)?)?;
            }
            for key in [
                "peak_bytes_in_flight",
                "peak_objects_in_flight",
                "peak_requests_in_flight",
                "peak_working_bytes",
                "peak_cache_bytes",
            ] {
                let peak = self.peaks.entry(key).or_default();
                *peak = (*peak).max(number(row.costs, key)?);
            }
        } else {
            self.add("network_calls", number(row.costs, "object_requests")?)?;
        }
        Ok(())
    }
}

fn large_file(control: &Json) -> Result<bool, Error> {
    for state in list(control, "checkpoints")? {
        if text(state, "id")? != "parts-257" {
            continue;
        }
        for file in list(state, "files")? {
            if text(file, "path")? == combined::REEL {
                return Ok(number(file, "part_count")? == 257
                    && number(file, "length")? > MAX_FILE_BYTES
                    && text(file, "representation")? == "file-index");
            }
        }
    }
    Err("missing capacity file".into())
}

impl Limits {
    fn record(
        &mut self,
        seed: u64,
        questions: &Questions<'_>,
        control: &Json,
        flat: &[Option<Cold<'_>>],
        rows: &[Option<Cold<'_>>],
    ) -> Result<(), Error> {
        let names = rows[questions.listing()?].is_some();
        let mut large = false;
        for (i, (base, row)) in flat.iter().zip(rows).enumerate() {
            let Some(base) = base else {
                if row.as_ref().is_some_and(|r| r.kind == "large_tail") {
                    large = large_file(control)?;
                }
                continue;
            };
            let row = row.as_ref().ok_or("lost a supported flat request")?;
            if base.kind != row.kind {
                return Err("unmatched serial probe".into());
            }
            let a = list(base.observation, "directory_calls_by_depth")?;
            let b = list(row.observation, "directory_calls_by_depth")?;
            if a.is_empty() || a.len() != b.len() {
                return Err("unmatched serial directory depths".into());
            }
            let mut compare = |name, depth: Option<usize>, before: u64, after: u64| {
                let extra = after.saturating_sub(before);
                if self.worst.get(name).is_none_or(|(prior, _)| extra > *prior) {
                    self.worst.insert(
                        name,
                        (
                            extra,
                            object([
                                ("seed", Json::uint(seed)),
                                ("target_index", Json::uint(i as u64)),
                                ("operation", Json::string(row.kind)),
                                ("depth", Json::opt_uint(depth.map(|d| d as u64))),
                                ("flat_requests", Json::uint(before)),
                                ("requests", Json::uint(after)),
                            ]),
                        ),
                    );
                }
                extra
            };
            for (depth, (flat, actual)) in a.iter().zip(b).enumerate() {
                let extra = compare(
                    "directory",
                    Some(depth),
                    flat.as_u64().ok_or("invalid flat calls")?,
                    actual.as_u64().ok_or("invalid directory calls")?,
                );
                self.directory = self.directory.max(extra);
                self.directory_violations += u64::from(extra > DIRECTORY_LIMIT);
            }
            let extra = compare(
                "file",
                None,
                number(base.costs, "file_metadata_requests")?,
                number(row.costs, "file_metadata_requests")?,
            );
            self.file = self.file.max(extra);
            self.file_violations += u64::from(extra > FILE_LIMIT);
            self.matched += 1;
        }
        self.seeds += 1;
        self.capacity += usize::from(names && large);
        Ok(())
    }
}
