//! Treat the handoff as observations, never as a verdict. A veto survives
//! missing hardware, a declined later attach, or an unfinished GUI task.

use std::collections::BTreeSet;

use super::super::Answer;
use super::ledger::Ledger;
use super::metrics::{self, Groups, Sample};
use super::{
    Case, Error, Fault, Json, PAIRS, Plan, TASKS, field, hash, list, number, object, text,
};

#[derive(Default)]
pub(super) struct Decision {
    pending: BTreeSet<String>,
    rejected: BTreeSet<String>,
}

impl Decision {
    pub fn pending(&mut self, cause: &str) {
        self.pending.insert(cause.into());
    }

    pub fn reject(&mut self, cause: &str) {
        self.rejected.insert(cause.into());
    }

    pub(super) fn verdict(&self) -> &'static str {
        if !self.rejected.is_empty() {
            "rejected"
        } else if !self.pending.is_empty() {
            "inconclusive"
        } else {
            "eligible"
        }
    }
}

pub(super) fn flag(row: &Json, name: &str) -> Result<bool, Error> {
    field(row, name)?
        .as_bool()
        .ok_or_else(|| format!("expected boolean {name}").into())
}

fn optional(row: &Json, name: &str) -> Result<Option<u64>, Error> {
    match field(row, name)? {
        Json::Null => Ok(None),
        _ => Ok(Some(number(row, name)?)),
    }
}

fn nonempty(row: &Json, key: &str) -> bool {
    text(row, key).is_ok_and(|s| !s.trim().is_empty() && s.len() <= 512)
}

fn machine(raw: &Json, decision: &mut Decision) -> Result<(), Error> {
    let machine = field(raw, "machine")?;
    if machine.is_null() {
        decision.pending("approved disposable Ubuntu/FUSE machine not verified");
        return Ok(());
    }
    if !text(machine, "os_release")?.starts_with("Ubuntu 24.04")
        || !text(machine, "kernel")?.starts_with("6.8.")
        || !nonempty(machine, "cpu")
        || number(machine, "memory_kib")? == 0
        || text(machine, "fuser")? != "0.23.0"
    {
        decision.pending("not the ADR 0042 reference platform");
    }
    let versions = field(machine, "versions")?;
    match text(machine, "all_arms_no_network_or_listeners").ok() {
        Some("passed") => {}
        Some("failed") => decision.reject("unexpected live traffic or listener"),
        _ => decision.pending("live traffic and listener observation incomplete"),
    }
    for tool in [
        "fusermount3",
        "findmnt",
        "ls",
        "stat",
        "cat",
        "dd",
        "python3",
        "fincore",
        "nautilus",
        "gnome-text-editor",
    ] {
        if !nonempty(versions, tool) {
            decision.pending(&format!("{tool} version pending"));
        }
    }
    Ok(())
}

fn receipt(
    row: &Json,
    destinations: &mut BTreeSet<String>,
    decision: &mut Decision,
) -> Result<(), Error> {
    let path = text(row, "destination")?;
    let uid = number(row, "uid")?;
    let prefix = format!("/run/user/{uid}/collective-trial-");
    if number(row, "mount_id")? == 0
        || uid == 0
        || !path.strip_prefix(&prefix).is_some_and(|suffix| {
            suffix.len() == 32 && suffix.bytes().all(|b| b.is_ascii_hexdigit())
        })
        || !destinations.insert(path.to_string())
    {
        return Err("not a fresh mount receipt".into());
    }
    if !flag(row, "cleaned")? {
        decision.reject("unverified teardown or residual mount");
    }
    Ok(())
}

fn operator(
    trial: &Json,
    report: &Json,
    destinations: &mut BTreeSet<String>,
    decision: &mut Decision,
) -> Result<(), Error> {
    if report.is_null() {
        decision.pending("native tools, GNOME and safety checks pending human verification");
        return Ok(());
    }
    receipt(report, destinations, decision)?;
    Ledger::check_budgets(
        field(field(trial, "policy")?, "budgets")?,
        field(report, "totals")?,
        decision,
    )?;
    if flag(report, "failed")? {
        decision.reject("operator task failure");
    }
    for (alias, id) in [
        ("web", "blog"),
        ("photos", "album"),
        ("replacement", "correction"),
    ] {
        let snapshot = list(trial, "snapshots")?
            .iter()
            .find(|s| text(s, "id").ok() == Some(id))
            .ok_or("missing operator snapshot")?;
        if field(report, alias)? != field(snapshot, "root_cid")? {
            decision.reject("operator task used the wrong root");
        }
    }
    let tasks = list(report, "tasks")?;
    if tasks.len() > TASKS.len() {
        return Err("extra operator task".into());
    }
    for (i, name) in TASKS.iter().enumerate() {
        let Some(task) = tasks.get(i) else {
            decision.pending(name);
            continue;
        };
        if text(task, "task")? != *name || !nonempty(task, "command") {
            return Err("unmatched operator task".into());
        }
        match text(task, "outcome")? {
            "passed" => {}
            "failed" => {
                decision.reject(name);
                continue;
            }
            "pending" => {
                decision.pending(name);
                continue;
            }
            _ => return Err("unknown operator outcome".into()),
        }
        let costs = field(task, "costs")?;
        if number(costs, "background_requests")? > number(costs, "requests")? {
            return Err("invalid operator counters".into());
        }
        if matches!(*name, "gnome_files" | "gnome_text_editor") {
            if number(costs, "background_requests")? == 0
                || number(task, "application_peak_rss_kib")? == 0
            {
                decision.pending("no external application observations");
            }
            let probes = field(task, "probes")?;
            for kind in ["metadata", "thumbnails", "index", "attempted_writes"] {
                number(probes, kind)?;
            }
        }
        if *name == "interruption"
            && (number(costs, "interrupts")? == 0
                || number(costs, "delivered_bytes")? != 0
                || number(costs, "active")? != 0)
        {
            decision.reject("interruption did not cancel and drain the stalled read");
        }
        if *name == "alias_root_leave"
            && (number(task, "entry_invalidations")? < 3
                || number(task, "inode_invalidations")? < 3)
        {
            decision.reject("incomplete cache invalidation");
        }
    }
    Ok(())
}

fn validate_build(
    raw: &Json,
    plan: &Plan,
    native: bool,
    decision: &mut Decision,
) -> Result<(), Error> {
    let build = field(raw, "build")?;
    let generator = field(&plan.document, "generator")?;
    let digest = text(build, "executable_sha256")?;
    if digest.len() != 64
        || !digest.bytes().all(|b| b.is_ascii_hexdigit())
        || !nonempty(build, "rustc")
    {
        return Err("missing trial build identity".into());
    }
    for key in ["cargo_lock_sha256", "toolchain_sha256", "os", "arch"] {
        if field(build, key)? != field(generator, key)? {
            return Err("different build or machine in handoff".into());
        }
    }
    let mode = if native {
        "--run-approved-benchmark"
    } else {
        "--check-reader"
    };
    if text(build, "command")? != format!("mount-trial {mode} PLAN OUTPUT") {
        return Err("unexpected trial invocation".into());
    }
    if native
        && (text(build, "os")? != "linux"
            || text(build, "arch")? != "x86_64"
            || flag(build, "debug_assertions")?
            || flag(generator, "debug_assertions")?
            || text(&plan.document, "revision")?.ends_with("-dirty")
            || !text(build, "rustc")?.starts_with("rustc 1.100.0 "))
    {
        decision.pending("clean, locked reference build required");
    }
    Ok(())
}

fn check_arm(
    plan: &Plan,
    row: &Json,
    slot: usize,
    pair: u64,
    mount: bool,
    groups: &mut Groups,
    decision: &mut Decision,
) -> Result<(), Error> {
    let trial = field(&plan.document, "trial")?;
    let visit = &list(trial, "visits")?[slot];
    let target = &plan.targets[number(visit, "target_index")? as usize];
    let snapshot = target.request.target;
    let recipe = &list(trial, "snapshots")?[snapshot];
    let budgets = field(field(trial, "policy")?, "budgets")?;
    if number(row, "pair")? != pair
        || number(row, "visit_index")? != slot as u64
        || text(row, "arm")? != if mount { "mount" } else { "reader" }
        || field(row, "offline")? != field(visit, "offline")?
        || field(row, "read_ahead")? != field(visit, "read_ahead")?
        || field(row, "budgets")? != budgets
        || number(row, "pid")? == 0
    {
        return Err("changed order, arm, cache mode or budgets".into());
    }
    for key in ["id", "root_cid", "reachable_sha256", "source_bytes"] {
        if field(field(row, "source")?, key)? != field(recipe, key)? {
            return Err("trial source differs from the checked graph".into());
        }
    }
    if field(row, "root_cid")? != field(recipe, "root_cid")? {
        decision.reject("mixed snapshot binding");
    }
    if !flag(row, "cleaned")? || flag(row, "failed")? {
        decision.reject(&format!("failed arm or cleanup: visit {slot} pair {pair}"));
    }
    let graph = plan.graphs[snapshot]
        .as_ref()
        .ok_or("unsupported checkpoint measured")?;
    let mut ledger = Ledger::start(graph, budgets, visit, row, mount, decision)?;
    let steps = list(visit, "steps")?;
    let observed = list(row, "steps")?;
    if observed.len() != steps.len() {
        decision.pending("blocked or incomplete warmup");
        if observed.len() > steps.len() {
            return Err("unexpected extra step".into());
        }
    }
    let attach = optional(row, "attach_ns")?;
    if mount != attach.is_some()
        || attach == Some(0)
        || number(row, "setup_ns")? == 0
        || number(row, "join_ns")? == 0
        || number(row, "teardown_ns")? == 0
    {
        decision.pending("missing or incomparable setup, join, attach or teardown");
    }
    let mut warmup_failed = false;
    for (i, (step, actual)) in steps.iter().zip(observed).enumerate() {
        let phase = text(step, "phase")?;
        let index = number(step, "request_index")? as usize;
        let query = &plan.targets[index];
        let request = &query.request;
        if text(actual, "phase")? != phase
            || number(actual, "request_index")? != index as u64
            || text(actual, "path")? != request.path
        {
            return Err("changed operation, path or cache phase".into());
        }
        let fault = request.fault.filter(|_| phase == "one_shot");
        let error = match fault {
            Some(Fault::Missing) => Some("unavailable"),
            Some(Fault::Corrupt) => Some("corrupt"),
            _ if phase == "offline_miss" => Some("unavailable"),
            _ => None,
        };
        let oracle = error.map_or_else(|| request.expected.json(), Json::string);
        let correct = field(actual, "actual")? == &oracle && number(actual, "partial_bytes")? == 0;
        if !correct {
            decision.reject(&format!(
                "wrong answer or error: request {index}/{phase} pair {pair}"
            ));
        }
        let costs = field(actual, "costs")?;
        let traffic = ledger.audit(query, phase, costs, decision)?;
        let complete = correct && error.is_none();
        let useful = match &request.expected {
            Answer::Bytes(bytes) if complete => bytes.len() as u64,
            _ => 0,
        };
        let wall = number(actual, "wall_ns")?;
        let first = optional(actual, "first_byte_ns")?;
        let window = optional(actual, "first_window_ns")?;
        if wall == 0
            || (useful > 0
                && !matches!((first, window), (Some(a), Some(b)) if a > 0 && a <= b && b <= wall))
        {
            decision.pending("missing caller or verified-byte timing");
        }
        if error.is_some()
            && (first.is_some() || window.is_some() || number(costs, "delivered_bytes")? != 0)
        {
            decision.reject("failed request released bytes");
        }
        let peak = number(row, "process_peak_rss_bytes")?;
        let after = number(actual, "process_peak_rss_bytes")?;
        if after == 0 || peak < after || after < number(actual, "process_peak_before_bytes")? {
            return Err("invalid peak RSS".into());
        }
        let kernel = if mount && useful > 0 {
            optional(row, "kernel_resident_bytes")?
        } else {
            None
        };
        if mount && useful > 0 && kernel.is_none() {
            decision.pending("kernel page-cache observation missing");
        }
        if warmup_failed {
            decision.reject("warm label after failed prerequisite");
            continue;
        }
        warmup_failed = !correct;
        let sample = Sample {
            pair,
            wall,
            first: first.filter(|_| useful > 0),
            window: window.filter(|_| useful > 0),
            useful,
            complete,
            traffic,
            peak,
            kernel,
            cpu: number(actual, "cpu_us")?,
            application: number(actual, "application_buffer_bytes")?,
            callbacks: number(costs, "requests")?,
            background: number(costs, "background_requests")?,
            lookups: (number(costs, "cache_hits")? + number(costs, "source_requests")?)
                .checked_sub(number(costs, "retries")?)
                .ok_or("more retries than lookups")?,
            reads: number(costs, "reads")?,
            background_wire: number(costs, "background_wire_bytes")?,
            failures: number(costs, "source_failures")?,
            setup: number(row, "setup_ns")?,
            join: number(row, "join_ns")?,
            attach,
            teardown: number(row, "teardown_ns")?,
        };
        let group = groups.entry((slot, i)).or_default();
        if mount {
            group.mount.push(sample);
        } else {
            group.reader.push(sample);
        }
    }
    if let Some(probe) = row.as_object().and_then(|r| r.get("page_cache_probe")) {
        ledger.page_probe(probe, decision)?;
    } else if mount
        && observed
            .iter()
            .any(|s| field(s, "actual").is_ok_and(|a| field(a, "bytes").is_ok()))
    {
        decision.pending("missing page-cache probe");
    }
    let tail = field(row, "tail")?;
    ledger.outside(tail, decision)?;
    if number(tail, "nodes")? != 0
        || number(tail, "handles")? != 0
        || number(tail, "active")? != 0
        || number(tail, "cache_bytes")? != 0
    {
        decision.reject("view or cache survived teardown");
    }
    Ok(())
}

fn audit(plan: &Plan, raw: &Json, decision: &mut Decision) -> Result<Groups, Error> {
    if number(raw, "schema_version")? != 1
        || text(raw, "kind")? != "mount_benchmark_raw"
        || field(raw, "plan")? != &plan.document
    {
        return Err("stale or different trial schema, fixture, schedule, policy or build".into());
    }
    let native = match text(raw, "mode")? {
        "native" => true,
        "reader_check" => false,
        _ => return Err("unknown trial mode".into()),
    };
    let trial = field(&plan.document, "trial")?;
    let mut destinations = BTreeSet::new();
    if flag(raw, "veto")? {
        decision.reject("native safety or cleanup failure");
    }
    if !field(raw, "stop")?.is_null() {
        decision.pending("trial stopped early");
    }
    validate_build(raw, plan, native, decision)?;
    machine(raw, decision)?;
    operator(trial, field(raw, "operator")?, &mut destinations, decision)?;
    if !native {
        decision.pending("driver-free control is not native evidence");
    }
    let visits = list(trial, "visits")?.len();
    let rows = list(raw, "arms")?;
    let count = if native { visits * 2 * PAIRS } else { visits };
    if rows.len() > count {
        return Err("extra trial arms".into());
    }
    if rows.len() < count {
        decision.pending("incomplete ordered trial arms");
    }
    let mut groups = Groups::new();
    for (i, row) in rows.iter().enumerate() {
        let position = if native { i / 2 } else { i };
        let pair = position / visits;
        let mount = native && (pair + i) % 2 != 0;
        if mount {
            receipt(row, &mut destinations, decision)?;
        }
        check_arm(
            plan,
            row,
            position % visits,
            pair as u64,
            mount,
            &mut groups,
            decision,
        )?;
    }
    Ok(groups)
}

pub(super) fn evaluate(plan: &Plan, raw: Option<&Json>) -> Result<Json, Error> {
    let mut decision = Decision::default();
    if plan.case == (Case::PersonalWeb { tiny: true }) {
        decision.pending("personal-web-tiny is a check, not the decision workload");
    }
    let mut rows = Vec::new();
    let mut invalid = Json::Null;
    if let Some(raw) = raw {
        match audit(plan, raw, &mut decision) {
            Ok(groups) => rows = metrics::summarize(plan, &groups, &mut decision)?,
            Err(error) => {
                decision.pending("incomparable evidence; no scores");
                invalid = Json::string(error.to_string());
            }
        }
    } else {
        decision.pending("native Ubuntu/FUSE and GNOME evidence pending human verification");
    }
    let trial = field(&plan.document, "trial")?;
    let unsupported = list(trial, "snapshots")?
        .iter()
        .filter(|s| text(s, "status").ok() == Some("unsupported"))
        .cloned()
        .collect();
    let strings = |s: BTreeSet<String>| Json::Array(s.into_iter().map(Json::string).collect());
    let observed = |key: &str| {
        raw.and_then(Json::as_object)
            .and_then(|r| r.get(key))
            .cloned()
            .unwrap_or(Json::Null)
    };
    Ok(object([
        ("schema_version", Json::uint(1)),
        ("kind", Json::string("mount_benchmark_advisory")),
        ("verdict", Json::string(decision.verdict())),
        ("validation_error", invalid),
        ("rejections", strings(decision.rejected)),
        ("pending_human_verification", strings(decision.pending)),
        ("case", Json::string(plan.case.name())),
        (
            "trial_sha256",
            field(&plan.document, "trial_sha256")?.clone(),
        ),
        ("fixture_sha256", field(trial, "fixture_sha256")?.clone()),
        ("policy_sha256", field(trial, "policy_sha256")?.clone()),
        ("policy", field(trial, "policy")?.clone()),
        ("revision", field(&plan.document, "revision")?.clone()),
        ("generator", field(&plan.document, "generator")?.clone()),
        (
            "raw_sha256",
            raw.map(hash).transpose()?.map_or(Json::Null, Json::string),
        ),
        ("mode", observed("mode")),
        ("build", observed("build")),
        ("machine", observed("machine")),
        ("operator", observed("operator")),
        ("stop", observed("stop")),
        (
            "conditions",
            Json::string(
                "fresh reader and mount caches; host buffering possible, not cold disk; modeled wire only, no simulation times",
            ),
        ),
        ("unsupported", Json::Array(unsupported)),
        ("observations", Json::Array(rows)),
    ]))
}
