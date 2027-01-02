//! One arm in a fresh process on the reference machine. Keep the oracle,
//! counter snapshots, tool probes and consent outside the caller clock.

use std::time::{Duration, Instant};

use collective_fs::draft::directory::EntryKind;
use collective_mount::benchmark::{Answer, MatchedReader, Query};
use collective_mount::{Counters, Error, Status};
use collective_object::Cid;
use nix::sys::resource::{UsageWho, getrusage};
use nix::sys::time::TimeValLike;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::plan::{Plan, Source, Visit, budgets};
use super::{Result, digest};

struct Usage {
    cpu_us: i64,
    peak: u64,
}

fn usage() -> Result<Usage> {
    let u = getrusage(UsageWho::RUSAGE_SELF)?;
    Ok(Usage {
        cpu_us: u.user_time().num_microseconds() + u.system_time().num_microseconds(),
        peak: u64::try_from(u.max_rss())? * if cfg!(target_os = "macos") { 1 } else { 1024 },
    })
}

pub fn answer(value: Answer) -> Value {
    match value {
        Answer::Listing(names) => {
            let mut hash = Sha256::new();
            for (name, kind) in &names {
                hash.update((name.len() as u64).to_be_bytes());
                hash.update(name.as_bytes());
                hash.update(if *kind == EntryKind::Directory {
                    b"d"
                } else {
                    b"f"
                });
            }
            json!({"names": names.len(), "sha256": format!("{:x}", hash.finalize())})
        }
        Answer::File(n) => json!({"file_bytes": n}),
        Answer::Directory => json!("directory"),
        Answer::Bytes(bytes) => json!({"bytes": bytes.len(), "sha256": digest(&bytes)}),
    }
}

pub fn costs(before: Option<&Status>, after: &Status) -> Value {
    let a = before.map_or_else(Counters::default, |s| s.counters);
    let b = after.counters;
    let offset = before.map_or(0, |s| s.requested.len());
    json!({
        "requests": b.requests - a.requests, "lookups": b.lookups - a.lookups,
        "attributes": b.attributes - a.attributes, "listings": b.listings - a.listings,
        "opens": b.opens - a.opens, "reads": b.reads - a.reads,
        "mutations": b.mutations - a.mutations, "interrupts": b.interrupts - a.interrupts,
        "failures": b.failures - a.failures, "busy": b.busy - a.busy,
        "source_requests": b.source_requests - a.source_requests,
        "requested_cids": after.requested[offset..].iter().map(Cid::to_text).collect::<Vec<_>>(),
        "source_failures": b.source_failures - a.source_failures, "retries": b.retries - a.retries,
        "request_bytes": b.request_bytes - a.request_bytes, "reply_bytes": b.reply_bytes - a.reply_bytes,
        "prefetch_charged": b.prefetch_charged - a.prefetch_charged,
        "prefetch_requests_charged": b.prefetch_requests_charged - a.prefetch_requests_charged,
        "background_requests": b.background_requests - a.background_requests,
        "background_source_requests": b.background_source_requests - a.background_source_requests,
        "background_wire_bytes": b.background_wire_bytes - a.background_wire_bytes,
        "cache_hits": b.cache_hits - a.cache_hits, "evictions": b.evictions - a.evictions,
        "delivered_bytes": b.delivered_bytes - a.delivered_bytes, "cache_bytes": after.cache_bytes,
        "resident_cids": after.resident.iter().map(Cid::to_text).collect::<Vec<_>>(),
        "active": after.active, "handles": after.handles, "nodes": after.nodes,
        "peak_cache": b.peak_cache, "peak_active": b.peak_active, "peak_bookkeeping": b.peak_bookkeeping,
        "peak_window_requests": b.peak_window_requests,
        "peak_window_attempts": b.peak_window_attempts, "peak_window_wire": b.peak_window_wire,
        "peak_window_prefetch": b.peak_window_prefetch,
    })
}

pub struct Clock {
    pub start: Instant,
    pub first_byte: Option<Duration>,
    pub first_window: Option<Duration>,
    pub partial_bytes: usize,
}

pub trait Caller {
    fn check(&self) -> Result<()> {
        Ok(())
    }

    fn status(&self) -> Status;
    fn call(&mut self, path: &str, query: Query, clock: &mut Clock) -> Result<Answer, String>;
}

impl Caller for MatchedReader {
    fn status(&self) -> Status {
        self.status()
    }

    fn call(&mut self, path: &str, query: Query, clock: &mut Clock) -> Result<Answer, String> {
        self.query(path, query, || {
            clock.first_window = Some(clock.start.elapsed());
            clock.first_byte = clock.first_window;
        })
        .map_err(|e| match e {
            Error::Absent => "absent".into(),
            Error::Corrupt => "corrupt".into(),
            Error::Unavailable => "unavailable".into(),
            other => format!("reader:{other:?}"),
        })
    }
}

pub struct VisitResult {
    pub last: Status,
    pub row: Value,
}

pub fn measure(plan: &Plan, visit: &Visit, caller: &mut impl Caller) -> Result<VisitResult> {
    let mut previous = caller.status();
    let initial = costs(None, &previous);
    let mut steps = Vec::new();
    let mut failed = false;
    for step in &visit.steps {
        caller.check()?;
        let request = &plan.workload.requests[step.request_index];
        if request.checkpoint != plan.snapshots[visit.snapshot].id {
            return Err("trial checkpoint changed".into());
        }
        let query = request.query()?;
        let before = usage()?;
        let mut clock = Clock {
            start: Instant::now(),
            first_byte: None,
            first_window: None,
            partial_bytes: 0,
        };
        let result = caller.call(&request.path, query, &mut clock);
        let elapsed = clock.start.elapsed();
        let after = usage()?;
        let application = match &result {
            Ok(Answer::Bytes(bytes)) => {
                if !bytes.is_empty() {
                    clock.first_byte.get_or_insert(elapsed);
                    clock.first_window.get_or_insert(elapsed);
                }
                bytes.capacity()
            }
            Ok(Answer::Listing(rows)) => {
                rows.capacity() * size_of::<(String, EntryKind)>()
                    + rows.iter().map(|(name, _)| name.capacity()).sum::<usize>()
            }
            _ => 0,
        };
        let actual = result.map_or_else(Value::String, answer);
        let current = caller.status();
        let ledger = costs(Some(&previous), &current);
        failed = actual != request.expected(visit, step)
            || clock.partial_bytes != 0
            || (visit.offline || step.phase == "repeat") && ledger["source_requests"] != 0;
        steps.push(json!({
            "phase": step.phase, "request_index": step.request_index,
            "path": request.path, "actual": actual, "partial_bytes": clock.partial_bytes,
            "wall_ns": elapsed.as_nanos(),
            "first_byte_ns": clock.first_byte.map(|t| t.as_nanos()),
            "first_window_ns": clock.first_window.map(|t| t.as_nanos()),
            "cpu_us": after.cpu_us.checked_sub(before.cpu_us).filter(|n| *n >= 0).ok_or("CPU clock regressed")?,
            "process_peak_before_bytes": before.peak, "process_peak_rss_bytes": after.peak,
            "application_buffer_bytes": application, "costs": ledger,
        }));
        previous = current;
        if failed {
            break;
        }
    }
    Ok(VisitResult {
        row: json!({
            "root_cid": previous.joins[0].1.to_text(), "budgets": budgets(),
            "offline": visit.offline, "read_ahead": visit.read_ahead,
            "negotiated_read_ahead": previous.negotiated_read_ahead,
            "initial": initial, "steps": steps, "failed": failed,
        }),
        last: previous,
    })
}

impl VisitResult {
    pub fn finish(mut self, final_status: &Status, teardown: Duration) -> Result<Value> {
        self.row["tail"] = costs(Some(&self.last), final_status);
        self.row["teardown_ns"] = json!(teardown.as_nanos());
        self.row["cleaned"] =
            json!(!final_status.attached && final_status.active == 0 && final_status.handles == 0);
        self.row["process_peak_rss_bytes"] = json!(usage()?.peak);
        Ok(self.row)
    }
}

pub fn arm(plan: &Plan, index: usize, mount: bool) -> Result<Value> {
    let visit = plan.visits.get(index).ok_or("unknown visit")?;
    let Source {
        snapshot,
        setup,
        join,
        identity,
    } = plan.source(visit.snapshot)?;
    let mut row = if mount {
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            super::native::arm(plan, visit, snapshot)?
        }
        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            return Err("approved Ubuntu 24.04 x86-64 desktop required".into());
        }
    } else {
        let mut reader = MatchedReader::new(snapshot, visit.limits(), visit.injection()?)?;
        let measured = measure(plan, visit, &mut reader)?;
        let start = Instant::now();
        let status = reader.close()?;
        let mut row = measured.finish(&status, start.elapsed())?;
        row["attach_ns"] = Value::Null;
        row
    };
    row["source"] = identity;
    row["setup_ns"] = json!(setup.as_nanos());
    row["join_ns"] = json!(join.as_nanos());
    row["visit_index"] = json!(index);
    row["arm"] = json!(if mount { "mount" } else { "reader" });
    row["pid"] = json!(std::process::id());
    Ok(row)
}
