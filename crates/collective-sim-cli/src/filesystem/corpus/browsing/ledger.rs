//! Reconstruct the wire bill from the clean graph, never from a reported
//! amplification ratio. Only the dropped call and withheld replies cost
//! zero reply bytes; a corrupt reply costs its entire encoded length.

use std::collections::BTreeSet;

use collective_host::GetObjectRequest;
use collective_object::{Cid, ObjectRef};

use super::super::Op;
use super::score::{Decision, flag};
use super::{Error, Fault, Graph, Json, MIB, field, list, number, reads};

#[derive(Default)]
pub(super) struct Traffic {
    pub attempts: u64,
    pub wire: u64,
    pub extra_requests: u64,
    pub extra_wire: u64,
    pub parts: u64,
}

pub(super) struct Ledger<'a> {
    graph: &'a Graph,
    budgets: &'a Json,
    held: BTreeSet<Cid>,
    ahead: u64,
    offline: bool,
}

fn cids(row: &Json, key: &str) -> Result<Vec<Cid>, Error> {
    list(row, key)?
        .iter()
        .map(|v| Ok(Cid::from_text(v.as_str().ok_or("invalid trial CID")?)?))
        .collect()
}

impl<'a> Ledger<'a> {
    pub fn start(
        graph: &'a Graph,
        budgets: &'a Json,
        visit: &Json,
        row: &Json,
        mount: bool,
        decision: &mut Decision,
    ) -> Result<Self, Error> {
        let offline = flag(visit, "offline")?;
        let enabled = mount && flag(visit, "read_ahead")?;
        let setting = field(row, "negotiated_read_ahead")?;
        let ahead = if mount {
            setting
                .as_u64()
                .ok_or("missing kernel read-ahead negotiation")?
        } else {
            0
        };
        if !mount && !setting.is_null()
            || !enabled && ahead != 0
            || enabled && (!(4096..=MIB as u64).contains(&ahead) || !ahead.is_power_of_two())
        {
            decision.reject("unbounded or unmatched read-ahead");
        }
        let mut ledger = Self {
            graph,
            budgets,
            held: BTreeSet::new(),
            ahead,
            offline,
        };
        let initial = field(row, "initial")?;
        ledger.held = ledger.resident(initial)?;
        let root = graph.root.cid();
        let expected = if offline {
            BTreeSet::from([root.clone()])
        } else {
            BTreeSet::new()
        };
        if ledger.held != expected
            || number(initial, "evictions")? != u64::from(!offline)
            || number(initial, "peak_cache")? != graph.objects[root].len() as u64
            || number(initial, "lookups")? != 0
            || number(initial, "reads")? != 0
        {
            decision.pending("unproven initial cache or root eviction");
        }
        ledger.outside(initial, decision)?;
        Ok(ledger)
    }

    pub fn check_budgets(
        budgets: &Json,
        costs: &Json,
        decision: &mut Decision,
    ) -> Result<(), Error> {
        for (actual, cap) in [
            ("peak_cache", "cache_bytes"),
            ("peak_bookkeeping", "bookkeeping_bytes"),
            ("peak_active", "concurrency"),
            ("peak_window_wire", "wire_bytes_per_second"),
            ("peak_window_prefetch", "prefetch_bytes_per_second"),
            ("peak_window_requests", "requests_per_second"),
            ("peak_window_attempts", "source_requests_per_second"),
            ("handles", "handles"),
            ("nodes", "nodes"),
        ] {
            if number(costs, actual)? > number(budgets, cap)? {
                decision.reject(&format!("breached {cap}"));
            }
        }
        Ok(())
    }

    fn check_limits(
        &self,
        costs: &Json,
        probe: bool,
        decision: &mut Decision,
    ) -> Result<(), Error> {
        Self::check_budgets(self.budgets, costs, decision)?;
        if number(costs, "busy")? != 0 || number(costs, "mutations")? != 0 {
            decision.reject("unexpected mutation or budget exhaustion during paired reads");
        }
        if number(costs, "active")? != 0 || (!probe && number(costs, "background_requests")? != 0) {
            decision.pending("overlapping background work in a timed arm");
        }
        if number(costs, "background_requests")? > number(costs, "requests")?
            || number(costs, "background_source_requests")? > number(costs, "source_requests")?
            || number(costs, "background_wire_bytes")? as u128
                > number(costs, "request_bytes")? as u128 + number(costs, "reply_bytes")? as u128
        {
            return Err("background counts exceed totals".into());
        }
        Ok(())
    }

    fn resident(&self, costs: &Json) -> Result<BTreeSet<Cid>, Error> {
        let resident = cids(costs, "resident_cids")?;
        let held: BTreeSet<_> = resident.iter().cloned().collect();
        let mut bytes = 0;
        for cid in &held {
            bytes += self
                .graph
                .objects
                .get(cid)
                .ok_or("foreign cache object")?
                .len() as u64;
        }
        if held.len() != resident.len()
            || bytes != number(costs, "cache_bytes")?
            || bytes > number(costs, "peak_cache")?
        {
            return Err("inconsistent cache trace".into());
        }
        Ok(held)
    }

    pub fn outside(&self, costs: &Json, decision: &mut Decision) -> Result<(), Error> {
        self.check_limits(costs, false, decision)?;
        self.no_source(costs, decision)
    }

    pub fn page_probe(&self, costs: &Json, decision: &mut Decision) -> Result<(), Error> {
        self.check_limits(costs, true, decision)?;
        self.no_source(costs, decision)
    }

    fn no_source(&self, costs: &Json, decision: &mut Decision) -> Result<(), Error> {
        if number(costs, "source_requests")? != 0
            || number(costs, "request_bytes")? != 0
            || number(costs, "reply_bytes")? != 0
            || !list(costs, "requested_cids")?.is_empty()
        {
            decision.reject("unaccounted source work outside measured requests");
        }
        Ok(())
    }

    pub fn audit(
        &mut self,
        target: &reads::Target,
        phase: &str,
        costs: &Json,
        decision: &mut Decision,
    ) -> Result<Traffic, Error> {
        self.check_limits(costs, false, decision)?;
        let request = &target.request;
        let fault = request.fault.filter(|_| phase == "one_shot");
        let lookups = target.lookups().ok_or("scored unsupported target")?;
        let mut required: Vec<_> = lookups
            .iter()
            .filter(|cid| !self.held.contains(*cid))
            .cloned()
            .collect();
        let failed =
            matches!(fault, Some(Fault::Missing | Fault::Corrupt)) || phase == "offline_miss";
        if fault == Some(Fault::DropOnce) {
            required.push(target.fault_cid()?.clone());
        }
        if self.offline {
            required.clear();
        }
        let actual = cids(costs, "requested_cids")?;
        if (self.offline || phase == "repeat")
            && (!actual.is_empty() || number(costs, "source_requests")? != 0)
        {
            decision.reject("source fetch on repeat or offline");
        }
        if self.ahead == 0 && actual != required {
            decision.reject("changed source attempt order without read-ahead");
        }
        let mut data = BTreeSet::new();
        let mut allowed = BTreeSet::new();
        if matches!(request.op, Op::Read | Op::Range(..)) {
            let index = request.path.split('/').count();
            let file = self
                .graph
                .file(&ObjectRef::public(lookups[index].clone()))?;
            let range = match &request.op {
                Op::Range(r, _) => r.start as u64..r.end as u64,
                _ => 0..file.byte_len(),
            };
            let end = (range.end.next_multiple_of(4096)).saturating_add(self.ahead);
            let mut start = 0;
            for part in file.parts() {
                let cid = part.child.cid();
                data.insert(cid.clone());
                if start < end && start + part.length > range.start {
                    allowed.insert(cid.clone());
                }
                start += part.length;
            }
        }
        let mut verified = self.held.clone();
        let mut traffic = Traffic {
            attempts: actual.len() as u64,
            ..Traffic::default()
        };
        let (mut tx, mut rx, mut prefetch, mut charges) = (0, 0, 0, 0);
        let mut seen = BTreeSet::new();
        let mut distinct = BTreeSet::new();
        for cid in &actual {
            let first = seen.insert(cid);
            let injected = fault.is_some() && target.fault_cid()? == cid;
            let missing = injected
                && (fault == Some(Fault::Missing) || fault == Some(Fault::DropOnce) && first);
            let Some(raw) = self.graph.objects.get(cid) else {
                decision.reject("request outside authorized snapshot");
                continue;
            };
            let sent = GetObjectRequest::new(cid.clone()).encode().len() as u64;
            let reply = if missing { 0 } else { raw.len() as u64 };
            if number(costs, "peak_window_attempts")? == 0
                || number(costs, "peak_window_wire")? < sent + reply
            {
                decision.reject("attempt missing from rate or bandwidth budget");
            }
            tx += sent;
            rx += reply;
            if !(missing || injected && fault == Some(Fault::Corrupt)) {
                verified.insert(cid.clone());
            }
            if data.contains(cid) {
                distinct.insert(cid);
                if self.ahead != 0 {
                    if number(costs, "peak_window_prefetch")? < sent + reply {
                        decision.reject("read-ahead missing from prefetch budget");
                    }
                    prefetch += sent + reply;
                    charges += 1;
                }
            }
            if let Some(i) = required.iter().position(|c| c == cid) {
                required.remove(i);
            } else if self.ahead != 0 && allowed.contains(cid) && !failed {
                traffic.extra_requests += 1;
                traffic.extra_wire += sent + reply;
            } else {
                decision.reject("unplanned source fetch, retry or eager child");
            }
        }
        traffic.parts = distinct.len() as u64;
        traffic.wire = tx + rx;
        if !required.is_empty()
            || (phase == "repeat" && lookups.iter().any(|c| !self.held.contains(c)))
        {
            decision.reject("incomplete path proof or false retained read");
        }
        if self.ahead == 0 && target.kind().starts_with("video_") && traffic.parts > 2 {
            decision.reject("more than two parts per seek");
        }
        for (key, expected) in [
            ("source_requests", traffic.attempts),
            ("request_bytes", tx),
            ("reply_bytes", rx),
            ("source_failures", u64::from(fault.is_some())),
            ("retries", u64::from(fault == Some(Fault::DropOnce))),
            ("prefetch_charged", prefetch),
            ("prefetch_requests_charged", charges),
        ] {
            if number(costs, key)? != expected {
                decision.reject(&format!("incorrect {key}"));
            }
        }
        self.held = self.resident(costs)?;
        if !self.held.is_subset(&verified)
            || (!failed && phase != "one_shot" && self.held != verified)
        {
            decision.reject("unverified cache admission or incomplete warmup");
        }
        Ok(traffic)
    }
}
