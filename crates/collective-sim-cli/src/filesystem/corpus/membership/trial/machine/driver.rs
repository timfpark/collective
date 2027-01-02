//! Replay SCM-2 against a live owner. A pending operation retains both ends:
//! the original calling client and the last, unanswered HTTP request.

pub(super) mod navigation;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::sync::Arc;
use std::time::Instant;

use collective_fs::draft::file::MAX_FILE_BYTES;
use collective_fs::draft::link::PublicLink;
use collective_object::Cid;
use sha2::Digest;

use super::process::{Account, Exchange};
use super::resources::{drained, number, reader};
use super::run::Sample;
use super::wire::{self, Reply, Sources};
use super::{
    Archive, Arm, Case, Error, Json, Limits, Member, Mode, PAGE, Phase, Step, check, elapsed,
    object, operations, workload,
};

struct Held {
    client: Exchange,
    reply: Reply,
    raw: Arc<[u8]>,
}

pub(super) struct Driver<'a> {
    pub case: Case<'a>,
    pub account: Account,
    pub sample: &'a mut Sample,
    pub peers: Sources,
    pub joined: u32,
    phase: &'static str,
    held: BTreeMap<String, Held>,
    late: Option<(Reply, Arc<[u8]>)>,
    resident: BTreeSet<Cid>,
    seen: BTreeSet<Cid>,
}

fn member(step: &Step) -> Result<&Member, Error> {
    step.binding
        .as_ref()
        .ok_or_else(|| format!("missing {} binding", step.action).into())
}

pub(super) fn check_output(step: &Step, body: &str, bytes: &[u8]) -> Result<(), Error> {
    if step.outcome != "verified" {
        return check(
            body == step.outcome && bytes.is_empty(),
            "wrong failure or partial output",
        );
    }
    let expected = format!("verified {} {}", member(step)?.root, bytes.len());
    let actual = if step.output.as_object().is_some() {
        workload::content(bytes)
    } else {
        Json::string(std::str::from_utf8(bytes)?)
    };
    check(
        body == expected && actual == step.output,
        "wrong root, bytes or receipt",
    )
}

impl<'a> Driver<'a> {
    pub fn new(
        case: Case<'a>,
        limits: Limits,
        sample: &'a mut Sample,
        primary: bool,
    ) -> Result<Self, Error> {
        let peers = Sources::new()?;
        let start = Instant::now();
        let account = Account::start(&case, limits)?;
        if primary {
            sample.time("startup", elapsed(start))?;
            sample.capture("bare", &account, case.args)?;
        }
        let init = Instant::now();
        check(
            account.reader.request("init")? == "ready",
            "owner initialization",
        )?;
        if primary {
            sample.time("initialization", elapsed(init))?;
        }
        drained(&account.reader.stats()?, 0)?;
        account.status(0)?;
        if primary {
            sample.capture("empty", &account, case.args)?;
        }
        Ok(Self {
            case,
            account,
            sample,
            peers,
            joined: 0,
            phase: if primary { "population" } else { "restart" },
            held: BTreeMap::new(),
            late: None,
            resident: BTreeSet::new(),
            seen: BTreeSet::new(),
        })
    }

    pub fn audit(&self) -> Result<(), Error> {
        check(
            self.held.is_empty() && self.late.is_none(),
            "pending work after phase",
        )?;
        self.peers.quiet()?;
        drained(&self.account.reader.stats()?, self.joined)?;
        self.account.status(self.joined)?;
        Ok(())
    }

    pub fn cold(&mut self) -> Result<(), Error> {
        let mut batch = Vec::new();
        while let Some(id) = self.resident.pop_last() {
            batch.push(id.to_text());
            if batch.len() == 128 || self.resident.is_empty() {
                let answer = self
                    .account
                    .reader
                    .request(&format!("evict {}", batch.join(" ")))?;
                check(answer == "evicted", "cold eviction failed")?;
                self.sample.cold_evictions += batch.len() as u64;
                batch.clear();
            }
        }
        let stats = self.account.reader.stats()?;
        for key in ["raw_bytes", "objects", "claims"] {
            check(number(reader(&stats)?, key)? == 0, "cold cache not empty")?;
        }
        self.audit()
    }

    pub fn forget(&mut self, id: &Cid) {
        self.resident.remove(id);
    }

    fn join_input(&self, step: &Step) -> Result<String, Error> {
        let m = member(step)?;
        let (id, route) = match step.action {
            "repeat_root_via_music" => (&m.root, "music"),
            "join_file_as_root" => (&m.page, m.source),
            _ => (&m.root, m.source),
        };
        let link = PublicLink::new(id.clone(), &step.target, self.peers.address(route)?)
            .map_err(|_| "invalid public membership link")?;
        let encoded = link.to_string();
        let parsed: PublicLink = encoded.parse().map_err(|_| "caller rejected public link")?;
        check(
            parsed.root() == id && parsed.peer() == link.peer(),
            "changed trial route",
        )?;
        let command = if self.case.mode == Mode::Host {
            "join"
        } else {
            "prompt_join"
        };
        Ok(format!("{command} {encoded}"))
    }

    fn record(&mut self, step: &Step) {
        let key = format!("{}:{}:{}", self.phase, step.action, step.outcome);
        self.sample.trace.update(key.as_bytes());
        self.sample.trace.update(step.target.as_bytes());
        if let Some(m) = &step.binding {
            self.sample.trace.update(m.root.as_canonical_bytes());
        }
        for cid in &step.requests {
            self.sample.trace.update(cid.as_canonical_bytes());
        }
        *self.sample.outcomes.entry(key).or_default() += 1;
    }

    fn finish_join(&mut self, mut client: Exchange, step: &Step) -> Result<u64, Error> {
        let m = member(step)?;
        let expected = format!(
            "{} {} {}",
            if step.outcome == "already_joined" {
                "already_joined"
            } else {
                "joined"
            },
            m.alias,
            m.root
        );
        let mut body = client.frame()?;
        let staged = body.starts_with("ready ");
        if staged {
            check(
                self.case.mode == Mode::Host
                    && body.strip_prefix("ready ") == Some(expected.as_str()),
                "bad proposed binding",
            )?;
            client.send("commit")?;
            body = client.frame()?;
        }
        client.end()?;
        if matches!(step.outcome, "joined" | "already_joined") {
            check(
                body == expected && staged == (self.case.mode == Mode::Host),
                "bad committed binding",
            )?;
        } else {
            check(body == step.outcome, "incorrect admission failure")?;
        }
        let ns = elapsed(client.start);
        if step.outcome == "joined" {
            self.joined += 1;
            if !self.case.stress() {
                self.resident.insert(m.root.clone());
                self.seen.insert(m.root.clone());
            }
        }
        Ok(ns)
    }

    /// Only a verified and acknowledged root advances the measured prefix.
    pub fn admit(&mut self, m: &Member, primary: bool) -> Result<Option<u64>, Error> {
        let step = operations::join(m);
        let start = Instant::now();
        let mut client = self.account.reader.begin(&self.join_input(&step)?)?;
        client.start = start;
        let flow = self
            .sample
            .traffic
            .entry(if primary {
                "population"
            } else {
                "auxiliary_setup"
            })
            .or_default();
        let Some(reply) = self.peers.accept(m.source, &m.root, &client, flow)? else {
            check(
                self.case.stress() && client.finish()? == "catalog_full",
                "unverified or refused root",
            )?;
            self.peers.quiet()?;
            self.audit()?;
            return Ok(None);
        };
        reply.supply(Some(&m.inline[&m.root]), flow)?;
        let ns = self.finish_join(client, &step)?;
        self.peers.quiet()?;
        self.record(&step);
        Ok(Some(ns))
    }

    fn finish_read(&mut self, mut client: Exchange, step: &Step) -> Result<u64, Error> {
        let body = client.frame()?;
        let mut bytes = Vec::new();
        if let Some(verified) = body.strip_prefix("verified ") {
            let (_, length) = verified.split_once(' ').ok_or("incomplete file receipt")?;
            let n = length.parse::<u64>()?;
            let expected_len = match step.output.as_str() {
                Some(text) => text.len() as u64,
                None => number(&step.output, "bytes")?,
            };
            check(
                step.outcome == "verified" && n == expected_len && n <= MAX_FILE_BYTES,
                "unauthorized or oversized output",
            )?;
            (&mut client.stream).take(n).read_to_end(&mut bytes)?;
            check(bytes.len() as u64 == n, "truncated verified output")?;
        }
        client.end()?;
        check_output(step, &body, &bytes)?;
        let ns = elapsed(client.start);
        self.progress(step, ns);
        Ok(ns)
    }

    fn progress(&mut self, step: &Step, ns: u64) {
        let checkpoint = match (self.phase, step.requests.len()) {
            ("first_read", 2) => Json::string("cold"),
            ("first_read", 0) => Json::string("warm"),
            _ => Json::Null,
        };
        self.sample.progress.push(object([
            ("phase", Json::string(self.phase)),
            ("cache_checkpoint", checkpoint),
            (
                "reader",
                step.binding
                    .as_ref()
                    .map_or(Json::Null, |m| Json::string(&m.alias)),
            ),
            ("action", Json::string(step.action)),
            ("outcome", Json::string(step.outcome)),
            ("elapsed_ns", Json::uint(ns)),
            (
                "verified_ns",
                Json::opt_uint((step.outcome == "verified").then_some(ns)),
            ),
            ("requests", Json::uint(step.requests.len() as u64)),
        ]));
    }

    fn dispatch(&mut self, step: &Step) -> Result<u64, Error> {
        let joining = matches!(
            step.action,
            "join" | "delay_join" | "repeat_root_via_music" | "join_file_as_root"
        );
        let input = if joining {
            self.join_input(step)?
        } else {
            let verb = if step.action == "list_directory" {
                "ls"
            } else {
                "open"
            };
            format!("{verb} {}", step.target)
        };
        let client = self.account.reader.begin(&input)?;
        let flow = self
            .sample
            .traffic
            .entry(if joining { "admissions" } else { "reads" })
            .or_default();
        for (index, id) in step.requests.iter().enumerate() {
            let m = member(step)?;
            let raw = m
                .inline
                .get(id)
                .or_else(|| self.case.work.shared.get(id))
                .ok_or("missing fixture bytes")?;
            let reply = self
                .peers
                .accept(m.source, id, &client, flow)?
                .ok_or("missing expected GetObject")?;
            if !joining && self.seen.contains(id) {
                self.sample.refetches += 1;
            }
            let last = index + 1 == step.requests.len();
            if last && matches!(step.action, "delay_open" | "delay_join") {
                let ns = elapsed(client.start);
                let held = Held {
                    client,
                    reply,
                    raw: raw.clone(),
                };
                check(
                    self.held.insert(m.alias.clone(), held).is_none(),
                    "duplicate delayed client",
                )?;
                self.sample.peak_waiting = self.sample.peak_waiting.max(self.held.len());
                self.progress(step, ns);
                return Ok(ns);
            }
            if self.peers.lost == Some(m.source) {
                reply.supply(None, flow)?;
            } else if last && step.action == "corrupt_last_reply" {
                let mut corrupt = raw.to_vec();
                corrupt[0] ^= 1;
                reply.supply(Some(&corrupt), flow)?;
            } else {
                reply.supply(Some(raw), flow)?;
                if !joining {
                    self.seen.insert(id.clone());
                    self.resident.insert(id.clone());
                }
            }
        }
        if joining {
            self.finish_join(client, step)
        } else {
            self.finish_read(client, step)
        }
    }

    fn release(&mut self, step: &Step) -> Result<(), Error> {
        let m = member(step)?;
        if step.action == "release_late_reply" {
            let (reply, raw) = self.late.take().ok_or("missing cancelled reply")?;
            reply.late(&raw, self.sample.traffic.entry("late").or_default())?;
            self.lookup(
                "alias",
                &m.alias,
                Some(&self.case.work.population.make(Archive::Revision)?.root),
                None,
            )?;
            return Ok(());
        }
        let Held {
            client,
            mut reply,
            raw,
        } = self.held.remove(&m.alias).ok_or("no stalled operation")?;
        let joining = step.action == "release_join";
        let flow = self
            .sample
            .traffic
            .entry(if joining { "admissions" } else { "reads" })
            .or_default();
        if step.action == "cancel_open" {
            let start = Instant::now();
            drop(client);
            reply.cancelled(flow)?;
            self.progress(step, elapsed(start));
        } else {
            reply.supply(Some(&raw), flow)?;
            if joining {
                self.finish_join(client, step)?;
            } else {
                self.seen.insert(m.page.clone());
                self.resident.insert(m.page.clone());
                self.finish_read(client, step)?;
            }
        }
        Ok(())
    }

    pub fn leave(&mut self, alias: &str) -> Result<u64, Error> {
        let client = self.account.reader.begin(&format!("leave {alias}"))?;
        let start = client.start;
        check(client.finish()? == "left", "leave failed")?;
        self.joined = self.joined.checked_sub(1).ok_or("extra leave")?;
        if let Some(Held {
            client,
            mut reply,
            raw,
        }) = self.held.remove(alias)
        {
            check(
                client.finish()? == "cancelled",
                "stale delivery after leave",
            )?;
            reply.cancelled(self.sample.traffic.entry("reads").or_default())?;
            check(
                self.late.replace((reply, raw)).is_none(),
                "overlapping late results",
            )?;
        }
        Ok(elapsed(start))
    }

    fn probe_share(&mut self, cid: &Cid, allowed: bool) -> Result<(), Error> {
        wire::share(
            self.account.offer.peer(),
            cid,
            allowed.then_some(&self.case.work.notices),
            self.sample.traffic.entry("independent_share").or_default(),
        )
    }

    pub fn stall(&mut self, town: &Member, cold: bool) -> Result<(), Error> {
        self.phase = if cold { "stalled_leave" } else { "active_stop" };
        let mut calls = Vec::new();
        if cold {
            self.cold()?;
            calls.push(town.root.clone());
        }
        calls.push(town.page.clone());
        let step =
            operations::step("delay_open", &format!("town/{PAGE}"), "pending").at(town, &calls);
        self.dispatch(&step)?;
        self.record(&step);
        check(
            number(reader(&self.account.reader.stats()?)?, "reads")? == 1,
            "read not stalled",
        )
    }

    pub fn stop_active(&mut self) -> Result<(), Error> {
        let start = Instant::now();
        self.account.stop()?;
        let mut held = self.held.remove("town").ok_or("no active stop request")?;
        held.client.end()?;
        held.reply
            .cancelled(self.sample.traffic.entry("reads").or_default())?;
        self.peers.quiet()?;
        self.sample.time("shutdown_active", elapsed(start))
    }

    pub fn churn(&mut self, town: &Member) -> Result<(), Error> {
        self.stall(town, true)?;
        self.stalled_control(town)?;
        let ns = self.leave(&town.alias)?;
        self.sample.time("leave_stalled", ns)?;
        self.admit(town, false)?.ok_or("failed to restore town")?;
        let (reply, raw) = self.late.take().ok_or("missing cancelled read")?;
        reply.late(&raw, self.sample.traffic.entry("late").or_default())?;
        let step = operations::page(town, std::slice::from_ref(&town.page));
        self.dispatch(&step)?;
        self.record(&step);
        self.audit()?;
        self.probe_share(&town.root, false)?;
        self.probe_share(&self.case.work.notices.root, true)?;
        self.probe_share(&self.case.work.notices.page, true)
    }

    pub fn phase(&mut self, phase: &Phase) -> Result<(), Error> {
        self.phase = phase.name;
        for step in &phase.steps {
            if self.case.arm == Arm::Eight
                && step.action == "list_aliases"
                && !step.target.is_empty()
            {
                self.sample
                    .unsupported
                    .insert("prefix", "no_control_prefix_listing");
                continue;
            }
            self.action(step)
                .map_err(|e| format!("{} / {}: {e}", phase.name, step.action))?;
            self.peers.quiet()?;
            self.record(step);
        }
        self.audit()
    }

    fn action(&mut self, step: &Step) -> Result<(), Error> {
        let target = &step.target;
        match step.action {
            "join"
            | "repeat_root_via_music"
            | "join_file_as_root"
            | "delay_join"
            | "delay_open"
            | "open"
            | "list_directory"
            | "corrupt_last_reply" => {
                self.dispatch(step)?;
            }
            "release_join" | "release_open" | "cancel_open" | "release_late_reply" => {
                self.release(step)?
            }
            "leave" => {
                let ns = self.leave(target)?;
                self.progress(step, ns);
            }
            "idle_seconds" if self.phase == "catalog" => {} // Observed with the resource samples.
            "idle_seconds" => super::run::idle(self.case.args.pause())?,
            "status" => {
                let ns = self.account.status(self.joined)?;
                if self.phase == "catalog" {
                    self.sample.time("status", ns)?;
                }
                if self.phase == "burst" {
                    check(
                        number(reader(&self.account.reader.stats()?)?, "reads")? == 2,
                        "burst lost a read",
                    )?;
                    self.sample.time("burst_status", ns)?;
                }
            }
            "lookup" => self.lookup(
                "alias",
                target,
                step.binding.as_ref().map(|m| &m.root),
                None,
            )?,
            "list_aliases" | "interrupt_after_first_page" => self.list(step)?,
            "lose_source" => self.peers.lost = Some(member(step)?.source),
            "evict_root" | "evict_shared" => {
                let shared = step.action == "evict_shared";
                let id = if shared {
                    Cid::from_text(target)?
                } else {
                    member(step)?.root.clone()
                };
                let claims = || -> Result<u64, Error> {
                    number(reader(&self.account.reader.stats()?)?, "claims")
                };
                let before = claims()?;
                check(
                    self.account.reader.request(&format!("evict {id}"))? == "evicted"
                        && claims()? + if shared { 2 } else { 1 } == before,
                    "eviction lost unrelated claims",
                )?;
            }
            "probe_share" => {
                let root = self.case.work.population.member(0)?.root;
                check(step.requests == [root.clone()], "wrong share probe")?;
                self.probe_share(&root, false)?;
            }
            "read_share" => {
                let m = member(step)?;
                check(
                    step.output.as_str() == Some(&m.text),
                    "wrong notices oracle",
                )?;
                for id in &step.requests {
                    self.probe_share(id, true)?;
                }
            }
            _ => return Err("unknown machine step".into()),
        }
        Ok(())
    }
}
