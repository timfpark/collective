//! Execute the oracle in order. The owner sees caller inputs only; answers
//! are checked here, after dispatch, against both results and wire activity.

mod pending;

pub(super) use pending::SLOW_MS;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_fs::EntityError;
use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::link::PublicLink;
use collective_fs::draft::membership::{
    Limits, Output, PeerError, Receipt, Request, Source, Verified,
};
use collective_object::{Cid, ObjectError};
use collective_runtime::{DurationNs, bounded_channel, timeout};
use collective_sim::{HostConfig, SimConfig, Simulator, TraceMode};
use collective_transport::TransportKind;
use sha2::{Digest, Sha256};

use super::super::operations::{ALIAS_PAGE, Phase, Step};
use super::super::{Member, PAGE};
use super::network::{Held, Network, Wire, address};
use super::workload::{Workload, content, link};
use super::{Arm, Error, Fault, Json, Owner, Usage, check, object};
use pending::Pending;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Attempt {
    pub reader: String,
    pub generation: Option<u64>,
    pub state: &'static str,
    pub outcome: &'static str,
    pub elapsed: u64,
    pub held: u64,
    pub cancel_to_drain: Option<u64>,
}

#[derive(Default, Debug, PartialEq, Eq)]
pub(super) struct Sample {
    pub trace: String,
    pub initial: usize,
    pub final_count: usize,
    pub stop: Option<&'static str>,
    pub verified_joins: usize,
    pub setup: Wire,
    pub admissions: Wire,
    pub reads: Wire,
    pub shares: Wire,
    pub idle: Wire,
    pub local: Wire,
    pub idle_ns: u64,
    pub setup_wait_ns: u64,
    pub peer_wait_ns: u64,
    pub peak_waiting: usize,
    pub outcomes: BTreeMap<String, u64>,
    pub attempts: Vec<Attempt>,
    pub drain_ns: Vec<u64>,
    pub hits: u64,
    pub cold_evictions: u64,
    pub evictions: u64,
    pub refetches: u64,
    pub bypasses: u64,
    pub peak_reads: usize,
    pub peak_active: usize,
    pub peak_pins: usize,
    pub peak_raw: usize,
    pub charges: Option<[usize; 3]>,
}

struct Account {
    owner: Owner,
    // Driver evidence, not a lookup table used to dispatch a read.
    names: BTreeMap<String, (Cid, u64)>,
    generation: u64,
    resident: Vec<Cid>,
}

impl Account {
    fn new(arm: Arm, limits: Limits) -> Result<Self, Error> {
        Ok(Self {
            owner: Owner::new(arm, limits)?,
            names: BTreeMap::new(),
            generation: 0,
            resident: Vec::new(),
        })
    }

    fn confirm(&mut self, receipt: Receipt, alias: &str, root: &Cid) -> Result<(), Error> {
        check(
            receipt.alias == alias && &receipt.root == root,
            "incorrect join receipt",
        )?;
        let identity = (receipt.root, receipt.generation);
        if receipt.already_joined {
            return check(
                self.names.get(alias) == Some(&identity),
                "repeat changed binding",
            );
        }
        check(
            receipt.generation > self.generation && self.owner.cached(root),
            "reused generation or missing root",
        )?;
        check(
            self.names.insert(receipt.alias, identity).is_none(),
            "replaced a live alias",
        )?;
        self.generation = receipt.generation;
        Ok(())
    }

    fn verify(&self) -> Result<(), Error> {
        let usage = self.owner.usage();
        check(
            !usage.joining && usage.reads == 0 && usage.pins == 0,
            "outstanding work at idle checkpoint",
        )?;
        self.check_names()
    }

    fn check_names(&self) -> Result<(), Error> {
        check(
            self.owner.usage().joined == self.names.len(),
            "membership drift",
        )?;
        for (alias, identity) in &self.names {
            check(
                self.owner.identity(alias).as_ref() == Some(identity),
                "lost or redirected alias",
            )?;
            if let Owner::Catalog(c) = &self.owner {
                check(
                    c.by_root(&identity.0)
                        .is_some_and(|d| d.alias == *alias && d.generation == identity.1),
                    "lost or redirected root",
                )?;
            }
        }
        Ok(())
    }

    fn cold(&mut self) -> Result<(), Error> {
        for cid in self.resident.drain(..).rev() {
            check(
                self.owner.evict(&cid) == Ok(true),
                "missed cold cache checkpoint",
            )?;
        }
        let usage = self.owner.usage();
        check(
            usage.objects == 0 && usage.raw == 0 && usage.claims == 0,
            "uncleared trial cache",
        )?;
        self.verify()
    }
}

struct Driver {
    account: Account,
    net: Arc<Network>,
    limits: Limits,
    sample: Sample,
    seen: BTreeSet<Cid>,
    pending: BTreeMap<String, Pending>,
    late: Option<(Held, Cid, u64)>,
}

type Answer = (&'static str, Json);

fn empty(label: &'static str) -> Answer {
    (label, Json::string(""))
}

fn member(step: &Step) -> Result<&Member, Error> {
    step.binding
        .as_ref()
        .ok_or_else(|| format!("missing {} binding", step.action).into())
}

fn path(target: &str) -> Result<(&str, &str), Error> {
    target
        .split_once('/')
        .ok_or_else(|| "expected alias/path".into())
}

impl Driver {
    fn usage(&mut self) -> Result<Usage, Error> {
        let u = self.account.owner.usage();
        check(
            u.joined == self.account.names.len()
                && u.reads <= 2
                && u.raw <= self.limits.cache_bytes
                && u.objects <= u.claims
                && u.pins <= u.objects * u.reads,
            "capacity, pin or membership violation",
        )?;
        self.sample.peak_active = self
            .sample
            .peak_active
            .max(u.reads + usize::from(u.joining));
        self.sample.peak_reads = self.sample.peak_reads.max(u.reads);
        self.sample.peak_pins = self.sample.peak_pins.max(u.pins);
        self.sample.peak_raw = self.sample.peak_raw.max(u.raw);
        if let Owner::Catalog(catalog) = &self.account.owner {
            let s = catalog.status();
            check(
                s.catalog_bytes + s.reserved_bytes <= self.limits.catalog_bytes
                    && s.peak_catalog_bytes <= self.limits.catalog_bytes
                    && s.cache.peak_bookkeeping_bytes <= self.limits.bookkeeping_bytes
                    && s.peak_work_bytes <= self.limits.work_bytes
                    && s.in_flight == self.pending.len()
                    && s.leaving == 0
                    && (s.work_bytes == 0) == (!s.joining && s.reads == 0)
                    && (s.reserved_bytes != 0) == s.joining,
                "catalog charge or drain violation",
            )?;
            self.sample.charges = Some([
                s.peak_catalog_bytes,
                s.cache.peak_bookkeeping_bytes,
                s.peak_work_bytes,
            ]);
        }
        Ok(u)
    }

    /// Cold admission has exactly one verified directory per successful
    /// call. A budget refusal must be local and must not change the cache.
    async fn populate(
        &mut self,
        bindings: &[(String, PublicLink)],
        stress: bool,
    ) -> Result<(), Error> {
        for (alias, hint) in bindings {
            let before = self.account.owner.usage();
            let result = self.account.owner.join(&self.net.reader, hint).await;
            if stress && matches!(result, Err(Fault::CatalogFull)) {
                self.net.audit([])?;
                check(self.usage()? == before, "refusal changed owner")?;
                self.sample.stop = Some("catalog_budget");
                self.sample.outcomes.insert("join:catalog_full".into(), 1);
                break;
            }
            let receipt = result.map_err(|e| format!("{}: root admission: {e:?}", alias))?;
            check(
                !receipt.already_joined,
                "population contains duplicate roots",
            )?;
            self.account.confirm(receipt, alias, hint.root())?;
            self.net.audit([(hint.peer(), hint.root().clone())])?;
            self.account.resident.push(hint.root().clone());
            self.usage()?;
            self.sample.peak_active = 1;
            self.sample.verified_joins += 1;
        }
        if stress && self.sample.stop.is_none() {
            self.sample.stop = Some("verified_prefix_cap");
        }
        self.sample.setup = self.net.wire();
        self.sample.setup_wait_ns = self.net.reader.waits().ns;
        check(
            self.sample.setup.requests == self.sample.verified_joins as u64
                && self.sample.setup.failed == 0,
            "cold admission traffic mismatch",
        )?;
        self.account.verify()
    }

    fn admission(&mut self, step: &Step, result: Result<Receipt, Fault>) -> Result<Answer, Error> {
        let binding = member(step)?;
        let outcome = match result {
            Ok(receipt) => {
                let repeat = receipt.already_joined;
                self.account
                    .confirm(receipt, &binding.alias, &binding.root)?;
                if repeat {
                    "already_joined"
                } else {
                    self.seen.insert(binding.root.clone());
                    self.sample.verified_joins += 1;
                    "joined"
                }
            }
            Err(Fault::Busy) => "busy",
            Err(Fault::CatalogFull) if matches!(&self.account.owner, Owner::Eight(_)) => {
                "reader_limit"
            }
            Err(Fault::Entity {
                cid,
                source: EntityError::Object(ObjectError::MalformedEncoding { .. }),
            }) if step.action == "join_file_as_root" && cid == binding.page => "not_directory",
            Err(e) => return Err(format!("unexpected join failure: {e:?}").into()),
        };
        Ok(empty(outcome))
    }

    fn page_state(&self, step: &Step) -> &'static str {
        let Some(b) = &step.binding else {
            return "unbound";
        };
        if !step
            .target
            .split_once('/')
            .is_some_and(|(_, path)| path == PAGE)
        {
            return "other";
        }
        match (
            self.account.owner.cached(&b.root),
            self.account.owner.cached(&b.page),
        ) {
            (false, false) => "cold",
            (true, true) => "warm",
            _ => "partial",
        }
    }

    fn result(
        &self,
        step: &Step,
        relative: &str,
        result: Result<Verified, Fault>,
    ) -> Result<Answer, Error> {
        match result {
            Ok(read) => {
                let b = member(step)?;
                check(
                    read.root == b.root
                        && read.path == relative
                        && self.account.names.get(&b.alias) == Some(&(read.root, read.generation)),
                    "stale generation, cross-root or wrong-path result",
                )?;
                let output = match read.output {
                    Output::File(bytes) if step.action != "list_directory" => {
                        if step.output.as_object().is_some() {
                            content(&bytes)
                        } else {
                            Json::string(String::from_utf8(bytes)?)
                        }
                    }
                    Output::Directory(directory) if step.action == "list_directory" => {
                        let mut text = String::new();
                        for entry in directory.entries() {
                            text.push_str(&entry.name);
                            if entry.kind == EntryKind::Directory {
                                text.push('/');
                            }
                            text.push('\n');
                        }
                        Json::string(text)
                    }
                    _ => return Err("wrong verified output kind".into()),
                };
                Ok(("verified", output))
            }
            Err(Fault::NotJoined) => Ok(empty("not_joined")),
            Err(Fault::Busy) => Ok(empty("busy")),
            Err(Fault::NameAbsent { .. }) => Ok(empty("absent")),
            Err(Fault::Peer {
                cid,
                source: PeerError::Unreachable,
            }) if step.requests.last() == Some(&cid) => Ok(empty("unavailable")),
            Err(Fault::Entity {
                cid,
                source: EntityError::Object(ObjectError::CidMismatch { .. }),
            }) => {
                check(
                    step.requests.last() == Some(&cid) && !self.account.owner.cached(&cid),
                    "corrupt reply admitted",
                )?;
                Ok(empty("integrity_failure"))
            }
            Err(e) => Err(format!("unexpected read failure: {e:?}").into()),
        }
    }

    async fn list(&self, step: &Step) -> Result<Answer, Error> {
        let fault = (step.action == "interrupt_after_first_page").then_some(step.target.as_str());
        let prefix = if fault.is_some() { "" } else { &step.target };
        let mut outcome = "complete";
        let mut sha = Sha256::new();
        let mut count = 0;
        let mut text = String::new();
        let mut accept = |names: Vec<String>| {
            for name in names {
                count += 1;
                sha.update(&name);
                sha.update(b"\n");
                if step.output.as_str().is_some() {
                    text.push_str(&name);
                    text.push('\n');
                }
            }
        };
        match &self.account.owner {
            Owner::Eight(slots) => accept(slots.aliases(prefix)),
            Owner::Catalog(catalog) => {
                let mut pages = catalog
                    .aliases((!prefix.is_empty()).then_some(prefix))
                    .map_err(|e| format!("alias prefix: {e:?}"))?;
                while let Some(page) = pages
                    .next_page()
                    .map_err(|e| format!("alias page: {e:?}"))?
                {
                    check(
                        !page.is_empty() && page.len() <= ALIAS_PAGE,
                        "invalid alias frame",
                    )?;
                    accept(page);
                    if let Some(fault) = fault {
                        match fault {
                            "slow_client" | "disconnect" => {
                                // The next page requires a pull from the client.
                                let (client, mut pull) = bounded_channel::<()>(1);
                                if fault == "disconnect" {
                                    drop(client);
                                }
                                let clock = self.net.reader.clock();
                                let next =
                                    timeout(clock, DurationNs::from_secs(2), pull.recv()).await;
                                check(
                                    matches!(
                                        (fault, next),
                                        ("slow_client", Err(_)) | ("disconnect", Ok(None))
                                    ),
                                    "unexpected listing continuation",
                                )?;
                            }
                            "revision_change" => {
                                check(
                                    catalog.rename("town", "temporary").is_ok()
                                        && pages.next_page() == Err(Fault::Changed)
                                        && catalog.rename("temporary", "town").is_ok(),
                                    "listing spliced revisions",
                                )?;
                            }
                            _ => return Err("unknown listing fault".into()),
                        }
                        outcome = "incomplete";
                        break;
                    }
                }
            }
        }
        let output = if step.output.as_str().is_some() {
            Json::string(text)
        } else {
            object([
                ("names", Json::uint(count)),
                ("sha256", Json::string(format!("{:x}", sha.finalize()))),
            ])
        };
        Ok((outcome, output))
    }

    async fn action(&mut self, step: &Step) -> Result<Answer, Error> {
        let target = step.target.as_str();
        let owner = &self.account.owner;
        match step.action {
            "join" | "repeat_root_via_music" | "join_file_as_root" => {
                let b = member(step)?;
                let link = match step.action {
                    "repeat_root_via_music" => {
                        PublicLink::new(b.root.clone(), target, address("music"))
                    }
                    "join_file_as_root" => {
                        PublicLink::new(b.page.clone(), target, address(b.source))
                    }
                    _ => PublicLink::new(b.root.clone(), target, address(b.source)),
                }
                .map_err(|e| format!("invalid trial link: {e:?}"))?;
                let before = owner.usage();
                self.sample.peak_active = self.sample.peak_active.max(before.reads + 1);
                let result = owner.join(&self.net.reader, &link).await;
                if result.is_err() {
                    check(
                        owner.usage() == before,
                        "failed join changed cache or membership",
                    )?;
                }
                self.admission(step, result)
            }
            "open" | "list_directory" | "corrupt_last_reply" => {
                let (alias, relative) = path(target)?;
                let state = self.page_state(step);
                if step.action == "corrupt_last_reply" {
                    self.net.corrupt(
                        member(step)?.source,
                        step.requests.last().ok_or("no fault target")?,
                    );
                }
                let request = if step.action == "list_directory" {
                    Request::List(relative)
                } else {
                    Request::Open(relative)
                };
                let start = self.net.now();
                let result = owner.read(&self.net.reader, alias, request).await;
                let answer = self.result(step, relative, result)?;
                if !matches!(answer.0, "not_joined" | "busy") {
                    self.sample.peak_reads = self.sample.peak_reads.max(1);
                    self.sample.peak_active = self.sample.peak_active.max(1);
                }
                self.sample.attempts.push(Attempt {
                    reader: alias.to_owned(),
                    generation: self.account.names.get(alias).map(|id| id.1),
                    state,
                    outcome: answer.0,
                    elapsed: self.net.now() - start,
                    held: 0,
                    cancel_to_drain: None,
                });
                Ok(answer)
            }
            "release_join" | "release_open" | "release_late_reply" | "cancel_open" | "leave" => {
                self.finish_pending(step).await
            }
            "list_aliases" | "interrupt_after_first_page" => self.list(step).await,
            "status" => {
                self.usage()?;
                Ok(empty("unchanged"))
            }
            "lookup" => match owner.identity(target) {
                None => Ok(empty("not_joined")),
                Some(id) => {
                    check(
                        id.0 == member(step)?.root && self.account.names.get(target) == Some(&id),
                        "incorrect lookup",
                    )?;
                    Ok(empty("joined"))
                }
            },
            "idle_seconds" => {
                self.account.verify()?;
                check(
                    self.net.reader.ctx.tasks().active_tasks() == 0,
                    "idle reader task",
                )?;
                let before = self.net.now();
                self.net
                    .reader
                    .clock()
                    .sleep(DurationNs::from_secs(target.parse()?))
                    .await;
                self.sample.idle_ns += self.net.now() - before;
                self.account.verify()?;
                Ok(empty("idle"))
            }
            "lose_source" => {
                self.net.lose(member(step)?.source);
                self.account.verify()?;
                Ok(empty("still_joined"))
            }
            "evict_root" | "evict_shared" => {
                let cid = if step.action == "evict_shared" {
                    Cid::from_text(target)?
                } else {
                    member(step)?.root.clone()
                };
                let before = owner.usage();
                check(
                    owner.evict(&cid) == Ok(true) && !owner.cached(&cid),
                    "eviction missed resident object",
                )?;
                let claims = if step.action == "evict_shared" { 2 } else { 1 };
                check(
                    owner.usage().claims + claims == before.claims,
                    "eviction lost or retained wrong claims",
                )?;
                self.account.verify()?;
                Ok(empty("still_joined"))
            }
            "probe_share" => {
                let (root, _) = owner.identity(target).ok_or("no active reader to probe")?;
                check(
                    owner.cached(&root),
                    "share probe did not cover a resident reader root",
                )?;
                self.net.probe(&root).await?;
                Ok(empty("not_held"))
            }
            "read_share" => {
                let bytes = self.net.share(member(step)?, target).await?;
                Ok(("verified", Json::string(String::from_utf8(bytes)?)))
            }
            _ => Err(format!("unknown membership action {}", step.action).into()),
        }
    }

    async fn play(&mut self, phase: &Phase) -> Result<(), Error> {
        let mut steps = phase.steps.as_slice();
        while let Some(first) = steps.first() {
            let delay = |s: &Step| matches!(s.action, "delay_open" | "delay_join");
            let n = steps.iter().take_while(|s| delay(s)).count();
            let (group, rest) = steps.split_at(n.max(1));
            steps = rest;
            let before = self.net.wire();
            let answer = if n != 0 {
                self.start_pending(group).await?;
                empty("pending")
            } else {
                self.action(first).await?
            };
            let mut calls = Vec::new();
            for step in group {
                if answer.0 != step.outcome || answer.1 != step.output {
                    return Err(format!(
                        "[INVARIANT_FAIL] {} {} expected {}, got {} or wrong output",
                        phase.name, step.action, step.outcome, answer.0
                    )
                    .into());
                }
                *self
                    .sample
                    .outcomes
                    .entry(format!("{}:{}", step.action, answer.0))
                    .or_default() += 1;
                for cid in &step.requests {
                    calls.push((address(member(step)?.source), cid.clone()));
                }
            }
            self.net.audit(calls)?;
            let wire = self.net.wire().since(before);
            match first.action {
                "join" | "delay_join" | "join_file_as_root" => self.sample.admissions.add(wire),
                "open" | "delay_open" | "list_directory" | "corrupt_last_reply" => {
                    self.sample.reads.add(wire);
                    for cid in group.iter().flat_map(|s| &s.requests) {
                        if self.seen.contains(cid) {
                            self.sample.refetches += 1;
                        }
                        if answer.0 == "verified" || self.account.owner.cached(cid) {
                            self.seen.insert(cid.clone());
                            self.account.resident.push(cid.clone());
                        }
                    }
                }
                "idle_seconds" => self.sample.idle.add(wire),
                "read_share" | "probe_share" => {
                    check(wire == Wire::default(), "reader served share")?
                }
                _ => self.sample.local.add(wire),
            }
            let usage = self.usage()?;
            check(
                usage.reads + usize::from(usage.joining) == self.pending.len()
                    && self.net.reader.waits().active == self.pending.len(),
                "incorrect active work",
            )?;
        }
        check(
            self.sample.idle == Wire::default() && self.sample.local == Wire::default(),
            "idle membership or local control used the network",
        )?;
        check(
            self.pending.is_empty() && self.late.is_none(),
            "undrained delayed work",
        )?;
        self.account.verify()
    }
}

pub(super) type Run = BTreeMap<&'static str, Sample>;

pub(super) fn run(
    work: &Arc<Workload>,
    arm: Arm,
    seed: u64,
    config: &HostConfig,
    transport: TransportKind,
    stress_limit: Option<usize>,
) -> Result<Run, Error> {
    let mut populated = None;
    let mut run = Run::new();
    for phase in &work.phases {
        if (phase.name == "control" && arm != Arm::Eight)
            || (phase.name == "catalog_with_space" && arm != Arm::Catalog)
        {
            continue;
        }
        let mut limits = work.limits(phase);
        if let Some(budget) = stress_limit {
            limits.catalog_bytes = budget;
        }
        let cold = phase.initial == "populated_cache_empty";
        let mut account = if cold {
            populated.take().ok_or("missing verified population")?
        } else {
            Account::new(arm, limits)?
        };
        let before_reset = account.owner.usage().evictions;
        if cold {
            account.cold()?;
        }
        let prior = account.owner.usage();
        let initial_requests = match &account.owner {
            Owner::Catalog(c) => c.status().peer_requests,
            Owner::Eight(_) => 0,
        };
        let mut sim = Simulator::new(
            SimConfig::new(seed)
                .with_trace_mode(TraceMode::FingerprintOnly)
                .with_max_steps(3_000_000),
        );
        let net = Arc::new(Network::new(&mut sim, config, transport, &work.sources)?);
        let mut driver = Driver {
            account,
            net: net.clone(),
            limits,
            sample: Sample::default(),
            seen: BTreeSet::new(),
            pending: BTreeMap::new(),
            late: None,
        };
        let inputs = work.clone();
        let script = phase.clone();
        let result = sim.block_on(async move {
            let count = match script.initial {
                "populated" => inputs.bindings.len(),
                "first_eight" => 8,
                "town_music_roots_only" => 2,
                "populated_cache_empty" | "empty" => 0,
                _ => return Err("unknown initial checkpoint".into()),
            };
            driver
                .populate(&inputs.bindings[..count], stress_limit.is_some())
                .await?;
            driver.sample.initial = driver.account.names.len();
            driver
                .seen
                .extend(driver.account.names.values().map(|id| id.0.clone()));
            driver.play(&script).await?;
            let end = driver.usage()?;
            driver.sample.final_count = end.joined;
            driver.sample.hits = end.hits - prior.hits;
            driver.sample.cold_evictions = prior.evictions - before_reset;
            driver.sample.evictions = end.evictions - prior.evictions;
            driver.sample.bypasses = end.bypasses - prior.bypasses;
            Ok::<_, Error>((driver.account, driver.sample))
        })?;
        let (account, mut sample) =
            result.map_err(|e| format!("{arm:?} / {} / seed {seed}: {e}", phase.name))?;
        let mut total = sample.setup;
        total.add(sample.admissions);
        total.add(sample.reads);
        net.finish(&sim, total)?;
        if let Owner::Catalog(c) = &account.owner {
            check(
                c.status().peer_requests - initial_requests == total.requests,
                "catalog request count drift",
            )?;
        }
        sample.shares = net.share_wire();
        let waits = net.reader.waits();
        sample.peer_wait_ns = waits.ns - sample.setup_wait_ns;
        sample.peak_waiting = waits.peak;
        sample.trace = sim.trace_fingerprint().to_hex();
        if cold || phase.initial == "populated" {
            populated = Some(account);
        }
        run.insert(phase.name, sample);
    }
    Ok(run)
}
