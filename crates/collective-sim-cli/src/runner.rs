//! Composition root wiring real `collective-host::Host` instances into
//! `collective-sim::Simulator` capabilities, executing Stage 1 library
//! scenarios, and collecting exact ADR 0008 measurements and safety invariants.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use collective_host::{
    DagTraversalError, DraftAccessGrantResolver, Host, HostCapabilities,
    HostConfig as CoreHostConfig, OP_GET_OBJECT, PublishAccessEnvelope, ReadError, ReadTelemetry,
};
use collective_object::{Cid, ObjectKey, ObjectRef};
use collective_runtime::{
    BoxFuture, CancellationToken, Clock, DeterministicRng, DeterministicRngExt, DurationNs, Either,
    InstantNs, select_biased,
};
use collective_sim::{
    HostConfig as SimHostConfig, HostId, OutboundWireCounter, SimConfig, SimError,
    SimPeerTransport, Simulator,
};
use collective_storage::{LocalStore, LocalStoreError};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerId, PeerTransport, StreamOptions,
    TransportError,
};
use sha2::{Digest, Sha256};

use crate::config::{
    FixturePublishMode, HostilePeerPlacement, LinkProfileConfig, LoadedLinkProfile, LoadedScenario,
    ReaderInitialCache, ScenarioManifest, TargetSelection,
};
use crate::fixture::{
    BookDraft, CollectionDraft, CollectionPublishOptions, PublishedCollection, publish_collection,
    read_page_via_envelope_with_cancel, read_page_with_cancel,
};
use crate::scorecard::{
    DuplicateSeedTraceCheck, HonestHostStorageCheck, SIMULATOR_VERSION, ScorecardProvenance,
    ScorecardReport, SeedDuplicateTraceCheck, SeedOpeningSpeed, SeedRunResult,
    SeedSafetyInvariants, SuiteProfileEntry, SuiteScorecardReport,
};

/// Error returned while constructing or running a deterministic simulation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunError {
    pub message: String,
}

impl RunError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RunError {}

impl From<SimError> for RunError {
    fn from(err: SimError) -> Self {
        Self::new(format!("simulator error: {err}"))
    }
}

/// Run `scenario` under `profile` across all `seeds` and aggregate the Stage 1
/// ADR 0008 [`ScorecardReport`].
pub fn run_scenario(
    scenario: &LoadedScenario,
    profile: &LoadedLinkProfile,
    seeds: &[u64],
    seed_set_id: Option<&str>,
) -> Result<ScorecardReport, RunError> {
    scenario
        .manifest
        .validate_against_profile(&profile.config)
        .map_err(|err| RunError::new(format!("scenario/profile mismatch: {err}")))?;

    let mut seed_results = Vec::with_capacity(seeds.len());
    for &seed in seeds {
        seed_results.push(run_single_seed(&scenario.manifest, &profile.config, seed)?);
    }

    let resolved_seed_set_id = match seed_set_id {
        Some(explicit) => explicit.to_owned(),
        None => default_seed_set_id(seeds),
    };

    let provenance = ScorecardProvenance {
        simulator_version: SIMULATOR_VERSION.to_owned(),
        suite: scenario.manifest.suite.clone(),
        scenario_name: scenario.manifest.name.clone(),
        profile_name: profile.config.name.clone(),
        scenario_manifest_sha256: scenario.sha256.clone(),
        link_profile_sha256: profile.sha256.clone(),
        seed_set_id: resolved_seed_set_id,
        seeds: seeds.to_vec(),
    };

    Ok(ScorecardReport::from_seed_results(provenance, seed_results))
}

/// Default ADR 0008 Stage 1 PR smoke paired seeds (`n = 5`).
pub const DEFAULT_PR_SMOKE_SEEDS: [u64; 5] = [1000, 1001, 1002, 1003, 1004];

/// Default ADR 0008 PR smoke seed set provenance label.
pub const DEFAULT_PR_SMOKE_SEED_SET_ID: &str = "pr-smoke-v1";

/// Discover and run all active PR smoke scenarios under `scenarios_dir` across
/// both `direct.json` and `tor.json` under `profiles_dir`, verifying
/// duplicate-seed trace repeatability on every declared seed for every
/// `(scenario, profile)` pair (ADR 0008).
pub fn run_smoke_suite(
    scenarios_dir: &Path,
    profiles_dir: &Path,
    seeds_override: Option<&[u64]>,
    seed_set_id_override: Option<&str>,
) -> Result<SuiteScorecardReport, RunError> {
    let scenario_paths = discover_json_files(scenarios_dir)?;
    if scenario_paths.is_empty() {
        return Err(RunError::new(format!(
            "no *.json smoke scenario manifests found in '{}'",
            scenarios_dir.display()
        )));
    }

    let mut loaded_scenarios: BTreeMap<String, LoadedScenario> = BTreeMap::new();
    for path in scenario_paths {
        let loaded = LoadedScenario::from_path(&path).map_err(|err| RunError::new(err.message))?;
        let name = loaded.manifest.name.clone();
        if loaded_scenarios.insert(name.clone(), loaded).is_some() {
            return Err(RunError::new(format!(
                "duplicate smoke scenario name '{name}' discovered in '{}'",
                scenarios_dir.display()
            )));
        }
    }

    let direct_path = profiles_dir.join("direct.json");
    let tor_path = profiles_dir.join("tor.json");
    let direct_profile =
        LoadedLinkProfile::from_path(&direct_path).map_err(|err| RunError::new(err.message))?;
    let tor_profile =
        LoadedLinkProfile::from_path(&tor_path).map_err(|err| RunError::new(err.message))?;

    if direct_profile.config.name != "direct" {
        return Err(RunError::new(format!(
            "expected link profile '{}' to declare name 'direct', found '{}'",
            direct_path.display(),
            direct_profile.config.name
        )));
    }
    if tor_profile.config.name != "tor" {
        return Err(RunError::new(format!(
            "expected link profile '{}' to declare name 'tor', found '{}'",
            tor_path.display(),
            tor_profile.config.name
        )));
    }

    let seeds = resolve_smoke_seeds(&loaded_scenarios, seeds_override)?;
    let seed_set_id = resolve_smoke_seed_set_id(&loaded_scenarios, seed_set_id_override)?;

    let mut scenario_manifests_sha256 = BTreeMap::new();
    for (name, loaded) in &loaded_scenarios {
        scenario_manifests_sha256.insert(name.clone(), loaded.sha256.clone());
    }

    let mut link_profiles_sha256 = BTreeMap::new();
    link_profiles_sha256.insert(
        direct_profile.config.name.clone(),
        direct_profile.sha256.clone(),
    );
    link_profiles_sha256.insert(tor_profile.config.name.clone(), tor_profile.sha256.clone());

    let profiles = [&direct_profile, &tor_profile];
    let mut suite_scenarios: BTreeMap<String, BTreeMap<String, SuiteProfileEntry>> =
        BTreeMap::new();

    for (scenario_name, scenario) in &loaded_scenarios {
        let mut profile_entries = BTreeMap::new();
        for profile in profiles {
            let report = run_scenario(scenario, profile, &seeds, Some(&seed_set_id))?;
            let mut per_seed_checks = Vec::with_capacity(report.seed_results.len());
            for first in &report.seed_results {
                let dup = run_single_seed(&scenario.manifest, &profile.config, first.seed)?;
                let dup_passed = dup.trace_fingerprint == first.trace_fingerprint
                    && dup.opening_speed == first.opening_speed
                    && dup.safety == first.safety;
                per_seed_checks.push(SeedDuplicateTraceCheck {
                    seed: first.seed,
                    passed: dup_passed,
                    first_fingerprint: first.trace_fingerprint.clone(),
                    second_fingerprint: dup.trace_fingerprint,
                });
            }
            let duplicate_seed_trace_check =
                DuplicateSeedTraceCheck::from_per_seed(per_seed_checks);
            profile_entries.insert(
                profile.config.name.clone(),
                SuiteProfileEntry {
                    report,
                    duplicate_seed_trace_check,
                },
            );
        }
        suite_scenarios.insert(scenario_name.clone(), profile_entries);
    }

    Ok(SuiteScorecardReport::new(
        "pr_smoke",
        seed_set_id,
        seeds,
        scenario_manifests_sha256,
        link_profiles_sha256,
        suite_scenarios,
    ))
}

fn discover_json_files(dir: &Path) -> Result<Vec<PathBuf>, RunError> {
    let entries = fs::read_dir(dir).map_err(|err| {
        RunError::new(format!(
            "failed to read scenarios directory '{}': {err}",
            dir.display()
        ))
    })?;
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|err| {
            RunError::new(format!(
                "failed to iterate scenarios directory '{}': {err}",
                dir.display()
            ))
        })?;
        let path = entry.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("json") {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

fn resolve_smoke_seeds(
    scenarios: &BTreeMap<String, LoadedScenario>,
    seeds_override: Option<&[u64]>,
) -> Result<Vec<u64>, RunError> {
    if let Some(explicit) = seeds_override {
        if explicit.is_empty() {
            return Err(RunError::new("--seeds must specify at least one seed"));
        }
        return Ok(explicit.to_vec());
    }

    let mut resolved: Option<Vec<u64>> = None;
    let mut saw_missing = false;
    for (name, loaded) in scenarios {
        match &loaded.manifest.seeds {
            Some(s) => {
                if saw_missing {
                    return Err(RunError::new(format!(
                        "smoke scenario '{name}' declares seeds while another scenario omits them; align manifests or pass --seeds"
                    )));
                }
                if let Some(prev) = &resolved {
                    if prev != s {
                        return Err(RunError::new(format!(
                            "smoke scenario '{name}' declares seeds {s:?}, disagreeing with {prev:?}; align manifests or pass --seeds"
                        )));
                    }
                } else {
                    resolved = Some(s.clone());
                }
            }
            None => {
                if resolved.is_some() {
                    return Err(RunError::new(format!(
                        "smoke scenario '{name}' omits seeds while another scenario declares them; align manifests or pass --seeds"
                    )));
                }
                saw_missing = true;
            }
        }
    }

    Ok(resolved.unwrap_or_else(|| DEFAULT_PR_SMOKE_SEEDS.to_vec()))
}

fn resolve_smoke_seed_set_id(
    scenarios: &BTreeMap<String, LoadedScenario>,
    override_id: Option<&str>,
) -> Result<String, RunError> {
    if let Some(explicit) = override_id {
        return Ok(explicit.to_owned());
    }

    let mut resolved: Option<String> = None;
    for (name, loaded) in scenarios {
        if let Some(id) = &loaded.manifest.seed_set_id {
            if let Some(prev) = &resolved {
                if prev != id {
                    return Err(RunError::new(format!(
                        "smoke scenario '{name}' declares seed_set_id '{id}', disagreeing with '{prev}'; align manifests or pass --seed-set-id"
                    )));
                }
            } else {
                resolved = Some(id.clone());
            }
        }
    }

    Ok(resolved.unwrap_or_else(|| DEFAULT_PR_SMOKE_SEED_SET_ID.to_owned()))
}

fn default_seed_set_id(seeds: &[u64]) -> String {
    match (seeds.first(), seeds.last()) {
        (Some(first), Some(_)) if seeds.len() == 1 => format!("seed-{first}"),
        (Some(first), Some(last)) => format!("seeds-{first}-{last}-n{}", seeds.len()),
        _ => "empty".to_owned(),
    }
}

// ---------------------------------------------------------------------------
// Zero-perturbation per-read-attempt PeerTransport attribution backed by
// collective-sim's exact transfer accounting (OutboundWireCounter)
// ---------------------------------------------------------------------------

thread_local! {
    static ACTIVE_READ_WIRE_COUNTER: RefCell<Option<OutboundWireCounter>> =
        const { RefCell::new(None) };
}

struct ActiveWireCounterGuard {
    previous: Option<OutboundWireCounter>,
}

impl ActiveWireCounterGuard {
    fn enter(counter: OutboundWireCounter) -> Self {
        let previous = ACTIVE_READ_WIRE_COUNTER.with(|slot| slot.borrow_mut().replace(counter));
        Self { previous }
    }
}

impl Drop for ActiveWireCounterGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        ACTIVE_READ_WIRE_COUNTER.with(|slot| {
            *slot.borrow_mut() = previous;
        });
    }
}

fn current_active_wire_counter() -> Option<OutboundWireCounter> {
    ACTIVE_READ_WIRE_COUNTER.with(|slot| slot.borrow().clone())
}

struct WithWireCounter<F> {
    counter: OutboundWireCounter,
    inner: F,
}

impl<F> WithWireCounter<F> {
    fn new(counter: OutboundWireCounter, inner: F) -> Self {
        Self { counter, inner }
    }
}

impl<F: Future + Unpin> Future for WithWireCounter<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _guard = ActiveWireCounterGuard::enter(this.counter.clone());
        Pin::new(&mut this.inner).poll(cx)
    }
}

struct AttemptScopedTransport {
    inner: SimPeerTransport,
}

impl AttemptScopedTransport {
    fn new(inner: SimPeerTransport) -> Self {
        Self { inner }
    }
}

impl PeerTransport for AttemptScopedTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        let eager_counter = current_active_wire_counter();
        Box::pin(async move {
            match eager_counter.or_else(current_active_wire_counter) {
                Some(counter) => {
                    self.inner
                        .request_with_wire_counter(peer, op, payload, opts, counter)
                        .await
                }
                None => self.inner.request(peer, op, payload, opts).await,
            }
        })
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        let eager_counter = current_active_wire_counter();
        Box::pin(async move {
            match eager_counter.or_else(current_active_wire_counter) {
                Some(counter) => {
                    self.inner
                        .open_stream_with_wire_counter(peer, op, payload, opts, counter)
                        .await
                }
                None => self.inner.open_stream(peer, op, payload, opts).await,
            }
        })
    }
}

// ---------------------------------------------------------------------------
// Deterministic Stage 1 library collection fixture builder
// ---------------------------------------------------------------------------

struct BuiltFixture {
    draft: CollectionDraft,
    expected_pages: BTreeMap<(String, u64), Vec<u8>>,
}

fn build_collection_fixture(manifest: &ScenarioManifest) -> BuiltFixture {
    let mut draft = CollectionDraft::new();
    let mut expected_pages = BTreeMap::new();

    for book_spec in &manifest.collection.books {
        let mut book_draft = BookDraft::new(book_spec.title.clone());
        for page_num in 1..=book_spec.page_count {
            let content =
                generate_deterministic_page(&book_spec.title, page_num, book_spec.page_bytes);
            expected_pages.insert((book_spec.title.clone(), page_num), content.clone());
            book_draft = book_draft.with_page(page_num, content);
        }
        for (&page_num, text) in &book_spec.explicit_pages {
            let content = text.as_bytes().to_vec();
            expected_pages.insert((book_spec.title.clone(), page_num), content.clone());
            book_draft = book_draft.with_page(page_num, content);
        }
        draft = draft.with_book(book_draft);
    }

    BuiltFixture {
        draft,
        expected_pages,
    }
}

fn generate_deterministic_page(book_title: &str, page_number: u64, page_bytes: usize) -> Vec<u8> {
    let header = format!("Collective Archive | Book: {book_title} | Page: {page_number} | ");
    let mut out = Vec::with_capacity(page_bytes);
    let header_bytes = header.as_bytes();
    if header_bytes.len() >= page_bytes {
        out.extend_from_slice(&header_bytes[..page_bytes]);
        return out;
    }
    out.extend_from_slice(header_bytes);

    let mut block_idx: u64 = 0;
    while out.len() < page_bytes {
        let mut hasher = Sha256::new();
        hasher.update(b"collective-sim-cli:fixture-page:v1\0");
        hasher.update((book_title.len() as u64).to_le_bytes());
        hasher.update(book_title.as_bytes());
        hasher.update(page_number.to_le_bytes());
        hasher.update(block_idx.to_le_bytes());
        let digest = hasher.finalize();
        for byte in digest {
            if out.len() >= page_bytes {
                break;
            }
            // Printable lowercase hex characters keep auto-generated pages valid UTF-8.
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.push(HEX[(byte >> 4) as usize]);
            if out.len() < page_bytes {
                out.push(HEX[(byte & 0x0f) as usize]);
            }
        }
        block_idx = block_idx.saturating_add(1);
    }
    out
}

// ---------------------------------------------------------------------------
// Scheduled workload item & completion tracking
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct ScheduledRead {
    at_ns: u64,
    seq: u64,
    reader_index: usize,
    book: String,
    page: u64,
    eligible: bool,
}

#[derive(Clone, Debug)]
enum ReadAttemptOutcome {
    Verified {
        plaintext_bytes: u64,
        remote_fetches: u64,
        content_matches_truth: bool,
        cids_match_truth: bool,
        corrupt_rejections: u64,
    },
    Failed {
        remote_fetches: u64,
        corrupt_rejections: u64,
        local_corrupt: bool,
    },
}

#[derive(Clone, Debug)]
struct CompletedReadEvent {
    eligible: bool,
    ttfp_ns: u64,
    wire_bytes: u64,
    outcome: ReadAttemptOutcome,
}

#[derive(Default)]
struct OpeningSpeedAccumulator {
    eligible_read_attempts: u64,
    verified_complete_reads: u64,
    completed_remote_reads: u64,
    local_only_reads: u64,
    corrupt_rejections: u64,
    corrupt_accepted_from_reads: u64,
    ttfp_samples_ns: Vec<u64>,
    total_honest_read_wire_bytes: u64,
    verified_useful_read_bytes: u64,
    total_remote_fetches: u64,
    pending_eligible_reads: usize,
}

impl OpeningSpeedAccumulator {
    fn record_completed(&mut self, ev: CompletedReadEvent) {
        // Enforce ADR 0008's zero-tolerance integrity invariant on EVERY honest
        // read, including warmup and end-of-run tail reads excluded from
        // Opening Speed metric aggregation.
        let integrity_ok = match &ev.outcome {
            ReadAttemptOutcome::Verified {
                content_matches_truth,
                cids_match_truth,
                ..
            } => {
                if !*content_matches_truth || !*cids_match_truth {
                    self.corrupt_accepted_from_reads =
                        self.corrupt_accepted_from_reads.saturating_add(1);
                    false
                } else {
                    true
                }
            }
            ReadAttemptOutcome::Failed { local_corrupt, .. } => {
                if *local_corrupt {
                    self.corrupt_accepted_from_reads =
                        self.corrupt_accepted_from_reads.saturating_add(1);
                }
                false
            }
        };

        if !ev.eligible {
            return;
        }

        self.pending_eligible_reads = self.pending_eligible_reads.saturating_sub(1);
        self.total_honest_read_wire_bytes = self
            .total_honest_read_wire_bytes
            .saturating_add(ev.wire_bytes);

        match ev.outcome {
            ReadAttemptOutcome::Verified {
                plaintext_bytes,
                remote_fetches,
                corrupt_rejections,
                ..
            } => {
                self.corrupt_rejections =
                    self.corrupt_rejections.saturating_add(corrupt_rejections);
                self.total_remote_fetches =
                    self.total_remote_fetches.saturating_add(remote_fetches);
                if integrity_ok {
                    self.verified_complete_reads = self.verified_complete_reads.saturating_add(1);
                    self.ttfp_samples_ns.push(ev.ttfp_ns);
                    if remote_fetches > 0 {
                        self.completed_remote_reads = self.completed_remote_reads.saturating_add(1);
                        self.verified_useful_read_bytes = self
                            .verified_useful_read_bytes
                            .saturating_add(plaintext_bytes);
                    } else {
                        self.local_only_reads = self.local_only_reads.saturating_add(1);
                    }
                }
            }
            ReadAttemptOutcome::Failed {
                remote_fetches,
                corrupt_rejections,
                ..
            } => {
                self.corrupt_rejections =
                    self.corrupt_rejections.saturating_add(corrupt_rejections);
                self.total_remote_fetches =
                    self.total_remote_fetches.saturating_add(remote_fetches);
            }
        }
    }
}

fn drain_completed_reads(
    completed_queue: &Arc<Mutex<VecDeque<CompletedReadEvent>>>,
    acc: &mut OpeningSpeedAccumulator,
) {
    let drained: Vec<CompletedReadEvent> = {
        let mut q = completed_queue
            .lock()
            .expect("completed read queue lock poisoned");
        q.drain(..).collect()
    };

    for ev in drained {
        acc.record_completed(ev);
    }
}

fn materialize_workload(
    manifest: &ScenarioManifest,
    sim: &Simulator,
) -> (Vec<ScheduledRead>, u64, u64) {
    let mut workload_rng = sim.scenario_rng().derive_chacha("workload-schedule");
    let all_targets = manifest.collection.all_targets();
    let mut items = Vec::new();
    let mut seq = 0u64;

    for req in &manifest.workload.requests {
        items.push(ScheduledRead {
            at_ns: req.at_ns,
            seq,
            reader_index: req.reader_host,
            book: req.book.clone(),
            page: req.page,
            eligible: manifest.windows.is_read_eligible(req.at_ns),
        });
        seq = seq.saturating_add(1);
    }

    if let Some(periodic) = &manifest.workload.periodic {
        let mut at_ns = periodic.start_ns;
        let mut emitted = 0u64;
        while at_ns <= periodic.end_ns {
            if let Some(limit) = periodic.max_reads
                && emitted >= limit
            {
                break;
            }
            let (reader_index, target_idx) = match periodic.target_selection {
                TargetSelection::RoundRobin => {
                    let r = periodic.reader_hosts[(emitted as usize) % periodic.reader_hosts.len()];
                    let t = (emitted as usize) % all_targets.len();
                    (r, t)
                }
                TargetSelection::SeededRandom => {
                    let r_idx = workload_rng.gen_range_usize(0, periodic.reader_hosts.len());
                    let t_idx = workload_rng.gen_range_usize(0, all_targets.len());
                    (periodic.reader_hosts[r_idx], t_idx)
                }
            };
            let (ref book, page) = all_targets[target_idx];
            items.push(ScheduledRead {
                at_ns,
                seq,
                reader_index,
                book: book.clone(),
                page,
                eligible: manifest.windows.is_read_eligible(at_ns),
            });
            seq = seq.saturating_add(1);
            emitted = emitted.saturating_add(1);
            match at_ns.checked_add(periodic.interval_ns) {
                Some(next) => at_ns = next,
                None => break,
            }
        }
    }

    if let Some(random) = &manifest.workload.random {
        let span = random.end_ns.saturating_sub(random.start_ns);
        for _ in 0..random.count {
            let offset = if span == 0 {
                0
            } else if span == u64::MAX {
                workload_rng.next_u64()
            } else {
                workload_rng.gen_range_u64(0, span + 1)
            };
            let at_ns = random.start_ns.saturating_add(offset);
            let r_idx = workload_rng.gen_range_usize(0, random.reader_hosts.len());
            let t_idx = workload_rng.gen_range_usize(0, all_targets.len());
            let (ref book, page) = all_targets[t_idx];
            items.push(ScheduledRead {
                at_ns,
                seq,
                reader_index: random.reader_hosts[r_idx],
                book: book.clone(),
                page,
                eligible: manifest.windows.is_read_eligible(at_ns),
            });
            seq = seq.saturating_add(1);
        }
    }

    items.sort_by_key(|item| (item.at_ns, item.seq));

    let t_warm = manifest.windows.t_warm_ns();
    let mut excluded_warmup = 0u64;
    let mut excluded_tail = 0u64;
    for item in &items {
        if !item.eligible {
            if item.at_ns < t_warm {
                excluded_warmup = excluded_warmup.saturating_add(1);
            } else {
                excluded_tail = excluded_tail.saturating_add(1);
            }
        }
    }

    (items, excluded_warmup, excluded_tail)
}

#[derive(Clone)]
enum ReadRootHandle {
    Direct(ObjectRef),
    ViaEnvelope {
        envelope_cid: Cid,
        resolvers: Arc<BTreeMap<usize, Arc<DraftAccessGrantResolver>>>,
    },
}

enum ReadRootTarget {
    Direct(ObjectRef),
    ViaEnvelope {
        envelope_cid: Cid,
        resolver: Arc<DraftAccessGrantResolver>,
    },
}

impl ReadRootHandle {
    fn for_reader(&self, reader_index: usize) -> ReadRootTarget {
        match self {
            Self::Direct(root_ref) => ReadRootTarget::Direct(root_ref.clone()),
            Self::ViaEnvelope {
                envelope_cid,
                resolvers,
            } => ReadRootTarget::ViaEnvelope {
                envelope_cid: envelope_cid.clone(),
                resolver: Arc::clone(
                    resolvers
                        .get(&reader_index)
                        .expect("honest reader must have access envelope resolver"),
                ),
            },
        }
    }
}

/// Execute one deterministic simulation seed end-to-end.
pub fn run_single_seed(
    manifest: &ScenarioManifest,
    profile: &LinkProfileConfig,
    seed: u64,
) -> Result<SeedRunResult, RunError> {
    let mut sim_cfg = SimConfig::new(seed)
        .with_tie_breaking(manifest.tie_breaking)
        .with_trace_mode(manifest.trace_mode);
    if let Some(max_steps) = manifest.max_steps {
        sim_cfg = sim_cfg.with_max_steps(max_steps);
    }
    let mut sim = Simulator::new(sim_cfg);

    let honest_count = manifest.hosts.honest_hosts.len();
    let mut honest_contexts = Vec::with_capacity(honest_count);
    let mut honest_ids = Vec::with_capacity(honest_count);
    for spec in &manifest.hosts.honest_hosts {
        let (net_profile, reachability) = profile
            .resolve_cohort(spec.cohort.as_deref(), spec.reachability_override)
            .map_err(|err| RunError::new(err.to_string()))?;
        let mut sim_host_cfg = SimHostConfig::new(spec.storage_budget_bytes)
            .with_network_profile(net_profile)
            .with_reachability(reachability);
        if let Some(name) = &spec.name {
            sim_host_cfg = sim_host_cfg.with_name(name.clone());
        }
        if let Some(max_out) = spec.max_concurrent_outbound {
            sim_host_cfg = sim_host_cfg.with_max_concurrent_outbound(max_out);
        }
        if let Some(max_in) = spec.max_concurrent_inbound {
            sim_host_cfg = sim_host_cfg.with_max_concurrent_inbound(max_in);
        }
        let host_id = HostId::new(spec.index as u64);
        let ctx = sim.add_host_with_id(host_id, sim_host_cfg)?;
        honest_ids.push(host_id);
        honest_contexts.push(ctx);
    }

    struct HostileHostInstance {
        host_id: HostId,
        peer_id: PeerId,
        group_index: usize,
        include_in_known_peers: bool,
    }

    let mut hostile_instances = Vec::new();
    let mut hostile_contexts = Vec::new();
    let mut next_host_slot = honest_count as u64;
    for (group_index, group) in manifest.hostile_peers.iter().enumerate() {
        if group.count == 0 {
            continue;
        }
        let (net_profile, reachability) = profile
            .resolve_cohort(group.cohort.as_deref(), group.reachability_override)
            .map_err(|err| RunError::new(err.to_string()))?;
        for local_i in 0..group.count {
            let host_id = HostId::new(next_host_slot);
            next_host_slot = next_host_slot.saturating_add(1);
            let sim_host_cfg = SimHostConfig::new(group.storage_budget_bytes)
                .with_network_profile(net_profile)
                .with_reachability(reachability)
                .with_name(format!("hostile-{group_index}-{local_i}"));
            let ctx = sim.add_host_with_id(host_id, sim_host_cfg)?;
            hostile_instances.push(HostileHostInstance {
                host_id,
                peer_id: ctx.peer_id().clone(),
                group_index,
                include_in_known_peers: group.include_in_honest_known_peers,
            });
            hostile_contexts.push(ctx);
        }
    }

    // Build known_peers list for honest hosts.
    let holder_indices = manifest.collection.initial_holder_hosts();
    let mut publisher_peers = Vec::new();
    let mut other_honest_peers = Vec::new();
    for (idx, ctx) in honest_contexts.iter().enumerate() {
        if holder_indices.contains(&idx) {
            publisher_peers.push(ctx.peer_id().clone());
        } else {
            other_honest_peers.push(ctx.peer_id().clone());
        }
    }
    let hostile_known_peers: Vec<PeerId> = hostile_instances
        .iter()
        .filter(|h| h.include_in_known_peers)
        .map(|h| h.peer_id.clone())
        .collect();

    let mut ordered_known_peers = Vec::with_capacity(
        publisher_peers.len() + other_honest_peers.len() + hostile_known_peers.len(),
    );
    match manifest.hosts.hostile_peer_placement {
        HostilePeerPlacement::First => {
            ordered_known_peers.extend(hostile_known_peers);
            ordered_known_peers.extend(publisher_peers);
            ordered_known_peers.extend(other_honest_peers);
        }
        HostilePeerPlacement::Last => {
            ordered_known_peers.extend(publisher_peers);
            ordered_known_peers.extend(other_honest_peers);
            ordered_known_peers.extend(hostile_known_peers);
        }
    }

    // Wire real collective-host::Host instances into collective-sim capabilities.
    let mut honest_hosts: Vec<Arc<Host>> = Vec::with_capacity(honest_count);
    for (spec, ctx) in manifest
        .hosts
        .honest_hosts
        .iter()
        .zip(honest_contexts.iter())
    {
        let scoped_transport: Arc<dyn PeerTransport> =
            Arc::new(AttemptScopedTransport::new(ctx.transport().clone()));
        let host_cfg = CoreHostConfig::new(ctx.peer_id().clone())
            .with_known_peers(ordered_known_peers.iter().cloned())
            .with_request_timeout(manifest.hosts.request_timeout)
            .with_max_retries_per_peer(manifest.hosts.max_retries_per_peer)
            .with_retry_backoff(
                manifest.hosts.retry_backoff_base,
                manifest.hosts.retry_backoff_max,
            )
            .with_cache_policy(spec.cache_policy)
            .with_peer_order(manifest.hosts.peer_order)
            .with_pin_published_roots(manifest.collection.pin_published_roots);
        let caps = HostCapabilities::new(
            ctx.clock_arc(),
            ctx.rng_source_arc(),
            ctx.tasks().child_group(),
            scoped_transport,
            ctx.store_arc(),
        );
        let host = Arc::new(Host::new(host_cfg, caps));
        if !ctx.register_handler(host.peer_handler()) {
            return Err(RunError::new(format!(
                "failed to register PeerHandler for honest host {}",
                ctx.host_id()
            )));
        }
        host.start().map_err(|err| {
            RunError::new(format!(
                "failed to start honest host {}: {err}",
                ctx.host_id()
            ))
        })?;
        honest_hosts.push(host);
    }

    let mut hostile_hosts: Vec<Arc<Host>> = Vec::with_capacity(hostile_contexts.len());
    for ctx in &hostile_contexts {
        let host_cfg = CoreHostConfig::new(ctx.peer_id().clone());
        let caps = HostCapabilities::new(
            ctx.clock_arc(),
            ctx.rng_source_arc(),
            ctx.tasks().child_group(),
            ctx.transport_arc(),
            ctx.store_arc(),
        );
        let host = Arc::new(Host::new(host_cfg, caps));
        if !ctx.register_handler(host.peer_handler()) {
            return Err(RunError::new(format!(
                "failed to register PeerHandler for hostile host {}",
                ctx.host_id()
            )));
        }
        host.start().map_err(|err| {
            RunError::new(format!(
                "failed to start hostile host {}: {err}",
                ctx.host_id()
            ))
        })?;
        hostile_hosts.push(host);
    }

    // Build and publish Stage 1 library collection at t = 0 on primary publisher.
    let fixture = build_collection_fixture(manifest);
    let primary_pub_idx = manifest.collection.publisher_hosts[0];
    let primary_pub = Arc::clone(&honest_hosts[primary_pub_idx]);

    let (publish_options, envelope_resolvers) = match manifest.collection.publish_mode {
        FixturePublishMode::Public => (
            CollectionPublishOptions::public()
                .with_page_compression(manifest.collection.page_compression)
                .with_pin_roots(manifest.collection.pin_published_roots),
            None,
        ),
        FixturePublishMode::Keyed => (
            CollectionPublishOptions::keyed()
                .with_page_compression(manifest.collection.page_compression)
                .with_pin_roots(manifest.collection.pin_published_roots),
            None,
        ),
        FixturePublishMode::KeyedEnvelope => {
            let mut key_rng = sim.scenario_rng().derive_chacha("access-envelope-keys");
            let mut recipient_keys = Vec::with_capacity(honest_count);
            let mut resolvers = BTreeMap::new();
            for idx in 0..honest_count {
                let key = ObjectKey::from_array(key_rng.fill_array::<32>());
                recipient_keys.push(key.clone());
                resolvers.insert(idx, Arc::new(DraftAccessGrantResolver::new(key)));
            }
            let spec = PublishAccessEnvelope::for_draft_recipients(recipient_keys);
            (
                CollectionPublishOptions::keyed_with_envelope(spec)
                    .with_page_compression(manifest.collection.page_compression)
                    .with_pin_roots(manifest.collection.pin_published_roots),
                Some(resolvers),
            )
        }
    };

    let draft_for_pub = fixture.draft.clone();
    let published: PublishedCollection = sim
        .block_on(async move {
            publish_collection(&primary_pub, &draft_for_pub, &publish_options).await
        })?
        .map_err(|err| {
            RunError::new(format!(
                "primary publisher host-{primary_pub_idx} failed to publish collection: {err}"
            ))
        })?;

    let primary_store = sim.host_store(honest_ids[primary_pub_idx])?;
    let published_objects: Vec<(Cid, Arc<[u8]>)> = primary_store
        .durable_object_cids()
        .into_iter()
        .map(|cid| {
            let raw = primary_store
                .get_durable_object(&cid)
                .expect("published durable object must exist");
            (cid, raw)
        })
        .collect();

    let mut root_cids_to_pin = vec![published.root_ref.cid().clone()];
    if let Some(env) = &published.access_envelope {
        root_cids_to_pin.push(env.cid.clone());
    }

    // Seed any additional honest initial holders (extra publishers / replicas).
    for &holder_idx in &holder_indices {
        if holder_idx == primary_pub_idx {
            continue;
        }
        let store = sim.host_store(honest_ids[holder_idx])?;
        let objects = published_objects.clone();
        let pins = if manifest.collection.pin_published_roots {
            root_cids_to_pin.clone()
        } else {
            Vec::new()
        };
        sim.block_on(async move { seed_store_objects(&store, &objects, &pins).await })?
            .map_err(|err| {
                RunError::new(format!(
                    "failed to seed initial replica host-{holder_idx}: {err}"
                ))
            })?;
    }

    // Optionally pre-seed cold readers with root object(s) only (ADR 0008).
    if manifest.hosts.reader_initial_cache == ReaderInitialCache::RootOnly {
        let root_objects: Vec<(Cid, Arc<[u8]>)> = root_cids_to_pin
            .iter()
            .filter_map(|cid| {
                primary_store
                    .get_durable_object(cid)
                    .map(|raw| (cid.clone(), raw))
            })
            .collect();
        for (idx, &host_id) in honest_ids.iter().enumerate() {
            if holder_indices.contains(&idx) {
                continue;
            }
            let store = sim.host_store(host_id)?;
            let objects = root_objects.clone();
            sim.block_on(async move { seed_store_objects(&store, &objects, &[]).await })?
                .map_err(|err| {
                    RunError::new(format!(
                        "failed to pre-seed root cache on honest host-{idx}: {err}"
                    ))
                })?;
        }
    }

    // Seed hostile peers needing real objects (e.g. corrupt_bytes) and install
    // persistent fault actions on OP_GET_OBJECT.
    for inst in &hostile_instances {
        let group = &manifest.hostile_peers[inst.group_index];
        if group.behavior.needs_seeded_objects() {
            let store = sim.host_store(inst.host_id)?;
            let objects = published_objects.clone();
            sim.block_on(async move { seed_store_objects(&store, &objects, &[]).await })?
                .map_err(|err| {
                    RunError::new(format!(
                        "failed to seed hostile peer {} (increase hostile_peers.storage_budget_bytes): {err}",
                        inst.host_id
                    ))
                })?;
        }
        sim.set_persistent_fault(
            None,
            Some(inst.host_id),
            Some(OP_GET_OBJECT),
            group.behavior.to_fault_action(),
        );
    }

    // Snapshot initially pinned CIDs and objects on every honest host to verify
    // ADR 0008's `pinned_eviction_count == 0` invariant at t_end.
    let mut initial_pinned_cids: BTreeMap<HostId, BTreeSet<Cid>> = BTreeMap::new();
    let mut initial_pinned_objects: BTreeMap<HostId, BTreeSet<Cid>> = BTreeMap::new();
    for &host_id in &honest_ids {
        let store = sim.host_store(host_id)?;
        let pins = store.durable_pinned_cids();
        let present: BTreeSet<Cid> = pins
            .iter()
            .filter(|cid| store.contains_durable_object(cid))
            .cloned()
            .collect();
        initial_pinned_cids.insert(host_id, pins);
        initial_pinned_objects.insert(host_id, present);
    }

    let read_root = match (envelope_resolvers, &published.access_envelope) {
        (Some(resolvers), Some(env)) => ReadRootHandle::ViaEnvelope {
            envelope_cid: env.cid.clone(),
            resolvers: Arc::new(resolvers),
        },
        _ => ReadRootHandle::Direct(published.root_ref.clone()),
    };

    let expected_pages = Arc::new(fixture.expected_pages);
    let expected_root_cid = published.root_ref.cid().clone();
    let expected_book_cids: Arc<BTreeMap<String, Cid>> = Arc::new(
        published
            .book_refs
            .iter()
            .map(|(k, v)| (k.clone(), v.cid().clone()))
            .collect(),
    );
    let expected_page_cids: Arc<BTreeMap<(String, u64), Cid>> = Arc::new(
        published
            .page_refs
            .iter()
            .flat_map(|(book, pages)| {
                pages
                    .iter()
                    .map(move |(&num, obj_ref)| ((book.clone(), num), obj_ref.cid().clone()))
            })
            .collect(),
    );

    // Materialize deterministic reader workload and schedule actions.
    let (scheduled_reads, excluded_warmup_attempts, excluded_tail_attempts) =
        materialize_workload(manifest, &sim);

    let completed_queue: Arc<Mutex<VecDeque<CompletedReadEvent>>> =
        Arc::new(Mutex::new(VecDeque::new()));
    let accumulator = Arc::new(Mutex::new(OpeningSpeedAccumulator::default()));
    let tail_cancel = CancellationToken::new();

    let t_read_max = manifest.windows.read_timeout;
    let t_end_ns = manifest.windows.t_end_ns();

    for item in scheduled_reads {
        let reader_host = Arc::clone(&honest_hosts[item.reader_index]);
        let root_target = read_root.for_reader(item.reader_index);
        let expected_pages = Arc::clone(&expected_pages);
        let expected_root_cid = expected_root_cid.clone();
        let expected_book_cids = Arc::clone(&expected_book_cids);
        let expected_page_cids = Arc::clone(&expected_page_cids);
        let completed_queue = Arc::clone(&completed_queue);
        let accumulator = Arc::clone(&accumulator);
        let tail_cancel_child = tail_cancel.child_token();

        sim.schedule_action_at(InstantNs::from_nanos(item.at_ns), move |sim| {
            if item.eligible {
                let mut acc = accumulator.lock().expect("accumulator lock poisoned");
                acc.eligible_read_attempts = acc.eligible_read_attempts.saturating_add(1);
                acc.pending_eligible_reads = acc.pending_eligible_reads.saturating_add(1);
            }

            let book_title = item.book;
            let page_num = item.page;
            let eligible = item.eligible;

            let _ = sim.spawn_scenario(async move {
                let clock = Arc::clone(reader_host.clock());
                let start_ns = clock.now().as_nanos();
                let attempt_wire = OutboundWireCounter::new();

                let deadline_dur = if eligible {
                    t_read_max
                } else {
                    let remaining = t_end_ns.saturating_sub(start_ns);
                    DurationNs::from_nanos(t_read_max.as_nanos().min(remaining))
                };

                let read_cancel = if eligible {
                    CancellationToken::new()
                } else {
                    tail_cancel_child
                };

                let read_result = match &root_target {
                    ReadRootTarget::Direct(root_ref) => {
                        let inner_read = pin!(read_page_with_cancel(
                            &reader_host,
                            root_ref,
                            &book_title,
                            page_num,
                            read_cancel.clone(),
                        ));
                        let mut read_fut =
                            pin!(WithWireCounter::new(attempt_wire.clone(), inner_read,));
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    }
                    ReadRootTarget::ViaEnvelope {
                        envelope_cid,
                        resolver,
                    } => {
                        let inner_read = pin!(read_page_via_envelope_with_cancel(
                            &reader_host,
                            envelope_cid,
                            resolver.as_ref(),
                            &book_title,
                            page_num,
                            read_cancel.clone(),
                        ));
                        let mut read_fut =
                            pin!(WithWireCounter::new(attempt_wire.clone(), inner_read,));
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    }
                };

                let end_ns = clock.now().as_nanos();
                let ttfp_ns = end_ns.saturating_sub(start_ns);
                let wire_bytes = attempt_wire.total_wire_bytes();

                let outcome = match read_result {
                    Ok(page_outcome) => {
                        let key = (book_title.clone(), page_num);
                        let content_matches_truth = expected_pages
                            .get(&key)
                            .is_some_and(|truth| truth.as_slice() == page_outcome.bytes());
                        let cids_match_truth = page_outcome.root_cid == expected_root_cid
                            && expected_book_cids
                                .get(&book_title)
                                .is_some_and(|cid| cid == &page_outcome.book_cid)
                            && expected_page_cids
                                .get(&key)
                                .is_some_and(|cid| cid == &page_outcome.page_cid);
                        ReadAttemptOutcome::Verified {
                            plaintext_bytes: page_outcome.bytes().len() as u64,
                            remote_fetches: page_outcome.telemetry.remote_fetches,
                            content_matches_truth,
                            cids_match_truth,
                            corrupt_rejections: page_outcome.telemetry.corrupt_rejections,
                        }
                    }
                    Err(err) => {
                        let telemetry: ReadTelemetry = *err.telemetry();
                        let local_corrupt = matches!(
                            err,
                            DagTraversalError::Read {
                                source: ReadError::LocalStore {
                                    source: LocalStoreError::CorruptLocalData(_),
                                    ..
                                },
                                ..
                            } | DagTraversalError::AccessEnvelope(ReadError::LocalStore {
                                source: LocalStoreError::CorruptLocalData(_),
                                ..
                            })
                        );
                        ReadAttemptOutcome::Failed {
                            remote_fetches: telemetry.remote_fetches,
                            corrupt_rejections: telemetry.corrupt_rejections,
                            local_corrupt,
                        }
                    }
                };

                completed_queue
                    .lock()
                    .expect("completed read queue lock poisoned")
                    .push_back(CompletedReadEvent {
                        eligible,
                        ttfp_ns,
                        wire_bytes,
                        outcome,
                    });
            });
        })?;
    }

    // Run simulation up to exact t_end, then cancel any tail-ineligible reads
    // still in flight and settle.
    let t_end = InstantNs::from_nanos(t_end_ns);
    sim.run_until(t_end)?;
    {
        let mut acc = accumulator.lock().expect("accumulator lock poisoned");
        drain_completed_reads(&completed_queue, &mut acc);
    }

    tail_cancel.cancel();
    sim.run_until_stalled()?;
    {
        let mut acc = accumulator.lock().expect("accumulator lock poisoned");
        drain_completed_reads(&completed_queue, &mut acc);
    }

    // Capture canonical trace fingerprint and event count at exact t_end.
    let trace_fingerprint = sim.trace_fingerprint().to_hex();
    let trace_events = sim.trace_len();

    // Keep hostile_hosts alive through the simulation run.
    drop(hostile_hosts);

    // Aggregate total honest network telemetry.
    let mut total_honest_tx_bytes = 0u64;
    let mut total_honest_rx_bytes = 0u64;
    let mut total_honest_requests_sent = 0u64;
    for &host_id in &honest_ids {
        let tel = sim.host_network_telemetry(host_id)?;
        total_honest_tx_bytes = total_honest_tx_bytes.saturating_add(tel.tx_bytes);
        total_honest_rx_bytes = total_honest_rx_bytes.saturating_add(tel.rx_bytes);
        total_honest_requests_sent = total_honest_requests_sent.saturating_add(tel.requests_sent);
    }

    // Verify zero-tolerance ADR 0008 safety invariants across all honest hosts.
    let acc = accumulator.lock().expect("accumulator lock poisoned");
    if acc.pending_eligible_reads != 0 {
        return Err(RunError::new(format!(
            "internal error: {} eligible read(s) did not terminate by t_end",
            acc.pending_eligible_reads
        )));
    }

    let mut corrupt_accepted_count = acc.corrupt_accepted_from_reads;
    let mut storage_budget_violations = 0u64;
    let mut pinned_eviction_count = 0u64;
    let mut max_honest_durable_bytes = 0u64;
    let mut honest_host_checks = Vec::with_capacity(honest_count);

    for &host_id in &honest_ids {
        let store = sim.host_store(host_id)?;
        let usage = store.usage_snapshot();
        let durable_bytes = usage.durable_bytes();
        let live_bytes = usage.live_bytes();
        let within_budget = usage.is_within_budget() && durable_bytes <= usage.budget_bytes;
        if !within_budget {
            storage_budget_violations = storage_budget_violations.saturating_add(1);
        }
        max_honest_durable_bytes = max_honest_durable_bytes.max(durable_bytes);

        let durable_pins = store.durable_pinned_cids();
        let live_cids = store.live_object_cids();
        let mut host_pinned_evictions = 0u64;
        if let Some(expected_pins) = initial_pinned_cids.get(&host_id) {
            let expected_present = initial_pinned_objects
                .get(&host_id)
                .expect("present pin set recorded");
            for pin_cid in expected_pins {
                let pin_intact = durable_pins.contains(pin_cid);
                let object_intact = !expected_present.contains(pin_cid)
                    || (store.contains_durable_object(pin_cid) && live_cids.contains(pin_cid));
                if !pin_intact || !object_intact {
                    host_pinned_evictions = host_pinned_evictions.saturating_add(1);
                }
            }
        }
        pinned_eviction_count = pinned_eviction_count.saturating_add(host_pinned_evictions);

        // Independently verify every durable and volatile live object stored on
        // this honest host against its CID.
        let durable_cids = store.durable_object_cids();
        for cid in &durable_cids {
            match store.get_durable_object(cid) {
                Some(raw) if cid.verify_raw_bytes(&raw).is_ok() => {}
                _ => {
                    corrupt_accepted_count = corrupt_accepted_count.saturating_add(1);
                }
            }
        }
        let volatile_only_cids: Vec<Cid> = live_cids.difference(&durable_cids).cloned().collect();
        if !volatile_only_cids.is_empty() {
            let store_for_check = store.clone();
            let volatile_corrupt = sim.block_on(async move {
                let mut bad = 0u64;
                for cid in &volatile_only_cids {
                    match store_for_check.get_object(cid).await {
                        Ok(raw) if cid.verify_raw_bytes(&raw).is_ok() => {}
                        _ => bad = bad.saturating_add(1),
                    }
                }
                bad
            })?;
            corrupt_accepted_count = corrupt_accepted_count.saturating_add(volatile_corrupt);
        }

        honest_host_checks.push(HonestHostStorageCheck {
            host_id: host_id.as_u64(),
            durable_bytes,
            live_bytes,
            budget_bytes: usage.budget_bytes,
            within_budget,
            pinned_count: usage.pinned_count,
            pinned_evictions: host_pinned_evictions,
        });
    }

    let opening_speed = SeedOpeningSpeed::from_raw(
        acc.eligible_read_attempts,
        acc.verified_complete_reads,
        acc.completed_remote_reads,
        acc.local_only_reads,
        excluded_warmup_attempts,
        excluded_tail_attempts,
        acc.corrupt_rejections,
        acc.ttfp_samples_ns.clone(),
        acc.total_honest_read_wire_bytes,
        acc.verified_useful_read_bytes,
        acc.total_remote_fetches,
    );

    let safety = SeedSafetyInvariants {
        corrupt_accepted_count,
        storage_budget_violations,
        pinned_eviction_count,
        max_honest_durable_bytes,
        honest_host_checks,
    };

    Ok(SeedRunResult {
        seed,
        trace_fingerprint,
        trace_events,
        opening_speed,
        safety,
        total_honest_tx_bytes,
        total_honest_rx_bytes,
        total_honest_requests_sent,
    })
}

async fn seed_store_objects(
    store: &impl LocalStore,
    objects: &[(Cid, Arc<[u8]>)],
    pins: &[Cid],
) -> Result<(), LocalStoreError> {
    for (cid, raw) in objects {
        store.put_object(cid, Arc::clone(raw)).await?;
    }
    for cid in pins {
        store.pin_object(cid).await?;
    }
    store.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use collective_sim::{LinkProfile, SimFaultAction, gbps, mbps, serialized_bytes_in};
    use collective_transport::{PeerContext, PeerHandler};

    fn test_direct_profile() -> LinkProfileConfig {
        LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_cohort": "slow",
                "cohorts": {
                    "fiber": { "preset": "institutional_fiber" },
                    "slow": {
                        "downlink_bps": 1000000,
                        "uplink_bps": 1000000,
                        "base_rtt_ms": 200,
                        "max_jitter_ms": 0
                    }
                }
            }"#,
        )
        .expect("valid test profile")
    }

    #[test]
    fn overlapping_warmup_and_tail_reads_do_not_pollute_eligible_wire_bytes() {
        let profile = test_direct_profile();
        // With 200ms base RTT per object (2 remote fetches = ~400+ ms per read):
        // - Warmup read starts at 900ms (< t_warm = 1000ms) and finishes AFTER
        //   the eligible read starts at 1000ms.
        // - Eligible read starts at 1000ms and finishes around ~1450ms.
        // - Tail read starts at 1100ms (> t_end - T_read_max = 1050ms) and
        //   transfers bytes BEFORE the eligible read finishes.
        let baseline_manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "overlap-baseline",
                "windows": {
                    "warmup_ms": 1000,
                    "measurement_ms": 1050,
                    "read_timeout_ms": 1000
                },
                "hosts": {
                    "count": 2,
                    "storage_budget_bytes": 1048576,
                    "cohorts": [
                        { "cohort": "fiber", "count": 1 },
                        { "cohort": "slow", "count": 1 }
                    ],
                    "cache_policy": "disabled",
                    "peer_order": "configured",
                    "request_timeout_ms": 900,
                    "max_retries_per_peer": 0
                },
                "collection": {
                    "books": [{ "title": "Town History", "page_count": 3, "page_bytes": 4096 }],
                    "publisher_hosts": [0]
                },
                "workload": {
                    "requests": [
                        { "at_ms": 1000, "reader_host": 1, "book": "Town History", "page": 2 }
                    ]
                }
            }"#,
        )
        .expect("valid baseline manifest");

        let overlapping_manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "overlap-with-excluded",
                "windows": {
                    "warmup_ms": 1000,
                    "measurement_ms": 1050,
                    "read_timeout_ms": 1000
                },
                "hosts": {
                    "count": 2,
                    "storage_budget_bytes": 1048576,
                    "cohorts": [
                        { "cohort": "fiber", "count": 1 },
                        { "cohort": "slow", "count": 1 }
                    ],
                    "cache_policy": "disabled",
                    "peer_order": "configured",
                    "request_timeout_ms": 900,
                    "max_retries_per_peer": 0
                },
                "collection": {
                    "books": [{ "title": "Town History", "page_count": 3, "page_bytes": 4096 }],
                    "publisher_hosts": [0]
                },
                "workload": {
                    "requests": [
                        { "at_ms": 900,  "reader_host": 1, "book": "Town History", "page": 1 },
                        { "at_ms": 1000, "reader_host": 1, "book": "Town History", "page": 2 },
                        { "at_ms": 1100, "reader_host": 1, "book": "Town History", "page": 3 }
                    ]
                }
            }"#,
        )
        .expect("valid overlapping manifest");

        let baseline = run_single_seed(&baseline_manifest, &profile, 11).expect("baseline run");
        let overlapping =
            run_single_seed(&overlapping_manifest, &profile, 11).expect("overlapping run");

        assert_eq!(baseline.opening_speed.eligible_read_attempts, 1);
        assert_eq!(baseline.opening_speed.verified_complete_reads, 1);
        assert_eq!(overlapping.opening_speed.eligible_read_attempts, 1);
        assert_eq!(overlapping.opening_speed.verified_complete_reads, 1);
        assert_eq!(overlapping.opening_speed.excluded_warmup_attempts, 1);
        assert_eq!(overlapping.opening_speed.excluded_tail_attempts, 1);

        // Excluded warmup and tail reads genuinely sent wire traffic...
        assert!(
            overlapping.total_honest_tx_bytes + overlapping.total_honest_rx_bytes
                > baseline.total_honest_tx_bytes + baseline.total_honest_rx_bytes
        );
        // ...yet eligible read wire bytes and plaintext bytes remain exact!
        assert_eq!(
            overlapping.opening_speed.total_honest_read_wire_bytes,
            baseline.opening_speed.total_honest_read_wire_bytes,
            "overlapping warmup/tail reads must not inflate eligible wire bytes"
        );
        assert_eq!(
            overlapping.opening_speed.verified_useful_read_bytes,
            baseline.opening_speed.verified_useful_read_bytes
        );
    }

    struct FixedBytesHandler(Bytes);

    impl PeerHandler for FixedBytesHandler {
        fn handle_request<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
            let body = self.0.clone();
            Box::pin(async move { Ok(body) })
        }

        fn handle_stream<'a>(
            &'a self,
            _ctx: &'a PeerContext,
            _op: OperationId,
            _payload: Bytes,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            Box::pin(async move { Err(TransportError::NotFound) })
        }
    }

    #[test]
    fn exact_wire_accounting_with_inbound_serving_oversized_prefail_and_cancellation() {
        let mut sim = Simulator::with_seed(99);
        // 15 Mbps uplink, 1 Gbps downlink, 10 ms RTT (5 ms each leg), zero jitter.
        let link = LinkProfile::new(gbps(1), mbps(15), DurationNs::from_millis(10));
        let server = sim
            .add_host(SimHostConfig::new(8192).with_link_profile(link))
            .unwrap();
        let reader = sim
            .add_host(SimHostConfig::new(8192).with_link_profile(link))
            .unwrap();
        let inbound_peer = sim
            .add_host(SimHostConfig::new(8192).with_link_profile(link))
            .unwrap();

        server.register_handler(Arc::new(FixedBytesHandler(Bytes::from(vec![0x11u8; 512]))));
        reader.register_handler(Arc::new(FixedBytesHandler(Bytes::from(vec![
            0x22u8;
            3_000
        ]))));

        let scoped_transport = AttemptScopedTransport::new(reader.transport().clone());
        let server_peer = server.peer_id().clone();
        let reader_peer = reader.peer_id().clone();
        let reader_id = reader.host_id();
        let server_id = server.host_id();

        // Reader serves an inbound request so requests_received > 0.
        let served = sim
            .block_on({
                let t = inbound_peer.transport().clone();
                let p = reader_peer.clone();
                async move {
                    t.request(
                        &p,
                        OP_GET_OBJECT,
                        Bytes::from(vec![0xAAu8; 250]),
                        CallOptions::default(),
                    )
                    .await
                }
            })
            .unwrap()
            .unwrap();
        assert_eq!(served.len(), 3_000);
        assert_eq!(
            sim.host_network_telemetry(reader_id)
                .unwrap()
                .requests_received,
            1
        );

        // 1. Oversized response while concurrently serving an inbound request on the same reader.
        sim.inject_next_fault(
            Some(reader_id),
            Some(server_id),
            Some(OP_GET_OBJECT),
            SimFaultAction::oversized(512),
        );
        let inbound_done = Arc::new(Mutex::new(None));
        inbound_peer
            .spawn({
                let t_in = inbound_peer.transport().clone();
                let p_in = reader_peer;
                let slot = Arc::clone(&inbound_done);
                async move {
                    let res = t_in
                        .request(
                            &p_in,
                            OP_GET_OBJECT,
                            Bytes::from(vec![2u8; 100]),
                            CallOptions::default(),
                        )
                        .await;
                    *slot.lock().unwrap() = Some(res);
                }
            })
            .unwrap();
        let c_oversized = OutboundWireCounter::new();
        let out_res = sim
            .block_on({
                let p_out = server_peer.clone();
                let c = c_oversized.clone();
                async move {
                    WithWireCounter::new(
                        c,
                        pin!(scoped_transport.request(
                            &p_out,
                            OP_GET_OBJECT,
                            Bytes::from(vec![1u8; 48]),
                            CallOptions::default().with_max_response_bytes(256),
                        )),
                    )
                    .await
                }
            })
            .unwrap();
        sim.run_until_idle().unwrap();
        assert_eq!(out_res, Err(TransportError::MalformedResponse));
        assert_eq!(
            inbound_done
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .as_ref()
                .unwrap()
                .len(),
            3_000
        );
        assert_eq!(
            sim.host_network_telemetry(reader_id)
                .unwrap()
                .requests_received,
            2
        );
        assert_eq!(c_oversized.tx_bytes(), 48);
        assert_eq!(c_oversized.rx_bytes(), 257);
        assert_eq!(c_oversized.total_wire_bytes(), 48 + 257);

        // 2. Pre-transmission injected Fail(NotFound) charges 0 bytes.
        sim.inject_next_fault(
            Some(reader_id),
            Some(server_id),
            Some(OP_GET_OBJECT),
            SimFaultAction::Fail(TransportError::NotFound),
        );
        let c_prefail = OutboundWireCounter::new();
        let tel_before = sim.host_network_telemetry(reader_id).unwrap();
        let scoped_transport2 = AttemptScopedTransport::new(reader.transport().clone());
        let prefail_res = sim
            .block_on({
                let p = server_peer.clone();
                let c = c_prefail.clone();
                async move {
                    WithWireCounter::new(
                        c,
                        pin!(scoped_transport2.request(
                            &p,
                            OP_GET_OBJECT,
                            Bytes::from(vec![3u8; 48]),
                            CallOptions::default(),
                        )),
                    )
                    .await
                }
            })
            .unwrap();
        assert_eq!(prefail_res, Err(TransportError::NotFound));
        let tel_after = sim.host_network_telemetry(reader_id).unwrap();
        assert_eq!(c_prefail.total_wire_bytes(), 0);
        assert_eq!(
            tel_after.total_wire_bytes() - tel_before.total_wire_bytes(),
            0
        );

        // 3. Cancellation / drop mid-transfer records exact partial bytes.
        let c_cancel = OutboundWireCounter::new();
        let tel_before = sim.host_network_telemetry(reader_id).unwrap();
        let scoped_transport3 = AttemptScopedTransport::new(reader.transport().clone());
        let clock = reader.clock().clone();
        let payload_len = 60_000usize; // 32 ms on 15 Mbps uplink (within 64 KiB cap)
        sim.block_on({
            let p = server_peer;
            let c = c_cancel.clone();
            async move {
                let inner_req = pin!(scoped_transport3.request(
                    &p,
                    OP_GET_OBJECT,
                    Bytes::from(vec![4u8; payload_len]),
                    CallOptions::default(),
                ));
                let req = pin!(WithWireCounter::new(c, inner_req));
                let sleep = pin!(clock.sleep(DurationNs::from_millis(16)));
                let _ = select_biased(sleep, req).await;
            }
        })
        .unwrap();
        let tel_after = sim.host_network_telemetry(reader_id).unwrap();
        let expected_partial =
            serialized_bytes_in(DurationNs::from_millis(16), mbps(15), payload_len as u64);
        assert!(expected_partial > 0 && expected_partial < payload_len as u64);
        assert_eq!(c_cancel.tx_bytes(), expected_partial);
        assert_eq!(c_cancel.rx_bytes(), 0);
        assert_eq!(
            c_cancel.total_wire_bytes(),
            tel_after.total_wire_bytes() - tel_before.total_wire_bytes()
        );
    }

    #[test]
    fn excluded_warmup_and_tail_corrupt_reads_fail_safety_without_altering_opening_speed() {
        let mut acc = OpeningSpeedAccumulator {
            eligible_read_attempts: 1,
            pending_eligible_reads: 1,
            ..OpeningSpeedAccumulator::default()
        };

        // 1. Valid eligible remote read.
        acc.record_completed(CompletedReadEvent {
            eligible: true,
            ttfp_ns: 25_000_000,
            wire_bytes: 5_000,
            outcome: ReadAttemptOutcome::Verified {
                plaintext_bytes: 4_096,
                remote_fetches: 2,
                content_matches_truth: true,
                cids_match_truth: true,
                corrupt_rejections: 0,
            },
        });

        // 2. Excluded warmup read returning mismatched plaintext bytes.
        acc.record_completed(CompletedReadEvent {
            eligible: false,
            ttfp_ns: 10_000_000,
            wire_bytes: 4_500,
            outcome: ReadAttemptOutcome::Verified {
                plaintext_bytes: 4_096,
                remote_fetches: 2,
                content_matches_truth: false,
                cids_match_truth: true,
                corrupt_rejections: 1,
            },
        });

        // 3. Excluded tail read returning mismatched verified CID path.
        acc.record_completed(CompletedReadEvent {
            eligible: false,
            ttfp_ns: 15_000_000,
            wire_bytes: 4_600,
            outcome: ReadAttemptOutcome::Verified {
                plaintext_bytes: 4_096,
                remote_fetches: 2,
                content_matches_truth: true,
                cids_match_truth: false,
                corrupt_rejections: 2,
            },
        });

        // 4. Excluded read observing local store corruption.
        acc.record_completed(CompletedReadEvent {
            eligible: false,
            ttfp_ns: 5_000_000,
            wire_bytes: 0,
            outcome: ReadAttemptOutcome::Failed {
                remote_fetches: 1,
                corrupt_rejections: 1,
                local_corrupt: true,
            },
        });

        // Safety invariant MUST fail with all 3 corrupt outcomes counted.
        assert_eq!(acc.corrupt_accepted_from_reads, 3);
        let safety = SeedSafetyInvariants {
            corrupt_accepted_count: acc.corrupt_accepted_from_reads,
            storage_budget_violations: 0,
            pinned_eviction_count: 0,
            max_honest_durable_bytes: 0,
            honest_host_checks: Vec::new(),
        };
        assert!(!safety.all_passed());

        // Opening Speed counters remain strictly scoped to the single eligible read.
        assert_eq!(acc.eligible_read_attempts, 1);
        assert_eq!(acc.pending_eligible_reads, 0);
        assert_eq!(acc.verified_complete_reads, 1);
        assert_eq!(acc.completed_remote_reads, 1);
        assert_eq!(acc.local_only_reads, 0);
        assert_eq!(acc.corrupt_rejections, 0);
        assert_eq!(acc.ttfp_samples_ns, vec![25_000_000]);
        assert_eq!(acc.total_honest_read_wire_bytes, 5_000);
        assert_eq!(acc.verified_useful_read_bytes, 4_096);
        assert_eq!(acc.total_remote_fetches, 2);
    }

    #[test]
    fn cold_reader_root_only_vs_empty_fetches_exact_six_vs_nine_objects() {
        let profile = test_direct_profile();
        let make_manifest = |initial_cache_field: &str| {
            ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "cold-reader-exact-fetches",
                    "windows": {{
                        "warmup_ms": 500,
                        "measurement_ms": 15000,
                        "read_timeout_ms": 4000
                    }},
                    "hosts": {{
                        "count": 3,
                        "storage_budget_bytes": 10485760,
                        "cohorts": [
                            {{ "cohort": "fiber", "count": 1 }},
                            {{ "cohort": "slow", "count": 2 }}
                        ],
                        "cache_policy": "disabled",
                        {initial_cache_field}
                        "peer_order": "configured",
                        "request_timeout_ms": 2000,
                        "max_retries_per_peer": 0
                    }},
                    "collection": {{
                        "books": [
                            {{
                                "title": "Town History",
                                "page_count": 10,
                                "page_bytes": 4096,
                                "pages": {{
                                    "7": "Page 7: Oak Branch Library was founded in 1890 along the riverfront and archived the regional civic chronicles."
                                }}
                            }}
                        ],
                        "publish_mode": "public",
                        "pin_published_roots": true,
                        "publisher_hosts": [0]
                    }},
                    "workload": {{
                        "requests": [
                            {{ "at_ms": 500, "reader_host": 1, "book": "Town History", "page": 7 }},
                            {{ "at_ms": 2000, "reader_host": 1, "book": "Town History", "page": 3 }},
                            {{ "at_ms": 4000, "reader_host": 2, "book": "Town History", "page": 7 }}
                        ]
                    }}
                }}"#
            ))
            .expect("valid cold-reader manifest")
        };

        let root_only = run_single_seed(&make_manifest(""), &profile, 1000).expect("root_only run");
        let empty = run_single_seed(
            &make_manifest(r#""reader_initial_cache": "empty","#),
            &profile,
            1000,
        )
        .expect("empty run");

        // ADR 0008 default cold reader (`root_only`) holds trusted root R locally
        // and performs exactly 2 remote object fetches (B, P) per read => 6 total.
        assert_eq!(root_only.opening_speed.verified_complete_reads, 3);
        assert_eq!(root_only.opening_speed.total_remote_fetches, 6);
        assert_eq!(root_only.total_honest_requests_sent, 6);

        // Explicit `empty` starts with zero objects locally and performs exactly
        // 3 remote object fetches (R, B, P) per read => 9 total.
        assert_eq!(empty.opening_speed.verified_complete_reads, 3);
        assert_eq!(empty.opening_speed.total_remote_fetches, 9);
        assert_eq!(empty.total_honest_requests_sent, 9);
    }

    #[test]
    fn keyed_envelope_scheduled_reads_share_resolver_storage() {
        let mut resolvers = BTreeMap::new();
        for idx in 0..8usize {
            let mut key_bytes = [0u8; 32];
            key_bytes[0] = idx as u8;
            resolvers.insert(
                idx,
                Arc::new(DraftAccessGrantResolver::new(ObjectKey::from_array(
                    key_bytes,
                ))),
            );
        }
        let shared_map = Arc::new(resolvers);
        let handle = ReadRootHandle::ViaEnvelope {
            envelope_cid: Cid::from_draft_sha256(b"test-envelope"),
            resolvers: Arc::clone(&shared_map),
        };

        // Cloning the handle shares the underlying resolver map via Arc.
        let cloned_handle = handle.clone();
        match (&handle, &cloned_handle) {
            (
                ReadRootHandle::ViaEnvelope { resolvers: a, .. },
                ReadRootHandle::ViaEnvelope { resolvers: b, .. },
            ) => assert!(Arc::ptr_eq(a, b)),
            _ => panic!("expected ViaEnvelope handle"),
        }

        // Scheduling many reads for the same reader captures only that reader's
        // shared Arc<DraftAccessGrantResolver> without duplicating the map.
        let mut targets = Vec::new();
        for _ in 0..32 {
            targets.push(handle.for_reader(3));
        }
        let expected_resolver = &shared_map[&3];
        for target in &targets {
            match target {
                ReadRootTarget::ViaEnvelope { resolver, .. } => {
                    assert!(Arc::ptr_eq(resolver, expected_resolver));
                }
                ReadRootTarget::Direct(_) => panic!("expected ViaEnvelope target"),
            }
        }
        // Only the original handle, cloned_handle, and shared_map hold the BTreeMap.
        assert_eq!(Arc::strong_count(&shared_map), 3);
    }
}
