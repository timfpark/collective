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
    DagNode, DagNodeEdit, DagTraversalError, DraftAccessGrantResolver, EditDiff, EditOptions, Host,
    HostCapabilities, HostConfig as CoreHostConfig, OP_GET_OBJECT, PublishAccessEnvelope,
    ReadError, ReadTelemetry, ReplicationConfig, RetireError, RetireOptions,
    decode_dag_node_object,
};
use collective_object::{
    Cid, FormatPolicy, ObjectBounds, ObjectKey, ObjectRef, decode_object_for_ref,
    verify_and_decode_envelope,
};
use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20Rng, Clock, DeterministicRng, DeterministicRngExt,
    DurationNs, Either, InstantNs, select_biased,
};
use collective_sim::{
    HostConfig as SimHostConfig, HostId, HostState, OutboundWireCounter, SimConfig, SimError,
    SimLocalStore, SimPeerTransport, Simulator,
};
use collective_storage::{LocalStore, LocalStoreError};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerId, PeerTransport, StreamOptions,
    TransportError,
};
use sha2::{Digest, Sha256};

use crate::config::{
    CollectionSpec, DatasetSpec, EditTargetSpec, FixturePublishMode, HostSelectionSpec,
    HostilePeerPlacement, LinkProfileConfig, LoadedLinkProfile, LoadedScenario, ReadTarget,
    ReaderInitialCache, ScenarioManifest, TargetSelection,
};
use crate::dag_workload::{
    dag_leaves_under_prefix, mutate_dag_leaf_payload, publish_synthetic_dag,
    read_dag_leaf_via_envelope_with_cancel, read_dag_leaf_with_cancel,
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
use crate::stage2::{
    ActiveEdition, EditionRetirementTelemetry, SamplingLocalStore, Stage2Observer,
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
                    && dup.safety == first.safety
                    && dup.stage2 == first.stage2;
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

fn build_collection_fixture(collection: &CollectionSpec) -> BuiltFixture {
    let mut draft = CollectionDraft::new();
    let mut expected_pages = BTreeMap::new();

    for book_spec in &collection.books {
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
    target: ReadTarget,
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
    let Some(workload) = &manifest.workload else {
        return (Vec::new(), 0, 0);
    };
    let mut workload_rng = sim.scenario_rng().derive_chacha("workload-schedule");
    let all_targets = manifest.dataset.all_read_targets();
    let mut items = Vec::new();
    let mut seq = 0u64;

    for req in &workload.requests {
        items.push(ScheduledRead {
            at_ns: req.at_ns,
            seq,
            reader_index: req.reader_host,
            target: req.target.clone(),
            eligible: manifest.windows.is_read_eligible(req.at_ns),
        });
        seq = seq.saturating_add(1);
    }

    if let Some(periodic) = &workload.periodic {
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
            items.push(ScheduledRead {
                at_ns,
                seq,
                reader_index,
                target: all_targets[target_idx].clone(),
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

    if let Some(random) = &workload.random {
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
            items.push(ScheduledRead {
                at_ns,
                seq,
                reader_index: random.reader_hosts[r_idx],
                target: all_targets[t_idx].clone(),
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
    let holder_indices = manifest.dataset.initial_holder_hosts();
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

    // Build Stage 2 observer holding read-only SimLocalStore and
    // SimPeerTransport handles for every honest host.
    let honest_stores_map: BTreeMap<HostId, SimLocalStore> = honest_contexts
        .iter()
        .map(|ctx| (ctx.host_id(), ctx.store().clone()))
        .collect();
    let honest_transports_map: BTreeMap<HostId, SimPeerTransport> = honest_contexts
        .iter()
        .map(|ctx| (ctx.host_id(), ctx.transport().clone()))
        .collect();

    let replication_enabled = manifest.replication.as_ref().is_some_and(|r| r.enabled);
    let replication_participating: BTreeSet<usize> = manifest
        .replication
        .as_ref()
        .filter(|r| r.enabled)
        .map(|r| r.participating_hosts.iter().copied().collect())
        .unwrap_or_default();
    let effective_k_target = manifest.effective_k_target();
    let warmup_convergence_deadline_ns = manifest
        .replication
        .as_ref()
        .map_or(manifest.windows.t_warm_ns(), |r| {
            r.warmup_convergence_window.as_nanos()
        });

    let observer = Stage2Observer::new(
        honest_stores_map,
        honest_transports_map,
        replication_enabled,
        effective_k_target,
        warmup_convergence_deadline_ns,
    );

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
        let sampled_store: Arc<dyn LocalStore> = Arc::new(SamplingLocalStore::new(
            ctx.host_id(),
            ctx.store().clone(),
            ctx.clock_arc(),
            observer.clone(),
        ));
        let mut host_cfg = CoreHostConfig::new(ctx.peer_id().clone())
            .with_known_peers(ordered_known_peers.iter().cloned())
            .with_request_timeout(manifest.hosts.request_timeout)
            .with_max_retries_per_peer(manifest.hosts.max_retries_per_peer)
            .with_retry_backoff(
                manifest.hosts.retry_backoff_base,
                manifest.hosts.retry_backoff_max,
            )
            .with_cache_policy(spec.cache_policy)
            .with_peer_order(manifest.hosts.peer_order)
            .with_pin_published_roots(manifest.dataset.pin_published_roots());

        if let Some(rep) = &manifest.replication
            && rep.enabled
            && replication_participating.contains(&spec.index)
        {
            let volunteer_all =
                rep.volunteer_all_tracked_roots || rep.volunteer_hosts.contains(&spec.index);
            let rep_cfg = ReplicationConfig::new()
                .with_k_target(rep.k_target)
                .with_reconcile_interval(rep.reconcile_interval)
                .with_initial_jitter_max(rep.initial_jitter_max)
                .with_wake_jitter_max(rep.wake_jitter_max)
                .with_volunteer_all_tracked_roots(volunteer_all)
                .with_discover_roots_from_peers(rep.discover_roots_from_peers)
                .with_accept_announced_roots(rep.accept_announced_roots)
                .with_auto_track_published_roots(rep.auto_track_published_roots)
                .with_max_tracked_roots(rep.max_tracked_roots);
            host_cfg = host_cfg.with_replication(rep_cfg);
        }

        let caps = HostCapabilities::new(
            ctx.clock_arc(),
            ctx.rng_source_arc(),
            ctx.tasks().child_group(),
            scoped_transport,
            sampled_store,
        );
        let host = Arc::new(Host::new(host_cfg, caps));
        if !ctx.register_handler(host.peer_handler()) {
            return Err(RunError::new(format!(
                "failed to register PeerHandler for honest host {}",
                ctx.host_id()
            )));
        }
        if !replication_enabled {
            host.start().map_err(|err| {
                RunError::new(format!(
                    "failed to start honest host {}: {err}",
                    ctx.host_id()
                ))
            })?;
        }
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
        if !replication_enabled {
            host.start().map_err(|err| {
                RunError::new(format!(
                    "failed to start hostile host {}: {err}",
                    ctx.host_id()
                ))
            })?;
        }
        hostile_hosts.push(host);
    }

    // Prepare optional KeyedEnvelope recipient keys & resolvers (preserving
    // Stage 1's exact "access-envelope-keys" RNG substream).
    let (envelope_recipient_keys, envelope_resolvers) =
        if manifest.dataset.publish_mode() == FixturePublishMode::KeyedEnvelope {
            let mut key_rng = sim.scenario_rng().derive_chacha("access-envelope-keys");
            let mut recipient_keys = Vec::with_capacity(honest_count);
            let mut resolvers = BTreeMap::new();
            for idx in 0..honest_count {
                let key = ObjectKey::from_array(key_rng.fill_array::<32>());
                recipient_keys.push(key.clone());
                resolvers.insert(idx, Arc::new(DraftAccessGrantResolver::new(key)));
            }
            (Some(recipient_keys), Some(Arc::new(resolvers)))
        } else {
            (None, None)
        };

    // Build and publish initial dataset (Collection or generic synthetic DAG)
    // at t = 0 on primary publisher before starting background replication tasks.
    let primary_pub_idx = manifest.dataset.publisher_hosts()[0];
    let primary_pub = Arc::clone(&honest_hosts[primary_pub_idx]);
    let primary_store = sim.host_store(honest_ids[primary_pub_idx])?;

    struct CollectionReadTruth {
        expected_pages: Arc<BTreeMap<(String, u64), Vec<u8>>>,
        expected_root_cid: Cid,
        expected_book_cids: Arc<BTreeMap<String, Cid>>,
        expected_page_cids: Arc<BTreeMap<(String, u64), Cid>>,
        read_root: ReadRootHandle,
    }

    let (initial_edition, collection_truth): (ActiveEdition, Option<CollectionReadTruth>) =
        match &manifest.dataset {
            DatasetSpec::Collection(col_spec) => {
                let fixture = build_collection_fixture(col_spec);
                let publish_options = match col_spec.publish_mode {
                    FixturePublishMode::Public => CollectionPublishOptions::public()
                        .with_page_compression(col_spec.page_compression)
                        .with_pin_roots(col_spec.pin_published_roots),
                    FixturePublishMode::Keyed => CollectionPublishOptions::keyed()
                        .with_page_compression(col_spec.page_compression)
                        .with_pin_roots(col_spec.pin_published_roots),
                    FixturePublishMode::KeyedEnvelope => {
                        let keys = envelope_recipient_keys
                            .as_ref()
                            .expect("keyed_envelope keys created")
                            .clone();
                        CollectionPublishOptions::keyed_with_envelope(
                            PublishAccessEnvelope::for_draft_recipients(keys),
                        )
                        .with_page_compression(col_spec.page_compression)
                        .with_pin_roots(col_spec.pin_published_roots)
                    }
                };
                let draft_for_pub = fixture.draft.clone();
                let pub_host = Arc::clone(&primary_pub);
                let published: PublishedCollection = sim
                    .block_on(async move {
                        publish_collection(&pub_host, &draft_for_pub, &publish_options).await
                    })?
                    .map_err(|err| {
                        RunError::new(format!(
                            "primary publisher host-{primary_pub_idx} failed to publish collection: {err}"
                        ))
                    })?;

                let mut leaf_entries = Vec::new();
                for (book_title, pages) in &published.page_refs {
                    for (&page_num, obj_ref) in pages {
                        let byte_len = fixture
                            .expected_pages
                            .get(&(book_title.clone(), page_num))
                            .map_or(0, |b| b.len() as u64);
                        leaf_entries.push((obj_ref.cid().clone(), byte_len));
                    }
                }
                let envelope_cid = published.access_envelope.as_ref().map(|e| e.cid.clone());
                let mut member_cids = primary_store.durable_object_cids();
                if let Some(env_cid) = &envelope_cid {
                    member_cids.remove(env_cid);
                }

                let read_root = match (&envelope_resolvers, &published.access_envelope) {
                    (Some(resolvers), Some(env)) => ReadRootHandle::ViaEnvelope {
                        envelope_cid: env.cid.clone(),
                        resolvers: Arc::clone(resolvers),
                    },
                    _ => ReadRootHandle::Direct(published.root_ref.clone()),
                };

                let truth = CollectionReadTruth {
                    expected_pages: Arc::new(fixture.expected_pages),
                    expected_root_cid: published.root_ref.cid().clone(),
                    expected_book_cids: Arc::new(
                        published
                            .book_refs
                            .iter()
                            .map(|(k, v)| (k.clone(), v.cid().clone()))
                            .collect(),
                    ),
                    expected_page_cids: Arc::new(
                        published
                            .page_refs
                            .iter()
                            .flat_map(|(book, pages)| {
                                pages.iter().map(move |(&num, obj_ref)| {
                                    ((book.clone(), num), obj_ref.cid().clone())
                                })
                            })
                            .collect(),
                    ),
                    read_root,
                };

                let edition = ActiveEdition {
                    edition_index: 0,
                    root_ref: published.root_ref,
                    envelope_cid,
                    leaf_entries,
                    leaf_paths: Vec::new(),
                    leaf_payloads: Vec::new(),
                    member_cids,
                    retired: false,
                    in_u_corpus: true,
                };
                (edition, Some(truth))
            }
            DatasetSpec::Dag(dag_spec) => {
                let mut size_rng = sim.scenario_rng().derive_chacha("dag-workload-gen");
                let env_spec = envelope_recipient_keys
                    .as_ref()
                    .map(|keys| PublishAccessEnvelope::for_draft_recipients(keys.clone()));
                let pub_host = Arc::clone(&primary_pub);
                let spec_clone = dag_spec.clone();
                let published = sim
                    .block_on(async move {
                        publish_synthetic_dag(&pub_host, &spec_clone, &mut size_rng, env_spec).await
                    })?
                    .map_err(|err| {
                        RunError::new(format!(
                            "primary publisher host-{primary_pub_idx} failed to publish synthetic DAG: {err}"
                        ))
                    })?;

                let leaf_entries: Vec<(Cid, u64)> = published
                    .leaf_refs
                    .iter()
                    .zip(published.leaf_payloads.iter())
                    .map(|(r, p)| (r.cid().clone(), p.len() as u64))
                    .collect();

                let edition = ActiveEdition {
                    edition_index: 0,
                    root_ref: published.root_ref,
                    envelope_cid: published.access_envelope.map(|e| e.cid),
                    leaf_entries,
                    leaf_paths: published.leaf_paths,
                    leaf_payloads: published.leaf_payloads,
                    member_cids: published.member_cids,
                    retired: false,
                    in_u_corpus: true,
                };
                (edition, None)
            }
        };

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

    let root_cids_to_pin = initial_edition.all_root_cids();
    let advertised_initial_root = initial_edition.advertised_root_cid().clone();

    // Seed any additional honest initial holders (extra publishers / replicas).
    for &holder_idx in &holder_indices {
        if holder_idx == primary_pub_idx {
            continue;
        }
        let store = sim.host_store(honest_ids[holder_idx])?;
        let objects = published_objects.clone();
        let pins = if manifest.dataset.pin_published_roots() {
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
        if replication_participating.contains(&holder_idx)
            && !honest_hosts[holder_idx].track_root(advertised_initial_root.clone())
        {
            return Err(RunError::new(format!(
                "failed to track initial root on replica host-{holder_idx}: tracked root table full"
            )));
        }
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

    // Record initial edition, initial durable storage sample, and initially
    // pinned CIDs/objects across honest hosts at t = 0.
    observer.register_initial_edition(initial_edition, 0);
    observer.record_initial_pins();

    // Start hosts whose startup was deferred until after initial seeding
    // (so background Stage 2 replication loops observe the full initial edition).
    if replication_enabled {
        for (idx, host) in honest_hosts.iter().enumerate() {
            host.start().map_err(|err| {
                RunError::new(format!(
                    "failed to start honest host {}: {err}",
                    honest_ids[idx]
                ))
            })?;
        }
        for (idx, host) in hostile_hosts.iter().enumerate() {
            host.start().map_err(|err| {
                RunError::new(format!(
                    "failed to start hostile host {}: {err}",
                    hostile_instances[idx].host_id
                ))
            })?;
        }
    }

    // Optionally announce the initial root at t = 0 when replication is active.
    if let Some(rep) = &manifest.replication
        && rep.enabled
        && rep.announce_initial_roots
        && replication_participating.contains(&primary_pub_idx)
    {
        let pub_host = Arc::clone(&primary_pub);
        let root_cid = advertised_initial_root;
        let _ = sim.spawn_scenario(async move {
            let _ = pub_host.announce_root(&root_cid).await;
        });
    }

    let fatal_error: Arc<Mutex<Option<RunError>>> = Arc::new(Mutex::new(None));
    let t_warm_ns = manifest.windows.t_warm_ns();
    let t_end_ns = manifest.windows.t_end_ns();

    // -----------------------------------------------------------------------
    // Schedule Stage 2 sleep/wake temporary outages
    // -----------------------------------------------------------------------
    if !manifest.sleep_outages.is_empty() {
        let mut sleep_rng = sim.scenario_rng().derive_chacha("sleep-outages");
        let sleep_events = materialize_sleep_events(
            &manifest.sleep_outages,
            honest_count,
            primary_pub_idx,
            t_end_ns,
            &mut sleep_rng,
        );
        for ev in sleep_events {
            let host_id = honest_ids[ev.host_index];
            let obs = observer.clone();
            sim.schedule_action_at(InstantNs::from_nanos(ev.at_ns), move |sim| {
                if ev.is_sleep {
                    if sim.host_state(host_id) == Ok(HostState::Running)
                        && sim.sleep_host(host_id).is_ok()
                    {
                        obs.on_host_slept(host_id, ev.at_ns);
                    }
                } else if sim.host_state(host_id) == Ok(HostState::Sleeping)
                    && sim.wake_host(host_id).is_ok()
                {
                    obs.on_host_woke(host_id, ev.at_ns);
                }
            })?;
        }
    }

    // -----------------------------------------------------------------------
    // Schedule Stage 2 permanent departures & repair horizons
    // -----------------------------------------------------------------------
    if !manifest.departures.is_empty() {
        let mut dep_rng = sim.scenario_rng().derive_chacha("departures");
        let mut planned_departed: BTreeSet<usize> = BTreeSet::new();

        for (dep_idx, dep_spec) in manifest.departures.iter().enumerate() {
            let selected_indices = select_hosts_from_spec(
                &dep_spec.selection,
                honest_count,
                primary_pub_idx,
                &planned_departed,
                &mut dep_rng,
            );
            for &idx in &selected_indices {
                planned_departed.insert(idx);
            }
            let departed_host_ids: Vec<HostId> =
                selected_indices.iter().map(|&i| honest_ids[i]).collect();
            let departed_original_publisher = selected_indices.contains(&primary_pub_idx);
            let k_target_dep = dep_spec.k_target_override.unwrap_or(effective_k_target);
            let t_depart_ns = dep_spec.at_ns;
            let repair_horizon_ns = dep_spec.repair_horizon_ns;
            let deadline_ns = t_depart_ns.saturating_add(repair_horizon_ns);

            let obs_start = observer.clone();
            let dep_ids_start = departed_host_ids.clone();
            sim.schedule_action_at(InstantNs::from_nanos(t_depart_ns), move |sim| {
                let mut actually_departed = Vec::new();
                for host_id in dep_ids_start {
                    if sim
                        .host_state(host_id)
                        .is_ok_and(|s| s != HostState::Departed)
                    {
                        obs_start.record_pre_departure_safety_check(host_id);
                        if sim.depart_host(host_id).is_ok() {
                            actually_departed.push(host_id);
                        }
                    }
                }
                obs_start.begin_departure_wave(
                    dep_idx,
                    t_depart_ns,
                    repair_horizon_ns,
                    k_target_dep,
                    &actually_departed,
                    departed_original_publisher,
                );
            })?;

            let obs_end = observer.clone();
            sim.schedule_action_at(InstantNs::from_nanos(deadline_ns), move |_sim| {
                obs_end.finalize_departure_wave(dep_idx, deadline_ns);
            })?;
        }
    }

    // -----------------------------------------------------------------------
    // Schedule Stage 2 quiet-background DAG edits & convergence deadlines
    // -----------------------------------------------------------------------
    if !manifest.edits.is_empty() {
        let dag_spec = manifest
            .dag()
            .expect("config validation guarantees edits require dag dataset")
            .clone();
        let mut edit_rng = sim.scenario_rng().derive_chacha("edit-schedule");
        let materialized_targets =
            materialize_edit_targets(&manifest.edits, &dag_spec, &mut edit_rng);

        for (edit_idx, (edit_spec, target_leaves)) in
            manifest.edits.iter().zip(materialized_targets).enumerate()
        {
            let editor_idx = edit_spec.editor_host;
            let editor_id = honest_ids[editor_idx];
            let editor_host = Arc::clone(&honest_hosts[editor_idx]);
            let editor_participating = replication_participating.contains(&editor_idx);
            let t_edit_ns = edit_spec.at_ns;
            let deadline_ns = t_edit_ns.saturating_add(edit_spec.convergence_deadline_ns);
            let mutation = edit_spec.mutation;
            let pin_new_root = edit_spec
                .pin_new_root
                .unwrap_or(dag_spec.pin_published_roots);
            let announce = edit_spec.announce;
            let allow_remote_fetch = edit_spec.allow_remote_fetch;
            let leaf_compression = dag_spec.leaf_compression;
            let recipient_keys_opt = envelope_recipient_keys.clone();
            let obs_edit = observer.clone();
            let fatal_edit = Arc::clone(&fatal_error);
            let k_target_edit = effective_k_target;

            sim.schedule_action_at(InstantNs::from_nanos(t_edit_ns), move |sim| {
                let state_res = sim.host_state(editor_id);
                if state_res != Ok(HostState::Running) {
                    record_fatal(
                        &fatal_edit,
                        RunError::new(format!(
                            "scheduled edit[{edit_idx}] at {t_edit_ns}ns cannot run: editor host-{editor_idx} is {state_res:?}"
                        )),
                    );
                    return;
                }
                let Ok(editor_store) = sim.host_store(editor_id) else {
                    record_fatal(
                        &fatal_edit,
                        RunError::new(format!(
                            "scheduled edit[{edit_idx}]: editor host-{editor_idx} store unavailable"
                        )),
                    );
                    return;
                };

                let _ = sim.spawn_scenario(async move {
                    let wire_at_edit = obs_edit.snapshot_community_wire();
                    let prev_edition = obs_edit.latest_edition();
                    let new_edition_index = prev_edition.edition_index + 1;
                    let revision = new_edition_index as u64;

                    let mut dag_edits = Vec::with_capacity(target_leaves.len());
                    let mut updated_payloads = prev_edition.leaf_payloads.clone();
                    for &leaf_idx in &target_leaves {
                        let old_bytes = &prev_edition.leaf_payloads[leaf_idx];
                        let new_bytes =
                            mutate_dag_leaf_payload(old_bytes, leaf_idx, revision, mutation);
                        updated_payloads[leaf_idx] = new_bytes.clone();
                        dag_edits.push(DagNodeEdit::set_leaf_compressed(
                            prev_edition.leaf_paths[leaf_idx].clone(),
                            new_bytes,
                            leaf_compression,
                        ));
                    }

                    let mut edit_opts = EditOptions::new()
                        .with_pin_roots(pin_new_root)
                        .with_allow_remote_fetch(allow_remote_fetch)
                        .with_previous_root_members(prev_edition.member_cids.iter().cloned())
                        .with_require_exact_diff(true);
                    if let Some(keys) = recipient_keys_opt {
                        edit_opts = edit_opts
                            .with_access_envelope(PublishAccessEnvelope::for_draft_recipients(keys));
                    }

                    let outcome = match editor_host
                        .edit_dag_nodes(&prev_edition.root_ref, dag_edits, &edit_opts)
                        .await
                    {
                        Ok(out) => out,
                        Err(err) => {
                            record_fatal(
                                &fatal_edit,
                                RunError::new(format!(
                                    "scheduled edit[{edit_idx}] on host-{editor_idx} failed: {err}"
                                )),
                            );
                            return;
                        }
                    };

                    let (exact_new_cids, exact_new_bytes) = match &outcome.diff {
                        EditDiff::Exact {
                            new_cids,
                            new_bytes,
                        } => (new_cids.clone(), *new_bytes),
                        EditDiff::Uncertain { incomplete_at, .. } => {
                            record_fatal(
                                &fatal_edit,
                                RunError::new(format!(
                                    "scheduled edit[{edit_idx}] returned uncertain diff at {incomplete_at}"
                                )),
                            );
                            return;
                        }
                    };

                    if pin_new_root {
                        let mut new_pins = vec![outcome.root_ref.cid().clone()];
                        if let Some(env) = &outcome.access_envelope {
                            new_pins.push(env.cid.clone());
                        }
                        obs_edit.add_expected_pins(editor_id, &new_pins);
                    }

                    // Synchronously resolve mutated leaf CIDs and exact Objects(R2)
                    // strictly from read-only durable snapshots (zero trace events).
                    let mut updated_leaf_entries = prev_edition.leaf_entries.clone();
                    for &leaf_idx in &target_leaves {
                        match resolve_dag_leaf_ref_from_store(
                            &editor_store,
                            &outcome.root_ref,
                            &prev_edition.leaf_paths[leaf_idx],
                        ) {
                            Ok(new_leaf_ref) => {
                                updated_leaf_entries[leaf_idx] = (
                                    new_leaf_ref.cid().clone(),
                                    updated_payloads[leaf_idx].len() as u64,
                                );
                            }
                            Err(err) => {
                                record_fatal(&fatal_edit, err);
                                return;
                            }
                        }
                    }

                    let new_member_cids = collect_visible_member_cids_from_observer(
                        &obs_edit,
                        outcome.root_ref.cid(),
                    );
                    let new_envelope_cid = outcome.access_envelope.as_ref().map(|e| e.cid.clone());
                    let advertised_root = new_envelope_cid
                        .as_ref()
                        .unwrap_or_else(|| outcome.root_ref.cid())
                        .clone();

                    let new_edition = ActiveEdition {
                        edition_index: new_edition_index,
                        root_ref: outcome.root_ref,
                        envelope_cid: new_envelope_cid,
                        leaf_entries: updated_leaf_entries,
                        leaf_paths: prev_edition.leaf_paths,
                        leaf_payloads: updated_payloads,
                        member_cids: new_member_cids,
                        retired: false,
                        in_u_corpus: true,
                    };

                    let now_ns = editor_host.clock().now().as_nanos();
                    obs_edit.register_edit_edition(
                        edit_idx,
                        editor_id,
                        t_edit_ns,
                        deadline_ns,
                        k_target_edit,
                        prev_edition.root_ref.cid().clone(),
                        new_edition,
                        target_leaves,
                        exact_new_cids,
                        exact_new_bytes,
                        wire_at_edit,
                        now_ns,
                    );

                    if editor_participating {
                        if !editor_host.track_root(advertised_root.clone()) {
                            record_fatal(
                                &fatal_edit,
                                RunError::new(format!(
                                    "scheduled edit[{edit_idx}]: failed to track new root on host-{editor_idx} (tracked root table full)"
                                )),
                            );
                            return;
                        }
                        if announce {
                            let _ = editor_host.announce_root(&advertised_root).await;
                        }
                    }
                });
            })?;

            let obs_done = observer.clone();
            sim.schedule_action_at(InstantNs::from_nanos(deadline_ns), move |_sim| {
                obs_done.finalize_edit_window(edit_idx, deadline_ns);
            })?;
        }
    }

    // -----------------------------------------------------------------------
    // Schedule Stage 2 edition retirements & U_corpus grace-period drops
    // -----------------------------------------------------------------------
    if !manifest.edition_retirements.is_empty() {
        for (ret_idx, ret_spec) in manifest.edition_retirements.iter().enumerate() {
            let t_retire_ns = ret_spec.at_ns;
            let edition_idx = ret_spec.edition;
            let target_host_indices: Vec<usize> = ret_spec
                .hosts
                .clone()
                .unwrap_or_else(|| (0..honest_count).collect());
            let mode = ret_spec.mode;
            let untrack_root = ret_spec.untrack_root;
            let grace_period_ns = ret_spec.grace_period_ns;
            let remove_from_u_corpus = ret_spec.remove_from_u_corpus;
            let drop_at_ns =
                remove_from_u_corpus.then(|| t_retire_ns.saturating_add(grace_period_ns));

            let hosts_for_ret: Vec<(HostId, Arc<Host>)> = target_host_indices
                .iter()
                .map(|&i| (honest_ids[i], Arc::clone(&honest_hosts[i])))
                .collect();
            let obs_ret = observer.clone();
            let fatal_ret = Arc::clone(&fatal_error);

            sim.schedule_action_at(InstantNs::from_nanos(t_retire_ns), move |sim| {
                obs_ret.mark_edition_retired(edition_idx);
                let Some(retired_ed) = obs_ret.edition(edition_idx) else {
                    record_fatal(
                        &fatal_ret,
                        RunError::new(format!(
                            "edition_retirements[{ret_idx}]: edition {edition_idx} does not exist at {t_retire_ns}ns"
                        )),
                    );
                    return;
                };
                let retired_roots = retired_ed.all_root_cids();
                let surviving_other_editions = obs_ret.active_editions_except(edition_idx);

                let mut running_targets = Vec::new();
                let mut skipped_offline = 0u64;
                for (host_id, host) in hosts_for_ret {
                    if sim.host_state(host_id) == Ok(HostState::Running) {
                        if let Ok(store) = sim.host_store(host_id) {
                            running_targets.push((host_id, host, store));
                        } else {
                            skipped_offline = skipped_offline.saturating_add(1);
                        }
                    } else {
                        skipped_offline = skipped_offline.saturating_add(1);
                    }
                }

                let _ = sim.spawn_scenario(async move {
                    let mut hosts_retired = 0u64;
                    let mut hosts_deferred_incomplete = 0u64;
                    let mut total_objects_deleted = 0u64;
                    let mut total_bytes_reclaimed = 0u64;
                    let mut total_remaining_orphaned_bytes = 0u64;

                    for (host_id, host, store) in running_targets {
                        let mut retained_roots = Vec::new();
                        for other_ed in &surviving_other_editions {
                            for other_root in other_ed.all_root_cids() {
                                if store.contains_durable_object(&other_root) {
                                    retained_roots.push(other_root);
                                }
                            }
                        }
                        let retire_opts = RetireOptions::new()
                            .with_mode(mode)
                            .with_retained_roots(retained_roots);

                        match host.retire_roots(&retired_roots, &retire_opts).await {
                            Ok(outcome) => {
                                hosts_retired = hosts_retired.saturating_add(1);
                                total_objects_deleted = total_objects_deleted
                                    .saturating_add(outcome.deleted_cids.len() as u64);
                                total_bytes_reclaimed =
                                    total_bytes_reclaimed.saturating_add(outcome.reclaimed_bytes);
                                total_remaining_orphaned_bytes = total_remaining_orphaned_bytes
                                    .saturating_add(outcome.remaining_orphaned_bytes);
                                obs_ret.remove_expected_pins(host_id, &outcome.unpinned_roots);
                                if untrack_root {
                                    for cid in &retired_roots {
                                        let _ = host.untrack_root(cid);
                                    }
                                }
                            }
                            Err(RetireError::UnavailableRetainedObject { .. }) => {
                                hosts_deferred_incomplete =
                                    hosts_deferred_incomplete.saturating_add(1);
                            }
                            Err(err) => {
                                record_fatal(
                                    &fatal_ret,
                                    RunError::new(format!(
                                        "edition_retirements[{ret_idx}] failed on {host_id}: {err}"
                                    )),
                                );
                                return;
                            }
                        }
                    }

                    if remove_from_u_corpus && grace_period_ns == 0 {
                        obs_ret.remove_edition_from_u_corpus(edition_idx, t_retire_ns);
                    }

                    obs_ret.record_retirement_telemetry(EditionRetirementTelemetry {
                        retirement_index: ret_idx,
                        edition_index: edition_idx,
                        t_retire_ns,
                        grace_period_ns,
                        u_corpus_drop_at_ns: drop_at_ns,
                        mode,
                        retired_roots,
                        hosts_retired,
                        hosts_skipped_offline: skipped_offline,
                        hosts_deferred_incomplete,
                        total_objects_deleted,
                        total_bytes_reclaimed,
                        total_remaining_orphaned_bytes,
                    });
                });
            })?;

            if remove_from_u_corpus
                && grace_period_ns > 0
                && let Some(drop_ns) = drop_at_ns
                && drop_ns <= t_end_ns
            {
                let obs_grace = observer.clone();
                sim.schedule_action_at(InstantNs::from_nanos(drop_ns), move |_sim| {
                    obs_grace.remove_edition_from_u_corpus(edition_idx, drop_ns);
                })?;
            }
        }
    }

    // -----------------------------------------------------------------------
    // Materialize deterministic reader workload and schedule actions
    // -----------------------------------------------------------------------
    let (scheduled_reads, excluded_warmup_attempts, excluded_tail_attempts) =
        materialize_workload(manifest, &sim);

    let completed_queue: Arc<Mutex<VecDeque<CompletedReadEvent>>> =
        Arc::new(Mutex::new(VecDeque::new()));
    let accumulator = Arc::new(Mutex::new(OpeningSpeedAccumulator::default()));
    let tail_cancel = CancellationToken::new();

    let t_read_max = manifest.windows.read_timeout;
    let collection_truth = collection_truth.map(Arc::new);

    for item in scheduled_reads {
        let reader_host = Arc::clone(&honest_hosts[item.reader_index]);
        let reader_index = item.reader_index;
        let col_truth = collection_truth.clone();
        let obs_read = observer.clone();
        let env_resolvers = envelope_resolvers.clone();
        let completed_queue = Arc::clone(&completed_queue);
        let accumulator = Arc::clone(&accumulator);
        let tail_cancel_child = tail_cancel.child_token();

        sim.schedule_action_at(InstantNs::from_nanos(item.at_ns), move |sim| {
            if item.eligible {
                let mut acc = accumulator.lock().expect("accumulator lock poisoned");
                acc.eligible_read_attempts = acc.eligible_read_attempts.saturating_add(1);
                acc.pending_eligible_reads = acc.pending_eligible_reads.saturating_add(1);
            }

            let target = item.target;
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

                let outcome = match target {
                    ReadTarget::BookPage { book, page } => {
                        let truth = col_truth
                            .as_ref()
                            .expect("BookPage target requires Collection dataset");
                        let root_target = truth.read_root.for_reader(reader_index);
                        let read_result = match &root_target {
                            ReadRootTarget::Direct(root_ref) => {
                                let inner_read = pin!(read_page_with_cancel(
                                    &reader_host,
                                    root_ref,
                                    &book,
                                    page,
                                    read_cancel.clone(),
                                ));
                                let mut read_fut =
                                    pin!(WithWireCounter::new(attempt_wire.clone(), inner_read));
                                match select_biased(
                                    read_fut.as_mut(),
                                    pin!(clock.sleep(deadline_dur)),
                                )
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
                                    &book,
                                    page,
                                    read_cancel.clone(),
                                ));
                                let mut read_fut =
                                    pin!(WithWireCounter::new(attempt_wire.clone(), inner_read));
                                match select_biased(
                                    read_fut.as_mut(),
                                    pin!(clock.sleep(deadline_dur)),
                                )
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

                        match read_result {
                            Ok(page_outcome) => {
                                let key = (book.clone(), page);
                                let content_matches_truth = truth
                                    .expected_pages
                                    .get(&key)
                                    .is_some_and(|t| t.as_slice() == page_outcome.bytes());
                                let cids_match_truth = page_outcome.root_cid
                                    == truth.expected_root_cid
                                    && truth
                                        .expected_book_cids
                                        .get(&book)
                                        .is_some_and(|cid| cid == &page_outcome.book_cid)
                                    && truth
                                        .expected_page_cids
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
                                let local_corrupt = is_local_corrupt_traversal_error(&err);
                                ReadAttemptOutcome::Failed {
                                    remote_fetches: telemetry.remote_fetches,
                                    corrupt_rejections: telemetry.corrupt_rejections,
                                    local_corrupt,
                                }
                            }
                        }
                    }
                    ReadTarget::DagLeaf { leaf_index } => {
                        let active_ed = obs_read.latest_edition();
                        let path = active_ed.leaf_paths[leaf_index].clone();
                        let expected_bytes = active_ed.leaf_payloads[leaf_index].clone();
                        let expected_root_cid = active_ed.root_ref.cid().clone();
                        let expected_leaf_cid = active_ed.leaf_entries[leaf_index].0.clone();

                        let read_result = match (&active_ed.envelope_cid, &env_resolvers) {
                            (Some(env_cid), Some(resolvers)) => {
                                let resolver = resolvers
                                    .get(&reader_index)
                                    .expect("honest reader must have access envelope resolver");
                                let inner_read = pin!(read_dag_leaf_via_envelope_with_cancel(
                                    &reader_host,
                                    env_cid,
                                    resolver.as_ref(),
                                    &path,
                                    read_cancel.clone(),
                                ));
                                let mut read_fut =
                                    pin!(WithWireCounter::new(attempt_wire.clone(), inner_read));
                                match select_biased(
                                    read_fut.as_mut(),
                                    pin!(clock.sleep(deadline_dur)),
                                )
                                .await
                                {
                                    Either::First(res) => res,
                                    Either::Second(()) => {
                                        read_cancel.cancel();
                                        read_fut.await
                                    }
                                }
                            }
                            _ => {
                                let inner_read = pin!(read_dag_leaf_with_cancel(
                                    &reader_host,
                                    &active_ed.root_ref,
                                    &path,
                                    read_cancel.clone(),
                                ));
                                let mut read_fut =
                                    pin!(WithWireCounter::new(attempt_wire.clone(), inner_read));
                                match select_biased(
                                    read_fut.as_mut(),
                                    pin!(clock.sleep(deadline_dur)),
                                )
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

                        match read_result {
                            Ok(leaf_outcome) => {
                                let content_matches_truth =
                                    leaf_outcome.bytes.as_slice() == expected_bytes.as_slice();
                                let cids_match_truth = leaf_outcome.root_cid == expected_root_cid
                                    && leaf_outcome.leaf_cid == expected_leaf_cid;
                                ReadAttemptOutcome::Verified {
                                    plaintext_bytes: leaf_outcome.bytes.len() as u64,
                                    remote_fetches: leaf_outcome.telemetry.remote_fetches,
                                    content_matches_truth,
                                    cids_match_truth,
                                    corrupt_rejections: leaf_outcome.telemetry.corrupt_rejections,
                                }
                            }
                            Err(err) => {
                                let telemetry: ReadTelemetry = *err.telemetry();
                                let local_corrupt = is_local_corrupt_traversal_error(&err);
                                ReadAttemptOutcome::Failed {
                                    remote_fetches: telemetry.remote_fetches,
                                    corrupt_rejections: telemetry.corrupt_rejections,
                                    local_corrupt,
                                }
                            }
                        }
                    }
                };

                let end_ns = clock.now().as_nanos();
                let ttfp_ns = end_ns.saturating_sub(start_ns);
                let wire_bytes = attempt_wire.total_wire_bytes();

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

    // Run strictly up to t_warm to capture exact [t_warm, t_end] wire & storage
    // boundary snapshots without perturbing events, tie-breaking, or traces.
    if t_warm_ns > 0 {
        sim.run_before(InstantNs::from_nanos(t_warm_ns))?;
    }
    observer.snapshot_at_warm(t_warm_ns);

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

    if let Some(err) = fatal_error
        .lock()
        .expect("fatal error lock poisoned")
        .take()
    {
        return Err(err);
    }

    // Capture canonical trace fingerprint and event count at exact t_end.
    let trace_fingerprint = sim.trace_fingerprint().to_hex();
    let trace_events = sim.trace_len();

    // Capture per-host protocol state diagnostics and replication stats at exact t_end.
    let mut per_host_protocol_state = BTreeMap::new();
    let mut per_host_replication_stats = BTreeMap::new();
    for (idx, &host_id) in honest_ids.iter().enumerate() {
        if sim.host_state(host_id) != Ok(HostState::Departed) {
            per_host_protocol_state.insert(
                host_id.as_u64(),
                honest_hosts[idx].protocol_state_diagnostics(),
            );
            per_host_replication_stats
                .insert(host_id.as_u64(), honest_hosts[idx].replication_stats());
        }
    }

    // Finalize Stage 2 timelines and wire splits at exact t_end before host shutdown.
    let stage2 = observer.finish(
        t_warm_ns,
        t_end_ns,
        per_host_protocol_state,
        per_host_replication_stats,
    );

    // Aggregate total honest network telemetry across all honest hosts
    // (including traffic incurred before any host departed).
    let mut total_honest_tx_bytes = 0u64;
    let mut total_honest_rx_bytes = 0u64;
    let mut total_honest_requests_sent = 0u64;
    for &host_id in &honest_ids {
        let tel = sim.host_network_telemetry(host_id)?;
        total_honest_tx_bytes = total_honest_tx_bytes.saturating_add(tel.tx_bytes);
        total_honest_rx_bytes = total_honest_rx_bytes.saturating_add(tel.rx_bytes);
        total_honest_requests_sent = total_honest_requests_sent.saturating_add(tel.requests_sent);
    }

    // Shut down surviving hosts so end-of-run volatile CID verification never
    // advances background replication tasks past t_end.
    for host in &honest_hosts {
        host.shutdown();
    }
    for host in &hostile_hosts {
        host.shutdown();
    }
    drop(hostile_hosts);

    // Verify zero-tolerance ADR 0008 safety invariants across all honest hosts
    // (merging pre-departure checks for departed hosts with t_end checks for
    // surviving hosts).
    let acc = accumulator.lock().expect("accumulator lock poisoned");
    if acc.pending_eligible_reads != 0 {
        return Err(RunError::new(format!(
            "internal error: {} eligible read(s) did not terminate by t_end",
            acc.pending_eligible_reads
        )));
    }

    let (dep_corrupt, dep_budget, dep_pinned, dep_max_durable) = observer.departed_safety_tallies();
    let mut corrupt_accepted_count = acc.corrupt_accepted_from_reads.saturating_add(dep_corrupt);
    let mut storage_budget_violations = dep_budget;
    let mut pinned_eviction_count = dep_pinned;
    let mut max_honest_durable_bytes = dep_max_durable;
    let mut honest_host_checks = Vec::with_capacity(honest_count);

    for &host_id in &honest_ids {
        if sim.host_state(host_id) == Ok(HostState::Departed) {
            continue;
        }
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
        let (expected_pins, expected_present) = observer.expected_pins_for(host_id);
        let mut host_pinned_evictions = 0u64;
        for pin_cid in &expected_pins {
            let pin_intact = durable_pins.contains(pin_cid);
            let object_intact = !expected_present.contains(pin_cid)
                || (store.contains_durable_object(pin_cid) && live_cids.contains(pin_cid));
            if !pin_intact || !object_intact {
                host_pinned_evictions = host_pinned_evictions.saturating_add(1);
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
        stage2,
    })
}

fn record_fatal(slot: &Arc<Mutex<Option<RunError>>>, err: RunError) {
    let mut guard = slot.lock().expect("fatal error lock poisoned");
    if guard.is_none() {
        *guard = Some(err);
    }
}

fn is_local_corrupt_traversal_error<E>(err: &DagTraversalError<E>) -> bool {
    matches!(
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
    )
}

fn select_hosts_from_spec(
    selection: &HostSelectionSpec,
    honest_count: usize,
    primary_pub_idx: usize,
    already_excluded: &BTreeSet<usize>,
    rng: &mut ChaCha20Rng,
) -> Vec<usize> {
    match selection {
        HostSelectionSpec::Explicit(list) => list
            .iter()
            .copied()
            .filter(|i| !already_excluded.contains(i))
            .collect(),
        HostSelectionSpec::Fraction {
            fraction_bps,
            include_original_publisher,
        } => {
            let mut candidates: Vec<usize> = (0..honest_count)
                .filter(|i| !already_excluded.contains(i))
                .collect();
            if candidates.is_empty() {
                return Vec::new();
            }
            let target_count =
                (((honest_count as u128) * u128::from(*fraction_bps) + 5_000) / 10_000) as usize;
            let count = target_count.clamp(1, candidates.len());
            let mut selected = Vec::with_capacity(count);
            if *include_original_publisher
                && let Some(pos) = candidates.iter().position(|&i| i == primary_pub_idx)
            {
                selected.push(candidates.remove(pos));
            }
            while selected.len() < count && !candidates.is_empty() {
                let pick = rng.gen_range_usize(0, candidates.len());
                selected.push(candidates.remove(pick));
            }
            selected.sort_unstable();
            selected
        }
    }
}

struct ScheduledSleepEvent {
    at_ns: u64,
    seq: u64,
    host_index: usize,
    is_sleep: bool,
}

fn materialize_sleep_events(
    specs: &[crate::config::SleepOutageSpec],
    honest_count: usize,
    primary_pub_idx: usize,
    t_end_ns: u64,
    rng: &mut ChaCha20Rng,
) -> Vec<ScheduledSleepEvent> {
    const MAX_SLEEP_EVENTS: usize = 200_000;
    let empty_excluded = BTreeSet::new();
    let mut events = Vec::new();
    let mut seq = 0u64;

    for spec in specs {
        let hosts = select_hosts_from_spec(
            &spec.selection,
            honest_count,
            primary_pub_idx,
            &empty_excluded,
            rng,
        );
        for host_index in hosts {
            let stagger = if spec.stagger_max_ns == 0 {
                0
            } else {
                rng.gen_range_u64(0, spec.stagger_max_ns.saturating_add(1))
            };
            let mut sleep_at = spec.sleep_at_ns.saturating_add(stagger);
            while sleep_at < spec.until_ns && sleep_at < t_end_ns && events.len() < MAX_SLEEP_EVENTS
            {
                let wake_at = sleep_at.saturating_add(spec.duration_ns).min(t_end_ns);
                events.push(ScheduledSleepEvent {
                    at_ns: sleep_at,
                    seq,
                    host_index,
                    is_sleep: true,
                });
                seq = seq.saturating_add(1);
                if wake_at > sleep_at && wake_at <= t_end_ns {
                    events.push(ScheduledSleepEvent {
                        at_ns: wake_at,
                        seq,
                        host_index,
                        is_sleep: false,
                    });
                    seq = seq.saturating_add(1);
                }
                match spec.repeat_interval_ns {
                    Some(rep) => match sleep_at.checked_add(rep) {
                        Some(next) => sleep_at = next,
                        None => break,
                    },
                    None => break,
                }
            }
        }
    }

    events.sort_by_key(|e| (e.at_ns, e.seq));
    events
}

fn materialize_edit_targets(
    edits: &[crate::config::EditEventSpec],
    dag: &crate::config::DagSpec,
    rng: &mut ChaCha20Rng,
) -> Vec<Vec<usize>> {
    let mut out = Vec::with_capacity(edits.len());
    for edit in edits {
        let indices = match &edit.target {
            EditTargetSpec::LeafIndex(idx) => vec![*idx],
            EditTargetSpec::SeededRandomLeaf => vec![rng.gen_range_usize(0, dag.leaf_count)],
            EditTargetSpec::SubtreePrefix(prefix) => {
                dag_leaves_under_prefix(prefix, dag.depth, dag.fan_out, dag.leaf_count)
            }
        };
        out.push(indices);
    }
    out
}

fn resolve_dag_leaf_ref_from_store(
    store: &SimLocalStore,
    root_ref: &ObjectRef,
    path: &[Vec<u8>],
) -> Result<ObjectRef, RunError> {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let mut current_ref = root_ref.clone();
    for (depth, key) in path.iter().enumerate() {
        let raw = store
            .get_durable_object(current_ref.cid())
            .ok_or_else(|| {
                RunError::new(format!(
                    "internal error: edited DAG ancestor {} missing from durable store at depth {depth}",
                    current_ref.cid()
                ))
            })?;
        let decoded = decode_object_for_ref(&current_ref, &raw, &bounds, policy).map_err(|e| {
            RunError::new(format!(
                "internal error: failed to decode edited DAG ancestor at depth {depth}: {e}"
            ))
        })?;
        let node = decode_dag_node_object(&decoded, &bounds, policy).map_err(|e| {
            RunError::new(format!(
                "internal error: failed to decode DagNode at depth {depth}: {e}"
            ))
        })?;
        match node {
            DagNode::Branch(children) => {
                current_ref = children.get(key).cloned().ok_or_else(|| {
                    RunError::new(format!(
                        "internal error: edited DAG missing child key at depth {depth}"
                    ))
                })?;
            }
            DagNode::Leaf(_) => {
                return Err(RunError::new(format!(
                    "internal error: unexpected Leaf at interior depth {depth}"
                )));
            }
        }
    }
    Ok(current_ref)
}

fn collect_visible_member_cids_from_observer(
    observer: &Stage2Observer,
    root_cid: &Cid,
) -> BTreeSet<Cid> {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    queue.push_back(root_cid.clone());

    while let Some(cid) = queue.pop_front() {
        if !visited.insert(cid.clone()) {
            continue;
        }
        if let Some(raw) = observer.lookup_durable_object_any_honest(&cid)
            && let Ok(env) = verify_and_decode_envelope(&cid, &raw, &bounds, policy)
        {
            for child in env.links() {
                if !visited.contains(child) {
                    queue.push_back(child.clone());
                }
            }
        }
    }
    visited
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

    #[test]
    fn synthetic_dag_generation_reads_and_deterministic_replay_across_modes() {
        let profile = test_direct_profile();
        for mode in ["public", "keyed", "keyed_envelope"] {
            let manifest = ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "dag-reads-{mode}",
                    "windows": {{
                        "warmup_ms": 500,
                        "measurement_ms": 15000,
                        "read_timeout_ms": 3000
                    }},
                    "hosts": {{
                        "count": 4,
                        "storage_budget_bytes": 10485760,
                        "cohorts": [
                            {{ "cohort": "fiber", "count": 1 }},
                            {{ "cohort": "slow", "count": 3 }}
                        ],
                        "peer_order": "seeded_shuffle",
                        "reader_initial_cache": "empty"
                    }},
                    "dag": {{
                        "depth": 3,
                        "fan_out": 2,
                        "min_leaf_bytes": 4096,
                        "max_leaf_bytes": 16384,
                        "publish_mode": "{mode}",
                        "pin_published_roots": true,
                        "publisher_hosts": [0]
                    }},
                    "workload": {{
                        "requests": [
                            {{ "at_ms": 600, "reader_host": 1, "leaf_index": 0 }},
                            {{ "at_ms": 2000, "reader_host": 2, "leaf_index": 5 }},
                            {{ "at_ms": 4000, "reader_host": 3, "leaf_index": 7 }}
                        ]
                    }}
                }}"#
            ))
            .expect("valid synthetic DAG read manifest");

            let run1 = run_single_seed(&manifest, &profile, 2026).expect("run 1");
            let run2 = run_single_seed(&manifest, &profile, 2026).expect("run 2");
            let run_other = run_single_seed(&manifest, &profile, 2027).expect("run seed+1");

            assert!(run1.safety.all_passed(), "safety failed for {mode}");
            assert_eq!(run1.opening_speed.eligible_read_attempts, 3);
            assert_eq!(run1.opening_speed.verified_complete_reads, 3);
            assert_eq!(run1.opening_speed.completed_remote_reads, 3);
            assert!(run1.stage2.storage_timeline.u_corpus_at_end_bytes >= 8 * 4096);
            assert!(run1.stage2.storage_timeline.u_corpus_at_end_bytes <= 8 * 16384);
            // Bit-identical replay on identical seed and distinct trace on seed+1.
            assert_eq!(run1, run2, "identical seed drifted for {mode}");
            assert_ne!(
                run1.trace_fingerprint, run_other.trace_fingerprint,
                "seed+1 must diverge for {mode}"
            );
        }
    }

    #[test]
    fn stage2_replication_quiet_edits_subtree_update_and_retirements_unpin_vs_collect() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_cohort": "fiber",
                "cohorts": {
                    "fiber": { "preset": "institutional_fiber" },
                    "broadband": { "preset": "home_broadband" }
                }
            }"#,
        )
        .expect("valid profile");

        let build_manifest = |retire_mode: &str| {
            ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "stage2-edits-retire-{retire_mode}",
                    "windows": {{
                        "warmup_ms": 4000,
                        "measurement_ms": 36000,
                        "read_timeout_ms": 4000
                    }},
                    "hosts": {{
                        "count": 6,
                        "storage_budget_bytes": 10485760,
                        "cohorts": [
                            {{ "cohort": "fiber", "count": 2 }},
                            {{ "cohort": "broadband", "count": 4 }}
                        ],
                        "peer_order": "seeded_shuffle",
                        "request_timeout_ms": 2000,
                        "max_retries_per_peer": 1
                    }},
                    "dag": {{
                        "depth": 2,
                        "fan_out": 4,
                        "leaf_bytes": 4096,
                        "publish_mode": "keyed_envelope",
                        "pin_published_roots": true,
                        "publisher_hosts": [0]
                    }},
                    "replication": {{
                        "k_target": 3,
                        "reconcile_interval_ms": 1500,
                        "initial_jitter_max_ms": 400,
                        "wake_jitter_max_ms": 150,
                        "warmup_convergence_ms": 4000
                    }},
                    "edits": [
                        {{
                            "at_ms": 6000,
                            "convergence_deadline_ms": 8000,
                            "editor_host": 0,
                            "leaf_index": 10,
                            "mutation": "in_place",
                            "pin_new_root": true
                        }},
                        {{
                            "at_ms": 16000,
                            "convergence_deadline_ms": 8000,
                            "editor_host": 0,
                            "subtree_prefix": [0],
                            "mutation": "prepend_insert",
                            "insert_bytes": 64,
                            "pin_new_root": true
                        }}
                    ],
                    "edition_retirements": [
                        {{
                            "at_ms": 26000,
                            "edition": 0,
                            "mode": "{retire_mode}",
                            "grace_period_ms": 2000
                        }}
                    ]
                }}"#
            ))
            .expect("valid Stage 2 edit/retire manifest")
        };

        let collect_manifest = build_manifest("collect_unreferenced");
        let unpin_manifest = build_manifest("unpin_only");

        let collected = run_single_seed(&collect_manifest, &profile, 5001).expect("collect run");
        let collected_dup =
            run_single_seed(&collect_manifest, &profile, 5001).expect("collect dup run");
        let unpinned = run_single_seed(&unpin_manifest, &profile, 5001).expect("unpin run");

        // Exact deterministic replay across identical seeds.
        assert_eq!(collected, collected_dup);
        assert!(collected.safety.all_passed());
        assert!(unpinned.safety.all_passed());

        // Initial warmup replication converged to k_target = 3 within [0, t_warm].
        assert!(collected.stage2.replication.initial_converged);
        assert!(collected.stage2.replication.t_initial_converged_ns.unwrap() <= 4_000_000_000);
        // 16 leaves + 4 branches + 1 root + 1 envelope = 22 objects.
        assert_eq!(
            collected.stage2.replication.initial_edition_object_count,
            22
        );
        assert_eq!(
            collected.stage2.replication.per_host_protocol_state.len(),
            6
        );

        // Edit 0: single-leaf in-place edit rewrites exactly depth + 1 = 3 DAG objects.
        assert_eq!(collected.stage2.edits.len(), 2);
        let e0 = &collected.stage2.edits[0];
        assert_eq!(e0.objects_changed, 3);
        assert!(e0.converged);
        assert!(e0.t_propagated_ns.unwrap() <= e0.deadline_ns);
        assert!(e0.bytes_sent_per_edit > 0);
        assert_eq!(e0.mutated_leaf_indices, vec![10]);

        // Edit 1: subtree_prefix [0] updates 4 leaves + 1 branch + 1 root = 6 DAG objects.
        let e1 = &collected.stage2.edits[1];
        assert_eq!(e1.objects_changed, 6);
        assert!(e1.converged);
        assert_eq!(e1.mutated_leaf_indices, vec![0, 1, 2, 3]);
        assert!(e1.bytes_sent_per_edit > 0);

        // U_corpus accounting:
        // Initial: 16 * 4096 = 65_536
        // After edit 0: +4096 (leaf 10 altered) = 69_632
        // After edit 1: +4 * (4096 + 64) = +16_640 -> 86_272
        // After edition 0 grace period (28_000 ms): leaves unique to R1 are
        // leaf 10 (4096) + leaves 0..4 (4 * 4096) = 20_480 dropped!
        // Remaining active editions R2 & R3 share leaves 4..16 (12*4096, with leaf 10 in R2+R3)
        // plus R2's old leaves 0..4 (4*4096) and R3's new leaves 0..4 (4*4160)!
        // Specifically: R1's leaf 10 (4096) was unique to R1, while R1's leaves 0..4 were still
        // shared with R2 (not retired), so U_corpus drops by exact 4096 -> 82_176!
        assert_eq!(
            collected.stage2.storage_timeline.u_corpus_at_warm_bytes,
            65_536
        );
        assert_eq!(
            collected.stage2.storage_timeline.u_corpus_at_end_bytes,
            65_536 + 4096 + 4 * 4160 - 4096
        );

        // Retirement mode comparison: CollectUnreferenced reclaims R1-unique objects while
        // UnpinOnly retains orphans (exposing higher Hosting Cost storage_gb_per_useful_gb!).
        let ret_collect = &collected.stage2.edition_retirements[0];
        let ret_unpin = &unpinned.stage2.edition_retirements[0];
        assert!(ret_collect.hosts_retired >= 1);
        assert!(ret_collect.total_objects_deleted > 0);
        assert!(ret_collect.total_bytes_reclaimed > 0);
        assert_eq!(ret_unpin.total_objects_deleted, 0);
        assert!(ret_unpin.total_remaining_orphaned_bytes > 0);
        assert!(
            unpinned
                .stage2
                .storage_timeline
                .storage_gb_per_useful_gb()
                .unwrap()
                > collected
                    .stage2
                    .storage_timeline
                    .storage_gb_per_useful_gb()
                    .unwrap(),
            "UnpinOnly must exhibit strictly higher time-weighted hosting cost than CollectUnreferenced"
        );

        // Control-plane vs object-payload wire conservation across [0, t_end] and [t_warm, t_end].
        assert!(collected.stage2.community_total_wire.control_total_bytes() > 0);
        assert!(collected.stage2.community_total_wire.payload_total_bytes() > 0);
        assert_eq!(
            collected.stage2.community_total_wire.total_tx_bytes(),
            collected.total_honest_tx_bytes
        );
        assert_eq!(
            collected.stage2.community_total_wire.total_rx_bytes(),
            collected.total_honest_rx_bytes
        );
        let summed_window = collected
            .stage2
            .per_host_window_wire
            .values()
            .fold(crate::stage2::WireByteSplit::default(), |acc, h| {
                acc.saturating_add(h.split)
            });
        assert_eq!(summed_window, collected.stage2.community_window_wire);
    }

    #[test]
    fn stage2_permanent_departures_including_publisher_and_sleep_wake_cycles_determinism() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_cohort": "fiber",
                "cohorts": {
                    "fiber": { "preset": "institutional_fiber" },
                    "broadband": { "preset": "home_broadband" }
                }
            }"#,
        )
        .expect("valid profile");

        let manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "stage2-departures-and-sleep",
                "windows": {
                    "warmup_ms": 5000,
                    "measurement_ms": 35000,
                    "read_timeout_ms": 4000
                },
                "hosts": {
                    "count": 10,
                    "storage_budget_bytes": 10485760,
                    "cohorts": [
                        { "cohort": "fiber", "count": 2 },
                        { "cohort": "broadband", "count": 8 }
                    ],
                    "peer_order": "seeded_shuffle",
                    "request_timeout_ms": 2000,
                    "max_retries_per_peer": 1
                },
                "dag": {
                    "depth": 2,
                    "fan_out": 3,
                    "leaf_bytes": 4096,
                    "publish_mode": "keyed",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                },
                "replication": {
                    "k_target": 3,
                    "reconcile_interval_ms": 1500,
                    "initial_jitter_max_ms": 400,
                    "wake_jitter_max_ms": 150,
                    "warmup_convergence_ms": 5000
                },
                "sleep_outages": [
                    {
                        "hosts": [7, 8, 9],
                        "sleep_at_ms": 7000,
                        "duration_ms": 3000,
                        "repeat_interval_ms": 8000,
                        "stagger_max_ms": 200
                    }
                ],
                "departures": [
                    {
                        "at_ms": 12000,
                        "repair_horizon_ms": 20000,
                        "fraction_bps": 3000,
                        "include_original_publisher": true
                    }
                ]
            }"#,
        )
        .expect("valid Stage 2 departure+sleep manifest");

        let r1 = run_single_seed(&manifest, &profile, 7001).expect("run 1");
        let r2 = run_single_seed(&manifest, &profile, 7001).expect("run 2");
        let r_other = run_single_seed(&manifest, &profile, 7002).expect("run seed+1");

        // Exact replay across repeated identical seeds, distinct trace on seed+1.
        assert_eq!(r1, r2);
        assert_ne!(r1.trace_fingerprint, r_other.trace_fingerprint);
        assert!(r1.safety.all_passed());

        // Initial warmup converged before departure.
        assert!(r1.stage2.replication.initial_converged);

        // Sleep/wake cycles fired cleanly and tracked exact sleep durations.
        assert!(r1.stage2.sleep_outages.total_sleep_events >= 3);
        assert!(r1.stage2.sleep_outages.total_wake_events >= 3);
        assert!(!r1.stage2.sleep_outages.per_host_sleep_ns.is_empty());

        // 30% departure (3 of 10 hosts) including original publisher host-0.
        assert_eq!(r1.stage2.departures.len(), 1);
        let dep = &r1.stage2.departures[0];
        assert!(dep.departed_original_publisher);
        assert_eq!(dep.departed_hosts.len(), 3);
        assert!(dep.departed_hosts.contains(&0));
        assert_eq!(dep.pre_depart_bytes, 9 * 4096);
        assert_eq!(dep.verifiable_surviving_bytes, 9 * 4096);
        assert_eq!(dep.data_loss_fraction(), Some(0.0));
        assert!(!dep.replica_timeline.is_empty());
        assert!(dep.recovery_completed);
        assert!(dep.t_safe_k2_ns.is_some());
        assert!(dep.t_restored_ns.is_some());
        assert!(dep.t_safe_k2_ns.unwrap() <= dep.t_restored_ns.unwrap());
        assert!(dep.t_restored_ns.unwrap() <= dep.deadline_ns);

        // Continuous durable storage timeline captured initial, warmup, departure, repair, and t_end samples.
        assert!(r1.stage2.storage_timeline.samples.len() >= 4);
        assert!(r1.stage2.storage_timeline.window_durable_byte_ns > 0);
        assert!(
            r1.stage2
                .storage_timeline
                .storage_gb_per_useful_gb()
                .unwrap()
                >= 2.0
        );
    }

    #[test]
    fn continuous_storage_sampling_prevents_last_second_deletion_gaming() {
        use crate::stage2::{DurableStorageSample, DurableStorageTimeline};

        // 100_000 B held for 89s of a 90s [10s, 100s] window, then deleted to 50_000 B for the final 1s.
        let s = |sec: u64, bytes: u64| DurableStorageSample {
            at_ns: sec * 1_000_000_000,
            total_honest_durable_bytes: bytes,
            total_honest_durable_object_bytes: bytes,
            total_honest_durable_metadata_bytes: 0,
            surviving_honest_hosts: 3,
            u_corpus_bytes: 25_000,
        };
        let tl = DurableStorageTimeline::from_samples(
            10 * 1_000_000_000,
            100 * 1_000_000_000,
            vec![s(0, 100_000), s(10, 100_000), s(99, 50_000), s(100, 50_000)],
        );
        let expected_integral: u128 =
            100_000u128 * 89_000_000_000u128 + 50_000u128 * 1_000_000_000u128;
        assert_eq!(tl.window_durable_byte_ns, expected_integral);
        let mean = tl.time_weighted_mean_durable_bytes().unwrap();
        assert!(
            mean > 99_400.0 && mean < 99_500.0,
            "time-weighted mean ({mean}) must reflect 89s at 100KB rather than final 50KB"
        );
        let ratio = tl.storage_gb_per_useful_gb().unwrap();
        assert!(ratio > 3.97 && ratio < 3.98);
    }

    #[test]
    fn mixed_dual_link_profile_scenario_runs_deterministically_across_direct_nat_and_tor_cohorts() {
        let dual_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles/dual.json");
        let dual_profile =
            LoadedLinkProfile::from_path(&dual_path).expect("load calibrated dual.json");

        let manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "stage2-dual-profile-mixed-cohorts",
                "windows": {
                    "warmup_ms": 8000,
                    "measurement_ms": 32000,
                    "read_timeout_ms": 6000
                },
                "hosts": {
                    "count": 8,
                    "storage_budget_bytes": 10485760,
                    "cohorts": [
                        { "cohort": "fiber", "count": 2 },
                        { "cohort": "direct", "count": 2 },
                        { "cohort": "nat_broadband", "count": 2 },
                        { "cohort": "tor", "count": 2 }
                    ],
                    "peer_order": "seeded_shuffle",
                    "request_timeout_ms": 3000,
                    "max_retries_per_peer": 1
                },
                "dag": {
                    "depth": 2,
                    "fan_out": 2,
                    "leaf_bytes": 8192,
                    "publish_mode": "keyed",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                },
                "replication": {
                    "k_target": 3,
                    "reconcile_interval_ms": 2000,
                    "initial_jitter_max_ms": 500,
                    "wake_jitter_max_ms": 200,
                    "warmup_convergence_ms": 8000
                },
                "edits": [
                    {
                        "at_ms": 18000,
                        "convergence_deadline_ms": 14000,
                        "editor_host": 0,
                        "leaf_index": 2,
                        "mutation": "replace",
                        "new_leaf_bytes": 12288
                    }
                ],
                "workload": {
                    "requests": [
                        { "at_ms": 9000, "reader_host": 2, "leaf_index": 0 },
                        { "at_ms": 10000, "reader_host": 4, "leaf_index": 1 },
                        { "at_ms": 11000, "reader_host": 6, "leaf_index": 3 },
                        { "at_ms": 33000, "reader_host": 7, "leaf_index": 2 }
                    ]
                }
            }"#,
        )
        .expect("valid dual-profile manifest");

        let loaded_scenario = LoadedScenario {
            manifest,
            sha256: "0".repeat(64),
        };
        let report1 = run_scenario(
            &loaded_scenario,
            &dual_profile,
            &[3000, 3001],
            Some("dual-v1"),
        )
        .expect("dual run 1");
        let report2 = run_scenario(
            &loaded_scenario,
            &dual_profile,
            &[3000, 3001],
            Some("dual-v1"),
        )
        .expect("dual run 2");

        assert!(report1.all_safety_invariants_passed);
        assert_eq!(report1.seed_results, report2.seed_results);

        for seed_res in &report1.seed_results {
            // Reads from direct (host 2), NAT (host 4), and Tor-only (hosts 6, 7 — including post-edit leaf 2!) all succeed!
            assert_eq!(seed_res.opening_speed.eligible_read_attempts, 4);
            assert_eq!(seed_res.opening_speed.verified_complete_reads, 4);
            assert!(seed_res.stage2.replication.initial_converged);
            assert!(seed_res.stage2.edits[0].converged);
            assert_eq!(seed_res.stage2.edits[0].objects_changed, 3);
            assert!(seed_res.stage2.community_total_wire.control_total_bytes() > 0);
            assert!(seed_res.stage2.community_total_wire.payload_total_bytes() > 0);
        }
    }
}
