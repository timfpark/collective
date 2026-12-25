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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use collective_host::{
    DagNode, DagNodeEdit, DagTraversalError, DraftAccessGrantResolver, EditDiff, EditError,
    EditOptions, Host, HostCapabilities, HostConfig as CoreHostConfig, OP_GET_OBJECT,
    PublishAccessEnvelope, ReadError, ReadTelemetry, ReplicationConfig, ReplicationError,
    RetireError, RetireOptions, decode_dag_node_object,
};
use collective_object::{
    Cid, FormatPolicy, ObjectBounds, ObjectKey, ObjectRef, decode_object_for_ref,
    verify_and_decode_envelope,
};
use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20Rng, Clock, DeterministicRng, DeterministicRngExt,
    DurationNs, Either, InstantNs, TaskGroup, select_biased,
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
    ScorecardReport, SeedDuplicateTraceCheck, SeedDurability, SeedEditCost, SeedHostingCost,
    SeedOpeningSpeed, SeedRunResult, SeedSafetyInvariants, SuiteProfileEntry, SuiteScorecardReport,
};
use crate::stage2::{
    ActiveEdition, EditionRetirementTelemetry, LogicalLeafEntry, SamplingLocalStore,
    Stage2Observer, WeakStage2Observer, verified_durable_object,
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
                    && dup.opening_speed_scheduled == first.opening_speed_scheduled
                    && dup.opening_speed == first.opening_speed
                    && dup.durability == first.durability
                    && dup.hosting_cost == first.hosting_cost
                    && dup.edit_cost == first.edit_cost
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

struct CollectionReadTruth {
    expected_pages: Arc<BTreeMap<(String, u64), Vec<u8>>>,
    expected_root_cid: Cid,
    expected_book_cids: Arc<BTreeMap<String, Cid>>,
    expected_page_cids: Arc<BTreeMap<(String, u64), Cid>>,
    read_root: ReadRootHandle,
}

#[allow(clippy::too_many_arguments)]
async fn execute_read_target(
    reader_host: &Host,
    reader_index: usize,
    target: ReadTarget,
    col_truth: Option<&Arc<CollectionReadTruth>>,
    obs_read: &Stage2Observer,
    env_resolvers: Option<&Arc<BTreeMap<usize, Arc<DraftAccessGrantResolver>>>>,
    attempt_wire: &OutboundWireCounter,
    read_cancel: CancellationToken,
    local_deadline: Option<(&Arc<dyn Clock>, DurationNs)>,
) -> ReadAttemptOutcome {
    match target {
        ReadTarget::BookPage { book, page } => {
            let truth = col_truth.expect("BookPage target requires Collection dataset");
            let root_target = truth.read_root.for_reader(reader_index);
            let read_result = match &root_target {
                ReadRootTarget::Direct(root_ref) => {
                    let inner_read = pin!(read_page_with_cancel(
                        reader_host,
                        root_ref,
                        &book,
                        page,
                        read_cancel.clone(),
                    ));
                    let mut read_fut = pin!(WithWireCounter::new(attempt_wire.clone(), inner_read));
                    if let Some((clock, deadline_dur)) = local_deadline {
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    } else {
                        read_fut.await
                    }
                }
                ReadRootTarget::ViaEnvelope {
                    envelope_cid,
                    resolver,
                } => {
                    let inner_read = pin!(read_page_via_envelope_with_cancel(
                        reader_host,
                        envelope_cid,
                        resolver.as_ref(),
                        &book,
                        page,
                        read_cancel.clone(),
                    ));
                    let mut read_fut = pin!(WithWireCounter::new(attempt_wire.clone(), inner_read));
                    if let Some((clock, deadline_dur)) = local_deadline {
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    } else {
                        read_fut.await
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
                    let cids_match_truth = page_outcome.root_cid == truth.expected_root_cid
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
            let expected_leaf_cid = active_ed.leaf_entries[leaf_index].cid.clone();

            let read_result = match (&active_ed.envelope_cid, env_resolvers) {
                (Some(env_cid), Some(resolvers)) => {
                    let resolver = resolvers
                        .get(&reader_index)
                        .expect("honest reader must have access envelope resolver");
                    let inner_read = pin!(read_dag_leaf_via_envelope_with_cancel(
                        reader_host,
                        env_cid,
                        resolver.as_ref(),
                        &path,
                        read_cancel.clone(),
                    ));
                    let mut read_fut = pin!(WithWireCounter::new(attempt_wire.clone(), inner_read));
                    if let Some((clock, deadline_dur)) = local_deadline {
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    } else {
                        read_fut.await
                    }
                }
                _ => {
                    let inner_read = pin!(read_dag_leaf_with_cancel(
                        reader_host,
                        &active_ed.root_ref,
                        &path,
                        read_cancel.clone(),
                    ));
                    let mut read_fut = pin!(WithWireCounter::new(attempt_wire.clone(), inner_read));
                    if let Some((clock, deadline_dur)) = local_deadline {
                        match select_biased(read_fut.as_mut(), pin!(clock.sleep(deadline_dur)))
                            .await
                        {
                            Either::First(res) => res,
                            Either::Second(()) => {
                                read_cancel.cancel();
                                read_fut.await
                            }
                        }
                    } else {
                        read_fut.await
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
    }
}

struct ActiveReadGuard(Arc<AtomicUsize>);

impl ActiveReadGuard {
    fn acquire(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(counter))
    }
}

impl Drop for ActiveReadGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct CancelOnDrop(CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn current_sleep_token(
    tokens: &Arc<Mutex<BTreeMap<HostId, CancellationToken>>>,
    host_id: HostId,
) -> CancellationToken {
    let mut guard = tokens.lock().expect("sleep tokens lock poisoned");
    guard.entry(host_id).or_default().clone()
}

/// Execute one deterministic simulation seed end-to-end.
pub fn run_single_seed(
    manifest: &ScenarioManifest,
    profile: &LinkProfileConfig,
    seed: u64,
) -> Result<SeedRunResult, RunError> {
    run_single_seed_inner(
        manifest,
        profile,
        seed,
        None,
        #[cfg(test)]
        false,
    )
}

fn run_single_seed_inner(
    manifest: &ScenarioManifest,
    profile: &LinkProfileConfig,
    seed: u64,
    observer_weak_out: Option<&mut Option<WeakStage2Observer>>,
    #[cfg(test)] force_noop_edit: bool,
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
    if let Some(slot) = observer_weak_out {
        *slot = Some(observer.downgrade());
    }

    // Wire real collective-host::Host instances into collective-sim capabilities.
    let mut honest_hosts: Vec<Arc<Host>> = Vec::with_capacity(honest_count);
    let mut honest_task_groups: Vec<Arc<TaskGroup>> = Vec::with_capacity(honest_count);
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
            observer.downgrade(),
        ));
        honest_task_groups.push(Arc::new(ctx.tasks().child_group()));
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
                let mut leaf_position = 0usize;
                let root_cid = published.root_ref.cid().clone();
                for (book_title, pages) in &published.page_refs {
                    let book_cid = published
                        .book_refs
                        .get(book_title)
                        .expect("published book ref exists")
                        .cid()
                        .clone();
                    for (&page_num, obj_ref) in pages {
                        let byte_len = fixture
                            .expected_pages
                            .get(&(book_title.clone(), page_num))
                            .map_or(0, |b| b.len() as u64);
                        leaf_entries.push(LogicalLeafEntry {
                            cid: obj_ref.cid().clone(),
                            leaf_position,
                            revision: 0,
                            logical_bytes: byte_len,
                            path_cids: vec![
                                root_cid.clone(),
                                book_cid.clone(),
                                obj_ref.cid().clone(),
                            ],
                        });
                        leaf_position = leaf_position.saturating_add(1);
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

                let mut branch_cache = BTreeMap::new();
                let mut leaf_entries = Vec::with_capacity(published.leaf_refs.len());
                for (pos, (r, p)) in published
                    .leaf_refs
                    .iter()
                    .zip(published.leaf_payloads.iter())
                    .enumerate()
                {
                    let (resolved_ref, path_cids) = resolve_dag_leaf_path(
                        &primary_store,
                        None,
                        &published.root_ref,
                        &published.leaf_paths[pos],
                        None,
                        &mut branch_cache,
                    )?;
                    if resolved_ref != *r || path_cids.len() != dag_spec.depth + 1 {
                        return Err(RunError::new(format!(
                            "internal error: synthetic DAG occurrence {pos} resolved to mismatched leaf ref or path length"
                        )));
                    }
                    leaf_entries.push(LogicalLeafEntry {
                        cid: r.cid().clone(),
                        leaf_position: pos,
                        revision: 0,
                        logical_bytes: p.len() as u64,
                        path_cids,
                    });
                }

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

    let fatal_error: Arc<Mutex<Option<RunError>>> = Arc::new(Mutex::new(None));

    // Optionally announce the initial root at t = 0 when replication is active.
    if let Some(rep) = &manifest.replication
        && rep.enabled
        && rep.announce_initial_roots
        && replication_participating.contains(&primary_pub_idx)
    {
        let pub_host = Arc::clone(&primary_pub);
        let root_cid = advertised_initial_root;
        let fatal_init_announce = Arc::clone(&fatal_error);
        let _ = sim.spawn_scenario(async move {
            match pub_host.announce_root(&root_cid).await {
                Ok(_) | Err(ReplicationError::ShutDown | ReplicationError::Cancelled) => {}
                Err(err) => {
                    record_fatal(
                        &fatal_init_announce,
                        RunError::new(format!(
                            "failed to announce initial root on primary publisher host-{primary_pub_idx}: {err}"
                        )),
                    );
                }
            }
        });
    }

    let active_reads: Arc<AtomicUsize> = Arc::new(AtomicUsize::new(0));
    let tail_cancel = CancellationToken::new();
    let t_warm_ns = manifest.windows.t_warm_ns();
    let t_end_ns = manifest.windows.t_end_ns();
    let has_lifecycle_events =
        !manifest.sleep_outages.is_empty() || !manifest.departures.is_empty();

    let departed_tokens: BTreeMap<HostId, CancellationToken> = honest_ids
        .iter()
        .map(|&id| (id, CancellationToken::new()))
        .collect();
    let sleep_tokens: Arc<Mutex<BTreeMap<HostId, CancellationToken>>> = Arc::new(Mutex::new(
        honest_ids
            .iter()
            .map(|&id| (id, CancellationToken::new()))
            .collect(),
    ));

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
        )?;
        for ev in sleep_events {
            let host_id = honest_ids[ev.host_index];
            let obs = observer.clone();
            let sleep_toks = Arc::clone(&sleep_tokens);
            sim.schedule_action_at(InstantNs::from_nanos(ev.at_ns), move |sim| {
                if ev.is_sleep {
                    if sim.host_state(host_id) == Ok(HostState::Running)
                        && sim.sleep_host(host_id).is_ok()
                    {
                        obs.on_host_slept(host_id, ev.at_ns);
                        let old_tok = {
                            let mut guard = sleep_toks.lock().expect("sleep tokens lock poisoned");
                            guard.insert(host_id, CancellationToken::new())
                        };
                        if let Some(tok) = old_tok {
                            tok.cancel();
                        }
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
    // Schedule Stage 2 permanent departures & collect repair horizons
    // -----------------------------------------------------------------------
    let mut departure_deadlines: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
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
            let fatal_dep = Arc::clone(&fatal_error);
            let dep_ids_start = departed_host_ids.clone();
            let dep_tokens_start: Vec<(HostId, CancellationToken)> = departed_host_ids
                .iter()
                .map(|&id| (id, departed_tokens[&id].clone()))
                .collect();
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
                for (host_id, tok) in &dep_tokens_start {
                    if actually_departed.contains(host_id) {
                        tok.cancel();
                    }
                }
                if let Err(err) = obs_start.begin_departure_wave(
                    dep_idx,
                    t_depart_ns,
                    repair_horizon_ns,
                    k_target_dep,
                    &actually_departed,
                    departed_original_publisher,
                ) {
                    record_fatal(
                        &fatal_dep,
                        RunError::new(format!(
                            "departure wave {dep_idx} at {t_depart_ns} ns: {err}"
                        )),
                    );
                }
            })?;

            // Finalize each repair horizon via explicit post-drain stepping
            // (`sim.run_until(deadline_ns)`) rather than an early scheduled
            // action so every event at the inclusive deadline executes first
            // without injecting extra events or perturbing tie-breaking.
            departure_deadlines
                .entry(deadline_ns)
                .or_default()
                .push(dep_idx);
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

        struct PreparedScheduledEdit {
            edit_index: usize,
            spec: crate::config::EditEventSpec,
            target_leaves: Vec<usize>,
            editor_id: HostId,
            editor_host: Arc<Host>,
            editor_store: SimLocalStore,
            editor_tasks: Arc<TaskGroup>,
            editor_participating: bool,
        }

        let mut prepared_edits = Vec::with_capacity(manifest.edits.len());
        for (edit_idx, (edit_spec, target_leaves)) in
            manifest.edits.iter().zip(materialized_targets).enumerate()
        {
            let editor_idx = edit_spec.editor_host;
            let editor_id = honest_ids[editor_idx];
            let editor_store = sim.host_store(editor_id)?;
            observer.register_scheduled_edit(
                edit_idx,
                edit_spec.at_ns,
                edit_spec.allow_concurrent_reads,
                editor_id,
                effective_k_target,
                target_leaves.clone(),
            );
            prepared_edits.push(PreparedScheduledEdit {
                edit_index: edit_idx,
                spec: edit_spec.clone(),
                target_leaves,
                editor_id,
                editor_host: Arc::clone(&honest_hosts[editor_idx]),
                editor_store,
                editor_tasks: Arc::clone(&honest_task_groups[editor_idx]),
                editor_participating: replication_participating.contains(&editor_idx),
            });
        }

        let sim_clock = sim.clock();
        let edit_end_cancel = tail_cancel.child_token();
        let leaf_compression = dag_spec.leaf_compression;
        let default_pin_roots = dag_spec.pin_published_roots;
        let recipient_keys_opt = envelope_recipient_keys.clone();
        let obs_edits = observer.clone();
        let fatal_edits = Arc::clone(&fatal_error);
        let active_reads_edits = Arc::clone(&active_reads);

        // Single sequential driver guarantees edits execute in strict
        // R0 -> R1 -> R2 ... order with isolated propagation measurement
        // windows even when an earlier edit awaits allow_remote_fetch.
        let _ = sim.spawn_scenario(async move {
            for prepared in prepared_edits {
                let edit_idx = prepared.edit_index;
                let edit_spec = prepared.spec;
                let editor_idx = edit_spec.editor_host;
                let editor_id = prepared.editor_id;
                let target_leaves = prepared.target_leaves;

                let now = sim_clock.now().as_nanos();
                if edit_spec.at_ns > now {
                    let wait_start =
                        pin!(sim_clock.sleep(DurationNs::from_nanos(edit_spec.at_ns - now)));
                    let wait_end = pin!(edit_end_cancel.cancelled());
                    if matches!(select_biased(wait_end, wait_start).await, Either::First(())) {
                        break;
                    }
                }
                if edit_end_cancel.is_cancelled() {
                    break;
                }

                let start_ns = sim_clock.now().as_nanos();
                if !obs_edits.is_host_running(editor_id) {
                    record_fatal(
                        &fatal_edits,
                        RunError::new(format!(
                            "scheduled edit[{edit_idx}] at {start_ns}ns cannot run: editor host-{editor_idx} is not running"
                        )),
                    );
                    return;
                }

                let pin_new_root = edit_spec.pin_new_root.unwrap_or(default_pin_roots);
                let prev_edition = obs_edits.latest_edition();
                let new_edition_index = prev_edition.edition_index + 1;
                let revision = new_edition_index as u64;

                let mut dag_edits = Vec::with_capacity(target_leaves.len());
                let mut updated_payloads = prev_edition.leaf_payloads.clone();
                for &leaf_idx in &target_leaves {
                    let old_bytes = &prev_edition.leaf_payloads[leaf_idx];
                    #[cfg(test)]
                    let new_bytes = if force_noop_edit {
                        old_bytes.clone()
                    } else {
                        mutate_dag_leaf_payload(old_bytes, leaf_idx, revision, edit_spec.mutation)
                    };
                    #[cfg(not(test))]
                    let new_bytes =
                        mutate_dag_leaf_payload(old_bytes, leaf_idx, revision, edit_spec.mutation);
                    updated_payloads[leaf_idx] = new_bytes.clone();
                    dag_edits.push(DagNodeEdit::set_leaf_compressed(
                        prev_edition.leaf_paths[leaf_idx].clone(),
                        new_bytes,
                        leaf_compression,
                    ));
                }

                let mut edit_opts = EditOptions::new()
                    .with_pin_roots(pin_new_root)
                    .with_allow_remote_fetch(edit_spec.allow_remote_fetch)
                    .with_previous_root_members(prev_edition.member_cids.iter().cloned())
                    .with_require_exact_diff(true);
                if let Some(keys) = &recipient_keys_opt {
                    edit_opts = edit_opts.with_access_envelope(
                        PublishAccessEnvelope::for_draft_recipients(keys.clone()),
                    );
                }

                // Preparation phase (may await remote fetches when
                // allow_remote_fetch = true). ADR 0008 starts propagation
                // timing and wire measurement strictly at the local commit.
                let outcome = match prepared
                    .editor_host
                    .edit_dag_nodes_with_cancel(
                        &prev_edition.root_ref,
                        dag_edits,
                        &edit_opts,
                        edit_end_cancel.child_token(),
                    )
                    .await
                {
                    Ok(out) => out,
                    Err(EditError::Read {
                        source: ReadError::Cancelled { .. },
                        ..
                    }) if edit_end_cancel.is_cancelled() => {
                        // Preparation remained pending at t_end; leave this
                        // and any subsequent edits recorded as uncommitted.
                        break;
                    }
                    Err(EditError::NoOpEdit { root_cid, .. }) => {
                        record_fatal(
                            &fatal_edits,
                            RunError::new(format!(
                                "invalid edit cost benchmark: scheduled edit[{edit_idx}] on host-{editor_idx} produced a no-op (R2 == R1 == {root_cid}; ADR 0008 forbids no-op edits)"
                            )),
                        );
                        return;
                    }
                    Err(err) => {
                        record_fatal(
                            &fatal_edits,
                            RunError::new(format!(
                                "scheduled edit[{edit_idx}] on host-{editor_idx} failed: {err}"
                            )),
                        );
                        return;
                    }
                };

                if edit_end_cancel.is_cancelled() {
                    break;
                }

                let commit_at_ns = prepared.editor_host.clock().now().as_nanos();
                if !edit_spec.allow_concurrent_reads
                    && active_reads_edits.load(Ordering::SeqCst) > 0
                {
                    record_fatal(
                        &fatal_edits,
                        RunError::new(format!(
                            "scheduled quiet edit[{edit_idx}] committed at {commit_at_ns}ns encountered {} in-flight read attempt(s)",
                            active_reads_edits.load(Ordering::SeqCst)
                        )),
                    );
                    return;
                }
                let wire_at_commit = obs_edits.snapshot_community_edit_wire();
                let deadline_ns = commit_at_ns.saturating_add(edit_spec.convergence_deadline_ns);

                let (exact_new_cids, exact_new_bytes) = match &outcome.diff {
                    EditDiff::Exact {
                        new_cids,
                        new_bytes,
                    } => (new_cids.clone(), *new_bytes),
                    EditDiff::Uncertain { incomplete_at, .. } => {
                        record_fatal(
                            &fatal_edits,
                            RunError::new(format!(
                                "scheduled edit[{edit_idx}] returned uncertain diff at {incomplete_at}"
                            )),
                        );
                        return;
                    }
                };

                if let Err(err) = validate_committed_edit_not_noop(
                    edit_idx,
                    prev_edition.root_ref.cid(),
                    outcome.root_ref.cid(),
                    &exact_new_cids,
                ) {
                    record_fatal(&fatal_edits, err);
                    return;
                }

                if pin_new_root {
                    let mut new_pins = vec![outcome.root_ref.cid().clone()];
                    if let Some(env) = &outcome.access_envelope {
                        new_pins.push(env.cid.clone());
                    }
                    obs_edits.add_expected_pins(editor_id, &new_pins);
                }

                // Synchronously resolve exact Merkle paths for all leaves under
                // the newly committed root `R2` (both mutated leaves and
                // unchanged leaves whose ancestors up to `R2` changed) strictly
                // from read-only durable snapshots (zero trace events).
                let mutated_set: BTreeSet<usize> = target_leaves.iter().copied().collect();
                let mut branch_cache = BTreeMap::new();
                let mut updated_leaf_entries = prev_edition.leaf_entries.clone();
                for (leaf_idx, entry) in updated_leaf_entries.iter_mut().enumerate() {
                    let fallback_prev = (!mutated_set.contains(&leaf_idx))
                        .then_some(entry.path_cids.as_slice());
                    match resolve_dag_leaf_path(
                        &prepared.editor_store,
                        Some(&obs_edits),
                        &outcome.root_ref,
                        &prev_edition.leaf_paths[leaf_idx],
                        fallback_prev,
                        &mut branch_cache,
                    ) {
                        Ok((resolved_ref, path_cids)) => {
                            if mutated_set.contains(&leaf_idx) {
                                *entry = LogicalLeafEntry {
                                    cid: resolved_ref.cid().clone(),
                                    leaf_position: leaf_idx,
                                    revision,
                                    logical_bytes: updated_payloads[leaf_idx].len() as u64,
                                    path_cids,
                                };
                            } else {
                                entry.path_cids = path_cids;
                            }
                        }
                        Err(err) => {
                            record_fatal(&fatal_edits, err);
                            return;
                        }
                    }
                }

                let new_member_cids = collect_visible_member_cids_from_observer(
                    &obs_edits,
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

                let converged_token = CancellationToken::new();
                obs_edits.commit_edit_edition(
                    edit_idx,
                    commit_at_ns,
                    deadline_ns,
                    prev_edition.root_ref.cid().clone(),
                    new_edition,
                    exact_new_cids,
                    exact_new_bytes,
                    wire_at_commit,
                    converged_token.clone(),
                );

                if prepared.editor_participating {
                    if !prepared.editor_host.track_root(advertised_root.clone()) {
                        record_fatal(
                            &fatal_edits,
                            RunError::new(format!(
                                "scheduled edit[{edit_idx}]: failed to track new root on host-{editor_idx} (tracked root table full)"
                            )),
                        );
                        return;
                    }
                    if edit_spec.announce {
                        let announce_host = Arc::clone(&prepared.editor_host);
                        let announce_root_cid = advertised_root;
                        let fatal_announce = Arc::clone(&fatal_edits);
                        let _ = prepared.editor_tasks.spawn(async move {
                            match announce_host.announce_root(&announce_root_cid).await {
                                Ok(_)
                                | Err(ReplicationError::ShutDown | ReplicationError::Cancelled) => {
                                }
                                Err(err) => {
                                    record_fatal(
                                        &fatal_announce,
                                        RunError::new(format!(
                                            "scheduled edit[{edit_idx}]: failed to announce new root on host-{editor_idx}: {err}"
                                        )),
                                    );
                                }
                            }
                        });
                    }
                }

                // Wait for convergence, propagation deadline, or t_end before
                // starting any subsequent edit so windows remain isolated.
                if !converged_token.is_cancelled() {
                    let wait_converged = pin!(converged_token.cancelled());
                    let wait_end = pin!(edit_end_cancel.cancelled());
                    let wait_deadline = pin!(sim_clock.sleep(DurationNs::from_nanos(
                        edit_spec.convergence_deadline_ns
                    )));
                    let wait_stop = pin!(select_biased(wait_end, wait_deadline));
                    match select_biased(wait_converged, wait_stop).await {
                        Either::First(()) => {}
                        Either::Second(Either::First(())) => break,
                        Either::Second(Either::Second(())) => {
                            obs_edits.finalize_edit_window(edit_idx, deadline_ns);
                        }
                    }
                }
            }
        });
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
                            .with_untrack_roots(untrack_root)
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

    let t_read_max = manifest.windows.read_timeout;
    let collection_truth = collection_truth.map(Arc::new);

    for item in scheduled_reads {
        let reader_host = Arc::clone(&honest_hosts[item.reader_index]);
        let reader_index = item.reader_index;
        let reader_id = honest_ids[reader_index];
        let reader_tasks = Arc::clone(&honest_task_groups[reader_index]);
        let col_truth = collection_truth.clone();
        let obs_read = observer.clone();
        let env_resolvers = envelope_resolvers.clone();
        let completed_queue = Arc::clone(&completed_queue);
        let accumulator = Arc::clone(&accumulator);
        let active_reads_item = Arc::clone(&active_reads);
        let fatal_reads = Arc::clone(&fatal_error);
        let tail_cancel_child = tail_cancel.child_token();
        let departed_tok = departed_tokens[&reader_id].clone();
        let sleep_toks = Arc::clone(&sleep_tokens);

        sim.schedule_action_at(InstantNs::from_nanos(item.at_ns), move |sim| {
            if let Some((edit_idx, commit_ns, deadline_ns)) = obs_read.active_quiet_edit_window() {
                record_fatal(
                    &fatal_reads,
                    RunError::new(format!(
                        "scheduled read on host-{reader_index} at {}ns started during active quiet edit[{edit_idx}] propagation window [{commit_ns}ns, {deadline_ns}ns]",
                        item.at_ns
                    )),
                );
                return;
            }

            if item.eligible {
                let mut acc = accumulator.lock().expect("accumulator lock poisoned");
                acc.eligible_read_attempts = acc.eligible_read_attempts.saturating_add(1);
                acc.pending_eligible_reads = acc.pending_eligible_reads.saturating_add(1);
            }

            let target = item.target;
            let eligible = item.eligible;

            if !has_lifecycle_events {
                // Preserve exact Stage 1 task-ownership and trace behavior
                // when no sleep/departure lifecycle events are configured.
                let active_guard = ActiveReadGuard::acquire(&active_reads_item);
                let _ = sim.spawn_scenario(async move {
                    let _active_guard = active_guard;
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

                    let outcome = execute_read_target(
                        &reader_host,
                        reader_index,
                        target,
                        col_truth.as_ref(),
                        &obs_read,
                        env_resolvers.as_ref(),
                        &attempt_wire,
                        read_cancel,
                        Some((&clock, deadline_dur)),
                    )
                    .await;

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
                return;
            }

            // Lifecycle-aware path: sleeping/departed hosts cannot initiate
            // local or remote reads, and in-flight reads run on the reader's
            // own TaskGroup so sleep_host freezes them and depart_host cancels
            // them while a scenario-level watcher enforces wall-clock timeout.
            if sim.host_state(reader_id) != Ok(HostState::Running) {
                completed_queue
                    .lock()
                    .expect("completed read queue lock poisoned")
                    .push_back(CompletedReadEvent {
                        eligible,
                        ttfp_ns: 0,
                        wire_bytes: 0,
                        outcome: ReadAttemptOutcome::Failed {
                            remote_fetches: 0,
                            corrupt_rejections: 0,
                            local_corrupt: false,
                        },
                    });
                return;
            }

            let sim_clock = sim.clock();
            let start_ns = sim_clock.now().as_nanos();
            let deadline_dur = if eligible {
                t_read_max
            } else {
                let remaining = t_end_ns.saturating_sub(start_ns);
                DurationNs::from_nanos(t_read_max.as_nanos().min(remaining))
            };
            let attempt_wire = OutboundWireCounter::new();
            let read_cancel = CancellationToken::new();
            let done_signal = CancellationToken::new();
            let recorded = Arc::new(AtomicBool::new(false));

            let host_wire = attempt_wire.clone();
            let host_cancel = read_cancel.clone();
            let done_guard = CancelOnDrop(done_signal.clone());
            let host_recorded = Arc::clone(&recorded);
            let host_queue = Arc::clone(&completed_queue);
            let host_sim_clock = sim_clock.clone();
            let host_obs = obs_read.clone();

            let spawn_res = reader_tasks.spawn(async move {
                let _done_guard = done_guard;
                if host_recorded.load(Ordering::SeqCst) {
                    return;
                }
                let outcome = execute_read_target(
                    &reader_host,
                    reader_index,
                    target,
                    col_truth.as_ref(),
                    &host_obs,
                    env_resolvers.as_ref(),
                    &host_wire,
                    host_cancel,
                    None,
                )
                .await;

                if !host_recorded.swap(true, Ordering::SeqCst) {
                    let end_ns = host_sim_clock.now().as_nanos();
                    host_queue
                        .lock()
                        .expect("completed read queue lock poisoned")
                        .push_back(CompletedReadEvent {
                            eligible,
                            ttfp_ns: end_ns.saturating_sub(start_ns),
                            wire_bytes: host_wire.total_wire_bytes(),
                            outcome,
                        });
                }
            });

            if spawn_res.is_err() {
                if !recorded.swap(true, Ordering::SeqCst) {
                    completed_queue
                        .lock()
                        .expect("completed read queue lock poisoned")
                        .push_back(CompletedReadEvent {
                            eligible,
                            ttfp_ns: 0,
                            wire_bytes: 0,
                            outcome: ReadAttemptOutcome::Failed {
                                remote_fetches: 0,
                                corrupt_rejections: 0,
                                local_corrupt: false,
                            },
                        });
                }
                return;
            }

            let watcher_tail = if eligible {
                CancellationToken::new()
            } else {
                tail_cancel_child
            };
            let active_guard = ActiveReadGuard::acquire(&active_reads_item);
            let _ = sim.spawn_scenario(async move {
                let _active_guard = active_guard;
                let wait_done = pin!(done_signal.cancelled());
                let wait_dep = pin!(departed_tok.cancelled());
                let wait_tail = pin!(watcher_tail.cancelled());
                let wait_deadline = pin!(sim_clock.sleep(deadline_dur));
                let wait_tail_or_deadline = pin!(select_biased(wait_tail, wait_deadline));
                let wait_stop = pin!(select_biased(wait_dep, wait_tail_or_deadline));

                match select_biased(wait_done, wait_stop).await {
                    Either::First(()) => {}
                    Either::Second(Either::First(())) => {
                        read_cancel.cancel();
                    }
                    Either::Second(Either::Second(_)) => {
                        read_cancel.cancel();
                        if obs_read.is_host_running(reader_id) {
                            let sleep_tok = current_sleep_token(&sleep_toks, reader_id);
                            let wait_dep2 = pin!(departed_tok.cancelled());
                            let wait_sleep2 = pin!(sleep_tok.cancelled());
                            let wait_dep_or_sleep = pin!(select_biased(wait_dep2, wait_sleep2));
                            let _ = select_biased(pin!(done_signal.cancelled()), wait_dep_or_sleep)
                                .await;
                        }
                    }
                }

                // Always guarantee a single CompletedReadEvent even when the
                // host TaskGroup synchronously dropped the read future on
                // permanent departure (signaling `done_signal` without having
                // recorded an outcome).
                if !recorded.swap(true, Ordering::SeqCst) {
                    let end_ns = sim_clock.now().as_nanos();
                    completed_queue
                        .lock()
                        .expect("completed read queue lock poisoned")
                        .push_back(CompletedReadEvent {
                            eligible,
                            ttfp_ns: end_ns.saturating_sub(start_ns),
                            wire_bytes: attempt_wire.total_wire_bytes(),
                            outcome: ReadAttemptOutcome::Failed {
                                remote_fetches: 0,
                                corrupt_rejections: 0,
                                local_corrupt: false,
                            },
                        });
                }
            });
        })?;
    }

    // Finalize any repair horizons strictly before t_warm after draining all
    // events at each inclusive deadline, then stop strictly before t_warm to
    // capture exact [t_warm, t_end] wire & storage boundary snapshots without
    // perturbing events, tie-breaking, or traces.
    let finalize_waves_at = |deadline_ns: u64, dep_indices: &[usize]| {
        for &dep_idx in dep_indices {
            if let Err(err) = observer.finalize_departure_wave(dep_idx, deadline_ns) {
                record_fatal(
                    &fatal_error,
                    RunError::new(format!(
                        "finalize departure wave {dep_idx} at {deadline_ns} ns: {err}"
                    )),
                );
            }
        }
    };

    for (&deadline_ns, dep_indices) in departure_deadlines.range(..t_warm_ns) {
        sim.run_until(InstantNs::from_nanos(deadline_ns))?;
        finalize_waves_at(deadline_ns, dep_indices);
    }

    if t_warm_ns > 0 {
        sim.run_before(InstantNs::from_nanos(t_warm_ns))?;
    }
    observer.snapshot_at_warm(t_warm_ns);

    // Step through each repair deadline in [t_warm, t_end] and up to exact
    // t_end, draining every simulator event at each inclusive deadline before
    // freezing its departure wave's durable union, replica history, and wire
    // split.
    for (&deadline_ns, dep_indices) in departure_deadlines.range(t_warm_ns..=t_end_ns) {
        sim.run_until(InstantNs::from_nanos(deadline_ns))?;
        finalize_waves_at(deadline_ns, dep_indices);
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
    let stage2 = observer
        .finish(
            t_warm_ns,
            t_end_ns,
            per_host_protocol_state,
            per_host_replication_stats,
        )
        .map_err(|err| RunError::new(format!("stage2 finalize failed: {err}")))?;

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
    for group in &honest_task_groups {
        group.shutdown();
    }
    drop(honest_task_groups);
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
            durable_object_bytes: usage.durable_object_bytes,
            durable_metadata_bytes: usage.durable_metadata_bytes,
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

    let durability = if manifest.has_stage2_durability() {
        Some(
            SeedDurability::from_departures(&stage2.departures)
                .map_err(|err| RunError::new(err.to_string()))?,
        )
    } else {
        None
    };

    let hosting_cost = if manifest.has_stage2_hosting_cost() {
        Some(SeedHostingCost::from_stage2(&stage2).map_err(|err| RunError::new(err.to_string()))?)
    } else {
        None
    };

    let edit_cost = if manifest.has_stage2_edit_cost() {
        Some(
            SeedEditCost::from_edits(&stage2.edits)
                .map_err(|err| RunError::new(err.to_string()))?,
        )
    } else {
        None
    };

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
        opening_speed_scheduled: manifest.has_opening_speed(),
        opening_speed,
        durability,
        hosting_cost,
        edit_cost,
        safety,
        total_honest_tx_bytes,
        total_honest_rx_bytes,
        total_honest_requests_sent,
        stage2,
    })
}

fn validate_committed_edit_not_noop(
    edit_index: usize,
    previous_root_cid: &Cid,
    new_root_cid: &Cid,
    exact_new_cids: &[Cid],
) -> Result<(), RunError> {
    if new_root_cid == previous_root_cid || exact_new_cids.is_empty() {
        return Err(RunError::new(format!(
            "invalid edit cost benchmark: scheduled edit[{edit_index}] committed a no-op (R2 == R1, changed_objects={}; ADR 0008 forbids no-op edits)",
            exact_new_cids.len()
        )));
    }
    Ok(())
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

const MAX_SLEEP_EVENTS: usize = 200_000;

struct ScheduledSleepEvent {
    at_ns: u64,
    host_index: usize,
    is_sleep: bool,
}

fn materialize_sleep_events(
    specs: &[crate::config::SleepOutageSpec],
    honest_count: usize,
    primary_pub_idx: usize,
    t_end_ns: u64,
    rng: &mut ChaCha20Rng,
) -> Result<Vec<ScheduledSleepEvent>, RunError> {
    let empty_excluded = BTreeSet::new();
    let mut per_host_intervals: BTreeMap<usize, Vec<(u64, u64)>> = BTreeMap::new();
    let mut raw_event_count = 0usize;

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
            while sleep_at < spec.until_ns && sleep_at < t_end_ns {
                let wake_at = sleep_at.saturating_add(spec.duration_ns).min(t_end_ns);
                let delta = 1 + usize::from(wake_at > sleep_at && wake_at <= t_end_ns);
                raw_event_count = raw_event_count.saturating_add(delta);
                if raw_event_count > MAX_SLEEP_EVENTS {
                    return Err(RunError::new(format!(
                        "sleep_outages schedule exceeds maximum supported sleep/wake event limit ({MAX_SLEEP_EVENTS}); reduce repetition frequency or host count"
                    )));
                }
                per_host_intervals
                    .entry(host_index)
                    .or_default()
                    .push((sleep_at, wake_at));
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

    // Merge intersecting and adjacent intervals per host so overlapping or
    // back-to-back outages never wake a host prematurely under any tie-breaking
    // mode.
    let mut events = Vec::new();
    for (host_index, mut intervals) in per_host_intervals {
        intervals.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(intervals.len());
        for (start, end) in intervals {
            if let Some(last) = merged.last_mut()
                && start <= last.1
            {
                last.1 = last.1.max(end);
            } else {
                merged.push((start, end));
            }
        }
        for (start, end) in merged {
            events.push(ScheduledSleepEvent {
                at_ns: start,
                host_index,
                is_sleep: true,
            });
            if end > start && end <= t_end_ns {
                events.push(ScheduledSleepEvent {
                    at_ns: end,
                    host_index,
                    is_sleep: false,
                });
            }
        }
    }

    events.sort_by_key(|e| (e.at_ns, e.host_index, e.is_sleep));
    Ok(events)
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

fn resolve_dag_leaf_path(
    primary_store: &SimLocalStore,
    observer: Option<&Stage2Observer>,
    root_ref: &ObjectRef,
    path: &[Vec<u8>],
    fallback_prev_path: Option<&[Cid]>,
    branch_cache: &mut BTreeMap<Cid, BTreeMap<Vec<u8>, ObjectRef>>,
) -> Result<(ObjectRef, Vec<Cid>), RunError> {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let mut current_ref = root_ref.clone();
    let mut path_cids = Vec::with_capacity(path.len() + 1);
    path_cids.push(current_ref.cid().clone());

    for (depth, key) in path.iter().enumerate() {
        let cur_cid = current_ref.cid().clone();
        if !branch_cache.contains_key(&cur_cid) {
            let raw_opt = verified_durable_object(primary_store, &cur_cid)
                .or_else(|| observer.and_then(|o| o.lookup_durable_object_any_honest(&cur_cid)));
            let Some(raw) = raw_opt else {
                // An unchanged interior branch may already have been lost in an
                // earlier departure wave; preserve the exact expected suffix so
                // subsequent Merkle-path checks accurately report the missing hop.
                if let Some(prev) = fallback_prev_path
                    && prev.len() == path.len() + 1
                {
                    path_cids.extend(prev[depth + 1..].iter().cloned());
                    let leaf_cid = prev.last().expect("non-empty prev path").clone();
                    return Ok((ObjectRef::public(leaf_cid), path_cids));
                }
                return Err(RunError::new(format!(
                    "internal error: DAG ancestor {cur_cid} missing from durable store at depth {depth}"
                )));
            };
            let decoded =
                decode_object_for_ref(&current_ref, &raw, &bounds, policy).map_err(|e| {
                    RunError::new(format!(
                        "internal error: failed to decode DAG ancestor at depth {depth}: {e}"
                    ))
                })?;
            let node = decode_dag_node_object(&decoded, &bounds, policy).map_err(|e| {
                RunError::new(format!(
                    "internal error: failed to decode DagNode at depth {depth}: {e}"
                ))
            })?;
            match node {
                DagNode::Branch(children) => {
                    branch_cache.insert(cur_cid.clone(), children);
                }
                DagNode::Leaf(_) => {
                    return Err(RunError::new(format!(
                        "internal error: unexpected Leaf at interior depth {depth}"
                    )));
                }
            }
        }
        let children = branch_cache.get(&cur_cid).expect("branch cached above");
        current_ref = children.get(key).cloned().ok_or_else(|| {
            RunError::new(format!(
                "internal error: DAG missing child key at depth {depth}"
            ))
        })?;
        path_cids.push(current_ref.cid().clone());
    }
    Ok((current_ref, path_cids))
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
        assert!(e0.committed);
        assert_eq!(e0.edition_index, Some(1));
        assert_eq!(e0.objects_changed, 3);
        assert!(e0.converged);
        assert!(e0.t_propagated_ns.unwrap() <= e0.deadline_ns.unwrap());
        assert!(e0.bytes_sent_per_edit > 0);
        assert_eq!(e0.mutated_leaf_indices, vec![10]);

        // Edit 1: subtree_prefix [0] updates 4 leaves + 1 branch + 1 root = 6 DAG objects.
        let e1 = &collected.stage2.edits[1];
        assert!(e1.committed);
        assert_eq!(e1.edition_index, Some(2));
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

    #[test]
    fn observer_state_released_after_seed_completion_and_error_exit() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // 1. Successful Stage 2 seed with surviving honest hosts releases observer.
        let ok_manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "observer-drop-ok",
                "windows": { "warmup_ms": 500, "measurement_ms": 2000 },
                "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 512, "publisher_hosts": [0] },
                "replication": { "k_target": 2, "reconcile_interval_ms": 400, "warmup_convergence_ms": 500 }
            }"#,
        )
        .expect("valid manifest");

        let mut weak_ok = None;
        let res = run_single_seed_inner(&ok_manifest, &profile, 101, Some(&mut weak_ok), false)
            .expect("seed should succeed");
        assert!(res.safety.all_passed());
        assert!(
            weak_ok
                .expect("observer weak handle captured")
                .upgrade()
                .is_none(),
            "Stage2ObserverState must be dropped after run_single_seed returns Ok"
        );

        // 2. Error exit (scheduled edit on a sleeping editor) also releases observer.
        let err_manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "observer-drop-err",
                "windows": { "warmup_ms": 500, "measurement_ms": 4000 },
                "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 512, "publisher_hosts": [0] },
                "sleep_outages": [{ "hosts": [0], "sleep_at_ms": 1000, "duration_ms": 2000 }],
                "edits": [{ "at_ms": 1500, "convergence_deadline_ms": 1000, "editor_host": 0, "leaf_index": 0 }]
            }"#,
        )
        .expect("valid manifest");

        let mut weak_err = None;
        let err = run_single_seed_inner(&err_manifest, &profile, 101, Some(&mut weak_err), false)
            .expect_err("edit on sleeping editor must error");
        assert!(err.to_string().contains("not running"));
        assert!(
            weak_err
                .expect("observer weak handle captured")
                .upgrade()
                .is_none(),
            "Stage2ObserverState must be dropped after run_single_seed returns Err"
        );
    }

    #[test]
    fn slow_link_in_flight_read_crossing_quiet_edit_window_is_blocked() {
        let slow_profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "slow-direct",
                "transport_mode": "direct",
                "default_link": {
                    "preset": "home_broadband",
                    "base_rtt_ms": 1500
                }
            }"#,
        )
        .expect("valid slow profile");

        // Programmatically bypass JSON validation to verify runtime quiet-window
        // enforcement when a slow-link remote read starts before t_edit and is
        // still in flight at t_edit.
        let mut manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "slow-link-quiet-edit-runtime",
                "windows": { "warmup_ms": 500, "measurement_ms": 10000, "read_timeout_ms": 4000 },
                "hosts": {
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 3000
                },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
                "edits": [{
                    "at_ms": 2000,
                    "convergence_deadline_ms": 3000,
                    "editor_host": 0,
                    "leaf_index": 0,
                    "allow_concurrent_reads": true
                }],
                "workload": {
                    "requests": [{ "at_ms": 1800, "reader_host": 1, "leaf_index": 1 }]
                }
            }"#,
        )
        .expect("valid manifest with allow_concurrent_reads=true");
        manifest.edits[0].allow_concurrent_reads = false;

        let err = run_single_seed(&manifest, &slow_profile, 202)
            .expect_err("runtime quiet-window guard must reject active read at t_edit");
        assert!(err.to_string().contains("in-flight read attempt"));
    }

    #[test]
    fn remote_fetching_edit_separates_preparation_handles_pending_at_t_end_and_serializes_delayed_sequence()
     {
        let slow_profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "slow-direct",
                "transport_mode": "direct",
                "default_link": {
                    "preset": "home_broadband",
                    "base_rtt_ms": 800
                }
            }"#,
        )
        .expect("valid slow profile");

        // 1. Remote-fetching editor whose fetch crosses scheduled_at + W_edit_max:
        // commit happens after 1000 + 400 = 1400ms; wire baseline is taken at
        // commit (excluding preparatory fetch bytes), and propagation deadline
        // is commit_at + 400ms rather than leaking through t_end.
        let cross_deadline = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "remote-edit-crosses-deadline",
                "windows": { "warmup_ms": 500, "measurement_ms": 9500, "read_timeout_ms": 4000 },
                "hosts": {
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 4000
                },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
                "replication": { "enabled": false, "k_target": 2 },
                "edits": [{
                    "at_ms": 1000,
                    "convergence_deadline_ms": 400,
                    "editor_host": 1,
                    "leaf_index": 0,
                    "allow_remote_fetch": true,
                    "announce": false
                }]
            }"#,
        )
        .expect("valid manifest");

        let res_cross = run_single_seed(&cross_deadline, &slow_profile, 303)
            .expect("crossing-deadline remote edit should run cleanly");
        assert_eq!(res_cross.stage2.edits.len(), 1);
        let e0 = &res_cross.stage2.edits[0];
        assert!(e0.committed);
        assert_eq!(e0.scheduled_at_ns, 1_000_000_000);
        let commit_ns = e0.t_edit_ns.expect("committed edit must have t_edit_ns");
        assert!(
            commit_ns > 1_400_000_000,
            "remote fetch on 800ms RTT link must commit after scheduled deadline (got {commit_ns}ns)"
        );
        assert_eq!(e0.deadline_ns, Some(commit_ns + 400_000_000));
        assert!(!e0.converged);
        // Preparatory remote fetch traffic happened before commit; post-commit
        // propagation with replication disabled and announce=false sends 0 bytes.
        assert_eq!(e0.bytes_sent_per_edit, 0);
        assert!(res_cross.total_honest_tx_bytes > 0);

        // 2. Remote-fetching editor whose fetch remains pending at t_end:
        // must be explicitly accounted for in stage2.edits as uncommitted.
        let pending_at_end = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "remote-edit-pending-at-end",
                "windows": { "warmup_ms": 500, "measurement_ms": 1000, "read_timeout_ms": 500 },
                "hosts": {
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 5000
                },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
                "replication": { "enabled": false, "k_target": 2 },
                "edits": [{
                    "at_ms": 1000,
                    "convergence_deadline_ms": 400,
                    "editor_host": 1,
                    "leaf_index": 0,
                    "allow_remote_fetch": true
                }]
            }"#,
        )
        .expect("valid manifest");

        let res_pending = run_single_seed(&pending_at_end, &slow_profile, 303)
            .expect("pending-at-t_end remote edit should not error");
        assert_eq!(res_pending.stage2.edits.len(), 1);
        let ep = &res_pending.stage2.edits[0];
        assert!(!ep.committed);
        assert!(!ep.converged);
        assert_eq!(ep.t_edit_ns, None);
        assert_eq!(ep.new_root_cid, None);
        assert_eq!(ep.bytes_sent_per_edit, 0);

        // 3. Delayed first remote-fetching editor followed by a second edit:
        // edits[0] commits after edits[1].at_ms, yet edits are serialized in
        // strict R0 -> R1 -> R2 order with non-overlapping windows and accurate
        // edition_retirements lookup by edition index.
        let delayed_sequence = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "delayed-first-editor-sequence",
                "windows": { "warmup_ms": 500, "measurement_ms": 15500, "read_timeout_ms": 4000 },
                "hosts": {
                    "count": 3,
                    "storage_budget_bytes": 2097152,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 4000
                },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
                "replication": {
                    "k_target": 2,
                    "reconcile_interval_ms": 1200,
                    "initial_jitter_max_ms": 200,
                    "participating_hosts": [0, 2],
                    "warmup_convergence_ms": 500
                },
                "edits": [
                    {
                        "at_ms": 1000,
                        "convergence_deadline_ms": 600,
                        "editor_host": 1,
                        "leaf_index": 0,
                        "allow_remote_fetch": true,
                        "announce": false
                    },
                    {
                        "at_ms": 1700,
                        "convergence_deadline_ms": 3000,
                        "editor_host": 0,
                        "leaf_index": 1,
                        "allow_remote_fetch": true
                    }
                ],
                "edition_retirements": [
                    {
                        "at_ms": 12000,
                        "edition": 1,
                        "mode": "unpin_only"
                    }
                ]
            }"#,
        )
        .expect("valid delayed-sequence manifest");

        let res_seq = run_single_seed(&delayed_sequence, &slow_profile, 303)
            .expect("delayed sequential edits should succeed");
        assert_eq!(res_seq.stage2.edits.len(), 2);
        let seq0 = &res_seq.stage2.edits[0];
        let seq1 = &res_seq.stage2.edits[1];
        assert!(seq0.committed && seq1.committed);
        assert_eq!(seq0.edition_index, Some(1));
        assert_eq!(seq1.edition_index, Some(2));
        assert_eq!(
            seq1.previous_root_cid, seq0.new_root_cid,
            "second edit must chain onto first edit's committed root (R0 -> R1 -> R2)"
        );
        let seq0_end = seq0
            .t_propagated_ns
            .unwrap_or_else(|| seq0.deadline_ns.expect("committed deadline"));
        assert!(
            seq1.t_edit_ns.unwrap() >= seq0_end,
            "second edit must not overlap first edit's propagation window"
        );
        assert_eq!(res_seq.stage2.edition_retirements.len(), 1);
        assert!(
            res_seq.stage2.edition_retirements[0]
                .retired_roots
                .contains(seq0.new_root_cid.as_ref().unwrap()),
            "retirement of edition 1 must target edits[0]'s committed root"
        );
    }

    #[test]
    fn departure_effective_k_target_caps_at_surviving_hosts_and_budgets() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // 1. Fewer surviving hosts than configured k_target: 3 fully replicated
        // hosts, k_target = 3, 1 departs -> 2 surviving complete copies satisfy
        // effective k_target = 2 immediately.
        let fewer_survivors = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "departure-fewer-survivors",
                "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
                "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
                "dag": {
                    "depth": 1,
                    "fan_out": 2,
                    "leaf_bytes": 2048,
                    "publisher_hosts": [0],
                    "initial_replica_hosts": [1, 2]
                },
                "replication": { "enabled": false, "k_target": 3 },
                "departures": [{
                    "at_ms": 1000,
                    "repair_horizon_ms": 2000,
                    "hosts": [2]
                }]
            }"#,
        )
        .expect("valid manifest");

        let res_few = run_single_seed(&fewer_survivors, &profile, 404).expect("run succeeds");
        assert_eq!(res_few.stage2.departures.len(), 1);
        let dep_few = &res_few.stage2.departures[0];
        assert_eq!(dep_few.configured_k_target, 3);
        assert_eq!(dep_few.k_target, 2);
        assert!(dep_few.recovery_completed);
        assert_eq!(dep_few.recovery_time_ns, Some(0));
        assert_eq!(dep_few.time_below_k2_ns, Some(0));

        // 2. Enough surviving hosts (4), but two have tiny storage budgets that
        // cannot hold the dataset -> effective k_target caps at 2.
        let budget_capped = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "departure-budget-capped",
                "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
                "hosts": { "count": 5, "storage_budget_bytes": 1048576 },
                "dag": {
                    "depth": 1,
                    "fan_out": 2,
                    "leaf_bytes": 4096,
                    "publisher_hosts": [0],
                    "initial_replica_hosts": [1, 2]
                },
                "replication": {
                    "enabled": false,
                    "k_target": 3,
                    "host_budgets": { "3": 1024, "4": 1024 }
                },
                "departures": [{
                    "at_ms": 1000,
                    "repair_horizon_ms": 2000,
                    "hosts": [2]
                }]
            }"#,
        )
        .expect("valid manifest");

        let res_cap = run_single_seed(&budget_capped, &profile, 404).expect("run succeeds");
        let dep_cap = &res_cap.stage2.departures[0];
        assert_eq!(dep_cap.configured_k_target, 3);
        assert_eq!(dep_cap.k_target, 2);
        assert!(dep_cap.recovery_completed);
        assert_eq!(dep_cap.recovery_time_ns, Some(0));
    }

    #[test]
    fn overlapping_departure_waves_preserve_earlier_recovery_across_unrelated_flush_but_clear_on_deletion()
     {
        use collective_object::{
            CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
        };
        use collective_storage::MetadataNamespace;

        let mut sim = Simulator::new(SimConfig::new(505));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..4u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }

        let encoded = encode_object(
            &[],
            b"leaf-bytes",
            CompressionCodec::NONE,
            WriteEncryption::None,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("encode test object");
        let cid = encoded.cid().clone();
        let raw: Arc<[u8]> = Arc::from(encoded.raw_bytes());

        // Seed all 4 hosts with durable copy of `cid`.
        for idx in 0..4u64 {
            let store = stores[&HostId::new(idx)].clone();
            let c = cid.clone();
            let r = Arc::clone(&raw);
            sim.block_on(async move {
                store.put_object(&c, r).await.unwrap();
                store.flush().await.unwrap();
            })
            .unwrap();
        }

        let observer = Stage2Observer::new(stores.clone(), transports, false, 3, 1_000);
        observer.register_initial_edition(
            ActiveEdition {
                edition_index: 0,
                root_ref: ObjectRef::public(cid.clone()),
                envelope_cid: None,
                leaf_entries: vec![LogicalLeafEntry {
                    cid: cid.clone(),
                    leaf_position: 0,
                    revision: 0,
                    logical_bytes: 10,
                    path_cids: vec![cid.clone()],
                }],
                leaf_paths: vec![],
                leaf_payloads: vec![b"leaf-bytes".to_vec()],
                member_cids: BTreeSet::from([cid.clone()]),
                retired: false,
                in_u_corpus: true,
            },
            0,
        );

        // Wave 0: host 3 departs at t = 1_000; 3 survivors still hold `cid`, so
        // Wave 0 immediately reaches k_target = 3 at t = 1_000.
        sim.depart_host(HostId::new(3)).unwrap();
        observer
            .begin_departure_wave(0, 1_000, 10_000, 3, &[HostId::new(3)], false)
            .expect("wave 0 target calculation succeeds");

        // Wave 1: host 2 departs at t = 2_000 while Wave 0 is still open,
        // lowering durable replica count from 3 to 2 (< k_target = 3).
        sim.depart_host(HostId::new(2)).unwrap();
        observer
            .begin_departure_wave(1, 2_000, 10_000, 3, &[HostId::new(2)], false)
            .expect("wave 1 target calculation succeeds");

        // Unrelated metadata flush on surviving host 0 at t = 3_000: no replica
        // was deleted, so Wave 0 must NOT lose its earlier t_restored_ns = 1_000!
        let s0 = stores[&HostId::new(0)].clone();
        sim.block_on(async move {
            let ns = MetadataNamespace::new("test.unrelated");
            s0.put_metadata(&ns, b"k", Arc::from(b"v".as_slice()))
                .await
                .unwrap();
            s0.flush().await.unwrap();
        })
        .unwrap();
        observer.on_host_flushed(HostId::new(0), 3_000);
        observer.finalize_departure_wave(0, 4_000).unwrap();

        // Now perform a genuine non-departure deletion on host 1 at t = 5_000
        // (dropping replica count from 2 -> 1 < 2): Wave 1's k2 and k_target
        // recovery MUST be cleared!
        let s1 = stores[&HostId::new(1)].clone();
        let cid_del = cid.clone();
        sim.block_on(async move {
            s1.delete_object(&cid_del).await.unwrap();
            s1.flush().await.unwrap();
        })
        .unwrap();
        observer.on_host_flushed(HostId::new(1), 5_000);
        observer.finalize_departure_wave(1, 6_000).unwrap();

        let telemetry = observer
            .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        let w0 = &telemetry.departures[0];
        assert!(
            w0.recovery_completed,
            "unrelated flush after second departure wave must not clear Wave 0 recovery"
        );
        assert_eq!(w0.t_restored_ns, Some(1_000));
        assert_eq!(w0.t_safe_k2_ns, Some(1_000));

        let w1 = &telemetry.departures[1];
        assert!(
            !w1.recovery_completed,
            "non-departure object deletion must clear Wave 1 recovery"
        );
        assert_eq!(w1.t_restored_ns, None);
        assert_eq!(w1.t_safe_k2_ns, None);
    }

    #[test]
    fn overlapping_and_adjacent_sleep_outages_merge_under_both_tie_breaking_modes_and_limit_errors()
    {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        for tie_breaking in ["strict", "chaos"] {
            let manifest = ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "sleep-merge-{tie_breaking}",
                    "tie_breaking": "{tie_breaking}",
                    "windows": {{ "warmup_ms": 500, "measurement_ms": 20000 }},
                    "hosts": {{ "count": 3, "storage_budget_bytes": 1048576 }},
                    "dag": {{ "depth": 1, "fan_out": 2, "leaf_bytes": 512, "publisher_hosts": [0] }},
                    "sleep_outages": [
                        {{ "hosts": [1], "sleep_at_ms": 1000, "duration_ms": 4000 }},
                        {{ "hosts": [1], "sleep_at_ms": 3000, "duration_ms": 5000 }},
                        {{ "hosts": [1], "sleep_at_ms": 10000, "duration_ms": 4000 }},
                        {{ "hosts": [1], "sleep_at_ms": 14000, "duration_ms": 4000 }}
                    ]
                }}"#
            ))
            .expect("valid sleep merge manifest");

            let res = run_single_seed(&manifest, &profile, 606).expect("run succeeds");
            // [1s, 5s] U [3s, 8s] -> [1s, 8s] (7s)
            // [10s, 14s] U [14s, 18s] -> [10s, 18s] (8s)
            assert_eq!(res.stage2.sleep_outages.total_sleep_events, 2);
            assert_eq!(res.stage2.sleep_outages.total_wake_events, 2);
            assert_eq!(
                res.stage2.sleep_outages.per_host_sleep_ns.get(&1),
                Some(&15_000_000_000)
            );
        }

        // Schedule exceeding MAX_SLEEP_EVENTS must return an explicit error
        // rather than silently truncating later repetitions or hosts.
        let overflow_manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "sleep-overflow-error",
                "windows": { "warmup_ms": 100, "measurement_ms": 5000 },
                "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 512, "publisher_hosts": [0] },
                "sleep_outages": [
                    {
                        "hosts": [0, 1, 2, 3],
                        "sleep_at_ns": 10,
                        "duration_ns": 1,
                        "repeat_interval_ns": 2,
                        "until_ns": 200000
                    }
                ]
            }"#,
        )
        .expect("valid JSON manifest");

        let err = run_single_seed(&overflow_manifest, &profile, 606)
            .expect_err("exceeding MAX_SLEEP_EVENTS must fail rather than truncate");
        assert!(
            err.to_string()
                .contains("maximum supported sleep/wake event limit")
        );
    }

    #[test]
    fn lifecycle_aware_reads_fail_during_sleep_and_departure_including_local_cache_and_in_flight() {
        let slow_profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "slow-direct",
                "transport_mode": "direct",
                "default_link": {
                    "preset": "home_broadband",
                    "base_rtt_ms": 1200
                }
            }"#,
        )
        .expect("valid profile");

        // Host 0 (publisher) has all objects locally cached and sleeps [4s, 10s].
        // Host 1 (cold reader) starts a slow remote read at 3.9s, then sleeps [4s, 10s]
        // (past its 2s read_timeout expiring at 5.9s).
        // Host 2 departs permanently at 11s, then has a read scheduled at 12s.
        // Host 0 wakes at 10s and executes a verified local read at 11s.
        let manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "lifecycle-aware-reads",
                "windows": { "warmup_ms": 1000, "measurement_ms": 15000, "read_timeout_ms": 2000 },
                "hosts": {
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 1800
                },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
                "sleep_outages": [
                    { "hosts": [0, 1], "sleep_at_ms": 4000, "duration_ms": 6000 }
                ],
                "departures": [
                    { "at_ms": 11000, "repair_horizon_ms": 3000, "hosts": [2] }
                ],
                "workload": {
                    "requests": [
                        { "at_ms": 5000, "reader_host": 0, "leaf_index": 0 },
                        { "at_ms": 3900, "reader_host": 1, "leaf_index": 1 },
                        { "at_ms": 12000, "reader_host": 2, "leaf_index": 0 },
                        { "at_ms": 11000, "reader_host": 0, "leaf_index": 0 }
                    ]
                }
            }"#,
        )
        .expect("valid lifecycle read manifest");

        let res = run_single_seed(&manifest, &slow_profile, 707).expect("run succeeds");
        assert!(res.safety.all_passed());
        assert_eq!(res.opening_speed.eligible_read_attempts, 4);
        // Only the post-wake read on host 0 at 11s succeeds; the cached read
        // inside sleep [5s, 7s], the in-flight read frozen across sleep, and
        // the post-departure read all fail.
        assert_eq!(res.opening_speed.verified_complete_reads, 1);
        assert_eq!(res.opening_speed.local_only_reads, 1);
    }

    #[test]
    fn u_corpus_tracks_logical_leaf_identity_identically_in_public_and_keyed_modes() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // 257 one-byte leaves guarantee at least one duplicate 1-byte leaf
        // payload (and therefore duplicate stored leaf CID) in public mode,
        // while keyed mode assigns 257 distinct leaf CIDs. Logical U_corpus
        // must be identical in both modes across initial, edited, and retired
        // editions.
        let build = |mode: &str| {
            ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "u-corpus-logical-{mode}",
                    "windows": {{ "warmup_ms": 1000, "measurement_ms": 9000 }},
                    "hosts": {{ "count": 3, "storage_budget_bytes": 4194304 }},
                    "dag": {{
                        "depth": 1,
                        "fan_out": 257,
                        "leaf_bytes": 1,
                        "publish_mode": "{mode}",
                        "publisher_hosts": [0]
                    }},
                    "replication": {{
                        "k_target": 2,
                        "reconcile_interval_ms": 500,
                        "initial_jitter_max_ms": 100,
                        "warmup_convergence_ms": 1000
                    }},
                    "edits": [{{
                        "at_ms": 2000,
                        "convergence_deadline_ms": 3000,
                        "editor_host": 0,
                        "leaf_index": 0,
                        "mutation": "replace",
                        "new_leaf_bytes": 3
                    }}],
                    "edition_retirements": [{{
                        "at_ms": 6000,
                        "edition": 0,
                        "mode": "collect_unreferenced",
                        "grace_period_ms": 1000
                    }}]
                }}"#
            ))
            .expect("valid 257-leaf manifest")
        };

        let pub_res = run_single_seed(&build("public"), &profile, 808).expect("public run");
        let keyed_res = run_single_seed(&build("keyed"), &profile, 808).expect("keyed run");

        // Initial logical corpus: 257 * 1 byte = 257 in BOTH modes.
        assert_eq!(pub_res.stage2.storage_timeline.u_corpus_at_warm_bytes, 257);
        assert_eq!(
            keyed_res.stage2.storage_timeline.u_corpus_at_warm_bytes,
            257
        );

        // Peak after edit (leaf 0 replaced with 3 bytes while edition 0 still retained): 257 + 3 = 260.
        let pub_max = pub_res
            .stage2
            .storage_timeline
            .samples
            .iter()
            .map(|s| s.u_corpus_bytes)
            .max()
            .unwrap();
        let keyed_max = keyed_res
            .stage2
            .storage_timeline
            .samples
            .iter()
            .map(|s| s.u_corpus_bytes)
            .max()
            .unwrap();
        assert_eq!(pub_max, 260);
        assert_eq!(keyed_max, 260);

        // After retiring edition 0 (grace period at 7s): edition 0's unique
        // 1-byte leaf 0 drops, leaving 256 shared 1-byte leaves + 3-byte leaf 0 = 259.
        assert_eq!(pub_res.stage2.storage_timeline.u_corpus_at_end_bytes, 259);
        assert_eq!(keyed_res.stage2.storage_timeline.u_corpus_at_end_bytes, 259);
    }

    #[test]
    fn delayed_quiet_edit_rejects_reads_active_at_commit_or_starting_during_shifted_window() {
        let slow_profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "slow-direct",
                "transport_mode": "direct",
                "default_link": {
                    "preset": "home_broadband",
                    "base_rtt_ms": 800
                }
            }"#,
        )
        .expect("valid slow profile");

        // 1. Read scheduled after nominal window [1000, 1400] at 1500ms passes
        // static JSON validation, yet is still active when the slow remote-
        // fetching edit actually commits after 1400ms.
        let active_at_delayed_commit = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "delayed-edit-active-read-at-commit",
                "windows": { "warmup_ms": 500, "measurement_ms": 9500, "read_timeout_ms": 4000 },
                "hosts": {
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 4000
                },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
                "replication": { "enabled": false, "k_target": 2 },
                "edits": [{
                    "at_ms": 1000,
                    "convergence_deadline_ms": 400,
                    "editor_host": 1,
                    "leaf_index": 0,
                    "allow_remote_fetch": true,
                    "announce": false
                }],
                "workload": {
                    "requests": [{ "at_ms": 1500, "reader_host": 2, "leaf_index": 1 }]
                }
            }"#,
        )
        .expect("nominal schedule passes static validation");

        let err_active = run_single_seed(&active_at_delayed_commit, &slow_profile, 303)
            .expect_err("read active at delayed commit must be rejected");
        assert!(
            err_active.to_string().contains("in-flight read attempt"),
            "unexpected error: {err_active}"
        );

        // 2. Read scheduled after nominal window [1000, 1400] that starts
        // strictly during the shifted committed propagation window.
        let baseline_edit = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "delayed-edit-baseline",
                "windows": { "warmup_ms": 500, "measurement_ms": 9500, "read_timeout_ms": 4000 },
                "hosts": {
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 4000
                },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
                "replication": { "enabled": false, "k_target": 2 },
                "edits": [{
                    "at_ms": 1000,
                    "convergence_deadline_ms": 400,
                    "editor_host": 1,
                    "leaf_index": 0,
                    "allow_remote_fetch": true,
                    "announce": false
                }]
            }"#,
        )
        .expect("valid baseline manifest");
        let baseline_res =
            run_single_seed(&baseline_edit, &slow_profile, 303).expect("baseline edit succeeds");
        let commit_ns = baseline_res.stage2.edits[0]
            .t_edit_ns
            .expect("baseline edit must commit");
        let read_in_shifted_window_ns = commit_ns + 100_000_000;

        let start_in_shifted_window = ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "delayed-edit-read-in-shifted-window",
                "windows": {{ "warmup_ms": 500, "measurement_ms": 9500, "read_timeout_ms": 4000 }},
                "hosts": {{
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 4000
                }},
                "dag": {{ "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] }},
                "replication": {{ "enabled": false, "k_target": 2 }},
                "edits": [{{
                    "at_ms": 1000,
                    "convergence_deadline_ms": 400,
                    "editor_host": 1,
                    "leaf_index": 0,
                    "allow_remote_fetch": true,
                    "announce": false
                }}],
                "workload": {{
                    "requests": [{{ "at_ns": {read_in_shifted_window_ns}, "reader_host": 2, "leaf_index": 1 }}]
                }}
            }}"#
        ))
        .expect("shifted read passes static validation");

        let err_shifted = run_single_seed(&start_in_shifted_window, &slow_profile, 303)
            .expect_err("read starting inside shifted propagation window must be rejected");
        assert!(
            err_shifted.to_string().contains("active quiet edit[0]"),
            "unexpected error: {err_shifted}"
        );

        // 3. Delayed sequential second edit: edits[0]'s slow remote fetch shifts
        // edits[1]'s propagation window past its nominal [1700ms, 2100ms] range;
        // a read starting during edits[1]'s shifted window must be rejected.
        let delayed_seq_baseline = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "delayed-seq-quiet-baseline",
                "windows": { "warmup_ms": 500, "measurement_ms": 12000, "read_timeout_ms": 4000 },
                "hosts": {
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 4000
                },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
                "replication": { "enabled": false, "k_target": 2 },
                "edits": [
                    {
                        "at_ms": 1000,
                        "convergence_deadline_ms": 400,
                        "editor_host": 1,
                        "leaf_index": 0,
                        "allow_remote_fetch": true,
                        "announce": false
                    },
                    {
                        "at_ms": 1700,
                        "convergence_deadline_ms": 400,
                        "editor_host": 1,
                        "leaf_index": 1,
                        "allow_remote_fetch": true,
                        "announce": false
                    }
                ]
            }"#,
        )
        .expect("valid delayed sequential baseline");
        let seq_res = run_single_seed(&delayed_seq_baseline, &slow_profile, 303)
            .expect("delayed sequential baseline succeeds");
        let edit1_commit_ns = seq_res.stage2.edits[1]
            .t_edit_ns
            .expect("second edit must commit");
        let read_in_edit1_window_ns = edit1_commit_ns + 100_000_000;
        assert!(
            read_in_edit1_window_ns > 2_100_000_000,
            "second edit window must be shifted beyond nominal [1700ms, 2100ms]"
        );

        let delayed_seq_conflict = ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "delayed-seq-quiet-conflict",
                "windows": {{ "warmup_ms": 500, "measurement_ms": 12000, "read_timeout_ms": 4000 }},
                "hosts": {{
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 4000
                }},
                "dag": {{ "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] }},
                "replication": {{ "enabled": false, "k_target": 2 }},
                "edits": [
                    {{
                        "at_ms": 1000,
                        "convergence_deadline_ms": 400,
                        "editor_host": 1,
                        "leaf_index": 0,
                        "allow_remote_fetch": true,
                        "announce": false
                    }},
                    {{
                        "at_ms": 1700,
                        "convergence_deadline_ms": 400,
                        "editor_host": 1,
                        "leaf_index": 1,
                        "allow_remote_fetch": true,
                        "announce": false
                    }}
                ],
                "workload": {{
                    "requests": [{{ "at_ns": {read_in_edit1_window_ns}, "reader_host": 2, "leaf_index": 0 }}]
                }}
            }}"#
        ))
        .expect("read after nominal edits[1] window passes static validation");

        let err_seq = run_single_seed(&delayed_seq_conflict, &slow_profile, 303)
            .expect_err("read starting inside delayed edits[1] shifted window must be rejected");
        assert!(
            err_seq.to_string().contains("active quiet edit[1]"),
            "unexpected error: {err_seq}"
        );
    }

    #[test]
    fn departure_effective_k_target_accounts_for_fragmented_indivisible_object_placement() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // Public depth-1 DAG with three distinct 4096-byte leaves, two
        // surviving full holders (hosts 0, 1) and two additional survivors
        // (hosts 3, 4) with 7000-byte budgets each. Aggregate capacity and
        // per-object fit would both allow k=3, yet each 7000-byte host can hold
        // at most one 4096-byte leaf (max 8 leaf replicas < 9 required).
        // Effective k_target must therefore cap at 2 with immediate recovery.
        let fragmented = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "departure-fragmented-budgets",
                "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
                "hosts": { "count": 5, "storage_budget_bytes": 1048576 },
                "dag": {
                    "depth": 1,
                    "fan_out": 3,
                    "leaf_bytes": 4096,
                    "publish_mode": "public",
                    "publisher_hosts": [0],
                    "initial_replica_hosts": [1, 2]
                },
                "replication": {
                    "enabled": false,
                    "k_target": 3,
                    "host_budgets": { "3": 7000, "4": 7000 }
                },
                "departures": [{
                    "at_ms": 1000,
                    "repair_horizon_ms": 2000,
                    "hosts": [2]
                }]
            }"#,
        )
        .expect("valid fragmented-budget manifest");

        let res = run_single_seed(&fragmented, &profile, 404).expect("run succeeds");
        assert!(res.safety.all_passed());
        assert_eq!(res.stage2.departures.len(), 1);
        let dep = &res.stage2.departures[0];
        assert_eq!(dep.configured_k_target, 3);
        assert_eq!(dep.k_target, 2);
        assert!(dep.recovery_completed);
        assert_eq!(dep.recovery_time_ns, Some(0));
        assert_eq!(dep.time_below_k2_ns, Some(0));
    }

    #[test]
    fn permanent_departure_during_active_eligible_read_records_failed_attempt_with_partial_wire_bytes()
     {
        let slow_profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "slow-direct",
                "transport_mode": "direct",
                "default_link": {
                    "preset": "home_broadband",
                    "base_rtt_ms": 1200
                }
            }"#,
        )
        .expect("valid slow profile");

        for tie_breaking in ["strict", "chaos"] {
            // Host 1 (cold reader) begins an eligible remote read at 2000ms
            // with a 5000ms read_timeout and permanently departs at 2200ms
            // while its outbound request is in flight.
            let manifest = ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "depart-during-active-read-{tie_breaking}",
                    "tie_breaking": "{tie_breaking}",
                    "windows": {{ "warmup_ms": 1000, "measurement_ms": 10000, "read_timeout_ms": 5000 }},
                    "hosts": {{
                        "count": 3,
                        "storage_budget_bytes": 1048576,
                        "reader_initial_cache": "empty",
                        "request_timeout_ms": 4500
                    }},
                    "dag": {{ "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] }},
                    "departures": [
                        {{ "at_ms": 2200, "repair_horizon_ms": 2000, "hosts": [1] }}
                    ],
                    "workload": {{
                        "requests": [
                            {{ "at_ms": 2000, "reader_host": 1, "leaf_index": 0 }}
                        ]
                    }}
                }}"#
            ))
            .expect("valid manifest");

            let res = run_single_seed(&manifest, &slow_profile, 909)
                .expect("seed must succeed without leaving pending_eligible_reads nonzero");
            assert!(res.safety.all_passed());
            assert_eq!(res.opening_speed.eligible_read_attempts, 1);
            assert_eq!(res.opening_speed.verified_complete_reads, 0);
            assert!(
                res.opening_speed.total_honest_read_wire_bytes > 0,
                "partial outbound wire bytes before departure must be preserved"
            );
        }
    }

    #[test]
    fn departure_effective_k_target_preserves_mandatory_pinned_editions_and_reachability() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // 1. Depth-0 DAG with pinned original leaf on hosts 0, 1, and 2 where
        // hosts 1 and 2 only fit a single 4096-byte leaf (~4130 B + pin meta).
        // Host 0 edits the leaf and retains both editions; host 3 departs.
        // Because hosts 1 and 2 must keep their pinned original leaf, only
        // host 0 can hold the new leaf -> effective k_target must be 1, not 2.
        let depth0_pinned = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "departure-pinned-depth0-retained-editions",
                "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
                "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
                "dag": {
                    "depth": 0,
                    "fan_out": 1,
                    "leaf_bytes": 4096,
                    "publish_mode": "public",
                    "pin_published_roots": true,
                    "publisher_hosts": [0],
                    "initial_replica_hosts": [1, 2]
                },
                "replication": {
                    "enabled": false,
                    "k_target": 2,
                    "host_budgets": { "1": 7000, "2": 7000 }
                },
                "edits": [{
                    "at_ms": 1000,
                    "convergence_deadline_ms": 500,
                    "editor_host": 0,
                    "leaf_index": 0,
                    "pin_new_root": true,
                    "announce": false
                }],
                "departures": [{
                    "at_ms": 2000,
                    "repair_horizon_ms": 1000,
                    "hosts": [3]
                }]
            }"#,
        )
        .expect("valid depth-0 pinned manifest");

        let res0 = run_single_seed(&depth0_pinned, &profile, 505).expect("depth-0 run succeeds");
        assert!(res0.safety.all_passed());
        assert_eq!(res0.stage2.departures.len(), 1);
        let dep0 = &res0.stage2.departures[0];
        assert_eq!(dep0.configured_k_target, 2);
        assert_eq!(dep0.k_target, 1);
        assert!(dep0.recovery_completed);
        assert_eq!(dep0.recovery_time_ns, Some(0));

        // 2. Depth-1 DAG (`R0 -> {L0, L1}`, ~8.5 KiB total) pinned on hosts
        // 0, 1, 2. Host 0 edits L0 -> L0' producing `R1 -> {L0', L1}` sharing
        // L1 (~12.9 KiB deduplicated on host 0). Hosts 1 and 2 have 10 KiB
        // budgets (enough for pinned-reachable `{R0, L0, L1}` only, NOT for
        // `L0'`). Reachable descendants under pinned `R0` cannot be evicted,
        // so effective k_target is 1.
        let depth1_blocked = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "departure-pinned-depth1-reachability-blocked",
                "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
                "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
                "dag": {
                    "depth": 1,
                    "fan_out": 2,
                    "leaf_bytes": 4096,
                    "publish_mode": "public",
                    "pin_published_roots": true,
                    "publisher_hosts": [0],
                    "initial_replica_hosts": [1, 2]
                },
                "replication": {
                    "enabled": false,
                    "k_target": 2,
                    "host_budgets": { "0": 14500, "1": 10000, "2": 10000 }
                },
                "edits": [{
                    "at_ms": 1000,
                    "convergence_deadline_ms": 500,
                    "editor_host": 0,
                    "leaf_index": 0,
                    "pin_new_root": true,
                    "announce": false
                }],
                "departures": [{
                    "at_ms": 2000,
                    "repair_horizon_ms": 1000,
                    "hosts": [3]
                }]
            }"#,
        )
        .expect("valid depth-1 blocked manifest");

        let res1 = run_single_seed(&depth1_blocked, &profile, 505).expect("depth-1 blocked run");
        assert!(res1.safety.all_passed());
        let dep1 = &res1.stage2.departures[0];
        assert_eq!(dep1.configured_k_target, 2);
        assert_eq!(dep1.k_target, 1);

        // 3. When host 1's budget is raised to 14,500 B, host 1 can keep its
        // pinned-reachable `{R0, L0, L1}` AND store `{R1, L0'}` (sharing L1),
        // while host 0 deduplicates shared L1 across pinned R0 and R1 -> k=2.
        let depth1_feasible = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "departure-pinned-depth1-shared-dedup-feasible",
                "windows": { "warmup_ms": 500, "measurement_ms": 3500 },
                "hosts": { "count": 4, "storage_budget_bytes": 1048576 },
                "dag": {
                    "depth": 1,
                    "fan_out": 2,
                    "leaf_bytes": 4096,
                    "publish_mode": "public",
                    "pin_published_roots": true,
                    "publisher_hosts": [0],
                    "initial_replica_hosts": [1, 2]
                },
                "replication": {
                    "enabled": false,
                    "k_target": 2,
                    "host_budgets": { "0": 14500, "1": 14500, "2": 10000 }
                },
                "edits": [{
                    "at_ms": 1000,
                    "convergence_deadline_ms": 500,
                    "editor_host": 0,
                    "leaf_index": 0,
                    "pin_new_root": true,
                    "announce": false
                }],
                "departures": [{
                    "at_ms": 2000,
                    "repair_horizon_ms": 1000,
                    "hosts": [3]
                }]
            }"#,
        )
        .expect("valid depth-1 feasible manifest");

        let res2 = run_single_seed(&depth1_feasible, &profile, 505).expect("depth-1 feasible run");
        assert!(res2.safety.all_passed());
        let dep2 = &res2.stage2.departures[0];
        assert_eq!(dep2.configured_k_target, 2);
        assert_eq!(dep2.k_target, 2);
    }

    #[test]
    fn departure_wave_fails_explicitly_when_placement_search_exhausts_budget() {
        use collective_object::{
            CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
        };

        // Construct 10 real content-addressed objects whose exact raw envelope
        // lengths are multiples of 100: [700, 500, 500, 400, 400, 400, 300,
        // 300, 200, 200], packing tightly into three 1300-byte bins as
        // [700,400,200], [500,500,300], [400,400,300,200] where all greedy
        // heuristics fail and DFS must search for the feasible witness.
        let target_raw_sizes = [700usize, 500, 500, 400, 400, 400, 300, 300, 200, 200];
        let mut objects: Vec<(Cid, Arc<[u8]>)> = Vec::with_capacity(target_raw_sizes.len());
        let probe = encode_object(
            &[],
            &[0u8; 64],
            CompressionCodec::NONE,
            WriteEncryption::None,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("probe encode");
        let overhead = probe.raw_bytes().len() - 64;
        for (i, &target_len) in target_raw_sizes.iter().enumerate() {
            let mut payload_len = target_len - overhead;
            let encoded = loop {
                let mut payload = vec![(i as u8).wrapping_add(1); payload_len];
                payload[0] = i as u8;
                let enc = encode_object(
                    &[],
                    &payload,
                    CompressionCodec::NONE,
                    WriteEncryption::None,
                    &ObjectBounds::DRAFT_DEFAULT,
                    FormatPolicy::AllowDraft,
                )
                .expect("object encode");
                let actual = enc.raw_bytes().len();
                if actual == target_len {
                    break enc;
                }
                payload_len = payload_len + target_len - actual;
            };
            objects.push((encoded.cid().clone(), Arc::from(encoded.raw_bytes())));
        }

        // Host 0: full surviving holder (budget 1_000_000) holding all 10 objects.
        // Hosts 1, 2, 3: surviving hosts with exact 1300-byte budgets (residual k=1).
        // Host 4: departing host.
        let mut sim = Simulator::new(SimConfig::new(42));
        let budgets = [1_000_000u64, 1300, 1300, 1300, 1_000_000];
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for (idx, &budget) in budgets.iter().enumerate() {
            let ctx = sim
                .add_host_with_id(HostId::new(idx as u64), SimHostConfig::new(budget))
                .expect("add host");
            let store = ctx.store().clone();
            if idx == 0 {
                let objs = objects.clone();
                let s = store.clone();
                sim.block_on(async move {
                    for (cid, raw) in objs {
                        s.put_object(&cid, raw).await.unwrap();
                    }
                    s.flush().await.unwrap();
                })
                .unwrap();
            }
            stores.insert(ctx.host_id(), store);
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }

        let edition = ActiveEdition {
            edition_index: 0,
            root_ref: ObjectRef::public(objects[0].0.clone()),
            envelope_cid: None,
            leaf_entries: objects
                .iter()
                .enumerate()
                .map(|(pos, (cid, raw))| LogicalLeafEntry {
                    cid: cid.clone(),
                    leaf_position: pos,
                    revision: 0,
                    logical_bytes: raw.len() as u64,
                    path_cids: Vec::new(),
                })
                .collect(),
            leaf_paths: vec![],
            leaf_payloads: vec![],
            member_cids: objects.iter().map(|(cid, _)| cid.clone()).collect(),
            retired: false,
            in_u_corpus: true,
        };

        // 1. With a 1-node search budget that exhausts before finding the
        // feasible residual k=1 placement (for configured k_target=2),
        // begin_departure_wave MUST fail explicitly rather than downgrading
        // k_target to 1 and reporting immediate recovery.
        let exhausted_obs = Stage2Observer::new(stores.clone(), transports.clone(), false, 2, 1000);
        exhausted_obs.set_placement_search_node_budget(1);
        exhausted_obs.register_initial_edition(edition.clone(), 0);
        sim.depart_host(HostId::new(4)).unwrap();

        let err = exhausted_obs
            .begin_departure_wave(0, 1_000, 10_000, 2, &[HostId::new(4)], false)
            .expect_err("search exhaustion must error rather than downgrade k_target");
        match err {
            crate::stage2::DepartureWaveError::PlacementSearch(ps) => {
                assert_eq!(ps.configured_k_target, 2);
                assert_eq!(ps.unresolved_k, 2);
                assert_eq!(ps.node_budget, 1);
            }
            other => panic!("expected PlacementSearch error, got {other:?}"),
        }
        let finished_err = exhausted_obs
            .finish(0, 2_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        assert!(
            finished_err.departures.is_empty(),
            "exhausted departure wave must not record a downgraded recovery tracker"
        );

        // 2. With the default search budget on the exact same surviving stores,
        // the solver proves k=2 is physically achievable (and not yet restored).
        let exact_obs = Stage2Observer::new(stores, transports, false, 2, 1000);
        exact_obs.register_initial_edition(edition, 0);
        exact_obs
            .begin_departure_wave(0, 1_000, 10_000, 2, &[HostId::new(4)], false)
            .expect("exact search determines k_target=2");
        exact_obs.finalize_departure_wave(0, 2_000).unwrap();
        let finished_ok = exact_obs
            .finish(0, 2_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        assert_eq!(finished_ok.departures.len(), 1);
        assert_eq!(finished_ok.departures[0].k_target, 2);
        assert!(!finished_ok.departures[0].recovery_completed);
    }

    #[test]
    fn durability_losing_interior_dag_node_marks_descendant_leaves_lost_even_when_leaf_bytes_survive_on_disk()
     {
        use crate::scorecard::RecoveryScope;
        use crate::stage2::compute_verifiable_surviving_bytes;
        use collective_object::{
            CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
        };

        let encode = |links: &[Cid], payload: &[u8]| {
            let mut sorted = links.to_vec();
            sorted.sort();
            let enc = encode_object(
                &sorted,
                payload,
                CompressionCodec::NONE,
                WriteEncryption::None,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("encode DAG node");
            (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
        };

        // Depth-2 Merkle DAG: R -> { B0 -> { L0, L1 }, B1 -> { L2, L3 } }, each leaf 1024 B.
        let (l0_cid, l0_raw) = encode(&[], &vec![b'0'; 1024]);
        let (l1_cid, l1_raw) = encode(&[], &vec![b'1'; 1024]);
        let (l2_cid, l2_raw) = encode(&[], &vec![b'2'; 1024]);
        let (l3_cid, l3_raw) = encode(&[], &vec![b'3'; 1024]);
        let (b0_cid, b0_raw) = encode(&[l0_cid.clone(), l1_cid.clone()], b"branch-0");
        let (b1_cid, b1_raw) = encode(&[l2_cid.clone(), l3_cid.clone()], b"branch-1");
        let (r_cid, r_raw) = encode(&[b0_cid.clone(), b1_cid.clone()], b"root");

        let mut sim = Simulator::new(SimConfig::new(6101));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..3u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }

        // Host 0 (departing): holds the entire DAG including the sole copy of B0.
        // Host 1 (surviving): holds R, B1, L2, L3 AND orphaned leaf bytes L0, L1 (NO B0!).
        // Host 2 (surviving): holds R, B1, L2, L3 (NO B0, NO L0/L1).
        let seed_host = |sim: &mut Simulator, store: SimLocalStore, objs: Vec<(Cid, Arc<[u8]>)>| {
            sim.block_on(async move {
                for (cid, raw) in objs {
                    store.put_object(&cid, raw).await.unwrap();
                }
                store.flush().await.unwrap();
            })
            .unwrap();
        };
        seed_host(
            &mut sim,
            stores[&HostId::new(0)].clone(),
            vec![
                (r_cid.clone(), Arc::clone(&r_raw)),
                (b0_cid.clone(), Arc::clone(&b0_raw)),
                (b1_cid.clone(), Arc::clone(&b1_raw)),
                (l0_cid.clone(), Arc::clone(&l0_raw)),
                (l1_cid.clone(), Arc::clone(&l1_raw)),
                (l2_cid.clone(), Arc::clone(&l2_raw)),
                (l3_cid.clone(), Arc::clone(&l3_raw)),
            ],
        );
        seed_host(
            &mut sim,
            stores[&HostId::new(1)].clone(),
            vec![
                (r_cid.clone(), Arc::clone(&r_raw)),
                (b1_cid.clone(), Arc::clone(&b1_raw)),
                (l0_cid.clone(), Arc::clone(&l0_raw)),
                (l1_cid.clone(), Arc::clone(&l1_raw)),
                (l2_cid.clone(), Arc::clone(&l2_raw)),
                (l3_cid.clone(), Arc::clone(&l3_raw)),
            ],
        );
        seed_host(
            &mut sim,
            stores[&HostId::new(2)].clone(),
            vec![
                (r_cid.clone(), Arc::clone(&r_raw)),
                (b1_cid.clone(), Arc::clone(&b1_raw)),
                (l2_cid.clone(), Arc::clone(&l2_raw)),
                (l3_cid.clone(), Arc::clone(&l3_raw)),
            ],
        );

        let edition = ActiveEdition {
            edition_index: 0,
            root_ref: ObjectRef::public(r_cid.clone()),
            envelope_cid: None,
            leaf_entries: vec![
                LogicalLeafEntry {
                    cid: l0_cid.clone(),
                    leaf_position: 0,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), b0_cid.clone(), l0_cid.clone()],
                },
                LogicalLeafEntry {
                    cid: l1_cid.clone(),
                    leaf_position: 1,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), b0_cid.clone(), l1_cid.clone()],
                },
                LogicalLeafEntry {
                    cid: l2_cid.clone(),
                    leaf_position: 2,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), b1_cid.clone(), l2_cid.clone()],
                },
                LogicalLeafEntry {
                    cid: l3_cid.clone(),
                    leaf_position: 3,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), b1_cid.clone(), l3_cid.clone()],
                },
            ],
            leaf_paths: vec![],
            leaf_payloads: vec![],
            member_cids: BTreeSet::from([
                r_cid.clone(),
                b0_cid.clone(),
                b1_cid.clone(),
                l0_cid.clone(),
                l1_cid.clone(),
                l2_cid.clone(),
                l3_cid.clone(),
            ]),
            retired: false,
            in_u_corpus: true,
        };

        let observer = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);
        observer.register_initial_edition(edition, 0);

        // Permanently depart Host 0 (the sole holder of interior node B0).
        sim.depart_host(HostId::new(0)).unwrap();
        observer
            .begin_departure_wave(0, 1_000, 5_000, 2, &[HostId::new(0)], true)
            .expect("departure wave begins");
        observer.finalize_departure_wave(0, 6_000).unwrap();
        let telemetry = observer
            .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();

        // Confirm L0 and L1 truly survive durably on Host 1's LocalStore while B0 is gone.
        let h1_durable = stores[&HostId::new(1)].durable_object_cids();
        assert!(h1_durable.contains(&l0_cid));
        assert!(h1_durable.contains(&l1_cid));
        assert!(!h1_durable.contains(&b0_cid));
        assert!(!stores[&HostId::new(2)].contains_durable_object(&b0_cid));

        // Yet ADR 0002 / ADR 0008 Merkle-path verifiability MUST count L0 and L1 as LOST!
        let dur = SeedDurability::from_departures(&telemetry.departures).expect("durability");
        assert_eq!(dur.pre_depart_bytes, 4096);
        assert_eq!(dur.verifiable_surviving_bytes, 2048);
        assert_eq!(dur.lost_bytes, 2048);
        assert_eq!(dur.data_loss_fraction(), 0.5);
        assert_eq!(dur.recovery_scope, RecoveryScope::PartialAfterLoss);
        // Recoverable subset is {R, B1, L2, L3}; lost objects are {B0, L0, L1}.
        assert_eq!(dur.recoverable_objects, 4);
        assert_eq!(dur.permanently_lost_objects, 3);
        assert!(dur.recovery_completed);
        assert_eq!(dur.recovery_time_ns, Some(0));
        assert_eq!(dur.time_below_k2_ns, Some(0));

        // Part 2: DAG diamond / shared leaf CID under two distinct interior branches:
        // losing B_left must mark B_left's leaf as LOST even though L_shared is
        // still reachable from R_dup via surviving B_right!
        let (l_shared_cid, l_shared_raw) = encode(&[], &vec![b'x'; 512]);
        let (b_left_cid, _b_left_raw) = encode(std::slice::from_ref(&l_shared_cid), b"left-branch");
        let (b_right_cid, b_right_raw) =
            encode(std::slice::from_ref(&l_shared_cid), b"right-branch");
        let (r_dup_cid, r_dup_raw) =
            encode(&[b_left_cid.clone(), b_right_cid.clone()], b"dup-root");
        let dup_edition = ActiveEdition {
            edition_index: 0,
            root_ref: ObjectRef::public(r_dup_cid.clone()),
            envelope_cid: None,
            leaf_entries: vec![
                LogicalLeafEntry {
                    cid: l_shared_cid.clone(),
                    leaf_position: 0,
                    revision: 0,
                    logical_bytes: 512,
                    path_cids: vec![r_dup_cid.clone(), b_left_cid, l_shared_cid.clone()],
                },
                LogicalLeafEntry {
                    cid: l_shared_cid.clone(),
                    leaf_position: 1,
                    revision: 0,
                    logical_bytes: 512,
                    path_cids: vec![r_dup_cid.clone(), b_right_cid.clone(), l_shared_cid.clone()],
                },
            ],
            leaf_paths: vec![],
            leaf_payloads: vec![],
            member_cids: BTreeSet::new(),
            retired: false,
            in_u_corpus: true,
        };
        let durable_union = BTreeMap::from([
            (r_dup_cid, r_dup_raw),
            (b_right_cid, b_right_raw),
            (l_shared_cid, l_shared_raw),
        ]);
        assert_eq!(
            compute_verifiable_surviving_bytes(&[dup_edition], &durable_union),
            512,
            "shared leaf under lost interior branch B_left must count as lost even when reachable via B_right"
        );
    }

    #[test]
    fn durability_unflushed_volatile_writes_never_count_toward_survival_or_k_target() {
        use crate::scorecard::RecoveryScope;
        use collective_object::{
            CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
        };

        let encode = |links: &[Cid], payload: &[u8]| {
            let enc = encode_object(
                links,
                payload,
                CompressionCodec::NONE,
                WriteEncryption::None,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("encode");
            (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
        };
        let (leaf_cid, leaf_raw) = encode(&[], &vec![b'v'; 2048]);
        let (root_cid, root_raw) = encode(std::slice::from_ref(&leaf_cid), b"root");

        let make_edition = || ActiveEdition {
            edition_index: 0,
            root_ref: ObjectRef::public(root_cid.clone()),
            envelope_cid: None,
            leaf_entries: vec![LogicalLeafEntry {
                cid: leaf_cid.clone(),
                leaf_position: 0,
                revision: 0,
                logical_bytes: 2048,
                path_cids: vec![root_cid.clone(), leaf_cid.clone()],
            }],
            leaf_paths: vec![],
            leaf_payloads: vec![],
            member_cids: BTreeSet::from([root_cid.clone(), leaf_cid.clone()]),
            retired: false,
            in_u_corpus: true,
        };

        // Part A: Volatile unflushed copy on sole surviving host MUST NOT count toward survival.
        {
            let mut sim = Simulator::new(SimConfig::new(6102));
            let mut stores = BTreeMap::new();
            let mut transports = BTreeMap::new();
            for idx in 0..2u64 {
                let ctx = sim
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                    .expect("add host");
                stores.insert(ctx.host_id(), ctx.store().clone());
                transports.insert(ctx.host_id(), ctx.transport().clone());
            }

            // Host 0: flushed durable copy. Host 1: volatile UNFLUSHED put_object only!
            let s0 = stores[&HostId::new(0)].clone();
            let s1 = stores[&HostId::new(1)].clone();
            let (rc, rr, lc, lr) = (
                root_cid.clone(),
                Arc::clone(&root_raw),
                leaf_cid.clone(),
                Arc::clone(&leaf_raw),
            );
            sim.block_on(async move {
                s0.put_object(&rc, Arc::clone(&rr)).await.unwrap();
                s0.put_object(&lc, Arc::clone(&lr)).await.unwrap();
                s0.flush().await.unwrap();

                s1.put_object(&rc, rr).await.unwrap();
                s1.put_object(&lc, lr).await.unwrap();
                // Deliberately NO flush() on Host 1!
            })
            .unwrap();
            assert_eq!(stores[&HostId::new(1)].live_object_cids().len(), 2);
            assert!(stores[&HostId::new(1)].durable_object_cids().is_empty());

            let obs = Stage2Observer::new(stores, transports, false, 2, 1_000);
            obs.register_initial_edition(make_edition(), 0);
            sim.depart_host(HostId::new(0)).unwrap();
            obs.begin_departure_wave(0, 1_000, 5_000, 2, &[HostId::new(0)], true)
                .expect("departure begins");
            obs.finalize_departure_wave(0, 6_000).unwrap();
            let tel = obs
                .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
                .unwrap();
            let dur = SeedDurability::from_departures(&tel.departures).expect("durability");

            assert_eq!(dur.pre_depart_bytes, 2048);
            assert_eq!(dur.verifiable_surviving_bytes, 0);
            assert_eq!(dur.data_loss_fraction(), 1.0);
            assert_eq!(dur.recovery_scope, RecoveryScope::PartialAfterLoss);
            assert_eq!(dur.recoverable_objects, 0);
            assert!(!dur.recovery_completed);
            assert_eq!(dur.recovery_time_ns, None);
            assert_eq!(dur.time_below_k2_ns, None);
        }

        // Part B: Unflushed volatile copies on surviving hosts MUST NOT satisfy k=2 or k_target=3
        // until LocalStore::flush() commits them to durable storage.
        {
            let mut sim = Simulator::new(SimConfig::new(6103));
            let mut stores = BTreeMap::new();
            let mut transports = BTreeMap::new();
            for idx in 0..4u64 {
                let ctx = sim
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                    .expect("add host");
                stores.insert(ctx.host_id(), ctx.store().clone());
                transports.insert(ctx.host_id(), ctx.transport().clone());
            }

            // Hosts 0 and 1 start flushed; Hosts 2 and 3 get ONLY unflushed volatile writes.
            for idx in 0..2u64 {
                let s = stores[&HostId::new(idx)].clone();
                let (rc, rr, lc, lr) = (
                    root_cid.clone(),
                    Arc::clone(&root_raw),
                    leaf_cid.clone(),
                    Arc::clone(&leaf_raw),
                );
                sim.block_on(async move {
                    s.put_object(&rc, rr).await.unwrap();
                    s.put_object(&lc, lr).await.unwrap();
                    s.flush().await.unwrap();
                })
                .unwrap();
            }
            for idx in 2..4u64 {
                let s = stores[&HostId::new(idx)].clone();
                let (rc, rr, lc, lr) = (
                    root_cid.clone(),
                    Arc::clone(&root_raw),
                    leaf_cid.clone(),
                    Arc::clone(&leaf_raw),
                );
                sim.block_on(async move {
                    s.put_object(&rc, rr).await.unwrap();
                    s.put_object(&lc, lr).await.unwrap();
                    // Deliberately NO flush() yet!
                })
                .unwrap();
            }

            let obs = Stage2Observer::new(stores.clone(), transports, false, 3, 1_000);
            obs.register_initial_edition(make_edition(), 0);
            sim.depart_host(HostId::new(0)).unwrap();
            obs.begin_departure_wave(0, 1_000, 10_000, 3, &[HostId::new(0)], true)
                .expect("departure begins");

            // Unrelated check at t=2_000: Hosts 2 & 3 have volatile copies only -> still 1 durable copy!
            obs.on_host_flushed(HostId::new(1), 2_000);

            // Host 2 flushes at t=3_000 -> clears k=2 (time_below_k2 = 2_000 ns), still below k_target=3!
            let s2 = stores[&HostId::new(2)].clone();
            sim.block_on(async move { s2.flush().await.unwrap() })
                .unwrap();
            obs.on_host_flushed(HostId::new(2), 3_000);

            // Finalize at t=11_000 while Host 3's copy is STILL volatile/unflushed:
            // k=2 recovered at 3_000, k_target=3 remains UNRECOVERED!
            obs.finalize_departure_wave(0, 11_000).unwrap();
            let tel = obs
                .finish(0, 11_000, BTreeMap::new(), BTreeMap::new())
                .unwrap();
            let dur = SeedDurability::from_departures(&tel.departures).expect("durability");

            assert_eq!(dur.data_loss_fraction(), 0.0);
            assert_eq!(dur.recovery_scope, RecoveryScope::Full);
            assert_eq!(dur.time_below_k2_ns, Some(2_000));
            assert!(!dur.recovery_completed);
            assert_eq!(dur.recovery_time_ns, None);
            assert_eq!(dur.unrestored_objects_at_deadline, 2);
            assert_eq!(dur.recoverable_objects, 2);
            assert_eq!(dur.unrestored_object_fraction(), Some(1.0));
        }
    }

    #[test]
    fn durability_unrecovered_redundancy_and_zero_corpus_or_pre_depart_rejection() {
        use crate::scorecard::RecoveryScope;
        use collective_object::{
            CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
        };

        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // 1. Unrecovered k_target = 3 when replication is disabled (2 copies remain -> time_below_k2_s = 0,
        //    recovery_time_s = null, recovery_completed = false, unrestored_object_fraction = 1.0).
        let unrecovered_k3 = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "durability-unrecovered-k3",
                "windows": { "warmup_ms": 500, "measurement_ms": 4000 },
                "hosts": {
                    "count": 5,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty"
                },
                "dag": {
                    "depth": 1,
                    "fan_out": 2,
                    "leaf_bytes": 2048,
                    "publisher_hosts": [0],
                    "initial_replica_hosts": [1, 2]
                },
                "replication": { "enabled": false, "k_target": 3 },
                "departures": [{
                    "at_ms": 1000,
                    "repair_horizon_ms": 2000,
                    "hosts": [2]
                }]
            }"#,
        )
        .expect("valid manifest");
        let res_k3 = run_single_seed(&unrecovered_k3, &profile, 6104).expect("run succeeds");
        let dur_k3 = res_k3
            .durability
            .as_ref()
            .expect("durability active for departure scenario");
        assert_eq!(dur_k3.data_loss_fraction(), 0.0);
        assert_eq!(dur_k3.recovery_scope, RecoveryScope::Full);
        assert!(!dur_k3.recovery_completed);
        assert_eq!(dur_k3.recovery_time_ns, None);
        assert_eq!(dur_k3.time_below_k2_ns, Some(0));
        assert_eq!(dur_k3.unrestored_objects_at_deadline, 3);
        assert_eq!(dur_k3.recoverable_objects, 3);
        assert_eq!(dur_k3.unrestored_object_fraction(), Some(1.0));

        // 2. Unrecovered below k=2 (only 1 copy survives -> both recovery_time_s and time_below_k2_s are null).
        let unrecovered_k1 = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "durability-unrecovered-k1",
                "windows": { "warmup_ms": 500, "measurement_ms": 4000 },
                "hosts": {
                    "count": 4,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty"
                },
                "dag": {
                    "depth": 1,
                    "fan_out": 2,
                    "leaf_bytes": 2048,
                    "publisher_hosts": [0],
                    "initial_replica_hosts": [1]
                },
                "replication": { "enabled": false, "k_target": 3 },
                "departures": [{
                    "at_ms": 1000,
                    "repair_horizon_ms": 2000,
                    "hosts": [1]
                }]
            }"#,
        )
        .expect("valid manifest");
        let res_k1 = run_single_seed(&unrecovered_k1, &profile, 6105).expect("run succeeds");
        let dur_k1 = res_k1.durability.as_ref().expect("durability active");
        assert!(!dur_k1.recovery_completed);
        assert_eq!(dur_k1.recovery_time_ns, None);
        assert_eq!(dur_k1.time_below_k2_ns, None);
        assert_eq!(dur_k1.unrestored_object_fraction(), Some(1.0));

        // 3. Exact fractional unrestored_object_fraction (1 of 3 recoverable objects below k_target = 3).
        let encode = |links: &[Cid], payload: &[u8]| {
            let mut sorted = links.to_vec();
            sorted.sort();
            let enc = encode_object(
                &sorted,
                payload,
                CompressionCodec::NONE,
                WriteEncryption::None,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("encode");
            (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
        };
        let (l0_cid, l0_raw) = encode(&[], &vec![b'a'; 1024]);
        let (l1_cid, l1_raw) = encode(&[], &vec![b'b'; 1024]);
        let (r_cid, r_raw) = encode(&[l0_cid.clone(), l1_cid.clone()], b"root");
        let mut sim = Simulator::new(SimConfig::new(6106));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..4u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }
        // Surviving hosts 0, 1, 2: R and L0 have 3 copies; L1 has only 2 copies (missing on host 2).
        for idx in 0..3u64 {
            let s = stores[&HostId::new(idx)].clone();
            let mut objs = vec![
                (r_cid.clone(), Arc::clone(&r_raw)),
                (l0_cid.clone(), Arc::clone(&l0_raw)),
            ];
            if idx < 2 {
                objs.push((l1_cid.clone(), Arc::clone(&l1_raw)));
            }
            sim.block_on(async move {
                for (c, raw) in objs {
                    s.put_object(&c, raw).await.unwrap();
                }
                s.flush().await.unwrap();
            })
            .unwrap();
        }
        let obs = Stage2Observer::new(stores, transports, false, 3, 1_000);
        obs.register_initial_edition(
            ActiveEdition {
                edition_index: 0,
                root_ref: ObjectRef::public(r_cid.clone()),
                envelope_cid: None,
                leaf_entries: vec![
                    LogicalLeafEntry {
                        cid: l0_cid.clone(),
                        leaf_position: 0,
                        revision: 0,
                        logical_bytes: 1024,
                        path_cids: vec![r_cid.clone(), l0_cid.clone()],
                    },
                    LogicalLeafEntry {
                        cid: l1_cid.clone(),
                        leaf_position: 1,
                        revision: 0,
                        logical_bytes: 1024,
                        path_cids: vec![r_cid.clone(), l1_cid.clone()],
                    },
                ],
                leaf_paths: vec![],
                leaf_payloads: vec![],
                member_cids: BTreeSet::from([r_cid, l0_cid, l1_cid]),
                retired: false,
                in_u_corpus: true,
            },
            0,
        );
        sim.depart_host(HostId::new(3)).unwrap();
        obs.begin_departure_wave(0, 1_000, 5_000, 3, &[HostId::new(3)], false)
            .expect("departure begins");
        obs.finalize_departure_wave(0, 6_000).unwrap();
        let tel = obs
            .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        let dur_frac = SeedDurability::from_departures(&tel.departures).expect("durability");
        assert!(!dur_frac.recovery_completed);
        assert_eq!(dur_frac.recovery_time_ns, None);
        assert_eq!(dur_frac.time_below_k2_ns, Some(0));
        assert_eq!(dur_frac.unrestored_objects_at_deadline, 1);
        assert_eq!(dur_frac.recoverable_objects, 3);
        assert!((dur_frac.unrestored_object_fraction().unwrap() - (1.0 / 3.0)).abs() < 1e-12);

        // 4. Reject pre_depart_bytes == 0 and U_corpus == 0 in end-to-end runs.
        let zero_pre_depart = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "reject-zero-pre-depart",
                "windows": { "warmup_ms": 100, "measurement_ms": 2000 },
                "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
                "collection": {
                    "books": [{ "title": "Empty", "pages": { "1": "" } }],
                    "publisher_hosts": [0]
                },
                "departures": [{ "at_ms": 500, "repair_horizon_ms": 1000, "hosts": [1] }]
            }"#,
        )
        .expect("parses");
        let err_dep = run_single_seed(&zero_pre_depart, &profile, 6107)
            .expect_err("must reject pre_depart_bytes == 0");
        assert!(
            err_dep.to_string().contains("pre_depart_bytes == 0"),
            "unexpected error: {err_dep}"
        );

        let zero_u_corpus = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "reject-zero-u-corpus",
                "windows": { "warmup_ms": 100, "measurement_ms": 2000 },
                "hosts": { "count": 2, "storage_budget_bytes": 1048576 },
                "collection": {
                    "books": [{ "title": "Empty", "pages": { "1": "" } }],
                    "publisher_hosts": [0]
                },
                "replication": { "enabled": false, "k_target": 2 }
            }"#,
        )
        .expect("parses");
        let err_u =
            run_single_seed(&zero_u_corpus, &profile, 6108).expect_err("must reject U_corpus == 0");
        assert!(
            err_u.to_string().contains("U_corpus == 0"),
            "unexpected error: {err_u}"
        );
    }

    #[test]
    fn hosting_cost_time_weighted_storage_catches_last_second_deletion_and_deduplicates_u_corpus() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // Build three matched scenarios over [t_warm = 3s, t_end = 23s] (20s window)
        // with 3 hosts all volunteering to hold full replicas (k_target = 3):
        // - Early collect: retires edition 0 at 8s with collect_unreferenced.
        // - Late delete: unpins edition 0 at 8s (dropping U_corpus at 8s identically
        //   to early) but keeps orphaned durable objects until 22.5s (0.5s before t_end).
        // - Unpin-only: unpins edition 0 at 8s and never reclaims orphans.
        // All three keep edition 0 and edition 1 simultaneously during [4s, 8s],
        // editing 1 of 8 leaves (4096 B each) so U_corpus = 32768 + 4096 = 36864 (not 65536!).
        let build = |label: &str, retirements_json: &str| {
            ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "hosting-cost-{label}",
                    "windows": {{ "warmup_ms": 3000, "measurement_ms": 20000 }},
                    "hosts": {{ "count": 3, "storage_budget_bytes": 10485760 }},
                    "dag": {{
                        "depth": 2,
                        "fan_out": 4,
                        "leaf_count": 8,
                        "leaf_bytes": 4096,
                        "publish_mode": "keyed",
                        "pin_published_roots": true,
                        "publisher_hosts": [0]
                    }},
                    "replication": {{
                        "k_target": 3,
                        "reconcile_interval_ms": 1000,
                        "initial_jitter_max_ms": 200,
                        "wake_jitter_max_ms": 100,
                        "volunteer_all_tracked_roots": true,
                        "warmup_convergence_ms": 3000
                    }},
                    "edits": [{{
                        "at_ms": 4000,
                        "convergence_deadline_ms": 3500,
                        "editor_host": 0,
                        "leaf_index": 2,
                        "mutation": "in_place",
                        "pin_new_root": true
                    }}],
                    "edition_retirements": [{retirements_json}]
                }}"#
            ))
            .expect("valid hosting-cost manifest")
        };

        let early = run_single_seed(
            &build(
                "early",
                r#"{ "at_ms": 8000, "edition": 0, "mode": "collect_unreferenced", "grace_period_ms": 0 }"#,
            ),
            &profile,
            6109,
        )
        .expect("early run");
        let late = run_single_seed(
            &build(
                "late",
                r#"{ "at_ms": 8000, "edition": 0, "mode": "unpin_only", "grace_period_ms": 0 },
                   { "at_ms": 22500, "edition": 0, "mode": "collect_unreferenced", "grace_period_ms": 0, "remove_from_u_corpus": false }"#,
            ),
            &profile,
            6109,
        )
        .expect("late run");
        let orphan = run_single_seed(
            &build(
                "orphan",
                r#"{ "at_ms": 8000, "edition": 0, "mode": "unpin_only", "grace_period_ms": 0 }"#,
            ),
            &profile,
            6109,
        )
        .expect("orphan run");

        let hc_early = early.hosting_cost.as_ref().expect("hosting_cost active");
        let hc_late = late.hosting_cost.as_ref().expect("hosting_cost active");
        let hc_orphan = orphan.hosting_cost.as_ref().expect("hosting_cost active");

        // Verify U_corpus shared-object deduplication across retained editions:
        // Initial edition 0 = 8 * 4096 = 32_768 B.
        // After editing 1 leaf while retaining both editions: 32_768 + 4_096 = 36_864 B (never 65_536 B!).
        // After retiring edition 0: back to 32_768 B, with identical U_corpus integral across all three runs.
        assert_eq!(hc_early.u_corpus_at_warm_bytes, 32_768);
        assert_eq!(hc_early.u_corpus_at_end_bytes, 32_768);
        assert_eq!(
            hc_early.window_u_corpus_byte_ns,
            hc_late.window_u_corpus_byte_ns
        );
        assert_eq!(
            hc_early.window_u_corpus_byte_ns,
            hc_orphan.window_u_corpus_byte_ns
        );
        let peak_u_corpus = early
            .stage2
            .storage_timeline
            .samples
            .iter()
            .map(|s| s.u_corpus_bytes)
            .max()
            .unwrap();
        assert_eq!(peak_u_corpus, 36_864);

        // Both early and late collect_unreferenced end with identical final durable bytes at t_end!
        let early_end_bytes = early
            .stage2
            .storage_timeline
            .samples
            .last()
            .unwrap()
            .total_honest_durable_bytes;
        let late_end_bytes = late
            .stage2
            .storage_timeline
            .samples
            .last()
            .unwrap()
            .total_honest_durable_bytes;
        assert_eq!(
            early_end_bytes, late_end_bytes,
            "early and late deletion must converge to identical t_end durable bytes"
        );

        // Yet time-weighted storage_gb_per_useful_gb over [t_warm, t_end] catches the
        // durable bytes held during [8s, 22.5s] even though deleted right before t_end,
        // and unpin_only stays highest!
        assert!(
            hc_late.window_durable_byte_ns > hc_early.window_durable_byte_ns,
            "late-deletion integral ({}) must exceed early-deletion integral ({})",
            hc_late.window_durable_byte_ns,
            hc_early.window_durable_byte_ns
        );
        assert!(
            hc_late.storage_gb_per_useful_gb() > hc_early.storage_gb_per_useful_gb(),
            "late-deletion storage_gb_per_useful_gb ({}) must exceed early ({})",
            hc_late.storage_gb_per_useful_gb(),
            hc_early.storage_gb_per_useful_gb()
        );
        assert!(
            hc_orphan.storage_gb_per_useful_gb() > hc_late.storage_gb_per_useful_gb(),
            "unpin_only hosting cost ({}) must exceed late-deletion ({})",
            hc_orphan.storage_gb_per_useful_gb(),
            hc_late.storage_gb_per_useful_gb()
        );

        // Traffic accounting, egress/ingress conservation, short-window daily rate omission,
        // and diagnostics (control_traffic_fraction, state_bytes_per_host, index_entries_per_host).
        assert!(!hc_early.steady_state_daily_rate_applicable);
        assert_eq!(hc_early.traffic_gb_per_useful_gb_per_day(), None);
        assert_eq!(
            hc_early.window_egress_bytes + hc_early.window_ingress_bytes,
            hc_early.window_total_wire_bytes
        );
        assert_eq!(
            hc_early.window_control_bytes + hc_early.window_payload_bytes,
            hc_early.window_total_wire_bytes
        );
        assert!(hc_early.window_total_wire_bytes > 0);
        assert!(hc_early.control_traffic_pair().as_f64().unwrap() > 0.0);
        assert!(hc_early.total_state_bytes > 0);
        assert!(hc_early.total_index_entries > 0);
        assert_eq!(hc_early.surviving_honest_hosts, 3);
    }

    #[test]
    fn corrupt_durable_copy_never_satisfies_warmup_repair_or_edit_convergence_in_either_host_order()
    {
        use crate::stage2::WireByteSplit;
        use collective_object::{
            CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
        };

        let encode = |links: &[Cid], payload: &[u8]| {
            let mut sorted = links.to_vec();
            sorted.sort();
            let enc = encode_object(
                &sorted,
                payload,
                CompressionCodec::NONE,
                WriteEncryption::None,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("encode");
            (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
        };

        let (leaf_v0_cid, leaf_v0_raw) = encode(&[], &vec![b'a'; 2048]);
        let (root_v0_cid, root_v0_raw) = encode(std::slice::from_ref(&leaf_v0_cid), b"root-v0");
        let (leaf_v1_cid, leaf_v1_raw) = encode(&[], &vec![b'b'; 2048]);
        let (root_v1_cid, root_v1_raw) = encode(std::slice::from_ref(&leaf_v1_cid), b"root-v1");

        let mut surviving_bytes_by_order = Vec::new();
        let mut durable_integrals_by_order = Vec::new();

        for (corrupt_idx, healthy_idx) in [(0u64, 1u64), (1u64, 0u64)] {
            // Sub-case A: One corrupt copy + one healthy copy blocks warmup,
            // edit convergence, and departure repair; an unflushed repair leaves
            // them blocked; flushing the repair unblocks all three at exact t_flush.
            let mut sim = Simulator::new(SimConfig::new(6200 + corrupt_idx));
            let mut stores = BTreeMap::new();
            let mut transports = BTreeMap::new();
            for idx in 0..3u64 {
                let ctx = sim
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                    .expect("add host");
                stores.insert(ctx.host_id(), ctx.store().clone());
                transports.insert(ctx.host_id(), ctx.transport().clone());
            }

            // Seed hosts 0 and 1 with flushed v0 and v1 objects, then corrupt
            // both leaf copies on `corrupt_idx`.
            for idx in [0u64, 1u64] {
                let s = stores[&HostId::new(idx)].clone();
                let objs = vec![
                    (root_v0_cid.clone(), Arc::clone(&root_v0_raw)),
                    (leaf_v0_cid.clone(), Arc::clone(&leaf_v0_raw)),
                    (root_v1_cid.clone(), Arc::clone(&root_v1_raw)),
                    (leaf_v1_cid.clone(), Arc::clone(&leaf_v1_raw)),
                ];
                sim.block_on(async move {
                    for (c, r) in objs {
                        s.put_object(&c, r).await.unwrap();
                    }
                    s.flush().await.unwrap();
                })
                .unwrap();
            }

            let corrupt_host = HostId::new(corrupt_idx);
            let healthy_host = HostId::new(healthy_idx);
            let durable_before_corrupt = stores[&corrupt_host].usage_snapshot().durable_bytes();
            assert!(stores[&corrupt_host].corrupt_stored_object(&leaf_v0_cid));
            assert!(stores[&corrupt_host].corrupt_stored_object(&leaf_v1_cid));
            // Corrupt physical bytes stay in LocalStore durable accounting until repaired.
            assert_eq!(
                stores[&corrupt_host].usage_snapshot().durable_bytes(),
                durable_before_corrupt,
                "corrupt physical bytes must remain in storage accounting"
            );

            let obs = Stage2Observer::new(stores.clone(), transports, true, 2, 10_000);
            obs.register_initial_edition(
                ActiveEdition {
                    edition_index: 0,
                    root_ref: ObjectRef::public(root_v0_cid.clone()),
                    envelope_cid: None,
                    leaf_entries: vec![LogicalLeafEntry {
                        cid: leaf_v0_cid.clone(),
                        leaf_position: 0,
                        revision: 0,
                        logical_bytes: 2048,
                        path_cids: vec![root_v0_cid.clone(), leaf_v0_cid.clone()],
                    }],
                    leaf_paths: vec![],
                    leaf_payloads: vec![],
                    member_cids: BTreeSet::from([root_v0_cid.clone(), leaf_v0_cid.clone()]),
                    retired: false,
                    in_u_corpus: true,
                },
                0,
            );
            obs.on_host_flushed(healthy_host, 500);

            // Commit edit v1 at t = 1_000 (k_target = 2, deadline = 8_000).
            let edit_sig = CancellationToken::new();
            obs.register_scheduled_edit(0, 1_000, false, healthy_host, 2, vec![0]);
            obs.commit_edit_edition(
                0,
                1_000,
                8_000,
                root_v0_cid.clone(),
                ActiveEdition {
                    edition_index: 1,
                    root_ref: ObjectRef::public(root_v1_cid.clone()),
                    envelope_cid: None,
                    leaf_entries: vec![LogicalLeafEntry {
                        cid: leaf_v1_cid.clone(),
                        leaf_position: 0,
                        revision: 1,
                        logical_bytes: 2048,
                        path_cids: vec![root_v1_cid.clone(), leaf_v1_cid.clone()],
                    }],
                    leaf_paths: vec![],
                    leaf_payloads: vec![],
                    member_cids: BTreeSet::from([root_v1_cid.clone(), leaf_v1_cid.clone()]),
                    retired: false,
                    in_u_corpus: true,
                },
                vec![root_v1_cid.clone(), leaf_v1_cid.clone()],
                (root_v1_raw.len() + leaf_v1_raw.len()) as u64,
                WireByteSplit::default(),
                edit_sig.clone(),
            );
            assert!(
                !edit_sig.is_cancelled(),
                "corrupt flushed copy must not satisfy edit convergence (corrupt_idx={corrupt_idx})"
            );

            // Depart Host 2 at t = 2_000 (leaves Host 0 and Host 1: 1 healthy + 1 corrupt).
            sim.depart_host(HostId::new(2)).unwrap();
            obs.begin_departure_wave(0, 2_000, 6_000, 2, &[HostId::new(2)], false)
                .expect("departure begins");

            // Unflushed repair on corrupt_host at t = 3_000 must NOT satisfy warmup,
            // edit convergence, or departure repair!
            let s_corrupt = stores[&corrupt_host].clone();
            let (l0c, l0r, l1c, l1r) = (
                leaf_v0_cid.clone(),
                Arc::clone(&leaf_v0_raw),
                leaf_v1_cid.clone(),
                Arc::clone(&leaf_v1_raw),
            );
            sim.block_on(async move {
                s_corrupt.put_object(&l0c, l0r).await.unwrap();
                s_corrupt.put_object(&l1c, l1r).await.unwrap();
                // Deliberately NO flush() yet!
            })
            .unwrap();
            obs.on_host_flushed(healthy_host, 3_000);
            assert!(
                !edit_sig.is_cancelled(),
                "unflushed repair must not satisfy edit convergence"
            );

            // Flush the repair at t = 4_000 -> warmup, edit, and repair ALL converge at 4_000!
            let s_flush = stores[&corrupt_host].clone();
            sim.block_on(async move { s_flush.flush().await.unwrap() })
                .unwrap();
            obs.on_host_flushed(corrupt_host, 4_000);
            assert!(
                edit_sig.is_cancelled(),
                "flushed repair must unblock edit convergence"
            );

            obs.finalize_departure_wave(0, 8_000).unwrap();
            let tel = obs
                .finish(0, 8_000, BTreeMap::new(), BTreeMap::new())
                .unwrap();
            assert!(tel.replication.initial_converged);
            assert_eq!(tel.replication.t_initial_converged_ns, Some(4_000));
            assert_eq!(tel.edits[0].t_propagated_ns, Some(4_000));
            assert!(tel.edits[0].converged);

            let dep = &tel.departures[0];
            assert_eq!(dep.pre_depart_bytes, 4096);
            assert_eq!(dep.verifiable_surviving_bytes, 4096);
            assert_eq!(dep.t_safe_k2_ns, Some(4_000));
            assert_eq!(dep.t_restored_ns, Some(4_000));
            assert_eq!(dep.recovery_time_ns, Some(2_000));
            assert_eq!(dep.time_below_k2_ns, Some(2_000));
            assert!(dep.recovery_completed);
            // At t = 2_000 (before flush), both leaves had only 1 valid replica!
            assert_eq!(dep.replica_timeline[0].min_recoverable_replicas, 1);
            assert_eq!(dep.replica_timeline[0].objects_below_k2, 2);

            // Sub-case B: Unrepaired corrupt copy yields exact 1 valid replica,
            // unrecovered k=2, identical surviving bytes, and retains corrupt physical
            // bytes in storage accounting in BOTH host orders.
            let mut sim_b = Simulator::new(SimConfig::new(6210 + corrupt_idx));
            let mut stores_b = BTreeMap::new();
            let mut transports_b = BTreeMap::new();
            for idx in 0..3u64 {
                let ctx = sim_b
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                    .expect("add host");
                stores_b.insert(ctx.host_id(), ctx.store().clone());
                transports_b.insert(ctx.host_id(), ctx.transport().clone());
            }
            for idx in [0u64, 1u64] {
                let s = stores_b[&HostId::new(idx)].clone();
                let (rc, rr, lc, lr) = (
                    root_v0_cid.clone(),
                    Arc::clone(&root_v0_raw),
                    leaf_v0_cid.clone(),
                    Arc::clone(&leaf_v0_raw),
                );
                sim_b
                    .block_on(async move {
                        s.put_object(&rc, rr).await.unwrap();
                        s.put_object(&lc, lr).await.unwrap();
                        s.flush().await.unwrap();
                    })
                    .unwrap();
            }
            assert!(stores_b[&HostId::new(corrupt_idx)].corrupt_stored_object(&leaf_v0_cid));
            let obs_b = Stage2Observer::new(stores_b, transports_b, true, 2, 5_000);
            obs_b.register_initial_edition(
                ActiveEdition {
                    edition_index: 0,
                    root_ref: ObjectRef::public(root_v0_cid.clone()),
                    envelope_cid: None,
                    leaf_entries: vec![LogicalLeafEntry {
                        cid: leaf_v0_cid.clone(),
                        leaf_position: 0,
                        revision: 0,
                        logical_bytes: 2048,
                        path_cids: vec![root_v0_cid.clone(), leaf_v0_cid.clone()],
                    }],
                    leaf_paths: vec![],
                    leaf_payloads: vec![],
                    member_cids: BTreeSet::from([root_v0_cid.clone(), leaf_v0_cid.clone()]),
                    retired: false,
                    in_u_corpus: true,
                },
                0,
            );
            sim_b.depart_host(HostId::new(2)).unwrap();
            obs_b
                .begin_departure_wave(0, 1_000, 4_000, 2, &[HostId::new(2)], false)
                .expect("departure begins");
            obs_b.finalize_departure_wave(0, 5_000).unwrap();
            let tel_b = obs_b
                .finish(0, 5_000, BTreeMap::new(), BTreeMap::new())
                .unwrap();
            assert!(!tel_b.replication.initial_converged);
            let dur_b = SeedDurability::from_departures(&tel_b.departures).expect("durability");
            assert_eq!(dur_b.verifiable_surviving_bytes, 2048);
            assert_eq!(dur_b.data_loss_fraction(), 0.0);
            assert!(!dur_b.recovery_completed);
            assert_eq!(dur_b.recovery_time_ns, None);
            assert_eq!(dur_b.time_below_k2_ns, None);
            assert_eq!(dur_b.unrestored_objects_at_deadline, 1);
            assert_eq!(dur_b.recoverable_objects, 2);

            let hc_b = SeedHostingCost::from_stage2(&tel_b).expect("hosting cost");
            let expected_two_host_bytes = 2 * (root_v0_raw.len() + leaf_v0_raw.len()) as u128;
            assert_eq!(
                hc_b.window_durable_byte_ns,
                expected_two_host_bytes * 5_000,
                "corrupt physical copy must remain counted in durable storage integral"
            );
            surviving_bytes_by_order.push(dur_b.verifiable_surviving_bytes);
            durable_integrals_by_order.push(hc_b.window_durable_byte_ns);
        }

        assert_eq!(surviving_bytes_by_order[0], surviving_bytes_by_order[1]);
        assert_eq!(durable_integrals_by_order[0], durable_integrals_by_order[1]);
    }

    #[test]
    fn corrupt_primary_or_first_host_copy_falls_back_to_intact_copy_for_path_resolution_and_member_collection()
     {
        use collective_host::encode_dag_node_object;
        use collective_object::{CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption};

        let bounds = ObjectBounds::DRAFT_DEFAULT;
        let policy = FormatPolicy::AllowDraft;

        let leaf_enc = encode_dag_node_object(
            &DagNode::Leaf(vec![b'p'; 1024]),
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy,
        )
        .expect("encode leaf");
        let branch_key = b"c0000".to_vec();
        let leaf_key = b"c0000".to_vec();
        let branch_enc = encode_dag_node_object(
            &DagNode::Branch(BTreeMap::from([(
                leaf_key.clone(),
                ObjectRef::public(leaf_enc.cid().clone()),
            )])),
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy,
        )
        .expect("encode branch");
        let root_enc = encode_dag_node_object(
            &DagNode::Branch(BTreeMap::from([(
                branch_key.clone(),
                ObjectRef::public(branch_enc.cid().clone()),
            )])),
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy,
        )
        .expect("encode root");

        let root_cid = root_enc.cid().clone();
        let branch_cid = branch_enc.cid().clone();
        let leaf_cid = leaf_enc.cid().clone();
        let root_raw: Arc<[u8]> = Arc::from(root_enc.raw_bytes());
        let branch_raw: Arc<[u8]> = Arc::from(branch_enc.raw_bytes());
        let leaf_raw: Arc<[u8]> = Arc::from(leaf_enc.raw_bytes());

        for (corrupt_idx, healthy_idx) in [(0u64, 1u64), (1u64, 0u64)] {
            let mut sim = Simulator::new(SimConfig::new(6220 + corrupt_idx));
            let mut stores = BTreeMap::new();
            let mut transports = BTreeMap::new();
            for idx in 0..2u64 {
                let ctx = sim
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                    .expect("add host");
                let s = ctx.store().clone();
                let objs = vec![
                    (root_cid.clone(), Arc::clone(&root_raw)),
                    (branch_cid.clone(), Arc::clone(&branch_raw)),
                    (leaf_cid.clone(), Arc::clone(&leaf_raw)),
                ];
                sim.block_on(async move {
                    for (c, r) in objs {
                        s.put_object(&c, r).await.unwrap();
                    }
                    s.flush().await.unwrap();
                })
                .unwrap();
                stores.insert(ctx.host_id(), ctx.store().clone());
                transports.insert(ctx.host_id(), ctx.transport().clone());
            }

            assert!(stores[&HostId::new(corrupt_idx)].corrupt_stored_object(&branch_cid));
            let observer = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);

            // 1. Path resolution starting from the CORRUPT primary store must skip
            //    the corrupt local copy and fall back to the intact copy on the other host.
            let mut cache = BTreeMap::new();
            let (resolved_ref, resolved_path) = resolve_dag_leaf_path(
                &stores[&HostId::new(corrupt_idx)],
                Some(&observer),
                &ObjectRef::public(root_cid.clone()),
                &[branch_key.clone(), leaf_key.clone()],
                None,
                &mut cache,
            )
            .expect("path resolution must skip corrupt primary/earlier copy");
            assert_eq!(resolved_ref.cid(), &leaf_cid);
            assert_eq!(
                resolved_path,
                vec![root_cid.clone(), branch_cid.clone(), leaf_cid.clone()]
            );

            // 2. Also verify starting from the healthy primary store succeeds identically.
            let mut cache_healthy = BTreeMap::new();
            let (resolved_ref_h, resolved_path_h) = resolve_dag_leaf_path(
                &stores[&HostId::new(healthy_idx)],
                Some(&observer),
                &ObjectRef::public(root_cid.clone()),
                &[branch_key.clone(), leaf_key.clone()],
                None,
                &mut cache_healthy,
            )
            .expect("path resolution from healthy store succeeds");
            assert_eq!(resolved_ref_h.cid(), &leaf_cid);
            assert_eq!(resolved_path_h, resolved_path);

            // 3. Visible member collection via observer must skip corrupt copy on
            //    Host 0 or Host 1 and never truncate descendants beneath `branch_cid`.
            let members = collect_visible_member_cids_from_observer(&observer, &root_cid);
            assert_eq!(
                members,
                BTreeSet::from([root_cid.clone(), branch_cid.clone(), leaf_cid.clone()]),
                "corrupt interior copy on host {corrupt_idx} must not truncate member collection"
            );
        }
    }

    #[test]
    fn durability_volatile_interior_node_flushed_during_repair_is_tracked_in_horizon_recovery() {
        use crate::scorecard::RecoveryScope;
        use collective_object::{
            CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
        };

        let encode = |links: &[Cid], payload: &[u8]| {
            let mut sorted = links.to_vec();
            sorted.sort();
            let enc = encode_object(
                &sorted,
                payload,
                CompressionCodec::NONE,
                WriteEncryption::None,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .expect("encode");
            (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
        };

        let (l0_cid, l0_raw) = encode(&[], &vec![b'0'; 1024]);
        let (l1_cid, l1_raw) = encode(&[], &vec![b'1'; 1024]);
        let (l2_cid, l2_raw) = encode(&[], &vec![b'2'; 1024]);
        let (l3_cid, l3_raw) = encode(&[], &vec![b'3'; 1024]);
        let (b0_cid, b0_raw) = encode(&[l0_cid.clone(), l1_cid.clone()], b"b0");
        let (b1_cid, b1_raw) = encode(&[l2_cid.clone(), l3_cid.clone()], b"b1");
        let (r_cid, r_raw) = encode(&[b0_cid.clone(), b1_cid.clone()], b"root");

        let make_edition = || ActiveEdition {
            edition_index: 0,
            root_ref: ObjectRef::public(r_cid.clone()),
            envelope_cid: None,
            leaf_entries: vec![
                LogicalLeafEntry {
                    cid: l0_cid.clone(),
                    leaf_position: 0,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), b0_cid.clone(), l0_cid.clone()],
                },
                LogicalLeafEntry {
                    cid: l1_cid.clone(),
                    leaf_position: 1,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), b0_cid.clone(), l1_cid.clone()],
                },
                LogicalLeafEntry {
                    cid: l2_cid.clone(),
                    leaf_position: 2,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), b1_cid.clone(), l2_cid.clone()],
                },
                LogicalLeafEntry {
                    cid: l3_cid.clone(),
                    leaf_position: 3,
                    revision: 0,
                    logical_bytes: 1024,
                    path_cids: vec![r_cid.clone(), b1_cid.clone(), l3_cid.clone()],
                },
            ],
            leaf_paths: vec![],
            leaf_payloads: vec![],
            member_cids: BTreeSet::from([
                r_cid.clone(),
                b0_cid.clone(),
                b1_cid.clone(),
                l0_cid.clone(),
                l1_cid.clone(),
                l2_cid.clone(),
                l3_cid.clone(),
            ]),
            retired: false,
            in_u_corpus: true,
        };

        let all_objs = vec![
            (r_cid.clone(), Arc::clone(&r_raw)),
            (b0_cid.clone(), Arc::clone(&b0_raw)),
            (b1_cid.clone(), Arc::clone(&b1_raw)),
            (l0_cid.clone(), Arc::clone(&l0_raw)),
            (l1_cid.clone(), Arc::clone(&l1_raw)),
            (l2_cid.clone(), Arc::clone(&l2_raw)),
            (l3_cid.clone(), Arc::clone(&l3_raw)),
        ];
        let without_b0: Vec<_> = all_objs
            .iter()
            .filter(|(c, _)| c != &b0_cid)
            .cloned()
            .collect();

        // Case 1: Interior node B0 is volatile on Host 1 at departure, flushed at
        // t = 3_000, and remains at only 1 durable copy at deadline t = 6_000.
        // Horizon union has zero data loss AND MUST track B0 in recoverable_objects
        // as under-replicated (never falsely reporting recovery_completed = true!).
        {
            let mut sim = Simulator::new(SimConfig::new(6230));
            let mut stores = BTreeMap::new();
            let mut transports = BTreeMap::new();
            for idx in 0..3u64 {
                let ctx = sim
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                    .expect("add host");
                stores.insert(ctx.host_id(), ctx.store().clone());
                transports.insert(ctx.host_id(), ctx.transport().clone());
            }
            let s0 = stores[&HostId::new(0)].clone();
            let s1 = stores[&HostId::new(1)].clone();
            let s2 = stores[&HostId::new(2)].clone();
            let (all0, wb1, wb2, b0c, b0r) = (
                all_objs.clone(),
                without_b0.clone(),
                without_b0.clone(),
                b0_cid.clone(),
                Arc::clone(&b0_raw),
            );
            sim.block_on(async move {
                for (c, r) in all0 {
                    s0.put_object(&c, r).await.unwrap();
                }
                s0.flush().await.unwrap();

                for (c, r) in wb1 {
                    s1.put_object(&c, r).await.unwrap();
                }
                s1.flush().await.unwrap();
                // Put B0 VOLATILE (unflushed) on Host 1 before departure!
                s1.put_object(&b0c, b0r).await.unwrap();

                for (c, r) in wb2 {
                    s2.put_object(&c, r).await.unwrap();
                }
                s2.flush().await.unwrap();
            })
            .unwrap();

            let obs = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);
            obs.register_initial_edition(make_edition(), 0);
            sim.depart_host(HostId::new(0)).unwrap();
            obs.begin_departure_wave(0, 1_000, 5_000, 2, &[HostId::new(0)], true)
                .expect("departure begins");

            // Host 1 flushes B0 during the repair window at t = 3_000 (1 durable copy only).
            let s1_flush = stores[&HostId::new(1)].clone();
            sim.block_on(async move { s1_flush.flush().await.unwrap() })
                .unwrap();
            obs.on_host_flushed(HostId::new(1), 3_000);

            obs.finalize_departure_wave(0, 6_000).unwrap();
            let tel = obs
                .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
                .unwrap();
            let dur = SeedDurability::from_departures(&tel.departures).expect("durability");

            assert_eq!(dur.pre_depart_bytes, 4096);
            assert_eq!(dur.verifiable_surviving_bytes, 4096);
            assert_eq!(dur.data_loss_fraction(), 0.0);
            assert_eq!(dur.recovery_scope, RecoveryScope::Full);
            assert_eq!(dur.permanently_lost_objects, 0);
            assert_eq!(dur.recoverable_objects, 7);
            assert_eq!(dur.unrestored_objects_at_deadline, 1);
            assert!((dur.unrestored_object_fraction().unwrap() - (1.0 / 7.0)).abs() < 1e-12);
            assert!(!dur.recovery_completed);
            assert_eq!(dur.recovery_time_ns, None);
            assert_eq!(dur.time_below_k2_ns, None);
        }

        // Case 2: Host 1 flushes B0 at t = 3_000 and Host 2 replicates & flushes B0
        // at t = 4_500 -> exact recovery_time_ns = 3_500 and time_below_k2_ns = 3_500.
        {
            let mut sim = Simulator::new(SimConfig::new(6231));
            let mut stores = BTreeMap::new();
            let mut transports = BTreeMap::new();
            for idx in 0..3u64 {
                let ctx = sim
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                    .expect("add host");
                stores.insert(ctx.host_id(), ctx.store().clone());
                transports.insert(ctx.host_id(), ctx.transport().clone());
            }
            let s0 = stores[&HostId::new(0)].clone();
            let s1 = stores[&HostId::new(1)].clone();
            let s2 = stores[&HostId::new(2)].clone();
            let (all0, wb1, wb2, b0c, b0r) = (
                all_objs,
                without_b0.clone(),
                without_b0,
                b0_cid.clone(),
                Arc::clone(&b0_raw),
            );
            sim.block_on(async move {
                for (c, r) in all0 {
                    s0.put_object(&c, r).await.unwrap();
                }
                s0.flush().await.unwrap();

                for (c, r) in wb1 {
                    s1.put_object(&c, r).await.unwrap();
                }
                s1.flush().await.unwrap();
                s1.put_object(&b0c, b0r).await.unwrap();

                for (c, r) in wb2 {
                    s2.put_object(&c, r).await.unwrap();
                }
                s2.flush().await.unwrap();
            })
            .unwrap();

            let obs = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);
            obs.register_initial_edition(make_edition(), 0);
            sim.depart_host(HostId::new(0)).unwrap();
            obs.begin_departure_wave(0, 1_000, 5_000, 2, &[HostId::new(0)], true)
                .expect("departure begins");

            let s1_flush = stores[&HostId::new(1)].clone();
            sim.block_on(async move { s1_flush.flush().await.unwrap() })
                .unwrap();
            obs.on_host_flushed(HostId::new(1), 3_000);

            let s2_rep = stores[&HostId::new(2)].clone();
            let (b0c2, b0r2) = (b0_cid.clone(), Arc::clone(&b0_raw));
            sim.block_on(async move {
                s2_rep.put_object(&b0c2, b0r2).await.unwrap();
                s2_rep.flush().await.unwrap();
            })
            .unwrap();
            obs.on_host_flushed(HostId::new(2), 4_500);

            obs.finalize_departure_wave(0, 6_000).unwrap();
            let tel = obs
                .finish(0, 6_000, BTreeMap::new(), BTreeMap::new())
                .unwrap();
            let dur = SeedDurability::from_departures(&tel.departures).expect("durability");

            assert_eq!(dur.data_loss_fraction(), 0.0);
            assert_eq!(dur.permanently_lost_objects, 0);
            assert_eq!(dur.recoverable_objects, 7);
            assert!(dur.recovery_completed);
            assert_eq!(dur.recovery_time_ns, Some(3_500));
            assert_eq!(dur.time_below_k2_ns, Some(3_500));
            assert_eq!(dur.unrestored_objects_at_deadline, 0);
        }
    }

    #[test]
    fn hosting_cost_isolates_repair_window_wire_bytes_with_overlapping_waves_and_exact_conservation()
     {
        use crate::json::JsonValue;

        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // Scenario with steady-state traffic BEFORE departures ([3s, 6s]),
        // TWO OVERLAPPING departure repair waves:
        //   Wave 0: [6s, 11s] (host 0 departs)
        //   Wave 1: [8s, 13s] (host 1 departs -> overlaps Wave 0 on [8s, 11s]!)
        // and steady-state traffic AFTER repair ([13s, 18s]).
        let manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "repair-wire-isolation-overlap",
                "windows": { "warmup_ms": 3000, "measurement_ms": 15000 },
                "hosts": {
                    "count": 6,
                    "storage_budget_bytes": 10485760,
                    "reader_initial_cache": "empty"
                },
                "dag": {
                    "depth": 2,
                    "fan_out": 2,
                    "leaf_count": 4,
                    "leaf_bytes": 2048,
                    "publish_mode": "public",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                },
                "replication": {
                    "k_target": 3,
                    "reconcile_interval_ms": 500,
                    "initial_jitter_max_ms": 100,
                    "wake_jitter_max_ms": 50,
                    "volunteer_all_tracked_roots": true,
                    "warmup_convergence_ms": 3000
                },
                "departures": [
                    { "at_ms": 6000, "repair_horizon_ms": 5000, "hosts": [0] },
                    { "at_ms": 8000, "repair_horizon_ms": 5000, "hosts": [1] }
                ],
                "workload": {
                    "requests": [
                        { "at_ms": 4000, "reader_host": 5, "leaf_index": 0 },
                        { "at_ms": 7000, "reader_host": 5, "leaf_index": 1 },
                        { "at_ms": 9500, "reader_host": 5, "leaf_index": 2 },
                        { "at_ms": 12000, "reader_host": 5, "leaf_index": 3 },
                        { "at_ms": 15000, "reader_host": 4, "leaf_index": 0 }
                    ]
                }
            }"#,
        )
        .expect("valid overlapping-departure manifest");

        let res = run_single_seed(&manifest, &profile, 6240).expect("run succeeds");
        let hc = res.hosting_cost.as_ref().expect("hosting_cost active");

        // Traffic occurred both inside repair windows AND outside repair windows.
        assert!(
            hc.repair_window_total_wire_bytes > 0,
            "repair windows must capture nonzero honest wire traffic"
        );
        assert!(
            hc.steady_state_total_wire_bytes > 0,
            "pre- and post-repair periods must capture nonzero steady-state wire traffic"
        );
        assert_eq!(hc.per_wave_repair_wire.len(), 2);
        let sum_individual_waves = hc.per_wave_repair_wire[0].total_wire_bytes()
            + hc.per_wave_repair_wire[1].total_wire_bytes();
        assert!(
            sum_individual_waves > hc.repair_window_total_wire_bytes,
            "overlapping waves ({sum_individual_waves} raw sum) must be unioned ({}) so overlap bytes are never charged twice",
            hc.repair_window_total_wire_bytes
        );

        // Exact conservation across every byte counter.
        assert_eq!(
            hc.repair_window_total_wire_bytes + hc.steady_state_total_wire_bytes,
            hc.window_total_wire_bytes
        );
        assert_eq!(
            hc.repair_window_egress_bytes + hc.steady_state_egress_bytes,
            hc.window_egress_bytes
        );
        assert_eq!(
            hc.repair_window_ingress_bytes + hc.steady_state_ingress_bytes,
            hc.window_ingress_bytes
        );
        assert_eq!(
            hc.repair_window_control_bytes + hc.steady_state_control_bytes,
            hc.window_control_bytes
        );
        assert_eq!(
            hc.repair_window_payload_bytes + hc.steady_state_payload_bytes,
            hc.window_payload_bytes
        );

        // Verify canonical JSON exposes both repair_window_traffic (with per_seed_waves)
        // and steady_state_traffic with exact conservation.
        let report = ScorecardReport::from_seed_results(
            ScorecardProvenance {
                simulator_version: SIMULATOR_VERSION.to_owned(),
                suite: "test".to_owned(),
                scenario_name: manifest.name.clone(),
                profile_name: profile.name.clone(),
                scenario_manifest_sha256: "a".repeat(64),
                link_profile_sha256: "b".repeat(64),
                seed_set_id: "overlap-test".to_owned(),
                seeds: vec![6240],
            },
            vec![res],
        );
        let canonical = report.to_canonical_json().expect("canonical json");
        let parsed = JsonValue::parse(&canonical).expect("parse canonical json");
        let hc_dim = parsed
            .as_object()
            .unwrap()
            .get("scenarios")
            .unwrap()
            .as_object()
            .unwrap()
            .get(&manifest.name)
            .unwrap()
            .as_object()
            .unwrap()
            .get(&profile.name)
            .unwrap()
            .as_object()
            .unwrap()
            .get("dimensions")
            .unwrap()
            .as_object()
            .unwrap()
            .get("hosting_cost")
            .unwrap()
            .as_object()
            .unwrap();
        let diags = hc_dim.get("diagnostics").unwrap().as_object().unwrap();
        let rw_json = diags
            .get("repair_window_traffic")
            .unwrap()
            .as_object()
            .unwrap();
        let ss_json = diags
            .get("steady_state_traffic")
            .unwrap()
            .as_object()
            .unwrap();
        let total_json = hc_dim
            .get("metrics")
            .unwrap()
            .as_object()
            .unwrap()
            .get("traffic_gb_per_useful_gb")
            .unwrap()
            .as_object()
            .unwrap();

        let rw_wire = rw_json["per_seed_wire_bytes"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        let ss_wire = ss_json["per_seed_wire_bytes"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        let tot_wire = total_json["per_seed_wire_bytes"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        assert_eq!(rw_wire + ss_wire, tot_wire);
        let rw_egress = rw_json["egress"].as_object().unwrap()["per_seed_bytes"]
            .as_array()
            .unwrap()[0]
            .as_u64()
            .unwrap();
        let ss_egress = ss_json["egress"].as_object().unwrap()["per_seed_bytes"]
            .as_array()
            .unwrap()[0]
            .as_u64()
            .unwrap();
        let tot_egress = diags["window_egress_bytes_per_seed"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        assert_eq!(rw_egress + ss_egress, tot_egress);
        let rw_ctrl = rw_json["per_seed_control_bytes"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        let ss_ctrl = ss_json["per_seed_control_bytes"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        let tot_ctrl = diags["window_control_bytes_per_seed"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        assert_eq!(rw_ctrl + ss_ctrl, tot_ctrl);
        let rw_pay = rw_json["per_seed_payload_bytes"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        let ss_pay = ss_json["per_seed_payload_bytes"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        let tot_pay = diags["window_payload_bytes_per_seed"].as_array().unwrap()[0]
            .as_u64()
            .unwrap();
        assert_eq!(rw_pay + ss_pay, tot_pay);
        assert_eq!(
            rw_json["per_seed_waves"].as_array().unwrap()[0]
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn two_edition_shared_leaf_durability_vs_u_corpus_and_nonzero_grace_boundary() {
        use crate::scorecard::RecoveryScope;
        use collective_object::{
            CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
        };

        // Part A: Two retained editions R1 (edition 0) and R2 (edition 1) share an
        // unchanged logical leaf L_shared (2048 B) plus a per-edition leaf (1024 B).
        // Losing ONLY R1's interior branch B1 breaks R1's citation while R2 stays
        // intact. Both editions MUST contribute to pre_depart_bytes (6144 B), only
        // R2's citation to L_shared survives (4096 B surviving, 2048 B lost), and
        // L_shared MUST contribute ONLY ONCE to U_corpus (4096 B, not 6144 B)!
        {
            let encode = |links: &[Cid], payload: &[u8]| {
                let mut sorted = links.to_vec();
                sorted.sort();
                let enc = encode_object(
                    &sorted,
                    payload,
                    CompressionCodec::NONE,
                    WriteEncryption::None,
                    &ObjectBounds::DRAFT_DEFAULT,
                    FormatPolicy::AllowDraft,
                )
                .expect("encode");
                (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
            };

            let (l_shared_cid, l_shared_raw) = encode(&[], &vec![b's'; 2048]);
            let (l_v0_cid, l_v0_raw) = encode(&[], &vec![b'0'; 1024]);
            let (l_v1_cid, l_v1_raw) = encode(&[], &vec![b'1'; 1024]);
            let (b1_cid, b1_raw) = encode(std::slice::from_ref(&l_shared_cid), b"r1-branch");
            let (b2_cid, b2_raw) = encode(std::slice::from_ref(&l_shared_cid), b"r2-branch");
            let (r1_cid, r1_raw) = encode(&[b1_cid.clone(), l_v0_cid.clone()], b"root-r1");
            let (r2_cid, r2_raw) = encode(&[b2_cid.clone(), l_v1_cid.clone()], b"root-r2");

            let mut sim = Simulator::new(SimConfig::new(6250));
            let mut stores = BTreeMap::new();
            let mut transports = BTreeMap::new();
            for idx in 0..3u64 {
                let ctx = sim
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                    .expect("add host");
                stores.insert(ctx.host_id(), ctx.store().clone());
                transports.insert(ctx.host_id(), ctx.transport().clone());
            }

            // Host 0 holds B1 (sole holder); Hosts 1 & 2 hold all other objects.
            let surviving_objs = vec![
                (r1_cid.clone(), Arc::clone(&r1_raw)),
                (l_v0_cid.clone(), Arc::clone(&l_v0_raw)),
                (r2_cid.clone(), Arc::clone(&r2_raw)),
                (b2_cid.clone(), Arc::clone(&b2_raw)),
                (l_v1_cid.clone(), Arc::clone(&l_v1_raw)),
                (l_shared_cid.clone(), Arc::clone(&l_shared_raw)),
            ];
            let s0 = stores[&HostId::new(0)].clone();
            let b1_pair = (b1_cid.clone(), Arc::clone(&b1_raw));
            let all0 = surviving_objs.clone();
            sim.block_on(async move {
                for (c, r) in all0 {
                    s0.put_object(&c, r).await.unwrap();
                }
                s0.put_object(&b1_pair.0, b1_pair.1).await.unwrap();
                s0.flush().await.unwrap();
            })
            .unwrap();
            for idx in [1u64, 2u64] {
                let s = stores[&HostId::new(idx)].clone();
                let objs = surviving_objs.clone();
                sim.block_on(async move {
                    for (c, r) in objs {
                        s.put_object(&c, r).await.unwrap();
                    }
                    s.flush().await.unwrap();
                })
                .unwrap();
            }

            let obs = Stage2Observer::new(stores, transports, false, 2, 1_000);
            obs.register_initial_edition(
                ActiveEdition {
                    edition_index: 0,
                    root_ref: ObjectRef::public(r1_cid.clone()),
                    envelope_cid: None,
                    leaf_entries: vec![
                        LogicalLeafEntry {
                            cid: l_shared_cid.clone(),
                            leaf_position: 0,
                            revision: 0,
                            logical_bytes: 2048,
                            path_cids: vec![r1_cid.clone(), b1_cid.clone(), l_shared_cid.clone()],
                        },
                        LogicalLeafEntry {
                            cid: l_v0_cid.clone(),
                            leaf_position: 1,
                            revision: 0,
                            logical_bytes: 1024,
                            path_cids: vec![r1_cid.clone(), l_v0_cid.clone()],
                        },
                    ],
                    leaf_paths: vec![],
                    leaf_payloads: vec![],
                    member_cids: BTreeSet::from([
                        r1_cid.clone(),
                        b1_cid.clone(),
                        l_shared_cid.clone(),
                        l_v0_cid.clone(),
                    ]),
                    retired: false,
                    in_u_corpus: true,
                },
                0,
            );

            // Commit R2 as second retained edition sharing L_shared at (pos=0, rev=0).
            obs.register_scheduled_edit(0, 500, true, HostId::new(1), 2, vec![1]);
            obs.commit_edit_edition(
                0,
                500,
                1_000,
                r1_cid.clone(),
                ActiveEdition {
                    edition_index: 1,
                    root_ref: ObjectRef::public(r2_cid.clone()),
                    envelope_cid: None,
                    leaf_entries: vec![
                        LogicalLeafEntry {
                            cid: l_shared_cid.clone(),
                            leaf_position: 0,
                            revision: 0,
                            logical_bytes: 2048,
                            path_cids: vec![r2_cid.clone(), b2_cid.clone(), l_shared_cid.clone()],
                        },
                        LogicalLeafEntry {
                            cid: l_v1_cid.clone(),
                            leaf_position: 1,
                            revision: 1,
                            logical_bytes: 1024,
                            path_cids: vec![r2_cid.clone(), l_v1_cid.clone()],
                        },
                    ],
                    leaf_paths: vec![],
                    leaf_payloads: vec![],
                    member_cids: BTreeSet::from([
                        r2_cid.clone(),
                        b2_cid.clone(),
                        l_shared_cid.clone(),
                        l_v1_cid.clone(),
                    ]),
                    retired: false,
                    in_u_corpus: true,
                },
                vec![r2_cid, b2_cid, l_v1_cid],
                0,
                crate::stage2::WireByteSplit::default(),
                CancellationToken::new(),
            );
            obs.snapshot_at_warm(1_000);

            sim.depart_host(HostId::new(0)).unwrap();
            obs.begin_departure_wave(0, 2_000, 4_000, 2, &[HostId::new(0)], true)
                .expect("departure begins");
            obs.finalize_departure_wave(0, 6_000).unwrap();
            let tel = obs
                .finish(1_000, 6_000, BTreeMap::new(), BTreeMap::new())
                .unwrap();

            let dur = SeedDurability::from_departures(&tel.departures).expect("durability");
            assert_eq!(
                dur.pre_depart_bytes, 6144,
                "both retained editions R1 (3072) and R2 (3072) must contribute to pre_depart_bytes"
            );
            assert_eq!(
                dur.verifiable_surviving_bytes, 4096,
                "R1's broken citation to L_shared (2048 B) must count as lost even while R2's citation survives"
            );
            assert_eq!(dur.lost_bytes, 2048);
            assert!((dur.data_loss_fraction() - (2048.0 / 6144.0)).abs() < 1e-12);
            assert_eq!(dur.recovery_scope, RecoveryScope::PartialAfterLoss);

            let hc = SeedHostingCost::from_stage2(&tel).expect("hosting cost");
            assert_eq!(
                hc.u_corpus_at_warm_bytes, 4096,
                "shared logical leaf must contribute only once to U_corpus (2048 + 1024 + 1024)"
            );
            assert_eq!(hc.u_corpus_at_end_bytes, 4096);
            assert_eq!(hc.window_u_corpus_byte_ns, 4096u128 * 5_000u128);
        }

        // Part B: Exact nonzero grace boundary + unpin_only vs collect_unreferenced.
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        let build = |mode: &str| {
            ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "grace-boundary-{mode}",
                    "windows": {{ "warmup_ms": 3000, "measurement_ms": 20000 }},
                    "hosts": {{ "count": 3, "storage_budget_bytes": 10485760 }},
                    "dag": {{
                        "depth": 2,
                        "fan_out": 4,
                        "leaf_count": 8,
                        "leaf_bytes": 4096,
                        "publish_mode": "keyed",
                        "pin_published_roots": true,
                        "publisher_hosts": [0]
                    }},
                    "replication": {{
                        "k_target": 3,
                        "reconcile_interval_ms": 1000,
                        "initial_jitter_max_ms": 200,
                        "wake_jitter_max_ms": 100,
                        "volunteer_all_tracked_roots": true,
                        "warmup_convergence_ms": 3000
                    }},
                    "edits": [{{
                        "at_ms": 4000,
                        "convergence_deadline_ms": 3500,
                        "editor_host": 0,
                        "leaf_index": 2,
                        "mutation": "in_place",
                        "pin_new_root": true
                    }}],
                    "edition_retirements": [{{
                        "at_ms": 8000,
                        "edition": 0,
                        "mode": "{mode}",
                        "grace_period_ms": 4000
                    }}]
                }}"#
            ))
            .expect("valid grace-boundary manifest")
        };

        let collected =
            run_single_seed(&build("collect_unreferenced"), &profile, 6251).expect("collect run");
        let unpinned = run_single_seed(&build("unpin_only"), &profile, 6251).expect("unpin run");

        let hc_collect = collected.hosting_cost.as_ref().expect("hosting_cost");
        let hc_unpin = unpinned.hosting_cost.as_ref().expect("hosting_cost");

        // Exact nonzero grace boundary:
        // - [3s, 4s): edition 0 only -> U_corpus = 32_768 B (1s)
        // - [4s, 8s): editions 0 & 1 retained -> U_corpus = 36_864 B (4s)
        // - [8s, 12s): edition 0 retired, STILL inside 4s grace period -> U_corpus = 36_864 B (4s)
        // - [12s, 23s]: grace period elapsed at exact 12_000 ms -> U_corpus = 32_768 B (11s)
        let ns_per_s = 1_000_000_000u128;
        let expected_u_corpus_byte_ns =
            32_768u128 * ns_per_s + 36_864u128 * (8 * ns_per_s) + 32_768u128 * (11 * ns_per_s);
        assert_eq!(
            hc_collect.window_u_corpus_byte_ns,
            expected_u_corpus_byte_ns
        );
        assert_eq!(hc_unpin.window_u_corpus_byte_ns, expected_u_corpus_byte_ns);

        // Verify sample right at retirement (8s) STILL holds 36_864 B and sample at
        // exact grace expiry (12s) drops to 32_768 B.
        let samples = &collected.stage2.storage_timeline.samples;
        let u_at_retire = samples
            .iter()
            .rev()
            .find(|s| s.at_ns <= 8_000_000_000)
            .expect("sample at 8s")
            .u_corpus_bytes;
        assert_eq!(
            u_at_retire, 36_864,
            "retired-only bytes must remain in U_corpus during nonzero grace period"
        );
        let u_before_grace_end = samples
            .iter()
            .rev()
            .find(|s| s.at_ns < 12_000_000_000)
            .expect("sample before 12s")
            .u_corpus_bytes;
        assert_eq!(u_before_grace_end, 36_864);
        let u_at_grace_end = samples
            .iter()
            .find(|s| s.at_ns == 12_000_000_000)
            .expect("exact sample at grace expiry 12s")
            .u_corpus_bytes;
        assert_eq!(
            u_at_grace_end, 32_768,
            "retired-only bytes must drop from U_corpus at exact t_retire + grace_period"
        );

        // Compare unpin_only vs collect_unreferenced.
        let ret_collect = &collected.stage2.edition_retirements[0];
        let ret_unpin = &unpinned.stage2.edition_retirements[0];
        assert_eq!(ret_collect.u_corpus_drop_at_ns, Some(12_000_000_000));
        assert_eq!(ret_unpin.u_corpus_drop_at_ns, Some(12_000_000_000));
        assert!(ret_collect.total_objects_deleted > 0);
        assert!(ret_collect.total_bytes_reclaimed > 0);
        assert_eq!(ret_collect.total_remaining_orphaned_bytes, 0);
        assert_eq!(ret_unpin.total_objects_deleted, 0);
        assert_eq!(ret_unpin.total_bytes_reclaimed, 0);
        assert!(ret_unpin.total_remaining_orphaned_bytes > 0);
        assert!(hc_unpin.window_durable_byte_ns > hc_collect.window_durable_byte_ns);
        assert!(hc_unpin.storage_gb_per_useful_gb() > hc_collect.storage_gb_per_useful_gb());
    }

    #[test]
    fn departure_repair_deadline_is_inclusive_of_same_nanosecond_flush_and_wire_activity() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid ideal direct profile");

        // Three honest hosts: hosts 0 and 1 start with the 2-object DAG (root +
        // single leaf); host 2 starts empty. Host 0 departs at t_depart = 2s,
        // dropping both objects to 1 durable copy (below k_target = 2). Host 2
        // performs a remote read at t = 3s that fetches both objects over the
        // deterministic 1 ms RTT ideal link and flushes them durably at an
        // exact nanosecond timestamp `t_flush_ns`.
        let t_depart_ns: u64 = 2_000_000_000;
        let build_manifest = |warmup_ns: u64, repair_horizon_ns: u64| {
            ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "deadline-inclusive-boundary",
                    "windows": {{
                        "warmup_ns": {warmup_ns},
                        "measurement_ns": 10000000000
                    }},
                    "hosts": {{
                        "count": 3,
                        "storage_budget_bytes": 10485760,
                        "reader_initial_cache": "empty",
                        "cache_policy": "opportunistic_durable"
                    }},
                    "dag": {{
                        "depth": 1,
                        "fan_out": 1,
                        "leaf_count": 1,
                        "leaf_bytes": 1024,
                        "publish_mode": "public",
                        "pin_published_roots": true,
                        "publisher_hosts": [0, 1]
                    }},
                    "departures": [
                        {{
                            "at_ns": {t_depart_ns},
                            "repair_horizon_ns": {repair_horizon_ns},
                            "hosts": [0],
                            "k_target": 2
                        }}
                    ],
                    "workload": {{
                        "requests": [
                            {{ "at_ms": 3000, "reader_host": 2, "leaf_index": 0 }}
                        ]
                    }}
                }}"#
            ))
            .expect("valid deadline-boundary manifest")
        };

        // Wide horizon establishes the exact nanosecond `t_flush_ns` at which
        // host 2 completes the remote fetch and flushes its second durable
        // replica to disk.
        let wide = run_single_seed(
            &build_manifest(1_000_000_000, 5_000_000_000),
            &profile,
            6300,
        )
        .expect("wide horizon run");
        let wide_dep = &wide.stage2.departures[0];
        let t_flush_ns = wide_dep
            .t_restored_ns
            .expect("wide horizon must recover when host 2 caches both objects");
        assert!(
            t_flush_ns > 3_000_000_000 && t_flush_ns < 4_000_000_000,
            "expected remote fetch + durable flush strictly after 3s read start, got {t_flush_ns}"
        );
        let exact_horizon_ns = t_flush_ns - t_depart_ns;

        // Case 1: Durable replica flush & response delivery occur at EXACT
        // deadline_ns (`t_depart + repair_horizon == t_flush_ns`). All events
        // at deadline_ns must drain before finalization so recovery succeeds
        // at W_repair and same-deadline wire bytes belong to the repair window.
        let exact = run_single_seed(
            &build_manifest(1_000_000_000, exact_horizon_ns),
            &profile,
            6300,
        )
        .expect("exact deadline run");
        let exact_dur = exact.durability.as_ref().expect("durability active");
        let exact_dep = &exact.stage2.departures[0];
        let exact_hc = exact.hosting_cost.as_ref().expect("hosting_cost active");

        assert_eq!(exact_dep.deadline_ns, t_flush_ns);
        assert!(
            exact_dur.recovery_completed,
            "durable flush completing at exact deadline_ns must satisfy recovery"
        );
        assert_eq!(exact_dur.recovery_time_ns, Some(exact_horizon_ns));
        assert_eq!(exact_dur.time_below_k2_ns, Some(exact_horizon_ns));
        assert_eq!(exact_dep.t_restored_ns, Some(t_flush_ns));
        assert_eq!(exact_dep.t_safe_k2_ns, Some(t_flush_ns));
        assert_eq!(exact_dur.unrestored_objects_at_deadline, 0);
        assert_eq!(exact_dur.lost_bytes, 0);
        assert!(exact_hc.window_total_wire_bytes > 0);
        assert_eq!(
            exact_hc.repair_window_total_wire_bytes, exact_hc.window_total_wire_bytes,
            "same-deadline response wire bytes must be attributed to repair_window_traffic"
        );
        assert_eq!(
            exact_hc.steady_state_total_wire_bytes, 0,
            "no same-deadline wire bytes may leak into steady_state_traffic"
        );
        assert_eq!(
            exact_hc.repair_window_ingress_bytes,
            exact_hc.window_ingress_bytes
        );
        assert_eq!(exact_hc.steady_state_ingress_bytes, 0);

        // Case 2: Repair horizon ends 1 ns BEFORE the final response & durable
        // flush (`deadline_ns == t_flush_ns - 1`). Events at `deadline_ns + 1`
        // must NOT be included: recovery remains incomplete (`None`) and the
        // late response wire bytes are attributed to steady state.
        let just_before = run_single_seed(
            &build_manifest(1_000_000_000, exact_horizon_ns - 1),
            &profile,
            6300,
        )
        .expect("deadline minus 1ns run");
        let before_dur = just_before.durability.as_ref().expect("durability active");
        let before_dep = &just_before.stage2.departures[0];
        let before_hc = just_before
            .hosting_cost
            .as_ref()
            .expect("hosting_cost active");

        assert_eq!(before_dep.deadline_ns, t_flush_ns - 1);
        assert!(
            !before_dur.recovery_completed,
            "durable flush at deadline_ns + 1 must NOT satisfy recovery"
        );
        assert_eq!(before_dur.recovery_time_ns, None);
        assert_eq!(before_dur.time_below_k2_ns, None);
        assert_eq!(before_dep.t_restored_ns, None);
        assert!(before_dur.unrestored_objects_at_deadline > 0);
        assert!(
            before_hc.steady_state_total_wire_bytes > 0 && before_hc.steady_state_ingress_bytes > 0,
            "response wire bytes arriving at deadline_ns + 1 must be attributed to steady_state_traffic"
        );
        assert!(before_hc.repair_window_total_wire_bytes < before_hc.window_total_wire_bytes);
        assert_eq!(
            before_hc.repair_window_total_wire_bytes + before_hc.steady_state_total_wire_bytes,
            before_hc.window_total_wire_bytes
        );
        assert_eq!(
            before_hc.repair_window_egress_bytes + before_hc.steady_state_egress_bytes,
            before_hc.window_egress_bytes
        );
        assert_eq!(
            before_hc.repair_window_ingress_bytes + before_hc.steady_state_ingress_bytes,
            before_hc.window_ingress_bytes
        );
        assert_eq!(
            before_hc.repair_window_control_bytes + before_hc.steady_state_control_bytes,
            before_hc.window_control_bytes
        );
        assert_eq!(
            before_hc.repair_window_payload_bytes + before_hc.steady_state_payload_bytes,
            before_hc.window_payload_bytes
        );

        // Case 3: Stepping to repair deadlines without scheduled callbacks
        // never injects events or perturbs tie-breaking / trace fingerprints.
        assert_eq!(exact.trace_fingerprint, wide.trace_fingerprint);
        assert_eq!(just_before.trace_fingerprint, wide.trace_fingerprint);
        assert_eq!(exact.trace_events, wide.trace_events);
        assert_eq!(just_before.trace_events, wide.trace_events);

        // Case 4: Edge boundary `deadline_ns == t_warm_ns` (departure starts
        // before warmup and its inclusive deadline lands at exact `t_warm_ns`).
        // `snapshot_at_warm` runs strictly before events at `t_warm_ns`, then
        // `run_until(t_warm_ns)` drains events at `t_warm_ns` before finalizing
        // the wave, so the same-nanosecond flush recovers and same-nanosecond
        // wire bytes are conserved inside `[t_warm, t_end]` repair traffic.
        let at_warm = run_single_seed(
            &build_manifest(t_flush_ns, exact_horizon_ns),
            &profile,
            6300,
        )
        .expect("deadline == t_warm run");
        let warm_dur = at_warm.durability.as_ref().expect("durability active");
        let warm_hc = at_warm.hosting_cost.as_ref().expect("hosting_cost active");

        assert!(warm_dur.recovery_completed);
        assert_eq!(warm_dur.recovery_time_ns, Some(exact_horizon_ns));
        assert!(
            warm_hc.window_total_wire_bytes > 0
                && warm_hc.window_total_wire_bytes < exact_hc.window_total_wire_bytes,
            "only events at exact t_warm_ns (not pre-warm traffic) belong to [t_warm, t_end]"
        );
        assert_eq!(
            warm_hc.repair_window_total_wire_bytes, warm_hc.window_total_wire_bytes,
            "events at exact deadline_ns == t_warm_ns must be attributed to repair_window_traffic"
        );
        assert_eq!(warm_hc.steady_state_total_wire_bytes, 0);

        // Case 5: Pre-warm repair horizon (`deadline_ns < t_warm_ns`) drains
        // all events at exact `deadline_ns` before advancing to `t_warm_ns`,
        // completing recovery while keeping pre-warm wire traffic out of the
        // `[t_warm, t_end]` measurement window.
        let pre_warm = run_single_seed(
            &build_manifest(t_flush_ns + 1_000_000, exact_horizon_ns),
            &profile,
            6300,
        )
        .expect("pre-warm deadline run");
        let pre_warm_dur = pre_warm.durability.as_ref().expect("durability active");
        let pre_warm_hc = pre_warm.hosting_cost.as_ref().expect("hosting_cost active");

        assert!(pre_warm_dur.recovery_completed);
        assert_eq!(pre_warm_dur.recovery_time_ns, Some(exact_horizon_ns));
        assert!(
            pre_warm.stage2.departures[0]
                .repair_window_wire
                .total_wire_bytes()
                > 0
        );
        assert_eq!(pre_warm_hc.window_total_wire_bytes, 0);
        assert_eq!(pre_warm_hc.repair_window_total_wire_bytes, 0);
        assert_eq!(pre_warm_hc.steady_state_total_wire_bytes, 0);
    }

    #[test]
    fn edit_cost_runner_multi_level_dag_mixed_unconverged_uncommitted_and_noop_rejection() {
        let fast_profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "institutional_fiber" }
            }"#,
        )
        .expect("fast profile");

        // 1. Multi-level generic DAG (depth 3, fan-out 2 -> 8 leaves):
        //    - edit 0 (single leaf in_place): changes leaf + 2 branches + root = 4 objects
        //    - edit 1 (single leaf prepend_insert): changes 4 objects
        //    - edit 2 (subtree_prefix [0, 0] -> 2 sibling leaves): changes 2 leaves + 2 branches + root = 5 objects
        //    Nearest-rank across 3 edits: p50 = 4, p95 = 5 (NOT summed to 13!).
        let multi_level = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "edit-cost-multi-level-dag",
                "windows": { "warmup_ms": 3000, "measurement_ms": 25000 },
                "hosts": { "count": 4, "storage_budget_bytes": 10485760 },
                "dag": {
                    "depth": 3,
                    "fan_out": 2,
                    "leaf_bytes": 2048,
                    "publish_mode": "public",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                },
                "replication": {
                    "k_target": 3,
                    "reconcile_interval_ms": 800,
                    "initial_jitter_max_ms": 100,
                    "wake_jitter_max_ms": 50,
                    "warmup_convergence_ms": 3000
                },
                "edits": [
                    {
                        "at_ms": 4000,
                        "convergence_deadline_ms": 5000,
                        "editor_host": 0,
                        "leaf_index": 0,
                        "mutation": "in_place"
                    },
                    {
                        "at_ms": 10000,
                        "convergence_deadline_ms": 5000,
                        "editor_host": 0,
                        "leaf_index": 5,
                        "mutation": "prepend_insert",
                        "insert_bytes": 64
                    },
                    {
                        "at_ms": 16000,
                        "convergence_deadline_ms": 5000,
                        "editor_host": 0,
                        "subtree_prefix": [0, 0],
                        "mutation": "in_place"
                    }
                ]
            }"#,
        )
        .expect("multi-level edit manifest");

        let res = run_single_seed(&multi_level, &fast_profile, 7100).expect("multi-level run");
        assert!(res.safety.all_passed());
        assert!(!res.opening_speed_scheduled);
        let ec = res.edit_cost.as_ref().expect("edit_cost active");
        assert!(ec.edit_converged);
        assert_eq!(ec.scheduled_edit_count, 3);
        assert_eq!(ec.committed_edit_count, 3);
        assert_eq!(ec.converged_edit_count, 3);
        assert_eq!(ec.shards_changed_per_edit_p50, Some(4));
        assert_eq!(ec.shards_changed_per_edit_p95, Some(5));
        assert!(ec.bytes_sent_per_edit_p50.is_some_and(|b| b > 0));
        assert!(ec.bytes_sent_per_edit_p95 >= ec.bytes_sent_per_edit_p50);
        assert!(ec.edit_propagation_time_p50_ns.is_some_and(|t| t > 0));
        assert!(ec.edit_propagation_time_p95_ns >= ec.edit_propagation_time_p50_ns);
        // Verify exact honest-host tx bytes include both control & payload tx.
        for rec in &ec.per_edit {
            assert!(rec.committed && rec.converged);
            assert_eq!(
                rec.bytes_sent_per_edit,
                Some(rec.observed_control_tx_bytes + rec.observed_payload_tx_bytes)
            );
            assert!(rec.observed_payload_tx_bytes > 0);
        }

        // 2. Mixed successful/failed edit seed: Edit 0 converges within generous
        //    deadline; Edit 1 commits locally on host 0 without announcing and
        //    with a 50ms deadline (shorter than reconcile_interval=2000ms),
        //    failing to converge while Edit 0 succeeded.
        let mixed_manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "edit-cost-mixed-converged-unconverged",
                "windows": { "warmup_ms": 2000, "measurement_ms": 12000 },
                "hosts": { "count": 3, "storage_budget_bytes": 10485760 },
                "dag": {
                    "depth": 2,
                    "fan_out": 2,
                    "leaf_bytes": 2048,
                    "publish_mode": "public",
                    "publisher_hosts": [0]
                },
                "replication": {
                    "k_target": 2,
                    "reconcile_interval_ms": 2000,
                    "initial_jitter_max_ms": 100,
                    "wake_jitter_max_ms": 50,
                    "warmup_convergence_ms": 2000
                },
                "edits": [
                    {
                        "at_ms": 3000,
                        "convergence_deadline_ms": 4000,
                        "editor_host": 0,
                        "leaf_index": 0,
                        "mutation": "in_place",
                        "announce": true
                    },
                    {
                        "at_ms": 8000,
                        "convergence_deadline_ms": 1,
                        "editor_host": 0,
                        "leaf_index": 1,
                        "mutation": "in_place",
                        "announce": false
                    }
                ]
            }"#,
        )
        .expect("mixed edit manifest");

        let mixed_res = run_single_seed(&mixed_manifest, &fast_profile, 7101).expect("mixed run");
        let mixed_ec = mixed_res.edit_cost.as_ref().expect("edit_cost active");
        assert!(!mixed_ec.edit_converged);
        assert_eq!(mixed_ec.committed_edit_count, 2);
        assert_eq!(mixed_ec.converged_edit_count, 1);
        assert_eq!(mixed_ec.shards_changed_per_edit_p50, Some(3));
        assert_eq!(mixed_ec.shards_changed_per_edit_p95, Some(3));
        assert_eq!(mixed_ec.bytes_sent_per_edit_p50, None);
        assert_eq!(mixed_ec.bytes_sent_per_edit_p95, None);
        assert_eq!(mixed_ec.edit_propagation_time_p50_ns, None);
        assert_eq!(mixed_ec.edit_propagation_time_p95_ns, None);
        assert!(mixed_ec.per_edit[0].converged);
        assert!(mixed_ec.per_edit[0].propagation_duration_ns.is_some());
        assert!(mixed_ec.per_edit[1].committed && !mixed_ec.per_edit[1].converged);
        assert_eq!(mixed_ec.per_edit[1].objects_changed, Some(3));
        assert_eq!(mixed_ec.per_edit[1].propagation_duration_ns, None);

        // 3. Uncommitted edit (remote-fetching edit cancelled at t_end):
        //    must NOT be rejected as a no-op; must set edit_converged=false and
        //    null out all Edit Cost percentiles without inventing zeros.
        let slow_profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "slow-direct",
                "transport_mode": "direct",
                "default_link": {
                    "preset": "home_broadband",
                    "base_rtt_ms": 1500
                }
            }"#,
        )
        .expect("slow profile");
        let uncommitted_manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "edit-cost-uncommitted-at-tend",
                "windows": { "warmup_ms": 200, "measurement_ms": 1000, "read_timeout_ms": 1000 },
                "hosts": {
                    "count": 3,
                    "storage_budget_bytes": 1048576,
                    "reader_initial_cache": "empty",
                    "request_timeout_ms": 4000
                },
                "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
                "replication": { "enabled": false, "k_target": 2 },
                "edits": [{
                    "at_ms": 400,
                    "convergence_deadline_ms": 500,
                    "editor_host": 1,
                    "leaf_index": 0,
                    "allow_remote_fetch": true,
                    "announce": false
                }]
            }"#,
        )
        .expect("uncommitted edit manifest");
        let uncomm_res = run_single_seed(&uncommitted_manifest, &slow_profile, 7102)
            .expect("uncommitted edit must succeed as convergence failure, not no-op error");
        let uncomm_ec = uncomm_res.edit_cost.as_ref().expect("edit_cost active");
        assert!(!uncomm_ec.edit_converged);
        assert_eq!(uncomm_ec.committed_edit_count, 0);
        assert_eq!(uncomm_ec.shards_changed_per_edit_p50, None);
        assert_eq!(uncomm_ec.bytes_sent_per_edit_p50, None);
        assert_eq!(uncomm_ec.edit_propagation_time_p50_ns, None);
        assert!(!uncomm_ec.per_edit[0].committed);
        assert_eq!(uncomm_ec.per_edit[0].objects_changed, None);

        // 4. Runner-boundary no-op rejection (both direct validator check and
        //    live run_single_seed_inner forcing identical leaf bytes).
        let same_cid = Cid::from_draft_sha256(b"same-root");
        let other_cid = Cid::from_draft_sha256(b"other-root");
        assert!(
            validate_committed_edit_not_noop(
                0,
                &same_cid,
                &same_cid,
                std::slice::from_ref(&other_cid)
            )
            .is_err()
        );
        assert!(validate_committed_edit_not_noop(0, &same_cid, &other_cid, &[]).is_err());
        assert!(
            validate_committed_edit_not_noop(
                0,
                &same_cid,
                &other_cid,
                std::slice::from_ref(&other_cid),
            )
            .is_ok()
        );

        let noop_err = run_single_seed_inner(&mixed_manifest, &fast_profile, 7101, None, true)
            .expect_err("runner must reject committed no-op (R2 == R1) as invalid benchmark");
        assert!(
            noop_err.to_string().contains("no-op") && noop_err.to_string().contains("R2 == R1"),
            "unexpected no-op error: {noop_err}"
        );
    }

    #[test]
    fn shared_dag_leaf_and_subtree_sharing_edits_and_retirement_across_public_keyed_and_envelope() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid ideal profile");

        for mode in ["public", "keyed", "keyed_envelope"] {
            // Regression shared-DAG fixture (depth=3, fan_out=2, 8 logical leaves):
            // - Interior subtree [1, 0] (leaves 4, 5) shares [0, 1] (leaves 2, 3)
            //   across distinct parent branches [0] and [1].
            // - Leaf 6 ([1, 1, 0]) shares leaf 0 ([0, 0, 0]) across distinct
            //   parent branches [0, 0] and [1, 1].
            // Distinct physical objects in R0:
            //   1 root + 2 level-1 + 3 level-2 + 5 leaves = 11 (vs. 15 unshared).
            let manifest = ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "shared-dag-regression-{mode}",
                    "windows": {{ "warmup_ms": 3000, "measurement_ms": 27000, "read_timeout_ms": 1000 }},
                    "hosts": {{
                        "count": 3,
                        "storage_budget_bytes": 10485760,
                        "reader_initial_cache": "empty",
                        "cache_policy": "disabled"
                    }},
                    "dag": {{
                        "depth": 3,
                        "fan_out": 2,
                        "leaf_count": 8,
                        "leaf_bytes": 4096,
                        "publish_mode": "{mode}",
                        "pin_published_roots": true,
                        "publisher_hosts": [0],
                        "sharing": {{
                            "shared_subtrees": [
                                {{ "source": [0, 1], "targets": [[1, 0]] }}
                            ],
                            "shared_leaves": [
                                {{ "source": 0, "targets": [6] }}
                            ],
                            "max_fan_in": 4
                        }}
                    }},
                    "replication": {{
                        "k_target": 3,
                        "reconcile_interval_ms": 800,
                        "initial_jitter_max_ms": 200,
                        "wake_jitter_max_ms": 100,
                        "volunteer_all_tracked_roots": true,
                        "warmup_convergence_ms": 3000
                    }},
                    "edits": [
                        {{
                            "at_ms": 8000,
                            "convergence_deadline_ms": 4000,
                            "editor_host": 0,
                            "leaf_index": 0,
                            "mutation": "in_place",
                            "pin_new_root": true
                        }},
                        {{
                            "at_ms": 14000,
                            "convergence_deadline_ms": 4000,
                            "editor_host": 0,
                            "subtree_prefix": [0, 1],
                            "mutation": "prepend_insert",
                            "insert_bytes": 64,
                            "pin_new_root": true
                        }}
                    ],
                    "edition_retirements": [
                        {{
                            "at_ms": 20000,
                            "edition": 0,
                            "mode": "collect_unreferenced",
                            "grace_period_ms": 0
                        }},
                        {{
                            "at_ms": 22000,
                            "edition": 1,
                            "mode": "collect_unreferenced",
                            "grace_period_ms": 0
                        }}
                    ],
                    "workload": {{
                        "requests": [
                            {{ "at_ms": 3500, "reader_host": 2, "leaf_index": 0 }},
                            {{ "at_ms": 4000, "reader_host": 2, "leaf_index": 6 }},
                            {{ "at_ms": 4500, "reader_host": 2, "leaf_index": 2 }},
                            {{ "at_ms": 5000, "reader_host": 2, "leaf_index": 4 }},
                            {{ "at_ms": 24000, "reader_host": 2, "leaf_index": 0 }},
                            {{ "at_ms": 24500, "reader_host": 2, "leaf_index": 6 }},
                            {{ "at_ms": 25000, "reader_host": 2, "leaf_index": 2 }},
                            {{ "at_ms": 25500, "reader_host": 2, "leaf_index": 4 }},
                            {{ "at_ms": 26000, "reader_host": 2, "leaf_index": 5 }}
                        ]
                    }}
                }}"#
            ))
            .expect("valid shared regression manifest");

            let res = run_single_seed(&manifest, &profile, 8201).expect("shared DAG run");
            assert!(res.safety.all_passed(), "safety failed in {mode} mode");

            // Every pre-edit and post-retirement read across both shared and
            // edited branches succeeds with verified CIDs and plaintext!
            assert_eq!(res.opening_speed.eligible_read_attempts, 9);
            assert_eq!(
                res.opening_speed.verified_complete_reads, 9,
                "all reads across shared and edited branches must verify in {mode} mode"
            );

            // Edition 0 structural proof: shared leaf AND shared interior subtree by exact CID.
            assert_eq!(res.stage2.editions.len(), 3);
            let ed0 = &res.stage2.editions[0];
            assert_eq!(ed0.logical_leaf_occurrences, 8);
            assert_eq!(ed0.logical_bytes, 8 * 4096);
            assert_eq!(
                ed0.unique_physical_objects, 11,
                "shared DAG must deduplicate 15 tree slots into 11 physical objects ({mode})"
            );
            assert_eq!(ed0.unique_leaf_cids, 5);

            // Leaf 0 ([0,0,0]) and leaf 6 ([1,1,0]) share exact leaf CID under distinct parents.
            let l0_cid = ed0.occurrence_paths[0][3].clone();
            assert_eq!(ed0.occurrence_paths[6][3], l0_cid);
            assert_ne!(ed0.occurrence_paths[0][2], ed0.occurrence_paths[6][2]);
            assert!(ed0.shared_leaf_cids.contains(&l0_cid));

            // Subtree [0,1] (leaves 2,3) and [1,0] (leaves 4,5) share exact interior
            // subtree CID AND descendant leaf CIDs under distinct parent branches [0] != [1].
            let shared_sub_cid = ed0.occurrence_paths[2][2].clone();
            let l2_cid = ed0.occurrence_paths[2][3].clone();
            let l3_cid = ed0.occurrence_paths[3][3].clone();
            assert_eq!(ed0.occurrence_paths[4][2], shared_sub_cid);
            assert_eq!(ed0.occurrence_paths[5][2], shared_sub_cid);
            assert_eq!(ed0.occurrence_paths[4][3], l2_cid);
            assert_eq!(ed0.occurrence_paths[5][3], l3_cid);
            assert_ne!(ed0.occurrence_paths[2][1], ed0.occurrence_paths[4][1]);
            assert!(ed0.shared_interior_cids.contains(&shared_sub_cid));

            // Edit 1 (leaf 0 in_place): rewrites ONLY affected path (L0', B00', B0', R1 = 4 objects)
            // and preserves leaf 6's citation to original L0 & untouched B1 -> B11 -> L0.
            let edit0 = &res.stage2.edits[0];
            assert!(edit0.converged);
            assert_eq!(edit0.objects_changed, 4);
            let ed1 = &res.stage2.editions[1];
            assert_ne!(ed1.occurrence_paths[0][3], l0_cid);
            assert_eq!(ed1.occurrence_paths[6][3], l0_cid);
            assert_eq!(ed1.occurrence_paths[6][1], ed0.occurrence_paths[6][1]);
            assert_eq!(ed1.occurrence_paths[6][2], ed0.occurrence_paths[6][2]);

            // Edit 2 (subtree [0,1] prepend_insert(64)): rewrites ONLY 5 objects
            // (L2', L3', B01', B0'', R2) while [1,0] (leaves 4,5) retains original
            // shared_sub_cid -> {l2_cid, l3_cid}!
            let edit1 = &res.stage2.edits[1];
            assert!(edit1.converged);
            assert_eq!(edit1.objects_changed, 5);
            let ed2 = &res.stage2.editions[2];
            assert_ne!(ed2.occurrence_paths[2][2], shared_sub_cid);
            assert_ne!(ed2.occurrence_paths[2][3], l2_cid);
            assert_ne!(ed2.occurrence_paths[3][3], l3_cid);
            assert_eq!(ed2.occurrence_paths[4][2], shared_sub_cid);
            assert_eq!(ed2.occurrence_paths[4][3], l2_cid);
            assert_eq!(ed2.occurrence_paths[5][3], l3_cid);
            assert_eq!(ed2.occurrence_paths[6][3], l0_cid);

            // Retiring Edition 0 (CollectUnreferenced) across 3 hosts:
            // Only unreferenced ancestors of R0 (R0, B0, B00, plus E0 in envelope mode)
            // are reclaimed — NEVER L0, NEVER shared_sub_cid, NEVER L2/L3!
            let ret0 = &res.stage2.edition_retirements[0];
            assert_eq!(ret0.hosts_retired, 3);
            let expected_deleted_per_host = if mode == "keyed_envelope" { 4u64 } else { 3u64 };
            assert_eq!(
                ret0.total_objects_deleted,
                3 * expected_deleted_per_host,
                "retiring edition 0 must reclaim only unreferenced ancestors, preserving still-referenced L0 and shared subtree ({mode})"
            );
            assert_eq!(ret0.total_remaining_orphaned_bytes, 0);

            // U_corpus checks: initial logical corpus (32768) + net altered logical bytes
            // (+4096 for edit 1, +2*4160=8320 for edit 2 -> peak 45184), dropping to
            // edition 2's logical corpus (6*4096 + 2*4160 = 32896) after retiring editions 0 & 1,
            // identical across public, keyed, and keyed_envelope (no replica or wrapper inflation!).
            let hc = res.hosting_cost.as_ref().expect("hosting_cost active");
            assert_eq!(hc.u_corpus_at_warm_bytes, 32_768);
            assert_eq!(hc.u_corpus_at_end_bytes, 32_896);
            let peak_u = res
                .stage2
                .storage_timeline
                .samples
                .iter()
                .map(|s| s.u_corpus_bytes)
                .max()
                .unwrap();
            assert_eq!(peak_u, 45_184);

            // Verify repeat-seed determinism on every mode.
            let res_dup = run_single_seed(&manifest, &profile, 8201).expect("repeat run");
            assert_eq!(res, res_dup);
        }
    }

    #[test]
    fn shared_dag_parent_loss_breaks_only_affected_path_and_separates_surviving_logical_and_physical_bytes()
     {
        use crate::config::{DagSharingSpec, DagSpec, SharedLeafRule, SharedSubtreeRule};
        use crate::scorecard::RecoveryScope;
        use crate::stage2::evaluate_occurrence_survival;

        // Part A: Publish a real KEYED shared DAG (depth=3, fan_out=2, 8 leaves of 4096 B)
        // sharing BOTH interior subtree [0,1]->[1,0] AND leaf 0->6.
        // Host 0 holds all 11 objects; Hosts 1 & 2 hold all objects EXCEPT leaf parent B_{0,0}.
        // When Host 0 departs, L_0 STILL survives on Hosts 1 & 2 and remains reachable via
        // R0 -> B_1 -> B_{1,1} -> L_0, yet ONLY the broken logical path loses credit!
        {
            let mut sim = Simulator::new(SimConfig::new(8202));
            let mut stores = BTreeMap::new();
            let mut transports = BTreeMap::new();
            let mut host_ctxs = Vec::new();
            for idx in 0..3u64 {
                let ctx = sim
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(10 * 1024 * 1024))
                    .expect("add host");
                stores.insert(ctx.host_id(), ctx.store().clone());
                transports.insert(ctx.host_id(), ctx.transport().clone());
                host_ctxs.push(ctx);
            }

            let pub_host = Host::new(
                CoreHostConfig::new(host_ctxs[0].peer_id().clone()),
                HostCapabilities::new(
                    host_ctxs[0].clock_arc(),
                    host_ctxs[0].rng_source_arc(),
                    host_ctxs[0].tasks().child_group(),
                    host_ctxs[0].transport_arc(),
                    host_ctxs[0].store_arc(),
                ),
            );
            let dag_spec = DagSpec {
                depth: 3,
                fan_out: 2,
                leaf_count: 8,
                min_leaf_bytes: 4096,
                max_leaf_bytes: 4096,
                publish_mode: FixturePublishMode::Keyed,
                leaf_compression: collective_object::CompressionCodec::NONE,
                pin_published_roots: true,
                publisher_hosts: vec![0],
                initial_replica_hosts: vec![],
                sharing: Some(DagSharingSpec {
                    shared_leaves: vec![SharedLeafRule {
                        source: 0,
                        targets: vec![6],
                    }],
                    shared_subtrees: vec![SharedSubtreeRule {
                        source: vec![0, 1],
                        targets: vec![vec![1, 0]],
                    }],
                    leaf_share_bps: 0,
                    subtree_share_bps: 0,
                    subtree_depth: None,
                    max_fan_in: 4,
                }),
            };

            let mut size_rng = sim.scenario_rng().derive_chacha("dag-workload-gen");
            let published = sim
                .block_on(async move {
                    publish_synthetic_dag(&pub_host, &dag_spec, &mut size_rng, None).await
                })
                .unwrap()
                .expect("publish keyed shared DAG");

            let store0 = stores[&HostId::new(0)].clone();
            assert_eq!(published.member_cids.len(), 11);
            assert_eq!(store0.durable_object_cids().len(), 11);

            let mut branch_cache = BTreeMap::new();
            let mut leaf_entries = Vec::with_capacity(8);
            for pos in 0..8 {
                let (resolved_ref, path_cids) = resolve_dag_leaf_path(
                    &store0,
                    None,
                    &published.root_ref,
                    &published.leaf_paths[pos],
                    None,
                    &mut branch_cache,
                )
                .expect("resolve path");
                assert_eq!(resolved_ref, published.leaf_refs[pos]);
                leaf_entries.push(LogicalLeafEntry {
                    cid: resolved_ref.cid().clone(),
                    leaf_position: pos,
                    revision: 0,
                    logical_bytes: published.leaf_payloads[pos].len() as u64,
                    path_cids,
                });
            }

            // Parent B_{0,0} is leaf 0's level-2 ancestor; L_0 is shared with leaf 6 under B_{1,1}.
            let b00_cid = leaf_entries[0].path_cids[2].clone();
            let b11_cid = leaf_entries[6].path_cids[2].clone();
            let l0_cid = leaf_entries[0].cid.clone();
            assert_ne!(b00_cid, b11_cid);
            assert_eq!(leaf_entries[6].cid, l0_cid);

            // Seed surviving Hosts 1 & 2 with all objects EXCEPT B_{0,0}.
            let surviving_objects: Vec<(Cid, Arc<[u8]>)> = store0
                .durable_object_cids()
                .into_iter()
                .filter(|c| c != &b00_cid)
                .map(|c| (c.clone(), store0.get_durable_object(&c).unwrap()))
                .collect();
            assert_eq!(surviving_objects.len(), 10);
            let expected_physical_host_obj_bytes: u64 = surviving_objects
                .iter()
                .map(|(_, raw)| raw.len() as u64)
                .sum();
            for idx in [1u64, 2u64] {
                let s = stores[&HostId::new(idx)].clone();
                let objs = surviving_objects.clone();
                sim.block_on(async move { seed_store_objects(&s, &objs, &[]).await })
                    .unwrap()
                    .unwrap();
            }

            let edition0 = ActiveEdition {
                edition_index: 0,
                root_ref: published.root_ref.clone(),
                envelope_cid: None,
                leaf_entries,
                leaf_paths: published.leaf_paths,
                leaf_payloads: published.leaf_payloads,
                member_cids: published.member_cids,
                retired: false,
                in_u_corpus: true,
            };

            let obs = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);
            obs.register_initial_edition(edition0, 0);
            obs.snapshot_at_warm(1_000);

            // Permanently depart Host 0 (the sole holder of parent B_{0,0}).
            sim.depart_host(HostId::new(0)).unwrap();
            obs.begin_departure_wave(0, 2_000, 4_000, 2, &[HostId::new(0)], true)
                .expect("departure begins");
            obs.finalize_departure_wave(0, 6_000).unwrap();
            let tel = obs
                .finish(1_000, 6_000, BTreeMap::new(), BTreeMap::new())
                .unwrap();

            // 1. Surviving bytes & exact occurrence verdicts:
            //    L_0 survives on Hosts 1 & 2 via B_{1,1}, yet occurrence (0, 0) loses credit!
            assert!(stores[&HostId::new(1)].contains_durable_object(&l0_cid));
            assert!(!stores[&HostId::new(1)].contains_durable_object(&b00_cid));
            let dep = &tel.departures[0];
            assert_eq!(dep.pre_depart_occurrences, 8);
            assert_eq!(dep.verifiable_surviving_occurrences, 6);
            assert_eq!(dep.lost_occurrences, 2);
            assert_eq!(dep.lost_occurrence_keys, vec![(0, 0), (0, 1)]);
            let dur = SeedDurability::from_departures(&tel.departures).expect("durability");
            assert_eq!(dur.pre_depart_bytes, 32_768);
            assert_eq!(dur.verifiable_surviving_bytes, 24_576);
            assert_eq!(dur.lost_bytes, 8_192);
            assert_eq!(dur.data_loss_fraction(), 0.25);
            assert_eq!(dur.recovery_scope, RecoveryScope::PartialAfterLoss);
            assert_eq!(dur.recoverable_objects, 9);
            assert_eq!(dur.permanently_lost_objects, 2); // B_{0,0} + orphaned L_1

            // 2. Logical corpus (U_corpus): 8 logical leaf occurrences = 32_768 B
            //    (independent of replicas and physical deduplication).
            let hc = SeedHostingCost::from_stage2(&tel).expect("hosting cost");
            assert_eq!(hc.u_corpus_at_warm_bytes, 32_768);
            assert_eq!(hc.u_corpus_at_end_bytes, 32_768);

            // 3. Physical per-host byte counts (strictly deduplicated by physical CID!):
            //    Each surviving host stores only 10 physical objects (5 leaves + 5 branches,
            //    strictly smaller than logical U_corpus 32_768 B!).
            for idx in [1u64, 2u64] {
                let usage = stores[&HostId::new(idx)].usage_snapshot();
                assert_eq!(usage.durable_object_bytes, expected_physical_host_obj_bytes);
                assert!(
                    usage.durable_object_bytes < hc.u_corpus_at_end_bytes,
                    "deduplicated physical per-host object bytes ({}) must be strictly less than logical U_corpus ({})",
                    usage.durable_object_bytes,
                    hc.u_corpus_at_end_bytes
                );
            }
        }

        // Part B: Pure keyed shared-leaf diamond where 100% of physical leaf CIDs
        // remain reachable from root via surviving parent B_1 after deleting sole
        // copy of parent B_0, PLUS envelope-rewrap unchanged-edition U_corpus check!
        {
            let mut sim = Simulator::new(SimConfig::new(8203));
            let mut stores = BTreeMap::new();
            let mut transports = BTreeMap::new();
            let mut host_ctxs = Vec::new();
            for idx in 0..3u64 {
                let ctx = sim
                    .add_host_with_id(HostId::new(idx), SimHostConfig::new(10 * 1024 * 1024))
                    .expect("add host");
                stores.insert(ctx.host_id(), ctx.store().clone());
                transports.insert(ctx.host_id(), ctx.transport().clone());
                host_ctxs.push(ctx);
            }

            let pub_host = Host::new(
                CoreHostConfig::new(host_ctxs[0].peer_id().clone()),
                HostCapabilities::new(
                    host_ctxs[0].clock_arc(),
                    host_ctxs[0].rng_source_arc(),
                    host_ctxs[0].tasks().child_group(),
                    host_ctxs[0].transport_arc(),
                    host_ctxs[0].store_arc(),
                ),
            );
            let dag_spec = DagSpec {
                depth: 2,
                fan_out: 2,
                leaf_count: 4,
                min_leaf_bytes: 2048,
                max_leaf_bytes: 2048,
                publish_mode: FixturePublishMode::KeyedEnvelope,
                leaf_compression: collective_object::CompressionCodec::NONE,
                pin_published_roots: true,
                publisher_hosts: vec![0],
                initial_replica_hosts: vec![],
                sharing: Some(DagSharingSpec {
                    shared_leaves: vec![
                        SharedLeafRule {
                            source: 0,
                            targets: vec![2],
                        },
                        SharedLeafRule {
                            source: 1,
                            targets: vec![3],
                        },
                    ],
                    shared_subtrees: vec![],
                    leaf_share_bps: 0,
                    subtree_share_bps: 0,
                    subtree_depth: None,
                    max_fan_in: 4,
                }),
            };

            let mut key_rng = sim.scenario_rng().derive_chacha("access-envelope-keys");
            let recip_key = ObjectKey::from_array(key_rng.fill_array::<32>());
            let mut size_rng = sim.scenario_rng().derive_chacha("dag-workload-gen");
            let published = sim
                .block_on(async move {
                    publish_synthetic_dag(
                        &pub_host,
                        &dag_spec,
                        &mut size_rng,
                        Some(PublishAccessEnvelope::for_draft_recipients(vec![recip_key])),
                    )
                    .await
                })
                .unwrap()
                .expect("publish pure keyed diamond");

            let store0 = stores[&HostId::new(0)].clone();
            let env0_cid = published.access_envelope.as_ref().unwrap().cid.clone();
            // 5 DAG objects (R, B0, B1, L0, L1) + 1 AccessEnvelope E0 = 6 stored objects!
            assert_eq!(published.member_cids.len(), 5);
            assert_eq!(store0.durable_object_cids().len(), 6);

            let mut branch_cache = BTreeMap::new();
            let mut leaf_entries = Vec::with_capacity(4);
            for pos in 0..4 {
                let (resolved_ref, path_cids) = resolve_dag_leaf_path(
                    &store0,
                    None,
                    &published.root_ref,
                    &published.leaf_paths[pos],
                    None,
                    &mut branch_cache,
                )
                .expect("resolve diamond path");
                leaf_entries.push(LogicalLeafEntry {
                    cid: resolved_ref.cid().clone(),
                    leaf_position: pos,
                    revision: 0,
                    logical_bytes: 2048,
                    path_cids,
                });
            }

            // B0 and B1 are distinct keyed parents pointing to the exact same (L0, L1).
            let b0_cid = leaf_entries[0].path_cids[1].clone();
            let b1_cid = leaf_entries[2].path_cids[1].clone();
            assert_ne!(b0_cid, b1_cid);
            assert_eq!(leaf_entries[0].cid, leaf_entries[2].cid);
            assert_eq!(leaf_entries[1].cid, leaf_entries[3].cid);

            // Seed surviving Hosts 1 & 2 with {E0, R, B1, L0, L1} (omitting ONLY B0!).
            let surviving_objects: Vec<(Cid, Arc<[u8]>)> = store0
                .durable_object_cids()
                .into_iter()
                .filter(|c| c != &b0_cid)
                .map(|c| (c.clone(), store0.get_durable_object(&c).unwrap()))
                .collect();
            assert_eq!(surviving_objects.len(), 5);
            let host_phys_bytes: u64 = surviving_objects.iter().map(|(_, r)| r.len() as u64).sum();
            for idx in [1u64, 2u64] {
                let s = stores[&HostId::new(idx)].clone();
                let objs = surviving_objects.clone();
                sim.block_on(async move { seed_store_objects(&s, &objs, &[]).await })
                    .unwrap()
                    .unwrap();
            }

            let edition0 = ActiveEdition {
                edition_index: 0,
                root_ref: published.root_ref.clone(),
                envelope_cid: Some(env0_cid.clone()),
                leaf_entries: leaf_entries.clone(),
                leaf_paths: published.leaf_paths.clone(),
                leaf_payloads: published.leaf_payloads.clone(),
                member_cids: published.member_cids.clone(),
                retired: false,
                in_u_corpus: true,
            };

            // Verify direct occurrence survival report: missing E0 breaks ALL occurrences,
            // while present E0 with missing B0 breaks ONLY (0, 0) and (0, 1).
            let durable_without_env: BTreeMap<Cid, Arc<[u8]>> = surviving_objects
                .iter()
                .filter(|(c, _)| c != &env0_cid)
                .cloned()
                .collect();
            let env_lost =
                evaluate_occurrence_survival(std::slice::from_ref(&edition0), &durable_without_env);
            assert_eq!(env_lost.total_occurrences, 4);
            assert_eq!(env_lost.surviving_occurrences, 0);
            assert_eq!(env_lost.lost_occurrences, 4);
            assert_eq!(env_lost.verifiable_surviving_bytes, 0);

            let obs = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);
            obs.register_initial_edition(edition0.clone(), 0);

            // Also register an unchanged edition (identical (leaf_position, revision),
            // simulating an envelope-only membership rewrap): U_corpus must stay 8_192 B!
            let mut unchanged_ed = edition0;
            unchanged_ed.edition_index = 1;
            obs.register_scheduled_edit(0, 500, true, HostId::new(1), 2, vec![]);
            obs.commit_edit_edition(
                0,
                500,
                900,
                published.root_ref.cid().clone(),
                unchanged_ed,
                vec![],
                0,
                crate::stage2::WireByteSplit::default(),
                CancellationToken::new(),
            );
            obs.snapshot_at_warm(1_000);

            sim.depart_host(HostId::new(0)).unwrap();
            obs.begin_departure_wave(0, 2_000, 4_000, 2, &[HostId::new(0)], true)
                .expect("departure begins");
            obs.finalize_departure_wave(0, 6_000).unwrap();
            let tel = obs
                .finish(1_000, 6_000, BTreeMap::new(), BTreeMap::new())
                .unwrap();

            // Both physical leaves L0 and L1 survive and remain reachable via B1,
            // so permanently_lost_objects == 1 (B0 only), YET half the logical paths
            // in each retained edition lose credit!
            let dep = &tel.departures[0];
            assert_eq!(dep.permanently_lost_objects, 1);
            assert_eq!(dep.recoverable_objects, 5); // E0, R, B1, L0, L1
            assert_eq!(dep.pre_depart_occurrences, 8);
            assert_eq!(dep.verifiable_surviving_occurrences, 4);
            assert_eq!(dep.lost_occurrences, 4);
            assert_eq!(
                dep.lost_occurrence_keys,
                vec![(0, 0), (0, 1), (1, 0), (1, 1)]
            );
            let dur = SeedDurability::from_departures(&tel.departures).expect("durability");
            assert_eq!(dur.pre_depart_bytes, 16_384);
            assert_eq!(dur.verifiable_surviving_bytes, 8_192);
            assert_eq!(dur.data_loss_fraction(), 0.5);

            // U_corpus stayed strictly 8_192 B (NOT doubled by unchanged edition,
            // NOT inflated by AccessEnvelope E0, NOT multiplied by replicas!).
            let hc = SeedHostingCost::from_stage2(&tel).expect("hosting cost");
            assert_eq!(hc.u_corpus_at_warm_bytes, 8_192);
            assert_eq!(hc.u_corpus_at_end_bytes, 8_192);

            // Physical per-host object bytes on surviving hosts match exact 5 deduplicated objects.
            assert_eq!(
                stores[&HostId::new(1)]
                    .usage_snapshot()
                    .durable_object_bytes,
                host_phys_bytes
            );
            assert!(host_phys_bytes < 8_192);
        }
    }

    #[test]
    fn highly_shared_adr0014_dag_workload_determinism_deduplication_and_unchanged_default() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // Highly shared ADR 0014 workload: depth=3, fan_out=4, 64 logical leaves
        // with variable 4..16 KiB sizes, 50% subtree sharing at depth 2 and 50%
        // leaf sharing bounded by max_fan_in=4, in keyed mode.
        let shared_manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "adr0014-highly-shared-workload",
                "windows": { "warmup_ms": 4000, "measurement_ms": 20000 },
                "hosts": { "count": 5, "storage_budget_bytes": 10485760 },
                "dag": {
                    "depth": 3,
                    "fan_out": 4,
                    "leaf_count": 64,
                    "min_leaf_bytes": 4096,
                    "max_leaf_bytes": 16384,
                    "publish_mode": "keyed",
                    "pin_published_roots": true,
                    "publisher_hosts": [0],
                    "sharing": {
                        "subtree_share_bps": 5000,
                        "subtree_depth": 2,
                        "leaf_share_bps": 5000,
                        "max_fan_in": 4
                    }
                },
                "replication": {
                    "k_target": 3,
                    "reconcile_interval_ms": 1000,
                    "initial_jitter_max_ms": 300,
                    "wake_jitter_max_ms": 100,
                    "warmup_convergence_ms": 4000
                },
                "edits": [
                    {
                        "at_ms": 6000,
                        "convergence_deadline_ms": 5000,
                        "editor_host": 0,
                        "leaf_selection": "seeded_random",
                        "mutation": "in_place"
                    }
                ],
                "edition_retirements": [
                    {
                        "at_ms": 12000,
                        "edition": 0,
                        "mode": "collect_unreferenced",
                        "grace_period_ms": 0
                    }
                ],
                "departures": [
                    {
                        "at_ms": 14000,
                        "repair_horizon_ms": 9000,
                        "hosts": [0]
                    }
                ]
            }"#,
        )
        .expect("valid highly shared ADR 0014 manifest");

        let r1 = run_single_seed(&shared_manifest, &profile, 8210).expect("seed 8210 run 1");
        let r2 = run_single_seed(&shared_manifest, &profile, 8210).expect("seed 8210 run 2");
        let r_next = run_single_seed(&shared_manifest, &profile, 8211).expect("seed 8211");

        // Repeat seeds reproduce graph, edits, metrics, and traces bit-for-bit;
        // seed + 1 produces a distinct graph and trace.
        assert_eq!(r1, r2);
        assert_ne!(r1.trace_fingerprint, r_next.trace_fingerprint);
        assert_ne!(
            r1.stage2.editions[0].root_cid,
            r_next.stage2.editions[0].root_cid
        );
        assert!(r1.safety.all_passed());

        let ed0 = &r1.stage2.editions[0];
        assert_eq!(ed0.logical_leaf_occurrences, 64);
        assert!(!ed0.shared_interior_cids.is_empty());
        assert!(!ed0.shared_leaf_cids.is_empty());
        assert!(
            ed0.unique_leaf_cids <= 20,
            "expected heavy physical leaf deduplication (<= 20 unique leaves for 64 occurrences), got {}",
            ed0.unique_leaf_cids
        );
        assert!(
            ed0.unique_physical_objects < 40,
            "expected heavy total object deduplication (< 40 vs 85 unshared), got {}",
            ed0.unique_physical_objects
        );

        // Verify visible-link fan-in bound (<= max_fan_in = 4) across every node in ed0.
        let mut incoming_parents: BTreeMap<Cid, BTreeSet<Cid>> = BTreeMap::new();
        for path in &ed0.occurrence_paths {
            for hop in path.windows(2) {
                incoming_parents
                    .entry(hop[1].clone())
                    .or_default()
                    .insert(hop[0].clone());
            }
        }
        for (cid, parents) in &incoming_parents {
            assert!(
                parents.len() <= 4,
                "object {cid} exceeded max_fan_in=4 with {} distinct parent branches",
                parents.len()
            );
        }

        // Verify physical per-host storage is strongly deduplicated relative to logical U_corpus.
        let hc = r1.hosting_cost.as_ref().expect("hosting_cost active");
        let max_host_obj_bytes = r1
            .safety
            .honest_host_checks
            .iter()
            .map(|c| c.durable_object_bytes)
            .max()
            .unwrap();
        assert!(
            max_host_obj_bytes < hc.u_corpus_at_end_bytes / 2,
            "highly shared physical host object bytes ({max_host_obj_bytes}) should be < 50% of logical U_corpus ({})",
            hc.u_corpus_at_end_bytes
        );

        // Departure repair after publisher loss preserves 100% of logical occurrences.
        let dur = r1.durability.as_ref().expect("durability active");
        assert_eq!(dur.lost_bytes, 0);
        assert!(dur.recovery_completed);

        // Unchanged tree default: omitting `sharing` vs `"sharing": null` produce
        // bit-for-bit identical unshared trees (85 physical objects, 64 unique leaves).
        let unshared_omitted = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "unshared-default-check",
                "windows": { "warmup_ms": 2000, "measurement_ms": 4000 },
                "hosts": { "count": 3, "storage_budget_bytes": 10485760 },
                "dag": {
                    "depth": 3,
                    "fan_out": 4,
                    "leaf_count": 64,
                    "min_leaf_bytes": 4096,
                    "max_leaf_bytes": 8192,
                    "publish_mode": "keyed",
                    "publisher_hosts": [0]
                },
                "replication": { "enabled": false, "k_target": 2 }
            }"#,
        )
        .expect("valid unshared manifest");
        let unshared_null = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "unshared-default-check",
                "windows": { "warmup_ms": 2000, "measurement_ms": 4000 },
                "hosts": { "count": 3, "storage_budget_bytes": 10485760 },
                "dag": {
                    "depth": 3,
                    "fan_out": 4,
                    "leaf_count": 64,
                    "min_leaf_bytes": 4096,
                    "max_leaf_bytes": 8192,
                    "publish_mode": "keyed",
                    "publisher_hosts": [0],
                    "sharing": null
                },
                "replication": { "enabled": false, "k_target": 2 }
            }"#,
        )
        .expect("valid null-sharing manifest");

        let u1 = run_single_seed(&unshared_omitted, &profile, 8210).expect("unshared 1");
        let u2 = run_single_seed(&unshared_null, &profile, 8210).expect("unshared 2");
        assert_eq!(u1, u2);
        let u_ed0 = &u1.stage2.editions[0];
        assert_eq!(u_ed0.unique_physical_objects, 85);
        assert_eq!(u_ed0.unique_leaf_cids, 64);
        assert!(u_ed0.shared_interior_cids.is_empty());
        assert!(u_ed0.shared_leaf_cids.is_empty());

        // Public-mode parameterized subtree + leaf sharing with tight max_fan_in=2
        // must never collapse canonical branches or exceed visible-link fan-in 2.
        let public_tight = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "public-param-max-fan-in-2",
                "windows": { "warmup_ms": 1000, "measurement_ms": 2000 },
                "hosts": { "count": 2, "storage_budget_bytes": 10485760 },
                "dag": {
                    "depth": 4,
                    "fan_out": 2,
                    "leaf_count": 16,
                    "leaf_bytes": 1024,
                    "publish_mode": "public",
                    "publisher_hosts": [0],
                    "sharing": {
                        "subtree_depth": 3,
                        "subtree_share_bps": 5000,
                        "leaf_share_bps": 5000,
                        "max_fan_in": 2
                    }
                },
                "replication": { "enabled": false, "k_target": 2 }
            }"#,
        )
        .expect("valid public parameterized manifest");

        for seed in 8220..8228 {
            let res = run_single_seed(&public_tight, &profile, seed).expect("public run");
            let ed = &res.stage2.editions[0];
            assert!(!ed.shared_interior_cids.is_empty());
            assert!(!ed.shared_leaf_cids.is_empty());
            let mut parents_map: BTreeMap<Cid, BTreeSet<Cid>> = BTreeMap::new();
            for path in &ed.occurrence_paths {
                for hop in path.windows(2) {
                    parents_map
                        .entry(hop[1].clone())
                        .or_default()
                        .insert(hop[0].clone());
                }
            }
            for (cid, parents) in &parents_map {
                assert!(
                    parents.len() <= 2,
                    "public seed {seed}: object {cid} exceeded max_fan_in=2 with {} parents",
                    parents.len()
                );
            }
        }
    }

    #[test]
    fn public_short_leaf_sharing_enforces_cid_branch_uniqueness_and_max_fan_in_while_preserving_unshared()
     {
        use crate::config::{DagSharingSpec, DagSpec, SharedLeafRule};
        use crate::dag_workload::{DagPublishError, public_fixed_leaf_equivalence_classes};

        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "ideal-direct",
                "transport_mode": "direct",
                "default_link": { "preset": "ideal" }
            }"#,
        )
        .expect("valid profile");

        // 1. Reviewer counterexample: depth=7, fan_out=3, leaf_bytes=1, public,
        // leaf_share_bps=5000, max_fan_in=2 has 729 canonical leaf parents but
        // at most 256 physical 1-byte leaf CIDs, making canonical branch
        // uniqueness + max_fan_in=2 impossible. Must fail both at parse time
        // and if constructed directly via DagSpec.
        let impossible_manifest = r#"{
            "schema_version": 1,
            "name": "public-1byte-impossible",
            "windows": { "warmup_ms": 1000, "measurement_ms": 2000 },
            "hosts": { "count": 2, "storage_budget_bytes": 10485760 },
            "dag": {
                "depth": 7,
                "fan_out": 3,
                "leaf_bytes": 1,
                "publish_mode": "public",
                "publisher_hosts": [0],
                "sharing": {
                    "leaf_share_bps": 5000,
                    "max_fan_in": 2
                }
            },
            "replication": { "enabled": false, "k_target": 2 }
        }"#;
        let parse_err = ScenarioManifest::parse_str(impossible_manifest)
            .expect_err("impossible 1-byte public sharing manifest must be rejected");
        assert!(
            parse_err.message.contains("max_fan_in"),
            "unexpected error: {}",
            parse_err.message
        );

        let direct_publish = |dag_spec: DagSpec, seed: u64| -> Result<(), DagPublishError> {
            let mut sim = Simulator::new(SimConfig::new(seed));
            let ctx = sim
                .add_host_with_id(HostId::new(0), SimHostConfig::new(64 * 1024 * 1024))
                .expect("add host");
            let pub_host = Host::new(
                CoreHostConfig::new(ctx.peer_id().clone()),
                HostCapabilities::new(
                    ctx.clock_arc(),
                    ctx.rng_source_arc(),
                    ctx.tasks().child_group(),
                    ctx.transport_arc(),
                    ctx.store_arc(),
                ),
            );
            let mut size_rng = sim.scenario_rng().derive_chacha("dag-workload-gen");
            sim.block_on(async move {
                publish_synthetic_dag(&pub_host, &dag_spec, &mut size_rng, None).await
            })
            .expect("sim block_on")
            .map(|_| ())
        };

        let impossible_direct = direct_publish(
            DagSpec {
                depth: 7,
                fan_out: 3,
                leaf_count: 2187,
                min_leaf_bytes: 1,
                max_leaf_bytes: 1,
                publish_mode: FixturePublishMode::Public,
                leaf_compression: collective_object::CompressionCodec::NONE,
                pin_published_roots: true,
                publisher_hosts: vec![0],
                initial_replica_hosts: vec![],
                sharing: Some(DagSharingSpec {
                    shared_leaves: vec![],
                    shared_subtrees: vec![],
                    leaf_share_bps: 5000,
                    subtree_share_bps: 0,
                    subtree_depth: None,
                    max_fan_in: 2,
                }),
            },
            9101,
        );
        assert!(
            matches!(
                impossible_direct,
                Err(DagPublishError::SharingInvariantViolation(_))
            ),
            "expected SharingInvariantViolation for direct 1-byte depth-7 build, got {impossible_direct:?}"
        );

        // 2. Find a deterministic colliding 1-byte leaf pair (a, b) with the
        // same slot parity (a % 2 == b % 2) in distinct parents (a / 2 != b / 2)
        // inside a small fan_out=2 public DAG, ensuring no 3-way collision
        // exists in 0..leaf_count so the ONLY failure is the specific invariant
        // under test.
        let classes_64 = public_fixed_leaf_equivalence_classes(64, 1);
        let mut same_slot_pair: Option<(usize, usize)> = None;
        let mut any_cross_parent_pair: Option<(usize, usize)> = None;
        'outer: for b in 2..64 {
            for a in 0..b {
                if classes_64[a] == classes_64[b] && a / 2 != b / 2 {
                    if any_cross_parent_pair.is_none() {
                        any_cross_parent_pair = Some((a, b));
                    }
                    if a % 2 == b % 2 {
                        same_slot_pair = Some((a, b));
                        break 'outer;
                    }
                }
            }
        }
        let (col_a, col_b) = same_slot_pair.expect(
            "64 deterministic 1-byte leaves must contain a same-slot cross-parent collision",
        );
        let leaf_count_collapse = (col_b / 2 + 1) * 2;
        let other_a = col_a ^ 1;
        let other_b = col_b ^ 1;

        // 2a. Explicit sharing on the sibling slot collapses canonical branches
        // col_a/2 and col_b/2 because col_a and col_b share the same 1-byte CID.
        let collapse_manifest = format!(
            r#"{{
                "schema_version": 1,
                "name": "public-1byte-branch-collapse",
                "windows": {{ "warmup_ms": 1000, "measurement_ms": 2000 }},
                "hosts": {{ "count": 2, "storage_budget_bytes": 10485760 }},
                "dag": {{
                    "depth": 6,
                    "fan_out": 2,
                    "leaf_count": {leaf_count_collapse},
                    "leaf_bytes": 1,
                    "publish_mode": "public",
                    "publisher_hosts": [0],
                    "sharing": {{
                        "shared_leaves": [{{ "source": {other_a}, "targets": [{other_b}] }}],
                        "max_fan_in": 4
                    }}
                }},
                "replication": {{ "enabled": false, "k_target": 2 }}
            }}"#
        );
        assert!(
            ScenarioManifest::parse_str(&collapse_manifest).is_err(),
            "colliding 1-byte leaf + sibling alias must be rejected at parse time"
        );
        let collapse_direct = direct_publish(
            DagSpec {
                depth: 6,
                fan_out: 2,
                leaf_count: leaf_count_collapse,
                min_leaf_bytes: 1,
                max_leaf_bytes: 1,
                publish_mode: FixturePublishMode::Public,
                leaf_compression: collective_object::CompressionCodec::NONE,
                pin_published_roots: true,
                publisher_hosts: vec![0],
                initial_replica_hosts: vec![],
                sharing: Some(DagSharingSpec {
                    shared_leaves: vec![SharedLeafRule {
                        source: other_a,
                        targets: vec![other_b],
                    }],
                    shared_subtrees: vec![],
                    leaf_share_bps: 0,
                    subtree_share_bps: 0,
                    subtree_depth: None,
                    max_fan_in: 4,
                }),
            },
            9102,
        );
        assert!(
            matches!(
                collapse_direct,
                Err(DagPublishError::SharingInvariantViolation(ref msg)) if msg.contains("identical CID")
            ),
            "expected branch-collapse SharingInvariantViolation, got {collapse_direct:?}"
        );

        // 2b. Aliasing col_a into a 3rd distinct parent branch pushes the
        // colliding 1-byte leaf CID to 3 distinct parents > max_fan_in=2.
        let (fan_a, fan_b) =
            any_cross_parent_pair.expect("cross-parent 1-byte collision exists in 0..64");
        let leaf_count_fanin = ((fan_b / 2 + 2) * 2).max(6);
        let third_parent_leaf = (0..leaf_count_fanin)
            .find(|&idx| idx / 2 != fan_a / 2 && idx / 2 != fan_b / 2)
            .expect("third parent branch exists");
        let fanin_manifest = format!(
            r#"{{
                "schema_version": 1,
                "name": "public-1byte-fanin-exceeded",
                "windows": {{ "warmup_ms": 1000, "measurement_ms": 2000 }},
                "hosts": {{ "count": 2, "storage_budget_bytes": 10485760 }},
                "dag": {{
                    "depth": 6,
                    "fan_out": 2,
                    "leaf_count": {leaf_count_fanin},
                    "leaf_bytes": 1,
                    "publish_mode": "public",
                    "publisher_hosts": [0],
                    "sharing": {{
                        "shared_leaves": [{{ "source": {fan_a}, "targets": [{third_parent_leaf}] }}],
                        "max_fan_in": 2
                    }}
                }},
                "replication": {{ "enabled": false, "k_target": 2 }}
            }}"#
        );
        let fanin_err = ScenarioManifest::parse_str(&fanin_manifest)
            .expect_err("3rd parent sharing a colliding 1-byte leaf CID must exceed max_fan_in=2");
        assert!(
            fanin_err.message.contains("max_fan_in"),
            "unexpected fan-in error: {}",
            fanin_err.message
        );
        let fanin_direct = direct_publish(
            DagSpec {
                depth: 6,
                fan_out: 2,
                leaf_count: leaf_count_fanin,
                min_leaf_bytes: 1,
                max_leaf_bytes: 1,
                publish_mode: FixturePublishMode::Public,
                leaf_compression: collective_object::CompressionCodec::NONE,
                pin_published_roots: true,
                publisher_hosts: vec![0],
                initial_replica_hosts: vec![],
                sharing: Some(DagSharingSpec {
                    shared_leaves: vec![SharedLeafRule {
                        source: fan_a,
                        targets: vec![third_parent_leaf],
                    }],
                    shared_subtrees: vec![],
                    leaf_share_bps: 0,
                    subtree_share_bps: 0,
                    subtree_depth: None,
                    max_fan_in: 2,
                }),
            },
            9103,
        );
        assert!(
            matches!(
                fanin_direct,
                Err(DagPublishError::SharingInvariantViolation(ref msg)) if msg.contains("max_fan_in")
            ),
            "expected fan-in SharingInvariantViolation, got {fanin_direct:?}"
        );

        // 2c. Valid parameterized public sharing with a genuine 2-way 1-byte
        // leaf CID collision and tight max_fan_in=2: PublicSharingGuard must
        // respect the physical collision so every seed keeps canonical branches
        // unique and every physical CID's fan-in <= 2.
        let param_leaf_count = ((fan_b / 2 + 1) * 2).max(8);
        let param_1byte = ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "public-1byte-valid-param-max-fan-in-2",
                "windows": {{ "warmup_ms": 1000, "measurement_ms": 2000 }},
                "hosts": {{ "count": 2, "storage_budget_bytes": 10485760 }},
                "dag": {{
                    "depth": 6,
                    "fan_out": 2,
                    "leaf_count": {param_leaf_count},
                    "leaf_bytes": 1,
                    "publish_mode": "public",
                    "publisher_hosts": [0],
                    "sharing": {{
                        "leaf_share_bps": 5000,
                        "max_fan_in": 2
                    }}
                }},
                "replication": {{ "enabled": false, "k_target": 2 }}
            }}"#
        ))
        .expect("1-byte public manifest with 2-way collision and max_fan_in=2 is valid");

        for seed in 9110..9118 {
            let res = run_single_seed(&param_1byte, &profile, seed)
                .expect("CID-aware public parameterized sharing must satisfy max_fan_in=2");
            let ed = &res.stage2.editions[0];
            assert!(
                ed.unique_leaf_cids < param_leaf_count as u64,
                "expected physical leaf sharing on 1-byte public workload"
            );
            let mut parents_map: BTreeMap<Cid, BTreeSet<Cid>> = BTreeMap::new();
            let mut level_cids: Vec<BTreeSet<Cid>> = vec![BTreeSet::new(); 7];
            for path in &ed.occurrence_paths {
                for (lvl, cid) in path.iter().enumerate() {
                    level_cids[lvl].insert(cid.clone());
                }
                for hop in path.windows(2) {
                    parents_map
                        .entry(hop[1].clone())
                        .or_default()
                        .insert(hop[0].clone());
                }
            }
            assert_eq!(
                level_cids[5].len(),
                param_leaf_count.div_ceil(2),
                "seed {seed}: all canonical leaf-parent branches must retain distinct CIDs"
            );
            for (cid, parents) in &parents_map {
                assert!(
                    parents.len() <= 2,
                    "seed {seed}: object {cid} exceeded max_fan_in=2 with {} parents",
                    parents.len()
                );
            }
        }

        // 3. Variable-length short public payloads (1..=2 bytes) cannot be
        // proven colliding at parse time because lengths depend on the seed,
        // but runtime actual-CID verification must explicitly reject resolved
        // graphs whose drawn 1-byte leaves violate max_fan_in or branch
        // uniqueness.
        let var_short_manifest = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "public-var-short-runtime-reject",
                "windows": { "warmup_ms": 1000, "measurement_ms": 2000 },
                "hosts": { "count": 2, "storage_budget_bytes": 10485760 },
                "dag": {
                    "depth": 6,
                    "fan_out": 3,
                    "leaf_count": 729,
                    "min_leaf_bytes": 1,
                    "max_leaf_bytes": 2,
                    "publish_mode": "public",
                    "publisher_hosts": [0],
                    "sharing": {
                        "leaf_share_bps": 5000,
                        "max_fan_in": 2
                    }
                },
                "replication": { "enabled": false, "k_target": 2 }
            }"#,
        )
        .expect("variable-size short manifest parses before seed draws");
        let runtime_err = run_single_seed(&var_short_manifest, &profile, 9120).expect_err(
            "variable 1..2-byte public sharing collision must fail explicitly at runtime",
        );
        assert!(
            runtime_err.message.contains("max_fan_in")
                || runtime_err.message.contains("identical CID"),
            "unexpected runtime error: {}",
            runtime_err.message
        );

        // 4. Manifests WITHOUT `sharing` continue to allow duplicate short
        // public leaf CIDs unchanged.
        let unshared_1byte = ScenarioManifest::parse_str(
            r#"{
                "schema_version": 1,
                "name": "public-1byte-unshared-preserved",
                "windows": { "warmup_ms": 1000, "measurement_ms": 2000 },
                "hosts": { "count": 2, "storage_budget_bytes": 10485760 },
                "dag": {
                    "depth": 4,
                    "fan_out": 4,
                    "leaf_count": 256,
                    "leaf_bytes": 1,
                    "publish_mode": "public",
                    "publisher_hosts": [0]
                },
                "replication": { "enabled": false, "k_target": 2 }
            }"#,
        )
        .expect("unshared 1-byte public manifest remains valid");
        let unshared_res = run_single_seed(&unshared_1byte, &profile, 9130)
            .expect("unshared 1-byte public manifest runs unchanged");
        assert!(
            unshared_res.stage2.editions[0].unique_leaf_cids < 256,
            "unshared 256 1-byte public leaves naturally deduplicate duplicate payloads"
        );
    }

    #[test]
    fn stage2_partial_retirement_prevents_rediscovery_reuses_slots_and_preserves_runner_options() {
        let profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "direct",
                "transport_mode": "direct",
                "default_cohort": "fiber",
                "cohorts": {
                    "fiber": { "preset": "institutional_fiber" }
                }
            }"#,
        )
        .expect("valid profile");

        let build_manifest = |mode: &str, untrack_root: bool, max_tracked_roots: usize| {
            ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "stage2-partial-retire-{mode}-{untrack_root}-{max_tracked_roots}",
                    "windows": {{
                        "warmup_ms": 3000,
                        "measurement_ms": 25000,
                        "read_timeout_ms": 3000
                    }},
                    "hosts": {{
                        "count": 4,
                        "storage_budget_bytes": 10485760,
                        "peer_order": "seeded_shuffle",
                        "request_timeout_ms": 1500,
                        "max_retries_per_peer": 1
                    }},
                    "dag": {{
                        "depth": 2,
                        "fan_out": 3,
                        "leaf_bytes": 4096,
                        "publish_mode": "keyed_envelope",
                        "pin_published_roots": true,
                        "publisher_hosts": [0]
                    }},
                    "replication": {{
                        "k_target": 3,
                        "reconcile_interval_ms": 1000,
                        "initial_jitter_max_ms": 200,
                        "wake_jitter_max_ms": 100,
                        "warmup_convergence_ms": 3000,
                        "volunteer_hosts": [0, 1, 2, 3],
                        "max_tracked_roots": {max_tracked_roots}
                    }},
                    "edits": [
                        {{
                            "at_ms": 4000,
                            "convergence_deadline_ms": 6000,
                            "editor_host": 0,
                            "leaf_index": 0,
                            "mutation": "in_place",
                            "pin_new_root": true,
                            "announce": true
                        }},
                        {{
                            "at_ms": 18000,
                            "convergence_deadline_ms": 6000,
                            "editor_host": 0,
                            "leaf_index": 1,
                            "mutation": "in_place",
                            "pin_new_root": true,
                            "announce": true
                        }}
                    ],
                    "edition_retirements": [
                        {{
                            "at_ms": 12000,
                            "edition": 0,
                            "hosts": [0, 1, 2],
                            "mode": "{mode}",
                            "untrack_root": {untrack_root},
                            "grace_period_ms": 1000
                        }}
                    ]
                }}"#
            ))
            .expect("valid partial-retirement manifest")
        };

        // 1. CollectUnreferenced with untrack_root = true and tight max_tracked_roots = 2:
        //    hosts [0, 1, 2] retire edition 0 while host-3 stays online listing it across
        //    multiple reconciliation passes; retired hosts never re-fetch edition 0 and
        //    reuse the freed tracked-root slot for edit[1].
        let collect_manifest = build_manifest("collect_unreferenced", true, 2);
        let collected = run_single_seed(&collect_manifest, &profile, 7501).expect("collect run");
        let collected_dup =
            run_single_seed(&collect_manifest, &profile, 7501).expect("collect dup run");
        assert_eq!(collected, collected_dup);
        assert!(collected.safety.all_passed());
        assert!(collected.stage2.replication.initial_converged);
        assert!(collected.stage2.edits[0].converged);
        assert!(
            collected.stage2.edits[1].converged,
            "edit[1] must reuse the freed tracked-root slot and converge across retired hosts; edit1={:?} ret={:?} diag={:?}",
            collected.stage2.edits[1],
            collected.stage2.edition_retirements[0],
            collected.stage2.replication.per_host_protocol_state,
        );

        let ret_collect = &collected.stage2.edition_retirements[0];
        assert_eq!(ret_collect.hosts_retired, 3);
        assert!(ret_collect.total_objects_deleted > 0);
        assert!(ret_collect.total_bytes_reclaimed > 0);
        assert_eq!(ret_collect.total_remaining_orphaned_bytes, 0);

        for host_idx in 0u64..=2 {
            let diag = collected.stage2.replication.per_host_protocol_state[&host_idx];
            assert_eq!(diag.tracked_roots_count, 2);
            assert_eq!(diag.retired_roots_count, 2); // R0 + E0 suppressed locally
        }
        let host3_diag = collected.stage2.replication.per_host_protocol_state[&3];
        assert_eq!(host3_diag.tracked_roots_count, 2);
        assert_eq!(host3_diag.retired_roots_count, 0);

        // Verify zero resurrection in [12_000ms, 18_000ms): after retirement flushes finish
        // at 12_000ms, honest durable bytes must stay flat (never climb back up).
        let samples = &collected.stage2.storage_timeline.samples;
        let post_retire_at_12s = samples
            .iter()
            .rev()
            .find(|s| s.at_ns <= 12_000_000_000)
            .expect("sample at/before 12s")
            .total_honest_durable_bytes;
        let pre_retire = samples
            .iter()
            .rev()
            .find(|s| s.at_ns < 12_000_000_000)
            .expect("sample before 12s")
            .total_honest_durable_bytes;
        assert!(post_retire_at_12s < pre_retire);
        for sample in samples
            .iter()
            .filter(|s| s.at_ns > 12_000_000_000 && s.at_ns < 18_000_000_000)
        {
            assert_eq!(
                sample.total_honest_durable_bytes, post_retire_at_12s,
                "retired edition must not be resurrected by host-3 at {}ns",
                sample.at_ns
            );
        }

        // 2. UnpinOnly with untrack_root = true also clears tracking, suppresses
        //    re-admission, and frees the slot for edit[1] while retaining orphans.
        let unpin_manifest = build_manifest("unpin_only", true, 2);
        let unpinned = run_single_seed(&unpin_manifest, &profile, 7501).expect("unpin run");
        assert!(unpinned.safety.all_passed());
        assert!(unpinned.stage2.edits[1].converged);
        let ret_unpin = &unpinned.stage2.edition_retirements[0];
        assert_eq!(ret_unpin.hosts_retired, 3);
        assert_eq!(ret_unpin.total_objects_deleted, 0);
        assert!(ret_unpin.total_remaining_orphaned_bytes > 0);
        for host_idx in 0u64..=2 {
            let diag = unpinned.stage2.replication.per_host_protocol_state[&host_idx];
            assert_eq!(diag.tracked_roots_count, 2);
            assert_eq!(diag.retired_roots_count, 2);
        }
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
                    .unwrap()
        );

        // 3. Explicit keep-tracking request (untrack_root = false) is NOT silently
        //    overridden: at max_tracked_roots = 2, edit[1] surfaces the full-table error;
        //    at max_tracked_roots = 4, edition 0 stays tracked with retired_roots_count = 0.
        let keep_full = build_manifest("collect_unreferenced", false, 2);
        let keep_err = run_single_seed(&keep_full, &profile, 7501)
            .expect_err("untrack_root=false must keep slot occupied and fail edit[1] tracking");
        assert!(
            keep_err.to_string().contains("tracked root table full"),
            "unexpected error: {keep_err}"
        );

        let keep_room = build_manifest("collect_unreferenced", false, 4);
        let kept = run_single_seed(&keep_room, &profile, 7501).expect("keep-tracking run");
        assert!(kept.safety.all_passed());
        assert!(kept.stage2.edits[1].converged);
        for host_idx in 0u64..=2 {
            let diag = kept.stage2.replication.per_host_protocol_state[&host_idx];
            assert_eq!(diag.tracked_roots_count, 3);
            assert_eq!(diag.retired_roots_count, 0);
        }
    }

    #[test]
    fn edit_window_excludes_overlapping_unrelated_remote_reads_when_concurrent_reads_allowed() {
        let slow_profile = LinkProfileConfig::parse_str(
            r#"{
                "schema_version": 1,
                "name": "slow-direct",
                "transport_mode": "direct",
                "default_link": {
                    "preset": "home_broadband",
                    "base_rtt_ms": 200
                }
            }"#,
        )
        .expect("valid slow direct profile");

        // Hosts 0 (publisher/editor) and 1 are replication volunteers; host 2 is
        // an isolated cold reader (`reader_initial_cache = "empty"`, not a
        // volunteer) that performs an unrelated remote read of leaf 1 right
        // inside host-0 -> host-1 edit[0] propagation of leaf 0.
        let build_manifest = |workload_json: &str| {
            ScenarioManifest::parse_str(&format!(
                r#"{{
                    "schema_version": 1,
                    "name": "edit-concurrent-read-isolation",
                    "windows": {{
                        "warmup_ms": 3000,
                        "measurement_ms": 15000,
                        "read_timeout_ms": 6000
                    }},
                    "hosts": {{
                        "count": 3,
                        "storage_budget_bytes": 10485760,
                        "reader_initial_cache": "empty",
                        "peer_order": "seeded_shuffle",
                        "request_timeout_ms": 3000,
                        "max_retries_per_peer": 1
                    }},
                    "dag": {{
                        "depth": 1,
                        "fan_out": 2,
                        "leaf_bytes": 16384,
                        "publish_mode": "public",
                        "pin_published_roots": true,
                        "publisher_hosts": [0]
                    }},
                    "replication": {{
                        "k_target": 2,
                        "reconcile_interval_ms": 2000,
                        "initial_jitter_max_ms": 100,
                        "wake_jitter_max_ms": 50,
                        "warmup_convergence_ms": 3000,
                        "volunteer_hosts": [0, 1]
                    }},
                    "edits": [{{
                        "at_ms": 5000,
                        "convergence_deadline_ms": 8000,
                        "editor_host": 0,
                        "leaf_index": 0,
                        "mutation": "in_place",
                        "pin_new_root": true,
                        "announce": true,
                        "allow_concurrent_reads": true
                    }}]{workload_json}
                }}"#
            ))
            .expect("valid manifest")
        };

        let quiet_manifest = build_manifest("");
        let overlap_manifest = build_manifest(
            r#",
            "workload": {
                "requests": [{ "at_ms": 5050, "reader_host": 2, "leaf_index": 1 }]
            }"#,
        );

        let quiet = run_single_seed(&quiet_manifest, &slow_profile, 7701).expect("quiet run");
        let overlap = run_single_seed(&overlap_manifest, &slow_profile, 7701).expect("overlap run");

        assert!(quiet.safety.all_passed());
        assert!(overlap.safety.all_passed());

        // Confirm the overlapping remote read completed during the edit window
        // and transmitted > 16 KiB of real remote reader wire bytes on the community.
        assert_eq!(overlap.opening_speed.completed_remote_reads, 1);
        assert!(
            overlap.opening_speed.total_honest_read_wire_bytes > 16_384,
            "expected > 16 KiB remote read wire traffic, got {}",
            overlap.opening_speed.total_honest_read_wire_bytes
        );
        assert!(
            overlap.total_honest_tx_bytes > quiet.total_honest_tx_bytes + 16_384,
            "total honest tx must reflect the overlapping reader response (> 16 KiB)"
        );

        // Confirm edit converged and occurred strictly overlapping the read at 5050ms.
        let q_edit = &quiet.stage2.edits[0];
        let o_edit = &overlap.stage2.edits[0];
        assert!(q_edit.converged && o_edit.converged);
        let o_prop_end = o_edit.t_propagated_ns.expect("propagated timestamp");
        assert!(
            o_prop_end > 5_050_000_000,
            "edit propagation ({o_prop_end}ns) must overlap the 5050ms remote read"
        );

        // Edit-window byte accounting MUST exclude unrelated reader traffic
        // (both reader request tx and honest responder response tx) while
        // retaining normal control and edit payload traffic.
        let q_ec = quiet.edit_cost.as_ref().expect("quiet edit cost");
        let o_ec = overlap.edit_cost.as_ref().expect("overlap edit cost");
        assert!(o_edit.window_wire.control_tx_bytes > 0);
        assert!(o_edit.window_wire.payload_tx_bytes > 0);
        assert_eq!(
            o_ec.bytes_sent_per_edit_p50, q_ec.bytes_sent_per_edit_p50,
            "overlapping unrelated remote read must not contaminate bytes_sent_per_edit_p50"
        );
        assert_eq!(
            o_edit.bytes_sent_per_edit, q_edit.bytes_sent_per_edit,
            "overlapping unrelated remote read must not contaminate EditWindowTelemetry bytes_sent_per_edit"
        );
    }
}
