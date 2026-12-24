//! Composition root wiring real `collective-host::Host` instances into
//! `collective-sim::Simulator` capabilities, executing Stage 1 library
//! scenarios, and collecting exact ADR 0008 measurements and safety invariants.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use collective_host::{
    BookDraft, CollectionDraft, DraftAccessGrantResolver, Host, HostCapabilities,
    HostConfig as CoreHostConfig, OP_GET_OBJECT, PublishAccessEnvelope, PublishOptions,
    PublishedCollection, ReadPageError, ReadTelemetry,
};
use collective_object::{Cid, ObjectKey, ObjectRef};
use collective_runtime::{
    BoxFuture, CancellationToken, Clock, DeterministicRng, DeterministicRngExt, DurationNs, Either,
    InstantNs, select_biased,
};
use collective_sim::{HostConfig as SimHostConfig, HostId, SimConfig, SimError, Simulator};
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
use crate::scorecard::{
    HonestHostStorageCheck, SIMULATOR_VERSION, ScorecardProvenance, ScorecardReport,
    SeedOpeningSpeed, SeedRunResult, SeedSafetyInvariants,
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

fn default_seed_set_id(seeds: &[u64]) -> String {
    match (seeds.first(), seeds.last()) {
        (Some(first), Some(_)) if seeds.len() == 1 => format!("seed-{first}"),
        (Some(first), Some(last)) => format!("seeds-{first}-{last}-n{}", seeds.len()),
        _ => "empty".to_owned(),
    }
}

// ---------------------------------------------------------------------------
// Zero-perturbation outbound PeerTransport meter (fallback outbound wire
// bytes for dual reader+server hosts)
// ---------------------------------------------------------------------------

struct OutboundMeter {
    wire_bytes: AtomicU64,
}

impl OutboundMeter {
    const fn new() -> Self {
        Self {
            wire_bytes: AtomicU64::new(0),
        }
    }

    fn wire_bytes(&self) -> u64 {
        self.wire_bytes.load(Ordering::Relaxed)
    }
}

struct MeteredPeerTransport {
    inner: Arc<dyn PeerTransport>,
    meter: Arc<OutboundMeter>,
}

impl MeteredPeerTransport {
    fn new(inner: Arc<dyn PeerTransport>, meter: Arc<OutboundMeter>) -> Self {
        Self { inner, meter }
    }
}

impl PeerTransport for MeteredPeerTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        let req_len = payload.len() as u64;
        Box::pin(async move {
            let result = self.inner.request(peer, op, payload, opts).await;
            let bytes = match &result {
                Ok(resp) => req_len.saturating_add(resp.len() as u64),
                Err(
                    TransportError::NotFound
                    | TransportError::Rejected
                    | TransportError::TimedOut
                    | TransportError::MalformedResponse,
                ) => req_len,
                Err(
                    TransportError::Unreachable
                    | TransportError::Overloaded
                    | TransportError::Cancelled,
                ) => 0,
            };
            self.meter.wire_bytes.fetch_add(bytes, Ordering::Relaxed);
            result
        })
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        let req_len = payload.len() as u64;
        Box::pin(async move {
            let result = self.inner.open_stream(peer, op, payload, opts).await;
            if result.is_ok() {
                self.meter.wire_bytes.fetch_add(req_len, Ordering::Relaxed);
            }
            result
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
        corrupt_rejections: u64,
        local_corrupt: bool,
    },
}

#[derive(Clone, Debug)]
struct CompletedReadEvent {
    host_id: HostId,
    eligible: bool,
    ttfp_ns: u64,
    metered_wire_now: u64,
    outcome: ReadAttemptOutcome,
}

#[derive(Clone, Copy, Debug, Default)]
struct HostWireSpanTracker {
    active_eligible: usize,
    active_ineligible: usize,
    span_mixed: bool,
    span_start_sim_wire: u64,
    span_start_metered_wire: u64,
    span_start_requests_received: u64,
}

impl HostWireSpanTracker {
    fn on_start(
        &mut self,
        eligible: bool,
        sim_wire_now: u64,
        metered_wire_now: u64,
        requests_received_now: u64,
    ) {
        if eligible {
            if self.active_eligible == 0 {
                self.span_start_sim_wire = sim_wire_now;
                self.span_start_metered_wire = metered_wire_now;
                self.span_start_requests_received = requests_received_now;
                self.span_mixed = self.active_ineligible > 0 || requests_received_now > 0;
            }
            self.active_eligible += 1;
        } else {
            if self.active_eligible > 0 {
                self.span_mixed = true;
            }
            self.active_ineligible += 1;
        }
    }

    fn on_finish(
        &mut self,
        eligible: bool,
        metered_wire_now: u64,
        sim_wire_now: u64,
        requests_received_now: u64,
    ) -> u64 {
        if eligible {
            self.active_eligible = self.active_eligible.saturating_sub(1);
            if requests_received_now > 0
                || requests_received_now != self.span_start_requests_received
            {
                self.span_mixed = true;
            }
            if self.active_eligible == 0 {
                let bytes = if self.span_mixed {
                    metered_wire_now.saturating_sub(self.span_start_metered_wire)
                } else {
                    sim_wire_now.saturating_sub(self.span_start_sim_wire)
                };
                self.span_mixed = false;
                bytes
            } else {
                0
            }
        } else {
            self.active_ineligible = self.active_ineligible.saturating_sub(1);
            0
        }
    }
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
    pending_eligible_reads: usize,
}

fn drain_completed_reads(
    sim: &Simulator,
    completed_queue: &Arc<Mutex<VecDeque<CompletedReadEvent>>>,
    trackers: &mut BTreeMap<HostId, HostWireSpanTracker>,
    acc: &mut OpeningSpeedAccumulator,
) {
    let drained: Vec<CompletedReadEvent> = {
        let mut q = completed_queue
            .lock()
            .expect("completed read queue lock poisoned");
        q.drain(..).collect()
    };

    for ev in drained {
        let tel = sim.host_network_telemetry(ev.host_id).unwrap_or_default();
        let tracker = trackers.entry(ev.host_id).or_default();
        let wire_bytes = tracker.on_finish(
            ev.eligible,
            ev.metered_wire_now,
            tel.total_wire_bytes(),
            tel.requests_received,
        );

        if !ev.eligible {
            continue;
        }

        acc.pending_eligible_reads = acc.pending_eligible_reads.saturating_sub(1);
        acc.total_honest_read_wire_bytes =
            acc.total_honest_read_wire_bytes.saturating_add(wire_bytes);

        match ev.outcome {
            ReadAttemptOutcome::Verified {
                plaintext_bytes,
                remote_fetches,
                content_matches_truth,
                cids_match_truth,
                corrupt_rejections,
            } => {
                acc.corrupt_rejections = acc.corrupt_rejections.saturating_add(corrupt_rejections);
                if !content_matches_truth || !cids_match_truth {
                    acc.corrupt_accepted_from_reads =
                        acc.corrupt_accepted_from_reads.saturating_add(1);
                } else {
                    acc.verified_complete_reads = acc.verified_complete_reads.saturating_add(1);
                    acc.ttfp_samples_ns.push(ev.ttfp_ns);
                    if remote_fetches > 0 {
                        acc.completed_remote_reads = acc.completed_remote_reads.saturating_add(1);
                        acc.verified_useful_read_bytes = acc
                            .verified_useful_read_bytes
                            .saturating_add(plaintext_bytes);
                    } else {
                        acc.local_only_reads = acc.local_only_reads.saturating_add(1);
                    }
                }
            }
            ReadAttemptOutcome::Failed {
                corrupt_rejections,
                local_corrupt,
            } => {
                acc.corrupt_rejections = acc.corrupt_rejections.saturating_add(corrupt_rejections);
                if local_corrupt {
                    acc.corrupt_accepted_from_reads =
                        acc.corrupt_accepted_from_reads.saturating_add(1);
                }
            }
        }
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
        resolvers: BTreeMap<usize, Arc<DraftAccessGrantResolver>>,
    },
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
    let mut honest_meters: Vec<Arc<OutboundMeter>> = Vec::with_capacity(honest_count);
    for (spec, ctx) in manifest
        .hosts
        .honest_hosts
        .iter()
        .zip(honest_contexts.iter())
    {
        let meter = Arc::new(OutboundMeter::new());
        let metered_transport: Arc<dyn PeerTransport> = Arc::new(MeteredPeerTransport::new(
            ctx.transport_arc(),
            Arc::clone(&meter),
        ));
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
            metered_transport,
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
        honest_meters.push(meter);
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
            PublishOptions::public()
                .with_page_compression(manifest.collection.page_compression)
                .with_pin_roots(manifest.collection.pin_published_roots),
            None,
        ),
        FixturePublishMode::Keyed => (
            PublishOptions::keyed()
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
                PublishOptions::keyed_with_envelope(spec)
                    .with_page_compression(manifest.collection.page_compression)
                    .with_pin_roots(manifest.collection.pin_published_roots),
                Some(resolvers),
            )
        }
    };

    let draft_for_pub = fixture.draft.clone();
    let published: PublishedCollection = sim
        .block_on(async move {
            primary_pub
                .publish_collection(&draft_for_pub, &publish_options)
                .await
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
            resolvers,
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
    let trackers: Arc<Mutex<BTreeMap<HostId, HostWireSpanTracker>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let accumulator = Arc::new(Mutex::new(OpeningSpeedAccumulator::default()));
    let tail_cancel = CancellationToken::new();

    let t_read_max = manifest.windows.read_timeout;
    let t_end_ns = manifest.windows.t_end_ns();

    for item in scheduled_reads {
        let reader_host_id = honest_ids[item.reader_index];
        let reader_host = Arc::clone(&honest_hosts[item.reader_index]);
        let reader_meter = Arc::clone(&honest_meters[item.reader_index]);
        let root_handle = read_root.clone();
        let expected_pages = Arc::clone(&expected_pages);
        let expected_root_cid = expected_root_cid.clone();
        let expected_book_cids = Arc::clone(&expected_book_cids);
        let expected_page_cids = Arc::clone(&expected_page_cids);
        let completed_queue = Arc::clone(&completed_queue);
        let trackers = Arc::clone(&trackers);
        let accumulator = Arc::clone(&accumulator);
        let tail_cancel_child = tail_cancel.child_token();

        sim.schedule_action_at(InstantNs::from_nanos(item.at_ns), move |sim| {
            let tel_before = sim
                .host_network_telemetry(reader_host_id)
                .unwrap_or_default();
            {
                let mut map = trackers.lock().expect("wire tracker lock poisoned");
                map.entry(reader_host_id).or_default().on_start(
                    item.eligible,
                    tel_before.total_wire_bytes(),
                    reader_meter.wire_bytes(),
                    tel_before.requests_received,
                );
            }
            if item.eligible {
                let mut acc = accumulator.lock().expect("accumulator lock poisoned");
                acc.eligible_read_attempts = acc.eligible_read_attempts.saturating_add(1);
                acc.pending_eligible_reads = acc.pending_eligible_reads.saturating_add(1);
            }

            let book_title = item.book;
            let page_num = item.page;
            let eligible = item.eligible;
            let reader_idx = item.reader_index;

            let _ = sim.spawn_scenario(async move {
                let clock = Arc::clone(reader_host.clock());
                let start_ns = clock.now().as_nanos();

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

                let read_result = match &root_handle {
                    ReadRootHandle::Direct(root_ref) => {
                        let mut read_fut = pin!(reader_host.read_page_with_cancel(
                            root_ref,
                            &book_title,
                            page_num,
                            read_cancel.clone(),
                        ));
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
                    ReadRootHandle::ViaEnvelope {
                        envelope_cid,
                        resolvers,
                    } => {
                        let resolver = Arc::clone(
                            resolvers
                                .get(&reader_idx)
                                .expect("honest reader must have access envelope resolver"),
                        );
                        let mut read_fut = pin!(reader_host.read_page_via_envelope_with_cancel(
                            envelope_cid,
                            resolver.as_ref(),
                            &book_title,
                            page_num,
                            read_cancel.clone(),
                        ));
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
                let metered_wire_now = reader_meter.wire_bytes();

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
                            ReadPageError::LocalStore {
                                source: LocalStoreError::CorruptLocalData(_),
                                ..
                            }
                        );
                        ReadAttemptOutcome::Failed {
                            corrupt_rejections: telemetry.corrupt_rejections,
                            local_corrupt,
                        }
                    }
                };

                completed_queue
                    .lock()
                    .expect("completed read queue lock poisoned")
                    .push_back(CompletedReadEvent {
                        host_id: reader_host_id,
                        eligible,
                        ttfp_ns,
                        metered_wire_now,
                        outcome,
                    });
            });
        })?;
    }

    // Step simulation up to t_end, draining completed reads immediately on the
    // step they finish to snapshot exact SimPeerTransport wire telemetry.
    let t_end = InstantNs::from_nanos(t_end_ns);
    while let Some(next_time) = sim.next_event_time() {
        if next_time > t_end {
            break;
        }
        if !sim.step()? {
            break;
        }
        let mut tracker_map = trackers.lock().expect("wire tracker lock poisoned");
        let mut acc = accumulator.lock().expect("accumulator lock poisoned");
        drain_completed_reads(&sim, &completed_queue, &mut tracker_map, &mut acc);
    }

    sim.run_until(t_end)?;
    {
        let mut tracker_map = trackers.lock().expect("wire tracker lock poisoned");
        let mut acc = accumulator.lock().expect("accumulator lock poisoned");
        drain_completed_reads(&sim, &completed_queue, &mut tracker_map, &mut acc);
    }

    // Cancel any tail-ineligible reads still in flight at t_end and settle.
    tail_cancel.cancel();
    sim.run_until_stalled()?;
    {
        let mut tracker_map = trackers.lock().expect("wire tracker lock poisoned");
        let mut acc = accumulator.lock().expect("accumulator lock poisoned");
        drain_completed_reads(&sim, &completed_queue, &mut tracker_map, &mut acc);
    }

    // Capture canonical trace fingerprint and event count at exact t_end.
    let trace_fingerprint = sim.trace_fingerprint().to_hex();
    let trace_events = sim.trace_len();

    // Keep hostile_hosts alive through the simulation run.
    drop(hostile_hosts);

    // Aggregate total honest network telemetry.
    let mut total_honest_tx_bytes = 0u64;
    let mut total_honest_rx_bytes = 0u64;
    for &host_id in &honest_ids {
        let tel = sim.host_network_telemetry(host_id)?;
        total_honest_tx_bytes = total_honest_tx_bytes.saturating_add(tel.tx_bytes);
        total_honest_rx_bytes = total_honest_rx_bytes.saturating_add(tel.rx_bytes);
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
