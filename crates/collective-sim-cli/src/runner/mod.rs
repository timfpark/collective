//! Composition root wiring real `collective-host::Host` instances into
//! `collective-sim::Simulator` capabilities, executing Stage 1 and Stage 2
//! scenarios, and collecting exact ADR 0008 measurements and safety invariants.

mod lifecycle;
#[cfg(test)]
mod tests;
mod wire;
mod workload;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use collective_host::{
    DraftAccessGrantResolver, Host, HostCapabilities, HostConfig as CoreHostConfig, OP_GET_OBJECT,
    ReplicationConfig, ReplicationError,
};
use collective_object::{Cid, ObjectKey};
use collective_runtime::{CancellationToken, DeterministicRngExt, InstantNs, TaskGroup};
use collective_sim::{
    HostConfig as SimHostConfig, HostId, HostState, SimConfig, SimError, SimLocalStore,
    SimPeerTransport, Simulator,
};
use collective_storage::{LocalStore, LocalStoreError};
use collective_transport::{PeerId, PeerTransport};

use crate::config::{
    FixturePublishMode, HostilePeerPlacement, LinkProfileConfig, LoadedLinkProfile, LoadedScenario,
    ReaderInitialCache, ScenarioManifest,
};
use crate::experiment::Trial;
use crate::scorecard::{
    HonestHostStorageCheck, SIMULATOR_VERSION, ScorecardProvenance, ScorecardReport,
    SeedDurability, SeedEditCost, SeedHostingCost, SeedOpeningSpeed, SeedRunResult,
    SeedSafetyInvariants,
};
use crate::stage2::{
    SamplingLocalStore, Stage2Observer, WeakStage2Observer, fairness, pinned_evictions, replicas,
    storage,
};
use crate::suite::run_parallel_tasks;
use crate::traffic::{
    Origin, Probe, repair::absence::Diagnostic, repair::coordination::Race,
    repair::inventory::Catalog, resilience,
};

use self::lifecycle::{
    EditScheduleContext, schedule_departures, schedule_edition_retirements, schedule_edits,
    schedule_sleep_outages,
};
pub(crate) use self::lifecycle::{Isolation, calendar};
pub(crate) use self::wire::during;
pub(crate) use self::wire::{AttemptScopedTransport, WithWireCounter};
use self::workload::{
    CompletedReadEvent, OpeningSpeedAccumulator, ReaderScheduleContext, drain_completed_reads,
    publish_initial_dataset, schedule_reader_workload,
};
pub(crate) use self::workload::{ReadReceipt, seeded_requests};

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

/// Run `scenario` under `profile` across all `seeds` sequentially and
/// aggregate the ADR 0008 [`ScorecardReport`].
#[allow(dead_code)]
pub fn run_scenario(
    scenario: &LoadedScenario,
    profile: &LoadedLinkProfile,
    seeds: &[u64],
    seed_set_id: Option<&str>,
) -> Result<ScorecardReport, RunError> {
    run_scenario_with_jobs(scenario, profile, seeds, seed_set_id, 1)
}

/// Run `scenario` under `profile` across all `seeds` using up to `jobs`
/// worker threads while assembling results in exact canonical `seeds` order.
pub fn run_scenario_with_jobs(
    scenario: &LoadedScenario,
    profile: &LoadedLinkProfile,
    seeds: &[u64],
    seed_set_id: Option<&str>,
    jobs: usize,
) -> Result<ScorecardReport, RunError> {
    scenario
        .manifest
        .validate_against_profile(&profile.config)
        .map_err(|err| RunError::new(format!("scenario/profile mismatch: {err}")))?;

    let seed_results = run_parallel_tasks(seeds.len(), jobs, |idx| {
        run_single_seed(&scenario.manifest, &profile.config, seeds[idx])
    })?;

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

/// Execute one deterministic simulation seed end-to-end.
///
/// Keep scenario randomness separate from each host's streams. Initial
/// publication uses `access-envelope-keys` in honest-host order when needed
/// and `dag-workload-gen` for DAG sizes. Seeded sharing derives its own
/// `dag-sharing-gen` child without consuming size draws.
///
/// Register sleep/wake (`sleep-outages`), departures (`departures`), edits
/// (`edit-schedule`), retirements, then reads (`workload-schedule`). Stream
/// labels isolate random draws, but registration order breaks ties in strict
/// mode and orders the choices for seeded tie-breaking in chaos mode.
/// Within the read stream, periodic selection precedes random requests.
///
/// Snapshot before events at `t_warm`, drain each inclusive repair deadline,
/// and settle tail cancellations at `t_end`. Take the trace fingerprint then,
/// before shutdown or end-of-run store verification can add events.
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
        None,
        #[cfg(test)]
        false,
    )
}

struct HostileHostInstance {
    host_id: HostId,
    peer_id: PeerId,
    group_index: usize,
    include_in_known_peers: bool,
}

pub(crate) struct RepairCapture<'a> {
    pub traffic: &'a Probe,
    pub replicas: &'a mut replicas::Report,
    pub storage: &'a mut storage::Report,
}

pub(crate) enum Experiment<'a> {
    Shards(&'a Trial),
    Replicas(&'a mut replicas::Report),
    Storage(&'a mut storage::Report),
    Traffic(&'a Probe),
    Hosting {
        traffic: &'a Probe,
        storage: &'a mut storage::Report,
    },
    Repairs {
        capture: Option<RepairCapture<'a>>,
        isolation: Option<Isolation>,
        diagnostic: Option<&'a Diagnostic>,
        race: Option<&'a Race>,
        catalog: Option<&'a Catalog>,
    },
    Fairness(&'a mut Option<fairness::Report>),
    Resilience(&'a mut resilience::Capture),
}

pub(super) fn run_single_seed_inner(
    manifest: &ScenarioManifest,
    profile: &LinkProfileConfig,
    seed: u64,
    observer_weak_out: Option<&mut Option<WeakStage2Observer>>,
    experiment: Option<Experiment<'_>>,
    #[cfg(test)] force_noop_edit: bool,
) -> Result<SeedRunResult, RunError> {
    let (isolation, diagnostic, race, catalog) = match &experiment {
        Some(Experiment::Repairs {
            isolation,
            diagnostic,
            race,
            catalog,
            ..
        }) => (*isolation, *diagnostic, *race, *catalog),
        _ => (None, None, None, None),
    };
    let mut service = None;
    let (trial, replica_report, storage_report, traffic, fairness_report) = match experiment {
        Some(Experiment::Shards(trial)) => (Some(trial), None, None, None, None),
        Some(Experiment::Replicas(report)) => (None, Some(report), None, None, None),
        Some(Experiment::Storage(report)) => (None, None, Some(report), None, None),
        Some(Experiment::Traffic(probe)) => (None, None, None, Some(probe), None),
        Some(Experiment::Hosting { traffic, storage }) => {
            (None, None, Some(storage), Some(traffic), None)
        }
        Some(Experiment::Repairs {
            capture:
                Some(RepairCapture {
                    traffic,
                    replicas,
                    storage,
                }),
            ..
        }) => (None, Some(replicas), Some(storage), Some(traffic), None),
        Some(Experiment::Fairness(report)) => (None, None, None, None, Some(report)),
        Some(Experiment::Resilience(capture)) => {
            service = Some(&mut capture.service);
            (
                None,
                None,
                None,
                Some(&capture.traffic),
                Some(&mut capture.load),
            )
        }
        Some(Experiment::Repairs { capture: None, .. }) | None => (None, None, None, None, None),
    };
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
            .resolve_cohort_with_overrides(
                spec.cohort.as_deref(),
                spec.reachability_override,
                &spec.link_overrides,
            )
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
        .filter(|r| r.enabled && trial.is_none())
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
    if let Some(probe) = traffic {
        observer.watch_traffic(probe.clone());
    }
    if let Some(reference) = diagnostic {
        observer.enable_diagnostic(reference.clone());
    }
    if let Some(slot) = observer_weak_out {
        *slot = Some(observer.downgrade());
    }
    if replica_report.is_some() {
        observer.observe_replicas(replicas::Timeline::new(&sim, manifest)?);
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
        let mut transport = AttemptScopedTransport::new(ctx.transport().clone());
        if replica_report.is_some() && ctx.host_id() == replicas::OBSERVER {
            transport.observe_gets(observer.downgrade(), sim.clock());
        }
        if let Some(probe) = traffic {
            transport = transport.with_monitor(probe.monitor(
                ctx.clock().clone(),
                replication_participating.contains(&spec.index),
            ));
        }
        let scoped_transport: Arc<dyn PeerTransport> = Arc::new(transport);
        let scoped_transport = match catalog {
            Some(c) => c.client(ctx, &ordered_known_peers, scoped_transport, traffic),
            None => scoped_transport,
        };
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

        let cpu = catalog.filter(|_| traffic.is_none());
        let caps = HostCapabilities::new(
            ctx.clock_arc(),
            ctx.rng_source_arc(),
            cpu.map_or_else(
                || ctx.tasks().child_group(),
                |c| c.tasks(spec.index, ctx.tasks()),
            ),
            Arc::clone(&scoped_transport),
            sampled_store,
        );
        let mut host = Host::new(host_cfg, caps);
        if let Some(reference) = diagnostic
            && replication_participating.contains(&spec.index)
            && !host.set_diagnostic_deferral(reference.gate(ctx.clock().clone()))
        {
            return Err(RunError::new("replication started before diagnostic trial"));
        }
        if let Some(probe) = traffic
            && let Some(sink) = probe.replication_sink(ctx.host_id(), ctx.clock().clone())
            && !host.observe_replication(sink)
        {
            return Err(RunError::new("replication started before observation"));
        }
        let (host, handler) = if let Some(trial) = trial {
            trial.wire_host(host, ctx.store(), scoped_transport)
        } else if let Some(race) = race {
            let handler = race.wire_host(&mut host, ctx, scoped_transport)?;
            (host, handler)
        } else {
            let handler = host.peer_handler();
            (host, handler)
        };
        let handler = match catalog {
            Some(c) => c.server(host.known_peers(), handler),
            None => handler,
        };
        let handler = match cpu {
            Some(c) => c.handler(spec.index, handler),
            None => handler,
        };
        let host = Arc::new(host);
        if !ctx.register_handler(handler) {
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
    if storage_report.is_some() {
        observer.observe_storage(manifest, &honest_hosts)?;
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

    let (mut initial_edition, collection_truth) = publish_initial_dataset(
        manifest,
        &mut sim,
        0,
        &primary_pub,
        &primary_store,
        envelope_recipient_keys.as_ref(),
        envelope_resolvers.as_ref(),
    )?;

    let mut root_cids_to_pin = initial_edition.all_root_cids();
    let advertised_initial_root = initial_edition.advertised_root_cid().clone();
    let mut advertised = vec![advertised_initial_root.clone()];
    let mut retained = Vec::new();
    if let Some(catalog) = catalog {
        let leaves = manifest
            .dag()
            .ok_or_else(|| RunError::new("catalog requires DAGs"))?
            .leaf_count;
        for slot in 1..catalog.roots {
            let (mut edition, _) = publish_initial_dataset(
                manifest,
                &mut sim,
                slot * leaves,
                &primary_pub,
                &primary_store,
                None,
                None,
            )?;
            edition.edition_index = retained.len();
            advertised.push(edition.advertised_root_cid().clone());
            root_cids_to_pin.extend(edition.all_root_cids());
            retained.push(edition);
        }
    }
    if let Some(race) = race {
        race.install(&mut sim, &advertised_initial_root);
    }

    seed_initial_hosts(
        manifest,
        &mut sim,
        primary_pub_idx,
        &primary_store,
        &holder_indices,
        &honest_ids,
        &honest_hosts,
        &hostile_instances,
        &replication_participating,
        &root_cids_to_pin,
        &advertised,
    )?;

    // Record initial edition, initial durable storage sample, and initially
    // pinned CIDs/objects across honest hosts at t = 0.
    if retained.is_empty() {
        observer.register_initial_edition(initial_edition, 0);
    } else {
        // Keep the same active tree and read/edit targets as the one-root fixture.
        initial_edition.edition_index = retained.len();
        retained.push(initial_edition);
        observer.register_initial_catalog(retained, 0);
    }
    observer.record_initial_pins();
    if fairness_report.is_some() {
        observer.observe_fairness(&sim, manifest, profile, &replication_participating)?;
    }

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
    if let Some(catalog) = catalog {
        catalog.schedule(&mut sim, &honest_hosts, &fatal_error)?;
    }
    let placement = trial
        .map(|trial| {
            trial.start(
                manifest,
                &root_cids_to_pin,
                &honest_hosts,
                &observer,
                &fatal_error,
                &mut sim,
            )
        })
        .transpose()?;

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
            match wire::during(Origin::Initial, pub_host.announce_root(&root_cid)).await {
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

    // Schedule Stage 2 lifecycle events and reader workload in exact
    // RNG-substream and event-registration order.
    schedule_sleep_outages(
        manifest,
        &honest_ids,
        primary_pub_idx,
        t_end_ns,
        &observer,
        &sleep_tokens,
        placement.as_ref(),
        &mut sim,
    )?;

    if let Some(cut) = isolation {
        cut.schedule(&mut sim, &observer, &fatal_error)?;
    }

    let departure_deadlines = schedule_departures(
        manifest,
        &honest_ids,
        primary_pub_idx,
        effective_k_target,
        &observer,
        &departed_tokens,
        &fatal_error,
        placement.as_ref(),
        &mut sim,
    )?;

    if let Some(audit) = &service {
        audit.schedule(&mut sim, manifest, &fatal_error)?;
    }

    schedule_edits(
        EditScheduleContext {
            manifest,
            honest_ids: &honest_ids,
            honest_hosts: &honest_hosts,
            honest_task_groups: &honest_task_groups,
            replication_participating: &replication_participating,
            placement: placement.clone(),
            effective_k_target,
            envelope_recipient_keys: envelope_recipient_keys.as_ref(),
            observer: &observer,
            fatal_error: &fatal_error,
            active_reads: &active_reads,
            tail_cancel: &tail_cancel,
            #[cfg(test)]
            force_noop_edit,
        },
        &mut sim,
    )?;

    schedule_edition_retirements(
        manifest,
        &honest_ids,
        &honest_hosts,
        t_end_ns,
        &observer,
        &fatal_error,
        placement.as_ref(),
        &mut sim,
    )?;

    let completed_queue: Arc<Mutex<VecDeque<CompletedReadEvent>>> =
        Arc::new(Mutex::new(VecDeque::new()));
    let accumulator = Arc::new(Mutex::new(OpeningSpeedAccumulator {
        receipts: service.is_some().then(Vec::new),
        ..OpeningSpeedAccumulator::default()
    }));

    let (excluded_warmup_attempts, excluded_tail_attempts) = schedule_reader_workload(
        ReaderScheduleContext {
            manifest,
            honest_ids: &honest_ids,
            honest_hosts: &honest_hosts,
            honest_task_groups: &honest_task_groups,
            collection_truth,
            observer: &observer,
            envelope_resolvers: envelope_resolvers.as_ref(),
            completed_queue: &completed_queue,
            accumulator: &accumulator,
            active_reads: &active_reads,
            fatal_error: &fatal_error,
            tail_cancel: &tail_cancel,
            departed_tokens: &departed_tokens,
            sleep_tokens: &sleep_tokens,
            has_lifecycle_events,
            t_end_ns,
        },
        &mut sim,
    )?;

    // Finalize any repair horizons strictly before t_warm after draining all
    // events at each inclusive deadline, then stop strictly before t_warm to
    // capture exact [t_warm, t_end] wire & storage boundary snapshots without
    // perturbing events, tie-breaking, or traces.
    let finalize_waves_at = |deadline_ns: u64, dep_indices: &[usize]| {
        for &dep_idx in dep_indices {
            if let Some(plan) = &placement
                && let Err(error) = plan.checkpoint(Some(dep_idx))
            {
                record_fatal(&fatal_error, error);
            }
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
    if let Some(catalog) = catalog
        && traffic.is_some()
    {
        catalog.snapshot(&honest_hosts);
    }
    if fairness_report.is_some() {
        observer.begin_fairness_window(&mut sim)?;
    }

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
    if let Some(report) = replica_report {
        *report = observer.take_replica_report()?;
    }
    if let Some(report) = storage_report {
        *report = observer.take_storage_report()?;
    }
    if let Some(report) = fairness_report {
        *report = Some(observer.take_fairness_report(&mut sim, &stage2)?);
    }
    if let Some(audit) = service {
        let receipts = accumulator
            .lock()
            .expect("accumulator lock poisoned")
            .receipts
            .take()
            .ok_or_else(|| RunError::new("missing read observations"))?;
        audit.finish(&sim, &stage2, receipts)?;
    }

    // Aggregate total honest network telemetry across all honest hosts
    // (including traffic incurred before any host departed).
    if let Some(trial) = trial {
        if let Some(plan) = &placement {
            plan.checkpoint(None)?;
        }
        trial.capture(&sim, &honest_ids)?;
    }
    if let Some(probe) = traffic {
        probe.freeze(sim.network_telemetry());
    }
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

    let safety = verify_safety_invariants(
        &mut sim,
        &honest_ids,
        &observer,
        acc.corrupt_accepted_from_reads,
    )?;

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

    let edit_cost = if trial.is_none() && manifest.has_stage2_edit_cost() {
        Some(
            SeedEditCost::from_edits(&stage2.edits)
                .map_err(|err| RunError::new(err.to_string()))?,
        )
    } else {
        None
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

#[allow(clippy::too_many_arguments)]
fn seed_initial_hosts(
    manifest: &ScenarioManifest,
    sim: &mut Simulator,
    primary_pub_idx: usize,
    primary_store: &SimLocalStore,
    holder_indices: &BTreeSet<usize>,
    honest_ids: &[HostId],
    honest_hosts: &[Arc<Host>],
    hostile_instances: &[HostileHostInstance],
    replication_participating: &BTreeSet<usize>,
    root_cids_to_pin: &[Cid],
    advertised_initial_roots: &[Cid],
) -> Result<(), RunError> {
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

    // Seed any additional honest initial holders (extra publishers / replicas).
    for &holder_idx in holder_indices {
        if holder_idx == primary_pub_idx {
            continue;
        }
        let store = sim.host_store(honest_ids[holder_idx])?;
        let objects = published_objects.clone();
        let pins = if manifest.dataset.pin_published_roots() {
            root_cids_to_pin.to_vec()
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
            && !advertised_initial_roots
                .iter()
                .all(|root| honest_hosts[holder_idx].track_root(root.clone()))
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
    for inst in hostile_instances {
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

    Ok(())
}

pub(crate) fn verify_safety_invariants(
    sim: &mut Simulator,
    honest_ids: &[HostId],
    observer: &Stage2Observer,
    corrupt_accepted_from_reads: u64,
) -> Result<SeedSafetyInvariants, RunError> {
    let (dep_corrupt, dep_budget, dep_pinned, dep_max_durable) = observer.departed_safety_tallies();
    let mut corrupt_accepted_count = corrupt_accepted_from_reads.saturating_add(dep_corrupt);
    let mut storage_budget_violations = dep_budget;
    let mut pinned_eviction_count = dep_pinned;
    let mut max_honest_durable_bytes = dep_max_durable;
    let mut honest_host_checks = Vec::with_capacity(honest_ids.len());

    for &host_id in honest_ids {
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

        let live_cids = store.live_object_cids();
        let (expected_pins, expected_present) = observer.expected_pins_for(host_id);
        let host_pinned_evictions =
            pinned_evictions(&store, &live_cids, &expected_pins, Some(&expected_present));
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

    Ok(SeedSafetyInvariants {
        corrupt_accepted_count,
        storage_budget_violations,
        pinned_eviction_count,
        max_honest_durable_bytes,
        honest_host_checks,
    })
}

pub(crate) fn record_fatal(slot: &Arc<Mutex<Option<RunError>>>, err: RunError) {
    let mut guard = slot.lock().expect("fatal error lock poisoned");
    if guard.is_none() {
        *guard = Some(err);
    }
}

pub(super) async fn seed_store_objects(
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
