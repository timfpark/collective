//! Stage 2 lifecycle event scheduling and helpers: sleep/wake outages,
//! permanent departures and repair horizons, quiet-background DAG edits, and
//! edition retirements. The opt-in synthetic calendar has its own driver.

pub(crate) mod calendar;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use collective_host::{
    DagNode, DagNodeEdit, EditDiff, EditError, EditOptions, Host, PublishAccessEnvelope, ReadError,
    ReplicationError, RetireError, RetireOptions, decode_dag_node_for_ref,
};
use collective_object::{
    Cid, FormatPolicy, ObjectBounds, ObjectKey, ObjectRef, verify_and_decode_envelope,
};
use collective_runtime::{
    CancellationToken, ChaCha20Rng, Clock, DeterministicRng, DurationNs, Either, InstantNs,
    TaskGroup, select_biased,
};
use collective_sim::{HostId, HostState, SimLocalStore, Simulator};

use crate::config::{
    DagSpec, EditEventSpec, EditTargetSpec, HostSelectionSpec, ScenarioManifest, SleepOutageSpec,
};
use crate::dag_workload::{dag_leaves_under_prefix, mutate_dag_leaf_payload};
use crate::experiment::Placement;
use crate::stage2::{
    ActiveEdition, EditionRetirementTelemetry, LogicalLeafEntry, Stage2Observer,
    verified_durable_object,
};
use crate::traffic::Origin;

use super::wire::during;
use super::{RunError, record_fatal};

pub(super) const MAX_SLEEP_EVENTS: usize = 200_000;

pub(super) struct ScheduledSleepEvent {
    pub(super) at_ns: u64,
    pub(super) host_index: usize,
    pub(super) is_sleep: bool,
}

/// One supplemental network cut. The isolated disk and all its tasks
/// stay awake. Neither direction can carry a request or reply.
#[derive(Clone, Copy)]
pub(crate) struct Isolation {
    pub host: HostId,
    pub start_ns: u64,
    pub end_ns: u64,
}

impl Isolation {
    pub(super) fn schedule(
        self,
        sim: &mut Simulator,
        observer: &Stage2Observer,
        fatal: &Arc<Mutex<Option<RunError>>>,
    ) -> Result<(), RunError> {
        for (ns, cut) in [(self.start_ns, true), (self.end_ns, false)] {
            let obs = observer.clone();
            let fatal = Arc::clone(fatal);
            sim.schedule_action_at(InstantNs::from_nanos(ns), move |sim| {
                for other in sim.host_ids().into_iter().filter(|&id| id != self.host) {
                    let result = if cut {
                        sim.partition_hosts(self.host, other)
                    } else {
                        sim.heal_partition(self.host, other)
                    };
                    if let Err(err) = result {
                        record_fatal(&fatal, err.into());
                        return;
                    }
                }
                obs.on_isolation(cut.then_some(self.host), ns);
            })?;
        }
        Ok(())
    }
}

/// Schedule Stage 2 sleep/wake temporary outage actions on `sim`.
#[allow(clippy::too_many_arguments)]
pub(super) fn schedule_sleep_outages(
    manifest: &ScenarioManifest,
    honest_ids: &[HostId],
    primary_pub_idx: usize,
    t_end_ns: u64,
    observer: &Stage2Observer,
    sleep_tokens: &Arc<Mutex<BTreeMap<HostId, CancellationToken>>>,
    placement: Option<&Arc<Placement>>,
    sim: &mut Simulator,
) -> Result<(), RunError> {
    if manifest.sleep_outages.is_empty() {
        return Ok(());
    }
    let honest_count = honest_ids.len();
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
        let sleep_toks = Arc::clone(sleep_tokens);
        let placement = placement.cloned();
        sim.schedule_action_at(InstantNs::from_nanos(ev.at_ns), move |sim| {
            if ev.is_sleep {
                if sim.host_state(host_id) == Ok(HostState::Running)
                    && sim.sleep_host(host_id).is_ok()
                {
                    obs.on_host_slept(host_id, ev.at_ns);
                    if let Some(plan) = &placement {
                        plan.sleep_changed(ev.host_index, true);
                    }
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
                if let Some(plan) = &placement {
                    plan.sleep_changed(ev.host_index, false);
                }
            }
        })?;
    }
    Ok(())
}

/// Schedule Stage 2 permanent departures on `sim` and return the map of
/// inclusive repair horizon deadlines (`deadline_ns -> departure wave indices`).
#[allow(clippy::too_many_arguments)]
pub(super) fn schedule_departures(
    manifest: &ScenarioManifest,
    honest_ids: &[HostId],
    primary_pub_idx: usize,
    effective_k_target: usize,
    observer: &Stage2Observer,
    departed_tokens: &BTreeMap<HostId, CancellationToken>,
    fatal_error: &Arc<Mutex<Option<RunError>>>,
    placement: Option<&Arc<Placement>>,
    sim: &mut Simulator,
) -> Result<BTreeMap<u64, Vec<usize>>, RunError> {
    let mut departure_deadlines: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
    if manifest.departures.is_empty() {
        return Ok(departure_deadlines);
    }

    let honest_count = honest_ids.len();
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
        let fatal_dep = Arc::clone(fatal_error);
        let placement = placement.cloned();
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
            } else if let Some(placement) = placement
                && let Err(err) = placement.departed(dep_idx, &actually_departed, k_target_dep)
            {
                record_fatal(&fatal_dep, err);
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

    Ok(departure_deadlines)
}

pub(super) struct EditScheduleContext<'a> {
    pub(super) manifest: &'a ScenarioManifest,
    pub(super) honest_ids: &'a [HostId],
    pub(super) honest_hosts: &'a [Arc<Host>],
    pub(super) honest_task_groups: &'a [Arc<TaskGroup>],
    pub(super) replication_participating: &'a BTreeSet<usize>,
    pub(super) placement: Option<Arc<Placement>>,
    pub(super) effective_k_target: usize,
    pub(super) envelope_recipient_keys: Option<&'a Vec<ObjectKey>>,
    pub(super) observer: &'a Stage2Observer,
    pub(super) fatal_error: &'a Arc<Mutex<Option<RunError>>>,
    pub(super) active_reads: &'a Arc<AtomicUsize>,
    pub(super) tail_cancel: &'a CancellationToken,
    #[cfg(test)]
    pub(super) force_noop_edit: bool,
}

/// Schedule Stage 2 quiet-background DAG edits and convergence deadlines on `sim`.
pub(super) fn schedule_edits(
    ctx: EditScheduleContext<'_>,
    sim: &mut Simulator,
) -> Result<(), RunError> {
    if ctx.manifest.edits.is_empty() {
        return Ok(());
    }

    let dag_spec = ctx
        .manifest
        .dag()
        .expect("config validation guarantees edits require dag dataset")
        .clone();
    let mut edit_rng = sim.scenario_rng().derive_chacha("edit-schedule");
    let materialized_targets =
        materialize_edit_targets(&ctx.manifest.edits, &dag_spec, &mut edit_rng);

    struct PreparedScheduledEdit {
        edit_index: usize,
        spec: EditEventSpec,
        target_leaves: Vec<usize>,
        editor_id: HostId,
        editor_host: Arc<Host>,
        editor_store: SimLocalStore,
        editor_tasks: Arc<TaskGroup>,
        editor_participating: bool,
    }

    let mut prepared_edits = Vec::with_capacity(ctx.manifest.edits.len());
    for (edit_idx, (edit_spec, target_leaves)) in ctx
        .manifest
        .edits
        .iter()
        .zip(materialized_targets)
        .enumerate()
    {
        let editor_idx = edit_spec.editor_host;
        let editor_id = ctx.honest_ids[editor_idx];
        let editor_store = sim.host_store(editor_id)?;
        ctx.observer.register_scheduled_edit(
            edit_idx,
            edit_spec.at_ns,
            edit_spec.allow_concurrent_reads,
            editor_id,
            ctx.effective_k_target,
            target_leaves.clone(),
        );
        prepared_edits.push(PreparedScheduledEdit {
            edit_index: edit_idx,
            spec: edit_spec.clone(),
            target_leaves,
            editor_id,
            editor_host: Arc::clone(&ctx.honest_hosts[editor_idx]),
            editor_store,
            editor_tasks: Arc::clone(&ctx.honest_task_groups[editor_idx]),
            editor_participating: ctx.replication_participating.contains(&editor_idx),
        });
    }

    let sim_clock = sim.clock();
    let edit_end_cancel = ctx.tail_cancel.child_token();
    let leaf_compression = dag_spec.leaf_compression;
    let default_pin_roots = dag_spec.pin_published_roots;
    let recipient_keys_opt = ctx.envelope_recipient_keys.cloned();
    let obs_edits = ctx.observer.clone();
    let fatal_edits = Arc::clone(ctx.fatal_error);
    let active_reads_edits = Arc::clone(ctx.active_reads);
    let placement = ctx.placement;
    #[cfg(test)]
    let force_noop_edit = ctx.force_noop_edit;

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
                edit_opts = edit_opts
                    .with_access_envelope(PublishAccessEnvelope::for_draft_recipients(keys.clone()));
            }

            // Preparation phase (may await remote fetches when
            // allow_remote_fetch = true). ADR 0008 starts propagation
            // timing and wire measurement strictly at the local commit.
            let prepare = prepared
                .editor_host
                .edit_dag_nodes_with_cancel(
                    &prev_edition.root_ref,
                    dag_edits,
                    &edit_opts,
                    edit_end_cancel.child_token(),
                );
            let outcome = match during(Origin::Edit(edit_idx), prepare).await {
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
            if !edit_spec.allow_concurrent_reads && active_reads_edits.load(Ordering::SeqCst) > 0 {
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
                let fallback_prev =
                    (!mutated_set.contains(&leaf_idx)).then_some(entry.path_cids.as_slice());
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

            let new_member_cids =
                collect_visible_member_cids_from_observer(&obs_edits, outcome.root_ref.cid());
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

            let shard_index = match &placement {
                Some(plan) => match plan.prepare(editor_idx, &new_edition.all_root_cids(), Some(edit_idx)) {
                    Ok(index) => Some((plan, index)),
                    Err(err) => {
                        record_fatal(&fatal_edits, err);
                        return;
                    }
                },
                None => None,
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

            if let Some((placement, index)) = shard_index {
                if let Err(err) = placement.committed(editor_idx, index).await {
                    record_fatal(&fatal_edits, err);
                    return;
                }
            } else if prepared.editor_participating {
                if !prepared.editor_host.track_root(advertised_root.clone()) {
                    record_fatal(
                        &fatal_edits,
                        RunError::new(format!(
                            "scheduled edit[{edit_idx}]: failed to track new root on host-{editor_idx} (tracked root table full)"
                        )),
                    );
                    return;
                }
                obs_edits.on_root_tracked(commit_at_ns);
                if edit_spec.announce {
                    let announce_host = Arc::clone(&prepared.editor_host);
                    let announce_root_cid = advertised_root;
                    let fatal_announce = Arc::clone(&fatal_edits);
                    let _ = prepared.editor_tasks.spawn(async move {
                        let announce = announce_host.announce_root(&announce_root_cid);
                        match during(Origin::Edit(edit_idx), announce).await {
                            Ok(_)
                            | Err(ReplicationError::ShutDown | ReplicationError::Cancelled) => {}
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

    Ok(())
}

/// Schedule Stage 2 edition retirements and `U_corpus` grace-period drops on `sim`.
#[allow(clippy::too_many_arguments)]
pub(super) fn schedule_edition_retirements(
    manifest: &ScenarioManifest,
    honest_ids: &[HostId],
    honest_hosts: &[Arc<Host>],
    t_end_ns: u64,
    observer: &Stage2Observer,
    fatal_error: &Arc<Mutex<Option<RunError>>>,
    placement: Option<&Arc<Placement>>,
    sim: &mut Simulator,
) -> Result<(), RunError> {
    if manifest.edition_retirements.is_empty() {
        return Ok(());
    }

    let honest_count = honest_ids.len();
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
        let drop_at_ns = remove_from_u_corpus.then(|| t_retire_ns.saturating_add(grace_period_ns));

        let hosts_for_ret: Vec<(HostId, Arc<Host>)> = target_host_indices
            .iter()
            .map(|&i| (honest_ids[i], Arc::clone(&honest_hosts[i])))
            .collect();
        let obs_ret = observer.clone();
        let fatal_ret = Arc::clone(fatal_error);
        let placement = placement.cloned();

        sim.schedule_action_at(InstantNs::from_nanos(t_retire_ns), move |sim| {
            obs_ret.mark_edition_retired(edition_idx, t_retire_ns);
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
            if let Some(plan) = &placement {
                plan.retire(edition_idx);
            }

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
                let mut remaining_orphaned_objects: BTreeMap<(u64, Cid), u64> = BTreeMap::new();
                let mut deleted_objects: BTreeSet<(u64, Cid)> = BTreeSet::new();
                let mut shared_retained_objects: BTreeSet<(u64, Cid)> = BTreeSet::new();

                for (host_id, host, store) in running_targets {
                    let mut retained_roots = Vec::new();
                    for other_ed in &surviving_other_editions {
                        for other_root in other_ed.all_root_cids() {
                            if store.contains_durable_object(&other_root) {
                                retained_roots.push(other_root);
                            }
                        }
                    }
                    let retire_opts = RetireOptions::new().with_mode(mode).with_untrack_roots(untrack_root);
                    let retire_opts = if let Some(plan) = &placement {
                        // A shard holder need not have a complete surviving root.
                        retire_opts.with_retained_cids(plan.retained_cids(host_id.as_u64() as usize))
                    } else {
                        retire_opts.with_retained_roots(retained_roots)
                    };

                    match host.retire_roots(&retired_roots, &retire_opts).await {
                        Ok(outcome) => {
                            hosts_retired = hosts_retired.saturating_add(1);
                            total_objects_deleted = total_objects_deleted
                                .saturating_add(outcome.deleted_cids.len() as u64);
                            total_bytes_reclaimed =
                                total_bytes_reclaimed.saturating_add(outcome.reclaimed_bytes);
                            total_remaining_orphaned_bytes = total_remaining_orphaned_bytes
                                .saturating_add(outcome.remaining_orphaned_bytes);
                            let host_u64 = host_id.as_u64();
                            for cid in &outcome.deleted_cids {
                                deleted_objects.insert((host_u64, cid.clone()));
                            }
                            for cid in &outcome.shared_retained_cids {
                                shared_retained_objects.insert((host_u64, cid.clone()));
                            }
                            for cid in &outcome.remaining_orphaned_cids {
                                let raw_bytes = store
                                    .get_durable_object(cid)
                                    .map_or(0, |raw| raw.len() as u64);
                                remaining_orphaned_objects
                                    .insert((host_u64, cid.clone()), raw_bytes);
                            }
                            obs_ret.remove_expected_pins(host_id, &outcome.unpinned_roots);
                            if mode == collective_host::RetireMode::CollectUnreferenced
                                && let Some(plan) = &placement
                                && let Err(err) = plan.collect(host_id.as_u64() as usize, edition_idx).await
                            {
                                record_fatal(&fatal_ret, err);
                                return;
                            }
                        }
                        Err(RetireError::UnavailableRetainedObject { .. }) => {
                            hosts_deferred_incomplete = hosts_deferred_incomplete.saturating_add(1);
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
                    remaining_orphaned_objects,
                    deleted_objects,
                    shared_retained_objects,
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

    Ok(())
}

pub(super) fn validate_committed_edit_not_noop(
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

pub(super) fn select_hosts_from_spec(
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

pub(super) fn materialize_sleep_events(
    specs: &[SleepOutageSpec],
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
    for (host_index, intervals) in per_host_intervals {
        for (start, end) in merge_intervals(intervals) {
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

fn merge_intervals(mut intervals: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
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
    merged
}

pub(super) fn materialize_edit_targets(
    edits: &[EditEventSpec],
    dag: &DagSpec,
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

pub(super) fn resolve_dag_leaf_path(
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
            let (_, node) = decode_dag_node_for_ref(
                &current_ref,
                &raw,
                &bounds,
                policy,
            )
            .map_err(|e| {
                RunError::new(format!(
                    "internal error: failed to decode DAG ancestor {cur_cid} at depth {depth}: {e}"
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

pub(super) fn collect_visible_member_cids_from_observer(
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
