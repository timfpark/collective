//! Flushed-durable object verification, per-occurrence Merkle-path survival
//! evaluation, post-departure replica recovery replay, and retirement orphan
//! reconciliation (ADR 0002, ADR 0008).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use collective_object::{Cid, FormatPolicy, ObjectBounds, verify_and_decode_envelope};
use collective_sim::{HostId, SimLocalStore};

use super::observer::ActiveEdition;
use super::{
    EditionRetirementTelemetry, OccurrenceSurvivalReport, OccurrenceSurvivalStatus,
    ReplicaTimelinePoint,
};

#[derive(Clone, Debug)]
pub(super) struct TrackedReplicaSample {
    pub(super) at_ns: u64,
    pub(super) is_departure_event: bool,
    pub(super) surviving_honest_hosts: u64,
    pub(super) counts: BTreeMap<Cid, usize>,
}

/// Fold per-event retirement object dispositions chronologically by
/// `(t_retire_ns, retirement_index)` into the deduplicated set of outstanding
/// `(host_id, cid) -> raw_bytes` orphan objects, removing any objects
/// reclaimed or confirmed retained by later retirement events.
#[must_use]
pub fn fold_outstanding_orphaned_objects(
    events: &[EditionRetirementTelemetry],
) -> BTreeMap<(u64, Cid), u64> {
    let mut ordered: Vec<&EditionRetirementTelemetry> = events.iter().collect();
    ordered.sort_by_key(|ev| (ev.t_retire_ns, ev.retirement_index));
    let mut outstanding: BTreeMap<(u64, Cid), u64> = BTreeMap::new();
    for ev in ordered {
        for key in &ev.deleted_objects {
            outstanding.remove(key);
        }
        for key in &ev.shared_retained_objects {
            outstanding.remove(key);
        }
        for (key, &bytes) in &ev.remaining_orphaned_objects {
            outstanding.insert(key.clone(), bytes);
        }
    }
    outstanding
}

/// Reconcile chronologically folded retirement orphan objects against surviving
/// honest hosts' final durable storage at `t_end`, excluding permanently
/// departed hosts, deleted objects, and any CID re-referenced by a surviving
/// pinned or active edition root.
pub(super) fn reconcile_outstanding_orphaned_bytes(
    honest_stores: &BTreeMap<HostId, SimLocalStore>,
    departed_hosts: &BTreeSet<HostId>,
    editions: &[ActiveEdition],
    folded: &BTreeMap<(u64, Cid), u64>,
) -> u64 {
    if folded.is_empty() {
        return 0;
    }
    let mut by_host: BTreeMap<u64, BTreeSet<Cid>> = BTreeMap::new();
    for (host_id, cid) in folded.keys() {
        by_host.entry(*host_id).or_default().insert(cid.clone());
    }

    let mut total = 0u64;
    for (host_u64, candidate_cids) in by_host {
        let host_id = HostId::new(host_u64);
        if departed_hosts.contains(&host_id) {
            continue;
        }
        let Some(store) = honest_stores.get(&host_id) else {
            continue;
        };
        let mut retained_roots: BTreeSet<Cid> = store.durable_pinned_cids();
        for ed in editions {
            if !ed.retired {
                for root in ed.all_root_cids() {
                    if store.contains_durable_object(&root) {
                        retained_roots.insert(root);
                    }
                }
            }
        }
        let retained_cids = collect_local_reachable_cids(store, &retained_roots);
        for cid in candidate_cids {
            if !retained_cids.contains(&cid)
                && let Some(raw) = store.get_durable_object(&cid)
            {
                total = total.saturating_add(raw.len() as u64);
            }
        }
    }
    total
}

pub(super) fn collect_local_reachable_cids(
    store: &SimLocalStore,
    roots: &BTreeSet<Cid>,
) -> BTreeSet<Cid> {
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    for root in roots {
        if visited.insert(root.clone()) {
            queue.push_back(root.clone());
        }
    }
    while let Some(cid) = queue.pop_front() {
        if let Some(raw) = store.get_durable_object(&cid)
            && let Ok(env) = verify_and_decode_envelope(
                &cid,
                &raw,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
        {
            for link in env.links() {
                if visited.insert(link.clone()) {
                    queue.push_back(link.clone());
                }
            }
        }
    }
    visited
}

/// Return `Some(raw)` iff `store` holds a flushed durable copy of `cid` whose
/// exact raw bytes verify against `cid` and decode a valid object envelope.
pub(crate) fn verified_durable_object(store: &SimLocalStore, cid: &Cid) -> Option<Arc<[u8]>> {
    let raw = store.get_durable_object(cid)?;
    verify_and_decode_envelope(
        cid,
        &raw,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .ok()?;
    Some(raw)
}

/// Collect the union of CID-verified **flushed durable** objects across all
/// surviving honest hosts (ignoring departed hosts, volatile unflushed writes,
/// and any locally corrupted copy).
pub(super) fn collect_verified_durable_union(
    honest_stores: &BTreeMap<HostId, SimLocalStore>,
    departed_hosts: &BTreeSet<HostId>,
) -> BTreeMap<Cid, Arc<[u8]>> {
    let mut durable_union: BTreeMap<Cid, Arc<[u8]>> = BTreeMap::new();
    for (&host_id, store) in honest_stores {
        if departed_hosts.contains(&host_id) {
            continue;
        }
        for cid in store.durable_object_cids() {
            if !durable_union.contains_key(&cid)
                && let Some(raw) = verified_durable_object(store, &cid)
            {
                durable_union.insert(cid, raw);
            }
        }
    }
    durable_union
}

/// Compute the surviving verifiable subset of `tracked_cids` from
/// `durable_union`. When any tracked object is missing, restricts the subset
/// to objects reachable from active edition roots through intact CID-verified
/// visible links so orphaned descendants beneath a lost interior node count as
/// lost (ADR 0002, ADR 0008).
pub(super) fn compute_recoverable_cids(
    editions: &[ActiveEdition],
    tracked_cids: &BTreeSet<Cid>,
    durable_union: &BTreeMap<Cid, Arc<[u8]>>,
) -> BTreeSet<Cid> {
    let mut present_cids = BTreeSet::new();
    let mut missing_any = false;
    for cid in tracked_cids {
        if durable_union.contains_key(cid) {
            present_cids.insert(cid.clone());
        } else {
            missing_any = true;
        }
    }
    if missing_any {
        let verified_links = decode_verified_visible_links(durable_union);
        collect_reachable_recoverable_cids(editions, &present_cids, &verified_links)
    } else {
        present_cids
    }
}

/// Replay per-object verified durable replica history over the horizon's
/// surviving verifiable subset `recoverable_cids` to determine exact
/// `t_safe_k2_ns`, `t_restored_ns`, and compressed `ReplicaTimelinePoint`s.
pub(super) fn evaluate_departure_recovery_history(
    replica_history: &[TrackedReplicaSample],
    recoverable_cids: &BTreeSet<Cid>,
    total_tracked_objects: u64,
    permanently_lost_objects: u64,
    k_target: usize,
) -> (Option<u64>, Option<u64>, Vec<ReplicaTimelinePoint>) {
    let mut t_safe_k2_ns: Option<u64> = None;
    let mut t_restored_ns: Option<u64> = None;
    let mut prev_counts: BTreeMap<Cid, usize> = BTreeMap::new();
    let mut replica_timeline: Vec<ReplicaTimelinePoint> = Vec::new();

    for (sample_idx, sample) in replica_history.iter().enumerate() {
        let mut below_k2 = 0u64;
        let mut below_k_target = 0u64;
        let mut min_replicas = u64::MAX;
        let mut non_departure_drop_below_k2 = false;
        let mut non_departure_drop_below_k_target = false;

        for cid in recoverable_cids {
            let count = sample.counts.get(cid).copied().unwrap_or(0);
            if count < 2 {
                below_k2 = below_k2.saturating_add(1);
            }
            if count < k_target {
                below_k_target = below_k_target.saturating_add(1);
            }
            min_replicas = min_replicas.min(count as u64);

            if !sample.is_departure_event
                && let Some(&prev) = prev_counts.get(cid)
                && count < prev
            {
                if count < 2 {
                    non_departure_drop_below_k2 = true;
                }
                if count < k_target {
                    non_departure_drop_below_k_target = true;
                }
            }
        }
        if recoverable_cids.is_empty() {
            min_replicas = 0;
        }

        if !recoverable_cids.is_empty() {
            if non_departure_drop_below_k2 {
                t_safe_k2_ns = None;
            } else if below_k2 == 0 && t_safe_k2_ns.is_none() {
                t_safe_k2_ns = Some(sample.at_ns);
            }

            if non_departure_drop_below_k_target {
                t_restored_ns = None;
            } else if below_k_target == 0 && t_restored_ns.is_none() {
                t_restored_ns = Some(sample.at_ns);
            }
        }

        prev_counts = recoverable_cids
            .iter()
            .map(|cid| (cid.clone(), sample.counts.get(cid).copied().unwrap_or(0)))
            .collect();

        let point = ReplicaTimelinePoint {
            at_ns: sample.at_ns,
            surviving_honest_hosts: sample.surviving_honest_hosts,
            total_tracked_objects,
            recoverable_objects: recoverable_cids.len() as u64,
            lost_objects: permanently_lost_objects,
            objects_below_k2: below_k2,
            objects_below_k_target: below_k_target,
            min_recoverable_replicas: min_replicas,
        };

        let is_boundary = sample_idx == 0 || sample_idx + 1 == replica_history.len();
        let changed = replica_timeline.last().is_none_or(|prev| {
            prev.surviving_honest_hosts != point.surviving_honest_hosts
                || prev.objects_below_k2 != point.objects_below_k2
                || prev.objects_below_k_target != point.objects_below_k_target
                || prev.min_recoverable_replicas != point.min_recoverable_replicas
        });
        if is_boundary || changed {
            if let Some(last) = replica_timeline.last_mut()
                && last.at_ns == sample.at_ns
            {
                *last = point;
            } else {
                replica_timeline.push(point);
            }
        }
    }

    (t_safe_k2_ns, t_restored_ns, replica_timeline)
}

/// Verify raw bytes and decode host-visible `links` for every valid object in
/// `durable_union`.
fn decode_verified_visible_links(
    durable_union: &BTreeMap<Cid, Arc<[u8]>>,
) -> BTreeMap<Cid, BTreeSet<Cid>> {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let mut verified_links = BTreeMap::new();
    for (cid, raw) in durable_union {
        if let Ok(envelope) = verify_and_decode_envelope(cid, raw, &bounds, policy) {
            verified_links.insert(cid.clone(), envelope.links().iter().cloned().collect());
        }
    }
    verified_links
}

/// Collect the subset of `present_cids` reachable from active edition roots
/// via verified surviving visible links in `verified_links`.
fn collect_reachable_recoverable_cids(
    editions: &[ActiveEdition],
    present_cids: &BTreeSet<Cid>,
    verified_links: &BTreeMap<Cid, BTreeSet<Cid>>,
) -> BTreeSet<Cid> {
    let mut reachable = BTreeSet::new();
    for ed in editions {
        if let Some(env_cid) = &ed.envelope_cid {
            let Some(env_links) = verified_links.get(env_cid) else {
                continue;
            };
            if !env_links.contains(ed.root_ref.cid()) {
                continue;
            }
            if present_cids.contains(env_cid) {
                reachable.insert(env_cid.clone());
            }
        }

        let mut queue = VecDeque::new();
        let root_cid = ed.root_ref.cid().clone();
        if verified_links.contains_key(&root_cid) {
            queue.push_back(root_cid);
        }
        while let Some(cid) = queue.pop_front() {
            if !present_cids.contains(&cid) || !reachable.insert(cid.clone()) {
                continue;
            }
            if let Some(children) = verified_links.get(&cid) {
                for child in children {
                    if !reachable.contains(child) && verified_links.contains_key(child) {
                        queue.push_back(child.clone());
                    }
                }
            }
        }
    }
    reachable
}

/// Evaluate ADR 0008 per-occurrence Merkle-path survival across `editions`
/// strictly through intact CID-verified host-visible `ObjectEnvelope::links`
/// present in `durable_union` (zero entity decoding and zero decryption keys).
///
/// Each declared `(edition_index, leaf_position)` occurrence is verified along
/// its own fixture `path_cids` from the edition's retained root (and outer
/// `AccessEnvelope`, when present) down to its leaf CID. A shared physical CID
/// remaining reachable along another path or another edition never repairs a
/// broken citation.
pub(crate) fn evaluate_occurrence_survival(
    editions: &[ActiveEdition],
    durable_union: &BTreeMap<Cid, Arc<[u8]>>,
) -> OccurrenceSurvivalReport {
    let verified_links = decode_verified_visible_links(durable_union);
    let mut report = OccurrenceSurvivalReport::default();

    for ed in editions {
        let envelope_ok = match &ed.envelope_cid {
            Some(env_cid) => verified_links
                .get(env_cid)
                .is_some_and(|links| links.contains(ed.root_ref.cid())),
            None => true,
        };

        let needs_bfs_fallback =
            envelope_ok && ed.leaf_entries.iter().any(|e| e.path_cids.is_empty());
        let fallback_reachable = if needs_bfs_fallback {
            let mut reachable = BTreeSet::new();
            let mut queue = VecDeque::new();
            let root_cid = ed.root_ref.cid().clone();
            if verified_links.contains_key(&root_cid) {
                queue.push_back(root_cid);
            }
            while let Some(cid) = queue.pop_front() {
                if !reachable.insert(cid.clone()) {
                    continue;
                }
                if let Some(children) = verified_links.get(&cid) {
                    for child in children {
                        if !reachable.contains(child) && verified_links.contains_key(child) {
                            queue.push_back(child.clone());
                        }
                    }
                }
            }
            reachable
        } else {
            BTreeSet::new()
        };

        for entry in &ed.leaf_entries {
            let survived = envelope_ok
                && if entry.path_cids.is_empty() {
                    fallback_reachable.contains(&entry.cid)
                } else {
                    verify_exact_visible_path(
                        ed.root_ref.cid(),
                        &entry.cid,
                        &entry.path_cids,
                        &verified_links,
                    )
                };

            report.total_occurrences = report.total_occurrences.saturating_add(1);
            report.pre_depart_bytes = report.pre_depart_bytes.saturating_add(entry.logical_bytes);
            if survived {
                report.surviving_occurrences = report.surviving_occurrences.saturating_add(1);
                report.verifiable_surviving_bytes = report
                    .verifiable_surviving_bytes
                    .saturating_add(entry.logical_bytes);
            } else {
                report.lost_occurrences = report.lost_occurrences.saturating_add(1);
                report
                    .lost_occurrence_keys
                    .push((ed.edition_index, entry.leaf_position));
            }
            report.occurrences.push(OccurrenceSurvivalStatus {
                edition_index: ed.edition_index,
                leaf_position: entry.leaf_position,
                cid: entry.cid.clone(),
                logical_bytes: entry.logical_bytes,
                survived,
            });
        }
    }

    report
}

/// Evaluate ADR 0008 `verifiable_surviving_bytes` across `editions` strictly
/// through intact CID-verified host-visible Merkle paths present in
/// `durable_union`.
#[cfg(test)]
pub(crate) fn compute_verifiable_surviving_bytes(
    editions: &[ActiveEdition],
    durable_union: &BTreeMap<Cid, Arc<[u8]>>,
) -> u64 {
    evaluate_occurrence_survival(editions, durable_union).verifiable_surviving_bytes
}

fn verify_exact_visible_path(
    expected_root: &Cid,
    expected_leaf: &Cid,
    path_cids: &[Cid],
    verified_links: &BTreeMap<Cid, BTreeSet<Cid>>,
) -> bool {
    if path_cids.first() != Some(expected_root) || path_cids.last() != Some(expected_leaf) {
        return false;
    }
    for (idx, cid) in path_cids.iter().enumerate() {
        let Some(links) = verified_links.get(cid) else {
            return false;
        };
        if let Some(next) = path_cids.get(idx + 1)
            && !links.contains(next)
        {
            return false;
        }
    }
    true
}
