//! Bounded exact post-departure redundancy placement solver and mandatory
//! durable-pin capacity accounting (ADR 0008 Dimension 2).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use collective_object::{Cid, FormatPolicy, ObjectBounds, verify_and_decode_envelope};
use collective_sim::SimLocalStore;

pub(super) const MAX_PLACEMENT_SEARCH_NODES: usize = 100_000;
const MAX_PLACEMENT_MEMO_ENTRIES: usize = 50_000;

/// Error returned when starting a Stage 2 permanent departure wave fails
/// ADR 0008 validity or exact placement checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DepartureWaveError {
    /// ADR 0008 Dimension 2 rejects durability evaluation when
    /// `pre_depart_bytes == 0`.
    ZeroPreDepartBytes,
    /// Exact achievable redundancy search exhausted its node budget.
    PlacementSearch(PlacementSearchError),
}

impl fmt::Display for DepartureWaveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroPreDepartBytes => write!(
                f,
                "invalid durability scenario: pre_depart_bytes == 0 (ADR 0008 rejects zero retained bytes)"
            ),
            Self::PlacementSearch(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for DepartureWaveError {}

/// Error returned when the bounded exact departure placement solver exhausts
/// its node budget before proving a candidate redundancy target feasible or
/// infeasible (never silently downgrading `k_target`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PlacementSearchError {
    pub(crate) configured_k_target: usize,
    pub(crate) unresolved_k: usize,
    pub(crate) node_budget: usize,
}

impl fmt::Display for PlacementSearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "could not determine exact achievable departure repair target k={} \
             (configured k_target={}): placement search exhausted budget of {} nodes",
            self.unresolved_k, self.configured_k_target, self.node_budget
        )
    }
}

impl std::error::Error for PlacementSearchError {}

/// Remaining free object capacity and mandatory pinned/reachable recoverable
/// object indices on a single surviving host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SurvivingHostPlacement {
    pub(super) free_capacity: u64,
    pub(super) mandatory_objects: BTreeSet<usize>,
}

/// Tri-state result of testing whether a candidate redundancy target `k` is
/// physically achievable across surviving hosts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlacementFeasibility {
    Feasible,
    Infeasible,
    SearchExhausted,
}

/// Collect all durably present objects on `store` that are either directly
/// durably pinned or reachable from any durably pinned root via verified
/// host-visible `ObjectEnvelope::links()`. Shared objects reachable from
/// multiple pinned roots are deduplicated once per host.
fn collect_durable_mandatory_cids(store: &SimLocalStore) -> BTreeMap<Cid, u64> {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let mut mandatory: BTreeMap<Cid, u64> = BTreeMap::new();
    let mut visited: BTreeSet<Cid> = BTreeSet::new();
    let mut queue: VecDeque<Cid> = VecDeque::new();

    for pin in store.durable_pinned_cids() {
        if visited.insert(pin.clone()) {
            queue.push_back(pin);
        }
    }

    while let Some(cid) = queue.pop_front() {
        let Some(raw) = store.get_durable_object(&cid) else {
            continue;
        };
        mandatory.insert(cid.clone(), raw.len() as u64);
        if let Ok(env) = verify_and_decode_envelope(&cid, &raw, &bounds, policy) {
            for child in env.links() {
                if visited.insert(child.clone()) {
                    queue.push_back(child.clone());
                }
            }
        }
    }

    mandatory
}

#[derive(Clone, Debug)]
pub(super) struct HostDepartureCapacitySnapshot {
    pub(super) free_capacity: u64,
    pub(super) mandatory_cids: BTreeMap<Cid, u64>,
}

impl HostDepartureCapacitySnapshot {
    pub(super) fn from_store(store: &SimLocalStore) -> Self {
        let usage = store.usage_snapshot();
        let mandatory_cids = collect_durable_mandatory_cids(store);
        let mandatory_bytes = mandatory_cids
            .values()
            .copied()
            .fold(0u64, u64::saturating_add);
        Self {
            free_capacity: usage
                .budget_bytes
                .saturating_sub(usage.durable_metadata_bytes)
                .saturating_sub(mandatory_bytes),
            mandatory_cids,
        }
    }
}

pub(super) fn compute_effective_departure_k_target_from_snapshots(
    configured_k_target: usize,
    recoverable_cids: &BTreeSet<Cid>,
    host_snapshots: &[HostDepartureCapacitySnapshot],
    object_size: impl Fn(&Cid) -> Option<u64>,
    node_budget: usize,
) -> Result<usize, PlacementSearchError> {
    let recoverable_list: Vec<Cid> = recoverable_cids.iter().cloned().collect();
    let cid_to_idx: BTreeMap<&Cid, usize> = recoverable_list
        .iter()
        .enumerate()
        .map(|(idx, cid)| (cid, idx))
        .collect();
    let mut object_sizes: Vec<Option<u64>> = recoverable_list.iter().map(object_size).collect();
    let mut surviving_hosts: Vec<SurvivingHostPlacement> = Vec::with_capacity(host_snapshots.len());

    for snap in host_snapshots {
        let mut mandatory_objects = BTreeSet::new();
        for (cid, &size) in &snap.mandatory_cids {
            if let Some(&idx) = cid_to_idx.get(cid) {
                mandatory_objects.insert(idx);
                object_sizes[idx].get_or_insert(size);
            }
        }
        surviving_hosts.push(SurvivingHostPlacement {
            free_capacity: snap.free_capacity,
            mandatory_objects,
        });
    }

    let sizes: Vec<u64> = object_sizes.into_iter().map(|s| s.unwrap_or(0)).collect();
    max_achievable_redundancy_with_budget(
        configured_k_target,
        &sizes,
        &surviving_hosts,
        node_budget,
    )
}

#[derive(Clone, Copy, Debug)]
struct ResidualItem {
    orig_idx: usize,
    size: u64,
    need: usize,
}

#[derive(Clone, Debug)]
struct ResidualHost {
    cap: u64,
    forbidden: BTreeSet<usize>,
}

struct SearchContext {
    items: Vec<ResidualItem>,
    type_forbidden: Vec<Vec<bool>>,
    type_has_forbidden_from: Vec<Vec<bool>>,
    suffix_bytes: Vec<u128>,
    suffix_gcd: Vec<u64>,
    min_item_size: u64,
}

fn gcd_u64(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

/// Computes the exact maximum redundancy `k <= min(configured_k_target, hosts.len())`
/// such that `k` indivisible copies of every recoverable object in `object_sizes`
/// can be placed across distinct surviving hosts while honoring each host's
/// mandatory pinned/reachable placements and remaining free capacity.
///
/// Returns `Err(PlacementSearchError)` if the bounded exact search exhausts its
/// node budget before proving a candidate `k` feasible or infeasible — never
/// silently lowering `k_target` on exhaustion.
#[cfg(test)]
pub(super) fn max_achievable_redundancy(
    configured_k_target: usize,
    object_sizes: &[u64],
    hosts: &[SurvivingHostPlacement],
) -> Result<usize, PlacementSearchError> {
    max_achievable_redundancy_with_budget(
        configured_k_target,
        object_sizes,
        hosts,
        MAX_PLACEMENT_SEARCH_NODES,
    )
}

pub(super) fn max_achievable_redundancy_with_budget(
    configured_k_target: usize,
    object_sizes: &[u64],
    hosts: &[SurvivingHostPlacement],
    node_budget: usize,
) -> Result<usize, PlacementSearchError> {
    let surviving_count = hosts.len();
    let max_k = configured_k_target.min(surviving_count);
    if max_k == 0 || object_sizes.is_empty() {
        return Ok(max_k);
    }

    if object_sizes.iter().all(|&s| s == 0) {
        return Ok(max_k);
    }

    for k in (1..=max_k).rev() {
        match check_k_feasibility(k, object_sizes, hosts, node_budget) {
            PlacementFeasibility::Feasible => return Ok(k),
            PlacementFeasibility::Infeasible => continue,
            PlacementFeasibility::SearchExhausted => {
                return Err(PlacementSearchError {
                    configured_k_target,
                    unresolved_k: k,
                    node_budget,
                });
            }
        }
    }
    Ok(0)
}

fn max_count_from_prefix(pref: &[u128], r: usize, cap: u64) -> usize {
    let cap_u128 = u128::from(cap);
    let mut lo = 0usize;
    let mut hi = r;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if pref[r] - pref[r - mid] <= cap_u128 {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    lo
}

fn group_sorted_bins_descending(vals: &[(u64, usize)]) -> Vec<((u64, usize), usize)> {
    let mut groups: Vec<((u64, usize), usize)> = Vec::new();
    for &v in vals {
        if let Some(last) = groups.last_mut()
            && last.0 == v
        {
            last.1 += 1;
        } else {
            groups.push((v, 1));
        }
    }
    groups
}

fn try_greedy_placement(ctx: &SearchContext, bins: &[(u64, usize)], mode: u8) -> bool {
    let mut rem: Vec<(u64, usize)> = bins.to_vec();
    let mut item_order: Vec<usize> = (0..ctx.items.len()).collect();
    if mode == 3 {
        let slack: Vec<usize> = ctx
            .items
            .iter()
            .enumerate()
            .map(|(j, it)| {
                let elig = bins
                    .iter()
                    .filter(|&&(cap, tid)| cap >= it.size && !ctx.type_forbidden[tid][j])
                    .count();
                elig.saturating_sub(it.need)
            })
            .collect();
        item_order.sort_unstable_by(|&a, &b| {
            slack[a]
                .cmp(&slack[b])
                .then_with(|| ctx.items[b].size.cmp(&ctx.items[a].size))
                .then_with(|| ctx.items[b].need.cmp(&ctx.items[a].need))
                .then_with(|| a.cmp(&b))
        });
    }

    for item_idx in item_order {
        let it = ctx.items[item_idx];
        let s = it.size;
        let need = it.need;
        match mode {
            // Worst-Fit Decreasing: pick the `need` allowed bins with largest remaining capacity.
            0 => {
                let mut eligible: Vec<(u64, usize)> = rem
                    .iter()
                    .enumerate()
                    .filter_map(|(h_idx, &(cap, tid))| {
                        (cap >= s && !ctx.type_forbidden[tid][item_idx]).then_some((cap, h_idx))
                    })
                    .collect();
                if eligible.len() < need {
                    return false;
                }
                eligible.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
                for &(_, h_idx) in eligible.iter().take(need) {
                    rem[h_idx].0 -= s;
                }
            }
            // Best-Fit Decreasing / Most-Constrained Best-Fit: pick the `need` allowed bins
            // with smallest remaining capacity >= s.
            1 | 3 => {
                let mut eligible: Vec<(u64, usize)> = rem
                    .iter()
                    .enumerate()
                    .filter_map(|(h_idx, &(cap, tid))| {
                        (cap >= s && !ctx.type_forbidden[tid][item_idx]).then_some((cap, h_idx))
                    })
                    .collect();
                if eligible.len() < need {
                    return false;
                }
                eligible.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                for &(_, h_idx) in eligible.iter().take(need) {
                    rem[h_idx].0 -= s;
                }
            }
            // First-Fit Decreasing: keep initial descending bin order, pick first `need` fitting allowed bins.
            _ => {
                let mut picked = 0usize;
                for &mut (ref mut cap, tid) in &mut rem {
                    if *cap >= s && !ctx.type_forbidden[tid][item_idx] {
                        *cap -= s;
                        picked += 1;
                        if picked == need {
                            break;
                        }
                    }
                }
                if picked < need {
                    return false;
                }
            }
        }
    }
    true
}

fn check_k_feasibility(
    k: usize,
    object_sizes: &[u64],
    hosts: &[SurvivingHostPlacement],
    node_budget: usize,
) -> PlacementFeasibility {
    let mut items: Vec<ResidualItem> = Vec::new();
    let mut active_orig: BTreeSet<usize> = BTreeSet::new();

    for (orig_idx, &size) in object_sizes.iter().enumerate() {
        if size == 0 {
            continue;
        }
        let mandatory_count = hosts
            .iter()
            .filter(|h| h.mandatory_objects.contains(&orig_idx))
            .count();
        let need = k.saturating_sub(mandatory_count);
        if need > 0 {
            items.push(ResidualItem {
                orig_idx,
                size,
                need,
            });
            active_orig.insert(orig_idx);
        }
    }

    if items.is_empty() {
        return PlacementFeasibility::Feasible;
    }

    let mut res_hosts: Vec<ResidualHost> = hosts
        .iter()
        .map(|h| ResidualHost {
            cap: h.free_capacity,
            forbidden: h
                .mandatory_objects
                .iter()
                .copied()
                .filter(|idx| active_orig.contains(idx))
                .collect(),
        })
        .collect();

    // Equivalence-preserving fixpoint reductions:
    // 1. Drop satisfied items and hosts unable to hold any remaining item.
    // 2. Forced-placement unit propagation: when an item has exactly `need`
    //    eligible hosts, every eligible host must take it.
    // 3. Full-host reduction: any host with capacity >= sum of all active items
    //    it is allowed to hold can optimally take one copy of each of them.
    loop {
        items.retain(|it| it.need > 0);
        if items.is_empty() {
            return PlacementFeasibility::Feasible;
        }
        let min_size = items.iter().map(|it| it.size).min().unwrap_or(u64::MAX);
        res_hosts.retain(|h| {
            h.cap >= min_size && items.iter().any(|it| !h.forbidden.contains(&it.orig_idx))
        });

        let mut changed = false;

        // Per-item eligibility check and forced-placement propagation.
        for it in &mut items {
            if it.need == 0 {
                continue;
            }
            let eligible: Vec<usize> = res_hosts
                .iter()
                .enumerate()
                .filter_map(|(h_idx, h)| {
                    (h.cap >= it.size && !h.forbidden.contains(&it.orig_idx)).then_some(h_idx)
                })
                .collect();
            if eligible.len() < it.need {
                return PlacementFeasibility::Infeasible;
            }
            if eligible.len() == it.need {
                for h_idx in eligible {
                    res_hosts[h_idx].cap -= it.size;
                }
                it.need = 0;
                changed = true;
                break;
            }
        }
        if changed {
            continue;
        }

        // Full-host reduction.
        let mut full_host_idx = None;
        for (h_idx, h) in res_hosts.iter().enumerate() {
            let sum_allowed: u128 = items
                .iter()
                .filter(|it| !h.forbidden.contains(&it.orig_idx))
                .map(|it| u128::from(it.size))
                .sum();
            if u128::from(h.cap) >= sum_allowed {
                full_host_idx = Some(h_idx);
                break;
            }
        }
        if let Some(h_idx) = full_host_idx {
            let host = res_hosts.swap_remove(h_idx);
            for it in &mut items {
                if !host.forbidden.contains(&it.orig_idx) {
                    it.need = it.need.saturating_sub(1);
                }
            }
            continue;
        }

        break;
    }

    // Order residual items by descending size, descending need, and ascending
    // eligible host count (most constrained first).
    let elig_counts: BTreeMap<usize, usize> = items
        .iter()
        .map(|it| {
            let c = res_hosts
                .iter()
                .filter(|h| h.cap >= it.size && !h.forbidden.contains(&it.orig_idx))
                .count();
            (it.orig_idx, c)
        })
        .collect();
    items.sort_unstable_by(|a, b| {
        b.size
            .cmp(&a.size)
            .then_with(|| b.need.cmp(&a.need))
            .then_with(|| elig_counts[&a.orig_idx].cmp(&elig_counts[&b.orig_idx]))
            .then_with(|| a.orig_idx.cmp(&b.orig_idx))
    });

    // Intern host forbidden masks; type 0 is reserved for unconstrained hosts.
    let n = items.len();
    let mut type_forbidden: Vec<Vec<bool>> = vec![vec![false; n]];
    let mut type_intern: BTreeMap<Vec<bool>, usize> = BTreeMap::new();
    type_intern.insert(vec![false; n], 0);

    let mut bins: Vec<(u64, usize)> = Vec::with_capacity(res_hosts.len());
    for h in &res_hosts {
        let mask: Vec<bool> = items
            .iter()
            .map(|it| h.forbidden.contains(&it.orig_idx))
            .collect();
        let tid = if let Some(&existing) = type_intern.get(&mask) {
            existing
        } else {
            let next = type_forbidden.len();
            type_forbidden.push(mask.clone());
            type_intern.insert(mask, next);
            next
        };
        bins.push((h.cap, tid));
    }
    bins.sort_unstable_by(|a, b| b.cmp(a));

    let type_has_forbidden_from: Vec<Vec<bool>> = type_forbidden
        .iter()
        .map(|mask| {
            let mut suffix = vec![false; n + 1];
            for idx in (0..n).rev() {
                suffix[idx] = mask[idx] || suffix[idx + 1];
            }
            suffix
        })
        .collect();

    let mut suffix_bytes = vec![0u128; n + 1];
    let mut suffix_gcd = vec![0u64; n + 1];
    for idx in (0..n).rev() {
        let it = items[idx];
        suffix_bytes[idx] =
            suffix_bytes[idx + 1] + (it.need as u128).saturating_mul(u128::from(it.size));
        suffix_gcd[idx] = if idx + 1 == n {
            it.size
        } else {
            gcd_u64(it.size, suffix_gcd[idx + 1])
        };
    }

    // Necessary GCD-rounded total capacity bound.
    let g_all = suffix_gcd[0];
    let usable_total: u128 = bins
        .iter()
        .map(|&(cap, _)| u128::from(if g_all > 1 { cap - (cap % g_all) } else { cap }))
        .sum();
    if usable_total < suffix_bytes[0] {
        return PlacementFeasibility::Infeasible;
    }

    // Necessary per-prefix object-count and byte-capacity bounds over grouped
    // `(capacity, host_type)` pairs.
    let bin_groups = group_sorted_bins_descending(&bins);
    let mut allowed_pref: Vec<Vec<u128>> = vec![vec![0u128]; type_forbidden.len()];
    let mut req_slots = 0usize;
    let mut req_bytes = 0u128;
    for r in 1..=n {
        let it = items[r - 1];
        req_slots = req_slots.saturating_add(it.need);
        req_bytes = req_bytes.saturating_add((it.need as u128).saturating_mul(u128::from(it.size)));
        for (tid, mask) in type_forbidden.iter().enumerate() {
            if !mask[r - 1] {
                let last = *allowed_pref[tid].last().expect("non-empty prefix");
                allowed_pref[tid].push(last + u128::from(it.size));
            }
        }

        let mut max_slots = 0usize;
        let mut max_bytes = 0u128;
        for &((cap, tid), mult) in &bin_groups {
            let p = &allowed_pref[tid];
            let allowed_len = p.len() - 1;
            let c = max_count_from_prefix(p, allowed_len, cap);
            if c == 0 {
                continue;
            }
            max_slots = max_slots.saturating_add(c.saturating_mul(mult));
            let host_bytes = u128::from(cap).min(p[c]);
            max_bytes = max_bytes.saturating_add(host_bytes.saturating_mul(mult as u128));
        }
        if max_slots < req_slots || max_bytes < req_bytes {
            return PlacementFeasibility::Infeasible;
        }
    }

    let ctx = SearchContext {
        min_item_size: items[n - 1].size,
        items,
        type_forbidden,
        type_has_forbidden_from,
        suffix_bytes,
        suffix_gcd,
    };

    // Fast constructive witness check via four deterministic heuristics.
    for mode in 0..4u8 {
        if try_greedy_placement(&ctx, &bins, mode) {
            return PlacementFeasibility::Feasible;
        }
    }

    // Exact symmetry-broken branch-and-bound over remaining `(capacity, host_type)`
    // multisets, preserving `SearchExhausted` distinctly from `Infeasible`.
    let mut failed_memo: BTreeSet<(usize, Vec<(u64, usize)>)> = BTreeSet::new();
    let mut nodes_left = node_budget;
    search_distinct_placement(0, bins, &ctx, &mut failed_memo, &mut nodes_left)
}

fn search_distinct_placement(
    idx: usize,
    bins: Vec<(u64, usize)>,
    ctx: &SearchContext,
    failed_memo: &mut BTreeSet<(usize, Vec<(u64, usize)>)>,
    nodes_left: &mut usize,
) -> PlacementFeasibility {
    let n = ctx.items.len();
    if idx == n {
        return PlacementFeasibility::Feasible;
    }
    if *nodes_left == 0 {
        return PlacementFeasibility::SearchExhausted;
    }
    *nodes_left -= 1;

    let it = ctx.items[idx];
    let s = it.size;
    let need = it.need;

    let mut eligible: Vec<(u64, usize)> = Vec::new();
    let mut ineligible: Vec<(u64, usize)> = Vec::new();
    for &(cap, tid) in &bins {
        if cap >= s && !ctx.type_forbidden[tid][idx] {
            eligible.push((cap, tid));
        } else {
            ineligible.push((cap, tid));
        }
    }

    if eligible.len() < need {
        return PlacementFeasibility::Infeasible;
    }
    if idx + 1 == n {
        return PlacementFeasibility::Feasible;
    }

    // Exact GCD-rounded total residual capacity bound.
    let g = ctx.suffix_gcd[idx];
    let rem_cap_usable: u128 = bins
        .iter()
        .map(|&(cap, _)| u128::from(if g > 1 { cap - (cap % g) } else { cap }))
        .sum();
    if rem_cap_usable < ctx.suffix_bytes[idx] {
        return PlacementFeasibility::Infeasible;
    }

    // Same-size object run bound honoring per-host forbidden masks.
    let mut group_end = idx + 1;
    while group_end < n && ctx.items[group_end].size == s {
        group_end += 1;
    }
    let total_need_s: usize = ctx.items[idx..group_end]
        .iter()
        .map(|item| item.need)
        .fold(0usize, usize::saturating_add);
    let slots_for_s: usize = bins
        .iter()
        .take_while(|&&(cap, _)| cap >= s)
        .map(|&(cap, tid)| {
            let allowed_q = (idx..group_end)
                .filter(|&j| !ctx.type_forbidden[tid][j])
                .count();
            ((cap / s) as usize).min(allowed_q)
        })
        .fold(0usize, usize::saturating_add);
    if slots_for_s < total_need_s {
        return PlacementFeasibility::Infeasible;
    }

    let memo_key = (idx, bins);
    if failed_memo.contains(&memo_key) {
        return PlacementFeasibility::Infeasible;
    }

    let groups = group_sorted_bins_descending(&eligible);
    let mut suffix_avail = vec![0usize; groups.len() + 1];
    for g_idx in (0..groups.len()).rev() {
        suffix_avail[g_idx] = suffix_avail[g_idx + 1] + groups[g_idx].1;
    }

    let mut takes = vec![0usize; groups.len()];
    #[allow(clippy::too_many_arguments)]
    fn branch_groups(
        g_idx: usize,
        remaining_need: usize,
        groups: &[((u64, usize), usize)],
        suffix_avail: &[usize],
        takes: &mut [usize],
        ineligible: &[(u64, usize)],
        s: u64,
        idx: usize,
        ctx: &SearchContext,
        failed_memo: &mut BTreeSet<(usize, Vec<(u64, usize)>)>,
        nodes_left: &mut usize,
    ) -> PlacementFeasibility {
        if remaining_need == 0 || g_idx == groups.len() {
            debug_assert_eq!(remaining_need, 0);
            let next_idx = idx + 1;
            let min_future_size = ctx.min_item_size;
            let mut next_bins = Vec::with_capacity(ineligible.len() + suffix_avail[0]);
            for (i, &((cap, tid), mult)) in groups.iter().enumerate() {
                let take = if i < g_idx { takes[i] } else { 0 };
                let next_tid = if ctx.type_has_forbidden_from[tid][next_idx] {
                    tid
                } else {
                    0
                };
                let reduced = cap - s;
                if reduced >= min_future_size {
                    for _ in 0..take {
                        next_bins.push((reduced, next_tid));
                    }
                }
                if cap >= min_future_size {
                    for _ in 0..(mult - take) {
                        next_bins.push((cap, next_tid));
                    }
                }
            }
            for &(cap, tid) in ineligible {
                if cap >= min_future_size {
                    let next_tid = if ctx.type_has_forbidden_from[tid][next_idx] {
                        tid
                    } else {
                        0
                    };
                    next_bins.push((cap, next_tid));
                }
            }
            next_bins.sort_unstable_by(|a, b| b.cmp(a));
            return search_distinct_placement(next_idx, next_bins, ctx, failed_memo, nodes_left);
        }

        let mult = groups[g_idx].1;
        let max_take = remaining_need.min(mult);
        let min_take = remaining_need.saturating_sub(suffix_avail[g_idx + 1]);
        for take in (min_take..=max_take).rev() {
            takes[g_idx] = take;
            match branch_groups(
                g_idx + 1,
                remaining_need - take,
                groups,
                suffix_avail,
                takes,
                ineligible,
                s,
                idx,
                ctx,
                failed_memo,
                nodes_left,
            ) {
                PlacementFeasibility::Feasible => return PlacementFeasibility::Feasible,
                PlacementFeasibility::SearchExhausted => {
                    return PlacementFeasibility::SearchExhausted;
                }
                PlacementFeasibility::Infeasible => {}
            }
        }
        takes[g_idx] = 0;
        PlacementFeasibility::Infeasible
    }

    let result = branch_groups(
        0,
        need,
        &groups,
        &suffix_avail,
        &mut takes,
        &ineligible,
        s,
        idx,
        ctx,
        failed_memo,
        nodes_left,
    );
    if result == PlacementFeasibility::Infeasible && failed_memo.len() < MAX_PLACEMENT_MEMO_ENTRIES
    {
        failed_memo.insert(memo_key);
    }
    result
}
