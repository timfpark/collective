//! Unit tests for the `stage2` module covering the exact post-departure
//! placement solver and piecewise-constant durable storage integration.

use std::collections::BTreeSet;

use super::placement::{
    MAX_PLACEMENT_SEARCH_NODES, PlacementSearchError, SurvivingHostPlacement,
    max_achievable_redundancy, max_achievable_redundancy_with_budget,
};
use super::{DurableStorageSample, DurableStorageTimeline};

fn unpinned_hosts(caps: &[u64]) -> Vec<SurvivingHostPlacement> {
    caps.iter()
        .map(|&free_capacity| SurvivingHostPlacement {
            free_capacity,
            mandatory_objects: BTreeSet::new(),
        })
        .collect()
}

#[test]
fn max_achievable_redundancy_rejects_fragmented_impossible_targets() {
    // Fragmented-budget case: 3 distinct 4096-byte leaves plus a small root
    // (~250 B), two full holders and two 7000-byte hosts. Aggregate capacity
    // and individual-fit both permit k=3, yet each 7000-byte host holds at
    // most one leaf, so at most 8 leaf replicas fit instead of 9 -> k=2.
    let objects = [4130, 4130, 4130, 250];
    let hosts = unpinned_hosts(&[1_048_576, 1_048_576, 7000, 7000]);
    assert_eq!(max_achievable_redundancy(3, &objects, &hosts), Ok(2));

    // When one small host can hold two leaves + root (9000 B) and the other
    // holds the third leaf (5000 B), k=3 IS physically achievable.
    let feasible_hosts = unpinned_hosts(&[1_048_576, 1_048_576, 9000, 5000]);
    assert_eq!(
        max_achievable_redundancy(3, &objects, &feasible_hosts),
        Ok(3)
    );
}

#[test]
fn max_achievable_redundancy_handles_non_prefix_bin_packing_and_distinct_host_copies() {
    // Every prefix count and byte bound passes for [5, 5, 4, 4, 4] into
    // [8, 8, 8] (total 22 <= 24), yet the two 5s occupy two bins that can
    // fit no 4s, leaving all three 4s for one 8-byte bin -> impossible.
    assert_eq!(
        max_achievable_redundancy(1, &[5, 5, 4, 4, 4], &unpinned_hosts(&[8, 8, 8])),
        Ok(0)
    );

    // Feasible tight packing [7,4,2], [5,5,3], [4,4,3,2] into three 13-byte
    // bins where greedy heuristics fail and exact DFS proves feasibility.
    let hard_sizes = [7, 5, 5, 4, 4, 4, 3, 3, 2, 2];
    let hard_hosts = unpinned_hosts(&[13, 13, 13]);
    assert_eq!(
        max_achievable_redundancy(1, &hard_sizes, &hard_hosts),
        Ok(1)
    );

    // Distinct-host constraint: three 5-byte objects on three 10-byte hosts
    // can achieve k=2 ({A,B}, {A,C}, {B,C}) but not k=3 (at most 6 slots < 9).
    assert_eq!(
        max_achievable_redundancy(3, &[5, 5, 5], &unpinned_hosts(&[10, 10, 10])),
        Ok(2)
    );

    // One 15-byte full host + two 5-byte hosts can hold k=1 full copy plus
    // only 2 of 3 objects for the second copy -> effective k=1, not 2.
    assert_eq!(
        max_achievable_redundancy(2, &[5, 5, 5], &unpinned_hosts(&[15, 5, 5])),
        Ok(1)
    );
}

#[test]
fn max_achievable_redundancy_preserves_mandatory_pinned_placements() {
    // Depth-0 retained-edition case: old leaf (obj 0) is pinned on hosts
    // 0, 1, 2; new leaf (obj 1) is pinned on host 0; hosts 1 and 2 have
    // remaining free capacity < 4130 after their mandatory pinned old leaf.
    // Only host 0 can hold obj 1 -> effective k_target is 1, never 2.
    let objects = [4130, 4130];
    let hosts = vec![
        SurvivingHostPlacement {
            free_capacity: 1_000_000,
            mandatory_objects: BTreeSet::from([0, 1]),
        },
        SurvivingHostPlacement {
            free_capacity: 2_800,
            mandatory_objects: BTreeSet::from([0]),
        },
        SurvivingHostPlacement {
            free_capacity: 2_800,
            mandatory_objects: BTreeSet::from([0]),
        },
    ];
    assert_eq!(max_achievable_redundancy(2, &objects, &hosts), Ok(1));

    // Distinct-host prohibition for mandatory copies: host 0 already holds
    // mandatory obj 0 (size 5) with 5 free bytes; host 1 holds nothing with
    // 5 free bytes. Placing a second copy of obj 0 on host 0 is forbidden,
    // so obj 0 consumes host 1's 5 bytes, leaving no second slot for obj 1.
    let pair_hosts_impossible = vec![
        SurvivingHostPlacement {
            free_capacity: 5,
            mandatory_objects: BTreeSet::from([0]),
        },
        SurvivingHostPlacement {
            free_capacity: 5,
            mandatory_objects: BTreeSet::new(),
        },
    ];
    assert_eq!(
        max_achievable_redundancy(2, &[5, 5], &pair_hosts_impossible),
        Ok(1)
    );

    // Giving host 1 10 free bytes allows obj 0 -> host 1 and obj 1 -> {0, 1}.
    let pair_hosts_feasible = vec![
        SurvivingHostPlacement {
            free_capacity: 5,
            mandatory_objects: BTreeSet::from([0]),
        },
        SurvivingHostPlacement {
            free_capacity: 10,
            mandatory_objects: BTreeSet::new(),
        },
    ];
    assert_eq!(
        max_achievable_redundancy(2, &[5, 5], &pair_hosts_feasible),
        Ok(2)
    );

    // Cyclic distinct-host placement: each host pins a different object and
    // has room for one extra object -> k=2 achievable via cyclic rotation,
    // k=3 impossible.
    let cyclic_hosts = vec![
        SurvivingHostPlacement {
            free_capacity: 5,
            mandatory_objects: BTreeSet::from([0]),
        },
        SurvivingHostPlacement {
            free_capacity: 5,
            mandatory_objects: BTreeSet::from([1]),
        },
        SurvivingHostPlacement {
            free_capacity: 5,
            mandatory_objects: BTreeSet::from([2]),
        },
    ];
    assert_eq!(
        max_achievable_redundancy(3, &[5, 5, 5], &cyclic_hosts),
        Ok(2)
    );
}

#[test]
fn max_achievable_redundancy_handles_parity_case_and_errors_on_search_exhaustion() {
    // 1. Concrete feasible residual k=1 parity case: B = 262_144, capacities
    // [48B - 2, 22B + 1], objects [2B + 1], [B + 2^i for i=1..=17], and 50
    // objects of size B. GCD rounding proves the impossible branch immediately
    // and recovers the exact target Ok(1), never silently downgrading to 0.
    let b: u64 = 262_144;
    let parity_caps = unpinned_hosts(&[48 * b - 2, 22 * b + 1]);
    let mut parity_objects = Vec::with_capacity(68);
    parity_objects.push(2 * b + 1);
    for i in 1..=17u32 {
        parity_objects.push(b + (1u64 << i));
    }
    parity_objects.extend(std::iter::repeat_n(b, 50));
    assert_eq!(
        max_achievable_redundancy(1, &parity_objects, &parity_caps),
        Ok(1)
    );
    // Under a 1-node search budget that cannot reach the feasible branch,
    // the solver must return Err(PlacementSearchError), never Ok(0).
    assert_eq!(
        max_achievable_redundancy_with_budget(1, &parity_objects, &parity_caps, 1),
        Err(PlacementSearchError {
            configured_k_target: 1,
            unresolved_k: 1,
            node_budget: 1,
        })
    );

    // 2. Feasible residual k=1 instance that exhausts the full production
    // search budget (MAX_PLACEMENT_SEARCH_NODES = 100_000):
    // B = 1_048_576, capacities [50B - 4, 21B + 2], objects [2B + 1],
    // [B + 2^i for i=2..=19], 50 objects of size B, and a single 1-byte
    // object (forcing suffix_gcd == 1 across all 18 powers of two).
    // Exact witness:
    //   Bin 0 (50B - 4): all 18 (B + 2^i) items (19B - 4) + 31 * B = 50B - 4.
    //   Bin 1 (21B + 2): (2B + 1) + 19 * B + 1 = 21B + 2.
    // Putting (2B + 1) on Bin 0 first creates an impossible mod-4 branch
    // with 2^18 = 262,144 > 100,000 distinct states. Must error explicitly
    // instead of silently downgrading k_target to 0.
    let big_b: u64 = 1_048_576;
    let exhaust_caps = unpinned_hosts(&[50 * big_b - 4, 21 * big_b + 2]);
    let mut exhaust_objects = Vec::with_capacity(70);
    exhaust_objects.push(2 * big_b + 1);
    let mut pow_sum: u64 = 0;
    for i in 2..=19u32 {
        let v = big_b + (1u64 << i);
        pow_sum += v;
        exhaust_objects.push(v);
    }
    exhaust_objects.extend(std::iter::repeat_n(big_b, 50));
    exhaust_objects.push(1);
    // Verify exact feasible witness sums before invoking solver.
    assert_eq!(pow_sum + 31 * big_b, 50 * big_b - 4);
    assert_eq!((2 * big_b + 1) + 19 * big_b + 1, 21 * big_b + 2);

    assert_eq!(
        max_achievable_redundancy(1, &exhaust_objects, &exhaust_caps),
        Err(PlacementSearchError {
            configured_k_target: 1,
            unresolved_k: 1,
            node_budget: MAX_PLACEMENT_SEARCH_NODES,
        })
    );
}

#[test]
fn durable_storage_timeline_integrate_range_clips_post_grace_subwindows_exactly() {
    let samples = vec![
        DurableStorageSample {
            at_ns: 0,
            total_honest_durable_bytes: 100,
            total_honest_durable_object_bytes: 100,
            total_honest_durable_metadata_bytes: 0,
            surviving_honest_hosts: 2,
            u_corpus_bytes: 50,
        },
        DurableStorageSample {
            at_ns: 1_000,
            total_honest_durable_bytes: 150,
            total_honest_durable_object_bytes: 150,
            total_honest_durable_metadata_bytes: 0,
            surviving_honest_hosts: 2,
            u_corpus_bytes: 75,
        },
        DurableStorageSample {
            at_ns: 3_000,
            total_honest_durable_bytes: 120,
            total_honest_durable_object_bytes: 120,
            total_honest_durable_metadata_bytes: 0,
            surviving_honest_hosts: 2,
            u_corpus_bytes: 50,
        },
    ];
    let tl = DurableStorageTimeline::from_samples(500, 5_000, samples);
    assert_eq!(
        tl.integrate_range(500, 5_000),
        (tl.window_durable_byte_ns, tl.window_u_corpus_byte_ns)
    );
    // Exact post-grace window [3_000, 5_000] (2_000 ns at 120 B durable / 50 B corpus).
    assert_eq!(tl.integrate_range(3_000, 5_000), (240_000, 100_000));
    // Sub-window starting inside a piecewise-constant segment [2_000, 4_000].
    assert_eq!(
        tl.integrate_range(2_000, 4_000),
        (150 * 1_000 + 120 * 1_000, 75 * 1_000 + 50 * 1_000)
    );
    // Empty / past-end ranges return (0, 0).
    assert_eq!(tl.integrate_range(5_000, 5_000), (0, 0));
    assert_eq!(tl.integrate_range(6_000, 5_000), (0, 0));
}

#[test]
fn wire_byte_split_classifies_shard_control_vs_payload_ops_accurately() {
    use std::collections::BTreeMap;

    use collective_host::{
        OP_ANNOUNCE_ROOT, OP_ANNOUNCE_SHARD, OP_GET_MANIFEST_PAGE, OP_GET_OBJECT,
        OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS, OP_HAS_OBJECT, OP_HAS_SHARD, OP_LIST_ROOTS,
        OP_LIST_SHARDS,
    };
    use collective_sim::OperationWireTelemetry;

    use super::{WireByteSplit, is_control_plane_op};

    assert!(!is_control_plane_op(&OP_GET_OBJECT));
    assert!(!is_control_plane_op(&OP_GET_SHARD_OBJECTS));
    for op in [
        &OP_HAS_OBJECT,
        &OP_LIST_ROOTS,
        &OP_ANNOUNCE_ROOT,
        &OP_HAS_SHARD,
        &OP_LIST_SHARDS,
        &OP_ANNOUNCE_SHARD,
        &OP_GET_SHARD_DESCRIPTOR,
        &OP_GET_MANIFEST_PAGE,
    ] {
        assert!(is_control_plane_op(op), "{op} must be control-plane");
    }

    let mut per_op = BTreeMap::new();
    per_op.insert(
        OP_GET_SHARD_OBJECTS,
        OperationWireTelemetry {
            tx_bytes: 120,
            rx_bytes: 8_000,
        },
    );
    per_op.insert(
        OP_GET_SHARD_DESCRIPTOR,
        OperationWireTelemetry {
            tx_bytes: 36,
            rx_bytes: 200,
        },
    );
    per_op.insert(
        OP_GET_MANIFEST_PAGE,
        OperationWireTelemetry {
            tx_bytes: 36,
            rx_bytes: 300,
        },
    );
    per_op.insert(
        OP_LIST_SHARDS,
        OperationWireTelemetry {
            tx_bytes: 1,
            rx_bytes: 40,
        },
    );
    let split = WireByteSplit::from_per_operation(&per_op);
    assert_eq!(split.payload_tx_bytes, 120);
    assert_eq!(split.payload_rx_bytes, 8_000);
    assert_eq!(split.control_tx_bytes, 73);
    assert_eq!(split.control_rx_bytes, 540);
}
