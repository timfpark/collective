//! Bounded history walks, cycles, and key discovery across shared ancestors.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_host::{
    Commit, CommitBounds, CommitOptions, CommitParentRef, DagNodeEdit, EditOptions, FnCommitLoader,
    HistoryWalkOptions, HostConfig, LoadedCommit, ObjectEncryption, RetireOptions,
    walk_commit_history_with_loader,
};
use collective_object::{Cid, ObjectRef};
use collective_storage::{CompletenessStatus, LocalStore, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{
    CountingGetStore, TestNet, block_on_ready, check_completeness, write_sample_tree,
};

#[test]
fn walk_commit_history_handles_genesis_merges_bounds_retired_parents_and_remote_fetch() {
    let net = TestNet::new();
    let archive_id = PeerId::new("archive-peer");
    let archive_store = Arc::new(MemoryLocalStore::unlimited());
    let archive = net.register_host(
        HostConfig::new(archive_id.clone()),
        20,
        Arc::clone(&archive_store),
    );

    let local_store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.register_host(
        HostConfig::new(PeerId::new("local-branch")).with_known_peers([archive_id]),
        21,
        Arc::clone(&local_store),
    );

    // Build a 4-commit diamond merge graph locally:
    //        C4 (merge: [C2a, C2b])
    //        /  \
    //      C2a  C2b
    //        \  /
    //         C1 (genesis)
    let r1 = write_sample_tree(&host, ObjectEncryption::Public, b"v1").root_ref;
    let c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "genesis",
        &CommitOptions::new(),
    ))
    .unwrap();

    // Genesis walk.
    let w_genesis =
        block_on_ready(host.walk_commit_history(&c1.commit_ref, &HistoryWalkOptions::new()))
            .unwrap();
    assert_eq!(w_genesis.visited_cids(), vec![c1.commit_ref.cid().clone()]);
    assert_eq!(w_genesis.entries[0].depth, 0);
    assert!(w_genesis.stopped_parents.is_empty());
    assert!(!w_genesis.truncated);

    let r2a = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["a"], b"branch-a"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;
    let r2b = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["a"], b"branch-b"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;
    let r4 = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["a"], b"merged"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;

    let c2a = block_on_ready(host.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r2a.clone(),
        "branch a",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c2b = block_on_ready(host.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r2b.clone(),
        "branch b",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c4 = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::bare(c2a.commit_ref.cid().clone()),
            CommitParentRef::bare(c2b.commit_ref.cid().clone()),
        ],
        r4.clone(),
        "merge a and b",
        &CommitOptions::new(),
    ))
    .unwrap();

    // Copy C1 to archive peer so we can later test remote recovery after local retirement.
    let c1_raw = local_store.get_durable_object(c1.commit_ref.cid()).unwrap();
    block_on_ready(archive_store.put_object(c1.commit_ref.cid(), c1_raw)).unwrap();
    block_on_ready(archive_store.flush()).unwrap();

    net.clear_peer_calls();

    // Full merge-diamond walk: deterministic BFS order preserving writer parent
    // order [C4, C2a, C2b, C1], visiting shared ancestor C1 strictly once!
    let w_merge =
        block_on_ready(host.walk_commit_history(&c4.commit_ref, &HistoryWalkOptions::new()))
            .unwrap();
    assert_eq!(
        w_merge.visited_cids(),
        vec![
            c4.commit_ref.cid().clone(),
            c2a.commit_ref.cid().clone(),
            c2b.commit_ref.cid().clone(),
            c1.commit_ref.cid().clone(),
        ]
    );
    assert_eq!(
        w_merge.entries.iter().map(|e| e.depth).collect::<Vec<_>>(),
        vec![0, 1, 1, 2]
    );
    assert_eq!(w_merge.telemetry.local_hits, 4);
    assert_eq!(w_merge.telemetry.remote_fetches, 0);
    assert!(w_merge.stopped_parents.is_empty());
    assert!(!w_merge.truncated);
    assert_eq!(net.total_peer_calls(), 0);

    // Bounded walk: max_commits = 0, max_commits = 2, and max_depth = 1.
    let w_zero = block_on_ready(host.walk_commit_history(
        &c4.commit_ref,
        &HistoryWalkOptions::new().with_max_commits(0),
    ))
    .unwrap();
    assert!(w_zero.entries.is_empty());
    assert!(w_zero.truncated);

    let w_cap2 = block_on_ready(host.walk_commit_history(
        &c4.commit_ref,
        &HistoryWalkOptions::new().with_max_commits(2),
    ))
    .unwrap();
    assert_eq!(
        w_cap2.visited_cids(),
        vec![c4.commit_ref.cid().clone(), c2a.commit_ref.cid().clone()]
    );
    assert!(w_cap2.truncated);

    let w_depth1 = block_on_ready(
        host.walk_commit_history(&c4.commit_ref, &HistoryWalkOptions::new().with_max_depth(1)),
    )
    .unwrap();
    assert_eq!(
        w_depth1.visited_cids(),
        vec![
            c4.commit_ref.cid().clone(),
            c2a.commit_ref.cid().clone(),
            c2b.commit_ref.cid().clone(),
        ]
    );
    assert!(w_depth1.truncated);

    // Retire & GC C1, R1, C2a, and R2a locally; C4 and C2b remain pinned.
    let retired = block_on_ready(host.retire_roots(
        &[
            c1.commit_ref.cid().clone(),
            r1.cid().clone(),
            c2a.commit_ref.cid().clone(),
            r2a.cid().clone(),
        ],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert!(retired.deleted_cids.contains(c1.commit_ref.cid()));
    assert!(retired.deleted_cids.contains(c2a.commit_ref.cid()));

    // C4 and C2b BOTH remain CompleteCopy even with C1 and C2a deleted!
    assert_eq!(
        check_completeness(&local_store, c4.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        block_on_ready(host.root_completeness(c4.commit_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&local_store, c2b.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );

    // Offline walk from C4: visits C4 and C2b, cleanly reports retired C2a and
    // C1 as UnavailableLocally (0 peer traffic) without marking C4 incomplete!
    net.clear_peer_calls();
    let w_retired =
        block_on_ready(host.walk_commit_history(&c4.commit_ref, &HistoryWalkOptions::new()))
            .unwrap();
    assert_eq!(
        w_retired.visited_cids(),
        vec![c4.commit_ref.cid().clone(), c2b.commit_ref.cid().clone()]
    );
    assert!(!w_retired.truncated);
    assert_eq!(
        w_retired.unavailable_parents(),
        vec![c2a.commit_ref.cid(), c1.commit_ref.cid()]
    );
    assert_eq!(net.total_peer_calls(), 0);

    // Remote-assisted walk from C2b recovers C1 from archive_peer!
    let w_remote = block_on_ready(host.walk_commit_history(
        &c2b.commit_ref,
        &HistoryWalkOptions::new().with_allow_remote_fetch(true),
    ))
    .unwrap();
    assert_eq!(
        w_remote.visited_cids(),
        vec![c2b.commit_ref.cid().clone(), c1.commit_ref.cid().clone()]
    );
    assert_eq!(w_remote.telemetry.local_hits, 1);
    assert_eq!(w_remote.telemetry.remote_fetches, 1);
    assert!(w_remote.stopped_parents.is_empty());
    let _ = archive;
}

#[test]
fn walk_commit_history_terminates_on_synthetic_cycles_and_handles_diamond_key_upgrades() {
    let bounds = CommitBounds::DRAFT_DEFAULT;
    let r = ObjectRef::public(Cid::from_draft_sha256(b"data-root"));
    let cid_a = Cid::from_draft_sha256(b"synthetic-commit-a");
    let cid_b = Cid::from_draft_sha256(b"synthetic-commit-b");
    let cid_c = Cid::from_draft_sha256(b"synthetic-commit-c");

    // 3a. Self-loop A -> A terminates in exactly 1 load without truncation.
    let self_loop = Commit::new(
        r.clone(),
        vec![CommitParentRef::bare(cid_a.clone())],
        None,
        "self-loop",
        None,
        &bounds,
    )
    .unwrap();
    let mut loads = 0usize;
    let mut self_loader = FnCommitLoader::new(|_depth, obj_ref: &ObjectRef| {
        loads += 1;
        assert_eq!(obj_ref.cid(), &cid_a);
        Ok(LoadedCommit {
            encrypted: false,
            commit: self_loop.clone(),
        })
    });
    let w_self = block_on_ready(walk_commit_history_with_loader(
        &ObjectRef::public(cid_a.clone()),
        &HistoryWalkOptions::new().with_max_commits(1),
        &mut self_loader,
    ))
    .unwrap();
    assert_eq!(loads, 1);
    assert_eq!(w_self.visited_cids(), vec![cid_a.clone()]);
    assert!(!w_self.truncated);

    // 3b. 3-node synthetic cycle A -> B -> C -> A terminates in exactly 3 loads.
    let commit_a = Commit::new(
        r.clone(),
        vec![CommitParentRef::bare(cid_b.clone())],
        None,
        "A",
        None,
        &bounds,
    )
    .unwrap();
    let commit_b = Commit::new(
        r.clone(),
        vec![CommitParentRef::bare(cid_c.clone())],
        None,
        "B",
        None,
        &bounds,
    )
    .unwrap();
    let commit_c = Commit::new(
        r.clone(),
        vec![CommitParentRef::bare(cid_a.clone())],
        None,
        "C",
        None,
        &bounds,
    )
    .unwrap();
    let mut graph: BTreeMap<Cid, Commit> = BTreeMap::new();
    graph.insert(cid_a.clone(), commit_a);
    graph.insert(cid_b.clone(), commit_b);
    graph.insert(cid_c.clone(), commit_c);

    let mut cycle_loads = 0usize;
    let mut cycle_loader = FnCommitLoader::new(|_depth, obj_ref: &ObjectRef| {
        cycle_loads += 1;
        Ok(LoadedCommit {
            encrypted: false,
            commit: graph.get(obj_ref.cid()).unwrap().clone(),
        })
    });
    let w_cycle = block_on_ready(walk_commit_history_with_loader(
        &ObjectRef::public(cid_a.clone()),
        &HistoryWalkOptions::new(),
        &mut cycle_loader,
    ))
    .unwrap();
    assert_eq!(cycle_loads, 3);
    assert_eq!(w_cycle.visited_cids(), vec![cid_a, cid_b, cid_c]);
    assert!(!w_cycle.truncated);
    assert!(w_cycle.stopped_parents.is_empty());

    // 3c. Real Host encrypted diamond where parent 0 is Bare(C1) (initially
    //     MissingPermission) and parent 1 leads to Keyed(C1, K_C1) -> upgrades
    //     C1 at its minimum discovered depth (1), regardless of parent order,
    //     so max_depth = 1 visits C1 and max_depth = 2 reaches C1's parent C0!
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(HostConfig::new(PeerId::new("diamond-keys")), 30, store);
    let r_priv = write_sample_tree(&host, ObjectEncryption::Keyed, b"priv").root_ref;

    let c0 = block_on_ready(host.commit_edition(
        Vec::new(),
        r_priv.clone(),
        "enc c0 genesis",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c1 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            c0.commit_ref.cid().clone(),
            c0.commit_ref.key().unwrap().clone(),
        )],
        r_priv.clone(),
        "enc c1 with keyed c0",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c2 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            c1.commit_ref.cid().clone(),
            c1.commit_ref.key().unwrap().clone(),
        )],
        r_priv.clone(),
        "enc c2 with keyed c1",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c3_bare_first = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::bare(c1.commit_ref.cid().clone()),
            CommitParentRef::keyed(
                c2.commit_ref.cid().clone(),
                c2.commit_ref.key().unwrap().clone(),
            ),
        ],
        r_priv.clone(),
        "merge bare c1 + keyed c2",
        &CommitOptions::new(),
    ))
    .unwrap();
    let c3_keyed_first = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::keyed(
                c2.commit_ref.cid().clone(),
                c2.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::bare(c1.commit_ref.cid().clone()),
        ],
        r_priv.clone(),
        "merge keyed c2 + bare c1",
        &CommitOptions::new(),
    ))
    .unwrap();

    for c3 in [&c3_bare_first, &c3_keyed_first] {
        // Unlimited depth: C1 is reported at depth 1 (not 2) and C0 at depth 2.
        let w_full =
            block_on_ready(host.walk_commit_history(&c3.commit_ref, &HistoryWalkOptions::new()))
                .unwrap();
        assert_eq!(
            w_full
                .entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect::<Vec<_>>(),
            vec![
                (c3.commit_ref.cid().clone(), 0),
                (c2.commit_ref.cid().clone(), 1),
                (c1.commit_ref.cid().clone(), 1),
                (c0.commit_ref.cid().clone(), 2),
            ]
        );
        assert!(w_full.stopped_parents.is_empty());
        assert!(!w_full.truncated);

        // max_depth = 1: C1 is upgraded at depth 1 and visited (not MissingPermission);
        // C0 (depth 2) is truncated.
        let w_d1 = block_on_ready(
            host.walk_commit_history(&c3.commit_ref, &HistoryWalkOptions::new().with_max_depth(1)),
        )
        .unwrap();
        assert_eq!(
            w_d1.entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect::<Vec<_>>(),
            vec![
                (c3.commit_ref.cid().clone(), 0),
                (c2.commit_ref.cid().clone(), 1),
                (c1.commit_ref.cid().clone(), 1),
            ]
        );
        assert!(w_d1.stopped_parents.is_empty());
        assert!(w_d1.truncated);

        // max_depth = 2: C1's own parent C0 is reachable at depth 2!
        let w_d2 = block_on_ready(
            host.walk_commit_history(&c3.commit_ref, &HistoryWalkOptions::new().with_max_depth(2)),
        )
        .unwrap();
        assert_eq!(
            w_d2.entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect::<Vec<_>>(),
            vec![
                (c3.commit_ref.cid().clone(), 0),
                (c2.commit_ref.cid().clone(), 1),
                (c1.commit_ref.cid().clone(), 1),
                (c0.commit_ref.cid().clone(), 2),
            ]
        );
        assert!(w_d2.stopped_parents.is_empty());
        assert!(!w_d2.truncated);
    }

    // 3d. Bare-only encrypted parent stops with MissingPermission unless
    //     caller supplies extra_commit_keys.
    let c_bare_only = block_on_ready(host.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r_priv,
        "bare link to enc c1",
        &CommitOptions::new(),
    ))
    .unwrap();
    let w_no_key = block_on_ready(
        host.walk_commit_history(&c_bare_only.commit_ref, &HistoryWalkOptions::new()),
    )
    .unwrap();
    assert_eq!(
        w_no_key.visited_cids(),
        vec![c_bare_only.commit_ref.cid().clone()]
    );
    assert_eq!(
        w_no_key.missing_permission_parents(),
        vec![c1.commit_ref.cid()]
    );

    let w_with_extra = block_on_ready(host.walk_commit_history(
        &c_bare_only.commit_ref,
        &HistoryWalkOptions::new().with_extra_commit_key(
            c1.commit_ref.cid().clone(),
            c1.commit_ref.key().unwrap().clone(),
        ),
    ))
    .unwrap();
    assert_eq!(
        w_with_extra.visited_cids(),
        vec![
            c_bare_only.commit_ref.cid().clone(),
            c1.commit_ref.cid().clone(),
            c0.commit_ref.cid().clone(),
        ]
    );
    assert!(w_with_extra.stopped_parents.is_empty());
}

#[test]
fn walk_commit_history_propagates_delayed_key_minimum_depth_through_verified_ancestors() {
    let net = TestNet::new();
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    let counting_store = Arc::new(CountingGetStore::new(Arc::clone(&raw_store)));
    let host = net.host(
        HostConfig::new(PeerId::new("delayed-key-prop")),
        97,
        Arc::clone(&counting_store),
    );
    let r_priv = write_sample_tree(&host, ObjectEncryption::Keyed, b"delayed-prop").root_ref;
    let commit_opts = CommitOptions::new().with_record_local_tip(false);

    let keyed_parent = |published: &collective_host::PublishedCommit| {
        CommitParentRef::keyed(
            published.commit_ref.cid().clone(),
            published.commit_ref.key().unwrap().clone(),
        )
    };

    // Build both variants of the delayed-key graph:
    //   T -> [Bare(A), Keyed(B)], B -> C, C -> [X, Y] or [Y, X],
    //   Y -> A, A -> X, X -> Z (and optionally Z -> W for depth-4 truncation).
    for with_depth_four_parent in [false, true] {
        let w = if with_depth_four_parent {
            Some(
                block_on_ready(host.commit_edition(
                    Vec::new(),
                    r_priv.clone(),
                    "W genesis",
                    &commit_opts,
                ))
                .unwrap(),
            )
        } else {
            None
        };
        let z_parents = w.iter().map(keyed_parent).collect::<Vec<_>>();
        let z = block_on_ready(host.commit_edition(
            z_parents,
            r_priv.clone(),
            if with_depth_four_parent {
                "Z with parent W"
            } else {
                "Z genesis"
            },
            &commit_opts,
        ))
        .unwrap();
        let x = block_on_ready(host.commit_edition(
            vec![keyed_parent(&z)],
            r_priv.clone(),
            "X -> Z",
            &commit_opts,
        ))
        .unwrap();
        let a = block_on_ready(host.commit_edition(
            vec![keyed_parent(&x)],
            r_priv.clone(),
            "A -> X",
            &commit_opts,
        ))
        .unwrap();
        let y = block_on_ready(host.commit_edition(
            vec![keyed_parent(&a)],
            r_priv.clone(),
            "Y -> A",
            &commit_opts,
        ))
        .unwrap();
        let c_xy = block_on_ready(host.commit_edition(
            vec![keyed_parent(&x), keyed_parent(&y)],
            r_priv.clone(),
            "C -> [X, Y]",
            &commit_opts,
        ))
        .unwrap();
        let c_yx = block_on_ready(host.commit_edition(
            vec![keyed_parent(&y), keyed_parent(&x)],
            r_priv.clone(),
            "C -> [Y, X]",
            &commit_opts,
        ))
        .unwrap();

        for c in [&c_xy, &c_yx] {
            let b = block_on_ready(host.commit_edition(
                vec![keyed_parent(c)],
                r_priv.clone(),
                "B -> C",
                &commit_opts,
            ))
            .unwrap();
            let t = block_on_ready(host.commit_edition(
                vec![
                    CommitParentRef::bare(a.commit_ref.cid().clone()),
                    keyed_parent(&b),
                ],
                r_priv.clone(),
                "T -> [Bare(A), Keyed(B)]",
                &commit_opts,
            ))
            .unwrap();

            let expected_depths = BTreeMap::from([
                (t.commit_ref.cid().clone(), 0),
                (a.commit_ref.cid().clone(), 1),
                (b.commit_ref.cid().clone(), 1),
                (c.commit_ref.cid().clone(), 2),
                (x.commit_ref.cid().clone(), 2),
                (y.commit_ref.cid().clone(), 3),
                (z.commit_ref.cid().clone(), 3),
            ]);

            // max_depth = 3: X MUST be lowered to depth 2 and Z MUST be visited
            // at depth 3 in both parent orders, without loading X twice!
            counting_store.clear_reads();
            let walk_d3 =
                block_on_ready(host.walk_commit_history(
                    &t.commit_ref,
                    &HistoryWalkOptions::new().with_max_depth(3),
                ))
                .unwrap();
            let actual_depths: BTreeMap<Cid, usize> = walk_d3
                .entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect();
            assert_eq!(walk_d3.entries.len(), 7);
            assert_eq!(actual_depths, expected_depths);
            assert!(walk_d3.stopped_parents.is_empty());
            assert_eq!(walk_d3.truncated, with_depth_four_parent);

            let x_loads = counting_store
                .reads()
                .into_iter()
                .filter(|cid| cid == x.commit_ref.cid())
                .count();
            assert_eq!(x_loads, 1, "verified commit X must never be loaded twice");

            // max_commits = 7 with max_depth = 3: X is not counted twice
            // against max_commits, so all 7 commits including Z are visited.
            let walk_cap7 = block_on_ready(
                host.walk_commit_history(
                    &t.commit_ref,
                    &HistoryWalkOptions::new()
                        .with_max_depth(3)
                        .with_max_commits(7),
                ),
            )
            .unwrap();
            let cap7_depths: BTreeMap<Cid, usize> = walk_cap7
                .entries
                .iter()
                .map(|e| (e.cid.clone(), e.depth))
                .collect();
            assert_eq!(cap7_depths, expected_depths);
            assert_eq!(walk_cap7.truncated, with_depth_four_parent);

            // When Z -> W exists, max_depth = 4 reaches W at depth 4 cleanly.
            if let Some(w_commit) = &w {
                let walk_d4 = block_on_ready(host.walk_commit_history(
                    &t.commit_ref,
                    &HistoryWalkOptions::new().with_max_depth(4),
                ))
                .unwrap();
                let mut expected_d4 = expected_depths.clone();
                expected_d4.insert(w_commit.commit_ref.cid().clone(), 4);
                let actual_d4: BTreeMap<Cid, usize> = walk_d4
                    .entries
                    .iter()
                    .map(|e| (e.cid.clone(), e.depth))
                    .collect();
                assert_eq!(actual_d4, expected_d4);
                assert!(walk_d4.stopped_parents.is_empty());
                assert!(!walk_d4.truncated);
            }
        }

        // With max_commits = 6 on C -> [X, Y], X is still corrected to depth 2
        // while Z stays unvisited and truncated = true.
        if !with_depth_four_parent {
            let b = block_on_ready(host.commit_edition(
                vec![keyed_parent(&c_xy)],
                r_priv.clone(),
                "B -> C_xy cap6",
                &commit_opts,
            ))
            .unwrap();
            let t = block_on_ready(host.commit_edition(
                vec![
                    CommitParentRef::bare(a.commit_ref.cid().clone()),
                    keyed_parent(&b),
                ],
                r_priv.clone(),
                "T cap6",
                &commit_opts,
            ))
            .unwrap();
            let walk_cap6 = block_on_ready(
                host.walk_commit_history(
                    &t.commit_ref,
                    &HistoryWalkOptions::new()
                        .with_max_depth(3)
                        .with_max_commits(6),
                ),
            )
            .unwrap();
            assert_eq!(walk_cap6.entries.len(), 6);
            assert!(
                walk_cap6
                    .entries
                    .iter()
                    .any(|e| e.cid == *x.commit_ref.cid() && e.depth == 2)
            );
            assert!(!walk_cap6.contains_commit(z.commit_ref.cid()));
            assert!(walk_cap6.truncated);
        }
    }
}
