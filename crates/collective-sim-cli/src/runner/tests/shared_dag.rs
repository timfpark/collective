//! ADR 0014 intra-edition shared-leaf and shared-subtree DAG diamond tests.

use collective_host::PublishAccessEnvelope;

use crate::dag_workload::publish_synthetic_dag;
use crate::stage2::{ActiveEdition, LogicalLeafEntry};

use crate::runner::lifecycle::resolve_dag_leaf_path;
use crate::runner::*;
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
                publish_synthetic_dag(&pub_host, &dag_spec, &mut size_rng, None, 0).await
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
                    0,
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
            publish_synthetic_dag(&pub_host, &dag_spec, &mut size_rng, None, 0).await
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
    let (col_a, col_b) = same_slot_pair
        .expect("64 deterministic 1-byte leaves must contain a same-slot cross-parent collision");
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
    let runtime_err = run_single_seed(&var_short_manifest, &profile, 9120)
        .expect_err("variable 1..2-byte public sharing collision must fail explicitly at runtime");
    assert!(
        runtime_err.message.contains("max_fan_in") || runtime_err.message.contains("identical CID"),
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
