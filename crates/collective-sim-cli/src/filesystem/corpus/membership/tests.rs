use std::collections::BTreeSet;

use super::*;

fn workload(count: u32, draw: Draw) -> Json {
    let population = Population::new(count, draw).unwrap();
    let Generation::Complete(workload) = population.generate(count).unwrap() else {
        panic!("unexpected truncation");
    };
    workload
}

#[test]
fn streamed_roots_match_materialized_snapshots_and_share_subtrees_not_pages() {
    let population = Population::new(9, Draw::default()).unwrap();
    let mut names = BTreeSet::new();
    let mut roots = BTreeSet::new();
    let mut pages = BTreeSet::new();
    let mut shared = BTreeSet::new();
    for i in 0..9 {
        let member = population.member(i).unwrap();
        let graph = member.materialize().unwrap();
        assert!(graph.root.is_public());
        assert!(roots.insert(graph.root.cid().clone()));
        assert!(names.insert(member.alias));
        assert!(pages.insert(member.page));
        if let Some(entry) = graph.listing().unwrap().lookup("archive").unwrap() {
            shared.insert(entry.child.cid().clone());
        }
    }
    assert_eq!(shared.len(), 1);
    assert!(population.aliases().eq(names));
    assert!(population.member(9).is_err());
    let first = population.member(0).unwrap();
    let revised = population.member(2).unwrap();
    assert_eq!(first.suggestion(), revised.suggestion());
    assert_ne!(first.alias, revised.alias);
    assert!(!roots.contains(&population.make(Archive::Notices).unwrap().root));
}

#[test]
fn request_draw_changes_access_not_inputs_and_pair_order_is_preserved() {
    let original = workload(8, Draw::default());
    let fields = original.as_object().unwrap();
    let changed = workload(
        8,
        Draw {
            request: 286,
            paired: vec![1003, 1001],
            ..Draw::default()
        },
    );
    let other = changed.as_object().unwrap();
    assert_eq!(fields["input_sha256"], other["input_sha256"]);
    assert_ne!(fields["operations_sha256"], other["operations_sha256"]);
    assert_eq!(
        other["paired_seeds"],
        Json::Array(vec![Json::uint(1003), Json::uint(1001)])
    );

    let changed = workload(
        8,
        Draw {
            data: 206,
            ..Draw::default()
        },
    );
    let changed = changed.as_object().unwrap();
    assert_ne!(
        fields["inputs"].as_object().unwrap()["bindings_sha256"],
        changed["inputs"].as_object().unwrap()["bindings_sha256"]
    );
}

#[test]
fn active_work_stays_bounded_and_cache_answers_follow_the_selected_roots() {
    for count in [0, 1, 2, 8, 9] {
        let population = Population::new(count, Draw::default()).unwrap();
        let phases = operations::schedule(&population).unwrap();
        let mut reads = 0;
        for phase in phases {
            if phase.name == "catalog" {
                assert!(phase.steps.iter().all(|s| s.requests.is_empty()));
            }
            if !matches!(phase.name, "switch" | "uniform" | "skewed") {
                continue;
            }
            let mut seen = BTreeSet::new();
            let mut hot = 0;
            for step in phase.steps.iter().filter(|s| s.action == "open") {
                let member = step.binding.as_ref().unwrap();
                if seen.insert(member.root.clone()) {
                    assert_eq!(step.requests, [member.root.clone(), member.page.clone()]);
                } else {
                    assert!(step.requests.is_empty());
                }
                hot += usize::from(matches!(member.archive, Archive::Town | Archive::Music));
                reads += 1;
            }
            if phase.name == "switch" {
                assert_eq!(seen.len(), count.min(2) as usize);
            } else if phase.name == "skewed" && count > 2 {
                assert_eq!(hot, 12);
            }
        }
        assert_eq!(reads, if count == 0 { 0 } else { 48 });
    }
}

#[test]
fn walkthrough_distinguishes_the_three_pages_failed_tail_and_independent_share() {
    let population = Population::new(2, Draw::default()).unwrap();
    let phases = operations::schedule(&population).unwrap();
    let visit = &phases
        .iter()
        .find(|p| p.name == "walkthrough")
        .unwrap()
        .steps;
    let town = "818120edde7f289e22b4d84d0eaf796ef0f6e18ed365fbc6f710257eda0705e93d1fde";
    let music = "8181202b7588a6e8d77cd13575daf996ba7c7fa0735bf0b8f188e0d786a404725b9379";
    let notices = "8181205febc1e16c3f8761bc49c37c0522eb260d53451aec2d372af3d01d5f6c10ef1c";
    for (target, root, bytes, calls) in [
        ("town/page-07.txt", town, "1890\n", 1),
        ("town/music/page-07.txt", town, "Band\n", 2),
        ("music/page-07.txt", music, "Waltz\n", 1),
        ("hours.txt", notices, "9-12\n", 2),
    ] {
        let read = visit
            .iter()
            .find(|s| s.target == target && s.outcome == "verified")
            .unwrap();
        assert_eq!(read.binding.as_ref().unwrap().root.to_text(), root);
        assert_eq!(read.output, Json::string(bytes));
        assert_eq!(read.requests.len(), calls);
    }
    let corrupt = visit
        .iter()
        .find(|s| s.outcome == "integrity_failure")
        .unwrap();
    let retry = visit.iter().find(|s| s.outcome == "unavailable").unwrap();
    assert_eq!(corrupt.requests.len(), 3);
    assert_eq!(retry.requests, corrupt.requests[2..]);
    let absent = visit.iter().find(|s| s.outcome == "absent").unwrap();
    assert_eq!(absent.binding.as_ref().unwrap().root.to_text(), town);
    assert!(absent.requests.is_empty());
    for failure in [corrupt, retry, absent] {
        assert_eq!(failure.output, Json::string(""));
    }
    let left = visit.iter().position(|s| s.action == "leave").unwrap();
    let survivors: Vec<_> = visit[left..]
        .iter()
        .filter(|s| s.outcome == "verified")
        .map(|s| (s.output.as_str().unwrap(), s.requests.len()))
        .collect();
    assert_eq!(survivors, [("Waltz\n", 0), ("9-12\n", 2)]);
}

#[test]
#[ignore = "opt-in full population and exact uniqueness check"]
fn stress_prefixes_are_complete_and_all_million_roots_are_distinct() {
    let population = Population::new(MAX_MEMBERSHIPS, Draw::default()).unwrap();
    let mut roots: Vec<[u8; 32]> = (0..MAX_MEMBERSHIPS)
        .map(|i| {
            population
                .member(i)
                .unwrap()
                .root
                .digest()
                .try_into()
                .unwrap()
        })
        .collect();
    roots.sort_unstable();
    assert!(!roots.windows(2).any(|pair| pair[0] == pair[1]));
    assert!(population.aliases().is_sorted_by(|a, b| a < b));
    for count in [100, 1_000, 10_000, 100_000, 1_000_000] {
        let generated = workload(count, Draw::default());
        let fields = generated.as_object().unwrap();
        let inputs = fields["inputs"].as_object().unwrap();
        assert_eq!(inputs["expected_distinct_roots"], Json::uint(count.into()));
        assert_eq!(
            inputs["logical_bytes"],
            Json::uint(2_097_180 + u64::from(count - 3) * 1_048_601)
        );
        assert!(inputs["examples"].as_array().unwrap().len() <= 10);
        assert!(generated.to_canonical_compact().unwrap().len() < 64 * 1024);
        population.member(count - 1).unwrap().materialize().unwrap();
    }
}
