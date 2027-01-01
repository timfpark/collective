use super::*;
use crate::compare::StatisticalClassification as Change;
use crate::filesystem::corpus::gate::observations::{field, list, number};

#[test]
fn full_catalog_replays_decline_stall_drain_and_real_wire_across_profiles() -> Result<()> {
    let work = Workload::new(4, Layout::Overlap, 1000)?;
    let unique = distinct(work.offers.iter());
    assert!(unique < work.offers.iter().map(Tree::bytes).sum());
    assert!(unique > work.offers[0].bytes());
    let mut checked = BTreeSet::new();
    for link in simulation::profiles(std::path::Path::new("../../scenarios/profiles"))? {
        let first = simulation::run(&work, Arm::Shared, &link)?;
        report::replay(&first, &simulation::run(&work, Arm::Shared, &link)?)?;
        let states = field(&first.0, "checkpoints")?;
        assert_eq!(
            number(&list(states, "after_refusal")?[0], "store_bytes")?,
            unique
        );
        assert_eq!(number(&list(states, "stalled")?[0], "reads")?, 2);
        assert_eq!(
            number(&list(states, "declined")?[0], "store_bytes")?,
            distinct(work.offers[1..].iter())
        );
        assert_eq!(number(&list(states, "drained")?[0], "store_bytes")?, 0);
        let attempts = field(field(&first.0, "traffic")?, "attempts")?;
        let outcomes = field(attempts, "by_outcome")?;
        assert_eq!(number(outcomes, "integrity_mismatch")?, 1);
        assert_eq!(number(outcomes, "overloaded")?, 2);
        assert_eq!(list(&first.0, "cancel_to_drain_ns")?.len(), 2);
        checked.insert(first.1);
    }
    assert_eq!(checked.len(), 1);
    Ok(())
}

#[test]
fn incomplete_samples_small_effects_and_replay_drift_cannot_win() -> Result<()> {
    let a = [Some(100); 20];
    let changed = |v| report::paired("loopback", "idle_rss", &a, &[Some(v); 20]).map(|(_, c)| c);
    assert_eq!(changed(90)?, Change::Improved);
    assert_eq!(changed(91)?, Change::Noise);
    assert_eq!(changed(111)?, Change::Regressed);
    assert_eq!(
        report::paired("loopback", "idle_rss", &a[..19], &[Some(80); 19])?.1,
        Change::InsufficientSeeds
    );
    let mut b = [Some(80); 20];
    b[5] = None;
    assert_eq!(
        report::paired("loopback", "idle_rss", &a, &b)?.1,
        Change::NotApplicable
    );
    assert!(
        report::replay(
            &(Json::uint(1), "same".into()),
            &(Json::uint(2), "same".into())
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn draining_grant_holds_its_slot_but_not_the_survivors_permission() -> Result<()> {
    use collective_sim::Simulator;
    use collective_transport::PeerId;
    use std::sync::Arc;
    let w = Workload::new(2, Layout::Identical, 1000)?;
    let sim = Simulator::with_seed(1000);
    let owner = model::Owner::new(Arc::new(sim.clock()), SLOTS);
    for (i, tree) in w.offers.iter().enumerate() {
        owner.offer(i, tree, Review::Approve)?;
    }
    for i in 0..4 {
        owner.connect(&PeerId::from_u64(i), 0, None)?;
    }
    assert!(owner.connect(&PeerId::from_u64(4), 0, None).is_err());
    owner.connect(&PeerId::from_u64(4), 1, None)?;
    owner.drain(0)?;
    assert!(owner.offer(0, &w.extra, Review::Approve).is_err());
    assert!(owner.connect(&PeerId::from_u64(5), 0, None).is_err());
    owner.retire(0)?;
    let usage = owner.usage();
    assert_eq!(usage.connections, 1);
    assert_eq!(usage.stored, w.offers[1].bytes());
    owner.offer(0, &w.extra, Review::Approve)?;
    assert_eq!(owner.usage().stored, w.offers[1].bytes() + w.extra.bytes());
    Ok(())
}
