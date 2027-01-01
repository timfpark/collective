use collective_sim::HostState;
use collective_transport::ReachabilityMode;

use super::super::{HOUR, Observation, Outcome};
use super::*;

fn at(profile: &str, case: Case, minute: u64) -> Result<Trial, Error> {
    let links = Links::from_dir(Path::new("../../scenarios/profiles"))?;
    let mut trial = Trial::new(1000, &links, profile, &fixture_leaf()?)?;
    for (t, action) in fixture::events(case, trial.sim.scenario_rng()) {
        if t > minute {
            break;
        }
        trial.sim.run_until(instant(t))?;
        trial.apply(action)?;
    }
    trial.sim.run_until(instant(minute))?;
    Ok(trial)
}

fn probe_disk(trial: &mut Trial, slot: usize) -> Result<Vec<Observation>, Error> {
    let (reader, cid) = (trial.reader.clone(), trial.cid.clone());
    reader.set_known_peers(
        trial
            .routes
            .contacts
            .iter()
            .filter(|(_, i)| *i == slot)
            .map(|(peer, _)| peer.clone()),
    );
    Ok(trial
        .sim
        .block_on(async move { read(&reader, &cid).await })??)
}

#[test]
fn awake_laptop_gets_a_verified_reply_only_through_the_nat_crossing_profile() -> Result<(), Error> {
    let laptop = 3;
    for (profile, outcome) in [("direct", Outcome::Unreachable), ("tor", Outcome::Verified)] {
        let mut trial = at(profile, Case::Normal, 18 * HOUR)?;
        assert_eq!(trial.sim.host_state(disk(laptop))?, HostState::Running);
        assert_eq!(probe_disk(&mut trial, laptop)?[0].outcome, outcome);
    }

    let links = Links::from_dir(Path::new("../../scenarios/profiles"))?;
    let profile = &links.profile("direct")?.config;
    let original = MEMBERS[laptop].config(profile)?;
    let changed = fixture::Member {
        inbound: Some(ReachabilityMode::PublicDirect),
        budget: 8192,
        ..MEMBERS[laptop]
    }
    .config(profile)?;
    assert_eq!(original.network_profile, changed.network_profile);
    assert_ne!(original.reachability, changed.reachability);
    assert_eq!(changed.storage_budget_bytes, 8192);
    Ok(())
}

#[test]
fn two_aliases_reach_one_disk_but_neither_can_get_a_reply_across_a_return_cut() -> Result<(), Error>
{
    let mut trial = at("direct", Case::AsymmetricPartition, 50 * DAY)?;
    let home = disk(0);
    assert!(!trial.sim.is_partitioned(READER, home));
    assert!(trial.sim.is_partitioned(home, READER));
    let replies = probe_disk(&mut trial, 0)?;
    assert_eq!(replies.len(), 2);
    assert_ne!(replies[0].peer, replies[1].peer);
    assert!(replies.iter().all(|o| o.outcome == Outcome::Unreachable));
    assert!(trial.sim.host_network_telemetry(home)?.rx_bytes > 0);
    trial.apply(Action::HealOneWay(home, READER))?;
    assert!(
        probe_disk(&mut trial, 0)?
            .iter()
            .all(|o| o.outcome == Outcome::Verified)
    );
    trial.apply(Action::Lose(home))?;
    assert!(
        probe_disk(&mut trial, 0)?
            .iter()
            .all(|o| o.outcome == Outcome::Unreachable)
    );
    Ok(())
}

#[test]
fn disk_loss_during_household_absence_and_withdrawal_have_different_evidence() -> Result<(), Error>
{
    let (home, laptop, campus) = (disk(0), disk(3), disk(5));
    let lost = at("tor", Case::SecondFailure, 50 * DAY + 18 * HOUR)?;
    for id in [home, laptop] {
        assert_eq!(lost.sim.host_state(id)?, HostState::Sleeping);
        assert!(lost.sim.host_store(id)?.contains_durable_object(&lost.cid));
    }
    assert_eq!(lost.sim.host_state(campus)?, HostState::Departed);
    assert!(lost.listed.contains(&campus));
    let mut withdrawn = at("tor", Case::ExplicitWithdrawal, 50 * DAY + 18 * HOUR)?;
    assert!(!withdrawn.listed.contains(&campus));
    assert!(
        withdrawn
            .sim
            .host_store(campus)?
            .contains_durable_object(&withdrawn.cid)
    );
    assert_eq!(
        probe_disk(&mut withdrawn, 5)?[0].outcome,
        Outcome::Unreachable
    );
    Ok(())
}

#[test]
fn no_votes_for_an_unobserved_peer_or_weekly_phase() {
    let mut history = History::default();
    let peer = PeerId::from_u64(91);
    history.learn(&Observation {
        peer: peer.clone(),
        minute_of_week: 0,
        outcome: Outcome::Verified,
    });
    assert_eq!(history.predict(&peer, 0), Some(true));
    assert_eq!(history.predict(&peer, INTERVAL), None);
    assert_eq!(history.predict(&PeerId::from_u64(92), 0), None);
    history.learn(&Observation {
        peer: peer.clone(),
        minute_of_week: 0,
        outcome: Outcome::Unreachable,
    });
    assert_eq!(history.predict(&peer, 0), Some(false));
}
