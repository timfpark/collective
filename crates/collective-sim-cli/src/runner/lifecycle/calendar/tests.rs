use collective_runtime::DeterministicRng;
use collective_sim::{HostState, LinkProfile, TraceEventKind};
use collective_storage::LocalStore;

use super::schedule::{Calendar, fixture};
use super::*;

fn driver(calendar: Calendar) -> Driver {
    Driver::new(
        Simulator::with_seed(10000),
        &HostConfig::new(BUDGET).with_link_profile(LinkProfile::ideal()),
        calendar,
    )
    .unwrap()
}

#[test]
fn weekday_gaps_exceptions_and_vacation_are_single_sleep_intervals() {
    let desktop = PROVIDERS[0];
    let transitions: Vec<_> = fixture(Simulator::with_seed(10000).scenario_rng())
        .expand()
        .into_iter()
        .filter(
            |(_, event)| matches!(event, Action::Sleep(id) | Action::Wake(id) if *id == desktop),
        )
        .collect();
    let sleeps = |start, end| {
        transitions.windows(2).any(|pair| {
            pair == [
                (start, Action::Sleep(desktop)),
                (end, Action::Wake(desktop)),
            ]
        })
    };
    assert!(sleeps(17 * HOUR, DAY + 8 * HOUR));
    let friday = 4 * DAY + 17 * HOUR;
    assert!(sleeps(friday, friday + 63 * HOUR));
    // The extra Saturday session ends at 11. Monday is skipped entirely.
    assert!(sleeps(12 * DAY + 11 * HOUR, 15 * DAY + 8 * HOUR));
    assert!(sleeps(32 * DAY + 17 * HOUR, 6 * WEEK + 8 * HOUR));
}

#[test]
fn ninety_days_repeat_as_sparse_boundaries_with_independent_streams() {
    let sim = Simulator::with_seed(10000);
    let events = fixture(sim.scenario_rng()).expand();
    let _ = sim.scenario_rng().derive_chacha("sleep-outages").next_u64();
    assert_eq!(events, fixture(sim.scenario_rng()).expand());
    assert!(events.len() < 1000);
    let wakes = |events: &[(u64, Action)], id| {
        events
            .iter()
            .filter_map(|&(t, a)| (a == Action::Wake(id)).then_some(t))
            .collect::<Vec<_>>()
    };
    let laptop = wakes(&events, PROVIDERS[1]);
    assert_eq!(laptop.len(), 90);
    for (day, t) in laptop.into_iter().enumerate() {
        assert_eq!(t / DAY, day as u64);
        let center = if day < 45 { 5 * HOUR + 30 } else { 8 * HOUR };
        assert!(t.abs_diff(day as u64 * DAY + center) <= 30);
    }
    let irregular = wakes(&events, PROVIDERS[2]);
    assert!(irregular.windows(2).any(|w| w[1] - w[0] > 2 * DAY));
    let other = fixture(Simulator::with_seed(10001).scenario_rng()).expand();
    assert_ne!(irregular, wakes(&other, PROVIDERS[2]));
    assert_ne!(wakes(&events, PROVIDERS[1]), wakes(&other, PROVIDERS[1]));
    assert_eq!(wakes(&events, PROVIDERS[0]), wakes(&other, PROVIDERS[0]));
}

#[test]
fn overlapping_group_outage_is_independent_of_sleep_and_wake() {
    let mut calendar = Calendar::default();
    calendar.devices[0].awake.push((HOUR, END));
    calendar.devices[1].awake.push((0, END));
    calendar.outage(&[0, 1], (30, 2 * HOUR));
    calendar.outage(&[1], (HOUR, 3 * HOUR));
    let mut d = driver(calendar);
    let [a, b, ..] = PROVIDERS;
    d.sim.run_until(instant(30)).unwrap();
    assert_eq!(d.sim.host_state(a), Ok(HostState::Sleeping));
    assert!(d.sim.is_partitioned(a, READER));
    assert_eq!(d.sample(HOUR).unwrap()[0].outcome, Outcome::Unreachable);
    assert_eq!(d.sim.host_state(a), Ok(HostState::Running));
    let partial = d.sample(2 * HOUR).unwrap();
    assert_eq!(partial[0].outcome, Outcome::Verified);
    assert_eq!(partial[1].outcome, Outcome::Unreachable);
    assert!(d.sim.is_partitioned(a, b));
    assert_eq!(d.sample(3 * HOUR).unwrap()[1].outcome, Outcome::Verified);
    assert!(!d.sim.is_partitioned(a, b));
}

#[test]
fn sleep_preserves_volatile_bytes_crash_discards_them_and_loss_beats_return() {
    let mut calendar = Calendar::default();
    let device = &mut calendar.devices[0];
    device
        .awake
        .extend([(0, HOUR), (2 * HOUR, 5 * HOUR), (6 * HOUR, END)]);
    device.crashes.push((3 * HOUR, 4 * HOUR));
    device.reboots.extend([3 * HOUR, 6 * HOUR]);
    device.lost_at = Some(6 * HOUR);
    calendar.devices[1].awake.push((0, END));
    calendar.devices[1].reboots.insert(3 * HOUR);
    let mut d = driver(calendar);
    let [a, b, ..] = PROVIDERS;
    let store = d.sim.host_store(a).unwrap();
    let saved = store.get_durable_object(&d.cid).unwrap();
    let staged =
        encode_fixture_node(&DagNode::leaf(b"volatile".to_vec()), WriteEncryption::None).unwrap();
    for id in [a, b] {
        let s = d.sim.host_store(id).unwrap();
        let cid = staged.cid().clone();
        let raw = Arc::from(staged.raw_bytes());
        d.sim
            .block_on(async move { s.put_object(&cid, raw).await })
            .unwrap()
            .unwrap();
    }
    d.sim.run_until(instant(HOUR)).unwrap();
    assert_eq!(d.sim.host_state(a), Ok(HostState::Sleeping));
    d.sim.run_until(instant(2 * HOUR)).unwrap();
    let s = store.clone();
    let cid = staged.cid().clone();
    let live = d
        .sim
        .block_on(async move { s.get_object(&cid).await })
        .unwrap()
        .unwrap();
    assert_eq!(live.as_ref(), staged.raw_bytes());
    assert!(!store.contains_durable_object(staged.cid()));
    d.sim.run_until(instant(3 * HOUR)).unwrap();
    assert_eq!(d.sim.host_state(a), Ok(HostState::Stopped));
    assert!(!store.live_object_cids().contains(staged.cid()));
    assert_eq!(store.get_durable_object(&d.cid), Some(saved));
    assert!(
        d.sim
            .host_store(b)
            .unwrap()
            .contains_durable_object(staged.cid())
    );
    let restarted = d.sample(4 * HOUR).unwrap();
    assert_eq!(restarted[0].outcome, Outcome::Verified);
    assert_eq!(restarted[1].outcome, Outcome::Verified);
    d.sim.run_until(instant(END)).unwrap();
    assert_eq!(d.sim.host_state(a), Ok(HostState::Departed));
    assert!(store.is_destroyed() && store.durable_object_cids().is_empty());
    assert!(!d.sim.trace_events().iter().any(|e| e.host_id == Some(a)
        && e.sim_time_ns >= instant(6 * HOUR).as_nanos()
        && matches!(
            e.event_kind,
            TraceEventKind::HostWoke
                | TraceEventKind::HostRestarted
                | TraceEventKind::HostGracefulRestart
        )));
    assert!(d.fatal.lock().unwrap().is_none());
}

#[test]
fn a_return_and_a_lost_disk_have_indistinguishable_reader_prefixes() {
    let make = |lost| {
        let mut calendar = Calendar::default();
        calendar.devices[0].awake.push((0, END));
        if lost {
            calendar.devices[0].lost_at = Some(HOUR);
        } else {
            calendar.outage(&[0], (HOUR, 2 * DAY));
        }
        driver(calendar)
    };
    let (mut lost, mut returning) = (make(true), make(false));
    for at in [0, HOUR, DAY, 2 * DAY - 1] {
        let observed = lost.sample(at).unwrap();
        assert_eq!(observed, returning.sample(at).unwrap());
        assert_eq!(observed[0].minute_of_week, at);
    }
    assert_eq!(
        lost.sample(2 * DAY).unwrap()[0].outcome,
        Outcome::Unreachable
    );
    assert_eq!(
        returning.sample(2 * DAY).unwrap()[0].outcome,
        Outcome::Verified
    );
}
