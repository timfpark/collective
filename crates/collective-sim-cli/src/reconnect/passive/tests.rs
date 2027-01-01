use super::*;
use collective_object::Cid;
use collective_runtime::{CancellationToken, InstantNs};
use collective_transport::{PeerContext, PeerId, TransportKind};

#[test]
fn reader_privacy_never_scores_a_slot_or_an_unscoped_tor_source() {
    let mut log = Transcript::default();
    let page = Cid::from_draft_sha256(b"shared");
    for (kind, hint) in [
        (TransportKind::Sim, PeerId::from_u64(1)),
        (TransportKind::Tor, PeerId::new(vec![1; 16])),
        (TransportKind::Tor, PeerId::new(vec![2; 32])),
        (TransportKind::DirectTcp, PeerId::new(vec![3; 16])),
    ] {
        let ctx = PeerContext::new(kind, CancellationToken::new()).with_source(Some(hint));
        assert!(log.receive(&ctx, &page, InstantNs::ZERO).is_err());
    }
    assert_eq!(log.len(), 0);
}

#[test]
fn reader_privacy_ignores_hidden_labels_and_unsampled_requests() {
    let profile =
        LinkProfileConfig::parse_str(include_str!("../../../../../scenarios/profiles/tor.json"))
            .unwrap();
    let mut schedule = Schedule::new(1000);
    let mut run = fixture::run(&profile, 1000, &schedule).unwrap();
    let fixed = observer::predict(&run.transcripts).unwrap();
    let before = evaluate(&run, &schedule.observers, &fixed).unwrap();
    assert_eq!(before.reused, (SAMPLED * VISITORS) as u64);
    assert_eq!(
        (before.linked_after_reset, before.linked_after_switch),
        (0, 0)
    );

    let answer = &mut run.answers[schedule.observers[0]][0];
    answer.visitor = (answer.visitor + 1) % VISITORS;
    let after = evaluate(&run, &schedule.observers, &fixed).unwrap();
    assert_eq!(after.incorrect, before.incorrect + 1);
    assert!(observer::predict(&run.transcripts).unwrap() == fixed);

    for (site, visits) in schedule.visits.iter_mut().enumerate() {
        if !schedule.observers.contains(&site) {
            visits.returns = visits.returns.map(|p| p ^ 1);
        }
    }
    let other = fixture::run(&profile, 1000, &schedule).unwrap();
    assert!(other.transcripts == run.transcripts);
    assert!(observer::predict(&other.transcripts).unwrap() == fixed);
    run.transcripts.pop();
    assert!(observer::predict(&run.transcripts).is_err());
}

#[test]
fn reader_privacy_abstains_on_ties_and_replays_more_than_correct_counts() {
    let profile =
        LinkProfileConfig::parse_str(include_str!("../../../../../scenarios/profiles/tor.json"))
            .unwrap();
    let mut schedule = Schedule::new(1000);
    for site in schedule.observers {
        // Two visitors return to the popular page. One changes to the
        // singleton's page, yielding a wrong but unambiguous prediction.
        schedule.visits[site].initial = [0, 0, 0, 1];
        schedule.visits[site].returns = [0, 0, 1, 1];
    }
    let first = fixture::run(&profile, 1000, &schedule).unwrap();
    let mut replay = fixture::run(&profile, 1000, &schedule).unwrap();
    let fixed = checked_replay(&first, &replay).unwrap();
    let counts = evaluate(&first, &schedule.observers, &fixed).unwrap();
    assert_eq!(counts.anonymity, [12, 0, 4, 10]);
    assert_eq!(counts.incorrect, 2);

    replay.transcripts.swap(0, 1);
    assert!(evaluate(&replay, &schedule.observers, &fixed).unwrap() == counts);
    assert!(checked_replay(&first, &replay).is_err());
    replay.transcripts.swap(0, 1);
    replay.trace = TraceFingerprint::from_bytes([0; 32]);
    assert!(checked_replay(&first, &replay).is_err());
}
