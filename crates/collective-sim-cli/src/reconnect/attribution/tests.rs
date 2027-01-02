use super::observer::{Hint, Reply, Sender};
use super::*;
use collective_runtime::{DurationNs, InstantNs};
use collective_transport::{ContactScope, ServingRole};

fn role(scope: ContactScope, name: u8) -> ScopedPeer {
    ScopedPeer {
        scope,
        role: ServingRole::Server,
        peer_id: PeerId::new(vec![name; 16]),
    }
}

fn replies(server: &ScopedPeer) -> Vec<Reply> {
    [20, 700, 20, 1300, 20]
        .into_iter()
        .enumerate()
        .map(|(i, ms)| Reply {
            server: server.clone(),
            direct: None,
            at: InstantNs(DurationNs::from_secs(2 * i as u64).0),
            elapsed: DurationNs::from_millis(ms),
        })
        .collect()
}

#[test]
fn role_privacy_counts_unordered_active_pairs_not_aliases_or_candidates() {
    let study = Study::Holder;
    let a = role(ContactScope::PublicTorOnly, 1);
    let b = role(ContactScope::Private(7), 2);
    let decoy = role(ContactScope::Private(7), 3);
    let mut truth = Truth::default();
    truth.active.insert(a.clone(), HostId(0));
    truth.active.insert(b.clone(), HostId(0));
    truth.active.insert(decoy.clone(), HostId(1));
    let mut tapes = [Transcript::default(), Transcript::default()];
    tapes[0].replies = replies(&a);
    tapes[1].replies = replies(&decoy);
    let fixed = observer::predict(study, &tapes).unwrap();
    let c = score(study, &truth, &fixed).unwrap();
    assert_eq!((c.eligible, c.observed, c.candidates), (1, 0, 1));
    assert_eq!((c.predictions, c.correct), (1, 0));

    truth.active.insert(decoy, HostId(0));
    assert!(observer::predict(study, &tapes).unwrap() == fixed);
    let c = score(study, &truth, &fixed).unwrap();
    assert_eq!((c.eligible, c.observed, c.correct), (2, 1, 1));
    tapes[1].replies.extend(replies(&b));
    let tied = observer::predict(study, &tapes).unwrap();
    assert!(tied.links.is_empty());
    assert_eq!(
        score(study, &Truth::default(), &Predictions::default())
            .unwrap()
            .eligible,
        0
    );
}

#[test]
fn role_privacy_first_arrival_can_be_wrong_and_a_retry_cannot_repair_it() {
    let study = Study::Publisher;
    let author = role(ContactScope::PublicTorOnly, 1);
    let other = role(ContactScope::PublicTorOnly, 2);
    let entry = Cid::from_draft_sha256(b"outer");
    let mut truth = Truth::default();
    truth.authors.insert(entry.clone(), author.clone());
    let mut tapes = [Transcript::default(), Transcript::default()];
    for (i, id) in [author, other].iter().enumerate() {
        tapes[i].replies = replies(id);
        tapes[i].hints.push(Hint {
            sender: Sender::Window([i as u8; 32]),
            entry: entry.clone(),
            at: InstantNs(9_000_000_000 - i as u64),
        });
    }
    let fixed = observer::predict(study, &tapes).unwrap();
    let c = score(study, &truth, &fixed).unwrap();
    assert_eq!((c.observed, c.predictions, c.correct), (1, 1, 0));
    tapes[1].hints[0].at = tapes[0].hints[0].at;
    assert!(observer::predict(study, &tapes).unwrap().origins[&entry].is_none());
    for tape in &mut tapes {
        tape.replies.clear();
    }
    assert!(observer::predict(study, &tapes).unwrap().origins[&entry].is_none());
}

#[test]
fn role_privacy_replays_exact_observations_and_keeps_logical_publications_paired() {
    let study = Study::Publisher;
    let plan = Schedule::new(1000);
    let mut entries = BTreeSet::new();
    for input in [
        include_str!("../../../../../scenarios/profiles/direct.json"),
        include_str!("../../../../../scenarios/profiles/tor.json"),
        include_str!("../../../../../scenarios/profiles/dual.json"),
    ] {
        let profile = LinkProfileConfig::parse_str(input).unwrap();
        let run = fixture::run(study, &profile, 1000, &plan).unwrap();
        let mut replay = fixture::run(study, &profile, 1000, &plan).unwrap();
        let fixed = checked_replay(study, &run, &replay).unwrap();
        let c = score(study, &run.truth, &fixed).unwrap();
        assert_eq!((c.eligible, c.observed), (80, 6));
        assert_eq!(run.tapes.iter().map(|t| t.hints.len()).sum::<usize>(), 8);
        if profile.name == "direct" {
            assert_eq!(c.correct, 6);
            entries.extend(run.truth.authors.keys().cloned());
        } else {
            assert!((2..6).contains(&c.correct));
            assert!(run.truth.authors.keys().eq(&entries));
        }
        replay.tapes.swap(0, 1);
        assert!(checked_replay(study, &run, &replay).is_err());
        replay.tapes.swap(0, 1);
        replay.trace = TraceFingerprint::from_bytes([0; 32]);
        assert!(checked_replay(study, &run, &replay).is_err());
    }
}

#[test]
fn role_privacy_two_scopes_exclude_single_scope_and_unseen_machines_from_credit() {
    for input in [
        include_str!("../../../../../scenarios/profiles/tor.json"),
        include_str!("../../../../../scenarios/profiles/dual.json"),
    ] {
        let profile = LinkProfileConfig::parse_str(input).unwrap();
        let (c, _, _) = measure(Study::Holder, &profile, 1000).unwrap();
        assert_eq!((c.eligible, c.observed, c.candidates), (14, 4, 36));
        assert!((1..=4).contains(&c.correct));
    }
}
