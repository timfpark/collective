use std::path::Path;

use super::*;
use crate::read_sim::{Links, PROFILES};

fn story(fault: Fault) -> Result<Trial, Error> {
    Trial::new(Case {
        days: 90,
        missed: 4,
        skipped: 2,
        fault,
    })
}

#[test]
fn a_lost_tree_blocks_the_reference_but_not_the_verified_post() -> Result<(), Error> {
    let trial = story(Fault::Intermediate)?;
    let links = Links::from_dir(Path::new("../../scenarios/profiles"))?;
    for (profile, transport) in PROFILES {
        let (_, config) = links.broadband(profile, BUDGET)?;
        let read = |arm| run(&trial, 10000, &config, transport, arm);
        let (fixed, _) = read(Arm::Fixed)?;
        let (follow, trace) = read(Arm::Follow)?;
        let (every, _) = read(Arm::Every)?;
        assert_eq!(fixed.selected, 1);
        assert!(fixed.calls.is_empty());
        assert_eq!(follow.selected, 5);
        assert!(follow.ttfp() > follow.usable_ns);
        assert_eq!(follow.metadata, every.metadata);
        assert_eq!(every.content.not_found, 1);
        assert!(every.content.not_found_wire.tx_bytes > 0);
        assert_eq!(every.ttfp(), None);
        assert_eq!(every.page_hash, fixed.page_hash);
        assert_eq!((follow, trace), read(Arm::Follow)?);
    }
    Ok(())
}

#[test]
fn rejected_updates_keep_the_old_citation_without_current_page_credit() -> Result<(), Error> {
    let config = HostConfig::new(BUDGET);
    for fault in [
        Fault::Proof,
        Fault::Policy,
        Fault::Root,
        Fault::Stale,
        Fault::BadSignature,
        Fault::Conflict,
        Fault::Corrupt,
    ] {
        let trial = story(fault)?;
        let (r, _) = run(&trial, 10001, &config, TransportKind::Sim, Arm::Follow)?;
        assert_eq!(
            (r.selected, r.behind, r.ttfp(), r.usable_ns),
            (1, 4, None, None)
        );
        assert_eq!(r.page_hash, sha256_hex(&trial.releases[0].post));
        assert_eq!(
            r.content.requests,
            u64::from(matches!(fault, Fault::Root | Fault::Corrupt))
        );
    }
    Ok(())
}

#[test]
fn retries_are_billed_once_and_a_paused_read_finishes_on_its_original_root() -> Result<(), Error> {
    let config = HostConfig::new(BUDGET);
    let read = |fault| {
        run(
            &story(fault)?,
            10002,
            &config,
            TransportKind::Sim,
            Arm::Follow,
        )
    };
    let (mid, _) = read(Fault::MidRead)?;
    let (retry, _) = read(Fault::Retry)?;
    assert_ne!(mid.resumed_hash, Some(mid.page_hash.clone()));
    assert!(mid.resumed_hash.is_some());
    assert_eq!(mid.page_hash, retry.page_hash);
    assert_eq!((retry.content.retries, retry.content.failed), (1, 1));
    assert_eq!(retry.calls.len(), mid.calls.len() + 1);
    assert!(retry.tx() > mid.tx());
    assert!(retry.elapsed_ns > mid.elapsed_ns);
    Ok(())
}

#[test]
fn valid_but_unrelated_signed_record_and_too_little_space_veto_the_trial() -> Result<(), Error> {
    let mut trial = story(Fault::Available)?;
    let grant = Arc::get_mut(&mut trial.grant).unwrap();
    let mut replies = grant.proofs.values_mut();
    let first = replies.next().unwrap();
    *first = replies.next().unwrap().clone();
    let read = |limit| {
        run(
            &trial,
            10003,
            &HostConfig::new(limit),
            TransportKind::Sim,
            Arm::Follow,
        )
    };
    assert!(
        read(BUDGET)
            .unwrap_err()
            .to_string()
            .contains("wrong signed predecessor")
    );
    assert!(read(512).is_err());
    Ok(())
}
