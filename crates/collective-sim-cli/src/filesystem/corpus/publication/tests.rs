use std::path::Path;

use collective_host::ObjectEncryption;
use collective_object::{Commit, CommitBounds, CommitParentRef, CompressionCodec};

use super::*;
use crate::read_sim::{Links, PROFILES};

const FOUR_SAVES: Case = Case {
    tiny: false,
    skipped: 2,
    archive: false,
};

#[test]
fn four_saves_replay_as_two_releases_without_duplicate_trees() -> Result<(), Error> {
    let plan = Plan::new(FOUR_SAVES)?;
    plan.audit()?;
    let [p1, p2] = &plan.releases;
    assert_eq!(p2.parent.as_ref(), Some(&p1.commit));
    assert_eq!(p2.label(), "Publication 2");
    assert!(p2.tree.listing()?.lookup("next.html")?.is_some());
    assert!(p2.tree.listing()?.lookup("draft.html")?.is_none());
    let links = Links::from_dir(Path::new("../../scenarios/profiles"))?;
    for (profile, kind) in PROFILES {
        let (_, config) = links.broadband(profile, BUDGET)?;
        let control = run(&plan, 10000, &config, kind, false)?;
        let mut candidate = run(&plan, 10000, &config, kind, true)?;
        assert_eq!(candidate, run(&plan, 10000, &config, kind, true)?);
        control.check_pair(&candidate)?;
        assert_eq!(
            candidate.publications[1].added,
            p2.grant[&p2.commit].len() as u64
        );
        assert!(candidate.retained > control.retained);
        assert!(candidate.probes.failed >= plan.private.len() * 2);
        assert!(
            candidate.reads[2].traffic.wire.tx_bytes > candidate.reads[2].traffic.wire.rx_bytes
        );
        candidate.reads[2].traffic.requests += 1;
        assert!(control.check_pair(&candidate).is_err());
    }
    Ok(())
}

#[test]
fn archived_shared_blog_has_identical_grants_across_histories() -> Result<(), Error> {
    let case = Case {
        tiny: true,
        skipped: 0,
        archive: true,
    };
    let short = Plan::new(case)?;
    let long = Plan::new(Case {
        skipped: 100,
        ..case
    })?;
    assert_ne!(
        short.saves.last().unwrap().cid,
        long.saves.last().unwrap().cid
    );
    let second = &long.releases[1];
    assert_eq!(short.releases[1].grant, second.grant);
    assert!(second.grant.contains_key(&long.releases[0].commit));
    long.audit()?;
    let config = &HostConfig::new(BUDGET);
    let control = run(&short, 10001, config, TransportKind::Sim, false)?;
    let candidate = run(&short, 10001, config, TransportKind::Sim, true)?;
    control.check_pair(&candidate)?;
    Ok(())
}

#[test]
fn a_note_and_a_payload_only_parent_each_veto_an_approved_root() -> Result<(), Error> {
    let plan = Plan::new(FOUR_SAVES)?;
    let p2 = &plan.releases[1];
    let private = &plan.saves[2];
    let mut sim = Simulator::with_seed(10002);
    let sam = Site::publisher(sim.add_host(HostConfig::new(BUDGET))?)?;
    for (note, parent, hidden_parent) in [
        (&private.note[..], &plan.releases[0].commit, false),
        ("", &private.cid, true),
    ] {
        let commit = Commit::new(
            p2.tree.root.clone(),
            vec![CommitParentRef::bare(parent.clone())],
            None,
            note,
            None,
            &CommitBounds::DRAFT_DEFAULT,
        )?;
        let (raw, _) =
            sam.host
                .encode_commit(&commit, CompressionCodec::NONE, ObjectEncryption::Public)?;
        let leaks = plan.audit_commit(raw.cid(), raw.raw_bytes(), p2)?;
        assert_eq!(leaks.parent, hidden_parent);
        assert_eq!(leaks.note, !hidden_parent);
        assert!(leaks.require_clean().is_err());
    }
    assert!(plan.check_raw(private.cid.to_text().as_bytes()).is_err());
    Ok(())
}

#[test]
fn wrong_selection_missing_pin_and_budget_exhaustion_stop_the_trial() -> Result<(), Error> {
    let plan = Plan::new(FOUR_SAVES)?;
    let mut sim = Simulator::with_seed(10003);
    let mut sam = Site::publisher(sim.add_host(HostConfig::new(BUDGET))?)?;
    ready(sam.save(&plan, 0))?;
    let first = &plan.saves[0];
    assert!(Plan::select(sam.ctx.store(), first, &plan.releases[1]).is_err());
    ready(async {
        sam.host.unpin_root(&first.cid).await?;
        Ok(())
    })?;
    assert!(sam.ledger.sample(&sam.ctx, &plan).is_err());
    assert!(run(&plan, 10003, &HostConfig::new(64), TransportKind::Sim, true).is_err());
    Ok(())
}

#[test]
fn interrupted_release_requires_the_original_decision_and_every_promised_byte() -> Result<(), Error>
{
    let plan = Plan::new(FOUR_SAVES)?;
    let mut sim = Simulator::with_seed(10004);
    let mut sam = Site::publisher(sim.add_host(HostConfig::new(BUDGET))?)?;
    ready(sam.save(&plan, 0))?;
    ready(sam.publish(&plan, &plan.releases[0], Some(&plan.saves[0])))?;
    for i in 1..plan.saves.len() {
        ready(sam.save(&plan, i))?;
    }
    let p2 = &plan.releases[1];
    let last = plan.saves.last();
    let published = ready(sam.publish(&plan, p2, last))?;
    sam.ctx = sim.crash_and_restart_host(sam.ctx.host_id())?;
    sam.host = Arc::new(host(&sam.ctx, 0, CachePolicy::Disabled)?);
    assert!(ready(sam.recover(&plan, &published, Some(&plan.saves[2]))).is_err());
    assert!(sam.ctx.store().corrupt_stored_object(p2.tree.root.cid()));
    assert!(ready(sam.recover(&plan, &published, last)).is_err());
    Ok(())
}
