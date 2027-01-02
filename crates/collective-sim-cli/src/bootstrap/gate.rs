//! ADR 0020 B3 acceptance only. A protected run must first reproduce the
//! entire frozen Full record, including the hash of every B2 observation.

use std::collections::BTreeMap;

use super::{Error, report, scoring};
use crate::compare::StatisticalClassification as Class;
use crate::config::sha256_hex;
use crate::evidence::{Evidence, UNSEEN, clean_revision, save, verify_freeze};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::SuiteTier;

pub(crate) fn execute(args: &Evidence) -> Result<(), Error> {
    let ids: &[_] = if args.protected.is_some() {
        &[SuiteTier::Holdout.default_seed_set_id(), UNSEEN]
    } else {
        &[SuiteTier::Full.default_seed_set_id()]
    };
    let filename = |id: &str| format!("bootstrap-{id}.json");
    args.check_paths(ids.iter().copied().map(filename))?;
    let revision = clean_revision()?;
    let run = |tier, id: &str, seeds: &[u64]| -> Result<_, Error> {
        let report = report::measure(tier, id, seeds, Some(&revision))?;
        if let Some(dir) = &args.raw_dir
            && !(tier == SuiteTier::Full && args.protected.is_some())
        {
            save(&dir.join(filename(id)), &report.raw)?;
        }
        print!("{}", report.summary);
        Ok(report)
    };
    let tier = SuiteTier::Full;
    let full = run(tier, tier.default_seed_set_id(), tier.default_seeds())?;
    let frozen = object([
        ("schema_version", Json::uint(1)),
        ("kind", Json::string("bootstrap_full")),
        ("git_commit", Json::string(&revision)),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
        ("workload", report::workload()),
        ("conditions", report::conditions()),
        ("analysis", scoring::analysis()),
        ("safety_and_replay_passed", Json::Bool(true)),
        ("full_adr", full.snapshot),
    ])
    .to_canonical_pretty()?;
    let Some(gate) = &args.protected else {
        save(&args.output, &frozen)?;
        println!("Full frozen; no adoption verdict before the protected gate.");
        return Ok(());
    };
    let previous = gate.read_full()?;
    verify_freeze(&previous, &frozen)?;
    let ordinary = gate.ordinary_suites()?;
    let tier = SuiteTier::Holdout;
    let locked = run(tier, tier.default_seed_set_id(), tier.default_seeds())?;
    let unseen = run(tier, UNSEEN, &gate.extra)?;
    if clean_revision()? != revision {
        return Err("revision changed during the bootstrap gate".into());
    }
    let (decision, reason) = verdict([&full.classes, &locked.classes, &unseen.classes]);
    let record = object([
        ("schema_version", Json::uint(1)),
        ("kind", Json::string("bootstrap_acceptance")),
        ("git_commit", Json::string(revision)),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
        ("frozen_full_sha256", Json::string(sha256_hex(&previous))),
        ("analysis", scoring::analysis()),
        ("safety_and_replay_passed", Json::Bool(true)),
        ("holdout", locked.snapshot),
        ("holdout_unseen", unseen.snapshot),
        ("default_scorecard", ordinary),
        ("verdict", Json::string(decision)),
        ("reason", Json::string(&reason)),
    ]);
    save(&args.output, &record.to_canonical_pretty()?)?;
    println!("Bootstrap simulation: {decision}. {reason}");
    Ok(())
}

fn verdict(batches: [&BTreeMap<&str, Class>; 3]) -> (&'static str, String) {
    for (tier, batch) in ["full_adr", "holdout", "holdout_unseen"]
        .into_iter()
        .zip(batches)
    {
        for &profile in SuiteTier::Full.required_profiles() {
            let class = batch.get(profile).copied().unwrap_or(Class::NotApplicable);
            match class {
                Class::Improved => {}
                Class::InsufficientSeeds | Class::NotApplicable => {
                    return (
                        "inconclusive",
                        format!("{tier}/{profile}: incomplete evidence; retain hints only"),
                    );
                }
                Class::Regressed | Class::Noise => {
                    return (
                        "reject",
                        format!(
                            "{tier}/{profile}: no confirmed practical completion gain; retain hints only"
                        ),
                    );
                }
            }
        }
    }
    ("accept", "Verified-page gains confirmed on each profile and all active floors passed. B2 simulation only; no default change.".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_profile_or_held_out_batch_can_be_averaged_away() {
        let good = BTreeMap::from([
            ("direct", Class::Improved),
            ("tor", Class::Improved),
            ("dual", Class::Improved),
        ]);
        let mut partial = good.clone();
        partial.remove("dual");
        assert_eq!(verdict([&partial, &good, &good]).0, "inconclusive");
        partial.insert("dual", Class::Noise);
        assert_eq!(verdict([&good, &partial, &good]).0, "reject");
        assert_eq!(verdict([&good, &good, &partial]).0, "reject");
        assert_eq!(verdict([&good, &good, &good]).0, "accept");
    }
}
