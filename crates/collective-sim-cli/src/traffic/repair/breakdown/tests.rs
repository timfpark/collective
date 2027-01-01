use super::*;
use crate::config::{LoadedLinkProfile, LoadedScenario};

fn fixtures() -> Result<fixture::Plan, Error> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
    let smoke = root.join(format!("smoke/{SCENARIO}.json"));
    let full = root.join(format!("full/{}.json", fixture::REFERENCE));
    let profiles = PROFILES
        .iter()
        .map(|p| LoadedLinkProfile::from_path(&root.join(format!("profiles/{p}.json"))))
        .collect::<Result<_, _>>()?;
    fixture::Plan::derive(
        &LoadedScenario::from_path(&smoke)?,
        &fs::read_to_string(smoke)?,
        &LoadedScenario::from_path(&full)?,
        profiles,
    )
}

#[test]
fn fixed_matrix_preserves_demand_and_cannot_drop_a_cell() -> Result<(), Error> {
    let plan = fixtures()?;
    let controls = &plan.trials["no-event"];
    for trials in plan.trials.values() {
        for (baseline, trial) in controls.iter().zip(trials) {
            assert_eq!(baseline.hosts, trial.hosts);
            assert_eq!(baseline.replication, trial.replication);
            assert_eq!(baseline.workload, trial.workload);
            assert_eq!(baseline.windows, trial.windows);
        }
    }
    assert_ne!(controls[0].workload, controls[1].workload);
    let mut incomplete = report::Matrix::new();
    incomplete.insert(("no-event", "direct"), Vec::new());
    assert!(report::reduce(&incomplete).is_err());
    assert!(crate::cli::parse_cli_args(["hosting-breakdown", "--seeds", "10000"]).is_err());
    Ok(())
}

#[test]
fn unpin_stops_the_copy_requirement_but_keeps_retired_bytes_and_grace() -> Result<(), Error> {
    let plan = fixtures()?;
    let mut m = plan.trials["retention-keep"][3].clone();
    let retired = &plan.trials["retention-unpin"][3];
    m.edition_retirements
        .clone_from(&retired.edition_retirements);
    m.name.clone_from(&retired.name);
    assert_eq!(&m, retired);
    let run = replay(&m, &plan.profiles[2].config, SEEDS[3])?;
    let mut t = charges::measure(&m, &run)?.totals;
    let edit = &run.result.stage2.edits[0];
    let retirement = &run.result.stage2.edition_retirements[0];
    let history = retirement.t_retire_ns - edit.t_edit_ns.unwrap();
    let leaf = m.dag().unwrap().min_leaf_bytes as u128;
    assert_eq!(
        t["target_byte_ns"],
        3 * (t["initial_raw_bytes"] * u128::from(fixture::WINDOW)
            + u128::from(edit.new_object_bytes) * u128::from(history))
    );
    assert_eq!(
        t["useful_byte_ns"],
        t["initial_logical_bytes"] * u128::from(fixture::WINDOW)
            + leaf * u128::from(history + retirement.grace_period_ns)
    );
    assert!(t["unreclaimed_byte_ns"] > 0 && t["history_byte_ns"] > 0);
    assert!(t["end_orphan_bytes"] > t["end_retired_only_bytes"]);
    assert!(t["end_retired_and_orphan_bytes"] <= t["end_retired_only_bytes"]);
    assert_eq!(
        t["unreclaimed_byte_ns"],
        t["end_retired_only_bytes"] * u128::from(m.windows.t_end_ns() - retirement.t_retire_ns)
    );
    assert!(
        run.score
            .opportunities
            .iter()
            .all(|o| o.trigger != "unexplained_loss")
    );
    *t.get_mut("unreclaimed_byte_ns").unwrap() -= 1;
    assert!(charges::reconcile(&t).is_err());
    Ok(())
}

#[test]
fn a_return_does_not_turn_required_transfers_into_savings() -> Result<(), Error> {
    let plan = fixtures()?;
    let m = &plan.trials["sleep"][0];
    let link = &plan.profiles[0].config;
    let run = replay(m, link, SEEDS[0])?;
    let t = charges::measure(m, &run)?.totals;
    assert!(t["return_bytes"] > 0 && t["return_and_inventory_bytes"] > 0);
    assert_eq!(t["departure_gap_bytes"], 0);
    assert_eq!(t["timing_get_bytes"], 0);
    let sleep = &m.sleep_outages[0];
    let after = m.windows.t_end_ns() - sleep.sleep_at_ns - sleep.duration_ns;
    assert_eq!(
        t["post_return_byte_ns"],
        t["initial_raw_bytes"] * u128::from(after)
    );
    assert!(t["post_return_byte_ns"] < t["return_surplus_byte_ns"]);
    let lost = &plan.trials["departure"][0];
    let mut lost = charges::measure(lost, &replay(lost, link, SEEDS[0])?)?.totals;
    assert!(lost["restoring_get_bytes"] > 0);
    assert_eq!(lost["return_bytes"], 0);
    assert!(lost["repeated_cid_bytes"] > 0 && lost["repeated_cid_bytes"] < lost["inventory_bytes"]);
    *lost.get_mut("maintenance_bytes").unwrap() += lost["inventory_bytes"];
    assert!(charges::reconcile(&lost).is_err());
    Ok(())
}

#[test]
fn a_race_bills_required_downloads_and_inventory_once() -> Result<(), Error> {
    let plan = fixtures()?;
    let m = &plan.trials["churn"][0];
    let run = replay(m, &plan.profiles[0].config, SEEDS[0])?;
    let t = charges::measure(m, &run)?.totals;
    assert!(t["extra_launches"] > 0 && t["coordination_get_bytes"] > 0);
    assert!(t["restoring_get_bytes"] > 0 && t["overlap_and_inventory_bytes"] > 0);
    assert!(
        t["coordination_get_bytes"] + t["restoring_get_bytes"] + t["overlap_and_inventory_bytes"]
            <= t["departure_gap_bytes"]
    );
    assert!(t["redundant_overlap_byte_ns"] < t["overlap_surplus_byte_ns"]);
    Ok(())
}
