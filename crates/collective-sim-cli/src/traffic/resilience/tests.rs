use super::*;

fn draw(name: &str, seed: u64) -> Draw {
    Draw::freeze(seed, &fixture::workload(seed), &cohort_links(name).unwrap()).unwrap()
}

#[test]
fn pairing_rejects_changed_demand_budget_links_and_replay_drift() {
    let inputs = draw("direct", 1000);
    let clean = Pass::run(inputs.clone(), Condition::Clean).unwrap();
    let mut other = Pass::run(inputs.clone(), Condition::Clean).unwrap();
    clean.check_pair(&other, true).unwrap();

    other.draw.manifest.workload.as_mut().unwrap().requests[0].at_ns += 1;
    assert!(clean.check_pair(&other, false).is_err());
    other.draw = inputs.clone();
    other.draw.manifest.hosts.honest_hosts[0].storage_budget_bytes += 1;
    assert!(clean.check_pair(&other, false).is_err());
    other.draw = inputs.clone();
    other
        .draw
        .links
        .cohorts
        .get_mut("fiber")
        .unwrap()
        .link
        .uplink_bps += 1;
    assert!(clean.check_pair(&other, false).is_err());
    other.draw = inputs;
    other.run.trace_fingerprint = "0".repeat(64);
    assert!(clean.check_pair(&other, true).is_err());
    other
        .run
        .trace_fingerprint
        .clone_from(&clean.run.trace_fingerprint);
    other.evidence = Json::Null;
    assert!(clean.check_pair(&other, true).is_err());
}

#[test]
fn missing_cohort_and_duplicate_or_reordered_draws_cannot_shrink_the_population() {
    let mut inputs = draw("tor", 1001);
    let roster = &inputs.manifest.hosts.honest_hosts;
    inputs
        .manifest
        .workload
        .as_mut()
        .unwrap()
        .requests
        .retain(|r| roster[r.reader_host].cohort.as_deref() != Some("mobile"));
    assert!(
        matches!(Pass::run(inputs, Condition::Clean), Err(e) if e.to_string().contains("cohort"))
    );
    let mut seeds = SuiteTier::Smoke.default_seeds().to_vec();
    seeds.swap(0, 1);
    assert!(check_draws(SuiteTier::Smoke, &seeds).is_err());
    seeds[0] = seeds[1];
    assert!(check_draws(SuiteTier::Smoke, &seeds).is_err());
}

#[test]
fn mixed_profile_keeps_the_honest_workload_during_provider_loss() {
    let inputs = draw("dual", 10000);
    let clean = Pass::run(inputs.clone(), Condition::Clean).unwrap();
    let lost = Pass::run(inputs, Condition::ProviderLoss).unwrap();
    clean.check_pair(&lost, false).unwrap();
    assert!(
        lost.run.opening_speed.verified_complete_reads
            < clean.run.opening_speed.verified_complete_reads
    );
    assert!(!lost.run.durability.unwrap().recovery_completed);
}
