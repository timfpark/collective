use super::*;
use crate::config::{LinkProfileConfig, LoadedLinkProfile, LoadedScenario, ScenarioManifest};
use collective_runtime::DurationNs;

#[test]
fn each_arm_changes_only_its_named_input() -> Result<(), Error> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
    let source = LoadedScenario::from_path(&root.join(format!("smoke/{SCENARIO}.json")))?;
    let profile = LoadedLinkProfile::from_path(&root.join("profiles/direct.json"))?;
    let direct = Arm::control(&source, &profile)?;
    let mut hashes = BTreeSet::new();
    for factor in FACTORS {
        let mut arm = direct.vary(factor)?;
        let params = arm.parameters()?;
        assert_ne!(params, direct.parameters()?);
        assert!(
            hashes.insert(
                params.as_object().unwrap()["sha256"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            )
        );
        // Remove just the declared change and compare the entire typed input,
        // including non-reported fields like mid-stream drops and jitter.
        for (name, c) in &mut arm.profile.cohorts {
            let base = profile.config.cohorts[name];
            match factor {
                "latency" => c.link.base_rtt = base.link.base_rtt,
                "bandwidth" => c.link.uplink_bps = base.link.uplink_bps,
                "loss" => c.link.drop_rate = base.link.drop_rate,
                "nat" => c.reachability = base.reachability,
                "request-timeout" => arm.timeout = direct.timeout,
                "reconcile-interval" => arm.interval = direct.interval,
                _ => unreachable!(),
            }
        }
        assert_eq!(arm.profile, profile.config);
        assert_eq!(
            (arm.timeout, arm.interval),
            (direct.timeout, direct.interval)
        );
    }
    Ok(())
}

/// One spare disk and one sleeping holder. Both ordinary links deliver
/// before wake, while a timeout shorter than the RTT prevents discovery.
fn sleep(rtt: u64, timeout: u64) -> Replay {
    let mut m = ScenarioManifest::parse_str(
        r#"{
        "schema_version":1, "name":"sensitivity",
        "windows":{"warmup_ms":70, "measurement_ms":500},
        "hosts":{"count":4, "storage_budget_bytes":65536, "peer_order":"configured"},
        "dag":{"depth":0, "leaf_bytes":512, "initial_replica_hosts":[1,2]},
        "replication":{"k_target":3, "reconcile_interval_ms":100, "initial_jitter_max_ms":0,
                       "wake_jitter_max_ms":0, "announce_initial_roots":false},
        "sleep_outages":[{"sleep_at_ms":120, "duration_ms":280, "hosts":[2]}]
    }"#,
    )
    .unwrap();
    m.hosts.request_timeout = DurationNs::from_millis(timeout);
    let profile = LinkProfileConfig::parse_str(&format!(
        r#"{{
        "schema_version":1, "name":"direct", "transport_mode":"direct",
        "default_link":{{"preset":"ideal", "base_rtt_ms":{rtt}}}
    }}"#
    ))
    .unwrap();
    replay(&m, &profile, 1000).unwrap()
}

#[test]
fn only_the_time_between_matching_flushes_is_paid_but_an_extra_copy_outlives_wake()
-> Result<(), Error> {
    let early = sleep(10, 100);
    let late = sleep(15, 100);
    let failed = sleep(10, 1);
    let bytes = *early.replicas.sizes.values().next().unwrap();
    let first = early.score.rows[0].flush.unwrap().0;
    let second = late.score.rows[0].flush.unwrap().0;
    assert!(first < second && failed.work.pulls.is_empty());
    let timing = attribution::compare(&late, &early)?;
    let timing = timing.as_object().unwrap();
    let extra = bytes * (second - first);
    assert_eq!(timing["durable_byte_ns"].as_u64(), Some(extra));
    assert_eq!(timing["timing_only_byte_ns"].as_u64(), Some(extra));
    assert_eq!(timing["persistent_surplus_byte_ns"].as_u64(), Some(0));

    let persistent = attribution::compare(&failed, &early)?;
    let persistent = persistent.as_object().unwrap();
    let charge = bytes * (early.result.stage2.storage_timeline.t_end_ns - first);
    assert_eq!(
        persistent["persistent_surplus_byte_ns"].as_u64(),
        Some(charge)
    );
    let event = persistent["first_charges"].as_array().unwrap()[0]
        .as_object()
        .unwrap();
    assert_eq!(event["delta_byte_ns"].as_u64(), Some(charge));
    let opener = event["opening"].as_object().unwrap()["candidate"]
        .as_object()
        .unwrap();
    let evidence = opener["evidence"].as_object().unwrap();
    assert_eq!(evidence["class"].as_str(), Some("apparent_deficit"));
    assert_eq!(
        evidence["unseen"].as_object().unwrap()["sleeping"].as_u64(),
        Some(1)
    );
    assert_eq!(evidence["flushed_ns"].as_u64(), Some(first));
    Ok(())
}

#[test]
fn paired_storage_refuses_changed_objects_or_unexplained_byte_time() {
    let a = sleep(10, 100);
    let mut b = sleep(10, 100);
    let same = attribution::compare(&a, &b).unwrap();
    assert!(
        same.as_object().unwrap()["first_charges"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    b.score.exposure[1].durable += 1;
    assert!(attribution::compare(&a, &b).is_err());
    b.score.exposure[1].durable -= 1;
    *b.replicas.sizes.values_mut().next().unwrap() += 1;
    assert!(attribution::compare(&a, &b).is_err());
}
