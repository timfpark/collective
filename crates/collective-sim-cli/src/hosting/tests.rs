use std::collections::BTreeSet;

use super::*;

#[test]
fn matched_inputs_keep_one_publisher_and_never_expand_unsupported_rows() -> Result<(), Error> {
    let mut sizes = BTreeSet::new();
    let mut checks = BTreeSet::new();
    let mut scenarios = BTreeMap::new();
    for &(name, role, case) in MATRIX {
        let (entry, scenario) = case.prepare(name, role)?;
        let entry = entry.as_object().unwrap();
        let Some(manifest) = scenario else {
            assert!(entry["manifest"].is_null() && entry["scenario_manifest_sha256"].is_null());
            assert!(entry["reason"].as_str().is_some_and(|s| !s.is_empty()));
            assert!(!matches!(
                role,
                Role::Fit | Role::Contrast(_) | Role::Validation
            ));
            continue;
        };
        let dag = manifest.dag().unwrap();
        assert_eq!(dag.initial_holder_hosts(), BTreeSet::from([0]));
        let rep = manifest.replication.as_ref().unwrap();
        for host in &manifest.hosts.honest_hosts {
            assert_eq!(
                host.storage_budget_bytes > 0,
                rep.participating_hosts.contains(&host.index)
            );
        }
        let bytes = dag.leaf_count * dag.min_leaf_bytes;
        if matches!(role, Role::Validation) {
            checks.insert(bytes);
        } else {
            sizes.insert(bytes);
        }
        scenarios.insert(name, manifest);
    }
    assert!(!checks.is_empty() && checks.is_disjoint(&sizes));
    assert!(
        checks
            .iter()
            .all(|b| b > sizes.first().unwrap() && b < sizes.last().unwrap())
    );
    let reference = &scenarios["reference"];
    for name in ["peers_low", "peers_high", "peers_32"] {
        let other = &scenarios[name];
        assert_ne!(
            other.hosts.honest_hosts.len(),
            reference.hosts.honest_hosts.len()
        );
        assert_eq!(other.replication, reference.replication);
        assert_eq!(other.dataset, reference.dataset);
        assert_eq!(other.workload, reference.workload);
    }
    Ok(())
}

#[test]
fn read_terms_remove_offered_bytes_and_held_back_errors_cannot_refit_them() -> Result<(), Error> {
    let mut rows = Rows::new();
    for &(name, role, case) in MATRIX {
        let Some(m) = case.prepare(name, role)?.1 else {
            continue;
        };
        let dag = m.dag().unwrap();
        let peers = m.hosts.honest_hosts.len() as u64;
        let objects = dag.leaf_count as u64 + 1;
        let requested = 4 * dag.min_leaf_bytes as u64;
        let hours = m.windows.measurement.as_nanos() / (3600 * NANOS_PER_SEC);
        let reads = 50 + 2 * requested + 7 * objects + 3 * peers;
        rows.insert(
            name,
            Sample {
                logical: dag.leaf_count as u64 * dag.min_leaf_bytes as u64,
                requested,
                objects,
                peers,
                hours,
                reads,
                storage: 1.0,
                initial: 1,
                background: 1,
            },
        );
    }
    let analyze = |rows: &Rows| -> Result<_, Error> {
        let report = analysis::summarize("test", std::slice::from_ref(rows))?;
        Ok(report.as_object().unwrap()["requested_read_bytes"]
            .as_object()
            .unwrap()
            .clone())
    };
    let fit = analyze(&rows)?;
    for (term, expected) in [
        ("fixed_at_one_hour", 50.0),
        ("per_byte", 2.0),
        ("per_physical_object", 7.0),
        ("per_peer", 3.0),
    ] {
        assert_eq!(
            fit[term].as_object().unwrap()["median"].as_f64(),
            Some(expected)
        );
    }
    assert_eq!(fit["validation_passed"], Json::Bool(true));
    rows.get_mut("check_size").unwrap().reads *= 2;
    let changed = analyze(&rows)?;
    assert_eq!(changed["validation_passed"], Json::Bool(false));
    assert_eq!(fit["per_byte"], changed["per_byte"]);
    rows.remove("bytes_high");
    assert!(analyze(&rows).is_err());
    Ok(())
}
