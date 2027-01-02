use std::sync::Arc;

use super::*;
use crate::filesystem::corpus::{Answer, ready};

#[test]
fn missing_evidence_or_one_raw_difference_blocks_an_otherwise_matching_profile() {
    let workload = Workload::generate(Case::History).unwrap();
    let mut trial = ready(run(Profile::Packed, &workload)).unwrap();
    let key = (Permuted, "shelf");
    let mut graph = trial.editions.remove(&key).unwrap();
    let missing = judge(&workload, &trial).err().expect("missing permutation");
    assert!(missing.to_string().contains("permuted:shelf"));

    // Change the captured leaf after verification, leaving every reference
    // and the root alone. A root-only or part-only gate would still pass.
    let listing = graph.listing().unwrap();
    let entry = listing.lookup("a.bin").unwrap().unwrap();
    let file = graph.file(&entry.child).unwrap();
    let leaf = file.parts()[0].child.cid();
    Arc::make_mut(graph.objects.get_mut(leaf).unwrap())[0] ^= 1;
    trial.editions.insert(key, graph);
    let report = judge(&workload, &trial).unwrap();
    assert!(!report.passed);
    assert!(report.summary.contains(&format!("raw[{leaf}]")));
    let row = report.json.as_object().unwrap();
    assert_eq!(row["eligible"], Json::Bool(false));
    assert_eq!(row["history_independent"], Json::Bool(false));
}

#[test]
fn a_missing_negative_witness_cannot_turn_into_an_eligible_policy() {
    let workload = Workload::generate(Case::History).unwrap();
    let mut trial = ready(run(Profile::GrowPart, &workload)).unwrap();
    let fresh = trial.get((Fresh, "grown")).unwrap();
    let replacement =
        Graph::reachable(trial.profile, fresh.root.clone(), fresh.objects.clone()).unwrap();
    trial.editions.insert((Edited, "grown"), replacement);
    let report = judge(&workload, &trial).unwrap();
    assert!(!report.passed);
    let row = report.json.as_object().unwrap();
    assert_eq!(row["history_independent"], Json::Bool(true));
    assert_eq!(row["eligible"], Json::Bool(false));
}

#[test]
fn a_bad_listing_is_not_an_expected_identity_failure() {
    let mut workload = Workload::default();
    workload
        .add("shelf", Origin::Import(vec![("z", Source::Directory)]))
        .unwrap();
    workload.schedule(Case::History).unwrap();
    workload.requests[0].expected = Answer::listing(std::iter::once(("z", false)), None);
    let error = ready(run(Profile::SplitPage, &workload))
        .err()
        .expect("wrong entry kind");
    assert!(error.to_string().contains("incorrect List"));
}
