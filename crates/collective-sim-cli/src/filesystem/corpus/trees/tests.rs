use super::*;
use crate::filesystem::corpus::ready;

fn small() -> Workload {
    let mut workload = Workload::default();
    let original = Origin::Import(vec![(PATH, Source::Binary(16 * LEAF_BYTES))]);
    workload.add("original", original).unwrap();
    for (id, parent, remove, insert) in [("insert", 0, 0, "X"), ("undo", 1, LEAF_BYTES, "")] {
        let edit = Edit::Splice {
            path: PATH,
            offset: LEAF_BYTES,
            remove,
            insert,
            copies: LEAF_BYTES,
        };
        workload.add(id, Origin::Change(parent, edit)).unwrap();
    }
    workload.schedule(Case::Trees).unwrap();
    workload
}

#[test]
fn identical_payload_edits_charge_only_the_groups_each_layout_rewrites() {
    let controls = ready(check(&small())).unwrap();
    assert_eq!(controls.len(), 3);
    let mut payloads = Vec::new();
    for control in controls {
        assert!(control.report.passed);
        let report = control.report.json.as_object().unwrap();
        let rows = report["checkpoints"].as_array().unwrap();
        let before = rows[0].as_object().unwrap();
        let after = rows[1].as_object().unwrap();
        let undo = rows[2].as_object().unwrap();
        for key in ["root_cid", "file_cid", "reachable_sha256"] {
            assert_eq!(before[key], undo[key]);
        }
        let delta = after["delta"].as_object().unwrap();
        let work = after["work"].as_object().unwrap();
        assert_eq!(work["leaves_encoded"], Json::uint(1));
        assert_eq!(delta["new_data_bytes"], work["data_bytes_encoded"]);
        assert_eq!(delta["new_data_objects"], Json::uint(1));
        assert_eq!(
            undo["delta"].as_object().unwrap()["new_data_bytes"],
            Json::uint(0)
        );
        let index = control.graphs[1].as_ref().unwrap().profile != Profile::Trees(None);
        assert_eq!(delta["new_intermediate_nodes"].as_u64().unwrap() > 0, index);
        assert_eq!(work["references_scanned"].as_u64().unwrap() > 17, index);
        assert_eq!(
            after["fresh_work"].as_object().unwrap()["leaves_encoded"],
            Json::uint(17)
        );
        payloads.push(after["ordered_parts_sha256"].clone());
    }
    assert!(payloads.windows(2).all(|pair| pair[0] == pair[1]));
}

#[test]
fn a_changed_interior_object_or_an_edit_unrelated_to_the_oracle_fails_the_gate() {
    let mut workload = small();
    let leaves = Leaves::import(&workload.checkpoints[1].image).unwrap();
    let build = || Edition::build(Some(Grouping::Fixed), &leaves, None).unwrap();
    let clean = build();
    let mut edited = build();
    let layout = edited.graph.file_layout(&edited.file).unwrap();
    let interior = layout.levels[0][0].child.cid();
    edited.graph.objects.remove(interior);
    let error = compare_with_seed(
        Case::Trees,
        workload.draw.data,
        ("fresh", &clean.graph),
        ("edited", &edited.graph),
    )
    .err()
    .expect("missing index child");
    assert!(error.to_string().contains("comparison-only, ineligible"));

    workload.checkpoints[1].origin = Origin::Change(
        0,
        Edit::Splice {
            path: PATH,
            offset: 0,
            remove: 0,
            insert: "X",
            copies: LEAF_BYTES,
        },
    );
    let error = ready(check(&workload)).err().expect("wrong history");
    assert!(error.to_string().contains("comparison-only, ineligible"));
}

#[test]
fn a_failed_history_pair_is_never_eligible_even_with_verified_reads() {
    let mut workload = small();
    workload.checkpoints[2].same_as = Some(1);
    for control in ready(check(&workload)).unwrap() {
        let report = control.report.json.as_object().unwrap();
        assert_eq!(
            report["requests_checked"].as_u64(),
            Some(workload.requests.len() as u64)
        );
        assert!(!control.report.passed);
        assert_eq!(report["eligible"], Json::Bool(false));
        assert_eq!(report["history_independent"], Json::Bool(false));
        assert!(
            control
                .report
                .summary
                .contains("comparison-only, ineligible")
        );
    }
}
