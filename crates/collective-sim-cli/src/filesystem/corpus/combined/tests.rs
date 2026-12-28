use std::sync::Arc;

use collective_fs::draft::file_index::{FileIndex, Grouping};
use collective_object::ObjectRef;

use super::super::graph::{Objects, part, write};
use super::super::identity::{self, Nodes};
use super::super::{Answer, ready};
use super::*;
use crate::filesystem::DRAFT;

#[test]
fn crossing_the_cutoff_changes_the_file_schema_and_undo_restores_the_exact_tree() {
    let image = Image::import(&[
        (EMPTY, Source::Text("", 1)),
        (PAGE, Source::Fill(b'p', CUTOFF)),
    ])
    .unwrap();
    let base = Edition::import(Profile::Combined, &image, false).unwrap();
    let append = splice(PAGE, CUTOFF, 0, "x");
    let grown = ready(base.edit(append, 205)).unwrap();
    let clean = Edition::import(Profile::Combined, &image.edit(append).unwrap(), false).unwrap();
    assert_eq!(
        identity::exact(&grown.graph, &clean.graph).unwrap(),
        (true, true)
    );
    let undo = ready(grown.edit(splice(PAGE, CUTOFF, 1, ""), 205)).unwrap();
    assert_eq!(
        identity::exact(&base.graph, &undo.graph).unwrap(),
        (true, true)
    );
    let nodes = Nodes::read(&base.graph).unwrap();
    for path in [EMPTY, PAGE] {
        let file = base
            .graph
            .file(&ObjectRef::public(nodes.files[path].clone()))
            .unwrap();
        assert!(file.inline_bytes().is_some());
    }
    let nodes = Nodes::read(&grown.graph).unwrap();
    assert_eq!(nodes.parts[PAGE].len(), 1);
    assert!(
        grown
            .graph
            .file(&ObjectRef::public(nodes.files[PAGE].clone()))
            .is_err()
    );
    assert!(
        ready(
            grown
                .graph
                .answer(PAGE, &Op::Range(CUTOFF..CUTOFF + 1, "tail"))
        )
        .unwrap()
            == Answer::Bytes(vec![b'x'])
    );

    let mut wrong = grown.graph.clone();
    let data = nodes.parts[PAGE][0].child.cid();
    wrong.objects.insert(data.clone(), Arc::from([0]));
    let mut gate = Gate::default();
    gate.check(Case::Combined, ("clean", &clean.graph), ("changed", &wrong))
        .unwrap();
    assert!(!gate.independent());
    assert!(gate.failures[0].contains("raw["));
}

#[test]
fn a_valid_flat_list_short_index_or_other_grouping_is_not_a_combined_file() {
    let mut objects = Objects::new();
    let leaf = part(&mut objects, &vec![7; CUTOFF + 1]).unwrap();
    let list = FileSchema::Inline16KiB
        .multipart(vec![leaf.clone()])
        .unwrap();
    let reference = write(&mut objects, &list).unwrap();
    assert!(FileRoot::decode_combined(&reference, &objects[reference.cid()]).is_err());
    let short = part(&mut objects, &[7]).unwrap();
    for (policy, part) in [(Grouping::Anchored, short), (Grouping::Fixed, leaf)] {
        let index = FileIndex::build(policy, &[part], DRAFT).unwrap();
        let raw = index.nodes().next().unwrap().raw_bytes();
        assert!(FileRoot::decode_combined(index.root(), raw).is_err());
    }
}

#[test]
fn one_bad_history_pair_withholds_all_graphs_despite_correct_reads() {
    let mut w = Workload::default();
    let base = w
        .add(
            "original",
            Origin::Import(vec![(SCAN, Source::Binary(2 * WINDOW))]),
        )
        .unwrap();
    let inserted = w
        .add("insert", Origin::Change(base, splice(SCAN, 64, 0, PATCH)))
        .unwrap();
    let undo = w
        .add(
            "undo-insert",
            Origin::Change(inserted, splice(SCAN, 64, PATCH.len(), "")),
        )
        .unwrap();
    w.schedule(Case::Combined).unwrap();
    assert_eq!(w.checkpoints[undo].same_as, Some(base));
    w.checkpoints[undo].same_as = Some(inserted);
    let control = ready(evaluate(Profile::Combined, &w)).unwrap();
    assert!(!control.report.passed);
    assert!(control.graphs.is_empty());
    assert!(
        control
            .report
            .summary
            .contains("comparison-only, ineligible")
    );
    let fields = control.report.json.as_object().unwrap();
    assert_eq!(
        fields["requests_checked"],
        Json::uint(w.requests.len() as u64)
    );
    assert_eq!(fields["eligible"], Json::Bool(false));
}
