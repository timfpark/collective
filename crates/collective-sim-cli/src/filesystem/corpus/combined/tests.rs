use std::sync::Arc;

use collective_fs::draft::file_index::{FileIndex, Grouping};
use collective_object::ObjectRef;

use super::super::graph::{Objects, part, write};
use super::super::identity::{self, Nodes};
use super::super::{Answer, catalogs, ready};
use super::*;
use crate::filesystem::DRAFT;

#[test]
fn adaptive_catalog_keeps_old_citations_but_withholds_a_divergent_history() {
    let mut w = Workload::default();
    let full = w.add("names-256", Origin::Catalog(256)).unwrap();
    let path = "item-000256";
    let wide = w
        .add(
            "names-257",
            Origin::Change(full, Edit::Create(path, Source::Fill(1, 4097))),
        )
        .unwrap();
    let undo = w
        .add("undo", Origin::Change(wide, Edit::Remove(path)))
        .unwrap();
    w.schedule(Case::Catalogs).unwrap();
    let control = ready(catalogs::evaluate(Layout::Adaptive, &w)).unwrap();
    let graph = |i: usize| control.graphs[i].as_ref().unwrap();
    assert_eq!(
        identity::exact(graph(full), graph(undo)).unwrap(),
        (true, true)
    );
    assert!(ready(graph(undo).answer(path, &Op::Lookup)).unwrap() == Answer::Absent);
    assert!(ready(graph(wide).answer(path, &Op::Read)).unwrap() == Answer::Bytes(vec![1; 4097]));

    let mut damaged = graph(wide).clone();
    let interior = Nodes::read(&damaged).unwrap().pages[1].clone();
    damaged.objects.insert(interior, Arc::from([0]));
    assert_eq!(
        identity::exact(graph(wide), &damaged).unwrap(),
        (true, false)
    );
    assert!(ready(damaged.answer("item-000001", &Op::Lookup)).is_err());

    w.checkpoints[undo].same_as = Some(wide);
    let rejected = ready(catalogs::evaluate(Layout::Adaptive, &w)).unwrap();
    assert!(!rejected.report.passed);
    assert!(rejected.graphs.is_empty());
}

#[test]
fn crossing_the_cutoff_changes_the_file_schema_and_undo_restores_the_exact_tree() {
    let image = Image::import(&[
        (EMPTY, Source::Text("", 1)),
        (PAGE, Source::Fill(b'p', CUTOFF)),
    ])
    .unwrap();
    let profile = Profile::Ordered(Manifest::Indexed);
    let base = Edition::import(profile, &image, false).unwrap();
    let append = splice(PAGE, CUTOFF, 0, "x");
    let grown = ready(base.edit(append, 205)).unwrap();
    let clean = Edition::import(profile, &image.edit(append).unwrap(), false).unwrap();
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
fn adaptive_manifest_grows_on_occurrence_257_and_shrinks_to_the_exact_flat_edition() {
    let profile = Profile::Ordered(Manifest::Adaptive);
    let length = 256 * WINDOW;
    let image = Image::import(&[
        (
            SCAN,
            Source::Text(manifests::PERIOD, length / manifests::PERIOD.len()),
        ),
        (PAGE, Source::Text("unchanged", 1)),
    ])
    .unwrap();
    let base = Edition::import(profile, &image, false).unwrap();
    let before = Nodes::read(&base.graph).unwrap();
    let file = base
        .graph
        .file(&ObjectRef::public(before.files[SCAN].clone()))
        .unwrap();
    assert_eq!(file.parts().len(), 256);
    assert!(file.parts().iter().all(|part| part == &file.parts()[0]));

    let append = splice(SCAN, length, 0, "x");
    let grown = ready(base.edit(append, 205)).unwrap();
    let clean = Edition::import(profile, &image.edit(append).unwrap(), true).unwrap();
    assert_eq!(
        identity::exact(&clean.graph, &grown.graph).unwrap(),
        (true, true)
    );
    let after = Nodes::read(&grown.graph).unwrap();
    assert_eq!(before.files[PAGE], after.files[PAGE]);
    assert_eq!(&after.parts[SCAN][..256], file.parts());
    assert_eq!(after.parts[SCAN][256].length, 1);
    assert!(!after.indexes[SCAN].is_empty());
    let undo = ready(grown.edit(splice(SCAN, length, 1, ""), 205)).unwrap();
    assert_eq!(
        identity::exact(&base.graph, &undo.graph).unwrap(),
        (true, true)
    );
    assert_eq!(undo.work.parts_encoded, 0);

    let mut damaged = grown.graph.clone();
    damaged
        .objects
        .remove(after.indexes[SCAN][0][0].child.cid());
    assert_eq!(
        identity::exact(&clean.graph, &damaged).unwrap(),
        (true, false)
    );
    assert!(ready(damaged.answer(SCAN, &Op::Range(0..WINDOW, "prefix"))).is_err());
}

#[test]
fn a_valid_flat_list_short_index_or_other_grouping_is_not_a_combined_file() {
    let mut objects = Objects::new();
    let leaf = part(&mut objects, &vec![7; CUTOFF + 1]).unwrap();
    let list = FileSchema::Inline16KiB
        .multipart(vec![leaf.clone()])
        .unwrap();
    let reference = write(&mut objects, &list).unwrap();
    assert!(
        FileRoot::decode_ordered(Manifest::Indexed, &reference, &objects[reference.cid()]).is_err()
    );
    let small = FileIndex::build(Grouping::Anchored, list.parts(), DRAFT).unwrap();
    let raw = small.nodes().next().unwrap().raw_bytes();
    assert!(FileRoot::decode_ordered(Manifest::Adaptive, small.root(), raw).is_err());
    let wrong = write(
        &mut objects,
        &FileSchema::V1.multipart(list.parts().to_vec()).unwrap(),
    )
    .unwrap();
    assert!(FileRoot::decode_ordered(Manifest::Adaptive, &wrong, &objects[wrong.cid()]).is_err());
    let short = part(&mut objects, &[7]).unwrap();
    for (policy, part) in [(Grouping::Anchored, short), (Grouping::Fixed, leaf)] {
        let index = FileIndex::build(policy, &[part], DRAFT).unwrap();
        let raw = index.nodes().next().unwrap().raw_bytes();
        assert!(FileRoot::decode_ordered(Manifest::Indexed, index.root(), raw).is_err());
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
    let control = ready(evaluate(
        Case::Combined,
        Profile::Ordered(Manifest::Indexed),
        &w,
    ))
    .unwrap();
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

    w.requests.clear();
    w.schedule(Case::Manifests).unwrap();
    let adaptive = ready(manifests::evaluate(Manifest::Adaptive, &w)).unwrap();
    assert!(!adaptive.report.passed);
    assert!(adaptive.graphs.is_empty());
}
