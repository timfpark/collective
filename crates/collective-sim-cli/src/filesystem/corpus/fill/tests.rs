use super::measure::Delta;
use super::*;
use crate::filesystem::corpus::graph::{self, Objects};
use crate::filesystem::corpus::{Answer, Edit, Op, ready, splice};
use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::file::{File, MAX_FILE_PARTS};

fn edit(offset: usize, remove: usize, insert: &'static str) -> Edit {
    splice(SCAN, offset, remove, insert)
}

fn local(old: &Graph, splice: Edit) -> Layout {
    let Output::Written(layout) = rewrite(old, Pass::Local(splice)).unwrap() else {
        panic!("expected a supported local edit")
    };
    layout
}

#[test]
fn odd_overflow_splits_locally_and_deletion_rejoins_the_original_bytes() {
    let file = Source::Binary(MIB + 17).node();
    let base = Profile::Local(100)
        .import([(SCAN.into(), file)].into_iter())
        .unwrap();
    let (_, original) = measure::scan(&base).unwrap();
    let at = 128 * 1024;
    let inserted = local(&base, edit(at, 0, "X"));
    let (_, split) = measure::scan(&inserted.graph).unwrap();
    assert_eq!(split.parts()[0].length, 524_289);
    assert_eq!(split.parts()[1].length, 524_288);
    assert_eq!(&split.parts()[2..], &original.parts()[1..]);
    assert_eq!(inserted.work.prior_bytes_decoded, MIB as u64);
    assert_eq!(inserted.work.bytes_scanned, MIB as u64 + 1);
    let Answer::Bytes(mut expected) = ready(base.answer(SCAN, &Op::Read)).unwrap() else {
        panic!("expected original scan bytes")
    };
    expected.insert(at, b'X');
    assert!(ready(inserted.graph.answer(SCAN, &Op::Read)).unwrap() == Answer::Bytes(expected));

    let undo = local(&inserted.graph, edit(at, 1, ""));
    assert_eq!(undo.work.parts_encoded, 1);
    assert_eq!(undo.work.prior_bytes_decoded, MIB as u64 + 1);
    assert!(undo.graph == base);
}

#[test]
fn repeated_cids_count_once_for_storage_but_every_time_toward_the_part_limit() {
    let mut objects = Objects::new();
    let part = graph::part(&mut objects, b"repeated-part-123").unwrap();
    let file = File::from_parts(vec![part.clone(); MAX_FILE_PARTS - 1]).unwrap();
    let directory = Directory::new(vec![DirectoryEntry {
        name: SCAN.into(),
        kind: EntryKind::File,
        child: graph::write(&mut objects, &file).unwrap(),
    }])
    .unwrap();
    let root = graph::write(&mut objects, &directory).unwrap();
    let base = Graph::reachable(Profile::Local(75), root, objects).unwrap();
    let splice = edit(17, 0, "repeated-part-123");
    let full = local(&base, splice);
    let delta = Delta::between(Some(&base), &full.graph).unwrap();
    assert_eq!(delta.retained_cids, 1);
    assert_eq!(delta.retained_parts, 255);
    assert_eq!(delta.retained_bytes, 255 * 17);
    assert_eq!(delta.new_unique_data_bytes, 0);
    assert_eq!(
        delta.new_unique_metadata_bytes,
        full.work.metadata_bytes_encoded
    );
    assert_eq!(full.work.ancestors_touched, 2);
    assert_eq!(full.work.prior_bytes_decoded, 0);
    assert_eq!(
        full.work.data_bytes_encoded,
        base.raw(&part.child).unwrap().len() as u64
    );
    assert!(matches!(
        rewrite(&full.graph, Pass::Local(splice)).unwrap(),
        Output::Unsupported(257)
    ));
}

#[test]
fn correct_file_bytes_cannot_make_a_history_dependent_publication_eligible() {
    let mut workload = Workload::default();
    let base = workload
        .add("base", Origin::Import(vec![(SCAN, Source::Binary(MIB))]))
        .unwrap();
    let changed = workload
        .add("insert", Origin::Change(base, edit(128 * 1024, 0, PATCH)))
        .unwrap();
    workload.schedule(Case::Fill).unwrap();
    let profile = Profile::Local(75);
    let mut trial = run(profile, &workload).unwrap();
    assert!(ready(judge(profile, &workload, &trial)).unwrap().passed);

    let edition = trial[changed].as_mut().ok().unwrap();
    let raw = edition.working();
    edition.published.graph =
        Graph::reachable(profile, raw.root.clone(), raw.objects.clone()).unwrap();
    let report = ready(judge(profile, &workload, &trial)).unwrap();
    assert!(!report.passed);
    let row = report.json.as_object().unwrap();
    assert_eq!(row["eligible"], Json::Bool(false));
    assert_eq!(row["history_independent"], Json::Bool(false));
    assert!(
        report
            .summary
            .contains("first difference at scan.bin part[0]")
    );
}
