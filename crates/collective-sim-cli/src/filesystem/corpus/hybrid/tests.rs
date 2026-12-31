use super::*;
use crate::filesystem::corpus::chunks::Algorithm;
use crate::filesystem::corpus::fill::measure::scan;
use crate::filesystem::corpus::ready;

fn incremental(old: &Graph, edit: Edit) -> Layout {
    let result = apply(old, Pass::Incremental(edit)).unwrap();
    // Graph::apply reads the entire old file and reimports the edited bytes.
    assert!(result.graph == ready(old.apply(edit)).unwrap());
    result
}

#[test]
fn repeated_parts_need_a_real_reset_and_append_reopens_a_short_tail() {
    let policy = Policy::new(Algorithm::Fixed, 64, 256, 1024).unwrap();
    let old = Profile::Chunks(policy)
        .import([(SCAN.into(), Source::Text(PATCH, 128).node())].into_iter())
        .unwrap();
    let insert = |copies| Edit::Splice {
        path: SCAN,
        offset: 256,
        remove: 0,
        insert: PATCH,
        copies,
    };
    let shifted = incremental(&old, insert(1));
    assert_eq!(shifted.replaced, 256..8192);
    assert_eq!(shifted.cutter_bytes, 8192 - 256 + 64);
    assert_eq!(shifted.work.prior_bytes_decoded, 8192 - 256);
    let appended = incremental(&shifted.graph, splice(SCAN, 8256, 0, "!"));
    assert_eq!(appended.replaced, 8192..8256);
    assert_eq!(appended.cutter_bytes, 65);

    let aligned = incremental(&old, insert(4));
    assert_eq!(aligned.replaced, 256..256);
    assert_eq!(aligned.cutter_bytes, 256);
    assert_eq!(aligned.work.prior_bytes_decoded, 0);
    let undo = incremental(&aligned.graph, splice(SCAN, 256, 256, ""));
    assert_eq!(undo.replaced, 256..512);
    assert_eq!(undo.cutter_bytes, 0);
    assert_eq!(undo.work.parts_encoded, 0);
    assert!(undo.graph == old);
}

#[test]
fn content_cuts_restart_mid_file_and_skip_untouched_parts_after_a_splice() {
    for algorithm in [Algorithm::Gear, Algorithm::Rabin] {
        let policy = Policy::new(algorithm, 256, 1024, 4096).unwrap();
        let old = Profile::Chunks(policy)
            .import([(SCAN.into(), Source::Binary(65536).node())].into_iter())
            .unwrap();
        let (_, file) = scan(&old).unwrap();
        let start = file.parts()[..4]
            .iter()
            .map(|p| p.length as usize)
            .sum::<usize>();
        let changed = incremental(&old, splice(SCAN, start + 1, 0, PATCH));
        assert_eq!(changed.replaced.start, start);
        assert!(changed.replaced.end < 65536);
        assert_eq!(changed.cutter_bytes, changed.replaced.len() + PATCH.len());
        assert_eq!(
            changed.work.prior_bytes_decoded,
            changed.replaced.len() as u64
        );
        let undo = incremental(&changed.graph, splice(SCAN, start + 1, PATCH.len(), ""));
        assert!(undo.graph == old);

        // Deleting across cuts may leave a short edge on either side. Do
        // not decode the wholly removed intervening parts.
        let remove = file.parts()[4..8].iter().map(|p| p.length as usize).sum();
        let spanning = incremental(&old, splice(SCAN, start - 1, remove, PATCH));
        assert!(spanning.work.prior_bytes_decoded < spanning.replaced.len() as u64);
    }
}

#[test]
fn hybrid_cuts_only_the_overflowing_draft_window() {
    let policy = Policy::new(Algorithm::Gear, 256, 512, 1024).unwrap();
    let old = Profile::Chunks(policy)
        .import([(SCAN.into(), Source::Binary(16384).node())].into_iter())
        .unwrap();
    let (_, original) = scan(&old).unwrap();
    let short = apply(&old, Pass::Hybrid(splice(SCAN, 1, 64, PATCH))).unwrap();
    assert_eq!(short.cutter_bytes, 0);
    let (_, before) = scan(&short.graph).unwrap();
    assert_eq!(&before.parts()[1..], &original.parts()[1..]);

    let edit = Edit::Splice {
        path: SCAN,
        offset: 1,
        remove: 0,
        insert: "x",
        copies: 1024,
    };
    let split = apply(&short.graph, Pass::Hybrid(edit)).unwrap();
    let (_, after) = scan(&split.graph).unwrap();
    assert_eq!(split.cutter_bytes, before.parts()[0].length as usize + 1024);
    assert!(after.parts().len() > before.parts().len());
    assert!(after.parts().ends_with(&before.parts()[1..]));
    assert_eq!(split.work.prior_bytes_decoded, before.parts()[0].length);
}

#[test]
fn readable_history_dependent_cuts_never_pass_as_incremental_publication() {
    let policy = Policy::new(Algorithm::Fixed, 64, 256, 1024).unwrap();
    let mut w = Workload::default();
    let base = w
        .add("base", Origin::Import(vec![(SCAN, Source::Binary(16384))]))
        .unwrap();
    let changed = w
        .add("prepend", Origin::Change(base, splice(SCAN, 0, 0, PATCH)))
        .unwrap();
    w.add("undo", Origin::Change(changed, splice(SCAN, 0, 64, "")))
        .unwrap();
    let overwrite = splice(SCAN, 512, 64, PATCH);
    let middle = w.add("middle", Origin::Change(base, overwrite)).unwrap();
    w.schedule(Case::Hybrid).unwrap();
    let mut trial = run(policy, &w).unwrap();
    let report = ready(judge(policy, &w, &trial)).unwrap();
    assert!(report.passed);
    let fields = report.json.as_object().unwrap();
    for name in ["local_control", "hybrid_control"] {
        let control = fields[name].as_object().unwrap();
        assert_eq!(control["history_independent"], Json::Bool(false));
        assert_eq!(control["eligible"], Json::Bool(false));
    }

    // A from-zero fixed pass writes the correct graph but didn't skip the
    // certified suffix. Identity alone is not evidence of incremental work.
    let mut full = apply(&trial[base].published.graph, Pass::Fixed(overwrite)).unwrap();
    std::mem::swap(&mut trial[middle].published, &mut full);
    let rebuilt = ready(judge(policy, &w, &trial)).unwrap();
    assert!(!rebuilt.passed);
    let fields = rebuilt.json.as_object().unwrap();
    assert_eq!(fields["history_independent"], Json::Bool(true));
    assert_eq!(fields["eligible"], Json::Bool(false));
    trial[middle].published = full;

    let draft = trial[changed].draft();
    trial[changed].published.graph =
        Graph::reachable(draft.profile, draft.root.clone(), draft.objects.clone()).unwrap();
    let report = ready(judge(policy, &w, &trial)).unwrap();
    assert!(!report.passed);
    assert_eq!(
        report.json.as_object().unwrap()["eligible"],
        Json::Bool(false)
    );
    assert!(
        report
            .summary
            .contains("first difference at scan.bin part[0]")
    );
}
