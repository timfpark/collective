//! FSX-07. Vary the target within each cutter, then the file version at
//! the fixed 1 MiB control. The question offsets never depend on the cuts.

use std::collections::{BTreeMap, BTreeSet};

use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::file::{FileSchema, MAX_FILE_PARTS};
use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::chunks::{self, Algorithm, Policy, Suffix};
use super::fill::layout::{Output, Pass, rewrite};
use super::fill::measure::scan;
use super::flat::Control;
use super::graph::{Graph, Profile};
use super::{
    Edit, Error, Json, MIB, Op, Origin, PATCH, SCAN, Source, WINDOW, Workload, history, object,
    splice,
};

pub(super) fn populate(w: &mut Workload) -> Result<(), Error> {
    let import = |source| {
        Origin::Import(vec![
            (SCAN, source),
            ("sibling.txt", Source::Text("another page", 1)),
            ("index", Source::Directory),
        ])
    };
    let change =
        |parent, at, remove, insert| Origin::Change(parent, splice(SCAN, at, remove, insert));
    let base = w.add("original", import(Source::Binary(8 * MIB)))?;
    w.add("overwrite", change(base, 64, 64, PATCH))?;
    let inserted = w.add("insert", change(base, 64, 0, PATCH))?;
    w.add("overwrite-via-insert", change(inserted, 128, 64, ""))?;
    w.add("undo", change(inserted, 64, 64, ""))?;

    w.add("empty", import(Source::Fill(0, 0)))?;
    for (limit, [below, at, above, restored]) in [
        (
            1024,
            ["page_1023", "page_1024", "page_1025", "restore_1024"],
        ),
        (
            4096,
            ["page_4095", "page_4096", "page_4097", "restore_4096"],
        ),
        (
            16384,
            ["page_16383", "page_16384", "page_16385", "restore_16384"],
        ),
    ] {
        let a = w.add(below, import(Source::Fill(b'p', limit - 1)))?;
        let b = w.add(at, change(a, limit - 1, 0, "p"))?;
        let c = w.add(above, change(b, limit, 0, "p"))?;
        w.add(restored, change(c, limit, 1, ""))?;
    }

    // Rabin cuts zeroes at the minimum, regardless of its target. Count
    // occurrences even when all the full parts have one CID.
    w.add("capacity", import(Source::Fill(0, 16 * MIB)))?;
    w.add("over-capacity", import(Source::Fill(0, 16 * MIB + 1)))?;
    Ok(())
}

pub(super) fn requests(id: &'static str, length: usize, rng: &mut ChaCha20Rng) -> Vec<Op> {
    if length >= 16 * MIB {
        return vec![Op::Range(length - WINDOW..length, id)];
    }
    let mut ops = vec![Op::Lookup];
    if length == 0 {
        ops.push(Op::Read);
    } else if length < WINDOW {
        // Keep each complete page size separate in the percentile tables.
        ops.push(Op::Range(0..length, id));
    } else {
        for (label, start) in [
            ("first_64_kib", 0),
            ("aligned_range", MIB),
            ("cross_boundary_range", MIB - WINDOW / 2),
            ("random_range", rng.gen_range_usize(0, length - WINDOW + 1)),
        ] {
            ops.push(Op::Range(start..start + WINDOW, label));
        }
    }
    ops
}

/// Only the previous publication and the edit are available here. There
/// is no prior cut to resume from (or to keep) across an inline transition.
pub(super) async fn publish(old: &Graph, edit: Edit) -> Result<(Graph, usize), Error> {
    let Edit::Splice {
        path: SCAN,
        remove,
        insert,
        copies,
        ..
    } = edit
    else {
        return Err("expected a sizing splice".into());
    };
    let (_, before) = scan(old)?;
    let length = usize::try_from(before.byte_len())?
        .checked_sub(remove)
        .and_then(|n| n.checked_add(insert.len().checked_mul(copies)?))
        .ok_or("invalid sizing splice length")?;
    let inline = length <= old.profile.file_schema().inline_limit();
    if before.inline_bytes().is_some() || inline {
        return Ok((old.apply(edit).await?, if inline { 0 } else { length }));
    }
    let layout = match rewrite(old, Pass::Incremental(edit))? {
        Output::Written(layout) => layout,
        Output::Unsupported(n) => {
            return Err(format!("unexpected flat edit limit: {n} parts").into());
        }
    };
    let (_, after) = scan(&layout.graph)?;
    let suffix = Suffix::between(&before, &after, edit)?;
    if layout.replaced.end as u64 + suffix.reused != before.byte_len()
        || layout.replaced.start as u64 + layout.cutter_bytes as u64 + suffix.reused
            != after.byte_len()
    {
        return Err("incremental sizing scan disagrees with stored suffix".into());
    }
    Ok((layout.graph, layout.cutter_bytes))
}

/// Delta counts whole file objects as metadata. Separate the embedded
/// content once per new CID, including the sibling on initial import.
pub(super) fn new_inline_bytes(prior: Option<&Graph>, graph: &Graph) -> Result<u64, Error> {
    let mut seen = BTreeSet::new();
    let mut bytes = 0;
    for entry in graph.listing()?.entries() {
        let cid = entry.child.cid();
        if entry.kind == EntryKind::File
            && !prior.is_some_and(|g| g.objects.contains_key(cid))
            && seen.insert(cid.clone())
            && let Some(content) = graph.file(&entry.child)?.inline_bytes()
        {
            bytes += content.len() as u64;
        }
    }
    Ok(bytes)
}

pub(super) fn profiles() -> Result<Vec<Profile>, Error> {
    let mut profiles = Vec::new();
    for base in chunks::policies()? {
        for target in [WINDOW, MIB / 4, MIB / 2, MIB] {
            let policy = Policy::new(base.algorithm, base.min, target, base.max)?;
            profiles.push(Profile::Sizes(policy, FileSchema::V1));
            if base.algorithm == Algorithm::Fixed && target == MIB {
                for schema in [FileSchema::Inline1KiB, FileSchema::Inline16KiB] {
                    profiles.push(Profile::Sizes(policy, schema));
                }
            }
        }
    }
    Ok(profiles)
}

pub(super) fn describe(fields: &mut BTreeMap<String, Json>, policy: Policy, schema: FileSchema) {
    let fixed = policy.algorithm == Algorithm::Fixed;
    let control = fixed && policy.target == MIB && schema == FileSchema::V1;
    fields.extend([
        ("control".into(), Json::Bool(control)),
        ("chunk_profile".into(), Json::string(policy.id())),
        ("file_schema_version".into(), Json::uint(schema.version())),
        ("encoding".into(), history::file_encoding(schema)),
        ("max_file_parts".into(), Json::uint(MAX_FILE_PARTS as u64)),
        (
            "fixed_capacity_bytes".into(),
            Json::opt_uint(fixed.then_some((policy.target * MAX_FILE_PARTS) as u64)),
        ),
        ("publication".into(), Json::string("incremental_splice_v1")),
        ("replay_passed".into(), Json::Bool(true)),
    ]);
}

/// The same per-profile evidence and eligible graphs feed local reports
/// and subsequent paired reads. Unsupported checkpoints retain their slots.
pub(super) async fn check(workload: &Workload) -> Result<Vec<Control>, Error> {
    let mut controls = Vec::new();
    for profile in profiles()? {
        controls.push(evaluate(profile, workload).await?);
    }
    Ok(controls)
}

pub(super) async fn evaluate(profile: Profile, workload: &Workload) -> Result<Control, Error> {
    let (trial, report) = chunks::evaluate(profile, workload)
        .await
        .map_err(|e| format!("sizes seed {} {}: {e}", workload.draw.data, profile.id()))?;
    let graphs = trial.into_iter().flatten().map(|e| e.graph.ok()).collect();
    Ok(Control { report, graphs })
}

/// Index the local and network measurements together, without copying them.
/// An unavailable read is still evidence. An unrepresentable input is not.
pub(super) fn combined_inputs(controls: &[Control]) -> Result<Json, Error> {
    let mut inputs = BTreeMap::new();
    for (index, control) in controls.iter().enumerate() {
        if !control.report.passed {
            continue;
        }
        let graph = control
            .graphs
            .iter()
            .flatten()
            .next()
            .ok_or("no eligible sizing graph")?;
        let supported = control
            .graphs
            .iter()
            .enumerate()
            .filter(|(_, g)| g.is_some())
            .map(|(i, _)| Json::uint(i as u64))
            .collect();
        let entry = object([
            ("layout_index", Json::uint(index as u64)),
            ("checkpoint_indices", Json::Array(supported)),
        ]);
        if inputs.insert(graph.profile.id(), entry).is_some() {
            return Err("duplicate sizing policy".into());
        }
    }
    Ok(Json::Object(inputs))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filesystem::corpus::{Case, flat, ready};

    #[test]
    fn undo_across_the_cutoff_matches_a_fresh_import_and_bad_histories_release_no_graphs() {
        let mut w = Workload::default();
        let base = w
            .add("at", Origin::Import(vec![(SCAN, Source::Fill(1, 16384))]))
            .unwrap();
        let above = w
            .add("above", Origin::Change(base, splice(SCAN, 16384, 0, "x")))
            .unwrap();
        let undo = w
            .add("undo", Origin::Change(above, splice(SCAN, 16384, 1, "")))
            .unwrap();
        w.schedule(Case::Sizes).unwrap();
        let policy = Policy::new(Algorithm::Fixed, WINDOW, MIB, MIB).unwrap();
        let profile = Profile::Sizes(policy, FileSchema::Inline16KiB);
        let (trial, _) = ready(chunks::evaluate(profile, &w)).unwrap();
        let trial = trial.unwrap();
        let file = |i: usize| scan(trial[i].graph.as_ref().ok().unwrap()).unwrap().1;
        assert!(file(base).inline_bytes().is_some());
        assert_eq!(file(above).parts().len(), 1);
        assert!(trial[undo].graph == trial[base].graph);

        let rows = &w.checkpoints[above].image;
        let control = Profile::Sizes(policy, FileSchema::V1)
            .import(rows.entries())
            .unwrap();
        let ordinary = flat::build(rows.entries()).unwrap();
        assert_eq!(ordinary.root, control.root);
        assert_eq!(ordinary.objects, control.objects);

        // The answers still verify, but a required history pair differs.
        w.checkpoints[undo].same_as = Some(above);
        let controls = ready(check(&w)).unwrap();
        assert!(
            combined_inputs(&controls)
                .unwrap()
                .as_object()
                .unwrap()
                .is_empty()
        );
        for control in controls {
            assert!(!control.report.passed);
            assert!(control.graphs.is_empty());
            assert!(
                control
                    .report
                    .summary
                    .contains("comparison-only, ineligible")
            );
            assert_eq!(
                control.report.json.as_object().unwrap()["eligible"],
                Json::Bool(false)
            );
        }
    }
}
