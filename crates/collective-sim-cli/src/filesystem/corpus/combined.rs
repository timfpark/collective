//! The FSX-13b control and FSX-18 factorial share one set of paths, splices,
//! answers and failing requests frozen before any writer.

mod measure;
mod reader;
#[cfg(test)]
mod tests;
mod writer;

use std::collections::BTreeSet;
use std::fmt::Write as _;

use collective_fs::draft::catalog::{Layout, PAGE_SIZE};
use collective_fs::draft::file::FileSchema;
use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::chunks::{Algorithm, Policy};
use super::flat::{self, Control};
use super::graph::{FileRoot, Graph, Profile};
use super::identity::{Gate, Nodes};
use super::manifests::{self, Manifest};
use super::{
    Case, Edit, Error, Fault, Image, Json, MIB, Node, Op, Origin, PATCH, Report, Request, Source,
    WINDOW, Workload, directories, object, splice,
};
pub(super) use reader::{Directory, answer, answer_with_pages};
pub(super) use writer::Edition;

pub(super) const SCAN: &str = "shelf/scan.bin";
const MOVED: &str = "shelf/moved.bin";
const PAGE: &str = "shelf/page.txt";
const EMPTY: &str = "shelf/empty.txt";
pub(super) const REEL: &str = "shelf/reel.bin";
pub(super) const GAP: &str = "item-000031a";
pub(super) const CUTOFF: usize = FileSchema::Inline16KiB.inline_limit();
pub(super) const REFERENCE: Profile = Profile::Combined(Layout::Ordered, Manifest::Indexed);
pub(super) const ADAPTIVE: Profile = Profile::Combined(Layout::Adaptive, Manifest::Adaptive);
pub(super) const ARMS: [Profile; 2] = [Profile::Flat, REFERENCE];
pub(super) const MATRIX: [Profile; 5] = [
    Profile::Flat,
    REFERENCE,
    Profile::Combined(Layout::Adaptive, Manifest::Indexed),
    Profile::Combined(Layout::Ordered, Manifest::Adaptive),
    ADAPTIVE,
];
pub(super) const GEAR: Policy = Policy {
    algorithm: Algorithm::Gear,
    min: WINDOW,
    target: MIB / 4,
    max: MIB,
};

pub(super) fn populate(w: &mut Workload) -> Result<(), Error> {
    use Edit::{Create, Remove, Rename};
    use Origin::Change;

    let catalog = w.add("names-255", Origin::Catalog(255))?;
    let shelf = w.add(
        "names-256",
        Change(catalog, Create("shelf", Source::Directory)),
    )?;
    let empty = w.add("empty", Change(shelf, Create(EMPTY, Source::Text("", 1))))?;
    let page = w.add(
        "page_16383",
        Change(empty, Create(PAGE, Source::Fill(b'p', CUTOFF - 1))),
    )?;
    let base = w.add(
        "original",
        Change(page, Create(SCAN, Source::Binary(8 * MIB + 17))),
    )?;
    let at = w.add("page_16384", Change(base, splice(PAGE, CUTOFF - 1, 0, "p")))?;
    let above = w.add("page_16385", Change(at, splice(PAGE, CUTOFF, 0, "p")))?;
    let back = w.add("restore_16384", Change(above, splice(PAGE, CUTOFF, 1, "")))?;
    w.add(
        "restore_16383",
        Change(back, splice(PAGE, CUTOFF - 1, 1, "")),
    )?;

    let inserted = w.add("insert", Change(base, splice(SCAN, 64, 0, PATCH)))?;
    w.add(
        "undo-insert",
        Change(inserted, splice(SCAN, 64, PATCH.len(), "")),
    )?;
    let renamed = w.add("rename", Change(base, Rename(SCAN, MOVED)))?;
    w.add("undo-rename", Change(renamed, Rename(MOVED, SCAN)))?;
    w.add("insert-rename", Change(inserted, Rename(SCAN, MOVED)))?;
    w.add(
        "rename-insert",
        Change(renamed, splice(MOVED, 64, 0, PATCH)),
    )?;
    let wide = w.add(
        "names-257",
        Change(base, Create("added", Source::Text("new", 1))),
    )?;
    w.add("undo-name", Change(wide, Remove("added")))?;

    // A constant stream reaches the maximum cut in both arms. The last
    // 17 bytes remain a real part, not padding or another inline file.
    let length = 255 * MIB + 17;
    let full = w.add(
        "parts-256",
        Change(base, Create(REEL, Source::Fill(b'Z', length))),
    )?;
    let large = w.add(
        "parts-257",
        Change(
            full,
            Edit::Splice {
                path: REEL,
                offset: length,
                remove: 0,
                insert: "Z",
                copies: MIB,
            },
        ),
    )?;
    w.add("undo-part", Change(large, splice(REEL, length, MIB, "")))?;
    Ok(())
}

pub(super) fn schedule(w: &mut Workload, rng: &mut ChaCha20Rng) -> Result<(), Error> {
    let mut original = None;
    for (target, c) in w.checkpoints.iter().enumerate() {
        let mut ask = |path: &str, op: Op, fault| -> Result<(), Error> {
            w.requests.push(Request {
                target,
                path: path.into(),
                expected: c.image.answer(path, &op)?,
                op,
                fault,
            });
            Ok(())
        };
        ask("", Op::List(None), None)?;
        let Image::Tree(rows) = &c.image else {
            continue;
        };
        ask("shelf", Op::List(None), None)?;
        if matches!(c.id, "names-256" | "names-257" | "undo-name") {
            ask("", Op::List(Some(PAGE_SIZE)), None)?;
            ask("item-000127", Op::Lookup, None)?;
            ask(GAP, Op::Lookup, None)?;
            ask("added", Op::Lookup, None)?;
        }
        if c.id == "empty" {
            ask(EMPTY, Op::Read, None)?;
        }
        if c.id.starts_with("page_") || c.id.starts_with("restore_") {
            let Some(Node::File(page)) = rows.get(PAGE) else {
                return Err("missing combined page".into());
            };
            ask(PAGE, Op::Lookup, None)?;
            ask(PAGE, Op::Range(0..page.len(), c.id), None)?;
        }
        if let Some(Node::File(file)) = rows.get(REEL) {
            ask(REEL, Op::Lookup, None)?;
            let label = if c.id == "parts-257" {
                "large_tail"
            } else {
                "cross_boundary_range"
            };
            ask(
                REEL,
                Op::Range(file.len() - WINDOW..file.len(), label),
                None,
            )?;
        } else if matches!(
            c.id,
            "original"
                | "insert"
                | "undo-insert"
                | "rename"
                | "undo-rename"
                | "insert-rename"
                | "rename-insert"
                | "names-257"
        ) {
            let path = if rows.contains_key(MOVED) {
                MOVED
            } else {
                SCAN
            };
            ask(path, Op::Lookup, None)?;
            if matches!(c.id, "rename" | "undo-rename") {
                ask(if path == SCAN { MOVED } else { SCAN }, Op::Lookup, None)?;
            }
            let Some(Node::File(scan)) = rows.get(path) else {
                return Err(format!("missing scan at {path}").into());
            };
            let end = scan.len();
            let tail = end.checked_sub(WINDOW).ok_or("short combined scan")?;
            let start = rng.gen_range_usize(0, tail + 1);
            let (prefix, random) = if c.id == "names-257" {
                ("wide_prefix", "wide_random")
            } else {
                ("first_64_kib", "random_range")
            };
            ask(path, Op::Range(0..WINDOW, prefix), None)?;
            ask(path, Op::Range(start..start + WINDOW, random), None)?;
            if c.id == "original" {
                original = Some(target);
                ask(path, Op::Range(tail..end, "tail_range"), None)?;
                ask(GAP, Op::Lookup, Some(Fault::Missing))?;
                ask(path, Op::Lookup, Some(Fault::Missing))?;
                ask(
                    path,
                    Op::Range(0..end.min(MIB + 1), "corrupt_data"),
                    Some(Fault::Corrupt),
                )?;
            }
        }
    }
    let target = original.ok_or("missing combined historical citation")?;
    w.requests.push(Request {
        target,
        path: SCAN.into(),
        op: Op::Read,
        expected: w.checkpoints[target].image.answer(SCAN, &Op::Read)?,
        fault: None,
    });
    Ok(())
}

pub(super) async fn evaluate(case: Case, profile: Profile, w: &Workload) -> Result<Control, Error> {
    let mut editions: Vec<Option<Edition>> = Vec::new();
    let mut gate = Gate::default();
    let mut checkpoints = Vec::new();
    let label = match case {
        Case::PersonalWeb { .. } => "personal web",
        Case::Manifests => "file manifest",
        Case::Catalogs => "directory layout",
        _ => "composition",
    };
    let mut summary = format!("{} ({label} check)\n", profile.id());
    for c in &w.checkpoints {
        let id = c.id;
        let limit = match profile {
            Profile::Flat | Profile::Catalog(Layout::Flat) => {
                flat::unsupported(profile, &c.inventory)
            }
            #[cfg(feature = "compression-trial")]
            Profile::Compression(_) => flat::unsupported(profile, &c.inventory),
            Profile::Combined(_, Manifest::Flat) => manifests::flat_limit(&c.image)?,
            _ => None,
        };
        if let Some(limit) = limit {
            checkpoints.push(limit.report(id, &mut summary)?);
            editions.push(None);
            continue;
        }
        let prior = match c.origin {
            Origin::Change(i, edit) => editions[i].as_ref().map(|old| (old, edit)),
            _ => None,
        };
        let edition = match prior {
            Some((old, edit)) => old.edit(edit, w.draw.data).await?,
            None => Edition::import(profile, &c.image, true)?,
        };
        let (fresh, fresh_work) = if profile == Profile::Flat {
            (flat::build(c.image.entries())?, None)
        } else if let Profile::Catalog(layout) = profile {
            // Use the original directory trial's file encoder and clean
            // import, independent of the recursive edit writer above.
            let clean = directories::history::build(layout, c.image.entries(), false)?;
            (
                Graph {
                    profile,
                    root: clean.root,
                    objects: clean.objects,
                },
                None,
            )
        } else {
            let fresh = Edition::import(profile, &c.image, false)?;
            let work = (case == Case::Manifests).then(|| fresh.manifest_work());
            (fresh.graph, work)
        };
        let mut compare = |name: &str, other: &Graph| {
            gate.check_with_seed(case, w.draw.data, (name, other), (id, &edition.graph))
        };
        compare(&format!("fresh:{id}"), &fresh)?;
        if let Some(i) = c.same_as {
            let other = editions[i]
                .as_ref()
                .ok_or("missing equivalent combined history")?;
            compare(w.checkpoints[i].id, &other.graph)?;
        }
        checkpoints.push(edition.measure(c, prior.map(|(old, _)| old), fresh_work)?);
        editions.push(Some(edition));
    }
    let mut checked = vec![0; editions.len()];
    for request in &w.requests {
        if let Some(edition) = &editions[request.target] {
            if edition.graph.answer(&request.path, &request.op).await? != request.expected {
                return Err(
                    format!("incorrect combined {:?} at '{}'", request.op, request.path).into(),
                );
            }
            checked[request.target] += 1_u64;
        }
    }
    if editions
        .iter()
        .zip(&checked)
        .any(|(e, n)| e.is_some() && *n == 0)
    {
        return Err("unverified combined checkpoint".into());
    }
    for reason in &gate.failures {
        writeln!(summary, "{reason}; comparison-only, ineligible")?;
    }
    let passed = gate.independent();
    let requests = checked.iter().sum();
    writeln!(
        summary,
        "  {requests} retained requests verified; {} history comparisons, {} differences",
        gate.comparisons.len(),
        gate.failures.len()
    )?;
    let json = object([
        ("policy", Json::string(profile.id())),
        (
            "inline_limit_bytes",
            Json::uint(profile.file_schema().inline_limit() as u64),
        ),
        ("part_target_bytes", Json::uint(profile.target() as u64)),
        ("history_independent", Json::Bool(passed)),
        ("eligible", Json::Bool(passed)),
        ("comparisons", Json::Array(gate.comparisons)),
        ("requests_checked", Json::uint(requests)),
        ("checkpoints", Json::Array(checkpoints)),
    ]);
    Ok(Control {
        report: Report {
            summary,
            passed,
            json,
        },
        graphs: if passed {
            editions.into_iter().map(|e| e.map(|e| e.graph)).collect()
        } else {
            Vec::new()
        },
    })
}

/// Release only identity-gated graphs, with one charge per distinct object
/// held across all supported citations. The replay is not a second sample.
pub(super) async fn replayed(case: Case, profile: Profile, w: &Workload) -> Result<Control, Error> {
    let mut first = evaluate(case, profile, w).await?;
    let replay = evaluate(case, profile, w).await?;
    if first.graphs != replay.graphs || first.report.json != replay.report.json {
        return Err(format!("{}: writer replay mismatch", profile.id()).into());
    }
    let Json::Object(fields) = &mut first.report.json else {
        return Err("missing archive report".into());
    };
    let mut retained = BTreeSet::new();
    let bytes = first
        .graphs
        .iter()
        .flatten()
        .flat_map(|g| &g.objects)
        .filter_map(|(cid, raw)| retained.insert(cid).then_some(raw.len() as u64))
        .sum();
    fields.extend([
        ("replay_passed".into(), Json::Bool(true)),
        (
            "retained_history_bytes".into(),
            Json::opt_uint(first.report.passed.then_some(bytes)),
        ),
    ]);
    Ok(first)
}

pub(super) async fn check(workload: &Workload) -> Result<Vec<Control>, Error> {
    let mut controls = Vec::new();
    for profile in ARMS {
        controls.push(
            evaluate(Case::Combined, profile, workload)
                .await
                .map_err(|e| {
                    format!("combined seed {} {}: {e}", workload.draw.data, profile.id())
                })?,
        );
    }
    Ok(controls)
}

/// FSX-18 shares the ordered Gear occurrences, not roots, between layouts.
/// A retrieval schedule never gets a writer or a copy of the logical image.
pub(super) async fn matrix(case: Case, w: &Workload) -> Result<Vec<Control>, Error> {
    let profiles: &[Profile] = match case {
        Case::Combined => &MATRIX,
        Case::Batch => &[REFERENCE, ADAPTIVE],
        Case::PersonalWeb { .. } => &[Profile::Flat, ADAPTIVE],
        _ => return Err("not a combined archive trial".into()),
    };
    let mut controls = Vec::new();
    for &profile in profiles {
        controls.push(replayed(case, profile, w).await?);
    }
    for (i, checkpoint) in w.checkpoints.iter().enumerate() {
        let mut shared = None;
        for (profile, control) in profiles.iter().zip(&controls) {
            if *profile == Profile::Flat || !control.report.passed {
                continue;
            }
            let graph = control.graphs[i].as_ref().ok_or("missing Gear edition")?;
            let nodes = Nodes::read(graph)?;
            if case == Case::Batch && checkpoint.id == "anchored" {
                let parts = &nodes.parts[super::SCAN];
                if parts.len() != 257
                    || parts[0].length != WINDOW as u64
                    || parts[..256].iter().any(|p| *p != parts[0])
                    || parts[256].length != PATCH.len() as u64
                    || nodes.indexes[super::SCAN].is_empty()
                {
                    return Err("missing 257-occurrence file-index fault witness".into());
                }
            }
            if shared.as_ref().is_some_and(|parts| parts != &nodes.parts) {
                return Err(format!("{}: unmatched Gear leaves", checkpoint.id).into());
            }
            shared = Some(nodes.parts);
        }
    }
    Ok(controls)
}
