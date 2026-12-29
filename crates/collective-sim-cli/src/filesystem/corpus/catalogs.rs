//! FSX-14: change only the directory representation. Freeze file references,
//! names, edits and proof faults before any of the three directory writers run.

use std::sync::LazyLock;

use collective_fs::draft::catalog::{FANOUT, Layout, MAX_NAMES, PAGE_SIZE};
use collective_fs::draft::directory::MAX_ENTRIES;
use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::flat::Control;
use super::graph::{Objects, Profile};
use super::identity::Nodes;
use super::logical::split;
use super::{
    Answer, Case, Edit, Error, Fault, Json, Node, Op, Origin, Request, Source, Workload, combined,
    directories,
};

const ALBUM: &str = "web/album";
const FRONT: &str = "web/album/a-added";
const TAIL: &str = "web/album/z-added";
const DRAFT_NAME: &str = "web/album/y-draft";

pub(super) fn populate(w: &mut Workload) -> Result<(), Error> {
    use Edit::{Create, Remove, Rename};
    use Origin::{Catalog, Change, Import};

    w.add("empty", Import(vec![]))?;
    w.add(
        "deep",
        Import(vec![(
            "a/b/c/d/e/f/g/h/i/j/k/l/m/n/o/p/leaf.txt",
            Source::Text("leaf\n", 1),
        )]),
    )?;
    let full = w.add("names-256", Catalog(256))?;
    w.add(
        "names-257",
        Change(full, Create("item-000256", Source::Fill(0, 4))),
    )?;

    // 254 maximum-length components sharing four files, plus a subdirectory.
    // Edit only the album; its parents, sibling and child all stay small.
    static NAMES: LazyLock<[String; 254]> =
        LazyLock::new(|| std::array::from_fn(|i| format!("{ALBUM}/{}{i:06}", "s".repeat(249))));
    let mut paths = vec![
        ("web/blog/index.html", Source::Text("hello\n", 1)),
        ("web/album/trip/photo", Source::Fill(7, 4097)),
        ("web/empty", Source::Directory),
    ];
    paths.extend(
        NAMES
            .iter()
            .enumerate()
            .map(|(i, path)| (path.as_str(), Source::Fill((i % 4) as u8, 4))),
    );
    let base = w.add("album-255", Import(paths))?;
    let a = Source::Fill(1, 4);
    let b = Source::Fill(2, 4);
    let at = w.add("album-256", Change(base, Create(FRONT, a)))?;
    let wide = w.add("album-257", Change(at, Create(TAIL, b)))?;
    let back = w.add("collapse", Change(wide, Remove(TAIL)))?;
    w.add("undo-both", Change(back, Remove(FRONT)))?;
    let again = w.add("regrow", Change(back, Create(TAIL, b)))?;
    let other = w.add("collapse-front", Change(again, Remove(FRONT)))?;
    w.add("undo-reverse", Change(other, Remove(TAIL)))?;

    let reverse = w.add("tail-first", Change(base, Create(TAIL, b)))?;
    let staged = w.add("staged", Change(reverse, Create(DRAFT_NAME, a)))?;
    let renamed = w.add("renamed", Change(staged, Rename(DRAFT_NAME, FRONT)))?;
    let undo = w.add("undo-rename", Change(renamed, Rename(FRONT, DRAFT_NAME)))?;
    let reduced = w.add("undo-stage", Change(undo, Remove(DRAFT_NAME)))?;
    w.add("undo-all", Change(reduced, Remove(TAIL)))?;
    Ok(())
}

pub(super) fn schedule(w: &mut Workload, rng: &mut ChaCha20Rng) -> Result<(), Error> {
    let mut citations = Vec::new();
    for (target, c) in w.checkpoints.iter().enumerate() {
        let mut ask = |path: &str, op: Op, fault| -> Result<(), Error> {
            let expected = match c.image.answer(path, &op)? {
                Answer::File(_) => {
                    let (_, node) = c
                        .image
                        .entries()
                        .find(|(p, _)| p == path)
                        .ok_or("missing file")?;
                    let name = split(path).1;
                    let file = Profile::Flat.entry(&mut Objects::new(), name.into(), node)?;
                    Answer::FileReference {
                        name: file.name,
                        cid: file.child.cid().to_text(),
                    }
                }
                answer => answer,
            };
            w.requests.push(Request {
                target,
                path: path.into(),
                op,
                expected,
                fault,
            });
            Ok(())
        };
        let directories = c
            .image
            .entries()
            .filter_map(|(path, node)| (node == Node::Directory).then_some(path));
        for path in std::iter::once(String::new()).chain(directories) {
            // Include all parent listings for the independent browsing session.
            ask(&path, Op::List(None), None)?;
            let focus = match c.id {
                "empty" | "names-256" | "names-257" => path.is_empty(),
                "deep" => path == directories::DEEP,
                "album-256" | "album-257" => true,
                _ => path == ALBUM,
            };
            if !focus {
                continue;
            }
            ask(&path, Op::List(Some(PAGE_SIZE)), None)?;
            let children: Vec<_> = c
                .image
                .entries()
                .filter_map(|(p, _)| (split(&p).0 == path).then_some(p))
                .collect();
            if !children.is_empty() {
                let hit = &children[rng.gen_range_usize(0, children.len())];
                ask(hit, Op::Lookup, None)?;
            }
            let miss = if path.is_empty() {
                "missing".into()
            } else {
                format!("{path}/missing")
            };
            ask(&miss, Op::Lookup, None)?;
        }
        if matches!(c.id, "names-256" | "names-257") {
            ask(combined::GAP, Op::Lookup, None)?;
            let gap = if c.id == "names-257" {
                // These neighbors fall under different intermediate indexes.
                ask("item-000256", Op::Lookup, None)?;
                ask("item-000255a", Op::Lookup, None)?;
                "item-000255a"
            } else {
                combined::GAP
            };
            for fault in [Fault::Missing, Fault::Corrupt, Fault::DropOnce] {
                ask(gap, Op::Lookup, Some(fault))?;
            }
        }
        match c.id {
            "album-256" | "album-257" => {
                let path = if c.id == "album-256" { FRONT } else { TAIL };
                ask(path, Op::Lookup, None)?;
                citations.push(w.requests.last().ok_or("missing album citation")?.clone());
            }
            "collapse" => ask(TAIL, Op::Lookup, None)?,
            "collapse-front" => ask(FRONT, Op::Lookup, None)?,
            "renamed" | "undo-rename" => {
                ask(FRONT, Op::Lookup, None)?;
                ask(DRAFT_NAME, Op::Lookup, None)?;
            }
            _ => {}
        }
    }
    w.requests.extend(citations);
    Ok(())
}

/// A later composition can request the gated adaptive graphs alone. No
/// manifest trial or protected workload is part of this evaluation.
pub(super) async fn evaluate(layout: Layout, w: &Workload) -> Result<Control, Error> {
    if layout == Layout::Prefix {
        return Err("the serial catalog trial only compares flat and ordered pages".into());
    }
    let mut control = combined::replayed(Case::Catalogs, Profile::Catalog(layout), w).await?;
    let Json::Object(fields) = &mut control.report.json else {
        return Err("missing catalog report".into());
    };
    fields.extend([
        (
            "catalog".into(),
            Json::string(directories::layout_name(layout)),
        ),
        ("max_flat_entries".into(), Json::uint(MAX_ENTRIES as u64)),
        ("ordered_leaf_entries".into(), Json::uint(PAGE_SIZE as u64)),
        ("ordered_fanout".into(), Json::uint(FANOUT as u64)),
        ("max_ordered_names".into(), Json::uint(MAX_NAMES as u64)),
    ]);
    Ok(control)
}

pub(super) async fn check(w: &Workload) -> Result<Vec<Control>, Error> {
    if !w.requests.iter().any(|r| {
        matches!(r.op, Op::List(None))
            && matches!(r.expected, Answer::Listing(257, _))
            && r.fault.is_none()
    }) {
        return Err("catalog comparison requires a complete 257-name listing".into());
    }
    let mut controls = Vec::new();
    for layout in [Layout::Flat, Layout::Ordered, Layout::Adaptive] {
        controls.push(evaluate(layout, w).await?);
    }
    if controls.iter().all(|c| c.report.passed) {
        // Only file references are comparable across policies, never roots.
        for (i, c) in w.checkpoints.iter().enumerate() {
            let files = |control: &Control| {
                let graph = control.graphs[i]
                    .as_ref()
                    .ok_or("missing catalog edition")?;
                Ok::<_, Error>(Nodes::read(graph)?.files)
            };
            let shared = files(&controls[1])?;
            let supported = controls[0].graphs[i].is_some();
            if supported != (c.inventory.widest.1 <= MAX_ENTRIES)
                || files(&controls[2])? != shared
                || (supported && files(&controls[0])? != shared)
            {
                return Err(format!("{}: unmatched file references or flat support", c.id).into());
            }
        }
    }
    Ok(controls)
}
