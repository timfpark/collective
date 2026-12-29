//! FSX-15: hold the ordered catalog, Gear cuts and serial reads fixed.
//! Compare ordered leaf occurrences across arms, but compare snapshot
//! identity only within one versioned policy.

use std::collections::BTreeSet;

use collective_fs::draft::file::{MAX_FILE_BYTES, MAX_FILE_PARTS};
use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::combined::{self, CUTOFF, GEAR, SCAN};
use super::flat::{Control, Limit};
use super::graph::Profile;
use super::identity::Nodes;
use super::{
    Case, Edit, Error, Fault, Image, Json, MIB, Node, Op, Origin, PATCH, Request, Source, WINDOW,
    Workload, splice,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Manifest {
    Flat,
    Indexed,
    Adaptive,
}

impl Manifest {
    fn name(self) -> &'static str {
        match self {
            Self::Flat => "flat",
            Self::Indexed => "indexed",
            Self::Adaptive => "adaptive",
        }
    }

    pub(super) fn id(self) -> String {
        let layout = match self {
            Self::Flat => "flat256",
            Self::Indexed => "index-v1-anchored8-16",
            Self::Adaptive => "flat256-index-v1-anchored8-16",
        };
        format!(
            "public-ordered32x8-file-v3-inline16384-{layout}-fastcdc-gear-65536-262144-1048576-v1"
        )
    }

    /// Only for non-inline files. The chosen encoder still checks every
    /// field, link and object bound. A codec error never selects a different
    /// representation.
    pub(super) fn indexed(self, length: u64, occurrences: usize) -> bool {
        match self {
            Self::Flat => false,
            Self::Indexed => true,
            Self::Adaptive => occurrences > MAX_FILE_PARTS || length > MAX_FILE_BYTES,
        }
    }
}

pub(super) fn flat_limit(image: &Image) -> Result<Option<Limit>, Error> {
    for (path, node) in image.entries() {
        if let Node::File(file) = node
            && file.len() > CUTOFF
        {
            let cuts = GEAR.scan(file.batches());
            if cuts.bytes_scanned != file.len() || cuts.lengths.iter().sum::<usize>() != file.len()
            {
                return Err(format!("incomplete Gear preflight for {path}").into());
            }
            // At most 1 MiB per leaf, so exceeding 256 MiB also exceeds
            // the occurrence limit. Report the actual count in both cases.
            if cuts.lengths.len() > MAX_FILE_PARTS {
                return Ok(Some(Limit::parts(&path, cuts.lengths.len())));
            }
        }
    }
    Ok(None)
}

// This four-byte period hits the Gear mask at the first eligible byte.
// It lets the count overflow far below the byte limit with just one full
// leaf CID. The separate Z stream forces cuts at the maximum.
pub(super) const PERIOD: &str = "aHs1";
const SIBLING: &str = "shelf/sibling.txt";

pub(super) fn populate(w: &mut Workload) -> Result<(), Error> {
    use Origin::{Change, Import};

    let import = |source| {
        Import(vec![
            (SCAN, source),
            (SIBLING, Source::Text("unchanged\n", 1)),
        ])
    };
    let append = |parent, offset, insert, copies| {
        Change(
            parent,
            Edit::Splice {
                path: SCAN,
                offset,
                remove: 0,
                insert,
                copies,
            },
        )
    };
    let trim = |parent, offset, remove| Change(parent, splice(SCAN, offset, remove, ""));

    let original = w.add("original", import(Source::Binary(8 * MIB + 17)))?;
    w.add("overwrite", Change(original, splice(SCAN, 64, 64, PATCH)))?;
    let inserted = w.add("insert", Change(original, splice(SCAN, 64, 0, PATCH)))?;
    w.add("overwrite-via-insert", trim(inserted, 128, 64))?;
    w.add("undo-insert", trim(inserted, 64, 64))?;

    let empty = w.add("empty", import(Source::Fill(b'p', 0)))?;
    let below = w.add("page_16383", append(empty, 0, "p", CUTOFF - 1))?;
    let at = w.add("page_16384", append(below, CUTOFF - 1, "p", 1))?;
    let above = w.add("page_16385", append(at, CUTOFF, "p", 1))?;
    let back = w.add("restore_16384", trim(above, CUTOFF, 1))?;
    w.add("restore_16383", trim(back, CUTOFF - 1, 1))?;

    let copies = WINDOW / PERIOD.len();
    let start = w.add("parts-255", import(Source::Text(PERIOD, 255 * copies)))?;
    let full = w.add("parts-256", append(start, 255 * WINDOW, PERIOD, copies))?;
    let wide = w.add("parts-257", append(full, 256 * WINDOW, "x", 1))?;
    let longer = w.add("indexed-append", append(wide, 256 * WINDOW + 1, "y", 16))?;
    let shrunk = w.add("truncate", trim(longer, 256 * WINDOW, 17))?;
    let again = w.add("regrow", append(shrunk, 256 * WINDOW, "x", 1))?;
    w.add("undo-parts", trim(again, 255 * WINDOW, WINDOW + 1))?;

    let max = w.add("max-flat", import(Source::Fill(b'Z', 256 * MIB)))?;
    w.add("large", append(max, 256 * MIB, "Z", 17))?;
    Ok(())
}

pub(super) fn schedule(w: &mut Workload, rng: &mut ChaCha20Rng) -> Result<(), Error> {
    let mut original = None;
    for (target, c) in w.checkpoints.iter().enumerate() {
        let Image::Tree(rows) = &c.image else {
            return Err("expected a manifest tree".into());
        };
        let Some(Node::File(file)) = rows.get(SCAN) else {
            return Err("missing manifest scan".into());
        };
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
        ask("shelf", Op::List(None), None)?;
        ask(SCAN, Op::Lookup, None)?;
        let length = file.len();
        if length < WINDOW {
            let op = if length == 0 {
                Op::Read
            } else {
                Op::Range(0..length, c.id)
            };
            ask(SCAN, op, None)?;
            continue;
        }

        let [first, random, boundary, last] = match c.id {
            "large" => [
                "large_prefix",
                "large_random",
                "large_boundary",
                "large_tail",
            ],
            "parts-257" | "indexed-append" | "regrow" => {
                ["wide_prefix", "wide_random", "wide_boundary", "wide_tail"]
            }
            _ => [
                "first_64_kib",
                "random_range",
                "cross_boundary_range",
                "tail_range",
            ],
        };
        let tail = length - WINDOW;
        let start = rng.gen_range_usize(0, tail + 1);
        // Freeze a real crossing from the shared input before any writer
        // runs. A nominal target offset need not be a Gear boundary.
        let cuts = GEAR.scan(file.batches().take(MIB / WINDOW));
        let cut = *cuts.lengths.first().ok_or("missing first cut")?;
        let span = cut - WINDOW / 2..cut + WINDOW / 2;
        ask(SCAN, Op::Range(0..WINDOW, first), None)?;
        ask(SCAN, Op::Range(start..start + WINDOW, random), None)?;
        ask(SCAN, Op::Range(span.clone(), boundary), None)?;
        ask(SCAN, Op::Range(tail..length, last), None)?;
        match c.id {
            "original" => {
                original = Some(target);
                ask(SCAN, Op::Lookup, Some(Fault::Missing))?;
                for (label, fault) in [
                    ("missing_data", Fault::Missing),
                    ("corrupt_data", Fault::Corrupt),
                    ("retry_data", Fault::DropOnce),
                ] {
                    ask(SCAN, Op::Range(span.clone(), label), Some(fault))?;
                }
            }
            "parts-255" | "parts-256" => ask(SCAN, Op::Read, None)?,
            "parts-257" => {
                ask(SCAN, Op::Range(0..length, "wide_sequential_read"), None)?;
                ask(
                    SCAN,
                    Op::Range(tail..length, "wide_corrupt_data"),
                    Some(Fault::Corrupt),
                )?;
            }
            _ => {}
        }
    }
    let target = original.ok_or("missing original manifest citation")?;
    w.requests.push(Request {
        target,
        path: SCAN.into(),
        op: Op::Read,
        expected: w.checkpoints[target].image.answer(SCAN, &Op::Read)?,
        fault: None,
    });
    Ok(())
}

/// Reopen each independently edited graph. The comparison input is the
/// entire ordered (length, reference) sequence, not a set or a digest.
fn check_leaves(w: &Workload, controls: &[Control]) -> Result<(), Error> {
    let [flat, indexed, adaptive] = controls else {
        return Err("missing manifest arm".into());
    };
    for (i, c) in w.checkpoints.iter().enumerate() {
        let read = |control: &Control| {
            Nodes::read(
                control.graphs[i]
                    .as_ref()
                    .ok_or("missing manifest edition")?,
            )
        };
        let shared = read(indexed)?;
        let parts = shared.parts.get(SCAN).ok_or("missing shared file")?;
        let count = parts.len();
        let length: u64 = parts.iter().map(|p| p.length).sum();
        let expected = match c.id {
            "parts-255" | "undo-parts" => Some(255),
            "parts-256" | "truncate" | "max-flat" => Some(256),
            "parts-257" | "indexed-append" | "regrow" | "large" => Some(257),
            _ => None,
        };
        if expected.is_some_and(|n| count != n)
            || (c.id == "large" && length <= MAX_FILE_BYTES)
            || (c.id == "parts-257" && length >= MAX_FILE_BYTES)
        {
            return Err(format!(
                "{}: invalid capacity witness: {count} parts, {length} bytes",
                c.id
            )
            .into());
        }
        if flat.graphs[i].is_some() != shared.parts.values().all(|p| p.len() <= MAX_FILE_PARTS)
            || read(adaptive)?.parts != shared.parts
            || (flat.graphs[i].is_some() && read(flat)?.parts != shared.parts)
        {
            return Err(format!("{}: unmatched manifest leaves or flat support", c.id).into());
        }
    }
    Ok(())
}

/// Reusable gated input for a later composition. A failed identity check
/// supplies diagnostics but no graphs. Replays never add another sample.
pub(super) async fn evaluate(policy: Manifest, w: &Workload) -> Result<Control, Error> {
    let run = || combined::evaluate(Case::Manifests, Profile::Ordered(policy), w);
    let mut first = run().await?;
    let replay = run().await?;
    if first.graphs != replay.graphs || first.report.json != replay.report.json {
        return Err(format!("{}: manifest writer replay mismatch", policy.id()).into());
    }
    let Json::Object(fields) = &mut first.report.json else {
        return Err("missing manifest report".into());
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
        ("manifest".into(), Json::string(policy.name())),
        ("replay_passed".into(), Json::Bool(true)),
        ("min_part_bytes".into(), Json::uint(GEAR.min as u64)),
        ("max_part_bytes".into(), Json::uint(GEAR.max as u64)),
        ("max_flat_parts".into(), Json::uint(MAX_FILE_PARTS as u64)),
        ("max_flat_bytes".into(), Json::uint(MAX_FILE_BYTES)),
        (
            "retained_history_bytes".into(),
            Json::opt_uint(first.report.passed.then_some(bytes)),
        ),
    ]);
    Ok(first)
}

pub(super) async fn check(w: &Workload) -> Result<Vec<Control>, Error> {
    let mut controls = Vec::new();
    for policy in [Manifest::Flat, Manifest::Indexed, Manifest::Adaptive] {
        controls.push(evaluate(policy, w).await?);
    }
    if controls.iter().all(|c| c.report.passed) {
        check_leaves(w, &controls)?;
    }
    Ok(controls)
}
