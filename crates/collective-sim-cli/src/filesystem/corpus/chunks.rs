//! FSX-05 recuts from zero. FSX-07 reuses the same buffered preflight,
//! independent import and identity checks for incremental publications.

mod cutter;
mod measure;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;

use collective_fs::draft::file::{File, FileSchema, MAX_DATA_BYTES, MAX_FILE_PARTS};

use super::fill::measure::scan;
use super::flat::Limit;
use super::graph::{self, Graph, Objects, Profile};
use super::identity::Gate;
use super::{
    Case, DATA_SEED, Error, Image, Json, MIB, Node, Op, Origin, PATCH, Report, SCAN, Source,
    Workload, history, object, sizes, splice,
};
pub(super) use cutter::{Algorithm, Policy, Scan};
pub(super) use measure::Suffix;

pub(super) fn populate(w: &mut Workload) -> Result<(), Error> {
    use Origin::{Change, Import};

    let base = w.add(
        "original",
        Import(vec![
            (SCAN, Source::Binary(8 * MIB)),
            ("index", Source::Directory),
            ("empty.txt", Source::Text("", 1)),
            ("inline.txt", Source::Fill(b'i', 4096)),
        ]),
    )?;
    let edit = |parent, at, remove, text| Change(parent, splice(SCAN, at, remove, text));
    w.add("overwrite", edit(base, 64, 64, PATCH))?;
    w.add("prepend", edit(base, 0, 0, PATCH))?;
    for (at, [first, twice, undo]) in [
        (64, ["insert", "repeat", "undo"]),
        (4 * MIB, ["middle", "middle-repeat", "middle-undo"]),
        (8 * MIB - 64, ["end", "end-repeat", "end-undo"]),
    ] {
        let inserted = w.add(first, edit(base, at, 0, PATCH))?;
        let repeated = w.add(twice, edit(inserted, at + 64, 0, PATCH))?;
        w.add(undo, edit(repeated, at, 128, ""))?;
        if at == 64 {
            w.add("overwrite-via-insert", edit(inserted, at + 64, 64, ""))?;
        }
    }
    w.add("append", edit(base, 8 * MIB, 0, PATCH))?;
    let constant = w.add(
        "constant",
        Import(vec![(SCAN, Source::Fill(0x5a, 2 * MIB + 17))]),
    )?;
    w.add("constant-insert", edit(constant, 64, 0, PATCH))?;
    w.add(
        "zeroes",
        Import(vec![(SCAN, Source::Fill(0, 16 * MIB + 1))]),
    )?;
    Ok(())
}

/// One-shot writer, used for both clean imports and the file produced by
/// `Graph::apply`. The regular graph writer still handles inline files.
pub(super) fn encode(
    policy: Policy,
    schema: FileSchema,
    store: &mut Objects,
    bytes: &[u8],
) -> Result<File, Error> {
    let cuts = policy.scan([bytes]);
    if cuts.lengths.len() > MAX_FILE_PARTS {
        return Err(format!("flat file needs {} parts", cuts.lengths.len()).into());
    }
    let mut rest = bytes;
    let mut parts = Vec::with_capacity(cuts.lengths.len());
    for len in cuts.lengths {
        let (chunk, tail) = rest.split_at_checked(len).ok_or("cut past EOF")?;
        parts.push(graph::part(store, chunk)?);
        rest = tail;
    }
    if !rest.is_empty() {
        return Err("cuts do not cover file".into());
    }
    Ok(schema.multipart(parts)?)
}

#[derive(PartialEq, Eq)]
pub(super) struct Edition {
    pub cuts: Scan,
    pub graph: Result<Graph, Limit>,
    publication_scan: Option<usize>,
}

fn get(trial: &[Edition], index: usize) -> Result<&Graph, Error> {
    trial
        .get(index)
        .and_then(|e| e.graph.as_ref().ok())
        .ok_or_else(|| format!("missing or unsupported chunk history {index}").into())
}

async fn run(profile: Profile, workload: &Workload) -> Result<Vec<Edition>, Error> {
    let policy = profile.chunk_policy().ok_or("expected a chunk policy")?;
    let mut trial = Vec::new();
    for c in &workload.checkpoints {
        let Image::Tree(rows) = &c.image else {
            return Err("expected a scan, not a catalog".into());
        };
        let Some(Node::File(content)) = rows.get(SCAN) else {
            return Err(format!("{}: missing scan", c.id).into());
        };
        // Independently measure the streamed cuts and preflight capacity.
        // Never supply the oracle bytes or its cut list to the editor.
        let cuts = if content.len() <= profile.file_schema().inline_limit() {
            Scan::default()
        } else {
            let cuts = policy.scan(content.batches());
            if cuts.bytes_scanned != content.len()
                || cuts.lengths.iter().sum::<usize>() != content.len()
            {
                return Err(format!("{}: incomplete scan", c.id).into());
            }
            cuts
        };
        let mut publication_scan = None;
        let graph = if cuts.lengths.len() > MAX_FILE_PARTS {
            Err(Limit::parts(SCAN, cuts.lengths.len()))
        } else {
            Ok(match &c.origin {
                Origin::Import(rows) => profile.import(
                    rows.iter()
                        .map(|(p, s)| (p.to_string(), s.node_with_seed(workload.draw.data))),
                )?,
                Origin::Change(parent, edit) if matches!(profile, Profile::Sizes(..)) => {
                    let (graph, scanned) = sizes::publish(get(&trial, *parent)?, *edit).await?;
                    publication_scan = Some(scanned);
                    graph
                }
                Origin::Change(parent, edit) => get(&trial, *parent)?.apply(*edit).await?,
                Origin::Catalog(_) => return Err("unexpected chunk catalog".into()),
            })
        };
        trial.push(Edition {
            cuts,
            graph,
            publication_scan,
        });
    }
    Ok(trial)
}

async fn judge(profile: Profile, workload: &Workload, trial: &[Edition]) -> Result<Report, Error> {
    let (case, policy) = match profile {
        Profile::Chunks(policy) => (Case::Chunks, policy),
        Profile::Sizes(policy, _) => (Case::Sizes, policy),
        _ => return Err("expected a chunk policy".into()),
    };
    let mut summary = format!("{}\n", profile.id());
    let mut rows = Vec::new();
    let mut gate = Gate::default();
    for (i, c) in workload.checkpoints.iter().enumerate() {
        let id = c.id;
        let edition = trial.get(i).ok_or("missing chunk checkpoint")?;
        let graph = match &edition.graph {
            Ok(graph) => graph,
            Err(limit) => {
                let required = edition.cuts.lengths.len();
                if required <= MAX_FILE_PARTS || *limit != Limit::parts(SCAN, required) {
                    return Err(format!("{id}: incorrect flat capacity failure").into());
                }
                rows.push(limit.report(id, &mut summary)?);
                continue;
            }
        };
        let fresh = profile.import(c.image.entries())?;
        let (_, file) = scan(&fresh)?;
        let one_shot = file.parts().iter().map(|p| p.length);
        if !one_shot.eq(edition.cuts.lengths.iter().map(|&n| n as u64)) {
            return Err(format!("{id}: buffered cuts differ from one-shot import").into());
        }
        let mut checked = 0;
        let mut listed = false;
        let mut read = false;
        let mut whole_file = false;
        for request in workload.requests.iter().filter(|r| r.target == i) {
            for snapshot in [&fresh, graph] {
                if snapshot.answer(&request.path, &request.op).await? != request.expected {
                    return Err(
                        format!("{id}: incorrect {:?} at '{}'", request.op, request.path).into(),
                    );
                }
            }
            checked += 1;
            listed |= request.path.is_empty() && matches!(request.op, Op::List(None));
            read |= request.path == SCAN && matches!(request.op, Op::Read | Op::Range(..));
            whole_file |= request.path == SCAN && matches!(request.op, Op::Read);
        }
        if case == Case::Sizes && !(listed && read) {
            return Err(format!("{id}: missing sizing listing or read").into());
        }
        if !whole_file && case == Case::Sizes {
            // Validate the entire retained publication without adding a
            // sequential transfer to every timed seek or capacity probe.
            if graph.answer(SCAN, &Op::Read).await? != c.image.answer(SCAN, &Op::Read)? {
                return Err(format!("{id}: incorrect complete scan").into());
            }
        } else if !whole_file {
            return Err(format!("{id}: missing whole-file verification").into());
        }
        let mut references = vec![(format!("fresh:{id}"), &fresh)];
        if let Some(prior) = c.same_as {
            references.push((workload.checkpoints[prior].id.into(), get(trial, prior)?));
        }
        for (name, other) in references {
            gate.check_with_seed(case, workload.draw.data, (&name, other), (id, graph))?;
        }
        let parent = match c.origin {
            Origin::Change(parent, edit) => Some((get(trial, parent)?, edit)),
            _ => None,
        };
        rows.push(measure::row(
            id,
            graph,
            edition,
            parent,
            checked,
            &mut summary,
        )?);
    }
    for reason in &gate.failures {
        writeln!(summary, "{reason}")?;
    }
    let independent = gate.independent();
    let disposition = if independent {
        "eligible"
    } else {
        "comparison-only, ineligible"
    };
    writeln!(summary, "  Supported inputs: {disposition}")?;
    let mut json = object([
        ("profile", Json::string(profile.id())),
        ("algorithm", Json::string(policy.algorithm.name())),
        ("min_bytes", Json::uint(policy.min as u64)),
        ("target_bytes", Json::uint(policy.target as u64)),
        ("max_bytes", Json::uint(policy.max as u64)),
        ("history_independent", Json::Bool(independent)),
        ("eligible", Json::Bool(independent)),
        ("comparisons", Json::Array(gate.comparisons)),
        ("checkpoints", Json::Array(rows)),
    ]);
    if let Profile::Sizes(_, schema) = profile
        && let Json::Object(fields) = &mut json
    {
        sizes::describe(fields, policy, schema);
    }
    Ok(Report {
        passed: independent,
        summary,
        json,
    })
}

/// Evaluate imports and splices of `scan.bin`, the only multipart file.
/// A failed identity gate returns diagnostics, never candidate graphs for
/// later size or transfer trials.
pub(super) async fn evaluate(
    profile: Profile,
    workload: &Workload,
) -> Result<(Option<Vec<Edition>>, Report), Error> {
    let trial = run(profile, workload).await?;
    if trial != run(profile, workload).await? {
        return Err("chunk replay mismatch".into());
    }
    let report = judge(profile, workload, &trial).await?;
    Ok((report.passed.then_some(trial), report))
}

pub(super) fn policies() -> Result<[Policy; 3], Error> {
    let bounded = |algorithm| Policy::new(algorithm, 64 * 1024, 256 * 1024, MAX_DATA_BYTES);
    Ok([
        bounded(Algorithm::Fixed)?,
        bounded(Algorithm::Gear)?,
        bounded(Algorithm::Rabin)?,
    ])
}

pub(super) async fn check(workload: &Workload) -> Result<Report, Error> {
    let mut profiles = Vec::new();
    let mut summary = String::new();
    let mut passed = true;
    for policy in policies()? {
        let (_, report) = evaluate(Profile::Chunks(policy), workload)
            .await
            .map_err(|e| format!("chunks seed {DATA_SEED} {}: {e}", policy.id()))?;
        summary.push_str(&report.summary);
        profiles.push(report.json);
        passed &= report.passed;
    }
    Ok(Report {
        summary,
        passed,
        json: object([
            ("encoding", history::encoding()),
            ("max_file_parts", Json::uint(MAX_FILE_PARTS as u64)),
            ("replay_passed", Json::Bool(true)),
            ("safety_passed", Json::Bool(true)),
            ("expectations_met", Json::Bool(passed)),
            ("profiles", Json::Array(profiles)),
        ]),
    })
}
