//! FSX-02: different ways to arrive at each logical checkpoint. Replaying
//! those same histories tests repeatability, not history independence.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::ops::Range;

use collective_fs::draft::FS_NAMESPACE_UUID;
use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::file::{File, FileSchema, MAX_DATA_BYTES};

use super::graph::{Graph, Profile};
use super::identity::{Difference, compare};
use super::{
    Case, Checkpoint, DATA_SEED, Edit, Error, Json, Origin, Report, SCAN, Source, WINDOW, Workload,
    object,
};
use Route::{Batched, Edited, Fresh, Imported, Permuted};

const KIB: usize = 1024;
const OFFSET: usize = 668 * KIB;
const GROWTH: usize = 100 * KIB;

pub(super) fn ranges(length: usize) -> [Range<usize>; 4] {
    let across = |offset| offset - WINDOW / 2..offset + WINDOW / 2;
    [
        across(OFFSET),
        across(768 * KIB),
        across(868 * KIB),
        length - WINDOW..length,
    ]
}

pub(super) fn populate(w: &mut Workload) -> Result<(), Error> {
    use Edit::{Create, Remove, Rename};
    use Origin::{Change, Import};
    use Source::{Binary, Directory, Text};

    let a = ("a.bin", Binary(4097));
    let b = Text("second", 1);
    let c = ("c.txt", Text("third", 1));
    let z = ("z", Directory);
    let shelf = w.add("shelf", Import(vec![z, a, c]))?;
    let split = w.add("split", Change(shelf, Create("b.txt", b)))?;
    w.add("merged", Change(split, Remove("b.txt")))?;
    let staged = w.add("staged", Import(vec![c, ("draft", b), z, a]))?;
    w.add("renamed", Change(staged, Rename("draft", "b.txt")))?;

    scans(w, "original")
}

pub(super) fn scans(w: &mut Workload, original_id: &'static str) -> Result<(), Error> {
    use Origin::{Change, Import};

    let scan = |kib| Import(vec![(SCAN, Source::Fill(0x5a, kib * KIB))]);
    let splice = |remove, insert, copies| Edit::Splice {
        path: SCAN,
        offset: OFFSET,
        remove,
        insert,
        copies,
    };
    let original = w.add(original_id, scan(1280))?;
    let grown = w.add("grown", Change(original, splice(0, "X", GROWTH)))?;
    w.add("undone", Change(grown, splice(GROWTH, "", 1)))?;
    let longer = w.add("longer", scan(1380))?;
    w.add("overwritten", Change(longer, splice(GROWTH, "X", GROWTH)))?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Route {
    Fresh,
    Imported,
    Edited,
    Permuted,
    Batched,
}

type History = (Route, &'static str);
type Pair = (History, History);

fn candidate(c: &Checkpoint) -> History {
    let route = match c.origin {
        Origin::Change(..) => Edited,
        _ => Imported,
    };
    (route, c.id)
}

fn label((route, id): History) -> String {
    let route = match route {
        Fresh => "fresh",
        Imported => "import",
        Edited => "edit",
        Permuted => "permuted",
        Batched => "batched",
    };
    format!("{route}:{id}")
}

/// Establish obligations from the logical oracle, never from the set of
/// successful writer outputs. Every edit also needs its own clean rebuild.
fn required(workload: &Workload) -> Result<Vec<Pair>, Error> {
    let mut pairs = Vec::new();
    for c in &workload.checkpoints {
        let fresh = (Fresh, c.id);
        pairs.push((fresh, candidate(c)));
        if c.inventory.entries > 1 {
            pairs.push((fresh, (Permuted, c.id)));
            pairs.push((fresh, (Batched, c.id)));
        }
        if let Some(prior) = c.same_as {
            pairs.push((candidate(&workload.checkpoints[prior]), candidate(c)));
        }
    }
    for witness in [
        ((Fresh, "shelf"), (Permuted, "shelf")),
        ((Fresh, "shelf"), (Batched, "shelf")),
        ((Imported, "shelf"), (Edited, "merged")),
        ((Edited, "split"), (Edited, "renamed")),
        ((Imported, "original"), (Edited, "undone")),
        ((Edited, "grown"), (Edited, "overwritten")),
    ] {
        if !pairs.contains(&witness) {
            return Err(format!("missing required history comparison {witness:?}").into());
        }
    }
    Ok(pairs)
}

#[derive(PartialEq, Eq)]
struct Trial {
    profile: Profile,
    editions: BTreeMap<History, Graph>,
    requests_checked: u64,
}

impl Trial {
    fn get(&self, key: History) -> Result<&Graph, Error> {
        self.editions
            .get(&key)
            .filter(|g| g.profile == self.profile)
            .ok_or_else(|| {
                format!(
                    "missing required history {} for {}; comparison-only, ineligible",
                    label(key),
                    self.profile.id()
                )
                .into()
            })
    }

    fn scan(&self, key: History) -> Result<File, Error> {
        let graph = self.get(key)?;
        let directory = graph.listing()?;
        let entry = directory.lookup(SCAN)?.ok_or("missing scan")?;
        graph.file(&entry.child)
    }

    fn page_widths(&self, key: History) -> Result<Vec<usize>, Error> {
        let graph = self.get(key)?;
        graph
            .directory(&graph.root)?
            .entries()
            .iter()
            .map(|page| Ok(graph.directory(&page.child)?.entries().len()))
            .collect()
    }

    /// A different bug in a negative control must not satisfy the experiment.
    fn witnessed(&self) -> Result<bool, Error> {
        Ok(match self.profile {
            Profile::GrowPart => {
                let before = self.scan((Imported, "original"))?;
                let fresh = self.scan((Fresh, "grown"))?;
                let edited = self.scan((Edited, "grown"))?;
                let lengths =
                    |file: &File| file.parts().iter().map(|p| p.length).collect::<Vec<_>>();
                lengths(&before) == [768 * 1024, 512 * 1024]
                    && lengths(&fresh) == [768 * 1024, 612 * 1024]
                    && lengths(&edited) == [868 * 1024, 512 * 1024]
                    && before.parts()[1] == edited.parts()[1]
            }
            Profile::SplitPage => {
                self.page_widths((Imported, "shelf"))? == [3]
                    && self.page_widths((Fresh, "split"))? == [3, 1]
                    && self.page_widths((Edited, "split"))? == [2, 2]
                    && self.page_widths((Edited, "merged"))? == [3]
            }
            _ => true,
        })
    }
}

async fn run(profile: Profile, workload: &Workload) -> Result<Trial, Error> {
    let mut trial = Trial {
        profile,
        editions: BTreeMap::new(),
        requests_checked: 0,
    };
    for c in &workload.checkpoints {
        let fresh = profile.import(c.image.entries())?;
        check_fresh(&fresh).map_err(|e| format!("fresh:{}: {e}", c.id))?;
        let edited = match &c.origin {
            Origin::Import(rows) => {
                profile.import(rows.iter().map(|(p, s)| (p.to_string(), s.node())))?
            }
            Origin::Change(parent, edit) => {
                let base = trial.get(candidate(&workload.checkpoints[*parent]))?;
                base.apply(*edit).await?
            }
            Origin::Catalog(_) => return Err("catalog is not a history fixture".into()),
        };
        trial.editions.insert((Fresh, c.id), fresh);
        trial.editions.insert(candidate(c), edited);
        if c.inventory.entries > 1 {
            let rows: Vec<_> = c.image.entries().collect();
            let permuted = profile.import(rows.iter().rev().cloned())?;
            let (first, last) = rows.split_at(rows.len() - 1);
            let batch = profile.import(first.iter().cloned())?;
            let batched = batch.append(profile.import(last.iter().cloned())?)?;
            trial.editions.insert((Permuted, c.id), permuted);
            trial.editions.insert((Batched, c.id), batched);
        }
    }
    // Reopen every retained root after all edits, including both sides of a
    // known disagreement. An unreadable graph is not a negative control.
    let mut unchecked: BTreeSet<_> = trial.editions.keys().copied().collect();
    for request in &workload.requests {
        let id = workload.checkpoints[request.target].id;
        for (&key, graph) in &trial.editions {
            if id != key.1 {
                continue;
            }
            let actual = graph
                .answer(&request.path, &request.op)
                .await
                .map_err(|e| {
                    format!(
                        "{}: {:?} at '{}': {e}",
                        label(key),
                        request.op,
                        request.path
                    )
                })?;
            if actual != request.expected {
                return Err(format!(
                    "{}: incorrect {:?} at '{}'",
                    label(key),
                    request.op,
                    request.path
                )
                .into());
            }
            unchecked.remove(&key);
            trial.requests_checked += 1;
        }
    }
    if let Some(&key) = unchecked.first() {
        return Err(format!("{}: no verification requests", label(key)).into());
    }
    Ok(trial)
}

/// A writer drifting in both arms must not silently change the pinned policy.
pub(super) fn check_fresh(graph: &Graph) -> Result<(), Error> {
    let directory = graph.listing()?;
    if let Some(capacity) = graph.profile.page_capacity() {
        let index = graph.directory(&graph.root)?;
        let fences = index.entries().iter().map(|e| &e.name);
        let expected = directory
            .entries()
            .iter()
            .step_by(capacity)
            .map(|e| &e.name);
        if !fences.eq(expected) {
            return Err("fresh directory is not packed from the left".into());
        }
    }
    for entry in directory.entries() {
        if entry.kind == EntryKind::File {
            let file = graph.file(&entry.child)?;
            let length = usize::try_from(file.byte_len())?;
            let target = graph.profile.target();
            let expected = (0..graph.profile.fixed_parts(length))
                .map(|i| (length - i * target).min(target) as u64);
            if !file.parts().iter().map(|p| p.length).eq(expected) {
                return Err(format!("unexpected fresh cuts at '{}'", entry.name).into());
            }
        }
    }
    Ok(())
}

fn expected_failure(profile: Profile, (left, right): Pair, difference: Difference) -> bool {
    match (profile, difference) {
        (Profile::GrowPart, Difference::FileParts) => {
            left == (Edited, "grown") || right == (Edited, "grown")
        }
        (Profile::SplitPage, Difference::DirectoryPages) => {
            left == (Edited, "split")
                || right == (Edited, "split")
                || matches!(right, (Batched, "split" | "staged" | "renamed"))
        }
        _ => false,
    }
}

fn judge(workload: &Workload, trial: &Trial) -> Result<Report, Error> {
    let profile = trial.profile;
    let witness = match profile {
        Profile::GrowPart => Some("grown"),
        Profile::SplitPage => Some("split"),
        _ => None,
    };
    let mut comparisons = Vec::new();
    let mut summary = String::new();
    let mut passed = true;
    let mut independent = true;
    let mut observed = false;
    for (a, b) in required(workload)? {
        let (left, right) = (label(a), label(b));
        let missing = |e| format!("{left} vs {right}: {e}");
        let check = compare(
            Case::History,
            (&left, trial.get(a).map_err(missing)?),
            (&right, trial.get(b).map_err(missing)?),
        )?;
        if let Some((difference, reason)) = check.failure {
            independent = false;
            let expected = expected_failure(profile, (a, b), difference);
            passed &= expected;
            observed |= expected && witness.is_some_and(|id| (a, b) == ((Fresh, id), (Edited, id)));
            writeln!(summary, "{reason}")?;
        }
        comparisons.push(check.evidence);
    }
    if witness.is_some() && (!observed || !trial.witnessed()?) {
        passed = false;
        writeln!(
            summary,
            "{}: required negative control did not fail as expected",
            profile.id()
        )?;
    }
    let eligible = independent && witness.is_none();
    let disposition = if eligible {
        "eligible"
    } else {
        "comparison-only, ineligible"
    };
    writeln!(
        summary,
        "{}: {} comparisons, {} requests verified, {disposition}",
        profile.id(),
        comparisons.len(),
        trial.requests_checked
    )?;
    let json = object([
        ("profile", Json::string(profile.id())),
        ("part_target_bytes", Json::uint(profile.target() as u64)),
        (
            "part_update",
            Json::string(if profile == Profile::GrowPart {
                "edit_previous_part"
            } else {
                "recut_from_zero"
            }),
        ),
        (
            "directory_update",
            Json::string(match profile {
                Profile::Flat => "flat",
                Profile::SplitPage => "balance_overflow",
                _ => "pack_from_left",
            }),
        ),
        (
            "page_capacity",
            Json::opt_uint(profile.page_capacity().map(|n| n as u64)),
        ),
        ("negative_control", Json::Bool(witness.is_some())),
        ("history_independent", Json::Bool(independent)),
        ("eligible", Json::Bool(eligible)),
        ("requests_checked", Json::uint(trial.requests_checked)),
        (
            "retained_roots_checked",
            Json::uint(trial.editions.len() as u64),
        ),
        ("comparisons", Json::Array(comparisons)),
    ]);
    Ok(Report {
        summary,
        json,
        passed,
    })
}

pub(super) async fn check(workload: &Workload) -> Result<Report, Error> {
    let mut profiles = Vec::new();
    let mut summary = String::new();
    let mut passed = true;
    for profile in [
        Profile::Flat,
        Profile::Packed,
        Profile::GrowPart,
        Profile::SplitPage,
    ] {
        let context = format!("history seed {DATA_SEED} {}", profile.id());
        let trial = run(profile, workload)
            .await
            .map_err(|e| format!("{context}: safety failure: {e}"))?;
        let replay = run(profile, workload)
            .await
            .map_err(|e| format!("{context}: replay failure: {e}"))?;
        if trial != replay {
            return Err(format!("{context}: replay mismatch").into());
        }
        let report = judge(workload, &trial).map_err(|e| format!("{context}: {e}"))?;
        summary.push_str(&report.summary);
        profiles.push(report.json);
        passed &= report.passed;
    }
    let json = object([
        ("case", Json::string(Case::History.name())),
        ("seed", Json::uint(DATA_SEED)),
        ("encoding", encoding()),
        ("replay_passed", Json::Bool(true)),
        ("safety_passed", Json::Bool(true)),
        ("expectations_met", Json::Bool(passed)),
        ("profiles", Json::Array(profiles)),
    ]);
    Ok(Report {
        summary,
        json,
        passed,
    })
}

pub(super) fn encoding() -> Json {
    file_encoding(FileSchema::V1)
}

pub(super) fn file_encoding(schema: FileSchema) -> Json {
    object([
        (
            "names",
            Json::string("draft-directory-v0: exact ASCII, unsigned byte order"),
        ),
        ("kinds", Json::string("directory,file")),
        ("semantic_metadata", Json::Array(vec![])),
        (
            "namespace_uuid",
            Json::string(format!("{:032x}", u128::from_be_bytes(FS_NAMESPACE_UUID))),
        ),
        (
            "schemas",
            Json::string(format!("directory/1,file/{},data/1", schema.version())),
        ),
        ("cid", Json::string("draft-cid-v1")),
        ("envelope", Json::string("draft-envelope-v1")),
        ("codec", Json::string("draft-codec-v1")),
        ("serialization", Json::string("draft-namespaced-v1")),
        ("compression", Json::string("none")),
        ("encryption", Json::string("none")),
        ("hash", Json::string("draft-sha256")),
        (
            "inline_limit_bytes",
            Json::uint(schema.inline_limit() as u64),
        ),
        ("max_part_bytes", Json::uint(MAX_DATA_BYTES as u64)),
    ])
}
