//! FSX-04. Pair a fixed stride with the same initial cuts retained across
//! edits. Only the latter has a separate working tree and publication pass.

pub(super) mod layout;
pub(super) mod measure;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;

use super::flat::{Limit, unsupported};
use super::graph::{Graph, Profile};
use super::identity::{Difference, compare};
use super::{
    Case, DATA_SEED, Error, Json, MIB, Origin, PATCH, Report, SCAN, Source, Workload, history,
    object,
};
use layout::{Layout, Output, Pass, Work, rewrite};

pub(super) fn populate(w: &mut Workload) -> Result<(), Error> {
    use Origin::{Change, Import};

    let base = w.add(
        "original",
        Import(vec![
            (SCAN, Source::Binary(8 * MIB)),
            ("index", Source::Directory),
        ]),
    )?;
    let splice = |parent, offset, remove, insert| {
        Change(parent, super::splice(SCAN, offset, remove, insert))
    };
    let at = 128 * 1024;
    w.add("overwrite", splice(base, at, 64, PATCH))?;
    w.add("prepend", splice(base, 0, 0, PATCH))?;
    w.add("at-cut", splice(base, MIB, 0, PATCH))?;
    let insert = w.add("insert", splice(base, at, 0, PATCH))?;
    w.add("overwrite-via-insert", splice(insert, at + 64, 64, ""))?;
    let repeat = w.add("repeat", splice(insert, at + 64, 0, PATCH))?;
    let delete = w.add("delete", splice(repeat, at, 64, ""))?;
    w.add("undo", splice(delete, at, 64, ""))?;

    history::scans(w, "short")?;
    w.add(
        "parts-257",
        Import(vec![("reel.bin", Source::Fill(0x5a, 257 * MIB))]),
    )?;
    Ok(())
}

#[derive(PartialEq, Eq)]
pub(super) struct Edition {
    pub draft: Option<Layout>,
    pub published: Layout,
}

impl Edition {
    fn working(&self) -> &Graph {
        &self.draft.as_ref().unwrap_or(&self.published).graph
    }
}

pub(super) type Trial = Vec<Result<Edition, Limit>>;

fn get(trial: &Trial, index: usize) -> Result<&Edition, Error> {
    trial
        .get(index)
        .and_then(|v| v.as_ref().ok())
        .ok_or_else(|| format!("missing or unsupported fill dependency {index}").into())
}

/// Never feed the canonical copy back into a working draft.
fn run(profile: Profile, workload: &Workload) -> Result<Trial, Error> {
    let mut trial = Trial::new();
    for c in &workload.checkpoints {
        if let Some(limit) = unsupported(profile, &c.inventory) {
            trial.push(Err(limit));
            continue;
        }
        let mut draft = None;
        let published = match &c.origin {
            Origin::Import(rows) => Output::Written(Layout {
                graph: profile.import(rows.iter().map(|(p, s)| (p.to_string(), s.node())))?,
                work: Work::default(),
            }),
            Origin::Change(parent, edit) => {
                let base = get(&trial, *parent)?;
                if matches!(profile, Profile::Local(_)) {
                    match rewrite(base.working(), Pass::Local(*edit))? {
                        Output::Written(local) => {
                            let publication = rewrite(&local.graph, Pass::Publish)?;
                            draft = Some(local);
                            publication
                        }
                        limit => limit,
                    }
                } else {
                    rewrite(&base.published.graph, Pass::Fixed(*edit))?
                }
            }
            Origin::Catalog(_) => return Err("expected a fill scan, not a catalog".into()),
        };
        trial.push(match published {
            Output::Written(published) => Ok(Edition { draft, published }),
            Output::Unsupported(n) => Err(Limit::parts(SCAN, n)),
        });
    }
    Ok(trial)
}

/// The fixed arm publishes its edit directly. For a local edit compare both
/// the hypothetical direct publication (diagnostic only) and the actual one.
#[derive(Default)]
struct Gate {
    comparisons: Vec<Json>,
    failures: Vec<String>,
}

impl Gate {
    fn check(
        &mut self,
        left: (&str, &Graph),
        right: (&str, &Graph),
    ) -> Result<Option<Difference>, Error> {
        let check = compare(Case::Fill, left, right)?;
        self.comparisons.push(check.evidence);
        Ok(check.failure.map(|(kind, reason)| {
            self.failures.push(reason);
            kind
        }))
    }
}

async fn verify(workload: &Workload, trial: &Trial) -> Result<Vec<u64>, Error> {
    let mut checked = vec![0; trial.len()];
    for request in &workload.requests {
        let Ok(edition) = trial.get(request.target).ok_or("missing fill checkpoint")? else {
            continue;
        };
        let id = workload.checkpoints[request.target].id;
        for layout in edition.draft.iter().chain([&edition.published]) {
            let actual = layout
                .graph
                .answer(&request.path, &request.op)
                .await
                .map_err(|e| format!("{id}: {e}"))?;
            if actual != request.expected {
                return Err(
                    format!("{id}: incorrect {:?} at '{}'", request.op, request.path).into(),
                );
            }
            checked[request.target] += 1;
        }
    }
    Ok(checked)
}

async fn judge(profile: Profile, workload: &Workload, trial: &Trial) -> Result<Report, Error> {
    let checked = verify(workload, trial).await?;
    let local = matches!(profile, Profile::Local(_));
    let mut public = Gate::default();
    let mut diagnostic = Gate::default();
    let mut rows = Vec::new();
    let mut summary = format!("{}\n", profile.id());
    let mut witnessed = false;
    let mut expected = true;
    for (i, c) in workload.checkpoints.iter().enumerate() {
        let id = c.id;
        let edition = match trial.get(i).ok_or("missing fill checkpoint")? {
            Err(limit) => {
                rows.push(limit.report(id, &mut summary)?);
                expected &= unsupported(profile, &c.inventory).as_ref() == Some(limit);
                continue;
            }
            Ok(edition) => edition,
        };
        let parent = match c.origin {
            Origin::Change(index, _) => Some(get(trial, index)?),
            _ => None,
        };
        if edition.draft.is_some() != (local && parent.is_some()) {
            return Err(format!("{id}: missing or unexpected working draft").into());
        }
        if checked[i] == 0 {
            return Err(format!("{id}: missing fill verification requests").into());
        }
        let fresh = profile.import(c.image.entries())?;
        history::check_fresh(&fresh)?;
        let published = &edition.published.graph;
        let mut references = vec![(format!("fresh:{id}"), &fresh, &fresh)];
        if let Some(other) = c.same_as {
            let prior = get(trial, other)?;
            references.push((
                workload.checkpoints[other].id.into(),
                &prior.published.graph,
                prior.working(),
            ));
        }
        for (name, prior, working) in references {
            public.check((&name, prior), (&format!("published:{id}"), published))?;
            if local
                && let Some(kind) = diagnostic.check(
                    (&name, working),
                    (&format!("draft:{id}"), edition.working()),
                )?
            {
                expected &= kind == Difference::FileParts;
                witnessed |= id == "insert" && kind == Difference::FileParts;
            }
        }

        rows.push(edition.report(id, parent, checked[i], &mut summary)?);
    }
    if local && !witnessed {
        expected = false;
        writeln!(summary, "missing interior-insertion diagnostic difference")?;
    }
    for reason in &public.failures {
        writeln!(summary, "{reason}")?;
    }
    let independent = public.failures.is_empty() && !public.comparisons.is_empty();
    let passed = expected && independent;
    let disposition = if passed {
        "eligible"
    } else {
        "comparison-only, ineligible"
    };
    if local {
        writeln!(
            summary,
            "  Direct draft publication: comparison-only, ineligible"
        )?;
    }
    writeln!(summary, "  Published (supported inputs): {disposition}")?;
    let percent = match profile {
        Profile::Flat => 100,
        Profile::Fixed(p) | Profile::Local(p) => p,
        _ => return Err("unexpected fill profile".into()),
    };
    let json = object([
        ("profile", Json::string(profile.id())),
        ("control", Json::Bool(profile == Profile::Flat)),
        ("initial_fill_percent", Json::uint(percent.into())),
        ("part_target_bytes", Json::uint(profile.target() as u64)),
        (
            "part_update",
            Json::string(if local { "local" } else { "recut_from_zero" }),
        ),
        (
            "publication",
            Json::string(if local { "recut_from_zero" } else { "direct" }),
        ),
        ("history_independent", Json::Bool(independent)),
        ("eligible", Json::Bool(passed)),
        ("comparisons", Json::Array(public.comparisons)),
        (
            "direct_draft_control",
            if local {
                object([
                    ("eligible", Json::Bool(false)),
                    (
                        "history_independent",
                        Json::Bool(diagnostic.failures.is_empty()),
                    ),
                    ("comparisons", Json::Array(diagnostic.comparisons)),
                ])
            } else {
                Json::Null
            },
        ),
        ("checkpoints", Json::Array(rows)),
    ]);
    Ok(Report {
        summary,
        json,
        passed,
    })
}

/// For follow-on corpus trials, keep each exact CID-to-byte map and pass
/// counters with its gate verdict. Only published graphs can be eligible.
pub(super) async fn evaluate(
    profile: Profile,
    workload: &Workload,
) -> Result<(Trial, Report), Error> {
    let trial = run(profile, workload)?;
    if trial != run(profile, workload)? {
        return Err("fill replay mismatch".into());
    }
    let report = judge(profile, workload, &trial).await?;
    Ok((trial, report))
}

pub(super) async fn check(workload: &Workload) -> Result<Report, Error> {
    let mut profiles = Vec::new();
    let mut summary = String::new();
    let mut passed = true;
    for percent in [50, 75, 90, 100] {
        // The production 1 MiB control is also the 100% fixed arm.
        let fixed = if percent == 100 {
            Profile::Flat
        } else {
            Profile::Fixed(percent)
        };
        for profile in [fixed, Profile::Local(percent)] {
            let context = format!("fill seed {DATA_SEED} {}", profile.id());
            let (_, report) = evaluate(profile, workload)
                .await
                .map_err(|e| format!("{context}: {e}"))?;
            summary.push_str(&report.summary);
            profiles.push(report.json);
            passed &= report.passed;
        }
    }
    let json = object([
        ("encoding", history::encoding()),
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
