//! FSX-06. Keep two working histories and a separate publication history.
//! Each checkpoint publishes its single logged splice; neither the local
//! cuts nor a fresh rebuild may supply a restart point for the next edit.

mod measure;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::sync::LazyLock;

use super::chunks::{self, Policy};
use super::fill::layout::{Layout, Output, Pass, rewrite};
use super::graph::{Graph, Profile};
use super::identity::{Difference, Gate};
use super::{
    Case, DATA_SEED, Edit, Error, Json, MIB, Op, Origin, PATCH, Report, SCAN, Source, WINDOW,
    Workload, history, object, splice,
};

pub(super) fn populate(w: &mut Workload) -> Result<(), Error> {
    let import = |source| {
        Origin::Import(vec![
            (SCAN, source),
            ("index", Source::Directory),
            ("note.txt", Source::Text("original", 1)),
        ])
    };
    let change =
        |parent, offset, remove, text| Origin::Change(parent, splice(SCAN, offset, remove, text));
    let base = w.add("original", import(Source::Binary(8 * MIB)))?;
    w.add("prepend", change(base, 0, 0, PATCH))?;
    w.add("overwrite", change(base, 64, 64, PATCH))?;
    let insert = w.add("insert", change(base, 64, 0, PATCH))?;
    w.add("overwrite-via-insert", change(insert, 128, 64, ""))?;
    w.add("undo", change(insert, 64, 64, ""))?;
    let middle = w.add("middle", change(base, 4 * MIB, 0, PATCH))?;
    w.add("middle-first", change(middle, 64, 0, PATCH))?;
    let both = w.add("front-first", change(insert, 4 * MIB + 64, 0, PATCH))?;
    w.add("undo-front", change(both, 64, 64, ""))?;
    w.add("span", change(base, MIB - 32, MIB + 64, PATCH))?;

    let constant = w.add("constant", import(Source::Fill(b'Z', 2 * MIB + 17)))?;
    let shifted = w.add("constant-insert", change(constant, 64, 0, PATCH))?;
    w.add("constant-undo", change(shifted, 64, 64, ""))?;
    w.add("append", change(constant, 2 * MIB + 17, 0, PATCH))?;
    let aligned = w.add(
        "whole-part",
        Origin::Change(
            constant,
            Edit::Splice {
                path: SCAN,
                offset: MIB,
                remove: 0,
                insert: "Z",
                copies: MIB,
            },
        ),
    )?;
    w.add("whole-part-undo", change(aligned, MIB, MIB, ""))?;

    // A periodic file returns to the same bytes after each pair, but the
    // growing chain of tiny leading parts is never reset by reimporting.
    static CYCLES: LazyLock<[(String, String); 32]> = LazyLock::new(|| {
        std::array::from_fn(|i| {
            (
                format!("prepend-{:02}", i + 1),
                format!("trim-{:02}", i + 1),
            )
        })
    });
    let length = MIB + WINDOW;
    let mut prior = w.add(
        "periodic",
        import(Source::Text(PATCH, length / PATCH.len())),
    )?;
    for (prepend, trim) in CYCLES.iter() {
        let longer = w.add(prepend, change(prior, 0, 0, PATCH))?;
        prior = w.add(trim, change(longer, length, PATCH.len(), ""))?;
    }
    Ok(())
}

#[derive(PartialEq, Eq)]
struct Edition {
    local: Option<Layout>,
    draft: Option<Layout>,
    published: Layout,
}

impl Edition {
    fn imported(graph: Graph) -> Self {
        Self {
            local: None,
            draft: None,
            published: Layout::imported(graph),
        }
    }

    fn local(&self) -> &Graph {
        &self.local.as_ref().unwrap_or(&self.published).graph
    }

    fn draft(&self) -> &Graph {
        &self.draft.as_ref().unwrap_or(&self.published).graph
    }
}

fn apply(parent: &Graph, pass: Pass) -> Result<Layout, Error> {
    match rewrite(parent, pass)? {
        Output::Written(layout) => Ok(layout),
        Output::Unsupported(n) => Err(format!("flat edit needs {n} parts").into()),
    }
}

fn run(policy: Policy, workload: &Workload) -> Result<Vec<Edition>, Error> {
    let mut trial = Vec::<Edition>::new();
    for c in &workload.checkpoints {
        let edition = match &c.origin {
            Origin::Import(rows) => Edition::imported(
                Profile::Chunks(policy)
                    .import(rows.iter().map(|(p, s)| (p.to_string(), s.node())))?,
            ),
            Origin::Change(parent, edit) => {
                let old = trial.get(*parent).ok_or("missing prior edition")?;
                Edition {
                    local: Some(apply(old.local(), Pass::Local(*edit))?),
                    draft: Some(apply(old.draft(), Pass::Hybrid(*edit))?),
                    published: apply(&old.published.graph, Pass::Incremental(*edit))?,
                }
            }
            Origin::Catalog(_) => return Err("expected a scan, not a catalog".into()),
        };
        trial.push(edition);
    }
    Ok(trial)
}

/// Both drafts are readable but direct publication must fail the identity
/// gate. Require the known small prepend witness, not just any discrepancy.
#[derive(Default)]
struct Control {
    gate: Gate,
    witnessed: bool,
}

impl Control {
    fn check(&mut self, left: (&str, &Graph), right: (&str, &Graph)) -> Result<(), Error> {
        if let Some(difference) = self.gate.check(Case::Hybrid, left, right)? {
            if difference != Difference::FileParts {
                return Err("unexpected non-part difference in draft control".into());
            }
            self.witnessed |= left.0 == "fresh:prepend";
        }
        Ok(())
    }

    fn json(self) -> Json {
        object([
            ("eligible", Json::Bool(false)),
            ("history_independent", Json::Bool(self.gate.independent())),
            ("comparisons", Json::Array(self.gate.comparisons)),
        ])
    }
}

async fn judge(policy: Policy, workload: &Workload, trial: &[Edition]) -> Result<Report, Error> {
    let mut local = Control::default();
    let mut hybrid = Control::default();
    let mut published = Gate::default();
    let mut costs = measure::Costs::default();
    let mut rows = Vec::new();
    for (i, c) in workload.checkpoints.iter().enumerate() {
        let id = c.id;
        let actual = trial.get(i).ok_or("missing rechunking checkpoint")?;
        let fresh = Edition::imported(Profile::Chunks(policy).import(c.image.entries())?);
        let mut checked = 0;
        let mut whole = false;
        for r in workload.requests.iter().filter(|r| r.target == i) {
            for layout in actual
                .local
                .iter()
                .chain(&actual.draft)
                .chain([&actual.published, &fresh.published])
            {
                if layout.graph.answer(&r.path, &r.op).await? != r.expected {
                    return Err(format!("{id}: incorrect {:?} at '{}'", r.op, r.path).into());
                }
            }
            checked += 1;
            whole |= r.path == SCAN && matches!(r.op, Op::Read);
        }
        if !whole {
            return Err(format!("{id}: missing whole-file verification").into());
        }

        let mut references = vec![(format!("fresh:{id}"), &fresh)];
        if let Some(prior) = c.same_as {
            references.push((workload.checkpoints[prior].id.into(), &trial[prior]));
        }
        for (name, other) in references {
            local.check(
                (&name, other.local()),
                (&format!("local:{id}"), actual.local()),
            )?;
            hybrid.check(
                (&name, other.draft()),
                (&format!("draft:{id}"), actual.draft()),
            )?;
            published.check(
                Case::Hybrid,
                (&name, &other.published.graph),
                (&format!("published:{id}"), &actual.published.graph),
            )?;
        }
        let parent = match c.origin {
            Origin::Change(index, edit) => Some((&trial[index], edit)),
            _ => None,
        };
        rows.push(costs.row(id, checked, actual, parent, &fresh.published.graph)?);
    }

    let mut summary = format!("{}\n", policy.id());
    for reason in &published.failures {
        writeln!(summary, "{reason}")?;
    }
    let witnessed = local.witnessed && hybrid.witnessed;
    if !witnessed {
        writeln!(summary, "  Missing draft prepend difference")?;
    }
    let eligible = published.independent() && costs.demonstrated_reuse() && witnessed;
    writeln!(
        summary,
        "  Local and hybrid drafts: comparison-only, ineligible"
    )?;
    costs.summarize(&mut summary, eligible)?;
    Ok(Report {
        summary,
        passed: eligible,
        json: object([
            ("profile", Json::string(policy.id())),
            ("algorithm", Json::string(policy.algorithm.name())),
            ("min_bytes", Json::uint(policy.min as u64)),
            ("target_bytes", Json::uint(policy.target as u64)),
            ("max_bytes", Json::uint(policy.max as u64)),
            ("local_control", local.json()),
            ("hybrid_control", hybrid.json()),
            ("publication", Json::string("incremental_splice_v1")),
            ("history_independent", Json::Bool(published.independent())),
            ("eligible", Json::Bool(eligible)),
            ("comparisons", Json::Array(published.comparisons)),
            ("costs", costs.json()),
            ("checkpoints", Json::Array(rows)),
        ]),
    })
}

pub(super) async fn check(workload: &Workload) -> Result<Report, Error> {
    let mut profiles = Vec::new();
    let mut summary = String::new();
    let mut passed = true;
    for policy in chunks::policies()? {
        let context = format!("hybrid seed {DATA_SEED} {}", policy.id());
        let trial = run(policy, workload).map_err(|e| format!("{context}: {e}"))?;
        if trial != run(policy, workload)? {
            return Err(format!("{context}: replay mismatch").into());
        }
        let report = judge(policy, workload, &trial)
            .await
            .map_err(|e| format!("{context}: {e}"))?;
        summary.push_str(&report.summary);
        profiles.push(report.json);
        passed &= report.passed;
    }
    Ok(Report {
        summary,
        passed,
        json: object([
            ("encoding", history::encoding()),
            ("replay_passed", Json::Bool(true)),
            ("safety_passed", Json::Bool(true)),
            ("expectations_met", Json::Bool(passed)),
            ("profiles", Json::Array(profiles)),
        ]),
    })
}
