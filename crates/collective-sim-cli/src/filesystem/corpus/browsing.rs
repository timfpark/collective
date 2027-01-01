//! PW E4: the simulator owns the questions and the verdict, never the driver.
//! Only the synthetic recipe crosses the process boundary, not stored objects.

mod ledger;
mod metrics;
mod score;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::PathBuf;

use collective_object::Cid;

use super::gate::observations::{self, field, list, text};
use super::graph::{Graph, Profile};
use super::identity::Nodes;
use super::{
    Case, Edit, Error, Fault, Json, MIB, Node, Origin, Source, Workload, build_fingerprint, flat,
    hash, object, reads, ready,
};
use crate::cli::{CliCommand, CliError, take_flag_value};
use crate::evidence::{bounded_read, code_revision, publish};

const PAIRS: usize = 20;
const CACHE: u64 = 16 << 20;
const RSS_EXTRA: u64 = 96 << 20;
const MUSIC_RATE: u64 = 8 << 20;
const COLD_NS: u64 = 250_000_000;
const WARM_NS: u64 = 50_000_000;
const SEEK_NS: u64 = 150_000_000;
const EXTRA_NS: u64 = 50_000_000;
const TASKS: &[&str] = &[
    "gnu_tools",
    "mmap",
    "write_denied",
    "interruption",
    "gnome_files",
    "gnome_text_editor",
    "alias_root_leave",
    "account_isolation",
    "busy_crash_recovery",
    "no_network_or_listeners",
];

// Leave headroom for sums over all 20 arms and signed paired differences.
fn number(value: &Json, key: &str) -> Result<u64, Error> {
    let n = observations::number(value, key)?;
    if n > u64::MAX / 64 {
        return Err(format!("out-of-range trial counter {key}").into());
    }
    Ok(n)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    case: Case,
    score: bool,
    input: Option<PathBuf>,
    output: PathBuf,
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        let score = match items.first().map(String::as_str) {
            Some("plan") => false,
            Some("score") => true,
            Some("--help" | "-h") => return Ok(CliCommand::Help),
            _ => return Err(CliError::new("mount-benchmark requires plan or score")),
        };
        let (mut case, mut input, mut output) = (None, None, None);
        let mut i = 1;
        while let Some(item) = items.get(i) {
            let (flag, inline) = item
                .split_once('=')
                .map_or((item.as_str(), None), |(k, v)| (k, Some(v)));
            let value = take_flag_value(items, &mut i, inline, flag)?;
            match flag {
                "--case" if case.is_none() => {
                    let tiny = match value.as_str() {
                        "personal-web" => false,
                        "personal-web-tiny" => true,
                        _ => return Err(CliError::new("expected personal-web[-tiny]")),
                    };
                    case = Some(Case::PersonalWeb { tiny });
                }
                "--input" if score && input.is_none() => input = Some(value.into()),
                "--output" if output.is_none() => output = Some(value.into()),
                _ => return Err(CliError::new("invalid or duplicate mount-benchmark option")),
            }
            i += 1;
        }
        Ok(CliCommand::MountBenchmark(Self {
            case: case.ok_or_else(|| CliError::new("missing --case"))?,
            score,
            input,
            output: output.ok_or_else(|| CliError::new("missing --output"))?,
        }))
    }

    pub(crate) fn execute(self) -> Result<(), Error> {
        let plan = Plan::new(self.case)?;
        let report = if self.score {
            let raw = self
                .input
                .as_deref()
                .map(|path| Json::parse(&bounded_read(path, 128 << 20)?).map_err(Error::from))
                .transpose()?;
            score::evaluate(&plan, raw.as_ref())?
        } else {
            plan.document
        };
        publish(&self.output, &report.to_canonical_compact()?, ".browsing-")?;
        if self.score {
            let verdict = text(&report, "verdict")?;
            println!("ADR 0042: {verdict} (advisory only; no rollout)");
            if verdict == "rejected" {
                return Err("native browsing veto; see the temporary report".into());
            }
            if let Some(reason) = field(&report, "validation_error")?.as_str() {
                return Err(format!("unscored mount evidence: {reason}").into());
            }
        } else {
            println!(
                "{} trial {} (no native run)",
                self.case.name(),
                text(&report, "trial_sha256")?
            );
        }
        Ok(())
    }
}

fn policy() -> Json {
    object([
        ("layout", Json::string(Profile::Flat.id())),
        ("pairs", Json::uint(PAIRS as u64)),
        ("order", Json::string("reader_first_even_mount_first_odd")),
        (
            "cache",
            Json::string("evictable_lru_root_evicted_after_join"),
        ),
        (
            "kernel",
            Json::string("fresh_per_visit_keep_verified_pages"),
        ),
        ("wire", Json::string("modeled_get_object_no_live_peers")),
        ("max_retries_drop_only", Json::uint(reads::RETRIES.into())),
        (
            "budgets",
            object([
                ("cache_bytes", Json::uint(CACHE)),
                ("max_read", Json::uint(128 << 10)),
                ("max_read_ahead", Json::uint(MIB as u64)),
                ("requests_per_second", Json::uint(8192)),
                ("source_requests_per_second", Json::uint(1024)),
                ("wire_bytes_per_second", Json::uint(16 << 20)),
                ("prefetch_bytes_per_second", Json::uint(12 << 20)),
                ("concurrency", Json::uint(2)),
                ("deadline_seconds", Json::uint(5)),
                ("bookkeeping_bytes", Json::uint(8 << 20)),
                ("temporary_bytes", Json::uint(32 << 20)),
                ("handles", Json::uint(64)),
                ("nodes", Json::uint(4096)),
            ]),
        ),
        (
            "primary",
            Json::string("blog_original_one_shot_p95_paired_extra_first_byte_ns"),
        ),
        (
            "limits",
            object([
                ("primary_ns", Json::uint(EXTRA_NS)),
                ("album_blog_cold_ns", Json::uint(COLD_NS)),
                ("seek_cold_ns", Json::uint(SEEK_NS)),
                ("warm_ns", Json::uint(WARM_NS)),
                ("music_bytes_per_second", Json::uint(MUSIC_RATE)),
                ("music_min_reader_percent", Json::uint(50)),
                ("music_max_wire_percent", Json::uint(110)),
                ("music_prefix_max_wire_percent", Json::uint(1700)),
                ("seek_max_wire_percent", Json::uint(3300)),
                ("max_seek_parts", Json::uint(2)),
                ("max_extra_rss_bytes", Json::uint(RSS_EXTRA)),
            ]),
        ),
        (
            "operator_tasks",
            Json::Array(TASKS.iter().copied().map(Json::string).collect()),
        ),
    ])
}

struct Plan {
    case: Case,
    document: Json,
    targets: Vec<reads::Target>,
    graphs: Vec<Option<Graph>>,
}

impl Plan {
    fn new(case: Case) -> Result<Self, Error> {
        let workload = Workload::generate(case)?;
        let inputs = workload.json(case);
        let control = ready(flat::check(case, &workload))?;
        if !control.report.passed {
            return Err("personal-web history gate failed; no trial".into());
        }
        let graphs = control.graphs;
        let snapshots = snapshots(&workload, &graphs, &control.report.json)?;
        let targets = reads::targets(case, workload.requests, &graphs)?;
        let policy = policy();
        let trial = object([
            ("fixture_sha256", Json::string(hash(&inputs)?)),
            ("workload", inputs),
            ("policy_sha256", Json::string(hash(&policy)?)),
            ("policy", policy),
            ("snapshots", Json::Array(snapshots)),
            ("visits", Json::Array(visits(&targets)?)),
        ]);
        let document = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("mount_benchmark_plan")),
            ("revision", Json::string(code_revision(false)?)),
            ("generator", build_fingerprint()?),
            ("trial_sha256", Json::string(hash(&trial)?)),
            ("trial", trial),
        ]);
        Ok(Self {
            case,
            document,
            targets,
            graphs,
        })
    }
}

/// Materialize the edited paths here. A stream retains its import tag even
/// when the same file CID has a different name after an edit.
fn snapshots(
    work: &Workload,
    graphs: &[Option<Graph>],
    control: &Json,
) -> Result<Vec<Json>, Error> {
    let mut streams = BTreeMap::<Cid, Json>::new();
    let mut snapshots = Vec::new();
    for (index, (checkpoint, graph)) in work.checkpoints.iter().zip(graphs).enumerate() {
        let Some(graph) = graph else {
            snapshots.push(list(control, "checkpoints")?[index].clone());
            continue;
        };
        let nodes = Nodes::read(graph)?;
        let mut register = |path: &str, source: Source| -> Result<(), Error> {
            if matches!(source, Source::Stream(..)) {
                streams.insert(
                    nodes.files[path].clone(),
                    field(&source.json(path), "source")?.clone(),
                );
            }
            Ok(())
        };
        match &checkpoint.origin {
            Origin::Import(rows) => {
                for &(path, source) in rows {
                    register(path, source)?;
                }
            }
            Origin::Change(_, Edit::Create(path, source)) => register(path, *source)?,
            _ => {}
        }
        let mut entries = BTreeMap::new();
        for (path, node) in checkpoint.image.entries() {
            let source = match node {
                Node::Directory => Json::Null,
                Node::File(file) => match streams.get(&nodes.files[&path]) {
                    Some(recipe) => recipe.clone(),
                    None => Json::string(str::from_utf8(&file.range(0..file.len()))?),
                },
            };
            entries.insert(path, source);
        }
        snapshots.push(object([
            ("id", Json::string(checkpoint.id)),
            ("status", Json::string("verified")),
            ("root_cid", Json::string(graph.root.cid().to_text())),
            ("reachable_sha256", Json::string(graph.digest())),
            (
                "source_bytes",
                Json::uint(graph.objects.values().map(|b| b.len() as u64).sum()),
            ),
            ("entries", Json::Object(entries)),
        ]));
    }
    Ok(snapshots)
}

fn visits(targets: &[reads::Target]) -> Result<Vec<Json>, Error> {
    let mut visits = Vec::new();
    let original = targets
        .iter()
        .position(|t| t.kind() == "blog_post")
        .ok_or("missing original post")?;
    for (i, target) in targets.iter().enumerate() {
        let request = &target.request;
        if target.lookups().is_none() {
            continue; // The checkpoint and every unsupported question stay in the plan.
        }
        let fault = match request.fault {
            None => Json::Null,
            Some(kind) => object([
                ("cid", Json::string(target.fault_cid()?.to_text())),
                (
                    "kind",
                    Json::string(match kind {
                        Fault::Missing => "missing",
                        Fault::Corrupt => "corrupt",
                        Fault::DropOnce => "drop_once",
                        Fault::Interrupt => return Err("unexpected personal-web fault".into()),
                    }),
                ),
            ]),
        };
        let step = |(phase, cache): (&str, &str), index: usize| {
            object([
                ("phase", Json::string(phase)),
                ("cache_state", Json::string(cache)),
                ("request_index", Json::uint(index as u64)),
            ])
        };
        let mut visit = |ahead, offline, fault, steps| {
            visits.push(object([
                ("target_index", Json::uint(i as u64)),
                ("snapshot", Json::uint(request.target as u64)),
                ("read_ahead", Json::Bool(ahead)),
                ("offline", Json::Bool(offline)),
                ("fault", fault),
                ("steps", Json::Array(steps)),
            ]))
        };
        let phases = reads::PHASES;
        let media = matches!(
            target.kind(),
            "music_playback" | "music_prefix" | "video_boundary" | "video_scattered"
        );
        for ahead in [false, true] {
            if ahead && (!media || request.fault.is_some()) {
                continue;
            }
            visit(ahead, false, fault.clone(), vec![step(phases[0], i)]);
            visit(
                ahead,
                false,
                Json::Null,
                vec![
                    step(phases[1], target.parent_listing),
                    step(phases[2], i),
                    step(phases[3], i),
                ],
            );
        }
        if i == original {
            let root = targets
                .iter()
                .position(|t| t.request.target == request.target && t.request.path.is_empty())
                .ok_or("missing root listing")?;
            visit(
                false,
                true,
                Json::Null,
                vec![
                    step(("offline_root", "joined_root"), root),
                    step(("offline_miss", "joined_root"), i),
                ],
            );
        }
    }
    Ok(visits)
}
