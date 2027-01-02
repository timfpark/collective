//! D8 public preview. Only `observe` runs code, and only a named
//! workspace test. The command lists below are expectations, never a script.

use std::env::consts::OS;
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::path::Path;
use std::process::{Command, Stdio};

use super::plan::{Metric, Plan, Schedule, Source, Suite};
use super::report::{Build, Report};
use super::{Error, Json, digest, object, sha256_hex};
use crate::compare::json_helpers::{
    reject_unknown_keys, require_array, require_bool, require_field, require_object,
    require_sha256_hex, require_str, require_u64,
};
use crate::compare::{MetricDirection, MetricUnit};

pub(super) const ID: &str = "public-preview-v1";
pub(super) const TASK: &str = "day1-public-first-page-v1";
pub(super) const MANIFEST: &[u8] =
    include_bytes!("../../../../../scenarios/walkthrough/day1-public.json");
pub(super) const GUIDE: &[u8] =
    include_bytes!("../../../../collective-cli/docs/external/README.md");
const OWNER: &str = "owner";
const VISITOR: &str = "newcomer";

// A peer count is the delta at an independent observer checkpoint. No
// checkpoint (e.g. a file copy) is different from observing zero calls.
type Step = (&'static str, &'static str, Option<u64>);
const VISIT: &[Step] = &[
    (OWNER, "install collective", None),
    (OWNER, "collective serve ./town", None),
    (OWNER, "share y", None),
    (VISITOR, "install collective", None),
    (VISITOR, "copy public_link", None),
];

struct Task {
    metric: &'static str,
    test: &'static str,
    window: &'static str,
    actor: &'static str,
    steps: &'static [Step],
    verified: u64,
}

const TASKS: &[Task] = &[
    Task {
        metric: "install_to_first_page_steps",
        test: "visitor_opens_the_suggested_page_in_four_actions",
        window: "Install to first verified page at the standalone prompt",
        actor: VISITOR,
        steps: &[
            (VISITOR, "collective join @public_link", Some(1)),
            (VISITOR, "open town/page-07.txt", Some(1)),
        ],
        verified: 1,
    },
    Task {
        metric: "one_shot_steps",
        test: "one_shot_uses_the_supplied_path_and_keeps_no_session",
        window: "Install to verified one-shot read, including transfer of the path",
        actor: VISITOR,
        steps: &[
            (VISITOR, "copy page_path", None),
            (VISITOR, "collective open @public_link page-07.txt", Some(2)),
        ],
        verified: 1,
    },
    Task {
        metric: "browse_steps",
        test: "browsing_stays_reader_only_and_publisher_loss_does_not_delete_a_name",
        window: "Standalone browsing, fault, disconnection, leave and attempted reopen",
        actor: VISITOR,
        steps: &[
            (VISITOR, "collective join @public_link", Some(1)),
            (VISITOR, "collective status --verbose", None),
            (VISITOR, "collective status", None),
            (VISITOR, "collective help", None),
            (VISITOR, "help", Some(0)),
            (VISITOR, "collective help --verbose", None),
            (VISITOR, "help --verbose", Some(0)),
            (VISITOR, "ls town", Some(0)),
            (VISITOR, "ls town/archive", Some(1)),
            (VISITOR, "collective open town/page-07.txt", Some(1)),
            (VISITOR, "collective status --verbose", None),
            (VISITOR, "open town/page-07.txt", Some(1)),
            (VISITOR, "status --verbose", None),
            (VISITOR, "collective status --verbose", None),
            (OWNER, "collective stop", None),
            (VISITOR, "open town/page-07.txt", Some(0)),
            (VISITOR, "collective open town/archive/other.txt", Some(1)),
            (VISITOR, "collective open town/archive/absent.txt", Some(0)),
            (VISITOR, "ls town/archive", Some(0)),
            (VISITOR, "collective status", None),
            (VISITOR, "leave town", None),
            (VISITOR, "collective open town/page-07.txt", Some(0)),
        ],
        verified: 2,
    },
    Task {
        metric: "hosted_reader_steps",
        test: "foreground_host_keeps_the_reader_after_the_join_client_exits",
        window: "Install, explicit host, attached read, leave and confirmed stop",
        actor: VISITOR,
        steps: &[
            (VISITOR, "collective host", None),
            (VISITOR, "collective status --verbose", None),
            (VISITOR, "collective join @public_link", Some(1)),
            (VISITOR, "collective status", Some(0)),
            (VISITOR, "collective open town/page-07.txt", Some(1)),
            (VISITOR, "collective leave town", None),
            (VISITOR, "collective status --verbose", None),
            (VISITOR, "collective stop", None),
            (VISITOR, "collective status --verbose", Some(0)),
        ],
        verified: 1,
    },
    Task {
        metric: "sharing_consent_steps",
        test: "host_requires_consent_and_withdraws_the_share_before_stopping",
        window: "Install, decline, confirm, withdraw and stop the foreground host",
        actor: OWNER,
        steps: &[
            (OWNER, "install collective", None),
            (OWNER, "collective host", None),
            (OWNER, "collective status --verbose", None),
            (OWNER, "collective serve ./town", None),
            (OWNER, "share n", None),
            (OWNER, "collective status --verbose", None),
            (OWNER, "collective serve ./town", None),
            (OWNER, "share y", None),
            (OWNER, "collective status", None),
            (OWNER, "collective unserve", Some(0)),
            (OWNER, "collective status --verbose", None),
            (OWNER, "collective stop", None),
            (OWNER, "collective status --verbose", None),
        ],
        verified: 0,
    },
    Task {
        metric: "crash_recovery_steps",
        test: "a_crashed_share_needs_explicit_recovery_and_fresh_consent",
        window: "Standalone share through stale-owner probes, recovery, fresh consent and stop",
        actor: OWNER,
        steps: &[
            (OWNER, "install collective", None),
            (OWNER, "collective serve ./town", None),
            (OWNER, "share y", Some(0)),
            (OWNER, "collective status", None),
            (OWNER, "collective stop", None),
            (OWNER, "collective host", None),
            (OWNER, "collective serve town", None),
            (OWNER, "collective status --recover-stale", None),
            (
                OWNER,
                "collective stop --recover-stale --recover-stale",
                None,
            ),
            (OWNER, "collective stop --recover-stale extra", None),
            (OWNER, "collective stop --recover-stale", None),
            (OWNER, "collective stop --recover-stale", None),
            (OWNER, "collective status --verbose", None),
            (OWNER, "collective serve ./town", None),
            (OWNER, "share y", Some(0)),
            (OWNER, "collective stop", None),
            (OWNER, "collective status --verbose", None),
        ],
        verified: 0,
    },
];

impl Task {
    fn commands(&self) -> Json {
        let setup = if self.actor == VISITOR { VISIT } else { &[] };
        Json::Array(
            setup
                .iter()
                .chain(self.steps)
                .map(|&(actor, line, calls)| {
                    object([
                        ("actor", Json::string(actor)),
                        (
                            "argv",
                            Json::Array(line.split_ascii_whitespace().map(Json::string).collect()),
                        ),
                        ("peer_requests", Json::opt_uint(calls)),
                    ])
                })
                .collect(),
        )
    }
}

fn task(metric: &Metric) -> Result<&'static Task, Error> {
    TASKS
        .iter()
        .find(|t| t.metric == metric.name)
        .ok_or_else(|| "unknown preview task".into())
}

pub(super) fn plan(suite: Suite) -> Result<Plan, Error> {
    let environment = match OS {
        "linux" => "linux_isolated_loopback",
        "macos" => "macos_isolated_loopback",
        _ => return Err("public preview requires Linux or macOS".into()),
    };
    let schedule = Json::Array(
        TASKS
            .iter()
            .map(|t| {
                object([
                    ("test", Json::string(t.test)),
                    ("commands", t.commands()),
                    ("verified_pages", Json::uint(t.verified)),
                ])
            })
            .collect(),
    );
    let mut metrics = Vec::new();
    for t in TASKS {
        metrics.push(Metric {
            dimension: "ease_of_use",
            name: t.metric,
            source: Source::Physical(environment),
            cohort: Some(t.actor),
            arm: None,
            definition_id: t.metric,
            definition: "Observed actions by this actor, including commands, responses and each transferred value",
            population: "one isolated installed-binary attempt",
            window: t.window,
            exclusions: Some("other actor, injected faults and post-task teardown"),
            unit: MetricUnit::Count,
            direction: MetricDirection::LowerIsBetter,
            percentile: None,
            min_abs: None,
            min_rel: None,
            schedule: Schedule::Due { checks: 1 },
            trial_ids: &[1],
            profile_sha256: sha256_hex(environment.as_bytes()),
            rebaseline_id: ID,
            amendment: Some("adr-0019"),
            baseline_ref: None,
            limits: None,
        });
    }
    for (name, unit, direction, percentile) in [
        (
            "human_completion_rate",
            MetricUnit::Rate,
            MetricDirection::HigherIsBetter,
            None,
        ),
        (
            "human_ttfp_p50_s",
            MetricUnit::Seconds,
            MetricDirection::LowerIsBetter,
            Some(50),
        ),
    ] {
        metrics.push(Metric {
            name,
            definition_id: name,
            definition: "Separate newcomer trial on a clean machine",
            population: "all human attempts",
            source: Source::Human(OS),
            unit,
            direction,
            percentile,
            exclusions: None,
            trial_ids: &[],
            schedule: Schedule::NotScheduled("human_trial_not_scheduled"),
            ..metrics[0].clone()
        });
    }
    Ok(Plan {
        id: ID,
        family: "public-preview",
        owner: "cli",
        task: TASK,
        suite,
        seed_set: "none",
        seeds: &[],
        simulator: "none",
        workload_sha256: sha256_hex(MANIFEST),
        inputs: [
            ("walkthrough_manifest", sha256_hex(MANIFEST)),
            ("instructions", sha256_hex(GUIDE)),
            ("schedule", digest(&schedule)?),
        ]
        .into(),
        metrics,
        observe,
    })
}

fn observe(metric: &Metric, trial: u64, control: bool) -> Result<Json, Error> {
    if trial != 1 || control {
        return Err("unregistered preview trial".into());
    }
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("visit.json");
    let status = Command::new(env!("CARGO"))
        .args([
            "test",
            "--offline",
            "--locked",
            "-q",
            "-p",
            "collective-cli",
            "--test",
            "walkthrough",
            "--",
            "--exact",
            task(metric)?.test,
        ])
        .env("COLLECTIVE_WALKTHROUGH_REPORT", &path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .status()?;
    let mut visit = read_visit(&path)?;
    if !status.success()
        && let Json::Object(fields) = &mut visit
    {
        fields.insert("checks_completed".into(), Json::Bool(false));
    }
    Ok(visit)
}

pub(super) fn from_test_run<'a>(
    plan: &'a Plan,
    build: Build,
    dir: &Path,
) -> Result<Report<'a>, Error> {
    Report::collect_with(plan, build, |metric, _, _| {
        read_visit(&dir.join(format!("{}.json", metric.name)))
    })
}

fn read_visit(path: &Path) -> Result<Json, Error> {
    let mut bytes = String::new();
    match File::open(path) {
        Ok(file) => file.take(65537).read_to_string(&mut bytes)?,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Json::Null),
        Err(err) => return Err(err.into()),
    };
    if bytes.len() > 65536 {
        return Err("oversized preview observation".into());
    }
    Ok(Json::parse(&bytes)?)
}

pub(super) fn measure(metric: &Metric, visit: &Json) -> Result<Json, Error> {
    if visit.is_null() {
        return Ok(object([("failure", Json::string("missing"))]));
    }
    let t = task(metric)?;
    let ctx = metric.name;
    let fields = require_object(visit, ctx)?;
    reject_unknown_keys(
        fields,
        ctx,
        &[
            "platform",
            "isolation",
            "clean_machine_qualification",
            "walkthrough_manifest_sha256",
            "executable_sha256",
            "commands",
            "owner_actions",
            "newcomer_actions",
            "verified_pages",
            "ci_scripted_duration_ms",
            "checks_completed",
        ],
    )?;
    if require_str(fields, "platform", ctx)? != OS
        || require_str(fields, "isolation", ctx)? != "fresh_account_directories"
        || require_str(fields, "clean_machine_qualification", ctx)? != "pending"
        || require_str(fields, "walkthrough_manifest_sha256", ctx)? != sha256_hex(MANIFEST)
    {
        return Err("invalid preview conditions or task hash".into());
    }
    require_sha256_hex(fields, "executable_sha256", ctx)?;
    require_u64(fields, "ci_scripted_duration_ms", ctx)?;
    let commands = require_field(fields, "commands", ctx)?;
    let (mut newcomer, mut owner) = (0, 0);
    for step in require_array(commands, ctx)? {
        let step = require_object(step, ctx)?;
        reject_unknown_keys(step, ctx, &["actor", "argv", "peer_requests"])?;
        let argv = require_array(require_field(step, "argv", ctx)?, ctx)?;
        let calls = require_field(step, "peer_requests", ctx)?;
        if !calls.is_null() && calls.as_u64().is_none() {
            return Err("invalid peer request count".into());
        }
        let cost = if argv.first().and_then(Json::as_str) == Some("copy") {
            (argv.len() - 1) as u64
        } else {
            1
        };
        match require_str(step, "actor", ctx)? {
            OWNER => owner += cost,
            VISITOR => newcomer += cost,
            _ => return Err("invalid preview actor".into()),
        }
    }
    if require_u64(fields, "owner_actions", ctx)? != owner
        || require_u64(fields, "newcomer_actions", ctx)? != newcomer
    {
        return Err("inconsistent observed action count".into());
    }
    let completed = require_bool(fields, "checks_completed", ctx)?;
    let verified = require_u64(fields, "verified_pages", ctx)?;
    if !completed || verified != t.verified || commands != &t.commands() {
        return Ok(object([("failure", Json::string("failed"))]));
    }
    Ok(object([
        (
            "raw",
            Json::uint(if t.actor == OWNER { owner } else { newcomer }),
        ),
        ("checked", Json::uint(1)),
        ("eligible", Json::uint(1)),
        ("completed", Json::uint(1)),
        ("trace_fingerprint", Json::Null),
        (
            "safety",
            object([
                ("corrupt_accepted_count", Json::uint(0)),
                ("storage_budget_violations", Json::uint(0)),
                ("pinned_eviction_count", Json::uint(0)),
                ("rule_violations", Json::uint(0)),
            ]),
        ),
    ]))
}
