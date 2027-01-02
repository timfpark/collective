//! D8 public preview. Only `observe` runs code, and only a named
//! workspace test. The command lists below are expectations, never a script.

mod navigation;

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
pub(super) const TWO: &str = "two-collections-v1";
pub(super) const TWO_MANIFEST: &[u8] =
    include_bytes!("../../../../../scenarios/walkthrough/two-collections.json");
pub(super) const TWO_STEPS: &[&str] = &[
    "join-town",
    "join-music",
    "open-town",
    "open-music",
    "find-band",
    "leave-town",
    "check-music",
    "check-notices",
];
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

enum Steps {
    Single(&'static [Step]),
    Two { host: bool, recovery: bool },
}

struct Task {
    metric: &'static str,
    test: &'static str,
    window: &'static str,
    actor: &'static str,
    steps: Steps,
    verified: u64,
}

const TASKS: &[Task] = &[
    Task {
        metric: "install_to_first_page_steps",
        test: "visitor_opens_the_suggested_page_in_four_actions",
        window: "Install to first verified page at the standalone prompt",
        actor: VISITOR,
        steps: Steps::Single(&[
            (VISITOR, "collective join @public_link", Some(1)),
            (VISITOR, "open town/page-07.txt", Some(1)),
        ]),
        verified: 1,
    },
    Task {
        metric: "one_shot_steps",
        test: "one_shot_uses_the_supplied_path_and_keeps_no_session",
        window: "Install to verified one-shot read, including transfer of the path",
        actor: VISITOR,
        steps: Steps::Single(&[
            (VISITOR, "copy page_path", None),
            (VISITOR, "collective open @public_link page-07.txt", Some(2)),
        ]),
        verified: 1,
    },
    Task {
        metric: "browse_steps",
        test: "browsing_stays_reader_only_and_publisher_loss_does_not_delete_a_name",
        window: "Standalone browsing, fault, disconnection, leave and attempted reopen",
        actor: VISITOR,
        steps: Steps::Single(&[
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
        ]),
        verified: 2,
    },
    Task {
        metric: "hosted_reader_steps",
        test: "foreground_host_keeps_the_reader_after_the_join_client_exits",
        window: "Install, explicit host, attached read, leave and confirmed stop",
        actor: VISITOR,
        steps: Steps::Single(&[
            (VISITOR, "collective host", None),
            (VISITOR, "collective status --verbose", None),
            (VISITOR, "collective join @public_link", Some(1)),
            (VISITOR, "collective status", Some(0)),
            (VISITOR, "collective open town/page-07.txt", Some(1)),
            (VISITOR, "collective leave town", None),
            (VISITOR, "collective status --verbose", None),
            (VISITOR, "collective stop", None),
            (VISITOR, "collective status --verbose", Some(0)),
        ]),
        verified: 1,
    },
    Task {
        metric: "sharing_consent_steps",
        test: "host_requires_consent_and_withdraws_the_share_before_stopping",
        window: "Install, decline, confirm, withdraw and stop the foreground host",
        actor: OWNER,
        steps: Steps::Single(&[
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
        ]),
        verified: 0,
    },
    Task {
        metric: "crash_recovery_steps",
        test: "a_crashed_share_needs_explicit_recovery_and_fresh_consent",
        window: "Standalone share through stale-owner probes, recovery, fresh consent and stop",
        actor: OWNER,
        steps: Steps::Single(&[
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
        ]),
        verified: 0,
    },
];

impl Task {
    fn arm(&self) -> Option<&'static str> {
        match self.steps {
            Steps::Single(_) => None,
            Steps::Two { host: true, .. } => Some("foreground_host"),
            Steps::Two { host: false, .. } => Some("standalone_prompt"),
        }
    }

    fn commands(&self) -> Result<Json, Error> {
        let steps = match self.steps {
            Steps::Single(steps) => steps,
            Steps::Two { host, recovery } => return navigation::commands(host, recovery),
        };
        let setup = if self.actor == VISITOR { VISIT } else { &[] };
        Ok(Json::Array(
            setup
                .iter()
                .chain(steps)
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
        ))
    }
}

fn task(metric: &Metric) -> Result<&'static Task, Error> {
    TASKS
        .iter()
        .chain(navigation::TASKS)
        .find(|t| t.metric == metric.name && t.arm() == metric.arm)
        .ok_or_else(|| "unknown preview task".into())
}

pub(super) fn plan(suite: Suite, id: &'static str) -> Result<Plan, Error> {
    let (tasks, family, task, manifest, amendment) = match id {
        ID => (TASKS, "public-preview", TASK, MANIFEST, "adr-0019"),
        TWO => (
            navigation::TASKS,
            "two-collections",
            TWO,
            TWO_MANIFEST,
            "adr-0028",
        ),
        _ => return Err("unknown walkthrough series".into()),
    };
    let environment = match OS {
        "linux" => "linux_isolated_loopback",
        "macos" => "macos_isolated_loopback",
        _ => return Err("public preview requires Linux or macOS".into()),
    };
    let schedule = Json::Array(
        tasks
            .iter()
            .map(|t| {
                Ok(object([
                    ("test", Json::string(t.test)),
                    ("commands", t.commands()?),
                    ("verified_pages", Json::uint(t.verified)),
                ]))
            })
            .collect::<Result<_, Error>>()?,
    );
    let mut metrics = Vec::new();
    for t in tasks {
        metrics.push(Metric {
            dimension: "ease_of_use",
            name: t.metric,
            source: Source::Physical(environment),
            cohort: Some(t.actor),
            arm: t.arm(),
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
            rebaseline_id: id,
            amendment: Some(amendment),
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
            arm: None,
            window: if id == TWO {
                "Separate uncoached two-collection trials by prompt and order; no first-page timing"
            } else {
                metrics[0].window
            },
            unit,
            direction,
            percentile,
            exclusions: None,
            trial_ids: &[],
            schedule: if id == TWO && name == "human_ttfp_p50_s" {
                Schedule::Unsupported("not_first_page")
            } else {
                Schedule::NotScheduled("human_trial_not_scheduled")
            },
            ..metrics[0].clone()
        });
    }
    Ok(Plan {
        id,
        family,
        owner: "cli",
        task,
        suite,
        seed_set: "none",
        seeds: &[],
        simulator: "none",
        workload_sha256: sha256_hex(manifest),
        inputs: [
            ("walkthrough_manifest", sha256_hex(manifest)),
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
    let mut visit = read_visit(metric, &path)?;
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
        read_visit(metric, &dir.join(format!("{}.json", metric.name)))
    })
}

fn read_visit(metric: &Metric, path: &Path) -> Result<Json, Error> {
    let mut bytes = String::new();
    match File::open(path) {
        Ok(file) => file.take(65537).read_to_string(&mut bytes)?,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Json::Null),
        Err(err) => return Err(err.into()),
    };
    if bytes.len() > 65536 {
        return Err("oversized preview observation".into());
    }
    let mut visit = Json::parse(&bytes)?;
    if metric.rebaseline_id == TWO
        && let Json::Object(fields) = &mut visit
    {
        let commands = require_field(fields, "commands", TWO)?;
        fields.insert("navigation".into(), navigation::summary(commands)?);
    }
    Ok(visit)
}

fn action_cost(argv: &[Json]) -> u64 {
    if argv.first().and_then(Json::as_str) == Some("copy") {
        (argv.len() - 1) as u64
    } else {
        1
    }
}

pub(super) fn measure(metric: &Metric, visit: &Json) -> Result<Json, Error> {
    if visit.is_null() {
        return Ok(object([("failure", Json::string("missing"))]));
    }
    let t = task(metric)?;
    let ctx = metric.name;
    let fields = require_object(visit, ctx)?;
    let two = metric.rebaseline_id == TWO;
    let manifest = if two { TWO_MANIFEST } else { MANIFEST };
    let mut keys = vec![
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
    ];
    let mut step_keys = vec!["actor", "argv", "peer_requests"];
    if two {
        keys.push("navigation");
        step_keys.extend(["step", "check"]);
    }
    reject_unknown_keys(fields, ctx, &keys)?;
    if require_str(fields, "platform", ctx)? != OS
        || require_str(fields, "isolation", ctx)? != "fresh_account_directories"
        || require_str(fields, "clean_machine_qualification", ctx)? != "pending"
        || require_str(fields, "walkthrough_manifest_sha256", ctx)? != sha256_hex(manifest)
    {
        return Err("invalid preview conditions or task hash".into());
    }
    require_sha256_hex(fields, "executable_sha256", ctx)?;
    require_u64(fields, "ci_scripted_duration_ms", ctx)?;
    let commands = require_field(fields, "commands", ctx)?;
    if two && require_field(fields, "navigation", ctx)? != &navigation::summary(commands)? {
        return Err("inconsistent navigation breakdown".into());
    }
    let (mut newcomer, mut owner) = (0, 0);
    for step in require_array(commands, ctx)? {
        let step = require_object(step, ctx)?;
        reject_unknown_keys(step, ctx, &step_keys)?;
        let argv = require_array(require_field(step, "argv", ctx)?, ctx)?;
        let calls = require_field(step, "peer_requests", ctx)?;
        if !calls.is_null() && calls.as_u64().is_none() {
            return Err("invalid peer request count".into());
        }
        let cost = action_cost(argv);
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
    if !completed || verified != t.verified || commands != &t.commands()? {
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

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use crate::compare::product::report::{Outcome, Report};
    use crate::compare::product::tests::{edit, run, visit_fixture};
    use crate::compare::product::{Case, trials};

    fn capture(commands: Json, verified: u64, completed: bool) -> Json {
        let Json::Object(mut visit) = visit_fixture() else {
            panic!()
        };
        // Each transfer in this fixture carries exactly one value.
        for actor in [OWNER, VISITOR] {
            let count = commands
                .as_array()
                .unwrap()
                .iter()
                .filter(|c| c.as_object().unwrap()["actor"].as_str() == Some(actor))
                .count();
            visit.insert(format!("{actor}_actions"), Json::uint(count as u64));
        }
        visit.insert(
            "walkthrough_manifest_sha256".into(),
            Json::string(sha256_hex(TWO_MANIFEST)),
        );
        visit.insert("navigation".into(), navigation::summary(&commands).unwrap());
        visit.insert("commands".into(), commands);
        visit.insert("checks_completed".into(), Json::Bool(completed));
        visit.insert("verified_pages".into(), Json::uint(verified));
        Json::Object(visit)
    }

    #[test]
    fn two_collections_rechecks_the_correct_root_local_reset_and_surviving_grant() {
        let mut plan = Case::TwoCollectionsV1.plan(Suite::PrSmoke).unwrap();
        plan.metrics.retain(|m| {
            m.arm == Some("standalone_prompt") && m.name == "navigation_steps"
                || matches!(m.source, Source::Human(_))
        });
        plan.observe = |_, _, _| Ok(capture(navigation::commands(false, false)?, 7, true));
        let text = run(&plan, false).canonical().unwrap();
        let report = Report::parse(&plan, &text).unwrap();
        report.check().unwrap();
        assert_eq!(
            report.rows[0].summary.as_ref().unwrap().median.numerator,
            30
        );
        assert!(report.rows[1..].iter().all(|row| row.summary.is_none()));
        let mut form = trials::template(TWO).unwrap();
        assert_eq!(
            edit(&mut form, "protocol.walkthrough_manifest_sha256").as_str(),
            Some(plan.workload_sha256.as_str())
        );
        assert_eq!(
            edit(&mut form, "protocol.guide_sha256").as_str(),
            Some(plan.inputs["instructions"].as_str())
        );
        let mut doc = Json::parse(&text).unwrap();
        let visit = edit(&mut doc, "rows.0.observations.0.walkthrough");
        assert_eq!(
            edit(visit, "navigation.wrong_root_attempts").as_u64(),
            Some(2)
        );
        assert!(edit(visit, "navigation.human_comprehension").is_null());
        let music = edit(visit, "commands")
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|cmd| cmd.as_object()?["check"].as_object()?["result"].as_object())
            .find(|result| result.get("joined").and_then(Json::as_str) == Some("music"))
            .unwrap()["root"]
            .clone();
        for (command, field, replacement) in [
            ("open town/music/page-07.txt", "check.result.root", music),
            (
                "open town/page-07.txt",
                "check.result.stdout_sha256",
                Json::string("0".repeat(64)),
            ),
            ("cd /", "check.music", Json::uint(1)),
            (
                "collective status --verbose",
                "check.result.listeners",
                Json::uint(0),
            ),
            ("collective ls", "peer_requests", Json::uint(1)),
        ] {
            let mut forged = doc.clone();
            let Json::Array(commands) =
                edit(&mut forged, "rows.0.observations.0.walkthrough.commands")
            else {
                panic!()
            };
            let argv = Json::Array(command.split_ascii_whitespace().map(Json::string).collect());
            let saved = commands
                .iter_mut()
                .find(|c| c.as_object().unwrap()["argv"] == argv)
                .unwrap();
            *edit(saved, field) = replacement;
            assert!(
                Report::parse(&plan, &forged.to_canonical_pretty().unwrap()).is_err(),
                "{command}"
            );
        }
    }

    #[test]
    fn two_collections_never_scores_a_recovery_cut_short_after_a_failed_join() {
        let mut plan = Case::TwoCollectionsV1.plan(Suite::Nightly).unwrap();
        plan.metrics
            .retain(|m| m.arm == Some("foreground_host") && m.name == "navigation_recovery_steps");
        plan.observe = |_, _, _| {
            let Json::Array(mut commands) = navigation::commands(true, true)? else {
                panic!()
            };
            let failed = commands
                .iter()
                .position(|cmd| {
                    cmd.as_object().unwrap()["argv"]
                        .as_array()
                        .unwrap()
                        .last()
                        .unwrap()
                        .as_str()
                        == Some("@extra_link")
                })
                .unwrap();
            commands.truncate(failed + 1);
            Ok(capture(Json::Array(commands), 0, false))
        };
        let text = run(&plan, false).canonical().unwrap();
        let report = Report::parse(&plan, &text).unwrap();
        assert!(report.check().is_err());
        assert_eq!(report.rows[0].outcome, Outcome::Failed);
        let mut doc = Json::parse(&text).unwrap();
        let row = edit(&mut doc, "rows.0");
        assert_eq!(edit(row, "totals.failed_attempts").as_u64(), Some(1));
        assert!(edit(row, "observations.0.value").is_null());
        let nav = edit(row, "observations.0.walkthrough.navigation");
        assert_eq!(
            edit(nav, "by_step.failed-join.newcomer_actions").as_u64(),
            Some(3)
        );
        assert_eq!(edit(nav, "failure_steps").as_array().unwrap().len(), 2);
        assert_eq!(edit(nav, "recovery_steps").as_array().unwrap().len(), 1);
    }
}
