//! Offline human companion to the D8 rows. One closed record covers one
//! build, task, platform and arm. Never schedule a trial or publish its rows.

use std::collections::{BTreeMap, BTreeSet};

use super::report::{Outcome, is_git_id};
use super::{Error, Json, object, preview, sha256_hex};
use crate::compare::json_helpers::{
    reject_unknown_keys, require_array, require_bool, require_field, require_object,
    require_sha256_hex, require_str, require_u64,
};
use crate::scorecard::{RatioPair, nearest_rank_index};
use preview::TWO;

const LOCAL: &str = "local-editions-v1";
const DAY1_CAP: u64 = 900;
const TOPICS: [&str; 4] = ["source", "consent", "persistence", "copy_status"];

struct Study {
    task: &'static str,
    manifest: &'static [u8],
    steps: &'static [&'static str],
}

impl Study {
    fn lookup(task: &str) -> Result<Self, Error> {
        Ok(match task {
            preview::TASK => Self {
                task: preview::TASK,
                manifest: preview::MANIFEST,
                steps: &["install", "copy-link", "join", "open"],
            },
            TWO => Self {
                task: TWO,
                manifest: preview::TWO_MANIFEST,
                steps: preview::TWO_STEPS,
            },
            LOCAL => Self {
                task: LOCAL,
                manifest: include_bytes!(
                    "../../../../../scenarios/walkthrough/local-editions.json"
                ),
                steps: &[
                    "save",
                    "correct",
                    "restart",
                    "read-both",
                    "share",
                    "withdraw",
                ],
            },
            _ => return Err("unknown trial task or version".into()),
        })
    }

    fn protocol(&self) -> Json {
        object([
            ("task", Json::string(self.task)),
            ("rubric", Json::string("adr-0008-v1")),
            ("help_policy", Json::string("published_guide_only")),
            (
                "walkthrough_manifest_sha256",
                Json::string(sha256_hex(self.manifest)),
            ),
            (
                "guide_sha256",
                if self.task == LOCAL {
                    Json::Null
                } else {
                    Json::string(sha256_hex(preview::GUIDE))
                },
            ),
        ])
    }
}

pub(super) fn template(task: &str) -> Result<Json, Error> {
    let study = Study::lookup(task)?;
    let steps = study
        .steps
        .iter()
        .map(|&id| (id.to_owned(), Json::Array(vec![])))
        .collect();
    let trial = object([
        ("trial_id", Json::uint(1)),
        ("first_time", Json::Null),
        ("clean_account", Json::Null),
        ("elapsed_s", Json::Null),
        ("completed", Json::Null),
        ("steps", Json::Object(steps)),
        (
            "comprehension",
            object(TOPICS.map(|topic| (topic, Json::Null))),
        ),
    ]);
    Ok(object([
        ("schema_version", Json::uint(1)),
        ("source", Json::string("human")),
        ("protocol", study.protocol()),
        ("git_commit", Json::Null),
        ("executable_sha256", Json::Null),
        ("platform", Json::Null),
        ("arm", Json::Null),
        (
            "cap_s",
            Json::opt_uint((task == preview::TASK).then_some(DAY1_CAP)),
        ),
        ("attempts_started", Json::Null),
        ("trials", Json::Array(vec![trial])),
    ]))
}

// Unknown keys and parser diagnostics may themselves contain private text.
fn fields<'a>(
    value: &'a Json,
    ctx: &str,
    keys: &[&str],
) -> Result<&'a BTreeMap<String, Json>, Error> {
    let fields = require_object(value, ctx)?;
    reject_unknown_keys(fields, ctx, keys).map_err(|_| format!("{ctx}: unexpected field"))?;
    Ok(fields)
}

#[derive(Default)]
struct Counts {
    actions: u64,
    errors: u64,
    wrong_root_attempts: u64,
    recoveries: u64,
    help_requests: u64,
    interventions: u64,
}

impl Counts {
    fn step(events: &Json, task: &str) -> Result<Self, Error> {
        let mut counts = Self::default();
        for event in require_array(events, "step")? {
            match event.as_str() {
                Some("action") => counts.actions += 1,
                Some("error") => {
                    counts.actions += 1;
                    counts.errors += 1;
                }
                Some("wrong_root") if task == TWO => {
                    counts.actions += 1;
                    counts.errors += 1;
                    counts.wrong_root_attempts += 1;
                }
                Some("recovery") if counts.recoveries < counts.errors => {
                    counts.actions += 1;
                    counts.recoveries += 1;
                }
                Some("help_request") => counts.help_requests += 1,
                Some("intervention") => counts.interventions += 1,
                _ => return Err("unknown step event or recovery without an error".into()),
            }
        }
        Ok(counts)
    }

    fn add(&mut self, step: &Self) {
        self.actions += step.actions;
        self.errors += step.errors;
        self.wrong_root_attempts += step.wrong_root_attempts;
        self.recoveries += step.recoveries;
        self.help_requests += step.help_requests;
        self.interventions += step.interventions;
    }

    fn json(&self, task: &str) -> Json {
        let mut counts = object([
            ("actions", Json::uint(self.actions)),
            ("errors", Json::uint(self.errors)),
            ("recoveries", Json::uint(self.recoveries)),
            ("help_requests", Json::uint(self.help_requests)),
            ("interventions", Json::uint(self.interventions)),
        ]);
        if task == TWO
            && let Json::Object(fields) = &mut counts
        {
            fields.insert(
                "wrong_root_attempts".into(),
                Json::uint(self.wrong_root_attempts),
            );
        }
        counts
    }
}

#[derive(Default)]
struct Cohort {
    ids: BTreeSet<u64>,
    clean_first_time: u64,
    assisted: u64,
    timeouts: u64,
    unassisted_times: Vec<u64>,
    totals: Counts,
    steps: BTreeMap<&'static str, Counts>,
    answers: BTreeMap<&'static str, (u64, u64)>,
}

impl Cohort {
    fn record(&mut self, trial: &Json, study: &Study, started: u64, cap: u64) -> Result<(), Error> {
        let row = fields(
            trial,
            "trial",
            &[
                "trial_id",
                "first_time",
                "clean_account",
                "completed",
                "elapsed_s",
                "steps",
                "comprehension",
            ],
        )?;
        let id = require_u64(row, "trial_id", "trial")?;
        if !(1..=started).contains(&id) || !self.ids.insert(id) {
            return Err("duplicate or out-of-range trial ID".into());
        }
        let first = require_bool(row, "first_time", "trial")?;
        let clean = require_bool(row, "clean_account", "trial")?;
        let completed = require_bool(row, "completed", "trial")?;
        let elapsed = require_u64(row, "elapsed_s", "trial")?;
        if !(1..=cap).contains(&elapsed) {
            return Err("expected observed seconds through the trial cap".into());
        }
        self.clean_first_time += u64::from(first && clean);
        self.timeouts += u64::from(!completed && elapsed == cap);

        let steps = fields(require_field(row, "steps", "trial")?, "steps", study.steps)?;
        let mut assisted = false;
        let mut all_steps = true;
        for (&id, counts) in &mut self.steps {
            let step = Counts::step(require_field(steps, id, "steps")?, study.task)?;
            all_steps &= step.actions > step.errors;
            assisted |= step.interventions > 0;
            counts.add(&step);
            self.totals.add(&step);
        }
        self.assisted += u64::from(assisted);
        if completed && !assisted {
            if !all_steps {
                return Err("unassisted completion requires every task step".into());
            }
            self.unassisted_times.push(elapsed);
        }

        let answers = fields(
            require_field(row, "comprehension", "trial")?,
            "comprehension",
            &TOPICS,
        )?;
        for (&topic, (correct, incorrect)) in &mut self.answers {
            match require_field(answers, topic, "comprehension")? {
                Json::Bool(true) => *correct += 1,
                Json::Bool(false) => *incorrect += 1,
                Json::Null => {}
                _ => return Err("comprehension must be true, false or null".into()),
            }
        }
        Ok(())
    }

    fn summary(mut self, study: &Study, source: &str) -> Json {
        let attempts = self.ids.len() as u64;
        let completions = self.unassisted_times.len() as u64;
        let cohort = if attempts == 0 {
            "empty"
        } else if study.task != preview::TASK {
            "separate_study"
        } else if self.clean_first_time != attempts {
            "unclean_or_returning"
        } else if attempts < 5 {
            "insufficient_cohort"
        } else if source == "synthetic" {
            "synthetic"
        } else {
            "eligible_for_review"
        };
        let (p50, outcome) = if study.task != preview::TASK {
            (None, Outcome::Unsupported("not_first_page"))
        } else if attempts == 0 {
            (None, Outcome::Unmeasurable)
        } else {
            // Every other attempt sorts strictly after the cap, not at its
            // observed stopping time. Select the rank over *all* starts.
            self.unassisted_times.sort_unstable();
            let rank = nearest_rank_index(self.ids.len(), 50);
            match self.unassisted_times.get(rank) {
                Some(&seconds) => (Some(seconds), Outcome::Measured),
                None => (None, Outcome::Censored),
            }
        };
        let answers = TOPICS.map(|topic| {
            let (correct, incorrect) = self.answers[topic];
            (
                topic,
                object([
                    ("correct", Json::uint(correct)),
                    ("incorrect", Json::uint(incorrect)),
                    ("not_asked", Json::uint(attempts - correct - incorrect)),
                ]),
            )
        });
        object([
            ("cohort_status", Json::string(cohort)),
            ("attempts", Json::uint(attempts)),
            (
                "clean_first_time_attempts",
                Json::uint(self.clean_first_time),
            ),
            ("unassisted_completions", Json::uint(completions)),
            ("assisted_attempts", Json::uint(self.assisted)),
            ("incomplete_attempts", Json::uint(attempts - completions)),
            ("timeouts", Json::uint(self.timeouts)),
            (
                "human_completion_rate",
                Json::opt_float(RatioPair::new(completions, attempts).as_f64()),
            ),
            ("human_ttfp_p50_s", Json::opt_uint(p50)),
            ("p50_outcome", Json::string(outcome.label())),
            (
                "p50_reason",
                outcome.reason().map_or(Json::Null, Json::string),
            ),
            ("totals", self.totals.json(study.task)),
            (
                "by_step",
                Json::Object(
                    self.steps
                        .into_iter()
                        .map(|(k, v)| (k.to_owned(), v.json(study.task)))
                        .collect(),
                ),
            ),
            ("comprehension", object(answers)),
        ])
    }
}

pub(super) fn summarize(input: &str) -> Result<Json, Error> {
    let doc = Json::parse(input).map_err(|_| "invalid trial JSON or duplicate key")?;
    let root = fields(
        &doc,
        "record",
        &[
            "schema_version",
            "source",
            "protocol",
            "git_commit",
            "executable_sha256",
            "platform",
            "arm",
            "cap_s",
            "attempts_started",
            "trials",
        ],
    )?;
    let source = require_str(root, "source", "record")?;
    if require_u64(root, "schema_version", "record")? != 1
        || !matches!(source, "human" | "synthetic")
    {
        return Err("expected a v1 timed human trial record or synthetic fixture".into());
    }
    let protocol = require_field(root, "protocol", "record")?;
    let study = Study::lookup(require_str(
        require_object(protocol, "protocol")?,
        "task",
        "protocol",
    )?)?;
    if protocol != &study.protocol() {
        return Err("wrong task manifest, guide, rubric or help policy".into());
    }
    if study.task == LOCAL {
        return Err("local editions are not supported; template only".into());
    }
    let commit = require_str(root, "git_commit", "record")?;
    let executable = require_sha256_hex(root, "executable_sha256", "record")?;
    let platform = require_str(root, "platform", "record")?;
    if !is_git_id(commit) || !matches!(platform, "linux" | "macos") {
        return Err("expected a full clean build revision and supported platform".into());
    }
    let cap = require_u64(root, "cap_s", "record")?;
    let arm = require_field(root, "arm", "record")?;
    if study.task == preview::TASK {
        if cap != DAY1_CAP || !arm.is_null() {
            return Err("Day 1 requires 900 seconds and no navigation arm".into());
        }
    } else if cap == 0
        || !matches!(
            arm.as_str(),
            Some("alias_first" | "alias_second" | "navigable_first" | "navigable_second")
        )
    {
        return Err("specify one navigation arm and its positive cap".into());
    }
    let started = require_u64(root, "attempts_started", "record")?;
    let trials = require_array(require_field(root, "trials", "record")?, "trials")?;
    if trials.len() as u64 != started {
        return Err("include exactly one trial for every start".into());
    }
    let mut cohort = Cohort {
        answers: TOPICS.map(|topic| (topic, (0, 0))).into(),
        steps: study
            .steps
            .iter()
            .map(|&id| (id, Counts::default()))
            .collect(),
        ..Cohort::default()
    };
    for trial in trials {
        cohort.record(trial, &study, started, cap)?;
    }
    Ok(object([
        ("schema_version", Json::uint(1)),
        ("report_kind", Json::string("human_trial_summary")),
        ("dimension", Json::string("ease_of_use")),
        ("qualification", Json::string("advisory")),
        ("status", Json::string("not_yet_active")),
        ("source", Json::string(source)),
        (
            "product_evidence_case",
            match study.task {
                preview::TASK => Json::string(preview::ID),
                TWO => Json::string(TWO),
                _ => Json::Null,
            },
        ),
        ("protocol", study.protocol()),
        ("git_commit", Json::string(commit)),
        ("executable_sha256", Json::string(executable)),
        ("platform", Json::string(platform)),
        ("arm", arm.clone()),
        ("cap_s", Json::uint(cap)),
        ("summary", cohort.summary(&study, source)),
    ]))
}
