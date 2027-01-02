//! Record actions at the installation, transfer, spawn and stdin boundaries.
//! Keep terminal bytes in this process. The PR check reuses completed visits;
//! the standalone collector also records the prefix of a failed attempt.

use std::cell::{Cell, RefCell};
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::sync::LazyLock;
use std::time::Instant;

use collective_fs::draft::link::PublicLink;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::task::schema::{
    Action, Actor, Artifact, Capture, Event, Fixture, Manifest, NetworkEvidence, Observation,
    Preconditions, Target, Task, Trace,
};
use super::{Account, task};

const MANIFEST: &[u8] = include_bytes!("../../../../scenarios/walkthrough/day1-public.json");
const TWO: &[u8] = include_bytes!("../../../../scenarios/walkthrough/two-collections.json");
static EXECUTABLE_SHA256: LazyLock<std::io::Result<String>> = LazyLock::new(|| {
    std::fs::read(env!("CARGO_BIN_EXE_collective"))
        .map(|binary| format!("{:x}", Sha256::digest(binary)))
});

#[derive(Default)]
struct Checkpoint {
    requests: Option<usize>,
    check: Option<Value>,
}

pub(super) struct Trial {
    start: Instant,
    trace: RefCell<Trace>,
    checkpoints: RefCell<Vec<Checkpoint>>,
    step: Cell<Option<&'static str>>,
    targets: Vec<Target>,
    verified_pages: Cell<usize>,
    finished: Cell<bool>,
}

impl Trial {
    pub fn new() -> Self {
        Self::start(MANIFEST, "town-v1", None, Vec::new())
    }

    pub fn navigation() -> Self {
        let plan: Manifest = serde_json::from_slice(TWO).unwrap();
        let Task::RealMachine { targets, .. } = plan.task else {
            panic!("expected the two-collection task")
        };
        Self::start(TWO, "two-collections-v1", Some("setup"), targets)
    }

    fn start(
        manifest: &[u8],
        dataset: &str,
        step: Option<&'static str>,
        targets: Vec<Target>,
    ) -> Self {
        Self {
            start: Instant::now(),
            trace: RefCell::new(Trace {
                schema_version: 1,
                source: "installed_preview".into(),
                walkthrough_manifest_sha256: format!("{:x}", Sha256::digest(manifest)),
                platform: std::env::consts::OS.into(),
                ci_scripted_duration_ms: None,
                preconditions: Preconditions {
                    newcomer: "clean_account".into(),
                    owner: "separate_account".into(),
                    remote_setup: Fixture {
                        target: Actor::Owner,
                        dataset: dataset.into(),
                    },
                },
                phases: vec![Capture {
                    network: NetworkEvidence::Loopback,
                    events: Vec::new(),
                }],
            }),
            checkpoints: RefCell::default(),
            step: Cell::new(step),
            targets,
            verified_pages: Cell::default(),
            finished: Cell::new(false),
        }
    }

    pub fn step(&self, name: &'static str) {
        assert!(self.step.replace(Some(name)).is_some());
    }

    pub fn target(&self, path: &str) -> &Target {
        self.targets.iter().find(|t| t.path == path).unwrap()
    }

    pub fn account(&self, label: &str, actor: Actor) -> Account<'_> {
        let mut account = Account::new(label);
        account.trial = Some((self, actor));
        account
    }

    pub fn record(&self, actor: Actor, id: &str, action: Action) {
        if !self.finished.get() {
            self.trace.borrow_mut().phases[0].events.push(Event {
                id: self.step.get().unwrap_or(id).into(),
                actor,
                action,
                observation: Observation::Complete,
            });
            self.checkpoints.borrow_mut().push(Checkpoint::default());
        }
    }

    pub fn observe(&self, observation: Observation) {
        self.trace.borrow_mut().phases[0]
            .events
            .last_mut()
            .unwrap()
            .observation = observation;
    }

    pub fn terminal(&self, out: &[u8], err: &str) {
        self.observe(Observation::Terminal {
            stdout_bytes: out.to_vec(),
            stderr: err.into(),
        });
    }

    pub fn verified(&self, out: &[u8], receipt: &str, expected: &str) {
        assert_eq!(out, task::PAGE);
        assert_eq!(receipt, expected);
        self.verified_pages.set(self.verified_pages.get() + 1);
    }

    pub fn requests(&self, actual: usize, expected: usize) {
        let mut checkpoints = self.checkpoints.borrow_mut();
        let calls = &mut checkpoints.last_mut().unwrap().requests;
        assert!(calls.replace(actual).is_none());
        assert_eq!(actual, expected, "unexpected peer calls");
    }

    pub fn checkpoint(&self, calls: [usize; 3], expected: [usize; 3], result: Value) {
        let [town, music, notices] = calls;
        let check = json!({"town": town, "music": music, "notices": notices, "result": result});
        let mut checkpoints = self.checkpoints.borrow_mut();
        let last = checkpoints.last_mut().unwrap();
        assert!(last.check.replace(check).is_none());
        assert!(last.requests.replace(calls.iter().sum()).is_none());
        assert_eq!(
            calls, expected,
            "unexpected calls to town, music or notices"
        );
    }

    pub fn page(&self, path: &str, root: &collective_object::Cid, bytes: &[u8]) -> Value {
        let target = self.target(path);
        assert_eq!(root.to_text(), target.root);
        assert_eq!(bytes, target.stdout_bytes);
        self.verified_pages.set(self.verified_pages.get() + 1);
        json!({"verified": path, "root": root.to_text(), "bytes": bytes.len(),
               "stdout_sha256": format!("{:x}", Sha256::digest(bytes))})
    }

    pub fn first_page(&self) -> Result<Value, String> {
        let report = task::count(MANIFEST, &self.trace.borrow())?;
        if !report["install_to_first_page_steps"].is_null() {
            self.verified_pages.set(1);
        }
        Ok(report)
    }

    // The window ends before auxiliary inspections and fixture cleanup.
    pub fn finish(&self, metric: Option<&str>) {
        assert!(!self.finished.replace(true));
        if let (Some(metric), Some(dir)) = (metric, std::env::var_os("COLLECTIVE_PR_CAPTURE_DIR")) {
            let path = Path::new(&dir).join(format!("{metric}.json"));
            File::create_new(path)
                .and_then(|file| self.write(file))
                .expect("record this walkthrough once for the PR check");
        }
    }

    fn write(&self, mut file: File) -> std::io::Result<()> {
        let trace = self.trace.borrow();
        let events = &trace.phases[0].events;
        let count = |actor| {
            events
                .iter()
                .filter(|event| event.actor == actor)
                .map(|event| event.action.cost())
                .sum::<usize>()
        };
        let commands: Vec<_> = events
            .iter()
            .zip(self.checkpoints.borrow().iter())
            .map(|(event, checkpoint)| {
                let argv = match &event.action {
                    Action::Install { target } => json!(["install", target]),
                    Action::OutOfBandTransfer {
                        transferred_artifacts,
                    } => {
                        let mut argv = vec![json!("copy")];
                        argv.extend(transferred_artifacts.iter().map(|item| json!(item)));
                        Value::Array(argv)
                    }
                    Action::CliCommand { argv } | Action::OpenAndVerify { argv } => json!(argv),
                    Action::PromptResponse { prompt, answer } => json!([prompt, answer]),
                    _ => unreachable!("only installed preview actions"),
                };
                let mut command = json!({
                    "actor": event.actor, "argv": argv, "peer_requests": checkpoint.requests
                });
                if self.step.get().is_some() {
                    command["step"] = json!(event.id);
                    command["check"] = json!(checkpoint.check);
                }
                command
            })
            .collect();
        let elapsed = self.start.elapsed().as_millis();
        let executable_sha256 = EXECUTABLE_SHA256.as_ref().map_err(std::io::Error::other)?;
        let record = json!({
            "platform": trace.platform,
            "isolation": "fresh_account_directories",
            "clean_machine_qualification": "pending",
            "walkthrough_manifest_sha256": trace.walkthrough_manifest_sha256,
            "executable_sha256": executable_sha256,
            "commands": commands,
            "newcomer_actions": count(Actor::Newcomer),
            "owner_actions": count(Actor::Owner),
            "verified_pages": self.verified_pages.get(),
            "ci_scripted_duration_ms": elapsed,
            "checks_completed": self.finished.get() && !std::thread::panicking(),
        });
        write!(file, "{record}")
    }
}

impl Drop for Trial {
    fn drop(&mut self) {
        if let Some(path) = std::env::var_os("COLLECTIVE_WALKTHROUGH_REPORT")
            && let Err(error) = File::create_new(path).and_then(|file| self.write(file))
        {
            eprintln!("cannot save walkthrough observations: {error}");
        }
    }
}

impl Account<'_> {
    pub(super) fn argument(&self, arg: &str) -> String {
        if !arg.starts_with("collective://") {
            return arg.into();
        }
        let link: PublicLink = arg.parse().expect("expected a draft public link");
        if self.trial.is_some_and(|(t, _)| t.step.get().is_some()) {
            assert!(matches!(
                link.name(),
                "town" | "music" | "extra" | "notices"
            ));
            format!("@{}_link", link.name())
        } else {
            assert_eq!(link.name(), "town");
            "@public_link".into()
        }
    }

    pub(super) fn record(&self, id: &str, action: Action) {
        if let Some((trial, actor)) = self.trial {
            trial.record(actor, id, action);
        }
    }

    pub(super) fn copy_link(&self, link: &str) -> String {
        self.record(
            "copy-link",
            Action::OutOfBandTransfer {
                transferred_artifacts: vec![Artifact::PublicLink],
            },
        );
        link.to_owned()
    }

    pub(super) fn copy_path(&self, path: &str) -> String {
        self.record(
            "copy-path",
            Action::OutOfBandTransfer {
                transferred_artifacts: vec![Artifact::PagePath],
            },
        );
        path.to_owned()
    }
}
