//! ADR 0011 walkthrough v1, amended for the standalone reader (ADR 0019).
//! The trace is independent of the plan. Neither input supplies executable code.

pub(super) mod schema;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_object::FormatPolicy;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use schema::{
    Action, Actor, Artifact, Event, Expect, Manifest, Network, NetworkEvidence, Observation,
    Target, Task, Trace,
};

pub const PAGE: &[u8] = b"1890\n";
pub const OTHER: &[u8] = b"unrelated";
const PATH: &str = "town/page-07.txt";
pub(super) const DIRECT: &str = "DRAFT PUBLIC | Network: Direct (loopback only; not anonymous)";
pub(super) const CACHE: &str = "DRAFT PUBLIC | Local cache; 0 peer requests";
pub(super) const ROOT_PROMPT: &str = "[/] reader> ";

pub(super) fn town_root() -> Result<String, &'static str> {
    let snapshot = build_snapshot(
        &[
            SnapshotEntry::File {
                path: "page-07.txt",
                bytes: PAGE,
            },
            SnapshotEntry::File {
                path: "archive/other.txt",
                bytes: OTHER,
            },
        ],
        SnapshotLimits {
            max_entries: 3,
            max_content_bytes: (PAGE.len() + OTHER.len()) as u64,
        },
        FormatPolicy::AllowDraft,
    )
    .map_err(|_| "cannot build the public town fixture")?;
    Ok(snapshot.root().cid().to_text())
}

fn parse<T: DeserializeOwned + Serialize>(bytes: &[u8], input: &str) -> Result<T, String> {
    // Deserialize directly to reject duplicate fields. The shape check also
    // rules out positional arrays for structs and omitted nullable fields.
    let invalid = |e: serde_json::Error| {
        format!(
            "invalid {input} at line {}, column {}",
            e.line(),
            e.column()
        )
    };
    let parsed: T = serde_json::from_slice(bytes).map_err(invalid)?;
    let original: Value = serde_json::from_slice(bytes).map_err(invalid)?;
    if serde_json::to_value(&parsed).map_err(invalid)? != original {
        return Err(format!("invalid {input} shape or missing field"));
    }
    Ok(parsed)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Progress {
    Start,
    OwnerInstalled,
    AwaitConsent,
    Available,
    Installed,
    LinkCopied,
    Reading,
    Verified,
    Failed(Expect),
}

impl Progress {
    /// Allowlist whole invocations, including who can perform them and where.
    /// `@public_link` names the one transferred artifact, not a template.
    fn advance(
        self,
        event: &Event,
        expect: Expect,
        network: &Network,
    ) -> Result<Self, &'static str> {
        use Action::*;
        use Actor::*;
        use Progress::*;

        let next = match (self, event.actor, &event.action, expect) {
            (Start, Owner, Install { target }, Expect::Complete) if target == "collective" => {
                OwnerInstalled
            }
            (OwnerInstalled, Owner, CliCommand { argv }, Expect::SharePrompt)
                if argv == &["collective", "serve", "./town"] =>
            {
                AwaitConsent
            }
            (AwaitConsent, Owner, PromptResponse { prompt, answer }, Expect::PublicLink)
                if prompt == "share" && answer == "y" =>
            {
                Available
            }
            (Available, Newcomer, Install { target }, Expect::Complete)
                if target == "collective" =>
            {
                Installed
            }
            (
                Installed | LinkCopied,
                Newcomer,
                OutOfBandTransfer {
                    transferred_artifacts,
                },
                Expect::Complete,
            ) => {
                if transferred_artifacts.is_empty() {
                    return Err("empty artifact transfer");
                }
                if transferred_artifacts.contains(&Artifact::PublicLink) {
                    LinkCopied
                } else {
                    self
                }
            }
            (LinkCopied, Newcomer, CliCommand { argv }, Expect::Joined)
                if argv == &["collective", "join", "@public_link"] =>
            {
                Reading
            }
            (Reading, Newcomer, OpenAndVerify { argv }, Expect::Verified)
                if *network == Network::Loopback && argv == &["open", PATH] =>
            {
                Verified
            }
            (Reading, Newcomer, OpenAndVerify { argv }, Expect::NameAbsent)
                if argv == &["open", "town/absent.txt"] =>
            {
                Failed(expect)
            }
            (Reading, Newcomer, OpenAndVerify { argv }, Expect::IntegrityFailure)
                if *network == Network::Loopback && argv == &["open", PATH] =>
            {
                Failed(expect)
            }
            (Reading, Newcomer, CliCommand { argv }, Expect::Listing)
                if argv == &["ls", "town"] =>
            {
                Reading
            }
            (Available, Newcomer, SetupOrMount { task }, Expect::Complete)
                if task == "create_install_directory" =>
            {
                self
            }
            (Available, Newcomer, PromptResponse { prompt, answer }, Expect::Complete)
                if prompt == "installer" && answer == "y" =>
            {
                self
            }
            (Available, Newcomer, Manual { task }, Expect::Complete)
                if task == "locate_download" =>
            {
                self
            }
            (Available, Newcomer, OpenFile { target }, Expect::Complete)
                if target == "quickstart" =>
            {
                self
            }
            (Installed | LinkCopied, Newcomer, ConfigEdit { setting }, Expect::Complete)
                if setting == "add_install_directory_to_path" =>
            {
                self
            }
            (Installed | LinkCopied, Newcomer, CliCommand { argv }, Expect::Complete)
                if argv == &["collective", "--version"] =>
            {
                self
            }
            _ => return Err("unexpected actor, action, arguments, order or expectation"),
        };
        Ok(next)
    }
}

impl Expect {
    fn check(self, observed: &Observation, target: &Target) -> Result<(), &'static str> {
        let root = &target.root;
        let (bytes, receipt): (&[u8], String) = match self {
            Self::Complete if matches!(observed, Observation::Complete) => return Ok(()),
            Self::SharePrompt if matches!(observed, Observation::SharePrompt) => return Ok(()),
            Self::PublicLink if matches!(observed, Observation::PublicLink { root: cid } if cid == root) =>
            {
                return Ok(());
            }
            Self::Joined => (
                &[],
                format!(
                    "Joined town at {root} (root verified).\nTry: open {PATH}\n\
                     Standalone reader. To close it: 'leave town'. More: 'help'.\n\
                     {DIRECT} | Donated: 0 B\nNo listener. Sharing nothing.\n{ROOT_PROMPT}"
                ),
            ),
            Self::Verified => (
                &target.stdout_bytes,
                format!(
                    "VERIFIED {PATH} against {root} ({} B)\n{DIRECT} | Standalone reader\n{ROOT_PROMPT}",
                    target.stdout_bytes.len()
                ),
            ),
            Self::Listing => (
                b"archive/\npage-07.txt\n",
                format!("{CACHE}\n{ROOT_PROMPT}"),
            ),
            Self::NameAbsent => (
                &[],
                format!(
                    "No such name in the verified directory. List it with 'ls' and check spelling and case. (exit 3)\n\
                     Edition: {root}\n{CACHE}\n{ROOT_PROMPT}"
                ),
            ),
            Self::IntegrityFailure => (
                &[],
                format!(
                    "Integrity failure: peer bytes did not match the CID; discarded. Check the source. (exit 6)\n\
                     Edition: {root}\n{DIRECT}\n{ROOT_PROMPT}"
                ),
            ),
            _ => return Err("missing or incorrect action result"),
        };
        let Observation::Terminal {
            stdout_bytes,
            stderr,
        } = observed
        else {
            return Err("missing terminal observation");
        };
        if stdout_bytes != bytes {
            return Err("stdout bytes differ");
        }
        if *stderr != receipt {
            return Err("stderr receipt differs");
        }
        Ok(())
    }
}

impl Action {
    pub fn cost(&self) -> usize {
        match self {
            Self::OutOfBandTransfer {
                transferred_artifacts,
            } => transferred_artifacts.len(),
            _ => 1,
        }
    }
}

pub fn replay(manifest: &[u8], trace: &[u8]) -> Result<Value, String> {
    let trace: Trace = parse(trace, "trace")?;
    if trace.source != "synthetic" {
        return Err("only synthetic traces can be replayed".into());
    }
    count(manifest, &trace)
}

pub(super) fn count(manifest: &[u8], trace: &Trace) -> Result<Value, String> {
    let digest = format!("{:x}", Sha256::digest(manifest));
    let plan: Manifest = parse(manifest, "manifest")?;
    if plan.schema_version != 1 || plan.task_version != 1 || plan.rubric != "adr-0008-v1" {
        return Err("unsupported manifest, task or rubric version".into());
    }
    let (preconditions, target, phases) = match plan.task {
        Task::Preview {
            preconditions,
            target,
            phases,
        } => (preconditions, target, phases),
        Task::RealMachine { .. } => {
            return Err("real-machine tasks require separate evidence".into());
        }
        Task::FutureUnsupported {} => return Err("future task unsupported; no count".into()),
    };
    if plan.id != "day1-public-first-page"
        || preconditions.newcomer != "clean_account"
        || preconditions.owner != "separate_account"
        || preconditions.remote_setup.target != Actor::Owner
        || preconditions.remote_setup.dataset != "town-v1"
        || target.path != PATH
        || target.stdout_bytes != PAGE
        || target.root != town_root()?
    {
        return Err("invalid preview task, preconditions or town fixture".into());
    }
    if trace.schema_version != 1
        || trace.walkthrough_manifest_sha256 != digest
        || !matches!(trace.platform.as_str(), "linux" | "macos")
        || trace.preconditions != preconditions
        || trace.phases.len() != phases.len()
    {
        return Err("invalid or mismatched walkthrough trace".into());
    }

    let mut state = Progress::Start;
    let mut ids = BTreeSet::new();
    let mut counts = Vec::new();
    let mut owner = 0;
    let mut newcomer = 0;
    for (phase, capture) in phases.iter().zip(&trace.phases) {
        match (&phase.network, &capture.network) {
            (Network::Loopback, NetworkEvidence::Loopback) => {}
            (
                Network::Offline,
                NetworkEvidence::Offline {
                    transports_disabled: true,
                    connections_closed: true,
                    peer_requests_total: 0,
                },
            ) if state == Progress::Reading => {}
            _ => return Err("phase mismatch or incomplete offline isolation".into()),
        }
        if phase.steps.is_empty() || phase.steps.len() != capture.events.len() {
            return Err("empty phase or action count mismatch".into());
        }
        for (step, event) in phase.steps.iter().zip(&capture.events) {
            if !(1..=64).contains(&step.id.len())
                || !step
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                || !ids.insert(&step.id)
                || step.id != event.id
                || step.actor != event.actor
                || step.action != event.action
            {
                return Err(format!(
                    "invalid, duplicate or mismatched step {}",
                    counts.len() + 1
                ));
            }
            state = state
                .advance(event, step.expect, &phase.network)
                .map_err(|reason| format!("{}: {reason}", step.id))?;
            step.expect
                .check(&event.observation, &target)
                .map_err(|reason| format!("{}: {reason}", step.id))?;
            let count = event.action.cost();
            if step.step_count != count {
                return Err(format!("{}: incorrect step_count", step.id));
            }
            match event.actor {
                Actor::Newcomer => newcomer += count,
                Actor::Owner => owner += count,
            }
            counts.push(json!({"actor": event.actor, "id": event.id, "count": count}));
        }
    }
    let failure = match state {
        Progress::Verified => None,
        Progress::Failed(reason) => Some(reason),
        _ => return Err("incomplete walkthrough".into()),
    };
    Ok(json!({
        "schema_version": 1,
        "report_kind": "walkthrough_replay",
        "status": "not_yet_active",
        "source": trace.source,
        "scope": "preview",
        "task": plan.id,
        "task_version": plan.task_version,
        "walkthrough_manifest_sha256": digest,
        "platform": trace.platform,
        "rubric": plan.rubric,
        "steps": counts,
        "owner_actions": owner,
        "newcomer_actions": newcomer,
        "failure": failure,
        "install_to_first_page_steps": failure.is_none().then_some(newcomer),
        "ci_scripted_duration_ms": trace.ci_scripted_duration_ms,
        "human_completion_rate": null,
        "human_ttfp_p50_s": null,
    }))
}
