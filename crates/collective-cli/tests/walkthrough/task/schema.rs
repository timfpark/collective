//! Closed, versioned inputs. A step declares an expectation; an event records
//! one actual action and its result, never an action count.

use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub schema_version: u32,
    pub id: String,
    pub task_version: u32,
    pub rubric: String,
    pub task: Task,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "scope", rename_all = "snake_case", deny_unknown_fields)]
pub enum Task {
    Preview {
        preconditions: Preconditions,
        target: Target,
        phases: Vec<Phase>,
    },
    RealMachine {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        steps: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        targets: Vec<Target>,
    },
    FutureUnsupported {},
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Preconditions {
    pub newcomer: String,
    pub owner: String,
    pub remote_setup: Fixture,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Fixture {
    pub target: Actor,
    pub dataset: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub path: String,
    pub root: String,
    pub stdout_bytes: Vec<u8>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Phase {
    pub network: Network,
    pub steps: Vec<Step>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Network {
    Loopback,
    Offline,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub id: String,
    pub actor: Actor,
    pub action: Action,
    pub expect: Expect,
    pub step_count: usize,
}

#[derive(Deserialize, Serialize, Copy, Clone, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Actor {
    Owner,
    Newcomer,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(
    tag = "rubric_category",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Action {
    Install {
        target: String,
    },
    OutOfBandTransfer {
        transferred_artifacts: Vec<Artifact>,
    },
    CliCommand {
        argv: Vec<String>,
    },
    OpenAndVerify {
        argv: Vec<String>,
    },
    PromptResponse {
        prompt: String,
        answer: String,
    },
    SetupOrMount {
        task: String,
    },
    ConfigEdit {
        setting: String,
    },
    #[serde(rename = "manual_action")]
    Manual {
        task: String,
    },
    OpenFile {
        target: String,
    },
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Artifact {
    PublicLink,
    PagePath,
    PeerAddress,
    RootCitation,
}

#[derive(Deserialize, Serialize, Copy, Clone, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Expect {
    Complete,
    SharePrompt,
    PublicLink,
    Joined,
    Listing,
    Verified,
    NameAbsent,
    IntegrityFailure,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Trace {
    pub schema_version: u32,
    pub source: String,
    pub walkthrough_manifest_sha256: String,
    pub platform: String,
    pub ci_scripted_duration_ms: Option<u64>,
    pub preconditions: Preconditions,
    pub phases: Vec<Capture>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Capture {
    pub network: NetworkEvidence,
    pub events: Vec<Event>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum NetworkEvidence {
    Loopback,
    Offline {
        transports_disabled: bool,
        connections_closed: bool,
        peer_requests_total: u64,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub id: String,
    pub actor: Actor,
    pub action: Action,
    pub observation: Observation,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Observation {
    Complete,
    SharePrompt,
    PublicLink {
        root: String,
    },
    Terminal {
        stdout_bytes: Vec<u8>,
        stderr: String,
    },
}
