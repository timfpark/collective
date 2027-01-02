//! Command-line argument parsing for `collective-sim-cli`.
//!
//! [`usage_text`] lists required flags and defaults. [`parse_cli_args`] errors
//! exit with code 2; file validation and execution happen after parsing and
//! fail with code 1. A report can be written before a safety or floor failure
//! is reported, so callers must check the exit code, not just file existence.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;

use collective_fs::draft::catalog::Layout;

use crate::compare::product;
use crate::evidence::Evidence;
use crate::experiment::ExperimentArgs;
use crate::filesystem::corpus::benchmark::Benchmark;
use crate::filesystem::corpus::shards::Factor;
use crate::filesystem::corpus::{Case, browsing, directories, gate, membership, shares};
use crate::hosting::scale;
use crate::milestone::{MetricSelector, normalize_suite_name, validate_milestone_id};
#[cfg(feature = "recipient-trial")]
use crate::recipient::Mode as RecipientMode;
use crate::runner::calendar;
use crate::suite::DEFAULT_PR_SMOKE_SEEDS;
use crate::traffic::repair::sensitivity;
use crate::traffic::resilience;

/// Maximum seeds expanded by a single `--seeds start..=end` range token to
/// guard against accidental multi-million allocations.
const MAX_RANGE_SEEDS: u64 = 10_000;

/// Maximum bounded worker threads accepted by `--jobs <n>`.
const MAX_JOBS: usize = 256;

/// Parsed top-level CLI command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CliCommand {
    Run(RunArgs),
    Smoke(SmokeArgs),
    Full(FullArgs),
    Holdout(HoldoutArgs),
    LibraryReplay {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    FilesystemRead {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    FilesystemCorpus {
        case: Case,
        output: Option<PathBuf>,
    },
    MembershipCorpus {
        count: u32,
        max_generated: u32,
        output: Option<PathBuf>,
    },
    MembershipExperiment(membership::trial::Args),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    MembershipBenchmark(membership::trial::machine::Args),
    ShareExperiment(shares::Args),
    FilesystemBenchmark(Benchmark),
    MountBenchmark(browsing::Args),
    #[cfg(feature = "dpc-trial")]
    DpcExperiment(crate::filesystem::corpus::dpc::Args),
    #[cfg(feature = "compression-trial")]
    CompressionExperiment {
        case: Case,
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    FilesystemExperiment {
        case: Case,
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    FilesystemEvidence(Evidence),
    AdaptiveFilesystem(gate::adaptive::Args),
    FilesystemShardExperiment {
        factor: Factor,
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    DirectoryExperiment {
        case: Case,
        layouts: &'static [Layout],
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    BootstrapExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    BootstrapEvidence(Evidence),
    ReconnectExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
        audit: bool,
    },
    TransferExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
        pipeline: bool,
    },
    ReplicaExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
        diagnostics: bool,
    },
    StorageExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    TrafficExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    HostingExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    HostingBreakdown {
        output: Option<PathBuf>,
    },
    InventoryExperiment {
        output: Option<PathBuf>,
    },
    ScaleExperiment(scale::Args),
    PersonalWebExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    RepairExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    CoordinationExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    AbsenceExperiment {
        seeds: Vec<u64>,
        run_dir: Option<PathBuf>,
        output: Option<PathBuf>,
    },
    SensitivityExperiment(sensitivity::Args),
    FairnessExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    ResilienceExperiment(resilience::Args),
    PublicationExperiment {
        output: Option<PathBuf>,
    },
    CatchUpExperiment {
        output: Option<PathBuf>,
    },
    #[cfg(feature = "recipient-trial")]
    RecipientExperiment {
        mode: RecipientMode,
        output: Option<PathBuf>,
    },
    ContentEncryptionExperiment {
        local: bool,
        output: Option<PathBuf>,
    },
    CalendarExperiment(calendar::Args),
    PopulationExperiment {
        seeds: Vec<u64>,
        output: Option<PathBuf>,
    },
    ShardExperiment(Box<ExperimentArgs>),
    Compare(CompareArgs),
    ProductEvidence(product::Args),
    Record(RecordArgs),
    History(HistoryArgs),
    Help,
    Version,
}

/// Arguments for `collective-sim-cli run`.
///
/// Pass paths for `--scenario` and `--profile`; only suites interpret
/// `--scenario` as a name filter. The explicit `--seeds` list determines
/// report order even if the manifest declares seeds. Without `--seed-set-id`,
/// the runner labels the list `seed-N` or `seeds-FIRST-LAST-nCOUNT`.
/// `--output` writes JSON separately from the human summary on stdout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunArgs {
    pub scenario: PathBuf,
    pub profile: PathBuf,
    pub seeds: Vec<u64>,
    pub output: Option<PathBuf>,
    pub seed_set_id: Option<String>,
    pub jobs: usize,
}

/// Arguments for `collective-sim-cli smoke`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SmokeArgs {
    pub scenarios_dir: PathBuf,
    pub profiles_dir: PathBuf,
    pub scenarios: Vec<String>,
    pub seeds: Option<Vec<u64>>,
    pub seed_set_id: Option<String>,
    pub jobs: usize,
    pub output: Option<PathBuf>,
}

/// Arguments for `collective-sim-cli full`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FullArgs {
    pub scenarios_dir: PathBuf,
    pub profiles_dir: PathBuf,
    pub scenarios: Vec<String>,
    pub seeds: Option<Vec<u64>>,
    pub seed_set_id: Option<String>,
    pub jobs: usize,
    pub output: Option<PathBuf>,
}

/// Arguments for `collective-sim-cli holdout`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HoldoutArgs {
    pub scenarios_dir: PathBuf,
    pub profiles_dir: PathBuf,
    pub scenarios: Vec<String>,
    pub seeds: Option<Vec<u64>>,
    pub extra_seeds: Option<Vec<u64>>,
    pub seed_set_id: Option<String>,
    pub jobs: usize,
    pub output: Option<PathBuf>,
}

/// Arguments for `collective-sim-cli compare`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompareArgs {
    pub baseline: PathBuf,
    pub candidate: PathBuf,
    pub thresholds: PathBuf,
    pub markdown_out: Option<PathBuf>,
    pub json_out: Option<PathBuf>,
    pub allow_rebaseline_audit: bool,
}

/// Arguments for `collective-sim-cli record`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordArgs {
    pub id: String,
    pub title: String,
    pub suite: String,
    pub baseline: PathBuf,
    pub previous: Option<PathBuf>,
    pub thresholds: PathBuf,
    pub out: PathBuf,
    pub adr: Option<String>,
    pub pr: Option<String>,
    pub rebaseline_id: Option<String>,
    pub definition_overrides: BTreeMap<MetricSelector, String>,
    pub amendment_overrides: BTreeMap<MetricSelector, String>,
    pub milestone_amendment: Option<String>,
    pub notes: Option<String>,
}

/// Arguments for `collective-sim-cli history`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryArgs {
    pub records_dir: PathBuf,
    pub thresholds: PathBuf,
    pub out: PathBuf,
    pub check: bool,
}

/// CLI argument parsing error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CliError {
    pub message: String,
}

impl CliError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CliError {}

/// Render usage help text for `collective-sim-cli`.
#[must_use]
pub fn usage_text() -> &'static str {
    "Usage:\n  \
     collective-sim-cli run --scenario <path> --profile <path> --seeds <list> [--jobs <n>] [--output <json>] [--seed-set-id <id>]\n  \
     collective-sim-cli smoke [--scenarios-dir <dir>] [--profiles-dir <dir>] [--scenario <name>]... [--seeds <list>] [--seed-set-id <id>] [--jobs <n>] [--output <json>]\n  \
     collective-sim-cli full [--scenarios-dir <dir>] [--profiles-dir <dir>] [--scenario <name>]... [--seeds <list>] [--seed-set-id <id>] [--jobs <n>] [--output <json>]\n  \
     collective-sim-cli holdout [--scenarios-dir <dir>] [--profiles-dir <dir>] [--scenario <name>]... [--seeds <list>] [--extra-seeds <list>] [--seed-set-id <id>] [--jobs <n>] [--output <json>]\n  \
     collective-sim-cli library-replay [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli filesystem-read [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli filesystem-corpus [--case <quick|personal-web-tiny|personal-web|edits|parts|million|history|fill|chunks|hybrid|sizes|trees|combined|catalogs|manifests>] [--output <json>]\n  \
     collective-sim-cli filesystem-corpus --memberships <n> [--max-generated <n>] [--output <json>]\n  \
     collective-sim-cli membership-experiment <smoke|full|stress> --output <json>\n  \
     collective-sim-cli membership-benchmark <smoke|full|stress> --owner <trial-binary> --hardware <description> --rustc <version> [--heap-probe <profiler>] --output <json>\n  \
     collective-sim-cli share-experiment <smoke|full> [--loopback <trial-binary> --hardware <description> --rustc <version>] --output <json>\n  \
     collective-sim-cli mount-benchmark <plan|score> --case <personal-web-tiny|personal-web> [--input <trial.json>] --output <json>\n  \
     collective-sim-cli filesystem-benchmark --case <sizes|trees|combined|quick|million|personal-web-tiny|personal-web> --layout <name> --hardware <description> --rustc <version> [--repeats <n>] [--fsx-19 <dry-run|measure>] [--output <json>]\n  \
     collective-sim-cli compression-experiment [--case <personal-web-tiny|personal-web>] [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli dpc-experiment <smoke|full> --run-dir <dir> [--jobs <n>]\n  \
     collective-sim-cli dpc-experiment holdout --run-dir <dir> --frozen-full <json> --extra-seeds <list> [--jobs <n>]\n  \
     collective-sim-cli dpc-experiment --local --arm <id> --hardware <description> --output <json>\n  \
     collective-sim-cli filesystem-experiment [--case <quick|personal-web-tiny|personal-web|edits|parts|million|sizes|trees|combined|catalogs|manifests|parallel|batch>] [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli filesystem-experiment full --output <json> [--raw-dir <dir>]\n  \
     collective-sim-cli filesystem-experiment holdout --frozen-full <json> --extra-seeds <list> --output <json> [--raw-dir <dir>] [--jobs <n>]\n  \
     collective-sim-cli filesystem-experiment adaptive <smoke|full> --run-dir <dir>\n  \
     collective-sim-cli filesystem-experiment adaptive holdout --run-dir <dir> --extra-seeds <list> [--jobs <n>]\n  \
     collective-sim-cli filesystem-experiment adaptive verdict --run-dir <dir> --output <json>\n  \
     collective-sim-cli filesystem-shard-experiment --vary <chunk-target|chunker|inline-cutoff|file-index|directory> [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli directory-experiment [--case <quick|million>] [--layout <flat|ordered|prefix|all>] [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli bootstrap-experiment [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli bootstrap-experiment full --output <json> [--raw-dir <dir>]\n  \
     collective-sim-cli bootstrap-experiment holdout --frozen-full <json> --extra-seeds <list> --output <json> [--raw-dir <dir>] [--jobs <n>]\n  \
     collective-sim-cli reconnect-experiment [--audit] [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli transfer-experiment [--pipeline] [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli replica-experiment [--diagnostics] [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli storage-experiment [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli traffic-experiment [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli hosting-experiment [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli hosting-breakdown [--output <json>]\n  \
     collective-sim-cli inventory-experiment [--output <json>]\n  \
     collective-sim-cli scale-experiment --run-dir <dir> [--seeds <list>] [--check]\n  \
     collective-sim-cli personal-web-experiment [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli repair-experiment [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli coordination-experiment [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli absence-experiment [--seeds <list>] [--run-dir <dir>] [--output <json>]\n  \
     collective-sim-cli sensitivity-experiment [--case <name>] [--vary <factor>] [--seeds <list>] [--run-dir <dir>] [--output <json>]\n  \
     collective-sim-cli fairness-experiment [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli resilience-experiment <smoke|full> --output <json>\n  \
     collective-sim-cli publication-experiment [--output <json>]\n  \
     collective-sim-cli catch-up-experiment [--output <json>]\n  \
     collective-sim-cli recipient-experiment [--seeds <list> | --benchmark <mlkem768|xwing>] [--output <json>]\n  \
     collective-sim-cli content-encryption-experiment [--local] [--output <json>]\n  \
     collective-sim-cli calendar-experiment --run-dir <dir> [--seeds <list>] [--partition <I/N> | --check]\n  \
     collective-sim-cli population-experiment [--seeds <list>] [--output <json>]\n  \
     collective-sim-cli shard-experiment <smoke|full|holdout> --vary <factor> --output <json> [--jobs <n>] [--target-bytes <n>] [--scenario <name>]... [--seeds <list>] [--shape <deep|wide>]\n  \
     collective-sim-cli recovery-experiment <smoke|full|holdout> --output <json> [--k <sources>] [--m <parity>] [--hot-replicas <n>] [--boundary-tier <off|coded|full>] [--jobs <n>] [--scenario <name>]... [--seeds <list>]\n  \
     collective-sim-cli compare --baseline <path> --candidate <path> --thresholds <path> [--markdown-out <path>] [--json-out <path>] [--allow-rebaseline-audit]\n  \
     collective-sim-cli product-evidence collect --suite <pr_smoke|nightly> --case <id> [--control] --output <json>\n  \
     collective-sim-cli product-evidence validate --suite <pr_smoke|nightly> --case <id> --candidate <json>\n  \
     collective-sim-cli product-evidence compare --suite <pr_smoke|nightly> --case <id> --baseline <json> [--baseline-case <id>] --candidate <json> [--json-out <json>]\n  \
     collective-sim-cli product-evidence check-pr --walkthrough-dir <dir>\n  \
     collective-sim-cli product-evidence trials --template <day1-public-first-page-v1|two-collections-v1|local-editions-v1>\n  \
     collective-sim-cli product-evidence trials --input <json>\n  \
     collective-sim-cli record --id <milestone-id> --title <label> --suite <smoke|full|holdout> --baseline <json> [--previous <json>] --thresholds <json> --out <json> [--adr <ref>] [--pr <ref>] [--rebaseline-id <id>] [--definition-override <sel>=<id>]... [--amendment <ref-or-sel=ref>]... [--notes <text>]\n  \
     collective-sim-cli history [--records-dir <dir>] [--thresholds <json>] [--out <md>] [--check]\n\n\
     Run options:\n  \
       --scenario <path>          Path to versioned JSON scenario manifest (required)\n  \
       --profile <path>           Path to versioned JSON network link profile config (required)\n  \
       --seeds <list>             Comma-separated unique u64 seeds or start..=end ranges (required)\n  \
       --jobs <n>                 Bounded parallel worker threads (1..=256, default: 1)\n  \
       --output <json>            Optional output path for ADR 0008 canonical JSON scorecard\n  \
       --seed-set-id <id>         Optional provenance seed set identifier\n\n\
     Suite options (smoke, full, holdout):\n  \
       --scenarios-dir <dir>      Manifest directory (defaults: scenarios/smoke, scenarios/full, scenarios/holdout)\n  \
       --profiles-dir <dir>       Profile directory (default: scenarios/profiles)\n  \
       --scenario <name>          Repeatable filter selecting matching manifest name(s) only\n  \
       --seeds <list>             Optional seed list override (defaults: 1000..=1004, 10000..=10019, 90000..=90019)\n  \
       --extra-seeds <list>       Holdout only: append unseen CI seeds (deduplicated/validated)\n  \
       --seed-set-id <id>         Optional provenance seed set identifier override\n  \
       --jobs <n>                 Bounded parallel worker threads (1..=256, default: 1)\n  \
       --output <json>            Optional output path for combined canonical JSON scorecard\n\n\
     Public archive inputs (outside the scorecard):\n  \
       filesystem-corpus          Generate logical editions and check public snapshot identity locally\n  \
       --memberships <n>          Instead of --case, generate 0..=1000000 distinct snapshot bindings and access answers, not joins\n  \
       --max-generated <n>        Stop after n bindings; a truncated fixture fails without a replay fingerprint\n  \
       filesystem-benchmark       Local CPU, peak RSS and temporary I/O only; 3..=9 repeats (default 5)\n  \
       --fsx-19 <dry-run|measure> Combined only, 5 repeats. Check resources or collect matched cold-read proxies.\n  \
                                  Use private local TMPDIR; macOS requires --features macos-cold-io.\n  \
       compression-experiment     With --features compression-trial: adaptive content encodings (default personal-web-tiny).\n  \
                                   Use the same cases with filesystem-benchmark --layout none|zstd|lz4|brotli for local costs.\n  \
       dpc-experiment             With --features dpc-trial: combined experimental reads, retention, repair and recovery. No durable recommendation.\n  \
       --arm <id>                 DPC-5 --local: one process per public-<codec> or orion_ctx-<kem>-<readers>-<codec>.\n  \
                                  codec: none|lz4|brotli; kem: mlkem768|xwing; readers: 1|5|1000.\n  \
       --layout <name>            Benchmark: trees flat/fixed/anchored; quick/million flat/ordered/prefix/adaptive\n  \
                                  combined flat/ordered/adaptive (flat, ordered/indexed, both adaptive)\n  \
                                  sizes <fixed|fastcdc-gear|rabin64>-<64|256|512|1024>, inline-1 or inline-16\n  \
       --hardware <description>   Public CPU, RAM and temporary storage description (benchmark only)\n  \
       --rustc <version>          Compiler version used for this build (benchmark only)\n  \
       --case <name>              quick (default), personal-web-tiny or personal-web (blog, photos, music and video),\n  \
                                  edits (8 MiB), parts (up to 257 MiB), million (names), sizes (inline cutoffs, chunk targets and 64 KiB reads), trees (flat vs fixed and anchored indexes), combined (ordered directories, inline and indexed files), catalogs (flat, ordered or adaptive directories over fixed files), manifests (inline, flat or indexed over matched Gear leaves), history (filesystem-corpus identity gate), fill (filesystem-corpus fixed vs local cuts), chunks (filesystem-corpus fixed vs Gear vs Rabin), hybrid (filesystem-corpus incremental rechunking)\n\n\
     Supplemental fixtures (paired direct and simulated Tor, outside the scorecard):\n  \
       library-replay             Verify public and keyed library citations\n  \
       filesystem-read            List, open and reread a verified file\n  \
       membership-experiment      Replay eight slots vs the temporary catalog; fixed seeds, no Holdout. Stress is bounded and unscored.\n  \
       membership-benchmark       Release-only machine companion on Linux/macOS. Use a membership-trial owner, not the preview.\n  \
       share-experiment           Replay independent grants; optionally measure a share-trial CLI on synthetic loopback. Advisory only.\n  \
       mount-benchmark            Export fixed ADR 0042 inputs or score an optional native report. Never mounts anything.\n  \
       filesystem-experiment      Measure cold, after-listing and retained reads; --case parallel compares one vs four concurrent index page requests; --case batch adds bounded multi-get\n  \
       filesystem-shard-experiment Compare one public layout choice on fixed full-copy shard placement\n  \
       directory-experiment       Compare directory proofs, listings and edits\n  \
       --layout <name>            Run flat, ordered, prefix or all layouts (default: flat and ordered)\n  \
       bootstrap-experiment       Compare explicit hints and bounded peer exchange after publisher loss\n  \
       reconnect-experiment       Compare fixed contacts and scoped updates on direct, Tor and mixed hosts\n  \
       --audit                    Check all scoped emissions and shared-host roles (reconnect-experiment only)\n  \
       transfer-experiment        Compare point pulls and one active stream with zero, one or two provider departures\n  \
       --pipeline                 Also test two concurrent providers (transfer-experiment only)\n  \
       replica-experiment         Measure whole-DAG copies and availability on the Stage 2 smoke control\n  \
       --diagnostics              Include bounded synthetic host/CID changes in replica-experiment JSON\n  \
       storage-experiment         Break down Stage 2 smoke durable byte-time by content and retention\n  \
       traffic-experiment         Attribute Stage 2 smoke traffic by initiating work and charged interface\n  \
       hosting-experiment         Separate hosting costs in a bounded, matched Stage 2 scale sweep\n  \
       hosting-breakdown          Screen hosting costs on fixed 20-host fixtures (10000..=10019)\n  \
       inventory-experiment       Measure inventory on one and sixteen roots (10000..=10019)\n  \
       scale-experiment           Calibrate costs and replay sparse reads at scale; --check verifies a completed run\n  \
       personal-web-experiment    Check two-home capacity and replay bounded personal web reads (1000..=1004)\n  \
       repair-experiment          Match whole-DAG repair decisions to durable copies and wire costs\n  \
       coordination-experiment    Compare independent repairs with bounded suppression (1000..=1004)\n  \
       absence-experiment         Pair ordinary repair with a diagnostic sleep/loss reference (1000..=1004)\n  \
       sensitivity-experiment     Vary one condition at a time on the same disks and requests\n  \
       --case <name>              no-churn, sleep, permanent-loss, simultaneous-repair (default: all)\n  \
       --vary <factor>            latency, bandwidth, loss, nat, request-timeout, reconcile-interval (default: all)\n  \
       --run-dir <dir>            Resume by case and seed; required for sensitivity seeds 10000..=10019\n  \
       fairness-experiment        Measure per-host capacity and sender load on the Stage 2 smoke control\n  \
       resilience-experiment      Pair clean and degraded service on fixed honest inputs; no Holdout or verdict\n  \
       population-experiment      Replay 90 days of correlated availability, contact observations and capacity\n  \
       publication-experiment     Compare separate and public-only blog histories (fixed 20 pairs; no --seeds)\n  \
       catch-up-experiment        Compare fixed, following and every-release blog reads (fixed 20 pairs; no --seeds)\n  \
       recipient-experiment       With --features recipient-trial: compare synthetic offline grants; --benchmark measures one profile locally instead\n  \
       content-encryption-experiment  Compare experiment-only CTX and AEGIS-256 with public v1 (fixed seeds or --local CPU/RSS)\n  \
       --seeds <list>             Subset of 1000..=1004 (default: all five)\n  \
       --output <json>            Save the fixture and replay-checked observations\n\n\
     Calendar experiment (90 virtual days, outside the scorecard):\n  \
       --run-dir <dir>            Dedicated evidence directory; resume completed direct and Tor pairs\n  \
       --seeds <list>             Subset of 10000..=10019 (default: 10000)\n  \
       --partition <I/N>          Run part I of N, numbered from 1; default: all remaining pairs\n  \
       --check                    Require complete evidence for this build and seed list without running\n\n\
     Bootstrap and filesystem evidence (fixed policies, no seed subsets):\n  \
       filesystem-experiment      Sizes, trees, combined, all directories and shard factors; million diagnostic on lowest seed only\n  \
       adaptive                   FSX-18: resume per case/profile/seed; reuse the Full run directory for Holdout\n  \
       adaptive verdict           Validate and score completed evidence without running simulations\n  \
       full                       Freeze 20 paired seeds in a compact --output record\n  \
       holdout                    Dedicated acceptance gate only; replay --frozen-full before protected runs\n  \
       --extra-seeds <list>       Holdout only: 20 new disjoint seeds, scored separately\n  \
       --jobs <n>                 Holdout only: ordinary suite workers; supplemental trials are serial\n  \
       --raw-dir <dir>            Existing directory for temporary paired observations\n\n\
     Shard experiments (paired direct and tor, outside the scorecard):\n  \
       --vary <factor>            implicit, multi-root, content-defined, target=N, overlap=N, paged, bloom, or prefix\n  \
       --target-bytes <n>         Control target (default 32768); sizes in bytes\n  \
       --shape <deep|wide>        Supplemental paired shape probe on one unshared Full workload\n  \
       --scenario / --seeds       Locked subsets for smoke and full only; holdout is a separate complete gate\n\n\
     Compare options:\n  \
       --baseline <path>          Path to authoritative baseline canonical JSON (required)\n  \
       --candidate <path>         Path to candidate canonical JSON (required)\n  \
       --thresholds <path>        Path to scorecard/thresholds.json (required)\n  \
       --markdown-out <path>      Optional output path for Markdown comparison table\n  \
       --json-out <path>          Optional output path for canonical JSON comparison record\n  \
       --allow-rebaseline-audit   Permit provenance drift for explicit re-baseline audits\n\n\
     Product evidence (opt-in, separate from compare):\n  \
       --case <id>                synthetic-v1, synthetic-v2, public-preview-v1, two-collections-v1, access-revocation-v1, reader-privacy-v1, holder-privacy-v1, publisher-privacy-v1, membership-v1, fairness-v1, personal-web-v1 or resilience-v1\n  \
       --control                  Produce the synthetic control instead of the change\n  \
       --baseline-case <id>       Validate the reference against a previous registered plan\n\n\
     Record options:\n  \
       --id <milestone-id>        Ordered milestone identifier (e.g., 0001-stage1-baseline) (required)\n  \
       --title <label>            Human-readable milestone title (required)\n  \
       --suite <smoke|full|holdout> Scorecard suite tier matching baseline provenance (required)\n  \
       --baseline <json>          Path to canonical baseline JSON (required)\n  \
       --previous <json>          Optional previous milestone record or raw baseline JSON for deltas\n  \
       --thresholds <json>        Path to scorecard/thresholds.json active at this milestone (required)\n  \
       --out <json>               Output path for canonical sorted-key milestone record (required)\n  \
       --adr <ref>                Optional ADR reference (e.g., 'ADR 0008')\n  \
       --pr <ref>                 Optional PR/issue reference (e.g., '#121')\n  \
       --rebaseline-id <id>       Optional explicit re-baseline identity tag\n  \
       --definition-override <sel>=<id> Repeatable formula definition override (<dim> or <dim>.<metric>)\n  \
       --amendment <ref|sel=ref>  Repeatable amendment reference (milestone-wide or scoped <sel>=<ref>)\n  \
       --notes <text>             Optional concise note about this milestone\n\n\
     History options:\n  \
       --records-dir <dir>        Milestone records directory (default: scorecard/records)\n  \
       --thresholds <json>        Current authoritative thresholds.json (default: scorecard/thresholds.json)\n  \
       --out <md>                 Output path for generated Markdown ledger (default: scorecard/HISTORY.md)\n  \
       --check                    Verify --out matches deterministic output without writing\n\n\
     Global options:\n  \
       -h, --help                 Show this help text\n  \
       -V, --version              Show binary version\n"
}

/// Parse CLI arguments (excluding `argv[0]`).
pub fn parse_cli_args<I, S>(args: I) -> Result<CliCommand, CliError>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let items: Vec<String> = args.into_iter().map(Into::into).collect();
    if items.is_empty() {
        return Err(CliError::new(format!(
            "missing subcommand\n\n{}",
            usage_text()
        )));
    }

    match items[0].as_str() {
        "-h" | "--help" | "help" => Ok(CliCommand::Help),
        "-V" | "--version" => Ok(CliCommand::Version),
        "run" => parse_run_args(&items[1..]),
        "smoke" => parse_smoke_args(&items[1..]),
        "full" => parse_full_args(&items[1..]),
        "holdout" => parse_holdout_args(&items[1..]),
        "calendar-experiment" => calendar::Args::parse(&items[1..]),
        "scale-experiment" => scale::Args::parse(&items[1..]),
        "sensitivity-experiment" => sensitivity::Args::parse(&items[1..]),
        "resilience-experiment" => resilience::Args::parse(&items[1..]),
        "filesystem-benchmark" => Benchmark::parse(&items[1..]),
        "mount-benchmark" => browsing::Args::parse(&items[1..]),
        "membership-experiment" => membership::trial::Args::parse(&items[1..]),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "membership-benchmark" => membership::trial::machine::Args::parse(&items[1..]),
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        "membership-benchmark" => Err(CliError::new(
            "membership-benchmark requires macOS or Linux",
        )),
        "share-experiment" => shares::Args::parse(&items[1..]),
        #[cfg(feature = "compression-trial")]
        "compression-experiment" => parse_fixture_args("compression-experiment", &items[1..]),
        #[cfg(not(feature = "compression-trial"))]
        "compression-experiment" => Err(CliError::new(
            "build collective-sim-cli with --features compression-trial",
        )),
        #[cfg(feature = "dpc-trial")]
        "dpc-experiment" => crate::filesystem::corpus::dpc::Args::parse(&items[1..]),
        #[cfg(not(feature = "dpc-trial"))]
        "dpc-experiment" => Err(CliError::new(
            "build collective-sim-cli with --features dpc-trial",
        )),
        #[cfg(feature = "recipient-trial")]
        "recipient-experiment" => parse_fixture_args("recipient-experiment", &items[1..]),
        #[cfg(not(feature = "recipient-trial"))]
        "recipient-experiment" => Err(CliError::new(
            "build collective-sim-cli with --features recipient-trial",
        )),
        "filesystem-experiment" if items.get(1).is_some_and(|s| s == "adaptive") => {
            gate::adaptive::Args::parse(&items[2..])
        }
        cmd @ ("bootstrap-experiment" | "filesystem-experiment")
            if matches!(items.get(1).map(String::as_str), Some("full" | "holdout")) =>
        {
            if items.iter().any(|s| matches!(s.as_str(), "-h" | "--help")) {
                return Ok(CliCommand::Help);
            }
            let args = Evidence::parse(&items[1..])?;
            if cmd == "filesystem-experiment" {
                if let Some(protected) = &args.protected {
                    gate::validate_draws(&protected.extra)?;
                }
                Ok(CliCommand::FilesystemEvidence(args))
            } else {
                Ok(CliCommand::BootstrapEvidence(args))
            }
        }
        cmd @ ("library-replay"
        | "filesystem-read"
        | "filesystem-corpus"
        | "filesystem-experiment"
        | "filesystem-shard-experiment"
        | "directory-experiment"
        | "bootstrap-experiment"
        | "reconnect-experiment"
        | "replica-experiment"
        | "storage-experiment"
        | "traffic-experiment"
        | "hosting-experiment"
        | "personal-web-experiment"
        | "hosting-breakdown"
        | "inventory-experiment"
        | "repair-experiment"
        | "coordination-experiment"
        | "absence-experiment"
        | "fairness-experiment"
        | "population-experiment"
        | "publication-experiment"
        | "catch-up-experiment"
        | "content-encryption-experiment"
        | "transfer-experiment") => parse_fixture_args(cmd, &items[1..]),
        "shard-experiment" | "recovery-experiment" => ExperimentArgs::parse(&items[0], &items[1..]),
        "compare" => parse_compare_args(&items[1..]),
        "product-evidence" => product::Args::parse(&items[1..]),
        "record" => parse_record_args(&items[1..]),
        "history" => parse_history_args(&items[1..]),
        other => Err(CliError::new(format!(
            "unknown subcommand '{other}' (expected 'run', 'smoke', 'full', 'holdout', 'library-replay', 'filesystem-read', 'filesystem-corpus', 'membership-experiment', 'membership-benchmark', 'share-experiment', 'filesystem-benchmark', 'mount-benchmark', 'compression-experiment', 'dpc-experiment', 'filesystem-experiment', 'filesystem-shard-experiment', 'directory-experiment', 'bootstrap-experiment', 'reconnect-experiment', 'transfer-experiment', 'replica-experiment', 'storage-experiment', 'traffic-experiment', 'hosting-experiment', 'hosting-breakdown', 'inventory-experiment', 'scale-experiment', 'personal-web-experiment', 'repair-experiment', 'coordination-experiment', 'absence-experiment', 'sensitivity-experiment', 'fairness-experiment', 'resilience-experiment', 'publication-experiment', 'catch-up-experiment', 'recipient-experiment', 'content-encryption-experiment', 'calendar-experiment', 'population-experiment', 'shard-experiment', 'recovery-experiment', 'compare', 'product-evidence', 'record', or 'history')\n\n{}",
            usage_text()
        ))),
    }
}

fn parse_fixture_args(command: &str, items: &[String]) -> Result<CliCommand, CliError> {
    let mut seeds = None;
    let mut run_dir = None;
    let mut case = None;
    let mut memberships = None;
    let mut max_generated = None;
    let mut factor = None;
    let mut layouts: Option<&[Layout]> = None;
    let mut output = None;
    let mut pipeline = false;
    let mut local = false;
    let mut audit = false;
    let mut diagnostics = false;
    #[cfg(feature = "recipient-trial")]
    let mut benchmark = None;
    let mut idx = 0;
    while let Some(token) = items.get(idx) {
        let (flag, inline) = token
            .split_once('=')
            .map_or((token.as_str(), None), |(f, v)| (f, Some(v)));
        match flag {
            "-h" | "--help" => return Ok(CliCommand::Help),
            "--memberships" | "--max-generated" if command == "filesystem-corpus" => {
                let value = if flag == "--memberships" {
                    &mut memberships
                } else {
                    &mut max_generated
                };
                if value.is_some() {
                    return Err(CliError::new(format!("duplicate {flag}")));
                }
                let raw = take_flag_value(items, &mut idx, inline, flag)?;
                *value = Some(
                    raw.parse::<u32>()
                        .ok()
                        .filter(|&n| n <= membership::MAX_MEMBERSHIPS)
                        .ok_or_else(|| CliError::new(format!("expected {flag} 0..=1000000")))?,
                );
            }
            "--vary" if command == "filesystem-shard-experiment" => {
                if factor.is_some() {
                    return Err(CliError::new("duplicate --vary"));
                }
                let name = take_flag_value(items, &mut idx, inline, flag)?;
                factor =
                    Some(Factor::parse(&name).ok_or_else(|| {
                        CliError::new(format!("unknown filesystem factor '{name}'"))
                    })?);
            }
            "--case"
                if matches!(
                    command,
                    "filesystem-corpus"
                        | "filesystem-experiment"
                        | "directory-experiment"
                        | "compression-experiment"
                ) =>
            {
                if case.is_some() {
                    return Err(CliError::new("duplicate --case"));
                }
                let name = take_flag_value(items, &mut idx, inline, flag)?;
                case = Some(match name.as_str() {
                    "quick" => Case::Quick,
                    "personal-web-tiny" if command != "directory-experiment" => {
                        Case::PersonalWeb { tiny: true }
                    }
                    "personal-web" if command != "directory-experiment" => {
                        Case::PersonalWeb { tiny: false }
                    }
                    "edits" if command != "directory-experiment" => Case::Edits,
                    "parts" if command != "directory-experiment" => Case::Parts,
                    "sizes" if command != "directory-experiment" => Case::Sizes,
                    "trees" if command != "directory-experiment" => Case::Trees,
                    "combined" if command != "directory-experiment" => Case::Combined,
                    "catalogs" if command != "directory-experiment" => Case::Catalogs,
                    "manifests" if command != "directory-experiment" => Case::Manifests,
                    "parallel" if command == "filesystem-experiment" => Case::Parallel,
                    "batch" if command == "filesystem-experiment" => Case::Batch,
                    "million" => Case::Million,
                    "history" if command == "filesystem-corpus" => Case::History,
                    "fill" if command == "filesystem-corpus" => Case::Fill,
                    "chunks" if command == "filesystem-corpus" => Case::Chunks,
                    "hybrid" if command == "filesystem-corpus" => Case::Hybrid,
                    _ => return Err(CliError::new(format!("unknown corpus case '{name}'"))),
                });
            }
            "--layout" if command == "directory-experiment" => {
                if layouts.is_some() {
                    return Err(CliError::new("duplicate --layout"));
                }
                layouts = Some(
                    match take_flag_value(items, &mut idx, inline, flag)?.as_str() {
                        "flat" => &[Layout::Flat],
                        "ordered" => &[Layout::Ordered],
                        "prefix" => &[Layout::Prefix],
                        "all" => directories::ALL_LAYOUTS,
                        name => {
                            return Err(CliError::new(format!(
                                "unknown directory layout '{name}'"
                            )));
                        }
                    },
                );
            }
            "--seeds"
                if matches!(
                    command,
                    "filesystem-corpus"
                        | "hosting-breakdown"
                        | "inventory-experiment"
                        | "publication-experiment"
                        | "catch-up-experiment"
                        | "content-encryption-experiment"
                ) =>
            {
                return Err(CliError::new(format!("{command} uses fixed seeds")));
            }
            #[cfg(feature = "recipient-trial")]
            "--benchmark" if command == "recipient-experiment" => {
                if benchmark.is_some() {
                    return Err(CliError::new("duplicate --benchmark"));
                }
                benchmark = Some(
                    match take_flag_value(items, &mut idx, inline, flag)?.as_str() {
                        "mlkem768" => RecipientMode::BenchmarkMlKem768,
                        "xwing" => RecipientMode::BenchmarkXWing,
                        _ => return Err(CliError::new("expected --benchmark mlkem768 or xwing")),
                    },
                );
            }
            "--local" if command == "content-encryption-experiment" && inline.is_none() => {
                if local {
                    return Err(CliError::new("duplicate --local"));
                }
                local = true;
            }
            "--audit" if command == "reconnect-experiment" && inline.is_none() => {
                if audit {
                    return Err(CliError::new("duplicate --audit"));
                }
                audit = true;
            }
            "--pipeline" if command == "transfer-experiment" && inline.is_none() => {
                if pipeline {
                    return Err(CliError::new("duplicate --pipeline"));
                }
                pipeline = true;
            }
            "--diagnostics" if command == "replica-experiment" && inline.is_none() => {
                if diagnostics {
                    return Err(CliError::new("duplicate --diagnostics"));
                }
                diagnostics = true;
            }
            "--run-dir" if command == "absence-experiment" && run_dir.is_none() => {
                let path = take_flag_value(items, &mut idx, inline, flag)?;
                if inline.is_none() && path.starts_with('-') {
                    return Err(CliError::new("missing --run-dir value"));
                }
                run_dir = Some(PathBuf::from(path));
            }
            "--seeds" if seeds.is_none() => {
                let raw = take_flag_value(items, &mut idx, inline, flag)?;
                let selected = if matches!(
                    command,
                    "absence-experiment" | "coordination-experiment" | "personal-web-experiment"
                ) {
                    parse_bounded_seeds(&raw, flag, DEFAULT_PR_SMOKE_SEEDS.len())?
                } else {
                    parse_seed_list(&raw)?
                };
                if selected.iter().any(|s| !DEFAULT_PR_SMOKE_SEEDS.contains(s)) {
                    return Err(CliError::new(format!(
                        "{command} seeds must be in 1000..=1004"
                    )));
                }
                seeds = Some(selected);
            }
            "--output" if output.is_none() => {
                let path = take_flag_value(items, &mut idx, inline, flag)?;
                if matches!(
                    command,
                    "absence-experiment"
                        | "coordination-experiment"
                        | "hosting-breakdown"
                        | "inventory-experiment"
                        | "personal-web-experiment"
                ) && inline.is_none()
                    && path.starts_with('-')
                {
                    return Err(CliError::new("missing --output value"));
                }
                output = Some(PathBuf::from(path));
            }
            "--seeds" | "--output" => return Err(CliError::new(format!("duplicate {flag}"))),
            _ => {
                return Err(CliError::new(format!("unknown {command} option '{flag}'")));
            }
        }
        idx += 1;
    }
    if command == "filesystem-corpus" {
        if let Some(count) = memberships {
            if case.is_some() {
                return Err(CliError::new(
                    "--memberships cannot be combined with --case",
                ));
            }
            return Ok(CliCommand::MembershipCorpus {
                count,
                max_generated: max_generated.unwrap_or(membership::MAX_MEMBERSHIPS),
                output,
            });
        }
        if max_generated.is_some() {
            return Err(CliError::new("--max-generated requires --memberships"));
        }
        return Ok(CliCommand::FilesystemCorpus {
            case: case.unwrap_or(Case::Quick),
            output,
        });
    }
    if command == "hosting-breakdown" {
        return Ok(CliCommand::HostingBreakdown { output });
    }
    if command == "inventory-experiment" {
        return Ok(CliCommand::InventoryExperiment { output });
    }
    if command == "publication-experiment" {
        return Ok(CliCommand::PublicationExperiment { output });
    }
    if command == "catch-up-experiment" {
        return Ok(CliCommand::CatchUpExperiment { output });
    }
    #[cfg(feature = "recipient-trial")]
    if let Some(mode) = benchmark {
        if seeds.is_some() {
            return Err(CliError::new("--benchmark cannot use simulation seeds"));
        }
        return Ok(CliCommand::RecipientExperiment { mode, output });
    }
    if command == "content-encryption-experiment" {
        return Ok(CliCommand::ContentEncryptionExperiment { local, output });
    }
    if diagnostics && output.is_none() {
        return Err(CliError::new("--diagnostics requires --output"));
    }
    let seeds = seeds.unwrap_or_else(|| DEFAULT_PR_SMOKE_SEEDS.to_vec());
    Ok(match command {
        "replica-experiment" => CliCommand::ReplicaExperiment {
            seeds,
            output,
            diagnostics,
        },
        "bootstrap-experiment" => CliCommand::BootstrapExperiment { seeds, output },
        "storage-experiment" => CliCommand::StorageExperiment { seeds, output },
        "traffic-experiment" => CliCommand::TrafficExperiment { seeds, output },
        "hosting-experiment" => CliCommand::HostingExperiment { seeds, output },
        "personal-web-experiment" => CliCommand::PersonalWebExperiment { seeds, output },
        "repair-experiment" => CliCommand::RepairExperiment { seeds, output },
        "coordination-experiment" => CliCommand::CoordinationExperiment { seeds, output },
        "absence-experiment" => CliCommand::AbsenceExperiment {
            seeds,
            run_dir,
            output,
        },
        "fairness-experiment" => CliCommand::FairnessExperiment { seeds, output },
        "population-experiment" => CliCommand::PopulationExperiment { seeds, output },
        "reconnect-experiment" => CliCommand::ReconnectExperiment {
            seeds,
            output,
            audit,
        },
        "transfer-experiment" => CliCommand::TransferExperiment {
            seeds,
            output,
            pipeline,
        },
        "library-replay" => CliCommand::LibraryReplay { seeds, output },
        #[cfg(feature = "recipient-trial")]
        "recipient-experiment" => CliCommand::RecipientExperiment {
            mode: RecipientMode::Simulation(seeds),
            output,
        },
        "filesystem-read" => CliCommand::FilesystemRead { seeds, output },
        #[cfg(feature = "compression-trial")]
        "compression-experiment" => {
            let case = case.unwrap_or(Case::PersonalWeb { tiny: true });
            if !matches!(case, Case::PersonalWeb { .. }) {
                return Err(CliError::new("expected personal-web-tiny or personal-web"));
            }
            CliCommand::CompressionExperiment {
                case,
                seeds,
                output,
            }
        }
        "filesystem-experiment" => CliCommand::FilesystemExperiment {
            case: case.unwrap_or(Case::Quick),
            seeds,
            output,
        },
        "filesystem-shard-experiment" => CliCommand::FilesystemShardExperiment {
            factor: factor.ok_or_else(|| CliError::new("missing --vary factor"))?,
            seeds,
            output,
        },
        "directory-experiment" => CliCommand::DirectoryExperiment {
            case: case.unwrap_or(Case::Quick),
            layouts: layouts.unwrap_or(&[Layout::Flat, Layout::Ordered]),
            seeds,
            output,
        },
        _ => unreachable!("only supplemental fixture commands use this parser"),
    })
}

pub(crate) fn parse_jobs_value(raw: &str) -> Result<usize, CliError> {
    let jobs = raw.parse::<usize>().map_err(|_| {
        CliError::new(format!(
            "invalid --jobs value '{raw}' (expected integer 1..={MAX_JOBS})"
        ))
    })?;
    if jobs == 0 || jobs > MAX_JOBS {
        return Err(CliError::new(format!(
            "invalid --jobs value {jobs} (must be in 1..={MAX_JOBS})"
        )));
    }
    Ok(jobs)
}

pub(crate) fn take_flag_value(
    items: &[String],
    idx: &mut usize,
    inline_val: Option<&str>,
    name: &str,
) -> Result<String, CliError> {
    if let Some(val) = inline_val {
        if val.is_empty() {
            return Err(CliError::new(format!("{name} requires a non-empty value")));
        }
        Ok(val.to_owned())
    } else {
        *idx += 1;
        let Some(val) = items.get(*idx) else {
            return Err(CliError::new(format!("{name} requires a value")));
        };
        if val.is_empty() {
            return Err(CliError::new(format!("{name} requires a non-empty value")));
        }
        Ok(val.clone())
    }
}

fn parse_run_args(items: &[String]) -> Result<CliCommand, CliError> {
    let mut scenario: Option<PathBuf> = None;
    let mut profile: Option<PathBuf> = None;
    let mut seeds_raw: Option<String> = None;
    let mut output: Option<PathBuf> = None;
    let mut seed_set_id: Option<String> = None;
    let mut jobs: Option<usize> = None;

    let mut idx = 0;
    while idx < items.len() {
        let token = items[idx].as_str();
        if token == "-h" || token == "--help" {
            return Ok(CliCommand::Help);
        }

        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (token, None),
        };

        match flag {
            "--scenario" => {
                if scenario.is_some() {
                    return Err(CliError::new("--scenario specified more than once"));
                }
                scenario = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--scenario",
                )?));
            }
            "--profile" => {
                if profile.is_some() {
                    return Err(CliError::new("--profile specified more than once"));
                }
                profile = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--profile",
                )?));
            }
            "--seeds" => {
                if seeds_raw.is_some() {
                    return Err(CliError::new("--seeds specified more than once"));
                }
                seeds_raw = Some(take_flag_value(items, &mut idx, inline_val, "--seeds")?);
            }
            "--output" => {
                if output.is_some() {
                    return Err(CliError::new("--output specified more than once"));
                }
                output = Some(PathBuf::from(take_flag_value(
                    items, &mut idx, inline_val, "--output",
                )?));
            }
            "--seed-set-id" => {
                if seed_set_id.is_some() {
                    return Err(CliError::new("--seed-set-id specified more than once"));
                }
                seed_set_id = Some(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--seed-set-id",
                )?);
            }
            "--jobs" => {
                if jobs.is_some() {
                    return Err(CliError::new("--jobs specified more than once"));
                }
                let raw = take_flag_value(items, &mut idx, inline_val, "--jobs")?;
                jobs = Some(parse_jobs_value(&raw)?);
            }
            unknown => {
                return Err(CliError::new(format!(
                    "unknown argument '{unknown}' for 'run'\n\n{}",
                    usage_text()
                )));
            }
        }
        idx += 1;
    }

    let scenario = scenario.ok_or_else(|| CliError::new("missing required flag --scenario"))?;
    let profile = profile.ok_or_else(|| CliError::new("missing required flag --profile"))?;
    let seeds_raw = seeds_raw.ok_or_else(|| CliError::new("missing required flag --seeds"))?;
    let seeds = parse_seed_list(&seeds_raw)?;

    Ok(CliCommand::Run(RunArgs {
        scenario,
        profile,
        seeds,
        output,
        seed_set_id,
        jobs: jobs.unwrap_or(1),
    }))
}

struct ParsedSuiteFlags {
    scenarios_dir: PathBuf,
    profiles_dir: PathBuf,
    scenarios: Vec<String>,
    seeds: Option<Vec<u64>>,
    extra_seeds: Option<Vec<u64>>,
    seed_set_id: Option<String>,
    jobs: usize,
    output: Option<PathBuf>,
}

enum SuiteParseOutcome {
    Help,
    Flags(ParsedSuiteFlags),
}

fn parse_suite_flags(
    subcommand: &str,
    default_scenarios_dir: &str,
    allow_extra_seeds: bool,
    items: &[String],
) -> Result<SuiteParseOutcome, CliError> {
    let mut scenarios_dir: Option<PathBuf> = None;
    let mut profiles_dir: Option<PathBuf> = None;
    let mut scenarios: Vec<String> = Vec::new();
    let mut seen_scenarios: BTreeSet<String> = BTreeSet::new();
    let mut seeds_raw: Option<String> = None;
    let mut extra_seeds_raw: Option<String> = None;
    let mut seed_set_id: Option<String> = None;
    let mut jobs: Option<usize> = None;
    let mut output: Option<PathBuf> = None;

    let mut idx = 0;
    while idx < items.len() {
        let token = items[idx].as_str();
        if token == "-h" || token == "--help" {
            return Ok(SuiteParseOutcome::Help);
        }

        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (token, None),
        };

        match flag {
            "--scenarios-dir" => {
                if scenarios_dir.is_some() {
                    return Err(CliError::new("--scenarios-dir specified more than once"));
                }
                scenarios_dir = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--scenarios-dir",
                )?));
            }
            "--profiles-dir" => {
                if profiles_dir.is_some() {
                    return Err(CliError::new("--profiles-dir specified more than once"));
                }
                profiles_dir = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--profiles-dir",
                )?));
            }
            "--scenario" => {
                let name = take_flag_value(items, &mut idx, inline_val, "--scenario")?;
                if name.trim().is_empty() {
                    return Err(CliError::new("--scenario requires a non-empty value"));
                }
                if !seen_scenarios.insert(name.clone()) {
                    return Err(CliError::new(format!(
                        "--scenario '{name}' specified more than once"
                    )));
                }
                scenarios.push(name);
            }
            "--seeds" => {
                if seeds_raw.is_some() {
                    return Err(CliError::new("--seeds specified more than once"));
                }
                seeds_raw = Some(take_flag_value(items, &mut idx, inline_val, "--seeds")?);
            }
            "--extra-seeds" if allow_extra_seeds => {
                if extra_seeds_raw.is_some() {
                    return Err(CliError::new("--extra-seeds specified more than once"));
                }
                extra_seeds_raw = Some(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--extra-seeds",
                )?);
            }
            "--seed-set-id" => {
                if seed_set_id.is_some() {
                    return Err(CliError::new("--seed-set-id specified more than once"));
                }
                seed_set_id = Some(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--seed-set-id",
                )?);
            }
            "--jobs" => {
                if jobs.is_some() {
                    return Err(CliError::new("--jobs specified more than once"));
                }
                let raw = take_flag_value(items, &mut idx, inline_val, "--jobs")?;
                jobs = Some(parse_jobs_value(&raw)?);
            }
            "--output" => {
                if output.is_some() {
                    return Err(CliError::new("--output specified more than once"));
                }
                output = Some(PathBuf::from(take_flag_value(
                    items, &mut idx, inline_val, "--output",
                )?));
            }
            unknown => {
                return Err(CliError::new(format!(
                    "unknown argument '{unknown}' for '{subcommand}'\n\n{}",
                    usage_text()
                )));
            }
        }
        idx += 1;
    }

    let seeds = match seeds_raw {
        Some(raw) => Some(parse_seed_list_for_flag(&raw, "--seeds")?),
        None => None,
    };
    let extra_seeds = match extra_seeds_raw {
        Some(raw) => Some(parse_seed_list_for_flag(&raw, "--extra-seeds")?),
        None => None,
    };

    Ok(SuiteParseOutcome::Flags(ParsedSuiteFlags {
        scenarios_dir: scenarios_dir.unwrap_or_else(|| PathBuf::from(default_scenarios_dir)),
        profiles_dir: profiles_dir.unwrap_or_else(|| PathBuf::from("scenarios/profiles")),
        scenarios,
        seeds,
        extra_seeds,
        seed_set_id,
        jobs: jobs.unwrap_or(1),
        output,
    }))
}

fn parse_smoke_args(items: &[String]) -> Result<CliCommand, CliError> {
    match parse_suite_flags("smoke", "scenarios/smoke", false, items)? {
        SuiteParseOutcome::Help => Ok(CliCommand::Help),
        SuiteParseOutcome::Flags(f) => Ok(CliCommand::Smoke(SmokeArgs {
            scenarios_dir: f.scenarios_dir,
            profiles_dir: f.profiles_dir,
            scenarios: f.scenarios,
            seeds: f.seeds,
            seed_set_id: f.seed_set_id,
            jobs: f.jobs,
            output: f.output,
        })),
    }
}

fn parse_full_args(items: &[String]) -> Result<CliCommand, CliError> {
    match parse_suite_flags("full", "scenarios/full", false, items)? {
        SuiteParseOutcome::Help => Ok(CliCommand::Help),
        SuiteParseOutcome::Flags(f) => Ok(CliCommand::Full(FullArgs {
            scenarios_dir: f.scenarios_dir,
            profiles_dir: f.profiles_dir,
            scenarios: f.scenarios,
            seeds: f.seeds,
            seed_set_id: f.seed_set_id,
            jobs: f.jobs,
            output: f.output,
        })),
    }
}

fn parse_holdout_args(items: &[String]) -> Result<CliCommand, CliError> {
    match parse_suite_flags("holdout", "scenarios/holdout", true, items)? {
        SuiteParseOutcome::Help => Ok(CliCommand::Help),
        SuiteParseOutcome::Flags(f) => Ok(CliCommand::Holdout(HoldoutArgs {
            scenarios_dir: f.scenarios_dir,
            profiles_dir: f.profiles_dir,
            scenarios: f.scenarios,
            seeds: f.seeds,
            extra_seeds: f.extra_seeds,
            seed_set_id: f.seed_set_id,
            jobs: f.jobs,
            output: f.output,
        })),
    }
}

fn parse_compare_args(items: &[String]) -> Result<CliCommand, CliError> {
    let mut baseline: Option<PathBuf> = None;
    let mut candidate: Option<PathBuf> = None;
    let mut thresholds: Option<PathBuf> = None;
    let mut markdown_out: Option<PathBuf> = None;
    let mut json_out: Option<PathBuf> = None;
    let mut allow_rebaseline_audit = false;

    let mut idx = 0;
    while idx < items.len() {
        let token = items[idx].as_str();
        if token == "-h" || token == "--help" {
            return Ok(CliCommand::Help);
        }

        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (token, None),
        };

        match flag {
            "--baseline" => {
                if baseline.is_some() {
                    return Err(CliError::new("--baseline specified more than once"));
                }
                baseline = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--baseline",
                )?));
            }
            "--candidate" => {
                if candidate.is_some() {
                    return Err(CliError::new("--candidate specified more than once"));
                }
                candidate = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--candidate",
                )?));
            }
            "--thresholds" => {
                if thresholds.is_some() {
                    return Err(CliError::new("--thresholds specified more than once"));
                }
                thresholds = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--thresholds",
                )?));
            }
            "--markdown-out" => {
                if markdown_out.is_some() {
                    return Err(CliError::new("--markdown-out specified more than once"));
                }
                markdown_out = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--markdown-out",
                )?));
            }
            "--json-out" => {
                if json_out.is_some() {
                    return Err(CliError::new("--json-out specified more than once"));
                }
                json_out = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--json-out",
                )?));
            }
            "--allow-rebaseline-audit" => {
                if inline_val.is_some() {
                    return Err(CliError::new(
                        "--allow-rebaseline-audit does not take a value",
                    ));
                }
                allow_rebaseline_audit = true;
            }
            unknown => {
                return Err(CliError::new(format!(
                    "unknown argument '{unknown}' for 'compare'\n\n{}",
                    usage_text()
                )));
            }
        }
        idx += 1;
    }

    let baseline = baseline.ok_or_else(|| CliError::new("missing required flag --baseline"))?;
    let candidate = candidate.ok_or_else(|| CliError::new("missing required flag --candidate"))?;
    let thresholds =
        thresholds.ok_or_else(|| CliError::new("missing required flag --thresholds"))?;

    Ok(CliCommand::Compare(CompareArgs {
        baseline,
        candidate,
        thresholds,
        markdown_out,
        json_out,
        allow_rebaseline_audit,
    }))
}

fn parse_record_args(items: &[String]) -> Result<CliCommand, CliError> {
    let mut id: Option<String> = None;
    let mut title: Option<String> = None;
    let mut suite: Option<String> = None;
    let mut baseline: Option<PathBuf> = None;
    let mut previous: Option<PathBuf> = None;
    let mut thresholds: Option<PathBuf> = None;
    let mut out: Option<PathBuf> = None;
    let mut adr: Option<String> = None;
    let mut pr: Option<String> = None;
    let mut rebaseline_id: Option<String> = None;
    let mut definition_overrides: BTreeMap<MetricSelector, String> = BTreeMap::new();
    let mut amendment_overrides: BTreeMap<MetricSelector, String> = BTreeMap::new();
    let mut milestone_amendment: Option<String> = None;
    let mut notes: Option<String> = None;

    let mut idx = 0;
    while idx < items.len() {
        let token = items[idx].as_str();
        if token == "-h" || token == "--help" {
            return Ok(CliCommand::Help);
        }

        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (token, None),
        };

        match flag {
            "--id" => {
                if id.is_some() {
                    return Err(CliError::new("--id specified more than once"));
                }
                let raw = take_flag_value(items, &mut idx, inline_val, "--id")?;
                validate_milestone_id(&raw).map_err(|e| CliError::new(e.to_string()))?;
                id = Some(raw);
            }
            "--title" => {
                if title.is_some() {
                    return Err(CliError::new("--title specified more than once"));
                }
                let raw = take_flag_value(items, &mut idx, inline_val, "--title")?;
                if raw.trim().is_empty() {
                    return Err(CliError::new("--title requires a non-empty value"));
                }
                title = Some(raw);
            }
            "--suite" => {
                if suite.is_some() {
                    return Err(CliError::new("--suite specified more than once"));
                }
                let raw = take_flag_value(items, &mut idx, inline_val, "--suite")?;
                let norm = normalize_suite_name(&raw).map_err(|e| CliError::new(e.to_string()))?;
                suite = Some(norm.to_owned());
            }
            "--baseline" => {
                if baseline.is_some() {
                    return Err(CliError::new("--baseline specified more than once"));
                }
                baseline = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--baseline",
                )?));
            }
            "--previous" => {
                if previous.is_some() {
                    return Err(CliError::new("--previous specified more than once"));
                }
                previous = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--previous",
                )?));
            }
            "--thresholds" => {
                if thresholds.is_some() {
                    return Err(CliError::new("--thresholds specified more than once"));
                }
                thresholds = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--thresholds",
                )?));
            }
            "--out" => {
                if out.is_some() {
                    return Err(CliError::new("--out specified more than once"));
                }
                out = Some(PathBuf::from(take_flag_value(
                    items, &mut idx, inline_val, "--out",
                )?));
            }
            "--adr" => {
                if adr.is_some() {
                    return Err(CliError::new("--adr specified more than once"));
                }
                let raw = take_flag_value(items, &mut idx, inline_val, "--adr")?;
                if raw.trim().is_empty() {
                    return Err(CliError::new("--adr requires a non-empty value"));
                }
                adr = Some(raw);
            }
            "--pr" => {
                if pr.is_some() {
                    return Err(CliError::new("--pr specified more than once"));
                }
                let raw = take_flag_value(items, &mut idx, inline_val, "--pr")?;
                if raw.trim().is_empty() {
                    return Err(CliError::new("--pr requires a non-empty value"));
                }
                pr = Some(raw);
            }
            "--rebaseline-id" => {
                if rebaseline_id.is_some() {
                    return Err(CliError::new("--rebaseline-id specified more than once"));
                }
                let raw = take_flag_value(items, &mut idx, inline_val, "--rebaseline-id")?;
                if raw.trim().is_empty() {
                    return Err(CliError::new("--rebaseline-id requires a non-empty value"));
                }
                rebaseline_id = Some(raw);
            }
            "--definition-override" => {
                let raw = take_flag_value(items, &mut idx, inline_val, "--definition-override")?;
                let Some((sel_raw, def_id)) = raw.split_once('=') else {
                    return Err(CliError::new(format!(
                        "invalid --definition-override '{raw}' (expected '<dimension>[.<metric>]=<definition_id>')"
                    )));
                };
                if def_id.trim().is_empty() {
                    return Err(CliError::new(
                        "--definition-override requires a non-empty definition id after '='",
                    ));
                }
                let sel = MetricSelector::parse(sel_raw)
                    .map_err(|e| CliError::new(format!("invalid --definition-override: {e}")))?;
                if definition_overrides
                    .insert(sel.clone(), def_id.trim().to_owned())
                    .is_some()
                {
                    return Err(CliError::new(format!(
                        "duplicate --definition-override for selector '{sel_raw}'"
                    )));
                }
            }
            "--amendment" => {
                let raw = take_flag_value(items, &mut idx, inline_val, "--amendment")?;
                if let Some((sel_raw, am_ref)) = raw.split_once('=') {
                    if am_ref.trim().is_empty() {
                        return Err(CliError::new(
                            "--amendment requires a non-empty amendment reference after '='",
                        ));
                    }
                    let sel = MetricSelector::parse(sel_raw)
                        .map_err(|e| CliError::new(format!("invalid --amendment: {e}")))?;
                    if amendment_overrides
                        .insert(sel, am_ref.trim().to_owned())
                        .is_some()
                    {
                        return Err(CliError::new(format!(
                            "duplicate --amendment for selector '{sel_raw}'"
                        )));
                    }
                } else {
                    if raw.trim().is_empty() {
                        return Err(CliError::new("--amendment requires a non-empty value"));
                    }
                    if milestone_amendment.is_some() {
                        return Err(CliError::new(
                            "unscoped --amendment specified more than once",
                        ));
                    }
                    milestone_amendment = Some(raw.trim().to_owned());
                }
            }
            "--notes" => {
                if notes.is_some() {
                    return Err(CliError::new("--notes specified more than once"));
                }
                let raw = take_flag_value(items, &mut idx, inline_val, "--notes")?;
                if raw.trim().is_empty() {
                    return Err(CliError::new("--notes requires a non-empty value"));
                }
                notes = Some(raw);
            }
            unknown => {
                return Err(CliError::new(format!(
                    "unknown argument '{unknown}' for 'record'\n\n{}",
                    usage_text()
                )));
            }
        }
        idx += 1;
    }

    let id = id.ok_or_else(|| CliError::new("missing required flag --id"))?;
    let title = title.ok_or_else(|| CliError::new("missing required flag --title"))?;
    let suite = suite.ok_or_else(|| CliError::new("missing required flag --suite"))?;
    let baseline = baseline.ok_or_else(|| CliError::new("missing required flag --baseline"))?;
    let thresholds =
        thresholds.ok_or_else(|| CliError::new("missing required flag --thresholds"))?;
    let out = out.ok_or_else(|| CliError::new("missing required flag --out"))?;

    Ok(CliCommand::Record(RecordArgs {
        id,
        title,
        suite,
        baseline,
        previous,
        thresholds,
        out,
        adr,
        pr,
        rebaseline_id,
        definition_overrides,
        amendment_overrides,
        milestone_amendment,
        notes,
    }))
}

fn parse_history_args(items: &[String]) -> Result<CliCommand, CliError> {
    let mut records_dir: Option<PathBuf> = None;
    let mut thresholds: Option<PathBuf> = None;
    let mut out: Option<PathBuf> = None;
    let mut check = false;

    let mut idx = 0;
    while idx < items.len() {
        let token = items[idx].as_str();
        if token == "-h" || token == "--help" {
            return Ok(CliCommand::Help);
        }

        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (token, None),
        };

        match flag {
            "--records-dir" => {
                if records_dir.is_some() {
                    return Err(CliError::new("--records-dir specified more than once"));
                }
                records_dir = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--records-dir",
                )?));
            }
            "--thresholds" => {
                if thresholds.is_some() {
                    return Err(CliError::new("--thresholds specified more than once"));
                }
                thresholds = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--thresholds",
                )?));
            }
            "--out" => {
                if out.is_some() {
                    return Err(CliError::new("--out specified more than once"));
                }
                out = Some(PathBuf::from(take_flag_value(
                    items, &mut idx, inline_val, "--out",
                )?));
            }
            "--check" => {
                if inline_val.is_some() {
                    return Err(CliError::new("--check does not take a value"));
                }
                check = true;
            }
            unknown => {
                return Err(CliError::new(format!(
                    "unknown argument '{unknown}' for 'history'\n\n{}",
                    usage_text()
                )));
            }
        }
        idx += 1;
    }

    Ok(CliCommand::History(HistoryArgs {
        records_dir: records_dir.unwrap_or_else(|| PathBuf::from("scorecard/records")),
        thresholds: thresholds.unwrap_or_else(|| PathBuf::from("scorecard/thresholds.json")),
        out: out.unwrap_or_else(|| PathBuf::from("scorecard/HISTORY.md")),
        check,
    }))
}

/// Parse a comma-separated list of unique `u64` seeds (allowing inclusive
/// `start..=end` ranges). Preserve input order, reject overlaps within a
/// list, and limit each range to 10,000 seeds.
pub fn parse_seed_list(raw: &str) -> Result<Vec<u64>, CliError> {
    parse_seed_list_for_flag(raw, "--seeds")
}

fn parse_seed_list_for_flag(raw: &str, flag_name: &str) -> Result<Vec<u64>, CliError> {
    parse_bounded_seeds(raw, flag_name, usize::MAX)
}

pub(crate) fn parse_bounded_seeds(
    raw: &str,
    flag_name: &str,
    limit: usize,
) -> Result<Vec<u64>, CliError> {
    let mut seeds = Vec::new();
    let mut seen = BTreeSet::new();

    for part in raw.split(',') {
        let token = part.trim();
        if token.is_empty() {
            return Err(CliError::new(format!(
                "invalid empty seed entry in {flag_name} '{raw}'"
            )));
        }
        let range = if let Some((start_str, end_str)) = token.split_once("..=") {
            let start = start_str
                .trim()
                .parse::<u64>()
                .map_err(|_| CliError::new(format!("invalid seed range start in '{token}'")))?;
            let end = end_str
                .trim()
                .parse::<u64>()
                .map_err(|_| CliError::new(format!("invalid seed range end in '{token}'")))?;
            if start > end {
                return Err(CliError::new(format!(
                    "invalid seed range '{token}': start {start} > end {end}"
                )));
            }
            let span = end - start;
            if span >= MAX_RANGE_SEEDS {
                return Err(CliError::new(format!(
                    "seed range '{token}' exceeds maximum {MAX_RANGE_SEEDS} seeds per range"
                )));
            }
            start..=end
        } else {
            let seed = token
                .parse::<u64>()
                .map_err(|_| CliError::new(format!("invalid u64 seed '{token}'")))?;
            seed..=seed
        };
        for seed in range {
            if seeds.len() == limit {
                return Err(CliError::new(format!("{flag_name} exceeds {limit} seeds")));
            }
            if !seen.insert(seed) {
                return Err(CliError::new(format!(
                    "duplicate seed {seed} in {flag_name}"
                )));
            }
            seeds.push(seed);
        }
    }

    if seeds.is_empty() {
        return Err(CliError::new(format!(
            "{flag_name} must specify at least one seed"
        )));
    }

    Ok(seeds)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_run_flags_and_seed_ranges() {
        let cmd = parse_cli_args([
            "run",
            "--scenario",
            "smoke.json",
            "--profile=tor.json",
            "--seeds",
            "1000..=1002,2000",
            "--jobs",
            "2",
            "--output",
            "out.json",
            "--seed-set-id=pr-smoke-v1",
        ])
        .expect("valid args");

        assert_eq!(
            cmd,
            CliCommand::Run(RunArgs {
                scenario: PathBuf::from("smoke.json"),
                profile: PathBuf::from("tor.json"),
                seeds: vec![1000, 1001, 1002, 2000],
                output: Some(PathBuf::from("out.json")),
                seed_set_id: Some("pr-smoke-v1".to_owned()),
                jobs: 2,
            })
        );
    }

    #[test]
    fn parses_smoke_full_holdout_and_compare_flags() {
        let smoke_default = parse_cli_args(["smoke"]).expect("default smoke");
        assert_eq!(
            smoke_default,
            CliCommand::Smoke(SmokeArgs {
                scenarios_dir: PathBuf::from("scenarios/smoke"),
                profiles_dir: PathBuf::from("scenarios/profiles"),
                scenarios: Vec::new(),
                seeds: None,
                seed_set_id: None,
                jobs: 1,
                output: None,
            })
        );

        let smoke_filtered = parse_cli_args([
            "smoke",
            "--scenario",
            "stage1-opening-speed",
            "--scenario=stage2-edits",
            "--jobs=4",
        ])
        .expect("filtered smoke");
        assert_eq!(
            smoke_filtered,
            CliCommand::Smoke(SmokeArgs {
                scenarios_dir: PathBuf::from("scenarios/smoke"),
                profiles_dir: PathBuf::from("scenarios/profiles"),
                scenarios: vec!["stage1-opening-speed".to_owned(), "stage2-edits".to_owned()],
                seeds: None,
                seed_set_id: None,
                jobs: 4,
                output: None,
            })
        );

        let full_default = parse_cli_args(["full"]).expect("default full");
        assert_eq!(
            full_default,
            CliCommand::Full(FullArgs {
                scenarios_dir: PathBuf::from("scenarios/full"),
                profiles_dir: PathBuf::from("scenarios/profiles"),
                scenarios: Vec::new(),
                seeds: None,
                seed_set_id: None,
                jobs: 1,
                output: None,
            })
        );

        let holdout = parse_cli_args([
            "holdout",
            "--scenario",
            "h-churn",
            "--seeds",
            "90000..=90001",
            "--extra-seeds=95000,95001..=95002",
            "--jobs",
            "3",
            "--output",
            "holdout.json",
        ])
        .expect("valid holdout args");
        assert_eq!(
            holdout,
            CliCommand::Holdout(HoldoutArgs {
                scenarios_dir: PathBuf::from("scenarios/holdout"),
                profiles_dir: PathBuf::from("scenarios/profiles"),
                scenarios: vec!["h-churn".to_owned()],
                seeds: Some(vec![90000, 90001]),
                extra_seeds: Some(vec![95000, 95001, 95002]),
                seed_set_id: None,
                jobs: 3,
                output: Some(PathBuf::from("holdout.json")),
            })
        );

        let compare = parse_cli_args([
            "compare",
            "--baseline",
            "base.json",
            "--candidate=cand.json",
            "--thresholds",
            "thresholds.json",
            "--markdown-out",
            "diff.md",
            "--json-out=diff.json",
            "--allow-rebaseline-audit",
        ])
        .expect("valid compare args");
        assert_eq!(
            compare,
            CliCommand::Compare(CompareArgs {
                baseline: PathBuf::from("base.json"),
                candidate: PathBuf::from("cand.json"),
                thresholds: PathBuf::from("thresholds.json"),
                markdown_out: Some(PathBuf::from("diff.md")),
                json_out: Some(PathBuf::from("diff.json")),
                allow_rebaseline_audit: true,
            })
        );
    }

    #[test]
    fn parses_record_and_history_flags() {
        let rec = parse_cli_args([
            "record",
            "--id",
            "0002-stage2-baseline",
            "--title",
            "Stage 2 baseline",
            "--suite",
            "smoke",
            "--baseline",
            "scorecard/baselines/smoke.json",
            "--previous=scorecard/records/0001-stage1-baseline.json",
            "--thresholds",
            "scorecard/thresholds.json",
            "--out",
            "scorecard/records/0002-stage2-baseline.json",
            "--adr",
            "ADR 0008",
            "--pr=#121",
            "--rebaseline-id",
            "stage2-v1",
            "--definition-override",
            "durability.data_loss_fraction=durability.data_loss_fraction.ec.v2",
            "--amendment",
            "durability=ADR 0008#78",
            "--notes",
            "Stage 2 baseline lock",
        ])
        .expect("valid record args");

        match rec {
            CliCommand::Record(args) => {
                assert_eq!(args.id, "0002-stage2-baseline");
                assert_eq!(args.title, "Stage 2 baseline");
                assert_eq!(args.suite, "pr_smoke");
                assert_eq!(
                    args.previous,
                    Some(PathBuf::from("scorecard/records/0001-stage1-baseline.json"))
                );
                assert_eq!(args.adr.as_deref(), Some("ADR 0008"));
                assert_eq!(args.pr.as_deref(), Some("#121"));
                assert_eq!(args.rebaseline_id.as_deref(), Some("stage2-v1"));
                assert_eq!(
                    args.definition_overrides
                        .get(&MetricSelector::DimensionMetric(
                            "durability".to_owned(),
                            "data_loss_fraction".to_owned()
                        )),
                    Some(&"durability.data_loss_fraction.ec.v2".to_owned())
                );
                assert_eq!(
                    args.amendment_overrides
                        .get(&MetricSelector::Dimension("durability".to_owned())),
                    Some(&"ADR 0008#78".to_owned())
                );
                assert_eq!(args.notes.as_deref(), Some("Stage 2 baseline lock"));
            }
            other => panic!("expected Record, got {other:?}"),
        }

        let hist_default = parse_cli_args(["history"]).expect("default history");
        assert_eq!(
            hist_default,
            CliCommand::History(HistoryArgs {
                records_dir: PathBuf::from("scorecard/records"),
                thresholds: PathBuf::from("scorecard/thresholds.json"),
                out: PathBuf::from("scorecard/HISTORY.md"),
                check: false,
            })
        );

        let hist_check = parse_cli_args([
            "history",
            "--records-dir",
            "r",
            "--thresholds=t.json",
            "--out",
            "H.md",
            "--check",
        ])
        .expect("history check args");
        assert_eq!(
            hist_check,
            CliCommand::History(HistoryArgs {
                records_dir: PathBuf::from("r"),
                thresholds: PathBuf::from("t.json"),
                out: PathBuf::from("H.md"),
                check: true,
            })
        );

        assert!(parse_cli_args(["record", "--id", "bad id"]).is_err());
        assert!(parse_cli_args(["history", "--check=true"]).is_err());
    }

    #[test]
    fn rejects_invalid_seeds_jobs_filters_and_extra_seeds_misuse() {
        assert!(parse_seed_list("1,2,1").is_err());
        assert!(parse_seed_list("5..=3").is_err());
        assert!(parse_seed_list("").is_err());
        assert!(parse_cli_args(["run", "--scenario", "a.json"]).is_err());
        assert!(parse_cli_args(["compare", "--baseline", "a.json"]).is_err());
        assert!(parse_cli_args(["unknown"]).is_err());
        assert!(parse_cli_args(["smoke", "--jobs", "0"]).is_err());
        assert!(parse_cli_args(["full", "--jobs", "257"]).is_err());
        assert!(parse_cli_args(["holdout", "--jobs", "abc"]).is_err());
        assert!(parse_cli_args(["smoke", "--scenario", "a", "--scenario", "a"]).is_err());
        assert!(parse_cli_args(["smoke", "--scenario", "   "]).is_err());
        assert!(parse_cli_args(["smoke", "--extra-seeds", "95000"]).is_err());
        assert!(parse_cli_args(["full", "--extra-seeds", "95000"]).is_err());
        assert!(parse_cli_args(["holdout", "--extra-seeds", "95000,95000"]).is_err());
        assert!(parse_cli_args(["holdout", "--extra-seeds", "9..=2"]).is_err());
    }
}
