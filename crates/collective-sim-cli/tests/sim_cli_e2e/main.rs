//! End-to-end integration tests and separate-process identical-seed
//! determinism verification for `collective-sim-cli` (ADRs 0005, 0007, 0008).
//!
//! Submodules:
//! - `harness`: shared CLI execution, temp-directory, SHA-256, canonical
//!   sorted-key `TestJson` parser, committed-file discovery, and link-profile
//!   fixture helpers.
//! - `stage1_library`: Stage 1 Oak/Pine wire-byte fixture helpers and core
//!   library/CLI E2E tests.
//! - `library_replay`: opt-in application vectors and mixed-layout citations.
//! - `smoke_and_compare`: committed Stage 2 scorecard artifact verification,
//!   compare failure diagnostics, and `compare` CLI enforcement tests.
//! - `stage2_dag`: Stage 2 synthetic generic-DAG dual-profile determinism,
//!   durability/hosting-cost, edit-cost/Dimensions 1–4 compare, and shared-DAG
//!   determinism/validation tests.
//! - `committed_scenarios`: committed Full ADR, Stage 2 smoke, and Holdout
//!   manifest validation, isolation, and determinism tests.
//! - `filesystem_read`: independent snapshot reconstruction and paired replay.
//! - `filesystem_corpus`: frozen logical histories, reads and public identity controls.
//! - `bootstrap`: first-peer reachability, path verification and wire audit.
//! - `calendar`: opt-in 90-day replay, partitions and evidence validation.
//! - `reconnect`: scoped identity, return deadlines and update accounting.
//! - `transfer`: public shard reconstruction and paired source-loss accounting.

#[allow(dead_code)]
#[path = "../../src/config/mod.rs"]
mod config;
#[allow(dead_code)]
#[path = "../../src/dag_workload.rs"]
mod dag_workload;
#[allow(dead_code)]
#[path = "../../src/fixture.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "../../src/json.rs"]
mod json;

mod absence;
mod bootstrap;
mod calendar;
mod committed_scenarios;
mod coordination;
mod filesystem_adaptive;
mod filesystem_corpus;
mod filesystem_read;
mod harness;
mod library_replay;
mod recipient;
mod reconnect;
mod recovery;
mod sensitivity;
mod shard_experiment;
mod smoke_and_compare;
mod stage1_library;
mod stage2_dag;
mod transfer;
