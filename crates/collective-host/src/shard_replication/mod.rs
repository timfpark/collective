//! Full-copy shard replication, peer shard discovery/announcement, and
//! post-departure repair reconciliation over explicitly supplied bare-`ShardId`
//! cuts (ADR 0006, ADR 0008, ADR 0014).
//!
//! Opt-in via [`crate::HostConfig::with_shard_replication`]; whole-DAG
//! replication ([`crate::ReplicationConfig`]) remains the untouched Stage 2
//! default so locked Stage 2 baselines never shift.

pub mod config;
pub mod engine;
pub mod state;

pub use config::{
    AnnounceShardOutcome, DEFAULT_MAX_RELEASED_SHARDS, DEFAULT_MAX_TRACKED_SHARDS,
    DEFAULT_SHARD_RECONCILE_INTERVAL, DEFAULT_SHARD_REPLICATION_K_TARGET,
    DEFAULT_SHARD_WAKE_JITTER_MAX, MAX_TRACKED_SHARDS_LIMIT, ShardProtocolStateDiagnostics,
    ShardReconciliationAction, ShardReconciliationReport, ShardReplicationConfig,
    ShardReplicationError, ShardReplicationStats, SingleShardReconciliationReport,
};
pub use engine::BuiltShardFetchSource;
pub(crate) use engine::ShardReplicationEngine;
pub(crate) use state::ShardControlState;
