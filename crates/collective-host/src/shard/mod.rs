//! Local deduplicating shard admission, in-place repair, durable `ShardId`
//! quarantine, and shared-object-safe shard release for [`crate::Host`]
//! (ADR 0014).
//!
//! Operates strictly on bare [`collective_object::ShardId`], bare
//! [`collective_object::Cid`], host-visible [`collective_object::ObjectEnvelope`]
//! `links`, and namespaced [`collective_storage::LocalStore`] metadata — zero
//! decryption keys, zero `ObjectRef` capabilities, zero application entity
//! schemas, and zero signed-head requirements.

pub mod admission;
pub mod config;
pub mod error;
pub mod fetch;
pub mod intake;
pub mod metadata;
mod pipeline;
pub mod quarantine;
pub mod release;
pub mod state;

pub use config::{
    DEFAULT_SHARD_MAX_BATCH_ITEMS, DEFAULT_SHARD_MAX_RETRIES_PER_ITEM,
    DEFAULT_SHARD_MAX_TOTAL_RETRIES, DEFAULT_SHARD_MAX_TOTAL_WIRE_BYTES, ShardAcceptanceCapKind,
    ShardAcceptanceCaps, ShardAdmissionOptions, ShardAdmissionOutcome, ShardAdmissionTelemetry,
    ShardIntakeCaps, ShardReleaseOptions, ShardReleaseOutcome, ShardRetentionStatus,
};
pub use error::{
    ShardAdmissionError, ShardFetchError, ShardReleaseError, ShardRollbackFailure,
    ShardRollbackOperation,
};
pub use fetch::{
    FetchedShardObject, FetchedShardObjectBatch, FetchedShardRecord, PeerObjectShardFetchSource,
    ShardFetchRequest, ShardFetchSource,
};
pub use metadata::{
    QUARANTINE_RECORD_LEN, QUARANTINE_RECORD_VERSION_DRAFT_V1, RETAINED_SHARD_RECORD_LEN,
    RETAINED_SHARD_RECORD_VERSION_DRAFT_V1, RetainedShardKind, RetainedShardRecord,
    SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_QUARANTINE_NAMESPACE,
    SHARD_RETENTION_NAMESPACE, ShardQuarantineReason, ShardQuarantineRecord,
};
pub use pipeline::ShardFetchPipeline;
pub use state::CacheReservationGuard;
