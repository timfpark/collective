//! Runtime-neutral [`LocalStore`] and [`StoreProtection`] contracts and
//! deterministic memory doubles for Collective. Helpers cover capacity
//! budgets, link-graph completeness, local partition experiments, blind shard
//! verification and mark-and-sweep garbage collection planning (ADRs 0001,
//! 0003, 0005, 0006, 0007, 0008, 0010, 0013, 0014, 0025 and 0026).
//!
//! `collective-storage` (`kind = "contract"`, `runtime = "deterministic"`)
//! depends strictly on `collective-object` and `collective-runtime` — never on
//! `collective-transport` — and keys immutable objects solely by bare
//! [`collective_object::Cid`] without decryption keys or `ObjectRef`
//! capabilities.

pub mod budget;
pub mod completeness;
pub mod contract;
pub mod error;
pub mod gc;
pub mod memory;
pub mod metadata;
pub mod partition;
pub mod pending;
pub mod protection;
pub mod shard;
pub mod shard_index;

pub use budget::{
    CapacityBudget, EvictionCandidate, EvictionPlan, StorageUsage, len_to_u64,
    metadata_entry_bytes, pin_record_bytes, validate_delete_allowed,
};
pub use completeness::{
    CompletenessError, CompletenessStatus, EnvelopeLookup, FnEnvelopeLookup, LinkGraphReport,
    evaluate_completeness, evaluate_completeness_with_policy, inspect_link_graph,
    inspect_link_graph_with_policy,
};
pub use contract::{LocalStore, VerifiedGeneration};
pub use error::{LocalStoreError, ProtectionError};
pub use gc::{
    GcPlanError, GcReachabilityBlocker, GcRetention, GcStorePlanError, GcSweepPlan, GcSweepPlanner,
    plan_gc_sweep, plan_gc_sweep_in_store, plan_gc_sweep_in_store_with_policy,
    plan_gc_sweep_with_policy,
};
pub use memory::{MemoryLocalStore, ProtectedMemoryStore, ProtectionCut};
pub use metadata::{InvalidMetadataNamespace, MAX_METADATA_NAMESPACE_BYTES, MetadataNamespace};
pub use partition::{
    CutHeuristic, ImplicitCut, Partition, PartitionConfig, PartitionCut, PartitionError,
    RootPolicy, partition_dag, verify_implicit_coverage,
};
pub use pending::{
    LOCAL_COMMITS_NAMESPACE, PendingLocalCommitTip, decode_pending_local_commit_tip,
    encode_pending_local_commit_tip,
};
pub use protection::{
    CheckpointId, LookupToken, RecordContext, RecordKey, RecordPurpose, RecoveryOutcome,
    SealedInventory, StoreIdentity, StoreKeyProvider, StoreProtection, StoreRecord,
};
pub use shard::{
    EditionCoverageError, EditionCoverageFault, EditionCoverageReport, FnRawObjectLookup,
    RawObjectLookup, ShardInventoryReport, ShardInventoryStatus, ShardStructuralReport,
    ShardStructuralStatus, ShardVerificationError, ShardVerificationFault, verify_edition_coverage,
    verify_edition_coverage_with_layout, verify_edition_coverage_with_policy,
    verify_shard_inventory, verify_shard_inventory_in_store,
    verify_shard_inventory_in_store_with_policy, verify_shard_inventory_with_layout,
    verify_shard_inventory_with_policy, verify_shard_link_graph,
    verify_shard_link_graph_with_layout, verify_shard_link_graph_with_policy,
    verify_shard_structural, verify_shard_structural_in_store,
    verify_shard_structural_in_store_with_policy, verify_shard_structural_with_layout,
    verify_shard_structural_with_policy,
};
