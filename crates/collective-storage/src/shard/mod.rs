//! Blind-host shard inventory completeness, structural completeness, and
//! header-only edition coverage (ADR 0014).
//!
//! Separates the first three ADR 0014 verification claims over verified
//! [`collective_object::ShardDescriptor`] and canonical paged Merkle manifest
//! pages, strictly over bare [`collective_object::Cid`] values and host-visible
//! [`collective_object::ObjectEnvelope`] `links` without decryption keys or
//! application entity schemas:
//!
//! 1. **Inventory complete ([`inventory`]):** verifies every manifest page
//!    from `manifest_root` against ADR 0014's bounded canonical tree-layout
//!    rules and confirms every `ManifestEntry { object_cid, raw_byte_length }`
//!    passes both its bare-CID hash check and exact `raw_byte_length`.
//! 2. **Structurally complete ([`structural`]):** inventory-complete plus
//!    parsing every owned object's visible `ObjectEnvelope::links` to prove
//!    acyclicity, exact zero-in-degree antichain `entry_roots`, exact BFS
//!    reachability of `M(S)` stopping at `stop_boundaries`, and exact external
//!    boundary equality.
//! 3. **Edition covered ([`coverage`]):** header-only boundary-handoff closure,
//!    reachability from `edition_root`, and explicit shard-handoff acyclicity
//!    across a finite set of valid descriptors.
//!
//! The fourth ADR 0014 claim — **durable retention** across
//! [`crate::LocalStore::flush`] — is intentionally separate and never asserted
//! by any inventory, structural, or header-only coverage report in this module.

pub mod coverage;
pub mod error;
pub mod inventory;
pub mod structural;

pub use coverage::{
    EditionCoverageReport, verify_edition_coverage, verify_edition_coverage_with_layout,
    verify_edition_coverage_with_policy,
};
pub use error::{
    EditionCoverageError, EditionCoverageFault, ShardVerificationError, ShardVerificationFault,
};
pub use inventory::{
    FnRawObjectLookup, RawObjectLookup, ShardInventoryReport, ShardInventoryStatus,
    verify_shard_inventory, verify_shard_inventory_in_store,
    verify_shard_inventory_in_store_with_policy, verify_shard_inventory_with_layout,
    verify_shard_inventory_with_policy,
};
pub use structural::{
    ShardStructuralReport, ShardStructuralStatus, verify_shard_link_graph,
    verify_shard_link_graph_with_layout, verify_shard_link_graph_with_policy,
    verify_shard_structural, verify_shard_structural_in_store,
    verify_shard_structural_in_store_with_policy, verify_shard_structural_with_layout,
    verify_shard_structural_with_policy,
};
