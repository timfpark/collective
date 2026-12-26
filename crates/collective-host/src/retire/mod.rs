//! Edition retirement, root unpinning, opt-in history pins, active read-cache
//! reservations, and deterministic blind mark-and-sweep garbage collection over
//! [`collective_storage::LocalStore`] (ADRs 0001, 0002, 0003, 0008, 0009, 0010,
//! 0013, and 0014).
//!
//! Retirement and garbage collection operate strictly on bare [`Cid`] values
//! and host-visible [`collective_object::ObjectEnvelope::links`] — zero
//! decryption keys, zero payload-only commit parent traversal, and zero
//! application entity schemas.
//!
//! Two explicit garbage-collection modes support ADR 0008 Stage 2 Hosting Cost
//! measurement while sharing a single unified [`collective_storage::GcSweepPlanner`]:
//! - [`RetireMode::UnpinOnly`]: removes the root pin, flushes, and leaves
//!   orphaned objects intact while reporting exact `remaining_orphaned_cids`
//!   and `remaining_orphaned_bytes` (or `uncertain_cids` / `uncertain_bytes`
//!   when retained reachability is incomplete).
//! - [`RetireMode::CollectUnreferenced`]: unpins the retired root(s), marks
//!   every surviving pin, pending local commit tip (`collection.local_commits`),
//!   opt-in history pin (`collection.history_pins`), and caller-supplied
//!   [`GcRetention`] (full root, bounded cut, or exact CID set). It fails
//!   closed on incomplete required traversals, sweeps unreferenced objects
//!   (full-store via [`collective_storage::LocalStore::list_object_cids`] by
//!   default), and flushes with rollback on failure.
//!
//! Both modes protect retained shard inventories, active admissions,
//! [`CacheReservation`] and [`crate::CacheReservationGuard`] CIDs, and
//! surviving replication writes. For surviving unpinned tracked roots, GC
//! protects local holdings without requiring a complete copy. This includes
//! detached subtrees recorded in `replication.partial_holdings` across restarts.
//! Unknown children still block deletion; missing objects behind a required
//! pin are not treated as optional replication targets.
//!
//! Deliberate local retirement ([`Host::retire_root`] / [`Host::retire_roots`]
//! with default [`RetireOptions::untrack_roots`] = `true`) is distinct from
//! mere unpinning ([`Host::unpin_root`] or `with_untrack_roots(false)`): after
//! durable `LocalStore::flush()`, deliberate retirement also clears tracking
//! and volunteering for the retired roots, releases their tracked-root slots,
//! aborts stale in-flight reconciliation work for them, and records them in the
//! host's bounded local retirement-suppression table so peer `OP_LIST_ROOTS`
//! polls and inbound `OP_ANNOUNCE_ROOT` hints cannot automatically re-admit or
//! resurrect them until an explicit local opt-in (`Host::track_root`,
//! `Host::volunteer_root`, `Host::announce_root`, or auto-tracked publication).

mod retention;
mod sweep;
mod types;
mod walk;

#[cfg(doc)]
use crate::host::Host;
#[cfg(doc)]
use collective_object::Cid;

pub use collective_storage::GcRetention;
pub use retention::{CacheReservation, HISTORY_PINS_NAMESPACE};
pub(crate) use retention::{
    PARTIAL_HOLDINGS_NAMESPACE, PartialHoldingEntry, decode_partial_holdings,
    encode_partial_holdings,
};
pub use types::{
    RetireError, RetireMode, RetireOptions, RetireRollbackFailure, RetireRollbackOperation,
    RetiredEdition, SweepScope,
};
pub(crate) use walk::collect_local_retained_cids_in_store;
