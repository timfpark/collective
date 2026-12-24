//! Pure deterministic capacity-budget accounting and pinned-object eviction
//! planning (ADRs 0001, 0005, and 0008).
//!
//! All calculations in this module perform zero I/O and use exact checked
//! `u64` integer arithmetic (zero floating-point drift across CPUs) to enforce
//! two hard local-storage invariants:
//!
//! 1. **Capacity ceiling:** `durable_bytes <= budget_bytes` and
//!    `live_bytes <= budget_bytes` across immutable object bytes **plus**
//!    mutable local metadata bytes.
//! 2. **Pin protection (`pinned_eviction_count == 0`):** locally pinned CIDs
//!    are never selected for eviction or permitted to be deleted until
//!    explicitly unpinned.

use std::collections::BTreeSet;

use collective_object::Cid;

use crate::error::LocalStoreError;
use crate::metadata::MetadataNamespace;

/// Deterministic snapshot of local storage byte usage across durable (flushed)
/// and volatile (unflushed) state, pinned objects, and the configured capacity
/// budget (ADRs 0005 and 0008).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageUsage {
    /// Configured storage capacity ceiling in bytes.
    pub budget_bytes: u64,
    /// Exact byte total of crash-durable (flushed) immutable objects.
    pub durable_object_bytes: u64,
    /// Exact byte total of crash-durable (flushed) mutable local metadata
    /// entries (`namespace.len() + key.len() + value.len()` per namespaced
    /// entry plus [`pin_record_bytes`] per durably pinned CID).
    pub durable_metadata_bytes: u64,
    /// Exact byte total of immutable objects in the current live view
    /// (reflecting unflushed puts and deletes).
    pub live_object_bytes: u64,
    /// Exact byte total of mutable local metadata entries in the current live
    /// view (reflecting unflushed namespaced metadata and pin puts/deletes).
    pub live_metadata_bytes: u64,
    /// Exact byte total of immutable objects in the live view whose bytes are
    /// not yet durably committed by [`crate::LocalStore::flush`].
    pub volatile_object_bytes: u64,
    /// Exact byte total of mutable local metadata entries and pin records in
    /// the live view that are newly written or modified since the last
    /// [`crate::LocalStore::flush`].
    pub volatile_metadata_bytes: u64,
    /// Exact byte total of currently stored live objects whose CIDs are pinned
    /// (protected from eviction).
    pub pinned_object_bytes: u64,
    /// Exact byte total of crash-durable (flushed) objects whose CIDs are
    /// durably pinned.
    pub durable_pinned_object_bytes: u64,
    /// Total number of pinned CIDs in the live pin set (including pins whose
    /// object bytes have not yet been fetched locally).
    pub pinned_count: u64,
    /// `true` if any live object, metadata, or pin mutation differs from the
    /// last flushed durable snapshot (including pending deletes or pin changes
    /// that add zero volatile payload bytes).
    pub has_unflushed_changes: bool,
}

impl StorageUsage {
    /// Total crash-durable (flushed) bytes across immutable objects and local
    /// metadata (`durable_object_bytes + durable_metadata_bytes`), saturating
    /// at `u64::MAX` on overflow.
    #[must_use]
    pub const fn durable_bytes(&self) -> u64 {
        self.durable_object_bytes
            .saturating_add(self.durable_metadata_bytes)
    }

    /// Exact total crash-durable (flushed) bytes across immutable objects and
    /// local metadata, or `None` if the sum overflows `u64`.
    #[must_use]
    pub const fn checked_durable_bytes(&self) -> Option<u64> {
        self.durable_object_bytes
            .checked_add(self.durable_metadata_bytes)
    }

    /// Total live bytes across immutable objects and local metadata
    /// (`live_object_bytes + live_metadata_bytes`), which will become
    /// [`Self::durable_bytes`] upon the next [`crate::LocalStore::flush`],
    /// saturating at `u64::MAX` on overflow.
    #[must_use]
    pub const fn live_bytes(&self) -> u64 {
        self.live_object_bytes
            .saturating_add(self.live_metadata_bytes)
    }

    /// Exact total live bytes across immutable objects and local metadata, or
    /// `None` if the sum overflows `u64`.
    #[must_use]
    pub const fn checked_live_bytes(&self) -> Option<u64> {
        self.live_object_bytes.checked_add(self.live_metadata_bytes)
    }

    /// Total unflushed (volatile) new or modified bytes across objects and
    /// metadata (`volatile_object_bytes + volatile_metadata_bytes`).
    ///
    /// Always `0` immediately after a successful [`crate::LocalStore::flush`].
    #[must_use]
    pub const fn volatile_bytes(&self) -> u64 {
        self.volatile_object_bytes
            .saturating_add(self.volatile_metadata_bytes)
    }

    /// Exact live headroom remaining before writes hit
    /// [`LocalStoreError::CapacityExceeded`].
    #[must_use]
    pub const fn available_bytes(&self) -> u64 {
        match self.checked_live_bytes() {
            Some(live) => self.budget_bytes.saturating_sub(live),
            None => 0,
        }
    }

    /// Exact byte total of live objects that are currently unpinned and
    /// therefore eligible for eviction under storage pressure.
    #[must_use]
    pub const fn unpinned_object_bytes(&self) -> u64 {
        self.live_object_bytes
            .saturating_sub(self.pinned_object_bytes)
    }

    /// Exact byte total of durable objects that are durably unpinned.
    #[must_use]
    pub const fn durable_unpinned_object_bytes(&self) -> u64 {
        self.durable_object_bytes
            .saturating_sub(self.durable_pinned_object_bytes)
    }

    /// Return `true` if both durable and live totals obey the hard capacity
    /// budget invariant (`durable_bytes <= budget_bytes` and
    /// `live_bytes <= budget_bytes`), using exact overflow-safe addition so
    /// sums exceeding `u64::MAX` are never falsely reported as within budget.
    #[must_use]
    pub const fn is_within_budget(&self) -> bool {
        let durable_ok = match self.checked_durable_bytes() {
            Some(total) => total <= self.budget_bytes,
            None => false,
        };
        let live_ok = match self.checked_live_bytes() {
            Some(total) => total <= self.budget_bytes,
            None => false,
        };
        durable_ok && live_ok
    }

    /// Exact integer durable storage utilization in basis points (`0..=10_000`
    /// when within budget, where `10_000` = `100.00%`), or `None` when
    /// `budget_bytes == 0` (read-only patron per ADR 0008).
    #[must_use]
    pub const fn durable_utilization_bps(&self) -> Option<u64> {
        if self.budget_bytes == 0 {
            return None;
        }
        let durable_total =
            (self.durable_object_bytes as u128) + (self.durable_metadata_bytes as u128);
        let numerator = durable_total * 10_000;
        let bps = numerator / (self.budget_bytes as u128);
        Some(if bps > u64::MAX as u128 {
            u64::MAX
        } else {
            bps as u64
        })
    }
}

/// Convert a byte length `usize` into an exact `u64` without silent
/// truncation.
///
/// # Errors
///
/// Returns [`LocalStoreError::CorruptLocalData`] if `len` cannot be
/// represented in `u64`.
pub fn len_to_u64(len: usize) -> Result<u64, LocalStoreError> {
    u64::try_from(len)
        .map_err(|_| LocalStoreError::CorruptLocalData("byte length exceeds u64 range".into()))
}

/// Compute the exact deterministic byte size charged to a host's capacity
/// budget for one persisted pin record (ADR 0008): the byte length of `cid`'s
/// canonical self-delimiting binary encoding (`cid.as_canonical_bytes().len()`).
#[must_use]
pub fn pin_record_bytes(cid: &Cid) -> u64 {
    // A canonical CID is at most 3 + u8::MAX (258) bytes, so this never truncates.
    cid.as_canonical_bytes().len() as u64
}

/// Compute the exact deterministic byte size charged to a host's capacity
/// budget for one namespaced local metadata entry (ADR 0008):
/// `namespace.len() + key.len() + value.len()`.
///
/// # Errors
///
/// Returns [`LocalStoreError::CapacityExceeded`] if the sum overflows `u64`.
pub fn metadata_entry_bytes(
    namespace: &MetadataNamespace,
    key: &[u8],
    value: &[u8],
) -> Result<u64, LocalStoreError> {
    let ns_len = len_to_u64(namespace.len())?;
    let key_len = len_to_u64(key.len())?;
    let val_len = len_to_u64(value.len())?;
    ns_len
        .checked_add(key_len)
        .and_then(|partial| partial.checked_add(val_len))
        .ok_or(LocalStoreError::CapacityExceeded {
            requested_bytes: u64::MAX,
            available_bytes: 0,
            budget_bytes: u64::MAX,
        })
}

/// Guard enforcing ADR 0008's zero-tolerance `pinned_eviction_count == 0`
/// invariant before deleting or evicting `cid`.
///
/// # Errors
///
/// Returns [`LocalStoreError::Pinned`] if `cid` is present in `pinned`.
pub fn validate_delete_allowed(cid: &Cid, pinned: &BTreeSet<Cid>) -> Result<(), LocalStoreError> {
    if pinned.contains(cid) {
        Err(LocalStoreError::Pinned(cid.clone()))
    } else {
        Ok(())
    }
}

/// One candidate object supplied to [`CapacityBudget::plan_eviction`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvictionCandidate {
    /// Bare content identifier of the candidate object.
    pub cid: Cid,
    /// Exact raw byte length of the candidate object.
    pub size_bytes: u64,
}

impl EvictionCandidate {
    /// Construct a new eviction candidate.
    #[must_use]
    pub const fn new(cid: Cid, size_bytes: u64) -> Self {
        Self { cid, size_bytes }
    }
}

/// Deterministic eviction plan produced by [`CapacityBudget::plan_eviction`].
///
/// Guaranteed never to contain any CID present in the supplied `pinned` set
/// and never to contain duplicate CIDs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvictionPlan {
    /// Unpinned victim CIDs selected in caller-supplied eviction priority
    /// order.
    pub victims: Vec<Cid>,
    /// Exact total bytes reclaimed by deleting `victims` (`>= bytes_to_free`).
    pub reclaimed_bytes: u64,
}

/// Pure, zero-I/O capacity-budget invariant checker and pinned-safe eviction
/// planner shared across `LocalStore` implementations (ADRs 0001, 0005, 0008).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CapacityBudget {
    budget_bytes: u64,
}

impl CapacityBudget {
    /// Construct a [`CapacityBudget`] with an exact `budget_bytes` ceiling.
    #[must_use]
    pub const fn new(budget_bytes: u64) -> Self {
        Self { budget_bytes }
    }

    /// Return the configured capacity ceiling in bytes.
    #[must_use]
    pub const fn budget_bytes(self) -> u64 {
        self.budget_bytes
    }

    /// Verify that `total_bytes <= self.budget_bytes()`.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::CapacityExceeded`] if `total_bytes` exceeds
    /// the budget ceiling.
    pub const fn check_total(self, total_bytes: u64) -> Result<(), LocalStoreError> {
        if total_bytes <= self.budget_bytes {
            Ok(())
        } else {
            Err(LocalStoreError::CapacityExceeded {
                requested_bytes: total_bytes,
                available_bytes: self.budget_bytes,
                budget_bytes: self.budget_bytes,
            })
        }
    }

    /// Verify that adding `additional_bytes` to `current_bytes` stays within
    /// `self.budget_bytes()` without `u64` overflow, returning the exact
    /// projected total.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::CapacityExceeded`] if `current_bytes`
    /// already exceeds the budget or if `additional_bytes` exceeds the
    /// remaining headroom (`budget_bytes - current_bytes`).
    pub const fn check_addition(
        self,
        current_bytes: u64,
        additional_bytes: u64,
    ) -> Result<u64, LocalStoreError> {
        if current_bytes > self.budget_bytes {
            let over_budget = current_bytes - self.budget_bytes;
            return Err(LocalStoreError::CapacityExceeded {
                requested_bytes: over_budget.saturating_add(additional_bytes),
                available_bytes: 0,
                budget_bytes: self.budget_bytes,
            });
        }
        let available = self.budget_bytes - current_bytes;
        if additional_bytes > available {
            return Err(LocalStoreError::CapacityExceeded {
                requested_bytes: additional_bytes,
                available_bytes: available,
                budget_bytes: self.budget_bytes,
            });
        }
        Ok(current_bytes + additional_bytes)
    }

    /// Verify replacing an existing entry of `replaced_bytes` with `new_bytes`
    /// given total usage `current_bytes`, returning the exact projected total.
    ///
    /// Handles in-place growth, equal-size replacement, and shrinkage without
    /// `u64` overflow.
    ///
    /// # Errors
    ///
    /// - [`LocalStoreError::CorruptLocalData`] if `replaced_bytes > current_bytes`
    ///   (indicating corrupted byte accounting).
    /// - [`LocalStoreError::CapacityExceeded`] if the projected total exceeds
    ///   `self.budget_bytes()`.
    pub fn check_replacement(
        self,
        current_bytes: u64,
        replaced_bytes: u64,
        new_bytes: u64,
    ) -> Result<u64, LocalStoreError> {
        let Some(base_bytes) = current_bytes.checked_sub(replaced_bytes) else {
            return Err(LocalStoreError::CorruptLocalData(format!(
                "byte accounting underflow: replaced {replaced_bytes} bytes exceeds current {current_bytes} bytes"
            )));
        };

        if new_bytes <= replaced_bytes {
            let projected = base_bytes + new_bytes;
            self.check_total(projected)?;
            Ok(projected)
        } else {
            let net_increase = new_bytes - replaced_bytes;
            self.check_addition(current_bytes, net_increase)
        }
    }

    /// Compute the exact number of bytes that must be reclaimed from other
    /// (unpinned) entries so replacing `replaced_bytes` with `new_bytes` fits
    /// within `self.budget_bytes()`.
    ///
    /// Returns `Ok(0)` when the write already fits without eviction.
    ///
    /// # Errors
    ///
    /// - [`LocalStoreError::CorruptLocalData`] if `replaced_bytes > current_bytes`.
    /// - [`LocalStoreError::CapacityExceeded`] if the required deficit exceeds
    ///   `u64::MAX`.
    pub fn deficit_for_write(
        self,
        current_bytes: u64,
        replaced_bytes: u64,
        new_bytes: u64,
    ) -> Result<u64, LocalStoreError> {
        let Some(base_bytes) = current_bytes.checked_sub(replaced_bytes) else {
            return Err(LocalStoreError::CorruptLocalData(format!(
                "byte accounting underflow: replaced {replaced_bytes} bytes exceeds current {current_bytes} bytes"
            )));
        };

        if base_bytes > self.budget_bytes {
            let over_budget = base_bytes - self.budget_bytes;
            return over_budget
                .checked_add(new_bytes)
                .ok_or(LocalStoreError::CapacityExceeded {
                    requested_bytes: u64::MAX,
                    available_bytes: 0,
                    budget_bytes: self.budget_bytes,
                });
        }

        let headroom = self.budget_bytes - base_bytes;
        Ok(new_bytes.saturating_sub(headroom))
    }

    /// Validate changing this budget ceiling to `new_budget_bytes` against
    /// both `durable_bytes` and `live_bytes`.
    ///
    /// Enforces both `durable_bytes <= new_budget_bytes` and
    /// `live_bytes <= new_budget_bytes` so shrinking a budget never violates
    /// the hard capacity invariant before a flush completes.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::CapacityExceeded`] if either `durable_bytes`
    /// or `live_bytes` exceeds `new_budget_bytes`.
    pub const fn check_resize(
        self,
        durable_bytes: u64,
        live_bytes: u64,
        new_budget_bytes: u64,
    ) -> Result<Self, LocalStoreError> {
        let required = if durable_bytes >= live_bytes {
            durable_bytes
        } else {
            live_bytes
        };
        if required <= new_budget_bytes {
            Ok(Self::new(new_budget_bytes))
        } else {
            Err(LocalStoreError::CapacityExceeded {
                requested_bytes: required,
                available_bytes: new_budget_bytes,
                budget_bytes: new_budget_bytes,
            })
        }
    }

    /// Deterministically select unpinned eviction victims in caller-supplied
    /// priority order until at least `bytes_to_free` bytes are reclaimed
    /// (ADR 0008: `pinned_eviction_count == 0`).
    ///
    /// - Any candidate whose CID appears in `pinned` is skipped unconditionally.
    /// - Duplicate candidate CIDs are ignored after their first appearance so
    ///   reclaimed bytes are never double-counted.
    /// - Zero-byte candidates are skipped when `bytes_to_free > 0`.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::CapacityExceeded`] if unpinned candidates
    /// cannot free at least `bytes_to_free` bytes, leaving every pinned object
    /// protected.
    pub fn plan_eviction(
        self,
        candidates: impl IntoIterator<Item = EvictionCandidate>,
        pinned: &BTreeSet<Cid>,
        bytes_to_free: u64,
    ) -> Result<EvictionPlan, LocalStoreError> {
        if bytes_to_free == 0 {
            return Ok(EvictionPlan {
                victims: Vec::new(),
                reclaimed_bytes: 0,
            });
        }

        let mut seen = BTreeSet::new();
        let mut victims = Vec::new();
        let mut reclaimed_bytes: u64 = 0;

        for candidate in candidates {
            if pinned.contains(&candidate.cid) {
                continue;
            }
            if candidate.size_bytes == 0 {
                continue;
            }
            if !seen.insert(candidate.cid.clone()) {
                continue;
            }
            reclaimed_bytes = reclaimed_bytes.saturating_add(candidate.size_bytes);
            victims.push(candidate.cid);
            if reclaimed_bytes >= bytes_to_free {
                return Ok(EvictionPlan {
                    victims,
                    reclaimed_bytes,
                });
            }
        }

        Err(LocalStoreError::CapacityExceeded {
            requested_bytes: bytes_to_free,
            available_bytes: reclaimed_bytes,
            budget_bytes: self.budget_bytes,
        })
    }
}
