//! Opt-in bare-CID history pins (`collection.history_pins`), pending local
//! commit tip loading (`collection.local_commits`), and active in-memory
//! read-cache reservations (`CacheReservation`) feeding [`Host`] mark-and-sweep
//! garbage collection (ADR 0013).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use collective_object::Cid;
use collective_runtime::{CancellationToken, Either, select_biased};
use collective_storage::{LocalStoreError, MetadataNamespace};

use crate::commit::{
    LOCAL_COMMITS_NAMESPACE, PendingLocalCommitTip, decode_pending_local_commit_tip,
};
use crate::host::{Host, MetadataMutation, PublishError};
use crate::peer::validate_cid_verifiable;
use crate::retire::RetireError;

/// Standardized ADR 0013 [`MetadataNamespace`] storing opt-in archived history
/// and `HistoryIndex` root pins (`collection.history_pins`, strictly bare
/// [`Cid`] values with zero `ObjectKey` bytes).
pub const HISTORY_PINS_NAMESPACE: MetadataNamespace = MetadataNamespace::COLLECTION_HISTORY_PINS;

/// Internal [`MetadataNamespace`] storing verified detached partial-replica
/// holdings per tracked replication root (`replication.partial_holdings`,
/// strictly bare [`Cid`] values with zero `ObjectKey` bytes) so durable
/// descendants stored behind an absent ancestor (`InspectLinksOnly` or
/// tight-budget volunteered replication) survive host reconstruction and
/// offline garbage collection until the owning root is explicitly released.
pub(crate) const PARTIAL_HOLDINGS_NAMESPACE: MetadataNamespace =
    MetadataNamespace::from_static("replication.partial_holdings");

const HISTORY_PIN_WIRE_VERSION_V1: u8 = 0x01;
const PARTIAL_HOLDINGS_WIRE_VERSION_V1: u8 = 0x01;

pub(crate) fn encode_partial_holdings(cids: &BTreeSet<Cid>) -> Vec<u8> {
    let count = u32::try_from(cids.len()).expect("partial holdings count fits in u32");
    let body_bytes: usize = cids.iter().map(|cid| cid.as_canonical_bytes().len()).sum();
    let mut out = Vec::with_capacity(1 + 4 + body_bytes);
    out.push(PARTIAL_HOLDINGS_WIRE_VERSION_V1);
    out.extend_from_slice(&count.to_be_bytes());
    for cid in cids {
        out.extend_from_slice(cid.as_canonical_bytes());
    }
    out
}

pub(crate) fn decode_partial_holdings(bytes: &[u8]) -> Result<BTreeSet<Cid>, LocalStoreError> {
    let (&version, rest) = bytes.split_first().ok_or_else(|| {
        LocalStoreError::CorruptLocalData("empty partial holdings metadata entry".into())
    })?;
    if version != PARTIAL_HOLDINGS_WIRE_VERSION_V1 {
        return Err(LocalStoreError::CorruptLocalData(format!(
            "unsupported partial holdings metadata version 0x{version:02x}"
        )));
    }
    if rest.len() < 4 {
        return Err(LocalStoreError::CorruptLocalData(
            "truncated partial holdings metadata count".into(),
        ));
    }
    let (count_bytes, mut cursor) = rest.split_at(4);
    let count = u32::from_be_bytes([
        count_bytes[0],
        count_bytes[1],
        count_bytes[2],
        count_bytes[3],
    ]) as usize;
    if count == 0 {
        return Err(LocalStoreError::CorruptLocalData(
            "empty CID list in partial holdings metadata".into(),
        ));
    }
    let mut cids = BTreeSet::new();
    let mut prev: Option<Cid> = None;
    for _ in 0..count {
        let (cid, remaining) = Cid::decode_prefix(cursor).map_err(|err| {
            LocalStoreError::CorruptLocalData(format!(
                "invalid bare CID in partial holdings metadata: {err}"
            ))
        })?;
        if let Some(ref prev_cid) = prev
            && cid <= *prev_cid
        {
            return Err(LocalStoreError::CorruptLocalData(
                "non-canonical CID ordering in partial holdings metadata".into(),
            ));
        }
        prev = Some(cid.clone());
        cids.insert(cid);
        cursor = remaining;
    }
    if !cursor.is_empty() {
        return Err(LocalStoreError::CorruptLocalData(
            "trailing bytes in partial holdings metadata".into(),
        ));
    }
    Ok(cids)
}

fn encode_history_pin(cid: &Cid) -> Vec<u8> {
    let cid_bytes = cid.as_canonical_bytes();
    let mut out = Vec::with_capacity(1 + cid_bytes.len());
    out.push(HISTORY_PIN_WIRE_VERSION_V1);
    out.extend_from_slice(cid_bytes);
    out
}

fn decode_history_pin(bytes: &[u8]) -> Result<Cid, LocalStoreError> {
    let (&version, rest) = bytes.split_first().ok_or_else(|| {
        LocalStoreError::CorruptLocalData("empty history pin metadata entry".into())
    })?;
    if version != HISTORY_PIN_WIRE_VERSION_V1 {
        return Err(LocalStoreError::CorruptLocalData(format!(
            "unsupported history pin metadata version 0x{version:02x}"
        )));
    }
    let (cid, remaining) = Cid::decode_prefix(rest).map_err(|err| {
        LocalStoreError::CorruptLocalData(format!(
            "invalid bare CID in history pin metadata: {err}"
        ))
    })?;
    if !remaining.is_empty() {
        return Err(LocalStoreError::CorruptLocalData(
            "trailing bytes in history pin metadata".into(),
        ));
    }
    Ok(cid)
}

/// Active in-memory read-cache reservation guard preventing garbage collection
/// from sweeping the reserved bare [`Cid`]s while the guard is held (ADR 0013).
///
/// Reservations are reference-counted per [`Cid`]: overlapping guards covering
/// the same CID keep it protected until the last guard referencing it is
/// dropped. Reservations protect strictly the exact listed CIDs (without
/// traversing outgoing links or requiring uncached descendants to exist
/// locally) and do not persist across crashes or count as
/// [`collective_storage::LocalStore`] pins.
pub struct CacheReservation {
    reservations: Arc<Mutex<BTreeMap<Cid, usize>>>,
    cids: Vec<Cid>,
}

impl CacheReservation {
    pub(crate) fn new(
        reservations: Arc<Mutex<BTreeMap<Cid, usize>>>,
        cids: impl IntoIterator<Item = Cid>,
    ) -> Self {
        let unique: BTreeSet<Cid> = cids.into_iter().collect();
        let cids: Vec<Cid> = unique.into_iter().collect();
        if !cids.is_empty() {
            let mut guard = reservations
                .lock()
                .expect("host cache_reservations lock poisoned");
            for cid in &cids {
                let count = guard.entry(cid.clone()).or_insert(0);
                *count = count.saturating_add(1);
            }
        }
        Self { reservations, cids }
    }

    /// Borrow the canonically sorted, deduplicated bare [`Cid`]s protected by
    /// this guard.
    #[must_use]
    pub fn cids(&self) -> &[Cid] {
        &self.cids
    }

    /// Return the number of distinct CIDs protected by this guard.
    #[must_use]
    pub fn len(&self) -> usize {
        self.cids.len()
    }

    /// Return `true` if this guard reserves zero CIDs.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.cids.is_empty()
    }
}

impl fmt::Debug for CacheReservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheReservation")
            .field("reserved_cids", &self.cids.len())
            .finish()
    }
}

impl Drop for CacheReservation {
    fn drop(&mut self) {
        if self.cids.is_empty() {
            return;
        }
        let mut guard = self
            .reservations
            .lock()
            .expect("host cache_reservations lock poisoned");
        for cid in &self.cids {
            if let Some(count) = guard.get_mut(cid) {
                if *count <= 1 {
                    guard.remove(cid);
                } else {
                    *count -= 1;
                }
            }
        }
    }
}

pub(crate) struct PartialHoldingEntry {
    pub(crate) root_cid: Cid,
    pub(crate) key: Vec<u8>,
    pub(crate) raw_value: Arc<[u8]>,
}

impl Host {
    /// Acquire an active in-memory read-cache reservation protecting the
    /// locally present subset of bare `cids` from garbage collection until the
    /// returned [`CacheReservation`] guard is dropped (ADR 0013).
    ///
    /// Serializes with [`Self::retire_roots`] and [`Self::collect_garbage`]
    /// through the host's storage write gate so reservation acquisition is
    /// atomically ordered with respect to GC sweep deletion and
    /// `LocalStore::flush`:
    /// - Reservations acquired before a sweep starts protect their CIDs across
    ///   the entire sweep and durability commit.
    /// - Reservations attempted while a sweep is in flight (including during a
    ///   suspended `LocalStore::flush`) wait for the sweep to commit or roll
    ///   back, then inspect `LocalStore` and reserve only CIDs that are still
    ///   present locally so the returned guard and durable object state always
    ///   agree.
    ///
    /// Reservations protect only the exact listed CIDs (without traversing
    /// their outgoing links) and are reference-counted across overlapping
    /// guards.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on host shutdown or storage lookup failure.
    pub async fn reserve_cache_cids(
        &self,
        cids: impl IntoIterator<Item = Cid>,
    ) -> Result<CacheReservation, LocalStoreError> {
        let unique: BTreeSet<Cid> = cids.into_iter().collect();
        if self.is_shut_down() {
            return Err(LocalStoreError::Io("host is shut down".to_owned()));
        }
        let _write_permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| LocalStoreError::Io("host is shut down".to_owned()))?;
        let host_cancel = self.tasks.cancellation_token();
        let mut present = Vec::with_capacity(unique.len());
        for cid in unique {
            let exists = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.contains_object(&cid)),
            )
            .await
            {
                Either::First(()) => {
                    return Err(LocalStoreError::Io("host is shut down".to_owned()));
                }
                Either::Second(Ok(exists)) => exists,
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => false,
                Either::Second(Err(err)) => return Err(err),
            };
            if exists {
                present.push(cid);
            }
        }
        Ok(self.reserve_cache_cids_locked(present))
    }

    /// Internal helper for callers that already hold `self.storage_write_gate`
    /// (such as opportunistic read caching), avoiding recursive gate
    /// acquisition.
    #[must_use]
    pub(crate) fn reserve_cache_cids_locked(
        &self,
        cids: impl IntoIterator<Item = Cid>,
    ) -> CacheReservation {
        CacheReservation::new(Arc::clone(&self.cache_reservations), cids)
    }

    /// Return all bare [`Cid`]s currently protected by active
    /// [`CacheReservation`] guards in canonical unsigned-byte lexicographic
    /// order.
    #[must_use]
    pub fn reserved_cache_cids(&self) -> BTreeSet<Cid> {
        self.cache_reservations
            .lock()
            .expect("host cache_reservations lock poisoned")
            .keys()
            .cloned()
            .collect()
    }

    pub(crate) fn is_cache_reserved(&self, cid: &Cid) -> bool {
        self.cache_reservations
            .lock()
            .expect("host cache_reservations lock poisoned")
            .contains_key(cid)
    }

    /// Durably record an opt-in archived history or `HistoryIndex` root pin
    /// under `key` in [`HISTORY_PINS_NAMESPACE`] (`collection.history_pins`)
    /// (ADR 0013).
    ///
    /// Stores strictly bare [`Cid`] bytes (never decryption keys), respects
    /// `LocalStore` capacity budgets, flushes atomically with rollback on
    /// failure, and prevents garbage collection from reclaiming `root_cid` or
    /// its visible-link descendants even if `root_cid` is unpinned as an
    /// active edition root, until released via [`Self::unpin_history_root`].
    ///
    /// # Errors
    ///
    /// Returns [`PublishError::ShutDown`], [`PublishError::Object`] if
    /// `root_cid` is unverifiable under the active
    /// [`collective_object::FormatPolicy`], [`PublishError::LocalStore`], or
    /// [`PublishError::IncompleteRollback`].
    pub async fn pin_history_root(&self, key: &[u8], root_cid: &Cid) -> Result<(), PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        validate_cid_verifiable(root_cid, self.config.policy)?;
        let _write_permit = self.acquire_storage_write_permit().await?;
        let ops = [MetadataMutation::Put {
            namespace: HISTORY_PINS_NAMESPACE,
            key: key.to_vec(),
            value: Arc::from(encode_history_pin(root_cid)),
            audit_cid: root_cid.clone(),
        }];
        self.write_pin_metadata_and_flush_locked(&[], &[], &ops)
            .await?;
        Ok(())
    }

    /// Release an opt-in archived history pin recorded under `key` in
    /// [`HISTORY_PINS_NAMESPACE`] (`collection.history_pins`) and flush
    /// atomically with rollback on failure (ADR 0013).
    ///
    /// Returns `true` if a history pin existed under `key` and was removed, or
    /// `false` if absent. Releasing the last retention on an unpinned edition
    /// allows subsequent [`Self::collect_garbage`] or [`Self::retire_roots`]
    /// calls to reclaim its unreferenced objects.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError::ShutDown`], [`PublishError::LocalStore`], or
    /// [`PublishError::IncompleteRollback`].
    pub async fn unpin_history_root(&self, key: &[u8]) -> Result<bool, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        let _write_permit = self.acquire_storage_write_permit().await?;
        let existing = self
            .store
            .get_metadata(&HISTORY_PINS_NAMESPACE, key)
            .await?;
        let Some(raw) = existing else {
            return Ok(false);
        };
        let audit_cid = decode_history_pin(&raw).unwrap_or_else(|_| Cid::from_draft_sha256(key));
        let ops = [MetadataMutation::Delete {
            namespace: HISTORY_PINS_NAMESPACE,
            key: key.to_vec(),
            audit_cid,
        }];
        self.write_pin_metadata_and_flush_locked(&[], &[], &ops)
            .await?;
        Ok(true)
    }

    /// Look up one opt-in archived history pin recorded under `key` in
    /// [`HISTORY_PINS_NAMESPACE`] (`collection.history_pins`).
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on host shutdown, storage I/O error, or
    /// corrupt metadata bytes.
    pub async fn history_pin(&self, key: &[u8]) -> Result<Option<Cid>, LocalStoreError> {
        let _write_permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| LocalStoreError::Io("host is shut down".to_owned()))?;
        let host_cancel = self.tasks.cancellation_token();
        let raw = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.get_metadata(&HISTORY_PINS_NAMESPACE, key)),
        )
        .await
        {
            Either::First(()) => return Err(LocalStoreError::Io("host is shut down".to_owned())),
            Either::Second(res) => res?,
        };
        match raw {
            None => Ok(None),
            Some(bytes) => decode_history_pin(&bytes).map(Some),
        }
    }

    /// List all opt-in archived history pins recorded in
    /// [`HISTORY_PINS_NAMESPACE`] (`collection.history_pins`) in deterministic
    /// canonical unsigned-byte lexicographic key order.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on host shutdown, storage I/O error, or
    /// corrupt metadata bytes.
    pub async fn history_pins(&self) -> Result<Vec<(Vec<u8>, Cid)>, LocalStoreError> {
        let _write_permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| LocalStoreError::Io("host is shut down".to_owned()))?;
        let host_cancel = self.tasks.cancellation_token();
        self.load_history_pins_locked(&host_cancel)
            .await
            .map_err(|err| match err {
                RetireError::ShutDown => LocalStoreError::Io("host is shut down".to_owned()),
                RetireError::LocalStore(store_err) => store_err,
                other => LocalStoreError::CorruptLocalData(other.to_string()),
            })
    }

    pub(crate) async fn load_pending_local_commit_tips_locked(
        &self,
        host_cancel: &CancellationToken,
    ) -> Result<Vec<PendingLocalCommitTip>, RetireError> {
        let keys = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.list_metadata_keys(&LOCAL_COMMITS_NAMESPACE)),
        )
        .await
        {
            Either::First(()) => return Err(RetireError::ShutDown),
            Either::Second(res) => res?,
        };
        let mut tips = Vec::with_capacity(keys.len());
        for key in keys {
            let raw = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_metadata(&LOCAL_COMMITS_NAMESPACE, &key)),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(res) => res?,
            };
            if let Some(bytes) = raw {
                tips.push(decode_pending_local_commit_tip(&bytes)?);
            }
        }
        Ok(tips)
    }

    pub(crate) async fn load_history_pins_locked(
        &self,
        host_cancel: &CancellationToken,
    ) -> Result<Vec<(Vec<u8>, Cid)>, RetireError> {
        let keys = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.list_metadata_keys(&HISTORY_PINS_NAMESPACE)),
        )
        .await
        {
            Either::First(()) => return Err(RetireError::ShutDown),
            Either::Second(res) => res?,
        };
        let mut pins = Vec::with_capacity(keys.len());
        for key in keys {
            let raw = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_metadata(&HISTORY_PINS_NAMESPACE, &key)),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(res) => res?,
            };
            if let Some(bytes) = raw {
                pins.push((key.to_vec(), decode_history_pin(&bytes)?));
            }
        }
        Ok(pins)
    }

    pub(crate) async fn load_partial_holdings_locked(
        &self,
        host_cancel: &CancellationToken,
    ) -> Result<Vec<PartialHoldingEntry>, RetireError> {
        let keys = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.list_metadata_keys(&PARTIAL_HOLDINGS_NAMESPACE)),
        )
        .await
        {
            Either::First(()) => return Err(RetireError::ShutDown),
            Either::Second(res) => res?,
        };
        let mut entries = Vec::with_capacity(keys.len());
        for key in keys {
            let (root_cid, remaining) = Cid::decode_prefix(&key).map_err(|err| {
                LocalStoreError::CorruptLocalData(format!(
                    "invalid bare root CID key in partial holdings metadata: {err}"
                ))
            })?;
            if !remaining.is_empty() {
                return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                    "trailing bytes in partial holdings metadata key".into(),
                )));
            }
            let raw = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_metadata(&PARTIAL_HOLDINGS_NAMESPACE, &key)),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(res) => res?,
            };
            if let Some(bytes) = raw {
                entries.push(PartialHoldingEntry {
                    root_cid,
                    key: key.to_vec(),
                    raw_value: bytes,
                });
            }
        }
        Ok(entries)
    }
}
