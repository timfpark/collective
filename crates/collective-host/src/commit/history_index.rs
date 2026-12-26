//! Opt-in blind archival [`HistoryIndex`] write, read, and paged-chain walk
//! helpers on [`Host`] (ADR 0002, ADR 0003, ADR 0013).
//!
//! `HistoryIndex` objects are always unencrypted (`encryption = none`), carry
//! strictly bare [`Cid`] values (`C_i` for public collections, `E_i` for
//! private or capability-encrypted collections), and stay strictly outside
//! `R_k`, `C_k`, and `E_k` host-visible `links`.

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    BoundKind, Cid, CompressionCodec, EncodedObject, HistoryIndex, ObjectError,
    decode_history_index_object, encode_history_index_object,
};
use collective_runtime::{CancellationToken, Either, select_biased};
use collective_storage::LocalStoreError;

use crate::commit::walk::HistoryParentStopReason;
use crate::host::{
    Host, PublishError, RawSource, ReadCancel, ReadError, ReadState, ReadTelemetry, dedup_cids,
    map_local_decode_error, sum_object_bytes,
};
use crate::peer::validate_cid_verifiable;

/// Default hard upper bound on [`HistoryIndex`] pages traversed by
/// [`Host::walk_history_index`].
pub const DEFAULT_MAX_HISTORY_INDEX_WALK_PAGES: usize = 1_024;

/// Options controlling [`Host::write_history_index`],
/// [`Host::write_rolling_history_index`], and
/// [`Host::write_paged_history_index_chain`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryIndexOptions {
    /// Optional compression stage applied to the unencrypted `HistoryIndex`
    /// object (defaults to [`CompressionCodec::NONE`]).
    pub compression: CompressionCodec,
    /// Optional override for pinning the newly written `HistoryIndex` head CID.
    /// When `None`, inherits [`crate::HostConfig::pin_published_roots`].
    pub pin_root: Option<bool>,
    /// When `true`, verifies offline that every CID listed in `entries` (and
    /// any caller-supplied `prev_index`) is currently retained in `LocalStore`
    /// before writing. Defaults to `false` so publishers can emit archival
    /// indexes referencing offloaded pages or editions.
    pub verify_entries_local: bool,
}

impl Default for HistoryIndexOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl HistoryIndexOptions {
    /// Construct default [`HistoryIndexOptions`] (`CompressionCodec::NONE`,
    /// inherits `pin_published_roots`, `verify_entries_local = false`).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            compression: CompressionCodec::NONE,
            pin_root: None,
            verify_entries_local: false,
        }
    }

    /// Override the compression stage for the `HistoryIndex` object.
    #[must_use]
    pub const fn with_compression(mut self, compression: CompressionCodec) -> Self {
        self.compression = compression;
        self
    }

    /// Explicitly enable or disable pinning of the stored `HistoryIndex` head
    /// CID.
    #[must_use]
    pub const fn with_pin_root(mut self, pin: bool) -> Self {
        self.pin_root = Some(pin);
        self
    }

    /// Require that every referenced entry CID (and `prev_index`, if supplied)
    /// exists locally in `LocalStore` before persisting.
    #[must_use]
    pub const fn with_verify_entries_local(mut self, verify: bool) -> Self {
        self.verify_entries_local = verify;
        self
    }
}

/// Durable result returned by [`Host::write_history_index`] and
/// [`Host::write_rolling_history_index`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedHistoryIndex {
    /// Content identifier of the stored unencrypted [`HistoryIndex`] object.
    pub cid: Cid,
    /// Validated [`HistoryIndex`] entity.
    pub index: HistoryIndex,
    /// Raw stored object byte length written to `LocalStore`.
    pub bytes_written: u64,
}

/// Durable result returned by [`Host::write_paged_history_index_chain`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedHistoryIndexChain {
    /// Content identifier of the newest (head) [`HistoryIndex`] page.
    pub head_cid: Cid,
    /// Newly written pages ordered from newest (`pages[0]`, matching
    /// `head_cid`) to oldest newly written page.
    pub pages: Vec<PublishedHistoryIndex>,
    /// Number of distinct [`HistoryIndex`] page objects written to
    /// `LocalStore`.
    pub objects_written: usize,
    /// Total raw stored bytes written across all newly written pages.
    pub bytes_written: u64,
}

/// Verified and decoded [`HistoryIndex`] outcome returned by
/// [`Host::read_history_index`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryIndexReadOutcome {
    /// Verified bare [`Cid`] of the `HistoryIndex` object.
    pub cid: Cid,
    /// Validated [`HistoryIndex`] entity.
    pub index: HistoryIndex,
    /// Read telemetry accumulated while retrieving this index.
    pub telemetry: ReadTelemetry,
}

/// Options controlling [`Host::walk_history_index`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryIndexWalkOptions {
    /// Hard upper bound on [`HistoryIndex`] pages traversed during one walk
    /// (defaults to [`DEFAULT_MAX_HISTORY_INDEX_WALK_PAGES`]).
    pub max_pages: usize,
    /// When `false` (default), read strictly from `LocalStore` (`0` peer
    /// traffic). When `true`, fall back to known remote peers.
    pub allow_remote_fetch: bool,
}

impl Default for HistoryIndexWalkOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl HistoryIndexWalkOptions {
    /// Construct default [`HistoryIndexWalkOptions`] (bounded to
    /// [`DEFAULT_MAX_HISTORY_INDEX_WALK_PAGES`], local-only).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_pages: DEFAULT_MAX_HISTORY_INDEX_WALK_PAGES,
            allow_remote_fetch: false,
        }
    }

    /// Set the hard upper bound on [`HistoryIndex`] pages traversed.
    #[must_use]
    pub const fn with_max_pages(mut self, max_pages: usize) -> Self {
        self.max_pages = max_pages;
        self
    }

    /// Enable or disable remote peer fallback while walking paged
    /// [`HistoryIndex`] chains.
    #[must_use]
    pub const fn with_allow_remote_fetch(mut self, allow: bool) -> Self {
        self.allow_remote_fetch = allow;
        self
    }
}

/// One verified [`HistoryIndex`] page visited during
/// [`Host::walk_history_index`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryIndexPageEntry {
    /// Verified bare [`Cid`] of this `HistoryIndex` page.
    pub cid: Cid,
    /// Validated [`HistoryIndex`] entity.
    pub index: HistoryIndex,
}

/// Deterministic, bounded, cycle-safe outcome returned by
/// [`Host::walk_history_index`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryIndexWalk {
    /// Verified [`HistoryIndex`] pages in newest-to-oldest chain order
    /// (`pages[0]` is the requested head page).
    pub pages: Vec<HistoryIndexPageEntry>,
    /// Flattened distinct archived edition target CIDs across all visited
    /// pages in traversal order.
    pub entries: Vec<Cid>,
    /// Non-fatal stop reason if a chained `prev_index` page could not be read
    /// locally (or fetched remotely), without invalidating the visited pages.
    pub stopped_prev_index: Option<(Cid, HistoryParentStopReason)>,
    /// `true` if traversal stopped early because `max_pages` was reached while
    /// another unvisited `prev_index` page remained.
    pub truncated: bool,
    /// Aggregate read telemetry across all visited pages.
    pub telemetry: ReadTelemetry,
}

impl Host {
    /// Encode one validated opt-in blind archival [`HistoryIndex`] into an
    /// unencrypted (`encryption = none`) content-addressed [`EncodedObject`]
    /// whose visible `links` equal `canonical_sort(entries ∪ prev_index)`
    /// (ADR 0013).
    ///
    /// Does not write to `LocalStore`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] on policy, bounds, or invariant violations.
    pub fn encode_history_index(
        &self,
        index: &HistoryIndex,
        compression: CompressionCodec,
    ) -> Result<EncodedObject, ObjectError> {
        encode_history_index_object(
            index,
            compression,
            &self.config.bounds,
            &self.config.commit_bounds,
            self.config.policy,
        )
    }

    /// Strictly offline write of one opt-in blind archival [`HistoryIndex`]
    /// object (`prev_index = None` for a rolling window or
    /// `prev_index = Some(H_prev)` for a paged chain), kept strictly outside
    /// `R_k`/`C_k`/`E_k` visible `links` (ADR 0013).
    ///
    /// Does not automatically track or advertise `H_k` in `OP_LIST_ROOTS`.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] on shutdown, validation/policy failure, or
    /// `LocalStore` error (with atomic rollback).
    pub async fn write_history_index(
        &self,
        index: HistoryIndex,
        options: &HistoryIndexOptions,
    ) -> Result<PublishedHistoryIndex, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        self.config.commit_bounds.validate()?;
        index.validate(&self.config.commit_bounds)?;
        for cid in index.entries() {
            validate_cid_verifiable(cid, self.config.policy)?;
        }
        if let Some(prev) = index.prev_index() {
            validate_cid_verifiable(prev, self.config.policy)?;
        }

        let _write_permit = self.acquire_storage_write_permit().await?;
        if options.verify_entries_local {
            let host_cancel = self.tasks.cancellation_token();
            for cid in index.entries().iter().chain(index.prev_index()) {
                let present = match select_biased(
                    pin!(host_cancel.cancelled()),
                    pin!(self.store.contains_object(cid)),
                )
                .await
                {
                    Either::First(()) => return Err(PublishError::ShutDown),
                    Either::Second(res) => res?,
                };
                if !present {
                    return Err(PublishError::LocalStore(
                        LocalStoreError::UnavailableLocally,
                    ));
                }
            }
        }

        let encoded = self.encode_history_index(&index, options.compression)?;
        let cid = encoded.cid().clone();
        let bytes_written = encoded.raw_bytes().len() as u64;
        let pin_root = options.pin_root.unwrap_or(self.config.pin_published_roots);
        let pins = if pin_root {
            vec![cid.clone()]
        } else {
            Vec::new()
        };
        self.write_pin_and_flush_locked(&[encoded], &pins).await?;

        Ok(PublishedHistoryIndex {
            cid,
            index,
            bytes_written,
        })
    }

    /// Convenience helper writing a flat rolling `N`-edition window
    /// [`HistoryIndex`] (`prev_index = None`) retaining the first
    /// `window_size` entries from `entries` (typically newest-to-oldest).
    ///
    /// Rejects `window_size == 0`, empty `entries`, or duplicate CIDs across
    /// `entries`.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] on shutdown, validation/bounds failure, or
    /// `LocalStore` error.
    pub async fn write_rolling_history_index(
        &self,
        entries: Vec<Cid>,
        window_size: usize,
        options: &HistoryIndexOptions,
    ) -> Result<PublishedHistoryIndex, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        self.config.commit_bounds.validate()?;
        if window_size == 0 {
            return Err(PublishError::Object(ObjectError::MalformedEncoding {
                detail: "rolling HistoryIndex window_size must be at least 1",
            }));
        }
        if window_size > self.config.commit_bounds.max_history_index_entries {
            return Err(PublishError::Object(ObjectError::BoundsExceeded {
                kind: BoundKind::HistoryIndexEntries,
                actual: window_size,
                limit: self.config.commit_bounds.max_history_index_entries,
            }));
        }
        let mut seen = BTreeSet::new();
        for cid in &entries {
            if !seen.insert(cid) {
                return Err(PublishError::Object(ObjectError::MalformedEncoding {
                    detail: "HistoryIndex entries must have distinct CIDs",
                }));
            }
        }
        let truncated_entries: Vec<Cid> = entries.into_iter().take(window_size).collect();
        let index = HistoryIndex::rolling_window(truncated_entries, &self.config.commit_bounds)?;
        self.write_history_index(index, options).await
    }

    /// Strictly offline write of a bounded paged [`HistoryIndex`] archival
    /// chain splitting `entries` (ordered newest-to-oldest) into pages of at
    /// most `page_size` distinct bare CIDs linked via `prev_index =
    /// Some(H_prev)`, persisting all pages and pinning the newest head page
    /// atomically in one `LocalStore::flush()` transaction (ADR 0002,
    /// ADR 0013).
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] on shutdown, invalid `page_size`, empty or
    /// duplicate `entries`, `prev_index` colliding with `entries`, bounds or
    /// policy failure, or `LocalStore` failure (with full rollback).
    pub async fn write_paged_history_index_chain(
        &self,
        entries: Vec<Cid>,
        page_size: usize,
        prev_index: Option<Cid>,
        options: &HistoryIndexOptions,
    ) -> Result<PublishedHistoryIndexChain, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        self.config.commit_bounds.validate()?;
        if page_size == 0 {
            return Err(PublishError::Object(ObjectError::MalformedEncoding {
                detail: "paged HistoryIndex page_size must be at least 1",
            }));
        }
        if page_size > self.config.commit_bounds.max_history_index_entries {
            return Err(PublishError::Object(ObjectError::BoundsExceeded {
                kind: BoundKind::HistoryIndexEntries,
                actual: page_size,
                limit: self.config.commit_bounds.max_history_index_entries,
            }));
        }
        if entries.is_empty() {
            return Err(PublishError::Object(ObjectError::MalformedEncoding {
                detail: "HistoryIndex must contain at least one entry",
            }));
        }

        let mut seen = BTreeSet::new();
        for cid in &entries {
            validate_cid_verifiable(cid, self.config.policy)?;
            if !seen.insert(cid) {
                return Err(PublishError::Object(ObjectError::MalformedEncoding {
                    detail: "HistoryIndex entries must have distinct CIDs",
                }));
            }
        }
        if let Some(prev) = &prev_index {
            validate_cid_verifiable(prev, self.config.policy)?;
            if seen.contains(prev) {
                return Err(PublishError::Object(ObjectError::MalformedEncoding {
                    detail: "HistoryIndex prev_index must not appear in entries",
                }));
            }
        }

        let _write_permit = self.acquire_storage_write_permit().await?;
        if options.verify_entries_local {
            let host_cancel = self.tasks.cancellation_token();
            for cid in entries.iter().chain(prev_index.iter()) {
                let present = match select_biased(
                    pin!(host_cancel.cancelled()),
                    pin!(self.store.contains_object(cid)),
                )
                .await
                {
                    Either::First(()) => return Err(PublishError::ShutDown),
                    Either::Second(res) => res?,
                };
                if !present {
                    return Err(PublishError::LocalStore(
                        LocalStoreError::UnavailableLocally,
                    ));
                }
            }
        }

        let (encoded_pages, published_rev) =
            self.encode_history_pages(&entries, page_size, prev_index, options.compression)?;
        let head_cid = published_rev[0].cid.clone();

        let pin_root = options.pin_root.unwrap_or(self.config.pin_published_roots);
        let pins = if pin_root {
            dedup_cids([head_cid.clone()])
        } else {
            Vec::new()
        };

        let objects_written = encoded_pages.len();
        let bytes_written = sum_object_bytes(&encoded_pages);
        self.write_pin_and_flush_locked(&encoded_pages, &pins)
            .await?;

        Ok(PublishedHistoryIndexChain {
            head_cid,
            pages: published_rev,
            objects_written,
            bytes_written,
        })
    }

    /// Encode older pages first so each newer page commits its predecessor.
    /// The caller validates entries and page size and owns the flush.
    pub(crate) fn encode_history_pages(
        &self,
        entries: &[Cid],
        page_size: usize,
        mut prev: Option<Cid>,
        compression: CompressionCodec,
    ) -> Result<(Vec<EncodedObject>, Vec<PublishedHistoryIndex>), ObjectError> {
        let mut objects = Vec::new();
        let mut pages = Vec::new();
        for chunk in entries.chunks(page_size).rev() {
            let index = HistoryIndex::new(chunk.to_vec(), prev, &self.config.commit_bounds)?;
            let encoded = self.encode_history_index(&index, compression)?;
            let cid = encoded.cid().clone();
            prev = Some(cid.clone());
            pages.push(PublishedHistoryIndex {
                cid,
                index,
                bytes_written: encoded.raw_bytes().len() as u64,
            });
            objects.push(encoded);
        }
        pages.reverse();
        Ok((objects, pages))
    }

    /// Local-first verified opt-in blind archival [`HistoryIndex`] read
    /// executing ADR 0009 / ADR 0013 Steps 1–6 (requiring `encryption = none`
    /// and exact visible `links == canonical_sort(entries ∪ prev_index)`
    /// before opportunistic caching).
    ///
    /// Accepts strictly a bare [`Cid`] — zero decryption keys required.
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on unavailability, fetch failure, outer-encrypted
    /// index, link mismatch, malformed encoding, local storage error, or
    /// cancellation.
    pub async fn read_history_index(
        &self,
        cid: &Cid,
    ) -> Result<HistoryIndexReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_history_index_inner(cid, true, &cancel, &mut ReadState::default())
            .await
    }

    /// Local-first verified [`HistoryIndex`] read bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::read_history_index`].
    pub async fn read_history_index_with_cancel(
        &self,
        cid: &Cid,
        caller_cancel: CancellationToken,
    ) -> Result<HistoryIndexReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_history_index_inner(cid, true, &cancel, &mut ReadState::default())
            .await
    }

    /// Deterministic, bounded, cycle-safe (`BTreeSet<Cid>`) traversal of a
    /// rolling-window or paged [`HistoryIndex`] archival chain starting at
    /// bare `head_cid` (zero decryption keys).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] if `head_cid` fails to read/verify or any visited
    /// page fails integrity, outer-codec, link-mismatch, storage, or
    /// cancellation checks. Missing older chained `prev_index` pages are
    /// cleanly reported via [`HistoryIndexWalk::stopped_prev_index`].
    pub async fn walk_history_index(
        &self,
        head_cid: &Cid,
        options: &HistoryIndexWalkOptions,
    ) -> Result<HistoryIndexWalk, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.walk_history_index_inner(head_cid, options, &cancel)
            .await
    }

    /// Bounded, cycle-safe [`HistoryIndex`] chain walk bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::walk_history_index`].
    pub async fn walk_history_index_with_cancel(
        &self,
        head_cid: &Cid,
        options: &HistoryIndexWalkOptions,
        caller_cancel: CancellationToken,
    ) -> Result<HistoryIndexWalk, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.walk_history_index_inner(head_cid, options, &cancel)
            .await
    }

    async fn read_history_index_inner(
        &self,
        cid: &Cid,
        allow_remote_fetch: bool,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<HistoryIndexReadOutcome, ReadError> {
        let index = self
            .load_history_index_page(cid, allow_remote_fetch, cancel, state)
            .await?;
        self.flush_cached_reads(cid, cancel, state).await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(HistoryIndexReadOutcome {
            cid: cid.clone(),
            index,
            telemetry: state.telemetry,
        })
    }

    async fn load_history_index_page(
        &self,
        cid: &Cid,
        allow_remote_fetch: bool,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<HistoryIndex, ReadError> {
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        if let Err(source) = self.config.commit_bounds.validate() {
            return Err(ReadError::Object {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            });
        }
        if let Err(source) = validate_cid_verifiable(cid, self.config.policy) {
            return Err(ReadError::Object {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            });
        }

        if !allow_remote_fetch {
            let raw_bytes =
                match select_biased(pin!(cancel.cancelled()), pin!(self.store.get_object(cid)))
                    .await
                {
                    Either::First(()) => {
                        return Err(ReadError::Cancelled {
                            telemetry: state.telemetry,
                        });
                    }
                    Either::Second(Ok(bytes)) => {
                        state.telemetry.local_hits = state.telemetry.local_hits.saturating_add(1);
                        bytes
                    }
                    Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                        return Err(ReadError::UnavailableLocally {
                            cid: cid.clone(),
                            telemetry: state.telemetry,
                        });
                    }
                    Either::Second(Err(source)) => {
                        return Err(ReadError::LocalStore {
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        });
                    }
                };
            let (decoded, index) = decode_history_index_object(
                cid,
                &raw_bytes,
                &self.config.bounds,
                &self.config.commit_bounds,
                self.config.policy,
            )
            .map_err(|source| map_local_decode_error(cid, source, state.telemetry))?;
            self.record_verified_links(cid.clone(), decoded.links());
            return Ok(index);
        }

        match self.resolve_raw_object(cid, cancel, state).await? {
            RawSource::Local(raw_bytes) => {
                let (decoded, index) = decode_history_index_object(
                    cid,
                    &raw_bytes,
                    &self.config.bounds,
                    &self.config.commit_bounds,
                    self.config.policy,
                )
                .map_err(|source| map_local_decode_error(cid, source, state.telemetry))?;
                self.record_verified_links(cid.clone(), decoded.links());
                Ok(index)
            }
            RawSource::Remote(raw_bytes) => {
                // Validate full ADR 0013 outer-codec (`encryption == none`),
                // payload decode, and exact visible links BEFORE caching so
                // writer-fault HistoryIndex objects are never cached locally.
                let (decoded, index) = decode_history_index_object(
                    cid,
                    &raw_bytes,
                    &self.config.bounds,
                    &self.config.commit_bounds,
                    self.config.policy,
                )
                .map_err(|source| ReadError::Object {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                })?;
                self.record_verified_links(cid.clone(), decoded.links());
                let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                self.cache_remote_arc(cid, raw_arc, cancel, state).await?;
                Ok(index)
            }
        }
    }

    async fn walk_history_index_inner(
        &self,
        head_cid: &Cid,
        options: &HistoryIndexWalkOptions,
        cancel: &ReadCancel,
    ) -> Result<HistoryIndexWalk, ReadError> {
        let mut state = ReadState::default();
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        if options.max_pages == 0 {
            return Ok(HistoryIndexWalk {
                pages: Vec::new(),
                entries: Vec::new(),
                stopped_prev_index: None,
                truncated: true,
                telemetry: state.telemetry,
            });
        }

        let mut visited_pages: BTreeSet<Cid> = BTreeSet::new();
        let mut seen_entries: BTreeSet<Cid> = BTreeSet::new();
        let mut pages: Vec<HistoryIndexPageEntry> = Vec::new();
        let mut entries: Vec<Cid> = Vec::new();
        let mut stopped_prev_index: Option<(Cid, HistoryParentStopReason)> = None;
        let mut truncated = false;

        let mut next_cid = Some(head_cid.clone());
        while let Some(cid) = next_cid.take() {
            if !visited_pages.insert(cid.clone()) {
                break;
            }
            let is_head = pages.is_empty();
            let index = match self
                .load_history_index_page(&cid, options.allow_remote_fetch, cancel, &mut state)
                .await
            {
                Ok(index) => index,
                Err(err) if !is_head => match err {
                    ReadError::UnavailableLocally { .. } => {
                        stopped_prev_index =
                            Some((cid, HistoryParentStopReason::UnavailableLocally));
                        break;
                    }
                    ReadError::FetchFailed { last_error, .. } => {
                        stopped_prev_index =
                            Some((cid, HistoryParentStopReason::FetchFailed(last_error)));
                        break;
                    }
                    other => return Err(other),
                },
                Err(err) => return Err(err),
            };

            for entry_cid in index.entries() {
                if seen_entries.insert(entry_cid.clone()) {
                    entries.push(entry_cid.clone());
                }
            }
            let prev = index.prev_index().cloned();
            pages.push(HistoryIndexPageEntry { cid, index });

            if let Some(prev_cid) = prev {
                if visited_pages.contains(&prev_cid) {
                    break;
                }
                if pages.len() >= options.max_pages {
                    truncated = true;
                    break;
                }
                next_cid = Some(prev_cid);
            }
        }

        if let Some(last) = pages.last() {
            self.flush_cached_reads(&last.cid, cancel, &state).await?;
        }
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        Ok(HistoryIndexWalk {
            pages,
            entries,
            stopped_prev_index,
            truncated,
            telemetry: state.telemetry,
        })
    }
}
