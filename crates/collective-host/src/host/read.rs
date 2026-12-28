//! Local-only and local-first verified reads, peer failover, and opportunistic caching.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, DecodedObject, ObjectEnvelope, ObjectError, ObjectRef, decode_envelope,
    verify_and_decode_envelope,
};
use collective_runtime::{
    BoxFuture, CancellationToken, DeterministicRng, DeterministicRngExt, DurationNs, Either,
    select_biased, timeout,
};
use collective_storage::LocalStoreError;
use collective_transport::{Bytes, CallOptions, PeerId, TransportError};

use crate::commit::{CommitHistoryWalk, CommitReadOutcome, HistoryWalkOptions};
use crate::peer::{PeerClientError, validate_cid_verifiable};
use crate::recovery::RecoverySources;

use super::{
    AccessGrantResolver, CachePolicy, DagTraversalError, FetchedObjectBytes, Host,
    ObjectReadOutcome, PeerOrder, ReadError, ReadTelemetry, StepError,
};

/// Optional bare-CID routing advice on a local miss. Only currently eligible
/// peers can be preferred; an empty result preserves normal failover order.
/// Hints never confer trust in a provider or in the returned object.
pub trait ReadPeerHints: Send + Sync {
    fn preferred_peers<'a>(
        &'a self,
        cid: &'a Cid,
        context: ReadHintContext<'a>,
    ) -> BoxFuture<'a, BTreeSet<PeerId>>;

    /// Optional archive route after exhausting preferred full providers. The host
    /// restricts every hint to eligible peers and still tries ordinary peers
    /// if the archive is incomplete.
    fn recovery_sources(
        &self,
        _root: &Cid,
        _cid: &Cid,
        _cached_blocks: &BTreeSet<Cid>,
    ) -> Option<RecoverySources> {
        None
    }
}

/// Advice stays scoped to one traversal, including concurrent reads of
/// different editions. The host never uses the hint cache for verification.
pub struct ReadHintContext<'a> {
    /// First requested CID, even if it was available locally.
    pub root: &'a Cid,
    /// Last successful remote provider, if any.
    pub previous: Option<&'a PeerId>,
    /// Untainted known peers, in normal failover order.
    pub eligible: &'a [PeerId],
    /// Routing blocks already verified by the advisor during this read.
    pub cached_blocks: &'a mut BTreeSet<Cid>,
}

#[derive(Default)]
pub(crate) struct ReadState {
    local_only: bool,
    hint_root: Option<Cid>,
    hint_blocks: BTreeSet<Cid>,
    recovered: BTreeMap<Cid, Vec<u8>>,
    previous_provider: Option<PeerId>,
    pub(crate) tainted_peers: BTreeSet<PeerId>,
    pub(crate) last_taint_error: Option<PeerClientError>,
    pub(crate) telemetry: ReadTelemetry,
    pub(crate) cached_any: bool,
    pub(crate) cache_reservations: Vec<crate::retire::CacheReservation>,
}

impl ReadState {
    fn local_only() -> Self {
        Self {
            local_only: true,
            ..Self::default()
        }
    }

    pub(crate) fn for_history_walk(allow_remote_fetch: bool) -> Self {
        if allow_remote_fetch {
            Self::default()
        } else {
            Self::local_only()
        }
    }
}

#[derive(Clone)]
pub(crate) struct ReadCancel {
    host: CancellationToken,
    caller: Option<CancellationToken>,
}

impl ReadCancel {
    pub(crate) fn host_only(host: CancellationToken) -> Self {
        Self { host, caller: None }
    }

    pub(crate) fn combined(host: CancellationToken, caller: CancellationToken) -> Self {
        Self {
            host,
            caller: Some(caller),
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.host.is_cancelled()
            || self
                .caller
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }

    pub(crate) async fn cancelled(&self) {
        match &self.caller {
            Some(caller) => {
                let _ = select_biased(pin!(self.host.cancelled()), pin!(caller.cancelled())).await;
            }
            None => self.host.cancelled().await,
        }
    }

    fn call_token(&self) -> CancellationToken {
        match &self.caller {
            Some(caller) => caller.child_token(),
            None => self.host.child_token(),
        }
    }
}

pub(crate) enum RawSource {
    Local(Arc<[u8]>),
    Remote(Bytes),
}

/// A view of one [`Host`] that never asks peers, routing advisors or recovery
/// providers for missing objects. Pass this view rather than the host to
/// readers inspecting a saved edition (ADR 0023).
///
/// Each operation reports its own [`ReadTelemetry`]. A miss returns
/// [`ReadError::UnavailableLocally`] for the requested CID, not a claim
/// about its availability elsewhere. A CID mismatch is local corruption
/// ([`ReadError::LocalStore`]); unsupported formats and writer errors remain
/// [`ReadError::Object`]. Shutdown or caller cancellation interrupts pending
/// store lookups and returns [`ReadError::Cancelled`].
pub struct LocalReader<'a> {
    host: &'a Host,
    cancel: ReadCancel,
}

impl LocalReader<'_> {
    /// Verify the exact commit, including its reference, codec and sole
    /// required link to the data root. Do not fetch the root or parents.
    pub async fn read_commit(&self, reference: &ObjectRef) -> Result<CommitReadOutcome, ReadError> {
        self.host
            .read_commit_inner(reference, None, &self.cancel, &mut ReadState::local_only())
            .await
    }

    /// Run the bounded [`Host::walk_commit_history`] walker locally. The
    /// bounds and extra keys apply, but [`HistoryWalkOptions::allow_remote_fetch`]
    /// cannot enable peer access here. An unavailable parent is a gap in
    /// [`CommitHistoryWalk::stopped_parents`]; an unavailable start is an error.
    pub async fn walk_commit_history(
        &self,
        start: &ObjectRef,
        options: &HistoryWalkOptions,
    ) -> Result<CommitHistoryWalk, ReadError> {
        self.host
            .walk_commit_history_inner(
                start,
                None,
                options,
                &self.cancel,
                &mut ReadState::local_only(),
            )
            .await
    }

    /// Verify the CID over the exact stored bytes, then check the envelope
    /// as in [`Host::fetch_object_bytes`]. Supply `raw_bytes` to the application
    /// reader for every hop; it checks the reference, codec and required links.
    pub async fn fetch_object_bytes(&self, cid: &Cid) -> Result<FetchedObjectBytes, ReadError> {
        self.host
            .fetch_object_bytes_inner(cid, &self.cancel, &mut ReadState::local_only())
            .await
    }

    /// Decode the configured DAG layouts as in [`Host::read_object`] (steps
    /// 1-5). After deserialization call [`DecodedObject::verify_required_refs`].
    /// For application-specific readers use [`Self::fetch_object_bytes`].
    pub async fn read_object(&self, reference: &ObjectRef) -> Result<ObjectReadOutcome, ReadError> {
        self.host
            .read_object_inner(reference, &self.cancel, &mut ReadState::local_only())
            .await
    }
}

impl Host {
    /// Restrict reads to local storage without changing this host's peers
    /// or the behavior of concurrent local-first reads.
    #[must_use]
    pub fn local_reader(&self) -> LocalReader<'_> {
        LocalReader {
            host: self,
            cancel: ReadCancel::host_only(self.tasks.cancellation_token().child_token()),
        }
    }

    /// Like [`Self::local_reader`], also binding every operation to the
    /// caller's cancellation token.
    #[must_use]
    pub fn local_reader_with_cancel(&self, caller_cancel: CancellationToken) -> LocalReader<'_> {
        LocalReader {
            host: self,
            cancel: ReadCancel::combined(
                self.tasks.cancellation_token().child_token(),
                caller_cancel,
            ),
        }
    }

    /// Prefer hinted peers within the existing configured or seeded order.
    /// Advice is optional and bounded by the request timeout and read lifetime.
    #[must_use]
    pub fn with_read_peer_hints(mut self, hints: Arc<dyn ReadPeerHints>) -> Self {
        self.read_hints = Some(hints);
        self
    }

    /// Host-level local-first verified raw object fetch for bare `cid`
    /// (ADR 0001, ADR 0002, ADR 0003, ADR 0009 Steps 1–2 only).
    ///
    /// A local hit requires no peer traffic. Only
    /// [`LocalStoreError::UnavailableLocally`] triggers lookup according to
    /// [`PeerOrder`]. `NotFound` and `Unreachable` move immediately to the
    /// next peer. `TimedOut` and `Overloaded` allow bounded retries with
    /// backoff. `IntegrityMismatch` and `MalformedResponse` exclude the peer
    /// for the rest of this read, including later hops in a traversal.
    ///
    /// The host verifies the raw bytes against the CID before parsing the
    /// [`ObjectEnvelope`] and never interprets `payload_section`. Caching
    /// skips insertions that would consume space reserved for shard admissions
    /// or exceed the storage budget, without evicting pinned data.
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on offline unavailability, peer exhaustion,
    /// invalid/unfamiliar envelope or unverifiable CID, local storage failure,
    /// or cancellation.
    pub async fn fetch_object_bytes(&self, cid: &Cid) -> Result<FetchedObjectBytes, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.fetch_object_bytes_inner(cid, &cancel, &mut ReadState::default())
            .await
    }

    /// Host-level local-first verified raw object fetch bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// Cancellation interrupts pending local lookups, peer calls, retry
    /// timers, and waits for the write gate, cache insertion, or durable
    /// flush. [`ReadError::Cancelled`] retains the telemetry so far.
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as [`Self::fetch_object_bytes`].
    pub async fn fetch_object_bytes_with_cancel(
        &self,
        cid: &Cid,
        caller_cancel: CancellationToken,
    ) -> Result<FetchedObjectBytes, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.fetch_object_bytes_inner(cid, &cancel, &mut ReadState::default())
            .await
    }

    /// Reader-level local-first verified object fetch and decode for
    /// `reference` (`ObjectRef::Public` or `ObjectRef::Keyed`), executing
    /// ADR 0009 / ADR 0010 Steps 1–5 (CID verification, envelope parse,
    /// payload codec validation, `ObjectRef`/codec agreement, key-committing
    /// AEAD decryption, and bounded decompression).
    ///
    /// The default requires the original draft serialization. With
    /// [`crate::HostConfig::with_dag_node_format`] set to namespaced, select
    /// the layout at each hop using [`DecodedObject::codec_header`].
    /// Callers perform Step 6 entity deserialization and
    /// [`DecodedObject::verify_required_links`] /
    /// [`DecodedObject::verify_required_refs`] on the returned
    /// [`ObjectReadOutcome::object`], or use [`Self::resolve_dag_path`] /
    /// [`Self::traverse_dag_subtree`] to reject Step 6 writer faults before
    /// opportunistic caching.
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on offline unavailability, peer exhaustion,
    /// object/codec/decryption/permission failure, local storage failure, or
    /// cancellation.
    pub async fn read_object(&self, reference: &ObjectRef) -> Result<ObjectReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_object_inner(reference, &cancel, &mut ReadState::default())
            .await
    }

    /// Reader-level local-first verified object fetch and decode bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as [`Self::read_object`].
    pub async fn read_object_with_cancel(
        &self,
        reference: &ObjectRef,
        caller_cancel: CancellationToken,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_object_inner(reference, &cancel, &mut ReadState::default())
            .await
    }

    /// Local-first verified object read starting from an [`collective_object::AccessEnvelope`]
    /// CID: resolves and unwraps the envelope via `resolver` and then fetches
    /// and decodes the target root object (Steps 1–5) within one shared
    /// per-read session (sharing peer quarantine, telemetry, and durable cache
    /// flush; ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on envelope or target-object failure, missing
    /// permission, local storage error, or cancellation.
    pub async fn read_object_via_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_object_via_envelope_inner(envelope_cid, resolver, &cancel)
            .await
    }

    /// Local-first verified object read via an [`collective_object::AccessEnvelope`] CID bound to
    /// both [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::read_object_via_envelope`].
    pub async fn read_object_via_envelope_with_cancel(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        caller_cancel: CancellationToken,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_object_via_envelope_inner(envelope_cid, resolver, &cancel)
            .await
    }

    async fn fetch_object_bytes_inner(
        &self,
        cid: &Cid,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<FetchedObjectBytes, ReadError> {
        let (raw_bytes, envelope) = self
            .resolve_verified_envelope_bytes(cid, cancel, state)
            .await?;
        self.flush_cached_reads(cid, cancel, state).await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(FetchedObjectBytes {
            cid: cid.clone(),
            raw_bytes,
            envelope,
            telemetry: state.telemetry,
        })
    }

    async fn read_object_inner(
        &self,
        reference: &ObjectRef,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let object = self
            .resolve_decoded_object(reference, cancel, state)
            .await?;
        self.flush_cached_reads(reference.cid(), cancel, state)
            .await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(ObjectReadOutcome {
            cid: reference.cid().clone(),
            object,
            telemetry: state.telemetry,
        })
    }

    async fn read_object_via_envelope_inner(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        cancel: &ReadCancel,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let mut state = ReadState::default();
        let (root_ref, _envelope) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, cancel, &mut state)
            .await?;
        self.read_object_inner(&root_ref, cancel, &mut state).await
    }

    pub(super) async fn resolve_verified_envelope_bytes(
        &self,
        cid: &Cid,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<(Arc<[u8]>, ObjectEnvelope), ReadError> {
        match self.resolve_raw_object(cid, cancel, state).await? {
            RawSource::Local(raw_bytes) => {
                let envelope = verify_and_decode_envelope(
                    cid,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| map_local_decode_error(cid, source, state.telemetry))?;
                self.record_verified_links(cid.clone(), envelope.links());
                Ok((raw_bytes, envelope))
            }
            RawSource::Remote(raw_bytes) => {
                let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                // PeerClient already verified CID and envelope under the same
                // bounds/policy; parse the validated envelope without hashing twice.
                let envelope = decode_envelope(&raw_arc, &self.config.bounds, self.config.policy)
                    .map_err(|source| ReadError::Object {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                })?;
                self.record_verified_links(cid.clone(), envelope.links());
                self.cache_remote_arc(cid, Arc::clone(&raw_arc), cancel, state)
                    .await?;
                Ok((raw_arc, envelope))
            }
        }
    }

    pub(crate) fn decode_dag_object(
        &self,
        reference: &ObjectRef,
        raw_bytes: &[u8],
    ) -> Result<DecodedObject, ObjectError> {
        self.config.dag_node_format.decode_data_root(
            reference,
            raw_bytes,
            &self.config.bounds,
            self.config.policy,
        )
    }

    async fn resolve_decoded_object(
        &self,
        reference: &ObjectRef,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<DecodedObject, ReadError> {
        let cid = reference.cid();
        match self.resolve_raw_object(cid, cancel, state).await? {
            RawSource::Local(raw_bytes) => {
                let decoded = self
                    .decode_dag_object(reference, &raw_bytes)
                    .map_err(|source| map_local_decode_error(cid, source, state.telemetry))?;
                self.record_verified_links(cid.clone(), decoded.links());
                Ok(decoded)
            }
            RawSource::Remote(raw_bytes) => {
                let decoded = self
                    .decode_dag_object(reference, &raw_bytes)
                    .map_err(|source| ReadError::Object {
                        cid: cid.clone(),
                        source,
                        telemetry: state.telemetry,
                    })?;
                self.record_verified_links(cid.clone(), decoded.links());
                let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                self.cache_remote_arc(cid, raw_arc, cancel, state).await?;
                Ok(decoded)
            }
        }
    }

    pub(crate) async fn resolve_and_run_step<Out, E, F>(
        &self,
        depth: usize,
        reference: &ObjectRef,
        cancel: &ReadCancel,
        state: &mut ReadState,
        step_fn: &mut F,
    ) -> Result<Out, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<Out, StepError<E>>,
    {
        let cid = reference.cid();
        let raw = self
            .resolve_raw_object(cid, cancel, state)
            .await
            .map_err(|source| DagTraversalError::Read { depth, source })?;

        let (decoded, remote_bytes) = match raw {
            RawSource::Local(raw_bytes) => {
                let decoded = self
                    .decode_dag_object(reference, &raw_bytes)
                    .map_err(|source| DagTraversalError::Read {
                        depth,
                        source: map_local_decode_error(cid, source, state.telemetry),
                    })?;
                (decoded, None)
            }
            RawSource::Remote(raw_bytes) => {
                let decoded = self
                    .decode_dag_object(reference, &raw_bytes)
                    .map_err(|source| DagTraversalError::Read {
                        depth,
                        source: ReadError::Object {
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        },
                    })?;
                (decoded, Some(raw_bytes))
            }
        };

        // Run caller Step 6 validation/navigation BEFORE opportunistic caching
        // so writer-fault objects (StepError::InvalidObject) are never cached.
        let verified_links: Arc<[Cid]> = Arc::from(decoded.links());
        match step_fn(depth, reference, decoded) {
            Ok(out) => {
                self.record_verified_links(cid.clone(), &verified_links);
                if let Some(raw_bytes) = remote_bytes {
                    let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                    self.cache_remote_arc(cid, raw_arc, cancel, state)
                        .await
                        .map_err(|source| DagTraversalError::Read { depth, source })?;
                }
                Ok(out)
            }
            Err(StepError::InvalidObject(source)) => Err(DagTraversalError::Read {
                depth,
                source: ReadError::Object {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                },
            }),
            Err(StepError::Application(error)) => {
                self.record_verified_links(cid.clone(), &verified_links);
                if let Some(raw_bytes) = remote_bytes {
                    let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                    self.cache_remote_arc(cid, raw_arc, cancel, state)
                        .await
                        .map_err(|source| DagTraversalError::Read { depth, source })?;
                }
                Err(DagTraversalError::Callback {
                    depth,
                    cid: cid.clone(),
                    error,
                    telemetry: state.telemetry,
                })
            }
        }
    }

    pub(crate) async fn cache_remote_arc(
        &self,
        cid: &Cid,
        raw_bytes: Arc<[u8]>,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<(), ReadError> {
        if self.config.cache_policy == CachePolicy::Disabled {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        let _write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => {
                return Err(ReadError::Cancelled {
                    telemetry: state.telemetry,
                });
            }
            Either::Second(Ok(permit)) => permit,
        };
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        // Respect active concurrent shard admission delta_bytes reservations so
        // opportunistic read caching never steals reserved headroom (ADR 0014).
        let reserved = self.shard_state.total_reserved_bytes();
        if reserved > 0 {
            let usage =
                match select_biased(pin!(cancel.cancelled()), pin!(self.store.storage_usage()))
                    .await
                {
                    Either::First(()) => {
                        return Err(ReadError::Cancelled {
                            telemetry: state.telemetry,
                        });
                    }
                    Either::Second(Ok(usage)) => usage,
                    Either::Second(Err(source)) => {
                        return Err(ReadError::LocalStore {
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        });
                    }
                };
            let unreserved_available = usage.available_bytes().saturating_sub(reserved);
            if (raw_bytes.len() as u64) > unreserved_available {
                let already_present = match select_biased(
                    pin!(cancel.cancelled()),
                    pin!(self.store.contains_object(cid)),
                )
                .await
                {
                    Either::First(()) => {
                        return Err(ReadError::Cancelled {
                            telemetry: state.telemetry,
                        });
                    }
                    Either::Second(Ok(present)) => present,
                    Either::Second(Err(_)) => false,
                };
                if !already_present {
                    return Ok(());
                }
            }
        }
        // Track as unflushed BEFORE put_object so OP_HAS_OBJECT never claims
        // durability for an opportunistic volatile cache entry (ADR 0005).
        self.control_state.mark_unflushed(cid.clone());
        let put_result = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.store.put_object(cid, raw_bytes)),
        )
        .await
        {
            Either::First(()) => {
                return Err(ReadError::Cancelled {
                    telemetry: state.telemetry,
                });
            }
            Either::Second(res) => res,
        };
        match put_result {
            Ok(()) => {
                state.cached_any = true;
                state
                    .cache_reservations
                    .push(self.reserve_cache_cids_locked([cid.clone()]));
                Ok(())
            }
            Err(LocalStoreError::CapacityExceeded { .. }) => {
                self.control_state.unmark_unflushed(cid);
                Ok(())
            }
            Err(source) => {
                self.control_state.unmark_unflushed(cid);
                Err(ReadError::LocalStore {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                })
            }
        }
    }

    pub(crate) async fn flush_cached_reads(
        &self,
        cid: &Cid,
        cancel: &ReadCancel,
        state: &ReadState,
    ) -> Result<(), ReadError> {
        if !(state.cached_any && self.config.cache_policy == CachePolicy::OpportunisticDurable) {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        let _write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => {
                return Err(ReadError::Cancelled {
                    telemetry: state.telemetry,
                });
            }
            Either::Second(Ok(permit)) => permit,
        };
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        match select_biased(pin!(cancel.cancelled()), pin!(self.store.flush())).await {
            Either::First(()) => Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            }),
            Either::Second(Ok(())) => {
                self.control_state.clear_unflushed();
                Ok(())
            }
            Either::Second(Err(source)) => Err(ReadError::LocalStore {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            }),
        }
    }

    pub(crate) async fn resolve_raw_object(
        &self,
        cid: &Cid,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<RawSource, ReadError> {
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        // Pre-flight CID verifiability check: unknown hash algorithms or
        // policy-disallowed draft CIDs are unverifiable locally and remotely
        // (ADR 0002, ADR 0009).
        if let Err(source) = validate_cid_verifiable(cid, self.config.policy) {
            return Err(ReadError::Object {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            });
        }

        // 1. Always check LocalStore first (ADR 0001), awaiting cancellation
        // alongside the asynchronous storage lookup.
        if !state.local_only && self.read_hints.is_some() && state.hint_root.is_none() {
            state.hint_root = Some(cid.clone());
        }
        let local_lookup =
            match select_biased(pin!(cancel.cancelled()), pin!(self.store.get_object(cid))).await {
                Either::First(()) => {
                    return Err(ReadError::Cancelled {
                        telemetry: state.telemetry,
                    });
                }
                Either::Second(res) => res,
            };
        match local_lookup {
            Ok(raw_bytes) => {
                state.telemetry.local_hits = state.telemetry.local_hits.saturating_add(1);
                return Ok(RawSource::Local(raw_bytes));
            }
            Err(LocalStoreError::UnavailableLocally) => {}
            Err(source) => {
                return Err(ReadError::LocalStore {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                });
            }
        }

        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        // A miss must not disclose the requested CID, even to a routing advisor.
        if state.local_only {
            return Err(ReadError::UnavailableLocally {
                cid: cid.clone(),
                telemetry: state.telemetry,
            });
        }

        if let Some(bytes) = self.take_recovered(cid, state)? {
            return Ok(bytes);
        }

        // 2. Build ordered list of eligible untainted known peers.
        let known = self.known_peers();
        if known.is_empty() {
            return Err(ReadError::UnavailableLocally {
                cid: cid.clone(),
                telemetry: state.telemetry,
            });
        }

        let mut candidates = self.order_candidate_peers(&known, &state.tainted_peers);
        if candidates.is_empty() {
            return Err(ReadError::FetchFailed {
                cid: cid.clone(),
                last_error: state
                    .last_taint_error
                    .clone()
                    .unwrap_or(PeerClientError::Transport(TransportError::Unreachable)),
                telemetry: state.telemetry,
            });
        }

        let mut archive_at = None;
        if let (Some(hints), Some(root)) = (&self.read_hints, &state.hint_root) {
            let result = {
                let advice = hints.preferred_peers(
                    cid,
                    ReadHintContext {
                        root,
                        previous: state.previous_provider.as_ref(),
                        eligible: &candidates,
                        cached_blocks: &mut state.hint_blocks,
                    },
                );
                select_biased(
                    pin!(cancel.cancelled()),
                    pin!(timeout(&*self.clock, self.config.request_timeout, advice)),
                )
                .await
            };
            match result {
                Either::First(()) => {
                    return Err(ReadError::Cancelled {
                        telemetry: state.telemetry,
                    });
                }
                Either::Second(Ok(preferred)) => {
                    candidates.sort_by_key(|peer| !preferred.contains(peer));
                    archive_at = Some(candidates.partition_point(|p| preferred.contains(p)));
                }
                Either::Second(Err(_)) => {} // Discovery timed out; try the original peers.
            }
        }

        // 3. Fetch missing object one peer at a time.
        let mut last_error: Option<PeerClientError> = None;
        let mut all_unreachable = true;
        let mut recovery_error = None;

        for i in 0..=candidates.len() {
            if archive_at == Some(i)
                && let (Some(hints), Some(root)) = (&self.read_hints, &state.hint_root)
                && let Some(mut route) = hints.recovery_sources(root, cid, &state.hint_blocks)
            {
                let eligible =
                    |p: &PeerId| candidates.contains(p) && !state.tainted_peers.contains(p);
                route.metadata_peers.retain(eligible);
                for peers in route.fragment_peers.values_mut() {
                    peers.retain(eligible);
                }
                let mut session = self.recovery(&route, crate::ShardIntakeCaps::new());
                let recovered =
                    select_biased(pin!(cancel.cancelled()), pin!(session.read_objects())).await;
                let intake = session.telemetry();
                state.telemetry.corrupt_rejections = state
                    .telemetry
                    .corrupt_rejections
                    .saturating_add(u64::from(intake.cid_integrity_failures));
                state
                    .tainted_peers
                    .extend(intake.penalized_peers.iter().cloned());
                match recovered {
                    Either::First(()) => {
                        return Err(ReadError::Cancelled {
                            telemetry: state.telemetry,
                        });
                    }
                    Either::Second(Ok(objects)) => {
                        state.recovered = objects;
                        if let Some(bytes) = self.take_recovered(cid, state)? {
                            return Ok(bytes);
                        }
                    }
                    Either::Second(Err(e)) => recovery_error = Some(e),
                }
            }
            let Some(peer) = candidates.get(i) else { break };
            if state.tainted_peers.contains(peer) {
                continue;
            }
            for attempt in 0..=self.config.max_retries_per_peer {
                if cancel.is_cancelled() {
                    return Err(ReadError::Cancelled {
                        telemetry: state.telemetry,
                    });
                }

                let call_token = cancel.call_token();
                let _call_cancel_guard = call_token.drop_guard();
                let opts = CallOptions::new(
                    self.config.request_timeout,
                    self.config.bounds.max_raw_object_bytes,
                )
                .with_idempotent(true)
                .with_cancel(call_token);

                let call_fut = self.peer_client.get_object_with_options(peer, cid, opts);
                let call_result = match select_biased(
                    pin!(cancel.cancelled()),
                    pin!(timeout(&*self.clock, self.config.request_timeout, call_fut)),
                )
                .await
                {
                    Either::First(()) => Err(PeerClientError::Transport(TransportError::Cancelled)),
                    Either::Second(Ok(res)) => res,
                    Either::Second(Err(_)) => {
                        Err(PeerClientError::Transport(TransportError::TimedOut))
                    }
                };

                match call_result {
                    Ok(raw_bytes) => {
                        if self.read_hints.is_some() {
                            state.previous_provider = Some(peer.clone());
                        }
                        state.telemetry.remote_fetches =
                            state.telemetry.remote_fetches.saturating_add(1);
                        state.telemetry.bytes_fetched = state
                            .telemetry
                            .bytes_fetched
                            .saturating_add(raw_bytes.len() as u64);
                        return Ok(RawSource::Remote(raw_bytes));
                    }
                    Err(PeerClientError::Transport(TransportError::Cancelled)) => {
                        return Err(ReadError::Cancelled {
                            telemetry: state.telemetry,
                        });
                    }
                    Err(err @ PeerClientError::IntegrityMismatch { .. }) => {
                        all_unreachable = false;
                        state.telemetry.corrupt_rejections =
                            state.telemetry.corrupt_rejections.saturating_add(1);
                        state.tainted_peers.insert(peer.clone());
                        state.last_taint_error = Some(err.clone());
                        last_error = Some(err);
                        break;
                    }
                    Err(err @ PeerClientError::Transport(TransportError::MalformedResponse)) => {
                        all_unreachable = false;
                        state.tainted_peers.insert(peer.clone());
                        state.last_taint_error = Some(err.clone());
                        last_error = Some(err);
                        break;
                    }
                    Err(err @ PeerClientError::Transport(TransportError::NotFound)) => {
                        all_unreachable = false;
                        last_error = Some(err);
                        break;
                    }
                    Err(err @ PeerClientError::Transport(TransportError::Unreachable)) => {
                        last_error = Some(err);
                        break;
                    }
                    Err(
                        err @ PeerClientError::Transport(
                            TransportError::TimedOut | TransportError::Overloaded,
                        ),
                    ) => {
                        all_unreachable = false;
                        last_error = Some(err);
                        if attempt < self.config.max_retries_per_peer {
                            let delay = self.next_retry_backoff(attempt);
                            if !delay.is_zero() {
                                match select_biased(
                                    pin!(cancel.cancelled()),
                                    pin!(self.clock.sleep(delay)),
                                )
                                .await
                                {
                                    Either::First(()) => {
                                        return Err(ReadError::Cancelled {
                                            telemetry: state.telemetry,
                                        });
                                    }
                                    Either::Second(()) => {}
                                }
                            }
                        } else {
                            break;
                        }
                    }
                    Err(PeerClientError::UnverifiableCid(source)) => {
                        return Err(ReadError::Object {
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        });
                    }
                    Err(PeerClientError::UnknownEnvelopeVersion { version }) => {
                        return Err(ReadError::Object {
                            cid: cid.clone(),
                            source: ObjectError::UnknownEnvelopeVersion { version },
                            telemetry: state.telemetry,
                        });
                    }
                    Err(PeerClientError::InvalidEnvelope(source)) => {
                        return Err(ReadError::Object {
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        });
                    }
                    Err(
                        err @ (PeerClientError::Transport(TransportError::Rejected)
                        | PeerClientError::IncompatibleResponseCap { .. }),
                    ) => {
                        return Err(ReadError::FetchFailed {
                            cid: cid.clone(),
                            last_error: err,
                            telemetry: state.telemetry,
                        });
                    }
                }
            }
        }

        if let Some(source) = recovery_error {
            Err(ReadError::Recovery {
                cid: cid.clone(),
                source: Box::new(source),
                telemetry: state.telemetry,
            })
        } else if all_unreachable && state.tainted_peers.is_empty() {
            Err(ReadError::UnavailableLocally {
                cid: cid.clone(),
                telemetry: state.telemetry,
            })
        } else {
            Err(ReadError::FetchFailed {
                cid: cid.clone(),
                last_error: last_error
                    .or_else(|| state.last_taint_error.clone())
                    .unwrap_or(PeerClientError::Transport(TransportError::Unreachable)),
                telemetry: state.telemetry,
            })
        }
    }

    // Keep at most one frame per traversal. Only requested objects enter the
    // normal reader validation and cache path.
    fn take_recovered(
        &self,
        cid: &Cid,
        state: &mut ReadState,
    ) -> Result<Option<RawSource>, ReadError> {
        let Some(bytes) = state.recovered.remove(cid) else {
            return Ok(None);
        };
        verify_and_decode_envelope(cid, &bytes, &self.config.bounds, self.config.policy).map_err(
            |source| ReadError::Object {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            },
        )?;
        state.previous_provider = None;
        state.telemetry.remote_fetches = state.telemetry.remote_fetches.saturating_add(1);
        state.telemetry.bytes_fetched = state
            .telemetry
            .bytes_fetched
            .saturating_add(bytes.len() as u64);
        Ok(Some(RawSource::Remote(Bytes::from(bytes))))
    }

    fn order_candidate_peers(
        &self,
        known: &[PeerId],
        tainted_peers: &BTreeSet<PeerId>,
    ) -> Vec<PeerId> {
        let mut candidates: Vec<PeerId> = known
            .iter()
            .filter(|peer| !tainted_peers.contains(*peer))
            .cloned()
            .collect();

        match self.config.peer_order {
            PeerOrder::SeededShuffle => {
                candidates.sort();
                let mut rng = self
                    .peer_order_rng
                    .lock()
                    .expect("host peer_order_rng lock poisoned");
                rng.shuffle(&mut candidates);
            }
            PeerOrder::Configured => {}
        }

        candidates
    }

    fn next_retry_backoff(&self, attempt: u32) -> DurationNs {
        let shift = attempt.min(31);
        let exp = self.config.retry_backoff_base.saturating_mul(1u64 << shift);
        let upper = exp.min(self.config.retry_backoff_max);
        if upper.is_zero() {
            return DurationNs::ZERO;
        }
        let lower = DurationNs::from_nanos(upper.as_nanos() / 2);
        let mut rng = self
            .retry_backoff_rng
            .lock()
            .expect("host retry_backoff_rng lock poisoned");
        rng.gen_duration_ns(lower, upper)
    }
}

pub(crate) fn map_local_decode_error(
    cid: &Cid,
    source: ObjectError,
    telemetry: ReadTelemetry,
) -> ReadError {
    match source {
        ObjectError::CidMismatch { expected, actual } => ReadError::LocalStore {
            cid: cid.clone(),
            source: LocalStoreError::CorruptLocalData(format!(
                "local object CID mismatch: expected {expected}, actual {actual}"
            )),
            telemetry,
        },
        other => ReadError::Object {
            cid: cid.clone(),
            source: other,
            telemetry,
        },
    }
}
