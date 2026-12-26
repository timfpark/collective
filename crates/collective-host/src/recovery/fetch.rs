//! A recovery session owns the wire budget, not a disk reservation. An intact
//! local symbol costs no wire. A rejected response costs wire but no disk.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_object::{
    Cid, MAX_RECOVERY_FRAME_BYTES, MAX_RECOVERY_RECORD_BYTES, ObjectError, RecoveryError,
    RecoveryFaultAttribution, RecoveryInventory, RecoveryRecord, ShardBounds, ShardError, ShardId,
    verify_and_decode_recovery_record,
};
use collective_runtime::BoxFuture;
use collective_storage::{LocalStoreError, MetadataNamespace, ShardVerificationError};
use collective_transport::{Bytes, CallOptions, TransportError};

use super::wire::Item;
use super::{
    FRAGMENTS, Metadata, OP_GET_RECOVERY_FRAGMENT, OP_GET_RECOVERY_RECORD, RECORDS,
    RecoveryFailure, RecoverySources, RecoveryWrite, wire,
};
use crate::shard::intake::{WireStage, account_wire_bytes, verify_page_cid_within_bounds};
use crate::shard::release::ArcPageLookup;
use crate::{
    FetchedShardObject, FetchedShardObjectBatch, FetchedShardRecord, Host, OP_GET_MANIFEST_PAGE,
    OP_GET_SHARD_DESCRIPTOR, SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE,
    ShardAdmissionError, ShardAdmissionOptions, ShardAdmissionOutcome, ShardAdmissionTelemetry,
    ShardFetchError, ShardFetchRequest, ShardFetchSource, ShardIntakeCaps,
};

pub struct RecoverySession<'a> {
    pub(super) host: &'a Host,
    pub(super) sources: &'a RecoverySources,
    pub(super) caps: ShardIntakeCaps,
    pub(super) telemetry: ShardAdmissionTelemetry,
    pub(super) interpolated_sources: usize,
}

impl RecoverySession<'_> {
    /// Includes descriptor, manifest, record and fragment traffic, even on failure.
    pub fn telemetry(&self) -> &ShardAdmissionTelemetry {
        &self.telemetry
    }

    /// Zero for reads satisfied entirely by systematic symbols.
    pub fn interpolated_sources(&self) -> usize {
        self.interpolated_sources
    }

    /// Verify just one source, with no other symbols, interpolation or writes.
    /// This is a slice of a framed inventory, **not** an edition object.
    pub async fn read_source(&mut self, index: usize) -> Result<Arc<[u8]>, RecoveryFailure> {
        let record = self.record().await?;
        if index >= record.k() {
            return Err(RecoveryError::InvalidFragmentIndex(index).into());
        }
        self.fragment(&record, index).await
    }

    /// Retain and flush the full recovery metadata and optionally one symbol.
    /// Repeating this operation repairs local bit-rot in place.
    pub async fn retain(
        &mut self,
        edition: &Cid,
        position: Option<usize>,
    ) -> Result<RecoveryWrite, RecoveryFailure> {
        let metadata = self.metadata().await?;
        let pending = self
            .host
            .reserve_recovery(edition, &metadata, position)
            .await?;
        let symbol = match position {
            Some(i) => Some((i, self.fragment(&metadata.record, i).await?)),
            None => None,
        };
        self.host.store_recovery(pending, &metadata, symbol).await
    }

    /// Rebuild a missing source or parity symbol from k distinct survivors.
    /// Never store the transient objects or claim to hold the shard.
    pub async fn repair_fragment(
        &mut self,
        edition: &Cid,
        index: usize,
    ) -> Result<RecoveryWrite, RecoveryFailure> {
        let metadata = self.metadata().await?;
        let record = &metadata.record;
        let pending = self
            .host
            .reserve_recovery(edition, &metadata, Some(index))
            .await?;
        let objects = self.decode(&metadata, Some(index)).await?;
        let encoded = metadata.inventory.encode(
            record.k(),
            record.m(),
            |cid| objects.get(cid).map(Vec::as_slice),
            self.host.config.policy,
        )?;
        if encoded.record_cid() != &metadata.record_cid {
            return Err(RecoveryError::Wire(ObjectError::MalformedEncoding {
                detail: "regenerated codeword disagrees with recovery commitments",
            })
            .into());
        }
        let symbol = encoded.fragments().nth(index).expect("checked position");
        self.host
            .store_recovery(pending, &metadata, Some((index, Arc::from(symbol))))
            .await
    }

    /// Verify every object before releasing any bytes. This does not claim
    /// structural completeness or write to storage.
    pub async fn read_objects(&mut self) -> Result<BTreeMap<Cid, Vec<u8>>, RecoveryFailure> {
        let metadata = self.metadata().await?;
        self.decode(&metadata, None).await
    }

    /// Feed the verified frame into ordinary deduplication, net-growth repair,
    /// visible-link audit, retention and flush. Only this path creates a copy.
    pub async fn recover_shard(&mut self) -> Result<ShardAdmissionOutcome, RecoveryFailure> {
        let metadata = self.metadata().await?;
        let objects = self.decode(&metadata, None).await?;
        let local = Recovered { metadata, objects };
        let mut outcome = self
            .host
            .repair_shard(
                &self.sources.shard_id,
                &local,
                &ShardAdmissionOptions::new(),
            )
            .await?;
        // Admission consumed a bounded in-memory batch, not a second transfer.
        outcome.telemetry = self.telemetry.clone();
        Ok(outcome)
    }

    async fn record(&mut self) -> Result<RecoveryRecord, RecoveryFailure> {
        let id = &self.sources.shard_id;
        let cid = &self.sources.record_cid;
        let policy = self.host.config.policy;
        if !policy.allows_draft() {
            return Err(RecoveryError::DraftNotAllowed.into());
        }
        for key in [id.as_cid(), cid] {
            crate::peer::validate_cid_verifiable(key, policy).map_err(RecoveryError::Wire)?;
            if key.hash_algorithm() != collective_object::HashAlgorithm::DRAFT_SHA256 {
                return Err(RecoveryError::UnsupportedFormat {
                    field: "hash algorithm",
                    id: key.hash_algorithm().as_u8(),
                }
                .into());
            }
        }
        if let Some(record) = self.host.shard_quarantine_record(id).await? {
            return Err(ShardAdmissionError::Quarantined {
                shard_id: id.clone(),
                record,
            }
            .into());
        }
        let record = self
            .fetch(cid, Item::Record, |raw| {
                verify_and_decode_recovery_record(cid, raw, policy)
            })
            .await?;
        if record.shard_id() != id {
            return Err(RecoveryError::WrongShard.into());
        }
        Ok(record)
    }

    async fn metadata(&mut self) -> Result<Metadata, RecoveryFailure> {
        let record = self.record().await?;
        let id = record.shard_id();
        let policy = self.host.config.policy;
        let bounds = &ShardBounds::DRAFT_DEFAULT;
        let descriptor: Arc<[u8]> = self
            .fetch(id.as_cid(), Item::Descriptor, |raw| {
                id.verify_raw_bytes_within_bounds(raw, bounds, policy)?;
                Ok(Arc::from(raw))
            })
            .await?;
        let mut pages = BTreeMap::new();
        let inventory = loop {
            match RecoveryInventory::verify(id, &descriptor, &ArcPageLookup(&pages), policy) {
                Ok(verified) => break verified,
                Err(RecoveryError::MissingPages(missing)) => {
                    for cid in missing {
                        let raw = self
                            .fetch(&cid, Item::Page, |bytes| {
                                verify_page_cid_within_bounds(&cid, bytes, bounds, policy)?;
                                Ok(Arc::from(bytes))
                            })
                            .await?;
                        pages.insert(cid, raw);
                    }
                }
                Err(RecoveryError::Shard(err)) => {
                    return Err(self
                        .host
                        .shard_runtime()
                        .quarantine_if_publisher_fault(
                            id,
                            ShardVerificationError::Shard(err),
                            pages.is_empty(),
                            self.telemetry.clone(),
                        )
                        .await
                        .into());
                }
                Err(e) => return Err(e.into()),
            }
        };
        inventory.check_record(&record)?;
        Ok(Metadata {
            record_cid: self.sources.record_cid.clone(),
            record,
            descriptor,
            pages,
            inventory,
        })
    }

    async fn decode(
        &mut self,
        metadata: &Metadata,
        omit: Option<usize>,
    ) -> Result<BTreeMap<Cid, Vec<u8>>, RecoveryFailure> {
        let record = &metadata.record;
        let mut symbols = Vec::new();
        let mut last = None;
        let mut missing = Vec::new();
        // Prefer a complete offline quorum, even when some local symbols are
        // parity and a remote provider is known for the missing sources.
        for (i, cid) in record.fragment_cids().iter().enumerate() {
            if Some(i) == omit {
                continue;
            }
            match self
                .local(&FRAGMENTS, cid, |raw| {
                    record.verify_fragment(i, raw, self.host.config.policy)?;
                    Ok(Arc::from(raw))
                })
                .await
            {
                Ok(raw) => {
                    symbols.push((i, raw));
                    if symbols.len() == record.k() {
                        break;
                    }
                }
                Err(e @ RecoveryFailure::Store(LocalStoreError::CorruptLocalData(_))) => {
                    last = Some(e);
                    missing.push(i);
                }
                Err(RecoveryFailure::Store(LocalStoreError::UnavailableLocally)) => missing.push(i),
                Err(e) => return Err(e),
            }
        }
        for i in missing {
            if symbols.len() == record.k() {
                break;
            }
            if !self.sources.fragment_peers.contains_key(&i) {
                continue;
            }
            match self.fragment(record, i).await {
                Ok(raw) => {
                    symbols.push((i, raw));
                    if symbols.len() == record.k() {
                        break;
                    }
                }
                Err(RecoveryFailure::Store(LocalStoreError::UnavailableLocally)) => {}
                Err(e @ RecoveryFailure::Store(LocalStoreError::CorruptLocalData(_))) => {
                    last = Some(e);
                }
                Err(e @ RecoveryFailure::Transport(err)) if err != TransportError::Cancelled => {
                    last = Some(e);
                    if self.telemetry.total_retries >= self.caps.max_total_retries {
                        break;
                    }
                    self.telemetry.total_retries += 1;
                }
                Err(e) => return Err(e),
            }
        }
        if symbols.len() < record.k() {
            return Err(last.unwrap_or_else(|| {
                RecoveryError::InsufficientFragments {
                    required: record.k(),
                    actual: symbols.len(),
                }
                .into()
            }));
        }
        let slices: Vec<_> = symbols.iter().map(|(i, raw)| (*i, raw.as_ref())).collect();
        match metadata
            .inventory
            .reconstruct(record, &slices, self.host.config.policy)
        {
            Ok(objects) => {
                self.interpolated_sources +=
                    symbols.iter().filter(|(i, _)| *i >= record.k()).count();
                Ok(objects)
            }
            // Only an intact original CID at a different length proves that
            // the manifest itself lied, rather than just the external record.
            Err(RecoveryError::ReconstructedObject(
                e @ ShardError::EntryByteLengthMismatch { .. },
            )) => Err(self
                .host
                .shard_runtime()
                .quarantine_if_publisher_fault(
                    record.shard_id(),
                    ShardVerificationError::Shard(e),
                    false,
                    self.telemetry.clone(),
                )
                .await
                .into()),
            Err(err) => Err(err.into()),
        }
    }

    async fn fragment(
        &mut self,
        record: &RecoveryRecord,
        i: usize,
    ) -> Result<Arc<[u8]>, RecoveryFailure> {
        let cid = record
            .fragment_cids()
            .get(i)
            .ok_or(RecoveryError::InvalidFragmentIndex(i))?;
        let policy = self.host.config.policy;
        self.fetch(cid, Item::Fragment(i), |bytes| {
            record.verify_fragment(i, bytes, policy)?;
            Ok(Arc::from(bytes))
        })
        .await
    }

    async fn local<T>(
        &self,
        namespace: &MetadataNamespace,
        cid: &Cid,
        verify: impl Fn(&[u8]) -> Result<T, RecoveryError>,
    ) -> Result<T, RecoveryFailure> {
        let bytes = self
            .host
            .store
            .get_metadata(namespace, cid.as_canonical_bytes())
            .await?
            .ok_or(LocalStoreError::UnavailableLocally)?;
        verify(&bytes).map_err(|e| {
            if e.fault_attribution() == RecoveryFaultAttribution::Peer {
                LocalStoreError::CorruptLocalData(e.to_string()).into()
            } else {
                e.into()
            }
        })
    }

    async fn fetch<T>(
        &mut self,
        cid: &Cid,
        item: Item,
        verify: impl Fn(&[u8]) -> Result<T, RecoveryError>,
    ) -> Result<T, RecoveryFailure> {
        let metadata = self.sources.metadata_peers.as_slice();
        let (ns, op, stage, limit, providers) = match item {
            Item::Descriptor => (
                SHARD_DESCRIPTORS_NAMESPACE,
                OP_GET_SHARD_DESCRIPTOR,
                WireStage::Descriptor,
                ShardBounds::DRAFT_DEFAULT.max_descriptor_bytes,
                metadata,
            ),
            Item::Page => (
                SHARD_MANIFEST_PAGES_NAMESPACE,
                OP_GET_MANIFEST_PAGE,
                WireStage::Manifest,
                ShardBounds::DRAFT_DEFAULT.max_manifest_page_bytes,
                metadata,
            ),
            Item::Record => (
                RECORDS,
                OP_GET_RECOVERY_RECORD,
                WireStage::RecoveryRecord,
                MAX_RECOVERY_RECORD_BYTES,
                metadata,
            ),
            Item::Fragment(i) => (
                FRAGMENTS,
                OP_GET_RECOVERY_FRAGMENT,
                WireStage::Fragment,
                MAX_RECOVERY_FRAME_BYTES,
                self.sources
                    .fragment_peers
                    .get(&i)
                    .map_or(&[][..], Vec::as_slice),
            ),
        };
        let host = self.host;
        let id = &self.sources.shard_id;
        if host.is_shut_down() {
            return Err(ShardAdmissionError::ShutDown.into());
        }
        let mut last = match self.local(&ns, cid, &verify).await {
            Ok(value) => return Ok(value),
            Err(
                e @ RecoveryFailure::Store(
                    LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_),
                ),
            ) => e,
            Err(e) => return Err(e),
        };
        let body = wire::request(item, self.sources, cid, host.config.policy)?;
        let mut attempts = 0;
        for peer in providers {
            if self.telemetry.penalized_peers.contains(peer) {
                continue;
            }
            if attempts > 0 {
                if attempts > self.caps.max_retries_per_item
                    || self.telemetry.total_retries >= self.caps.max_total_retries
                {
                    break;
                }
                self.telemetry.total_retries += 1;
            }
            attempts += 1;
            let remaining = self
                .caps
                .max_total_wire_bytes
                .saturating_sub(self.telemetry.wire_bytes_received);
            let cap = remaining.min(limit as u64) as usize;
            if cap == 0 {
                return Err(self.exhausted());
            }
            let cancel = host.cancellation_token().child_token();
            let _guard = cancel.drop_guard();
            let opts = CallOptions::new(host.config.request_timeout, cap)
                .with_idempotent(true)
                .with_cancel(cancel);
            match host
                .transport
                .request(peer, op.clone(), body.clone(), opts)
                .await
            {
                Ok(raw) => {
                    account_wire_bytes(
                        id,
                        &mut self.telemetry,
                        self.caps,
                        stage,
                        raw.len() as u64,
                    )?;
                    match verify(&raw) {
                        Ok(value) => return Ok(value),
                        Err(e) if e.fault_attribution() == RecoveryFaultAttribution::Peer => {
                            self.telemetry.cid_integrity_failures += 1;
                            self.telemetry.record_peer_penalty(Some(peer.clone()));
                            last = RecoveryFailure::Transport(TransportError::MalformedResponse);
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                Err(TransportError::Cancelled) => {
                    return Err(RecoveryFailure::Transport(TransportError::Cancelled));
                }
                Err(err) => {
                    if err == TransportError::MalformedResponse {
                        // The transport discards over-limit bodies without a
                        // length. Charge the entire allowance conservatively.
                        account_wire_bytes(id, &mut self.telemetry, self.caps, stage, cap as u64)?;
                        if cap < limit {
                            return Err(self.exhausted());
                        }
                        self.telemetry.record_peer_penalty(Some(peer.clone()));
                    }
                    last = RecoveryFailure::Transport(err);
                }
            }
        }
        Err(last)
    }

    fn exhausted(&self) -> RecoveryFailure {
        ShardAdmissionError::WireIntakeBudgetExceeded {
            shard_id: self.sources.shard_id.clone(),
            received_bytes: self.telemetry.wire_bytes_received,
            limit_bytes: self.caps.max_total_wire_bytes,
            telemetry: Box::new(self.telemetry.clone()),
        }
        .into()
    }
}

struct Recovered {
    metadata: Metadata,
    objects: BTreeMap<Cid, Vec<u8>>,
}

impl ShardFetchSource for Recovered {
    fn fetch_descriptor<'a>(
        &'a self,
        _: &'a ShardId,
        _: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            Ok(FetchedShardRecord::new(
                None,
                Bytes::from_owner(Arc::clone(&self.metadata.descriptor)),
            ))
        })
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        cid: &'a Cid,
        _: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            let raw = self
                .metadata
                .pages
                .get(cid)
                .ok_or(TransportError::NotFound)?;
            Ok(FetchedShardRecord::new(
                None,
                Bytes::from_owner(Arc::clone(raw)),
            ))
        })
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        _: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        Box::pin(async move {
            let mut items = Vec::new();
            for cid in cids {
                let bytes = self.objects.get(cid).ok_or(TransportError::NotFound)?;
                items.push(FetchedShardObject::new(
                    cid.clone(),
                    Bytes::copy_from_slice(bytes),
                ));
            }
            Ok(FetchedShardObjectBatch::batch(None, items))
        })
    }
}
