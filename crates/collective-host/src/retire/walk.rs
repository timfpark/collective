//! Local visible-link walks for partial replication and retired objects.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{Cid, ObjectError, verify_and_decode_envelope};
use collective_runtime::{Either, select_biased};
use collective_storage::LocalStoreError;

use crate::host::Host;
use crate::peer::validate_cid_verifiable;

use super::{RetentionContext, RetireError};

impl Host {
    pub(super) async fn lookup_candidate_size(
        &self,
        cid: &Cid,
        cached_objects: &BTreeMap<Cid, Arc<[u8]>>,
    ) -> Result<u64, LocalStoreError> {
        if let Some(raw) = cached_objects.get(cid) {
            return Ok(raw.len() as u64);
        }
        match self.store.object_size(cid).await {
            Ok(size) => Ok(size),
            Err(LocalStoreError::UnavailableLocally) => Ok(0),
            Err(err) => Err(err),
        }
    }
}

impl RetentionContext<'_> {
    pub(super) async fn mark_local_tracked_cids(
        &self,
        roots: &[Cid],
        holdings: &BTreeSet<Cid>,
        exact_cids: &mut BTreeSet<Cid>,
        fail_closed_on_unknown: bool,
    ) -> Result<bool, RetireError> {
        // A shard cut or cache guard may already protect a CID but not its children.
        let mut visited: BTreeSet<Cid> = BTreeSet::new();
        let mut queue: VecDeque<Cid> = VecDeque::new();
        let mut complete = true;

        for cid in roots.iter().chain(holdings.iter()) {
            if visited.insert(cid.clone()) {
                queue.push_back(cid.clone());
            }
        }

        while let Some(cid) = queue.pop_front() {
            if let Err(source) = validate_cid_verifiable(&cid, self.policy) {
                if fail_closed_on_unknown {
                    return Err(RetireError::UnverifiableRetainedCid { at: cid, source });
                }
                exact_cids.insert(cid);
                complete = false;
                continue;
            }
            let raw_bytes = match select_biased(
                pin!(self.cancel.cancelled()),
                pin!(self.store.get_object(&cid)),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(Ok(bytes)) => bytes,
                // An unpinned background-tracked root (or its child) may not
                // yet have been pulled from peers; never block GC on absent
                // unpinned replication targets.
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => continue,
                Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
            };

            match verify_and_decode_envelope(&cid, &raw_bytes, &self.bounds, self.policy) {
                Ok(envelope) => {
                    for link in envelope.links() {
                        if visited.insert(link.clone()) {
                            queue.push_back(link.clone());
                        }
                    }
                    exact_cids.insert(cid);
                }
                Err(ObjectError::UnknownEnvelopeVersion { version }) => {
                    if fail_closed_on_unknown {
                        return Err(RetireError::UnknownRetainedChildren { at: cid, version });
                    }
                    exact_cids.insert(cid);
                    complete = false;
                }
                Err(ObjectError::CidMismatch { expected, actual }) => {
                    return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                        format!("local object CID mismatch: expected {expected}, actual {actual}"),
                    )));
                }
                Err(source) => return Err(RetireError::Object { cid, source }),
            }
        }

        Ok(complete)
    }
}

impl Host {
    pub(super) async fn collect_local_retired_objects(
        &self,
        roots: &[Cid],
        host_cancel: &collective_runtime::CancellationToken,
    ) -> Result<BTreeMap<Cid, Arc<[u8]>>, RetireError> {
        let mut visited: BTreeSet<Cid> = BTreeSet::new();
        let mut queue: VecDeque<Cid> = VecDeque::new();
        let mut local_objects: BTreeMap<Cid, Arc<[u8]>> = BTreeMap::new();

        for root in roots {
            if visited.insert(root.clone()) {
                queue.push_back(root.clone());
            }
        }

        while let Some(cid) = queue.pop_front() {
            if validate_cid_verifiable(&cid, self.config.policy).is_err() {
                continue;
            }
            let raw_bytes = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_object(&cid)),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(Ok(bytes)) => bytes,
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => continue,
                Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
            };

            match verify_and_decode_envelope(
                &cid,
                &raw_bytes,
                &self.config.bounds,
                self.config.policy,
            ) {
                Ok(envelope) => {
                    for link in envelope.links() {
                        if visited.insert(link.clone()) {
                            queue.push_back(link.clone());
                        }
                    }
                    local_objects.insert(cid, raw_bytes);
                }
                Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                    // Intact object with unfamiliar envelope: record the object
                    // itself without assuming anything about its children.
                    local_objects.insert(cid, raw_bytes);
                }
                Err(ObjectError::CidMismatch { expected, actual }) => {
                    return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                        format!("local object CID mismatch: expected {expected}, actual {actual}"),
                    )));
                }
                Err(source) => return Err(RetireError::Object { cid, source }),
            }
        }

        Ok(local_objects)
    }
}
