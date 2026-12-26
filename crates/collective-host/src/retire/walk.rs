//! Local visible-link walks for retained, tracked, and retired objects.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{Cid, ObjectError, verify_and_decode_envelope};
use collective_runtime::{Either, select_biased};
use collective_storage::{GcReachabilityBlocker, LocalStoreError};

use crate::host::Host;
use crate::peer::validate_cid_verifiable;

use super::types::{RetireError, retire_error_from_blocker};

impl Host {
    pub(crate) async fn collect_local_retained_cids(
        &self,
        roots: &BTreeSet<Cid>,
        fail_closed_on_incomplete: bool,
        host_cancel: &collective_runtime::CancellationToken,
    ) -> Result<(BTreeSet<Cid>, bool), RetireError> {
        collect_local_retained_cids_in_store(
            self.store.as_ref(),
            &self.config.bounds,
            self.config.policy,
            roots,
            fail_closed_on_incomplete,
            host_cancel,
        )
        .await
    }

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

    pub(super) async fn collect_local_surviving_tracked_cids(
        &self,
        roots: &[Cid],
        holdings: &BTreeSet<Cid>,
        fail_closed_on_unknown: bool,
        host_cancel: &collective_runtime::CancellationToken,
    ) -> Result<(BTreeSet<Cid>, Option<GcReachabilityBlocker>), RetireError> {
        let mut visited: BTreeSet<Cid> = BTreeSet::new();
        let mut queue: VecDeque<Cid> = VecDeque::new();
        let mut present: BTreeSet<Cid> = BTreeSet::new();
        let mut first_blocker: Option<GcReachabilityBlocker> = None;

        for cid in roots.iter().chain(holdings.iter()) {
            if visited.insert(cid.clone()) {
                queue.push_back(cid.clone());
            }
        }

        while let Some(cid) = queue.pop_front() {
            if let Err(source) = validate_cid_verifiable(&cid, self.config.policy) {
                present.insert(cid.clone());
                let blocker = GcReachabilityBlocker::UnverifiableCid { at: cid, source };
                if fail_closed_on_unknown {
                    return Err(retire_error_from_blocker(blocker));
                }
                if first_blocker.is_none() {
                    first_blocker = Some(blocker);
                }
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
                // An unpinned background-tracked root (or its child) may not
                // yet have been pulled from peers; never block GC on absent
                // unpinned replication targets.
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
                    present.insert(cid);
                }
                Err(ObjectError::UnknownEnvelopeVersion { version }) => {
                    present.insert(cid.clone());
                    let blocker = GcReachabilityBlocker::UnknownChildren { at: cid, version };
                    if fail_closed_on_unknown {
                        return Err(retire_error_from_blocker(blocker));
                    }
                    if first_blocker.is_none() {
                        first_blocker = Some(blocker);
                    }
                }
                Err(ObjectError::CidMismatch { expected, actual }) => {
                    return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                        format!("local object CID mismatch: expected {expected}, actual {actual}"),
                    )));
                }
                Err(source) => return Err(RetireError::Object { cid, source }),
            }
        }

        Ok((present, first_blocker))
    }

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

pub(crate) async fn collect_local_retained_cids_in_store(
    store: &dyn collective_storage::LocalStore,
    bounds: &collective_object::ObjectBounds,
    policy: collective_object::FormatPolicy,
    roots: &BTreeSet<Cid>,
    fail_closed_on_incomplete: bool,
    host_cancel: &collective_runtime::CancellationToken,
) -> Result<(BTreeSet<Cid>, bool), RetireError> {
    let mut retained: BTreeSet<Cid> = BTreeSet::new();
    let mut queue: VecDeque<Cid> = VecDeque::new();
    let mut complete = true;
    for root in roots {
        if retained.insert(root.clone()) {
            queue.push_back(root.clone());
        }
    }

    while let Some(cid) = queue.pop_front() {
        if let Err(source) = validate_cid_verifiable(&cid, policy) {
            if fail_closed_on_incomplete {
                return Err(RetireError::UnverifiableRetainedCid { at: cid, source });
            }
            complete = false;
            continue;
        }
        let raw_bytes = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(store.get_object(&cid)),
        )
        .await
        {
            Either::First(()) => return Err(RetireError::ShutDown),
            Either::Second(Ok(bytes)) => bytes,
            Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                if fail_closed_on_incomplete {
                    return Err(RetireError::UnavailableRetainedObject { at: cid.clone() });
                }
                complete = false;
                continue;
            }
            Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
        };

        match verify_and_decode_envelope(&cid, &raw_bytes, bounds, policy) {
            Ok(envelope) => {
                for link in envelope.links() {
                    if retained.insert(link.clone()) {
                        queue.push_back(link.clone());
                    }
                }
            }
            Err(ObjectError::UnknownEnvelopeVersion { version }) => {
                if fail_closed_on_incomplete {
                    return Err(RetireError::UnknownRetainedChildren { at: cid, version });
                }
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

    Ok((retained, complete))
}
